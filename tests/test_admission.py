from __future__ import annotations

import json
import os
import subprocess
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from cobox import cli
from cobox.tower import admission


def _client(handler) -> httpx.Client:
    return httpx.Client(base_url="http://cobox.test", transport=httpx.MockTransport(handler))


class Clock:
    def __init__(self) -> None:
        self.value = 0.0

    def monotonic(self) -> float:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.value += seconds


def _admit(client: httpx.Client, clock: Clock) -> int:
    return admission.admit(
        client,
        instance="sample",
        job_class="build",
        owner="casey",
        checkout="/work/sample",
        pid=4321,
        timeout="40m",
        sleep=clock.sleep,
        monotonic=clock.monotonic,
    )


def test_admit_waits_until_the_hold_job_runs(capsys) -> None:
    requests: list[tuple[str, str, dict | None]] = []
    states = iter(["queued", "queued", "running"])

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        requests.append((request.method, request.url.path, body))
        if request.url.path == "/api/deployments/sample":
            return httpx.Response(200, json={"instance": "sample", "kind": "registered"})
        if request.url.path == "/api/jobs" and request.method == "POST":
            return httpx.Response(201, json={"id": "hold-1", "state": "queued"})
        if request.url.path == "/api/jobs/hold-1/log":
            return httpx.Response(200, text=admission.ADMISSION_STARTED)
        if request.url.path == "/api/jobs/hold-1":
            return httpx.Response(200, json={"id": "hold-1", "state": next(states)})
        return httpx.Response(404, json={"detail": "not found"})

    assert _admit(_client(handler), Clock()) == 0
    submitted = next(body for method, path, body in requests if method == "POST")
    assert submitted["class"] == "build"
    assert submitted["owner"] == "casey"
    assert submitted["cwd"] == "/work/sample"
    assert submitted["detach"] is True
    assert submitted["env"]["COBOX_CONFIG"] == os.environ["COBOX_CONFIG"]
    assert submitted["argv"][2:] == [
        "cobox",
        "_admission-hold",
        "--instance",
        "sample",
        "--pid",
        "4321",
        "--timeout",
        "40m",
    ]
    assert [path for _, path, _ in requests].count("/api/jobs/hold-1") == 3
    assert "admitted sample (job hold-1)" in capsys.readouterr().err


def test_admit_reports_the_ceiling_while_queued(capsys) -> None:
    clock = Clock()
    polls = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/deployments/sample":
            return httpx.Response(404, json={"detail": "missing"})
        if request.url.path == "/api/jobs" and request.method == "POST":
            return httpx.Response(201, json={"id": "hold-1", "state": "queued"})
        if request.url.path == "/api/status":
            return httpx.Response(200, json={"held_reason": "MemAvailable 9.0 GiB < 16 GiB"})
        if request.url.path == "/api/jobs/hold-1/log":
            return httpx.Response(200, text=admission.ADMISSION_STARTED)
        if request.url.path == "/api/jobs/hold-1":
            polls["count"] += 1
            state = "running" if polls["count"] > 20 else "queued"
            return httpx.Response(200, json={"id": "hold-1", "state": state})
        return httpx.Response(404, json={"detail": "not found"})

    assert _admit(_client(handler), clock) == 0
    assert "waiting for admission: MemAvailable 9.0 GiB < 16 GiB" in capsys.readouterr().err


def test_admit_skips_a_deployment_cobox_is_starting() -> None:
    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(f"{request.method} {request.url.path}")
        return httpx.Response(
            200, json={"instance": "sample", "kind": "cobox", "state": "starting"}
        )

    assert _admit(_client(handler), Clock()) == 0
    assert requests == ["GET /api/deployments/sample"]


def test_admit_cancels_the_queued_job_when_interrupted() -> None:
    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(f"{request.method} {request.url.path}")
        if request.url.path == "/api/deployments/sample":
            return httpx.Response(404, json={"detail": "missing"})
        if request.url.path == "/api/jobs" and request.method == "POST":
            return httpx.Response(201, json={"id": "hold-1", "state": "queued"})
        if request.url.path == "/api/jobs/hold-1":
            return httpx.Response(200, json={"id": "hold-1", "state": "queued"})
        return httpx.Response(200, json={"id": "hold-1", "state": "cancelled"})

    def interrupt(_seconds: float) -> None:
        raise KeyboardInterrupt

    result = admission.admit(
        _client(handler),
        instance="sample",
        job_class="build",
        owner="casey",
        checkout="/work/sample",
        pid=4321,
        timeout="40m",
        sleep=interrupt,
    )
    assert result == 130
    assert requests[-1] == "POST /api/jobs/hold-1/cancel"


def test_admit_fails_when_the_hold_job_is_cancelled() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/deployments/sample":
            return httpx.Response(404, json={"detail": "missing"})
        if request.url.path == "/api/jobs" and request.method == "POST":
            return httpx.Response(201, json={"id": "hold-1", "state": "queued"})
        return httpx.Response(
            200, json={"id": "hold-1", "state": "cancelled", "error": "cancelled by request"}
        )

    with pytest.raises(admission.AdmissionError, match="cancelled by request"):
        _admit(_client(handler), Clock())


def test_cli_admit_exits_one_when_the_daemon_is_unavailable(monkeypatch, capsys) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    monkeypatch.setattr(cli, "_client", lambda: _client(handler))
    monkeypatch.setattr("cobox.core.http.RETRY_SECONDS", 0)
    argv = ["admit", "--instance", "sample", "--checkout", "/work/sample", "--pid", "1"]
    assert cli.main(argv) == 1
    assert "cobox: refused" in capsys.readouterr().err


class Now:
    def __init__(self) -> None:
        self.value = datetime(2026, 9, 29, 12, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.value += timedelta(seconds=seconds)


def _hold(
    deployments, *, alive=lambda _pid: True, timeout="40m", available=lambda ns: False
) -> tuple[int, Now]:
    now = Now()
    responses = iter(deployments)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/deployments/sample"
        return httpx.Response(200, json=next(responses))

    result = admission.hold(
        _client(handler),
        instance="sample",
        pid=4321,
        timeout=timeout,
        sleep=now.sleep,
        alive=alive,
        available=available,
        now=now,
    )
    return result, now


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("state", ["ready", "starting", "unknown"])
def test_namespace_hold_uses_kubernetes_availability_instead_of_adapter_readiness(
    capsys, legacy, state
):
    row = {"kind": "registered", "state": state, "namespace": "sample-ns", "legacy": legacy}
    answers = iter([False, False, True])
    namespaces = []

    def available(namespace):
        namespaces.append(namespace)
        return next(answers)

    result, now = _hold([row] * 3, available=available)
    assert result == 0
    assert now.value == datetime(2026, 9, 29, 12, 0, 10, tzinfo=UTC)
    assert namespaces == ["sample-ns"] * 3
    assert "namespace Deployments are available" in capsys.readouterr().out


def test_hold_releases_when_the_caller_exits(capsys) -> None:
    result, now = _hold([], alive=lambda _pid: False)
    assert result == 0
    assert now.value == datetime(2026, 9, 29, 12, 0, 0, tzinfo=UTC)
    assert "caller 4321 exited" in capsys.readouterr().out


def test_hold_releases_at_the_timeout(capsys) -> None:
    unready = {"state": "degraded", "tilt_pid": 11, "last_seen_at": "2026-09-29T12:00:05Z"}
    result, now = _hold([unready] * 5, timeout="20s")
    assert result == 0
    assert now.value == datetime(2026, 9, 29, 12, 0, 20, tzinfo=UTC)
    assert "not ready after 20s" in capsys.readouterr().out


@pytest.mark.parametrize("legacy", [False, True])
def test_external_startup_releases_after_observed_supervisor_window(capsys, legacy):
    row = {
        "kind": "registered",
        "state": "unknown",
        "legacy": legacy,
        "namespace": "",
        "tilt_pid": 11,
        "last_seen_at": "2026-09-29T12:00:00Z",
    }
    result, now = _hold([row] * 121)
    assert result == 0 and (now.value - Now()()).total_seconds() == 600
    assert "supervisor stayed alive" in capsys.readouterr().out


@pytest.mark.parametrize("held", ["stale", "dead", "unknown", "paused", "stopping", "managed"])
def test_external_startup_signal_does_not_release_unproven_stack(capsys, held):
    row = {
        "kind": "registered",
        "state": "unknown",
        "legacy": True,
        "namespace": "",
        "tilt_pid": 11,
        "last_seen_at": "2026-09-29T12:00:00Z",
    }
    if held == "stale":
        row["last_seen_at"] = "2026-09-29T11:59:59Z"
    elif held == "unknown":
        row["adapter_unknown"] = True
    elif held == "managed":
        row.update(legacy=False, namespace="fake-sample")
    elif held in {"paused", "stopping"}:
        row["state"] = held
    result, now = _hold([row] * 123, timeout="610s", alive=lambda pid: pid != 11 or held != "dead")
    assert result == 0 and (now.value - Now()()).total_seconds() == 610
    assert "not ready after 610s" in capsys.readouterr().out


def test_external_supervisor_restart_resets_startup_window(capsys):
    row = {
        "kind": "registered",
        "state": "unknown",
        "legacy": True,
        "namespace": "",
        "tilt_pid": 11,
        "last_seen_at": "2026-09-29T12:00:00Z",
    }
    result, now = _hold([row] * 6 + [{**row, "tilt_pid": 12}] * 121)
    assert result == 0 and (now.value - Now()()).total_seconds() == 630


def test_legacy_namespace_never_uses_the_process_window(capsys):
    row = {
        "kind": "registered",
        "state": "ready",
        "legacy": True,
        "namespace": "sample-ns",
        "tilt_pid": 11,
        "last_seen_at": "2026-09-29T12:00:00Z",
    }
    result, now = _hold([row] * 123, timeout="610s")
    assert result == 0 and (now.value - Now()()).total_seconds() == 610
    assert "not ready after 610s" in capsys.readouterr().out


def test_recording_a_namespace_cancels_the_process_fallback(capsys):
    row = {
        "kind": "registered",
        "state": "unknown",
        "legacy": True,
        "namespace": "",
        "tilt_pid": 11,
        "last_seen_at": "2026-09-29T12:00:00Z",
    }
    result, now = _hold([row] * 120 + [{**row, "namespace": "sample-ns"}] * 3, timeout="610s")
    assert result == 0 and (now.value - Now()()).total_seconds() == 610
    assert "not ready after 610s" in capsys.readouterr().out


def _workload(*, desired=2, available=2, updated=2, generation=3, observed=3):
    return {
        "metadata": {"uid": "sample-deployment", "generation": generation},
        "spec": {"replicas": desired},
        "status": {
            "observedGeneration": observed,
            "updatedReplicas": updated,
            "availableReplicas": available,
        },
    }


@pytest.mark.parametrize(
    "items,expected",
    [
        ([_workload(), _workload(desired=1, available=1, updated=1)], True),
        ([_workload(), _workload(desired=0, available=0, updated=0)], True),
        (
            [
                _workload(),
                {
                    "metadata": {"uid": "optional-deployment", "generation": 3},
                    "spec": {"replicas": 0},
                    "status": {"observedGeneration": 3},
                },
            ],
            True,
        ),
        ([], False),
        ([_workload(), _workload(available=1)], False),
        ([_workload(updated=1)], False),
        ([_workload(observed=2)], False),
        ([_workload(desired=0, available=0, updated=0)], False),
        ([{}], False),
        ([{key: value for key, value in _workload().items() if key != "spec"}], False),
        ([{"spec": {"replicas": 2}, "status": {"readyReplicas": 2}}], False),
        ([_workload(available=True)], False),
        ([None], False),
    ],
)
def test_namespace_startup_requires_every_current_deployment_available(
    monkeypatch, items, expected
):
    def kubectl(argv, **kwargs):
        assert argv[:4] == ["kubectl", "-n", "sample-ns", "get"]
        assert argv[5:] == ["--request-timeout=10s", "-o", "json"]
        assert kwargs["timeout"] == 15
        observed = items if argv[4] == "deployments" else [_replica_set()]
        return subprocess.CompletedProcess(argv, 0, json.dumps({"items": observed}), "")

    monkeypatch.setattr(admission.shell, "run", kubectl)
    assert admission._namespace_available("sample-ns", Now()(), {}) is expected


@pytest.mark.parametrize("failure", ["exit", "timeout", "missing", "json", "shape"])
def test_unknown_namespace_observation_keeps_the_startup_slot(monkeypatch, capsys, failure):
    def kubectl(*args, **kwargs):
        if failure == "timeout":
            raise subprocess.TimeoutExpired("kubectl", 15)
        if failure == "missing":
            raise FileNotFoundError("kubectl")
        return subprocess.CompletedProcess(
            [], 1 if failure == "exit" else 0, "{" if failure == "json" else "{}", "unavailable"
        )

    monkeypatch.setattr(admission.shell, "run", kubectl)
    row = {"kind": "registered", "state": "ready", "namespace": "sample-ns"}
    result, now = _hold([row] * 3, timeout="10s", available=None)
    assert result == 0 and (now.value - Now()()).total_seconds() == 10
    assert "not ready after 10s" in capsys.readouterr().out


def _replica_set(created="2026-09-29T12:00:00Z", uid="sample-deployment"):
    return {
        "metadata": {
            "creationTimestamp": created,
            "ownerReferences": [{"kind": "Deployment", "uid": uid, "controller": True}],
        }
    }


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("fresh", [False, True])
def test_available_namespace_needs_fresh_rollout(monkeypatch, capsys, legacy, fresh):
    def kubectl(argv, **kwargs):
        items = [_workload()]
        if argv[4] == "replicasets":
            items = [_replica_set("2026-09-29T12:00:00Z" if fresh else "2026-09-28T12:00:00Z")]
        return subprocess.CompletedProcess(argv, 0, json.dumps({"items": items}), "")

    monkeypatch.setattr(admission.shell, "run", kubectl)
    row = {
        "kind": "registered",
        "namespace": "sample-ns",
        "legacy": legacy,
        "state": "ready",
        "tilt_pid": 11,
        "last_seen_at": "2026-09-28T12:00:00Z",
    }
    result, now = _hold([row] * 3, timeout="10s", available=None)
    assert result == 0
    assert (now.value - Now()()).total_seconds() == (0 if fresh else 10)
    assert ("namespace Deployments are available" in capsys.readouterr().out) == fresh


@pytest.mark.parametrize("change", ["generation", "new-deployment"])
def test_rollout_change_since_first_poll_releases_when_all_available(monkeypatch, change):
    generations = {}
    observed = [_workload()]

    def kubectl(argv, **kwargs):
        items = observed if argv[4] == "deployments" else [_replica_set("2026-09-28T12:00:00Z")]
        return subprocess.CompletedProcess(argv, 0, json.dumps({"items": items}), "")

    monkeypatch.setattr(admission.shell, "run", kubectl)
    assert not admission._namespace_available("sample-ns", Now()(), generations)
    if change == "generation":
        observed = [_workload(generation=4, observed=4, available=1)]
    else:
        observed = [_workload(), _workload(available=1)]
        observed[1]["metadata"]["uid"] = "new-deployment"
    assert not admission._namespace_available("sample-ns", Now()(), generations)
    for workload in observed:
        workload["status"]["availableReplicas"] = 2
    assert admission._namespace_available("sample-ns", Now()(), generations)


@pytest.mark.parametrize(
    "evidence", ["unrelated", "noncontroller", "missing", "invalid", "before-start"]
)
def test_replica_set_freshness_requires_valid_current_owner(monkeypatch, evidence):
    replica_set = _replica_set()
    started = Now()()
    if evidence == "unrelated":
        replica_set["metadata"]["ownerReferences"][0]["uid"] = "different-deployment"
    elif evidence == "noncontroller":
        replica_set["metadata"]["ownerReferences"][0]["controller"] = False
    elif evidence == "missing":
        del replica_set["metadata"]["creationTimestamp"]
    elif evidence == "invalid":
        replica_set["metadata"]["creationTimestamp"] = "invalid"
    else:
        started += timedelta(microseconds=1)

    def kubectl(argv, **kwargs):
        items = [_workload()] if argv[4] == "deployments" else [replica_set]
        return subprocess.CompletedProcess(argv, 0, json.dumps({"items": items}), "")

    monkeypatch.setattr(admission.shell, "run", kubectl)
    assert not admission._namespace_available("sample-ns", started, {})


@pytest.mark.parametrize(
    "held", [None, "legacy", "stale", "dead", "unknown", "starting", "missing-pid", "invalid-time"]
)
def test_contract_fresh_ready_signal_is_accepted_only_with_live_supervisor(capsys, held):
    row = {
        "kind": "registered",
        "namespace": "sample-ns",
        "legacy": False,
        "state": "ready",
        "tilt_pid": 11,
        "last_seen_at": "2026-09-29T12:00:00Z",
    }
    if held == "legacy":
        row["legacy"] = True
    elif held == "stale":
        row["last_seen_at"] = "2026-09-28T12:00:00Z"
    elif held == "unknown":
        row["adapter_unknown"] = True
    elif held == "starting":
        row["state"] = "starting"
    elif held == "missing-pid":
        row.pop("tilt_pid")
    elif held == "invalid-time":
        row["last_seen_at"] = "invalid"
    result, now = _hold([row] * 3, timeout="10s", alive=lambda pid: pid != 11 or held != "dead")
    assert result == 0 and (now.value - Now()()).total_seconds() == (0 if held is None else 10)
    assert ("freshly ready with live supervisor" in capsys.readouterr().out) == (held is None)


@pytest.mark.parametrize(
    "error", [ValueError("repository is missing"), OSError("config unreadable")]
)
def test_admission_hold_configuration_error_fails_clearly(monkeypatch, capsys, error):
    def broken():
        raise error

    monkeypatch.setattr(cli, "load_config", broken)
    assert (
        cli.main(["_admission-hold", "--instance", "sample", "--pid", "1", "--timeout", "1s"]) == 1
    )
    output = capsys.readouterr()
    assert f"startup admission configuration failed: {error}" in output.err
    assert "Traceback" not in output.err


def test_cli_admit_prints_failed_hold_configuration_reason(monkeypatch, capsys):
    def handler(request):
        if request.url.path == "/api/deployments/sample":
            return httpx.Response(404)
        if request.url.path == "/api/jobs":
            return httpx.Response(201, json={"id": "hold-1", "state": "queued"})
        if request.url.path.endswith("/log"):
            return httpx.Response(
                200, text="cobox: startup admission configuration failed: repository is missing\n"
            )
        return httpx.Response(
            200, json={"id": "hold-1", "state": "failed", "error": "command exited with status 1"}
        )

    monkeypatch.setattr(cli, "_client", lambda: _client(handler))
    assert (
        cli.main(["admit", "--instance", "sample", "--checkout", "/work/sample", "--pid", "1"]) == 1
    )
    output = capsys.readouterr().err
    assert "startup admission configuration failed: repository is missing" in output
    assert "job hold-1 failed" in output


@pytest.mark.parametrize("failure", [False, True])
def test_admit_waits_for_worker_configuration_before_reporting_admitted(capsys, failure):
    clock = Clock()
    logs = iter(
        [
            "",
            f"{admission.ADMISSION_CONFIG_FAILED}: invalid table"
            if failure
            else admission.ADMISSION_STARTED,
        ]
    )

    def handler(request):
        if request.url.path == "/api/deployments/sample":
            return httpx.Response(404)
        if request.url.path == "/api/jobs":
            return httpx.Response(201, json={"id": "hold-1", "state": "queued"})
        if request.url.path.endswith("/log"):
            return httpx.Response(200, text=next(logs))
        return httpx.Response(200, json={"id": "hold-1", "state": "running"})

    if failure:
        with pytest.raises(admission.AdmissionError, match="configuration failed: invalid table"):
            _admit(_client(handler), clock)
        assert "admitted sample" not in capsys.readouterr().err
    else:
        assert _admit(_client(handler), clock) == 0
        assert "admitted sample" in capsys.readouterr().err
    assert clock.value == admission.POLL_SECONDS


def test_admission_hold_context_error_fails_before_initialization(monkeypatch, capsys, ledger):
    def refused(_config):
        raise RuntimeError("cobox refuses Kubernetes context 'remote'")

    monkeypatch.setattr(cli, "pin_kubeconfig", refused)
    assert (
        cli.main(["_admission-hold", "--instance", "sample", "--pid", "1", "--timeout", "1s"]) == 1
    )
    output = capsys.readouterr()
    assert "startup admission configuration failed: cobox refuses Kubernetes context" in output.err
    assert admission.ADMISSION_STARTED not in output.out


def test_rollout_created_in_the_same_second_as_the_hold_counts_as_fresh(monkeypatch, capsys):
    # Kubernetes and the ledger record whole seconds; the hold's start must too.
    class SubSecondNow(Now):
        def __init__(self) -> None:
            self.value = datetime(2026, 9, 29, 12, 0, 0, 600000, tzinfo=UTC)

    def kubectl(argv, **kwargs):
        items = [_workload()]
        if argv[4] == "replicasets":
            items = [_replica_set("2026-09-29T12:00:00Z")]
        return subprocess.CompletedProcess(argv, 0, json.dumps({"items": items}), "")

    monkeypatch.setattr(admission.shell, "run", kubectl)
    row = {"kind": "registered", "namespace": "sample-ns", "legacy": True, "state": "unknown"}
    now = SubSecondNow()
    result = admission.hold(
        _client(lambda request: httpx.Response(200, json=row)),
        instance="sample",
        pid=4321,
        timeout="10s",
        sleep=now.sleep,
        alive=lambda _pid: True,
        available=None,
        now=now,
    )
    assert result == 0
    assert now.value == datetime(2026, 9, 29, 12, 0, 0, 600000, tzinfo=UTC)
    assert "namespace Deployments are available" in capsys.readouterr().out


def test_admit_cancels_the_hold_when_the_log_fetch_loses_the_daemon(monkeypatch) -> None:
    # The transport fails every log fetch; end request()'s retry window at once
    # instead of waiting out its real 60 seconds (tests/test_http.py covers the retries).
    monkeypatch.setattr("cobox.core.http.RETRY_SECONDS", 0)
    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(f"{request.method} {request.url.path}")
        if request.url.path == "/api/deployments/sample":
            return httpx.Response(404, json={"detail": "missing"})
        if request.url.path == "/api/jobs" and request.method == "POST":
            return httpx.Response(201, json={"id": "hold-1", "state": "queued"})
        if request.url.path == "/api/jobs/hold-1/log":
            raise httpx.ConnectError("daemon went away")
        if request.url.path == "/api/jobs/hold-1":
            return httpx.Response(200, json={"id": "hold-1", "state": "running"})
        return httpx.Response(200, json={"id": "hold-1", "state": "cancelled"})

    with pytest.raises(admission.AdmissionError, match="lost contact with the daemon"):
        _admit(_client(handler), Clock())
    assert requests[-1] == "POST /api/jobs/hold-1/cancel"


def test_admission_hold_reports_a_refused_context_that_exits(monkeypatch, capsys, ledger):
    def refused(_config):
        raise SystemExit("cobox: kubeconfig context 'remote' is not the pinned local context")

    monkeypatch.setattr(cli, "pin_kubeconfig", refused)
    assert (
        cli.main(["_admission-hold", "--instance", "sample", "--pid", "1", "--timeout", "1s"]) == 1
    )
    output = capsys.readouterr()
    assert "startup admission configuration failed: cobox: kubeconfig context" in output.err
    assert admission.ADMISSION_STARTED not in output.out


def test_hold_never_probes_a_host_stack_for_kubernetes_workloads(capsys) -> None:
    row = {"kind": "cobox", "state": "starting", "namespace": "appb-a", "runtime": "host"}
    result, _ = _hold(
        [row] * 3, timeout="2s", available=lambda namespace: pytest.fail("kubectl probe")
    )
    assert result == 0
