from __future__ import annotations

import json
import signal
from contextlib import contextmanager

import httpx
import pytest

from cobox import cli


def _operation_transport(handler):
    """Give existing output assertions a real asynchronous operation exchange."""
    results = {}

    def transport(request):
        if request.url.path.startswith("/api/operations/"):
            operation_id = request.url.path.rsplit("/", 1)[1]
            return httpx.Response(
                200,
                json={
                    "id": operation_id,
                    "state": "succeeded",
                    "result": results[operation_id],
                },
            )
        response = handler(request)
        lifecycle_route = (
            request.method == "DELETE" and request.url.path.startswith("/api/deployments/")
        ) or (
            request.method == "POST"
            and (
                request.url.path == "/api/gc"
                or request.url.path.startswith("/api/deployments/")
                and request.url.path.rsplit("/", 1)[1] in {"pause", "resume", "verify"}
            )
        )
        if lifecycle_route and response.is_success:
            result = response.json()
            if "operation" not in result:
                operation_id = str(len(results))
                results[operation_id] = result
                return httpx.Response(
                    202, json={"operation": {"id": operation_id, "state": "pending"}}
                )
        return response

    return httpx.MockTransport(transport)


def test_degraded_deploy_json_is_one_object_with_receipt(monkeypatch, capsys):
    receipt = "Time: cobox 2.000s; application 3.000s; elapsed 5.000s"

    def transport(request):
        return httpx.Response(
            201,
            json={
                "deployment": {"instance": "sample", "state": "degraded", "notes": "start failed"},
                "attempt_id": "attempt",
                "time_receipt": receipt,
            },
            headers={"Cobox-Attempt-Id": "attempt", "Cobox-Time-Receipt": receipt},
        )

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://test", transport=httpx.MockTransport(transport)),
    )
    assert cli.main(["deploy", "--rev", "abc", "--fork", "--json"]) == 1
    output = capsys.readouterr()
    value = json.loads(output.out)
    assert value["deployment"]["state"] == "degraded"
    assert value["attempt_id"] == "attempt" and value["time_receipt"] == receipt


@pytest.fixture(autouse=True)
def operation_poll_clock(monkeypatch):
    monkeypatch.setattr(cli.time, "sleep", lambda _seconds: None)


@pytest.fixture
def sigterm_guard():
    def unexpected_sigterm(_signum, _frame):
        pytest.fail("SIGTERM escaped the client wait handler")

    previous = signal.signal(signal.SIGTERM, unexpected_sigterm)
    try:
        yield unexpected_sigterm
    finally:
        signal.signal(signal.SIGTERM, previous)


@pytest.mark.parametrize("command", ["serve", "_lifecycle", "_deploy"])
@pytest.mark.parametrize("sigint", [False, True])
def test_cli_worker_dispatch_preserves_signals(monkeypatch, sigterm_guard, command, sigint):
    from cobox.core import ownership
    from cobox.hangar import deploy, lifecycle

    calls = []

    def dispatched(*_args):
        assert signal.getsignal(signal.SIGTERM) is sigterm_guard
        calls.append(command)
        if sigint:
            signal.raise_signal(signal.SIGINT)
        return 0

    monkeypatch.setattr(cli, "serve", dispatched)
    monkeypatch.setattr(deploy, "run", dispatched)
    monkeypatch.setattr(lifecycle, "run", dispatched)
    monkeypatch.setattr(cli, "load_config", lambda: object())
    monkeypatch.setattr(ownership, "lock_identity", lambda _config: None)
    monkeypatch.setattr(cli, "pin_kubeconfig", lambda _config: None)
    args = [command, *([] if command == "serve" else ["payload"])]
    if sigint:
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        try:
            with pytest.raises(KeyboardInterrupt):
                cli.main(args)
        finally:
            signal.signal(signal.SIGINT, previous)
    else:
        assert cli.main(args) == 0
    assert calls == [command]
    assert signal.getsignal(signal.SIGTERM) is sigterm_guard


@pytest.mark.parametrize("fails", [False, True])
def test_cli_wait_restores_sigterm(sigterm_guard, fails):
    try:
        with cli._waiting("pause", "sample", "op"):
            assert signal.getsignal(signal.SIGTERM) is not sigterm_guard
            if fails:
                raise RuntimeError("wait failed")
    except RuntimeError:
        assert fails
    assert signal.getsignal(signal.SIGTERM) is sigterm_guard


@pytest.mark.parametrize("interrupt", ["sigterm", "keyboard"])
@pytest.mark.parametrize(
    "args,action,instance",
    [
        (["destroy", "sample", "--keep-data"], "destroy", "sample"),
        (["pause", "sample"], "pause", "sample"),
        (["resume", "sample"], "resume", "sample"),
        (["fixture", "verify", "sample"], "verify", "sample"),
        (["gc"], "gc", None),
        (["deploy", "--rev", "abc", "--fork"], "resume", "sample"),
    ],
)
def test_cli_interrupted_operation(
    monkeypatch, capsys, sigterm_guard, interrupt, args, action, instance
):
    requests = []

    def transport(request):
        assert signal.getsignal(signal.SIGTERM) is sigterm_guard
        requests.append((request.method, request.url.path))
        return httpx.Response(
            202,
            json={
                "operation": {
                    "id": "op-interrupted",
                    "action": action,
                    "instance": instance,
                    "state": "running",
                }
            },
        )

    def interrupt_wait(_seconds):
        if interrupt == "keyboard":
            raise KeyboardInterrupt
        assert callable(signal.getsignal(signal.SIGTERM))
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr(cli.time, "sleep", interrupt_wait)
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://test", transport=httpx.MockTransport(transport)),
    )
    assert cli.main(args) == (143 if interrupt == "sigterm" else 130)
    assert signal.getsignal(signal.SIGTERM) is sigterm_guard
    output = capsys.readouterr()
    assert output.out == ""
    assert "continues in the daemon" in output.err
    assert "op-interrupted" in output.err and action in output.err
    assert ("rerun the same command" in output.err) == (args[0] != "deploy")
    assert "cobox events" in output.err
    assert ("cobox show sample" in output.err) == (instance is not None)
    assert "Traceback" not in output.err
    assert len(output.err.splitlines()) == 1
    assert len(requests) == 1  # No cancellation or other request after interruption.


@pytest.mark.parametrize("interrupt", ["sigterm", "keyboard"])
def test_cli_interrupted_deploy_readiness(monkeypatch, capsys, sigterm_guard, interrupt):
    requests = []

    def transport(request):
        assert signal.getsignal(signal.SIGTERM) is sigterm_guard
        requests.append((request.method, request.url.path))
        return httpx.Response(
            201, json={"deployment": {"instance": "selected-instance", "state": "starting"}}
        )

    def interrupt_wait(_seconds):
        if interrupt == "keyboard":
            raise KeyboardInterrupt
        assert callable(signal.getsignal(signal.SIGTERM))
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr(cli.time, "sleep", interrupt_wait)
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://test", transport=httpx.MockTransport(transport)),
    )
    assert cli.main(["deploy", "--rev", "abc", "--fork"]) == (
        143 if interrupt == "sigterm" else 130
    )
    assert signal.getsignal(signal.SIGTERM) is sigterm_guard
    output = capsys.readouterr()
    assert output.out == ""
    assert "deploy selected-instance continues in the daemon" in output.err
    assert "cobox show selected-instance" in output.err
    assert "cobox events" in output.err
    assert "rerun" not in output.err
    assert "Traceback" not in output.err
    assert len(output.err.splitlines()) == 1
    assert requests == [("POST", "/api/deployments")]


def test_cli_keyboard_interrupt_before_acceptance(monkeypatch, capsys, sigterm_guard):
    def transport(request):
        assert signal.getsignal(signal.SIGTERM) is sigterm_guard
        raise KeyboardInterrupt

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://test", transport=httpx.MockTransport(transport)),
    )
    with pytest.raises(KeyboardInterrupt):
        cli.main(["destroy", "sample"])
    output = capsys.readouterr()
    assert "continues" not in output.err
    assert "Traceback" not in output.err


@pytest.mark.parametrize(
    "args",
    [
        ["pause", "sample"],
        ["resume", "sample"],
        ["destroy", "sample"],
        ["gc"],
        ["fixture", "verify", "sample"],
    ],
)
def test_cli_reports_worker_failure_after_polling(monkeypatch, capsys, args):
    polls = []

    def transport(request):
        if request.url.path == "/api/operations/op":
            polls.append(request)
            return httpx.Response(
                200,
                json={
                    "id": "op",
                    "state": "running" if len(polls) == 1 else "failed",
                    "error": "operation refused",
                },
            )
        return httpx.Response(202, json={"operation": {"id": "op", "state": "pending"}})

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://test", transport=httpx.MockTransport(transport)),
    )
    assert cli.main(args) == 1
    assert len(polls) == 2
    output = capsys.readouterr()
    assert output.out == "" and output.err == "cobox: operation refused\n"


def _transport(request: httpx.Request) -> httpx.Response:
    if request.url.path == "/api/version":
        return httpx.Response(200, request=request, json={"fixture_reuse_dry_run": True})
    if request.url.path == "/api/status":
        return httpx.Response(
            200,
            request=request,
            json={
                "load1": 1.0,
                "cores": 48,
                "mem_available_bytes": 17 * 1024**3,
                "pg_client_backends": 5,
                "pg_max_connections": 1000,
                "jobs_running": {"build": 0, "ingest": 0, "eval": 0, "other": 0},
                "jobs_slot_holding": {"build": 0, "ingest": 0, "eval": 0, "other": 0},
                "jobs_serving": {"build": 1, "ingest": 0, "eval": 0, "other": 0},
                "slots": {"build": 2, "ingest": 1, "eval": 2, "other": 2},
                "ceilings": {
                    "pg_backends_max_fraction": 0.8,
                    "load1_max": 72,
                    "mem_available_min_gib": 16,
                },
                "orphaned_tilt_proxies": [],
            },
        )
    if request.url.path == "/api/deployments/register":
        payload = json.loads(request.content)
        return httpx.Response(201, request=request, json={"instance": payload["instance"]})
    if request.url.path == "/api/deployments" and request.method == "GET":
        return httpx.Response(
            200,
            request=request,
            json=[
                {
                    "instance": "sample",
                    "app_host": "app-sample.figs.test",
                    "base_url": "http://app-sample.figs.test:8088",
                    "checkout_path": "",
                    "state": "ready",
                    "kind": "registered",
                    "build_mode": "release",
                    "owner": "casey",
                    "protected": False,
                    "tilt_pid": None,
                    "tilt_port": 10444,
                    "control_plane_port": 13444,
                    "product_db": "product_sample",
                    "databases": {"catalog": "catalog_sample"},
                    "ports": {"web": 13444},
                    "lash_db": "lash_sample",
                    "fixture_id": None,
                    "leases": [],
                    "revision": "1" * 40,
                    "checkout_revision": "2" * 40,
                    "branch": "topic",
                    "head_commit": "2" * 40,
                    "pushed": False,
                    "pr_number": 1697,
                    "last_used_at": "2026-10-01T00:00:00Z",
                    "build_identity": f"control-plane:{'1' * 40}:{'3' * 64}",
                }
            ],
        )
    if request.url.path == "/api/jobs" and request.method == "POST":
        payload = json.loads(request.content)
        return httpx.Response(
            201,
            request=request,
            json={
                "id": "job-1",
                "class": payload["class"],
                "owner": payload["owner"],
                "state": "queued",
            },
        )
    if request.url.path == "/api/jobs" and request.method == "GET":
        return httpx.Response(
            200,
            request=request,
            json=[
                {
                    "id": "deploy-job",
                    "class": "build",
                    "owner": "integrator",
                    "state": "running",
                    "admission_state": "serving",
                    "slot_holding": False,
                    "slot_released_at": "2026-09-24T10:00:00Z",
                    "pid": 1234,
                    "exit_code": None,
                    "created_at": "2026-09-22T13:00:00Z",
                }
            ],
        )
    if request.url.path == "/api/jobs/job-1" and request.method == "GET":
        return httpx.Response(
            200,
            request=request,
            json={"id": "job-1", "state": "succeeded", "exit_code": 0},
        )
    if request.url.path == "/api/jobs/job-1/log":
        return httpx.Response(200, request=request, text="job output\n")
    if request.url.path == "/api/jobs/job-1/cancel":
        return httpx.Response(200, request=request, json={"id": "job-1", "state": "cancelled"})
    if request.url.path == "/api/deployments" and request.method == "POST":
        payload = json.loads(request.content)
        return httpx.Response(
            201,
            request=request,
            json={
                "deployment": {"instance": payload["instance"], "state": "ready"},
                "lease": {"id": "lease-1"},
            },
        )
    if request.url.path == "/api/deployments/sample" and request.method == "DELETE":
        return httpx.Response(200, request=request, json={"instance": "sample", "state": "gone"})
    if request.url.path == "/api/deployments/sample/verify" and request.method == "POST":
        return httpx.Response(
            200,
            request=request,
            json={
                "deployment": {"instance": "sample", "state": "ready"},
                "receipt": {"result": "ok"},
            },
        )
    if request.url.path == "/api/gc":
        return httpx.Response(
            200,
            request=request,
            json={
                "dry_run": True,
                "deployments": ["expired"],
                "orphaned_proxies": ["tilt-ui-proxy-old"],
                "orphaned_qdrant_collections": [
                    {
                        "collection": "appa_old_chunks",
                        "instance": "old",
                        "reason": "namespace missing",
                    }
                ],
                "orphaned_garage_buckets": [
                    {
                        "bucket": "appa-old",
                        "instance": "old",
                        "reason": "deployment missing or gone; namespace missing",
                    }
                ],
                "errors": [],
            },
        )
    if request.url.path == "/api/fixtures" and request.method == "GET":
        return httpx.Response(
            200,
            request=request,
            json=[
                {
                    "id": "search-smoke-id",
                    "corpus": "search-smoke",
                    "identity": "id",
                    "state": "ready",
                    "size_bytes": 1024,
                    "ready_at": "2026-09-22T10:00:00Z",
                }
            ],
        )
    if request.url.path == "/api/fixtures/search-smoke-id" and request.method == "GET":
        return httpx.Response(
            200, request=request, json={"id": "search-smoke-id", "state": "ready"}
        )
    if request.url.path == "/api/fixtures/build" and request.method == "POST":
        return httpx.Response(
            201,
            request=request,
            json={
                "fixture": {"id": "search-smoke-id", "state": "building"},
                "job": {"id": "fixture-job"},
                "reused": False,
            },
        )
    if request.url.path == "/api/fixtures/ensure" and request.method == "POST":
        return httpx.Response(
            200,
            request=request,
            json={
                "fixture": {"id": "search-smoke-id", "state": "building"},
                "job": {"id": "job-1", "class": "ingest"},
                "reused": False,
            },
        )
    if request.url.path == "/api/fixtures/search-smoke-id" and request.method == "DELETE":
        return httpx.Response(
            200, request=request, json={"id": "search-smoke-id", "state": "retired"}
        )
    if request.url.path == "/api/fixtures/search-smoke-id/receipts":
        return httpx.Response(
            200,
            request=request,
            json=[
                {
                    "target_migrations_tree": "tree",
                    "target_identity": "identity",
                    "result": "ok",
                    "verified_at": "2026-09-22T10:00:00Z",
                },
                {
                    "target_migrations_tree": "tree-b",
                    "target_identity": "identity-b",
                    "result": "failed",
                    "verified_at": "2026-09-22T11:00:00Z",
                    "details": {
                        "error": "tenant count mismatch",
                        "harness": {"stdout_json": {"ok": False}},
                    },
                },
            ],
        )
    if request.url.path == "/api/leases/expired/heartbeat":
        return httpx.Response(
            409,
            request=request,
            json={"detail": "lease expired at 2026-09-22T10:00:00Z"},
        )
    return httpx.Response(404, request=request, json={"detail": "not found"})


def _client() -> httpx.Client:
    return httpx.Client(base_url="http://cobox.test", transport=_operation_transport(_transport))


@pytest.mark.parametrize(
    "command,method,path,response",
    [
        (["cancel", "job-1"], "POST", "/api/jobs/job-1/cancel", {"id": "job-1"}),
        (["destroy", "sample"], "DELETE", "/api/deployments/sample", {"instance": "sample"}),
    ],
)
def test_cli_sends_requester(monkeypatch, command, method, path, response):
    seen = []

    def transport(request):
        assert (request.method, request.url.path) == (method, path)
        seen.append(request.url.params["requester"])
        return httpx.Response(200, json=response)

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    monkeypatch.setenv("COBOX_OWNER", "default-owner")
    assert cli.main(command) == 0
    assert cli.main([*command, "--requester", "explicit-owner"]) == 0
    assert seen == ["default-owner", "explicit-owner"]


@pytest.mark.parametrize("as_json", [False, True])
def test_cli_resume(monkeypatch, capsys, as_json):
    def transport(request):
        assert request.method == "POST"
        assert request.url.path == "/api/deployments/sample/resume"
        return httpx.Response(
            200,
            json={
                "deployment": {
                    "instance": "sample",
                    "state": "ready",
                    "tilt_attached": False,
                }
            },
        )

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test",
            transport=_operation_transport(transport),
        ),
    )
    assert cli.main(["resume", "sample", *(["--json"] if as_json else [])]) == 0
    output = capsys.readouterr().out
    if as_json:
        assert json.loads(output)["deployment"]["state"] == "ready"
    else:
        assert output.strip() == "resumed sample; detached"


@pytest.mark.parametrize("as_json", [False, True])
def test_cli_pause(monkeypatch, capsys, as_json):
    def transport(request):
        assert request.method == "POST"
        assert request.url.path == "/api/deployments/sample/pause"
        return httpx.Response(200, json={"deployment": {"instance": "sample", "state": "paused"}})

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test",
            transport=_operation_transport(transport),
        ),
    )
    assert cli.main(["pause", "sample", *(["--json"] if as_json else [])]) == 0
    output = capsys.readouterr().out
    if as_json:
        assert json.loads(output)["deployment"]["state"] == "paused"
    else:
        assert output.strip() == "paused sample; data kept"


def test_cli_pause_refusal(monkeypatch, capsys):
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test",
            transport=httpx.MockTransport(
                lambda _request: httpx.Response(409, json={"detail": "deployment is active"}),
            ),
        ),
    )
    assert cli.main(["pause", "sample"]) == 1
    assert "deployment is active" in capsys.readouterr().err


def test_stream_intentionally_ended_deploy_is_successful():
    def transport(request):
        if request.url.path.endswith("/log"):
            return httpx.Response(200, text="")
        return httpx.Response(
            200, json={"state": "succeeded", "end_reason": "paused", "exit_code": None}
        )

    with httpx.Client(
        base_url="http://cobox.test", transport=_operation_transport(transport)
    ) as client:
        assert cli._stream_job(client, "deploy") == 0


def test_cli_gc_plan_is_read_only_and_shows_recorded_fields(monkeypatch, capsys) -> None:
    result = {
        "read_only": True,
        "as_of": "2026-10-01T00:00:00Z",
        "candidates": [
            {
                "instance": "warm",
                "state": "ready",
                "last_used_at": "2026-09-30T00:00:00Z",
                "idle_seconds": 86400,
                "branch": "topic",
                "head_commit": "a" * 40,
                "pushed": True,
                "pr_number": 1697,
            }
        ],
    }

    def transport(request):
        assert request.method == "GET"
        assert request.url.path == "/api/gc/plan"
        return httpx.Response(200, json=result)

    def client(*, read_only=False):
        assert read_only
        return httpx.Client(base_url="http://cobox.test", transport=_operation_transport(transport))

    monkeypatch.setattr(cli, "_client", client)
    assert cli.main(["gc", "--plan"]) == 0
    output = capsys.readouterr()
    assert "least recently used first" in output.out
    assert "warm ready: last-used=2026-09-30T00:00:00Z idle=86400s" in output.out
    assert f"branch=topic head={'a' * 40} pushed=True PR=1697" in output.out
    assert output.err == ""
    assert cli.main(["gc", "--plan", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == result


def test_read_only_client_never_restarts_daemon(monkeypatch):
    def update(*args):
        raise AssertionError("read-only commands cannot update the daemon")

    monkeypatch.setattr(cli, "_update_daemon", update)
    with cli._client(read_only=True):
        pass


def test_cli_read_json_and_register(monkeypatch, capsys) -> None:
    monkeypatch.setattr(cli, "_client", _client)
    assert cli.main(["status", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["cores"] == 48
    assert cli.main(["ls", "--json"]) == 0
    deployment = json.loads(capsys.readouterr().out)[0]
    assert deployment["ingress_url"] == deployment["base_url"]
    assert deployment["revision"] == "1" * 40
    assert deployment["checkout_revision"] == "2" * 40
    assert deployment["branch"] == "topic"
    assert deployment["head_commit"] == "2" * 40
    assert deployment["pushed"] is False
    assert deployment["pr_number"] == 1697
    assert deployment["last_used_at"] == "2026-10-01T00:00:00Z"
    assert deployment["build_identity"] == f"control-plane:{'1' * 40}:{'3' * 64}"
    assert (
        cli.main(
            [
                "register",
                "--instance",
                "sample",
                "--checkout",
                "/work/sample",
                "--owner",
                "casey",
            ]
        )
        == 0
    )
    assert capsys.readouterr().out == "registered sample\n"


def test_cli_ls_shows_ingress_url_with_other_columns(monkeypatch, capsys):
    monkeypatch.setattr(cli, "_client", _client)
    assert cli.main(["ls"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].split()[:6] == ["INSTANCE", "STATE", "BUILD", "MODE", "URL", "KIND"]
    assert lines[2].split()[:5] == [
        "sample",
        "ready",
        "release",
        "http://app-sample.figs.test:8088",
        "registered",
    ]
    assert "PORTS" in lines[0] and "DATABASES" in lines[0] and "LEASES" in lines[0]
    assert "13444" in lines[2] and "catalog_sample" in lines[2]
    assert lines[0].index("KIND") == lines[2].index("registered")


@pytest.mark.parametrize("result", ["ok", "transient", "permanent", "unavailable", "unknown", None])
@pytest.mark.parametrize("as_json", [False, True])
def test_cli_check_table_json_and_exit_codes(monkeypatch, capsys, result, as_json) -> None:
    payload = {
        "schema": 1,
        "result": result,
        "routes": [dict(route="embedding", endpoint="tensorx", status=result)],
    }

    def client():
        def transport(request):
            assert request.url.path == "/api/deployments/sample/provider-check"
            assert request.method == "POST"
            return httpx.Response(200, request=request, json=payload)

        return httpx.Client(base_url="http://cobox.test", transport=_operation_transport(transport))

    monkeypatch.setattr(cli, "_client", client)
    assert cli.main(["check", "sample", *(["--json"] if as_json else [])]) == (
        0 if result == "ok" else 1
    )
    output = capsys.readouterr().out
    if as_json:
        assert json.loads(output) == payload
    else:
        assert "embedding  tensorx" in output


@pytest.mark.parametrize(
    "payload, message",
    [
        (
            {
                "result": "permanent",
                "routes": [{"status": "permanent", "http_status": 401, "message": "denied"}],
            },
            "denied",
        ),
        (
            {"result": "unavailable", "routes": [], "message": "provider check unavailable"},
            "provider check unavailable",
        ),
        (
            {"result": "unavailable", "routes": [], "reason": "legacy deployment"},
            "legacy deployment",
        ),
        (
            {"result": "transient", "routes": [], "reason": "adapter contract error"},
            "adapter contract error",
        ),
    ],
)
def test_cli_check_preserves_failure_messages(monkeypatch, capsys, payload, message):
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test",
            transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload)),
        ),
    )
    assert cli.main(["check", "sample"]) == 1
    assert message in capsys.readouterr().out


def test_cli_restate_quiet_is_read_only(
    monkeypatch, capsys, ledger, config, managed, app_repo, app_revision, adapter_overrides
):
    current = managed()
    monkeypatch.setattr(cli, "load_config", lambda **kw: config)
    assert cli.main(["check", "--restate-quiet", current.instance, "--rev", app_revision]) == 0
    assert capsys.readouterr().out.strip() == "allowed"
    adapter_overrides(
        **{
            "retarget check": {
                "json": {
                    "schema": 1,
                    "allowed": False,
                    "reason": "app is busy",
                    "evidence": {"opaque": "preserved"},
                }
            }
        }
    )
    assert (
        cli.main(
            [
                "check",
                current.instance,
                "--restate-quiet",
                "--rev",
                app_revision,
                "--wait",
                "1s",
                "--json",
            ]
        )
        == 1
    )
    assert json.loads(capsys.readouterr().out)["reason"] == "app is busy"
    assert not ledger.list_jobs()
    assert not ledger.list_leases()


@pytest.mark.parametrize(
    "args",
    [
        ["--wait", "1s"],
        ["--restate-quiet", "--wait", "-1s"],
        ["--restate-quiet", "--wait", "nonsense"],
        ["--restate-quiet", "--wait", "infs"],
    ],
)
def test_cli_restate_quiet_rejects_invalid_wait(args):
    with pytest.raises(SystemExit) as error:
        cli.main(["check", "sample", *args])
    assert error.value.code == 2


def test_cli_run_explicit_environment_contract_and_cancel(monkeypatch, capsys, tmp_path) -> None:
    submissions = []

    def transport(request):
        if request.url.path == "/api/jobs" and request.method == "POST":
            submissions.append(json.loads(request.content))
        return _transport(request)

    monkeypatch.setenv("CALLER_ONLY", "must-not-leak")
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://test", transport=httpx.MockTransport(transport)),
    )
    assert (
        cli.main(
            [
                "run",
                "--class",
                "eval",
                "--cwd",
                str(tmp_path),
                "--env",
                "PATH=/caller/bin:/usr/bin",
                "--env",
                f"HOME={tmp_path}",
                "--",
                "true",
            ]
        )
        == 0
    )
    assert submissions[-1]["env"] == {"PATH": "/caller/bin:/usr/bin", "HOME": str(tmp_path)}
    output = capsys.readouterr()
    assert output.out == "job output\n"
    assert "cobox job job-1" in output.err
    assert cli.main(["run", "--class", "eval", "--detach", "--", "sleep", "1"]) == 0
    assert submissions[-1]["env"] == {}
    assert capsys.readouterr().out == "job-1\n"
    assert cli.main(["cancel", "job-1"]) == 0
    assert capsys.readouterr().out == "cancelled job-1\n"


def test_cli_run_help_explains_explicit_environment(capsys):
    with pytest.raises(SystemExit) as error:
        cli.main(["run", "--help"])
    assert error.value.code == 0
    help_text = " ".join(capsys.readouterr().out.split())
    assert "Jobs run with cobox's installed unit PATH" in help_text
    assert "Jobs do not inherit the caller's shell environment" in help_text
    assert "--env PATH --env HOME" in help_text
    assert "KEY[=VALUE]" in help_text
    assert "forward a caller variable" in help_text


def test_cli_run_forwards_named_environment(monkeypatch):
    monkeypatch.setenv("PATH", "/caller tools:/usr/bin")
    monkeypatch.setenv("HOME", "/caller home")
    assert cli._environment(["PATH", "HOME", "EMPTY=", "OVERRIDE=explicit"]) == {
        "PATH": "/caller tools:/usr/bin",
        "HOME": "/caller home",
        "EMPTY": "",
        "OVERRIDE": "explicit",
    }


def test_cli_run_refuses_unset_environment(monkeypatch):
    monkeypatch.delenv("CALLER_MISSING", raising=False)
    with pytest.raises(ValueError, match="CALLER_MISSING is not set.*--env CALLER_MISSING=VALUE"):
        cli._environment(["CALLER_MISSING"])


def test_cli_status_and_jobs_show_serving_deployment(monkeypatch, capsys) -> None:
    monkeypatch.setattr(cli, "_client", _client)

    assert cli.main(["status"]) == 0
    output = capsys.readouterr().out
    assert "active jobs       {'build': 0" in output
    assert "slot-holding jobs" not in output
    assert "serving jobs      {'build': 1" in output
    assert cli.main(["status", "--json"]) == 0
    status_json = json.loads(capsys.readouterr().out)
    assert "jobs_slot_holding" in status_json
    assert "jobs_serving" in status_json
    assert cli.main(["jobs"]) == 0
    output = capsys.readouterr().out
    assert "ADMISSION" in output
    assert "serving" in output


def test_cli_job_show_includes_ceiling_values(monkeypatch, capsys):
    job = {
        "id": "held-job",
        "state": "queued",
        "held_reason": "load1 100.00 exceeds 72",
        "held_details": [
            {"ceiling": "load1_max", "current": 100, "threshold": 72, "comparison": ">"}
        ],
    }

    def transport(request):
        assert request.url.path == "/api/jobs/held-job"
        return httpx.Response(200, request=request, json=job)

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    assert cli.main(["job", "show", "held-job"]) == 0
    output = capsys.readouterr().out
    assert "held load1 100.00 exceeds 72" in output
    assert "load1_max current=100 threshold=72 comparison=>" in output
    assert cli.main(["job", "show", "held-job", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == job


def test_cli_jobs_shows_provider_hold_age_and_reason(monkeypatch, capsys):
    reason = "provider held for 990s: provider check transient: overloaded"

    def transport(request):
        response = _transport(request)
        if request.url.path == "/api/jobs":
            payload = response.json()
            payload[0].update(state="queued", admission_state="waiting", held_reason=reason)
            return httpx.Response(200, request=request, json=payload)
        return response

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=httpx.MockTransport(transport)
        ),
    )
    assert cli.main(["jobs"]) == 0
    output = capsys.readouterr().out
    assert "HELD REASON" in output
    assert reason in output


def test_new_cli_prints_old_daemon_payload(monkeypatch, capsys) -> None:
    def old_transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/status":
            payload = _transport(request).json()
            payload.pop("jobs_slot_holding")
            payload.pop("jobs_serving")
            return httpx.Response(200, request=request, json=payload)
        if request.url.path == "/api/jobs" and request.method == "GET":
            payload = _transport(request).json()
            for job in payload:
                job.pop("admission_state")
                job.pop("slot_holding")
                job.pop("slot_released_at")
            return httpx.Response(200, request=request, json=payload)
        return _transport(request)

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=httpx.MockTransport(old_transport)
        ),
    )

    assert cli.main(["status"]) == 0
    output = capsys.readouterr().out
    assert "active jobs       {'build': 0" in output
    assert "serving jobs      ?" in output
    assert cli.main(["jobs"]) == 0
    assert "?" in capsys.readouterr().out


@pytest.mark.parametrize("as_json", [False, True])
def test_cli_deploy_reports_allowed_retarget_reason(monkeypatch, capsys, as_json):
    reason = "Paused upload-18 will replay on resume; run fakeapp cancel upload-18"

    def transport(request):
        assert request.url.path == "/api/deployments"
        return httpx.Response(
            201,
            json={
                "deployment": {"instance": "sample", "state": "ready", "revision": "target"},
                "retarget_check": {"allowed": True, "reason": reason},
                "target_revision": "target",
            },
        )

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=httpx.MockTransport(transport)
        ),
    )
    assert cli.main(["deploy", "--rev", "target", "--fork", *(["--json"] if as_json else [])]) == 0
    output = capsys.readouterr().out
    if as_json:
        assert json.loads(output)["retarget_check"]["reason"] == reason
    else:
        assert reason in output and "deployed sample (ready)" in output


def test_cli_deploy_destroy_and_gc(monkeypatch, capsys) -> None:
    monkeypatch.setattr(cli, "_client", _client)
    assert (
        cli.main(
            [
                "deploy",
                "--rev",
                "abc123",
                "--instance",
                "sample",
                "--checkout",
                "/work/sample",
                "--source",
                "/work/source",
            ]
        )
        == 0
    )
    assert capsys.readouterr().out == "deployed sample (ready)\n"
    assert cli.main(["destroy", "sample", "--keep-data"]) == 0
    assert capsys.readouterr().out == "destroyed sample\n"
    assert cli.main(["gc", "--dry-run"]) == 0
    assert capsys.readouterr().out == ("would destroy deployment expired\n")
    assert cli.main(["gc", "--dry-run", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["dry_run"] is True
    assert payload["orphaned_garage_buckets"][0]["bucket"] == "appa-old"


def test_cli_gc_waits_for_collection_and_fails_on_errors(monkeypatch, capsys) -> None:
    timeouts = []

    def transport(request: httpx.Request) -> httpx.Response:
        timeouts.append(request.extensions["timeout"])
        return httpx.Response(
            200,
            request=request,
            json={
                "dry_run": False,
                "deployments": ["expired"],
                "orphaned_proxies": [],
                "errors": ["expired: just down failed"],
            },
        )

    def client() -> httpx.Client:
        return httpx.Client(
            base_url="http://cobox.test", timeout=20, transport=_operation_transport(transport)
        )

    monkeypatch.setattr(cli, "_client", client)
    assert cli.main(["gc"]) == 1
    captured = capsys.readouterr()
    assert captured.out == "destroyed deployment expired\n"
    assert captured.err == "gc error: expired: just down failed\n"
    assert timeouts[0]["read"] == 20
    assert timeouts[0]["write"] == 20
    assert 0 < timeouts[0]["connect"] <= 20
    assert 0 < timeouts[0]["pool"] <= 20


def test_cli_deploy_waits_for_detached_worker(monkeypatch, capsys) -> None:
    requests = []

    def transport(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path))
        if request.method == "POST":
            return httpx.Response(
                201,
                request=request,
                json={"deployment": {"instance": "sample", "state": "starting"}},
            )
        return httpx.Response(
            200,
            request=request,
            json={"instance": "sample", "state": "ready"},
        )

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    monkeypatch.setattr(cli.time, "sleep", lambda _seconds: None)
    assert cli.main(["deploy", "--rev", "abc", "--instance", "sample", "--fork"]) == 0
    assert requests == [("POST", "/api/deployments"), ("GET", "/api/deployments/sample")]
    assert capsys.readouterr().out == "deployed sample (ready)\n"


@pytest.mark.parametrize("as_json", [False, True])
@pytest.mark.parametrize("target", [None, "abc"])
def test_cli_deploy_retries_transport_error_and_fails_when_degraded(
    monkeypatch, capsys, as_json, target
) -> None:
    polls = []

    def transport(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                201,
                request=request,
                json={
                    "deployment": {"instance": "sample", "state": "starting"},
                    "target_revision": target,
                },
            )
        polls.append(request.url.path)
        if len(polls) == 1:
            raise httpx.ConnectError("daemon restarting", request=request)
        return httpx.Response(
            200,
            request=request,
            json={
                "instance": "sample",
                "state": "degraded",
                "revision": None,
                "fixture_verification": "failed",
                "fixture_verification_reason": "expected 154, got 0",
                "notes": "expected 154, got 0",
            },
        )

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    monkeypatch.setattr(cli.time, "sleep", lambda _seconds: None)
    arguments = ["deploy", "--rev", "abc", "--instance", "sample", "--fork"]
    assert cli.main(arguments + (["--json"] if as_json else [])) == 1
    assert len(polls) == 2
    output = capsys.readouterr()
    assert "deployed" not in output.out
    if as_json:
        assert (
            json.loads(output.out)["deployment"]["fixture_verification_reason"]
            == "expected 154, got 0"
        )
    assert "is degraded" in output.err
    assert "expected 154, got 0" in output.err


def test_cli_expired_heartbeat_exits_one(monkeypatch, capsys) -> None:
    monkeypatch.setattr(cli, "_client", _client)
    assert cli.main(["heartbeat", "expired"]) == 1
    assert "lease expired at 2026-09-22T10:00:00Z" in capsys.readouterr().err


def test_deploy_recipe_uses_one_automatic_decision(monkeypatch, capsys, tmp_path) -> None:
    calls = []

    def transport(request):
        calls.append((request.url.path, json.loads(request.content) if request.content else None))
        return _transport(request)

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    assert (
        cli.main(
            [
                "deploy",
                "--rev",
                "abc",
                "--instance",
                "sample",
                "--checkout",
                str(tmp_path),
                "--recipe",
                "search-smoke",
            ]
        )
        == 0
    )
    assert [path for path, _ in calls] == ["/api/version", "/api/deployments"]
    deploy = calls[1][1]
    assert deploy["recipe"] == "search-smoke"
    assert deploy["fixture"] is None
    assert deploy["checkout"] == str(tmp_path)
    assert "deployed sample" in capsys.readouterr().out


def test_deploy_recipe_blocked_returns_immediately(monkeypatch, tmp_path) -> None:
    calls = []

    def transport(request):
        calls.append(request.url.path)
        if request.url.path == "/api/deployments":
            return httpx.Response(
                409, request=request, json={"detail": "no_ready_fixture: build deliberately"}
            )
        return _transport(request)

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    assert (
        cli.main(
            [
                "deploy",
                "--rev",
                "abc",
                "--instance",
                "sample",
                "--checkout",
                str(tmp_path),
                "--recipe",
                "search-smoke",
            ]
        )
        == 1
    )
    assert calls == ["/api/version", "/api/deployments"]


def test_format_bytes_uses_mib_below_one_gib() -> None:
    assert cli._format_bytes(512 * 1024**2) == "512.0 MiB"
    assert cli._format_bytes(1024**3) == "1.0 GiB"


def test_cli_fixture_commands(monkeypatch, capsys, tmp_path) -> None:
    monkeypatch.setattr(cli, "_client", _client)
    assert cli.main(["fixture", "ls", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["id"] == "search-smoke-id"
    assert cli.main(["fixture", "show", "search-smoke-id"]) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "ready"
    assert (
        cli.main(
            [
                "fixture",
                "build",
                "--recipe",
                "search-smoke",
                "--rev",
                "abc",
                "--source",
                str(tmp_path),
            ]
        )
        == 0
    )
    assert "fixture-job" in capsys.readouterr().out
    assert cli.main(["fixture", "ensure", "--recipe", "search-smoke", "--rev", "abc"]) == 0
    assert capsys.readouterr().out == "search-smoke-id\n"
    with pytest.raises(SystemExit, match="2"):
        cli.parser().parse_args(["fixture", "capture"])
    with pytest.raises(SystemExit, match="2"):
        cli.parser().parse_args(
            [
                "deploy",
                "--rev",
                "abc",
                "--instance",
                "sample",
                "--fork",
                "--recipe",
                "search-smoke",
                "--fixture",
                "exact-id",
            ]
        )
    assert cli.main(["fixture", "receipts", "search-smoke-id", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["result"] == "ok"
    assert cli.main(["fixture", "receipts", "search-smoke-id"]) == 0
    assert '"tenant count mismatch"' in capsys.readouterr().out
    assert cli.main(["fixture", "verify", "sample"]) == 0
    assert capsys.readouterr().out == "verified sample (ok)\n"
    assert cli.main(["fixture", "rm", "search-smoke-id"]) == 0
    assert capsys.readouterr().out == "removed search-smoke-id\n"


def test_cli_fixture_build_fresh_flag_and_reuse_messages(monkeypatch, capsys, tmp_path) -> None:
    sent = []

    def transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/fixtures/build" and request.method == "POST":
            payload = json.loads(request.content)
            sent.append(payload)
            if payload["fresh"]:
                return httpx.Response(
                    201,
                    request=request,
                    json={
                        "fixture": {"id": "fx-fresh", "state": "building"},
                        "job": {"id": "job-fresh"},
                        "reused": False,
                    },
                )
            if payload["instance"] == "pending-case":
                return httpx.Response(
                    201,
                    request=request,
                    json={
                        "fixture": {"id": "fx-pending", "state": "building"},
                        "job": {"id": "job-pending"},
                        "reused": True,
                    },
                )
            return httpx.Response(
                201,
                request=request,
                json={
                    "fixture": {"id": "fx-ready", "state": "ready"},
                    "job": None,
                    "reused": True,
                },
            )
        return _transport(request)

    @contextmanager
    def client(*, read_only: bool = False):
        yield httpx.Client(base_url="http://cobox.test", transport=_operation_transport(transport))

    monkeypatch.setattr(cli, "_client", client)
    assert (
        cli.main(["fixture", "build", "--recipe", "r", "--rev", "HEAD", "--source", str(tmp_path)])
        == 0
    )
    assert "fixture fx-ready is already ready" in capsys.readouterr().out
    assert (
        cli.main(
            [
                "fixture",
                "build",
                "--recipe",
                "r",
                "--rev",
                "HEAD",
                "--source",
                str(tmp_path),
                "--instance",
                "pending-case",
            ]
        )
        == 0
    )
    assert "fixture fx-pending is already building as cobox job job-pending" in (
        capsys.readouterr().out
    )
    assert (
        cli.main(
            [
                "fixture",
                "build",
                "--recipe",
                "r",
                "--rev",
                "HEAD",
                "--source",
                str(tmp_path),
                "--fresh",
            ]
        )
        == 0
    )
    assert "building fx-fresh as cobox job job-fresh" in capsys.readouterr().out
    assert [payload["fresh"] for payload in sent] == [False, False, True]


def test_release_requires_id_or_instance_and_owner() -> None:
    # argparse reports malformed command combinations before any HTTP request.
    try:
        cli.main(["release", "--instance", "sample"])
    except SystemExit as error:
        assert error.code == 2
    else:
        raise AssertionError("release accepted an incomplete selector")


def test_cli_gc_dry_run_explains_deployments_and_proxies(monkeypatch, capsys) -> None:
    result = {
        "dry_run": True,
        "deployments": ["failed"],
        "orphaned_proxies": ["tilt-ui-proxy-old"],
        "reasons": {
            "failed": "degraded with no active lease or work job",
            "tilt-ui-proxy-old": "orphaned Tilt UI proxy; namespace disappeared",
        },
        "errors": [],
    }

    def client() -> httpx.Client:
        return httpx.Client(
            base_url="http://cobox.test",
            transport=_operation_transport(lambda request: httpx.Response(200, json=result)),
        )

    monkeypatch.setattr(cli, "_client", client)
    assert cli.main(["gc", "--dry-run"]) == 0
    assert capsys.readouterr().out == (
        "would destroy deployment failed: degraded with no active lease or work job\n"
    )
    assert cli.main(["gc", "--dry-run", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == result


@pytest.mark.parametrize("retry_terminal_failures", [False, True])
def test_fixture_resume_forwards_prepare_arguments_and_discard(
    monkeypatch, capsys, retry_terminal_failures
):
    requests = []

    def handle(request):
        requests.append(
            (request.url.path, json.loads(request.content) if request.content else None)
        )
        if request.url.path.endswith("/resume"):
            return httpx.Response(
                201, json={"fixture": {"id": "sample"}, "job": {"id": "resume-job"}}
            )
        assert request.extensions["timeout"]["read"] == 15 * 60
        return httpx.Response(200, json={"instance": "build", "state": "gone"})

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://cobox.test", transport=httpx.MockTransport(handle)),
    )
    assert (
        cli.main(
            [
                "fixture",
                "resume",
                "sample",
                "--prepare-arg=--prepare-concurrency",
                "--prepare-arg=16",
                *(["--retry-terminal-failures"] if retry_terminal_failures else []),
            ]
        )
        == 0
    )
    assert capsys.readouterr().out == "resuming sample as cobox job resume-job\n"
    assert requests[-1] == (
        "/api/fixtures/sample/resume",
        {
            "prepare_args": [
                "--prepare-concurrency",
                "16",
                *(["--retry-terminal-failures"] if retry_terminal_failures else []),
            ]
        },
    )
    assert cli.main(["fixture", "discard", "sample"]) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "gone"
    assert requests[-1] == ("/api/fixtures/sample/discard", None)


@pytest.mark.parametrize("as_json", [False, True])
def test_fixture_listing_shows_failed_builds_with_non_gone_deployments(
    monkeypatch, capsys, as_json
):
    fixtures = [
        {
            "id": f"fixture-{instance}",
            "provenance": provenance,
            "state": state,
            "built_from_instance": instance,
            "notes": "inspect manually",
        }
        for instance, provenance, state in [
            ("starting", "build", "failed"),
            ("ordinary-ready", "build", "failed"),
            ("retained", "build", "failed"),
            ("gone", "build", "failed"),
            ("missing", "build", "failed"),
            ("capture", "capture", "failed"),
            ("building", "build", "building"),
        ]
    ]
    deployments = [
        {"instance": instance, "state": state, "owner": "casey"}
        for instance, state in [
            ("starting", "starting"),
            ("ordinary-ready", "ready"),
            ("retained", "retained"),
            ("gone", "gone"),
            ("capture", "ready"),
            ("building", "ready"),
        ]
    ]
    requests = []

    def transport(request):
        requests.append((request.method, request.url.path))
        return httpx.Response(
            200, json=fixtures if request.url.path == "/api/fixtures" else deployments
        )

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    assert cli.main(["fixture", "ls", "--failed-builds", *(["--json"] if as_json else [])]) == 0
    output = capsys.readouterr().out
    if as_json:
        result = json.loads(output)
        assert [item["built_from_instance"] for item in result] == [
            "starting",
            "ordinary-ready",
            "retained",
        ]
        assert [item["deployment_state"] for item in result] == ["starting", "ready", "retained"]
    else:
        assert "INSTANCE" in output and "DEPLOYMENT" in output
        for name in ["fixture-starting", "fixture-ordinary-ready", "fixture-retained"]:
            assert name in output
        for name in ["fixture-gone", "fixture-missing", "fixture-capture", "fixture-building"]:
            assert name not in output
    assert requests == [("GET", "/api/fixtures"), ("GET", "/api/deployments")]


def test_deploy_recipe_reports_server_collision_before_work(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(
        "cobox.hangar.discovery.Discovery.namespace_names", lambda self: {"appa-demo5k4"}
    )

    def transport(request):
        calls.append(request.url.path)
        if request.url.path == "/api/version":
            return _transport(request)
        return httpx.Response(409, request=request, json={"detail": "live instance 'erb5k4'"})

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    assert (
        cli.main(
            [
                "deploy",
                "--rev",
                "abc",
                "--instance",
                "fig4542-gc",
                "--fork",
                "--recipe",
                "search-smoke",
            ]
        )
        == 1
    )
    assert calls == ["/api/version", "/api/deployments"]
    assert "live instance 'erb5k4'" in capsys.readouterr().err


def test_cli_gc_reports_cache_fallback_and_rule_inputs(monkeypatch, capsys):
    reason = (
        "pr_dead_idle: PR closed; idle at least 3d; last use=2026-09-01T00:00:00Z; "
        "PR=closed fetched=2026-09-29T00:00:00Z; paused since=None"
    )
    result = {
        "deployments": ["sample"],
        "orphaned_proxies": [],
        "errors": [],
        "reasons": {"sample": reason},
        "pr_refresh": {"source": "cache", "warning": "GitHub PR refresh failed; using cache"},
    }
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://test",
            transport=_operation_transport(lambda request: httpx.Response(200, json=result)),
        ),
    )
    assert cli.main(["gc", "--dry-run"]) == 0
    assert capsys.readouterr().out == (
        "gc PR state: GitHub PR refresh failed; using cache\n"
        f"would destroy deployment sample: {reason}\n"
    )
    assert cli.main(["gc", "--dry-run", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == result


@pytest.mark.parametrize("release", [False, True])
def test_cli_deploy_sends_build_mode(monkeypatch, capsys, release):
    def transport(request):
        assert request.url.path == "/api/deployments"
        assert json.loads(request.content)["release"] is release
        return httpx.Response(201, json={"deployment": {"instance": "sample", "state": "ready"}})

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    assert cli.main(["deploy", "--rev", "main", "--fork", *(["--release"] if release else [])]) == 0
    assert "deployed sample" in capsys.readouterr().out


def test_status_and_ls_show_build_mode(monkeypatch, capsys):
    def transport(request):
        response = _transport(request)
        if request.url.path == "/api/status":
            return httpx.Response(
                200,
                json=response.json()
                | {
                    "deployments": [
                        {"instance": "sample", "state": "ready", "build_mode": "release"}
                    ]
                },
            )
        return response

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )
    for command in ("status", "ls"):
        assert cli.main([command]) == 0
        output = capsys.readouterr().out
        assert "BUILD MODE" in output and "release" in output
        assert cli.main([command, "--json"]) == 0
        value = json.loads(capsys.readouterr().out)
        deployments = value["deployments"] if command == "status" else value
        assert deployments[0]["build_mode"] == "release"


@pytest.mark.parametrize("as_json", [False, True])
def test_cli_show_reports_fixture_verification_without_mutating(monkeypatch, capsys, as_json):
    deployment = _transport(httpx.Request("GET", "http://cobox.test/api/deployments")).json()[0]
    reason = "Qdrant tenant shard tenant point count differs: expected 154, got 0"
    deployment.update(
        state="degraded",
        fixture_id="fixture",
        fixture_verification="failed",
        fixture_verification_reason=reason,
        notes=reason,
    )
    requests = []

    def transport(request):
        requests.append((request.method, request.url.path))
        return httpx.Response(200, json=deployment)

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=httpx.MockTransport(transport)
        ),
    )
    assert cli.main(["show", "sample"] + (["--json"] if as_json else [])) == 0
    assert requests == [("GET", "/api/deployments/sample")]
    output = capsys.readouterr().out
    if as_json:
        assert json.loads(output)["fixture_verification"] == "failed"
        assert json.loads(output)["fixture_verification_reason"] == reason
    else:
        assert "VERIFICATION" in output and "failed" in output and reason in output


@pytest.mark.parametrize("failure", ["connect", "unavailable", "missing"])
def test_cli_show_uses_shared_request_error_handling(monkeypatch, capsys, failure):
    calls = []
    deployment = _transport(httpx.Request("GET", "http://cobox.test/api/deployments")).json()[0]

    def transport(request):
        calls.append(request.url.path)
        if failure == "missing":
            return httpx.Response(404, json={"detail": "deployment missing"})
        if len(calls) == 1:
            if failure == "connect":
                raise httpx.ConnectError("connection refused", request=request)
            return httpx.Response(503, json={"detail": "daemon unavailable"})
        return httpx.Response(200, json=deployment)

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=httpx.MockTransport(transport)
        ),
    )
    monkeypatch.setattr("cobox.core.http.time.sleep", lambda _: None)
    assert cli.main(["show", "sample", "--json"]) == (1 if failure == "missing" else 0)
    assert calls == ["/api/deployments/sample"] * (1 if failure == "missing" else 2)
    output = capsys.readouterr()
    if failure == "missing":
        assert "cobox: deployment missing" in output.err
    else:
        assert json.loads(output.out) == {
            **deployment,
            "ingress_url": "http://app-sample.figs.test:8088",
        }


@pytest.mark.parametrize("dry_run", [False, True])
def test_gc_prints_reclaim_and_unclaimed_sections(monkeypatch, capsys, dry_run):
    result = {
        "dry_run": dry_run,
        "deployments": [],
        "errors": [],
        "reclaim": [
            {"instance": "gone", "resource": "database owned", "evidence": "stamp matches gone uid"}
        ],
        "unclaimed": [
            {
                "kind": "database",
                "name": "manual",
                "reason": "connections=2; owner unconfirmed",
                "owner": "unknown",
                "cost": {"connections": 2},
                "next": "ask its owner",
            }
        ],
        "service_owned": [
            dict(
                kind="database",
                name="store",
                service="results-store",
                unit="example-store.service",
                load_state="loaded",
                active_state="inactive",
                cost=dict(size_bytes=4096, connections=2),
                next="retire its unit",
            )
        ],
    }
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test",
            transport=_operation_transport(lambda request: httpx.Response(200, json=result)),
        ),
    )
    args = ["gc", *(["--dry-run"] if dry_run else [])]
    assert cli.main(args) == 0
    output = capsys.readouterr().out
    assert "reclaim:\n" in output and "unclaimed:\n" in output
    action = "would reclaim" if dry_run else "reclaimed"
    assert f"{action} database owned (gone): stamp matches gone uid" in output
    assert "database manual: connections=2; owner unconfirmed; next: ask its owner" in output
    assert output.index("unclaimed:\n") < output.index("service_owned:\n")
    assert (
        "  database store: owned by service results-store "
        "(unit example-store.service, loaded/inactive; size_bytes=4096, connections=2); "
        "next: retire its unit"
    ) in output
    assert cli.main([*args, "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == result


def _fake_clock(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(cli.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    return clock


def _deploy_client(monkeypatch, transport):
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )


def test_cli_deploy_waits_for_daemon_verdict_without_client_deadline(monkeypatch, capsys) -> None:
    clock = _fake_clock(monkeypatch)
    admitted_at = 4 * 60 * 60

    def transport(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                201,
                request=request,
                json={"deployment": {"instance": "sample", "state": "starting"}},
            )
        if request.url.path == "/api/jobs":
            state = "queued" if clock[0] < admitted_at else "running"
            job = {"id": "start", "class": "build", "deployment_instance": "sample", "state": state}
            return httpx.Response(
                200, request=request, json=[job] if request.url.params["state"] == state else []
            )
        assert request.url.path == "/api/deployments/sample"
        state = "ready" if clock[0] >= admitted_at + 300 else "starting"
        return httpx.Response(200, request=request, json={"instance": "sample", "state": state})

    _deploy_client(monkeypatch, transport)
    assert cli.main(["deploy", "--rev", "abc", "--instance", "sample", "--fork"]) == 0
    assert capsys.readouterr().out == "deployed sample (ready)\n"
    assert clock[0] >= admitted_at + 300


def test_cli_deploy_wait_reports_daemon_failure(monkeypatch, capsys) -> None:
    clock = _fake_clock(monkeypatch)
    admitted_at = 600

    def transport(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                201,
                request=request,
                json={"deployment": {"instance": "sample", "state": "starting"}},
            )
        if request.url.path == "/api/jobs":
            queued = request.url.params["state"] == "queued" and clock[0] < admitted_at
            job = {"id": "start", "class": "build", "deployment_instance": "sample"}
            return httpx.Response(200, request=request, json=[job] if queued else [])
        return httpx.Response(
            200,
            request=request,
            json={
                "instance": "sample",
                "state": "starting",
                "readiness_failure": "ceiling expired; next: cobox destroy sample"
                if clock[0] >= admitted_at + 4 * 60 * 60
                else None,
            },
        )

    _deploy_client(monkeypatch, transport)
    assert cli.main(["deploy", "--rev", "abc", "--instance", "sample", "--fork"]) == 1
    assert "ceiling expired; next: cobox destroy sample" in capsys.readouterr().err
    assert clock[0] >= admitted_at + 4 * 60 * 60


def test_cli_retarget_waits_for_terminal_job_without_client_deadline(monkeypatch, capsys) -> None:
    clock = _fake_clock(monkeypatch)
    admitted_at = 4 * 60 * 60
    deployment = {"instance": "sample", "state": "ready", "revision": "abc"}

    def transport(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                201,
                request=request,
                json={
                    "deployment": deployment,
                    "action": "retarget",
                    "job": {"id": "rt"},
                    "target_revision": "abc",
                },
            )
        if request.url.path == "/api/jobs/rt":
            if clock[0] < admitted_at:
                state = "queued"
            elif clock[0] < admitted_at + 300:
                state = "running"
            else:
                state = "succeeded"
            return httpx.Response(200, request=request, json={"id": "rt", "state": state})
        return httpx.Response(200, request=request, json=deployment)

    _deploy_client(monkeypatch, transport)
    assert cli.main(["deploy", "--rev", "abc", "--instance", "sample", "--fork"]) == 0
    assert clock[0] >= admitted_at + 300


def test_cli_retarget_wait_pauses_while_stopping_with_a_queued_build_job(
    monkeypatch, capsys
) -> None:
    clock = _fake_clock(monkeypatch)
    admitted_at = 4 * 60 * 60
    finished_at = admitted_at + 300
    job_lists = []

    def transport(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                201,
                request=request,
                json={
                    "deployment": {"instance": "sample", "state": "stopping", "revision": None},
                    "action": "retarget",
                    "job": {"id": "rt"},
                    "target_revision": "abc",
                },
            )
        if request.url.path == "/api/jobs":
            job_lists.append(clock[0])
            state = "queued" if clock[0] < admitted_at else "running"
            job = {"id": "rt", "class": "build", "deployment_instance": "sample", "state": state}
            return httpx.Response(
                200, request=request, json=[job] if request.url.params["state"] == state else []
            )
        if request.url.path == "/api/jobs/rt":
            return httpx.Response(200, request=request, json={"id": "rt", "state": "succeeded"})
        if clock[0] < finished_at:
            return httpx.Response(
                200, request=request, json={"instance": "sample", "state": "stopping"}
            )
        return httpx.Response(
            200, request=request, json={"instance": "sample", "state": "ready", "revision": "abc"}
        )

    _deploy_client(monkeypatch, transport)
    assert cli.main(["deploy", "--rev", "abc", "--instance", "sample", "--fork"]) == 0
    assert clock[0] >= finished_at
    assert job_lists == []


def test_deploy_shows_waiting_during_a_resume_operation(monkeypatch, capsys):
    clock = _fake_clock(monkeypatch)
    final = {"deployment": {"instance": "sample", "state": "ready", "revision": "abc"}}

    def transport(request):
        if request.method == "POST":
            return httpx.Response(
                202,
                request=request,
                json={
                    "deployment": {
                        "instance": "sample",
                        "state": "stopping",
                        "readiness_reason": "restoring workloads",
                        "waiting": "pool A",
                    },
                    "operation": {
                        "id": "resume",
                        "state": "running",
                        "action": "resume",
                        "instance": "sample",
                    },
                },
            )
        if request.url.path == "/api/operations/resume":
            return httpx.Response(
                200,
                request=request,
                json={
                    "id": "resume",
                    "state": "running" if clock[0] < 3 else "succeeded",
                    "result": final,
                },
            )
        assert request.url.path == "/api/deployments/sample"
        return httpx.Response(
            200,
            request=request,
            json={
                "instance": "sample",
                "state": "stopping",
                "notes": "resume requested",
                "readiness_reason": "restoring workloads",
                "waiting": "pool A" if clock[0] == 0 else "pool B",
            },
        )

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=httpx.MockTransport(transport)
        ),
    )
    assert cli.main(["deploy", "--rev", "abc", "--instance", "sample", "--fork"]) == 0
    text = capsys.readouterr().err
    assert text.count("restoring workloads") == 1
    assert text.count("pool A") == 1 and text.count("pool B") == 1


@pytest.mark.parametrize("revision", [None, "abc"])
def test_cli_ready_revision_grace_is_bounded(monkeypatch, capsys, revision):
    clock = _fake_clock(monkeypatch)

    def transport(request):
        assert clock[0] <= 60
        row = {"instance": "sample", "state": "ready", "revision": revision}
        return httpx.Response(
            200,
            request=request,
            json={"deployment": row, "target_revision": "abc"} if request.method == "POST" else row,
        )

    _deploy_client(monkeypatch, transport)
    assert cli.main(["deploy", "--rev", "abc", "--instance", "sample", "--fork"]) == (
        1 if revision is None else 0
    )
    output = capsys.readouterr()
    if revision is None:
        assert clock[0] == 60 and "did not reach target revision" in output.err
    else:
        assert clock[0] == 0


@pytest.mark.parametrize("state", ["unknown", "degraded", "paused", "gone", "retained"])
def test_cli_deploy_ends_on_other_daemon_states(monkeypatch, capsys, state):
    clock = _fake_clock(monkeypatch)
    row = {"instance": "sample", "state": state, "notes": "daemon verdict"}
    _deploy_client(
        monkeypatch, lambda request: httpx.Response(200, request=request, json={"deployment": row})
    )
    assert cli.main(["deploy", "--rev", "abc", "--instance", "sample", "--fork"]) == 1
    assert clock[0] == 0
    assert f"is {state}: daemon verdict" in capsys.readouterr().err


def test_cli_retarget_refreshes_stale_deployment_after_job_finishes(monkeypatch, capsys):
    clock = _fake_clock(monkeypatch)
    old = dict(instance="sample", state="stopping", revision="old", readiness_failure="old failure")
    fresh = dict(instance="sample", state="ready", revision="new", readiness_failure=None)
    reads = []

    def transport(request):
        if request.method == "POST":
            answer = {
                "deployment": old,
                "action": "retarget",
                "job": {"id": "rt"},
                "target_revision": "new",
            }
        elif request.url.path == "/api/jobs/rt":
            answer = {"id": "rt", "state": "succeeded" if clock[0] >= 10 else "running"}
        else:
            reads.append(clock[0])
            answer = fresh
        return httpx.Response(200, request=request, json=answer)

    _deploy_client(monkeypatch, transport)
    assert cli.main(["deploy", "--rev", "new", "--instance", "sample", "--fork", "--json"]) == 0
    assert reads == [10]
    assert json.loads(capsys.readouterr().out)["deployment"] == fresh


def test_cli_run_deploy_admit_and_fixture_build_forward_demand_and_background(
    monkeypatch, tmp_path, capsys
):
    sent: list[tuple[str, dict]] = []

    def transport(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            sent.append((request.url.path, json.loads(request.content)))
            if request.url.path == "/api/jobs":
                return httpx.Response(201, json={"id": "job-1", "state": "succeeded"})
            if request.url.path == "/api/deployments":
                return httpx.Response(
                    201, json={"deployment": {"instance": "sample", "state": "ready"}}
                )
            if request.url.path == "/api/fixtures/build":
                return httpx.Response(
                    201,
                    json={
                        "fixture": {"id": "fx-1", "state": "building"},
                        "job": {"id": "job-fx"},
                        "reused": False,
                    },
                )
        if request.url.path == "/api/deployments/sample":
            return httpx.Response(404)
        if request.url.path == "/api/jobs/job-1":
            return httpx.Response(200, json={"id": "job-1", "state": "succeeded"})
        return httpx.Response(200, json={})

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://cobox.test", transport=_operation_transport(transport)
        ),
    )

    assert (
        cli.main(
            [
                "run",
                "--class",
                "other",
                "--detach",
                "--demand",
                "ram=2GiB,cpu=1.5",
                "--background",
                "--",
                "/bin/true",
            ]
        )
        == 0
    )
    assert (
        cli.main(
            [
                "deploy",
                "--rev",
                "main",
                "--fork",
                "--demand",
                '{"ram_bytes": 1073741824, "cpu_cores": 2}',
                "--background",
            ]
        )
        == 0
    )
    assert (
        cli.main(
            [
                "fixture",
                "build",
                "--recipe",
                "corpus",
                "--rev",
                "HEAD",
                "--source",
                str(tmp_path),
                "--demand",
                "ram=4GiB,cpu=2,store.default=6",
                "--background",
            ]
        )
        == 0
    )
    assert (
        cli.main(
            [
                "admit",
                "--instance",
                "sample",
                "--checkout",
                str(tmp_path),
                "--pid",
                "1234",
                "--demand",
                "ram=1GiB,cpu=1",
                "--background",
            ]
        )
        == 0
    )

    assert sent[0][0] == "/api/jobs"
    assert sent[0][1]["demand"] == {"ram_bytes": 2 * 1024**3, "cpu_cores": 1.5}
    assert sent[0][1]["priority"] == "background"

    assert sent[1][0] == "/api/deployments"
    assert sent[1][1]["demand"] == {"ram_bytes": 1024**3, "cpu_cores": 2.0}
    assert sent[1][1]["priority"] == "background"

    assert sent[2][0] == "/api/fixtures/build"
    assert sent[2][1]["demand"] == {
        "ram_bytes": 4 * 1024**3,
        "cpu_cores": 2.0,
        "store_connections": {"default": 6},
    }
    assert sent[2][1]["priority"] == "background"

    assert sent[3][0] == "/api/jobs"
    assert sent[3][1]["demand"] == {"ram_bytes": 1024**3, "cpu_cores": 1.0}
    assert sent[3][1]["priority"] == "background"

    # Invalid --demand fails fast at CLI argument validation without calling the daemon.
    with pytest.raises(SystemExit) as bad_exit:
        cli.main(["run", "--class", "other", "--demand", "ram=bogus", "--", "/bin/true"])
    assert bad_exit.value.code == 2


def test_cobox_help_hides_internal_commands_and_suppress_markers(monkeypatch, capsys) -> None:
    import sys

    monkeypatch.setattr(sys, "argv", ["cobox", "--help"])
    p = cli.parser()
    help_text = p.format_help()
    assert "==SUPPRESS==" not in help_text
    for internal in ("_deploy", "_lifecycle", "_admission-hold"):
        assert internal not in help_text
    assert "run the cobox daemon" in help_text
    assert "scale an idle deployment to zero and keep its data" in help_text
    assert "hold a deployment against GC deletion" in help_text
    assert "clear a deployment's GC deletion hold" in help_text
    assert "collect cobox resources by retention rule" in help_text

    # Internal worker subcommands remain parseable.
    assert p.parse_args(["_deploy", "{}"]).command == "_deploy"
    assert p.parse_args(["_lifecycle", "op-1"]).command == "_lifecycle"
    hold_args = p.parse_args(
        ["_admission-hold", "--instance", "demo", "--pid", "1234", "--timeout", "10m"]
    )
    assert hold_args.command == "_admission-hold" and hold_args.instance == "demo"

    # Invalid subcommand errors must not leak internal worker names either.
    with pytest.raises(SystemExit) as bad_cmd:
        p.parse_args(["bogus"])
    assert bad_cmd.value.code == 2
    bad_err = capsys.readouterr().err
    assert "invalid choice: 'bogus'" in bad_err
    for internal in ("_deploy", "_lifecycle", "_admission-hold"):
        assert internal not in bad_err


def test_cobox_stderr_prefix_and_html_dashboard_branding(tmp_path, monkeypatch, capsys) -> None:
    import sys

    from cobox import daemon
    from cobox.core.config import load_defaults
    from cobox.core.db import Database, migrate
    from cobox.core.ledger import Ledger
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.tower.jobs import JobManager

    monkeypatch.setattr(sys, "argv", ["cobox", "init", "--image-path", "/tmp/x"])
    assert cli.main(["init", "--image-path", "/tmp/x"]) == 1
    err = capsys.readouterr().err
    assert err.startswith("cobox: ")
    assert "cobox init --cow-image" in err

    # Verify HTML dashboard uses cobox title and heading.
    from dataclasses import replace

    cfg = replace(load_defaults(), state_dir=tmp_path / "state", daemon_id="t001")
    migrate(cfg.database_path)
    ledger = Ledger(Database(cfg.database_path), config=cfg)
    manager = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger))
    page = daemon._page(ledger, Discovery(cfg), manager)
    assert "<title>cobox</title>" in page
    assert "<h1>cobox</h1>" in page
    assert page.count("<title>") == 1
    assert page.count("<h1>") == 1
