"""Generic recorded-process teardown and caller-checkout ownership."""

import json
import os
import select
import signal
import subprocess
import sys
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app_support import git
from test_provision import provisioner as provisioner

from cobox.hangar.app import AppContractError
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner, ProvisionError

REAL_PREPARE = Provisioner._prepare_checkout


@pytest.fixture
def stack_process(config, ledger, managed, app_repo, tmp_path, monkeypatch):
    row = managed()
    command = ["python3", "adapter.py", "start", "--instance", row.instance]
    pid = 4242
    proc = tmp_path / "proc" / str(pid)
    proc.mkdir(parents=True)
    cmdline = proc / "cmdline"
    cmdline.write_bytes(b"\0".join(arg.encode() for arg in command) + b"\0")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET kind='registered', fork_created=0, "
            "unit_name=NULL, tilt_pid=?, stack_command=?",
            (pid, json.dumps(command)),
        )
    worker = Provisioner(config, ledger, Discovery(config, proc_root=tmp_path / "proc"))
    signals, closed = [], []
    fd = 123
    monkeypatch.setattr(
        os, "pidfd_open", lambda candidate: fd if candidate == pid else pytest.fail("wrong PID")
    )
    close = os.close
    monkeypatch.setattr(
        os, "close", lambda value: closed.append(value) if value == fd else close(value)
    )
    monkeypatch.setattr(
        signal, "pidfd_send_signal", lambda value, sig: signals.append((value, sig))
    )
    readiness = iter([[], [fd]])
    monkeypatch.setattr(select, "select", lambda *args: (next(readiness), [], []))
    return worker, ledger.get_deployment(row.instance), cmdline, signals, closed


@pytest.mark.parametrize("kind", ["registered", "adopted", "cobox"])
def test_recorded_stack_stops_before_adapter_teardown(stack_process, monkeypatch, kind):
    worker, row, cmdline, signals, closed = stack_process
    with worker.ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET kind=?", (kind,))
    from cobox.hangar.app import Adapter

    original = Adapter.stop

    def stop(adapter, *args, **kwargs):
        assert signals == [(123, signal.SIGTERM)] and closed == [123]
        return original(adapter, *args, **kwargs)

    monkeypatch.setattr(Adapter, "stop", stop)
    assert worker.destroy(row.instance)["state"] == "gone"


def test_recorded_stack_escalates_to_kill(stack_process, monkeypatch):
    worker, row, cmdline, signals, closed = stack_process
    readiness = iter([[], [], [123]])
    monkeypatch.setattr(select, "select", lambda *a: (next(readiness), [], []))
    assert worker.destroy(row.instance, keep_data=True)["state"] == "gone"
    assert signals == [(123, signal.SIGTERM), (123, signal.SIGKILL)] and closed == [123]


@pytest.mark.parametrize(
    "args",
    [
        ["python3", "adapter.py", "start", "--instance", "other"],
        ["unrelated", "adapter.py", "start", "--instance", "sample"],
        ["python3", "adapter.py", "stop", "--instance", "sample"],
        ["python3", "adapter.py", "start"],
    ],
)
def test_recorded_stack_cmdline_mismatch_refuses_teardown(stack_process, monkeypatch, args):
    worker, row, cmdline, signals, closed = stack_process
    cmdline.write_bytes(b"\0".join(arg.encode() for arg in args) + b"\0")
    monkeypatch.setattr(select, "select", lambda *a: ([], [], []))
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.stop", lambda *a, **k: pytest.fail("mismatched stop")
    )
    with pytest.raises(ProvisionError, match="refusing teardown"):
        worker.destroy(row.instance)
    assert not signals and closed == [123]


@pytest.mark.parametrize("failure", ["inspect", "signal", "timeout", "cmdline"])
def test_recorded_stack_shutdown_failure_refuses_teardown(stack_process, monkeypatch, failure):
    worker, row, cmdline, signals, closed = stack_process

    def denied(*args):
        raise PermissionError("permission denied")

    if failure == "inspect":
        monkeypatch.setattr(os, "pidfd_open", denied)
    elif failure == "signal":
        monkeypatch.setattr(signal, "pidfd_send_signal", denied)
    elif failure == "cmdline":
        monkeypatch.setattr(Path, "read_bytes", denied)
        monkeypatch.setattr(select, "select", lambda *a: ([], [], []))
    else:
        monkeypatch.setattr(select, "select", lambda *a: ([], [], []))
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.stop", lambda *a, **k: pytest.fail("failed process stop")
    )
    with pytest.raises(ProvisionError, match="refusing teardown"):
        worker.destroy(row.instance)


@pytest.mark.parametrize("gone", ["missing", "exited"])
def test_recorded_stack_already_gone_allows_teardown(stack_process, monkeypatch, gone):
    worker, row, cmdline, signals, closed = stack_process

    def missing(*a):
        raise ProcessLookupError()

    if gone == "missing":
        monkeypatch.setattr(os, "pidfd_open", missing)
    else:
        monkeypatch.setattr(select, "select", lambda *a: ([123], [], []))
    assert worker.destroy(row.instance)["state"] == "gone"
    assert not signals and closed == ([] if gone == "missing" else [123])


@pytest.mark.parametrize("ignore_term", [False, True])
def test_destroy_waits_for_real_recorded_process_exit(
    config, ledger, managed, app_repo, tmp_path, monkeypatch, ignore_term
):
    ready = tmp_path / "process-ready"
    script = (
        "import signal\nfrom pathlib import Path\n"
        + ("signal.signal(signal.SIGTERM, signal.SIG_IGN)\n" if ignore_term else "")
        + f"Path({str(ready)!r}).touch()\nwhile True: signal.pause()\n"
    )
    process = subprocess.Popen([sys.executable, "-c", script], cwd=app_repo)
    try:
        deadline = time.monotonic() + 5
        while not ready.exists():
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(0.01)
        row = managed()
        discovery = Discovery(config)
        ledger.record_stack_process(
            row.instance, process.pid, discovery.process_command(process.pid)
        )
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET kind='registered', unit_name=NULL, fork_created=0"
            )
        from cobox.hangar.app import Adapter

        original = Adapter.stop

        def stop(adapter, *a, **k):
            assert process.poll() == -(signal.SIGKILL if ignore_term else signal.SIGTERM)
            return original(adapter, *a, **k)

        monkeypatch.setattr(Adapter, "stop", stop)
        # Destroy waits up to 5 seconds after each signal. A process that ignores SIGTERM
        # still escalates to SIGKILL after a shortened wait, so the test need not wait 5s.
        monkeypatch.setattr(
            "cobox.hangar.provision.select",
            SimpleNamespace(
                select=lambda r, w, x, timeout: select.select(r, w, x, min(timeout, 0.5))
            ),
        )
        assert Provisioner(config, ledger, discovery).destroy(row.instance)["state"] == "gone"
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)


def test_recorded_pid_without_command_requires_fresh_app_confirmation(
    stack_process, app_repo, adapter_overrides
):
    worker, row, cmdline, signals, closed = stack_process
    worker.discovery.config = replace(worker.config, repository=app_repo)
    with worker.ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET stack_command=NULL")
    adapter_overrides(
        discover={
            "json": {
                "schema": 1,
                "stacks": [
                    dict(instance=row.instance, checkout=str(app_repo), pid=row.supervisor_pid)
                ],
            }
        }
    )
    assert worker.destroy(row.instance)["state"] == "gone"
    assert signals == [(123, signal.SIGTERM)]


@pytest.mark.parametrize("failure", ["adapter", "protection", "gone-fork-cleanup"])
def test_failure_before_destroy_does_not_create_failure_or_revive_gone(
    provisioner, ledger, managed, monkeypatch, failure
):
    row = managed()
    if failure == "gone-fork-cleanup":
        row = ledger.set_deployment_state(row.instance, "gone")
        monkeypatch.setattr(
            provisioner, "_remove_fork", Mock(side_effect=ProvisionError("cleanup failed"))
        )
    elif failure == "adapter":
        monkeypatch.setattr(
            "cobox.hangar.provision.in_checkout",
            Mock(side_effect=AppContractError("manifest unreadable")),
        )
    else:
        get = ledger.get_deployment
        calls = []

        def protected(instance):
            result = get(instance)
            calls.append(instance)
            return replace(result, protected=True) if len(calls) > 1 else result

        monkeypatch.setattr(ledger, "get_deployment", protected)
    before = row.as_dict()
    with pytest.raises(RuntimeError):
        provisioner.destroy(row.instance)
    with ledger.database.transaction() as connection:
        state = connection.execute("SELECT state,notes FROM deployment").fetchone()
    assert (state["state"], state["notes"]) == (before["state"], before["notes"])
    assert not [e for e in ledger.list_events() if "destroy failed" in e.message]


def test_start_job_environment_drops_service_activation_state(
    provisioner, ledger, app_repo, monkeypatch
):
    for key in (
        "JOURNAL_STREAM",
        "INVOCATION_ID",
        "LISTEN_PID",
        "LISTEN_FDS",
        "NOTIFY_SOCKET",
        "WATCHDOG_USEC",
    ):
        monkeypatch.setenv(key, "daemon-value")
    monkeypatch.setenv("OPAQUE_APP_SECRET", "preserved")
    pinned = str(provisioner.config.state_dir / "kubeconfig")
    monkeypatch.setenv("KUBECONFIG", pinned)
    submit = provisioner.job_submitter
    seen = []

    def capture(*a, **k):
        seen.append(k["env"])
        return submit(*a, **k)

    provisioner.job_submitter = capture
    provisioner.deploy(
        revision="HEAD", instance="sample", owner="owner", ttl="1h", checkout=app_repo
    )
    assert seen[0]["OPAQUE_APP_SECRET"] == "preserved"
    assert seen[0]["KUBECONFIG"] == pinned
    assert all(
        key not in seen[0]
        for key in (
            "JOURNAL_STREAM",
            "INVOCATION_ID",
            "LISTEN_PID",
            "LISTEN_FDS",
            "NOTIFY_SOCKET",
            "WATCHDOG_USEC",
        )
    )


def test_dirty_caller_checkout_refuses_before_start(provisioner, app_repo, ledger, monkeypatch):
    monkeypatch.setattr(provisioner, "_prepare_checkout", REAL_PREPARE.__get__(provisioner))
    (app_repo / "dirty.txt").write_text("local edits")
    with pytest.raises(ProvisionError, match="dirty"):
        provisioner.deploy(
            revision="HEAD", instance="sample", owner="owner", ttl="1h", checkout=app_repo
        )
    assert not ledger.list_jobs() and not ledger.list_deployments()
    assert (app_repo / "dirty.txt").read_text() == "local edits"


def test_caller_checkout_moves_to_target_without_becoming_cobox_owned(
    provisioner, app_repo, history, tmp_path, ledger, monkeypatch
):
    source, old, target, _ = history
    checkout = tmp_path / "caller-checkout"
    git(tmp_path, "clone", str(source), str(checkout))
    git(checkout, "checkout", "--detach", old)
    monkeypatch.setattr(provisioner, "_prepare_checkout", REAL_PREPARE.__get__(provisioner))
    result = provisioner.deploy(
        revision=target,
        instance="sample",
        owner="owner",
        ttl="1h",
        checkout=checkout,
        source=source,
    )
    assert git(checkout, "rev-parse", "HEAD") == target
    assert result["deployment"]["revision"] == target and not result["deployment"]["fork_created"]
    monkeypatch.setattr("cobox.core.units.stop", lambda *a, **_ownership: None)
    monkeypatch.setattr(provisioner, "_remove_fork", lambda *a: pytest.fail("caller fork removed"))
    provisioner.destroy("sample")
    assert checkout.is_dir()


@pytest.mark.parametrize("printed", ["", "relative", "/nonexistent/printed-fork"])
def test_fork_path_refusal_uses_configured_tool(provisioner, monkeypatch, printed):
    provisioner.config = replace(provisioner.config, fork_tool="custom-forker")
    monkeypatch.setattr(provisioner, "_checked", lambda *a, **k: printed)
    removed = Mock()
    monkeypatch.setattr(provisioner, "_remove_fork", removed)
    with pytest.raises(ProvisionError, match="custom-forker fork printed"):
        provisioner._fork_checkout("sample", "fakeapp")
    removed.assert_not_called()


def test_destroy_records_adapter_cleanup_warnings(
    provisioner, ledger, managed, adapter_overrides, monkeypatch
):
    row = managed()
    monkeypatch.setattr("cobox.core.units.stop", lambda *a, **_ownership: None)
    monkeypatch.setattr(provisioner, "_remove_fork", lambda *a: None)
    adapter_overrides(stop={"json": {"schema": 1, "warnings": ["cleanup needs inspection"]}})
    assert provisioner.destroy(row.instance)["state"] == "gone"
    assert [
        (e.subject, e.message) for e in ledger.list_events() if e.kind == "destroy.cleanup_warning"
    ] == [(row.instance, "cleanup needs inspection")]


def test_deploy_failure_qdrant_cleanup_never_rechecks_ready(
    provisioner, ledger, app_repo, app_revision, adapter_overrides, monkeypatch
):
    from contextlib import contextmanager

    from app_support import seed_fixture

    from cobox.fixtures.manager import FixtureError
    from cobox.hangar.app.runtime import in_checkout

    fixture = seed_fixture(provisioner.config, ledger, app_revision)
    description = in_checkout(app_repo, provisioner.config).describe("sample").raw
    description["qdrant"] = {"alias_prefix": "recorded_", "collections": []}
    adapter_overrides(describe={"json": description})
    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", lambda *a, **k: None)
    monkeypatch.setattr("cobox.fixtures.qdrant._manifest", lambda *a: {"collections": []})
    calls = []

    @contextmanager
    def attach_client(*args, **kwargs):
        assert not calls, "cleanup used the readiness-gated client"
        calls.append("attach")
        yield object()

    @contextmanager
    def shared_client(config):
        calls.append("shared")
        yield object()

    monkeypatch.setattr("cobox.fixtures.qdrant.client_for_instance", attach_client)
    monkeypatch.setattr("cobox.fixtures.qdrant.shared_client", shared_client)
    monkeypatch.setattr("cobox.fixtures.qdrant.attach", lambda *a, **k: None)
    monkeypatch.setattr("cobox.fixtures.qdrant.detach", lambda *a, **k: calls.append("detach"))
    monkeypatch.setattr(
        provisioner,
        "_verify_fixture_readiness",
        Mock(side_effect=FixtureError("known verify failure")),
    )
    with pytest.raises(ProvisionError, match="known verify failure"):
        provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            checkout=app_repo,
            fixture=fixture.id,
            reuse_decision={},
        )
    assert calls == ["attach", "shared", "detach"]
