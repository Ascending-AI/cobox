import json
from dataclasses import replace
from pathlib import Path

import pytest

from cobox.core import runtimes
from cobox.hangar.discovery import Discovery


@pytest.mark.parametrize("unit", ["active", "stopped", "unknown"])
def test_starting_readiness_suppression_requires_a_live_deploy_unit(
    config, ledger, managed, adapter_overrides, monkeypatch, unit
):
    row = managed()
    # Includes rows recorded by a reader that left the successful unit name behind.
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='starting', deploy_unit_name='old-worker'")
    adapter_overrides(ready={"json": {"schema": 1, "state": "degraded", "reason": "app failed"}})
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda _config, ns: True)

    def running(name):
        assert name == "old-worker"
        if unit == "unknown":
            raise RuntimeError("unit inspection unavailable")
        return unit == "active"

    monkeypatch.setattr(discovery, "_unit_running", running)
    discovery.reconcile(ledger)
    assert ledger.get_deployment(row.instance).state == (
        "degraded" if unit == "stopped" else "starting"
    )


def test_legacy_discovery_updates_process_observation_without_ready(
    config, ledger, app_repo, adapter_overrides, monkeypatch
):
    from cobox.core.models import timestamp, utc_now
    from cobox.hangar.app import Adapter
    from cobox.tower.admission import _startup_process

    row = ledger.register_deployment("sample", str(app_repo), "owner")
    (app_repo / "cobox.yaml").unlink()
    discovery = Discovery(replace(config, repository=app_repo))
    monkeypatch.setattr(
        discovery,
        "discover_deployments",
        lambda: [{"instance": row.instance, "checkout": str(app_repo), "pid": 123}],
    )
    monkeypatch.setattr(Adapter, "ready", lambda *a: pytest.fail("legacy ready"))
    for _ in range(2):
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET last_seen_at='2000-01-01T00:00:00Z'")
        started = utc_now().replace(microsecond=0)
        discovery.reconcile(ledger)
        current = ledger.get_deployment(row.instance)
        assert current.legacy and current.state == "unknown" and current.supervisor_pid == 123
        assert current.last_seen_at >= timestamp(started)
        assert _startup_process(current.as_dict(), started, lambda pid: pid == 123) == 123


@pytest.mark.parametrize("target", ["paused", "stopping"])
def test_namespace_disappearance_does_not_override_concurrent_pause(
    config, ledger, managed, monkeypatch, target
):
    row = managed()
    lease = ledger.create_lease(row.instance, "owner", "1h")
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])

    def missing(_config, namespace):
        assert namespace == row.namespace
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET state=?, notes='pause requested'", (target,))
        return False

    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", missing)
    monkeypatch.setattr(discovery, "ready", lambda *a: pytest.fail("paused ready"))
    assert discovery.reconcile(ledger)["gone"] == []
    assert ledger.get_deployment(row.instance).state == target
    assert ledger.get_lease(lease.id).released_at is None
    assert not any(event.kind == "deployment.gone" for event in ledger.list_events())


@pytest.mark.parametrize("state", ["ready", "starting", "degraded"])
def test_known_deployment_readiness_comes_from_own_checkout(
    config, ledger, managed, app_repo, adapter_overrides, state
):
    current = managed()
    adapter_overrides(
        ready={"json": {"schema": 1, "state": state, "reason": "app answer"}},
        discover={
            "json": {
                "schema": 1,
                "stacks": [{"instance": current.instance, "checkout": str(app_repo), "pid": 123}],
            }
        },
    )
    discovery = Discovery(replace(config, repository=app_repo))
    discovery.reconcile(ledger)
    assert ledger.get_deployment(current.instance).state == state


def test_unknown_ready_preserves_state_and_blocks_gc(
    config, ledger, managed, app_repo, adapter_overrides
):
    current = managed()
    adapter_overrides(
        ready={"exit_code": 7},
        discover={
            "json": {
                "schema": 1,
                "stacks": [{"instance": current.instance, "checkout": str(app_repo), "pid": 123}],
            }
        },
    )
    Discovery(replace(config, repository=app_repo)).reconcile(ledger)
    observed = ledger.get_deployment(current.instance)
    assert observed.state == "ready"
    assert observed.adapter_unknown
    assert observed.gc_deletion_held


def test_unknown_discover_adopts_nothing(config, ledger, app_repo, adapter_overrides):
    adapter_overrides(discover={"exit_code": 7})
    result = Discovery(replace(config, repository=app_repo)).reconcile(ledger)
    assert result["gone"] == []
    assert ledger.list_deployments() == []


def test_discovery_describes_in_discovered_checkout(
    config, ledger, app_repo, adapter_overrides, tmp_path, monkeypatch
):
    log = tmp_path / "adapter-calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    adapter_overrides(
        discover={
            "json": {
                "schema": 1,
                "stacks": [{"instance": "sample", "checkout": str(app_repo), "pid": 123}],
            }
        }
    )
    Discovery(replace(config, repository=app_repo)).reconcile(ledger)
    deployment = ledger.get_deployment("sample")
    assert deployment.kind == "adopted"
    assert not deployment.legacy
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert all(item["checkout"] == str(app_repo) for item in calls if item["command"] == "describe")


@pytest.mark.parametrize("unsupported", [None, 2])
def test_legacy_not_polled_or_marked_gone(
    config, ledger, managed, app_repo, adapter_overrides, unsupported, tmp_path, monkeypatch
):
    current = managed()
    if unsupported is None:
        (app_repo / "cobox.yaml").unlink()
    else:
        (app_repo / "cobox.yaml").write_text("schema: 2")
    log = tmp_path / "calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    Discovery(replace(config, repository=app_repo)).reconcile(ledger)
    result = ledger.get_deployment(current.instance)
    assert result.legacy
    assert result.state == "ready"
    assert result.databases == current.databases
    # Discovery reads the repository at origin/main; nothing runs in the legacy checkout.
    calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
    assert [call["command"] for call in calls] == ["discover"]
    assert all(Path(call["checkout"]) != app_repo for call in calls)


def test_legacy_without_recorded_namespace_can_be_forgotten(config):
    assert runtimes.namespace_exists(config, "") is False


@pytest.mark.parametrize("unknown", [False, True])
@pytest.mark.parametrize("stop", ["owned", "foreign", "failed"])
def test_dead_worker_records_verdict_and_enforces_durable_ceiling(
    config, ledger, managed, monkeypatch, unknown, stop
):
    from datetime import timedelta

    from app_support import submit_running

    from cobox.core import ownership, units
    from cobox.core.models import timestamp, utc_now
    from cobox.hangar.app import AdapterUnknown
    from cobox.hangar.app.results import Ready

    row = managed(deploy_unit_name="dead-worker")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting', ready_at=NULL,readiness_state=NULL, "
            "deploy_unit_name='dead-worker' "
            "WHERE instance=?",
            (row.instance,),
        )
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        unit_name=row.unit_name,
    )
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr(discovery, "_unit_running", lambda _: False)
    if unknown:

        def ready(_):
            raise AdapterUnknown(
                "unreadable",
                subcommand=["ready"],
                checkout=row.checkout_path,
                sha=None,
                exit_code=1,
                stderr_tail="",
                repro="ready",
            )
    else:

        def ready(_):
            return Ready({}, "starting", reason="building")

    monkeypatch.setattr(discovery, "ready", ready)
    signalled = []
    original_run = units.shell.run

    def signal(argv, **kw):
        if argv[:3] != ["systemctl", "--user", "stop"]:
            return original_run(argv, **kw)
        assert ledger.job_stop_reason(job.id)
        assert "ceiling" in ledger.job_stop_reason(job.id)
        signalled.append(argv)
        if stop == "failed":
            raise RuntimeError("systemctl failed")
        import subprocess

        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda _: ownership.Stamp(
            {
                "daemon": "other" if stop == "foreign" else config.require_daemon_id(),
                "deployment": row.uid,
            }
        ),
    )
    monkeypatch.setattr(units.shell, "run", signal)
    discovery.reconcile(ledger)
    first = ledger.get_deployment(row.instance)
    assert first.state == "starting" and first.readiness_failure is None
    assert ledger.get_job(job.id).state == "running" and not signalled
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE job SET admitted_at=? WHERE id=?",
            (timestamp(utc_now() - timedelta(hours=3)), job.id),
        )
    discovery.reconcile_deploy_requests(ledger)
    current = ledger.get_deployment(row.instance)
    assert current.state == ("starting" if unknown else "degraded")
    assert "ceiling" in current.readiness_failure
    if stop == "owned":
        assert ledger.get_job(job.id).state == "cancelled" and len(signalled) == 1
        assert ledger.get_job(job.id).error == ledger.job_stop_reason(job.id)
    else:
        assert ledger.get_job(job.id).state == "running"
        assert "job stop refused or failed" in current.readiness_failure
        assert len(signalled) == (0 if stop == "foreign" else 1)
    if unknown:
        # A later readable ready answer cannot turn this failed start into serving.
        monkeypatch.setattr(discovery, "ready", lambda _: Ready({}, "ready"))
        discovery.reconcile(ledger)
        recovered = ledger.get_deployment(row.instance)
        assert recovered.state == "degraded" and not recovered.adapter_unknown
        assert recovered.readiness_failure
        assert ledger.get_job(job.id).slot_released_at is None
        if stop == "owned":
            assert ledger.begin_pause(row.instance).state == "stopping"
