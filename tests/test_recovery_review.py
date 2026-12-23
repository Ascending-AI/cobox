"""Regression coverage for recovery claims, retention and the final start gates."""

import json
import threading
from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta

import pytest
from app_support import git, seed_fixture, submit_running
from test_supervisor_recovery import check
from test_supervisor_recovery import recovery_case as _recovery_case

from cobox.core import daemon_leases, ownership, port_reservations, supervisor, units
from cobox.core.models import parse_timestamp, timestamp, utc_now
from cobox.core.ports import PortRefused
from cobox.hangar import deploy, recovery
from cobox.hangar.app import Adapter
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import DeploymentHooks
from cobox.hangar.provision import Provisioner
from cobox.tower.jobs import JobManager

recovery_case = _recovery_case


def schedule(case, monkeypatch, *, prior=True):
    config, ledger, row = case
    if prior:
        job = submit_running(
            ledger,
            config,
            job_class="build",
            owner="owner",
            argv=["true"],
            deployment_instance=row.instance,
            detach=True,
            unit_name=row.unit_name,
        )
        ledger.release_job_slot(job.id)
        ledger.finish_job(job.id, "succeeded", end_reason="supervisor_stopped")
    launches = []
    monkeypatch.setattr(deploy, "launch", lambda c, p, u: launches.append(p))
    provisioner = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    recovery.schedule(
        provisioner,
        ledger.get_deployment(row.instance),
        revision=row.revision,
        fixture_id=row.fixture_id,
        build_mode=row.build_mode,
        owner="owner",
        ttl="1h",
        wait=False,
    )
    return provisioner, launches[0]


def main_case(case, monkeypatch):
    config, ledger, row = case
    provisioner, payload = schedule(case, monkeypatch)
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=payload["supervisor_unit"],
        job_id=payload["job_id"],
    )
    payload.update(uid=row.uid)
    monkeypatch.setattr("cobox.core.config.load_config", lambda: config)
    monkeypatch.setattr("sys.argv", ["recover", json.dumps(payload)])
    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda *_: ownership.Stamp({"daemon": config.require_daemon_id(), "deployment": row.uid}),
    )
    monkeypatch.setattr("os.execvpe", lambda *a: pytest.fail("refused recovery executed start"))
    return payload, job


def candidates(ledger, row):
    return ledger.gc_candidates(
        "7d",
        namespace_names={row.namespace},
        pr_state=lambda _: dict(pr_fetched_at=None, pr_state=None),
    )


def test_reconcile_between_claim_and_run_ignores_old_terminal_job(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    schedule(recovery_case, monkeypatch)
    monkeypatch.setattr(Discovery, "_unit_running", staticmethod(lambda u: True))
    Discovery(config).reconcile_deploy_requests(ledger)
    assert ledger.get_deployment(row.instance).state == "starting"


def test_worker_refusal_finishes_claim(recovery_case, monkeypatch):
    _, ledger, row = recovery_case
    provisioner, payload = schedule(recovery_case, monkeypatch)
    ledger.create_lease(row.instance, "late-holder", "1h")
    assert deploy.run(json.dumps(payload), provisioner=provisioner, ledger=ledger) == 1
    assert ledger.get_deployment(row.instance).state == "degraded"


def test_clock_failed_recovery_keeps_hold_after_admitted_refusal(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    ledger.record_readiness_failure(row.instance, "readiness ceiling expired", degrade=True)
    provisioner, payload = schedule(recovery_case, monkeypatch, prior=False)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))

    def refuse_start(_):
        current = ledger.get_deployment(row.instance)
        # Admission has begun fresh clocks, clearing the old verdict.
        assert current.readiness_failure is None
        reason = f"recovery refused at start; next: cobox show {row.instance}"
        ledger.record_readiness_failure(row.instance, reason, degrade=True, expected=current)
        manager._record_exit(ledger.get_job(payload["job_id"]), 3)

    monkeypatch.setattr(provisioner, "sleep", refuse_start)
    assert deploy.run(json.dumps(payload), provisioner=provisioner, ledger=ledger) == 1
    current = ledger.get_deployment(row.instance)
    supervisor.observe(ledger, current)
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and current.supervisor_lost_at
    assert "recovery refused at start" in current.readiness_failure
    assert ledger.get_lease(payload["lease_id"]).released_at
    assert not candidates(ledger, current)
    expired = ledger.gc_candidates(
        "7d",
        now=utc_now() + timedelta(days=7),
        namespace_names={row.namespace},
        pr_state=lambda _: dict(pr_fetched_at=None, pr_state=None),
    )
    assert expired[0][1]["rule"] == "failed_unleased"


@pytest.mark.parametrize("worker", ["running", "unknown"])
def test_live_recovery_worker_defers_terminal_start_verdict(recovery_case, monkeypatch, worker):
    config, ledger, row = recovery_case
    _, payload = schedule(recovery_case, monkeypatch, prior=False)
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=payload["supervisor_unit"],
        job_id=payload["job_id"],
    )
    ledger.finish_job(job.id, "failed", exit_code=3)

    def running(unit):
        assert unit == payload["unit_name"]
        if worker == "unknown":
            raise RuntimeError("systemd observation unavailable")
        return True

    monkeypatch.setattr(Discovery, "_unit_running", staticmethod(running))
    Discovery(config).reconcile_deploy_requests(ledger)
    current = ledger.get_deployment(row.instance)
    assert current.state == "starting" and current.readiness_failure is None
    assert current.deploy_unit_name == payload["unit_name"]
    if worker == "unknown":
        assert any(
            event.kind == "discovery" and "systemd observation unavailable" in event.message
            for event in ledger.list_events(100)
        )


@pytest.mark.parametrize("interruption", ["cancel", "reboot"])
@pytest.mark.parametrize("cause", ["loss", "clock"])
def test_queued_recovery_preserves_cleanup_hold(recovery_case, monkeypatch, interruption, cause):
    config, ledger, row = recovery_case
    lost_at = timestamp(utc_now() - timedelta(hours=1))
    if cause == "loss":
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET supervisor_lost_at=? WHERE instance=?",
                (lost_at, row.instance),
            )
    else:
        ledger.record_readiness_failure(row.instance, "readiness ceiling expired", degrade=True)
    provisioner, payload = schedule(recovery_case, monkeypatch, prior=False)
    if cause == "loss":
        assert ledger.get_deployment(row.instance).supervisor_lost_at == lost_at

    def submit(ledger, config, **options):
        job = submit_running(ledger, config, **options)
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE job SET state='queued',admitted_at=NULL,started_at=NULL WHERE id=?",
                (job.id,),
            )
        return ledger.get_job(job.id)

    provisioner.job_submitter = submit

    def interrupt_queued_wait(_):
        instance, job_id = row.instance, payload["job_id"]
        current = ledger.get_deployment(instance)
        assert current.supervisor_lost_at and current.readiness_failure is None
        if interruption == "reboot":
            monkeypatch.setattr(daemon_leases, "boot_id", lambda: "new-boot")
            manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
            monkeypatch.setattr(manager, "_report_orphan_units", lambda: None)
            manager.recover_running_jobs()
            supervisor.observe(ledger, ledger.get_deployment(instance))
            assert ledger.get_job(job_id).state == "queued"
        ledger.finish_job(job_id, "cancelled")

    monkeypatch.setattr(provisioner, "sleep", interrupt_queued_wait)
    # Exercise deploy's lease policy, not a second policy in recovery.run.
    assert deploy.run(json.dumps(payload), provisioner=provisioner, ledger=ledger) == 1
    current = ledger.get_deployment(row.instance)
    assert current.supervisor_lost_at
    assert not candidates(ledger, current)


def test_unknown_ready_keeps_recovery_lease(recovery_case, monkeypatch):
    _, ledger, _ = recovery_case
    provisioner, payload = schedule(recovery_case, monkeypatch)

    def wait(instance, job_id):
        ledger.note_adapter_unknown(instance, RuntimeError("unavailable"), source="ready")
        return "starting", "adapter answer unknown"

    monkeypatch.setattr(provisioner, "_wait_ready", wait)
    deploy.run(json.dumps(payload), provisioner=provisioner, ledger=ledger)
    assert ledger.get_lease(payload["lease_id"]).released_at is None


def healed_record(ledger, instance):
    current = ledger.get_deployment(instance)
    return dict(
        state=current.state,
        supervisor_state=current.supervisor_state,
        supervisor_lost_at=current.supervisor_lost_at,
        unit_name=current.unit_name,
        deploy_unit_name=current.deploy_unit_name,
        readiness_failure=current.readiness_failure,
    )


def expected_heal(row, lost_at):
    # A heal is a health fact: the loss of the original supervisor stays recorded.
    return dict(
        state="ready",
        supervisor_state="detached",
        supervisor_lost_at=lost_at,
        unit_name=row.unit_name,
        deploy_unit_name=None,
        readiness_failure=None,
    )


def ready_answer(row):
    return {
        "json": dict(
            schema=1,
            state="ready",
            revision=row.revision,
            configuration_fingerprint="sha256:fake",
            configuration_default=True,
        )
    }


def heal_while_queued(
    case, monkeypatch, adapter_overrides, *, reconcile, exit_seen=True, worker_seen=False
):
    """The stack heals while its recovery waits for admission; the worker then refuses."""
    config, ledger, row = case
    lost_at = timestamp(utc_now() - timedelta(hours=1))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET supervisor_lost_at=? WHERE instance=?",
            (lost_at, row.instance),
        )
    provisioner, payload = schedule(case, monkeypatch)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    discovery = provisioner.discovery
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda _config, _: True)
    monkeypatch.setattr(Discovery, "_unit_running", staticmethod(lambda _: True))
    monkeypatch.setattr("cobox.core.config.load_config", lambda: config)
    monkeypatch.setattr("os.execvpe", lambda *a: pytest.fail("healed stack restarted"))

    def submit(ledger, config, **options):
        job = submit_running(ledger, config, **options)
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE job SET state='queued',admitted_at=NULL,started_at=NULL WHERE id=?",
                (job.id,),
            )
        return ledger.get_job(job.id)

    provisioner.job_submitter = submit

    def heal_and_admit(_):
        job = ledger.get_job(payload["job_id"])
        assert job.state == "queued"
        adapter_overrides(ready=ready_answer(row))
        if reconcile:
            discovery.reconcile(ledger)
            current = ledger.get_deployment(row.instance)
            assert current.state == "ready" and current.deploy_unit_name is None
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE job SET state='running',admitted_at=?,started_at=? WHERE id=?",
                (timestamp(), timestamp(), job.id),
            )
        if worker_seen:
            # The worker's unit runs briefly before it refuses, and looks attached.
            stamp, properties = units.read_stamp, units.show_properties
            monkeypatch.setattr(
                units, "show_properties", lambda *a, **k: "LoadState=loaded\nActiveState=active"
            )
            monkeypatch.setattr(
                units,
                "read_stamp",
                lambda *_: ownership.Stamp(
                    {"daemon": config.require_daemon_id(), "deployment": row.uid}
                ),
            )
            supervisor.observe(ledger, ledger.get_deployment(row.instance))
            current = ledger.get_deployment(row.instance)
            assert current.supervisor_state == "attached" and current.supervisor_lost_at is None
            monkeypatch.setattr(units, "read_stamp", stamp)
            monkeypatch.setattr(units, "show_properties", properties)
        monkeypatch.setattr("sys.argv", ["recover", json.loads(job.argv)[-1]])
        assert recovery.entrypoint() == 3
        if exit_seen:
            manager._record_exit(ledger.get_job(job.id), 3)

    monkeypatch.setattr(provisioner, "sleep", heal_and_admit)
    assert deploy.run(json.dumps(payload), provisioner=provisioner, ledger=ledger) == 0
    if not exit_seen:
        # The deploy saw ready before the worker's exit was recorded.
        manager._record_exit(ledger.get_job(payload["job_id"]), 3)
    discovery.reconcile(ledger)
    return provisioner, payload, lost_at


@pytest.mark.parametrize("exit_seen", [True, False])
@pytest.mark.parametrize("reconcile", [False, True])
def test_stack_heals_while_recovery_is_queued(
    recovery_case, monkeypatch, adapter_overrides, reconcile, exit_seen
):
    config, ledger, row = recovery_case
    provisioner, payload, lost_at = heal_while_queued(
        recovery_case, monkeypatch, adapter_overrides, reconcile=reconcile, exit_seen=exit_seen
    )
    current = ledger.get_deployment(row.instance)
    assert current.readiness_state == "ready"
    # The refused worker never supervised the stack: the record names the original.
    assert healed_record(ledger, row.instance) == expected_heal(row, lost_at)
    ended = ledger.get_job(payload["job_id"])
    assert ended.state == "cancelled" and ended.error.startswith("recovery refused: ")
    supervisor.observe(ledger, ledger.get_deployment(row.instance))
    assert healed_record(ledger, row.instance) == expected_heal(row, lost_at)
    assert ledger.get_lease(payload["lease_id"]).released_at is None
    shared = provisioner.choose_deployment(
        revision=row.revision,
        instance=row.instance,
        owner="teammate",
        ttl="1h",
        fixture_id=row.fixture_id,
        source=config.repository,
    )
    assert shared["action"] == "share"
    ledger.release_lease(shared["lease"]["id"])
    ledger.release_lease(payload["lease_id"])
    assert not ledger.gc_candidates(
        "7d",
        now=utc_now() + timedelta(days=2),
        namespace_names={row.namespace},
        pr_state=lambda _: dict(pr_fetched_at=None, pr_state=None),
    )


def heal_after_reboot(case, monkeypatch, adapter_overrides):
    """The supervisor dies in a reboot and the stack comes back by itself."""
    config, ledger, row = case
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    ledger.release_job_slot(job.id)
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "new-boot")
    supervisor.observe(ledger, ledger.get_deployment(row.instance))
    assert ledger.get_deployment(row.instance).supervisor_lost_at
    # Observed before the heal, at a time the heal cannot reproduce.
    lost_at = timestamp(utc_now() - timedelta(hours=1))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET supervisor_lost_at=? WHERE instance=?",
            (lost_at, row.instance),
        )
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda _config, _: True)
    adapter_overrides(ready=ready_answer(row))
    discovery.reconcile(ledger)
    assert ledger.get_deployment(row.instance).state == "ready"
    discovery.reconcile(ledger)
    return job, lost_at


def test_reboot_heal_keeps_original_loss(recovery_case, monkeypatch, adapter_overrides):
    _, ledger, row = recovery_case
    job, lost_at = heal_after_reboot(recovery_case, monkeypatch, adapter_overrides)
    assert healed_record(ledger, row.instance) == expected_heal(row, lost_at)
    assert ledger.get_job(job.id).unit_name == row.unit_name


@pytest.mark.parametrize("path", ["reboot", "queued", "queued_worker_seen"])
def test_heal_paths_end_in_one_record(recovery_case, monkeypatch, adapter_overrides, path):
    _, ledger, row = recovery_case
    if path == "reboot":
        _, lost_at = heal_after_reboot(recovery_case, monkeypatch, adapter_overrides)
    else:
        _, payload, lost_at = heal_while_queued(
            recovery_case,
            monkeypatch,
            adapter_overrides,
            reconcile=True,
            worker_seen=path == "queued_worker_seen",
        )
        assert ledger.get_job(payload["job_id"]).error.startswith("recovery refused: ")
    assert healed_record(ledger, row.instance) == expected_heal(row, lost_at)


def test_healed_stack_that_degrades_keeps_cleanup_hold(
    recovery_case, monkeypatch, adapter_overrides
):
    _, ledger, row = recovery_case
    _, payload, lost_at = heal_while_queued(
        recovery_case, monkeypatch, adapter_overrides, reconcile=True
    )
    ledger.release_lease(payload["lease_id"])
    ledger.record_readiness_failure(row.instance, "not serving", degrade=True)
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and current.supervisor_lost_at == lost_at

    def candidates(at):
        return ledger.gc_candidates(
            "7d",
            namespace_names={row.namespace},
            pr_state=lambda _: dict(pr_fetched_at=None, pr_state=None),
            now=at,
            supervisor_recovery="1h",
        )

    # The loss is an hour old, so only the later degrade still holds the deployment.
    degraded_at = parse_timestamp(current.degraded_at)
    assert candidates(degraded_at + timedelta(minutes=59)) == []
    assert candidates(degraded_at + timedelta(hours=2))[0][1]["rule"] == "failed_unleased"


@pytest.mark.parametrize("claim", ["own", "healed", "newer", "replaced"])
def test_refused_worker_hands_back_only_its_own_claim(recovery_case, monkeypatch, claim):
    _, ledger, row = recovery_case
    payload, job = main_case(recovery_case, monkeypatch)
    monkeypatch.setattr(units, "read_stamp", lambda *_: ownership.Stamp(missing=True))
    expected = row.unit_name
    with ledger.database.transaction() as connection:
        if claim == "healed":
            connection.execute(
                "UPDATE deployment SET state='ready',deploy_unit_name=NULL WHERE instance=?",
                (row.instance,),
            )
        elif claim == "newer":
            expected = "cobox-supervisor-sample-newer"
            connection.execute(
                "UPDATE deployment SET unit_name=?,deploy_unit_name='newer' WHERE instance=?",
                (expected, row.instance),
            )
        elif claim == "replaced":
            expected = job.unit_name
            connection.execute(
                "UPDATE deployment SET uid=? WHERE instance=?", ("f" * 32, row.instance)
            )
    assert recovery.entrypoint() == 3
    assert ledger.get_deployment(row.instance).unit_name == expected
    stopped = ledger.get_job(job.id)
    assert ledger.job_stop_reason(stopped.id).startswith("recovery refused: ")


def test_recovery_clears_loss_only_on_observed_attachment(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    lost_at = timestamp(utc_now() - timedelta(hours=1))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET supervisor_lost_at=? WHERE instance=?",
            (lost_at, row.instance),
        )
    provisioner, payload = schedule(recovery_case, monkeypatch, prior=False)

    def ready(instance, job_id):
        # systemd cannot answer for the new supervisor: readiness alone clears nothing.
        monkeypatch.setattr(units, "show_properties", lambda *a, **k: "")
        return "ready", None

    monkeypatch.setattr(provisioner, "_wait_ready", ready)
    recovery.run(provisioner, payload)
    current = ledger.get_deployment(row.instance)
    assert current.state == "ready" and current.deploy_unit_name is None
    assert current.supervisor_state == "unknown" and current.supervisor_lost_at == lost_at
    monkeypatch.setattr(
        units, "show_properties", lambda *a, **k: "LoadState=loaded\nActiveState=active"
    )
    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda *_: ownership.Stamp({"daemon": config.require_daemon_id(), "deployment": row.uid}),
    )
    supervisor.observe(ledger, current)
    current = ledger.get_deployment(row.instance)
    assert current.supervisor_state == "attached" and current.supervisor_lost_at is None
    assert current.unit_name == payload["supervisor_unit"]


@pytest.mark.parametrize("phase", ["wait", "probe"])
def test_recovery_wait_preserves_later_lifecycle_claim(recovery_case, monkeypatch, phase):
    _, ledger, row = recovery_case
    provisioner, payload = schedule(recovery_case, monkeypatch)

    def wait(instance, job_id):
        if phase == "wait":
            ledger.set_deployment_state(instance, "stopping", notes="pause requested")
        ledger.finish_job(job_id, "failed", exit_code=3)
        return "degraded", "start job exited"

    ready = provisioner.discovery.ready

    def probe(deployment):
        ledger.set_deployment_state(deployment.instance, "stopping", notes="pause requested")
        return ready(deployment)

    monkeypatch.setattr(provisioner, "_wait_ready", wait)
    monkeypatch.setattr(provisioner.discovery, "ready", probe)
    result = recovery.run(provisioner, payload)
    assert result["deployment"]["state"] == "stopping"
    assert ledger.get_deployment(row.instance).notes == "pause requested"


@pytest.mark.parametrize("requester", ["owner", "intruder"])
@pytest.mark.parametrize("fixture", [False, True])
def test_protected_corpus_refuses_even_owner_and_with_fixture(recovery_case, requester, fixture):
    config, ledger, row = recovery_case
    fixture_id = None
    if fixture:
        fixture_id = seed_fixture(config, ledger, row.revision).id
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET fixture_id=?,fixture_state_path='state',"
                "fixture_verification='ok' WHERE instance=?",
                (fixture_id, row.instance),
            )
    ledger.config = replace(config, protected=(row.instance,))
    with pytest.raises(recovery.RecoveryRefused, match="protected") as refused:
        check(recovery_case, owner=requester, fixture_id=fixture_id)
    assert row.owner in str(refused.value)
    assert refused.value.next_command == f"cobox show {row.instance}"
    assert "cobox deploy" not in str(refused.value)
    assert "cobox destroy" not in str(refused.value)


def test_schedule_rechecks_protection_inside_lock(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    launches = []
    monkeypatch.setattr(deploy, "launch", lambda *args: launches.append(args))

    @contextmanager
    def protected_before_lock(*args):
        ledger.config = replace(config, protected=(row.instance,))
        yield

    monkeypatch.setattr("cobox.hangar.retarget._direct_retarget_lock", protected_before_lock)
    provisioner = Provisioner(config, ledger, Discovery(config))
    with pytest.raises(recovery.RecoveryRefused, match="protected") as refused:
        recovery.schedule(
            provisioner,
            row,
            revision=row.revision,
            fixture_id=row.fixture_id,
            build_mode=row.build_mode,
            owner=row.owner,
            ttl="1h",
            wait=False,
        )
    assert refused.value.next_command == f"cobox show {row.instance}"
    assert not launches and not ledger.list_leases()
    assert ledger.get_deployment(row.instance).state == "degraded"


def test_schedule_rechecks_holder_after_adapter_check(recovery_case, monkeypatch):
    _, ledger, row = recovery_case
    original = recovery.check

    def checked(*args, **kwargs):
        answer = original(*args, **kwargs)
        ledger.create_lease(row.instance, "arriving-holder", "1h")
        return answer

    monkeypatch.setattr(recovery, "check", checked)
    with pytest.raises(recovery.RecoveryRefused, match="arriving-holder"):
        schedule(recovery_case, monkeypatch, prior=False)
    assert ledger.get_deployment(row.instance).state == "degraded"


@pytest.mark.parametrize(
    "field,value",
    [
        ("uid", "replacement-incarnation"),
        ("state", "stopping"),
        ("unit_name", "replacement-supervisor"),
        ("deploy_unit_name", "replacement-worker"),
        ("revision", "f" * 40),
        ("fixture_id", "replacement-fixture"),
        ("configuration_fingerprint", "replacement-configuration"),
        ("owner", "replacement-owner"),
        (None, None),
    ],
)
def test_schedule_rechecks_claim_inside_lock(recovery_case, monkeypatch, field, value):
    _, ledger, row = recovery_case
    launches = []
    monkeypatch.setattr(deploy, "launch", lambda *args: launches.append(args))

    @contextmanager
    def changed_claim(*args):
        with ledger.database.transaction() as connection:
            if field:
                connection.execute(
                    f"UPDATE deployment SET {field}=? WHERE instance=?", (value, row.instance)
                )
            else:
                connection.execute("DELETE FROM deployment WHERE instance=?", (row.instance,))
        yield

    monkeypatch.setattr("cobox.hangar.retarget._direct_retarget_lock", changed_claim)
    provisioner = Provisioner(ledger.config, ledger, Discovery(ledger.config))
    with pytest.raises(recovery.RecoveryRefused, match="deployment changed during recovery"):
        recovery.schedule(
            provisioner,
            row,
            revision=row.revision,
            fixture_id=row.fixture_id,
            build_mode=row.build_mode,
            owner="owner",
            ttl="1h",
            wait=False,
        )
    assert not launches and not ledger.list_leases()
    if field:
        current = ledger.get_deployment(row.instance)
        assert getattr(current, field) == value
        assert current.notes != "recovery requested"


def test_historical_supervisor_blocks_recovery(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name="older-supervisor",
    )
    monkeypatch.setattr(
        units,
        "show_properties",
        lambda unit, *a: (
            "LoadState=loaded\nActiveState=active"
            if unit == "older-supervisor"
            else "LoadState=not-found"
        ),
    )
    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda *_: ownership.Stamp({"daemon": config.require_daemon_id(), "deployment": row.uid}),
    )
    with pytest.raises(recovery.RecoveryRefused, match="another supervisor is attached"):
        check(recovery_case)


def test_main_missing_unit_stamp_refuses(recovery_case, monkeypatch):
    main_case(recovery_case, monkeypatch)
    monkeypatch.setattr(units, "read_stamp", lambda *_: ownership.Stamp(missing=True))
    with pytest.raises(recovery.RecoveryRefused, match="metadata is missing"):
        recovery.main()


@pytest.mark.parametrize("same_owner", [True, False])
@pytest.mark.parametrize("fixture", [False, True])
def test_main_rechecks_protection_at_exec(recovery_case, monkeypatch, same_owner, fixture):
    config, ledger, row = recovery_case
    if fixture:
        fx = seed_fixture(config, ledger, row.revision)
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET fixture_id=?,fixture_state_path='state',"
                "fixture_verification='ok' WHERE instance=?",
                (fx.id, row.instance),
            )
        recovery_case = config, ledger, ledger.get_deployment(row.instance)
    main_case(recovery_case, monkeypatch)
    original = recovery.start_anchor
    calls = 0
    config_now = {"value": config}
    monkeypatch.setattr("cobox.core.config.load_config", lambda: config_now["value"])

    def anchor(*args, **kwargs):
        nonlocal calls
        original(*args, **kwargs)
        calls += 1
        if calls == 2:
            if not same_owner:
                with ledger.database.transaction() as connection:
                    connection.execute(
                        "UPDATE deployment SET owner='corpus-owner' WHERE instance=?",
                        (row.instance,),
                    )
            config_now["value"] = replace(config, protected=(row.instance,))

    monkeypatch.setattr(recovery, "start_anchor", anchor)
    expected_owner = row.owner if same_owner else "corpus-owner"
    with pytest.raises(recovery.RecoveryRefused, match="protected") as refused:
        recovery.main()
    assert expected_owner in str(refused.value)
    assert refused.value.next_command == f"cobox show {row.instance}"
    assert "cobox deploy" not in str(refused.value)


@pytest.mark.parametrize(
    "cause,reason",
    [
        ("dirty", "cobox fork is dirty"),
        ("checkout_revision", "at another revision"),
        ("requested_revision", "requires the recorded revision"),
        ("reported_revision", "the app reports a different revision"),
        ("describe", "describe differs"),
    ],
)
def test_recovery_mismatch_refusals_offer_fresh_deploy(
    recovery_case, adapter_overrides, tmp_path, monkeypatch, cause, reason
):
    config, ledger, row = recovery_case
    canonical = tmp_path / "canonical"
    git(tmp_path, "clone", "--quiet", row.checkout_path, str(canonical))
    ledger.config = replace(config, repository=canonical)
    fixture = seed_fixture(config, ledger, row.revision)
    supervisor.observe(ledger, row)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?,fixture_state_path='state',"
            "fixture_verification='ok' WHERE instance=?",
            (fixture.id, row.instance),
        )
    row = ledger.get_deployment(row.instance)
    assert recovery.advice(ledger, row, row.owner).startswith("cobox destroy ")
    options = {}
    if cause == "dirty":
        (config.repository / "uncommitted.txt").write_text("dirty")
    elif cause == "checkout_revision":
        git(config.repository, "commit", "--allow-empty", "-qm", "Different revision")
    elif cause == "requested_revision":
        options["revision"] = "f" * 40
    elif cause == "reported_revision":
        adapter_overrides(ready={"json": dict(schema=1, state="degraded", revision="f" * 40)})
    else:
        description = Adapter.describe
        monkeypatch.setattr(
            Adapter,
            "describe",
            lambda adapter, instance: replace(
                description(adapter, instance), databases={"product": "foreign"}
            ),
        )
    with pytest.raises(recovery.RecoveryRefused, match=reason) as refused:
        check((config, ledger, row), **options)
    assert refused.value.next_command.startswith("cobox deploy --instance r")


@pytest.mark.parametrize("reconciled", [False, True])
def test_released_reservation_keeps_its_inspection_command(recovery_case, reconciled):
    config, ledger, row = recovery_case
    request = port_reservations._requests(ledger)[0]
    identity = request["id"]
    port_reservations.decide(
        ledger.database, identity, json.loads(request["parameters"]), cancel=True
    )
    if reconciled:
        port_reservations.reconcile(ledger, config, verify=True)

    with pytest.raises(recovery.RecoveryRefused, match="is released") as refused:
        check(recovery_case)

    url = port_reservations.authority_url(ledger, config)
    command = f"curl -fsS {url}/api/port-reservations/{identity}"
    assert refused.value.next_command == command
    assert str(refused.value) == (
        f"port reservation for deployment {row.instance} of daemon {request['daemon_id']}, "
        f"incarnation {request['deployment_uid']} is released; next: {command}"
    )


@pytest.mark.parametrize(
    "manifest, legacy, command",
    [
        ("valid", True, "cobox adopt sample"),
        (None, True, "cobox forget sample"),
        (None, False, "cobox forget sample"),
        ("schema: 999\n", False, "cobox update"),
        ("schema: 'old; next: unsafe'\n", True, "rebase onto main"),
        ("schema: 1\n'bad; next: unsafe': true\n", True, "cobox show sample"),
    ],
)
def test_legacy_recovery_keeps_its_remedy(recovery_case, manifest, legacy, command):
    config, ledger, row = recovery_case
    path = config.repository / "cobox.yaml"
    if manifest is None:
        path.unlink()
    elif manifest != "valid":
        path.write_text(manifest)
    if legacy:
        ledger.mark_legacy(row.instance)

    with pytest.raises(recovery.RecoveryRefused) as refused:
        check(recovery_case)

    assert refused.value.next_command == command
    assert str(refused.value).endswith(f"; next: {command}")
    assert str(refused.value).count("; next:") == 1
    if manifest and "unsafe" in manifest:
        assert "; guidance: unsafe" in str(refused.value)


def test_listening_port_refusal_names_its_inspection_command(recovery_case, monkeypatch):
    # ADR 0019: a port refusal's next command inspects the holder; it never sends the
    # caller to a fresh deploy that would leave this deployment's data behind.
    _, _, row = recovery_case
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set(row.ports.values()))
    with pytest.raises(recovery.RecoveryRefused) as refused:
        check(recovery_case)
    reason = str(refused.value)
    assert refused.value.next_command == "ss -lntup"
    assert reason == (
        f"ports {sorted(set(row.ports.values()))} already listening on host, "
        "holder is an unidentified process; guidance: ss -lntup; next: ss -lntup"
    )


@pytest.mark.parametrize(
    "error, expected",
    [
        # Another deployment's port, or an answer from the shared authority: inspect, here.
        (PortRefused("ports [1] collide; next: curl -fsS evil"), "guidance: curl -fsS evil"),
        # ADR 0020: a failed ownership check sends the caller to `cobox show`.
        (ownership.NotOwned("foreign; next: cobox adopt x"), "guidance: cobox adopt x"),
    ],
)
def test_port_and_ownership_refusals_name_cobox_show(recovery_case, monkeypatch, error, expected):
    _, _, row = recovery_case

    def refuse(*_args, **_kwargs):
        raise error

    monkeypatch.setattr(recovery, "check_ports", refuse)
    with pytest.raises(recovery.RecoveryRefused) as refused:
        check(recovery_case)
    reason = str(refused.value)
    assert expected in reason and reason.endswith(f"; next: cobox show {row.instance}"), reason
    assert refused.value.next_command == f"cobox show {row.instance}"
    assert reason.count("next:") == 1


def test_untyped_text_never_supplies_the_next_command(recovery_case, monkeypatch):
    # Adapter output can contain `; next:`; it stays guidance, and Cobox's advice follows.
    def refuse(*_args, **_kwargs):
        raise RuntimeError("describe failed: x; next: rm -rf /")

    monkeypatch.setattr(recovery, "check_ports", refuse)
    with pytest.raises(recovery.RecoveryRefused) as refused:
        check(recovery_case)
    reason = str(refused.value)
    assert "guidance: rm -rf /" in reason and reason.count("next:") == 1
    assert refused.value.next_command.startswith("cobox deploy ")


def test_run_rechecks_claim_after_adapter_check(recovery_case, monkeypatch):
    _, ledger, row = recovery_case
    provisioner, payload = schedule(recovery_case, monkeypatch)
    original = recovery.check

    def checked(*args, **kwargs):
        answer = original(*args, **kwargs)
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET deploy_unit_name='replacement' WHERE instance=?",
                (row.instance,),
            )
        return answer

    monkeypatch.setattr(recovery, "check", checked)
    provisioner.job_submitter = lambda *a, **k: pytest.fail("changed claim submitted a job")
    with pytest.raises(recovery.RecoveryRefused, match="claim changed"):
        recovery.run(provisioner, payload)
    assert len(ledger.list_jobs()) == 1  # Only the historical supervisor.


def test_loss_is_observed_by_gc_before_selection(recovery_case, monkeypatch):
    from cobox.hangar.gc import GarbageCollector

    config, ledger, row = recovery_case
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    ledger.finish_job(job.id, "failed", end_reason="stopped_externally")
    assert not ledger.get_deployment(row.instance).supervisor_lost_at
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "namespace_names", lambda: {row.namespace})
    collector = GarbageCollector(config, ledger, discovery, Provisioner(config, ledger, discovery))
    assert collector.collect(dry_run=True)["deployments"] == []
    assert ledger.get_deployment(row.instance).supervisor_lost_at


def test_reboot_polls_ready_before_slow_discovery(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "new-boot")
    discovery = Discovery(config)

    def stacks():
        assert ledger.get_deployment(row.instance).readiness_boot_id == "new-boot"
        return []

    monkeypatch.setattr(discovery, "discover_deployments", stacks)
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda _config, _: True)
    discovery.reconcile(ledger)


@pytest.mark.parametrize("unit", [None, "recorded-unit"])
def test_observation_preserves_discovered_pid(recovery_case, monkeypatch, unit):
    from cobox.tower.admission import _startup_process

    config, ledger, row = recovery_case
    now = utc_now()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET kind='registered',namespace='',unit_name=?,"
            'tilt_pid=4242,tilt_attached=1,stack_command=\'["tilt","up"]\',last_seen_at=? '
            "WHERE instance=?",
            (unit, timestamp(now), row.instance),
        )
    monkeypatch.setattr(
        units, "show_properties", lambda *a: "LoadState=loaded\nActiveState=active\nMainPID=77"
    )
    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda *_: ownership.Stamp({"daemon": config.require_daemon_id(), "deployment": row.uid}),
    )
    supervisor.observe(ledger, ledger.get_deployment(row.instance))
    current = ledger.get_deployment(row.instance).as_dict()
    assert current["tilt_pid"] == 4242
    assert _startup_process(current, now - timedelta(seconds=1), lambda _: True) == 4242


def test_launching_unit_does_not_create_loss_and_attachment_clears_false_loss(
    recovery_case, monkeypatch
):
    config, ledger, row = recovery_case
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting',ready_at=NULL,deploy_unit_name='worker' "
            "WHERE instance=?",
            (row.instance,),
        )
        connection.execute("UPDATE job SET state='launching',started_at=NULL WHERE id=?", (job.id,))
    supervisor.observe(ledger, ledger.get_deployment(row.instance))
    assert not ledger.get_deployment(row.instance).supervisor_lost_at
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET supervisor_lost_at=? WHERE instance=?",
            (timestamp(), row.instance),
        )
    monkeypatch.setattr(units, "show_properties", lambda *a: "LoadState=loaded\nActiveState=active")
    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda *_: ownership.Stamp({"daemon": config.require_daemon_id(), "deployment": row.uid}),
    )
    supervisor.observe(ledger, ledger.get_deployment(row.instance))
    assert not ledger.get_deployment(row.instance).supervisor_lost_at


@pytest.mark.serial
def test_status_observes_without_holding_admission_lock(config, ledger, monkeypatch):
    from cobox.hangar.hooks import DeploymentHooks

    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    entered, release, acquired = threading.Event(), threading.Event(), threading.Event()

    def observe():
        entered.set()
        assert release.wait(5)
        return []

    monkeypatch.setattr(manager.hooks, "list_deployments", observe)
    thread = threading.Thread(target=manager.status)
    thread.start()
    try:
        assert entered.wait(5)
        if manager._lock.acquire(timeout=0.5):
            acquired.set()
            manager._lock.release()
    finally:
        release.set()
        thread.join(5)
    assert acquired.is_set() and not thread.is_alive()


def test_ready_recovery_clears_loss_only_after_success(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET supervisor_lost_at=? WHERE instance=?",
            (timestamp(), row.instance),
        )
    provisioner, payload = schedule(recovery_case, monkeypatch, prior=False)

    def ready(instance, job_id):
        monkeypatch.setattr(
            units, "show_properties", lambda *a: "LoadState=loaded\nActiveState=active"
        )
        monkeypatch.setattr(
            units,
            "read_stamp",
            lambda *_: ownership.Stamp(
                {"daemon": config.require_daemon_id(), "deployment": row.uid}
            ),
        )
        supervisor.observe(ledger, ledger.get_deployment(instance))
        assert ledger.get_deployment(instance).supervisor_lost_at
        return "ready", None

    monkeypatch.setattr(provisioner, "_wait_ready", ready)
    recovery.run(provisioner, payload)
    current = ledger.get_deployment(row.instance)
    assert current.ready_at and current.deploy_unit_name is None
    assert current.supervisor_lost_at is None


def test_detached_healthy_retarget_advice_uses_requested_revision(recovery_case, adapter_overrides):
    import shlex

    from cobox.cli import parser
    from cobox.hangar.retarget import candidate_check

    config, ledger, row = recovery_case
    adapter_overrides(
        ready={
            "json": dict(
                schema=1,
                state="ready",
                configuration_default=True,
                configuration_fingerprint="sha256:fake",
            )
        }
    )
    refusal = {}
    target = "f" * 40
    assert (
        candidate_check(
            config,
            ledger,
            row,
            target,
            config.repository,
            fixture_id=None,
            build_mode="release",
            refusal=refusal,
            emit_events=False,
        )
        is None
    )
    command = refusal["reason"].split("; next: ")[-1]
    args = parser().parse_args(shlex.split(command)[1:])
    assert args.rev == target and args.release
    assert args.instance != row.instance and args.source == str(config.repository)


def test_serving_supervisor_loss_does_not_count_as_failed_start(config, ledger, managed):
    from test_attempts import begin

    from cobox import attempts as accounting
    from cobox.core import attempts
    from cobox.core.config import Improvements
    from cobox.core.improvements import Window, read
    from cobox.hangar.hooks import DeploymentHooks

    row = managed()
    start = utc_now() - timedelta(seconds=1)
    begin(
        ledger.database,
        received_at=timestamp(start),
        instance=row.instance,
        deployment_uid=row.uid,
        target_revision=row.revision,
        deploy_unit_name="deploy-worker",
    )
    with attempts.bound(ledger.database, "attempt"):
        job = submit_running(
            ledger,
            config,
            job_class="build",
            owner="owner",
            argv=["true"],
            deployment_instance=row.instance,
            detach=True,
            unit_name=row.unit_name,
        )
    ledger.release_job_slot(job.id)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    manager._record_lost_unit(ledger.get_job(job.id), "supervisor disappeared")
    accounting.settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == "succeeded"
    assert ledger.get_job(job.id).end_reason == "supervisor_stopped"
    result = read(
        ledger.database.path,
        window=Window(timestamp(start), timestamp(utc_now() + timedelta(seconds=1))),
        settings=Improvements(),
    )
    assert result["guardrails"]["unactionable_failures"]["opportunities"] == 0
    assert result["measure"]["requests"][0]["parts"]["failed_attempts"]["value"] == 0


@pytest.mark.parametrize(
    "notes", ["destroy failed: stop refused", "Qdrant placement failed; unavailable"]
)
def test_reboot_probe_preserves_prior_failure(recovery_case, adapter_overrides, monkeypatch, notes):
    config, ledger, row = recovery_case
    submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET notes=? WHERE instance=?", (notes, row.instance))
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "new-boot")
    adapter_overrides(
        ready={
            "json": dict(
                schema=1,
                state="ready",
                configuration_default=True,
                configuration_fingerprint="sha256:fake",
            )
        }
    )
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda _config, _: True)
    discovery.reconcile(ledger)
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and current.notes == notes


def test_main_rechecks_claim_at_exec(recovery_case, monkeypatch):
    _, ledger, row = recovery_case
    main_case(recovery_case, monkeypatch)
    original = Adapter.start_argv

    def argv(*args, **kwargs):
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET deploy_unit_name='replacement' WHERE instance=?",
                (row.instance,),
            )
        return original(*args, **kwargs)

    monkeypatch.setattr(Adapter, "start_argv", argv)
    with pytest.raises(recovery.RecoveryRefused, match="claim changed"):
        recovery.main()


def test_retarget_worker_uses_safe_python_path(config, ledger, managed, app_repo, app_revision):
    from cobox.hangar.retarget import schedule_retarget

    row = managed()
    submitted = []

    def submit(*args, **kwargs):
        submitted.append(kwargs)
        return submit_running(*args, **kwargs)

    provisioner = Provisioner(config, ledger, Discovery(config), job_submitter=submit)
    result = schedule_retarget(
        provisioner, row.instance, revision=app_revision, source=app_repo, owner="owner", wait=False
    )
    assert result and result["action"] == "retarget"
    assert submitted[0]["argv"][1:4] == ["-P", "-m", "cobox.retarget"]
