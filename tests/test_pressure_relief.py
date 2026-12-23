from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from app_support import create_managed_deployment

from cobox.core.config import Classes
from cobox.core.models import timestamp
from cobox.hangar import lifecycle, qdrant_memory
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower.jobs import JobManager, MachineSnapshot
from cobox.tower.qdrant_memory import PressureReading

NOW = datetime(2026, 10, 5, tzinfo=UTC)


def pending(manager):
    operations = lifecycle.list_operations(manager.ledger, active=True, relief=True)
    return operations[0] if operations else None


@pytest.fixture
def pressure_case(config, ledger, monkeypatch):
    clock = {"now": NOW}
    monkeypatch.setattr("cobox.hangar.hooks.utc_now", lambda: clock["now"])
    monkeypatch.setattr("cobox.fixtures.manager.utc_now", lambda: clock["now"])
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: clock["now"])
    monkeypatch.setattr(
        "cobox.core.ledger.timestamp", lambda value=None: timestamp(value or clock["now"])
    )
    monkeypatch.setattr("cobox.hangar.lifecycle.utc_now", lambda: clock["now"])
    monkeypatch.setattr("cobox.hangar.lifecycle.timestamp", lambda: timestamp(clock["now"]))
    monkeypatch.setattr("cobox.hangar.lifecycle.launch", lambda *_a, **_k: None)
    current_config = {"value": config}
    sample = {"backends": 90, "memory": 64 * 1024**3, "load": 1, "pg_at": None, "at": None}
    paused = []

    def snapshot():
        return MachineSnapshot(
            qdrant_resident_bytes=100,
            qdrant_allocated_bytes=80,
            qdrant_memory_limit_bytes=1000,
            load1=sample["load"],
            cores=8,
            mem_available_bytes=sample["memory"],
            pg_client_backends=sample["backends"],
            pg_max_connections=100,
            observed_at=sample["at"] or timestamp(clock["now"]),
            pg_observed_at=sample["pg_at"] or timestamp(clock["now"]),
        )

    def pause(config, ledger, instance, *, min_warm):
        ledger.begin_pause(instance, protected=instance in config.protected, min_warm=min_warm)
        ledger.record_pause_resources(instance, [], [])
        ledger.complete_pause(instance)
        paused.append(instance)
        return {}

    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=snapshot,
        config_provider=lambda: current_config["value"],
    )
    manager._pause = pause

    def execute(config, ledger, operation):
        options = operation["payload"]["options"].copy()
        options.pop("previous", None)
        function = manager._demote if operation["action"] == "demote" else manager._pause
        return function(config, ledger, operation["instance"], **options)

    monkeypatch.setattr(lifecycle, "execute", execute)
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)

    def launch(job):
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)

    def deployment(instance="oldest", *, age=timedelta(days=2), state="ready", kind="cobox"):
        create_managed_deployment(
            ledger,
            instance,
            str(config.state_dir / "checkouts" / instance),
            "casey",
            revision="rev",
            unit_name=f"cobox-tilt-{instance}",
        )
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET created_at=?, ready_at=?, last_used_at=?, "
                "state=?, kind=? WHERE instance=?",
                (
                    timestamp(NOW - age),
                    timestamp(NOW - age),
                    timestamp(NOW - age),
                    state,
                    kind,
                    instance,
                ),
            )
        return ledger.get_deployment(instance)

    def queue(*, instance=None, state="queued", serving=False):
        job = manager.submit_job(
            job_class="build" if serving else "other",
            owner="casey",
            argv=["true"],
            deployment_instance=instance,
            detach=serving,
            unit_name=f"cobox-tilt-{instance}" if serving else None,
        )
        if state == "running":
            ledger.mark_job_running(job.id)
        if serving:
            ledger.release_job_slot(job.id)
        return ledger.get_job(job.id)

    def finish_pause():
        operation = pending(manager)
        assert operation is not None
        lifecycle.run(operation["id"], config=config, ledger=ledger)
        clock["now"] += timedelta(seconds=1)

    return manager, deployment, queue, finish_pause, paused, sample, clock, current_config


def test_lru_pause_event_and_admission(pressure_case, ledger):
    manager, deployment, queue, finish, paused, sample, _, _ = pressure_case
    deployment("newer", age=timedelta(days=1))
    oldest = deployment()
    ledger.set_deployment_pin("oldest", True, "casey")
    job = queue()
    manager.tick()
    finish()
    assert paused == ["oldest"]
    assert ledger.get_deployment("newer").state == "ready"
    held = ledger.get_job(job.id)
    assert held.state == "queued"
    assert "Postgres client backends" in held.held_reason
    events = [e for e in ledger.list_events() if e.kind.startswith("admission.pause_")]
    assert {e.kind for e in events} == {"admission.pause_requested", "admission.pause_succeeded"}
    for event in events:
        evidence = json.loads(event.message)
        assert event.subject == "oldest"
        assert evidence["held_job"] == job.id
        assert evidence["ceilings_relieved"] == ["pg_backends_max_fraction"]
        assert evidence["last_used_at"] == oldest.last_used_at
        assert evidence["pinned"] is True
        assert evidence["snapshot"]["pg_client_backends"] == 90
        assert evidence["holds"][0]["threshold"] == 80
        assert evidence["min_warm"] == "15m"
    sample["backends"] = 10
    manager.tick()
    assert ledger.get_job(job.id).state == "running"
    assert ledger.get_job(job.id).held_reason is None
    assert paused == ["oldest"]
    cleared = next(
        json.loads(event.message)
        for event in ledger.list_events()
        if event.kind == "job.held" and json.loads(event.message)["outcome"] == "cleared"
    )
    assert cleared["snapshot"]["pg_client_backends"] == 10
    assert cleared["snapshot"]["pg_observed_at"] > timestamp(NOW)


def test_lru_uses_last_use_and_breaks_ties_by_instance(pressure_case, ledger):
    manager, deployment, queue, finish, paused, _, _, _ = pressure_case
    deployment("zebra")
    deployment("alpha")
    deployment("older-created", age=timedelta(days=3))
    ledger.touch_last_used("older-created", at=timestamp(NOW - timedelta(days=1)))
    queue()
    for _ in range(3):
        manager.tick()
        finish()
    assert paused == ["alpha", "zebra", "older-created"]
    manager.tick()
    assert pending(manager) is None


@pytest.mark.parametrize(
    "exclusion",
    [
        "leased",
        "protected",
        "config-protected",
        "registered",
        "adopted",
        "retained",
        "running",
        "queued",
        "starting",
        "paused",
        "stopping",
        "gone",
        "unknown",
        "fixture",
    ],
)
def test_candidate_exclusions(pressure_case, ledger, exclusion):
    manager, deployment, queue, _, paused, _, _, configs = pressure_case
    state = (
        exclusion
        if exclusion in {"retained", "starting", "paused", "stopping", "gone", "unknown"}
        else "ready"
    )
    kind = exclusion if exclusion in {"registered", "adopted"} else "cobox"
    deployment(state=state, kind=kind)
    if exclusion == "leased":
        ledger.create_lease("oldest", "casey", "1h", now=NOW)
    elif exclusion in {"protected", "config-protected"}:
        configs["value"] = replace(configs["value"], protected=("oldest",))
    elif exclusion in {"running", "queued"}:
        queue(instance="oldest", state=exclusion)
    elif exclusion == "fixture":
        with ledger.database.transaction() as connection:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,state,built_from_instance,created_at) "
                "VALUES ('building','corpus','identity','building','oldest',?)",
                (timestamp(NOW),),
            )
    job = queue()
    manager.tick()
    assert pending(manager) is None
    assert paused == []
    assert ledger.get_deployment("oldest").state == state
    assert ledger.get_job(job.id).state == "queued"


def test_serving_tilt_supervisor_can_be_paused(pressure_case, ledger):
    manager, deployment, queue, finish, paused, _, _, _ = pressure_case
    deployment()
    supervisor = queue(instance="oldest", state="running", serving=True)
    # A serving supervisor is idle; a running work job is covered separately.
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET last_used_at=?", (timestamp(NOW - timedelta(days=1)),)
        )
    queue()
    manager.tick()
    finish()
    assert paused == ["oldest"]
    assert ledger.get_job(supervisor.id).end_reason == "paused"


@pytest.mark.parametrize("field", ["created_at", "ready_at", "last_used_at"])
def test_minimum_warm_time_and_boundary(pressure_case, ledger, field):
    manager, deployment, queue, finish, paused, _, clock, configs = pressure_case
    configs["value"] = replace(configs["value"], gc_grace="2h")
    deployment()
    with ledger.database.transaction() as connection:
        connection.execute(
            f"UPDATE deployment SET {field}=?", (timestamp(NOW - timedelta(hours=1)),)
        )
    queue()
    manager.tick()
    assert pending(manager) is None
    clock["now"] += timedelta(hours=1)
    manager.tick()
    finish()
    assert paused == ["oldest"]


@pytest.mark.parametrize(
    "race", ["lease", "use", "work", "protected", "kind", "retained", "fixture"]
)
def test_pause_rechecks_claims_and_warm_floor(pressure_case, ledger, race):
    manager, deployment, queue, finish, paused, _, _, _ = pressure_case
    deployment()
    original = manager._pause

    def pause(*args, **kwargs):
        if race == "lease":
            ledger.create_lease("oldest", "new-owner", "1h", now=NOW)
        elif race == "use":
            ledger.touch_last_used("oldest", at=timestamp(NOW))
        elif race == "work":
            # Write directly because submission holds the scheduler lock.
            ledger.create_job(
                "racing",
                "eval",
                "new-owner",
                ["true"],
                cwd=None,
                env_keys=[],
                unit_name="fake",
                log_path="/tmp/fake",
                deployment_instance="oldest",
                detach=False,
            )
        elif race == "protected":
            args = (replace(args[0], protected=("oldest",)), *args[1:])
        elif race == "fixture":
            with ledger.database.transaction() as connection:
                connection.execute(
                    "INSERT INTO fixture(id,corpus,identity,state,built_from_instance,created_at) "
                    "VALUES ('building','corpus','identity','building','oldest',?)",
                    (timestamp(NOW),),
                )
        else:
            with ledger.database.transaction() as connection:
                assignment = {
                    "protected": "protected=1",
                    "kind": "kind='registered'",
                    "retained": "state='retained'",
                }[race]
                connection.execute(f"UPDATE deployment SET {assignment}")
        return original(*args, **kwargs)

    manager._pause = pause
    queue()
    manager.tick()
    finish()
    assert paused == []
    assert ledger.pause_record("oldest") is None
    assert any(e.kind == "admission.pause_failed" for e in ledger.list_events())


def test_tick_does_not_wait_and_pauses_only_one_at_a_time(pressure_case):
    manager, deployment, queue, finish, paused, _, _, _ = pressure_case
    deployment()
    deployment("next", age=timedelta(days=1))
    queue()
    manager.tick()
    operation = pending(manager)
    assert operation is not None
    for _ in range(3):
        manager.tick()
        assert pending(manager) == operation
    assert paused == []
    finish()
    manager.tick()
    finish()
    assert paused == ["oldest", "next"]


@pytest.mark.parametrize("stale_probe", ["at", "pg_at"])
@pytest.mark.parametrize("passing", [False, True])
def test_waits_for_fresh_measurements_even_when_ceiling_clears(pressure_case, stale_probe, passing):
    manager, deployment, queue, finish, paused, sample, _, _ = pressure_case
    deployment()
    deployment("next", age=timedelta(days=1))
    job = queue()
    manager.tick()
    finish()
    sample[stale_probe] = timestamp(NOW)
    if passing:
        sample["backends"] = 10
    manager.tick()
    assert pending(manager) is None
    assert manager.ledger.get_job(job.id).state == "queued"
    if passing:
        assert manager.ledger.get_job(job.id).held_reason is None
    assert paused == ["oldest"]
    sample[stale_probe] = None
    manager.tick()
    if passing:
        assert manager.ledger.get_job(job.id).state == "running"
    else:
        finish()
        assert paused == ["oldest", "next"]


@pytest.mark.parametrize("started", [False, True])
def test_failure_is_recorded_and_next_candidate_is_used_later(pressure_case, ledger, started):
    manager, deployment, queue, finish, paused, _, _, _ = pressure_case
    deployment()
    deployment("next", age=timedelta(days=1))
    job = queue()
    original = manager._pause

    def pause(config, ledger, instance, **kwargs):
        if instance == "oldest":
            if started:
                ledger.begin_pause(instance, min_warm=kwargs["min_warm"])
            raise RuntimeError("injected failure")
        return original(config, ledger, instance, **kwargs)

    manager._pause = pause
    manager.tick()
    finish()
    failed = next(e for e in ledger.list_events() if e.kind == "admission.pause_failed")
    assert failed.subject == "oldest"
    evidence = json.loads(failed.message)
    assert evidence["error"] == "injected failure"
    assert evidence["held_job"] == job.id
    assert ledger.get_job(job.id).held_reason is not None
    manager.tick()
    finish()
    manager.tick()
    assert paused == ["next"]
    assert pending(manager) is None
    assert ledger.get_job(job.id).state == "queued"


@pytest.mark.parametrize("cause", ["load", "missing-pg", "missing-memory", "disabled-class"])
def test_non_relievable_holds_never_pause(pressure_case, cause):
    manager, deployment, queue, _, paused, sample, _, configs = pressure_case
    deployment()
    sample["backends"] = 10
    if cause == "load":
        sample["load"] = 100
    elif cause == "missing-pg":
        sample["backends"] = None
    elif cause == "missing-memory":
        sample["memory"] = None
    else:
        configs["value"] = replace(
            configs["value"],
            classes=Classes(**(configs["value"].classes.as_dict() | {"other": {"enabled": False}})),
        )
    queue()
    manager.tick()
    assert pending(manager) is None
    assert paused == []


@pytest.mark.parametrize("pg_hold", [False, True])
def test_memory_and_combined_holds_pause_and_keep_all_reasons(pressure_case, pg_hold):
    manager, deployment, queue, finish, paused, sample, _, _ = pressure_case
    deployment()
    sample.update(memory=1, load=100, backends=90 if pg_hold else 10)
    job = queue()
    manager.tick()
    finish()
    assert paused == ["oldest"]
    assert "load1" in manager.ledger.get_job(job.id).held_reason
    requested = next(
        e for e in manager.ledger.list_events() if e.kind == "admission.pause_requested"
    )
    assert json.loads(requested.message)["ceilings_relieved"] == [
        "mem_available_min_gib",
        *(["pg_backends_max_fraction"] if pg_hold else []),
    ]


def test_off_switch_reloads_and_keeps_job_held(pressure_case, ledger):
    manager, deployment, queue, finish, paused, _, _, configs = pressure_case
    deployment()
    job = queue()
    configs["value"] = replace(configs["value"], pressure_relief=False)
    manager.tick()
    assert pending(manager) is None
    assert ledger.get_job(job.id).state == "queued"
    assert "Postgres client backends" in ledger.get_job(job.id).held_reason
    configs["value"] = replace(configs["value"], pressure_relief=True)
    manager.tick()
    finish()
    assert paused == ["oldest"]


def qdrant_pressure(manager, ledger):
    original = manager._snapshot
    samples = {"resident": 900, "allocated": 850, "limit": 1000, "at": None}
    demoted = []

    def snapshot():
        snap = original()
        return replace(
            snap,
            pg_client_backends=10,
            qdrant_resident_bytes=samples["resident"],
            qdrant_allocated_bytes=samples["allocated"],
            qdrant_memory_limit_bytes=samples["limit"],
            qdrant_observed_at=samples["at"] or snap.observed_at,
        )

    def demote(config, ledger, instance, *, min_warm):
        if instance in demoted:
            return dict(collections=[], changed=False)
        previous = qdrant_memory.claim_demote(config, ledger, instance, min_warm)
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET state=?, notes=NULL WHERE instance=?",
                (previous.state, instance),
            )
        demoted.append(instance)
        return dict(collections=["collection"], changed=True)

    manager._snapshot = snapshot
    manager._demote = demote
    return samples, demoted


def test_qdrant_demotes_paused_lru_and_waits_for_fresh_measurement(pressure_case, ledger):
    manager, deployment, queue, finish, paused, _, clock, _ = pressure_case
    samples, demoted = qdrant_pressure(manager, ledger)
    old = deployment(state="paused")
    deployment("newer", age=timedelta(days=1))
    ledger.set_deployment_pin("oldest", True, "casey")
    job = queue()
    manager.tick()
    finish()
    assert demoted == ["oldest"] and paused == []
    assert ledger.get_deployment("oldest").state == "paused"
    assert "Qdrant allocator memory" in ledger.get_job(job.id).held_reason
    for event in ledger.list_events():
        if event.kind.startswith("admission.demote_"):
            evidence = json.loads(event.message)
            assert event.subject == "oldest"
            assert evidence["held_job"] == job.id
            assert evidence["last_used_at"] == old.last_used_at
            assert evidence["ceilings_relieved"] == ["qdrant_memory_max_fraction"]
            assert evidence["snapshot"]["qdrant_memory_limit_bytes"] == 1000
    samples.update(resident=100, allocated=80, at=timestamp(NOW))
    manager.tick()
    assert ledger.get_job(job.id).state == "queued"
    assert demoted == ["oldest"]
    samples["at"] = timestamp(clock["now"])
    manager.tick()
    assert ledger.get_job(job.id).state == "running"


@pytest.mark.parametrize(
    "exclusion",
    [
        "leased",
        "configured",
        "stopping",
        "running",
        "fixture",
        "warm",
    ],
)
def test_qdrant_exclusions(pressure_case, ledger, exclusion):
    manager, deployment, queue, _, _, _, _, configs = pressure_case
    _, demoted = qdrant_pressure(manager, ledger)
    # The pause exclusion tests cover the rest of the shared idle query.
    deployment(state="stopping" if exclusion == "stopping" else "ready")
    if exclusion == "leased":
        ledger.create_lease("oldest", "owner", "1h", now=NOW)
    elif exclusion == "configured":
        configs["value"] = replace(configs["value"], protected=("oldest",))
    elif exclusion == "running":
        queue(instance="oldest", state=exclusion)
    elif exclusion == "fixture":
        with ledger.database.transaction() as connection:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,state,built_from_instance,created_at) "
                "VALUES ('building','c','i','building','oldest',?)",
                (timestamp(NOW),),
            )
    elif exclusion == "warm":
        ledger.touch_last_used("oldest", at=timestamp(NOW))
    queue()
    manager.tick()
    assert pending(manager) is None and not demoted


@pytest.mark.parametrize("unavailable", ["resident", "limit"])
def test_qdrant_unavailable_never_relieve(pressure_case, ledger, unavailable):
    manager, deployment, queue, _, paused, _, _, _ = pressure_case
    samples, demoted = qdrant_pressure(manager, ledger)
    deployment()
    samples[unavailable] = None
    if unavailable == "resident":
        samples["allocated"] = None
    job = queue()
    manager.tick()
    assert pending(manager) is None and not demoted and not paused
    assert ledger.get_job(job.id).state == "running"
    assert any(e.kind == "admission.qdrant_measurement_unavailable" for e in ledger.list_events())


def test_qdrant_off_switch_and_one_at_a_time(pressure_case, ledger):
    manager, deployment, queue, finish, _, _, _, configs = pressure_case
    _, demoted = qdrant_pressure(manager, ledger)
    deployment()
    deployment("next", age=timedelta(days=1))
    queue()
    configs["value"] = replace(configs["value"], pressure_relief=False)
    manager.tick()
    assert pending(manager) is None and not demoted
    configs["value"] = replace(configs["value"], pressure_relief=True)
    manager.tick()
    operation = pending(manager)
    manager.tick()
    assert pending(manager) == operation
    assert not demoted
    finish()
    manager.tick()
    finish()
    assert demoted == ["oldest", "next"]
    # Both are cold until renewed use, so relief neither repeats nor logs again.
    events = len(ledger.list_events())
    manager.tick()
    assert pending(manager) is None and len(ledger.list_events()) == events


def test_qdrant_failed_relief_records_evidence_and_degraded_state(pressure_case, ledger):
    manager, deployment, queue, finish, _, _, _, _ = pressure_case
    _, demoted = qdrant_pressure(manager, ledger)
    old = deployment()
    deployment("next", age=timedelta(days=1))
    original = manager._demote

    def fail(config, ledger, instance, *, min_warm):
        if instance != "oldest":
            return original(config, ledger, instance, min_warm=min_warm)
        qdrant_memory.claim_demote(config, ledger, instance, min_warm)
        qdrant_memory.fail_placement(
            ledger, ledger.get_deployment(instance), RuntimeError("injected failure")
        )
        raise RuntimeError("injected failure")

    manager._demote = fail
    job = queue()
    manager.tick()
    finish()
    event = next(e for e in ledger.list_events() if e.kind == "admission.demote_failed")
    evidence = json.loads(event.message)
    assert event.subject == "oldest"
    assert evidence["held_job"] == job.id
    assert evidence["last_used_at"] == old.last_used_at
    assert evidence["ceilings_relieved"] == ["qdrant_memory_max_fraction"]
    assert evidence["snapshot"]["qdrant_resident_bytes"] == 900
    assert evidence["error"] == "injected failure"
    assert ledger.get_deployment("oldest").state == "degraded"
    manager.tick()
    finish()
    assert demoted == ["next"]


def test_qdrant_without_demotion_candidate_pauses_for_host_pressure(pressure_case, ledger):
    manager, deployment, queue, finish, paused, sample, _, _ = pressure_case
    _, demoted = qdrant_pressure(manager, ledger)
    deployment()
    demoted.append("oldest")
    sample["memory"] = 1024**3
    queue()
    manager.tick()
    finish()
    manager.tick()
    finish()
    assert paused == ["oldest"] and demoted == ["oldest"]
    event = next(e for e in ledger.list_events() if e.kind == "admission.pause_requested")
    assert json.loads(event.message)["ceilings_relieved"] == ["mem_available_min_gib"]


def test_unavailable_qdrant_does_not_hide_other_ceiling_or_spam_warning(
    pressure_case, ledger, monkeypatch
):
    manager, _, queue, _, _, sample, _, configs = pressure_case
    snapshots, _ = qdrant_pressure(manager, ledger)
    snapshots["limit"] = None
    sample["memory"] = 1
    configs["value"] = replace(configs["value"], pressure_relief=False)
    clock = {"at": 0}
    monkeypatch.setattr("cobox.tower.jobs.time.monotonic", lambda: clock["at"])
    job = queue()
    for _ in range(3):
        manager.tick()
    held = ledger.get_job(job.id)
    assert held.state == "queued"
    assert [h["ceiling"] for h in json.loads(held.held_details)] == ["mem_available_min_gib"]

    def warnings():
        return [
            e for e in ledger.list_events() if e.kind == "admission.qdrant_measurement_unavailable"
        ]

    assert len(warnings()) == 1
    clock["at"] = 5 * 60
    manager.tick()
    assert len(warnings()) == 2
    sample["memory"] = 64 * 1024**3
    manager.tick()
    assert ledger.get_job(job.id).state == "running"


@pytest.mark.parametrize("action", ["pause", "demote"])
def test_daemon_restart_recognises_running_relief(pressure_case, ledger, monkeypatch, action):
    manager, deployment, queue, finish, _, _, _, _ = pressure_case
    if action == "demote":
        qdrant_pressure(manager, ledger)
    deployment()
    queue()
    manager.tick()
    operation = pending(manager)
    restarted = JobManager(
        ledger, manager.config, hooks=DeploymentHooks(ledger), snapshot=manager._snapshot
    )
    restarted._recovered = True
    monkeypatch.setattr(restarted, "_poll_running_jobs", lambda: None)
    restarted.tick()
    assert pending(restarted) == operation
    assert len(lifecycle.list_operations(ledger, relief=True)) == 1
    finish()
    restarted.tick()
    assert pending(restarted) is None
    assert len(lifecycle.list_operations(ledger, relief=True)) == 1


def test_failed_pause_skip_survives_restart(pressure_case, ledger, monkeypatch):
    manager, deployment, queue, finish, _, _, _, _ = pressure_case
    deployment()
    deployment("next", age=timedelta(days=1))
    queue()

    def fail(*_args, **_kwargs):
        raise RuntimeError("injected failure")

    manager._pause = fail
    manager.tick()
    finish()
    restarted = JobManager(
        ledger, manager.config, hooks=DeploymentHooks(ledger), snapshot=manager._snapshot
    )
    restarted._recovered = True
    monkeypatch.setattr(restarted, "_poll_running_jobs", lambda: None)
    restarted.tick()
    assert pending(restarted)["instance"] == "next"


def test_memory_stalls_never_trigger_cold_relief(pressure_case, ledger):
    manager, deployment, queue, _, paused, sample, _, _ = pressure_case
    sample["backends"] = 4
    deployment()
    queue()
    reading = PressureReading("pod", "/sys/fs/cgroup/test", timestamp(NOW), 2, 1, 220, 4, 10, 2, 2)
    snapshot = replace(
        manager._snapshot(), qdrant_memory_pressure=reading, qdrant_pressure_sustained_seconds=100
    )
    from cobox.tower.decisions import ceiling_holds

    holds = ceiling_holds(snapshot, manager.config.ceilings)
    manager._relieve_pressure(ledger.list_jobs("queued"), holds, snapshot)
    assert holds[0]["ceiling"] == "qdrant_memory_pressure_max_percent"
    assert pending(manager) is None and paused == []
    assert lifecycle.list_operations(ledger, relief=True) == []
    assert not any(e.kind.startswith("admission.demote_") for e in ledger.list_events())
