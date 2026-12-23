"""A lost readiness worker cannot strand its caller or poison a healthy start."""

from datetime import timedelta
from types import SimpleNamespace

import pytest
from app_support import seed_fixture, submit_running
from test_attempts import begin

from cobox.attempts import settle
from cobox.core import attempts, units
from cobox.core.models import timestamp, utc_now
from cobox.hangar.app import AdapterUnknown
from cobox.hangar.app.results import Ready
from cobox.hangar.discovery import Discovery
from cobox.hangar.readiness import StartClocks
from cobox.hangar.recovery import deploy_command


@pytest.fixture
def lost_worker(config, ledger, managed, monkeypatch):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting',ready_at=NULL,readiness_state=NULL,"
            "deploy_unit_name='dead-worker',created_at='2000-01-01T00:00:00Z'"
        )
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr(discovery, "_unit_running", lambda _: False)
    answer = [Ready({}, "starting", reason="building")]

    def ready(_):
        if answer[0] is None:
            raise AdapterUnknown(
                "unreadable",
                subcommand=["ready"],
                checkout=row.checkout_path,
                sha=None,
                exit_code=1,
                stderr_tail="",
                repro="ready",
            )
        return answer[0]

    monkeypatch.setattr(discovery, "ready", ready)
    stops = []

    def stop(unit, **kwargs):
        if kwargs.get("before_stop"):
            kwargs["before_stop"]()
        stops.append(unit)

    monkeypatch.setattr(units, "stop", stop)
    return SimpleNamespace(row=row, job=None, discovery=discovery, answer=answer, stops=stops)


@pytest.fixture
def lost_start(lost_worker, config, ledger):
    case = lost_worker
    case.job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=case.row.instance,
        unit_name=case.row.unit_name,
    )
    return case


def test_dead_worker_without_start_job_records_unknown_verdict(lost_worker, ledger):
    case = lost_worker
    case.answer[0] = None
    lease = ledger.create_lease(case.row.instance, "owner", "1h")
    for _ in range(2):
        case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "starting" and row.adapter_unknown
    assert "dead-worker stopped before readiness" in row.readiness_failure
    assert "adapter ready unknown" in row.readiness_failure
    assert "next: cobox deploy" in row.readiness_failure
    assert ledger.get_lease(lease.id).released_at is None
    assert not ledger.list_jobs() and not case.stops
    assert len([e for e in ledger.list_events() if e.kind == "deployment.readiness_failed"]) == 1


@pytest.mark.parametrize("recovered_state", ["starting", "ready"])
def test_dead_worker_without_start_job_clears_unknown_verdict(lost_worker, ledger, recovered_state):
    case = lost_worker
    begin(
        ledger.database,
        instance=case.row.instance,
        deployment_uid=case.row.uid,
        deploy_unit_name="dead-worker",
        responded_at=attempts.now(),
    )
    lease = ledger.create_lease(case.row.instance, "owner", "1h")
    case.answer[0] = None
    case.discovery.reconcile(ledger)
    assert ledger.get_deployment(case.row.instance).readiness_failure
    case.answer[0] = Ready({}, recovered_state)
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == ("ready" if recovered_state == "ready" else "degraded")
    assert row.readiness_failure is None
    assert not row.adapter_unknown
    assert bool(ledger.get_lease(lease.id).released_at) == (recovered_state != "ready")
    assert not ledger.list_jobs() and not case.stops
    case.answer[0] = Ready({}, "ready")
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "ready" and row.readiness_failure is None
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["outcome"] == "succeeded"


def test_ceiling_verdict_preserves_supervisor_after_app_ready(lost_start, ledger):
    case = lost_start
    ledger.record_app_ready(case.row.instance, Ready({}, "ready"))
    ledger.release_job_slot(case.job.id)
    case.answer[0] = None
    expire(ledger, case.job)
    for _ in range(2):
        case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "starting" and row.adapter_unknown
    assert "ceiling expired" in row.readiness_failure
    assert ledger.get_job(case.job.id).state == "running"
    assert ledger.get_job(case.job.id).slot_released_at
    assert not case.stops and ledger.job_stop_reason(case.job.id) is None


@pytest.mark.parametrize("start", ["no_job", "serving", "stopped"])
def test_unknown_verdict_settles_and_later_recovery_keeps_final_record(
    lost_worker, config, ledger, start
):
    case = lost_worker
    begin(
        ledger.database,
        instance=case.row.instance,
        deployment_uid=case.row.uid,
        deploy_unit_name="dead-worker",
        responded_at=attempts.now(),
    )
    lease = ledger.create_lease(case.row.instance, "owner", "1h")
    if start != "no_job":
        with attempts.bound(ledger.database, "attempt"):
            case.job = submit_running(
                ledger,
                config,
                job_class="build",
                owner="owner",
                argv=["start"],
                deployment_instance=case.row.instance,
                unit_name=case.row.unit_name,
            )
        if start == "serving":
            ledger.record_app_ready(case.row.instance, Ready({}, "ready"))
            ledger.release_job_slot(case.job.id)
        expire(ledger, case.job)
    case.answer[0] = None
    case.discovery.reconcile(ledger)
    verdict = ledger.get_deployment(case.row.instance).readiness_failure
    assert verdict
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == "failed" and record["finished_at"]
    assert record["reason"] == verdict
    assert record["next_command"] == deploy_command(case.row)
    if start == "stopped":
        assert ledger.get_job(case.job.id).state == "cancelled"
        ledger.set_deployment_state(case.row.instance, "gone", notes="destroyed")
    else:
        case.answer[0] = Ready({}, "ready")
        case.discovery.reconcile(ledger)
        row = ledger.get_deployment(case.row.instance)
        assert row.state == "ready" and row.readiness_failure is None
        assert ledger.get_lease(lease.id).released_at is None
        assert not case.stops
        if case.job:
            assert ledger.get_job(case.job.id).state == "running"
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt") == record


def expire(ledger, job):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE job SET admitted_at=? WHERE id=?",
            (timestamp(utc_now() - timedelta(hours=3)), job.id),
        )


def test_worker_loss_preserves_healthy_start(lost_start, ledger):
    case = lost_start
    case.discovery.reconcile(ledger)
    assert ledger.get_deployment(case.row.instance).readiness_failure is None
    assert ledger.get_job(case.job.id).state == "running"
    case.answer[0] = Ready({}, "ready")
    case.discovery.reconcile(ledger)
    assert ledger.get_deployment(case.row.instance).state == "ready"
    assert ledger.get_job(case.job.id).slot_released_at
    expire(ledger, case.job)
    case.discovery.reconcile(ledger)
    assert not case.stops


DEAD_JOB_STATES = ["queued", "launching", "running", "succeeded", "failed", "cancelled"]
DEAD_READINESS_STATES = [None, "starting", "degraded", "ready", "unknown"]


# Every job x readiness state runs; the answer alternates across that grid so
# each job state and each readiness state meets both an unknown and a readable answer.
@pytest.mark.parametrize(
    "job_state,readiness_state,unknown",
    [
        (job_state, readiness_state, (row + column) % 2 == 1)
        for row, job_state in enumerate(DEAD_JOB_STATES)
        for column, readiness_state in enumerate(DEAD_READINESS_STATES)
    ],
)
def test_every_dead_worker_state_ends_client_wait(
    lost_start, ledger, unknown, readiness_state, job_state
):
    case = lost_start
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET readiness_state=?", (readiness_state,))
        connection.execute("UPDATE job SET state=? WHERE id=?", (job_state, case.job.id))
        if readiness_state == "ready":
            connection.execute("UPDATE job SET slot_released_at=?", (timestamp(),))
    case.answer[0] = None if unknown else Ready({}, "starting")
    if job_state == "queued":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE job SET admitted_at=NULL,started_at=NULL")
    else:
        expire(ledger, case.job)
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    # This is the deploy client's wait predicate, including stale ready observations.
    assert row.readiness_failure or row.state not in {"starting", "stopping"}
    assert ledger.get_job(case.job.id).state == (
        "cancelled"
        if job_state in {"queued", "running"} and readiness_state != "ready"
        else job_state
    )
    assert bool(case.stops) == (job_state == "running" and readiness_state != "ready")


def test_nested_fixture_uses_build_worker(lost_start, ledger, config):
    case = lost_start
    fixture = seed_fixture(config, ledger, case.row.revision)
    worker = submit_running(ledger, config, job_class="build", owner="owner", argv=["fixture"])
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET deploy_unit_name=NULL")
        connection.execute(
            "INSERT INTO fixture_build_deployment(deployment_instance,fixture_id,job_id) "
            "VALUES (?,?,?)",
            (case.row.instance, fixture.id, worker.id),
        )
    inspected = []
    case.discovery._unit_running = lambda unit: inspected.append(unit) or False
    expire(ledger, case.job)
    case.discovery.reconcile(ledger)
    assert worker.unit_name in inspected
    assert ledger.get_job(case.job.id).state == "cancelled"
    assert case.stops == [case.job.unit_name]
    assert ledger.get_deployment(case.row.instance).readiness_failure


@pytest.mark.parametrize("unknown", [False, True])
def test_stop_refusal_is_stable_and_retried(lost_start, ledger, monkeypatch, unknown):
    case = lost_start
    if unknown:
        case.answer[0] = None
    expire(ledger, case.job)
    attempts = []

    def refuse(*args, **kwargs):
        attempts.append(args)
        raise RuntimeError("ownership unavailable")

    monkeypatch.setattr(units, "stop", refuse)
    case.discovery.reconcile(ledger)
    reason = ledger.get_deployment(case.row.instance).readiness_failure
    before = [e for e in ledger.list_events() if e.kind == "deployment.readiness_failed"]
    assert len(before) == 1
    if unknown:
        case.answer[0] = Ready({}, "ready")
    for _ in range(3):
        case.discovery.reconcile(ledger)
        assert ledger.get_deployment(case.row.instance).readiness_failure == reason
    assert len(attempts) == 4
    assert [e for e in ledger.list_events() if e.kind == "deployment.readiness_failed"] == before
    assert reason.count("job stop refused or failed") == 1
    monkeypatch.setattr(units, "stop", lambda *a, **k: k["before_stop"]())
    case.discovery.reconcile(ledger)
    assert ledger.get_job(case.job.id).state == "cancelled"


def test_unknown_recovery_emits_degraded_and_releases_lease(lost_start, ledger):
    case = lost_start
    lease = ledger.create_lease(case.row.instance, "owner", "1h")
    case.answer[0] = None
    expire(ledger, case.job)
    case.discovery.reconcile(ledger)
    assert ledger.get_deployment(case.row.instance).state == "starting"
    assert ledger.get_lease(lease.id).released_at is None
    case.answer[0] = Ready({}, "ready")
    case.discovery.reconcile(ledger)
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "degraded" and row.readiness_failure
    assert ledger.get_lease(lease.id).released_at
    events = [e for e in ledger.list_events() if e.kind == "deployment.degraded"]
    assert len(events) == 1 and events[0].message == row.readiness_failure


@pytest.mark.parametrize("stalled", ["permanent", "retryable"])
def test_first_stalled_marker_starts_deadline(stalled):
    clocks = StartClocks(0, 100, 10)
    clocks.observe(5, Ready({}, "starting", stalled=stalled, progress="a", waiting="pool"))
    assert clocks.progress_started and not clocks.paused
    clocks.observe(14, Ready({}, "starting", stalled=stalled, progress="b"))
    clocks.observe(15, Ready({}, "starting", progress="b"))
    assert clocks.expired(15) == "readiness no-progress deadline expired"


@pytest.mark.parametrize("admitted", [False, True])
def test_dead_worker_cancellation_fences_admission(lost_start, ledger, monkeypatch, admitted):
    from pathlib import Path

    from cobox.hangar import readiness

    case = lost_start
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET state='queued',admitted_at=NULL,started_at=NULL")
    payload = Path(case.job.log_path).with_suffix(".env")
    payload.write_text("private")
    complete = ledger.finish_job

    def finish(job_id, state, **kwargs):
        if admitted:
            ledger.mark_job_running(job_id)
        result = complete(job_id, state, **kwargs)
        if admitted:
            assert result.state == "running" and payload.exists()
        return result

    monkeypatch.setattr(ledger, "finish_job", finish)

    def stop(unit, **kwargs):
        assert unit == case.job.unit_name and payload.exists()
        kwargs["before_stop"]()
        case.stops.append(unit)

    monkeypatch.setattr(units, "stop", stop)
    # Restore normal completion after the conditional cancellation's admission race.
    conditional_finish = readiness.finish_job

    def completion(*args, **kwargs):
        if "expected_state" not in kwargs:
            monkeypatch.setattr(ledger, "finish_job", complete)
        return conditional_finish(*args, **kwargs)

    monkeypatch.setattr(readiness, "finish_job", completion)
    readiness.stop_start_job(
        case.discovery.config, ledger, case.job.id, "worker died", deployment=case.row
    )
    assert ledger.get_job(case.job.id).state == "cancelled"
    assert bool(case.stops) == admitted
    assert not payload.exists()


@pytest.mark.parametrize("unknown", [False, True])
def test_finished_worker_preserves_failed_verification_supervisor(lost_start, ledger, unknown):
    case = lost_start
    ledger.record_app_ready(case.row.instance, Ready({}, "ready"))
    ledger.release_job_slot(case.job.id)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='degraded',fixture_id='fx',"
            "fixture_verification='failed',fixture_verification_reason='checks failed',"
            "fixture_state_path='state',notes='fixture verification failed'"
        )
    expire(ledger, case.job)
    case.answer[0] = None if unknown else Ready({}, "starting", reason="pod restart")
    for _ in range(2):
        case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "degraded" and row.ready_at is None
    assert row.fixture_verification == "failed" and row.readiness_failure is None
    assert row.adapter_unknown == unknown
    job = ledger.get_job(case.job.id)
    assert job.state == "running" and job.slot_released_at
    assert not case.stops


@pytest.mark.parametrize("released", [False, True])
@pytest.mark.parametrize("unknown_at_ceiling", [False, True])
def test_dead_worker_bad_poll_recovery_and_ceiling(
    lost_start, ledger, released, unknown_at_ceiling
):
    case = lost_start
    lease = ledger.create_lease(case.row.instance, "owner", "1h")
    if released:
        ledger.record_app_ready(case.row.instance, Ready({}, "ready"))
        ledger.release_job_slot(case.job.id)
    case.answer[0] = None
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.adapter_unknown and row.readiness_failure is None
    assert ledger.get_job(case.job.id).state == "running" and not case.stops
    case.answer[0] = Ready({}, "starting", reason="still building", stalled="permanent")
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert not row.adapter_unknown and row.readiness_failure is None
    assert ledger.get_job(case.job.id).state == "running" and not case.stops
    assert ledger.get_lease(lease.id).released_at is None
    expire(ledger, case.job)
    case.answer[0] = None if unknown_at_ceiling else Ready({}, "starting")
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == ("starting" if unknown_at_ceiling or released else "degraded")
    assert "ceiling expired" in row.readiness_failure
    assert ledger.get_job(case.job.id).state == ("running" if released else "cancelled")
    assert case.stops == ([] if released else [case.job.unit_name])


def test_dead_worker_unknown_poll_can_recover_to_ready(lost_start, ledger):
    case = lost_start
    case.answer[0] = None
    case.discovery.reconcile(ledger)
    assert ledger.get_deployment(case.row.instance).adapter_unknown
    case.answer[0] = Ready({}, "ready")
    case.discovery.reconcile(ledger)
    expire(ledger, case.job)
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "ready" and row.readiness_failure is None
    assert not row.adapter_unknown and not case.stops
    assert ledger.get_job(case.job.id).slot_released_at


@pytest.mark.parametrize("queued_race", [False, True])
def test_stop_waits_for_launch_then_reconcile_retries(lost_start, ledger, monkeypatch, queued_race):
    from cobox.hangar.readiness import stop_start_job

    case = lost_start
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE job SET state=? WHERE id=?",
            ("queued" if queued_race else "launching", case.job.id),
        )
    complete = ledger.finish_job
    if queued_race:

        def finish(job_id, state, **kwargs):
            with ledger.database.transaction() as connection:
                connection.execute("UPDATE job SET state='launching' WHERE id=?", (job_id,))
            return complete(job_id, state, **kwargs)

        monkeypatch.setattr(ledger, "finish_job", finish)
    reason = "readiness ceiling expired; next: cobox destroy sample"
    ledger.record_readiness_failure(case.row.instance, reason)
    stop_start_job(case.discovery.config, ledger, case.job.id, reason, deployment=case.row)
    assert ledger.get_job(case.job.id).state == "launching"
    assert ledger.job_stop_reason(case.job.id) is None and not case.stops
    ledger.mark_job_running(case.job.id)
    monkeypatch.setattr(ledger, "finish_job", complete)
    case.discovery.reconcile_deploy_requests(ledger)
    assert ledger.get_job(case.job.id).state == "cancelled"
    assert case.stops == [case.job.unit_name]
    assert ledger.job_stop_reason(case.job.id) == reason


def test_ready_row_clears_leftover_readiness_failure(lost_start, ledger):
    case = lost_start
    ledger.set_deployment_state(case.row.instance, "ready")
    ledger.record_readiness_failure(case.row.instance, "left by an older daemon")
    case.answer[0] = Ready({}, "ready")
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "ready" and row.readiness_failure is None
    assert not case.stops


def test_readable_ceiling_after_slot_release_can_still_recover(lost_start, ledger):
    case = lost_start
    lease = ledger.create_lease(case.row.instance, "owner", "1h")
    ledger.record_app_ready(case.row.instance, Ready({}, "ready"))
    ledger.release_job_slot(case.job.id)
    expire(ledger, case.job)
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "starting" and "ceiling expired" in row.readiness_failure
    assert ledger.get_lease(lease.id).released_at is None
    case.answer[0] = Ready({}, "ready")
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "ready" and row.readiness_failure is None
    assert ledger.get_job(case.job.id).state == "running" and not case.stops
    assert ledger.get_lease(lease.id).released_at is None


@pytest.mark.parametrize("job_state", ["succeeded", "failed", "cancelled"])
@pytest.mark.parametrize("unknown", [False, True])
def test_terminal_supervisor_after_slot_release_cannot_recover(
    lost_start, ledger, job_state, unknown
):
    case = lost_start
    lease = ledger.create_lease(case.row.instance, "owner", "1h")
    ledger.record_app_ready(case.row.instance, Ready({}, "ready"))
    ledger.release_job_slot(case.job.id)
    ledger.finish_job(case.job.id, job_state, exit_code=1, error="supervisor stopped")
    begin(
        ledger.database,
        instance=case.row.instance,
        deployment_uid=case.row.uid,
        deploy_unit_name="dead-worker",
        responded_at=attempts.now(),
    )
    case.answer[0] = None if unknown else Ready({}, "starting", reason="blip")
    case.discovery.reconcile(ledger)
    verdict = ledger.get_deployment(case.row.instance).readiness_failure
    assert verdict
    case.answer[0] = Ready({}, "ready")
    for _ in range(3):
        case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "degraded" and row.readiness_failure == verdict
    assert ledger.get_lease(lease.id).released_at
    assert ledger.get_job(case.job.id).state == job_state and not case.stops
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == "failed" and record["reason"] == verdict


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("unknown_at_ceiling", [False, True])
def test_released_supervisor_verdict_stays_until_ready(
    lost_start, ledger, config, nested, unknown_at_ceiling
):
    case = lost_start
    lease = ledger.create_lease(case.row.instance, "owner", "1h")
    if nested:
        fixture = seed_fixture(config, ledger, case.row.revision)
        worker = submit_running(ledger, config, job_class="build", owner="owner", argv=["fixture"])
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET deploy_unit_name=NULL")
            connection.execute(
                "INSERT INTO fixture_build_deployment(deployment_instance,fixture_id,job_id) "
                "VALUES (?,?,?)",
                (case.row.instance, fixture.id, worker.id),
            )
    ledger.record_app_ready(case.row.instance, Ready({}, "ready"))
    ledger.release_job_slot(case.job.id)
    begin(
        ledger.database,
        instance=case.row.instance,
        deployment_uid=case.row.uid,
        deploy_unit_name="dead-worker",
        responded_at=attempts.now(),
    )
    expire(ledger, case.job)
    case.answer[0] = None if unknown_at_ceiling else Ready({}, "starting", reason="never recovers")
    case.discovery.reconcile(ledger)
    verdict = ledger.get_deployment(case.row.instance).readiness_failure
    assert "ceiling expired" in verdict
    case.answer[0] = Ready({}, "starting", reason="never recovers")
    for _ in range(6):
        case.discovery.reconcile(ledger)
        row = ledger.get_deployment(case.row.instance)
        assert row.state == "starting" and row.readiness_failure == verdict
        assert ledger.get_lease(lease.id).released_at is None
    events = [e for e in ledger.list_events() if e.kind == "deployment.readiness_failed"]
    assert len(events) == 1 and events[0].message == verdict
    settle(ledger, "attempt", recovering=True)
    attempts.flush(ledger.database)
    failed = attempts.get(ledger.database, "attempt")
    assert failed["outcome"] == "failed" and failed["finished_at"]
    assert failed["reason"] == verdict
    assert failed["next_command"] == (
        f"cobox fixture show {fixture.id}" if nested else deploy_command(case.row)
    )
    case.answer[0] = Ready({}, "ready")
    case.discovery.reconcile(ledger)
    row = ledger.get_deployment(case.row.instance)
    assert row.state == "ready" and row.readiness_failure is None
    assert ledger.get_lease(lease.id).released_at is None
    assert ledger.get_job(case.job.id).state == "running" and not case.stops
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt") == failed
    begin(
        ledger.database,
        "retry",
        instance=case.row.instance,
        deployment_uid=case.row.uid,
        deploy_unit_name="dead-worker",
        responded_at=attempts.now(),
    )
    settle(ledger, "retry")
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "retry")["outcome"] == "succeeded"


def test_new_readiness_failure_with_same_reason_emits_event(lost_start, ledger):
    reason = "readiness ceiling expired; next: cobox destroy sample"
    for _ in range(3):
        for _ in range(6):
            ledger.record_readiness_failure(lost_start.row.instance, reason)
        ledger.begin_readiness_wait(lost_start.row.instance)
    events = [e for e in ledger.list_events() if e.kind == "deployment.readiness_failed"]
    assert len(events) == 3 and all(e.message == reason for e in events)
