"""ADR 0013 clocks and effects, with controlled time and owned resources."""

from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest
from app_support import submit_running
from command_support import assert_commands_parse

from cobox.core import ownership, units
from cobox.core.config import Readiness
from cobox.core.models import parse_timestamp, timestamp, utc_now
from cobox.hangar.app import AdapterUnknown
from cobox.hangar.app.results import Ready, Retry, parse_result
from cobox.hangar.readiness import StartClocks, wait_ready
from cobox.hangar.recovery import deploy_command


@pytest.mark.parametrize("key", ["progress", "waiting"])
@pytest.mark.parametrize("value", [None, "", "opaque"])
def test_optional_claims(key, value):
    answer = parse_result(Ready, {"state": "starting", key: value})
    assert getattr(answer, key) == value
    assert getattr(parse_result(Ready, {"state": "starting"}), key) is None


@pytest.mark.parametrize("key", ["progress", "waiting"])
@pytest.mark.parametrize("value", [False, 1, [], {}])
def test_non_string_claim_is_unknown(key, value):
    with pytest.raises(ValueError, match=key):
        parse_result(Ready, {"state": "starting", key: value})


def test_new_markers_only_and_readiness_ends_clock():
    clocks = StartClocks(0, 100, 10)
    for now, marker in [(1, "a"), (5, "b"), (9, "a"), (13, "b")]:
        clocks.observe(now, Ready({}, "starting", progress=marker))
        assert clocks.expired(now) is None
    clocks.observe(15, Ready({}, "starting", progress="a"))
    assert clocks.expired(15) == "readiness no-progress deadline expired"
    assert clocks.seen == {"a", "b"}


def test_waiting_is_renewed_each_poll_and_unknown_never_pauses():
    clocks = StartClocks(0, 100, 10)
    clocks.observe(0, Ready({}, "starting", progress="a"))
    clocks.observe(5, Ready({}, "starting", waiting="remote pool: inspect queue"))
    clocks.observe(20, Ready({}, "starting", waiting="remote pool: inspect queue"))
    assert clocks.elapsed == 5
    clocks.observe(30, None)
    assert clocks.elapsed == 5 and not clocks.paused
    assert clocks.expired(50, readable=False) is None
    clocks.observe(51, Ready({}, "starting"))
    assert clocks.expired(51) == "readiness no-progress deadline expired"


def test_lapsed_wait_resumes_no_progress_clock():
    clocks = StartClocks(0, 100, 10)
    clocks.observe(0, Ready({}, "starting", progress="a"))
    clocks.observe(8, Ready({}, "starting", waiting="pool"))
    clocks.observe(40, Ready({}, "starting"))
    assert clocks.expired(40) is None
    clocks.observe(42, Ready({}, "starting"))
    assert clocks.expired(42) == "readiness no-progress deadline expired"


@pytest.mark.parametrize("stalled", ["permanent", "retryable"])
def test_stalled_claims_neither_reset_nor_pause(stalled):
    clocks = StartClocks(0, 100, 10)
    clocks.observe(0, Ready({}, "starting", progress="a"))
    clocks.observe(10, Ready({}, "starting", stalled=stalled, progress="b", waiting="pool"))
    assert clocks.seen == {"a", "b"}
    assert clocks.expired(10) == "readiness no-progress deadline expired"


def test_no_progress_claim_means_ceiling_only():
    clocks = StartClocks(0, 100, 10)
    clocks.observe(50, Ready({}, "starting"))
    assert clocks.expired(50) is None
    clocks.observe(100, Ready({}, "starting", waiting="pool"))
    assert clocks.expired(100) == "readiness ceiling expired"


@pytest.fixture
def start_case(config, ledger, managed, monkeypatch):
    row = managed()
    ledger.set_deployment_state(row.instance, "starting")
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        unit_name=row.unit_name,
    )
    # The admission timestamp's wall clock and the test's monotonic clock agree.
    admitted_at = parse_timestamp(job.admitted_at)
    monkeypatch.setattr("cobox.hangar.readiness.utc_now", lambda: admitted_at)
    now = [0]
    stops = []

    def stop(unit, **kw):
        assert not ledger.job_stop_reason(job.id)
        kw["before_stop"]()
        stops.append((unit, ledger.job_stop_reason(job.id), kw))

    real_stop = units.stop
    monkeypatch.setattr(units, "stop", stop)
    discovery = SimpleNamespace(ready=lambda _: Ready({}, "starting", progress="a"))
    discovery.retry = lambda _: Retry({}, [])

    def wait(**options):
        return wait_ready(
            replace(config, readiness=Readiness(no_progress="10s", ceiling="100s")),
            ledger,
            discovery,
            row.instance,
            monotonic=lambda: now[0],
            sleep=options.pop("sleep", lambda seconds: now.__setitem__(0, now[0] + seconds)),
            poll_interval=1,
            **options,
        )

    return SimpleNamespace(
        row=row,
        job=job,
        clock=now,
        stops=stops,
        discovery=discovery,
        wait=wait,
        real_stop=real_stop,
    )


@pytest.mark.parametrize("retained", [False, True])
def test_failure_stops_only_selected_job_and_records_reason(ledger, start_case, retained):
    case = start_case
    if retained:
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET retained_fixture_id='corpus'")
    state, reason = case.wait(job_id=case.job.id, retained=retained)
    assert state == "degraded" and "no-progress" in reason and "next:" in reason
    assert_commands_parse(reason)
    assert case.stops[0][0] == case.job.unit_name
    assert case.stops[0][1] == reason
    assert case.stops[0][2].get("wait", True) is not retained
    assert ledger.get_deployment(case.row.instance).readiness_failure == reason
    assert ledger.get_deployment(case.row.instance).namespace == case.row.namespace
    assert ledger.get_job(case.job.id).state == ("running" if retained else "cancelled")
    assert not any(e.kind == "job.requeued" for e in ledger.list_events())


def test_exited_start_points_to_bounded_log_command(ledger, start_case):
    case = start_case
    ledger.finish_job(case.job.id, "failed", exit_code=7)
    state, reason = case.wait(job_id=case.job.id)
    assert state == "degraded"
    assert f"cobox job logs {case.job.id}" in reason
    assert_commands_parse(reason)
    assert case.job.log_path not in reason


def test_fixture_build_failure_next_command_parses(ledger, start_case):
    from cobox.hangar.readiness import next_command

    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at) "
            "VALUES ('corpus','test','fake:identity','failed','now')"
        )
        connection.execute(
            "INSERT INTO fixture_build_deployment (deployment_instance,fixture_id,job_id) "
            "VALUES (?,?,?)",
            (start_case.row.instance, "corpus", start_case.job.id),
        )
    command = next_command(ledger, start_case.row)
    assert command == "cobox fixture show corpus"
    assert_commands_parse(command)


def test_resume_without_progress_is_bounded_only_by_ceiling(ledger, start_case):
    case = start_case
    case.discovery.ready = lambda _: Ready({}, "starting", waiting=None)
    state, reason = case.wait(resume=True)
    assert state == "starting" and "ceiling" in reason
    assert case.clock[0] == 100 and "cobox resume" in reason
    assert_commands_parse(reason)
    assert not case.stops and ledger.get_job(case.job.id).state == "running"


@pytest.mark.parametrize("clock", ["ceiling", "no_progress"])
@pytest.mark.parametrize("ready_after", [False, True])
def test_retry_records_result_then_reads_ready_before_expired_clock(
    ledger,
    start_case,
    clock,
    ready_after,
):
    case = start_case
    answers = []
    retried = []

    def ready(_):
        answers.append(case.clock[0])
        if retried:
            assert any(e.kind == "deployment.retry" for e in ledger.list_events())
            return Ready({}, "ready" if ready_after else "starting", progress="new", waiting="pool")
        if case.clock[0] == 0:
            return Ready({}, "starting", progress="a")
        return Ready({}, "starting", stalled="retryable")

    def retry(_):
        assert not case.stops
        case.clock[0] += 80
        assert not case.stops
        retried.append(True)
        return Retry({}, ["build"])

    case.discovery.ready = ready
    case.discovery.retry = retry
    state, reason = case.wait(
        job_id=case.job.id,
        ceiling=100 if clock == "ceiling" else 200,
        no_progress=200 if clock == "ceiling" else 60,
    )
    assert answers[-1] == 111
    assert state == ("ready" if ready_after else "degraded")
    assert bool(case.stops) is not ready_after
    if not ready_after:
        assert ("ceiling" if clock == "ceiling" else "no-progress") in reason


def test_unknown_blocks_no_progress_but_not_ceiling(ledger, start_case):
    case = start_case
    unknown = AdapterUnknown(
        "unreadable",
        subcommand=["ready"],
        checkout=case.row.checkout_path,
        sha=None,
        exit_code=1,
        stderr_tail="",
        repro="ready",
    )

    def ready(_):
        if case.clock[0] == 0:
            return Ready({}, "starting", progress="a", waiting="pool")
        raise unknown

    case.discovery.ready = ready
    state, reason = case.wait(job_id=case.job.id)
    assert case.clock[0] == 100
    assert state == "starting" and ledger.get_deployment(case.row.instance).state == "starting"
    assert "ceiling" in reason and "unknown since" in reason
    assert ledger.get_deployment(case.row.instance).adapter_unknown
    assert ledger.get_deployment(case.row.instance).waiting is None
    assert len(case.stops) == 1


def test_readable_answer_after_unknown_fires_no_progress(ledger, start_case):
    case = start_case

    def ready(_):
        if 1 <= case.clock[0] < 20:
            raise AdapterUnknown(
                "unreadable",
                subcommand=["ready"],
                checkout=case.row.checkout_path,
                sha=None,
                exit_code=1,
                stderr_tail="",
                repro="ready",
            )
        return Ready({}, "starting", progress="a")

    case.discovery.ready = ready
    _, reason = case.wait(job_id=case.job.id)
    assert case.clock[0] == 20 and "no-progress" in reason


def test_preemption_gets_fresh_clocks_and_marker_set(ledger, start_case):
    case = start_case

    def sleep(seconds):
        case.clock[0] += seconds
        if case.clock[0] == 5:
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE job SET state='queued', admitted_at=NULL, started_at=NULL WHERE id=?",
                    (case.job.id,),
                )
        elif case.clock[0] == 40:
            ledger.mark_job_running(case.job.id, at=timestamp(utc_now() + timedelta(seconds=40)))

    # A queued job and a real new admission reset clocks even with the same marker.
    _, reason = case.wait(job_id=case.job.id, sleep=sleep)
    assert case.clock[0] == 50 and "no-progress" in reason
    assert len(case.stops) == 1
    assert len([e for e in ledger.list_events() if e.kind == "deployment.readiness_failed"]) == 1


def test_ownership_mismatch_refuses_stop_at_effect(ledger, start_case, monkeypatch):
    case = start_case
    monkeypatch.setattr(units, "stop", case.real_stop)
    # Real units.stop checks the foreign stamp before recording or signalling.
    monkeypatch.setattr(units, "read_stamp", lambda _: ownership.Stamp({"daemon": "other"}))
    case.discovery.ready = lambda _: Ready({}, "starting", stalled="permanent", waiting="pool")
    _, reason = case.wait(job_id=case.job.id)
    assert "refusing" in reason and "waiting: pool" in reason
    assert ledger.get_job(case.job.id).state == "running"
    assert ledger.job_stop_reason(case.job.id) is None
    assert ledger.get_deployment(case.row.instance).readiness_failure == reason


def test_failed_start_is_not_promoted_by_late_discovery(config, ledger, managed, monkeypatch):
    from cobox.hangar.discovery import Discovery

    row = managed()
    ledger.record_readiness_failure(
        row.instance, "ceiling expired; next: cobox destroy sample", degrade=True
    )
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr(discovery, "ready", lambda _: Ready({}, "ready"))
    discovery.reconcile(ledger)
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and "ceiling expired" in current.readiness_failure
    ledger.set_deployment_state(row.instance, "ready")
    assert ledger.get_deployment(row.instance).readiness_failure is None


def test_retry_always_reads_ready_after_recording_even_if_start_unit_exited(ledger, start_case):
    case = start_case
    retried = []
    case.discovery.ready = lambda _: (
        Ready({}, "ready") if retried else Ready({}, "starting", stalled="retryable")
    )

    def retry(_):
        case.clock[0] += 100
        retried.append(True)
        ledger.finish_job(case.job.id, "succeeded", exit_code=0)
        return Retry({}, ["step"])

    case.discovery.retry = retry
    assert case.wait(job_id=case.job.id) == ("ready", None)
    assert not case.stops


def test_successful_retarget_clears_a_previous_start_failure(ledger, managed):
    row = managed()
    ledger.record_readiness_failure(row.instance, "permanent stall", degrade=True)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='stopping',deploy_unit_name='retarget-unit' "
            "WHERE instance=?",
            (row.instance,),
        )
    result = ledger.finish_retarget(
        row.instance, "retarget-unit", state="ready", values={"revision": "new", "owner": row.owner}
    )
    assert result.state == "ready" and result.readiness_failure is None


def test_readmission_between_polls_discards_old_retry_expiry(ledger, start_case):
    case = start_case
    admitted_again = []
    case.discovery.ready = lambda _: (
        Ready({}, "starting", progress="a")
        if admitted_again
        else Ready({}, "starting", stalled="retryable")
    )

    def retry(_):
        case.clock[0] += 80
        admitted_again.append(timestamp(utc_now() + timedelta(seconds=110)))
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE job SET state='queued', admitted_at=NULL, started_at=NULL WHERE id=?",
                (case.job.id,),
            )
        ledger.mark_job_running(case.job.id, at=admitted_again[0])
        return Retry({}, ["step"])

    case.discovery.retry = retry
    _, reason = case.wait(job_id=case.job.id)
    assert case.clock[0] == 120 and "no-progress" in reason
    assert len(case.stops) == 1


def test_application_reason_cannot_replace_cobox_next_command(start_case):
    case = start_case
    case.discovery.ready = lambda _: Ready(
        {}, "starting", reason="cobox destroy elsewhere was refused", progress="a"
    )
    _, reason = case.wait(job_id=case.job.id)
    assert f"next: {deploy_command(case.row)}" in reason


@pytest.mark.parametrize("stalled", ["permanent", "retryable"])
def test_marker_first_seen_stalled_never_renews_deadline(stalled):
    clocks = StartClocks(0, 100, 10)
    clocks.observe(0, Ready({}, "starting", progress="a"))
    clocks.observe(9, Ready({}, "starting", progress="b", stalled=stalled))
    clocks.observe(10, Ready({}, "starting", progress="b"))
    assert clocks.expired(10) == "readiness no-progress deadline expired"
    assert clocks.seen == {"a", "b"}


def test_resume_no_progress_starts_at_first_marker_after_wait_begins(start_case):
    case = start_case
    case.discovery.ready = lambda _: Ready(
        {}, "starting", progress="a" if case.clock[0] >= 30 else None
    )
    _, reason = case.wait(resume=True)
    assert case.clock[0] == 40 and "no-progress" in reason
    assert not case.stops


@pytest.mark.parametrize("state", ["degraded", "stopping"])
def test_state_move_does_not_skip_owned_start_stop(ledger, start_case, state):
    from pathlib import Path

    case = start_case
    payload = Path(case.job.log_path).with_suffix(".env")
    payload.write_text("secret")
    payload.chmod(0o600)

    def ready(_):
        ledger.set_deployment_state(case.row.instance, state, notes="concurrent change")
        return Ready({}, "starting", progress="a")

    case.discovery.ready = ready
    _, reason = case.wait(job_id=case.job.id)
    assert "no-progress" in reason and len(case.stops) == 1
    assert ledger.get_job(case.job.id).state == "cancelled"
    assert ledger.get_deployment(case.row.instance).readiness_failure == reason
    assert ledger.get_deployment(case.row.instance).state == state
    assert not payload.exists()


@pytest.mark.parametrize("gone_path", ["state", "disappearance"])
def test_gone_and_readoption_clear_start_verdict(config, ledger, managed, gone_path):
    row = managed()
    ledger.record_readiness_failure(row.instance, "old ceiling", degrade=True)
    if gone_path == "state":
        ledger.set_deployment_state(row.instance, "gone")
    else:
        assert ledger.mark_missing_gone(set()) == [row.instance]
    assert ledger.get_deployment(row.instance).readiness_failure is None
    # Also cover adoption from a historical gone row that still had evidence.
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET readiness_failure='stale' WHERE instance=?", (row.instance,)
        )
    adopted = ledger.adopt_deployment(
        dict(
            instance=row.instance,
            namespace=row.namespace,
            state="ready",
            checkout_path=row.checkout_path,
            release="r",
            app_host="h",
            base_url="b",
        )
    )
    assert adopted.state == "ready" and adopted.readiness_failure is None


@pytest.mark.parametrize("moved", [False, True])
def test_promote_wait_failure_never_promotes_or_poison_ready_row(
    config, ledger, managed, monkeypatch, moved
):
    from cobox.hangar import resume
    from cobox.hangar.discovery import Discovery

    row = managed()
    ledger.set_deployment_state(row.instance, "ready")
    clock = [0]
    promoted = []
    monkeypatch.setattr(resume.qdrant_memory, "promote_deployment", lambda *a: promoted.append(a))

    def ready(self, _):
        if moved:
            ledger.set_deployment_state(row.instance, "degraded", notes="discovery moved it")
        return Ready({}, "starting")

    monkeypatch.setattr(Discovery, "ready", ready)
    with pytest.raises(resume.ResumeError, match="ceiling"):
        resume._promote_running(
            config,
            ledger,
            ledger.get_deployment(row.instance),
            owner=None,
            ttl="1h",
            readiness_timeout=10,
            poll_interval=1,
            monotonic=lambda: clock[0],
            sleep=lambda s: clock.__setitem__(0, clock[0] + s),
        )
    assert not promoted
    assert ledger.get_deployment(row.instance).readiness_failure is None
    monkeypatch.setattr(Discovery, "ready", lambda *_: Ready({}, "ready"))
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    discovery.reconcile(ledger)
    assert ledger.get_deployment(row.instance).state == "ready"


def test_retarget_claim_clears_previous_start_failure(ledger, managed):
    row = managed()
    ledger.record_readiness_failure(row.instance, "old ceiling", degrade=True)
    row = ledger.get_deployment(row.instance)
    ledger.begin_retarget(row, "retarget-unit", "owner", "1h")
    claimed = ledger.get_deployment(row.instance)
    assert claimed.state == "stopping" and claimed.readiness_failure is None
