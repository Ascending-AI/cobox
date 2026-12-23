import shlex
from datetime import UTC, datetime, timedelta

import pytest

from cobox.attempts import failure, project, recover, settle
from cobox.core import attempts, db, models
from cobox.core.db import Database, migrate
from cobox.core.ledger import Ledger
from cobox.tower.jobs import CANCELLED_BY_REQUEST


@pytest.mark.parametrize("padding", [0, 600])
@pytest.mark.parametrize("structured", [False, True])
def test_failure_keeps_complete_retry_before_summarizing(ledger, padding, structured):
    argv = ["cobox", "run", "--class", "eval", "--", "tool", "long argument " * 80, "--no-publish"]
    command = shlex.join(argv)
    reason = f"command failed {'x' * padding}; next: {command}"
    begin(ledger.database)
    attempts.finish(
        ledger.database,
        "attempt",
        outcome="failed",
        **failure({"reason": reason} if structured else reason, {"kind": "submit_job"}),
    )
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert len(record["reason"]) == 512
    assert record["next_command"] == command
    assert shlex.split(record["next_command"]) == argv
    assert record["next_command_fallback"] == 0


def begin(database, attempt_id="attempt", **values):
    record = (
        dict(
            id=attempt_id,
            kind="deploy",
            owner="owner",
            target="target",
            received_at="2026-01-01T00:00:00.000000Z",
            recorder_pid=1,
            recorder_start="0",
            recorder_boot="previous-boot",
            path="fresh",
        )
        | values
    )
    with database.transaction() as connection:
        connection.execute(
            f"INSERT INTO attempt ({', '.join(record)}) VALUES ({', '.join('?' for _ in record)})",
            tuple(record.values()),
        )
    return attempt_id


def test_wide_record_freezes_and_survives_forget(ledger):
    database = ledger.database
    deployment = ledger.register_deployment("sample", "/missing", "owner")
    attempt_id = begin(database, instance="sample", deployment_uid=deployment.uid)
    attempts.finish(
        database,
        attempt_id,
        outcome="failed",
        reason_code="command_exit",
        reason="command exited with status 7",
        next_command="cobox events",
        at="2026-01-01T00:00:03Z",
    )
    attempts.flush(database)
    before = attempts.get(database, attempt_id)
    ledger.forget_deployment("sample", namespace_live=False)
    attempts.finish(database, attempt_id, outcome="succeeded")
    attempts.flush(database)
    assert attempts.get(database, attempt_id) == before
    assert before["elapsed_seconds"] == before["cobox_seconds"] == 3
    assert before["application_seconds"] == 0


def test_job_queue_runtime_and_adapter_time_do_not_overlap(ledger, monkeypatch):
    database = ledger.database
    attempt_id = begin(database, kind="submit_job")
    with attempts.bound(database, attempt_id):
        ledger.create_job(
            "job",
            "eval",
            "owner",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name="cobox-job",
            log_path="/tmp/log",
            deployment_instance=None,
            detach=False,
        )
    with database.transaction() as connection:
        connection.execute(
            "UPDATE job SET created_at='2026-01-01T00:00:01Z', "
            "started_at='2026-01-01T00:00:04Z', finished_at='2026-01-01T00:00:10Z', "
            "state='succeeded', exit_code=0"
        )
    clock = iter(["2026-01-01T00:00:03Z", "2026-01-01T00:00:06Z"])
    monkeypatch.setattr(attempts, "now", lambda: next(clock))
    with (
        attempts.bound(database, attempt_id),
        attempts.application_call(),
        attempts.application_call(),
    ):
        pass
    monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:10Z")
    settle(ledger, attempt_id)
    attempts.flush(database)
    record = attempts.get(database, attempt_id)
    assert record["queue_seconds"] == 3
    assert record["run_seconds"] == 6
    assert record["adapter_seconds"] == 1
    assert record["application_seconds"] == 7
    assert record["cobox_seconds"] == 3
    assert record["elapsed_seconds"] == 10
    assert record["outcome"] == "succeeded"


def test_restart_closes_unlinked_call_and_keeps_admitted_work(ledger):
    database = ledger.database
    interrupted = begin(database, "lost")
    pending = begin(database, "pending", kind="submit_job")
    with attempts.bound(database, pending):
        ledger.create_job(
            "job",
            "eval",
            "owner",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name="cobox-job",
            log_path="/tmp/log",
            deployment_instance=None,
            detach=False,
        )
    recover(ledger)
    attempts.flush(database)
    assert attempts.get(database, interrupted)["outcome"] == "interrupted"
    assert attempts.get(database, pending)["finished_at"] is None
    ledger.finish_job("job", "failed", exit_code=7, error="command exited with status 7")
    recover(ledger)
    attempts.flush(database)
    record = attempts.get(database, pending)
    assert record["outcome"] == "failed" and record["reason_code"] == "command_exit"
    assert record["next_command"] == "cobox job show job"


def test_stopped_deploy_claim_waits_for_discovery(ledger, monkeypatch):
    deployment = ledger.create_cobox_deployment(
        "sample",
        "",
        "owner",
        revision="revision",
        unit_name="cobox-stack-sample",
        deploy_unit_name="cobox-deploy-sample",
        app="fakeapp",
        app_contract=1,
    )
    begin(
        ledger.database,
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        deploy_unit_name=deployment.deploy_unit_name,
    )
    monkeypatch.setattr("cobox.hangar.lifecycle._unit_alive", lambda _: False)
    monkeypatch.setattr(attempts, "recorder_alive", lambda _: True)
    recover(ledger)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["finished_at"] is None
    monkeypatch.setattr(attempts, "recorder_alive", lambda _: False)
    recover(ledger)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["finished_at"] is None
    ledger.degrade_stopped_deploy(
        deployment.instance, deployment.deploy_unit_name, "worker stopped"
    )
    recover(ledger)
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == "failed"
    assert "worker stopped" in record["reason"] and record["next_command"]
    assert record["deployment_uid"] == deployment.uid


def test_request_sessions_are_derived_by_owner_target_success_and_idle_gap(ledger):
    database = ledger.database
    for attempt_id, at, owner, target, outcome in [
        ("a", "00:00", "one", "target", "refused"),
        ("b", "00:03", "two", "target", "refused"),
        ("c", "00:05", "one", "different", "refused"),
        ("d", "00:10", "one", "target", "succeeded"),
        ("e", "00:11", "one", "target", "failed"),
        ("f", "01:11", "one", "target", "failed"),
    ]:
        begin(
            database,
            attempt_id,
            received_at=f"2026-01-01T{at}:00Z",
            owner=owner,
            target=target,
            outcome=outcome,
            finished_at=f"2026-01-01T{at}:01Z",
        )
    with database.transaction() as connection:
        groups = dict(connection.execute("SELECT attempt_id, request_id FROM request_attempt"))
        rows = {row["id"]: dict(row) for row in connection.execute("SELECT * FROM request")}
    assert groups == {"a": "a", "b": "b", "c": "c", "d": "a", "e": "e", "f": "f"}
    assert rows["a"]["outcome"] == "succeeded" and rows["a"]["attempts"] == 2
    assert rows["e"]["outcome"] == rows["f"]["outcome"] == "closed"


def test_unsuccessful_request_has_no_close_time_before_its_idle_boundary(ledger):
    begin(
        ledger.database, received_at=attempts.now(), finished_at=attempts.now(), outcome="refused"
    )
    with ledger.database.transaction() as connection:
        row = connection.execute("SELECT * FROM request").fetchone()
    assert row["outcome"] == "pending" and row["closed_at"] is None


def test_running_call_joined_by_another_attempt_counts_only_its_overlap(ledger, monkeypatch):
    database = ledger.database
    begin(database, "first", operation_id="operation")
    clock = iter(["2026-01-01T00:00:01Z", "2026-01-01T00:00:05Z"])
    monkeypatch.setattr(attempts, "now", lambda: next(clock))
    with attempts.bound(database, "first"), attempts.application_call():
        begin(database, "second", received_at="2026-01-01T00:00:03Z")
        with attempts.bound(database, "second"), database.transaction() as connection:
            attempts.bind_work(connection, operation_id="operation")
    attempts.finish(database, "first", outcome="succeeded", at="2026-01-01T00:00:06Z")
    attempts.finish(database, "second", outcome="succeeded", at="2026-01-01T00:00:06Z")
    attempts.flush(database)
    assert attempts.get(database, "first")["application_seconds"] == 4
    assert attempts.get(database, "second")["application_seconds"] == 2


def test_concurrent_request_closes_at_success_without_splitting_earlier_arrivals(ledger):
    database = ledger.database
    begin(database, "a")
    begin(
        database,
        "b",
        received_at="2026-01-01T00:00:01Z",
        outcome="succeeded",
        finished_at="2026-01-01T00:00:05Z",
    )
    begin(
        database,
        "c",
        received_at="2026-01-01T00:00:02Z",
        outcome="failed",
        finished_at="2026-01-01T00:00:03Z",
    )
    begin(
        database,
        "d",
        received_at="2026-01-01T00:00:06Z",
        outcome="failed",
        finished_at="2026-01-01T00:00:07Z",
    )
    with database.transaction() as connection:
        assert dict(connection.execute("SELECT attempt_id, request_id FROM request_attempt")) == {
            "a": "a",
            "b": "a",
            "c": "a",
            "d": "d",
        }
        row = connection.execute("SELECT * FROM request WHERE id='a'").fetchone()
        assert row["outcome"] == "succeeded" and row["closed_at"] == "2026-01-01T00:00:05Z"


def test_interrupted_adapter_clock_is_explicitly_incomplete(ledger):
    database = ledger.database
    begin(database, adapter_started_at="2026-01-01T00:00:01Z")
    attempts.finish(database, "attempt", outcome="interrupted", at="2026-01-01T00:00:03Z")
    attempts.flush(database)
    record = attempts.get(database, "attempt")
    assert not record["timing_complete"]
    assert "incomplete" in record["time_receipt"]


@pytest.mark.parametrize("job_succeeded", [False, True])
def test_retarget_final_record_uses_final_shape_and_durable_worker_outcome(
    ledger, managed, job_succeeded
):
    database = ledger.database
    deployment = managed()
    begin(
        database,
        path="retarget",
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        target_revision="b" * 40,
        target_identity="previous",
        target_migrations_tree="previous",
    )
    with attempts.bound(database, "attempt"):
        ledger.create_job(
            "job",
            "build",
            "owner",
            ["worker"],
            cwd=None,
            env_keys=[],
            unit_name="cobox-job",
            log_path="/tmp/log",
            deployment_instance=deployment.instance,
            detach=False,
            attempt_role="worker",
        )
    with database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET target_identity=NULL, target_migrations_tree=NULL"
        )
    ledger.finish_job(
        "job",
        "succeeded" if job_succeeded else "failed",
        exit_code=0 if job_succeeded else 7,
        error=None if job_succeeded else "command exited with status 7",
    )
    settle(ledger, "attempt")
    attempts.flush(database)
    record = attempts.get(database, "attempt")
    assert record["outcome"] == ("succeeded" if job_succeeded else "failed")
    assert record["target_identity"] is record["target_migrations_tree"] is None
    assert record["path"] == "retarget"
    if job_succeeded:
        assert record["reason"] is record["reason_code"] is None
    else:
        assert record["reason_code"] == "command_exit" and record["next_command"]


def test_selection_is_not_a_share_and_final_job_links_are_frozen(ledger):
    database = ledger.database
    begin(database, kind="ensure_fixture", path="select")
    project(
        database,
        "attempt",
        {
            "fixture": {"id": "fixture", "state": "ready"},
            "reused": True,
            "dry_run": False,
            "fixture_drift": {"target_revision": "target"},
            "job": None,
        },
    )
    attempts.finish(database, "attempt", outcome="succeeded")
    project(database, "attempt", {"job": {"id": "late-job"}, "action": "build"})
    attempts.flush(database)
    record = attempts.get(database, "attempt")
    assert record["path"] == "select" and record["jobs"] == []
    assert record["result_state"] == "ready" and record["target_revision"] == "target"


@pytest.mark.parametrize("reader", [32, 33])
def test_attempt_migration_keeps_older_reads_writes_and_cleanup_valid(
    tmp_path, monkeypatch, reader
):
    monkeypatch.setattr(db, "MIGRATIONS", db.MIGRATIONS[:47])
    path = tmp_path / "ledger.db"
    monkeypatch.setattr(db, "MIGRATIONS", db.MIGRATIONS[:47])
    with monkeypatch.context() as previous:
        previous.setattr(db, "MIGRATIONS", db.MIGRATIONS[:reader])
        migrate(path)
        old = Ledger(Database(path))
        old.register_deployment("before", "/missing", "owner")
        lease = old.create_lease("before", "owner", "1h")
    migrate(path)
    current = Database(path)
    begin(current, instance="before")
    attempts.finish(current, "attempt", outcome="succeeded")
    with monkeypatch.context() as previous:
        previous.setattr(db, "MIGRATIONS", db.MIGRATIONS[:reader])
        old = Ledger(Database(path))
        assert old.get_deployment("before").owner == "owner"
        old.heartbeat_lease(lease.id)
        old.release_lease(lease.id)
        old.forget_deployment("before", namespace_live=False)
        old.register_deployment("before", "/other", "owner")
    attempts.flush(current)
    assert attempts.get(current, "attempt")["outcome"] == "succeeded"
    with current.transaction() as connection:
        assert not connection.execute("PRAGMA foreign_key_check").fetchall()
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


@pytest.mark.parametrize("phase", ["start", "finish"])
@pytest.mark.parametrize("adapter_fails", [False, True])
def test_timing_write_failure_preserves_adapter_result_and_context(
    ledger, app_repo, config, adapter_overrides, phase, adapter_fails
):
    from cobox.hangar.app import AdapterUnknown
    from cobox.hangar.app.runtime import in_checkout

    begin(ledger.database)
    with ledger.database.transaction() as connection:
        column = "adapter_started_at" if phase == "start" else "adapter_seconds"
        condition = "WHEN NEW.adapter_started_at IS NOT NULL " if phase == "start" else ""
        connection.execute(
            f"CREATE TRIGGER fail_clock BEFORE UPDATE OF {column} ON attempt {condition}"
            "BEGIN SELECT RAISE(FAIL, 'recording unavailable'); END"
        )
    if adapter_fails:
        adapter_overrides(ready={"exit_code": 7, "stderr": "private adapter detail"})
    with attempts.bound(ledger.database, "attempt"):
        if adapter_fails:
            with pytest.raises(AdapterUnknown):
                in_checkout(app_repo, config).ready("sample")
        else:
            assert in_checkout(app_repo, config).ready("sample").state == "ready"
        assert not attempts.IN_APPLICATION.get()
    attempts.flush(ledger.database)
    assert not attempts.get(ledger.database, "attempt")["timing_complete"]


@pytest.mark.serial
def test_recording_does_not_wait_for_ledger_lock(ledger):
    import time

    begin(ledger.database)
    with ledger.database.transaction() as locked:
        locked.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        with attempts.bound(ledger.database, "attempt"), attempts.application_call():
            assert attempts.IN_APPLICATION.get()
        assert time.monotonic() - started < 0.5
    assert not attempts.IN_APPLICATION.get()


def test_recovery_isolates_bad_records_and_bounds_a_pass(ledger, monkeypatch):
    for name in ("bad", "good", "later"):
        begin(ledger.database, name)
    calls = []

    def settle_record(_ledger, attempt_id, **_kwargs):
        calls.append(attempt_id)
        if attempt_id == "bad":
            raise RuntimeError("one corrupt record")

    monkeypatch.setattr("cobox.attempts.settle", settle_record)
    clock = iter([0, 0, 0.5, 2])
    monkeypatch.setattr("cobox.attempts.time.monotonic", lambda: next(clock))
    recover(ledger)
    attempts.flush(ledger.database)
    assert calls == ["bad", "good"]
    monkeypatch.setattr("cobox.attempts.time.monotonic", lambda: 0)
    recover(ledger)
    attempts.flush(ledger.database)
    assert calls == ["bad", "good", "later"]


@pytest.mark.parametrize("state", ["ready", "degraded"])
def test_dead_worker_and_unknown_adapter_wait_for_resolved_state(ledger, managed, state):
    deployment = managed(deploy_unit_name="worker")
    ledger.set_deployment_state(deployment.instance, "starting")
    begin(
        ledger.database,
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        deploy_unit_name="worker",
        responded_at=attempts.now(),
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET adapter_unknown=1, deploy_unit_name='worker'")
    recover(ledger)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["finished_at"] is None
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET adapter_unknown=0")
    recover(ledger)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["finished_at"] is None
    ledger.set_deployment_state(deployment.instance, state, notes="resolved observation")
    recover(ledger)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["outcome"] == (
        "succeeded" if state == "ready" else "failed"
    )


def test_shared_worker_runtime_includes_peers_that_have_already_finished(ledger):
    for name, at in [("builder", "00"), ("joiner", "03")]:
        begin(ledger.database, name, received_at=f"2026-01-01T00:00:{at}Z")
        project(ledger.database, name, {"job": {"id": "worker"}})
    with attempts.bound(ledger.database, "builder"):
        ledger.create_job(
            "worker",
            "build",
            "owner",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name="worker",
            log_path="/missing",
            deployment_instance=None,
            detach=False,
            attempt_role="worker",
        )
        ledger.create_job(
            "start",
            "build",
            "owner",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name="start",
            log_path="/missing",
            deployment_instance=None,
            detach=False,
        )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE job SET created_at='2026-01-01T00:00:01Z', "
            "started_at='2026-01-01T00:00:02Z', "
            "finished_at='2026-01-01T00:00:08Z', state='succeeded'"
        )
    attempts.finish(ledger.database, "builder", outcome="succeeded", at="2026-01-01T00:00:09Z")
    attempts.finish(ledger.database, "joiner", outcome="succeeded", at="2026-01-01T00:00:09Z")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "joiner")
    assert record["run_seconds"] == record["application_seconds"] == 5
    assert record["cobox_seconds"] == 1


@pytest.mark.parametrize(
    "text",
    [
        "adapter failed [subcommand=ready; stderr='private-secret'; repro=command]",
        "pause failed; stderr tail: 'private-secret'",
    ],
)
def test_final_reason_excludes_adapter_stderr_and_is_bounded(ledger, text):
    begin(ledger.database)
    attempts.finish(ledger.database, "attempt", outcome="failed", reason=text)
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert "private-secret" not in record["reason"]
    assert len(record["reason"]) <= 512
    from cobox.attempts import failure

    detail = failure(text + "; next: private-secret", record)
    assert "private-secret" not in str(detail)


def test_cleanup_retry_guidance_excludes_unknown_adapter_detail():
    from cobox.attempts import failure

    detail = failure(
        "cleanup incomplete: app stop failed; next: cobox destroy sample; "
        "adapter detail: adapter exited unsuccessfully [subcommand=stop; "
        "stderr='private-secret; next: unsafe command'; repro=adapter stop]",
        {"kind": "destroy", "instance": "sample"},
    )
    assert detail["reason"] == "cleanup incomplete: app stop failed; next: cobox destroy sample"
    assert detail["next_command"] == "cobox destroy sample"
    assert detail["next_command_fallback"] is False
    assert "private-secret" not in str(detail)


@pytest.mark.serial
def test_queued_writes_retry_and_keep_adapter_intervals_in_order(ledger, monkeypatch):
    import sqlite3
    import time

    database = ledger.database
    begin(database)
    clock = iter(
        [
            "2026-01-01T00:00:01Z",
            "2026-01-01T00:00:03Z",
            "2026-01-01T00:00:04Z",
            "2026-01-01T00:00:07Z",
        ]
    )
    monkeypatch.setattr(attempts, "now", lambda: next(clock))
    with database.transaction() as locked:
        locked.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        with attempts.bound(database, "attempt"):
            with attempts.application_call():
                pass
            with attempts.application_call():
                pass
        attempts.finish(database, "attempt", outcome="succeeded", at="2026-01-01T00:00:08Z")
        assert time.monotonic() - started < 0.2
        assert not attempts.flush(database, timeout=0.01)
    attempts.flush(database)
    record = attempts.get(database, "attempt")
    assert record["outcome"] == "succeeded" and record["timing_complete"]
    assert record["application_seconds"] == 5 and record["adapter_started_at"] is None
    # Exercise retry after SQLite's busy timeout, without adding ten seconds.
    real_transaction = attempts.transaction
    failures = []

    @attempts.contextmanager
    def busy_once(db):
        if not failures:
            failures.append(True)
            raise sqlite3.OperationalError("database is locked")
        with real_transaction(db) as connection:
            yield connection

    monkeypatch.setattr(attempts, "transaction", busy_once)
    attempts.begin(
        database,
        dict(
            id="retry",
            kind="lease",
            owner="owner",
            target="t",
            received_at="2026-01-01T00:00:00Z",
            recorder_pid=1,
            recorder_start="0",
            recorder_boot="old",
        ),
    )
    attempts.finish(database, "retry", outcome="succeeded", at="2026-01-01T00:00:08Z")
    attempts.flush(database)
    assert attempts.get(database, "retry")["outcome"] == "succeeded" and failures


@pytest.mark.serial
def test_bounded_queue_logs_overflow_marks_timing_and_bounds_shutdown(ledger, monkeypatch, caplog):
    import time

    database = ledger.database
    begin(database)
    monkeypatch.setattr(attempts, "QUEUE_LIMIT", 2)
    with database.transaction() as locked:
        locked.execute("BEGIN IMMEDIATE")
        with attempts.bound(database, "attempt"):
            assert attempts.submit(
                database, lambda: attempts._finish(database, "attempt", outcome="succeeded")
            )
            assert attempts.submit(database, lambda: None)
            assert not attempts.submit(database, lambda: None)
        current = attempts.writer(database)
        assert len(current.pending) <= 2 and current.dropped == 1
        start = time.monotonic()
        attempts.drain(database, timeout=0.01)
        assert time.monotonic() - start < 0.2
    assert current.flush(timeout=2)
    record = attempts.get(database, "attempt")
    assert not record["timing_complete"]
    assert "count=1" in caplog.text and "drain timed out" in caplog.text


@pytest.mark.parametrize("state,code", [("failed", 7), ("cancelled", None), ("succeeded", 0)])
def test_retarget_worker_wins_over_unit_and_later_deployment_state(ledger, managed, state, code):
    database = ledger.database
    deployment = managed(deploy_unit_name="job-unit")
    begin(
        database,
        path="retarget",
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        deploy_unit_name="job-unit",
        target_revision="target",
    )
    with attempts.bound(database, "attempt"):
        ledger.create_job(
            "job",
            "build",
            "owner",
            ["worker"],
            cwd=None,
            env_keys=[],
            unit_name="job-unit",
            log_path="/missing",
            deployment_instance=deployment.instance,
            detach=False,
            attempt_role="worker",
        )
    error = (
        None if code == 0 else (CANCELLED_BY_REQUEST if state == "cancelled" else "worker stopped")
    )
    ledger.finish_job("job", state, exit_code=code, error=error)
    ledger.set_deployment_state(deployment.instance, "paused")
    settle(ledger, "attempt")
    attempts.flush(database)
    record = attempts.get(database, "attempt")
    assert record["outcome"] == ("interrupted" if state == "cancelled" else state)
    assert record["exit_code"] == code
    assert record["result_state"] == state
    if state != "succeeded":
        assert record["reason"] == error and record["next_command"] == "cobox job show job"
    if state == "failed":
        assert record["reason_code"] == "command_exit"


@pytest.mark.parametrize(
    "detail,with_command",
    [
        ("building step 4", False),
        ("building step 4", True),
        ("adapter exited; stderr='private detail; next: wrong command'", True),
    ],
)
def test_deploy_failure_uses_verdict_before_stop_updates_notes(
    ledger, managed, detail, with_command
):
    deployment = managed(deploy_unit_name="worker")
    begin(
        ledger.database,
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        deploy_unit_name="worker",
        responded_at=attempts.now(),
    )
    ledger.set_deployment_state(deployment.instance, "starting", notes="building step 4")
    verdict = f"readiness no-progress deadline expired: {detail}"
    command = f"cobox show {deployment.instance}"
    if with_command:
        command = f"cobox destroy {deployment.instance}, then deploy again"
        verdict += f"; next: {command}"
    ledger.record_readiness_failure(deployment.instance, verdict, degrade=True)
    assert ledger.get_deployment(deployment.instance).notes == "building step 4"
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == "failed" and record["reason"] == attempts.summary(verdict)
    assert record["next_command"] == command


@pytest.mark.parametrize(
    "stop_error",
    [
        "",
        "; job stop refused or failed: systemctl failed",
        "; job stop refused or failed: stamp mismatch; next: inspect systemd",
    ],
)
@pytest.mark.parametrize("with_command", [False, True])
def test_deploy_worker_keeps_verdict_reason_and_command(
    ledger, managed, config, stop_error, with_command
):
    import json
    from types import SimpleNamespace

    from cobox.hangar.deploy import run

    deployment = managed(deploy_unit_name="worker")
    lease = ledger.create_lease(deployment.instance, "owner", "1h")
    begin(ledger.database, instance=deployment.instance, deployment_uid=deployment.uid)
    ledger.set_deployment_state(deployment.instance, "starting", notes="still building")
    verdict = "readiness ceiling expired; stderr='private detail'"
    command = f"cobox show {deployment.instance}"
    if with_command:
        command = f"cobox destroy {deployment.instance}, then deploy again"
        verdict += f"; next: {command}"
    verdict += stop_error
    ledger.record_readiness_failure(deployment.instance, verdict, degrade=True)
    provisioner = SimpleNamespace(
        config=config,
        deploy=lambda **_: {"deployment": ledger.get_deployment(deployment.instance).as_dict()},
    )
    assert (
        run(
            json.dumps(
                dict(
                    instance=deployment.instance,
                    rev=deployment.revision,
                    fork=False,
                    unit_name="worker",
                    lease_id=lease.id,
                    attempt_id="attempt",
                )
            ),
            provisioner,
            ledger,
        )
        == 1
    )
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == "failed" and record["reason"] == attempts.summary(verdict)
    assert record["next_command"] == command


@pytest.mark.parametrize("typed", [False, True])
@pytest.mark.parametrize("removed", [False, True])
def test_deploy_worker_records_exception_command_only_when_typed(
    ledger, config, monkeypatch, typed, removed
):
    import json
    from types import SimpleNamespace

    from cobox.core import ports
    from cobox.hangar.deploy import run

    deployment = ledger.create_cobox_deployment(
        "sample", "", "owner", revision="rev", unit_name="start", deploy_unit_name="worker"
    )
    lease = ledger.create_lease(deployment.instance, "owner", "1h")
    begin(ledger.database, instance=deployment.instance, deployment_uid=deployment.uid)
    if removed:
        ledger.fail_unstarted_deployment(deployment.instance, "worker")
        assert not ledger.list_deployments()
    monkeypatch.setattr(ports, "listening_ports", lambda: {15000})

    def deploy(**_):
        if typed:
            ports.require_available(deployment.instance, {"web": 15000}, [])
        raise ValueError("adapter failed; next: ss -lntup")

    provisioner = SimpleNamespace(config=config, deploy=deploy)
    payload = dict(
        instance=deployment.instance,
        rev=deployment.revision,
        fork=False,
        unit_name="worker",
        lease_id=lease.id,
        attempt_id="attempt",
    )
    assert run(json.dumps(payload), provisioner, ledger) == 1
    record = attempts.get(ledger.database, "attempt")
    command = "ss -lntup" if typed else "cobox events" if removed else "cobox show sample"
    assert record["outcome"] == "failed" and record["next_command"] == command
    assert record["next_command_fallback"] == (not typed)


@pytest.mark.parametrize("recorded_holder", [False, True])
def test_fresh_deploy_worker_keeps_port_command_after_cleanup(
    ledger, config, app_repo, app_revision, monkeypatch, recorded_holder
):
    import json
    import subprocess

    from cobox.core import ports
    from cobox.hangar.deploy import run
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner

    subprocess.run(
        ["git", "-C", str(app_repo), "remote", "add", "origin", str(app_repo)], check=True
    )
    secrets = app_repo.parent / "secrets.env"
    secrets.write_text("FAKE_SECRET=test\n")
    provisioner = Provisioner(config, ledger, Discovery(config), secrets_source=secrets)
    instance = config.qualify_instance("sample")
    deployment = ledger.create_cobox_deployment(
        instance, "", "owner", revision=app_revision, unit_name="start", deploy_unit_name="worker"
    )
    lease = ledger.create_lease(instance, "owner", "1h")
    begin(ledger.database, instance=instance, deployment_uid=deployment.uid)
    if recorded_holder:
        ledger.register_deployment(
            "holder", str(app_repo.parent / "holder"), "owner", supervisor_port=12345
        )
    monkeypatch.setattr(ports, "listening_ports", lambda: {12345})
    payload = dict(
        instance=instance,
        rev=app_revision,
        owner="owner",
        ttl="1h",
        checkout=str(app_repo),
        fork=False,
        unit_name="worker",
        lease_id=lease.id,
        attempt_id="attempt",
    )

    assert run(json.dumps(payload), provisioner, ledger) == 1

    assert all(row["instance"] != instance for row in ledger.list_deployments())
    record = attempts.get(ledger.database, "attempt")
    command = "cobox show holder --json" if recorded_holder else "ss -lntup"
    assert record["next_command"] == command, record["reason"]
    assert record["next_command_fallback"] == 0


@pytest.mark.parametrize("state", ["pending", "running", "failed"])
def test_deploy_resume_operation_precedes_unresolved_deployment(ledger, managed, state):
    deployment = managed()
    ledger.set_deployment_state(deployment.instance, "stopping", notes="resume requested")
    verdict = f"readiness ceiling expired; next: cobox resume {deployment.instance}"
    ledger.record_readiness_failure(deployment.instance, verdict)
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO lifecycle_operation "
            "(id,action,instance,scope,state,payload,unit_name,log_path,"
            "created_at,finished_at,error) "
            "VALUES ('resume','resume',?,?,?,'{}','resume-unit','/missing',?,?,?)",
            (
                deployment.instance,
                f"deployment:{deployment.instance}",
                state,
                attempts.now(),
                attempts.now() if state == "failed" else None,
                verdict if state == "failed" else None,
            ),
        )
    begin(
        ledger.database,
        path="resume",
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        operation_id="resume",
        responded_at=attempts.now(),
    )
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    if state == "failed":
        assert record["outcome"] == "failed" and record["finished_at"]
        assert record["reason"] == verdict
        assert record["next_command"] == f"cobox resume {deployment.instance}"
    else:
        assert record["finished_at"] is None


@pytest.mark.parametrize("kind", ["build_fixture", "resume_fixture"])
@pytest.mark.parametrize(
    "reason,outcome",
    [(CANCELLED_BY_REQUEST, "cancelled"), ("readiness ceiling expired", "failed")],
)
def test_fixture_stop_outcome_uses_cancellation_reason(ledger, config, kind, reason, outcome):
    from app_support import submit_running

    begin(ledger.database, kind=kind)
    with attempts.bound(ledger.database, "attempt"):
        job = submit_running(
            ledger,
            config,
            job_class="ingest",
            owner="owner",
            argv=["fixture"],
            attempt_role="worker",
        )
    ledger.record_job_stop(job.id, reason)
    ledger.finish_job(job.id, "cancelled", exit_code=1, error=reason)
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == outcome and record["reason"] == reason
    assert record["finished_at"] and record["next_command"] == f"cobox job show {job.id}"


def test_gone_deployment_with_unknown_adapter_closes(ledger, managed):
    deployment = managed(deploy_unit_name="unit")
    begin(
        ledger.database,
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        deploy_unit_name="unit",
        responded_at=attempts.now(),
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='gone', adapter_unknown=1")
    recover(ledger)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["outcome"] == "failed"


@pytest.mark.parametrize(
    "checkout,expected", [(None, "succeeded"), ("target", "succeeded"), ("wrong", "failed")]
)
def test_missing_adapter_revision_is_unverified_or_uses_checkout(
    ledger, managed, checkout, expected
):
    deployment = managed(deploy_unit_name="unit")
    begin(
        ledger.database,
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        deploy_unit_name="unit",
        target_revision="target",
        responded_at=attempts.now(),
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET revision=NULL, checkout_revision=?, state='ready'", (checkout,)
        )
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["outcome"] == expected


@pytest.mark.serial
def test_recovery_drains_backlog_without_misclosing_queued_finishes(ledger):
    database = ledger.database
    for index in range(300):
        begin(database, str(index), kind="lease")
    with database.transaction() as locked:
        locked.execute("BEGIN IMMEDIATE")
        for index in range(300):
            attempts.finish(database, str(index), outcome="succeeded")
        recover(ledger)
    assert attempts.flush(database, timeout=5)
    with database.transaction() as connection:
        assert (
            connection.execute("SELECT COUNT(*) FROM attempt WHERE outcome='succeeded'").fetchone()[
                0
            ]
            == 300
        )
    # A restart backlog needs a bounded number of passes rather than one row
    # per discovery interval, even when its original recorder is dead.
    for index in range(300, 600):
        begin(database, str(index), kind="lease")
    passes = 0
    while True:
        with database.transaction() as connection:
            if not connection.execute(
                "SELECT 1 FROM attempt WHERE finished_at IS NULL LIMIT 1"
            ).fetchone():
                break
        assert passes < 4, "recovery did not drain the backlog within four passes"
        recover(ledger)
        passes += 1
        assert attempts.flush(database, timeout=5)
    with database.transaction() as connection:
        assert (
            connection.execute("SELECT COUNT(*) FROM attempt WHERE finished_at IS NULL").fetchone()[
                0
            ]
            == 0
        )


def test_recovery_reserves_queue_capacity_and_deduplicates_settlements(ledger, monkeypatch):
    import threading

    database = ledger.database
    for index in range(300):
        begin(database, str(index), kind="lease")
    current = attempts.writer(database)
    release = threading.Event()
    entered = threading.Event()

    def blocked_settle(*_args, **_kwargs):
        entered.set()
        assert release.wait(5)

    monkeypatch.setattr("cobox.attempts.settle", blocked_settle)
    try:
        recover(ledger)
        assert entered.wait(1)
        with current.condition:
            queued = len(current.pending)
            assert queued <= attempts.QUEUE_LIMIT // 8
            assert queued == len(current.recovering)
        for _ in range(12):
            recover(ledger)
        with current.condition:
            assert len(current.pending) == queued
        assert not current.submit(blocked_settle, recovery_id=next(iter(current.recovering)))
        assert attempts.begin(
            database,
            dict(
                id="real",
                kind="lease",
                owner="owner",
                target="target",
                received_at=attempts.now(),
                recorder_pid=1,
                recorder_start="0",
                recorder_boot="old",
            ),
        )
        attempts.finish(database, "real", outcome="succeeded")
        assert current.dropped == 0
    finally:
        release.set()
    assert current.flush(5)
    assert not current.recovering
    assert attempts.get(database, "real")["outcome"] == "succeeded"


def test_recovery_does_not_requeue_an_active_settle_below_low_mark(ledger, monkeypatch):
    import threading

    begin(ledger.database)
    release = threading.Event()
    calls = []

    def blocked_settle(*_args, **_kwargs):
        calls.append(True)
        assert release.wait(5)

    monkeypatch.setattr("cobox.attempts.settle", blocked_settle)
    try:
        for _ in range(20):
            recover(ledger)
        current = attempts.writer(ledger.database)
        with current.condition:
            assert len(current.pending) == len(current.recovering) == 1
    finally:
        release.set()
    assert current.flush(5)
    assert len(calls) == 1


def test_removed_killed_worker_claim_closes_while_recorder_lives(ledger, config):
    import os
    import subprocess

    from cobox.core import daemon_leases
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner

    worker = subprocess.Popen(["sleep", "60"])
    try:
        deployment = ledger.create_cobox_deployment(
            "sample",
            "",
            "owner",
            revision="revision",
            unit_name="cobox-stack-sample",
            deploy_unit_name="killed-worker",
            app="fakeapp",
            app_contract=1,
        )
        begin(
            ledger.database,
            instance=deployment.instance,
            deployment_uid=deployment.uid,
            deploy_unit_name="killed-worker",
            responded_at=attempts.now(),
            recorder_pid=os.getpid(),
            recorder_start=daemon_leases.process_start(os.getpid()),
            recorder_boot=daemon_leases.boot_id(),
        )
        worker.kill()
        worker.wait(timeout=2)
        provisioner = Provisioner(config, ledger, Discovery(config))
        provisioner.cleanup_unstarted("sample", "killed-worker")
        recover(ledger)
        attempts.flush(ledger.database)
        record = attempts.get(ledger.database, "attempt")
        assert attempts.recorder_alive(record)
        assert record["outcome"] == "interrupted" and record["finished_at"]
        assert record["reason"] == "deployment claim was removed"
        assert record["next_command"] == "cobox events"
    finally:
        if worker.poll() is None:
            worker.kill()
            worker.wait(timeout=2)


def test_get_returns_saved_record_after_bounded_flush(ledger, monkeypatch):
    import threading

    begin(ledger.database)
    attempts.finish(ledger.database, "attempt", outcome="succeeded")
    attempts.flush(ledger.database)
    saved = attempts.get(ledger.database, "attempt")
    release = threading.Event()
    attempts.submit(ledger.database, release.wait, 5)
    waits = []
    flush = attempts.flush

    def blocked_flush(database, timeout=None):
        waits.append(timeout)
        return False

    try:
        with monkeypatch.context() as patch:
            patch.setattr(attempts, "flush", blocked_flush)
            assert attempts.get(ledger.database, "attempt") == saved
        assert waits == [1]
        assert not flush(ledger.database, timeout=0)
    finally:
        release.set()
    assert attempts.flush(ledger.database, timeout=2)


@pytest.mark.parametrize("kind", ["build_fixture", "resume_fixture"])
def test_fixture_worker_preserves_readiness_next_command(ledger, config, kind):
    from app_support import submit_running

    begin(ledger.database, kind=kind)
    with attempts.bound(ledger.database, "attempt"):
        job = submit_running(
            ledger,
            config,
            job_class="ingest",
            owner="owner",
            argv=["fixture"],
            attempt_role="worker",
        )
    reason = "readiness ceiling expired; next: cobox fixture resume corpus"
    ledger.finish_job(job.id, "failed", exit_code=1, error=reason)
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["reason"] == reason and record["outcome"] == "failed"
    assert record["next_command"] == "cobox fixture resume corpus"
    assert record["next_command_fallback"] == 0


@pytest.mark.parametrize("worker", [False, True])
def test_stop_failure_detail_is_not_part_of_next_command(ledger, managed, config, worker):
    from cobox.attempts import failure

    row = managed(deploy_unit_name=None if worker else "worker")
    reason = (
        "readiness ceiling expired; next: cobox destroy sample, then deploy again; "
        "job stop refused or failed: systemctl failed; next: inspect systemd"
    )
    ledger.set_deployment_state(row.instance, "starting")
    ledger.record_readiness_failure(row.instance, reason, degrade=True)
    begin(
        ledger.database,
        instance=row.instance,
        deployment_uid=row.uid,
        deploy_unit_name=None if worker else "worker",
        responded_at=attempts.now(),
    )
    assert failure(reason, {"kind": "deploy", "instance": row.instance})["next_command"] == (
        "cobox destroy sample, then deploy again"
    )
    if worker:
        from app_support import submit_running

        with attempts.bound(ledger.database, "attempt"):
            job = submit_running(
                ledger,
                config,
                job_class="build",
                owner="owner",
                argv=["deploy"],
                attempt_role="worker",
            )
        ledger.finish_job(job.id, "failed", exit_code=1, error=reason)
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["next_command"] == "cobox destroy sample, then deploy again"
    assert record["next_command_fallback"] == 0
    assert "job stop refused or failed" in record["reason"]


@pytest.mark.parametrize(
    "detail,expected",
    [
        ({}, (True, True)),
        ("checkout is dirty", (False, True)),
        ("checkout is dirty; next: cobox check", (False, False)),
        (
            {
                "blockers": [
                    {"code": "new_cobox_cause", "reason": "specific failure", "next": "cobox check"}
                ]
            },
            (False, False),
        ),
    ],
)
def test_guidance_provenance_survives_finalization(ledger, detail, expected):
    from cobox.attempts import failure

    begin(ledger.database)
    values = failure(detail, dict(kind="deploy", instance=None))
    attempts.finish(ledger.database, "attempt", outcome="refused", **values)
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert (bool(record["reason_fallback"]), bool(record["next_command_fallback"])) == expected
    assert record["reason"] and record["next_command"]


def test_guidance_migration_preserves_unknown_history_and_v1_writes(tmp_path):
    path = tmp_path / "ledger.db"
    db.migrate(path)
    previous = db.Database(path)
    begin(
        previous,
        outcome="refused",
        finished_at="2026-01-01T00:00:01Z",
        reason="old reason",
        next_command="cobox events",
    )
    db.migrate(path)
    current = db.Database(path)
    old = attempts.get(current, "attempt")
    assert old["reason_fallback"] is None and old["next_command_fallback"] is None
    assert old["reason"] == "old reason"
    begin(
        current,
        "old-writer",
        outcome="refused",
        finished_at="2026-01-01T00:00:02Z",
        reason="old write",
    )
    record = attempts.get(current, "old-writer")
    assert record["reason_fallback"] is None and record["next_command_fallback"] is None
    with current.transaction() as connection:
        assert (
            connection.execute(
                "SELECT minimum_reader_version FROM schema_compatibility"
            ).fetchone()[0]
            == 1
        )
        assert connection.execute("SELECT COUNT(*) FROM guardrail_incident").fetchone()[0] == 0
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


@pytest.mark.parametrize("stamp", ["now", "NOW", "subsec", "subsecond", "unknown"])
def test_guidance_indexes_preserve_older_timestamp_writes(ledger, stamp):
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO job(id,class,owner,argv,env_keys,state,created_at) "
            "VALUES ('legacy-write','other','owner','[]','[]','queued',?)",
            (stamp,),
        )
        connection.execute("UPDATE job SET started_at=?,finished_at=?", (stamp, stamp))
    begin(ledger.database, "legacy-attempt", received_at=stamp, finished_at=stamp)
    with ledger.database.transaction() as connection:
        assert (
            connection.execute("SELECT created_at FROM job WHERE id='legacy-write'").fetchone()[0]
            == stamp
        )
        assert (
            connection.execute(
                "SELECT received_at FROM attempt WHERE id='legacy-attempt'"
            ).fetchone()[0]
            == stamp
        )
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_worker_state_fallback_is_distinct_from_a_recorded_error(ledger):
    database = ledger.database
    begin(database, kind="submit_job")
    with database.transaction() as connection:
        connection.execute(
            "INSERT INTO job(id,class,owner,argv,env_keys,state,created_at,finished_at) "
            "VALUES ('state-only','other','owner','[]','[]','failed',"
            "'2026-01-01T00:00:00Z','2026-01-01T00:00:01Z')"
        )
        connection.execute("INSERT INTO attempt_job VALUES ('attempt','state-only','worker')")
    settle(ledger, "attempt")
    attempts.flush(database)
    record = attempts.get(database, "attempt")
    assert record["reason"] == "failed"
    assert record["reason_fallback"] == record["next_command_fallback"] == 1


@pytest.mark.parametrize("unit_state", [True, False])
def test_recovery_leaves_live_deploy_workers_to_finish_their_adapter_clock(
    ledger, managed, monkeypatch, unit_state
):
    database = ledger.database
    deployment = managed(deploy_unit_name="deploy-worker")
    begin(
        database,
        instance=deployment.instance,
        deployment_uid=deployment.uid,
        deploy_unit_name="deploy-worker",
        responded_at="2026-01-01T00:00:00Z",
    )
    clock = iter(["2026-01-01T00:00:01Z", "2026-01-01T00:00:05Z"])
    monkeypatch.setattr(attempts, "now", lambda: next(clock))
    monkeypatch.setattr("cobox.hangar.lifecycle._unit_alive", lambda _: unit_state)
    with attempts.bound(database, "attempt"), attempts.application_call():
        assert attempts.flush(database, 2)
        # A separate process can observe ready before this poll has returned.
        monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:03Z")
        settle(ledger, "attempt", recovering=True)
        assert attempts.flush(database, 2)
        record = attempts.get(database, "attempt")
        if unit_state:
            assert record["finished_at"] is None
        else:
            assert record["outcome"] == "succeeded"
            assert not record["timing_complete"]
        monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:05Z")
    if unit_state:
        # The worker closes the clock, then records its own final report.
        attempts.finish(database, "attempt", outcome="succeeded", at="2026-01-01T00:00:06Z")
        assert attempts.flush(database, 2)
        record = attempts.get(database, "attempt")
        assert record["timing_complete"]
        assert record["application_seconds"] == 4
        assert record["cobox_seconds"] == 2


def test_subsecond_job_records_nonzero_timings_and_receipt(ledger, monkeypatch):
    database = ledger.database
    base = datetime(2026, 12, 23, 13, 17, 13, 100_000, tzinfo=UTC)
    clock = {"now": base}
    monkeypatch.setattr(models, "utc_now", lambda: clock["now"])

    received_at = attempts.now()
    attempt_id = begin(database, "subsecond", kind="submit_job", received_at=received_at)

    clock["now"] = base + timedelta(milliseconds=50)
    with attempts.bound(database, attempt_id):
        job = ledger.create_job(
            "fast-job",
            "eval",
            "owner",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name="cobox-job-fast",
            log_path="/tmp/fast.log",
            deployment_instance=None,
            detach=False,
        )
    clock["now"] = base + timedelta(milliseconds=100)
    ledger.mark_job_launching(job.id)
    clock["now"] = base + timedelta(milliseconds=150)
    ledger.mark_job_running(job.id)
    clock["now"] = base + timedelta(milliseconds=650)
    finished = ledger.finish_job(job.id, "succeeded", exit_code=0)

    assert finished.created_at == "2026-12-23T13:17:13.150000Z"
    assert finished.admitted_at == "2026-12-23T13:17:13.200000Z"
    assert finished.started_at == "2026-12-23T13:17:13.250000Z"
    assert finished.finished_at == "2026-12-23T13:17:13.750000Z"

    settle(ledger, attempt_id)
    attempts.flush(database)
    record = attempts.get(database, attempt_id)

    assert record["outcome"] == "succeeded"
    assert record["finished_at"] == "2026-12-23T13:17:13.750000Z"
    assert record["elapsed_seconds"] == pytest.approx(0.65)
    assert record["queue_seconds"] == pytest.approx(0.10)
    assert record["run_seconds"] == pytest.approx(0.50)
    assert record["application_seconds"] == pytest.approx(0.50)
    assert record["cobox_seconds"] == pytest.approx(0.15)
    assert attempts.receipt(record) == "Time: cobox 0.150s; application 0.500s; elapsed 0.650s"


def test_legacy_whole_second_rows_compute_timings_cleanly(ledger):
    database = ledger.database
    attempt_id = begin(
        database,
        "legacy-whole-sec",
        kind="submit_job",
        received_at="2026-01-01T00:00:00Z",
    )
    with database.transaction() as connection:
        connection.execute(
            "INSERT INTO job(id,class,owner,argv,env_keys,state,created_at,"
            "admitted_at,started_at,finished_at,exit_code) "
            "VALUES ('legacy-job','eval','owner','[]','[]','succeeded',"
            "'2026-01-01T00:00:01Z','2026-01-01T00:00:02Z',"
            "'2026-01-01T00:00:03Z','2026-01-01T00:00:08Z',0)"
        )
        connection.execute(
            "INSERT INTO attempt_job VALUES ('legacy-whole-sec','legacy-job','application')"
        )
    settle(ledger, attempt_id)
    attempts.flush(database)
    record = attempts.get(database, attempt_id)

    assert record["outcome"] == "succeeded"
    assert record["elapsed_seconds"] == pytest.approx(8.0)
    assert record["queue_seconds"] == pytest.approx(2.0)
    assert record["run_seconds"] == pytest.approx(5.0)
    assert record["cobox_seconds"] == pytest.approx(3.0)
    assert attempts.receipt(record) == "Time: cobox 3.000s; application 5.000s; elapsed 8.000s"
