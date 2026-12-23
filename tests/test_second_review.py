"""Second-round regressions for log cursors, capture fencing and disk bounds."""

import ctypes
import errno
import fcntl
import threading
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from command_support import assert_commands_parse
from test_attempt_details import begin, wait_capture

from cobox import cli
from cobox.attempts import diagnose_sources, recover
from cobox.core import attempts, details, logs
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower.jobs import JobError, JobManager, submit_job


def test_stream_past_cap_emits_each_retained_byte_once(tmp_path, monkeypatch, capsys):
    path = tmp_path / "job.log"
    cap = 16384
    chunks = [f"{n:06d} ".encode() + b"x" * 900 + b"\n" for n in range(60)]
    expected = []
    offsets = []
    poll = 0

    def handle(request):
        nonlocal poll
        if not request.url.path.endswith("/log"):
            return httpx.Response(
                200, json={"state": "failed" if poll == 6 else "running", "exit_code": 7}
            )
        since = int(request.url.params["since"])
        offsets.append(since)
        with path.open("ab") as stream:
            stream.write(b"".join(chunks[poll * 10 : (poll + 1) * 10]))
        logs.trim(path, cap)
        text, offset, trimmed = logs.read_since(path, limit=cap, since=since)
        # Independently track which numbered lines survived the moving cut.
        raw = b"".join(chunks[: (poll + 1) * 10])
        head = (cap - len(logs.MARKER)) // 2
        tail = cap - len(logs.MARKER) - head
        if len(raw) <= cap:
            expected.append(raw[since:])
        else:
            expected.append(raw[since:head] if since < head else b"")
            expected.append(raw[max(since, len(raw) - tail) :])
        poll += 1
        return httpx.Response(
            200,
            text=text,
            headers={"Cobox-Log-Offset": str(offset), "Cobox-Log-Trimmed": str(trimmed).lower()},
        )

    monkeypatch.setattr(cli.time, "sleep", lambda _: None)
    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handle)) as client:
        assert cli._stream_job(client, "job") == 7
    output = capsys.readouterr().out.encode()
    assert output.count(logs.MARKER) == 1
    assert output.replace(logs.MARKER, b"") == b"".join(expected)
    assert offsets == sorted(set(offsets))
    assert len(output) <= sum(map(len, chunks)) + len(logs.MARKER)


@pytest.mark.parametrize("failure", ["503", "connection", "bad-cursor"])
def test_stream_retries_without_advancing_on_failed_read(monkeypatch, capsys, failure):
    seen = []

    def handle(request):
        if not request.url.path.endswith("/log"):
            return httpx.Response(
                200, json={"state": "succeeded" if len(seen) >= 2 else "running", "exit_code": 0}
            )
        seen.append(int(request.url.params["since"]))
        if len(seen) == 2:
            if failure == "connection":
                raise httpx.ReadError("lost", request=request)
            if failure == "bad-cursor":
                return httpx.Response(
                    200, text="must not print", headers={"Cobox-Log-Offset": "bad"}
                )
            return httpx.Response(503)
        return httpx.Response(
            200,
            text="head" if len(seen) == 1 else "tail",
            headers={"Cobox-Log-Offset": str(4 if len(seen) == 1 else 8)},
        )

    monkeypatch.setattr(
        cli, "request", lambda client, method, path, **kw: client.request(method, path, **kw)
    )
    monkeypatch.setattr(cli.time, "sleep", lambda _: None)
    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handle)) as client:
        assert cli._stream_job(client, "job") == 0
    assert seen == [0, 4, 4]
    assert capsys.readouterr().out == "headtail"


@pytest.mark.parametrize("reject", [False, True])
def test_stream_old_daemon_never_replays_moving_snapshot(monkeypatch, capsys, reject):
    snapshots = iter(["head\ntail1\n", "head\ntail2\n", "head\ntail3\n"])
    reads = 0

    def handle(request):
        nonlocal reads
        if request.url.path.endswith("/log"):
            if reject and "since" in request.url.params:
                return httpx.Response(422)
            reads += 1
            return httpx.Response(200, text=next(snapshots))
        return httpx.Response(
            200, json={"state": "succeeded" if reads == 2 else "running", "exit_code": 0}
        )

    monkeypatch.setattr(cli.time, "sleep", lambda _: None)
    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handle)) as client:
        assert cli._stream_job(client, "job") == 0
    output = capsys.readouterr().out
    assert output.count("head\n") == 1 and "tail2" not in output and "tail3" not in output
    assert output.count("cobox job logs job") == 1
    assert_commands_parse(output)


@pytest.mark.parametrize("action", ["destroy", "pause", "resume"])
@pytest.mark.parametrize("changed", [False, True])
def test_failed_lifecycle_captures_only_its_source_incarnation(
    ledger, managed, monkeypatch, action, changed
):
    deployment = managed()
    database = ledger.database
    begin(database, kind=action)
    with attempts.bound(database, "test"):
        with database.transaction() as connection:
            attempts.bind_work(connection, operation_id="operation", instance=deployment.instance)
        details.source(deployment.checkout_path, ["diagnose"], instance=deployment.instance)
    attempts.flush(database, 2)
    if changed:
        with database.transaction() as connection:
            connection.execute("UPDATE deployment SET uid=?", ("successor",))
    calls = Mock(return_value=("captured", b"opaque", False, 0))
    monkeypatch.setattr(details, "answer", calls)
    details.enable(database)
    attempts.finish(database, "test", outcome="failed")
    attempts.flush(database, 2)
    diagnose_sources(ledger)
    details.maintain(database, ledger.config)
    value = wait_capture(database)
    assert attempts.get(database, "test")["deployment_uid"] is None
    assert value["status"] == ("skipped" if changed else "captured")
    assert calls.call_count == (0 if changed else 1)


def test_skipped_captures_do_not_starve_later_failure(ledger, config, monkeypatch):
    database = ledger.database
    begin(database, "skip-000")
    with attempts.bound(database, "skip-000"):
        details.source(config.repository, ["diagnose"])
    attempts.finish(database, "skip-000", outcome="interrupted", reason_code="stopped_externally")
    attempts.flush(database, 5)
    with database.transaction() as connection:
        template_attempt = dict(
            connection.execute("SELECT * FROM attempt WHERE id='skip-000'").fetchone()
        )
        template_detail = dict(
            connection.execute(
                "SELECT * FROM attempt_detail WHERE attempt_id='skip-000'"
            ).fetchone()
        )
        attempt_cols = tuple(template_attempt)
        detail_cols = tuple(template_detail)
        connection.executemany(
            f"INSERT INTO attempt ({','.join(attempt_cols)}) "
            f"VALUES ({','.join('?' for _ in attempt_cols)})",
            [tuple((template_attempt | {"id": f"skip-{n:03d}"}).values()) for n in range(1, 130)],
        )
        connection.executemany(
            f"INSERT INTO attempt_detail ({','.join(detail_cols)}) "
            f"VALUES ({','.join('?' for _ in detail_cols)})",
            [
                tuple((template_detail | {"attempt_id": f"skip-{n:03d}"}).values())
                for n in range(1, 130)
            ],
        )
    begin(database, "valid")
    with attempts.bound(database, "valid"):
        details.source(config.repository, ["diagnose"])
    attempts.finish(database, "valid", outcome="failed")
    attempts.flush(database, 5)
    details.enable(database)
    capture = Mock(return_value=("captured", b"later", False, 0))
    monkeypatch.setattr(details, "answer", capture)
    for _ in range(3):
        details.maintain(database, config)
        attempts.flush(database, 2)
    assert wait_capture(database, "valid")["answer"] == "later"
    assert capture.call_count == 1
    with database.transaction() as connection:
        statuses = dict(
            connection.execute(
                "SELECT attempt_id, diagnose_status FROM attempt_detail "
                "WHERE attempt_id LIKE 'skip-%'"
            ).fetchall()
        )
    assert statuses == {f"skip-{n:03d}": "skipped" for n in range(130)}
    assert details.get(database, "skip-000")["status"] == "skipped"
    assert details.get(database, "skip-129")["status"] == "skipped"


def make_running_log(ledger, config, id):
    job = submit_job(ledger, config, job_class="other", owner="test", argv=["true"])
    ledger.mark_job_running(job.id)
    path = config.state_dir / "jobs" / f"{job.id}.log"
    path.write_bytes(b"head\n" + b"x" * 100000 + b"\ntail")
    return job, path


def test_running_log_pass_trims_and_skips_finished_logs(ledger, config):
    config = replace(config, recording=replace(config.recording, log_max_bytes=16384))
    running, path = make_running_log(ledger, config, "running")
    finished, final = make_running_log(ledger, config, "finished")
    ledger.finish_job(finished.id, "succeeded", exit_code=0)
    details.trim_running_logs(ledger.database, config)
    assert path.stat().st_blocks * 512 <= 16384 + 2 * path.stat().st_blksize
    assert final.stat().st_blocks * 512 > 100000
    details.prune(ledger.database, config)
    assert final.stat().st_blocks * 512 <= 16384 + 2 * final.stat().st_blksize


def test_running_log_pass_bounds_work_and_advances(ledger, config, monkeypatch):
    paths = [make_running_log(ledger, config, str(n))[1] for n in range(5)]
    monkeypatch.setattr(details, "RUNNING_LOG_BATCH", 2)
    trim = Mock()
    monkeypatch.setattr(logs, "trim", trim)
    for expected in (2, 4, 5):
        details.trim_running_logs(ledger.database, config)
        assert trim.call_count == expected
    assert {call.args[0] for call in trim.call_args_list} == set(paths)
    assert all(call.kwargs == {"blocking": False} for call in trim.call_args_list)


def test_running_log_worker_never_blocks_recovery(ledger, config, monkeypatch):
    entered, release = threading.Event(), threading.Event()

    def slow(*_):
        entered.set()
        assert release.wait(5)

    monkeypatch.setattr(details, "trim_running_logs", slow)
    details.enable(ledger.database)
    try:
        recover(ledger)
        assert entered.wait(2)
        # A second tick must neither wait on nor start a second trim worker.
        recover(ledger)
        assert attempts.flush(ledger.database, 2)
    finally:
        release.set()


def test_trim_unchanged_does_not_touch_mtime(tmp_path):
    path = tmp_path / "log"
    path.write_bytes(b"x" * 100000)
    logs.trim(path, 16384)
    before = path.stat()
    logs.trim(path, 16384)
    after = path.stat()
    assert after.st_mtime_ns == before.st_mtime_ns
    with path.open("ab") as writer:
        writer.write(b"y" * 20000)
    logs.trim(path, 16384)
    assert path.stat().st_blocks * 512 <= 16384 + 2 * before.st_blksize


def test_trim_unsupported_warns_once_per_file(tmp_path, monkeypatch, caplog):
    path = tmp_path / "log"
    path.write_bytes(b"x" * 100000)
    punch = Mock(return_value=-1)
    monkeypatch.setattr(
        logs.ctypes, "CDLL", lambda *a, **k: type("Lib", (), {"fallocate": punch})()
    )
    monkeypatch.setattr(ctypes, "get_errno", lambda: errno.EOPNOTSUPP)
    for _ in range(3):
        logs.trim(path, 16384)
    assert punch.call_count == 1
    assert caplog.text.count("hole punching unsupported") == 1
    assert len(logs.read(path, limit=16384, tail=100000).encode()) == 16384
    assert path.read_bytes() == b"x" * 100000


def test_running_trim_does_not_wait_for_log_lock(tmp_path):
    path = tmp_path / "log"
    path.write_bytes(b"x" * 100000)
    with path.open("rb") as reader:
        fcntl.flock(reader, fcntl.LOCK_SH)
        logs.trim(path, 16384, blocking=False)
    assert path.stat().st_blocks * 512 > 16384


@pytest.mark.parametrize("code", [0, 7, 143])
def test_oom_result_overrides_wrapper_exit(ledger, config, monkeypatch, code):
    job = submit_job(ledger, config, job_class="other", owner="test", argv=["true"])
    ledger.mark_job_running(job.id)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    monkeypatch.setattr(manager, "_unit_status", lambda _: {"Result": "oom-kill"})
    ended = manager._record_file_exit(job, code)
    assert ended.state == "failed" and ended.end_reason == "stopped_externally"
    assert manager._exit_from_status({"ExecMainStatus": str(code), "Result": "oom-kill"}) == (
        code,
        9,
    )


def test_exit_file_still_works_when_systemd_read_fails(ledger, config, monkeypatch):
    job = submit_job(ledger, config, job_class="other", owner="test", argv=["true"])
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    monkeypatch.setattr(manager, "_unit_status", Mock(side_effect=JobError("unavailable")))
    ended = manager._record_file_exit(job, 143)
    assert ended.state == "failed" and ended.end_reason is None


def test_running_log_pass_stops_at_time_budget(ledger, config, monkeypatch):
    for n in range(3):
        make_running_log(ledger, config, str(n))
    clock = iter([0, 0, 1])
    monkeypatch.setattr(details, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    trim = Mock()
    monkeypatch.setattr(logs, "trim", trim)
    details.trim_running_logs(ledger.database, config)
    assert trim.call_count == 1


def test_source_uid_survives_queue_delay(ledger, managed, monkeypatch):
    deployment = managed()
    database = ledger.database
    begin(database)
    pending = []
    with monkeypatch.context() as patch:
        patch.setattr(attempts, "submit", lambda *args: pending.append(args))
        with attempts.bound(database, "test"):
            details.source(deployment.checkout_path, ["diagnose"], instance=deployment.instance)
    with database.transaction() as connection:
        connection.execute("UPDATE deployment SET uid='replacement'")
    _, function, *args = pending[0]
    function(*args)
    with database.transaction() as connection:
        assert (
            connection.execute("SELECT deployment_uid FROM attempt_detail").fetchone()[0]
            == deployment.uid
        )


def test_stream_downgrade_does_not_replay_already_printed_bytes(monkeypatch, capsys):
    reads = []

    def handle(request):
        if request.url.path.endswith("/log"):
            reads.append(request)
            return httpx.Response(
                200, text="hello", headers={"Cobox-Log-Offset": "5"} if len(reads) == 1 else {}
            )
        return httpx.Response(
            200, json={"state": "succeeded" if reads else "running", "exit_code": 0}
        )

    monkeypatch.setattr(cli.time, "sleep", lambda _: None)
    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handle)) as client:
        assert cli._stream_job(client, "job") == 0
    assert capsys.readouterr().out.count("hello") == 1


@pytest.mark.parametrize("action", ["destroy", "pause", "resume"])
def test_lifecycle_failure_before_adapter_still_has_diagnose_source(
    ledger, config, managed, monkeypatch, action
):
    from cobox.attempts import settle
    from cobox.hangar import lifecycle

    deployment = managed()
    database = ledger.database
    begin(database, kind=action)
    monkeypatch.setattr(lifecycle, "launch", lambda *_: None)
    with attempts.bound(database, "test"):
        operation = lifecycle.schedule(config, ledger, action, deployment.instance)["operation"]
    # This models an infrastructure failure before any adapter call, as in pause.
    lifecycle.finish(ledger, operation["id"], error="cluster unavailable")
    settle(ledger, "test")
    attempts.flush(database, 2)
    assert attempts.get(database, "test")["outcome"] == "failed"
    assert attempts.get(database, "test")["deployment_uid"] is None
    details.enable(database)
    capture = Mock(return_value=("captured", b"lifecycle diagnosis", False, 0))
    monkeypatch.setattr(details, "answer", capture)
    diagnose_sources(ledger)
    details.maintain(database, config)
    assert wait_capture(database)["answer"] == "lifecycle diagnosis"
    assert capture.call_count == 1


def test_detail_migration_preserves_existing_rows_and_older_writes(tmp_path):
    from cobox.core import db

    path = tmp_path / "migration.db"
    db.migrate(path)
    with db.Database(path).transaction() as connection:
        connection.execute(
            "INSERT INTO resource_sample(ts,subject,message) VALUES ('before','recorded','{}')"
        )
    db.migrate(path)
    with db.Database(path).transaction() as connection:
        before = connection.execute("SELECT ts,subject,message FROM resource_sample").fetchone()
        assert tuple(before) == ("before", "recorded", "{}")
        # Older workers omit the nullable field and can still complete their work.
        connection.execute(
            "INSERT INTO attempt_detail(attempt_id,checkout) VALUES ('older-worker','checkout')"
        )
        connection.execute(
            "UPDATE attempt_detail SET diagnose_status='unavailable' "
            "WHERE attempt_id='older-worker'"
        )
        detail = connection.execute(
            "SELECT checkout,diagnose_status,deployment_uid FROM attempt_detail "
            "WHERE attempt_id='older-worker'"
        ).fetchone()
        assert tuple(detail) == ("checkout", "unavailable", None)
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert not connection.execute("PRAGMA foreign_key_check").fetchall()
