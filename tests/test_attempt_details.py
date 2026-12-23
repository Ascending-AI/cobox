"""Detail writes cannot change work, and detail expires without erasing outcomes."""

import json
import os
import sqlite3
import sys
import time
from dataclasses import replace

import pytest

from cobox.core import attempts, details
from cobox.core.config import Recording


def begin(database, id="test", *, kind="submit_job", at=None, target="target"):
    attempts.begin(
        database,
        dict(
            id=id,
            kind=kind,
            owner="test",
            target=target,
            received_at=at or attempts.now(),
            recorder_pid=os.getpid(),
            recorder_start="test",
            recorder_boot="test",
        ),
    )
    assert attempts.flush(database, 2)
    return id


def wait_capture(database, id="test"):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        attempts.flush(database, 1)
        value = details.get(database, id)
        if value.get("status") not in {None, "running"}:
            return value
        time.sleep(0.01)
    pytest.fail("capture never finished")


def test_steps_name_time_parent_and_exception_without_copying_output(ledger):
    database = ledger.database
    begin(database)
    with (
        attempts.bound(database, "test"),
        attempts.step("deploy"),
        pytest.raises(ValueError, match="secret"),
        attempts.step("ready", scope="adapter"),
    ):
        raise ValueError("secret application log")
    attempts.flush(database)
    record = attempts.get(database, "test")
    outer, inner = record["steps"]
    assert inner["parent_id"] == outer["id"]
    assert inner["scope"] == "adapter" and inner["error_type"] == "ValueError"
    assert inner["outcome"] == "failed" and outer["outcome"] == "succeeded"
    assert all(s["elapsed_seconds"] >= 0 and s["finished_at"] for s in record["steps"])
    assert "secret" not in json.dumps(record)


def test_step_limit_is_per_attempt_and_reports_dropped_rows(ledger, monkeypatch):
    database = ledger.database
    monkeypatch.setattr(details, "STEP_LIMIT", 3)
    for id in ("test", "other"):
        begin(database, id)
        with attempts.bound(database, id):
            for n in range(8):
                with attempts.step(f"step-{n}"):
                    pass
    attempts.flush(database)
    for id in ("test", "other"):
        record = attempts.get(database, id)
        assert [s["name"] for s in record["steps"]] == ["step-0", "step-1", "step-2"]
        assert record["detail"]["dropped_steps"] == 5


def test_broken_step_writer_does_not_fail_work_or_mask_its_exception(ledger, monkeypatch):
    database = ledger.database
    begin(database)

    def broken(*_args):
        raise OSError("disk full")

    monkeypatch.setattr(attempts, "_open_step", broken)
    with attempts.bound(database, "test"):
        with attempts.step("succeeded"):
            value = 42
        with pytest.raises(ValueError, match="work failed"), attempts.step("failed"):
            raise ValueError("work failed")
    assert value == 42 and attempts.flush(database, 2)
    assert not attempts.get(database, "test")["timing_complete"]


@pytest.mark.serial
def test_locked_detail_writer_does_not_delay_a_step(ledger):
    database = ledger.database
    begin(database)
    with sqlite3.connect(database.path) as locked:
        locked.execute("BEGIN IMMEDIATE")
        start = time.monotonic()
        with attempts.bound(database, "test"), attempts.step("work"):
            pass
        assert time.monotonic() - start < 0.1
        locked.rollback()
    assert attempts.flush(database, 2)
    assert len(attempts.get(database, "test")["steps"]) == 1


def test_failure_verdict_precedes_slow_capture_and_capture_runs_once(ledger, tmp_path):
    database = ledger.database
    begin(database)
    details.enable(database)
    calls = tmp_path / "calls"
    release = tmp_path / "release"
    script = (
        f"from pathlib import Path; import time; p=Path({str(calls)!r}); "
        "p.write_text(p.read_text()+'x' if p.exists() else 'x')\n"
        f"while not Path({str(release)!r}).exists(): time.sleep(.01)\n"
        "print('opaque answer')"
    )
    try:
        with attempts.bound(database, "test"):
            details.source(tmp_path, [sys.executable, "-c", script], settings=Recording())
            attempts.finish(database, "test", outcome="failed")
        attempts.flush(database)
        deadline = time.monotonic() + 5
        while not calls.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert calls.exists(), "capture subprocess never started"
        # The subprocess cannot finish while we check the durable verdict.
        assert attempts.get(database, "test")["outcome"] == "failed"
        assert details.get(database, "test")["status"] == "running"
        for _ in range(5):
            details.schedule(database, "test")
    finally:
        release.touch()
    result = wait_capture(database)
    assert result["status"] == "captured" and result["answer"] == "opaque answer\n"
    assert calls.read_text() == "x"


@pytest.mark.parametrize("exit_code,status", [(0, "captured"), (2, "unavailable"), (7, "failed")])
def test_diagnose_answer_is_opaque_bounded_and_optional(tmp_path, exit_code, status):
    result = details.answer(
        [
            sys.executable,
            "-c",
            f"import sys; sys.stdout.write('not json'*100000); sys.exit({exit_code})",
        ],
        tmp_path,
        timeout=3,
        limit=31,
    )
    assert result == (status, (b"not json" * 100000)[:31], True, exit_code)


@pytest.mark.serial
def test_diagnose_timeout_kills_descendants_holding_stdout(tmp_path):
    pidfile = tmp_path / "child"
    script = (
        "import subprocess,sys; subprocess.Popen([sys.executable,'-c', "
        f"'import time; time.sleep(60)']); open({str(pidfile)!r},'w').write('started')"
    )
    start = time.monotonic()
    status, _, _, code = details.answer(
        [sys.executable, "-c", script], tmp_path, timeout=0.2, limit=31
    )
    assert status == "timed_out" and code is None
    assert time.monotonic() - start < 2
    assert pidfile.exists()


def test_broken_capture_keeps_the_failure_record(ledger, tmp_path, monkeypatch):
    database = ledger.database
    details.enable(database)
    begin(database)

    def broken(*_args, **_kwargs):
        raise OSError("capture broke")

    monkeypatch.setattr(details, "answer", broken)
    with attempts.bound(database, "test"):
        details.source(tmp_path, ["diagnose"])
        attempts.finish(database, "test", outcome="failed", reason="real failure")
    assert wait_capture(database)["status"] == "failed"
    assert attempts.get(database, "test")["reason"] == "real failure"


def test_deferred_diagnose_passes_pin_through_kubectl_wrapper(ledger, tmp_path, monkeypatch):
    wrapper = tmp_path / "bin/kubectl"
    wrapper.parent.mkdir()
    wrapper.write_text(
        '#!/bin/sh\nexport KUBECONFIG=/wrong\nprintf \'{"schema":1,"flag":"%s"}\\n\' "$1"\n'
    )
    wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", f"{wrapper.parent}:{os.environ['PATH']}")
    database = ledger.database
    details.enable(database)
    begin(database)
    pin = str(tmp_path / "kube config")
    with attempts.bound(database, "test"):
        details.source(tmp_path, ["/bin/sh", "-c", "exec kubectl version"], kubeconfig=pin)
        attempts.finish(database, "test", outcome="failed", reason="application failure")
    assert json.loads(wait_capture(database)["answer"])["flag"] == f"--kubeconfig={pin}"


def test_detail_retention_preserves_record_and_blocks_late_writes(ledger, config):
    database = ledger.database
    begin(database, at="2020-01-01T00:00:00Z")
    with attempts.bound(database, "test"), attempts.step("old"):
        pass
    attempts.finish(database, "test", outcome="failed", at="2020-01-01T00:01:00Z")
    attempts.flush(database)
    saved = attempts.get(database, "test")
    details.prune(database, config)
    with attempts.bound(database, "test"), attempts.step("late"):
        pass
    details._save(database, "test", "captured", b"late answer", False, 0, attempts.now())
    attempts.flush(database)
    record = attempts.get(database, "test")
    assert record["steps"] == [] and record["detail"]["expired_at"]
    assert details.get(database, "test")["answer"] is None
    assert {k: v for k, v in record.items() if k not in {"detail", "steps"}} == {
        k: v for k, v in saved.items() if k not in {"detail", "steps"}
    }


def test_request_retention_waits_for_group_closure(ledger, config):
    database = ledger.database
    config = replace(config, recording=replace(config.recording, detail_retention="1s"))
    begin(database, "first", kind="deploy", at="2020-01-01T00:00:00Z")
    begin(database, "second", kind="deploy", at="2020-01-01T00:02:00Z")
    with attempts.bound(database, "first"), attempts.step("old"):
        pass
    attempts.finish(database, "first", outcome="failed", at="2020-01-01T00:01:00Z")
    attempts.flush(database, 2)
    details.prune(database, config)
    assert attempts.get(database, "first")["steps"]
    attempts.finish(database, "second", outcome="succeeded", at="2020-01-01T00:03:00Z")
    attempts.flush(database, 2)
    details.prune(database, config)
    assert not attempts.get(database, "first")["steps"]


@pytest.mark.parametrize("role", ["supervisor", "worker", "prior_worker"])
def test_retention_keeps_retained_build_logs(ledger, config, role):
    database = ledger.database
    ledger.create_cobox_deployment("build", "/checkout", "test", revision="rev", unit_name="unit")
    path = config.state_dir / "jobs" / "logtest.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("retained")
    ledger.create_job(
        "logtest",
        "build",
        "test",
        ["true"],
        cwd=None,
        env_keys=[],
        unit_name="log-unit",
        log_path=str(path),
        deployment_instance="build" if role == "supervisor" else None,
        detach=False,
    )
    ledger.finish_job("logtest", "succeeded", at="2020-01-01T00:00:00Z")
    with database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='retained', unit_name='log-unit', "
            "retained_fixture_id='fixture' WHERE instance='build'"
        )
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at) "
            "VALUES ('fixture','test','fake:identity','failed','now')"
        )
        if role == "worker":
            connection.execute(
                "INSERT INTO fixture_build_deployment "
                "(deployment_instance,fixture_id,job_id) VALUES ('build','fixture','logtest')"
            )
    if role == "prior_worker":
        begin(database, at="2020-01-01T00:00:00Z")
        with attempts.bound(database, "test"), database.transaction() as connection:
            attempts.bind_job(connection, "logtest", application=False)
            connection.execute("UPDATE attempt SET fixture_id='fixture' WHERE id='test'")
        attempts.finish(database, "test", outcome="failed", at="2020-01-01T00:01:00Z")
        attempts.flush(database, 2)
    details.prune(database, config)
    assert path.exists()
    with database.transaction() as connection:
        connection.execute("DELETE FROM deployment WHERE instance='build'")
    details.prune(database, config)
    assert not path.exists()


def test_closed_request_log_remains_while_its_supervisor_is_still_running(ledger, config):
    database = ledger.database
    begin(database, at="2020-01-01T00:00:00Z")
    path = config.state_dir / "jobs" / "serving.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("serving output")
    with attempts.bound(database, "test"):
        ledger.create_job(
            "serving",
            "build",
            "test",
            ["sleep"],
            cwd=None,
            env_keys=[],
            unit_name="serving",
            log_path=str(path),
            deployment_instance=None,
            detach=True,
        )
    ledger.mark_job_running("serving")
    attempts.finish(database, "test", outcome="succeeded", at="2020-01-01T00:01:00Z")
    attempts.flush(database, 2)
    details.prune(database, config)
    assert ledger.get_job("serving").state == "running"
    assert path.exists()


def test_interrupted_capture_is_not_invoked_again_after_recovery(
    ledger, config, tmp_path, monkeypatch
):
    database = ledger.database
    details.enable(database)
    begin(database)
    with attempts.bound(database, "test"):
        details.source(tmp_path, ["diagnose"])
    attempts.flush(database, 2)
    with database.transaction() as connection:
        connection.execute(
            "UPDATE attempt_detail SET diagnose_status='running', recorder_pid=1, "
            "recorder_start='dead', recorder_boot='old-boot'"
        )
    attempts.finish(database, "test", outcome="failed")
    attempts.flush(database, 2)

    def unexpected(*_args, **_kwargs):
        raise AssertionError("diagnose must not be repeated")

    monkeypatch.setattr(details, "answer", unexpected)
    details.maintain(database, config)
    assert attempts.flush(database, 2)
    assert details.get(database, "test")["status"] == "interrupted"
    details.maintain(database, config)
    assert attempts.flush(database, 2)
    assert details.get(database, "test")["status"] == "interrupted"


def test_job_steps_show_queue_and_run_intervals(ledger):
    database = ledger.database
    begin(database)
    with attempts.bound(database, "test"):
        ledger.create_job(
            "job",
            "eval",
            "test",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name="unit",
            log_path="/absent",
            deployment_instance=None,
            detach=True,
        )
    attempts.flush(database)
    queued = attempts.get(database, "test")["steps"]
    assert len(queued) == 1 and queued[0]["name"] == "job.queue"
    assert queued[0]["finished_at"] is None
    ledger.mark_job_running("job")
    ledger.finish_job("job", "failed", exit_code=7)
    attempts.flush(database)
    steps = attempts.get(database, "test")["steps"]
    assert {s["name"] for s in steps} == {"job.queue", "job.eval"}
    assert all(s["finished_at"] and s["elapsed_seconds"] >= 0 for s in steps)


@pytest.mark.parametrize("stamped", [True, False])
def test_failed_job_diagnoses_its_recorded_checkout(ledger, config, managed, app_repo, stamped):
    from cobox.attempts import diagnose_sources

    deployment = managed()
    if not stamped:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET uid=NULL WHERE instance=?", (deployment.instance,)
            )
    database = ledger.database
    begin(database)
    with attempts.bound(database, "test"):
        ledger.create_job(
            "job",
            "eval",
            "test",
            ["false"],
            cwd=None,
            env_keys=[],
            unit_name="unit",
            log_path="/absent",
            deployment_instance=deployment.instance,
            detach=True,
        )
    ledger.finish_job("job", "failed", exit_code=1)
    attempts.finish(database, "test", outcome="failed")
    attempts.flush(database, 2)
    diagnose_sources(ledger)
    attempts.flush(database, 2)
    record = attempts.get(database, "test")
    assert record["instance"] == deployment.instance
    assert record["deployment_uid"] == (deployment.uid if stamped else None)
    with database.transaction() as connection:
        source = connection.execute(
            "SELECT checkout FROM attempt_detail WHERE attempt_id='test'"
        ).fetchone()[0]
    assert source == str(app_repo)
    assert source != str(config.repository)


def test_recording_a_job_checkout_cannot_fail_its_acceptance(ledger, managed, monkeypatch):
    deployment = managed()
    begin(ledger.database)

    def broken(*_args):
        raise OSError("recording unavailable")

    monkeypatch.setattr(details, "deployment_source", broken)
    with attempts.bound(ledger.database, "test"):
        job = ledger.create_job(
            "job",
            "eval",
            "test",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name="unit",
            log_path="/absent",
            deployment_instance=deployment.instance,
            detach=True,
        )
    assert job.state == "queued" and ledger.get_job(job.id).state == "queued"
