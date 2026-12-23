"""Regression cases from the step-recording review."""

import json
import os
import signal
import threading
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from test_attempt_details import begin

from cobox import cli
from cobox.attempts import diagnose_sources, settle
from cobox.core import attempts, details, logs
from cobox.hangar import deploy
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower.jobs import JobManager, submit_job


@pytest.mark.parametrize(
    "state,reason,code,expected",
    [
        ("failed", "stopped_externally", 15, 15),
        ("cancelled", "stopped_by_cobox", None, 130),
        ("succeeded", "paused", None, 0),
    ],
)
def test_cli_stream_preserves_terminal_exit(state, reason, code, expected):
    with httpx.Client(
        base_url="http://test",
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                200, json={"state": state, "end_reason": reason, "exit_code": code}
            )
        ),
    ) as client:
        assert cli._stream_job(client, "job", as_json=True) == expected


@pytest.mark.parametrize(
    "number",
    [
        signal.SIGTERM,
        signal.SIGKILL,
        signal.SIGINT,
        signal.SIGHUP,
        signal.SIGSEGV,
        signal.SIGABRT,
        signal.SIGBUS,
        signal.SIGILL,
        signal.SIGFPE,
    ],
)
def test_only_deliverable_stop_signals_are_external(config, ledger, number):
    job = submit_job(ledger, config, job_class="other", owner="signal", argv=["false"])
    ledger.mark_job_running(job.id)
    ended = JobManager(ledger, config, hooks=DeploymentHooks(ledger))._record_exit(
        job, number, killed_by=number
    )
    assert ended.state == "failed"
    assert ended.as_dict()["admission_state"] == "finished"
    external = number in {signal.SIGTERM, signal.SIGKILL, signal.SIGINT, signal.SIGHUP}
    assert ended.end_reason == ("stopped_externally" if external else None)


def test_sparse_trim_keeps_inode_head_tail_and_concurrent_append(tmp_path):
    path = tmp_path / "live.log"
    limit = 16384
    with path.open("ab", buffering=0) as writer:
        writer.write(b"HEAD\n" + b"x" * 1_000_000 + b"\nold-tail\n")
        inode = path.stat().st_ino
        errors = []
        done = threading.Event()

        def read():
            while not done.is_set():
                try:
                    value = logs.read(path, limit=limit, tail=100000)
                    assert value.startswith("HEAD\n") and logs.MARKER.decode() in value
                    assert "\0" not in value
                except BaseException as error:
                    errors.append(error)
                    return

        reader = threading.Thread(target=read)
        reader.start()
        try:
            for _ in range(30):
                logs.trim(path, limit)
                writer.write(b"y" * 10000 + b"\nlatest-tail\n")
            logs.trim(path, limit)
        finally:
            done.set()
            reader.join(3)
        assert not errors and not reader.is_alive()
        assert path.stat().st_ino == inode
        assert path.stat().st_size > 1_000_000
        assert path.stat().st_blocks * 512 <= limit + 2 * os.statvfs(path).f_bsize
        value = logs.read(path, limit=limit, tail=100000)
        assert value.endswith("latest-tail\n") and value.startswith("HEAD\n")
        assert len(value.encode()) <= limit
    with path.open("rb") as stream:
        assert logs.MARKER in stream.read(limit)


@pytest.mark.parametrize(
    "failure", ["old", "mismatch", "unstamped-mismatch", "no-source", "cobox-stop"]
)
def test_diagnose_never_uses_stale_or_unrecorded_application(
    ledger, config, managed, monkeypatch, failure
):
    begin(ledger.database)
    deployment = managed()
    with attempts.bound(ledger.database, "test"):
        details.deployment_source(deployment.checkout_path, deployment.instance)
    attempts.finish(
        ledger.database,
        "test",
        outcome="failed",
        reason_code="stopped_by_cobox" if failure == "cobox-stop" else "command_exit",
    )
    attempts.flush(ledger.database, 2)
    with ledger.database.transaction() as connection:
        if failure == "old":
            connection.execute("UPDATE attempt SET finished_at='2000-01-01T00:00:00Z'")
        elif failure == "mismatch":
            connection.execute(
                "UPDATE attempt SET instance=?, deployment_uid='predecessor'",
                (deployment.instance,),
            )
        elif failure == "unstamped-mismatch":
            connection.execute(
                "UPDATE attempt SET instance=?, deployment_uid=NULL", (deployment.instance,)
            )
        elif failure == "no-source":
            connection.execute("UPDATE attempt_detail SET checkout=NULL")
    inspect = Mock(side_effect=AssertionError("must not inspect another application"))
    monkeypatch.setattr("cobox.hangar.app.runtime.in_checkout", inspect)
    diagnose_sources(ledger)
    attempts.flush(ledger.database, 2)
    inspect.assert_not_called()
    if failure != "no-source":
        with attempts.bound(ledger.database, "test"):
            details.source(deployment.checkout_path, ["must-not-run"])
        attempts.flush(ledger.database, 2)
    details.enable(ledger.database)
    start_capture = Mock(side_effect=AssertionError("diagnose must not start"))
    monkeypatch.setattr(details.threading, "Thread", start_capture)
    details.schedule(ledger.database, "test")
    start_capture.assert_not_called()
    assert details.get(ledger.database, "test").get("status") != "running"


def test_maintenance_failure_does_not_corrupt_other_open_attempts(ledger, config, monkeypatch):
    begin(ledger.database, "first")
    begin(ledger.database, "other")

    def broken(*_args):
        raise OSError("maintenance file failed")

    writer = attempts.writer(ledger.database)
    writer.submit(broken, ledger.database, config, maintenance=True)
    assert attempts.flush(ledger.database, 2)
    assert all(attempts.get(ledger.database, id)["timing_complete"] for id in ("first", "other"))
    # A saturated maintenance queue must not taint unrelated attempts either.
    with writer.condition:
        monkeypatch.setattr(attempts, "QUEUE_LIMIT", 0)
        assert not writer.submit(broken, ledger.database, config, maintenance=True)
    assert not writer.incomplete_pending and not writer.incomplete


def test_log_maintenance_continues_after_one_file_fails(ledger, config, monkeypatch):
    for id in ("broken", "good"):
        path = config.state_dir / "jobs" / f"{id}.log"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"head" + b"x" * 1_000_000 + b"tail")
        ledger.create_job(
            id,
            "other",
            "test",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name=id,
            log_path=str(path),
            deployment_instance=None,
            detach=True,
        )
        ledger.finish_job(id, "succeeded", exit_code=0)
    trim = logs.trim

    def sometimes_broken(path, limit):
        if path.stem == "broken":
            raise PermissionError("denied")
        trim(path, limit)

    monkeypatch.setattr(logs, "trim", sometimes_broken)
    config = replace(config, recording=replace(config.recording, log_max_bytes=1024))
    details.prune(ledger.database, config)
    path = config.state_dir / "jobs/good.log"
    assert path.stat().st_blocks * 512 < 1_000_000
    assert logs.read(path, limit=1024, tail=100).endswith("tail")


def test_slow_parent_steps_and_repeated_readiness_polls_survive(ledger, monkeypatch):
    monkeypatch.setattr(details, "STEP_LIMIT", 3)
    begin(ledger.database)
    with attempts.bound(ledger.database, "test"), attempts.step("deploy"):
        with attempts.step("first"):
            pass
        for _ in range(20):
            with attempts.step("ready", scope="adapter"):
                pass
        for n in range(20):
            with attempts.step(f"later-{n}"):
                pass
        attempts.flush(ledger.database)
        timeline = attempts.get(ledger.database, "test")["steps"]
        assert any(s["name"] == "deploy" and s["finished_at"] is None for s in timeline)
    attempts.flush(ledger.database)
    timeline = attempts.get(ledger.database, "test")["steps"]
    assert [s["name"] for s in timeline] == ["deploy", "first", "ready"]
    assert timeline[-1]["count"] == 20


@pytest.mark.parametrize("path", ["worker", "recovery", "retarget"])
@pytest.mark.parametrize("stop", ["stopped_by_cobox", "stopped_externally", "readiness", None])
def test_deploy_stop_classification_and_real_failures(
    ledger, config, managed, monkeypatch, path, stop
):
    database = ledger.database
    deployment = managed()
    deployment = ledger.set_deployment_state(deployment.instance, "degraded")
    if stop == "readiness":
        ledger.record_readiness_failure(deployment.instance, "readiness clock expired")
        deployment = ledger.get_deployment(deployment.instance)
    begin(database, kind="deploy")
    lease = ledger.create_lease(deployment.instance, "test", "1h")
    with attempts.bound(database, "test"):
        ledger.create_job(
            "job",
            "build",
            "test",
            ["false"],
            cwd=None,
            env_keys=[],
            unit_name="unit",
            log_path="/absent",
            deployment_instance=deployment.instance,
            detach=True,
        )
    ledger.finish_job(
        "job",
        "cancelled" if stop in {"stopped_by_cobox", "readiness"} else "failed",
        exit_code=15 if stop else 7,
        error="readiness clock expired" if stop == "readiness" else stop or "command failed",
        end_reason="stopped_by_cobox" if stop == "readiness" else stop,
    )
    with database.transaction() as connection:
        connection.execute(
            "UPDATE attempt SET instance=?, deployment_uid=?, deploy_unit_name='worker'",
            (deployment.instance, deployment.uid),
        )
        connection.execute(
            "UPDATE attempt_job SET role=?", ("worker" if path == "retarget" else "application",)
        )
    if path == "worker":
        provisioner = SimpleNamespace(
            config=config, deploy=lambda **_: {"deployment": deployment.as_dict()}
        )
        payload = dict(
            instance=deployment.instance,
            rev="test",
            fork=False,
            unit_name="worker",
            lease_id=lease.id,
            attempt_id="test",
        )
        assert deploy.run(json.dumps(payload), provisioner, ledger) == 1
    else:
        with database.transaction() as connection:
            connection.execute("UPDATE attempt SET responded_at=received_at")
        settle(ledger, "test", recovering=True)
    attempts.flush(database)
    record = attempts.get(database, "test")
    interrupted = stop in {"stopped_by_cobox", "stopped_externally"}
    assert record["outcome"] == ("interrupted" if interrupted else "failed")
    assert record["reason_code"] == (
        stop if interrupted else ("command_exit" if path != "recovery" else None)
    )
    if interrupted:
        details.enable(database)
        capture = Mock()
        monkeypatch.setattr(details, "answer", capture)
        diagnose_sources(ledger)
        details.maintain(database, config)
        attempts.flush(database, 2)
        capture.assert_not_called()


def test_abandoned_retarget_records_stop_and_closes_queue(ledger, config, managed):
    deployment = managed()
    begin(ledger.database)
    with attempts.bound(ledger.database, "test"):
        job = submit_job(ledger, config, job_class="build", owner="test", argv=["true"])
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='stopping', deploy_unit_name='worker' WHERE instance=?",
            (deployment.instance,),
        )
    ledger.finish_retarget(
        deployment.instance,
        "worker",
        state="degraded",
        values={"notes": "abandoned"},
        recovery_reason="worker never started",
        abandoned_job_id=job.id,
    )
    ended = ledger.get_job(job.id)
    assert ended.state == "cancelled" and ended.end_reason == "stopped_by_cobox"
    attempts.flush(ledger.database)
    timeline = attempts.get(ledger.database, "test")["steps"]
    assert len(timeline) == 1 and timeline[0]["finished_at"]
    assert timeline[0]["outcome"] == "cancelled"


def test_deploy_worker_log_is_bounded_and_pruned_after_exit(ledger, config, monkeypatch):
    database = ledger.database
    begin(database)
    path = config.state_dir / "deploys/owned-worker.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"HEAD\n" + b"x" * 100000 + b"\nfinal-error\n")
    with database.transaction() as connection:
        connection.execute("UPDATE attempt SET deploy_unit_name='owned-worker'")
    config = replace(config, recording=replace(config.recording, log_max_bytes=1024))
    details.prune(database, config)
    assert path.exists() and path.stat().st_blocks * 512 < 100000
    value = logs.read(path, limit=1024, tail=100)
    assert value.startswith("HEAD\n") and value.endswith("final-error\n")
    attempts.finish(database, "test", outcome="failed", at="2100-01-01T00:00:00Z")
    attempts.flush(database, 2)
    monkeypatch.setattr(
        "cobox.core.units.service_state", lambda _: {"active_state": "deactivating"}
    )
    details.prune(database, config, at="2200-01-01T00:00:00Z")
    assert path.exists()
    monkeypatch.setattr("cobox.core.units.service_state", lambda _: {"active_state": "inactive"})
    details.prune(database, config, at="2200-01-01T00:00:00Z")
    assert not path.exists()
