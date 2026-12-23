from __future__ import annotations

import copy
import fcntl
import json
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from subprocess import CompletedProcess

import pytest
from app_support import create_managed_deployment
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cobox.api import create_router
from cobox.core.db import Database, migrate
from cobox.core.ledger import Ledger, LedgerError
from cobox.core.models import parse_timestamp, utc_now
from cobox.hangar import lifecycle
from cobox.hangar.hooks import DeploymentHooks
from cobox.hangar.pause import PauseError, pause_deployment
from cobox.tower.jobs import JobManager


def deployment(ledger, config, *, state="ready", protected=False):
    create_managed_deployment(
        ledger,
        "sample",
        str(config.state_dir),
        "casey",
        revision="rev",
        unit_name="cobox-tilt-sample",
        deploy_unit_name="cobox-deploy-sample",
        protected=protected,
        databases={"product": "product_sample", "lash": "lash_sample"},
        fixture_id="fixture",
    )
    ledger.set_deployment_state("sample", state)


def job(ledger, config, *, state="running", serving=True, job_class="build", unit=None):
    item = ledger.create_job(
        "deploy" if serving else "work",
        job_class,
        "casey",
        ["fake"],
        cwd=None,
        env_keys=[],
        unit_name=unit or ("cobox-tilt-sample" if serving else "cobox-work"),
        log_path=str(config.state_dir / "job.log"),
        deployment_instance="sample",
        detach=True,
    )
    if state == "running":
        ledger.mark_job_running(item.id)
        if serving:
            ledger.release_job_slot(item.id)
    return ledger.get_job(item.id)


class Cluster:
    def __init__(self, ledger):
        self.ledger = ledger
        self.commands = []
        self.workloads = [
            {"kind": "Deployment", "metadata": {"name": "app"}, "spec": {"replicas": 3}},
            {"kind": "Deployment", "metadata": {"name": "off"}, "spec": {"replicas": 0}},
            {"kind": "StatefulSet", "metadata": {"name": "restate"}, "spec": {"replicas": 2}},
            {"kind": "Deployment", "metadata": {"name": "default"}, "spec": {}},
        ]
        self.cronjobs = [
            {"metadata": {"name": "catalog"}, "spec": {}},
            {"metadata": {"name": "already-off"}, "spec": {"suspend": True}},
        ]
        self.pods = []
        self.fail_at = None
        self.before_stop = None

    def run(self, argv, **_kwargs):
        from app_support import ownership_read

        answer = ownership_read(argv, self.ledger)
        if answer is not None:
            return answer
        self.commands.append(argv)
        assert self.ledger.get_deployment("sample").state == "stopping"
        if argv[:3] == ["systemctl", "--user", "stop"]:
            assert self.ledger.get_job("deploy").end_reason == "paused"
            if self.fail_at == ("stop", argv[-1]):
                return CompletedProcess(argv, 1, "", "injected stop failure")
            if self.before_stop:
                self.before_stop()
        else:
            assert argv[:3] == ["kubectl", "-n", "fake-sample"]
            verb, resource = argv[3:5]
            assert verb in {"get", "scale", "patch"}
            if self.fail_at == (verb, resource):
                return CompletedProcess(argv, 1, "", "injected failure")
            if verb == "get":
                items = {
                    "deployments,statefulsets": self.workloads,
                    "cronjobs": self.cronjobs,
                    "pods": self.pods,
                }[resource]
                return CompletedProcess(argv, 0, json.dumps({"items": items}), "")
            assert self.ledger.pause_record("sample")["replicas"] is not None
            if verb == "scale":
                assert argv[5:] == ["--replicas=0"]
                name = resource.split("/")[1]
                next(item for item in self.workloads if item["metadata"]["name"] == name)["spec"][
                    "replicas"
                ] = 0
            else:
                assert resource.startswith("cronjob/")
                assert json.loads(argv[-1]) == {"spec": {"suspend": True}}
                name = resource.split("/")[1]
                next(item for item in self.cronjobs if item["metadata"]["name"] == name)["spec"][
                    "suspend"
                ] = True
        return CompletedProcess(argv, 0, "", "")


@pytest.fixture
def cluster(config, ledger, monkeypatch):
    deployment(ledger, config)
    job(ledger, config)
    result = Cluster(ledger)
    monkeypatch.setattr("cobox.core.shell.run", result.run)
    return result


@pytest.mark.parametrize("pinned", [False, True])
def test_pause_order_snapshot_history_and_data(config, ledger, cluster, pinned):
    if pinned:
        ledger.set_deployment_pin("sample", True, "alex")
    before = ledger.get_deployment("sample").as_dict()
    env = config.state_dir / "job.env"
    env.write_text("a secret")
    originals = copy.deepcopy(cluster.workloads)
    result = pause_deployment(config, ledger, "sample")
    item = result["deployment"]
    assert item["pinned"] is pinned
    assert item["state"] == "paused" and item["tilt_attached"] is False
    for field in ("tilt_pid", "unit_name", "deploy_unit_name", "tilt_port"):
        assert item[field] is None
    for field in ("namespace", "product_db", "lash_db", "fixture_id", "checkout_path", "revision"):
        assert item[field] == before[field]
    assert not env.exists()
    assert [workload["replicas"] for workload in result["pause"]["replicas"]] == [3, 0, 2, 1]
    assert result["pause"]["cronjobs"] == [
        {"name": "catalog", "was_suspended": False},
        {"name": "already-off", "was_suspended": True},
    ]
    assert result["pause"]["completed_at"]
    assert cluster.commands[0] == ["systemctl", "--user", "stop", "cobox-tilt-sample"]
    assert [cmd[3] for cmd in cluster.commands[1:]] == [
        "get",
        "get",
        *["scale"] * len(originals),
        "patch",
        "patch",
        "get",
    ]
    assert all(item["spec"]["replicas"] == 0 for item in cluster.workloads)
    assert all(item["spec"]["suspend"] for item in cluster.cronjobs)
    ended = ledger.get_job("deploy")
    assert ended.state == "succeeded" and ended.error is None and ended.exit_code is None
    assert ended.as_dict()["admission_state"] == "ended"
    assert ended.end_reason == "paused" and ended.finished_at
    # A poll begun before pause must not overwrite the intentional end with exit 15.
    JobManager(ledger, config, hooks=DeploymentHooks(ledger))._record_exit(ended, 15)
    assert ledger.get_job("deploy").end_reason == "paused"
    assert ledger.get_job("deploy").state == "succeeded"
    events = list(reversed(ledger.list_events(100)))
    kinds = [event.kind for event in events]
    assert kinds.index("job.ended") < kinds.index("deployment.paused")
    assert "job.failed" not in kinds
    paused = next(event for event in events if event.kind == "deployment.paused")
    assert json.loads(paused.message)["cronjobs"] == result["pause"]["cronjobs"]
    count = len(cluster.commands)
    assert pause_deployment(config, ledger, "sample") == result
    assert len(cluster.commands) == count


@pytest.mark.parametrize(
    "reason",
    [
        "lease",
        "queued",
        "running",
        "unreleased-build",
        "wrong-unit",
        "wrong-class",
        "starting",
        "retained",
        "gone",
        "protected",
        "configured-protected",
        "registered",
        "adopted",
    ],
)
@pytest.mark.parametrize("http", [False, True])
def test_refuses_without_external_changes(config, ledger, monkeypatch, reason, http):
    deployment(
        ledger,
        config,
        state=reason if reason in {"starting", "gone"} else "ready",
        protected=reason == "protected",
    )
    if reason in {"protected", "configured-protected"}:
        config = replace(config, protected=("sample",))
    if reason in {"registered", "adopted", "retained"}:
        field = "state" if reason == "retained" else "kind"
        with ledger.database.transaction() as connection:
            connection.execute(f"UPDATE deployment SET {field}=?", (reason,))
    if reason == "lease":
        ledger.create_lease("sample", "other", "1h")
    if reason in {"queued", "running", "unreleased-build", "wrong-unit", "wrong-class"}:
        item = job(
            ledger, config, serving=False, state="queued" if reason == "queued" else "running"
        )
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE job SET unit_name=?, class=?, slot_released_at=? WHERE id=?",
                (
                    "cobox-work" if reason == "wrong-unit" else "cobox-tilt-sample",
                    "eval" if reason == "wrong-class" else "build",
                    "now" if reason in {"wrong-unit", "wrong-class"} else None,
                    item.id,
                ),
            )
    before = ledger.get_deployment("sample").as_dict()

    def read_only(argv, **kwargs):
        from app_support import ownership_read

        answer = ownership_read(argv, ledger)
        if answer is not None:
            return answer
        pytest.fail("external mutation")

    monkeypatch.setattr("cobox.core.shell.run", read_only)
    if http:
        monkeypatch.setattr(lifecycle, "launch", lambda *_a, **_k: None)
        manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
        app = FastAPI()
        app.include_router(create_router(ledger, None, manager, None, None))
        with TestClient(app) as client:
            response = client.post("/api/deployments/sample/pause")
            if reason in {"protected", "configured-protected"}:
                assert response.status_code == 409
                return
            assert response.status_code == 202
            operation_id = response.json()["operation"]["id"]
            assert lifecycle.run(operation_id, config=config, ledger=ledger) == 1
            assert client.get(f"/api/operations/{operation_id}").json()["state"] == "failed"
    else:
        with pytest.raises(PauseError):
            pause_deployment(config, ledger, "sample")
    assert ledger.get_deployment("sample").as_dict() == before
    assert ledger.pause_record("sample") is None
    event = next(
        e
        for e in ledger.list_events()
        if e.kind
        == (
            "deployment.pause_refused"
            if reason in {"protected", "configured-protected"}
            else "deployment.pause_decision"
        )
    )
    if event.kind == "deployment.pause_refused":
        assert "protected" in event.message
        return
    evidence = json.loads(event.message)
    assert evidence["outcome"] == "refused" and evidence["reason"]


def test_pause_blocks_new_claims_while_stopping(config, ledger, cluster):
    def check():
        assert ledger.get_deployment("sample").state == "stopping"
        with pytest.raises(LedgerError, match="cannot lease"):
            ledger.create_lease("sample", "other", "1h")
        with pytest.raises(LedgerError, match="cannot submit work"):
            job(ledger, config, serving=False, state="queued")
        observed = ledger.get_deployment("sample").as_dict()
        observed["state"] = "ready"
        ledger.adopt_deployment(observed)
        assert ledger.get_deployment("sample").state == "stopping"

    cluster.before_stop = check
    pause_deployment(config, ledger, "sample")
    with pytest.raises(LedgerError, match="cannot lease"):
        ledger.create_lease("sample", "other", "1h")


def test_heartbeat_cannot_renew_after_pause_claim(config, ledger, cluster):
    lease = ledger.create_lease("sample", "expired", "1h", now=utc_now() - timedelta(hours=2))
    stale_now = parse_timestamp(lease.created_at) + timedelta(minutes=30)

    def check():
        with pytest.raises(LedgerError, match="cannot heartbeat"):
            ledger.heartbeat_lease(lease.id, now=stale_now)

    cluster.before_stop = check
    pause_deployment(config, ledger, "sample")
    assert ledger.get_lease(lease.id).expires_at == lease.expires_at


def test_poll_cannot_overwrite_pause_during_transaction(config, ledger, cluster, monkeypatch):
    stale_job = ledger.get_job("deploy")
    poll_ledger = Ledger(Database(config.database_path))
    pausing = threading.Event()
    poll_attempted = threading.Event()
    release_pause = threading.Event()
    pause_connect = ledger.database.connect
    poll_connect = poll_ledger.database.connect

    def trace_pause(sql):
        if sql.startswith("UPDATE job SET state='succeeded'"):
            pausing.set()
            release_pause.wait(5)

    def trace_poll(sql):
        if sql.startswith("BEGIN IMMEDIATE") or sql.startswith("UPDATE job"):
            poll_attempted.set()

    def connection_with_trace(connect, trace, **kwargs):
        connection = connect(**kwargs)
        connection.set_trace_callback(trace)
        return connection

    monkeypatch.setattr(
        ledger.database,
        "connect",
        lambda **kwargs: connection_with_trace(pause_connect, trace_pause, **kwargs),
    )
    monkeypatch.setattr(
        poll_ledger.database,
        "connect",
        lambda **kwargs: connection_with_trace(poll_connect, trace_poll, **kwargs),
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        pause_future = pool.submit(pause_deployment, config, ledger, "sample")
        try:
            assert pausing.wait(5)
            poll_future = pool.submit(
                JobManager(poll_ledger, config, hooks=DeploymentHooks(poll_ledger))._record_exit,
                stale_job,
                15,
            )
            assert poll_attempted.wait(5)
        finally:
            release_pause.set()
        assert pause_future.result(timeout=5)["deployment"]["state"] == "paused"
        assert poll_future.result(timeout=5).end_reason == "paused"
    assert ledger.get_job("deploy").state == "succeeded"
    assert not any(event.kind == "job.failed" for event in ledger.list_events())


@pytest.mark.parametrize(
    "failure", [("scale", "statefulset/restate"), ("patch", "cronjob/already-off")]
)
def test_retry_keeps_original_snapshot(config, ledger, cluster, failure):
    cluster.fail_at = failure
    with pytest.raises(PauseError, match="retry cobox pause sample"):
        pause_deployment(config, ledger, "sample")
    snapshot = ledger.pause_record("sample")
    assert snapshot["completed_at"] is None
    assert ledger.get_deployment("sample").state == "stopping"
    cluster.fail_at = None
    result = pause_deployment(config, Ledger(Database(config.database_path)), "sample")
    assert result["pause"]["replicas"] == snapshot["replicas"]
    assert result["pause"]["cronjobs"] == snapshot["cronjobs"]
    assert result["deployment"]["state"] == "paused"


def test_expired_and_released_leases_do_not_block(config, ledger, cluster):
    ledger.create_lease("sample", "expired", "1h", now=utc_now() - timedelta(hours=2))
    lease = ledger.create_lease("sample", "released", "1h")
    ledger.release_lease(lease.id)
    assert pause_deployment(config, ledger, "sample")["deployment"]["state"] == "paused"


def test_detached_pause_skips_unit_stop(config, ledger, cluster):
    ledger.finish_job("deploy", "succeeded", exit_code=0)
    ledger.set_supervisor_attachment("sample", False)
    pause_deployment(config, ledger, "sample")
    assert all(cmd[0] == "kubectl" for cmd in cluster.commands)


def test_no_completion_until_active_pods_stop(config, ledger, cluster, monkeypatch):
    cluster.pods = [{"metadata": {"name": "running-cron-job"}, "status": {"phase": "Running"}}]
    times = iter([0, 121])
    monkeypatch.setattr("cobox.core.runtimes.time.monotonic", lambda: next(times))
    with pytest.raises(PauseError, match="pods still active"):
        pause_deployment(config, ledger, "sample")
    assert ledger.get_deployment("sample").state == "stopping"
    assert ledger.pause_record("sample")["completed_at"] is None
    cluster.pods[0]["status"]["phase"] = "Succeeded"
    monkeypatch.setattr("cobox.core.runtimes.time.monotonic", lambda: 0)
    assert pause_deployment(config, ledger, "sample")["deployment"]["state"] == "paused"


def test_pause_does_not_revive_deployment_destroyed_mid_pause(config, ledger, cluster, monkeypatch):
    def destroyed(_namespace):
        ledger.set_deployment_state("sample", "gone", notes="destroyed")

    monkeypatch.setattr("cobox.core.runtimes._wait_stopped", destroyed)
    with pytest.raises(PauseError, match="is gone; pause cannot complete"):
        pause_deployment(config, ledger, "sample")
    assert ledger.get_deployment("sample").state == "gone"
    assert ledger.pause_record("sample")["completed_at"] is None


def test_concurrent_pause_refused(config, ledger, cluster):
    locks = config.state_dir / "pause-locks"
    locks.mkdir()
    with (locks / "sample").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with pytest.raises(PauseError, match="already running"):
            pause_deployment(config, ledger, "sample")
    assert not cluster.commands


@pytest.mark.parametrize("failure", ["stop", "timeout", "read"])
def test_failure_before_snapshot_does_not_scale(config, ledger, cluster, monkeypatch, failure):
    if failure == "timeout":

        def timeout(*_args, **_kwargs):
            raise subprocess.TimeoutExpired("systemctl", 60)

        monkeypatch.setattr("cobox.core.units.stop", timeout)
    else:
        cluster.fail_at = (
            ("stop", "cobox-tilt-sample") if failure == "stop" else ("get", "cronjobs")
        )
    with pytest.raises(PauseError, match="retry cobox pause sample"):
        pause_deployment(config, ledger, "sample")
    assert ledger.get_deployment("sample").state == "stopping"
    assert ledger.get_job("deploy").end_reason == "paused"
    assert ledger.pause_record("sample")["replicas"] is None
    assert not any(cmd[0] == "kubectl" and cmd[3] in {"scale", "patch"} for cmd in cluster.commands)
    assert ledger.list_events()[0].kind == "deployment.pause_failed"


def test_pvc_deletion_policy_refused(config, ledger, cluster):
    cluster.workloads[2]["spec"]["persistentVolumeClaimRetentionPolicy"] = {"whenScaled": "Delete"}
    with pytest.raises(PauseError, match="deletes PVCs"):
        pause_deployment(config, ledger, "sample")
    assert cluster.workloads[2]["spec"]["replicas"] == 2
    assert not any(cmd[0] == "kubectl" and cmd[3] == "scale" for cmd in cluster.commands)
    cluster.workloads[2]["spec"]["persistentVolumeClaimRetentionPolicy"]["whenScaled"] = "Retain"
    assert pause_deployment(config, ledger, "sample")["deployment"]["state"] == "paused"


def test_pause_http_and_history(config, ledger, cluster, monkeypatch):
    monkeypatch.setattr(lifecycle, "launch", lambda *_a, **_k: None)
    app = FastAPI()
    app.include_router(
        create_router(
            ledger, None, JobManager(ledger, config, hooks=DeploymentHooks(ledger)), None, None
        )
    )
    with TestClient(app) as client:
        assert client.post("/api/deployments/missing/pause").status_code == 404
        response = client.post("/api/deployments/sample/pause")
        assert response.status_code == 202
        operation_id = response.json()["operation"]["id"]
        assert lifecycle.run(operation_id, config=config, ledger=ledger) == 0
        result = client.get(f"/api/operations/{operation_id}").json()["result"]
        assert result["deployment"]["state"] == "paused"
        assert client.get("/api/deployments/sample").json()["pause"] == result["pause"]
        ended = client.get("/api/jobs/deploy").json()
        assert ended["end_reason"] == "paused" and ended["admission_state"] == "ended"
        assert any(
            event["kind"] == "deployment.paused" for event in client.get("/api/events").json()
        )


def test_pause_migration_preserves_existing_job(config, tmp_path):
    path = tmp_path / "legacy.db"
    migrate(path)
    with Database(path).transaction() as connection:
        connection.execute(
            "INSERT INTO job (id, class, owner, argv, env_keys, state, created_at) "
            "VALUES ('job', 'build', 'owner', '[]', '[]', 'running', 'now')"
        )
    migrate(path)
    upgraded = Ledger(Database(path))
    assert upgraded.get_job("job").state == "running"
    assert upgraded.get_job("job").end_reason is None
    with upgraded.database.transaction() as connection:
        assert not connection.execute("PRAGMA foreign_key_check").fetchall()


def test_pause_ignores_removed_protection(config, ledger, cluster):
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET protected=1")
    pause_deployment(config, ledger, "sample")
    assert ledger.get_deployment("sample").state == "paused"
