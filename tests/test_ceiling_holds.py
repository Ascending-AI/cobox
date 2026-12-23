from __future__ import annotations

import json
from dataclasses import replace

from conftest import config_defaults
from fastapi.testclient import TestClient

from cobox.core.db import Database, migrate
from cobox.core.ledger import Ledger
from cobox.daemon import create_app
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower.decisions import slot_holds
from cobox.tower.jobs import JobManager, MachineSnapshot

GIB = 1024**3


def healthy() -> MachineSnapshot:
    return MachineSnapshot(
        1, 8, 64 * GIB, 4, 1000, qdrant_resident_bytes=100, qdrant_memory_limit_bytes=1000
    )


def held_events(ledger: Ledger) -> list[dict]:
    return [json.loads(event.message) for event in ledger.list_events() if event.kind == "job.held"]


def test_holds_appear_change_and_clear_without_events_each_tick(tmp_path, ledger, monkeypatch):
    config = config_defaults(
        state_dir=ledger.database.path.parent,
        classes={"other": {"enabled": False}},
        ceilings=dict(load1_max=5),
    )
    snapshot = replace(healthy(), load1=10)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: snapshot)
    first = manager.submit_job(job_class="other", owner="a", argv=["true"])
    second = manager.submit_job(job_class="build", owner="b", argv=["true"])
    manager.tick()
    manager.tick()
    for job in (first, second):
        held = ledger.get_job(job.id)
        assert held.held_reason == "load1 10.00 exceeds 5"
        assert held.as_dict()["held_details"][0]["ceiling"] == "load1_max"
    assert len(held_events(ledger)) == 2
    assert held_events(ledger)[0]["snapshot"]["load1"] == 10
    assert held_events(ledger)[0]["ceilings"]["load1_max"] == 5

    # A fresh manager keeps the stored transition history, including changing readings.
    snapshot = replace(snapshot, load1=11)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: snapshot)
    manager.tick()
    assert ledger.get_job(first.id).as_dict()["held_details"][0]["current"] == 11
    assert len(held_events(ledger)) == 2

    snapshot = replace(healthy(), mem_available_bytes=GIB)
    manager.tick()
    assert ledger.get_job(first.id).held_reason == "available memory 1.0 GiB is below 16 GiB"
    assert len(held_events(ledger)) == 4

    snapshot = healthy()
    launched = []

    def launch(job):
        launched.append(job.id)
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)
    manager.tick()
    assert launched == [second.id]
    # The ceilings pass, but the other class is disabled: the job says so instead of nothing.
    waiting = ledger.get_job(first.id)
    assert waiting.state == "queued"
    assert "class other is disabled" in waiting.held_reason
    assert waiting.as_dict()["held_details"][0]["ceiling"] == "classes.other"
    assert len(held_events(ledger)) == 6
    assert sum(event["outcome"] == "cleared" for event in held_events(ledger)) == 1
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    manager.tick()
    assert len(held_events(ledger)) == 6


def test_config_reload_changes_hold_threshold_and_clears(tmp_path, ledger):
    config = config_defaults(
        state_dir=ledger.database.path.parent,
        classes={"other": {"enabled": False}},
        ceilings=dict(load1_max=0.1),
    )
    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=healthy,
        config_provider=lambda: config,
    )
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    manager.tick()
    config = replace(config, ceilings=replace(config.ceilings, load1_max=0.5))
    manager.tick()
    assert ledger.get_job(job.id).held_reason == "load1 1.00 exceeds 0.5"
    assert len(held_events(ledger)) == 2
    config = replace(config, ceilings=replace(config.ceilings, load1_max=2))
    manager.tick()
    assert "class other is disabled" in ledger.get_job(job.id).held_reason
    assert len(held_events(ledger)) == 3


def test_missing_measurement_changes_hold_and_cancel_clears(tmp_path, ledger):
    snapshot = replace(healthy(), mem_available_bytes=GIB)
    manager = JobManager(
        ledger,
        config_defaults(state_dir=ledger.database.path.parent),
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: snapshot,
    )
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    manager.tick()
    snapshot = replace(snapshot, mem_available_bytes=None)
    manager.tick()
    assert "unavailable" in ledger.get_job(job.id).held_reason
    manager.cancel(job.id)
    manager.cancel(job.id)
    assert ledger.get_job(job.id).held_reason is None
    assert len(held_events(ledger)) == 3
    assert held_events(ledger)[0]["previous_holds"][0]["current"] is None


def test_api_returns_held_reason_and_details(config, ledger):
    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: replace(healthy(), load1=100),
    )
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    manager.tick()
    app = create_app(config, ledger, jobs=manager, start_reconciler=False)
    with TestClient(app) as client:
        shown = client.get(f"/api/jobs/{job.id}").json()
        assert shown["held_reason"] == "load1 100.00 exceeds 72"
        assert shown["held_details"][0]["threshold"] == 72
        assert client.get("/api/jobs?state=queued").json() == [shown]


def test_hold_migration_preserves_existing_jobs(tmp_path):
    path = tmp_path / "legacy.db"
    migrate(path)
    with Database(path).transaction() as connection:
        connection.execute(
            "INSERT INTO job(id, class, owner, argv, env_keys, state, created_at) "
            "VALUES ('job', 'other', 'a', '[]', '[]', 'queued', 'now')"
        )
    migrate(path)
    ledger = Ledger(Database(path))
    job = ledger.get_job("job")
    assert job.state == "queued"
    assert job.held_reason is None
    assert job.as_dict()["held_details"] == []


def test_slot_holds_name_the_full_class():
    assert slot_holds("build", {"build": 1}, {"build": 2}) == []
    (hold,) = slot_holds("build", {"build": 2}, {"build": 2})
    assert hold["ceiling"] == "slots.build"
    assert (hold["current"], hold["threshold"]) == (2, 2)
    assert hold["message"] == "all 2 build slots are in use"
    assert slot_holds("gpu", {}, {"build": 2}) == []
