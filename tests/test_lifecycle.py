from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from subprocess import CompletedProcess

import pytest
from app_support import create_managed_deployment
from fastapi.testclient import TestClient

from cobox.core.models import timestamp, utc_now
from cobox.daemon import create_app
from cobox.hangar import lifecycle


@pytest.fixture
def target(config, ledger):
    create_managed_deployment(
        ledger, "sample", str(config.state_dir), "owner", revision="rev", unit_name=None
    )
    ledger.set_deployment_state("sample", "ready")


@pytest.mark.parametrize("action", ["pause", "resume", "destroy", "verify", "gc"])
def test_route_launches_detached_unit_and_worker_outlives_app(
    config, ledger, target, monkeypatch, action
):
    commands = []

    def launch_command(argv, **kwargs):
        from app_support import ownership_read

        answer = ownership_read(argv, ledger)
        if answer is not None:
            return answer
        commands.append(argv)
        return CompletedProcess(argv, 0, "", "")

    monkeypatch.setenv("COBOX_CONFIG", "/isolated/config.toml")
    monkeypatch.setattr("cobox.core.shell.run", launch_command)
    entered, release = threading.Event(), threading.Event()
    expected = {"gc": {"errors": []}, "destroy": {"instance": "sample", "state": "gone"}}.get(
        action,
        {"deployment": {"instance": "sample", "state": "paused" if action == "pause" else "ready"}},
    )

    def execute(config, ledger, operation):
        entered.set()
        assert release.wait(5)
        if action != "gc":
            ledger.set_deployment_state(
                "sample",
                "gone" if action == "destroy" else "paused" if action == "pause" else "ready",
            )
        return expected

    monkeypatch.setattr(lifecycle, "execute", execute)
    app = create_app(config, ledger, start_reconciler=False)
    with TestClient(app) as client:
        if action == "gc":
            response = client.post("/api/gc")
        elif action == "destroy":
            response = client.delete("/api/deployments/sample")
        else:
            response = client.post(f"/api/deployments/sample/{action}")
        assert response.status_code == 202
        operation = response.json()["operation"]
        assert operation["state"] == "pending"
        assert not entered.is_set()
    assert len(commands) == 1
    command = commands[0]
    assert command[:2] == ["systemd-run", "--user"]
    assert f"--unit={operation['unit_name']}" in command
    assert "--collect" in command
    assert f"--property=StandardOutput=append:{operation['log_path']}" in command
    assert "--setenv=COBOX_CONFIG=/isolated/config.toml" in command
    assert command[-2:] == ["_lifecycle", operation["id"]]
    with ThreadPoolExecutor() as executor:
        worker = executor.submit(lifecycle.run, operation["id"], config=config, ledger=ledger)
        try:
            assert entered.wait(5)
            # A daemon recreated around the ledger has no ownership of the worker.
            restarted = create_app(config, ledger, start_reconciler=False)
            with TestClient(restarted) as client:
                assert client.get(f"/api/operations/{operation['id']}").json()["state"] == "running"
                assert lifecycle.run(operation["id"], config=config, ledger=ledger) == 1
                release.set()
                assert worker.result(5) == 0
                outcome = client.get(f"/api/operations/{operation['id']}").json()
                assert outcome["state"] == "succeeded" and outcome["result"] == expected
                assert outcome["finished_at"]
        finally:
            release.set()
    assert lifecycle.run(operation["id"], config=config, ledger=ledger) == 0
    assert len(commands) == 1


def test_concurrent_claims_attach_to_one_unit(config, ledger, target, monkeypatch):
    launched = []
    monkeypatch.setattr(lifecycle, "launch", lambda _config, op: launched.append(op["id"]))
    with ThreadPoolExecutor(2) as executor:
        results = list(
            executor.map(lambda _: lifecycle.schedule(config, ledger, "pause", "sample"), range(2))
        )
    assert results[0]["operation"]["id"] == results[1]["operation"]["id"]
    assert len(launched) == 1
    with pytest.raises(lifecycle.OperationError, match="pause already running"):
        lifecycle.schedule(config, ledger, "destroy", "sample")


@pytest.mark.parametrize("action", ["pause", "demote"])
def test_relief_recovery_relaunches_only_dead_worker(config, ledger, target, monkeypatch, action):
    launched = []
    monkeypatch.setattr(lifecycle, "launch", lambda _config, op: launched.append(op["id"]))
    op = lifecycle.schedule(config, ledger, action, "sample", evidence={"last_used_at": "idle"})[
        "operation"
    ]
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE lifecycle_operation SET created_at=?, state='running'",
            (timestamp(utc_now() - timedelta(minutes=1)),),
        )
    monkeypatch.setattr(lifecycle, "_unit_alive", lambda _: True)
    lifecycle.recover(config, ledger)
    assert launched == [op["id"]]
    monkeypatch.setattr(lifecycle, "_unit_alive", lambda _: False)
    lifecycle.recover(config, ledger)
    assert launched == [op["id"], op["id"]]
    monkeypatch.setattr(lifecycle, "execute", lambda *_: {"changed": True})
    assert lifecycle.run(op["id"], config=config, ledger=ledger) == 0
    lifecycle.recover(config, ledger)
    assert len(launched) == 2
    events = [e for e in ledger.list_events() if e.kind.startswith(f"admission.{action}_")]
    assert {e.kind for e in events} == {
        f"admission.{action}_requested",
        f"admission.{action}_succeeded",
    }
    assert all(json.loads(e.message)["operation_id"] == op["id"] for e in events)


def test_worker_error_is_durable_and_retryable(config, ledger, target, monkeypatch):
    monkeypatch.setattr(lifecycle, "launch", lambda *_a, **_k: None)
    op = lifecycle.schedule(config, ledger, "verify", "sample")["operation"]

    def fail(*_):
        raise RuntimeError("verification refused")

    monkeypatch.setattr(lifecycle, "execute", fail)
    assert lifecycle.run(op["id"], config=config, ledger=ledger) == 1
    assert lifecycle.get(ledger, op["id"])["error"] == "verification refused"
    retry = lifecycle.schedule(config, ledger, "verify", "sample")["operation"]
    assert retry["id"] != op["id"]


def test_missing_unit_resolves_user_operation_and_recovers_pending_launch(
    config, ledger, target, monkeypatch
):
    launched = []
    monkeypatch.setattr(lifecycle, "launch", lambda _config, op: launched.append(op["id"]))
    monkeypatch.setattr(lifecycle, "_unit_alive", lambda _: False)
    op = lifecycle.schedule(config, ledger, "pause", "sample")["operation"]
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE lifecycle_operation SET created_at=?",
            (timestamp(utc_now() - timedelta(minutes=1)),),
        )
    lifecycle.recover(config, ledger)
    assert launched == [op["id"], op["id"]]
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE lifecycle_operation SET state='running'")
    lifecycle.recover(config, ledger)
    assert lifecycle.get(ledger, op["id"])["state"] == "failed"
    assert "interrupted" in lifecycle.get(ledger, op["id"])["error"]


@pytest.mark.parametrize("action", ["destroy", "verify"])
def test_gc_and_direct_calls_cannot_enter_another_lifecycle_worker(config, ledger, target, action):
    import fcntl

    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner

    provisioner = Provisioner(config, ledger, Discovery(config))
    locks = config.state_dir / "pause-locks"
    locks.mkdir(exist_ok=True)
    # Another worker owns an independent file description, even on the same thread.
    with (
        (locks / "sample").open("a") as lock,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(lifecycle.OperationError, match="already running"):
            if action == "destroy":
                provisioner.destroy("sample")
            else:
                provisioner.verify_fixture("sample")


def test_discard_route_refuses_teardown_during_lifecycle_work(config, ledger, target, monkeypatch):
    from cobox.fixtures.manager import FixtureManager
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner

    monkeypatch.setattr(
        FixtureManager,
        "discard",
        lambda _self, _fixture_id: Provisioner(config, ledger, Discovery(config)).destroy("sample"),
    )
    app = create_app(config, ledger, start_reconciler=False)
    with lifecycle.deployment_lock(config, "sample"), TestClient(app) as client:
        response = client.post("/api/fixtures/any/discard")
    assert response.status_code == 400
    assert "already running" in response.json()["detail"]


def test_recovered_worker_can_enter_immediately(config, ledger, target, monkeypatch):
    monkeypatch.setattr(lifecycle, "launch", lambda *_a, **_k: None)
    operation = lifecycle.schedule(config, ledger, "pause", "sample")["operation"]
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE lifecycle_operation SET created_at=?",
            (timestamp(utc_now() - timedelta(minutes=1)),),
        )
    monkeypatch.setattr(lifecycle, "_unit_alive", lambda _: False)
    monkeypatch.setattr(lifecycle, "execute", lambda *_: {"deployment": {"state": "paused"}})

    def launch(config, operation):
        assert lifecycle.run(operation["id"], config=config, ledger=ledger) == 0

    monkeypatch.setattr(lifecycle, "launch", launch)
    lifecycle.recover(config, ledger)
    assert lifecycle.get(ledger, operation["id"])["state"] == "succeeded"
