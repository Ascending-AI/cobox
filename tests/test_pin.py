from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace

import httpx
import pytest
from app_support import create_managed_deployment
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cobox import cli
from cobox.api import create_router
from cobox.core.db import MIGRATIONS, Database, migrate
from cobox.core.ledger import Ledger, LedgerError


@pytest.fixture
def deployment(ledger, tmp_path):
    return create_managed_deployment(
        ledger, "sample", str(tmp_path), "casey", revision="rev", unit_name="cobox-tilt-sample"
    )


@pytest.mark.parametrize("protected", [False, True])
def test_pin_and_unpin_record_actor_time_and_event(ledger, deployment, monkeypatch, protected):
    ledger.config = replace(ledger.config, protected=("sample",) if protected else ())
    monkeypatch.setattr("cobox.core.ledger.timestamp", lambda: "2026-10-02T00:00:00Z")
    pinned = ledger.set_deployment_pin("sample", True, "alex")
    assert pinned.pinned is True
    assert pinned.pin_changed_by == "alex"
    assert pinned.pin_changed_at == "2026-10-02T00:00:00Z"
    assert pinned.owner == "casey" and pinned.protected is protected
    assert ledger.list_deployments()[0]["pinned"] is True
    monkeypatch.setattr("cobox.core.ledger.timestamp", lambda: "2026-10-02T01:00:00Z")
    unpinned = ledger.set_deployment_pin("sample", False, "blair")
    assert unpinned.pinned is False
    assert unpinned.protected is protected
    assert unpinned.pin_changed_by == "blair"
    assert unpinned.pin_changed_at == "2026-10-02T01:00:00Z"
    events = [
        event
        for event in ledger.list_events()
        if event.kind in {"deployment.pinned", "deployment.unpinned"}
    ]
    assert [(event.kind, event.message, event.ts) for event in events] == [
        ("deployment.unpinned", "unpinned by blair", unpinned.pin_changed_at),
        ("deployment.pinned", "pinned by alex", pinned.pin_changed_at),
    ]
    reopened = Ledger(Database(ledger.database.path), config=ledger.config).get_deployment("sample")
    assert reopened == unpinned


@pytest.mark.parametrize("refusal", ["registered", "adopted", "gone"])
def test_pin_refuses_ineligible_deployments_without_writes(ledger, deployment, refusal):
    with ledger.database.transaction() as connection:
        field = "state" if refusal == "gone" else "kind"
        connection.execute(f"UPDATE deployment SET {field}=?", (refusal,))
    before = ledger.get_deployment("sample")
    events = ledger.list_events()
    with pytest.raises(LedgerError, match=f"cannot pin {refusal} deployment"):
        ledger.set_deployment_pin("sample", True, "alex")
    assert ledger.get_deployment("sample") == before
    assert ledger.list_events() == events


def test_pin_requires_existing_deployment_and_actor(ledger, deployment):
    with pytest.raises(LedgerError, match="does not exist"):
        ledger.set_deployment_pin("missing", True, "alex")
    with pytest.raises(LedgerError, match="require an owner"):
        ledger.set_deployment_pin("sample", True, " ")


def test_pin_survives_discovery_and_starting_deploy_update(ledger, deployment):
    ledger.set_deployment_pin("sample", True, "alex")
    observed = ledger.get_deployment("sample").as_dict()
    observed["state"] = "ready"
    ledger.adopt_deployment(observed)
    assert ledger.get_deployment("sample").pinned is True
    ledger.set_deployment_state("sample", "gone")
    fresh = ledger.create_cobox_deployment(
        "sample",
        deployment.checkout_path,
        "blair",
        revision="next",
        unit_name="new-unit",
        deploy_unit_name="deploy-unit",
        app_contract=1,
    )
    assert fresh.pinned is False
    assert fresh.pin_changed_at is None and fresh.pin_changed_by is None
    ledger.set_deployment_pin("sample", True, "alex")
    updated = create_managed_deployment(
        ledger,
        "sample",
        deployment.checkout_path,
        "blair",
        revision="next",
        unit_name="new-unit",
        deploy_unit_name="deploy-unit",
    )
    assert updated.pinned is True and updated.pin_changed_by == "alex"


def test_pin_migration_preserves_existing_ledger(tmp_path):
    path = tmp_path / "old.db"
    migrate(path)
    database = Database(path)
    with database.transaction() as connection:
        connection.execute(
            """INSERT INTO deployment(instance, namespace, release, checkout_path, kind, state,
                   owner, protected, app_host, base_url, created_at)
               VALUES ('sample', 'fake-sample', 'release', '/checkout', 'cobox', 'ready',
                   'casey', 1, 'app', 'http://app', '2026-10-01T00:00:00Z')"""
        )
        connection.execute(
            """INSERT INTO lease(
                   id, deployment_instance, owner, created_at, expires_at, heartbeat_at
               ) VALUES ('lease', 'sample', 'casey', 'now', 'later', 'now')"""
        )
        before = tuple(connection.execute("SELECT * FROM deployment").fetchone())
        lease = tuple(connection.execute("SELECT * FROM lease").fetchone())
    migrate(path)
    with database.transaction() as connection:
        row = connection.execute("SELECT * FROM deployment").fetchone()
        assert tuple(row) == before
        assert (row["pinned"], row["pin_changed_at"], row["pin_changed_by"]) == (0, None, None)
        assert tuple(connection.execute("SELECT * FROM lease").fetchone()) == lease
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        assert connection.execute("PRAGMA user_version").fetchone()[0] == len(MIGRATIONS)
    assert Ledger(database).get_deployment("sample").protected is False
    Ledger(database).set_deployment_pin("sample", True, "alex")
    assert Ledger(Database(path)).get_deployment("sample").pinned is True


@pytest.fixture
def client(config, ledger):
    app = FastAPI()
    app.include_router(create_router(ledger, None, SimpleNamespace(config=config), None, None))
    with TestClient(app) as client:
        yield client


def test_http_pin_unpin_and_deployment_views(client, deployment):
    for action, actor, pinned in [("pin", "alex", True), ("unpin", "blair", False)]:
        response = client.post(f"/api/deployments/sample/{action}", json={"owner": actor})
        assert response.status_code == 200
        item = response.json()
        assert item["pinned"] is pinned and item["pin_changed_by"] == actor
        assert item["pin_changed_at"]
        for url in ("/api/deployments", "/api/deployments/sample"):
            result = client.get(url).json()
            if isinstance(result, list):
                result = result[0]
            assert all(
                result[key] == item[key] for key in ("pinned", "pin_changed_by", "pin_changed_at")
            )


@pytest.mark.parametrize("refusal", ["registered", "adopted", "gone", "missing"])
def test_http_pin_refusals(client, ledger, deployment, refusal):
    if refusal != "missing":
        with ledger.database.transaction() as connection:
            field = "state" if refusal == "gone" else "kind"
            connection.execute(f"UPDATE deployment SET {field}=?", (refusal,))
    instance = "missing" if refusal == "missing" else "sample"
    response = client.post(f"/api/deployments/{instance}/pin", json={"owner": "alex"})
    assert response.status_code == (404 if refusal == "missing" else 409)
    assert refusal in response.json()["detail"]


@pytest.mark.parametrize("body", [{}, {"owner": ""}, {"owner": " "}])
def test_http_pin_requires_actor(client, deployment, body):
    assert client.post("/api/deployments/sample/pin", json=body).status_code in {409, 422}


@pytest.mark.parametrize("action", ["pin", "unpin"])
@pytest.mark.parametrize("as_json", [False, True])
def test_cli_pin_and_unpin(monkeypatch, capsys, action, as_json):
    def transport(request):
        assert request.method == "POST" and request.url.path == f"/api/deployments/sample/{action}"
        assert json.loads(request.content) == {"owner": "alex"}
        return httpx.Response(
            200,
            json={
                "instance": "sample",
                "pinned": action == "pin",
                "pin_changed_by": "alex",
                "pin_changed_at": "2026-10-02T00:00:00Z",
            },
        )

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://test", transport=httpx.MockTransport(transport)),
    )
    assert cli.main([action, "sample", "--owner", "alex", *(["--json"] if as_json else [])]) == 0
    output = capsys.readouterr().out
    if as_json:
        assert json.loads(output)["pinned"] is (action == "pin")
    else:
        assert output.strip() == f"{action}ned sample by alex at 2026-10-02T00:00:00Z"


def test_cli_default_actor_and_pin_refusal(monkeypatch, capsys):
    monkeypatch.setenv("COBOX_OWNER", "agent")
    assert cli.parser().parse_args(["pin", "sample"]).owner == "agent"
    monkeypatch.delenv("COBOX_OWNER")
    monkeypatch.setenv("USER", "casey")
    assert cli.parser().parse_args(["unpin", "sample"]).owner == "casey"
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://test",
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    409, json={"detail": "cannot pin registered deployment 'sample'"}
                )
            ),
        ),
    )
    assert cli.main(["pin", "sample"]) == 1
    assert "cannot pin registered" in capsys.readouterr().err


@pytest.mark.parametrize("as_json", [False, True])
def test_cli_listing_shows_pin_and_actor(ledger, deployment, monkeypatch, capsys, as_json):
    ledger.set_deployment_pin("sample", True, "alex")
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            base_url="http://test",
            transport=httpx.MockTransport(
                lambda request: httpx.Response(200, json=ledger.list_deployments())
            ),
        ),
    )
    assert cli.main(["ls", *(["--json"] if as_json else [])]) == 0
    output = capsys.readouterr().out
    if as_json:
        assert json.loads(output)[0]["pinned"] is True
        assert json.loads(output)[0]["pin_changed_by"] == "alex"
    else:
        assert "PINNED" in output and "alex" in output and "yes" in output
        assert ledger.get_deployment("sample").pin_changed_at in output
