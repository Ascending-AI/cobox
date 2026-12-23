"""Ownership contracts through external CLI, HTTP, resource fakes and persisted evidence."""

import json
import sqlite3
from contextlib import closing

import pytest

from .test_contract import stable_deployment


def test_version_reports_daemon_identity(cobox):
    assert cobox.request("GET", "/api/version").json()["daemon_id"] == "box"
    assert json.loads(cobox.cli("status", "--json").stdout)["daemon_id"] == "box"


@pytest.mark.parametrize("client", ["cli", "http"])
@pytest.mark.parametrize("legacy", [False, True])
def test_adopt_claims_observed_stack(cobox, client, legacy):
    instance = cobox.register()
    before = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert before["uid"] is None
    databases = cobox.root / "databases.json"
    databases.write_text(json.dumps(dict.fromkeys(before["databases"].values())))
    namespaces = cobox.root / "namespaces"
    namespaces.mkdir(exist_ok=True)
    path = namespaces / before["namespace"]
    path.write_text(json.dumps({"metadata": {"name": before["namespace"], "labels": {}}}))
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at) "
            "VALUES ('observed','tiny','test:fixture','ready','2026-01-01T00:00:00Z')"
        )
        connection.execute(
            "UPDATE deployment SET fixture_id='observed' WHERE instance=?", (instance,)
        )
        if legacy:
            connection.execute(
                "UPDATE deployment SET app_contract=NULL WHERE instance=?", (instance,)
            )
        connection.commit()
    if client == "cli":
        result = json.loads(cobox.cli("adopt", instance, "--json").stdout)
    else:
        result = cobox.request("POST", f"/api/deployments/{instance}/adopt").json()
    assert result["kind"] == "cobox"
    assert len(result["uid"]) == 32
    assert result["fork_created"] is False
    for comment in json.loads(databases.read_text()).values():
        assert json.loads(comment)["cobox"]["deployment"] == result["uid"]
    assert (
        cobox.request("POST", f"/api/deployments/{instance}/adopt").json()["uid"] == result["uid"]
    )
    labels = json.loads(path.read_text())["metadata"]["labels"]
    assert labels["cobox/daemon"] == "box"
    assert labels["cobox/deployment"] == result["uid"]
    marker = json.loads((cobox.root / ".git/cobox-owner.json").read_text())
    assert marker == {
        "daemon": "box",
        "deployment": result["uid"],
        "instance": instance,
        "created": False,
    }
    assert any(
        event["kind"] == "deployment.adopted"
        for event in cobox.request("GET", "/api/events").json()
    )


def test_destroy_unstamped_names_adopt(cobox):
    instance = cobox.register()
    result = cobox.request("DELETE", f"/api/deployments/{instance}", status=409).json()
    assert f"cobox adopt {instance}" in result["detail"]
    output = cobox.cli("destroy", instance, code=1)
    assert f"cobox adopt {instance}" in output.stderr
    assert cobox.request("GET", f"/api/deployments/{instance}").json()["state"] != "gone"


@pytest.mark.parametrize(
    "mark", [None, dict(name="results-store", unit="example-store.service", resource="store")]
)
def test_adopt_refuses_service_marked_database_and_records_reason(cobox, mark):
    instance = cobox.register()
    row = cobox.request("GET", f"/api/deployments/{instance}").json()
    namespaces = cobox.root / "namespaces"
    namespaces.mkdir(exist_ok=True)
    (namespaces / row["namespace"]).write_text(
        json.dumps({"metadata": {"name": row["namespace"], "labels": {}}})
    )
    comments = {name: json.dumps({"service": mark}) for name in row["databases"].values()}
    databases = cobox.root / "databases.json"
    databases.write_text(json.dumps(comments))
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id='observed' WHERE instance=?", (instance,)
        )
        connection.commit()
    refused = cobox.cli("adopt", instance, code=1)
    assert "service mark" in refused.stderr or "service results-store's mark" in refused.stderr
    assert "next: leave it to that service" in refused.stderr
    assert "cobox adopt" not in refused.stderr
    assert json.loads(databases.read_text()) == comments
    assert cobox.request("GET", f"/api/deployments/{instance}").json()["kind"] != "cobox"
    assert any(
        event["kind"] == "ownership.refused" and "leave it to that service" in event["message"]
        for event in cobox.request("GET", "/api/events").json()
    )


def test_borrow_prevents_owner_removal_until_release(cobox):
    artifacts = cobox.state / "fixtures/borrowable"
    artifacts.mkdir(parents=True)
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at,artifacts_dir,owner) "
            "VALUES ('borrowable','tiny','test:fixture','ready','2026-01-01T00:00:00Z',?,'box')",
            (str(artifacts),),
        )
        connection.commit()
    borrow = cobox.request(
        "POST",
        "/api/fixtures/borrowable/borrows",
        status=201,
        json={"borrower": "s123", "ttl_s": 60},
    ).json()
    assert borrow["fixture"]["owner"] == "box"
    assert borrow["expires_at"]
    error = cobox.cli("fixture", "rm", "borrowable", code=1)
    assert "being attached by daemon s123" in error.stderr
    assert artifacts.is_dir()
    cobox.request(
        "DELETE",
        f"/api/fixtures/borrowable/borrows/{borrow['id']}",
        status=409,
        params={"borrower": "s999"},
    )
    cobox.request(
        "DELETE", f"/api/fixtures/borrowable/borrows/{borrow['id']}", params={"borrower": "s123"}
    )
    cobox.cli("fixture", "rm", "borrowable")
    assert not artifacts.exists()
    cobox.request("POST", "/api/fixtures/borrowable/borrows", status=409, json={"borrower": "s123"})
    cobox.request("POST", "/api/fixtures/missing/borrows", status=404, json={"borrower": "s123"})


@pytest.mark.parametrize("state", ["removing-templates:building", "removing-templates:failed"])
def test_fixture_build_recovers_interrupted_template_cleanup(cobox, state):
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at,owner,job_id) "
            "VALUES ('interrupted','tiny','test:fixture',?,'2026-01-01T00:00:00Z','box','lost')",
            (state,),
        )
        connection.commit()
    result = cobox.request(
        "POST",
        "/api/fixtures/build",
        status=201,
        json={
            "recipe": "tiny",
            "rev": "HEAD",
            "source": str(cobox.recipe_source()),
            "owner": "eval-builder",
        },
    ).json()
    assert result["fixture"]["state"] == "building"
    assert result["job"]["state"] == "queued"
    recovered = next(
        row for row in cobox.request("GET", "/api/fixtures").json() if row["id"] == "interrupted"
    )
    assert recovered["state"] == "failed" and "fixture job is missing" in recovered["notes"]


def test_adopt_fixture_clones_then_pause_and_destroy(daemon_factory):
    import hashlib
    import time

    with daemon_factory(allow_qdrant=True) as cobox:
        instance = cobox.register()
        before = cobox.request("GET", f"/api/deployments/{instance}").json()
        namespaces = cobox.root / "namespaces"
        namespaces.mkdir(exist_ok=True)
        path = namespaces / before["namespace"]
        path.write_text(json.dumps({"metadata": {"name": before["namespace"], "labels": {}}}))
        unit = "cobox-observed-supervisor"
        unit_path = cobox.units / f"{unit}.json"
        unit_path.write_text(json.dumps({"pid": 0, "environment": {}}))
        fixture_id = "observed-fixture"
        artifacts = cobox.state / "fixtures" / fixture_id
        artifacts.mkdir(parents=True)
        entry = dict(
            alias_suffix="docs__tenant",
            family="docs",
            spec={},
            config_fingerprint="recorded",
            point_count=1,
            snapshot="docs.snapshot",
            snapshot_sha256="recorded",
            shards=[],
        )
        (artifacts / "qdrant.json").write_text(json.dumps({"version": 1, "collections": [entry]}))
        prefix = "observed_"
        collection = (
            prefix
            + entry["alias_suffix"]
            + "__fx_"
            + hashlib.sha256(fixture_id.encode()).hexdigest()[:16]
        )
        cobox.infrastructure.collections[collection] = {"metadata": {"application": "keep"}}
        databases_path = cobox.root / "databases.json"
        databases_path.write_text(json.dumps(dict.fromkeys(before["databases"].values(), "")))
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,state,created_at,artifacts_dir,owner) "
                "VALUES (?, 'tiny','test:fixture','ready','2026-01-01T00:00:00Z',?,'box')",
                (fixture_id, str(artifacts)),
            )
            connection.execute(
                "UPDATE deployment SET kind='adopted',state='ready',unit_name=?, "
                "fixture_id=?, qdrant=? WHERE instance=?",
                (
                    unit,
                    fixture_id,
                    json.dumps({"alias_prefix": prefix, "collections": []}),
                    instance,
                ),
            )
            connection.commit()
        refusal = cobox.cli("adopt", instance, code=1)
        assert "carries no cobox stamp" in refusal.stderr
        # Its owner removes the unstamped unit; the ledger cannot authorize a stop.
        unit_path.unlink()
        adopted = json.loads(cobox.cli("adopt", instance, "--json").stdout)
        expected = {"daemon": "box", "deployment": adopted["uid"]}
        unit_path.write_text(
            json.dumps(
                {
                    "pid": 0,
                    "active_state": "active",
                    "environment": {
                        "COBOX_DAEMON_ID": "box",
                        "COBOX_DEPLOYMENT_UID": adopted["uid"],
                    },
                }
            )
        )
        assert all(
            json.loads(comment) == {"cobox": expected}
            for comment in json.loads(databases_path.read_text()).values()
        )
        assert cobox.infrastructure.collections[collection]["metadata"] == {
            "application": "keep",
            "cobox": expected,
        }
        # Retrying adoption preserves already stamped clones.
        cobox.cli("adopt", instance)
        for action, state in (("pause", "paused"), ("destroy", "gone")):
            method = "POST" if action == "pause" else "DELETE"
            route = f"/api/deployments/{instance}" + ("/pause" if action == "pause" else "")
            operation = cobox.request(method, route, status=202).json()["operation"]
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                result = cobox.request("GET", f"/api/operations/{operation['id']}").json()
                if result["state"] in {"succeeded", "failed"}:
                    break
                time.sleep(0.05)
            assert result["state"] == "succeeded", result
            assert cobox.request("GET", f"/api/deployments/{instance}").json()["state"] == state
        assert json.loads(unit_path.read_text())["stopped"] is True
        assert collection not in cobox.infrastructure.collections


@pytest.mark.parametrize("proof", ["recorded", "outside", "different_job", "nested_daemon"])
def test_cancel_recorded_job_with_unstamped_unit(cobox, proof):
    import time

    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "eval",
            "owner": "cancel-contract",
            "argv": ["/bin/sleep", "60"],
            "detach": True,
        },
    ).json()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        job = cobox.request("GET", f"/api/jobs/{job['id']}").json()
        if job["state"] == "running":
            break
        time.sleep(0.05)
    assert job["state"] == "running", job
    unit = cobox.units / f"{job['unit_name']}.json"
    recorded = json.loads(unit.read_text())
    original = dict(recorded)
    recorded["environment"] = {}
    if proof != "recorded":
        recorded["command"] = ["/bin/sleep", "60"]
        path = {
            "outside": "/tmp/someone-elses-job.log",
            "different_job": str(cobox.state / "jobs/someone-elses-job.log"),
            "nested_daemon": str(cobox.state / "isolated/jobs/someone-elses-job.log"),
        }[proof]
        recorded["properties"] = {"StandardOutput": f"append:{path}"}
    unit.write_text(json.dumps(recorded))
    refusal = cobox.request("POST", f"/api/jobs/{job['id']}/cancel", status=409).json()
    assert "carries no cobox stamp" in refusal["detail"]
    assert "next:" in refusal["detail"]
    assert not json.loads(unit.read_text()).get("stopped")
    assert cobox.request("GET", f"/api/jobs/{job['id']}").json()["state"] == "running"
    unit.write_text(json.dumps(original))
    cancelled = cobox.request("POST", f"/api/jobs/{job['id']}/cancel").json()
    assert cancelled["state"] == "cancelled"
    assert json.loads(unit.read_text())["stopped"] is True


@pytest.mark.parametrize("action", ["pause", "destroy"])
def test_lifecycle_anchor_refusal_keeps_state_and_unit(cobox, action):
    instance = cobox.register()
    before = cobox.request("GET", f"/api/deployments/{instance}").json()
    namespaces = cobox.root / "namespaces"
    namespaces.mkdir(exist_ok=True)
    namespace = namespaces / before["namespace"]
    namespace.write_text(json.dumps({"metadata": {"labels": {}}}))
    cobox.cli("adopt", instance)
    unit = cobox.units / "recorded-unit.json"
    unit.write_text(json.dumps({"pid": 0, "environment": {}}))
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET state='ready',unit_name='recorded-unit' WHERE instance=?",
            (instance,),
        )
        connection.commit()
    resource = json.loads(namespace.read_text())
    resource["metadata"]["labels"]["cobox/daemon"] = "s999"
    namespace.write_text(json.dumps(resource))
    before = cobox.request("GET", f"/api/deployments/{instance}").json()
    result = cobox.cli(action, instance, code=1)
    assert "owned by daemon s999" in result.stderr
    assert stable_deployment(
        cobox.request("GET", f"/api/deployments/{instance}").json()
    ) == stable_deployment(before)
    assert "stopped" not in json.loads(unit.read_text())
