import json
import subprocess
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from cobox.core import units
from cobox.daemon import create_app
from cobox.fixtures.manager import FixtureManager
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import DeploymentHooks, HangarFixtureHooks
from cobox.hangar.provision import Provisioner
from cobox.tower.jobs import JobManager, MachineSnapshot


@pytest.fixture
def client(config, ledger, app_repo, monkeypatch):
    config = replace(config, repository=app_repo, secrets_source=app_repo / "secrets.env")
    (app_repo / "secrets.env").write_text("test secret")
    monkeypatch.setattr(Provisioner, "_fork_checkout", lambda *args: app_repo)
    monkeypatch.setattr(Provisioner, "_remove_fork", lambda *args: None)
    monkeypatch.setattr(Provisioner, "_prepare_checkout", lambda *args: None)
    monkeypatch.setattr("cobox.api.launch", lambda *args: None)
    monkeypatch.setattr("cobox.hangar.lifecycle.launch", lambda *args: None)
    # These API tests inject their own recording failures; fixture stamp backfill
    # has separate coverage and must not add an unrelated competing writer.
    monkeypatch.setattr("cobox.fixtures.manager.backfill_box_stamps", lambda *_args: None)
    jobs = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: MachineSnapshot(
            load1=1,
            cores=4,
            mem_available_bytes=100 * 1024**3,
            pg_client_backends=1,
            pg_max_connections=1000,
            qdrant_resident_bytes=1,
            qdrant_allocated_bytes=1,
            qdrant_memory_limit_bytes=1000,
        ),
    )
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda *args: False)
    app = create_app(
        config,
        ledger,
        Discovery(config),
        jobs,
        Provisioner(config, ledger, Discovery(config)),
        FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()),
        start_reconciler=False,
    )
    with TestClient(app) as client:
        yield client


def test_register_lease_heartbeat_release_forget(client, ledger, app_repo):
    response = client.post(
        "/api/deployments/register",
        json={"instance": "sample", "checkout": str(app_repo), "owner": "owner"},
    )
    assert response.status_code == 201
    row = response.json()
    assert row["databases"] == {"product": "fake_sample", "audit": "audit_sample"}
    assert row["product_db"] == row["databases"]["product"]
    assert row["legacy"] is False
    lease = client.post(
        "/api/deployments/sample/lease", json={"owner": "other", "ttl": "1h"}
    ).json()
    assert (
        client.post(f"/api/leases/{lease['id']}/heartbeat", json={"ttl": "2h"}).status_code == 200
    )
    assert client.post(f"/api/leases/{lease['id']}/release").status_code == 200
    assert client.post("/api/deployments/sample/forget").status_code == 200
    assert client.get("/api/deployments/sample").status_code == 404


@pytest.mark.parametrize("seed_failure", [False, True])
def test_lifespan_starts_with_failed_port_request(
    config, ledger, request, monkeypatch, seed_failure
):
    from cobox.core import port_reservations as ports

    ledger.register_deployment("sample", str(config.state_dir), "owner", supervisor_port=45593)
    with pytest.raises(ValueError, match="unknown port reservation"):
        ports.require(ledger, config, "sample", verify=True)
    ledger.register_deployment("other", str(config.state_dir), "owner", supervisor_port=45594)
    if seed_failure:

        def fail(*args, **kwargs):
            raise RuntimeError("seed unavailable")

        monkeypatch.setattr(ports, "seed", fail)
    client = request.getfixturevalue("client")
    assert client.get("/api/version").status_code == 200
    if seed_failure:
        assert any(
            "seed unavailable" in event.message
            for event in ledger.list_events(kind="ports.reconcile_failed")
        )
    else:
        other = next(row for row in ports._requests(ledger) if row["instance"] == "other")
        assert ports.inspect(ledger.database, other["id"])["state"] == "reserved"


def test_attempt_ids_include_validation_and_domain_refusals(client, ledger, app_repo, monkeypatch):
    from cobox.core import attempts
    from cobox.fixtures.manager import FixtureError

    def unavailable(**_kwargs):
        raise FixtureError("inputs unavailable", evidence={"code": "inputs_unavailable"})

    monkeypatch.setattr(client.app.state.fixture_manager, "schedule_build", unavailable)
    responses = [
        client.post("/api/deployments/register", json={"instance": "missing-checkout"}),
        client.post("/api/deployments/missing/lease", json={"owner": "owner"}),
        client.post("/api/deployments", json={"rev": "missing", "source": "\u0000", "fork": True}),
        client.post("/api/fixtures/build", json={"recipe": "corpus", "rev": "HEAD"}),
        client.post(
            "/api/deployments/register",
            json={
                "instance": "sample",
                "checkout": str(app_repo),
                "owner": "owner",
            },
        ),
    ]
    assert [response.status_code for response in responses] == [422, 409, 409, 409, 201]
    assert responses[3].json()["reason_code"] == "inputs_unavailable"
    attempts.flush(ledger.database)
    ids = []
    for response in responses:
        value = response.json()
        attempt_id = value["attempt_id"]
        assert response.headers["Cobox-Attempt-Id"] == attempt_id
        assert response.headers["Cobox-Time-Receipt"] == value["time_receipt"]
        record = client.get(f"/api/attempts/{attempt_id}").json()
        assert record["finished_at"]
        assert record["time_receipt"].startswith("Time: cobox ")
        assert "so far" not in record["time_receipt"]
        assert record["outcome"] == ("succeeded" if response.status_code == 201 else "refused")
        if response.status_code != 201:
            assert record["reason"] and record["next_command"]
        ids.append(attempt_id)
    assert len(set(ids)) == 5
    client.get("/api/status")
    client.get("/api/deployments")
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM attempt").fetchone()[0] == 5


def test_stopping_daemon_refuses_with_a_record_and_retry_safe_header(client, ledger):
    client.app.state.stopping = True
    response = client.post("/api/jobs", json={"class": "eval", "argv": ["true"]})
    assert response.status_code == 503
    assert response.headers["Cobox-Retry-Safe"] == "1"
    from cobox.core import attempts

    attempts.flush(ledger.database)
    with ledger.database.transaction() as connection:
        row = connection.execute("SELECT * FROM attempt").fetchone()
    assert row["id"] == response.json()["attempt_id"]
    assert row["outcome"] == "refused"
    assert not ledger.list_jobs()
    read = client.post("/api/deployments/missing/provider-check")
    assert read.status_code == 503
    assert "Cobox-Attempt-Id" not in read.headers


def test_register_observes_a_stack_whose_ports_are_already_listening(
    client, app_repo, adapter_overrides
):
    import socket

    from cobox.hangar.app.runtime import in_checkout

    description = in_checkout(app_repo).describe("running").raw
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        description["ports"] = {"web": listener.getsockname()[1]}
        adapter_overrides(describe={"json": description})
        response = client.post(
            "/api/deployments/register",
            json={"instance": "running", "checkout": str(app_repo), "owner": "owner"},
        )
    assert response.status_code == 201
    assert response.json()["ports"] == description["ports"]


@pytest.mark.parametrize("field", ["supervisor_port", "tilt_port"])
def test_register_accepts_supervisor_port_and_legacy_alias(client, tmp_path, field):
    response = client.post(
        "/api/deployments/register",
        json={
            "instance": "legacyreg",
            "checkout": str(tmp_path),
            "owner": "owner",
            field: 43199,
        },
    )
    assert response.status_code == 201, response.text
    row = response.json()
    assert row["supervisor_port"] == 43199
    assert row["tilt_port"] == 43199


def test_pending_deploy_populates_client_compatibility_ports(
    client, app_repo, app_revision, adapter_overrides, monkeypatch
):
    from cobox.hangar.app.runtime import in_checkout

    description = in_checkout(app_repo).describe("sample").raw
    description["ports"] = {"tilt": 43121, "control_plane": 43122}
    adapter_overrides(describe={"json": description})
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    response = client.post(
        "/api/deployments",
        json={
            "instance": "sample",
            "rev": app_revision,
            "source": str(app_repo),
            "fork": True,
            "owner": "owner",
        },
    )
    assert response.status_code == 201, response.text
    row = response.json()["deployment"]
    assert row["tilt_port"] == row["ports"]["tilt"] == 43121
    assert row["control_plane_port"] == row["ports"]["control_plane"] == 43122


@pytest.mark.parametrize("fork", [False, True])
def test_starting_event_omits_an_unknown_fork_path(client, app_repo, app_revision, ledger, fork):
    response = client.post(
        "/api/deployments",
        json={
            "instance": "sample",
            "rev": app_revision,
            "owner": "owner",
            "fork": fork,
            **({"source": str(app_repo)} if fork else {"checkout": str(app_repo)}),
        },
    )
    assert response.status_code == 201, response.text
    event = next(e for e in ledger.list_events() if e.kind == "deployment.starting")
    location = "" if fork else f" in {app_repo}"
    assert event.message == f"provisioning {app_revision}{location} for owner"


def test_pending_fixture_attach_summary_names_new_deployment(
    client, config, ledger, app_repo, app_revision, monkeypatch
):
    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision)
    monkeypatch.setattr(
        "cobox.fixtures.manager.database_existence", lambda *a, **kw: {"source", "audit"}
    )
    response = client.post(
        "/api/deployments",
        json={
            "instance": "sample",
            "rev": app_revision,
            "source": str(app_repo),
            "fork": True,
            "fixture": fixture.id,
            "owner": "owner",
        },
    )
    assert response.status_code == 201, response.text
    result = response.json()
    assert result["action"] == "attach"
    assert result["fixture_drift"]["summary"].startswith(
        f"Attaching fixture {fixture.id} to new deployment sample ("
    )


@pytest.mark.parametrize("use_fixture,dry_run", [(False, False), (True, False), (True, True)])
def test_named_pinned_deploy_has_a_specific_blocker(
    client, config, ledger, managed, app_repo, app_revision, monkeypatch, use_fixture, dry_run
):
    from unittest.mock import Mock

    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(
        fixture_id=fixture.id if use_fixture else None,
        revision="old-revision",
        target_identity=fixture.identity,
        target_migrations_tree=fixture.migrations_tree,
    )
    ledger.set_deployment_pin(row.instance, True, "owner")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET revision='old-revision', checkout_revision='old-revision'"
        )
    before = ledger.get_deployment(row.instance)
    fork = Mock(side_effect=AssertionError("pinned deploy fork"))
    apply = Mock(side_effect=AssertionError("pinned retarget apply"))
    monkeypatch.setattr(Provisioner, "_fork_checkout", fork)
    monkeypatch.setattr("cobox.hangar.app.Adapter.retarget_apply", apply)
    response = client.post(
        "/api/deployments",
        json={
            "instance": row.instance,
            "rev": app_revision,
            "source": str(app_repo),
            "fork": True,
            "owner": "owner",
            "dry_run": dry_run,
            **({"fixture": fixture.id} if use_fixture else {}),
        },
    )
    assert response.status_code == 409, response.text
    blockers = response.json()["detail"]["blockers"]
    assert any(b["code"] == "pinned" and "pinned" in b["reason"] for b in blockers)
    after = ledger.get_deployment(row.instance)
    assert (
        replace(
            after,
            supervisor_state=before.supervisor_state,
            supervisor_reason=before.supervisor_reason,
            supervisor_checked_at=before.supervisor_checked_at,
        )
        == before
    )
    assert not ledger.list_jobs() and not ledger.list_leases()
    fork.assert_not_called()
    apply.assert_not_called()


@pytest.mark.parametrize(
    "route", ["/api/deployments", "/api/fixtures/build", "/api/fixtures/ensure"]
)
@pytest.mark.parametrize("schema", [None, 2])
def test_contract_refusal_uses_blocked_shape_and_has_no_side_effect(
    client, ledger, app_repo, route, schema
):
    from app_support import git

    if schema is None:
        (app_repo / "cobox.yaml").unlink()
    else:
        (app_repo / "cobox.yaml").write_text("schema: 2")
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Unsupported")
    payload = {"rev": "HEAD", "source": str(app_repo), "owner": "owner"}
    payload.update(
        {"fork": True, "instance": "sample"}
        if route == "/api/deployments"
        else {"recipe": "corpus"}
    )
    response = client.post(route, json=payload)
    assert response.status_code == 409
    assert response.json()["detail"]["action"] == "blocked"
    assert ledger.list_jobs() == []
    assert ledger.list_deployments() == []
    assert ledger.list_leases() == []


@pytest.mark.parametrize("dry_run", [False, True])
def test_deploy_preflight_before_worker(client, ledger, app_repo, app_revision, dry_run):
    if dry_run:
        from app_support import seed_fixture

        seed_fixture(ledger.config, ledger, app_revision)
    response = client.post(
        "/api/deployments",
        json={
            "rev": app_revision,
            "source": str(app_repo),
            "owner": "owner",
            "fork": True,
            "instance": "sample",
            "recipe": "corpus" if dry_run else None,
            "dry_run": dry_run,
        },
    )
    assert response.status_code == 201
    if dry_run:
        assert response.json()["dry_run"] is True
        assert ledger.list_deployments() == []
        assert ledger.list_leases() == []
    else:
        assert response.json()["deployment"]["state"] == "starting"
        assert len(ledger.list_leases()) == 1


def test_job_routes_and_status_still_expose_compatibility_fields(client, ledger):
    response = client.post("/api/jobs", json={"class": "eval", "argv": ["true"], "owner": "owner"})
    assert response.status_code == 201
    job = response.json()
    assert job["class"] == "eval"
    assert client.get(f"/api/jobs/{job['id']}").json()["state"] == "queued"
    assert client.post(f"/api/jobs/{job['id']}/cancel").status_code == 200
    status = client.get("/api/status").json()
    assert status["jobs_running"] == status["jobs_slot_holding"]
    assert "orphaned_tilt_proxies" in status
    assert client.get("/api/events").status_code == 200
    assert client.get("/").status_code == 200


def test_legacy_list_lease_destroy_and_forget(client, ledger, app_repo, managed):
    row = managed()
    ledger.mark_legacy(row.instance)
    (app_repo / "cobox.yaml").unlink()
    response = client.get(f"/api/deployments/{row.instance}")
    assert response.json()["legacy"] is True
    assert response.json()["ingress_url"] == row.ingress_url
    lease = client.post(f"/api/deployments/{row.instance}/lease", json={"owner": "owner"})
    assert lease.status_code == 201
    response = client.delete(f"/api/deployments/{row.instance}", params={"force": True})
    assert response.status_code == 409
    assert (
        response.json()["detail"] == f"sample predates cobox.yaml; tear it down from {app_repo} "
        "with the app's own command, then run cobox forget sample"
    )


def test_launch_failure_releases_deploy_lease_and_does_not_schedule_jobs(
    client, ledger, app_repo, app_revision, monkeypatch
):
    from cobox.core import attempts

    def fail(*args):
        raise RuntimeError("worker launch failed")

    monkeypatch.setattr("cobox.api.launch", fail)
    response = client.post(
        "/api/deployments",
        json={
            "rev": app_revision,
            "source": str(app_repo),
            "owner": "owner",
            "fork": True,
            "instance": "failed",
        },
    )
    assert response.status_code == 409 and "worker launch failed" in response.json()["detail"]
    attempts.flush(ledger.database)
    record = client.get(f"/api/attempts/{response.json()['attempt_id']}").json()
    assert record["outcome"] == "failed" and record["reason"] == "worker launch failed"
    assert record["next_command"] == response.json()["next_command"] == "cobox events"
    assert record["finished_at"] and "so far" not in record["time_receipt"]
    assert not ledger.list_leases() and not ledger.list_deployments()
    assert any(event.kind == "lease.released" for event in ledger.list_events())
    assert not ledger.list_jobs()


def test_fixture_listing_detail_receipts_removal_and_gc_routes(
    client, config, ledger, app_revision, monkeypatch
):
    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision)
    assert [item["id"] for item in client.get("/api/fixtures").json()] == [fixture.id]
    assert (
        client.get(f"/api/fixtures/{fixture.id}").json()["template_databases"]
        == fixture.template_databases
    )
    assert client.get(f"/api/fixtures/{fixture.id}/receipts").json() == []
    assert client.get("/api/gc/plan").status_code == 200
    response = client.post("/api/gc", json={"dry_run": True})
    assert response.status_code == 202 and response.json()["operation"]["action"] == "gc"
    dropped = []
    monkeypatch.setattr(
        "cobox.fixtures.manager.drop_template_databases",
        lambda names, **kwargs: dropped.extend(names),
    )
    assert client.delete(f"/api/fixtures/{fixture.id}").status_code == 200
    assert set(dropped) == set(fixture.template_databases.values())
    assert client.get(f"/api/fixtures/{fixture.id}").json()["state"] == "retired"


def test_cancel_refuses_foreign_unit_as_conflict(client, ledger, monkeypatch):
    manager = client.app.state.jobs
    job = manager.submit_job(job_class="other", owner="owner", argv=["sleep", "30"])
    ledger.mark_job_running(job.id)
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(
        "cobox.core.shell.run",
        lambda argv, **kw: subprocess.CompletedProcess(argv, 0, "COBOX_DAEMON_ID=s999", ""),
    )
    response = client.post(f"/api/jobs/{job.id}/cancel")
    assert response.status_code == 409
    assert "owned by daemon s999" in response.json()["detail"]
    assert ledger.get_job(job.id).state == "running"
    assert ledger.list_events(1)[0].kind == "ownership.refused"


@pytest.mark.parametrize("blocker", ["non-owner", "lease", "queued", "launching", "running"])
def test_running_supervisor_cancel_refuses_holders(client, ledger, managed, monkeypatch, blocker):
    deployment = managed()
    manager = client.app.state.jobs
    job = manager.submit_job(
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=deployment.instance,
        detach=True,
        unit_name=deployment.unit_name,
    )
    ledger.mark_job_running(job.id)
    requester = "owner"
    if blocker == "non-owner":
        requester = "other"
        expected = "only deployment owner owner"
    elif blocker == "lease":
        lease = ledger.create_lease(deployment.instance, "other", "1h", None)
        expected = f"lease {lease.id} held by other"
    else:
        other = manager.submit_job(
            job_class="build", owner="owner", argv=["true"], deployment_instance=deployment.instance
        )
        if blocker == "launching":
            ledger.mark_job_launching(other.id)
        elif blocker == "running":
            ledger.mark_job_running(other.id)
        expected = f"{blocker} job {other.id} held by owner"

    cancel_calls = []
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: cancel_calls.append("poll"))
    monkeypatch.setattr(manager, "_stop_job_unit", lambda *_: cancel_calls.append("stop"))
    response = client.post(f"/api/jobs/{job.id}/cancel", params={"requester": requester})
    assert response.status_code == 409, response.text
    assert expected in response.json()["detail"]
    assert f"next: cobox show {deployment.instance}" in response.json()["detail"]
    assert not cancel_calls
    assert ledger.get_job(job.id).state == "running"
    assert ledger.job_stop_reason(job.id) is None
    assert not ledger.list_events(kind="job.cancel_requested")


@pytest.mark.parametrize("requester", ["owner", "other"])
def test_running_supervisor_cancel_refuses_protected(
    client, config, ledger, managed, monkeypatch, requester
):
    deployment = managed()
    manager = client.app.state.jobs
    job = manager.submit_job(
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=deployment.instance,
        detach=True,
        unit_name=deployment.unit_name,
    )
    ledger.mark_job_running(job.id)
    protected_config = replace(config, protected=(deployment.instance,))
    ledger.config = protected_config
    manager._config = protected_config

    cancel_calls = []
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: cancel_calls.append("poll"))
    monkeypatch.setattr(manager, "_stop_job_unit", lambda *_: cancel_calls.append("stop"))
    response = client.post(f"/api/jobs/{job.id}/cancel", params={"requester": requester})
    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert "protected" in detail and deployment.owner in detail
    assert f"next: cobox show {deployment.instance}" in detail
    assert not cancel_calls
    assert ledger.get_job(job.id).state == "running"
    assert ledger.job_stop_reason(job.id) is None
    assert not ledger.list_events(kind="job.cancel_requested")


@pytest.mark.parametrize(
    "kind", ["running supervisor", "queued build", "launching build", "ordinary job"]
)
def test_cancel_uses_normal_path(client, ledger, managed, monkeypatch, kind):
    deployment = managed()
    manager = client.app.state.jobs
    job = manager.submit_job(
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=deployment.instance,
        detach=True,
        unit_name=deployment.unit_name if kind != "ordinary job" else None,
    )
    if kind == "launching build":
        ledger.mark_job_launching(job.id)
    elif kind != "queued build":
        ledger.mark_job_running(job.id)
    requester = "owner" if kind == "running supervisor" else "other"
    lease = ledger.create_lease(deployment.instance, "owner", "1h", None)
    commands = []

    def stop(argv, **kwargs):
        assert ledger.job_stop_reason(job.id) == "cancelled by request"
        commands.append(argv)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(manager, "_unit_status", lambda _unit: {"ActiveState": "active"})
    monkeypatch.setattr(units, "check_stop", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(units.shell, "run", stop)
    response = client.post(f"/api/jobs/{job.id}/cancel", params={"requester": requester})
    assert response.status_code == 200, response.text
    assert (response.json()["state"], response.json()["error"]) == (
        "cancelled",
        "cancelled by request",
    )
    expected_commands = (
        [] if kind == "queued build" else [["systemctl", "--user", "stop", job.unit_name]]
    )
    assert commands == expected_commands
    assert ledger.get_lease(lease.id).released_at is None
    assert bool(ledger.get_deployment(deployment.instance).supervisor_lost_at) == (
        kind == "running supervisor"
    )
    event = ledger.list_events(kind="job.cancel_requested")[0]
    assert event.subject == job.id and json.loads(event.message) == {"requester": requester}


def test_cancel_and_destroy_record_requester(client, ledger, managed, monkeypatch):
    monkeypatch.setenv("COBOX_OWNER", "default-requester")
    job = client.app.state.jobs.submit_job(job_class="build", owner="owner", argv=["true"])
    assert client.post(f"/api/jobs/{job.id}/cancel").status_code == 200
    event = ledger.list_events(kind="job.cancel_requested")[0]
    assert event.subject == job.id
    assert json.loads(event.message) == {"requester": "default-requester"}

    deployment = managed()
    destroyed = client.delete(
        f"/api/deployments/{deployment.instance}", params={"requester": "explicit-requester"}
    )
    assert destroyed.status_code == 202, destroyed.text
    event = ledger.list_events(kind="deployment.destroy_requested")[0]
    assert event.subject == deployment.instance
    assert json.loads(event.message) == {"requester": "explicit-requester"}


@pytest.mark.parametrize("with_fixture", [False, True])
def test_named_degraded_deploy_reaches_same_revision_retarget(
    client, config, ledger, managed, app_repo, app_revision, monkeypatch, with_fixture
):
    from app_support import seed_fixture

    (app_repo / ".git" / "info" / "exclude").write_text("secrets.env\n")
    fixture = seed_fixture(config, ledger, app_revision) if with_fixture else None
    row = managed(fixture_id=fixture.id if fixture else None)
    ledger.note_adapter_unknown(row.instance, "lost apply", source="retarget apply")
    ledger.set_deployment_state(row.instance, "degraded", notes="retarget interrupted")
    selected = []

    def schedule(worker, instance, **options):
        selected.append((instance, options))
        return {"deployment": ledger.get_deployment(instance).as_dict(), "action": "retarget"}

    monkeypatch.setattr("cobox.hangar.retarget.schedule_retarget", schedule)
    payload = dict(rev=app_revision, source=str(app_repo), instance=row.instance, fork=True)
    if fixture:
        payload["fixture"] = fixture.id
    response = client.post("/api/deployments", json=payload)
    assert response.status_code == 201, response.text
    assert response.json()["action"] == "retarget"
    assert selected[0][0] == row.instance
    assert selected[0][1]["revision"] == app_revision and selected[0][1]["named"] is True


@pytest.mark.parametrize("state", ["ready", "paused"])
def test_named_no_fixture_shares_ready_and_refuses_incomplete_pause(
    client, ledger, managed, app_repo, app_revision, monkeypatch, state
):
    from unittest.mock import Mock

    (app_repo / ".git" / "info" / "exclude").write_text("secrets.env\n")
    row = managed()
    ledger.set_deployment_state(row.instance, state)
    schedule = Mock(side_effect=AssertionError("same-target deploy tried retargeting"))
    monkeypatch.setattr("cobox.hangar.retarget.schedule_retarget", schedule)
    response = client.post(
        "/api/deployments",
        json=dict(rev=app_revision, source=str(app_repo), instance=row.instance, fork=True),
    )
    if state == "ready":
        assert response.status_code == 201, response.text
        assert response.json()["action"] == "share"
        assert response.json()["deployment"]["uid"] == row.uid
    else:
        assert response.status_code == 409, response.text
        assert response.json()["detail"]["blockers"][0]["code"] == "state"
    schedule.assert_not_called()


def test_named_checkout_existing_preserves_already_exists_error(
    client, ledger, managed, app_repo, app_revision, monkeypatch
):
    from unittest.mock import Mock

    row = managed()
    choose = Mock(side_effect=AssertionError("named checkout tried reuse"))
    monkeypatch.setattr(Provisioner, "choose_deployment", choose)
    response = client.post(
        "/api/deployments",
        json=dict(rev=app_revision, checkout=str(app_repo), instance=row.instance),
    )
    assert response.status_code == 409, response.text
    assert response.json()["detail"] == (
        f"deployment {row.instance!r} already exists; next: cobox destroy {row.instance}"
    )
    choose.assert_not_called()
    assert not ledger.list_jobs() and not ledger.list_leases()


@pytest.mark.parametrize("with_fixture,dry_run", [(False, False), (True, False), (True, True)])
def test_named_retarget_refusal_reports_candidate_reason(
    client, config, ledger, managed, app_repo, app_revision, monkeypatch, with_fixture, dry_run
):
    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision) if with_fixture else None
    row = managed(fixture_id=fixture.id if fixture else None)
    ledger.note_adapter_unknown(row.instance, "ready unanswered", source="ready")
    ledger.note_adapter_unknown(row.instance, "lost apply", source="retarget apply")
    ledger.set_deployment_state(row.instance, "degraded", notes="retarget interrupted")
    before = ledger.get_deployment(row.instance)
    response = client.post(
        "/api/deployments",
        json=dict(
            rev=app_revision,
            source=str(app_repo),
            instance=row.instance,
            fork=True,
            dry_run=dry_run,
            **({"fixture": fixture.id} if fixture else {}),
        ),
    )
    assert response.status_code == 409, response.text
    blocker = response.json()["detail"]["blockers"][0]
    assert blocker["code"] == "adapter_unknown"
    assert blocker["reason"] == (
        f"deployment {row.instance!r} cannot be retargeted: adapter_unknown: "
        f"deployment adapter state is unknown; inspect with cobox show {row.instance}"
    )
    after = ledger.get_deployment(row.instance)
    assert after.supervisor_state == "attached"
    assert (
        replace(
            after,
            supervisor_state=before.supervisor_state,
            supervisor_reason=before.supervisor_reason,
            supervisor_checked_at=before.supervisor_checked_at,
        )
        == before
    )
    assert not ledger.list_jobs() and not ledger.list_leases()


@pytest.mark.parametrize("point", ["begin", "project", "finish", "get", "responded", "identity"])
def test_recording_failure_preserves_success_response_and_work(
    client, ledger, app_repo, monkeypatch, point
):
    from cobox.core import attempts

    failures = []

    def fail(*_args, **_kwargs):
        failures.append(True)
        raise RuntimeError("recording unavailable")

    with monkeypatch.context() as broken:
        if point == "begin":
            with ledger.database.transaction() as connection:
                connection.execute(
                    "CREATE TRIGGER fail_begin BEFORE INSERT ON attempt "
                    "BEGIN SELECT RAISE(FAIL, 'recording unavailable'); END"
                )
        elif point == "identity":
            broken.setattr("cobox.attempts.daemon_leases.process_start", fail)
        elif point == "responded":
            broken.setattr(attempts, "bind_work", fail)
        else:
            broken.setattr(
                "cobox.attempts.project" if point == "project" else f"cobox.core.attempts.{point}",
                fail,
            )
        response = client.post(
            "/api/deployments/register",
            json={
                "instance": "sample",
                "checkout": str(app_repo),
                "owner": "owner",
            },
        )
        attempts.flush(ledger.database)
    if point != "begin":
        assert failures
    assert response.status_code == 201, response.text
    assert ledger.get_deployment("sample").owner == "owner"
    assert response.json()["instance"] == "sample"
    assert response.json()["attempt_id"] == response.headers["Cobox-Attempt-Id"]
    if point == "project":
        record = attempts.get(ledger.database, response.json()["attempt_id"])
        assert record["outcome"] == "succeeded"


@pytest.mark.parametrize("point", ["failure", "get", "finish"])
def test_recording_failure_preserves_refusal(client, monkeypatch, point):
    from cobox.core import attempts

    failures = []

    def fail(*_args, **_kwargs):
        failures.append(True)
        raise RuntimeError("recording unavailable")

    monkeypatch.setattr(
        "cobox.attempts.failure" if point == "failure" else f"cobox.core.attempts.{point}", fail
    )
    response = client.post("/api/jobs", json={"class": "invalid", "argv": ["true"]})
    attempts.flush(client.app.state.ledger.database)
    assert failures
    assert response.status_code == 409
    assert response.json()["attempt_id"] == response.headers["Cobox-Attempt-Id"]
    assert response.json()["detail"] == "class must be one of build, ingest, eval, other"


def test_early_refusal_and_retry_share_canonical_deploy_target(
    client, ledger, app_repo, app_revision, monkeypatch
):
    from cobox.core import attempts

    monkeypatch.setattr("cobox.attempts.REV_PARSE_TIMEOUT", 5)
    request = dict(rev="HEAD", instance="sample", source=str(app_repo), owner="owner", fork=True)
    client.app.state.stopping = True
    refused = client.post("/api/deployments", json=request)
    client.app.state.stopping = False
    accepted = client.post("/api/deployments", json=request | {"rev": app_revision})
    assert refused.status_code == 503 and accepted.status_code == 201
    attempts.flush(ledger.database)
    first = attempts.get(ledger.database, refused.json()["attempt_id"])
    second = attempts.get(ledger.database, accepted.json()["attempt_id"])
    assert first["requested_revision"] == "HEAD" and first["target_revision"] == app_revision
    assert first["target"] == second["target"]
    with ledger.database.transaction() as connection:
        groups = dict(connection.execute("SELECT attempt_id, request_id FROM request_attempt"))
    assert groups[first["id"]] == groups[second["id"]]


def test_unhandled_error_keeps_accepted_job_open_until_its_outcome(client, ledger, monkeypatch):
    from cobox.attempts import recover
    from cobox.core import attempts

    submit = client.app.state.jobs.submit_job

    def submit_then_raise(**kwargs):
        submit(**kwargs)
        raise RuntimeError("response failed after acceptance")

    monkeypatch.setattr(client.app.state.jobs, "submit_job", submit_then_raise)
    response = client.post("/api/jobs", json={"class": "other", "argv": ["true"]})
    assert response.status_code == 500
    assert response.json()["next_command"] == "cobox status"
    attempt_id = response.json()["attempt_id"]
    assert attempts.get(ledger.database, attempt_id)["finished_at"] is None
    job = ledger.list_jobs()[0]
    ledger.finish_job(job.id, "succeeded", exit_code=0)
    # A busy recorder retries without changing the accepted job's outcome.
    import time

    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        recover(ledger)
        if attempts.get(ledger.database, attempt_id)["outcome"] == "succeeded":
            break
        time.sleep(0.01)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, attempt_id)["outcome"] == "succeeded"


def test_lease_heartbeats_do_not_create_attempts(client, ledger, app_repo):
    row = ledger.register_deployment("sample", str(app_repo), "owner")
    lease = ledger.create_lease(row.instance, "owner", "1h")
    for _ in range(3):
        response = client.post(f"/api/leases/{lease.id}/heartbeat")
        assert response.status_code == 200 and "Cobox-Attempt-Id" not in response.headers
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM attempt").fetchone()[0] == 0


def test_attempt_next_commands_parse_with_the_cli(client, ledger, managed, monkeypatch):
    from command_support import assert_commands_parse

    from cobox.attempts import recover

    managed()
    calls = [
        ("/api/jobs", {"class": "missing", "argv": ["true"]}),
        ("/api/jobs", {"class": "other", "argv": ["false"]}),
        ("/api/jobs", {"class": "other"}),
        ("/api/deployments/missing/lease", {"owner": "owner"}),
        ("/api/deployments/sample/pin", {"owner": ""}),
        ("/api/fixtures/ensure", {"recipe": "missing", "rev": "missing"}),
    ]
    for route, body in calls:
        client.post(route, json=body)
    for job in ledger.list_jobs():
        ledger.finish_job(job.id, "failed", exit_code=7)
    recover(ledger)

    def unhandled(**_kwargs):
        raise RuntimeError("handler failed before accepting work")

    monkeypatch.setattr(client.app.state.jobs, "submit_job", unhandled)
    response = client.post("/api/jobs", json={"class": "other", "argv": ["true"]})
    assert response.status_code == 500 and response.json()["next_command"] == "cobox status"
    from cobox.core import attempts

    attempts.flush(ledger.database)
    with ledger.database.transaction() as connection:
        commands = [
            row[0]
            for row in connection.execute(
                "SELECT next_command FROM attempt WHERE next_command IS NOT NULL"
            )
        ]
    assert any(command.startswith("cobox job show ") for command in commands)
    assert commands
    for command in commands:
        assert_commands_parse(command)


@pytest.mark.parametrize("raise_after", [False, True])
def test_failed_job_link_does_not_fail_submission_or_finish_running_work(
    client, ledger, monkeypatch, raise_after
):
    from cobox.core import attempts

    with ledger.database.transaction() as connection:
        connection.execute(
            "CREATE TRIGGER fail_link BEFORE INSERT ON attempt_job "
            "BEGIN SELECT RAISE(FAIL, 'recording unavailable'); END"
        )
    if raise_after:
        submit = client.app.state.jobs.submit_job

        def submit_then_raise(**kwargs):
            submit(**kwargs)
            raise RuntimeError("handler failed after accepting work")

        monkeypatch.setattr(client.app.state.jobs, "submit_job", submit_then_raise)
    response = client.post("/api/jobs", json={"class": "other", "argv": ["true"]})
    assert response.status_code == (500 if raise_after else 201)
    assert len(ledger.list_jobs()) == 1 and ledger.list_jobs()[0].state == "queued"
    assert attempts.get(ledger.database, response.json()["attempt_id"])["finished_at"] is None


def test_early_refusal_bounds_revision_lookup(client, ledger, app_repo, monkeypatch):
    import subprocess

    from cobox.core import attempts

    lookups = []
    run = subprocess.run

    def unavailable_revision(argv, **kwargs):
        if argv[0] == "git" and "rev-parse" in argv:
            lookups.append(kwargs["timeout"])
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        return run(argv, **kwargs)

    monkeypatch.setattr("cobox.attempts.subprocess.run", unavailable_revision)
    client.app.state.stopping = True
    response = client.post(
        "/api/deployments",
        json={
            "rev": "HEAD",
            "source": str(app_repo),
            "fork": True,
        },
    )
    assert lookups == [0.05]
    assert response.status_code == 503
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, response.json()["attempt_id"])
    assert record["requested_revision"] == "HEAD" and record["outcome"] == "refused"
    assert record["target_revision"] == "HEAD"


@pytest.mark.serial
def test_recording_contention_never_delays_call_and_get_flushes_queued_attempt(
    client, ledger, app_repo, monkeypatch
):
    import time
    from concurrent.futures import ThreadPoolExecutor

    from cobox.core import attempts

    deployment = ledger.register_deployment("sample", str(app_repo), "owner")
    lease = ledger.create_lease(deployment.instance, "owner", "1h")
    monkeypatch.setattr(ledger, "create_lease", lambda *_a, **_kw: lease)
    with ThreadPoolExecutor() as pool:
        with ledger.database.transaction() as locked:
            locked.execute("BEGIN IMMEDIATE")
            started = time.monotonic()
            response = client.post("/api/deployments/sample/lease", json={"owner": "owner"})
            assert response.status_code == 201
            assert time.monotonic() - started < 1
            assert response.json()["time_receipt"] == "Time: pending; attempt recording is queued"
            attempt_id = response.json()["attempt_id"]
            read = pool.submit(client.get, f"/api/attempts/{attempt_id}")
            assert not attempts.flush(ledger.database, timeout=0.02)
        result = read.result(timeout=3)
    assert result.status_code == 200
    record = result.json()
    assert record["outcome"] == "succeeded" and record["finished_at"]
    assert "so far" not in record["time_receipt"]


def test_concurrent_recording_keeps_every_attempt_and_true_final_outcome(client, ledger, app_repo):
    from concurrent.futures import ThreadPoolExecutor

    from cobox.core import attempts

    ledger.register_deployment("sample", str(app_repo), "owner")

    def call(index):
        if index % 3 == 0:
            response = client.post("/api/jobs", json={"class": "invalid", "argv": ["true"]})
            assert response.status_code == 409
            return response.json()["attempt_id"], "refused"
        response = client.post("/api/deployments/sample/lease", json={"owner": str(index)})
        assert response.status_code == 201
        return response.json()["attempt_id"], "succeeded"

    with ThreadPoolExecutor(max_workers=4) as pool:
        calls = dict(pool.map(call, range(150)))
    assert len(calls) == 150
    assert attempts.flush(ledger.database, timeout=5)
    with ledger.database.transaction() as connection:
        rows = connection.execute(
            "SELECT id, outcome, finished_at, timing_complete FROM attempt"
        ).fetchall()
    assert len(rows) == 150
    for row in rows:
        assert row["outcome"] == calls[row["id"]] and row["finished_at"] and row["timing_complete"]


def test_get_attempt_returns_recorded_state_when_settlement_is_locked(client, ledger, monkeypatch):
    import sqlite3

    from test_attempts import begin

    begin(ledger.database)

    def locked(*_args):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr("cobox.api.settle", locked)
    response = client.get("/api/attempts/attempt")
    assert response.status_code == 200 and response.json()["outcome"] is None


def test_get_attempt_returns_saved_record_when_writer_stays_blocked(client, ledger, monkeypatch):
    import threading

    from test_attempts import begin

    from cobox.core import attempts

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
            response = client.get("/api/attempts/attempt")
        assert response.status_code == 200 and response.json() == saved
        assert waits == [1]
        assert not flush(ledger.database, timeout=0)
    finally:
        release.set()
    assert attempts.flush(ledger.database, timeout=2)


@pytest.mark.parametrize("known", [False, True])
def test_shutdown_rejects_uncounted_heartbeats(client, ledger, app_repo, known):
    lease_id = "missing"
    if known:
        ledger.register_deployment("sample", str(app_repo), "owner")
        lease_id = ledger.create_lease("sample", "owner", "1h").id
    client.app.state.stopping = True
    response = client.post(f"/api/leases/{lease_id}/heartbeat")
    assert response.status_code == 503 and response.headers["Cobox-Retry-Safe"] == "1"
    assert "Cobox-Attempt-Id" not in response.headers
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM attempt").fetchone()[0] == 0


def test_deploy_identity_resolution_runs_off_event_loop(client, app_repo, monkeypatch):
    import asyncio

    def resolve(instance):
        with pytest.raises(RuntimeError, match="no running event loop"):
            asyncio.get_running_loop()
        return instance

    monkeypatch.setattr(client.app.state.ledger, "resolve_instance", resolve)
    response = client.post(
        "/api/deployments",
        json={"instance": "sample", "rev": "HEAD", "source": str(app_repo), "fork": True},
    )
    assert response.status_code == 201


def test_shutdown_deployment_lease_is_a_counted_refusal(client, ledger):
    from cobox.core import attempts

    client.app.state.stopping = True
    response = client.post("/api/deployments/missing/lease", json={"owner": "owner"})
    assert response.status_code == 503 and response.json()["attempt_id"]
    client.app.state.stopping = False
    attempts.flush(ledger.database)
    record = client.get(f"/api/attempts/{response.json()['attempt_id']}").json()
    assert record["outcome"] == "refused" and record["finished_at"]


def test_response_receipt_reads_only_in_background_writer(client, ledger, app_repo, monkeypatch):
    from cobox.core import attempts

    get = attempts.get
    readers = []

    def inspect_reader(*args, **kwargs):
        readers.append(attempts.WRITING.get())
        return get(*args, **kwargs)

    with monkeypatch.context() as patched:
        patched.setattr(attempts, "get", inspect_reader)
        response = client.post(
            "/api/deployments/register",
            json={"instance": "sample", "checkout": str(app_repo), "owner": "owner"},
        )
        assert response.status_code == 201
        assert response.json()["time_receipt"].startswith("Time: cobox ") or (
            response.json()["time_receipt"] == "Time: pending; attempt recording is queued"
        )
        attempts.flush(ledger.database)
    assert readers and all(readers)
    assert get(ledger.database, response.json()["attempt_id"])["outcome"] == "succeeded"


def test_ordinary_success_and_refusal_always_return_http_receipts(client, ledger, app_repo):
    ledger.register_deployment("sample", str(app_repo), "owner")
    for index in range(200):
        response = client.post("/api/deployments/sample/lease", json={"owner": str(index)})
        assert response.status_code == 201
        assert response.json()["time_receipt"].startswith("Time: cobox ") or (
            response.json()["time_receipt"] == "Time: pending; attempt recording is queued"
        )
        assert response.headers["Cobox-Time-Receipt"] == response.json()["time_receipt"]
    refused = client.post("/api/jobs", json={"class": "invalid", "argv": ["true"]})
    assert refused.status_code == 409
    assert refused.json()["time_receipt"].startswith("Time: cobox ") or (
        refused.json()["time_receipt"] == "Time: pending; attempt recording is queued"
    )
    assert refused.headers["Cobox-Time-Receipt"] == refused.json()["time_receipt"]


def test_accepted_deploy_with_removed_claim_waits_for_worker_final_record(
    client, ledger, app_repo, app_revision, monkeypatch
):
    from cobox.core import attempts

    def worker_removes_claim(_config, payload, unit):
        ledger.fail_unstarted_deployment(payload["instance"], unit)

    monkeypatch.setattr("cobox.api.launch", worker_removes_claim)
    response = client.post(
        "/api/deployments",
        json={
            "rev": app_revision,
            "source": str(app_repo),
            "fork": True,
            "instance": "sample",
            "owner": "owner",
        },
    )
    assert response.status_code == 201
    attempt_id = response.json()["attempt_id"]
    # The worker's final write may arrive after the response callback. Losing
    # its claim cannot turn the accepted response into a successful deployment.
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, attempt_id)["outcome"] is None
    attempts.finish(
        ledger.database,
        attempt_id,
        outcome="failed",
        reason="checkout failed: disk full",
        next_command="cobox events",
    )
    attempts.flush(ledger.database)
    record = client.get(f"/api/attempts/{attempt_id}").json()
    assert record["outcome"] == "failed" and record["reason"] == "checkout failed: disk full"


def test_get_attempt_reports_stalled_recording_before_unknown_id(client, ledger):
    from cobox.core import attempts

    with ledger.database.transaction() as locked:
        locked.execute("BEGIN IMMEDIATE")
        response = client.post("/api/jobs", json={"class": "invalid", "argv": ["true"]})
        attempt_id = response.json()["attempt_id"]
        stalled = client.get(f"/api/attempts/{attempt_id}")
        assert stalled.status_code == 503
        assert "recording is queued; retry GET /api/attempts/" in stalled.json()["detail"]
    assert attempts.flush(ledger.database, timeout=2)
    assert client.get(f"/api/attempts/{attempt_id}").status_code == 200
    assert client.get("/api/attempts/missing").status_code == 404


def test_improvement_targets_are_read_only_and_require_explicit_windows(
    client, ledger, monkeypatch
):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("improvement reads must not use the ledger writer")

    monkeypatch.setattr(ledger.database, "transaction", forbidden)
    response = client.get(
        "/api/improvement-targets",
        params={
            "start": "2026-10-01T00:00:00Z",
            "end": "2026-10-02T00:00:00Z",
            "claimed": ["guidance:submit_job:reason", "retry:port_collision"],
        },
    )
    assert response.status_code == 200
    result = response.json()
    assert result["schema"] == 1 and result["targets"] == []
    assert result["measure"]["request_count"] == 0
    assert "Cobox-Attempt-Id" not in response.headers
    assert client.get("/api/improvement-targets").status_code == 422
    invalid = client.get("/api/improvement-targets", params={"start": "bad", "end": "bad"})
    assert invalid.status_code == 400
    assert "next:" in invalid.json()["detail"]


@pytest.mark.parametrize(
    "start,end",
    [
        ("0001-01-01T00:00:00+14:00", "2026-10-02T00:00:00Z"),
        ("2026-10-01T00:00:00Z", "9999-12-31T23:59:59-14:00"),
    ],
)
def test_improvement_utc_overflow_returns_400(client, start, end):
    response = client.get("/api/improvement-targets", params=dict(start=start, end=end))
    assert response.status_code == 400 and "next:" in response.json()["detail"]


def test_improvement_computation_runs_off_event_loop(client, monkeypatch):
    import asyncio

    from cobox.core import improvements

    compute = improvements.compute
    calls = []

    def checked(*args, **kwargs):
        with pytest.raises(RuntimeError, match="no running event loop"):
            asyncio.get_running_loop()
        calls.append(True)
        return compute(*args, **kwargs)

    monkeypatch.setattr(improvements, "compute", checked)
    response = client.get(
        "/api/improvement-targets",
        params=dict(start="2026-10-01T00:00:00Z", end="2026-10-02T00:00:00Z"),
    )
    assert response.status_code == 200 and calls == [True]


def shared_claim_payload(config, **values):
    from cobox.core.shared_claims import claim_identity

    payload = (
        dict(
            daemon_id="child",
            local_job_id="local-job",
            generation=0,
            **{"class": "other"},
            owner="isolated:alice",
            argv=["/bin/true"],
            cwd=str(config.state_dir),
        )
        | values
    )
    return claim_identity(
        payload["daemon_id"], payload["local_job_id"], payload["generation"]
    ), payload


@pytest.mark.parametrize("cancel_first", [False, True])
def test_shared_claim_first_decision_is_atomic_and_repeated(client, config, ledger, cancel_first):
    identity, payload = shared_claim_payload(config)
    path = f"/api/jobs/claims/{identity}"
    if cancel_first:
        first = client.post(path + "/cancel", json=payload)
    else:
        first = client.put(path, json=payload)
    assert first.status_code == 200
    assert first.json()["state"] == ("cancelled" if cancel_first else "queued")
    repeated = client.put(path, json=payload)
    assert repeated.status_code == 200 and repeated.json()["id"] == identity
    assert repeated.json()["state"] == first.json()["state"]
    assert repeated.json()["claim_tombstone"] is cancel_first
    ended = client.post(path + "/cancel", json=payload)
    assert ended.status_code == 200 and ended.json()["state"] == "cancelled"
    assert client.put(path, json=payload).json()["state"] == "cancelled"
    assert len([job for job in ledger.list_jobs() if job.id == identity]) == 1
    assert ledger.running_job_counts()["other"] == 0


@pytest.mark.parametrize(
    "field,value",
    [
        ("owner", "isolated:bob"),
        ("class", "build"),
        ("argv", ["false"]),
        ("cwd", "/elsewhere"),
        ("daemon_id", "other-daemon"),
        ("generation", 1),
        ("local_job_id", "different-job"),
    ],
)
@pytest.mark.parametrize("cancel_first", [False, True])
def test_shared_claim_rejects_changed_intent_and_owner(client, config, field, value, cancel_first):
    identity, payload = shared_claim_payload(config)
    path = f"/api/jobs/claims/{identity}"
    first = (
        client.post(path + "/cancel", json=payload)
        if cancel_first
        else client.put(path, json=payload)
    )
    assert first.status_code == 200
    for method, suffix in ((client.put, ""), (client.post, "/cancel")):
        rejected = method(path + suffix, json=payload | {field: value})
        assert rejected.status_code == 409
    assert client.get(f"/api/jobs/{identity}").json()["state"] == first.json()["state"]


def test_shared_claim_concurrent_create_cancel(client, config):
    from concurrent.futures import ThreadPoolExecutor

    identity, payload = shared_claim_payload(config)
    path = f"/api/jobs/claims/{identity}"
    with ThreadPoolExecutor(max_workers=2) as pool:
        created = pool.submit(client.put, path, json=payload)
        cancelled = pool.submit(client.post, path + "/cancel", json=payload)
        assert created.result().status_code == 200
        assert cancelled.result().json()["state"] == "cancelled"
    assert client.put(path, json=payload).json()["state"] == "cancelled"


def test_shared_claim_cancel_checks_unit_ownership_at_effect(client, config, ledger, monkeypatch):
    from cobox.core.ownership import NotOwned

    identity, payload = shared_claim_payload(config)
    path = f"/api/jobs/claims/{identity}"
    client.put(path, json=payload)
    ledger.mark_job_running(identity)
    manager = client.app.state.jobs
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    effects = []

    def refuse(job, _reason):
        effects.append(job.id)
        raise NotOwned("unit has another daemon stamp; next: cobox status")

    monkeypatch.setattr(manager, "_stop_job_unit", refuse)
    response = client.post(path + "/cancel", json=payload)
    assert response.status_code == 409 and "another daemon stamp" in response.text
    assert effects == [identity] and ledger.get_job(identity).state == "running"
    response = client.post(path + "/cancel", json=payload | {"owner": "isolated:bob"})
    assert response.status_code == 409
    assert effects == [identity] and ledger.get_job(identity).state == "running"


@pytest.mark.parametrize("state", ["succeeded", "failed", "cancelled"])
def test_shared_claim_replay_and_cancel_leave_ended_row(client, config, ledger, state):
    identity, payload = shared_claim_payload(config)
    path = f"/api/jobs/claims/{identity}"
    assert client.put(path, json=payload).status_code == 200
    ended = ledger.finish_job(identity, state, exit_code=7, error="original final reason").as_dict()
    for method, suffix in ((client.put, ""), (client.post, "/cancel")):
        response = method(path + suffix, json=payload)
        assert response.status_code == 200
        row = response.json()
        for field in ("state", "finished_at", "exit_code", "error", "claim_tombstone"):
            assert row[field] == ended[field]


def test_existing_shared_claim_bypasses_held_admission_lock(client, config, ledger):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    identity, payload = shared_claim_payload(config)
    path = f"/api/jobs/claims/{identity}"
    assert client.put(path, json=payload).status_code == 200
    ledger.mark_job_running(identity)
    held, release = Event(), Event()

    def hold():
        with client.app.state.jobs._lock:
            held.set()
            assert release.wait(5)

    with ThreadPoolExecutor(max_workers=2) as pool:
        holding = pool.submit(hold)
        try:
            assert held.wait(5)
            for method, route in ((client.get, f"/api/jobs/{identity}"), (client.put, path)):
                response = pool.submit(
                    method, route, **({"json": payload} if method == client.put else {})
                ).result(timeout=2)
                assert response.status_code == 200
                assert response.json()["state"] == "running"
            changed = pool.submit(client.put, path, json=payload | {"owner": "isolated:bob"})
            assert changed.result(timeout=2).status_code == 409
        finally:
            release.set()
        holding.result(timeout=5)


def test_concurrent_shared_claim_retries_record_one_bound_attempt(client, config, ledger):
    from concurrent.futures import ThreadPoolExecutor

    from cobox import attempts as recording
    from cobox.core import attempts

    identity, payload = shared_claim_payload(config)
    path = f"/api/jobs/claims/{identity}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        responses = list(pool.map(lambda _: client.put(path, json=payload), range(12)))
    assert all(response.status_code == 200 for response in responses)
    assert len({response.headers["Cobox-Attempt-Id"] for response in responses}) == 1
    assert attempts.flush(ledger.database, 5)
    with ledger.database.transaction() as connection:
        rows = connection.execute("SELECT * FROM attempt").fetchall()
        assert len(rows) == 1
        attempt_id = rows[0]["id"]
        assert rows[0]["finished_at"] is None
        assert [tuple(row) for row in connection.execute("SELECT * FROM attempt_job")] == [
            (attempt_id, identity, "worker")
        ]
        queue = connection.execute(
            "SELECT * FROM attempt_step WHERE attempt_id=? AND name='job.queue'", (attempt_id,)
        ).fetchone()
        assert queue and queue["finished_at"] is None
    ledger.finish_job(identity, "failed", exit_code=7, error="holder failed")
    recording.recover(ledger)
    assert attempts.flush(ledger.database, 5)
    record = attempts.get(ledger.database, attempt_id)
    assert record["outcome"] == "failed" and record["exit_code"] == 7
    assert any(step["name"] == "job.queue" and step["finished_at"] for step in record["steps"])


def test_reconcile_ticks_write_one_shared_attempt(client, config, ledger, tmp_path, monkeypatch):
    from conftest import copy_template_db
    from test_jobs import good_snapshot

    from cobox.core import attempts
    from cobox.core.db import Database
    from cobox.core.ledger import Ledger

    child_config = replace(config, state_dir=tmp_path / "child", daemon_id="c917")
    copy_template_db(child_config.database_path)
    child_ledger = Ledger(Database(child_config.database_path), config=child_config)
    child = JobManager(
        child_ledger,
        child_config,
        hooks=DeploymentHooks(child_ledger),
        snapshot=good_snapshot,
        shared_cobox_url="http://shared:8770",
    )
    child._recovered = True
    monkeypatch.setattr(child, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(child._shared, "renew_lease", lambda **_: None)
    monkeypatch.setattr(
        child._shared, "_send", lambda method, path, **kw: client.request(method, path, **kw)
    )
    job = child.submit_job(job_class="other", owner="alice", argv=["true"])
    for _ in range(12):
        child.tick()
    assert child_ledger.get_job(job.id).state == "queued"
    assert attempts.flush(ledger.database, 5)
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM attempt").fetchone()[0] == 1
    child.cancel(job.id)
    assert child._shared.jobs == {}


def test_ensure_without_revision_or_source_reads_origin_main(
    client, config, ledger, app_repo, app_revision
):
    from app_support import git, seed_fixture

    git(app_repo, "update-ref", "refs/remotes/origin/main", app_revision)
    git(app_repo, "rm", "-q", "cobox.yaml")
    git(app_repo, "commit", "-qm", "The working tree drifts from origin/main")
    fixture = seed_fixture(config, ledger, app_revision)

    response = client.post("/api/fixtures/ensure", json={"recipe": "corpus", "owner": "owner"})

    assert response.status_code == 200, response.json()
    assert response.json()["fixture"]["id"] == fixture.id


def test_fixture_build_check_unavailable_preserves_fresh_next_command_and_single_repro(
    client, config, ledger, app_repo, app_revision, adapter_overrides
):
    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision, fixture_id="api-check-fails")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET inputs=?, inputs_summary=? WHERE id=?",
            ("sha256:fake-inputs", "fake corpus", fixture.id),
        )
    adapter_overrides(**{"fixture check": {"exit_code": 1, "stderr": "boom"}})

    response = client.post(
        "/api/fixtures/build",
        json={"recipe": "corpus", "rev": app_revision, "source": str(app_repo), "owner": "owner"},
    )
    assert response.status_code == 409
    body = response.json()
    assert body["reason_code"] == "fixture_check_unavailable"
    assert body["next_command"].startswith("cobox fixture build ")
    assert body["next_command"].endswith(" --fresh")
    assert body["next_command"] != "cobox events"
    assert body["detail"].count("repro=") == 1
    assert "cobox events" not in body["detail"]
    attempt = client.get(f"/api/attempts/{body['attempt_id']}").json()
    assert attempt["next_command"] == body["next_command"]
    assert not attempt["next_command_fallback"]


def test_api_jobs_demand_freeze_and_fail_fast_oversized(client, ledger):
    ok = client.post(
        "/api/jobs",
        json={
            "class": "other",
            "owner": "alice",
            "argv": ["/bin/true"],
            "demand": {
                "ram_bytes": 512 * 1024**2,
                "cpu_cores": 1.5,
                "store_connections": {"default": 4},
            },
            "background": True,
        },
    )
    assert ok.status_code == 201
    body = ok.json()
    assert body["demand"] == {
        "ram_bytes": 512 * 1024**2,
        "cpu_cores": 1.5,
        "store_connections": {"default": 4},
    }
    assert body["demand_source"] == "explicit"
    assert body["priority"] == "background"

    # Oversized explicit demand fails fast with HTTP 400 and never enqueues a job.
    before_count = len(ledger.list_jobs())
    too_big_ram = client.post(
        "/api/jobs",
        json={
            "class": "other",
            "owner": "alice",
            "argv": ["/bin/true"],
            "demand": {"ram_bytes": 1024**5, "cpu_cores": 1.0},
        },
    )
    assert too_big_ram.status_code == 400
    assert "ram_bytes" in too_big_ram.json()["detail"]
    assert "next:" in too_big_ram.json()["detail"]
    assert len(ledger.list_jobs()) == before_count

    too_big_cpu = client.post(
        "/api/jobs",
        json={
            "class": "other",
            "owner": "alice",
            "argv": ["/bin/true"],
            "demand": {"ram_bytes": 256 * 1024**2, "cpu_cores": 10_000_000.0},
        },
    )
    assert too_big_cpu.status_code == 400
    assert "cpu_cores" in too_big_cpu.json()["detail"]
    assert "next:" in too_big_cpu.json()["detail"]
    assert len(ledger.list_jobs()) == before_count


def test_api_deploy_and_fixture_build_fail_fast_on_oversized_demand(
    client, ledger, app_repo, app_revision
):
    deploy_resp = client.post(
        "/api/deployments",
        json={
            "rev": app_revision,
            "source": str(app_repo),
            "fork": True,
            "demand": {"ram_bytes": 1024**5, "cpu_cores": 1.0},
        },
    )
    assert deploy_resp.status_code == 400
    assert "next:" in deploy_resp.json()["detail"]
    assert ledger.list_deployments() == []

    fixture_resp = client.post(
        "/api/fixtures/build",
        json={
            "recipe": "corpus",
            "rev": app_revision,
            "source": str(app_repo),
            "demand": {"ram_bytes": 1024**5, "cpu_cores": 1.0},
        },
    )
    assert fixture_resp.status_code == 400
    assert "next:" in fixture_resp.json()["detail"]
    assert ledger.list_jobs() == []


def test_api_daemon_lease_persists_claim_observed(client, ledger):
    resp = client.put(
        "/api/daemons/d123/lease",
        json={
            "incarnation": "inc-1",
            "pid": 1234,
            "process_start": "5678",
            "boot_id": "boot-1",
            "state_dir": "/tmp/iso",
            "claim_observed": {
                "claim-abc": {
                    "mem_current_bytes": 104857600,
                    "observed_at": "2026-12-14T00:00:00Z",
                }
            },
        },
    )
    assert resp.status_code == 200
    with ledger.database.transaction() as connection:
        rows = connection.execute(
            "SELECT daemon_id, claim_identity, mem_current_bytes, observed_at "
            "FROM shared_claim_observed"
        ).fetchall()
    assert [tuple(r) for r in rows] == [("d123", "claim-abc", 104857600, "2026-12-14T00:00:00Z")]

    # Renewing with empty claim_observed clears finished claims for that daemon.
    cleared = client.put(
        "/api/daemons/d123/lease",
        json={
            "incarnation": "inc-1",
            "pid": 1234,
            "process_start": "5678",
            "boot_id": "boot-1",
            "state_dir": "/tmp/iso",
            "claim_observed": {},
        },
    )
    assert cleared.status_code == 200
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM shared_claim_observed").fetchone()[0] == 0

    # Malformed or naive observed_at timestamps are rejected with HTTP 400.
    for bad_ts in ("not-a-timestamp", "2026-12-14T00:00:00", " 2026-12-14T00:00:00Z "):
        bad = client.put(
            "/api/daemons/d123/lease",
            json={
                "incarnation": "inc-1",
                "pid": 1234,
                "process_start": "5678",
                "boot_id": "boot-1",
                "state_dir": "/tmp/iso",
                "claim_observed": {
                    "claim-abc": {
                        "mem_current_bytes": 1024,
                        "observed_at": bad_ts,
                    }
                },
            },
        )
        assert bad.status_code == 400, (bad_ts, bad.text)
