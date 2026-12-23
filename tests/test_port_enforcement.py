"""Effect fences must refuse before a worker, stamp or start can run."""

import json

import pytest
from app_support import create_managed_deployment
from test_api import client as client
from test_jobs import fake_systemd as fake_systemd
from test_jobs import good_snapshot

from cobox.core import ownership
from cobox.core import port_reservations as ports
from cobox.core.ports import PortRefused
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower.jobs import JobManager


def test_launch_checks_reservation_before_creating_unit(config, ledger, fake_systemd):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    create_managed_deployment(
        ledger, "sample", str(config.state_dir), "owner", revision="rev", unit_name="start-unit"
    )
    job = manager.submit_job(
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance="sample",
        unit_name="start-unit",
    )
    request = next(row for row in ports._requests(ledger) if row["instance"] == "sample")
    ports.decide(ledger.database, request["id"], json.loads(request["parameters"]), cancel=True)
    assert manager._launch(job) is False
    assert ledger.get_job(job.id).state == "failed"
    assert not list(fake_systemd.glob("*.json"))


def test_tick_reconciles_compatible_worker_request(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    ledger.register_deployment("old", str(config.state_dir), "owner", supervisor_port=45589)
    identity = ports.queue(ledger, config, "old")
    monkeypatch.setattr(manager, "_tick", lambda: None)
    manager.tick()
    assert ports._requests(ledger, identity)[0]["response"] is not None


@pytest.mark.parametrize("named", [True, False])
def test_api_start_requires_claim_and_does_not_reroll_outage(
    client, ledger, app_repo, app_revision, monkeypatch, named
):
    calls = []

    def unavailable(*args, **kwargs):
        calls.append(args[2])
        raise ValueError("waiting for shared Cobox support; next: cobox status")

    monkeypatch.setattr(ports, "require", unavailable)
    body = dict(rev=app_revision, source=str(app_repo), owner="owner", fork=True)
    if named:
        body["instance"] = "sample"
    response = client.post("/api/deployments", json=body)
    assert response.status_code == 409
    assert len(calls) == 1
    assert "port_collision" not in response.text
    assert "waiting for shared Cobox support" in response.text


def test_registration_refusal_restores_existing_row_and_removes_new_row(
    client, ledger, app_repo, monkeypatch
):
    body = dict(instance="registered", checkout=str(app_repo), owner="owner")
    assert client.post("/api/deployments/register", json=body).status_code == 201
    before = ledger.get_deployment("registered").as_dict()

    def refuse(*args, **kwargs):
        raise PortRefused("ports held by other; next: cobox ls --json")

    monkeypatch.setattr(ports, "require", refuse)
    assert (
        client.post("/api/deployments/register", json=body | {"owner": "changed"}).status_code
        == 409
    )
    assert ledger.get_deployment("registered").as_dict() == before
    assert (
        client.post("/api/deployments/register", json=body | {"instance": "phantom"}).status_code
        == 409
    )
    assert all(row["instance"] != "phantom" for row in ledger.list_deployments())


def test_reregister_gone_row_does_not_require_claim(client, ledger, app_repo, monkeypatch):
    body = dict(instance="registered", checkout=str(app_repo), owner="owner")
    assert client.post("/api/deployments/register", json=body).status_code == 201
    ledger.set_deployment_state("registered", "gone")

    def refuse(*args, **kwargs):
        raise AssertionError("gone registration must not require a reservation")

    monkeypatch.setattr(ports, "require", refuse)
    assert client.post("/api/deployments/register", json=body).status_code == 201


def test_adopt_requires_claim_before_stamping(client, ledger, app_repo, config, monkeypatch):
    from cobox.hangar.adopt import adopt

    name = config.require_daemon_id() + "-adopt"
    assert (
        client.post(
            "/api/deployments/register",
            json=dict(instance=name, checkout=str(app_repo), owner="owner"),
        ).status_code
        == 201
    )
    monkeypatch.setattr(ownership, "read_namespace", lambda *a: ownership.Stamp({}))

    def refuse(*args, **kwargs):
        raise PortRefused("reservation held by another daemon; next: cobox ls --json")

    monkeypatch.setattr(ports, "require", refuse)
    with pytest.raises(PortRefused, match="another daemon"):
        adopt(config, ledger, name)
    assert ownership.read_fork(app_repo).daemon is None


def test_real_authority_refusal_keeps_its_type_through_attempt_recording(client):
    payload = dict(
        daemon_id="one", deployment_uid="first", instance="one-app", ports={"web": 45597}
    )

    def reserve(parameters):
        identity = ports.reservation_id(parameters["daemon_id"], parameters["deployment_uid"])
        return client.put(
            f"/api/port-reservations/{identity}/claims/{ports.claim_id(parameters)}",
            json=parameters,
        )

    assert reserve(payload).status_code == 200
    refused = reserve(payload | dict(daemon_id="two", deployment_uid="second", instance="two-app"))
    assert refused.status_code == 409
    assert refused.headers["Cobox-Port-Refusal"] == "collision"
    assert "one-app" in refused.json()["detail"]
