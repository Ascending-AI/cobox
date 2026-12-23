"""Concurrent deploys from one checkout, and removing deploys that failed before describe."""

import json
from dataclasses import replace

import pytest
from app_support import git
from test_api import client as client
from test_provision import provisioner as provisioner

from cobox.core import ownership
from cobox.core.ledger import LedgerError
from cobox.hangar import lifecycle
from cobox.hangar.app import AppContractError
from cobox.hangar.deploy import run
from cobox.hangar.provision import ProvisionError


@pytest.fixture
def launched(monkeypatch):
    payloads = []
    monkeypatch.setattr("cobox.api.launch", lambda config, payload, unit: payloads.append(payload))
    return payloads


def deploy(client, app_repo, app_revision, instance):
    return client.post(
        "/api/deployments",
        json={"instance": instance, "rev": app_revision, "checkout": str(app_repo), "owner": "o"},
    )


def marker(app_repo):
    return json.loads(ownership.marker_path(app_repo).read_text())


def busy(app_repo, instance, holder):
    return (
        f"checkout {app_repo} is in use by {holder}; "
        f"next: deploy {instance} from a separate checkout, or with --fork"
    )


def stuck_before_describe(ledger, instance, checkout):
    """Reproduce a deploy that failed before describe and left its row degraded."""
    unit = f"cobox-deploy-{instance}"
    ledger.record_provision_checkout(
        instance,
        unit,
        checkout,
        fork_created=False,
        owner="o",
        revision="rev",
        app="fakeapp",
        fork_tool=None,
    )
    ledger.degrade_stopped_deploy(instance, unit, "deploy failed: before describe")
    row = ledger.get_deployment(instance)
    assert row.state == "degraded" and not row.namespace
    return row


def test_second_deploy_from_a_busy_checkout_is_refused_before_any_effect(
    client, ledger, app_repo, app_revision, launched
):
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    first = ledger.get_deployment("one")

    response = deploy(client, app_repo, app_revision, "two")

    assert response.status_code == 409, response.text
    assert response.json()["detail"] == busy(app_repo, "two", "the deploy of one")
    with pytest.raises(LedgerError, match="does not exist"):
        ledger.get_deployment("two")
    assert [payload["instance"] for payload in launched] == ["one"]
    assert marker(app_repo)["instance"] == "one"
    assert ledger.get_deployment("one") == first
    assert not [event for event in ledger.list_events() if event.subject == "two"]
    assert not [event for event in ledger.list_events() if event.kind == "ownership.refused"]


def test_refused_second_deploy_never_fails_the_first(
    client, provisioner, ledger, app_repo, app_revision, launched
):
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    assert deploy(client, app_repo, app_revision, "two").status_code == 409

    assert run(json.dumps(launched[0]), provisioner, ledger) == 0

    assert ledger.get_deployment("one").state == "ready"
    assert not [event for event in ledger.list_events() if event.kind == "deployment.degraded"]


def test_supplied_checkout_redeploys_ready_at_new_revision_after_destroy(
    client, provisioner, ledger, app_repo, launched
):
    baseline = git(app_repo, "rev-parse", "HEAD")
    assert deploy(client, app_repo, baseline, "one").status_code == 201
    assert run(json.dumps(launched[0]), provisioner, ledger) == 0
    original = ledger.get_deployment("one")
    assert original.state == "ready" and not original.fork_created
    ledger.release_lease(ledger.list_leases()[0]["id"])
    assert provisioner.destroy("one")["state"] == "gone"
    assert app_repo.is_dir()

    git(app_repo, "commit", "--allow-empty", "-qm", "Next revision")
    target = git(app_repo, "rev-parse", "HEAD")
    assert target != baseline
    assert deploy(client, app_repo, target, "one").status_code == 201
    assert run(json.dumps(launched[1]), provisioner, ledger) == 0
    redeployed = ledger.get_deployment("one")
    assert redeployed.state == "ready" and redeployed.revision == target
    assert redeployed.uid != original.uid and not redeployed.fork_created
    assert redeployed.checkout_path == original.checkout_path


@pytest.mark.parametrize("instance", ["one", "two"])
def test_supplied_checkout_replaces_ended_own_stamp(
    client, config, ledger, app_repo, app_revision, instance
):
    original = ledger.create_cobox_deployment(
        "one", str(app_repo), "o", revision=app_revision, unit_name="old", app_contract=1
    )
    ownership.write_fork(config, original, ledger=ledger)
    ledger.set_deployment_state("one", "gone")
    assert marker(app_repo)["deployment"] == original.uid

    response = deploy(client, app_repo, app_revision, instance)

    assert response.status_code == 201, response.text
    redeployed = ledger.get_deployment(instance)
    assert marker(app_repo)["deployment"] == redeployed.uid != original.uid
    assert marker(app_repo)["instance"] == instance
    assert not redeployed.fork_created


def test_unnamed_deploy_retries_a_supplied_checkout_instance_collision(
    client, ledger, app_repo, app_revision, tmp_path, monkeypatch, launched
):
    other = tmp_path / "other-checkout"
    other.mkdir()
    create = ledger.create_cobox_deployment
    attempted = []

    def collide(instance, *args, **kwargs):
        if not attempted:
            create(
                instance,
                str(other),
                "someone",
                revision=app_revision,
                unit_name="other-supervisor",
                app_contract=1,
            )
        attempted.append(instance)
        return create(instance, *args, **kwargs)

    monkeypatch.setattr(ledger, "create_cobox_deployment", collide)
    response = client.post(
        "/api/deployments",
        json=dict(rev=app_revision, checkout=str(app_repo), owner="o"),
    )
    assert response.status_code == 201, response.text
    assert len(attempted) == 2 and attempted[0] != attempted[1]
    assert response.json()["deployment"]["instance"] == attempted[1]
    assert ledger.get_deployment(attempted[0]).owner == "someone"
    assert [payload["instance"] for payload in launched] == [attempted[1]]


def test_deploy_names_the_deployment_holding_its_checkout_not_its_state(
    provisioner, ledger, app_repo, app_revision, tmp_path
):
    # A row left by an earlier failure: its lifecycle refusal is not this deploy's reason.
    other = tmp_path / "other"
    other.mkdir()
    stuck_before_describe(ledger, "two", other)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET checkout_path=? WHERE instance='two'", (str(app_repo),)
        )
    before = ledger.get_deployment("two")

    with pytest.raises(ProvisionError) as failure:
        provisioner.deploy(
            revision=app_revision, instance="one", owner="o", ttl="1h", checkout=app_repo
        )

    assert str(failure.value) == busy(app_repo, "one", "deployment two")
    assert ledger.get_deployment("two") == before


def test_deploy_ignores_an_empty_checkout_even_when_deploying_from_cwd(
    provisioner, ledger, app_repo, app_revision, monkeypatch
):
    other = ledger.create_cobox_deployment(
        "two", "", "o", revision=app_revision, unit_name="other-supervisor", app_contract=1
    )
    monkeypatch.chdir(app_repo)

    result = provisioner.deploy(
        revision=app_revision, instance="one", owner="o", ttl="1h", checkout=app_repo
    )

    assert result["deployment"]["state"] == "ready"
    assert ledger.get_deployment("two") == other


@pytest.mark.parametrize("cleanup", ["namespace", "marker", "fork"])
@pytest.mark.parametrize("contract_error", [False, True])
def test_api_cleanup_failure_does_not_leave_a_starting_row(
    client, ledger, app_repo, app_revision, monkeypatch, cleanup, contract_error
):
    def fail_prepare(*args):
        error = AppContractError if contract_error else RuntimeError
        raise error("checkout preparation failed")

    def fail_cleanup(*args, **kwargs):
        raise OSError(f"{cleanup} cleanup unavailable")

    monkeypatch.setattr("cobox.hangar.provision.Provisioner._prepare_checkout", fail_prepare)
    target = {
        "namespace": "cobox.hangar.provision.Provisioner.cleanup_unstarted_namespace",
        "marker": "cobox.core.ownership.remove_fork_marker",
        "fork": "cobox.hangar.provision.Provisioner._remove_fork",
    }[cleanup]
    monkeypatch.setattr(target, fail_cleanup)
    payload = dict(instance="one", rev=app_revision, owner="o")
    payload.update(
        dict(fork=True, source=str(app_repo)) if cleanup == "fork" else dict(checkout=str(app_repo))
    )

    response = client.post("/api/deployments", json=payload)

    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    reason = detail["blockers"][0]["reason"] if contract_error else detail
    assert reason == (
        f"checkout preparation failed; cleanup failed: {cleanup} cleanup unavailable; "
        "next: cobox destroy one"
    )
    row = ledger.get_deployment("one")
    assert row.state == "degraded" and row.notes == reason
    assert not ledger.list_leases() and not ledger.list_jobs()


def test_marker_release_leaves_another_deployments_claim(
    client, config, ledger, app_repo, app_revision, launched
):
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    other = replace(ledger.get_deployment("one"), instance="two", uid="another-uid")

    ownership.remove_fork_marker(config, other, ledger=ledger)

    assert marker(app_repo)["instance"] == "one"
    assert not [event for event in ledger.list_events() if event.kind == "ownership.refused"]


def test_destroy_removes_a_deploy_that_failed_before_describe(
    client, provisioner, config, ledger, app_repo, app_revision, launched
):
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    lease = ledger.list_leases()[0]["id"]
    ledger.degrade_stopped_deploy("one", launched[0]["unit_name"], "deploy failed: early")
    with pytest.raises(lifecycle.OperationError, match="next: cobox destroy one"):
        lifecycle.schedule(config, ledger, "pause", "one")

    assert lifecycle.schedule(config, ledger, "destroy", "one")["operation"]["action"] == "destroy"
    result = provisioner.destroy("one")

    assert result["state"] == "gone"
    assert not ownership.marker_path(app_repo).exists()
    assert ledger.get_lease(lease).released_at is not None
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    assert marker(app_repo)["deployment"] == ledger.get_deployment("one").uid != result["uid"]


def test_destroy_before_describe_keeps_another_deployments_marker(
    client, provisioner, ledger, app_repo, app_revision, tmp_path, launched
):
    other = tmp_path / "other"
    other.mkdir()
    stuck_before_describe(ledger, "two", other)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET checkout_path=? WHERE instance='two'", (str(app_repo),)
        )
        connection.execute("UPDATE deployment SET state='gone' WHERE instance='two'")
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='degraded' WHERE instance='two'")

    assert provisioner.destroy("two")["state"] == "gone"

    assert marker(app_repo)["instance"] == "one"
    assert ledger.get_deployment("one").state == "starting"


def test_destroy_refuses_a_deploy_still_starting(
    client, provisioner, config, ledger, app_repo, app_revision, launched
):
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    message = "one is still starting; wait for its deploy to finish or fail"

    with pytest.raises(lifecycle.OperationError, match=message):
        lifecycle.schedule(config, ledger, "destroy", "one")
    with pytest.raises(ProvisionError, match=message):
        provisioner.destroy("one")

    assert ledger.get_deployment("one").state == "starting"
    assert marker(app_repo)["instance"] == "one"


@pytest.mark.parametrize(
    "blocker,reason",
    [("protected", "deployment 'one' is protected"), ("adapter_unknown", "adapter answers")],
)
def test_lifecycle_refusal_names_the_real_blocker_before_destroy(
    client, config, ledger, app_repo, app_revision, launched, blocker, reason
):
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    ledger.degrade_stopped_deploy("one", launched[0]["unit_name"], "deploy failed: early")
    if blocker == "protected":
        # Only the current config grants protection.
        ledger.config = replace(config, protected=(*config.protected, "one"))
    else:
        ledger.note_adapter_unknown("one", "describe unanswered", source="describe")

    with pytest.raises(lifecycle.OperationError) as refusal:
        lifecycle.schedule(config, ledger, "pause", "one")

    assert reason in str(refusal.value) and "cobox destroy" not in str(refusal.value)
    if blocker == "adapter_unknown":
        assert "next: cobox events" in str(refusal.value)


def test_unknown_undescribed_destroy_is_refused_before_scheduling(
    client, provisioner, config, ledger, app_repo, app_revision, launched, monkeypatch
):
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    ledger.degrade_stopped_deploy("one", launched[0]["unit_name"], "deploy failed: early")
    ledger.note_adapter_unknown("one", "describe unanswered", source="describe")
    before = ledger.get_deployment("one")
    monkeypatch.setattr("cobox.hangar.lifecycle.launch", lambda *a: pytest.fail("launched"))

    response = client.delete("/api/deployments/one")

    assert response.status_code == 409, response.text
    reason = response.json()["detail"]
    assert "unknown adapter answers" in reason and "next: cobox events" in reason
    with pytest.raises(ProvisionError) as refusal:
        provisioner.destroy("one")
    assert str(refusal.value) == reason
    assert ledger.get_deployment("one") == before
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM lifecycle_operation").fetchone()[0] == 0


def test_destroy_before_describe_keeps_recorded_kept_data(
    client, provisioner, ledger, app_repo, app_revision, launched, monkeypatch
):
    dropped = []
    monkeypatch.setattr(
        "cobox.hangar.provision.drop_clone_databases", lambda names, **_: dropped.append(names)
    )
    assert deploy(client, app_repo, app_revision, "one").status_code == 201
    ledger.record_provision_database("one", "clone_one")
    ledger.degrade_stopped_deploy("one", launched[0]["unit_name"], "deploy failed: early")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET keep_data=1 WHERE instance='one'")

    result = provisioner.destroy("one")

    assert result["state"] == "gone" and result["keep_data"] and not dropped
