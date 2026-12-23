from dataclasses import replace
from datetime import timedelta

import pytest
from app_support import seed_fixture, submit_running

from cobox.core.models import timestamp, utc_now
from cobox.fixtures.manager import (
    FixtureError,
    FixtureManager,
    FixtureRegistry,
    _cleanup_failed_build_deployment,
)
from cobox.hangar.hooks import HangarFixtureHooks


@pytest.fixture
def build_case(config, ledger, app_repo, app_revision, managed):
    registry = FixtureRegistry(ledger.database)
    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building', job_id='buildjob', built_from_instance='sample' "
            "WHERE id=?",
            (fixture.id,),
        )
    job = submit_running(
        ledger, config, job_class="ingest", owner="owner", argv=["worker"], job_id="buildjob"
    )
    current = managed(fixture_build_job_id=job.id)
    ledger.create_lease(current.instance, "owner", "1h")
    return registry.get(fixture.id), current, job


def test_failed_build_retains_proven_deployment(config, ledger, build_case):
    fixture, current, job = build_case
    note = _cleanup_failed_build_deployment(
        config, ledger, fixture, job.id, "adapter prepare failed"
    )
    retained = ledger.get_deployment(current.instance)
    assert retained.state == "retained"
    assert retained.retained_fixture_id == fixture.id
    assert retained.expires_at in note
    assert all(lease["status"] == "released" for lease in ledger.list_leases())


def test_reconciliation_cannot_retain_unproven_deployment(config, ledger, build_case):
    fixture, current, job = build_case
    with ledger.database.transaction() as connection:
        connection.execute("DELETE FROM fixture_build_deployment")
    note = _cleanup_failed_build_deployment(config, ledger, fixture, job.id, "failed")
    assert "ownership proof missing" in note
    assert ledger.get_deployment(current.instance).state == "ready"


@pytest.mark.parametrize("protected", [False, True])
def test_resume_refuses_protected_or_expired_retained_build(config, ledger, build_case, protected):
    fixture, current, job = build_case
    _cleanup_failed_build_deployment(config, ledger, fixture, job.id, "failed")
    ledger.finish_job(job.id, "failed", error="failed")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET protected=?, expires_at=? WHERE instance=?",
            (
                protected,
                timestamp(
                    utc_now() + timedelta(hours=1) if protected else utc_now() - timedelta(hours=1)
                ),
                current.instance,
            ),
        )
    if protected:
        config = replace(config, protected=(current.instance,))
    with pytest.raises((RuntimeError, ValueError)):
        FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()).resume(fixture.id)
    assert len(ledger.list_jobs()) == 1


def test_retained_build_resume_route_preserves_overrides(config, ledger, build_case, app_repo):
    import json

    from fastapi.testclient import TestClient

    from cobox.daemon import create_app

    fixture, row, job = build_case
    _cleanup_failed_build_deployment(config, ledger, fixture, job.id, "failed")
    ledger.finish_job(job.id, "failed", error="failed")
    config = replace(config, repository=app_repo)
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    app = create_app(config, ledger, fixture_manager=manager, start_reconciler=False)
    with TestClient(app) as client:
        response = client.post(
            f"/api/fixtures/{fixture.id}/resume",
            json={"prepare_args": ["--retry-failed", "--limit", "2"]},
        )
    assert response.status_code == 201
    payload = response.json()
    argv = json.loads(payload["job"]["argv"])
    assert argv[-3:] == ["--prepare-arg=--retry-failed", "--prepare-arg=--limit", "--prepare-arg=2"]
    assert payload["fixture"]["state"] == "building"
    assert payload["job"]["deployment_instance"] == row.instance
    assert ledger.get_deployment(row.instance).state == "retained"


def test_retained_build_discard_route_keeps_fixture_artifacts(
    config, ledger, build_case, app_repo, monkeypatch
):
    from pathlib import Path

    from fastapi.testclient import TestClient

    from cobox.daemon import create_app

    fixture, row, job = build_case
    _cleanup_failed_build_deployment(config, ledger, fixture, job.id, "failed")
    ledger.finish_job(job.id, "failed", error="failed")
    config = replace(config, repository=app_repo)
    monkeypatch.setattr("cobox.core.units.stop", lambda *args, **_ownership: None)
    monkeypatch.setattr("cobox.hangar.provision.Provisioner._remove_fork", lambda *args: None)
    app = create_app(config, ledger, start_reconciler=False)
    with TestClient(app) as client:
        response = client.post(f"/api/fixtures/{fixture.id}/discard")
    assert response.status_code == 200
    assert ledger.get_deployment(row.instance).state == "gone"
    assert Path(fixture.artifacts_dir).is_dir()
    assert FixtureRegistry(ledger.database).get(fixture.id).state == "failed"
    assert any(event.kind == "fixture.discarded" for event in ledger.list_events())


def test_discard_retry_skips_gone_deployment(config, ledger, build_case, monkeypatch):
    fixture, row, job = build_case
    _cleanup_failed_build_deployment(config, ledger, fixture, job.id, "failed")
    ledger.finish_job(job.id, "failed", error="failed")
    ledger.set_deployment_state(row.instance, "gone", destroyed_uid=row.uid)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET state='discarding' WHERE id=?", (fixture.id,))
        connection.execute(
            "UPDATE deployment SET pinned=1, app_contract=NULL WHERE instance=?", (row.instance,)
        )
    monkeypatch.setattr(
        "cobox.hangar.unclaimed.deployment_inventory",
        lambda *a, **k: pytest.fail("discard inventoried a gone deployment"),
    )
    before = ledger.get_deployment(row.instance)
    assert (
        FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()).discard(fixture.id)
        == before.as_dict()
    )
    assert ledger.get_deployment(row.instance) == before
    assert FixtureRegistry(ledger.database).get(fixture.id).state == "failed"
    assert any(event.kind == "fixture.discarded" for event in ledger.list_events())


def test_legacy_resume_refuses_unknown_inputs_before_mutation(
    config, ledger, build_case, app_repo, adapter_overrides
):
    fixture, current, job = build_case
    _cleanup_failed_build_deployment(config, ledger, fixture, job.id, "failed")
    ledger.finish_job(job.id, "failed", error="failed")
    config = replace(config, repository=app_repo)
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    before_fixture = manager.registry.get(fixture.id)
    before_deployment = ledger.get_deployment(current.instance)
    with ledger.database.transaction() as connection:
        before_claim = tuple(
            connection.execute("SELECT * FROM fixture_build_deployment").fetchone()
        )
    assert before_fixture.inputs is None
    adapter_overrides(**{"fixture inputs": {"exit_code": 1}})
    with pytest.raises(FixtureError, match="inputs_unavailable.*repro=") as caught:
        manager.resume(fixture.id)
    assert caught.value.evidence["code"] == "inputs_unavailable"
    assert "--recipe corpus" in caught.value.evidence["repro"]
    assert manager.registry.get(fixture.id) == before_fixture
    assert ledger.get_deployment(current.instance) == before_deployment
    assert len(ledger.list_jobs()) == 1
    with ledger.database.transaction() as connection:
        assert (
            tuple(connection.execute("SELECT * FROM fixture_build_deployment").fetchone())
            == before_claim
        )
