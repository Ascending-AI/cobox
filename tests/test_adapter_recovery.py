"""Keep generic recovery, admission and sharing behavior under the fake app."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
from unittest.mock import Mock

import pytest
from app_support import git, seed_fixture, submit_running
from test_adapter_flows import retarget_case as retarget_case
from test_fixture_resume import build_case as build_case
from test_jobs import _provider_job_manager

from cobox.core import db
from cobox.core.ledger import Ledger, LedgerError
from cobox.fixtures.manager import FixtureManager, FixtureRegistry
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.provision import Provisioner
from cobox.hangar.retarget import run_admitted, schedule_retarget


@pytest.mark.parametrize(
    "state", ["starting", "paused", "degraded", "gone", "retained", "unknown", "ready"]
)
@pytest.mark.parametrize("job_class", ["build", "eval", "ingest", "other", "prepare"])
def test_provider_gate_checks_only_ready_targets(tmp_path, ledger, monkeypatch, state, job_class):
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    if state == "ready":
        calls = []
        monkeypatch.setattr(
            manager.hooks,
            "provider_check",
            lambda row: (calls.append(row.instance) or "transient", {"reason": "provider busy"}),
        )
        expected = False
    else:
        calls = None
        monkeypatch.setattr(
            manager.hooks, "provider_check", lambda *a: pytest.fail("startup provider deadlock")
        )
        expected = True
    job = ledger.create_job(
        "gate-job",
        job_class,
        "owner",
        ["true"],
        cwd=str(tmp_path),
        env_keys=[],
        unit_name="independent-job",
        log_path=None,
        deployment_instance="sample",
        detach=False,
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state=? WHERE instance='sample'", (state,))
    assert manager._provider_allows_launch(job) == expected
    if calls is not None:
        assert calls == ["sample"]


def test_retained_resume_job_launches_before_rescale_without_provider_probe(
    config, ledger, build_case, tmp_path, monkeypatch
):
    from cobox.fixtures.manager import _cleanup_failed_build_deployment

    fixture, row, old_job = build_case
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET checkout_path=?", (row.checkout_path,))
    _cleanup_failed_build_deployment(config, ledger, fixture, old_job.id, "prepare failed")
    ledger.finish_job(old_job.id, "failed", error="prepare failed")
    monkeypatch.setattr(
        manager.hooks,
        "provider_check",
        Mock(
            side_effect=AssertionError(
                "provider gate cannot probe the retained stack before the resume worker rescales it"
            )
        ),
    )

    def submit(_ledger, _config, **kwargs):
        from cobox.tower.api import submit_job

        return submit_job(_ledger, manager.config, **kwargs)

    fixtures = FixtureManager(
        config, ledger.database, job_submitter=submit, hooks=HangarFixtureHooks()
    )
    scheduled = fixtures.resume(fixture.id)
    job = ledger.get_job(scheduled["job"]["id"])
    assert json.loads(job.argv)[3] == "resume"
    assert job.deployment_instance == row.instance
    assert ledger.get_deployment(row.instance).state == "retained"
    manager.tick()
    assert launched == [job.id] and ledger.get_job(job.id).state == "running"
    manager.hooks.provider_check.assert_not_called()


def test_fixture_supervisor_launches_even_when_provider_answer_would_be_transient(
    tmp_path, config, ledger, managed, monkeypatch
):
    row = managed()
    fixture = seed_fixture(config, ledger, row.revision)
    unit = f"cobox-supervisor-{row.instance}-startup"
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting', unit_name=?, fixture_id=?", (unit, fixture.id)
        )
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    # The helper's adoption cannot overwrite a managed row's lifecycle.
    ledger.set_deployment_state(row.instance, "starting")
    monkeypatch.setattr(
        manager.hooks, "provider_check", lambda *a: pytest.fail("start job provider gate")
    )
    job = manager.submit_job(
        job_class="build",
        owner="owner",
        argv=["python3", "adapter.py", "start"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=unit,
    )
    manager.tick()
    assert ledger.get_job(job.id).state == "running"
    assert job.id in launched and ledger.get_job(job.id).held_reason is None


@pytest.mark.parametrize("owned", [False, True])
def test_deployment_registration_records_build_claim_atomically(
    config, ledger, build_case, managed, owned
):
    fixture, row, job = build_case
    ledger.set_deployment_state(row.instance, "gone")
    if not owned:
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE fixture SET state='failed' WHERE id=?", (fixture.id,))
        with pytest.raises(LedgerError, match="no longer owns"):
            managed(fixture_build_job_id=job.id)
        assert ledger.get_deployment(row.instance).state == "gone"
    else:
        managed(fixture_build_job_id=job.id)
        with ledger.database.transaction() as connection:
            claim = connection.execute("SELECT * FROM fixture_build_deployment").fetchone()
        assert (claim["deployment_instance"], claim["fixture_id"], claim["job_id"]) == (
            row.instance,
            fixture.id,
            job.id,
        )


@pytest.mark.parametrize("unit", ["running", "stopped", "unknown"])
def test_reconcile_orphaned_deploy_respects_unit_inspection(
    config, ledger, managed, monkeypatch, unit
):
    row = managed(deploy_unit_name="orphan-deploy")
    ledger.set_deployment_state(row.instance, "starting")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET deploy_unit_name='orphan-deploy', "
            "ready_at=NULL, readiness_state=NULL, "
            "created_at='2000-01-01T00:00:00Z'"
        )
    lease = ledger.create_lease(row.instance, "owner", "1h")
    discovery = Discovery(config)

    def inspect(_unit):
        assert _unit == "orphan-deploy"
        if unit == "unknown":
            raise RuntimeError("unit inspection unavailable")
        return unit == "running"

    monkeypatch.setattr(discovery, "_unit_running", inspect)
    discovery.reconcile_deploy_requests(ledger)
    observed = ledger.get_deployment(row.instance)
    assert observed.state == ("degraded" if unit == "stopped" else "starting")
    assert (ledger.get_lease(lease.id).released_at is not None) == (unit == "stopped")
    if unit == "unknown":
        assert "unit inspection unavailable" in ledger.list_events()[0].message


@pytest.mark.parametrize("evidence", ["once-ready", "late-ready", "unknown"])
@pytest.mark.parametrize("terminal", [False, True])
def test_interrupted_start_preserves_ready_or_unknown_rows_and_leases(
    config, ledger, managed, monkeypatch, evidence, terminal
):
    row = managed(deploy_unit_name="worker")
    lease = ledger.create_lease(row.instance, "owner", "1h")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting',deploy_unit_name='worker',"
            "created_at='2000-01-01T00:00:00Z',"
            "ready_at=CASE WHEN ?='once-ready' THEN ready_at ELSE NULL END,"
            "readiness_state=CASE WHEN ?='late-ready' THEN 'ready' ELSE 'starting' END",
            (evidence, evidence),
        )
    if evidence == "unknown":
        ledger.note_adapter_unknown(
            row.instance, "readiness temporarily unavailable", source="ready"
        )
    if terminal:
        job = submit_running(
            ledger,
            config,
            job_class="build",
            owner="owner",
            argv=["start"],
            deployment_instance=row.instance,
            unit_name=row.unit_name,
        )
        ledger.finish_job(job.id, "failed", exit_code=137)
    discovery = Discovery(config)
    inspect = (
        Mock(return_value=False)
        if evidence == "unknown"
        else Mock(side_effect=AssertionError("already ready startup"))
    )
    monkeypatch.setattr(discovery, "_unit_running", inspect)
    before = ledger.get_deployment(row.instance)
    discovery.reconcile_deploy_requests(ledger)
    # A fresh ledger check also closes the race between snapshot and degradation.
    ledger.degrade_stopped_deploy(row.instance, "worker", "stopped")
    after = ledger.get_deployment(row.instance)
    if evidence == "unknown":
        assert after.readiness_failure
        assert replace(after, readiness_failure=before.readiness_failure) == before
        assert inspect.call_count == (0 if terminal else 1)
    elif evidence == "late-ready":
        assert after.state == "degraded" and after.notes == "stopped"
        assert ledger.get_lease(lease.id).released_at is not None
        inspect.assert_not_called()
    else:
        assert after == before
        inspect.assert_not_called()
    if evidence != "late-ready":
        assert ledger.get_lease(lease.id).released_at is None


@pytest.mark.parametrize("result", ["error", "degraded"])
def test_deploy_api_worker_failure_releases_lease(config, ledger, managed, monkeypatch, result):
    from cobox.hangar.deploy import run

    row = managed(deploy_unit_name="worker-deploy")
    ledger.set_deployment_state(row.instance, "starting")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET deploy_unit_name='worker-deploy', "
            "ready_at=NULL, readiness_state=NULL WHERE instance=?",
            (row.instance,),
        )
    lease = ledger.create_lease(row.instance, "owner", "1h")
    worker = Provisioner(config, ledger, Discovery(config))

    def deploy(**kwargs):
        assert kwargs["deploy_unit_name"] == "worker-deploy"
        if result == "error":
            raise RuntimeError("worker failed")
        return {"deployment": {"state": "degraded"}}

    monkeypatch.setattr(worker, "deploy", deploy)
    assert (
        run(
            json.dumps(
                dict(
                    instance=row.instance,
                    rev=row.revision,
                    fork=True,
                    unit_name="worker-deploy",
                    lease_id=lease.id,
                )
            ),
            worker,
            ledger,
        )
        == 1
    )
    assert ledger.get_lease(lease.id).released_at is not None
    if result == "error":
        assert ledger.get_deployment(row.instance).state == "degraded"


def test_concurrent_captures_join_one_job(config, ledger, managed, app_repo, tmp_path):
    row = managed()
    state = tmp_path / "source-state.json"
    state.write_text("{}")
    barrier = Barrier(4)

    def capture(owner):
        manager = FixtureManager(
            config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
        )
        barrier.wait()
        return manager.schedule_capture(
            instance=row.instance, recipe="corpus", state_file=state, owner=owner
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(capture, ["a", "b", "c", "d"]))
    assert len({result["fixture"]["id"] for result in results}) == 1
    assert len({result["job"]["id"] for result in results}) == 1
    assert sum(not result["reused"] for result in results) == 1
    assert len(ledger.list_jobs()) == 1


def test_concurrent_retarget_decisions_only_claim_once(config, ledger, retarget_case):
    row, source, revision, log = retarget_case
    barrier = Barrier(3)

    def schedule(owner):
        worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
        barrier.wait()
        return schedule_retarget(
            worker, row.instance, revision=revision, source=source, owner=owner, wait=False
        )

    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(schedule, ["a", "b", "c"]))
    assert sum(result is not None for result in results) == 1
    assert len(ledger.list_jobs()) == len(ledger.list_leases()) == 1
    assert ledger.get_deployment(row.instance).state == "stopping"


def test_retarget_claim_rechecks_new_activity(config, ledger, retarget_case):
    row, source, revision, log = retarget_case

    def submit(*args, **kwargs):
        ledger.create_lease(row.instance, "racing-owner", "1h")
        return submit_running(*args, **kwargs)

    worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit)
    assert (
        schedule_retarget(
            worker, row.instance, revision=revision, source=source, owner="next", wait=False
        )
        is None
    )
    assert ledger.get_deployment(row.instance).state == "ready"
    assert not ledger.list_jobs()
    assert {item["owner"] for item in ledger.list_leases()} == {"racing-owner"}


def test_admitted_retarget_rechecks_adapter_precondition(
    config, ledger, retarget_case, adapter_overrides
):
    row, source, revision, log = retarget_case
    worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    result = schedule_retarget(
        worker, row.instance, revision=revision, source=source, owner="next", wait=False
    )
    adapter_overrides(
        **{
            "retarget check": {
                "json": {"schema": 1, "allowed": False, "reason": "new activity", "evidence": {}}
            }
        }
    )
    payload = json.loads(json.loads(result["job"]["argv"])[-1])
    assert run_admitted(worker, payload) == 3
    assert ledger.get_deployment(row.instance).state == "ready"
    assert ledger.get_lease(result["lease"]["id"]).released_at is not None
    assert git(row.checkout_path, "rev-parse", "HEAD") == row.revision
    assert "retarget apply" not in [
        json.loads(line)["command"] for line in log.read_text().splitlines()
    ]


@pytest.mark.parametrize("allow_second", [False, True])
def test_retarget_refusal_tries_next_or_allows_fresh_deploy(
    config, ledger, managed, app_repo, app_revision, history, monkeypatch, allow_second
):
    # Both rows are idle, running the old revision while the repository is now at target.
    old, target = history[1:3]
    managed(instance="first", revision=old)
    managed(instance="second", revision=old)
    from cobox.hangar.app.results import RetargetCheck

    def check(adapter, instance, *args, **kwargs):
        return RetargetCheck(
            {},
            instance == "second" and allow_second,
            {},
            reason="adapter refusal",
            expected_configuration_fingerprint="fake",
        )

    monkeypatch.setattr("cobox.hangar.app.Adapter.retarget_check", check)
    # Managed rows' running and checkout revisions must agree before app checks.
    git(app_repo, "checkout", "--detach", old)
    monkeypatch.setattr(
        "cobox.hangar.retarget.schedule_retarget",
        lambda worker, instance, **kwargs: {"selected": instance},
    )
    result = Provisioner(config, ledger, Discovery(config)).choose_deployment(
        fixture_id=None, revision=target, source=history[0], owner="next", ttl="1h"
    )
    assert result == ({"selected": "second"} if allow_second else None)


def test_no_fixture_request_ignores_rows_with_other_fixtures(
    config, ledger, managed, app_repo, app_revision, monkeypatch
):
    fixture = seed_fixture(config, ledger, app_revision)
    managed(fixture_id=fixture.id)
    monkeypatch.setattr(
        "cobox.hangar.retarget.candidate_check", lambda *a, **k: pytest.fail("unrelated candidate")
    )
    assert (
        Provisioner(config, ledger, Discovery(config)).choose_deployment(
            fixture_id=None, revision=app_revision, source=app_repo, owner="owner", ttl="1h"
        )
        is None
    )
    assert not [
        event for event in ledger.list_events() if event.kind == "deployment.retarget_decision"
    ]


def test_keep_data_destroy_keeps_fixture_templates_and_owner(
    config, ledger, managed, app_repo, app_revision, monkeypatch
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id)
    monkeypatch.setattr("cobox.core.units.stop", lambda *args, **_ownership: None)
    monkeypatch.setattr(Provisioner, "_remove_fork", lambda *args: None)
    monkeypatch.setattr(
        "cobox.fixtures.qdrant.shared_client", lambda *args: pytest.fail("keep data detach")
    )
    assert Provisioner(config, ledger, Discovery(config)).destroy(row.instance, keep_data=True)[
        "keep_data"
    ]
    after = FixtureRegistry(ledger.database).get(fixture.id)
    assert (
        after.as_dict() == fixture.as_dict()
        and after.built_from_instance == fixture.built_from_instance
    )


def test_contract_migration_preserves_notes_and_initializes_unknown_evidence(tmp_path):
    path = tmp_path / "ledger.db"
    db.migrate(path)
    with db.Database(path).transaction() as connection:
        connection.execute(
            "INSERT INTO deployment(instance,namespace,release,checkout_path,kind,state,owner,"
            "app_host,base_url,created_at,notes) VALUES ('old','ns','r','/absent','cobox',"
            "'degraded','owner','host.test','http://host.test','now','destroy failed: original')"
        )
    db.migrate(path)
    row = Ledger(db.Database(path)).get_deployment("old")
    assert row.notes == "destroy failed: original"
    assert not row.adapter_unknown and row.adapter_unknown_reason is None
    assert row.adapter_unknown_sources == {} and row.shared_ingress_url is None
    assert row.ingress_url == "http://host.test"


def test_refused_fixture_retarget_falls_back_to_attaching_the_same_fixture(
    config, ledger, retarget_case, app_revision, monkeypatch
):
    row, source, revision, log = retarget_case
    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?, target_identity='fake:abc', "
            "target_migrations_tree='MISSING', fixture_verification='ok'",
            (fixture.id,),
        )
    worker = Provisioner(config, ledger, Discovery(config))
    decision = worker.fixture_reuse_decision(
        fixture_id=fixture.id, revision=revision, source=source
    )
    assert decision["action"] == "retarget"
    called = []

    def refuse(_worker, instance, **kwargs):
        called.append(instance)
        return None

    monkeypatch.setattr("cobox.hangar.retarget.schedule_retarget", refuse)
    assert (
        worker.reuse_fixture_deployment(
            decision, revision=revision, source=source, owner="next", ttl="1h"
        )
        is None
    )
    assert called == [row.instance]
    attach = worker.fixture_reuse_decision(
        fixture_id=fixture.id, revision=revision, source=source, allow_retarget=False
    )
    assert attach["action"] == "attach" and attach["fixture"]["id"] == fixture.id
    assert not ledger.list_jobs() and not ledger.list_leases()


def test_recorded_supervisor_bypasses_provider_gate_even_for_paid_class(
    tmp_path, ledger, monkeypatch
):
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    unit = "cobox-supervisor-sample-start"
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET unit_name=?", (unit,))
    monkeypatch.setattr(manager.hooks, "provider_check", lambda *a: pytest.fail("supervisor gate"))
    job = ledger.create_job(
        "own-supervisor",
        "eval",
        "owner",
        ["true"],
        cwd=str(tmp_path),
        env_keys=[],
        unit_name=unit,
        log_path=None,
        deployment_instance="sample",
        detach=True,
    )
    assert manager._provider_allows_launch(job)
