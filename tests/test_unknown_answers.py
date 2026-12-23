"""Exercise ownership, independent unknown evidence and admitted lifecycle work."""

import json
import shutil
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest
from app_support import git, seed_fixture, submit_running
from fastapi.testclient import TestClient
from test_adapter_flows import retarget_case as retarget_case
from test_adapter_flows import worker_case as worker_case
from test_fixture_resume import build_case as build_case
from test_jobs import _provider_job_manager
from test_provision import provisioner as provisioner
from test_resume import paused as paused

from cobox.core.models import utc_now
from cobox.daemon import create_app
from cobox.fixtures import manager as fixtures
from cobox.fixtures.manager import (
    FixtureError,
    FixtureManager,
    FixtureRegistry,
    _cleanup_failed_build_deployment,
)
from cobox.hangar import qdrant_memory
from cobox.hangar.app import AppContractError
from cobox.hangar.app.results import Ready
from cobox.hangar.app.runtime import check_port_extension, in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.provision import Provisioner, ProvisionError
from cobox.hangar.retarget import _recover_interrupted, run_admitted, schedule_retarget


@pytest.mark.parametrize("phase", ["describe", "registration"])
def test_fork_fixture_port_refusal_cleans_claim_fork_and_only_created_clones(
    provisioner, ledger, app_repo, tmp_path, monkeypatch, phase
):
    fixture = seed_fixture(provisioner.config, ledger, git(app_repo, "rev-parse", "HEAD"))
    fork = tmp_path / "owned-fork"
    shutil.copytree(app_repo, fork)
    row = ledger.create_cobox_deployment(
        "sample",
        "",
        "owner",
        revision=fixture.source_rev,
        unit_name="supervisor",
        app_contract=1,
        app="fakeapp",
        deploy_unit_name="worker",
    )
    ledger.create_lease(row.instance, "owner", "1h")
    monkeypatch.setattr(provisioner, "_fork_checkout", lambda *a: fork)
    removed, cloned, dropped = [], [], []

    def remove(*a):
        removed.append(fork)
        shutil.rmtree(fork)

    def prepared(*a):
        claimed = ledger.get_deployment(row.instance)
        assert claimed.checkout_path == str(fork) and claimed.fork_created

    monkeypatch.setattr(provisioner, "_prepare_checkout", prepared)
    monkeypatch.setattr(provisioner, "_remove_fork", remove)
    monkeypatch.setattr(
        "cobox.hangar.provision.clone_fixture_databases",
        lambda names, *a, **k: cloned.extend(names.values()),
    )
    monkeypatch.setattr(
        "cobox.hangar.provision.drop_clone_databases", lambda names, **k: dropped.extend(names)
    )

    def collision(*a, **k):
        raise ValueError("host port collision")

    if phase == "describe":
        monkeypatch.setattr("cobox.hangar.provision.check_ports", collision)
    else:
        monkeypatch.setattr(ledger, "create_cobox_deployment", collision)
    with pytest.raises(ProvisionError, match="port collision"):
        provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            create_fork=True,
            source=app_repo,
            fixture=fixture.id,
            reuse_decision={},
            deploy_unit_name="worker",
        )
    assert removed == [fork] and not fork.exists()
    assert cloned == dropped and bool(cloned) == (phase == "registration")
    assert not ledger.list_deployments() and not ledger.list_leases() and not ledger.list_jobs()


@pytest.mark.parametrize("operation", ["idle", "pause", "gc", "destroy"])
def test_undescribed_rows_never_authorize_adapter_calls(
    provisioner, ledger, monkeypatch, operation
):
    row = ledger.create_cobox_deployment(
        "sample",
        str(provisioner.config.repository),
        "owner",
        revision="rev",
        unit_name="unit",
        app_contract=1,
    )
    ledger.set_deployment_state(row.instance, "degraded")
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.stop", lambda *a, **k: pytest.fail("placeholder stop")
    )
    if operation == "idle":
        assert not ledger.idle_deployments(now=utc_now())
    elif operation == "gc":
        assert not ledger.gc_candidates(
            "1s", namespace_names=set(), pr_state=lambda d: pytest.fail("placeholder GC")
        )
    elif operation == "pause":
        with pytest.raises((ValueError, RuntimeError), match="described|unknown|namespace"):
            ledger.begin_pause(row.instance)
    else:
        # Destroy removes the row's own leftovers without asking the adapter.
        assert provisioner.destroy(row.instance)["state"] == "gone"


def test_stopped_undescribed_worker_keeps_recorded_resources_until_cleanup(config, ledger):
    ledger.create_cobox_deployment(
        "sample",
        "",
        "owner",
        revision="rev",
        unit_name="unit",
        app_contract=1,
        deploy_unit_name="worker",
    )
    ledger.create_lease("sample", "owner", "1h")
    ledger.degrade_stopped_deploy("sample", "worker", "worker stopped")
    assert ledger.get_deployment("sample").state == "degraded"


@pytest.mark.parametrize("with_fixture", [False, True])
def test_ready_after_unknown_deadline_preserves_lease_and_pending_verification(
    provisioner, ledger, app_repo, adapter_overrides, monkeypatch, with_fixture
):
    fixture = (
        seed_fixture(provisioner.config, ledger, git(app_repo, "rev-parse", "HEAD"))
        if with_fixture
        else None
    )
    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", lambda *a, **k: None)
    provisioner.readiness_timeout = 0.01
    adapter_overrides(ready={"exit_code": 7})
    result = provisioner.deploy(
        revision="HEAD",
        instance="sample",
        owner="owner",
        ttl="1h",
        checkout=app_repo,
        fixture=fixture.id if fixture else None,
        reuse_decision={},
        deploy_unit_name="worker",
    )
    row = ledger.get_deployment("sample")
    assert row.adapter_unknown and row.state == "starting"
    adapter_overrides()
    discovery = provisioner.discovery
    monkeypatch.setattr(
        discovery,
        "discover_deployments",
        lambda: [dict(instance="sample", checkout=str(app_repo), pid=123)],
    )
    monkeypatch.setattr(discovery, "_unit_running", lambda *a: False)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET created_at='2000-01-01T00:00:00Z'")
    discovery.reconcile(ledger)
    row = ledger.get_deployment("sample")
    assert row.state == "degraded"
    assert row.readiness_failure == result["deployment"]["readiness_failure"]
    assert ledger.list_jobs()[0].state == "cancelled"
    assert row.fixture_verification == ("pending" if fixture else None)
    assert not row.adapter_unknown and row.readiness_state == "ready"
    assert ledger.get_lease(result["lease"]["id"]).released_at is not None
    assert not [
        e for e in ledger.list_events() if e.kind == "deployment.fixture_verification.failed"
    ]


@pytest.mark.parametrize(
    "source", ["fixture verify", "fixture check-attached", "retarget apply", "describe"]
)
def test_independent_unknowns_cannot_be_erased_by_ready_or_namespace(
    config, ledger, managed, source
):
    row = managed()
    ledger.set_deployment_state(row.instance, "degraded")
    for flag in (source, "namespace", "ready"):
        ledger.note_adapter_unknown(row.instance, flag + " unavailable", source=flag)
    ledger.record_app_ready(row.instance, Ready({}, "ready", configuration_default=True))
    assert set(ledger.get_deployment(row.instance).adapter_unknown_sources) == {source, "namespace"}
    ledger.clear_adapter_unknown(row.instance, "namespace")
    assert set(ledger.get_deployment(row.instance).adapter_unknown_sources) == {source}
    assert not ledger.gc_candidates(
        "1s", namespace_names=set(), pr_state=lambda d: pytest.fail("unknown GC")
    )


@pytest.mark.parametrize(
    "state,job_class,allowed",
    [
        ("queued", "build", False),
        ("failed", "build", False),
        ("launching", "build", True),
        ("running", "build", True),
        ("running", "other", False),
    ],
)
def test_worker_cannot_mutate_before_build_admission(
    config, ledger, monkeypatch, state, job_class, allowed
):
    worker = Provisioner(config, ledger, Discovery(config))
    job = submit_running(
        ledger, config, job_class=job_class, owner="owner", argv=["worker"], unit_name="retarget"
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET state=? WHERE id=?", (state, job.id))
    mutate = Mock(return_value=0)
    monkeypatch.setattr("cobox.hangar.retarget._retarget_claimed", mutate)
    if allowed:
        assert run_admitted(worker, {"unit": "retarget", "instance": "sample"}) == 0
    else:
        with pytest.raises(RuntimeError, match="not been admitted"):
            run_admitted(worker, {"unit": "retarget", "instance": "sample"})
    assert mutate.called == allowed


def test_recovery_rollback_failure_records_actual_head_and_clears_progress(
    config, ledger, retarget_case, monkeypatch
):
    row, source, target, _ = retarget_case
    worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    result = schedule_retarget(
        worker, row.instance, revision=target, source=source, owner="next", wait=False
    )
    payload = json.loads(json.loads(result["job"]["argv"])[-1])
    git(Path(row.checkout_path), "fetch", str(source), target)
    git(Path(row.checkout_path), "checkout", "--detach", target)
    ledger.record_retarget_progress(
        row.instance,
        payload["unit"],
        dict(phase="checkout", revision=target, previous_placement={}),
    )
    original = worker._checked

    def checked(argv, **kw):
        if "checkout" in argv:
            raise RuntimeError("restore denied")
        return original(argv, **kw)

    monkeypatch.setattr(worker, "_checked", checked)
    _recover_interrupted(worker, payload, reason="worker lost")
    current = ledger.get_deployment(row.instance)
    assert current.revision == current.checkout_revision == target
    assert current.state == "degraded" and "rollback failed" in current.notes
    assert (
        current.retarget_progress is None
        and "retarget apply" not in current.adapter_unknown_sources
    )
    assert ledger.get_lease(result["lease"]["id"]).released_at is not None


def test_new_retarget_claim_discards_stale_progress(ledger, managed):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET retarget_progress=?",
            (json.dumps({"phase": "promoting", "previous_placement": {"foreign": {}}}),),
        )
    ledger.begin_retarget(ledger.get_deployment(row.instance), "new-worker", "owner", "1h")
    assert ledger.get_deployment(row.instance).retarget_progress is None


@pytest.mark.parametrize("failure", ["unknown", "fingerprint"])
def test_apply_failure_invalidates_fixture_before_lease_release(
    config, ledger, retarget_case, adapter_overrides, monkeypatch, failure
):
    row, source, target, _ = retarget_case
    fixture = seed_fixture(config, ledger, row.revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?,fixture_verification='ok',"
            "target_identity='fake:abc',target_migrations_tree='MISSING'",
            (fixture.id,),
        )
    row = ledger.get_deployment(row.instance)
    worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    result = schedule_retarget(
        worker, row.instance, revision=target, source=source, owner="next", wait=False
    )
    assert result is not None
    payload = json.loads(json.loads(result["job"]["argv"])[-1])
    adapter_overrides(
        **{
            "retarget apply": {"exit_code": 7}
            if failure == "unknown"
            else {
                "json": {
                    "schema": 1,
                    "revision": target,
                    "build_identity": "b",
                    "configuration_fingerprint": "wrong",
                }
            }
        }
    )
    finish = ledger.finish_retarget

    def checked(*a, **kw):
        current = ledger.get_deployment(row.instance)
        assert current.fixture_verification == "pending"
        if failure == "unknown":
            assert "retarget apply" in current.adapter_unknown_sources
        return finish(*a, **kw)

    monkeypatch.setattr(ledger, "finish_retarget", checked)
    assert run_admitted(worker, payload) == 1
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and current.fixture_verification == "pending"
    ledger.record_app_ready(
        row.instance, in_checkout(row.checkout_path, config).ready(row.instance)
    )
    ledger.set_deployment_state(row.instance, "ready")
    assert ledger.get_deployment(row.instance).state != "ready"


def test_reregister_refreshes_failed_destroy_process(ledger, managed, app_repo, config):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET kind='registered',tilt_pid=4242,stack_command='[\"old\"]',"
            "notes='destroy failed: pid mismatch',state='degraded'"
        )
    current = ledger.register_deployment(
        row.instance,
        str(app_repo),
        "owner",
        description=in_checkout(app_repo, config).describe(row.instance),
    )
    assert current.supervisor_pid is current.stack_command is current.notes is None
    assert current.state == "unknown"


@pytest.mark.parametrize("added_collision", [None, "recorded", "listening"])
def test_recorded_ports_are_equal_subset_and_added_ports_are_checked(
    config, ledger, managed, monkeypatch, added_collision
):
    managed()
    if added_collision == "recorded":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET ports=?", (json.dumps({"other": 54321}),))
    monkeypatch.setattr(
        "cobox.core.ports.listening_ports",
        lambda: {54321} if added_collision == "listening" else set(),
    )

    def call():
        check_port_extension(
            {"old": 12345}, {"old": 12345, "new": 54321}, ledger.list_deployments(), "next"
        )

    if added_collision:
        with pytest.raises(ValueError, match="collid|listening"):
            call()
    else:
        call()
    with pytest.raises(AppContractError, match="changed recorded"):
        check_port_extension({"old": 12345}, {"old": 12346}, [], "next")


@pytest.mark.parametrize(
    "state", ["starting", "ready", "degraded", "paused", "retained", "gone", "unknown", "missing"]
)
def test_provider_gate_skips_non_ready_or_missing_targets(
    config, ledger, managed, tmp_path, monkeypatch, state
):
    row = managed()
    manager, _ = _provider_job_manager(tmp_path, ledger, monkeypatch)
    calls = []
    monkeypatch.setattr(
        manager.hooks,
        "provider_check",
        lambda d: calls.append(d.instance) or ("transient", {"reason": "provider unavailable"}),
    )
    job = submit_running(
        ledger,
        config,
        job_class="other",
        owner="owner",
        argv=["work"],
        deployment_instance=row.instance,
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state=?", (state if state != "missing" else "ready",)
        )
    if state == "missing":
        job = replace(job, deployment_instance="absent")
    assert manager._provider_allows_launch(job) == (state != "ready")
    assert bool(calls) == (state == "ready")


def test_interleaved_unknown_events_are_deduplicated_by_key(
    config, ledger, managed, app_repo, adapter_overrides
):
    row = managed()
    for _ in range(3):
        for command in ("ready", "fixture verify"):
            adapter_overrides(**{command: {"exit_code": 7, "stderr": command + " unavailable"}})
            adapter = in_checkout(app_repo, config)
            try:
                adapter.ready(row.instance) if command == "ready" else adapter.fixture_verify(
                    row.instance, app_repo, timeout=1
                )
            except AppContractError as error:
                ledger.note_adapter_unknown(row.instance, error)
    assert len([e for e in ledger.list_events(1000) if e.kind == "adapter.unknown"]) == 2
    assert len([e for e in ledger.list_events(1000) if e.kind == "deployment.adapter_unknown"]) == 2
    for message in ["A", "B", "A", "B"]:
        ledger.append_event_if_changed("provider.check.error", row.instance, message)
        ledger.append_event_if_changed("discovery", "unit", message)
    for kind in ("provider.check.error", "discovery"):
        assert len([e for e in ledger.list_events(1000) if e.kind == kind]) == 4


@pytest.mark.parametrize("state", ["retained", "stopping"])
def test_reconcile_leaves_claimed_lifecycle_rows_alone(config, ledger, managed, monkeypatch, state):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state=?,notes='owned lifecycle'", (state,))
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr(discovery, "ready", lambda d: pytest.fail("scaled/claimed ready"))
    monkeypatch.setattr(
        "cobox.core.runtimes.namespace_exists",
        lambda _config, d: pytest.fail("scaled/claimed namespace"),
    )
    discovery.reconcile(ledger)
    assert ledger.get_deployment(row.instance).state == state


def test_retained_fixture_remove_and_queued_resume_discard_cancel_guards(
    config, ledger, build_case, tmp_path
):
    fixture, row, job = build_case
    _cleanup_failed_build_deployment(config, ledger, fixture, job.id, "prepare failed")
    ledger.finish_job(job.id, "failed", error="prepare failed")
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    with pytest.raises(FixtureError, match="discard"):
        manager.remove(fixture.id)
    Path(fixture.artifacts_dir).mkdir(parents=True, exist_ok=True)
    result = manager.resume(fixture.id)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET state='queued' WHERE id=?", (result["job"]["id"],))
    with pytest.raises(FixtureError):
        manager.discard(fixture.id)
    ledger.finish_job(result["job"]["id"], "cancelled", error="cancelled before start")
    manager.reconcile_build_jobs()
    assert manager.registry.get(fixture.id).state == "failed"
    assert ledger.get_deployment(row.instance).state == "retained"


def test_late_fixture_verification_success_is_ignored_after_replacement(
    config, ledger, managed, app_revision
):
    old = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=old.id)
    new = seed_fixture(config, ledger, app_revision, fixture_id="replacement")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?,fixture_verification='pending'", (new.id,)
        )
    ledger.record_fixture_verification(row.instance, "ok", "late success", expected=row)
    assert ledger.get_deployment(row.instance).fixture_verification == "pending"


def test_reclaimed_fixture_has_no_previous_template_map(config, ledger, app_revision):
    previous = seed_fixture(config, ledger, app_revision)
    registry = FixtureRegistry(ledger.database)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET state='failed' WHERE id=?", (previous.id,))
    from cobox.fixtures.identity import IngestionIdentity

    current, claimed = registry.claim(
        previous.corpus,
        IngestionIdentity(app_revision, previous.identity, previous.migrations_tree),
        Path(previous.artifacts_dir),
        "next",
        "build",
        previous.id,
        "new-job",
    )
    assert claimed and current.template_databases == {}


def test_template_drop_requires_comment_even_for_recorded_historical_name(
    config, ledger, monkeypatch
):
    from cobox.core.ownership import NotOwned, Stamp

    monkeypatch.setattr(fixtures, "postgres_sql", Mock())
    monkeypatch.setattr(fixtures, "database_existence", lambda names, **kw: set(names))
    monkeypatch.setattr(fixtures, "read_database_stamp", lambda *a, **kw: Stamp())
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at,template_databases,owner) "
            "VALUES ('old','c','i','ready','now',?,'box')",
            (json.dumps({"role": "historic_fx_data"}),),
        )
    with pytest.raises(NotOwned, match="carries no cobox stamp"):
        fixtures.drop_template_databases(["historic_fx_data"], config=config)
    monkeypatch.setattr(
        fixtures, "read_database_stamp", lambda *a, **kw: Stamp({"daemon": "box", "fixture": "old"})
    )
    fixtures.drop_template_databases(["historic_fx_data"], config=config)
    assert fixtures.postgres_sql.called


def test_forget_empty_namespace_requires_known_absence_from_discovery(
    config, ledger, app_repo, monkeypatch
):
    ledger.register_deployment("legacy", str(app_repo), "owner")
    (app_repo / "cobox.yaml").unlink()
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [{"instance": "legacy"}])
    with TestClient(
        create_app(config, ledger, discovery=discovery, start_reconciler=False)
    ) as client:
        response = client.post("/api/deployments/legacy/forget")
    assert response.status_code == 409 and "discovery" in response.text
    assert ledger.get_deployment("legacy")


def test_capture_crash_reconcile_cleans_only_recorded_claim_templates(
    config, ledger, app_revision, monkeypatch
):
    fixture = seed_fixture(config, ledger, app_revision, provenance="capture")
    job = submit_running(ledger, config, job_class="ingest", owner="owner", argv=["capture"])
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building',job_id=? WHERE id=?", (job.id, fixture.id)
        )
    ledger.finish_job(job.id, "failed", error="worker killed")
    dropped = []
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda names, **kw: dropped.extend(names)
    )
    monkeypatch.setattr(fixtures, "_terminate_capture_connections", lambda *a, **k: None)
    FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()).reconcile_build_jobs()
    assert dropped == list(fixture.template_databases.values())
    assert FixtureRegistry(ledger.database).get(fixture.id).state == "failed"


@pytest.mark.parametrize("require_default", [False, True])
def test_explicit_resume_accepts_overrides_but_reuse_resume_refuses_them(
    config, ledger, paused, require_default
):
    from cobox.hangar.resume import ResumeError, resume_deployment

    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET configuration_default=0")

    class ReadySnapshot:
        def ready(self, *args):
            return Ready({}, "ready", configuration_default=False)

    if require_default:
        with pytest.raises(ResumeError, match="configuration_default"):
            resume_deployment(config, ledger, "sample", require_default=True)
        assert paused == []
    else:
        result = resume_deployment(config, ledger, "sample", discovery=ReadySnapshot())
        assert result["deployment"]["state"] == "ready"
        assert result["deployment"]["configuration_default"] is False


def test_artifact_copy_excludes_only_qdrant_snapshots(
    provisioner, ledger, app_repo, app_revision, managed
):
    managed()
    fixture = seed_fixture(provisioner.config, ledger, app_revision)
    artifacts = Path(fixture.artifacts_dir)
    for name in ("qdrant-large.snapshot", "app.snapshot", "state.json"):
        (artifacts / name).write_text("{}")
    state = Path(provisioner._copy_fixture_artifacts(fixture.id, "sample", app_repo))
    assert not (state.parent / "qdrant-large.snapshot").exists()
    assert (state.parent / "app.snapshot").exists()


@pytest.mark.parametrize(
    "command,field",
    [
        ("describe", "namespace"),
        ("identity", "identity"),
        ("retarget apply", "revision"),
        ("retarget check", "expected_configuration_fingerprint"),
    ],
)
def test_empty_safety_answers_are_unknown(
    config, ledger, app_repo, adapter_overrides, command, field, managed
):
    managed()
    from cobox.hangar.app import AdapterUnknown

    adapter = in_checkout(app_repo, config)
    calls = {
        "describe": lambda: adapter.describe("sample"),
        "identity": adapter.identity,
        "retarget apply": lambda: adapter.retarget_apply("sample", "target"),
        "retarget check": lambda: adapter.retarget_check(
            "sample", app_repo, namespace="ns", databases={"role": "db"}
        ),
    }
    raw = calls[command]().raw
    adapter_overrides(**{command: {"json": {**raw, field: ""}}})
    with pytest.raises(AdapterUnknown, match="must not be empty"):
        calls[command]()


def test_pre_registration_failure_does_not_delete_an_existing_described_claim(ledger, managed):
    row = managed(deploy_unit_name="worker")
    ledger.set_deployment_state(row.instance, "starting")
    lease = ledger.create_lease(row.instance, "owner", "1h")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET deploy_unit_name='worker', ready_at=NULL")
    ledger.fail_unstarted_deployment(row.instance, "worker")
    assert ledger.get_deployment(row.instance).namespace == row.namespace
    assert ledger.get_lease(lease.id).released_at is None


@pytest.mark.parametrize("difference", ["fingerprint", "vector", "removed_index"])
def test_qdrant_spec_evidence_refuses_corruption_and_non_additive_changes(difference):
    from cobox.fixtures import qdrant as q

    spec = {"vectors": {"size": 8, "distance": "Cosine"}, "payload_indexes": {"tenant": "keyword"}}
    entry = {"spec": spec, "config_fingerprint": q._digest(q._declared_spec(1, 1, spec))}
    target = json.loads(json.dumps(spec))
    if difference == "fingerprint":
        entry["config_fingerprint"] = "wrong"
    elif difference == "vector":
        target["vectors"]["size"] = 16
    else:
        target["payload_indexes"] = {}
    with pytest.raises(q.QdrantFixtureError, match="fingerprint|non-additive"):
        q.added_payload_indexes(entry, target)


@pytest.mark.parametrize("failed_action", ["share", "resume"])
def test_refused_reuse_candidate_falls_through_without_leaking_a_lease(
    provisioner, ledger, managed, app_revision, monkeypatch, failed_action
):
    fixture = seed_fixture(provisioner.config, ledger, app_revision)
    first = managed(
        instance="first",
        fixture_id=fixture.id,
        target_identity="fake:abc",
        target_migrations_tree="MISSING",
    )
    second = managed(
        instance="second",
        fixture_id=fixture.id,
        target_identity="fake:abc",
        target_migrations_tree="MISSING",
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET revision=?", (app_revision,))
    first, second = ledger.get_deployment(first.instance), ledger.get_deployment(second.instance)
    placements = [
        {"action": failed_action, "deployment": first.as_dict()},
        {"action": "share", "deployment": second.as_dict()},
    ]
    if failed_action == "resume":
        ledger.set_deployment_state(first.instance, "paused")
        placements[0]["deployment"] = ledger.get_deployment(first.instance).as_dict()
        from cobox.hangar.resume import ResumeError

        monkeypatch.setattr(
            "cobox.hangar.provision.resume_deployment", Mock(side_effect=ResumeError("refused"))
        )
    lease_fn = qdrant_memory.lease_deployment
    leases = []

    def lease(*args, **kw):
        value = lease_fn(*args, **kw)
        leases.append(value)
        if args[2] == first.instance:
            ledger.set_deployment_state(first.instance, "degraded")
        return value

    monkeypatch.setattr(qdrant_memory, "lease_deployment", lease)
    from cobox.hangar.reuse import ReuseDecision

    decision = ReuseDecision(
        **{
            "fixture": fixture.as_dict(),
            "fixture_drift": {"summary": "reuse", "target_revision": app_revision},
            "blockers": [],
        }
    )
    decision.placements = placements
    result = provisioner.reuse_fixture_deployment(
        decision, revision=app_revision, source=Path(first.checkout_path), owner="new", ttl="1h"
    )
    assert result["deployment"]["instance"] == second.instance
    assert all(ledger.get_lease(item.id).released_at is not None for item in leases[:-1])


def test_definite_readiness_timeout_keeps_startup_slot(
    provisioner, ledger, app_repo, adapter_overrides
):
    provisioner.readiness_timeout = 0.01
    adapter_overrides(ready={"json": {"schema": 1, "state": "starting", "reason": "not ready"}})
    result = provisioner.deploy(
        revision="HEAD", instance="sample", owner="owner", ttl="1h", checkout=app_repo
    )
    assert result["deployment"]["state"] == "degraded"
    assert ledger.list_jobs()[0].slot_released_at is None


def test_retarget_requires_an_enabled_build_slot(
    config, ledger, managed, app_repo, app_revision, monkeypatch
):
    from cobox.hangar.reuse import _placements

    fixture = seed_fixture(config, ledger, app_revision)
    managed(fixture_id=fixture.id)
    from cobox.core.config import Classes

    disabled_build = config.classes.as_dict() | {
        "build": {"priority": "foreground", "enabled": False}
    }
    config = replace(config, classes=Classes(**disabled_build))
    monkeypatch.setattr(
        "cobox.hangar.retarget.candidate_check",
        lambda *a, **k: pytest.fail("retarget with no build slots"),
    )
    assert (
        _placements(
            ledger,
            config,
            "different",
            fixture,
            "fastbuild",
            None,
            app_repo,
            None,
            True,
            emit_events=False,
        )
        == []
    )


def test_runtime_exit_two_names_the_checkout_when_sha_is_unknown(
    config, ledger, app_repo, adapter_overrides
):
    adapter_overrides(ready={"exit_code": 2})
    with pytest.raises(AppContractError) as error:
        in_checkout(app_repo, config).ready("sample")
    assert "adapter at None" not in str(error.value) and str(app_repo) in str(error.value)


@pytest.mark.parametrize("status", ["ok", "failed"])
def test_unresolved_evidence_cannot_become_a_definitive_verification(ledger, managed, status):
    row = managed(fixture_id="fixture")
    ledger.record_fixture_verification(row.instance, "pending", "awaiting verification")
    ledger.note_adapter_unknown(row.instance, "missing evidence", source="fixture verify")
    ledger.record_fixture_verification(row.instance, status, "late state write")
    assert ledger.get_deployment(row.instance).fixture_verification == "pending"
    ledger.set_deployment_state(row.instance, "degraded", notes="retained uncertainty")
    ledger.set_deployment_state(row.instance, "ready")
    assert ledger.get_deployment(row.instance).state == "degraded"


@pytest.mark.parametrize("writer", ["state", "detached", "resume", "retarget"])
def test_failed_attachment_survives_every_readiness_writer(ledger, managed, writer):
    from cobox.core.ledger import LedgerError

    row = managed(fixture_id="fixture")
    if writer == "resume":
        ledger.begin_pause(row.instance)
        ledger.record_pause_resources(row.instance, [], [])
        ledger.complete_pause(row.instance)
        ledger.begin_resume(row.instance)
    elif writer == "retarget":
        assert (
            ledger.begin_retarget(row, "worker", "owner", "1h").deployment_instance == row.instance
        )
    elif writer == "detached":
        ledger.set_supervisor_attachment(row.instance, False)
    ledger.record_fixture_verification(row.instance, "failed", "count mismatch")
    if writer == "state":
        ledger.set_deployment_state(row.instance, "ready")
    elif writer == "detached":
        ledger.record_detached_readiness(row.instance, "ready", None, "new", "build")
    elif writer == "resume":
        with pytest.raises(LedgerError):
            ledger.complete_resume(row.instance)
    else:
        ledger.finish_retarget(row.instance, "worker", state="ready", values={"notes": "ready"})
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and current.fixture_verification == "failed"


def test_process_mismatch_precedes_supervisor_stop(provisioner, ledger, managed, monkeypatch):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET kind='registered'")
    monkeypatch.setattr(
        provisioner, "_stop_recorded_stack", Mock(side_effect=ProvisionError("PID mismatch"))
    )
    stop = Mock()
    monkeypatch.setattr("cobox.core.units.stop", stop)
    with pytest.raises(ProvisionError, match="PID mismatch"):
        provisioner.destroy(row.instance)
    stop.assert_not_called()
    assert ledger.get_deployment(row.instance).notes.startswith("destroy failed")


@pytest.mark.parametrize("changed", ["namespace", "databases", "alias_prefix", "not-ready"])
def test_capture_refuses_changed_or_unready_source_before_freezing(
    config, ledger, managed, app_revision, app_repo, adapter_overrides, monkeypatch, changed
):
    from cobox.hangar.app.runtime import in_checkout

    row = managed()
    fixture = seed_fixture(config, ledger, app_revision)
    description = in_checkout(app_repo).describe(row.instance).raw
    if changed == "namespace":
        description["namespace"] = "different"
    elif changed == "databases":
        description["databases"] = {"other": "someone_else"}
    else:
        description["qdrant"] = {"alias_prefix": "other_", "collections": []}
    if changed == "not-ready":
        ledger.record_app_description(row.instance, in_checkout(app_repo).describe(row.instance))
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET qdrant=?", (json.dumps(description["qdrant"]),)
            )
        row = ledger.get_deployment(row.instance)
    adapter_overrides(
        describe={"json": description}, ready={"json": {"schema": 1, "state": "starting"}}
    )
    monkeypatch.setattr(fixtures, "freeze_databases", lambda *a, **k: pytest.fail("unsafe freeze"))
    with pytest.raises(FixtureError, match="source names|not ready"):
        fixtures._publish_evidence(config, ledger, fixture, row, {}, prepare={}, verify={})


def test_registration_manifest_io_or_yaml_errors_leave_record_unchanged(
    config, ledger, managed, app_repo
):
    row = managed()
    (app_repo / "cobox.yaml").write_text("schema: [broken")
    with TestClient(create_app(config)) as client:
        response = client.post(
            "/api/deployments/register",
            json={"instance": row.instance, "checkout": str(app_repo), "owner": "owner"},
        )
    assert response.status_code == 409
    assert not ledger.get_deployment(row.instance).legacy


def test_short_inspection_paths_do_not_repeat_same_unknown_events(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    from cobox.hangar.app import AdapterUnknown
    from cobox.hangar.app.runtime import at_revision

    adapter_overrides(identity={"exit_code": 7})
    for _ in range(2):
        with (
            at_revision(app_repo, app_revision, config.state_dir, config) as adapter,
            pytest.raises(AdapterUnknown),
        ):
            adapter.identity()
    assert len([e for e in ledger.list_events(100) if e.kind == "adapter.unknown"]) == 1


@pytest.mark.parametrize(
    "field", ["database", "alias_prefix", "family", "checkout", "state_file", "revision"]
)
def test_empty_resource_names_paths_and_readiness_facts_are_unknown(
    config, app_repo, adapter_overrides, field
):
    from cobox.hangar.app import AdapterUnknown

    adapter = in_checkout(app_repo, config)
    if field in {"database", "alias_prefix", "family"}:
        raw = adapter.describe("sample").raw
        if field == "database":
            raw["databases"] = {"role": ""}
        else:
            raw["qdrant"] = {
                "alias_prefix": "prefix_",
                "collections": [{"family": "docs", "spec": {}}],
            }
            if field == "family":
                raw["qdrant"]["collections"][0][field] = ""
            else:
                raw["qdrant"][field] = ""
        command, call = "describe", lambda: adapter.describe("sample")
    elif field == "checkout":
        raw = {"schema": 1, "stacks": [{"instance": "sample", "checkout": "", "pid": 42}]}
        command, call = "discover", adapter.discover
    elif field == "revision":
        raw = {"schema": 1, "state": "ready", "revision": ""}
        command, call = "ready", lambda: adapter.ready("sample")
    else:
        raw = adapter.fixture_recipe("corpus").raw | {"state_file": ""}
        command, call = "fixture recipe", lambda: adapter.fixture_recipe("corpus")
    adapter_overrides(**{command: {"json": raw}})
    with pytest.raises(AdapterUnknown):
        call()


@pytest.mark.parametrize("flag", [None, "--strict", "--schedule-window"])
def test_cli_retarget_check_uses_requested_target_and_refuses_unsupported_policy(
    ledger, config, managed, history, monkeypatch, capsys, flag
):
    from cobox import cli
    from cobox.hangar.app import Adapter
    from cobox.hangar.app.results import RetargetCheck

    source, old, target, _ = history
    current = managed()
    monkeypatch.setattr(cli, "load_config", lambda **kw: config)
    calls = []

    def check(self, instance, checkout, **options):
        calls.append(self.sha)
        assert self.sha == target and git(self.checkout, "rev-parse", "HEAD") == target
        assert (
            options["namespace"] == current.namespace and options["databases"] == current.databases
        )
        assert options["wait"] == 0
        return RetargetCheck({"schema": 1}, True, {})

    monkeypatch.setattr(Adapter, "retarget_check", check)
    args = ["check", current.instance, "--retarget-safe", "--rev", target, "--repo", str(source)]
    if flag:
        args += [flag] + (["1s"] if flag == "--schedule-window" else [])
    assert cli.main(args) == (1 if flag else 0)
    assert calls == ([] if flag else [target])
    if flag:
        assert "unsupported" in capsys.readouterr().err


@pytest.mark.parametrize("state", ["ready", "paused"])
@pytest.mark.parametrize("status", [None, "pending", "failed"])
def test_missing_or_failed_attachment_is_never_offered_for_reuse_without_qdrant(
    config, ledger, managed, app_repo, app_revision, qdrant_promotion_shim, state, status
):
    from cobox.hangar.reuse import _placements

    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(
        fixture_id=fixture.id,
        target_migrations_tree=fixture.migrations_tree,
        target_identity=fixture.identity,
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state=?,fixture_verification=?", (state, status))
    assert not _placements(
        ledger,
        config,
        row.revision,
        fixture,
        row.build_mode,
        row.instance,
        app_repo,
        None,
        False,
        emit_events=False,
    )
    with pytest.raises(RuntimeError):
        qdrant_promotion_shim(config, ledger, row.instance)


def test_own_stopped_start_job_preserves_unknown_starting_state(
    provisioner, ledger, managed, config
):
    row = managed(deploy_unit_name="worker")
    ledger.set_deployment_state(row.instance, "starting")
    ledger.note_adapter_unknown(row.instance, "deadline unknown", source="ready")
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
    )
    ledger.finish_job(job.id, "failed", error="supervisor stopped")
    lease = ledger.create_lease(row.instance, "owner", "1h")
    assert provisioner._wait_ready(row.instance, job.id)[0] == "degraded"
    assert ledger.get_lease(lease.id).released_at is None


def test_pre_registration_port_failure_allows_same_name_retry(
    provisioner, ledger, app_repo, monkeypatch
):
    original = provisioner._prepare_checkout
    observed = []

    def prepare(*args):
        current = ledger.get_deployment("sample")
        observed.append(current.checkout_path)
        assert current.checkout_path == str(app_repo)
        return original(*args)

    monkeypatch.setattr(provisioner, "_prepare_checkout", prepare)
    with monkeypatch.context() as patch:
        patch.setattr(
            "cobox.hangar.provision.check_ports", Mock(side_effect=ValueError("port collision"))
        )
        with pytest.raises(ProvisionError, match="port collision"):
            provisioner.deploy(
                revision="HEAD", instance="sample", owner="owner", ttl="1h", checkout=app_repo
            )
    assert not ledger.list_deployments()
    result = provisioner.deploy(
        revision="HEAD", instance="sample", owner="owner", ttl="1h", checkout=app_repo
    )
    assert result["deployment"]["state"] == "ready" and len(observed) == 2


@pytest.mark.parametrize("artifacts", [None, ""])
def test_missing_artifact_path_refuses_before_clone_or_start(
    provisioner, ledger, app_repo, app_revision, monkeypatch, artifacts
):
    fixture = seed_fixture(provisioner.config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET artifacts_dir=?", (artifacts,))
    monkeypatch.setattr(
        "cobox.hangar.provision.clone_fixture_databases",
        lambda *a, **k: pytest.fail("missing-artifact clone"),
    )
    with pytest.raises(ProvisionError, match="artifacts directory"):
        provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            checkout=app_repo,
            fixture=fixture.id,
            reuse_decision={},
        )
    assert not ledger.list_deployments() and not ledger.list_jobs()


@pytest.mark.parametrize("command", ["fixture prepare", "fixture verify", "fixture evidence"])
def test_unknown_build_evidence_retains_deployment_and_live_builder_lease(
    worker_case, ledger, app_repo, adapter_overrides, command
):
    config, manager, calls, dropped, schedule = worker_case
    fixture, job = schedule()
    adapter_overrides(**{command: {"exit_code": 7}})
    assert fixtures._worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    row = ledger.get_deployment(fixture.built_from_instance)
    assert row.adapter_unknown and command in row.adapter_unknown_sources
    assert row.state == "retained"
    assert any(item["status"] == "active" for item in ledger.list_leases())
    assert "stop" not in [json.loads(line)["command"] for line in calls.read_text().splitlines()]


def test_provider_hook_errors_deduplicate_interleaved_reasons(tmp_path, ledger, monkeypatch):
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    job = ledger.create_job(
        "provider",
        "eval",
        "owner",
        ["work"],
        cwd=None,
        env_keys=[],
        unit_name="work",
        log_path=None,
        deployment_instance="sample",
        detach=False,
    )
    for message in ("A", "B", "A", "B"):
        manager._provider_results.clear()
        monkeypatch.setattr(
            manager.hooks, "provider_check", Mock(side_effect=RuntimeError(message))
        )
        assert not manager._provider_allows_launch(job)
    assert len([e for e in ledger.list_events(100) if e.kind == "provider.check.error"]) == 4


def test_missing_unit_names_do_not_exempt_paid_work(tmp_path, ledger, monkeypatch):
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET unit_name=NULL")
    job = ledger.create_job(
        "missing-unit",
        "eval",
        "owner",
        ["work"],
        cwd=None,
        env_keys=[],
        unit_name="work",
        log_path=None,
        deployment_instance="sample",
        detach=False,
    )
    monkeypatch.setattr(
        manager.hooks, "provider_check", Mock(return_value=("transient", {"reason": "busy"}))
    )
    assert not manager._provider_allows_launch(replace(job, unit_name=None))
    manager.hooks.provider_check.assert_called_once()


@pytest.mark.parametrize("state", ["ready", "paused"])
def test_clean_manifest_requires_matching_offline_description_before_recovery_or_stop(
    provisioner, ledger, managed, app_repo, adapter_overrides, monkeypatch, state
):
    row = managed()
    ledger.set_deployment_state(row.instance, state)
    ledger.note_adapter_unknown(row.instance, "invalid manifest", source="manifest")
    description = in_checkout(app_repo).describe(row.instance).raw
    adapter_overrides(describe={"json": description | {"namespace": "different"}})
    Discovery.classify_legacy(ledger)
    current = ledger.get_deployment(row.instance)
    assert not current.legacy and current.adapter_unknown_sources.keys() == {"describe"}
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.stop", lambda *a, **kw: pytest.fail("unknown resource stop")
    )
    with pytest.raises(ProvisionError, match="recorded resources"):
        provisioner.destroy(row.instance)
    assert ledger.get_deployment(row.instance).namespace == row.namespace
    adapter_overrides()
    Discovery.classify_legacy(ledger)
    assert not ledger.get_deployment(row.instance).adapter_unknown


def test_unknown_ready_during_fixture_selection_holds_gc(
    config, ledger, managed, app_repo, app_revision, adapter_overrides
):
    from cobox.hangar.reuse import _placements

    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(
        fixture_id=fixture.id,
        target_migrations_tree=fixture.migrations_tree,
        target_identity=fixture.identity,
    )
    adapter_overrides(ready={"exit_code": 7})
    assert not _placements(
        ledger,
        config,
        row.revision,
        fixture,
        row.build_mode,
        row.instance,
        app_repo,
        None,
        False,
        emit_events=False,
    )
    assert ledger.get_deployment(row.instance).adapter_unknown_sources.keys() == {"ready"}
    assert not ledger.gc_candidates("1s", namespace_names=set(), pr_state=lambda _: {})


def test_manifest_read_error_during_start_keeps_lease_and_can_recover(
    provisioner, ledger, app_repo, monkeypatch
):
    original = provisioner.discovery.ready
    count = 0

    def unreadable(row):
        nonlocal count
        count += 1
        raise AppContractError("manifest is temporarily unreadable")

    monkeypatch.setattr(provisioner.discovery, "ready", unreadable)
    provisioner.readiness_timeout = 0.01
    result = provisioner.deploy(
        revision="HEAD", instance="sample", owner="owner", ttl="1h", checkout=app_repo
    )
    row = ledger.get_deployment("sample")
    assert count and row.state == "starting" and row.adapter_unknown_sources.keys() == {"manifest"}
    assert ledger.get_lease(result["lease"]["id"]).released_at is None
    monkeypatch.setattr(provisioner.discovery, "ready", original)
    Discovery.classify_legacy(ledger)
    assert not ledger.get_deployment(row.instance).adapter_unknown


@pytest.mark.parametrize("payload", [{}, {"items": None}, {"items": [{"metadata": {"name": ""}}]}])
def test_missing_namespace_inventory_cannot_authorize_gc(
    config, ledger, managed, monkeypatch, payload
):
    from cobox.hangar.gc import GarbageCollector

    row = managed()
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "_json_command", lambda *a, **k: payload)
    monkeypatch.setattr("cobox.hangar.unclaimed.inventory", lambda *_: [])
    worker = Provisioner(config, ledger, discovery)
    monkeypatch.setattr(
        worker, "_destroy", lambda *a, **k: pytest.fail("unknown inventory destroy")
    )
    result = GarbageCollector(config, ledger, discovery, worker).collect()
    assert result["deployments"] == []
    assert any("could not list namespaces" in error for error in result["errors"])
    assert ledger.get_deployment(row.instance).state == "ready"


@pytest.mark.parametrize("stdout", ["", "ActiveState=unknown\n"])
def test_missing_unit_state_keeps_starting_row_and_lease(
    config, ledger, managed, monkeypatch, stdout
):
    from subprocess import CompletedProcess

    row = managed(deploy_unit_name="worker")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting',deploy_unit_name='worker',"
            "readiness_state=NULL,ready_at=NULL,"
            "created_at='2000-01-01T00:00:00Z'"
        )
    lease = ledger.create_lease(row.instance, "owner", "1h")
    discovery = Discovery(config)
    monkeypatch.setattr(
        "cobox.hangar.discovery.shell.run", lambda *a, **k: CompletedProcess([], 0, stdout, "")
    )
    for _ in range(2):
        discovery.reconcile_deploy_requests(ledger)
    assert ledger.get_deployment(row.instance).state == "starting"
    assert ledger.get_lease(lease.id).released_at is None
    assert len([event for event in ledger.list_events(100) if event.kind == "discovery"]) == 1
