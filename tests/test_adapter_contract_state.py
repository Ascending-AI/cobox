"""Keep unknown observations separate from lifecycle failures and resource ownership."""

import json
import shutil
from dataclasses import replace

import pytest
from app_support import seed_fixture, submit_running
from fastapi.testclient import TestClient
from test_jobs import _provider_job_manager
from test_provision import provisioner as provisioner

from cobox.core.models import deployment_ingress_url
from cobox.daemon import create_app
from cobox.hangar.app import AdapterUnknown, AppContractError, read_manifest
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.provider_check import check_provider_routes


def discovered(row, pid=123):
    return dict(instance=row.instance, checkout=row.checkout_path, pid=pid, ui_port=None)


@pytest.mark.parametrize("job_class", ["eval", "ingest", "build", "other", "custom"])
def test_legacy_provider_is_unavailable_and_never_holds_jobs(
    config, ledger, managed, monkeypatch, tmp_path, job_class
):
    row = managed()
    ledger.mark_legacy(row.instance)
    row = ledger.get_deployment(row.instance)
    monkeypatch.setattr(
        "cobox.hangar.provider_check.in_checkout", lambda *a: pytest.fail("legacy adapter")
    )
    assert check_provider_routes(row, ledger)[0] == "unavailable"
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    job = ledger.create_job(
        "legacy-job",
        job_class,
        "owner",
        ["true"],
        cwd=None,
        env_keys=[],
        unit_name="paid-unit",
        log_path=None,
        deployment_instance=row.instance,
        detach=False,
    )
    assert manager._provider_allows_launch(job)
    assert ledger.get_job(job.id).held_reason is None


@pytest.mark.parametrize("state", ["ready", "paused", "retained"])
def test_manifest_unknown_recovers_offline_without_polling_ready(
    config, ledger, managed, app_repo, monkeypatch, state
):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state=? WHERE instance=?", (state, row.instance))
    manifest = app_repo / "cobox.yaml"
    saved = manifest.read_text()
    manifest.write_text("schema: [")
    Discovery.classify_legacy(ledger)
    current = ledger.get_deployment(row.instance)
    assert not current.legacy and current.adapter_unknown_source == "manifest"
    manifest.write_text(saved)
    monkeypatch.setattr("cobox.hangar.app.Adapter.ready", lambda *a: pytest.fail("offline ready"))
    Discovery.classify_legacy(ledger)
    current = ledger.get_deployment(row.instance)
    assert current.state == state and not current.adapter_unknown
    assert current.adapter_unknown_reason is current.adapter_unknown_source is None


@pytest.mark.parametrize("state", ["paused", "retained"])
def test_scaled_down_describe_does_not_clear_readiness_unknown(config, ledger, managed, state):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state=? WHERE instance=?", (state, row.instance))
    ledger.note_adapter_unknown(row.instance, "temporary ready", source="ready")
    Discovery.classify_legacy(ledger)
    assert ledger.get_deployment(row.instance).state == state
    assert ledger.get_deployment(row.instance).adapter_unknown_sources == {
        "ready": "temporary ready"
    }


@pytest.mark.parametrize(
    "field", ["namespace", "release", "app_host", "databases", "ports", "qdrant"]
)
def test_legacy_promotion_refuses_changed_recorded_names(
    config, ledger, managed, adapter_overrides, app_repo, field
):
    row = managed()
    raw = in_checkout(app_repo, config).describe(row.instance).raw
    # Give the row known ports and an alias prefix so both have positive identities.
    raw = {**raw, "qdrant": {"alias_prefix": "recorded_", "collections": []}}
    from cobox.hangar.app.results import Describe, parse_result

    ledger.record_app_description(row.instance, parse_result(Describe, raw))
    ledger.mark_legacy(row.instance)
    lease = ledger.create_lease(row.instance, "reader", "1h")
    before = ledger.get_deployment(row.instance).as_dict()
    raw[field] = {
        "namespace": "changed",
        "release": "changed",
        "app_host": "changed.test",
        "databases": {"new": "wrong"},
        "ports": {"web": 54321},
        "qdrant": {"alias_prefix": "changed_", "collections": []},
    }[field]
    adapter_overrides(describe={"json": raw})
    Discovery.classify_legacy(ledger)
    Discovery.classify_legacy(ledger)
    assert ledger.get_deployment(row.instance).as_dict() == before
    assert ledger.get_lease(lease.id).released_at is None
    events = [e for e in ledger.list_events() if e.kind == "deployment.contract_conflict"]
    assert len(events) == 1 and field in events[0].message


@pytest.mark.parametrize("empty", [False, True])
def test_legacy_promotion_accepts_matching_or_empty_names(config, ledger, managed, app_repo, empty):
    row = managed()
    description = in_checkout(app_repo, config).describe(row.instance)
    ledger.record_app_description(row.instance, description)
    if empty:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET namespace='', release='', app_host='', "
                "databases='{}', ports='{}', qdrant=NULL"
            )
    ledger.mark_legacy(row.instance)
    Discovery.classify_legacy(ledger)
    current = ledger.get_deployment(row.instance)
    assert not current.legacy and current.databases == description.databases
    assert current.namespace == description.namespace and current.ports == description.ports


def test_unknown_discover_only_skips_adoption_and_gone_marking(
    config, ledger, managed, app_repo, monkeypatch, adapter_overrides
):
    row = managed()
    other = managed(instance="other", deploy_unit_name="stopped-deploy")
    ledger.set_deployment_state(other.instance, "starting")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET ready_at=NULL, created_at='2000-01-01T00:00:00Z' "
            "WHERE instance=?",
            (other.instance,),
        )
    lease = ledger.create_lease(other.instance, "owner", "1h")
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        unit_name=row.unit_name,
        detach=True,
    )
    discovery = Discovery(replace(config, repository=app_repo))
    monkeypatch.setattr(
        "cobox.core.runtimes.namespace_exists", lambda *a: pytest.fail("gone observation")
    )
    monkeypatch.setattr(discovery, "_unit_running", lambda *a: False)
    monkeypatch.setattr(ledger, "mark_missing_gone", lambda *a: pytest.fail("unknown gone"))
    adapter_overrides(discover={"exit_code": 7})
    result = discovery.reconcile(ledger)
    assert result["discovered"] == result["gone"] == []
    assert ledger.get_deployment(row.instance).state == "ready"
    assert ledger.get_job(job.id).slot_released_at is not None
    assert ledger.get_deployment(other.instance).state == "ready"
    assert ledger.get_lease(lease.id).released_at is None


def test_degraded_deploy_does_not_flap_or_repeat_events(
    config, ledger, managed, app_repo, monkeypatch, adapter_overrides
):
    row = managed(deploy_unit_name="stopped-deploy")
    ledger.set_deployment_state(row.instance, "starting")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET deploy_unit_name='stopped-deploy', ready_at=NULL, "
            "created_at='2000-01-01T00:00:00Z'"
        )
    discovery = Discovery(replace(config, repository=app_repo))
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [discovered(row)])
    monkeypatch.setattr(discovery, "_unit_running", lambda *a: False)
    adapter_overrides(
        ready={"json": {"schema": 1, "state": "starting", "reason": "namespace has no deployments"}}
    )
    discovery.reconcile(ledger)
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and "stopped before readiness" in current.notes
    initial_changes = [
        e
        for e in ledger.list_events(1000)
        if e.kind in {"deployment.starting", "deployment.degraded"}
    ]
    for _ in range(3):
        discovery.reconcile(ledger)
    assert ledger.get_deployment(row.instance).state == "degraded"
    assert ledger.get_deployment(row.instance).notes == current.notes
    changes = [
        e
        for e in ledger.list_events(1000)
        if e.kind in {"deployment.starting", "deployment.degraded"}
    ]
    assert changes == initial_changes
    adapter_overrides()
    discovery.reconcile(ledger)
    # An orphan with no admitted start job has health degradation, not a
    # clock verdict. A readable ready answer can recover it.
    assert ledger.get_deployment(row.instance).state == "ready"
    assert ledger.get_deployment(row.instance).readiness_failure is None
    ready_events = [e for e in ledger.list_events(1000) if e.kind == "deployment.ready"]
    discovery.reconcile(ledger)
    assert [e for e in ledger.list_events(1000) if e.kind == "deployment.ready"] == ready_events


@pytest.mark.parametrize("command", ["ready", "fixture check-attached", "fixture verify"])
def test_unknown_attachment_never_becomes_failure_or_gc_candidate(
    provisioner, ledger, app_repo, app_revision, monkeypatch, adapter_overrides, command
):
    fixture = seed_fixture(provisioner.config, ledger, app_revision, provenance="capture")
    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", lambda *a, **k: None)
    adapter_overrides(**{command: {"exit_code": 7, "stderr": "temporary adapter failure"}})
    kwargs = dict(
        revision="HEAD",
        instance="sample",
        owner="owner",
        ttl="1h",
        checkout=app_repo,
        fixture=fixture.id,
        reuse_decision={},
        deploy_unit_name="deploy-worker",
    )
    if command == "ready":
        result = provisioner.deploy(**kwargs)
        assert result["deployment"]["state"] == "starting"
    else:
        with pytest.raises(RuntimeError):
            provisioner.deploy(**kwargs)
    current = ledger.get_deployment("sample")
    assert current.adapter_unknown and current.fixture_verification == "pending"
    assert not provisioner.receipt_store.list(fixture.id)
    leases = ledger.list_leases()
    ledger.degrade_stopped_deploy("sample", "deploy-worker", "stopped before readiness")
    assert ledger.list_leases() == leases
    # A healthy app cannot repair uncertainty about fixture verification.
    if command != "ready":
        from cobox.hangar.app.results import Ready

        ledger.record_app_ready("sample", Ready({}, "ready", configuration_default=True))
        assert ledger.get_deployment("sample").adapter_unknown
    # Remove lease, startup and job exclusions: uncertainty must hold GC by itself.
    ledger.release_all_deployment_leases("sample")
    for job in ledger.list_jobs():
        ledger.finish_job(job.id, "succeeded")
    ledger.set_deployment_state("sample", "degraded", notes="supervisor exited")
    assert (
        ledger.gc_candidates(
            "1s", namespace_names=set(), protected=(), pr_state=lambda d: pytest.fail("unknown GC")
        )
        == []
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET adapter_unknown=0 WHERE instance='sample'")
    eligible = ledger.gc_candidates(
        "1s", namespace_names=set(), protected=(), pr_state=lambda d: {}
    )
    assert [row.instance for row, _ in eligible] == ["sample"]


def test_unknown_events_are_deduplicated_per_subject_and_reason(
    config, ledger, managed, app_repo, app_revision, adapter_overrides
):
    from cobox.hangar.app.runtime import at_revision

    row = managed()
    for stderr in ("same", "same", "changed"):
        adapter_overrides(
            ready={"exit_code": 7, "stderr": stderr}, identity={"exit_code": 7, "stderr": stderr}
        )
        adapter = in_checkout(app_repo, config)
        with pytest.raises(AdapterUnknown) as error:
            adapter.ready(row.instance)
        ledger.note_adapter_unknown(row.instance, error.value)
        with (
            at_revision(app_repo, app_revision, config.state_dir, config) as inspection,
            pytest.raises(AdapterUnknown),
        ):
            inspection.identity()
    events = ledger.list_events(1000)
    assert (
        len([e for e in events if e.kind == "adapter.unknown" and e.subject == row.instance]) == 2
    )
    assert (
        len([e for e in events if e.kind == "adapter.unknown" and e.subject == app_revision]) == 2
    )
    assert len([e for e in events if e.kind == "deployment.adapter_unknown"]) == 1
    ledger.note_adapter_unknown(row.instance, "different reason", source="manifest")
    assert len([e for e in ledger.list_events() if e.kind == "deployment.adapter_unknown"]) == 2


@pytest.mark.parametrize(
    ("host", "raw", "base", "expected"),
    [
        ("app.test", "http://127.0.0.1:8088", "http://app.test", "http://app.test:8088"),
        ("other.test", "http://shared.test:9000", "http://other.test", "http://other.test:9000"),
        ("", "http://shared.test:9000", "", "http://shared.test:9000"),
        ("app.test", None, "http://app.test", "http://app.test"),
    ],
)
def test_ingress_compatibility_projects_host_and_reported_port(host, raw, base, expected):
    assert deployment_ingress_url(host, raw, base) == expected


def test_ingress_api_preserves_raw_shared_value(config, ledger, managed):
    row = managed()
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        result = client.get(f"/api/deployments/{row.instance}").json()
    assert result["ingress_url"] == "http://sample.test:8088"
    assert result["shared_ingress_url"] == "http://127.0.0.1:8088"


@pytest.mark.parametrize("protected_by", ["ledger", "config"])
@pytest.mark.parametrize("legacy", [False, True])
def test_forget_refuses_protected_rows(config, ledger, managed, protected_by, legacy):
    row = managed()
    if legacy:
        ledger.mark_legacy(row.instance)
    if protected_by == "ledger":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET protected=1")
    else:
        ledger.config = replace(config, protected=(row.instance,))
    with pytest.raises(ValueError, match="protected"):
        ledger.forget_deployment(row.instance, namespace_live=False)
    assert ledger.get_deployment(row.instance).instance == row.instance


def test_missing_checkout_is_not_legacy_and_can_be_marked_gone(
    config, ledger, managed, app_repo, monkeypatch
):
    row = managed()
    shutil.rmtree(app_repo)
    with pytest.raises(AppContractError, match="cobox forget"):
        read_manifest(app_repo)
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda *a: False)
    result = discovery.reconcile(ledger)
    assert result["gone"] == [row.instance]
    assert not ledger.get_deployment(row.instance).legacy


def test_schema_precedes_unknown_future_keys(app_repo):
    (app_repo / "cobox.yaml").write_text("schema: 2\nnew_future_key: true\n")
    with pytest.raises(AppContractError, match="run cobox update"):
        read_manifest(app_repo)


@pytest.mark.parametrize("collision", ["recorded", "listening"])
def test_register_checks_all_declared_ports(
    config, ledger, app_repo, managed, monkeypatch, collision
):
    if collision == "recorded":
        managed()
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET ports=?", (json.dumps({"other": 12345}),))
    else:
        monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: {12345})
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        response = client.post(
            "/api/deployments/register",
            json={"instance": "new", "checkout": str(app_repo), "owner": "owner"},
        )
    if collision == "recorded":
        assert response.status_code == 409 and "port" in response.json()["detail"].lower()
        assert all(row["instance"] != "new" for row in ledger.list_deployments())
    else:
        assert response.status_code == 201  # Registration observes a stack already running.
        assert response.json()["ports"] == {"web": 12345}


def test_reconcile_expected_guard_keeps_concurrent_pause(
    config, ledger, managed, app_repo, monkeypatch
):
    row = managed()
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [discovered(row)])
    original = discovery.ready

    def ready(current):
        ledger.begin_pause(current.instance)
        return original(current)

    monkeypatch.setattr(discovery, "ready", ready)
    discovery.reconcile(ledger)
    assert ledger.get_deployment(row.instance).state == "stopping"
    assert ledger.get_deployment(row.instance).notes == "pause requested"
    assert any(e.kind == "deployment.state_change_skipped" for e in ledger.list_events())
