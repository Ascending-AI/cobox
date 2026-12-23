"""Attach, verification and reuse behaviour through the fake application."""

import json
import socket
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest
from app_support import git, qdrant_declaration, seed_fixture, submit_running
from fastapi.testclient import TestClient
from test_adapter_flows import retarget_case as retarget_case
from test_provision import provisioner as provisioner

from cobox.core.ledger import INSTANCE_RE, LedgerError
from cobox.daemon import create_app
from cobox.fixtures import qdrant as qdrant_fixtures
from cobox.fixtures.identity import IngestionIdentity, comparable
from cobox.fixtures.manager import FixtureError, FixtureRegistry, _cleanup_failed_build_deployment
from cobox.hangar.app.runtime import check_port_extension, in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner, ProvisionError
from cobox.hangar.retarget import candidate_check, cleanup_terminal_job, retarget_deployment


@pytest.fixture
def attached(config, ledger, managed, app_revision):
    fixture = seed_fixture(config, ledger, app_revision, provenance="capture")
    deployment = managed(
        fixture_id=fixture.id,
        fixture_state_path="state.json",
        target_identity=fixture.identity,
        target_migrations_tree=fixture.migrations_tree,
    )
    return fixture, deployment


def test_legacy_promotion_excludes_only_own_recorded_process_listeners(
    config, ledger, managed, app_repo, adapter_overrides
):
    command = (
        "import socket,time; s=socket.socket(); s.bind(('127.0.0.1',0)); "
        "s.listen(); print(s.getsockname()[1],flush=True); time.sleep(60)"
    )
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            command,
        ],
        cwd=app_repo,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        port = int(child.stdout.readline())
        row = managed()
        ledger.mark_legacy(row.instance)
        ledger.record_stack_process(
            row.instance,
            child.pid,
            [
                sys.executable,
                "-c",
                command,
            ],
        )
        description = in_checkout(app_repo, config).describe(row.instance).raw
        description["ports"] = {"web": port}
        adapter_overrides(describe={"json": description})
        Discovery.classify_legacy(ledger)
        assert not ledger.get_deployment(row.instance).legacy
        with socket.socket() as other:
            other.bind(("127.0.0.1", 0))
            other.listen()
            with pytest.raises(ValueError, match="listening"):
                check_port_extension(
                    {"web": port},
                    {"web": port, "other": other.getsockname()[1]},
                    ledger.list_deployments(),
                    row.instance,
                )
        other = managed(instance="other")
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET ports=? WHERE instance=?",
                (json.dumps({"occupied": port}), other.instance),
            )
        with pytest.raises(ValueError, match="deployment other"):
            check_port_extension({}, {"web": port}, ledger.list_deployments(), row.instance)
    finally:
        child.terminate()
        child.wait(timeout=5)


def test_destroy_wraps_added_port_collision(provisioner, ledger, managed, monkeypatch):
    row = managed()
    ledger.note_adapter_unknown(row.instance, "retry describe", source="describe")
    monkeypatch.setattr(
        "cobox.hangar.app.runtime.check_port_extension", Mock(side_effect=ValueError("port busy"))
    )
    with pytest.raises(ProvisionError, match="port busy"):
        provisioner.destroy(row.instance)
    assert ledger.get_deployment(row.instance).adapter_unknown


@pytest.mark.parametrize("state", ["starting", "stopping", "paused", "retained", "gone"])
def test_manual_verify_refuses_inactive_states(provisioner, ledger, attached, state):
    _, row = attached
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state=?", (state,))
    with pytest.raises(ProvisionError, match="not ready or degraded"):
        provisioner.verify_fixture(row.instance)
    assert ledger.get_deployment(row.instance).state == state


@pytest.mark.parametrize("fails", [False, True])
def test_manual_fixture_verification_preserves_concurrent_pause(
    provisioner, ledger, attached, monkeypatch, fails
):
    _, row = attached
    ledger.set_deployment_state(row.instance, "degraded", notes="verification pending")

    def verify(*args, **kwargs):
        ledger.begin_pause(row.instance)
        ledger.record_pause_resources(row.instance, [], [])
        ledger.complete_pause(row.instance)
        if fails:
            raise ProvisionError("verification failed")

    monkeypatch.setattr(provisioner, "_verify_fixture_readiness", verify)
    if fails:
        with pytest.raises(ProvisionError, match="verification failed"):
            provisioner.verify_fixture(row.instance)
    else:
        assert provisioner.verify_fixture(row.instance)["deployment"]["state"] == "paused"
    assert ledger.get_deployment(row.instance).state == "paused"


@pytest.mark.parametrize("prior", ["ok", "pending", "failed"])
def test_manual_verify_qdrant_outage_preserves_verification(
    provisioner, ledger, attached, monkeypatch, prior
):
    _, row = attached
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state=?,fixture_verification=?,"
            "fixture_verification_reason='previous verification'",
            ("ready" if prior == "ok" else "degraded", prior),
        )
    before = ledger.get_deployment(row.instance)
    monkeypatch.setattr(
        provisioner,
        "_verify_fixture_readiness",
        Mock(side_effect=qdrant_fixtures.QdrantUnavailableError("connection refused")),
    )
    with pytest.raises(ProvisionError, match="Qdrant unavailable.*connection refused"):
        provisioner.verify_fixture(row.instance)
    current = ledger.get_deployment(row.instance)
    assert current == before


def test_outage_during_snapshot_attach_can_require_redeploy(
    provisioner, ledger, attached, monkeypatch
):
    _, row = attached
    ledger.record_fixture_verification(row.instance, "pending", "attach interrupted")
    monkeypatch.setattr(
        provisioner,
        "_verify_fixture_readiness",
        Mock(side_effect=qdrant_fixtures.QdrantFixtureError("expected 154, got 0")),
    )
    with pytest.raises(ProvisionError, match="expected 154, got 0"):
        provisioner.verify_fixture(row.instance)
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and current.fixture_verification == "failed"
    assert current.fixture_verification_reason == "expected 154, got 0"
    assert ledger.set_deployment_state(row.instance, "ready").state != "ready"


def test_retarget_candidate_skip_reasons_not_attached(
    config, ledger, managed, app_repo, app_revision, monkeypatch
):
    monkeypatch.setattr("cobox.core.units.show_properties", lambda *a, **k: "LoadState=not-found")
    row = replace(managed(), supervisor_attached=False)
    assert (
        candidate_check(config, ledger, row, app_revision, app_repo, build_mode=row.build_mode)
        is None
    )
    event = json.loads(ledger.list_events()[0].message)
    assert event["code"] == "not_attached"


@pytest.mark.parametrize(
    "changed",
    [
        "fixture_id",
        "fixture_verification",
        "checkout_revision",
        "target_migrations_tree",
        "target_identity",
    ],
)
def test_retarget_target_record_refuses_changed_fixture(ledger, managed, changed):
    row = managed()
    ledger.begin_retarget(row, "unit", "caller", "1h")
    expected = ledger.get_deployment(row.instance)
    value = "pending" if changed == "fixture_verification" else "other"
    if changed == "fixture_id":
        # Respect the fixture foreign key while racing the target claim.
        seed_fixture(ledger.config, ledger, row.revision, fixture_id="other")
    with ledger.database.transaction() as connection:
        connection.execute(f"UPDATE deployment SET {changed}=?", (value,))
    with pytest.raises(LedgerError, match="target or fixture changed"):
        ledger.record_retarget_target(
            expected, "unit", revision="new", migrations_tree="new-tree", identity="new:identity"
        )
    current = ledger.get_deployment(row.instance)
    assert current.revision == row.revision and getattr(current, changed) == value


@pytest.mark.parametrize("failed", [False, True])
def test_retarget_keeps_fixture_and_writes_target_receipt(
    config, ledger, retarget_case, adapter_overrides, failed
):
    row, source, revision, _ = retarget_case
    fixture = seed_fixture(config, ledger, row.revision, provenance="capture")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?,fixture_state_path='state.json',"
            "fixture_verification='ok',target_identity=?,target_migrations_tree=?",
            (fixture.id, fixture.identity, fixture.migrations_tree),
        )
    if failed:
        adapter_overrides(
            **{
                "fixture verify": {
                    "json": {
                        "schema": 1,
                        "ok": False,
                        "reason": "verification failed",
                        "details": {},
                    },
                    "stderr": "harness: expected 154 documents, got 0\n",
                }
            }
        )
        with pytest.raises(ProvisionError, match="stderr tail: .*expected 154 documents"):
            retarget_deployment(
                config,
                ledger,
                row.instance,
                revision,
                source=source,
                owner="caller",
            )
    else:
        result = retarget_deployment(
            config,
            ledger,
            row.instance,
            revision,
            source=source,
            owner="caller",
        )
        assert result["deployment"]["state"] == "ready"
    current = ledger.get_deployment(row.instance)
    assert (
        current.fixture_id == fixture.id
        and current.checkout_revision == current.revision == revision
    )
    assert current.state == ("degraded" if failed else "ready")
    receipts = Provisioner(config, ledger, Discovery(config)).receipt_store.list(fixture.id)
    assert receipts and receipts[0].details["target_rev"] == revision
    assert receipts[0].result == ("failed" if failed else "ok")


def test_failed_rollout_never_reports_ready(config, ledger, retarget_case, adapter_overrides):
    row, source, revision, _ = retarget_case
    adapter_overrides(**{"retarget apply": {"exit_code": 7}})
    with pytest.raises(ProvisionError):
        retarget_deployment(config, ledger, row.instance, revision, source=source, owner="caller")
    assert ledger.get_deployment(row.instance).state == "degraded"
    assert ledger.get_deployment(row.instance).revision == revision


def test_terminal_retarget_cleanup_keeps_completed_deployment_lease(config, ledger, managed):
    row = managed()
    lease = ledger.create_lease(row.instance, "caller", "1h")
    payload = dict(
        unit="retarget-unit", instance=row.instance, lease_id=lease.id, previous_unit="old"
    )
    job = submit_running(
        ledger,
        config,
        job_id="retarget-job",
        job_class="build",
        owner="caller",
        argv=[sys.executable, "-m", "cobox.hangar.retarget", json.dumps(payload)],
        unit_name="retarget-unit",
        deployment_instance=row.instance,
    )
    ledger.finish_job(job.id, "succeeded")
    cleanup_terminal_job(Provisioner(config, ledger, Discovery(config)), ledger.get_job(job.id))
    assert ledger.get_lease(lease.id).released_at is None


def test_unknown_events_recur_after_clear_and_after_intervening_reason(ledger, managed):
    row = managed()
    for reason in ("first", "first", "second", "first"):
        ledger.note_adapter_unknown(row.instance, reason, source="ready")
    assert len([e for e in ledger.list_events() if e.kind == "deployment.adapter_unknown"]) == 3
    ledger.clear_adapter_unknown(row.instance, "ready")
    ledger.note_adapter_unknown(row.instance, "first", source="ready")
    assert len([e for e in ledger.list_events() if e.kind == "deployment.adapter_unknown"]) == 4
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT count(*) FROM event_dedup").fetchone()[0] == 1
        connection.execute("DELETE FROM event")
        assert connection.execute("SELECT count(*) FROM event_dedup").fetchone()[0] == 0


def test_provider_records_one_result_per_check(ledger, managed):
    from cobox.hangar.provider_check import check_provider_routes

    row = managed()
    for _ in range(3):
        assert check_provider_routes(row, ledger)[0] == "ok"
    assert len([e for e in ledger.list_events() if e.kind == "provider.check.ok"]) == 3


def test_qdrant_missing_family_refused_before_clone(
    provisioner, ledger, app_repo, adapter_overrides, monkeypatch
):
    fixture = seed_fixture(provisioner.config, ledger, git(app_repo, "rev-parse", "HEAD"))
    monkeypatch.setattr(
        qdrant_fixtures, "_manifest", lambda *args: {"collections": [{"family": "missing"}]}
    )
    description = in_checkout(app_repo).describe("sample").raw
    description["qdrant"] = qdrant_declaration()
    adapter_overrides(describe={"json": description})
    clone = Mock(side_effect=AssertionError("clone before family validation"))
    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", clone)
    with pytest.raises(ProvisionError, match="does not declare Qdrant family"):
        provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            checkout=app_repo,
            fixture=fixture.id,
            reuse_decision={},
        )
    clone.assert_not_called()
    assert not ledger.list_deployments()


def test_stopped_unknown_start_job_keeps_state_verification_and_leases(
    provisioner, ledger, attached, monkeypatch
):
    _, row = attached
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting',fixture_verification='pending',"
            "deploy_unit_name='worker'"
        )
    lease = ledger.create_lease(row.instance, "owner", "1h")
    ledger.note_adapter_unknown(row.instance, "unknown", source="ready")
    job = submit_running(
        ledger,
        provisioner.config,
        job_id="start",
        job_class="build",
        owner="owner",
        argv=["start"],
        unit_name="supervisor",
        deployment_instance=row.instance,
    )
    ledger.finish_job(job.id, "failed", exit_code=7)
    state, reason = provisioner._wait_ready(row.instance, job.id)
    assert state == "degraded" and "start job exited" in reason and "7" in reason
    ledger.degrade_stopped_deploy(row.instance, "worker", reason)
    current = ledger.get_deployment(row.instance)
    assert current.state == "starting" and current.fixture_verification == "pending"
    assert ledger.get_lease(lease.id).released_at is None


def test_unstarted_cleanup_removes_recorded_resources_before_row(
    config, ledger, tmp_path, monkeypatch
):
    fork = tmp_path / "fork"
    fork.mkdir()
    ledger.record_provision_checkout(
        "sample",
        None,
        fork,
        fork_created=True,
        owner="owner",
        revision="rev",
        app="fakeapp",
        fork_tool="fork-tool",
    )
    ledger.record_provision_database("sample", "created_clone")
    worker = Provisioner(config, ledger, Discovery(config))
    calls = []

    def drop(names, **kwargs):
        assert ledger.get_deployment("sample").checkout_path == str(fork)
        calls.append(names)

    monkeypatch.setattr("cobox.hangar.provision.drop_clone_databases", drop)
    monkeypatch.setattr(worker, "_remove_fork", lambda *args, **kwargs: calls.append("fork"))
    worker.cleanup_unstarted("sample", None)
    assert calls == [["created_clone"], "fork"] and not ledger.list_deployments()


def test_unknown_build_cleanup_does_not_destroy_even_after_ready(
    config, ledger, managed, app_revision
):
    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building',built_from_instance='sample',job_id='build'"
        )
    row = managed()
    job = submit_running(
        ledger, config, job_id="build", job_class="ingest", owner="someone-else", argv=["build"]
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO fixture_build_deployment(deployment_instance,fixture_id,job_id) "
            "VALUES(?,?,?)",
            (row.instance, fixture.id, job.id),
        )
    ledger.note_adapter_unknown(row.instance, "unknown", source="ready")
    destroy = Mock()
    _cleanup_failed_build_deployment(
        config, ledger, FixtureRegistry(ledger.database).get(fixture.id), job.id, "failed", destroy
    )
    destroy.assert_not_called()
    assert ledger.get_deployment(row.instance).state == "ready"


def test_paused_namespace_gone_marks_gone_without_polling_ready(
    config, ledger, managed, monkeypatch
):
    row = managed()
    ledger.begin_pause(row.instance)
    ledger.record_pause_resources(row.instance, [], [])
    ledger.complete_pause(row.instance)
    discovery = Discovery(config)
    monkeypatch.setattr(discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda _config, namespace: False)
    monkeypatch.setattr(discovery, "ready", Mock(side_effect=AssertionError("paused ready")))
    result = discovery.reconcile(ledger)
    assert result["gone"] == [row.instance] and ledger.get_deployment(row.instance).state == "gone"


def test_generic_maps_displayed_with_compatibility_columns(
    config, ledger, managed, app_repo, capsys
):
    from cobox.cli import _print_deployments

    row = managed()
    description = in_checkout(app_repo).describe(row.instance)
    description = replace(description, databases={"catalog": "catalog_db"}, ports={"web": 43210})
    ledger.record_app_description(row.instance, description)
    current = ledger.get_deployment(row.instance).as_dict()
    assert (
        current["product_db"] is None
        and current["lash_db"] is None
        and current["control_plane_port"] is None
    )
    _print_deployments(ledger.list_deployments())
    output = capsys.readouterr().out
    assert "catalog_db" in output and "43210" in output and "DATABASES" in output
    with TestClient(
        create_app(config, ledger, Discovery(config), start_reconciler=False)
    ) as client:
        page = client.get("/").text
    assert "catalog_db" in page and "43210" in page


def test_description_populates_all_consumer_compatibility_columns(ledger, managed, app_repo):
    row = managed()
    description = replace(
        in_checkout(app_repo).describe(row.instance),
        databases={"product": "catalog_db", "lash": "workflow_db", "audit": "audit_db"},
        ports={"tilt": 43211, "control_plane": 43212, "web": 43213},
    )
    ledger.record_app_description(row.instance, description)
    current = ledger.get_deployment(row.instance)
    payload = current.as_dict()
    assert (
        payload["product_db"],
        payload["lash_db"],
        payload["tilt_port"],
        payload["control_plane_port"],
    ) == (
        "catalog_db",
        "workflow_db",
        43211,
        43212,
    )
    assert current.supervisor_port == 43211
    assert current.databases == description.databases and current.ports == description.ports
    ledger.record_app_description(row.instance, replace(description, ports={"web": 43213}))
    current = ledger.get_deployment(row.instance)
    payload = current.as_dict()
    assert (payload["supervisor_port"], payload["tilt_port"], payload["control_plane_port"]) == (
        43211,
        43211,
        None,
    )


def test_verification_timeout_uses_frozen_recipe(
    provisioner, ledger, attached, app_repo, adapter_overrides, monkeypatch
):
    fixture, row = attached
    (Path(fixture.artifacts_dir) / "contract-recipe.json").write_text(
        json.dumps({"timeouts": {"verify_s": 17}})
    )
    adapter_overrides(**{"fixture recipe": {"exit_code": 7}})
    original = in_checkout(app_repo).__class__.fixture_verify
    timeouts = []

    def verify(self, *args, **kwargs):
        timeouts.append(kwargs["timeout"])
        return original(self, *args, **kwargs)

    monkeypatch.setattr("cobox.hangar.app.Adapter.fixture_verify", verify)
    provisioner.verify_fixture(row.instance)
    assert timeouts == [17]


@pytest.mark.parametrize("recipe_available", [True, False])
def test_old_fixture_attaches_and_verifies_with_frozen_opaque_recipe(
    provisioner, ledger, app_repo, adapter_overrides, monkeypatch, recipe_available
):
    # The source revision deliberately cannot be inspected. Attach reads source facts
    # from artifacts and resolves missing budgets at the target, never at the source.
    fixture = seed_fixture(provisioner.config, ledger, "historical-source", provenance="capture")
    artifacts = Path(fixture.artifacts_dir)
    (artifacts / "contract-recipe.json").unlink()
    recipe = {"old-format-input": ["immutable", 42]}
    (artifacts / "recipe.json").write_text(json.dumps(recipe))
    if not recipe_available:
        adapter_overrides(**{"fixture recipe": {"exit_code": 7, "stderr": "no recipe"}})
    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", lambda *a, **kw: None)
    original = in_checkout(app_repo).fixture_verify
    timeouts = []

    def verify(self, instance, directory, **kwargs):
        assert json.loads((directory / "recipe.json").read_text()) == recipe
        timeouts.append(kwargs["timeout"])
        return original(instance, directory, **kwargs)

    monkeypatch.setattr("cobox.hangar.app.Adapter.fixture_verify", verify)
    result = provisioner.deploy(
        revision="HEAD",
        instance="sample",
        owner="owner",
        ttl="1h",
        checkout=app_repo,
        fixture=fixture.id,
        reuse_decision={},
    )
    assert result["deployment"]["state"] == "ready"
    assert result["deployment"]["fixture_verification"] == "ok"
    assert timeouts == [10 if recipe_available else 3600]
    assert json.loads((artifacts / "recipe.json").read_text()) == recipe
    assert not (artifacts / "contract-recipe.json").exists()
    if not recipe_available:
        assert any(
            "no recipe" in event.message
            for event in ledger.list_events()
            if event.kind == "adapter.unknown"
        )


@pytest.mark.parametrize(
    "identity,expected",
    [("a" * 40, False), ("legacy", False), ("unknown:failed", False), ("app:content", True)],
)
def test_old_hex_identity_is_revision_scoped(identity, expected):
    assert comparable(identity) is expected
    assert IngestionIdentity("revision", identity, "tree").build_revision == (
        None if expected else "revision"
    )


@pytest.mark.parametrize(
    "name,accepted",
    [
        ("a", True),
        ("a-b", True),
        ("a--b", False),
        ("a-", False),
        ("-a", False),
        ("a" * 14, True),
        ("a" * 15, False),
    ],
)
def test_instance_names_are_dns_labels(name, accepted):
    assert bool(INSTANCE_RE.fullmatch(name)) is accepted


def test_gone_checkout_recreation_clears_previous_lifecycle_fields(ledger, managed, tmp_path):
    row = managed()
    ledger.note_adapter_unknown(row.instance, "old", source="ready")
    ledger.set_deployment_state(row.instance, "gone")
    ledger.record_provision_checkout(
        row.instance,
        "worker",
        tmp_path,
        fork_created=True,
        owner="new",
        revision="new",
        app="fakeapp",
        fork_tool="fork-tool",
    )
    current = ledger.get_deployment(row.instance)
    assert current.state == "starting" and current.ready_at is None and current.last_seen_at is None
    assert not current.adapter_unknown and current.adapter_unknown_sources == {}
    assert current.readiness_state is None and current.unit_name is None


@pytest.mark.parametrize("command", ["fixture_check_attached", "fixture_verify"])
@pytest.mark.parametrize("state", ["paused", "stopping", "retained", "gone"])
def test_real_manual_verification_failure_cannot_overwrite_concurrent_lifecycle(
    provisioner, ledger, attached, monkeypatch, command, state
):
    from cobox.hangar.app.results import FixtureCheckAttached, FixtureOperation, parse_result

    _, row = attached

    def failed(self, *args, **kwargs):
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET state=?,notes='concurrent lifecycle'", (state,)
            )
        raw = (
            {"schema": 1, "status": "failed", "reason": "mismatch", "checks": {}}
            if command == "fixture_check_attached"
            else {"schema": 1, "ok": False, "reason": "mismatch", "details": {}}
        )
        return parse_result(
            FixtureCheckAttached if command == "fixture_check_attached" else FixtureOperation, raw
        )

    monkeypatch.setattr("cobox.hangar.app.Adapter." + command, failed)
    with pytest.raises(ProvisionError, match="mismatch"):
        provisioner.verify_fixture(row.instance)
    current = ledger.get_deployment(row.instance)
    assert current.state == state and current.notes == "concurrent lifecycle"


def test_snapshot_outage_then_mismatch_requires_destroy_and_fresh_attach(
    provisioner, ledger, app_repo, adapter_overrides, monkeypatch
):
    from contextlib import nullcontext

    fixture = seed_fixture(provisioner.config, ledger, git(app_repo, "rev-parse", "HEAD"))
    description = in_checkout(app_repo).describe("sample").raw
    description["qdrant"] = {"alias_prefix": "fake_sample_", "collections": []}
    adapter_overrides(describe={"json": description})
    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", lambda *a, **k: None)
    monkeypatch.setattr(qdrant_fixtures, "validate_attach", lambda *a, **k: [])
    monkeypatch.setattr(
        qdrant_fixtures, "client_for_instance", lambda *a, **k: nullcontext(object())
    )
    monkeypatch.setattr(qdrant_fixtures, "shared_client", lambda *a, **k: nullcontext(object()))
    monkeypatch.setattr(
        qdrant_fixtures,
        "attach",
        Mock(side_effect=qdrant_fixtures.QdrantUnavailableError("restore interrupted")),
    )

    def deploy():
        return provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            checkout=app_repo,
            fixture=fixture.id,
            reuse_decision={},
        )

    with pytest.raises(ProvisionError, match="Qdrant unavailable"):
        deploy()
    assert ledger.get_deployment("sample").fixture_verification == "pending"
    monkeypatch.setattr(
        qdrant_fixtures,
        "verify",
        Mock(side_effect=qdrant_fixtures.QdrantFixtureError("expected 154, got 0")),
    )
    monkeypatch.setattr(provisioner.discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda *a: True)
    provisioner.discovery.reconcile(ledger)
    with pytest.raises(ProvisionError, match="expected 154, got 0"):
        provisioner.verify_fixture("sample")
    assert ledger.get_deployment("sample").fixture_verification == "failed"
    monkeypatch.setattr("cobox.core.units.stop", lambda *a, **_ownership: None)
    monkeypatch.setattr(qdrant_fixtures, "detach", lambda *a, **k: [])
    provisioner.destroy("sample")
    monkeypatch.setattr(qdrant_fixtures, "attach", lambda *a, **k: [])
    monkeypatch.setattr(qdrant_fixtures, "verify", lambda *a, **k: {})
    result = deploy()
    assert (
        result["deployment"]["state"] == "ready"
        and result["deployment"]["fixture_verification"] == "ok"
    )


@pytest.mark.parametrize("state", ["starting", "degraded", "ready", "retained"])
@pytest.mark.parametrize("held", [None, "legacy", "unknown"])
def test_known_readiness_releases_supervisor_slot_even_when_fixture_attach_is_pending(
    config, ledger, attached, state, held
):
    _, row = attached
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state=?,fixture_verification='pending'", (state,))
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        unit_name=row.unit_name,
        deployment_instance=row.instance,
        detach=True,
    )
    if held == "legacy":
        ledger.mark_legacy(row.instance)
    elif held == "unknown":
        ledger.note_adapter_unknown(row.instance, "unknown", source="ready")
    released = held is None or (held == "legacy" and state in {"ready", "retained"})
    assert ledger.release_ready_deployment_slots() == ([job.id] if released else [])


@pytest.mark.parametrize("cleanup_fails", [False, True])
def test_partial_clone_cleanup_preserves_recorded_ownership_until_drop_succeeds(
    provisioner, ledger, app_repo, monkeypatch, cleanup_fails
):
    fixture = seed_fixture(provisioner.config, ledger, git(app_repo, "rev-parse", "HEAD"))
    monkeypatch.setattr(provisioner, "_fork_checkout", lambda *a: app_repo)

    def clone(databases, *args, **kwargs):
        kwargs["on_created"](next(iter(databases.values())))
        raise FixtureError("partial clone cleanup failed")

    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", clone)
    removed = []
    monkeypatch.setattr(provisioner, "_remove_fork", lambda *args: removed.append(args))
    drop = Mock(side_effect=RuntimeError("database unavailable") if cleanup_fails else None)
    monkeypatch.setattr("cobox.hangar.provision.drop_clone_databases", drop)
    with pytest.raises(ProvisionError, match="partial clone cleanup failed"):
        provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            source=app_repo,
            create_fork=True,
            fixture=fixture.id,
            reuse_decision={},
        )
    assert drop.call_args.args[0] == ["fake_sample"]
    if cleanup_fails:
        row = ledger.get_deployment("sample")
        assert row.state == "degraded" and row.fork_created and not removed
        with ledger.database.transaction() as connection:
            assert json.loads(
                connection.execute("SELECT provision_databases FROM deployment").fetchone()[0]
            ) == ["fake_sample"]
    else:
        assert removed == [("sample", "fakeapp")] and not ledger.list_deployments()


def test_manual_verify_recovers_known_ready_without_reusing_stale_unknown_snapshot(
    provisioner, ledger, attached
):
    _, row = attached
    ledger.set_deployment_state(row.instance, "degraded", notes="readiness needs retry")
    ledger.note_adapter_unknown(row.instance, "temporarily unavailable", source="ready")
    result = provisioner.verify_fixture(row.instance)
    assert result["deployment"]["state"] == "ready"
    assert result["deployment"]["fixture_verification"] == "ok"
    assert not result["deployment"]["adapter_unknown"]
