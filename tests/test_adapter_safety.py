"""Safety reactions through a real revision-owned adapter, without shared services."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest
from conftest import copy_template_db

from cobox.core.db import Database
from cobox.core.ledger import Ledger, LedgerError
from cobox.fixtures.identity import IdentityResolver, IngestionIdentity
from cobox.fixtures.manager import FixtureManager, FixtureRegistry
from cobox.hangar.app import AdapterUnknown, AppContractError
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.provider_check import check_provider_routes
from cobox.hangar.provision import Provisioner
from cobox.hangar.retarget import candidate_check, schedule_retarget
from cobox.hangar.reuse import ReuseBlocked, decide_reuse


def git(path, *args):
    return subprocess.run(
        ["git", "-C", str(path), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture
def adapter_source(app_repo, tmp_path, monkeypatch):
    overrides = tmp_path / "answers.json"
    overrides.write_text("{}")
    monkeypatch.setenv("FAKEAPP_OVERRIDES", str(overrides))
    return app_repo, overrides


@pytest.fixture
def safety_env(adapter_source, config):
    from dataclasses import replace

    source, overrides = adapter_source
    config = replace(config, repository=source, protected=())
    copy_template_db(config.database_path)
    ledger = Ledger(Database(config.database_path), config=config)
    discovery = Discovery(config)
    discovery.ledger = ledger
    return config, ledger, Provisioner(config, ledger, discovery), source, overrides


def deployment(env, *, instance="dummy", legacy=False, protected=False):
    config, ledger, _, source, _ = env
    if protected:
        from dataclasses import replace

        ledger.config = replace(config, protected=(*config.protected, instance))
    adapter = in_checkout(source, config)
    description = adapter.describe(instance)
    ledger.create_cobox_deployment(
        instance,
        str(source),
        "owner",
        revision=git(source, "rev-parse", "HEAD"),
        unit_name="cobox-test-supervisor",
        fork_created=True,
        description=description,
        app="fakeapp",
        protected=protected,
    )
    from app_support import seed_ownership

    seed_ownership(ledger, instance, config)
    ledger.set_deployment_state(instance, "ready")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET revision=checkout_revision WHERE instance=?", (instance,)
        )
    if legacy:
        ledger.mark_legacy(instance)
    return ledger.get_deployment(instance)


def fixture(env):
    config, ledger, _, source, _ = env
    registry = FixtureRegistry(ledger.database)
    identity = IdentityResolver(config.state_dir).resolve("HEAD", source)
    artifacts = config.state_dir / "fixtures" / "test"
    artifacts.mkdir(parents=True)
    (artifacts / "receipt.json").write_text(json.dumps({"state_file": "state.json"}))
    (artifacts / "state.json").write_text("{}")
    (artifacts / "contract-recipe.json").write_text(json.dumps({"timeouts": {"verify_s": 300}}))
    fx = registry.begin("fake", identity, artifacts, "builder")
    registry.set_templates(fx.id, {"records": "source"})
    return registry.ready(fx.id, size_bytes=1)


@pytest.mark.parametrize("schema", [None, 2])
@pytest.mark.parametrize(
    "flow", ["deploy-fork", "deploy-checkout", "fixture-build", "retarget", "dry-run"]
)
def test_revision_refusal_has_no_job_fork_clone_or_claim(safety_env, schema, flow, monkeypatch):
    config, ledger, provisioner, source, _ = safety_env
    manifest = source / "cobox.yaml"
    if schema is None:
        manifest.unlink()
    else:
        manifest.write_text("schema: 2\n")
    git(source, "add", "-A")
    git(source, "commit", "-qm", "Unsupported app revision")
    revision = git(source, "rev-parse", "HEAD")
    effects = []
    monkeypatch.setattr(provisioner, "_fork_checkout", lambda *a: effects.append("fork"))
    monkeypatch.setattr(provisioner, "job_submitter", lambda *a, **kw: effects.append("job"))
    monkeypatch.setattr(
        "cobox.hangar.provision.clone_fixture_databases", lambda *a, **kw: effects.append("clone")
    )
    with pytest.raises(AppContractError) as caught:
        if flow.startswith("deploy"):
            provisioner.deploy(
                revision=revision,
                instance="new",
                owner="owner",
                ttl="1h",
                source=source,
                create_fork=flow == "deploy-fork",
                checkout=source if flow == "deploy-checkout" else None,
            )
        elif flow == "fixture-build":
            FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()).schedule_build(
                recipe="fake", revision=revision, source=source, owner="owner"
            )
        elif flow == "retarget":
            schedule_retarget(
                provisioner, "absent", revision=revision, source=source, owner="owner"
            )
        else:
            decide_reuse(
                registry=FixtureRegistry(ledger.database),
                resolver=IdentityResolver(config.state_dir),
                ledger=ledger,
                config=config,
                source=source,
                revision=revision,
                recipe="fake",
                emit_events=False,
            )
    assert revision in str(caught.value)
    assert (
        "rebase onto main" in str(caught.value)
        if schema is None
        else "cobox update" in str(caught.value)
    )
    assert not effects
    assert not ledger.list_jobs()
    assert not ledger.list_deployments()
    assert not FixtureRegistry(ledger.database).list()
    assert not (config.state_dir / "inspections").exists()


def test_unknown_provider_is_transient(safety_env):
    _, ledger, _, _, overrides = safety_env
    row = deployment(safety_env)
    overrides.write_text(
        json.dumps({"provider-check": {"exit_code": 7, "stderr": "provider unknown"}})
    )
    result, payload = check_provider_routes(row, ledger)
    assert result == "transient"
    assert "provider unknown" in payload["reason"]
    assert ledger.get_deployment(row.instance).state == "ready"


@pytest.mark.parametrize("protected", [False, True])
def test_legacy_destroy_never_stops_and_names_manual_remedy(safety_env, protected, monkeypatch):
    _, ledger, provisioner, source, _ = safety_env
    row = deployment(safety_env, legacy=True, protected=protected)
    (source / "cobox.yaml").unlink()
    lease = ledger.create_lease(row.instance, "reader", "1h")
    stopped = []
    monkeypatch.setattr("cobox.hangar.app.Adapter.stop", lambda *a, **kw: stopped.append(a))
    with pytest.raises(RuntimeError) as caught:
        provisioner.destroy(row.instance)
    assert (
        str(caught.value) == f"dummy predates cobox.yaml; tear it down from {source} "
        "with the app's own command, then run cobox forget dummy"
    )
    assert not stopped
    assert ledger.get_lease(lease.id).released_at is None
    assert ledger.get_deployment(row.instance).state == "ready"


def test_protected_row_never_calls_stop(safety_env, monkeypatch):
    _, _, provisioner, _, _ = safety_env
    deployment(safety_env, protected=True)
    calls = []
    monkeypatch.setattr("cobox.hangar.app.Adapter.stop", lambda *a, **kw: calls.append(a))
    with pytest.raises(RuntimeError, match="protected"):
        provisioner.destroy("dummy")
    assert not calls


def test_unknown_stop_keeps_fork_leases_and_databases(safety_env, monkeypatch):
    _, ledger, provisioner, source, overrides = safety_env
    row = deployment(safety_env)
    lease = ledger.create_lease(row.instance, "reader", "1h")
    overrides.write_text(json.dumps({"stop": {"exit_code": 7, "stderr": "stop uncertainty"}}))
    dropped = []
    monkeypatch.setattr(provisioner, "_remove_fork", lambda *a: dropped.append(a))
    monkeypatch.setattr(
        "cobox.core.units.stop", lambda *a, **_ownership: dropped.append("unit-stop")
    )
    with pytest.raises(RuntimeError, match="stop uncertainty"):
        provisioner.destroy(row.instance)
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded"
    assert current.databases == row.databases
    assert "destroy failed" in current.notes
    assert source.exists() and dropped == ["unit-stop"]
    assert ledger.get_lease(lease.id).released_at is None


@pytest.mark.parametrize("flag", ["legacy", "protected", "pinned"])
def test_cobox_retarget_gates_precede_adapter(safety_env, monkeypatch, flag):
    config, ledger, _, source, _ = safety_env
    row = deployment(safety_env, legacy=flag == "legacy", protected=flag == "protected")
    if flag == "pinned":
        row = ledger.set_deployment_pin(row.instance, True, "owner")

    class Unexpected:
        def retarget_check(self, *args, **kwargs):
            pytest.fail("Cobox gate must run before adapter")

    assert (
        candidate_check(
            config,
            ledger,
            row,
            row.revision,
            source,
            fixture_id=None,
            build_mode=row.build_mode,
            adapter=Unexpected(),
        )
        is None
    )
    evidence = json.loads(ledger.list_events(1)[0].message)
    assert evidence["outcome"] == "skipped"
    assert evidence["code"] == flag


def test_legacy_rows_never_poll_or_change_under_reconcile(safety_env, monkeypatch):
    _, ledger, provisioner, source, overrides = safety_env
    row = deployment(safety_env, legacy=True)
    # A checkout lacking a manifest stays legacy at every subsequent reconcile.
    (source / "cobox.yaml").unlink()
    overrides.write_text(json.dumps({"discover": {"json": {"schema": 1, "stacks": []}}}))
    monkeypatch.setattr(
        provisioner.discovery,
        "discover_deployments",
        lambda: [{"instance": row.instance, "checkout": row.checkout_path, "pid": 123}],
    )
    monkeypatch.setattr(provisioner.discovery, "ready", lambda *a: pytest.fail("legacy polled"))
    provisioner.discovery.reconcile(ledger)
    assert ledger.get_deployment(row.instance).as_dict() == row.as_dict()
    assert not ledger.idle_deployments(
        now=__import__("cobox.core.models", fromlist=["utc_now"]).utc_now()
    )
    assert not ledger.gc_candidates(
        "1s", paused="1s", namespace_names=set(), pr_state=lambda _: None
    )
    with pytest.raises(LedgerError, match="legacy"):
        ledger.begin_pause(row.instance)
    with pytest.raises(LedgerError, match="legacy"):
        ledger.begin_resume(row.instance)


def test_forget_legacy_requires_no_namespace_and_no_live_lease(safety_env):
    _, ledger, _, _, _ = safety_env
    row = deployment(safety_env, legacy=True)
    lease = ledger.create_lease(row.instance, "reader", "1h")
    with pytest.raises(LedgerError, match="namespace"):
        ledger.forget_deployment(row.instance, namespace_live=True)
    with pytest.raises(LedgerError, match="lease"):
        ledger.forget_deployment(row.instance, namespace_live=False)
    ledger.release_lease(lease.id)
    ledger.forget_deployment(row.instance, namespace_live=False)
    assert not ledger.list_deployments()


def test_unknown_ready_keeps_state_and_does_not_offer_reuse(safety_env, monkeypatch):
    _, ledger, provisioner, _, overrides = safety_env
    row = deployment(safety_env)
    overrides.write_text(json.dumps({"ready": {"exit_code": 7, "stderr": "ready unknown"}}))
    monkeypatch.setattr(
        provisioner.discovery,
        "discover_deployments",
        lambda: [{"instance": row.instance, "checkout": row.checkout_path, "pid": 123}],
    )
    provisioner.discovery.reconcile(ledger)
    current = ledger.get_deployment(row.instance)
    assert current.state == row.state
    assert current.adapter_unknown
    assert current.adapter_unknown_reason == "adapter exited unsuccessfully"
    assert any(
        "ready unknown" in e.message for e in ledger.list_events() if e.kind == "adapter.unknown"
    )
    assert not ledger.idle_deployments(
        now=__import__("cobox.core.models", fromlist=["utc_now"]).utc_now()
    )


def test_unknown_fixture_check_blocks_every_reuse_rung(safety_env):
    config, ledger, _, source, overrides = safety_env
    fx = fixture(safety_env)
    overrides.write_text(
        json.dumps({"fixture check": {"exit_code": 7, "stderr": "compatibility unknown"}})
    )
    with pytest.raises(ReuseBlocked) as caught:
        decide_reuse(
            registry=FixtureRegistry(ledger.database),
            resolver=IdentityResolver(config.state_dir),
            ledger=ledger,
            config=config,
            source=source,
            revision="HEAD",
            fixture_id=fx.id,
        )
    blockers = caught.value.result["blockers"]
    assert blockers[0]["code"] == "fixture_check_unavailable"
    assert "fixture check" in blockers[0]["evidence"]["repro"]
    assert not ledger.list_jobs() and not ledger.list_leases()


@pytest.mark.parametrize("command", ["fixture check-attached", "fixture verify"])
def test_unknown_attachment_answer_never_writes_receipt(safety_env, command):
    config, ledger, provisioner, source, overrides = safety_env
    fx = fixture(safety_env)
    row = deployment(safety_env)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?, qdrant=NULL WHERE instance=?",
            (fx.id, row.instance),
        )
    identity = IngestionIdentity(git(source, "rev-parse", "HEAD"), "fake:target", "changed-tree")
    overrides.write_text(
        json.dumps({command: {"exit_code": 7, "stderr": "attachment uncertainty"}})
    )
    with pytest.raises(AdapterUnknown, match="attachment uncertainty"):
        provisioner._verify_attached_fixture(
            fx.id, source, row.instance, identity, force_verify=True
        )
    assert not provisioner.receipt_store.list(fx.id)


def test_fixture_without_recorded_spec_blocks_as_evidence_missing(safety_env, monkeypatch):
    from cobox.hangar.reuse import fixture_blockers

    fx = fixture(safety_env)
    manifest = {
        "version": 1,
        "collections": [{"alias_suffix": "records__main", "family": "records"}],
    }
    (Path(fx.artifacts_dir) / "qdrant.json").write_text(json.dumps(manifest))
    blockers = fixture_blockers(fx)
    assert blockers[0]["code"] == "evidence_missing"
    monkeypatch.setattr(
        "cobox.fixtures.manager.drop_template_databases",
        lambda *a, **kw: pytest.fail("missing evidence cannot authorize deletion"),
    )
    with pytest.raises(RuntimeError, match="evidence_missing"):
        FixtureManager(safety_env[0], safety_env[1].database, hooks=HangarFixtureHooks()).remove(
            fx.id
        )
    assert (Path(fx.artifacts_dir) / "qdrant.json").is_file()
    assert FixtureRegistry(safety_env[1].database).get(fx.id).state == "ready"


def test_qdrant_capture_records_family_and_spec_without_replication(tmp_path, monkeypatch):
    from cobox.fixtures import qdrant as q

    spec = {"vectors": {"size": 4, "distance": "Cosine"}, "payload_indexes": {"scope": "keyword"}}
    declaration = {"alias_prefix": "opaque_", "collections": [{"family": "records", "spec": spec}]}
    monkeypatch.setattr(q, "_aliases", lambda _: {"opaque_records__space": "source"})
    monkeypatch.setattr(q, "_version", lambda _: "test-version")
    monkeypatch.setattr(q, "_local_shards", lambda *_: [])
    monkeypatch.setattr(q, "_collection", lambda *_: {})
    monkeypatch.setattr(q, "_config_fingerprint", lambda info, declared: q._digest(declared))
    monkeypatch.setattr(q, "_point_count", lambda *_: 12)
    monkeypatch.setattr(q, "_request", lambda *a, **kw: {"name": "created-snapshot"})

    def download(client, path, destination):
        destination.write_bytes(b"snapshot")
        return "checksum"

    monkeypatch.setattr(q, "_download_snapshot", download)
    result = q.capture(object(), "dummy", tmp_path, qdrant=declaration)
    entry = result["collections"][0]
    assert entry["family"] == "records" and entry["spec"] == spec
    assert "replication_factor" not in entry["spec"]
    assert "write_consistency_factor" not in entry["spec"]
    assert json.loads((tmp_path / "qdrant.json").read_text()) == result


def test_protected_checkout_cannot_be_changed_by_direct_deploy(safety_env, monkeypatch):
    _, _, provisioner, source, _ = safety_env
    deployment(safety_env, protected=True)
    calls = []
    monkeypatch.setattr(provisioner, "_prepare_checkout", lambda *a: calls.append(a))
    with pytest.raises(RuntimeError, match="protected"):
        provisioner.deploy(
            revision="HEAD", instance="other", owner="owner", ttl="1h", checkout=source
        )
    assert not calls


@pytest.mark.parametrize("manual", [False, True])
def test_capture_evidence_order_and_receipt_merge(safety_env, monkeypatch, manual):
    from contextlib import contextmanager

    from cobox.fixtures import manager as module

    config, ledger, _, source, overrides = safety_env
    row = deployment(safety_env, protected=manual)
    identity = IngestionIdentity(git(source, "rev-parse", "HEAD"), "fake:abc", "tree")
    artifacts = config.state_dir / "fixtures" / "publication"
    artifacts.mkdir(parents=True)
    (artifacts / "identity.json").write_text(json.dumps(identity.as_dict()))
    registry = FixtureRegistry(ledger.database)
    fx = registry.begin(
        "fake", identity, artifacts, row.instance, provenance="capture" if manual else "build"
    )
    declaration = {"alias_prefix": "opaque_", "collections": [{"family": "records", "spec": {}}]}
    description = in_checkout(source, config).describe(row.instance).raw
    overrides.write_text(
        json.dumps(
            {
                "describe": {"json": {**description, "qdrant": declaration}},
                "fixture evidence": {
                    "json": {"schema": 1, "ok": True, "evidence": {"opaque-fact": [1, 2]}}
                },
            }
        )
    )
    ledger.record_app_description(row.instance, in_checkout(source, config).describe(row.instance))
    row = ledger.get_deployment(row.instance)
    order = []

    def freeze(*args, **kwargs):
        order.append("dump" if manual else "freeze")
        return {"database_sizes": {"template": 19}, "size_bytes": 19}

    monkeypatch.setattr(module, "freeze_databases", freeze)
    monkeypatch.setattr(module, "capture_fixture_databases", freeze)

    @contextmanager
    def client(*args, **kwargs):
        yield object()

    monkeypatch.setattr(module.qdrant_fixtures, "client_for_instance", client)
    monkeypatch.setattr(
        module.qdrant_fixtures, "capture", lambda *args, **kwargs: order.append("qdrant")
    )
    original = module._operation

    def operation(answer, label):
        order.append(label)
        return original(answer, label)

    monkeypatch.setattr(module, "_operation", operation)
    module._publish_evidence(
        config,
        ledger,
        fx,
        row,
        {"recipe": {"opaque": "recipe"}, "state_file": "state.json"},
        prepare={},
        verify={},
        capture={"source_instance": row.instance} if manual else None,
    )
    assert order == (
        ["dump", "qdrant", "fixture evidence"]
        if manual
        else ["freeze", "fixture evidence", "qdrant"]
    )
    receipt = json.loads((artifacts / "receipt.json").read_text())
    assert receipt["opaque-fact"] == [1, 2]
    assert receipt["database_sizes"] == {"template": 19} and receipt["size_bytes"] == 19


def test_unknown_evidence_cannot_publish_and_drops_only_new_templates(safety_env, monkeypatch):
    from cobox.fixtures import manager as module

    config, ledger, _, source, overrides = safety_env
    row = deployment(safety_env)
    identity = IngestionIdentity(git(source, "rev-parse", "HEAD"), "fake:abc", "tree")
    artifacts = config.state_dir / "fixtures" / "failed-evidence"
    artifacts.mkdir(parents=True)
    registry = FixtureRegistry(ledger.database)
    fx = registry.begin("fake", identity, artifacts, row.instance)
    overrides.write_text(json.dumps({"fixture evidence": {"exit_code": 7}}))
    monkeypatch.setattr(module, "freeze_databases", lambda *a, **kw: {"size_bytes": 1})
    dropped = []
    monkeypatch.setattr(
        module, "drop_template_databases", lambda names, **kw: dropped.extend(names)
    )
    with pytest.raises(AdapterUnknown):
        module._publish_evidence(
            config,
            ledger,
            fx,
            row,
            {"recipe": {}, "state_file": "state.json"},
            prepare={},
            verify={},
        )
    assert set(dropped) == set(registry.get(fx.id).template_databases.values())
    assert not (artifacts / "receipt.json").exists()
    assert not set(dropped) & set(row.databases.values())


@pytest.mark.parametrize("unknown_describe", [False, True])
def test_retarget_restores_checkout_before_apply_when_names_unknown_or_changed(
    safety_env, tmp_path, monkeypatch, unknown_describe
):
    from cobox.hangar.retarget import _retarget_claimed

    config, ledger, provisioner, source, _ = safety_env
    row = deployment(safety_env)
    fork = tmp_path / "fork"
    subprocess.run(["git", "clone", "-q", str(source), str(fork)], check=True)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET checkout_path=? WHERE instance=?", (str(fork), row.instance)
        )
    row = ledger.get_deployment(row.instance)
    code = (source / "adapter.py").read_text()
    if unknown_describe:
        code = code.replace(
            "    canned = answers(argv)",
            '    if command == "describe":\n        return 7\n    canned = answers(argv)',
        )
    else:
        code = code.replace('"namespace": f"fake-{instance}"', '"namespace": f"changed-{instance}"')
    (source / "adapter.py").write_text(code)
    git(source, "add", ".")
    git(source, "commit", "-qm", "Target names")
    target = git(source, "rev-parse", "HEAD")
    lease = ledger.begin_retarget(row, "cobox-retarget-test", "new-owner", "1h")
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.retarget_apply",
        lambda *a, **kw: pytest.fail("apply after unknown/changed names"),
    )
    payload = {
        "instance": row.instance,
        "revision": target,
        "source": str(source),
        "owner": "new-owner",
        "unit": "cobox-retarget-test",
        "lease_id": lease.id,
        "previous_unit": row.deploy_unit_name,
        "previous_state": row.state,
        "previous_notes": row.notes,
        "previous_revision": row.revision,
    }
    assert _retarget_claimed(provisioner, payload) == 3
    assert git(fork, "rev-parse", "HEAD") == row.revision
    assert ledger.get_lease(lease.id).released_at is not None
    assert ledger.get_deployment(row.instance).revision == row.revision


def test_protected_retained_worker_never_prepares_or_stops(safety_env, monkeypatch):
    from cobox.fixtures import manager as module

    config, ledger, _, source, _ = safety_env
    fx = fixture(safety_env)
    row = deployment(safety_env, protected=True)
    config = ledger.config
    artifacts = Path(fx.artifacts_dir)
    (artifacts / "contract-recipe.json").write_text(
        json.dumps(
            {
                "recipe": {},
                "state_file": "state.json",
                "timeouts": {"setup_s": 5, "prepare_s": 5, "verify_s": 5},
            }
        )
    )
    ledger.create_job(
        "protected-build",
        "ingest",
        "owner",
        ["true"],
        cwd=None,
        env_keys=[],
        unit_name=None,
        log_path=None,
        deployment_instance=None,
        detach=False,
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building', job_id='protected-build', "
            "built_from_instance=? WHERE id=?",
            (row.instance, fx.id),
        )
        connection.execute(
            "UPDATE deployment SET state='retained', retained_fixture_id=?, "
            "expires_at='2099-01-01T00:00:00Z' WHERE instance=?",
            (fx.id, row.instance),
        )
    monkeypatch.setattr(module, "load_config", lambda: config)
    from cobox.core.config import config_path

    path = config_path()
    path.write_text(f'protected = ["{row.instance}"]\n' + path.read_text())
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.fixture_prepare",
        lambda *a, **kw: pytest.fail("protected prepare"),
    )
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.stop", lambda *a, **kw: pytest.fail("protected stop")
    )
    assert (
        module._worker_build(
            fx.id, source, "protected-build", resume=True, hooks=HangarFixtureHooks()
        )
        == 1
    )
    assert ledger.get_deployment(row.instance).state == "retained"


def test_discovery_records_generic_supervisor_for_external_admission(safety_env, monkeypatch):
    monkeypatch.setattr(
        "cobox.core.units.show_properties",
        lambda *a, **k: "LoadState=loaded\nActiveState=active\nMainPID=456",
    )
    from cobox.core.models import parse_timestamp, utc_now

    _, ledger, provisioner, source, _ = safety_env
    row = deployment(safety_env)
    monkeypatch.setattr(
        provisioner.discovery,
        "discover_deployments",
        lambda: [{"instance": row.instance, "checkout": str(source), "pid": 456, "ui_port": 10498}],
    )
    started = utc_now().replace(microsecond=0)
    provisioner.discovery.reconcile(ledger)
    observed = ledger.get_deployment(row.instance)
    assert observed.supervisor_pid == 456 and observed.supervisor_port == row.supervisor_port
    assert observed.ports == row.ports
    assert parse_timestamp(observed.last_seen_at) >= started


def test_template_cleanup_checks_every_recorded_role(safety_env, monkeypatch):
    from cobox.fixtures import manager as module

    _, ledger, _, source, _ = safety_env
    fx = fixture(safety_env)
    registry = FixtureRegistry(ledger.database)
    other, _ = registry.claim(
        "other",
        IngestionIdentity(git(source, "rev-parse", "HEAD"), "fake:other", "tree"),
        Path(fx.artifacts_dir).with_name("other"),
        "other-build",
        "build",
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='failed', template_databases=? WHERE id=?",
            (json.dumps({"arbitrary-role": "shared_template"}), fx.id),
        )
        connection.execute(
            "UPDATE fixture SET template_databases=? WHERE id=?",
            (json.dumps({"another-role": "shared_template"}), other.id),
        )
    dropped = []
    monkeypatch.setattr(
        module, "drop_template_databases", lambda names, **kw: dropped.extend(names)
    )
    with pytest.raises(module.FixtureError, match="also belongs"):
        registry.abandoned_templates(registry.get(fx.id))
    with pytest.raises(module.FixtureError, match="also belong"):
        module.FixtureManager(safety_env[0], ledger.database, hooks=HangarFixtureHooks()).remove(
            fx.id
        )
    assert not dropped


def test_unknown_ready_in_qdrant_gate_preserves_ready_state(
    safety_env, monkeypatch, qdrant_promotion_shim
):
    promote_deployment = qdrant_promotion_shim

    config, ledger, _, source, overrides = safety_env
    row = deployment(safety_env)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET qdrant=? WHERE instance=?",
            (
                json.dumps(
                    {"alias_prefix": "opaque_", "collections": [{"family": "records", "spec": {}}]}
                ),
                row.instance,
            ),
        )
    overrides.write_text(json.dumps({"ready": {"exit_code": 7}}))
    with pytest.raises(AdapterUnknown):
        promote_deployment(config, ledger, row.instance)
    current = ledger.get_deployment(row.instance)
    assert current.state == "ready"
    assert current.adapter_unknown


@pytest.mark.parametrize(
    "reported", [None, "http://private-qdrant:6333", "http://shared-qdrant:6333/"]
)
def test_qdrant_attach_requires_exact_shared_endpoint(safety_env, monkeypatch, reported):
    from cobox.fixtures.qdrant import QdrantFixtureError, client_for_instance

    config, _, _, source, overrides = safety_env
    overrides.write_text(
        json.dumps(
            {
                "ready": {
                    "json": {
                        "schema": 1,
                        "state": "ready",
                        "qdrant_url": reported,
                    }
                }
            }
        )
    )
    monkeypatch.setattr(
        "cobox.fixtures.qdrant.httpx.Client",
        lambda *a, **kw: pytest.fail("contacted an unverified endpoint"),
    )
    with (
        pytest.raises(QdrantFixtureError, match="infra.qdrant_url"),
        client_for_instance("dummy", config=config, checkout=source),
    ):
        pytest.fail("attached to an unverified endpoint")


def test_runtime_protection_reaches_ledger_gc_relief_and_lifecycle(safety_env):
    from dataclasses import replace

    from cobox.core.models import utc_now
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.hangar.pause import pause_deployment
    from cobox.hangar.resume import resume_deployment

    config, ledger, provisioner, _, _ = safety_env
    row = deployment(safety_env)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET created_at='2000-01-01T00:00:00Z', "
            "ready_at=NULL, last_used_at=NULL"
        )
    live_config = config
    ledger.config_provider = lambda: live_config
    gc_args = dict(namespace_names=set(), pr_state=lambda _: {})
    assert ledger.gc_candidates("1s", **gc_args)
    assert ledger.idle_deployments(now=utc_now())
    live_config = replace(config, protected=(row.instance,))
    assert ledger.get_deployment(row.instance).protected
    assert ledger.list_deployments()[0]["protected"]
    assert not ledger.gc_candidates("1s", protected=config.protected, **gc_args)
    assert not DeploymentHooks(ledger).reclaim_candidates(
        replace(config, gc_grace="1s"), include_paused=True
    )
    for action in (
        lambda: pause_deployment(config, ledger, row.instance),
        lambda: resume_deployment(config, ledger, row.instance),
        lambda: provisioner.destroy(row.instance),
    ):
        with pytest.raises(RuntimeError, match="protected"):
            action()
    lease = ledger.create_lease(row.instance, "reader", "1h")
    assert ledger.get_lease(lease.id).released_at is None
    live_config = config
    assert not ledger.get_deployment(row.instance).protected


@pytest.mark.parametrize("kind", ["registered", "adopted"])
def test_fresh_deployment_records_no_promotion(safety_env, kind):
    config, ledger, _, source, _ = safety_env
    description = in_checkout(source, config).describe("fresh")
    if kind == "registered":
        ledger.register_deployment("fresh", str(source), "owner", description=description)
    else:
        ledger.adopt_deployment(
            {**description.raw, "instance": "fresh", "checkout_path": str(source)}
        )
        ledger.record_app_description("fresh", description)
    assert ledger.get_deployment("fresh").app_contract == 1
    assert [e.kind for e in ledger.list_events() if e.subject == "fresh"] == [f"deployment.{kind}"]


@pytest.mark.parametrize("schema", [None, 2])
def test_legacy_classification_events_and_refusal_reasons(safety_env, schema):
    from cobox.hangar import lifecycle
    from cobox.hangar.app.runtime import require_managed
    from cobox.hangar.pause import pause_deployment
    from cobox.hangar.resume import resume_deployment

    config, ledger, _, source, _ = safety_env
    row = deployment(safety_env)
    manifest = source / "cobox.yaml"
    original = manifest.read_text()
    if schema is None:
        manifest.unlink()
        reason = "predates cobox.yaml"
    else:
        manifest.write_text(f"schema: {schema}\n")
        reason = f"has schema {schema}; this cobox supports 1; run cobox update"
    for classified in (False, True):
        if classified:
            Discovery.classify_legacy(ledger)
            Discovery.classify_legacy(ledger)
        with pytest.raises(AppContractError, match=reason):
            require_managed(ledger.get_deployment(row.instance))
        for action, call in (("pause", pause_deployment), ("resume", resume_deployment)):
            for invoke in (
                lambda action=action: lifecycle.schedule(config, ledger, action, row.instance),
                lambda call=call: call(config, ledger, row.instance),
            ):
                before = len(
                    [
                        e
                        for e in ledger.list_events(1000)
                        if e.kind == f"deployment.{action}_refused"
                    ]
                )
                with pytest.raises(RuntimeError, match=reason):
                    invoke()
                events = [
                    e for e in ledger.list_events(1000) if e.kind == f"deployment.{action}_refused"
                ]
                assert len(events) == before + 1
                assert reason in events[0].message
    events = [e for e in ledger.list_events(1000) if e.kind == "deployment.legacy"]
    assert len(events) == 1
    assert "cobox.yaml" in events[0].message
    if schema is not None:
        assert (
            "has schema 2; this cobox supports 1" in events[0].message
            and "cobox update" in events[0].message
        )
    manifest.write_text(original)
    Discovery.classify_legacy(ledger)
    Discovery.classify_legacy(ledger)
    assert not ledger.get_deployment(row.instance).legacy
    events = [e for e in ledger.list_events(1000) if e.kind == "deployment.promoted"]
    assert len(events) == 1 and "describe" in events[0].message
    manifest.unlink()
    Discovery.classify_legacy(ledger)
    assert len([e for e in ledger.list_events(1000) if e.kind == "deployment.legacy"]) == 2
