import json
import random
import re
import string
from pathlib import Path
from unittest.mock import Mock

import pytest
from app_support import seed_fixture, submit_running
from conftest import config_defaults

from cobox.fixtures import manager as fixtures
from cobox.fixtures.identity import IngestionIdentity
from cobox.fixtures.manager import (
    FixtureError,
    FixtureManager,
    FixtureRegistry,
    clone_fixture_databases,
    template_database_name,
)
from cobox.fixtures.receipts import ReceiptStore
from cobox.hangar.app import AppContractError
from cobox.hangar.hooks import HangarFixtureHooks


@pytest.mark.parametrize("role", ["product", "audit", "a" * 60])
def test_template_names_fit_postgres_limit(role):
    name = template_database_name("identity" * 20, "corpus" * 20, role)
    assert len(name) <= 63
    assert name == template_database_name("identity" * 20, "corpus" * 20, role)


def test_clone_refuses_existing_names_before_create(monkeypatch, config, ledger, managed):
    deployment = managed()
    monkeypatch.setattr(fixtures, "database_existence", lambda names, **kw: {"existing"})
    sql = Mock()
    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    with pytest.raises(FixtureError, match="existing"):
        clone_fixture_databases(
            {"audit": "existing"},
            {"audit": "cobox_fx_template"},
            config=config,
            deployment=deployment,
        )
    assert not sql.called


def test_clone_roles_and_cleanup_only_created_databases(monkeypatch, config, ledger, managed):
    deployment = managed()
    from cobox.core.ownership import Stamp

    monkeypatch.setattr(
        fixtures,
        "read_database_stamp",
        lambda *a, **k: Stamp({"daemon": "box", "deployment": deployment.uid}),
    )
    monkeypatch.setattr(
        fixtures,
        "database_existence",
        lambda names, **kw: {"first"} if names == ["first"] else set(),
    )
    statements = []

    def sql(statement, **kw):
        statements.append(statement)
        if 'CREATE DATABASE "second"' in statement:
            raise FixtureError("copy failed")

    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    with pytest.raises(FixtureError):
        clone_fixture_databases(
            {"first": "first", "second": "second"},
            {"first": "cobox_fx_one", "second": "cobox_fx_two"},
            config=config,
            deployment=deployment,
        )
    assert any("STRATEGY FILE_COPY" in value for value in statements)
    assert statements[-1] == 'DROP DATABASE IF EXISTS "first";'
    assert not any('DROP DATABASE IF EXISTS "second"' in value for value in statements)


def test_build_freezes_opaque_recipe_and_claims_job(config, ledger, app_repo, app_revision):
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    result = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
    )
    fixture = manager.registry.get(result["fixture"]["id"])
    assert fixture.state == "building"
    artifacts = Path(fixture.artifacts_dir)
    assert json.loads((artifacts / "recipe.json").read_text()) == {
        "name": "fake",
        "state_file": "state.json",
    }
    assert json.loads((artifacts / "identity.json").read_text())["identity"] == "fake:abc"
    assert ledger.list_jobs()[0].job_class == "ingest"
    assert manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="other"
    )["reused"]
    assert len(ledger.list_jobs()) == 1


@pytest.mark.parametrize("schema", [None, 2])
def test_build_refuses_before_claim_or_job(config, ledger, app_repo, schema):
    from app_support import git

    if schema is None:
        (app_repo / "cobox.yaml").unlink()
    else:
        (app_repo / "cobox.yaml").write_text("schema: 2")
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Unsupported app")
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    with pytest.raises(AppContractError):
        manager.schedule_build(recipe="corpus", revision="HEAD", source=app_repo, owner="owner")
    assert manager.registry.list() == []
    assert ledger.list_jobs() == []


def test_unknown_recipe_refuses_before_claim(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    adapter_overrides(**{"fixture recipe": {"exit_code": 7}})
    with pytest.raises(AppContractError):
        FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()).schedule_build(
            recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
        )
    assert FixtureRegistry(ledger.database).list() == []


def test_registry_stale_workers_cannot_publish_or_fail_winner(config, ledger, app_revision):
    registry = FixtureRegistry(ledger.database)
    identity = IngestionIdentity(app_revision, "fake:abc", "MISSING")
    fixture, won = registry.claim(
        "corpus", identity, config.state_dir / "artifacts", "sample", "build", "one", "winner"
    )
    assert won
    with pytest.raises(FixtureError):
        registry.ready(fixture.id, size_bytes=1, job_id="stale")
    registry.failed(fixture.id, "bad", job_id="stale")
    assert registry.get(fixture.id).state == "building"
    registry.ready(fixture.id, size_bytes=1, job_id="winner")
    registry.failed(fixture.id, "late failure", job_id="winner")
    assert registry.get(fixture.id).state == "ready"


def test_receipts_keyed_by_target_shape(config, ledger, app_revision):
    fixture = seed_fixture(config, ledger, app_revision)
    store = ReceiptStore(ledger.database)
    for tree in ("one", "two"):
        for identity in ("a", "b"):
            store.put(fixture.id, tree, identity, "ok", {"tree": tree})
    assert len(store.list(fixture.id)) == 4
    assert store.get(fixture.id, "one", "a").details == {"tree": "one"}


def test_remove_refuses_referenced_fixture(config, ledger, app_revision, managed):
    fixture = seed_fixture(config, ledger, app_revision)
    managed(fixture_id=fixture.id)
    with pytest.raises(FixtureError, match="referenced"):
        FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()).remove(fixture.id)


def test_concurrent_pending_build_callers_join_one_claim_and_one_job(
    config, ledger, app_repo, app_revision
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    barrier = Barrier(2)

    def schedule(owner):
        manager = FixtureManager(
            config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
        )
        barrier.wait()
        return manager.schedule_build(
            recipe="corpus", revision=app_revision, source=app_repo, owner=owner
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(schedule, ["one", "two"]))
    assert {result["fixture"]["id"] for result in results} == {results[0]["fixture"]["id"]}
    assert {result["job"]["id"] for result in results} == {results[0]["job"]["id"]}
    assert sorted(result["reused"] for result in results) == [False, True]
    assert len(ledger.list_jobs()) == len(FixtureRegistry(ledger.database).list()) == 1


FIXTURE_ID_BOUND = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"


@pytest.mark.parametrize("daemon_id", [None, "abcd", "z9z9"])
@pytest.mark.parametrize(
    "identity",
    [
        "buck2:" + "bd4fa63523b4d638bf1007cd401cf231",
        "3e64b0e56fbd7146",
        "unknown:adapter failed",
        "legacy",
        "Scheme_With.Odd:" + "X" * 200,
        "---:---",
    ],
)
def test_fixture_ids_fit_a_dns_label_for_any_recipe(tmp_path, daemon_id, identity):
    config = (
        config_defaults()
        if daemon_id is None
        else config_defaults(daemon_id=daemon_id, state_dir=tmp_path / "state")
    )
    prefix = "" if daemon_id is None else daemon_id + "-"
    parsed = IngestionIdentity(rev="f" * 40, identity=identity, migrations_tree="tree")
    generator = random.Random(identity + str(daemon_id))
    recipes = ["meeting-transcripts", "x", "-", "a" * 80, "a-" * 40, "Upper_Case.Recipe"]
    recipes += [
        "".join(generator.choices(string.ascii_lowercase + string.digits + "-_.", k=length))
        for length in range(1, 100)
    ]
    seen = set()
    for recipe in recipes:
        fixture_id = fixtures.new_fixture_id(config, recipe, parsed)
        assert re.fullmatch(FIXTURE_ID_BOUND, fixture_id), (recipe, fixture_id)
        assert fixture_id.startswith(prefix) and config.qualify_fixture(fixture_id) == fixture_id
        assert re.fullmatch(r"[0-9a-f]{12}", fixture_id[-12:])
        seen.add(fixture_id)
    assert len(seen) == len(recipes)


def test_fixture_ids_stay_readable():
    identity = IngestionIdentity(
        rev="f" * 40, identity="buck2:bd4fa63523b4d638bf1007cd401cf231", migrations_tree="tree"
    )
    fixture_id = fixtures.new_fixture_id(config_defaults(), "meeting-transcripts", identity)
    assert fixture_id.startswith("meeting-transcripts-buck2-bd4fa63523b4d638-")
    unknown = IngestionIdentity(
        rev="0123456789abcdef" * 2 + "0" * 8, identity="unknown:x", migrations_tree="tree"
    )
    assert unknown.fixture_suffix == "unknown-0123456789abcd"


def _record_inputs(ledger, fixture, inputs="sha256:fake-inputs", summary="fake corpus"):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET inputs=?, inputs_summary=? WHERE id=?",
            (inputs, summary, fixture.id),
        )


def test_build_does_not_reuse_ready_fixture_refused_for_migration_not_forward(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    from cobox.hangar.reuse import ReuseBlocked

    fixture = seed_fixture(config, ledger, app_revision, fixture_id="old-migrations")
    _record_inputs(ledger, fixture)
    adapter_overrides(
        **{
            "fixture check": {
                "json": {
                    "schema": 1,
                    "fixtures": [
                        {
                            "artifacts": fixture.artifacts_dir,
                            "compatible": False,
                            "blockers": [
                                {
                                    "code": "migration_not_forward",
                                    "reason": "the migrations changed since the fixture was built",
                                    "evidence": {
                                        "fixture_migrations_tree": "e32ca640",
                                        "target_migrations_tree": "189215ef",
                                    },
                                }
                            ],
                            "qdrant_index_additions": [],
                        }
                    ],
                }
            }
        }
    )
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    with pytest.raises(ReuseBlocked) as caught:
        manager.ensure(recipe="corpus", revision=app_revision, source=app_repo, owner="owner")
    assert caught.value.result["blockers"][0]["code"] == "migration_not_forward"
    assert "cobox fixture build" in caught.value.result["build_command"]

    built = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner", fresh=False
    )
    assert built["reused"] is False
    assert built["fixture"]["id"] != fixture.id
    assert built["fixture"]["state"] == "building"
    assert built["job"]["class"] == "ingest"
    assert len(ledger.list_jobs()) == 1


def test_build_reuses_compatible_ready_fixture_and_fresh_forces_new_build(
    config, ledger, app_repo, app_revision
):
    fixture = seed_fixture(config, ledger, app_revision, fixture_id="compatible-ready")
    _record_inputs(ledger, fixture)
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    reused = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner", fresh=False
    )
    assert reused["reused"] is True
    assert reused["fixture"]["id"] == fixture.id
    assert reused["job"] is None
    assert ledger.list_jobs() == []

    forced = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner", fresh=True
    )
    assert forced["reused"] is False
    assert forced["fixture"]["id"] != fixture.id
    assert forced["fixture"]["state"] == "building"
    assert forced["job"]["class"] == "ingest"
    assert len(ledger.list_jobs()) == 1


def test_build_skips_ready_fixture_with_missing_artifacts_or_templates(
    config, ledger, app_repo, app_revision
):
    fixture = seed_fixture(config, ledger, app_revision, fixture_id="broken-artifacts")
    _record_inputs(ledger, fixture)
    (Path(fixture.artifacts_dir) / "receipt.json").unlink()
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    built = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner", fresh=False
    )
    assert built["reused"] is False
    assert built["fixture"]["id"] != fixture.id
    assert len(ledger.list_jobs()) == 1


def test_build_builds_new_fixture_when_newer_same_inputs_fixture_blocks_ensure(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    older = seed_fixture(config, ledger, app_revision, fixture_id="older-compatible")
    newer = seed_fixture(config, ledger, app_revision, fixture_id="newer-blocked")
    _record_inputs(ledger, older)
    _record_inputs(ledger, newer)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET identity='other:id' WHERE id=?", (newer.id,))
    adapter_overrides(
        **{
            "fixture check": {
                "json": {
                    "schema": 1,
                    "fixtures": [
                        {
                            "artifacts": older.artifacts_dir,
                            "compatible": True,
                            "blockers": [],
                            "qdrant_index_additions": [],
                        },
                        {
                            "artifacts": newer.artifacts_dir,
                            "compatible": False,
                            "blockers": [
                                {
                                    "code": "migration_not_forward",
                                    "reason": "newer fixture is incompatible",
                                    "evidence": {},
                                }
                            ],
                            "qdrant_index_additions": [],
                        },
                    ],
                }
            }
        }
    )
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    built = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner", fresh=False
    )
    assert built["reused"] is False
    assert built["fixture"]["id"] not in {older.id, newer.id}
    assert len(ledger.list_jobs()) == 1


def test_build_refuses_when_fixture_check_is_unavailable_unless_fresh(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision, fixture_id="check-fails")
    _record_inputs(ledger, fixture)
    adapter_overrides(**{"fixture check": {"exit_code": 1, "stderr": "check crashed"}})
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    with pytest.raises(FixtureError, match="fixture_check_unavailable.*--fresh") as caught:
        manager.schedule_build(
            recipe="corpus", revision=app_revision, source=app_repo, owner="owner", fresh=False
        )
    assert caught.value.evidence["code"] == "fixture_check_unavailable"
    assert str(caught.value).count("repro=") == 1
    assert caught.value.evidence["next_command"].startswith("cobox fixture build ")
    assert caught.value.evidence["next_command"].endswith(" --fresh")
    assert ledger.list_jobs() == []

    forced = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner", fresh=True
    )
    assert forced["reused"] is False
    assert len(ledger.list_jobs()) == 1


def test_pending_build_refuses_sharing_across_different_migrations_trees(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    from app_support import git

    adapter_overrides(
        identity={
            "json": {
                "schema": 1,
                "identity": "fake:abc",
                "paths": ["input.txt"],
                "migrations_tree": "tree-a",
            }
        }
    )
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    first = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="one"
    )
    (app_repo / "input.txt").write_text("new migration revision")
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Change migrations")
    adapter_overrides(
        identity={
            "json": {
                "schema": 1,
                "identity": "fake:abc",
                "paths": ["input.txt"],
                "migrations_tree": "tree-b",
            }
        }
    )
    with pytest.raises(FixtureError, match="migrations tree.*cobox cancel") as caught:
        manager.schedule_build(recipe="corpus", revision="HEAD", source=app_repo, owner="two")
    assert caught.value.evidence["code"] == "pending_build_migrations_mismatch"
    assert caught.value.evidence["fixture_id"] == first["fixture"]["id"]
    assert caught.value.evidence["job_id"] == first["job"]["id"]
    assert len(ledger.list_jobs()) == 1


def _setup_worker_build(config, ledger, app_repo, app_revision, tmp_path, monkeypatch):
    from dataclasses import replace

    from cobox.hangar.provision import Provisioner

    config = replace(config, repository=app_repo, secrets_source=app_repo / "secrets.env")
    (app_repo / "secrets.env").write_text("test secret")
    monkeypatch.setattr(fixtures, "load_config", lambda **kw: config)
    monkeypatch.setattr(Provisioner, "_fork_checkout", lambda *_: app_repo)
    monkeypatch.setattr(Provisioner, "_remove_fork", lambda *_a, **_k: None)
    monkeypatch.setattr(Provisioner, "_prepare_checkout", lambda *_a, **_k: None)
    monkeypatch.setattr(Provisioner, "_deploy_metadata", lambda *_: (None, None, None))
    monkeypatch.setattr("cobox.core.units.stop", lambda *_a, **_k: None)
    monkeypatch.setattr("cobox.hangar.provision.submit_job", submit_running)
    monkeypatch.setattr(
        fixtures,
        "freeze_databases",
        lambda _ns, _dbs, templates, *_a, **_k: {
            "database_sizes": {name: 10 for name in templates.values()},
            "size_bytes": 10 * len(templates),
        },
    )
    monkeypatch.setattr(fixtures, "drop_template_databases", lambda *_a, **_k: None)
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    result = manager.schedule_build(
        recipe="corpus",
        revision=app_revision,
        source=app_repo,
        owner="owner",
        instance="builder",
    )
    return config, manager, manager.registry.get(result["fixture"]["id"]), result["job"]["id"]


def test_worker_build_streams_stages_and_adapter_stderr_and_redacts_secrets(
    config, ledger, app_repo, app_revision, tmp_path, monkeypatch, adapter_overrides, capsys
):
    from dataclasses import replace

    config = replace(
        config,
        infra=replace(
            config.infra,
            postgres_namespace=None,
            postgres_target=None,
            postgres_url="postgresql://pguser:s3cr3tP4ss@127.0.0.1:5432/postgres",
        ),
    )
    config, manager, fixture, job_id = _setup_worker_build(
        config, ledger, app_repo, app_revision, tmp_path, monkeypatch
    )
    adapter_overrides(
        **{
            "fixture setup": {"stderr": "setup: fetched manifest\n"},
            "fixture prepare": {
                "stderr": (
                    "prepare: importing companies (1/2)\n"
                    "prepare: connecting postgresql://pguser:s3cr3tP4ss@127.0.0.1:5432/appdb\n"
                    "prepare: raw secret leak s3cr3tP4ss\n"
                    "prepare: settling complete\n"
                ),
                "json": {"schema": 1, "ok": True, "details": {"companies": 2}},
            },
            "fixture verify": {
                "stderr": "verify: smoke query ok\n",
                "json": {"schema": 1, "ok": True, "details": {"checked": True}, "smoke": {"n": 2}},
            },
            "fixture inputs": {"stderr": "inputs: hashed 3 files\n"},
            "fixture evidence": {"stderr": "evidence: counted rows\n"},
        }
    )

    assert fixtures._worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 0

    captured = capsys.readouterr()
    assert captured.out == ""
    err = captured.err
    # Concise timestamped stage headers for each major build phase.
    for marker in (
        f"cobox fixture: building fixture {fixture.id}",
        "cobox fixture: checking claimed recipe inputs",
        "cobox fixture: running fixture setup",
        "cobox fixture: deploying build instance builder",
        "cobox fixture: checking provider routes for builder",
        "cobox fixture: running fixture prepare (instance builder)",
        "cobox fixture: running fixture verify --smoke (instance builder)",
        "cobox fixture: verifying realized recipe inputs",
        "cobox fixture: freezing build stack builder",
        "cobox fixture: running fixture evidence (instance builder)",
        f"cobox fixture: fixture {fixture.id} marked ready",
        "cobox fixture: destroying build instance builder",
        f"cobox fixture: fixture build complete: {fixture.id}",
    ):
        assert marker in err, f"missing stage marker {marker!r} in:\n{err}"

    # Adapter stderr output from prepare/verify/setup/inputs/evidence is retained on success.
    assert "setup: fetched manifest\n" in err
    assert "prepare: importing companies (1/2)\n" in err
    assert "prepare: settling complete\n" in err
    assert "verify: smoke query ok\n" in err
    assert "inputs: hashed 3 files\n" in err
    assert "evidence: counted rows\n" in err

    # Secrets from postgres_url are redacted in streamed adapter stderr.
    assert "s3cr3tP4ss" not in err
    assert "postgresql://pguser:***@127.0.0.1:5432/appdb" in err
    assert "prepare: raw secret leak ***" in err

    # Strict stdout JSON parsing remains intact.
    receipt = json.loads((Path(fixture.artifacts_dir) / "receipt.json").read_text())
    assert receipt["prepare"] == {"companies": 2}
    assert receipt["verify"] == {"checked": True}
    assert receipt["smoke_query"] == {"n": 2}


def test_worker_build_failure_keeps_streamed_stderr_and_error_tail(
    config, ledger, app_repo, app_revision, tmp_path, monkeypatch, adapter_overrides, capsys
):
    config, manager, fixture, job_id = _setup_worker_build(
        config, ledger, app_repo, app_revision, tmp_path, monkeypatch
    )
    adapter_overrides(
        **{
            "fixture prepare": {
                "stderr": "prepare: step 1\nprepare: fatal boom\n",
                "json": {"schema": 1, "ok": False, "reason": "ingest failed", "details": {}},
            }
        }
    )

    assert fixtures._worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "prepare: step 1\n" in captured.err
    assert "prepare: fatal boom\n" in captured.err
    assert "cobox fixture build failed:" in captured.err
    failed = manager.registry.get(fixture.id)
    assert failed.state == "failed"
    assert "ingest failed" in (failed.notes or "")
    assert "prepare: fatal boom" in (failed.notes or "")


def test_worker_resume_streams_resume_stages_and_prepare_stderr(
    config, ledger, app_repo, app_revision, tmp_path, monkeypatch, adapter_overrides, capsys
):
    config, manager, fixture, first_job_id = _setup_worker_build(
        config, ledger, app_repo, app_revision, tmp_path, monkeypatch
    )
    # Fail prepare on the first build so the deployment is retained.
    adapter_overrides(
        **{
            "fixture prepare": {
                "stderr": "attempt 1 failed\n",
                "json": {"schema": 1, "ok": False, "reason": "transient error", "details": {}},
            }
        }
    )
    assert (
        fixtures._worker_build(fixture.id, app_repo, first_job_id, hooks=HangarFixtureHooks()) == 1
    )
    ledger.finish_job(first_job_id, "failed", error="transient error")
    capsys.readouterr()

    resumed = manager.resume(fixture.id, prepare_args=("--retry-failed",))
    resume_job_id = resumed["job"]["id"]
    adapter_overrides(
        **{
            "fixture prepare": {
                "stderr": "resume: retrying failed batch\nresume: done\n",
                "json": {"schema": 1, "ok": True, "details": {"resumed": True}},
            }
        }
    )
    assert (
        fixtures._worker_build(
            fixture.id,
            Path("."),
            resume_job_id,
            resume=True,
            prepare_args=("--retry-failed",),
            hooks=HangarFixtureHooks(),
        )
        == 0
    )
    captured = capsys.readouterr()
    assert captured.out == ""
    assert f"cobox fixture: resuming fixture {fixture.id}" in captured.err
    assert "cobox fixture: running fixture prepare --resume (instance builder)" in captured.err
    assert "resume: retrying failed batch\nresume: done\n" in captured.err
    assert manager.registry.get(fixture.id).state == "ready"


def test_redact_log_text_covers_credentials_tokens_and_prefixes():
    sample = "\n".join(
        [
            "url=https://alice:hunter2@api.example.com/v1?token=query_tok_99&ok=1",
            "redis=redis://default:r3d1sPw@127.0.0.1:6379/0",
            "redis_no_user=redis://:passonly_secret@127.0.0.1:6379/0",
            "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.signature",
            "Authorization: Basic dXNlcjpwYXNzd29yZA==",
            "Authorization: Token tok_drf_secret_987654",
            "header bearer standalone_bearer_tok_123",
            "api_key=kv_secret_1 apikey: kv_secret_2",
            'OPENAI_API_KEY="quoted_openai_secret"',
            "AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "SECRET_KEY_BASE=super_secret_base_key_123",
            "access_token=at_secret refresh_token: rt_secret auth_token='auth_secret'",
            'client_secret=cs_secret password="my secret pass" passwd=rootsecret',
            "keys: sk-1234567890abcdef ghp_1234567890abcdef gho_abcdef1234567890",
            "more: github_pat_11ABCDEF_0123456789 AKIAIOSFODNN7EXAMPLE",
            "safe: Basic check passed tokens: 12450 token_count=42 http://127.0.0.1:8770/api/jobs",
        ]
    )
    redacted = fixtures.redact_log_text(sample)
    for leaked in (
        "hunter2",
        "query_tok_99",
        "r3d1sPw",
        "passonly_secret",
        "eyJhbGciOiJIUzI1NiJ9",
        "dXNlcjpwYXNzd29yZA==",
        "tok_drf_secret_987654",
        "standalone_bearer_tok_123",
        "kv_secret_1",
        "kv_secret_2",
        "quoted_openai_secret",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "super_secret_base_key_123",
        "at_secret",
        "rt_secret",
        "auth_secret",
        "cs_secret",
        "my secret pass",
        "rootsecret",
        "sk-1234567890abcdef",
        "ghp_1234567890abcdef",
        "gho_abcdef1234567890",
        "github_pat_11ABCDEF_0123456789",
        "AKIAIOSFODNN7EXAMPLE",
    ):
        assert leaked not in redacted, f"secret {leaked!r} leaked in:\n{redacted}"

    assert "https://alice:***@api.example.com/v1?token=***&ok=1" in redacted
    assert "redis://default:***@127.0.0.1:6379/0" in redacted
    assert "redis://:***@127.0.0.1:6379/0" in redacted
    assert "Authorization: Bearer ***" in redacted
    assert "Authorization: Basic ***" in redacted
    assert "Authorization: Token ***" in redacted
    assert "AWS_SECRET_ACCESS_KEY=***" in redacted
    assert "SECRET_KEY_BASE=***" in redacted
    assert (
        "safe: Basic check passed tokens: 12450 token_count=42 http://127.0.0.1:8770/api/jobs"
        in redacted
    )


def test_redact_log_text_and_flush_cut_are_linear_time():
    import time

    from cobox.hangar.app import adapter as adapter_module

    adversarial_inputs = [
        "a-" * 8192,
        "a-" * 8192 + " foo=bar",
        "sk-" * 5000,
        "http://" * 2048,
        "http://" * 2048 + "x@y",
        "http://" + "a" * 16384 + "@",
    ]
    for sample in adversarial_inputs:
        started = time.monotonic()
        fixtures.redact_log_text(sample)
        elapsed = time.monotonic() - started
        assert elapsed < 0.2, f"redact_log_text took {elapsed:.3f}s on {sample[:32]!r}"

    for line in ("a " * 4096, " " * 8192, "a," * 4096, "a" * 8000 + " " * 8000):
        started = time.monotonic()
        cut = adapter_module._find_safe_flush_cut(line, adapter_module.STDERR_LINE_OVERLAP)
        elapsed = time.monotonic() - started
        assert 1 <= cut <= len(line)
        assert elapsed < 0.05, f"_find_safe_flush_cut took {elapsed:.3f}s on {line[:16]!r}"


@pytest.mark.parametrize(
    ("payload_factory", "secret"),
    [
        (
            lambda cut: (
                "pad " * (cut // 4)
                + "Authorization: Bearer boundary_bearer_secret_123 "
                + "z" * 1200
            ),
            "boundary_bearer_secret_123",
        ),
        (
            lambda cut: "pad " * (cut // 4) + "api_key=boundary_kv_secret_456 " + "z" * 1200,
            "boundary_kv_secret_456",
        ),
        (
            lambda cut: (
                '{"pad":"'
                + "a" * (cut - 10)
                + '","api_key":"json_boundary_secret_789","tail":"'
                + "b" * 1200
                + '"}'
            ),
            "json_boundary_secret_789",
        ),
        (
            lambda cut: (
                "a" * (cut - 8) + "https://alice:unbroken_blob_pw@example.com/db" + "b" * 1200
            ),
            "unbroken_blob_pw",
        ),
        (
            lambda cut: (
                "pad " * ((cut - 16) // 4) + 'password="boundary quoted secret value" ' + "z" * 1200
            ),
            "boundary quoted secret value",
        ),
    ],
)
def test_worker_log_streaming_redacts_credentials_straddling_forced_flush_boundary(
    config, tmp_path, payload_factory, secret
):
    import io

    from cobox.hangar.app import Adapter, read_manifest
    from cobox.hangar.app import adapter as adapter_module

    cut = adapter_module.STDERR_LINE_BUFFER_LIMIT - adapter_module.STDERR_LINE_OVERLAP
    payload = payload_factory(cut)
    assert "\n" not in payload
    assert len(payload) > adapter_module.STDERR_LINE_BUFFER_LIMIT

    payload_file = tmp_path / "payload.txt"
    payload_file.write_text(payload, encoding="utf-8")
    checkout = tmp_path / "app"
    checkout.mkdir()
    script = checkout / "adapter.py"
    script.write_text(
        "import json, sys\n"
        "from pathlib import Path\n"
        "data = Path(sys.argv[1]).read_bytes()\n"
        "for offset in range(0, len(data), 1024):\n"
        "    sys.stderr.buffer.write(data[offset:offset + 1024])\n"
        "    sys.stderr.buffer.flush()\n"
        "print(json.dumps({'schema': 1, 'ok': True, 'details': {}}))\n"
    )
    (checkout / "cobox.yaml").write_text(
        f"schema: 1\napp: fakeapp\nadapter: [python3, {script.name}, {payload_file}]\n"
    )
    out = io.StringIO()
    log = fixtures._WorkerLog(config, stream=out)
    adapter = Adapter(
        read_manifest(checkout),
        checkout,
        "abc123",
        check_effect=lambda *_: None,
        stderr_sink=log.write,
    )
    answer = adapter.fixture_prepare("dummy", tmp_path, "fx-1", timeout=10)
    assert answer.ok is True
    logged = out.getvalue()
    assert secret not in logged
    assert "***" in logged
