"""Port generic reuse and interrupted-work behavior from the pre-adapter implementation."""

import json
import shutil
import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest
from app_support import seed_fixture, submit_running
from test_api import client as client
from test_attach_and_verify import attached as attached
from test_provision import provisioner as provisioner
from test_reuse import decide

from cobox.core.ports import PortRefused
from cobox.fixtures import manager as fixtures
from cobox.fixtures import qdrant as qdrant_fixtures
from cobox.fixtures.manager import FixtureManager
from cobox.hangar.app import AppContractError
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.provision import ProvisionError
from cobox.hangar.retarget import _finish_failed_rollback
from cobox.hangar.reuse import ReuseBlocked


@pytest.mark.parametrize("action", ["share", "resume", "retarget"])
@pytest.mark.parametrize("missing", ["artifacts", "templates", "both"])
def test_missing_artifacts_and_templates_only_block_attach(
    config, ledger, app_repo, app_revision, managed, adapter_overrides, action, missing
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(
        fixture_id=fixture.id,
        target_identity=fixture.identity,
        target_migrations_tree=fixture.migrations_tree,
    )
    if action == "resume":
        ledger.begin_pause(row.instance)
        ledger.record_pause_resources(row.instance, [], [])
        ledger.complete_pause(row.instance)
    with ledger.database.transaction() as connection:
        if missing in {"templates", "both"}:
            connection.execute("UPDATE fixture SET template_databases='{}'")
        if action == "retarget":
            # A target check is independent of attach artifacts, and records this old shape.
            connection.execute("UPDATE deployment SET revision='old',checkout_revision='old'")
    if missing in {"artifacts", "both"}:
        shutil.rmtree(fixture.artifacts_dir)
    if action == "retarget":
        import cobox.hangar.retarget

        original = cobox.hangar.retarget.candidate_check

        # Keep every generic placement gate; adapter/source details have separate integration tests.
        def candidate(*args, **kwargs):
            if args[2].instance == row.instance:
                from cobox.hangar.app.results import RetargetCheck

                return RetargetCheck(
                    raw={"expected_configuration_fingerprint": "fake-config"},
                    allowed=True,
                    evidence={},
                    expected_configuration_fingerprint="fake-config",
                )
            return original(*args, **kwargs)

        from unittest.mock import patch

        with patch.object(cobox.hangar.retarget, "candidate_check", candidate):
            result = decide(config, ledger, app_repo, app_revision)
    else:
        result = decide(config, ledger, app_repo, app_revision)
    assert result["action"] == action and not result["blockers"]
    with pytest.raises(ReuseBlocked) as failure:
        decide(config, ledger, app_repo, app_revision, select_deployment=False)
    assert {b["code"] for b in failure.value.result["blockers"]} <= {
        "missing_artifacts",
        "missing_templates",
    }


def test_blocked_summary_names_unavailable_target_identity(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    adapter_overrides(identity={"exit_code": 7})
    with pytest.raises(ReuseBlocked) as failure:
        decide(config, ledger, app_repo, app_revision)
    assert failure.value.result["fixture_drift"]["summary"].endswith(
        " Ingestion identity unavailable: adapter failed."
    )


def test_blocked_artifacts_offer_only_usable_older_fixtures(config, ledger, app_repo, app_revision):
    old = seed_fixture(config, ledger, app_revision, fixture_id="old")
    newest = seed_fixture(config, ledger, app_revision, fixture_id="newest")
    shutil.rmtree(newest.artifacts_dir)
    with pytest.raises(ReuseBlocked) as failure:
        decide(config, ledger, app_repo, app_revision, instance="chosen", release=True)
    alternatives = failure.value.result["blockers"][0]["evidence"]["alternatives"]
    assert len(alternatives) == 1 and alternatives[0]["fixture_id"] == old.id
    import shlex

    from cobox.cli import parser

    args = parser().parse_args(shlex.split(alternatives[0]["command"])[1:])
    assert args.instance == "chosen" and args.release


@pytest.mark.parametrize("named", [False, True])
def test_colliding_instance_refused_before_work_and_generated_names_rerolled(
    client, ledger, app_repo, app_revision, monkeypatch, named
):
    forks, removed, launched = [], [], []

    def fork(self, instance, app):
        path = app_repo.parent / instance
        shutil.copytree(app_repo, path)
        forks.append(instance)
        return path

    def remove(self, instance, app):
        assert ledger.get_deployment(instance).checkout_path == str(app_repo.parent / instance)
        shutil.rmtree(app_repo.parent / instance)
        removed.append(instance)

    monkeypatch.setattr("cobox.hangar.provision.Provisioner._fork_checkout", fork)
    monkeypatch.setattr("cobox.hangar.provision.Provisioner._remove_fork", remove)
    monkeypatch.setattr("cobox.api.launch", lambda config, payload, unit: launched.append(payload))
    check = ledger.reserve_provision_ports

    def collision(instance, ports):
        if len(forks) == 1:
            raise PortRefused("ports [12345] already listening on host")
        check(instance, ports)

    monkeypatch.setattr(ledger, "reserve_provision_ports", collision)
    payload = dict(rev=app_revision, source=str(app_repo), owner="owner", fork=True)
    if named:
        payload["instance"] = "chosen"
    response = client.post("/api/deployments", json=payload)
    assert removed == forks[:1]
    if named:
        assert response.status_code == 409 and response.json()["detail"]["action"] == "blocked"
        assert response.json()["detail"]["blockers"][0]["code"] == "port_collision"
        from cobox.core import attempts

        attempts.flush(ledger.database)
        record = attempts.get(ledger.database, response.json()["attempt_id"])
        assert record["outcome"] == record["path"] == "refused"
        assert not ledger.list_deployments() and not ledger.list_leases() and not launched
    else:
        assert response.status_code == 201 and len(forks) == 2 and forks[0] != forks[1]
        assert launched[0]["instance"] == forks[1]
        assert launched[0]["prepared_fork"] == str(app_repo.parent / forks[1])


def test_rollback_unreadable_head_keeps_last_recorded_revision_and_recovers_unknown(
    provisioner, ledger, managed, app_repo, monkeypatch
):
    from app_support import git

    row = managed(revision=git(app_repo, "rev-parse", "HEAD"))
    lease = ledger.begin_retarget(row, "unit", "caller", "1h")
    monkeypatch.setattr(
        provisioner, "_checked", Mock(side_effect=ProvisionError("HEAD unreadable"))
    )
    _finish_failed_rollback(
        provisioner,
        dict(
            instance=row.instance,
            unit="unit",
            previous_revision=row.revision,
            previous_unit=row.unit_name,
            lease_id=lease.id,
        ),
        "checkout failed",
    )
    current = ledger.get_deployment(row.instance)
    assert current.revision == row.revision and current.checkout_revision == row.checkout_revision
    assert current.state == "degraded" and current.adapter_unknown_sources.keys() == {"checkout"}
    Discovery.classify_legacy(ledger)
    assert not ledger.get_deployment(row.instance).adapter_unknown
    assert ledger.get_lease(lease.id).released_at is not None


def test_capture_does_not_attempt_dead_claimed_template_cleanup(
    config, ledger, managed, app_repo, tmp_path, monkeypatch
):
    row = managed()
    source = tmp_path / "state.json"
    source.write_text("{}")
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    cleanup = Mock(side_effect=AssertionError("new UUID cannot reclaim templates"))
    monkeypatch.setattr(manager.registry, "cleanup_claimed_templates", cleanup)
    result = manager.schedule_capture(
        instance=row.instance, recipe="corpus", state_file=source, owner="owner"
    )
    assert result["fixture"]["state"] == "building"
    cleanup.assert_not_called()


def test_unitless_build_crash_cleans_recorded_fork_before_deleting_row(
    config, ledger, tmp_path, monkeypatch
):
    job = submit_running(
        ledger, config, job_id="builder", job_class="ingest", owner="owner", argv=["prepare"]
    )
    seed_fixture(config, ledger, "rev")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building',job_id=?,built_from_instance='builder'", (job.id,)
        )
    ledger.record_provision_checkout(
        "builder",
        None,
        tmp_path,
        fork_created=True,
        owner="owner",
        revision="rev",
        app="fakeapp",
        fork_tool="fork-tool",
        fixture_build_job_id=job.id,
    )
    ledger.finish_job(job.id, "failed", exit_code=137)
    removed = []

    def remove(self, *args, expected):
        assert expected == ledger.get_deployment("builder") and expected.fork_created
        removed.append(args)

    monkeypatch.setattr("cobox.hangar.provision.Provisioner._remove_fork", remove)
    Discovery(config).reconcile_deploy_requests(ledger)
    assert removed == [("builder", "fakeapp")] and not ledger.list_deployments()


def test_failed_unstarted_cleanup_keeps_resource_ownership(config, ledger, tmp_path, monkeypatch):
    from cobox.hangar.provision import Provisioner

    ledger.record_provision_checkout(
        "builder",
        "worker",
        tmp_path,
        fork_created=True,
        owner="owner",
        revision="rev",
        app="fakeapp",
        fork_tool="fork-tool",
    )
    monkeypatch.setattr(
        Provisioner, "_remove_fork", Mock(side_effect=ProvisionError("fork removal failed"))
    )
    monkeypatch.setattr(Discovery, "_unit_running", lambda *args: False)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET created_at='2000-01-01T00:00:00Z'")
    Discovery(config).reconcile_deploy_requests(ledger)
    row = ledger.get_deployment("builder")
    assert row.state == "degraded" and row.fork_created and "cleanup failed" in row.notes


def test_adapter_unknown_can_recur_after_positive_answer(
    config, ledger, managed, app_repo, adapter_overrides
):
    row = managed()
    adapter_overrides(ready={"exit_code": 7, "stderr": "temporarily down"})
    with pytest.raises(AppContractError):
        in_checkout(app_repo, config).ready(row.instance)
    adapter_overrides()
    in_checkout(app_repo, config).ready(row.instance)
    adapter_overrides(ready={"exit_code": 7, "stderr": "temporarily down"})
    with pytest.raises(AppContractError):
        in_checkout(app_repo, config).ready(row.instance)
    assert len([e for e in ledger.list_events() if e.kind == "adapter.unknown"]) == 2


@pytest.mark.parametrize("lifecycle", ["destroy", "recreate"])
def test_instance_recreation_or_destroy_clears_event_suppression(ledger, managed, lifecycle):
    row = managed()
    ledger.append_event_if_changed("adapter.unknown", row.instance, "old", scope="ready")
    ledger.set_deployment_state(row.instance, "gone")
    if lifecycle == "recreate":
        managed()
    assert ledger.append_event_if_changed("adapter.unknown", row.instance, "old", scope="ready")
    assert len([e for e in ledger.list_events() if e.kind == "adapter.unknown"]) == 2


def test_pending_old_hex_builds_do_not_share_across_revisions(ledger):
    with ledger.database.transaction() as connection:
        for fixture_id, revision in [("first", "old"), ("second", "new")]:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,source_rev,state,created_at,provenance) "
                "VALUES (?,'corpus',?,?,'building','now','build')",
                (fixture_id, "a" * 40, revision),
            )
        columns = {row[1] for row in connection.execute("PRAGMA table_info(deployment)")}
        assert "adapter_unknown_source" not in columns and "adapter_unknown_reason" not in columns
        assert len(connection.execute("SELECT * FROM fixture").fetchall()) == 2


def test_qdrant_undeclared_family_is_always_a_typed_error(tmp_path, monkeypatch):
    monkeypatch.setattr(
        qdrant_fixtures,
        "_manifest",
        lambda *a: {"collections": [{"family": "missing", "spec": {}}]},
    )
    with pytest.raises(qdrant_fixtures.QdrantFixtureError, match="does not declare"):
        qdrant_fixtures.attach(
            Mock(),
            "fixture",
            "sample",
            tmp_path,
            qdrant={"collections": [], "alias_prefix": "fake_"},
        )


def test_qdrant_attach_allows_specs_without_payload_indexes(tmp_path, monkeypatch, managed):
    managed()
    entry = dict(
        family="docs",
        spec={},
        alias_suffix="docs__one",
        shards=[],
        point_count=0,
        config_fingerprint=qdrant_fixtures._digest(qdrant_fixtures._declared_spec(1, 1, {})),
    )
    monkeypatch.setattr(qdrant_fixtures, "_manifest", lambda *a: {"collections": [entry]})
    monkeypatch.setattr(qdrant_fixtures, "_local_shards", lambda *a: [])
    monkeypatch.setattr(qdrant_fixtures, "_collection", lambda *a: {})
    monkeypatch.setattr(
        qdrant_fixtures, "_config_fingerprint", lambda info, spec: qdrant_fixtures._digest(spec)
    )
    monkeypatch.setattr(qdrant_fixtures, "_point_count", lambda *a: 0)
    monkeypatch.setattr(qdrant_fixtures, "_aliases", lambda *a: {})
    calls = []
    monkeypatch.setattr(qdrant_fixtures, "_request", lambda *a, **kw: calls.append((a, kw)) or {})
    client = Mock()
    client.get.return_value.status_code = 404
    created = qdrant_fixtures.attach(
        client,
        "fixture",
        "sample",
        tmp_path,
        qdrant={"collections": [{"family": "docs", "spec": {}}], "alias_prefix": "fake_"},
    )
    assert len(created) == 1
    create = next(kw["json"] for args, kw in calls if args[1] == "PUT")
    assert create["replication_factor"] == create["write_consistency_factor"] == 1


def test_capture_rejects_missing_state_file_before_identity_or_database_access(
    config, ledger, managed, tmp_path, monkeypatch
):
    row = managed()
    manager = FixtureManager(config, ledger.database, hooks=HangarFixtureHooks())
    monkeypatch.setattr(
        manager.identity_resolver,
        "resolve",
        Mock(side_effect=AssertionError("identity before state validation")),
    )
    with pytest.raises(fixtures.FixtureError, match="state_file"):
        manager.schedule_capture(
            instance=row.instance,
            recipe="corpus",
            state_file=tmp_path / "missing.json",
            owner="owner",
        )
    assert not manager.registry.list() and not ledger.list_jobs()


def test_capture_refuses_low_postgres_volume_space(config, ledger, monkeypatch):
    monkeypatch.setattr(fixtures, "database_existence", lambda *a, **k: set())
    monkeypatch.setattr(fixtures, "database_sizes", lambda *a, **k: {"size_bytes": 1000})
    monkeypatch.setattr(fixtures.shell, "run", lambda *a, **k: Mock(returncode=0, stdout="1499\n"))
    sql = Mock(side_effect=AssertionError("capture before capacity guard"))
    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    with pytest.raises(fixtures.FixtureError, match="volume lacks capture space"):
        fixtures.capture_fixture_databases(
            {"catalog": "source"},
            {"catalog": "cobox_fx_template"},
            config=config,
            fixture_id="fixture",
        )
    sql.assert_not_called()


def test_old_hex_fixture_identity_retains_drift_history_without_comparison(
    config, ledger, app_repo, app_revision
):
    seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET identity=?", ("a" * 40,))
    result = decide(config, ledger, app_repo, app_revision, select_deployment=False)
    assert result["fixture_drift"]["identity_matches"] is None
    assert result["fixture_drift"]["commits_behind"] == 0
    assert "legacy ingestion identity, not comparable" in result["fixture_drift"]["summary"]


def test_template_maps_do_not_populate_unused_compatibility_columns(config, ledger, app_revision):
    fixture = seed_fixture(config, ledger, app_revision)
    assert (
        fixture.template_databases
        and fixture.product_template_db is None
        and fixture.lash_template_db is None
    )


@pytest.mark.parametrize("invalid", ["a-", "-a", "a" * 15])
def test_invalid_instance_refused_before_any_adapter_call(
    provisioner, ledger, app_repo, monkeypatch, invalid
):
    describe = Mock(side_effect=AssertionError("invalid name reached adapter"))
    monkeypatch.setattr("cobox.hangar.app.Adapter.describe", describe)
    with pytest.raises(ProvisionError, match="instance must"):
        provisioner.deploy(
            revision="HEAD", instance=invalid, owner="owner", ttl="1h", checkout=app_repo
        )
    describe.assert_not_called()
    assert not ledger.list_deployments() and not ledger.list_jobs()


def test_unknown_provider_result_is_logged_again_after_recovery(ledger, managed, adapter_overrides):
    from cobox.hangar.provider_check import check_provider_routes

    row = managed()
    for failed in [True, True, False, True]:
        adapter_overrides(
            **({"provider-check": {"exit_code": 7, "stderr": "same failure"}} if failed else {})
        )
        assert check_provider_routes(row, ledger)[0] == ("transient" if failed else "ok")
    assert len([e for e in ledger.list_events() if e.kind == "provider.check.transient"]) == 2
    assert len([e for e in ledger.list_events() if e.kind == "adapter.unknown"]) == 2


def test_hex_identity_cache_is_independent_of_build_comparability(
    config, app_repo, app_revision, adapter_overrides, monkeypatch
):
    from cobox.fixtures.identity import IdentityResolver
    from cobox.hangar.app.results import Identity, parse_result

    resolver = IdentityResolver(config.state_dir)
    answer = parse_result(
        Identity, dict(schema=1, identity="a" * 40, paths=[], migrations_tree="MISSING")
    )
    identity = Mock(return_value=answer)
    monkeypatch.setattr("cobox.hangar.app.Adapter.identity", identity)
    first = resolver.resolve(app_revision, app_repo)
    assert resolver.resolve(app_revision, app_repo) == first
    assert first.build_revision == app_revision
    identity.assert_called_once()


def test_api_collision_refusal_keeps_cli_exit_three(
    client, app_repo, app_revision, ledger, monkeypatch, capsys
):
    import httpx

    from cobox import cli

    monkeypatch.setattr(
        ledger, "reserve_provision_ports", Mock(side_effect=PortRefused("port occupied"))
    )

    def respond(request):
        response = client.post("/api/deployments", json=json.loads(request.content))
        return httpx.Response(response.status_code, json=response.json(), request=request)

    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(base_url="http://cobox.test", transport=httpx.MockTransport(respond)),
    )
    assert (
        cli.main(
            [
                "deploy",
                "--rev",
                app_revision,
                "--instance",
                "sample",
                "--fork",
                "--source",
                str(app_repo),
                "--json",
            ]
        )
        == 3
    )
    assert json.loads(capsys.readouterr().out)["blockers"][0]["code"] == "port_collision"


def test_prepared_fork_must_still_match_requested_revision(
    provisioner, ledger, app_repo, app_revision, monkeypatch
):
    # The provisioner fixture has committed secrets after app_revision.
    removed = []
    monkeypatch.setattr(provisioner, "_remove_fork", lambda *args: removed.append(args))
    with pytest.raises(ProvisionError, match="prepared checkout moved"):
        provisioner.deploy(
            revision=app_revision,
            instance="sample",
            owner="owner",
            ttl="1h",
            create_fork=True,
            source=app_repo,
            prepared_fork=str(app_repo),
        )
    assert removed == [("sample", "fakeapp")] and not ledger.list_deployments()


def test_generated_names_skip_existing_name_before_fork(
    client, ledger, managed, app_repo, app_revision, monkeypatch
):
    from types import SimpleNamespace

    managed(instance="fx-0000000000")
    monkeypatch.setattr(
        "cobox.hangar.provision.Provisioner.choose_deployment", lambda *a, **k: None
    )
    values = iter(["0000000000", "unitfirst", "1111111111", "unitnext"])
    monkeypatch.setattr(
        "cobox.api.uuid", SimpleNamespace(uuid4=lambda: SimpleNamespace(hex=next(values)))
    )
    fork = Mock(return_value=app_repo)
    monkeypatch.setattr("cobox.hangar.provision.Provisioner._fork_checkout", fork)
    # A distinct clone proves the new name owns its fork.
    target = app_repo.parent / "fork"
    shutil.copytree(app_repo, target)
    (target / ".git/cobox-owner.json").unlink(missing_ok=True)
    fork.return_value = target
    response = client.post(
        "/api/deployments",
        json=dict(rev=app_revision, source=str(app_repo), owner="owner", fork=True),
    )
    assert (
        response.status_code == 201 and response.json()["deployment"]["instance"] == "fx-1111111111"
    )
    fork.assert_called_once_with("fx-1111111111", "fakeapp")


def test_gone_recreation_cannot_inherit_terminal_build_claim(config, ledger, managed, tmp_path):
    row = managed()
    fixture = seed_fixture(config, ledger, row.revision)
    job = submit_running(ledger, config, job_class="ingest", owner="owner", argv=["prepare"])
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO fixture_build_deployment(deployment_instance,fixture_id,job_id) "
            "VALUES(?,?,?)",
            (row.instance, fixture.id, job.id),
        )
    ledger.finish_job(job.id, "failed", exit_code=137)
    ledger.set_deployment_state(row.instance, "gone")
    ledger.record_provision_checkout(
        row.instance,
        "new-worker",
        tmp_path,
        fork_created=True,
        owner="owner",
        revision="new",
        app="fakeapp",
        fork_tool="fork-tool",
    )
    assert ledger.build_deployment_job(row.instance) is None


@pytest.mark.parametrize("stale_ownership", [False, True])
def test_keep_data_then_api_redeploy_never_drops_kept_databases(
    client, provisioner, ledger, app_repo, monkeypatch, stale_ownership
):
    from cobox.hangar.deploy import run

    fixture = seed_fixture(provisioner.config, ledger, "historical-source", provenance="capture")
    databases = set()
    dropped = []

    def sql(statement, **kwargs):
        name = statement.split('"')[1]
        if statement.startswith("CREATE DATABASE"):
            assert name not in databases
            databases.add(name)
        elif statement.startswith("DROP DATABASE"):
            dropped.append(name)
            databases.discard(name)
        return ""

    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    monkeypatch.setattr(fixtures, "database_existence", lambda names, **kw: set(names) & databases)
    monkeypatch.setattr("cobox.core.units.stop", lambda *a, **_ownership: None)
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
    row = ledger.get_deployment("sample")
    kept = set(row.databases.values())
    assert databases == kept
    with ledger.database.transaction() as connection:
        assert (
            json.loads(
                connection.execute("SELECT provision_databases FROM deployment").fetchone()[0]
            )
            == []
        )
        if stale_ownership:
            connection.execute(
                "UPDATE deployment SET provision_databases=?", (json.dumps(list(kept)),)
            )
    provisioner.destroy("sample", keep_data=True)
    # The fake fork removal kept the tree; a real new fork has a fresh private git dir.
    (app_repo / ".git/cobox-owner.json").unlink()
    assert ledger.get_deployment("sample").state == "gone" and databases == kept
    payloads = []
    monkeypatch.setattr("cobox.api.launch", lambda config, payload, unit: payloads.append(payload))
    response = client.post(
        "/api/deployments",
        json={
            "instance": "sample",
            "rev": "HEAD",
            "source": str(app_repo),
            "fork": True,
            "fixture": fixture.id,
            "owner": "owner",
        },
    )
    assert response.status_code == 201, response.text
    with ledger.database.transaction() as connection:
        assert (
            json.loads(
                connection.execute("SELECT provision_databases FROM deployment").fetchone()[0]
            )
            == []
        )
    assert run(json.dumps(payloads[0]), provisioner, ledger) == 1
    assert databases == kept and dropped == []
    assert not ledger.list_deployments()


@pytest.mark.parametrize("stale", ["missing", "terminal", "claim-race"])
def test_capture_retries_stale_pending_claim(
    config, ledger, managed, app_repo, tmp_path, monkeypatch, stale
):
    row = managed()
    source = tmp_path / "source-state.json"
    source.write_text("{}")
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    first = manager.schedule_capture(
        instance=row.instance, recipe="corpus", state_file=source, owner="owner"
    )
    prior_id = first["fixture"]["id"]
    if stale == "terminal":
        ledger.finish_job(first["job"]["id"], "failed", exit_code=1)
    else:
        with ledger.database.transaction() as connection:
            connection.execute("DELETE FROM job WHERE id=?", (first["job"]["id"],))
            connection.execute("UPDATE fixture SET created_at='2000-01-01T00:00:00Z'")
    if stale == "claim-race":
        # Another caller's claim appears after the initial pending lookup.
        pending = manager.registry.pending
        calls = []

        def lookup(*args):
            calls.append(None)
            return None if len(calls) == 1 else pending(*args)

        monkeypatch.setattr(manager.registry, "pending", lookup)
    result = manager.schedule_capture(
        instance=row.instance, recipe="corpus", state_file=source, owner="owner"
    )
    assert result is not None and not result["reused"]
    assert result["fixture"]["id"] != prior_id and result["job"]["state"] == "running"
    assert manager.registry.get(prior_id).state == "failed"


@pytest.mark.parametrize(
    "frozen", [None, {}, {"timeouts": {"verify_s": None}}, {"timeouts": {"verify_s": 0}}]
)
def test_missing_frozen_timeout_uses_target_recipe(
    provisioner, ledger, attached, monkeypatch, frozen, app_repo
):
    fixture, row = attached
    path = Path(fixture.artifacts_dir) / "contract-recipe.json"
    if frozen is None:
        path.unlink()
    else:
        path.write_text(json.dumps(frozen))
    original = in_checkout(app_repo).__class__.fixture_verify
    verify = Mock(side_effect=lambda *a, **kw: original(in_checkout(app_repo), *a, **kw))
    monkeypatch.setattr("cobox.hangar.app.Adapter.fixture_verify", verify)
    result = provisioner.verify_fixture(row.instance)
    assert result["deployment"]["fixture_verification"] == "ok"
    assert verify.call_args.kwargs["timeout"] == 10


@pytest.mark.parametrize("move", [False, True])
def test_deploy_checkout_preserves_branch_or_checks_out_target(
    config, ledger, app_repo, app_revision, tmp_path, move
):
    import subprocess

    from app_support import git

    from cobox.hangar.provision import Provisioner

    checkout = tmp_path / "checkout"
    subprocess.run(["git", "clone", "-q", str(app_repo), str(checkout)], check=True)
    branch = git(checkout, "branch", "--show-current")
    if move:
        (app_repo / "input.txt").write_text("next revision")
        git(app_repo, "add", ".")
        git(app_repo, "commit", "-qm", "Next fixture target")
    revision = git(app_repo, "rev-parse", "HEAD")
    worker = Provisioner(config, ledger, Discovery(config))
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=False,
        owner="owner",
        revision=revision,
        app="fakeapp",
        fork_tool=None,
    )
    from cobox.core.ownership import write_fork

    write_fork(config, ledger.get_deployment("sample"))
    worker._prepare_checkout(checkout, revision, app_repo)
    assert git(checkout, "rev-parse", "HEAD") == revision
    assert git(checkout, "branch", "--show-current") == ("" if move else branch)
    assert ledger.get_deployment("sample").uid and not ledger.list_jobs()


def test_deploy_refuses_dirty_checkout(config, ledger, app_repo, app_revision):
    from app_support import git

    from cobox.hangar.provision import Provisioner

    (app_repo / "input.txt").write_text("local edits")
    worker = Provisioner(config, ledger, Discovery(config))
    with pytest.raises(ProvisionError, match="dirty"):
        worker._prepare_checkout(app_repo, app_revision, app_repo)
    assert git(app_repo, "rev-parse", "HEAD") == app_revision
    assert (app_repo / "input.txt").read_text() == "local edits"


@pytest.mark.parametrize("printed", ["", "relative", "/missing-cobox-test-checkout"])
def test_deploy_fork_rejects_unusable_printed_path_without_removing_unknown_fork(
    config, ledger, app_repo, monkeypatch, printed
):
    from dataclasses import replace

    from cobox.hangar.provision import Provisioner

    config = replace(config, fork_tool="generic-forks")
    worker = Provisioner(config, ledger, Discovery(config))
    calls = []
    monkeypatch.setattr(worker, "_checked", lambda argv, **kwargs: calls.append(argv) or printed)
    with pytest.raises(ProvisionError, match="not an existing checkout path"):
        worker._fork_checkout("sample", "fakeapp")
    assert calls == [["generic-forks", "fork", "fakeapp", "sample"]]
    assert not ledger.list_jobs() and not ledger.list_deployments()


def test_provisioner_reads_secrets_from_configured_source(config, ledger, app_repo, tmp_path):
    from dataclasses import replace

    from cobox.hangar.provision import Provisioner

    configured = replace(config, secrets_source=tmp_path / "configured.env")
    worker = Provisioner(configured, ledger, Discovery(configured))
    assert worker.secrets_source == configured.secrets_source
    override = tmp_path / "override.env"
    assert (
        Provisioner(
            configured, ledger, Discovery(configured), secrets_source=override
        ).secrets_source
        == override
    )


@pytest.mark.parametrize("failure", [OSError("missing git"), subprocess.TimeoutExpired("git", 30)])
def test_missing_metadata_tools_leave_unknown_fields(monkeypatch, tmp_path, failure):
    from cobox.hangar.provision import Provisioner

    monkeypatch.setattr("cobox.hangar.provision.shell.run", Mock(side_effect=failure))
    assert Provisioner._deploy_metadata(tmp_path, "revision", "revision", None) == (
        None,
        None,
        None,
    )


def test_git_metadata_failure_preserves_branch_and_pr(monkeypatch, tmp_path):
    from subprocess import CompletedProcess

    from cobox.hangar.provision import Provisioner

    def run(argv, **kwargs):
        if argv == ["git", "branch", "--show-current"]:
            return CompletedProcess(argv, 0, "topic", "")
        if argv[:2] == ["git", "branch"]:
            return CompletedProcess(argv, 1, "", "git failed")
        assert argv[:3] == ["gh", "pr", "list"]
        return CompletedProcess(argv, 0, '[{"number":17}]', "")

    monkeypatch.setattr("cobox.hangar.provision.shell.run", run)
    assert Provisioner._deploy_metadata(tmp_path, "revision", "revision", None) == (
        "topic",
        None,
        17,
    )


@pytest.mark.parametrize("pushed", [False, True])
@pytest.mark.parametrize(
    "pulls,exit_code,number",
    [
        ("[]", 0, None),
        ('[{"number":17}]', 0, 17),
        ("invalid", 0, None),
        ('[{"number":"wrong"}]', 0, None),
        ("unavailable", 1, None),
    ],
)
def test_deploy_records_metadata_with_best_effort_pr_lookup(
    monkeypatch, tmp_path, pushed, pulls, exit_code, number
):
    from subprocess import CompletedProcess

    from cobox.hangar.provision import Provisioner

    def run(argv, **kwargs):
        if argv == ["git", "branch", "--show-current"]:
            return CompletedProcess(argv, 0, "topic", "")
        if argv[:2] == ["git", "branch"]:
            return CompletedProcess(argv, 0, "origin/topic" if pushed else "", "")
        assert argv[:3] == ["gh", "pr", "list"]
        return CompletedProcess(argv, exit_code, pulls, "")

    monkeypatch.setattr("cobox.hangar.provision.shell.run", run)
    assert Provisioner._deploy_metadata(tmp_path, "revision", "revision", None) == (
        "topic",
        pushed,
        number,
    )
