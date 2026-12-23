"""One daemon serves several apps, each bound to named stores in the box config (ADR 0023)."""

from __future__ import annotations

import json
import shutil
import sqlite3
from dataclasses import replace
from pathlib import Path

import pytest
from app_support import create_managed_deployment, git

from cobox.core import infra, ownership
from cobox.core.config import DEFAULT_STORE, load_config
from cobox.core.install import (
    missing_tools as MISSING_TOOLS,
)
from cobox.core.install import (
    preflight_fork_tool as PREFLIGHT_FORK_TOOL,
)
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.tower.decisions import (
    MachineSnapshot,
    StoreReading,
    applies,
    ceiling_holds,
    decide,
)

APPS = """
kubernetes = true

[stores.pg-a]
kind = "postgres"
container = "pg-a-1"
user = "a"

[stores.pg-b]
kind = "postgres"
namespace = "infra-b"
target = "deployment/postgres"
user = "b"

[stores.qd-a]
kind = "qdrant"
url = "http://qdrant-a:6333"
http_url = "http://127.0.0.1:6333"

[apps.fakeapp]
repository = "{repository}"
secrets_source = "/abs/fakeapp.env"
postgres = "pg-a"
qdrant = "qd-a"

[apps.otherapp]
repository = "/abs/otherapp"
postgres = "pg-b"

[apps.otherapp.fixture_sources.manual]
capture_instance = "corpus-source"
state_file = "/abs/state.json"
"""


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "apps.toml"
    path.write_text(text)
    return path


def apps_config(config, tmp_path, repository="/abs/fakeapp", text=APPS):
    """The test config with the app entries and stores of a loaded `[apps]` config."""
    loaded = load_config(write(tmp_path, text.format(repository=repository)), create=False)
    return replace(
        config,
        apps=loaded.apps,
        stores=loaded.stores,
        infra=loaded.infra,
        repository=None,
        secrets_source=None,
        fixture_sources={},
    )


# Config


def test_apps_form_parses_entries_and_named_stores(tmp_path):
    config = load_config(write(tmp_path, APPS.format(repository="/abs/fakeapp")), create=False)
    assert set(config.apps) == {"fakeapp", "otherapp"}
    fakeapp = config.apps["fakeapp"]
    assert fakeapp.repository == Path("/abs/fakeapp")
    assert fakeapp.secrets_source == Path("/abs/fakeapp.env")
    assert (fakeapp.postgres, fakeapp.qdrant) == ("pg-a", "qd-a")
    other = config.apps["otherapp"]
    assert other.qdrant is None
    assert other.fixture_sources["manual"].state_file == Path("/abs/state.json")
    assert set(config.stores_of("postgres")) == {"pg-a", "pg-b"}
    assert set(config.stores_of("qdrant")) == {"qd-a"}
    assert config.stores["pg-a"].settings.postgres_container == "pg-a-1"
    assert config.stores["qd-a"].settings.qdrant_http_url == "http://127.0.0.1:6333"
    # The config itself binds no store: every operation binds the stores of its row or app.
    with pytest.raises(ValueError, match="no PostgreSQL store is bound"):
        config.infra.require("postgres_user")


def test_single_app_form_is_one_implicit_app_with_default_stores(tmp_path):
    path = write(
        tmp_path,
        'repository = "/abs/app"\nsecrets_source = "/abs/s.env"\n'
        '[infra]\npostgres_container = "pg"\npostgres_user = "u"\nqdrant_url = "http://q"\n',
    )
    config = load_config(path, create=False)
    assert config.apps == {}
    (app,) = config.app_entries
    assert app.name is None
    assert (app.repository, app.secrets_source) == (Path("/abs/app"), Path("/abs/s.env"))
    assert (app.postgres, app.qdrant) == (DEFAULT_STORE, DEFAULT_STORE)
    assert set(config.stores_of("postgres")) == {DEFAULT_STORE}
    assert config.stores_of("postgres")[DEFAULT_STORE].settings.postgres_container == "pg"
    # Binding the default stores is the config itself, so every existing path is unchanged.
    assert infra.for_row(config, {"instance": "x"}) is config
    assert infra.app_entry(config, "anything") is not None
    assert infra.default_app(config).repository == Path("/abs/app")


@pytest.mark.parametrize(
    ("text", "message"),
    [
        (
            '[stores.x]\nkind = "redis"\n[apps.a]\nrepository = "/r"\n',
            "stores.x.kind must be one of postgres, qdrant",
        ),
        (
            '[apps.a]\nrepository = "/r"\npostgres = "missing"\n',
            r"apps.a.postgres names store 'missing'.*add \[stores.missing\]",
        ),
        (
            '[stores.q]\nkind = "qdrant"\n[apps.a]\nrepository = "/r"\npostgres = "q"\n',
            "which is a qdrant store; bind a postgres store",
        ),
        (
            'repository = "/r"\n[apps.a]\nrepository = "/r"\n',
            r"repository belongs to the single-app form.*\[apps.<name>\]",
        ),
        (
            '[infra]\npostgres_user = "u"\n[apps.a]\nrepository = "/r"\n',
            r"infra belongs to the single-app form.*\[stores.<name>\]",
        ),
        (
            'repository = "/r"\n[stores.p]\nkind = "postgres"\n',
            r"stores.p is bound by no app; add an \[apps.<name>\] entry",
        ),
        (
            '[stores.p]\nkind = "postgres"\npod_label = "app=x"\n[apps.a]\nrepository = "/r"\n',
            "stores.p.pod_label is not a postgres store setting",
        ),
        (
            '[stores.p]\nkind = "postgres"\ncontainer = "c"\ntarget = "t"\n'
            '[apps.a]\nrepository = "/r"\n',
            "stores.p.container replaces namespace and target",
        ),
        ("[apps.a]\n", r"apps.a.repository is required"),
        (
            '[stores.p]\nkind = "postgres"\ndefault = true\n[stores.default]\nkind = "postgres"\n'
            '[apps.a]\nrepository = "/r"\n',
            "both the default postgres store",
        ),
    ],
)
def test_config_errors_name_the_key_and_the_fix(tmp_path, text, message):
    with pytest.raises(ValueError, match=message):
        load_config(write(tmp_path, text), create=False)


def test_default_flag_names_the_store_unrecorded_rows_used(tmp_path):
    text = APPS.replace('user = "a"\n', 'user = "a"\ndefault = true\n')
    config = load_config(write(tmp_path, text.format(repository="/r")), create=False)
    # New rows record the store's own name; only NULL columns use the flag.
    assert config.apps["fakeapp"].postgres == "pg-a"
    assert infra.store_names(config.apps["fakeapp"])["postgres_store"] == "pg-a"
    legacy_row = {"instance": "old", "postgres_store": None, "qdrant_store": None}
    assert infra.store_for(config, legacy_row, "postgres").name == "pg-a"
    assert infra.canonical_store(config, legacy_row, "postgres") == "pg-a"
    assert infra.same_stores(
        config, legacy_row | {"qdrant_store": ""}, {"postgres_store": "pg-a", "qdrant_store": ""}
    )
    # Each store is visited once, under its own name.
    assert set(config.stores_of("postgres")) == {"pg-a", "pg-b"}
    with pytest.raises(infra.MissingStore, match="set default = true on the qdrant store"):
        infra.require_stores(config, legacy_row)


def test_moving_the_default_flag_never_repoints_recorded_rows(tmp_path):
    flag_a = APPS.replace('user = "a"\n', 'user = "a"\ndefault = true\n')
    flag_b = APPS.replace('user = "b"\n', 'user = "b"\ndefault = true\n')
    on_a = {"instance": "a", "postgres_store": "pg-a", "qdrant_store": ""}
    on_b = {"instance": "b", "postgres_store": "pg-b", "qdrant_store": ""}
    unrecorded = {"instance": "old", "postgres_store": None, "qdrant_store": ""}
    seen = {}
    for label, text in (("none", APPS), ("a", flag_a), ("b", flag_b)):
        path = tmp_path / label
        path.mkdir()
        config = load_config(write(path, text.format(repository="/r")), create=False)
        seen[label] = config
        # A row recorded under a real name stays on that store, flagged or not.
        assert infra.store_for(config, on_a, "postgres").name == "pg-a"
        assert infra.store_for(config, on_b, "postgres").name == "pg-b"
        assert infra.for_row(config, on_a).infra.postgres_container == "pg-a-1"
    # Only the unrecorded row follows the flag.
    assert infra.missing_stores(seen["none"], unrecorded) == [("postgres", "default")]
    assert infra.store_for(seen["a"], unrecorded, "postgres").name == "pg-a"
    assert infra.store_for(seen["b"], unrecorded, "postgres").name == "pg-b"


# Resolution


def test_rows_bind_their_recorded_stores_and_refuse_missing_ones(config, tmp_path):
    config = apps_config(config, tmp_path)
    row = {"instance": "x", "postgres_store": "pg-b", "qdrant_store": ""}
    bound = infra.for_row(config, row)
    assert infra.postgres_exec(bound) == [
        "kubectl",
        "-n",
        "infra-b",
        "exec",
        "deployment/postgres",
        "--",
    ]
    assert bound.infra.require("postgres_user") == "b"
    # An app that bound no Qdrant records an empty name: any Qdrant effect refuses.
    with pytest.raises(ValueError, match="no Qdrant store is bound"):
        bound.infra.require("qdrant_http_url")
    assert infra.postgres_exec(infra.for_store(config, "postgres", "pg-a"), interactive=True) == [
        "docker",
        "exec",
        "-i",
        "pg-a-1",
    ]
    gone = {"instance": "y", "postgres_store": "pg-gone", "qdrant_store": ""}
    assert infra.missing_stores(config, gone) == [("postgres", "pg-gone")]
    with pytest.raises(infra.MissingStore, match=r"restore \[stores.pg-gone\]") as refused:
        infra.for_row(config, gone)
    assert isinstance(refused.value, ownership.NotOwned)


def test_unbound_app_is_refused_naming_its_entry(config, ledger, tmp_path):
    from types import SimpleNamespace

    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner, ProvisionError

    config = apps_config(config, tmp_path)
    with pytest.raises(infra.UnboundApp, match=r"add \[apps.appb\].*fakeapp, otherapp"):
        infra.app_entry(config, "appb")
    # Deploys check the source's cobox.yaml app where they check its runtime, before effects.
    provisioner = Provisioner(config, ledger, Discovery(config))
    with pytest.raises(ProvisionError, match=r"add \[apps.appb\]"):
        provisioner.app_for(SimpleNamespace(app="appb"))
    assert provisioner.app_for(SimpleNamespace(app="fakeapp")).postgres == "pg-a"
    assert infra.store_names(infra.app_entry(config, "otherapp")) == {
        "postgres_store": "pg-b",
        "qdrant_store": "",
    }


def test_several_apps_need_a_source_and_one_app_is_the_default(config, tmp_path):
    from cobox.fixtures.manager import FixtureError, default_repository

    config = apps_config(config, tmp_path)
    with pytest.raises(FixtureError, match="several apps are configured.*pass --source"):
        default_repository(config)
    single = replace(config, apps={"fakeapp": config.apps["fakeapp"]})
    assert default_repository(single) == Path("/abs/fakeapp")


# Ledger


def test_migration_records_stores_and_fixture_app(ledger):
    with sqlite3.connect(ledger.database.path) as connection:
        deployment = {row[1] for row in connection.execute("PRAGMA table_info(deployment)")}
        fixture = {row[1] for row in connection.execute("PRAGMA table_info(fixture)")}
    assert {"postgres_store", "qdrant_store"} <= deployment
    assert {"app", "postgres_store", "qdrant_store"} <= fixture


def test_deployment_rows_record_their_stores(config, ledger, tmp_path):
    create_managed_deployment(
        ledger,
        "stored",
        str(tmp_path / "stored"),
        "casey",
        revision="rev",
        unit_name="cobox-tilt-stored",
        stores={"postgres_store": "pg-b", "qdrant_store": ""},
    )
    deployment = ledger.get_deployment("stored")
    assert (deployment.postgres_store, deployment.qdrant_store) == ("pg-b", "")
    assert deployment.as_dict()["postgres_store"] == "pg-b"
    create_managed_deployment(
        ledger, "legacy", str(tmp_path / "legacy"), "casey", revision="rev", unit_name="u2"
    )
    # Callers that pass no stores leave NULL, which reads as `default`.
    assert infra.recorded_store(ledger.get_deployment("legacy"), "postgres") == DEFAULT_STORE


def test_fixture_selection_matches_app_and_stores(config, ledger):
    from cobox.fixtures.identity import IngestionIdentity
    from cobox.fixtures.manager import FixtureRegistry

    registry = FixtureRegistry(ledger.database, config=config)
    identity = IngestionIdentity("rev", "fake:abc", "MISSING", ("input.txt",))

    def ready(fixture_id, binding):
        artifacts = config.state_dir / "fixtures" / fixture_id
        registry.claim("corpus", identity, artifacts, "build", "build", fixture_id, binding=binding)
        registry.set_templates(fixture_id, {"product": f"{fixture_id}_product"})
        return registry.ready(fixture_id, size_bytes=1)

    a = {"app": "fakeapp", "postgres_store": "pg-a", "qdrant_store": "qd-a"}
    b = {"app": "fakeapp", "postgres_store": "pg-b", "qdrant_store": ""}
    ready("on-a", a)
    ready("on-b", b)
    ready("other-app", {**a, "app": "otherapp"})
    ready("single-app", None)
    assert registry.get("on-a").postgres_store == "pg-a"
    assert {f.id for f in registry.ready_for_recipe("corpus", binding=a)} == {"on-a"}
    assert {f.id for f in registry.ready_for_recipe("corpus", binding=b)} == {"on-b"}
    # NULL stores are `default`; a NULL app matches any app on those stores.
    default = {"app": "fakeapp", "postgres_store": None, "qdrant_store": None}
    assert {f.id for f in registry.ready_for_recipe("corpus", binding=default)} == {"single-app"}
    assert registry.newest_ready("corpus", "build", binding=b).id == "on-b"
    assert len(registry.ready_for_recipe("corpus")) == 4


def test_fixtures_attach_only_on_their_stores(config, ledger, tmp_path):
    from cobox.fixtures.manager import FixtureError, require_same_stores
    from cobox.hangar.reuse import fixture_blockers

    create_managed_deployment(
        ledger,
        "target",
        str(tmp_path / "target"),
        "casey",
        revision="rev",
        unit_name="u",
        stores={"postgres_store": "pg-b", "qdrant_store": ""},
    )
    fixture = type("F", (), dict(id="fx", postgres_store="pg-a", qdrant_store="", state="ready"))()
    with pytest.raises(FixtureError, match="on postgres store 'pg-a' but deployment target"):
        require_same_stores(config, fixture, ledger.get_deployment("target"))
    blocker = fixture_blockers(
        replace_fixture(fixture), binding={"postgres_store": "pg-b", "qdrant_store": ""}
    )[0]
    assert blocker["code"] == "store_mismatch"


def replace_fixture(fixture):
    from cobox.fixtures.manager import Fixture

    return Fixture(
        id=fixture.id,
        corpus="corpus",
        identity="i",
        source_rev=None,
        migrations_tree=None,
        state="ready",
        product_template_db=None,
        lash_template_db=None,
        artifacts_dir=None,
        built_from_instance=None,
        created_at="2026-01-01T00:00:00Z",
        ready_at=None,
        size_bytes=None,
        notes=None,
        postgres_store=fixture.postgres_store,
        qdrant_store=fixture.qdrant_store,
    )


# Effects


def test_database_effects_go_to_the_rows_recorded_store(config, ledger, tmp_path, monkeypatch):
    from cobox.fixtures import manager as fixtures

    config = apps_config(config, tmp_path)
    ledger.config = config
    create_managed_deployment(
        ledger,
        "on-b",
        str(tmp_path / "on-b"),
        "casey",
        revision="rev",
        unit_name="u",
        stores={"postgres_store": "pg-b", "qdrant_store": ""},
    )
    deployment = ledger.get_deployment("on-b")
    calls = []

    stamp = json.dumps(
        {"cobox": ownership.deployment_stamp(config.require_daemon_id(), deployment)}
    )

    def postgres_sql(sql, *, config=None, **_):
        calls.append((config.infra.postgres_store, infra.postgres_exec(config)[:3], sql))
        if "shobj_description" in sql:
            return stamp
        return "db_b" if "SELECT datname" in sql else ""

    monkeypatch.setattr(fixtures, "postgres_sql", postgres_sql)
    # The caller passes the unbound daemon config; the effect binds the row's store.
    fixtures.drop_clone_databases(["db_b"], config=config, deployment=deployment, ledger=ledger)
    assert calls and {store for store, _, _ in calls} == {"pg-b"}
    assert {tuple(argv) for _, argv, _ in calls} == {("kubectl", "-n", "infra-b")}
    assert any("DROP DATABASE" in sql for _, _, sql in calls)


def test_template_effects_go_to_the_fixtures_recorded_store(config, ledger, tmp_path, monkeypatch):
    from cobox.fixtures import manager as fixtures
    from cobox.fixtures.identity import IngestionIdentity

    config = apps_config(config, tmp_path)
    ledger.config = config
    registry = fixtures.FixtureRegistry(ledger.database, config=config)
    identity = IngestionIdentity("rev", "fake:abc", "MISSING", ("input.txt",))
    binding = {"app": "otherapp", "postgres_store": "pg-b", "qdrant_store": ""}
    registry.claim("corpus", identity, tmp_path / "fx", "build", "build", "fx-b", binding=binding)
    registry.set_templates("fx-b", {"product": "fx_b_product"})
    registry.ready("fx-b", size_bytes=1)
    # The ledger row itself, as effects read it, binds the fixture's store.
    assert fixtures.bound(config, fixture_id="fx-b").infra.postgres_store == "pg-b"
    stamp = json.dumps({"cobox": {"daemon": config.require_daemon_id(), "fixture": "fx-b"}})
    calls = []

    def postgres_sql(sql, *, config=None, **_):
        calls.append(config.infra.postgres_store)
        if "shobj_description" in sql:
            return stamp
        return "fx_b_product" if "SELECT datname" in sql else ""

    monkeypatch.setattr(fixtures, "postgres_sql", postgres_sql)
    fixtures.drop_template_databases(["fx_b_product"], config=config, fixture_id="fx-b")
    assert calls and set(calls) == {"pg-b"}


def test_a_fixture_job_is_bound_to_its_fixtures_stores(admission, ledger, tmp_path):
    from cobox.fixtures.identity import IngestionIdentity
    from cobox.fixtures.manager import FixtureRegistry

    manager, _, _ = admission
    job = manager.submit_job(job_class="other", owner="casey", argv=["true"])
    registry = FixtureRegistry(ledger.database, config=manager.config)
    identity = IngestionIdentity("rev", "fake:abc", "MISSING", ("input.txt",))
    registry.claim(
        "corpus",
        identity,
        tmp_path / "fx",
        "build",
        "build",
        "fx-job",
        job.id,
        binding={"app": "otherapp", "postgres_store": "pg-b", "qdrant_store": ""},
    )
    assert manager._stores_by_job([job]) == {job.id: {"postgres": "pg-b", "qdrant": None}}
    manager.tick()
    assert ledger.get_job(job.id).state == "running"


def test_a_row_on_a_missing_store_refuses_every_effect(config, ledger, tmp_path):
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner, ProvisionError

    config = apps_config(config, tmp_path)
    ledger.config = config
    create_managed_deployment(
        ledger,
        "orphan",
        str(tmp_path / "orphan"),
        "casey",
        revision="rev",
        unit_name="u",
        stores={"postgres_store": "pg-retired", "qdrant_store": ""},
    )
    deployment = ledger.get_deployment("orphan")
    with pytest.raises(infra.MissingStore, match=r"restore \[stores.pg-retired\]"):
        ownership.check_anchor(config, deployment, "pause", ledger=ledger)
    provisioner = Provisioner(config, ledger, Discovery(config))
    with pytest.raises(ProvisionError, match="'pg-retired' is not in the config"):
        provisioner.destroy("orphan")
    assert ledger.get_deployment("orphan").state == deployment.state


def test_listing_shows_the_missing_store_and_next_command(
    config, ledger, tmp_path, monkeypatch, capsys
):
    from fastapi.testclient import TestClient

    from cobox.cli import _print_deployments
    from cobox.daemon import create_app
    from cobox.fixtures.manager import FixtureManager
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.hangar.provision import Provisioner
    from cobox.tower.jobs import JobManager

    config = apps_config(config, tmp_path)
    ledger.config = config
    monkeypatch.setattr("cobox.fixtures.manager.backfill_box_stamps", lambda *_args: None)
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda *args: False)
    create_managed_deployment(
        ledger,
        "orphan",
        str(tmp_path / "orphan"),
        "casey",
        revision="rev",
        unit_name="u",
        stores={"postgres_store": "pg-retired", "qdrant_store": ""},
    )
    jobs = JobManager(
        ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: store_snapshot()
    )
    app = create_app(
        config,
        ledger,
        Discovery(config),
        jobs,
        Provisioner(config, ledger, Discovery(config)),
        FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()),
        start_reconciler=False,
    )
    with TestClient(app) as client:
        (item,) = client.get("/api/deployments").json()
        shown = client.get("/api/deployments/orphan").json()
    assert item["missing_stores"][0]["store"] == "pg-retired"
    assert "restore [stores.pg-retired]" in shown["missing_stores"][0]["reason"]
    assert shown["postgres_store"] == "pg-retired"
    _print_deployments([shown])
    assert "restore [stores.pg-retired]" in capsys.readouterr().out


# Ready store check


def test_ready_fails_when_the_app_uses_another_postgres_server(
    config, ledger, tmp_path, monkeypatch
):
    from cobox.fixtures import manager as fixtures
    from cobox.hangar import readiness
    from cobox.hangar.app.results import Ready as ReadyAnswer
    from cobox.hangar.app.results import parse_result

    config = apps_config(config, tmp_path)
    create_managed_deployment(
        ledger,
        "checked",
        str(tmp_path / "checked"),
        "casey",
        revision="rev",
        unit_name="u",
        stores={"postgres_store": "pg-a", "qdrant_store": ""},
    )
    deployment = ledger.get_deployment("checked")
    seen = []

    def postgres_sql(sql, *, config=None, **_):
        seen.append(config.infra.postgres_store)
        return "7310000000000000001\n"

    monkeypatch.setattr(fixtures, "postgres_sql", postgres_sql)
    answer = parse_result(
        ReadyAnswer, {"state": "ready", "postgres_system_identifier": "7310000000000000002"}
    )
    mismatch, unread = readiness.store_check(config, deployment, answer)
    assert unread is None
    assert "7310000000000000002" in mismatch and "7310000000000000001" in mismatch
    assert "bound store pg-a" in mismatch
    assert seen == ["pg-a"]
    matching = replace(answer, postgres_system_identifier="7310000000000000001")
    assert readiness.store_check(config, deployment, matching) == (None, None)
    unchecked = replace(answer, postgres_system_identifier=None)
    assert readiness.store_check(config, deployment, unchecked) == (None, None)

    def unavailable(*_a, **_k):
        raise fixtures.FixtureError("connection refused")

    monkeypatch.setattr(fixtures, "postgres_sql", unavailable)
    mismatch, unread = readiness.store_check(config, deployment, answer)
    assert mismatch is None and "connection refused" in unread


def test_ready_answer_types_the_store_identifier():
    from cobox.hangar.app.results import Ready, parse_result

    with pytest.raises(ValueError, match="postgres_system_identifier must be str"):
        parse_result(Ready, {"state": "ready", "postgres_system_identifier": 7})
    with pytest.raises(ValueError, match="must not be empty"):
        parse_result(Ready, {"state": "ready", "postgres_system_identifier": " "})


# Admission


def store_snapshot(**readings):
    return MachineSnapshot(
        load1=1,
        cores=8,
        mem_available_bytes=64 * 1024**3,
        pg_client_backends=None,
        pg_max_connections=None,
        stores=tuple(readings.values()),
    )


def test_store_ceilings_hold_only_jobs_bound_to_that_store(config):
    snapshot = store_snapshot(
        a=StoreReading("pg-a", "postgres", "t", pg_client_backends=90, pg_max_connections=100),
        b=StoreReading("pg-b", "postgres", "t", pg_client_backends=1, pg_max_connections=100),
        q=StoreReading(
            "qd-a",
            "qdrant",
            "t",
            qdrant_resident_bytes=900,
            qdrant_memory_limit_bytes=1000,
        ),
    )
    holds = ceiling_holds(snapshot, config.ceilings)
    assert {(hold["ceiling"], hold["store"]) for hold in holds} == {
        ("pg_backends_max_fraction", "pg-a"),
        ("qdrant_memory_max_fraction", "qd-a"),
    }
    assert all(
        hold["message"].startswith(("Postgres store pg-a", "Qdrant store qd-a")) for hold in holds
    )
    on_a = {"postgres": "pg-a", "qdrant": "qd-a"}
    on_b = {"postgres": "pg-b", "qdrant": None}
    assert all(applies(hold, on_a) for hold in holds)
    assert not any(applies(hold, on_b) for hold in holds)
    # A job without an app checks every store.
    assert all(applies(hold, None) for hold in holds)
    unavailable = store_snapshot(b=StoreReading("pg-b", "postgres", "t"))
    (hold,) = ceiling_holds(unavailable, config.ceilings)
    assert hold["store"] == "pg-b" and "unavailable" in hold["message"]


def test_status_shows_each_stores_readings(capsys):
    from cobox.cli import _print_status

    snapshot = store_snapshot(
        a=StoreReading("pg-a", "postgres", "t", pg_client_backends=9, pg_max_connections=100),
        q=StoreReading("qd-a", "qdrant", "t", qdrant_resident_bytes=2 * 1024**3),
    )
    _print_status(
        snapshot.as_dict()
        | dict(ceilings={"load1_max": 72}, slots={}, jobs_slot_holding={}, jobs_serving={})
    )
    output = capsys.readouterr().out
    assert "Postgres pg-a: 9 / 100 backends" in output
    assert "Qdrant qd-a: 2.0 GiB / unknown" in output
    assert "Postgres backends" not in output


def test_decisions_recorded_before_named_stores_still_replay(config):
    single = MachineSnapshot(
        load1=1,
        cores=8,
        mem_available_bytes=64 * 1024**3,
        pg_client_backends=90,
        pg_max_connections=100,
    )
    recorded = single.as_dict()
    # Single-store inputs keep the recorded shape: no `stores` key at all.
    assert "stores" not in recorded
    inputs = dict(
        kind="ceiling",
        clock="t",
        revision="r",
        config_version="c",
        readings={},
        queued=[],
        slots={},
        ceilings=config.ceilings.as_dict(),
        snapshot=recorded,
    )
    (hold,) = decide("ceiling", json.loads(json.dumps(inputs)))
    assert hold["ceiling"] == "pg_backends_max_fraction" and "store" not in hold
    stored = store_snapshot(
        a=StoreReading("pg-a", "postgres", "t", pg_client_backends=90, pg_max_connections=100)
    )
    inputs["snapshot"] = stored.as_dict()
    (hold,) = decide("ceiling", json.loads(json.dumps(inputs)))
    assert hold["store"] == "pg-a"


def test_replay_counts_a_store_hold_against_its_bound_jobs_only():
    from cobox.tower.replay import affected

    row = dict(
        kind="ceiling",
        inputs=dict(
            queued=[
                dict(id="a", stores={"postgres": "pg-a", "qdrant": None}),
                dict(id="b", stores={"postgres": "pg-b", "qdrant": None}),
                dict(id="any"),
            ]
        ),
    )
    hold = dict(ceiling="pg_backends_max_fraction", store="pg-a", message="m")
    assert [job["id"] for job in affected(row, [hold])] == ["a", "any"]
    legacy = dict(ceiling="pg_backends_max_fraction", message="m")
    assert [job["id"] for job in affected(row, [legacy])] == ["a", "b", "any"]


@pytest.fixture
def admission(config, ledger, tmp_path, monkeypatch):
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.tower.jobs import JobManager

    config = apps_config(config, tmp_path)
    ledger.config = config
    readings = {"pg-a": 90, "pg-b": 1}

    def snapshot():
        return store_snapshot(
            **{
                name: StoreReading(
                    name,
                    "postgres",
                    "2099-01-01T00:00:00Z",
                    pg_client_backends=value,
                    pg_max_connections=100,
                )
                for name, value in readings.items()
            }
        )

    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=snapshot,
        config_provider=lambda: config,
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)

    def launch(job):
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)
    relieved = []
    monkeypatch.setattr(
        manager.hooks,
        "reclaim",
        lambda config, action, instance, **_: relieved.append((action, instance)) or True,
    )
    # The idle deployment on the other store is the oldest, so only the store filter skips it.
    for name, store in (
        ("idle-b", "pg-b"),
        ("idle-a", "pg-a"),
        ("dep-a", "pg-a"),
        ("dep-b", "pg-b"),
    ):
        create_managed_deployment(
            ledger,
            name,
            str(tmp_path / name),
            "casey",
            revision="rev",
            unit_name=f"cobox-tilt-{name}",
            stores={"postgres_store": store, "qdrant_store": ""},
        )
        with ledger.database.transaction() as connection:
            at = "2000-01-01T00:00:00Z" if name == "idle-b" else "2001-01-01T00:00:00Z"
            connection.execute(
                "UPDATE deployment SET created_at=?, ready_at=?, last_used_at=?, state='ready' "
                "WHERE instance=?",
                (at, at, at, name),
            )
    return manager, readings, relieved


def test_a_loaded_store_holds_only_its_apps_work(admission, ledger):
    manager, readings, relieved = admission
    on_a = manager.submit_job(
        job_class="other", owner="casey", argv=["true"], deployment_instance="dep-a"
    )
    on_b = manager.submit_job(
        job_class="other", owner="casey", argv=["true"], deployment_instance="dep-b"
    )
    no_app = manager.submit_job(job_class="other", owner="casey", argv=["true"])
    manager.tick()
    assert ledger.get_job(on_b.id).state == "running"
    held = ledger.get_job(on_a.id)
    assert held.state == "queued" and "Postgres store pg-a" in held.held_reason
    assert ledger.get_job(no_app.id).state == "queued"
    # Relief for pg-a's ceiling picks only deployments recorded on pg-a.
    assert relieved == [("pause", "idle-a")]
    readings["pg-a"] = 1
    manager.tick()
    assert ledger.get_job(on_a.id).state == "running"


# Discovery


def test_one_apps_unknown_discovery_leaves_other_apps_known(config, ledger, tmp_path):
    from cobox.hangar.app import AppContractError
    from cobox.hangar.discovery import Discovery

    config = apps_config(config, tmp_path)
    discovery = Discovery(config)
    asked = []

    def discover(app=None):
        asked.append(app.name)
        if app.name == "otherapp":
            raise AppContractError("otherapp discover failed")
        return [dict(instance="live", checkout="/x", pid=10)]

    discovery.discover_deployments = discover
    stacks, unknown = discovery.discover_apps(ledger)
    assert sorted(asked) == ["fakeapp", "otherapp"]
    assert [stack["instance"] for stack in stacks] == ["live"]
    assert unknown == {"otherapp"}
    assert discovery.discovery_known({"app": "fakeapp"}, unknown)
    assert not discovery.discovery_known({"app": "otherapp"}, unknown)
    # A row whose app has no entry has no discovery to answer for it.
    assert not discovery.discovery_known({"app": "appb"}, unknown)
    events = [e for e in ledger.list_events() if e.kind == "discovery.unknown"]
    assert [e.subject for e in events] == ["apps.otherapp"]


def test_discovery_runs_each_apps_adapter_in_its_repository(config, ledger, tmp_path, app_repo):
    from cobox.hangar.discovery import Discovery

    other = tmp_path / "other"
    shutil.copytree(app_repo, other)
    (other / "cobox.yaml").write_text(
        (other / "cobox.yaml").read_text().replace("app: fakeapp", "app: otherapp")
    )
    git(other, "commit", "-qam", "Other app")
    # Discovery reads each repository at its fetched origin/main.
    git(other, "update-ref", "refs/remotes/origin/main", "HEAD")
    text = APPS.replace('repository = "/abs/otherapp"', f'repository = "{other}"')
    config = apps_config(config, tmp_path, repository=str(app_repo), text=text)
    discovery = Discovery(config)
    for app in config.apps.values():
        assert discovery.discover_deployments(app) == []


# Install and PR state


def test_install_passes_each_app_repository_to_fork_tool_preflight(config, tmp_path, monkeypatch):
    import subprocess

    from cobox.core import install

    config = apps_config(config, tmp_path)
    monkeypatch.setattr(install.shutil, "which", lambda name, path=None: f"/bin/{name}")
    assert MISSING_TOOLS("/bin", config) == []
    assert PREFLIGHT_FORK_TOOL("/bin", config) is None

    seen = []

    def fake_run(argv, **kwargs):
        seen.append(argv)
        if argv[1:] == ["help"]:
            return subprocess.CompletedProcess(argv, 0, "fork --stamp TEXT; preflight\n", "")
        return subprocess.CompletedProcess(argv, 1, "", "missing dependency for app fakeapp")

    monkeypatch.setattr(install.subprocess, "run", fake_run)
    failure = PREFLIGHT_FORK_TOOL("/bin", replace(config, fork_tool="custom-forker"))
    assert failure == "missing dependency for app fakeapp"
    assert seen == [
        ["/bin/custom-forker", "help"],
        ["/bin/custom-forker", "preflight", "--repo", "/abs/fakeapp", "--repo", "/abs/otherapp"],
    ]


def test_pr_state_reads_each_apps_repository(config, tmp_path, monkeypatch):
    from cobox.hangar import pr_state

    config = apps_config(config, tmp_path)
    seen = []

    def run(argv, cwd=None, timeout=None):
        seen.append(cwd)
        pulls = [
            dict(
                number=7,
                state="MERGED" if cwd == Path("/abs/fakeapp") else "OPEN",
                mergedAt="2026-01-01T00:00:00Z" if cwd == Path("/abs/fakeapp") else None,
                headRefName="b",
                headRefOid="c",
            )
        ]
        return type("R", (), dict(returncode=0, stdout=json.dumps(pulls), stderr=""))()

    monkeypatch.setattr(pr_state.shell, "run", run)
    snapshot = pr_state.refresh_pr_state(config)
    assert sorted(map(str, seen)) == ["/abs/fakeapp", "/abs/otherapp"]
    fake = type("D", (), dict(app="fakeapp", pr_number=7, branch=None, head_commit=None))()
    other = type("D", (), dict(app="otherapp", pr_number=7, branch=None, head_commit=None))()
    assert snapshot.observation(fake)["pr_state"] == "merged"
    assert snapshot.observation(other)["pr_state"] == "open"
    assert set(snapshot.status()["apps"]) == {"fakeapp", "otherapp"}
    assert (config.state_dir / "pr-state-fakeapp.json").exists()


def test_migrated_ledger_keeps_older_rows_on_default(config):
    from conftest import copy_template_db

    copy_template_db(config.database_path)
    with sqlite3.connect(config.database_path) as connection:
        connection.execute(
            "INSERT INTO fixture(id, corpus, identity, state, created_at) "
            "VALUES ('old', 'c', 'i', 'ready', '2026-01-01T00:00:00Z')"
        )
        row = connection.execute(
            "SELECT app, postgres_store, qdrant_store FROM fixture WHERE id='old'"
        ).fetchone()
    assert row == (None, None, None)
    assert infra.recorded_store({"postgres_store": None}, "postgres") == DEFAULT_STORE


# Review follow-ups


def test_unrecorded_fixtures_match_the_kinds_current_default_store(config, ledger, tmp_path):
    from cobox.fixtures.identity import IngestionIdentity
    from cobox.fixtures.manager import FixtureRegistry

    identity = IngestionIdentity("rev", "fake:abc", "MISSING", ("input.txt",))
    FixtureRegistry(ledger.database, config=config).claim(
        "corpus", identity, tmp_path / "old", "build", "build", "single-app"
    )
    FixtureRegistry(ledger.database, config=config).ready("single-app", size_bytes=1)
    flagged = apps_config(
        config,
        tmp_path,
        text=APPS.replace('user = "a"\n', 'user = "a"\ndefault = true\n').replace(
            'url = "http://qdrant-a:6333"\n', 'url = "http://qdrant-a:6333"\ndefault = true\n'
        ),
    )
    plain = apps_config(config, tmp_path / ".." / tmp_path.name)
    binding = {"app": "fakeapp", "postgres_store": "pg-a", "qdrant_store": "qd-a"}
    on_b = {"app": "otherapp", "postgres_store": "pg-b", "qdrant_store": ""}
    # The box moved off the single-app form and marked its old stores as the defaults.
    assert [
        f.id
        for f in FixtureRegistry(ledger.database, config=flagged).ready_for_recipe(
            "corpus", binding=binding
        )
    ] == ["single-app"]
    assert not FixtureRegistry(ledger.database, config=flagged).ready_for_recipe(
        "corpus", binding=on_b
    )
    assert not FixtureRegistry(ledger.database, config=plain).ready_for_recipe(
        "corpus", binding=binding
    )


def test_fixtures_record_their_app_in_the_single_app_form(config, ledger, app_repo, app_revision):
    from app_support import submit_running

    from cobox.fixtures.manager import FixtureManager

    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    result = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
    )
    fixture = manager.registry.get(result["fixture"]["id"])
    assert fixture.app == "fakeapp"
    assert (fixture.postgres_store, fixture.qdrant_store) == (None, None)


@pytest.fixture
def apps_client(config, ledger, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from cobox.daemon import create_app
    from cobox.fixtures.manager import FixtureManager
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.hangar.provision import Provisioner
    from cobox.tower.jobs import JobManager

    config = apps_config(config, tmp_path)
    ledger.config = config
    monkeypatch.setattr("cobox.fixtures.manager.backfill_box_stamps", lambda *_args: None)
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda *args: False)
    jobs = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: store_snapshot(
            a=StoreReading("pg-a", "postgres", "t", pg_client_backends=3, pg_max_connections=100),
            q=StoreReading(
                "qd-a", "qdrant", "t", qdrant_resident_bytes=5, qdrant_memory_limit_bytes=50
            ),
        ),
    )
    app = create_app(
        config,
        ledger,
        Discovery(config),
        jobs,
        Provisioner(config, ledger, Discovery(config)),
        FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()),
        start_reconciler=False,
    )
    with TestClient(app) as client:
        yield client


def test_register_refuses_an_unbound_app_and_records_bound_stores(
    apps_client, ledger, app_repo, tmp_path
):
    appb = tmp_path / "appb"
    shutil.copytree(app_repo, appb)
    (appb / "cobox.yaml").write_text(
        (appb / "cobox.yaml").read_text().replace("app: fakeapp", "app: appb")
    )
    refused = apps_client.post(
        "/api/deployments/register", json={"instance": "reg-appb", "checkout": str(appb)}
    )
    assert refused.status_code == 409 and "[apps.appb]" in refused.text
    assert not any(item["instance"] == "reg-appb" for item in ledger.list_deployments())
    accepted = apps_client.post(
        "/api/deployments/register", json={"instance": "reg-fake", "checkout": str(app_repo)}
    )
    assert accepted.status_code == 201, accepted.text
    row = ledger.get_deployment("reg-fake")
    assert (row.postgres_store, row.qdrant_store) == ("pg-a", "qd-a")


def test_rediscovery_never_moves_a_recorded_store(ledger):
    values = dict(
        instance="found", namespace="", release="", app_host="", base_url="", state="ready"
    )
    ledger.adopt_deployment(values | {"postgres_store": "pg-a", "qdrant_store": ""})
    ledger.adopt_deployment(values | {"postgres_store": "pg-b", "qdrant_store": "qd-a"})
    row = ledger.get_deployment("found")
    assert (row.postgres_store, row.qdrant_store) == ("pg-a", "")


def test_a_new_stack_under_a_gone_cobox_rows_name_takes_the_current_binding(ledger):
    values = dict(
        instance="reborn", namespace="", release="", app_host="", base_url="", state="ready"
    )
    ledger.adopt_deployment(values | {"postgres_store": "pg-a", "qdrant_store": "qd-a"})
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET kind='cobox', uid='old-incarnation', state='gone' "
            "WHERE instance='reborn'"
        )
    ledger.adopt_deployment(values | {"postgres_store": "pg-b", "qdrant_store": ""})
    row = ledger.get_deployment("reborn")
    assert (row.kind, row.postgres_store, row.qdrant_store) == ("adopted", "pg-b", "")


def test_store_relief_holds_back_only_jobs_on_that_store(admission, ledger, monkeypatch):
    manager, readings, _ = admission
    readings["pg-a"] = 1
    operations = [
        dict(
            action="pause",
            instance="idle-a",
            state="running",
            payload=dict(evidence=dict(stores_relieved=[["postgres", "pg-a"]])),
        )
    ]
    monkeypatch.setattr(manager.hooks, "relief_operations", lambda: operations)
    on_a = manager.submit_job(
        job_class="other", owner="casey", argv=["true"], deployment_instance="dep-a"
    )
    on_b = manager.submit_job(
        job_class="other", owner="casey", argv=["true"], deployment_instance="dep-b"
    )
    no_app = manager.submit_job(job_class="other", owner="casey", argv=["true"])
    manager.tick()
    assert ledger.get_job(on_b.id).state == "running"
    assert ledger.get_job(on_a.id).state == "queued"
    assert ledger.get_job(no_app.id).state == "queued"
    # Box-wide relief, or relief recorded before it named its stores, holds back every job.
    operations[0]["payload"]["evidence"]["stores_relieved"] = None
    late = manager.submit_job(
        job_class="other", owner="casey", argv=["true"], deployment_instance="dep-b"
    )
    manager.tick()
    assert ledger.get_job(late.id).state == "queued"
    operations[0]["state"] = "succeeded"
    operations[0]["finished_at"] = "2000-01-01T00:00:00Z"
    operations[0]["payload"]["evidence"]["stores_relieved"] = [["postgres", "pg-a"]]
    manager.tick()
    assert ledger.get_job(on_a.id).state == "running"


def test_a_job_whose_deployment_row_is_gone_falls_back_to_its_fixture(admission, ledger, tmp_path):
    from cobox.fixtures.identity import IngestionIdentity
    from cobox.fixtures.manager import FixtureRegistry

    manager, _, _ = admission
    job = manager.submit_job(job_class="other", owner="casey", argv=["true"])
    identity = IngestionIdentity("rev", "fake:abc", "MISSING", ("input.txt",))
    FixtureRegistry(ledger.database, config=manager.config).claim(
        "corpus",
        identity,
        tmp_path / "fx",
        "build",
        "build",
        "fx-fallback",
        job.id,
        binding={"app": "otherapp", "postgres_store": "pg-b", "qdrant_store": ""},
    )
    job = replace(job, deployment_instance="never-recorded")
    assert manager._stores_by_job([job]) == {job.id: {"postgres": "pg-b", "qdrant": None}}
    orphan = replace(job, id="no-fixture")
    assert manager._stores_by_job([orphan]) == {"no-fixture": None}


def test_daemon_page_shows_each_stores_readings(apps_client):
    page = apps_client.get("/").text
    assert "Postgres pg-a: 3 / 100" in page
    assert "Qdrant qd-a: 5 / 50 bytes" in page
    assert "Postgres: " not in page


def test_registering_again_never_moves_a_live_rows_stores(ledger, tmp_path):
    checkout = str(tmp_path / "stack")
    # A row registered before stores were named records none: the kind's default store.
    ledger.register_deployment("legacy", checkout, "owner")
    bound = {"postgres_store": "pg-b", "qdrant_store": "qd-a"}
    row = ledger.register_deployment("legacy", checkout, "owner", stores=bound)
    assert (row.postgres_store, row.qdrant_store) == (None, None)
    # A new stack takes the app's binding.
    fresh = ledger.register_deployment("fresh", checkout, "owner", stores=bound)
    assert (fresh.postgres_store, fresh.qdrant_store) == ("pg-b", "qd-a")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='gone', keep_data=1 WHERE instance='legacy'"
        )
    # A gone row's stack ended; one registered again under its name is a new stack.
    row = ledger.register_deployment("legacy", checkout, "owner", stores=bound)
    assert (row.postgres_store, row.qdrant_store) == ("pg-b", "qd-a")
    # It abandons the gone row's kept-data claim, which named the old stores.
    assert not row.keep_data
