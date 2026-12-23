"""Unit tests for store-agnostic app contract, capability gating, postgres_url and app commands."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from app_support import git

from cobox import cli
from cobox.core import infra
from cobox.core.config import (
    Infra,
    load_config,
    redact_postgres_text,
    redact_postgres_url,
)
from cobox.fixtures import manager as fixtures
from cobox.hangar import pause, provider_check, recovery, resume, retarget, reuse
from cobox.hangar.app import (
    OPTIONAL_CAPABILITIES,
    Adapter,
    AppContractError,
    UnsupportedCapability,
    read_manifest,
)
from cobox.hangar.app.manage import AppManageError, app_add, app_verify
from cobox.hangar.app.manifest import _parse, refusal
from cobox.hangar.app.results import Describe, parse_result
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import DeploymentHooks, HangarFixtureHooks
from cobox.tower.jobs import MachineSnapshotter

MINIMAL_ADAPTER = """#!/usr/bin/env python3
import json, sys, time
args = sys.argv[1:]
cmd = args[0] if args else ""
instance = args[args.index("--instance") + 1] if "--instance" in args else "dummy"
if cmd == "describe":
    print(json.dumps({
        "schema": 1,
        "namespace": f"min-{instance}",
        "release": f"min-{instance}",
        "app_host": f"{instance}.local.test",
        "base_url": f"http://{instance}.local.test",
        "ingress_url": "http://127.0.0.1:18080",
        "ports": {"http": 18080},
        "databases": {},
        "qdrant": None,
    }))
    sys.exit(0)
if cmd == "start":
    time.sleep(60)
    sys.exit(0)
if cmd == "ready":
    print(json.dumps({
        "schema": 1,
        "state": "ready",
        "revision": "rev1",
        "configuration_default": True,
        "configuration_fingerprint": "sha256:min",
    }))
    sys.exit(0)
if cmd == "stop":
    print(json.dumps({"schema": 1, "warnings": []}))
    sys.exit(0)
print(f"unsupported subcommand: {args}", file=sys.stderr)
sys.exit(2)
"""


_MINIMAL_REPO_TEMPLATES: dict[tuple[str, str, int], Path] = {}
_MINIMAL_REPO_CACHE_DIR: Path | None = None


@pytest.fixture(scope="session", autouse=True)
def _minimal_repo_cache(tmp_path_factory):
    global _MINIMAL_REPO_CACHE_DIR
    _MINIMAL_REPO_CACHE_DIR = tmp_path_factory.mktemp("template-minimal-repos")
    return _MINIMAL_REPO_CACHE_DIR


def _make_minimal_repo(
    root: Path,
    *,
    capabilities: str = "capabilities: []\n",
    runtime: str = "host",
    port: int = 18080,
) -> Path:
    import shutil

    key = (capabilities, runtime, port)
    template = _MINIMAL_REPO_TEMPLATES.get(key)
    if template is None and _MINIMAL_REPO_CACHE_DIR is not None:
        template = _MINIMAL_REPO_CACHE_DIR / f"repo-{len(_MINIMAL_REPO_TEMPLATES)}"
        template.mkdir(parents=True, exist_ok=True)
        (template / "cobox.yaml").write_text(
            f"schema: 1\napp: minimal\nruntime: {runtime}\n"
            f"adapter: [python3, adapter.py]\n{capabilities}"
        )
        adapter_path = template / "adapter.py"
        adapter_path.write_text(MINIMAL_ADAPTER.replace("18080", str(port)))
        adapter_path.chmod(0o755)
        git(template, "init", "-q", "-b", "main")
        git(template, "config", "user.name", "Test")
        git(template, "config", "user.email", "test@example.invalid")
        git(template, "add", ".")
        git(template, "commit", "-qm", "Minimal app")
        rev = git(template, "rev-parse", "HEAD")
        git(template, "update-ref", "refs/remotes/origin/main", rev)
        _MINIMAL_REPO_TEMPLATES[key] = template
    if template is not None:
        shutil.copytree(template, root, dirs_exist_ok=True)
        return root
    root.mkdir(parents=True, exist_ok=True)
    (root / "cobox.yaml").write_text(
        f"schema: 1\napp: minimal\nruntime: {runtime}\n"
        f"adapter: [python3, adapter.py]\n{capabilities}"
    )
    adapter_path = root / "adapter.py"
    adapter_path.write_text(MINIMAL_ADAPTER.replace("18080", str(port)))
    adapter_path.chmod(0o755)
    git(root, "init", "-q", "-b", "main")
    git(root, "config", "user.name", "Test")
    git(root, "config", "user.email", "test@example.invalid")
    git(root, "add", ".")
    git(root, "commit", "-qm", "Minimal app")
    rev = git(root, "rev-parse", "HEAD")
    git(root, "update-ref", "refs/remotes/origin/main", rev)
    return root


def _seed_minimal_deployment(
    ledger,
    instance: str,
    repo: Path,
    owner: str = "alice",
    *,
    runtime: str = "host",
    fork_created: bool = False,
):
    rev = git(repo, "rev-parse", "HEAD")
    adapter = Adapter(read_manifest(repo), repo, check_effect=lambda *_: None)
    description = adapter.describe(instance)
    ledger.create_cobox_deployment(
        instance,
        str(repo),
        owner,
        revision=rev,
        unit_name=f"cobox-start-{instance}",
        description=description,
        app="minimal",
        fork_created=fork_created,
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='ready', runtime=?, revision=?, checkout_revision=? "
            "WHERE instance=?",
            (runtime, rev, rev, instance),
        )
    return rev


def test_describe_accepts_empty_databases():
    raw = {
        "schema": 1,
        "namespace": "min-a1",
        "release": "min-a1",
        "app_host": "a1.test",
        "base_url": "http://a1.test",
        "ingress_url": "http://127.0.0.1:18080",
        "ports": {"http": 18080},
        "databases": {},
        "qdrant": None,
    }
    parsed = parse_result(Describe, raw)
    assert parsed.databases == {}
    assert parsed.qdrant is None


def test_describe_still_rejects_blank_database_roles_and_names():
    base = {
        "schema": 1,
        "namespace": "min-a1",
        "release": "min-a1",
        "app_host": "a1.test",
        "base_url": "http://a1.test",
        "ingress_url": "http://127.0.0.1:18080",
        "ports": {"http": 18080},
    }
    with pytest.raises(ValueError, match="database roles and names must not be empty"):
        parse_result(Describe, base | {"databases": {"": "db1"}})
    with pytest.raises(ValueError, match="database roles and names must not be empty"):
        parse_result(Describe, base | {"databases": {"main": "   "}})


def test_empty_database_helpers_are_safe_noops(config, ledger, monkeypatch):
    monkeypatch.setattr(
        "cobox.fixtures.manager.postgres_sql",
        lambda *a, **k: pytest.fail("psql must not be called for empty database list"),
    )
    assert fixtures.database_sizes([], config=config) == {"database_sizes": {}, "size_bytes": 0}
    assert fixtures.database_existence([], config=config) == set()
    fixtures.drop_clone_databases([], config=config)


def test_clone_and_capture_fail_fast_when_databases_empty(config):
    with pytest.raises(fixtures.FixtureError, match="declares no PostgreSQL databases.*next:"):
        fixtures.clone_fixture_databases({}, {"product": "tpl_1"}, config=config)
    with pytest.raises(fixtures.FixtureError, match="declares no PostgreSQL databases.*next:"):
        fixtures.capture_fixture_databases({}, {"product": "tpl_1"}, config=config)


def test_schedule_capture_refuses_zero_database_deployment(config, ledger, tmp_path):
    repo = _make_minimal_repo(tmp_path / "repo", capabilities="")
    _seed_minimal_deployment(ledger, "zero", repo, "alice")
    state_file = tmp_path / "state.json"
    state_file.write_text("{}")
    manager = fixtures.FixtureManager(config, ledger.database, hooks=HangarFixtureHooks())
    with pytest.raises(fixtures.FixtureError, match="declares no PostgreSQL databases.*next:"):
        manager.schedule_capture(
            instance="zero", recipe="smoke", state_file=state_file, owner="alice"
        )


def test_schedule_build_refuses_app_without_postgres_store(config, ledger, tmp_path):
    repo = _make_minimal_repo(tmp_path / "repo", capabilities="")
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(f"[apps.minimal]\nrepository = {json.dumps(str(repo))}\n")
    loaded = load_config(cfg_path, create=False)
    bound_cfg = replace(
        config,
        apps=loaded.apps,
        stores=loaded.stores,
        infra=loaded.infra,
        repository=None,
    )
    manager = fixtures.FixtureManager(bound_cfg, ledger.database, hooks=HangarFixtureHooks())
    with pytest.raises(fixtures.FixtureError, match="binds no PostgreSQL store.*next:"):
        manager.schedule_build(recipe="smoke", revision="HEAD", source=repo, owner="alice")


# ---------------------------------------------------------------------------
# 2. Capability-gated optional adapter hooks
# ---------------------------------------------------------------------------


def test_manifest_capabilities_parsing_and_defaults(tmp_path):
    default_manifest = _parse("schema: 1\napp: full\nadapter: [python3, a.py]\n", checkout=tmp_path)
    assert default_manifest.capabilities == OPTIONAL_CAPABILITIES
    assert default_manifest.capabilities_declared is False
    assert default_manifest.supports("fixtures")

    minimal = _parse(
        "schema: 1\napp: minimal\nadapter: [python3, a.py]\ncapabilities: []\n",
        checkout=tmp_path,
    )
    assert minimal.capabilities == frozenset()
    assert minimal.capabilities_declared is True
    assert not minimal.supports("pause")

    subset = _parse(
        "schema: 1\napp: sub\nadapter: [python3, a.py]\ncapabilities: [discover, pause, recover]\n",
        checkout=tmp_path,
    )
    assert subset.capabilities == frozenset({"discover", "pause", "recover"})
    assert subset.supports("pause")
    assert not subset.supports("retarget")

    with pytest.raises(AppContractError, match="unknown capability 'bogus'"):
        _parse(
            "schema: 1\napp: bad\nadapter: [python3, a.py]\ncapabilities: [bogus]\n",
            checkout=tmp_path,
        )
    with pytest.raises(AppContractError, match="capabilities must be a list of strings"):
        _parse(
            "schema: 1\napp: bad\nadapter: [python3, a.py]\ncapabilities: discover\n",
            checkout=tmp_path,
        )


def test_minimal_adapter_allows_core_hooks_and_gates_optional_hooks(tmp_path):
    repo = _make_minimal_repo(tmp_path / "min-app")
    manifest = read_manifest(repo)
    adapter = Adapter(manifest, repo, check_effect=lambda *_: None)

    desc = adapter.describe("a1")
    assert desc.databases == {}
    assert desc.namespace == "min-a1"
    assert adapter.ready("a1").state == "ready"
    assert adapter.stop("a1").warnings == []

    for call, cap in [
        (lambda: adapter.discover(), "discover"),
        (lambda: adapter.retry("a1"), "retry"),
        (lambda: adapter.recover_check("a1"), "recover"),
        (lambda: adapter.retarget_check("a1", repo, namespace="min-a1", databases={}), "retarget"),
        (lambda: adapter.retarget_apply("a1", "rev1"), "retarget"),
        (lambda: adapter.provider_check("a1"), "provider-check"),
        (lambda: adapter.identity(), "fixtures"),
        (lambda: adapter.fixture_recipe("smoke"), "fixtures"),
        (lambda: adapter.selftest(), "selftest"),
    ]:
        with pytest.raises(UnsupportedCapability) as raised:
            call()
        assert raised.value.capability == cap
        assert "next:" in str(raised.value)

    envelope = refusal(
        UnsupportedCapability("minimal", "fixtures", "cobox deploy --rev HEAD --fork")
    )
    assert envelope["blockers"][0]["code"] == "unsupported_capability"
    assert envelope["blockers"][0]["evidence"]["capability"] == "fixtures"


def test_discovery_skips_apps_without_discover_capability(config, tmp_path):
    repo = _make_minimal_repo(tmp_path / "min-app")
    cfg = replace(config, repository=repo)
    discovery = Discovery(cfg)
    assert discovery.discover_deployments() == []


def test_pause_resume_and_reclaim_gate_on_pause_capability(config, ledger, tmp_path):
    repo = _make_minimal_repo(tmp_path / "min-app", capabilities="capabilities: []\n")
    _seed_minimal_deployment(ledger, "min1", repo, "alice", runtime="host", fork_created=True)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET created_at='2020-01-01T00:00:00Z', "
            "last_used_at='2020-01-01T00:00:00Z', ready_at='2020-01-01T00:00:00Z' "
            "WHERE instance='min1'"
        )
        connection.execute("DELETE FROM lease WHERE deployment_instance='min1'")
    with pytest.raises(pause.PauseError, match="does not declare the 'pause' capability.*next:"):
        pause.pause_deployment(config, ledger, "min1")
    with pytest.raises(resume.ResumeError, match="does not declare the 'pause' capability.*next:"):
        resume.resume_deployment(config, ledger, "min1")

    # Pressure relief skips deployments whose app does not support pause and records visibility.
    hooks = DeploymentHooks(ledger)
    candidates = hooks.reclaim_candidates(config, include_paused=False)
    assert all(item["instance"] != "min1" for item in candidates)
    skipped_events = [ev for ev in ledger.list_events() if ev.kind == "admission.pause_skipped"]
    assert skipped_events
    skipped_payload = json.loads(skipped_events[0].message)
    assert skipped_payload["code"] == "unsupported_capability"
    assert skipped_payload["capability"] == "pause"

    # Host-runtime app with pause but without recover is also refused cleanly.
    (repo / "cobox.yaml").write_text(
        "schema: 1\napp: minimal\nruntime: host\n"
        "adapter: [python3, adapter.py]\ncapabilities: [pause]\n"
    )
    with pytest.raises(pause.PauseError, match="requires the 'recover' capability.*next:"):
        pause.pause_deployment(config, ledger, "min1")


def test_pause_manifest_falls_back_to_recorded_revision_when_checkout_gone(
    config, ledger, tmp_path
):
    from cobox.hangar.app.runtime import check_pause_capability, deployment_manifest

    repo = _make_minimal_repo(
        tmp_path / "min-repo", capabilities="capabilities: [pause]\n", runtime="kubernetes"
    )
    rev = _seed_minimal_deployment(ledger, "gone-co", repo, "alice", runtime="kubernetes")
    missing_checkout = tmp_path / "removed-fork"
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET checkout_path=? WHERE instance=?",
            (str(missing_checkout), "gone-co"),
        )
    cfg = replace(config, repository=repo)
    row = ledger.get_deployment("gone-co")
    manifest = deployment_manifest(cfg, row)
    assert manifest.revision == rev
    assert manifest.supports("pause")
    check_pause_capability(cfg, row, "pause")

    # If the recorded revision lacks pause, check_pause_capability refuses even without checkout.
    repo2 = _make_minimal_repo(
        tmp_path / "min-repo-nopause",
        capabilities="capabilities: []\n",
        runtime="kubernetes",
        port=18081,
    )
    _seed_minimal_deployment(ledger, "gone-co2", repo2, "alice", runtime="kubernetes")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET checkout_path=? WHERE instance=?",
            (str(tmp_path / "removed-fork-2"), "gone-co2"),
        )
    cfg2 = replace(config, repository=repo2)
    with pytest.raises(UnsupportedCapability, match="does not declare the 'pause' capability"):
        check_pause_capability(cfg2, ledger.get_deployment("gone-co2"), "pause")


def test_provider_check_returns_unavailable_when_capability_absent(config, ledger, tmp_path):
    repo = _make_minimal_repo(tmp_path / "min-app", capabilities="capabilities: []\n")
    _seed_minimal_deployment(ledger, "min1", repo, "alice")
    result, payload = provider_check.check_provider_routes(ledger.get_deployment("min1"), ledger)
    assert result == "unavailable"
    assert "provider-check" in payload["reason"]


def test_recovery_and_retarget_and_fixtures_refuse_cleanly_without_capabilities(
    config, ledger, tmp_path, monkeypatch
):
    repo = _make_minimal_repo(tmp_path / "min-app", capabilities="capabilities: []\n")
    rev = _seed_minimal_deployment(ledger, "min1", repo, "alice", runtime="host", fork_created=True)
    monkeypatch.setattr("cobox.core.supervisor.observe", lambda *a, **k: ("detached", "exited"))
    monkeypatch.setattr("cobox.hangar.recovery.start_anchor", lambda *a, **k: None)
    with pytest.raises(recovery.RecoveryRefused, match="does not declare the 'recover' capability"):
        recovery.check(
            config,
            ledger,
            ledger.get_deployment("min1"),
            owner="alice",
            revision=rev,
            fixture_id=None,
            build_mode="fastbuild",
        )

    refusal_info: dict = {}
    answer = retarget.candidate_check(
        config,
        ledger,
        ledger.get_deployment("min1"),
        rev,
        repo,
        fixture_id=None,
        build_mode="fastbuild",
        refusal=refusal_info,
    )
    assert answer is None
    assert refusal_info["code"] == "unsupported_capability"
    assert "retarget" in refusal_info["reason"]
    assert "next:" in refusal_info["reason"]

    with pytest.raises(UnsupportedCapability, match="does not declare the 'fixtures' capability"):
        reuse.decide_reuse(
            registry=fixtures.FixtureRegistry(ledger.database, config=config),
            resolver=fixtures.IdentityResolver(config.state_dir),
            ledger=ledger,
            config=config,
            source=repo,
            revision=rev,
            recipe="smoke",
        )

    manager = fixtures.FixtureManager(config, ledger.database, hooks=HangarFixtureHooks())
    with pytest.raises(UnsupportedCapability, match="does not declare the 'fixtures' capability"):
        manager.schedule_build(recipe="smoke", revision=rev, source=repo, owner="alice")


# ---------------------------------------------------------------------------
# 3. Direct postgres_url transport & credential redaction
# ---------------------------------------------------------------------------


def test_postgres_url_redaction_and_splitting():
    url = (
        "postgresql://cobox:s3cr%40tPass@db.internal:5432/appdb"
        "?options=-c%20statement_timeout%3D0&sslmode=require&password=qsecret&sslpassword=tlskey"
    )
    redacted = redact_postgres_url(url)
    assert "s3cr" not in redacted
    assert "qsecret" not in redacted
    assert "tlskey" not in redacted
    assert "cobox:***@db.internal:5432/appdb" in redacted
    assert "password=***" in redacted
    assert "sslpassword=***" in redacted
    assert "options=-c%20statement_timeout%3D0" in redacted

    clean, env = infra.split_postgres_url(url + "&dbname=override", database="otherdb")
    assert "s3cr" not in clean
    assert "qsecret" not in clean
    assert "tlskey" not in clean
    assert "dbname=" not in clean
    assert env == {"PGPASSWORD": "s3cr@tPass", "PGSSLPASSWORD": "tlskey"}
    assert clean == (
        "postgresql://cobox@db.internal:5432/otherdb"
        "?options=-c%20statement_timeout%3D0&sslmode=require"
    )

    # Unix socket URL with query-param password
    sock = "postgresql:///postgres?host=/var/run/postgresql&password=sockpass"
    clean_sock, env_sock = infra.split_postgres_url(sock, database="mydb")
    assert "sockpass" not in clean_sock
    assert env_sock == {"PGPASSWORD": "sockpass"}
    assert clean_sock == "postgresql:///mydb?host=/var/run/postgresql"

    # Text redaction strips both inline URLs and configured passwords
    text = f"psql failed connecting to {url} with error for s3cr@tPass"
    sanitized = redact_postgres_text(text, secrets=("s3cr@tPass", "tlskey"))
    assert "s3cr@tPass" not in sanitized
    assert "s3cr%40tPass" not in sanitized
    assert "qsecret" not in sanitized
    assert "tlskey" not in sanitized


def test_postgres_url_config_validation_and_repr_redaction(tmp_path):
    secret = "TopSecret999!"
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f"""
[stores.pg-direct]
kind = "postgres"
url = "postgresql://cobox:{secret}@127.0.0.1:5432/postgres"

[apps.demo]
repository = "/abs/demo"
postgres = "pg-direct"
"""
    )
    loaded = load_config(cfg_path, create=False)
    store = loaded.stores["pg-direct"]
    assert store.settings.postgres_url == f"postgresql://cobox:{secret}@127.0.0.1:5432/postgres"
    assert secret not in repr(store.settings)
    assert "***" in repr(store.settings)

    # Single-app [infra].postgres_url also works
    single = tmp_path / "single.toml"
    single.write_text(
        f'repository = "/abs/demo"\n[infra]\npostgres_url = "postgres://u:{secret}@127.0.0.1:5432/postgres"\n'
    )
    loaded_single = load_config(single, create=False)
    assert loaded_single.infra.postgres_url.startswith("postgres://u:")
    assert secret not in repr(loaded_single.infra)


@pytest.mark.parametrize(
    ("toml_text", "match"),
    [
        (
            '[stores.pg]\nkind = "postgres"\nurl = "postgresql://u:sec@127.0.0.1:5432/postgres"\n'
            'container = "pg1"\n[apps.a]\nrepository = "/r"\n',
            r"stores\.pg\.url replaces container, namespace and target.*next:",
        ),
        (
            '[stores.pg]\nkind = "postgres"\nurl = "postgresql://u:sec@127.0.0.1:5432/postgres"\n'
            'namespace = "ns"\ntarget = "deploy/pg"\n[apps.a]\nrepository = "/r"\n',
            r"stores\.pg\.url replaces container, namespace and target.*next:",
        ),
        (
            'repository = "/r"\n[infra]\npostgres_url = "postgresql://u:sec@127.0.0.1/db"\n'
            'postgres_container = "pg1"\n',
            r"infra\.postgres_url replaces postgres_container.*next:",
        ),
        (
            '[stores.pg]\nkind = "postgres"\nurl = "http://u:LEAKME@127.0.0.1/db"\n'
            '[apps.a]\nrepository = "/r"\n',
            r"must use a postgres:// or postgresql:// scheme.*next:",
        ),
        (
            '[stores.pg]\nkind = "postgres"\nurl = "   "\n[apps.a]\nrepository = "/r"\n',
            r"must be a non-empty postgres:// or postgresql:// URL.*next:",
        ),
        (
            '[stores.pg]\nkind = "postgres"\nurl = "postgresql://u:LEAKME@127.0.0.1/?dbname=app"\n'
            '[apps.a]\nrepository = "/r"\n',
            r"must not set a 'dbname' query parameter.*next:",
        ),
        (
            'repository = "/r"\n[infra]\n'
            'postgres_url = "postgresql://u:LEAKME@127.0.0.1/?DBNAME=app"\n',
            r"must not set a 'dbname' query parameter.*next:",
        ),
    ],
)
def test_postgres_url_invalid_combinations_fail_fast_without_leaking_secrets(
    tmp_path, toml_text, match
):
    path = tmp_path / "bad.toml"
    path.write_text(toml_text)
    with pytest.raises(ValueError, match=match) as raised:
        load_config(path, create=False)
    assert "LEAKME" not in str(raised.value)


def test_postgres_psql_direct_execution_and_error_redaction(config, monkeypatch):
    secret = "SuperSecretPwd42"
    direct_cfg = replace(
        config,
        infra=Infra(
            postgres_url=f"postgresql://cobox:{secret}@127.0.0.1:5432/postgres",
            postgres_store="default",
            qdrant_store=None,
            table="infra",
        ),
    )

    argv, env = infra.postgres_psql(direct_cfg, database="appdb", extra=("-tA",))
    assert argv == ["psql", "-d", "postgresql://cobox@127.0.0.1:5432/appdb", "-tA"]
    assert env == {"PGPASSWORD": secret}
    assert all(secret not in part for part in argv)

    redacted_argv, redacted_env = infra.postgres_psql(direct_cfg, database="appdb", redact=True)
    assert redacted_env == {"PGPASSWORD": "<redacted>"}
    assert secret not in " ".join(redacted_argv)
    assert "postgresql://cobox@127.0.0.1:5432/appdb" in redacted_argv
    assert "***" not in " ".join(redacted_argv)

    # Manual DROP DATABASE hint carries PGPASSWORD=<redacted> and a valid clean URL
    from cobox.core import ownership
    from cobox.hangar import unclaimed

    hint = unclaimed.manual_next(
        direct_cfg,
        unclaimed.Resource("database", "orphan_db", ownership.Stamp()),
    )
    assert secret not in hint
    assert "PGPASSWORD=<redacted> psql -d postgresql://cobox@127.0.0.1:5432/postgres" in hint

    with pytest.raises(ValueError, match="postgres_url connects directly via psql"):
        infra.postgres_exec(direct_cfg)

    # Verify MachineSnapshotter._postgres_value calls direct psql with PGPASSWORD in env
    seen = {}

    def fake_run(cmd, **kwargs):
        seen["cmd"] = cmd
        seen["env"] = kwargs.get("env")
        return SimpleNamespace(returncode=0, stdout="12\n", stderr="")

    monkeypatch.setattr("cobox.core.shell.run", fake_run)
    assert MachineSnapshotter._postgres_value("select 1", direct_cfg) == 12
    assert seen["cmd"][0] == "psql"
    assert all(secret not in part for part in seen["cmd"])
    assert seen["env"] == {"PGPASSWORD": secret}

    # Verify postgres_sql redacts leaked secrets from stderr
    monkeypatch.setattr(
        "cobox.core.shell.run",
        lambda *a, **k: SimpleNamespace(
            returncode=1,
            stdout="",
            stderr=(
                f"connection to postgresql://cobox:{secret}@127.0.0.1:5432/postgres "
                f"failed for {secret}"
            ),
        ),
    )
    with pytest.raises(fixtures.FixtureError) as err:
        fixtures.postgres_sql("SELECT 1;", config=direct_cfg)
    assert secret not in str(err.value)
    assert "***" in str(err.value)


def test_capture_fails_closed_when_url_store_free_space_unmeasurable(
    config, ledger, tmp_path, monkeypatch
):
    direct_cfg = replace(
        config,
        infra=Infra(
            postgres_url="postgresql://cobox:pw@127.0.0.1:5432/postgres",
            postgres_store="default",
            qdrant_store=None,
            table="infra",
        ),
    )
    monkeypatch.setattr("cobox.fixtures.manager.database_existence", lambda *a, **k: set())
    monkeypatch.setattr(
        "cobox.fixtures.manager.database_sizes",
        lambda *a, **k: {"database_sizes": {"src": 100}, "size_bytes": 100},
    )

    # Case 1: SHOW data_directory fails (e.g. non-superuser role)
    monkeypatch.setattr(
        "cobox.fixtures.manager.postgres_sql",
        lambda *a, **k: (_ for _ in ()).throw(fixtures.FixtureError("permission denied")),
    )
    with pytest.raises(
        fixtures.FixtureError, match="could not measure Postgres volume free space.*next:"
    ):
        fixtures.capture_fixture_databases(
            {"product": "src"},
            {"product": "cobox_fx_tpl"},
            config=direct_cfg,
            fixture_id="fx1",
        )

    # Case 2: SHOW data_directory returns a remote/non-local path
    monkeypatch.setattr(
        "cobox.fixtures.manager.postgres_sql",
        lambda *a, **k: str(tmp_path / "does-not-exist-on-host"),
    )
    with pytest.raises(
        fixtures.FixtureError, match="could not measure Postgres volume free space.*next:"
    ):
        fixtures.capture_fixture_databases(
            {"product": "src"},
            {"product": "cobox_fx_tpl"},
            config=direct_cfg,
            fixture_id="fx1",
        )


def test_install_preflight_checks_postgres_url_client_tools(config, tmp_path, monkeypatch):
    from cobox.core import install

    # Not needed when no postgres_url is configured
    assert install.missing_postgres_url_tools("", config) == []

    direct_cfg = replace(
        config,
        infra=Infra(
            postgres_url="postgresql://cobox:pw@127.0.0.1:5432/postgres",
            postgres_store="default",
            qdrant_store=None,
            table="infra",
        ),
    )
    empty_dir = tmp_path / "empty-bin"
    empty_dir.mkdir()
    assert install.missing_postgres_url_tools(str(empty_dir), direct_cfg) == [
        "psql",
        "pg_dump",
        "pg_restore",
    ]
    for tool in ("psql", "pg_dump", "pg_restore"):
        p = empty_dir / tool
        p.write_text("#!/bin/sh\nexit 0\n")
        p.chmod(0o755)
    assert install.missing_postgres_url_tools(str(empty_dir), direct_cfg) == []

    # install() fails fast before touching units if PG client tools are absent
    (empty_dir / "pg_dump").unlink()
    git_bin = empty_dir / "git"
    git_bin.write_text("#!/bin/sh\nexit 0\n")
    git_bin.chmod(0o755)
    monkeypatch.setattr(install, "load_config", lambda: direct_cfg)
    monkeypatch.setattr(install, "unit_path", lambda: str(empty_dir))
    with pytest.raises(
        RuntimeError, match="direct PostgreSQL URL transport requires pg_dump.*next:"
    ):
        install.install()


# ---------------------------------------------------------------------------
# 4. `cobox app add` and `cobox app verify`
# ---------------------------------------------------------------------------


def test_app_add_registers_safely_preserving_existing_config(tmp_path):
    repo = _make_minimal_repo(tmp_path / "min-app")
    cfg = tmp_path / "config.toml"
    cfg.write_text(
        """# Preserve my custom comment!
[classes.build]
priority = "background"

[stores.pg1]
kind = "postgres"
url = "postgresql://cobox:pw123@127.0.0.1:5432/postgres"

[stores.qd1]
kind = "qdrant"
url = "http://127.0.0.1:6333"
http_url = "http://127.0.0.1:6333"
"""
    )
    secrets = tmp_path / "min.env"
    secrets.write_text("TOKEN=1\n")

    result = app_add(
        repo,
        config_file=cfg,
        postgres="pg1",
        qdrant="qd1",
        secrets_source=secrets,
    )
    assert result["ok"] is True
    assert result["app"] == "minimal"
    assert result["postgres"] == "pg1"
    assert result["qdrant"] == "qd1"
    assert "cobox app verify minimal" in result["next"]

    text = cfg.read_text()
    assert "# Preserve my custom comment!" in text
    assert 'priority = "background"' in text
    loaded = load_config(cfg, create=False)
    assert loaded.classes.priority_for("build") == "background"
    assert loaded.apps["minimal"].repository == repo.resolve()
    assert loaded.apps["minimal"].postgres == "pg1"
    assert loaded.apps["minimal"].qdrant == "qd1"
    assert loaded.apps["minimal"].secrets_source == secrets.resolve()

    # Duplicate registration refuses cleanly without clobbering config
    before = cfg.read_text()
    with pytest.raises(AppManageError, match="already registered") as dup:
        app_add(repo, config_file=cfg)
    assert "cobox app verify minimal" in (dup.value.next_command or "")
    assert cfg.read_text() == before


def test_app_add_refusals(tmp_path):
    repo = _make_minimal_repo(tmp_path / "min-app")

    # Single-app config conflict
    single_cfg = tmp_path / "single.toml"
    single_cfg.write_text('repository = "/abs/other"\n')
    with pytest.raises(AppManageError, match="single-app key 'repository'"):
        app_add(repo, config_file=single_cfg)

    # Missing store
    cfg = tmp_path / "cfg.toml"
    with pytest.raises(AppManageError, match="not defined"):
        app_add(repo, config_file=cfg, postgres="nope")

    # Wrong store kind
    cfg.write_text('[stores.q1]\nkind = "qdrant"\nurl = "http://127.0.0.1:6333"\n')
    with pytest.raises(AppManageError, match="is a qdrant store, not postgres"):
        app_add(repo, config_file=cfg, postgres="q1")

    # Missing cobox.yaml
    empty = tmp_path / "empty-dir"
    empty.mkdir()
    with pytest.raises(AppManageError, match="has no cobox.yaml"):
        app_add(empty, config_file=cfg)

    # Mismatched --name is refused (fail fast)
    mismatch_cfg = tmp_path / "mismatch.toml"
    with pytest.raises(
        AppManageError, match="--name 'other' does not match cobox.yaml app 'minimal'"
    ):
        app_add(repo, config_file=mismatch_cfg, name="other")
    assert not mismatch_cfg.exists()


def test_app_add_preserves_symlink_target_and_file_permissions(tmp_path):
    repo = _make_minimal_repo(tmp_path / "min-app")
    real_cfg = tmp_path / "real-config.toml"
    real_cfg.write_text('# existing\n[classes.build]\npriority = "background"\n')
    real_cfg.chmod(0o640)
    link_cfg = tmp_path / "config.toml"
    link_cfg.symlink_to(real_cfg)

    result = app_add(repo, config_file=link_cfg)
    assert result["ok"] is True
    assert link_cfg.is_symlink()
    assert link_cfg.resolve() == real_cfg.resolve()
    assert (real_cfg.stat().st_mode & 0o777) == 0o640
    assert "[apps.minimal]" in real_cfg.read_text()


def test_app_verify_checks_minimal_app_and_redacts_postgres_url(tmp_path):
    repo = _make_minimal_repo(tmp_path / "min-app")
    cfg = tmp_path / "config.toml"
    secret = "VerifySecret987"
    cfg.write_text(
        f"""
kubernetes = false

[stores.pg-direct]
kind = "postgres"
url = "postgresql://cobox:{secret}@127.0.0.1:5432/postgres"
"""
    )
    app_add(repo, config_file=cfg, postgres="pg-direct")

    res = app_verify("minimal", config_file=cfg)
    assert res["ok"] is True
    assert res["app"] == "minimal"
    assert res["databases"] == {}
    assert secret not in json.dumps(res)
    assert "***" in json.dumps(res)

    # Verify by repo path works even without config
    by_path = app_verify(str(repo), config_file=tmp_path / "nonexistent.toml")
    assert by_path["ok"] is False  # explicit --config missing must fail

    by_path_default = app_verify(str(repo))
    assert by_path_default["ok"] is True


def test_app_verify_detects_contract_and_binding_errors(tmp_path):
    # App declaring databases but registered without a postgres store fails store_bindings
    repo = tmp_path / "pg-app"
    repo.mkdir()
    (repo / "cobox.yaml").write_text(
        "schema: 1\napp: pgapp\nruntime: host\nadapter: [python3, adapter.py]\ncapabilities: []\n"
    )
    (repo / "adapter.py").write_text(
        """#!/usr/bin/env python3
import json, sys
if sys.argv[1:2] == ["describe"]:
    print(json.dumps({
        "schema": 1, "namespace": "pg-a", "release": "pg-a",
        "app_host": "a.test", "base_url": "http://a.test",
        "ingress_url": "http://127.0.0.1:18081",
        "ports": {"web": 18081}, "databases": {"main": "pg_a"},
    }))
    sys.exit(0)
sys.exit(2)
"""
    )
    cfg = tmp_path / "config.toml"
    cfg.write_text("kubernetes = false\n")
    app_add(repo, config_file=cfg)

    report = app_verify("pgapp", config_file=cfg)
    assert report["ok"] is False
    by_name = {c["name"]: c for c in report["checks"]}
    assert by_name["describe"]["ok"] is True
    assert by_name["store_bindings"]["ok"] is False
    assert "binds no PostgreSQL store" in by_name["store_bindings"]["detail"]
    assert "next" in by_name["store_bindings"]

    # CLI exit code is non-zero on verify failure and 0 on success
    assert cli.main(["app", "verify", "pgapp", "--config", str(cfg), "--json"]) == 1
    assert cli.main(["app", "verify", str(repo), "--json"]) == 0


def test_postgres_url_allowed_with_kubernetes_false_and_checked_by_doctor(tmp_path, monkeypatch):
    from cobox.core import doctor

    repo = _make_minimal_repo(tmp_path / "url-app")
    secret = "DoctorSecret99"
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        "kubernetes = false\n"
        "[stores.localpg]\n"
        'kind = "postgres"\n'
        f'url = "postgresql://cobox:{secret}@127.0.0.1:5432/postgres"\n'
        "[apps.minimal]\n"
        f'repository = "{repo}"\n'
        'postgres = "localpg"\n'
    )
    loaded = load_config(cfg_path, create=False)
    assert loaded.kubernetes is False
    assert loaded.stores["localpg"].settings.postgres_url is not None

    empty_bin = tmp_path / "empty-bin"
    empty_bin.mkdir()
    check_missing = doctor._check_stores(loaded, str(empty_bin), cfg_path)
    assert check_missing["status"] == "fail"
    assert "psql" in check_missing["summary"]
    assert secret not in check_missing["summary"]

    for tool in ("psql", "pg_dump", "pg_restore"):
        tool_path = empty_bin / tool
        tool_path.write_text("#!/bin/sh\nexit 0\n")
        tool_path.chmod(0o755)
    check_ok = doctor._check_stores(loaded, str(empty_bin), cfg_path)
    assert check_ok["status"] == "ok"
    assert check_ok["details"]["postgres"] == ["localpg"]

    # Invalid postgres_url error reported by doctor must redact embedded credentials
    bad_cfg = tmp_path / "bad.toml"
    bad_cfg.write_text(
        f'[infra]\npostgres_url = "postgresql://cobox:{secret}@127.0.0.1:5432/postgres?dbname=x"\n'
    )
    monkeypatch.setattr(doctor, "unit_path", lambda: str(empty_bin))
    report = doctor.run_doctor(bad_cfg)
    assert secret not in json.dumps(report)
