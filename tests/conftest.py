from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cobox.core import db as _db
from cobox.core import install as _install
from cobox.core.config import Classes, Config, Infra, load_defaults
from cobox.core.db import Database
from cobox.core.ledger import Ledger

_ORIGINAL_MIGRATIONS = _db.MIGRATIONS
_ORIGINAL_MIGRATE = _db.migrate
_MIGRATION_TEST_FILES = frozenset({"test_db.py", "test_migrations.py", "test_app_migration.py"})
_TEMPLATE_DB_PATH: Path | None = None


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--unit-shard",
        default=None,
        metavar="K/N",
        help="run only shard K of N; CI runs each shard on its own runner",
    )


def pytest_configure(config: pytest.Config) -> None:
    value = config.getoption("--unit-shard")
    if value is None:
        return
    from unit_sharding import parse

    try:
        parse(value)
    except ValueError as error:
        raise pytest.UsageError(f"--unit-shard: {error}") from None


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    value = config.getoption("--unit-shard")
    if value is None:
        return
    from unit_sharding import HERE, assign, parse, unit_files

    try:
        index, count = parse(value)
    except ValueError as error:
        raise pytest.UsageError(f"--unit-shard: {error}") from None
    shards = assign(unit_files(), count)
    selected, deselected = [], []
    for item in items:
        name = item.path.resolve().relative_to(HERE).as_posix()
        if name not in shards:
            raise pytest.UsageError(
                f"--unit-shard: collected test file {name!r} is not in unit_files()"
            )
        (selected if shards[name] == index else deselected).append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
    items[:] = selected


def config_defaults(**overrides: Any) -> Config:
    """Construct test configs from the shipped defaults, overlaying selected fields."""
    base = load_defaults()
    defaults = replace(
        base,
        kubernetes=True,
        ceilings=replace(base.ceilings, load1_max=72.0, mem_available_min_gib=16.0),
        repository=Path("/checkout"),
        secrets_source=Path("/checkout/secrets.env"),
        infra=Infra(
            postgres_namespace="test-infra",
            postgres_target="deployment/postgres",
            postgres_user="test",
            qdrant_url="http://shared-qdrant:6333",
            qdrant_http_url="http://127.0.0.1:8088",
            qdrant_namespace="test-infra",
            qdrant_pod_label="app=qdrant",
            qdrant_container="qdrant",
        ),
    )
    for name in ("ceilings", "retention", "infra", "readings", "recording", "improvements"):
        if isinstance(overrides.get(name), dict):
            overrides[name] = replace(getattr(defaults, name), **overrides[name])
    if isinstance(overrides.get("classes"), dict):
        merged_classes = defaults.classes.as_dict()
        for cls_name, cls_cfg in overrides["classes"].items():
            if isinstance(cls_cfg, dict) and cls_name in merged_classes:
                merged_classes[cls_name] = merged_classes[cls_name] | cls_cfg
            else:
                merged_classes[cls_name] = cls_cfg
        overrides["classes"] = Classes(**merged_classes)
    if "state_dir" in overrides and overrides["state_dir"] != defaults.state_dir:
        overrides.setdefault("daemon_id", "test")
    return replace(defaults, **overrides)


@pytest.fixture(autouse=True)
def drain_attempt_recorders():
    # Test-created ledgers must not leave background writers alive after their
    # temp directories and injected recording failures have been removed.
    # Placed first so it tears down after `monkeypatch` restores `time.monotonic`.
    yield
    from cobox.core import attempts

    attempts.drain()


@pytest.fixture(scope="session")
def _kubectl_bin(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Create immutable kubectl/systemctl shims once per xdist worker."""
    bin_dir = tmp_path_factory.mktemp("kubectl-bin")
    kubectl = bin_dir / "kubectl"
    kubectl.write_text(
        "#!/bin/sh\n"
        # Cobox passes a pinned KUBECONFIG as a leading flag; any file reaches this fake.
        'case "$1" in --kubeconfig=*) shift ;; esac\n'
        'if [ "$1 $2 $3" = "create -f -" ]; then\n'
        "  exec python3 -c "
        + repr(
            "import json,os,sys; from pathlib import Path; "
            "item=json.load(sys.stdin); "
            'path=Path(os.environ["TEST_NAMESPACES"])/item["metadata"]["name"]; '
            "path.write_text(json.dumps(item)) if not path.exists() else sys.exit(1)"
        )
        + "\n"
        'elif [ "$*" = "get namespaces --request-timeout=10s -o json" ]; then\n'
        "  printf '%s\\n' '{\"items\": []}'\n"
        'elif [ "$1 $2" = "get namespace" ]; then\n'
        '  if [ -f "$TEST_NAMESPACES/$3" ]; then cat "$TEST_NAMESPACES/$3"; '
        "else echo NotFound >&2; exit 1; fi\n"
        'elif [ "$1 $2" = "delete namespace" ]; then\n'
        '  rm -f "$TEST_NAMESPACES/$3"\n'
        'elif [ "$1 $2 $3" = "config view --raw" ]; then\n'
        '  printf \'%s\\n\' \'{"apiVersion":"v1","kind":"Config",'
        '"current-context":"microk8s","contexts":[{"name":"microk8s",'
        '"context":{"cluster":"local"}}],"clusters":[{"name":"local",'
        '"cluster":{"server":"https://127.0.0.1:16443"}}]}\'\n'
        "else\n"
        '  echo "unexpected kubectl call in Cobox test: $*" >&2\n'
        "  exit 99\n"
        "fi\n"
    )
    kubectl.chmod(0o755)
    systemctl = bin_dir / "systemctl"
    systemctl.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "--user" ] && [ "$2" = "list-units" ]; then exit 0; fi\n'
        'dir="${TEST_UNIT_STAMPS:-}"\n'
        'if [ -z "$dir" ] || [ ! -d "$dir" ]; then\n'
        "  printf 'LoadState=not-found\\n'\n"
        "  exit 0\n"
        "fi\n"
        "want_env=0\n"
        'unit=""\n'
        'for arg in "$@"; do\n'
        '  if [ "$arg" = "Environment" ]; then want_env=1; fi\n'
        '  if [ -z "$unit" ] && [ -f "$dir/$arg.status" ]; then unit="$arg"; fi\n'
        "done\n"
        'if [ -z "$unit" ]; then\n'
        "  printf 'LoadState=not-found\\n'\n"
        "  exit 0\n"
        "fi\n"
        'if [ "$want_env" = 1 ]; then\n'
        '  cat "$dir/$unit.env"\n'
        "else\n"
        '  cat "$dir/$unit.status"\n'
        "fi\n"
    )
    systemctl.chmod(0o755)
    return bin_dir


@pytest.fixture(autouse=True)
def kubectl_shim(tmp_path: Path, _kubectl_bin: Path, monkeypatch) -> None:
    """Default to no namespaces; never fall through to the machine's kubectl.

    Tests needing Kubernetes responses prepend their own command shims to PATH.
    Keep Discovery's parsing and failure handling exercised by the real method.
    """
    namespaces = tmp_path / "namespaces"
    namespaces.mkdir()
    monkeypatch.setenv("TEST_NAMESPACES", str(namespaces))
    monkeypatch.setenv("TEST_UNIT_STAMPS", str(tmp_path / "unit-stamps"))
    monkeypatch.setenv("PATH", f"{_kubectl_bin}:{os.environ['PATH']}")


@pytest.fixture(autouse=True)
def fork_tools_found(monkeypatch) -> None:
    """Stub host tool/systemd/linger probes; test_install.py tests the real helpers."""
    from cobox.core import install

    monkeypatch.setattr(install, "missing_tools", lambda path, config: [])
    monkeypatch.setattr(install, "preflight_fork_tool", lambda path, config: None)
    monkeypatch.setattr(install, "check_systemd_user", lambda path=None: None)
    monkeypatch.setattr(install, "check_linger", lambda path=None, *, user=None: None)


@pytest.fixture(autouse=True)
def pin_demand_host_capacity(monkeypatch) -> None:
    """Pin demand-resolution host capacity so unit tests never depend on CI runner RAM/CPUs."""
    from cobox.core import demand

    monkeypatch.setattr(demand, "host_memory_total_bytes", lambda *_a, **_kw: 64 * 1024**3)
    monkeypatch.setattr(demand, "host_cpu_count", lambda: 16)


@pytest.fixture(autouse=True)
def isolated_kubeconfig(monkeypatch) -> None:
    """Start each test without KUBECONFIG and drop any value a pin exported."""
    # setenv first so teardown restores the unset state even after a direct write.
    monkeypatch.setenv("KUBECONFIG", "")
    monkeypatch.delenv("KUBECONFIG")


@pytest.fixture(autouse=True)
def isolated_cobox_config(tmp_path: Path, monkeypatch) -> None:
    """Never read or create the machine's Cobox config from a test."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    state = home / ".local/state/cobox"
    path = tmp_path / "cobox-config" / "config.toml"
    path.parent.mkdir()
    path.write_text(
        f'kubernetes = true\nrepository = "/checkout"\nstate_dir = {json.dumps(str(state))}\n'
        '[infra]\npostgres_namespace="test-infra"\npostgres_target="deployment/postgres"\npostgres_user="test"\n'
        'qdrant_http_url="http://127.0.0.1:8088"\nqdrant_url="http://shared-qdrant:6333"\n'
        'qdrant_namespace="test-infra"\nqdrant_pod_label="app=qdrant"\nqdrant_container="qdrant"\n'
    )
    monkeypatch.setenv("COBOX_CONFIG", str(path))


@pytest.fixture
def config(tmp_path: Path) -> Config:
    return config_defaults(protected=("protected-demo",))


@pytest.fixture(scope="session", autouse=True)
def _fast_sqlite_sync():
    """Skip per-commit fsync in unit-test SQLite connections while preserving WAL ACID semantics."""
    original_connect = Database.connect

    def connect(self: Database, *, timeout: float = _db.BUSY_TIMEOUT_SECONDS) -> sqlite3.Connection:
        connection = original_connect(self, timeout=timeout)
        connection.execute("PRAGMA synchronous = OFF")
        return connection

    Database.connect = connect  # type: ignore[method-assign]
    try:
        yield
    finally:
        Database.connect = original_connect  # type: ignore[method-assign]


@pytest.fixture(scope="session", autouse=True)
def _template_db(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Migrate one clean SQLite ledger per xdist worker and checkpoint it for fast copies."""
    global _TEMPLATE_DB_PATH
    path = tmp_path_factory.mktemp("template-db") / "cobox.db"
    _ORIGINAL_MIGRATE(path)
    with closing(sqlite3.connect(path)) as connection:
        busy, _log, _checkpointed = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        assert busy == 0
    for suffix in ("-wal", "-shm"):
        path.with_name(path.name + suffix).unlink(missing_ok=True)
    _TEMPLATE_DB_PATH = path
    return path


def _refresh_seed_timestamps(path: Path) -> None:
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA synchronous = OFF")
        with connection:
            connection.execute(
                "UPDATE attempt_detail_epoch "
                "SET installed_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
            )
            connection.execute(
                "UPDATE attempt_recording_epoch "
                "SET installed_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
            )
            connection.execute(
                "UPDATE decision_recording_state "
                "SET started_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now') WHERE id = 1"
            )


def copy_template_db(path: Path | str) -> Path:
    """Seed a fresh migrated SQLite ledger from the worker's template database."""
    target = Path(path)
    if _TEMPLATE_DB_PATH is None:
        _ORIGINAL_MIGRATE(target)
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(_TEMPLATE_DB_PATH, target)
    _refresh_seed_timestamps(target)
    return target


@pytest.fixture(autouse=True)
def fast_migrate(request: pytest.FixtureRequest, _template_db: Path, monkeypatch):
    """Copy the pre-migrated template DB for fresh empty ledgers outside migration tests."""
    if request.path.name in _MIGRATION_TEST_FILES:
        yield
        return

    def _migrate(path: Path | str) -> None:
        target = Path(path).resolve()
        wal = target.with_name(target.name + "-wal")
        if (
            _db.migrate is _migrate
            and _db.MIGRATIONS is _ORIGINAL_MIGRATIONS
            and not wal.exists()
            and (not target.exists() or target.stat().st_size == 0)
        ):
            copy_template_db(target)
            return
        _ORIGINAL_MIGRATE(path)

    monkeypatch.setattr(_db, "migrate", _migrate)
    monkeypatch.setattr(_install, "migrate", _migrate)
    if "cobox.daemon" in sys.modules:
        monkeypatch.setattr(sys.modules["cobox.daemon"], "migrate", _migrate)
    try:
        yield
    finally:
        daemon_module = sys.modules.get("cobox.daemon")
        if daemon_module is not None and getattr(daemon_module, "migrate", None) is _migrate:
            daemon_module.migrate = _ORIGINAL_MIGRATE


@pytest.fixture
def ledger(config: Config, _template_db: Path) -> Ledger:
    copy_template_db(config.database_path)
    return Ledger(Database(config.database_path), config=config)


@pytest.fixture(autouse=True)
def qdrant_measurement_shim(monkeypatch):
    # No Cobox test may probe the shared Qdrant. Measurement tests restore this
    # function and supply a MockTransport plus the Kubernetes command fake.
    monkeypatch.setattr(
        "cobox.tower.qdrant_memory.measure", lambda: (100, 80, 1000, "2026-10-05T00:00:00Z")
    )
    monkeypatch.setattr("cobox.tower.qdrant_memory.PressureSampler.sample", lambda _: None)


@pytest.fixture(autouse=True)
def qdrant_promotion_shim(monkeypatch):
    # Placement tests restore the real helper with a fake transport.
    from cobox.hangar.qdrant_memory import promote_deployment

    monkeypatch.setattr("cobox.hangar.qdrant_memory.promote_deployment", lambda *_a, **_k: None)
    return promote_deployment


@pytest.fixture(scope="session")
def _template_app_repo(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, str]:
    """Initialize one committed fakeapp git repo per xdist worker for fast copies."""
    root = tmp_path_factory.mktemp("template-app") / "app"
    shutil.copytree(Path(__file__).parent / "fixtures/fakeapp", root)
    env = {
        **os.environ,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
    }

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(root), "-c", "core.hooksPath=/dev/null", *args],
            check=True,
            capture_output=True,
            text=True,
            env=env,
        ).stdout.strip()

    git("init", "-q")
    git("config", "user.name", "Cobox tests")
    git("config", "user.email", "cobox@example.invalid")
    git("add", ".")
    git("commit", "-qm", "Fake app")
    revision = git("rev-parse", "HEAD")
    # Discovery reads an app repository at origin/main, which a fork tool's fetch keeps.
    git("update-ref", "refs/remotes/origin/main", revision)
    for sample in (root / ".git" / "hooks").glob("*.sample"):
        sample.unlink()
    return root, revision


@pytest.fixture
def app_repo(tmp_path: Path, _template_app_repo: tuple[Path, str]) -> Path:
    template_root, _revision = _template_app_repo
    root = tmp_path / "app"
    shutil.copytree(template_root, root)
    return root


@pytest.fixture
def app_revision(app_repo: Path, _template_app_repo: tuple[Path, str]) -> str:
    _template_root, revision = _template_app_repo
    return revision


@pytest.fixture
def adapter_overrides(tmp_path, monkeypatch):
    path = tmp_path / "adapter-overrides.json"
    path.write_text("{}")
    monkeypatch.setenv("FAKEAPP_OVERRIDES", str(path))

    def update(**commands):
        path.write_text(json.dumps(commands))

    return update


@pytest.fixture
def managed(ledger, config, app_repo, app_revision, adapter_overrides):
    from cobox.hangar.app.runtime import in_checkout

    def create(instance="sample", **values):
        if values.get("protected"):
            ledger.config = replace(config, protected=(*config.protected, instance))
        description = replace(in_checkout(app_repo, config).describe(instance), ports={})
        options = dict(
            revision=app_revision,
            unit_name=f"cobox-stack-{instance}",
            description=description,
            app="fakeapp",
            fork_created=True,
        )
        options.update(values)
        ledger.create_cobox_deployment(instance, str(app_repo), "owner", **options)
        from app_support import seed_ownership

        seed_ownership(ledger, instance, config)
        from cobox.core import port_reservations

        port_reservations.require(ledger, config, instance)
        answer = in_checkout(app_repo, config).ready(instance)
        ledger.record_app_ready(instance, answer)
        if options.get("fixture_id"):
            ledger.record_fixture_verification(instance, "ok", "test seed")
        return ledger.set_deployment_state(instance, "ready")

    return create


@pytest.fixture
def history(app_repo, app_revision):
    (app_repo / "input.txt").write_text("changed")
    subprocess.run(["git", "-C", str(app_repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(app_repo), "commit", "-qm", "Change inputs"], check=True)
    new = subprocess.run(
        ["git", "-C", str(app_repo), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    return app_repo, app_revision, new, {}


@pytest.fixture
def collection_spec():
    return Path(__file__).parent / "fixtures/fakeapp/spec.json"
