from __future__ import annotations

import os
import tomllib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import MISSING, asdict, fields
from importlib.resources import files
from pathlib import Path

import pytest

import cobox.core.config
from cobox.core.config import (
    CachedConfigProvider,
    Ceilings,
    Config,
    Improvements,
    Readiness,
    Readings,
    Recording,
    Retention,
    ensure_config,
    load_config,
    load_defaults,
)


def test_config_provider_caches_path_mtime_and_size_under_lock(config, tmp_path, monkeypatch):
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\nprotected = ["first"]\n')
    monkeypatch.setenv("COBOX_CONFIG", str(path))
    provider = CachedConfigProvider(config)
    calls = []

    def read(path, *, create):
        calls.append((path, create))
        return load_config(path, create=create)

    monkeypatch.setattr(cobox.core.config, "load_config", read)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: provider(), range(32)))
    assert all(result.protected == ("first",) for result in results)
    assert calls == [(path, False)]

    previous = path.stat()
    path.write_text('repository = "/checkout"\nprotected = ["other"]\n')
    os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns + 1))
    assert provider().protected == ("other",)
    assert len(calls) == 2

    previous = path.stat()
    path.write_text('repository = "/checkout"\nprotected = ["longer"]\n')
    os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns))
    assert provider().protected == ("longer",)
    assert len(calls) == 3

    other = tmp_path / "other.toml"
    other.write_text('repository = "/checkout"\nprotected = ["second"]\n')
    os.utime(other, ns=(previous.st_atime_ns, previous.st_mtime_ns))
    monkeypatch.setenv("COBOX_CONFIG", str(other))
    assert provider().protected == ("second",)
    assert provider().protected == ("second",)
    assert calls == [(path, False)] * 3 + [(other, False)]


def test_config_provider_keeps_last_good_when_file_disappears(config, tmp_path, caplog):
    path = tmp_path / "missing.toml"
    provider = CachedConfigProvider(config, path=path)
    assert provider() == config
    assert provider() == config
    assert not path.exists()
    assert len([r for r in caplog.records if "Cannot reload config" in r.message]) == 1
    path.write_text('repository = "/checkout"\nprotected = ["new"]\n')
    assert provider().protected == ("new",)
    path.unlink()
    assert provider().protected == ("new",)
    assert provider().protected == ("new",)
    assert not path.exists()
    assert len([r for r in caplog.records if "Cannot reload config" in r.message]) == 2


def test_config_provider_keeps_recovered_protection_until_config_is_valid(config, tmp_path, caplog):
    path = tmp_path / "config.toml"
    valid = 'repository = "/checkout"\nbind = "127.0.0.1:8888"\n'
    path.write_text('protected = ["original"]\n' + valid)
    provider = CachedConfigProvider(config, path=path)
    assert provider().bind == "127.0.0.1:8888"
    path.write_text('protected = ["added"]\nbind = "127.0.0.1:9999"\nrepository = [')
    assert set(provider().protected) == {"original", "added"}
    assert provider().bind == "127.0.0.1:8888"
    path.write_text("protected = [\n'latest',")
    assert set(provider().protected) == {"original", "added", "latest"}
    assert provider().bind == "127.0.0.1:8888"
    assert len([r for r in caplog.records if "Cannot reload config" in r.message]) == 2
    path.write_text("protected = []\n" + valid.replace("8888", "9999"))
    assert provider().protected == ()
    assert provider().bind == "127.0.0.1:9999"


def test_config_provider_preserves_protection_on_truncated_or_app_dropping_reload(
    config, tmp_path, caplog
):
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\nprotected = ["corpus-a"]\nbind = "127.0.0.1:8888"\n')
    provider = CachedConfigProvider(config, path=path)
    assert provider().protected == ("corpus-a",)
    assert provider().has_apps is True

    # Truncating the file to 0 bytes must keep last-good settings and protection.
    previous = path.stat()
    path.write_text("")
    os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns + 1))
    assert provider().protected == ("corpus-a",)
    assert provider().bind == "127.0.0.1:8888"
    assert provider().has_apps is True

    # Dropping all configured apps on a live reload must keep last-good settings and protection.
    previous = path.stat()
    path.write_text('bind = "127.0.0.1:9999"\n')
    os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns + 1))
    assert provider().protected == ("corpus-a",)
    assert provider().bind == "127.0.0.1:8888"
    assert provider().has_apps is True
    assert len([r for r in caplog.records if "Cannot reload config" in r.message]) == 2


def test_defaults_cover_tunable_schema_and_have_comments() -> None:
    text = files("cobox").joinpath("defaults.toml").read_text()
    values = tomllib.loads(text)
    structural = {
        "repository",
        "secrets_source",
        "fixture_sources",
        "daemon_id",
        "fixture_owner_url",
        "forks_dir",
    }
    assert set(values) == {item.name for item in fields(Config)} - structural
    assert {
        item.name
        for item in fields(Config)
        if item.default is not MISSING or item.default_factory is not MISSING
    } == structural | {
        "classes",
        "infra",
        "update",
        "storage",
        "ports",
        "fork_tool",
        "legacy_fork_stamp_names",
        "readiness",
        "recording",
        "improvements",
        "kubernetes",
    }
    assert set(values["readiness"]) == {item.name for item in fields(Readiness)}
    assert set(values["improvements"]) == {item.name for item in fields(Improvements)}
    assert set(values["recording"]) == {item.name for item in fields(Recording)}
    assert set(values["retention"]) == {item.name for item in fields(Retention)}
    assert set(values["readings"]) == {item.name for item in fields(Readings)}
    hardware_derived = {"load1_max", "mem_available_min_gib"}
    assert set(values["ceilings"]) == {item.name for item in fields(Ceilings)} - hardware_derived
    assert "# load1_max =" in text
    assert "# mem_available_min_gib =" in text
    assert "slots" not in values
    assert set(values["classes"]) == {"build", "ingest", "eval", "other"}
    for schema in (Ceilings, Retention, Readings):
        assert all(
            item.default is MISSING and item.default_factory is MISSING for item in fields(schema)
        )
    previous = ""
    for line in text.splitlines():
        if " = " in line and not line.startswith("#"):
            assert " # " in line or previous.startswith("# "), line
        previous = line
    assert "Keep deployments warm for reuse before pressure relief, without affecting GC." in text
    assert all(isinstance(value, float) for value in values["ceilings"].values())


# Literal snapshot of the complete config written by a pre-ADR-0028 install (contains [slots]).
LEGACY_SLOTS_INSTALL_CONFIG = """# Cobox's machine-local settings.
protected = []
bind = "127.0.0.1:8770"
state_dir = "~/.local/state/cobox"
gc_grace = "15m" # Minimum warm time before pressure relief; GC ignores it.
pressure_relief = true
auto_update = true
retarget_schedule_window = "3m"

[retention]
dead_idle = "3d"
paused = "30d"
fixture_build = "24h"

[slots]
build = 2
ingest = 1
eval = 2
other = 2

[ceilings]
pg_backends_max_fraction = 0.8
load1_max = 72
mem_available_min_gib = 16
qdrant_memory_max_fraction = 0.8
qdrant_memory_pressure_max_percent = 1.0
qdrant_memory_pressure_window_seconds = 60
"""

# Literal snapshot of a complete config migrated off [slots] onto [classes.*].
PINNED_INSTALL_CONFIG = """# Cobox's machine-local settings.
protected = []
bind = "127.0.0.1:8770"
state_dir = "~/.local/state/cobox"
gc_grace = "15m" # Minimum warm time before pressure relief; GC ignores it.
pressure_relief = true
auto_update = true
retarget_schedule_window = "3m"

[retention]
dead_idle = "3d"
paused = "30d"
fixture_build = "24h"

[classes.build]
priority = "foreground"
enabled = true

[classes.ingest]
priority = "foreground"
enabled = true

[classes.eval]
priority = "foreground"
enabled = true

[classes.other]
priority = "foreground"
enabled = true

[ceilings]
pg_backends_max_fraction = 0.8
load1_max = 72
mem_available_min_gib = 16
qdrant_memory_max_fraction = 0.8
qdrant_memory_pressure_max_percent = 1.0
qdrant_memory_pressure_window_seconds = 60
"""


def baseline_config() -> dict:
    # Expected behavior is independent of the shipped defaults file.
    derived = cobox.core.config.hardware_ceilings()
    return {
        "protected": (),
        "bind": "127.0.0.1:8770",
        "state_dir": Path("~/.local/state/cobox").expanduser(),
        "kubeconfig": Path("~/.kube/config").expanduser(),
        "kube_context": "microk8s",
        "gc_grace": "15m",
        "readiness": {"ceiling": "2h", "no_progress": "20m"},
        "pressure_relief": True,
        "auto_update": False,
        "fork_tool": "git-worktree",
        "forks_dir": None,
        "legacy_fork_stamp_names": (),
        "update": {
            "repository": None,
            "mode": "check",
            "channel": "stable",
            "soak_days": 3,
            "public_keys": (),
            "url": None,
        },
        "storage": {
            "cow_root": None,
            "driver": "auto",
            "fallback": "warn",
            "copy_cap_bytes": 1073741824,
            "zfs_dataset": None,
            "cleanup_image": None,
        },
        "ports": {
            "shorthand_min": 20000,
            "shorthand_max": 29999,
        },
        "infra": {
            name: None
            for name in (
                "postgres_namespace",
                "postgres_target",
                "postgres_user",
                "qdrant_url",
                "qdrant_http_url",
                "qdrant_host",
                "qdrant_namespace",
                "qdrant_pod_label",
                "qdrant_container",
                "postgres_container",
                "postgres_url",
                "postgres_network",
                "qdrant_network",
            )
        }
        | {"postgres_store": "default", "qdrant_store": "default", "table": "infra"},
        "apps": {},
        "stores": {},
        "readings": {
            "interval_seconds": 5.0,
            "retention": "90d",
            "max_rows": 25921,
            "persist_interval_seconds": 300.0,
            "final_grace_seconds": 120.0,
        },
        "improvements": {
            "opportunities_per_bucket": 20,
            "baseline_buckets": 7,
            "minimum_events": 3,
            "variation_multiplier": 3.0,
            "loss_floor_seconds": 60.0,
            "guardrail_floor_events": 1,
            "protected_datasets": (),
            "protected_datasets_recorded_at": "2026-12-14T00:00:00Z",
            "coverage_starts": {},
        },
        "recording": {
            "log_max_bytes": 20971520,
            "diagnose_max_bytes": 1048576,
            "diagnose_timeout_seconds": 60,
            "detail_retention": "30d",
        },
        "retention": {
            "dead_idle": "3d",
            "paused": "30d",
            "fixture_build": "24h",
            "reclaim_grace": "1h",
            "supervisor_recovery": "24h",
        },
        "classes": {
            "entries": (
                ("build", {"priority": "foreground", "enabled": True}),
                ("ingest", {"priority": "foreground", "enabled": True}),
                ("eval", {"priority": "foreground", "enabled": True}),
                ("other", {"priority": "foreground", "enabled": True}),
            )
        },
        "ceilings": {
            "pg_backends_max_fraction": 0.8,
            "load1_max": derived["load1_max"],
            "mem_available_min_gib": derived["mem_available_min_gib"],
            "qdrant_memory_max_fraction": 0.8,
            "qdrant_memory_pressure_max_percent": 1.0,
            "qdrant_memory_pressure_window_seconds": 60.0,
        },
        "daemon_id": None,
        "fixture_owner_url": None,
        "fixture_sources": {},
        "repository": None,
        "secrets_source": None,
        "kubernetes": False,
    }


@pytest.mark.parametrize("source", ["", PINNED_INSTALL_CONFIG])
def test_baseline_effective_config(tmp_path: Path, source: str) -> None:
    is_pinned = source == PINNED_INSTALL_CONFIG
    path = tmp_path / "config.toml"
    source = 'repository = "/work/appa"\n' + source
    path.write_text(source)
    expected = baseline_config()
    expected.update(
        repository=Path("/work/appa"),
        secrets_source=None,
        auto_update=is_pinned,
    )
    if is_pinned:
        expected["ceilings"] = {
            **expected["ceilings"],
            "load1_max": 72.0,
            "mem_available_min_gib": 16.0,
        }
    assert asdict(load_config(path, create=False)) == expected
    assert asdict(load_config(path)) == expected
    assert path.read_text() == source


def test_shipped_defaults_have_no_machine_paths() -> None:
    assert asdict(load_defaults()) == baseline_config()


def test_machine_overrides_preserve_baseline_values(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text("""repository = "/work/appa"
[classes.build]
priority = "background"
[classes.eval]
enabled = false
[fixture_sources.manual]
capture_instance = "corpus-source"
state_file = "/abs/state.json"
""")
    expected = baseline_config()
    expected.update(
        repository=Path("/work/appa"),
        secrets_source=None,
        classes={
            "entries": (
                ("build", {"priority": "background", "enabled": True}),
                ("ingest", {"priority": "foreground", "enabled": True}),
                ("eval", {"priority": "foreground", "enabled": False}),
                ("other", {"priority": "foreground", "enabled": True}),
            )
        },
        fixture_sources={
            "manual": {"capture_instance": "corpus-source", "state_file": Path("/abs/state.json")}
        },
    )
    assert asdict(load_config(path)) == expected


def test_copied_defaults_pin_values_while_missing_keys_follow_package(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = files("cobox").joinpath("defaults.toml").read_text()
    package = tmp_path / "package"
    package.mkdir()
    (package / "defaults.toml").write_text(text.replace('dead_idle = "3d"', 'dead_idle = "9d"'))
    monkeypatch.setattr(cobox.core.config, "files", lambda _: package)
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n' + PINNED_INSTALL_CONFIG)
    assert load_config(path).retention.dead_idle == "3d"
    path.write_text('repository = "/checkout"\n[retention]\npaused = "45d"\n')
    assert load_config(path).retention.dead_idle == "9d"
    assert load_config(path).retention.paused == "45d"


def test_ensure_config_creates_an_overrides_file(tmp_path: Path) -> None:
    path = ensure_config(tmp_path / "cobox/config.toml")
    text = path.read_text()
    assert tomllib.loads(text) == {}
    assert "defaults.toml" in text
    assert "installed cobox package" in text
    assert "machine's overrides" in text
    assert "# [classes.build]" in text
    assert "[slots]" not in text


def test_ensure_config_preserves_existing_file(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    text = '# Machine-specific settings.\n[classes.build]\npriority = "background"\n'
    path.write_text(text)
    ensure_config(path)
    assert path.read_text() == text


def test_config_defaults_and_toml_overrides(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text(
        """repository = "/checkout"
protected = ["keepme"]
bind = "0.0.0.0:9999"
state_dir = "/tmp/cobox-test"
gc_grace = "2h"
pressure_relief = false
[retention]
dead_idle = "5d"
paused = "45d"
[classes.build]
priority = "background"
[classes.ingest]
enabled = false
[ceilings]
pg_backends_max_fraction = 0.5
load1_max = 20
mem_available_min_gib = 8
qdrant_memory_pressure_max_percent = 2.5
qdrant_memory_pressure_window_seconds = 90
"""
    )
    config = load_config(path)
    assert config.protected == ("keepme",)
    assert config.bind_host_port == ("0.0.0.0", 9999)
    assert config.classes.as_dict() == {
        "build": {"priority": "background", "enabled": True},
        "ingest": {"priority": "foreground", "enabled": False},
        "eval": {"priority": "foreground", "enabled": True},
        "other": {"priority": "foreground", "enabled": True},
    }
    assert config.classes.compatibility_slots() == {
        "build": None,
        "ingest": 0,
        "eval": None,
        "other": None,
    }
    assert config.ceilings.pg_backends_max_fraction == 0.5
    assert config.ceilings.qdrant_memory_pressure_max_percent == 2.5
    assert config.ceilings.qdrant_memory_pressure_window_seconds == 90
    assert config.gc_grace == "2h"
    assert config.pressure_relief is False
    assert config.retention.dead_idle == "5d"
    assert config.retention.paused == "45d"
    assert load_defaults().retention.paused == "30d"
    assert load_defaults().retention.dead_idle == "3d"
    assert load_defaults().pressure_relief is True


def test_fixture_sources_validate_structure_without_daemon_recipe_checkout(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text(
        'repository = "/checkout"\n'
        "[fixture_sources.manual]\n"
        'capture_instance = "protected-demo"\n'
        'state_file = "/abs/state.json"\n'
    )
    assert load_config(path).fixture_sources["manual"].state_file == Path("/abs/state.json")
    assert load_config(path).fixture_sources["manual"].capture_instance == "protected-demo"
    path.write_text(
        '[fixture_sources.manual]\ncapture_instance = "protected-demo"\nstate_file = "state.json"\n'
    )
    with pytest.raises(ValueError, match="must be absolute"):
        load_config(path)


@pytest.mark.parametrize(
    "body",
    [
        "[slots]\n",
        "[slots]\nbuild = 2\n",
        "[slots]\ningest = 0\n",
        "[slots]\ngpu = 3\n",
        'slots = "invalid"\n',
        LEGACY_SLOTS_INSTALL_CONFIG,
    ],
)
def test_slots_config_fails_fast_with_next_hint(tmp_path: Path, body: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(body)
    with pytest.raises(ValueError, match=r"\[slots\].*next:.*\[classes\.<name>\]"):
        load_config(path, create=False)


def test_classes_keep_builtin_classes_and_accept_custom_ones(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text(
        'repository = "/checkout"\n'
        "[classes.ingest]\n"
        "enabled = false\n"
        "[classes.gpu]\n"
        'priority = "background"\n'
        "enabled = true\n"
    )
    loaded = load_config(path)
    assert loaded.classes.as_dict() == {
        "build": {"priority": "foreground", "enabled": True},
        "ingest": {"priority": "foreground", "enabled": False},
        "eval": {"priority": "foreground", "enabled": True},
        "other": {"priority": "foreground", "enabled": True},
        "gpu": {"priority": "background", "enabled": True},
    }
    assert load_defaults().classes.as_dict() == {
        "build": {"priority": "foreground", "enabled": True},
        "ingest": {"priority": "foreground", "enabled": True},
        "eval": {"priority": "foreground", "enabled": True},
        "other": {"priority": "foreground", "enabled": True},
    }


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ("[classes.GPU]\nenabled = true\n", "valid job class name"),
        ('[classes.gpu]\npriority = "urgent"\n', "foreground"),
        ('[classes.gpu]\nenabled = "yes"\n', "boolean"),
        ("[classes.gpu]\ncapacity = 2\n", "not a valid"),
    ],
)
def test_classes_reject_invalid_entries(tmp_path: Path, body: str, message: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(body)
    with pytest.raises(ValueError, match=message):
        load_config(path)


def test_repository_must_be_absolute(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('repository = "/work/appa"\n')
    assert load_config(path).repository == Path("/work/appa")
    path.write_text('repository = "appa"\n')
    with pytest.raises(ValueError, match="repository must be an absolute path"):
        load_config(path)


@pytest.mark.parametrize(
    "source",
    [None, "", 'protected = ["protected-demo"]\n', 'secrets_source = "/etc/secrets.env"\n'],
)
@pytest.mark.parametrize("create", [True, False])
def test_zero_app_config_loads_without_repository(
    tmp_path: Path, source: str | None, create: bool
) -> None:
    path = tmp_path / "config.toml"
    if source is not None:
        path.write_text(source)
    loaded = load_config(path, create=create)
    assert loaded.repository is None
    assert loaded.apps == {}
    assert loaded.has_apps is False
    assert loaded.app_entries == ()
    assert loaded.stores_of("postgres") == {}
    assert loaded.stores_of("qdrant") == {}
    assert loaded.kubernetes is False

    path.write_text('repository = "/work/appa"\n')
    config = load_config(path)
    assert config.repository == Path("/work/appa")
    assert config.has_apps is True
    assert len(config.app_entries) == 1
    assert config.secrets_source is None


@pytest.mark.parametrize(
    ("cpus", "expected_load"),
    [
        (1, 4.0),
        (2, 4.0),
        (4, 6.0),
        (8, 12.0),
        (16, 24.0),
        (48, 72.0),
        (64, 96.0),
    ],
)
def test_hardware_relative_load1_max(cpus: int, expected_load: float) -> None:
    assert cobox.core.config.default_load1_max(cpus) == expected_load


@pytest.mark.parametrize(
    ("gib", "expected_min"),
    [
        (None, 1.0),
        (2, 0.5),
        (4, 0.5),
        (8, 1.0),
        (16, 2.0),
        (32, 4.0),
        (64, 8.0),
        (128, 16.0),
        (256, 16.0),
    ],
)
def test_hardware_relative_mem_available_min_gib(gib: int | None, expected_min: float) -> None:
    total_bytes = None if gib is None else gib * 1024**3
    assert cobox.core.config.default_mem_available_min_gib(total_bytes) == expected_min


def test_hardware_relative_ceilings_and_explicit_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cobox.core.config, "host_cpu_count", lambda: 8)
    monkeypatch.setattr(cobox.core.config, "host_memory_total_bytes", lambda *_: 16 * 1024**3)
    path = tmp_path / "config.toml"
    path.write_text("")
    derived = load_config(path, create=False)
    assert derived.ceilings.load1_max == 12.0
    assert derived.ceilings.mem_available_min_gib == 2.0

    # Explicit overrides always win, including zero.
    path.write_text("[ceilings]\nload1_max = 0\n")
    partial = load_config(path, create=False)
    assert partial.ceilings.load1_max == 0
    assert partial.ceilings.mem_available_min_gib == 2.0

    path.write_text("[ceilings]\nload1_max = 99.5\nmem_available_min_gib = 0\n")
    explicit = load_config(path, create=False)
    assert explicit.ceilings.load1_max == 99.5
    assert explicit.ceilings.mem_available_min_gib == 0


@pytest.mark.parametrize(
    ("body", "expected_key"),
    [
        ('[infra]\npostgres_namespace = "ns"\n', "infra.postgres_namespace"),
        ('[infra]\npostgres_target = "deploy/pg"\n', "infra.postgres_target"),
        ('[infra]\nqdrant_namespace = "ns"\n', "infra.qdrant_namespace"),
        ('[infra]\nqdrant_pod_label = "app=qdrant"\n', "infra.qdrant_pod_label"),
        ('[infra]\nqdrant_container = "qdrant"\n', "infra.qdrant_container"),
        (
            '[stores.pg]\nkind = "postgres"\nnamespace = "ns"\ntarget = "deploy/pg"\nuser = "u"\n'
            '[apps.demo]\nrepository = "/repo"\npostgres = "pg"\n',
            "stores.pg.namespace",
        ),
        (
            '[stores.qd]\nkind = "qdrant"\nnamespace = "ns"\npod_label = "app=q"\n'
            '[apps.demo]\nrepository = "/repo"\nqdrant = "qd"\n',
            "stores.qd.namespace",
        ),
    ],
)
def test_kubernetes_only_settings_refused_when_kubernetes_disabled(
    tmp_path: Path, body: str, expected_key: str
) -> None:
    path = tmp_path / "config.toml"
    path.write_text(body)
    with pytest.raises(ValueError) as error:
        load_config(path, create=False)
    message = str(error.value)
    assert expected_key in message
    assert "kubernetes = true" in message
    assert "next:" in message

    # Setting kubernetes = true allows the same settings cleanly.
    path.write_text("kubernetes = true\n" + body)
    loaded = load_config(path, create=False)
    assert loaded.kubernetes is True


def test_host_and_docker_store_settings_allowed_when_kubernetes_disabled(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text(
        '[stores.pg]\nkind = "postgres"\ncontainer = "pg-1"\nuser = "u"\n'
        '[stores.qd]\nkind = "qdrant"\nurl = "http://127.0.0.1:6333"\n'
        'http_url = "http://127.0.0.1:6333"\nhost = "qdrant.local"\n'
        '[apps.demo]\nrepository = "/repo"\npostgres = "pg"\nqdrant = "qd"\n'
    )
    loaded = load_config(path, create=False)
    assert loaded.kubernetes is False
    assert loaded.stores["pg"].settings.postgres_container == "pg-1"
    assert loaded.stores["qd"].settings.qdrant_http_url == "http://127.0.0.1:6333"


def test_secrets_source_overrides_repository_default(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('repository = "/work/appa"\nsecrets_source = "/etc/appa/secrets.env"\n')
    assert load_config(path).secrets_source == Path("/etc/appa/secrets.env")
    path.write_text('repository = "/checkout"\nsecrets_source = "secrets.env"\n')
    with pytest.raises(ValueError, match="secrets_source must be an absolute path"):
        load_config(path)


@pytest.mark.parametrize("duration", ["bad", "0d", "-1d"])
@pytest.mark.parametrize("key", ["dead_idle", "paused", "reclaim_grace", "supervisor_recovery"])
def test_retention_rejects_invalid_duration(tmp_path: Path, duration: str, key: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/checkout"\n[retention]\n{key} = "{duration}"\n')
    with pytest.raises(ValueError):
        load_config(path)


def test_new_config_omits_fork_tool_assignment(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    ensure_config(path)
    assert "fork_tool" not in tomllib.loads(path.read_text())


def test_fork_tool_defaults_to_git_worktree_and_accepts_external_tools(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n')
    default_cfg = load_config(path)
    assert default_cfg.fork_tool == "git-worktree"
    assert default_cfg.forks_dir is None
    assert default_cfg.forks_root == default_cfg.state_dir / "forks"

    for tool in ("forktool", "my-forker", "/usr/local/bin/custom-fork-tool"):
        path.write_text(
            f'repository = "/checkout"\nfork_tool = "{tool}"\nforks_dir = "/workspace/forks"\n'
        )
        configured = load_config(path)
        assert configured.fork_tool == tool
        assert configured.forks_dir == Path("/workspace/forks")
        assert configured.forks_root == Path("/workspace/forks")


@pytest.mark.parametrize("value", ['""', '"   "', '" forktool"', '"forktool "', "1", "true"])
def test_fork_tool_rejects_invalid_values(tmp_path: Path, value: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/checkout"\nfork_tool = {value}\n')
    with pytest.raises(ValueError, match="fork_tool must be a non-empty string"):
        load_config(path)


@pytest.mark.parametrize("value", ['"relative/forks"', "123", "true"])
def test_forks_dir_rejects_non_absolute_values(tmp_path: Path, value: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/checkout"\nforks_dir = {value}\n')
    with pytest.raises(ValueError, match="forks_dir must be an absolute path"):
        load_config(path)


def test_legacy_fork_stamp_names_defaults_empty_and_deduplicates(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n')
    assert load_defaults().legacy_fork_stamp_names == ()
    assert load_config(path).legacy_fork_stamp_names == ()

    path.write_text(
        'repository = "/checkout"\n'
        'legacy_fork_stamp_names = ["legacy-stamp", "older-stamp", "legacy-stamp"]\n'
    )
    assert load_config(path).legacy_fork_stamp_names == ("legacy-stamp", "older-stamp")


@pytest.mark.parametrize(
    "value",
    [
        '"legacy-stamp"',
        "123",
        "true",
        '[""]',
        '["   "]',
        '[" legacy-stamp"]',
        '["legacy-stamp "]',
        '["cobox-owner.json"]',
        '["."]',
        '[".."]',
        '["../legacy-stamp"]',
        '["sub/legacy-stamp"]',
        '["sub\\\\legacy-stamp"]',
        '["bad..stamp"]',
        "[123]",
    ],
)
def test_legacy_fork_stamp_names_rejects_invalid_values(tmp_path: Path, value: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/checkout"\nlegacy_fork_stamp_names = {value}\n')
    with pytest.raises(ValueError, match="next:"):
        load_config(path)


@pytest.mark.parametrize("value", ['"yes"', "1"])
def test_pressure_relief_rejects_non_boolean(tmp_path: Path, value: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/checkout"\npressure_relief = {value}\n')
    with pytest.raises(ValueError, match="pressure_relief must be a boolean"):
        load_config(path)


@pytest.mark.parametrize("duration", ["bad", "0m", "-1m"])
def test_gc_grace_rejects_invalid_warm_time(tmp_path: Path, duration: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/checkout"\ngc_grace = "{duration}"\n')
    with pytest.raises(ValueError):
        load_config(path)


def test_protection_defaults_to_empty(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n')
    assert load_defaults().protected == ()
    assert load_config(path).protected == ()


def test_state_dir_reads_without_repository(tmp_path):
    from cobox.core.config import configured_state_dir

    path = tmp_path / "config.toml"
    path.write_text('state_dir = "~/cobox-state"\n')
    assert configured_state_dir(path) == Path("~/cobox-state").expanduser()
    assert configured_state_dir(tmp_path / "absent.toml") == load_defaults().state_dir


@pytest.mark.parametrize("isolated,daemon", [(False, None), (True, None), (True, "s123")])
def test_client_identity_does_not_preempt_worker_config_errors(tmp_path, isolated, daemon):
    from cobox.core.config import configured_daemon_id

    path = tmp_path / "worker.toml"
    text = 'repository = "relative-path"\n'
    if isolated:
        text += f'state_dir = "{tmp_path / "isolated"}"\n'
    if daemon:
        text += f'daemon_id = "{daemon}"\n'
    path.write_text(text)
    with pytest.raises(ValueError, match="repository must be an absolute path"):
        load_config(path, create=False)
    if isolated and daemon is None:
        with pytest.raises(ValueError, match="daemon_id is not set for state_dir"):
            configured_daemon_id(path)
    else:
        assert configured_daemon_id(path) == (daemon or "box")


@pytest.mark.parametrize("key", ["ceiling", "no_progress"])
@pytest.mark.parametrize("value", ["0s", "-1s", "bad", "nans", "infs"])
def test_readiness_settings_require_positive_durations(tmp_path, key, value):
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/checkout"\n[readiness]\n{key} = "{value}"\n')
    with pytest.raises((ValueError, OverflowError)):
        load_config(path)


@pytest.mark.parametrize(
    "key,value",
    [
        ("log_max_bytes", 0),
        ("log_max_bytes", 1),
        ("log_max_bytes", True),
        ("diagnose_max_bytes", -1),
        ("diagnose_timeout_seconds", 0),
        ("diagnose_timeout_seconds", float("inf")),
        ("detail_retention", "0s"),
    ],
)
def test_recording_limits_must_be_bounded_and_positive(key, value):
    with pytest.raises(ValueError):
        Recording(**{key: value})


@pytest.mark.parametrize(
    "key,value",
    [
        ("opportunities_per_bucket", 0),
        ("opportunities_per_bucket", True),
        ("baseline_buckets", 1),
        ("minimum_events", -1),
        ("minimum_events", 2.5),
        ("guardrail_floor_events", 0),
        ("guardrail_floor_events", True),
        ("variation_multiplier", float("nan")),
        ("variation_multiplier", 0),
        ("loss_floor_seconds", float("inf")),
        ("loss_floor_seconds", False),
    ],
)
def test_improvement_settings_require_finite_positive_thresholds(key, value):
    with pytest.raises(ValueError, match="improvements"):
        Improvements(**{key: value})


def test_improvement_settings_load_partial_overrides_and_reload(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n[improvements]\nminimum_events = 5\n')
    provider = CachedConfigProvider(load_defaults(), path=path)
    assert provider().improvements.minimum_events == 5
    assert provider().improvements.baseline_buckets == 7
    path.write_text('repository = "/checkout"\n[improvements]\nminimum_events = 10\n')
    assert provider().improvements.minimum_events == 10


def test_update_repository_controls_auto_update_default(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n')
    loaded = load_config(path, create=False)
    assert loaded.update.repository is None
    assert loaded.auto_update is False

    path.write_text('repository = "/checkout"\n[update]\nrepository = "example/cobox"\n')
    loaded = load_config(path, create=False)
    assert loaded.update.repository == "example/cobox"
    assert loaded.auto_update is True

    path.write_text(
        'repository = "/checkout"\nauto_update = false\n[update]\nrepository = "example/cobox"\n'
    )
    loaded = load_config(path, create=False)
    assert loaded.update.repository == "example/cobox"
    assert loaded.auto_update is False

    for bad in (
        '"not-a-repo"',
        '"https://github.com/a/b"',
        '"../repo"',
        '"owner/.."',
        '"owner/repo.git"',
        '""',
        "123",
    ):
        path.write_text(f'repository = "/checkout"\n[update]\nrepository = {bad}\n')
        with pytest.raises(ValueError, match="update.repository"):
            load_config(path, create=False)


def test_update_policy_channel_soak_and_keys_validation(tmp_path: Path) -> None:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

    from cobox.core.release_signing import encode_minisign_public_key

    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n')
    loaded = load_config(path, create=False)
    assert loaded.update.mode == "check"
    assert loaded.update.channel == "stable"
    assert loaded.update.soak_days == 3
    assert loaded.update.public_keys == ()
    assert loaded.update.url is None

    pub = Ed25519PrivateKey.generate().public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    key_b64 = encode_minisign_public_key(pub, b"\x01\x02\x03\x04\x05\x06\x07\x08")
    path.write_text(
        'repository = "/checkout"\n'
        "[update]\n"
        'repository = "Ascending-AI/cobox"\n'
        'mode = "auto"\n'
        'channel = "main"\n'
        "soak_days = 0\n"
        f'public_keys = ["{key_b64}"]\n'
        'url = "https://mirror.example.com/cobox"\n'
    )
    loaded = load_config(path, create=False)
    assert loaded.update.mode == "auto"
    assert loaded.update.channel == "main"
    assert loaded.update.soak_days == 0
    assert loaded.update.public_keys == (key_b64,)
    assert loaded.update.url == "https://mirror.example.com/cobox"

    for snippet, pattern in (
        ('mode = "bogus"', "update.mode.*next:"),
        ('channel = "nightly"', "update.channel.*next:"),
        ("soak_days = -1", "update.soak_days.*next:"),
        ("soak_days = true", "update.soak_days.*next:"),
        ('public_keys = "not-a-list"', "update.public_keys.*next:"),
        ('public_keys = ["not-valid-base64!!!"]', "malformed minisign public key"),
        ('url = "ftp://example.com"', "update.url.*next:"),
        ('url = "https://user:pass@example.com"', "update.url.*next:"),
        ("unknown_key = true", "update.unknown_key.*next:"),
    ):
        path.write_text(f'repository = "/checkout"\n[update]\n{snippet}\n')
        with pytest.raises(ValueError, match=pattern):
            load_config(path, create=False)


def test_cobox_update_defaults_to_stable_check_with_explicit_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fresh_home = tmp_path / "fresh-home"
    fresh_home.mkdir()
    monkeypatch.setenv("HOME", str(fresh_home))
    fresh_cfg = fresh_home / ".config/cobox/config.toml"
    fresh_cfg.parent.mkdir(parents=True)
    fresh_cfg.write_text('[update]\nrepository = "Ascending-AI/cobox"\n')
    loaded_fresh = load_config(fresh_cfg, create=False)
    assert loaded_fresh.update.channel == "stable"
    assert loaded_fresh.update.mode == "check"
    assert loaded_fresh.update.soak_days == 3

    fresh_cfg.write_text(
        '[update]\nrepository = "Ascending-AI/cobox"\nchannel = "main"\nmode = "auto"\n'
    )
    loaded_override = load_config(fresh_cfg, create=False)
    assert loaded_override.update.channel == "main"
    assert loaded_override.update.mode == "auto"


def test_improvements_adr0026_config_fields_and_validation(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text(
        """repository = "/checkout"
[improvements]
protected_datasets = ["corpus-prod", "audit-archive"]
protected_datasets_recorded_at = "2026-12-07T00:00:00Z"

[improvements.coverage_starts]
forced_rebuilds = "2026-11-01T00:00:00Z"
readiness_delay = "2026-11-15T00:00:00+00:00"
"""
    )
    loaded = load_config(path, create=False)
    assert loaded.improvements.protected_datasets == ("corpus-prod", "audit-archive")
    assert loaded.improvements.protected_datasets_recorded_at == "2026-12-07T00:00:00Z"
    assert loaded.improvements.coverage_starts == {
        "forced_rebuilds": "2026-11-01T00:00:00Z",
        "readiness_delay": "2026-11-15T00:00:00+00:00",
    }
    assert loaded.improvements.minimum_events == 3

    for bad, match in (
        ('protected_datasets = "corpus"', "protected_datasets"),
        ('protected_datasets = [""]', "protected_datasets"),
        ('protected_datasets = [" padded "]', "protected_datasets"),
        ('protected_datasets_recorded_at = "2026-12-07T00:00:00"', "timezone"),
        ('protected_datasets_recorded_at = "not-a-time"', "protected_datasets_recorded_at"),
        ('coverage_starts = { unknown_part = "2026-12-07T00:00:00Z" }', "coverage_starts"),
        ('coverage_starts = { forced_rebuilds = "2026-12-07T00:00:00" }', "timezone"),
    ):
        path.write_text(f'repository = "/checkout"\n[improvements]\n{bad}\n')
        with pytest.raises(ValueError, match=match):
            load_config(path, create=False)
