"""The ledger migration runbook's helper must keep working against main's installer."""

from __future__ import annotations

import importlib.util
import socket
import sys
from pathlib import Path

import pytest

from cobox.core import install
from cobox.core.config import load_config

HELPER = Path(__file__).resolve().parents[1] / "runbooks/ledger-migrations/isolated.py"


@pytest.fixture
def scenario(tmp_path, monkeypatch):
    root = tmp_path / "cobox-migration-ab12cd"
    root.mkdir()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    monkeypatch.setenv("COBOX_MIGRATION_ROOT", str(root))
    monkeypatch.setenv("REPOSITORY", str(tmp_path / "app"))
    monkeypatch.setenv("PORT", str(port))
    for key in ("COBOX_MIGRATION_PAUSE", "COBOX_MIGRATION_TRACE"):
        monkeypatch.delenv(key, raising=False)
    # The helper rebinds installer globals as its own process would; restore them
    # before each run and after the test.
    names = ("UNITS", "ENABLED_UNITS", "installed_unit_name", "unit_text", "_systemctl")
    originals = {name: getattr(install, name) for name in names}
    for name, value in originals.items():
        monkeypatch.setattr(install, name, value)
    calls: list[list[str]] = []

    def run(argv, **_kwargs):
        calls.append(argv)
        return type("R", (), {"returncode": 0, "stderr": ""})()

    monkeypatch.setattr(install.shell, "run", run)

    def helper(*argv: str) -> None:
        for name, value in originals.items():
            setattr(install, name, value)
        monkeypatch.setattr(sys, "argv", [str(HELPER), *argv])
        spec = importlib.util.spec_from_file_location("ledger_migration_helper", HELPER)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.main()

    helper("configs")
    return root, port, calls, helper


def test_configs_share_one_isolated_daemon_id(scenario):
    root, port, _calls, _helper = scenario

    configs = {role: load_config(root / f"{role}.toml") for role in ("seed", "reader", "candidate")}

    assert len({config.require_daemon_id() for config in configs.values()}) == 1
    assert configs["seed"].state_dir == root / "seed-state"
    assert configs["reader"].state_dir == configs["candidate"].state_dir == root / "candidate-state"
    for config in configs.values():
        assert config.bind == f"127.0.0.1:{port}"
        assert not config.pressure_relief and not config.auto_update


def test_install_writes_and_starts_only_the_scenario_units(scenario, monkeypatch):
    root, port, calls, helper = scenario
    monkeypatch.setenv("COBOX_CONFIG", str(root / "seed.toml"))
    monkeypatch.setenv("COBOX_MIGRATION_UNIT", "cobox-migration-ab12cd-seed.service")
    daemon_id = load_config().require_daemon_id()

    helper("install")

    directory = install.unit_dir()
    assert sorted(path.name for path in directory.iterdir()) == [
        "cobox-migration-ab12cd-seed.service",
        "cobox-migration-ab12cd-seed.socket",
    ]
    service = (directory / "cobox-migration-ab12cd-seed.service").read_text()
    sock = (directory / "cobox-migration-ab12cd-seed.socket").read_text()
    assert "Requires=cobox-migration-ab12cd-seed.socket\n" in service
    assert f"ExecStart={sys.executable} -P {HELPER} serve\n" in service
    assert f"Environment=COBOX_DAEMON_ID={daemon_id}\n" in service
    assert f'Environment="COBOX_CONFIG={root / "seed.toml"}"\n' in service
    assert f'Environment="COBOX_MIGRATION_ROOT={root}"\n' in service
    assert f"ListenStream=127.0.0.1:{port}\n" in sock
    assert "Service=cobox-migration-ab12cd-seed.service\n" in sock
    for text in (service, sock):
        assert "cobox.socket" not in text and "cobox.service" not in text
    # Without the pause marker the scenario keeps the shipped start timeout.
    assert "TimeoutStartSec=infinity" not in service
    assert (root / "seed-state/cobox.db").exists()
    assert calls == [
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "enable", "--now", "cobox-migration-ab12cd-seed.socket"],
        ["systemctl", "--user", "enable", "--now", "cobox-migration-ab12cd-seed.service"],
    ]

    # A repeat install stops only the scenario service and keeps its socket open.
    calls.clear()
    helper("install")
    assert calls == [
        ["systemctl", "--user", "stop", "cobox-migration-ab12cd-seed.service"],
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "enable", "--now", "cobox-migration-ab12cd-seed.socket"],
        ["systemctl", "--user", "enable", "--now", "cobox-migration-ab12cd-seed.service"],
    ]


def test_unit_writes_the_scenario_units_without_starting_them(scenario, monkeypatch):
    root, _port, calls, helper = scenario
    monkeypatch.setenv("COBOX_CONFIG", str(root / "candidate.toml"))
    monkeypatch.setenv("COBOX_MIGRATION_UNIT", "cobox-migration-ab12cd-candidate.service")
    monkeypatch.setenv("COBOX_MIGRATION_PAUSE", str(root / "ddl-reached"))

    helper("unit")

    directory = install.unit_dir()
    service = (directory / "cobox-migration-ab12cd-candidate.service").read_text()
    assert (directory / "cobox-migration-ab12cd-candidate.socket").exists()
    assert f'Environment="COBOX_MIGRATION_PAUSE={root / "ddl-reached"}"\n' in service
    assert "TimeoutStartSec=infinity\n" in service
    assert calls == []
    assert not (root / "candidate-state/cobox.db").exists()


@pytest.mark.parametrize(
    "args",
    [
        ("stop", "cobox.service"),
        ("stop", "cobox.socket"),
        ("enable", "--now", "cobox.service"),
        ("restart", "cobox-migration-ab12cd-reader.service"),
    ],
)
def test_service_control_outside_the_scenario_is_refused(scenario, monkeypatch, args):
    root, _port, calls, helper = scenario
    monkeypatch.setenv("COBOX_CONFIG", str(root / "seed.toml"))
    monkeypatch.setenv("COBOX_MIGRATION_UNIT", "cobox-migration-ab12cd-seed.service")
    helper("unit")

    with pytest.raises(RuntimeError, match="outside the scenario"):
        install._systemctl(*args)
    assert calls == []


@pytest.mark.parametrize(
    "unit",
    [
        "cobox.service",
        "cobox-box.service",
        "cobox-migration-AB.service",
        "cobox-migration-x.socket",
    ],
)
def test_unit_names_outside_the_scenario_pattern_are_rejected(scenario, monkeypatch, unit):
    root, _port, calls, helper = scenario
    monkeypatch.setenv("COBOX_CONFIG", str(root / "seed.toml"))
    monkeypatch.setenv("COBOX_MIGRATION_UNIT", unit)

    with pytest.raises(AssertionError, match=unit):
        helper("install")
    assert not install.unit_dir().exists() or not any(install.unit_dir().iterdir())
    assert calls == []
