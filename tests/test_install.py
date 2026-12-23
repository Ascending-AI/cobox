from __future__ import annotations

import fcntl
import json
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pytest
from conftest import config_defaults

from cobox.core import install, release
from cobox.core.config import Update, load_config
from cobox.core.db import MIGRATIONS
from cobox.core.ownership import lock_identity
from cobox.core.version import package_source, repository_source

TEST_REPOSITORY = "example/cobox"
SOURCE = repository_source(TEST_REPOSITORY)

# The real checks, kept before conftest's autouse fixture replaces them in each test.
MISSING_TOOLS = install.missing_tools
PREFLIGHT_FORK_TOOL = install.preflight_fork_tool
CHECK_SYSTEMD_USER = install.check_systemd_user
CHECK_LINGER = install.check_linger


def test_unit_runs_the_installed_interpreter_not_a_checkout() -> None:
    unit = install.unit_text("/opt/cobox-venv/bin/python")

    assert "ExecStart=/opt/cobox-venv/bin/python -P -m cobox serve\n" in unit
    assert "@PYTHON@" not in unit
    assert "WorkingDirectory=" not in unit


def test_gc_service_runs_gc_with_the_daemon_environment() -> None:
    daemon = install.unit_text("/opt/cobox-venv/bin/python")
    gc = install.unit_text("/opt/cobox-venv/bin/python", name="cobox-gc.service")

    assert "ExecStart=/opt/cobox-venv/bin/python -P -m cobox gc\n" in gc
    assert "--dry-run" not in gc
    assert "Type=oneshot\n" in gc
    assert "After=cobox.service\n" in gc
    daemon_path = next(
        line for line in daemon.splitlines() if line.startswith('Environment="PATH=')
    )
    assert f"{daemon_path}\n" in gc
    # Output goes to the journal: no StandardOutput/StandardError redirection.
    assert "StandardOutput" not in gc
    assert "StandardError" not in gc


def test_gc_timer_runs_daily_at_seven_amsterdam_and_catches_up() -> None:
    timer = install.unit_text(name="cobox-gc.timer")

    assert "OnCalendar=*-*-* 07:00:00 Europe/Amsterdam\n" in timer
    assert "Persistent=true\n" in timer
    assert "WantedBy=timers.target\n" in timer


def _record_systemctl(monkeypatch, stderr: str = "", failing: str | None = None):
    calls: list[list[str]] = []

    def run(argv, **_kwargs):
        calls.append(argv)
        failed = failing is not None and argv[-1] == failing
        return type("R", (), {"returncode": 1 if failed else 0, "stderr": stderr})()

    monkeypatch.setattr(install.shell, "run", run)
    return calls


def _make_release(data, revision):
    directory = data / "releases" / revision
    python = directory / ".venv/bin/python"
    python.parent.mkdir(parents=True)
    python.symlink_to(sys.executable)
    (directory / release.RELEASE_RECORD).write_text(
        json.dumps(
            {
                "origin": {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": revision}},
                "code_version": "test-code",
                "package": ".venv/lib/cobox",
            }
        )
    )
    return release.load_release(data, revision)


def test_install_migrates_the_tool_environment_and_restarts_once(config, tmp_path, monkeypatch):
    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True)
    tool = tmp_path / "tool" / "bin/cobox"
    tool.parent.mkdir(parents=True)
    tool.write_text("original tool")
    bin_dir = Path.home() / ".local/bin"
    bin_dir.mkdir(parents=True)
    (bin_dir / "cobox").symlink_to(tool)
    (directory / "cobox.service").write_text(f"ExecStart={tool}")
    (directory / "cobox.socket").write_text(install.unit_text(name="cobox.socket"))
    configured = replace(config, update=Update(repository=TEST_REPOSITORY))
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: configured)
    monkeypatch.setattr(install, "code_version", lambda: "test-code")
    revision = "a" * 40
    origin = {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": revision}}
    monkeypatch.setattr(install, "installation_origin", lambda: origin)
    calls = _record_systemctl(monkeypatch)

    def build(data, source):
        assert calls == []
        assert data == config.state_dir and source == origin
        assert not (data / "daemon-update.lock").exists()
        return _make_release(data, revision)

    monkeypatch.setattr(release, "build_release", build)
    trials = []

    def trial(client, expected, service):
        # The first move is a trial: nothing is confirmed before the daemon answers.
        assert not (config.state_dir / "releases.json").exists()
        assert (Path.home() / ".local/bin/cobox-repair").exists()
        trials.append((expected.revision, service))
        calls.append(["systemctl", "--user", "restart", service])

    monkeypatch.setattr("cobox.core.update.restart_and_wait", trial)
    enabled = install.install()

    assert trials == [(revision, "cobox.service")]
    assert release.current_revision(config.state_dir) == revision
    assert release.read_releases(config.state_dir) == release.Releases(revision)
    for name in install.UNITS:
        interpreter = str(config.state_dir / "current/.venv/bin/python")
        assert (directory / name).read_text() == install.unit_text(interpreter, name=name)
    assert enabled == ["cobox.socket", "cobox.service", "cobox-gc.timer", "cobox-update.timer"]
    assert calls == [
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "enable", "--now", "cobox.socket"],
        ["systemctl", "--user", "enable", "cobox.service"],
        ["systemctl", "--user", "restart", "cobox.service"],
        ["systemctl", "--user", "enable", "--now", "cobox-gc.timer"],
        ["systemctl", "--user", "enable", "--now", "cobox-update.timer"],
    ]
    assert tool.read_text() == "original tool"
    for launcher in ("cobox", "cobox-repair"):
        assert (bin_dir / launcher).readlink() == config.state_dir / launcher
        assert os.access(bin_dir / launcher, os.X_OK)


def test_install_without_update_repository_builds_release_without_update_timer(
    config, tmp_path, monkeypatch
):
    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True)
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: config)
    monkeypatch.setattr(install, "code_version", lambda: "test-code")
    revision = "a" * 40
    origin = {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": revision}}
    monkeypatch.setattr(install, "installation_origin", lambda: origin)
    monkeypatch.setattr(release, "build_release", lambda data, _: _make_release(data, revision))
    _record_systemctl(monkeypatch)

    enabled = install.install()

    assert enabled == ["cobox.socket", "cobox.service", "cobox-gc.timer"]
    assert not (directory / "cobox-update.timer").exists()
    assert not (directory / "cobox-update.service").exists()
    assert release.current_revision(config.state_dir) == revision
    for name in install.UNITS:
        assert "Ascending-AI" not in install.unit_text("/py", name=name)


def test_a_failed_first_trial_puts_the_previous_units_back(config, tmp_path, monkeypatch):
    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True)
    old_service = "ExecStart=/tool/bin/python -P -m cobox serve"
    (directory / "cobox.service").write_text(old_service)
    old_socket = install.unit_text(name="cobox.socket")
    (directory / "cobox.socket").write_text(old_socket)
    configured = replace(config, update=Update(repository=TEST_REPOSITORY))
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: configured)
    monkeypatch.setattr(install, "code_version", lambda: "test-code")
    revision = "a" * 40
    origin = {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": revision}}
    monkeypatch.setattr(install, "installation_origin", lambda: origin)
    calls = _record_systemctl(monkeypatch)
    monkeypatch.setattr(release, "build_release", lambda data, _: _make_release(data, revision))

    def unhealthy(client, expected, service):
        raise RuntimeError("daemon health check failed within the update deadline")

    monkeypatch.setattr("cobox.core.update.restart_and_wait", unhealthy)
    bin_dir = Path.home() / ".local/bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = tmp_path / "tool/bin/cobox"
    tool.parent.mkdir(parents=True)
    tool.write_text("tool")
    (bin_dir / "cobox").symlink_to(tool)
    with pytest.raises(RuntimeError, match="previous install's units and launchers are back"):
        install.install()

    assert (bin_dir / "cobox").readlink() == tool
    assert not (bin_dir / "cobox-repair").exists()

    assert (directory / "cobox.service").read_text() == old_service
    assert (directory / "cobox.socket").read_text() == old_socket
    assert not (directory / "cobox-gc.service").exists()
    assert not (config.state_dir / "current").exists()
    assert not (config.state_dir / "releases.json").exists()
    assert calls[-4:] == [
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "reset-failed", "cobox.service", "cobox.socket"],
        ["systemctl", "--user", "start", "cobox.socket"],
        ["systemctl", "--user", "restart", "cobox.service"],
    ]


def test_a_failure_before_the_first_trial_also_restores(config, tmp_path, monkeypatch):
    # A unit write or socket start can fail before the daemon is ever restarted.
    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True)
    old_service = "ExecStart=/tool/bin/python -P -m cobox serve"
    (directory / "cobox.service").write_text(old_service)
    configured = replace(config, update=Update(repository=TEST_REPOSITORY))
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: configured)
    monkeypatch.setattr(install, "code_version", lambda: "test-code")
    revision = "a" * 40
    origin = {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": revision}}
    monkeypatch.setattr(install, "installation_origin", lambda: origin)
    _record_systemctl(monkeypatch, failing="cobox.socket")
    monkeypatch.setattr(release, "build_release", lambda data, _: _make_release(data, revision))
    with pytest.raises(RuntimeError, match="previous install's units and launchers are back"):
        install.install()
    assert (directory / "cobox.service").read_text() == old_service
    assert not (directory / "cobox.socket").exists()
    assert not (config.state_dir / "current").exists()
    assert not (config.state_dir / "releases.json").exists()
    assert not (Path.home() / ".local/bin/cobox-repair").exists()


# A repair clears systemd's start limit and reopens the socket before restarting.
REPAIR_RESTART = [
    "--user reset-failed cobox.service cobox.socket",
    "--user start cobox.socket",
    "--user restart cobox.service",
]


@pytest.fixture
def repair(config, tmp_path, monkeypatch):
    data = config.state_dir
    previous, confirmed, trial = (_make_release(data, letter * 40) for letter in "abc")
    release.write_releases(data, release.Releases(confirmed.revision, previous.revision))
    release.point_current(data, confirmed)
    install._install_launchers(data)
    executable = Path.home() / ".local/bin/cobox-repair"
    log = tmp_path / "systemctl.log"
    bin_dir = tmp_path / "bin"
    _executable(bin_dir, "systemctl")
    (bin_dir / "systemctl").write_text('#!/bin/sh\nprintf "%s\n" "$*" >> "$TEST_LOG"\n')
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    monkeypatch.setenv("TEST_LOG", str(log))
    monkeypatch.delenv("COBOX_CONFIG", raising=False)
    monkeypatch.delenv("COBOX_URL", raising=False)

    def run():
        return subprocess.run([executable], capture_output=True, text=True, timeout=5)

    return data, previous, confirmed, trial, log, run


def test_repair_selects_previous_confirmed_release(repair):
    data, previous, confirmed, _, log, run = repair
    result = run()
    assert result.returncode == 0, result.stderr
    assert release.current_revision(data) == previous.revision
    assert release.read_releases(data) == release.Releases(
        previous.revision, failed=confirmed.revision
    )
    assert (data / "failed-update-revision").read_text().strip() == confirmed.revision
    assert log.read_text().splitlines() == REPAIR_RESTART


def test_repair_recovers_interrupted_trial(repair):
    data, previous, confirmed, trial, log, run = repair
    release.point_current(data, trial)
    result = run()
    assert result.returncode == 0, result.stderr
    assert release.current_revision(data) == confirmed.revision
    assert release.read_releases(data) == release.Releases(
        confirmed.revision, previous.revision, trial.revision
    )
    assert log.read_text().splitlines() == REPAIR_RESTART


def test_repair_records_nothing_when_the_restart_fails(repair):
    data, previous, confirmed, _, log, run = repair
    before = release.read_releases(data)
    (log.parent / "bin/systemctl").write_text(
        '#!/bin/sh\nprintf "%s\\n" "$*" >> "$TEST_LOG"\n'
        'case "$*" in *restart*) [ -e "$TEST_LOG.restarted" ] && exit 0; '
        ': > "$TEST_LOG.restarted"; exit 1;; esac\n'
    )
    result = run()
    assert result.returncode == 1 and "did not start" in result.stderr
    assert release.current_revision(data) == confirmed.revision
    assert release.read_releases(data) == before
    assert not (data / "failed-update-revision").exists()


def test_an_interrupted_repair_falls_back_to_confirmed(repair):
    # A repair stopped after switching to the previous release, which won't start.
    data, previous, confirmed, _, log, run = repair
    release.point_current(data, previous)
    (log.parent / "bin/systemctl").write_text(
        '#!/bin/sh\nprintf "%s\\n" "$*" >> "$TEST_LOG"\n'
        'case "$*" in *restart*) [ -e "$TEST_LOG.restarted" ] && exit 0; '
        ': > "$TEST_LOG.restarted"; exit 1;; esac\n'
    )
    result = run()
    assert result.returncode == 1
    assert release.current_revision(data) == confirmed.revision


@pytest.mark.parametrize("variable", ["COBOX_CONFIG", "COBOX_URL"])
def test_repair_refuses_a_selected_daemon_even_with_empty_value(repair, monkeypatch, variable):
    data, _, confirmed, _, log, run = repair
    monkeypatch.setenv(variable, "")
    result = run()
    assert result.returncode == 1
    assert "Unset COBOX_CONFIG and COBOX_URL" in result.stderr
    assert not log.exists()
    assert release.current_revision(data) == confirmed.revision


def test_repair_refuses_when_update_lock_is_held(repair):
    data, _, confirmed, _, log, run = repair
    with (data / "daemon-update.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = run()
    assert result.returncode == 1
    assert "holds the lock" in result.stderr
    assert not log.exists()
    assert release.current_revision(data) == confirmed.revision


def test_uninstall_disables_and_removes_every_unit(tmp_path: Path, monkeypatch, ledger) -> None:
    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True)
    for name in install.UNITS:
        (directory / name).write_text("unit")
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    calls = _record_systemctl(monkeypatch)

    install.uninstall()

    assert list(directory.iterdir()) == []
    assert calls == [
        ["systemctl", "--user", "disable", "--now", "cobox-update.timer"],
        ["systemctl", "--user", "disable", "--now", "cobox-gc.timer"],
        ["systemctl", "--user", "disable", "--now", "cobox.service"],
        ["systemctl", "--user", "disable", "--now", "cobox.socket"],
        ["systemctl", "--user", "daemon-reload"],
    ]


def test_uninstall_tolerates_an_install_without_the_timer(
    tmp_path: Path, monkeypatch, ledger
) -> None:
    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True)
    (directory / "cobox.service").write_text("unit")
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    _record_systemctl(
        monkeypatch,
        stderr="Failed to disable unit: Unit file cobox-gc.timer does not exist.",
        failing="cobox-gc.timer",
    )

    install.uninstall()

    assert list(directory.iterdir()) == []


def test_daemon_lock_contention_does_not_restart_service():
    unit = install.unit_text()
    assert "Restart=on-failure\n" in unit
    assert "RestartPreventExitStatus=73\n" in unit


def test_fresh_install_creates_config_and_succeeds_without_apps(tmp_path, monkeypatch, capsys):
    from cobox import cli
    from cobox.core import config

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    monkeypatch.delenv("COBOX_CONFIG", raising=False)
    calls = _record_systemctl(monkeypatch)

    assert cli.main(["install"]) == 0

    path = tmp_path / ".config/cobox/config.toml"
    assert path.read_text() == config.INITIAL_CONFIG
    assert capsys.readouterr().err == ""
    assert any(argv[:3] == ["systemctl", "--user", "daemon-reload"] for argv in calls)
    assert (tmp_path / ".local/state/cobox/cobox.db").exists()


def test_install_preserves_configured_repository(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n')
    monkeypatch.setenv("COBOX_CONFIG", str(path))
    _record_systemctl(monkeypatch)
    configured = load_config(path, create=False)

    install.install()

    assert load_config(path) == configured
    assert path.read_text() == 'repository = "/checkout"\n'


def test_socket_and_shutdown_unit_settings():
    config = replace(config_defaults(), bind="127.0.0.1:19877")
    socket = install.unit_text(name="cobox.socket", config=config)
    service = install.unit_text()
    assert "ListenStream=127.0.0.1:19877\n" in socket
    assert "Accept=no\n" in socket
    assert "Service=cobox.service\n" in socket
    assert "Requires=cobox.socket\n" in service
    assert "After=cobox.socket\n" in service
    assert "Type=notify\n" in service
    assert "KillMode=mixed\n" in service
    assert "TimeoutStopSec=40\n" in service
    assert "PartOf=" not in socket


def test_install_adopts_manually_bound_service_without_stopping_socket(
    config, tmp_path, monkeypatch
):
    directory = tmp_path / "user"
    directory.mkdir()
    (directory / "cobox.service").write_text("Type=simple")
    configured = replace(config, update=Update(repository=TEST_REPOSITORY))
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: configured)
    calls = _record_systemctl(monkeypatch)
    install.install()
    assert calls[0] == ["systemctl", "--user", "stop", "cobox.service"]
    assert ["systemctl", "--user", "stop", "cobox.socket"] not in calls
    assert (directory / "cobox.socket").exists()
    calls.clear()
    install.install()
    assert ["systemctl", "--user", "stop", "cobox.socket"] not in calls


def test_install_rebinds_socket_only_when_bind_changes(config, tmp_path, monkeypatch):
    directory = tmp_path / "user"
    directory.mkdir()
    (directory / "cobox.service").write_text(install.unit_text())
    (directory / "cobox.socket").write_text("ListenStream=127.0.0.1:19876")
    configured = replace(config, update=Update(repository=TEST_REPOSITORY))
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: configured)
    calls = _record_systemctl(monkeypatch)
    install.install()
    assert calls[:2] == [
        ["systemctl", "--user", "stop", "cobox.service"],
        ["systemctl", "--user", "stop", "cobox.socket"],
    ]


def test_update_timer_and_service():
    timer = install.unit_text(name="cobox-update.timer")
    service = install.unit_text("/opt/cobox/bin/python", name="cobox-update.service")
    assert "OnCalendar=hourly\n" in timer
    assert "RandomizedDelaySec=10min\n" in timer
    assert "Persistent=true\n" in timer
    assert "WantedBy=timers.target\n" in timer
    assert "Type=oneshot\n" in service
    assert "ExecStart=/opt/cobox/bin/python -P -m cobox update --json\n" in service
    assert "--dry-run" not in service
    assert "TimeoutStartSec=infinity\n" in service


def _isolated(config, tmp_path):
    return replace(config, state_dir=tmp_path / "isolated-state", daemon_id="s123")


def test_isolated_install_has_gc_but_no_update_units(config, tmp_path, monkeypatch) -> None:
    directory = tmp_path / "systemd/user"
    isolated = _isolated(config, tmp_path)
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: isolated)
    calls = _record_systemctl(monkeypatch)

    enabled = install.install()

    assert sorted(path.name for path in directory.iterdir()) == [
        "cobox-s123-gc.service",
        "cobox-s123-gc.timer",
        "cobox-s123.service",
        "cobox-s123.socket",
    ]
    assert enabled == ["cobox-s123.socket", "cobox-s123.service", "cobox-s123-gc.timer"]
    assert calls == [
        ["systemctl", "--user", "daemon-reload"],
        *(["systemctl", "--user", "enable", "--now", name] for name in enabled),
    ]


def test_isolated_reinstall_removes_an_earlier_update_timer(config, tmp_path, monkeypatch) -> None:
    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True)
    for name in ("cobox-s123-update.service", "cobox-s123-update.timer"):
        (directory / name).write_text("unit")
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: _isolated(config, tmp_path))
    calls = _record_systemctl(monkeypatch)

    install.install()

    assert not (directory / "cobox-s123-update.timer").exists()
    assert not (directory / "cobox-s123-update.service").exists()
    # Only the timer is stopped: an update already running finishes.
    assert calls[0] == ["systemctl", "--user", "disable", "--now", "cobox-s123-update.timer"]
    assert not any("cobox-s123-update.service" in call for call in calls)
    assert ["systemctl", "--user", "daemon-reload"] in calls


def test_install_cli_names_the_units_it_started(config, tmp_path, monkeypatch, capsys) -> None:
    from cobox import cli

    monkeypatch.setattr(install, "unit_dir", lambda: tmp_path / "user")
    _record_systemctl(monkeypatch)
    for daemon, expected in (
        (
            config,
            "cobox.socket, cobox.service and cobox-gc.timer installed and "
            "started; editable or noncanonical installs have no update timer\n",
        ),
        (
            _isolated(config, tmp_path),
            "cobox-s123.socket, cobox-s123.service and cobox-s123-gc.timer installed and "
            "started; only the box daemon installs the update timer\n",
        ),
    ):
        monkeypatch.setattr(install, "load_config", lambda daemon=daemon: daemon)
        assert cli.main(["install"]) == 0
        assert capsys.readouterr().out == expected


def _executable(directory: Path, name: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    tool = directory / name
    tool.write_text("#!/bin/sh\n")
    tool.chmod(tool.stat().st_mode | stat.S_IXUSR)


def test_unit_path_keeps_the_installers_lasting_directories_then_the_defaults(
    tmp_path, monkeypatch
):
    # pytest's directories live under /tmp, itself a session root by default.
    monkeypatch.setattr(install, "SESSION_ROOTS", ("/run/user",))
    toolchain = tmp_path / "toolchain/bin"
    toolchain.mkdir(parents=True)
    path = install.unit_path(
        os.pathsep.join(
            [
                str(toolchain),
                "/run/user/1000/fnm_multishells/123_456/bin",
                str(tmp_path / "missing"),
                "relative/bin",
                str(toolchain),
                "/usr/bin",
            ]
        )
    )
    entries = path.split(os.pathsep)
    assert entries[0] == str(toolchain) and entries.count(str(toolchain)) == 1
    assert not any("multishells" in entry or "missing" in entry for entry in entries)
    assert "relative/bin" not in entries
    assert entries[1] == "/usr/bin"
    assert entries[2:] == [
        str(Path(d).expanduser()) for d in install.DEFAULT_PATH if d != "/usr/bin"
    ]
    assert "/usr/local/sbin" in entries
    assert "/sbin" in entries


def test_sanitize_unit_path_filters_ephemeral_entries_and_keeps_durable_toolchains(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(install, "SESSION_ROOTS", ("/run/user",))
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    xdg_cache = tmp_path / "xdg-cache"
    monkeypatch.setenv("XDG_CACHE_HOME", str(xdg_cache))

    # Durable user toolchains, including a hand-made durable venv (VIRTUAL_ENV + pyvenv.cfg).
    durable_local = home / ".local/bin"
    durable_cargo = home / ".cargo/bin"
    durable_hirsel = home / ".hirsel/bin"
    durable_bun = home / ".bun/bin"
    durable_venv = tmp_path / "my-durable-venv"
    durable_venv_bin = durable_venv / "bin"
    (durable_venv).mkdir(parents=True)
    (durable_venv / "pyvenv.cfg").write_text("home = /usr/bin\n")
    monkeypatch.setenv("VIRTUAL_ENV", str(durable_venv))
    short_hex = tmp_path / "deadbeef/bin"
    nix_like = tmp_path / "0123456789abcdef0123456789abcdef-git-2.44/bin"
    bad_tag_dir = tmp_path / "not-a-cache/bin"
    bad_tag_dir.mkdir(parents=True)
    (bad_tag_dir.parent / "CACHEDIR.TAG").write_text("not a cachedir tag\n")
    for directory in (
        durable_local,
        durable_cargo,
        durable_hirsel,
        durable_bun,
        durable_venv_bin,
        short_hex,
        nix_like,
    ):
        directory.mkdir(parents=True, exist_ok=True)

    # 1. Cobox's own virtual environment (sys.prefix != sys.base_prefix).
    own_venv = tmp_path / "cobox-own-venv"
    own_venv_bin = own_venv / "bin"
    own_venv_bin.mkdir(parents=True)
    own_venv_link = tmp_path / "cobox-venv-link"
    own_venv_link.symlink_to(own_venv_bin)
    monkeypatch.setattr(install.sys, "prefix", str(own_venv))
    monkeypatch.setattr(install.sys, "base_prefix", "/usr")

    # 2. Cache directories: $XDG_CACHE_HOME, /var/cache, and ancestor CACHEDIR.TAG.
    xdg_uv_bin = xdg_cache / "uv/archive-v0/slot/bin"
    xdg_uv_bin.mkdir(parents=True)
    var_cache_bin = Path("/var/cache/uv/archive-v0/slot/bin")
    tagged_root = tmp_path / "custom-cache"
    tagged_bin = tagged_root / "nested/bin"
    tagged_bin.mkdir(parents=True)
    (tagged_root / "CACHEDIR.TAG").write_text(
        "Signature: 8a477f597d28d172789f06886806bc55\n# Created by test.\n"
    )

    # 3. node_modules path component.
    node_bin = tmp_path / "repo/node_modules/.bin"
    node_bin.mkdir(parents=True)

    # 4. 32+ character hex component (lowercase 32 and uppercase 64).
    hex32_bin = tmp_path / ("a" * 32) / "bin"
    hex64_bin = tmp_path / ("0123456789ABCDEF" * 4) / "bin"
    hex32_bin.mkdir(parents=True)
    hex64_bin.mkdir(parents=True)

    raw_path = os.pathsep.join(
        [
            str(own_venv_bin),
            str(own_venv_link),
            str(xdg_uv_bin),
            str(var_cache_bin),
            str(tagged_bin),
            str(node_bin),
            str(hex32_bin),
            str(hex64_bin),
            str(node_bin),  # duplicate ephemeral entry must be deduplicated in dropped
            str(durable_local),
            str(durable_cargo),
            str(durable_hirsel),
            str(durable_bun),
            str(durable_venv_bin),
            str(short_hex),
            str(nix_like),
            str(bad_tag_dir),
        ]
    )

    cleaned, dropped = install.sanitize_unit_path(raw_path)
    entries = cleaned.split(os.pathsep)

    assert dropped == [
        str(own_venv_bin),
        str(own_venv_link),
        str(xdg_uv_bin),
        str(var_cache_bin),
        str(tagged_bin),
        str(node_bin),
        str(hex32_bin),
        str(hex64_bin),
    ]
    for omitted in dropped:
        assert omitted not in entries
    for kept in (
        durable_local,
        durable_cargo,
        durable_hirsel,
        durable_bun,
        durable_venv_bin,
        short_hex,
        nix_like,
        bad_tag_dir,
    ):
        assert str(kept) in entries
    assert "/usr/local/sbin" in entries
    assert "/sbin" in entries
    assert install.unit_path(raw_path) == cleaned


def test_sanitize_unit_path_xdg_cache_fallback_and_system_python(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(install, "SESSION_ROOTS", ("/run/user",))
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    # Relative XDG_CACHE_HOME must fall back to ~/.cache.
    monkeypatch.setenv("XDG_CACHE_HOME", "relative/cache")
    default_cache_bin = home / ".cache/uv/bin"
    default_cache_bin.mkdir(parents=True)

    # When sys.prefix == sys.base_prefix, cobox is not in a venv; do not drop prefix dirs.
    system_prefix = tmp_path / "sysroot"
    system_bin = system_prefix / "bin"
    system_bin.mkdir(parents=True)
    monkeypatch.setattr(install.sys, "prefix", str(system_prefix))
    monkeypatch.setattr(install.sys, "base_prefix", str(system_prefix))

    cleaned, dropped = install.sanitize_unit_path(
        os.pathsep.join([str(default_cache_bin), str(system_bin)])
    )
    entries = cleaned.split(os.pathsep)
    assert dropped == [str(default_cache_bin)]
    assert str(default_cache_bin) not in entries
    assert str(system_bin) in entries


def test_install_reports_omitted_ephemeral_path_entries_on_stderr(
    config, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    from cobox import cli

    monkeypatch.setattr(install, "SESSION_ROOTS", ("/run/user",))
    directory = tmp_path / "systemd/user"
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: config)
    _record_systemctl(monkeypatch)

    durable = tmp_path / "durable/bin"
    durable.mkdir(parents=True)
    ephemeral = tmp_path / "app/node_modules/.bin"
    ephemeral.mkdir(parents=True)
    monkeypatch.setenv("PATH", os.pathsep.join([str(ephemeral), str(durable), "/usr/bin"]))

    assert cli.main(["install"]) == 0
    captured = capsys.readouterr()
    assert captured.out == (
        "cobox.socket, cobox.service and cobox-gc.timer installed and started; "
        "editable or noncanonical installs have no update timer\n"
    )
    assert f"omitted ephemeral PATH entries: {ephemeral}" in captured.err
    service = (directory / "cobox.service").read_text()
    path_line = next(line for line in service.splitlines() if line.startswith('Environment="PATH='))
    assert str(durable) in path_line
    assert str(ephemeral) not in path_line
    assert "/usr/local/sbin" in path_line and "/sbin" in path_line


def test_sanitize_unit_path_keeps_durable_uv_venv_and_survives_fs_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(install, "SESSION_ROOTS", ("/run/user",))
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(install.sys, "prefix", "/usr")
    monkeypatch.setattr(install.sys, "base_prefix", "/usr")

    # 1. Durable uv venv: CACHEDIR.TAG sits beside pyvenv.cfg -> must be kept.
    uv_venv = tmp_path / "tools-venv"
    uv_venv_bin = uv_venv / "bin"
    uv_venv_bin.mkdir(parents=True)
    (uv_venv / "pyvenv.cfg").write_text("home = /usr/bin\n")
    (uv_venv / "CACHEDIR.TAG").write_text(
        "Signature: 8a477f597d28d172789f06886806bc55\n# Created by uv.\n"
    )

    # 2. Symlink pointing into node_modules or a 32-hex slot -> must be dropped.
    node_target = tmp_path / "proj/node_modules/.bin"
    node_target.mkdir(parents=True)
    node_link = tmp_path / "stable-node-link"
    node_link.symlink_to(node_target)
    hex_target = tmp_path / ("f" * 32) / "bin"
    hex_target.mkdir(parents=True)
    hex_link = tmp_path / "stable-hex-link"
    hex_link.symlink_to(hex_target)

    # 3. Symlink loop on PATH and unreadable XDG_CACHE_HOME parent -> must not crash.
    loop_a = tmp_path / "loop_a"
    loop_b = tmp_path / "loop_b"
    loop_a.symlink_to(loop_b)
    loop_b.symlink_to(loop_a)

    locked_parent = tmp_path / "locked"
    locked_parent.mkdir()
    locked_cache = locked_parent / "cache"
    locked_cache.mkdir()
    monkeypatch.setenv("XDG_CACHE_HOME", str(locked_cache))
    locked_parent.chmod(0o000)
    try:
        cleaned, dropped = install.sanitize_unit_path(
            os.pathsep.join([str(uv_venv_bin), str(node_link), str(hex_link), str(loop_a)])
        )
    finally:
        locked_parent.chmod(0o755)

    entries = cleaned.split(os.pathsep)
    assert str(uv_venv_bin) in entries
    assert str(uv_venv_bin) not in dropped
    assert str(node_link) in dropped
    assert str(hex_link) in dropped
    assert str(loop_a) not in entries


def test_install_refusal_mentions_omitted_ephemeral_path_when_tool_was_dropped(
    config, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(install, "SESSION_ROOTS", ("/run/user",))
    monkeypatch.setattr(install, "missing_tools", MISSING_TOOLS)
    monkeypatch.setattr(install, "unit_dir", lambda: tmp_path / "systemd/user")
    _record_systemctl(monkeypatch)
    ephemeral_bin = tmp_path / "proj/node_modules/.bin"
    _executable(ephemeral_bin, "custom-fork")
    custom_cfg = replace(config, fork_tool="custom-fork")
    monkeypatch.setattr(install, "load_config", lambda: custom_cfg)
    monkeypatch.setenv("PATH", os.pathsep.join([str(ephemeral_bin), "/usr/bin"]))

    with pytest.raises(RuntimeError) as exc_info:
        install.install()
    message = str(exc_info.value)
    assert f"omitted ephemeral PATH entries: {ephemeral_bin}" in message
    assert "durable PATH directory" in message


def test_units_run_with_the_path_recorded_at_install() -> None:
    for name in ("cobox.service", "cobox-gc.service", "cobox-update.service"):
        unit = install.unit_text("/py", name=name, path="/opt/rust/bin:/usr/bin")
        assert 'Environment="PATH=/opt/rust/bin:/usr/bin"\n' in unit


@pytest.mark.parametrize(
    ("fork_tool", "tools", "missing"),
    [
        # Built-in git-worktree checks only git (never an external fork tool, rustc, or direnv).
        ("git-worktree", ["git"], []),
        ("git-worktree", [], ["git"]),
        ("forktool", ["forktool"], []),
        ("forktool", ["git"], ["forktool"]),
        ("custom-forker", ["custom-forker"], []),
        ("custom-forker", [], ["custom-forker"]),
    ],
)
def test_missing_tools_checks_configured_fork_backend(
    config, tmp_path, fork_tool, tools, missing
) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    for tool in tools:
        _executable(bin_dir, tool)
    repository = tmp_path / "app"
    repository.mkdir()
    assert (
        MISSING_TOOLS(str(bin_dir), replace(config, fork_tool=fork_tool, repository=repository))
        == missing
    )


def test_preflight_fork_tool_runs_when_advertised_in_help(config, tmp_path) -> None:
    bin_dir = tmp_path / "bin"
    repo_a = tmp_path / "app-a"
    repo_b = tmp_path / "app-b"
    repo_a.mkdir()
    repo_b.mkdir()
    log = tmp_path / "preflight.log"
    _executable(bin_dir, "my-forker")
    tool = bin_dir / "my-forker"
    tool.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        f"log = {str(log)!r}\n"
        "if sys.argv[1:] == ['help']:\n"
        "    print('fork --stamp TEXT; ls --json; rm; preflight')\n"
        "    sys.exit(0)\n"
        "if sys.argv[1:2] == ['preflight']:\n"
        "    open(log, 'w').write(json.dumps({'argv': sys.argv[1:], 'path': os.environ['PATH']}))\n"
        "    if os.path.exists(log + '.fail'):\n"
        "        print('missing tool dependency', file=sys.stderr)\n"
        "        sys.exit(1)\n"
        "    sys.exit(0)\n"
        "sys.exit(2)\n"
    )
    tool.chmod(0o755)
    from cobox.core.config import App

    cfg = replace(
        config,
        fork_tool="my-forker",
        repository=None,
        apps={"a": App("a", repo_a), "b": App("b", repo_b)},
    )
    assert PREFLIGHT_FORK_TOOL(str(bin_dir), cfg) is None
    recorded = json.loads(log.read_text())
    assert recorded["argv"] == ["preflight", "--repo", str(repo_a), "--repo", str(repo_b)]
    assert recorded["path"] == str(bin_dir)

    Path(str(log) + ".fail").touch()
    assert PREFLIGHT_FORK_TOOL(str(bin_dir), cfg) == "missing tool dependency"


def test_preflight_fork_tool_skips_when_builtin_or_not_advertised(config, tmp_path) -> None:
    bin_dir = tmp_path / "bin"
    _executable(bin_dir, "simple-forker")
    tool = bin_dir / "simple-forker"
    tool.write_text(
        "#!/bin/sh\n"
        '[ "$1" = help ] && { echo "fork --stamp TEXT; ls --json; rm"; exit 0; }\n'
        "echo should-not-be-called >&2; exit 99\n"
    )
    tool.chmod(0o755)
    assert PREFLIGHT_FORK_TOOL(str(bin_dir), replace(config, fork_tool="git-worktree")) is None
    assert PREFLIGHT_FORK_TOOL(str(bin_dir), replace(config, fork_tool="simple-forker")) is None


def test_install_refuses_before_any_effect_when_fork_tool_cannot_fork(
    config, tmp_path: Path, monkeypatch
) -> None:
    directory = tmp_path / "systemd/user"
    configured = replace(config, update=Update(repository=TEST_REPOSITORY))
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: configured)
    monkeypatch.setattr(install, "missing_tools", lambda path, config: ["git"])
    monkeypatch.setattr(install, "migrate", lambda *_: pytest.fail("migrated"))
    calls = _record_systemctl(monkeypatch)
    with pytest.raises(
        RuntimeError, match="missing git on the PATH.*next: put the directory of each"
    ):
        install.install()
    assert calls == [] and not directory.exists()

    monkeypatch.setattr(install, "missing_tools", lambda path, config: [])
    monkeypatch.setattr(install, "preflight_fork_tool", lambda path, config: "custom check failed")
    with pytest.raises(
        RuntimeError, match="preflight failed.*custom check failed.*next: fix the preflight issue"
    ):
        install.install()
    assert calls == [] and not directory.exists()


def _make_schema_release(
    data: Path,
    revision: str,
    *,
    code_version: str = "test-code",
    drop_last_migrations: int = 0,
    extra_floor: int | None = None,
) -> release.Release:
    directory = data / "releases" / revision
    package = directory / ".venv/lib/cobox"
    package.mkdir(parents=True)
    python = directory / ".venv/bin/python"
    python.parent.mkdir()
    python.symlink_to(sys.executable)
    migrations = package / "migrations"
    shutil.copytree(package_source() / "migrations", migrations)
    if drop_last_migrations:
        sql_files = sorted(migrations.glob("*.sql"))
        cutoff = len(sql_files) - drop_last_migrations
        for path in sql_files[cutoff:]:
            path.unlink()
        compat = migrations / "compat.toml"
        compat.write_text(compat.read_text().split(f"[{cutoff + 1:04}]", 1)[0])
    if extra_floor is not None:
        next_step = len(MIGRATIONS) + 1
        (migrations / f"{next_step:04}_extra.sql").write_text("CREATE TABLE one_way_extra(v TEXT);")
        with (migrations / "compat.toml").open("a") as out:
            out.write(f"\n[{next_step:04}]\nminimum_reader_version = {extra_floor}\n")
    (directory / release.RELEASE_RECORD).write_text(
        json.dumps(
            {
                "origin": {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": revision}},
                "code_version": code_version,
                "package": str(package.relative_to(directory)),
            }
        )
    )
    return release.load_release(data, revision)


def _setup_one_way_env(
    config,
    ledger,
    tmp_path: Path,
    monkeypatch,
    *,
    compatible: bool = False,
    units_output: str = "",
    units_after_stop: str | None = None,
):
    data = config.state_dir
    lock_identity(config, ledger.database)
    old_rev, prev_rev, new_rev = "a" * 40, "0" * 40, "b" * 40
    # Old release knows schema N-1; new release knows N with floor N (incompatible with N-1),
    # or when compatible=True both know N and floor <= N.
    old = _make_schema_release(
        data,
        old_rev,
        code_version="old-code",
        drop_last_migrations=0,
    )
    _make_schema_release(data, prev_rev, code_version="prev-code")
    if compatible:
        new = _make_schema_release(data, new_rev, code_version="new-code")
    else:
        new = _make_schema_release(
            data, new_rev, code_version="new-code", extra_floor=len(MIGRATIONS) + 1
        )
    release.point_current(data, old)
    release.write_releases(data, release.Releases(old_rev, previous=prev_rev, failed=new_rev))
    (data / "failed-update-revision").write_text(new_rev + "\n")

    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "cobox.service").write_text(
        install.unit_text(str(data / "current/.venv/bin/python"))
    )
    (directory / "cobox.socket").write_text(install.unit_text(name="cobox.socket"))
    configured = replace(config, update=Update(repository=TEST_REPOSITORY))
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: configured)
    monkeypatch.setattr(install, "code_version", lambda: "new-code")
    origin = {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": new_rev}}
    monkeypatch.setattr(install, "installation_origin", lambda: origin)
    monkeypatch.setattr(release, "build_release", lambda _d, _o: new)

    calls: list[list[str]] = []
    state = {"stopped": False, "units": units_output, "units_after_stop": units_after_stop}

    def run(argv, **_kwargs):
        calls.append(argv)
        if argv[:3] == ["systemctl", "--user", "stop"] and "cobox.service" in argv:
            state["stopped"] = True
        if argv[:3] == ["systemctl", "--user", "list-units"]:
            out = (
                state["units_after_stop"]
                if state["stopped"] and state["units_after_stop"] is not None
                else state["units"]
            )
            return subprocess.CompletedProcess(argv, 0, out, "")
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(install.shell, "run", run)
    return data, old, new, configured, calls, state


def test_install_without_flag_still_refuses_incompatible_migration(
    config, ledger, tmp_path, monkeypatch
):
    data, old, new, _, calls, _ = _setup_one_way_env(config, ledger, tmp_path, monkeypatch)
    with pytest.raises(
        release.IncompatibleRelease,
        match=(
            rf"minimum_reader_version {len(MIGRATIONS) + 1}.*"
            rf"cobox install --allow-incompatible-migration"
        ),
    ):
        install.install()
    assert release.current_revision(data) == old.revision
    assert release.read_releases(data).confirmed == old.revision
    assert not (data / "backups").exists()
    assert calls == []


def test_one_way_install_succeeds_with_backup_retired_previous_and_event(
    config, ledger, tmp_path, monkeypatch, capsys
):
    from cobox import cli

    data, old, new, _, calls, _ = _setup_one_way_env(config, ledger, tmp_path, monkeypatch)
    migrated = []
    real_migrate = install.migrate

    def record_migrate(path):
        # Both socket and service must be stopped BEFORE backup & migration so no client
        # can socket-activate the old daemon mid-migration.
        assert ["systemctl", "--user", "stop", "cobox.socket", "cobox.service"] in calls
        assert release.current_revision(data) == old.revision
        assert list((data / "backups").glob("*.bak"))
        migrated.append(path)
        real_migrate(path)

    ready_checks = []
    monkeypatch.setattr(install, "migrate", record_migrate)
    monkeypatch.setattr(
        "cobox.core.update.wait_until_ready",
        lambda _client, expected: ready_checks.append(expected.revision),
    )

    assert cli.main(["install", "--allow-incompatible-migration"]) == 0
    assert "installed and started" in capsys.readouterr().out
    assert migrated == [config.database_path]
    assert ready_checks == [new.revision]
    assert release.current_revision(data) == new.revision
    assert release.read_releases(data) == release.Releases(new.revision, previous=None, failed=None)
    assert not (data / "failed-update-revision").exists()
    assert not (data / release.ONE_WAY_MARKER).exists()

    pattern = f"{config.database_path.name}.pre-{old.revision[:7]}-to-{new.revision[:7]}-*.bak"
    backups = list((data / "backups").glob(pattern))
    assert len(backups) == 1
    backup = backups[0]
    assert stat.S_IMODE(backup.stat().st_mode) == 0o600
    with closing(sqlite3.connect(backup)) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        owner_row = conn.execute("SELECT daemon_id FROM daemon_identity WHERE id=1").fetchone()
        assert owner_row == ("box",)

    events = ledger.list_events()
    assert events[0].kind == "cobox.update"
    payload = json.loads(events[0].message)
    assert payload["outcome"] == "updated"
    assert payload["one_way"] is True
    assert payload["from_revision"] == old.revision
    assert payload["to_revision"] == new.revision
    assert payload["reader_floor"] == len(MIGRATIONS) + 1
    assert payload["backup_path"] == str(backup)

    # Both socket and service were stopped before migration, and service was brought back
    # with `restart` (never `start`, which would be a no-op if already active).
    stop_idx = calls.index(["systemctl", "--user", "stop", "cobox.socket", "cobox.service"])
    start_socket_idx = calls.index(["systemctl", "--user", "start", "cobox.socket"])
    restart_service_idx = calls.index(["systemctl", "--user", "restart", "cobox.service"])
    assert stop_idx < start_socket_idx < restart_service_idx
    assert ["systemctl", "--user", "start", "cobox.service"] not in calls

    # cobox-repair refuses cleanly now that the unreadable previous release is retired.
    monkeypatch.delenv("COBOX_CONFIG", raising=False)
    monkeypatch.delenv("COBOX_URL", raising=False)
    repaired = subprocess.run(
        [Path.home() / ".local/bin/cobox-repair"], capture_output=True, text=True, timeout=5
    )
    assert repaired.returncode == 1
    assert "no previous confirmed release" in repaired.stderr


def test_one_way_install_refuses_live_worker_on_confirmed_including_after_stop(
    config, ledger, tmp_path, monkeypatch
):
    data, old, _, _, calls, state = _setup_one_way_env(config, ledger, tmp_path, monkeypatch)
    uri = old.directory.as_uri()
    state["units"] = (
        f"cobox.service loaded active running cobox releases {uri}\n"
        f"cobox-job-active.service loaded active running cobox releases {uri}\n"
    )
    with pytest.raises(
        release.LiveReleaseConflict,
        match=r"cobox-job-active\.service.*cobox install --allow-incompatible-migration",
    ):
        install.install(allow_incompatible_migration=True)
    assert not (data / "backups").exists()
    assert ["systemctl", "--user", "stop", "cobox.socket", "cobox.service"] not in calls

    # Race-window case: worker spawns right before cobox.service stops.
    state["units"] = ""
    state["units_after_stop"] = (
        f"cobox-deploy-race.service loaded active running cobox releases {uri}\n"
    )
    with pytest.raises(release.LiveReleaseConflict, match=r"cobox-deploy-race\.service"):
        install.install(allow_incompatible_migration=True)
    assert release.current_revision(data) == old.revision
    # Confirmed socket and service are restarted cleanly since backup/migrate never ran.
    assert not (data / "backups").exists()
    assert ["systemctl", "--user", "start", "cobox.socket"] in calls
    assert ["systemctl", "--user", "restart", "cobox.service"] in calls
    assert not (data / release.ONE_WAY_MARKER).exists()


def test_one_way_install_migration_failure_restarts_confirmed_release(
    config, ledger, tmp_path, monkeypatch
):
    data, old, _, _, calls, _ = _setup_one_way_env(config, ledger, tmp_path, monkeypatch)
    # Set ledger schema/floor to match `old` so it remains readable when migrate() aborts.
    old_schema = release.release_schema(old)
    with ledger.database.transaction() as conn:
        conn.execute(
            "UPDATE schema_compatibility SET minimum_reader_version=? WHERE id=1", (old_schema,)
        )
        conn.execute(f"PRAGMA user_version = {old_schema}")

    before_releases = release.read_releases(data)

    def fail_migrate(_path):
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(install, "migrate", fail_migrate)

    with pytest.raises(RuntimeError, match=r"disk full.*still readable.*pre-upgrade backup is at"):
        install.install(allow_incompatible_migration=True)

    assert release.current_revision(data) == old.revision
    assert release.read_releases(data) == before_releases
    assert not (data / release.ONE_WAY_MARKER).exists()
    assert list((data / "backups").glob("*.bak"))
    assert ["systemctl", "--user", "start", "cobox.socket"] in calls
    assert ["systemctl", "--user", "restart", "cobox.service"] in calls


def test_one_way_install_health_failure_preserves_original_backup_across_retries(
    config, ledger, tmp_path, monkeypatch
):
    data, old, new, _, calls, _ = _setup_one_way_env(config, ledger, tmp_path, monkeypatch)

    def unhealthy(_client, _expected):
        raise RuntimeError("daemon health check failed within the update deadline")

    monkeypatch.setattr("cobox.core.update.wait_until_ready", unhealthy)

    with pytest.raises(RuntimeError) as raised:
        install.install(allow_incompatible_migration=True)

    message = str(raised.value)
    assert "did not roll back" in message
    assert old.revision[:7] in message
    assert "pre-upgrade backup is at" in message
    assert (
        f"{config.database_path.name}-wal" in message
        and f"{config.database_path.name}-shm" in message
    )
    assert "journalctl --user -u cobox.service" in message
    assert release.current_revision(data) == new.revision
    assert release.read_releases(data) == release.Releases(
        old.revision, previous=None, failed=new.revision
    )
    assert (data / "failed-update-revision").read_text().strip() == new.revision
    marker_path = data / release.ONE_WAY_MARKER
    original_marker = json.loads(marker_path.read_text())
    original_backup = Path(original_marker["backup_path"])
    assert original_backup.is_file()
    assert list((data / "backups").glob("*.bak")) == [original_backup]

    # cobox-repair refuses a doomed rollback across the one-way floor.
    monkeypatch.delenv("COBOX_CONFIG", raising=False)
    monkeypatch.delenv("COBOX_URL", raising=False)
    repaired = subprocess.run(
        [Path.home() / ".local/bin/cobox-repair"], capture_output=True, text=True, timeout=5
    )
    assert repaired.returncode == 1
    assert "one-way schema upgrade" in repaired.stderr
    assert release.current_revision(data) == new.revision

    # Plain cobox install refuses without the flag.
    with pytest.raises(RuntimeError, match="one-way cobox upgrade did not complete"):
        install.install()

    # Retrying with the flag when health STILL fails MUST preserve the original
    # pre-migration backup in one-way-upgrade.json and never take a bogus migrated backup.
    with pytest.raises(RuntimeError) as retry_raised:
        install.install(allow_incompatible_migration=True)
    assert str(original_backup) in str(retry_raised.value)
    assert json.loads(marker_path.read_text())["backup_path"] == str(original_backup)
    assert json.loads(marker_path.read_text())["from_revision"] == old.revision
    assert list((data / "backups").glob("*.bak")) == [original_backup]

    # Retrying once healthy completes cleanly, logs original backup, and clears markers.
    monkeypatch.setattr("cobox.core.update.wait_until_ready", lambda _c, _e: None)
    install.install(allow_incompatible_migration=True)
    assert release.read_releases(data) == release.Releases(new.revision, previous=None, failed=None)
    assert not marker_path.exists()
    assert not (data / "failed-update-revision").exists()
    event = ledger.list_events()[0]
    assert event.kind == "cobox.update"
    assert json.loads(event.message)["backup_path"] == str(original_backup)


def test_one_way_flag_on_compatible_upgrade_uses_normal_trial_and_keeps_previous(
    config, ledger, tmp_path, monkeypatch
):
    data, old, new, _, _, _ = _setup_one_way_env(
        config, ledger, tmp_path, monkeypatch, compatible=True
    )
    trials = []

    def fake_trial(cfg, client, result, service, record, candidate):
        trials.append((record.confirmed, candidate.revision))
        release.point_current(data, candidate)
        release.write_releases(
            data, release.Releases(candidate.revision, previous=record.confirmed)
        )
        return {**result, "outcome": "updated", "reason": "ok"}

    monkeypatch.setattr("cobox.core.update._trial", fake_trial)

    install.install(allow_incompatible_migration=True)

    assert trials == [(old.revision, new.revision)]
    assert release.read_releases(data) == release.Releases(new.revision, previous=old.revision)
    assert not (data / "backups").exists()


def test_one_way_install_still_refuses_downgrade(config, ledger, tmp_path, monkeypatch):
    data, old, _, _, calls, _ = _setup_one_way_env(
        config, ledger, tmp_path, monkeypatch, compatible=True
    )
    # Candidate knows only schema N while the ledger is at N+1 with floor N+1.
    downgrade = _make_schema_release(data, "c" * 40, code_version="new-code")
    with ledger.database.transaction() as conn:
        conn.execute(
            "UPDATE schema_compatibility SET minimum_reader_version=? WHERE id=1",
            (len(MIGRATIONS) + 1,),
        )
        conn.execute(f"PRAGMA user_version = {len(MIGRATIONS) + 1}")
    monkeypatch.setattr(release, "build_release", lambda _d, _o: downgrade)
    monkeypatch.setattr(
        install,
        "installation_origin",
        lambda: {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": downgrade.revision}},
    )

    with pytest.raises(release.IncompatibleRelease, match="knows schema"):
        install.install(allow_incompatible_migration=True)

    assert release.current_revision(data) == old.revision
    assert not (data / "backups").exists()
    assert calls == []


def test_one_way_install_partial_migration_failure_does_not_restart_unreadable_confirmed(
    config, ledger, tmp_path, monkeypatch
):
    data, old, new, _, calls, _ = _setup_one_way_env(config, ledger, tmp_path, monkeypatch)

    def partial_fail(path):
        # Simulate step 1 committing a floor above `old`'s schema, then step 2 failing.
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute(
                "UPDATE schema_compatibility SET minimum_reader_version=? WHERE id=1",
                (len(MIGRATIONS) + 1,),
            )
            conn.execute(f"PRAGMA user_version = {len(MIGRATIONS) + 1}")
        raise sqlite3.OperationalError("step 2 failed")

    monkeypatch.setattr(install, "migrate", partial_fail)

    with pytest.raises(
        RuntimeError,
        match=(
            r"step 2 failed.*did not restart.*cannot read.*"
            rf"pre-upgrade backup is at.*{config.database_path.name}-wal.*"
            rf"{config.database_path.name}-shm"
        ),
    ):
        install.install(allow_incompatible_migration=True)

    assert ["systemctl", "--user", "restart", "cobox.service"] not in calls
    assert ["systemctl", "--user", "start", "cobox.service"] not in calls
    assert release.read_releases(data) == release.Releases(
        old.revision, previous=None, failed=new.revision
    )
    assert (data / "failed-update-revision").read_text().strip() == new.revision
    assert (data / release.ONE_WAY_MARKER).exists()
    assert list((data / "backups").glob("*.bak"))


def test_units_and_launchers_run_cobox_release(tmp_path: Path, monkeypatch):
    """Rendered units and launchers execute `python -P -m cobox` inside the release venv."""
    import shlex
    import sysconfig
    import venv

    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("COBOX_CONFIG", raising=False)

    data = home / ".local/state/cobox"
    rev = "b" * 40
    rel_dir = data / "releases" / rev
    venv_dir = rel_dir / ".venv"
    venv.EnvBuilder(symlinks=True, with_pip=False).create(venv_dir)

    rel_purelib = Path(sysconfig.get_path("purelib")).relative_to(sys.prefix)
    site_packages = venv_dir / rel_purelib
    cobox_pkg = site_packages / "cobox"
    cobox_pkg.mkdir(parents=True)
    (cobox_pkg / "__init__.py").write_text("")
    (cobox_pkg / "__main__.py").write_text(
        "import json, sys\nprint(json.dumps({'argv': sys.argv[1:]}))\n"
    )
    (rel_dir / release.RELEASE_RECORD).write_text(
        json.dumps(
            {
                "origin": {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": rev}},
                "code_version": "cobox-v1",
                "package": str(cobox_pkg.relative_to(rel_dir)),
            }
        )
    )
    rel = release.load_release(data, rev)
    release.point_current(data, rel)

    interpreter = str(data / "current/.venv/bin/python")
    for unit_name, expected_argv in (
        ("cobox.service", ["serve"]),
        ("cobox-gc.service", ["gc"]),
        ("cobox-update.service", ["update", "--json"]),
    ):
        rendered = install.unit_text(interpreter, name=unit_name)
        exec_line = next(
            line.removeprefix("ExecStart=")
            for line in rendered.splitlines()
            if line.startswith("ExecStart=")
        )
        result = subprocess.run(shlex.split(exec_line), capture_output=True, text=True, timeout=10)
        assert result.returncode == 0, f"{unit_name} failed: {result.stderr}"
        assert json.loads(result.stdout)["argv"] == expected_argv

    install._install_launchers(data)
    result = subprocess.run(
        [str(data / "cobox"), "--version"], capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 0, f"cobox launcher failed: {result.stderr}"
    assert json.loads(result.stdout) == {"argv": ["--version"]}


def test_install_fails_fast_on_non_linux_and_unavailable_systemd(tmp_path, monkeypatch):
    monkeypatch.setattr(install.sys, "platform", "darwin")
    with pytest.raises(RuntimeError, match=r"requires Linux.*next:"):
        install.install()
    monkeypatch.setattr(install.sys, "platform", "linux")

    # Missing systemctl on PATH fails fast with next:.
    empty_bin = tmp_path / "empty-bin"
    empty_bin.mkdir()
    with pytest.raises(RuntimeError, match=r"systemctl was not found.*next:"):
        CHECK_SYSTEMD_USER(str(empty_bin))

    # Failing `systemctl --user is-system-running` fails fast with next:.
    bad_bin = tmp_path / "bad-bin"
    bad_bin.mkdir()
    bad_ctl = bad_bin / "systemctl"
    bad_ctl.write_text("#!/bin/sh\necho 'Failed to connect to user scope bus' >&2\nexit 1\n")
    bad_ctl.chmod(0o755)
    with pytest.raises(RuntimeError, match=r"systemd --user is unavailable.*next:"):
        CHECK_SYSTEMD_USER(str(bad_bin))

    # Healthy `running` or `degraded` state passes.
    good_bin = tmp_path / "good-bin"
    good_bin.mkdir()
    good_ctl = good_bin / "systemctl"
    good_ctl.write_text("#!/bin/sh\necho degraded\nexit 1\n")
    good_ctl.chmod(0o755)
    CHECK_SYSTEMD_USER(str(good_bin))


def test_install_warns_when_linger_disabled_without_running_sudo(
    config, tmp_path, monkeypatch, capsys
):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    loginctl = bin_dir / "loginctl"
    invocations = tmp_path / "loginctl.log"
    loginctl.write_text(f"#!/bin/sh\nprintf '%s\\n' \"$*\" >> {str(invocations)!r}\necho no\n")
    loginctl.chmod(0o755)

    warning = CHECK_LINGER(str(bin_dir), user="alice")
    assert warning is not None
    assert "loginctl enable-linger alice" in warning
    assert invocations.read_text().strip() == "show-user alice -p Linger --value"

    # When wired into install(), prints warning to stderr and never touches sudo.
    directory = tmp_path / "systemd/user"
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: config)
    monkeypatch.setattr(install, "check_linger", lambda _p=None, *, user=None: warning)
    _record_systemctl(monkeypatch)
    install.install()
    assert "loginctl enable-linger alice" in capsys.readouterr().err


def test_install_and_uninstall_preserve_systemd_dropin_overrides(config, tmp_path, monkeypatch):
    directory = tmp_path / "systemd/user"
    dropin_dir = directory / "cobox.service.d"
    dropin_dir.mkdir(parents=True)
    override = dropin_dir / "override.conf"
    override.write_text("[Service]\nEnvironment=CUSTOM=1\n")

    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda **_kw: config)
    _record_systemctl(monkeypatch)

    install.install()
    assert override.read_text() == "[Service]\nEnvironment=CUSTOM=1\n"

    install.uninstall()
    assert override.read_text() == "[Service]\nEnvironment=CUSTOM=1\n"


def test_install_omits_update_timer_when_mode_is_off(config, tmp_path, monkeypatch):
    directory = tmp_path / "systemd/user"
    directory.mkdir(parents=True)
    configured = replace(
        config,
        update=Update(repository=TEST_REPOSITORY, mode="off"),
    )
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: configured)
    monkeypatch.setattr(install, "code_version", lambda: "test-code")
    revision = "a" * 40
    origin = {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": revision}}
    monkeypatch.setattr(install, "installation_origin", lambda: origin)
    monkeypatch.setattr(release, "build_release", lambda data, _: _make_release(data, revision))
    _record_systemctl(monkeypatch)

    enabled = install.install()
    assert not any("update" in unit for unit in enabled)
    assert not (directory / "cobox-update.timer").exists()


def test_install_cli_reports_unset_update_repo_and_doctor_next_hint(
    config, tmp_path, monkeypatch, capsys
) -> None:
    from cobox import cli

    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("COBOX_CONFIG", raising=False)
    directory = home / ".config/systemd/user"
    directory.mkdir(parents=True, exist_ok=True)
    box_cfg = replace(config, state_dir=home / ".local/state/cobox", daemon_id="box")
    monkeypatch.setattr(install, "unit_dir", lambda: directory)
    monkeypatch.setattr(install, "load_config", lambda: box_cfg)
    monkeypatch.setattr(install, "code_version", lambda: "test-code")
    revision = "a" * 40
    origin = {"url": SOURCE, "vcs_info": {"vcs": "git", "commit_id": revision}}
    monkeypatch.setattr(install, "installation_origin", lambda: origin)
    monkeypatch.setattr(
        release,
        "build_release",
        lambda data, _: (
            release.load_release(data, revision)
            if (data / "releases" / revision / release.RELEASE_RECORD).exists()
            else _make_release(data, revision)
        ),
    )
    _record_systemctl(monkeypatch)

    # 1. ~/.local/bin NOT on PATH (only sys.prefix/bin + /usr/bin) -> warns to add ~/.local/bin.
    monkeypatch.setenv("PATH", f"{Path(sys.prefix) / 'bin'}:/usr/bin")
    assert cli.main(["install"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2
    assert "[update].repository is unset" in lines[0]
    assert "editable or noncanonical" not in lines[0]
    assert lines[1] == (
        "next: ~/.local/bin/cobox doctor "
        '(add ~/.local/bin to PATH: export PATH="$HOME/.local/bin:$PATH")'
    )

    # 2. ~/.local/bin IS on PATH (unshadowed, excluding sys.prefix/bin) -> `next: cobox doctor`.
    local_bin = home / ".local/bin"
    monkeypatch.setenv("PATH", f"{Path(sys.prefix) / 'bin'}:{local_bin}:/usr/bin")
    assert cli.main(["install"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[1] == "next: cobox doctor"

    # 3. Another `cobox` shadows ~/.local/bin/cobox earlier on PATH -> warns with ~/.local/bin path.
    shadow_bin = tmp_path / "shadow-bin"
    _executable(shadow_bin, "cobox")
    monkeypatch.setenv("PATH", f"{shadow_bin}:{local_bin}:/usr/bin")
    assert cli.main(["install"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[1] == (
        "next: ~/.local/bin/cobox doctor "
        '(add ~/.local/bin to PATH: export PATH="$HOME/.local/bin:$PATH")'
    )

    # 4. [update].mode = "off" explains mode is off instead of editable/noncanonical.
    off_cfg = replace(box_cfg, update=Update(repository=TEST_REPOSITORY, mode="off"))
    monkeypatch.setattr(install, "load_config", lambda: off_cfg)
    assert cli.main(["install"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert '[update].mode is "off"' in lines[0]
    assert "editable or noncanonical" not in lines[0]

    # 5. Local file:// Git origin reports editable/noncanonical rather than unset repository.
    file_origin = {
        "url": "file:///tmp/local-cobox",
        "vcs_info": {"vcs": "git", "commit_id": revision},
    }
    monkeypatch.setattr(install, "load_config", lambda: box_cfg)
    monkeypatch.setattr(install, "installation_origin", lambda: file_origin)
    assert cli.main(["install"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "editable or noncanonical installs have no update timer" in lines[0]
    assert "[update].repository is unset" not in lines[0]

    # 6. Custom COBOX_CONFIG is preserved in both post-install `next:` hint variants.
    custom_cfg = tmp_path / "custom config" / "cobox.toml"
    monkeypatch.setenv("COBOX_CONFIG", str(custom_cfg))
    monkeypatch.setattr(install, "installation_origin", lambda: origin)
    monkeypatch.setenv("PATH", f"{Path(sys.prefix) / 'bin'}:{local_bin}:/usr/bin")
    assert cli.main(["install"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[1] == f"next: cobox doctor --config '{custom_cfg}'"

    monkeypatch.setenv("PATH", f"{Path(sys.prefix) / 'bin'}:/usr/bin")
    assert cli.main(["install"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[1] == (
        f"next: ~/.local/bin/cobox doctor --config '{custom_cfg}' "
        '(add ~/.local/bin to PATH: export PATH="$HOME/.local/bin:$PATH")'
    )
