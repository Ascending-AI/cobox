from __future__ import annotations

import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from cobox import cli, daemon
from cobox.tower import jobs


def test_lock_excludes_second_holder_and_survives_waiter(tmp_path):
    path = tmp_path / "daemon.lock"
    with daemon.daemon_lock(test_lock_path=path):
        assert path.read_text().strip() == str(os.getpid())
        for _ in range(2):
            with (
                pytest.raises(daemon.DaemonLockError, match=f"holder PID {os.getpid()}"),
                daemon.daemon_lock(test_lock_path=path),
            ):
                pytest.fail("second lock acquired")
    with daemon.daemon_lock(test_lock_path=path):
        assert path.read_text().strip() == str(os.getpid())


def test_holder_pid_is_correct_before_pid_file_publication(tmp_path, monkeypatch):
    path = tmp_path / "daemon.lock"
    with daemon.daemon_lock(test_lock_path=path):
        stat = path.stat()
        device = f"{os.major(stat.st_dev):02x}:{os.minor(stat.st_dev):02x}"
        read_text = Path.read_text

        def read_lock_snapshot(file, *args, **kwargs):
            if file == Path("/proc/locks"):
                return (
                    f"1: FLOCK ADVISORY WRITE 99999999 {device}:{stat.st_ino + 1} 0 EOF\n"
                    f"2: FLOCK ADVISORY WRITE {os.getpid()} {device}:{stat.st_ino} 0 EOF\n"
                )
            return read_text(file, *args, **kwargs)

        # Keep the real flock and control the snapshot of the host-wide lock table.
        monkeypatch.setattr(Path, "read_text", read_lock_snapshot)
        # Simulate a contender in the interval between flock and PID write,
        # including a stale PID left by the previous process.
        for contents in ("", "99999999\n"):
            path.write_text(contents)
            with (
                pytest.raises(daemon.DaemonLockError, match=f"holder PID {os.getpid()}"),
                daemon.daemon_lock(test_lock_path=path),
            ):
                pytest.fail("second lock acquired")


def test_lock_released_on_process_exit(tmp_path):
    path = tmp_path / "daemon.lock"
    source = (
        "from pathlib import Path\n"
        "from cobox.daemon import daemon_lock\n"
        "import os\n"
        f"with daemon_lock(test_lock_path=Path({str(path)!r})):\n"
        "    os._exit(0)\n"
    )
    subprocess.run([sys.executable, "-c", source], check=True)
    with daemon.daemon_lock(test_lock_path=path):
        assert path.read_text().strip() == str(os.getpid())


def test_serve_holds_lock_and_refuses_another_state_dir(config, tmp_path, monkeypatch, capsys):
    path = tmp_path / "daemon.lock"
    other = replace(config, state_dir=tmp_path / "other-state")
    monkeypatch.setattr(daemon, "create_app", lambda *_args, **_kwargs: object())

    def run(self, *_args, **_kwargs):
        with pytest.raises(SystemExit) as error:
            daemon.serve(other, test_lock_path=path)
        assert error.value.code == 73
        assert not other.state_dir.exists()
        assert f"holder PID {os.getpid()}" in capsys.readouterr().err

    monkeypatch.setattr(daemon.CoboxServer, "run", run)
    daemon.serve(config, test_lock_path=path)
    with daemon.daemon_lock(test_lock_path=path):
        pass


def test_lock_released_on_serve_exception(config, tmp_path, monkeypatch):
    path = tmp_path / "daemon.lock"

    def fail(*_args, **_kwargs):
        raise RuntimeError("app failed")

    monkeypatch.setattr(daemon, "create_app", fail)
    with pytest.raises(RuntimeError, match="app failed"):
        daemon.serve(config, test_lock_path=path)
    with daemon.daemon_lock(test_lock_path=path):
        pass


def test_cli_install_and_worker_continue_with_lock_held(config, ledger, tmp_path, monkeypatch):
    path = tmp_path / "daemon.lock"
    monkeypatch.setattr(
        cli,
        "_client",
        lambda: httpx.Client(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(200, json=[], request=request)
            ),
            base_url="http://cobox",
        ),
    )
    installed = []
    monkeypatch.setattr(
        cli, "install", lambda: installed.append(True) or ["cobox.socket", "cobox.service"]
    )
    with daemon.daemon_lock(test_lock_path=path):
        assert cli.main(["ls", "--json"]) == 0
        assert cli.main(["install"]) == 0
        assert installed == [True]
        exit_path = tmp_path / "exit"
        # Exercise the actual cobox-job wrapper without systemd or a daemon.
        result = subprocess.run(
            [
                "/bin/sh",
                "-c",
                jobs.EXIT_WRAPPER,
                "cobox-job",
                str(exit_path),
                "/bin/sh",
                "-c",
                "exit 0",
            ],
            check=False,
        )
        assert result.returncode == 0
        assert exit_path.read_text().strip() == "0"


def test_lock_path_is_independent_of_config_and_environment(monkeypatch):
    before = daemon.daemon_lock_path()
    monkeypatch.setenv("COBOX_CONFIG", "/another/config.toml")
    monkeypatch.setenv("XDG_STATE_HOME", "/another/state")
    monkeypatch.setenv("XDG_RUNTIME_DIR", "/another/runtime")
    assert daemon.daemon_lock_path() == before
