"""The version flag reports installation identity without a configured daemon."""

from __future__ import annotations

import os
import re
import socket
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize("config_state", ["absent", "unreadable"])
def test_version_without_config_or_daemon(tmp_path, config_state):
    config = tmp_path / "config.toml"
    if config_state == "unreadable":
        # A directory cannot be read as a config file, including by root.
        config.mkdir()
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COBOX_", "LISTEN_"))
        and key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
    }
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        result = subprocess.run(
            ["cobox", "--version"],
            env=env
            | {
                "COBOX_CONFIG": str(config),
                "COBOX_URL": f"http://127.0.0.1:{listener.getsockname()[1]}",
                # The checkout's cobox, not a cobox installed on the machine.
                "PATH": f"{Path(sys.executable).parent}:{env['PATH']}",
                "HOME": str(tmp_path / "home"),
                "XDG_CONFIG_HOME": str(tmp_path / "xdg-config"),
                "XDG_STATE_HOME": str(tmp_path / "xdg-state"),
                "XDG_RUNTIME_DIR": str(tmp_path / "runtime"),
                "XDG_DATA_HOME": str(tmp_path / "xdg-data"),
                "XDG_CACHE_HOME": str(tmp_path / "xdg-cache"),
                "COLUMNS": "20",
            },
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=15,
        )
        listener.setblocking(False)
        with pytest.raises(BlockingIOError):
            connection, _ = listener.accept()
            connection.close()
    assert result.returncode == 0, result.stderr
    assert re.fullmatch(r"cobox \S+ commit ([0-9a-f]{40}|unknown \(.+\))\n", result.stdout)
    assert result.stderr == ""
