"""Only the box daemon's install gets the update timer; isolated daemons keep GC."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

SYSTEMCTL = r"""#!/usr/bin/env python3
import json, os, sys
with open(os.environ["CONFORMANCE_SYSTEMCTL_LOG"], "a") as log:
    log.write(json.dumps(sys.argv[1:]) + "\n")
"""


def _cobox(tmp_path: Path, *args: str) -> subprocess.CompletedProcess:
    bin_dir = tmp_path / "bin"
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COBOX_", "COBOX_", "LISTEN_")) and key != "DBUS_SESSION_BUS_ADDRESS"
    }
    env |= {
        "COBOX_CONFIG": str(tmp_path / "config.toml"),
        "COBOX_URL": "http://127.0.0.1:1",
        "HOME": str(tmp_path / "home"),
        "XDG_CONFIG_HOME": str(tmp_path / "xdg-config"),
        "XDG_STATE_HOME": str(tmp_path / "xdg-state"),
        "XDG_RUNTIME_DIR": str(tmp_path / "runtime"),
        "CONFORMANCE_SYSTEMCTL_LOG": str(tmp_path / "systemctl.log"),
        # The checkout's cobox, not a cobox installed on the machine.
        "PATH": f"{bin_dir}:{Path(sys.executable).parent}:{env['PATH']}",
    }
    return subprocess.run(
        ["cobox", *args], env=env, cwd=tmp_path, capture_output=True, text=True, timeout=60
    )


def test_install_refuses_when_external_fork_tool_missing_or_preflight_fails(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "systemctl").write_text(SYSTEMCTL)
    (bin_dir / "systemctl").chmod(0o755)
    (tmp_path / "config.toml").write_text(
        f"repository = {json.dumps(str(tmp_path))}\n"
        f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
        'fork_tool = "custom-forker"\n'
        'daemon_id = "s123"\nbind = "127.0.0.1:1"\n'
    )
    monkeypatch.setenv("PATH", "/usr/bin:/bin")

    refused = _cobox(tmp_path, "install")

    assert refused.returncode != 0
    assert "missing custom-forker" in refused.stderr
    assert "next: put the directory of each on PATH" in refused.stderr
    assert not (tmp_path / "home/.config/systemd/user").exists()
    assert not (tmp_path / "systemctl.log").exists()

    # Install an external tool that advertises preflight and reports a failure.
    tools = tmp_path / "home/.local/bin"
    tools.mkdir(parents=True, exist_ok=True)
    tool = tools / "custom-forker"
    tool.write_text(
        "#!/usr/bin/env python3\n"
        "import sys\n"
        "if sys.argv[1:] == ['help']:\n"
        "    print('fork --stamp TEXT; ls --json; rm; preflight')\n"
        "    sys.exit(0)\n"
        "if sys.argv[1:2] == ['preflight']:\n"
        "    print('external dependency missing', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "sys.exit(2)\n"
    )
    tool.chmod(0o755)

    preflight_refused = _cobox(tmp_path, "install")

    assert preflight_refused.returncode != 0
    assert "custom-forker preflight failed" in preflight_refused.stderr
    assert "external dependency missing" in preflight_refused.stderr
    assert not (tmp_path / "home/.config/systemd/user").exists()
    assert not (tmp_path / "systemctl.log").exists()


def test_isolated_install_succeeds_without_external_fork_tool_or_rustc_and_uninstall_removes_units(
    tmp_path, monkeypatch
):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "systemctl").write_text(SYSTEMCTL)
    (bin_dir / "systemctl").chmod(0o755)
    # Clean box PATH with only standard system directories (no external fork tool, no rustc).
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    (tmp_path / "config.toml").write_text(
        f"repository = {json.dumps(str(tmp_path))}\n"
        f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
        'daemon_id = "s123"\nbind = "127.0.0.1:1"\n'
    )
    units = tmp_path / "home/.config/systemd/user"
    # An earlier install left an update timer behind.
    units.mkdir(parents=True)
    (units / "cobox-s123-update.timer").write_text("[Timer]\n")
    (units / "cobox-s123-update.service").write_text("[Service]\n")

    installed = _cobox(tmp_path, "install")

    assert installed.returncode == 0, installed.stderr
    assert installed.stdout == (
        "cobox-s123.socket, cobox-s123.service and cobox-s123-gc.timer installed and "
        "started; only the box daemon installs the update timer\n"
    )
    assert sorted(path.name for path in units.iterdir()) == [
        "cobox-s123-gc.service",
        "cobox-s123-gc.timer",
        "cobox-s123.service",
        "cobox-s123.socket",
    ]
    calls = [json.loads(line) for line in (tmp_path / "systemctl.log").read_text().splitlines()]
    assert ["--user", "disable", "--now", "cobox-s123-update.timer"] in calls
    enabled = [call[-1] for call in calls if call[1:3] == ["enable", "--now"]]
    assert enabled == ["cobox-s123.socket", "cobox-s123.service", "cobox-s123-gc.timer"]

    uninstalled = _cobox(tmp_path, "uninstall")

    assert uninstalled.returncode == 0, uninstalled.stderr
    assert list(units.iterdir()) == []
