"""Black-box conformance tests for `cobox` public surfaces.

NEVER import `cobox` from this file.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path

from .shims import FORBIDDEN, SYSTEMCTL, SYSTEMD_RUN

LOGINCTL_OK = """#!/usr/bin/env python3
print("yes")
"""


def _clean_env(root: Path, *, home: Path | None = None) -> dict[str, str]:
    bin_dir = root / "bin"
    bin_dir.mkdir(exist_ok=True)
    units_dir = root / "units"
    units_dir.mkdir(exist_ok=True)
    for name, source in (
        ("kubectl", FORBIDDEN),
        ("systemctl", SYSTEMCTL),
        ("systemd-run", SYSTEMD_RUN),
        ("loginctl", LOGINCTL_OK),
    ):
        shim = bin_dir / name
        shim.write_text(source)
        shim.chmod(0o755)
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COBOX_", "LISTEN_"))
        and key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
        and key not in {"NOTIFY_SOCKET", "DBUS_SESSION_BUS_ADDRESS", "KUBECONFIG"}
    }
    target_home = home or (root / "home")
    target_home.mkdir(parents=True, exist_ok=True)
    env.update(
        HOME=str(target_home),
        XDG_CONFIG_HOME=str(root / "xdg-config"),
        XDG_STATE_HOME=str(root / "xdg-state"),
        XDG_RUNTIME_DIR=str(root / "runtime"),
        PATH=f"{bin_dir}:{Path(sys.executable).parent}:{env.get('PATH', '')}",
        CONFORMANCE_UNITS=str(units_dir),
    )
    return env


def _run(
    prog: str, env: dict[str, str], *args: str, code: int = 0
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [prog, *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == code, (
        f"{prog} {' '.join(args)} exited {result.returncode} (expected {code})\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    return result


def test_cobox_cli_entrypoint_version_and_help(tmp_path: Path) -> None:
    env = _clean_env(tmp_path)

    cobox_ver = _run("cobox", env, "--version").stdout.strip()
    assert cobox_ver.startswith("cobox 0.1.0 commit ")

    cobox_help = _run("cobox", env, "--help").stdout
    assert "usage: cobox" in cobox_help


def test_fresh_cobox_init_doctor_install_and_uninstall(tmp_path: Path) -> None:
    env = _clean_env(tmp_path)
    home = Path(env["HOME"])

    calls_log = tmp_path / "systemctl-calls.log"
    systemctl = tmp_path / "bin/systemctl"
    systemctl.write_text(
        "#!/usr/bin/env python3\n"
        "import sys\n"
        f"with open({str(calls_log)!r}, 'a') as fh:\n"
        "    fh.write(' '.join(sys.argv[1:]) + '\\n')\n"
        "if 'is-system-running' in sys.argv:\n"
        "    print('running')\n"
    )
    systemctl.chmod(0o755)

    # Doctor before init warns about ~/.config/cobox/config.toml and suggests `cobox init`.
    pre = json.loads(_run("cobox", env, "doctor", "--json").stdout)
    assert pre["config_path"] == str(home / ".config/cobox/config.toml")
    pre_cfg = {c["name"]: c for c in pre["checks"]}["config"]
    assert pre_cfg["status"] == "warn"
    assert "cobox init" in pre_cfg["next"]

    # `cobox init` writes ~/.config/cobox/config.toml.
    created = json.loads(_run("cobox", env, "init", "--json").stdout)
    expected_cfg = home / ".config/cobox/config.toml"
    assert created["config_path"] == str(expected_cfg)
    assert expected_cfg.is_file()
    assert tomllib.loads(expected_cfg.read_text()) == {}
    assert "cobox install" in created["next"]

    # `cobox install` installs cobox.* units and creates ~/.local/state/cobox/cobox.db.
    installed = _run("cobox", env, "install").stdout
    assert "cobox.socket, cobox.service and cobox-gc.timer installed and started" in installed
    unit_dir = home / ".config/systemd/user"
    assert (unit_dir / "cobox.socket").is_file()
    assert (unit_dir / "cobox.service").is_file()
    assert (unit_dir / "cobox-gc.timer").is_file()
    assert (home / ".local/state/cobox/cobox.db").is_file()

    # `cobox uninstall` removes the cobox.* units cleanly.
    uninstalled = _run("cobox", env, "uninstall").stdout
    assert "cobox.socket" in uninstalled
    assert not (unit_dir / "cobox.service").exists()
    assert not (unit_dir / "cobox.socket").exists()


def test_cobox_env_var_and_manifest_discovery_via_cli(tmp_path: Path) -> None:
    env = _clean_env(tmp_path)
    cfg_cobox = tmp_path / "cobox-cfg.toml"
    cfg_cobox.write_text('bind = "127.0.0.1:19222"\n')

    env_cfg = {**env, "COBOX_CONFIG": str(cfg_cobox)}
    doc_cobox = json.loads(_run("cobox", env_cfg, "doctor", "--json").stdout)
    assert doc_cobox["config_path"] == str(cfg_cobox)

    app_cobox = tmp_path / "app-cobox"
    app_cobox.mkdir()
    (app_cobox / "cobox.yaml").write_text(
        "schema: 1\napp: myapp-cobox\nruntime: host\n"
        "processes:\n  web:\n    command: [python3, -c, 'pass']\n"
    )
    added = json.loads(_run("cobox", env_cfg, "app", "add", str(app_cobox), "--json").stdout)
    assert added["app"] == "myapp-cobox"

    # Missing cobox.yaml fails cleanly.
    app_missing = tmp_path / "app-missing"
    app_missing.mkdir()
    missing = _run("cobox", env_cfg, "app", "add", str(app_missing), code=1)
    assert "has no cobox.yaml" in missing.stderr


def test_foreign_cobox_fork_stamp_refused_by_cobox_cli(cobox) -> None:
    foreign = cobox.root / "foreign-fork"
    subprocess.run(["git", "clone", "--quiet", str(cobox.root), str(foreign)], check=True)
    (foreign / ".git/cobox-owner.json").write_text(
        json.dumps(
            {
                "daemon": "s999",
                "deployment": "foreign-uid",
                "instance": "cf-foreign",
                "created": True,
            }
        )
    )
    result = subprocess.run(
        [
            "cobox",
            "deploy",
            "--rev",
            cobox.revision,
            "--instance",
            "cf-foreign",
            "--checkout",
            str(foreign),
            "--owner",
            "conformance",
        ],
        env=cobox.env,
        cwd=cobox.root,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "owned by daemon s999" in result.stderr
