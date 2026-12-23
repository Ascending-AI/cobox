"""Black-box conformance for zero-app startup, hardware-relative defaults, init, and doctor.

NEVER import `cobox` from this file.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import tomllib
from pathlib import Path

import httpx
import pytest

from .conftest import ROOT
from .shims import FORBIDDEN, SYSTEMCTL, SYSTEMD_RUN

LOGINCTL_OK = """#!/usr/bin/env python3
import sys
print("yes")
"""


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _base_env(
    root: Path, *, url: str | None = None, config_path: Path | None = None
) -> dict[str, str]:
    bin_dir = root / "bin"
    bin_dir.mkdir(exist_ok=True)
    units_dir = root / "units"
    units_dir.mkdir(exist_ok=True)
    shims = {
        # kubectl is forbidden when kubernetes = false (the default).
        "kubectl": FORBIDDEN,
        "systemctl": SYSTEMCTL,
        "systemd-run": SYSTEMD_RUN,
        "loginctl": LOGINCTL_OK,
    }
    for name, source in shims.items():
        path = bin_dir / name
        path.write_text(source)
        path.chmod(0o755)
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COBOX_", "COBOX_", "LISTEN_"))
        and key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
        and key not in {"NOTIFY_SOCKET", "DBUS_SESSION_BUS_ADDRESS", "KUBECONFIG"}
    }
    env.update(
        HOME=str(root / "home"),
        XDG_STATE_HOME=str(root / "xdg-state"),
        XDG_CONFIG_HOME=str(root / "xdg-config"),
        PATH=f"{bin_dir}:{Path(sys.executable).parent}:{env.get('PATH', '')}",
        CONFORMANCE_UNITS=str(units_dir),
    )
    (root / "home").mkdir(exist_ok=True)
    if url is not None:
        env["COBOX_URL"] = url
    if config_path is not None:
        env["COBOX_CONFIG"] = str(config_path)
    return env


def _run_cobox(env: dict[str, str], *args: str, code: int = 0) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [sys.executable, "-m", "cobox", *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == code, (
        f"cobox {' '.join(args)} exited {result.returncode} (expected {code})\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    return result


def _start_daemon(root: Path, config_path: Path, env: dict[str, str], url: str):
    log_path = root / "daemon.log"
    log_handle = log_path.open("w")
    process = subprocess.Popen(
        [
            sys.executable,
            str(ROOT / "runbooks/isolated-serve.py"),
            "--no-shared-admission",
            str(root),
        ],
        env=env,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        assert process.poll() is None, f"daemon exited early:\n{log_path.read_text()}"
        try:
            if httpx.get(f"{url}/api/version", timeout=1).status_code == 200:
                return process, log_handle, log_path
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    process.terminate()
    log_handle.close()
    pytest.fail(f"daemon did not start:\n{log_path.read_text()}")


def _stop_daemon(process: subprocess.Popen, log_handle) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
    log_handle.close()


def test_zero_app_daemon_starts_admits_jobs_and_refuses_app_commands(tmp_path: Path):
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    state = tmp_path / "state"
    config_path = tmp_path / "config.toml"
    # Zero apps, no kubernetes key (defaults to false), no explicit ceilings.
    config_path.write_text(
        f"state_dir = {json.dumps(str(state))}\n"
        'daemon_id = "z001"\n'
        f'bind = "127.0.0.1:{port}"\n'
        "pressure_relief = false\n"
        "auto_update = false\n"
    )
    env = _base_env(tmp_path, url=url, config_path=config_path)
    process, log_handle, _ = _start_daemon(tmp_path, config_path, env, url)
    try:
        status = json.loads(_run_cobox(env, "status", "--json").stdout)
        assert status["stores"] == []
        assert status["ceilings"]["load1_max"] >= 4.0
        assert status["ceilings"]["mem_available_min_gib"] >= 0.5
        # Under parallel test workers on a 4-vCPU runner, host load1/memory may exceed
        # hardware defaults, but zero-app mode must never hold on a nonexistent store.
        assert (
            status["held_reason"] is None
            or "load1" in status["held_reason"]
            or "available memory" in status["held_reason"]
        )

        # Human status prints cleanly without Postgres lines.
        human_status = _run_cobox(env, "status").stdout
        assert "load1" in human_status
        assert "Postgres backends" not in human_status

        assert json.loads(_run_cobox(env, "ls", "--json").stdout) == []
        assert json.loads(_run_cobox(env, "jobs", "--json").stdout) == []
        gc_dry = json.loads(_run_cobox(env, "gc", "--dry-run", "--json").stdout)
        assert gc_dry["errors"] == []

        # Raise ceilings via live config reload so parallel test load never stalls admission.
        config_path.write_text(
            config_path.read_text() + "[ceilings]\nload1_max = 1000000\nmem_available_min_gib = 0\n"
        )
        reloaded = json.loads(_run_cobox(env, "status", "--json").stdout)
        assert reloaded["ceilings"]["load1_max"] == 1000000.0
        assert reloaded["ceilings"]["mem_available_min_gib"] == 0.0
        assert reloaded["held_reason"] is None

        # Live admission works with zero apps (and without KUBECONFIG on job units).
        run_res = _run_cobox(
            env,
            "run",
            "--class",
            "other",
            "--owner",
            "tester",
            "--",
            "sh",
            "-c",
            "printf zero-app-ok",
        )
        assert run_res.stdout == "zero-app-ok"

        # App-requiring commands fail fast with clear reason and next: hint.
        for args in (
            ("deploy", "--rev", "HEAD", "--fork"),
            ("pause", "nonexistent"),
            ("resume", "nonexistent"),
            ("fixture", "ensure", "--recipe", "demo"),
        ):
            failed = _run_cobox(env, *args, code=1)
            assert "no applications are configured" in failed.stderr
            assert "next:" in failed.stderr
            assert "config.toml" in failed.stderr
            assert "cobox app add" not in failed.stderr

        # Doctor succeeds cleanly against the running zero-app daemon.
        doc = json.loads(_run_cobox(env, "doctor", "--config", str(config_path), "--json").stdout)
        assert doc["ok"] is True
        by_name = {item["name"]: item for item in doc["checks"]}
        assert by_name["config"]["status"] == "ok"
        assert by_name["kubernetes"]["status"] == "ok"
        assert by_name["daemon"]["status"] == "ok"
        assert by_name["daemon"]["details"]["daemon_id"] == "z001"
    finally:
        _stop_daemon(process, log_handle)


def test_explicit_ceilings_win_over_hardware_defaults(tmp_path: Path):
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    state = tmp_path / "state"
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        f"state_dir = {json.dumps(str(state))}\n"
        'daemon_id = "c001"\n'
        f'bind = "127.0.0.1:{port}"\n'
        "pressure_relief = false\n"
        "auto_update = false\n"
        "[ceilings]\n"
        "load1_max = 123.5\n"
        "mem_available_min_gib = 0.25\n"
    )
    env = _base_env(tmp_path, url=url, config_path=config_path)
    process, log_handle, _ = _start_daemon(tmp_path, config_path, env, url)
    try:
        status = json.loads(_run_cobox(env, "status", "--json").stdout)
        assert status["ceilings"]["load1_max"] == 123.5
        assert status["ceilings"]["mem_available_min_gib"] == 0.25
    finally:
        _stop_daemon(process, log_handle)


def test_cobox_init_and_doctor_cli_contract(tmp_path: Path):
    env = _base_env(tmp_path)
    target = tmp_path / "generated" / "config.toml"

    # Doctor on missing config is read-only and warns with next: cobox init.
    pre = json.loads(_run_cobox(env, "doctor", "--config", str(target), "--json").stdout)
    assert not target.exists()
    assert pre["ok"] is True
    pre_checks = {item["name"]: item for item in pre["checks"]}
    assert pre_checks["config"]["status"] == "warn"
    assert "cobox init" in pre_checks["config"]["next"]

    # Init writes a clean, valid TOML starter config.
    created = json.loads(_run_cobox(env, "init", "--config", str(target), "--json").stdout)
    assert target.is_file()
    assert created["config_path"] == str(target)
    assert created["overwritten"] is False
    assert any(f"COBOX_CONFIG={target}" in step for step in created["next"])
    assert tomllib.loads(target.read_text()) == {}

    # Second init refuses without --force (both text and structured --json).
    refused = _run_cobox(env, "init", "--config", str(target), code=1)
    assert "already exists" in refused.stderr
    assert "--force" in refused.stderr
    assert "next:" in refused.stderr

    refused_json = json.loads(
        _run_cobox(env, "init", "--config", str(target), "--json", code=1).stdout
    )
    assert refused_json["ok"] is False
    assert "already exists" in refused_json["error"]
    assert "--force" in refused_json["next"]

    # Init --force succeeds.
    overwritten = json.loads(
        _run_cobox(env, "init", "--config", str(target), "--force", "--json").stdout
    )
    assert overwritten["overwritten"] is True

    # Doctor on broken config exits 1 with actionable next.
    broken = tmp_path / "broken.toml"
    broken.write_text("bind = [invalid\n")
    bad_res = _run_cobox(env, "doctor", "--config", str(broken), "--json", code=1)
    bad_report = json.loads(bad_res.stdout)
    assert bad_report["ok"] is False
    assert bad_report["status"] == "fail"
    bad_checks = {item["name"]: item for item in bad_report["checks"]}
    assert bad_checks["config"]["status"] == "fail"
    assert bad_checks["config"]["next"]


def test_zero_app_install_succeeds_without_repository(tmp_path: Path):
    env = _base_env(tmp_path)
    # Replace systemctl shim with one that accepts daemon-reload / enable / disable / stop.
    systemctl = tmp_path / "bin" / "systemctl"
    calls_log = tmp_path / "systemctl-calls.log"
    systemctl.write_text(
        "#!/usr/bin/env python3\n"
        "import os, sys\n"
        f"with open({str(calls_log)!r}, 'a') as fh:\n"
        "    fh.write(' '.join(sys.argv[1:]) + '\\n')\n"
    )
    systemctl.chmod(0o755)
    state = tmp_path / "state"
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        f"state_dir = {json.dumps(str(state))}\n"
        'daemon_id = "inst"\n'
        f'bind = "127.0.0.1:{_free_port()}"\n'
    )
    env["COBOX_CONFIG"] = str(config_path)

    installed = _run_cobox(env, "install")
    assert "installed and started" in installed.stdout
    unit_dir = tmp_path / "home/.config/systemd/user"
    assert (unit_dir / "cobox-inst.socket").is_file()
    assert (unit_dir / "cobox-inst.service").is_file()
    assert (unit_dir / "cobox-inst-gc.timer").is_file()
    assert (state / "cobox.db").is_file()

    _run_cobox(env, "uninstall")
    assert not (unit_dir / "cobox-inst.service").exists()


def _non_systemd_bin_dir(root: Path) -> Path:
    """Create a PATH dir with Python and standard tools, excluding systemd binaries."""
    clean_bin = root / "clean-bin"
    clean_bin.mkdir(exist_ok=True)
    excluded = {"systemd-run", "systemctl", "loginctl"}
    seen: set[str] = set()
    search_dirs = [Path(sys.executable).parent, Path("/usr/bin"), Path("/bin")]
    for directory in search_dirs:
        if not directory.is_dir():
            continue
        for entry in directory.iterdir():
            name = entry.name
            if name in excluded or name in seen:
                continue
            seen.add(name)
            try:
                (clean_bin / name).symlink_to(entry)
            except OSError:
                continue
    return clean_bin


def test_run_fails_fast_without_systemd_user(tmp_path: Path):
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    state = tmp_path / "state"
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        f"state_dir = {json.dumps(str(state))}\n"
        'daemon_id = "ns01"\n'
        f'bind = "127.0.0.1:{port}"\n'
        "pressure_relief = false\n"
        "auto_update = false\n"
        "[ceilings]\n"
        "load1_max = 1000000\n"
        "mem_available_min_gib = 0\n"
    )
    clean_bin = _non_systemd_bin_dir(tmp_path)
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COBOX_", "COBOX_", "LISTEN_"))
        and key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
        and key not in {"NOTIFY_SOCKET", "DBUS_SESSION_BUS_ADDRESS", "KUBECONFIG"}
    }
    (tmp_path / "home").mkdir(exist_ok=True)
    env.update(
        HOME=str(tmp_path / "home"),
        XDG_STATE_HOME=str(tmp_path / "xdg-state"),
        XDG_CONFIG_HOME=str(tmp_path / "xdg-config"),
        PATH=str(clean_bin),
        COBOX_URL=url,
        COBOX_CONFIG=str(config_path),
    )

    cobox_bin = clean_bin / "cobox"
    cobox_cmd = [str(cobox_bin)] if cobox_bin.exists() else [sys.executable, "-m", "cobox"]

    # Non-systemd `cobox init` and `cobox doctor` avoid suggesting loginctl/install blindly.
    init_target = tmp_path / "coldstart-init.toml"
    init_res = subprocess.run(
        [*cobox_cmd, "init", "--config", str(init_target), "--json"],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert init_res.returncode == 0, init_res.stderr
    init_payload = json.loads(init_res.stdout)
    assert init_target.read_text().startswith("# cobox configuration generated by `cobox init`.\n")
    assert any("doctor" in step and "systemd --user" in step for step in init_payload["next"])

    doc_res = subprocess.run(
        [*cobox_cmd, "doctor", "--config", str(init_target), "--json"],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert doc_res.returncode == 1, doc_res.stdout + doc_res.stderr
    doc_checks = {item["name"]: item for item in json.loads(doc_res.stdout)["checks"]}
    assert doc_checks["systemd_user"]["status"] == "fail"
    assert "systemd --user" in doc_checks["systemd_user"]["next"]
    assert "loginctl enable-linger" not in doc_checks["systemd_user"]["next"]
    assert "loginctl enable-linger" not in doc_checks["linger"]["next"]

    # Submitting a job to a live daemon without systemd-run/systemctl must fail fast (never hang).
    process, log_handle, _ = _start_daemon(tmp_path, config_path, env, url)
    try:
        run_res = subprocess.run(
            [*cobox_cmd, "run", "--class", "other", "--owner", "tester", "--", "echo", "hi"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert run_res.returncode == 1, run_res.stdout + run_res.stderr
        assert "systemd --user" in run_res.stderr
        assert "next: cobox doctor" in run_res.stderr

        jobs_res = subprocess.run(
            [*cobox_cmd, "jobs", "--json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert jobs_res.returncode == 0, jobs_res.stderr
        jobs_list = json.loads(jobs_res.stdout)
        assert len(jobs_list) == 1
        assert jobs_list[0]["state"] == "failed"
        assert "systemd --user" in (jobs_list[0]["error"] or "")
        assert "next: cobox doctor" in (jobs_list[0]["error"] or "")
    finally:
        _stop_daemon(process, log_handle)
