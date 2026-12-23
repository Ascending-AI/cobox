"""Black-box conformance tests for store-agnostic apps, postgres_url, and cobox app add/verify.

Never imports `cobox`. Exercises only the CLI, HTTP API, Git worktrees, and PATH shims.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
from contextlib import contextmanager, suppress
from pathlib import Path

import httpx

from .shims import FORBIDDEN, PGREP, SYSTEMCTL

ROOT = Path(__file__).resolve().parents[2]

HOST_SYSTEMD_RUN = r"""#!/usr/bin/env python3
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

args = sys.argv[1:]
unit = next(arg.split("=", 1)[1] for arg in args if arg.startswith("--unit="))
state = Path(os.environ["CONFORMANCE_UNITS"])
path = state / f"{unit}.json"
assert not path.exists(), "duplicate unit"
command = args[args.index("--") + 1:]
properties = dict(
    arg.removeprefix("--property=").split("=", 1)
    for arg in args
    if arg.startswith("--property=")
)
env = os.environ.copy()
env.pop("KUBECONFIG", None)
env["PATH"] = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
for arg in args:
    if arg.startswith("--setenv="):
        key, value = arg.removeprefix("--setenv=").split("=", 1)
        env[key] = value
if env_file := properties.get("EnvironmentFile"):
    for line in Path(env_file.removeprefix("-")).read_text().splitlines():
        key, value = line.split("=", 1)
        env[key] = shlex.split(value)[0]
exit_path = None
if "cobox-job" in command:
    exit_path = command[command.index("cobox-job") + 1]
elif "_lifecycle" in command or "_deploy" in command:
    exit_path = str(state / f"{unit}.exit")
    command = [
        sys.executable,
        "-c",
        "import subprocess,sys; from pathlib import Path; "
        "result=subprocess.run(sys.argv[2:]); "
        "Path(sys.argv[1]).write_text(str(result.returncode))",
        exit_path,
        *command,
    ]
log_prop = properties.get("StandardOutput", "")
if log_prop.startswith("append:"):
    log_path = log_prop.removeprefix("append:")
    with open(log_path, "ab", buffering=0) as log:
        process = subprocess.Popen(
            command,
            cwd=properties.get("WorkingDirectory"),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
else:
    process = subprocess.Popen(
        command,
        cwd=properties.get("WorkingDirectory"),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
item = {
    "pid": process.pid,
    "exit_path": exit_path,
    "command": command,
    "properties": properties,
    "environment": {
        key: value
        for key, value in env.items()
        if key in {"COBOX_DAEMON_ID", "COBOX_DEPLOYMENT_UID"}
    },
}
path.write_text(json.dumps(item))
"""

MINIMAL_ADAPTER = """#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import time
from pathlib import Path

args = sys.argv[1:]
cmd = args[0] if args else ""
instance = args[args.index("--instance") + 1] if "--instance" in args else "dummy"
revision = subprocess.run(
    ["git", "rev-parse", "HEAD"], capture_output=True, text=True
).stdout.strip() or "unknown"

if cmd == "describe":
    port = int(os.environ.get("MINIMAL_PORT", "18765"))
    print(json.dumps({
        "schema": 1,
        "namespace": f"min-{instance}",
        "release": f"min-{instance}",
        "app_host": f"{instance}.local.test",
        "base_url": f"http://{instance}.local.test",
        "ingress_url": f"http://127.0.0.1:{port}",
        "ports": {"http": port},
        "databases": {},
        "qdrant": None,
    }))
    sys.exit(0)

if cmd == "start":
    marker = Path.cwd() / ".minimal-running"
    marker.write_text(f"{instance}:{revision}\\n")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        sys.exit(0)

if cmd == "ready":
    running = (Path.cwd() / ".minimal-running").exists()
    print(json.dumps({
        "schema": 1,
        "state": "ready" if running else "starting",
        "reason": None if running else "waiting for start marker",
        "revision": revision,
        "configuration_default": True,
        "configuration_fingerprint": "sha256:minimal",
        "build_identity": f"minimal:{revision}",
    }))
    sys.exit(0)

if cmd == "stop":
    (Path.cwd() / ".minimal-running").unlink(missing_ok=True)
    print(json.dumps({"schema": 1, "warnings": []}))
    sys.exit(0)

print(f"unsupported subcommand: {args}", file=sys.stderr)
sys.exit(2)
"""


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=Conformance",
            "-c",
            "user.email=conformance@example.invalid",
            *args,
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _create_minimal_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    (repo / "cobox.yaml").write_text(
        "schema: 1\napp: minimal\nruntime: host\nadapter: [python3, adapter.py]\ncapabilities: []\n"
    )
    adapter = repo / "adapter.py"
    adapter.write_text(MINIMAL_ADAPTER)
    adapter.chmod(0o755)
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", "cobox.yaml", "adapter.py")
    _git(repo, "commit", "-qm", "Minimal store-agnostic app")
    rev = _git(repo, "rev-parse", "HEAD")
    _git(repo, "update-ref", "refs/remotes/origin/main", rev)
    return rev


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _base_env(
    root: Path, config_path: Path, url: str, bin_dir: Path, units_dir: Path
) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COBOX_", "LISTEN_"))
        and key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
        and key not in {"NOTIFY_SOCKET", "DBUS_SESSION_BUS_ADDRESS"}
    }
    env.update(
        HOME=str(root / "home"),
        XDG_STATE_HOME=str(root / "xdg-state"),
        XDG_CONFIG_HOME=str(root / "xdg-config"),
        XDG_RUNTIME_DIR=str(root / "runtime"),
        COBOX_CONFIG=str(config_path),
        COBOX_URL=url,
        COBOX_OWNER="conformance",
        CONFORMANCE_UNITS=str(units_dir),
        PATH=f"{bin_dir}:{Path(sys.executable).parent}:{os.environ['PATH']}",
    )
    return env


@contextmanager
def _isolated_daemon(root: Path, config_path: Path, url: str, env: dict[str, str]):
    log = (root / "daemon.log").open("wb")
    process = subprocess.Popen(
        [
            sys.executable,
            str(ROOT / "runbooks/isolated-serve.py"),
            str(root),
            "--no-shared-admission",
        ],
        env=env,
        cwd=root,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if process.poll() is not None:
                log.close()
                raise RuntimeError(
                    f"daemon exited with {process.returncode}:\n"
                    + (root / "daemon.log").read_text(errors="replace")
                )
            with suppress(httpx.HTTPError):
                if httpx.get(f"{url}/api/status", timeout=1).status_code == 200:
                    break
            time.sleep(0.1)
        else:
            log.close()
            raise RuntimeError(
                "daemon never became ready:\n" + (root / "daemon.log").read_text(errors="replace")
            )
        yield
    finally:
        process.terminate()
        with suppress(subprocess.TimeoutExpired):
            process.wait(timeout=5)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        units_dir = root / "units"
        if units_dir.is_dir():
            for unit_file in units_dir.glob("*.json"):
                with suppress(OSError, ValueError, KeyError, ProcessLookupError):
                    pid = json.loads(unit_file.read_text()).get("pid")
                    if pid:
                        os.killpg(pid, signal.SIGKILL)
        log.close()


def _run_cobox(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["cobox", *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_minimal_zero_database_app_add_verify_deploy_share_and_destroy(tmp_path):
    root = tmp_path / "sandbox"
    repo = tmp_path / "minimal-repo"
    rev = _create_minimal_repo(repo)

    daemon_port = _free_port()
    app_port = _free_port()
    url = f"http://127.0.0.1:{daemon_port}"
    state_dir = root / "home/.local/state/cobox"
    config_path = root / "config.toml"
    units_dir = root / "units"
    bin_dir = root / "bin"
    units_dir.mkdir(parents=True)
    bin_dir.mkdir(parents=True)

    # No kubectl, no docker, no psql installed — proving store-agnostic host execution!
    for name, source in {
        "systemctl": SYSTEMCTL,
        "systemd-run": HOST_SYSTEMD_RUN,
        "pgrep": PGREP,
        "kubectl": FORBIDDEN,
        "docker": FORBIDDEN,
        "psql": FORBIDDEN,
    }.items():
        shim = bin_dir / name
        shim.write_text(source)
        shim.chmod(0o755)

    config_path.write_text(
        f"state_dir = {json.dumps(str(state_dir))}\n"
        f'bind = "127.0.0.1:{daemon_port}"\n'
        "kubernetes = false\n"
        "pressure_relief = false\n"
        "auto_update = false\n"
        "[ceilings]\nload1_max = 1000000\nmem_available_min_gib = 0\n"
    )
    env = _base_env(root, config_path, url, bin_dir, units_dir)
    env["MINIMAL_PORT"] = str(app_port)

    # 1. `cobox app add` registers [apps.minimal] cleanly without clobbering existing settings
    added = _run_cobox(env, "app", "add", str(repo), "--config", str(config_path), "--json")
    assert added.returncode == 0, added.stderr
    added_payload = json.loads(added.stdout)
    assert added_payload["ok"] is True
    assert added_payload["app"] == "minimal"
    assert added_payload["runtime"] == "host"
    assert added_payload["capabilities"] == []
    assert "cobox app verify minimal" in added_payload["next"]

    # Duplicate add fails cleanly with non-zero exit
    dup = _run_cobox(env, "app", "add", str(repo), "--config", str(config_path), "--json")
    assert dup.returncode == 1
    assert json.loads(dup.stdout)["ok"] is False

    # 2. `cobox app verify` passes on registered app and reports store-agnostic 0 databases
    verified = _run_cobox(env, "app", "verify", "minimal", "--config", str(config_path), "--json")
    assert verified.returncode == 0, verified.stderr
    verify_payload = json.loads(verified.stdout)
    assert verify_payload["ok"] is True
    assert verify_payload["databases"] == {}
    assert all(check["ok"] for check in verify_payload["checks"])

    # 3. Deploy, share warm lease, refuse unsupported optional capabilities, and destroy
    with _isolated_daemon(root, config_path, url, env):
        deploy1 = _run_cobox(
            env,
            "deploy",
            "--rev",
            rev,
            "--fork",
            "--source",
            str(repo),
            "--owner",
            "alice",
            "--ttl",
            "10m",
            "--json",
        )
        assert deploy1.returncode == 0, deploy1.stderr + deploy1.stdout
        d1 = json.loads(deploy1.stdout)
        instance = d1["deployment"]["instance"]
        assert d1["deployment"]["state"] == "ready"
        assert d1["deployment"]["databases"] == {}
        assert d1["deployment"]["runtime"] == "host"
        assert d1["deployment"]["fork_created"] is True

        # Second deploy shares the warm deployment
        deploy2 = _run_cobox(
            env,
            "deploy",
            "--rev",
            rev,
            "--fork",
            "--source",
            str(repo),
            "--owner",
            "bob",
            "--ttl",
            "10m",
            "--json",
        )
        assert deploy2.returncode == 0, deploy2.stderr + deploy2.stdout
        d2 = json.loads(deploy2.stdout)
        assert d2["action"] == "share"
        assert d2["deployment"]["instance"] == instance

        # Verify 2 active leases on the shared deployment
        shown = httpx.get(f"{url}/api/deployments/{instance}", timeout=5).json()
        active_owners = {lease["owner"] for lease in shown["leases"] if lease["status"] == "active"}
        assert active_owners == {"alice", "bob"}

        # Unsupported optional capabilities fail fast with structured refusal code and next hint
        pause_http = httpx.post(f"{url}/api/deployments/{instance}/pause", timeout=5)
        assert pause_http.status_code == 409
        pause_body = pause_http.json()
        assert pause_body["reason_code"] == "unsupported_capability"
        assert pause_body["detail"]["blockers"][0]["code"] == "unsupported_capability"
        assert pause_body["next_command"]

        paused = _run_cobox(env, "pause", instance)
        assert paused.returncode == 3
        assert "unsupported_capability" in paused.stderr
        assert "does not declare the 'pause' capability" in paused.stderr
        assert "next:" in paused.stderr

        fx_deploy = _run_cobox(
            env,
            "deploy",
            "--rev",
            rev,
            "--fork",
            "--source",
            str(repo),
            "--recipe",
            "smoke",
            "--dry-run",
            "--json",
        )
        assert fx_deploy.returncode == 3
        fx_deploy_body = json.loads(fx_deploy.stdout)
        assert fx_deploy_body["blockers"][0]["code"] == "unsupported_capability"

        build_http = httpx.post(
            f"{url}/api/fixtures/build",
            json={"recipe": "smoke", "rev": rev, "source": str(repo), "owner": "alice"},
            timeout=5,
        )
        assert build_http.status_code == 409
        build_body = build_http.json()
        assert build_body["reason_code"] == "unsupported_capability"
        assert build_body["detail"]["blockers"][0]["code"] == "unsupported_capability"
        assert build_body["next_command"]

        fx_build = _run_cobox(
            env,
            "fixture",
            "build",
            "--recipe",
            "smoke",
            "--rev",
            rev,
            "--source",
            str(repo),
        )
        assert fx_build.returncode == 3
        assert "unsupported_capability" in fx_build.stderr
        assert "does not declare the 'fixtures' capability" in fx_build.stderr
        assert "next:" in fx_build.stderr

        # Destroy cleans up cleanly
        destroyed = _run_cobox(env, "--json", "destroy", instance)
        assert destroyed.returncode == 0, destroyed.stderr + destroyed.stdout
        assert json.loads(destroyed.stdout)["state"] == "gone"
        assert not Path(d1["deployment"]["checkout_path"]).exists()


def test_direct_postgres_url_transport_and_secret_redaction(tmp_path):
    root = tmp_path / "pg-sandbox"
    repo = tmp_path / "minimal-repo"
    _create_minimal_repo(repo)

    secret = "ConformancePgSecret777!"
    daemon_port = _free_port()
    url = f"http://127.0.0.1:{daemon_port}"
    state_dir = root / "home/.local/state/cobox"
    config_path = root / "config.toml"
    units_dir = root / "units"
    bin_dir = root / "bin"
    psql_log = root / "psql-calls.jsonl"
    units_dir.mkdir(parents=True)
    bin_dir.mkdir(parents=True)

    psql_shim = f"""#!/usr/bin/env python3
import json, os, sys
query = sys.stdin.read()
with open({str(psql_log)!r}, "a") as stream:
    stream.write(json.dumps({{
        "argv": sys.argv[1:],
        "pgpassword": os.environ.get("PGPASSWORD"),
        "query": query,
    }}) + "\\n")
if "max_connections" in query:
    print("100")
elif "pg_stat_activity" in query:
    print("5")
else:
    print("ok")
"""
    for name, source in {
        "systemctl": SYSTEMCTL,
        "systemd-run": HOST_SYSTEMD_RUN,
        "pgrep": PGREP,
        "kubectl": FORBIDDEN,
        "docker": FORBIDDEN,
        "psql": psql_shim,
    }.items():
        shim = bin_dir / name
        shim.write_text(source)
        shim.chmod(0o755)

    config_path.write_text(
        f"state_dir = {json.dumps(str(state_dir))}\n"
        f'bind = "127.0.0.1:{daemon_port}"\n'
        "kubernetes = false\n"
        "pressure_relief = false\n"
        "auto_update = false\n"
        "[ceilings]\nload1_max = 1000000\nmem_available_min_gib = 0\n\n"
        "[stores.pg-direct]\n"
        'kind = "postgres"\n'
        f'url = "postgresql://cobox:{secret}@127.0.0.1:5432/postgres"\n'
    )
    env = _base_env(root, config_path, url, bin_dir, units_dir)

    added = _run_cobox(
        env,
        "app",
        "add",
        str(repo),
        "--config",
        str(config_path),
        "--postgres",
        "pg-direct",
        "--json",
    )
    assert added.returncode == 0, added.stderr

    # Verify must redact credentials in output
    verified = _run_cobox(env, "app", "verify", "minimal", "--config", str(config_path), "--json")
    assert verified.returncode == 0, verified.stderr
    assert secret not in verified.stdout
    assert secret not in verified.stderr
    assert "***" in verified.stdout

    # Daemon probes PostgreSQL directly via `psql` without docker/kubectl and without leaking secret
    with _isolated_daemon(root, config_path, url, env):
        response = httpx.get(f"{url}/api/status", timeout=5)
        assert response.status_code == 200
        assert secret not in response.text
        payload = response.json()
        pg_reading = next(s for s in payload["stores"] if s["name"] == "pg-direct")
        assert pg_reading["pg_client_backends"] == 5
        assert pg_reading["pg_max_connections"] == 100

    calls = [json.loads(line) for line in psql_log.read_text().splitlines() if line.strip()]
    assert calls
    for call in calls:
        assert all(secret not in arg for arg in call["argv"])
        assert call["pgpassword"] == secret
        assert "-d" in call["argv"]
        assert "postgresql://cobox@127.0.0.1:5432/postgres" in call["argv"]
