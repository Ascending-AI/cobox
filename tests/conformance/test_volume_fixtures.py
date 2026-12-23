"""Black-box conformance tests for A4.1 store-agnostic CoW volume fixtures (ADR 0027).

NEVER import `cobox` from this file. Exercises only the CLI, HTTP API, Git worktrees,
real filesystem volumes, and PATH shims.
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

from .shims import FORBIDDEN, PGREP

ROOT = Path(__file__).resolve().parents[2]

VOLUME_SYSTEMD_RUN = r"""#!/usr/bin/env python3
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

VOLUME_SYSTEMCTL = r"""#!/usr/bin/env python3
import json
import os
import shlex
import signal
import sys
import time
from pathlib import Path

args = sys.argv[1:]
assert args[:1] == ["--user"], f"unexpected systemctl call: {args}"
state = Path(os.environ["CONFORMANCE_UNITS"])
operation = args[1]
if operation == "is-system-running":
    print("running")
    raise SystemExit(0)
if operation == "list-units":
    raise SystemExit(0)
assert operation in {"show", "stop"}, f"unexpected systemctl call: {args}"
unit = args[-1] if args[2] in {"-p", "--no-block"} else args[2]
path = state / f"{unit.removesuffix('.service')}.json"
if not path.exists():
    assert operation == "show"
    print("LoadState=not-found")
    raise SystemExit(0)
item = json.loads(path.read_text())

def alive(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    # A process reaped between open and read raises ProcessLookupError (ESRCH).
    except (FileNotFoundError, ProcessLookupError, IndexError):
        return False

if operation == "show" and "Environment" in args:
    print(shlex.join(f"{key}={value}" for key, value in item.get("environment", {}).items()))
    raise SystemExit(0)
if operation == "show" and "ExecStart" in args:
    print("ExecStart={ argv[]=" + shlex.join(item.get("command", [])) + " ; }")
    for key in ("StandardOutput", "StandardError"):
        print(key + "=" + item.get("properties", {}).get(key, ""))
    raise SystemExit(0)
if operation == "show" and "--value" in args and "LoadState" in args:
    print("not-found" if Path(item.get("exit_path", "/nonexistent")).exists() else "loaded")
    raise SystemExit(0)
if operation == "stop":
    if item.get("pid"):
        leader = item["pid"]
        signaled_child = False
        for proc in Path("/proc").iterdir():
            if not proc.name.isdecimal():
                continue
            pid = int(proc.name)
            if pid == leader:
                continue
            try:
                stat_text = (proc / "stat").read_text()
                fields = stat_text.rsplit(")", 1)[1].split()
                if int(fields[1]) == leader or int(fields[2]) == leader:
                    os.kill(pid, signal.SIGTERM)
                    signaled_child = True
            except (FileNotFoundError, ProcessLookupError, PermissionError, IndexError, ValueError):
                continue
        if not signaled_child:
            try:
                os.killpg(leader, signal.SIGTERM)
            except ProcessLookupError:
                pass
        exit_file = Path(item.get("exit_path") or "/nonexistent")
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if exit_file.exists() or not alive(leader):
                break
            time.sleep(0.05)
        if alive(leader):
            try:
                os.killpg(leader, signal.SIGKILL)
            except ProcessLookupError:
                pass
        # Invoke systemd ExecStopPost hook with SERVICE_RESULT / EXIT_CODE / EXIT_STATUS.
        exec_stop_post = (item.get("properties") or {}).get("ExecStopPost", "")
        if exec_stop_post:
            import subprocess

            hook_cmd = shlex.split(exec_stop_post.lstrip("-"))
            hook_env = os.environ.copy()
            if exit_file.exists():
                raw = exit_file.read_text().strip()
                if raw == "0":
                    hook_env.update(
                        SERVICE_RESULT="success", EXIT_CODE="exited", EXIT_STATUS="0"
                    )
                elif raw == "137":
                    hook_env.update(
                        SERVICE_RESULT="exit-code", EXIT_CODE="exited", EXIT_STATUS="137"
                    )
                else:
                    hook_env.update(
                        SERVICE_RESULT="exit-code", EXIT_CODE="exited", EXIT_STATUS=raw or "1"
                    )
            else:
                hook_env.update(
                    SERVICE_RESULT="timeout", EXIT_CODE="killed", EXIT_STATUS="KILL"
                )
            subprocess.run(hook_cmd, env=hook_env, check=False)
    item["stopped"] = True
    path.write_text(json.dumps(item))
    raise SystemExit(0)

exit_path = Path(item.get("exit_path") or "/nonexistent")
code = int(exit_path.read_text().strip()) if exit_path.exists() else 0
killed = (
    not item.get("stopped")
    and not exit_path.exists()
    and item.get("pid")
    and not alive(item["pid"])
)
active = not item.get("stopped") and not exit_path.exists() and not killed
failed = killed or (exit_path.exists() and code != 0)
print("LoadState=loaded")
print(f"ActiveState={'active' if active else 'failed' if failed else 'inactive'}")
print(f"SubState={'running' if active else 'dead'}")
print(f"MainPID={item['pid'] if active else 0}")
if killed:
    print("Result=signal")
    print("ExecMainCode=2")
    print("ExecMainStatus=15")
elif exit_path.exists() and code != 0:
    print("Result=exit-code")
    print("ExecMainCode=1")
    print(f"ExecMainStatus={code}")
else:
    print("Result=success")
    print("ExecMainCode=1")
    print("ExecMainStatus=0")
"""

LOGINCTL_OK = """#!/usr/bin/env python3
print("yes")
"""

VOLUME_APP_ADAPTER = r"""#!/usr/bin/env python3
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

args = sys.argv[1:]
cmd = args[0] if args else ""
sub = args[1] if len(args) > 1 and cmd == "fixture" else ""
instance = args[args.index("--instance") + 1] if "--instance" in args else "dummy"
revision = (
    subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    or "unknown"
)

def _port_for(name: str) -> int:
    digest = int(hashlib.sha256(name.encode()).hexdigest()[:4], 16)
    return 24000 + (digest % 5000)

if cmd == "describe":
    port = _port_for(instance)
    print(json.dumps({
        "schema": 1,
        "namespace": f"volapp-{instance}",
        "release": f"volapp-{instance}",
        "app_host": "127.0.0.1",
        "base_url": f"http://127.0.0.1:{port}",
        "ingress_url": f"http://127.0.0.1:{port}",
        "ports": {"http": port},
        "databases": {},
        "qdrant": None,
        "volumes": {"data": {"mount": "/var/lib/volapp/data"}},
    }))
    sys.exit(0)

if cmd == "start":
    data_dir = os.environ.get("COBOX_VOLUME_DATA")
    if not data_dir:
        print("COBOX_VOLUME_DATA missing", file=sys.stderr)
        sys.exit(1)
    vol_path = Path(data_dir)
    vol_path.mkdir(parents=True, exist_ok=True)
    (vol_path / "started-by.txt").write_text(f"{instance}\n")
    (Path.cwd() / ".vol-path").write_text(str(vol_path))
    (Path.cwd() / ".vol-running").write_text(f"{instance}:{revision}\n")
    stop_code = int((Path.cwd() / ".stop-exit-code").read_text().strip()) if (
        Path.cwd() / ".stop-exit-code"
    ).exists() else int(os.environ.get("VOLAPP_STOP_EXIT_CODE", "0"))

    def _on_term(_signum, _frame):
        sys.exit(stop_code)

    signal.signal(signal.SIGTERM, _on_term)
    while True:
        time.sleep(0.2)

if cmd == "ready":
    running = (Path.cwd() / ".vol-running").exists()
    print(json.dumps({
        "schema": 1,
        "state": "ready" if running else "starting",
        "reason": None if running else "waiting for start",
        "revision": revision,
        "configuration_default": True,
        "configuration_fingerprint": "sha256:volapp",
        "build_identity": f"volapp:{revision}",
    }))
    sys.exit(0)

if cmd == "stop":
    (Path.cwd() / ".vol-running").unlink(missing_ok=True)
    print(json.dumps({"schema": 1, "warnings": []}))
    sys.exit(0)

if cmd == "identity":
    print(json.dumps({
        "schema": 1,
        "identity": "build:volapp001",
        "paths": ["adapter.py"],
        "migrations_tree": "MISSING",
    }))
    sys.exit(0)

if cmd == "fixture" and sub == "recipe":
    recipe = args[args.index("--recipe") + 1]
    print(json.dumps({
        "schema": 1,
        "recipe": {"name": recipe},
        "manual": False,
        "state_file": "state.json",
        "timeouts": {"setup_s": 60, "prepare_s": 60, "verify_s": 60, "inputs_s": 60},
    }))
    sys.exit(0)

if cmd == "fixture" and sub == "inputs":
    print(json.dumps({
        "schema": 1,
        "inputs": "sha256:vol-corpus-v1",
        "summary": "vol-smoke corpus v1",
    }))
    sys.exit(0)

if cmd == "fixture" and sub == "setup":
    artifacts = Path(args[args.index("--artifacts") + 1])
    (artifacts / "setup.ok").write_text("ok\n")
    print(json.dumps({"schema": 1, "ok": True, "reason": None, "details": {}}))
    sys.exit(0)

if cmd == "fixture" and sub == "prepare":
    artifacts = Path(args[args.index("--artifacts") + 1])
    vol_path = Path((Path.cwd() / ".vol-path").read_text().strip())
    print("prepare-progress: step 1 importing companies", file=sys.stderr, flush=True)
    print(
        "prepare-db: postgresql://appuser:topsecretpw@127.0.0.1:5432/appdb",
        file=sys.stderr,
        flush=True,
    )
    gate = os.environ.get("VOLAPP_PREPARE_GATE")
    if gate:
        gate_path = Path(gate)
        deadline = time.monotonic() + 20.0
        while not gate_path.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
    print("prepare-progress: step 2 settling", file=sys.stderr, flush=True)
    (vol_path / "corpus.txt").write_text("ingested-corpus-payload\n")
    (artifacts / "state.json").write_text(json.dumps({"corpus": "vol-smoke", "ready": True}))
    print(json.dumps({"schema": 1, "ok": True, "reason": None, "details": {"ingested": 1}}))
    sys.exit(0)

if cmd == "fixture" and sub == "verify":
    vol_path = Path((Path.cwd() / ".vol-path").read_text().strip())
    ok = (vol_path / "corpus.txt").is_file() and (
        (vol_path / "corpus.txt").read_text().strip() == "ingested-corpus-payload"
    )
    print("verify-progress: smoke query passed", file=sys.stderr, flush=True)
    print(json.dumps({
        "schema": 1,
        "ok": ok,
        "reason": None if ok else "corpus.txt missing from volume",
        "details": {"verified": ok},
        "smoke": {"ok": ok},
    }))
    sys.exit(0)

if cmd == "fixture" and sub == "evidence":
    print(json.dumps({"schema": 1, "ok": True, "reason": None, "evidence": {"vol_ok": True}}))
    sys.exit(0)

if cmd == "fixture" and sub == "check":
    artifacts_list = [args[i + 1] for i in range(len(args)) if args[i] == "--artifacts"]
    print(json.dumps({
        "schema": 1,
        "fixtures": [
            {
                "artifacts": item,
                "compatible": True,
                "blockers": [],
                "qdrant_index_additions": [],
            }
            for item in artifacts_list
        ],
    }))
    sys.exit(0)

if cmd == "fixture" and sub == "attach-state":
    directory = Path(args[args.index("--dir") + 1])
    state_file = directory / "state.json"
    print(json.dumps({"schema": 1, "state_file": str(state_file)}))
    sys.exit(0)

if cmd == "fixture" and sub == "check-attached":
    vol_path = Path((Path.cwd() / ".vol-path").read_text().strip())
    ok = (vol_path / "corpus.txt").is_file() and (
        (vol_path / "corpus.txt").read_text().strip() == "ingested-corpus-payload"
    )
    print(json.dumps({
        "schema": 1,
        "status": "passed" if ok else "failed",
        "checks": {"corpus_present": ok},
        "reason": None if ok else "corpus missing in cloned volume",
    }))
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


def _create_volume_repo(repo: Path, *, stop_exit_code: int = 0) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    (repo / "cobox.yaml").write_text(
        "schema: 1\n"
        "app: volapp\n"
        "runtime: host\n"
        "adapter: [python3, adapter.py]\n"
        "capabilities: [fixtures]\n"
    )
    adapter = repo / "adapter.py"
    adapter.write_text(VOLUME_APP_ADAPTER)
    adapter.chmod(0o755)
    files = ["cobox.yaml", "adapter.py"]
    if stop_exit_code != 0:
        (repo / ".stop-exit-code").write_text(f"{stop_exit_code}\n")
        files.append(".stop-exit-code")
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", *files)
    _git(repo, "commit", "-qm", "Volume fixture conformance app")
    rev = _git(repo, "rev-parse", "HEAD")
    _git(repo, "update-ref", "refs/remotes/origin/main", rev)
    return rev


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _make_env(
    root: Path, config_path: Path, url: str, bin_dir: Path, units_dir: Path
) -> dict[str, str]:
    bin_dir.mkdir(parents=True, exist_ok=True)
    units_dir.mkdir(parents=True, exist_ok=True)
    for name, source in (
        ("kubectl", FORBIDDEN),
        ("psql", FORBIDDEN),
        ("docker", FORBIDDEN),
        ("pgrep", PGREP),
        ("systemctl", VOLUME_SYSTEMCTL),
        ("systemd-run", VOLUME_SYSTEMD_RUN),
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
    (root / "home").mkdir(exist_ok=True)
    return env


def _run_cobox(env: dict[str, str], *args: str, code: int = 0) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [sys.executable, "-m", "cobox", *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == code, (
        f"cobox {' '.join(args)} exited {result.returncode} (expected {code})\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    return result


@contextmanager
def _isolated_daemon(root: Path, url: str, env: dict[str, str]):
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
            raise RuntimeError("daemon did not become ready")
        yield
    finally:
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGTERM)
        with suppress(subprocess.TimeoutExpired):
            process.wait(timeout=10)
        log.close()


def _wait_fixture_terminal(env: dict[str, str], fixture_id: str, timeout: float = 45.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        res = _run_cobox(env, "fixture", "show", fixture_id, "--json")
        last = json.loads(res.stdout)
        if last.get("state") in {"ready", "failed", "retired"}:
            return last
        time.sleep(0.25)
    raise AssertionError(f"fixture {fixture_id} did not reach terminal state: {last}")


def test_init_cow_image_and_doctor_storage_cli_contract(tmp_path: Path) -> None:
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    cfg_path = tmp_path / "config.toml"
    cow_root = tmp_path / "volumes"
    cfg_path.write_text(
        f'state_dir = "{tmp_path / "state"}"\n'
        'daemon_id = "c101"\n'
        f'bind = "127.0.0.1:{port}"\n'
        "kubernetes = false\n"
        "auto_update = false\n"
        "[ceilings]\n"
        "load1_max = 1000000\n"
        "mem_available_min_gib = 0\n"
        "[storage]\n"
        f'cow_root = "{cow_root}"\n'
        'driver = "auto"\n'
        'fallback = "warn"\n'
    )
    env = _make_env(tmp_path, cfg_path, url, tmp_path / "bin", tmp_path / "units")

    # Offline `cobox init --cow-image --json` creates no files and prints complete systemd plan.
    img = tmp_path / "out" / "cobox-cow.img"
    mnt = tmp_path / "out" / "volumes"
    plan = json.loads(
        _run_cobox(
            env,
            "init",
            "--cow-image",
            "--image-path",
            str(img),
            "--mount-path",
            str(mnt),
            "--size-gib",
            "25",
            "--config",
            str(cfg_path),
            "--json",
        ).stdout
    )
    assert plan["ok"] is True
    assert not img.exists()
    assert not mnt.exists()
    assert "Before=docker.service" in plan["mount_unit"]
    assert "Options=loop,user_subvol_rm_allowed,discard=async,noatime" in plan["mount_unit"]
    assert "cobox-cow-fstrim.timer" in plan["script"]
    assert "chown " in plan["script"]

    # `cobox doctor --json` reports storage check and warns/advises `cobox init --cow-image`
    # when cow_root is on non-CoW storage (or ok if host happens to run Btrfs/XFS).
    doc = json.loads(_run_cobox(env, "doctor", "--config", str(cfg_path), "--json").stdout)
    checks = {item["name"]: item for item in doc["checks"]}
    assert "storage" in checks
    assert checks["storage"]["status"] in {"ok", "warn"}
    if checks["storage"]["status"] == "warn":
        assert "cobox init --cow-image" in checks["storage"]["next"]

    # Explicitly setting driver = "copy" with fallback = "warn" must warn in doctor.
    cfg_copy = tmp_path / "copy.toml"
    cfg_copy.write_text(
        f'state_dir = "{tmp_path / "state"}"\n'
        'daemon_id = "c102"\n'
        f'bind = "127.0.0.1:{port}"\n'
        "kubernetes = false\n"
        "auto_update = false\n"
        "[ceilings]\n"
        "load1_max = 1000000\n"
        "mem_available_min_gib = 0\n"
        "[storage]\n"
        f'cow_root = "{cow_root}"\n'
        'driver = "copy"\n'
        'fallback = "warn"\n'
    )
    doc_copy = json.loads(_run_cobox(env, "doctor", "--config", str(cfg_copy), "--json").stdout)
    copy_chk = {item["name"]: item for item in doc_copy["checks"]}["storage"]
    assert copy_chk["status"] == "warn"
    assert copy_chk["next"] == "cobox init --cow-image"


def test_volume_fixture_deploy_capture_clone_drift_gc_and_rm(tmp_path: Path) -> None:
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    repo = tmp_path / "volapp-repo"
    rev = _create_volume_repo(repo)
    cow_root = tmp_path / "cow-volumes"
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f'state_dir = "{tmp_path / "state"}"\n'
        'daemon_id = "v101"\n'
        f'bind = "127.0.0.1:{port}"\n'
        "kubernetes = false\n"
        "pressure_relief = false\n"
        "auto_update = false\n"
        "[ceilings]\n"
        "load1_max = 1000000\n"
        "mem_available_min_gib = 0\n"
        "[storage]\n"
        f'cow_root = "{cow_root}"\n'
        'driver = "copy"\n'
        'fallback = "warn"\n'
        "[apps.volapp]\n"
        f'repository = "{repo}"\n'
    )
    env = _make_env(tmp_path, cfg_path, url, tmp_path / "bin", tmp_path / "units")

    with _isolated_daemon(tmp_path, url, env):
        # 1. Deploy without fixture -> creates stamped volume and passes COBOX_VOLUME_DATA.
        dep = json.loads(
            _run_cobox(
                env,
                "deploy",
                "--instance",
                "v1",
                "--rev",
                rev,
                "--fork",
                "--source",
                str(repo),
                "--json",
            ).stdout
        )
        deployment = dep["deployment"]
        assert deployment["state"] == "ready"
        assert "data" in deployment["volumes"]
        vol_v1 = deployment["volumes"]["data"]
        v1_wrapper = Path(vol_v1["path"])
        v1_data = Path(vol_v1["data_path"])
        assert (v1_wrapper / "cobox-owner.json").is_file()
        stamp = json.loads((v1_wrapper / "cobox-owner.json").read_text())
        assert stamp["daemon"] == "v101"
        assert stamp["deployment"] == deployment["uid"]
        assert stamp["volume"] == "data"
        assert (v1_data / "started-by.txt").read_text().strip() == "v101-v1"

        # Destroy v1 -> drops its stamped volume cleanly.
        _run_cobox(env, "destroy", "v101-v1")
        assert not v1_wrapper.exists()

        # 2. Build a volume-only fixture (zero Postgres/Qdrant/K8s).
        build_res = json.loads(
            _run_cobox(
                env,
                "--json",
                "fixture",
                "build",
                "--recipe",
                "vol-smoke",
                "--rev",
                rev,
                "--source",
                str(repo),
            ).stdout
        )
        fixture_id = build_res["fixture"]["id"]
        fx = _wait_fixture_terminal(env, fixture_id)
        assert fx["state"] == "ready", f"fixture build failed: {fx}"
        assert "data" in fx["volumes"]
        fx_vol = fx["volumes"]["data"]
        assert fx_vol["backend"] == "copy"
        assert fx_vol["immutability"] == "posix-ro"
        assert "non-CoW" in (fx_vol["warning"] or "")
        fx_wrapper = Path(fx_vol["path"])
        fx_corpus = Path(fx_vol["data_path"]) / "corpus.txt"
        assert (fx_wrapper / "cobox-owner.json").is_file()
        assert fx_corpus.read_text().strip() == "ingested-corpus-payload"
        assert (fx_corpus.stat().st_mode & 0o222) == 0

        # 3. Deploy with --fixture -> clones fixture volume & surfaces copy warning in drift.
        dep2 = json.loads(
            _run_cobox(
                env,
                "deploy",
                "--instance",
                "v2",
                "--rev",
                rev,
                "--fork",
                "--source",
                str(repo),
                "--fixture",
                fixture_id,
                "--json",
            ).stdout
        )
        assert dep2["deployment"]["state"] == "ready"
        assert "non-CoW copy backend" in dep2["fixture_drift"]["summary"]
        v2_data = Path(dep2["deployment"]["volumes"]["data"]["data_path"])
        assert (v2_data / "corpus.txt").read_text().strip() == "ingested-corpus-payload"
        # Mutating clone must not affect immutable fixture volume.
        (v2_data / "corpus.txt").write_text("changed-in-v2\n")
        assert fx_corpus.read_text().strip() == "ingested-corpus-payload"

        # 4. Plant unstamped & foreign-stamped dirs under cow_root -> GC reports without touching.
        unstamped = cow_root / "deployments" / "stranger" / "data"
        (unstamped / "data").mkdir(parents=True)
        foreign = cow_root / "deployments" / "uid-foreign" / "data"
        (foreign / "data").mkdir(parents=True)
        (foreign / "cobox-owner.json").write_text(
            json.dumps(
                {
                    "daemon": "f999",
                    "deployment": "uid-foreign",
                    "kind": "deployment",
                    "volume": "data",
                    "cow_root": str(cow_root.resolve()),
                    "driver": "copy",
                }
            )
            + "\n"
        )
        gc_res = json.loads(_run_cobox(env, "gc", "--json").stdout)
        assert unstamped.exists()
        assert foreign.exists()
        unclaimed_by_name = {item["name"]: item for item in gc_res["unclaimed"]}
        assert str(unstamped) in unclaimed_by_name
        assert str(foreign) in unclaimed_by_name
        assert unclaimed_by_name[str(foreign)]["owner"] == "f999"

        # 5. Destroy v2 and remove fixture -> drops deployment volume and RO fixture volume.
        _run_cobox(env, "destroy", "v101-v2")
        assert not Path(dep2["deployment"]["volumes"]["data"]["path"]).exists()
        _run_cobox(env, "fixture", "rm", fixture_id)
        assert not fx_wrapper.exists()


def test_volume_fixture_capture_refuses_unclean_sigkill_exit(tmp_path: Path) -> None:
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    repo = tmp_path / "volapp-dirty-repo"
    # Simulate a stack killed by SIGKILL (exit 137) on stop.
    rev = _create_volume_repo(repo, stop_exit_code=137)
    cow_root = tmp_path / "cow-volumes"
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f'state_dir = "{tmp_path / "state"}"\n'
        'daemon_id = "v102"\n'
        f'bind = "127.0.0.1:{port}"\n'
        "kubernetes = false\n"
        "pressure_relief = false\n"
        "auto_update = false\n"
        "[ceilings]\n"
        "load1_max = 1000000\n"
        "mem_available_min_gib = 0\n"
        "[storage]\n"
        f'cow_root = "{cow_root}"\n'
        'driver = "copy"\n'
        'fallback = "warn"\n'
        "[apps.volapp]\n"
        f'repository = "{repo}"\n'
    )
    env = _make_env(tmp_path, cfg_path, url, tmp_path / "bin", tmp_path / "units")

    with _isolated_daemon(tmp_path, url, env):
        build_res = json.loads(
            _run_cobox(
                env,
                "--json",
                "fixture",
                "build",
                "--recipe",
                "vol-smoke",
                "--rev",
                rev,
                "--source",
                str(repo),
            ).stdout
        )
        fixture_id = build_res["fixture"]["id"]
        fx = _wait_fixture_terminal(env, fixture_id)
        assert fx["state"] == "failed", f"expected build to fail on exit 137, got: {fx}"
        notes = fx.get("notes") or ""
        assert "137" in notes or "SIGKILL" in notes or "did not exit cleanly" in notes
        assert fx["volumes"] == {}


def test_volume_fixture_copy_cap_refusal_reports_size_not_missing_deployment(
    tmp_path: Path,
) -> None:
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    repo = tmp_path / "volapp-cap-repo"
    rev = _create_volume_repo(repo)
    cow_root = tmp_path / "cow-volumes"
    cfg_path = tmp_path / "config.toml"

    def _write_cfg(cap_bytes: int) -> None:
        cfg_path.write_text(
            f'state_dir = "{tmp_path / "state"}"\n'
            'daemon_id = "v103"\n'
            f'bind = "127.0.0.1:{port}"\n'
            "kubernetes = false\n"
            "pressure_relief = false\n"
            "auto_update = false\n"
            "[ceilings]\n"
            "load1_max = 1000000\n"
            "mem_available_min_gib = 0\n"
            "[storage]\n"
            f'cow_root = "{cow_root}"\n'
            'driver = "copy"\n'
            'fallback = "warn"\n'
            f"copy_cap_bytes = {cap_bytes}\n"
            "[apps.volapp]\n"
            f'repository = "{repo}"\n'
        )

    _write_cfg(1024 * 1024)
    env = _make_env(tmp_path, cfg_path, url, tmp_path / "bin", tmp_path / "units")

    # 1. Build a small fixture while under cap.
    with _isolated_daemon(tmp_path, url, env):
        build_res = json.loads(
            _run_cobox(
                env,
                "--json",
                "fixture",
                "build",
                "--recipe",
                "vol-smoke",
                "--rev",
                rev,
                "--source",
                str(repo),
            ).stdout
        )
        fixture_id = build_res["fixture"]["id"]
        fx = _wait_fixture_terminal(env, fixture_id)
        assert fx["state"] == "ready", f"fixture build failed: {fx}"

    # 2. Restart isolated daemon with a tiny copy_cap_bytes (4 bytes) so clone refuses.
    _write_cfg(4)
    with _isolated_daemon(tmp_path, url, env):
        proc = _run_cobox(
            env,
            "deploy",
            "--instance",
            "capped",
            "--rev",
            rev,
            "--fork",
            "--source",
            str(repo),
            "--fixture",
            fixture_id,
            "--json",
            code=1,
        )
        payload = json.loads(proc.stdout)
        detail = payload.get("detail") or ""
        assert "copy_cap_bytes" in detail, f"expected copy_cap_bytes in detail, got: {payload}"
        assert "does not exist" not in detail, f"404 masked copy-cap refusal: {payload}"
        assert payload.get("next_command") == "cobox init --cow-image"
        # Clean rollback: no orphaned deployment row or volume wrapper.
        deployments = json.loads(_run_cobox(env, "ls", "--json").stdout)
        assert all(d["instance"] != "v103-capped" for d in deployments)


def test_fixture_build_job_logs_stream_live_and_retain_prepare_stderr(tmp_path: Path) -> None:
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    repo = tmp_path / "volapp-logs-repo"
    rev = _create_volume_repo(repo)
    cow_root = tmp_path / "cow-volumes"
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f'state_dir = "{tmp_path / "state"}"\n'
        'daemon_id = "v104"\n'
        f'bind = "127.0.0.1:{port}"\n'
        "kubernetes = false\n"
        "pressure_relief = false\n"
        "auto_update = false\n"
        "[ceilings]\n"
        "load1_max = 1000000\n"
        "mem_available_min_gib = 0\n"
        "[storage]\n"
        f'cow_root = "{cow_root}"\n'
        'driver = "copy"\n'
        'fallback = "warn"\n'
        "[apps.volapp]\n"
        f'repository = "{repo}"\n'
    )
    gate = tmp_path / "prepare.release"
    env = _make_env(tmp_path, cfg_path, url, tmp_path / "bin", tmp_path / "units")
    env["VOLAPP_PREPARE_GATE"] = str(gate)

    with _isolated_daemon(tmp_path, url, env):
        build_res = json.loads(
            _run_cobox(
                env,
                "--json",
                "fixture",
                "build",
                "--recipe",
                "vol-smoke",
                "--rev",
                rev,
                "--source",
                str(repo),
            ).stdout
        )
        fixture_id = build_res["fixture"]["id"]
        job_id = build_res["job"]["id"]

        # While fixture prepare is still blocked on the gate, `cobox job logs` must already
        # show the live prepare progress and build stage headers.
        live_logs = ""
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            live_logs = _run_cobox(env, "job", "logs", job_id).stdout
            if "prepare-progress: step 1 importing companies" in live_logs:
                break
            time.sleep(0.1)
        assert "prepare-progress: step 1 importing companies" in live_logs, (
            f"expected live prepare stderr while running, got:\n{live_logs}"
        )
        assert "running fixture prepare" in live_logs
        assert "topsecretpw" not in live_logs
        assert "postgresql://appuser:***@127.0.0.1:5432/appdb" in live_logs

        # Release fixture prepare and wait for the build to succeed.
        gate.write_text("continue\n")
        fx = _wait_fixture_terminal(env, fixture_id)
        assert fx["state"] == "ready", f"fixture build failed: {fx}"

        # Wait for the build job itself to reach succeeded.
        job_deadline = time.monotonic() + 15.0
        job_state = None
        while time.monotonic() < job_deadline:
            job_state = json.loads(_run_cobox(env, "job", "show", job_id, "--json").stdout)["state"]
            if job_state == "succeeded":
                break
            time.sleep(0.1)
        assert job_state == "succeeded", f"expected succeeded build job, got {job_state!r}"

        # After success, `cobox job logs <build_job_id>` retains prepare/verify stderr and stages.
        final_logs = _run_cobox(env, "job", "logs", job_id).stdout
        assert "prepare-progress: step 1 importing companies" in final_logs
        assert "prepare-progress: step 2 settling" in final_logs
        assert "verify-progress: smoke query passed" in final_logs
        assert f"building fixture {fixture_id}" in final_logs
        assert f"fixture {fixture_id} marked ready" in final_logs
        assert f"fixture build complete: {fixture_id}" in final_logs
        assert "topsecretpw" not in final_logs
        assert "postgresql://appuser:***@127.0.0.1:5432/appdb" in final_logs
