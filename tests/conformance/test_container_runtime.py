"""Black-box conformance tests for ContainerStack (`runtime: container`, ADR 0027 Section 1).

NEVER import `cobox` from this file. Exercises only the CLI, HTTP API, Git worktrees,
and PATH shims (`docker`, `systemctl`, `systemd-run`).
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

CONTAINER_SYSTEMD_RUN = r"""#!/usr/bin/env python3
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

FAKE_DOCKER_SHIM = r"""#!/usr/bin/env python3
import fcntl
import json
import os
import sys
import uuid
from pathlib import Path

state_path = Path(os.environ["CONFORMANCE_DOCKER_STATE"])
log_path = Path(os.environ["CONFORMANCE_DOCKER_LOG"])
lock_path = state_path.with_suffix(".lock")
state_path.parent.mkdir(parents=True, exist_ok=True)


def load_state():
    if state_path.exists():
        return json.loads(state_path.read_text())
    return {
        "networks": {
            "bridge": {
                "Name": "bridge",
                "Driver": "bridge",
                "Labels": {},
                "IPAM": {"Config": [{"Subnet": "172.17.0.0/16"}]},
            },
            "shared-pg-net": {
                "Name": "shared-pg-net",
                "Driver": "bridge",
                "Labels": {},
                "IPAM": {"Config": [{"Subnet": "10.200.0.0/24"}]},
            },
        },
        "containers": {},
        "images": {},
    }


def save_state(data):
    tmp = state_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2))
    tmp.replace(state_path)


def find_container(data, ref):
    if ref in data["containers"]:
        return ref, data["containers"][ref]
    for cid, info in data["containers"].items():
        if info["Name"].lstrip("/") == ref.lstrip("/") or cid.startswith(ref):
            return cid, info
    return None, None


with lock_path.open("a") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    args = sys.argv[1:]
    with log_path.open("a") as log:
        log.write(json.dumps(args) + "\n")
    data = load_state()

    if args[:2] == ["network", "create"]:
        labels = {}
        driver = "bridge"
        i = 2
        while i < len(args) - 1:
            if args[i] == "--driver":
                driver = args[i + 1]
                i += 2
            elif args[i] == "--label":
                k, v = args[i + 1].split("=", 1)
                labels[k] = v
                i += 2
            else:
                i += 1
        name = args[-1]
        if name in data["networks"]:
            print(f"Error response from daemon: network {name} already exists", file=sys.stderr)
            sys.exit(1)
        data["networks"][name] = {
            "Name": name,
            "Driver": driver,
            "Labels": labels,
            "IPAM": {"Config": [{"Subnet": "10.200.1.0/24"}]},
        }
        save_state(data)
        print(f"net-{name}")
        sys.exit(0)

    if args[:2] == ["network", "inspect"]:
        out = []
        for name in args[2:]:
            if name not in data["networks"]:
                print(f"Error: No such network: {name}", file=sys.stderr)
                sys.exit(1)
            net = dict(data["networks"][name])
            net["Containers"] = {
                cid: {"Name": info["Name"].lstrip("/")}
                for cid, info in data["containers"].items()
                if name in info["NetworkSettings"]["Networks"] and info["State"]["Running"]
            }
            out.append(net)
        print(json.dumps(out))
        sys.exit(0)

    if args[:2] == ["network", "rm"]:
        name = args[2]
        if name not in data["networks"]:
            print(f"Error: No such network: {name}", file=sys.stderr)
            sys.exit(1)
        del data["networks"][name]
        save_state(data)
        print(name)
        sys.exit(0)

    if args[:2] == ["network", "ls"]:
        label_flt = None
        driver_flt = None
        i = 2
        while i < len(args):
            if args[i] == "--filter" and i + 1 < len(args):
                flt = args[i + 1]
                if flt.startswith("label="):
                    label_flt = flt.removeprefix("label=")
                elif flt.startswith("driver="):
                    driver_flt = flt.removeprefix("driver=")
                i += 2
            else:
                i += 1
        for name, net in sorted(data["networks"].items()):
            if driver_flt and net.get("Driver") != driver_flt:
                continue
            if label_flt:
                k, _, v = label_flt.partition("=")
                if net.get("Labels", {}).get(k) != v:
                    continue
            print(name)
        sys.exit(0)

    if args[:2] == ["network", "connect"]:
        if "--alias" in args:
            print("generic alias forbidden", file=sys.stderr)
            sys.exit(99)
        net_name, ref = args[2], args[3]
        if net_name not in data["networks"]:
            print(f"Error: No such network: {net_name}", file=sys.stderr)
            sys.exit(1)
        cid, info = find_container(data, ref)
        if not cid:
            print(f"Error: No such container: {ref}", file=sys.stderr)
            sys.exit(1)
        if net_name in info["NetworkSettings"]["Networks"]:
            print(
                f"Error response from daemon: endpoint already exists in network {net_name}",
                file=sys.stderr,
            )
            sys.exit(1)
        info["NetworkSettings"]["Networks"][net_name] = {"Aliases": [cid[:12]]}
        save_state(data)
        sys.exit(0)

    if args[:1] == ["run"]:
        name = None
        network = "bridge"
        restart = ""
        labels = {}
        ports = {}
        mounts = []
        i = 1
        while i < len(args) - 1:
            flag = args[i]
            if flag == "-d":
                i += 1
            elif flag == "--name":
                name = args[i + 1]
                i += 2
            elif flag == "--network":
                network = args[i + 1]
                i += 2
            elif flag.startswith("--restart="):
                restart = flag.split("=", 1)[1]
                i += 1
            elif flag == "--restart":
                restart = args[i + 1]
                i += 2
            elif flag == "--label":
                k, v = args[i + 1].split("=", 1)
                labels[k] = v
                i += 2
            elif flag == "-p":
                spec = args[i + 1]
                parts = spec.split(":")
                if len(parts) == 3:
                    host_ip, host_port, ctr_port = parts
                else:
                    host_ip, host_port, ctr_port = "0.0.0.0", parts[0], parts[1]
                ports[f"{ctr_port}/tcp"] = [{"HostIp": host_ip, "HostPort": host_port}]
                i += 2
            elif flag == "-v":
                src, dst = args[i + 1].split(":", 1)
                mounts.append({"Type": "bind", "Source": src, "Destination": dst})
                i += 2
            else:
                i += 1
        image = args[-1]
        cid = uuid.uuid4().hex + uuid.uuid4().hex
        cname = name or cid[:12]
        data["containers"][cid] = {
            "Id": cid,
            "Name": f"/{cname}",
            "Image": image,
            "Config": {"Image": image, "Labels": labels, "Volumes": {}},
            "HostConfig": {
                "RestartPolicy": {"Name": restart, "MaximumRetryCount": 0},
                "PortBindings": ports,
            },
            "NetworkSettings": {"Networks": {network: {"Aliases": []}}, "Ports": ports},
            "Mounts": mounts,
            "State": {"Running": True, "ExitCode": 0, "OOMKilled": False},
        }
        save_state(data)
        print(cid)
        sys.exit(0)

    if args[:1] == ["ps"]:
        net_flt = None
        label_flts = []
        i = 1
        while i < len(args):
            if args[i] == "--filter" and i + 1 < len(args):
                flt = args[i + 1]
                if flt.startswith("network="):
                    net_flt = flt.removeprefix("network=")
                elif flt.startswith("label="):
                    k, _, v = flt.removeprefix("label=").partition("=")
                    label_flts.append((k, v))
                i += 2
            else:
                i += 1
        for cid, info in data["containers"].items():
            if net_flt is not None and net_flt not in info["NetworkSettings"]["Networks"]:
                continue
            labels = (info.get("Config") or {}).get("Labels") or {}
            if any(labels.get(k) != v for k, v in label_flts):
                continue
            print(cid)
        sys.exit(0)

    if args[:2] == ["image", "inspect"]:
        image = args[2]
        print(json.dumps([data["images"].get(image, {"Config": {"Volumes": {}}})]))
        sys.exit(0)

    if args[:1] == ["inspect"]:
        cid, info = find_container(data, args[-1])
        if not cid:
            print(f"Error: No such object: {args[-1]}", file=sys.stderr)
            sys.exit(1)
        print(json.dumps([info]))
        sys.exit(0)

    if args[:1] == ["stop"]:
        cid, info = find_container(data, args[-1])
        if not cid:
            print(f"Error: No such container: {args[-1]}", file=sys.stderr)
            sys.exit(1)
        info["State"]["Running"] = False
        info["State"]["ExitCode"] = 0
        info["State"]["OOMKilled"] = False
        save_state(data)
        print(cid)
        sys.exit(0)

    if args[:1] == ["start"]:
        cid, info = find_container(data, args[-1])
        if not cid:
            print(f"Error: No such container: {args[-1]}", file=sys.stderr)
            sys.exit(1)
        info["State"]["Running"] = True
        save_state(data)
        print(cid)
        sys.exit(0)

    if args[:1] == ["rm"]:
        cid, _ = find_container(data, args[-1])
        if not cid:
            print(f"Error: No such container: {args[-1]}", file=sys.stderr)
            sys.exit(1)
        del data["containers"][cid]
        save_state(data)
        print(cid)
        sys.exit(0)

    if args[:1] == ["pause"]:
        print("docker pause is forbidden", file=sys.stderr)
        sys.exit(99)

    print(f"unexpected docker command: {args}", file=sys.stderr)
    sys.exit(99)
"""

CONTAINER_ADAPTER = """#!/usr/bin/env python3
import json
import os
import subprocess
import sys
from pathlib import Path

args = sys.argv[1:]
cmd = args[0] if args else ""
instance = args[args.index("--instance") + 1] if "--instance" in args else "dummy"
revision = subprocess.run(
    ["git", "rev-parse", "HEAD"], capture_output=True, text=True
).stdout.strip() or "unknown"
port = int(os.environ.get("CTR_PORT", "18881"))
net_name = f"ctr-{instance}"
ctr_name = f"ctr-{instance}-web"

if cmd == "describe":
    print(json.dumps({
        "schema": 1,
        "namespace": net_name,
        "release": net_name,
        "app_host": "127.0.0.1",
        "base_url": f"http://127.0.0.1:{port}",
        "ingress_url": f"http://127.0.0.1:{port}",
        "ports": {"http": port},
        "databases": {},
        "qdrant": None,
        "runtime": "container",
    }))
    sys.exit(0)

if cmd == "start":
    network = os.environ["COBOX_CONTAINER_NETWORK"]
    daemon_id = os.environ["COBOX_DAEMON_ID"]
    deployment_uid = os.environ["COBOX_DEPLOYMENT_UID"]
    restart = os.environ.get("CTR_RESTART_POLICY", "no")
    bind_ip = os.environ.get("CTR_BIND_IP", "127.0.0.1")
    argv = [
        "docker", "run", "-d",
        "--name", ctr_name,
        "--network", network,
        "--restart", restart,
        "-p", f"{bind_ip}:{port}:8080",
        "--label", f"cobox/daemon={daemon_id}",
        "--label", f"cobox/deployment={deployment_uid}",
        "--label", "cobox/managed-by=cobox",
        "ctrapp:test",
    ]
    subprocess.run(argv, check=True)
    # Record observed Cobox environment variables for conformance assertions.
    (Path.cwd() / ".ctr-start-env.json").write_text(json.dumps({
        k: v for k, v in os.environ.items() if k.startswith("COBOX_")
    }))
    # Exit 0 immediately — dockerd supervises the container directly (ADR 0027).
    sys.exit(0)

if cmd == "ready":
    inspected = subprocess.run(["docker", "inspect", ctr_name], capture_output=True, text=True)
    running = False
    if inspected.returncode == 0:
        data = json.loads(inspected.stdout)
        running = bool(data and data[0].get("State", {}).get("Running"))
    print(json.dumps({
        "schema": 1,
        "state": "ready" if running else "starting",
        "reason": None if running else "container not running",
        "revision": revision,
        "configuration_default": True,
        "configuration_fingerprint": "sha256:ctr",
        "build_identity": f"ctr:{revision}",
    }))
    sys.exit(0)

if cmd == "stop":
    # Let Cobox's ContainerStack.destroy_stack remove stamped containers and anchor network last.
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


def _create_container_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    (repo / "cobox.yaml").write_text(
        "schema: 1\n"
        "app: ctrapp\n"
        "runtime: container\n"
        "adapter: [python3, adapter.py]\n"
        "capabilities: [pause]\n"
    )
    adapter = repo / "adapter.py"
    adapter.write_text(CONTAINER_ADAPTER)
    adapter.chmod(0o755)
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", "cobox.yaml", "adapter.py")
    _git(repo, "commit", "-qm", "Container runtime app")
    rev = _git(repo, "rev-parse", "HEAD")
    _git(repo, "update-ref", "refs/remotes/origin/main", rev)
    return rev


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _run_cobox(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["cobox", *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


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


def _setup_sandbox(tmp_path: Path, *, name: str = "sandbox"):
    root = tmp_path / name
    repo = tmp_path / f"{name}-repo"
    rev = _create_container_repo(repo)
    daemon_port = _free_port()
    app_port = _free_port()
    url = f"http://127.0.0.1:{daemon_port}"
    state_dir = root / "home/.local/state/cobox"
    config_path = root / "config.toml"
    units_dir = root / "units"
    bin_dir = root / "bin"
    units_dir.mkdir(parents=True)
    bin_dir.mkdir(parents=True)

    psql_shim = (
        "#!/usr/bin/env python3\n"
        "import sys\n"
        "q = sys.stdin.read()\n"
        "print('100' if 'max_connections' in q else '1' if 'pg_stat_activity' in q else 'ok')\n"
    )
    for shim_name, source in {
        "systemctl": SYSTEMCTL,
        "systemd-run": CONTAINER_SYSTEMD_RUN,
        "pgrep": PGREP,
        "kubectl": FORBIDDEN,
        "docker": FAKE_DOCKER_SHIM,
        "psql": psql_shim,
    }.items():
        shim = bin_dir / shim_name
        shim.write_text(source)
        shim.chmod(0o755)

    config_path.write_text(
        f"state_dir = {json.dumps(str(state_dir))}\n"
        'daemon_id = "c123"\n'
        f'bind = "127.0.0.1:{daemon_port}"\n'
        "kubernetes = false\n"
        "pressure_relief = false\n"
        "auto_update = false\n"
        "[ceilings]\nload1_max = 1000000\nmem_available_min_gib = 0\n\n"
        "[stores.shared-pg]\n"
        'kind = "postgres"\n'
        'url = "postgresql://cobox@127.0.0.1:5432/postgres"\n'
        'network = "shared-pg-net"\n'
    )
    docker_state = root / "docker-state.json"
    docker_log = root / "docker-calls.jsonl"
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
        CONFORMANCE_DOCKER_STATE=str(docker_state),
        CONFORMANCE_DOCKER_LOG=str(docker_log),
        CTR_PORT=str(app_port),
        PATH=f"{bin_dir}:{Path(sys.executable).parent}:{os.environ['PATH']}",
    )
    return root, repo, rev, config_path, url, env, docker_state, docker_log


def test_container_runtime_deploy_pause_resume_and_destroy_end_to_end(tmp_path: Path):
    root, repo, rev, config_path, url, env, docker_state, docker_log = _setup_sandbox(tmp_path)

    # 1. Register and verify the container-runtime app with a store declaring `network`.
    added = _run_cobox(
        env,
        "app",
        "add",
        str(repo),
        "--config",
        str(config_path),
        "--postgres",
        "shared-pg",
        "--json",
    )
    assert added.returncode == 0, added.stderr + added.stdout
    assert json.loads(added.stdout)["runtime"] == "container"

    verified = _run_cobox(env, "app", "verify", "ctrapp", "--config", str(config_path), "--json")
    assert verified.returncode == 0, verified.stderr + verified.stdout
    verify_payload = json.loads(verified.stdout)
    assert verify_payload["ok"] is True
    assert verify_payload["runtime"] == "container"
    assert any(c["name"] == "runtime" and c["ok"] for c in verify_payload["checks"])

    # 2. Full lifecycle: deploy -> pause -> resume -> destroy against fake docker shim.
    with _isolated_daemon(root, url, env):
        deployed = _run_cobox(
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
        assert deployed.returncode == 0, deployed.stderr + deployed.stdout
        dep = json.loads(deployed.stdout)["deployment"]
        instance = dep["instance"]
        namespace = dep["namespace"]
        assert dep["state"] == "ready"
        assert dep["runtime"] == "container"

        # Verify anchor network was created with Cobox labels and container is running.
        state = json.loads(docker_state.read_text())
        assert namespace in state["networks"]
        assert state["networks"][namespace]["Labels"] == {
            "cobox/daemon": "c123",
            "cobox/deployment": dep["uid"],
            "cobox/managed-by": "cobox",
        }
        assert len(state["containers"]) == 1
        cid, cinfo = next(iter(state["containers"].items()))
        assert cinfo["State"]["Running"] is True

        # Verify Cobox passed container network + store network env vars to `start`.
        start_env = json.loads((Path(dep["checkout_path"]) / ".ctr-start-env.json").read_text())
        assert start_env["COBOX_CONTAINER_NETWORK"] == namespace
        assert start_env["COBOX_DAEMON_ID"] == "c123"
        assert start_env["COBOX_DEPLOYMENT_UID"] == dep["uid"]
        assert start_env["COBOX_POSTGRES_NETWORK"] == "shared-pg-net"
        assert start_env["COBOX_STORE_NETWORKS"] == "shared-pg-net"

        # Verify Cobox automatically attached the container to the bound shared store network
        # with no generic alias, and used `docker inspect --type container`.
        assert "shared-pg-net" in cinfo["NetworkSettings"]["Networks"]
        docker_calls = [json.loads(line) for line in docker_log.read_text().splitlines() if line]
        assert any(call == ["network", "connect", "shared-pg-net", cid] for call in docker_calls)
        assert any(call[:3] == ["inspect", "--type", "container"] for call in docker_calls)

        # Active leased deployment refuses pause with an actionable next: hint.
        active_pause = _run_cobox(env, "pause", instance, "--json")
        assert active_pause.returncode != 0
        active_msg = active_pause.stdout + active_pause.stderr
        assert "is active" in active_msg
        assert "next:" in active_msg

        # Release lease so pause can proceed cleanly.
        lease_id = json.loads(deployed.stdout)["lease"]["id"]
        rel = _run_cobox(env, "release", lease_id)
        assert rel.returncode == 0, rel.stderr

        # Pause stops container via `docker stop` (never `docker pause`), keeping network.
        paused = _run_cobox(env, "pause", instance, "--json")
        assert paused.returncode == 0, paused.stderr + paused.stdout
        assert json.loads(paused.stdout)["deployment"]["state"] == "paused"
        state = json.loads(docker_state.read_text())
        assert state["containers"][cid]["State"]["Running"] is False
        assert namespace in state["networks"]
        docker_calls = [json.loads(line) for line in docker_log.read_text().splitlines() if line]
        assert any(call[:1] == ["stop"] for call in docker_calls)
        assert not any(call[:1] == ["pause"] for call in docker_calls)

        # Resume starts the recorded container via `docker start` and returns to ready.
        resumed = _run_cobox(env, "resume", instance, "--json")
        assert resumed.returncode == 0, resumed.stderr + resumed.stdout
        assert json.loads(resumed.stdout)["deployment"]["state"] == "ready"
        state = json.loads(docker_state.read_text())
        assert state["containers"][cid]["State"]["Running"] is True

        # Destroy removes container and removes anchor bridge network last.
        destroyed = _run_cobox(env, "--json", "destroy", instance)
        assert destroyed.returncode == 0, destroyed.stderr + destroyed.stdout
        assert json.loads(destroyed.stdout)["state"] == "gone"
        state = json.loads(docker_state.read_text())
        assert state["containers"] == {}
        assert namespace not in state["networks"]
        assert not Path(dep["checkout_path"]).exists()


def test_container_runtime_deploy_refuses_policy_violations(tmp_path: Path):
    root, repo, rev, config_path, url, env, docker_state, _docker_log = _setup_sandbox(
        tmp_path, name="policy-sandbox"
    )
    env["CTR_BIND_IP"] = "0.0.0.0"
    added = _run_cobox(env, "app", "add", str(repo), "--config", str(config_path), "--json")
    assert added.returncode == 0, added.stderr

    with _isolated_daemon(root, url, env):
        failed = _run_cobox(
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
        assert failed.returncode != 0
        combined = failed.stdout + failed.stderr
        assert "127.0.0.1" in combined
        # Owned violating container must be stopped immediately (not left exposed on 0.0.0.0).
        state = json.loads(docker_state.read_text())
        assert len(state["containers"]) == 1
        cinfo = next(iter(state["containers"].values()))
        assert cinfo["State"]["Running"] is False
