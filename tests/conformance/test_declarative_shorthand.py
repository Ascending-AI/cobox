"""Black-box conformance tests for declarative schema 1 cobox.yaml shorthand (ADR 0027 Section 4).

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

SHORTHAND_SYSTEMD_RUN = r"""#!/usr/bin/env python3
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
        },
        "containers": {},
        "images": {
            "fake-db:1": {"Config": {"Volumes": {"/var/cache/db": {}}}},
            "busybox:1.36": {"Config": {"Volumes": {}}},
        },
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

    if args[:1] == ["build"]:
        tag = args[args.index("-t") + 1]
        data["images"][tag] = {"Config": {"Volumes": {"/tmp": {}}}}
        save_state(data)
        print(f"built {tag}")
        sys.exit(0)

    if args[:2] == ["image", "inspect"]:
        img = args[2]
        if img not in data["images"]:
            print(f"Error: No such image: {img}", file=sys.stderr)
            sys.exit(1)
        print(json.dumps([data["images"][img]]))
        sys.exit(0)

    if args[:2] == ["image", "ls"]:
        for img in sorted(data["images"]):
            print(img)
        sys.exit(0)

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
            "IPAM": {"Config": [{"Subnet": "10.201.1.0/24"}]},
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
        for name in sorted(data["networks"]):
            print(name)
        sys.exit(0)

    if args[:1] == ["run"]:
        import shutil as _shutil

        name = None
        network = "bridge"
        alias = None
        restart = ""
        user_spec = ""
        ephemeral = False
        entrypoint = None
        labels = {}
        ports = {}
        mounts = []
        tmpfs = {}
        envs = []
        i = 1
        while i < len(args):
            flag = args[i]
            if flag in {"-d", "--init"}:
                i += 1
            elif flag == "--rm":
                ephemeral = True
                i += 1
            elif flag.startswith("--pull="):
                i += 1
            elif flag == "--name":
                name = args[i + 1]
                i += 2
            elif flag == "--network":
                network = args[i + 1]
                i += 2
            elif flag == "--network-alias":
                alias = args[i + 1]
                i += 2
            elif flag == "--user":
                user_spec = args[i + 1]
                i += 2
            elif flag in {"--cap-drop", "--cap-add", "--security-opt"}:
                i += 2
            elif flag == "--entrypoint":
                entrypoint = args[i + 1]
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
                host_ip, host_port, ctr_port = args[i + 1].split(":")
                ports[f"{ctr_port}/tcp"] = [{"HostIp": host_ip, "HostPort": host_port}]
                i += 2
            elif flag == "-v":
                parts = args[i + 1].split(":")
                src, dst = parts[0], parts[1]
                mounts.append({"Type": "bind", "Source": src, "Destination": dst})
                i += 2
            elif flag == "--tmpfs":
                # Real Docker records `--tmpfs` in HostConfig.Tmpfs (issue #201), not .Mounts!
                tmpfs[args[i + 1]] = ""
                i += 2
            elif flag == "-e":
                envs.append(args[i + 1])
                i += 2
            elif flag.startswith("--add-host="):
                i += 1
            else:
                image = flag
                break
        if ephemeral and entrypoint == "sh":
            # Execute the hardened cleanup helper against the bind-mounted /target host dir.
            target_mount = next(
                (m["Source"] for m in mounts if m["Destination"] == "/target"), None
            )
            if not target_mount:
                print("missing /target bind mount", file=sys.stderr)
                sys.exit(1)
            os.environ.pop("CONFORMANCE_SIMULATE_FOREIGN_UID", None)
            for child in list(Path(target_mount).iterdir()):
                if child.is_dir() and not child.is_symlink():
                    _shutil.rmtree(child)
                else:
                    child.unlink()
            sys.exit(0)
        cid = uuid.uuid4().hex + uuid.uuid4().hex
        cname = name or cid[:12]
        img_vols = (data["images"].get(image, {}).get("Config") or {}).get("Volumes") or {}
        data["containers"][cid] = {
            "Id": cid,
            "Name": f"/{cname}",
            "Image": image,
            "Config": {
                "Image": image,
                "Labels": labels,
                "Volumes": img_vols,
                "Env": envs,
                "User": user_spec,
            },
            "HostConfig": {
                "RestartPolicy": {"Name": restart, "MaximumRetryCount": 0},
                "PortBindings": ports,
                "Tmpfs": tmpfs,
            },
            "NetworkSettings": {
                "Networks": {network: {"Aliases": [alias] if alias else []}},
                "Ports": ports,
            },
            "Mounts": mounts,
            "State": {"Running": True, "ExitCode": 0, "OOMKilled": False, "Pid": 0},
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

    if args[:1] == ["inspect"]:
        ref = args[-1]
        cid, info = find_container(data, ref)
        if not cid:
            print(f"Error: No such container: {ref}", file=sys.stderr)
            sys.exit(1)
        print(json.dumps([info]))
        sys.exit(0)

    if args[:1] == ["exec"]:
        ref = args[1]
        cid, info = find_container(data, ref)
        if not cid or not info["State"]["Running"]:
            print(f"Error: container {ref} not running", file=sys.stderr)
            sys.exit(1)
        sys.exit(0)

    if args[:1] == ["stop"]:
        ref = args[-1]
        cid, info = find_container(data, ref)
        if not cid:
            print(f"Error: No such container: {ref}", file=sys.stderr)
            sys.exit(1)
        info["State"]["Running"] = False
        info["State"]["ExitCode"] = 0
        save_state(data)
        print(cid)
        sys.exit(0)

    if args[:1] == ["start"]:
        ref = args[-1]
        cid, info = find_container(data, ref)
        if not cid:
            print(f"Error: No such container: {ref}", file=sys.stderr)
            sys.exit(1)
        info["State"]["Running"] = True
        save_state(data)
        print(cid)
        sys.exit(0)

    if args[:1] == ["rm"]:
        ref = args[-1]
        cid, _ = find_container(data, ref)
        if not cid:
            print(f"Error: No such container: {ref}", file=sys.stderr)
            sys.exit(1)
        del data["containers"][cid]
        save_state(data)
        print(cid)
        sys.exit(0)

    print(f"unexpected docker call: {args}", file=sys.stderr)
    sys.exit(99)
"""

HOST_SERVER_SCRIPT = r"""#!/usr/bin/env python3
import json
import os
import signal
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

port = int(os.environ["COBOX_PORT_WEB"])
data_dir = Path(os.environ["COBOX_VOLUME_DATA"])
info = {
    "instance": os.environ["COBOX_INSTANCE"],
    "app": os.environ["COBOX_APP"],
    "port": port,
    "volume": str(data_dir),
    "checkout": os.environ["COBOX_CHECKOUT"],
    "mode": os.environ.get("APP_MODE", ""),
}
(data_dir / "started.json").write_text(json.dumps(info))


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            body = json.dumps(info).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args):
        pass


server = HTTPServer(("127.0.0.1", port), Handler)


def _stop(*_args):
    sys.exit(0)


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)
server.serve_forever()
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
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            if process.poll() is not None:
                log.close()
                raise RuntimeError(
                    f"isolated daemon exited early ({process.returncode}): "
                    f"{(root / 'daemon.log').read_text(errors='replace')}"
                )
            try:
                resp = httpx.get(f"{url}/api/version", timeout=1)
                if resp.status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.1)
        else:
            log.close()
            raise RuntimeError(
                f"isolated daemon did not become reachable: "
                f"{(root / 'daemon.log').read_text(errors='replace')}"
            )
        yield
    finally:
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGTERM)
        with suppress(subprocess.TimeoutExpired):
            process.wait(timeout=5)
        if process.poll() is None:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=5)
        log.close()
        units_dir = root / "units"
        if units_dir.is_dir():
            for unit_file in units_dir.glob("*.json"):
                with suppress(OSError, ValueError):
                    pid = json.loads(unit_file.read_text()).get("pid")
                    if isinstance(pid, int) and pid > 1:
                        with suppress(ProcessLookupError):
                            os.killpg(pid, signal.SIGTERM)


def _setup_sandbox(tmp_path: Path, *, daemon_id: str, with_docker: bool = False):
    root = tmp_path / "sandbox"
    home = root / "home"
    shims = root / "shims"
    units = root / "units"
    state = root / "state"
    for directory in (home, shims, units, state):
        directory.mkdir(parents=True, exist_ok=True)

    scripts = {
        "kubectl": FORBIDDEN,
        "psql": FORBIDDEN,
        "pgrep": PGREP,
        "systemd-run": SHORTHAND_SYSTEMD_RUN,
        "systemctl": SYSTEMCTL,
    }
    if with_docker:
        scripts["docker"] = FAKE_DOCKER_SHIM
    else:
        scripts["docker"] = FORBIDDEN
    for name, body in scripts.items():
        path = shims / name
        path.write_text(body)
        path.chmod(0o755)

    daemon_port = _free_port()
    url = f"http://127.0.0.1:{daemon_port}"
    cfg_path = root / "config.toml"
    cfg_path.write_text(
        f'daemon_id = "{daemon_id}"\n'
        f'bind = "127.0.0.1:{daemon_port}"\n'
        f'state_dir = "{state}"\n'
        "kubernetes = false\n"
        "pressure_relief = false\n"
        "[ceilings]\n"
        "load1_max = 1000000\n"
        "mem_available_min_gib = 0\n"
        "[storage]\n"
        'fallback = "allow"\n'
        "[ports]\n"
        "shorthand_min = 26000\n"
        "shorthand_max = 26999\n"
    )
    venv_bin = str(Path(sys.executable).parent)
    env = {
        "PATH": f"{shims}:{venv_bin}:{os.environ.get('PATH', '')}",
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(home / ".config"),
        "XDG_STATE_HOME": str(home / ".local/state"),
        "COBOX_CONFIG": str(cfg_path),
        "COBOX_URL": url,
        "CONFORMANCE_UNITS": str(units),
        "CONFORMANCE_DISCOVERY": str(root / "discover-on"),
        "CONFORMANCE_DOCKER_STATE": str(root / "docker-state.json"),
        "CONFORMANCE_DOCKER_LOG": str(root / "docker-calls.jsonl"),
    }
    return root, cfg_path, url, env


def test_declarative_host_app_end_to_end(tmp_path: Path):
    """Zero-adapter declarative runtime: host app: add, verify, deploy, warm share, destroy."""
    root, cfg_path, url, env = _setup_sandbox(tmp_path, daemon_id="dh01", with_docker=False)
    repo = tmp_path / "host-shorthand-repo"
    repo.mkdir()
    (repo / "cobox.yaml").write_text(
        "schema: 1\n"
        "app: declhost\n"
        "runtime: host\n"
        "volumes:\n"
        "  data: {}\n"
        "processes:\n"
        "  web:\n"
        "    command: [python3, server.py]\n"
        "    env:\n"
        '      APP_MODE: "declarative-host"\n'
        "    ports: [web]\n"
        "    volumes: [data]\n"
        "    ready:\n"
        "      http: /healthz\n"
        "      port: web\n"
    )
    server_py = repo / "server.py"
    server_py.write_text(HOST_SERVER_SCRIPT)
    server_py.chmod(0o755)
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", "cobox.yaml", "server.py")
    _git(repo, "commit", "-qm", "Declarative host app")
    rev = _git(repo, "rev-parse", "HEAD")
    _git(repo, "update-ref", "refs/remotes/origin/main", rev)

    # 1. cobox app add & cobox app verify (zero adapter script!)
    added = _run_cobox(env, "app", "add", str(repo), "--config", str(cfg_path), "--json")
    assert added.returncode == 0, added.stderr
    add_data = json.loads(added.stdout)
    assert add_data["app"] == "declhost"
    assert add_data["runtime"] == "host"
    assert add_data["declarative"] is True
    assert add_data["capabilities"] == ["discover", "recover"]

    verified = _run_cobox(env, "app", "verify", "declhost", "--config", str(cfg_path), "--json")
    assert verified.returncode == 0, verified.stderr
    verify_data = json.loads(verified.stdout)
    assert verify_data["ok"] is True
    assert verify_data["declarative"] is True

    # 2. Deploy, live HTTP verification, warm share, destroy against isolated daemon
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
            "--json",
        )
        assert deployed.returncode == 0, f"stdout={deployed.stdout}\nstderr={deployed.stderr}"
        dep_data = json.loads(deployed.stdout)
        deployment = dep_data["deployment"]
        instance = deployment["instance"]
        assert deployment["state"] == "ready"
        assert deployment["runtime"] == "host"
        assert deployment["configuration_default"] is True
        assert deployment["configuration_fingerprint"].startswith("sha256:")
        port = deployment["ports"]["web"]
        assert 26000 <= port <= 26999
        assert deployment["base_url"] == f"http://127.0.0.1:{port}"
        assert deployment["ingress_url"] == f"http://127.0.0.1:{port}"

        # Live HTTP check proves the real process ran with fixed COBOX_* env & volume!
        live = httpx.get(f"{deployment['base_url']}/healthz", timeout=5)
        assert live.status_code == 200
        body = live.json()
        assert body["instance"] == instance
        assert body["app"] == "declhost"
        assert body["port"] == port
        assert body["mode"] == "declarative-host"
        vol_data_dir = Path(body["volume"])
        assert (vol_data_dir / "started.json").is_file()
        assert (vol_data_dir.parent / "cobox-owner.json").is_file()

        # Warm share reuses the live deployment without starting a second one!
        shared = _run_cobox(
            env,
            "deploy",
            "--rev",
            rev,
            "--fork",
            "--source",
            str(repo),
            "--owner",
            "bob",
            "--json",
        )
        assert shared.returncode == 0, f"stdout={shared.stdout}\nstderr={shared.stderr}"
        share_data = json.loads(shared.stdout)
        assert share_data["action"] == "share"
        assert share_data["deployment"]["instance"] == instance

        # Release active leases, then destroy cleanly stops host runner & removes fork + volume.
        for lease_id in (dep_data["lease"]["id"], share_data["lease"]["id"]):
            released = _run_cobox(env, "release", lease_id)
            assert released.returncode == 0, released.stderr
        destroyed = _run_cobox(env, "--json", "destroy", instance)
        assert destroyed.returncode == 0, f"stdout={destroyed.stdout}\nstderr={destroyed.stderr}"
        assert json.loads(destroyed.stdout)["state"] == "gone"
        assert not vol_data_dir.parent.exists()


def test_declarative_container_app_end_to_end(tmp_path: Path):
    """Zero-adapter declarative container app: add, verify, deploy, share, pause/resume, destroy."""
    root, cfg_path, url, env = _setup_sandbox(tmp_path, daemon_id="dc01", with_docker=True)
    repo = tmp_path / "ctr-shorthand-repo"
    repo.mkdir()
    (repo / "Dockerfile").write_text("FROM scratch\n")
    (repo / "cobox.yaml").write_text(
        "schema: 1\n"
        "app: declctr\n"
        "runtime: container\n"
        "volumes:\n"
        "  app_data:\n"
        "    mount: /var/lib/app\n"
        "services:\n"
        "  web:\n"
        "    build: .\n"
        "    command: [serve, --port, '8080']\n"
        "    env:\n"
        '      ENV_NAME: "declarative-ctr"\n'
        "    volumes: [app_data]\n"
        "    tmpfs: [/tmp]\n"
        "    ports:\n"
        "      http: 8080\n"
        "    depends_on: [db]\n"
        "    ready:\n"
        "      exec: [check-web]\n"
        "  db:\n"
        "    image: fake-db:1\n"
        "    tmpfs: [/var/cache/db]\n"
        "    ready:\n"
        "      exec: [check-db]\n"
    )
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", "cobox.yaml", "Dockerfile")
    _git(repo, "commit", "-qm", "Declarative container app")
    rev = _git(repo, "rev-parse", "HEAD")
    _git(repo, "update-ref", "refs/remotes/origin/main", rev)

    # 1. cobox app add & cobox app verify
    added = _run_cobox(env, "app", "add", str(repo), "--config", str(cfg_path), "--json")
    assert added.returncode == 0, added.stderr
    add_data = json.loads(added.stdout)
    assert add_data["app"] == "declctr"
    assert add_data["runtime"] == "container"
    assert add_data["declarative"] is True
    assert add_data["capabilities"] == ["discover", "pause", "recover"]

    verified = _run_cobox(env, "app", "verify", "declctr", "--config", str(cfg_path), "--json")
    assert verified.returncode == 0, verified.stderr
    verify_data = json.loads(verified.stdout)
    assert verify_data["ok"] is True
    assert verify_data["declarative"] is True

    # 2. Deploy, warm share, pause, resume, destroy against isolated daemon + fake docker shim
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
            "--json",
        )
        assert deployed.returncode == 0, f"stdout={deployed.stdout}\nstderr={deployed.stderr}"
        dep_data = json.loads(deployed.stdout)
        deployment = dep_data["deployment"]
        instance = deployment["instance"]
        namespace = deployment["namespace"]
        assert deployment["state"] == "ready"
        assert deployment["runtime"] == "container"
        assert deployment["configuration_default"] is True
        assert deployment["configuration_fingerprint"].startswith("sha256:")
        port = deployment["ports"]["http"]
        assert 26000 <= port <= 26999
        assert deployment["base_url"] == f"http://127.0.0.1:{port}"

        # Inspect fake docker log: build ran, db ran BEFORE web, HostConfig.Tmpfs covered VOLUMEs!
        docker_calls = [
            json.loads(line)
            for line in (root / "docker-calls.jsonl").read_text().splitlines()
            if line.strip()
        ]
        run_calls = [c for c in docker_calls if c[:1] == ["run"]]
        assert len(run_calls) == 2
        assert run_calls[0][run_calls[0].index("--network-alias") + 1] == "db"
        assert run_calls[1][run_calls[1].index("--network-alias") + 1] == "web"
        assert "--init" in run_calls[1]
        assert "--restart=no" in run_calls[1]
        assert f"127.0.0.1:{port}:8080" in run_calls[1]

        # Warm share reuses the live container deployment!
        shared = _run_cobox(
            env,
            "deploy",
            "--rev",
            rev,
            "--fork",
            "--source",
            str(repo),
            "--owner",
            "bob",
            "--json",
        )
        assert shared.returncode == 0, f"stdout={shared.stdout}\nstderr={shared.stderr}"
        share_data = json.loads(shared.stdout)
        assert share_data["action"] == "share"
        assert share_data["deployment"]["instance"] == instance

        # Release active leases, then pause gracefully stops containers via docker stop!
        for lease_id in (dep_data["lease"]["id"], share_data["lease"]["id"]):
            released = _run_cobox(env, "release", lease_id)
            assert released.returncode == 0, released.stderr
        paused = _run_cobox(env, "pause", instance, "--json")
        assert paused.returncode == 0, f"stdout={paused.stdout}\nstderr={paused.stderr}"
        assert json.loads(paused.stdout)["deployment"]["state"] == "paused"
        docker_state = json.loads((root / "docker-state.json").read_text())
        assert len(docker_state["containers"]) == 2
        assert all(not c["State"]["Running"] for c in docker_state["containers"].values())

        # Resume starts paused containers in place via docker start!
        resumed = _run_cobox(env, "resume", instance, "--json")
        assert resumed.returncode == 0, f"stdout={resumed.stdout}\nstderr={resumed.stderr}"
        assert json.loads(resumed.stdout)["deployment"]["state"] == "ready"
        docker_state = json.loads((root / "docker-state.json").read_text())
        assert all(c["State"]["Running"] for c in docker_state["containers"].values())

        # Destroy removes containers first and anchor bridge network last!
        destroyed = _run_cobox(env, "--json", "destroy", instance)
        assert destroyed.returncode == 0, f"stdout={destroyed.stdout}\nstderr={destroyed.stderr}"
        assert json.loads(destroyed.stdout)["state"] == "gone"
        docker_state = json.loads((root / "docker-state.json").read_text())
        assert docker_state["containers"] == {}
        assert namespace not in docker_state["networks"]


def test_declarative_container_user_current_and_foreign_uid_volume_cleanup(tmp_path: Path):
    """Issue #203 black-box test: `user: current` & hardened Docker fallback on foreign-UID dir."""
    root, cfg_path, url, env = _setup_sandbox(tmp_path, daemon_id="dc02", with_docker=True)
    # Ensure `sudo` is forbidden on PATH so any attempt to invoke it fails loudly.
    sudo_shim = root / "shims" / "sudo"
    sudo_shim.write_text(FORBIDDEN)
    sudo_shim.chmod(0o755)

    # Stdlib-only sitecustomize simulates kernel EACCES on a foreign-UID nested directory
    # (never imports `cobox`).
    pyhooks = root / "pyhooks"
    pyhooks.mkdir()
    (pyhooks / "sitecustomize.py").write_text(
        "import errno, os, shutil\n"
        "from pathlib import Path\n"
        "MARKER = '.cobox-conformance-foreign-uid'\n"
        "_orig_rmtree = shutil.rmtree\n"
        "def _has_foreign(path):\n"
        "    try:\n"
        "        for _r, _d, files in os.walk(path, followlinks=False):\n"
        "            if MARKER in files:\n"
        "                return True\n"
        "    except OSError:\n"
        "        pass\n"
        "    return False\n"
        "def _guarded_rmtree(path, *args, **kwargs):\n"
        "    if os.environ.get('CONFORMANCE_SIMULATE_FOREIGN_UID') == '1' and _has_foreign(path):\n"
        "        raise PermissionError(errno.EACCES, 'Permission denied', str(path))\n"
        "    return _orig_rmtree(path, *args, **kwargs)\n"
        "shutil.rmtree = _guarded_rmtree\n",
        encoding="utf-8",
    )
    env["PYTHONPATH"] = f"{pyhooks}:{env['PYTHONPATH']}" if env.get("PYTHONPATH") else str(pyhooks)
    env["CONFORMANCE_SIMULATE_FOREIGN_UID"] = "1"

    repo = tmp_path / "ctr-user-repo"
    repo.mkdir()
    (repo / "cobox.yaml").write_text(
        "schema: 1\n"
        "app: decluid\n"
        "runtime: container\n"
        "volumes:\n"
        "  app_data:\n"
        "    mount: /var/lib/app\n"
        "services:\n"
        "  db:\n"
        "    image: fake-db:1\n"
        "    volumes: [app_data]\n"
        "    tmpfs: [/var/cache/db]\n"
        "    ready:\n"
        "      exec: [check-db]\n"
        "  web:\n"
        "    image: fake-db:1\n"
        "    user: current\n"
        "    tmpfs: [/var/cache/db]\n"
        "    ports:\n"
        "      http: 8080\n"
        "    depends_on: [db]\n"
        "    ready:\n"
        "      exec: [check-web]\n"
        "  worker:\n"
        "    image: fake-db:1\n"
        '    user: "1000:1000"\n'
        "    tmpfs: [/var/cache/db]\n"
        "    depends_on: [db]\n"
        "    ready:\n"
        "      exec: [check-worker]\n"
    )
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", "cobox.yaml")
    _git(repo, "commit", "-qm", "Declarative container app with user field")
    rev = _git(repo, "rev-parse", "HEAD")
    _git(repo, "update-ref", "refs/remotes/origin/main", rev)

    added = _run_cobox(env, "app", "add", str(repo), "--config", str(cfg_path), "--json")
    assert added.returncode == 0, added.stderr
    verified = _run_cobox(env, "app", "verify", "decluid", "--config", str(cfg_path), "--json")
    assert verified.returncode == 0, verified.stderr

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
            "--json",
        )
        assert deployed.returncode == 0, f"stdout={deployed.stdout}\nstderr={deployed.stderr}"
        dep_data = json.loads(deployed.stdout)
        deployment = dep_data["deployment"]
        instance = deployment["instance"]
        assert deployment["state"] == "ready"

        # 1. Verify `--user` passed as expected to `docker run`.
        docker_calls = [
            json.loads(line)
            for line in (root / "docker-calls.jsonl").read_text().splitlines()
            if line.strip()
        ]
        run_by_alias = {
            c[c.index("--network-alias") + 1]: c
            for c in docker_calls
            if c[:1] == ["run"] and "--network-alias" in c
        }
        assert "--user" not in run_by_alias["db"]
        assert run_by_alias["web"][run_by_alias["web"].index("--user") + 1] == (
            f"{os.getuid()}:{os.getgid()}"
        )
        assert run_by_alias["worker"][run_by_alias["worker"].index("--user") + 1] == "1000:1000"

        # 2. Plant a simulated foreign-UID nested directory inside the deployment volume's data/.
        vol_meta = deployment["volumes"]["app_data"]
        vol_wrapper = Path(vol_meta["path"])
        vol_data = Path(vol_meta["data_path"])
        nested = vol_data / "root-owned" / "deep"
        nested.mkdir(parents=True)
        (nested / "payload.dat").write_text("owned-by-root", encoding="utf-8")
        (nested / ".cobox-conformance-foreign-uid").write_text("1", encoding="utf-8")

        # 3. Release lease and destroy: Cobox must use the hardened Docker helper fallback!
        released = _run_cobox(env, "release", dep_data["lease"]["id"])
        assert released.returncode == 0, released.stderr
        destroyed = _run_cobox(env, "--json", "destroy", instance)
        assert destroyed.returncode == 0, f"stdout={destroyed.stdout}\nstderr={destroyed.stderr}"
        assert json.loads(destroyed.stdout)["state"] == "gone"
        assert not vol_wrapper.exists()

        # 4. Inspect fake docker log to verify strict hardening and mount scoping.
        all_calls = [
            json.loads(line)
            for line in (root / "docker-calls.jsonl").read_text().splitlines()
            if line.strip()
        ]
        helper_calls = [c for c in all_calls if c[:2] == ["run", "--rm"]]
        assert len(helper_calls) == 1, f"expected 1 cleanup helper call, got: {all_calls}"
        helper = helper_calls[0]
        assert "--pull=never" in helper
        assert helper[helper.index("--network") + 1] == "none"
        assert helper[helper.index("--user") + 1] == "0:0"
        assert helper[helper.index("--cap-drop") + 1] == "ALL"
        cap_adds = [helper[i + 1] for i, tok in enumerate(helper) if tok == "--cap-add"]
        assert cap_adds == ["DAC_OVERRIDE", "FOWNER"]
        assert helper[helper.index("--security-opt") + 1] == "no-new-privileges"
        assert helper[helper.index("--entrypoint") + 1] == "sh"
        assert helper[helper.index("-v") + 1] == f"{vol_data.resolve()}:/target:rw"
        assert f"{vol_wrapper.resolve()}:/target" not in " ".join(helper)
        assert "cobox-owner.json" not in " ".join(helper)
        assert "cobox-owner.json" not in " ".join(helper)
        assert helper[-3:] == [
            "busybox:1.36",
            "-c",
            "rm -rf -- /target/* /target/.[!.]* /target/..?*",
        ]
