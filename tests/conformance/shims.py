"""External command stand-ins; never load or patch Cobox code."""

KUBECTL = r"""#!/usr/bin/env python3
from datetime import UTC, datetime
import json
import os
import re
import sys
from pathlib import Path

args = sys.argv[1:]
if args[:2] == ["config", "view"]:
    if "--context=microk8s" not in args:
        raise SystemExit(1)
    print(json.dumps({
        "apiVersion": "v1", "kind": "Config", "current-context": "microk8s",
        "clusters": [{"name": "microk8s-cluster",
                      "cluster": {"server": "https://127.0.0.1:16443"}}],
        "contexts": [{"name": "microk8s",
                      "context": {"cluster": "microk8s-cluster", "user": "admin"}}],
        "users": [{"name": "admin", "user": {"token": "conformance"}}],
    }))
    raise SystemExit(0)
# Every other call must name the kubeconfig Cobox pinned in its state directory,
# as an explicit flag: some kubectl wrappers replace KUBECONFIG.
pinned = os.environ["CONFORMANCE_KUBECONFIG"]
if args[:1] != [f"--kubeconfig={pinned}"]:
    print(f"kubectl call without the pinned kubeconfig: {args}", file=sys.stderr)
    raise SystemExit(98)
args = args[1:]
if args == ["config", "current-context"]:
    print(json.loads(Path(pinned).read_text())["current-context"])
    raise SystemExit(0)
namespaces = Path(os.environ["CONFORMANCE_UNITS"]).parent / "namespaces"
namespaces.mkdir(exist_ok=True)
if args == ["create", "-f", "-"]:
    item = json.load(sys.stdin)
    path = namespaces / item["metadata"]["name"]
    if path.exists():
        print("AlreadyExists", file=sys.stderr)
        raise SystemExit(1)
    path.write_text(json.dumps(item))
    raise SystemExit(0)
if args[:2] == ["label", "namespace"]:
    path = namespaces / args[2]
    item = json.loads(path.read_text())
    labels = item["metadata"].setdefault("labels", {})
    for assignment in args[3:]:
        key,value = assignment.split("=",1)
        if key in labels and labels[key] != value:
            print("label already has a value", file=sys.stderr)
            raise SystemExit(1)
        labels[key] = value
    path.write_text(json.dumps(item))
    raise SystemExit(0)
if args[:2] == ["get", "namespace"]:
    path = namespaces / args[2]
    if path.exists():
        print(path.read_text())
        raise SystemExit(0)
    print("NotFound", file=sys.stderr)
    raise SystemExit(1)
if args[:2] == ["delete", "namespace"]:
    (namespaces / args[2]).unlink(missing_ok=True)
    raise SystemExit(0)
if (args[:3] == ["-n", "fake-cf-probe", "get"]
        and args[3] in {"deployments,statefulsets", "cronjobs", "pods"}):
    print(json.dumps({"items": []}))
    raise SystemExit(0)
if args == ["-n", "cf-startup", "get", "deployments", "--request-timeout=10s", "-o", "json"]:
    print(Path(os.environ["CONFORMANCE_DISCOVERY"]).with_name("startup-deployments.json").read_text())
elif args == ["-n", "cf-startup", "get", "replicasets", "--request-timeout=10s", "-o", "json"]:
    source_path = Path(os.environ["CONFORMANCE_DISCOVERY"]).with_name("startup-deployments.json")
    source = json.loads(source_path.read_text())
    created = datetime.now(UTC).isoformat() if source["fresh"] else "2000-01-01T00:00:00Z"
    print(json.dumps({"items": [{"metadata": {"creationTimestamp": created,
        "ownerReferences": [{"kind": "Deployment", "uid": "startup-a", "controller": True}]}}]}))
elif args == ["get", "namespaces", "--request-timeout=10s", "-o", "json"]:
    discovered = Path(os.environ["CONFORMANCE_DISCOVERY"]).exists()
    items = [{"metadata": {"name": "appa-cf-probe"}}] if discovered else []
    items += [json.loads(path.read_text()) for path in namespaces.iterdir()
              if path.name not in {item["metadata"]["name"] for item in items}]
    print(json.dumps({"items": items}))
elif args == ["-n", "appa-cf-probe", "get", "deployments,statefulsets", "-o", "json"]:
    print(json.dumps({"items": [{"metadata": {"name": "control-plane"},
                                "spec": {"replicas": 1}, "status": {"readyReplicas": 1}}]}))
elif args == ["-n", "appa-tilt-proxy", "get", "deployments", "-o", "json"]:
    print(json.dumps({"items": []}))
elif args[:4] == ["-n", "test-infra", "exec", "-i"]:
    query = sys.stdin.read().strip()
    database_path = namespaces.parent / "databases.json"
    databases = json.loads(database_path.read_text()) if database_path.exists() else {}
    if "json_agg(resource)" in query:
        print(json.dumps([dict(name=name, size_bytes=4096, connections=2, stamp=stamp or None)
              for name, stamp in databases.items()
              if name not in {"postgres", "template0", "template1"}]))
    elif query.startswith("DO $cobox_stamp$"):
        name = re.search(r"WHERE datname='([^']+)'", query)[1]
        assert name in databases
        try:
            actual = json.loads(databases.get(name) or "null")
        except ValueError:
            actual = None
        if isinstance(actual, dict) and "service" in actual:
            print("ERROR: database carries a service mark", file=sys.stderr)
            raise SystemExit(1)
        if "database ownership changed" in query:
            accepted = [json.loads(value.replace("''", "'")) for value in
                        re.findall(r"actual @> '((?:''|[^'])*)'::jsonb", query)]
            current = actual.get("cobox") if isinstance(actual, dict) else None
            if not isinstance(current, dict) or not any(
                all(key in current and current[key] == value for key, value in stamp.items())
                for stamp in accepted
            ):
                print("ERROR: database ownership changed", file=sys.stderr)
                raise SystemExit(1)
        else:
            assert not databases[name], "refused overwriting a database comment"
        _, comment = re.search(r'COMMENT ON DATABASE "([^"]+)" IS \'(.*)\';', query).groups()
        databases[name] = comment.replace("''", "'")
        database_path.write_text(json.dumps(databases))
    elif "shobj_description" in query:
        name = re.search(r"WHERE datname='([^']+)'", query)[1]
        print(databases.get(name) or "")
    elif query.startswith("SELECT datname FROM pg_database"):
        for name in re.findall(r"'([^']+)'", query):
            if name in databases:
                print(name)
    elif query.startswith("DROP DATABASE"):
        for name in re.findall(r'DROP DATABASE IF EXISTS "([^"]+)"', query):
            del databases[name]
        database_path.write_text(json.dumps(databases))
    elif query == "show max_connections":
        print(1000)
    elif query.startswith("select count(*) from pg_stat_activity"):
        print(1)
    else:
        raise SystemExit(99)
elif args == ["-n", "test-infra", "get", "pods", "-l", "app=qdrant", "-o", "json"]:
    print(json.dumps({"items": []}))
else:
    print(f"unexpected kubectl call: {args}", file=sys.stderr)
    raise SystemExit(99)
"""

PGREP = r"""#!/usr/bin/env python3
import os
import sys
from pathlib import Path

assert sys.argv[1:] == ["-af", "tilt u[p]"]
if Path(os.environ["CONFORMANCE_DISCOVERY"]).exists():
    print(f"{os.getppid()} tilt up -- --instance cf-probe")
else:
    raise SystemExit(1)
"""

SYSTEMD_RUN = r"""#!/usr/bin/env python3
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
properties = dict(arg.removeprefix("--property=").split("=", 1)
                  for arg in args if arg.startswith("--property="))
# A user unit starts with systemd's bare default PATH and does not inherit the
# caller's KUBECONFIG; --setenv applies before EnvironmentFile (real systemd order).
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
expected_kubeconfig = os.environ.get("CONFORMANCE_KUBECONFIG")
if expected_kubeconfig:
    assert env.get("KUBECONFIG") == expected_kubeconfig, f"unpinned unit: {unit}"
else:
    assert "KUBECONFIG" not in env, f"unexpected KUBECONFIG on non-k8s unit: {unit}"
# Deployment workers are accepted but do not build or create infrastructure.
if "_deploy" in command:
    item = {"pid": 0, "scheduled": True, "command": command}
else:
    assert "cobox-job" in command or "_lifecycle" in command, f"unexpected worker: {command}"
    if "cobox-job" in command:
        exit_path = command[command.index("cobox-job") + 1]
    else:
        exit_path = str(state / f"{unit}.exit")
        command = [sys.executable, "-c",
                   "import subprocess,sys; from pathlib import Path; "
                   "result=subprocess.run(sys.argv[2:]); "
                   "Path(sys.argv[1]).write_text(str(result.returncode))",
                   exit_path, *command]
    log_path = properties["StandardOutput"].removeprefix("append:")
    with open(log_path, "ab", buffering=0) as log:
        process = subprocess.Popen(command, cwd=properties.get("WorkingDirectory"),
                                   env=env, stdout=log, stderr=log, start_new_session=True)
    item = {"pid": process.pid, "exit_path": exit_path}
item["command"] = command
item["properties"] = properties
item["environment"] = {key: value for key,value in env.items()
                       if key in {"COBOX_DAEMON_ID", "COBOX_DEPLOYMENT_UID"}}
path.write_text(json.dumps(item))
"""

SYSTEMCTL = r"""#!/usr/bin/env python3
import json
import os
import signal
import sys
from pathlib import Path

args = sys.argv[1:]
assert args[0] == "--user"
state = Path(os.environ["CONFORMANCE_UNITS"])
operation = args[1]
if operation == "is-system-running":
    print("running")
    raise SystemExit(0)
if operation == "list-units":
    for path in state.glob("*.json"):
        print(f"{path.stem}.service loaded active running")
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
if operation == "show" and "LoadState" in args and "ActiveState" in args:
    print("LoadState=" + item.get("load_state", "loaded"))
    live = (not item.get("stopped") and not Path(item.get("exit_path", "/nonexistent")).exists()
            and item.get("pid") and alive(item["pid"]))
    active_state = item.get("active_state", "active" if live else "inactive")
    print("ActiveState=" + ("inactive" if item.get("stopped") else active_state))
    print("MainPID=" + str(item.get("pid", 0)))
    raise SystemExit(0)
if operation == "show" and "Environment" in args:
    import shlex
    print(shlex.join(f"{key}={value}" for key,value in item.get("environment", {}).items()))
    raise SystemExit(0)
if operation == "show" and "ExecStart" in args:
    import shlex
    print("ExecStart={ argv[]=" + shlex.join(item.get("command", [])) + " ; }")
    for key in ("StandardOutput", "StandardError"):
        print(key + "=" + item.get("properties", {}).get(key, ""))
    raise SystemExit(0)
if operation == "show" and "--value" in args and "LoadState" in args:
    print("not-found" if Path(item.get("exit_path", "/nonexistent")).exists() else "loaded")
    raise SystemExit(0)
if operation == "stop":
    if item["pid"]:
        try:
            os.killpg(item["pid"], signal.SIGTERM)
        except ProcessLookupError:
            pass
    item["stopped"] = True
    path.write_text(json.dumps(item))
    raise SystemExit(0)
exit_path = Path(item.get("exit_path", "/nonexistent"))
# The exit wrapper records every status it sees, so a recorded process that died
# without one was killed. Contract tests kill it only with SIGTERM.
killed = (not item.get("stopped") and not exit_path.exists()
          and item.get("pid") and not alive(item["pid"]))
active = not item.get("stopped") and not exit_path.exists() and not killed
print("LoadState=loaded")
print(f"ActiveState={'active' if active else 'failed' if killed else 'inactive'}")
print(f"SubState={'running' if active else 'dead'}")
print(f"MainPID={item['pid'] if active else 0}")
if killed:
    print("ExecMainCode=2")
    print("ExecMainStatus=15")
else:
    print("ExecMainCode=1")
    print(f"ExecMainStatus={exit_path.read_text().strip() if exit_path.exists() else 0}")
"""

FORBIDDEN = r"""#!/bin/sh
echo "unexpected infrastructure command: $0 $*" >&2
exit 99
"""
