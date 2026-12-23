#!/usr/bin/env python3
"""Offline app with per-command overrides from FAKEAPP_OVERRIDES JSON.

Each override accepts json, exit_code, sleep, stdout, stderr, read_stdin,
echo_env, echo_argv, record_pid and child_pid. No Cobox imports or infrastructure.
"""

import json
import os
import subprocess
import sys
import time

# The fake app starts on every adapter call, so its startup time adds up across the suite:
# urllib.request and pathlib are skipped on the hot path; git runs only for `ready`.


def _checkout_revision():
    return (
        subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        or "fake-revision"
    )


def answers(argv):
    def flag(name):
        return argv[argv.index(name) + 1]

    artifacts = [argv[i + 1] for i, arg in enumerate(argv) if arg == "--artifacts"]
    instance = flag("--instance") if "--instance" in argv else "dummy"
    # Only `ready` reports the checkout's revision; other answers never spawn git.
    revision = _checkout_revision() if argv[:1] == ["ready"] else "fake-revision"
    return {
        "diagnose": {"state": "fake failure snapshot"},
        "describe": {
            "namespace": f"fake-{instance}",
            "release": f"fake-{instance}",
            "app_host": f"{instance}.test",
            "base_url": f"http://{instance}.test",
            "ingress_url": "http://127.0.0.1:8088",
            "ports": {"web": 12345},
            "databases": {
                "product": f"fake_{instance.replace('-', '_')}",
                "audit": f"audit_{instance.replace('-', '_')}",
            },
            "qdrant": None,
        },
        "discover": {"stacks": []},
        "start": None,
        "ready": {
            "progress": None,
            "waiting": None,
            "state": "ready",
            "revision": revision,
            "configuration_default": True,
            "build_identity": "fake-build",
            "configuration_fingerprint": "sha256:fake",
            "qdrant_url": "http://shared-qdrant:6333",
        },
        "stop": {"warnings": []},
        "retry": {"retried": []},
        "recover check": {
            "allowed": True,
            "reason": "fake start can rerun",
            "evidence": {},
            "owned_ports": [],
        },
        "retarget check": {
            "allowed": True,
            "evidence": {},
            "expected_configuration_fingerprint": "sha256:fake",
        },
        "retarget apply": {
            "revision": flag("--revision") if "--revision" in argv else "fake-revision",
            "build_identity": "fake-build",
            "configuration_fingerprint": "sha256:fake",
        },
        "provider-check": {"result": "ok", "routes": []},
        "identity": {
            "identity": "fake:abc",
            "paths": ["input.txt", "adapter.py"],
            "migrations_tree": "MISSING",
        },
        "fixture recipe": {
            "recipe": {"name": "fake", "state_file": "state.json"},
            "manual": False,
            "state_file": "state.json",
            "timeouts": {"setup_s": 10, "prepare_s": 10, "verify_s": 10},
        },
        "fixture inputs": {"inputs": "sha256:fake-inputs", "summary": "fake corpus"},
        "fixture setup": {"ok": True, "details": {}},
        "fixture prepare": {"ok": True, "details": {}},
        "fixture verify": {"ok": True, "details": {}, "smoke": {"result_count": 1}},
        "fixture attach-state": {
            "state_file": os.path.join(flag("--dir"), "state.json")
            if "--dir" in argv
            else "state.json"
        },
        "fixture evidence": {"ok": True, "evidence": {"tenant_counts": {}}},
        "fixture check": {
            "fixtures": [
                {
                    "artifacts": path,
                    "compatible": True,
                    "blockers": [],
                    "qdrant_index_additions": [],
                }
                for path in artifacts
            ]
        },
        "fixture check-attached": {"status": "passed", "checks": {}},
        "selftest": {"ok": True, "checks": [{"name": "offline", "ok": True, "detail": None}]},
    }


def main():
    argv = sys.argv[1:]
    command = " ".join(
        argv[:2] if argv and argv[0] in ("fixture", "retarget", "recover") else argv[:1]
    )
    if log := os.environ.get("FAKEAPP_LOG"):
        with open(log, "a") as stream:
            stream.write(
                json.dumps({"command": command, "argv": argv, "checkout": os.getcwd()}) + "\n"
            )
    canned = answers(argv)
    if command not in canned:
        print(f"unknown subcommand: {command}", file=sys.stderr)
        return 2
    overrides_path = os.environ.get("FAKEAPP_OVERRIDES")
    if overrides_path:
        with open(overrides_path) as stream:
            overrides = json.load(stream)
    else:
        overrides = {}
    override = overrides.get(command, {})
    if command == "ready" and "sequence" in override:
        counter = override["counter"]
        if os.path.exists(counter):
            with open(counter) as stream:
                index = int(stream.read())
        else:
            index = 0
        with open(counter, "w") as stream:
            stream.write(str(index + 1))
        override = {**override, **override["sequence"][min(index, len(override["sequence"]) - 1)]}
    if command == "fixture inputs":
        recipe = argv[argv.index("--recipe") + 1]
        override = {**override, **override.get("recipes", {}).get(recipe, {})}
        mode = "stored" if "--artifacts" in argv else "target"
        override = {**override, **override.get(mode, {})}
        if mode == "stored":
            directory = os.path.realpath(argv[argv.index("--artifacts") + 1])
            override = {**override, **override.get("artifacts", {}).get(directory, {})}
    if command == "fixture prepare" and not override.get("exit_code"):
        with open(os.path.join(argv[argv.index("--artifacts") + 1], "state.json"), "w") as stream:
            stream.write("{}")
    if "record_pid" in override:
        with open(override["record_pid"], "w") as stream:
            stream.write(str(os.getpid()))
    if "child_pid" in override:
        # The child inherits the runner's process group and stdout pipe.
        subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import os,sys,time; from pathlib import Path; "
                "Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)",
                override["child_pid"],
            ]
        )
    answer = {"schema": 1, **canned[command]} if canned[command] is not None else None
    answer = override.get("json", answer)
    if command == "retarget check" and "quiet_after" in override:
        # A scaled application clock exercises the wait contract without a long test.
        wait = float(argv[argv.index("--wait") + 1])
        elapsed = min(wait, override["quiet_after"])
        time.sleep(elapsed * override.get("time_scale", 1))
        allowed = override["quiet_after"] <= wait
        answer = {
            **answer,
            "allowed": allowed,
            "reason": override["quiet_reason" if allowed else "busy_reason"],
            "evidence": {"elapsed_seconds": elapsed},
        }
    if endpoint := override.get("http_json"):
        import urllib.request

        with urllib.request.urlopen(
            urllib.request.Request(endpoint, data=b""), timeout=5
        ) as response:
            answer = json.load(response)
    if override.get("read_stdin"):
        answer["stdin"] = sys.stdin.read()
    if "echo_env" in override:
        answer["environment"] = {key: os.environ.get(key) for key in override["echo_env"]}
    if override.get("echo_argv"):
        answer["argv"] = argv
        answer["cwd"] = os.getcwd()
    print(override.get("stderr", ""), file=sys.stderr, end="", flush=True)
    time.sleep(override.get("sleep", 0))
    if (
        command == "stop"
        and not override.get("exit_code")
        and "stdout" not in override
        and isinstance(answer, dict)
        and answer.get("schema") == 1
        and isinstance(answer.get("warnings"), list)
        and (namespace_store := os.environ.get("TEST_NAMESPACES"))
    ):
        instance = argv[argv.index("--instance") + 1]
        namespace = (
            overrides.get("describe", {}).get("json", {}).get("namespace", f"fake-{instance}")
        )
        ns_path = os.path.join(namespace_store, namespace)
        if os.path.exists(ns_path):
            os.unlink(ns_path)
    if "stdout" in override:
        print(override["stdout"], end="")
    elif answer is not None:
        print(json.dumps(answer))
    return override.get("exit_code", 0)


if __name__ == "__main__":
    sys.exit(main())
