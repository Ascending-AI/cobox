"""Run with the cobox checkout's Python interpreter."""

from __future__ import annotations

import json
import os
import shlex
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import httpx

from cobox.core.config import load_config
from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.lifecycle import list_operations


def command(*argv, **kwargs):
    return subprocess.run(argv, check=True, text=True, capture_output=True, **kwargs).stdout


def poll(read, accept, timeout=300):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = read()
            if accept(result):
                return result
        except (httpx.TransportError, subprocess.CalledProcessError):
            pass
        time.sleep(0.25)
    raise AssertionError("poll deadline expired")


def main():
    repo = Path(os.environ["COBOX_APP_CHECKOUT"]).resolve()
    directory = Path(tempfile.mkdtemp(prefix="cobox-lifecycle-live-"))
    print(f"Evidence: {directory}", flush=True)
    # Pass a name whose port hash is free on this box; see the runbook.
    instance = os.environ.get("COBOX_RUNBOOK_INSTANCE") or f"lc-{uuid.uuid4().hex[:8]}"
    unit = f"cobox-lifecycle-live-{uuid.uuid4().hex[:8]}"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    # The isolated daemon reads the same deployment secrets as the user's cobox.
    box_config = load_config(create=False)
    secrets_source = box_config.secrets_source
    config = directory / "config.toml"
    protected = sorted(
        stack["instance"] for stack in in_checkout(repo, box_config).discover().stacks
    )
    config_text = (
        f"state_dir = {json.dumps(str(directory / 'state'))}\n"
        f"repository = {json.dumps(str(repo))}\n"
        f"secrets_source = {json.dumps(str(secrets_source))}\n"
        f'bind = "127.0.0.1:{port}"\n'
        f"protected = {json.dumps(protected)}\n"
        'pressure_relief = false\ngc_grace = "1s"\n'
        "[ceilings]\nload1_max = 100000\nmem_available_min_gib = 0\n"
        "pg_backends_max_fraction = 1\nqdrant_memory_max_fraction = 1\n"
    )
    from dataclasses import asdict

    config_text += "[infra]\n" + "".join(
        f"{key} = {json.dumps(value)}\n"
        for key, value in asdict(box_config.infra).items()
        if value is not None
    )
    config.write_text(config_text)
    os.environ.update(COBOX_CONFIG=str(config), COBOX_URL=f"http://127.0.0.1:{port}")
    # Admitted deployment jobs carry their environment; app callbacks must address
    # this daemon even when the user manager does not inherit COBOX_* variables.
    bin_dir = directory / "bin"
    bin_dir.mkdir()
    cobox = bin_dir / "cobox"
    cobox.write_text(
        "#!/bin/sh\nexec env "
        f"COBOX_CONFIG={shlex.quote(str(config))} "
        f"COBOX_URL={shlex.quote(os.environ['COBOX_URL'])} "
        f'{shlex.quote(sys.executable)} -m cobox "$@"\n'
    )
    cobox.chmod(0o700)
    os.environ["PATH"] = f"{bin_dir}:{os.environ['PATH']}"
    os.environ.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    os.environ.setdefault("DBUS_SESSION_BUS_ADDRESS", f"unix:path=/run/user/{os.getuid()}/bus")
    env_args = [
        f"--setenv={name}={os.environ[name]}"
        for name in ("PATH", "HOME", "COBOX_CONFIG", "COBOX_URL")
    ]
    start = (
        "from pathlib import Path; from cobox.daemon import serve; "
        f"serve(test_lock_path=Path({str(directory / 'daemon.lock')!r}))"
    )
    command(
        "systemd-run",
        "--user",
        f"--unit={unit}",
        f"--property=StandardOutput=append:{directory / 'daemon.log'}",
        f"--property=StandardError=append:{directory / 'daemon.log'}",
        *env_args,
        "--",
        sys.executable,
        "-c",
        start,
    )
    client = httpx.Client(base_url=os.environ["COBOX_URL"], timeout=30)
    evidence = {
        "instance": instance,
        "daemon_unit": unit,
        "directory": str(directory),
        "steps": {},
    }

    def request(method, path, **kwargs):
        response = client.request(method, path, **kwargs)
        response.raise_for_status()
        return response.json()

    def restart(operation):
        operation = poll(
            lambda: request("GET", f"/api/operations/{operation['id']}"),
            lambda value: value["state"] == "running",
        )
        pid = command(
            "systemctl",
            "--user",
            "show",
            operation["unit_name"],
            "-p",
            "MainPID",
            "--value",
        ).strip()
        assert int(pid) > 0
        before = command("systemctl", "--user", "show", unit, "-p", "MainPID", "--value").strip()
        command("systemctl", "--user", "restart", unit)
        poll(lambda: request("GET", "/api/version"), lambda value: bool(value))
        after = command("systemctl", "--user", "show", unit, "-p", "MainPID", "--value").strip()
        assert before != after
        assert (
            command(
                "systemctl",
                "--user",
                "show",
                operation["unit_name"],
                "-p",
                "MainPID",
                "--value",
            ).strip()
            == pid
        )
        return {
            "operation_id": operation["id"],
            "worker_unit": operation["unit_name"],
            "worker_pid": pid,
            "daemon_before": before,
            "daemon_after": after,
        }

    def completed(operation):
        result = poll(
            lambda: request("GET", f"/api/operations/{operation['id']}"),
            lambda value: value["state"] in {"succeeded", "failed"},
            timeout=900,
        )
        assert result["state"] == "succeeded", result
        return result

    def ready_delay_pod():
        pods = poll(
            lambda: json.loads(
                command(
                    "kubectl",
                    "-n",
                    deployment["namespace"],
                    "get",
                    "pods",
                    "-l",
                    "app=lifecycle-delay",
                    "-o",
                    "json",
                )
            ),
            lambda value: any(
                p.get("status", {}).get("phase") == "Running"
                and not p["metadata"].get("deletionTimestamp")
                for p in value["items"]
            ),
        )
        pod = next(
            p
            for p in pods["items"]
            if p.get("status", {}).get("phase") == "Running"
            and not p["metadata"].get("deletionTimestamp")
        )
        command(
            "kubectl",
            "-n",
            deployment["namespace"],
            "exec",
            pod["metadata"]["name"],
            "--",
            "touch",
            "/tmp/ready",
        )

    created = False
    try:
        poll(lambda: request("GET", "/api/version"), lambda value: bool(value))
        result = request(
            "POST",
            "/api/deployments",
            json={
                "instance": instance,
                "rev": "HEAD",
                "owner": "lifecycle-runbook",
                "fork": True,
                "source": str(repo),
                "ttl": "4h",
            },
        )
        created = True
        deployment = poll(
            lambda: request("GET", f"/api/deployments/{instance}"),
            lambda value: value["state"] == "ready",
            timeout=2700,
        )
        assert deployment["state"] == "ready", deployment
        evidence["fixture_drift"] = result.get("fixture_drift", {}).get(
            "summary", "No fixture requested"
        )
        request("POST", f"/api/leases/{result['lease']['id']}/release")
        delay = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "lifecycle-delay",
                "namespace": deployment["namespace"],
            },
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": {"app": "lifecycle-delay"}},
                "template": {
                    "metadata": {"labels": {"app": "lifecycle-delay"}},
                    "spec": {
                        "terminationGracePeriodSeconds": 45,
                        "containers": [
                            {
                                "name": "delay",
                                "image": "busybox:1.36",
                                "command": [
                                    "sh",
                                    "-c",
                                    "trap '' TERM; while true; do sleep 1; done",
                                ],
                                "readinessProbe": {
                                    "exec": {"command": ["test", "-f", "/tmp/ready"]},
                                    "periodSeconds": 1,
                                },
                            }
                        ],
                    },
                },
            },
        }
        command("kubectl", "apply", "-f", "-", input=json.dumps(delay))
        ready_delay_pod()
        for action, expected in (("pause", "paused"), ("resume", "ready")):
            operation = request("POST", f"/api/deployments/{instance}/{action}")["operation"]
            step = restart(operation)
            # The same request attaches to the durable claim, without another worker.
            duplicate = request("POST", f"/api/deployments/{instance}/{action}")["operation"]
            assert duplicate["id"] == operation["id"]
            if action == "resume":
                ready_delay_pod()
            finished = completed(operation)
            assert finished["result"]["deployment"]["state"] == expected
            step.update(outcome="pass", state=expected, finished_at=finished["finished_at"])
            evidence["steps"][action] = step
            print(json.dumps({action: step}), flush=True)
        # Keep queued work harmless while memory pressure is intentionally impossible to clear.
        config.write_text(
            config_text.replace("pressure_relief = false", "pressure_relief = true").replace(
                "mem_available_min_gib = 0", "mem_available_min_gib = 1000000"
            )
        )
        job = request(
            "POST",
            "/api/jobs",
            json={"class": "other", "owner": "lifecycle-runbook", "argv": ["true"]},
        )
        ledger = Ledger(Database(load_config().database_path))
        operation = poll(lambda: list_operations(ledger, active=True, relief=True), bool)[0]
        step = restart(operation)
        finished = completed(operation)
        assert request("GET", f"/api/deployments/{instance}")["state"] == "paused"
        # Wait for several admission observations, including reconciliation.
        observed = request("GET", "/api/status")["observed_at"]
        for _ in range(3):
            observed = poll(
                lambda: request("GET", "/api/status")["observed_at"],
                lambda value, previous=observed: value != previous,
            )
        assert len(list_operations(ledger, relief=True)) == 1
        step.update(
            outcome="pass",
            state="paused",
            relief_attempts=1,
            finished_at=finished["finished_at"],
        )
        evidence["steps"]["relief"] = step
        print(json.dumps({"relief": step}), flush=True)
        request("POST", f"/api/jobs/{job['id']}/cancel")
        config.write_text(config_text)
        operation = request("POST", f"/api/deployments/{instance}/resume")["operation"]
        ready_delay_pod()
        completed(operation)
        operation = request("DELETE", f"/api/deployments/{instance}")["operation"]
        step = restart(operation)
        finished = completed(operation)
        assert finished["result"]["state"] == "gone"
        assert deployment["namespace"] not in {
            item["metadata"]["name"]
            for item in json.loads(command("kubectl", "get", "namespaces", "-o", "json"))["items"]
        }
        step.update(outcome="pass", state="gone", finished_at=finished["finished_at"])
        evidence["steps"]["destroy"] = step
        created = False
        print(json.dumps({"destroy": step}), flush=True)
    finally:
        (directory / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
        if created:
            config.write_text(config_text)
            # All cleanup is scoped to the deployment this driver created.
            try:
                operation = request("DELETE", f"/api/deployments/{instance}")["operation"]
                completed(operation)
            except (httpx.HTTPError, OSError, RuntimeError, AssertionError) as error:
                print(
                    f"Cleanup requires cobox destroy {instance}: {error}",
                    file=sys.stderr,
                )
        command("systemctl", "--user", "stop", unit)
        client.close()


if __name__ == "__main__":
    main()
