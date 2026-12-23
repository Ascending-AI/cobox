"""Validate provider holds with an isolated daemon and a loopback provider stub."""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx
import uvicorn

from cobox import daemon
from cobox.core.config import load_config
from cobox.core.db import Database, migrate
from cobox.core.ledger import Ledger
from cobox.core.version import code_version
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower import jobs


def serve():
    config = load_config()
    jobs.PROVIDER_RECHECK_SECONDS = 1
    migrate(config.database_path)
    ledger = Ledger(Database(config.database_path), config=config)
    adapter = in_checkout(config.repository, config)
    ledger.register_deployment(
        "hold-probe", str(config.repository), "runbook", description=adapter.describe("hold-probe")
    )
    ledger.record_app_ready("hold-probe", adapter.ready("hold-probe"))
    ledger.set_deployment_state("hold-probe", "ready")
    # No cluster reconciliation: the only deployment is a ledger row for the stub.
    manager = jobs.JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: jobs.MachineSnapshot(
            load1=0,
            cores=1,
            mem_available_bytes=2**40,
            pg_client_backends=0,
            pg_max_connections=1000,
            qdrant_resident_bytes=0,
            qdrant_allocated_bytes=0,
            qdrant_memory_limit_bytes=1000,
        ),
    )
    app = daemon.create_app(
        config, ledger, jobs=manager, start_reconciler=False, start_admission=True
    )
    host, port = config.bind_host_port
    with daemon.daemon_lock(test_lock_path=config.state_dir.parent / "daemon.lock"):
        uvicorn.run(app, host=host, port=port, access_log=False)


def poll(read, accept):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        try:
            value = read()
        except httpx.TransportError:
            time.sleep(0.1)
            continue
        if accept(value):
            return value
        time.sleep(0.1)
    raise AssertionError("isolated provider hold probe timed out")


def main():
    route = {"status": "transient", "message": "provider unavailable"}

    class Provider(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/provider-check", self.path
            status = route["status"]
            body = json.dumps(
                {
                    "schema": 1,
                    "result": status,
                    "reason": route["message"],
                    "routes": [
                        {
                            "route": "chat",
                            "endpoint": "loopback",
                            "model": "probe",
                            "status": status,
                            "http_status": 200 if status == "ok" else 503,
                            "message": route["message"],
                        }
                    ],
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    with tempfile.TemporaryDirectory(prefix="cobox-provider-hold-") as directory:
        root = Path(directory)
        source = root / "app"
        shutil.copytree(Path(__file__).resolve().parents[2] / "tests/fixtures/fakeapp", source)
        with ThreadingHTTPServer(("127.0.0.1", 0), Provider) as provider:
            thread = threading.Thread(target=provider.serve_forever, daemon=True)
            thread.start()
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            config_path = root / "config.toml"
            config_path.write_text(
                f"state_dir = {json.dumps(str(root / 'state'))}\n"
                f"repository = {json.dumps(str(source))}\n"
                f'bind = "127.0.0.1:{port}"\n'
                "auto_update = false\npressure_relief = false\n"
                "[ceilings]\nload1_max = 100000\nmem_available_min_gib = 0\n"
                "pg_backends_max_fraction = 1\nqdrant_memory_max_fraction = 1\n"
            )
            overrides = root / "answers.json"
            overrides.write_text(
                json.dumps(
                    {
                        "provider-check": {
                            "http_json": f"http://127.0.0.1:{provider.server_port}/provider-check"
                        }
                    }
                )
            )
            env = os.environ | {
                "FAKEAPP_OVERRIDES": str(overrides),
                "COBOX_CONFIG": str(config_path),
                "COBOX_URL": f"http://127.0.0.1:{port}",
                "PROVIDER_HOLD_STUB_URL": f"http://127.0.0.1:{provider.server_port}",
            }
            env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
            env.setdefault("DBUS_SESSION_BUS_ADDRESS", f"unix:path=/run/user/{os.getuid()}/bus")
            job_id = None
            with (
                (root / "daemon.log").open("w+") as log,
                httpx.Client(base_url=env["COBOX_URL"], timeout=5, trust_env=False) as client,
            ):
                process = subprocess.Popen(
                    [sys.executable, str(Path(__file__).resolve()), "serve"],
                    env=env,
                    stdout=log,
                    stderr=log,
                )

                def request(method, path, **kwargs):
                    response = client.request(method, path, **kwargs)
                    response.raise_for_status()
                    return response.json()

                try:
                    version = poll(lambda: request("GET", "/api/version"), bool)
                    assert version["code_version"] == code_version(), version
                    job = request(
                        "POST",
                        "/api/jobs",
                        json={
                            "class": "other",
                            "owner": "provider-hold-runbook",
                            "argv": ["/bin/echo", "provider-recovered"],
                            "deployment_instance": "hold-probe",
                        },
                    )
                    job_id = job["id"]

                    def read_job():
                        value = request("GET", f"/api/jobs/{job_id}")
                        assert value["state"] not in {"failed", "cancelled"}, value
                        return value

                    held = poll(read_job, lambda value: bool(value["held_reason"]))
                    assert held["state"] == "queued", held
                    assert "provider unavailable" in held["held_reason"], held
                    print(json.dumps({"initial_hold": held}), flush=True)
                    # Accelerate elapsed wall time only in this daemon's ledger.
                    ledger = Ledger(Database(root / "state/cobox.db"))
                    with ledger.database.transaction() as connection:
                        connection.execute(
                            "UPDATE job SET provider_held_at=? WHERE id=?",
                            (time.time() - 901, job_id),
                        )
                    held = poll(
                        read_job,
                        lambda value: (
                            value["state"] == "queued"
                            and value["held_details"][0]["current"] >= 901
                        ),
                    )
                    print(json.dumps({"long_hold": held}), flush=True)
                    route["message"] = "provider recovering"
                    held = poll(
                        read_job,
                        lambda value: "provider recovering" in (value["held_reason"] or ""),
                    )
                    assert held["state"] == "queued" and held["error"] is None, held
                    output = subprocess.run(
                        [sys.executable, "-m", "cobox", "jobs"],
                        env=env,
                        check=True,
                        text=True,
                        capture_output=True,
                    ).stdout
                    assert "provider held for" in output and "provider recovering" in output, output
                    print(output, flush=True)
                    route.update(status="ok", message="healthy")
                    finished = poll(read_job, lambda value: value["state"] == "succeeded")
                    assert finished["started_at"] and finished["exit_code"] == 0, finished
                    assert finished["held_reason"] is None and not finished["held_details"]
                    response = client.get(f"/api/jobs/{job_id}/log")
                    response.raise_for_status()
                    assert response.text.strip() == "provider-recovered", response.text
                    print(
                        json.dumps({"finished": finished, "log": response.text}),
                        flush=True,
                    )
                    events = request("GET", "/api/events")
                    print(json.dumps({"events": events}), flush=True)
                except BaseException:
                    log.flush()
                    log.seek(0)
                    print(log.read(), file=sys.stderr)
                    raise
                finally:
                    try:
                        if job_id:
                            request("POST", f"/api/jobs/{job_id}/cancel")
                    finally:
                        process.terminate()
                        process.wait(timeout=30)
                        provider.shutdown()
                        thread.join(timeout=5)
    print(
        "PASS: isolated daemon stopped; temporary config, state and lock removed",
        flush=True,
    )


if __name__ == "__main__":
    serve() if sys.argv[1:] == ["serve"] else main()
