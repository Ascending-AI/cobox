"""Measurements for the isolated socket restart runbook; no shared-unit mutations."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from pathlib import Path

import httpx

from cobox import daemon
from cobox.core import http
from cobox.core.config import load_config, load_defaults
from cobox.core.install import unit_text


class _CoboxClientError(RuntimeError):
    pass


class _CoboxClient:
    """Minimal standalone cobox HTTP client delegating restart retries to `cobox.core.http`."""

    def __init__(self, base_url: str, *, timeout: float = 60.0):
        self._client = httpx.Client(base_url=base_url, timeout=timeout, trust_env=False)

    def _request(self, method: str, path: str, **kwargs):
        try:
            response = http.request(self._client, method, path, **kwargs)
        except httpx.TransportError as error:
            raise _CoboxClientError(f"{method} {path}: {error}") from error
        if response.status_code >= 400:
            raise _CoboxClientError(
                f"{method} {path} returned {response.status_code}: {response.text}"
            )
        return response.json()

    def status(self):
        return self._request("GET", "/api/status")

    def job(self, job_id: str):
        return self._request("GET", f"/api/jobs/{job_id}")

    def cancel_job(self, job_id: str):
        return self._request("POST", f"/api/jobs/{job_id}/cancel")

    def close(self):
        self._client.close()


def systemctl(*args: str) -> str:
    result = subprocess.run(
        ["systemctl", "--user", *args],
        check=True,
        capture_output=True,
        text=True,
        timeout=90,
    )
    return result.stdout.strip()


def poll(probe, *, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        threading.Event().wait(0.05)
    raise AssertionError("poll deadline exceeded")


def serve(root: Path):
    # The isolated-daemon exception uses its own lock as well as its own ledger.
    # Add measurement routes only in this runbook process.
    original = daemon.create_app

    def create_app(*args, **kwargs):
        app = original(*args, **kwargs)

        @app.get("/validation/drain")
        async def drain():
            (root / "drain-entered").touch()
            while (root / "drain-hold").exists():
                await asyncio.sleep(0.05)
            return {"drained": True}

        @app.get("/validation/blocked")
        async def blocked():
            (root / "blocked-entered").touch()
            await asyncio.Event().wait()

        return app

    daemon.create_app = create_app
    daemon.serve(test_lock_path=root / "daemon.lock")


def validate(root: Path):
    evidence = {"root": str(root), "steps": []}

    def passed(step, **details):
        evidence["steps"].append({"step": step, "result": "pass", **details})
        (root / "evidence.json").write_text(json.dumps(evidence, indent=2))
        print(json.dumps(evidence["steps"][-1]), flush=True)

    # Record the shared daemon identity to prove it was left alone.
    shared_pid = systemctl("show", "cobox.service", "--property=MainPID", "--value")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    config = replace(
        load_defaults(), bind=f"127.0.0.1:{port}", state_dir=root / "state", pressure_relief=False
    )
    config_file = root / "config.toml"
    # Copy the box's [infra] locators; without them the Postgres ceiling holds every job.
    # Read the shared config file directly: never create it, and ignore COBOX_CONFIG.
    shared_config = Path("~/.config/cobox/config.toml").expanduser()
    if not shared_config.is_file():
        raise SystemExit(f"socket-restart: {shared_config} is missing; cannot copy [infra]")
    infra = "".join(
        f"{key} = {json.dumps(value)}\n"
        for key, value in asdict(load_config(shared_config, create=False).infra).items()
        if value is not None
    )
    config_file.write_text(
        f'repository = "{os.environ["COBOX_APP_CHECKOUT"]}"\n'
        f'bind = "{config.bind}"\nstate_dir = "{config.state_dir}"\npressure_relief = false\n'
        f"[infra]\n{infra}"
    )
    os.environ["COBOX_CONFIG"] = str(config_file)
    prefix = "cobox-socket-runbook-" + root.name.rsplit("-", 1)[-1]
    service_name, socket_name = prefix + ".service", prefix + ".socket"
    unit_directory = Path.home() / ".config/systemd/user"
    driver = Path(__file__).resolve()
    python = str(Path(sys.executable).absolute())
    # Delay startup with a scenario-owned gate; the listener stays open.
    gate = root / "startup-hold"
    service = unit_text(python, config=config).replace("cobox.socket", socket_name)
    service = service.replace(f"{python} -P -m cobox serve", f"{python} {driver} --serve {root}")
    service = service.replace(
        "[Service]\n",
        "[Service]\n" + f"ExecStartPre=/bin/sh -c 'while test -e {gate}; do sleep 0.05; done'\n",
    )
    # Retain the command tools inherited from PATH for discovery/admission.
    service = (
        "\n".join(
            f'Environment="PATH={os.environ["PATH"]}"'
            if line.startswith("Environment=PATH=")
            else line
            for line in service.splitlines()
        )
        + "\n"
    )
    socket_unit = unit_text(name="cobox.socket", config=config).replace(
        "cobox.service", service_name
    )
    unit_paths = [unit_directory / service_name, unit_directory / socket_name]
    assert not any(path.exists() for path in unit_paths)
    unit_paths[0].write_text(service)
    unit_paths[1].write_text(socket_unit)
    url = f"http://{config.bind}"
    environment = {**os.environ, "COBOX_URL": url, "COBOX_CONFIG": str(config_file)}
    client = _CoboxClient(url)
    stop = threading.Event()
    polling_errors = []
    poll_count = [0]
    run = None
    job_id = None
    poll_thread = None
    try:
        systemctl("daemon-reload")
        systemctl("start", socket_name)
        systemctl("start", service_name)
        assert systemctl("is-active", service_name) == "active"
        assert client._request("GET", "/api/version")["code_version"] == daemon.code_version()
        status = client.status()
        assert not status["held_reason"], status
        # An unobserved Postgres ceiling holds every job, so require real counts.
        assert status["pg_client_backends"] is not None, status
        assert status["pg_max_connections"] is not None, status
        passed(
            "isolation and readiness",
            service=service_name,
            socket=socket_name,
            port=port,
            shared_pid=shared_pid,
            code_version=daemon.code_version(),
        )
        # The job waits for a scenario file, so it cannot finish before restarts.
        release = root / "release-job"
        job_script = root / "log_job.py"
        job_script.write_text(
            "import pathlib, time\n"
            f"release = pathlib.Path({str(release)!r})\n"
            "i = 0\n"
            "while not release.exists():\n"
            "    print('restart-log-%d' % i, flush=True)\n"
            "    i += 1\n"
            "    time.sleep(0.1)\n"
            "print('restart-log-finished', flush=True)\n"
        )
        with (
            (root / "stream.log").open("w") as output,
            (root / "stream.err").open("w") as errors,
        ):
            run = subprocess.Popen(
                [
                    python,
                    "-m",
                    "cobox",
                    "run",
                    "--class",
                    "other",
                    "--owner",
                    prefix,
                    "--cwd",
                    str(root),
                    "--env",
                    f"PATH={os.environ['PATH']}",
                    "--env",
                    f"HOME={Path.home()}",
                    "--env",
                    f"XDG_RUNTIME_DIR={os.environ['XDG_RUNTIME_DIR']}",
                    "--",
                    python,
                    "-u",
                    str(job_script),
                ],
                env=environment,
                stdout=output,
                stderr=errors,
            )
        jobs = poll(lambda: client._request("GET", "/api/jobs"))
        assert len(jobs) == 1
        job_id = jobs[0]["id"]
        poll(lambda: client.job(job_id)["state"] == "running")
        poll(lambda: "restart-log-" in (root / "stream.log").read_text())
        passed("attached log stream", job_id=job_id)

        def polling():
            try:
                while not stop.is_set():
                    assert client.job(job_id)["state"] in {"running", "succeeded"}
                    poll_count[0] += 1
                    stop.wait(0.05)
            except (_CoboxClientError, AssertionError) as error:
                polling_errors.append(str(error))

        poll_thread = threading.Thread(target=polling)
        poll_thread.start()
        with ThreadPoolExecutor(max_workers=3) as pool:
            for cycle in range(3):
                before = (root / "stream.log").read_text()
                gate.touch()
                restart = pool.submit(systemctl, "restart", service_name)
                poll(
                    lambda: (
                        systemctl("show", service_name, "--property=SubState", "--value")
                        == "start-pre"
                    )
                )
                assert systemctl("is-active", socket_name) == "active"
                connected = threading.Event()

                def queued_connection(connected=connected):
                    with socket.create_connection(("127.0.0.1", port), timeout=30) as connection:
                        connection.sendall(
                            b"GET /api/version HTTP/1.1\r\n"
                            b"Host: localhost\r\nConnection: close\r\n\r\n"
                        )
                        connected.set()
                        chunks = []
                        while chunk := connection.recv(65536):
                            chunks.append(chunk)
                    return b"".join(chunks)

                waiting = pool.submit(queued_connection)
                assert connected.wait(timeout=5)
                assert not waiting.done()
                assert not restart.done()
                assert run.poll() is None
                gate.unlink()
                response = waiting.result(timeout=60)
                restart.result(timeout=60)
                assert response.startswith(b"HTTP/1.1 200"), response
                assert daemon.code_version().encode() in response
                assert systemctl("is-active", service_name) == "active"
                poll(lambda before=before: (root / "stream.log").read_text() != before)
                assert not polling_errors
                passed(
                    "queued connection and continuing clients",
                    cycle=cycle + 1,
                    response="HTTP/1.1 200",
                    polling_requests=poll_count[0],
                    log_bytes=(root / "stream.log").stat().st_size,
                )

            # Hold an accepted request across SIGTERM, then release it to finish.
            (root / "drain-hold").touch()
            drain = pool.submit(client._request, "GET", "/validation/drain")
            poll(lambda: (root / "drain-entered").exists())
            drain_restart = pool.submit(systemctl, "restart", service_name)
            poll(
                lambda: (
                    systemctl("show", service_name, "--property=ActiveState", "--value")
                    == "deactivating"
                )
            )
            assert not drain.done()
            (root / "drain-hold").unlink()
            assert drain.result(timeout=60) == {"drained": True}
            drain_restart.result(timeout=60)
            passed("in-flight request drains during SIGTERM", response={"drained": True})

        release.touch()
        assert run.wait(timeout=60) == 0, (root / "stream.err").read_text()
        assert client.job(job_id)["state"] == "succeeded"
        stream = (root / "stream.log").read_text().splitlines()
        markers = [line for line in stream if line.startswith("restart-log-")]
        assert markers[-1] == "restart-log-finished"
        numbers = [int(line.rsplit("-", 1)[-1]) for line in markers[:-1]]
        assert numbers == list(range(len(numbers))), numbers
        assert "cobox:" not in (root / "stream.err").read_text()
        stop.set()
        poll_thread.join(timeout=60)
        assert not poll_thread.is_alive()
        assert not polling_errors
        passed(
            "job completes with complete log and no client errors",
            job_id=job_id,
            markers=len(numbers),
            polls=poll_count[0],
            errors=polling_errors,
        )
        with ThreadPoolExecutor(max_workers=1) as pool:

            def blocked_request():
                with socket.create_connection(("127.0.0.1", port), timeout=60) as connection:
                    connection.sendall(
                        b"GET /validation/blocked HTTP/1.1\r\n"
                        b"Host: localhost\r\nConnection: close\r\n\r\n"
                    )
                    chunks = []
                    while chunk := connection.recv(65536):
                        chunks.append(chunk)
                return b"".join(chunks)

            blocked = pool.submit(blocked_request)
            poll(lambda: (root / "blocked-entered").exists())
            assert not blocked.done()
            started = time.monotonic()
            systemctl("stop", service_name)
            elapsed = time.monotonic() - started
            response = blocked.result(timeout=10)
            assert not response or response.startswith(b"HTTP/1.1 500"), response
            assert daemon.GRACEFUL_SHUTDOWN_SECONDS <= elapsed < 40, elapsed
            assert systemctl("show", service_name, "--property=Result", "--value") == "success"
            passed(
                "blocked request reaches graceful deadline",
                elapsed_seconds=round(elapsed, 2),
                service_result="success",
                probe_response="closed or HTTP 500",
            )
            systemctl("start", service_name)
    finally:
        stop.set()
        gate.unlink(missing_ok=True)
        (root / "drain-hold").unlink(missing_ok=True)
        (root / "release-job").touch()
        if run is not None and run.poll() is None:
            try:
                run.wait(timeout=60)
            except subprocess.TimeoutExpired:
                run.kill()
                run.wait(timeout=10)
        if poll_thread is not None:
            poll_thread.join(timeout=60)
        if job_id is not None:
            job = client.job(job_id)
            if job["state"] in {"running", "queued"}:
                client.cancel_job(job_id)
        client.close()
        systemctl("stop", socket_name, service_name)
        journal = subprocess.run(
            ["journalctl", "--user", "-u", service_name, "--no-pager"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        (root / "journal.log").write_text(journal)
        for path in unit_paths:
            path.unlink()
        systemctl("daemon-reload")
    assert shared_pid == systemctl("show", "cobox.service", "--property=MainPID", "--value")
    passed("cleanup and shared daemon unchanged", shared_pid=shared_pid)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--serve", type=Path)
    parser.add_argument("--root", type=Path)
    args = parser.parse_args()
    if args.serve:
        serve(args.serve)
    else:
        root = args.root or Path(tempfile.mkdtemp(prefix="cobox-socket-runbook-"))
        root.mkdir(parents=True, exist_ok=True)
        validate(root.resolve())


if __name__ == "__main__":
    main()
