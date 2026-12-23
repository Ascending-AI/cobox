"""Delay-injected shared/isolated claim validation with real HTTP and systemd units."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import tarfile
import time
from contextlib import closing, suppress
from pathlib import Path

import httpx


def poll(read, accept, timeout=30):
    until = time.monotonic() + timeout
    last = None
    while time.monotonic() < until:
        try:
            last = read()
            if accept(last):
                return last
        except (httpx.TransportError, FileNotFoundError):
            pass
        time.sleep(0.05)
    raise AssertionError(f"gate timed out: {last}")


def serve(root, role, shared_url, legacy):
    import uvicorn

    from cobox.core.config import load_config
    from cobox.core.db import Database, migrate
    from cobox.core.ledger import Ledger
    from cobox.daemon import create_app, daemon_lock
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.tower.jobs import JobManager, MachineSnapshot

    config = load_config()
    assert config.state_dir.resolve().is_relative_to(root)
    assert config.bind_host_port[0] == "127.0.0.1" and not config.pressure_relief
    migrate(config.database_path)
    ledger = Ledger(Database(config.database_path), config=config)
    # No application or infrastructure participates. The outer cobox run admits
    # this driver's resource demand; only scenario-owned generic units execute.
    snapshot = MachineSnapshot(
        load1=0,
        cores=1,
        mem_available_bytes=2**40,
        pg_client_backends=0,
        pg_max_connections=1000,
        qdrant_resident_bytes=0,
        qdrant_allocated_bytes=0,
        qdrant_memory_limit_bytes=2**40,
    )
    jobs = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: snapshot,
        shared_cobox_url=shared_url if role == "child" else None,
    )
    app = create_app(
        config,
        ledger,
        jobs=jobs,
        start_reconciler=False,
        start_admission=False,
        shared_cobox_url=shared_url if role == "child" else None,
    )

    @app.middleware("http")
    async def delays(request, call_next):
        delayed = False
        if role == "holder":
            with (root / "http.jsonl").open("a") as stream:
                stream.write(
                    json.dumps(
                        dict(
                            method=request.method,
                            path=request.url.path,
                            driver=request.headers.get("X-Claims-Driver") == "true",
                        )
                    )
                    + "\n"
                )
            if request.method == "PUT" and request.url.path.startswith("/api/jobs/claims/"):
                # Consume the body before delaying. A disconnected client's
                # already-sent request must still reach the real handler.
                await request.body()
                identity = request.url.path.rsplit("/", 1)[-1]
                with closing(sqlite3.connect(root.parent / "child/state/cobox.db")) as connection:
                    row = connection.execute(
                        "SELECT generation FROM shared_claim WHERE identity=?", (identity,)
                    ).fetchone()
                    assert row is not None
                (root / "committed-before-request").write_text(str(row[0]))
                gate = root / "delay-create"
                if gate.exists():
                    try:
                        gate.rename(root / "create-entered")
                    except FileNotFoundError:
                        pass
                    else:
                        delayed = True
                        while not (root / "release-create").exists():
                            await asyncio.sleep(0.025)
        response = await call_next(request)
        if delayed:
            (root / "create-completed").write_text(str(response.status_code))
        return response

    @app.post("/test/tick")
    def tick():
        jobs.tick()
        return {"ok": True}

    with daemon_lock(test_lock_path=root / "daemon.lock"):
        uvicorn.run(app, host=config.bind_host_port[0], port=config.bind_host_port[1])


def legacy_revision():
    if revision := os.environ.get("COBOX_CLAIMS_BASE"):
        return revision
    introductions = subprocess.check_output(
        [
            "git",
            "log",
            "--reverse",
            "--format=%H",
            "-S",
            "shared_claim_identity",
            "--",
            "src/cobox/daemon.py",
        ],
        text=True,
    ).splitlines()
    return introductions[0] + "^" if introductions else "origin/main"


class Daemon:
    def __init__(self, root, role, holder=None, legacy=False):
        self.root, self.role, self.holder, self.legacy = root, role, holder, legacy
        root.mkdir()
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        self.config = root / "config.toml"
        self.config.write_text(
            f"repository = {json.dumps(str(Path.cwd() / 'tests/fixtures/fakeapp'))}\n"
            f"state_dir = {json.dumps(str(root / 'state'))}\n"
            f'bind = "127.0.0.1:{port}"\n'
            f'daemon_id = "{"c917" if role == "child" else "h917"}"\n'
            "pressure_relief = false\nauto_update = false\n"
            + (
                "[slots]\nother = 1\nbuild = 0\ningest = 0\neval = 0\n"
                if legacy
                else (
                    '[classes.other]\npriority = "foreground"\nenabled = true\n'
                    "[classes.build]\nenabled = false\n"
                    "[classes.ingest]\nenabled = false\n"
                    "[classes.eval]\nenabled = false\n"
                )
            )
        )
        self.env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith(("COBOX_", "LISTEN_")) and key != "NOTIFY_SOCKET"
        }
        if legacy:
            # Execute the unchanged base cobox code, not a simulated missing route.
            source = root / "legacy-source"
            source.mkdir()
            archive = root / "legacy.tar"
            subprocess.run(
                [
                    "git",
                    "archive",
                    legacy_revision(),
                    "-o",
                    str(archive),
                ],
                check=True,
            )
            with tarfile.open(archive) as contents:
                contents.extractall(source, filter="data")
            self.env["PYTHONPATH"] = str(source / "src")
        self.env.update(COBOX_CONFIG=str(self.config), COBOX_URL=self.url)
        self.client = httpx.Client(
            base_url=self.url, timeout=15, trust_env=False, headers={"X-Claims-Driver": "true"}
        )
        self.process = None
        self.start()

    def start(self):
        command = [
            sys.executable,
            str(Path(__file__).resolve()),
            "serve",
            str(self.root),
            "--role",
            self.role,
        ]
        if self.holder:
            command += ["--shared-url", self.holder.url]
        if self.legacy:
            command += ["--legacy"]
        with (self.root / "daemon.log").open("ab") as stream:
            self.process = subprocess.Popen(command, env=self.env, stdout=stream, stderr=stream)
        poll(lambda: self.client.get("/api/version").json(), lambda v: "code_version" in v)
        (self.root / "processes.jsonl").open("a").write(
            json.dumps(dict(pid=self.process.pid, url=self.url)) + "\n"
        )

    def stop(self, kill=False):
        if self.process and self.process.poll() is None:
            self.process.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)

    def request(self, method, path, **kwargs):
        response = self.client.request(method, path, **kwargs)
        assert response.status_code in {200, 201}, response.text
        return response.json()

    def tick(self):
        return self.request("POST", "/test/tick")

    def job(self, identity):
        return self.request("GET", f"/api/jobs/{identity}")

    def claims(self):
        with closing(sqlite3.connect(self.root / "state/cobox.db")) as connection:
            connection.row_factory = sqlite3.Row
            if not connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='shared_claim'"
            ).fetchone():
                return []
            return [dict(row) for row in connection.execute("SELECT * FROM shared_claim")]

    def dump(self):
        jobs = self.request("GET", "/api/jobs")
        (self.root / "jobs.json").write_text(json.dumps(jobs, indent=2))
        (self.root / "claims.json").write_text(json.dumps(self.claims(), indent=2))
        for job in jobs:
            if job["state"] != "running" or not job["unit_name"]:
                continue
            output = subprocess.check_output(
                [
                    "systemctl",
                    "--user",
                    "show",
                    job["unit_name"],
                    "-p",
                    "MainPID",
                    "-p",
                    "InvocationID",
                    "-p",
                    "ActiveState",
                ],
                text=True,
            )
            values = dict(line.split("=", 1) for line in output.splitlines() if "=" in line)
            assert values.get("InvocationID"), (job, output)
            with (self.root / "units.jsonl").open("a") as stream:
                stream.write(
                    json.dumps(dict(job_id=job["id"], unit=job["unit_name"], **values)) + "\n"
                )


def validate(root):
    root.mkdir(parents=True, exist_ok=False)
    service = [
        "systemctl",
        "--user",
        "show",
        "cobox.service",
        "-p",
        "MainPID",
        "-p",
        "InvocationID",
    ]
    before = subprocess.check_output(service, text=True)
    (root / "shared-service-before.txt").write_text(before)
    score = {}
    for scenario in ("late-commit", "cancel-before-create", "restart-submission", "legacy"):
        case = root / scenario
        case.mkdir()
        holder, child = None, None
        try:
            holder = Daemon(case / "holder", "holder", legacy=scenario == "legacy")
            child = Daemon(case / "child", "child", holder=holder)
            versions = {
                role: daemon.request("GET", "/api/version")
                for role, daemon in (("holder", holder), ("child", child))
            }
            (case / "versions.json").write_text(json.dumps(versions, indent=2))
            assert versions["child"]["source"] == str(Path.cwd() / "src/cobox")
            if scenario == "legacy":
                assert "shared_claim_identity" not in versions["holder"]
                assert versions["holder"]["source"].startswith(str(holder.root / "legacy-source"))
            else:
                assert versions["holder"]["source"] == str(Path.cwd() / "src/cobox")
            if scenario != "legacy":
                (holder.root / "delay-create").touch()
            job = child.request(
                "POST",
                "/api/jobs",
                json={
                    "class": "other",
                    "owner": "claims-runbook",
                    "argv": ["/bin/sleep", "1"],
                },
            )
            child.tick()  # Its shared request times out before the held create commits.
            row = child.claims()[0]
            identity = row["identity"]
            assert row["generation"] == 0
            assert child.job(job["id"])["state"] == "queued"
            if scenario != "legacy":
                assert (holder.root / "create-entered").exists()
                assert row["error"] and "unreachable" in row["error"]
                assert (holder.root / "committed-before-request").read_text() == "0"
                assert holder.request("GET", "/api/jobs") == []
            if scenario == "cancel-before-create":
                child.request("POST", f"/api/jobs/{job['id']}/cancel")
                assert child.claims()[0]["released"]
                tombstone = holder.job(identity)
                assert tombstone["claim_tombstone"] and tombstone["state"] == "cancelled"
                (holder.root / "release-create").touch()
                poll(
                    lambda holder=holder: (holder.root / "create-completed").read_text(),
                    lambda value: value == "200",
                )
                poll(
                    lambda holder=holder, identity=identity: holder.job(identity),
                    lambda v: v["state"] == "cancelled",
                )
                assert not (holder.root / "state/jobs" / f"{identity}.exit.started").exists()
            elif scenario == "restart-submission":
                old_pid = child.process.pid
                child.stop(kill=True)
                child.start()
                assert child.process.pid != old_pid
                child.tick()  # Durable restart release tombstones the absent identity.
                assert holder.job(identity)["claim_tombstone"]
                assert child.claims()[0]["released"]
                (holder.root / "release-create").touch()
                poll(
                    lambda holder=holder: (holder.root / "create-completed").read_text(),
                    lambda value: value == "200",
                )
                child.tick()
                rows = child.claims()
                assert len(rows) == 2 and rows[-1]["generation"] == 1
                assert rows[-1]["identity"] != identity
                assert json.loads(rows[-1]["parameters"])["argv"][-2] == str(child.process.pid)
                assert holder.job(identity)["state"] == "cancelled"
                child.request("POST", f"/api/jobs/{job['id']}/cancel")
            else:
                if scenario == "late-commit":
                    # A retry wins while the first create is still in flight.
                    child.tick()
                    assert child.job(job["id"])["state"] == "queued"
                    assert "shared cobox" in child.job(job["id"])["held_reason"]
                    assert child.claims()[0]["identity"] == identity
                    (holder.root / "release-create").touch()
                    poll(
                        lambda holder=holder: (holder.root / "create-completed").read_text(),
                        lambda value: value == "200",
                    )
                holder.tick()  # Starts a real watcher unit on the shared stand-in.
                holder_job = holder.request("GET", "/api/jobs")[0]
                assert holder_job["state"] == "running"
                holder.dump()
                child.tick()
                child.tick()  # Observed shared admission launches the real local command.
                child.dump()
                poll(
                    lambda child=child, job=job: (child.tick(), child.job(job["id"]))[1],
                    lambda v: v["state"] == "succeeded",
                )
                assert child.claims()[0]["released"]
                assert holder.job(holder_job["id"])["state"] in {"cancelled", "succeeded"}
            holders = holder.request("GET", "/api/jobs")
            assert all(job["state"] in {"cancelled", "succeeded"} for job in holders)
            history = [
                json.loads(line) for line in (holder.root / "http.jsonl").read_text().splitlines()
            ]
            if scenario == "legacy":
                assert any(
                    item["method"] == "POST" and item["path"] == "/api/jobs" for item in history
                )
                assert not any("/claims/" in item["path"] for item in history)
            if scenario != "legacy":
                assert not any(
                    item["method"] == "GET" and item["path"] == "/api/jobs" and not item["driver"]
                    for item in history
                )
            # Only the driver lists jobs. The child sends no listing to prove absence.
            child.dump()
            holder.dump()
            score[scenario] = "PASS"
            print(f"PASS {scenario}", flush=True)
        finally:
            # Only API cancellation and owned daemon processes. Unit stop checks
            # the stamped systemd invocation through cobox's normal cancel path.
            for daemon in (child, holder):
                if daemon:
                    with suppress(Exception):
                        for job in daemon.request("GET", "/api/jobs"):
                            if job["state"] not in {"succeeded", "failed", "cancelled"}:
                                daemon.request("POST", f"/api/jobs/{job['id']}/cancel")
                        daemon.dump()
                    daemon.stop()
                    daemon.client.close()
            (root / "scorecard.json").write_text(json.dumps(score, indent=2))
    after = subprocess.check_output(service, text=True)
    (root / "shared-service-after.txt").write_text(after)
    assert before == after
    score.update(
        cleanup="PASS", shared_service_unchanged="PASS", fixture_drift_summary="inapplicable"
    )
    (root / "scorecard.json").write_text(json.dumps(score, indent=2))
    print(f"Evidence: {root}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("run", "serve"))
    parser.add_argument("root", type=Path)
    parser.add_argument("--role", choices=("holder", "child"))
    parser.add_argument("--shared-url")
    parser.add_argument("--legacy", action="store_true")
    args = parser.parse_args()
    if args.mode == "serve":
        serve(args.root.resolve(), args.role, args.shared_url, args.legacy)
    else:
        validate(args.root.resolve())
