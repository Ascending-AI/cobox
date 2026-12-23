"""Exercise cobox recovery with a private daemon and real user-systemd job units."""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

from cobox.core.config import load_config
from cobox.core.db import Database, migrate
from cobox.core.ledger import Ledger
from cobox.core.restart_test_hook import pause_point
from cobox.core.units import systemd_command
from cobox.daemon import create_app, daemon_lock
from cobox.hangar.hooks import DeploymentHooks
from cobox.hangar.retarget import reconcile_retarget_claims
from cobox.tower.jobs import (
    EXIT_WRAPPER,
    JobManager,
    MachineSnapshot,
    submit_job,
)

INSTANCE = "restart-probe"


def run(command, *, check=True):
    return subprocess.run(command, check=check, capture_output=True, text=True)


def poll(read, predicate, description, timeout=45):
    deadline = time.monotonic() + timeout
    observed = None
    while time.monotonic() < deadline:
        try:
            observed = read()
            if predicate(observed):
                return observed
        except (httpx.TransportError, FileNotFoundError):
            pass
        time.sleep(0.1)
    raise AssertionError(f"{description}: {observed}")


def serve(root):
    import uvicorn

    config = load_config()
    assert config.state_dir == root / "state"
    ledger = Ledger(Database(config.database_path), config=config)
    # No workload or provider is involved: exercise reservations and unit admission
    # without discovering or controlling Kubernetes deployments on the host.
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
    jobs = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: snapshot)
    app = create_app(config, ledger, jobs=jobs, start_reconciler=False, start_admission=True)

    @app.post("/test/claim")
    def claim(orphan: bool = False, launch: bool = False):
        previous = ledger.get_deployment(INSTANCE)
        job_id, lease_id = uuid.uuid4().hex, uuid.uuid4().hex
        unit = f"cobox-retarget-{job_id}"
        payload = dict(
            instance=INSTANCE,
            unit=unit,
            lease_id=lease_id,
            previous_revision=previous.revision,
            previous_state=previous.state,
            previous_notes=previous.notes,
            previous_unit=previous.deploy_unit_name,
        )
        if orphan:
            # Reproduce a committed claim without a job, as an older daemon can leave.
            lease = ledger.begin_retarget(previous, unit, "runbook", "1h")
            pause_point("orphan_claim_before_job")
            return lease.as_dict()
        job = submit_job(
            ledger,
            config,
            job_class="build",
            owner="runbook",
            job_id=job_id,
            unit_name=unit,
            deployment_instance=INSTANCE,
            argv=[sys.executable, "-m", "cobox.retarget", json.dumps(payload)],
            retarget=dict(expected=previous, ttl="1h", lease_id=lease_id, protected=False),
        )
        if launch:
            jobs._launch(job)
        return job.as_dict()

    @app.post("/test/reconcile")
    def reconcile():
        reconcile_retarget_claims(config, ledger)
        return ledger.get_deployment(INSTANCE).as_dict()

    with daemon_lock(test_lock_path=root / "daemon.lock"):
        uvicorn.run(app, host=config.bind_host_port[0], port=config.bind_host_port[1])


def validate():
    root = Path(tempfile.mkdtemp(prefix="cobox-restart-recovery."))
    root.chmod(0o700)
    print(f"Evidence: {root}", flush=True)
    os.environ.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    os.environ.setdefault(
        "DBUS_SESSION_BUS_ADDRESS", f"unix:path={os.environ['XDG_RUNTIME_DIR']}/bus"
    )
    unit = root.name + ".service"
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    config_path = root / "config.toml"
    config_path.write_text(
        f'bind="127.0.0.1:{port}"\nstate_dir="{root / "state"}"\n'
        f'repository="{os.environ["COBOX_APP_CHECKOUT"]}"\npressure_relief=false\n'
        "[classes.build]\nenabled = false\n"
    )
    os.environ["COBOX_CONFIG"] = str(config_path)
    config = load_config()
    # Database refuses an unmigrated ledger; create it as `cobox serve` would.
    migrate(config.database_path)
    ledger = Ledger(Database(config.database_path), config=config)
    checkout = root / "checkout"
    run(["git", "init", str(checkout)])
    run(
        [
            "git",
            "-C",
            str(checkout),
            "-c",
            "user.name=cobox runbook",
            "-c",
            "user.email=cobox-runbook@localhost",
            "commit",
            "--allow-empty",
            "-m",
            "seed",
        ]
    )
    revision = run(["git", "-C", str(checkout), "rev-parse", "HEAD"]).stdout.strip()
    ledger.create_cobox_deployment(
        INSTANCE,
        str(checkout),
        "runbook",
        revision=revision,
        unit_name="unused-tilt",
        fork_created=True,
        # Retarget claims require a deployment created under the app contract.
        app_contract=1,
    )
    ledger.set_deployment_state(INSTANCE, "ready", notes="reservation baseline")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET tilt_port=12345, revision=? WHERE instance=?",
            (revision, INSTANCE),
        )
    pause_dir = root / "pauses"
    pause_dir.mkdir()
    url = f"http://127.0.0.1:{port}"
    client = httpx.Client(base_url=url, timeout=5)
    owned_units = set()
    scorecard = []

    def response(path):
        value = client.get(path)
        value.raise_for_status()
        return value.json()

    def capture(name, value):
        (root / f"{name}.json").write_text(json.dumps(value, indent=2))
        scorecard.append(dict(step=name, result="PASS", evidence=value))
        print(f"PASS {name}: {json.dumps(value)}", flush=True)

    def start():
        run(["systemctl", "--user", "reset-failed", unit], check=False)
        command = [
            "systemd-run",
            "--user",
            f"--unit={unit}",
            "--collect",
            "--property=KillMode=mixed",
            f"--setenv=COBOX_CONFIG={config_path}",
            f"--setenv=COBOX_RESTART_TEST_PAUSE_DIR={pause_dir}",
            f"--setenv=PATH={os.environ['PATH']}",
            "--",
            sys.executable,
            str(Path(__file__).resolve()),
            "serve",
            str(root),
        ]
        run(command)
        poll(lambda: response("/api/version"), lambda value: bool(value), "daemon ready")
        # Ready HTTP is insufficient; require that the startup admission tick ran.
        poll(
            lambda: client.get("/api/jobs").json(),
            lambda value: all(job["state"] != "launching" for job in value),
            "startup recovery",
        )

    def kill_at(point):
        marker = pause_dir / point
        pid = poll(lambda: marker.read_text(), lambda value: value.isdigit(), point)
        main_pid = run(
            ["systemctl", "--user", "show", unit, "-p", "MainPID", "--value"]
        ).stdout.strip()
        assert pid == main_pid, (pid, main_pid)
        os.kill(int(pid), signal.SIGKILL)
        poll(
            lambda: run(
                ["systemctl", "--user", "show", unit, "-p", "ActiveState", "--value"]
            ).stdout.strip(),
            lambda state: state in {"failed", "inactive"},
            "daemon killed",
        )
        marker.unlink()

    def expect_ready():
        restored = poll(
            lambda: response(f"/api/deployments/{INSTANCE}"),
            lambda value: value["state"] == "ready",
            "claim restored",
        )
        assert restored["notes"] == "reservation baseline" and restored["deploy_unit_name"] is None
        assert all(lease["released_at"] for lease in ledger.list_leases())
        return restored

    def job_command(release, executions):
        return [
            sys.executable,
            "-c",
            "import pathlib,time,sys; release=pathlib.Path(sys.argv[1]); "
            "out=pathlib.Path(sys.argv[2]); "
            "out.open('a').write('execution\\n'); "
            "exec('while not release.exists():\\n time.sleep(0.05)')",
            str(release),
            str(executions),
        ]

    try:
        start()
        with ThreadPoolExecutor() as pool:
            for point, query in (
                ("retarget_claim_before_job", ""),
                ("orphan_claim_before_job", "?orphan=true"),
            ):
                before_jobs = len(ledger.list_jobs())
                before_leases = len(ledger.list_leases())
                (pause_dir / point).touch()
                request = pool.submit(client.post, "/test/claim" + query, timeout=60)
                kill_at(point)
                try:
                    request.result()
                    raise AssertionError("paused request survived SIGKILL")
                except httpx.TransportError:
                    pass
                start()
                restored = expect_ready()
                assert len(ledger.list_jobs()) == before_jobs
                if point == "retarget_claim_before_job":
                    assert len(ledger.list_leases()) == before_leases
                else:
                    event = next(
                        event
                        for event in ledger.list_events()
                        if event.kind == "deployment.retarget_recovered"
                    )
                    assert "no job" in json.loads(event.message)["reason"]
                capture(
                    point,
                    dict(
                        state=restored["state"],
                        notes=restored["notes"],
                        jobs=len(ledger.list_jobs()),
                        leases=ledger.list_leases(),
                    ),
                )

            (pause_dir / "job_launching_before_unit").touch()
            request = pool.submit(client.post, "/test/claim?launch=true", timeout=60)
            kill_at("job_launching_before_unit")
            try:
                request.result()
                raise AssertionError("paused request survived SIGKILL")
            except httpx.TransportError:
                pass
            start()
            restored = expect_ready()
            job = ledger.list_jobs()[-1]
            assert job.state == "failed" and "never started" in job.error
            capture(
                "retarget_unit_never_started",
                dict(deployment=restored["state"], job=job.as_dict()),
            )

        # A committed queued claim is cancelled atomically with restoration on startup.
        claim = client.post("/test/claim")
        claim.raise_for_status()
        run(["systemctl", "--user", "stop", unit])
        start()
        expect_ready()
        queued_claim = ledger.get_job(claim.json()["id"])
        assert queued_claim.state == "cancelled"
        capture("queued_retarget_claim", queued_claim.as_dict())

        # The periodic reconciliation path recovers a committed orphan too.
        lease = ledger.begin_retarget(
            ledger.get_deployment(INSTANCE), "cobox-retarget-periodic", "runbook", "1h"
        )
        result = client.post("/test/reconcile")
        result.raise_for_status()
        assert result.json()["state"] == "ready"
        assert ledger.get_lease(lease.id).released_at
        capture(
            "periodic_orphan_reconcile",
            dict(state=result.json()["state"], lease=lease.id),
        )

        for point in ("job_launching_before_unit", "job_unit_before_running"):
            release, executions = (
                root / f"{point}.release",
                root / f"{point}.executions",
            )
            (pause_dir / point).touch()
            job_response = client.post(
                "/api/jobs",
                json=dict(
                    **{"class": "other"},
                    owner="runbook",
                    argv=job_command(release, executions),
                ),
            )
            job_response.raise_for_status()
            job_id = job_response.json()["id"]
            job_unit = job_response.json()["unit_name"]
            owned_units.add(job_unit)
            kill_at(point)
            launching = ledger.get_job(job_id)
            assert launching.state == "launching" and launching.started_at is None
            invocation = run(
                [
                    "systemctl",
                    "--user",
                    "show",
                    job_unit,
                    "-p",
                    "InvocationID",
                    "--value",
                ]
            ).stdout.strip()
            if point == "job_launching_before_unit":
                assert not executions.exists() and not invocation
            else:
                poll(
                    lambda executions=executions: executions.read_text(),
                    lambda value: value == "execution\n",
                    "command started",
                )
                assert invocation
            start()
            recovered = poll(
                lambda job_id=job_id: response(f"/api/jobs/{job_id}"),
                lambda value: value["state"] == "running",
                "job recovered",
            )
            assert recovered["slot_holding"]
            if invocation:
                assert (
                    run(
                        [
                            "systemctl",
                            "--user",
                            "show",
                            job_unit,
                            "-p",
                            "InvocationID",
                            "--value",
                        ]
                    ).stdout.strip()
                    == invocation
                )
            else:
                assert any(
                    event.kind == "job.requeued" and event.subject == job_id
                    for event in ledger.list_events()
                )
            duplicate = run(
                systemd_command(config, job_unit, Path(recovered["log_path"]), ["true"]),
                check=False,
            )
            assert duplicate.returncode != 0 and "already" in duplicate.stderr.lower()
            release.touch()
            finished = poll(
                lambda job_id=job_id: response(f"/api/jobs/{job_id}"),
                lambda value: value["state"] == "succeeded",
                "command finished",
            )
            assert executions.read_text() == "execution\n"
            capture(
                point,
                dict(
                    state=finished["state"],
                    exit_code=finished["exit_code"],
                    executions=1,
                    duplicate_exit=duplicate.returncode,
                    invocation_preserved=bool(invocation),
                ),
            )

        # A real unit without a ledger row must survive startup and produce an event.
        orphan = f"cobox-other-orphan-{uuid.uuid4().hex}"
        owned_units.add(orphan)
        release, executions = root / "orphan.release", root / "orphan.executions"
        run(
            systemd_command(
                config,
                orphan,
                root / "orphan.log",
                [
                    "/bin/sh",
                    "-c",
                    EXIT_WRAPPER,
                    "cobox-job",
                    str(root / "orphan.exit"),
                    *job_command(release, executions),
                ],
            )
        )
        invocation = run(
            ["systemctl", "--user", "show", orphan, "-p", "InvocationID", "--value"]
        ).stdout.strip()
        run(["systemctl", "--user", "stop", unit])
        start()
        event = poll(
            lambda: response("/api/events?limit=1000"),
            lambda value: any(
                event["kind"] == "job.orphaned_unit" and event["subject"] == orphan
                for event in value
            ),
            "orphan unit event",
        )
        assert (
            run(
                ["systemctl", "--user", "show", orphan, "-p", "InvocationID", "--value"]
            ).stdout.strip()
            == invocation
        )
        capture("unmatched_unit", next(item for item in event if item["subject"] == orphan))
        release.touch()
        capture(
            "fixture_drift",
            dict(summary="No fixture selected; reservation and job recovery only."),
        )
    except BaseException as error:
        scorecard.append(dict(step="abort", result="FAIL", error=str(error)))
        raise
    finally:
        (root / "scorecard.json").write_text(json.dumps(scorecard, indent=2))
        (root / "events.json").write_text(
            json.dumps([event.as_dict() for event in ledger.list_events(1000)], indent=2)
        )
        journal = run(["journalctl", "--user", "-u", unit, "--no-pager"], check=False)
        (root / "daemon-journal.txt").write_text(journal.stdout)
        run(["systemctl", "--user", "stop", unit], check=False)
        for job in ledger.list_jobs():
            if job.unit_name:
                owned_units.add(job.unit_name)
        for owned in owned_units:
            run(["systemctl", "--user", "stop", owned], check=False)
        run(["systemctl", "--user", "reset-failed", unit], check=False)
        client.close()
        print(
            f"Cleanup: isolated daemon and owned job units stopped; evidence retained at {root}",
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("run", "serve"))
    parser.add_argument("root", nargs="?", type=Path)
    args = parser.parse_args()
    if args.mode == "serve":
        serve(args.root)
    else:
        validate()
