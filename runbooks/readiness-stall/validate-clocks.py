"""Exercise readiness clocks with real systemd jobs and scenario-owned namespaces."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import httpx

REPO = Path(__file__).resolve().parents[2]


def run(argv, **kwargs):
    return subprocess.run(argv, check=True, text=True, capture_output=True, **kwargs).stdout.strip()


def until(probe, *, seconds=180):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = probe()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError("scenario gate did not complete; preserve the sandbox evidence")


def main():
    root = Path(sys.argv[1]).resolve()
    config_path = root / "config.toml"
    assert config_path.exists(), "create this sandbox with runbooks/sandbox.py first"
    assert not os.environ.get("COBOX_CONFIG") and not os.environ.get("COBOX_URL")
    shared_pid = run(["systemctl", "--user", "show", "cobox.service", "-p", "MainPID", "--value"])
    (root / "shared-pid").write_text(shared_pid)
    app = root / "app"
    app.mkdir()
    shutil.copy2(REPO / "tests/fixtures/fakeapp/adapter.py", app / "adapter.py")
    (app / "cobox.yaml").write_text(
        "schema: 1\napp: fakeapp\nsecrets: secrets.env\nadapter: [python3, live_adapter.py]\n"
    )
    (app / "secrets.env").write_text("scenario-only\n")
    (app / "live_adapter.py").write_text("""import json, os, signal, subprocess, sys, time
from pathlib import Path
os.environ["FAKEAPP_OVERRIDES"] = str(Path(__file__).resolve().parent.parent / "answers.json")
os.environ["FAKEAPP_LOG"] = str(Path(__file__).resolve().parent.parent / "adapter-calls.jsonl")
if sys.argv[1] == "start":
    def terminate(*_):
        print("grace began", flush=True)
        time.sleep(0.1)
        print("grace complete", flush=True)
        sys.exit(0)
    signal.signal(signal.SIGTERM, terminate)
    print("start running", flush=True)
    while True:
        time.sleep(1)
if sys.argv[1] == "stop":
    instance = sys.argv[sys.argv.index("--instance") + 1]
    namespace = "fake-" + instance
    marker_dir = subprocess.check_output(
        ["git", "rev-parse", "--absolute-git-dir"], text=True).strip()
    marker = json.loads((Path(marker_dir) / "cobox-owner.json").read_text())
    resource = json.loads(subprocess.check_output(
        ["kubectl", "get", "namespace", namespace, "-o", "json"]))
    labels = resource["metadata"].get("labels") or {}
    assert labels["cobox/daemon"] == marker["daemon"]
    assert labels["cobox/deployment"] == marker["deployment"]
    subprocess.run(["kubectl", "delete", "namespace", namespace, "--wait=true"],
                   check=True, stdout=sys.stderr)
os.execv(sys.executable, [sys.executable, "adapter.py", *sys.argv[1:]])
""")
    run(["git", "init", "-q", str(app)])
    run(["git", "-C", str(app), "remote", "add", "origin", str(app)])
    run(["git", "-C", str(app), "add", "."])
    run(
        [
            "git",
            "-C",
            str(app),
            "-c",
            "user.name=cobox readiness validation",
            "-c",
            "user.email=readiness@example.invalid",
            "commit",
            "-qm",
            "Scenario app",
        ]
    )
    wrapper = app / "live_adapter.py"
    wrapper.write_text(
        wrapper.read_text().replace(
            "Path(__file__).resolve().parent.parent", f"Path({str(root)!r})"
        )
    )
    run(["git", "-C", str(app), "add", "live_adapter.py"])
    run(
        [
            "git",
            "-C",
            str(app),
            "-c",
            "user.name=Readiness validation",
            "-c",
            "user.email=readiness@example.invalid",
            "commit",
            "-qm",
            "Scenario paths",
        ]
    )
    fork_tool = root / "bin" / "forktool"
    fork_python = (
        os.environ["COBOX_MAIN_PYTHON"] if sys.argv[2:] == ["main-worker"] else sys.executable
    )
    fork_tool.write_text(f"""#!{fork_python}
import shutil, subprocess, sys
from dataclasses import replace
from pathlib import Path
from cobox.core import ownership
from cobox.core.config import load_config
from cobox.core.db import Database
from cobox.core.ledger import Ledger
root = Path({str(root)!r})
config = load_config()
ledger = Ledger(Database(config.database_path), config=config)
instance = sys.argv[3]
checkout = root / "forks" / instance
row = ledger.get_deployment(instance)
assert instance.startswith(config.require_daemon_id() + "-")
if sys.argv[1] == "fork":
    checkout.parent.mkdir(exist_ok=True)
    subprocess.run(["git", "clone", "--quiet", str(root / "app"), str(checkout)], check=True)
    ownership.write_fork(config, replace(row, checkout_path=str(checkout)))
    print(checkout)
elif sys.argv[1] == "rm":
    assert Path(row.checkout_path) == checkout
    ownership.check_fork(config, row, "remove", ledger=ledger)
    shutil.rmtree(checkout)
else:
    raise SystemExit(2)
""")
    fork_tool.chmod(0o700)
    os.environ["PATH"] = f"{root / 'bin'}:{REPO / '.venv/bin'}:{os.environ['PATH']}"
    config = config_path.read_text()
    config = "\n".join(
        f"repository = {json.dumps(str(app))}"
        if line.startswith("repository =")
        else f"secrets_source = {json.dumps(str(app / 'secrets.env'))}"
        if line.startswith("secrets_source =")
        else 'fork_tool = "forktool"'
        if line.startswith("fork_tool =")
        else line
        for line in config.splitlines()
    )
    if "fork_tool =" not in config:
        config = 'fork_tool = "forktool"\n' + config
    config += '\n[readiness]\nno_progress = "6s"\nceiling = "18s"\n'
    config_path.write_text(config)
    import tomllib

    values = tomllib.loads(config)
    daemon = values["daemon_id"]
    url = "http://" + values["bind"]
    unit = f"cobox-{daemon}-readiness-validation"
    overrides = root / "answers.json"
    overrides.write_text("{}")
    env = os.environ | {"COBOX_CONFIG": str(config_path), "COBOX_URL": url}
    python = str(REPO / ".venv/bin/python")
    # Only shared HTTP transport gets more time; all admission decisions are real.
    bootstrap = root / "serve.py"
    bootstrap.write_text("""import runpy
import sys
import httpx
import cobox.daemon
from cobox.tower.shared import SharedAdmission

# Poll fast enough to observe recovery within the scenario's short ceiling.
cobox.daemon.RECONCILE_INTERVAL_SECONDS = 1

# Scenario transport instrumentation: wait for the real shared API's response.
def send(self, method, path, **kwargs):
    with httpx.Client(timeout=20, trust_env=False) as client:
        return client.request(method, f"{self.url}{path}", **kwargs)

SharedAdmission._send = send
launcher, root = sys.argv[1:]
sys.argv = [launcher, root]
runpy.run_path(launcher, run_name="__main__")
""")
    daemon_command = [
        "systemd-run",
        "--user",
        f"--unit={unit}",
        f"--working-directory={REPO}",
        f"--property=StandardOutput=append:{root / 'daemon.log'}",
        f"--property=StandardError=append:{root / 'daemon.log'}",
        f"--setenv=PATH={os.environ['PATH']}",
        f"--setenv=HOME={os.environ['HOME']}",
        f"--setenv=COBOX_CONFIG={config_path}",
        f"--setenv=COBOX_URL={url}",
        f"--setenv=FAKEAPP_OVERRIDES={overrides}",
        f"--setenv=FAKEAPP_LOG={root / 'adapter-calls.jsonl'}",
        "--",
        os.environ["COBOX_MAIN_PYTHON"] if sys.argv[2:] == ["main-worker"] else python,
        str(bootstrap),
        str(REPO / "runbooks/isolated-serve.py"),
        str(root),
    ]
    run(daemon_command)
    client = httpx.Client(base_url=url, timeout=10)

    def request(method, path, **kwargs):
        response = client.request(method, path, **kwargs)
        response.raise_for_status()
        return response.json()

    def version():
        try:
            return request("GET", "/api/version")
        except httpx.TransportError:
            return None

    identity = until(version)
    if sys.argv[2:] == ["main-worker"]:
        assert Path(identity["source"]).is_relative_to(
            Path(os.environ["COBOX_MAIN_PYTHON"]).absolute().parents[1]
        )
    else:
        assert Path(identity["source"]).is_relative_to(REPO)
    (root / "version.json").write_text(json.dumps(identity, indent=2))
    (root / "unit").write_text(
        run(["systemctl", "--user", "show", unit, "-p", "MainPID", "-p", "InvocationID"])
    )
    evidence = []
    modes = (
        "no-progress",
        "waiting",
        "unknown",
        "ready",
        "lost-known",
        "lost-ready",
        "lost-recover",
        "lost-unknown",
        "lost-slot",
        "lost-terminal",
        "retarget",
        "resume",
    )
    selected = tuple(sys.argv[2:]) or modes
    assert set(selected) <= set(modes) | {"main-worker"}, selected
    for mode in selected:
        # Fault injection must finish before a short worker clock can expire.
        config_path.write_text(
            config.replace('no_progress = "6s"', 'no_progress = "2m"').replace(
                'ceiling = "18s"', 'ceiling = "5m"'
            )
            if mode in {"lost-slot", "lost-terminal"}
            else config
        )
        name = f"{daemon}-{mode.replace('-', '')[:8]}"
        answer = {"schema": 1, "state": "starting", "reason": "compiling", "progress": "step-a"}
        answer["revision"] = run(["git", "-C", str(app), "rev-parse", "HEAD"])
        if mode == "waiting":
            answer["waiting"] = "scenario remote pool; inspect answers.json"
        data = {
            "describe": {
                "json": {
                    "schema": 1,
                    "namespace": f"fake-{name}",
                    "release": name,
                    "app_host": f"{name}.test",
                    "base_url": f"http://{name}.test",
                    "ingress_url": f"http://{name}.test",
                    "ports": {},
                    "databases": {"product": f"scenario_{daemon}_{mode.replace('-', '_')}"},
                }
            },
            "ready": {"exit_code": 7} if mode in {"unknown", "lost-unknown"} else {"json": answer},
        }
        if mode in {"ready", "resume"}:
            data["ready"]["json"] = {**answer, "state": "ready", "configuration_default": True}
        overrides.write_text(json.dumps(data))
        out = (root / f"{mode}.json").open("w")
        err = (root / f"{mode}.stderr").open("w")
        process = subprocess.Popen(
            [
                python,
                "-m",
                "cobox",
                "deploy",
                "--rev",
                "HEAD",
                "--instance",
                name,
                "--fork",
                "--source",
                str(app),
                "--owner",
                "readiness-validation",
                "--ttl",
                "10m",
                "--json",
            ],
            env=env,
            stdout=out,
            stderr=err,
        )

        def verdict(name=name, process=process, mode=mode):
            response = client.get(f"/api/deployments/{name}")
            if response.status_code == 404:
                assert process.poll() is None, (root / f"{mode}.stderr").read_text()
                return None
            response.raise_for_status()
            row = response.json()
            return row if row.get("readiness_failure") or row["state"] == "ready" else None

        if mode.startswith("lost-") or mode == "main-worker":

            def running_start(name=name, process=process, mode=mode):
                assert process.poll() is None, (root / f"{mode}.stderr").read_text()
                jobs = request("GET", "/api/jobs")
                active = [
                    j for j in jobs if j["deployment_instance"] == name and j["state"] == "running"
                ]
                return active[0] if active else None

            start_job = until(running_start)
            row = request("GET", f"/api/deployments/{name}")
            if mode == "main-worker":
                worker_before = run(
                    [
                        "systemctl",
                        "--user",
                        "show",
                        row["deploy_unit_name"],
                        "-p",
                        "MainPID",
                        "-p",
                        "InvocationID",
                    ]
                )
                with sqlite3.connect(root / "state/cobox.db") as connection:
                    old_schema = connection.execute("PRAGMA user_version").fetchone()[0]
                run(["systemctl", "--user", "stop", unit])
                daemon_command[daemon_command.index("--") + 1] = python
                run(daemon_command)
                identity = until(version)
                assert Path(identity["source"]).is_relative_to(REPO)
                with sqlite3.connect(root / "state/cobox.db") as connection:
                    schema = connection.execute("PRAGMA user_version").fetchone()[0]
                    floor = connection.execute(
                        "SELECT minimum_reader_version FROM schema_compatibility"
                    ).fetchone()[0]
                assert schema > old_schema >= floor
                data["ready"]["json"]["reason"] = "old worker wrote after migration"
                overrides.write_text(json.dumps(data))
                until(
                    lambda name=name: (
                        request("GET", f"/api/deployments/{name}")["notes"]
                        == "old worker wrote after migration"
                    )
                )
                worker_after = run(
                    [
                        "systemctl",
                        "--user",
                        "show",
                        row["deploy_unit_name"],
                        "-p",
                        "MainPID",
                        "-p",
                        "InvocationID",
                    ]
                )
                assert worker_before == worker_after
                (root / "worker-migration.json").write_text(
                    json.dumps(
                        dict(
                            old_schema=old_schema,
                            schema=schema,
                            floor=floor,
                            worker_before=worker_before,
                            worker_after=worker_after,
                            daemon_after=identity,
                        ),
                        indent=2,
                    )
                )
                data["ready"]["json"]["state"] = "ready"
                overrides.write_text(json.dumps(data))
            else:
                # Simulate loss of only the recorded worker, checking its ownership at
                # the signal. The app's real systemd start job keeps running.
                run(
                    [
                        python,
                        "-c",
                        """import subprocess, sys
from cobox.core import units
from cobox.core.config import load_config
from cobox.core.db import Database
from cobox.core.ledger import Ledger
config = load_config()
ledger = Ledger(Database(config.database_path), config=config)
row = ledger.get_deployment(sys.argv[1])
assert units.check_stop(row.deploy_unit_name, config=config, deployment=row, ledger=ledger)
subprocess.run(["systemctl", "--user", "kill", "--signal=SIGKILL", row.deploy_unit_name],
               check=True)
""",
                        name,
                    ],
                    env=env,
                )
        if mode in {"lost-slot", "lost-terminal"}:
            # Reproduce app readiness releasing admission while attachment still
            # owns the starting row. Only this scenario's ledger is changed.
            run(
                [
                    python,
                    "-c",
                    """import sys
from cobox.core.config import load_config
from cobox.core.db import Database
from cobox.core.ledger import Ledger
config = load_config()
ledger = Ledger(Database(config.database_path), config=config)
job = ledger.get_job(sys.argv[1])
assert job.deployment_instance.startswith(config.require_daemon_id() + "-")
ledger.release_job_slot(job.id)
if sys.argv[2] == "lost-slot":
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE job SET admitted_at='2000-01-01T00:00:00Z' WHERE id=?", (job.id,)
        )
""",
                    start_job["id"],
                    mode,
                ],
                env=env,
            )
            if mode == "lost-terminal":
                request("POST", f"/api/jobs/{start_job['id']}/cancel")
        if mode == "lost-recover":
            data["ready"] = {"exit_code": 7}
            overrides.write_text(json.dumps(data))
            bad_poll = until(
                lambda name=name: (
                    r
                    if (r := request("GET", f"/api/deployments/{name}"))["adapter_unknown"]
                    else None
                )
            )
            assert bad_poll["state"] == "starting" and not bad_poll["readiness_failure"]
            running = next(
                j for j in request("GET", "/api/jobs") if j["deployment_instance"] == name
            )
            assert running["state"] == "running"
            (root / "lost-recover-bad-poll.json").write_text(
                json.dumps({"deployment": bad_poll, "job": running}, indent=2)
            )
            data["ready"] = {"json": {**answer, "state": "ready"}}
            overrides.write_text(json.dumps(data))
        if mode == "lost-ready":
            data["ready"]["json"]["reason"] = "worker lost; app still building"
            overrides.write_text(json.dumps(data))
            observed = until(
                lambda name=name: (
                    r
                    if (r := request("GET", f"/api/deployments/{name}"))["readiness_reason"]
                    == "worker lost; app still building"
                    else None
                )
            )
            assert not observed["readiness_failure"]
            data["ready"]["json"]["state"] = "ready"
            overrides.write_text(json.dumps(data))
        row = until(verdict)
        success = mode in {"ready", "resume", "lost-ready", "lost-recover", "main-worker"}
        assert process.wait(timeout=10) == (0 if success else 1)
        out.close()
        err.close()
        if mode in {"lost-known", "lost-unknown"}:
            assert "ceiling expired" in row["readiness_failure"]
            until(
                lambda name=name: next(
                    (
                        j
                        for j in request("GET", "/api/jobs")
                        if j["deployment_instance"] == name and j["state"] == "cancelled"
                    ),
                    None,
                )
            )
            row = request("GET", f"/api/deployments/{name}")
        jobs = request("GET", "/api/jobs")
        job = next(job for job in jobs if job["deployment_instance"] == name)
        if success:
            # Discovery can report ready before the queued start is admitted.
            job = until(
                lambda job_id=job["id"]: (
                    j if (j := request("GET", f"/api/jobs/{job_id}"))["slot_released_at"] else None
                )
            )
        events = request("GET", "/api/events", params={"limit": 200})
        if mode in {"lost-ready", "lost-recover"}:
            # Stay healthy beyond the failed start's former admission ceiling.
            end = time.monotonic() + 20
            until(lambda end=end: time.monotonic() >= end, seconds=30)
            row = request("GET", f"/api/deployments/{name}")
            job = request("GET", f"/api/jobs/{job['id']}")
            assert row["state"] == "ready" and not row["readiness_failure"]
            assert job["state"] == "running" and job["slot_released_at"]
        if mode == "lost-slot":
            assert row["state"] == "starting" and "ceiling" in row["readiness_failure"]
            assert job["state"] == "running" and job["slot_released_at"]
            assert any(lease["status"] == "active" for lease in row["leases"])
            failed_reason = row["readiness_failure"]
            for tick in range(3):
                data["ready"]["json"]["reason"] = f"still unfinished {tick}"
                overrides.write_text(json.dumps(data))
                observed = until(
                    lambda name=name, tick=tick: (
                        r
                        if (r := request("GET", f"/api/deployments/{name}"))["readiness_reason"]
                        == f"still unfinished {tick}"
                        else None
                    )
                )
                assert observed["state"] == "starting"
                assert observed["readiness_failure"] == failed_reason
            events = request("GET", "/api/events", params={"limit": 200})
            failures = [
                e
                for e in events
                if e["kind"] == "deployment.readiness_failed" and e["subject"] == name
            ]
            assert len(failures) == 1 and failures[0]["message"] == failed_reason
        elif not success:
            assert job["state"] == "cancelled" and not job["slot_holding"]
            assert row["state"] == (
                "starting" if mode in {"unknown", "lost-unknown"} else "degraded"
            )
            expected = (
                "start job exited"
                if mode == "lost-terminal"
                else "no-progress"
                if mode in {"no-progress", "retarget"}
                else "ceiling"
            )
            assert expected in row["readiness_failure"]
            stopping = next(
                e for e in events if e["kind"] == "job.stopping" and e["subject"] == job["id"]
            )
            if mode in {"lost-known", "lost-unknown"}:
                from datetime import datetime

                elapsed = (
                    datetime.fromisoformat(stopping["ts"].replace("Z", "+00:00"))
                    - datetime.fromisoformat(job["admitted_at"].replace("Z", "+00:00"))
                ).total_seconds()
                assert elapsed >= 18, elapsed
            assert "grace complete" in Path(job["log_path"]).read_text()
            assert "cobox destroy" in row["readiness_failure"]
            assert not Path(job["log_path"]).with_suffix(".env").exists()
        if mode in {"unknown", "lost-unknown"}:
            assert row["adapter_unknown"] and "unknown" in row["readiness_failure"]
        if mode == "waiting":
            assert row["waiting"] == answer["waiting"]
            assert answer["waiting"] in (root / f"{mode}.stderr").read_text()
        calls = [
            json.loads(line) for line in (root / "adapter-calls.jsonl").read_text().splitlines()
        ]
        assert not any(call["command"] == "stop" and name in call["argv"] for call in calls)
        run(
            [
                "kubectl",
                "--kubeconfig",
                str(values["kubeconfig"]),
                "--context",
                values["kube_context"],
                "get",
                "namespace",
                row["namespace"],
                "-o",
                "name",
            ]
        )
        evidence.append({"mode": mode, "deployment": row, "job": job, "events": events})
        if mode in {"lost-slot", "lost-terminal"}:
            attempt_id = json.loads((root / f"{mode}.json").read_text())["attempt_id"]
            attempt_path = f"/api/attempts/{attempt_id}"
            failed_attempt = request("GET", attempt_path)
            assert failed_attempt["outcome"] == "failed" and failed_attempt["finished_at"]
        # Restore a readable answer so unknown evidence cannot authorize teardown.
        data["ready"] = {"json": {**answer, "state": "ready", "configuration_default": True}}
        overrides.write_text(json.dumps(data))
        until(lambda name=name: not request("GET", f"/api/deployments/{name}")["adapter_unknown"])
        if mode in {"lost-slot", "lost-terminal"}:
            recovered = until(
                lambda name=name: (
                    r
                    if (r := request("GET", f"/api/deployments/{name}"))["readiness_state"]
                    == "ready"
                    else None
                )
            )
            assert recovered["state"] == ("ready" if mode == "lost-slot" else "degraded")
            assert bool(recovered["readiness_failure"]) == (mode == "lost-terminal")
            assert any(lease["status"] == "active" for lease in recovered["leases"]) == (
                mode == "lost-slot"
            )
            final_fields = failed_attempt.keys() - {"detail", "steps"}
            after = request("GET", attempt_path)
            assert {key: after[key] for key in final_fields} == {
                key: failed_attempt[key] for key in final_fields
            }
            evidence[-1]["attempt"] = failed_attempt
            evidence[-1]["recovered"] = recovered
        for lease in request("GET", f"/api/deployments/{name}")["leases"]:
            if lease["status"] == "active":
                request("POST", f"/api/leases/{lease['id']}/release")
        if mode == "lost-unknown":
            recovered = until(
                lambda name=name: (
                    r
                    if (r := request("GET", f"/api/deployments/{name}"))["state"] == "degraded"
                    else None
                )
            )
            assert recovered["readiness_failure"]
            evidence[-1]["recovered"] = recovered
        if mode == "retarget":
            (app / "target.txt").write_text("target revision")
            run(["git", "-C", str(app), "add", "target.txt"])
            run(
                [
                    "git",
                    "-C",
                    str(app),
                    "-c",
                    "user.name=Readiness validation",
                    "-c",
                    "user.email=readiness@example.invalid",
                    "commit",
                    "-qm",
                    "Retarget revision",
                ]
            )
            target = run(["git", "-C", str(app), "rev-parse", "HEAD"])
            data["retarget apply"] = {"sleep": 4}
            overrides.write_text(json.dumps(data))
            # Preserve the failed row's verdict until cobox claims this retarget.
            completed = json.loads(
                run(
                    [
                        python,
                        "-m",
                        "cobox",
                        "deploy",
                        "--rev",
                        target,
                        "--instance",
                        name,
                        "--fork",
                        "--source",
                        str(app),
                        "--owner",
                        "readiness-validation",
                        "--json",
                    ],
                    env=env,
                )
            )
            assert completed["deployment"]["state"] == "ready"

            def retarget_finished(name=name):
                jobs = [
                    j
                    for j in request("GET", "/api/jobs")
                    if j["deployment_instance"] == name
                    and (j["unit_name"] or "").startswith(f"cobox-{daemon}-retarget-")
                ]
                return jobs if any(j["state"] == "succeeded" for j in jobs) else None

            retarget_jobs = until(retarget_finished)
            assert completed["deployment"]["revision"] == target
            assert completed["deployment"]["readiness_failure"] is None
            evidence[-1]["retarget"] = completed
            evidence[-1]["retarget_jobs"] = retarget_jobs
        if mode == "resume":
            run([python, "-m", "cobox", "pause", name], env=env)
            data["ready"] = {"json": {"schema": 1, "state": "starting", "reason": "no marker"}}
            overrides.write_text(json.dumps(data))
            started = time.monotonic()
            resumed = subprocess.run(
                [python, "-m", "cobox", "resume", name, "--json"],
                env=env,
                text=True,
                capture_output=True,
                timeout=60,
            )
            elapsed = time.monotonic() - started
            assert (
                resumed.returncode == 1
                and "ceiling" in resumed.stderr
                and "no-progress" not in resumed.stderr
            )
            assert elapsed >= 18, elapsed
            failed = request("GET", f"/api/deployments/{name}")
            assert failed["state"] == "stopping" and "ceiling" in failed["readiness_failure"]
            evidence[-1]["resume"] = dict(elapsed=elapsed, deployment=failed, stderr=resumed.stderr)
            data["ready"] = {"json": {"schema": 1, "state": "ready", "configuration_default": True}}
            overrides.write_text(json.dumps(data))
            repaired = json.loads(run([python, "-m", "cobox", "resume", name, "--json"], env=env))
            assert repaired["deployment"]["readiness_failure"] is None
            assert repaired["deployment"]["state"] == "ready"
        for lease in request("GET", f"/api/deployments/{name}")["leases"]:
            if lease["status"] == "active":
                request("POST", f"/api/leases/{lease['id']}/release")
        run([python, "-m", "cobox", "destroy", name], env=env)
        until(lambda name=name: request("GET", f"/api/deployments/{name}")["state"] == "gone")
        probe = subprocess.run(
            [
                "kubectl",
                "--kubeconfig",
                str(values["kubeconfig"]),
                "--context",
                values["kube_context"],
                "get",
                "namespace",
                row["namespace"],
            ],
            text=True,
            capture_output=True,
        )
        assert probe.returncode and "NotFound" in probe.stderr
        print(f"{mode}: passed; {name}; job {job['id']}", flush=True)
        (root / "evidence.json").write_text(json.dumps(evidence, indent=2))
    run(["systemctl", "--user", "stop", unit])
    assert (
        run(["systemctl", "--user", "show", "cobox.service", "-p", "MainPID", "--value"])
        == shared_pid
    )
    print(f"shared daemon unchanged; evidence: {root}")


if __name__ == "__main__":
    main()
