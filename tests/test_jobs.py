from __future__ import annotations

import json
import os
import signal
import stat
import subprocess
import sys
import time
from contextlib import suppress
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest
from app_support import create_managed_deployment
from conftest import config_defaults

from cobox.core import shell
from cobox.core.ledger import Ledger
from cobox.core.models import parse_timestamp
from cobox.core.units import systemd_command
from cobox.hangar import hooks as deployment_hooks
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower import jobs
from cobox.tower.jobs import (
    JobError,
    JobManager,
    MachineSnapshot,
    MachineSnapshotter,
    ceiling_hold_reason,
    submit_job,
)


def _held_at(ledger: Ledger, job_id: str) -> float | None:
    with ledger.database.transaction() as connection:
        return connection.execute(
            "SELECT provider_held_at FROM job WHERE id=?", (job_id,)
        ).fetchone()[0]


SYSTEMD_RUN_SHIM = r"""#!/usr/bin/env python3
import json
import os
import shlex
import subprocess
import sys
import sys
from pathlib import Path

args = sys.argv[1:]
unit = next(arg.split("=", 1)[1] for arg in args if arg.startswith("--unit="))
state = Path(os.environ["FAKE_SYSTEMD_STATE"])
state.mkdir(parents=True, exist_ok=True)
if (state / f"{unit}.json").exists():
    print("Unit already exists", file=sys.stderr)
    raise SystemExit(1)
separator = args.index("--")
properties = [arg.split("=", 1)[1] for arg in args if arg.startswith("--property=")]
environment = {"PATH": os.environ["PATH"]}
for arg in args:
    if arg.startswith("--setenv="):
        key, value = arg.removeprefix("--setenv=").split("=", 1)
        environment[key] = value
cwd = None
log_path = None
environment_file = None
for value in properties:
    if value.startswith("WorkingDirectory="):
        cwd = value.split("=", 1)[1]
    if value.startswith("StandardOutput=append:"):
        log_path = value.removeprefix("StandardOutput=append:")
    if value.startswith("EnvironmentFile="):
        environment_file = value.removeprefix("EnvironmentFile=").removeprefix("-")
if environment_file:
    for line in Path(environment_file).read_text().splitlines():
        key, value = line.split("=", 1)
        environment[key] = shlex.split(value)[0]
command = args[separator + 1:]
exit_path = command[command.index("cobox-job") + 1]
log = open(log_path, "ab", buffering=0)
process = subprocess.Popen(
    command,
    cwd=cwd,
    env=environment,
    stdout=log,
    stderr=log,
    start_new_session=True,
)
state = Path(os.environ["FAKE_SYSTEMD_STATE"])
state.mkdir(parents=True, exist_ok=True)
(state / f"{unit}.json").write_text(json.dumps({
    "pid": process.pid,
    "exit_path": exit_path,
    "environment_file": environment_file,
    "setenv": [arg for arg in args if arg.startswith("--setenv=")],
}))
"""

SYSTEMCTL_SHIM = r"""#!/usr/bin/env python3
import json
import os
import signal
import sys
from pathlib import Path

args = sys.argv[1:]
state = Path(os.environ["FAKE_SYSTEMD_STATE"])
operation = args[1]
if operation == "list-units":
    for path in state.glob("*.json"):
        print(f"{path.stem}.service loaded active running")
    raise SystemExit(0)
unit = args[-1] if args[2] == "-p" else args[2]
path = state / f"{unit}.json"
if not path.exists():
    print("LoadState=not-found")
    raise SystemExit(0)
item = json.loads(path.read_text())
if operation == "show" and args[2] == "-p" and args[3] == "Environment":
    print(" ".join(item["setenv"]).replace("--setenv=", ""))
    raise SystemExit(0)
if operation == "show" and "--value" in args and "LoadState" in args:
    print("not-found" if Path(item["exit_path"]).exists() else "loaded")
    raise SystemExit(0)
if operation == "stop":
    try:
        os.killpg(item["pid"], signal.SIGTERM)
    except ProcessLookupError:
        pass
    item["stopped"] = True
    path.write_text(json.dumps(item))
    raise SystemExit(0)
exit_path = Path(item["exit_path"])
active = Path(f"/proc/{item['pid']}").exists() and not item.get("stopped")
exit_code = exit_path.read_text().strip() if exit_path.exists() else "1"
print("LoadState=loaded")
print(f"ActiveState={'active' if active else 'inactive'}")
print(f"SubState={'running' if active else 'dead'}")
print(f"MainPID={item['pid'] if active else 0}")
print(f"ExecMainStatus={exit_code}")
print("Environment=")
"""


def good_snapshot() -> MachineSnapshot:
    return MachineSnapshot(
        qdrant_resident_bytes=100,
        qdrant_allocated_bytes=80,
        qdrant_memory_limit_bytes=1000,
        load1=1.0,
        cores=48,
        mem_available_bytes=64 * 1024**3,
        pg_client_backends=4,
        pg_max_connections=1000,
    )


@pytest.fixture
def fake_systemd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, content in (
        ("systemd-run", SYSTEMD_RUN_SHIM),
        ("systemctl", SYSTEMCTL_SHIM),
    ):
        path = bin_dir / name
        path.write_text(content)
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
    state = tmp_path / "systemd"
    monkeypatch.setenv("FAKE_SYSTEMD_STATE", str(state))
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    return state


def test_machine_snapshot_reads_proc_and_caches_postgres(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = tmp_path / "proc"
    proc.mkdir()
    (proc / "loadavg").write_text("2.50 1.00 0.50 1/100 123\n")
    (proc / "meminfo").write_text("MemTotal: 100 kB\nMemAvailable: 42 kB\n")
    calls: list[str] = []

    def fake_run(argv, **kwargs):
        assert "psql" in argv
        query = kwargs["input_text"]
        calls.append(query)
        value = "7\n" if query.startswith("select count") else "1000\n"
        return subprocess.CompletedProcess(argv, 0, value, "")

    monkeypatch.setattr(shell, "run", fake_run)
    clock = iter([1.0, 2.0, 12.0])
    reader = MachineSnapshotter(
        proc_root=proc,
        core_count=lambda: 8,
        monotonic=lambda: next(clock),
    )
    first = reader.snapshot()
    second = reader.snapshot()
    third = reader.snapshot()

    assert first.load1 == 2.5
    assert first.mem_available_bytes == 42 * 1024
    assert first.pg_client_backends == 7
    assert second.pg_max_connections == 1000
    assert third.pg_client_backends == 7
    assert calls == [
        "select count(*) from pg_stat_activity where backend_type='client backend'",
        "show max_connections",
        "select count(*) from pg_stat_activity where backend_type='client backend'",
        "show max_connections",
    ]


def test_ceiling_hold_reasons() -> None:
    snapshot = MachineSnapshot(
        qdrant_resident_bytes=100,
        qdrant_allocated_bytes=80,
        qdrant_memory_limit_bytes=1000,
        load1=10,
        cores=4,
        mem_available_bytes=2 * 1024**3,
        pg_client_backends=81,
        pg_max_connections=100,
    )
    reason = ceiling_hold_reason(
        snapshot, config_defaults(ceilings=dict(load1_max=5, mem_available_min_gib=4)).ceilings
    )
    assert reason is not None
    assert "load1 10.00 exceeds 5" in reason
    assert "available memory 2.0 GiB is below 4 GiB" in reason
    assert "Postgres client backends 81 reached 0.8 of 100" in reason


def test_snapshot_timestamps_precede_probe_io(tmp_path: Path, monkeypatch) -> None:
    proc = tmp_path / "proc"
    proc.mkdir()
    (proc / "loadavg").write_text("1 0 0\n")
    (proc / "meminfo").write_text("MemAvailable: 42 kB\n")
    stamps = iter(["2026-10-05T00:00:00Z", "2026-10-05T00:00:01Z"])
    sampled = []

    def stamp():
        value = next(stamps)
        sampled.append(value)
        return value

    def probe(query):
        assert sampled == ["2026-10-05T00:00:00Z", "2026-10-05T00:00:01Z"]
        return 7 if query.startswith("select count") else 100

    monkeypatch.setattr(jobs, "timestamp", stamp)
    reader = MachineSnapshotter(proc_root=proc)
    monkeypatch.setattr(reader, "_postgres_value", probe)
    snapshot = reader.snapshot()
    assert snapshot.observed_at == "2026-10-05T00:00:00Z"
    assert snapshot.pg_observed_at == "2026-10-05T00:00:01Z"


def test_admission_is_fifo_and_fair_share_by_owner(
    tmp_path: Path, ledger: Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent, ceilings=dict(load1_max=10.0))
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    demand = {"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0}
    jobs = [
        manager.submit_job(job_class="eval", owner="a", argv=["true"], demand=demand),
        manager.submit_job(job_class="eval", owner="a", argv=["true"], demand=demand),
        manager.submit_job(job_class="eval", owner="b", argv=["true"], demand=demand),
    ]
    launched: list[str] = []

    def fake_launch(job):
        ledger.mark_job_running(job.id)
        launched.append(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", fake_launch)
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    manager._recovered = True
    manager.tick()
    # Owner a holds active demand; owner b has 0 share and ranks ahead of a's second job.
    assert launched == [jobs[0].id]
    # Submit another job while a still runs; once headroom allows one more, b goes before a's 2nd.
    manager._config = replace(config, ceilings=replace(config.ceilings, load1_max=14.0))
    manager.tick()
    assert launched == [jobs[0].id, jobs[2].id]
    ledger.finish_job(jobs[0].id, "succeeded", exit_code=0)
    manager.tick()
    assert launched == [jobs[0].id, jobs[2].id, jobs[1].id]


def test_owner_turn_survives_new_manager(
    tmp_path: Path, ledger: Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent, ceilings=dict(load1_max=10.0))
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    demand = {"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0}
    first = manager.submit_job(job_class="eval", owner="a", argv=["true"], demand=demand)
    second = manager.submit_job(job_class="eval", owner="a", argv=["true"], demand=demand)
    third = manager.submit_job(job_class="eval", owner="b", argv=["true"], demand=demand)

    def launch(job):
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    manager._recovered = True
    manager.tick()
    assert ledger.get_job(first.id).state == "running"
    # Restart daemon with enough headroom for one more job while owner a's first job runs:
    # owner b (0 active share) takes the next turn ahead of owner a's second job.
    restarted_cfg = replace(config, ceilings=replace(config.ceilings, load1_max=14.0))
    restarted = JobManager(
        ledger, restarted_cfg, hooks=DeploymentHooks(ledger), snapshot=good_snapshot
    )
    monkeypatch.setattr(restarted, "_launch", launch)
    monkeypatch.setattr(restarted, "_poll_running_jobs", lambda: None)
    restarted._recovered = True
    restarted.tick()
    assert ledger.get_job(third.id).state == "running"
    assert ledger.get_job(second.id).state == "queued"


def test_demand_limits_apply_across_unified_queue(
    tmp_path: Path, ledger: Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Demand against measured headroom gates admission across classes in one unified queue.
    config = config_defaults(
        state_dir=ledger.database.path.parent,
        ceilings=dict(load1_max=10.0),
    )
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    demand = {"ram_bytes": 512 * 1024**2, "cpu_cores": 3.0}
    for job_class in ("build", "build", "build", "eval", "eval"):
        manager.submit_job(job_class=job_class, owner=job_class, argv=["true"], demand=demand)

    def fake_launch(job):
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", fake_launch)
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    manager._recovered = True
    manager.tick()
    # H_cpu = 10 - 1 = 9.0; 3 jobs * 3.0 CPU = 9.0 fit across classes (ignoring slots=1!).
    counts = ledger.running_job_counts()
    assert sum(counts.values()) == 3
    assert counts["build"] == 2
    assert counts["eval"] == 1
    assert len(ledger.list_jobs("queued")) == 2


def test_configured_job_class_is_admitted_under_demand(
    tmp_path: Path, ledger: Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = config_defaults(
        state_dir=ledger.database.path.parent,
        classes={"gpu": {"priority": "foreground", "enabled": True}},
        ceilings=dict(load1_max=10.0),
    )
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    demand = {"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0}
    for _ in range(2):
        manager.submit_job(job_class="gpu", owner="casey", argv=["true"], demand=demand)
    with pytest.raises(JobError, match="build, ingest, eval, other, gpu"):
        manager.submit_job(job_class="tpu", owner="casey", argv=["true"])

    def fake_launch(job):
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", fake_launch)
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    manager._recovered = True
    manager.tick()
    assert ledger.running_job_counts(config.classes.as_dict()) == {
        "build": 0,
        "ingest": 0,
        "eval": 0,
        "other": 0,
        "gpu": 1,
    }
    assert len(ledger.list_jobs("queued")) == 1
    assert manager.status()["classes"]["gpu"] == {"priority": "foreground", "enabled": True}


def _provider_job_manager(tmp_path: Path, ledger: Ledger, monkeypatch: pytest.MonkeyPatch):
    ledger.adopt_deployment(
        dict(
            instance="sample",
            namespace="fake-sample",
            release="fake-sample",
            checkout_path=str(tmp_path),
            state="ready",
            app_host="app-sample.figs.test",
            base_url="http://app-sample.figs.test",
        )
    )
    manager = JobManager(
        ledger,
        config_defaults(state_dir=ledger.database.path.parent),
        hooks=DeploymentHooks(ledger),
        snapshot=good_snapshot,
    )
    launched = []

    def launch(job):
        ledger.mark_job_running(job.id)
        launched.append(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    manager._recovered = True
    return manager, launched


def test_provider_ok_is_cached_for_second_job(tmp_path: Path, ledger: Ledger, monkeypatch) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    calls = []
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda deployment, _ledger: (calls.append(deployment.instance) or "ok", {}),
    )
    first = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()
    second = manager.submit_job(
        job_class="eval", owner="b", argv=["true"], deployment_instance="sample"
    )
    manager.tick()

    assert launched == [first.id, second.id]
    assert calls == ["sample"]


def test_provider_hold_survives_new_manager_and_cache_rechecks(
    tmp_path: Path, ledger: Ledger, monkeypatch
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(jobs.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(jobs.time, "time", lambda: clock[0])
    manager, _launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    calls = []
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda deployment, _ledger: (
            calls.append(deployment.instance) or "transient",
            {"routes": [], "message": "busy"},
        ),
    )
    held = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()
    restarted = JobManager(
        ledger, manager.config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot
    )
    monkeypatch.setattr(restarted, "_poll_running_jobs", lambda: None)
    restarted._recovered = True
    restarted.tick()
    assert calls == ["sample", "sample"]
    clock[0] += 901
    restarted.tick()
    job = ledger.get_job(held.id)
    assert job.state == "queued"
    assert job.error is None
    assert job.held_reason == "provider held for 901s: provider check transient: busy"
    assert _held_at(ledger, held.id) == 1000.0
    assert calls == ["sample", "sample", "sample"]


def test_provider_cache_rechecks_redeployed_instance(
    tmp_path: Path, ledger: Ledger, monkeypatch
) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    calls = []
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda deployment, _ledger: (calls.append(deployment.created_at) or "ok", {}),
    )
    first = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()
    deployment = ledger.get_deployment("sample")
    monkeypatch.setattr(
        ledger,
        "get_deployment",
        lambda _instance: replace(deployment, created_at="2099-01-01T00:00:00Z"),
    )
    second = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()

    assert launched == [first.id, second.id]
    assert calls == [deployment.created_at, "2099-01-01T00:00:00Z"]


def test_held_job_does_not_block_same_owner_on_other_deployment(
    tmp_path: Path, ledger: Ledger, monkeypatch
) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    ledger.adopt_deployment(
        dict(
            instance="healthy",
            namespace="appa-healthy",
            release="appa-healthy",
            checkout_path=str(tmp_path),
            state="ready",
            app_host="app-healthy.figs.test",
            base_url="http://app-healthy.figs.test",
        )
    )
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda deployment, _ledger: (
            ("transient", {"routes": [], "message": "busy"})
            if deployment.instance == "sample"
            else ("ok", {})
        ),
    )
    held = manager.submit_job(
        job_class="eval", owner="eval-server", argv=["true"], deployment_instance="sample"
    )
    healthy = manager.submit_job(
        job_class="eval", owner="eval-server", argv=["true"], deployment_instance="healthy"
    )

    manager.tick()

    assert ledger.get_job(held.id).state == "queued"
    assert launched == [healthy.id]
    assert ledger.get_job(healthy.id).started_at is not None


def test_provider_transient_holds_past_limit_then_recovers(
    tmp_path: Path, ledger: Ledger, monkeypatch
) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    calls = []
    reason = dict(
        reason="route=chat endpoint=tensorx model=model-1 http_status=503 message=busy",
        routes=[
            dict(
                route="chat",
                endpoint="tensorx",
                model="model-1",
                status="transient",
                http_status=503,
                message="busy",
            )
        ],
    )
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda deployment, _ledger: (calls.append(deployment.instance) or "transient", reason),
    )
    clock = [1000.0]
    monkeypatch.setattr(jobs.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(jobs.time, "time", lambda: clock[0])
    job = manager.submit_job(
        job_class="eval",
        owner="a",
        argv=["true"],
        env={"PROVIDER_HOLD_TEST": "retained"},
        deployment_instance="sample",
    )
    other = manager.submit_job(job_class="eval", owner="b", argv=["true"])

    manager.tick()
    clock[0] += 30
    manager.tick()
    assert ledger.get_job(job.id).state == "queued"
    assert launched == [other.id]
    assert calls == ["sample"]
    assert ledger.get_job(job.id).held_reason == (
        "provider held for 30s: provider check transient: "
        "route=chat endpoint=tensorx model=model-1 http_status=503 message=busy"
    )
    assert sum(event.kind == "job.held" for event in ledger.list_events()) == 1

    reason["routes"][0]["message"] = "overloaded"
    reason["reason"] = (
        "route=chat endpoint=tensorx model=model-1 http_status=503 message=overloaded"
    )
    clock[0] += 16 * 60
    manager.tick()
    held = ledger.get_job(job.id)
    assert held.state == "queued"
    assert held.error is None
    assert held.held_reason == (
        "provider held for 990s: provider check transient: "
        "route=chat endpoint=tensorx model=model-1 http_status=503 message=overloaded"
    )
    assert held.as_dict()["held_details"][0]["current"] == 990
    assert calls == ["sample", "sample"]
    assert _held_at(ledger, job.id) == 1000.0
    assert manager._env_path(job).exists()
    assert sum(event.kind == "job.held" for event in ledger.list_events()) == 2

    monkeypatch.setattr(deployment_hooks, "check_provider_routes", lambda *_args: ("ok", {}))
    clock[0] += jobs.PROVIDER_RECHECK_SECONDS + 1
    manager.tick()

    assert launched == [other.id, job.id]
    assert ledger.get_job(job.id).state == "running"
    assert ledger.get_job(job.id).held_reason is None
    assert _held_at(ledger, job.id) is None
    transitions = [
        json.loads(event.message) for event in ledger.list_events() if event.kind == "job.held"
    ]
    assert transitions[0]["outcome"] == "cleared"


@pytest.mark.parametrize("outcome", ["permanent", "cancelled"])
def test_long_provider_hold_can_fail_permanently_or_be_cancelled(
    tmp_path: Path, ledger: Ledger, monkeypatch, outcome: str
) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda *_args: ("transient", {"routes": [], "message": "busy"}),
    )
    clock = [1000.0]
    monkeypatch.setattr(jobs.time, "time", lambda: clock[0])
    monkeypatch.setattr(jobs.time, "monotonic", lambda: clock[0])
    job = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()
    clock[0] += 901
    manager.tick()
    if outcome == "permanent":
        monkeypatch.setattr(
            deployment_hooks,
            "check_provider_routes",
            lambda *_args: ("permanent", {"routes": [], "message": "bad key"}),
        )
        clock[0] += jobs.PROVIDER_RECHECK_SECONDS + 1
        manager.tick()
        assert ledger.get_job(job.id).error == "provider check permanent: bad key"
    else:
        manager.cancel(job.id)
    finished = ledger.get_job(job.id)
    assert finished.state == ("failed" if outcome == "permanent" else "cancelled")
    assert finished.held_reason is None
    assert _held_at(ledger, job.id) is None
    assert launched == []


def test_provider_hold_age_starts_at_first_transient_check(
    tmp_path: Path, ledger: Ledger, monkeypatch
) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda _deployment, _ledger: ("transient", {"routes": []}),
    )
    job = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    old_created_at = (parse_timestamp(job.created_at) - timedelta(minutes=20)).isoformat()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET created_at=? WHERE id=?", (old_created_at, job.id))

    manager.tick()

    assert ledger.get_job(job.id).state == "queued"
    assert launched == []
    assert _held_at(ledger, job.id) is not None


def test_provider_recovery_clears_held_time(tmp_path: Path, ledger: Ledger, monkeypatch) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    results = iter(["transient", "ok"])
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda _deployment, _ledger: (next(results), {"routes": []}),
    )
    clock = [1000.0]
    monkeypatch.setattr(jobs.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(jobs.time, "time", lambda: clock[0])
    job = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )

    manager.tick()
    clock[0] += 61
    manager.tick()

    assert launched == [job.id]
    assert _held_at(ledger, job.id) is None


def test_provider_unavailable_is_cached_for_second_job(
    tmp_path: Path, ledger: Ledger, monkeypatch
) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    calls = []
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda deployment, ledger: (
            calls.append(deployment.instance) or "unavailable",
            {"reason": "no check"},
        ),
    )
    first = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()
    second = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()

    assert launched == [first.id, second.id]
    assert calls == ["sample"]
    assert len(calls) == 1


@pytest.mark.parametrize(
    "result,expected_state", [("permanent", "failed"), ("unavailable", "running")]
)
def test_provider_final_results(
    tmp_path: Path, ledger: Ledger, monkeypatch, result, expected_state
) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    monkeypatch.setattr(
        deployment_hooks, "check_provider_routes", lambda *_: (result, {"reason": "bad key"})
    )
    job = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()

    assert ledger.get_job(job.id).state == expected_state
    assert launched == ([job.id] if result == "unavailable" else [])
    if result == "permanent":
        assert ledger.get_job(job.id).error == ("provider check permanent: bad key")


def test_provider_check_error_holds_launch(tmp_path: Path, ledger: Ledger, monkeypatch) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)

    def fail(_deployment, _ledger):
        raise RuntimeError("unavailable")

    monkeypatch.setattr(deployment_hooks, "check_provider_routes", fail)
    job = manager.submit_job(
        job_class="eval", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.tick()

    assert not launched
    assert ledger.get_job(job.id).state == "queued"
    assert "unavailable" in ledger.get_job(job.id).held_reason
    assert any(event.kind == "provider.check.error" for event in ledger.list_events())


def test_job_without_deployment_skips_provider_check(
    tmp_path: Path, ledger: Ledger, monkeypatch
) -> None:
    manager, launched = _provider_job_manager(tmp_path, ledger, monkeypatch)
    monkeypatch.setattr(
        deployment_hooks,
        "check_provider_routes",
        lambda *_args: pytest.fail("provider check called"),
    )
    job = manager.submit_job(job_class="eval", owner="a", argv=["true"])
    manager.tick()
    assert launched == [job.id]


def test_tick_releases_ready_deployment_slot_and_admits_queued_build(
    tmp_path: Path, ledger: Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    create_managed_deployment(
        ledger,
        "sample",
        str(tmp_path),
        "integrator",
        revision="abc123",
        branch="main",
        unit_name="cobox-tilt-sample",
        databases={"product": "product_sample", "lash": "lash_sample"},
        fork_created=False,
    )
    deploy_job = manager.submit_job(
        job_class="build",
        owner="integrator",
        argv=["just", "dev", "instance=sample"],
        deployment_instance="sample",
        detach=True,
        unit_name="cobox-tilt-sample",
    )
    ledger.mark_job_running(deploy_job.id)
    ledger.set_deployment_state("sample", "ready")
    queued = manager.submit_job(job_class="build", owner="casey", argv=["just", "check"])
    launched: list[str] = []

    def fake_launch(job):
        ledger.mark_job_running(job.id)
        launched.append(job.id)
        return True

    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(manager, "_launch", fake_launch)

    manager.tick()
    manager.tick()

    released = ledger.get_job(deploy_job.id)
    assert released.state == "running"
    assert released.slot_released_at is not None
    assert released.as_dict()["slot_holding"] is False
    assert released.as_dict()["admission_state"] == "serving"
    assert ledger.get_job(queued.id).state == "running"
    assert ledger.get_job(queued.id).slot_released_at is None
    assert launched == [queued.id]
    assert [event.kind for event in ledger.list_events()].count("job.slot_released") == 1


def test_non_deployment_build_job_never_releases_its_slot(
    tmp_path: Path, ledger: Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = JobManager(
        ledger,
        config_defaults(state_dir=ledger.database.path.parent),
        hooks=DeploymentHooks(ledger),
        snapshot=good_snapshot,
    )
    job = manager.submit_job(job_class="build", owner="casey", argv=["just", "check"])
    ledger.mark_job_running(job.id)
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)

    manager.tick()

    running = ledger.get_job(job.id)
    assert running.slot_released_at is None
    assert running.as_dict()["slot_holding"] is True
    assert ledger.running_job_counts()["build"] == 1
    assert ledger.serving_job_counts()["build"] == 0


def test_ceiling_holds_queue_and_status_reports_reason(tmp_path: Path, ledger: Ledger) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent, ceilings=dict(load1_max=0.1))
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(job_class="other", owner="casey", argv=["true"])
    manager.tick()

    assert ledger.get_job(job.id).state == "queued"
    assert manager.status()["held_reason"] == "load1 1.00 exceeds 0.1"


def test_job_lifecycle_uses_systemd_shims_and_keeps_log(
    tmp_path: Path, ledger: Ledger, fake_systemd: Path
) -> None:
    del fake_systemd
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(
        job_class="other",
        owner="casey",
        argv=["/bin/sh", "-c", 'printf "hello from job\\n"'],
        cwd=str(tmp_path),
        env={"JOB_TEST": "yes"},
    )
    manager.tick()
    for _ in range(50):
        manager.tick()
        if ledger.get_job(job.id).state == "succeeded":
            break
        time.sleep(0.02)

    completed = ledger.get_job(job.id)
    assert completed.state == "succeeded"
    assert completed.exit_code == 0
    assert manager.read_log(job.id, tail=10) == "hello from job\n"
    assert completed.pid is None

    failed = manager.submit_job(
        job_class="other",
        owner="casey",
        argv=["/bin/sh", "-c", "exit 7"],
    )
    for _ in range(50):
        manager.tick()
        if ledger.get_job(failed.id).state == "failed":
            break
        time.sleep(0.02)
    failed = ledger.get_job(failed.id)
    assert failed.state == "failed"
    assert failed.exit_code == 7
    assert failed.error == "command exited with status 7"


@pytest.mark.parametrize(
    "exit_code,environment,killed_by,unresolved,missing_path",
    [
        (127, {}, None, True, True),
        (127, {}, None, False, False),
        (127, {"PATH": "/explicit/bin"}, None, True, False),
        (7, {}, None, True, False),
        (127, {}, signal.SIGABRT, True, False),
    ],
)
def test_missing_path_guidance_only_for_unconfigured_command_exit(
    ledger, exit_code, environment, killed_by, unresolved, missing_path
):
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(
        job_class="eval", owner="environment-contract", argv=["some-tool"], env=environment
    )
    if unresolved:
        Path(str(manager._exit_path(job)) + ".unresolved").write_text("unresolved")
    ended = manager._record_exit(job, exit_code, killed_by=killed_by)
    assert ended.state == "failed" and ended.exit_code == exit_code
    assert ended.env_keys == job.env_keys
    if missing_path:
        assert ended.end_reason == "job_environment_missing_path"
        assert "cobox searched its installed unit PATH" in ended.error
        assert "PATH was not forwarded" in ended.error
        assert "--env PATH --env HOME -- some-tool" in ended.error
    else:
        assert ended.end_reason is None
        assert ended.error == f"command exited with status {exit_code}"


@pytest.mark.parametrize(
    "command,unresolved",
    [("cobox-no-such-tool", True), ("/nonexistent/tool", False), ("./missing-script", False)],
)
def test_exit_wrapper_marks_only_bare_commands_path_could_resolve(tmp_path, command, unresolved):
    exit_path = tmp_path / "job.exit"
    subprocess.run(
        ["/bin/sh", "-c", jobs.EXIT_WRAPPER, "cobox-job", str(exit_path), command],
        cwd=tmp_path,
        capture_output=True,
        check=False,
    )
    assert exit_path.read_text().strip() == "127"
    assert Path(str(exit_path) + ".unresolved").exists() is unresolved


def test_job_environment_uses_private_file_until_job_ends(
    tmp_path: Path, ledger: Ledger, fake_systemd: Path
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(
        job_class="other",
        owner="casey",
        argv=["/bin/sh", "-c", 'test -n "$JOB_SECRET"; sleep 0.3'],
        env={"JOB_SECRET": 'space $ dollar " quote'},
    )
    env_path = Path(job.log_path or "").with_suffix(".env")
    assert stat.S_IMODE(env_path.stat().st_mode) == 0o600

    manager.tick()
    unit_state = json.loads((fake_systemd / f"{job.unit_name}.json").read_text())
    assert unit_state["environment_file"] == str(env_path)
    assert unit_state["setenv"] == [
        f"--setenv=KUBECONFIG={config.state_dir / 'kubeconfig'}",
        f"--setenv=PATH={os.environ['PATH']}",
        "--setenv=COBOX_DAEMON_ID=box",
    ]
    assert "PATH=" not in env_path.read_text()
    assert json.loads(job.env_keys) == ["JOB_SECRET"]
    assert env_path.exists()
    shown = subprocess.run(
        ["systemctl", "--user", "show", job.unit_name or "", "-p", "Environment"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert "Environment=" in shown.stdout.splitlines()

    for _ in range(50):
        manager.tick()
        if ledger.get_job(job.id).state == "succeeded":
            break
        time.sleep(0.02)
    assert ledger.get_job(job.id).state == "succeeded"
    assert not env_path.exists()


def test_cancel_and_restart_recovery(tmp_path: Path, ledger: Ledger, fake_systemd: Path) -> None:
    del fake_systemd
    config = config_defaults(state_dir=ledger.database.path.parent)
    first_manager = JobManager(
        ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot
    )
    active = first_manager.submit_job(
        job_class="eval", owner="casey", argv=["/bin/sh", "-c", "sleep 10"]
    )
    first_manager.tick()

    restarted_manager = JobManager(
        ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot
    )
    restarted_manager.recover_running_jobs()
    assert ledger.get_job(active.id).state == "running"
    assert ledger.get_job(active.id).pid is not None
    assert restarted_manager.cancel(active.id).state == "cancelled"

    missing = submit_job(
        ledger,
        config,
        job_class="other",
        owner="casey",
        argv=["true"],
        unit_name="cobox-tilt-sample",
    )
    assert missing.unit_name == "cobox-tilt-sample"
    ledger.mark_job_running(missing.id)
    another_restart = JobManager(
        ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot
    )
    another_restart.recover_running_jobs()
    recovered = ledger.get_job(missing.id)
    assert recovered.state == "failed"
    assert recovered.end_reason == "stopped_externally"
    assert recovered.error == (
        "daemon restarted; systemd unit is gone; "
        "the job left no exit status, so a signal cobox did not send ended it"
    )


@pytest.mark.parametrize("unit", ["exited", "gone"])
def test_cancel_interrupted_after_stop_recovers_as_cancelled(
    tmp_path: Path, ledger: Ledger, fake_systemd: Path, monkeypatch, unit
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(job_class="eval", owner="casey", argv=["sleep", "30"])
    manager.tick()
    assert ledger.get_job(job.id).state == "running"
    stop = jobs.stop_unit

    def stop_then_crash(unit_name, **kwargs):
        stop(unit_name, **kwargs)
        raise SimulatedCrash

    monkeypatch.setattr(jobs, "stop_unit", stop_then_crash)
    with pytest.raises(SimulatedCrash):
        manager.cancel(job.id)
    if unit == "gone":
        (fake_systemd / f"{job.unit_name}.json").unlink()
    restarted = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    restarted.recover_running_jobs()
    recovered = ledger.get_job(job.id)
    assert (recovered.state, recovered.error) == ("cancelled", "cancelled by request")


def test_failed_cancel_stop_keeps_the_job_real_exit(
    tmp_path: Path, ledger: Ledger, fake_systemd: Path, monkeypatch
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    release = tmp_path / "release"
    job = manager.submit_job(
        job_class="eval",
        owner="casey",
        argv=["/bin/sh", "-c", f"until test -e {release}; do sleep 0.05; done"],
    )
    manager.tick()
    assert ledger.get_job(job.id).state == "running"

    def refuse(unit_name, **kwargs):
        kwargs["before_stop"]()
        raise RuntimeError("Failed to stop unit: Access denied")

    monkeypatch.setattr(jobs, "stop_unit", refuse)
    with pytest.raises(JobError, match="Access denied"):
        manager.cancel(job.id)
    assert ledger.get_job(job.id).state == "running"
    release.touch()
    for _ in range(100):
        manager.tick()
        if ledger.get_job(job.id).state != "running":
            break
        time.sleep(0.02)
    assert (ledger.get_job(job.id).state, ledger.get_job(job.id).error) == ("succeeded", None)
    kinds = [event.kind for event in reversed(ledger.list_events()) if event.subject == job.id]
    assert kinds[-3:] == ["job.stopping", "job.stop_failed", "job.succeeded"]


def test_cancel_stop_error_after_the_unit_died_still_records_cancelled(
    tmp_path: Path, ledger: Ledger, fake_systemd: Path, monkeypatch
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(job_class="eval", owner="casey", argv=["sleep", "30"])
    manager.tick()
    stop = jobs.stop_unit

    def stop_then_error(unit_name, **kwargs):
        stop(unit_name, **kwargs)
        raise RuntimeError("systemctl stop exited 1 after stopping the unit")

    monkeypatch.setattr(jobs, "stop_unit", stop_then_error)
    ended = manager.cancel(job.id)
    assert (ended.state, ended.error) == ("cancelled", "cancelled by request")
    assert not any(e.kind == "job.stop_failed" for e in ledger.list_events())


@pytest.mark.parametrize("resume", ["stops", "fails", "refused"])
def test_recovery_finishes_a_stop_recorded_before_a_crash(
    tmp_path: Path, ledger: Ledger, fake_systemd: Path, monkeypatch, resume
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(job_class="eval", owner="casey", argv=["sleep", "30"])
    manager.tick()
    stop = jobs.stop_unit

    def crash_after_record(unit_name, **kwargs):
        kwargs["before_stop"]()
        raise SimulatedCrash

    monkeypatch.setattr(jobs, "stop_unit", crash_after_record)
    with pytest.raises(SimulatedCrash):
        manager.cancel(job.id)
    if resume == "stops":
        monkeypatch.setattr(jobs, "stop_unit", stop)
    elif resume == "refused":
        from cobox.core import ownership, units

        # The real stop runs; its ownership check now sees another daemon's stamp.
        monkeypatch.setattr(jobs, "stop_unit", stop)
        monkeypatch.setattr(units, "read_stamp", lambda _unit: ownership.Stamp({"daemon": "s999"}))
    else:

        def refuse(unit_name, **kwargs):
            raise RuntimeError("Failed to stop unit: Access denied")

        monkeypatch.setattr(jobs, "stop_unit", refuse)
    restarted = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    restarted.recover_running_jobs()
    recovered = ledger.get_job(job.id)
    unit = json.loads((fake_systemd / f"{job.unit_name}.json").read_text())
    if resume == "stops":
        assert (recovered.state, recovered.error) == ("cancelled", "cancelled by request")
        assert unit.get("stopped") is True
    else:
        # A stop that cannot run is closed, so the job's own exit decides its outcome.
        assert recovered.state == "running" and not unit.get("stopped")
        assert ledger.job_stop_reason(job.id) is None
        kinds = [event.kind for event in reversed(ledger.list_events()) if event.subject == job.id]
        assert kinds[-2:] == ["job.stopping", "job.stop_failed"]
        os.killpg(unit["pid"], signal.SIGTERM)


def test_deactivating_unit_is_still_running(tmp_path: Path, ledger: Ledger, monkeypatch) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(job_class="build", owner="casey", argv=["sleep", "30"])
    ledger.mark_job_running(job.id)
    ledger.update_job_pid(job.id, 4321)
    # An outside `systemctl stop` whose main process exited 0 while other processes linger.
    status = {
        "ActiveState": "deactivating",
        "MainPID": "0",
        "ExecMainStatus": "0",
        "ExecMainCode": "1",
    }
    monkeypatch.setattr(manager, "_unit_status", lambda _unit: status)
    manager._poll_running_jobs()
    manager.recover_running_jobs()
    still = ledger.get_job(job.id)
    assert (still.state, still.pid) == ("running", 4321)


@pytest.mark.parametrize("cwd", ["kept", "removed"])
def test_signal_cobox_did_not_send_is_classed_as_external(
    tmp_path: Path, ledger: Ledger, monkeypatch, cwd
) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    job = manager.submit_job(
        job_class="build", owner="casey", argv=["sleep", "30"], cwd=str(checkout)
    )
    ledger.mark_job_running(job.id)
    if cwd == "removed":
        checkout.rmdir()
    shown = []

    def show(argv, **_kwargs):
        shown.append(argv)
        output = "LoadState=loaded\nActiveState=failed\nExecMainStatus=15\nExecMainCode=2\n"
        return subprocess.CompletedProcess(argv, 0, output, "")

    monkeypatch.setattr(shell, "run", show)
    manager._poll_running_jobs()
    assert "--property=ExecMainCode" in shown[0]
    ended = ledger.get_job(job.id)
    assert (ended.state, ended.exit_code) == ("failed", 15)
    assert ended.end_reason == "stopped_externally"
    expected = "killed by SIGTERM (signal 15), which cobox did not send"
    if cwd == "removed":
        expected += f"; its working directory {checkout} is gone"
    assert ended.error == expected


def test_cancel_reports_systemctl_stop_timeout(tmp_path: Path, ledger: Ledger, monkeypatch) -> None:
    config = config_defaults(state_dir=ledger.database.path.parent)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(job_class="eval", owner="casey", argv=["sleep", "10"])
    ledger.mark_job_running(job.id)
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)

    def timeout(argv, **_kwargs):
        if argv[2] == "show":
            return subprocess.CompletedProcess(argv, 0, "COBOX_DAEMON_ID=box", "")
        raise subprocess.TimeoutExpired("systemctl stop", 20)

    monkeypatch.setattr(shell, "run", timeout)
    with pytest.raises(JobError, match="timed out stopping job"):
        manager.cancel(job.id)
    assert ledger.get_job(job.id).state == "running"


class SimulatedCrash(BaseException):
    pass


@pytest.mark.parametrize("point", ["job_launching_before_unit", "job_unit_before_running"])
def test_crash_during_launch_recovers_by_unit_name(
    config, ledger, fake_systemd, monkeypatch, point
):
    from cobox.core import restart_test_hook

    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = submit_job(ledger, config, job_class="other", owner="restart", argv=["sleep", "30"])

    def crash(name):
        if name == point:
            raise SimulatedCrash

    monkeypatch.setattr(restart_test_hook, "pause_point", crash)
    with pytest.raises(SimulatedCrash):
        manager._launch(job)
    launching = ledger.get_job(job.id)
    assert launching.state == "launching" and launching.started_at is None
    assert launching.as_dict()["slot_holding"] is True
    assert ledger.running_job_counts()["other"] == 1
    restarted = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    restarted.recover_running_jobs()
    recovered = ledger.get_job(job.id)
    if point == "job_launching_before_unit":
        assert recovered.state == "queued" and recovered.admitted_at is None
        assert any(
            event.kind == "job.requeued" and event.subject == job.id
            for event in ledger.list_events()
        )
        assert ledger.running_job_counts()["other"] == 0
    else:
        assert recovered.state == "running" and recovered.pid is not None
        unit = json.loads((fake_systemd / f"{job.unit_name}.json").read_text())
        assert recovered.pid == unit["pid"]
        assert ledger.running_job_counts()["other"] == 1
        restarted.cancel(job.id)


def test_systemd_refuses_duplicate_launch_for_job_id(config, ledger, fake_systemd):
    from cobox.core.ledger import LedgerError

    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    job = submit_job(
        ledger,
        config,
        job_class="other",
        owner="duplicate",
        argv=["sleep", "30"],
        job_id="duplicate-job",
    )
    assert job.unit_name == "cobox-other-duplicate-job"
    assert manager._launch(job)
    try:
        before = (fake_systemd / f"{job.unit_name}.json").read_text()
        with pytest.raises(LedgerError, match="not queued"):
            manager._launch(job)
        worker = systemd_command(config, job.unit_name, Path(job.log_path), ["true"])
        assert not any("Accounting=" in arg or "ExecStopPost=" in arg for arg in worker)
        command = systemd_command(
            config, job.unit_name, Path(job.log_path), ["true"], account_usage=True
        )
        assert "--property=CPUAccounting=yes" in command
        assert "--property=MemoryAccounting=yes" in command
        capture = next(arg for arg in command if arg.startswith("--property=ExecStopPost="))
        assert capture.startswith("--property=ExecStopPost=-")
        assert "-P -m cobox.core.resource_usage" in capture
        assert str(Path(job.log_path).with_suffix(".usage")) in capture
        duplicate = shell.run(command, timeout=10)
        assert duplicate.returncode != 0 and "already exists" in duplicate.stderr
        assert (fake_systemd / f"{job.unit_name}.json").read_text() == before
        assert ledger.get_job(job.id).state == "running"
    finally:
        manager.cancel(job.id)


def test_interrupted_systemd_run_keeps_accepted_unit_counted(
    config, ledger, fake_systemd, monkeypatch
):
    del fake_systemd
    original = shell.run
    job = submit_job(ledger, config, job_class="other", owner="accepted", argv=["sleep", "30"])

    def interrupted(argv, **kwargs):
        result = original(argv, **kwargs)
        if argv[0] == "systemd-run":
            assert result.returncode == 0
            raise subprocess.TimeoutExpired(argv, 20)
        return result

    monkeypatch.setattr(shell, "run", interrupted)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    try:
        assert manager._launch(job)
        assert ledger.get_job(job.id).state == "running"
        assert ledger.running_job_counts()["other"] == 1
    finally:
        manager.cancel(job.id)


def test_started_launch_with_lost_unit_fails_without_retry(config, ledger):
    job = submit_job(ledger, config, job_class="other", owner="lost", argv=["false"])
    ledger.mark_job_launching(job.id)
    Path(str(Path(job.log_path).with_suffix(".exit")) + ".started").write_text("started")
    JobManager(ledger, config, hooks=DeploymentHooks(ledger)).recover_running_jobs()
    assert ledger.get_job(job.id).state == "failed"
    assert ledger.get_job(job.id).end_reason == "stopped_externally"
    assert ledger.get_job(job.id).error == (
        "launch interrupted; command started but its unit and exit status are gone; unsafe to retry"
    )


def test_unmatched_unit_is_reported_and_left_running(config, ledger, fake_systemd):
    unit = "cobox-other-orphan"
    _, _, exit_path = jobs._job_paths(config, "orphan")
    exit_path.parent.mkdir(parents=True, exist_ok=True)
    command = systemd_command(
        config,
        unit,
        exit_path.with_suffix(".log"),
        ["/bin/sh", "-c", jobs.EXIT_WRAPPER, "cobox-job", str(exit_path), "sleep", "30"],
    )
    assert shell.run(command, timeout=10).returncode == 0
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    try:
        before = (fake_systemd / f"{unit}.json").read_text()
        manager.recover_running_jobs()
        manager.recover_running_jobs()
        assert (fake_systemd / f"{unit}.json").read_text() == before
        events = [
            event
            for event in ledger.list_events()
            if event.kind == "job.orphaned_unit" and event.subject == unit
        ]
        assert len(events) == 1 and "left running" in events[0].message
        assert not ledger.list_jobs()
    finally:
        shell.run(["systemctl", "--user", "stop", unit], timeout=10)


@pytest.mark.parametrize("override", [None, "/explicit/kubeconfig"])
def test_job_gets_only_explicit_env_and_pinned_kubeconfig(
    config, ledger, fake_systemd, monkeypatch, override
):
    monkeypatch.setenv("CALLER_ONLY", "must-not-leak")
    monkeypatch.setenv("KUBECONFIG", "/ambient/remote")
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    environment = {"EXPLICIT": "kept"}
    if override:
        environment["KUBECONFIG"] = override
    job = manager.submit_job(
        job_class="other",
        owner="casey",
        argv=[
            "/bin/sh",
            "-c",
            'printf "%s|%s|%s" "$KUBECONFIG" "$EXPLICIT" "${CALLER_ONLY-unset}"',
        ],
        env=environment,
    )
    for _ in range(50):
        manager.tick()
        if ledger.get_job(job.id).state == "succeeded":
            break
        time.sleep(0.02)
    assert ledger.get_job(job.id).state == "succeeded"
    expected = override or str(config.state_dir / "kubeconfig")
    assert Path(job.log_path).read_text() == f"{expected}|kept|unset"


@pytest.mark.parametrize("code,external", [(137, True), (143, False)])
def test_exit_in_signal_range_classification(config, ledger, code, external):
    job = submit_job(ledger, config, job_class="other", owner="exit", argv=["false"])
    ledger.mark_job_running(job.id)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    ended = manager._record_exit(job, code)
    assert ended.state == "failed"
    assert ended.end_reason == ("stopped_externally" if external else None)
    if not external:
        assert ended.error == "command exited with status 143"


@pytest.mark.parametrize(
    "case", ["background", "pythonhome", "shadow", "missing", "locale", "plain"]
)
def test_direct_output_preserves_main_execution(config, ledger, fake_systemd, tmp_path, case):
    from cobox.core import details

    config = replace(config, recording=replace(config.recording, log_max_bytes=1024))
    env = {}
    expected = 0
    if case == "background":
        argv = ["/bin/sh", "-c", "sleep 30 & printf done; exit 0"]
        output = "done"
    elif case == "pythonhome":
        env = {"PYTHONHOME": "/nonexistent-job-pythonhome"}
        argv = ["/bin/sh", "-c", 'printf "%s" "$PYTHONHOME"']
        output = env["PYTHONHOME"]
    elif case == "shadow":
        (tmp_path / "selectors.py").write_text("raise RuntimeError('shadowed')")
        argv = ["/bin/echo", "unshadowed"]
        output = "unshadowed\n"
    elif case == "missing":
        argv = [str(tmp_path / "does-not-exist")]
        expected = 127
        output = "not found"
    elif case == "locale":
        argv = ["/bin/sh", "-c", 'printf "%s" "${LC_CTYPE-unset}"']
        output = "unset"
    else:
        script = tmp_path / "plain-command"
        script.write_text('printf "%s" "$1"; exit 7\n')
        script.chmod(0o700)
        argv = [str(script), "same arguments"]
        output = "same arguments"
        expected = 7
    job = submit_job(
        ledger, config, job_class="other", owner="regression", argv=argv, cwd=str(tmp_path), env=env
    )
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    try:
        assert manager._launch(job)
        deadline = time.monotonic() + 5
        while ledger.get_job(job.id).state in {"queued", "launching", "running"}:
            assert time.monotonic() < deadline
            manager._poll_running_jobs()
            time.sleep(0.01)
        assert ledger.get_job(job.id).exit_code == expected
        details.prune(ledger.database, config)
        assert output in manager.read_log(job.id)
    finally:
        state_path = fake_systemd / f"{job.unit_name}.json"
        if state_path.exists():
            pid = json.loads(state_path.read_text())["pid"]
            with suppress(ProcessLookupError):
                os.killpg(pid, signal.SIGKILL)


def test_graceful_job_cleanup_keeps_stdout_after_sigterm(config, ledger, fake_systemd, tmp_path):
    script = tmp_path / "cleanup.py"
    done = tmp_path / "cleanup-done"
    script.write_text(
        "import signal,time,sys\n"
        "def cleanup(*_):\n"
        "    for n in range(5):\n"
        "        print('cleanup', n, flush=True); time.sleep(.05)\n"
        f"    open({str(done)!r}, 'w').write('complete')\n"
        "    raise SystemExit(0)\n"
        "signal.signal(signal.SIGTERM, cleanup)\n"
        "print('ready', flush=True)\n"
        "time.sleep(60)\n"
    )
    job = submit_job(
        ledger, config, job_class="other", owner="cleanup", argv=[sys.executable, str(script)]
    )
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    assert manager._launch(job)
    state = json.loads((fake_systemd / f"{job.unit_name}.json").read_text())
    try:
        deadline = time.monotonic() + 5
        while "ready" not in manager.read_log(job.id):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        os.killpg(state["pid"], signal.SIGTERM)
        while not done.exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        value = manager.read_log(job.id)
        assert "cleanup 4" in value and "BrokenPipeError" not in value
    finally:
        with suppress(ProcessLookupError):
            os.killpg(state["pid"], signal.SIGKILL)


def test_launch_fails_fast_when_systemd_run_and_systemctl_are_missing(
    config, ledger, monkeypatch
) -> None:
    import errno

    def missing_binary(argv, **_kwargs):
        raise FileNotFoundError(errno.ENOENT, "No such file or directory", argv[0])

    monkeypatch.setattr(shell, "run", missing_binary)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(
        job_class="other", owner="coldstart", argv=["true"], env={"CUSTOM_KEY": "val"}
    )
    env_path = Path(job.log_path or "").with_suffix(".env")
    assert env_path.is_file()

    # Even starting unrecovered (where _report_orphan_units sees missing systemctl),
    # tick() must not crash and must fail the queued job immediately.
    manager.tick()

    ended = ledger.get_job(job.id)
    assert ended.state == "failed"
    assert ended.error is not None
    assert "systemd --user" in ended.error
    assert "next: cobox doctor" in ended.error
    assert not env_path.exists()


def test_launch_fails_fast_when_systemd_user_bus_is_unavailable(
    config, ledger, monkeypatch
) -> None:
    def bus_unavailable(argv, **_kwargs):
        return subprocess.CompletedProcess(
            argv, 1, "", "Failed to connect to bus: No medium found\n"
        )

    monkeypatch.setattr(shell, "run", bus_unavailable)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = manager.submit_job(
        job_class="other", owner="coldstart", argv=["true"], env={"CUSTOM_KEY": "val"}
    )
    env_path = Path(job.log_path or "").with_suffix(".env")
    assert env_path.is_file()

    manager.tick()

    ended = ledger.get_job(job.id)
    assert ended.state == "failed"
    assert ended.error is not None
    assert "systemd-run failed:" in ended.error
    assert "Failed to connect to bus" in ended.error
    assert "next: cobox doctor" in ended.error
    assert not env_path.exists()


def test_deploy_launch_fails_fast_without_systemd_run(config, ledger, monkeypatch) -> None:
    import errno

    from cobox.hangar import deploy as deploy_worker

    ledger.create_cobox_deployment(
        "demo", "/tmp/checkout", "owner", revision="HEAD", unit_name="cobox-supervisor-demo"
    )
    payload = {"instance": "demo"}

    def missing_binary(argv, **_kwargs):
        raise FileNotFoundError(errno.ENOENT, "No such file or directory", argv[0])

    monkeypatch.setattr(deploy_worker.shell, "run", missing_binary)
    with pytest.raises(RuntimeError) as exc_missing:
        deploy_worker.launch(config, payload, "cobox-deploy-demo-1")
    assert "systemd --user" in str(exc_missing.value)
    assert "next: cobox doctor" in str(exc_missing.value)

    def bus_error(argv, **_kwargs):
        return subprocess.CompletedProcess(argv, 1, "", "Failed to connect to bus\n")

    monkeypatch.setattr(deploy_worker.shell, "run", bus_error)
    with pytest.raises(RuntimeError) as exc_bus:
        deploy_worker.launch(config, payload, "cobox-deploy-demo-2")
    assert "systemd --user" in str(exc_bus.value)
    assert "next: cobox doctor" in str(exc_bus.value)


@pytest.mark.parametrize("status_failure", ["timeout_exc", "connection_timed_out"])
def test_launch_timeout_and_transient_unit_status_retains_slot_and_recovers(
    config, ledger, fake_systemd, monkeypatch, status_failure
) -> None:
    del fake_systemd
    original = shell.run
    job = submit_job(ledger, config, job_class="other", owner="accepted", argv=["sleep", "30"])
    show_attempts = 0

    def flaky_run(argv, **kwargs):
        nonlocal show_attempts
        if argv[0] == "systemd-run":
            result = original(argv, **kwargs)
            assert result.returncode == 0
            raise subprocess.TimeoutExpired(argv, 20)
        if argv[:3] == ["systemctl", "--user", "show"]:
            show_attempts += 1
            if show_attempts == 1:
                if status_failure == "timeout_exc":
                    raise subprocess.TimeoutExpired(argv, 10)
                return subprocess.CompletedProcess(
                    argv, 1, "", "Failed to get properties: Connection timed out\n"
                )
        return original(argv, **kwargs)

    monkeypatch.setattr(shell, "run", flaky_run)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    try:
        assert manager._launch(job) is True
        stuck = ledger.get_job(job.id)
        assert stuck.state == "launching"
        assert ledger.running_job_counts()["other"] == 1

        # On the next tick, systemctl answers: job transitions to running and can be cancelled.
        manager.tick()
        running = ledger.get_job(job.id)
        assert running.state == "running"
        assert running.pid is not None
        assert ledger.running_job_counts()["other"] == 1
        assert manager.cancel(job.id).state == "cancelled"
    finally:
        if ledger.get_job(job.id).state not in jobs.TERMINAL_STATES:
            manager.cancel(job.id)


def test_launch_ambiguous_nonzero_timeout_and_transient_status_retains_slot(
    config, ledger, monkeypatch
) -> None:
    def ambiguous_timeout(argv, **_kwargs):
        if argv[0] == "systemd-run":
            return subprocess.CompletedProcess(
                argv, 1, "", "Failed to start transient service unit: Connection timed out\n"
            )
        return subprocess.CompletedProcess(
            argv, 1, "", "Failed to get properties: Connection timed out\n"
        )

    monkeypatch.setattr(shell, "run", ambiguous_timeout)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = submit_job(ledger, config, job_class="other", owner="timeout", argv=["sleep", "30"])
    assert manager._launch(job) is True
    assert ledger.get_job(job.id).state == "launching"
    assert ledger.running_job_counts()["other"] == 1


def test_launch_succeeded_with_missing_systemctl_retains_launching(
    config, ledger, monkeypatch
) -> None:
    import errno

    def run_ok_show_missing(argv, **_kwargs):
        if argv[0] == "systemd-run":
            return subprocess.CompletedProcess(argv, 0, "", "")
        raise FileNotFoundError(errno.ENOENT, "No such file or directory", argv[0])

    monkeypatch.setattr(shell, "run", run_ok_show_missing)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)
    job = submit_job(ledger, config, job_class="other", owner="ok", argv=["sleep", "30"])
    assert manager._launch(job) is True
    assert ledger.get_job(job.id).state == "launching"
    assert ledger.running_job_counts()["other"] == 1

    # Recovery must also keep it launching rather than failing a potentially running unit.
    manager._recover_launching_jobs()
    assert ledger.get_job(job.id).state == "launching"


def test_recover_running_jobs_retries_transient_orphan_list_units_error(
    config, ledger, monkeypatch
) -> None:
    list_calls = 0

    def transient_list(argv, **_kwargs):
        nonlocal list_calls
        if argv[:3] == ["systemctl", "--user", "list-units"]:
            list_calls += 1
            if list_calls == 1:
                return subprocess.CompletedProcess(
                    argv, 1, "", "Failed to list units: Connection timed out\n"
                )
            return subprocess.CompletedProcess(
                argv, 0, "cobox-other-orphan9.service loaded active running\n", ""
            )
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(shell, "run", transient_list)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=good_snapshot)

    with pytest.raises(JobError, match="Connection timed out"):
        manager.tick()
    assert manager._recovered is False
    assert list_calls == 1

    # Next tick retries startup recovery and records the orphan once list-units answers.
    manager.tick()
    assert manager._recovered is True
    assert list_calls == 2
    assert any(
        event.kind == "job.orphaned_unit" and event.subject == "cobox-other-orphan9"
        for event in ledger.list_events()
    )
