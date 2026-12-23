from __future__ import annotations

import json
import time
from dataclasses import replace

from test_ceiling_holds import healthy

from cobox.core import attempts, resource_usage
from cobox.core.config import Classes
from cobox.core.models import timestamp
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower import decision_recording, replay
from cobox.tower.jobs import JobManager

REVISION = "recording-schema-4"


def test_pid_memory_current_reads_cgroupfs_and_handles_missing_or_mismatched(tmp_path):
    proc_root = tmp_path / "proc"
    cgroup_root = tmp_path / "cgroup"
    unit_group = cgroup_root / "user.slice" / "cobox-other-job1.service"
    unit_group.mkdir(parents=True)
    (unit_group / "memory.current").write_text("536870912\n")

    pid_dir = proc_root / "4242"
    pid_dir.mkdir(parents=True)
    (pid_dir / "cgroup").write_text("0::/user.slice/cobox-other-job1.service\n")

    assert (
        resource_usage.pid_memory_current(
            4242,
            unit_name="cobox-other-job1",
            proc_root=proc_root,
            cgroup_root=cgroup_root,
        )
        == 536870912
    )
    assert (
        resource_usage.pid_memory_current(
            4242,
            unit_name="cobox-other-job1.service",
            proc_root=proc_root,
            cgroup_root=cgroup_root,
        )
        == 536870912
    )
    # Mismatched unit name prevents reading an unrelated process after PID reuse.
    assert (
        resource_usage.pid_memory_current(
            4242,
            unit_name="cobox-other-different",
            proc_root=proc_root,
            cgroup_root=cgroup_root,
        )
        is None
    )
    # Missing pid, missing cgroup file, unreadable memory.current, or path escape -> None.
    assert (
        resource_usage.pid_memory_current(
            None, unit_name="cobox-other-job1", proc_root=proc_root, cgroup_root=cgroup_root
        )
        is None
    )
    assert (
        resource_usage.pid_memory_current(
            9999, unit_name="cobox-other-job1", proc_root=proc_root, cgroup_root=cgroup_root
        )
        is None
    )
    (unit_group / "memory.current").unlink()
    assert (
        resource_usage.pid_memory_current(
            4242, unit_name="cobox-other-job1", proc_root=proc_root, cgroup_root=cgroup_root
        )
        is None
    )
    (pid_dir / "cgroup").write_text("0::/../../etc/passwd\n")
    assert (
        resource_usage.pid_memory_current(
            4242, unit_name=None, proc_root=proc_root, cgroup_root=cgroup_root
        )
        is None
    )


def test_schema4_payload_shape_active_jobs_psi_queued_demand_and_claim_observed(
    config, ledger, monkeypatch, tmp_path
):
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    config = replace(
        config,
        pressure_relief=False,
        classes=Classes(**(config.classes.as_dict() | {"ingest": {"enabled": False}})),
    )
    observation = replace(healthy(), load1=100)
    manager = JobManager(
        ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: observation
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)

    # Active running job 1: memory comes from ResourceSampler latest reading.
    active_sampled = manager.submit_job(job_class="build", owner="alice", argv=["true"])
    ledger.mark_job_launching(active_sampled.id)
    ledger.mark_job_running(active_sampled.id)

    # Active running job 2: memory comes from cgroupfs fallback via pid + unit_name.
    active_cgroup = manager.submit_job(
        job_class="other",
        owner="bob",
        argv=["true"],
        demand={"ram_bytes": 512 * 1024**2, "cpu_cores": 1.5},
        background=True,
    )
    ledger.mark_job_launching(active_cgroup.id)
    ledger.mark_job_running(active_cgroup.id)
    ledger.update_job_pid(active_cgroup.id, 7777)

    # Active running job 3: cgroup unavailable -> gracefully None.
    active_missing = manager.submit_job(job_class="eval", owner="carol", argv=["true"])
    ledger.mark_job_launching(active_missing.id)
    ledger.mark_job_running(active_missing.id)
    ledger.update_job_pid(active_missing.id, 8888)

    # Active shared-claim holder job: claim_daemon set -> shared_claim_identity == job.id,
    # memory_current_bytes comes ONLY from claim_observed for its owning daemon (iso1),
    # never from local placeholder cgroup or another daemon's observation!
    claim_job = manager.submit_job(job_class="build", owner="isolated:dave", argv=["true"])
    ledger.mark_job_launching(claim_job.id)
    ledger.mark_job_running(claim_job.id)
    now_ts = timestamp()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET claim_daemon='iso1' WHERE id=?", (claim_job.id,))
        connection.execute(
            "INSERT INTO shared_claim_observed("
            "daemon_id, claim_identity, mem_current_bytes, observed_at, updated_at"
            ") VALUES ('iso1', ?, ?, ?, ?)",
            (claim_job.id, 768 * 1024**2, now_ts, now_ts),
        )
        # Another daemon attempting to report memory for iso1's claim must be ignored.
        connection.execute(
            "INSERT INTO shared_claim_observed("
            "daemon_id, claim_identity, mem_current_bytes, observed_at, updated_at"
            ") VALUES ('iso2', ?, ?, ?, ?)",
            (claim_job.id, 999 * 1024**2, now_ts, now_ts),
        )

    # Post-startup serving job (slot_released_at set): NOT in active_jobs.
    serving_job = manager.submit_job(job_class="other", owner="erin", argv=["true"])
    ledger.mark_job_launching(serving_job.id)
    ledger.mark_job_running(serving_job.id)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE job SET slot_released_at='2026-11-01T00:05:00Z' WHERE id=?",
            (serving_job.id,),
        )

    # Queued job to trigger recording (with explicit demand + background priority).
    queued_job = manager.submit_job(
        job_class="other",
        owner="frank",
        argv=["true"],
        demand={"ram_bytes": 256 * 1024**2, "cpu_cores": 0.5},
        background=True,
    )

    # Populate fresh sampler state with box PSI and job 1 memory reading
    # (plus a near-zero placeholder reading for claim_job that must be ignored!).
    sample_record = {
        "schema": 1,
        "observed_at": "2026-11-01T00:10:00Z",
        "box": {
            "pressure": {
                "cpu": {"some": {"avg10": 1.25, "avg60": 0.5, "avg300": 0.1, "total": 10}},
                "memory": {"some": {"avg10": 0.5, "avg60": 0.2, "avg300": 0.0, "total": 5}},
                "io": {"some": {"avg10": 2.75, "avg60": 1.0, "avg300": 0.5, "total": 20}},
            }
        },
        "jobs": {
            active_sampled.id: {"memory_bytes": 128 * 1024**2},
            claim_job.id: {"memory_bytes": 4096},
        },
    }
    sample_id = manager.readings._persist(sample_record)
    manager.readings._latest = (time.monotonic(), {**sample_record, "sample_id": sample_id})

    # Stub cgroupfs fallback: returns value for job 2, None for job 3.
    monkeypatch.setattr(
        manager,
        "_read_job_memory_bytes",
        lambda pid, unit: (
            256 * 1024**2 if pid == 7777 and unit == active_cgroup.unit_name else None
        ),
    )

    manager.tick()
    assert attempts.flush(ledger.database, 5)

    rows = replay.read_snapshot(ledger.database.path)
    admission_row = next(row for row in rows if row["kind"] == "admission")
    inputs = admission_row["inputs"]

    assert inputs["schema"] == 4
    assert inputs["pressure"] == {
        "cpu_some10": 1.25,
        "memory_some10": 0.5,
        "io_some10": 2.75,
    }
    assert inputs["classes"]["other"] == {"priority": "foreground", "enabled": True}
    assert inputs["classes"]["ingest"] == {"priority": "foreground", "enabled": False}
    assert inputs["config_version"] == decision_recording.digest(
        {key: inputs[key] for key in ("slots", "ceilings", "classes")}
    )
    assert set(inputs["tier_queue_epochs"]) >= {"foreground", "background"}

    # Check queued job metadata carries frozen demand, demand_source, and priority.
    assert len(inputs["queued"]) == 1
    queued_entry = inputs["queued"][0]
    assert queued_entry == {
        "id": queued_job.id,
        "job_class": "other",
        "owner": "frank",
        "position": 0,
        "priority": "background",
        "created_at": queued_job.created_at,
        "demand": {"ram_bytes": 256 * 1024**2, "cpu_cores": 0.5},
        "demand_source": "explicit",
    }

    # Check active_jobs metadata.
    active_by_id = {entry["id"]: entry for entry in inputs["active_jobs"]}
    assert set(active_by_id) == {
        active_sampled.id,
        active_cgroup.id,
        active_missing.id,
        claim_job.id,
    }
    assert serving_job.id not in active_by_id
    expected_keys = {
        "id",
        "job_class",
        "owner",
        "priority",
        "admitted_at",
        "started_at",
        "memory_current_bytes",
        "demand",
        "demand_source",
        "shared_claim_identity",
    }
    for entry in active_by_id.values():
        assert set(entry) == expected_keys
        assert entry["admitted_at"] is not None
        assert entry["started_at"] is not None
        assert isinstance(entry["demand"], dict)
        assert entry["demand"]["ram_bytes"] > 0
        assert entry["demand"]["cpu_cores"] > 0
        assert entry["demand_source"] in {"explicit", "learned", "default"}

    assert active_by_id[active_sampled.id]["priority"] == "foreground"
    assert active_by_id[active_sampled.id]["demand_source"] == "default"
    assert active_by_id[active_sampled.id]["memory_current_bytes"] == 128 * 1024**2
    assert active_by_id[active_cgroup.id]["priority"] == "background"
    assert active_by_id[active_cgroup.id]["demand"] == {
        "ram_bytes": 512 * 1024**2,
        "cpu_cores": 1.5,
    }
    assert active_by_id[active_cgroup.id]["demand_source"] == "explicit"
    assert active_by_id[active_cgroup.id]["memory_current_bytes"] == 256 * 1024**2
    assert active_by_id[active_missing.id]["memory_current_bytes"] is None
    assert active_by_id[active_sampled.id]["shared_claim_identity"] is None
    assert active_by_id[claim_job.id]["shared_claim_identity"] == claim_job.id
    assert active_by_id[claim_job.id]["memory_current_bytes"] == 768 * 1024**2


def test_schema4_pressure_graceful_none_when_readings_unavailable(config, ledger, monkeypatch):
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    manager = JobManager(
        ledger,
        replace(config, pressure_relief=False),
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: replace(healthy(), load1=100),
    )
    manager._recovered = True
    manager.submit_job(job_class="other", owner="alice", argv=["true"])
    manager.tick()
    assert attempts.flush(ledger.database, 5)

    rows = replay.read_snapshot(ledger.database.path)
    inputs = rows[0]["inputs"]
    assert inputs["schema"] == 4
    assert inputs["pressure"] == {
        "cpu_some10": None,
        "memory_some10": None,
        "io_some10": None,
    }
    assert inputs["active_jobs"] == []


def test_tier_queue_epochs_span_held_ticks_and_reset_when_tier_clears(config, ledger, monkeypatch):
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    config = replace(
        config,
        pressure_relief=False,
        ceilings=replace(config.ceilings, load1_max=10.0),
    )
    observation = replace(healthy(), load1=100)
    manager = JobManager(
        ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: observation
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(
        manager,
        "_launch",
        lambda job: (
            ledger.mark_job_launching(job.id, evidence=manager._decision_evidence),
            ledger.mark_job_running(job.id),
            True,
        )[-1],
    )

    first = manager.submit_job(
        job_class="other",
        owner="alice",
        argv=["true"],
        demand={"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0},
    )
    # Tick 1 & Tick 2: job is held by load1 -> foreground epoch stays constant, background rotates.
    manager.tick()
    manager.tick()
    # Tick 3: healthy -> first job admitted, zero held jobs left -> still epoch 1, then rotates!
    observation = healthy()
    manager.tick()
    assert ledger.get_job(first.id).state == "running"

    # Tick 4: second job arrives while first runs -> held by demand.cpu, new tier epoch.
    manager.submit_job(
        job_class="other",
        owner="bob",
        argv=["true"],
        demand={"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0},
    )
    manager.tick()
    assert attempts.flush(ledger.database, 5)

    with ledger.database.transaction() as connection:
        records = [
            json.loads(row["message"])
            for row in connection.execute(
                "SELECT i.message FROM decision_record r "
                "JOIN decision_input i ON i.id = r.input_id "
                "WHERE r.kind = 'admission' ORDER BY r.id"
            ).fetchall()
        ]
    assert len(records) == 4
    fg_epochs = [entry["tier_queue_epochs"]["foreground"] for entry in records]
    bg_epochs = [entry["tier_queue_epochs"]["background"] for entry in records]
    # Ticks 1, 2, 3 share one foreground contention episode; Tick 4 begins a fresh epoch even though
    # job 1 is still running!
    assert fg_epochs[0] == fg_epochs[1] == fg_epochs[2]
    assert fg_epochs[3] != fg_epochs[2]
    # Background had zero held jobs on every tick, so its epoch rotated independently.
    assert bg_epochs[0] != bg_epochs[1]


def test_active_jobs_size_limit_bounds_recording(config, ledger, monkeypatch):
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    monkeypatch.setattr(decision_recording, "MAX_ACTIVE_JOBS", 1)
    manager = JobManager(
        ledger,
        replace(config, pressure_relief=False),
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: replace(healthy(), load1=100),
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    for owner in ("alice", "bob"):
        job = manager.submit_job(job_class="other", owner=owner, argv=["true"])
        ledger.mark_job_launching(job.id)
        ledger.mark_job_running(job.id)
    manager.submit_job(job_class="other", owner="carol", argv=["true"])
    manager.tick()
    assert attempts.flush(ledger.database, 5)

    rows = replay.read_snapshot(ledger.database.path)
    admission_row = next(row for row in rows if row["kind"] == "admission")
    assert admission_row["inputs"]["active_jobs"] is None
    assert admission_row["inputs"]["active_jobs_unavailable"] == "active_jobs_size_limit"
    assert "unavailable" not in admission_row["inputs"]


def test_active_jobs_query_failure_records_unavailable_not_empty_list(config, ledger, monkeypatch):
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    manager = JobManager(
        ledger,
        replace(config, pressure_relief=False),
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: replace(healthy(), load1=100),
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_active_job_inputs", lambda _classes: None)
    manager.submit_job(job_class="other", owner="alice", argv=["true"])
    manager.tick()
    assert attempts.flush(ledger.database, 5)

    rows = replay.read_snapshot(ledger.database.path)
    admission_row = next(row for row in rows if row["kind"] == "admission")
    assert admission_row["inputs"]["active_jobs"] is None
    assert admission_row["inputs"]["active_jobs_unavailable"] == "query_failed"


def test_recording_input_build_error_never_blocks_admission(config, ledger, monkeypatch):
    manager = JobManager(
        ledger,
        replace(config, pressure_relief=False),
        hooks=DeploymentHooks(ledger),
        snapshot=healthy,
    )
    manager._recovered = True
    launched = []
    monkeypatch.setattr(
        manager,
        "_launch",
        lambda job: (launched.append(job.id), ledger.mark_job_running(job.id), True)[-1],
    )
    monkeypatch.setattr(
        "cobox.tower.jobs.extract_box_pressure",
        lambda _readings: (_ for _ in ()).throw(RuntimeError("recording probe boom")),
    )
    job = manager.submit_job(job_class="other", owner="alice", argv=["true"])
    manager.tick()
    assert launched == [job.id]
    assert ledger.get_job(job.id).state == "running"


def test_stale_claim_observed_is_ignored_in_active_jobs(config, ledger, monkeypatch):
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    manager = JobManager(
        ledger,
        replace(config, pressure_relief=False),
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: replace(healthy(), load1=100),
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)

    claim_job = manager.submit_job(job_class="build", owner="isolated:dave", argv=["true"])
    ledger.mark_job_launching(claim_job.id)
    ledger.mark_job_running(claim_job.id)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET claim_daemon='iso1' WHERE id=?", (claim_job.id,))
        connection.execute(
            "INSERT INTO shared_claim_observed("
            "daemon_id, claim_identity, mem_current_bytes, observed_at, updated_at"
            ") VALUES ('iso1', ?, ?, '2020-01-01T00:00:00Z', '2020-01-01T00:00:00Z')",
            (claim_job.id, 768 * 1024**2),
        )
    manager.submit_job(job_class="other", owner="alice", argv=["true"])
    manager.tick()
    assert attempts.flush(ledger.database, 5)

    rows = replay.read_snapshot(ledger.database.path)
    admission_row = next(row for row in rows if row["kind"] == "admission")
    active = admission_row["inputs"]["active_jobs"]
    assert len(active) == 1
    assert active[0]["id"] == claim_job.id
    assert active[0]["memory_current_bytes"] is None
