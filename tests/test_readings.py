from __future__ import annotations

import json
import sqlite3
import subprocess
import threading
import time
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from cobox.core import resource_usage
from cobox.core.config import Classes, load_config, load_defaults
from cobox.core.models import timestamp
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower import readings
from cobox.tower.jobs import JobManager, MachineSnapshot
from cobox.tower.readings import ResourceSampler, accumulate


def raw(cpu=1, memory=100, at=1, identity="one", peak=200, anon=25):
    return dict(
        cpu_seconds=cpu,
        memory_bytes=memory,
        memory_peak_bytes=peak,
        memory_anon_bytes=anon,
        monotonic=at,
        identity=identity,
    )


def healthy():
    return MachineSnapshot(1, 8, 64 * 1024**3, 4, 1000)


def summary(ledger, job):
    with ledger.database.transaction() as connection:
        row = connection.execute("SELECT * FROM job_usage WHERE job_id=?", (job.id,)).fetchone()
    return dict(row) | {"usage": json.loads(row["usage"])}


def test_cgroup_counters_and_unknown_files(tmp_path):
    group = tmp_path / "job.service"
    group.mkdir()
    (group / "cpu.stat").write_text("usage_usec 1250000\nuser_usec 1000000\n")
    (group / "memory.current").write_text("123")
    (group / "memory.peak").write_text("456")
    (group / "memory.stat").write_text("anon 23\nfile 100\nslab 12\n")
    (group / "memory.pressure").write_text("some avg10=1.5 avg60=0 avg300=0 total=42\n")
    value = resource_usage.cgroup_usage(group, root=tmp_path)
    assert value["cpu_seconds"] == 1.25
    assert value["memory_bytes"] == 123
    assert value["memory_peak_bytes"] == 456
    assert value["memory_anon_bytes"] == 23
    assert value["memory_file_bytes"] == 100
    assert value["memory_pressure"]["some"]["total"] == 42
    (group / "cpu.stat").write_text("usage_usec nonsense")
    (group / "memory.peak").unlink()
    value = resource_usage.cgroup_usage(group, root=tmp_path)
    assert value["cpu_seconds"] is value["memory_peak_bytes"] is None
    assert resource_usage.cgroup_usage(tmp_path, root=tmp_path)["cpu_seconds"] is None
    assert resource_usage.cgroup_usage(tmp_path.parent, root=tmp_path)["identity"] is None


def test_usage_integrates_observed_intervals_without_filling_gaps():
    value = accumulate({}, raw(), max_gap=10)
    value = accumulate(value, raw(cpu=5, memory=300, at=3, peak=400), max_gap=10)
    assert value["cpu_seconds"] == 5
    assert value["cpu_peak_cores"] == 2
    assert value["memory_peak_bytes"] == 400
    assert value["memory_byte_seconds"] == 400
    assert value["memory_observed_seconds"] == 2
    value = accumulate(value, {}, max_gap=10)
    value = accumulate(value, raw(cpu=7, memory=100, at=5), max_gap=10)
    assert value["cpu_seconds"] == 7
    assert value["memory_byte_seconds"] == 400
    value = accumulate(value, raw(cpu=8, at=100), max_gap=10)
    assert value["memory_observed_seconds"] == 2
    value = accumulate(value, raw(cpu=2, at=101, identity="two"), max_gap=10)
    assert value["cpu_seconds"] == 10
    assert value["memory_observed_seconds"] == 2


def test_usage_survives_restart_finish_and_sample_gc(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.mark_job_running(job.id)
    config = replace(config, readings=replace(config.readings, retention="1s", max_rows=2))
    sampler = ResourceSampler(ledger, config, healthy)
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw())
    sampler.sample()
    sampler = ResourceSampler(ledger, config, healthy)
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw(cpu=5, memory=300, at=3))
    sampler.sample()
    final = Path(job.log_path).with_suffix(".usage")
    final.write_text(json.dumps(raw(cpu=6, memory=100, at=4, peak=500)))
    ledger.finish_job(job.id, "succeeded")
    sampler.sample()
    value = summary(ledger, job)
    assert value["finalized"] == 1
    assert value["usage"]["cpu_seconds"] == 6
    assert value["usage"]["memory_peak_bytes"] == 500
    assert value["usage"]["memory_byte_seconds"] == 600
    assert value["usage"]["memory_observed_seconds"] == 3
    assert value["usage"]["memory_anon_peak_bytes"] == 25
    assert value["usage"]["memory_anon_byte_seconds"] == 50
    assert value["usage"]["memory_anon_observed_seconds"] == 2
    assert value["usage"]["final_counters"] is True
    assert not final.exists()
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO resource_sample(ts,subject,message) VALUES(?,?,?)",
            ("2000-01-01T00:00:00Z", "test", "{}"),
        )
    ledger.append_event("job.held", job.id, "{}", at="2000-01-01T00:00:00Z")
    sampler._persist(dict(schema=1, observed_at=readings.timestamp(), box=None))
    sampler._persist(dict(schema=1, observed_at=readings.timestamp(), box=None))
    events = ledger.list_events(100)
    assert len(ledger.list_events(kind="resource.sample")) == 2
    assert not any(e.kind == "resource.sample" for e in events)
    assert any(e.kind == "job.held" for e in events)
    assert summary(ledger, job) == value


def test_missing_job_accounting_stays_unknown(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.mark_job_running(job.id)
    sampler = ResourceSampler(ledger, config, healthy)

    def broken(_):
        raise subprocess.TimeoutExpired("systemctl", 1)

    monkeypatch.setattr(readings, "unit_usage", broken)
    sampler.sample()
    ledger.finish_job(job.id, "failed")
    sampler.sample()
    sampler.sample()
    result = summary(ledger, job)
    assert result["finalized"] == 1
    assert result["usage"]["cpu_seconds"] is None
    assert result["usage"]["memory_byte_seconds"] is None
    assert result["usage"]["missing_samples"] == 2
    assert result["usage"]["final_counters"] is False


@pytest.mark.serial
@pytest.mark.parametrize("mode", ["working", "broken", "slow"])
@pytest.mark.parametrize("load", [1, 100])
def test_admission_outcomes_do_not_depend_on_sampler(config, ledger, monkeypatch, mode, load):
    config = replace(config, pressure_relief=False)
    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: replace(healthy(), load1=load),
    )
    manager._recovered = True
    entered, release = threading.Event(), threading.Event()
    original = manager.readings.box

    def sample_box():
        entered.set()
        if mode == "broken":
            raise OSError("broken sampler")
        if mode == "slow":
            release.wait(5)
        return original()

    monkeypatch.setattr(manager.readings, "box", sample_box)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])

    def launch(job):
        ledger.mark_job_launching(job.id, evidence=manager._decision_evidence)
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)
    if mode == "working":
        manager.readings.sample()
    else:
        manager.readings.start()
        assert entered.wait(1)
    completed = threading.Event()
    errors = []

    def tick():
        try:
            manager.tick()
        except Exception as error:
            errors.append(error)
        finally:
            completed.set()

    thread = threading.Thread(target=tick)
    thread.start()
    try:
        assert completed.wait(1), "sampling blocked admission"
        assert errors == []
        assert ledger.get_job(job.id).state == ("running" if load == 1 else "queued")
        kind = "job.launching" if load == 1 else "job.held"
        event = next(e for e in ledger.list_events() if e.kind == kind)
        evidence = json.loads(event.message)
        assert evidence["snapshot"]["load1"] == load
        assert evidence["classes"] == config.classes.as_dict()
        assert evidence["slots"] == config.classes.compatibility_slots()
        assert "readings" in evidence
        if mode == "working":
            assert evidence["readings"]["box"]["pressure"]
        else:
            assert evidence["readings"]["box"] is None
    finally:
        release.set()
        manager.readings.stop()
        thread.join(2)
        if manager.readings._thread:
            manager.readings._thread.join(2)


def test_stale_and_oversized_samples_are_unknown(config, ledger, monkeypatch):
    sampler = ResourceSampler(ledger, config, healthy)
    sampler._latest = (time.monotonic() - 1000, {"box": "old"})
    assert sampler.current()["box"] is None
    monkeypatch.setattr(sampler, "box", lambda: {"big": "x" * readings.MAX_SAMPLE_BYTES})
    sampler.sample()
    assert sampler.current()["box"] is None
    assert sampler.current()["unavailable"] == "size_limit"


@pytest.mark.parametrize(
    "key,value",
    [
        ("interval_seconds", "0"),
        ("interval_seconds", "301"),
        ("interval_seconds", "nan"),
        ("interval_seconds", "true"),
        ("max_rows", "0"),
        ("max_rows", "10000001"),
        ("retention", '"0s"'),
        ("retention", '"367d"'),
        ("persist_interval_seconds", "0"),
        ("persist_interval_seconds", "nan"),
        ("final_grace_seconds", "0"),
        ("final_grace_seconds", "true"),
    ],
)
def test_config_rejects_unbounded_readings(tmp_path, key, value):
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/checkout"\n[readings]\n{key} = {value}\n')
    with pytest.raises(ValueError):
        load_config(path)


def test_config_readings_overlay_uses_defaults(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n[readings]\ninterval_seconds = 30\n')
    assert load_config(path).readings == replace(load_defaults().readings, interval_seconds=30)


def test_final_hook_does_not_inflate_cpu_peak():
    value = accumulate({}, raw(cpu=1, at=1), max_gap=10)
    value = accumulate(value, raw(cpu=2, at=2), max_gap=10)
    value = accumulate(value, raw(cpu=10, at=2.01, peak=1000), max_gap=10, final=True)
    assert value["cpu_seconds"] == 10
    assert value["cpu_peak_cores"] == 1
    assert value["memory_peak_bytes"] == 1000
    short = accumulate({}, raw(), max_gap=10, final=True)
    assert short["cpu_peak_cores"] is None


def test_box_reads_current_memory_once(config, ledger, monkeypatch):
    sampler = ResourceSampler(ledger, config, healthy)
    sampler.observe(healthy(), config)
    original = readings.read_text
    calls = []

    def read(path):
        if str(path) == "/proc/meminfo":
            calls.append(path)
            return "MemTotal: 999 kB\nMemAvailable: 123 kB\n"
        if str(path) == "/proc/loadavg":
            return "2.5 1.0 0.5 1/100 123"
        return original(path)

    monkeypatch.setattr(readings, "read_text", read)
    sampler.sample()
    value = sampler.current()
    assert value["box"]["load1"] == 2.5
    assert value["box"]["memory_available_bytes"] == 123 * 1024
    assert value["box"]["memory_total_bytes"] == 999 * 1024
    assert len(calls) == 1
    persisted = json.loads(ledger.list_events(kind="resource.sample")[0].message)
    assert "snapshot" not in persisted
    assert "mem_available_bytes" not in persisted["shared"]


def test_idle_history_ignores_changing_gauges_and_probe_clocks(config, ledger, monkeypatch):
    sampler = ResourceSampler(ledger, config, healthy)
    clock = [0.0]
    epoch = datetime.now(UTC)
    monkeypatch.setattr(readings.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        readings, "timestamp", lambda: timestamp(epoch + timedelta(seconds=clock[0]))
    )
    monkeypatch.setattr(
        sampler,
        "box",
        lambda: dict(
            load1=clock[0],
            memory_available_bytes=123 + clock[0],
            disk_free_bytes=456 + clock[0],
            pressure={"cpu": {"some": {"avg10": clock[0], "total": clock[0]}}},
            cpu_ticks=[clock[0]] * 10,
        ),
    )
    for cycle in range(
        int(config.readings.persist_interval_seconds / config.readings.interval_seconds) + 1
    ):
        clock[0] = cycle * config.readings.interval_seconds
        sampler.observe(
            replace(
                healthy(),
                pg_client_backends=cycle,
                pg_observed_at=str(cycle),
                qdrant_observed_at=str(cycle),
                qdrant_allocated_bytes=cycle,
            ),
            config,
        )
        sampler.sample()
        assert sampler.current()["observed_at"] == timestamp(epoch + timedelta(seconds=clock[0]))
        assert sampler.current()["box"] == sampler.box()
        if cycle == 0:
            first = sampler.current()
        elif clock[0] < config.readings.persist_interval_seconds:
            assert sampler.current()["sample_id"] == first["sample_id"]
        assert len(ledger.list_events(kind="resource.sample")) == (
            2 if clock[0] == config.readings.persist_interval_seconds else 1
        )
    assert not ledger.list_events()


@pytest.mark.parametrize("load", [1, 100])
def test_decisions_capture_pressure_burst_between_coarse_rows(config, ledger, monkeypatch, load):
    config = replace(config, pressure_relief=False)
    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: replace(healthy(), load1=load),
    )
    manager._recovered = True
    sampler = manager.readings
    clock = [10.0]
    epoch = datetime.now(UTC)
    psi = [10.0]
    monkeypatch.setattr(readings.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        readings, "timestamp", lambda: timestamp(epoch + timedelta(seconds=clock[0]))
    )
    monkeypatch.setattr(sampler, "box", lambda: dict(pressure={"cpu": {"some": {"avg10": psi[0]}}}))
    manager._admission_snapshot()
    sampler.sample()
    sample = ledger.list_events(kind="resource.sample")[0]
    clock[0] += 250
    psi[0] = 90.0
    sampler.sample()
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])

    def launch(job):
        ledger.mark_job_launching(job.id, evidence=manager._decision_evidence)
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)
    manager.tick()
    kind = "job.launching" if load == 1 else "job.held"
    event = next(e for e in ledger.list_events() if e.kind == kind and e.subject == job.id)
    evidence = json.loads(event.message)["readings"]
    assert evidence["box"]["pressure"]["cpu"]["some"]["avg10"] == 90.0
    assert evidence["observed_at"] == timestamp(epoch + timedelta(seconds=clock[0]))
    assert evidence["sample_id"] == sample.id
    assert ledger.list_events(kind="resource.sample") == [sample]
    assert json.loads(sample.message)["box"]["pressure"]["cpu"]["some"]["avg10"] == 10.0
    assert json.loads(sample.message)["observed_at"] == timestamp(epoch + timedelta(seconds=10))


def test_failed_cycle_does_not_reuse_previous_evidence(config, ledger, monkeypatch):
    sampler = ResourceSampler(ledger, config, healthy)
    sampler.sample()
    assert sampler.current()["box"] is not None

    def broken():
        raise OSError("broken sampler")

    monkeypatch.setattr(sampler, "box", broken)
    monkeypatch.setattr(sampler._stop, "wait", lambda _: sampler.stop())
    sampler._run()
    assert sampler.current()["box"] is None
    assert sampler.current()["observed_at"] is None


def test_history_persists_class_and_ceiling_changes_immediately(config, ledger, monkeypatch):
    sampler = ResourceSampler(ledger, config, healthy)
    monkeypatch.setattr(readings.time, "monotonic", lambda: 10.0)
    sampler.observe(healthy(), config)
    sampler.sample()
    changed = replace(
        config,
        classes=Classes(**(config.classes.as_dict() | {"other": {"enabled": False}})),
    )
    sampler.observe(healthy(), changed)
    sampler.sample()
    changed = replace(changed, ceilings=replace(changed.ceilings, load1_max=123.0))
    sampler.observe(healthy(), changed)
    sampler.sample()
    records = [json.loads(event.message) for event in ledger.list_events(kind="resource.sample")]
    assert len(records) == 3
    assert records[0]["ceilings"]["load1_max"] == 123.0
    assert records[1]["classes"]["other"]["enabled"] is False
    assert records[1]["slots"]["other"] == 0


def test_history_persists_probe_availability_and_job_membership(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    sampler = manager.readings
    monkeypatch.setattr(readings.time, "monotonic", lambda: 10.0)
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw())
    sampler.observe(healthy(), config)
    sampler.sample()
    sampler.observe(replace(healthy(), pg_client_backends=None), config)
    sampler.sample()
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.mark_job_running(job.id)
    sampler.sample()
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw(cpu=2, memory=200, anon=100))
    sampler.sample()
    assert len(ledger.list_events(kind="resource.sample")) == 3
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw(memory=None))
    sampler.sample()
    assert len(ledger.list_events(kind="resource.sample")) == 4


def test_default_cap_agrees_with_periodic_retention():
    from math import ceil

    from cobox.core.models import parse_duration

    settings = load_defaults().readings
    retention = parse_duration(settings.retention).total_seconds()
    assert settings.persist_interval_seconds > settings.interval_seconds
    assert settings.max_rows == ceil(retention / settings.persist_interval_seconds) + 1


@pytest.mark.parametrize("state", ["succeeded", "failed", "cancelled"])
def test_terminal_waits_for_loaded_unit_then_reads_final_counters(
    config, ledger, monkeypatch, state
):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"], env={"A": "1"})
    ledger.mark_job_running(job.id)
    sampler = manager.readings
    loaded = [True]
    monkeypatch.setattr(readings, "unit_loaded", lambda _: loaded[0])
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw())
    sampler.sample()
    ledger.finish_job(job.id, state)
    # Wrapper exit precedes child termination and stop-post by several cycles.
    for _ in range(4):
        sampler.sample()
        assert summary(ledger, job)["finalized"] == 0
    final_path = Path(job.log_path).with_suffix(".usage")
    final_path.write_text(json.dumps(raw(cpu=10, at=1.01, peak=999)))
    sampler.sample()
    assert summary(ledger, job)["finalized"] == 0
    assert not final_path.exists()
    loaded[0] = False
    sampler.sample()
    result = summary(ledger, job)
    assert result["finalized"] == 1
    assert result["usage"]["final_counters"] is True
    assert result["usage"]["cpu_seconds"] == 10
    assert result["usage"]["last"]["cpu_seconds"] == 10
    assert result["usage"]["memory_peak_bytes"] == 999
    assert result["usage"]["cpu_peak_cores"] is None


@pytest.mark.parametrize("exit_code,end_reason", [(137, "stopped_externally"), (7, None)])
def test_exit_classification_and_log_trimming_preserve_final_usage(
    config, ledger, monkeypatch, exit_code, end_reason
):
    from cobox.core import details

    config = replace(config, recording=replace(config.recording, log_max_bytes=64))
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"], env={"A": "1"})
    ledger.mark_job_running(job.id)
    log = Path(job.log_path)
    log.write_text("head\n" + "x" * 1000 + "\ntail\n")
    final = log.with_suffix(".usage")
    temporary = log.with_suffix(".usage.new")
    capture = json.dumps(raw(cpu=9, at=3, peak=999))
    final.write_text(capture)
    temporary.write_text(capture)
    details.trim_running_logs(ledger.database, config)
    assert manager.read_log(job.id).startswith("head\n")
    assert manager.read_log(job.id).endswith("\ntail\n")
    assert final.read_text() == capture
    assert temporary.read_text() == capture
    final.unlink()

    monkeypatch.setattr(manager, "_unit_status", lambda _: {"Result": "exit-code"})
    monkeypatch.setattr(readings, "unit_loaded", lambda _: True)
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw())
    manager._record_file_exit(job, exit_code)
    ended = ledger.get_job(job.id)
    assert ended.state == "failed" and ended.exit_code == exit_code
    assert ended.end_reason == end_reason
    assert not manager._env_path(job).exists()
    # Children keep the unit loaded after its wrapper writes the exit file.
    manager.readings.sample()
    assert summary(ledger, job)["finalized"] == 0
    temporary.replace(final)
    details.prune(ledger.database, config)
    assert final.read_text() == capture
    manager.readings.sample()
    assert summary(ledger, job)["usage"]["final_counters"] is True
    assert summary(ledger, job)["finalized"] == 0
    monkeypatch.setattr(readings, "unit_loaded", lambda _: False)
    manager.readings.sample()
    result = summary(ledger, job)
    assert result["finalized"] == 1
    assert result["usage"]["cpu_seconds"] == 9
    assert result["usage"]["memory_peak_bytes"] == 999
    assert not final.exists()


@pytest.mark.parametrize("content", ["{", "[]", "null", "", '{"cpu_seconds": 1}'])
def test_terminal_grace_is_bounded_and_cleans_malformed_or_late_files(
    config, ledger, monkeypatch, content
):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.finish_job(job.id, "failed")
    sampler = manager.readings
    monkeypatch.setattr(readings, "unit_loaded", lambda _: True)
    monkeypatch.setattr(readings, "unit_usage", lambda _: {})
    observed = ["2026-10-31T10:00:00Z"]
    monkeypatch.setattr(readings, "timestamp", lambda: observed[0])
    path = Path(job.log_path).with_suffix(".usage")
    path.write_text(content)
    sampler.sample()
    assert not path.exists()
    assert summary(ledger, job)["finalized"] == 0
    observed[0] = "2026-10-31T11:00:00Z"
    sampler.sample()
    assert summary(ledger, job)["finalized"] == 1
    path.write_text(content)
    path.with_suffix(".usage.new").write_text(content)
    sampler.sample()
    assert not path.exists()
    assert not path.with_suffix(".usage.new").exists()


def test_live_jobs_are_sampled_each_cycle_ahead_of_terminal_backlog(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    with ledger.database.transaction() as connection:
        connection.executemany(
            "INSERT INTO job(id,class,owner,argv,env_keys,state,created_at) "
            "VALUES(?, 'other','old','[]','[]','succeeded','now')",
            [(f"old-{i:04}",) for i in range(readings.MAX_JOBS * 3)],
        )
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.mark_job_running(job.id)
    calls = []

    def read(unit):
        calls.append(unit)
        return raw(cpu=len(calls), at=len(calls) * config.readings.interval_seconds)

    monkeypatch.setattr(readings, "unit_usage", read)
    monkeypatch.setattr(readings, "unit_loaded", lambda _: False)
    for _ in range(5):
        manager.readings.sample()
    assert calls == [job.unit_name] * 5
    assert summary(ledger, job)["usage"]["memory_observed_seconds"] == 20
    with ledger.database.transaction() as connection:
        assert (
            connection.execute("SELECT COUNT(*) FROM job_usage WHERE finalized=1").fetchone()[0]
            == readings.MAX_JOBS * 3
        )


def test_decision_evidence_is_bounded_and_references_persisted_sample(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    for _ in range(20):
        job = manager.submit_job(job_class="other", owner="a", argv=["true"])
        ledger.mark_job_running(job.id)
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw())
    manager._admission_snapshot()
    manager.readings.sample()
    evidence = manager.readings.current()
    assert "jobs" not in evidence and "snapshot" not in evidence and "shared" not in evidence
    assert len(json.dumps(evidence)) < 2500
    sample = ledger.list_events(kind="resource.sample")[0]
    assert evidence["sample_id"] == sample.id
    record = json.loads(sample.message)
    assert evidence["box"] == record["box"]
    assert evidence["observed_at"] == record["observed_at"]
    assert len(record["jobs"]) == 20


def test_provider_check_unavailable_hold_carries_readings(config, ledger, managed, monkeypatch):
    managed()
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(
        job_class="other", owner="a", argv=["true"], deployment_instance="sample"
    )
    manager.readings.sample()
    manager._decision_evidence = dict(readings=manager.readings.current())

    def unavailable(_):
        raise OSError("ledger temporarily unavailable")

    monkeypatch.setattr(ledger, "get_deployment", unavailable)
    assert not manager._provider_allows_launch(job)
    event = next(e for e in ledger.list_events() if e.kind == "job.held")
    assert json.loads(event.message)["readings"] == manager._decision_evidence["readings"]


def test_shared_placeholder_usage_is_marked_without_owner_prefix(config, ledger, monkeypatch):
    from cobox.tower.shared import SharedAdmission

    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    local = manager.submit_job(job_class="other", owner="alice", argv=["true"])
    shared = SharedAdmission("http://unused", ledger, config.state_dir, config.require_daemon_id())
    payloads = []

    def request(*args, **kwargs):
        payloads.append(kwargs["json"])
        return dict(id="holder", state="queued")

    monkeypatch.setattr(shared, "_request", request)
    assert not shared.allows_launch(local)
    shared._support = True
    shared.reconcile()
    placeholder = manager.submit_job(job_class="other", owner="plain", argv=payloads[0]["argv"])
    ledger.mark_job_running(placeholder.id)
    monkeypatch.setattr(readings, "unit_usage", lambda _: raw())
    manager.readings.sample()
    assert summary(ledger, placeholder)["usage"]["kind"] == "shared_hold"
    assert summary(ledger, placeholder)["usage"]["cpu_seconds"] == 1


def test_final_hook_arriving_during_unit_collection_is_consumed(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.finish_job(job.id, "succeeded")
    path = Path(job.log_path).with_suffix(".usage")

    def collected(_):
        path.write_text(json.dumps(raw(cpu=9)))
        return False

    monkeypatch.setattr(readings, "unit_loaded", collected)
    manager.readings.sample()
    value = summary(ledger, job)
    assert value["finalized"] == 1
    assert value["usage"]["final_counters"] is True
    assert value["usage"]["cpu_seconds"] == 9
    assert not path.exists()


def test_active_probe_does_not_delete_a_new_stop_post_capture(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.mark_job_running(job.id)
    path = Path(job.log_path).with_suffix(".usage")

    def racing_hook(_):
        path.write_text(json.dumps(raw(cpu=9)))
        return raw()

    monkeypatch.setattr(readings, "unit_usage", racing_hook)
    manager.readings.sample()
    assert path.exists()
    ledger.finish_job(job.id, "succeeded")
    monkeypatch.setattr(readings, "unit_loaded", lambda _: False)
    manager.readings.sample()
    assert summary(ledger, job)["usage"]["cpu_seconds"] == 9
    assert not path.exists()


def test_repeated_failed_probes_do_not_flood_history(config, ledger, monkeypatch):
    sampler = ResourceSampler(ledger, config, healthy)

    def broken():
        raise OSError("probe unavailable")

    def wait(_):
        if len(ledger.list_events(kind="resource.sample")):
            sampler._stop.set()

    monkeypatch.setattr(sampler, "box", broken)
    monkeypatch.setattr(sampler._stop, "wait", wait)
    sampler._run()
    first = ledger.list_events(kind="resource.sample")
    sampler._stop.clear()
    sampler._run()
    assert ledger.list_events(kind="resource.sample") == first
    assert sampler.current()["box"] is None
    monkeypatch.setattr(sampler, "box", lambda: {"memory_available_bytes": 123})
    sampler.sample()
    assert len(ledger.list_events(kind="resource.sample")) == 2


def test_maximum_accounting_interval_uses_default_grace(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text('repository="/checkout"\n[readings]\ninterval_seconds=300\n')
    assert load_config(path).readings.interval_seconds == 300


def test_anonymous_usage_excludes_cache_and_final_hook():
    value = accumulate({}, raw(memory=1000, anon=100), max_gap=10)
    value = accumulate(value, raw(memory=3000, anon=300, at=3), max_gap=10)
    assert value["memory_anon_peak_bytes"] == 300
    assert value["memory_anon_byte_seconds"] == 400
    assert value["memory_anon_observed_seconds"] == 2
    assert value["memory_byte_seconds"] == 4000
    # Stop-post can dwarf the workload, but is not a sampled anon observation.
    value = accumulate(value, raw(memory=9000, anon=900, at=4), max_gap=10, final=True)
    assert value["memory_anon_peak_bytes"] == 300
    assert value["memory_anon_byte_seconds"] == 400
    assert value["memory_anon_observed_seconds"] == 2
    short = accumulate({}, raw(anon=900), max_gap=10, final=True)
    assert short["memory_anon_peak_bytes"] is None
    assert short["memory_anon_byte_seconds"] is None
    assert short["memory_anon_observed_seconds"] == 0


def test_anonymous_usage_preserves_unknowns_gaps_and_cgroup_boundaries():
    value = accumulate({}, raw(anon=None), max_gap=10)
    value = accumulate(value, raw(anon=0, at=2), max_gap=10)
    assert value["memory_anon_peak_bytes"] == 0
    assert value["memory_anon_byte_seconds"] is None
    value = accumulate(value, raw(anon=100, at=100), max_gap=10)
    value = accumulate(value, raw(anon=200, at=101, identity="two"), max_gap=10)
    assert value["memory_anon_byte_seconds"] is None
    value = accumulate(value, raw(anon=400, at=103, identity="two"), max_gap=10)
    assert value["memory_anon_byte_seconds"] == 600
    assert value["memory_anon_observed_seconds"] == 2


def test_terminal_finalization_does_not_rotate_through_finalized_history(
    config, ledger, monkeypatch
):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    with ledger.database.transaction() as connection:
        connection.executemany(
            "INSERT INTO job(id,class,owner,argv,env_keys,state,created_at) "
            "VALUES(?, 'other','old','[]','[]','succeeded','now')",
            [(f"old-{i:04}",) for i in range(5000)],
        )
        connection.execute(
            "INSERT INTO job_usage(job_id, updated_at, finalized, usage) "
            "SELECT id, 'now', 1, '{}' FROM job"
        )
    sampler = manager.readings
    sampler.sample()  # Begin the late-file sweep before a new job finishes.
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.finish_job(job.id, "succeeded")
    monkeypatch.setattr(readings, "unit_loaded", lambda _: False)
    for _ in range(3):
        sampler.sample()
    assert summary(ledger, job)["finalized"] == 1


@pytest.mark.parametrize("content", [json.dumps(raw(cpu=9)), "{"])
@pytest.mark.parametrize("failure", ["write", "commit"])
def test_failed_usage_transaction_keeps_final_capture(
    config, ledger, monkeypatch, content, failure
):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    job = manager.submit_job(job_class="other", owner="a", argv=["true"])
    ledger.finish_job(job.id, "succeeded")
    path = Path(job.log_path).with_suffix(".usage")
    path.write_text(content)
    monkeypatch.setattr(readings, "unit_loaded", lambda _: False)
    transaction = ledger.database.transaction

    @contextmanager
    def broken_transaction(**kwargs):
        with transaction(**kwargs) as connection:
            if failure == "write":
                connection.execute(
                    "CREATE TEMP TRIGGER reject_usage BEFORE INSERT ON job_usage "
                    "BEGIN SELECT RAISE(ABORT, 'write failed'); END"
                )
            yield connection
            if failure == "commit" and connection.total_changes:
                raise sqlite3.OperationalError("commit failed")

    with monkeypatch.context() as patch:
        patch.setattr(ledger.database, "transaction", broken_transaction)
        with pytest.raises(sqlite3.DatabaseError):
            manager.readings.sample()
    assert path.read_text() == content
    with ledger.database.transaction() as connection:
        assert (
            connection.execute("SELECT * FROM job_usage WHERE job_id=?", (job.id,)).fetchone()
            is None
        )
    manager.readings.sample()
    assert not path.exists()
    result = summary(ledger, job)
    assert result["finalized"] == 1
    assert result["usage"]["cpu_seconds"] == (9 if content != "{" else None)


def test_cgroup_usage_reads_memory_events_oom_kill(tmp_path):
    group = tmp_path / "oom.service"
    group.mkdir()
    (group / "memory.events").write_text("low 0\nhigh 0\nmax 3\noom 1\noom_kill 2\n")
    usage = resource_usage.cgroup_usage(group, root=tmp_path)
    assert usage["memory_oom_kill"] == 2

    (group / "memory.events").write_text("low 0\noom_kill 0\noom_group_kill 1\n")
    usage_group = resource_usage.cgroup_usage(group, root=tmp_path)
    assert usage_group["memory_oom_kill"] == 1

    (group / "memory.events").unlink()
    assert resource_usage.cgroup_usage(group, root=tmp_path)["memory_oom_kill"] is None


def test_sampler_classifies_confirmed_oom_vs_intentional_cobox_cancel(config, ledger, monkeypatch):
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    sampler = manager.readings
    monkeypatch.setattr(readings, "unit_loaded", lambda _: False)
    monkeypatch.setattr(readings, "unit_usage", lambda _: {})

    # 1. Cgroup memory.events oom_kill > 0 -> oom_killed = 1.
    oom_cgroup = manager.submit_job(job_class="build", owner="alice", argv=["true"])
    Path(oom_cgroup.log_path).with_suffix(".usage").write_text(
        json.dumps(raw(peak=2 * 1024**3) | {"memory_oom_kill": 1})
    )
    ledger.finish_job(oom_cgroup.id, "failed", exit_code=137)

    # 2. Cgroup OOM unavailable + external SIGKILL without Cobox stop intent -> oom_killed = 1.
    oom_sigkill = manager.submit_job(job_class="build", owner="alice", argv=["true"])
    ledger.finish_job(
        oom_sigkill.id,
        "failed",
        exit_code=137,
        error="killed by SIGKILL (signal 9), which cobox did not send",
        end_reason="stopped_externally",
    )

    # 3. Cobox intentional cancellation with exit 137 -> NEVER oom_killed (0)!
    cobox_cancel = manager.submit_job(job_class="build", owner="alice", argv=["true"])
    ledger.record_job_stop(cobox_cancel.id, "cancelled by request")
    ledger.finish_job(cobox_cancel.id, "cancelled", exit_code=137, error="cancelled by request")

    # 4. Cgroup counters explicitly report oom_kill == 0 even on external SIGKILL -> oom_killed = 0!
    non_oom_sigkill = manager.submit_job(job_class="build", owner="alice", argv=["true"])
    Path(non_oom_sigkill.log_path).with_suffix(".usage").write_text(
        json.dumps(raw(peak=512 * 1024**2) | {"memory_oom_kill": 0})
    )
    ledger.finish_job(
        non_oom_sigkill.id,
        "failed",
        exit_code=137,
        error="killed by SIGKILL (signal 9), which cobox did not send",
        end_reason="stopped_externally",
    )

    sampler.sample()
    assert summary(ledger, oom_cgroup)["oom_killed"] == 1
    assert summary(ledger, oom_sigkill)["oom_killed"] == 1
    assert summary(ledger, cobox_cancel)["oom_killed"] == 0
    assert summary(ledger, non_oom_sigkill)["oom_killed"] == 0
    assert summary(ledger, oom_cgroup)["job_class"] == "build"
