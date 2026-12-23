from __future__ import annotations

import json
from dataclasses import replace
from subprocess import CompletedProcess, TimeoutExpired

import pytest
from conftest import config_defaults

from cobox.hangar import lifecycle
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower import qdrant_memory as memory
from cobox.tower.decisions import ceiling_holds
from cobox.tower.jobs import JobManager, MachineSnapshot, MachineSnapshotter

SAMPLE = memory.PressureSampler.sample
UID = "ebd1bc15-1644-489d-b9c1-efde452d6c69"
OTHER_UID = "abd1bc15-1644-489d-b9c1-efde452d6c69"


@pytest.fixture
def cgroup(tmp_path, monkeypatch):
    pod = {"metadata": {"uid": UID}, "status": {"phase": "Running"}}
    pods = [pod]
    monkeypatch.setattr(
        memory.shell,
        "run",
        lambda *_a, **_k: CompletedProcess([], 0, json.dumps({"items": pods}), ""),
    )
    monkeypatch.setattr(memory.PressureSampler, "sample", SAMPLE)
    clock = [0.0]
    sampler = memory.PressureSampler(tmp_path, monotonic=lambda: clock[0])

    def populate(path, avg10=2, avg60=1, maximum=200, high=0):
        path.mkdir(parents=True, exist_ok=True)
        (path / "memory.pressure").write_text(
            f"some avg10={avg10} avg60={avg60} avg300=0.00 total=123456\n"
            "full avg10=0.00 avg60=0.00 avg300=0.00 total=123\n"
        )
        (path / "memory.events").write_text(f"low 0\nhigh {high}\nmax {maximum}\noom 0\n")

    return sampler, clock, pods, populate


@pytest.mark.parametrize("systemd", [False, True])
@pytest.mark.parametrize("qos", ["", "burstable", "besteffort"])
def test_uid_mapping_psi_and_event_rates(cgroup, systemd, qos):
    sampler, clock, pods, populate = cgroup
    if systemd:
        prefix = "kubepods" + (f"-{qos}" if qos else "")
        path = sampler.root / "kubepods.slice"
        if qos:
            path /= f"{prefix}.slice"
        path /= f"{prefix}-pod{UID.replace('-', '_')}.slice"
    else:
        path = sampler.root / "kubepods" / qos / f"pod{UID}"
    populate(path)
    first = sampler.sample()
    assert first.pod_uid == UID and first.cgroup == str(path) and first.observed_at
    assert (first.some_avg10, first.some_avg60) == (2, 1)
    assert first.max_events_per_second is None
    populate(path, maximum=220, high=4)
    clock[0] = 2
    second = sampler.sample()
    assert second.max_events_per_second == 10
    assert second.high_events_per_second == 2
    assert second.interval_seconds == 2
    # A counter reset and a peer replacement each require a fresh baseline.
    populate(path, maximum=1, high=0)
    clock[0] = 4
    assert sampler.sample().max_events_per_second is None
    pods[0]["metadata"]["uid"] = OTHER_UID
    populate(
        path.with_name(
            path.name.replace(UID, OTHER_UID).replace(
                UID.replace("-", "_"), OTHER_UID.replace("-", "_")
            )
        )
    )
    clock[0] = 6
    assert sampler.sample().max_events_per_second is None


@pytest.mark.parametrize(
    "failure",
    [
        "absent",
        "multiple",
        "deleting",
        "pending",
        "remote",
        "timeout",
        "bad_psi",
        "bad_events",
        "missing_events",
        "bad_uid",
    ],
)
def test_unavailable_measurement_breaks_rate_baseline(cgroup, monkeypatch, failure):
    sampler, clock, pods, populate = cgroup
    path = sampler.root / "kubepods" / f"pod{UID}"
    populate(path)
    assert sampler.sample() is not None
    if failure == "absent":
        pods.clear()
    elif failure == "multiple":
        pods.append(pods[0])
    elif failure == "deleting":
        pods[0]["metadata"]["deletionTimestamp"] = "2026-10-16T00:00:00Z"
    elif failure == "pending":
        pods[0]["status"]["phase"] = "Pending"
    elif failure == "remote":
        pods[0]["metadata"]["uid"] = OTHER_UID
    elif failure == "timeout":

        def timeout(*_a, **_k):
            raise TimeoutExpired("kubectl", 5)

        monkeypatch.setattr(memory.shell, "run", timeout)
    elif failure == "bad_psi":
        populate(path, avg10="nan")
    elif failure == "bad_events":
        populate(path, maximum=-1)
    elif failure == "missing_events":
        (path / "memory.events").unlink()
    elif failure == "bad_uid":
        pods[0]["metadata"]["uid"] = "../../other"
    clock[0] = 2
    assert sampler.sample() is None
    assert sampler._previous is None


def test_full_page_cache_and_limit_events_without_stalls_do_not_hold(cgroup):
    sampler, clock, _, populate = cgroup
    path = sampler.root / "kubepods" / f"pod{UID}"
    populate(path, avg10=0, avg60=0)
    # Occupancy is deliberately irrelevant, even at the limit.
    (path / "memory.current").write_text(str(4 * 1024**3))
    (path / "memory.stat").write_text(f"file {4 * 1024**3 - 100}\n")
    sampler.sample()
    clock[0] = 2
    populate(path, avg10=0, avg60=0, maximum=1000000)
    snapshot = replace(good_snapshot(), qdrant_memory_pressure=sampler.sample())
    assert snapshot.qdrant_memory_pressure.max_events_per_second > 0
    assert ceiling_holds(snapshot, config_defaults().ceilings) == []


def good_snapshot():
    return MachineSnapshot(
        load1=1,
        cores=8,
        mem_available_bytes=64 * 1024**3,
        pg_client_backends=4,
        pg_max_connections=1000,
        qdrant_resident_bytes=100,
        qdrant_allocated_bytes=80,
        qdrant_memory_limit_bytes=1000,
        qdrant_memory_pressure=memory.PressureReading(
            UID,
            "/sys/fs/cgroup/test",
            "2026-10-16T00:00:00Z",
            2,
            1,
            220,
            4,
            10,
            2,
            2,
        ),
    )


@pytest.fixture
def admission(config, ledger, monkeypatch):
    clock = [0.0]
    sample = [good_snapshot()]
    current_config = [config]
    monkeypatch.setattr("cobox.tower.jobs.time.monotonic", lambda: clock[0])
    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: sample[0],
        config_provider=lambda: current_config[0],
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(manager, "_launch", lambda job: ledger.mark_job_running(job.id) or True)

    def tick(seconds):
        clock[0] = seconds
        manager.tick()

    def queue():
        return manager.submit_job(job_class="other", owner="pressure-test", argv=["true"])

    return manager, sample, current_config, tick, queue


def test_sustained_pressure_holds_with_inputs_and_clears_on_config_reload(admission, ledger):
    manager, _, config, tick, queue = admission
    # Observe idle pressure before a placing admission arrives.
    for second in range(0, 61, 10):
        tick(second)
    job = queue()
    tick(62)
    held = ledger.get_job(job.id)
    assert held.state == "queued"
    (hold,) = json.loads(held.held_details)
    assert hold["ceiling"] == "qdrant_memory_pressure_max_percent"
    assert hold["current"] == 2 and hold["threshold"] == 1
    assert hold["sustained_seconds"] == 62 and hold["window_seconds"] == 60
    assert hold["pressure"]["max_events_per_second"] == 10
    assert hold["pressure"]["some_avg60"] == 1
    event = next(e for e in ledger.list_events() if e.kind == "job.held")
    evidence = json.loads(event.message)
    assert evidence["snapshot"]["qdrant_memory_pressure"]["pod_uid"] == UID
    assert evidence["ceilings"]["qdrant_memory_pressure_window_seconds"] == 60
    assert manager.status()["qdrant_pressure_sustained_seconds"] == 62
    tick(64)
    assert len([e for e in ledger.list_events() if e.kind == "job.held"]) == 1
    assert lifecycle.list_operations(ledger, relief=True) == []
    config[0] = replace(
        config[0], ceilings=replace(config[0].ceilings, qdrant_memory_pressure_max_percent=3)
    )
    tick(66)
    assert ledger.get_job(job.id).state == "running"
    cleared = json.loads(next(e for e in ledger.list_events() if e.kind == "job.held").message)
    assert cleared["outcome"] == "cleared"
    assert cleared["snapshot"]["qdrant_pressure_sustained_seconds"] == 0


def test_brief_spike_does_not_hold(admission, ledger):
    _, sample, _, tick, queue = admission
    for second in range(0, 60, 10):
        tick(second)
    sample[0] = replace(
        sample[0],
        qdrant_memory_pressure=replace(
            sample[0].qdrant_memory_pressure,
            some_avg10=0,
        ),
    )
    tick(60)
    job = queue()
    tick(62)
    assert ledger.get_job(job.id).state == "running"
    assert not any(e.kind == "job.held" for e in ledger.list_events())


@pytest.mark.parametrize("interruption", ["clear", "peer", "gap", "threshold"])
def test_sustained_window_restarts_on_clear_reading_peer_gap_or_config(admission, interruption):
    manager, sample, config, tick, _ = admission
    for second in range(0, 60, 10):
        tick(second)
    reading = sample[0].qdrant_memory_pressure
    if interruption == "clear":
        sample[0] = replace(sample[0], qdrant_memory_pressure=replace(reading, some_avg10=1))
    elif interruption == "peer":
        sample[0] = replace(sample[0], qdrant_memory_pressure=replace(reading, pod_uid=OTHER_UID))
    elif interruption == "threshold":
        config[0] = replace(
            config[0], ceilings=replace(config[0].ceilings, qdrant_memory_pressure_max_percent=0.5)
        )
    # A gap longer than the window leaves no evidence the stall lasted through it.
    resumed = 111 if interruption == "gap" else 60
    tick(resumed)
    sample[0] = replace(sample[0], qdrant_memory_pressure=reading)
    tick(resumed + 12)
    status = manager.status()
    assert status["qdrant_pressure_sustained_seconds"] <= 12
    assert ceiling_holds(manager._admission_snapshot(), config[0].ceilings) == []


@pytest.mark.parametrize("interruption", ["failed_tick", "missing", "no_rates"])
def test_one_slow_or_unread_tick_keeps_a_sustained_hold(admission, ledger, interruption):
    manager, sample, _, tick, queue = admission
    for second in range(0, 61, 2):
        tick(second)
    job = queue()
    tick(62)
    assert ledger.get_job(job.id).state == "queued"
    reading = sample[0].qdrant_memory_pressure
    good = sample[0]
    if interruption == "failed_tick":
        # A probe elsewhere in the snapshot times out after 30 s and fails the tick.
        def failing():
            raise TimeoutExpired("kubectl exec deployment/postgres", 15)

        manager._snapshot = failing
        with pytest.raises(TimeoutExpired):
            tick(94)
        manager._snapshot = lambda: sample[0]
    else:
        missing = (
            None
            if interruption == "missing"
            else replace(reading, max_events_per_second=None, high_events_per_second=None)
        )
        sample[0] = replace(good, qdrant_memory_pressure=missing)
        tick(94)
        assert ledger.get_job(job.id).state == "queued"
    sample[0] = good
    tick(96)
    assert ledger.get_job(job.id).state == "queued"
    assert manager.status()["qdrant_pressure_sustained_seconds"] == 96
    (hold,) = json.loads(ledger.get_job(job.id).held_details)
    assert hold["ceiling"] == "qdrant_memory_pressure_max_percent"


def test_postgres_probe_timeout_still_samples_pressure(monkeypatch):
    reading = good_snapshot().qdrant_memory_pressure
    monkeypatch.setattr(memory.PressureSampler, "sample", lambda _: reading)

    def slow(argv, **_):
        raise TimeoutExpired(argv, 15)

    monkeypatch.setattr("cobox.tower.jobs.shell.run", slow)
    snapshot = MachineSnapshotter().snapshot()
    assert snapshot.pg_client_backends is None and snapshot.pg_max_connections is None
    assert snapshot.qdrant_memory_pressure == reading
    holds = ceiling_holds(snapshot, config_defaults().ceilings)
    assert "pg_backends_max_fraction" in [hold["ceiling"] for hold in holds]


def test_missing_pressure_skips_only_pressure_and_rate_limits_warning(admission, ledger):
    _, sample, _, tick, queue = admission
    sample[0] = replace(sample[0], qdrant_memory_pressure=None, qdrant_resident_bytes=900)
    job = queue()
    tick(0)
    tick(2)
    assert ledger.get_job(job.id).state == "queued"
    holds = json.loads(ledger.get_job(job.id).held_details)
    assert [h["ceiling"] for h in holds] == ["qdrant_memory_max_fraction"]
    assert (
        len(
            [
                e
                for e in ledger.list_events()
                if e.kind == "admission.qdrant_pressure_measurement_unavailable"
            ]
        )
        == 1
    )
    sample[0] = replace(sample[0], qdrant_resident_bytes=100)
    tick(4)
    assert ledger.get_job(job.id).state == "running"


@pytest.mark.parametrize(
    "key, value",
    [
        ("qdrant_memory_pressure_max_percent", float("-inf")),
        ("qdrant_memory_pressure_max_percent", float("nan")),
        ("qdrant_memory_pressure_max_percent", True),
        ("qdrant_memory_pressure_window_seconds", 0),
        ("qdrant_memory_pressure_window_seconds", float("inf")),
        ("qdrant_memory_pressure_window_seconds", "60"),
    ],
)
def test_invalid_pressure_config(key, value):
    with pytest.raises(ValueError):
        config_defaults(ceilings={key: value})


def test_snapshot_exposes_pressure(monkeypatch):
    reading = good_snapshot().qdrant_memory_pressure
    monkeypatch.setattr(memory.PressureSampler, "sample", lambda _: reading)
    monkeypatch.setattr(MachineSnapshotter, "postgres_stats", lambda _: (4, 1000))
    snapshot = MachineSnapshotter().snapshot()
    assert snapshot.as_dict()["qdrant_memory_pressure"]["some_avg10"] == 2
