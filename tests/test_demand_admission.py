"""Tests for ADR 0028 demand-based admission, pressure relief, and [slots] removal."""

from __future__ import annotations

import math
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from app_support import create_managed_deployment
from fastapi.testclient import TestClient

from cobox import cli
from cobox.core.config import load_config
from cobox.core.doctor import run_doctor
from cobox.core.models import timestamp
from cobox.daemon import create_app
from cobox.hangar import lifecycle
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower.decisions import (
    MachineSnapshot,
    StoreReading,
    _exp,
    _parse_epoch_seconds,
    admit_queue,
    compute_reservations_and_headroom,
)
from cobox.tower.jobs import JobManager

GIB = 1024**3
T0 = "2026-12-14T12:00:00Z"


def _ceilings(
    *,
    load1_max: float = 16.0,
    mem_available_min_gib: float = 4.0,
    pg_backends_max_fraction: float = 0.8,
    qdrant_memory_max_fraction: float = 0.8,
    qdrant_memory_pressure_max_percent: float = 1.0,
    qdrant_memory_pressure_window_seconds: float = 60.0,
):
    return SimpleNamespace(
        load1_max=load1_max,
        mem_available_min_gib=mem_available_min_gib,
        pg_backends_max_fraction=pg_backends_max_fraction,
        qdrant_memory_max_fraction=qdrant_memory_max_fraction,
        qdrant_memory_pressure_max_percent=qdrant_memory_pressure_max_percent,
        qdrant_memory_pressure_window_seconds=qdrant_memory_pressure_window_seconds,
    )


def _snap(
    *,
    load1: float | None = 1.0,
    cores: int = 8,
    mem_available_bytes: int | None = 20 * GIB,
    pg_client_backends: int | None = 10,
    pg_max_connections: int | None = 100,
    stores: tuple[StoreReading, ...] | None = None,
) -> MachineSnapshot:
    return MachineSnapshot(
        load1=load1,
        cores=cores,
        mem_available_bytes=mem_available_bytes,
        pg_client_backends=pg_client_backends,
        pg_max_connections=pg_max_connections,
        observed_at=T0,
        pg_observed_at=T0,
        qdrant_resident_bytes=100 if stores is None else None,
        qdrant_allocated_bytes=80 if stores is None else None,
        qdrant_memory_limit_bytes=1000 if stores is None else None,
        stores=stores,
    )


def _classes(**overrides: dict) -> dict[str, dict]:
    base = {
        "build": {"priority": "foreground", "enabled": True},
        "ingest": {"priority": "foreground", "enabled": True},
        "eval": {"priority": "foreground", "enabled": True},
        "other": {"priority": "foreground", "enabled": True},
    }
    return base | overrides


def _qjob(
    job_id: str,
    *,
    owner: str = "alice",
    job_class: str = "build",
    position: int = 0,
    priority: str = "foreground",
    created_at: str = T0,
    ram_bytes: int = 2 * GIB,
    cpu_cores: float = 2.0,
    demand_source: str = "default",
    store_connections: dict[str, int] | None = None,
    stores: dict[str, str | None] | None = None,
) -> dict:
    demand: dict = {"ram_bytes": ram_bytes, "cpu_cores": cpu_cores}
    if store_connections:
        demand["store_connections"] = store_connections
    item = {
        "id": job_id,
        "owner": owner,
        "job_class": job_class,
        "position": position,
        "priority": priority,
        "created_at": created_at,
        "demand": demand,
        "demand_source": demand_source,
    }
    if stores is not None:
        item["stores"] = stores
    return item


def _ajob(
    job_id: str,
    *,
    owner: str = "alice",
    job_class: str = "build",
    priority: str = "foreground",
    admitted_at: str = T0,
    memory_current_bytes: int | None = None,
    ram_bytes: int = 4 * GIB,
    cpu_cores: float = 4.0,
    demand_source: str = "learned",
    store_connections: dict[str, int] | None = None,
) -> dict:
    demand: dict = {"ram_bytes": ram_bytes, "cpu_cores": cpu_cores}
    if store_connections:
        demand["store_connections"] = store_connections
    return {
        "id": job_id,
        "job_class": job_class,
        "owner": owner,
        "priority": priority,
        "admitted_at": admitted_at,
        "started_at": admitted_at,
        "memory_current_bytes": memory_current_bytes,
        "demand": demand,
        "demand_source": demand_source,
        "shared_claim_identity": None,
    }


def test_pure_iso_timestamp_and_exp_match_stdlib():
    stamps = [
        "1970-01-01T00:00:00Z",
        "2000-02-29T23:59:59Z",
        "2024-02-29T12:34:56.789012Z",
        "2026-12-14T21:23:35+01:00",
        "2026-07-04T03:15:00.5-04:00",
    ]
    for stamp in stamps:
        expected = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
        assert _parse_epoch_seconds(stamp) == pytest.approx(expected, abs=1e-6)
    assert _parse_epoch_seconds(None) is None
    assert _parse_epoch_seconds("not-a-timestamp") is None

    for age in (0.0, 1.0, 30.0, 60.0, 120.0, 600.0, 3600.0):
        assert _exp(-age / 60.0) == pytest.approx(math.exp(-age / 60.0), rel=1e-12)
    assert _exp(-10000.0) == 0.0


def test_synchronous_within_tick_burst_stops_when_headroom_exhausted():
    # Effective RAM headroom = 20 - 4 = 16 GiB; each job needs 6 GiB RAM, 2 CPU.
    # A burst of 5 jobs must admit only 2 (12 GiB) and hold the remaining 3 on demand.ram.
    queued = [
        _qjob(f"j{i}", owner=f"u{i}", position=i, ram_bytes=6 * GIB, cpu_cores=2.0)
        for i in range(5)
    ]
    outcome = admit_queue(
        _snap(mem_available_bytes=20 * GIB, load1=1.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=32.0),
        classes=_classes(),
        queued=queued,
        active_jobs=[],
        clock=T0,
    )
    assert outcome["admitted"] == ["j0", "j1"]
    assert set(outcome["holds"]) == {"j2", "j3", "j4"}
    assert outcome["queue_heads"] == {"foreground": "j2"}
    for jid in ("j2", "j3", "j4"):
        hold = outcome["holds"][jid][0]
        assert hold["ceiling"] == "demand.ram"
        if jid == "j2":
            assert "shortfall" in hold["message"]
        else:
            assert "waiting behind queue head j2" in hold["message"]
        assert "active reservations" in hold["message"]
        assert "source=default" in hold["message"]
        assert "next:" in hold["message"]
    assert outcome["holds"]["j2"][0]["queue_head"] is None
    assert outcome["holds"]["j3"][0]["queue_head"] == "j2"


def test_asymmetric_ram_and_cpu_unmaterialized_demand_accounting():
    # Active job 1: attributable M_i = 1 GiB out of 5 GiB demand, age = 3600s (NO short expiry!).
    #   unmaterialized_ram = max(0, 5 - 1) = 4 GiB.
    #   unmaterialized_cpu = 4 * exp(-3600/60) ~ 0.0.
    # Active job 2: M_i = None, age = 300s (< 600s fallback cap):
    #   unmaterialized_ram = 3 GiB.
    #   unmaterialized_cpu = 6 * exp(-300/60) = 6 * exp(-5).
    # Active job 3: M_i = None, age = 600s (>= 600s fallback cap):
    #   unmaterialized_ram = 0.
    clock = "2026-12-14T13:00:00Z"
    active = [
        _ajob(
            "a1",
            admitted_at="2026-12-14T12:00:00Z",
            memory_current_bytes=1 * GIB,
            ram_bytes=5 * GIB,
            cpu_cores=4.0,
        ),
        _ajob(
            "a2",
            admitted_at="2026-12-14T12:55:00Z",
            memory_current_bytes=None,
            ram_bytes=3 * GIB,
            cpu_cores=6.0,
        ),
        _ajob(
            "a3",
            admitted_at="2026-12-14T12:50:00Z",
            memory_current_bytes=None,
            ram_bytes=8 * GIB,
            cpu_cores=2.0,
        ),
    ]
    state = compute_reservations_and_headroom(
        _snap(mem_available_bytes=20 * GIB, load1=2.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=10.0),
        active,
        clock,
    )
    assert state["unmaterialized_ram_bytes"] == (4 + 3 + 0) * GIB
    assert state["effective_ram_bytes"] == (20 - 4 - 7) * GIB
    expected_cpu = (
        4.0 * math.exp(-3600.0 / 60.0)
        + 6.0 * math.exp(-300.0 / 60.0)
        + 2.0 * math.exp(-600.0 / 60.0)
    )
    assert state["unmaterialized_cpu_cores"] == pytest.approx(expected_cpu, rel=1e-9)
    assert state["effective_cpu_cores"] == pytest.approx(10.0 - 2.0 - expected_cpu, rel=1e-9)


def test_store_connection_demand_booking_and_hold():
    # Single-store Postgres: max_connections=100, fraction=0.8 -> max=80; backends=65 -> raw=15.
    # Active job declares 10 connections -> H_conn = 5.
    # Queued job declaring 8 connections must be held with demand.store.default.
    active = [_ajob("a1", ram_bytes=1 * GIB, cpu_cores=1.0, store_connections={"default": 10})]
    queued = [
        _qjob(
            "q1",
            ram_bytes=1 * GIB,
            cpu_cores=1.0,
            demand_source="explicit",
            store_connections={"default": 8},
        )
    ]
    outcome = admit_queue(
        _snap(pg_client_backends=65, pg_max_connections=100),
        _ceilings(pg_backends_max_fraction=0.8),
        classes=_classes(),
        queued=queued,
        active_jobs=active,
        clock=T0,
    )
    assert outcome["admitted"] == []
    hold = outcome["holds"]["q1"][0]
    assert hold["ceiling"] == "demand.store.default"
    assert hold["store"] == "default"
    assert hold["shortfall_connections"] == pytest.approx(3.0)
    assert hold["active_reservations_connections"] == 10
    assert "need 8 connections (source=explicit)" in hold["message"]
    assert "shortfall 3 connections" in hold["message"]
    assert "next:" in hold["message"]


def test_empty_in_flight_single_job_liveness_escape_hatch():
    # Idle host (0 active jobs): MemAvailable = 6 GiB, min = 4 GiB -> H_ram = 2 GiB.
    # Queued: j0 needs 8 GiB, j1 needs 1 GiB.
    # Escape hatch admits j0 (only 1 job!) with a diagnostic warning; j1 is held on demand.ram!
    queued = [
        _qjob("j0", owner="alice", position=0, ram_bytes=8 * GIB, cpu_cores=1.0),
        _qjob("j1", owner="bob", position=1, ram_bytes=1 * GIB, cpu_cores=1.0),
    ]
    outcome = admit_queue(
        _snap(mem_available_bytes=6 * GIB, load1=1.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=16.0),
        classes=_classes(),
        queued=queued,
        active_jobs=[],
        clock=T0,
    )
    assert outcome["admitted"] == ["j0"]
    assert len(outcome["warnings"]) == 1
    assert outcome["warnings"][0]["code"] == "liveness_escape_hatch"
    assert outcome["warnings"][0]["job_id"] == "j0"
    assert outcome["holds"]["j1"][0]["ceiling"] == "demand.ram"

    # Escape hatch MUST NOT fire if reactive ceiling fails!
    reactive_blocked = admit_queue(
        _snap(mem_available_bytes=3 * GIB, load1=1.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=16.0),
        classes=_classes(),
        queued=queued[:1],
        active_jobs=[],
        clock=T0,
    )
    assert reactive_blocked["admitted"] == []
    assert reactive_blocked["warnings"] == []
    assert reactive_blocked["holds"]["j0"][0]["ceiling"] == "mem_available_min_gib"


def test_unified_queue_ordering_priority_drf_aging_fifo_and_hol_stickiness():
    # Clock is T0 + 1000s.
    clock = "2026-12-14T12:16:40Z"
    aged_ts = "2026-12-14T12:00:00Z"  # waited 1000s >= 600s
    fresh_ts = "2026-12-14T12:16:30Z"  # waited 10s < 600s

    # Active: alice holds 6 GiB RAM (dominant share > 0); bob has 0 active work.
    active = [
        _ajob("active-alice", owner="alice", admitted_at=fresh_ts, ram_bytes=6 * GIB, cpu_cores=1.0)
    ]
    # Queued:
    # - bg-bob: background, aged 1000s, idle owner bob (must NEVER jump ahead of foreground!)
    # - fg-alice-fresh: foreground, alice, pos 0, fresh
    # - fg-alice-aged: foreground, alice, pos 1, aged 1000s (ranks ahead of fg-alice-fresh,
    #                  but NEVER ahead of idle owner bob!)
    # - fg-bob: foreground, bob, pos 2, fresh (smallest DRF share 0.0 -> ranks FIRST!)
    queued = [
        _qjob(
            "bg-bob",
            owner="bob",
            position=0,
            priority="background",
            created_at=aged_ts,
            ram_bytes=2 * GIB,
            cpu_cores=1.0,
        ),
        _qjob(
            "fg-alice-fresh",
            owner="alice",
            position=1,
            priority="foreground",
            created_at=fresh_ts,
            ram_bytes=2 * GIB,
            cpu_cores=1.0,
        ),
        _qjob(
            "fg-alice-aged",
            owner="alice",
            position=2,
            priority="foreground",
            created_at=aged_ts,
            ram_bytes=2 * GIB,
            cpu_cores=1.0,
        ),
        _qjob(
            "fg-bob",
            owner="bob",
            position=3,
            priority="foreground",
            created_at=fresh_ts,
            ram_bytes=2 * GIB,
            cpu_cores=1.0,
        ),
    ]
    # Effective RAM headroom = 20 - 4 - 6 = 10 GiB -> all 4 (8 GiB) fit, revealing exact rank order!
    outcome = admit_queue(
        _snap(mem_available_bytes=20 * GIB, load1=1.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=32.0),
        classes=_classes(),
        queued=queued,
        active_jobs=active,
        clock=clock,
    )
    assert outcome["admitted"] == ["fg-bob", "fg-alice-aged", "fg-alice-fresh", "bg-bob"]

    # Strict HOL reservation: heavy foreground head (8 GiB) blocks smaller job (1 GiB) behind it
    # when H_ram = 5 GiB (no speculative backfill!).
    hol_queued = [
        _qjob("heavy", owner="alice", position=0, ram_bytes=8 * GIB, cpu_cores=1.0),
        _qjob("tiny", owner="alice", position=1, ram_bytes=1 * GIB, cpu_cores=1.0),
        _qjob(
            "bg-tiny",
            owner="carol",
            position=2,
            priority="background",
            ram_bytes=1 * GIB,
            cpu_cores=1.0,
        ),
    ]
    hol = admit_queue(
        _snap(mem_available_bytes=15 * GIB, load1=1.0),  # 15 - 4 - 6 = 5 GiB headroom
        _ceilings(mem_available_min_gib=4.0, load1_max=32.0),
        classes=_classes(),
        queued=hol_queued,
        active_jobs=active,
        clock=clock,
    )
    assert hol["admitted"] == []
    assert hol["queue_heads"] == {"foreground": "heavy", "background": "bg-tiny"}
    assert hol["holds"]["tiny"][0]["queue_head"] == "heavy"
    assert hol["holds"]["bg-tiny"][0]["queue_head"] == "heavy"

    # Head stickiness: same-owner aged/small arrival does NOT displace sticky head "heavy".
    sticky_queued = [
        _qjob(
            "heavy",
            owner="alice",
            position=0,
            created_at=fresh_ts,
            ram_bytes=8 * GIB,
            cpu_cores=1.0,
        ),
        _qjob(
            "aged-small",
            owner="alice",
            position=1,
            created_at=aged_ts,
            ram_bytes=1 * GIB,
            cpu_cores=1.0,
        ),
    ]
    sticky = admit_queue(
        _snap(mem_available_bytes=15 * GIB, load1=1.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=32.0),
        classes=_classes(),
        queued=sticky_queued,
        active_jobs=active,
        clock=clock,
        previous_queue_heads={"foreground": "heavy"},
    )
    assert sticky["admitted"] == []
    assert sticky["queue_heads"] == {"foreground": "heavy"}

    # Head displacement: idle teammate bob (share 0 < alice's share) DOES displace alice's head!
    displaced_queued = [
        _qjob(
            "heavy",
            owner="alice",
            position=0,
            created_at=fresh_ts,
            ram_bytes=8 * GIB,
            cpu_cores=1.0,
        ),
        _qjob(
            "bob-fair",
            owner="bob",
            position=1,
            created_at=fresh_ts,
            ram_bytes=2 * GIB,
            cpu_cores=1.0,
        ),
    ]
    displaced = admit_queue(
        _snap(mem_available_bytes=15 * GIB, load1=1.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=32.0),
        classes=_classes(),
        queued=displaced_queued,
        active_jobs=active,
        clock=clock,
        previous_queue_heads={"foreground": "heavy"},
    )
    assert displaced["admitted"] == ["bob-fair"]
    assert displaced["queue_heads"] == {"foreground": "heavy"}


def test_disabled_class_holds_only_its_class_without_blocking_others():
    queued = [
        _qjob("ing1", job_class="ingest", position=0, ram_bytes=2 * GIB, cpu_cores=1.0),
        _qjob("bld1", job_class="build", position=1, ram_bytes=2 * GIB, cpu_cores=1.0),
    ]
    outcome = admit_queue(
        _snap(),
        _ceilings(),
        classes=_classes(ingest={"priority": "foreground", "enabled": False}),
        queued=queued,
        active_jobs=[],
        clock=T0,
    )
    assert outcome["admitted"] == ["bld1"]
    hold = outcome["holds"]["ing1"][0]
    assert hold["ceiling"] == "classes.ingest"
    assert "classes.ingest" in hold["message"]
    assert "next:" in hold["message"]


def test_class_default_priority_in_doctor_status_and_slots_rejected_fail_fast(
    tmp_path, monkeypatch, capsys
):
    from cobox.core.db import Database, migrate
    from cobox.core.ledger import Ledger

    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f'state_dir = "{tmp_path / "state"}"\n'
        'daemon_id = "s123"\n'
        "pressure_relief = false\n"
        "[classes.ingest]\n"
        'priority = "background"\n'
        "enabled = true\n"
        "[classes.eval]\n"
        "enabled = false\n"
        "[classes.gpu]\n"
        'priority = "foreground"\n'
        "enabled = true\n"
    )
    loaded = load_config(cfg_path, create=False)
    assert loaded.classes.priority_for("ingest") == "background"
    assert not loaded.classes.is_enabled("eval")
    assert loaded.classes.is_enabled("other")
    assert loaded.classes.is_enabled("gpu")

    # cobox doctor reports ok config with [classes.*] and no [slots] warning check.
    report = run_doctor(cfg_path, url="http://127.0.0.1:1")
    by_name = {check["name"]: check for check in report["checks"]}
    assert by_name["config"]["status"] == "ok"
    assert "slots" not in by_name

    # Enqueueing without --background uses [classes.ingest].priority == "background".
    migrate(loaded.database_path)
    local_ledger = Ledger(Database(loaded.database_path))
    manager = JobManager(
        local_ledger, loaded, hooks=DeploymentHooks(local_ledger), snapshot=lambda: _snap()
    )
    manager._recovered = True
    ing_job = manager.submit_job(job_class="ingest", owner="alice", argv=["true"])
    assert ing_job.priority == "background"
    fg_override = manager.submit_job(
        job_class="ingest", owner="alice", argv=["true"], priority="foreground"
    )
    assert fg_override.priority == "foreground"

    # GET /api/status returns reservations, headroom, classes, and compatibility slots projection.
    app = create_app(loaded, local_ledger, jobs=manager, start_reconciler=False)
    with TestClient(app) as client:
        status = client.get("/api/status").json()
    assert status["classes"]["eval"]["enabled"] is False
    assert status["classes"]["ingest"]["priority"] == "background"
    assert status["slots"]["eval"] == 0
    assert status["slots"]["build"] is None
    assert "deprecation_warnings" not in status
    assert "reservations" in status and status["reservations"]["active_count"] == 0
    assert "headroom" in status and status["headroom"]["effective_ram_bytes"] is not None

    # CLI status output renders headroom, reservations, and classes without deprecation warnings.
    cli._print_status(status)
    rendered = capsys.readouterr().out
    assert "headroom" in rendered
    assert "reservations" in rendered
    assert "classes" in rendered
    assert "warning" not in rendered

    # Any [slots] entry in config.toml fails fast on load and fails `cobox doctor`.
    slots_cfg = tmp_path / "legacy-slots.toml"
    slots_cfg.write_text(
        f'state_dir = "{tmp_path / "state"}"\ndaemon_id = "s123"\n[slots]\neval = 0\nother = 1\n'
    )
    with pytest.raises(ValueError, match=r"\[slots\].*next:.*\[classes\.<name>\]"):
        load_config(slots_cfg, create=False)
    bad_report = run_doctor(slots_cfg, url="http://127.0.0.1:1")
    bad_checks = {check["name"]: check for check in bad_report["checks"]}
    assert bad_checks["config"]["status"] == "fail"
    assert "[slots]" in bad_checks["config"]["summary"]
    assert "[classes.<name>]" in bad_checks["config"]["summary"]
    assert "next:" in bad_checks["config"]["summary"]


def test_demand_pressure_relief_triggers_on_fg_ram_and_store_never_on_cpu_or_bg(
    config, ledger, monkeypatch
):
    now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
    clock = {"now": now}
    monkeypatch.setattr("cobox.hangar.hooks.utc_now", lambda: clock["now"])
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: clock["now"])
    monkeypatch.setattr(
        "cobox.core.ledger.timestamp", lambda value=None: timestamp(value or clock["now"])
    )
    monkeypatch.setattr(
        "cobox.tower.jobs.timestamp", lambda value=None: timestamp(value or clock["now"])
    )
    monkeypatch.setattr("cobox.hangar.lifecycle.utc_now", lambda: clock["now"])
    monkeypatch.setattr("cobox.hangar.lifecycle.timestamp", lambda: timestamp(clock["now"]))
    monkeypatch.setattr("cobox.hangar.lifecycle.launch", lambda *_a, **_k: None)

    sample = {"mem": 12 * GIB, "load": 1.0, "backends": 10}
    paused: list[str] = []

    def snap():
        return MachineSnapshot(
            load1=sample["load"],
            cores=8,
            mem_available_bytes=sample["mem"],
            pg_client_backends=sample["backends"],
            pg_max_connections=100,
            observed_at=timestamp(clock["now"]),
            pg_observed_at=timestamp(clock["now"]),
            qdrant_resident_bytes=100,
            qdrant_allocated_bytes=80,
            qdrant_memory_limit_bytes=1000,
        )

    cfg = replace(
        config,
        pressure_relief=True,
        protected=("prot-inst",),
        ceilings=replace(config.ceilings, mem_available_min_gib=4.0, load1_max=10.0),
    )

    def fake_pause(c, lgr, instance, *, min_warm):
        lgr.begin_pause(instance, protected=instance in c.protected, min_warm=min_warm)
        lgr.record_pause_resources(instance, [], [])
        lgr.complete_pause(instance)
        paused.append(instance)
        return {}

    monkeypatch.setattr(
        lifecycle,
        "execute",
        lambda c, lgr, op: fake_pause(c, lgr, op["instance"], **op["payload"]["options"]),
    )

    def make_dep(instance: str, *, kind: str = "cobox", age_days: int = 2):
        create_managed_deployment(
            ledger,
            instance,
            str(cfg.state_dir / "checkouts" / instance),
            "casey",
            revision="rev",
            unit_name=f"cobox-tilt-{instance}",
        )
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET created_at=?, ready_at=?, last_used_at=?, "
                "state='ready', kind=? WHERE instance=?",
                (
                    timestamp(now - timedelta(days=age_days)),
                    timestamp(now - timedelta(days=age_days)),
                    timestamp(now - timedelta(days=age_days)),
                    kind,
                    instance,
                ),
            )

    make_dep("prot-inst", age_days=5)
    make_dep("dev-inst", kind="registered", age_days=4)
    make_dep("idle-oldest", age_days=3)
    make_dep("idle-newer", age_days=1)

    manager = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger), snapshot=snap)
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(
        manager,
        "_launch",
        lambda job: (ledger.mark_job_launching(job.id), ledger.mark_job_running(job.id), True)[-1],
    )

    # Seed one active job holding 6 GiB unmaterialized RAM and 6.0 CPU (so H_ram=2 GiB, H_cpu=3.0).
    active_job = manager.submit_job(
        job_class="build",
        owner="alice",
        argv=["true"],
        demand={"ram_bytes": 6 * GIB, "cpu_cores": 6.0},
    )
    ledger.mark_job_launching(active_job.id)
    ledger.mark_job_running(active_job.id)

    # 1. Foreground job blocked ONLY by demand.cpu -> MUST NEVER trigger pressure relief!
    cpu_job = manager.submit_job(
        job_class="other",
        owner="bob",
        argv=["true"],
        demand={"ram_bytes": 1 * GIB, "cpu_cores": 5.0},
    )
    manager.tick()
    assert lifecycle.list_operations(ledger, active=True, relief=True) == []
    assert ledger.get_job(cpu_job.id).as_dict()["held_details"][0]["ceiling"] == "demand.cpu"
    manager.cancel(cpu_job.id)

    # 2. Background job blocked by demand.ram -> MUST NEVER trigger pressure relief!
    bg_ram_job = manager.submit_job(
        job_class="other",
        owner="bob",
        argv=["true"],
        demand={"ram_bytes": 5 * GIB, "cpu_cores": 1.0},
        background=True,
    )
    manager.tick()
    assert lifecycle.list_operations(ledger, active=True, relief=True) == []
    assert ledger.get_job(bg_ram_job.id).as_dict()["held_details"][0]["ceiling"] == "demand.ram"
    manager.cancel(bg_ram_job.id)

    # 3. Foreground queue head blocked by demand.ram -> MUST trigger LRU pause of idle-oldest,
    #    skipping protected ("prot-inst") and registered just-dev ("dev-inst") deployments!
    fg_ram_job = manager.submit_job(
        job_class="build",
        owner="bob",
        argv=["true"],
        demand={"ram_bytes": 5 * GIB, "cpu_cores": 1.0},
    )
    manager.tick()
    ops = lifecycle.list_operations(ledger, active=True, relief=True)
    assert len(ops) == 1
    assert ops[0]["instance"] == "idle-oldest"
    evidence = ops[0]["payload"]["evidence"]
    assert evidence["held_job"] == fg_ram_job.id
    assert evidence["ceilings_relieved"] == ["demand.ram"]
    assert evidence["demand_shortfall"]["ram_bytes"] == 3 * GIB
    lifecycle.run(ops[0]["id"], config=cfg, ledger=ledger)
    clock["now"] += timedelta(seconds=1)
    assert paused == ["idle-oldest"]
    assert ledger.get_deployment("prot-inst").state == "ready"
    assert ledger.get_deployment("dev-inst").state == "ready"
    assert ledger.get_deployment("idle-newer").state == "ready"

    # After pause frees RAM, foreground head is admitted!
    sample["mem"] = 18 * GIB
    manager.tick()
    assert ledger.get_job(fg_ram_job.id).state == "running"

    # 4. Foreground head blocked by demand.store.default triggers LRU pause of idle-newer.
    sample["backends"] = 70  # max=80, raw headroom=10
    fg_store_job = manager.submit_job(
        job_class="other",
        owner="carol",
        argv=["true"],
        demand={"ram_bytes": 1 * GIB, "cpu_cores": 1.0, "store_connections": {"default": 15}},
    )
    manager.tick()
    ops = lifecycle.list_operations(ledger, active=True, relief=True)
    assert len(ops) == 1
    assert ops[0]["instance"] == "idle-newer"
    assert ops[0]["payload"]["evidence"]["ceilings_relieved"] == ["demand.store.default"]
    shortfall = ops[0]["payload"]["evidence"]["demand_shortfall"]
    assert shortfall["store_connections"] == {"default": 5.0}
    manager.cancel(fg_store_job.id)


def test_active_jobs_unavailable_fails_closed_without_escape_hatch(config, ledger, monkeypatch):
    # Pure admit_queue with active_jobs=None fails closed and never triggers escape hatch.
    queued = [
        _qjob("j1", owner="alice", position=0, ram_bytes=1 * GIB, cpu_cores=1.0),
        _qjob("j2", owner="bob", position=1, ram_bytes=1 * GIB, cpu_cores=1.0),
    ]
    out = admit_queue(
        _snap(mem_available_bytes=40 * GIB, load1=1.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=16.0),
        classes=_classes(),
        queued=queued,
        active_jobs=None,
        clock="2026-06-01T12:00:00Z",
    )
    assert out["admitted"] == []
    assert out["warnings"] == []
    assert out["queue_heads"] == {}
    for jid in ("j1", "j2"):
        assert len(out["holds"][jid]) == 1
        assert out["holds"][jid][0]["ceiling"] == "demand.active_jobs_unavailable"
        assert "next:" in out["holds"][jid][0]["message"]

    # Live JobManager tick fails closed when _active_job_inputs raises.
    cfg = replace(config, pressure_relief=False)
    manager = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger), snapshot=lambda: _snap())
    manager._recovered = True
    launched: list[str] = []
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(manager, "_launch", lambda job: (launched.append(job.id), True)[-1])
    monkeypatch.setattr(
        manager,
        "_active_job_inputs",
        lambda _classes: (_ for _ in ()).throw(RuntimeError("sqlite locked")),
    )
    job = manager.submit_job(job_class="other", owner="alice", argv=["true"])
    manager.tick()
    assert launched == []
    stored = ledger.get_job(job.id)
    assert stored.state == "queued"
    assert stored.as_dict()["held_details"][0]["ceiling"] == "demand.active_jobs_unavailable"


def test_legacy_null_demand_jobs_use_cold_start_default_and_do_not_burst(
    config, ledger, monkeypatch
):
    # 1. Pure admit_queue: 6 legacy queued jobs with demand=None on 32 GiB / 8-core box
    #    receive clamped cold-start defaults (build = 12.5% RAM / 25% CPU) and cannot all burst.
    queued = [
        {
            "id": f"legacy-{i}",
            "owner": f"owner-{i}",
            "job_class": "build",
            "position": i,
            "priority": "foreground",
            "created_at": "2026-06-01T12:00:00Z",
            "demand": None,
            "demand_source": None,
        }
        for i in range(6)
    ]
    out = admit_queue(
        _snap(mem_available_bytes=12 * GIB, load1=0.0, cores=8),
        _ceilings(mem_available_min_gib=4.0, load1_max=8.0),
        classes=_classes(),
        queued=queued,
        active_jobs=[],
        clock="2026-06-01T12:00:00Z",
        box_usable_ram_bytes=28 * GIB,
    )
    assert 1 <= len(out["admitted"]) < 6
    assert any(
        h["ceiling"].startswith("demand.") for jholds in out["holds"].values() for h in jholds
    )

    # 2. Live JobManager: 6 pre-#219 jobs with NULL demand_json in ledger do NOT all launch.
    cfg = replace(
        config,
        pressure_relief=False,
        ceilings=replace(config.ceilings, load1_max=4.0, mem_available_min_gib=4.0),
    )
    snap = _snap(mem_available_bytes=12 * GIB, load1=0.0, cores=8)
    manager = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger), snapshot=lambda: snap)
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(
        manager,
        "_launch",
        lambda job: (ledger.mark_job_launching(job.id), ledger.mark_job_running(job.id), True)[-1],
    )
    job_ids = []
    for i in range(6):
        j = manager.submit_job(job_class="build", owner=f"owner-{i}", argv=["true"])
        job_ids.append(j.id)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET demand_json=NULL, demand_source=NULL")

    manager.tick()
    running = [jid for jid in job_ids if ledger.get_job(jid).state == "running"]
    queued_left = [jid for jid in job_ids if ledger.get_job(jid).state == "queued"]
    assert 1 <= len(running) < 6
    assert len(queued_left) >= 1
    # Running legacy jobs also carry non-zero unmaterialized reservations in status.
    status = manager.status()
    assert status["reservations"]["unmaterialized_ram_bytes"] > 0
    assert status["reservations"]["unmaterialized_cpu_cores"] > 0


def test_isolated_daemon_prefers_job_with_running_box_shared_claim():
    # Owner alice already has active share, bob has share 0. Normally bob ranks ahead of alice.
    # When alice's queued job ALREADY holds a running box shared claim, the isolated daemon
    # prefers it within the same priority tier so the booked box claim does not sit idle.
    active = [_ajob("a0", owner="alice", ram_bytes=4 * GIB, cpu_cores=2.0)]
    queued = [
        _qjob("bob-new", owner="bob", position=0, ram_bytes=4 * GIB, cpu_cores=2.0),
        _qjob("alice-running-claim", owner="alice", position=1, ram_bytes=4 * GIB, cpu_cores=2.0),
    ]
    out = admit_queue(
        _snap(
            mem_available_bytes=13 * GIB, load1=1.0
        ),  # raw RAM headroom = 9 GiB, after a0 (4 GiB) -> 5 GiB
        _ceilings(mem_available_min_gib=4.0, load1_max=16.0),
        classes=_classes(),
        queued=queued,
        active_jobs=active,
        clock="2026-06-01T12:00:00Z",
        running_shared_jobs=["alice-running-claim"],
    )
    assert out["admitted"] == ["alice-running-claim"]
    assert out["holds"]["bob-new"][0]["ceiling"] == "demand.ram"

    # Priority tier still wins: a background running claim never jumps ahead of foreground.
    bg_queued = [
        _qjob("fg-bob", owner="bob", position=0, priority="foreground", ram_bytes=4 * GIB),
        _qjob("bg-claim", owner="alice", position=1, priority="background", ram_bytes=4 * GIB),
    ]
    out_tier = admit_queue(
        _snap(mem_available_bytes=13 * GIB, load1=1.0),
        _ceilings(mem_available_min_gib=4.0, load1_max=16.0),
        classes=_classes(),
        queued=bg_queued,
        active_jobs=active,
        clock="2026-06-01T12:00:00Z",
        running_shared_jobs=["bg-claim"],
    )
    assert out_tier["admitted"] == ["fg-bob"]


def test_unknown_store_connections_fails_fast_at_submission(config, ledger):
    from cobox.core.demand import (
        DemandError,
        DemandKey,
        resolve_demand,
        resolve_shared_claim_demand,
    )

    # Single-store config configures Postgres store "default"; typos fail fast with next:.
    with pytest.raises(DemandError, match="unknown Postgres store 'pg_typo'.*default.*next:"):
        resolve_demand(
            config,
            DemandKey(job_class="other"),
            explicit={
                "ram_bytes": 256 * 1024**2,
                "cpu_cores": 1.0,
                "store_connections": {"pg_typo": 4},
            },
        )

    with pytest.raises(DemandError, match="unknown Postgres store 'pg_typo'.*default.*next:"):
        resolve_shared_claim_demand(
            config,
            "other",
            demand={
                "ram_bytes": 256 * 1024**2,
                "cpu_cores": 1.0,
                "store_connections": {"pg_typo": 4},
            },
        )

    # HTTP POST /api/jobs returns 400 and does not enqueue a job.
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: _snap())
    app = create_app(config, ledger, jobs=manager, start_reconciler=False)
    with TestClient(app) as client:
        resp = client.post(
            "/api/jobs",
            json={
                "class": "other",
                "owner": "alice",
                "argv": ["true"],
                "demand": {
                    "ram_bytes": 256 * 1024**2,
                    "cpu_cores": 1.0,
                    "store_connections": {"nonexistent": 3},
                },
            },
        )
    assert resp.status_code == 400
    assert "nonexistent" in resp.json()["detail"]
    assert "next:" in resp.json()["detail"]
    assert ledger.list_jobs() == []


def test_parse_epoch_seconds_rejects_impossible_calendar_dates_and_bad_digits():
    # Valid leap day works; non-leap Feb 29, Feb 31, Apr 31, second 60, spaces, non-ASCII fail.
    assert _parse_epoch_seconds("2024-02-29T12:00:00Z") is not None
    assert _parse_epoch_seconds("2000-02-29T00:00:00Z") is not None
    for invalid in (
        "2026-02-29T00:00:00Z",
        "1900-02-29T00:00:00Z",
        "2026-02-31T00:00:00Z",
        "2026-04-31T00:00:00Z",
        "2026-06-01T12:00:60Z",
        "2026- 1-14T00:00:00Z",
        "2026-01-14T00:00:00+ 1:00",
        "\u0662\u0660\u0662\u0666-06-01T00:00:00Z",
        "2026-06-01T00:00:00.\u0665Z",
    ):
        assert _parse_epoch_seconds(invalid) is None, invalid


def test_sticky_head_and_last_owner_tie_breaker_prevent_backlog_starvation(
    config, ledger, monkeypatch
):
    """Regression for live blocker 1: Alice's 4-job backlog never starves idle teammate Bob."""
    cfg = replace(
        config,
        pressure_relief=False,
        ceilings=replace(config.ceilings, mem_available_min_gib=4.0, load1_max=16.0),
    )
    snap = _snap(mem_available_bytes=12 * GIB, load1=1.0, cores=8)  # raw RAM headroom = 8 GiB
    manager = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger), snapshot=lambda: snap)
    manager._recovered = True
    launched: list[tuple[str, str]] = []
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)

    def fake_launch(job):
        launched.append((job.owner, job.id))
        ledger.mark_job_launching(job.id)
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", fake_launch)

    # Alice queues 4 heavy jobs (6 GiB each; only 1 fits in 8 GiB headroom).
    alice_jobs = [
        manager.submit_job(
            job_class="other",
            owner="alice",
            argv=["true"],
            demand={"ram_bytes": 6 * GIB, "cpu_cores": 2.0},
        )
        for _ in range(4)
    ]
    manager.tick()
    assert launched == [("alice", alice_jobs[0].id)]

    # Bob queues 1 job while Alice #1 is running -> Bob becomes sticky queue head.
    bob_job = manager.submit_job(
        job_class="other",
        owner="bob",
        argv=["true"],
        demand={"ram_bytes": 6 * GIB, "cpu_cores": 2.0},
    )
    manager.tick()
    assert manager._queue_heads.get("foreground") == bob_job.id
    # Alice's waiting jobs behind Bob show a clear behind-queue-head message with no negative
    # headroom and keep active_reservations separate from Bob's queued head demand.
    a2_hold = ledger.get_job(alice_jobs[1].id).as_dict()["held_details"][0]
    assert f"waiting behind queue head {bob_job.id}" in a2_hold["message"]
    assert "effective headroom -" not in a2_hold["message"]
    assert a2_hold["current"] == 2 * GIB
    assert a2_hold["head_reserved_bytes"] == 6 * GIB
    assert a2_hold["active_reservations_bytes"] == 6 * GIB

    # Alice #1 finishes: BOTH Alice and Bob now have active_share == 0.
    # Bob (sticky head) MUST admit 2nd, before Alice #2/#3/#4!
    ledger.finish_job(alice_jobs[0].id, "succeeded")
    manager.tick()
    assert [owner for owner, _ in launched] == ["alice", "bob"]
    assert launched[1] == ("bob", bob_job.id)

    # Finish Bob and drain the rest of Alice's backlog.
    ledger.finish_job(bob_job.id, "succeeded")
    for idx in range(1, 4):
        manager.tick()
        ledger.finish_job(alice_jobs[idx].id, "succeeded")
    assert [owner for owner, _ in launched] == ["alice", "bob", "alice", "alice", "alice"]

    # Also test same-tick finish + arrival (no sticky head yet): last_owner tie-breaker still
    # rotates away from alice so bob runs next instead of alice taking back-to-back runs.
    out = admit_queue(
        snap,
        _ceilings(mem_available_min_gib=4.0, load1_max=16.0),
        classes=_classes(),
        queued=[
            _qjob("a-next", owner="alice", position=0, ram_bytes=6 * GIB, cpu_cores=2.0),
            _qjob("b-fresh", owner="bob", position=1, ram_bytes=6 * GIB, cpu_cores=2.0),
        ],
        active_jobs=[],
        clock=T0,
        last_owner="alice",
    )
    assert out["admitted"] == ["b-fresh"]


def test_continuously_held_demand_job_emits_only_one_job_held_event_as_readings_drift(
    config, ledger, monkeypatch
):
    """Regression for live blocker 2: ticking headroom/decay never floods job.held events."""
    clock = {"now": datetime(2026, 6, 1, 12, 0, tzinfo=UTC)}
    monkeypatch.setattr(
        "cobox.core.ledger.timestamp", lambda value=None: timestamp(value or clock["now"])
    )
    monkeypatch.setattr(
        "cobox.tower.jobs.timestamp", lambda value=None: timestamp(value or clock["now"])
    )

    sample = {"mem": 10 * GIB, "load": 2.0}
    cfg = replace(
        config,
        pressure_relief=False,
        ceilings=replace(config.ceilings, mem_available_min_gib=4.0, load1_max=10.0),
    )
    manager = JobManager(
        ledger,
        cfg,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: _snap(mem_available_bytes=sample["mem"], load1=sample["load"], cores=8),
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(
        manager,
        "_launch",
        lambda job: (ledger.mark_job_launching(job.id), ledger.mark_job_running(job.id), True)[-1],
    )

    active_job = manager.submit_job(
        job_class="other",
        owner="alice",
        argv=["true"],
        demand={"ram_bytes": 4 * GIB, "cpu_cores": 6.0},
    )
    ledger.mark_job_launching(active_job.id)
    ledger.mark_job_running(active_job.id)

    waiting = manager.submit_job(
        job_class="other",
        owner="bob",
        argv=["true"],
        demand={"ram_bytes": 5 * GIB, "cpu_cores": 1.0},
    )

    # Run 5 ticks 2 seconds apart with drifting MemAvailable and load1 (so shortfall_bytes and
    # active_reservations_cores change on every tick).
    for step in range(5):
        clock["now"] += timedelta(seconds=2)
        sample["mem"] = 10 * GIB - step * 32 * 1024**2
        sample["load"] = 2.0 + step * 0.1
        manager.tick()

    held_events = [
        e for e in ledger.list_events(limit=100) if e.kind == "job.held" and e.subject == waiting.id
    ]
    assert len(held_events) == 1
    # Job row still reflects the latest live headroom reading.
    latest_detail = ledger.get_job(waiting.id).as_dict()["held_details"][0]
    assert latest_detail["ceiling"] == "demand.ram"
    assert latest_detail["current"] == (10 * GIB - 4 * 32 * 1024**2) - 4 * GIB - 4 * GIB

    # When the hold clears, a second (cleared) job.held event IS emitted.
    ledger.finish_job(active_job.id, "succeeded")
    sample["mem"] = 20 * GIB
    clock["now"] += timedelta(seconds=2)
    manager.tick()
    assert ledger.get_job(waiting.id).state == "running"


def test_status_compatibility_slots_projects_from_classes(config, ledger):
    """Compatibility `slots` field projects cleanly from `[classes]` (None=enabled, 0=disabled)."""
    from cobox.core.config import Classes

    cfg = replace(
        config,
        daemon_id="box",
        classes=Classes(**(config.classes.as_dict() | {"eval": {"enabled": False}})),
    )
    assert cfg.classes.compatibility_slots()["build"] is None
    assert cfg.classes.compatibility_slots()["other"] is None
    assert cfg.classes.compatibility_slots()["eval"] == 0

    manager = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger), snapshot=lambda: _snap())
    app = create_app(cfg, ledger, jobs=manager, start_reconciler=False)
    with TestClient(app) as client:
        status = client.get("/api/status").json()
    assert status["slots"]["build"] is None
    assert status["slots"]["other"] is None
    assert status["slots"]["eval"] == 0
    assert "deprecation_warnings" not in status


def test_set_job_hold_suppresses_redundant_state_notifier_wakes_for_demand_refreshes(
    config, ledger
):
    """Ticking numeric demand.* hold refreshes update the row without waking StateNotifier."""
    from cobox.core.wake import DaemonWakeBus

    bus = DaemonWakeBus()
    ledger._wake_bus = bus
    ledger.database._wake_bus = bus

    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: _snap())
    job = manager.submit_job(job_class="other", owner="alice", argv=["true"])
    scope = f"job:{job.id}"

    base_hold = {
        "ceiling": "demand.ram",
        "resource": "ram",
        "current": 2 * GIB,
        "threshold": 5 * GIB,
        "configured_threshold": 5 * GIB,
        "comparison": "<",
        "shortfall_bytes": 3 * GIB,
        "active_reservations_bytes": 4 * GIB,
        "demand_source": "explicit",
        "queue_head": None,
        "message": "insufficient RAM headroom: shortfall 3.00 GiB",
    }

    v0 = bus.state.version_for(scope)
    ledger.set_job_hold(job.id, [base_hold])
    v1 = bus.state.version_for(scope)
    assert v1 > v0

    # Refresh only ticking numeric fields and message: row updates, StateNotifier stays quiet.
    ticked_hold = {
        **base_hold,
        "current": 2 * GIB - 64 * 1024**2,
        "shortfall_bytes": 3 * GIB + 64 * 1024**2,
        "active_reservations_bytes": 4 * GIB + 64 * 1024**2,
        "message": "insufficient RAM headroom: shortfall 3.06 GiB",
    }
    ledger.set_job_hold(job.id, [ticked_hold])
    assert bus.state.version_for(scope) == v1
    assert ledger.get_job(job.id).as_dict()["held_details"][0]["current"] == ticked_hold["current"]

    # Identity change (e.g. queue_head changes) MUST wake StateNotifier.
    behind_head = {
        **ticked_hold,
        "queue_head": "head-1",
        "head_reserved_bytes": 5 * GIB,
        "message": "waiting behind queue head head-1",
    }
    ledger.set_job_hold(job.id, [behind_head])
    v2 = bus.state.version_for(scope)
    assert v2 > v1

    # Clearing the hold MUST wake StateNotifier.
    ledger.set_job_hold(job.id, [])
    v3 = bus.state.version_for(scope)
    assert v3 > v2

    # Non-demand holds (e.g. load1_max) continue waking on numeric refreshes.
    load_v1 = {
        "ceiling": "load1_max",
        "resource": None,
        "current": 80.0,
        "threshold": 72.0,
        "configured_threshold": 72.0,
        "comparison": ">",
        "message": "load1 80.00 exceeds 72",
    }
    ledger.set_job_hold(job.id, [load_v1])
    v4 = bus.state.version_for(scope)
    assert v4 > v3
    ledger.set_job_hold(job.id, [{**load_v1, "current": 81.0, "message": "load1 81.00 exceeds 72"}])
    assert bus.state.version_for(scope) > v4
