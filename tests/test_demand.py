from __future__ import annotations

import json
import math
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from cobox.core import demand
from cobox.core.config import Ceilings
from cobox.core.demand import (
    OOM_BUMP_MULTIPLIER,
    DemandError,
    DemandKey,
    parse_demand_spec,
    resolve_demand,
    resolve_priority,
    resolve_shared_claim_demand,
)
from cobox.core.models import timestamp


def _seed_usage(
    ledger,
    *,
    job_id: str,
    job_class: str,
    updated_at: str,
    memory_peak_bytes: int | None,
    cpu_peak_cores: float | None,
    oom_killed: int = 0,
    app: str | None = None,
    work_kind: str | None = None,
    recipe_or_target: str | None = None,
    usage_kind: str = "workload",
    finalized: int = 1,
    tombstone: int = 0,
) -> None:
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO job("
            "id, class, owner, argv, cwd, env_keys, state, created_at, detach, claim_tombstone, "
            "demand_app, demand_kind, demand_target"
            ") VALUES (?,?,?,?,'/tmp','[]','succeeded',?,0,?,?,?,?)",
            (
                job_id,
                job_class,
                "alice",
                json.dumps(["/bin/true"]),
                updated_at,
                tombstone,
                app,
                work_kind,
                recipe_or_target,
            ),
        )
        usage = {
            "kind": usage_kind,
            "memory_peak_bytes": memory_peak_bytes,
            "cpu_peak_cores": cpu_peak_cores,
            "final_counters": True,
        }
        connection.execute(
            "INSERT INTO job_usage("
            "job_id, updated_at, finalized, usage, oom_killed, job_class, app, work_kind, "
            "recipe_or_target, peak_memory_bytes, peak_cpu_cores, finalized_at, usage_kind"
            ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                job_id,
                updated_at,
                finalized,
                json.dumps(usage),
                oom_killed,
                job_class,
                app,
                work_kind,
                recipe_or_target,
                memory_peak_bytes,
                cpu_peak_cores,
                updated_at if (finalized and not tombstone) else None,
                usage_kind,
            ),
        )


def test_parse_demand_spec_key_value_and_json():
    assert parse_demand_spec("ram=4GiB,cpu=2") == {
        "ram_bytes": 4 * 1024**3,
        "cpu_cores": 2.0,
    }
    assert parse_demand_spec("ram=512MiB,cpu=0.5,store.default=8,conn.analytics=0") == {
        "ram_bytes": 512 * 1024**2,
        "cpu_cores": 0.5,
        "store_connections": {"default": 8, "analytics": 0},
    }
    assert parse_demand_spec("ram=1.5GB,cpu=1.25") == {
        "ram_bytes": 1_500_000_000,
        "cpu_cores": 1.25,
    }
    assert parse_demand_spec('{"ram_bytes": 1048576, "cpu_cores": 1.5}') == {
        "ram_bytes": 1048576,
        "cpu_cores": 1.5,
    }
    assert parse_demand_spec('{"ram": "2GiB", "cpu": 4, "store_connections": {"pg": 3}}') == {
        "ram_bytes": 2 * 1024**3,
        "cpu_cores": 4.0,
        "store_connections": {"pg": 3},
    }
    # Partial overrides are valid.
    assert parse_demand_spec("ram=2GiB") == {"ram_bytes": 2 * 1024**3}
    assert parse_demand_spec("cpu=3") == {"cpu_cores": 3.0}


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "   ",
        "{}",
        "{bad json",
        "ram",
        "ram=0",
        "ram=-1GiB",
        "ram=4XiB",
        "cpu=0",
        "cpu=-2",
        "cpu=nan",
        "cpu=inf",
        "unknown=5",
        "ram=1GiB,ram=2GiB",
        "cpu=1,cpu=2",
        "store.=3",
        "store.pg=-1",
        "store.pg=abc",
        '{"ram_bytes": true}',
        '{"cpu_cores": true}',
        '{"extra": 1}',
    ],
)
def test_parse_demand_spec_rejects_invalid_inputs(bad):
    with pytest.raises(DemandError, match="next:"):
        parse_demand_spec(bad)


def test_priority_defaults_and_overrides():
    assert resolve_priority("build") == "foreground"
    assert resolve_priority("eval") == "foreground"
    assert resolve_priority("other") == "foreground"
    assert resolve_priority("ingest") == "foreground"
    assert resolve_priority("custom-gpu") == "foreground"
    assert resolve_priority("build", background=True) == "background"
    assert resolve_priority("ingest", background=True) == "background"
    assert resolve_priority("ingest", priority="foreground") == "foreground"
    with pytest.raises(DemandError, match="next:"):
        resolve_priority("build", priority="foreground", background=True)
    with pytest.raises(DemandError, match="next:"):
        resolve_priority("build", priority="urgent")


def test_hardware_relative_cold_start_defaults(config):
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=48.0, mem_available_min_gib=8.0),
    )
    build = resolve_demand(
        cfg,
        DemandKey(job_class="build"),
        total_ram_bytes=64 * 1024**3,
        cpu_count=32,
    )
    other = resolve_demand(
        cfg,
        DemandKey(job_class="other"),
        total_ram_bytes=64 * 1024**3,
        cpu_count=32,
    )
    ingest = resolve_demand(
        cfg,
        DemandKey(job_class="ingest"),
        total_ram_bytes=64 * 1024**3,
        cpu_count=32,
    )
    assert build.source == "default"
    assert build.priority == "foreground"
    assert build.demand == {"ram_bytes": 8 * 1024**3, "cpu_cores": 8.0}
    assert other.demand == {"ram_bytes": 4 * 1024**3, "cpu_cores": 4.0}
    assert ingest.priority == "foreground"
    assert ingest.demand == {"ram_bytes": 8 * 1024**3, "cpu_cores": 6.4}

    # Smaller host scales down proportionally.
    small = resolve_demand(
        replace(cfg, ceilings=replace(cfg.ceilings, load1_max=6.0, mem_available_min_gib=2.0)),
        DemandKey(job_class="build"),
        total_ram_bytes=16 * 1024**3,
        cpu_count=4,
    )
    assert small.demand == {"ram_bytes": 2 * 1024**3, "cpu_cores": 1.0}


def test_explicit_demand_fails_fast_when_exceeding_usable_capacity(config):
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=8.0, mem_available_min_gib=4.0),
    )
    # Total 16 GiB - 4 GiB min = 12 GiB usable RAM.
    ok = resolve_demand(
        cfg,
        DemandKey(job_class="build"),
        explicit={"ram_bytes": 12 * 1024**3, "cpu_cores": 8.0},
        total_ram_bytes=16 * 1024**3,
        cpu_count=8,
    )
    assert ok.source == "explicit"
    assert ok.demand == {"ram_bytes": 12 * 1024**3, "cpu_cores": 8.0}

    with pytest.raises(DemandError) as ram_err:
        resolve_demand(
            cfg,
            DemandKey(job_class="build"),
            explicit={"ram_bytes": 13 * 1024**3, "cpu_cores": 2.0},
            total_ram_bytes=16 * 1024**3,
            cpu_count=8,
        )
    assert "ram_bytes" in str(ram_err.value)
    assert "12 GiB" in str(ram_err.value)
    assert "next:" in str(ram_err.value)

    with pytest.raises(DemandError) as cpu_err:
        resolve_demand(
            cfg,
            DemandKey(job_class="build"),
            explicit={"ram_bytes": 1 * 1024**3, "cpu_cores": 9.5},
            total_ram_bytes=16 * 1024**3,
            cpu_count=8,
        )
    assert "cpu_cores" in str(cpu_err.value)
    assert "load1_max (8)" in str(cpu_err.value)
    assert "next:" in str(cpu_err.value)


def test_hierarchical_learned_estimation_and_time_decay(config, ledger):
    now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=32.0, mem_available_min_gib=4.0),
    )
    # Class-level samples: 1 GiB / 1.0 core.
    for i in range(4):
        _seed_usage(
            ledger,
            job_id=f"cls-{i}",
            job_class="ingest",
            updated_at=timestamp(now - timedelta(hours=i + 1)),
            memory_peak_bytes=1 * 1024**3,
            cpu_peak_cores=1.0,
            app="otherapp",
            work_kind="fixture_build",
            recipe_or_target="tiny",
        )
    # (app, class, kind) samples: 2 GiB / 2.0 cores.
    for i in range(3):
        _seed_usage(
            ledger,
            job_id=f"kind-{i}",
            job_class="ingest",
            updated_at=timestamp(now - timedelta(hours=i + 1)),
            memory_peak_bytes=2 * 1024**3,
            cpu_peak_cores=2.0,
            app="appb",
            work_kind="fixture_build",
            recipe_or_target="medium",
        )
    # (app, class, kind, target) with 2 samples (< min_samples=3) falls back to (app, class, kind).
    for i in range(2):
        _seed_usage(
            ledger,
            job_id=f"tgt-{i}",
            job_class="ingest",
            updated_at=timestamp(now - timedelta(hours=i + 1)),
            memory_peak_bytes=6 * 1024**3,
            cpu_peak_cores=5.0,
            app="appb",
            work_kind="fixture_build",
            recipe_or_target="large",
        )
    # Shared-hold placeholder rows must be ignored completely!
    for i in range(5):
        _seed_usage(
            ledger,
            job_id=f"hold-{i}",
            job_class="ingest",
            updated_at=timestamp(now),
            memory_peak_bytes=1024,
            cpu_peak_cores=0.01,
            app="appb",
            work_kind="fixture_build",
            recipe_or_target="large",
            usage_kind="shared_hold",
        )

    fallback_kind = resolve_demand(
        cfg,
        DemandKey(job_class="ingest", app="appb", kind="fixture_build", recipe_or_target="large"),
        database=ledger.database,
        total_ram_bytes=64 * 1024**3,
        cpu_count=16,
        now=now,
    )
    assert fallback_kind.source == "learned"
    # Includes the 3 medium + 2 large rows at (appb, ingest, fixture_build) -> P95 picks 6 GiB!
    assert fallback_kind.demand["ram_bytes"] == 6 * 1024**3
    # Adding a 3rd sample for 'large' meets min_samples=3 at the most specific level.
    _seed_usage(
        ledger,
        job_id="tgt-2",
        job_class="ingest",
        updated_at=timestamp(now),
        memory_peak_bytes=8 * 1024**3,
        cpu_peak_cores=7.0,
        app="appb",
        work_kind="fixture_build",
        recipe_or_target="large",
    )
    specific = resolve_demand(
        cfg,
        DemandKey(job_class="ingest", app="appb", kind="fixture_build", recipe_or_target="large"),
        database=ledger.database,
        total_ram_bytes=64 * 1024**3,
        cpu_count=16,
        now=now,
    )
    assert specific.source == "learned"
    assert specific.demand["ram_bytes"] == 8 * 1024**3
    assert specific.demand["cpu_cores"] == 7.0

    # Unseen app falls back to (class,) level (at least 3 samples exist across ingest).
    class_only = resolve_demand(
        cfg,
        DemandKey(job_class="ingest", app="brand-new", kind="run"),
        database=ledger.database,
        total_ram_bytes=64 * 1024**3,
        cpu_count=16,
        now=now,
    )
    assert class_only.source == "learned"
    assert class_only.demand["ram_bytes"] >= 2 * 1024**3


def test_cpu_decays_faster_than_ram(config, ledger):
    now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=32.0, mem_available_min_gib=4.0),
    )
    # Two 12-day-old spikes plus 10 recent steady runs:
    # RAM (14d half-life, P95) retains the spike; CPU (3d half-life, P90) decays it away.
    for i in range(2):
        _seed_usage(
            ledger,
            job_id=f"old-{i}",
            job_class="eval",
            updated_at=timestamp(now - timedelta(days=12)),
            memory_peak_bytes=10 * 1024**3,
            cpu_peak_cores=16.0,
        )
    for i in range(10):
        _seed_usage(
            ledger,
            job_id=f"new-{i}",
            job_class="eval",
            updated_at=timestamp(now - timedelta(hours=i)),
            memory_peak_bytes=2 * 1024**3,
            cpu_peak_cores=2.0,
        )
    resolved = resolve_demand(
        cfg,
        DemandKey(job_class="eval"),
        database=ledger.database,
        total_ram_bytes=64 * 1024**3,
        cpu_count=16,
        now=now,
    )
    assert resolved.source == "learned"
    # RAM (14d half-life, P95) still retains the 12-day-old peak (~9.9% weight > 5%).
    assert resolved.demand["ram_bytes"] == 10 * 1024**3
    # CPU (3d half-life, P90) decays away the 12-day-old spike (~1.2% weight < 10%).
    assert resolved.demand["cpu_cores"] == 2.0


def test_oom_kill_override_bumps_peak_and_clamps_to_usable_capacity(config, ledger):
    now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=16.0, mem_available_min_gib=4.0),
    )
    # Single confirmed OOM kill (< MIN_SAMPLES) bypasses smoothing and bumps 1.5x!
    _seed_usage(
        ledger,
        job_id="oom-1",
        job_class="build",
        updated_at=timestamp(now),
        memory_peak_bytes=4 * 1024**3,
        cpu_peak_cores=2.0,
        oom_killed=1,
        app="appb",
        work_kind="deploy",
        recipe_or_target="corpus-a",
    )
    bumped = resolve_demand(
        cfg,
        DemandKey(job_class="build", app="appb", kind="deploy", recipe_or_target="corpus-a"),
        database=ledger.database,
        total_ram_bytes=32 * 1024**3,
        cpu_count=8,
        now=now,
    )
    assert bumped.source == "learned"
    assert bumped.demand["ram_bytes"] == int(round(4 * 1024**3 * OOM_BUMP_MULTIPLIER))
    assert bumped.note and "oom_bump" in bumped.note

    # If the bumped estimate exceeds usable RAM (16 - 4 = 12 GiB), it is clamped with a note.
    clamped = resolve_demand(
        cfg,
        DemandKey(job_class="build", app="appb", kind="deploy", recipe_or_target="corpus-a"),
        database=ledger.database,
        total_ram_bytes=9 * 1024**3,  # usable = 5 GiB < 6 GiB bumped
        cpu_count=8,
        now=now,
    )
    assert clamped.source == "learned"
    assert clamped.demand["ram_bytes"] == 5 * 1024**3
    assert clamped.note and "clamped ram_bytes" in clamped.note


def test_non_explicit_clamping_handles_non_positive_ceilings_safely(config):
    # Tests frequently set load1_max = -1 to force a ceiling hold on normal jobs.
    cfg = replace(
        config,
        ceilings=Ceilings(
            pg_backends_max_fraction=0.8,
            load1_max=-1.0,
            mem_available_min_gib=10000.0,
            qdrant_memory_max_fraction=0.8,
            qdrant_memory_pressure_max_percent=1.0,
            qdrant_memory_pressure_window_seconds=60.0,
        ),
    )
    resolved = resolve_demand(
        cfg,
        DemandKey(job_class="other"),
        total_ram_bytes=16 * 1024**3,
        cpu_count=8,
    )
    assert resolved.source == "default"
    assert resolved.demand["ram_bytes"] == demand.MIN_RAM_BYTES
    assert resolved.demand["cpu_cores"] == demand.MIN_CPU_CORES
    assert resolved.note and "clamped" in resolved.note


def test_shared_claim_demand_resolution_defaults_clamps_and_fails_fast(config):
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=8.0, mem_available_min_gib=4.0),
    )
    # Older client omitting demand gets class cold-start default.
    legacy = resolve_shared_claim_demand(cfg, "ingest", total_ram_bytes=32 * 1024**3, cpu_count=8)
    assert legacy.source == "default"
    assert legacy.priority == "foreground"
    assert legacy.demand == {"ram_bytes": 4 * 1024**3, "cpu_cores": 1.6}

    # Learned demand exceeding box capacity is clamped, never rejected.
    learned_large = resolve_shared_claim_demand(
        cfg,
        "build",
        demand={"ram_bytes": 64 * 1024**3, "cpu_cores": 32.0},
        demand_source="learned",
        total_ram_bytes=16 * 1024**3,
        cpu_count=8,
    )
    assert learned_large.source == "learned"
    assert learned_large.demand == {"ram_bytes": 12 * 1024**3, "cpu_cores": 8.0}
    assert learned_large.note and "clamped" in learned_large.note

    # Explicit demand exceeding box capacity fails fast.
    with pytest.raises(DemandError, match="next:"):
        resolve_shared_claim_demand(
            cfg,
            "build",
            demand={"ram_bytes": 64 * 1024**3, "cpu_cores": 2.0},
            demand_source="explicit",
            total_ram_bytes=16 * 1024**3,
            cpu_count=8,
        )
    assert math.isfinite(learned_large.demand["cpu_cores"])


def test_tiny_host_clamps_defaults_and_rejects_explicit_demand(config):
    # Simulate a 7.75 GiB CI runner with default 16 GiB mem_available_min_gib -> 0 usable RAM.
    tiny_ram = int(7.75 * 1024**3)
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=6.0, mem_available_min_gib=16.0),
    )
    default = resolve_demand(
        cfg,
        DemandKey(job_class="other"),
        total_ram_bytes=tiny_ram,
        cpu_count=4,
    )
    assert default.source == "default"
    assert default.demand["ram_bytes"] == demand.MIN_RAM_BYTES
    assert default.note and "usable RAM <= 0" in default.note

    with pytest.raises(DemandError, match="exceeds box usable RAM"):
        resolve_demand(
            cfg,
            DemandKey(job_class="other"),
            explicit={"ram_bytes": 256 * 1024**2, "cpu_cores": 1.0},
            total_ram_bytes=tiny_ram,
            cpu_count=4,
        )


def test_weighted_quantile_underflow_falls_back_to_unweighted_upper_quantile():
    # Zero weights (e.g. from floating-point underflow on ancient timestamps) must NOT return min.
    assert demand.weighted_quantile([(100.0, 0.0), (200.0, 0.0), (500.0, 0.0)], 0.95) == 500.0
    assert (
        demand.weighted_quantile([(10.0, 0.0), (20.0, 0.0), (30.0, 0.0), (40.0, 0.0)], 0.5) == 20.0
    )


def test_explain_query_plan_uses_partial_indexes_without_scan_or_temp_btree(ledger):
    checks = [
        (
            "idx_job_usage_demand_specific",
            demand._SPECIFIC_SQL,
            ("appb", "build", "deploy", "c", 200),
        ),
        ("idx_job_usage_demand_kind", demand._KIND_SQL, ("appb", "build", "deploy", 200)),
        ("idx_job_usage_demand_class", demand._CLASS_SQL, ("build", 200)),
    ]
    with ledger.database.transaction() as connection:
        for expected_index, sql, params in checks:
            plan = [
                row[3] for row in connection.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()
            ]
            assert any(f"SEARCH job_usage USING INDEX {expected_index}" in line for line in plan), (
                expected_index,
                plan,
            )
            assert all("SCAN" not in line for line in plan), (expected_index, plan)
            assert all("TEMP B-TREE" not in line for line in plan), (expected_index, plan)


def test_specific_key_older_than_600_newer_class_jobs_still_resolves_at_level_1(config, ledger):
    now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=32.0, mem_available_min_gib=4.0),
    )
    # 3 older samples for our specific (app, class, kind, target) at 9 GiB / 6.0 cores.
    for i in range(3):
        _seed_usage(
            ledger,
            job_id=f"old-specific-{i}",
            job_class="ingest",
            updated_at=timestamp(now - timedelta(days=5, hours=i)),
            memory_peak_bytes=9 * 1024**3,
            cpu_peak_cores=6.0,
            app="appb",
            work_kind="fixture_build",
            recipe_or_target="rare-corpus",
        )
    # 600 newer class-level jobs for other recipes at 1 GiB / 0.5 cores.
    base_ts = now - timedelta(hours=12)
    with ledger.database.transaction() as connection:
        connection.executemany(
            "INSERT INTO job_usage("
            "job_id, updated_at, finalized, usage, oom_killed, job_class, app, work_kind, "
            "recipe_or_target, peak_memory_bytes, peak_cpu_cores, finalized_at, usage_kind"
            ") VALUES (?,?,1,'{}',0,'ingest','otherapp','fixture_build','common',?,?,?,'workload')",
            [
                (
                    f"newer-cls-{i}",
                    timestamp(base_ts + timedelta(seconds=i)),
                    1 * 1024**3,
                    0.5,
                    timestamp(base_ts + timedelta(seconds=i)),
                )
                for i in range(600)
            ],
        )

    resolved = resolve_demand(
        cfg,
        DemandKey(
            job_class="ingest",
            app="appb",
            kind="fixture_build",
            recipe_or_target="rare-corpus",
        ),
        database=ledger.database,
        total_ram_bytes=64 * 1024**3,
        cpu_count=16,
        now=now,
    )
    assert resolved.source == "learned"
    assert resolved.demand["ram_bytes"] == 9 * 1024**3
    assert resolved.demand["cpu_cores"] == 6.0


def test_indexed_lookup_on_20k_job_usage_rows_completes_under_50ms(config, ledger):
    import time

    now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=32.0, mem_available_min_gib=4.0),
    )
    start_ts = now - timedelta(days=30)
    rows = [
        (
            f"bulk-{i}",
            timestamp(start_ts + timedelta(seconds=i)),
            "build",
            f"app-{i % 10}",
            "deploy",
            f"target-{i % 50}",
            (1 + (i % 4)) * 1024**3,
            1.0 + (i % 4),
            timestamp(start_ts + timedelta(seconds=i)),
        )
        for i in range(20_000)
    ]
    with ledger.database.transaction() as connection:
        connection.executemany(
            "INSERT INTO job_usage("
            "job_id, updated_at, finalized, usage, oom_killed, job_class, app, work_kind, "
            "recipe_or_target, peak_memory_bytes, peak_cpu_cores, finalized_at, usage_kind"
            ") VALUES (?,?,1,'{}',0,?,?,?,?,?,?,?,'workload')",
            rows,
        )

    t0 = time.monotonic()
    resolved = resolve_demand(
        cfg,
        DemandKey(job_class="build", app="app-3", kind="deploy", recipe_or_target="target-13"),
        database=ledger.database,
        total_ram_bytes=64 * 1024**3,
        cpu_count=16,
        now=now,
    )
    elapsed_ms = (time.monotonic() - t0) * 1000.0
    assert resolved.source == "learned"
    assert elapsed_ms < 50.0, f"expected < 50ms on 20k rows, got {elapsed_ms:.1f}ms"


def test_partial_learned_fallback_notes_defaulted_dimension(config, ledger):
    cfg = replace(
        config,
        ceilings=replace(config.ceilings, load1_max=16.0, mem_available_min_gib=4.0),
    )
    now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)

    # 4 trivial jobs recorded RAM samples (64 MiB) but 0/null CPU peaks.
    for i in range(4):
        _seed_usage(
            ledger,
            job_id=f"ram-only-{i}",
            job_class="other",
            app="app1",
            work_kind="run",
            recipe_or_target="trivial",
            memory_peak_bytes=64 * 1024**2,
            cpu_peak_cores=0.0 if i % 2 == 0 else None,
            updated_at=timestamp(now - timedelta(minutes=i + 1)),
        )

    resolved_ram_only = resolve_demand(
        cfg,
        DemandKey(job_class="other", app="app1", kind="run", recipe_or_target="trivial"),
        database=ledger.database,
        total_ram_bytes=64 * 1024**3,
        cpu_count=16,
        now=now,
    )
    assert resolved_ram_only.source == "learned"
    assert resolved_ram_only.demand["ram_bytes"] == 64 * 1024**2
    assert resolved_ram_only.note is not None
    assert "cpu_cores defaulted to cold-start" in resolved_ram_only.note

    # Symmetric case: CPU samples present, RAM peak null -> RAM defaults with clear note.
    for i in range(4):
        _seed_usage(
            ledger,
            job_id=f"cpu-only-{i}",
            job_class="eval",
            app="app2",
            work_kind="eval",
            recipe_or_target="cpu-only",
            memory_peak_bytes=None,
            cpu_peak_cores=1.5,
            updated_at=timestamp(now - timedelta(minutes=i + 1)),
        )

    resolved_cpu_only = resolve_demand(
        cfg,
        DemandKey(job_class="eval", app="app2", kind="eval", recipe_or_target="cpu-only"),
        database=ledger.database,
        total_ram_bytes=64 * 1024**3,
        cpu_count=16,
        now=now,
    )
    assert resolved_cpu_only.source == "learned"
    assert resolved_cpu_only.demand["cpu_cores"] == 1.5
    assert resolved_cpu_only.note is not None
    assert "ram_bytes defaulted to cold-start" in resolved_cpu_only.note
