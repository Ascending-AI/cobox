"""Split unit test files into shards that CI runs on separate runners.

Every unit test file belongs to exactly one shard: the split is computed over all
`test_*.py` files under `tests/` (excluding `conformance/` and `fixtures/`), not
over what a run collects, so all CI runners agree and a new file is assigned
without editing anything here. Weights only balance the shards; a file without
one gets the mean weight.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

HERE = Path(__file__).resolve().parent
EXCLUDED_DIRS = frozenset({"conformance", "fixtures"})

# Seconds of `not serial` test time per file, summed from `--junitxml` on `-n 4` (2026-12-14).
WEIGHTS: dict[str, float] = {
    "test_stamped_forks.py": 141.2,
    "test_replay.py": 126.8,
    "test_retarget.py": 111.1,
    "test_adapter_flows.py": 99.9,
    "test_reclaim.py": 87.1,
    "test_api.py": 80.5,
    "test_recovery_review.py": 72.3,
    "test_gc_reclaim.py": 69.5,
    "test_readiness_recovery.py": 69.0,
    "test_provision.py": 67.9,
    "test_fixture_inputs.py": 59.0,
    "test_update.py": 53.3,
    "test_unknown_answers.py": 52.7,
    "test_gc.py": 50.3,
    "test_resume.py": 49.5,
    "test_retarget_planning.py": 47.7,
    "test_app_contract.py": 41.9,
    "test_reuse_recovery.py": 40.1,
    "test_supervisor_recovery.py": 39.4,
    "test_attach_and_verify.py": 38.7,
    "test_adapter_lifecycle.py": 38.4,
    "test_ownership.py": 33.8,
    "test_measure_evidence.py": 32.6,
    "test_explicit_revision.py": 29.3,
    "test_qdrant_memory.py": 28.9,
    "test_storage_recovery.py": 27.8,
    "test_pause.py": 26.2,
    "test_adapter_safety.py": 25.3,
    "test_pressure_relief.py": 25.0,
    "test_readiness.py": 24.6,
    "test_adapter_contract_state.py": 22.3,
    "test_adapter_recovery.py": 20.3,
    "test_improvements.py": 19.5,
    "test_reuse.py": 18.5,
    "test_shared_checkout.py": 17.1,
    "test_recorded_processes.py": 16.4,
    "test_attempts.py": 16.1,
    "test_jobs.py": 16.1,
    "test_lifecycle_safety.py": 12.9,
    "test_discovery.py": 12.8,
    "test_shared_admission.py": 12.8,
    "test_cli.py": 12.6,
    "test_port_reservations.py": 12.3,
    "test_install.py": 11.9,
    "test_declarative_manifest.py": 9.4,
    "test_qdrant_fixtures.py": 9.3,
    "test_demand_admission.py": 9.5,
    "test_app_stores.py": 9.2,
    "test_fork_intents.py": 9.2,
    "test_ledger.py": 9.1,
    "test_job_logs.py": 8.3,
    "test_review_fixes.py": 7.9,
    "test_retention.py": 7.5,
    "test_lifecycle.py": 7.3,
    "test_daemon_leases.py": 7.2,
    "test_second_review.py": 7.2,
    "test_fixtures.py": 7.0,
    "test_recovery_measure.py": 6.9,
    "test_runtime_protection.py": 6.9,
    "test_pin.py": 6.5,
    "test_volume_fixtures.py": 6.4,
    "test_git_worktree.py": 6.0,
    "test_fixture_resume.py": 5.7,
    "test_container_runtime.py": 5.6,
    "test_daemon_loops.py": 5.4,
    "test_examples.py": 5.3,
    "test_identity.py": 5.1,
    "test_readings.py": 5.0,
    "test_doctor.py": 4.6,
    "test_ledger_concurrency.py": 4.3,
    "test_qdrant_pressure.py": 4.1,
    "test_store_agnostic_contract.py": 4.0,
    "test_app_revision.py": 3.9,
    "test_host_runtime.py": 3.8,
    "test_port_lifecycle.py": 3.6,
    "test_port_enforcement.py": 3.5,
    "test_db.py": 3.0,
    "test_ledger_migration_runbook.py": 2.7,
    "test_kubernetes.py": 2.6,
    "test_socket_activation.py": 2.6,
    "test_attempt_details.py": 2.4,
    "test_eval_e2e_runbook.py": 2.4,
    "test_provider_check.py": 2.4,
    "test_diagnose_revision.py": 2.1,
    "test_ceiling_holds.py": 1.9,
    "test_openapi.py": 1.9,
    "test_fixture_readiness.py": 1.7,
    "test_daemon_lock.py": 1.3,
    "test_adopt_contract.py": 1.2,
    "test_http.py": 1.2,
    "test_admission.py": 0.9,
    "test_version.py": 0.9,
    "test_config.py": 0.8,
    "test_platform_rules.py": 0.7,
    "test_app_migration.py": 0.5,
    "test_cli_local.py": 0.5,
    "test_conformance_shims.py": 0.5,
    "test_app_support.py": 0.4,
    "test_ingress.py": 0.3,
    "test_migrations.py": 0.1,
    "test_ports_contract.py": 0.1,
    "test_reclaim_runbook.py": 0.1,
    "test_doc_indexes.py": 0.0,
    "test_supervisor_recovery_runbook.py": 0.0,
}


def unit_files() -> list[str]:
    return sorted(
        rel.as_posix()
        for path in HERE.rglob("test_*.py")
        if (rel := path.relative_to(HERE)).parts[0] not in EXCLUDED_DIRS
    )


def parse(value: str) -> tuple[int, int]:
    """Read `K/N`, the 1-based shard K of N."""
    try:
        index, count = (int(part) for part in value.split("/"))
    except ValueError:
        raise ValueError(f"shard {value!r} is not K/N, such as 1/2") from None
    if not 1 <= index <= count:
        raise ValueError(f"shard {value!r} needs 1 <= K <= N")
    return index, count


def assign(files: Iterable[str], count: int) -> dict[str, int]:
    """Give each file, heaviest first, to the lightest shard so far."""
    files = list(files)
    known = [WEIGHTS[name] for name in files if name in WEIGHTS]
    default = sum(known) / len(known) if known else 1.0
    loads = [0.0] * count
    shards = {}
    for name in sorted(files, key=lambda name: (-WEIGHTS.get(name, default), name)):
        shard = min(range(count), key=lambda shard: (loads[shard], shard))
        shards[name] = shard + 1
        loads[shard] += WEIGHTS.get(name, default)
    return shards
