"""Split the conformance files into shards that CI runs on separate runners.

Every test file belongs to exactly one shard: the split is computed over all
`test_*.py` files in this directory, not over what a run collects, so both CI
runners agree and a new file is assigned without editing anything here.
Weights only balance the shards; a file without one gets the mean weight.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

HERE = Path(__file__).resolve().parent

# Seconds of test time per file, summed from `--junitxml` on `-n 4` (2026-12-14).
WEIGHTS: dict[str, float] = {
    "test_contract.py": 806,
    "test_gc_reclaim.py": 248,
    "test_attempts.py": 159,
    "test_supervisor.py": 82,
    "test_shared_admission.py": 80,
    "test_volume_fixtures.py": 80,
    "test_ownership.py": 78,
    "test_daemon_leases.py": 63,
    "test_improvements.py": 60,
    "test_declarative_shorthand.py": 52,
    "test_readings.py": 41,
    "test_demand_admission.py": 35,
    "test_container_runtime.py": 33,
    "test_fork_contract.py": 28,
    "test_store_agnostic.py": 17,
    "test_zero_tax_entry.py": 14,
    "test_port_reservations.py": 12,
    "test_shared_claims.py": 9,
    "test_improvement_lock.py": 2,
    "test_install.py": 2,
    "test_cli_version.py": 0,
}


def conformance_files() -> list[str]:
    return sorted(path.relative_to(HERE).as_posix() for path in HERE.rglob("test_*.py"))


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
