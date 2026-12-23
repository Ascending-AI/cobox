"""Check that CI unit shards and the serial step together run every unit test exactly once.

Usage: python scripts/check_unit_shards.py [N]   (default N=2, matching CI)
"""

from __future__ import annotations

import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INVALID_SHARDS = ("0/2", "3/2", "1/0", "1/-2", "1/2/3", "bad", "")


def collected(*options: str) -> list[str]:
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", *options],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        sys.exit(f"unit collection failed for {options!r}:\n{result.stdout}{result.stderr}")
    return [line for line in result.stdout.splitlines() if "::" in line]


def check_invalid_flags() -> list[str]:
    errors: list[str] = []
    for bad in INVALID_SHARDS:
        result = subprocess.run(
            [sys.executable, "-m", "pytest", "--collect-only", "-q", f"--unit-shard={bad}"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0 or "--unit-shard:" not in result.stderr:
            errors.append(
                f"--unit-shard={bad!r} did not fail fast (rc={result.returncode}): "
                f"{result.stderr.strip()}"
            )
    return errors


def check_unknown_file_assignment(count: int) -> list[str]:
    sys.path.insert(0, str(ROOT / "tests"))
    from unit_sharding import assign, unit_files

    files = [*unit_files(), "test_hypothetical_new_file.py"]
    shards = assign(files, count)
    assigned = shards.get("test_hypothetical_new_file.py")
    if assigned is None or not 1 <= assigned <= count:
        return [f"unknown test file was not assigned a valid shard: {assigned!r}"]
    return []


def report_diff(prefix: str, expected: Counter[str], actual: Counter[str]) -> bool:
    missing = sorted(expected - actual)
    repeated = sorted(test for test, seen in actual.items() if seen > 1)
    extra = sorted(actual - expected)
    for label, tests in (("missing", missing), ("repeated", repeated), ("extra", extra)):
        for test in tests:
            print(f"{prefix} {label}: {test}", file=sys.stderr)
    return bool(missing or repeated or extra)


def main() -> int:
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    if count < 1:
        sys.exit(f"shard count must be >= 1, got {count}")

    all_unit = Counter(collected())
    parallel = Counter(collected("-m", "not serial"))
    serial = Counter(collected("-m", "serial"))
    shards = [
        collected("-m", "not serial", f"--unit-shard={index}/{count}")
        for index in range(1, count + 1)
    ]

    shard_union = Counter(test for shard in shards for test in shard)
    suite_union = parallel + serial
    sizes = ", ".join(f"shard {index}: {len(shard)}" for index, shard in enumerate(shards, 1))
    print(
        f"{sum(all_unit.values())} unit tests "
        f"({sum(parallel.values())} parallel [{sizes}], {sum(serial.values())} serial)"
    )

    failed = False
    if report_diff("parallel+serial", all_unit, suite_union):
        failed = True
    if report_diff("unit-shard", parallel, shard_union):
        failed = True
    if not serial:
        print("serial suite collected 0 tests", file=sys.stderr)
        failed = True
    if not all(shards):
        print("one or more unit shards collected 0 tests", file=sys.stderr)
        failed = True
    for error in (*check_invalid_flags(), *check_unknown_file_assignment(count)):
        print(error, file=sys.stderr)
        failed = True

    if failed:
        print(
            "cobox: unit shards and serial step do not cover the suite exactly once; "
            "next: fix tests/unit_sharding.py or tests/conftest.py",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
