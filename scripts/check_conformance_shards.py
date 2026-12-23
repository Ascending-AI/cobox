"""Check that the CI conformance shards together run every conformance test exactly once.

Usage: python scripts/check_conformance_shards.py [N]   (default N=2, matching CI)
"""

from __future__ import annotations

import subprocess
import sys
from collections import Counter


def collected(*options: str) -> list[str]:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "--confcutdir=tests/conformance",
            "--override-ini",
            "addopts=",
            *options,
            "tests/conformance",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        sys.exit(f"conformance collection failed:\n{result.stdout}{result.stderr}")
    return [line for line in result.stdout.splitlines() if "::" in line]


def main() -> int:
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    everything = Counter(collected())
    shards = [collected(f"--conformance-shard={index}/{count}") for index in range(1, count + 1)]
    union = Counter(test for shard in shards for test in shard)
    missing = sorted(everything - union)
    repeated = sorted(test for test, seen in union.items() if seen > 1)
    extra = sorted(union - everything)
    sizes = ", ".join(f"shard {index}: {len(shard)}" for index, shard in enumerate(shards, 1))
    print(f"{sum(everything.values())} conformance tests; {sizes}")
    for label, tests in (("missing", missing), ("in several shards", repeated), ("extra", extra)):
        for test in tests:
            print(f"{label}: {test}", file=sys.stderr)
    if missing or repeated or extra or not all(shards):
        print(
            "cobox: conformance shards do not cover the suite exactly once; "
            "next: fix tests/conformance/sharding.py",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
