"""Generate and validate a schema-1 `release.json` manifest for GitHub Releases."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tomllib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MIGRATIONS_DIR = ROOT / "src" / "cobox" / "migrations"


def read_ledger_compatibility(migrations_dir: Path = DEFAULT_MIGRATIONS_DIR) -> tuple[int, int]:
    """Return `(ledger_schema, minimum_reader_version)` from packaged migrations + compat.toml."""
    compat_path = migrations_dir / "compat.toml"
    compat = tomllib.loads(compat_path.read_text(encoding="utf-8"))
    sql_files = sorted(migrations_dir.glob("[0-9][0-9][0-9][0-9]_*.sql"))
    if not sql_files:
        raise ValueError(f"no migration SQL files found in {migrations_dir}")
    expected_ids = [f"{index:04}" for index in range(1, len(sql_files) + 1)]
    actual_ids = [path.name.split("_", 1)[0] for path in sql_files]
    if actual_ids != expected_ids:
        raise ValueError(
            f"migration numbering gap or mismatch in {migrations_dir}: "
            f"expected {expected_ids[-1]}, got {actual_ids}"
        )
    floors: list[int] = []
    for step_id in expected_ids:
        entry = compat.get(step_id)
        if not isinstance(entry, dict) or type(entry.get("minimum_reader_version")) is not int:
            raise ValueError(
                f"missing integer minimum_reader_version for [{step_id}] in {compat_path}"
            )
        floors.append(entry["minimum_reader_version"])
    return len(sql_files), max(floors)


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build_manifest(
    *,
    version: str,
    commit: str,
    repository: str,
    requirements_path: Path,
    wheel_path: Path | None = None,
    migrations_dir: Path = DEFAULT_MIGRATIONS_DIR,
    published_at: str | None = None,
    urgent: bool = False,
    base_url: str | None = None,
    tag: str | None = None,
) -> dict[str, Any]:
    """Build and self-validate a schema-1 `release.json` dictionary."""
    ledger_schema, minimum_reader_version = read_ledger_compatibility(migrations_dir)
    release_tag = tag or f"v{version}"
    origin = (base_url or f"https://github.com/{repository}").rstrip("/")
    requirements_url = f"{origin}/releases/download/{release_tag}/{requirements_path.name}"
    published = published_at or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    payload: dict[str, Any] = {
        "schema": 1,
        "version": version,
        "commit": commit,
        "published_at": published,
        "urgent": bool(urgent),
        "ledger_schema": ledger_schema,
        "minimum_reader_version": minimum_reader_version,
        "requirements_url": requirements_url,
        "requirements_sha256": sha256_file(requirements_path),
    }
    if wheel_path is not None:
        payload["wheel_url"] = f"{origin}/releases/download/{release_tag}/{wheel_path.name}"
        payload["wheel_sha256"] = sha256_file(wheel_path)

    # Validate using the production parser so CI cannot emit an unreadable manifest.
    sys.path.insert(0, str(ROOT / "src"))
    from cobox.core.release_signing import parse_release_manifest

    encoded = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    parse_release_manifest(encoded, allowed_base_url=base_url)
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build a verified cobox release.json manifest.")
    parser.add_argument("--version", required=True, help="SemVer release version (e.g. 0.1.0)")
    parser.add_argument("--commit", required=True, help="40-character lowercase git commit SHA")
    parser.add_argument("--repository", default="Ascending-AI/cobox", help="GitHub owner/repo")
    parser.add_argument("--tag", help="Release tag name (defaults to v<version>)")
    parser.add_argument("--requirements", type=Path, required=True, help="Path to requirements.txt")
    parser.add_argument("--wheel", type=Path, help="Optional path to built .whl file")
    parser.add_argument(
        "--migrations-dir",
        type=Path,
        default=DEFAULT_MIGRATIONS_DIR,
        help="Path to cobox migrations directory containing compat.toml",
    )
    parser.add_argument("--published-at", help="ISO-8601 UTC timestamp (default: now)")
    parser.add_argument("--urgent", action="store_true", help="Mark release urgent (bypasses soak)")
    parser.add_argument("--base-url", help="Override release asset base URL (for mirrors/tests)")
    parser.add_argument("--output", type=Path, required=True, help="Output path for release.json")
    args = parser.parse_args(argv)

    manifest = build_manifest(
        version=args.version,
        commit=args.commit,
        repository=args.repository,
        requirements_path=args.requirements,
        wheel_path=args.wheel,
        migrations_dir=args.migrations_dir,
        published_at=args.published_at,
        urgent=args.urgent,
        base_url=args.base_url,
        tag=args.tag,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
