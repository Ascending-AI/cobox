from __future__ import annotations

import json
from pathlib import Path

import pytest

from cobox.core.db import MIGRATIONS, Migration, _load_migrations


def _assert_migration_snapshot(migrations: list[Migration]) -> None:
    snapshot = Path(__file__).parent / "fixtures" / "ledger_migrations.json"
    expected = json.loads(snapshot.read_text())
    assert [[m.minimum_reader_version, m.sql] for m in migrations][: len(expected)] == expected


def test_migrations_match_original_sql_and_reader_versions() -> None:
    _assert_migration_snapshot(MIGRATIONS)


def test_migration_snapshot_allows_appended_step() -> None:
    _assert_migration_snapshot(
        [*MIGRATIONS, Migration(len(MIGRATIONS) + 1, "CREATE TABLE appended_step(value TEXT);")]
    )


def test_migration_snapshot_rejects_edited_or_removed_step() -> None:
    with pytest.raises(AssertionError):
        _assert_migration_snapshot(
            [Migration(1, "CREATE TABLE changed(value TEXT);"), *MIGRATIONS[1:]]
        )
    with pytest.raises(AssertionError):
        _assert_migration_snapshot(MIGRATIONS[:-1])


@pytest.mark.parametrize(
    "numbers", [[], [2], [1, 3], [1, 1]], ids=["empty", "start", "gap", "duplicate"]
)
def test_migrations_reject_numbering_gaps(tmp_path, numbers) -> None:
    for index, number in enumerate(numbers):
        (tmp_path / f"{number:04}_step_{index}.sql").write_text("SELECT 1;")
    with pytest.raises(RuntimeError, match="numbered consecutively from 0001"):
        _load_migrations(tmp_path)


def test_migrations_require_compatibility_entry(tmp_path) -> None:
    (tmp_path / "0001_initial.sql").write_text("SELECT 1;")
    (tmp_path / "compat.toml").write_text("")
    with pytest.raises(RuntimeError, match="Missing ledger migration entries.*0001"):
        _load_migrations(tmp_path)


@pytest.mark.parametrize(
    ("compatibility", "message"),
    [
        (
            "unknown = 1\n[0001]\nminimum_reader_version = 1\n",
            "Unknown ledger migration keys.*unknown",
        ),
        (
            "[0001]\nminimum_reader_version = 1\n[0002]\nminimum_reader_version = 1\n",
            "Unknown ledger migration keys.*0002",
        ),
        (
            "[0001]\nminimum_reader_version = 1\nunknown = 1\n",
            "must declare only minimum_reader_version",
        ),
    ],
    ids=["unknown-key", "unknown-step", "unknown-declaration-key"],
)
def test_migrations_reject_unknown_compatibility_keys(tmp_path, compatibility, message) -> None:
    (tmp_path / "0001_initial.sql").write_text("SELECT 1;")
    (tmp_path / "compat.toml").write_text(compatibility)
    with pytest.raises(RuntimeError, match=message):
        _load_migrations(tmp_path)


@pytest.mark.parametrize("declaration", ["0", "2", "true", '"1"'])
def test_migrations_reject_invalid_reader_version(tmp_path, declaration) -> None:
    (tmp_path / "0001_initial.sql").write_text("SELECT 1;")
    (tmp_path / "compat.toml").write_text(f"[0001]\nminimum_reader_version = {declaration}\n")
    with pytest.raises(RuntimeError, match="Invalid minimum_reader_version"):
        _load_migrations(tmp_path)


def test_migrations_reject_missing_reader_version(tmp_path) -> None:
    (tmp_path / "0001_initial.sql").write_text("SELECT 1;")
    (tmp_path / "compat.toml").write_text("[0001]\n")
    with pytest.raises(RuntimeError, match="must declare only minimum_reader_version"):
        _load_migrations(tmp_path)
