from __future__ import annotations

import fcntl
import re
import sqlite3
import tomllib
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path

BUSY_TIMEOUT_SECONDS = 10


@dataclass(frozen=True)
class Migration:
    minimum_reader_version: int
    sql: str


def _load_migrations(directory: Traversable) -> list[Migration]:
    steps = []
    for path in sorted(directory.iterdir(), key=lambda path: path.name):
        if not path.name.endswith(".sql"):
            continue
        match = re.fullmatch(r"([0-9]{4})_[a-z0-9_]+\.sql", path.name)
        if not match:
            raise RuntimeError(f"Invalid ledger migration filename: {path.name}")
        steps.append((int(match[1]), path))
    if not steps or [step for step, _ in steps] != list(range(1, len(steps) + 1)):
        raise RuntimeError("Ledger migrations must be numbered consecutively from 0001")

    compatibility = tomllib.loads(directory.joinpath("compat.toml").read_text(encoding="utf-8"))
    expected = {f"{step:04}" for step, _ in steps}
    missing = expected - compatibility.keys()
    unknown = compatibility.keys() - expected
    if missing:
        raise RuntimeError(f"Missing ledger migration entries in compat.toml: {sorted(missing)}")
    if unknown:
        raise RuntimeError(f"Unknown ledger migration keys in compat.toml: {sorted(unknown)}")

    migrations = []
    for step, path in steps:
        declaration = compatibility[f"{step:04}"]
        if not isinstance(declaration, dict) or declaration.keys() != {"minimum_reader_version"}:
            raise RuntimeError(
                f"Ledger migration {step:04} must declare only minimum_reader_version"
            )
        minimum = declaration["minimum_reader_version"]
        if type(minimum) is not int or not 1 <= minimum <= step:
            raise RuntimeError(f"Invalid minimum_reader_version for ledger migration {step:04}")
        migrations.append(Migration(minimum, path.read_text(encoding="utf-8")))
    return migrations


MIGRATIONS = _load_migrations(files("cobox").joinpath("migrations"))


def check_schema(connection: sqlite3.Connection) -> None:
    # Keep the version and compatibility floor in the same read snapshot.
    version = int(connection.execute("PRAGMA user_version").fetchone()[0])
    supported = len(MIGRATIONS)
    if version < supported:
        raise RuntimeError(
            f"cobox ledger schema {version} is older than this binary's schema {supported}; "
            "run `cobox install` or start `cobox serve` to migrate it"
        )
    if version == supported:
        return
    minimum = reader_floor(connection) or version
    if supported < minimum:
        raise RuntimeError(
            f"cobox ledger schema {version} requires a binary knowing schema {minimum}; "
            f"this binary knows schema {supported}. Upgrade cobox and run `cobox install`; "
            "do not downgrade the ledger"
        )


def reader_floor(connection: sqlite3.Connection) -> int | None:
    table = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_compatibility'"
    ).fetchone()
    row = (
        connection.execute(
            "SELECT minimum_reader_version FROM schema_compatibility WHERE id=1"
        ).fetchone()
        if table
        else None
    )
    return int(row[0]) if row else None


def _statements(sql: str) -> Iterator[str]:
    # complete_statement understands quoted semicolons and trigger bodies.
    statement = ""
    for char in sql:
        statement += char
        if char == ";" and sqlite3.complete_statement(statement):
            yield statement
            statement = ""
    if statement.strip():
        yield statement


def migrate(path: Path | str) -> None:
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    # Do not unlink the lock: all contenders must keep using the same inode.
    with path.with_name(path.name + ".migrate.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with closing(sqlite3.connect(path, timeout=BUSY_TIMEOUT_SECONDS)) as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            # Table rebuilds must preserve dependent rows. SQLite only lets us
            # disable FK enforcement outside a transaction; validate before commit.
            connection.execute("PRAGMA foreign_keys = OFF")
            version = int(connection.execute("PRAGMA user_version").fetchone()[0])
            if version > len(MIGRATIONS):
                connection.execute("BEGIN")
                check_schema(connection)
                connection.commit()
                return
            minimum = max(
                (migration.minimum_reader_version for migration in MIGRATIONS[:version]),
                default=0,
            )
            # Compatibility metadata does not change the schema older binaries know.
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.execute(
                    "CREATE TABLE IF NOT EXISTS schema_compatibility ("
                    "id INTEGER PRIMARY KEY CHECK (id=1), "
                    "minimum_reader_version INTEGER NOT NULL)"
                )
                connection.execute(
                    "INSERT OR IGNORE INTO schema_compatibility VALUES (1, ?)", (minimum,)
                )
                minimum = max(
                    minimum,
                    connection.execute(
                        "SELECT minimum_reader_version FROM schema_compatibility WHERE id=1"
                    ).fetchone()[0],
                )
            for index, migration in enumerate(MIGRATIONS[version:], start=version + 1):
                if not 1 <= migration.minimum_reader_version <= index:
                    raise ValueError(f"invalid compatibility declaration for migration {index}")
                minimum = max(minimum, migration.minimum_reader_version)
                with connection:
                    connection.execute("BEGIN IMMEDIATE")
                    for statement in _statements(migration.sql):
                        connection.execute(statement)
                    if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
                        raise RuntimeError(f"cobox migration {index} violates foreign keys")
                    connection.execute(
                        "UPDATE schema_compatibility SET minimum_reader_version=? WHERE id=1",
                        (minimum,),
                    )
                    connection.execute(f"PRAGMA user_version = {index}")


class Database:
    def __init__(self, path: Path | str):
        self.path = Path(path)
        with closing(self.connect()):
            pass

    def connect(self, *, timeout: float = BUSY_TIMEOUT_SECONDS) -> sqlite3.Connection:
        # Ordinary openers must not even create an empty ledger.
        try:
            connection = sqlite3.connect(
                self.path.resolve().as_uri() + "?mode=rw", uri=True, timeout=timeout
            )
        except sqlite3.OperationalError:
            if not self.path.exists():
                raise RuntimeError(
                    f"cobox ledger {self.path} is missing; "
                    "run `cobox install` or start `cobox serve` to create and migrate it"
                ) from None
            raise
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute(f"PRAGMA busy_timeout = {int(timeout * 1000)}")
            connection.execute("BEGIN")
            check_schema(connection)
            connection.commit()
        except BaseException:
            connection.close()
            raise
        return connection

    @contextmanager
    def transaction(self, *, timeout: float = BUSY_TIMEOUT_SECONDS) -> Iterator[sqlite3.Connection]:
        connection = self.connect(timeout=timeout)
        try:
            with connection:
                yield connection
        finally:
            connection.close()
