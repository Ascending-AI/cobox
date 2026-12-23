from __future__ import annotations

import fcntl
import sqlite3
import subprocess
import sys
from contextlib import closing

import pytest

from cobox.core import db, install
from cobox.core.db import MIGRATIONS, Database, Migration, migrate
from cobox.core.ledger import Ledger
from cobox.fixtures.receipts import ReceiptStore


def extend_ledger(database, minimum):
    with database.transaction() as connection:
        connection.execute(
            "UPDATE schema_compatibility SET minimum_reader_version=? WHERE id=1", (minimum,)
        )
        connection.execute(f"PRAGMA user_version = {len(MIGRATIONS) + 1}")


def test_compatible_extension_keeps_ledger_readers_and_writers_working(ledger):
    ledger.register_deployment("sample", "/work", "owner")
    lease = ledger.create_lease("sample", "owner", "1h")
    extend_ledger(ledger.database, len(MIGRATIONS))
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO fixture(id, corpus, identity, state, created_at) "
            "VALUES ('fixture', 'corpus', 'identity', 'ready', 'now')"
        )
        for table in ("deployment", "lease", "job", "event", "fixture", "fixture_receipt"):
            connection.execute(f"ALTER TABLE {table} ADD COLUMN extension TEXT")
    older = Ledger(Database(ledger.database.path))
    assert older.get_deployment("sample").owner == "owner"
    assert older.get_lease(lease.id).deployment_instance == "sample"
    assert older.list_events()
    older.register_deployment("another", "/other", "owner")
    assert older.get_deployment("another").instance == "another"
    receipt = ReceiptStore(older.database).put("fixture", "tree", "identity", "ok", {})
    assert receipt.fixture_id == "fixture"


def test_compatibility_declarations_name_an_earlier_or_own_schema():
    for index, migration in enumerate(MIGRATIONS, start=1):
        assert 1 <= migration.minimum_reader_version <= index


def test_incompatible_extension_names_versions_and_remedy(ledger):
    extend_ledger(ledger.database, len(MIGRATIONS) + 1)
    with pytest.raises(RuntimeError) as error:
        Database(ledger.database.path)
    assert f"ledger schema {len(MIGRATIONS) + 1}" in str(error.value)
    assert f"this binary knows schema {len(MIGRATIONS)}" in str(error.value)
    assert "cobox install" in str(error.value)


def test_extension_without_compatibility_record_fails_closed(ledger):
    with ledger.database.transaction() as connection:
        connection.execute("DROP TABLE schema_compatibility")
        connection.execute(f"PRAGMA user_version = {len(MIGRATIONS) + 1}")
    with pytest.raises(RuntimeError, match="requires a binary knowing schema"):
        Database(ledger.database.path)


@pytest.mark.parametrize("existing", [False, True])
def test_open_does_not_create_or_migrate_ledger(tmp_path, existing):
    path = tmp_path / "state" / "cobox.db"
    if existing:
        path.parent.mkdir()
        with closing(sqlite3.connect(path)) as connection:
            connection.execute("PRAGMA user_version=0")
    with pytest.raises(RuntimeError, match="cobox install.*cobox serve"):
        Database(path)
    assert path.exists() == existing
    if existing:
        with closing(sqlite3.connect(path)) as connection:
            assert connection.execute("PRAGMA user_version").fetchone()[0] == 0
            assert connection.execute("SELECT name FROM sqlite_master").fetchall() == []
    assert not path.with_name(path.name + ".migrate.lock").exists()


def test_existing_database_object_rechecks_compatibility_on_connect(ledger):
    extend_ledger(ledger.database, len(MIGRATIONS) + 1)
    with pytest.raises(RuntimeError, match="requires a binary knowing schema"):
        ledger.list_deployments()


@pytest.mark.parametrize("fail_at_version", [False, True])
def test_failed_migration_rolls_back_ddl_data_version_and_compatibility(
    ledger, monkeypatch, fail_at_version
):
    previous = len(MIGRATIONS)
    with ledger.database.transaction() as connection:
        minimum = connection.execute("SELECT * FROM schema_compatibility").fetchall()
    sql = "CREATE TABLE probe (id INTEGER); INSERT INTO probe VALUES (1);"
    if not fail_at_version:
        sql += " INSERT INTO missing VALUES (1);"
    monkeypatch.setattr(db, "MIGRATIONS", [*MIGRATIONS, Migration(previous + 1, sql)])
    if fail_at_version:
        connect = sqlite3.connect

        def refuse_version(*args, **kwargs):
            connection = connect(*args, **kwargs)
            connection.set_authorizer(
                lambda action, name, value, *_: (
                    sqlite3.SQLITE_DENY
                    if action == sqlite3.SQLITE_PRAGMA
                    and name == "user_version"
                    and value is not None
                    else sqlite3.SQLITE_OK
                )
            )
            return connection

        monkeypatch.setattr(db.sqlite3, "connect", refuse_version)
    with pytest.raises(sqlite3.DatabaseError):
        migrate(ledger.database.path)
    with closing(sqlite3.connect(ledger.database.path)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == previous
        assert (
            connection.execute("SELECT name FROM sqlite_master WHERE name='probe'").fetchall() == []
        )
        assert connection.execute("SELECT * FROM schema_compatibility").fetchall() == [
            tuple(row) for row in minimum
        ]


def test_concurrent_migrators_serialize_and_apply_once(ledger):
    path = ledger.database.path.resolve()
    source = f"""
from cobox.core import db
print('ready', flush=True)
sql = 'CREATE TABLE applied_once (id INTEGER); INSERT INTO applied_once VALUES (1);'
db.MIGRATIONS.append(db.Migration(len(db.MIGRATIONS), sql))
db.migrate({str(path)!r})
print('done', flush=True)
"""
    # Both processes arrive while another lock holder owns the migration gate.
    with path.with_name(path.name + ".migrate.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        children = [
            subprocess.Popen([sys.executable, "-c", source], stdout=subprocess.PIPE, text=True)
            for _ in range(2)
        ]
        try:
            for child in children:
                assert child.stdout.readline().strip() == "ready"
            fcntl.flock(lock, fcntl.LOCK_UN)
            for child in children:
                output, _ = child.communicate(timeout=20)
                assert child.returncode == 0
                assert output.strip() == "done"
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                child.wait()
    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("SELECT * FROM applied_once").fetchall() == [(1,)]
        assert connection.execute("PRAGMA user_version").fetchone()[0] == len(MIGRATIONS) + 1


def test_compatibility_floor_cannot_decrease(ledger, monkeypatch):
    previous = len(MIGRATIONS)
    monkeypatch.setattr(
        db,
        "MIGRATIONS",
        [
            *MIGRATIONS,
            Migration(previous + 1, "CREATE TABLE incompatible (id INTEGER);"),
            Migration(1, "CREATE TABLE additive (id INTEGER);"),
        ],
    )
    migrate(ledger.database.path)
    with closing(sqlite3.connect(ledger.database.path)) as connection:
        assert (
            connection.execute(
                "SELECT minimum_reader_version FROM schema_compatibility"
            ).fetchone()[0]
            == previous + 1
        )
    monkeypatch.setattr(db, "MIGRATIONS", MIGRATIONS)
    with pytest.raises(RuntimeError, match="requires a binary knowing schema"):
        Database(ledger.database.path)


def test_install_migrates_before_starting_units(config, tmp_path, monkeypatch):
    monkeypatch.setattr(install, "load_config", lambda: config)
    monkeypatch.setattr(install, "unit_dir", lambda: tmp_path / "units")
    calls = []

    def systemctl(*args):
        Database(config.database_path)
        calls.append(args)

    monkeypatch.setattr(install, "_systemctl", systemctl)
    install.install()
    assert calls


def test_cli_worker_refuses_old_ledger_without_migrating(config, monkeypatch):
    from cobox import cli
    from cobox.hangar import deploy

    config.database_path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(config.database_path)) as connection:
        connection.execute("PRAGMA user_version=0")
    monkeypatch.setattr(deploy, "load_config", lambda: config)
    with pytest.raises(RuntimeError, match="cobox install.*cobox serve"):
        cli.main(["_deploy", "{}"])
    with closing(sqlite3.connect(config.database_path)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 0
        assert connection.execute("SELECT name FROM sqlite_master").fetchall() == []
    assert not config.database_path.with_name("cobox.db.migrate.lock").exists()


def test_v1_initial_schema_constraints_triggers_and_compatibility(tmp_path):
    path = tmp_path / "initial.db"
    migrate(path)
    current = Ledger(Database(path))
    current.create_cobox_deployment(
        "ctr", "/ctr-checkout", "owner", revision="rev", unit_name="u2", runtime="container"
    )
    assert current.get_deployment("ctr").runtime == "container"
    with pytest.raises(sqlite3.IntegrityError), current.database.transaction() as conn:
        conn.execute(
            "INSERT INTO deployment(instance,namespace,release,checkout_path,kind,state,"
            "owner,app_host,base_url,created_at,runtime) "
            "VALUES ('bad','','','','cobox','starting','owner','','','now','vm')"
        )
    with current.database.transaction() as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 1
        assert (
            conn.execute(
                "SELECT minimum_reader_version FROM schema_compatibility WHERE id=1"
            ).fetchone()[0]
            == 1
        )
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert not conn.execute("PRAGMA foreign_key_check").fetchall()
        triggers = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='deployment'"
            )
        }
        assert {
            "deployment_clear_event_dedup_on_insert",
            "deployment_clear_event_dedup_on_gone",
            "deployment_clear_event_dedup_on_delete",
            "deployment_clear_readiness_on_gone",
            "deployment_degrade_clock",
            "deployment_clear_supervisor_observation",
            "port_release_on_gone",
            "port_release_on_delete",
        }.issubset(triggers)
