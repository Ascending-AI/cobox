"""Ledger v1 schema compatibility, pending fixture uniqueness, and gone-instance reuse."""

from cobox.core import db
from cobox.core.ledger import Ledger


def test_pending_build_uniqueness_requires_identity_revision_scope_and_inputs(ledger):
    import sqlite3

    import pytest

    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO fixture(id, corpus, identity, source_rev, state, created_at, inputs) "
            "VALUES ('first', 'corpus', 'fake:content', 'old', 'building', 'now', 'opaque:inputs')"
        )
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "INSERT INTO fixture(id, corpus, identity, source_rev, state, created_at, inputs) "
                "VALUES ('second', 'corpus', 'fake:content', 'new', 'building', 'now', "
                "'opaque:inputs')"
            )
        for fixture_id, identity, revision, inputs in (
            ("other-identity", "other:producer", "new", "opaque:inputs"),
            ("other-inputs", "fake:content", "new", "opaque:different"),
            ("unknown-old", "unknown:adapter failed", "old", "opaque:inputs"),
            ("unknown-new", "unknown:adapter failed", "new", "opaque:inputs"),
            ("legacy-old", "legacy", "old", "opaque:inputs"),
            ("legacy-new", "legacy", "new", "opaque:inputs"),
            ("null-old", "fake:content", "old", None),
            ("null-new", "fake:content", "new", None),
        ):
            connection.execute(
                "INSERT INTO fixture(id, corpus, identity, source_rev, state, created_at, inputs) "
                "VALUES (?, 'corpus', ?, ?, 'building', 'now', ?)",
                (fixture_id, identity, revision, inputs),
            )
        for identity in ("unknown:adapter failed", "legacy"):
            with pytest.raises(sqlite3.IntegrityError):
                connection.execute(
                    "INSERT INTO fixture(id, corpus, identity, source_rev, state, "
                    "created_at, inputs) "
                    "VALUES (?, 'corpus', ?, 'new', 'building', 'now', 'opaque:inputs')",
                    ("duplicate-" + identity, identity),
                )


def test_reusing_gone_instance_clears_previous_databases_and_ports(tmp_path):
    path = tmp_path / "ledger.db"
    db.migrate(path)
    database = db.Database(path)
    ledger = Ledger(database)
    with database.transaction() as connection:
        connection.execute(
            """INSERT INTO deployment(instance, namespace, release, checkout_path,
            kind, state, owner, app_host, base_url, product_db, lash_db,
            tilt_port, control_plane_port, created_at)
            VALUES ('old', 'old', 'old', '/old', 'cobox', 'gone', 'owner', 'old.example',
            'http://old.example', '', 'audit', 10401, 10402, 'now')"""
        )
        assert (
            connection.execute(
                "SELECT minimum_reader_version FROM schema_compatibility"
            ).fetchone()[0]
            == 1
        )
        assert not connection.execute("PRAGMA foreign_key_check").fetchall()

    reused = ledger.create_cobox_deployment(
        "old", "/new", "owner", revision="rev2", unit_name="cobox-supervisor-old", app_contract=1
    )
    assert reused.databases == {}
    assert reused.control_plane_port is None
    assert reused.as_dict()["product_db"] is None
    assert reused.as_dict()["lash_db"] is None
    assert reused.as_dict()["control_plane_port"] is None
