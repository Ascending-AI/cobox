from __future__ import annotations

import json
import re
import sqlite3
from datetime import UTC, datetime, timedelta, timezone

import pytest
from app_support import create_managed_deployment

from cobox.core import attempts
from cobox.core.db import MIGRATIONS, Database, migrate
from cobox.core.ledger import Ledger, LedgerError
from cobox.core.models import timestamp
from cobox.fixtures.identity import IngestionIdentity
from cobox.fixtures.manager import FixtureRegistry
from cobox.fixtures.receipts import ReceiptStore


def test_v1_schema_slot_release_and_custom_job_class_and_foreign_keys(tmp_path) -> None:
    path = tmp_path / "cobox.db"
    migrate(path)
    database = Database(path)
    ledger = Ledger(database)
    with database.transaction() as conn:
        conn.execute(
            """
            INSERT INTO deployment(
                instance, namespace, release, checkout_path, checkout_revision, kind, state, owner,
                unit_name, app_host, base_url, created_at
            ) VALUES (
                'sample', 'fake-sample', 'fake-sample', '/work/sample', 'abc123',
                'cobox', 'ready', 'integrator', 'cobox-supervisor-sample', 'app-sample.figs.test',
                'http://app-sample.figs.test', '2026-09-22T10:00:00Z'
            )
            """
        )
        conn.execute(
            """
            INSERT INTO job(
                id, class, owner, argv, env_keys, state, unit_name, created_at, admitted_at,
                started_at, deployment_instance
            ) VALUES (
                'deploy-job', 'build', 'integrator', '["just", "dev"]', '[]', 'running',
                'cobox-supervisor-sample', '2026-09-22T10:00:00Z', '2026-09-22T10:00:01Z',
                '2026-09-22T10:00:01Z', 'sample'
            )
            """
        )
        conn.execute(
            "INSERT INTO job(id, class, owner, argv, env_keys, state, created_at) "
            "VALUES ('custom-job', 'gpu', 'casey', '[]', '[]', 'queued', '2026-09-29T10:00:00Z')"
        )
        indexes = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='job' "
                "AND name NOT LIKE 'sqlite_%'"
            )
        }
        foreign_keys = [
            (row["table"], row["from"], row["on_delete"])
            for row in conn.execute("PRAGMA foreign_key_list(job)")
        ]
        assert conn.execute("PRAGMA user_version").fetchone()[0] == len(MIGRATIONS)
        assert {"job_state_class_idx", "job_slot_holding_idx"} <= indexes
        assert foreign_keys == [("deployment", "deployment_instance", "SET NULL")]
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    assert ledger.release_ready_deployment_slots() == ["deploy-job"]
    assert ledger.get_job("deploy-job").slot_released_at is not None
    assert ledger.get_deployment("sample").configuration_fingerprint is None


def test_failed_reconcile_keeps_known_configuration_fingerprint(ledger: Ledger) -> None:
    deployment = {
        "instance": "sample",
        "namespace": "fake-sample",
        "release": "fake-sample",
        "checkout_path": "/work/sample",
        "app_host": "app-sample.figs.test",
        "base_url": "http://app-sample.figs.test",
        "state": "ready",
        "configuration_fingerprint": "known-hash",
    }
    ledger.adopt_deployment(deployment)
    ledger.adopt_deployment({**deployment, "configuration_fingerprint": None})
    assert ledger.get_deployment("sample").configuration_fingerprint == "known-hash"


def test_fixture_receipt_state_is_derived_from_target_shape(config, ledger: Ledger) -> None:
    identity = IngestionIdentity(
        rev="a" * 40,
        identity="identity-a",
        migrations_tree="tree-a",
    )
    fixture = FixtureRegistry(ledger.database).begin(
        "search-smoke",
        identity,
        config.state_dir / "fixtures/search-smoke-identity-a",
        "fxbuild",
    )
    receipts = ReceiptStore(ledger.database)
    receipts.put(fixture.id, "tree-b", "identity-b", "ok", {})
    receipts.put(fixture.id, "tree-c", "identity-c", "failed", {})

    assert ledger.fixture_receipt_state(fixture.id, "tree-a", "identity-a", "ready") == "native"
    receipts.put(fixture.id, "tree-a", "identity-a", "ok", {"attach_checks": {"status": "passed"}})
    assert ledger.fixture_receipt_state(fixture.id, "tree-a", "identity-a", "ready") == "ok"
    receipts.put(fixture.id, "tree-a", "identity-a", "failed", {"error": "count mismatch"})
    assert ledger.fixture_receipt_state(fixture.id, "tree-a", "identity-a", "ready") == "failed"
    assert ledger.fixture_receipt_state(fixture.id, "tree-b", "identity-b", "ready") == "ok"
    assert ledger.fixture_receipt_state(fixture.id, "tree-c", "identity-c", "ready") == "failed"
    assert ledger.fixture_receipt_state(fixture.id, "tree-d", "identity-d", "ready") == "unverified"
    assert ledger.fixture_receipt_state(fixture.id, "tree-d", "identity-d", "starting") == "pending"


def test_capture_receipt_state_requires_actual_verification(config, ledger: Ledger) -> None:
    fixture = FixtureRegistry(ledger.database).begin(
        "rag-answers",
        IngestionIdentity(rev="a" * 40, identity="capture-id", migrations_tree="tree-a"),
        config.state_dir / "fixtures/capture",
        "protected-demo",
        "capture",
    )
    assert ledger.fixture_receipt_state(fixture.id, "tree-a", "capture-id", "ready") == "unverified"
    ReceiptStore(ledger.database).put(fixture.id, "tree-a", "capture-id", "failed", {})
    assert ledger.fixture_receipt_state(fixture.id, "tree-a", "capture-id", "ready") == "failed"


def test_job_reader_ignores_unknown_columns(ledger: Ledger) -> None:
    job = ledger.create_job(
        "future-job",
        "other",
        "casey",
        ["true"],
        cwd=None,
        env_keys=[],
        unit_name="cobox-job-future",
        log_path="/tmp/future.log",
        deployment_instance=None,
        detach=False,
    )
    with ledger.database.transaction() as connection:
        connection.execute("ALTER TABLE job ADD COLUMN future_column TEXT")
        connection.execute("UPDATE job SET future_column='new-data' WHERE id=?", (job.id,))

    assert ledger.get_job(job.id).id == job.id


def test_release_job_slot_rejects_non_deploy_jobs(ledger: Ledger) -> None:
    create_managed_deployment(
        ledger,
        "sample",
        "/work/sample",
        "integrator",
        revision="abc123",
        branch="main",
        unit_name="cobox-tilt-sample",
        databases={"product": "product_sample", "lash": "lash_sample"},
        fork_created=False,
    )

    def create(job_id: str, job_class: str, unit_name: str, deployment: str | None):
        return ledger.create_job(
            job_id,
            job_class,
            "integrator",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name=unit_name,
            log_path=f"/tmp/{job_id}.log",
            deployment_instance=deployment,
            detach=True,
        )

    queued = create("queued", "build", "cobox-tilt-sample", "sample")
    wrong_class = create("wrong-class", "other", "cobox-tilt-sample", "sample")
    wrong_unit = create("wrong-unit", "build", "cobox-job-unrelated", "sample")
    no_deployment = create("no-deployment", "build", "cobox-job-build", None)
    valid = create("valid", "build", "cobox-tilt-sample", "sample")
    for job in (wrong_class, wrong_unit, no_deployment, valid):
        ledger.mark_job_running(job.id)

    with pytest.raises(LedgerError, match="does not exist"):
        ledger.release_job_slot("missing")
    for job in (queued, wrong_class, wrong_unit, no_deployment):
        with pytest.raises(LedgerError, match="not a running deployment build"):
            ledger.release_job_slot(job.id)

    released = ledger.release_job_slot(valid.id)
    assert released.slot_released_at is not None
    assert ledger.release_job_slot(valid.id).slot_released_at == released.slot_released_at


def test_ready_deployment_releases_only_its_deploy_unit(ledger: Ledger) -> None:
    create_managed_deployment(
        ledger,
        "sample",
        "/work/sample",
        "integrator",
        revision="abc123",
        branch="main",
        unit_name="cobox-tilt-sample",
        databases={"product": "product_sample", "lash": "lash_sample"},
        fork_created=False,
    )
    ledger.set_deployment_state("sample", "ready")
    job = ledger.create_job(
        "unrelated-build",
        "build",
        "integrator",
        ["just", "check"],
        cwd=None,
        env_keys=[],
        unit_name="cobox-job-unrelated",
        log_path="/tmp/unrelated-build.log",
        deployment_instance="sample",
        detach=True,
    )
    ledger.mark_job_running(job.id)

    assert ledger.release_ready_deployment_slots() == []
    assert ledger.get_job(job.id).slot_released_at is None


def test_lease_expiry_heartbeat_release_and_event_log(ledger: Ledger) -> None:
    ledger.register_deployment("sample", "/work/sample", "casey", supervisor_port=10401)
    start = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)
    lease = ledger.create_lease("sample", "casey", "1m", "test", now=start)
    assert lease.as_dict(start)["status"] == "active"

    heartbeat = ledger.heartbeat_lease(lease.id, now=start + timedelta(seconds=30))
    assert heartbeat.heartbeat_at == "2026-01-02T12:00:30.000000Z"
    assert heartbeat.expires_at == "2026-01-02T12:01:30.000000Z"
    assert heartbeat.ttl_seconds == 60

    heartbeat = ledger.heartbeat_lease(lease.id, ttl="2m", now=start + timedelta(seconds=45))
    assert heartbeat.expires_at == "2026-01-02T12:02:45.000000Z"
    assert heartbeat.ttl_seconds == 120

    assert ledger.expire_leases(now=start + timedelta(seconds=166)) == [lease.id]
    assert ledger.get_lease(lease.id).as_dict(start + timedelta(seconds=166))["status"] == "expired"
    with pytest.raises(LedgerError, match=r"lease expired at 2026-01-02T12:02:45\.000000Z"):
        ledger.heartbeat_lease(lease.id, now=start + timedelta(seconds=166))
    assert ledger.expire_leases(now=start + timedelta(seconds=167)) == []

    released = ledger.release_lease(lease.id, now=start + timedelta(seconds=168))
    assert released.as_dict(start + timedelta(seconds=168))["status"] == "released"
    with pytest.raises(LedgerError, match=r"lease released at 2026-01-02T12:02:48\.000000Z"):
        ledger.heartbeat_lease(lease.id, now=start + timedelta(seconds=169))
    kinds = [event.kind for event in ledger.list_events(20)]
    assert kinds.count("lease.expired") == 1
    assert {"deployment.registered", "lease.created", "lease.heartbeat", "lease.released"} <= set(
        kinds
    )


def test_forget_is_limited_to_stale_registered_rows(ledger: Ledger) -> None:
    ledger.register_deployment("stale", "/work/stale", "casey")
    lease = ledger.create_lease("stale", "casey", "1m")
    with pytest.raises(LedgerError, match="active leases"):
        ledger.forget_deployment("stale", namespace_live=False)
    ledger.release_lease(lease.id)
    with pytest.raises(LedgerError, match="live namespace"):
        ledger.forget_deployment("stale", namespace_live=True)
    ledger.forget_deployment("stale", namespace_live=False)
    with pytest.raises(LedgerError, match="does not exist"):
        ledger.get_deployment("stale")


def test_adoption_preserves_registered_kind_and_owner(ledger: Ledger) -> None:
    ledger.register_deployment("sample", "/work/sample", "casey")
    ledger.adopt_deployment(
        {
            "instance": "sample",
            "namespace": "fake-sample",
            "release": "fake-sample",
            "checkout_path": "/work/sample",
            "state": "ready",
            "protected": False,
            "tilt_port": 10500,
            "control_plane_port": 13500,
            "tilt_pid": 42,
            "app_host": "app-sample.figs.test",
            "base_url": "http://app-sample.figs.test",
        }
    )
    deployment = ledger.get_deployment("sample")
    assert deployment.kind == "registered"
    assert deployment.owner == "casey"
    assert deployment.state == "ready"
    assert deployment.supervisor_pid == 42


def test_discovery_does_not_mark_cobox_build_degraded_before_timeout(ledger: Ledger) -> None:
    create_managed_deployment(
        ledger,
        "sample",
        "/work/sample",
        "casey",
        revision="abc123",
        branch="topic",
        unit_name="cobox-tilt-sample",
        databases={"product": "product_sample", "lash": "lash_sample"},
        fork_created=True,
    )
    common = {
        "instance": "sample",
        "namespace": "fake-sample",
        "release": "fake-sample",
        "checkout_path": "/work/sample",
        "app_host": "app-sample.figs.test",
        "base_url": "http://app-sample.figs.test",
    }
    ledger.adopt_deployment({**common, "state": "degraded", "notes": "pods are starting"})
    assert ledger.get_deployment("sample").state == "starting"

    ledger.set_deployment_state("sample", "degraded", notes="readiness timed out")
    ledger.adopt_deployment({**common, "state": "starting", "notes": "no deployments yet"})
    assert ledger.get_deployment("sample").state == "degraded"

    ledger.adopt_deployment({**common, "state": "ready"})
    assert ledger.get_deployment("sample").state == "ready"

    assert ledger.mark_missing_gone({"sample"}) == []
    assert ledger.get_deployment("sample").state == "ready"


@pytest.mark.parametrize("kind", ["cobox", "registered", "adopted"])
def test_missing_namespace_marks_observed_deployment_gone(ledger: Ledger, kind: str) -> None:
    ledger.adopt_deployment(
        {
            "instance": "sample",
            "namespace": "fake-sample",
            "release": "fake-sample",
            "checkout_path": "/work/sample",
            "app_host": "app-sample.figs.test",
            "base_url": "http://app-sample.figs.test",
            "state": "ready",
            "tilt_pid": 42,
        }
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET kind=? WHERE instance='sample'", (kind,))
    leases = [ledger.create_lease("sample", owner, "1h") for owner in ("casey", "sam")]

    assert ledger.mark_missing_gone(set()) == []
    assert ledger.mark_missing_gone(set()) == []
    deployment = ledger.get_deployment("sample")
    assert deployment.state == "ready"
    assert deployment.supervisor_pid == 42
    for lease in leases:
        assert ledger.get_lease(lease.id).released_at is None
    assert not [event for event in ledger.list_events() if event.kind == "deployment.gone"]


def test_missing_namespace_preserves_unseen_startup_and_live_cobox_deployment(
    ledger: Ledger,
) -> None:
    for instance in ("starting", "ready", "live"):
        create_managed_deployment(
            ledger,
            instance,
            f"/work/{instance}",
            "casey",
            revision="abc",
            unit_name=f"tilt-{instance}",
        )
    ledger.set_deployment_state("ready", "ready")
    ledger.set_deployment_state("live", "ready")
    lease = ledger.create_lease("live", "casey", "1h")
    ledger.register_deployment("registered", "/work/registered", "casey")

    assert ledger.mark_missing_gone({"live"}) == ["ready"]
    assert ledger.get_deployment("ready").last_seen_at is None
    assert ledger.get_deployment("starting").state == "starting"
    assert ledger.get_deployment("registered").state == "unknown"
    assert ledger.get_deployment("live").state == "ready"
    assert ledger.get_lease(lease.id).released_at is None


@pytest.mark.parametrize("job_state", ["queued", "running"])
def test_missing_namespace_degrades_cobox_deployment_whose_deploy_unit_runs(
    ledger: Ledger, job_state: str
) -> None:
    for instance in ("ready", "starting"):
        create_managed_deployment(
            ledger,
            instance,
            f"/work/{instance}",
            "casey",
            revision="abc",
            unit_name=f"tilt-{instance}",
        )
        job = ledger.create_job(
            f"deploy-{instance}",
            "build",
            "casey",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name=f"tilt-{instance}",
            log_path="/tmp/fake-job.log",
            deployment_instance=instance,
            detach=True,
        )
        if job_state == "running":
            ledger.mark_job_running(job.id)
    ledger.set_deployment_state("ready", "ready")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET last_seen_at=created_at WHERE instance='starting'"
        )
    lease = ledger.create_lease("ready", "casey", "1h")

    assert ledger.mark_missing_gone(set()) == []
    assert ledger.mark_missing_gone(set()) == []
    assert ledger.get_deployment("ready").state == "degraded"
    assert ledger.get_deployment("starting").state == "starting"
    assert ledger.get_lease(lease.id).released_at is None
    events = [event for event in ledger.list_events() if event.kind == "deployment.degraded"]
    assert [event.subject for event in events] == ["ready"]


def test_v1_deployment_constraints_and_cascades(tmp_path):
    path = tmp_path / "legacy.db"
    migrate(path)
    database = Database(path)
    with database.transaction() as connection:
        for state in ("ready", "retained", "degraded"):
            connection.execute(
                """
                INSERT INTO deployment(instance, namespace, release, checkout_path, kind, state,
                    owner, app_host, base_url, created_at, retained_fixture_id, expires_at,
                    unit_name, deploy_unit_name, fixture_id, configuration_fingerprint)
                VALUES (?, ?, ?, '/checkout', 'cobox', ?, 'casey', 'app', 'http://app',
                    '2026-09-01T00:00:00Z', 'fixture', '2026-10-02T00:00:00Z',
                    'tilt-unit', 'deploy-unit', 'fixture', 'config')
                """,
                (state, f"appa-{state}", f"appa-{state}", state),
            )
        connection.execute(
            """INSERT INTO lease(
                   id, deployment_instance, owner, created_at, expires_at, heartbeat_at
               ) VALUES ('lease', 'ready', 'casey', 'now', 'later', 'now')"""
        )
        connection.execute(
            """INSERT INTO job(
                   id, class, owner, argv, env_keys, state, created_at, deployment_instance
               ) VALUES ('job', 'build', 'casey', '[]', '[]', 'running', 'now', 'ready')"""
        )
        connection.execute(
            """INSERT INTO fixture(id, corpus, identity, state, created_at)
               VALUES ('fixture', 'corpus', 'identity', 'ready', 'now')"""
        )
        connection.execute(
            """INSERT INTO deployment_prepared_state(
                   deployment_instance, suite_id, materialization_id,
                   recipe, state_path, revision, prepared_at, verified_at
               ) VALUES (
                   'ready', 'suite', 'materialization', 'recipe', '/state', 'rev', 'now', 'now'
               )"""
        )
        connection.execute(
            """INSERT INTO fixture_build_deployment(deployment_instance, fixture_id, job_id)
               VALUES ('ready', 'fixture', 'job')"""
        )
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert all(
            row["tilt_attached"] == 1
            for row in connection.execute("SELECT tilt_attached FROM deployment")
        )
        connection.execute("UPDATE deployment SET state='paused' WHERE instance='ready'")
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("UPDATE deployment SET state='invalid' WHERE instance='ready'")
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("UPDATE deployment SET tilt_attached=2 WHERE instance='ready'")
        connection.execute("DELETE FROM deployment WHERE instance='ready'")
        assert connection.execute("SELECT * FROM lease").fetchall() == []
        assert connection.execute("SELECT * FROM deployment_prepared_state").fetchall() == []
        assert connection.execute("SELECT * FROM fixture_build_deployment").fetchall() == []
        assert connection.execute("SELECT deployment_instance FROM job").fetchone()[0] is None


def test_tilt_attachment_is_independent_of_state(ledger, tmp_path):
    create_managed_deployment(
        ledger,
        "sample",
        str(tmp_path),
        "casey",
        revision="rev",
        unit_name="tilt-unit",
        deploy_unit_name="deploy-unit",
    )
    ledger.set_deployment_state("sample", "ready")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET tilt_pid=42, tilt_port=10444")
    detached = ledger.set_supervisor_attachment("sample", False)
    assert detached.state == "ready"
    assert detached.supervisor_attached is False
    assert detached.supervisor_pid is None
    assert detached.supervisor_port is None
    assert detached.unit_name is None
    assert detached.deploy_unit_name is None
    paused = ledger.set_deployment_state("sample", "paused")
    assert paused.supervisor_attached is False
    assert paused.state == "paused"
    assert ledger.set_deployment_state("sample", "ready").supervisor_attached is False
    assert ledger.set_supervisor_attachment("sample", True).state == "ready"
    ledger.set_supervisor_attachment("sample", False)
    ledger.set_deployment_state("sample", "gone")
    recreated = create_managed_deployment(
        ledger,
        "sample",
        str(tmp_path),
        "casey",
        revision="new-rev",
        unit_name="new-tilt",
    )
    assert recreated.supervisor_attached is True
    assert recreated.unit_name == "new-tilt"
    with pytest.raises(LedgerError, match="does not exist"):
        ledger.set_supervisor_attachment("absent", False)


def test_stale_tiltless_observation_cannot_degrade_detached_deployment(ledger, tmp_path):
    create_managed_deployment(
        ledger,
        "sample",
        str(tmp_path),
        "casey",
        revision="rev",
        unit_name="tilt-unit",
    )
    ledger.set_deployment_state("sample", "ready")
    ledger.set_supervisor_attachment("sample", False)
    from cobox.core.supervisor import observe

    observe(ledger, ledger.get_deployment("sample"))
    assert ledger.get_deployment("sample").state == "ready"


@pytest.mark.parametrize("job_state", ["launching", "running"])
def test_active_deploy_unit_blocks_tiltless_degrade(ledger, tmp_path, job_state):
    create_managed_deployment(
        ledger, "sample", str(tmp_path), "casey", revision="rev", unit_name="tilt-unit"
    )
    ledger.set_deployment_state("sample", "ready")
    ledger.create_job(
        "deploy",
        "build",
        "casey",
        ["true"],
        cwd=None,
        env_keys=[],
        unit_name="tilt-unit",
        log_path=str(tmp_path / "deploy.log"),
        deployment_instance="sample",
        detach=True,
    )
    ledger.mark_job_launching("deploy")
    if job_state == "running":
        ledger.mark_job_running("deploy")
    from cobox.core.supervisor import observe

    observe(ledger, ledger.get_deployment("sample"))
    assert ledger.get_deployment("sample").state == "ready"


def test_gone_detached_deployment_is_readopted_as_attached(ledger, tmp_path):
    create_managed_deployment(
        ledger, "sample", str(tmp_path), "casey", revision="rev", unit_name="tilt-unit"
    )
    ledger.set_deployment_state("sample", "ready")
    ledger.set_supervisor_attachment("sample", False)
    ledger.mark_missing_gone(set())
    assert ledger.get_deployment("sample").state == "gone"
    adopted = ledger.adopt_deployment(
        {
            "instance": "sample",
            "namespace": "fake-sample",
            "release": "fake-sample",
            "checkout_path": str(tmp_path),
            "state": "ready",
            "tilt_port": 10500,
            "control_plane_port": 13500,
            "tilt_pid": 42,
            "app_host": "app-sample.figs.test",
            "base_url": "http://app-sample.figs.test",
        }
    )
    assert adopted.state == "ready"
    assert adopted.supervisor_attached is True
    assert adopted.supervisor_pid == 42


def test_build_mode_registration(tmp_path):
    path = tmp_path / "cobox.db"
    migrate(path)
    ledger = Ledger(Database(path))
    assert ledger.register_deployment("new", "/work", "casey").build_mode == "unknown"
    assert (
        ledger.register_deployment("new", "/work", "casey", build_mode="release").build_mode
        == "release"
    )
    assert ledger.get_deployment("new").as_dict()["build_mode"] == "release"


@pytest.mark.parametrize("kind", ["registered", "adopted"])
def test_protection_snapshot_does_not_latch(ledger, tmp_path, kind):
    def upsert(protected):
        if kind == "registered":
            ledger.register_deployment("sample", str(tmp_path), "casey", protected=protected)
        else:
            ledger.adopt_deployment(
                dict(
                    instance="sample",
                    namespace="fake-sample",
                    release="fake-sample",
                    checkout_path=str(tmp_path),
                    protected=protected,
                    app_host="app-sample.figs.test",
                    base_url="http://app-sample.figs.test",
                )
            )

    upsert(True)
    upsert(False)
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT protected FROM deployment").fetchone()[0] == 0


def test_protection_reads_follow_config_without_discovery(ledger, config, tmp_path):
    from dataclasses import replace

    ledger.register_deployment("sample", str(tmp_path), "casey", protected=True)
    assert ledger.get_deployment("sample").protected is False
    assert ledger.list_deployments()[0]["protected"] is False
    ledger.config = replace(config, protected=("sample",))
    assert ledger.get_deployment("sample").protected is True
    assert ledger.list_deployments()[0]["protected"] is True
    ledger.config = replace(config, protected=())
    assert ledger.get_deployment("sample").protected is False


def test_v1_launching_job_fields_indexes_and_foreign_key(tmp_path):
    path = tmp_path / "launching.db"
    migrate(path)
    database = Database(path)
    with database.transaction() as connection:
        connection.execute(
            "INSERT INTO deployment(instance, namespace, release, checkout_path, kind, state, "
            "owner, app_host, base_url, created_at) "
            "VALUES ('sample', 'sample', 'sample', '/work', 'cobox', 'ready', 'owner', "
            "'app', 'http://app', '2000-01-01T00:00:00Z')"
        )
        connection.execute(
            "INSERT INTO job(id, class, owner, argv, env_keys, state, created_at, "
            "deployment_instance, held_reason, held_details, end_reason, provider_held_at) "
            "VALUES ('job', 'build', 'owner', '[\"true\"]', '[]', 'queued', "
            "'2000-01-01T00:00:00Z', 'sample', 'load', '[{\"ceiling\":\"load1\"}]', 'reason', 12.5)"
        )
        after = dict(connection.execute("SELECT * FROM job").fetchone())
        assert (after["claim_daemon"], after["claim_parameters"], after["claim_tombstone"]) == (
            None,
            None,
            0,
        )
        indexes = {row["name"] for row in connection.execute("PRAGMA index_list(job)")}
        assert {"job_state_class_idx", "job_slot_holding_idx"} <= indexes
        assert not connection.execute("PRAGMA foreign_key_check").fetchall()
        foreign_key = connection.execute("PRAGMA foreign_key_list(job)").fetchone()
        assert foreign_key["table"] == "deployment" and foreign_key["on_delete"] == "SET NULL"
    ledger = Ledger(database)
    assert ledger.mark_job_launching("job").state == "launching"
    assert ledger.running_job_counts()["build"] == 1


@pytest.mark.parametrize("named", [False, True])
def test_ready_retarget_claim_survives_completed_deploy_unit_cleanup(ledger, managed, named):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET deploy_unit_name='completed-worker'")
    selected = ledger.get_deployment(row.instance)
    # Reconcile confirms readiness and clears the stale unit between selection and claim.
    ledger.set_deployment_state(row.instance, "ready")
    assert ledger.get_deployment(row.instance).deploy_unit_name is None
    lease = ledger.begin_retarget(selected, "retarget", "caller", "1h", named=named)
    claimed = ledger.get_deployment(row.instance)
    assert claimed.state == "stopping" and claimed.deploy_unit_name == "retarget"
    assert ledger.get_lease(lease.id).released_at is None


def test_degraded_retarget_claim_still_compares_deploy_unit(ledger, managed):
    row = managed()
    ledger.set_deployment_state(row.instance, "degraded", notes="Qdrant placement failed; retry")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET deploy_unit_name='old-worker'")
    selected = ledger.get_deployment(row.instance)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET deploy_unit_name='different-worker'")
    with pytest.raises(LedgerError, match="changed during selection"):
        ledger.begin_retarget(selected, "retarget", "caller", "1h")
    assert not ledger.list_leases()


@pytest.mark.parametrize("named", [False, True])
def test_atomic_retarget_claim_rechecks_pin(ledger, tmp_path, named):
    create_managed_deployment(
        ledger,
        "sample",
        str(tmp_path),
        "owner",
        revision="old",
        fork_created=True,
        unit_name="tilt-sample",
    )
    with ledger.database.transaction() as db:
        db.execute("UPDATE deployment SET state='ready', tilt_port=12345 WHERE instance='sample'")
    expected = ledger.get_deployment("sample")
    # Pin after selection, so the atomic claim must read the current row.
    ledger.set_deployment_pin("sample", True, "owner")
    with pytest.raises(LedgerError, match="pinned"):
        ledger.begin_retarget(expected, "retarget", "caller", "1h", named=named)
    assert ledger.get_deployment("sample").state == "ready"
    assert ledger.list_deployments()[0]["leases"] == []
    event = next(e for e in ledger.list_events() if e.kind == "deployment.retarget_claim")
    payload = json.loads(event.message)
    assert payload["pinned"] is True
    assert payload["named"] is named
    assert payload["outcome"] == "refused"


def test_destroy_receipt_and_gone_state_commit_atomically(ledger, managed, monkeypatch):
    row = managed()
    before = ledger.get_deployment(row.instance)
    append = ledger._append_event

    def fail_receipt(connection, kind, *args, **kwargs):
        if kind == "deployment.destroyed":
            raise RuntimeError("receipt write failed")
        return append(connection, kind, *args, **kwargs)

    monkeypatch.setattr(ledger, "_append_event", fail_receipt)
    with pytest.raises(RuntimeError, match="receipt write failed"):
        ledger.set_deployment_state(row.instance, "gone", destroyed_uid=row.uid)
    assert ledger.get_deployment(row.instance).state == before.state
    assert not any(e.kind == "deployment.gone" for e in ledger.list_events())


def test_destroy_receipt_refuses_replaced_uid(ledger, managed):
    row = managed()
    with pytest.raises(LedgerError, match="incarnation changed"):
        ledger.set_deployment_state(row.instance, "gone", destroyed_uid="other")
    assert ledger.get_deployment(row.instance).state == row.state
    assert not any(e.kind == "deployment.destroyed" for e in ledger.list_events())


def test_provision_checkout_refuses_a_second_instance_in_one_checkout(
    ledger: Ledger, tmp_path
) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    claim = dict(owner="o", revision="rev", app="fakeapp", fork_tool=None)
    ledger.record_provision_checkout("one", "unit-one", checkout, fork_created=False, **claim)

    with pytest.raises(LedgerError) as refusal:
        ledger.record_provision_checkout(
            "two", "unit-two", tmp_path / "." / "checkout", fork_created=False, **claim
        )

    assert str(refusal.value) == (
        f"checkout {tmp_path / '.' / 'checkout'} is in use by the deploy of one; "
        "next: deploy two from a separate checkout, or with --fork"
    )
    assert [row["instance"] for row in ledger.list_deployments()] == ["one"]


def test_timestamp_always_emits_six_digit_utc_microseconds() -> None:
    pattern = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$")
    assert timestamp(datetime(2026, 12, 23, 13, 17, 13, 0, tzinfo=UTC)) == (
        "2026-12-23T13:17:13.000000Z"
    )
    assert timestamp(datetime(2026, 12, 23, 13, 17, 13, 272914, tzinfo=UTC)) == (
        "2026-12-23T13:17:13.272914Z"
    )
    assert timestamp(datetime(2026, 12, 23, 13, 17, 13, 50, tzinfo=UTC)) == (
        "2026-12-23T13:17:13.000050Z"
    )
    assert (
        timestamp(datetime(2026, 12, 23, 14, 17, 13, 272914, tzinfo=timezone(timedelta(hours=1))))
        == "2026-12-23T13:17:13.272914Z"
    )
    assert pattern.match(timestamp())
    assert pattern.match(attempts.now())
