from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta

import pytest
from app_support import create_managed_deployment

from cobox.core.ledger import LedgerError
from cobox.core.models import timestamp


def observe(instance="sample", **values):
    return {
        "instance": instance,
        "namespace": f"appa-{instance}",
        "release": f"appa-{instance}",
        "app_host": f"app-{instance}.figs.test",
        "base_url": f"http://app-{instance}.figs.test",
        "state": "ready",
        **values,
    }


def deployment(ledger):
    create_managed_deployment(
        ledger,
        "sample",
        "/work/sample",
        "owner",
        revision="rev",
        unit_name="tilt",
        fork_created=True,
    )
    ledger.adopt_deployment(observe(tilt_port=12345, revision="rev"))


def job(ledger):
    ledger.create_job(
        "job",
        "build",
        "owner",
        ["true"],
        cwd=None,
        env_keys=[],
        unit_name="job-unit",
        log_path="/tmp/job.log",
        deployment_instance="sample",
        detach=False,
    )


def events(ledger, kind):
    return [event for event in ledger.list_events(1000) if event.kind == kind]


def hook_select(monkeypatch, ledger, hook):
    """Run once after SQLite reads its snapshot, before the caller can write."""
    connect = ledger.database.connect
    fired = []

    class Connection:
        def __init__(self, **kwargs):
            self.inner = connect(**kwargs)

        def execute(self, sql, parameters=()):
            cursor = self.inner.execute(sql, parameters)
            if sql.lstrip().upper().startswith("SELECT") and not fired:
                fired.append(sql)
                hook()
            return cursor

        def __enter__(self):
            self.inner.__enter__()
            return self

        def __exit__(self, *args):
            return self.inner.__exit__(*args)

        def close(self):
            self.inner.close()

    monkeypatch.setattr(ledger.database, "connect", Connection)
    return fired


# Each case has a distinct read-dependent write, including event-only writes and
# lease selection wrappers. A second connection attempts a real write exactly
# between the SELECT and the write; after serialization it retries and wins.
@pytest.mark.parametrize(
    "method",
    [
        "register_deployment",
        "create_cobox_deployment",
        "set_deployment_state",
        "record_detached_readiness",
        "adopt_deployment",
        "mark_missing_gone",
        "forget_deployment",
        "record_prepared_state",
        "release_lease",
        "release_for_deployment",
        "release_all_deployment_leases",
        "expire_leases",
        "set_job_hold",
        "mark_job_running",
    ],
)
def test_read_dependent_write_excludes_competing_writer(ledger, monkeypatch, method):
    deployment(ledger)
    if method in {"register_deployment", "forget_deployment"}:
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET kind='registered'")
    if method == "create_cobox_deployment":
        ledger.set_deployment_state("sample", "gone")
    if method == "record_detached_readiness":
        ledger.set_supervisor_attachment("sample", False)
    lease = (
        ledger.create_lease("sample", "owner", "1h")
        if method
        in {
            "release_lease",
            "release_for_deployment",
            "release_all_deployment_leases",
            "expire_leases",
        }
        else None
    )
    if method in {"set_job_hold", "mark_job_running"}:
        job(ledger)

    calls = {
        "register_deployment": lambda: ledger.register_deployment("sample", "/work", "owner"),
        "create_cobox_deployment": lambda: create_managed_deployment(
            ledger, "sample", "/work", "owner", revision="rev", unit_name="tilt"
        ),
        "set_deployment_state": lambda: ledger.set_deployment_state("sample", "degraded"),
        "record_detached_readiness": lambda: ledger.record_detached_readiness(
            "sample", "ready", None, "rev", None
        ),
        "adopt_deployment": lambda: ledger.adopt_deployment(observe()),
        "mark_missing_gone": lambda: ledger.mark_missing_gone(set()),
        "forget_deployment": lambda: ledger.forget_deployment("sample", namespace_live=False),
        "record_prepared_state": lambda: ledger.record_prepared_state(
            "sample",
            suite_id="suite",
            materialization_id="materialization",
            recipe="recipe",
            state_path="/tmp/state",
            revision="rev",
        ),
        "release_lease": lambda: ledger.release_lease(lease.id),
        "release_for_deployment": lambda: ledger.release_for_deployment("sample", "owner"),
        "release_all_deployment_leases": lambda: ledger.release_all_deployment_leases("sample"),
        "expire_leases": lambda: ledger.expire_leases(now=datetime.now(UTC) + timedelta(hours=2)),
        "set_job_hold": lambda: ledger.set_job_hold(
            "job", [{"message": "held", "current": 1, "ceiling": "load"}]
        ),
        "mark_job_running": lambda: ledger.mark_job_running("job"),
    }
    if method in {"set_job_hold", "mark_job_running"}:
        mutation = "UPDATE job SET state='cancelled', held_reason=NULL, held_details=NULL"
    elif method == "expire_leases":
        mutation = "UPDATE lease SET expires_at='9999-01-01T00:00:00Z'"
    elif lease:
        mutation = "UPDATE lease SET released_at='2026-01-01T00:00:00Z'"
    elif method == "record_prepared_state":
        mutation = "UPDATE deployment SET revision='other'"
    elif method in {"register_deployment", "forget_deployment"}:
        mutation = "UPDATE deployment SET kind='cobox'"
    else:
        mutation = "UPDATE deployment SET state='stopping', notes='pause requested'"

    with sqlite3.connect(ledger.database.path, timeout=0) as competitor:

        def compete():
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                competitor.execute(mutation)
            competitor.rollback()

        fired = hook_select(monkeypatch, ledger, compete)
        calls[method]()
        assert fired
        competitor.execute(mutation)
        competitor.commit()
        if method in {"set_job_hold", "mark_job_running"}:
            assert ledger.get_job("job").state == "cancelled"
        elif method == "expire_leases":
            assert ledger.get_lease(lease.id).expires_at == "9999-01-01T00:00:00Z"
        elif lease:
            assert ledger.get_lease(lease.id).released_at == "2026-01-01T00:00:00Z"
            assert len(events(ledger, "lease.released")) == 1
        elif method == "record_prepared_state":
            assert ledger.get_deployment("sample").revision == "other"
        elif method == "forget_deployment":
            with pytest.raises(LedgerError, match="does not exist"):
                ledger.get_deployment("sample")
        elif method == "register_deployment":
            assert ledger.get_deployment("sample").kind == "cobox"
        else:
            assert ledger.get_deployment("sample").state == "stopping"


@pytest.mark.parametrize("claim", ["stopping", "paused", "retarget"])
def test_adoption_preserves_claim_committed_while_waiting(ledger, monkeypatch, claim):
    deployment(ledger)
    connect = ledger.database.connect
    fired = []

    class Connection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            if sql == "BEGIN IMMEDIATE" and not fired:
                fired.append(True)
                if claim == "retarget":
                    ledger.begin_retarget(
                        ledger.get_deployment("sample"), "retarget-unit", "owner", "1h"
                    )
                else:
                    ledger.begin_pause("sample")
                    if claim == "paused":
                        ledger.record_pause_resources("sample", [], [])
                        ledger.complete_pause("sample")
            return super().execute(sql, parameters)

    def connect_hook(**kwargs):
        connection = sqlite3.connect(ledger.database.path, factory=Connection, **kwargs)
        connection.row_factory = sqlite3.Row
        return connection

    monkeypatch.setattr(ledger.database, "connect", connect_hook)
    ledger.adopt_deployment(observe(revision="stale", notes="healthy"))
    monkeypatch.setattr(ledger.database, "connect", connect)
    row = ledger.get_deployment("sample")
    assert fired
    assert row.state == ("paused" if claim == "paused" else "stopping")
    assert row.revision == "rev"
    if claim == "retarget":
        assert row.notes == "retarget requested"
        assert row.deploy_unit_name == "retarget-unit"
        assert len(events(ledger, "deployment.retarget_claim")) == 1
    else:
        assert row.notes == ("paused; data kept" if claim == "paused" else "pause requested")


def test_prepared_state_rechecks_revision_inside_write_transaction(ledger, monkeypatch):
    deployment(ledger)
    connect = ledger.database.connect
    fired = []

    class Connection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            if sql == "BEGIN IMMEDIATE" and not fired:
                fired.append(True)
                with connect() as competitor:
                    competitor.execute("UPDATE deployment SET revision='retargeted'")
            return super().execute(sql, parameters)

    def connect_hook(**kwargs):
        connection = sqlite3.connect(ledger.database.path, factory=Connection, **kwargs)
        connection.row_factory = sqlite3.Row
        return connection

    monkeypatch.setattr(ledger.database, "connect", connect_hook)
    with pytest.raises(LedgerError, match="retargeted"):
        ledger.record_prepared_state(
            "sample",
            suite_id="suite",
            materialization_id="materialization",
            recipe="recipe",
            state_path="/tmp/state",
            revision="rev",
        )
    assert fired
    assert ledger.list_prepared_states("sample") == []
    assert events(ledger, "deployment.fixture_prepared") == []


def test_repeated_expiry_and_release_do_not_duplicate_events(ledger):
    deployment(ledger)
    now = datetime.now(UTC)
    lease = ledger.create_lease("sample", "owner", "1h", now=now)
    assert ledger.expire_leases(now=now + timedelta(hours=2)) == [lease.id]
    assert ledger.expire_leases(now=now + timedelta(hours=2)) == []
    first = ledger.release_lease(lease.id, now=now + timedelta(hours=2))
    assert ledger.release_lease(lease.id).released_at == timestamp(now + timedelta(hours=2))
    assert first.released_at
    assert len(events(ledger, "lease.expired")) == len(events(ledger, "lease.released")) == 1
