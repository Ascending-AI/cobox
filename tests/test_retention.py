from __future__ import annotations

import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from app_support import create_managed_deployment

from cobox.core import shell
from cobox.core.db import Database, migrate
from cobox.core.ledger import Ledger
from cobox.core.models import timestamp
from cobox.hangar.retention import RetentionPlanner

NOW = datetime(2026, 10, 1, tzinfo=UTC)
REVISION = "a" * 40


def test_plan_keeps_pinned_deployments_eligible(retention_case, ledger):
    planner, deployment, _, _ = retention_case
    deployment()
    before = planner.plan(now=NOW)
    ledger.set_deployment_pin("sample", True, "alex")
    assert planner.plan(now=NOW) == before


@pytest.fixture
def retention_case(config, ledger, monkeypatch):
    clock = {"now": NOW}
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: clock["now"])
    monkeypatch.setattr(
        "cobox.core.ledger.timestamp", lambda value=None: timestamp(value or clock["now"])
    )

    def deployment(instance="sample", *, days=5, state="ready", protected=False, owner="casey"):
        create_managed_deployment(
            ledger,
            instance,
            f"/work/{instance}",
            owner,
            revision=REVISION,
            branch="topic",
            head_commit=REVISION,
            pushed=True,
            pr_number=1697,
            unit_name=f"cobox-tilt-{instance}",
            protected=protected,
        )
        if state != "retained":
            ledger.set_deployment_state(instance, state)
        else:
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE deployment SET state=? WHERE instance=?", (state, instance)
                )
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET created_at=?, last_used_at=? WHERE instance=?",
                (
                    timestamp(NOW - timedelta(days=days)),
                    timestamp(NOW - timedelta(days=days)),
                    instance,
                ),
            )
        return ledger.get_deployment(instance)

    def job(instance="sample", *, state="queued", serving=False):
        result = ledger.create_job(
            f"job-{instance}",
            "build" if serving else "eval",
            "casey",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name=f"cobox-tilt-{instance}" if serving else "work",
            log_path="/tmp/fake",
            deployment_instance=instance,
            detach=serving,
        )
        if state != "queued":
            ledger.mark_job_running(result.id)
        if serving:
            ledger.release_job_slot(result.id)
        if state not in {"queued", "running"}:
            ledger.finish_job(result.id, state)
        return ledger.get_job(result.id)

    return RetentionPlanner(config, ledger), deployment, job, clock


def test_plan_lists_lru_candidates_and_recorded_fields_without_writes(
    retention_case, ledger, monkeypatch
):
    planner, deployment, _, _ = retention_case
    deployment("newer", days=1)
    deployment("oldest", days=10)
    deployment("degraded", days=2, state="degraded")
    deployment("detached", days=3)
    ledger.set_supervisor_attachment("detached", False)
    deployment("retained", days=4, state="retained")
    for state in ("starting", "gone", "stopping", "paused", "unknown"):
        deployment(state, state=state)
    deployment("guarded", protected=True)
    planner.config = replace(planner.config, protected=(*planner.config.protected, "guarded"))
    deployment("protected-demo")
    for kind in ("registered", "adopted"):
        deployment(kind)
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET kind=? WHERE instance=?", (kind, kind))
    with ledger.database.transaction() as connection:
        before = list(connection.iterdump())

    def no_subprocess(*args, **kwargs):
        raise AssertionError("the plan must use recorded fields only")

    monkeypatch.setattr(shell, "run", no_subprocess)
    connect = ledger.database.connect

    def read_connection(**kwargs):
        connection = connect(**kwargs)
        connection.set_authorizer(
            lambda action, *_: (
                sqlite3.SQLITE_DENY
                if action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE)
                else sqlite3.SQLITE_OK
            )
        )
        return connection

    monkeypatch.setattr(ledger.database, "connect", read_connection)
    result = planner.plan(now=NOW)
    assert result["read_only"] is True
    assert result["as_of"] == timestamp(NOW)
    assert [row["instance"] for row in result["candidates"]] == [
        "oldest",
        "detached",
        "degraded",
        "newer",
    ]
    assert result["candidates"][0] == {
        "instance": "oldest",
        "ingress_url": "http://oldest.test:8088",
        "state": "ready",
        "owner": "casey",
        "last_used_at": timestamp(NOW - timedelta(days=10)),
        "idle_seconds": 864000,
        "branch": "topic",
        "head_commit": REVISION,
        "pushed": True,
        "pr_number": 1697,
    }
    with ledger.database.transaction() as connection:
        assert list(connection.iterdump()) == before


@pytest.mark.parametrize("claim", ["lease", "queued", "running", "fixture"])
def test_active_claims_exclude_deployments(retention_case, ledger, claim):
    planner, deployment, job, _ = retention_case
    deployment()
    if claim == "lease":
        ledger.create_lease("sample", "casey", "1d", now=NOW)
    elif claim in {"queued", "running"}:
        job(state=claim)
    else:
        with ledger.database.transaction() as connection:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,state,built_from_instance,created_at) "
                "VALUES ('building','corpus','identity','building','sample',?)",
                (timestamp(NOW),),
            )
    assert planner.plan(now=NOW)["candidates"] == []


def test_serving_supervisor_does_not_count_as_work(retention_case, ledger):
    planner, deployment, job, _ = retention_case
    deployment()
    job(state="running", serving=True)
    assert len(planner.plan(now=NOW)["candidates"]) == 1
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET unit_name='some-other-unit'")
    assert planner.plan(now=NOW)["candidates"] == []


@pytest.mark.parametrize("state", ["succeeded", "failed", "cancelled"])
def test_terminal_work_no_longer_blocks_plan(retention_case, state):
    planner, deployment, job, _ = retention_case
    deployment()
    job(state=state)
    assert len(planner.plan(now=NOW)["candidates"]) == 1


def test_lru_uses_last_use_not_creation_and_breaks_ties_by_name(retention_case, ledger):
    planner, deployment, _, _ = retention_case
    deployment("zebra", days=10)
    deployment("alpha", days=10)
    deployment("older-created", days=20)
    ledger.touch_last_used("older-created", at=timestamp(NOW - timedelta(days=1)))
    assert [row["instance"] for row in planner.plan(now=NOW)["candidates"]] == [
        "alpha",
        "zebra",
        "older-created",
    ]


@pytest.mark.parametrize(
    "activity", ["deploy", "lease", "heartbeat", "renew", "resume", "retarget"]
)
def test_each_activity_updates_last_use(retention_case, ledger, activity):
    _, deployment, _, clock = retention_case
    if activity != "deploy":
        deployment()
    if activity in {"heartbeat", "renew"}:
        lease = ledger.create_lease("sample", "casey", "2d", now=NOW - timedelta(days=1))
    clock["now"] = NOW + timedelta(hours=1)
    if activity == "deploy":
        create_managed_deployment(
            ledger, "sample", "/work", "casey", revision=REVISION, unit_name="u"
        )
    elif activity == "lease":
        ledger.create_lease("sample", "casey", "1d")
    elif activity in {"heartbeat", "renew"}:
        renewed = ledger.heartbeat_lease(lease.id, ttl="3d" if activity == "renew" else None)
        assert renewed.expires_at == timestamp(
            clock["now"] + timedelta(days=3 if activity == "renew" else 2)
        )
    else:
        ledger.touch_last_used("sample")
    assert ledger.get_deployment("sample").last_used_at == timestamp(clock["now"])
    ledger.touch_last_used("sample", at=timestamp(NOW))
    assert ledger.get_deployment("sample").last_used_at == timestamp(clock["now"])


@pytest.mark.parametrize("end", ["release", "expiry"])
def test_ending_lease_does_not_count_as_fresh_use(retention_case, ledger, end):
    planner, deployment, _, clock = retention_case
    deployment()
    started = NOW - timedelta(days=2)
    lease = ledger.create_lease("sample", "casey", "1d", now=started)
    if end == "release":
        ledger.release_lease(lease.id)
    # The plan never needs an expiry write to return an idle row.
    assert planner.plan(now=NOW)["candidates"][0]["last_used_at"] == timestamp(started)
    ledger.expire_leases(now=clock["now"])
    assert ledger.get_deployment("sample").last_used_at == timestamp(started)


def test_reused_instance_resets_last_use_and_deploy_metadata(retention_case, ledger):
    _, deployment, _, clock = retention_case
    deployment()
    ledger.set_deployment_state("sample", "gone")
    clock["now"] += timedelta(hours=1)
    current = create_managed_deployment(
        ledger,
        "sample",
        "/new",
        "new-owner",
        revision="b" * 40,
        head_commit="b" * 40,
        unit_name="new-unit",
    )
    assert current.last_used_at == timestamp(clock["now"])
    assert current.head_commit == "b" * 40
    assert current.branch is None and current.pushed is None and current.pr_number is None


def test_discovery_preserves_deploy_fields_and_does_not_touch_last_use(retention_case, ledger):
    _, deployment, _, _ = retention_case
    initial = deployment()
    observed = {
        **initial.as_dict(),
        "branch": "different",
        "checkout_revision": "b" * 40,
        "revision": "c" * 40,
        "last_seen_at": timestamp(NOW),
    }
    current = ledger.adopt_deployment(observed)
    assert current.last_used_at == initial.last_used_at
    assert current.branch == "topic" and current.head_commit == REVISION
    assert current.pushed is True and current.pr_number == 1697
    assert current.checkout_revision == "b" * 40 and current.revision == "c" * 40


def test_v1_deployment_tracks_recorded_use_and_leaves_metadata_unknown(tmp_path):
    path = tmp_path / "legacy.db"
    migrate(path)
    with Database(path).transaction() as connection:
        connection.execute(
            "INSERT INTO deployment(instance,namespace,release,checkout_path,kind,state,"
            "owner,app_host,base_url,created_at,last_used_at) VALUES "
            "('old','ns','release','/work','cobox','ready','casey','app','url',"
            "'2020-01-01T00:00:00Z','2020-02-02T00:00:00Z')"
        )
        connection.execute(
            "INSERT INTO lease(id,deployment_instance,owner,created_at,expires_at,heartbeat_at) "
            "VALUES ('lease','old','casey','2020-02-01T00:00:00Z',"
            "'2099-01-01T00:00:00Z','2020-02-02T00:00:00Z')"
        )
    ledger = Ledger(Database(path))
    current = ledger.get_deployment("old")
    assert current.last_used_at == "2020-02-02T00:00:00Z"
    assert current.head_commit is None and current.pushed is None and current.pr_number is None
    assert ledger.idle_deployments(now=NOW) == []
