import json
import sqlite3
from dataclasses import replace
from types import SimpleNamespace

import pytest
from app_support import seed_fixture, submit_running
from test_adapter_flows import retarget_case as retarget_case
from test_attempts import begin
from test_improvements import evaluate
from test_improvements import recorded as recorded
from test_reuse import decide

from cobox.core import attempts
from cobox.core.config import Improvements
from cobox.core.improvements import Window, read
from cobox.core.ledger import LedgerError
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner
from cobox.hangar.retarget import candidate_check, retarget_deployment


@pytest.mark.parametrize(
    "field,value,code",
    [
        ("protected", 1, "protected"),
        ("adapter_unknown", 1, "adapter_unknown"),
        ("fixture_verification", "pending", "unverified"),
    ],
)
def test_same_revision_refusal_survives_retarget_skip(
    config, ledger, managed, app_repo, app_revision, field, value, code
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(
        fixture_id=fixture.id,
        target_identity=fixture.identity,
        target_migrations_tree=fixture.migrations_tree,
    )
    if field == "protected":
        ledger.config = replace(config, protected=(row.instance,))
    with ledger.database.transaction() as connection:
        connection.execute(
            f"UPDATE deployment SET {field}=? WHERE instance=?", (value, row.instance)
        )
    begin(ledger.database)
    with attempts.bound(ledger.database, "attempt"):
        decision = decide(config, ledger, app_repo, app_revision)
    assert decision["action"] == "attach"
    # Final evidence needs a full drain; API reads wait only a bounded time.
    attempts.flush(ledger.database)
    evidence = attempts.get(ledger.database, "attempt")
    candidates = json.loads(evidence["reuse_candidates"])
    assert [(item["stage"], item["code"]) for item in candidates] == [
        ("share", code),
        ("retarget", "same_revision"),
    ]
    assert candidates[0]["uid"] == row.uid and candidates[0]["relevant"]
    assert not candidates[1]["relevant"]
    assert evidence["reuse_complete"] == 1 and evidence["reuse_finished_at"]


def test_nonfixture_walk_records_protection_without_changing_selection(
    config, ledger, managed, app_repo, app_revision
):
    managed()
    config = replace(config, protected=("sample",))
    ledger.config = config
    begin(ledger.database)
    provisioner = Provisioner(config, ledger, Discovery(config))
    with attempts.bound(ledger.database, "attempt"):
        assert (
            provisioner.choose_deployment(
                fixture_id=None, revision=app_revision, source=app_repo, owner="owner", ttl="1h"
            )
            is None
        )
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert json.loads(row["reuse_candidates"])[0]["code"] == "protected"


@pytest.mark.parametrize("with_fixture", [False, True])
def test_sharing_keeps_its_first_ready_answer_before_projection(
    config, ledger, managed, app_repo, app_revision, with_fixture
):
    fixture = seed_fixture(config, ledger, app_revision) if with_fixture else None
    managed(
        fixture_id=fixture.id if fixture else None,
        target_identity=fixture.identity if fixture else None,
        target_migrations_tree=fixture.migrations_tree if fixture else None,
    )
    attempts.flush(ledger.database)
    begin(ledger.database)
    provisioner = Provisioner(config, ledger, Discovery(config))
    with attempts.bound(ledger.database, "attempt"):
        result = provisioner.choose_deployment(
            fixture_id=fixture.id if fixture else None,
            revision=app_revision,
            source=app_repo,
            owner="owner",
            ttl="1h",
        )
    assert result["action"] == "share"
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert row["first_ready_at"] and row["ready_cobox_seconds"] is not None


@pytest.mark.parametrize("failure", ["submit", "write", "bounded"])
def test_recording_failure_never_changes_reuse(
    config, ledger, managed, app_repo, app_revision, monkeypatch, failure
):
    fixture = seed_fixture(config, ledger, app_revision)
    managed(
        fixture_id=fixture.id,
        protected=True,
        target_identity=fixture.identity,
        target_migrations_tree=fixture.migrations_tree,
    )
    begin(ledger.database)
    if failure == "submit":

        def broken(*args, **kwargs):
            raise sqlite3.OperationalError("recording unavailable")

        monkeypatch.setattr(attempts, "submit", broken)
    elif failure == "write":

        def broken(*args, **kwargs):
            raise sqlite3.OperationalError("recording unavailable")

        monkeypatch.setattr(attempts, "_reuse_boundary", broken)
    else:
        monkeypatch.setattr(attempts, "REUSE_LIMIT", 1)
    with attempts.bound(ledger.database, "attempt"):
        result = decide(config, ledger, app_repo, app_revision)
        if failure == "bounded":
            for _ in range(3):
                attempts.reuse_candidate(dict(instance="one"), "share", "protected")
    assert result["action"] == "attach"
    if failure != "submit":
        attempts.flush(ledger.database)
        row = attempts.get(ledger.database, "attempt")
        if failure == "write":
            assert row["timing_complete"] == 0
        else:
            assert row["reuse_complete"] == 0 and len(json.loads(row["reuse_candidates"])) == 1


def evidence_row(recorded):
    return dict(
        recorded["attempts"][1],
        path="fresh",
        queue_seconds=5,
        cobox_seconds=25,
        application_seconds=75,
        reuse_candidates=json.dumps(
            [dict(code="protected", refused=True, relevant=True, stage="share")]
        ),
        reuse_complete=1,
        reuse_finished_at="2026-10-01T01:01:01Z",
        reuse_cobox_seconds=2,
        reuse_queue_seconds=0,
        rebuild_job_id="build",
        first_ready_at="2026-10-01T01:02:00Z",
        ready_cobox_seconds=20,
        ready_queue_seconds=5,
    )


def test_rebuild_and_readiness_parts_use_disjoint_cobox_costs(recorded):
    recorded["attempts"] = [evidence_row(recorded)]
    result = evaluate(recorded)
    parts = result["measure"]["parts"]
    assert parts["forced_rebuilds"]["value"] == 13
    assert parts["readiness_delay"]["value"] == 5
    assert parts["queued_or_held"]["value"] == 5
    assert result["measure"]["agent_seconds_lost_per_request"]["value"] == 23
    driver = result["drivers"]["avoidable_rebuilds_by_cause"]
    assert driver["value"] == 1
    assert driver["by_cause"]["protected"]["cobox_seconds"]["value"] == 13


@pytest.mark.parametrize("path", ["retarget", "fresh"])
@pytest.mark.parametrize("prior_stage", [None, "share", "resume"])
def test_retarget_active_is_outside_main_measure(recorded, path, prior_stage):
    active = dict(stage="retarget", code="active", refused=True, relevant=True)
    candidates = [active, dict(stage="retarget", code=None, refused=False, relevant=True)]
    if prior_stage:
        candidates.insert(0, dict(stage=prior_stage, code="protected", refused=True, relevant=True))
    recorded["attempts"] = [
        evidence_row(recorded) | dict(path=path, reuse_candidates=json.dumps(candidates))
    ]
    result = evaluate(recorded)
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] == (13 if prior_stage else 0)
    causes = result["drivers"]["avoidable_rebuilds_by_cause"]["by_cause"]
    cause = causes["protected" if prior_stage else "retarget:active"]
    assert cause["outside_main_measure"] is (prior_stage is None)
    assert cause["cobox_seconds"]["value"] == 13
    assert len(causes) == 1


def test_retarget_candidate_from_another_app_is_irrelevant(
    config, ledger, managed, app_repo, app_revision
):
    current = managed(app="another-app")
    ledger.create_lease(current.instance, "someone", "1h")
    begin(ledger.database)
    with attempts.bound(ledger.database, "attempt"):
        assert (
            candidate_check(
                config, ledger, current, app_revision, app_repo, build_mode=current.build_mode
            )
            is None
        )
    attempts.flush(ledger.database)
    candidates = json.loads(attempts.get(ledger.database, "attempt")["reuse_candidates"])
    assert candidates[0]["code"] == "active" and not candidates[0]["relevant"]


@pytest.mark.parametrize("loss", ["lease", "share_changed", "resume_changed", "schedule"])
def test_fixture_candidate_lost_after_walk_records_refusal(
    config, ledger, managed, app_repo, app_revision, monkeypatch, loss
):
    fixture = seed_fixture(config, ledger, app_revision)
    current = managed(
        fixture_id=fixture.id,
        target_identity=fixture.identity,
        target_migrations_tree=fixture.migrations_tree,
    )
    begin(ledger.database)
    provisioner = Provisioner(config, ledger, Discovery(config))
    with attempts.bound(ledger.database, "attempt"):
        decision = decide(config, ledger, app_repo, app_revision)
        assert decision["action"] == "share"
        if loss == "lease":

            def refused(*args, **kwargs):
                raise LedgerError("lease refused")

            monkeypatch.setattr("cobox.hangar.qdrant_memory.lease_deployment", refused)
        elif loss == "share_changed":
            ledger.set_deployment_state(current.instance, "degraded")
        elif loss == "resume_changed":
            decision.placements[0]["action"] = "resume"
        else:
            decision.placements[0]["action"] = "retarget"
            monkeypatch.setattr("cobox.hangar.retarget.schedule_retarget", lambda *a, **k: None)
        assert (
            provisioner.reuse_fixture_deployment(
                decision, revision=app_revision, source=app_repo, owner="owner", ttl="1h"
            )
            is None
        )
    attempts.flush(ledger.database)
    candidates = json.loads(attempts.get(ledger.database, "attempt")["reuse_candidates"])
    assert candidates[-1]["refused"] and candidates[-1]["relevant"]
    assert candidates[-1]["code"] == {"lease": "lease_refused", "schedule": "claim_refused"}.get(
        loss, "changed"
    )


def test_nonfixture_retarget_claim_lost_records_refusal(config, ledger, retarget_case, monkeypatch):
    current, source, revision, _ = retarget_case
    begin(ledger.database)
    monkeypatch.setattr("cobox.hangar.retarget.schedule_retarget", lambda *a, **k: None)
    with attempts.bound(ledger.database, "attempt"):
        assert (
            Provisioner(config, ledger, Discovery(config)).choose_deployment(
                fixture_id=None, revision=revision, source=source, owner="owner", ttl="1h"
            )
            is None
        )
    attempts.flush(ledger.database)
    candidates = json.loads(attempts.get(ledger.database, "attempt")["reuse_candidates"])
    assert candidates[-1]["stage"] == "retarget" and candidates[-1]["code"] == "claim_refused"


@pytest.mark.parametrize("apply_valid", [True, False])
def test_accepted_retarget_return_observes_ready(
    config, ledger, retarget_case, monkeypatch, adapter_overrides, apply_valid
):
    current, source, revision, _ = retarget_case
    attempts.flush(ledger.database)
    begin(
        ledger.database,
        instance=current.instance,
        deployment_uid=current.uid,
        path="retarget",
        target_revision=revision,
    )
    monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:02Z")
    if not apply_valid:
        adapter_overrides(
            **{
                "retarget apply": {
                    "json": {
                        "schema": 1,
                        "revision": "wrong",
                        "build_identity": "build",
                        "configuration_fingerprint": "wrong",
                    }
                }
            }
        )
    with attempts.bound(ledger.database, "attempt"):
        if apply_valid:
            assert retarget_deployment(
                config, ledger, current.instance, revision, source=source, owner="owner"
            )
        else:
            with pytest.raises(RuntimeError, match="failed"):
                retarget_deployment(
                    config, ledger, current.instance, revision, source=source, owner="owner"
                )
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert bool(row["first_ready_at"]) is apply_valid
    if apply_valid:
        assert row["ready_cobox_seconds"] is not None


@pytest.mark.parametrize(
    "change,expected",
    [
        ({"reuse_candidates": "[]"}, 0),
        ({"path": "share"}, 0),
        ({"path": "recover"}, 0),
        ({"reuse_candidates": None}, None),
        ({"reuse_complete": 0}, None),
        ({"rebuild_job_id": None}, None),
        ({"ready_queue_seconds": 30}, None),
        ({"timing_complete": 0}, None),
        ({"finished_at": None, "outcome": None}, None),
    ],
)
def test_rebuild_requires_a_complete_walk_build_and_valid_timing(recorded, change, expected):
    recorded["attempts"] = [evidence_row(recorded) | change]
    assert evaluate(recorded)["measure"]["parts"]["forced_rebuilds"]["value"] == expected


@pytest.mark.parametrize("change", [{"timing_complete": 0}, {"finished_at": None, "outcome": None}])
def test_empty_reuse_walk_stays_unknown_until_recording_is_complete(recorded, change):
    row = evidence_row(recorded) | dict(reuse_candidates="[]") | change
    recorded["attempts"] = [row]
    result = evaluate(recorded)
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] is None
    driver = result["drivers"]["avoidable_rebuilds_by_cause"]
    assert driver["value"] is None
    assert driver["unknown_count"] == 1


def test_new_parts_do_not_recharge_failed_attempts_before_success(recorded):
    failed = evidence_row(recorded) | dict(id="failed", outcome="failed")
    success = dict(
        failed,
        id="success",
        received_at=failed["finished_at"],
        path="share",
        outcome="succeeded",
        finished_at="2026-10-01T01:03:00Z",
    )
    recorded["attempts"] = [failed, success]
    evaluation = evaluate(recorded)
    assert evaluation["drivers"]["avoidable_rebuilds_by_cause"]["value"] == 0
    result = evaluation["measure"]["parts"]
    assert result["failed_attempts"]["value"] == 20
    assert result["forced_rebuilds"]["value"] == 0


def test_ready_observation_is_first_only_and_does_not_freeze_application_time(
    ledger, managed, monkeypatch
):
    deployment = managed()
    attempts.flush(ledger.database)
    begin(ledger.database, instance=deployment.instance, deployment_uid=deployment.uid)
    answer = SimpleNamespace(state="ready", revision=deployment.revision)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET revision=NULL")
    monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:02Z")
    ledger.record_app_ready(
        deployment.instance,
        replace(
            in_checkout(deployment.checkout_path).ready(deployment.instance),
            revision=deployment.revision,
        ),
    )
    attempts.observe_ready(ledger.database, deployment.instance, answer)
    monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:04Z")
    attempts.observe_ready(ledger.database, deployment.instance, answer)
    attempts.finish(ledger.database, "attempt", outcome="succeeded")
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert row["first_ready_at"] == "2026-01-01T00:00:02Z"
    assert row["ready_cobox_seconds"] == 2 and row["cobox_seconds"] == 4


@pytest.mark.parametrize("finished", [False, True])
def test_reordered_ready_observation_keeps_earliest_time_with_unknown_cost(
    ledger, managed, finished
):
    deployment = managed()
    attempts.flush(ledger.database)
    begin(ledger.database, instance=deployment.instance, deployment_uid=deployment.uid)
    answer = SimpleNamespace(state="ready", revision=deployment.revision)
    attempts.observe_ready(ledger.database, deployment.instance, answer, at="2026-01-01T00:00:04Z")
    attempts.flush(ledger.database)
    before = attempts.get(ledger.database, "attempt")
    assert before["ready_cobox_seconds"] == 4
    if finished:
        attempts.finish(ledger.database, "attempt", outcome="succeeded", at="2026-01-01T00:00:06Z")
        attempts.flush(ledger.database)
        before = attempts.get(ledger.database, "attempt")
    attempts.observe_ready(
        ledger.database, deployment.instance, answer, at="2026-01-01T00:00:02.999999Z"
    )
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert row["first_ready_at"] == "2026-01-01T00:00:02.999999Z"
    assert all(
        row[name] is None
        for name in ("ready_cobox_seconds", "ready_queue_seconds", "ready_adapter_seconds")
    )
    assert row["outcome"] == before["outcome"]
    if finished:
        assert row["cobox_seconds"] == before["cobox_seconds"]
    else:
        attempts.finish(ledger.database, "attempt", outcome="succeeded", at="2026-01-01T00:00:06Z")
        attempts.flush(ledger.database)
        assert attempts.get(ledger.database, "attempt")["ready_cobox_seconds"] is None


def test_ready_answer_before_attempt_does_not_witness_its_readiness(ledger, managed):
    deployment = managed()
    attempts.flush(ledger.database)
    begin(ledger.database, instance=deployment.instance, deployment_uid=deployment.uid)
    attempts.observe_ready(
        ledger.database,
        deployment.instance,
        SimpleNamespace(state="ready", revision=deployment.revision),
        at="2025-12-31T23:59:59Z",
    )
    assert attempts.get(ledger.database, "attempt")["first_ready_at"] is None


def test_final_ready_snapshot_uses_the_final_slot_boundary(ledger, config, managed):
    deployment = managed()
    attempts.flush(ledger.database)
    begin(ledger.database, instance=deployment.instance, deployment_uid=deployment.uid)
    with attempts.bound(ledger.database, "attempt"):
        submit_running(
            ledger,
            config,
            job_class="build",
            owner="owner",
            argv=["true"],
            deployment_instance=deployment.instance,
            unit_name=deployment.unit_name,
            job_id="start",
        )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE job SET created_at='2026-01-01T00:00:00Z',"
            "started_at='2026-01-01T00:00:01Z',admitted_at='2026-01-01T00:00:01Z'"
        )
    attempts.observe_ready(
        ledger.database,
        deployment.instance,
        SimpleNamespace(state="ready", revision=deployment.revision),
        at="2026-01-01T00:00:02.600000Z",
    )
    attempts.flush(ledger.database)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET slot_released_at='2026-01-01T00:00:02Z'")
    attempts.finish(
        ledger.database, "attempt", outcome="succeeded", at="2026-01-01T00:00:02.800000Z"
    )
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert row["first_ready_at"] == "2026-01-01T00:00:02.600000Z"
    assert row["cobox_seconds"] - row["ready_cobox_seconds"] == pytest.approx(0.2)


@pytest.mark.parametrize(
    "change",
    [
        "none",
        "restart",
        "retry",
        "stop",
        "incarnation",
        "runtime",
        "missing_runtime",
        "malformed_runtime",
        "missing_initial_runtime",
        "oversized_runtime",
        "older_writer",
        "late_probe",
        "same_second_retry",
        "same_second_stop",
        "same_second_lifecycle",
        "initial_second_lifecycle",
        "stopped_before_finish",
        "stopped_after_finish",
    ],
)
def test_healthy_after_failed_readiness_requires_the_same_live_start(
    ledger, config, managed, monkeypatch, change
):
    deployment = managed()
    attempts.flush(ledger.database)
    begin(ledger.database, instance=deployment.instance, deployment_uid=deployment.uid)
    submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=deployment.instance,
        unit_name=deployment.unit_name,
        job_id="start",
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET pid=123,admitted_at='2026-01-01T00:00:00Z'")
        connection.execute("UPDATE deployment SET readiness_failure='readiness ceiling expired'")
    monkeypatch.setattr(attempts.daemon_leases, "process_start", lambda pid: "process-start")
    attempts.observe_ready(
        ledger.database,
        deployment.instance,
        SimpleNamespace(
            state="starting",
            revision=deployment.revision,
            raw={} if change == "missing_initial_runtime" else {"runtime_identity": "run-1"},
        ),
        at="2026-01-01T00:00:04Z" if change == "late_probe" else "2026-01-01T00:00:02.500000Z",
    )
    if change == "stopped_before_finish":
        attempts.flush(ledger.database)
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE job SET state='cancelled',end_reason='cancelled'")
    if change == "older_writer":
        attempts.flush(ledger.database)
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE attempt SET outcome='failed',finished_at='2026-01-01T00:00:03Z'"
            )
    else:
        attempts.finish(
            ledger.database, "attempt", outcome="failed", at="2026-01-01T00:00:03.000000Z"
        )
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert bool(row["failure_start"]) == (
        change not in {"missing_initial_runtime", "late_probe", "stopped_before_finish"}
    )
    with ledger.database.transaction() as connection:
        if change == "stopped_after_finish":
            connection.execute("UPDATE job SET state='cancelled',end_reason='cancelled'")
        elif change in {"same_second_lifecycle", "initial_second_lifecycle"}:
            connection.execute(
                "INSERT INTO lifecycle_operation(id,instance,action,scope,payload,state,"
                "unit_name,log_path,created_at) "
                "VALUES ('op',?,'pause','probe','{}','succeeded','probe-unit','probe-log',?)",
                (
                    deployment.instance,
                    "2026-01-01T00:00:02Z"
                    if change == "initial_second_lifecycle"
                    else "2026-01-01T00:00:05Z",
                ),
            )
        elif change in {"same_second_retry", "same_second_stop"}:
            connection.execute(
                "INSERT INTO event(ts,kind,subject,message) VALUES (?,?,?,'')",
                (
                    "2026-01-01T00:00:05Z",
                    "deployment.retry" if change == "same_second_retry" else "job.stopping",
                    deployment.instance if change == "same_second_retry" else "start",
                ),
            )
        elif change == "restart":
            connection.execute("UPDATE job SET admitted_at='2026-01-01T00:00:04Z'")
        elif change in {"retry", "stop"}:
            connection.execute(
                "INSERT INTO event(ts,kind,subject,message) VALUES (?,?,?,'')",
                (
                    "2026-01-01T00:00:04Z",
                    "deployment.retry" if change == "retry" else "job.stopping",
                    deployment.instance if change == "retry" else "start",
                ),
            )
        elif change == "incarnation":
            connection.execute("UPDATE deployment SET uid='another'")
    monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:05.500000Z")
    attempts.observe_ready(
        ledger.database,
        deployment.instance,
        SimpleNamespace(
            state="ready",
            revision=deployment.revision,
            raw={}
            if change == "missing_runtime"
            else {
                "runtime_identity": "run-2"
                if change == "runtime"
                else "x" * 129
                if change == "oversized_runtime"
                else 42
                if change == "malformed_runtime"
                else "run-1"
            },
        ),
    )
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert bool(row["healthy_after_failure_at"]) == (change == "none")
    assert row["outcome"] == "failed"


def test_false_failure_witness_is_counted_only_after_it_arrives(recorded):
    row = recorded["attempts"][0] | dict(
        outcome="failed", healthy_after_failure_at="2026-10-01T02:00:00Z"
    )
    recorded["attempts"] = [row]
    assert evaluate(recorded)["guardrails"]["false_failures"]["value"] == 1
    recorded["window"]["end"] = row["healthy_after_failure_at"]
    guard = evaluate(recorded)["guardrails"]["false_failures"]
    assert guard["value"] is None and guard["known_value"] == 0


@pytest.mark.parametrize("failure", ["clock", "submit", "write"])
def test_broken_readiness_recording_leaves_the_ready_update_intact(
    ledger, managed, monkeypatch, failure
):
    deployment = managed()
    answer = in_checkout(deployment.checkout_path).ready(deployment.instance)
    attempts.flush(ledger.database)
    begin(ledger.database, instance=deployment.instance, deployment_uid=deployment.uid)

    def broken(*args, **kwargs):
        raise RuntimeError("recording unavailable")

    monkeypatch.setattr(
        attempts, {"clock": "now", "submit": "submit", "write": "_observe_ready"}[failure], broken
    )
    ledger.record_app_ready(deployment.instance, answer)
    attempts.flush(ledger.database)
    current = ledger.get_deployment(deployment.instance)
    assert current.readiness_state == "ready" and current.state == "ready"
    with ledger.database.transaction() as connection:
        assert (
            connection.execute("SELECT first_ready_at FROM attempt WHERE id='attempt'").fetchone()[
                0
            ]
            is None
        )


def test_measure_migration_preserves_unknown_history_and_v1_writes(tmp_path):
    from cobox.core import db

    path = tmp_path / "ledger.db"
    db.migrate(path)
    begin(db.Database(path), "history")
    db.migrate(path)
    begin(db.Database(path), "compatible-writer")
    with db.Database(path).transaction() as connection:
        for row in connection.execute(
            "SELECT reuse_candidates,first_ready_at,failure_start FROM attempt"
        ):
            assert tuple(row) == (None, None, None)
        assert (
            connection.execute(
                "SELECT minimum_reader_version FROM schema_compatibility"
            ).fetchone()[0]
            == 1
        )
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_incident_writer_reaches_priority_targets_and_never_counts_prevention(ledger):
    ledger.append_event("ownership.refused", "other", "refused before effect")
    attempts.incident(
        ledger.database, "protected_data", cause="confirmed_effect", at="2026-10-01T01:00:00Z"
    )
    attempts.incident(
        ledger.database,
        "cross_owner_harm",
        cause="confirmed_effect",
        at="2026-10-01T01:00:00Z",
        caused_by="cobox",
        affected_owner="agent-b",
        actor_owner="agent-a",
        owner_source="lease",
    )
    attempts.flush(ledger.database)
    result = read(
        ledger.database.path,
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=Improvements(),
    )
    assert len(result["targets"]) == 2
    assert all(item["priority"] == "incident" for item in result["targets"])
    for kind in ("protected_data", "cross_owner_harm"):
        assert result["guardrails"][kind]["value"] is None
        assert result["guardrails"][kind]["known_value"] == 1


@pytest.mark.parametrize("boundary", ["ready", "selected_ready", "retarget_ready", "reuse"])
def test_boundary_snapshot_keeps_active_adapter_time_at_the_observation(
    ledger, managed, monkeypatch, boundary
):
    deployment = managed()
    database = ledger.database
    assert attempts.flush(database, 2)
    begin(
        database,
        instance=None if boundary == "selected_ready" else deployment.instance,
        deployment_uid=deployment.uid,
        target_revision=deployment.revision,
    )
    monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:01Z")
    prefix = "reuse" if boundary == "reuse" else "ready"
    with attempts.bound(database, "attempt"), attempts.application_call():
        assert attempts.flush(database, 2)
        monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:03Z")
        if boundary in {"ready", "selected_ready"}:
            # A selected candidate can be observed before instance projection.
            attempts.observe_ready(
                database,
                deployment.instance,
                SimpleNamespace(state="ready", revision=deployment.revision),
                uid=deployment.uid,
            )
            if boundary == "selected_ready":
                assert attempts.flush(database, 2)
                assert attempts.get(database, "attempt")["first_ready_at"] is None
                attempts.update_work(database, instance=deployment.instance)
                attempts.selected_ready(deployment)
        elif boundary == "retarget_ready":
            attempts.observe_retarget_ready(database, deployment, deployment.revision)
        else:

            @attempts.reuse_walk
            def walk():
                pass

            walk()
        assert attempts.flush(database, 2)
        observed = attempts.get(database, "attempt")
        assert observed[f"{prefix}_cobox_seconds"] == 1
        assert observed[f"{prefix}_adapter_seconds"] == 2
        monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:05Z")
    attempts.finish(database, "attempt", outcome="succeeded", at="2026-01-01T00:00:06Z")
    assert attempts.flush(database, 2)
    final = attempts.get(database, "attempt")
    assert final["timing_complete"]
    assert final[f"{prefix}_cobox_seconds"] == 1
    assert final["cobox_seconds"] == 2
    assert final["cobox_seconds"] - final[f"{prefix}_cobox_seconds"] == 1
