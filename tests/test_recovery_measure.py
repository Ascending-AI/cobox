"""Recovery evidence uses the reuse measure and preserves successful supervisors."""

import json
import signal
from datetime import timedelta

import pytest
from app_support import seed_fixture, submit_running
from test_attempts import begin
from test_improvements import evaluate
from test_improvements import recorded as recorded
from test_measure_evidence import evidence_row
from test_supervisor_recovery import recovery_case as recovery_case

from cobox.attempts import settle
from cobox.core import attempts
from cobox.core.improvements import Window, guardrails
from cobox.core.models import timestamp, utc_now
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import DeploymentHooks
from cobox.hangar.provision import Provisioner
from cobox.hangar.reuse import ReuseBlocked
from cobox.tower.jobs import JobManager


@pytest.mark.parametrize("with_fixture", [False, True])
@pytest.mark.parametrize("allowed", [False, True])
def test_named_recovery_records_accepted_and_refused_candidates(
    recovery_case, monkeypatch, adapter_overrides, tmp_path, with_fixture, allowed
):
    config, ledger, row = recovery_case
    fixture = seed_fixture(config, ledger, row.revision) if with_fixture else None
    if fixture:
        state = tmp_path / "attached-state.json"
        state.write_text("{}")
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET fixture_id=?,fixture_state_path=?,fixture_verification='ok',"
                "target_identity=?,target_migrations_tree=? WHERE instance=?",
                (fixture.id, str(state), fixture.identity, fixture.migrations_tree, row.instance),
            )
    if not allowed:
        adapter_overrides(
            **{
                "ready": {
                    "json": dict(
                        schema=1,
                        state="degraded",
                        configuration_fingerprint="sha256:fake",
                        configuration_default=True,
                    )
                },
                "recover check": {"exit_code": 2},
            }
        )
    monkeypatch.setattr("cobox.hangar.deploy.launch", lambda *args: None)
    begin(ledger.database)
    provisioner = Provisioner(config, ledger, Discovery(config))
    with attempts.bound(ledger.database, "attempt"):
        options = dict(
            fixture_id=fixture.id if fixture else None,
            revision=row.revision,
            source=config.repository,
            instance=row.instance,
            owner="owner",
            ttl="1h",
            wait=False,
        )
        if allowed:
            assert provisioner.choose_deployment(**options)["action"] == "recover"
        else:
            with pytest.raises(ReuseBlocked):
                provisioner.choose_deployment(**options)
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    candidates = [
        item for item in json.loads(record["reuse_candidates"]) if item["stage"] == "recover"
    ]
    assert candidates and all(item["refused"] is not allowed for item in candidates)
    assert all(item["uid"] == row.uid and item["relevant"] for item in candidates)
    assert record["rebuild_job_id"] is None
    if allowed:
        assert record["reuse_complete"] == 1 and record["reuse_finished_at"]


def test_successful_recovery_is_never_an_avoidable_rebuild(recorded):
    recorded["attempts"] = [evidence_row(recorded) | dict(path="recover")]
    result = evaluate(recorded)
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] == 0
    assert result["drivers"]["avoidable_rebuilds_by_cause"]["value"] == 0


def test_refused_recovery_evidence_can_witness_a_subsequent_rebuild(recorded):
    row = evidence_row(recorded)
    row["reuse_candidates"] = json.dumps(
        [dict(stage="recover", code="recovery_refused", refused=True, relevant=True)]
    )
    recorded["attempts"] = [row]
    result = evaluate(recorded)
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] == 13
    driver = result["drivers"]["avoidable_rebuilds_by_cause"]
    assert driver["value"] == 1
    assert driver["by_cause"]["recovery_refused"]["cobox_seconds"]["value"] == 13


@pytest.mark.parametrize("missing", [False, True])
def test_serving_supervisor_loss_keeps_attempt_out_of_failure_counts(
    config, ledger, managed, missing
):
    row = managed()
    start = timestamp(utc_now() - timedelta(minutes=1))
    begin(ledger.database, instance=row.instance, deployment_uid=row.uid, received_at=start)
    with attempts.bound(ledger.database, "attempt"):
        job = submit_running(
            ledger,
            config,
            job_class="build",
            owner="owner",
            argv=["sleep", "100"],
            deployment_instance=row.instance,
            detach=True,
            unit_name=row.unit_name,
        )
    ledger.release_job_slot(job.id)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    job = ledger.get_job(job.id)
    if missing:
        manager._record_lost_unit(job, "unit disappeared")
    else:
        manager._record_exit(job, 9, killed_by=signal.SIGKILL)
    settle(ledger, "attempt")
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == "succeeded"
    assert ledger.get_job(job.id).end_reason == "supervisor_stopped"
    window = Window(start, timestamp(utc_now() + timedelta(minutes=1)))
    guards, failures = guardrails([record], window, [])
    assert failures == []
    assert guards["false_failures"]["opportunities"] == 0
    assert guards["unactionable_failures"]["opportunities"] == 0
