"""The target list is a read-only API contract; no Cobox imports."""

import json
import sqlite3
import time
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest


def test_windowed_targets_claims_unknowns_and_durable_evidence(cobox):
    recorded = json.loads(
        (Path(__file__).parents[1] / "fixtures/improvements/ledger.json").read_text()
    )
    recorded["window"]["end"] = "2026-10-08T00:00:00Z"
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        origin = datetime(2026, 10, 1, tzinfo=UTC)
        for index in range(160):
            row = recorded["attempts"][-1] | dict(
                id=f"contract-{index:03}",
                owner=f"owner-{index}",
                received_at=(origin + timedelta(hours=index)).isoformat(),
                finished_at=(origin + timedelta(hours=index, seconds=1)).isoformat(),
                next_command="" if index >= 156 else "cobox events",
                recorder_pid=1,
                recorder_start="1",
                recorder_boot="recorded",
            )
            connection.execute(
                f"INSERT INTO attempt ({','.join(row)}) VALUES ({','.join('?' for _ in row)})",
                tuple(row.values()),
            )
        connection.execute(
            "UPDATE attempt_recording_epoch SET installed_at=?", (recorded["recording_started_at"],)
        )
        connection.execute(
            "INSERT INTO attempt_detail(attempt_id,argv) VALUES (?,?)",
            ("contract-000", "private-payload-31cf"),
        )
        connection.execute(
            "INSERT INTO attempt_diagnose(attempt_id,answer) VALUES (?,?)",
            ("contract-000", b"private-payload-31cf"),
        )
        connection.commit()
    cobox.start()
    params = recorded["window"]
    response = cobox.request("GET", "/api/improvement-targets", params=params)
    result = response.json()
    assert "Cobox-Attempt-Id" not in response.headers
    assert result["window"] == params
    assert result["measure"]["request_count"] == 0
    assert result["measure"]["agent_seconds_lost_per_request"]["value"] is None
    assert result["guardrails"]["protected_data"]["value"] is None
    assert result["guardrails"]["cross_owner_harm"]["value"] is None
    assert result["guardrails"]["false_failures"]["value"] is None
    assert result["guardrails"]["unactionable_failures"]["value"] == 4
    (target,) = result["targets"]
    assert target["cause"] == "guidance:submit_job:next_command"
    assert target["goal"] == "fail_fast"
    assert target["attempt_ids"] == [f"contract-{index}" for index in range(156, 160)]
    assert target["current"] == {"value": 4, "events": 4, "opportunities": 160}
    assert "private-payload-31cf" not in json.dumps(result)
    assert result["evaluations"]["unactionable_failures"]["status"] == "evaluated"
    assert cobox.request("GET", "/api/improvement-targets", params=params).json() == result
    assert (
        cobox.request(
            "GET", "/api/improvement-targets", params=params | {"claimed": target["cause"]}
        ).json()["targets"]
        == []
    )
    assert (
        cobox.request(
            "GET",
            "/api/improvement-targets",
            params={"start": "2026-10-01T00:00:01Z", "end": "2026-10-01T00:00:04Z"},
        ).json()["targets"]
        == []
    )
    thin_claim = cobox.request(
        "GET",
        "/api/improvement-targets",
        params=params | {"start": "2026-10-07T12:00:00Z", "claimed": target["cause"]},
    ).json()
    assert thin_claim["targets"] == []
    evaluation = thin_claim["evaluations"]["unactionable_failures"]
    assert evaluation["status"] == "evaluated"
    assert evaluation["causes"][target["cause"]]["claimed"] is True
    cobox.request("GET", "/api/improvement-targets", status=422)
    invalid = cobox.request(
        "GET", "/api/improvement-targets", status=400, params={"start": "invalid", "end": "invalid"}
    )
    assert "next:" in invalid.json()["detail"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        assert connection.execute("SELECT COUNT(*) FROM attempt").fetchone() == (160,)

    # Distinct per-job labels cannot turn a burst into independent events.
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE attempt SET received_at='2026-10-01T00:00:00Z',"
            "finished_at='2026-10-01T00:00:01Z'"
        )
        connection.commit()
    cobox.start()
    burst = cobox.request("GET", "/api/improvement-targets", params=params).json()
    assert burst["guardrails"]["unactionable_failures"]["value"] == 4
    assert burst["targets"] == []
    assert burst["evaluations"]["unactionable_failures"]["status"] == "insufficient_opportunities"

    # Constant failures across independent opportunities qualify without worsening.
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        for index in range(160):
            connection.execute(
                "UPDATE attempt SET next_command='',received_at=?,finished_at=? WHERE id=?",
                (
                    (origin + timedelta(hours=index)).isoformat(),
                    (origin + timedelta(hours=index, seconds=1)).isoformat(),
                    f"contract-{index:03}",
                ),
            )
        connection.commit()
    cobox.start()
    chronic = cobox.request("GET", "/api/improvement-targets", params=params).json()
    (target,) = chronic["targets"]
    assert target["current"]["value"] == target["current"]["events"] == 160
    assert target["qualification"] == "floor"
    assert target["attempt_count"] == 160
    assert len(target["attempt_ids"]) == chronic["bounds"]["evidence_ids"] == 100

    # Isolated validation occupies capacity and stays in guardrail totals.
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("UPDATE attempt SET owner='isolated:' || owner")
        connection.commit()
    cobox.start()
    validation = cobox.request("GET", "/api/improvement-targets", params=params).json()
    assert validation["guardrails"]["unactionable_failures"]["value"] == 160
    assert validation["targets"] == []
    assert validation["evaluations"]["unactionable_failures"]["opportunities"] == 0


def test_recorded_fallback_guidance_is_visible_without_private_detail(cobox):
    response = cobox.request(
        "POST",
        "/api/jobs",
        status=409,
        json={"class": "no-such-guidance-class", "owner": "guidance-contract", "argv": ["true"]},
    ).json()
    record = cobox.request("GET", f"/api/attempts/{response['attempt_id']}").json()
    assert record["outcome"] == "refused"
    assert record["reason_fallback"] == 0
    assert record["next_command_fallback"] == 1
    result = cobox.request(
        "GET",
        "/api/improvement-targets",
        params={
            "start": record["received_at"],
            "end": "9999-12-31T23:59:59Z",
        },
    ).json()
    guard = result["guardrails"]["unactionable_failures"]
    assert guard["value"] == guard["known_value"] == 1
    assert guard["attempt_ids"] == [record["id"]]
    assert result["targets"] == []
    assert result["evaluations"]["unactionable_failures"]["status"] == "insufficient_opportunities"
    cobox.request(
        "GET",
        "/api/improvement-targets",
        status=400,
        params={
            "start": "0001-01-01T00:00:00+14:00",
            "end": "2026-10-02T00:00:00Z",
        },
    )


@pytest.mark.parametrize("change", [{"timing_complete": 0}, {"finished_at": None, "outcome": None}])
def test_empty_reuse_walk_with_incomplete_recording_is_unknown(cobox, change):
    recorded = json.loads(
        (Path(__file__).parents[1] / "fixtures/improvements/ledger.json").read_text()
    )
    row = (
        recorded["attempts"][1]
        | dict(
            id="incomplete-walk",
            path="fresh",
            reuse_candidates="[]",
            reuse_complete=1,
            reuse_finished_at="2026-10-01T01:01:01Z",
            recorder_pid=1,
            recorder_start="1",
            recorder_boot="recorded",
        )
        | change
    )
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            f"INSERT INTO attempt ({','.join(row)}) VALUES ({','.join('?' for _ in row)})",
            tuple(row.values()),
        )
        connection.execute("UPDATE attempt_recording_epoch SET installed_at='2026-10-01T00:00:00Z'")
        connection.commit()
    cobox.start()
    result = cobox.request("GET", "/api/improvement-targets", params=recorded["window"]).json()
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] is None
    driver = result["drivers"]["avoidable_rebuilds_by_cause"]
    assert driver["value"] is None and driver["unknown_count"] == 1


@pytest.mark.parametrize(
    "stage,path,forced,cause",
    [
        ("share", "fresh", 13, "protected"),
        ("share", "retarget", 13, "protected"),
        ("retarget", "fresh", 0, "retarget:active"),
        ("retarget", "retarget", 0, "retarget:active"),
    ],
)
def test_measure_evidence_and_confirmed_incidents_survive_api_reads(
    cobox, stage, path, forced, cause
):
    recorded = json.loads(
        (Path(__file__).parents[1] / "fixtures/improvements/ledger.json").read_text()
    )
    row = dict(
        recorded["attempts"][1],
        id="recorded-build",
        path=path,
        queue_seconds=5,
        cobox_seconds=25,
        application_seconds=75,
        reuse_complete=1,
        reuse_candidates=json.dumps(
            [
                dict(
                    code="active" if stage == "retarget" else "protected",
                    refused=True,
                    relevant=True,
                    stage=stage,
                )
            ]
        ),
        reuse_finished_at="2026-10-01T01:01:01Z",
        reuse_cobox_seconds=2,
        reuse_queue_seconds=0,
        rebuild_job_id="recorded-job",
        first_ready_at="2026-10-01T01:02:00Z",
        ready_cobox_seconds=20,
        ready_queue_seconds=5,
        recorder_pid=1,
        recorder_start="1",
        recorder_boot="recorded",
    )
    recovered = row | dict(
        id="recovered-failure",
        target="earlier-request",
        outcome="failed",
        received_at="2026-09-30T23:59:00Z",
        finished_at="2026-10-01T00:01:00Z",
        first_ready_at=None,
        healthy_after_failure_at="2026-10-01T02:00:00Z",
        reason="readiness ceiling expired",
        reason_code="readiness_ceiling",
        reason_code_source="cobox",
        next_command="cobox show sample",
    )
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        for entry in (row, recovered):
            connection.execute(
                f"INSERT INTO attempt ({','.join(entry)}) VALUES ({','.join('?' for _ in entry)})",
                tuple(entry.values()),
            )
        connection.execute("UPDATE attempt_recording_epoch SET installed_at='2026-10-01T00:00:00Z'")
        for name in ("protected_data", "cross_owner_harm"):
            connection.execute(
                "INSERT INTO guardrail_incident VALUES (?,?,?,NULL,NULL)",
                (name, name, "2026-10-01T01:00:00Z"),
            )
        connection.execute(
            "INSERT INTO guardrail_incident_attribution VALUES "
            "('cross_owner_harm','cobox','agent-b','agent-a','lease',NULL)"
        )
        connection.commit()
    cobox.start()
    result = cobox.request("GET", "/api/improvement-targets", params=recorded["window"]).json()
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] == forced
    assert result["measure"]["parts"]["readiness_delay"]["value"] == 5
    assert result["measure"]["agent_seconds_lost_per_request"]["value"] == 10 + forced
    driver = result["drivers"]["avoidable_rebuilds_by_cause"]["by_cause"][cause]
    assert driver["outside_main_measure"] is (stage == "retarget")
    assert driver["cobox_seconds"]["value"] == 13
    assert result["guardrails"]["false_failures"]["value"] == 1
    assert result["guardrails"]["false_failures"]["attempt_ids"] == ["recovered-failure"]
    assert len(result["targets"]) == 2
    assert all(item["priority"] == "incident" for item in result["targets"])
    for name in ("protected_data", "cross_owner_harm"):
        assert result["guardrails"][name]["known_value"] == 1
        assert result["guardrails"][name]["value"] is None
    attempt = cobox.request("GET", "/api/attempts/recorded-build").json()
    assert json.loads(attempt["reuse_candidates"])[0]["stage"] == stage
    assert attempt["first_ready_at"] == row["first_ready_at"]


# One value per rejection branch: not a string, empty, over the size limit.
@pytest.mark.parametrize("identity", [42, "", "x" * 129])
def test_runtime_evidence_cannot_change_readiness(cobox, identity):
    cobox.discover_registered()
    overrides = json.loads(cobox.overrides.read_text())
    overrides["ready"]["json"].update(revision=cobox.revision, runtime_identity=identity)
    cobox.overrides.write_text(json.dumps(overrides))
    cobox.stop()
    cobox.start()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        row = cobox.request("GET", "/api/deployments/cf-probe").json()
        if row["revision"] == cobox.revision:
            assert row["state"] == "ready" and not row["adapter_unknown"]
            break
        time.sleep(0.1)
    else:
        raise AssertionError("runtime evidence changed the ready answer")


def test_blocked_evaluations_always_explain_the_missing_evidence(cobox):
    recorded = json.loads(
        (Path(__file__).parents[1] / "fixtures/improvements/ledger.json").read_text()
    )
    refused = recorded["attempts"][0] | dict(
        id="missing-attribution",
        owner="contract",
        target="one-request",
        reason_code=None,
        reason_code_source=None,
        next_command="",
        next_command_fallback=None,
    )
    success = recorded["attempts"][1] | dict(
        id="later-success", owner="contract", target="one-request"
    )
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        for row in (refused, success):
            row.update(recorder_pid=1, recorder_start="1", recorder_boot="recorded")
            connection.execute(
                f"INSERT INTO attempt ({','.join(row)}) VALUES ({','.join('?' for _ in row)})",
                tuple(row.values()),
            )
        connection.execute(
            "UPDATE attempt_recording_epoch SET installed_at=?", (recorded["recording_started_at"],)
        )
        connection.commit()
    cobox.start()
    result = cobox.request("GET", "/api/improvement-targets", params=recorded["window"]).json()
    assert result["measure"]["parts"]["failed_attempts"]["value"] > 0
    retry = result["evaluations"]["failed_attempts"]
    assert retry["status"] == "blocked"
    assert retry["reason"] == "failed-attempt loss has no reason code"
    assert retry["attempt_ids"] == ["missing-attribution"]
    guidance = result["evaluations"]["unactionable_failures"]
    assert guidance["status"] == "blocked"
    assert "provenance" in guidance["reason"]
    cause = guidance["causes"]["guidance:deploy:next_command"]
    assert cause["status"] == "blocked" and "provenance" in cause["reason"]
    for evaluation in result["evaluations"].values():
        for entry in [evaluation, *evaluation.get("causes", {}).values()]:
            if entry["status"] == "blocked":
                assert entry["reason"]


@pytest.mark.parametrize("scenario", ["retry", "exposure", "exposure-with-cause"])
def test_blocked_reasons_name_only_actual_blockers(cobox, scenario):
    recorded = json.loads(
        (Path(__file__).parents[1] / "fixtures/improvements/ledger.json").read_text()
    )
    failed, success = recorded["attempts"][:2]
    generic = failed | dict(id="generic", reason_code="command_exit", timing_complete=0)
    blocker = failed | dict(id="blocker", owner="other", reason_code=None)
    if scenario == "retry":
        rows = [
            generic,
            success,
            blocker,
            success | dict(id="other-success", owner="other"),
        ]
        measure = "failed_attempts"
        reason = "failed-attempt loss has no reason code"
        ids = ["blocker"]
    else:
        generic.update(received_at="2026-09-30T23:59:59Z", timing_complete=1)
        blocker.update(reason_fallback=None, reason_code="command_exit")
        rows = [generic, blocker]
        measure = "unactionable_failures"
        reason = "guidance fallback provenance is not recorded"
        ids = ["blocker"]
        if scenario == "exposure-with-cause":
            blocker.update(reason_code="fixture_check_unavailable", next_command="")
            reason += "; request exposure before the window is unknown"
            ids.append("generic")
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        for row in rows:
            row.update(recorder_pid=1, recorder_start="1", recorder_boot="recorded")
            connection.execute(
                f"INSERT INTO attempt ({','.join(row)}) VALUES ({','.join('?' for _ in row)})",
                tuple(row.values()),
            )
        connection.execute(
            "UPDATE attempt_recording_epoch SET installed_at=?", (recorded["recording_started_at"],)
        )
        connection.commit()
    cobox.start()
    result = cobox.request("GET", "/api/improvement-targets", params=recorded["window"]).json()
    evaluation = result["evaluations"][measure]
    assert evaluation["status"] == "blocked"
    assert evaluation["attempt_ids"] == ids
    assert evaluation["reason"] == reason
    assert evaluation["opportunities"] == 2
    assert result["targets"] == []


def test_adr0026_scoring_definitions_http_contract(cobox):
    """Black-box contract for all 5 ADR 0026 definitions over /api/improvement-targets."""
    recorded = json.loads(
        (Path(__file__).parents[1] / "fixtures/improvements/ledger.json").read_text()
    )
    base_success = recorded["attempts"][1] | dict(
        recorder_pid=1,
        recorder_start="1",
        recorder_boot="recorded",
    )
    base_refused = recorded["attempts"][0] | dict(
        recorder_pid=1,
        recorder_start="1",
        recorder_boot="recorded",
    )
    rows = [
        # Wrongful refusal ending a request (0 retry loss in main measure, visible in guardrail).
        base_refused
        | dict(
            id="adr26-wrongful-refusal",
            owner="agent-a",
            target="req-wrongful",
            received_at="2026-12-15T01:00:00Z",
            finished_at="2026-12-15T01:00:10Z",
            cobox_seconds=10,
            queue_seconds=0,
            false_failure_verdict="false_failure",
            false_failure_subtype="wrongful_refusal",
        ),
        # Workload non-zero exit -> real outcome.
        recorded["attempts"][5]
        | dict(
            id="adr26-real-exit",
            owner="agent-a",
            target="job-exit",
            received_at="2026-12-15T01:10:00Z",
            finished_at="2026-12-15T01:10:05Z",
            reason="tests failed",
            next_command="cobox job logs j1",
            reason_code="command_exit",
            exit_code=1,
            recorder_pid=1,
            recorder_start="1",
            recorder_boot="recorded",
        ),
        # Deadline failure with first_ready_at <= finished_at -> readiness_already_met.
        base_refused
        | dict(
            id="adr26-deadline-met",
            owner="agent-b",
            target="req-deadline",
            outcome="failed",
            path="fresh",
            reason_code="readiness_ceiling",
            received_at="2026-12-15T01:20:00Z",
            first_ready_at="2026-12-15T01:20:20Z",
            finished_at="2026-12-15T01:20:30Z",
            cobox_seconds=30,
            queue_seconds=0,
            reuse_complete=1,
            reuse_candidates="[]",
            reuse_finished_at="2026-12-15T01:20:05Z",
            reuse_cobox_seconds=5,
            reuse_queue_seconds=0,
            ready_cobox_seconds=20,
            ready_queue_seconds=0,
        ),
        # Contended rebuild (retarget:claim_refused) -> 0 forced_rebuilds, in contended driver.
        base_success
        | dict(
            id="adr26-contended",
            owner="agent-c",
            target="req-contended",
            path="fresh",
            received_at="2026-12-15T02:00:00Z",
            finished_at="2026-12-15T02:02:00Z",
            queue_seconds=5,
            cobox_seconds=25,
            application_seconds=75,
            reuse_complete=1,
            reuse_candidates=json.dumps(
                [
                    dict(
                        stage="retarget",
                        code="claim_refused",
                        refused=True,
                        relevant=True,
                        contention_cause="claim_race",
                    )
                ]
            ),
            reuse_finished_at="2026-12-15T02:00:05Z",
            reuse_cobox_seconds=2,
            reuse_queue_seconds=0,
            rebuild_job_id="job-contended",
            first_ready_at="2026-12-15T02:01:55Z",
            ready_cobox_seconds=20,
            ready_queue_seconds=5,
        ),
        # Busy flag alone -> avoidable miss charged to forced_rebuilds (13s).
        base_success
        | dict(
            id="adr26-busy-avoidable",
            owner="agent-d",
            target="req-busy",
            path="fresh",
            received_at="2026-12-15T03:00:00Z",
            finished_at="2026-12-15T03:02:00Z",
            queue_seconds=5,
            cobox_seconds=25,
            application_seconds=75,
            reuse_complete=1,
            reuse_candidates=json.dumps(
                [
                    dict(
                        stage="share",
                        code="busy",
                        refused=True,
                        relevant=True,
                        contention_cause="busy_flag_only",
                    )
                ]
            ),
            reuse_finished_at="2026-12-15T03:00:05Z",
            reuse_cobox_seconds=2,
            reuse_queue_seconds=0,
            rebuild_job_id="job-busy",
            first_ready_at="2026-12-15T03:01:55Z",
            ready_cobox_seconds=20,
            ready_queue_seconds=5,
        ),
    ]
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        for row in rows:
            connection.execute(
                f"INSERT INTO attempt ({','.join(row)}) VALUES ({','.join('?' for _ in row)})",
                tuple(row.values()),
            )
        connection.execute("UPDATE attempt_recording_epoch SET installed_at='2026-12-14T00:00:00Z'")
        connection.execute(
            "INSERT INTO scoring_coverage(part, started_at, verified) VALUES "
            "('forced_rebuilds', '2026-12-15T00:00:00Z', 1)"
        )
        # Confirmed Cobox-caused cross-owner harm + non-Cobox & same-owner exclusions.
        connection.execute(
            "INSERT INTO guardrail_incident VALUES "
            "('inc-cobox','cross_owner_harm','2026-12-15T04:00:00Z','adr26-contended','evicted')"
        )
        connection.execute(
            "INSERT INTO guardrail_incident_attribution VALUES "
            "('inc-cobox','cobox','agent-z','agent-c','lease',NULL)"
        )
        connection.execute(
            "INSERT INTO guardrail_incident VALUES "
            "('inc-same','cross_owner_harm','2026-12-15T04:05:00Z',NULL,'self')"
        )
        connection.execute(
            "INSERT INTO guardrail_incident_attribution VALUES "
            "('inc-same','cobox','agent-c','agent-c','lease',NULL)"
        )
        connection.execute(
            "INSERT INTO harm_disruption VALUES "
            "('dis-ext','2026-12-15T04:10:00Z','external','agent-z',NULL,'job_claim',NULL,'oom')"
        )
        # Transient degraded flip is a health event, not a false failure.
        connection.execute(
            "INSERT INTO event(ts,kind,subject,message) VALUES "
            "('2026-12-15T01:30:00Z','deployment.degraded','sample','transient blip')"
        )
        connection.commit()
    cobox.start()

    # Window starting at/after all coverage starts (2026-12-15T00:00:00Z):
    covered = cobox.request(
        "GET",
        "/api/improvement-targets",
        params={"start": "2026-12-15T00:00:00Z", "end": "2026-12-16T00:00:00Z"},
    ).json()
    # 1. Protected data: empty inventory -> known zero from recorded date.
    assert covered["guardrails"]["protected_data"]["value"] == 0
    assert covered["guardrails"]["protected_data"]["lower_bound"] is False
    assert covered["guardrails"]["protected_data"]["inventory"] == []
    assert covered["evaluations"]["protected_data"]["status"] == "evaluated"

    # 2. Cross-owner harm: 1 confirmed Cobox-caused (lower bound), others excluded.
    coh = covered["guardrails"]["cross_owner_harm"]
    assert coh["value"] is None
    assert coh["known_value"] == 1
    assert coh["lower_bound"] is True
    assert coh["excluded_by_cause"] == {"external": 1, "same_owner": 1}
    assert coh["by_owner_source"] == {"lease": 1}
    assert [t["incident_id"] for t in covered["targets"] if t["priority"] == "incident"] == [
        "inc-cobox"
    ]

    # 3. False failure: 2 false failures (wrongful_refusal + readiness_already_met), 1 real exit.
    ff = covered["guardrails"]["false_failures"]
    assert ff["value"] == 2
    assert ff["real_outcome_count"] == 1
    assert ff["unknown_count"] == 0
    assert ff["subtypes"]["wrongful_refusal"]["value"] == 1
    assert ff["subtypes"]["wrongful_refusal"]["attempt_ids"] == ["adr26-wrongful-refusal"]
    assert ff["subtypes"]["readiness_already_met"]["attempt_ids"] == ["adr26-deadline-met"]
    assert ff["health_events"] == {"degraded_flips": 1}
    assert covered["drivers"]["health_events"] == {"degraded_flips": 1}

    # 4. Contended reuse: busy charges forced_rebuilds (13s); claim_refused -> contended driver.
    assert covered["measure"]["parts"]["forced_rebuilds"]["value"] == 13
    contended = covered["drivers"]["contended_rebuilds_by_cause"]
    assert contended["value"] == 1
    assert contended["by_cause"]["retarget:claim_refused"]["cobox_seconds"]["value"] == 13
    assert contended["by_cause"]["retarget:claim_refused"]["contention_cause"] == "claim_race"

    # 5. Coverage starts: combined published over 2026-12-15..16, null over 2026-12-14..16.
    assert covered["coverage"]["combined_started_at"] == "2026-12-15T00:00:00Z"
    assert covered["measure"]["agent_seconds_lost_per_request"]["value"] is not None

    earlier = cobox.request(
        "GET",
        "/api/improvement-targets",
        params={"start": "2026-12-14T12:00:00Z", "end": "2026-12-16T00:00:00Z"},
    ).json()
    assert earlier["measure"]["parts"]["queued_or_held"]["value"] == 10
    assert earlier["measure"]["parts"]["forced_rebuilds"]["value"] is None
    assert earlier["measure"]["parts"]["forced_rebuilds"]["known_value"] == 13
    assert earlier["measure"]["agent_seconds_lost_per_request"]["value"] is None
    assert earlier["measure"]["agent_seconds_lost_per_request"]["coverage_start"] == (
        "2026-12-15T00:00:00Z"
    )

    # Malformed scoring_coverage timestamp returns HTTP 200 with unverified coverage, never 500.
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE scoring_coverage SET started_at='malformed-ts' WHERE part='forced_rebuilds'"
        )
        connection.commit()
    cobox.start()
    malformed = cobox.request(
        "GET",
        "/api/improvement-targets",
        params={"start": "2026-12-15T00:00:00Z", "end": "2026-12-16T00:00:00Z"},
    ).json()
    assert malformed["coverage"]["parts"]["forced_rebuilds"]["started_at"] is None
    assert malformed["coverage"]["combined_started_at"] is None
    assert malformed["measure"]["parts"]["forced_rebuilds"]["value"] is None
