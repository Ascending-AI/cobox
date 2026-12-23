import copy
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import groupby
from pathlib import Path

import pytest

from cobox.core.config import Improvements
from cobox.core.improvements import (
    Window,
    compute,
    qualifies,
    read,
    requests,
)


@pytest.fixture
def recorded():
    return json.loads((Path(__file__).parent / "fixtures/improvements/ledger.json").read_text())


def evaluate(recorded, **kwargs):
    return compute(
        recorded["attempts"],
        recorded["jobs"],
        window=Window(**recorded["window"]),
        settings=Improvements(),
        recording_started_at=recorded["recording_started_at"],
        **kwargs,
    )


def test_parts_use_recorded_time_exclude_application_and_do_not_double_count_queue(recorded):
    result = evaluate(recorded)
    measure = result["measure"]
    assert measure["request_count"] == 3
    retry, abandoned, fresh = measure["requests"]
    assert retry["attempt_ids"] == ["retry-1", "retry-2"]
    assert retry["parts"]["queued_or_held"]["value"] == 10
    assert retry["parts"]["failed_attempts"]["value"] == 30
    assert retry["application_seconds"]["value"] == 100
    assert retry["parts"]["forced_rebuilds"]["value"] == 0
    assert retry["agent_seconds_lost"]["value"] is None
    assert retry["agent_seconds_lost"]["known_value"] == 40
    assert abandoned["outcome"] == "closed"
    assert abandoned["parts"]["failed_attempts"]["value"] == 0
    assert fresh["parts"]["forced_rebuilds"]["value"] is None
    assert "refused reusable candidate" in fresh["parts"]["forced_rebuilds"]["reason"]
    assert "real readiness" in fresh["parts"]["readiness_delay"]["reason"]
    assert measure["application_seconds"]["value"] == 140
    assert measure["parts"]["queued_or_held"]["value"] == 16
    assert measure["agent_seconds_lost_per_request"]["value"] is None


def test_failed_attempt_removes_both_application_and_its_already_counted_queue(recorded):
    row = recorded["attempts"][0]
    row.update(outcome="failed", queue_seconds=5, application_seconds=20, cobox_seconds=10)
    parts = evaluate(recorded)["measure"]["requests"][0]["parts"]
    assert parts["queued_or_held"]["value"] == 15
    assert parts["failed_attempts"]["value"] == 5


def test_abandonment_and_refusal_are_kept_in_denominator(recorded):
    recorded["attempts"] = [recorded["attempts"][0]]
    result = evaluate(recorded)["measure"]
    assert result["request_count"] == 1
    assert result["requests"][0]["outcome"] == "closed"
    assert result["agent_seconds_lost_per_request"]["value"] == 0


@pytest.mark.parametrize(
    "change",
    [{"timing_complete": 0}, {"finished_at": None}, {"queue_seconds": None}, {"queue_seconds": -1}],
)
def test_incomplete_timing_is_unknown(recorded, change):
    recorded["attempts"][0].update(change)
    queue = evaluate(recorded)["measure"]["requests"][0]["parts"]["queued_or_held"]
    assert queue["value"] is None and queue["reason"]


def test_concurrent_attempts_cannot_turn_scalar_timings_into_disjoint_intervals(recorded):
    recorded["attempts"][1]["received_at"] = "2026-10-01T01:00:01Z"
    result = evaluate(recorded)["measure"]["requests"][0]
    assert result["parts"]["queued_or_held"]["value"] is None
    assert result["parts"]["failed_attempts"]["value"] is None
    assert result["application_seconds"]["value"] is None


def test_queue_and_application_overlap_cannot_be_subtracted_as_disjoint(recorded):
    recorded["attempts"][0].update(queue_seconds=10, cobox_seconds=5)
    result = evaluate(recorded)["measure"]["requests"][0]
    assert result["parts"]["failed_attempts"]["value"] is None


@pytest.mark.parametrize("outcome", ["failed", "succeeded"])
def test_roundoff_between_queue_and_cobox_time_is_not_a_contradiction(recorded, outcome):
    row = recorded["attempts"][0]
    row.update(outcome=outcome, queue_seconds=1.00000000000005, cobox_seconds=1)
    result = evaluate(recorded)["measure"]["requests"][0]
    assert result["parts"]["queued_or_held"]["value"] == pytest.approx(
        1 if outcome == "succeeded" else 11
    )
    assert result["parts"]["failed_attempts"]["value"] == 0


def test_guards_are_not_inferred_from_near_misses_external_stops_or_later_success(recorded):
    guards = evaluate(recorded)["guardrails"]
    for name in ("protected_data", "cross_owner_harm", "false_failures"):
        assert guards[name]["value"] is None and guards[name]["reason"]
    assert guards["unactionable_failures"]["value"] == 2
    assert guards["unactionable_failures"]["attempt_ids"] == ["no-next", "no-reason"]
    assert guards["unactionable_failures"]["opportunities"] == 4
    # The reason code is useful attribution, but its absence is not a missing reason.
    recorded["attempts"][-1]["next_command"] = "cobox events"
    assert evaluate(recorded)["guardrails"]["unactionable_failures"]["value"] == 1


def test_drivers_clip_wait_at_both_window_edges_and_include_cancelled_queues(recorded):
    result = evaluate(recorded)["drivers"]
    assert result["queue_wait_by_class"] == {
        "build": {"jobs": 2, "seconds": 20.0},
        "eval": {"jobs": 1, "seconds": 7.0},
    }
    for name in ("avoidable_rebuilds_by_cause", "idle_capacity_while_waited"):
        assert result[name]["value"] is None and result[name]["reason"]


def test_window_is_pure_and_does_not_use_future_success_or_wall_clock(recorded, monkeypatch):
    before = copy.deepcopy(recorded)
    recorded["window"]["end"] = "2026-10-01T01:01:00Z"
    first = evaluate(recorded)

    class OtherClock(datetime):
        @classmethod
        def now(cls, *args, **kwargs):
            return datetime(1900, 1, 1, tzinfo=UTC)

    monkeypatch.setattr("cobox.core.improvements.datetime", OtherClock)
    assert first == evaluate(recorded)
    request = first["measure"]["requests"][0]
    assert request["outcome"] == "pending"
    assert request["parts"]["failed_attempts"]["value"] is None
    assert recorded["attempts"] == before["attempts"]
    assert first["guardrails"]["unactionable_failures"]["opportunities"] == 1

    # Exercise the all-finished idle closure too, with a queued job crossing end.
    recorded["attempts"] = before["attempts"][:1]
    recorded["window"] = before["window"]
    early_clock = evaluate(recorded)
    assert early_clock["measure"]["requests"][0]["outcome"] == "closed"

    class LaterClock(datetime):
        @classmethod
        def now(cls, *args, **kwargs):
            return datetime(2100, 1, 1, tzinfo=UTC)

    monkeypatch.setattr("cobox.core.improvements.datetime", LaterClock)
    assert evaluate(recorded) == early_clock


def test_grouping_preserves_prior_context_but_only_selects_request_arrivals_in_window(recorded):
    rows = recorded["attempts"][:2]
    rows[0]["received_at"] = "2026-09-30T23:59:59Z"
    rows[0]["finished_at"] = "2026-10-01T00:00:10Z"
    rows[1]["received_at"] = "2026-10-01T00:00:11Z"
    assert requests(rows, Window(**recorded["window"])) == []


def test_grouping_matches_ledger_view_including_success_and_idle_boundaries(recorded, ledger):
    rows = recorded["attempts"][:2]
    more = []
    for index, stamp in enumerate(("01:02:27", "02:02:27", "02:02:28")):
        row = dict(
            rows[0],
            id=f"boundary-{index}",
            received_at=f"2026-10-01T{stamp}Z",
            finished_at=f"2026-10-01T{stamp}Z",
        )
        more.append(row)
    rows += more
    rows += [dict(rows[0], id="other-owner", owner="other")]
    with ledger.database.transaction() as c:
        for row in rows:
            row = row | dict(recorder_pid=1, recorder_start="1", recorder_boot="test")
            c.execute(
                f"INSERT INTO attempt ({','.join(row)}) VALUES ({','.join('?' for _ in row)})",
                tuple(row.values()),
            )
        expected = dict(c.execute("SELECT attempt_id, request_id FROM request_attempt"))
    groups = requests(rows, Window(**recorded["window"]))
    assert {row["id"]: group[0]["id"] for group in groups for row in group} == expected


def test_empty_window_keeps_unknowns_and_has_no_targets(recorded):
    recorded["window"] = dict(start="2026-10-03T00:00:00Z", end="2026-10-04T00:00:00Z")
    result = evaluate(recorded)
    assert result["targets"] == []
    assert result["measure"]["request_count"] == 0
    assert result["measure"]["agent_seconds_lost_per_request"]["value"] is None


def points(values, events=4, size=20):
    return [dict(value=value, events=events, opportunities=size) for value in values]


def test_chronic_causes_and_rises_each_qualify(recorded):
    candidate = recorded["candidate"]
    assert qualifies(candidate, points([20] * 7), points([20])[0], Improvements(), ())
    # Below the absolute floor, a rise can still be distinct from stable history.
    settings = replace(Improvements(), guardrail_floor_events=10)
    assert qualifies(candidate, points([0] * 7), points([4])[0], settings, ())
    assert not qualifies(candidate, points([4] * 7), points([4])[0], settings, ())
    assert not qualifies(candidate, points([0] * 6), points([4])[0], settings, ())


@pytest.mark.parametrize(
    "change",
    [
        {"attributable": False},
        {"reproducible": False},
        {"attempt_ids": []},
        {"goal": "invented goal"},
        {"measure": "queue_wait_by_class"},
    ],
)
def test_each_routine_qualification_criterion_is_required(recorded, change):
    assert not qualifies(
        recorded["candidate"] | change, points([0] * 7), points([4])[0], Improvements(), ()
    )


def test_floors_distinct_events_equal_exposure_and_claims(recorded):
    candidate = recorded["candidate"] | dict(measure="failed_attempts", goal="usable_box")
    assert qualifies(candidate, [], points([61])[0], Improvements(), ())
    assert not qualifies(candidate, [], points([60])[0], Improvements(), ())
    assert not qualifies(candidate, [], points([1000], events=2)[0], Improvements(), ())
    assert not qualifies(candidate, [], points([61])[0], Improvements(), [candidate["cause"]])
    settings = replace(Improvements(), loss_floor_seconds=1000)
    assert not qualifies(candidate, points([0] * 7), points([61], size=10)[0], settings, ())


def rate_history(recorded, *, count=160, chronic=False):
    prototype = recorded["attempts"][-1]
    origin = datetime(2026, 10, 1, tzinfo=UTC)
    recorded["window"]["end"] = (origin + timedelta(hours=count + 1)).isoformat()
    return [
        prototype
        | dict(
            id=f"rate-{index:03}",
            owner=f"owner-{index}",
            received_at=(origin + timedelta(hours=index)).isoformat(),
            finished_at=(origin + timedelta(hours=index, seconds=1)).isoformat(),
            next_command="" if chronic or index >= count - 4 else "cobox events",
        )
        for index in range(count)
    ]


def loss_history(recorded, code="fixture_check_unavailable"):
    failed, succeeded = recorded["attempts"][:2]
    origin = datetime(2026, 10, 1, tzinfo=UTC)
    recorded["window"]["end"] = (origin + timedelta(hours=161)).isoformat()
    rows = []
    for index in range(160):
        arrived = origin + timedelta(hours=index)
        if index >= 156:
            rows.append(
                failed
                | dict(
                    id=f"failed-{index}",
                    owner=f"owner-{index}",
                    target=f"target-{index}",
                    reason_code=code,
                    received_at=arrived.isoformat(),
                    finished_at=(arrived + timedelta(seconds=100)).isoformat(),
                    cobox_seconds=100,
                    elapsed_seconds=100,
                )
            )
        rows.append(
            succeeded
            | dict(
                id=f"success-{index}",
                owner=f"owner-{index}",
                target=f"target-{index}",
                received_at=(arrived + timedelta(seconds=101)).isoformat(),
                finished_at=(arrived + timedelta(seconds=216)).isoformat(),
            )
        )
    return rows


def test_guardrail_target_carries_replay_ids_goal_and_evaluation(recorded):
    recorded["attempts"] = rate_history(recorded)
    result = evaluate(recorded)
    (target,) = result["targets"]
    assert target["cause"] == "guidance:submit_job:next_command"
    assert target["attempt_ids"] == [f"rate-{index}" for index in range(156, 160)]
    assert target["goal"] == "fail_fast" and target["goal_name"]
    assert target["current"] == dict(value=4, events=4, opportunities=160)
    assert len(target["baseline"]) == 7
    assert result["evaluations"]["unactionable_failures"]["status"] == "evaluated"
    assert evaluate(recorded, claimed=[target["cause"]])["targets"] == []


def test_constant_bad_guidance_is_not_routine_noise(recorded):
    recorded["attempts"] = rate_history(recorded, chronic=True)
    (target,) = evaluate(recorded)["targets"]
    assert target["current"]["value"] == 160
    assert target["current"]["events"] == 160
    assert target["qualification"] == "floor"
    assert target["attempt_count"] == 160 and len(target["attempt_ids"]) == 100


@pytest.mark.parametrize("same_pair", [True, False])
def test_one_burst_or_one_owner_target_pair_cannot_be_a_target(recorded, same_pair):
    rows = rate_history(recorded, chronic=True)
    for index, row in enumerate(rows):
        row.update(owner="one-owner", target="one-pair" if same_pair else f"pair-{index}")
        if not same_pair:
            arrived = datetime(2026, 10, 1, tzinfo=UTC) + timedelta(seconds=index)
            row.update(received_at=arrived.isoformat(), finished_at=arrived.isoformat())
    recorded["attempts"] = rows
    result = evaluate(recorded)
    assert result["guardrails"]["unactionable_failures"]["value"] == 160
    assert result["targets"] == []
    assert result["evaluations"]["unactionable_failures"]["status"] == "insufficient_opportunities"


def test_one_burst_with_a_different_label_for_every_job_cannot_qualify(recorded):
    rows = rate_history(recorded, count=4, chronic=True)
    origin = datetime(2026, 10, 1, tzinfo=UTC)
    for index, row in enumerate(rows):
        arrived = origin + timedelta(seconds=index)
        row.update(received_at=arrived.isoformat(), finished_at=arrived.isoformat())
    recorded["attempts"] = rows
    result = evaluate(recorded)
    assert result["guardrails"]["unactionable_failures"]["value"] == 4
    assert result["targets"] == []


def test_a_cause_recurring_within_the_session_gap_keeps_qualifying(recorded):
    rows = rate_history(recorded, count=100, chronic=True)
    origin = datetime(2026, 10, 1, tzinfo=UTC)
    for index, row in enumerate(rows):
        arrived = origin + timedelta(minutes=59 * index)
        row.update(received_at=arrived.isoformat(), finished_at=arrived.isoformat())
    recorded["attempts"] = rows
    result = evaluate(recorded)
    assert [target["cause"] for target in result["targets"]] == [
        f"guidance:{rows[0]['kind']}:next_command"
    ]


@pytest.mark.parametrize(
    "code,source",
    [
        ("stopped_externally", "cobox"),
        ("stopped_by_cobox", "cobox"),
        ("adapter_unknown", "cobox"),
        ("some_refusal", "adapter"),
        ("command_exit", "cobox"),
    ],
)
def test_stops_and_adapter_refusals_are_not_guidance_targets(recorded, code, source):
    rows = rate_history(recorded, chronic=True)
    for row in rows:
        row.update(reason_code=code, reason_code_source=source)
    recorded["attempts"] = rows
    result = evaluate(recorded)
    assert result["guardrails"]["unactionable_failures"]["value"] == 160
    assert result["targets"] == []


def test_other_box_traffic_cannot_chain_a_causes_time_separated_events(recorded):
    rows = rate_history(recorded, count=8)
    for index, row in enumerate(rows):
        # Same owner, different targets: healthy arrivals halfway between failures.
        arrived = datetime(2026, 10, 1, tzinfo=UTC) + timedelta(minutes=30 * index)
        row.update(
            owner="one-owner",
            target=f"job-{index}",
            received_at=arrived.isoformat(),
            finished_at=arrived.isoformat(),
            next_command="" if index % 2 == 0 else "cobox events",
        )
    recorded["attempts"] = rows
    (target,) = evaluate(recorded)["targets"]
    assert target["current"] == dict(value=4, events=4, opportunities=8)


@pytest.mark.parametrize(
    "code", ["command_exit", "refused", "request_refused", "unknown", "error", "app_refused"]
)
def test_generic_application_failures_count_in_guardrail_but_cannot_qualify(recorded, code):
    rows = rate_history(recorded, count=4, chronic=True)
    for row in rows:
        row.update(reason_code=code, reason="command exited with status 1")
    recorded["attempts"] = rows
    result = evaluate(recorded)
    assert result["guardrails"]["unactionable_failures"]["value"] == 4
    assert result["targets"] == []
    assert result["evaluations"]["unactionable_failures"]["causes"] == {}
    # Generic events cannot supply the floor or event count to a known Cobox cause.
    rows[-1].update(reason_code="no_deployment_slot", reason_code_source="cobox")
    assert evaluate(recorded)["targets"] == []


@pytest.mark.parametrize("validation_count", [2, 4])
def test_isolated_validation_stays_in_guardrails_but_not_target_evidence(
    recorded, validation_count
):
    rows = rate_history(recorded, count=4, chronic=True)
    for row in rows[:validation_count]:
        row["owner"] = "isolated:" + row["owner"]
    recorded["attempts"] = rows
    result = evaluate(recorded)
    assert result["guardrails"]["unactionable_failures"]["value"] == 4
    assert result["targets"] == []
    assert result["evaluations"]["unactionable_failures"]["opportunities"] == 4 - validation_count


def test_isolated_validation_cannot_qualify_retry_loss(recorded):
    rows = loss_history(recorded)
    for row in rows:
        row["owner"] = "isolated:" + row["owner"]
    recorded["attempts"] = rows
    result = evaluate(recorded)
    assert result["measure"]["parts"]["failed_attempts"]["value"] == 400
    assert result["targets"] == []
    assert result["evaluations"]["failed_attempts"]["opportunities"] == 0


def test_many_retries_of_one_request_cannot_qualify_a_loss_cause(recorded):
    failed, success = recorded["attempts"][:2]
    origin = datetime(2026, 10, 1, tzinfo=UTC)
    rows = [
        failed
        | dict(
            id=f"retry-{index}",
            received_at=(origin + timedelta(seconds=index * 31)).isoformat(),
            finished_at=(origin + timedelta(seconds=index * 31 + 30)).isoformat(),
        )
        for index in range(20)
    ]
    rows.append(
        success
        | dict(
            received_at=(origin + timedelta(seconds=621)).isoformat(),
            finished_at=(origin + timedelta(seconds=740)).isoformat(),
        )
    )
    recorded["attempts"] = rows
    result = evaluate(recorded)
    assert result["measure"]["parts"]["failed_attempts"]["value"] == 600
    assert result["targets"] == []


@pytest.mark.parametrize(
    "code", ["fixture_check_unavailable", "no_deployment_slot", "inputs_changed", "port_collision"]
)
def test_any_stable_cobox_code_qualifies_from_known_retry_loss(recorded, code):
    recorded["attempts"] = loss_history(recorded, code)
    result = evaluate(recorded)
    (target,) = result["targets"]
    assert target["cause"] == "retry:" + code
    assert target["current"] == dict(value=400, events=4, opportunities=160)
    assert len(target["attempt_ids"]) == 8 and "success-159" in target["attempt_ids"]
    assert result["measure"]["agent_seconds_lost_per_request"]["value"] is None


@pytest.mark.parametrize(
    "code",
    ["command_exit", "stopped_externally", "stopped_by_cobox", "adapter_refused", "adapter_check"],
)
def test_generic_stops_and_adapter_codes_are_not_cobox_loss_causes(recorded, code):
    recorded["attempts"] = loss_history(recorded, code)
    assert evaluate(recorded)["targets"] == []


def test_null_cause_does_not_hide_other_known_loss_targets(recorded):
    rows = loss_history(recorded)
    # Add an unrelated unclassified loss in a baseline request.
    failed = dict(
        rows[-2],
        id="unclassified",
        owner=rows[0]["owner"],
        target=rows[0]["target"],
        received_at="2026-10-01T00:00:00Z",
        finished_at="2026-10-01T00:01:40Z",
        reason_code=None,
    )
    recorded["attempts"] = [failed, *rows]
    result = evaluate(recorded)
    assert result["targets"][0]["cause"] == "retry:fixture_check_unavailable"
    evaluation = result["evaluations"]["failed_attempts"]
    assert evaluation["status"] == "blocked" and evaluation["attempt_ids"] == ["unclassified"]
    assert evaluation["causes"]["retry:fixture_check_unavailable"]["status"] == "evaluated"


def test_unknown_timing_names_affected_attempts_and_preserves_other_causes(recorded):
    rows = loss_history(recorded)
    rows[-2]["timing_complete"] = 0
    recorded["attempts"] = rows
    result = evaluate(recorded)
    # Three known independent requests still establish the chronic floor.
    assert result["targets"][0]["current"]["value"] == 300
    assert result["evaluations"]["failed_attempts"]["attempt_ids"] == ["failed-159"]
    for row in rows:
        if row["outcome"] == "refused":
            row["timing_complete"] = 0
    result = evaluate(recorded)
    assert result["targets"] == []
    assert result["evaluations"]["failed_attempts"]["status"] == "blocked"
    assert len(result["evaluations"]["failed_attempts"]["attempt_ids"]) == 4


def test_blank_fallback_and_exit_only_guidance_is_missing_and_legacy_is_unknown(recorded):
    rows = rate_history(recorded, count=4)
    rows[0].update(reason="checkout is dirty", next_command="cobox events", next_command_fallback=1)
    rows[1].update(
        reason="command exited with status 1",
        next_command="cobox job show job",
        next_command_fallback=0,
    )
    rows[2].update(
        reason="request refused",
        next_command="cobox events",
        reason_fallback=1,
        next_command_fallback=1,
    )
    rows[3].update(
        reason="specific reason",
        next_command="specific fix",
        reason_fallback=None,
        next_command_fallback=None,
    )
    recorded["attempts"] = rows
    result = evaluate(recorded)
    guard = result["guardrails"]["unactionable_failures"]
    assert guard["value"] is None and guard["known_value"] == 3
    assert guard["unknown_attempt_ids"] == ["rate-003"]
    assert result["evaluations"]["unactionable_failures"]["status"] == "blocked"
    assert result["evaluations"]["unactionable_failures"]["attempt_ids"] == ["rate-003"]


def test_caller_cancellations_are_neither_retry_loss_nor_guardrail_failures(recorded):
    recorded["attempts"][0]["outcome"] = "cancelled"
    result = evaluate(recorded)
    assert result["measure"]["requests"][0]["parts"]["failed_attempts"]["value"] == 0
    assert result["guardrails"]["unactionable_failures"]["opportunities"] == 3


@pytest.mark.parametrize("path", [None, "retarget", "capture", "select", "refused", "unrecognised"])
def test_unproven_rebuilds_are_unknown(recorded, path):
    recorded["attempts"] = [dict(recorded["attempts"][1], path=path)]
    part = evaluate(recorded)["measure"]["requests"][0]["parts"]["forced_rebuilds"]
    assert part["value"] is None and part["reason"]


def test_successful_queue_cannot_overlap_application_time(recorded):
    recorded["attempts"][1].update(queue_seconds=20, cobox_seconds=15)
    assert evaluate(recorded)["measure"]["parts"]["queued_or_held"]["value"] is None


def test_exact_end_is_outside_both_measure_and_guardrail_outcomes(recorded):
    recorded["window"]["end"] = recorded["attempts"][0]["finished_at"]
    result = evaluate(recorded)
    assert result["measure"]["requests"][0]["outcome"] == "pending"
    assert result["measure"]["requests"][0]["parts"]["queued_or_held"]["value"] is None
    assert result["guardrails"]["unactionable_failures"]["opportunities"] == 0


def test_window_before_recording_began_is_unknown_with_lower_bound(recorded):
    recorded["recording_started_at"] = "2026-10-01T02:00:00Z"
    result = evaluate(recorded)
    assert result["measure"]["parts"]["queued_or_held"]["value"] is None
    assert result["measure"]["parts"]["queued_or_held"]["known_value"] == 16
    assert result["guardrails"]["unactionable_failures"]["value"] is None
    assert result["evaluations"]["failed_attempts"]["reason"]
    recorded["attempts"] = []
    result = evaluate(recorded)
    assert result["measure"]["parts"]["failed_attempts"]["value"] is None
    assert result["guardrails"]["unactionable_failures"]["value"] is None


def test_every_confirmed_incident_including_unknown_causes_reaches_compute(recorded):
    incidents = [
        dict(
            id=id,
            guardrail=guardrail,
            occurred_at="2026-10-01T01:00:00Z",
            attempt_id=f"attempt-{id}",
            cause=cause,
        )
        for id, guardrail, cause in [
            ("one", "protected_data", "same-cause"),
            ("two", "protected_data", "same-cause"),
            ("three", "cross_owner_harm", None),
        ]
    ]
    incidents[2].update(
        caused_by="cobox",
        affected_owner="agent-b",
        actor_owner="agent-a",
        owner_source="lease",
    )
    recorded["attempts"] = rate_history(recorded)
    result = evaluate(recorded, incidents=incidents)
    assert [item["priority"] for item in result["targets"]] == ["incident"] * 3 + ["routine"]
    assert {item["incident_id"] for item in result["targets"][:3]} == {"one", "two", "three"}
    assert not result["targets"][0]["attributable"]
    assert result["guardrails"]["protected_data"]["known_value"] == 2
    claimed = [result["targets"][0]["cause"]]
    assert len(evaluate(recorded, incidents=incidents, claimed=claimed)["targets"]) == 3


def insert_rows(ledger, rows):
    recorder = dict(recorder_pid=1, recorder_start="1", recorder_boot="test")
    with ledger.database.transaction() as connection:
        # Consecutive rows with the same columns share one statement, in insertion order.
        for columns, group in groupby((row | recorder for row in rows), key=tuple):
            placeholders = ",".join("?" for _ in columns)
            connection.executemany(
                f"INSERT INTO attempt ({','.join(columns)}) VALUES ({placeholders})",
                (tuple(row.values()) for row in group),
            )
        connection.execute("UPDATE attempt_recording_epoch SET installed_at='2026-10-01T00:00:00Z'")


def test_read_only_boundary_denies_writes_and_never_reads_private_payloads(
    recorded, ledger, monkeypatch
):
    rows = rate_history(recorded)
    insert_rows(ledger, rows)
    secret = "payload-sentinel-4f08c6"
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO attempt_detail(attempt_id,argv) VALUES (?,?)", (rows[0]["id"], secret)
        )
        connection.execute(
            "INSERT INTO attempt_diagnose(attempt_id,answer) VALUES (?,?)",
            (rows[0]["id"], secret.encode()),
        )
    connect = sqlite3.connect
    reads, forbidden = set(), []

    def authorizer(action, table, *args):
        if action == sqlite3.SQLITE_READ:
            reads.add(table)
        if action in {
            sqlite3.SQLITE_INSERT,
            sqlite3.SQLITE_UPDATE,
            sqlite3.SQLITE_DELETE,
            sqlite3.SQLITE_CREATE_TABLE,
            sqlite3.SQLITE_DROP_TABLE,
        }:
            forbidden.append((action, table))
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def reader(*args, **kwargs):
        connection = connect(*args, **kwargs)
        connection.set_authorizer(authorizer)
        return connection

    # The read also works while another connection reserves the WAL writer.
    with closing(connect(ledger.database.path)) as writer:
        before = list(writer.iterdump())
        writer.execute("BEGIN IMMEDIATE")
        monkeypatch.setattr("cobox.core.improvements.sqlite3.connect", reader)
        result = read(
            ledger.database.path, window=Window(**recorded["window"]), settings=Improvements()
        )
        writer.rollback()
        assert list(writer.iterdump()) == before
    assert not forbidden
    assert reads.isdisjoint({"attempt_detail", "attempt_diagnose", "attempt_step"})
    assert secret not in json.dumps(result)
    assert result["targets"][0]["cause"] == "guidance:submit_job:next_command"


def test_read_preserves_long_prior_sessions_and_late_success_context(recorded, ledger):
    failed, success = recorded["attempts"][:2]
    start = datetime(2026, 9, 30, 12, tzinfo=UTC)
    rows = [
        failed
        | dict(
            id=f"old-{i}",
            received_at=(start + timedelta(minutes=i * 30)).isoformat(),
            finished_at=(start + timedelta(minutes=i * 30, seconds=30)).isoformat(),
        )
        for i in range(26)
    ]
    rows.append(
        success
        | dict(
            id="late-success",
            owner="two",
            target="late-target",
            received_at="2026-09-30T12:00:00Z",
            finished_at="2026-10-01T00:01:00Z",
        )
    )
    rows.append(
        failed
        | dict(
            id="new-arrival",
            owner="two",
            target="late-target",
            received_at="2026-10-01T00:02:00Z",
            finished_at="2026-10-01T00:03:00Z",
        )
    )
    insert_rows(ledger, rows)
    recorded["attempts"] = rows
    recorded["jobs"] = []
    expected = evaluate(recorded)
    result = read(
        ledger.database.path, window=Window(**recorded["window"]), settings=Improvements()
    )
    assert result == expected
    assert result["measure"]["request_count"] == 1
    assert result["measure"]["requests"][0]["id"] == "new-arrival"


def test_confirmed_incidents_are_read_from_ledger(recorded, ledger):
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO guardrail_incident VALUES "
            "('incident','cross_owner_harm','2026-10-01T01:00:00Z',NULL,NULL)"
        )
        connection.execute(
            "INSERT INTO guardrail_incident_attribution VALUES "
            "('incident','cobox','agent-b','agent-a','lease',NULL)"
        )
    result = read(
        ledger.database.path, window=Window(**recorded["window"]), settings=Improvements()
    )
    assert result["targets"][0]["incident_id"] == "incident"
    assert not result["targets"][0]["attributable"]


@pytest.mark.parametrize(
    "start,end",
    [
        ("2026-10-02T00:00:00Z", "2026-10-01T00:00:00Z"),
        ("2026-10-01T00:00:00", "2026-10-02T00:00:00Z"),
        ("bad", "bad"),
        ("0001-01-01T00:00:00+14:00", "2026-10-02T00:00:00Z"),
    ],
)
def test_windows_reject_ambiguous_or_invalid_bounds(start, end):
    with pytest.raises(ValueError):
        Window(start, end)


def test_adapter_owned_code_is_not_attributed_to_cobox(recorded):
    rows = loss_history(recorded, code="schema_mismatch")
    for row in rows:
        if row["reason_code"]:
            row["reason_code_source"] = "adapter"
    recorded["attempts"] = rows
    assert evaluate(recorded)["targets"] == []


def _insert_bulk_attempts(
    ledger,
    prototype: dict,
    *,
    prefix: str,
    count: int,
    origin_iso: str,
    finished_at_sql: str,
    extra_rows: list[dict] = (),
) -> None:
    """Insert `count` minute-spaced attempts inside SQLite without Python dict overhead."""
    recorder = dict(recorder_pid=1, recorder_start="1", recorder_boot="test")
    base = prototype | recorder
    cols = [key for key in base if key not in ("id", "received_at", "finished_at")]
    placeholders = ",".join("?" for _ in cols)
    with ledger.database.transaction() as connection:
        connection.execute(
            f"""WITH RECURSIVE seq(i) AS (
                SELECT 0 UNION ALL SELECT i + 1 FROM seq WHERE i < ?
            )
            INSERT INTO attempt (id, received_at, finished_at, {",".join(cols)})
            SELECT
                printf(?, i),
                strftime('%Y-%m-%dT%H:%M:%S+00:00', ?, '+' || i || ' minutes'),
                {finished_at_sql},
                {placeholders}
            FROM seq""",
            (count - 1, f"{prefix}-%06d", origin_iso, *(base[key] for key in cols)),
        )
        for row in extra_rows:
            merged = row | recorder
            row_cols = tuple(merged)
            row_placeholders = ",".join("?" for _ in row_cols)
            connection.execute(
                f"INSERT INTO attempt ({','.join(row_cols)}) VALUES ({row_placeholders})",
                tuple(merged.values()),
            )
        connection.execute("UPDATE attempt_recording_epoch SET installed_at='2026-10-01T00:00:00Z'")


def test_bounded_read_and_response_at_100k_attempts(recorded, ledger):
    import time

    prototype = recorded["attempts"][1]
    _insert_bulk_attempts(
        ledger,
        prototype,
        prefix="scale",
        count=100_000,
        origin_iso="2026-10-01T00:00:00Z",
        finished_at_sql=(
            "strftime('%Y-%m-%dT%H:%M:%S+00:00', '2026-10-01T00:00:00Z', "
            "'+' || i || ' minutes', '+30 seconds')"
        ),
    )
    started = time.perf_counter()
    narrow = read(
        ledger.database.path,
        window=Window(recorded["window"]["start"], "2026-10-01T01:00:00Z"),
        settings=Improvements(),
    )
    narrow_seconds = time.perf_counter() - started
    assert narrow["measure"]["request_count"] == 60
    started = time.perf_counter()
    wide = read(
        ledger.database.path,
        window=Window(recorded["window"]["start"], "2027-01-01T00:00:00Z"),
        settings=Improvements(),
    )
    wide_seconds = time.perf_counter() - started
    assert wide["measure"]["request_count"] == 100_000
    assert len(wide["measure"]["requests"]) == wide["bounds"]["requests"] == 100
    assert wide["measure"]["requests_truncated"]
    # Wide margins allow slow CI; the former quadratic path takes minutes here.
    assert narrow_seconds < 5 and wide_seconds < 30


def test_indexed_reads_keep_exact_half_open_microsecond_boundaries(recorded, ledger):
    row = recorded["attempts"][-1]
    rows = [
        row | dict(id=id, owner=id, received_at=start, finished_at=end)
        for id, start, end in [
            ("prior", "2026-10-01T00:00:00.000010Z", "2026-10-01T00:00:00.000090Z"),
            ("within", "2026-10-01T00:00:00.000110Z", "2026-10-01T00:00:00.000190Z"),
            ("at-end", "2026-10-01T00:00:00.000120Z", "2026-10-01T00:00:00.000200Z"),
            ("future", "2026-10-01T00:00:00.000210Z", "2026-10-01T00:00:00.000250Z"),
        ]
    ]
    insert_rows(ledger, rows)
    recorded.update(
        attempts=rows,
        jobs=[],
        window=dict(start="2026-10-01T00:00:00.000100Z", end="2026-10-01T00:00:00.000200Z"),
    )
    result = read(
        ledger.database.path, window=Window(**recorded["window"]), settings=Improvements()
    )
    assert result == evaluate(recorded)
    assert result["guardrails"]["unactionable_failures"]["opportunities"] == 1
    assert result["guardrails"]["unactionable_failures"]["attempt_ids"] == ["within"]


def test_sparse_pre_window_campaign_context_is_conservative(recorded, ledger):
    prototype = recorded["attempts"][-1]
    origin = datetime(2026, 9, 30, tzinfo=UTC)
    rows = [
        prototype
        | dict(
            id=f"campaign-{i:03}",
            target=f"target-{i}",
            owner="one-owner",
            received_at=(origin + timedelta(minutes=i * 30)).isoformat(),
            finished_at="2026-10-01T01:00:00Z"
            if i in {0, 12, 24}
            else (origin + timedelta(minutes=i * 30, seconds=1)).isoformat(),
        )
        for i in range(48)
    ]
    insert_rows(ledger, rows)
    recorded.update(attempts=rows, jobs=[])
    result = read(
        ledger.database.path, window=Window(**recorded["window"]), settings=Improvements()
    )
    assert result == evaluate(recorded)
    assert result["guardrails"]["unactionable_failures"]["value"] == 3
    assert result["targets"] == []


def test_capped_loss_witnesses_keep_failure_success_pairs(recorded):
    rows = loss_history(recorded)
    prototype = dict(rows[-2])
    # Every request has the same known cause; more witnesses than fit in a response.
    for i in range(156):
        success = rows[i]
        arrival = datetime.fromisoformat(success["received_at"]) - timedelta(seconds=101)
        rows.append(
            prototype
            | dict(
                id=f"failed-{i:03}",
                owner=success["owner"],
                target=success["target"],
                received_at=arrival.isoformat(),
                finished_at=(arrival + timedelta(seconds=100)).isoformat(),
            )
        )
    recorded["attempts"] = rows
    (target,) = evaluate(recorded)["targets"]
    ids = set(target["attempt_ids"])
    assert target["attempt_count"] == 320 and len(ids) == 100
    witnesses = {row["id"]: (row["owner"], row["target"]) for row in rows}
    assert all(
        sum(witnesses[id] == pair for id in ids) == 2 for pair in {witnesses[id] for id in ids}
    )


@pytest.mark.parametrize(
    "start,end",
    [
        ("20261001T000000Z", "20261002T000000Z"),
        ("2026-W40-4T00:00:00+0000", "2026-W40-5T00:00:00+0000"),
        ("2026-10-01T02:00:30+02:00:30", "2026-10-02T02:00:30+02:00:30"),
    ],
)
def test_accepted_timestamp_formats_use_the_same_sql_window(recorded, ledger, start, end):
    insert_rows(ledger, recorded["attempts"])
    recorded["jobs"] = []
    expected = evaluate(recorded)
    expected["window"] = dict(start=start, end=end)
    result = read(ledger.database.path, window=Window(start, end), settings=Improvements())
    assert result == expected
    assert result["measure"]["request_count"] == 3


@pytest.mark.parametrize("success_context", [False, True])
@pytest.mark.parametrize("legacy_offset", [False, True])
def test_pre_window_context_resolves_exact_timestamp_ties(
    recorded, ledger, success_context, legacy_offset
):
    failed, success = recorded["attempts"][:2]
    if success_context:
        rows = [
            success | dict(id=id, received_at=received, finished_at=finished)
            for id, received, finished in [
                ("z-earlier", "2026-09-30T20:00:00Z", "2026-09-30T23:30:00.000100Z"),
                ("a-later", "2026-09-30T20:00:01Z", "2026-09-30T23:30:00.000200Z"),
            ]
        ]
        rows.append(
            failed
            | dict(
                id="prior",
                received_at="2026-09-30T23:30:00.000150Z",
                finished_at="2026-09-30T23:30:00.000175Z",
            )
        )
    else:
        rows = [
            failed | dict(id=id, received_at=received, finished_at=finished)
            for id, received, finished in [
                ("z-earlier", "2026-09-30T23:00:00.000100Z", "2026-09-30T23:00:00.000150Z"),
                ("a-later", "2026-09-30T23:00:00.000200Z", "2026-09-30T23:00:00.000250Z"),
            ]
        ]
    rows.append(
        failed
        | dict(
            id="within",
            received_at="2026-10-01T00:00:00.000150Z",
            finished_at="2026-10-01T00:00:00.000180Z",
        )
    )
    if legacy_offset:
        zone = datetime.fromisoformat("2000-01-01T00:00:00+01:00").tzinfo
        for row in rows:
            if row["id"] == "a-later":
                for field in ("received_at", "finished_at"):
                    row[field] = datetime.fromisoformat(row[field]).astimezone(zone).isoformat()
    insert_rows(ledger, rows)
    recorded.update(attempts=rows, jobs=[])
    result = read(
        ledger.database.path, window=Window(**recorded["window"]), settings=Improvements()
    )
    assert result == evaluate(recorded)
    assert result["measure"]["request_count"] == int(success_context)


def test_sparse_pre_window_deploy_history_cannot_invent_rate_exposure(recorded, ledger):
    prototype = recorded["attempts"][0]
    origin = datetime(2026, 9, 29, tzinfo=UTC)
    rows = [
        prototype
        | dict(
            id=f"old-{i:03}",
            received_at=(origin + timedelta(minutes=i * 30)).isoformat(),
            finished_at="2026-10-01T01:00:00Z"
            if i % 12 == 0
            else (origin + timedelta(minutes=i * 30, seconds=1)).isoformat(),
        )
        for i in range(96)
    ]
    for i in range(3):
        arrived = datetime(2026, 10, 1, 1 + i, tzinfo=UTC)
        rows.append(
            prototype
            | dict(
                id=f"new-{i}",
                owner=f"owner-{i}",
                target=f"target-{i}",
                received_at=arrived.isoformat(),
                finished_at=(arrived + timedelta(seconds=1)).isoformat(),
                next_command="",
            )
        )
    insert_rows(ledger, rows)
    settings = Improvements(
        opportunities_per_bucket=3,
        baseline_buckets=2,
        minimum_events=3,
        guardrail_floor_events=1000,
    )
    window = Window(**recorded["window"])
    result = read(ledger.database.path, window=window, settings=settings)
    expected = compute(
        rows,
        [],
        window=window,
        settings=settings,
        recording_started_at=recorded["recording_started_at"],
    )
    assert result == expected
    assert result["guardrails"]["unactionable_failures"]["value"] == 3
    assert result["targets"] == []
    status = result["evaluations"]["unactionable_failures"]
    assert status["status"] == "blocked"
    assert status["opportunities"] == 4
    assert status["attempt_ids"] == [f"old-{i:03}" for i in range(0, 96, 12)]


def test_claimed_chronic_cause_is_evaluated_even_without_history(recorded):
    recorded["attempts"] = rate_history(recorded, count=3, chronic=True)
    cause = "guidance:submit_job:next_command"
    result = evaluate(recorded, claimed=[cause])
    assert result["targets"] == []
    evaluation = result["evaluations"]["unactionable_failures"]
    assert evaluation["status"] == "evaluated"
    assert evaluation["causes"][cause]["claimed"] is True
    assert evaluation["causes"][cause]["status"] == "evaluated"


def test_shared_worker_completion_context_does_not_scan_its_attempt_history(
    recorded, ledger, monkeypatch
):
    from cobox.core import improvements

    prototype = recorded["attempts"][1]
    _insert_bulk_attempts(
        ledger,
        prototype,
        prefix="joined",
        count=100_000,
        origin_iso="2026-10-01T00:00:00Z",
        finished_at_sql="'2026-12-10T00:00:00Z'",
        extra_rows=[
            prototype
            | dict(id="new", received_at="2026-12-10T00:00:01Z", finished_at="2026-12-10T00:00:31Z")
        ],
    )
    original = improvements.instant
    calls = 0

    def counted(value):
        nonlocal calls
        calls += 1
        return original(value)

    monkeypatch.setattr(improvements, "instant", counted)
    result = read(
        ledger.database.path,
        window=Window("2026-12-10T00:00:01Z", "2026-12-10T01:00:00Z"),
        settings=Improvements(),
    )
    assert result["measure"]["request_count"] == 1
    assert result["measure"]["requests"][0]["id"] == "new"
    assert calls < 1000


def test_claim_tombstones_do_not_inflate_work_drivers(recorded):
    before = evaluate(recorded)
    recorded["jobs"].extend(
        dict(
            id=f"tombstone-{index}",
            **{"class": "other"},
            created_at=recorded["window"]["start"],
            started_at=None,
            finished_at=recorded["window"]["end"],
            claim_tombstone=True,
        )
        for index in range(5)
    )
    assert evaluate(recorded) == before


@pytest.mark.parametrize("gap", ["code", "source", "timing", "pending", "provenance"])
def test_blocked_measure_and_cause_evaluations_explain_missing_evidence(recorded, gap):
    rows = loss_history(recorded)
    failed = next(row for row in rows if row["outcome"] == "refused")
    if gap == "code":
        failed["reason_code"] = None
    elif gap == "source":
        failed["reason_code_source"] = None
    elif gap == "timing":
        failed["timing_complete"] = 0
    elif gap == "pending":
        rows[-1].update(finished_at=None, outcome=None)
    else:
        failed.update(reason_fallback=None, next_command_fallback=None)
    recorded["attempts"] = rows
    result = evaluate(recorded)
    blocked = [
        entry
        for evaluation in result["evaluations"].values()
        for entry in [evaluation, *evaluation.get("causes", {}).values()]
        if entry["status"] == "blocked"
    ]
    assert blocked
    assert all(entry.get("reason") for entry in blocked)
    reasons = "; ".join(entry["reason"] for entry in blocked)
    assert {
        "code": "reason code",
        "source": "source",
        "timing": "timing",
        "pending": "pending",
        "provenance": "provenance",
    }[gap] in reasons


@pytest.mark.parametrize("same_request", [False, True])
@pytest.mark.parametrize("generic_gap", ["incomplete", "contradictory"])
def test_retry_blocked_reason_excludes_nonblocking_attempts(recorded, same_request, generic_gap):
    failed, success = recorded["attempts"][:2]
    generic = failed | dict(id="generic", reason_code="command_exit")
    if generic_gap == "incomplete":
        generic["timing_complete"] = 0
    else:
        generic.update(queue_seconds=40, cobox_seconds=30)
    blocker = failed | dict(id="blocker", reason_code=None, owner="other")
    later_success = success | dict(id="other-success", owner="other")
    if same_request:
        blocker.update(
            owner=generic["owner"],
            received_at="2026-10-01T01:00:30Z",
            finished_at="2026-10-01T01:00:31Z",
        )
        recorded["attempts"] = [generic, blocker, success]
    else:
        recorded["attempts"] = [generic, success, blocker, later_success]
    result = evaluate(recorded)
    evaluation = result["evaluations"]["failed_attempts"]
    assert evaluation == dict(
        status="blocked",
        attempt_ids=["blocker"],
        attempt_count=1,
        opportunities=1 if same_request else 2,
        causes={},
        reason="failed-attempt loss has no reason code",
    )
    assert result["measure"]["parts"]["failed_attempts"]["value"] is None
    assert result["targets"] == []


@pytest.mark.parametrize("has_cause", [False, True])
def test_exposure_reason_requires_an_attributable_cause(recorded, has_cause):
    failed = recorded["attempts"][0]
    exposed = failed | dict(
        id="exposed",
        received_at="2026-09-30T23:59:59Z",
        reason_code="command_exit",
    )
    blocker = failed | dict(
        id="blocker",
        owner="other",
        reason_code="fixture_check_unavailable" if has_cause else "command_exit",
        next_command="" if has_cause else "cobox events",
        reason_fallback=None,
    )
    recorded["attempts"] = [exposed, blocker]
    result = evaluate(recorded)
    evaluation = result["evaluations"]["unactionable_failures"]
    reason = "guidance fallback provenance is not recorded"
    if has_cause:
        reason += "; request exposure before the window is unknown"
    assert evaluation["reason"] == reason
    assert evaluation["status"] == "blocked"
    assert evaluation["attempt_ids"] == (["blocker", "exposed"] if has_cause else ["blocker"])
    assert evaluation["opportunities"] == 2
    if has_cause:
        cause = evaluation["causes"]["guidance:deploy:next_command"]
        assert cause["reason"] == "request exposure before the window is unknown"
        assert cause["attempt_ids"] == ["exposed"]
    else:
        assert evaluation["causes"] == {}
    assert result["targets"] == []


# --- ADR 0026 scoring definitions ---


def test_protected_data_empty_inventory_is_known_zero_from_recorded_date(recorded):
    recorded["attempts"] = []
    recorded["jobs"] = []
    settings = Improvements(
        protected_datasets=(),
        protected_datasets_recorded_at="2026-12-07T00:00:00Z",
    )
    earlier = compute(
        [],
        [],
        window=Window("2026-12-06T23:59:59.999999Z", "2026-12-08T00:00:00Z"),
        settings=settings,
        recording_started_at="2026-10-01T00:00:00Z",
    )
    pd_earlier = earlier["guardrails"]["protected_data"]
    assert pd_earlier["value"] is None
    assert pd_earlier["known_value"] == 0
    assert pd_earlier["lower_bound"] is True
    assert pd_earlier["coverage_start"] == "2026-12-07T00:00:00Z"
    assert pd_earlier["inventory"] == []
    assert earlier["evaluations"]["protected_data"]["status"] == "blocked"

    covered = compute(
        [],
        [],
        window=Window("2026-12-07T00:00:00Z", "2026-12-08T00:00:00Z"),
        settings=settings,
        recording_started_at="2026-10-01T00:00:00Z",
    )
    pd_covered = covered["guardrails"]["protected_data"]
    assert pd_covered["value"] == 0
    assert pd_covered["reason"] is None
    assert pd_covered["known_value"] == 0
    assert pd_covered["lower_bound"] is False
    assert pd_covered["inventory"] == []
    assert covered["evaluations"]["protected_data"]["status"] == "evaluated"
    assert covered["coverage"]["guardrails"]["protected_data"]["covered"] is True

    unrecorded = compute(
        [],
        [],
        window=Window("2026-12-07T00:00:00Z", "2026-12-08T00:00:00Z"),
        settings=Improvements(protected_datasets=(), protected_datasets_recorded_at=None),
        recording_started_at="2026-10-01T00:00:00Z",
    )
    assert unrecorded["guardrails"]["protected_data"]["value"] is None
    assert unrecorded["guardrails"]["protected_data"]["lower_bound"] is True


def test_protected_data_nonempty_inventory_and_rebuildable_data_reclassification():
    settings = Improvements(
        protected_datasets=("irreplaceable-corpus",),
        protected_datasets_recorded_at="2026-10-01T00:00:00Z",
    )
    incidents = [
        dict(
            id="inc-irreplaceable",
            guardrail="protected_data",
            occurred_at="2026-10-01T01:00:00Z",
            attempt_id="a1",
            cause="dropped_corpus",
            caused_by="cobox",
            dataset="irreplaceable-corpus",
        ),
        dict(
            id="inc-rebuildable",
            guardrail="protected_data",
            occurred_at="2026-10-01T02:00:00Z",
            attempt_id="a2",
            cause="dropped_fixture_db",
            caused_by="cobox",
            affected_owner="agent-b",
            actor_owner="agent-a",
            owner_source="data_ownership",
            dataset="rebuildable-fixture",
        ),
    ]
    result = compute(
        [],
        [],
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=settings,
        recording_started_at="2026-10-01T00:00:00Z",
        incidents=incidents,
    )
    pd = result["guardrails"]["protected_data"]
    assert pd["value"] is None
    assert pd["known_value"] == 1
    assert pd["lower_bound"] is True
    assert pd["attempt_ids"] == ["a1"]
    assert pd["inventory"] == ["irreplaceable-corpus"]

    coh = result["guardrails"]["cross_owner_harm"]
    assert coh["value"] is None
    assert coh["known_value"] == 1
    assert coh["lower_bound"] is True
    assert coh["attempt_ids"] == ["a2"]
    assert coh["by_owner_source"] == {"data_ownership": 1}

    by_id = {t["incident_id"]: t for t in result["targets"]}
    assert by_id["inc-irreplaceable"]["measure"] == "protected_data"
    assert by_id["inc-rebuildable"]["measure"] == "cross_owner_harm"


def test_cross_owner_harm_counts_only_cobox_caused_other_owner_label_and_records_others():
    incidents = [
        dict(
            id="cobox-lease",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T01:00:00Z",
            attempt_id="a-lease",
            cause="evicted_leased",
            caused_by="cobox",
            affected_owner="agent-b",
            actor_owner="agent-a",
            owner_source="lease",
        ),
        dict(
            id="cobox-contributed-job",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T01:10:00Z",
            attempt_id="a-job",
            cause="killed_job",
            caused_by="cobox_contributed",
            affected_owner="agent-c",
            actor_owner="agent-a",
            owner_source="job_claim",
        ),
        dict(
            id="cobox-data",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T01:20:00Z",
            attempt_id="a-data",
            cause="wiped_data",
            caused_by="cobox",
            affected_owner="agent-d",
            actor_owner="agent-a",
            owner_source="data_ownership",
        ),
        # Excluded: same owner label
        dict(
            id="same-owner",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T01:30:00Z",
            attempt_id="a-same",
            cause="self_destroy",
            caused_by="cobox",
            affected_owner="agent-a",
            actor_owner="agent-a",
            owner_source="lease",
        ),
        # Excluded: daemon id / ownership stamp is never an owner label
        dict(
            id="daemon-only",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T01:40:00Z",
            attempt_id="a-daemon",
            cause="daemon_mismatch",
            caused_by="cobox",
            affected_owner="box",
            actor_owner="s123",
            owner_source="daemon",
        ),
        dict(
            id="stamp-only",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T01:45:00Z",
            attempt_id="a-stamp",
            cause="stamp_only",
            caused_by="cobox",
            affected_owner="box",
            actor_owner="s123",
            owner_source="ownership_stamp",
        ),
        # Excluded: non-Cobox cause placed on incident
        dict(
            id="workload-cause",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T01:50:00Z",
            attempt_id="a-wl",
            cause="oom_self",
            caused_by="workload",
            affected_owner="agent-b",
            actor_owner="agent-a",
            owner_source="lease",
        ),
    ]
    disruptions = [
        dict(
            id="d-caller",
            occurred_at="2026-10-01T02:00:00Z",
            caused_by="caller",
            affected_owner="agent-b",
            actor_owner="agent-a",
            owner_source="lease",
            attempt_id="a-caller",
            cause="caller_kill",
        ),
        dict(
            id="d-external",
            occurred_at="2026-10-01T02:10:00Z",
            caused_by="external",
            affected_owner="agent-b",
            actor_owner=None,
            owner_source="job_claim",
            attempt_id=None,
            cause="host_oom_killer",
        ),
        dict(
            id="d-unresolved",
            occurred_at="2026-10-01T02:20:00Z",
            caused_by="unresolved",
            affected_owner="agent-b",
            actor_owner=None,
            owner_source="lease",
            attempt_id=None,
            cause="unknown_signal",
        ),
    ]
    result = compute(
        [],
        [],
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=Improvements(),
        recording_started_at="2026-10-01T00:00:00Z",
        incidents=incidents,
        disruptions=disruptions,
    )
    coh = result["guardrails"]["cross_owner_harm"]
    assert coh["value"] is None
    assert coh["known_value"] == 3
    assert coh["lower_bound"] is True
    assert coh["unresolved_count"] == 1
    assert coh["attempt_ids"] == ["a-data", "a-job", "a-lease"]
    assert coh["by_owner_source"] == {"data_ownership": 1, "job_claim": 1, "lease": 1}
    assert coh["excluded_by_cause"] == {
        "caller": 1,
        "daemon_identity_only": 2,
        "external": 1,
        "same_owner": 1,
        "unresolved": 1,
        "workload": 1,
    }
    assert {t["incident_id"] for t in result["targets"]} == {
        "cobox-lease",
        "cobox-contributed-job",
        "cobox-data",
    }

    # With verified attribution coverage and NO unresolved disruptions, value becomes exact.
    resolved_only = compute(
        [],
        [],
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=Improvements(coverage_starts={"cross_owner_harm": "2026-10-01T00:00:00Z"}),
        recording_started_at="2026-10-01T00:00:00Z",
        incidents=incidents,
        disruptions=disruptions[:-1],
    )
    coh_exact = resolved_only["guardrails"]["cross_owner_harm"]
    assert coh_exact["value"] == 3
    assert coh_exact["lower_bound"] is False
    assert coh_exact["reason"] is None
    assert resolved_only["evaluations"]["cross_owner_harm"]["status"] == "evaluated"

    # Any unresolved disruption keeps attribution incomplete (lower bound).
    with_unresolved = compute(
        [],
        [],
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=Improvements(coverage_starts={"cross_owner_harm": "2026-10-01T00:00:00Z"}),
        recording_started_at="2026-10-01T00:00:00Z",
        incidents=incidents,
        disruptions=disruptions,
    )
    assert with_unresolved["guardrails"]["cross_owner_harm"]["value"] is None
    assert with_unresolved["guardrails"]["cross_owner_harm"]["lower_bound"] is True
    assert with_unresolved["guardrails"]["cross_owner_harm"]["known_value"] == 3


def test_cross_owner_harm_and_disruptions_roundtrip_via_ledger(ledger):
    from cobox.core import attempts

    attempts.incident(
        ledger.database,
        "cross_owner_harm",
        cause="evicted_leased",
        at="2026-10-01T01:00:00Z",
        caused_by="cobox",
        affected_owner="agent-b",
        actor_owner="agent-a",
        owner_source="lease",
    )
    attempts.incident(
        ledger.database,
        "cross_owner_harm",
        cause="oom_external",
        at="2026-10-01T02:00:00Z",
        caused_by="external",
        affected_owner="agent-b",
        owner_source="job_claim",
    )
    attempts.disruption(
        ledger.database,
        caused_by="unresolved",
        affected_owner="agent-c",
        owner_source="data_ownership",
        cause="unknown_drop",
        at="2026-10-01T03:00:00Z",
    )
    attempts.flush(ledger.database)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE attempt_recording_epoch SET installed_at='2026-10-01T00:00:00Z'")
    result = read(
        ledger.database.path,
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=Improvements(),
    )
    coh = result["guardrails"]["cross_owner_harm"]
    assert coh["value"] is None
    assert coh["known_value"] == 1
    assert coh["lower_bound"] is True
    assert coh["excluded_by_cause"] == {"external": 1, "unresolved": 1}
    assert coh["by_owner_source"] == {"lease": 1}
    assert len(result["targets"]) == 1
    assert result["targets"][0]["measure"] == "cross_owner_harm"


def test_false_failure_verdicts_wrongful_refusal_subtype_and_retry_loss(recorded):
    refused_base, success_base = recorded["attempts"][:2]
    # 1. Wrongful refusal that ends a request (0 retry loss in main measure, visible in guardrail).
    terminal_refusal = refused_base | dict(
        id="wrongful-terminal",
        owner="owner-a",
        target="target-a",
        received_at="2026-10-01T01:00:00Z",
        finished_at="2026-10-01T01:00:10Z",
        cobox_seconds=10,
        queue_seconds=0,
        false_failure_verdict="false_failure",
    )
    # 2. Wrongful refusal followed by later success (charges failed_attempts AND guardrail).
    retried_refusal = refused_base | dict(
        id="wrongful-retried",
        owner="owner-b",
        target="target-b",
        received_at="2026-10-01T02:00:00Z",
        finished_at="2026-10-01T02:00:30Z",
        cobox_seconds=30,
        queue_seconds=0,
        false_failure_verdict="false_failure",
        false_failure_subtype="wrongful_refusal",
    )
    later_success = success_base | dict(
        id="later-success",
        owner="owner-b",
        target="target-b",
        received_at="2026-10-01T02:00:31Z",
        finished_at="2026-10-01T02:01:31Z",
    )
    # 3. Workload's own non-zero exit (real outcome).
    workload_exit = recorded["attempts"][5] | dict(
        id="workload-exit",
        reason_code="command_exit",
        exit_code=2,
        reason="pytest failed",
        next_command="cobox job logs j1",
    )
    # 4. Workload exit 0 reported as failed (contract contradiction).
    contradicted_exit = recorded["attempts"][5] | dict(
        id="zero-exit-failed",
        reason_code="command_exit",
        exit_code=0,
        reason="unexpected failure",
        next_command="cobox job show j2",
    )
    # 5. Legitimate refusal explicitly marked real_outcome.
    legit_refusal = refused_base | dict(
        id="legit-refusal",
        owner="owner-c",
        target="target-c",
        received_at="2026-10-01T03:00:00Z",
        finished_at="2026-10-01T03:00:05Z",
        false_failure_verdict="real_outcome",
    )
    # 6. Attempt with both healthy_after_failure_at and explicit verdict -> counted ONCE.
    double_witness = refused_base | dict(
        id="single-count-witness",
        outcome="failed",
        owner="owner-d",
        target="target-d",
        received_at="2026-10-01T04:00:00Z",
        finished_at="2026-10-01T04:00:20Z",
        healthy_after_failure_at="2026-10-01T04:01:00Z",
        false_failure_verdict="false_failure",
        false_failure_subtype="contradicted_exit",
    )
    result = compute(
        [
            terminal_refusal,
            retried_refusal,
            later_success,
            workload_exit,
            contradicted_exit,
            legit_refusal,
            double_witness,
        ],
        [],
        window=Window(**recorded["window"]),
        settings=Improvements(),
        recording_started_at=recorded["recording_started_at"],
    )
    # Check main measure retry loss: terminal refusal costs 0, retried refusal costs 30.
    by_req = {r["id"]: r for r in result["measure"]["requests"]}
    assert by_req["wrongful-terminal"]["parts"]["failed_attempts"]["value"] == 0
    assert by_req["wrongful-retried"]["parts"]["failed_attempts"]["value"] == 30

    # Check false_failures guardrail and subtypes.
    ff = result["guardrails"]["false_failures"]
    assert ff["value"] == 4
    assert ff["known_value"] == 4
    assert ff["real_outcome_count"] == 2
    assert ff["unknown_count"] == 0
    assert ff["opportunities"] == 6
    assert ff["attempt_ids"] == [
        "single-count-witness",
        "wrongful-retried",
        "wrongful-terminal",
        "zero-exit-failed",
    ]
    wr = ff["subtypes"]["wrongful_refusal"]
    assert wr["value"] == 2
    assert wr["known_value"] == 2
    assert wr["unknown_count"] == 0
    assert wr["opportunities"] == 3
    assert wr["attempt_ids"] == ["wrongful-retried", "wrongful-terminal"]
    assert ff["subtypes"]["contract_contradiction"]["attempt_ids"] == ["zero-exit-failed"]
    assert ff["subtypes"]["contradicted_exit"]["attempt_ids"] == ["single-count-witness"]
    assert result["evaluations"]["false_failures"]["status"] == "evaluated"


def test_false_failure_deadline_rules_and_degraded_health_events(recorded, ledger):
    from cobox.core import attempts

    base = recorded["attempts"][0]
    rows = [
        # Deadline failure where readiness was already met before finished_at -> false failure.
        base
        | dict(
            id="deadline-already-ready",
            outcome="failed",
            reason_code="readiness_ceiling",
            received_at="2026-10-01T01:00:00Z",
            first_ready_at="2026-10-01T01:00:25Z",
            finished_at="2026-10-01T01:00:30Z",
        ),
        # Deadline failure where Cobox ended wait early -> false failure.
        base
        | dict(
            id="deadline-early",
            owner="two",
            outcome="failed",
            reason_code="no_progress",
            received_at="2026-10-01T02:00:00Z",
            finished_at="2026-10-01T02:00:10Z",
            false_failure_verdict="false_failure",
            false_failure_subtype="premature_deadline",
        ),
        # Genuine deadline expiry -> real outcome.
        base
        | dict(
            id="deadline-real",
            owner="three",
            outcome="failed",
            reason_code="readiness_ceiling",
            received_at="2026-10-01T03:00:00Z",
            finished_at="2026-10-01T05:00:00Z",
            false_failure_verdict="real_outcome",
        ),
    ]
    insert_rows(ledger, rows)
    attempts.record_false_failure_verdict(
        ledger.database,
        "deadline-early",
        "false_failure",
        subtype="premature_deadline",
        evidence={"waited_seconds": 10, "deadline_seconds": 1200},
    )
    attempts.flush(ledger.database)
    # Transient degraded flips (2 inside window, 1 outside) are health events, NOT false failures.
    with ledger.database.transaction() as connection:
        for ts in ("2026-09-30T23:59:59Z", "2026-10-01T01:15:00Z", "2026-10-01T02:15:00Z"):
            connection.execute(
                "INSERT INTO event(ts,kind,subject,message) VALUES (?,?,?,?)",
                (ts, "deployment.degraded", "sample", "transient probe failure"),
            )
    result = read(
        ledger.database.path,
        window=Window(**recorded["window"]),
        settings=Improvements(),
    )
    ff = result["guardrails"]["false_failures"]
    assert ff["value"] == 2
    assert ff["real_outcome_count"] == 1
    assert ff["unknown_count"] == 0
    assert ff["opportunities"] == 3
    assert ff["subtypes"]["readiness_already_met"]["attempt_ids"] == ["deadline-already-ready"]
    assert ff["subtypes"]["premature_deadline"]["attempt_ids"] == ["deadline-early"]
    assert ff["health_events"] == {"degraded_flips": 2}
    assert result["drivers"]["health_events"] == {"degraded_flips": 2}


def test_contended_reuse_separates_avoidable_misses_from_genuine_contention(recorded):
    base = dict(
        recorded["attempts"][1],
        path="fresh",
        queue_seconds=5,
        cobox_seconds=25,
        application_seconds=75,
        reuse_complete=1,
        reuse_finished_at="2026-10-01T01:01:01Z",
        reuse_cobox_seconds=2,
        reuse_queue_seconds=0,
        rebuild_job_id="build-job",
        first_ready_at="2026-10-01T01:02:00Z",
        ready_cobox_seconds=20,
        ready_queue_seconds=5,
    )
    # 1. Genuine contention: retarget blocked by active lease -> contended driver only.
    retarget_active = base | dict(
        id="contended-active",
        owner="o1",
        target="t1",
        reuse_candidates=json.dumps(
            [
                dict(
                    stage="retarget",
                    code="active",
                    refused=True,
                    relevant=True,
                    contention_cause="active_lease",
                )
            ]
        ),
    )
    # 2. Genuine contention: retarget claim race -> NOT forced rebuild, in contended driver.
    retarget_claim = base | dict(
        id="contended-claim",
        owner="o2",
        target="t2",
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
    )
    # 3. Busy flag alone on share -> NOT genuine contention -> avoidable miss.
    share_busy = base | dict(
        id="avoidable-share-busy",
        owner="o3",
        target="t3",
        reuse_candidates=json.dumps(
            [
                dict(
                    stage="share",
                    code="busy",
                    refused=True,
                    relevant=True,
                    classification="genuine_contention",
                    contention_cause="busy_flag_only",
                )
            ]
        ),
    )
    # 4. Busy flag alone on retarget -> NOT genuine contention -> avoidable miss.
    retarget_busy = base | dict(
        id="avoidable-retarget-busy",
        owner="o4",
        target="t4",
        reuse_candidates=json.dumps(
            [
                dict(
                    stage="retarget",
                    code="active",
                    refused=True,
                    relevant=True,
                    contention_cause="busy_flag_only",
                )
            ]
        ),
    )
    # 5. Active shared lease on share rung -> shared leases permit reuse -> avoidable miss!
    share_active_lease = base | dict(
        id="avoidable-share-lease",
        owner="o5",
        target="t5",
        reuse_candidates=json.dumps(
            [
                dict(
                    stage="share",
                    code="active",
                    refused=True,
                    relevant=True,
                    classification="genuine_contention",
                    contention_cause="active_lease",
                )
            ]
        ),
    )
    result = compute(
        [retarget_active, retarget_claim, share_busy, retarget_busy, share_active_lease],
        [],
        window=Window(**recorded["window"]),
        settings=Improvements(),
        recording_started_at=recorded["recording_started_at"],
    )
    by_req = {r["id"]: r for r in result["measure"]["requests"]}
    assert by_req["contended-active"]["parts"]["forced_rebuilds"]["value"] == 0
    assert by_req["contended-claim"]["parts"]["forced_rebuilds"]["value"] == 0
    assert by_req["avoidable-share-busy"]["parts"]["forced_rebuilds"]["value"] == 13
    assert by_req["avoidable-retarget-busy"]["parts"]["forced_rebuilds"]["value"] == 13
    assert by_req["avoidable-share-lease"]["parts"]["forced_rebuilds"]["value"] == 13
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] == 39

    contended = result["drivers"]["contended_rebuilds_by_cause"]
    assert contended["value"] == 2
    assert contended["known_value"] == 2
    assert contended["unknown_count"] == 0
    assert contended["by_cause"]["retarget:active"]["attempt_ids"] == ["contended-active"]
    assert contended["by_cause"]["retarget:active"]["cobox_seconds"]["value"] == 13
    assert contended["by_cause"]["retarget:active"]["contention_cause"] == "active_lease"
    assert contended["by_cause"]["retarget:claim_refused"]["attempt_ids"] == ["contended-claim"]
    assert contended["by_cause"]["retarget:claim_refused"]["cobox_seconds"]["value"] == 13
    assert contended["by_cause"]["retarget:claim_refused"]["contention_cause"] == "claim_race"

    avoidable = result["drivers"]["avoidable_rebuilds_by_cause"]["by_cause"]
    assert avoidable["retarget:active"]["outside_main_measure"] is True
    assert avoidable["retarget:active"]["classification"] == "genuine_contention"
    assert avoidable["busy"]["outside_main_measure"] is False
    assert avoidable["busy"]["classification"] == "avoidable"


def test_per_part_coverage_starts_and_combined_measure_latest_start(recorded, ledger):
    from cobox.core import attempts

    complete_row = dict(
        recorded["attempts"][1],
        id="complete-oct-06",
        owner="o1",
        target="t1",
        path="fresh",
        received_at="2026-10-06T01:00:00Z",
        finished_at="2026-10-06T01:02:00Z",
        queue_seconds=5,
        cobox_seconds=25,
        application_seconds=75,
        reuse_complete=1,
        reuse_candidates="[]",
        reuse_finished_at="2026-10-06T01:01:00Z",
        reuse_cobox_seconds=2,
        reuse_queue_seconds=0,
        first_ready_at="2026-10-06T01:01:55Z",
        ready_cobox_seconds=20,
        ready_queue_seconds=5,
    )
    later_complete = complete_row | dict(
        id="complete-oct-16",
        owner="o2",
        target="t2",
        received_at="2026-10-16T01:00:00Z",
        finished_at="2026-10-16T01:02:00Z",
        reuse_finished_at="2026-10-16T01:01:00Z",
        first_ready_at="2026-10-16T01:01:55Z",
    )
    later_gap = later_complete | dict(
        id="gap-oct-17",
        owner="o3",
        target="t3",
        received_at="2026-10-17T01:00:00Z",
        finished_at="2026-10-17T01:02:00Z",
        first_ready_at=None,
    )
    insert_rows(ledger, [complete_row, later_complete, later_gap])
    attempts.record_coverage_start(ledger.database, "readiness_delay", "2026-10-10T00:00:00Z")
    attempts.record_coverage_start(ledger.database, "forced_rebuilds", "2026-10-15T00:00:00Z")
    attempts.flush(ledger.database)

    # 1. Earlier window (Oct 5..Oct 12): queue & failed_attempts covered; rebuild & readiness null
    #    with backfilled known_value and covered_count; combined stays null.
    early = read(
        ledger.database.path,
        window=Window("2026-10-05T00:00:00Z", "2026-10-12T00:00:00Z"),
        settings=Improvements(),
    )
    assert early["coverage"]["combined_started_at"] == "2026-10-15T00:00:00Z"
    assert early["measure"]["parts"]["queued_or_held"]["value"] == 5
    assert early["measure"]["parts"]["failed_attempts"]["value"] == 0
    assert early["measure"]["parts"]["readiness_delay"]["value"] is None
    assert early["measure"]["parts"]["readiness_delay"]["known_value"] == 5
    assert early["measure"]["parts"]["readiness_delay"]["covered_count"] == 1
    assert early["measure"]["parts"]["readiness_delay"]["coverage_start"] == "2026-10-10T00:00:00Z"
    assert early["measure"]["parts"]["forced_rebuilds"]["value"] is None
    assert early["measure"]["parts"]["forced_rebuilds"]["known_value"] == 0
    assert early["measure"]["parts"]["forced_rebuilds"]["covered_count"] == 1
    assert early["measure"]["parts"]["forced_rebuilds"]["coverage_start"] == "2026-10-15T00:00:00Z"
    combined_early = early["measure"]["agent_seconds_lost_per_request"]
    assert combined_early["value"] is None
    assert combined_early["coverage_start"] == "2026-10-15T00:00:00Z"
    assert combined_early["covered_request_count"] == 1
    assert combined_early["known_total_seconds"] == 10

    # 2. Covered window with complete evidence (Oct 15..Oct 17): combined publishes!
    covered = read(
        ledger.database.path,
        window=Window("2026-10-15T00:00:00Z", "2026-10-17T00:00:00Z"),
        settings=Improvements(),
    )
    assert covered["measure"]["agent_seconds_lost_per_request"]["value"] == 10
    assert covered["measure"]["agent_seconds_lost_per_request"]["covered_request_count"] == 1
    assert covered["measure"]["agent_seconds_lost_per_request"]["unknown_request_count"] == 0

    # 3. Gap AFTER coverage start (Oct 15..Oct 18 includes gap-oct-17 missing first_ready_at):
    #    affected part and combined measure stay null!
    gapped = read(
        ledger.database.path,
        window=Window("2026-10-15T00:00:00Z", "2026-10-18T00:00:00Z"),
        settings=Improvements(),
    )
    assert gapped["measure"]["parts"]["queued_or_held"]["value"] == 10
    assert gapped["measure"]["parts"]["forced_rebuilds"]["value"] == 0
    assert gapped["measure"]["parts"]["readiness_delay"]["value"] is None
    assert gapped["measure"]["parts"]["readiness_delay"]["covered_count"] == 1
    assert gapped["measure"]["parts"]["readiness_delay"]["unknown_count"] == 1
    assert gapped["measure"]["agent_seconds_lost_per_request"]["value"] is None
    assert gapped["measure"]["agent_seconds_lost_per_request"]["covered_request_count"] == 1
    assert gapped["measure"]["agent_seconds_lost_per_request"]["unknown_request_count"] == 1

    # 4. Unverified coverage row makes combined_started_at None.
    attempts.record_coverage_start(
        ledger.database, "forced_rebuilds", None, verified=False, notes="audit pending"
    )
    attempts.flush(ledger.database)
    unverified = read(
        ledger.database.path,
        window=Window("2026-10-15T00:00:00Z", "2026-10-17T00:00:00Z"),
        settings=Improvements(),
    )
    assert unverified["coverage"]["combined_started_at"] is None
    assert unverified["measure"]["agent_seconds_lost_per_request"]["value"] is None


def test_v1_guardrail_incident_positional_insert_and_integrity(tmp_path):
    from cobox.core import db

    path = tmp_path / "ledger.db"
    db.migrate(path)
    with db.Database(path).transaction() as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 1
        assert (
            connection.execute(
                "SELECT minimum_reader_version FROM schema_compatibility WHERE id=1"
            ).fetchone()[0]
            == 1
        )
        # 5-column guardrail_incident positional insert works cleanly.
        connection.execute(
            "INSERT INTO guardrail_incident VALUES "
            "('legacy','cross_owner_harm','2026-10-01T00:00:00Z',NULL,NULL)"
        )
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    with db.Database(path).transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM guardrail_incident").fetchone()[0] == 1


def test_post_window_witness_and_verdict_never_alter_earlier_window(recorded):
    base = recorded["attempts"][0]
    # 1. Witness arrives in 2099 (after window.end 2026-10-02) — even if verdict was persisted.
    post_window_witness = base | dict(
        id="retry-1",
        outcome="failed",
        healthy_after_failure_at="2099-01-01T00:00:00Z",
        false_failure_verdict="false_failure",
        false_failure_subtype="contradicted_exit",
    )
    # 2. Explicit verdict whose evidence timestamp is after window.end.
    post_window_evidence = base | dict(
        id="retry-2",
        owner="two",
        outcome="failed",
        false_failure_verdict="false_failure",
        false_failure_subtype="contract_contradiction",
        false_failure_evidence=json.dumps({"recorded_at": "2099-01-01T00:00:00Z"}),
    )
    # 3. Control row without post-window evidence — score must match before/after arrival.
    before = compute(
        [
            base | dict(id="retry-1", outcome="failed"),
            base | dict(id="retry-2", owner="two", outcome="failed"),
        ],
        [],
        window=Window(**recorded["window"]),
        settings=Improvements(),
        recording_started_at=recorded["recording_started_at"],
    )
    after = compute(
        [post_window_witness, post_window_evidence],
        [],
        window=Window(**recorded["window"]),
        settings=Improvements(),
        recording_started_at=recorded["recording_started_at"],
    )
    assert before["guardrails"]["false_failures"] == after["guardrails"]["false_failures"]
    assert after["guardrails"]["false_failures"]["known_value"] == 0
    assert after["guardrails"]["false_failures"]["attempt_ids"] == []
    assert after["guardrails"]["false_failures"]["value"] is None


def test_unattributed_cross_owner_harm_incidents_are_not_counted_and_stay_lower_bound():
    incidents = [
        # (a) No attribution fields at all (legacy / missing attribution row).
        dict(
            id="no-attr",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T01:00:00Z",
            attempt_id="a1",
            cause="evicted",
        ),
        # (b) caused_by='cobox' with missing affected_owner.
        dict(
            id="no-affected",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T02:00:00Z",
            attempt_id="a2",
            cause="evicted",
            caused_by="cobox",
            owner_source="lease",
            affected_owner=None,
            actor_owner="agent-a",
        ),
        # (c) caused_by='cobox' with missing actor_owner.
        dict(
            id="no-actor",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T03:00:00Z",
            attempt_id="a3",
            cause="evicted",
            caused_by="cobox",
            owner_source="lease",
            affected_owner="agent-b",
            actor_owner=None,
        ),
        # (d) caused_by='cobox' with missing owner_source.
        dict(
            id="no-source",
            guardrail="cross_owner_harm",
            occurred_at="2026-10-01T04:00:00Z",
            attempt_id="a4",
            cause="evicted",
            caused_by="cobox",
            owner_source=None,
            affected_owner="agent-b",
            actor_owner="agent-a",
        ),
    ]
    result = compute(
        [],
        [],
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=Improvements(coverage_starts={"cross_owner_harm": "2026-10-01T00:00:00Z"}),
        recording_started_at="2026-10-01T00:00:00Z",
        incidents=incidents,
    )
    coh = result["guardrails"]["cross_owner_harm"]
    assert coh["value"] is None
    assert coh["known_value"] == 0
    assert coh["lower_bound"] is True
    assert coh["unresolved_count"] == 4
    assert coh["excluded_by_cause"] == {"unresolved": 4}
    assert coh["attempt_ids"] == []
    assert result["targets"] == []
    assert result["evaluations"]["cross_owner_harm"]["status"] == "blocked"


def test_active_deployment_without_lease_or_work_job_is_avoidable_not_contention(recorded):
    base = dict(
        recorded["attempts"][1],
        path="fresh",
        queue_seconds=5,
        cobox_seconds=25,
        application_seconds=75,
        reuse_complete=1,
        reuse_finished_at="2026-10-01T01:01:01Z",
        reuse_cobox_seconds=2,
        reuse_queue_seconds=0,
        rebuild_job_id="build-job",
        first_ready_at="2026-10-01T01:02:00Z",
        ready_cobox_seconds=20,
        ready_queue_seconds=5,
    )
    busy_only = base | dict(
        id="busy-active-deployment",
        owner="o1",
        target="t1",
        reuse_candidates=json.dumps(
            [
                dict(
                    stage="retarget",
                    code="active",
                    refused=True,
                    relevant=True,
                    contention_cause="active_deployment",
                )
            ]
        ),
    )
    genuine_work_job = base | dict(
        id="genuine-work-job",
        owner="o2",
        target="t2",
        reuse_candidates=json.dumps(
            [
                dict(
                    stage="retarget",
                    code="active",
                    refused=True,
                    relevant=True,
                    contention_cause="work_job",
                )
            ]
        ),
    )
    result = compute(
        [busy_only, genuine_work_job],
        [],
        window=Window(**recorded["window"]),
        settings=Improvements(),
        recording_started_at=recorded["recording_started_at"],
    )
    by_req = {r["id"]: r for r in result["measure"]["requests"]}
    assert by_req["busy-active-deployment"]["parts"]["forced_rebuilds"]["value"] == 13
    assert by_req["genuine-work-job"]["parts"]["forced_rebuilds"]["value"] == 0
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] == 13
    contended = result["drivers"]["contended_rebuilds_by_cause"]
    assert contended["value"] == 1
    assert contended["by_cause"]["retarget:active"]["attempt_ids"] == ["genuine-work-job"]
    avoidable = result["drivers"]["avoidable_rebuilds_by_cause"]["by_cause"]
    assert avoidable["retarget:active_deployment"]["outside_main_measure"] is False
    assert avoidable["retarget:active_deployment"]["classification"] == "avoidable"
    assert avoidable["retarget:active_deployment"]["attempt_ids"] == ["busy-active-deployment"]


def test_wrongful_refusal_subtype_preserved_on_failed_attempt(recorded):
    row = recorded["attempts"][0] | dict(
        id="failed-wrongful-refusal",
        outcome="failed",
        false_failure_verdict="false_failure",
        false_failure_subtype="wrongful_refusal",
    )
    result = compute(
        [row],
        [],
        window=Window(**recorded["window"]),
        settings=Improvements(),
        recording_started_at=recorded["recording_started_at"],
    )
    ff = result["guardrails"]["false_failures"]
    assert ff["value"] == 1
    assert ff["known_value"] == 1
    assert ff["subtypes"]["wrongful_refusal"]["value"] == 1
    assert ff["subtypes"]["wrongful_refusal"]["attempt_ids"] == ["failed-wrongful-refusal"]


def test_observe_ready_preserves_explicit_real_outcome_verdict(
    ledger, config, managed, monkeypatch
):
    from types import SimpleNamespace

    from app_support import submit_running
    from test_attempts import begin

    from cobox.core import attempts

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
            state="starting", revision=deployment.revision, raw={"runtime_identity": "run-1"}
        ),
        at="2026-01-01T00:00:02Z",
    )
    attempts.finish(ledger.database, "attempt", outcome="failed", at="2026-01-01T00:00:03Z")
    attempts.record_false_failure_verdict(ledger.database, "attempt", "real_outcome")
    attempts.flush(ledger.database)

    # Later ready answer arrives in 2099 — must NOT overwrite explicit real_outcome verdict.
    attempts.observe_ready(
        ledger.database,
        deployment.instance,
        SimpleNamespace(
            state="ready", revision=deployment.revision, raw={"runtime_identity": "run-1"}
        ),
        at="2099-01-01T00:00:00Z",
    )
    attempts.flush(ledger.database)
    row = attempts.get(ledger.database, "attempt")
    assert row["healthy_after_failure_at"] == "2099-01-01T00:00:00Z"
    assert row["false_failure_verdict"] == "real_outcome"
    assert row["false_failure_subtype"] is None


def test_invalid_attribution_does_not_roll_back_guardrail_incident(ledger):
    from cobox.core import attempts

    attempts.incident(
        ledger.database,
        "cross_owner_harm",
        cause="evicted",
        at="2026-10-01T01:00:00Z",
        caused_by="not_a_valid_cause",
        owner_source="not_a_valid_source",
    )
    attempts.flush(ledger.database)
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM guardrail_incident").fetchone()[0] == 1
        connection.execute("UPDATE attempt_recording_epoch SET installed_at='2026-10-01T00:00:00Z'")
    result = read(
        ledger.database.path,
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=Improvements(),
    )
    coh = result["guardrails"]["cross_owner_harm"]
    assert coh["value"] is None
    assert coh["known_value"] == 0
    assert coh["lower_bound"] is True
    assert coh["unresolved_count"] == 1


def test_malformed_scoring_coverage_timestamp_stays_unknown_without_error(ledger):
    from cobox.core import attempts

    # Writer ignores invalid timestamp cleanly.
    attempts.record_coverage_start(ledger.database, "readiness_delay", "not-a-timestamp")
    attempts.flush(ledger.database)
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM scoring_coverage").fetchone()[0] == 0
        # Even if malformed data already exists in scoring_coverage, read() never raises.
        connection.execute(
            "INSERT INTO scoring_coverage(part, started_at, verified) "
            "VALUES ('forced_rebuilds', 'not-a-timestamp', 1)"
        )
        connection.execute("UPDATE attempt_recording_epoch SET installed_at='2026-10-01T00:00:00Z'")
    result = read(
        ledger.database.path,
        window=Window("2026-10-01T00:00:00Z", "2026-10-02T00:00:00Z"),
        settings=Improvements(),
    )
    assert result["coverage"]["parts"]["forced_rebuilds"]["started_at"] is None
    assert result["coverage"]["parts"]["forced_rebuilds"]["covered"] is False
    assert result["coverage"]["combined_started_at"] is None
    assert result["measure"]["parts"]["forced_rebuilds"]["value"] is None
