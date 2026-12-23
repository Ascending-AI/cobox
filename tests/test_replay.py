from __future__ import annotations

import copy
import hashlib
import json
import sqlite3
import subprocess
import sys
import threading
from dataclasses import asdict, replace
from pathlib import Path

import pytest
from test_ceiling_holds import healthy
from test_jobs import fake_systemd  # noqa: F401

from cobox.core import attempts
from cobox.core.models import timestamp
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower import decision_recording, decisions, replay
from cobox.tower.jobs import JobManager

SOURCE = Path(decisions.__file__).read_text()
REVISION = "recording"


@pytest.fixture
def recorded(ledger, config, managed, app_repo, monkeypatch, request):
    """Legacy ceiling/slot/selection records for exercising replay-harness mechanics."""
    request.getfixturevalue("fake_systemd")
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    deployment = managed()
    config = replace(config, pressure_relief=False)
    observation = replace(healthy(), load1=100)
    manager = JobManager(
        ledger, config, hooks=DeploymentHooks(ledger), snapshot=lambda: observation
    )
    jobs = [
        manager.submit_job(
            job_class="other",
            owner=owner,
            argv=["python3", str(app_repo / "adapter.py"), "describe", "--instance", "sample"],
            cwd=str(app_repo),
            deployment_instance=deployment.instance,
        )
        for owner in ("alice", "bob", "alice")
    ]
    # Build schema-4-compatible legacy ceiling/slot/selection records with pre-demand (null)
    # queued entries so legacy slot_holds replay semantics remain directly exercised.
    slots = {"build": 2, "ingest": 1, "eval": 2, "other": 1}
    classes = config.classes.as_dict()
    legacy_queued = [
        {
            "id": job.id,
            "owner": job.owner,
            "job_class": job.job_class,
            "position": idx,
            "priority": "foreground",
            "created_at": job.created_at,
            "demand": None,
            "demand_source": None,
        }
        for idx, job in enumerate(jobs)
    ]
    now_clock = timestamp()
    # Tick 1: held by load1 ceiling.
    tick1_measured = {
        "snapshot": observation.as_dict(),
        "ceilings": config.ceilings.as_dict(),
        "slots": slots,
        "running": {"build": 0, "ingest": 0, "eval": 0, "other": 0},
        "readings": manager.readings.current(),
        "decision_tick": "legacy-tick-1",
    }
    manager._replay_inputs = tick1_measured | {
        "queued": legacy_queued,
        "active_jobs": [],
        "classes": classes,
        "clock": now_clock,
        "queue_epochs": {"other": "ep-1"},
        "tier_queue_epochs": {"foreground": "fg-1", "background": "bg-1"},
    }
    tick1_holds = decisions.ceiling_holds(observation, config.ceilings)
    manager._record_decision("ceiling", tick1_holds)
    for job in jobs:
        ledger.set_job_hold(job.id, tick1_holds, evidence=tick1_measured)

    # Tick 2: healthy; admits jobs[0], holds jobs[1:] on slots.other.
    observation = healthy()
    tick2_clock = timestamp()
    tick2_measured = {
        "snapshot": observation.as_dict(),
        "ceilings": config.ceilings.as_dict(),
        "slots": slots,
        "running": {"build": 0, "ingest": 0, "eval": 0, "other": 0},
        "readings": manager.readings.current(),
        "decision_tick": "legacy-tick-2",
    }
    manager._replay_inputs = tick2_measured | {
        "queued": legacy_queued,
        "active_jobs": [],
        "classes": classes,
        "clock": tick2_clock,
        "queue_epochs": {"other": "ep-1"},
        "tier_queue_epochs": {"foreground": "fg-1", "background": "bg-1"},
    }
    manager._record_decision("ceiling", [])
    manager._record_decision(
        "slot",
        [],
        job_class="other",
        job_id=None,
        queued=legacy_queued,
        running={"build": 0, "ingest": 0, "eval": 0, "other": 0},
    )
    selected_id = decisions.select_next(legacy_queued, "other", None)
    manager._record_decision(
        "selection",
        selected_id,
        queued=legacy_queued,
        job_class="other",
        last_owner=None,
    )
    ledger.set_job_hold(jobs[0].id, [], evidence=tick2_measured)
    ledger.mark_job_launching(jobs[0].id, evidence=tick2_measured)
    ledger.mark_job_running(jobs[0].id)
    after_running = {"build": 0, "ingest": 0, "eval": 0, "other": 1}
    other_holds = decisions.slot_holds("other", after_running, slots)
    for waiting_job in jobs[1:]:
        manager._record_decision(
            "slot",
            other_holds,
            job_class="other",
            job_id=waiting_job.id,
            running=dict(after_running),
        )
        ledger.set_job_hold(
            waiting_job.id, other_holds, evidence=tick2_measured | {"running": after_running}
        )
    assert attempts.flush(ledger.database, 5)
    records = replay.read_snapshot(ledger.database.path)
    assert {row["kind"] for row in records} == {"ceiling", "slot", "selection"}
    yield records, manager, jobs
    for job in jobs:
        manager.cancel(job.id)


def evaluate(records, candidate=SOURCE, **kwargs):
    return replay.score(
        records,
        {REVISION: SOURCE, "base": SOURCE, "candidate": candidate},
        base="base",
        candidate="candidate",
        claim=dict(mode="refactor", kinds=[]),
        settings=kwargs.pop("settings", replay.Settings(minimum_per_kind=1)),
        **kwargs,
    )


def test_fakeapp_self_replay_has_no_flips_or_misses(recorded):
    records, _, _ = recorded
    result = evaluate(records)
    assert result["verdict"] == "supports", result
    assert result["flips"] == 0
    assert {item["class"] for item in result["decisions"]} == {"same"}
    assert result["guardrails"]["status"] == "pass"
    assert all(value["coverage"] == 1 for value in result["coverage"].values())
    assert all(value["fidelity"] == 1 for value in result["coverage"].values())
    assert len(result["slices"]) == 3


def test_deliberate_flip_and_downstream_are_reported(recorded):
    records, _, _ = recorded
    candidate = SOURCE.replace("snapshot.load1 > ceilings.load1_max", "False")
    result = evaluate(records, candidate)
    assert result["verdict"] == "contradicts"
    assert result["flips"] >= 1
    assert any(item["class"] == "other_flip" for item in result["decisions"])
    assert any(item["class"] == "downstream" for item in result["decisions"])
    assert result["recorded_loss_upper_bound"]["covered_queue_seconds"] >= 0


def test_missing_input_is_counted_and_not_invented(recorded):
    records = copy.deepcopy(recorded[0])
    selected = next(row for row in records if row["kind"] == "selection")
    del selected["inputs"]["last_owner"]
    result = evaluate(records)
    assert result["verdict"] == "silent"
    assert result["coverage"]["selection"]["classes"]["unreplayable"] == 1
    assert any("last_owner" in row.get("reason", "") for row in result["decisions"])


def test_recording_revision_is_the_fidelity_baseline(recorded):
    records = copy.deepcopy(recorded[0])
    records[0]["outcome"] = []
    result = evaluate(records)
    assert result["verdict"] == "silent"
    assert result["coverage"]["ceiling"]["classes"]["fidelity_miss"] == 1
    changed = SOURCE.replace("snapshot.load1 > ceilings.load1_max", "False")
    result = replay.score(
        recorded[0],
        {REVISION: SOURCE, "main": changed},
        base="main",
        candidate="main",
        claim=dict(mode="refactor", kinds=[]),
        explanations={str(recorded[0][0]["id"]): "merged"},
    )
    assert result["decisions"][0]["class"] == "explained_change"
    assert result["recorded_loss_upper_bound"]["queue_seconds"] == 0


def test_candidate_nondeterminism_from_queue_order_contradicts(recorded):
    candidate = SOURCE.replace('key=lambda job: job["position"],', "key=lambda job: 0,")
    result = evaluate(recorded[0], candidate)
    assert any("nondeterminism" in row.get("reason", "") for row in result["decisions"])
    assert result["verdict"] == "contradicts"


@pytest.mark.parametrize(
    "read",
    [
        'open("/etc/hostname").read()',
        '__import__("subprocess").run(["git", "status"])',
        '__import__("socket").socket()',
        '__import__("pathlib").Path(".").iterdir()',
        '__import__("time").time()',
        '__import__("cobox.hangar.app.runtime")',
    ],
)
def test_unrecorded_reads_are_errors(recorded, read):
    source = (
        SOURCE
        + f"\n_original = decide\ndef decide(kind, inputs):\n    {read}\n"
        + "    return _original(kind, inputs)\n"
    )
    logs = replay.run_revision(source, recorded[0])
    assert all("unrecorded read" in entry["error"] for entry in logs.values())


def test_validation_work_stays_in_inputs_out_of_score(recorded):
    records = copy.deepcopy(recorded[0])
    for row in records:
        for job in row["inputs"]["queued"]:
            job["owner"] = "isolated:builder"
    result = evaluate(records, SOURCE.replace("snapshot.load1 > ceilings.load1_max", "False"))
    assert result["flips"] == 0
    assert all(not row["scored"] for row in result["decisions"])
    assert result["recorded_loss_upper_bound"]["queue_seconds"] == 0


def test_guardrails_include_retained_inputs_outside_window(recorded):
    records = recorded[0]
    source = SOURCE.replace(
        'return next(job["id"] for job in candidates', 'return next("absent" for job in candidates'
    )
    result = evaluate(records, source)
    assert result["guardrails"]["status"] == "fail"
    assert result["guardrails"]["witnesses"]["invalid_selection"]
    assert result["verdict"] == "contradicts"


def test_window_rebase_and_one_score_forward_only():
    window = replay.Window("change", "functions", "2026-11-01T00:00:00Z", "base")
    window.advance("functions", "2026-11-02T00:00:00Z", "rebased")
    assert window.opened_at == "2026-11-01T00:00:00Z"
    assert window.base_revision == "rebased"
    settings = replay.Settings()
    assert settings.minimum_count == 6
    assert settings.time_limit.days == 7
    assert window.bounds("2026-11-20T00:00:00Z", settings)[1] == "2026-11-08T00:00:00Z"
    window.last_scored_at = "2026-11-03T00:00:00Z"
    with pytest.raises(ValueError, match="already scored"):
        window.bounds("2026-11-02T00:00:00Z", settings)
    assert window.bounds("2026-11-04T00:00:00Z", settings)[0] == window.last_scored_at
    window.advance("changed", "2026-11-05T00:00:00Z", "base")
    assert window.opened_at == "2026-11-05T00:00:00Z"
    assert window.last_scored_at is None


def test_campaigns_and_requests_count_once():
    keys = {
        ("one", "alice", "build", "2026-11-01T00:00:00Z"),
        ("two", "alice", "build", "2026-11-01T00:00:00Z"),
        ("one", "alice", "eval", "2026-11-01T02:00:00Z"),
        ("three", "bob", "eval", "2026-11-01T00:00:00Z"),
    }
    assert replay.independent_count(keys) == 2


@pytest.mark.parametrize("mode", ["working", "broken", "slow"])
@pytest.mark.parametrize("held", [True, False])
def test_recording_never_changes_or_delays_admission(config, ledger, monkeypatch, mode, held):
    config = replace(
        config,
        pressure_relief=False,
        ceilings=replace(config.ceilings, load1_max=10.0),
    )
    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: replace(healthy(), load1=100 if held else 1),
    )
    manager._recovered = True
    demand = {"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0}
    queued = [
        manager.submit_job(job_class="other", owner=owner, argv=["true"], demand=demand)
        for owner in ("alice", "alice", "bob")
    ]
    launched = []

    def launch(job):
        launched.append(job.id)
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)
    gate = threading.Event()
    entered = threading.Event()
    original = manager.decisions._write

    def write(*args):
        entered.set()
        if mode == "broken":
            raise RuntimeError("recording unavailable")
        if mode == "slow":
            assert gate.wait(5)
        return original(*args)

    monkeypatch.setattr(manager.decisions, "_write", write)
    try:
        manager.tick()
        assert entered.wait(2)
        assert launched == ([] if held else [queued[0].id])
        assert all(ledger.get_job(job.id).state == "queued" for job in queued[1:])
        if held:
            assert "load1" in ledger.get_job(queued[1].id).held_reason
        else:
            assert "waiting behind queue head" in ledger.get_job(queued[1].id).held_reason
            assert "insufficient CPU headroom" in ledger.get_job(queued[2].id).held_reason
        if mode == "slow":
            assert not attempts.flush(ledger.database, 0)
    finally:
        gate.set()
        assert attempts.flush(ledger.database, 5)


def test_retention_size_and_read_only_snapshot(recorded, ledger, monkeypatch):
    _, manager, _ = recorded
    monkeypatch.setattr(decision_recording, "MAX_ROWS", 2)
    manager.tick()
    assert attempts.flush(ledger.database, 5)
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM decision_record").fetchone()[0] <= 2
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    before = hashlib.sha256(ledger.database.path.read_bytes()).hexdigest()
    replay.read_snapshot(ledger.database.path)
    assert hashlib.sha256(ledger.database.path.read_bytes()).hexdigest() == before
    with (
        sqlite3.connect(ledger.database.path.as_uri() + "?mode=ro", uri=True) as connection,
        pytest.raises(sqlite3.OperationalError, match="readonly"),
    ):
        connection.execute("DELETE FROM decision_record")
    monkeypatch.setattr(decision_recording, "MAX_INPUT_BYTES", 1)
    manager.submit_job(job_class="other", owner="carol", argv=["true"])
    manager.tick()
    assert attempts.flush(ledger.database, 5)
    assert any(
        (row["inputs"] or {}).get("unavailable") == "size_limit"
        for row in replay.read_snapshot(ledger.database.path)
    )


def test_improvement_count_time_slices_loss_and_own_base(recorded):
    template = recorded[0][0]
    records = []
    for index in range(7):
        row = copy.deepcopy(template)
        row["id"] = index
        row["ts"] = f"2026-11-02T{index:02d}:00:00Z"
        job = dict(id=str(index), owner=f"owner-{index}", job_class="other", position=0)
        row["inputs"]["queued"] = [job]
        row["inputs"]["queue_epochs"] = dict(other=str(index))
        row["jobs"] = {
            str(index): dict(
                created_at="2026-11-01T00:00:00Z", admitted_at="2026-11-01T00:00:10Z", argv="[]"
            )
        }
        row["requests"] = {}
        records.append(row)
    candidate = SOURCE.replace("snapshot.load1 > ceilings.load1_max", "False")
    sources = {
        REVISION: SOURCE,
        "base": SOURCE,
        "candidate": candidate,
        "unrelated-main": candidate,
    }
    claim = dict(
        mode="improvement", kinds=["ceiling"], direction="release", minimum_loss_seconds=30
    )
    window = replay.Window("change", "functions", "2026-11-01T00:00:00Z", "base")
    result = replay.score(
        records,
        sources,
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert result["verdict"] == "supports"
    assert result["independent_flips"] == 6
    assert result["scored_through"] == "2026-11-02T05:00:00Z"
    assert result["recorded_loss_upper_bound"] == dict(
        queue_seconds=60, covered_queue_seconds=60, unknown_jobs=[]
    )
    assert not result["counts_only"]
    assert len(result["slices"]) == 3
    assert result["window_ready"]
    claim["minimum_loss_seconds"] = 100
    result = replay.score(
        records,
        sources,
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert result["verdict"] == "silent"
    window.last_scored_at = "2026-11-02T06:00:00Z"
    with pytest.raises(ValueError, match="no newer"):
        replay.score(
            records,
            sources,
            base="base",
            candidate="candidate",
            claim=claim,
            window=window,
            end="2026-11-07T00:00:00Z",
        )


def test_optional_snapshot_input_is_still_required(recorded):
    records = copy.deepcopy(recorded[0])
    del records[0]["inputs"]["snapshot"]["qdrant_observed_at"]
    result = evaluate(records)
    assert result["decisions"][0]["class"] == "unreplayable"


def test_recording_gap_lowers_coverage(recorded, ledger):
    _, manager, _ = recorded
    with manager.decisions._gap_lock:
        manager.decisions._gaps["ceiling"] = 50
    manager.tick()
    assert attempts.flush(ledger.database, 5)
    result = evaluate(replay.read_snapshot(ledger.database.path))
    assert result["coverage"]["ceiling"]["classes"]["unreplayable"] == 50
    assert result["verdict"] == "silent"


def test_guardrail_witnesses_remain_named_after_a_reviewer_ruling(recorded):
    records = copy.deepcopy(recorded[0])
    for row in records:
        row["recorded_success"] = True
    candidate = (
        SOURCE
        + """
_original = decide
def decide(kind, inputs):
    return {"outcome": "failed", "protected_data_incident": True}
"""
    )
    result = evaluate(records, candidate)
    for name in ("protected_data", "missing_reason_or_next_command", "false_failure"):
        assert result["guardrails"]["checks"][name]["status"] == "fail"
        assert result["guardrails"]["checks"][name]["witnesses"]
    assert result["verdict"] == "contradicts"


def test_queue_loss_unions_parallel_jobs_within_one_request(recorded):
    row = copy.deepcopy(recorded[0][0])
    queue = row["inputs"]["queued"][:2]
    row["inputs"]["queued"] = queue
    row["requests"] = {job["id"]: "one-request" for job in queue}
    row["jobs"] = {
        queue[0]["id"]: dict(created_at="2026-11-01T00:00:00Z", admitted_at="2026-11-01T00:00:10Z"),
        queue[1]["id"]: dict(created_at="2026-11-01T00:00:05Z", admitted_at="2026-11-01T00:00:20Z"),
    }
    assert replay.loss(row, row["outcome"]) == {"one-request": 20}


def test_recipe_opens_a_window_without_scoring_a_snapshot(tmp_path):
    claim = tmp_path / "claim.json"
    claim.write_text(
        json.dumps(
            dict(
                change="a-change",
                mode="improvement",
                registered_at="2020-01-01T00:00:00Z",
                kinds=["slot"],
                direction="release",
                minimum_loss_seconds=10,
            )
        )
    )
    window = tmp_path / "window.json"
    output = tmp_path / "score.json"
    script = Path(__file__).resolve().parents[1] / "scripts/replay.py"
    result = subprocess.run(
        [
            sys.executable,
            str(script),
            "--open-window",
            "--candidate",
            "HEAD",
            "--base",
            "HEAD",
            "--claim",
            str(claim),
            "--window",
            str(window),
            "--output",
            str(output),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    state = json.loads(window.read_text())
    assert state["last_scored_at"] is None
    assert state["change"] == "a-change"
    assert "opened_at" in json.loads(result.stdout)
    assert not output.exists()


def test_selection_claims_do_not_need_future_job_ids(recorded):
    row = next(row for row in recorded[0] if row["kind"] == "selection")
    queue = sorted(row["inputs"]["queued"], key=lambda job: job["position"])
    first, other = queue[0], next(job for job in queue if job["owner"] != queue[0]["owner"])
    assert replay.predicted(row, other["id"], first["id"], dict(direction="fifo"))
    row = copy.deepcopy(row)
    row["inputs"]["last_owner"] = first["owner"]
    assert replay.predicted(row, first["id"], other["id"], dict(direction="rotate_owner"))
    assert replay.is_target(row, dict(kinds=["selection"], job_class="other"))
    assert not replay.is_target(row, dict(kinds=["selection"], job_class="build"))


def test_snapshot_keeps_recorded_success_for_false_failure_review(recorded, ledger):
    _, manager, jobs = recorded
    assert attempts.flush(ledger.database, 5)
    ledger.finish_job(jobs[0].id, "succeeded")
    rows = replay.read_snapshot(ledger.database.path)
    selection = next(row for row in rows if row["kind"] == "selection")
    assert selection["recorded_success"]
    assert replay.guardrails(selection, {"outcome": "failed"}) == [
        "invalid_selection",
        "missing_reason_or_next_command",
        "false_failure",
    ]


def test_unexplained_main_drift_is_not_a_recording_fidelity_defect(recorded):
    changed = SOURCE.replace("snapshot.load1 > ceilings.load1_max", "False")
    with pytest.raises(ValueError, match="merged-change explanations"):
        replay.score(
            recorded[0],
            {REVISION: SOURCE, "main": changed},
            base="main",
            candidate="main",
            claim=dict(mode="refactor", kinds=[]),
        )


def test_selecting_no_job_after_a_recorded_selection_is_unnumbered_exposure(recorded):
    candidate = (
        SOURCE
        + """
_original = decide
def decide(kind, inputs):
    return None if kind == "selection" else _original(kind, inputs)
"""
    )
    result = evaluate(recorded[0], candidate)
    flip = next(item for item in result["decisions"] if item["class"] == "other_flip")
    assert flip["kind"] == "selection"
    assert flip["exposure"]
    assert flip["recorded_loss_upper_bound"] is None


def test_missing_optional_pressure_reading_is_not_filled_from_a_default(recorded):
    records = copy.deepcopy(recorded[0])
    pressure = asdict(decisions.PressureReading("pod", "group", records[0]["ts"], 0, 0, 0, 0))
    del pressure["interval_seconds"]
    records[0]["inputs"]["snapshot"]["qdrant_memory_pressure"] = pressure
    result = evaluate(records)
    assert result["decisions"][0]["class"] == "unreplayable"
    assert "interval_seconds" in result["decisions"][0]["reason"]


def independent_rows(template, count=6):
    rows = []
    for index in range(count):
        row = copy.deepcopy(template)
        row["id"] = index + 1000
        row["ts"] = f"2026-11-02T{index:02d}:00:00Z"
        row["inputs"]["clock"] = row["ts"]
        row["inputs"]["queue_epochs"] = {"other": str(index)}
        row["requests"] = {}
        for job in row["inputs"]["queued"]:
            job["owner"] = f"owner-{index}-{job['id']}"
        rows.append(row)
    return rows


@pytest.mark.parametrize("failure", ['raise TypeError("bug")', 'raise KeyError("invented")'])
def test_candidate_crashes_are_flips_even_when_coverage_floor_would_pass(recorded, failure):
    rows = independent_rows(recorded[0][0], 10)
    candidate = (
        SOURCE
        + f"""
_original = decide
def decide(kind, inputs):
    if inputs["clock"] == "2026-11-02T00:00:00Z":
        {failure}
    return _original(kind, inputs)
"""
    )
    result = evaluate(rows, candidate, settings=replay.Settings(coverage_floor=0.8))
    assert result["verdict"] == "contradicts"
    assert result["compared_flips"] == 1
    assert result["guardrails"]["witnesses"]["candidate_failure"] == [1000]


def test_candidate_read_of_absent_input_is_unreplayable(recorded):
    candidate = (
        SOURCE
        + """
_original = decide
def decide(kind, inputs):
    inputs['new_unrecorded_input']
    return _original(kind, inputs)
"""
    )
    result = evaluate(recorded[0], candidate)
    assert result["verdict"] == "silent"
    assert result["compared_flips"] == 0
    assert all(row["class"] == "unreplayable" for row in result["decisions"])


def test_legacy_is_reported_but_does_not_reduce_quality(recorded):
    rows = independent_rows(recorded[0][0])
    for kind in ("slot", "selection"):
        template = next(row for row in recorded[0] if row["kind"] == kind)
        extra = independent_rows(template)
        for row in extra:
            row["id"] += len(rows)
        rows += extra
    rows += [
        dict(
            id="legacy",
            ts=rows[0]["ts"],
            kind="legacy_admission",
            inputs=None,
            outcome=None,
            count=10000,
            missing="admission inputs absent",
        )
    ]
    result = evaluate(rows, settings=replay.Settings())
    assert result["verdict"] == "supports"
    assert result["coverage"]["legacy_admission"]["coverage"] == 0


def test_refactor_requires_minimum_and_declared_kinds(recorded):
    row = recorded[0][0]
    assert evaluate([row], settings=replay.Settings())["verdict"] == "silent"
    rows = independent_rows(row)
    assert evaluate(rows, settings=replay.Settings())["verdict"] == "silent"
    result = replay.score(
        rows,
        {REVISION: SOURCE},
        base=REVISION,
        candidate=REVISION,
        claim=dict(mode="refactor", kinds=["slot"]),
    )
    assert result["verdict"] == "silent"


def test_other_flip_does_not_add_to_target_bound(recorded):
    ceiling = copy.deepcopy(recorded[0][0])
    slot = next(copy.deepcopy(row) for row in recorded[0] if row["kind"] == "slot")
    slot["inputs"]["running"]["other"] = 1
    slot["inputs"]["job_class"] = "other"
    slot["outcome"] = decisions.decide("slot", slot["inputs"])
    slot["inputs"]["queue_epochs"] = {"other": "separate"}
    slot["id"] = 999
    slot["requests"] = {job["id"]: "other-" + job["id"] for job in slot["inputs"]["queued"]}
    for job in slot["inputs"]["queued"]:
        slot["jobs"][job["id"]]["created_at"] = "2026-11-01T00:00:00Z"
        slot["jobs"][job["id"]]["admitted_at"] = "2026-11-01T02:00:00Z"
    candidate = SOURCE.replace("snapshot.load1 > ceilings.load1_max", "False").replace(
        "current < limit", "True"
    )
    result = replay.score(
        [ceiling, slot],
        {REVISION: SOURCE, "candidate": candidate},
        base=REVISION,
        candidate="candidate",
        claim=dict(mode="correctness", kinds=["ceiling"], direction="release"),
        explanations={"999": "reviewed"},
        settings=replay.Settings(minimum_per_kind=1),
    )
    expected = sum(replay.loss(ceiling, ceiling["outcome"]).values())
    assert result["recorded_loss_upper_bound"]["covered_queue_seconds"] == expected
    assert any(row["class"] == "other_flip" for row in result["decisions"])


@pytest.mark.parametrize(
    "old_validation,new_validation", [(False, False), (True, False), (False, True)]
)
def test_selection_loss_and_events_follow_candidate_job(recorded, old_validation, new_validation):
    row = next(copy.deepcopy(row) for row in recorded[0] if row["kind"] == "selection")
    queue = sorted(row["inputs"]["queued"], key=lambda job: job["position"])[:2]
    row["inputs"]["queued"] = queue
    row["inputs"]["last_owner"] = None
    for job, seconds, valid in zip(queue, (1, 50), (old_validation, new_validation), strict=True):
        job["owner"] = "isolated:builder" if valid else job["id"]
        row["jobs"][job["id"]].update(
            created_at="2026-11-01T00:00:00Z", admitted_at=f"2026-11-01T00:00:{seconds:02d}Z"
        )
    row["outcome"] = decisions.decide("selection", row["inputs"])
    candidate = (
        SOURCE
        + """
_original = decide
def decide(kind, inputs):
    if kind == 'selection':
        return max(inputs['queued'], key=lambda job: job['position'])['id']
    return _original(kind, inputs)
"""
    )
    result = replay.score(
        [row],
        {REVISION: SOURCE, "candidate": candidate},
        base=REVISION,
        candidate="candidate",
        claim=dict(mode="correctness", kinds=["selection"], direction="fifo"),
        settings=replay.Settings(minimum_per_kind=1),
    )
    assert result["recorded_loss_upper_bound"]["covered_queue_seconds"] == (
        0 if new_validation else 50
    )
    assert result["targeted_events"] == (0 if new_validation else 1)
    assert result["decisions"][0]["eligible"] is (not new_validation)


def test_strict_partial_release_is_predicted():
    row = dict(kind="ceiling")
    a, b, c = dict(message="a"), dict(message="b"), dict(message="c")
    assert replay.predicted(row, [a, b], [b], dict(direction="release"))
    assert not replay.predicted(row, [a, b], [c], dict(direction="release"))
    assert not replay.predicted(row, [a], [a], dict(direction="release"))


def test_early_score_does_not_consume_window(recorded):
    rows = independent_rows(recorded[0][0], 1)
    window = replay.Window("change", "functions", "2026-11-01T00:00:00Z", REVISION)
    with pytest.raises(ValueError, match="window not ready"):
        replay.score(
            rows,
            {REVISION: SOURCE},
            base=REVISION,
            candidate=REVISION,
            claim=dict(
                mode="improvement", kinds=["ceiling"], direction="release", minimum_loss_seconds=1
            ),
            window=window,
            end="2026-11-03T00:00:00Z",
        )
    assert window.last_scored_at is None


def test_hold_messages_are_guardrails(recorded):
    row = recorded[0][0]
    assert replay.guardrails(row, [dict(message="")]) == ["missing_hold_message"]
    assert replay.guardrails(row, [dict(message="wait for capacity")]) == []
    candidate = (
        SOURCE
        + """
_original = decide
def decide(kind, inputs):
    result = _original(kind, inputs)
    return [dict(hold, message='') for hold in result] if kind in {'slot', 'ceiling'} else result
"""
    )
    assert evaluate(recorded[0], candidate)["verdict"] == "contradicts"


def test_explained_main_change_keeps_candidate_flip(recorded):
    row = recorded[0][0]
    main = SOURCE.replace(
        'f"load1 {snapshot.load1:.2f} exceeds {ceilings.load1_max:g}"', '"load exceeded"'
    )
    candidate = main.replace("snapshot.load1 > ceilings.load1_max", "False")
    result = replay.score(
        [row],
        {REVISION: SOURCE, "main": main, "candidate": candidate},
        base="main",
        candidate="candidate",
        claim=dict(mode="correctness", kinds=["ceiling"]),
        explanations={str(row["id"]): "merged wording"},
    )
    assert result["decisions"][0]["candidate_flip"]
    assert result["compared_flips"] == 1
    assert result["verdict"] != "supports"


def test_reopen_never_moves_before_previous_open_or_score():
    window = replay.Window("change", "new", "2026-11-05T00:00:00Z", "base", "2026-11-06T00:00:00Z")
    window.advance("old", "2026-11-01T00:00:00Z", "base")
    assert window.opened_at == "2026-11-06T00:00:00Z"


def test_hash_seed_nondeterminism_is_a_candidate_failure(recorded):
    row = next(copy.deepcopy(row) for row in recorded[0] if row["kind"] == "selection")
    row["inputs"]["queued"] = [
        dict(id=str(i), owner=f"owner{i}", position=i, job_class="other") for i in range(20)
    ]
    row["outcome"] = decisions.decide("selection", row["inputs"])
    candidate = SOURCE.replace(
        'list(dict.fromkeys(job["owner"] for job in candidates))',
        'list({job["owner"] for job in candidates})',
    )
    result = evaluate([row], candidate)
    assert result["verdict"] == "contradicts"
    assert "hash seeds" in result["decisions"][0]["reason"]


@pytest.mark.parametrize("size", [None, 0, -1])
def test_improvements_require_stated_positive_size(recorded, size):
    claim = dict(mode="improvement", kinds=["ceiling"])
    if size is not None:
        claim["minimum_loss_seconds"] = size
    with pytest.raises(ValueError, match="positive minimum_loss_seconds"):
        replay.score(
            recorded[0], {REVISION: SOURCE}, base=REVISION, candidate=REVISION, claim=claim
        )


@pytest.mark.parametrize("failure", ["submit", "crash", "rollback"])
def test_unmatched_launch_or_hold_is_unreplayable(recorded, ledger, monkeypatch, failure):
    _, manager, jobs = recorded
    if failure == "submit":
        monkeypatch.setattr(
            attempts,
            "submit",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("failed")),
        )
        manager._record_decision("selection", jobs[1].id)
    if failure == "crash":
        manager.decisions._pending = threading.BoundedSemaphore(0)
        manager._record_decision("selection", jobs[1].id)
        assert manager.decisions._gaps["selection"]
        manager.decisions = decision_recording.DecisionRecorder(ledger.database)
    # These are the real ledger effects, without a decision write. A rollback
    # uses exactly these old-compatible calls and supplies no tick identifier.
    ledger.mark_job_launching(jobs[1].id)
    ledger.set_job_hold(jobs[2].id, [dict(ceiling="slots.other", message="busy", current=1)])
    result = evaluate(replay.read_snapshot(ledger.database.path))
    assert result["coverage"]["selection"]["classes"]["unreplayable"] >= 1
    assert result["coverage"]["slot"]["classes"]["unreplayable"] >= 1
    assert result["verdict"] == "silent"


def test_size_marker_preserves_recording_gaps(recorded, ledger, monkeypatch):
    _, manager, _ = recorded
    monkeypatch.setattr(decision_recording, "MAX_INPUT_BYTES", 1)
    manager.decisions._gaps["selection"] = 27
    manager.tick()
    assert attempts.flush(ledger.database, 5)
    rows = replay.read_snapshot(ledger.database.path)
    assert any(row.get("count") == 27 and row["kind"] == "selection" for row in rows)


def test_shared_preselection_retired_in_unified_admission_and_legacy_replays(
    recorded, ledger, monkeypatch
):
    rows, manager, jobs = recorded
    # Legacy shared_selection records still replay cleanly.
    legacy_row = copy.deepcopy(next(row for row in rows if row["kind"] == "selection"))
    legacy_row["kind"] = "shared_selection"
    legacy_row["inputs"]["shared_jobs"] = [jobs[2].id]
    legacy_row["outcome"] = jobs[2].id
    result = evaluate([legacy_row])
    assert result["decisions"][0]["class"] == "same"

    # Live unified admission retires the shared_selection priority bypass: shared claims
    # compete fairly in the unified queue and record kind == "admission".
    class Shared:
        def __init__(self):
            self.jobs = {jobs[2].id}

        def renew_lease(self, **kwargs):
            pass

        def reconcile(self):
            pass

        def failures(self):
            return {}

        def allows_launch(self, *args, **kwargs):
            return True

    manager._shared = Shared()
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    ledger.finish_job(jobs[0].id, "succeeded")
    monkeypatch.setattr(
        manager,
        "_launch",
        lambda job: (
            ledger.mark_job_launching(job.id, evidence=manager._decision_evidence),
            ledger.mark_job_running(job.id),
            True,
        )[-1],
    )
    with ledger.database.transaction() as connection:
        before = connection.execute("SELECT MAX(id) FROM decision_record").fetchone()[0]
    manager.tick()
    manager._shared = None
    assert attempts.flush(ledger.database, 5)
    new_rows = [
        row
        for row in replay.read_snapshot(ledger.database.path)
        if isinstance(row["id"], int) and row["id"] > before
    ]
    assert [row["kind"] for row in new_rows] == ["admission"]
    assert not any(row["kind"] == "shared_selection" for row in new_rows)
    assert all(item["class"] == "same" for item in evaluate(new_rows)["decisions"])


def test_tick_stores_one_shared_input_and_reports_retention_capacity(config, ledger, monkeypatch):
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger), snapshot=healthy)
    manager._recovered = True
    monkeypatch.setattr(manager, "_launch", lambda job: True)
    for index in range(13):
        manager.submit_job(job_class="other", owner=str(index), argv=["true"])
    manager.tick()
    assert attempts.flush(ledger.database, 5)
    with ledger.database.transaction() as connection:
        count, inputs = connection.execute(
            "SELECT COUNT(*), COUNT(DISTINCT input_id) FROM decision_record"
        ).fetchone()
        assert count == 1
        assert inputs == 1
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    rows = replay.read_snapshot(ledger.database.path)
    assert all(item["class"] == "same" for item in evaluate(rows)["decisions"])
    # High tick rate over a short interval projects beyond the row cap over the age limit.
    extra = []
    for idx in range(1, 20):
        row = copy.deepcopy(rows[0])
        row["id"] = 100 + idx
        row["ts"] = replay.iso(replay.parse(row["ts"]) + replay.timedelta(seconds=idx))
        row["input_id"] = f"tick-{idx}"
        extra.append(row)
    capacity = replay.recording_capacity(rows + extra)
    assert capacity["projected_rows"] > capacity["row_cap"]
    assert capacity["projected_bytes"] > capacity["observed_bytes"]
    assert capacity["row_cap_would_shorten_age_limit"]
    assert capacity["effective_retention_seconds"] < capacity["age_limit_seconds"]


def test_row_cap_cannot_silently_shorten_retention(recorded, ledger, monkeypatch):
    _, manager, _ = recorded
    monkeypatch.setattr(decision_recording, "MAX_ROWS", 2)
    manager.tick()
    assert attempts.flush(ledger.database, 5)
    result = evaluate(replay.read_snapshot(ledger.database.path))
    assert result["coverage"]["recording_retention"]["classes"]["unreplayable"] > 0
    assert result["recording_capacity"]["status"] == "row_cap_truncated"
    assert result["verdict"] == "silent"


def test_worker_is_an_accidental_read_check_not_a_security_boundary(recorded):
    source = (
        SOURCE
        + """
import dataclasses
_original = decide
def decide(kind, inputs):
    dataclasses.sys.modules['time'].time()
    assert dataclasses.inspect.os.environ.get('HOME') is None
    return _original(kind, inputs)
"""
    )
    assert all("outcome" in entry for entry in replay.run_revision(source, recorded[0]).values())


def test_pressure_readiness_gate_stays_outside_replay(recorded, ledger, monkeypatch):
    _, manager, _ = recorded
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(manager, "_pressure_snapshot_ready", lambda snapshot: False)
    launched = []
    monkeypatch.setattr(manager, "_launch", lambda job: launched.append(job))
    with ledger.database.transaction() as connection:
        before = connection.execute("SELECT MAX(id) FROM decision_record").fetchone()[0]
    manager.tick()
    assert attempts.flush(ledger.database, 5)
    rows = [
        row
        for row in replay.read_snapshot(ledger.database.path)
        if isinstance(row["id"], int) and row["id"] > before
    ]
    assert [row["kind"] for row in rows] == ["admission"]
    assert not launched


def test_recipe_refuses_early_score_without_writing_files(recorded, tmp_path, monkeypatch):
    import importlib.util

    script = Path(__file__).resolve().parents[1] / "scripts/replay.py"
    spec = importlib.util.spec_from_file_location("replay_recipe", script)
    recipe = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(recipe)
    rows = independent_rows(recorded[0][0], 1)
    claim = tmp_path / "claim.json"
    claim.write_text(
        json.dumps(
            dict(
                change="change",
                registered_at="2020-01-01T00:00:00Z",
                mode="improvement",
                kinds=["ceiling"],
                direction="release",
                minimum_loss_seconds=10,
            )
        )
    )
    window = tmp_path / "window.json"
    original = json.dumps(
        dict(
            change="change",
            decision_digest=hashlib.sha256(SOURCE.encode()).hexdigest(),
            opened_at="2026-11-01T00:00:00Z",
            base_revision=REVISION,
            last_scored_at=None,
        )
    )
    window.write_text(original)
    output = tmp_path / "score.json"
    monkeypatch.setattr(
        recipe, "git", lambda *args: "2026-11-01T00:00:00Z" if args[0] == "show" else REVISION
    )
    monkeypatch.setattr(recipe, "source_at", lambda revision: SOURCE)
    monkeypatch.setattr(recipe, "read_snapshot", lambda path: rows)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(script),
            str(tmp_path / "snapshot.db"),
            "--base",
            REVISION,
            "--candidate",
            REVISION,
            "--claim",
            str(claim),
            "--window",
            str(window),
            "--end",
            "2026-11-03T00:00:00Z",
            "--output",
            str(output),
        ],
    )
    with pytest.raises(ValueError, match="window not ready"):
        recipe.main()
    assert window.read_text() == original
    assert not output.exists()


def test_expired_history_does_not_become_a_new_recording_gap(recorded, ledger):
    rows, _, jobs = recorded
    at = replay.parse(rows[-1]["ts"])
    old = replay.iso(at - decision_recording.RETENTION - replay.timedelta(days=1))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE decision_recording_state SET started_at=?, capped_through=?, capped_count=99",
            (replay.iso(at - 2 * decision_recording.RETENTION), old),
        )
        connection.execute(
            "INSERT INTO event(ts,kind,subject,message) VALUES(?,?,?,?)",
            (old, "job.launching", jobs[0].id, "expired input"),
        )
        event_id = connection.execute("SELECT last_insert_rowid()").fetchone()[0]
    current = replay.read_snapshot(ledger.database.path)
    assert not any(row["id"] in {f"event:{event_id}", "retention:row_cap"} for row in current)
    assert evaluate(current)["verdict"] == "supports"


def test_candidate_process_exit_is_unreplayable(recorded):
    candidate = SOURCE + "\ndef decide(kind, inputs):\n    raise SystemExit(0)\n"
    result = evaluate(recorded[0], candidate)
    assert result["verdict"] == "silent"
    assert result["compared_flips"] == 0
    assert {row["class"] for row in result["decisions"]} == {"unreplayable"}
    assert result["guardrails"]["status"] == "pass"


def test_worker_timeout_is_reported_as_a_failure(recorded, monkeypatch):
    budgets = []

    def timeout(*args, **kwargs):
        budgets.append(kwargs["timeout"])
        raise subprocess.TimeoutExpired("decision worker", 60)

    with monkeypatch.context() as worker_patch:
        worker_patch.setattr(replay.subprocess, "run", timeout)
        logs = replay.run_revision(SOURCE, recorded[0])
        replay.run_revision(SOURCE, recorded[0] * 2)
    assert all(entry["worker_timeout"] and "timeout" in entry["error"] for entry in logs.values())
    assert len(budgets) == 4
    assert budgets[2] > budgets[0] > 60


def test_recording_epoch_distinguishes_events_with_the_same_timestamp(ledger):
    at = "2026-11-01T00:00:00Z"
    with ledger.database.transaction() as connection:
        cursor = connection.execute(
            "INSERT INTO event(ts,kind,subject,message) VALUES(?,?,?,?)",
            (at, "job.launching", "old", "before instrumentation"),
        )
        old_id = cursor.lastrowid
        connection.execute(
            "UPDATE decision_recording_state SET started_at=?,started_event_id=?", (at, old_id)
        )
        cursor = connection.execute(
            "INSERT INTO event(ts,kind,subject,message) VALUES(?,?,?,?)",
            (at, "job.launching", "new", "after rollback"),
        )
        new_id = cursor.lastrowid
    rows = {row["id"]: row for row in replay.read_snapshot(ledger.database.path)}
    assert rows[f"event:{old_id}"]["kind"] == "legacy_admission"
    assert rows[f"event:{new_id}"]["kind"] == "selection"
    assert rows[f"event:{new_id}"]["missing"] == "admission event has no matching decision record"


@pytest.mark.parametrize("first_outcome", ["none", "crash"])
def test_missing_candidate_winner_cannot_hide_a_wrong_way_flip(recorded, first_outcome):
    template = next(row for row in recorded[0] if row["kind"] == "selection")
    rows = independent_rows(template, 7)
    for index, row in enumerate(rows):
        row["ts"] = f"2026-11-02T{index * 2:02d}:00:00Z"
        row["inputs"].update(clock=row["ts"], last_owner=None)
        row["inputs"]["queued"] = [
            dict(id=f"a{index}", owner=f"alice{index}", job_class="other", position=0),
            dict(id=f"b{index}", owner="bob", job_class="other", position=1),
        ]
        row["jobs"] = {
            job["id"]: dict(
                argv="[]", created_at="2026-11-01T00:00:00Z", admitted_at="2026-11-01T00:01:00Z"
            )
            for job in row["inputs"]["queued"]
        }
        row["outcome"] = decisions.decide("selection", row["inputs"])
    failure = "return None" if first_outcome == "none" else 'raise TypeError("candidate bug")'
    candidate = (
        SOURCE
        + f"""
_original = decide
def decide(kind, inputs):
    if kind == 'selection':
        if inputs['clock'] == '2026-11-02T00:00:00Z':
            {failure}
        return max(inputs['queued'], key=lambda job: job['position'])['id']
    return _original(kind, inputs)
"""
    )
    result = replay.score(
        rows,
        {REVISION: SOURCE, "base": SOURCE, "candidate": candidate},
        base="base",
        candidate="candidate",
        claim=dict(
            mode="improvement",
            kinds=["selection"],
            direction="owner",
            owner="bob",
            minimum_loss_seconds=1,
        ),
        window=replay.Window("selection", "functions", "2026-11-01T00:00:00Z", "base"),
        end="2026-11-09T00:00:00Z",
    )
    assert result["verdict"] == "contradicts"
    assert result["decisions"][0]["eligible"]
    assert result["decisions"][0]["direction"] == "opposite"
    assert result["decisions"][0]["exposure"]
    assert result["decisions"][0]["recorded_loss_upper_bound"] is None


@pytest.mark.parametrize("defect", [None, "too_few", "fidelity", "coverage", "rare_gap"])
def test_self_pools_counts_across_short_lived_revisions(recorded, tmp_path, monkeypatch, defect):
    import importlib.util

    script = Path(__file__).resolve().parents[1] / "scripts/replay.py"
    spec = importlib.util.spec_from_file_location("replay_recipe", script)
    recipe = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(recipe)
    rows = []
    for kind in ("ceiling", "slot", "selection"):
        template = next(row for row in recorded[0] if row["kind"] == kind)
        extra = independent_rows(template, {"too_few": 5, "rare_gap": 24}.get(defect, 6))
        for row in extra:
            row["id"] += len(rows)
        rows += extra
    short = next(row for row in rows if row["kind"] == "slot")
    short["inputs"]["revision"] = "short"
    if defect == "fidelity":
        short["outcome"] = [dict(message="wrong recording")]
    if defect in {"coverage", "rare_gap"}:
        rows += [dict(id="gap", ts=short["ts"], kind="slot", inputs=None, outcome=None)]
    # Report-only markers must not impose kinds or counts on either revision.
    for kind in ("legacy_admission", "recording_retention"):
        rows.append(dict(id=kind, ts=short["ts"], kind=kind, inputs=None, outcome=None, count=99))
    snapshot = tmp_path / "snapshot.db"
    snapshot.touch()
    output = tmp_path / "report.json"
    monkeypatch.setattr(recipe, "git", lambda *args: REVISION)
    monkeypatch.setattr(recipe, "source_at", lambda revision: SOURCE)
    monkeypatch.setattr(recipe, "read_snapshot", lambda path: rows)
    monkeypatch.setattr(
        sys, "argv", [str(script), str(snapshot), "--self", "--output", str(output)]
    )
    recipe.main()
    report = json.loads(output.read_text())
    assert report["verdict"] == ("silent" if defect not in {None, "rare_gap"} else "supports")
    assert len(report["self_replay"]) >= 3


@pytest.mark.parametrize("defect", [None, "coverage", "fidelity"])
def test_untargeted_kind_needs_quality_but_not_minimum_count(recorded, defect):
    rows = independent_rows(recorded[0][0])
    other = copy.deepcopy(next(row for row in recorded[0] if row["kind"] == "selection"))
    other["id"] = 9999
    if defect == "coverage":
        other["inputs"] = None
    elif defect == "fidelity":
        other["outcome"] = "incorrect winner"
    result = replay.score(
        rows + [other],
        {REVISION: SOURCE},
        base=REVISION,
        candidate=REVISION,
        claim=dict(mode="refactor", kinds=["ceiling"]),
    )
    assert result["verdict"] == ("silent" if defect else "supports")


def test_retention_marker_does_not_lower_quality(recorded, ledger):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE decision_recording_state SET capped_through=?, capped_count=1",
            (recorded[0][-1]["ts"],),
        )
    result = evaluate(replay.read_snapshot(ledger.database.path))
    assert result["verdict"] == "supports"
    assert result["coverage"]["recording_retention"]["coverage"] == 0
    assert result["recording_capacity"]["status"] == "row_cap_truncated"


def test_recording_cap_covers_estimated_retention_load():
    # The estimated production rate is about 104k decisions per retained month.
    span = 2 * decision_recording.RETENTION.total_seconds() / 104_000
    at = replay.parse("2026-11-01T00:00:00Z")
    rows = [
        dict(
            id=i,
            kind="slot",
            input_id=str(i),
            ts=replay.iso(at + replay.timedelta(seconds=i * span)),
        )
        for i in range(2)
    ]
    capacity = replay.recording_capacity(rows)
    assert capacity["projected_rows"] == pytest.approx(104_000, rel=1e-6)
    assert not capacity["row_cap_would_shorten_age_limit"]
    assert capacity["effective_retention_seconds"] == capacity["age_limit_seconds"]


@pytest.mark.parametrize("role", ["recording", "base", "candidate"])
@pytest.mark.parametrize(
    "failure", ["transient_timeout", "timeout", "later_seed_timeout", "exit", "oserror", "invalid"]
)
def test_worker_failures_are_retried_and_classified(recorded, monkeypatch, role, failure):
    sources = {name: SOURCE + f"\n# {name}\n" for name in ("candidate", REVISION, "base")}
    rows = copy.deepcopy(recorded[0])
    for row in rows:
        row["inputs"]["decision_digest"] = hashlib.sha256(sources[REVISION].encode()).hexdigest()
    original = replay.subprocess.run
    calls = []

    def flaky(command, **kwargs):
        source = json.loads(kwargs["input"])["source"]
        if source == sources[role]:
            calls.append(kwargs)
            if failure == "transient_timeout" and len(calls) > 1:
                return original(command, **kwargs)
            if failure == "later_seed_timeout" and len(calls) == 1:
                return original(command, **kwargs)
            if failure in {"timeout", "transient_timeout", "later_seed_timeout"}:
                raise subprocess.TimeoutExpired(command, kwargs["timeout"])
            if failure == "oserror":
                raise OSError("worker unavailable")
            return subprocess.CompletedProcess(command, 1 if failure == "exit" else 0, "broken", "")
        return original(command, **kwargs)

    with monkeypatch.context() as worker_patch:
        worker_patch.setattr(replay.subprocess, "run", flaky)
        result = replay.score(
            rows,
            sources,
            base="base",
            candidate="candidate",
            claim=dict(mode="refactor", kinds=[]),
            settings=replay.Settings(minimum_per_kind=1),
        )
    assert len(calls) >= 2
    assert calls[0]["timeout"] > 60
    if failure == "transient_timeout":
        assert result["verdict"] == "supports"
        assert {row["class"] for row in result["decisions"]} == {"same"}
    elif role == "candidate" and failure in {"timeout", "later_seed_timeout"}:
        assert result["verdict"] == "contradicts"
        assert result["guardrails"]["witnesses"]["candidate_failure"]
        assert all("timeout" in row["reason"] for row in result["decisions"])
    else:
        assert result["verdict"] == "silent"
        assert result["compared_flips"] == 0
        assert {row["class"] for row in result["decisions"]} == {"unreplayable"}
        assert result["guardrails"]["status"] == "pass"


@pytest.mark.parametrize("eligible", [False, True])
def test_explained_candidate_flip_only_blocks_support_when_eligible(recorded, eligible):
    old = copy.deepcopy(recorded[0][0])
    main = SOURCE.replace(
        'f"load1 {snapshot.load1:.2f} exceeds {ceilings.load1_max:g}"', '"load exceeded"'
    )
    rows = independent_rows(old)
    for index, row in enumerate(rows):
        row["inputs"].update(
            revision="base", decision_digest=hashlib.sha256(main.encode()).hexdigest()
        )
        row["outcome"] = [dict(hold, message="load exceeded") for hold in row["outcome"]]
        row["inputs"]["queued"] = row["inputs"]["queued"][:1]
        row["jobs"] = {f"{index}-{key}": job for key, job in row["jobs"].items()}
        for job in row["inputs"]["queued"]:
            job["id"] = f"{index}-{job['id']}"
        for job in row["jobs"].values():
            job.update(created_at="2026-11-01T00:00:00Z", admitted_at="2026-11-01T00:00:10Z")
    old["ts"] = "2026-11-01T00:30:00Z" if eligible else "2026-10-20T00:00:00Z"
    result = replay.score(
        [old] + rows,
        {
            REVISION: SOURCE,
            "base": main,
            "candidate": main.replace("snapshot.load1 > ceilings.load1_max", "False"),
        },
        base="base",
        candidate="candidate",
        claim=dict(
            mode="improvement", kinds=["ceiling"], direction="release", minimum_loss_seconds=1
        ),
        window=replay.Window("change", "functions", "2026-11-01T00:00:00Z", "base"),
        end="2026-11-09T00:00:00Z",
        explanations={str(old["id"]): "merged wording"},
    )
    assert result["decisions"][0]["class"] == "explained_change"
    assert result["decisions"][0]["candidate_flip"]
    assert result["decisions"][0]["eligible"] == eligible
    assert result["verdict"] == ("silent" if eligible else "supports")


@pytest.mark.parametrize("baseline_defect", ["timeout", "fidelity", "digest"])
def test_candidate_timeout_requires_a_successful_baseline(recorded, monkeypatch, baseline_defect):
    rows = copy.deepcopy(recorded[0])
    candidate = SOURCE + "\n# candidate timeout\n"
    if baseline_defect == "fidelity":
        rows[0]["outcome"] = [dict(message="bad recording")]
    elif baseline_defect == "digest":
        rows[0]["inputs"]["decision_digest"] = "wrong digest"
    original = replay.subprocess.run

    def timeout(command, **kwargs):
        source = json.loads(kwargs["input"])["source"]
        if source == candidate or baseline_defect == "timeout":
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        return original(command, **kwargs)

    with monkeypatch.context() as worker_patch:
        worker_patch.setattr(replay.subprocess, "run", timeout)
        # Restrict to the defective baseline row to avoid healthy rows witnessing timeouts.
        result = evaluate(rows[:1], candidate)
    assert result["verdict"] == "silent"
    assert result["compared_flips"] == 0
    assert result["guardrails"]["status"] == "pass"


def _as_schema2(row):
    item = copy.deepcopy(row)
    inputs = item["inputs"]
    inputs["schema"] = 2
    for key in ("active_jobs", "pressure", "classes", "tier_queue_epochs"):
        inputs.pop(key, None)
    inputs["config_version"] = decision_recording.digest(
        {key: inputs[key] for key in ("slots", "ceilings")}
    )
    inputs["queued"] = [
        {k: v for k, v in job.items() if k in {"id", "owner", "job_class", "position", "stores"}}
        for job in inputs["queued"]
    ]
    return item


def _as_schema3(row):
    item = copy.deepcopy(row)
    inputs = item["inputs"]
    inputs["schema"] = 3
    inputs["queued"] = [job | {"demand": None, "demand_source": None} for job in inputs["queued"]]
    if isinstance(inputs.get("active_jobs"), list):
        inputs["active_jobs"] = [
            job | {"demand": None, "demand_source": None} for job in inputs["active_jobs"]
        ]
    return item


def test_schema2_schema3_and_schema4_backwards_compatibility(recorded, ledger):
    # Test schema 2 (legacy ceiling/slot/selection), schema 3 (null-demand), and live schema 4
    # (unified admission with populated demand) replaying cleanly together.
    legacy_rows = copy.deepcopy(recorded[0])
    schema2_rows = []
    schema3_rows = []
    for offset, row in enumerate(legacy_rows):
        old2 = _as_schema2(row)
        old2["id"] = 5000 + offset
        old2["ts"] = f"2026-11-01T00:00:{offset:02d}Z"
        old2["inputs"]["clock"] = old2["ts"]
        schema2_rows.append(old2)
        old3 = _as_schema3(row)
        old3["id"] = 6000 + offset
        old3["ts"] = f"2026-11-01T00:05:{offset:02d}Z"
        old3["inputs"]["clock"] = old3["ts"]
        schema3_rows.append(old3)
    # Record a real schema 4 unified admission decision with populated demand.
    _, manager, _ = recorded
    manager._recovered = True
    manager.submit_job(job_class="other", owner="dana", argv=["true"])
    with ledger.database.transaction() as connection:
        before = connection.execute("SELECT MAX(id) FROM decision_record").fetchone()[0]
    manager.tick()
    assert attempts.flush(ledger.database, 5)
    schema4_rows = [
        row
        for row in replay.read_snapshot(ledger.database.path)
        if isinstance(row["id"], int) and row["id"] > before
    ]
    assert schema4_rows and all(row["kind"] == "admission" for row in schema4_rows)
    assert all(row["inputs"]["schema"] == 4 for row in schema4_rows)
    assert all(
        all(
            job["demand"] is not None and job["demand_source"] == "default"
            for job in row["inputs"]["queued"]
        )
        for row in schema4_rows
    )
    # Retained-history refactor replay (window=None) replays historical schema 2, 3, and 4 together.
    mixed = schema2_rows + schema3_rows + schema4_rows
    result = evaluate(mixed)
    assert result["verdict"] == "supports"
    assert result["flips"] == 0
    assert all(item["class"] == "same" for item in result["decisions"])
    assert all(
        value["coverage"] == 1 and value["fidelity"] == 1 for value in result["coverage"].values()
    )

    # Prospective improvement windows still refuse to pool schema 3 and schema 4 (ADR 0028).
    aligned_s4 = copy.deepcopy(schema4_rows[:1])
    aligned_s4[0]["ts"] = "2026-11-01T00:10:00Z"
    aligned_s4[0]["inputs"]["clock"] = aligned_s4[0]["ts"]
    window = replay.Window("mixed", "functions", "2026-10-31T00:00:00Z", "base")
    with pytest.raises(ValueError, match="recording formats differ"):
        replay.score(
            schema3_rows[:1] + aligned_s4,
            {REVISION: SOURCE, "base": SOURCE, "candidate": SOURCE},
            base="base",
            candidate="candidate",
            claim=dict(
                mode="improvement", kinds=["ceiling"], direction="release", minimum_loss_seconds=1
            ),
            settings=replay.Settings(minimum_count=10, minimum_per_kind=1),
            window=window,
            end="2026-11-08T00:00:00Z",
        )


def _admission_row(
    row_id,
    ts,
    *,
    queued,
    outcome,
    source_text,
    tier_queue_epochs=None,
    jobs=None,
):
    inputs = dict(
        schema=3,
        clock=ts,
        revision="adm-base",
        config_version="cfg",
        decision_digest=hashlib.sha256(source_text.encode()).hexdigest(),
        readings={"sample_id": None, "observed_at": None, "unavailable": None},
        queued=queued,
        active_jobs=[],
        pressure={"cpu_some10": 0.0, "memory_some10": 0.0, "io_some10": 0.0},
        slots={"build": 1, "other": 1},
        classes={
            "build": {"priority": "foreground", "enabled": True},
            "other": {"priority": "background", "enabled": True},
        },
        ceilings={"load1_max": 10.0, "mem_available_min_gib": 1.0},
    )
    if tier_queue_epochs is not None:
        inputs["tier_queue_epochs"] = tier_queue_epochs
    return dict(
        id=row_id,
        ts=ts,
        kind="admission",
        inputs=inputs,
        outcome=outcome,
        jobs=jobs
        or {
            job["id"]: dict(
                created_at="2026-11-01T00:00:00Z",
                admitted_at="2026-11-01T00:01:00Z",
                argv="[]",
            )
            for job in queued
        },
        requests={},
    )


@pytest.mark.parametrize("explicit_epochs", [True, False])
def test_unified_admission_tier_queue_epochs_reset_when_tier_clears(explicit_epochs):
    base_src = """
def decide(kind, inputs):
    admitted = []
    holds = {}
    for job in sorted(inputs["queued"], key=lambda j: j["position"]):
        if job.get("hold_slot"):
            holds[job["id"]] = [{"ceiling": "slots.build", "message": "slot busy"}]
        else:
            admitted.append(job["id"])
    return {"admitted": admitted, "holds": holds}
"""
    cand_src = """
def decide(kind, inputs):
    admitted = [job["id"] for job in sorted(inputs["queued"], key=lambda j: j["position"])]
    return {"admitted": admitted, "holds": {}}
"""
    fg1 = dict(
        id="fg-1",
        owner="alice",
        job_class="build",
        position=0,
        priority="foreground",
        hold_slot=True,
    )
    fg1_clear = dict(fg1, hold_slot=False)
    bg1 = dict(
        id="bg-1", owner="bob", job_class="other", position=0, priority="background", hold_slot=True
    )
    fg2 = dict(
        id="fg-2",
        owner="carol",
        job_class="build",
        position=0,
        priority="foreground",
        hold_slot=True,
    )

    rows = [
        # Tick 1: fg-1 held (epoch 1) -> candidate releases (target_flip #1).
        _admission_row(
            1,
            "2026-11-02T00:00:00Z",
            queued=[fg1],
            outcome={
                "admitted": [],
                "holds": {"fg-1": [{"ceiling": "slots.build", "message": "slot busy"}]},
            },
            source_text=base_src,
            tier_queue_epochs={"foreground": "fg-ep1", "background": "bg-ep1"}
            if explicit_epochs
            else None,
        ),
        # Tick 2: fg-1 still held in SAME foreground epoch -> downstream!
        _admission_row(
            2,
            "2026-11-02T00:01:00Z",
            queued=[fg1],
            outcome={
                "admitted": [],
                "holds": {"fg-1": [{"ceiling": "slots.build", "message": "slot busy"}]},
            },
            source_text=base_src,
            tier_queue_epochs={"foreground": "fg-ep1", "background": "bg-ep1"}
            if explicit_epochs
            else None,
        ),
        # Tick 3: background job held in its own tier -> NOT downstream of foreground flip!
        _admission_row(
            3,
            "2026-11-02T00:02:00Z",
            queued=[bg1],
            outcome={
                "admitted": [],
                "holds": {"bg-1": [{"ceiling": "slots.build", "message": "slot busy"}]},
            },
            source_text=base_src,
            tier_queue_epochs={"foreground": "fg-ep1", "background": "bg-ep1"}
            if explicit_epochs
            else None,
        ),
        # Tick 4: foreground clears (zero held jobs remain in foreground; closes fg-ep1).
        _admission_row(
            4,
            "2026-11-02T00:03:00Z",
            queued=[fg1_clear],
            outcome={"admitted": ["fg-1"], "holds": {}},
            source_text=base_src,
            tier_queue_epochs={"foreground": "fg-ep1", "background": "bg-ep1"}
            if explicit_epochs
            else None,
        ),
        # Tick 5: new foreground job fg-2 arrives in fresh epoch fg-ep2 -> NOT downstream!
        _admission_row(
            5,
            "2026-11-02T00:04:00Z",
            queued=[fg2],
            outcome={
                "admitted": [],
                "holds": {"fg-2": [{"ceiling": "slots.build", "message": "slot busy"}]},
            },
            source_text=base_src,
            tier_queue_epochs={"foreground": "fg-ep2", "background": "bg-ep1"}
            if explicit_epochs
            else None,
        ),
    ]
    window = replay.Window("adm-epochs", "functions", "2026-11-01T00:00:00Z", "adm-base")
    result = replay.score(
        rows,
        {"adm-base": base_src, "cand": cand_src},
        base="adm-base",
        candidate="cand",
        claim=dict(
            mode="improvement",
            kinds=["admission"],
            direction="replace",
            two_sided=True,
            release_prefixes=["slots."],
            protect_prefixes=["demand."],
            minimum_loss_seconds=60,
            max_exposure_fraction=0.5,
        ),
        settings=replay.Settings(minimum_count=3, minimum_per_kind=1),
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    classes = {item["id"]: item["class"] for item in result["decisions"]}
    assert classes[1] == "target_flip"
    assert classes[2] == "downstream"
    assert classes[3] == "target_flip"
    assert classes[4] == "downstream"
    assert classes[5] == "target_flip"
    assert result["two_sided"]["released_events"] == 3
    assert result["verdict"] == "supports"


def _two_sided_slot_rows(
    template, *, release_count, expose_count, rehold_count=0, release_sec=100, expose_sec=30
):
    # Place expose and rehold rows before release rows so all sit inside the prospective window.
    rows = []
    idx = 0
    for _ in range(expose_count):
        row = copy.deepcopy(template)
        row["id"] = 2000 + idx
        row["ts"] = f"2026-11-02T{idx // 6:02d}:{(idx % 6) * 10:02d}:00Z"
        row["inputs"].update(
            clock=row["ts"],
            job_class="other",
            job_id=f"exp-{idx}",
            running={"other": 0},
            slots={"other": 1},
            queue_epochs={"other": f"ep-{idx}"},
            queued=[dict(id=f"exp-{idx}", owner=f"owner-e-{idx}", job_class="other", position=0)],
        )
        row["jobs"] = {
            f"exp-{idx}": dict(
                created_at="2026-11-01T00:00:00Z",
                admitted_at=replay.iso(
                    replay.parse("2026-11-01T00:00:00Z") + replay.timedelta(seconds=expose_sec)
                ),
                argv="[]",
            )
        }
        row["requests"] = {}
        row["outcome"] = decisions.decide("slot", row["inputs"])
        assert row["outcome"] == []
        rows.append(row)
        idx += 1
    for _ in range(rehold_count):
        row = copy.deepcopy(template)
        row["id"] = 2000 + idx
        row["ts"] = f"2026-11-02T{idx // 6:02d}:{(idx % 6) * 10:02d}:00Z"
        row["inputs"].update(
            clock=row["ts"],
            job_class="other",
            job_id=f"reh-{idx}",
            running={"other": 1},
            slots={"other": 1},
            queue_epochs={"other": f"ep-{idx}"},
            queued=[dict(id=f"reh-{idx}", owner=f"owner-h-{idx}", job_class="other", position=0)],
        )
        row["jobs"] = {
            f"reh-{idx}": dict(
                created_at="2026-11-01T00:00:00Z",
                admitted_at="2026-11-01T00:01:00Z",
                argv="[]",
            )
        }
        row["requests"] = {}
        row["outcome"] = decisions.decide("slot", row["inputs"])
        rows.append(row)
        idx += 1
    for _ in range(release_count):
        row = copy.deepcopy(template)
        row["id"] = 2000 + idx
        row["ts"] = f"2026-11-02T{idx // 6:02d}:{(idx % 6) * 10:02d}:00Z"
        row["inputs"].update(
            clock=row["ts"],
            job_class="other",
            job_id=f"rel-{idx}",
            running={"other": 1},
            slots={"other": 1},
            queue_epochs={"other": f"ep-{idx}"},
            queued=[dict(id=f"rel-{idx}", owner=f"owner-r-{idx}", job_class="other", position=0)],
        )
        row["jobs"] = {
            f"rel-{idx}": dict(
                created_at="2026-11-01T00:00:00Z",
                admitted_at=replay.iso(
                    replay.parse("2026-11-01T00:00:00Z") + replay.timedelta(seconds=release_sec)
                ),
                argv="[]",
            )
        }
        row["requests"] = {}
        row["outcome"] = decisions.decide("slot", row["inputs"])
        assert row["outcome"] and row["outcome"][0]["ceiling"] == "slots.other"
        rows.append(row)
        idx += 1
    return rows


def _two_sided_candidate(*, protect_ceiling="demand.ram", protect_message="demand shortfall"):
    return (
        SOURCE
        + f"""
_original = decide
def decide(kind, inputs):
    if kind == "slot":
        job_id = inputs.get("job_id") or ""
        if job_id.startswith("rel-"):
            return []
        if job_id.startswith("exp-") or job_id.startswith("reh-"):
            return [dict(ceiling={protect_ceiling!r}, message={protect_message!r})]
    return _original(kind, inputs)
"""
    )


def test_two_sided_replacement_verdicts(recorded):
    slot_template = next(row for row in recorded[0] if row["kind"] == "slot")
    window = replay.Window("adr-0028", "functions", "2026-11-01T00:00:00Z", "base")

    # 1. Supports: observed release wait >= floor, exposure within caps, 0 guardrails.
    rows = _two_sided_slot_rows(
        slot_template,
        release_count=6,
        expose_count=2,
        rehold_count=0,
        release_sec=100,
        expose_sec=1,
    )
    claim = dict(
        mode="improvement",
        kinds=["slot"],
        direction="replace",
        two_sided=True,
        release_prefixes=["slots."],
        protect_prefixes=["demand."],
        minimum_loss_seconds=400,
        max_exposure_fraction=0.5,
        max_exposure_count=3,
    )
    result = replay.score(
        rows,
        {REVISION: SOURCE, "base": SOURCE, "candidate": _two_sided_candidate()},
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert result["verdict"] == "supports"
    assert result["two_sided"]["released_events"] == 6
    assert result["two_sided"]["exposed_events"] == 2
    assert result["two_sided"]["exposure_fraction"] == pytest.approx(2 / 6)
    assert result["two_sided"]["released_queue_seconds"] == 600
    assert "exposed_seconds" not in result["two_sided"]
    assert "net_loss_seconds" not in result["two_sided"]
    assert not result["two_sided"]["exposure_cap_exceeded"]

    # 1b. Rehold (slots.* -> demand.*) counts neither as new exposure nor out-of-class.
    rows_with_rehold = _two_sided_slot_rows(
        slot_template,
        release_count=6,
        expose_count=1,
        rehold_count=1,
        release_sec=100,
        expose_sec=1,
    )
    # Place the rehold row at the same timestamp as the 6th release so all 8 sit inside the window.
    rehold_row = next(r for r in rows_with_rehold if r["inputs"]["job_id"].startswith("reh-"))
    rehold_row["ts"] = rows_with_rehold[-1]["ts"]
    rehold_row["inputs"]["clock"] = rehold_row["ts"]
    rows_with_rehold.sort(key=lambda r: replay.parse(r["ts"]))
    res_rehold = replay.score(
        rows_with_rehold,
        {REVISION: SOURCE, "base": SOURCE, "candidate": _two_sided_candidate()},
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert res_rehold["verdict"] == "supports"
    assert res_rehold["two_sided"]["reheld_flips"] == 1
    assert res_rehold["two_sided"]["exposed_events"] == 1
    assert res_rehold["two_sided"]["out_of_class_flips"] == 0

    # 2. Contradicts: exceeds max_exposure_fraction (4 / 6 > 0.5).
    rows_over_frac = _two_sided_slot_rows(slot_template, release_count=6, expose_count=4)
    res_over_frac = replay.score(
        rows_over_frac,
        {REVISION: SOURCE, "base": SOURCE, "candidate": _two_sided_candidate()},
        base="base",
        candidate="candidate",
        claim=claim | {"max_exposure_count": 10},
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert res_over_frac["verdict"] == "contradicts"
    assert res_over_frac["two_sided"]["exposure_cap_exceeded"]

    # 3. Contradicts: exceeds max_exposure_count (2 > 1).
    res_over_count = replay.score(
        rows,
        {REVISION: SOURCE, "base": SOURCE, "candidate": _two_sided_candidate()},
        base="base",
        candidate="candidate",
        claim=claim | {"max_exposure_count": 1},
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert res_over_count["verdict"] == "contradicts"
    assert res_over_count["two_sided"]["exposure_cap_exceeded"]

    # 4. Contradicts: guardrail failure (empty hold message).
    res_guardrail = replay.score(
        rows,
        {
            REVISION: SOURCE,
            "base": SOURCE,
            "candidate": _two_sided_candidate(protect_message=""),
        },
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert res_guardrail["verdict"] == "contradicts"
    assert res_guardrail["guardrails"]["status"] == "fail"
    assert res_guardrail["guardrails"]["witnesses"]["missing_hold_message"]

    # 5. Contradicts: unexplained out-of-class flip (non-demand hold).
    res_out_of_class = replay.score(
        rows,
        {
            REVISION: SOURCE,
            "base": SOURCE,
            "candidate": _two_sided_candidate(protect_ceiling="load1_max"),
        },
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert res_out_of_class["verdict"] == "contradicts"
    assert res_out_of_class["two_sided"]["unexplained_out_of_class_flips"] >= 1

    # 6. Contradicts: sufficient count, within exposure cap, but observed release wait below floor.
    rows_low_loss = _two_sided_slot_rows(
        slot_template, release_count=6, expose_count=1, release_sec=10
    )
    res_low_loss = replay.score(
        rows_low_loss,
        {REVISION: SOURCE, "base": SOURCE, "candidate": _two_sided_candidate()},
        base="base",
        candidate="candidate",
        claim=claim | {"minimum_loss_seconds": 100},
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert res_low_loss["verdict"] == "contradicts"
    assert res_low_loss["two_sided"]["released_queue_seconds"] == 60

    # 7. Silent (inconclusive): below minimum_count with exposure within cap & 0 guardrail failures.
    rows_few = _two_sided_slot_rows(slot_template, release_count=3, expose_count=1)
    res_few = replay.score(
        rows_few,
        {REVISION: SOURCE, "base": SOURCE, "candidate": _two_sided_candidate()},
        base="base",
        candidate="candidate",
        claim=claim | {"minimum_loss_seconds": 50},
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert res_few["verdict"] == "silent"
    assert res_few["counts_only"]


def test_two_sided_unknown_exposure_fails_safe(recorded):
    slot_template = next(row for row in recorded[0] if row["kind"] == "slot")
    window = replay.Window("adr-0028", "functions", "2026-11-01T00:00:00Z", "base")
    rows = _two_sided_slot_rows(slot_template, release_count=6, expose_count=2, release_sec=100)
    # Strip owner identity on exposed jobs so they cannot be safely counted under the exposure cap.
    for row in rows:
        if row["inputs"]["job_id"].startswith("exp-"):
            row["inputs"]["queued"][0]["owner"] = ""
    claim = dict(
        mode="improvement",
        kinds=["slot"],
        direction="replace",
        two_sided=True,
        release_prefixes=["slots."],
        protect_prefixes=["demand."],
        minimum_loss_seconds=100,
        max_exposure_fraction=0.5,
    )
    result = replay.score(
        rows,
        {REVISION: SOURCE, "base": SOURCE, "candidate": _two_sided_candidate()},
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert result["verdict"] == "silent"
    assert len(result["two_sided"]["unknown_exposure"]) == 2


def test_two_sided_explained_exposures_still_count_toward_cap(recorded):
    slot_template = next(row for row in recorded[0] if row["kind"] == "slot")
    window = replay.Window("adr-0028", "functions", "2026-11-01T00:00:00Z", "base")
    # 9 newly held load1_max jobs vs 6 released slots.* jobs, all 9 explained by reviewer.
    rows = _two_sided_slot_rows(slot_template, release_count=6, expose_count=9, release_sec=100)
    explanations = {
        str(row["id"]): "reviewed out-of-class hold"
        for row in rows
        if row["inputs"]["job_id"].startswith("exp-")
    }
    claim = dict(
        mode="improvement",
        kinds=["slot"],
        direction="replace",
        two_sided=True,
        release_prefixes=["slots."],
        protect_prefixes=["demand."],
        minimum_loss_seconds=100,
        max_exposure_fraction=0.5,
    )
    result = replay.score(
        rows,
        {
            REVISION: SOURCE,
            "base": SOURCE,
            "candidate": _two_sided_candidate(protect_ceiling="load1_max"),
        },
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
        explanations=explanations,
    )
    assert result["verdict"] == "contradicts"
    assert result["two_sided"]["exposed_events"] == 9
    assert result["two_sided"]["explained_out_of_class_flips"] == 9
    assert result["two_sided"]["unexplained_out_of_class_flips"] == 0
    assert result["two_sided"]["exposure_cap_exceeded"]


def test_two_sided_explained_change_exposures_count_toward_cap(recorded):
    slot_template = next(row for row in recorded[0] if row["kind"] == "slot")
    window = replay.Window("adr-0028", "functions", "2026-11-01T00:00:00Z", "base")
    # Recording revision held exp-* on load1_max; base (main) admits them; candidate holds them on
    # demand.ram. Even with both `<id>` and `candidate:<id>` explanations, all 9 must count toward
    # the exposure cap (and give zero release credit).
    recording_src = (
        SOURCE
        + """
_original = decide
def decide(kind, inputs):
    if kind == "slot" and (inputs.get("job_id") or "").startswith("exp-"):
        return [dict(ceiling="load1_max", message="recorded old load hold")]
    return _original(kind, inputs)
"""
    )
    recording_digest = hashlib.sha256(recording_src.encode()).hexdigest()
    rows = _two_sided_slot_rows(slot_template, release_count=6, expose_count=9, release_sec=100)
    explanations = {}
    for row in rows:
        if row["inputs"]["job_id"].startswith("exp-"):
            row["inputs"]["revision"] = "old-rec"
            row["inputs"]["decision_digest"] = recording_digest
            row["outcome"] = [dict(ceiling="load1_max", message="recorded old load hold")]
            explanations[str(row["id"])] = "main removed old load hold"
            explanations["candidate:" + str(row["id"])] = "candidate re-holds on demand"
    claim = dict(
        mode="improvement",
        kinds=["slot"],
        direction="replace",
        two_sided=True,
        release_prefixes=["slots."],
        protect_prefixes=["demand."],
        minimum_loss_seconds=100,
        max_exposure_fraction=0.5,
    )
    result = replay.score(
        rows,
        {
            REVISION: SOURCE,
            "old-rec": recording_src,
            "base": SOURCE,
            "candidate": _two_sided_candidate(),
        },
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
        explanations=explanations,
    )
    assert result["verdict"] == "contradicts"
    assert result["two_sided"]["released_events"] == 6
    assert result["two_sided"]["exposed_events"] == 9
    assert result["two_sided"]["exposure_cap_exceeded"]


def test_two_sided_target_selection_deferrals_count_as_exposure(recorded):
    slot_template = next(row for row in recorded[0] if row["kind"] == "slot")
    sel_template = next(row for row in recorded[0] if row["kind"] == "selection")
    window = replay.Window("adr-0028", "functions", "2026-11-01T00:00:00Z", "base")

    slot_rows = _two_sided_slot_rows(
        slot_template, release_count=6, expose_count=0, release_sec=100
    )
    sel_rows = []
    explanations = {}
    for idx in range(9):
        row = copy.deepcopy(sel_template)
        row["id"] = 4000 + idx
        # Place selection deferrals before the 6th slot release so all sit inside the window.
        row["ts"] = f"2026-11-02T00:00:{idx:02d}Z"
        row["inputs"].update(
            clock=row["ts"],
            job_class="other",
            last_owner=None,
            queue_epochs={"other": f"sel-ep-{idx}"},
            queued=[dict(id=f"sel-{idx}", owner=f"owner-s-{idx}", job_class="other", position=0)],
        )
        row["jobs"] = {
            f"sel-{idx}": dict(
                created_at="2026-11-01T00:00:00Z",
                admitted_at="2026-11-01T00:00:10Z",
                argv="[]",
            )
        }
        row["requests"] = {}
        row["outcome"] = decisions.decide("selection", row["inputs"])
        assert row["outcome"] == f"sel-{idx}"
        sel_rows.append(row)
        explanations[str(row["id"])] = "reviewed selection deferral"

    candidate = (
        _two_sided_candidate()
        + """
_prev = decide
def decide(kind, inputs):
    if kind == "selection":
        return None
    return _prev(kind, inputs)
"""
    )
    claim = dict(
        mode="improvement",
        kinds=["slot", "selection"],
        direction="replace",
        two_sided=True,
        release_prefixes=["slots."],
        protect_prefixes=["demand."],
        minimum_loss_seconds=100,
        max_exposure_fraction=0.5,
    )
    result = replay.score(
        sel_rows + slot_rows,
        {REVISION: SOURCE, "base": SOURCE, "candidate": candidate},
        base="base",
        candidate="candidate",
        claim=claim,
        settings=replay.Settings(minimum_per_kind=1),
        window=window,
        end="2026-11-09T00:00:00Z",
        explanations=explanations,
    )
    assert result["verdict"] == "contradicts"
    assert result["two_sided"]["released_events"] == 6
    assert result["two_sided"]["exposed_events"] == 9
    assert result["two_sided"]["explained_out_of_class_flips"] == 9
    assert result["two_sided"]["exposure_cap_exceeded"]


def test_two_sided_no_timestamps_on_exposed_jobs_still_counted_without_seconds(recorded):
    slot_template = next(row for row in recorded[0] if row["kind"] == "slot")
    window = replay.Window("adr-0028", "functions", "2026-11-01T00:00:00Z", "base")
    rows = _two_sided_slot_rows(slot_template, release_count=6, expose_count=4, release_sec=100)
    for row in rows:
        if row["inputs"]["job_id"].startswith("exp-"):
            row["jobs"] = {}
    claim = dict(
        mode="improvement",
        kinds=["slot"],
        direction="replace",
        two_sided=True,
        release_prefixes=["slots."],
        protect_prefixes=["demand."],
        minimum_loss_seconds=100,
        max_exposure_fraction=0.5,
    )
    result = replay.score(
        rows,
        {REVISION: SOURCE, "base": SOURCE, "candidate": _two_sided_candidate()},
        base="base",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert result["verdict"] == "contradicts"
    assert result["two_sided"]["exposed_events"] == 4
    assert result["two_sided"]["exposure_cap_exceeded"]


def test_correctness_mode_handles_explicit_none_minimum_loss_seconds(recorded):
    rows = independent_rows(recorded[0][0])
    for index, row in enumerate(rows):
        row["inputs"]["queued"] = [
            dict(id=f"job-{index}", owner=f"owner-{index}", job_class="other", position=0)
        ]
        row["jobs"] = {
            f"job-{index}": dict(
                created_at="2026-11-01T00:00:00Z",
                admitted_at="2026-11-01T00:00:10Z",
                argv="[]",
            )
        }
    candidate = SOURCE.replace("snapshot.load1 > ceilings.load1_max", "False")
    result = replay.score(
        rows,
        {REVISION: SOURCE, "base": SOURCE, "candidate": candidate},
        base="base",
        candidate="candidate",
        claim=dict(
            mode="correctness",
            kinds=["ceiling"],
            direction="release",
            minimum_loss_seconds=None,
        ),
        settings=replay.Settings(minimum_per_kind=1),
    )
    assert result["verdict"] == "supports"


@pytest.mark.parametrize(
    "bad_claim,match",
    [
        (
            dict(mode="improvement", kinds=["slot"], two_sided=True, minimum_loss_seconds=10),
            "explicit exposure cap",
        ),
        (
            dict(
                mode="improvement",
                kinds=["slot"],
                two_sided=True,
                minimum_loss_seconds=10,
                max_exposure_fraction=1.0,
            ),
            "max_exposure_fraction",
        ),
        (
            dict(
                mode="improvement",
                kinds=["slot"],
                two_sided=True,
                minimum_loss_seconds=10,
                max_exposure_seconds=120,
            ),
            "max_exposure_seconds is not supported",
        ),
        (
            dict(
                mode="refactor",
                kinds=["slot"],
                two_sided=True,
                max_exposure_fraction=0.5,
            ),
            "require mode='improvement'",
        ),
        (
            dict(
                mode="correctness",
                kinds=["slot"],
                two_sided=True,
                max_exposure_fraction=0.5,
            ),
            "require mode='improvement'",
        ),
        (
            dict(
                mode="correctness",
                kinds=["slot"],
                direction="replace",
                max_exposure_fraction=0.5,
            ),
            "require mode='improvement'",
        ),
    ],
)
def test_two_sided_claim_validation(bad_claim, match):
    with pytest.raises(ValueError, match=match):
        replay.validate_claim(bad_claim)


def test_unified_admission_guardrails_and_snapshot_event_matching(ledger):
    row = _admission_row(
        1,
        "2026-11-02T00:00:00Z",
        queued=[dict(id="j1", owner="alice", job_class="build", position=0, priority="foreground")],
        outcome={"admitted": ["j1"], "holds": {}},
        source_text="def decide(kind, inputs): return {}",
    )
    assert replay.guardrails(row, {"admitted": ["j1"], "holds": {}}) == []
    assert replay.guardrails(row, {"admitted": ["unknown"], "holds": {}}) == ["invalid_selection"]
    assert replay.guardrails(
        row, {"admitted": [], "holds": {"j1": [{"ceiling": "demand.ram", "message": ""}]}}
    ) == ["missing_hold_message"]
    assert replay.guardrails(
        row,
        {"admitted": ["j1"], "holds": {"j1": [{"ceiling": "demand.ram", "message": "shortfall"}]}},
    ) == ["invalid_selection"]

    # Snapshot event matching pairs job.launching and demand.* job.held against admission records.
    ts = "2026-11-02T00:00:00Z"
    inputs = row["inputs"] | {"decision_tick": "tick-adm-1"}
    payload = json.dumps(inputs, sort_keys=True)
    input_id = hashlib.sha256(payload.encode()).hexdigest()
    outcome = {
        "admitted": ["j1"],
        "holds": {"j2": [{"ceiling": "demand.ram", "message": "demand shortfall"}]},
    }
    inputs["queued"].append(
        dict(id="j2", owner="bob", job_class="build", position=1, priority="foreground")
    )
    payload = json.dumps(inputs, sort_keys=True)
    input_id = hashlib.sha256(payload.encode()).hexdigest()
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT OR REPLACE INTO decision_recording_state(id, started_at, started_event_id) "
            "VALUES(1, ?, 0)",
            (ts,),
        )
        connection.execute(
            "INSERT INTO decision_input(id, ts, message) VALUES(?,?,?)",
            (input_id, ts, payload),
        )
        connection.execute(
            "INSERT INTO decision_record(ts, kind, input_id, outcome, context) VALUES(?,?,?,?,?)",
            (ts, "admission", input_id, json.dumps(outcome), "{}"),
        )
        connection.execute(
            "INSERT INTO event(ts, kind, subject, message) VALUES(?,?,?,?)",
            (ts, "job.launching", "j1", json.dumps({"decision_tick": "tick-adm-1"})),
        )
        connection.execute(
            "INSERT INTO event(ts, kind, subject, message) VALUES(?,?,?,?)",
            (
                ts,
                "job.held",
                "j2",
                json.dumps(
                    {
                        "decision_tick": "tick-adm-1",
                        "holds": [{"ceiling": "demand.ram", "message": "demand shortfall"}],
                    }
                ),
            ),
        )
    snapshot_rows = replay.read_snapshot(ledger.database.path)
    assert [r["kind"] for r in snapshot_rows] == ["admission"]
    assert not any(r.get("missing") for r in snapshot_rows)


def test_self_replay_scopes_sources_per_revision(recorded, tmp_path, monkeypatch):
    import importlib.util

    script = Path(__file__).resolve().parents[1] / "scripts/replay.py"
    spec = importlib.util.spec_from_file_location("replay_recipe_scoped", script)
    recipe = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(recipe)

    rows = []
    revs = ("rev-a", "rev-b", "rev-c")
    sources_by_rev = {rev: SOURCE + f"\n# {rev}\n" for rev in revs}
    for rev_idx, rev in enumerate(revs):
        digest = hashlib.sha256(sources_by_rev[rev].encode()).hexdigest()
        for kind in ("ceiling", "slot", "selection"):
            template = next(row for row in recorded[0] if row["kind"] == kind)
            extra = independent_rows(template, 2)
            for row in extra:
                row["id"] += (rev_idx + 1) * 10000 + len(rows)
                row["inputs"]["revision"] = rev
                row["inputs"]["decision_digest"] = digest
            rows += extra

    seen_score_sources = []
    original_score = recipe.score

    def spying_score(subset, src_map, **kwargs):
        seen_score_sources.append((kwargs["base"], set(src_map.keys())))
        return original_score(subset, src_map, **kwargs)

    run_calls = []
    original_run_revision = replay.run_revision

    def spying_run_revision(source, valid_rows):
        run_calls.append(len(valid_rows))
        return original_run_revision(source, valid_rows)

    snapshot = tmp_path / "snapshot.db"
    snapshot.touch()
    output = tmp_path / "self.json"
    monkeypatch.setattr(recipe, "score", spying_score)
    monkeypatch.setattr(replay, "run_revision", spying_run_revision)
    monkeypatch.setattr(recipe, "git", lambda *args: "rev-c")
    monkeypatch.setattr(recipe, "source_at", lambda rev: sources_by_rev.get(rev, SOURCE))
    monkeypatch.setattr(recipe, "read_snapshot", lambda path: rows)
    monkeypatch.setattr(
        sys, "argv", [str(script), str(snapshot), "--self", "--output", str(output)]
    )
    recipe.main()

    report = json.loads(output.read_text())
    assert report["verdict"] == "supports"
    assert seen_score_sources == [(rev, {rev}) for rev in revs]
    # Exactly one run_revision call per revision (3 total), never N*N (9).
    assert len(run_calls) == len(revs)


def test_unified_admission_live_self_replay_zero_flips_and_deterministic(
    config, ledger, monkeypatch
):
    monkeypatch.setattr(decision_recording, "recording_revision", lambda: REVISION)
    cfg = replace(
        config,
        pressure_relief=False,
        ceilings=replace(config.ceilings, load1_max=10.0, mem_available_min_gib=4.0),
    )
    observation = replace(healthy(), load1=20.0, mem_available_bytes=20 * 1024**3)
    manager = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger), snapshot=lambda: observation)
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(
        manager,
        "_launch",
        lambda job: (
            ledger.mark_job_launching(job.id, evidence=manager._decision_evidence),
            ledger.mark_job_running(job.id),
            True,
        )[-1],
    )
    demand = {"ram_bytes": 6 * 1024**3, "cpu_cores": 4.0}
    jobs = [
        manager.submit_job(job_class="build", owner="alice", argv=["true"], demand=demand),
        manager.submit_job(job_class="eval", owner="bob", argv=["true"], demand=demand),
        manager.submit_job(
            job_class="other", owner="carol", argv=["true"], demand=demand, background=True
        ),
    ]
    # Tick 1: reactive load1 ceiling holds all 3 jobs.
    manager.tick()
    # Tick 2: healthy; synchronous booking admits 2 jobs (alice + bob), holds carol on demand.ram.
    observation = replace(healthy(), load1=1.0, mem_available_bytes=20 * 1024**3)
    manager.tick()
    # Tick 3: alice finishes -> carol admitted.
    ledger.finish_job(jobs[0].id, "succeeded")
    manager.tick()
    assert attempts.flush(ledger.database, 5)

    rows = replay.read_snapshot(ledger.database.path)
    assert len(rows) == 3
    assert {row["kind"] for row in rows} == {"admission"}
    result = evaluate(rows, SOURCE)
    assert result["verdict"] == "supports", result
    assert result["flips"] == 0
    assert result["guardrails"]["status"] == "pass"
    assert result["coverage"]["admission"]["coverage"] == 1
    assert result["coverage"]["admission"]["fidelity"] == 1
    assert {item["class"] for item in result["decisions"]} == {"same"}


def test_two_sided_replacement_scores_actual_decisions_against_schema4_baseline(recorded):
    # Construct baseline 01715865-style source where `slot` uses static slot_holds,
    # then score our actual candidate SOURCE (`src/cobox/tower/decisions.py`) under the
    # exact ADR 0028 two-sided replacement claim registered on issue #20.
    baseline_source = (
        SOURCE
        + """
_cand_decide = decide
def decide(kind, inputs):
    if kind == "slot":
        for key in (
            "clock", "revision", "config_version", "readings", "queued", "slots", "ceilings"
        ):
            inputs[key]
        return slot_holds(inputs["job_class"], inputs["running"], inputs["slots"])
    return _cand_decide(kind, inputs)
"""
    )
    baseline_digest = hashlib.sha256(baseline_source.encode()).hexdigest()
    gib = 1024**3
    slot_tpl = next(row for row in recorded[0] if row["kind"] == "slot")
    ceil_tpl = next(row for row in recorded[0] if row["kind"] == "ceiling")
    sel_tpl = next(row for row in recorded[0] if row["kind"] == "selection")

    rows = []
    idx = 0

    def _base_snapshot(mem_gib=40, load1=1.0):
        return replace(
            healthy(),
            load1=load1,
            mem_available_bytes=mem_gib * gib,
        ).as_dict()

    # Place ceiling, selection, expose, rehold, and disabled rows BEFORE the 6 release rows
    # so every kind sits inside the prospective window before target_keys hits minimum_count.
    for kind, tpl in (("ceiling", ceil_tpl), ("selection", sel_tpl)):
        for k in range(6):
            row = copy.deepcopy(tpl)
            row["id"] = 5000 + (0 if kind == "ceiling" else 100) + k
            ts = f"2026-11-02T00:{(0 if kind == 'ceiling' else 10) + k:02d}:00Z"
            row["ts"] = ts
            row["inputs"].update(
                schema=4,
                clock=ts,
                revision="base0171",
                decision_digest=baseline_digest,
                queue_epochs={"other": f"ep-{kind}-{k}"},
            )
            row["requests"] = {}
            rows.append(row)

    # 2 protected exposures (base: free slot [] -> candidate: demand.ram hold; 2/6 = 0.33 <= 0.5).
    for _ in range(2):
        row = copy.deepcopy(slot_tpl)
        row["id"] = 4000 + idx
        ts = f"2026-11-02T{idx + 1:02d}:00:00Z"
        row["ts"] = ts
        jid = f"exp-{idx}"
        row["inputs"].update(
            schema=4,
            clock=ts,
            revision="base0171",
            decision_digest=baseline_digest,
            snapshot=_base_snapshot(mem_gib=20, load1=1.0),  # raw RAM headroom = 20 - 16 = 4 GiB
            job_class="other",
            job_id=jid,
            running={"other": 1},
            slots={"build": 2, "ingest": 0, "eval": 2, "other": 2},
            classes={
                "build": {"priority": "foreground", "enabled": True},
                "ingest": {"priority": "foreground", "enabled": False},
                "eval": {"priority": "foreground", "enabled": True},
                "other": {"priority": "foreground", "enabled": True},
            },
            queue_epochs={"other": f"ep-{idx}"},
            active_jobs=[
                {
                    "id": f"act-exp-{idx}",
                    "job_class": "other",
                    "owner": "busy",
                    "priority": "foreground",
                    "admitted_at": ts,
                    "started_at": ts,
                    "memory_current_bytes": 0,
                    "demand": {"ram_bytes": 3 * gib, "cpu_cores": 1.0},
                    "demand_source": "learned",
                    "shared_claim_identity": None,
                }
            ],
            queued=[
                {
                    "id": jid,
                    "owner": f"owner-e-{idx}",
                    "job_class": "other",
                    "position": 0,
                    "priority": "foreground",
                    "created_at": ts,
                    "demand": {"ram_bytes": 3 * gib, "cpu_cores": 1.0},
                    "demand_source": "learned",
                }
            ],
        )
        row["outcome"] = []
        row["jobs"] = {
            jid: {
                "created_at": "2026-11-01T00:00:00Z",
                "admitted_at": "2026-11-01T00:00:05Z",
                "argv": "[]",
            }
        }
        row["requests"] = {}
        rows.append(row)
        idx += 1

    # 6 released slot holds (base: slots.other -> candidate: [] admit; 60s each -> 360s >= 300s).
    last_release_ts = ""
    for _ in range(6):
        row = copy.deepcopy(slot_tpl)
        row["id"] = 4000 + idx
        ts = f"2026-11-02T{idx + 1:02d}:00:00Z"
        last_release_ts = ts
        row["ts"] = ts
        jid = f"rel-{idx}"
        row["inputs"].update(
            schema=4,
            clock=ts,
            revision="base0171",
            decision_digest=baseline_digest,
            snapshot=_base_snapshot(mem_gib=40, load1=1.0),
            job_class="other",
            job_id=jid,
            running={"other": 1},
            slots={"build": 2, "ingest": 0, "eval": 2, "other": 1},
            classes={
                "build": {"priority": "foreground", "enabled": True},
                "ingest": {"priority": "foreground", "enabled": False},
                "eval": {"priority": "foreground", "enabled": True},
                "other": {"priority": "foreground", "enabled": True},
            },
            queue_epochs={"other": f"ep-{idx}"},
            active_jobs=[
                {
                    "id": f"act-{idx}",
                    "job_class": "other",
                    "owner": "busy",
                    "priority": "foreground",
                    "admitted_at": ts,
                    "started_at": ts,
                    "memory_current_bytes": 1 * gib,
                    "demand": {"ram_bytes": 2 * gib, "cpu_cores": 2.0},
                    "demand_source": "default",
                    "shared_claim_identity": None,
                }
            ],
            queued=[
                {
                    "id": jid,
                    "owner": f"owner-r-{idx}",
                    "job_class": "other",
                    "position": 0,
                    "priority": "foreground",
                    "created_at": ts,
                    "demand": {"ram_bytes": 2 * gib, "cpu_cores": 2.0},
                    "demand_source": "default",
                }
            ],
        )
        row["outcome"] = decisions.slot_holds("other", {"other": 1}, row["inputs"]["slots"])
        row["jobs"] = {
            jid: {
                "created_at": "2026-11-01T00:00:00Z",
                "admitted_at": "2026-11-01T00:01:00Z",
                "argv": "[]",
            }
        }
        row["requests"] = {}
        rows.append(row)
        idx += 1

    # 1 rehold (slots.other -> demand.ram) and 1 disabled lock (slots.ingest=0 -> same),
    # placed at the closing timestamp so all 6 releases + rehold + disabled sit inside the window.
    for is_disabled in (False, True):
        row = copy.deepcopy(slot_tpl)
        row["id"] = 4000 + idx
        ts = last_release_ts
        row["ts"] = ts
        cls = "ingest" if is_disabled else "other"
        jid = f"misc-{idx}"
        row["inputs"].update(
            schema=4,
            clock=ts,
            revision="base0171",
            decision_digest=baseline_digest,
            snapshot=_base_snapshot(mem_gib=20, load1=1.0),
            job_class=cls,
            job_id=jid,
            running={cls: 0 if is_disabled else 1},
            slots={"build": 2, "ingest": 0, "eval": 2, "other": 1},
            classes={
                "build": {"priority": "foreground", "enabled": True},
                "ingest": {"priority": "foreground", "enabled": False},
                "eval": {"priority": "foreground", "enabled": True},
                "other": {"priority": "foreground", "enabled": True},
            },
            queue_epochs={cls: f"ep-{idx}"},
            active_jobs=(
                []
                if is_disabled
                else [
                    {
                        "id": f"act-reh-{idx}",
                        "job_class": "other",
                        "owner": "busy",
                        "priority": "foreground",
                        "admitted_at": ts,
                        "started_at": ts,
                        "memory_current_bytes": 0,
                        "demand": {"ram_bytes": 3 * gib, "cpu_cores": 1.0},
                        "demand_source": "learned",
                        "shared_claim_identity": None,
                    }
                ]
            ),
            queued=[
                {
                    "id": jid,
                    "owner": f"owner-m-{idx}",
                    "job_class": cls,
                    "position": 0,
                    "priority": "foreground",
                    "created_at": ts,
                    "demand": {"ram_bytes": 3 * gib, "cpu_cores": 1.0},
                    "demand_source": "learned",
                }
            ],
        )
        row["outcome"] = decisions.slot_holds(cls, row["inputs"]["running"], row["inputs"]["slots"])
        row["jobs"] = {
            jid: {
                "created_at": "2026-11-01T00:00:00Z",
                "admitted_at": "2026-11-01T00:01:00Z",
                "argv": "[]",
            }
        }
        row["requests"] = {}
        rows.append(row)
        idx += 1

    claim = {
        "mode": "improvement",
        "two_sided": True,
        "direction": "replace",
        "kinds": ["slot", "ceiling", "selection"],
        "release_prefixes": ["slots."],
        "protect_prefixes": ["demand."],
        "minimum_loss_seconds": 300,
        "max_exposure_fraction": 0.5,
    }
    window = replay.Window("issue-20-adr0028", "cand", "2026-11-01T00:00:00Z", "base0171")
    result = replay.score(
        rows,
        {"base0171": baseline_source, "candidate": SOURCE},
        base="base0171",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert result["verdict"] == "supports", result
    assert result["guardrails"]["status"] == "pass"
    ts_summary = result["two_sided"]
    assert ts_summary["released_events"] == 6
    assert ts_summary["exposed_events"] == 2
    assert ts_summary["reheld_flips"] == 1
    assert ts_summary["unexplained_out_of_class_flips"] == 0
    assert ts_summary["released_queue_seconds"] == 360
    assert ts_summary["exposure_fraction"] == pytest.approx(2 / 6)
    assert not ts_summary["exposure_cap_exceeded"]


def test_two_sided_multi_launch_tick_prevents_inflated_release_and_hidden_exposure(
    recorded, config, ledger
):
    """Regression for PR #220 B1: multi-launch ticks never inflate releases or hide exposures."""
    gib = 1024**3
    slot_tpl = next(row for row in recorded[0] if row["kind"] == "slot")
    ts = "2026-11-02T12:00:00Z"
    classes = {
        "build": {"priority": "foreground", "enabled": True},
        "ingest": {"priority": "foreground", "enabled": True},
        "eval": {"priority": "foreground", "enabled": True},
        "other": {"priority": "foreground", "enabled": True},
    }
    snap = replace(healthy(), load1=1.0, mem_available_bytes=36 * gib).as_dict()  # 36-16=20 GiB

    job_a = {
        "id": "job-A",
        "owner": "alice",
        "job_class": "build",
        "position": 0,
        "priority": "foreground",
        "created_at": ts,
        "demand": {"ram_bytes": 12 * gib, "cpu_cores": 2.0},
        "demand_source": "explicit",
    }
    job_b = {
        "id": "job-B",
        "owner": "bob",
        "job_class": "build",
        "position": 1,
        "priority": "foreground",
        "created_at": ts,
        "demand": {"ram_bytes": 12 * gib, "cpu_cores": 2.0},
        "demand_source": "explicit",
    }

    # 1. Opus's exact probe (same-class multi-launch):
    #    build slots=1, two 12 GiB queued jobs (A, B), 20 GiB raw headroom, active_jobs=[].
    #    Baseline launches A (running["build"]=1) and holds B on slots.build on BOTH records.
    base_inputs = copy.deepcopy(slot_tpl["inputs"])
    base_inputs.update(
        schema=4,
        clock=ts,
        snapshot=snap,
        job_class="build",
        running={"build": 1, "other": 0},
        slots={"build": 1, "ingest": 1, "eval": 1, "other": 1},
        classes=classes,
        active_jobs=[],
    )
    # 1a. Per-job record for B WITH same_tick_selected_ids (updated read_snapshot):
    #     promotes A directly into active_jobs and holds B on demand.ram.
    per_job_inputs = copy.deepcopy(base_inputs) | {
        "job_id": "job-B",
        "queued": [job_a, job_b],
        "same_tick_selected_ids": ["job-A"],
    }
    per_job_outcome = decisions.decide("slot", per_job_inputs)
    assert [h["ceiling"] for h in per_job_outcome] == ["demand.ram"]

    # 1a-legacy. Per-job record WITHOUT same_tick_selected_ids (unmodified main 01715865):
    #     running["build"] (1) > active_jobs (0) -> safe fallback to slots.build.
    per_job_legacy = copy.deepcopy(base_inputs) | {"job_id": "job-B", "queued": [job_a, job_b]}
    assert [h["ceiling"] for h in decisions.decide("slot", per_job_legacy)] == ["slots.build"]

    # 1b. Class-level record WITH tick_queued (updated read_snapshot): holds B on demand.ram
    #     (EXACT match with per-job record and live execution — zero inflated release!).
    cls_with_tick = copy.deepcopy(base_inputs) | {
        "job_id": None,
        "queued": [job_b | {"position": 0}],
        "tick_queued": [job_a, job_b],
    }
    cls_with_tick_outcome = decisions.decide("slot", cls_with_tick)
    assert [h["ceiling"] for h in cls_with_tick_outcome] == ["demand.ram"]

    # 1c. Class-level record WITHOUT tick_queued (unmodified main 01715865 harness):
    #     detects running["build"] (1) > active_jobs count (0) and falls back cleanly to
    #     legacy slots.build (zero inflated release!).
    cls_legacy_harness = copy.deepcopy(base_inputs) | {
        "job_id": None,
        "queued": [job_b | {"position": 0}],
    }
    cls_legacy_outcome = decisions.decide("slot", cls_legacy_harness)
    assert [h["ceiling"] for h in cls_legacy_outcome] == ["slots.build"]

    # 2. Multi-class tick: A (build, 12 GiB) + B (other, 12 GiB), 20 GiB raw headroom.
    #    Baseline launches A (running["build"]=1) and allows B on `other` (slots.other=1).
    #    With tick_queued, candidate deducts A and holds B on demand.ram (exposure NOT hidden!).
    other_b = job_b | {"job_class": "other"}
    multi_cls = copy.deepcopy(base_inputs) | {
        "job_class": "other",
        "job_id": None,
        "queued": [other_b | {"position": 0}],
        "tick_queued": [job_a, other_b],
    }
    multi_cls_outcome = decisions.decide("slot", multi_cls)
    assert [h["ceiling"] for h in multi_cls_outcome] == ["demand.ram"]

    # 3. Empty-queue loop termination record (no remaining jobs of class): stays slots.build.
    empty_cls = copy.deepcopy(base_inputs) | {
        "job_id": None,
        "queued": [],
        "tick_queued": [job_a],
    }
    assert [h["ceiling"] for h in decisions.decide("slot", empty_cls)] == ["slots.build"]

    # 4. End-to-end read_snapshot populates tick_queued with the complete start-of-tick queue
    #    while still exposing context["queue_ids"] as queued.
    now_ts = timestamp()
    recorder = decision_recording.DecisionRecorder(ledger.database)
    full_inputs = copy.deepcopy(base_inputs) | {
        "clock": now_ts,
        "queued": [job_a | {"created_at": now_ts}, job_b | {"created_at": now_ts}],
        "readings": {"sample_id": None, "observed_at": now_ts, "unavailable": None},
    }
    recorder.record(
        "slot",
        full_inputs
        | {
            "_context": {
                "job_class": "build",
                "job_id": None,
                "queued": [job_b],
                "running": {"build": 1, "other": 0},
            }
        },
        decisions.slot_holds("build", {"build": 1}, base_inputs["slots"]),
    )
    attempts.drain(ledger.database)
    snap_rows = replay.read_snapshot(ledger.database.path)
    slot_row = [row for row in snap_rows if row["kind"] == "slot"][-1]
    assert [j["id"] for j in slot_row["inputs"]["queued"]] == ["job-B"]
    assert [j["id"] for j in slot_row["inputs"]["tick_queued"]] == ["job-A", "job-B"]
    assert [h["ceiling"] for h in decisions.decide("slot", slot_row["inputs"])] == ["demand.ram"]

    # 5. Empty-queue / zero-affected-job rows classify cleanly as same (never out_of_class).
    empty_row = {
        "kind": "slot",
        "inputs": {"job_class": "build", "queued": []},
    }
    cls_empty = replay.classify_replacement(
        empty_row,
        [{"ceiling": "slots.build", "message": "build full"}],
        [],
        {"release_prefixes": ["slots."], "protect_prefixes": ["demand."]},
    )
    assert cls_empty["side"] == "same"
    assert cls_empty["direction"] == "same"


def test_two_sided_owner_rotation_same_tick_launch_never_inflates_releases(recorded, ledger):
    """Regression for PR #220 round-2 blocker: owner rotation in main never inflates releases."""
    baseline_source = (
        SOURCE
        + """
_cand_decide = decide
def decide(kind, inputs):
    if kind == "slot":
        for key in (
            "clock", "revision", "config_version", "readings", "queued", "slots", "ceilings"
        ):
            inputs[key]
        return slot_holds(inputs["job_class"], inputs["running"], inputs["slots"])
    return _cand_decide(kind, inputs)
"""
    )
    baseline_digest = hashlib.sha256(baseline_source.encode()).hexdigest()
    gib = 1024**3
    slot_tpl = next(row for row in recorded[0] if row["kind"] == "slot")
    now_ts = timestamp()
    tick_id = "tick-owner-rotation-probe"
    classes = {
        "build": {"priority": "foreground", "enabled": True},
        "ingest": {"priority": "foreground", "enabled": True},
        "eval": {"priority": "foreground", "enabled": True},
        "other": {"priority": "foreground", "enabled": True},
    }
    snap = replace(healthy(), load1=1.0, mem_available_bytes=36 * gib).as_dict()  # 36-16=20 GiB
    job_a = {
        "id": "rot-A",
        "owner": "alice",
        "job_class": "other",
        "position": 0,
        "priority": "foreground",
        "created_at": now_ts,
        "demand": {"ram_bytes": 12 * gib, "cpu_cores": 2.0},
        "demand_source": "explicit",
    }
    job_b = {
        "id": "rot-B",
        "owner": "bob",
        "job_class": "other",
        "position": 1,
        "priority": "foreground",
        "created_at": now_ts,
        "demand": {"ram_bytes": 12 * gib, "cpu_cores": 2.0},
        "demand_source": "explicit",
    }
    slots = {"build": 1, "ingest": 1, "eval": 1, "other": 1}

    # Record a real main-style tick where last_owner=alice -> selection picks B (pos 1),
    # launches B (running["other"]=1), and holds A (pos 0) on slots.other in BOTH the
    # class-level slot record and the per-job slot record.
    recorder = decision_recording.DecisionRecorder(ledger.database)
    tick_inputs = copy.deepcopy(slot_tpl["inputs"])
    tick_inputs.pop("tick_queued", None)
    tick_inputs.pop("same_tick_selected_ids", None)
    tick_inputs.update(
        schema=4,
        clock=now_ts,
        decision_tick=tick_id,
        snapshot=snap,
        slots=slots,
        classes=classes,
        active_jobs=[],
        queued=[job_a, job_b],
        running={"other": 0},
        queue_epochs={"other": "ep-rot"},
        readings={"sample_id": None, "observed_at": now_ts, "unavailable": None},
    )
    # 1. Selection chooses B (bob) because last_owner == alice.
    recorder.record(
        "selection",
        tick_inputs
        | {
            "_context": {
                "job_class": "other",
                "last_owner": "alice",
                "queued": [job_a, job_b],
            }
        },
        "rot-B",
    )
    # 2. Class-level slot record after B launches: remaining queue=[A], running={"other": 1}.
    slot_hold_other = decisions.slot_holds("other", {"other": 1}, slots)
    recorder.record(
        "slot",
        tick_inputs
        | {
            "_context": {
                "job_class": "other",
                "job_id": None,
                "queued": [job_a],
                "running": {"other": 1},
            }
        },
        slot_hold_other,
    )
    # 3. Per-job slot record for A: tick-start queue=[A, B], running={"other": 1}.
    recorder.record(
        "slot",
        tick_inputs
        | {
            "_context": {
                "job_class": "other",
                "job_id": "rot-A",
                "running": {"other": 1},
            }
        },
        slot_hold_other,
    )
    attempts.drain(ledger.database)

    # Read through PR #220's read_snapshot and score under the exact ADR 0028 two-sided claim.
    snap_rows = [
        row
        for row in replay.read_snapshot(ledger.database.path)
        if (row.get("inputs") or {}).get("decision_tick") == tick_id
    ]
    assert len(snap_rows) == 3
    for row in snap_rows:
        row["ts"] = "2026-11-02T12:00:00Z"
        row["inputs"]["revision"] = "base0171"
        row["inputs"]["decision_digest"] = baseline_digest
        row["jobs"] = {
            "rot-A": {
                "created_at": "2026-11-01T00:00:00Z",
                "admitted_at": "2026-11-01T00:01:00Z",
                "argv": "[]",
            },
            "rot-B": {
                "created_at": "2026-11-01T00:00:00Z",
                "admitted_at": "2026-11-01T00:00:01Z",
                "argv": "[]",
            },
        }
        row["requests"] = {}

    claim = {
        "mode": "improvement",
        "two_sided": True,
        "direction": "replace",
        "kinds": ["slot", "ceiling", "selection"],
        "release_prefixes": ["slots."],
        "protect_prefixes": ["demand."],
        "minimum_loss_seconds": 300,
        "max_exposure_fraction": 0.5,
    }
    window = replay.Window("issue-20-rot", "cand", "2026-11-01T00:00:00Z", "base0171")

    # (a) PR #220 harness (with tick_queued and same_tick_selected_ids):
    #     B is promoted into active_jobs on BOTH class-level and per-job slot records, so A is
    #     held on demand.ram on BOTH records (0 released, 0 exposed, 1 rehold + 1 downstream).
    slot_rows = [row for row in snap_rows if row["kind"] == "slot"]
    assert len(slot_rows) == 2
    for row in slot_rows:
        assert [h["ceiling"] for h in decisions.decide("slot", row["inputs"])] == ["demand.ram"]
    pr_result = replay.score(
        snap_rows,
        {"base0171": baseline_source, "candidate": SOURCE},
        base="base0171",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert pr_result["two_sided"]["released_events"] == 0
    assert pr_result["two_sided"]["exposed_events"] == 0
    assert pr_result["two_sided"]["reheld_flips"] == 1
    assert pr_result["two_sided"]["out_of_class_flips"] == 0

    # (b) Unmodified main 01715865 harness shape (no tick_queued, no same_tick_selected_ids):
    #     Both class-level and per-job records detect running["other"] > active_jobs and fall
    #     back cleanly to slots.other (0 released, 0 exposed, 0 out-of-class!).
    main_rows = copy.deepcopy(snap_rows)
    for row in main_rows:
        row["inputs"].pop("tick_queued", None)
        row["inputs"].pop("same_tick_selected_ids", None)
    for row in (r for r in main_rows if r["kind"] == "slot"):
        assert [h["ceiling"] for h in decisions.decide("slot", row["inputs"])] == ["slots.other"]
    main_result = replay.score(
        main_rows,
        {"base0171": baseline_source, "candidate": SOURCE},
        base="base0171",
        candidate="candidate",
        claim=claim,
        window=window,
        end="2026-11-09T00:00:00Z",
    )
    assert main_result["two_sided"]["released_events"] == 0
    assert main_result["two_sided"]["exposed_events"] == 0
    assert main_result["two_sided"]["out_of_class_flips"] == 0


def test_replay_script_loads_decisions_from_cobox_path_only(tmp_path: Path, monkeypatch) -> None:
    import importlib.util

    other_rel = "src/other/tower/decisions.py"
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                *args,
            ],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-q")
    (repo / "README.md").write_text("empty\n")
    git("add", "README.md")
    git("commit", "-qm", "no decisions yet")
    empty_rev = git("rev-parse", "HEAD")

    # Commit with only an unrelated package decisions.py path.
    other_path = repo / other_rel
    other_path.parent.mkdir(parents=True)
    other_source = "def decide(kind, inputs):\n    return 'other'\n"
    other_path.write_text(other_source)
    git("add", other_rel)
    git("commit", "-qm", "other package decisions path")
    other_rev = git("rev-parse", "HEAD")

    # Candidate commit uses src/cobox/tower/decisions.py.
    cobox_path = repo / "src/cobox/tower/decisions.py"
    cobox_path.parent.mkdir(parents=True)
    cobox_source = "def decide(kind, inputs):\n    return 'cobox'\n"
    cobox_path.write_text(cobox_source)
    git("rm", "-q", other_rel)
    git("add", "src/cobox/tower/decisions.py")
    git("commit", "-qm", "add cobox decisions path")
    cobox_rev = git("rev-parse", "HEAD")

    script = Path(__file__).resolve().parents[1] / "scripts/replay.py"
    spec = importlib.util.spec_from_file_location("replay_script_paths_test", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "ROOT", repo)

    assert module.source_at(empty_rev) is None
    assert module.source_at(other_rev) is None
    assert module.source_at(cobox_rev) == cobox_source
