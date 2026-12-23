"""Admission replay for reviewers. The daemon must never import this module."""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import subprocess
import sys
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from cobox.tower.decisions import applies

REPORT_ONLY_KINDS = {"legacy_admission", "recording_retention"}


@dataclass(frozen=True)
class Settings:
    # Starting values from the admission backtest, not measured thresholds.
    minimum_count: int = 6
    minimum_per_kind: int = 6
    time_limit: timedelta = timedelta(days=7)
    coverage_floor: float = 0.95
    fidelity_floor: float = 1.0
    slices: int = 3


@dataclass
class Window:
    change: str
    decision_digest: str
    opened_at: str
    base_revision: str
    last_scored_at: str | None = None

    def advance(self, decision_digest, commit_at, base_revision):
        if self.decision_digest != decision_digest:
            self.decision_digest = decision_digest
            self.opened_at = iso(
                max(
                    parse(self.opened_at),
                    parse(commit_at),
                    parse(self.last_scored_at or self.opened_at),
                )
            )
            self.last_scored_at = None
        self.base_revision = base_revision

    def bounds(self, end, settings):
        deadline = iso(parse(self.opened_at) + settings.time_limit)
        if parse(end) <= parse(self.opened_at):
            raise ValueError("no window events; extend forward")
        if self.last_scored_at and parse(end) <= parse(self.last_scored_at):
            raise ValueError("window already scored; collect newer events")
        start = self.last_scored_at or self.opened_at
        if parse(start) >= parse(deadline):
            raise ValueError("window closed; open a newer window")
        return start, iso(min(parse(end), parse(deadline)))


def parse(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def iso(value):
    return value.isoformat().replace("+00:00", "Z")


def read_snapshot(path: Path):
    """The sole external read is the explicitly supplied, read-only ledger snapshot."""
    from cobox.tower.decision_recording import RETENTION

    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master")}
        jobs = {
            row["id"]: dict(row)
            for row in connection.execute("SELECT * FROM job")
            if not dict(row).get("claim_tombstone", False)
        }
        requests = {}
        successful_requests = set()
        if "request_attempt" in tables:
            for row in connection.execute(
                "SELECT j.job_id, r.request_id FROM attempt_job j "
                "JOIN request_attempt r ON r.attempt_id=j.attempt_id ORDER BY r.request_id"
            ):
                requests.setdefault(row["job_id"], row["request_id"])
            successful_requests = {
                row[0]
                for row in connection.execute(
                    "SELECT DISTINCT r.request_id FROM request_attempt r "
                    "JOIN attempt a ON a.id=r.attempt_id WHERE a.outcome='succeeded'"
                )
            }
        rows = []
        if "decision_record" in tables:
            for row in connection.execute(
                "SELECT r.*, i.message FROM decision_record r "
                "LEFT JOIN decision_input i ON i.id=r.input_id ORDER BY r.ts, r.id"
            ):
                item = dict(row)
                message = item.pop("message")
                item["storage_bytes"] = len((message or "").encode())
                item["context_bytes"] = len(item.get("context", "{}").encode())
                item["inputs"] = json.loads(message or "null")
                item["outcome"] = json.loads(item["outcome"])
                context = json.loads(item.pop("context", "{}"))
                if item["inputs"]:
                    item["inputs"] |= {
                        key: value for key, value in context.items() if key != "queue_ids"
                    }
                    if "queue_ids" in context:
                        raw_queued = item["inputs"].get("queued") or []
                        queue = {job["id"]: job for job in raw_queued}
                        if any(key not in queue for key in context["queue_ids"]):
                            item["missing"] = "shared queue input absent"
                        else:
                            item["inputs"]["tick_queued"] = list(raw_queued)
                            item["inputs"]["queued"] = [
                                queue[key] | {"position": index}
                                for index, key in enumerate(context["queue_ids"])
                            ]
                sample = ((item["inputs"] or {}).get("readings") or {}).get("sample_id")
                if (
                    sample is not None
                    and not connection.execute(
                        "SELECT 1 FROM resource_sample WHERE id=?", (sample,)
                    ).fetchone()
                ):
                    item["missing"] = "resource reading reference expired"
                rows.append(item)
                for kind, count in (item["inputs"] or {}).get("recording_gaps", {}).items():
                    rows.append(
                        dict(
                            id=f"gap:{item['id']}:{kind}",
                            ts=item["ts"],
                            kind=kind,
                            count=count,
                            inputs=None,
                            outcome=None,
                            missing="recording writer dropped inputs",
                        )
                    )
            # Attach same-tick selection outcomes to per-job slot records so candidate replay can
            # promote jobs launched earlier in the same decision_tick into active reservations
            # instead of re-ranking them.
            selected_by_tick: dict[str, set[str]] = defaultdict(set)
            for item in rows:
                inputs = item.get("inputs")
                if not isinstance(inputs, dict):
                    continue
                tick_id = inputs.get("decision_tick")
                if (
                    tick_id
                    and item["kind"] in {"selection", "shared_selection"}
                    and isinstance(item["outcome"], str)
                ):
                    selected_by_tick[tick_id].add(item["outcome"])
            for item in rows:
                inputs = item.get("inputs")
                if (
                    item["kind"] == "slot"
                    and isinstance(inputs, dict)
                    and inputs.get("job_id") is not None
                ):
                    tick_id = inputs.get("decision_tick")
                    if tick_id and selected_by_tick.get(tick_id):
                        inputs["same_tick_selected_ids"] = sorted(selected_by_tick[tick_id])
        # Pre-instrumentation transitions remain visible in coverage; no inputs are invented.
        state = (
            connection.execute("SELECT * FROM decision_recording_state WHERE id=1").fetchone()
            if "decision_recording_state" in tables
            else None
        )
        first = state["started_at"] if state else "9999"
        # Use the snapshot's clock so the same evidence scores the same way later.
        latest_event = connection.execute("SELECT MAX(ts) FROM event").fetchone()[0]
        as_of = max(
            [parse(row["ts"]) for row in rows]
            + ([parse(first)] if state else [])
            + ([parse(latest_event)] if latest_event else []),
            default=None,
        )
        cutoff = as_of - RETENTION if as_of else None
        retained = [row for row in rows if row["inputs"]]
        by_tick = defaultdict(list)
        for row in retained:
            by_tick[row["inputs"].get("decision_tick", row["inputs"].get("clock"))].append(row)
        matched_jobs = set()
        for event in connection.execute(
            "SELECT * FROM event WHERE kind IN ('job.held','job.launching') ORDER BY ts,id"
        ):
            legacy = (
                not state
                or parse(event["ts"]) < parse(first)
                or ("started_event_id" in dict(state) and event["id"] <= state["started_event_id"])
            )
            if legacy:
                rows.append(
                    dict(
                        id=f"event:{event['id']}",
                        ts=event["ts"],
                        kind="legacy_admission",
                        inputs=None,
                        outcome=None,
                        missing="admission inputs absent",
                    )
                )
                continue
            if cutoff and parse(event["ts"]) < cutoff:
                continue
            try:
                evidence = json.loads(event["message"])
            except (ValueError, TypeError):
                evidence = {}
            matches = by_tick.get(evidence.get("decision_tick"), [])
            if not matches and "decision_tick" not in evidence:
                # Earlier record formats lack a tick id. Require matching observations,
                # never match a later launch merely because the job once got selected.
                matches = [
                    row
                    for row in retained
                    if row["inputs"].get("schema") == 1
                    and row["inputs"].get("snapshot") == evidence.get("snapshot")
                    and row["ts"] <= event["ts"]
                    and (parse(event["ts"]) - parse(row["ts"])).total_seconds() < 2
                ]
            if event["kind"] == "job.launching":
                expected = {"selection", "shared_selection"}
                matched = any(
                    (row["kind"] in expected and row["outcome"] == event["subject"])
                    or (
                        row["kind"] == "admission"
                        and isinstance(row["outcome"], dict)
                        and event["subject"] in (row["outcome"].get("admitted") or ())
                    )
                    for row in matches
                )
                kind = (
                    "admission"
                    if any(row["kind"] == "admission" for row in matches)
                    else "selection"
                )
            else:
                holds = evidence.get("holds") or evidence.get("previous_holds") or []
                names = {hold.get("ceiling", "") for hold in holds}
                if any(name.startswith("demand.") for name in names):
                    kind = "admission"
                elif any(name.startswith("slots.") for name in names):
                    kind = "slot"
                else:
                    kind = "ceiling"
                # Provider and shared gates are outside the pure rules; still require
                # their local selection or unified admission record to prove recording was alive.
                expected = (
                    {"selection", "shared_selection", "admission"}
                    if names & {"provider", "shared_cobox"}
                    else {kind, "admission"}
                )
                matched = any(
                    row["kind"] in expected
                    and any(job["id"] == event["subject"] for job in affected(row, row["outcome"]))
                    for row in matches
                )
            if (
                event["kind"] == "job.held"
                and evidence.get("outcome") == "cleared"
                and evidence.get("state") in {"running", "succeeded", "failed", "cancelled"}
            ):
                # Lifecycle clears carry state rather than an admission tick. They
                # inherit the evidence of the job's preceding hold or launch.
                matched = event["subject"] in matched_jobs
            if matched:
                matched_jobs.add(event["subject"])
            if not matched:
                rows.append(
                    dict(
                        id=f"event:{event['id']}",
                        ts=event["ts"],
                        kind=kind,
                        inputs=None,
                        outcome=None,
                        missing="admission event has no matching decision record",
                    )
                )
        if (
            state
            and "capped_through" in dict(state)
            and state["capped_through"]
            and (cutoff is None or parse(state["capped_through"]) >= cutoff)
        ):
            rows.append(
                dict(
                    id="retention:row_cap",
                    ts=state["capped_through"],
                    kind="recording_retention",
                    count=state["capped_count"],
                    inputs=None,
                    outcome=None,
                    missing="row cap shortened retained guardrail history",
                )
            )
        for row in rows:
            row["jobs"] = jobs
            row["requests"] = requests
            row["recorded_success"] = any(
                jobs.get(job["id"], {}).get("state") == "succeeded"
                or requests.get(job["id"]) in successful_requests
                for job in affected(row, row["outcome"])
            )
        return sorted(rows, key=lambda row: parse(row["ts"]))


_WORKER = r"""
import __future__, builtins, collections.abc, dataclasses, json, sys, types, typing
payload = json.loads(sys.stdin.read())
original_import = builtins.__import__
allowed = {"__future__", "collections.abc", "dataclasses", "types", "typing"}
def guarded_import(name, *args, **kwargs):
    if name not in allowed:
        raise RuntimeError("unrecorded read: import " + name)
    return original_import(name, *args, **kwargs)
def audit(event, args):
    if (event == "open" or event.startswith(("socket.", "subprocess.", "os.", "ctypes."))):
        raise RuntimeError("unrecorded read: " + event)
sys.addaudithook(audit)
builtins.__import__ = guarded_import
module = types.ModuleType("admission_under_test")
sys.modules[module.__name__] = module
try:
    exec(compile(payload["source"], "<decision-functions>", "exec"), module.__dict__)
except Exception as error:
    print(json.dumps({str(row["id"]): {"error": type(error).__name__ + ": " + str(error)}
                      for row in payload["records"]}))
    sys.exit(0)
def permute(value):
    if isinstance(value, dict):
        return {key: permute(value[key]) for key in reversed(list(value))}
    if isinstance(value, list):
        items = [permute(item) for item in value]
        if items and all(isinstance(item, dict) and "position" in item for item in items):
            items.reverse()
        return items
    return value
class MissingInput(KeyError):
    pass
class RecordedDict(dict):
    def __missing__(self, key):
        raise MissingInput(key)
def recorded(value):
    if isinstance(value, dict):
        return RecordedDict({key: recorded(child) for key, child in value.items()})
    if isinstance(value, list):
        return [recorded(child) for child in value]
    return value
result = {}
for row in payload["records"]:
    try:
        outputs = [module.decide(row["kind"], recorded(json.loads(json.dumps(row["inputs"]))))
                   for _ in range(2)]
        outputs.append(module.decide(row["kind"], recorded(permute(row["inputs"]))))
        if any(output != outputs[0] for output in outputs[1:]):
            result[str(row["id"])] = {"error": "nondeterminism with repeated or permuted inputs"}
        else:
            result[str(row["id"])] = {"outcome": outputs[0]}
    except Exception as error:
        result[str(row["id"])] = {"error": type(error).__name__ + ": " + str(error),
            "missing_input": isinstance(error, MissingInput)}
print(json.dumps(result, sort_keys=True))
"""


def run_revision(source: str, records: list[dict]):
    """Only the decision module comes from the tested tree; workers never import it."""
    payload = dict(
        source=source,
        records=[{key: row[key] for key in ("id", "kind", "inputs")} for row in records],
    )
    repeats = []
    for seed in ("1", "2", "3"):
        timeouts = 0
        for attempt in range(2):
            try:
                process = subprocess.run(
                    [sys.executable, "-s", "-P", "-c", _WORKER],
                    input=json.dumps(payload),
                    text=True,
                    capture_output=True,
                    # Allow startup plus a millisecond per row in each seed's batch.
                    timeout=60 + len(records) / 1000,
                    env={"PYTHONHASHSEED": seed},
                )
                if process.returncode:
                    raise ValueError(f"worker exit {process.returncode}: {process.stderr[-2000:]}")
                result = json.loads(process.stdout)
                if not isinstance(result, dict) or set(result) != {
                    str(row["id"]) for row in records
                }:
                    raise ValueError("incomplete worker output")
                break
            except (subprocess.TimeoutExpired, ValueError, OSError) as error:
                timeout = isinstance(error, subprocess.TimeoutExpired)
                timeouts += timeout
                if attempt == 0:
                    continue
                # A failed process supplies no answer to compare across seeds.
                reason = "worker timeout" if timeout else str(error)
                return {
                    str(row["id"]): dict(
                        error="decision worker failed: " + reason,
                        worker_failure=True,
                        worker_timeout=timeouts == 2,
                    )
                    for row in records
                }
        repeats.append(result)
    result = repeats[0]
    for key in result:
        if any(repeat[key] != result[key] for repeat in repeats[1:]):
            result[key] = {"error": "nondeterminism across hash seeds"}
    return result


def affected(row, outcome):
    inputs = row["inputs"] or {}
    queue = inputs.get("queued") or []
    if row["kind"] in {"selection", "shared_selection"}:
        return [job for job in queue if job["id"] == outcome]
    if row["kind"] == "slot":
        return [
            job
            for job in queue
            if (
                job["id"] == inputs.get("job_id")
                if inputs.get("job_id") is not None
                else job["job_class"] == inputs.get("job_class")
            )
        ]
    if row["kind"] == "ceiling" and isinstance(outcome, list):
        # A named store's hold holds only the jobs recorded as bound to it (ADR 0023). Inputs
        # recorded before named stores carry no store and hold the whole queue.
        return [
            job
            for job in queue
            if not outcome
            or any(
                not isinstance(hold, dict) or applies(hold, job.get("stores")) for hold in outcome
            )
        ]
    if row["kind"] == "admission":
        if isinstance(outcome, dict) and ("admitted" in outcome or "holds" in outcome):
            ids = set(outcome.get("admitted") or ()) | set((outcome.get("holds") or {}).keys())
            return [job for job in queue if job["id"] in ids] if ids else queue
        if inputs.get("job_id") is not None:
            return [job for job in queue if job["id"] == inputs.get("job_id")]
        return queue
    return queue


def validation(row, job):
    owner = job.get("owner") or ""
    recorded = row.get("jobs", {}).get(job.get("id"), {})
    return owner.startswith("isolated:") or "cobox-shared-hold" in json.loads(
        recorded.get("argv", "[]")
    )


def _job_has_identity(job) -> bool:
    return (
        isinstance(job, dict)
        and isinstance(job.get("id"), str)
        and bool(job["id"])
        and isinstance(job.get("owner"), str)
        and bool(job["owner"])
        and isinstance(job.get("job_class"), str)
        and bool(job["job_class"])
    )


def _event_keys_for_jobs(row, jobs_list):
    keys = set()
    for job in jobs_list:
        if not _job_has_identity(job) or validation(row, job):
            continue
        request = row.get("requests", {}).get(job["id"], job["id"])
        # A burst by one owner and class in an hour counts as one campaign event.
        keys.add((request, job["owner"], job["job_class"], row["ts"]))
    return keys


def _exposure_event_keys(row, jobs_list, *, expect_jobs: bool):
    """Extract countable exposure keys and mark any unidentifiable exposure so caps fail safe."""
    keys = set()
    unknown = set()
    if expect_jobs and not jobs_list:
        unknown.add(f"decision:{row['id']}")
        return keys, unknown
    for job in jobs_list:
        if not _job_has_identity(job):
            unknown.add(f"decision:{row['id']}")
            continue
        if validation(row, job):
            continue
        request = row.get("requests", {}).get(job["id"], job["id"])
        keys.add((request, job["owner"], job["job_class"], row["ts"]))
    return keys, unknown


def event_keys(row, outcome):
    return _event_keys_for_jobs(row, affected(row, outcome))


def independent_count(keys):
    parents = {}

    def root(key):
        parents.setdefault(key, key)
        while parents[key] != key:
            key = parents[key]
        return key

    recent = {}
    for request, owner, job_class, at in sorted(keys, key=lambda item: item[3]):
        identity = (owner, job_class)
        if identity in recent:
            previous_at, previous_request = recent[identity]
            if (parse(at) - parse(previous_at)).total_seconds() <= 3600:
                parents[root(request)] = root(previous_request)
        root(request)
        recent[identity] = (at, request)
    return len({root(key) for key in parents})


def _merge_intervals(intervals):
    parts = {}
    for key, values in intervals.items():
        merged = []
        for start, end in sorted(values):
            if merged and start <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
            else:
                merged.append((start, end))
        parts[key] = sum((end - start).total_seconds() for start, end in merged)
    return parts


def _loss_for_jobs(row, jobs_list):
    intervals = defaultdict(list)
    for job in jobs_list:
        if validation(row, job):
            continue
        record = row.get("jobs", {}).get(job["id"], {})
        end, start = record.get("admitted_at"), record.get("created_at")
        if start and end:
            key = row.get("requests", {}).get(job["id"], job["id"])
            intervals[key].append((parse(start), parse(end)))
    return _merge_intervals(intervals)


def loss(row, outcome):
    """Measured queue intervals only, once per request/job. Unknown intervals stay unknown."""
    return _loss_for_jobs(row, affected(row, outcome))


def _unknown_loss_for_jobs(row, jobs_list):
    return [
        job["id"]
        for job in jobs_list
        if not validation(row, job)
        and not (
            row.get("jobs", {}).get(job["id"], {}).get("created_at")
            and row.get("jobs", {}).get(job["id"], {}).get("admitted_at")
        )
    ]


def unknown_loss_jobs(row, outcome):
    return _unknown_loss_for_jobs(row, affected(row, outcome))


def guardrails(row, output):
    failures = []
    if row["kind"] in {"selection", "shared_selection"} and output is not None:
        queue = row["inputs"]["queued"]
        if not any(
            job["id"] == output and job["job_class"] == row["inputs"]["job_class"] for job in queue
        ):
            failures.append("invalid_selection")
    if (
        row["kind"] in {"ceiling", "slot", "admission"}
        and isinstance(output, list)
        and any(not isinstance(hold, dict) or not hold.get("message") for hold in output)
    ):
        failures.append("missing_hold_message")
    if (
        row["kind"] == "admission"
        and isinstance(output, dict)
        and ("admitted" in output or "holds" in output)
    ):
        queue_ids = {job["id"] for job in row["inputs"]["queued"]}
        admitted = output.get("admitted")
        holds_map = output.get("holds")
        if admitted is not None and (
            not isinstance(admitted, list) or any(job_id not in queue_ids for job_id in admitted)
        ):
            failures.append("invalid_selection")
        if isinstance(holds_map, dict):
            admitted_set = set(admitted) if isinstance(admitted, list) else set()
            if (
                any(job_id in admitted_set and holds for job_id, holds in holds_map.items())
                and "invalid_selection" not in failures
            ):
                failures.append("invalid_selection")
            if any(
                not isinstance(holds, list)
                or any(not isinstance(hold, dict) or not hold.get("message") for hold in holds)
                for holds in holds_map.values()
            ):
                failures.append("missing_hold_message")
        elif holds_map is not None:
            failures.append("missing_hold_message")
    if isinstance(output, dict) and output.get("outcome") in {"refused", "failed"}:
        if not output.get("reason") or not output.get("next_command"):
            failures.append("missing_reason_or_next_command")
        if output.get("protected_data_incident"):
            failures.append("protected_data")
        if output.get("cross_owner_harm"):
            failures.append("cross_owner_harm")
        if row.get("recorded_success"):
            failures.append("false_failure")
    return failures


def _finite_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def is_two_sided(claim) -> bool:
    return bool(claim.get("two_sided")) or claim.get("direction") == "replace"


def _matches_prefixes(holds, prefixes) -> bool:
    return bool(holds) and all(
        isinstance(hold, dict)
        and any(str(hold.get("ceiling", "")).startswith(prefix) for prefix in prefixes)
        for hold in holds
    )


def _classify_hold_transition(before, after, release_prefixes, protect_prefixes) -> str:
    if not isinstance(before, list) or not isinstance(after, list):
        return "out_of_class"
    if before == after:
        return "same"
    if not before and after:
        return "protect" if _matches_prefixes(after, protect_prefixes) else "out_of_class"
    if before and len(after) < len(before) and all(hold in before for hold in after):
        removed = [hold for hold in before if hold not in after]
        return "release" if _matches_prefixes(removed, release_prefixes) else "out_of_class"
    if before and after:
        removed = [hold for hold in before if hold not in after]
        added = [hold for hold in after if hold not in before]
        if (
            removed
            and added
            and _matches_prefixes(removed, release_prefixes)
            and _matches_prefixes(added, protect_prefixes)
        ):
            return "rehold"
    return "out_of_class"


def _is_generic_exposure(row, before, after, candidate_failure) -> bool:
    return (
        bool(candidate_failure)
        or (row["kind"] in {"ceiling", "slot"} and not before and bool(after))
        or (
            row["kind"] in {"selection", "shared_selection"}
            and before is not None
            and after is None
        )
        or (row["kind"] == "admission" and isinstance(after, list) and not before and bool(after))
    )


def classify_replacement(row, before, after, claim):
    """Classify a candidate flip under ADR 0028 two-sided policy-family replacement."""
    release_prefixes = claim.get("release_prefixes") or ["slots."]
    protect_prefixes = claim.get("protect_prefixes") or ["demand."]
    released_jobs = []
    protected_jobs = []
    reheld_jobs = []
    out_of_class_jobs = []
    out_of_class_exposed_jobs = []
    noop_empty = False
    if row["kind"] in {"selection", "shared_selection"}:
        if before != after:
            if before is not None and (after is None or isinstance(after, dict)):
                out_of_class_jobs = affected(row, before)
                out_of_class_exposed_jobs = list(out_of_class_jobs)
            else:
                out_of_class_jobs = affected(row, after) or affected(row, before)
    elif (
        row["kind"] == "admission"
        and isinstance(before, dict)
        and isinstance(after, dict)
        and ("admitted" in before or "holds" in before)
        and ("admitted" in after or "holds" in after)
    ):
        queue = (row.get("inputs") or {}).get("queued") or []
        before_admitted = set(before.get("admitted") or ())
        after_admitted = set(after.get("admitted") or ())
        before_holds = before.get("holds") or {}
        after_holds = after.get("holds") or {}
        if not queue:
            noop_empty = True
        for job in queue:
            job_id = job.get("id")
            b_holds = before_holds.get(job_id) or []
            a_holds = after_holds.get(job_id) or []
            b_adm = job_id in before_admitted
            a_adm = job_id in after_admitted
            if b_holds == a_holds and b_adm == a_adm:
                continue
            if not b_holds and not a_holds and b_adm != a_adm:
                out_of_class_jobs.append(job)
                if b_adm and not a_adm:
                    out_of_class_exposed_jobs.append(job)
                continue
            transition = _classify_hold_transition(
                b_holds, a_holds, release_prefixes, protect_prefixes
            )
            if transition == "release":
                released_jobs.append(job)
            elif transition == "protect":
                protected_jobs.append(job)
            elif transition == "rehold":
                reheld_jobs.append(job)
            elif transition != "same":
                out_of_class_jobs.append(job)
                if not b_holds and (a_holds or (b_adm and not a_adm)):
                    out_of_class_exposed_jobs.append(job)
    else:
        transition = _classify_hold_transition(before, after, release_prefixes, protect_prefixes)
        if transition == "release":
            released_jobs = affected(row, before)
            noop_empty = not released_jobs
        elif transition == "protect":
            protected_jobs = affected(row, after)
            noop_empty = not protected_jobs
        elif transition == "rehold":
            reheld_jobs = affected(row, before)
            noop_empty = not reheld_jobs
        elif transition == "same":
            noop_empty = True
        else:
            out_of_class_jobs = affected(
                row, after if isinstance(after, list) and after else before
            )
            if not before and bool(after):
                out_of_class_exposed_jobs = list(out_of_class_jobs)
    if out_of_class_jobs:
        side = "out_of_class"
        direction = "opposite"
    elif released_jobs and protected_jobs:
        side = "mixed"
        direction = "predicted"
    elif released_jobs:
        side = "release"
        direction = "predicted"
    elif protected_jobs:
        side = "protect"
        direction = "predicted"
    elif reheld_jobs:
        side = "rehold"
        direction = "predicted"
    elif noop_empty:
        side = "same"
        direction = "same"
    else:
        side = "out_of_class"
        direction = "opposite"
    return dict(
        side=side,
        direction=direction,
        released_jobs=released_jobs,
        protected_jobs=protected_jobs,
        reheld_jobs=reheld_jobs,
        out_of_class_jobs=out_of_class_jobs,
        out_of_class_exposed_jobs=out_of_class_exposed_jobs,
    )


def _tier_for_job(job) -> str:
    return job.get("priority") or "foreground"


def _queue_scopes(row, inputs, queue, inferred_tier_epochs, *, only_jobs=None):
    if row["kind"] == "admission":
        tier_epochs = inputs.get("tier_queue_epochs")
        if only_jobs is not None:
            tiers = {_tier_for_job(job) for job in only_jobs}
        elif "priority" in inputs:
            tiers = {inputs["priority"]}
        elif "job_id" in inputs:
            tiers = {_tier_for_job(job) for job in queue if job["id"] == inputs["job_id"]}
        else:
            tiers = {_tier_for_job(job) for job in queue}
        tiers = tiers or {"foreground"}
        return {
            (
                "tier",
                tier,
                tier_epochs.get(tier)
                if isinstance(tier_epochs, dict)
                else f"inferred:{inferred_tier_epochs[tier]}",
            )
            for tier in tiers
        }
    epochs = inputs.get("queue_epochs", {})
    if "job_class" in inputs:
        name = inputs["job_class"]
        return {("class", name, epochs.get(name))}
    return {("class", job["job_class"], epochs.get(job["job_class"])) for job in queue}


def _advance_inferred_tier_epochs(row, inputs, queue, inferred_tier_epochs) -> None:
    if row["kind"] != "admission" or isinstance(inputs.get("tier_queue_epochs"), dict):
        return
    outcome = row.get("outcome")
    tiers = (
        {inputs["priority"]}
        if "priority" in inputs
        else ({_tier_for_job(job) for job in queue} or {"foreground"})
    )
    for tier in tiers:
        tier_jobs = [job for job in queue if _tier_for_job(job) == tier]
        if isinstance(outcome, dict) and ("admitted" in outcome or "holds" in outcome):
            holds = outcome.get("holds") or {}
            still_held = any(bool(holds.get(job["id"])) for job in tier_jobs)
        elif isinstance(outcome, list):
            still_held = bool(outcome)
        else:
            still_held = False
        if not still_held:
            inferred_tier_epochs[tier] += 1


def _has_release_hold(row, outcome, claim) -> bool:
    release_prefixes = claim.get("release_prefixes") or ["slots."]
    if isinstance(outcome, list):
        return any(
            isinstance(hold, dict)
            and any(str(hold.get("ceiling", "")).startswith(prefix) for prefix in release_prefixes)
            for hold in outcome
        )
    if isinstance(outcome, dict) and isinstance(outcome.get("holds"), dict):
        return any(
            isinstance(hold, dict)
            and any(str(hold.get("ceiling", "")).startswith(prefix) for prefix in release_prefixes)
            for holds in outcome["holds"].values()
            if isinstance(holds, list)
            for hold in holds
        )
    return False


def is_target(row, claim):
    if row["kind"] not in claim.get("kinds", []):
        return False
    job_class = claim.get("job_class")
    return job_class is None or any(
        job["job_class"] == job_class for job in affected(row, row["outcome"])
    )


def predicted(row, before, after, claim):
    if is_two_sided(claim):
        return classify_replacement(row, before, after, claim)["direction"] == "predicted"
    direction = claim.get("direction")
    if row["kind"] in {"ceiling", "slot"}:
        return (
            direction == "release"
            and isinstance(after, list)
            and len(after) < len(before)
            and all(hold in before for hold in after)
        )
    if row["kind"] == "admission":
        if direction != "release":
            return False
        if isinstance(before, list) and isinstance(after, list):
            return len(after) < len(before) and all(hold in before for hold in after)
        if isinstance(before, dict) and isinstance(after, dict):
            queue = (row.get("inputs") or {}).get("queued") or []
            before_holds = before.get("holds") or {}
            after_holds = after.get("holds") or {}
            released = False
            for job in queue:
                b_holds = before_holds.get(job["id"]) or []
                a_holds = after_holds.get(job["id"]) or []
                if b_holds == a_holds:
                    continue
                if len(a_holds) < len(b_holds) and all(hold in b_holds for hold in a_holds):
                    released = True
                else:
                    return False
            return released
        return False
    queue = [
        job for job in row["inputs"]["queued"] if job["job_class"] == row["inputs"]["job_class"]
    ]
    selected = next((job for job in queue if job["id"] == after), None)
    if selected is None:
        return False
    if direction == "fifo":
        return selected == min(queue, key=lambda job: job["position"])
    if direction == "rotate_owner":
        previous = next((job["owner"] for job in queue if job["id"] == before), None)
        return selected["owner"] not in {previous, row["inputs"]["last_owner"]}
    return direction == "owner" and selected["owner"] == claim.get("owner")


def recording_capacity(records):
    """Project the observed recording rate, without promising age-only retention."""
    from cobox.tower.decision_recording import MAX_ROWS, RETENTION

    stored = [row for row in records if row.get("input_id")]
    if not stored:
        return dict(status="unknown", reason="no retained decision inputs")
    ticks = {row["input_id"]: row.get("storage_bytes", 0) for row in stored}
    clocks = [parse(row["ts"]) for row in stored]
    span = (max(clocks) - min(clocks)).total_seconds()
    # A single tick gives bytes per tick, but no observed tick rate.
    rate = len(stored) / span if span > 0 else None
    byte_count = sum(ticks.values()) + sum(row.get("context_bytes", 0) for row in stored)
    projected_rows = rate * RETENTION.total_seconds() if rate else None
    return dict(
        observed_rows=len(stored),
        observed_inputs=len(ticks),
        observed_bytes=byte_count,
        observed_seconds=span,
        row_cap=MAX_ROWS,
        age_limit_seconds=RETENTION.total_seconds(),
        projected_rows=projected_rows,
        projected_bytes=(byte_count / span * RETENTION.total_seconds()) if span > 0 else None,
        row_cap_would_shorten_age_limit=(projected_rows > MAX_ROWS) if rate else None,
        effective_retention_seconds=min(RETENTION.total_seconds(), MAX_ROWS / rate)
        if rate
        else None,
        status="row_cap_truncated"
        if any(row["kind"] == "recording_retention" for row in records)
        else "estimated"
        if rate
        else "unknown_rate",
    )


def validate_claim(claim):
    if claim["mode"] not in {"refactor", "correctness", "improvement"}:
        raise ValueError("claim mode must be refactor, correctness or improvement")
    if claim["mode"] == "improvement":
        size = claim.get("minimum_loss_seconds")
        if not _finite_number(size) or size <= 0:
            raise ValueError("improvements require a positive minimum_loss_seconds")
    elif claim.get("minimum_loss_seconds") is not None:
        size = claim["minimum_loss_seconds"]
        if not _finite_number(size) or size < 0:
            raise ValueError("minimum_loss_seconds must be non-negative and finite")
    if is_two_sided(claim):
        if claim["mode"] != "improvement":
            raise ValueError(
                "two-sided replacement claims require mode='improvement' with a prospective window"
            )
        if "max_exposure_seconds" in claim and claim["max_exposure_seconds"] is not None:
            raise ValueError(
                "max_exposure_seconds is not supported: ADR 0016 lists exposure with no number; "
                "use max_exposure_fraction and/or max_exposure_count"
            )
        for key in ("release_prefixes", "protect_prefixes"):
            if key in claim:
                prefixes = claim[key]
                if (
                    not isinstance(prefixes, list)
                    or not prefixes
                    or not all(isinstance(prefix, str) and prefix for prefix in prefixes)
                ):
                    raise ValueError(f"{key} must be a non-empty list of strings")
        has_cap = False
        if claim.get("max_exposure_fraction") is not None:
            fraction = claim["max_exposure_fraction"]
            if not _finite_number(fraction) or not (0 <= fraction < 1):
                raise ValueError("max_exposure_fraction must be in [0, 1)")
            has_cap = True
        if claim.get("max_exposure_count") is not None:
            count = claim["max_exposure_count"]
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                raise ValueError("max_exposure_count must be a non-negative integer")
            has_cap = True
        if not has_cap:
            raise ValueError(
                "two-sided replacement claims require an explicit exposure cap "
                "(max_exposure_fraction or max_exposure_count)"
            )


def coverage_ratios(counts_by_kind):
    ratios = {}
    for kind, counts in counts_by_kind.items():
        total = sum(counts.values())
        replayable = total - counts.get("unreplayable", 0)
        ratios[kind] = dict(
            total=total,
            classes=dict(counts),
            coverage=replayable / total,
            fidelity=(replayable - counts.get("fidelity_miss", 0)) / replayable
            if replayable
            else 0,
        )
    return ratios


def sufficient_quality(ratios, claim, settings):
    real = {kind: value for kind, value in ratios.items() if kind not in REPORT_ONLY_KINDS}
    declared = claim.get("kinds")
    if declared:
        required = set(declared)
    elif "admission" in real and not ({"ceiling", "slot", "selection"} & real.keys()):
        required = {"admission"}
    else:
        required = {"ceiling", "slot", "selection"}
    return (
        bool(real)
        and required <= real.keys()
        and all(
            values["coverage"] >= settings.coverage_floor
            and values["fidelity"] >= settings.fidelity_floor
            for values in real.values()
        )
        and all(
            real[kind]["total"]
            - real[kind]["classes"].get("unreplayable", 0)
            - real[kind]["classes"].get("fidelity_miss", 0)
            >= settings.minimum_per_kind
            for kind in required
        )
    )


def score(
    records,
    sources,
    *,
    base,
    candidate,
    claim,
    settings=None,
    window=None,
    end=None,
    explanations=None,
    rulings=None,
):
    """Compare recording revision, main/base and candidate on each recorded world."""
    settings = settings or Settings()
    explanations = explanations or {}
    rulings = rulings or {}
    validate_claim(claim)
    two_sided = is_two_sided(claim)
    if claim["mode"] == "improvement" and window is None:
        raise ValueError("improvements require a prospective window")
    valid = [row for row in records if row["inputs"] and not row.get("missing")]
    needed = {base, candidate} | {
        row["inputs"].get("revision") for row in valid if row["inputs"].get("revision")
    }
    # Establish recording/base success before retrying any candidate timeout.
    revisions = [name for name in sources if name in needed and name != candidate]
    if candidate in sources and candidate in needed:
        revisions.append(candidate)
    logs = {revision: run_revision(sources[revision], valid) for revision in revisions}
    start = None
    if window is not None:
        start, end = window.bounds(end, settings)
        targeted = set()
        for row in records:
            if parse(start) < parse(row["ts"]) <= parse(end) and is_target(row, claim):
                before = logs.get(base, {}).get(str(row["id"]), {}).get("outcome", row["outcome"])
                if two_sided and not _has_release_hold(row, before, claim):
                    continue
                outcome = logs.get(candidate, {}).get(str(row["id"]), {}).get("outcome", before)
                # No candidate winner is exposure for the baseline job, never a
                # recoverable loss. Keep that job in the event count.
                if outcome is None:
                    outcome = before
                targeted.update(event_keys(row, outcome))
                if independent_count(targeted) >= settings.minimum_count:
                    end = row["ts"]
                    break
    window_records = [
        row for row in records if start is None or parse(start) < parse(row["ts"]) <= parse(end)
    ]
    if window is not None and not window_records:
        raise ValueError("no newer window events; extend forward")
    formats = {row["inputs"].get("schema") for row in window_records if row["inputs"]}
    if window is not None and len(formats) > 1:
        raise ValueError("recording formats differ; score separate windows")
    coverage = defaultdict(Counter)
    window_coverage = defaultdict(Counter)
    decisions = []
    witnesses = defaultdict(list)
    failures = defaultdict(list)
    changed_requests = set()
    changed_queues = set()
    inferred_tier_epochs: dict[str, int] = defaultdict(int)
    bound_parts = {}
    unknown_loss = set()
    target_keys = set()
    flip_keys = set()
    release_keys = set()
    exposure_keys = set()
    unknown_exposure = set()
    released_flips = 0
    exposed_flips = 0
    reheld_flips = 0
    explained_out_of_class_flips = 0
    unexplained_out_of_class_flips = 0
    wrong_way = False
    unexplained = False
    unexplained_main = []
    flips = 0
    compared_flips = 0
    compared_kinds = Counter()
    for row in records:
        key = str(row["id"])
        inputs = row["inputs"] or {}
        revision = inputs.get("revision")
        item = dict(id=row["id"], kind=row["kind"], ts=row["ts"])
        in_window = start is None or parse(start) < parse(row["ts"]) <= parse(end)
        keys = event_keys(row, row["outcome"])
        eligible = bool(keys) and in_window
        item["eligible"] = eligible
        queue = inputs.get("queued") or []
        queue_scopes = _queue_scopes(row, inputs, queue, inferred_tier_epochs)
        requests = {value[0] for value in keys}
        errors = []
        candidate_failure = None
        outputs = {}
        for name in (revision, base, candidate):
            entry = logs.get(name, {}).get(key, {"error": "revision unavailable"})
            if "error" in entry:
                if (
                    name == candidate
                    and name not in {revision, base}
                    and not entry.get("missing_input")
                    and (
                        not entry.get("worker_failure")
                        or (
                            entry.get("worker_timeout")
                            and "outcome" in logs.get(base, {}).get(key, {})
                            and logs.get(revision, {}).get(key, {}).get("outcome") == row["outcome"]
                            and "outcome" in logs.get(revision, {}).get(key, {})
                            and hashlib.sha256(sources[revision].encode()).hexdigest()
                            == inputs.get("decision_digest")
                        )
                    )
                ):
                    candidate_failure = entry["error"]
                    outputs[name] = {"candidate_error": candidate_failure}
                    continue
                errors.append(f"{name}: {entry['error']}")
            else:
                outputs[name] = entry["outcome"]
        if candidate in outputs and candidate_failure is None:
            for name in guardrails(row, outputs[candidate]):
                witnesses[name].append(row["id"])
                if name != "false_failure" or rulings.get(key) != "accepted":
                    failures[name].append(row["id"])
        if base in outputs and candidate in outputs and in_window:
            changed = outputs[base] != outputs[candidate]
            compared_flips += changed
            compared_kinds[row["kind"]] += changed
        if not inputs or row.get("missing") or inputs.get("unavailable") or errors:
            item["class"] = "unreplayable"
            item["reason"] = row.get("missing") or "; ".join(errors)
            recording = logs.get(revision, {}).get(key, {})
            if not recording.get("worker_failure") and "nondeterminism" in recording.get(
                "error", ""
            ):
                item["class"] = "fidelity_miss"
        elif outputs[revision] != row["outcome"]:
            item["class"] = "fidelity_miss"
        elif hashlib.sha256(sources[revision].encode()).hexdigest() != inputs.get(
            "decision_digest"
        ):
            item["class"] = "unreplayable"
            item["reason"] = "recording source digest differs"
        else:
            before, after = outputs[base], outputs[candidate]
            if candidate_failure:
                item["reason"] = candidate_failure
                failures["candidate_failure"].append(row["id"])
                witnesses["candidate_failure"].append(row["id"])
            # Selection evidence belongs to the job the candidate would admit.
            evidence_outcome = row["outcome"]
            if row["kind"] in {"selection", "shared_selection"}:
                evidence_outcome = before if after is None or candidate_failure else after
            keys = event_keys(row, evidence_outcome)
            eligible = bool(keys) and in_window
            item["eligible"] = eligible
            requests = {value[0] for value in keys}
            item.update(before=before, after=after)
            if outputs[base] != row["outcome"]:
                item["class"] = "explained_change"
                item["explanation"] = explanations.get(key)
                if not item["explanation"]:
                    unexplained_main.append(row["id"])
                if before != after:
                    item["candidate_flip"] = True
                    unexplained |= eligible and not bool(explanations.get("candidate:" + key))
                    if two_sided and in_window:
                        replacement = classify_replacement(row, before, after, claim)
                        newly_exposed_jobs = (
                            replacement["protected_jobs"] + replacement["out_of_class_exposed_jobs"]
                        )
                        is_exposed = bool(newly_exposed_jobs) or _is_generic_exposure(
                            row, before, after, candidate_failure
                        )
                        if is_exposed:
                            item["exposure"] = True
                            exp_jobs = newly_exposed_jobs or affected(row, evidence_outcome)
                            e_keys, e_unknown = _exposure_event_keys(
                                row, exp_jobs, expect_jobs=True
                            )
                            exposure_keys.update(e_keys)
                            unknown_exposure.update(e_unknown)
                            if e_keys:
                                exposed_flips += 1
            elif requests & changed_requests or queue_scopes & changed_queues:
                item["class"] = "downstream"
            elif before == after:
                item["class"] = "same"
            else:
                flips += int(eligible)
                target = is_target(row, claim)
                item["class"] = "target_flip" if target else "other_flip"
                flipped_scopes = queue_scopes
                if two_sided and target:
                    replacement = classify_replacement(row, before, after, claim)
                    item["direction"] = replacement["direction"]
                    item["replacement_side"] = replacement["side"]
                    newly_exposed_jobs = (
                        replacement["protected_jobs"] + replacement["out_of_class_exposed_jobs"]
                    )
                    item["exposure"] = bool(newly_exposed_jobs) or _is_generic_exposure(
                        row, before, after, candidate_failure
                    )
                    if replacement["released_jobs"]:
                        r_parts = _loss_for_jobs(row, replacement["released_jobs"])
                        r_unknown = _unknown_loss_for_jobs(row, replacement["released_jobs"])
                        item["recorded_loss_upper_bound"] = dict(
                            queue_seconds=None if r_unknown else sum(r_parts.values()),
                            covered_queue_seconds=sum(r_parts.values()),
                            unknown_jobs=r_unknown,
                        )
                    else:
                        item["recorded_loss_upper_bound"] = None
                    if in_window and item["exposure"]:
                        exp_jobs = newly_exposed_jobs or affected(row, evidence_outcome)
                        e_keys, e_unknown = _exposure_event_keys(row, exp_jobs, expect_jobs=True)
                        exposure_keys.update(e_keys)
                        unknown_exposure.update(e_unknown)
                        if e_keys:
                            exposed_flips += 1
                    if eligible:
                        if candidate_failure or replacement["out_of_class_jobs"]:
                            if explanations.get(key):
                                explained_out_of_class_flips += 1
                            else:
                                wrong_way = True
                                unexplained_out_of_class_flips += 1
                        if replacement["released_jobs"]:
                            r_keys = _event_keys_for_jobs(row, replacement["released_jobs"])
                            release_keys.update(r_keys)
                            flip_keys.update(r_keys)
                            released_flips += 1
                            r_parts = _loss_for_jobs(row, replacement["released_jobs"])
                            r_unknown = _unknown_loss_for_jobs(row, replacement["released_jobs"])
                            unknown_loss.update(r_unknown)
                            for group, seconds in r_parts.items():
                                bound_parts[group] = max(bound_parts.get(group, 0), seconds)
                        if (
                            replacement["reheld_jobs"]
                            and not replacement["released_jobs"]
                            and not replacement["protected_jobs"]
                        ):
                            reheld_flips += 1
                    changed_jobs = (
                        replacement["released_jobs"]
                        + replacement["protected_jobs"]
                        + replacement["reheld_jobs"]
                        + replacement["out_of_class_jobs"]
                    )
                    if row["kind"] == "admission" and changed_jobs:
                        flipped_scopes = _queue_scopes(
                            row, inputs, queue, inferred_tier_epochs, only_jobs=changed_jobs
                        )
                else:
                    if target:
                        item["direction"] = (
                            "predicted" if predicted(row, before, after, claim) else "opposite"
                        )
                        if eligible:
                            wrong_way |= item["direction"] == "opposite"
                            flip_keys.update(keys)
                    elif eligible:
                        if explanations.get(key):
                            if two_sided:
                                explained_out_of_class_flips += 1
                        else:
                            unexplained = True
                            if two_sided:
                                unexplained_out_of_class_flips += 1
                                wrong_way = True
                    other_exposed_jobs = []
                    if two_sided:
                        other_replacement = classify_replacement(row, before, after, claim)
                        other_exposed_jobs = (
                            other_replacement["protected_jobs"]
                            + other_replacement["out_of_class_exposed_jobs"]
                        )
                    item["exposure"] = bool(other_exposed_jobs) or _is_generic_exposure(
                        row, before, after, candidate_failure
                    )
                    if two_sided and in_window and item["exposure"]:
                        exp_jobs = other_exposed_jobs or affected(row, evidence_outcome)
                        e_keys, e_unknown = _exposure_event_keys(row, exp_jobs, expect_jobs=True)
                        exposure_keys.update(e_keys)
                        unknown_exposure.update(e_unknown)
                        if e_keys:
                            exposed_flips += 1
                    parts = loss(row, evidence_outcome)
                    unknown = unknown_loss_jobs(row, evidence_outcome)
                    item["recorded_loss_upper_bound"] = (
                        None
                        if item["exposure"]
                        else dict(
                            queue_seconds=None if unknown else sum(parts.values()),
                            covered_queue_seconds=sum(parts.values()),
                            unknown_jobs=unknown,
                        )
                    )
                    if eligible and target and not item["exposure"]:
                        unknown_loss.update(unknown)
                        for group, seconds in parts.items():
                            bound_parts[group] = max(bound_parts.get(group, 0), seconds)
                if in_window:
                    changed_requests.update(requests)
                    changed_queues.update(flipped_scopes)
        if eligible and is_target(row, claim):
            target_keys.update(keys)
        _advance_inferred_tier_epochs(row, inputs, queue, inferred_tier_epochs)
        coverage[row["kind"]][item["class"]] += row.get("count", 1)
        if in_window:
            window_coverage[row["kind"]][item["class"]] += row.get("count", 1)
        item["scored"] = eligible and item["class"] == "target_flip"
        decisions.append(item)

    window_ready = (
        window is None
        or independent_count(target_keys) >= settings.minimum_count
        or parse(end) >= parse(window.opened_at) + settings.time_limit
    )
    if not window_ready:
        raise ValueError("window not ready; collect targeted events or wait for its time limit")
    if unexplained_main:
        raise ValueError(
            f"main differs from the recording on decisions {unexplained_main}; "
            "supply merged-change explanations with --explanations"
        )

    ratios = coverage_ratios(coverage)
    window_ratios = coverage_ratios(window_coverage)
    quality = sufficient_quality(window_ratios, claim, settings)
    bound = sum(bound_parts.values())
    minimum_loss = claim.get("minimum_loss_seconds")
    minimum_loss = 0 if minimum_loss is None else minimum_loss
    two_sided_summary = None
    if two_sided:
        released_events = independent_count(release_keys)
        exposed_events = independent_count(exposure_keys)
        exposure_fraction = (
            exposed_events / released_events
            if released_events > 0
            else (float("inf") if exposed_events > 0 else 0.0)
        )
        cap_exceeded = (
            (
                claim.get("max_exposure_fraction") is not None
                and exposure_fraction > claim["max_exposure_fraction"]
            )
            or (
                claim.get("max_exposure_count") is not None
                and exposed_events > claim["max_exposure_count"]
            )
            or (exposed_events > 0 and exposed_events >= released_events)
        )
        out_of_class_total = explained_out_of_class_flips + unexplained_out_of_class_flips
        two_sided_summary = dict(
            release_prefixes=list(claim.get("release_prefixes") or ["slots."]),
            protect_prefixes=list(claim.get("protect_prefixes") or ["demand."]),
            released_events=released_events,
            exposed_events=exposed_events,
            released_flips=released_flips,
            exposed_flips=exposed_flips,
            reheld_flips=reheld_flips,
            out_of_class_flips=out_of_class_total,
            explained_out_of_class_flips=explained_out_of_class_flips,
            unexplained_out_of_class_flips=unexplained_out_of_class_flips,
            exposure_fraction=None if math.isinf(exposure_fraction) else exposure_fraction,
            released_queue_seconds=bound,
            unknown_exposure=sorted(unknown_exposure),
            exposure_cap_exceeded=cap_exceeded,
            caps={
                key: claim[key]
                for key in ("max_exposure_fraction", "max_exposure_count")
                if claim.get(key) is not None
            },
        )
        if failures or wrong_way or cap_exceeded:
            verdict = "contradicts"
        elif (
            not quality
            or released_events < settings.minimum_count
            or unexplained
            or unknown_exposure
        ):
            verdict = "silent"
        elif bound >= minimum_loss:
            verdict = "supports"
        else:
            verdict = "contradicts"
    elif failures or wrong_way or (claim["mode"] == "refactor" and compared_flips):
        verdict = "contradicts"
    elif (claim["mode"] == "refactor" and quality and not compared_flips and not unexplained) or (
        quality
        and independent_count(flip_keys) >= settings.minimum_count
        and bound >= minimum_loss
        and not unexplained
    ):
        verdict = "supports"
    else:
        verdict = "silent"
    slices = []
    if records:
        left = parse(start or records[0]["ts"])
        right = parse(end or records[-1]["ts"])
        width = (right - left) / settings.slices
        for index in range(settings.slices):
            a, b = left + width * index, left + width * (index + 1)
            members = [
                item
                for item in decisions
                if a <= parse(item["ts"]) <= b and (index == 0 or parse(item["ts"]) > a)
            ]
            slices.append(
                dict(
                    start=iso(a),
                    end=iso(b),
                    classes=dict(Counter(item["class"] for item in members)),
                )
            )
    report = dict(
        verdict=verdict,
        recording_capacity=recording_capacity(records),
        coverage=ratios,
        window_coverage=window_ratios,
        scored_through=end,
        decisions=decisions,
        slices=slices,
        flips=flips,
        compared_flips=compared_flips,
        compared_flips_by_kind={kind: count for kind, count in compared_kinds.items() if count},
        revision_logs=logs,
        independent_flips=independent_count(flip_keys),
        targeted_events=independent_count(target_keys),
        recorded_loss_upper_bound=dict(
            queue_seconds=None if unknown_loss else bound,
            covered_queue_seconds=bound,
            unknown_jobs=sorted(unknown_loss),
        ),
        guardrails=dict(
            status="fail" if failures else "pass",
            witnesses=dict(witnesses),
            checks={
                name: dict(
                    status="fail" if failures[name] else "pass",
                    witnesses=witnesses[name],
                )
                for name in (
                    "candidate_failure",
                    "invalid_selection",
                    "missing_hold_message",
                    "protected_data",
                    "cross_owner_harm",
                    "false_failure",
                    "missing_reason_or_next_command",
                )
            },
            scope="admission only; no protected-data or ownership effects",
        ),
        counts_only=independent_count(flip_keys) < settings.minimum_count,
        window_ready=window is None
        or independent_count(target_keys) >= settings.minimum_count
        or parse(end) >= parse(window.opened_at) + settings.time_limit,
    )
    if two_sided_summary is not None:
        report["two_sided"] = two_sided_summary
    return report
