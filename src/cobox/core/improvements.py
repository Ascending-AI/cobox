"""Read-only ADR 0012 accounting and qualification over bounded ledger context."""

from __future__ import annotations

import heapq
import json
import math
import re
import sqlite3
from bisect import bisect_right
from collections import defaultdict
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import mean, stdev

from cobox.core.config import Improvements
from cobox.core.db import BUSY_TIMEOUT_SECONDS

GOALS = {
    "usable_box": "Keep the shared development box usable for every person and agent on it",
    "capacity": "Use as much of the box as possible",
    "reuse": "Rebuild nothing that could be reused",
    "ownership": "Let many agents and isolated daemons work at once without harming each other",
    "protection": "Protect irreplaceable data",
    "fail_fast": "Fail fast: every refusal or failure names the reason and the next command",
}
PARTS = ("queued_or_held", "failed_attempts", "forced_rebuilds", "readiness_delay")
GUARDRAILS = (
    "protected_data",
    "cross_owner_harm",
    "false_failures",
    "unactionable_failures",
)
UNSUCCESSFUL = {"failed", "refused", "interrupted"}

COBOX_HARM_CAUSES = frozenset({"cobox", "cobox_contributed"})
NON_COBOX_HARM_CAUSES = frozenset({"workload", "caller", "external", "unresolved"})
VALID_OWNER_SOURCES = frozenset({"lease", "job_claim", "data_ownership"})
NON_OWNER_SOURCES = frozenset({"daemon", "ownership_stamp"})
DEADLINE_REASON_CODES = frozenset({"readiness_ceiling", "no_progress", "readiness_deadline"})
BUSY_ONLY_CODES = frozenset({"busy", "busy_flag", "busy_flag_only", "active_deployment"})
SHARE_NON_CONTENTION_CAUSES = frozenset(
    {"active", "active_lease", "active_lease_and_work_job", "active_shared_lease"}
)
GENUINE_CONTENTION_CAUSES = frozenset(
    {"active_lease", "work_job", "active_lease_and_work_job", "claim_race"}
)
GENUINE_RETARGET_CODES = frozenset({"active", "claim_refused"})
VERDICT_TIMESTAMP_KEYS = ("observed_at", "recorded_at", "evidence_at", "verdict_at")


INCIDENTS = {"protected_data": "protection", "cross_owner_harm": "ownership"}
MAX_REQUESTS = 100
MAX_EVIDENCE_IDS = 100
SESSION = timedelta(hours=1)
TIMING_TOLERANCE = 1e-9
GENERIC_CODES = {"command_exit", "refused", "request_refused", "unknown", "error", "app_refused"}
EXIT_ONLY = re.compile(r"(?:command )?(?:exited with status|exit(?: status| code)?) -?\d+[.!]?$")


def instant(value: str) -> datetime:
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if result.tzinfo is None:
            raise ValueError("window timestamps must include a timezone")
        return result.astimezone(UTC)
    except OverflowError as error:
        raise ValueError("timestamp is outside the supported UTC range") from error


def _safe_instant(value) -> datetime | None:
    if not isinstance(value, str) or not value or value != value.strip():
        return None
    try:
        return instant(value)
    except ValueError:
        return None


@dataclass(frozen=True)
class Window:
    start: str
    end: str

    def __post_init__(self):
        if instant(self.start) >= instant(self.end):
            raise ValueError("window start must precede end")

    def contains(self, value):
        return instant(self.start) <= instant(value) < instant(self.end)


def measured(value=None, reason=None, **evidence):
    return dict(value=value, reason=reason, **evidence)


def ids_evidence(ids):
    ids = sorted(set(ids))
    return dict(attempt_ids=ids[:MAX_EVIDENCE_IDS], attempt_count=len(ids))


def target_evidence(evidence):
    """Bound witnesses without separating a failed attempt from its later success."""
    all_ids = {id for item in evidence for id in item["attempt_ids"]}
    selected = set()
    for item in evidence:
        witnesses = set(item["attempt_ids"])
        if len(selected | witnesses) <= MAX_EVIDENCE_IDS:
            selected.update(witnesses)
    return dict(attempt_ids=sorted(selected), attempt_count=len(all_ids))


def total(values):
    values = list(values)
    missing = [item["reason"] for item in values if item["value"] is None]
    known = sum(item["value"] for item in values if item["value"] is not None)
    return measured(
        None if missing else known,
        "; ".join(sorted(set(missing))) if missing else None,
        known_value=known,
        unknown_count=len(missing),
    )


def duration(row, field):
    value = row.get(field)
    if not row.get("finished_at") or not row.get("timing_complete"):
        return measured(reason="attempt timing is pending or incomplete")
    if not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        return measured(reason=f"attempt has no valid {field}")
    return measured(float(value))


def loss_cause(code, source):
    """Blocker codes are cobox-owned; adapter and generic verdicts are not causes."""
    return bool(
        source == "cobox"
        and code
        and re.fullmatch(r"[a-z][a-z0-9_]*", code)
        and code not in GENERIC_CODES
        and not code.startswith(("stopped_", "adapter_"))
    )


def requests(rows, window, *, cohort=True):
    """The owner-target rule, retaining only the latest completed success per group."""
    grouped = defaultdict(list)
    end = instant(window.end)
    for original in rows:
        if original["kind"] != "deploy" or original["dry_run"]:
            continue
        if instant(original["received_at"]) >= end:
            continue
        row = dict(original)
        if row.get("finished_at") and instant(row["finished_at"]) >= end:
            row.update(finished_at=None, outcome=None)
        grouped[row["owner"], row["target"]].append(row)
    result = []
    for attempts in grouped.values():
        attempts.sort(key=lambda row: (instant(row["received_at"]), row["id"]))
        group, pending_successes = [], []
        previous = latest_success = None
        for row in attempts:
            received = instant(row["received_at"])
            while pending_successes and pending_successes[0] <= received:
                latest_success = heapq.heappop(pending_successes)
            boundary = previous is None or received - previous >= SESSION
            boundary |= (
                latest_success is not None and previous is not None and previous < latest_success
            )
            if boundary and group:
                result.append(group)
                group = []
            group.append(row)
            previous = received
            if row["outcome"] == "succeeded" and row["finished_at"]:
                heapq.heappush(pending_successes, instant(row["finished_at"]))
        if group:
            result.append(group)
    return sorted(
        [group for group in result if not cohort or window.contains(group[0]["received_at"])],
        key=lambda group: (instant(group[0]["received_at"]), group[0]["id"]),
    )


def request_measure(group, window):
    successes = sorted(
        (instant(row["finished_at"]), row["id"])
        for row in group
        if row["outcome"] == "succeeded" and row["finished_at"]
    )
    success_times = [stamp for stamp, _ in successes]
    closed = success_times[0] if successes else None
    if not closed and all(row["finished_at"] for row in group):
        last_arrival = instant(group[-1]["received_at"])
        if instant(window.end) - last_arrival >= SESSION:
            closed = max(max(instant(row["finished_at"]) for row in group), last_arrival + SESSION)
    queue = total(duration(row, "queue_seconds") for row in group)
    application = total(duration(row, "application_seconds") for row in group)
    # The same contradiction matters on successes as on failed attempts.
    if any(
        duration(row, "queue_seconds")["value"] is not None
        and duration(row, "cobox_seconds")["value"] is not None
        and row["queue_seconds"] - row["cobox_seconds"] > TIMING_TOLERANCE
        for row in group
    ):
        queue = measured(reason="queue overlaps application time; disjoint loss unknown")
    failed, loss_evidence, blocked, unattributed, blocking_reasons = [], [], [], [], []
    for row in group:
        if row.get("outcome") not in UNSUCCESSFUL or not row["finished_at"]:
            continue
        success_index = bisect_right(success_times, instant(row["finished_at"]))
        if success_index == len(successes):
            continue
        cobox, queued = duration(row, "cobox_seconds"), duration(row, "queue_seconds")
        if cobox["value"] is None or queued["value"] is None:
            value = measured(reason="failed attempt timing is incomplete")
        elif queued["value"] - cobox["value"] > TIMING_TOLERANCE:
            value = measured(reason="queue overlaps application time; disjoint loss unknown")
        else:
            value = measured(max(0.0, cobox["value"] - queued["value"]))
        failed.append(value)
        code = row.get("reason_code")
        if (not code or (row.get("reason_code_source") is None and loss_cause(code, "cobox"))) and (
            value["value"] is None or value["value"] > 0
        ):
            unattributed.append(row["id"])
            blocking_reasons.append(
                "failed-attempt loss has no reason code"
                if not code
                else "failed-attempt reason code source is not recorded"
            )
            if value["value"] is None:
                blocking_reasons.append(value["reason"])
        if loss_cause(code, row.get("reason_code_source")):
            if value["value"] is None:
                blocked.append(dict(cause="retry:" + code, attempt_id=row["id"]))
                blocking_reasons.append(value["reason"])
            elif value["value"] > 0:
                loss_evidence.append(
                    dict(
                        cause="retry:" + code,
                        goal="usable_box",
                        measure="failed_attempts",
                        value=value["value"],
                        attempt_ids=[row["id"], successes[success_index][1]],
                        attributable=True,
                        reproducible=True,
                    )
                )
    overlaps = any(
        not left["finished_at"] or instant(left["finished_at"]) > instant(right["received_at"])
        for left, right in zip(group, group[1:], strict=False)
    )
    failure_loss = total(failed)
    if overlaps:
        queue = measured(reason="concurrent attempts: scalar queue timings cannot be unioned")
        application = measured(
            reason="concurrent attempts: scalar application timings cannot be unioned"
        )
        if failed:
            failure_loss = measured(reason="concurrent attempts: failed cobox intervals unknown")
            blocked.extend(
                dict(cause=item["cause"], attempt_id=item["attempt_ids"][0])
                for item in loss_evidence
            )
            if blocked or unattributed:
                blocking_reasons.append(failure_loss["reason"])
            loss_evidence = []
    reusable = all(
        row["outcome"] == "refused" or row.get("path") in {"share", "resume", "recover"}
        for row in group
    )
    rebuilds, readiness = [], []
    for row in group:
        ready = readiness_loss(row)
        rebuilt = rebuild_loss(row)
        if (
            row.get("finished_at")
            and row["outcome"] in UNSUCCESSFUL
            and any(instant(row["finished_at"]) < stamp for stamp in success_times)
        ):
            # The failed-attempt part already owns this cobox interval.
            rebuilt = measured(0.0)
            ready = measured(0.0)
        rebuilds.append(rebuilt)
        readiness.append(ready)
    if overlaps:
        if any(item["value"] is None or item["value"] > 0 for item in rebuilds):
            rebuilds = [measured(reason="concurrent attempts: rebuild cobox intervals unknown")]
        if any(item["value"] is None or item["value"] > 0 for item in readiness):
            readiness = [measured(reason="concurrent attempts: readiness cobox intervals unknown")]
    parts = dict(
        queued_or_held=queue,
        failed_attempts=failure_loss if closed else measured(reason="request is pending"),
        forced_rebuilds=measured(0.0) if reusable else total(rebuilds),
        readiness_delay=total(readiness),
    )
    return dict(
        id=group[0]["id"],
        owner=group[0]["owner"],
        attempt_ids=[row["id"] for row in group],
        started_at=group[0]["received_at"],
        closed_at=closed.isoformat() if closed else None,
        outcome="succeeded" if successes else "closed" if closed else "pending",
        parts=parts,
        agent_seconds_lost=total(parts.values()),
        application_seconds=application,
        loss_evidence=loss_evidence,
        blocked=blocked,
        unattributed=unattributed,
        blocking_reasons=blocking_reasons
        + ([parts["failed_attempts"]["reason"]] if not closed else []),
    )


def readiness_loss(row):
    if row["outcome"] == "refused":
        return measured(0.0)
    if not row.get("first_ready_at"):
        return measured(reason="application real readiness timestamp is not recorded")
    if row.get("outcome") != "succeeded":
        return measured(0.0) if row.get("finished_at") else measured(reason="attempt is pending")
    return cobox_interval(row, "ready")


def cobox_interval(row, start, *, end=None):
    cobox, queue = duration(row, "cobox_seconds"), duration(row, "queue_seconds")
    values = [row.get(f"{start}_cobox_seconds"), row.get(f"{start}_queue_seconds")]
    if end:
        values += [row.get(f"{end}_cobox_seconds"), row.get(f"{end}_queue_seconds")]
    else:
        values += [cobox["value"], queue["value"]]
    if not row.get("timing_complete") or any(
        not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0
        for value in values
    ):
        return measured(reason="cobox interval timing is incomplete")
    a, aq, b, bq = values
    if b < a - TIMING_TOLERANCE or bq < aq - TIMING_TOLERANCE or bq - aq > b - a + TIMING_TOLERANCE:
        return measured(reason="cobox interval timing is contradictory")
    return measured(max(0.0, b - a - (bq - aq)))


def refused_reuse(row, *, stages=("share", "resume", "recover")):
    candidates = row.get("reuse_candidates")
    if candidates is None:
        return None
    if isinstance(candidates, str):
        candidates = json.loads(candidates)
    return [
        item
        for item in candidates
        if item["refused"] and item["relevant"] and item.get("stage") in stages
    ]


def classify_reuse_walk(row):
    """Classify relevant refused reuse candidates into avoidable misses vs genuine contention.

    ADR 0026:
    - A rebuild counts against cobox only when cobox passed over a safe reuse path.
    - Genuine contention that left no safe reuse path is a diagnostic driver outside the main
      measure.
    - A busy flag alone is never genuine contention, because shared leases may still permit reuse.
    """
    candidates = row.get("reuse_candidates")
    if candidates is None:
        return None
    if isinstance(candidates, str):
        candidates = json.loads(candidates)
    avoidable, contended = [], []
    for item in candidates:
        if not (item.get("refused") and item.get("relevant")):
            continue
        stage = item.get("stage")
        code = item.get("code")
        contention_cause = item.get("contention_cause")
        classification = item.get("classification")
        if code in BUSY_ONLY_CODES or contention_cause in BUSY_ONLY_CODES:
            cause_key = (
                f"{stage}:{contention_cause}"
                if stage == "retarget" and contention_cause in BUSY_ONLY_CODES
                else (code or contention_cause or "busy")
            )
            avoidable.append(
                dict(
                    candidate=item,
                    cause_key=cause_key,
                    contention_cause=None,
                )
            )
            continue
        if stage == "retarget":
            if classification == "avoidable":
                avoidable.append(
                    dict(
                        candidate=item,
                        cause_key=f"retarget:{code}" if code else "retarget:avoidable",
                        contention_cause=None,
                    )
                )
            elif contention_cause is not None:
                if contention_cause in GENUINE_CONTENTION_CAUSES:
                    cause_key = (
                        "retarget:active"
                        if code == "active"
                        else (f"retarget:{code}" if code else f"retarget:{contention_cause}")
                    )
                    contended.append(
                        dict(
                            candidate=item,
                            cause_key=cause_key,
                            contention_cause=contention_cause,
                        )
                    )
                else:
                    avoidable.append(
                        dict(
                            candidate=item,
                            cause_key=f"retarget:{contention_cause}",
                            contention_cause=None,
                        )
                    )
            elif code in GENUINE_RETARGET_CODES:
                cause_key = "retarget:active" if code == "active" else f"retarget:{code}"
                contended.append(
                    dict(
                        candidate=item,
                        cause_key=cause_key,
                        contention_cause=code,
                    )
                )
        elif stage in {"share", "resume", "recover"}:
            if (
                classification == "genuine_contention"
                and contention_cause in GENUINE_CONTENTION_CAUSES
                and not (stage == "share" and contention_cause in SHARE_NON_CONTENTION_CAUSES)
            ):
                contended.append(
                    dict(
                        candidate=item,
                        cause_key=f"{stage}:{contention_cause}",
                        contention_cause=contention_cause,
                    )
                )
            else:
                avoidable.append(
                    dict(
                        candidate=item,
                        cause_key=code or stage,
                        contention_cause=None,
                    )
                )
    return avoidable, contended


def rebuild_loss(row):
    if row["outcome"] == "refused" or row.get("path") in {"share", "resume", "recover"}:
        return measured(0.0)
    walk = classify_reuse_walk(row)
    if walk is None or not row.get("reuse_finished_at"):
        return measured(
            reason="no durable link from a refused reusable candidate to a forced rebuild"
        )
    if not row.get("reuse_complete"):
        return measured(reason="reuse candidate recording is incomplete or bounded")
    if not row.get("timing_complete"):
        return measured(reason="attempt recording is incomplete")
    if not row.get("finished_at"):
        return measured(reason="attempt is pending")
    avoidable, _contended = walk
    if not avoidable:
        return measured(0.0)
    if not row.get("rebuild_job_id"):
        return measured(reason="no recorded build after refused reuse")
    return cobox_interval(row, "reuse", end="ready" if row.get("first_ready_at") else None)


def rebuild_drivers(groups, window):
    by_cause = defaultdict(
        lambda: dict(attempt_ids=[], cobox_seconds=[], outside_main_measure=False)
    )
    contended_by_cause = defaultdict(
        lambda: dict(attempt_ids=[], cobox_seconds=[], contention_cause=None)
    )
    unknown = []
    count = 0
    contended_count = 0
    for group in groups:
        if not window.contains(group[0]["received_at"]):
            continue
        success_times = [
            instant(row["finished_at"])
            for row in group
            if row["outcome"] == "succeeded" and row.get("finished_at")
        ]
        for row in group:
            if row["outcome"] == "refused" or row.get("path") in {"share", "resume", "recover"}:
                continue
            if (
                row.get("finished_at")
                and row["outcome"] in UNSUCCESSFUL
                and any(instant(row["finished_at"]) < stamp for stamp in success_times)
            ):
                continue
            walk = classify_reuse_walk(row)
            if (
                walk is None
                or not row.get("reuse_complete")
                or not row.get("finished_at")
                or not row.get("timing_complete")
            ):
                unknown.append(row["id"])
                continue
            avoidable, contended = walk
            if (avoidable or contended) and row.get("rebuild_job_id"):
                count += 1
                # One build has one charged cause, in the recorded walk order.
                if avoidable:
                    code = avoidable[0]["cause_key"]
                    item = by_cause[code]
                    item["attempt_ids"].append(row["id"])
                    item["cobox_seconds"].append(rebuild_loss(row))
                    item["outside_main_measure"] = False
                else:
                    contended_count += 1
                    chosen = contended[0]
                    code = chosen["cause_key"]
                    cost = cobox_interval(
                        row, "reuse", end="ready" if row.get("first_ready_at") else None
                    )
                    item = by_cause[code]
                    item["attempt_ids"].append(row["id"])
                    item["cobox_seconds"].append(cost)
                    item["outside_main_measure"] = True
                    c_item = contended_by_cause[code]
                    c_item["attempt_ids"].append(row["id"])
                    c_item["cobox_seconds"].append(cost)
                    if c_item["contention_cause"] is None:
                        c_item["contention_cause"] = chosen["contention_cause"]
    avoidable_driver = measured(
        None if unknown else count,
        "refused candidates are not durably linked to forced rebuilds" if unknown else None,
        known_value=count,
        unknown_count=len(unknown),
        by_cause={
            code: dict(
                **ids_evidence(item["attempt_ids"]),
                cobox_seconds=total(item["cobox_seconds"]),
                outside_main_measure=item["outside_main_measure"],
                classification=(
                    "genuine_contention" if item["outside_main_measure"] else "avoidable"
                ),
            )
            for code, item in sorted(by_cause.items())
        },
    )
    contended_driver = measured(
        None if unknown else contended_count,
        "incomplete reuse walks leave genuine contention counts unknown" if unknown else None,
        known_value=contended_count,
        unknown_count=len(unknown),
        by_cause={
            code: dict(
                **ids_evidence(item["attempt_ids"]),
                cobox_seconds=total(item["cobox_seconds"]),
                contention_cause=item["contention_cause"],
            )
            for code, item in sorted(contended_by_cause.items())
        },
    )
    return avoidable_driver, contended_driver


def rebuild_driver(groups, window):
    return rebuild_drivers(groups, window)[0]


def guidance_fields(row):
    missing, unknown = [], []
    for field in ("reason", "next_command"):
        text = (row.get(field) or "").strip()
        fallback = row.get(field + "_fallback")
        if (
            not text
            or fallback
            or (
                field == "reason"
                and (
                    EXIT_ONLY.fullmatch(text.lower().partition("; next:")[0].strip())
                    or text.lower() in {"request refused", "request failed"}
                )
            )
        ):
            missing.append(field)
        if fallback is None:
            unknown.append(field)
    return missing, unknown


def _verdict_after_window_end(row, window) -> bool:
    """Reject verdict evidence recorded at or after window.end (ADR 0016 replay invariant)."""
    end = instant(window.end)
    if row.get("false_failure_subtype") == "contradicted_exit" and row.get(
        "healthy_after_failure_at"
    ):
        witness = _safe_instant(row["healthy_after_failure_at"])
        if witness is not None and witness >= end:
            return True
    evidence = row.get("false_failure_evidence")
    parsed = None
    if isinstance(evidence, dict):
        parsed = evidence
    elif isinstance(evidence, str) and evidence.lstrip().startswith("{"):
        try:
            loaded = json.loads(evidence)
            if isinstance(loaded, dict):
                parsed = loaded
        except ValueError:
            parsed = None
    if parsed is not None:
        for key in VERDICT_TIMESTAMP_KEYS:
            stamp = _safe_instant(parsed.get(key))
            if stamp is not None and stamp >= end:
                return True
    return False


def classify_false_failure(row, window):
    """Judge one terminal failure or refusal against decision-time evidence (ADR 0026).

    Returns `(verdict, subtype)` where verdict is `'false_failure'`, `'real_outcome'`,
    or `'unknown'`. Each terminal attempt is counted at most once, and evidence arriving
    at or after `window.end` never alters an earlier window.
    """
    outcome = row.get("outcome")
    # 1. Explicit decision-time verdict recorded on the attempt (bounded by window.end).
    recorded = row.get("false_failure_verdict")
    if recorded is not None and not _verdict_after_window_end(row, window):
        if recorded == "real_outcome":
            return "real_outcome", None
        if recorded == "false_failure":
            subtype = (
                "wrongful_refusal"
                if outcome == "refused"
                else (row.get("false_failure_subtype") or "contract_contradiction")
            )
            return "false_failure", subtype
        if recorded == "unknown":
            return "unknown", None
    # 2. Later ready answer on the same live start and workload identity with no restart,
    #    retry, lifecycle op or stop in between contradicts a claimed failure (within window).
    witness = _safe_instant(row.get("healthy_after_failure_at"))
    if witness is not None and witness < instant(window.end):
        subtype = row.get("false_failure_subtype") or (
            "wrongful_refusal" if outcome == "refused" else "contradicted_exit"
        )
        return "false_failure", subtype
    # 3. Decision-time evidence backfill for rows without an in-window explicit verdict.
    code = row.get("reason_code")
    if code in DEADLINE_REASON_CODES and row.get("fixture_verification") != "failed":
        ready_at = _safe_instant(row.get("first_ready_at"))
        finished_at = _safe_instant(row.get("finished_at"))
        if ready_at is not None and finished_at is not None and ready_at <= finished_at:
            return "false_failure", "readiness_already_met"
        return "unknown", None
    if outcome == "failed" and code == "command_exit" and row.get("exit_code") is not None:
        if row["exit_code"] == 0:
            return "false_failure", "contract_contradiction"
        return "real_outcome", None
    return "unknown", None


def _join_reasons(*parts):
    items = [item for item in parts if item]
    return "; ".join(items) if items else None


def _evaluate_guardrails(
    rows,
    window,
    incidents,
    *,
    settings=None,
    coverage_starts=None,
    disruptions=(),
    health_events=(),
):
    settings = settings or Improvements()
    starts = coverage_starts or {}
    failures = [
        row
        for row in rows
        if row.get("finished_at")
        and window.contains(row["finished_at"])
        and row.get("outcome") in UNSUCCESSFUL
    ]
    missing = [row["id"] for row in failures if guidance_fields(row)[0]]
    unknown = [row["id"] for row in failures if guidance_fields(row)[1]]

    # 1. Protected data: explicit irreplaceable inventory, known zero from recorded date.
    inventory = settings.protected_datasets
    pd_start = starts.get("protected_data")
    pd_covered = pd_start is not None and instant(window.start) >= instant(pd_start)
    protected_incidents = []
    reclassified_harm = []
    for item in incidents:
        if item["guardrail"] != "protected_data":
            continue
        dataset = item.get("dataset")
        if dataset is not None and pd_covered and dataset not in inventory:
            # Damage to rebuildable data counts as harm to its owner, not protected_data.
            reclassified_harm.append(dict(item, guardrail="cross_owner_harm"))
        else:
            protected_incidents.append(item)
    if not pd_covered:
        pd_value = None
        pd_reason = (
            f"window starts before protected-data inventory was recorded ({pd_start})"
            if pd_start is not None
            else "protected-data inventory recording date is not set"
        )
    elif not inventory and not protected_incidents:
        pd_value = 0
        pd_reason = None
    elif not inventory:
        pd_value = None
        pd_reason = (
            "confirmed protected-data incident recorded against an empty "
            "irreplaceable-dataset inventory"
        )
    else:
        pd_value = None
        pd_reason = (
            "effects do not record comprehensive protected-corpus loss verdicts "
            "for configured irreplaceable datasets"
        )

    # 2. Cross-owner harm: confirmed cobox-caused effects on another owner label's claimed work
    #    or recorded data. Non-cobox and unresolved disruptions are recorded and never counted.
    confirmed_harm = []
    excluded_by_cause: dict[str, int] = defaultdict(int)
    by_owner_source: dict[str, int] = defaultdict(int)
    harm_candidates = [
        *(item for item in incidents if item["guardrail"] == "cross_owner_harm"),
        *reclassified_harm,
    ]
    for item in harm_candidates:
        caused_by = item.get("caused_by")
        owner_source = item.get("owner_source")
        affected_owner = (item.get("affected_owner") or "").strip() or None
        actor_owner = (item.get("actor_owner") or "").strip() or None
        if caused_by in NON_COBOX_HARM_CAUSES:
            excluded_by_cause[caused_by] += 1
            continue
        if owner_source in NON_OWNER_SOURCES:
            excluded_by_cause["daemon_identity_only"] += 1
            continue
        if affected_owner and actor_owner and affected_owner == actor_owner:
            excluded_by_cause["same_owner"] += 1
            continue
        # ADR 0026: confirmed cross-owner harm requires cobox cause, a valid non-daemon
        # owner source (lease, job_claim, data_ownership), and distinct owner labels.
        if (
            caused_by not in COBOX_HARM_CAUSES
            or owner_source not in VALID_OWNER_SOURCES
            or not affected_owner
            or not actor_owner
        ):
            excluded_by_cause["unresolved"] += 1
            continue
        confirmed_harm.append(item)
        by_owner_source[owner_source] += 1
    for item in disruptions:
        caused_by = item.get("caused_by")
        key = caused_by if caused_by in NON_COBOX_HARM_CAUSES else "unresolved"
        excluded_by_cause[key] += 1
    unresolved_count = excluded_by_cause.get("unresolved", 0)
    coh_start = starts.get("cross_owner_harm")
    coh_covered = coh_start is not None and instant(window.start) >= instant(coh_start)
    if coh_covered and unresolved_count == 0:
        coh_value = len(confirmed_harm)
        coh_reason = None
    else:
        coh_value = None
        if coh_covered and unresolved_count > 0:
            coh_reason = (
                "unresolved disruptions leave cross-owner harm attribution incomplete; "
                "known_value is a lower bound"
            )
        elif coh_start is not None and instant(window.start) < instant(coh_start):
            coh_reason = (
                f"window starts before cross-owner harm attribution coverage ({coh_start}); "
                "known_value is a lower bound"
            )
        else:
            coh_reason = (
                "effects do not record comprehensive causal cross-owner harm verdicts; "
                "known_value is a lower bound"
            )

    # 3. False failures: terminal verdict cobox got wrong, with wrongful_refusal subtype.
    #    Transient degraded flips are health events, never false failures.
    classified = [(row, classify_false_failure(row, window)) for row in failures]
    false_ids = [row["id"] for row, (verdict, _st) in classified if verdict == "false_failure"]
    real_ids = [row["id"] for row, (verdict, _st) in classified if verdict == "real_outcome"]
    unknown_ff_ids = [row["id"] for row, (verdict, _st) in classified if verdict == "unknown"]
    wr_false = [
        row["id"]
        for row, (verdict, subtype) in classified
        if verdict == "false_failure"
        and (subtype == "wrongful_refusal" or row.get("outcome") == "refused")
    ]
    wr_unknown = [
        row["id"]
        for row, (verdict, _st) in classified
        if row.get("outcome") == "refused" and verdict == "unknown"
    ]
    wr_opportunities = len(
        {
            row["id"]
            for row, (verdict, subtype) in classified
            if row.get("outcome") == "refused"
            or (verdict == "false_failure" and subtype == "wrongful_refusal")
        }
    )
    subtypes: dict[str, dict] = {
        "wrongful_refusal": measured(
            len(wr_false) if not wr_unknown else None,
            "refusals without a decision-time verdict remain unknown" if wr_unknown else None,
            known_value=len(wr_false),
            unknown_count=len(wr_unknown),
            opportunities=wr_opportunities,
            **ids_evidence(wr_false),
        )
    }
    other_subtypes: dict[str, list[str]] = defaultdict(list)
    for row, (verdict, subtype) in classified:
        if verdict == "false_failure" and subtype and subtype != "wrongful_refusal":
            other_subtypes[subtype].append(row["id"])
    for subtype, st_ids in sorted(other_subtypes.items()):
        subtypes[subtype] = dict(known_value=len(st_ids), **ids_evidence(st_ids))
    degraded_count = sum(1 for item in health_events if window.contains(item["ts"]))

    ff_start = starts.get("false_failures")
    ff_covered = ff_start is not None and instant(window.start) >= instant(ff_start)
    ff_value = len(false_ids) if not unknown_ff_ids else None
    ff_reason = (
        None
        if not unknown_ff_ids
        else "failures or refusals without a decision-time verdict remain unknown; "
        "retry success and external stops do not prove a false failure"
    )
    if not ff_covered:
        ff_cov_reason = (
            f"window starts before false-failure coverage start ({ff_start})"
            if ff_start is not None
            else "false-failure coverage start is not verified"
        )
        ff_value = None
        ff_reason = _join_reasons(ff_reason, ff_cov_reason)
        subtypes["wrongful_refusal"].update(
            value=None,
            reason=_join_reasons(subtypes["wrongful_refusal"]["reason"], ff_cov_reason),
        )

    # 4. Unactionable failures: guidance completeness with per-guardrail coverage start.
    uf_start = starts.get("unactionable_failures")
    uf_covered = uf_start is not None and instant(window.start) >= instant(uf_start)
    uf_value = None if unknown else len(missing)
    uf_reason = "guidance fallback provenance is not recorded" if unknown else None
    if not uf_covered:
        uf_cov_reason = (
            f"window starts before unactionable-failure coverage start ({uf_start})"
            if uf_start is not None
            else "unactionable-failure coverage start is not verified"
        )
        uf_value = None
        uf_reason = _join_reasons(uf_reason, uf_cov_reason)

    result = dict(
        protected_data=measured(
            pd_value,
            pd_reason,
            known_value=len(protected_incidents),
            lower_bound=pd_value is None,
            coverage_start=pd_start,
            inventory=list(inventory),
            **ids_evidence(
                [item["attempt_id"] for item in protected_incidents if item.get("attempt_id")]
            ),
        ),
        cross_owner_harm=measured(
            coh_value,
            coh_reason,
            known_value=len(confirmed_harm),
            lower_bound=coh_value is None,
            coverage_start=coh_start,
            unresolved_count=unresolved_count,
            excluded_by_cause=dict(sorted(excluded_by_cause.items())),
            by_owner_source=dict(sorted(by_owner_source.items())),
            **ids_evidence(
                [item["attempt_id"] for item in confirmed_harm if item.get("attempt_id")]
            ),
        ),
        false_failures=measured(
            ff_value,
            ff_reason,
            known_value=len(false_ids),
            real_outcome_count=len(real_ids),
            unknown_count=len(unknown_ff_ids),
            opportunities=len(failures),
            coverage_start=ff_start,
            subtypes=subtypes,
            health_events=dict(degraded_flips=degraded_count),
            **ids_evidence(false_ids),
        ),
        unactionable_failures=measured(
            uf_value,
            uf_reason,
            known_value=len(missing),
            unknown_count=len(unknown),
            opportunities=len(failures),
            coverage_start=uf_start,
            unknown_attempt_ids=sorted(unknown)[:MAX_EVIDENCE_IDS],
            **ids_evidence(missing),
        ),
    )
    confirmed_incidents = [*protected_incidents, *confirmed_harm]
    return result, failures, confirmed_incidents, degraded_count


def guardrails(
    rows,
    window,
    incidents,
    *,
    settings=None,
    coverage_starts=None,
    disruptions=(),
    health_events=(),
):
    result, failures, _, _ = _evaluate_guardrails(
        rows,
        window,
        incidents,
        settings=settings,
        coverage_starts=coverage_starts,
        disruptions=disruptions,
        health_events=health_events,
    )
    return result, failures


def queue_driver(jobs, window):
    by_class = defaultdict(lambda: dict(jobs=0, seconds=0.0))
    start, end = instant(window.start), instant(window.end)
    for row in jobs:
        created = instant(row["created_at"])
        terminal = row.get("started_at") or row.get("finished_at")
        until = min(instant(terminal), end) if terminal else end
        seconds = max(0.0, (until - max(created, start)).total_seconds())
        if seconds or start <= created < end:
            item = by_class[row["class"]]
            item["jobs"] += 1
            item["seconds"] += seconds
    return dict(sorted(by_class.items()))


def qualifies(candidate, baseline, current, settings, claimed):
    if candidate["cause"] in claimed:
        return False
    # Every confirmed incident needs work, including investigation of an unknown cause.
    if candidate["measure"] in INCIDENTS:
        return candidate["value"] > 0
    if (
        candidate.get("goal") not in GOALS
        or not candidate.get("attributable")
        or not candidate.get("reproducible")
        or not candidate.get("attempt_ids")
        or candidate["measure"] not in {"failed_attempts", "unactionable_failures"}
        or current["events"] < settings.minimum_events
    ):
        return False
    floor = (
        settings.loss_floor_seconds
        if candidate["measure"] == "failed_attempts"
        else settings.guardrail_floor_events
    )
    if current["value"] > floor:
        return True
    if len(baseline) < settings.baseline_buckets or any(
        point["value"] is None for point in baseline
    ):
        return False
    if any(
        point["opportunities"] != settings.opportunities_per_bucket
        for point in [*baseline, current]
    ):
        return False
    limit = mean(point["value"] for point in baseline) + settings.variation_multiplier * stdev(
        point["value"] for point in baseline
    )
    return current["value"] > limit


def point(rows, cause):
    affected = [
        (row, [item for item in row["evidence"] if item["cause"] == cause and item["attributable"]])
        for row in rows
    ]
    evidence = [item for _, items in affected for item in items]
    stamps = sorted(
        row["arrivals"][item["attempt_ids"][0]]
        for row, items in affected
        for item in items
        if item["value"] > 0
    )
    clusters = 0
    cluster_start = None
    for stamp in stamps:
        # Anchored to the cluster's start, so sustained recurrence keeps earning events.
        if cluster_start is None or stamp - cluster_start >= SESSION:
            clusters += 1
            cluster_start = stamp
    return dict(
        value=sum(item["value"] for item in evidence),
        events=min(
            clusters,
            sum(any(item["value"] > 0 for item in items) for _, items in affected),
        ),
        opportunities=len(rows),
    ), evidence


def blocked_reason(rows, *, include_exposure=True):
    reasons = {reason for row in rows for reason in row.get("blocking_reasons", [])}
    if include_exposure and any(row.get("exposure_attempt_ids") for row in rows):
        reasons.add("request exposure before the window is unknown")
    return "; ".join(sorted(reasons)) or None


def targets(opportunities, settings, claimed, *, evaluations=None):
    result = []
    for measure, rows in opportunities.items():
        causes = sorted(
            {item["cause"] for row in rows for item in row["evidence"] if item["attributable"]}
        )
        blockers = sorted(
            {id for row in rows for id in row["blocked"]}
            | {id for row in rows for id in row.get("exposure_attempt_ids", []) if causes}
        )
        enough = len(rows) >= settings.minimum_events
        evaluation = dict(
            status="blocked"
            if blockers
            else "evaluated"
            if enough
            else "insufficient_opportunities",
            **ids_evidence(blockers),
            opportunities=len(rows),
            causes={},
        )
        if blockers:
            evaluation["reason"] = blocked_reason(rows, include_exposure=bool(causes))
        if evaluations is not None:
            evaluations[measure] = evaluation
        for cause in causes:
            current, evidence = point(rows, cause)
            size = settings.opportunities_per_bucket
            required = size * (settings.baseline_buckets + 1)
            buckets = (
                [rows[i : i + size] for i in range(len(rows) - required, len(rows), size)]
                if len(rows) >= required
                else []
            )
            baseline = [point(bucket, cause)[0] for bucket in buckets[:-1]]
            affected = [row for row in rows if cause in row["blocked_causes"]]
            for bucket, sample in zip(buckets[:-1], baseline, strict=True):
                if any(
                    cause in row["blocked_causes"]
                    or row["unattributed"]
                    or row.get("exposure_attempt_ids")
                    for row in bucket
                ):
                    sample["value"] = None
            candidate = evidence[0] | dict(
                value=current["value"],
                **target_evidence(evidence),
            )
            qualified = qualifies(candidate, [], current, settings, claimed)
            qualification = "floor"
            if not qualified and buckets:
                latest, latest_evidence = point(buckets[-1], cause)
                if not any(
                    cause in row["blocked_causes"]
                    or row["unattributed"]
                    or row.get("exposure_attempt_ids")
                    for row in buckets[-1]
                ):
                    qualified = qualifies(candidate, baseline, latest, settings, claimed)
                    if qualified:
                        current, evidence, qualification = latest, latest_evidence, "rise"
                        candidate.update(
                            value=current["value"],
                            **target_evidence(evidence),
                        )
            unresolved = affected + (
                [row for row in rows if row["unattributed"] or row.get("exposure_attempt_ids")]
                if not qualified
                else []
            )
            cause_blockers = sorted(
                {
                    id
                    for row in unresolved
                    for id in [*row["blocked"], *row.get("exposure_attempt_ids", [])]
                }
            )
            evaluation["causes"][cause] = dict(
                status="evaluated"
                if qualified or cause in claimed
                else "blocked"
                if cause_blockers
                else "evaluated"
                if current["events"] >= settings.minimum_events and buckets
                else "insufficient_opportunities",
                **ids_evidence(cause_blockers),
                qualified=qualified,
                claimed=cause in claimed,
            )
            if evaluation["causes"][cause]["status"] == "blocked":
                evaluation["causes"][cause]["reason"] = blocked_reason(unresolved)
            if qualified:
                result.append(
                    candidate
                    | dict(
                        priority="routine",
                        goal_name=GOALS[candidate["goal"]],
                        baseline=baseline,
                        current=current,
                        qualification=qualification,
                    )
                )
        if evaluation["status"] == "evaluated" and any(
            cause["status"] == "insufficient_opportunities"
            for cause in evaluation["causes"].values()
        ):
            evaluation["status"] = "insufficient_opportunities"
    return sorted(result, key=lambda item: item["cause"])


def resolve_coverage_starts(
    *, settings: Improvements, recording_started_at=None, coverage_starts=None
):
    starts = {
        "queued_or_held": recording_started_at,
        "failed_attempts": recording_started_at,
        "forced_rebuilds": recording_started_at,
        "readiness_delay": recording_started_at,
        "protected_data": settings.protected_datasets_recorded_at,
        "cross_owner_harm": None,
        "false_failures": recording_started_at,
        "unactionable_failures": recording_started_at,
    }
    if coverage_starts:
        for part, stamp in coverage_starts.items():
            if part in starts:
                starts[part] = stamp
    for part, stamp in settings.coverage_starts.items():
        if part in starts:
            starts[part] = stamp
    # Guard against malformed ledger coverage rows so reads never raise HTTP 500.
    return {
        part: (stamp if _safe_instant(stamp) is not None else None)
        for part, stamp in starts.items()
    }


def compute(
    rows,
    jobs,
    *,
    window,
    settings,
    claimed=(),
    recording_started_at=None,
    incidents=(),
    disruptions=(),
    health_events=(),
    coverage_starts=None,
):
    """Pure evaluation, including confirmed ledger verdicts, without a live clock."""
    jobs = [job for job in jobs if not job.get("claim_tombstone", False)]
    incidents = [item for item in incidents if window.contains(item["occurred_at"])]
    disruptions = [item for item in disruptions if window.contains(item["occurred_at"])]
    effective_starts = resolve_coverage_starts(
        settings=settings,
        recording_started_at=recording_started_at,
        coverage_starts=coverage_starts,
    )
    groups = requests(rows, window, cohort=False)
    per_request = [
        request_measure(group, window)
        for group in groups
        if window.contains(group[0]["received_at"])
    ]
    units, pre_window = {}, set()
    for group in groups:
        known_start = window.contains(group[0]["received_at"])
        unit = (
            group[0]["id"]
            if known_start
            else ("before-window", group[0]["owner"], group[0]["target"])
        )
        for row in group:
            units[row["id"]] = unit
            if not known_start:
                pre_window.add(row["id"])
    # Sparse context cannot prove independent events before the window.
    arrivals = {row["id"]: max(instant(row["received_at"]), instant(window.start)) for row in rows}
    guards, failures, confirmed_incidents, degraded_flips = _evaluate_guardrails(
        rows,
        window,
        incidents,
        settings=settings,
        coverage_starts=effective_starts,
        disruptions=disruptions,
        health_events=health_events,
    )
    guidance = {}
    for row in sorted(failures, key=lambda row: (instant(row["finished_at"]), row["id"])):
        # SharedAdmission marks the jobs holding slots for isolated validation.
        if row["owner"].startswith("isolated:"):
            continue
        unit = units.get(row["id"], (row["owner"], row["target"]))
        opportunity = guidance.setdefault(
            unit,
            dict(
                evidence=[],
                arrivals=arrivals,
                blocked=[],
                blocked_causes=[],
                unattributed=False,
                exposure_attempt_ids=[],
                blocking_reasons=[],
            ),
        )
        if row["id"] in pre_window:
            opportunity["exposure_attempt_ids"].append(row["id"])
        missing, unknown = guidance_fields(row)
        if unknown:
            opportunity["blocked"].append(row["id"])
            opportunity["blocking_reasons"].append("guidance fallback provenance is not recorded")
            opportunity["blocked_causes"].extend(
                f"guidance:{row['kind']}:{field}" for field in unknown
            )
        opportunity["evidence"].extend(
            dict(
                cause=f"guidance:{row['kind']}:{field}",
                goal="fail_fast",
                measure="unactionable_failures",
                value=1,
                attempt_ids=[row["id"]],
                attributable=not row.get("reason_code")
                or loss_cause(row["reason_code"], row.get("reason_code_source") or "cobox"),
                reproducible=True,
            )
            for field in missing
        )
    retry = [
        dict(
            evidence=r["loss_evidence"],
            arrivals=arrivals,
            blocked=[item["attempt_id"] for item in r["blocked"]]
            + r["unattributed"]
            + ([] if r["closed_at"] else r["attempt_ids"]),
            blocked_causes=[item["cause"] for item in r["blocked"]],
            unattributed=bool(r["unattributed"]),
            blocking_reasons=r["blocking_reasons"],
        )
        for r in sorted(per_request, key=lambda row: (row["closed_at"] or window.end, row["id"]))
        if not r["owner"].startswith("isolated:")
    ]
    evaluations = {}
    qualified = targets(
        dict(failed_attempts=retry, unactionable_failures=list(guidance.values())),
        settings,
        frozenset(claimed),
        evaluations=evaluations,
    )
    for item in confirmed_incidents:
        measure = item["guardrail"]
        candidate = dict(
            cause=f"incident:{measure}:{item['id']}",
            incident_id=item["id"],
            recorded_cause=item.get("cause"),
            goal=INCIDENTS[measure],
            measure=measure,
            value=1,
            **ids_evidence([item["attempt_id"]] if item.get("attempt_id") else []),
            attributable=bool(item.get("cause")),
            reproducible=True,
        )
        if qualifies(candidate, [], {}, settings, claimed):
            qualified.append(
                candidate | dict(priority="incident", goal_name=GOALS[candidate["goal"]])
            )

    # Per-part coverage starts (ADR 0026): each part publishes its verified start date;
    # earlier windows stay visible with nulls, known subtotals and coverage counts.
    window_start = instant(window.start)
    parts = {}
    part_coverage = {}
    for part in PARTS:
        part_start = effective_starts[part]
        covered = part_start is not None and window_start >= instant(part_start)
        part_cov_reason = (
            None
            if covered
            else (
                f"window starts before {part} coverage start ({part_start})"
                if part_start is not None
                else f"coverage start for {part} is not verified"
            )
        )
        part_value = total(request["parts"][part] for request in per_request)
        part_value["coverage_start"] = part_start
        part_value["covered_count"] = len(per_request) - part_value["unknown_count"]
        if not covered:
            part_value.update(
                value=None,
                reason=_join_reasons(part_value["reason"], part_cov_reason),
            )
        parts[part] = part_value
        part_coverage[part] = dict(started_at=part_start, covered=covered, reason=part_cov_reason)

    guardrail_coverage = {}
    for name in GUARDRAILS:
        g_start = effective_starts[name]
        g_covered = g_start is not None and window_start >= instant(g_start)
        g_reason = (
            None
            if g_covered
            else (
                f"window starts before {name} coverage start ({g_start})"
                if g_start is not None
                else f"coverage start for {name} is not verified"
            )
        )
        guardrail_coverage[name] = dict(started_at=g_start, covered=g_covered, reason=g_reason)

    # Combined measure start is the latest of the parts' starts; any gap after that date
    # leaves the affected window null.
    if all(effective_starts[part] is not None for part in PARTS):
        combined_started_at = max((effective_starts[part] for part in PARTS), key=instant)
    else:
        combined_started_at = None
    combined_covered = combined_started_at is not None and window_start >= instant(
        combined_started_at
    )
    combined_cov_reason = (
        None
        if combined_covered
        else (
            f"window starts before combined measure coverage start ({combined_started_at})"
            if combined_started_at is not None
            else "combined measure coverage start is not verified for every part"
        )
    )

    loss = total(request["agent_seconds_lost"] for request in per_request)
    covered_requests = [r for r in per_request if r["agent_seconds_lost"]["value"] is not None]
    known_total_seconds = sum(r["agent_seconds_lost"]["value"] for r in covered_requests)
    covered_request_count = len(covered_requests)
    unknown_request_count = len(per_request) - covered_request_count

    application = total(r["application_seconds"] for r in per_request)
    coverage_reason = None
    if recording_started_at is None or window_start < instant(recording_started_at):
        coverage_reason = "window starts before attempt recording coverage"
        application.update(value=None, reason=_join_reasons(application["reason"], coverage_reason))
        for evaluation in evaluations.values():
            evaluation.update(status="blocked", reason=coverage_reason)
    else:
        for measure_name, part_name in (
            ("failed_attempts", "failed_attempts"),
            ("unactionable_failures", "unactionable_failures"),
        ):
            cov = (
                part_coverage[part_name]
                if part_name in part_coverage
                else guardrail_coverage[part_name]
            )
            if not cov["covered"] and measure_name in evaluations:
                evaluations[measure_name].update(status="blocked", reason=cov["reason"])

    if not combined_covered:
        combined_value = None
        combined_reason = _join_reasons(loss["reason"], combined_cov_reason, coverage_reason)
    elif not per_request:
        combined_value = None
        combined_reason = coverage_reason or "no requests in window"
    elif loss["value"] is None:
        combined_value = None
        combined_reason = loss["reason"]
    else:
        combined_value = loss["value"] / len(per_request)
        combined_reason = None

    for measure in (*INCIDENTS, "false_failures"):
        evaluations[measure] = dict(
            status="blocked" if guards[measure]["value"] is None else "evaluated",
            reason=guards[measure]["reason"],
            attempt_ids=guards[measure].get("attempt_ids", []),
        )
    public_requests = []
    for row in per_request[:MAX_REQUESTS]:
        public_requests.append(
            {
                key: value
                for key, value in row.items()
                if key
                not in {
                    "owner",
                    "loss_evidence",
                    "blocked",
                    "unattributed",
                    "attempt_ids",
                    "blocking_reasons",
                }
            }
            | ids_evidence(row["attempt_ids"])
        )
    avoidable_driver, contended_driver = rebuild_drivers(groups, window)
    return dict(
        schema=1,
        window=asdict(window),
        settings=asdict(settings),
        bounds=dict(requests=MAX_REQUESTS, evidence_ids=MAX_EVIDENCE_IDS),
        coverage=dict(
            recording_started_at=recording_started_at,
            reason=coverage_reason,
            combined_started_at=combined_started_at,
            parts=part_coverage,
            guardrails=guardrail_coverage,
        ),
        measure=dict(
            request_count=len(per_request),
            requests_truncated=len(per_request) > MAX_REQUESTS,
            agent_seconds_lost_per_request=measured(
                combined_value,
                combined_reason,
                coverage_start=combined_started_at,
                covered_request_count=covered_request_count,
                unknown_request_count=unknown_request_count,
                known_total_seconds=known_total_seconds,
            ),
            parts=parts,
            application_seconds=application,
            requests=public_requests,
        ),
        guardrails=guards,
        evaluations=evaluations,
        drivers=dict(
            queue_wait_by_class=queue_driver(jobs, window),
            avoidable_rebuilds_by_cause=avoidable_driver,
            contended_rebuilds_by_cause=contended_driver,
            health_events=dict(degraded_flips=degraded_flips),
            idle_capacity_while_waited=measured(
                reason="sampled capacity and usage do not establish continuous spare "
                "capacity for each waiting job's demand"
            ),
        ),
        targets=sorted(qualified, key=lambda item: (item["priority"] != "incident", item["cause"])),
    )


ATTEMPT_COLUMNS = (
    "id, kind, owner, target, dry_run, received_at, finished_at, outcome, path, "
    "fixture_verification, reason_code, reason_code_source, reason, next_command, exit_code, "
    "reason_fallback, next_command_fallback, timing_complete, queue_seconds, cobox_seconds, "
    "application_seconds, reuse_candidates, reuse_complete, reuse_finished_at, "
    "reuse_cobox_seconds, reuse_queue_seconds, rebuild_job_id, first_ready_at, "
    "ready_cobox_seconds, ready_queue_seconds, healthy_after_failure_at, "
    "false_failure_verdict, false_failure_subtype, false_failure_evidence"
)
# SQLite's date functions round to milliseconds. Select a conservative superset;
# pure computation applies the exact microsecond, half-open bounds to every row.
SQL_TIME_MARGIN = "1.0/86400000"


def sql_time(column):
    # Must match the migration's expression indexes, including their NULL value
    # for non-ISO legacy sentinels. Never evaluate SQLite's implicit clock inputs.
    return f"CASE WHEN {column} GLOB '[0-9][0-9][0-9][0-9]-*' THEN julianday({column}) END"


def sql_utc(column):
    return (
        f"CASE WHEN substr(upper({column}),-1)='Z' "
        f"OR substr({column},-6)='+00:00' THEN 1 ELSE 0 END"
    )


def sql_utc_text(column):
    return f"replace(replace(upper({column}),'Z','+00:00'),' ','T')"


def previous_attempt(connection, *, owner, before, target=None, success=False):
    """Resolve ties in SQLite's millisecond index on the recorded microsecond clock."""
    predicate, parameters = "owner=?", [owner]
    if target is not None:
        predicate += " AND target=? AND kind='deploy' AND dry_run=0"
        parameters.append(target)
    if success:
        predicate += " AND outcome='succeeded'"
    column = "finished_at" if success else "received_at"
    indexed = sql_time(column)
    row = connection.execute(
        f"SELECT {ATTEMPT_COLUMNS} FROM attempt WHERE {predicate} "
        f"AND {indexed}<julianday(?) ORDER BY {indexed} DESC, "
        f"{sql_utc(column)} DESC, {sql_utc_text(column)} DESC, id DESC LIMIT 1",
        (*parameters, before),
    ).fetchone()
    if row is None:
        return None
    # cobox stamps UTC. Its exact timestamp ordering is indexed, including the
    # many attempts that can share one worker completion. Only legacy non-UTC
    # encodings in the last rounded bucket need a precise Python comparison.
    best = row
    best_key = instant(row[column]), row["id"]
    for candidate in connection.execute(
        f"SELECT {ATTEMPT_COLUMNS} FROM attempt WHERE {predicate} "
        f"AND {indexed}=julianday(?) AND {sql_utc(column)}=0",
        (*parameters, row[column]),
    ):
        key = instant(candidate[column]), candidate["id"]
        if key > best_key:
            best, best_key = candidate, key
    return best


def read(path: Path, *, window: Window, settings: Improvements, claimed=()):
    """Only window rows and the predecessor/success context needed at its left edge."""
    with closing(
        sqlite3.connect(
            path.resolve().as_uri() + "?mode=ro", uri=True, timeout=BUSY_TIMEOUT_SECONDS
        )
    ) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        bounds = (instant(window.start).isoformat(), instant(window.end).isoformat())
        rows = {
            row["id"]: dict(row)
            for row in connection.execute(
                f"SELECT {ATTEMPT_COLUMNS} FROM attempt WHERE "
                f"{sql_time('received_at')}>=julianday(?)-{SQL_TIME_MARGIN} "
                f"AND {sql_time('received_at')}<julianday(?)+{SQL_TIME_MARGIN} "
                f"OR {sql_time('finished_at')}>=julianday(?)-{SQL_TIME_MARGIN} "
                f"AND {sql_time('finished_at')}<julianday(?)+{SQL_TIME_MARGIN}",
                bounds + bounds,
            )
        }
        pairs = {
            (row["owner"], row["target"])
            for row in rows.values()
            if row["kind"] == "deploy" and not row["dry_run"]
        }
        owners = {row["owner"] for row in rows.values()}
        for owner, target in sorted(pairs):
            for success in (False, True):
                row = previous_attempt(
                    connection,
                    owner=owner,
                    target=target,
                    before=bounds[0],
                    success=success,
                )
                if row:
                    rows[row["id"]] = dict(row)
        for owner in sorted(owners):
            row = previous_attempt(connection, owner=owner, before=bounds[0])
            if row:
                rows[row["id"]] = dict(row)
        jobs = [
            dict(row)
            for row in connection.execute(
                "SELECT id,class,created_at,started_at,finished_at FROM job "
                "WHERE claim_tombstone=0 AND "
                "COALESCE(started_at,finished_at) IS NOT NULL AND "
                f"{sql_time('COALESCE(started_at, finished_at)')}>=julianday(?)-{SQL_TIME_MARGIN} "
                f"AND {sql_time('created_at')}<julianday(?)+{SQL_TIME_MARGIN} "
                "UNION ALL SELECT id,class,created_at,started_at,finished_at FROM job "
                "WHERE claim_tombstone=0 AND "
                "started_at IS NULL AND finished_at IS NULL "
                f"AND {sql_time('created_at')}<julianday(?)+{SQL_TIME_MARGIN}",
                bounds + (bounds[1],),
            )
        ]
        epoch = connection.execute("SELECT installed_at FROM attempt_recording_epoch").fetchone()[0]
        incidents = [
            dict(row)
            for row in connection.execute(
                "SELECT gi.id, gi.guardrail, gi.occurred_at, gi.attempt_id, gi.cause, "
                "gia.caused_by, gia.affected_owner, gia.actor_owner, gia.owner_source, "
                "gia.dataset "
                "FROM guardrail_incident gi "
                "LEFT JOIN guardrail_incident_attribution gia ON gia.incident_id = gi.id "
                "WHERE "
                f"{sql_time('gi.occurred_at')}>=julianday(?)-{SQL_TIME_MARGIN} "
                f"AND {sql_time('gi.occurred_at')}<julianday(?)+{SQL_TIME_MARGIN}",
                bounds,
            )
        ]
        disruptions = [
            dict(row)
            for row in connection.execute(
                "SELECT id, occurred_at, caused_by, affected_owner, actor_owner, owner_source, "
                "attempt_id, cause FROM harm_disruption WHERE "
                f"{sql_time('occurred_at')}>=julianday(?)-{SQL_TIME_MARGIN} "
                f"AND {sql_time('occurred_at')}<julianday(?)+{SQL_TIME_MARGIN}",
                bounds,
            )
        ]
        health_events = [
            dict(row)
            for row in connection.execute(
                "SELECT id, ts, subject FROM event WHERE kind='deployment.degraded' AND "
                f"{sql_time('ts')}>=julianday(?)-{SQL_TIME_MARGIN} "
                f"AND {sql_time('ts')}<julianday(?)+{SQL_TIME_MARGIN}",
                bounds,
            )
        ]
        coverage_starts = {
            row["part"]: (row["started_at"] if row["verified"] else None)
            for row in connection.execute("SELECT part, started_at, verified FROM scoring_coverage")
        }
    return compute(
        list(rows.values()),
        jobs,
        window=window,
        settings=settings,
        claimed=claimed,
        recording_started_at=epoch,
        incidents=incidents,
        disruptions=disruptions,
        health_events=health_events,
        coverage_starts=coverage_starts,
    )
