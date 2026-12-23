"""Reviewer/orchestrator entry point. Run this script from main via just replay."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import subprocess
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from cobox.tower.replay import (
    REPORT_ONLY_KINDS,
    Settings,
    Window,
    coverage_ratios,
    parse,
    read_snapshot,
    score,
    sufficient_quality,
    validate_claim,
)

ROOT = Path(__file__).resolve().parent.parent
DECISIONS = "src/cobox/tower/decisions.py"


def git(*args):
    return subprocess.run(
        ["git", "-C", str(ROOT), *args],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def source_at(revision):
    result = subprocess.run(
        ["git", "-C", str(ROOT), "show", f"{revision}:{DECISIONS}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode == 0:
        # Preserve the final newline: the recording's digest covers exact bytes.
        return result.stdout
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path, nargs="?")
    parser.add_argument("--open-window", action="store_true")
    parser.add_argument("--candidate", default="HEAD")
    parser.add_argument("--base")
    parser.add_argument("--self", action="store_true", help="recording-revision fidelity only")
    parser.add_argument("--claim", type=Path)
    parser.add_argument("--window", type=Path)
    parser.add_argument("--end", default=datetime.now(UTC).isoformat().replace("+00:00", "Z"))
    parser.add_argument("--explanations", type=Path)
    parser.add_argument("--rulings", type=Path)
    parser.add_argument("--candidate-functions", type=Path, help="local validation only")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not args.open_window and (args.snapshot is None or args.output is None):
        parser.error("scoring requires a read-only snapshot and --output")
    records = read_snapshot(args.snapshot) if args.snapshot is not None else []
    claim = json.loads(args.claim.read_text()) if args.claim else dict(mode="refactor", kinds=[])
    validate_claim(claim)
    candidate = git("rev-parse", args.candidate)
    if args.base:
        base = git("rev-parse", args.base)
    elif args.self:
        # Self-replay evaluates each recorded revision against itself and does not need origin/main.
        base = candidate
    else:
        base = git("rev-parse", git("merge-base", "origin/main", candidate))
    sources = {}
    for revision in {base, candidate} | {
        row["inputs"].get("revision") for row in records if row["inputs"]
    }:
        if revision and (source := source_at(revision)) is not None:
            sources[revision] = source
    if args.candidate_functions:
        candidate = "validation:" + str(args.candidate_functions)
        sources[candidate] = args.candidate_functions.read_text()
    window = None
    lock = None
    try:
        if claim["mode"] == "improvement":
            if args.candidate_functions:
                parser.error("improvement windows require committed candidate functions")
            if not args.window or not args.claim or not args.base:
                parser.error("improvement requires --claim, --window and candidate's --base")
            if candidate not in sources:
                parser.error("candidate decision functions unavailable")
            commit_at = git("show", "-s", "--format=%cI", args.candidate)
            if parse(claim["registered_at"]) >= parse(commit_at):
                parser.error("expected effect must be registered before code")
            lock = args.window.with_suffix(".lock").open("a")
            fcntl.flock(lock, fcntl.LOCK_EX)
            fingerprint = hashlib.sha256(sources[candidate].encode()).hexdigest()
            if args.window.exists():
                window = Window(**json.loads(args.window.read_text()))
                if window.change != claim["change"]:
                    parser.error("window belongs to another change")
                window.advance(fingerprint, commit_at, base)
            else:
                window = Window(claim["change"], fingerprint, commit_at, base)
        explanations = json.loads(args.explanations.read_text()) if args.explanations else {}
        rulings = json.loads(args.rulings.read_text()) if args.rulings else {}
        if args.open_window:
            if window is None:
                parser.error("--open-window requires an improvement claim")
            args.window.write_text(json.dumps(asdict(window), sort_keys=True, indent=2) + "\n")
            print(json.dumps(dict(window=str(args.window), opened_at=window.opened_at)))
            return
        if args.self:
            # Each recording revision is its own baseline, independent of installed/main lag.
            reports = []
            pooled = defaultdict(Counter)
            settings = Settings()
            revisions = {(row["inputs"] or {}).get("revision") or "unrecorded" for row in records}
            for revision in sorted(revisions):
                subset = [
                    row
                    for row in records
                    if ((row["inputs"] or {}).get("revision") or "unrecorded") == revision
                ]
                revision_sources = {revision: sources[revision]} if revision in sources else {}
                reports.append(
                    score(
                        subset,
                        revision_sources,
                        base=revision,
                        candidate=revision,
                        claim=dict(
                            mode="refactor",
                            kinds=sorted({row["kind"] for row in subset} - REPORT_ONLY_KINDS),
                        ),
                        settings=Settings(minimum_per_kind=0, coverage_floor=0),
                    )
                )
                for kind, values in reports[-1]["coverage"].items():
                    pooled[kind].update(values["classes"])
            coverage = coverage_ratios(pooled)
            report = dict(
                self_replay=reports,
                coverage=coverage,
                verdict=(
                    "supports"
                    if sufficient_quality(coverage, claim, settings)
                    and all(
                        values["fidelity"] >= settings.fidelity_floor
                        for item in reports
                        for kind, values in item["coverage"].items()
                        if kind not in REPORT_ONLY_KINDS
                        and values["total"] > values["classes"].get("unreplayable", 0)
                    )
                    else "silent"
                ),
            )
        else:
            report = score(
                records,
                sources,
                base=base,
                candidate=candidate,
                claim=claim,
                window=window,
                end=args.end,
                explanations=explanations,
                rulings=rulings,
            )
        report.update(
            ledger_sha256=hashlib.sha256(args.snapshot.read_bytes()).hexdigest(),
            harness_revision=git("rev-parse", "HEAD"),
            harness_sha256=hashlib.sha256(
                Path(__file__).read_bytes()
                + (ROOT / "src/cobox/tower/replay.py").read_bytes()
                + (ROOT / "src/cobox/tower/decision_recording.py").read_bytes()
            ).hexdigest(),
            base=base,
            candidate=candidate,
            decision_sources={
                key: hashlib.sha256(value.encode()).hexdigest() for key, value in sources.items()
            },
        )
        args.output.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n")
        if window is not None:
            window.last_scored_at = report["scored_through"]
            args.window.write_text(json.dumps(asdict(window), sort_keys=True, indent=2) + "\n")
        print(json.dumps(dict(verdict=report["verdict"], report=str(args.output))))
    finally:
        if lock is not None:
            lock.close()


if __name__ == "__main__":
    main()
