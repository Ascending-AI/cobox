"""Opaque recipe inputs. Only stored-mode answers are cached, and only when known.

A target-mode answer may cover data outside the repository, so a cached one could be
stale; every decision asks the adapter afresh. Stored mode reads only the artifacts
directory, which is immutable once published, so its answer is a function of the
revision and the resolved path.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from pathlib import Path

from cobox.hangar.app import AppContractError
from cobox.hangar.app.results import FixtureInputs, parse_result


def resolve_inputs(
    adapter, recipe: str, state_dir: Path, artifacts: Path | None = None, *, timeout: float = 600
):
    if artifacts is None:
        return adapter.fixture_inputs(recipe, timeout=timeout)
    key = json.dumps([adapter.sha, recipe, str(artifacts.resolve())])
    cache = state_dir / "fixture-inputs" / (hashlib.sha256(key.encode()).hexdigest() + ".json")
    try:
        raw = json.loads(cache.read_text())
        if type(raw.get("schema")) is int and raw["schema"] == 1:
            return parse_result(FixtureInputs, raw)
    except (OSError, ValueError, TypeError, AttributeError, AppContractError):
        pass
    answer = adapter.fixture_inputs(recipe, artifacts, timeout=timeout)
    cache.parent.mkdir(parents=True, exist_ok=True)
    # Atomic replacement keeps concurrent readers from seeing a partial answer.
    temporary = cache.with_suffix(f".{uuid.uuid4().hex}.tmp")
    try:
        temporary.write_text(json.dumps(answer.raw) + "\n")
        temporary.replace(cache)
    finally:
        temporary.unlink(missing_ok=True)
    return answer


def differing_contents(fixture_inputs: str, target_inputs: str) -> str:
    return (
        "The summaries match. The inputs' contents differ "
        f"(fixture {fixture_inputs}, target {target_inputs})."
    )


def comparison(fixture, target=None, reason=None, *, manual=False):
    stored = fixture.get("inputs")
    summary = fixture.get("inputs_summary")
    target_inputs = target.inputs if target else None
    target_summary = target.summary if target else None
    match = stored == target_inputs if stored and target_inputs and not manual else None

    def display(digest, description):
        short = digest if len(digest) <= 24 else digest[:23] + "…"
        return short + (f", {description}" if description else "")

    if manual:
        text = "Inputs not compared for captured corpora."
    elif match is True:
        text = f"Inputs match ({display(stored, summary)})."
    elif match is False:
        if summary and summary == target_summary:
            text = differing_contents(stored, target_inputs)
        else:
            text = (
                f"Inputs differ from target: fixture {display(stored, summary)} "
                f"vs target {display(target_inputs, target_summary)}."
            )
    elif target_inputs and not fixture:
        text = f"Target inputs: {display(target_inputs, target_summary)}."
    else:
        text = f"Inputs not compared: {reason or 'fixture inputs evidence unavailable'}."
    return dict(
        fixture_inputs=stored,
        fixture_inputs_summary=summary,
        target_inputs=target_inputs,
        target_inputs_summary=target_summary,
        inputs_match=match,
    ), text
