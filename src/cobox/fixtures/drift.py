"""Read fixture provenance on stdin and report drift using Git and adapter inputs.

Shared by cobox and the eval harness. No services or registry writes are needed.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path

from cobox.core.config import configured_state_dir
from cobox.fixtures.arguments import drift_parser
from cobox.fixtures.identity import IdentityResolver, comparable, unavailable_summary
from cobox.fixtures.inputs import comparison, resolve_inputs
from cobox.hangar.app import AppContractError
from cobox.hangar.app.runtime import at_revision

COMMIT_LIMIT = 20


def command(argv: list[str]) -> str:
    result = subprocess.run(argv, capture_output=True, text=True, check=False, timeout=30)
    if result.returncode:
        # Git errors can contain remote URLs. Report the operation, not its output.
        raise ValueError(f"could not read fixture drift with {argv[0]}")
    return result.stdout.strip()


def fixture_drift(
    fixture: dict,
    revision: str,
    repo: Path,
    deployment: str | None = None,
    *,
    state_dir: Path | None = None,
    inputs_comparison: tuple[dict, str] | None = None,
) -> dict:
    git = ["git", "-C", str(repo)]
    target = revision
    identity = None
    source = fixture.get("source_rev")
    behind = None
    ahead = None
    ancestor = None
    commits = []
    count = None
    resolved = False
    span = None
    unavailable = None
    # Old packages and shallow checkouts may lack Git evidence, and checkouts
    # without adapter input evidence. Missing drift
    # evidence cannot turn ingestion provenance into a reuse gate.
    try:
        target = command([*git, "rev-parse", "--verify", f"{revision}^{{commit}}"])
        resolved = True
        if source:
            source = command([*git, "rev-parse", "--verify", f"{source}^{{commit}}"])
            span = f"{source}..{target}"
            behind = int(command([*git, "rev-list", "--count", span]))
            ahead = int(command([*git, "rev-list", "--count", f"{target}..{source}"]))
            ancestor = ahead == 0
    except (ValueError, OSError, subprocess.SubprocessError):
        pass
    if resolved:
        try:
            answer = IdentityResolver(state_dir).resolve(target, repo.resolve())
            identity, paths = answer.identity, answer.paths
            unavailable = unavailable_summary(identity)
            if span and behind is not None and comparable(identity):
                count = int(command([*git, "rev-list", "--count", span, "--", *paths]))
                log = command(
                    [*git, "log", f"-n{COMMIT_LIMIT}", "--format=%H%x09%s", span, "--", *paths]
                )
                commits = [
                    dict(zip(("sha", "subject"), line.split("\t", 1), strict=True))
                    for line in log.splitlines()
                ]
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            unavailable = (
                "ingestion history unavailable: "
                if identity and comparable(identity)
                else "ingestion identity unavailable: "
            ) + str(error)[:300]
    built = fixture.get("ready_at") or fixture.get("created_at")
    age = None
    if built:
        with suppress(TypeError, ValueError):
            age = max(
                0,
                (
                    datetime.now(UTC) - datetime.fromisoformat(built.replace("Z", "+00:00"))
                ).total_seconds()
                / 86400,
            )
    action = f"Reusing deployment {deployment} with" if deployment else "Reusing"
    days = int(age) if age is not None else None
    age_text = (
        f"built {days} {'day' if days == 1 else 'days'} ago"
        if days is not None
        else "build time unknown"
    )
    legacy = fixture.get("identity") is not None and not comparable(str(fixture["identity"]))
    both_legacy = (
        legacy and identity == "legacy" and not str(fixture["identity"]).startswith("unknown:")
    )
    history = (
        f"{count} ingestion-path commits since"
        if count is not None
        else unavailable or "ingestion history unavailable: Git evidence could not be read"
    )
    if both_legacy:
        history = (
            "legacy fixture and target ingestion identities "
            "(target revision predates the ingestion target), not comparable"
        )
    if count == 1:
        history = "1 ingestion-path commit since"
    if commits:
        history += f": {commits[0]['sha'][:8]} {commits[0]['subject']}"
    if ancestor is False:
        history = (
            f"fixture is not an ancestor of target "
            f"({behind} {'commit' if behind == 1 else 'commits'} behind, "
            f"{ahead} {'commit' if ahead == 1 else 'commits'} ahead); {history}"
        )
    identity_comparison = ""
    if legacy and not both_legacy:
        identity_comparison = "; " + (
            unavailable_summary(fixture["identity"]) or "legacy ingestion identity, not comparable"
        )
    if inputs_comparison is None:
        inputs_answer = None
        inputs_reason = None
        manual = fixture.get("provenance") == "capture"
        if not manual:
            try:
                recipe = fixture.get("corpus") or fixture.get("recipe")
                if not isinstance(recipe, str) or not recipe:
                    raise ValueError("fixture recipe unavailable")
                with at_revision(repo, target, state_dir or configured_state_dir()) as adapter:
                    definition = adapter.fixture_recipe(recipe)
                    manual = definition.manual
                    if not manual:
                        inputs_answer = resolve_inputs(
                            adapter,
                            recipe,
                            state_dir or configured_state_dir(),
                            timeout=definition.timeouts.get("inputs_s", 600),
                        )
                        if fixture.get("inputs") is None and fixture.get("artifacts_dir"):
                            stored = resolve_inputs(
                                adapter,
                                recipe,
                                state_dir or configured_state_dir(),
                                Path(fixture["artifacts_dir"]),
                                timeout=definition.timeouts.get("inputs_s", 600),
                            )
                            fixture = {
                                **fixture,
                                "inputs": stored.inputs,
                                "inputs_summary": stored.summary,
                            }
            except (AppContractError, ValueError, OSError) as error:
                inputs_reason = str(error)
        inputs_comparison = comparison(fixture, inputs_answer, inputs_reason, manual=manual)
    inputs_fields, inputs_text = inputs_comparison
    volume_warnings: list[str] = []
    copy_volumes: list[str] = []
    volume_backends: dict[str, str] = {}
    volumes_meta = fixture.get("volumes")
    if not isinstance(volumes_meta, dict) and fixture.get("artifacts_dir"):
        with suppress(OSError, ValueError):
            receipt = json.loads((Path(fixture["artifacts_dir"]) / "receipt.json").read_text())
            if isinstance(receipt.get("volumes"), dict):
                volumes_meta = receipt["volumes"]
    if isinstance(volumes_meta, dict):
        for vol_name, vol_info in sorted(volumes_meta.items()):
            if not isinstance(vol_info, dict):
                continue
            backend = vol_info.get("backend") or vol_info.get("driver")
            if isinstance(backend, str) and backend:
                volume_backends[vol_name] = backend
            if backend == "copy":
                copy_volumes.append(vol_name)
                if isinstance(vol_info.get("warning"), str) and vol_info["warning"]:
                    volume_warnings.append(vol_info["warning"])
    storage_suffix = ""
    if copy_volumes:
        names = ", ".join(copy_volumes)
        storage_suffix = (
            f" Warning: volume(s) {names} use non-CoW copy backend (not CoW); "
            "run `cobox init --cow-image` for Btrfs CoW."
        )
    result = {
        **inputs_fields,
        "fixture_id": fixture["id"],
        "fixture_revision": source,
        "fixture_identity": fixture.get("identity"),
        "fixture_built_at": built,
        "age_days": round(age, 2) if age is not None else None,
        "target_revision": target,
        "target_identity": identity,
        "identity_matches": (fixture["identity"] == identity)
        if not legacy
        and fixture.get("identity") is not None
        and identity is not None
        and comparable(identity)
        else None,
        "commits_behind": behind,
        "commits_ahead": ahead,
        "fixture_is_ancestor": ancestor,
        "ingestion_commits": commits,
        "ingestion_commits_total": count,
        "summary": (
            f"{action} fixture {fixture['id']} ({age_text}){identity_comparison}; "
            f"{history}. {inputs_text}{storage_suffix}"
        ),
    }
    if volume_backends:
        result["volume_backends"] = volume_backends
    if volume_warnings or copy_volumes:
        result["storage_warnings"] = volume_warnings or [storage_suffix.strip()]
    return result


def for_deployment(drift: dict, instance: str, *, action: str) -> dict:
    """Name the deployment execution actually selected, including fallbacks."""
    result = dict(drift)
    summary = result["summary"]
    if summary.startswith("Reusing deployment "):
        summary = "Reusing fixture " + summary.split(" with fixture ", 1)[1]
    if summary.startswith("Reusing fixture "):
        fixture, details = summary.removeprefix("Reusing fixture ").split(" (", 1)
        if action == "attach":
            summary = f"Attaching fixture {fixture} to new deployment {instance} ({details}"
        else:
            summary = f"Reusing deployment {instance} with fixture {fixture} ({details}"
    result["summary"] = summary
    return result


def parser(*, add_help: bool = True) -> argparse.ArgumentParser:
    return drift_parser(add_help=add_help, description=__doc__)


def main(args: argparse.Namespace | None = None) -> int:
    args = args if args is not None else parser().parse_args()
    from cobox.core.version import cli_prog
    from cobox.hangar.app import AppContractError
    from cobox.hangar.app.manifest import refusal

    try:
        print(
            json.dumps(
                fixture_drift(json.load(sys.stdin), args.revision, args.repo, args.deployment)
            )
        )
        return 0
    except AppContractError as error:
        print(json.dumps(refusal(error)))
        print(f"{cli_prog()}: {error}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
