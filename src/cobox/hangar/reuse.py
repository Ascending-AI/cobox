"""Fixture reuse uses recorded artifacts and target adapter answers."""

from __future__ import annotations

import json
import shlex
from dataclasses import replace
from pathlib import Path

from cobox.core import attempts, shell
from cobox.core.ledger import LedgerError, placement_failed
from cobox.core.models import parse_timestamp
from cobox.fixtures.api import (
    FixtureError,
    binding_for,
    checked_fixture,
    comparison,
    differing_contents,
    fixture_blockers,
    fixture_drift,
    matching,
    resolve_inputs,
    same_stores,
)
from cobox.hangar.app import (
    AdapterUnknown,
    AppContractError,
    UnsupportedCapability,
    read_manifest_at,
)
from cobox.hangar.app.runtime import at_revision, in_checkout

_checked_fixture = checked_fixture


class ReuseBlocked(FixtureError):
    """A deterministic reuse block, reported by the CLI with exit status 3."""

    def __init__(self, result: dict):
        self.result = result
        lines = [
            f"{b['code']}: {b['reason']} ({json.dumps(b['evidence'], sort_keys=True)})"
            for b in result["blockers"]
        ]
        commands = dict.fromkeys(
            alternative["command"]
            for blocker in result["blockers"]
            for alternative in blocker["evidence"].get("alternatives", [])
        )
        lines.extend(commands)
        if result.get("build_command"):
            lines.append(result["build_command"])
        if "expected_duration_seconds" in result:
            lines.append(
                f"Last successful build duration: {result['expected_duration_seconds']} seconds"
            )
        if "expected_cost_usd" in result:
            lines.append(f"Last successful build cost: ${result['expected_cost_usd']}")
        super().__init__("\n".join(lines), evidence=result)


class ReuseDecision(dict):
    """Public envelope plus the placement alternatives from the same snapshot."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.placements: list[dict] = []
        self.attach_blockers: list[dict] = []
        self.build_command: str | None = kwargs.get("build_command")


def _git(source, *args, binary=False):
    result = shell.run(["git", "-C", str(source), *args], timeout=30, binary=binary)
    if result.returncode:
        raise FixtureError(f"could not read revision: git {args[0]}")
    return result.stdout if binary else result.stdout.strip()


def drift_report(
    fixture, revision, source, deployment=None, *, state_dir=None, inputs_comparison=None
):
    return fixture_drift(
        fixture.as_dict(),
        revision,
        source,
        deployment,
        state_dir=state_dir,
        inputs_comparison=inputs_comparison,
    )


@attempts.timed_step
def _placements(
    ledger,
    config,
    revision,
    fixture,
    mode,
    instance,
    source,
    adapter,
    allow_retarget,
    *,
    emit_events,
    refusals=None,
    owner=None,
    binding=None,
):
    from cobox.hangar.retarget import candidate_check, skip_same_revision

    result = []
    candidates = ledger.list_deployments()
    for state in ("ready", "degraded", "paused"):
        for item in candidates:
            if (
                item["legacy"]
                or item["adapter_unknown"]
                or item["protected"]
                or item["kind"] != "cobox"
                or item["state"] != state
                or item["fixture_id"] != fixture.id
                or item["fixture_verification"] != "ok"
                or item["build_mode"] != mode
                or item["revision"] != revision
                or (instance is not None and item["instance"] != instance)
                or (state == "degraded" and not placement_failed(item))
            ):
                if item["state"] == state:
                    with attempts.recording():
                        code = next(
                            code
                            for code, refused in (
                                ("legacy", item["legacy"]),
                                ("adapter_unknown", item["adapter_unknown"]),
                                ("protected", item["protected"]),
                                ("kind", item["kind"] != "cobox"),
                                ("fixture", item["fixture_id"] != fixture.id),
                                ("unverified", item["fixture_verification"] != "ok"),
                                ("build_mode", item["build_mode"] != mode),
                                ("revision", item["revision"] != revision),
                                ("instance", instance is not None and item["instance"] != instance),
                                (
                                    "placement_failed",
                                    state == "degraded" and not placement_failed(item),
                                ),
                            )
                            if refused
                        )
                        attempts.reuse_candidate(
                            item,
                            "resume" if state == "paused" else "share",
                            code,
                            relevant=item["kind"] == "cobox"
                            and item["fixture_id"] == fixture.id
                            and item["build_mode"] == mode
                            and item["revision"] == revision
                            and (instance is None or item["instance"] == instance),
                        )
                continue
            if ledger.fixture_receipt_state(
                fixture.id, item["target_migrations_tree"], item["target_identity"], state
            ) not in {"native", "ok"}:
                attempts.reuse_candidate(item, "share", "unverified_receipt")
                continue
            current = ledger.get_deployment(item["instance"])
            if state == "paused":
                if current.configuration_default is not True:
                    attempts.reuse_candidate(current, "resume", "configuration")
                    continue
                snapshot = ledger.pause_record(current.instance)
                if not snapshot or not snapshot["completed_at"]:
                    attempts.reuse_candidate(current, "resume", "pause_incomplete")
                    continue
            else:
                try:
                    answer = in_checkout(current.checkout_path, config, current.revision).ready(
                        current.instance
                    )
                except AppContractError as error:
                    attempts.reuse_candidate(current, "share", "adapter_unknown")
                    ledger.note_adapter_unknown(
                        current.instance,
                        error,
                        source=None if isinstance(error, AdapterUnknown) else "manifest",
                    )
                    continue
                ledger.record_app_ready(current.instance, answer)
                current = ledger.get_deployment(current.instance)
                if (
                    current.adapter_unknown
                    or answer.configuration_default is not True
                    or answer.state != "ready"
                ):
                    attempts.reuse_candidate(
                        current,
                        "share",
                        "adapter_unknown"
                        if current.adapter_unknown
                        else "configuration"
                        if answer.configuration_default is not True
                        else "not_ready",
                    )
                    continue
            attempts.reuse_candidate(current, "resume" if state == "paused" else "share")
            result.append(
                dict(
                    action="resume" if state == "paused" else "share", deployment=current.as_dict()
                )
            )
    if owner is not None and instance is not None and not result:
        from cobox.hangar.recovery import RecoveryRefused, check

        named = next(
            (
                item
                for item in candidates
                if item["instance"] == instance and item["state"] != "gone"
            ),
            None,
        )
        from cobox.core.supervisor import observe

        if (
            named
            and (named["revision"] or named["checkout_revision"]) == revision
            and observe(ledger, ledger.get_deployment(instance))[0] != "attached"
        ):
            current = ledger.get_deployment(instance)
            try:
                _, answer = check(
                    config,
                    ledger,
                    current,
                    owner=owner,
                    revision=revision,
                    fixture_id=fixture.id,
                    build_mode=mode,
                )
            except (RecoveryRefused, AppContractError) as error:
                raise ReuseBlocked(
                    dict(
                        action="blocked",
                        blockers=[dict(code="recovery_refused", reason=str(error), evidence={})],
                    )
                ) from error
            return [dict(action="recover", deployment=current.as_dict(), recover_check=answer.raw)]
    if allow_retarget and config.classes.is_enabled("build"):
        for item in sorted(
            candidates,
            key=lambda item: (item["last_used_at"] or item["created_at"], item["instance"]),
        ):
            if (
                item["kind"] != "cobox"
                or item["state"] == "gone"
                or (instance is not None and item["instance"] != instance)
                or (instance is None and item["fixture_id"] != fixture.id)
                # Retargeting keeps a deployment's stores; the fixture must be on them.
                or not same_stores(config, item, binding)
            ):
                continue
            if any(placed["deployment"]["instance"] == item["instance"] for placed in result):
                continue
            current = ledger.get_deployment(item["instance"])
            if instance is None and skip_same_revision(
                ledger, current, revision, emit_events=emit_events
            ):
                continue
            refusal = {}
            answer = candidate_check(
                config,
                ledger,
                current,
                revision,
                source,
                fixture_id=fixture.id,
                build_mode=mode,
                adapter=adapter,
                emit_events=emit_events,
                refusal=refusal,
                wait=instance is not None,
            )
            if answer is not None:
                result.append(
                    dict(action="retarget", deployment=current.as_dict(), retarget_check=answer.raw)
                )
            elif refusals is not None:
                refusals[current.instance] = refusal
    return result


@attempts.timed_step
@attempts.reuse_walk
def decide_reuse(
    *,
    registry,
    resolver,
    ledger,
    config,
    source,
    revision,
    recipe=None,
    fixture_id=None,
    instance=None,
    owner=None,
    release=False,
    allow_retarget=True,
    select_deployment=True,
    emit_events=True,
):
    revision = _git(source, "rev-parse", "--verify", "--end-of-options", f"{revision}^{{commit}}")
    manifest = read_manifest_at(source, revision)
    if not manifest.supports("fixtures"):
        next_cmd = shlex.join(
            ["cobox", "deploy", "--rev", revision, "--fork", "--source", str(source)]
        )
        raise UnsupportedCapability(manifest.app, "fixtures", next_cmd)
    # A fixture is reused only on its app's stores: an unbound app is refused here.
    binding = binding_for(config, manifest.app)
    identity = resolver.resolve(revision, source)
    with at_revision(source, revision, config.state_dir, config) as adapter:
        definition = adapter.fixture_recipe(recipe) if recipe else None
        fixtures = (
            registry.ready_for_recipe(recipe, manual_corpus=definition.manual, **matching(binding))
            if recipe
            else []
        )
        if fixture_id:
            try:
                fixtures = [registry.get(fixture_id)]
            except FixtureError:
                if config.fixture_owner_url:
                    raise
                fixtures = []
        selected = fixtures[0] if fixtures else None
        recipe = recipe or (selected.corpus if selected else "")
        result = ReuseDecision(
            action="blocked",
            fixture=selected.as_dict() if selected else None,
            deployment=None,
            fixture_drift=None,
            blockers=[],
        )
        command = (
            shlex.join(
                [
                    "cobox",
                    "fixture",
                    "build",
                    "--recipe",
                    recipe,
                    "--rev",
                    revision,
                    "--source",
                    str(source),
                ]
            )
            if recipe
            else None
        )
        result.build_command = command
        if command:
            result["build_command"] = command
        target_inputs = None
        inputs_reason = None
        inputs_blockers = []
        missing_evidence = []
        manual = bool(definition and definition.manual) or bool(
            fixture_id and selected and selected.provenance == "capture"
        )
        if not manual and recipe:
            try:
                definition = definition or adapter.fixture_recipe(recipe)
                target_inputs = resolve_inputs(
                    adapter,
                    recipe,
                    config.state_dir,
                    timeout=definition.timeouts.get("inputs_s", 600),
                )
            except AppContractError as error:
                inputs_reason = "target fixture inputs unavailable (see blocker)"
                if fixture_id:
                    inputs_reason = "target fixture inputs unavailable"
                if not fixture_id:
                    inputs_blockers.append(
                        dict(
                            code="inputs_unavailable",
                            reason=str(error),
                            evidence={
                                "repro": getattr(error, "repro", None),
                                "stderr_tail": getattr(error, "stderr_tail", ""),
                            },
                        )
                    )

        def with_inputs(candidate):
            if candidate.inputs is not None or manual:
                return candidate
            try:
                if not candidate.artifacts_dir:
                    raise ValueError("fixture has no artifacts directory")
                answer = resolve_inputs(
                    adapter,
                    candidate.corpus,
                    config.state_dir,
                    Path(candidate.artifacts_dir),
                    timeout=definition.timeouts.get("inputs_s", 600),
                )
                registry.record_inputs(candidate, answer)
                return replace(candidate, inputs=answer.inputs, inputs_summary=answer.summary)
            except (AppContractError, ValueError) as error:
                repro = getattr(
                    error,
                    "repro",
                    adapter.repro(
                        ["fixture", "inputs"],
                        [
                            "--recipe",
                            candidate.corpus,
                            "--artifacts",
                            str(Path(candidate.artifacts_dir or "").resolve()),
                        ],
                    ),
                )
                missing_evidence.append(
                    dict(
                        code="evidence_missing",
                        reason=f"fixture {candidate.id} inputs unavailable: {error}",
                        evidence={
                            "fixture_id": candidate.id,
                            "repro": repro,
                            "stderr_tail": getattr(error, "stderr_tail", ""),
                        },
                    )
                )
                return candidate

        newer_differ = []
        newer_unknown = []
        if selected and not manual:
            if fixture_id:
                selected = with_inputs(selected) if target_inputs else selected
                if missing_evidence:
                    inputs_reason = missing_evidence[0]["reason"]
            elif target_inputs:
                candidates = []
                for candidate in fixtures:
                    candidate = with_inputs(candidate)
                    candidates.append(candidate)
                    if candidate.inputs == target_inputs.inputs:
                        break
                if candidates[-1].inputs == target_inputs.inputs:
                    selected = candidates[-1]
                    newer_differ = [
                        candidate.id
                        for candidate in candidates[:-1]
                        if candidate.inputs is not None and candidate.inputs != target_inputs.inputs
                    ]
                    newer_unknown = [
                        candidate.id for candidate in candidates[:-1] if candidate.inputs is None
                    ]
                    fixtures = [selected, *fixtures[len(candidates) :]]
                else:
                    selected = candidates[0]
                    inputs_blockers.extend(missing_evidence)
                    different = next((c for c in candidates if c.inputs is not None), None)
                    if different:
                        fixture_summary = different.inputs_summary
                        if fixture_summary and fixture_summary == target_inputs.summary:
                            reason = differing_contents(different.inputs, target_inputs.inputs)
                        else:
                            reason = (
                                f"fixture inputs ({fixture_summary or different.inputs}) "
                                "differ from target "
                                f"({target_inputs.summary or target_inputs.inputs})"
                            )
                        inputs_blockers.append(
                            dict(
                                code="inputs_changed",
                                reason=reason,
                                evidence=dict(
                                    fixture_id=different.id,
                                    fixture_inputs=different.inputs,
                                    fixture_inputs_summary=fixture_summary,
                                    target_inputs=target_inputs.inputs,
                                    target_inputs_summary=target_inputs.summary,
                                    build_command=command,
                                ),
                            )
                        )
        result["fixture"] = selected.as_dict() if selected else None
        inputs_comparison = comparison(
            selected.as_dict() if selected else {}, target_inputs, inputs_reason, manual=manual
        )
        if inputs_blockers:
            pending = (
                registry.pending(recipe, "build", inputs=target_inputs.inputs, **matching(binding))
                if target_inputs
                else None
            )
            if pending and pending.job_id:
                try:
                    job = ledger.get_job(pending.job_id)
                    if job.state in {"queued", "launching", "running"}:
                        for blocker in inputs_blockers:
                            blocker["reason"] += f"; a build is already running: {job.id}"
                            blocker["evidence"].update(fixture=pending.as_dict(), job=job.as_dict())
                            blocker["evidence"].pop("build_command", None)
                        result.pop("build_command", None)
                except LedgerError:
                    pass
            result["blockers"] = inputs_blockers
            if selected:
                drift = drift_report(
                    selected,
                    revision,
                    source,
                    state_dir=config.state_dir,
                    inputs_comparison=inputs_comparison,
                )
                drift["summary"] = drift["summary"].replace("Reusing ", "Reuse blocked for ", 1)
            else:
                drift = dict(
                    fixture_id=None,
                    fixture_revision=None,
                    fixture_identity=None,
                    fixture_built_at=None,
                    age_days=None,
                    identity_matches=None,
                    commits_behind=None,
                    commits_ahead=None,
                    fixture_is_ancestor=None,
                    ingestion_commits=[],
                    ingestion_commits_total=None,
                    target_revision=revision,
                    target_identity=identity.identity,
                    **inputs_comparison[0],
                    summary=("Reuse blocked. " + inputs_comparison[1]),
                )
            result["fixture_drift"] = drift
            raise ReuseBlocked(result)
        if selected:
            result["fixture_drift"] = drift_report(
                selected,
                revision,
                source,
                state_dir=config.state_dir,
                inputs_comparison=inputs_comparison,
            )
            if newer_differ:
                result["fixture_drift"]["summary"] += (
                    " Selected older matching fixture; newer fixture inputs differ from target: "
                    + ", ".join(newer_differ)
                    + "."
                )
            if newer_unknown:
                result["fixture_drift"]["summary"] += (
                    " Selected older matching fixture; newer fixture inputs unavailable: "
                    + ", ".join(newer_unknown)
                    + "."
                )
            blockers = fixture_blockers(selected, binding=binding, config=config)
            attach_only = {"missing_artifacts", "missing_templates", "missing_volumes"}
            if not any(b["code"] == "missing_artifacts" for b in blockers) and (
                not blockers or all(b["code"] in attach_only for b in blockers)
            ):
                checks, indexes = _checked_fixture(adapter, selected)
                blockers.extend(checks)
            else:
                indexes = []
            result.attach_blockers = blockers.copy()
            # An unknown app answer blocks every rung, including existing deployments.
            if not blockers or all(b["code"] in attach_only for b in blockers):
                refusals = {}
                placements = (
                    _placements(
                        ledger,
                        config,
                        revision,
                        selected,
                        "release" if release else "fastbuild",
                        instance,
                        source,
                        adapter,
                        allow_retarget,
                        emit_events=emit_events,
                        refusals=refusals,
                        owner=owner,
                        binding=binding,
                    )
                    if select_deployment
                    else []
                )
                result.placements = placements
                if placements:
                    result.update(placements[0])
                    blockers = []
                else:
                    result["action"] = "attach"
                    if select_deployment and not config.classes.is_enabled("build"):
                        blockers.append(
                            dict(
                                code="no_deployment_slot",
                                reason="classes.build.enabled=false disables builds",
                                evidence={},
                            )
                        )
                    occupied = (
                        next(
                            (
                                d
                                for d in ledger.list_deployments()
                                if d["instance"] == instance and d["state"] != "gone"
                            ),
                            None,
                        )
                        if select_deployment and instance
                        else None
                    )
                    if occupied and instance in refusals:
                        from cobox.hangar.retarget import refusal_blocker

                        blockers.append(
                            refusal_blocker(
                                ledger,
                                ledger.get_deployment(instance),
                                refusals[instance],
                                owner=owner,
                                revision=revision,
                                source=source,
                                fixture_id=selected.id,
                                release=release,
                                protected=instance in ledger.protected_instances(config.protected),
                            )
                        )
                    elif occupied:
                        blockers.append(
                            dict(
                                code="pinned" if occupied["pinned"] else "no_deployment_slot",
                                reason=(
                                    f"deployment {instance!r} is pinned; cannot retarget"
                                    if occupied["pinned"]
                                    else "requested instance is occupied and cannot be reused"
                                ),
                                evidence={"instance": instance},
                            )
                        )
                if indexes:
                    result["fixture_drift"]["summary"] += (
                        " Attach will add Qdrant payload indexes: " + ", ".join(indexes) + "."
                    )
            result["blockers"] = blockers
            if not blockers:
                result.pop("build_command", None)
                return result
            # Offer older compatible fixtures without changing the selected corpus.
            alternatives = []
            for older in fixtures[1:]:
                if target_inputs and not fixture_id and not manual:
                    older = with_inputs(older)
                    if older.inputs != target_inputs.inputs:
                        continue
                if (
                    not fixture_blockers(older, binding=binding, config=config)
                    and not _checked_fixture(adapter, older)[0]
                ):
                    alternatives.append(
                        dict(
                            fixture_id=older.id,
                            built_at=older.ready_at or older.created_at,
                            revision=older.source_rev,
                            command=shlex.join(
                                [
                                    "cobox",
                                    "deploy",
                                    "--rev",
                                    revision,
                                    "--fork",
                                    "--source",
                                    str(source),
                                    "--fixture",
                                    older.id,
                                    *(["--instance", instance] if instance else []),
                                    *(["--release"] if release else []),
                                ]
                            ),
                        )
                    )
            for blocker in blockers:
                blocker["evidence"].setdefault("alternatives", []).extend(alternatives)
        else:
            reason = (
                f"no ready fixture exists for recipe {recipe}"
                if not fixture_id
                else f"fixture {fixture_id!r} does not exist"
            )
            evidence = {"recipe": recipe, "fixture_id": fixture_id}
            for provenance in ("build", "capture"):
                pending = (
                    registry.pending(
                        recipe,
                        provenance,
                        inputs=target_inputs.inputs
                        if target_inputs and provenance == "build"
                        else None,
                    )
                    if recipe
                    else None
                )
                if pending and pending.job_id:
                    try:
                        job = ledger.get_job(pending.job_id)
                    except LedgerError:
                        continue
                    if job.state in {"queued", "launching", "running"}:
                        reason += f"; a build is already running: {job.id}"
                        evidence.update(fixture=pending.as_dict(), job=job.as_dict())
                        result.pop("build_command", None)
            result["blockers"] = [dict(code="no_ready_fixture", reason=reason, evidence=evidence)]
            identity_note = (
                " Ingestion identity unavailable: "
                + identity.identity.removeprefix("unknown:")
                + "."
                if identity.identity.startswith("unknown:")
                else ""
            )
            result["fixture_drift"] = dict(
                fixture_id=None,
                fixture_revision=None,
                fixture_identity=None,
                fixture_built_at=None,
                age_days=None,
                target_revision=revision,
                target_identity=identity.identity,
                identity_matches=None,
                commits_behind=None,
                commits_ahead=None,
                fixture_is_ancestor=None,
                ingestion_commits=[],
                ingestion_commits_total=None,
                **inputs_comparison[0],
                summary=f"Reuse blocked: {reason}. " + inputs_comparison[1] + identity_note,
            )
        result["action"] = "blocked"
        result["fixture_drift"]["summary"] = result["fixture_drift"]["summary"].replace(
            "Reusing ", "Reuse blocked for ", 1
        )
        previous = registry.latest_successful(recipe) if recipe else None
        if previous and previous.job_id:
            try:
                job = ledger.get_job(previous.job_id)
                if job.state == "succeeded" and job.started_at and job.finished_at:
                    result["expected_duration_seconds"] = (
                        parse_timestamp(job.finished_at) - parse_timestamp(job.started_at)
                    ).total_seconds()
            except LedgerError:
                pass
        raise ReuseBlocked(result)
