"""Admitted retargeting of one idle cobox fork, also callable without a daemon upgrade."""

from __future__ import annotations

import fcntl
import json
import os
import shlex
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

from cobox.core import attempts, infra, ownership, shell, units
from cobox.core.config import CachedConfigProvider, Config, load_config
from cobox.core.db import Database
from cobox.core.kubernetes import pin_kubeconfig
from cobox.core.ledger import Ledger, LedgerError, retarget_state_allowed, retarget_unknown_allowed
from cobox.core.models import (
    CALLER_CHECKOUT_RETARGET_REASON,
    DEFAULT_LEASE_TTL,
    Deployment,
    Job,
    fresh_deploy_command,
    parse_duration,
    retarget_recovery_advice,
    utc_now,
)
from cobox.fixtures.api import (
    FixtureRegistry,
    qdrant_added_payload_indexes,
    read_qdrant_manifest,
)
from cobox.hangar import qdrant_memory
from cobox.hangar.app import AdapterUnknown, AppContractError, read_manifest, read_manifest_at
from cobox.hangar.app.runtime import at_revision, check_port_extension, in_checkout, require_managed
from cobox.hangar.discovery import Discovery


class RetargetRefused(RuntimeError):
    """A precondition failed before the checkout changed; try another candidate."""


def skip_same_revision(ledger, deployment, revision, *, emit_events=True):
    if deployment.revision != revision:
        return False
    attempts.reuse_candidate(deployment, "retarget", "same_revision", relevant=False)
    if emit_events:
        ledger.append_event(
            "deployment.retarget_decision",
            deployment.instance,
            json.dumps(
                dict(
                    stage="candidate",
                    outcome="skipped",
                    code="same_revision",
                    reason="already at the target revision; only sharing can reuse it",
                    target_revision=revision,
                    previous_revision=deployment.revision,
                    fixture_id=deployment.fixture_id,
                )
            ),
        )
    return True


@contextmanager
def _direct_retarget_lock(config: Config, instance: str, *, blocking: bool = True):
    """Keep reconciliation from restoring a live caller-admitted library claim."""
    config.state_dir.mkdir(parents=True, exist_ok=True)
    with (config.state_dir / f"retarget-{instance}.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def _application_check(adapter, deployment, *, wait=True):
    """Use the admitted job's quiet wait wherever a bounded check is requested."""
    return adapter.retarget_check(
        deployment.instance,
        Path(deployment.checkout_path),
        namespace=deployment.namespace,
        databases=deployment.databases,
        wait=300 if wait else 0,
    )


@attempts.timed_step
def _require_app_stores(config, deployment, revision, source, fixture_id, build_mode):
    target_app = read_manifest_at(source, revision).app
    if deployment.app and deployment.app != target_app:
        raise RetargetRefused(f"deployment runs app {deployment.app}, not {target_app}")
    try:
        bound = infra.store_names(infra.app_entry(config, target_app))
    except infra.UnboundApp as error:
        raise RetargetRefused(str(error)) from error
    recorded = {
        kind: infra.canonical_store(config, deployment, kind) for kind in ("postgres", "qdrant")
    }
    wanted = {kind: infra.canonical_store(config, bound, kind) for kind in recorded}
    moved = [
        f"{kind} {recorded[kind]} -> {wanted[kind]}"
        for kind in recorded
        if recorded[kind] != wanted[kind]
    ]
    if moved:
        command = fresh_deploy_command(
            revision, source, fixture_id, release=build_mode == "release"
        )
        raise RetargetRefused(
            f"app {target_app} is bound to other stores than the deployment records "
            f"({', '.join(moved)}); next: {command}"
        )


def candidate_check(
    config,
    ledger,
    deployment,
    revision,
    source,
    *,
    fixture_id=None,
    build_mode=None,
    adapter=None,
    emit_events=True,
    wait=False,
    refusal=None,
):
    allowed = False
    code = "legacy"
    stage_outcome = "skipped"
    reason = "candidate check did not complete"
    evidence = dict(
        target_revision=revision,
        previous_revision=deployment.revision,
        checkout=deployment.checkout_path,
        stage="candidate",
        fixture_id=fixture_id,
    )
    try:
        require_managed(deployment)
        code = "unsupported_capability"
        current_manifest = read_manifest(Path(deployment.checkout_path))
        if not current_manifest.supports("retarget"):
            command = fresh_deploy_command(
                revision, source, fixture_id, release=build_mode == "release"
            )
            raise RetargetRefused(
                f"app {current_manifest.app!r} does not declare the 'retarget' capability; "
                f"next: {command}"
            )
        code = "pinned"
        if deployment.pinned:
            raise RetargetRefused("deployment is pinned")
        code = "protected"
        if deployment.protected or deployment.instance in ledger.protected_instances(
            config.protected
        ):
            raise RetargetRefused("deployment is protected")
        code = "caller_checkout"
        if deployment.kind == "cobox" and not deployment.fork_created:
            raise RetargetRefused(CALLER_CHECKOUT_RETARGET_REASON)
        code = "unstamped"
        if not deployment.uid:
            raise RetargetRefused(f"unstamped; run cobox adopt {deployment.instance}")
        code = "stores"
        if config.apps:
            # Retargeting keeps the deployment's recorded stores, which must be its app's.
            _require_app_stores(config, deployment, revision, source, fixture_id, build_mode)
        code = "not_attached"
        from cobox.core.supervisor import observe
        from cobox.hangar.recovery import deploy_command

        attachment, attachment_reason = observe(ledger, deployment)
        if attachment != "attached":
            health = "unknown"
            if attachment == "detached":
                try:
                    answer = in_checkout(
                        deployment.checkout_path, config, deployment.revision
                    ).ready(deployment.instance)
                    ledger.record_app_ready(deployment.instance, answer)
                    health = answer.state
                except AppContractError as error:
                    ledger.note_adapter_unknown(deployment.instance, error)
            evidence["readiness_state"] = health
            remedy = (
                deploy_command(deployment)
                if health in {"starting", "degraded"}
                else fresh_deploy_command(
                    revision, source, fixture_id, release=build_mode == "release"
                )
            )
            raise RetargetRefused(
                f"supervisor is {attachment}: {attachment_reason}; next: {remedy}"
            )
        if deployment.kind != "cobox" or not deployment.fork_created or not deployment.unit_name:
            raise RetargetRefused("requires an attached cobox fork with a supervisor unit")
        code = "adapter_unknown"
        if not retarget_unknown_allowed(deployment.as_dict()):
            raise RetargetRefused(
                "deployment adapter state is unknown; "
                f"inspect with cobox show {deployment.instance}"
            )
        code = "state"
        if not retarget_state_allowed(deployment.as_dict()):
            evidence["state"] = deployment.state
            raise RetargetRefused(
                "deployment must be ready or degraded without a failed destroy"
                + (
                    f"; resume it with cobox resume {deployment.instance} to use it at its "
                    "current revision; to change revision, deploy a fresh instance"
                    if deployment.state == "paused"
                    else ""
                )
            )
        code = "active"
        idle = {
            item["instance"]
            for item in ledger.idle_deployments(
                now=utc_now(), protected=config.protected, include_retarget_recovery=True
            )
        }
        if deployment.instance not in idle:
            evidence["active_leases"] = [
                lease["id"]
                for lease in ledger.list_leases()
                if lease["deployment_instance"] == deployment.instance
                and lease["status"] == "active"
            ]
            evidence["work_jobs"] = [
                job.id
                for job in ledger.list_jobs()
                if job.deployment_instance == deployment.instance
                and job.state in {"queued", "launching", "running"}
                and not (
                    job.detach
                    and job.slot_released_at is not None
                    and job.unit_name == deployment.unit_name
                )
            ]
            raise RetargetRefused("deployment is active")
        code = "fixture"
        if deployment.fixture_id != fixture_id:
            raise RetargetRefused("deployment holds a different fixture")
        code = "build_mode"
        if deployment.build_mode != build_mode:
            raise RetargetRefused("deployment build mode differs from the requested mode")
        code = "ownership"
        ownership.preflight(config, deployment, "retarget", ledger=ledger)
        code = "checkout_or_migrations"
        checkout = Path(deployment.checkout_path)
        head = shell.run(["git", "-C", str(checkout), "rev-parse", "HEAD"], timeout=30)
        status = shell.run(["git", "-C", str(checkout), "status", "--porcelain"], timeout=30)
        if head.returncode or status.returncode or status.stdout.strip():
            raise RetargetRefused("cobox checkout is dirty or unreadable")
        code = "checkout_moved"
        if (
            head.stdout.strip() != deployment.revision
            or deployment.checkout_revision != deployment.revision
        ):
            raise RetargetRefused("checkout and running revision must match the recorded revision")
        code = "adapter_check"
        stage_outcome = "refused"
        if adapter is None:
            with at_revision(source, revision, config.state_dir, config) as target:
                if not target.manifest.supports("retarget"):
                    code = "unsupported_capability"
                    command = fresh_deploy_command(
                        revision, source, fixture_id, release=build_mode == "release"
                    )
                    raise RetargetRefused(
                        f"app {target.manifest.app!r} does not declare the 'retarget' capability; "
                        f"next: {command}"
                    )
                answer = _application_check(target, deployment, wait=wait)
        else:
            if not adapter.manifest.supports("retarget"):
                code = "unsupported_capability"
                command = fresh_deploy_command(
                    revision, source, fixture_id, release=build_mode == "release"
                )
                raise RetargetRefused(
                    f"app {adapter.manifest.app!r} does not declare the 'retarget' capability; "
                    f"next: {command}"
                )
            answer = _application_check(adapter, deployment, wait=wait)
        evidence.update(answer.evidence)
        if not answer.allowed:
            raise RetargetRefused(answer.reason or "adapter refused retarget")
        if answer.expected_configuration_fingerprint is None:
            raise RetargetRefused("retarget check lacks expected configuration fingerprint")
        if fixture_id and answer.qdrant:
            fixture = FixtureRegistry(ledger.database).get(fixture_id)
            manifest = read_qdrant_manifest(Path(fixture.artifacts_dir), fixture_id)
            specs = {entry["family"]: entry["spec"] for entry in answer.qdrant["collections"]}
            for entry in manifest["collections"]:
                if entry["family"] not in specs:
                    code = "fixture_collections"
                    stage_outcome = "skipped"
                    raise RetargetRefused("target drops a fixture collection family")
                if qdrant_added_payload_indexes(entry, specs[entry["family"]]):
                    code = "payload_indexes"
                    stage_outcome = "skipped"
                    raise RetargetRefused("payload index additions require attaching the fixture")
        allowed = True
        reason = answer.reason
        return answer
    except Exception as error:
        reason = str(error) or type(error).__name__
        return None
    finally:
        with attempts.recording():
            contention_cause = None
            if not allowed and code == "active":
                has_leases = bool(evidence.get("active_leases"))
                has_jobs = bool(evidence.get("work_jobs"))
                contention_cause = (
                    "active_lease_and_work_job"
                    if has_leases and has_jobs
                    else "active_lease"
                    if has_leases
                    else "work_job"
                    if has_jobs
                    else "active_deployment"
                )
            attempts.reuse_candidate(
                deployment,
                "retarget",
                None if allowed else code,
                relevant=deployment.fixture_id == fixture_id
                and deployment.build_mode == build_mode
                and deployment.app == read_manifest_at(source, revision).app,
                contention_cause=contention_cause,
            )
        if refusal is not None and not allowed:
            refusal.update(code=code, reason=reason, evidence=evidence)
        if emit_events:
            ledger.append_event(
                "deployment.retarget_decision",
                deployment.instance,
                json.dumps(
                    {
                        **evidence,
                        "outcome": "allowed" if allowed else stage_outcome,
                        "code": None if allowed else code,
                        "reason": reason,
                    }
                ),
            )


def refusal_blocker(
    ledger, deployment, refusal, *, owner, revision, source, fixture_id, release, protected=False
):
    from cobox.hangar.recovery import can_suggest_destroy, deploy_command

    instance = deployment.instance
    alternatives = [
        dict(command=fresh_deploy_command(revision, source, fixture_id, release=release)),
        dict(command=shlex.join(["cobox", "show", instance])),
    ]
    if refusal["code"] == "not_attached" and refusal["evidence"].get("readiness_state") in {
        "starting",
        "degraded",
    }:
        alternatives.insert(0, dict(command=deploy_command(deployment)))
    if (
        not protected
        and refusal["code"] not in {"checkout_or_migrations", "checkout_moved"}
        and can_suggest_destroy(ledger, deployment, owner)
    ):
        alternatives.append(dict(command=shlex.join(["cobox", "destroy", instance])))
    return dict(
        code=refusal["code"],
        reason=f"deployment {instance!r} cannot be retargeted: "
        f"{refusal['code']}: {refusal['reason']}",
        evidence={**refusal["evidence"], "instance": instance, "alternatives": alternatives},
    )


@attempts.timed_step
def check_preconditions(provisioner, deployment, revision, source, *, wait=False):
    answer = candidate_check(
        provisioner.config,
        provisioner.ledger,
        deployment,
        revision,
        source,
        fixture_id=deployment.fixture_id,
        build_mode=deployment.build_mode,
        wait=wait,
    )
    if answer is None:
        raise RetargetRefused("retarget candidate refused; see retarget_decision")
    return {
        **answer.raw,
        "expected_configuration_fingerprint": answer.expected_configuration_fingerprint,
    }


def _selection_matches(current: Deployment, decision: dict | None) -> bool:
    if not decision or not decision.get("deployment"):
        return True
    if decision.get("fixture") and current.fixture_id != decision["fixture"]["id"]:
        return False
    chosen = decision["deployment"]
    return all(
        getattr(current, field) == chosen[field]
        for field in (
            "revision",
            "checkout_revision",
            "checkout_path",
            "fixture_id",
            "configuration_fingerprint",
            "build_mode",
            "owner",
            "unit_name",
            "supervisor_port",
        )
    )


@attempts.timed_step
def schedule_retarget(
    provisioner,
    instance: str,
    *,
    revision: str,
    source: Path,
    owner: str,
    ttl: str = DEFAULT_LEASE_TTL,
    dry_run: bool = False,
    wait: bool = True,
    decision: dict | None = None,
    named: bool = False,
) -> dict | None:
    """Queue one build and wait for its verified result. None means a safe refusal.

    This uses the existing daemon's generic job admission and this checkout's worker code.
    Rollout failures raise ProvisionError and keep the deployment unavailable for sharing.
    """
    from cobox.core.daemon_leases import require_accepted
    from cobox.hangar.provision import ProvisionError

    if not dry_run:
        require_accepted(provisioner.config, ledger=provisioner.ledger)
    parse_duration(ttl)
    source = source.resolve()
    revision = provisioner._checked(
        ["git", "-C", str(source), "rev-parse", f"{revision}^{{commit}}"]
    )
    read_manifest_at(source, revision)
    try:
        current = provisioner.ledger.get_deployment(instance)
    except LedgerError:
        return None
    if decision is None and current.fixture_id:
        decision = provisioner.fixture_reuse_decision(
            fixture_id=current.fixture_id,
            revision=revision,
            source=source,
            instance=instance,
            release=current.build_mode == "release",
            owner=owner,
        )
    if dry_run:
        if decision is None:
            raise ValueError("retarget dry-run requires a fixture")
        return decision | {"dry_run": True}
    if not _selection_matches(current, decision):
        provisioner.ledger.append_event(
            "deployment.retarget_decision",
            instance,
            json.dumps(
                {
                    "outcome": "refused",
                    "reason": "selected deployment changed",
                    "target_revision": revision,
                }
            ),
        )
        return None
    configuration = (decision or {}).get("retarget_check")
    if configuration is None:
        try:
            configuration = check_preconditions(provisioner, current, revision, source, wait=named)
        except RetargetRefused:
            return None
    job_id = uuid.uuid4().hex
    unit = units.unit_name(provisioner.config, "retarget", job_id)
    lease_id = uuid.uuid4().hex
    payload = dict(
        instance=instance,
        revision=revision,
        source=str(source),
        owner=owner,
        unit=unit,
        lease_id=lease_id,
        previous_unit=current.deploy_unit_name,
        previous_state=current.state,
        previous_notes=current.notes,
        state_dir=str(provisioner.config.state_dir),
        protected=provisioner.config.protected,
        expected_configuration=configuration["expected_configuration_fingerprint"],
        previous_revision=current.revision,
        fixture_drift=decision["fixture_drift"] if decision else None,
        readiness_timeout=provisioner.readiness_timeout,
        poll_interval=provisioner.poll_interval,
    )
    # The worker runs through the same installed cobox package as the daemon.
    environment = dict(os.environ)
    try:
        job = provisioner.job_submitter(
            provisioner.ledger,
            provisioner.config,
            job_class="build",
            attempt_role="worker",
            owner=owner,
            argv=[sys.executable, "-P", "-m", "cobox.retarget", json.dumps(payload)],
            cwd=str(source),
            env=environment,
            deployment_instance=instance,
            unit_name=unit,
            job_id=job_id,
            retarget=dict(
                expected=current,
                ttl=ttl,
                lease_id=lease_id,
                protected=instance
                in provisioner.ledger.protected_instances(provisioner.config.protected),
                named=named,
            ),
        )
    except LedgerError:
        return None
    with attempts.recording():
        attempts.update_work(provisioner.ledger.database, rebuild_job_id=job.id)
    lease = provisioner.ledger.get_lease(lease_id)
    if not wait:
        return {
            "action": "retarget",
            "deployment": provisioner.ledger.get_deployment(instance).as_dict(),
            "lease": lease.as_dict(),
            "job": job.as_dict(),
            "fixture_drift": decision["fixture_drift"] if decision else None,
            "target_revision": revision,
            "retarget_check": configuration,
        }
    # Admission may wait indefinitely; the worker bounds rollout after it starts.
    while True:
        job = provisioner.ledger.get_job(job.id)
        if job.state in {"succeeded", "failed", "cancelled"}:
            deployment = provisioner.ledger.get_deployment(instance)
            if (
                job.state == "succeeded"
                and deployment.state == "ready"
                and deployment.revision == revision
            ):
                return {
                    "deployment": deployment.as_dict(),
                    "lease": provisioner.ledger.get_lease(lease.id).as_dict(),
                    "fixture_drift": decision["fixture_drift"] if decision else None,
                    "target_revision": revision,
                    "retarget_check": configuration,
                }
            cleanup_terminal_job(provisioner, job)
            if job.exit_code == 3:
                return None
            raise ProvisionError(
                f"retarget {instance} failed: {job.error or deployment.notes}; "
                f"logs: cobox job logs {job.id}"
            )
        if provisioner.sleep is time.sleep:
            from cobox.core import wake

            with wake.TopicWaiter(provisioner.config.state_dir, "worker") as waiter:
                if provisioner.ledger.get_job(job.id).state not in {
                    "succeeded",
                    "failed",
                    "cancelled",
                }:
                    waiter.wait(provisioner.poll_interval)
        else:
            provisioner.sleep(provisioner.poll_interval)


def cleanup_terminal_job(provisioner, job: Job) -> None:
    """Restore an unused claim and release failed retargets without a waiting client."""
    if job.state not in {"succeeded", "failed", "cancelled"}:
        return
    try:
        argv = json.loads(job.argv)
        if len(argv) == 5 and argv[1] == "-P":
            argv = [argv[0], *argv[2:]]
        if (
            len(argv) != 4
            or argv[1] != "-m"
            or argv[2]
            not in {
                "cobox.retarget",
                "cobox.hangar.retarget",
            }
        ):
            return
        payload = json.loads(argv[-1])
        if payload["unit"] != job.unit_name or payload["instance"] != job.deployment_instance:
            return
        if "previous_unit" not in payload:
            return
        deployment = provisioner.ledger.get_deployment(payload["instance"])
        lease = provisioner.ledger.get_lease(payload["lease_id"])
        if lease.deployment_instance != payload["instance"]:
            return
    except (ValueError, KeyError, TypeError, LedgerError):
        return
    if deployment.legacy or deployment.protected:
        return
    if job.state == "succeeded" and not (
        deployment.state == "stopping" and deployment.deploy_unit_name == payload["unit"]
    ):
        # A succeeded retarget handed the lease to its client. Only an unfinished claim by
        # this job's own unit is left to restore; later state belongs to someone else.
        return
    with _direct_retarget_lock(provisioner.config, deployment.instance, blocking=False) as acquired:
        if not acquired:
            return
        try:
            if Discovery._unit_running(payload["unit"]):
                return
        except (OSError, RuntimeError, subprocess.SubprocessError):
            return
        _recover_interrupted(provisioner, payload, reason=job.error or "retarget worker stopped")
    provisioner.ledger.release_lease(lease.id)


def reconcile_terminal_jobs(config: Config, ledger: Ledger) -> None:
    """Recover terminal retarget claims persisted before daemon restart."""
    from cobox.hangar.provision import Provisioner

    with ledger.database.transaction() as connection:
        ids = connection.execute(
            "SELECT job.id FROM job JOIN deployment "
            "ON job.deployment_instance=deployment.instance "
            "AND job.unit_name=deployment.deploy_unit_name "
            "WHERE job.state IN ('succeeded', 'failed', 'cancelled') "
            "AND deployment.state='stopping' AND deployment.app_contract=1"
        ).fetchall()
    if ids:
        provisioner = Provisioner(config, ledger, Discovery(config))
        for row in ids:
            cleanup_terminal_job(provisioner, ledger.get_job(row[0]))


def reconcile_retarget_claims(config: Config, ledger: Ledger, *, startup: bool = False) -> None:
    """Restore abandoned reservations without touching an admitted retarget worker."""
    from cobox.hangar.provision import Provisioner

    reconcile_terminal_jobs(config, ledger)
    provisioner = Provisioner(config, ledger, Discovery(config))
    with ledger.database.transaction() as connection:
        claims = connection.execute(
            "SELECT d.instance, d.deploy_unit_name, j.id AS job_id, j.state AS job_state "
            "FROM deployment d LEFT JOIN job j ON j.deployment_instance=d.instance "
            "AND j.unit_name=d.deploy_unit_name "
            "WHERE d.app_contract=1 AND d.state='stopping' "
            "AND d.notes='retarget requested' "
            "AND (j.id IS NULL OR (? AND j.state='queued'))",
            (startup,),
        ).fetchall()
    for claim in claims:
        with _direct_retarget_lock(config, claim["instance"], blocking=False) as acquired:
            if not acquired:
                continue
            unit = claim["deploy_unit_name"]
            if Discovery._unit_running(unit):
                continue
            with ledger.database.transaction() as connection:
                events = connection.execute(
                    "SELECT message FROM event WHERE kind='deployment.retarget_claim' "
                    "AND subject=? ORDER BY id DESC",
                    (claim["instance"],),
                ).fetchall()
                payload = None
                for event in events:
                    evidence = json.loads(event[0])
                    if evidence.get("outcome") != "accepted":
                        continue
                    if evidence.get("unit", unit) != unit:
                        continue
                    # Claims without a job can predate the recovery evidence fields.
                    if evidence.get("lease_id"):
                        lease = connection.execute(
                            "SELECT id FROM lease WHERE id=? AND deployment_instance=?",
                            (evidence["lease_id"], claim["instance"]),
                        ).fetchone()
                    else:
                        lease = connection.execute(
                            "SELECT id FROM lease WHERE deployment_instance=? "
                            "AND purpose='retarget deployment' AND created_at=? "
                            "AND released_at IS NULL ORDER BY rowid DESC LIMIT 1",
                            (claim["instance"], evidence["checked_at"]),
                        ).fetchone()
                    if not lease:
                        break
                    deployment = ledger.get_deployment(claim["instance"])
                    payload = dict(
                        instance=claim["instance"],
                        unit=unit,
                        lease_id=lease[0],
                        previous_state=evidence.get("previous_state", evidence["state"]),
                        previous_notes=evidence.get("previous_notes"),
                        previous_unit=evidence.get("previous_unit"),
                        previous_revision=evidence.get("previous_revision", deployment.revision),
                    )
                    break
            if payload:
                reason = (
                    "daemon restarted; retarget job never launched"
                    if claim["job_id"]
                    else "retarget claim has no job"
                )
                _recover_interrupted(
                    provisioner, payload, reason=reason, abandoned_job_id=claim["job_id"]
                )


def _recover_interrupted(provisioner, payload, *, reason, abandoned_job_id=None):
    ledger, config = provisioner.ledger, provisioner.config
    current = ledger.get_deployment(payload["instance"])
    if (
        current.state != "stopping"
        or current.deploy_unit_name != payload["unit"]
        or current.notes != "retarget requested"
        or current.legacy
        or current.protected
    ):
        return
    progress = current.retarget_progress or {}
    previous = payload["previous_revision"]
    checkout = Path(current.checkout_path)
    try:
        head = provisioner._checked(["git", "-C", str(checkout), "rev-parse", "HEAD"])
    except (OSError, RuntimeError, subprocess.SubprocessError):
        head = None
    phase = progress.get("phase")
    if phase in {"checking", "promoting", "checkout"} or (not phase and head == previous):
        try:
            if head != previous:
                ownership.check_fork(config, current, "checkout", ledger=ledger)
                provisioner._checked(["git", "-C", str(checkout), "checkout", "--detach", previous])
            qdrant_memory.restore_placement(
                config, ledger, current.instance, progress.get("previous_placement", {})
            )
            _refuse(provisioner, payload, reason=reason, abandoned_job_id=abandoned_job_id)
            return
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            _finish_failed_rollback(
                provisioner, payload, f"{reason}; {error}", abandoned_job_id=abandoned_job_id
            )
            return
    # Applying may have changed live state even without a response or a final ledger write.
    target = progress.get("revision") or payload.get("revision") or head or current.revision
    if current.fixture_id:
        ledger.record_retarget_target(
            current,
            payload["unit"],
            revision=target,
            migrations_tree="UNKNOWN:interrupted retarget",
            identity="unknown:interrupted retarget",
        )
    ledger.note_adapter_unknown(
        current.instance, "retarget worker ended without an apply receipt", source="retarget apply"
    )
    advice = retarget_recovery_advice(current.instance, target, current.fixture_id)
    ledger.finish_retarget(
        current.instance,
        payload["unit"],
        state="degraded",
        values=dict(
            revision=target,
            checkout_revision=head,
            build_identity=None,
            configuration_fingerprint=None,
            target_identity=None,
            target_migrations_tree=None,
            deploy_unit_name=payload.get("previous_unit"),
            notes=f"retarget interrupted: {reason}; {advice}",
        ),
        release_lease_id=payload["lease_id"],
        recovery_reason=f"{reason}; {advice}",
        abandoned_job_id=abandoned_job_id,
    )


def _finish_failed_rollback(provisioner, payload, reason, *, abandoned_job_id=None):
    ledger = provisioner.ledger
    current = ledger.get_deployment(payload["instance"])
    head_known = True
    try:
        head = provisioner._checked(["git", "-C", current.checkout_path, "rev-parse", "HEAD"])
    except (OSError, RuntimeError, subprocess.SubprocessError):
        head_known = False
        head = current.checkout_revision or current.revision
        ledger.note_adapter_unknown(current.instance, "rollback HEAD is unknown", source="checkout")
    if head_known and head != payload["previous_revision"]:
        # The fork moved to a revision that was never applied; code and live state differ.
        ledger.note_adapter_unknown(
            current.instance, "rollback left the fork at an unapplied revision", source="rollback"
        )
    if current.fixture_id and head != payload["previous_revision"]:
        ledger.record_retarget_target(
            current,
            payload["unit"],
            revision=head or current.revision,
            migrations_tree="UNKNOWN:rollback failed",
            identity="unknown:rollback failed",
        )
    ledger.finish_retarget(
        current.instance,
        payload["unit"],
        state="degraded",
        values=dict(
            revision=head if head_known else current.revision,
            checkout_revision=head if head_known else current.checkout_revision,
            notes=f"rollback failed: {reason}"
            + (
                f"; inspect it with cobox show {current.instance}, then cobox destroy "
                f"{current.instance} and deploy again"
                if not head_known or head != payload["previous_revision"]
                else ""
            ),
            deploy_unit_name=payload.get("previous_unit"),
        ),
        release_lease_id=payload["lease_id"],
        abandoned_job_id=abandoned_job_id,
        recovery_reason=reason,
    )


def _refuse(
    provisioner, payload: dict, *, reason: str | None = None, abandoned_job_id: str | None = None
) -> None:
    provisioner.ledger.finish_retarget(
        payload["instance"],
        payload["unit"],
        state=payload.get("previous_state", "ready"),
        values=dict(notes=payload.get("previous_notes"), deploy_unit_name=payload["previous_unit"]),
        release_lease_id=payload["lease_id"],
        recovery_reason=reason,
        abandoned_job_id=abandoned_job_id,
        preserve_notes=True,
    )


def run_admitted(provisioner, payload):
    from cobox.core import attempts

    attempt_id = None
    with attempts.recording():
        with attempts.transaction(provisioner.ledger.database) as connection:
            row = connection.execute(
                "SELECT id FROM job WHERE unit_name=?", (payload["unit"],)
            ).fetchone()
        attempt_id = attempts.for_work(
            provisioner.ledger.database, job_id=row["id"] if row else None
        )
    with attempts.bound(provisioner.ledger.database, attempt_id):
        return _run_admitted(provisioner, payload)


def _run_admitted(provisioner, payload):
    if not any(
        job.unit_name == payload["unit"] and job.job_class == "build"
        for job in provisioner.ledger.list_jobs()
        if job.state in {"launching", "running"}
    ):
        raise RuntimeError("retarget build has not been admitted")
    with _direct_retarget_lock(provisioner.config, payload["instance"]):
        return _retarget_claimed(provisioner, payload)


@attempts.timed_step
def _retarget_claimed(provisioner, payload):
    ledger, config = provisioner.ledger, provisioner.config
    instance, revision = payload["instance"], payload["revision"]
    changed = False
    apply_started = False
    apply_accepted = False
    result = None
    previous_placement = {}
    try:
        current = ledger.get_deployment(instance)
        require_managed(current)
        if (
            current.protected
            or instance in ledger.protected_instances(config.protected)
            or current.pinned
        ):
            raise RetargetRefused("deployment is protected or pinned")
        if current.state != "stopping" or current.deploy_unit_name != payload["unit"]:
            raise RetargetRefused("retarget claim changed")
        from cobox.core.supervisor import observe

        attachment, reason = observe(ledger, current)
        if attachment != "attached":
            raise RetargetRefused(
                f"supervisor is {attachment}: {reason}; next: cobox show {instance}"
            )
        ownership.preflight(config, current, "retarget", ledger=ledger)
        if not retarget_unknown_allowed(current.as_dict()):
            raise RetargetRefused("deployment adapter state is unknown")
        checkout = Path(current.checkout_path)
        head = provisioner._checked(["git", "-C", str(checkout), "rev-parse", "HEAD"])
        status = provisioner._checked(["git", "-C", str(checkout), "status", "--porcelain"])
        if (
            head != payload["previous_revision"]
            or head != current.revision
            or head != current.checkout_revision
            or status
        ):
            raise RetargetRefused("cobox checkout changed after the retarget claim")
        source = Path(payload["source"])
        read_manifest_at(source, revision)
        with at_revision(source, revision, config.state_dir, config) as adapter:
            answer = _application_check(adapter, current)
            ledger.append_event(
                "deployment.retarget_decision",
                instance,
                json.dumps(
                    {
                        **answer.evidence,
                        "stage": "admitted",
                        "allowed": answer.allowed,
                        "reason": answer.reason,
                    }
                ),
            )
            if not answer.allowed:
                raise RetargetRefused(answer.reason or "adapter refused retarget")
            if current.fixture_id:
                from cobox.hangar.reuse import _checked_fixture

                fixture = FixtureRegistry(ledger.database).get(current.fixture_id)
                blockers, additions = _checked_fixture(adapter, fixture)
                if blockers:
                    raise RetargetRefused("fixture check refused retarget: " + str(blockers))
                if additions:
                    raise RetargetRefused("payload index additions require attaching the fixture")
                if answer.qdrant:
                    manifest = read_qdrant_manifest(Path(fixture.artifacts_dir), fixture.id)
                    specs = {
                        entry["family"]: entry["spec"] for entry in answer.qdrant["collections"]
                    }
                    for entry in manifest["collections"]:
                        if entry["family"] not in specs or qdrant_added_payload_indexes(
                            entry, specs[entry["family"]]
                        ):
                            raise RetargetRefused(
                                "payload index additions or collection changes "
                                "require attaching the fixture"
                            )
        if answer.expected_configuration_fingerprint is None:
            raise RetargetRefused("retarget check lacks expected configuration fingerprint")

        def progress(phase):
            ledger.record_retarget_progress(
                instance,
                payload["unit"],
                dict(phase=phase, revision=revision, previous_placement=previous_placement),
            )

        progress("checking")
        # The target declaration determines placement before code changes.
        if answer.qdrant:
            qdrant_memory.promote_deployment(
                config,
                ledger,
                instance,
                declaration=answer.qdrant,
                previous_placement=previous_placement,
                on_snapshot=lambda: progress("promoting"),
            )
        checkout = Path(current.checkout_path)
        progress("checkout")
        ownership.check_fork(
            provisioner.config,
            provisioner.ledger.get_deployment(payload["instance"]),
            "checkout",
            ledger=provisioner.ledger,
        )
        provisioner._checked(
            ["git", "-C", str(checkout), "fetch", str(source), revision], timeout=300
        )
        ownership.check_fork(config, ledger.get_deployment(instance), "checkout", ledger=ledger)
        provisioner._checked(["git", "-C", str(checkout), "checkout", "--detach", revision])
        changed = True
        try:
            adapter = in_checkout(checkout, config, revision)
            names = adapter.describe(instance)
        except AppContractError:
            ownership.check_fork(
                provisioner.config,
                provisioner.ledger.get_deployment(payload["instance"]),
                "checkout",
                ledger=provisioner.ledger,
            )
            provisioner._checked(
                ["git", "-C", str(checkout), "checkout", "--detach", payload["previous_revision"]]
            )
            changed = False
            raise
        recorded_volumes = {
            name: (vol.get("mount_path") if isinstance(vol, dict) else None)
            for name, vol in (current.volumes or {}).items()
        }
        target_volumes = {
            name: (spec.get("mount") if isinstance(spec, dict) else None)
            for name, spec in names.declared_volumes.items()
        }
        if (
            names.namespace != current.namespace
            or names.databases != current.databases
            or (names.qdrant or {}).get("alias_prefix")
            != (current.qdrant or {}).get("alias_prefix")
            or recorded_volumes != target_volumes
        ):
            ownership.check_fork(
                provisioner.config,
                provisioner.ledger.get_deployment(payload["instance"]),
                "checkout",
                ledger=provisioner.ledger,
            )
            provisioner._checked(
                ["git", "-C", str(checkout), "checkout", "--detach", payload["previous_revision"]]
            )
            changed = False
            if recorded_volumes != target_volumes:
                raise RetargetRefused(
                    "target describe changed declared volumes or mount paths "
                    f"(recorded={recorded_volumes}, target={target_volumes}); "
                    f"next: cobox deploy --rev {revision} --fork"
                )
            raise RetargetRefused(
                "target describe changed namespace, databases or Qdrant alias prefix"
            )
        try:
            check_port_extension(
                current.ports,
                names.ports,
                ledger.list_deployments(),
                instance,
                ledger=ledger,
                config=provisioner.config,
            )
        except (ValueError, AppContractError) as error:
            ownership.check_fork(
                provisioner.config,
                provisioner.ledger.get_deployment(payload["instance"]),
                "checkout",
                ledger=provisioner.ledger,
            )
            provisioner._checked(
                ["git", "-C", str(checkout), "checkout", "--detach", payload["previous_revision"]]
            )
            changed = False
            raise RetargetRefused(str(error)) from error
        live = ledger.get_deployment(instance)
        if live.protected or live.pinned:
            ownership.check_fork(
                provisioner.config,
                provisioner.ledger.get_deployment(payload["instance"]),
                "checkout",
                ledger=provisioner.ledger,
            )
            provisioner._checked(
                ["git", "-C", str(checkout), "checkout", "--detach", payload["previous_revision"]]
            )
            changed = False
            raise RetargetRefused("deployment became protected or pinned")
        if provisioner._checked(["git", "-C", str(checkout), "status", "--porcelain"]):
            raise RetargetRefused("cobox checkout changed before retarget apply")
        progress("applying")
        apply_started = True
        result = adapter.retarget_apply(instance, revision)
        if (
            result.revision != revision
            or result.configuration_fingerprint != answer.expected_configuration_fingerprint
        ):
            raise RuntimeError(
                "retarget apply revision or configuration fingerprint differs from retarget check"
            )
        ledger.clear_adapter_unknown(instance, "retarget apply")
        apply_accepted = True
        attempts.observe_retarget_ready(ledger.database, current, revision)
        ledger.record_app_description(instance, names, app=adapter.manifest.app)
        identity = (
            provisioner.identity_resolver.resolve(revision, source)
            if current.fixture_id or adapter.manifest.supports("fixtures")
            else None
        )
        if current.fixture_id:
            assert identity is not None
            ledger.record_retarget_target(
                current,
                payload["unit"],
                revision=revision,
                migrations_tree=identity.migrations_tree,
                identity=identity.identity,
            )
            provisioner._verify_fixture_readiness(current.fixture_id, checkout, instance, identity)
        branch, pushed, pr_number = provisioner._deploy_metadata(
            checkout, revision, revision, source
        )
        ledger.finish_retarget(
            instance,
            payload["unit"],
            state="ready",
            values=dict(
                revision=revision,
                checkout_revision=revision,
                build_identity=result.build_identity,
                configuration_fingerprint=result.configuration_fingerprint,
                target_migrations_tree=identity.migrations_tree if identity else None,
                target_identity=identity.identity if identity else None,
                owner=payload["owner"],
                branch=branch,
                head_commit=revision,
                pushed=pushed,
                pr_number=pr_number,
                deploy_unit_name=payload["previous_unit"],
                notes=None,
            ),
            previous_revision=payload["previous_revision"],
            lease_id=payload["lease_id"],
            configuration_evidence=answer.evidence,
        )
        return 0
    except Exception as error:
        if not apply_started:
            ledger.append_event("deployment.retarget_failed", instance, str(error))
        if apply_started:
            if current.fixture_id and ledger.get_deployment(instance).state == "stopping":
                ledger.record_retarget_target(
                    ledger.get_deployment(instance),
                    payload["unit"],
                    revision=revision,
                    migrations_tree="UNKNOWN:retarget apply failed",
                    identity="unknown:retarget apply failed",
                )
            if isinstance(error, AdapterUnknown):
                ledger.note_adapter_unknown(instance, error)
            if not apply_accepted:
                ledger.note_adapter_unknown(instance, str(error), source="retarget apply")
            # Advise retargeting again only when the unknowns left behind permit it.
            advice = (
                retarget_recovery_advice(instance, revision, current.fixture_id)
                if retarget_unknown_allowed(ledger.get_deployment(instance).as_dict())
                else f"inspect it with cobox show {instance}, then cobox destroy {instance} "
                "and deploy again"
            )
            ledger.append_event("deployment.retarget_failed", instance, f"{error}; {advice}")
            # The stack may have moved even when apply's answer is unknown.
            # Keep the fork at the attempted target so code and live state do not diverge.
            ledger.finish_retarget(
                instance,
                payload["unit"],
                state="degraded",
                values=dict(
                    revision=revision,
                    checkout_revision=revision,
                    build_identity=result.build_identity if result else None,
                    configuration_fingerprint=result.configuration_fingerprint if result else None,
                    target_identity=None,
                    target_migrations_tree=None,
                    notes=f"retarget failed after apply: {error}; {advice}",
                    deploy_unit_name=payload["previous_unit"],
                ),
                release_lease_id=payload["lease_id"],
                preserve_notes=True,
            )
            return 1
        rollback_degraded = changed
        if changed:
            try:
                ownership.check_fork(
                    provisioner.config,
                    provisioner.ledger.get_deployment(payload["instance"]),
                    "checkout",
                    ledger=provisioner.ledger,
                )
                provisioner._checked(
                    [
                        "git",
                        "-C",
                        str(checkout),
                        "checkout",
                        "--detach",
                        payload["previous_revision"],
                    ]
                )
                changed = False
            except Exception as restore_error:
                try:
                    ownership.check_fork(
                        config, ledger.get_deployment(instance), "reset", ledger=ledger
                    )
                    provisioner._checked(
                        [
                            "git",
                            "-C",
                            str(checkout),
                            "reset",
                            "--soft",
                            payload["previous_revision"],
                        ]
                    )
                    changed = False
                except Exception as reset_error:
                    error = RuntimeError(
                        f"{error}; checkout restore failed: {restore_error}; {reset_error}"
                    )
        try:
            qdrant_memory.restore_placement(config, ledger, instance, previous_placement)
        except Exception as restore_error:
            error = RuntimeError(f"{error}; Qdrant placement rollback failed: {restore_error}")
            rollback_degraded = True  # A failed rollback must never publish the old row ready.
        if not rollback_degraded:
            if isinstance(error, AdapterUnknown):
                ledger.note_adapter_unknown(instance, error)
            _refuse(provisioner, payload, reason=str(error))
            return 3
        _finish_failed_rollback(provisioner, payload, str(error))
        return 1


def retarget_deployment(
    config: Config,
    ledger: Ledger,
    instance: str,
    revision: str,
    *,
    source: Path,
    owner: str,
    ttl: str = DEFAULT_LEASE_TTL,
    discovery: Discovery | None = None,
    provisioner=None,
    dry_run: bool = False,
    decision: dict | None = None,
) -> dict | None:
    """Retarget one deployment inside a caller-admitted build, without a daemon restart.

    The caller must run this through `cobox run --class build`. Automatic deploy
    selection uses schedule_retarget to reserve its own admitted worker instead.
    A copied ledger can be used for isolated validation of a throwaway deployment.
    """
    from cobox.core.daemon_leases import require_accepted
    from cobox.hangar.provision import Provisioner, ProvisionError

    if not dry_run:
        require_accepted(config, ledger=ledger)
    provisioner = provisioner or Provisioner(config, ledger, discovery or Discovery(config))
    parse_duration(ttl)
    source = source.resolve()
    revision = provisioner._checked(
        ["git", "-C", str(source), "rev-parse", f"{revision}^{{commit}}"]
    )
    read_manifest_at(source, revision)
    try:
        current = ledger.get_deployment(instance)
    except LedgerError:
        return None
    if decision is None and current.fixture_id:
        decision = provisioner.fixture_reuse_decision(
            fixture_id=current.fixture_id,
            revision=revision,
            source=source,
            instance=instance,
            release=current.build_mode == "release",
            owner=owner,
        )
    if dry_run:
        if decision is None:
            raise ValueError("retarget dry-run requires a fixture")
        return decision | {"dry_run": True}
    if not _selection_matches(current, decision):
        provisioner.ledger.append_event(
            "deployment.retarget_decision",
            instance,
            json.dumps(
                {
                    "outcome": "refused",
                    "reason": "selected deployment changed",
                    "target_revision": revision,
                }
            ),
        )
        return None
    # The quiet wait runs before the lock, as planning's does; the admitted job
    # checks again.
    configuration = (decision or {}).get("retarget_check")
    if configuration is None:
        try:
            configuration = check_preconditions(provisioner, current, revision, source, wait=True)
        except RetargetRefused:
            return None
    with _direct_retarget_lock(config, instance):
        try:
            unit = units.unit_name(config, "retarget", instance, uuid.uuid4().hex[:8])
            lease = ledger.begin_retarget(
                current,
                unit,
                owner,
                ttl,
                protected=instance in ledger.protected_instances(config.protected),
                named=True,
            )
        except (RetargetRefused, LedgerError):
            return None
        payload = dict(
            instance=instance,
            revision=revision,
            source=str(source),
            owner=owner,
            unit=unit,
            lease_id=lease.id,
            previous_unit=current.deploy_unit_name,
            previous_state=current.state,
            previous_notes=current.notes,
            expected_configuration=configuration["expected_configuration_fingerprint"],
            previous_revision=current.revision,
            fixture_drift=decision["fixture_drift"] if decision else None,
        )
        status = _retarget_claimed(provisioner, payload)
        if status == 3:
            return None
        if status:
            raise ProvisionError(
                f"retarget {instance} failed: {ledger.get_deployment(instance).notes}"
            )
        deployment = ledger.get_deployment(instance)
        if deployment.state != "ready" or deployment.revision != revision:
            raise ProvisionError(f"retarget {instance} did not reach target revision {revision}")
        return {
            "deployment": deployment.as_dict(),
            "lease": ledger.get_lease(lease.id).as_dict(),
            "fixture_drift": decision["fixture_drift"] if decision else None,
            "fixture": provisioner.fixture_registry.get(current.fixture_id).as_dict()
            if current.fixture_id
            else None,
            "blockers": [],
            "target_revision": revision,
        }


def main() -> int:
    from cobox.hangar.provision import Provisioner

    payload = json.loads(sys.argv[1])
    machine = load_config()
    config = replace(machine, state_dir=Path(payload["state_dir"]))
    ownership.lock_identity(config)
    pin_kubeconfig(config)
    ledger = Ledger(
        Database(config.database_path), config=config, config_provider=CachedConfigProvider(config)
    )
    provisioner = Provisioner(
        config,
        ledger,
        Discovery(config),
        readiness_timeout=payload["readiness_timeout"],
        poll_interval=payload["poll_interval"],
    )
    return run_admitted(provisioner, payload)


if __name__ == "__main__":
    raise SystemExit(main())
