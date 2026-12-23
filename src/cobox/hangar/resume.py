from __future__ import annotations

import fcntl
import subprocess
import time
from collections.abc import Callable

from cobox.core import attempts, ownership, port_reservations, runtimes
from cobox.core.config import Config
from cobox.core.ledger import INSTANCE_RE, Ledger, LedgerError, placement_failed
from cobox.core.models import (
    DEFAULT_LEASE_TTL,
    parse_duration,
    retarget_recovery_advice,
    target_shape_known,
)
from cobox.fixtures.api import QdrantFixtureError, verify_qdrant
from cobox.hangar import qdrant_memory
from cobox.hangar.app import AdapterUnknown, AppContractError
from cobox.hangar.app.runtime import require_lifecycle
from cobox.hangar.discovery import Discovery
from cobox.hangar.readiness import READINESS_POLL_SECONDS, wait_ready


class ResumeError(RuntimeError):
    pass


@attempts.timed_step
def resume_deployment(
    config: Config,
    ledger: Ledger,
    instance: str,
    *,
    discovery: Discovery | None = None,
    readiness_timeout: float | None = None,
    poll_interval: float = READINESS_POLL_SECONDS,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    owner: str | None = None,
    ttl: str = DEFAULT_LEASE_TTL,
    require_default: bool = False,
) -> dict:
    """Restore a completed pause snapshot, without starting a supervisor or reattaching a fixture.

    Failures keep the snapshot; fixture verification failures allow explicit repair.
    Pause and resume share a lock, including callers outside the daemon.
    """
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    instance = ledger.resolve_instance(instance)
    if not INSTANCE_RE.fullmatch(instance):
        raise ResumeError(f"invalid instance: {instance!r}")
    if owner is not None:
        try:
            parse_duration(ttl)
        except (ValueError, OverflowError) as error:
            raise ResumeError(str(error)) from error
    locks = config.state_dir / "pause-locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / instance).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ResumeError(f"pause or resume already running for {instance!r}") from error
        try:
            current = ledger.get_deployment(instance)
        except LedgerError as error:
            raise ResumeError(str(error)) from error
        try:
            require_lifecycle(
                current,
                ledger,
                "resume",
                protected=instance in ledger.protected_instances(config.protected),
                config=config,
            )
        except AppContractError as error:
            raise ResumeError(str(error)) from error
        try:
            port_reservations.require(ledger, config, instance, verify=True)
        except ValueError as error:
            raise ResumeError(str(error)) from error
        ownership.preflight(config, current, "resume", ledger=ledger)
        if require_default and current.configuration_default is not True:
            raise ResumeError("resume requires configuration_default=true")
        stack = runtimes.for_deployment(current)
        if current.state == "paused" and not stack.resumes_in_place:
            return _resume_by_recovery(config, ledger, current, owner=owner, ttl=ttl)
        if current.state != "paused" and not ledger.pause_record(instance):
            return _promote_running(
                config,
                ledger,
                current,
                owner=owner,
                ttl=ttl,
                readiness_timeout=readiness_timeout,
                poll_interval=poll_interval,
                monotonic=monotonic,
                sleep=sleep,
                require_default=require_default,
            )
        try:
            deployment = ledger.begin_resume(instance)
        except LedgerError as error:
            raise ResumeError(str(error)) from error
        verifying_fixture = None
        try:
            record = ledger.pause_record(instance)
            if "namespace" in deployment.adapter_unknown_sources:
                if not stack.exists(config, deployment):
                    raise ResumeError("recorded namespace is absent")
                ledger.clear_adapter_unknown(instance, "namespace")
            qdrant_memory.promote_deployment(config, ledger, instance)
            stack.resume(config, ledger, deployment, record)
            discovery = discovery or Discovery(config)
            discovery.ledger = ledger
            while True:
                current = ledger.get_deployment(instance)
                if current.state != "stopping" or current.uid != deployment.uid:
                    raise ResumeError(f"resume interrupted: deployment is {current.state}")
                state, reason = wait_ready(
                    config,
                    ledger,
                    discovery,
                    instance,
                    resume=True,
                    ceiling=readiness_timeout,
                    poll_interval=poll_interval,
                    monotonic=monotonic,
                    sleep=sleep,
                )
                current = ledger.get_deployment(instance)
                if current.state != "stopping" or current.uid != deployment.uid:
                    raise ResumeError(f"resume interrupted: deployment is {current.state}")
                if reason and state != "ready":
                    raise ResumeError(reason)
                if state == "ready":
                    if (
                        require_default
                        and ledger.get_deployment(instance).configuration_default is not True
                    ):
                        raise ResumeError("resume requires configuration_default=true")
                    verifying_fixture = ledger.get_deployment(instance)
                    try:
                        verify_qdrant(ledger, verifying_fixture)
                    except AdapterUnknown as error:
                        ledger.note_adapter_unknown(instance, error)
                        verifying_fixture = None
                        reason = str(error)
                        sleep(poll_interval)
                        continue
                    verifying_fixture = None
                    deployment = ledger.complete_resume(instance)
                    result = {"deployment": deployment.as_dict()}
                    if owner is not None:
                        result["lease"] = ledger.create_lease(
                            instance, owner, ttl, "resumed deployment"
                        ).as_dict()
                    return result
                sleep(poll_interval)
        except (OSError, RuntimeError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
            remedy = f"retry with cobox resume {instance}"
            if verifying_fixture is not None:
                qdrant_memory.fail_placement(ledger, verifying_fixture, error)
                if (
                    ledger.get_deployment(instance).fixture_id
                    and ledger.get_deployment(instance).fixture_verification != "ok"
                ):
                    remedy = f"retry with cobox fixture verify {instance}"
                    deployment = ledger.get_deployment(instance)
                    if not target_shape_known(
                        deployment.target_identity, deployment.target_migrations_tree
                    ):
                        remedy = retarget_recovery_advice(
                            instance, deployment.revision, deployment.fixture_id
                        )
            ledger.append_event("deployment.resume_failed", instance, str(error))
            raise ResumeError(f"resume failed for {instance!r}; {remedy}: {error}") from error


def _resume_by_recovery(config, ledger, deployment, *, owner, ttl):
    """A paused host stack has no processes left: resuming reruns `start` in place, with
    recovery's checks and admission (ADR 0018, 0020, 0021)."""
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.recovery import RecoveryRefused, schedule

    try:
        result = schedule(
            Provisioner(config, ledger, Discovery(config)),
            deployment,
            revision=deployment.revision or deployment.checkout_revision,
            fixture_id=deployment.fixture_id,
            build_mode=deployment.build_mode,
            owner=owner or deployment.owner,
            ttl=ttl,
        )
    except RecoveryRefused as error:
        raise ResumeError(f"resume failed for {deployment.instance!r}: {error}") from error
    if result["deployment"]["state"] != "ready":
        raise ResumeError(
            f"resume failed for {deployment.instance!r}: "
            f"{result['deployment']['state']}: {result['deployment'].get('notes')}"
        )
    return {"deployment": result["deployment"], "lease": result["lease"]}


def _promote_running(
    config: Config,
    ledger: Ledger,
    current,
    *,
    owner: str | None,
    ttl: str,
    readiness_timeout: float,
    poll_interval: float,
    monotonic: Callable[[], float],
    sleep: Callable[[float], None],
    require_default: bool = False,
):
    """Restore Qdrant placement of a running deployment; the supervisor stays attached."""
    row = current.as_dict()
    if current.kind != "cobox" or current.protected:
        raise ResumeError("only unprotected cobox deployments can resume")
    if not (
        current.state == "ready" or placement_failed(row) or qdrant_memory.interrupted_demotion(row)
    ):
        from cobox.hangar.recovery import deploy_command

        raise ResumeError(
            f"deployment {current.instance!r} cannot resume from {current.state}; "
            f"next: {deploy_command(current)}"
        )
    try:
        discovery = Discovery(config)
        state, reason = wait_ready(
            config,
            ledger,
            discovery,
            current.instance,
            resume=True,
            record_failure=False,
            ceiling=readiness_timeout,
            poll_interval=poll_interval,
            monotonic=monotonic,
            sleep=sleep,
        )
        if state != "ready":
            raise ResumeError(reason)
        current = ledger.get_deployment(current.instance)
        if require_default and current.configuration_default is not True:
            raise ResumeError("resume requires configuration_default=true")
        qdrant_memory.promote_deployment(config, ledger, current.instance)
        result = {"deployment": ledger.get_deployment(current.instance).as_dict()}
        if owner is not None:
            result["lease"] = ledger.create_lease(
                current.instance, owner, ttl, "resumed deployment"
            ).as_dict()
    except (LedgerError, QdrantFixtureError, AppContractError) as error:
        raise ResumeError(str(error)) from error
    return result
