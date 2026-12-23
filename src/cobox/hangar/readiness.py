"""Per-start readiness clocks and the verdict shared by start workers."""

from __future__ import annotations

import json
import subprocess
import time
from dataclasses import dataclass, field, replace

from cobox.core import infra, ownership, runtimes, units, wake
from cobox.core.ledger import LedgerError
from cobox.core.models import parse_duration, parse_timestamp, timestamp, utc_now
from cobox.hangar.app import AdapterUnknown, AppContractError
from cobox.tower.api import finish_job

READINESS_POLL_SECONDS = 5
READINESS_RETRY_BACKOFF_SECONDS = (30, 120, 300)


@dataclass
class StartClocks:
    admitted: float
    ceiling: float
    no_progress: float
    progress_started: bool = False
    seen: set[str] = field(default_factory=set)
    elapsed: float = 0
    last: float | None = None
    paused: bool = False

    def advance(self, now):
        if self.progress_started and not self.paused:
            self.elapsed += now - (self.last if self.last is not None else self.admitted)
        self.last = now

    def observe(self, now, answer):
        self.advance(now)
        self.paused = False
        if answer is not None:
            if not answer.stalled:
                self.paused = answer.waiting is not None
            if answer.progress is not None:
                if not self.progress_started or (
                    not answer.stalled and answer.progress not in self.seen
                ):
                    self.progress_started = True
                    self.elapsed = 0
                self.seen.add(answer.progress)

    def expired(self, now, *, readable=True):
        self.advance(now)
        if now - self.admitted >= self.ceiling:
            return "readiness ceiling expired"
        if (
            readable
            and self.progress_started
            and not self.paused
            and self.elapsed >= self.no_progress
        ):
            return "readiness no-progress deadline expired"
        return None


def store_check(config, deployment, answer) -> tuple[str | None, str | None]:
    """Compare the PostgreSQL server the app reports with its deployment's bound store.

    Return (mismatch, unread): the failure naming both identifiers when they differ, or why the
    store's identifier could not be read yet. An answer without an identifier is not checked.
    """
    reported = answer.postgres_system_identifier
    if reported is None:
        return None, None
    name = infra.canonical_store(config, deployment, "postgres")
    if name is None:
        return (
            f"adapter ready reports PostgreSQL system identifier {reported}, but the app's "
            "entry binds no PostgreSQL store; next: bind its server's store in the cobox config",
            None,
        )
    from cobox.fixtures.api import postgres_sql

    try:
        actual = postgres_sql(
            "SELECT system_identifier FROM pg_control_system();",
            config=infra.for_row(config, deployment),
            timeout=30,
        )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        return None, f"could not read store {name}'s PostgreSQL system identifier: {error}"
    if actual.strip() != reported:
        return (
            f"app uses PostgreSQL server {reported} (ready.postgres_system_identifier), but its "
            f"bound store {name} is server {actual.strip()}; next: point the app at store "
            f"{name}, or bind its app entry to the store for server {reported} and deploy a new "
            "instance; a recorded deployment never changes store",
            None,
        )
    return None, None


def next_command(ledger, deployment, *, resume=False, retained=False):
    if resume:
        return f"cobox resume {deployment.instance}"
    if retained:
        return f"cobox fixture resume {deployment.retained_fixture_id}"
    with ledger.database.transaction() as connection:
        build = connection.execute(
            "SELECT fixture_id FROM fixture_build_deployment WHERE deployment_instance=?",
            (deployment.instance,),
        ).fetchone()
    if build:
        return f"cobox fixture show {build['fixture_id']}"
    from cobox.hangar.recovery import advice, deploy_command

    if deployment.fixture_id and deployment.fixture_verification != "ok":
        return advice(ledger, deployment, deployment.owner)
    return deploy_command(deployment)


def stop_start_job(config, ledger, job_id, reason, *, deployment, retained=False):
    """Stop only the owned start unit, preserving its reason before the signal."""
    job = ledger.get_job(job_id)
    if job.state in {"succeeded", "failed", "cancelled"}:
        return
    if job.state == "queued":
        # A queued job has no unit to stop. Cancellation fences later admission.
        job = finish_job(ledger, job_id, "cancelled", error=reason, expected_state="queued")
        if job.state in {"succeeded", "failed", "cancelled"}:
            return
    if job.state == "launching":
        # The launcher must finish creating and stamping the unit first. The
        # recorded verdict makes reconciliation retry once it is running.
        return
    recorded = False

    def record_stop():
        nonlocal recorded
        ledger.record_job_stop(job_id, reason)
        recorded = True

    try:
        units.stop(
            job.unit_name or "",
            config=config,
            ledger=ledger,
            deployment=deployment if job.deployment_instance else None,
            before_stop=record_stop,
            **({"wait": False} if retained else {}),
        )
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        if recorded and not isinstance(error, subprocess.TimeoutExpired):
            ledger.record_job_stop_failed(job_id, str(error))
        raise
    if not retained:
        finish_job(ledger, job_id, "cancelled", error=reason)


def wait_ready(
    config,
    ledger,
    discovery,
    instance,
    *,
    job_id=None,
    resume=False,
    retained=False,
    record_failure=True,
    ceiling=None,
    no_progress=None,
    poll_interval=READINESS_POLL_SECONDS,
    monotonic=time.monotonic,
    sleep=time.sleep,
):
    ceiling = (
        parse_duration(config.readiness.ceiling).total_seconds() if ceiling is None else ceiling
    )
    no_progress = (
        parse_duration(config.readiness.no_progress).total_seconds()
        if no_progress is None
        else no_progress
    )
    ledger.begin_readiness_wait(
        instance, preserve_failure=bool(job_id and ledger.get_job(job_id).state == "queued")
    )
    initial = ledger.get_deployment(instance)
    clocks = None
    admission = None
    attempts = 0
    retry_at = None
    expired_during_retry = None
    after_retry = False
    post_start_checked = False
    unknown_since = None
    recovered_unknown = None
    last_reason = "waiting for readiness"

    def fail(reason, *, unknown=False, advised=False):
        current = ledger.get_deployment(instance)
        if current.waiting is not None:
            reason += f"; waiting: {current.waiting}"
        if unknown_since:
            reason += f"; adapter ready unknown since {unknown_since}"
        elif recovered_unknown:
            reason += (
                f"; adapter ready became unknown at {recovered_unknown[0]}; "
                f"recovered at {recovered_unknown[1]}"
            )
        if not advised:
            # A reason that names its own fix keeps it: rerunning start would not help.
            reason += f"; next: {next_command(ledger, current, resume=resume, retained=retained)}"

        # A discovery state change does not end responsibility for the start job.
        # Preserve concurrent lifecycle claims and never write to a new incarnation.
        def record():
            if record_failure:
                ledger.record_readiness_failure(
                    instance,
                    reason,
                    degrade=not (unknown or resume or retained),
                    expected=initial,
                )

        record()
        if job_id:
            try:
                stop_start_job(
                    config, ledger, job_id, reason, deployment=initial, retained=retained
                )
            except (RuntimeError, OSError, subprocess.SubprocessError) as error:
                reason += f"; job stop refused or failed: {error}"
                record()
        state = ledger.get_deployment(instance).state
        # A failed wait cannot return a ready verdict just because the recorded
        # state was ready before a running-placement promotion began.
        return "degraded" if state == "ready" or not (unknown or resume) else state, reason

    def _wait_job_state(expected_states: set[str]) -> None:
        if sleep is not time.sleep or not job_id or retained:
            sleep(poll_interval)
            return
        with wake.TopicWaiter(config.state_dir, "worker") as waiter:
            if ledger.get_job(job_id).state in expected_states:
                waiter.wait(poll_interval)

    while True:
        current = ledger.get_deployment(instance)
        if (
            resume
            and initial.state == "stopping"
            and (current.state != "stopping" or current.uid != initial.uid)
        ):
            return current.state, f"resume interrupted: deployment is {current.state}"
        job = ledger.get_job(job_id) if job_id and not retained else None
        if job and job.state == "queued":
            # Preemption is a new admission, not a failed start.
            if clocks is not None:
                ledger.begin_readiness_wait(instance)
            clocks = None
            admission = None
            attempts = 0
            retry_at = None
            expired_during_retry = None
            after_retry = False
            post_start_checked = False
            unknown_since = None
            recovered_unknown = None
            _wait_job_state({"queued"})
            continue
        stack = runtimes.for_deployment(initial)
        if (
            job
            and not after_retry
            and job.state in {"succeeded", "failed", "cancelled"}
            and not (stack.exits_on_start and job.state == "succeeded")
        ):
            reason = current.readiness_failure or (
                f"start job exited: {job.unit_name} {job.state} exit={job.exit_code}; "
                f"logs: cobox job logs {job.id}; next: {next_command(ledger, initial)}"
            )
            ledger.record_readiness_failure(instance, reason, expected=initial)
            return "degraded", reason
        if (
            not resume
            and not post_start_checked
            and stack.exits_on_start
            and job
            and job.state == "succeeded"
        ):
            try:
                stack.verify_started(config, current, ledger=ledger)
            except (runtimes.StackError, ownership.NotOwned) as error:
                return fail(str(error), advised=True)
            post_start_checked = True
        if job and clocks is None:
            ledger.begin_readiness_wait(instance)
        now = monotonic()
        if clocks is None or (job and not retained and admission != job.admitted_at):
            if clocks is not None:
                ledger.begin_readiness_wait(instance)
                attempts = 0
                retry_at = None
                expired_during_retry = None
                after_retry = False
                post_start_checked = False
                unknown_since = None
                recovered_unknown = None
            admitted = now
            if job and not retained and job.admitted_at:
                admitted -= max(0, (utc_now() - parse_timestamp(job.admitted_at)).total_seconds())
            clocks = StartClocks(admitted, ceiling, no_progress)
            admission = job.admitted_at if job else None
        if job and job.state == "launching" and not clocks.expired(now, readable=False):
            _wait_job_state({"launching"})
            continue
        deployment = ledger.get_deployment(instance)
        after_retry = False
        try:
            answer = discovery.ready(deployment)
            current = ledger.get_deployment(instance)
            if (
                resume
                and initial.state == "stopping"
                and (current.state != "stopping" or current.uid != initial.uid)
            ):
                return current.state, f"resume interrupted: deployment is {current.state}"
            ledger.record_app_ready(instance, answer)
        except AppContractError as error:
            answer = None
            unknown_since = unknown_since or timestamp()
            last_reason = str(error)
            ledger.note_adapter_unknown(
                instance, error, source=None if isinstance(error, AdapterUnknown) else "manifest"
            )
        else:
            if unknown_since is not None:
                recovered_unknown = (unknown_since, timestamp())
            unknown_since = None
            mismatch = None
            if answer.state == "ready":
                mismatch, unread = store_check(config, deployment, answer)
                if unread is not None:
                    # Not ready until cobox confirms the app's server is the bound store's.
                    answer = replace(answer, state="starting", reason=unread)
            if mismatch is not None:
                return fail(mismatch, advised=True)
            if answer.state == "ready":
                if not resume:
                    try:
                        runtimes.for_deployment(deployment).verify_started(
                            config, deployment, ledger=ledger
                        )
                    except (runtimes.StackError, ownership.NotOwned) as error:
                        return fail(str(error), advised=True)
                ledger.record_readiness_wait(instance, None)
                if job_id and not retained:
                    try:
                        ledger.release_job_slot(job_id)
                    except LedgerError:
                        # An ended job holds no slot. Nor does a refused recovery worker that
                        # recorded its own stop and handed the record back.
                        job = ledger.get_job(job_id)
                        handed_back = (
                            ledger.get_deployment(instance).unit_name != job.unit_name
                            and ledger.job_stop_reason(job_id) is not None
                        )
                        if (
                            job.state not in {"succeeded", "failed", "cancelled"}
                            and not handed_back
                        ):
                            raise
                return "ready", None
            last_reason = answer.reason or answer.state
            ledger.record_readiness_wait(instance, last_reason)
        clocks.observe(monotonic(), answer)
        expired = clocks.expired(monotonic(), readable=answer is not None)
        if expired_during_retry and (answer is not None or "ceiling" in expired_during_retry):
            expired = expired_during_retry
        expired_during_retry = None
        still_starting = ledger.get_deployment(instance).state == initial.state
        if answer is not None and answer.stalled == "permanent" and still_starting:
            return fail(
                f"{last_reason}; permanent stall; it will not recover on its own",
            )
        if expired:
            return fail(f"{expired}: {last_reason}", unknown=answer is None)
        if answer is not None and answer.stalled == "retryable" and still_starting:
            now = monotonic()
            if retry_at is None:
                retry_at = now + READINESS_RETRY_BACKOFF_SECONDS[0]
            if now >= retry_at:
                if attempts == len(READINESS_RETRY_BACKOFF_SECONDS):
                    return fail(
                        f"{last_reason}; {attempts} retries did not help",
                    )
                attempts += 1
                detail = dict(attempt=attempts, reason=last_reason)
                try:
                    detail["retried"] = discovery.retry(deployment).retried
                except AppContractError as error:
                    detail["error"] = str(error)
                ledger.append_event("deployment.retry", instance, json.dumps(detail))
                after_retry = True
                expired_during_retry = clocks.expired(monotonic())
                retry_at = (
                    now
                    + READINESS_RETRY_BACKOFF_SECONDS[
                        min(attempts, len(READINESS_RETRY_BACKOFF_SECONDS) - 1)
                    ]
                )
                # A mutating call's result is recorded before the next ready answer.
                continue
        sleep(poll_interval)
