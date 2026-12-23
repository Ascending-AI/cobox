from __future__ import annotations

import fcntl
import subprocess
from pathlib import Path

from cobox.core import attempts, ownership, runtimes, units
from cobox.core.config import Config
from cobox.core.ledger import INSTANCE_RE, Ledger, LedgerError
from cobox.core.runtimes import PauseError
from cobox.hangar.app import AppContractError
from cobox.hangar.app.runtime import require_lifecycle


@attempts.timed_step
def pause_deployment(
    config: Config, ledger: Ledger, instance: str, *, min_warm: str | None = None
) -> dict:
    """Pause one deployment without rebuilding or changing its shared data stores.

    A failed attempt stays stopping and can be retried with the original snapshot.
    The file lock also covers calls made outside the daemon against the same ledger.
    """
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    instance = ledger.resolve_instance(instance)
    if not INSTANCE_RE.fullmatch(instance):
        raise PauseError(f"invalid instance: {instance!r}")
    try:
        require_lifecycle(
            ledger.get_deployment(instance),
            ledger,
            "pause",
            protected=instance in ledger.protected_instances(config.protected),
            config=config,
        )
    except AppContractError as error:
        raise PauseError(str(error)) from error
    locks = config.state_dir / "pause-locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / instance).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise PauseError(f"pause already running for {instance!r}") from error
        ownership.preflight(config, ledger.get_deployment(instance), "pause", ledger=ledger)
        record = ledger.pause_record(instance)
        if (
            record
            and record["unit_name"]
            and record["unit_name"] != ledger.get_deployment(instance).unit_name
        ):
            units.check_stop(
                record["unit_name"],
                config=config,
                deployment=ledger.get_deployment(instance),
                ledger=ledger,
            )
        try:
            deployment = ledger.begin_pause(instance, min_warm=min_warm)
        except LedgerError as error:
            raise PauseError(str(error)) from error
        if deployment.state == "paused":
            return {"deployment": deployment.as_dict(), "pause": ledger.pause_record(instance)}
        try:
            record = ledger.pause_record(instance)
            for job in ledger.list_jobs():
                if (
                    job.deployment_instance == instance
                    and job.end_reason == "paused"
                    and job.log_path
                ):
                    Path(job.log_path).with_suffix(".env").unlink(missing_ok=True)
            if record["unit_name"]:
                units.stop(record["unit_name"], config=config, deployment=deployment, ledger=ledger)

            def record_state(state):
                ledger.record_pause_resources(instance, state["replicas"], state["cronjobs"])
                return ledger.pause_record(instance)

            runtimes.for_deployment(deployment).pause(
                config,
                ledger,
                deployment,
                None if record["replicas"] is None else record,
                record_state,
            )
            deployment = ledger.complete_pause(instance)
            return {"deployment": deployment.as_dict(), "pause": ledger.pause_record(instance)}
        except (OSError, RuntimeError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
            ledger.append_event("deployment.pause_failed", instance, str(error))
            raise PauseError(
                f"pause failed for {instance!r}; retry cobox pause {instance}: {error}"
            ) from error
