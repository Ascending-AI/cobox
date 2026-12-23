"""Observe ephemeral supervisors independently of application readiness."""

from __future__ import annotations

import json
import subprocess

from cobox.core import daemon_leases, runtimes, units
from cobox.core.ledger import LedgerError
from cobox.core.models import parse_timestamp, timestamp, utc_now


def observe(ledger, deployment):
    state, reason, pid = "unknown", "no recorded supervisor unit", None
    with ledger.database.transaction() as connection:
        job = connection.execute(
            "SELECT id,boot_id,state,started_at,end_reason,argv FROM job "
            "WHERE deployment_instance=? "
            "AND unit_name IS ? ORDER BY rowid DESC LIMIT 1",
            (deployment.instance, deployment.unit_name),
        ).fetchone()
    changed_boot = False
    boot_reason = None
    stack = runtimes.for_deployment(deployment)
    try:
        boot = daemon_leases.boot_id()
        changed_boot = bool(job and job["boot_id"] and boot != job["boot_id"])
        boot_reason = f"host boot changed from {job['boot_id']} to {boot}" if changed_boot else None
        observed = stack.observe_supervisor(ledger.config, deployment)
        if observed is not None:
            state, reason, pid = observed
            if changed_boot and state != "attached":
                reason = f"{boot_reason}; {reason}"
        elif deployment.unit_name:
            properties = units.show_properties(
                deployment.unit_name, "LoadState", "ActiveState", "MainPID"
            )
            fields = dict(line.split("=", 1) for line in properties.splitlines() if "=" in line)
            if fields.get("LoadState") == "not-found" or fields.get("ActiveState") in {
                "inactive",
                "failed",
            }:
                state, reason = "detached", boot_reason or "supervisor unit is not running"
            elif fields.get("LoadState") == "loaded" and fields.get("ActiveState") in {
                "active",
                "activating",
                "reloading",
            }:
                stamp = units.read_stamp(deployment.unit_name)
                config = ledger.config
                if (
                    config
                    and not changed_boot
                    and not stamp.error
                    and stamp.daemon == config.require_daemon_id()
                    and (stamp.value or {}).get("deployment") == deployment.uid
                ):
                    state, reason = "attached", "supervisor unit is running"
                    pid = int(fields.get("MainPID", "0")) or None
                else:
                    reason = (
                        f"{boot_reason}; recorded unit name is active in another boot"
                        if changed_boot
                        else "supervisor ownership metadata is missing, foreign or unreadable"
                    )
            else:
                reason = "supervisor systemd state is missing or transitional"
        elif deployment.supervisor_state == "detached" or (
            deployment.supervisor_state is None and not deployment.supervisor_attached
        ):
            state, reason = "detached", "deployment was intentionally detached"
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        reason = f"supervisor observation unavailable: {error}"
        if boot_reason:
            reason = f"{boot_reason}; {reason}"
    # Admission precedes systemd-run. Only an observed or started unit can be lost.
    existed = deployment.supervisor_state == "attached" or bool(
        job and (job["started_at"] or job["state"] == "running")
    )
    stop_reason = ledger.job_stop_reason(job["id"]) if job else None
    stopped = bool(stop_reason)
    requested_serving_stop = (
        stop_reason == "cancelled by request"
        and bool(deployment.ready_at)
        and deployment.state not in {"paused", "stopping", "gone"}
    )
    unexpected = (
        not job
        or job["state"] in {"launching", "running"}
        or (stack.exits_on_start and job["state"] == "succeeded" and deployment.state != "paused")
        or job["end_reason"] in {"supervisor_stopped", "stopped_externally"}
    )
    loss = (
        existed
        and (requested_serving_stop or (unexpected and not stopped))
        and (changed_boot or state == "detached")
    )
    argv = json.loads(job["argv"]) if job else []
    recovering = deployment.state == "starting" and (
        deployment.notes == "recovery requested"
        or argv[1:4] == ["-P", "-m", "cobox.hangar.recovery"]
        or argv[1:3] == ["-m", "cobox.hangar.recovery"]
    )
    now = timestamp()
    with ledger.database.transaction() as connection:
        changed = connection.execute(
            "UPDATE deployment SET supervisor_state=?,supervisor_reason=?,supervisor_checked_at=?,"
            "degraded_at=CASE WHEN state='degraded' THEN COALESCE(degraded_at,?) "
            "ELSE degraded_at END,"
            "tilt_attached=CASE WHEN unit_name IS NULL THEN tilt_attached ELSE ? END,"
            "tilt_pid=CASE WHEN unit_name IS NULL OR stack_command IS NOT NULL "
            "THEN tilt_pid ELSE ? END,supervisor_lost_at=CASE "
            "WHEN ?='attached' AND NOT ? "
            "THEN NULL WHEN ? AND "
            "unit_name IS NOT NULL THEN COALESCE(supervisor_lost_at,?) ELSE "
            "supervisor_lost_at END "
            "WHERE instance=? AND uid IS ? AND unit_name IS ?",
            (
                state,
                reason,
                now,
                now,
                state == "attached",
                pid,
                state,
                recovering,
                loss,
                now,
                deployment.instance,
                deployment.uid,
                deployment.unit_name,
            ),
        ).rowcount
        if changed and deployment.supervisor_state != state:
            ledger._append_event(
                connection, "deployment.supervisor", deployment.instance, f"{state}: {reason}"
            )
    return state, reason


def observed_deployments(ledger):
    for item in ledger.list_deployments():
        if item["state"] != "gone":
            try:
                deployment = ledger.get_deployment(item["instance"])
            except LedgerError:
                # Restart cleanup can remove an unstarted request after listing.
                continue
            observe(ledger, deployment)
    return [present(item) for item in ledger.list_deployments()]


def present(item):
    item = item.as_dict() if hasattr(item, "as_dict") else dict(item)
    checked = item.get("readiness_checked_at")
    item["readiness_age_seconds"] = (
        max(0, (utc_now() - parse_timestamp(checked)).total_seconds()) if checked else None
    )
    return item
