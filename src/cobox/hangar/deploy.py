"""Detached deployment worker."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from contextlib import suppress

from cobox.core import attempts, ownership, shell
from cobox.core.config import CachedConfigProvider, Config, load_config
from cobox.core.db import Database
from cobox.core.ledger import Ledger, LedgerError
from cobox.core.refusals import Refusal
from cobox.core.units import systemd_command
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner


def launch(config: Config, payload: dict, unit_name: str) -> None:
    directory = config.state_dir.expanduser() / "deploys"
    directory.mkdir(parents=True, exist_ok=True)
    log_path = directory / f"{unit_name}.log"
    log_path.touch(mode=0o600, exist_ok=False)
    environment = {key: value for key, value in os.environ.items() if key.startswith("COBOX_")}
    environment.update({key: os.environ.get(key, "") for key in ("PATH", "HOME")})
    command = systemd_command(
        config,
        unit_name,
        log_path,
        [sys.executable, "-m", "cobox", "_deploy", json.dumps(payload)],
        env=environment,
        deployment_uid=Ledger(Database(config.database_path), config=config)
        .get_deployment(payload["instance"])
        .uid,
    )
    try:
        result = shell.run(command, timeout=20)
    except FileNotFoundError as error:
        raise RuntimeError(
            "systemd-run not found; cobox requires Linux with systemd --user; next: cobox doctor"
        ) from error
    except (OSError, subprocess.SubprocessError) as error:
        raise RuntimeError(
            f"systemd-run failed: {error}; cobox requires Linux with systemd --user; "
            "next: cobox doctor"
        ) from error
    if result.returncode != 0:
        message = result.stderr.strip() or result.stdout.strip() or "systemd-run failed"
        raise RuntimeError(
            f"systemd-run failed: {message}; cobox requires Linux with systemd --user; "
            "next: cobox doctor"
        )


def run(
    payload_json: str, provisioner: Provisioner | None = None, ledger: Ledger | None = None
) -> int:
    payload = json.loads(payload_json)
    config = load_config() if provisioner is None else provisioner.config
    ledger = ledger or Ledger(
        Database(config.database_path),
        config=config,
        config_provider=CachedConfigProvider(config) if provisioner is None else None,
    )
    ownership.lock_identity(config, ledger.database)
    instance = payload["instance"]
    attempt_id = payload.pop("attempt_id", None)
    try:
        provisioner = provisioner or Provisioner(config, ledger, Discovery(config))
        request = {key: value for key, value in payload.items() if key != "recipe"}
        if payload.get("recovery"):
            from cobox.hangar.recovery import run as recover

            with attempts.bound(ledger.database, attempt_id):
                result = recover(provisioner, payload)
        else:
            request["revision"] = request.pop("rev")
            request["create_fork"] = request.pop("fork")
            request["deploy_unit_name"] = request.pop("unit_name")
            with attempts.bound(ledger.database, attempt_id):
                result = provisioner.deploy(**request)
        if (
            result["deployment"]["state"] != "ready"
            and not ledger.get_deployment(instance).adapter_unknown
        ):
            ledger.release_lease(payload["lease_id"])
    except Exception as error:  # noqa: BLE001
        print(f"cobox deploy failed: {error}", file=sys.stderr, flush=True)
        ledger.degrade_stopped_deploy(instance, payload["unit_name"], f"deploy failed: {error}")
        with suppress(LedgerError):
            if not ledger.get_deployment(instance).adapter_unknown:
                ledger.release_lease(payload["lease_id"])
        result = None
        refusal = error if isinstance(error, Refusal) and error.next_command else None
        outcome = dict(
            outcome="failed",
            reason=attempts.summary(error),
            next_command=refusal.next_command if refusal else f"cobox show {instance}",
            next_command_fallback=refusal.fallback if refusal else True,
        )
        code = 1
    else:
        code = 0 if result["deployment"]["state"] == "ready" else 1
    # Recording failures cannot degrade a successful deployment or drop its lease.
    if attempt_id:
        with attempts.recording():
            deployment = None
            with suppress(LedgerError):
                deployment = ledger.get_deployment(instance)
            if deployment and deployment.state != "gone" and deployment.adapter_unknown:
                attempts.drain(ledger.database)
                return code
            if result is None:
                if deployment is None and refusal is None:
                    outcome["next_command"] = "cobox events"
                attempts.finish(ledger.database, attempt_id, **outcome)
            else:
                deployment = result["deployment"]
                state = result["deployment"]["state"]
                reason = deployment.get("notes") if state != "ready" else None
                next_command = f"cobox show {instance}" if state != "ready" else None
                next_command_fallback = state != "ready"
                exit_code = None
                stop_reason = None
                if state != "ready":
                    with attempts.transaction(ledger.database) as connection:
                        for job in attempts.jobs(connection, attempt_id):
                            if job["state"] in {"failed", "cancelled"}:
                                reason = job["error"] or reason
                                exit_code = job["exit_code"]
                                if job["end_reason"] in {"stopped_externally", "stopped_by_cobox"}:
                                    stop_reason = job["end_reason"]
                    verdict = deployment.get("readiness_failure")
                    reason = verdict or reason
                    if command := attempts.readiness_next_command(verdict):
                        next_command = command
                        next_command_fallback = False
                    if verdict:
                        stop_reason = None
                attempts.finish(
                    ledger.database,
                    attempt_id,
                    outcome="succeeded"
                    if state == "ready"
                    else "interrupted"
                    if stop_reason
                    else "failed",
                    result_state=state,
                    target_identity=deployment.get("target_identity"),
                    target_migrations_tree=deployment.get("target_migrations_tree"),
                    configuration_fingerprint=deployment.get("configuration_fingerprint"),
                    fixture_verification=deployment.get("fixture_verification"),
                    reason=reason,
                    exit_code=exit_code,
                    reason_code=stop_reason
                    if stop_reason
                    else "command_exit"
                    if exit_code is not None
                    else None,
                    next_command=next_command,
                    reason_fallback=state != "ready" and not bool(reason),
                    next_command_fallback=next_command_fallback,
                )
    attempts.drain(ledger.database)
    return code
