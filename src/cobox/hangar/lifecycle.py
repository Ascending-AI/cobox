"""Durable lifecycle claims and detached systemd workers."""

from __future__ import annotations

import fcntl
import json
import os
import subprocess
import sys
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path

from cobox.core import attempts, shell, wake
from cobox.core.config import CachedConfigProvider, Config, load_config
from cobox.core.db import Database
from cobox.core.ledger import INSTANCE_RE, Ledger
from cobox.core.models import LIFECYCLE_ACTIVE, parse_timestamp, timestamp, utc_now

ACTIVE = LIFECYCLE_ACTIVE
ACTIONS = {"pause", "resume", "destroy", "verify", "gc", "demote"}
_DEPLOYMENT_LOCKS = threading.local()


class OperationError(RuntimeError):
    pass


@contextmanager
def _lock(config: Config, name: str, *, blocking: bool = True):
    directory = config.state_dir / "lifecycle-locks"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / name).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        yield


@contextmanager
def deployment_lock(config: Config, instance: str):
    """Share pause/resume's lock with verification and teardown, including GC."""
    if not INSTANCE_RE.fullmatch(instance):
        raise OperationError(f"invalid instance: {instance!r}")
    key = (config.state_dir.resolve(), instance)
    held = getattr(_DEPLOYMENT_LOCKS, "held", None)
    if held is None:
        held = _DEPLOYMENT_LOCKS.held = set()
    if key in held:
        yield
        return
    directory = config.state_dir / "pause-locks"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / instance).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise OperationError(f"lifecycle operation already running for {instance!r}") from error
        held.add(key)
        try:
            yield
        finally:
            held.remove(key)


def _decode(row) -> dict:
    result = dict(row)
    for field in ("payload", "result"):
        result[field] = json.loads(result[field]) if result[field] is not None else None
    result["relief"] = bool(result["relief"])
    return result


def get(ledger: Ledger, operation_id: str) -> dict:
    with ledger.database.transaction() as connection:
        row = connection.execute(
            "SELECT * FROM lifecycle_operation WHERE id=?", (operation_id,)
        ).fetchone()
    if row is None:
        raise OperationError(f"unknown operation: {operation_id!r}")
    return _decode(row)


def list_operations(ledger: Ledger, *, active: bool = False, relief: bool = False) -> list[dict]:
    with ledger.database.transaction() as connection:
        rows = connection.execute(
            "SELECT * FROM lifecycle_operation WHERE (?=0 OR state IN ('pending','running')) "
            "AND (?=0 OR relief=1) ORDER BY created_at, rowid",
            (active, relief),
        ).fetchall()
    return [_decode(row) for row in rows]


def _event(connection, operation: dict, outcome: str, evidence: dict) -> None:
    connection.execute(
        "INSERT INTO event(ts,kind,subject,message) VALUES (?,?,?,?)",
        (
            timestamp(),
            f"admission.{operation['action']}_{outcome}"
            if operation["relief"]
            else f"lifecycle.{outcome}",
            operation["instance"] or "gc",
            json.dumps({**evidence, "operation_id": operation["id"]}),
        ),
    )


def launch(config: Config, operation: dict) -> None:
    from cobox.core.units import systemd_command

    log_path = Path(operation["log_path"])
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.touch(mode=0o600, exist_ok=True)
    environment = {key: value for key, value in os.environ.items() if key.startswith("COBOX_")}
    environment.update({key: os.environ.get(key, "") for key in ("PATH", "HOME")})
    command = systemd_command(
        config,
        operation["unit_name"],
        log_path,
        [sys.executable, "-m", "cobox", "_lifecycle", operation["id"]],
        env=environment,
        deployment_uid=Ledger(Database(config.database_path), config=config)
        .get_deployment(operation["instance"])
        .uid
        if operation["instance"]
        else None,
    )
    try:
        result = shell.run(command, timeout=20)
    except FileNotFoundError as error:
        raise OperationError(
            "systemd-run not found; cobox requires Linux with systemd --user; next: cobox doctor"
        ) from error
    except (OSError, subprocess.SubprocessError) as error:
        raise OperationError(
            f"systemd-run failed: {error}; cobox requires Linux with systemd --user; "
            "next: cobox doctor"
        ) from error
    if result.returncode:
        message = result.stderr.strip() or result.stdout.strip() or "systemd-run failed"
        raise OperationError(
            f"systemd-run failed: {message}; cobox requires Linux with systemd --user; "
            "next: cobox doctor"
        )


def schedule(
    config: Config,
    ledger: Ledger,
    action: str,
    instance: str | None = None,
    *,
    options: dict | None = None,
    evidence: dict | None = None,
) -> dict:
    from cobox.core.daemon_leases import require_accepted

    if not (options or {}).get("dry_run"):
        try:
            require_accepted(config, ledger=ledger)
        except RuntimeError as error:
            raise OperationError(str(error)) from error
    if action not in ACTIONS or (action == "gc") != (instance is None):
        raise OperationError(f"invalid lifecycle action: {action!r}")
    if instance is not None:
        instance = ledger.resolve_instance(instance)
        from cobox.hangar.app.runtime import (
            never_described,
            require_lifecycle,
            require_managed,
            unstarted_destroy_refusal,
        )

        deployment = ledger.get_deployment(instance)
        # A gone destroy's worker checks whether anything remains before refusing removal.
        gone_destroy = action == "destroy" and deployment.state == "gone"
        # A deploy that failed before describe has no anchor beyond its own row; its
        # worker checks each leftover's stamp at the effect.
        unstarted_destroy = action == "destroy" and never_described(deployment)
        if unstarted_destroy and (reason := unstarted_destroy_refusal(deployment)):
            raise OperationError(reason)
        if not gone_destroy and not unstarted_destroy:
            from cobox.hangar.app import UnsupportedCapability

            try:
                if action in {"pause", "resume"}:
                    require_lifecycle(
                        deployment,
                        ledger,
                        action,
                        protected=instance in ledger.protected_instances(config.protected),
                        config=config,
                    )
                else:
                    require_managed(deployment)
            except UnsupportedCapability:
                raise
            except RuntimeError as error:
                raise OperationError(str(error)) from error
        if (
            not gone_destroy
            and instance in ledger.protected_instances(config.protected)
            and action
            in {
                "pause",
                "resume",
                "destroy",
                "demote",
            }
        ):
            raise OperationError(f"deployment {instance!r} is protected")
        if action == "destroy" and not gone_destroy:
            with ledger.database.transaction() as connection:
                held = connection.execute(
                    "SELECT protected, pinned FROM deployment WHERE instance=?", (instance,)
                ).fetchone()
            if held["protected"] or (deployment.state == "gone" and held["pinned"]):
                reason = "protected" if held["protected"] else "pinned"
                raise OperationError(f"deployment {instance!r} is {reason}")
        if not gone_destroy and not unstarted_destroy and action == "destroy":
            from cobox.core.ownership import preflight

            try:
                preflight(config, deployment, action, ledger=ledger)
            except RuntimeError as error:
                raise OperationError(str(error)) from error
    if instance is not None:
        from cobox.core import details

        # Pause and early resume failures can precede every adapter invocation.
        details.deployment_source(deployment.checkout_path, instance, deployment.uid)
    scope = f"deployment:{instance}" if instance else "gc"
    payload = {"options": options or {}, "evidence": evidence}
    with _lock(config, "launch"):
        with ledger.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                "SELECT * FROM lifecycle_operation WHERE scope=? "
                "AND state IN ('pending','running')",
                (scope,),
            ).fetchone()
            if existing is not None:
                operation = _decode(existing)
                if operation["action"] != action or operation["payload"] != payload:
                    raise OperationError(
                        f"{operation['action']} already running for {instance or 'gc'}"
                    )
                attempts.bind_work(connection, operation_id=operation["id"], path=action)
                return {"operation": operation}
            if (
                evidence is not None
                and connection.execute(
                    "SELECT 1 FROM lifecycle_operation WHERE relief=1 "
                    "AND state IN ('pending','running')"
                ).fetchone()
            ):
                raise OperationError("pressure relief already running")
            operation_id = uuid.uuid4().hex
            from cobox.core.units import unit_name

            unit = unit_name(config, action, instance or "gc", operation_id[:8])
            operation = dict(
                id=operation_id,
                action=action,
                instance=instance,
                relief=evidence is not None,
                payload=payload,
                unit_name=unit,
            )
            connection.execute(
                "INSERT INTO lifecycle_operation "
                "(id,action,scope,instance,relief,payload,state,unit_name,log_path,created_at) "
                "VALUES (?,?,?,?,?,?,'pending',?,?,?)",
                (
                    operation_id,
                    action,
                    scope,
                    instance,
                    evidence is not None,
                    json.dumps(payload),
                    unit,
                    str(config.state_dir / "operations" / f"{unit}.log"),
                    timestamp(),
                ),
            )
            _event(connection, operation, "requested", evidence or {"action": action})
            attempts.bind_work(connection, operation_id=operation_id, path=action)
        operation = get(ledger, operation_id)
        try:
            launch(config, operation)
        except (OSError, RuntimeError) as error:
            # systemd may accept the unit before the launcher loses its connection.
            current = get(ledger, operation_id)
            alive = _unit_alive(operation["unit_name"])
            if current["state"] not in ACTIVE or alive is True:
                return {"operation": current}
            if alive is False:
                finish(ledger, operation_id, error=str(error))
            raise OperationError(str(error)) from error
    return {"operation": get(ledger, operation_id)}


def finish(ledger: Ledger, operation_id: str, *, result: dict | None = None, error=None) -> None:
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute(
            "UPDATE lifecycle_operation SET state=?, result=?, error=?, finished_at=? "
            "WHERE id=? AND state IN ('pending','running') RETURNING *",
            (
                "failed" if error is not None else "succeeded",
                json.dumps(result) if result is not None else None,
                error,
                timestamp(),
                operation_id,
            ),
        ).fetchone()
        if row is not None:
            operation = _decode(row)
            evidence = operation["payload"]["evidence"] or {"action": operation["action"]}
            if error is not None:
                evidence = {**evidence, "error": error}
            elif operation["action"] == "demote":
                evidence = {**evidence, **result}
            _event(connection, operation, operation["state"], evidence)
    if row is not None:
        wake.signal_ledger(ledger, "admission", "state", "attempts", scope=f"op:{operation_id}")


@attempts.timed_step
def execute(config: Config, ledger: Ledger, operation: dict) -> dict:
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.gc import GarbageCollector
    from cobox.hangar.pause import pause_deployment
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.qdrant_memory import demote_deployment
    from cobox.hangar.resume import resume_deployment

    action, instance = operation["action"], operation["instance"]
    options = operation["payload"]["options"]
    if action == "pause":
        return pause_deployment(config, ledger, instance, **options)
    if action == "resume":
        return resume_deployment(config, ledger, instance, **options)
    if action == "demote":
        return demote_deployment(config, ledger, instance, **options)
    discovery = Discovery(config)
    provisioner = Provisioner(config, ledger, discovery)
    if action == "destroy":
        return provisioner.destroy(instance, **options)
    if action == "verify":
        return provisioner.verify_fixture(instance)
    return GarbageCollector(config, ledger, discovery, provisioner).collect(**options)


def run(operation_id: str, *, config: Config | None = None, ledger: Ledger | None = None) -> int:
    config_provider = None
    if config is None:
        config = load_config()
        config_provider = CachedConfigProvider(config)
    ledger = ledger or Ledger(
        Database(config.database_path), config=config, config_provider=config_provider
    )
    # A duplicate process cannot replay a completed result or enter an active worker.
    try:
        with _lock(config, operation_id, blocking=False):
            operation = get(ledger, operation_id)
            if operation["state"] not in ACTIVE:
                return 0 if operation["state"] == "succeeded" else 1
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE lifecycle_operation SET state='running', "
                    "started_at=COALESCE(started_at,?) "
                    "WHERE id=? AND state IN ('pending','running')",
                    (timestamp(), operation_id),
                )
            wake.signal_ledger(ledger, "state", scope=f"op:{operation_id}")
            try:
                with attempts.bound(
                    ledger.database, attempts.for_work(ledger.database, operation_id=operation_id)
                ):
                    result = execute(config, ledger, operation)
            except Exception as error:  # noqa: BLE001
                finish(ledger, operation_id, error=str(error))
                print(str(error), file=sys.stderr)
                return 1
            finish(ledger, operation_id, result=result)
            print(json.dumps(result))
            return 0
    except BlockingIOError:
        return 1


def _unit_alive(unit: str) -> bool | None:
    try:
        result = shell.run(
            ["systemctl", "--user", "show", unit, "--property=ActiveState", "--value"], timeout=10
        )
    except (OSError, subprocess.SubprocessError):
        return None
    state = result.stdout.strip()
    if state in {"active", "activating", "deactivating", "reloading"}:
        return True
    if state in {"inactive", "failed"}:
        return False
    return None


def recover(config: Config, ledger: Ledger) -> None:
    """Match durable claims to units; retry interrupted relief without duplicating live work."""
    with _lock(config, "launch"):
        for operation in list_operations(ledger, active=True):
            # systemd-run and the worker may take time to register during startup.
            if (utc_now() - parse_timestamp(operation["created_at"])).total_seconds() < 30:
                continue
            if _unit_alive(operation["unit_name"]) is not False:
                continue
            try:
                with _lock(config, operation["id"], blocking=False):
                    state = get(ledger, operation["id"])["state"]
                    if state not in ACTIVE:
                        continue
                    if not operation["relief"] and state == "running":
                        finish(
                            ledger, operation["id"], error="worker interrupted; retry the operation"
                        )
                        continue
                launch(config, operation)
            except BlockingIOError:
                continue
            except (OSError, RuntimeError) as error:
                # Keep the claim so the next pass can retry a temporarily unavailable user manager.
                ledger.append_event("lifecycle.launch_failed", operation["id"], str(error))
