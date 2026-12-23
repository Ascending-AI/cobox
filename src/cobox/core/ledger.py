from __future__ import annotations

import json
import os
import re
import sqlite3
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import fields, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from cobox.core import attempts, daemon_leases, runtimes, wake
from cobox.core.config import Config, load_defaults
from cobox.core.db import Database
from cobox.core.models import (
    CALLER_CHECKOUT_RETARGET_REASON,
    DEFAULT_EVENT_LIMIT,
    Deployment,
    Event,
    Job,
    Lease,
    fresh_deploy_command,
    parse_duration,
    parse_timestamp,
    retarget_recovery_advice,
    target_shape_known,
    timestamp,
    utc_now,
)
from cobox.core.shared_claims import encode_legacy_claim_parameters

MAX_EVENT_LIMIT = 1000

INSTANCE_RE = re.compile(r"^(?=.{1,14}$)[a-z0-9]+(?:-[a-z0-9]+)*$")
DEPLOYMENT_FIELDS = frozenset(field.name for field in fields(Deployment))
LEASE_FIELDS = frozenset(field.name for field in fields(Lease))
EVENT_FIELDS = frozenset(field.name for field in fields(Event))
JOB_FIELDS = frozenset(field.name for field in fields(Job))


class LedgerError(ValueError):
    pass


class DeploymentExists(LedgerError):
    """The instance name is occupied, regardless of its recovery guidance."""


def placement_failed(row: Mapping[str, Any]) -> bool:
    return row["state"] == "degraded" and str(row["notes"] or "").startswith(
        "Qdrant placement failed;"
    )


def retarget_state_allowed(row: Mapping[str, Any]) -> bool:
    return row["state"] in {"ready", "degraded"} and not str(row["notes"] or "").startswith(
        "destroy failed"
    )


def volume_intent_in_flight(intent: Mapping[str, Any]) -> bool:
    """Whether the process that recorded a volume intent may still be running."""
    if daemon_leases.boot_id() != intent["boot_id"]:
        return False
    pid = intent.get("pid")
    start = intent.get("process_start")
    if not pid:
        return False
    try:
        fields = (daemon_leases.PROC_ROOT / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
        current_start = daemon_leases.process_start(pid)
        return fields[0] != "Z" and (not start or current_start == start)
    except (FileNotFoundError, ProcessLookupError):
        return False
    except (OSError, ValueError, IndexError):
        return True


def _has_table(connection: sqlite3.Connection, name: str) -> bool:
    return (
        connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
        is not None
    )


def fork_intent_in_flight(intent: Mapping[str, Any]) -> bool:
    """A recorded caller, tool or tool-group member may still finish the call.

    Start ticks and the boot id keep a reused process id from reading as the recorder.
    """
    if daemon_leases.boot_id() != intent["boot_id"]:
        return False
    reused_group = False
    for pid, start in (
        (intent["pid"], intent["process_start"]),
        (intent.get("tool_pid"), intent.get("tool_start")),
    ):
        if not pid:
            continue
        try:
            fields = (
                (daemon_leases.PROC_ROOT / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
            )
            current_start = daemon_leases.process_start(pid)
            if pid == intent.get("tool_pid") and start and current_start != start:
                reused_group = True
            if fields[0] != "Z" and (not start or current_start == start):
                return True
        except (FileNotFoundError, ProcessLookupError):
            continue
        except (OSError, ValueError, IndexError):
            # Unreadable process evidence cannot prove that the call ended.
            return True
    # Gated tools lead a private process group. A child can still be creating
    # the fork after the leader exits, including while holding its output pipes.
    if intent.get("tool_pid") and intent.get("tool_start") and not reused_group:
        for process in daemon_leases.PROC_ROOT.iterdir():
            if not process.name.isdecimal():
                continue
            try:
                fields = (process / "stat").read_text().rsplit(")", 1)[1].split()
                if fields[0] != "Z" and int(fields[2]) == intent["tool_pid"]:
                    return True
            except (FileNotFoundError, ProcessLookupError):
                continue
            except (OSError, ValueError, IndexError):
                return True
    return False


def retarget_unknown_allowed(row: Mapping[str, Any]) -> bool:
    sources = row["adapter_unknown_sources"]
    if isinstance(sources, str):
        sources = json.loads(sources)
    return not row["adapter_unknown"] or bool(sources) and set(sources) <= {"retarget apply"}


def checkout_in_use(checkout: str, instance: str, holder: Mapping[str, Any]) -> str:
    """Name the deployment holding a checkout and how to deploy without it."""
    user = (
        f"the deploy of {holder['instance']}"
        if holder["state"] == "starting"
        else f"deployment {holder['instance']}"
    )
    return (
        f"checkout {checkout} is in use by {user}; "
        f"next: deploy {instance} from a separate checkout, or with --fork"
    )


def _refuse_shared_checkout(connection, instance: str, checkout: str) -> None:
    """Refuse a second live deployment in one checkout, inside the caller's transaction."""
    if not checkout:
        return
    target = Path(checkout).resolve()
    for row in connection.execute(
        "SELECT instance, state, checkout_path FROM deployment "
        "WHERE instance!=? AND state!='gone' AND checkout_path!=''",
        (instance,),
    ):
        if Path(row["checkout_path"]).resolve() == target:
            raise LedgerError(checkout_in_use(checkout, instance, row))


def fixture_readiness_reason(row: Mapping[str, Any]) -> str | None:
    if row["fixture_id"] and row["fixture_verification"] != "ok":
        return row["fixture_verification_reason"] or "fixture attachment requires verification"
    return None


def _deployment(row: Mapping[str, Any], protected: Iterable[str]) -> Deployment:
    values = dict(row)
    values["protected"] = values["instance"] in protected
    for key in (
        "databases",
        "ports",
        "qdrant",
        "stack_command",
        "retarget_progress",
        "adapter_unknown_sources",
    ):
        if isinstance(values.get(key), str):
            values[key] = json.loads(values[key])
    sources = values.get("adapter_unknown_sources", {})
    values["adapter_unknown_source"] = next(reversed(sources), None)
    values["adapter_unknown_reason"] = sources.get(values["adapter_unknown_source"])
    values["adapter_unknown"] = bool(values.get("adapter_unknown", False))
    if values.get("configuration_default") is not None:
        values["configuration_default"] = bool(values["configuration_default"])
    values["pinned"] = bool(values["pinned"])
    values["keep_data"] = bool(values["keep_data"])
    values["fork_created"] = bool(values["fork_created"])
    values["supervisor_port"] = values.get("tilt_port")
    values["supervisor_pid"] = values.get("tilt_pid")
    values["supervisor_attached"] = bool(values["tilt_attached"])
    if values.get("app_contract") != 1 and not values.get("databases"):
        legacy_dbs = {
            role: values[col]
            for role, col in (("product", "product_db"), ("lash", "lash_db"))
            if values.get(col)
        }
        if legacy_dbs:
            values["databases"] = legacy_dbs
    ports = values.get("ports") or {}
    if "control_plane" in ports:
        values["control_plane_port"] = ports["control_plane"]
    elif values.get("app_contract") != 1:
        values["control_plane_port"] = values.get("control_plane_port")
    else:
        values["control_plane_port"] = None
    if values["pushed"] is not None:
        values["pushed"] = bool(values["pushed"])
    return Deployment(**{key: value for key, value in values.items() if key in DEPLOYMENT_FIELDS})


def _lease(row: Mapping[str, Any]) -> Lease:
    return Lease(**{key: value for key, value in dict(row).items() if key in LEASE_FIELDS})


def _job(row: Mapping[str, Any]) -> Job:
    values = dict(row)
    values["job_class"] = values.pop("class")
    values["detach"] = bool(values["detach"])
    values["claim_tombstone"] = bool(values.get("claim_tombstone", False))
    raw_demand = values.pop("demand_json", None)
    values["demand"] = json.loads(raw_demand) if isinstance(raw_demand, str) else raw_demand
    return Job(**{key: value for key, value in values.items() if key in JOB_FIELDS})


class Ledger:
    """Persistent operations used by both the current daemon and later builders."""

    def __init__(
        self,
        database: Database,
        *,
        config: Config | None = None,
        config_provider: Callable[[], Config] | None = None,
    ):
        self.database = database
        self.config = config
        self.config_provider = config_provider
        if config is not None:
            from cobox.core.ownership import lock_identity

            lock_identity(config, database)

    @property
    def protected(self) -> tuple[str, ...]:
        config = self.config_provider() if self.config_provider else self.config
        return config.protected if config else ()

    def protected_instances(self, extra: Iterable[str] = ()) -> set[str]:
        # A reload provider supersedes snapshots passed by long-lived callers.
        return set(self.protected) | (set() if self.config_provider else set(extra))

    def _deployment(self, row: Mapping[str, Any]) -> Deployment:
        # The column is a historical snapshot; only the current config grants protection.
        return _deployment(row, self.protected)

    @staticmethod
    def _touch_deployment(connection, instance: str, at: str) -> None:
        connection.execute(
            "UPDATE deployment SET last_used_at=MAX(COALESCE(last_used_at, created_at), ?) "
            "WHERE instance=?",
            (at, instance),
        )

    def record_app_description(
        self, instance, description, *, app=None, expected=None, promote=False
    ):
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            if expected is not None:
                row = connection.execute(
                    "SELECT * FROM deployment WHERE instance=?", (instance,)
                ).fetchone()
                current = self._deployment(row)
                if any(
                    getattr(current, key) != getattr(expected, key)
                    for key in (
                        "state",
                        "notes",
                        "namespace",
                        "databases",
                        "ports",
                        "qdrant",
                        "app_contract",
                    )
                ):
                    return False
            self._record_app_description(
                connection, instance, description, app=app, promote=promote
            )
            return True

    @classmethod
    def _record_app_description(cls, connection, instance, description, *, app=None, promote=False):
        previous = connection.execute(
            "SELECT app_contract FROM deployment WHERE instance=?", (instance,)
        ).fetchone()
        supervisor_port = description.ports.get("supervisor")
        if supervisor_port is None:
            supervisor_port = description.ports.get("tilt")
        connection.execute(
            "UPDATE deployment SET namespace=?, release=?, app_host=?, base_url=?, "
            "recorded_ingress_url=?, databases=?, ports=?, qdrant=?, app=COALESCE(?, app), "
            "app_contract=1, legacy_ingress_url=NULL, "
            "product_db=NULL, lash_db=NULL, control_plane_port=NULL, "
            "tilt_port=COALESCE(?,tilt_port) "
            "WHERE instance=?",
            (
                description.namespace,
                description.release,
                description.app_host,
                description.base_url,
                description.ingress_url,
                json.dumps(description.databases),
                json.dumps(description.ports),
                json.dumps(description.qdrant),
                app,
                supervisor_port,
                instance,
            ),
        )
        cls._update_unknown(connection, instance, clear=("describe",))
        if promote and previous is not None and previous["app_contract"] != 1:
            cls._append_event(
                connection,
                "deployment.promoted",
                instance,
                "supported cobox.yaml and describe matches recorded resources",
            )

    @staticmethod
    def _update_unknown(connection, instance, *, clear=(), add=None):
        row = connection.execute(
            "SELECT adapter_unknown_sources FROM deployment WHERE instance=?",
            (instance,),
        ).fetchone()
        if row is None:
            return {}
        sources = json.loads(row["adapter_unknown_sources"])
        for source in clear:
            sources.pop(source, None)
            connection.execute(
                "DELETE FROM event_dedup WHERE subject=? AND scope=? "
                "AND kind IN ('deployment.adapter_unknown','adapter.unknown')",
                (instance, source),
            )
        if add:
            sources.update(add)
        connection.execute(
            "UPDATE deployment SET adapter_unknown=?,adapter_unknown_sources=? WHERE instance=?",
            (bool(sources), json.dumps(sources), instance),
        )
        return sources

    def clear_adapter_unknown(self, instance, *sources):
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            return self._update_unknown(connection, instance, clear=sources)

    def record_app_ready(self, instance, answer, *, preserve_failure=False):
        observed_at = None
        with attempts.recording():
            observed_at = attempts.now()
        changed = False
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            before_row = connection.execute(
                "SELECT state, revision, readiness_state, waiting, readiness_reason, "
                "readiness_failure, adapter_unknown, notes "
                "FROM deployment WHERE instance=?",
                (instance,),
            ).fetchone()
            before = tuple(before_row) if before_row is not None else None
            sources = self._update_unknown(connection, instance, clear=("ready",))
            observed = connection.execute(
                "UPDATE deployment SET "
                "readiness_checked_at=?,readiness_boot_id=?,readiness_state=?,waiting=?,"
                "readiness_reason=? "
                "WHERE instance=? AND app_contract=1 RETURNING uid",
                (
                    timestamp(),
                    daemon_leases.boot_id(),
                    answer.state,
                    answer.waiting,
                    answer.reason,
                    instance,
                ),
            ).fetchone()
            if not sources and not preserve_failure:
                # Without a start job, any readable answer can clear the verdict.
                # A serving job needs ready; a terminal supervisor cannot recover.
                connection.execute(
                    "UPDATE deployment SET readiness_failure=NULL WHERE instance=? "
                    "AND state='starting' AND readiness_failure IS NOT NULL "
                    "AND (?='ready' OR deploy_unit_name IS NOT NULL) "
                    "AND NOT EXISTS (SELECT 1 FROM job WHERE "
                    "job.deployment_instance=deployment.instance "
                    "AND job.unit_name=deployment.unit_name "
                    "AND (?!='ready' OR job.slot_released_at IS NULL "
                    "OR job.state IN ('succeeded','failed','cancelled')))",
                    (instance, answer.state, answer.state),
                )
                # A stopped start needs lifecycle repair once answers recover.
                # A serving supervisor keeps its leases while still unfinished.
                recovered = connection.execute(
                    "UPDATE deployment SET state='degraded',notes=readiness_failure "
                    "WHERE instance=? "
                    "AND state='starting' AND readiness_failure IS NOT NULL "
                    "AND NOT EXISTS (SELECT 1 FROM job WHERE "
                    "job.deployment_instance=deployment.instance "
                    "AND job.unit_name=deployment.unit_name "
                    "AND job.slot_released_at IS NOT NULL "
                    "AND job.state NOT IN ('succeeded','failed','cancelled')) "
                    "RETURNING readiness_failure",
                    (instance,),
                ).fetchone()
                if recovered:
                    connection.execute(
                        "UPDATE lease SET released_at=? WHERE deployment_instance=? "
                        "AND released_at IS NULL",
                        (timestamp(), instance),
                    )
                    self._append_event(
                        connection, "deployment.degraded", instance, recovered["readiness_failure"]
                    )
                connection.execute(
                    "UPDATE deployment SET configuration_fingerprint=?,configuration_default=?,"
                    "revision=COALESCE(?,revision),build_identity=COALESCE(?,build_identity) "
                    "WHERE instance=? AND app_contract=1",
                    (
                        answer.configuration_fingerprint,
                        answer.configuration_default,
                        answer.revision,
                        answer.build_identity,
                        instance,
                    ),
                )
            after_row = connection.execute(
                "SELECT state, revision, readiness_state, waiting, readiness_reason, "
                "readiness_failure, adapter_unknown, notes "
                "FROM deployment WHERE instance=?",
                (instance,),
            ).fetchone()
            after = tuple(after_row) if after_row is not None else None
            changed = before != after

        with attempts.recording():
            attempts.observe_ready(
                self.database,
                instance,
                answer,
                at=observed_at,
                uid=observed["uid"] if observed else None,
            )
        if changed:
            wake.signal_ledger(self, "state", scope=f"dep:{instance}")

    def record_readiness_wait(self, instance, reason):
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            changed = connection.execute(
                "UPDATE deployment SET notes=? WHERE instance=? "
                "AND state='starting' AND notes IS NOT ?",
                (reason, instance, reason),
            ).rowcount
            if changed and reason is not None:
                self._append_event_if_changed(
                    connection, "deployment.readiness_wait", instance, reason
                )
        if changed:
            wake.signal_ledger(self, "state", scope=f"dep:{instance}")

    def begin_readiness_wait(self, instance, *, preserve_failure=False):
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET readiness_failure=CASE WHEN ? THEN readiness_failure "
                "ELSE NULL END,waiting=NULL,readiness_reason=NULL "
                "WHERE instance=?",
                (preserve_failure, instance),
            )

    def record_readiness_failure(self, instance, reason, *, degrade=False, expected=None):
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if (
                not row
                or row["state"] in {"gone", "paused"}
                or (expected is not None and row["uid"] != expected.uid)
            ):
                return
            connection.execute(
                "UPDATE deployment SET readiness_failure=?, "
                "state=CASE WHEN ? AND state IN ('starting','ready','degraded') "
                "AND adapter_unknown=0 "
                "THEN 'degraded' ELSE state END WHERE instance=?",
                (reason, degrade, instance),
            )
            if row["readiness_failure"] != reason:
                self._append_event(connection, "deployment.readiness_failed", instance, reason)
        wake.signal_ledger(self, "state", scope=f"dep:{instance}")

    def mark_legacy(self, instance, reason="no supported cobox.yaml"):
        with self.database.transaction() as connection:
            changed = connection.execute(
                "UPDATE deployment SET app_contract=NULL WHERE instance=? "
                "AND app_contract IS NOT NULL AND state NOT IN ('stopping', 'gone')",
                (instance,),
            ).rowcount
            if changed:
                self._append_event(connection, "deployment.legacy", instance, reason)

    def note_adapter_unknown(self, instance, reason, *, source=None):
        source = source or " ".join(getattr(reason, "subcommand", [])) or "adapter"
        message = getattr(reason, "reason", str(reason))
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._update_unknown(connection, instance, add={source: message})
            if source in {"ready", "manifest"}:
                connection.execute(
                    "UPDATE deployment SET waiting=NULL WHERE instance=?", (instance,)
                )
            self._append_event_if_changed(
                connection,
                "deployment.adapter_unknown",
                instance,
                message,
                comparison_key=message,
                scope=source,
            )
        wake.signal_ledger(self, "state", scope=f"dep:{instance}")

    @classmethod
    def _append_event_if_changed(
        cls,
        connection,
        kind,
        subject,
        message,
        *,
        comparison_keys=(),
        comparison_key=None,
        scope="",
    ):
        if comparison_key is None:
            data = json.loads(message) if comparison_keys else None
            comparison_key = (
                json.dumps([data.get(key) for key in comparison_keys])
                if comparison_keys
                else message
            )
        previous = connection.execute(
            "SELECT comparison_key FROM event_dedup WHERE subject=? AND kind=? AND scope=?",
            (subject, kind, scope),
        ).fetchone()
        if previous and previous["comparison_key"] == comparison_key:
            return False
        cls._append_event(connection, kind, subject, message)
        event_id = connection.execute("SELECT last_insert_rowid()").fetchone()[0]
        connection.execute(
            "INSERT INTO event_dedup(subject,kind,scope,comparison_key,event_id) "
            "VALUES (?,?,?,?,?) "
            "ON CONFLICT(subject,kind,scope) DO UPDATE SET "
            "comparison_key=excluded.comparison_key,event_id=excluded.event_id",
            (subject, kind, scope, comparison_key, event_id),
        )
        return True

    def append_event_if_changed(
        self, kind, subject, message, *, comparison_keys=(), comparison_key=None, scope=""
    ):
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            return self._append_event_if_changed(
                connection,
                kind,
                subject,
                message,
                comparison_keys=comparison_keys,
                comparison_key=comparison_key,
                scope=scope,
            )

    def record_provision_namespace(self, instance, namespace):
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT uid FROM deployment WHERE instance=? AND state='starting' AND namespace=''",
                (instance,),
            ).fetchone()
            if row is None or not row["uid"]:
                raise LedgerError("deployment is no longer an unstarted request")
            connection.execute(
                "INSERT INTO deployment_provision_namespace VALUES (?,?,?) "
                "ON CONFLICT(deployment_instance) DO UPDATE SET "
                "deployment_uid=excluded.deployment_uid, namespace=excluded.namespace",
                (instance, row["uid"], namespace),
            )

    def record_provision_database(self, instance, name):
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET provision_databases="
                "json_insert(provision_databases,'$[#]',?) "
                "WHERE instance=? AND namespace='' AND state='starting'",
                (name, instance),
            )

    def record_fork_intent(
        self, instance, app, fork_tool, *, deployment_uid=None, gated=False
    ) -> str:
        """Record a fork intent before the fork tool runs; a crash then leaves it to report."""
        pid = os.getpid()
        intent = uuid.uuid4().hex
        with self.database.transaction() as connection:
            connection.execute(
                "INSERT INTO fork_intent(id,instance,app,fork_tool,deployment_uid,pid,"
                "process_start,boot_id,recorded_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    intent,
                    instance,
                    app,
                    fork_tool,
                    deployment_uid,
                    pid,
                    daemon_leases.process_start(pid),
                    daemon_leases.boot_id(),
                    timestamp(),
                ),
            )
            if gated:
                # Zero is a gated call whose child cannot exec yet; NULL is an
                # older writer whose unrecorded tool may outlive its caller.
                connection.execute("UPDATE fork_intent SET tool_pid=0 WHERE id=?", (intent,))
        return intent

    def bind_fork_process(self, intent, pid, start):
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fork_intent SET tool_pid=?,tool_start=? WHERE id=?",
                (pid, start, intent),
            )

    def record_fork_result(self, intent, checkout):
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fork_intent SET checkout_path=? WHERE id=?", (str(checkout), intent)
            )

    def note_fork_recovery_failure(self, intent, error):
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fork_intent SET recovery_error=? WHERE id=?", (str(error), intent)
            )

    def clear_fork_intent(self, intent: str) -> None:
        with self.database.transaction() as connection:
            connection.execute("DELETE FROM fork_intent WHERE id=?", (intent,))

    def release_fork_intent(self, intent: str) -> None:
        """The call returned without a usable fork; report it now, not when this process ends."""
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fork_intent SET pid=0, process_start='' WHERE id=?", (intent,)
            )

    def clear_fork_intents(self, instance: str, app: str, fork_tool: str) -> None:
        """Clear only the recorded incarnation's completed create call."""
        with self.database.transaction() as connection:
            connection.execute(
                "DELETE FROM fork_intent WHERE instance=? AND app=? AND fork_tool=? "
                "AND (deployment_uid, checkout_path) IN "
                "(SELECT uid, checkout_path FROM deployment WHERE instance=?)",
                (instance, app, fork_tool, instance),
            )

    def list_fork_intents(self) -> list[dict[str, Any]]:
        """All outstanding fork calls, including ones still running."""
        with self.database.transaction() as connection:
            intents = connection.execute(
                "SELECT * FROM fork_intent ORDER BY recorded_at, id"
            ).fetchall()
        return [dict(row) for row in intents]

    def interrupted_fork_intents(self) -> list[dict[str, Any]]:
        """Outstanding intents whose recorded caller and tool no longer run."""
        # A name never covers an intent for another incarnation or another tool.
        return [row for row in self.list_fork_intents() if not fork_intent_in_flight(row)]

    def get_fork_intent(self, intent: str) -> dict[str, Any] | None:
        """Fresh process evidence; recovery reads this under the deployment lock."""
        with self.database.transaction() as connection:
            row = connection.execute("SELECT * FROM fork_intent WHERE id=?", (intent,)).fetchone()
        return dict(row) if row else None

    def record_volume_intent(
        self,
        *,
        kind: str,
        owner_id: str,
        instance: str | None,
        volume_name: str,
        cow_root: Path | str,
        driver: str,
        wrapper_path: Path | str,
        source_fixture_id: str | None = None,
    ) -> str:
        """Record a volume creation/clone/capture intent before touching the filesystem."""
        pid = os.getpid()
        intent_id = uuid.uuid4().hex
        with self.database.transaction() as connection:
            connection.execute(
                "INSERT INTO volume_intent("
                "id,kind,owner_id,instance,volume_name,cow_root,driver,wrapper_path,"
                "source_fixture_id,pid,process_start,boot_id,recorded_at"
                ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    intent_id,
                    kind,
                    owner_id,
                    instance,
                    volume_name,
                    str(cow_root),
                    driver,
                    str(wrapper_path),
                    source_fixture_id,
                    pid,
                    daemon_leases.process_start(pid) or "",
                    daemon_leases.boot_id(),
                    timestamp(),
                ),
            )
        return intent_id

    def clear_volume_intent(self, intent_id: str) -> None:
        with self.database.transaction() as connection:
            connection.execute("DELETE FROM volume_intent WHERE id=?", (intent_id,))

    def get_volume_intent(self, intent_id: str) -> dict[str, Any] | None:
        with self.database.transaction() as connection:
            if not _has_table(connection, "volume_intent"):
                return None
            row = connection.execute(
                "SELECT * FROM volume_intent WHERE id=?", (intent_id,)
            ).fetchone()
        return dict(row) if row else None

    def list_volume_intents(self) -> list[dict[str, Any]]:
        with self.database.transaction() as connection:
            if not _has_table(connection, "volume_intent"):
                return []
            rows = connection.execute(
                "SELECT * FROM volume_intent ORDER BY recorded_at, id"
            ).fetchall()
        return [dict(row) for row in rows]

    def interrupted_volume_intents(self) -> list[dict[str, Any]]:
        return [row for row in self.list_volume_intents() if not volume_intent_in_flight(row)]

    def record_deployment_volume(
        self,
        *,
        deployment_instance: str,
        deployment_uid: str,
        volume_name: str,
        mount_path: str | None,
        cow_root: str,
        driver: str,
        path: str,
        data_path: str,
        size_bytes: int | None,
        file_count: int | None,
        source_fixture_id: str | None,
        backend: str,
        warning: str | None = None,
        zfs_dataset: str | None = None,
    ) -> dict[str, Any]:
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute(
                "INSERT INTO deployment_volume("
                "deployment_instance,deployment_uid,volume_name,mount_path,cow_root,driver,"
                "path,data_path,size_bytes,file_count,source_fixture_id,backend,warning,"
                "zfs_dataset,created_at"
                ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(deployment_uid, volume_name) DO UPDATE SET "
                "deployment_instance=excluded.deployment_instance,"
                "mount_path=excluded.mount_path,cow_root=excluded.cow_root,"
                "driver=excluded.driver,path=excluded.path,data_path=excluded.data_path,"
                "size_bytes=excluded.size_bytes,file_count=excluded.file_count,"
                "source_fixture_id=excluded.source_fixture_id,backend=excluded.backend,"
                "warning=excluded.warning,zfs_dataset=excluded.zfs_dataset",
                (
                    deployment_instance,
                    deployment_uid,
                    volume_name,
                    mount_path,
                    cow_root,
                    driver,
                    path,
                    data_path,
                    size_bytes,
                    file_count,
                    source_fixture_id,
                    backend,
                    warning,
                    zfs_dataset,
                    now,
                ),
            )
            row = connection.execute(
                "SELECT * FROM deployment_volume WHERE deployment_uid=? AND volume_name=?",
                (deployment_uid, volume_name),
            ).fetchone()
        return dict(row)

    def list_deployment_volumes(self, deployment_uid: str | None) -> dict[str, dict[str, Any]]:
        if not deployment_uid:
            return {}
        with self.database.transaction() as connection:
            if not _has_table(connection, "deployment_volume"):
                return {}
            rows = connection.execute(
                "SELECT * FROM deployment_volume WHERE deployment_uid=? ORDER BY volume_name",
                (deployment_uid,),
            ).fetchall()
        return {row["volume_name"]: dict(row) for row in rows}

    def list_all_deployment_volumes(self) -> list[dict[str, Any]]:
        with self.database.transaction() as connection:
            if not _has_table(connection, "deployment_volume"):
                return []
            rows = connection.execute(
                "SELECT * FROM deployment_volume ORDER BY deployment_uid, volume_name"
            ).fetchall()
        return [dict(row) for row in rows]

    def delete_deployment_volume(self, deployment_uid: str, volume_name: str) -> None:
        with self.database.transaction() as connection:
            if not _has_table(connection, "deployment_volume"):
                return
            connection.execute(
                "DELETE FROM deployment_volume WHERE deployment_uid=? AND volume_name=?",
                (deployment_uid, volume_name),
            )

    def record_fixture_volume(
        self,
        *,
        fixture_id: str,
        volume_name: str,
        mount_path: str | None,
        cow_root: str,
        driver: str,
        path: str,
        data_path: str,
        size_bytes: int,
        file_count: int,
        backend: str,
        immutability: str,
        warning: str | None = None,
        zfs_snapshot: str | None = None,
    ) -> dict[str, Any]:
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute(
                "INSERT INTO fixture_volume("
                "fixture_id,volume_name,mount_path,cow_root,driver,path,data_path,"
                "size_bytes,file_count,backend,immutability,warning,zfs_snapshot,created_at"
                ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(fixture_id, volume_name) DO UPDATE SET "
                "mount_path=excluded.mount_path,cow_root=excluded.cow_root,"
                "driver=excluded.driver,path=excluded.path,data_path=excluded.data_path,"
                "size_bytes=excluded.size_bytes,file_count=excluded.file_count,"
                "backend=excluded.backend,immutability=excluded.immutability,"
                "warning=excluded.warning,zfs_snapshot=excluded.zfs_snapshot",
                (
                    fixture_id,
                    volume_name,
                    mount_path,
                    cow_root,
                    driver,
                    path,
                    data_path,
                    size_bytes,
                    file_count,
                    backend,
                    immutability,
                    warning,
                    zfs_snapshot,
                    now,
                ),
            )
            row = connection.execute(
                "SELECT * FROM fixture_volume WHERE fixture_id=? AND volume_name=?",
                (fixture_id, volume_name),
            ).fetchone()
        return dict(row)

    def list_fixture_volumes(self, fixture_id: str) -> dict[str, dict[str, Any]]:
        with self.database.transaction() as connection:
            if not _has_table(connection, "fixture_volume"):
                return {}
            rows = connection.execute(
                "SELECT * FROM fixture_volume WHERE fixture_id=? ORDER BY volume_name",
                (fixture_id,),
            ).fetchall()
        return {row["volume_name"]: dict(row) for row in rows}

    def list_all_fixture_volumes(self) -> list[dict[str, Any]]:
        with self.database.transaction() as connection:
            if not _has_table(connection, "fixture_volume"):
                return []
            rows = connection.execute(
                "SELECT * FROM fixture_volume ORDER BY fixture_id, volume_name"
            ).fetchall()
        return [dict(row) for row in rows]

    def delete_fixture_volume(self, fixture_id: str, volume_name: str) -> None:
        with self.database.transaction() as connection:
            if not _has_table(connection, "fixture_volume"):
                return
            connection.execute(
                "DELETE FROM fixture_volume WHERE fixture_id=? AND volume_name=?",
                (fixture_id, volume_name),
            )

    def recorded_cow_roots(self) -> list[Path]:
        roots: set[Path] = set()
        with self.database.transaction() as connection:
            for table in ("deployment_volume", "fixture_volume", "volume_intent"):
                if not _has_table(connection, table):
                    continue
                for row in connection.execute(f"SELECT DISTINCT cow_root FROM {table}"):
                    if row[0]:
                        roots.add(Path(row[0]))
        return sorted(roots)

    def forget_fork_intents(self, instance: str, *, exclude: Iterable[str] = ()) -> bool:
        """Drop interrupted fork intents once a person has checked for the fork by hand."""
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            intents = [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM fork_intent WHERE instance=?", (instance,)
                ).fetchall()
            ]
            if any(fork_intent_in_flight(item) for item in intents):
                raise LedgerError(
                    f"fork call for {instance} can still complete; wait for it to end; "
                    "next: cobox gc --dry-run"
                )
            intents = [item for item in intents if item["id"] not in exclude]
            if not intents:
                return False
            for item in intents:
                connection.execute("DELETE FROM fork_intent WHERE id=?", (item["id"],))
            self._append_event(
                connection,
                "deployment.forgotten",
                instance,
                "removed the fork intent of an interrupted fork call",
            )
        return True

    @staticmethod
    def _fork_uid(connection, instance, checkout, app, tool):
        row = connection.execute(
            "SELECT deployment_uid FROM fork_intent WHERE instance=? AND checkout_path=? "
            "AND app=? AND fork_tool=? ORDER BY rowid DESC LIMIT 1",
            (instance, str(checkout), app, tool),
        ).fetchone()
        return row[0] if row else None

    def record_provision_checkout(
        self,
        instance,
        unit,
        checkout,
        *,
        fork_created,
        owner,
        revision,
        app,
        fork_tool,
        fixture_build_job_id=None,
        runtime="kubernetes",
        stores=None,
    ):
        stores = stores or {}
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not fork_created:
                _refuse_shared_checkout(connection, instance, str(checkout))
            if row is None or row["state"] == "gone":
                connection.execute("DELETE FROM event_dedup WHERE subject=?", (instance,))
                connection.execute(
                    "DELETE FROM fixture_build_deployment WHERE deployment_instance=?", (instance,)
                )
                connection.execute(
                    "INSERT INTO deployment(instance,namespace,release,checkout_path,kind,state,"
                    "owner,app_host,base_url,created_at,checkout_revision,app_contract,app,"
                    "fork_created,fork_tool,deploy_unit_name,uid,runtime,postgres_store,"
                    "qdrant_store) "
                    "VALUES (?, '', '', ?, 'cobox', 'starting', ?, '', '', ?, ?, 1, "
                    "?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(instance) DO UPDATE SET namespace='',release='',state='starting',"
                    "checkout_path=excluded.checkout_path,checkout_revision=excluded.checkout_revision,"
                    "created_at=excluded.created_at,owner=excluded.owner,kind='cobox',app_contract=1,"
                    "app=excluded.app,fork_created=excluded.fork_created,fork_tool=excluded.fork_tool,"
                    "uid=excluded.uid,deploy_unit_name=excluded.deploy_unit_name,runtime=excluded.runtime,"
                    "postgres_store=excluded.postgres_store,qdrant_store=excluded.qdrant_store,"
                    "ready_at=NULL,last_seen_at=NULL,"
                    "adapter_unknown=0,adapter_unknown_sources='{}',readiness_state=NULL,"
                    "waiting=NULL,readiness_failure=NULL,readiness_reason=NULL,"
                    "unit_name=NULL,notes=NULL,databases='{}',ports='{}',qdrant=NULL,provision_databases='[]'",
                    (
                        instance,
                        str(checkout),
                        owner,
                        timestamp(),
                        revision,
                        app,
                        fork_created,
                        fork_tool,
                        unit,
                        (
                            self._fork_uid(connection, instance, checkout, app, fork_tool)
                            if fork_created
                            else None
                        )
                        or uuid.uuid4().hex,
                        runtime,
                        stores.get("postgres_store"),
                        stores.get("qdrant_store"),
                    ),
                )
            elif (
                row["state"] == "starting"
                and not row["namespace"]
                and row["deploy_unit_name"] == unit
            ):
                connection.execute(
                    "UPDATE deployment SET checkout_path=?,fork_created=?,fork_tool=?,runtime=?,"
                    "postgres_store=?,qdrant_store=? WHERE instance=?",
                    (
                        str(checkout),
                        fork_created,
                        fork_tool,
                        runtime,
                        stores.get("postgres_store"),
                        stores.get("qdrant_store"),
                        instance,
                    ),
                )
            else:
                raise LedgerError("deployment changed before recording its checkout")
            if fixture_build_job_id is not None:
                fixture = connection.execute(
                    "SELECT id FROM fixture WHERE job_id=? AND built_from_instance=? "
                    "AND state='building' AND provenance='build'",
                    (fixture_build_job_id, instance),
                ).fetchone()
                if fixture is None:
                    raise LedgerError("fixture build claim is stale")
                connection.execute(
                    "INSERT INTO fixture_build_deployment(deployment_instance,fixture_id,job_id) "
                    "VALUES (?,?,?) ON CONFLICT(deployment_instance) DO UPDATE SET "
                    "fixture_id=excluded.fixture_id,job_id=excluded.job_id",
                    (instance, fixture["id"], fixture_build_job_id),
                )

    def build_deployment_job(self, instance):
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT job_id FROM fixture_build_deployment WHERE deployment_instance=?",
                (instance,),
            ).fetchone()
            return row["job_id"] if row else None

    def clear_event_dedup(self, subject, *, kinds=(), scope=None):
        with self.database.transaction() as connection:
            query = "DELETE FROM event_dedup WHERE subject=?"
            args = [subject]
            if kinds:
                query += " AND kind IN (" + ",".join("?" for _ in kinds) + ")"
                args.extend(kinds)
            if scope is not None:
                query += " AND scope=?"
                args.append(scope)
            connection.execute(query, args)

    def reserve_provision_ports(self, instance, ports):
        from cobox.core.ports import require_available

        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = [dict(row) for row in connection.execute("SELECT * FROM deployment")]
            for row in rows:
                row["ports"] = json.loads(row["ports"])
            require_available(instance, ports, rows)
            supervisor_port = ports.get("supervisor")
            if supervisor_port is None:
                supervisor_port = ports.get("tilt")
            connection.execute(
                "UPDATE deployment SET ports=?,tilt_port=COALESCE(?,tilt_port) "
                "WHERE instance=? AND namespace='' "
                "AND state='starting'",
                (json.dumps(ports), supervisor_port, instance),
            )

    def record_stack_process(self, instance, pid, command):
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET tilt_pid=?, stack_command=? WHERE instance=?",
                (pid, json.dumps(command) if command else None, instance),
            )

    def record_retarget_progress(self, instance, unit, progress):
        with self.database.transaction() as connection:
            changed = connection.execute(
                "UPDATE deployment SET retarget_progress=? WHERE instance=? "
                "AND state='stopping' AND deploy_unit_name=? AND notes='retarget requested'",
                (json.dumps(progress), instance, unit),
            ).rowcount
            if not changed:
                raise LedgerError("retarget claim changed before recording progress")

    def touch_last_used(self, instance: str, *, at: str | None = None) -> None:
        """Record use by a resume or retarget without treating discovery as use."""
        with self.database.transaction() as connection:
            self._touch_deployment(connection, instance, at or timestamp())

    def append_event(self, kind: str, subject: str, message: str, *, at: str | None = None) -> None:
        with self.database.transaction() as connection:
            self._append_event(connection, kind, subject, message, at=at)

    @staticmethod
    def _append_event(connection, kind: str, subject: str, message: str, *, at=None) -> None:
        connection.execute(
            "INSERT INTO event(ts, kind, subject, message) VALUES (?, ?, ?, ?)",
            (at or timestamp(), kind, subject, message),
        )

    def register_deployment(
        self,
        instance: str,
        checkout_path: str,
        owner: str,
        *,
        supervisor_port: int | None = None,
        protected: bool = False,
        build_mode: str = "unknown",
        description=None,
        app: str | None = None,
        stores: Mapping[str, str | None] | None = None,
    ) -> Deployment:
        if not INSTANCE_RE.fullmatch(instance):
            raise LedgerError("instance must be lowercase [a-z0-9-] and at most 14 characters")
        now = timestamp()
        namespace = description.namespace if description else ""
        release = description.release if description else ""
        app_host = description.app_host if description else ""
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                "SELECT * FROM deployment WHERE instance = ?", (instance,)
            ).fetchone()
            if existing and existing["kind"] == "cobox":
                raise LedgerError("cobox-managed deployments cannot be replaced by register")
            if description is None and existing:
                namespace, release, app_host = (
                    existing[key] for key in ("namespace", "release", "app_host")
                )
            connection.execute(
                """
                INSERT INTO deployment(
                    instance, namespace, release, checkout_path, kind, state, owner, protected,
                    tilt_port, app_host, base_url, keep_data, created_at, build_mode
                ) VALUES (?, ?, ?, ?, 'registered', 'unknown', ?, ?, ?, ?, ?, 0, ?, ?)
                ON CONFLICT(instance) DO UPDATE SET
                    namespace=excluded.namespace,
                    release=excluded.release,
                    checkout_path=excluded.checkout_path,
                    kind='registered',
                    tilt_pid=NULL,
                    notes=CASE WHEN notes LIKE 'destroy failed%' THEN NULL ELSE notes END,
                    state=CASE WHEN notes LIKE 'destroy failed%' THEN 'unknown' ELSE state END,
                    owner=excluded.owner,
                    protected=excluded.protected,
                    tilt_port=COALESCE(excluded.tilt_port, deployment.tilt_port),
                    app_host=excluded.app_host,
                    base_url=excluded.base_url,
                    build_mode=excluded.build_mode
                """,
                (
                    instance,
                    namespace,
                    release,
                    checkout_path,
                    owner or "unknown",
                    int(protected),
                    supervisor_port,
                    app_host,
                    description.base_url
                    if description
                    else (existing["base_url"] if existing else ""),
                    now,
                    build_mode,
                ),
            )
            columns = {column[1] for column in connection.execute("PRAGMA table_info(deployment)")}
            if (
                stores
                and "postgres_store" in columns
                and (existing is None or existing["state"] == "gone")
            ):
                # A new stack takes the app's binding. A live row keeps its stores, including a
                # NULL one, which is the kind's default store and must not move.
                # A new stack under a gone row's name abandons the kept-data claim, as a new
                # cobox deployment does.
                connection.execute(
                    "UPDATE deployment SET postgres_store=?, qdrant_store=?, "
                    "keep_data=CASE WHEN state='gone' THEN 0 ELSE keep_data END WHERE instance=?",
                    (stores.get("postgres_store"), stores.get("qdrant_store"), instance),
                )
            # Legacy migration tests exercise this writer against pre-contract schemas.
            if "stack_command" in columns:
                connection.execute(
                    "UPDATE deployment SET stack_command=NULL WHERE instance=?", (instance,)
                )
            action = "updated" if existing else "registered"
            self._append_event(
                connection,
                f"deployment.{action}",
                instance,
                f"{action} by {owner or 'unknown'} from {checkout_path}",
                at=now,
            )
        if description is not None:
            self.record_app_description(instance, description, app=app)
        return self.get_deployment(instance)

    def create_cobox_deployment(
        self,
        instance: str,
        checkout_path: str,
        owner: str,
        *,
        revision: str,
        branch: str | None = None,
        head_commit: str | None = None,
        pushed: bool | None = None,
        pr_number: int | None = None,
        unit_name: str,
        databases: Mapping[str, str] | None = None,
        fork_created: bool = False,
        fork_tool: str | None = None,
        fixture_id: str | None = None,
        fixture_state_path: str | None = None,
        target_migrations_tree: str | None = None,
        target_identity: str | None = None,
        protected: bool = False,
        deploy_unit_name: str | None = None,
        fixture_build_job_id: str | None = None,
        build_mode: str = "fastbuild",
        runtime: str | None = None,
        stores: Mapping[str, str] | None = None,
        description=None,
        app: str | None = None,
        app_contract: int | None = None,
        exclusive_checkout: bool = False,
        source: str | Path | None = None,
    ) -> Deployment:
        if not INSTANCE_RE.fullmatch(instance):
            raise LedgerError("instance must be lowercase [a-z0-9-] and at most 14 characters")
        if app_contract is not None and app_contract != 1:
            raise LedgerError("unsupported app contract")
        now = timestamp()
        namespace = description.namespace if description else ""
        release = description.release if description else ""
        app_host = description.app_host if description else ""
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                "SELECT state, kind, deploy_unit_name, namespace, checkout_path, owner, uid, "
                "fork_created "
                "FROM deployment WHERE instance=?",
                (instance,),
            ).fetchone()
            if (
                existing
                and existing["state"] != "gone"
                and not (
                    existing["state"] == "starting"
                    and not existing["namespace"]
                    and existing["deploy_unit_name"] == deploy_unit_name
                    and (
                        deploy_unit_name
                        or (
                            existing["checkout_path"] == checkout_path
                            and existing["owner"] == owner
                        )
                    )
                )
            ):
                if existing["kind"] == "cobox" and not existing["fork_created"]:
                    command = fresh_deploy_command(
                        revision,
                        source or checkout_path or existing["checkout_path"],
                        fixture_id,
                        release=build_mode == "release",
                    )
                    raise DeploymentExists(
                        f"deployment {instance!r} cannot be retargeted: caller_checkout: "
                        f"{CALLER_CHECKOUT_RETARGET_REASON}; next: {command}"
                    )
                raise DeploymentExists(
                    f"deployment {instance!r} already exists; next: cobox destroy {instance}"
                )
            # A deploy request claims its checkout: the claim and its refusal are one decision.
            if exclusive_checkout:
                _refuse_shared_checkout(connection, instance, checkout_path)
            if description is not None:
                from cobox.core.ports import require_available

                recorded = [
                    _deployment(row, ()).as_dict()
                    for row in connection.execute("SELECT * FROM deployment").fetchall()
                ]
                require_available(instance, description.ports, recorded)
            connection.execute(
                "DELETE FROM deployment_pause WHERE deployment_instance=?", (instance,)
            )
            connection.execute(
                """
                INSERT INTO deployment(
                    instance, namespace, release, checkout_path, checkout_revision, branch, kind,
                    state, owner, protected, unit_name, app_host, base_url,
                    fixture_id, fixture_state_path, keep_data, created_at, notes, fork_created,
                    revision, build_identity, target_migrations_tree, target_identity,
                    configuration_fingerprint, deploy_unit_name, fork_tool, build_mode
                ) VALUES (?, ?, ?, ?, ?, ?, 'cobox', 'starting', ?, ?, ?, ?, ?, ?, ?, 0,
                          ?, 'waiting for readiness', ?, NULL, NULL, ?, ?, NULL, ?, ?, ?)
                ON CONFLICT(instance) DO UPDATE SET
                    namespace=excluded.namespace,
                    release=excluded.release,
                    checkout_path=excluded.checkout_path,
                    revision=NULL,
                    checkout_revision=excluded.checkout_revision,
                    build_identity=NULL,
                    configuration_fingerprint=NULL,
                    branch=excluded.branch,
                    kind='cobox',
                    state='starting',
                    tilt_attached=1,
                    retained_fixture_id=NULL,
                    expires_at=NULL,
                    pinned=CASE WHEN deployment.state='gone' THEN 0 ELSE deployment.pinned END,
                    pin_changed_at=CASE WHEN deployment.state='gone'
                        THEN NULL ELSE deployment.pin_changed_at END,
                    pin_changed_by=CASE WHEN deployment.state='gone'
                        THEN NULL ELSE deployment.pin_changed_by END,
                    owner=excluded.owner,
                    protected=excluded.protected,
                    tilt_pid=NULL,
                    control_plane_port=NULL,
                    product_db=NULL,
                    lash_db=NULL,
                    unit_name=excluded.unit_name,
                    app_host=excluded.app_host,
                    base_url=excluded.base_url,
                    fixture_id=excluded.fixture_id,
                    fixture_state_path=excluded.fixture_state_path,
                    target_migrations_tree=excluded.target_migrations_tree,
                    target_identity=excluded.target_identity,
                    keep_data=0,
                    provision_databases=CASE WHEN deployment.state='gone' THEN '[]'
                        ELSE deployment.provision_databases END,
                    created_at=excluded.created_at,
                    last_used_at=excluded.created_at,
                    last_seen_at=NULL,
                    ready_at=NULL,
                    notes=excluded.notes,
                    fork_created=excluded.fork_created,
                    fork_tool=excluded.fork_tool,
                    deploy_unit_name=excluded.deploy_unit_name,
                    build_mode=excluded.build_mode
                """,
                (
                    instance,
                    namespace,
                    release,
                    checkout_path,
                    revision,
                    branch,
                    owner or "unknown",
                    int(protected),
                    unit_name,
                    app_host,
                    description.base_url if description else "",
                    fixture_id,
                    fixture_state_path,
                    now,
                    int(fork_created),
                    target_migrations_tree,
                    target_identity,
                    deploy_unit_name,
                    fork_tool if fork_created else None,
                    build_mode,
                ),
            )
            if runtime is not None:
                connection.execute(
                    "UPDATE deployment SET runtime=? WHERE instance=?", (runtime, instance)
                )
            # The stores every later database and Qdrant effect on this row goes to (ADR 0023).
            connection.execute(
                "UPDATE deployment SET postgres_store=?, qdrant_store=? WHERE instance=?",
                (
                    (stores or {}).get("postgres_store"),
                    (stores or {}).get("qdrant_store"),
                    instance,
                ),
            )
            connection.execute(
                "UPDATE deployment SET uid=?, taken_from_daemon=NULL, taken_from_incarnation=NULL, "
                "takeover_abandoned=NULL "
                "WHERE instance=?",
                (
                    existing["uid"]
                    if existing and existing["state"] != "gone"
                    else uuid.uuid4().hex,
                    instance,
                ),
            )
            connection.execute(
                "UPDATE deployment SET head_commit=?, pushed=?, pr_number=? WHERE instance=?",
                (head_commit, pushed, pr_number, instance),
            )
            incarnation = connection.execute(
                "SELECT uid FROM deployment WHERE instance=?", (instance,)
            ).fetchone()[0]
            attempts.bind_work(
                connection,
                instance=instance,
                deployment_uid=incarnation,
                deploy_unit_name=deploy_unit_name,
                **({"fixture_id": fixture_id} if fixture_id is not None else {}),
            )
            if context := attempts.CURRENT.get():
                with attempts.recording():
                    connection.execute(
                        "UPDATE attempt SET path=? WHERE id=? AND kind='deploy' "
                        "AND finished_at IS NULL",
                        ("attach" if fixture_id else "fresh", context.id),
                    )
            connection.execute(
                "UPDATE deployment SET fixture_verification=?, fixture_verification_reason=? "
                "WHERE instance=?",
                (
                    "pending" if fixture_id else None,
                    "fixture attachment requires verification" if fixture_id else None,
                    instance,
                ),
            )
            connection.execute(
                "UPDATE deployment SET app_contract=?, app=?, adapter_unknown=0, "
                "adapter_unknown_sources='{}', readiness_state=NULL,waiting=NULL,"
                "readiness_failure=NULL,readiness_reason=NULL, legacy_ingress_url=NULL, "
                "databases=?, ports='{}', qdrant=NULL, recorded_ingress_url=NULL, "
                "configuration_default=NULL WHERE instance=?",
                (
                    1 if description is not None else app_contract,
                    app,
                    json.dumps(dict(databases or {})),
                    instance,
                ),
            )
            self._touch_deployment(connection, instance, now)
            # Reusing an instance name must never inherit the previous build's claim.
            connection.execute(
                "DELETE FROM fixture_build_deployment WHERE deployment_instance=?", (instance,)
            )
            if fixture_build_job_id is not None:
                fixture = connection.execute(
                    "SELECT id FROM fixture WHERE job_id=? AND state='building' "
                    "AND provenance='build' AND built_from_instance=?",
                    (fixture_build_job_id, instance),
                ).fetchone()
                if fixture is None:
                    raise LedgerError("fixture build job no longer owns this instance")
                connection.execute(
                    "INSERT INTO fixture_build_deployment(deployment_instance, fixture_id, job_id) "
                    "VALUES (?, ?, ?)",
                    (instance, fixture["id"], fixture_build_job_id),
                )
            self._append_event(
                connection,
                "deployment.starting",
                instance,
                f"provisioning {revision}"
                + (f" in {checkout_path}" if checkout_path else "")
                + f" for {owner or 'unknown'}",
                at=now,
            )
            if description is not None:
                self._record_app_description(connection, instance, description, app=app)
                # Registration completes this attempt's clone ownership. The adapter
                # now owns these databases, including when destroy keeps their data.
                connection.execute(
                    "UPDATE deployment SET provision_databases='[]' WHERE instance=?", (instance,)
                )
        return self.get_deployment(instance)

    def set_deployment_pin(self, instance: str, pinned: bool, owner: str) -> Deployment:
        if not owner.strip():
            raise LedgerError("pin changes require an owner")
        now = timestamp()
        verb = "pin" if pinned else "unpin"
        action = "pinned" if pinned else "unpinned"
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if row is None:
                raise LedgerError(f"deployment {instance!r} does not exist")
            if row["kind"] != "cobox":
                raise LedgerError(
                    f"cannot {verb} {row['kind']} deployment {instance!r}; "
                    "only cobox-managed deployments can be pinned"
                )
            if pinned and row["state"] == "gone":
                raise LedgerError(f"cannot pin gone deployment {instance!r}")
            connection.execute(
                "UPDATE deployment SET pinned=?, pin_changed_at=?, pin_changed_by=? "
                "WHERE instance=?",
                (int(pinned), now, owner, instance),
            )
            self._append_event(
                connection, f"deployment.{action}", instance, f"{action} by {owner}", at=now
            )
            updated = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
        wake.signal_ledger(self, "state", scope=f"dep:{instance}")
        return self._deployment(updated)

    def record_fixture_verification(
        self,
        instance: str,
        status: str,
        reason: str,
        *,
        expected: Deployment | None = None,
    ) -> None:
        """Invalidate or record verification; a failure also degrades the deployment.

        With `expected`, a changed fixture or verification value skips the write.
        A concurrent state or notes change skips degradation (for example, a pause).
        """
        if status not in {"pending", "ok", "failed"}:
            raise LedgerError(f"invalid fixture verification: {status}")
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state, notes, fixture_id, fixture_verification, adapter_unknown "
                "FROM deployment "
                "WHERE instance=?",
                (instance,),
            ).fetchone()
            if expected is not None and (
                row is None
                or (row["fixture_id"], row["fixture_verification"])
                != (expected.fixture_id, expected.fixture_verification)
            ):
                self._append_event(
                    connection,
                    "deployment.fixture_verification_skipped",
                    instance,
                    json.dumps(
                        dict(
                            expected_fixture_id=expected.fixture_id,
                            expected_verification=expected.fixture_verification,
                            current_fixture_id=row["fixture_id"] if row else None,
                            current_verification=row["fixture_verification"] if row else None,
                            target_verification=status,
                            outcome="skipped",
                        )
                    ),
                )
                return
            if row is not None and row["adapter_unknown"] and status in {"ok", "failed"}:
                self._append_event(
                    connection,
                    "deployment.fixture_verification_skipped",
                    instance,
                    "unresolved adapter evidence prevents a definitive verification",
                )
                return
            stale = (
                status == "failed"
                and expected is not None
                and row is not None
                and (row["state"], row["notes"]) != (expected.state, expected.notes)
            )
            degrade = status == "failed" and not stale
            if stale:
                self._append_event(
                    connection,
                    "deployment.state_change_skipped",
                    instance,
                    json.dumps(
                        dict(
                            reason="fixture verification failure",
                            expected_state=expected.state,
                            expected_notes=expected.notes,
                            current_state=row["state"],
                            current_notes=row["notes"],
                            target_state="degraded",
                            outcome="skipped",
                        )
                    ),
                )
            connection.execute(
                "UPDATE deployment SET fixture_verification=?, fixture_verification_reason=?, "
                "state=CASE WHEN ? THEN 'degraded' ELSE state END, "
                "notes=CASE WHEN ? THEN ? ELSE notes END WHERE instance=?",
                (status, reason, degrade, degrade, reason, instance),
            )
            self._append_event(
                connection, f"deployment.fixture_verification.{status}", instance, reason
            )

    def set_deployment_state(
        self,
        instance: str,
        state: str,
        *,
        notes: str | None = None,
        keep_data: bool | None = None,
        expected: Deployment | None = None,
        reason: str | None = None,
        destroyed_uid: str | None = None,
    ) -> Deployment:
        allowed = {"unknown", "starting", "ready", "degraded", "paused", "stopping", "gone"}
        if state not in allowed:
            raise LedgerError(f"invalid deployment state: {state}")
        if destroyed_uid is not None and state != "gone":
            raise LedgerError("a teardown receipt requires state=gone")
        if expected is not None and expected.instance != instance:
            raise LedgerError("expected deployment belongs to another instance")
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not row:
                raise LedgerError(f"deployment {instance!r} does not exist")
            if destroyed_uid is not None and (not destroyed_uid or row["uid"] != destroyed_uid):
                raise LedgerError("deployment incarnation changed during teardown")
            if state == "ready" and row["adapter_unknown"]:
                return self._deployment(row)
            # Notes distinguish pause, resume, retarget and demotion stopping claims.
            if expected is not None and (row["state"], row["notes"]) != (
                expected.state,
                expected.notes,
            ):
                self._append_event(
                    connection,
                    "deployment.state_change_skipped",
                    instance,
                    json.dumps(
                        dict(
                            reason=reason,
                            expected_state=expected.state,
                            expected_notes=expected.notes,
                            current_state=row["state"],
                            current_notes=row["notes"],
                            target_state=state,
                            outcome="skipped",
                        )
                    ),
                    at=now,
                )
                return self._deployment(row)
            blocked = fixture_readiness_reason(row)
            if blocked and (
                state == "ready"
                or (state == "degraded" and row["fixture_verification"] == "failed")
            ):
                state, notes = (
                    (
                        "starting"
                        if row["state"] == "starting" and row["fixture_verification"] != "failed"
                        else "degraded"
                    ),
                    blocked,
                )
            if state == "ready":
                # Readiness is a health fact. Only an observed attachment clears a loss.
                connection.execute(
                    "UPDATE deployment SET readiness_failure=NULL WHERE instance=?",
                    (instance,),
                )
                row = connection.execute(
                    "SELECT * FROM deployment WHERE instance=?", (instance,)
                ).fetchone()
            if state == "ready" and row["deploy_unit_name"]:
                connection.execute(
                    "UPDATE deployment SET deploy_unit_name=NULL WHERE instance=?", (instance,)
                )
                row = connection.execute(
                    "SELECT * FROM deployment WHERE instance=?", (instance,)
                ).fetchone()
            if (
                destroyed_uid is None
                and (row["state"], row["notes"]) == (state, notes)
                and (keep_data is None or bool(row["keep_data"]) == keep_data)
            ):
                return self._deployment(row)
            ready_at = now if state == "ready" else None
            connection.execute(
                """
                UPDATE deployment
                SET state=?, notes=?,
                    ready_at=CASE WHEN ? IS NOT NULL THEN ? ELSE ready_at END,
                    keep_data=COALESCE(?, keep_data),
                    tilt_pid=CASE WHEN ? = 'gone' THEN NULL ELSE tilt_pid END
                WHERE instance=?
                """,
                (
                    state,
                    notes,
                    ready_at,
                    ready_at,
                    None if keep_data is None else int(keep_data),
                    state,
                    instance,
                ),
            )
            self._append_event(
                connection,
                f"deployment.{state}",
                instance,
                notes or f"state changed from {row['state']} to {state}",
                at=now,
            )
            if destroyed_uid is not None:
                self._append_event(
                    connection,
                    "deployment.destroyed",
                    instance,
                    json.dumps({"uid": destroyed_uid}),
                    at=now,
                )
            updated = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
        if state in {"gone", "paused", "degraded"}:
            wake.signal_ledger(self, "admission", "state", scope=f"dep:{instance}")
        else:
            wake.signal_ledger(self, "state", scope=f"dep:{instance}")
        return self._deployment(updated)

    def set_supervisor_attachment(self, instance: str, attached: bool) -> Deployment:
        with self.database.transaction() as connection:
            changed = connection.execute(
                """
                UPDATE deployment SET tilt_attached=?,
                    tilt_pid=CASE WHEN ? THEN tilt_pid ELSE NULL END,
                    tilt_port=CASE WHEN ? THEN tilt_port ELSE NULL END,
                    unit_name=CASE WHEN ? THEN unit_name ELSE NULL END,
                    deploy_unit_name=CASE WHEN ? THEN deploy_unit_name ELSE NULL END
                WHERE instance=?
                """,
                (int(attached), attached, attached, attached, attached, instance),
            ).rowcount
            if not changed:
                raise LedgerError(f"deployment {instance!r} does not exist")
            self._append_event(
                connection,
                "deployment.attached" if attached else "deployment.detached",
                instance,
                "Supervisor attachment recorded by cobox",
            )
        return self.get_deployment(instance)

    def record_detached_readiness(
        self,
        instance: str,
        state: str,
        notes: str | None,
        revision: str | None,
        build_identity: str | None,
    ) -> None:
        state = "ready" if state == "ready" else "degraded"
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                """
                SELECT * FROM deployment WHERE instance=? AND kind='cobox'
                    AND tilt_attached=0 AND state IN ('starting', 'ready', 'degraded')
                """,
                (instance,),
            ).fetchone()
            if not row or placement_failed(row) or row["adapter_unknown"]:
                return
            if blocked := fixture_readiness_reason(row):
                state = "starting" if row["state"] == "starting" else "degraded"
                if row["fixture_verification"] == "failed" or not notes:
                    notes = blocked
            connection.execute(
                """
                UPDATE deployment SET state=?, notes=?, last_seen_at=?,
                    revision=COALESCE(?, revision), build_identity=COALESCE(?, build_identity),
                    ready_at=CASE WHEN ?='ready' THEN COALESCE(ready_at, ?) ELSE ready_at END
                WHERE instance=?
                """,
                (state, notes, now, revision, build_identity, state, now, instance),
            )
            if row["state"] != state:
                self._append_event(
                    connection,
                    "deployment.state",
                    instance,
                    f"detached readiness changed from {row['state']} to {state}: "
                    f"{notes or 'healthy'}",
                    at=now,
                )

    def begin_pause(
        self, instance: str, *, protected: bool = False, min_warm: str | None = None
    ) -> Deployment:
        current = self.get_deployment(instance)
        if not current.namespace or current.legacy or current.adapter_unknown:
            raise LedgerError(f"deployment {instance!r} is legacy or adapter state is unknown")
        if not current.uid:
            raise LedgerError(f"unstamped; run cobox adopt {instance}")
        protected = protected or current.protected
        now = timestamp()
        reason = None
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not row:
                raise LedgerError(f"deployment {instance!r} does not exist")
            pending = connection.execute(
                "SELECT 1 FROM deployment_pause WHERE deployment_instance=? "
                "AND completed_at IS NULL",
                (instance,),
            ).fetchone()
            leases = connection.execute(
                "SELECT id FROM lease WHERE deployment_instance=? "
                "AND released_at IS NULL AND expires_at > ?",
                (instance, now),
            ).fetchall()
            jobs = connection.execute(
                "SELECT * FROM job WHERE deployment_instance=? "
                "AND state IN ('queued', 'launching', 'running')",
                (instance,),
            ).fetchall()
            serving = [
                job
                for job in jobs
                if job["class"] == "build"
                and job["state"] == "running"
                and job["detach"]
                and row["tilt_attached"]
                and job["unit_name"] == row["unit_name"]
                and job["slot_released_at"] is not None
            ]
            work = [job["id"] for job in jobs if job not in serving]
            fixture_build = connection.execute(
                "SELECT f.id FROM fixture AS f WHERE f.built_from_instance=? "
                "AND f.state='building' AND NOT EXISTS (SELECT 1 FROM job "
                "WHERE job.id=f.job_id AND job.state IN ('succeeded', 'failed', 'cancelled'))",
                (instance,),
            ).fetchall()
            warm_since = max(
                row["created_at"],
                row["ready_at"] or row["created_at"],
                row["last_used_at"] or row["created_at"],
            )
            if row["kind"] != "cobox":
                reason = (
                    f"deployment {instance!r} is {row['kind']}; only cobox deployments can pause"
                )
            elif protected:
                reason = f"deployment {instance!r} is protected"
            elif (
                not runtimes.for_runtime(row["runtime"]).resumes_in_place
                and not row["fork_created"]
            ):
                # Such a stack resumes by rerunning start, which recovery allows only on a
                # cobox-created fork; pausing this one would strand it.
                reason = (
                    f"deployment {instance!r} runs as host processes on a supplied checkout and "
                    "could not resume; next: leave it running or destroy it"
                )
            elif placement_failed(row):
                reason = (
                    f"deployment {instance!r} needs Qdrant recovery; retry cobox resume {instance}"
                )
            elif leases or work or row["state"] == "starting":
                if leases:
                    reason = (
                        f"deployment {instance!r} is active (held by live lease); "
                        f"next: release active leases or inspect with cobox show {instance}"
                    )
                elif work:
                    reason = (
                        f"deployment {instance!r} is active (running jobs); "
                        f"next: wait for jobs to finish or inspect with cobox show {instance}"
                    )
                else:
                    reason = (
                        f"deployment {instance!r} is active (still starting); "
                        f"next: wait for readiness or inspect with cobox show {instance}"
                    )
            elif min_warm is not None and fixture_build:
                reason = f"deployment {instance!r} has an active fixture build"
            elif min_warm is not None and (
                parse_timestamp(warm_since) > parse_timestamp(now) - parse_duration(min_warm)
            ):
                reason = f"deployment {instance!r} has not been warm for {min_warm}"
            elif row["state"] not in {"ready", "degraded", "paused"} and not (
                row["state"] == "stopping" and pending
            ):
                reason = f"deployment {instance!r} cannot pause from {row['state']}"
            evidence = dict(
                state=row["state"],
                kind=row["kind"],
                protected=bool(protected),
                active_leases=[lease["id"] for lease in leases],
                work_jobs=work,
                serving_jobs=[job["id"] for job in serving],
                fixture_builds=[fixture["id"] for fixture in fixture_build],
                warm_since=warm_since,
                min_warm=min_warm,
                checked_at=now,
                outcome="refused" if reason else "accepted",
                reason=reason,
            )
            self._append_event(
                connection, "deployment.pause_decision", instance, json.dumps(evidence)
            )
            if reason is None and row["state"] != "paused":
                if not pending:
                    connection.execute(
                        "INSERT OR REPLACE INTO deployment_pause "
                        "(deployment_instance, unit_name, started_at) VALUES (?, ?, ?)",
                        (instance, row["unit_name"], now),
                    )
                connection.execute(
                    "UPDATE deployment SET state='stopping', notes='pause requested' "
                    "WHERE instance=?",
                    (instance,),
                )
                for job in serving:
                    self._append_event(connection, "job.stopping", job["id"], "paused", at=now)
                    connection.execute(
                        "UPDATE job SET state='succeeded', finished_at=?, pid=NULL, "
                        "error=NULL, end_reason='paused' WHERE id=?",
                        (now, job["id"]),
                    )
                    self._append_event(
                        connection,
                        "job.ended",
                        job["id"],
                        f"deploy job intentionally ended to pause {instance}",
                        at=now,
                    )
        if reason:
            raise LedgerError(reason)
        with attempts.recording():
            for job in serving:
                attempts.job_step(self.database, job["id"])
        return self.get_deployment(instance)

    def pause_record(self, instance: str) -> dict[str, Any] | None:
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM deployment_pause WHERE deployment_instance=?", (instance,)
            ).fetchone()
        if not row:
            return None
        result = dict(row)
        for field in ("replicas", "cronjobs"):
            result[field] = json.loads(result[field]) if result[field] is not None else None
        return result

    def record_pause_resources(
        self, instance: str, replicas: list[dict], cronjobs: list[dict]
    ) -> None:
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment_pause SET replicas=?, cronjobs=? "
                "WHERE deployment_instance=? AND replicas IS NULL",
                (json.dumps(replicas), json.dumps(cronjobs), instance),
            )

    def complete_pause(self, instance: str) -> Deployment:
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not row or row["state"] != "stopping":
                state = row["state"] if row else "missing"
                raise LedgerError(f"deployment {instance!r} is {state}; pause cannot complete")
            connection.execute(
                "UPDATE deployment_pause SET completed_at=? WHERE deployment_instance=?",
                (now, instance),
            )
            connection.execute(
                "UPDATE deployment SET state='paused', tilt_attached=0, tilt_pid=NULL, "
                "tilt_port=NULL, unit_name=NULL, deploy_unit_name=NULL, notes='paused; data kept' "
                "WHERE instance=?",
                (instance,),
            )
            record = connection.execute(
                "SELECT replicas, cronjobs FROM deployment_pause WHERE deployment_instance=?",
                (instance,),
            ).fetchone()
            self._append_event(
                connection,
                "deployment.paused",
                instance,
                json.dumps({key: json.loads(record[key]) for key in ("replicas", "cronjobs")}),
                at=now,
            )
        wake.signal_ledger(self, "admission", "state", scope=f"dep:{instance}")
        return self.get_deployment(instance)

    def begin_resume(self, instance: str, *, protected: bool = False) -> Deployment:
        current = self.get_deployment(instance)
        retrying_resume = current.state == "stopping" and current.notes == "resume requested"
        if (
            not current.namespace
            or current.legacy
            or (
                current.adapter_unknown
                and not retrying_resume
                and set(current.adapter_unknown_sources) - {"ready", "namespace"}
            )
        ):
            raise LedgerError(f"deployment {instance!r} is legacy or adapter state is unknown")
        protected = protected or current.protected
        now = timestamp()
        reason = None
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not row:
                raise LedgerError(f"deployment {instance!r} does not exist")
            record = connection.execute(
                "SELECT * FROM deployment_pause WHERE deployment_instance=?", (instance,)
            ).fetchone()
            if row["kind"] != "cobox" or protected:
                reason = f"deployment {instance!r} must be an unprotected cobox deployment"
            elif row["fixture_verification"] == "failed":
                reason = fixture_readiness_reason(row)
            elif row["state"] not in {"paused", "ready", "degraded"} and not (
                row["state"] == "stopping"
                and row["notes"] in {"resume requested", "Qdrant demotion requested"}
            ):
                reason = f"deployment {instance!r} cannot resume from {row['state']}"
            elif not record or not record["completed_at"] or record["replicas"] is None:
                reason = f"deployment {instance!r} has no completed pause snapshot"
            self._append_event(
                connection,
                "deployment.resume_decision",
                instance,
                json.dumps(
                    dict(
                        state=row["state"],
                        kind=row["kind"],
                        protected=bool(protected),
                        pause_completed_at=record["completed_at"] if record else None,
                        checked_at=now,
                        outcome="refused" if reason else "accepted",
                        reason=reason,
                    )
                ),
            )
            if reason is None:
                # Stopping excludes discovery, leases and work until readiness succeeds.
                connection.execute(
                    "UPDATE deployment SET state='stopping', notes='resume requested' "
                    "WHERE instance=?",
                    (instance,),
                )
        if reason:
            raise LedgerError(reason)
        return self.get_deployment(instance)

    def begin_retarget(
        self,
        expected: Deployment,
        unit: str,
        owner: str,
        ttl: str,
        *,
        protected: bool = False,
        named: bool = False,
    ) -> Lease:
        """Claim a fork for a caller-admitted retarget."""
        lease_id = uuid.uuid4().hex
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            reason = self._begin_retarget(
                connection,
                expected,
                unit,
                owner,
                ttl,
                lease_id=lease_id,
                protected=protected,
                named=named,
            )
        if reason:
            raise LedgerError(reason)
        return self.get_lease(lease_id)

    def _begin_retarget(
        self, connection, expected, unit, owner, ttl, *, lease_id, protected=False, named=False
    ):
        prior = (expected.instance,) if protected or expected.protected else ()
        protected = expected.instance in self.protected_instances(prior)
        now = utc_now()
        created = timestamp(now)
        duration = parse_duration(ttl)
        reason = None
        row = connection.execute(
            "SELECT * FROM deployment WHERE instance=?", (expected.instance,)
        ).fetchone()
        leases = connection.execute(
            "SELECT id FROM lease WHERE deployment_instance=? "
            "AND released_at IS NULL AND expires_at > ?",
            (expected.instance, created),
        ).fetchall()
        jobs = connection.execute(
            "SELECT id FROM job WHERE deployment_instance=? "
            "AND state IN ('queued', 'launching', 'running') "
            "AND NOT (class='build' AND detach=1 AND state='running' "
            "AND slot_released_at IS NOT NULL AND unit_name IS ?)",
            (expected.instance, expected.unit_name),
        ).fetchall()
        fixture_build = connection.execute(
            "SELECT id FROM fixture WHERE built_from_instance=? AND state='building'",
            (expected.instance,),
        ).fetchall()
        current = self._deployment(row) if row else None
        if not row or any(
            getattr(current, key) != getattr(expected, key)
            for key in (
                "revision",
                "checkout_revision",
                "checkout_path",
                "configuration_fingerprint",
                "build_mode",
                "fixture_id",
                "owner",
                "unit_name",
                "supervisor_port",
                "state",
                "notes",
                "deploy_unit_name",
            )
            if key != "deploy_unit_name" or row["state"] != "ready"
        ):
            reason = "deployment changed during selection"
        elif row["pinned"]:
            reason = "deployment is pinned"
        elif (
            row["kind"] != "cobox"
            or not retarget_state_allowed(row)
            or protected
            or row["pinned"]
            or row["app_contract"] != 1
            or not retarget_unknown_allowed(row)
            or not row["fork_created"]
            or not row["tilt_attached"]
            or not row["unit_name"]
        ):
            reason = "deployment must be a ready or degraded, unprotected, attached cobox fork"
        elif leases or jobs or fixture_build:
            reason = "deployment is active"
        self._append_event(
            connection,
            "deployment.retarget_claim",
            expected.instance,
            json.dumps(
                dict(
                    checked_at=created,
                    unit=unit,
                    lease_id=lease_id,
                    previous_revision=expected.revision,
                    previous_state=expected.state,
                    previous_notes=expected.notes,
                    previous_unit=expected.deploy_unit_name,
                    active_leases=[r["id"] for r in leases],
                    work_jobs=[r["id"] for r in jobs],
                    fixture_builds=[r["id"] for r in fixture_build],
                    state=row["state"] if row else None,
                    kind=row["kind"] if row else None,
                    protected=protected if row else None,
                    pinned=bool(row["pinned"]) if row else None,
                    named=named,
                    fork_created=bool(row["fork_created"]) if row else None,
                    supervisor_attached=bool(row["tilt_attached"]) if row else None,
                    build_mode=row["build_mode"] if row else None,
                    expected_build_mode=expected.build_mode,
                    outcome="refused" if reason else "accepted",
                    reason=reason,
                )
            ),
        )
        if reason is None:
            connection.execute(
                "UPDATE deployment SET state='stopping', notes='retarget requested', "
                "deploy_unit_name=?, retarget_progress=NULL,readiness_failure=NULL "
                "WHERE instance=?",
                (unit, expected.instance),
            )
            connection.execute(
                "INSERT INTO lease(id, deployment_instance, owner, purpose, created_at, "
                "expires_at, heartbeat_at, ttl_seconds) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    lease_id,
                    expected.instance,
                    owner,
                    "retarget deployment",
                    created,
                    timestamp(now + duration),
                    created,
                    duration.total_seconds(),
                ),
            )
            self._append_event(
                connection,
                "lease.created",
                lease_id,
                f"{owner} leased {expected.instance} for retarget",
                at=created,
            )
        return reason

    def record_retarget_target(
        self,
        expected: Deployment,
        unit: str,
        *,
        revision: str,
        migrations_tree: str,
        identity: str,
    ) -> None:
        """Record the rolled-out target and invalidate its fixture check atomically."""
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (expected.instance,)
            ).fetchone()
            if (
                not row
                or row["state"] != "stopping"
                or row["deploy_unit_name"] != unit
                or any(
                    row[key] != getattr(expected, key)
                    for key in (
                        "fixture_id",
                        "fixture_verification",
                        "checkout_revision",
                        "target_migrations_tree",
                        "target_identity",
                    )
                )
            ):
                raise LedgerError("retarget target or fixture changed")
            reason = (
                "retarget requires full fixture verification; run cobox fixture verify "
                + expected.instance
                if target_shape_known(identity, migrations_tree)
                else retarget_recovery_advice(expected.instance, revision, expected.fixture_id)
            )
            connection.execute(
                "UPDATE deployment SET revision=?, checkout_revision=?, "
                "target_migrations_tree=?, target_identity=?, fixture_verification='pending', "
                "fixture_verification_reason=? WHERE instance=?",
                (revision, revision, migrations_tree, identity, reason, expected.instance),
            )
            self._append_event(
                connection,
                "deployment.fixture_verification.pending",
                expected.instance,
                json.dumps(
                    dict(
                        revision=revision,
                        reason=reason,
                        previous_verification=row["fixture_verification"],
                        previous_verification_reason=row["fixture_verification_reason"],
                    )
                ),
            )

    def finish_retarget(
        self,
        instance: str,
        unit: str,
        *,
        state: str,
        values: dict,
        previous_revision: str | None = None,
        lease_id: str | None = None,
        configuration_evidence: dict | None = None,
        release_lease_id: str | None = None,
        recovery_reason: str | None = None,
        abandoned_job_id: str | None = None,
        preserve_notes: bool = False,
    ) -> Deployment:
        allowed = {
            "revision",
            "checkout_revision",
            "build_identity",
            "configuration_fingerprint",
            "target_migrations_tree",
            "target_identity",
            "owner",
            "branch",
            "head_commit",
            "pushed",
            "pr_number",
            "deploy_unit_name",
            "notes",
        }
        if state not in {"ready", "degraded", "stopping"} or not values.keys() <= allowed:
            raise LedgerError("invalid retarget result")
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if (
                not row
                or not (
                    row["state"] == "stopping"
                    or (row["state"] == "degraded" and row["fixture_verification"] == "failed")
                )
                or row["deploy_unit_name"] != unit
            ):
                raise LedgerError(f"deployment {instance!r} is not retargeting")
            if abandoned_job_id:
                cancelled = connection.execute(
                    "UPDATE job SET state='cancelled', finished_at=?, error=?, "
                    "end_reason='stopped_by_cobox' "
                    "WHERE id=? AND state='queued' RETURNING id",
                    (timestamp(), recovery_reason, abandoned_job_id),
                ).fetchone()
                if not cancelled:
                    raise LedgerError("retarget job is no longer queued")
                self._set_job_hold(
                    connection, abandoned_job_id, [], evidence={"state": "cancelled"}
                )
                self._append_event(connection, "job.cancelled", abandoned_job_id, recovery_reason)
            if state == "ready" and row["adapter_unknown"]:
                state, values = "degraded", {**values, "notes": "unresolved adapter evidence"}
            blocked = fixture_readiness_reason(row)
            if blocked and (
                state == "ready"
                or (
                    state == "degraded"
                    and row["fixture_verification"] == "failed"
                    and not preserve_notes
                )
            ):
                state, values = "degraded", {**values, "notes": blocked}
            assignments = ", ".join(f"{key}=?" for key in values)
            connection.execute(
                f"UPDATE deployment SET state=?, retarget_progress=NULL, "
                f"readiness_failure=CASE WHEN ? THEN NULL ELSE readiness_failure END, "
                f"{assignments} WHERE "
                f"instance=?",
                (state, state == "ready", *values.values(), instance),
            )
            if release_lease_id:
                released = connection.execute(
                    "UPDATE lease SET released_at=? WHERE id=? "
                    "AND deployment_instance=? AND released_at IS NULL RETURNING id",
                    (timestamp(), release_lease_id, instance),
                ).fetchone()
                if released:
                    self._append_event(
                        connection, "lease.released", release_lease_id, "retarget claim restored"
                    )
            if recovery_reason:
                self._append_event(
                    connection,
                    "deployment.retarget_recovered",
                    instance,
                    json.dumps(dict(unit=unit, reason=recovery_reason)),
                )
            if state == "ready" and values.get("revision"):
                if lease_id:
                    lease = connection.execute(
                        "SELECT * FROM lease WHERE id=?", (lease_id,)
                    ).fetchone()
                    now = utc_now()
                    connection.execute(
                        "UPDATE lease SET heartbeat_at=?, expires_at=? WHERE id=?",
                        (
                            timestamp(now),
                            timestamp(now + timedelta(seconds=lease["ttl_seconds"])),
                            lease_id,
                        ),
                    )
                self._touch_deployment(connection, instance, timestamp())
                connection.execute(
                    "DELETE FROM deployment_prepared_state WHERE deployment_instance=?", (instance,)
                )
                self._append_event(
                    connection,
                    "deployment.retargeted",
                    instance,
                    json.dumps(
                        dict(
                            previous_owner=row["owner"],
                            owner=values["owner"],
                            previous_revision=previous_revision or row["revision"],
                            revision=values["revision"],
                            **(configuration_evidence or {}),
                        )
                    ),
                )
        if abandoned_job_id:
            with attempts.recording():
                attempts.job_step(self.database, abandoned_job_id)
        wake.signal_ledger(self, "state", scope=f"dep:{instance}")
        return self.get_deployment(instance)

    def complete_resume(self, instance: str) -> Deployment:
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not row or row["state"] != "stopping" or row["notes"] != "resume requested":
                raise LedgerError(f"deployment {instance!r} is not resuming")
            if row["adapter_unknown"]:
                raise LedgerError("unresolved adapter evidence prevents resume")
            if reason := fixture_readiness_reason(row):
                raise LedgerError(reason)
            connection.execute(
                "UPDATE deployment SET state='ready', notes=NULL, last_seen_at=?, "
                "ready_at=COALESCE(ready_at, ?), tilt_attached=0, tilt_pid=NULL, "
                "tilt_port=NULL, unit_name=NULL, deploy_unit_name=NULL WHERE instance=?",
                (now, now, instance),
            )
            connection.execute(
                "DELETE FROM deployment_pause WHERE deployment_instance=?",
                (instance,),
            )
            self._append_event(
                connection,
                "deployment.resumed",
                instance,
                "recorded replicas restored; detached",
                at=now,
            )
        self.touch_last_used(instance, at=now)
        wake.signal_ledger(self, "state", scope=f"dep:{instance}")
        return self.get_deployment(instance)

    def cleanup_failure(self, deployment):
        """Latest cleanup outcome for this incarnation, independent of adapter evidence."""
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT kind,message FROM event WHERE subject=? "
                "AND kind IN ('deployment.cleanup_failed','deployment.cleanup_succeeded') "
                "AND json_extract(message, '$.uid')=? ORDER BY id DESC LIMIT 1",
                (deployment.instance, deployment.uid),
            ).fetchone()
        return (
            json.loads(row["message"])
            if row and row["kind"] == "deployment.cleanup_failed"
            else None
        )

    def note_cleanup_failure(self, deployment, reason, *, keep_data=False):
        previous = self.cleanup_failure(deployment)
        failures = min((previous or {}).get("failures", 0) + 1, 7)
        self.append_event(
            "deployment.cleanup_failed",
            deployment.instance,
            json.dumps(
                dict(
                    uid=deployment.uid,
                    failures=failures,
                    keep_data=keep_data,
                    retry_at=timestamp(
                        utc_now() + timedelta(seconds=min(60 * 2 ** (failures - 1), 3600))
                    ),
                    reason=attempts.summary(reason),
                )
            ),
        )

    def cleanup_backoff(self, deployment, *, now=None):
        failure = self.cleanup_failure(deployment)
        if failure and parse_timestamp(failure["retry_at"]) > (now or utc_now()):
            return (
                f"cleanup retry after {failure['retry_at']}; "
                f"next: cobox destroy {deployment.instance}"
            )
        return None

    def complete_cleanup(self, deployment):
        if (
            not self.cleanup_failure(deployment)
            and "stop" not in deployment.adapter_unknown_sources
        ):
            return
        self.clear_adapter_unknown(deployment.instance, "stop")
        self.append_event(
            "deployment.cleanup_succeeded",
            deployment.instance,
            json.dumps(dict(uid=deployment.uid)),
        )

    def idle_deployments(
        self,
        *,
        now: datetime,
        protected: Iterable[str] = (),
        min_warm: str | None = None,
        include_paused: bool = False,
        include_retarget_recovery: bool = False,
    ) -> list[dict[str, Any]]:
        with self.database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT d.*, COALESCE(d.last_used_at, d.created_at) AS idle_since
                FROM deployment AS d
                WHERE d.kind='cobox' AND d.uid IS NOT NULL
                  AND d.app_contract=1 AND (d.adapter_unknown=0 OR ?)
                  AND d.namespace!=''
                  AND (d.runtime!='host' OR d.fork_created=1)
                  AND (d.state IN ('ready', 'degraded') OR (? AND d.state='paused'))
                  AND NOT EXISTS (SELECT 1 FROM lease WHERE deployment_instance=d.instance
                      AND released_at IS NULL AND expires_at > ?)
                  AND NOT EXISTS (SELECT 1 FROM job AS j
                      WHERE j.deployment_instance=d.instance
                        AND j.state IN ('queued', 'launching', 'running')
                        AND NOT (j.class='build' AND j.detach=1 AND j.state='running'
                            AND d.tilt_attached=1
                            AND j.slot_released_at IS NOT NULL
                            AND j.unit_name IS d.unit_name))
                  AND NOT EXISTS (SELECT 1 FROM fixture AS f
                      WHERE f.built_from_instance=d.instance AND f.state='building'
                        AND NOT EXISTS (SELECT 1 FROM job WHERE job.id=f.job_id
                            AND job.state IN ('succeeded', 'failed', 'cancelled')))
                ORDER BY idle_since, d.instance
                """,
                (int(include_retarget_recovery), int(include_paused), timestamp(now)),
            ).fetchall()
        cutoff = now - parse_duration(min_warm) if min_warm is not None else None
        protected = self.protected_instances(protected)
        return [
            {**dict(row), "protected": False}
            for row in rows
            if row["instance"] not in protected
            and (not row["adapter_unknown"] or retarget_unknown_allowed(row))
            and (
                cutoff is None
                or max(
                    parse_timestamp(row["idle_since"]),
                    parse_timestamp(row["ready_at"] or row["created_at"]),
                    parse_timestamp(row["created_at"]),
                )
                <= cutoff
            )
        ]

    def gc_candidates(
        self,
        dead_idle: str,
        *,
        paused: str = load_defaults().retention.paused,
        namespace_names: set[str],
        supervisor_recovery: str = load_defaults().retention.supervisor_recovery,
        protected: Iterable[str] = (),
        pr_state: Callable[[Deployment], dict],
        instance: str | None = None,
        now: datetime | None = None,
    ) -> list[tuple[Deployment, dict]]:
        now = now or utc_now()
        cutoff = now - parse_duration(dead_idle)
        paused_cutoff = now - parse_duration(paused)
        with self.database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT d.*, COALESCE(d.last_used_at, d.created_at) AS idle_since,
                    (SELECT completed_at FROM deployment_pause
                     WHERE deployment_instance=d.instance) AS paused_since
                FROM deployment AS d
                WHERE d.kind = 'cobox' AND d.app_contract=1 AND d.namespace!=''
                  AND (? IS NULL OR d.instance = ?)
                  AND d.state NOT IN ('gone', 'starting', 'stopping')
                  AND NOT EXISTS (
                      SELECT 1 FROM fixture AS f
                      WHERE f.built_from_instance=d.instance AND f.state='building'
                        AND NOT EXISTS (SELECT 1 FROM job WHERE job.id=f.job_id
                            AND job.state IN ('succeeded', 'failed', 'cancelled'))
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM lease
                      WHERE deployment_instance=d.instance
                        AND released_at IS NULL AND expires_at > ?
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM job AS j
                      WHERE j.deployment_instance=d.instance
                        AND j.state IN ('queued', 'launching', 'running')
                        AND NOT (j.class='build' AND j.detach=1 AND j.state='running'
                                 AND (j.slot_released_at IS NOT NULL OR d.state='retained')
                                 AND COALESCE(j.unit_name=d.unit_name, 0))
                  )
                ORDER BY d.instance
                """,
                (instance, instance, timestamp(now)),
            ).fetchall()
        candidates = []
        for row in rows:
            values = dict(row)
            idle_since = values.pop("idle_since")
            paused_since = values.pop("paused_since")
            deployment = _deployment(values, self.protected_instances(protected))
            failure = self.cleanup_failure(deployment)
            retryable_stop = failure and set(deployment.adapter_unknown_sources) == {"stop"}
            checked = replace(deployment, adapter_unknown=False) if retryable_stop else deployment
            if checked.gc_deletion_held:
                continue
            if self.cleanup_backoff(deployment, now=now):
                continue
            observation = pr_state(deployment)
            if deployment.state == "retained":
                if not deployment.expires_at or parse_timestamp(deployment.expires_at) > now:
                    continue
                rule = "retained_expired"
                reason = f"retained fixture build expired at {deployment.expires_at}"
            elif runtimes.for_deployment(deployment).anchor_missing(deployment, namespace_names):
                # A host stack has no namespace to list; its fork is its anchor (next rule).
                rule, reason = "namespace_missing", "namespace disappeared"
            elif not Path(deployment.checkout_path).is_dir():
                rule, reason = "checkout_missing", "checkout disappeared"
            elif deployment.state == "degraded":
                clocks = [
                    value
                    for value in (deployment.supervisor_lost_at, deployment.degraded_at)
                    if value
                ]
                recoverable = bool(
                    deployment.supervisor_lost_at
                    or any(
                        clock in (deployment.readiness_failure or "")
                        for clock in (
                            "readiness ceiling expired",
                            "readiness no-progress deadline expired",
                        )
                    )
                )
                if recoverable and (
                    not clocks
                    or max(parse_timestamp(value) for value in clocks)
                    + parse_duration(supervisor_recovery)
                    > now
                ):
                    continue
                rule, reason = "failed_unleased", "degraded with no active lease or work job"
            elif (
                parse_timestamp(idle_since) <= cutoff
                and observation["pr_fetched_at"] is not None
                and observation["pr_state"] in {"merged", "closed"}
            ):
                rule = "pr_dead_idle"
                reason = f"PR {observation['pr_state']}; idle at least {dead_idle}"
            elif (
                deployment.state == "paused"
                and paused_since is not None
                and parse_timestamp(paused_since) <= paused_cutoff
                and parse_timestamp(idle_since) <= paused_cutoff
            ):
                rule, reason = "paused_unused", f"paused and unused at least {paused}"
            else:
                continue
            candidates.append(
                (
                    deployment,
                    {
                        "instance": deployment.instance,
                        "rule": rule,
                        "reason": reason,
                        "last_used_at": idle_since,
                        **observation,
                        "paused_since": paused_since,
                        "dead_idle": dead_idle,
                        "paused_retention": paused,
                        "as_of": timestamp(now),
                    },
                )
            )
        return candidates

    def adopt_deployment(self, values: Mapping[str, Any]) -> Deployment:
        instance = str(values["instance"])
        now = str(values.get("last_seen_at") or timestamp())
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                "SELECT * FROM deployment WHERE instance = ?",
                (instance,),
            ).fetchone()
            if (
                existing
                and existing["state"] != "gone"
                and (
                    existing["state"] in {"paused", "stopping"}
                    or placement_failed(existing)
                    or (existing["kind"] == "cobox" and not existing["tilt_attached"])
                )
            ):
                return self._deployment(existing)
            kind = existing["kind"] if existing else "adopted"
            owner = str(values.get("owner") or "unknown") if not existing else None
            state = str(values.get("state", "unknown"))
            if existing and existing["state"] == "retained":
                state = "retained"
            elif existing and existing["kind"] == "cobox":
                if existing["state"] == "starting" and (
                    existing["deploy_unit_name"] or state != "ready"
                ):
                    state = "starting"
                elif existing["state"] == "degraded" and state == "starting":
                    state = "degraded"
            if existing and (blocked := fixture_readiness_reason(existing)):
                state = "starting" if existing["state"] == "starting" else "degraded"
                if existing["fixture_verification"] == "failed" or not values.get("notes"):
                    values = {**values, "notes": blocked}
            connection.execute(
                """
                INSERT INTO deployment(
                    instance, namespace, release, checkout_path, revision, checkout_revision,
                    build_identity, configuration_fingerprint, branch, kind, state,
                    owner, protected, tilt_port,
                    tilt_pid, unit_name, app_host, base_url,
                    keep_data, created_at, last_seen_at, ready_at, notes, runtime,
                    postgres_store, qdrant_store
                ) VALUES (
                    :instance, :namespace, :release, :checkout_path, :revision,
                    :checkout_revision, :build_identity, :configuration_fingerprint,
                    :branch, :kind, :state, :owner,
                    :protected, :supervisor_port, :supervisor_pid, :unit_name,
                    :app_host, :base_url, :keep_data, :created_at,
                    :last_seen_at, :ready_at, :notes, :runtime, :postgres_store, :qdrant_store
                )
                ON CONFLICT(instance) DO UPDATE SET
                    runtime=CASE WHEN deployment.kind='cobox' THEN deployment.runtime
                        ELSE excluded.runtime END,
                    postgres_store=CASE
                        WHEN deployment.kind='cobox' OR deployment.state!='gone'
                        THEN deployment.postgres_store ELSE excluded.postgres_store END,
                    qdrant_store=CASE
                        WHEN deployment.kind='cobox' OR deployment.state!='gone'
                        THEN deployment.qdrant_store ELSE excluded.qdrant_store END,
                    namespace=excluded.namespace,
                    release=excluded.release,
                    checkout_path=excluded.checkout_path,
                    revision=COALESCE(excluded.revision, deployment.revision),
                    checkout_revision=COALESCE(
                        excluded.checkout_revision, deployment.checkout_revision
                    ),
                    build_identity=COALESCE(excluded.build_identity, deployment.build_identity),
                    configuration_fingerprint=COALESCE(
                        excluded.configuration_fingerprint, deployment.configuration_fingerprint
                    ),
                    branch=CASE WHEN deployment.kind='cobox' THEN deployment.branch
                        ELSE COALESCE(excluded.branch, deployment.branch) END,
                    state=excluded.state,
                    tilt_attached=1,
                    protected=excluded.protected,
                    tilt_port=COALESCE(excluded.tilt_port, deployment.tilt_port),
                    control_plane_port=CASE WHEN deployment.state='gone'
                        THEN NULL ELSE deployment.control_plane_port END,
                    product_db=CASE WHEN deployment.state='gone'
                        THEN NULL ELSE deployment.product_db END,
                    lash_db=CASE WHEN deployment.state='gone'
                        THEN NULL ELSE deployment.lash_db END,
                    tilt_pid=excluded.tilt_pid,
                    app_host=excluded.app_host,
                    base_url=excluded.base_url,
                    last_seen_at=excluded.last_seen_at,
                    ready_at=COALESCE(deployment.ready_at, excluded.ready_at),
                    notes=excluded.notes
                """,
                {
                    "instance": instance,
                    "namespace": values["namespace"],
                    "release": values["release"],
                    "checkout_path": values.get("checkout_path", ""),
                    "revision": values.get("revision"),
                    "checkout_revision": values.get("checkout_revision"),
                    "build_identity": values.get("build_identity"),
                    "configuration_fingerprint": values.get("configuration_fingerprint"),
                    "branch": values.get("branch"),
                    "kind": kind,
                    "state": state,
                    "runtime": values.get("runtime") or "kubernetes",
                    "postgres_store": values.get("postgres_store"),
                    "qdrant_store": values.get("qdrant_store"),
                    "owner": owner or "unknown",
                    "protected": int(bool(values.get("protected"))),
                    "supervisor_port": values.get("supervisor_port")
                    if "supervisor_port" in values
                    else values.get("tilt_port"),
                    "supervisor_pid": values.get("supervisor_pid")
                    if "supervisor_pid" in values
                    else values.get("tilt_pid"),
                    "unit_name": values.get("unit_name"),
                    "app_host": values["app_host"],
                    "base_url": values["base_url"],
                    "keep_data": int(bool(values.get("keep_data"))),
                    "created_at": values.get("created_at", now),
                    "last_seen_at": now,
                    "ready_at": now if state == "ready" else None,
                    "notes": values.get("notes"),
                },
            )
            if existing and existing["state"] == "gone" and values.get("uid") != existing["uid"]:
                # Another stack under a gone row's name: it is new, on the app's current stores.
                connection.execute(
                    "UPDATE deployment SET uid=NULL,kind='adopted',fork_created=0,"
                    "unit_name=NULL,deploy_unit_name=NULL,fixture_id=NULL,fixture_state_path=NULL,"
                    "fixture_verification=NULL,fixture_verification_reason=NULL,"
                    "postgres_store=?,qdrant_store=? WHERE instance=?",
                    (values.get("postgres_store"), values.get("qdrant_store"), instance),
                )
            if not existing:
                self._append_event(
                    connection,
                    "deployment.adopted",
                    instance,
                    "adopted running deployment from "
                    f"{values.get('checkout_path') or 'unknown checkout'}",
                    at=now,
                )
            elif existing["state"] != state:
                self._append_event(
                    connection,
                    "deployment.state",
                    instance,
                    f"state changed from {existing['state']} to {state}",
                    at=now,
                )
        return self.get_deployment(instance)

    def mark_missing_gone(self, live_instances: set[str], observed=None) -> list[str]:
        changed: list[str] = []
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                """
                SELECT instance, uid, kind, state, namespace, created_at, notes, EXISTS (
                    SELECT 1 FROM job
                    WHERE deployment_instance=deployment.instance AND class='build'
                      AND unit_name=deployment.unit_name
                      AND state IN ('queued', 'launching', 'running')
                ) AS deploying
                FROM deployment
                WHERE app_contract=1 AND adapter_unknown=0
                  AND state NOT IN ('gone', 'retained', 'stopping')
                  AND COALESCE(notes, '') NOT LIKE 'destroy failed%' AND (
                    last_seen_at IS NOT NULL OR (kind = 'cobox' AND ready_at IS NOT NULL)
                )
                """
            ).fetchall()
            now = timestamp()
            for row in rows:
                if row["instance"] in live_instances:
                    continue
                if observed is not None:
                    snapshot = observed.get(row["instance"])
                    if snapshot is None or any(
                        row[key] != snapshot[key]
                        for key in ("state", "namespace", "created_at", "notes")
                    ):
                        # Namespace observations made before a pause/teardown or
                        # recreation do not describe this row's current lifecycle.
                        continue
                if row["kind"] == "cobox" and row["deploying"]:
                    # Its supervisor unit still runs, so leave it for destroy to stop.
                    if row["state"] == "ready":
                        reason = "Kubernetes namespace disappeared while its deploy unit runs"
                        connection.execute(
                            "UPDATE deployment SET state='degraded', notes=? WHERE instance=?",
                            (reason, row["instance"]),
                        )
                        self._append_event(
                            connection, "deployment.degraded", row["instance"], reason, at=now
                        )
                    continue
                connection.execute(
                    "UPDATE deployment SET state='gone', tilt_pid=NULL WHERE instance=?",
                    (row["instance"],),
                )
                if row["kind"] == "cobox":
                    connection.execute(
                        "UPDATE lease SET released_at=? "
                        "WHERE deployment_instance=? AND released_at IS NULL",
                        (now, row["instance"]),
                    )
                self._append_event(
                    connection,
                    "deployment.gone",
                    row["instance"],
                    "Kubernetes namespace disappeared",
                    at=now,
                )
                self._append_event(
                    connection,
                    "deployment.missing",
                    row["instance"],
                    json.dumps({"uid": row["uid"]}),
                    at=now,
                )
                changed.append(row["instance"])
        return changed

    def forget_deployment(self, instance: str, *, namespace_live: bool) -> None:
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT kind, app_contract, checkout_path, protected FROM deployment WHERE "
                "instance=?",
                (instance,),
            ).fetchone()
            if not row:
                raise LedgerError(f"deployment {instance!r} does not exist")
            if row["protected"] or instance in self.protected:
                raise LedgerError(f"deployment {instance!r} is protected")
            if (
                row["kind"] != "registered"
                and row["app_contract"] == 1
                and Path(row["checkout_path"]).is_dir()
            ):
                raise LedgerError(
                    "forget accepts registered, legacy or missing-checkout deployments"
                )
            if namespace_live:
                raise LedgerError("cannot forget a deployment with a live namespace")
            active = connection.execute(
                """
                SELECT 1 FROM lease
                WHERE deployment_instance=? AND released_at IS NULL AND expires_at > ?
                LIMIT 1
                """,
                (instance, timestamp()),
            ).fetchone()
            if active:
                raise LedgerError("release active leases before forgetting this deployment")
            self._append_event(
                connection, "deployment.forgotten", instance, "removed registered deployment"
            )
            connection.execute("DELETE FROM event_dedup WHERE subject=?", (instance,))
            connection.execute("DELETE FROM deployment WHERE instance=?", (instance,))

    def resolve_instance(self, instance: str) -> str:
        with self.database.transaction() as connection:
            if connection.execute(
                "SELECT 1 FROM deployment WHERE instance=?", (instance,)
            ).fetchone():
                return instance
        if self.config is None:
            return instance
        try:
            return self.config.qualify_instance(instance)
        except ValueError:
            # Lookups of names this daemon could never create (another realm's long names)
            # resolve to themselves; creation paths qualify strictly and refuse them.
            return instance

    def get_deployment(self, instance: str) -> Deployment:
        instance = self.resolve_instance(instance)
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not row:
                raise LedgerError(f"deployment {instance!r} does not exist")
            volumes: dict[str, dict[str, Any]] = {}
            uid = dict(row).get("uid")
            if uid and _has_table(connection, "deployment_volume"):
                vol_rows = connection.execute(
                    "SELECT * FROM deployment_volume WHERE deployment_uid=? ORDER BY volume_name",
                    (uid,),
                ).fetchall()
                volumes = {vol["volume_name"]: dict(vol) for vol in vol_rows}
        deployment = self._deployment(row)
        deployment.volumes = volumes
        return deployment

    def fail_unstarted_deployment(self, instance: str, unit: str | None) -> None:
        with self.database.transaction() as connection:
            changed = connection.execute(
                "DELETE FROM deployment WHERE instance=? AND deploy_unit_name IS ? "
                "AND state='starting' AND ready_at IS NULL AND namespace=''",
                (instance, unit),
            ).rowcount
        if changed:
            wake.signal_ledger(self, "admission", "state", scope=f"dep:{instance}")

    def degrade_stopped_deploy(self, instance: str, unit: str, reason: str) -> None:
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            changed = connection.execute(
                "UPDATE deployment SET state='degraded', notes=?, "
                "fixture_verification_reason=CASE WHEN fixture_id IS NOT NULL THEN ? "
                "ELSE fixture_verification_reason END "
                "WHERE instance=? AND deploy_unit_name IS ? "
                "AND state='starting' AND app_contract=1 AND adapter_unknown=0 "
                "AND ready_at IS NULL AND NOT EXISTS (SELECT 1 FROM job WHERE "
                "job.deployment_instance=deployment.instance AND "
                "job.unit_name=deployment.unit_name AND job.slot_released_at IS NOT NULL)",
                (reason, reason, instance, unit),
            ).rowcount
            if changed:
                connection.execute(
                    "UPDATE lease SET released_at=? "
                    "WHERE deployment_instance=? AND released_at IS NULL AND EXISTS "
                    "(SELECT 1 FROM deployment WHERE instance=? AND adapter_unknown=0)",
                    (timestamp(), instance, instance),
                )
                self._append_event(connection, "deployment.degraded", instance, reason)
        if changed:
            wake.signal_ledger(self, "admission", "state", scope=f"dep:{instance}")

    def list_prepared_states(self, instance: str) -> list[dict[str, Any]]:
        self.get_deployment(instance)
        with self.database.transaction() as connection:
            rows = connection.execute(
                "SELECT * FROM deployment_prepared_state "
                "WHERE deployment_instance=? ORDER BY suite_id, materialization_id",
                (instance,),
            ).fetchall()
        return [dict(row) for row in rows]

    def record_prepared_state(
        self,
        instance: str,
        *,
        suite_id: str,
        materialization_id: str,
        recipe: str,
        state_path: str,
        revision: str,
    ) -> dict[str, Any]:
        path = Path(state_path)
        if not path.is_absolute():
            raise LedgerError("prepared state path must be absolute")
        if not all((suite_id, materialization_id, recipe)):
            raise LedgerError("prepared state identity fields cannot be empty")
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            deployment = connection.execute(
                "SELECT revision FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not deployment:
                raise LedgerError(f"deployment {instance!r} does not exist")
            if deployment["revision"] != revision:
                raise LedgerError(
                    f"prepared state revision {revision!r} differs from deployment "
                    f"revision {deployment['revision']!r}"
                )
            connection.execute(
                "INSERT INTO deployment_prepared_state "
                "(deployment_instance, suite_id, materialization_id, recipe, "
                "state_path, revision, prepared_at, verified_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(deployment_instance, suite_id, materialization_id) "
                "DO UPDATE SET recipe=excluded.recipe, state_path=excluded.state_path, "
                "revision=excluded.revision, prepared_at=excluded.prepared_at, "
                "verified_at=excluded.verified_at",
                (
                    instance,
                    suite_id,
                    materialization_id,
                    recipe,
                    str(path),
                    revision,
                    now,
                    now,
                ),
            )
            self._append_event(
                connection,
                "deployment.fixture_prepared",
                instance,
                f"prepared {suite_id} as {materialization_id}",
                at=now,
            )
            row = connection.execute(
                "SELECT * FROM deployment_prepared_state "
                "WHERE deployment_instance=? AND suite_id=? AND materialization_id=?",
                (instance, suite_id, materialization_id),
            ).fetchone()
        assert row is not None
        return dict(row)

    def list_deployments(self) -> list[dict[str, Any]]:
        now = utc_now()
        with self.database.transaction() as connection:
            rows = connection.execute("SELECT * FROM deployment ORDER BY instance").fetchall()
            leases = connection.execute("SELECT * FROM lease ORDER BY created_at, id").fetchall()
            volumes_by_uid: dict[str, dict[str, dict[str, Any]]] = {}
            if _has_table(connection, "deployment_volume"):
                for vol in connection.execute(
                    "SELECT * FROM deployment_volume ORDER BY deployment_uid, volume_name"
                ).fetchall():
                    volumes_by_uid.setdefault(vol["deployment_uid"], {})[vol["volume_name"]] = dict(
                        vol
                    )
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in leases:
            lease = _lease(row).as_dict(now)
            grouped.setdefault(lease["deployment_instance"], []).append(lease)
        deployments = []
        for row in rows:
            deployment = self._deployment(row)
            if deployment.uid:
                deployment.volumes = volumes_by_uid.get(deployment.uid, {})
            item = deployment.as_dict()
            item["leases"] = grouped.get(item["instance"], [])
            item["held"] = any(lease["status"] == "active" for lease in item["leases"])
            item["fixture_receipt"] = self.fixture_receipt_state(
                item["fixture_id"],
                item["target_migrations_tree"],
                item["target_identity"],
                item["state"],
            )
            deployments.append(item)
        return deployments

    def fixture_receipt_state(
        self,
        fixture_id: str | None,
        target_migrations_tree: str | None,
        target_identity: str | None,
        deployment_state: str,
    ) -> str | None:
        if fixture_id is None:
            return None
        if target_identity and target_identity.startswith("unknown:"):
            return "unverified"
        with self.database.transaction() as connection:
            fixture = connection.execute(
                "SELECT migrations_tree, provenance FROM fixture WHERE id=?", (fixture_id,)
            ).fetchone()
            if target_migrations_tree is None or target_identity is None:
                row = None
            else:
                row = connection.execute(
                    """
                    SELECT result FROM fixture_receipt
                    WHERE fixture_id=? AND target_migrations_tree=? AND target_identity=?
                    """,
                    (fixture_id, target_migrations_tree, target_identity),
                ).fetchone()
        if row:
            return str(row["result"])
        if (
            fixture
            and fixture["provenance"] == "build"
            and target_migrations_tree is not None
            and fixture["migrations_tree"] == target_migrations_tree
        ):
            return "native"
        return "pending" if deployment_state == "starting" else "unverified"

    def create_lease(
        self,
        instance: str,
        owner: str,
        ttl: str,
        purpose: str | None = None,
        *,
        now: datetime | None = None,
    ) -> Lease:
        now = now or utc_now()
        duration = parse_duration(ttl)
        expires_at = now + duration
        lease_id = uuid.uuid4().hex
        created = timestamp(now)
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            deployment = connection.execute(
                "SELECT state FROM deployment WHERE instance=?", (instance,)
            ).fetchone()
            if not deployment:
                raise LedgerError(f"deployment {instance!r} does not exist")
            if deployment["state"] in {"stopping", "paused"}:
                raise LedgerError(f"deployment {instance!r} is {deployment['state']}; cannot lease")
            connection.execute(
                """
                INSERT INTO lease(
                    id, deployment_instance, owner, purpose, created_at, expires_at, heartbeat_at,
                    ttl_seconds
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    lease_id,
                    instance,
                    owner,
                    purpose,
                    created,
                    timestamp(expires_at),
                    created,
                    duration.total_seconds(),
                ),
            )
            self._append_event(
                connection,
                "lease.created",
                lease_id,
                f"{owner} leased {instance} until {timestamp(expires_at)}",
                at=created,
            )
            self._touch_deployment(connection, instance, created)
        return self.get_lease(lease_id)

    def get_lease(self, lease_id: str) -> Lease:
        with self.database.transaction() as connection:
            row = connection.execute("SELECT * FROM lease WHERE id=?", (lease_id,)).fetchone()
        if not row:
            raise LedgerError(f"lease {lease_id!r} does not exist")
        return _lease(row)

    def list_leases(self) -> list[dict[str, Any]]:
        with self.database.transaction() as connection:
            rows = connection.execute("SELECT * FROM lease ORDER BY created_at DESC").fetchall()
        now = utc_now()
        return [_lease(row).as_dict(now) for row in rows]

    def heartbeat_lease(
        self, lease_id: str, *, ttl: str | None = None, now: datetime | None = None
    ) -> Lease:
        now = now or utc_now()
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM lease WHERE id=?", (lease_id,)).fetchone()
            if not row:
                raise LedgerError(f"lease {lease_id!r} does not exist")
            if row["released_at"]:
                raise LedgerError(f"lease released at {row['released_at']}")
            if parse_timestamp(row["expires_at"]) <= now:
                raise LedgerError(f"lease expired at {row['expires_at']}")
            deployment = connection.execute(
                "SELECT state FROM deployment WHERE instance=?", (row["deployment_instance"],)
            ).fetchone()
            if deployment["state"] in {"stopping", "paused"}:
                raise LedgerError(f"deployment is {deployment['state']}; cannot heartbeat")
            ttl_seconds = float(row["ttl_seconds"])
            if ttl:
                ttl_seconds = parse_duration(ttl).total_seconds()
            expires = now + timedelta(seconds=ttl_seconds)
            connection.execute(
                "UPDATE lease SET heartbeat_at=?, expires_at=?, ttl_seconds=? WHERE id=?",
                (timestamp(now), timestamp(expires), ttl_seconds, lease_id),
            )
            self._touch_deployment(connection, row["deployment_instance"], timestamp(now))
            self._append_event(
                connection,
                "lease.heartbeat",
                lease_id,
                f"heartbeat for {row['deployment_instance']}",
                at=timestamp(now),
            )
        return self.get_lease(lease_id)

    @classmethod
    def _release_lease(cls, connection, lease_id: str, now_text: str) -> None:
        row = connection.execute("SELECT * FROM lease WHERE id=?", (lease_id,)).fetchone()
        if not row:
            raise LedgerError(f"lease {lease_id!r} does not exist")
        if not row["released_at"]:
            connection.execute("UPDATE lease SET released_at=? WHERE id=?", (now_text, lease_id))
            cls._append_event(
                connection,
                "lease.released",
                lease_id,
                f"released lease for {row['deployment_instance']}",
                at=now_text,
            )

    def release_lease(self, lease_id: str, *, now: datetime | None = None) -> Lease:
        now_text = timestamp(now)
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._release_lease(connection, lease_id, now_text)
        lease = self.get_lease(lease_id)
        wake.signal_ledger(self, "admission", "state", scope=f"dep:{lease.deployment_instance}")
        return lease

    def release_for_deployment(
        self, instance: str, owner: str, *, all_leases: bool = False
    ) -> list[Lease]:
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            query = (
                "SELECT id FROM lease WHERE deployment_instance=? AND owner=? "
                "AND released_at IS NULL "
                "ORDER BY created_at DESC"
            )
            rows = connection.execute(query, (instance, owner)).fetchall()
            if not rows:
                raise LedgerError(f"no active lease for {owner!r} on {instance!r}")
            selected = rows if all_leases else rows[:1]
            for row in selected:
                self._release_lease(connection, row["id"], timestamp())
        wake.signal_ledger(self, "admission", "state", scope=f"dep:{instance}")
        return [self.get_lease(row["id"]) for row in selected]

    def release_all_deployment_leases(self, instance: str) -> list[Lease]:
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                """
                SELECT id FROM lease
                WHERE deployment_instance=? AND released_at IS NULL
                ORDER BY created_at
                """,
                (instance,),
            ).fetchall()
            for row in rows:
                self._release_lease(connection, row["id"], timestamp())
        if rows:
            wake.signal_ledger(self, "admission", "state", scope=f"dep:{instance}")
        return [self.get_lease(row["id"]) for row in rows]

    def expire_leases(self, *, now: datetime | None = None) -> list[str]:
        now = now or utc_now()
        now_text = timestamp(now)
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                """
                SELECT id, deployment_instance FROM lease
                WHERE released_at IS NULL AND expires_at <= ?
                  AND id NOT IN (SELECT subject FROM event WHERE kind='lease.expired')
                ORDER BY expires_at
                """,
                (now_text,),
            ).fetchall()
            for row in rows:
                self._append_event(
                    connection,
                    "lease.expired",
                    row["id"],
                    f"lease for {row['deployment_instance']} expired",
                    at=now_text,
                )
        return [row["id"] for row in rows]

    def list_events(
        self,
        limit: int = DEFAULT_EVENT_LIMIT,
        *,
        kind: str | None = None,
        sample_id: int | None = None,
    ) -> list[Event]:
        limit = max(1, min(limit, MAX_EVENT_LIMIT))
        with self.database.transaction() as connection:
            if kind == "resource.sample":
                rows = connection.execute(
                    "SELECT id, ts, 'resource.sample' AS kind, subject, message "
                    "FROM resource_sample "
                    + ("WHERE id=? " if sample_id is not None else "")
                    + "ORDER BY id DESC LIMIT ?",
                    (sample_id, limit) if sample_id is not None else (limit,),
                ).fetchall()
            elif kind is not None:
                rows = connection.execute(
                    "SELECT * FROM event WHERE kind=? ORDER BY id DESC LIMIT ?", (kind, limit)
                ).fetchall()
            else:
                rows = connection.execute(
                    "SELECT * FROM event ORDER BY id DESC LIMIT ?", (limit,)
                ).fetchall()
        return [
            Event(**{key: value for key, value in dict(row).items() if key in EVENT_FIELDS})
            for row in rows
        ]

    def list_jobs(self, state: str | None = None) -> list[Job]:
        with self.database.transaction() as connection:
            if state:
                rows = connection.execute(
                    "SELECT * FROM job WHERE state=? ORDER BY created_at, rowid", (state,)
                ).fetchall()
            else:
                rows = connection.execute("SELECT * FROM job ORDER BY created_at, rowid").fetchall()
        return [_job(row) for row in rows]

    @staticmethod
    def _shared_claim_demand_matches(
        row: sqlite3.Row,
        *,
        demand: Mapping[str, Any] | None,
        demand_source: str | None,
        priority: str | None,
    ) -> bool:
        """Enforce ADR 0017 immutability on stored demand columns while tolerating upgrades."""
        if row["claim_tombstone"]:
            return True
        keys = set(row.keys())
        stored_demand = row["demand_json"] if "demand_json" in keys else None
        stored_source = row["demand_source"] if "demand_source" in keys else None
        stored_priority = row["priority"] if "priority" in keys else None
        if stored_demand is None and stored_source is None and stored_priority is None:
            # Created on a pre-0051 box daemon before upgrade; tolerate repeat PUTs cleanly.
            return True
        incoming_demand = None if demand is None else json.dumps(demand, sort_keys=True)
        return (
            stored_demand == incoming_demand
            and stored_source == demand_source
            and stored_priority == priority
        )

    def get_shared_claim(
        self,
        identity: str,
        daemon_id: str,
        parameters: dict,
        *,
        demand: Mapping[str, Any] | None = None,
        demand_source: str | None = None,
        priority: str | None = None,
        check_demand: bool = False,
    ) -> Job | None:
        """Read an existing identity without admission's lock or a writer transaction."""
        with self.database.transaction() as connection:
            row = connection.execute("SELECT * FROM job WHERE id=?", (identity,)).fetchone()
        if row is None:
            return None
        if row["claim_daemon"] != daemon_id or row[
            "claim_parameters"
        ] != encode_legacy_claim_parameters(parameters):
            raise LedgerError(
                f"claim {identity} ownership or parameters differ; next: cobox job show {identity}"
            )
        if check_demand and not self._shared_claim_demand_matches(
            row,
            demand=demand,
            demand_source=demand_source,
            priority=priority,
        ):
            raise LedgerError(
                f"claim {identity} ownership or parameters differ; next: cobox job show {identity}"
            )
        return _job(row)

    def decide_shared_claim(
        self,
        identity: str,
        daemon_id: str,
        parameters: dict,
        *,
        cancel: bool,
        unit_name: str,
        log_path: str,
        classes: Iterable[str],
        demand: Mapping[str, Any] | None = None,
        demand_source: str | None = None,
        priority: str | None = None,
        demand_note: str | None = None,
    ) -> Job:
        """Atomically create a holder or fence its late arrival with a job row."""
        encoded = encode_legacy_claim_parameters(parameters)
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM job WHERE id=?", (identity,)).fetchone()
            if row:
                # This check is at the row effect, not just in a caller's filter.
                # Only the legacy 7-key claim_parameters are checked on cancel/release so
                # box upgrades and rollbacks mid-claim never strand a live slot with 409.
                if row["claim_daemon"] != daemon_id or row["claim_parameters"] != encoded:
                    raise LedgerError(
                        f"claim {identity} ownership or parameters differ; "
                        "next: cobox job show " + identity
                    )
                if not cancel and not self._shared_claim_demand_matches(
                    row,
                    demand=demand,
                    demand_source=demand_source,
                    priority=priority,
                ):
                    raise LedgerError(
                        f"claim {identity} ownership or parameters differ; "
                        "next: cobox job show " + identity
                    )
            else:
                if not cancel and parameters["class"] not in classes:
                    raise LedgerError("unknown job class; next: cobox status")
                if cancel or (
                    demand is None
                    and demand_source is None
                    and priority is None
                    and demand_note is None
                ):
                    connection.execute(
                        "INSERT INTO job(id,class,owner,argv,cwd,env_keys,state,unit_name,"
                        "log_path,created_at,finished_at,detach,claim_daemon,claim_parameters,"
                        "claim_tombstone) VALUES(?,?,?,?,?,'[]',?,?,?,?,?,1,?,?,?)",
                        (
                            identity,
                            parameters["class"],
                            parameters["owner"],
                            json.dumps(parameters["argv"]),
                            parameters["cwd"],
                            "cancelled" if cancel else "queued",
                            None if cancel else unit_name,
                            None if cancel else log_path,
                            now,
                            now if cancel else None,
                            daemon_id,
                            encoded,
                            int(cancel),
                        ),
                    )
                else:
                    connection.execute(
                        "INSERT INTO job(id,class,owner,argv,cwd,env_keys,state,unit_name,"
                        "log_path,created_at,finished_at,detach,claim_daemon,claim_parameters,"
                        "claim_tombstone,demand_json,demand_source,priority,demand_note) "
                        "VALUES(?,?,?,?,?,'[]',?,?,?,?,?,1,?,?,?,?,?,?,?)",
                        (
                            identity,
                            parameters["class"],
                            parameters["owner"],
                            json.dumps(parameters["argv"]),
                            parameters["cwd"],
                            "queued",
                            unit_name,
                            log_path,
                            now,
                            None,
                            daemon_id,
                            encoded,
                            0,
                            None if demand is None else json.dumps(demand, sort_keys=True),
                            demand_source,
                            priority,
                            demand_note,
                        ),
                    )
                if not cancel:
                    self._append_event(
                        connection,
                        "job.queued",
                        identity,
                        f"queued shared claim for {daemon_id}",
                        at=now,
                    )
                    attempts.bind_job(connection, identity, application=False)
                else:
                    attempts.bind_work(connection, subject_id=identity)
        if not cancel:
            with attempts.recording():
                attempts.job_step(self.database, identity)
        wake.signal_ledger(self, "admission", "state", scope=f"job:{identity}")
        return self.get_job(identity)

    def create_job(
        self,
        job_id: str,
        job_class: str,
        owner: str,
        argv: Sequence[str],
        *,
        cwd: str | None,
        env_keys: Sequence[str],
        unit_name: str,
        log_path: str,
        deployment_instance: str | None,
        detach: bool,
        retarget: dict | None = None,
        attempt_role: str = "application",
        demand: Mapping[str, Any] | None = None,
        demand_source: str | None = None,
        priority: str | None = None,
        demand_note: str | None = None,
        demand_app: str | None = None,
        demand_kind: str | None = None,
        demand_target: str | None = None,
    ) -> Job:
        now = timestamp()
        try:
            with self.database.transaction() as connection:
                connection.execute("BEGIN IMMEDIATE")
                if retarget is not None:
                    reason = self._begin_retarget(
                        connection,
                        retarget["expected"],
                        unit_name,
                        owner,
                        retarget["ttl"],
                        lease_id=retarget["lease_id"],
                        protected=retarget["protected"],
                        named=retarget.get("named", False),
                    )
                    if reason:
                        raise LedgerError(reason)
                    from cobox.core.restart_test_hook import pause_point

                    pause_point("retarget_claim_before_job")
                if deployment_instance:
                    deployment = connection.execute(
                        "SELECT state, notes, deploy_unit_name, uid, checkout_path "
                        "FROM deployment WHERE instance=?",
                        (deployment_instance,),
                    ).fetchone()
                    reserved_retarget = (
                        deployment
                        and deployment["state"] == "stopping"
                        and deployment["notes"] == "retarget requested"
                        and deployment["deploy_unit_name"] == unit_name
                        and job_class == "build"
                    )
                    if (
                        deployment
                        and deployment["state"] in {"stopping", "paused"}
                        and not reserved_retarget
                    ) or (deployment and placement_failed(deployment)):
                        raise LedgerError(
                            f"deployment {deployment_instance!r} is {deployment['state']}; "
                            "cannot submit work"
                        )
                    if (
                        reserved_retarget
                        and connection.execute(
                            "SELECT 1 FROM job WHERE unit_name=?", (unit_name,)
                        ).fetchone()
                    ):
                        raise LedgerError("retarget build already submitted")
                if (
                    demand is None
                    and demand_source is None
                    and priority is None
                    and demand_note is None
                    and demand_app is None
                    and demand_kind is None
                    and demand_target is None
                ):
                    connection.execute(
                        """
                        INSERT INTO job(
                            id, class, owner, argv, cwd, env_keys, state, unit_name, log_path,
                            created_at, deployment_instance, detach
                        ) VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?)
                        """,
                        (
                            job_id,
                            job_class,
                            owner,
                            json.dumps(list(argv)),
                            cwd,
                            json.dumps(list(env_keys)),
                            unit_name,
                            log_path,
                            now,
                            deployment_instance,
                            int(detach),
                        ),
                    )
                else:
                    connection.execute(
                        """
                        INSERT INTO job(
                            id, class, owner, argv, cwd, env_keys, state, unit_name, log_path,
                            created_at, deployment_instance, detach,
                            demand_json, demand_source, priority, demand_note,
                            demand_app, demand_kind, demand_target
                        ) VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            job_id,
                            job_class,
                            owner,
                            json.dumps(list(argv)),
                            cwd,
                            json.dumps(list(env_keys)),
                            unit_name,
                            log_path,
                            now,
                            deployment_instance,
                            int(detach),
                            json.dumps(demand, sort_keys=True) if demand is not None else None,
                            demand_source,
                            priority,
                            demand_note,
                            demand_app,
                            demand_kind,
                            demand_target,
                        ),
                    )
                self._append_event(
                    connection,
                    "job.queued",
                    job_id,
                    f"queued {job_class} job for {owner}",
                    at=now,
                )
                attempts.bind_job(connection, job_id, application=attempt_role == "application")
                if deployment_instance and deployment:
                    with attempts.recording():
                        from cobox.core import details

                        attempts.bind_work(
                            connection,
                            instance=deployment_instance,
                            deployment_uid=deployment["uid"],
                        )
                        details.deployment_source(
                            deployment["checkout_path"], deployment_instance, deployment["uid"]
                        )
        except sqlite3.IntegrityError as error:
            if "FOREIGN KEY constraint failed" in str(error):
                raise LedgerError(f"deployment {deployment_instance!r} does not exist") from error
            raise
        with attempts.recording():
            attempts.job_step(self.database, job_id)
        wake.signal_ledger(self, "admission")
        return self.get_job(job_id)

    @classmethod
    def _set_job_hold(cls, connection, job_id, holds, *, evidence=None, at=None) -> bool:
        row = connection.execute(
            "SELECT held_reason, held_details FROM job WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise LedgerError(f"job {job_id!r} does not exist")
        previous = json.loads(row["held_details"]) if row["held_details"] else []
        reason = "; ".join(hold["message"] for hold in holds) or None
        if previous == holds and row["held_reason"] == reason:
            return False
        connection.execute(
            "UPDATE job SET held_reason=?, held_details=? WHERE id=?",
            (reason, json.dumps(holds) if holds else None, job_id),
        )

        def identity(items):
            # Readings refresh without repeating the same hold transition.
            return [
                {
                    key: value
                    for key, value in item.items()
                    if key
                    not in {
                        "current",
                        "message",
                        "pressure",
                        "sustained_seconds",
                        "shortfall_bytes",
                        "shortfall_cores",
                        "shortfall_connections",
                        "active_reservations_bytes",
                        "active_reservations_cores",
                        "active_reservations_connections",
                        "head_reserved_bytes",
                        "head_reserved_cores",
                        "head_reserved_connections",
                    }
                }
                | {"unavailable": item["current"] is None}
                for item in items
            ]

        identity_changed = identity(previous) != identity(holds)
        if identity_changed:
            cls._append_event(
                connection,
                "job.held",
                job_id,
                json.dumps(
                    {
                        "held_reason": reason,
                        "previous_reason": row["held_reason"],
                        "holds": holds,
                        "previous_holds": previous,
                        "outcome": "held" if holds else "cleared",
                        **(evidence or {}),
                    }
                ),
                at=at,
            )
            return True
        return not (
            holds and all(str(item.get("ceiling", "")).startswith("demand.") for item in holds)
        )

    def set_job_hold(self, job_id: str, holds: list[dict[str, Any]], *, evidence=None) -> Job:
        changed = False
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT state FROM job WHERE id=?", (job_id,)).fetchone()
            if row is None:
                raise LedgerError(f"job {job_id!r} does not exist")
            if row["state"] == "queued":
                changed = self._set_job_hold(connection, job_id, holds, evidence=evidence)
        if changed:
            wake.signal_ledger(self, "state", scope=f"job:{job_id}")
        return self.get_job(job_id)

    def mark_job_launching(self, job_id: str, *, evidence=None) -> Job:
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "UPDATE job SET state='launching', admitted_at=?, boot_id=? "
                "WHERE id=? AND state='queued' RETURNING id",
                (timestamp(), daemon_leases.boot_id(), job_id),
            ).fetchone()
            if row is None:
                raise LedgerError(f"job {job_id!r} is not queued")
            self._append_event(
                connection,
                "job.launching",
                job_id,
                json.dumps({"outcome": "admitted", "rule": "ceilings_slots_provider", **evidence})
                if evidence is not None
                else "starting systemd unit",
            )
        wake.signal_ledger(self, "state", scope=f"job:{job_id}", wake_workers=True)
        return self.get_job(job_id)

    def requeue_launching_job(self, job_id: str) -> Job:
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "UPDATE job SET state='queued', admitted_at=NULL "
                "WHERE id=? AND state='launching' RETURNING id",
                (job_id,),
            ).fetchone()
            if row:
                self._append_event(
                    connection,
                    "job.requeued",
                    job_id,
                    "daemon restarted; systemd unit never started",
                )
        if row:
            wake.signal_ledger(self, "admission", "state", scope=f"job:{job_id}", wake_workers=True)
        return self.get_job(job_id)

    def mark_job_running(self, job_id: str, *, at: str | None = None) -> Job:
        now = at or timestamp()
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state, class, owner FROM job WHERE id=?", (job_id,)
            ).fetchone()
            if not row:
                raise LedgerError(f"job {job_id!r} does not exist")
            if row["state"] not in {"queued", "launching"}:
                raise LedgerError(f"job {job_id!r} is {row['state']}, not queued or launching")
            self._set_job_hold(connection, job_id, [], evidence={"state": "running"}, at=now)
            connection.execute(
                """
                UPDATE job
                SET state='running', admitted_at=COALESCE(admitted_at, ?), started_at=?,
                    boot_id=COALESCE(boot_id, ?)
                WHERE id=?
                """,
                (now, now, daemon_leases.boot_id(), job_id),
            )
            self._append_event(
                connection,
                "job.running",
                job_id,
                f"started {row['class']} job for {row['owner']}",
                at=now,
            )
        with attempts.recording():
            attempts.job_step(self.database, job_id)
        wake.signal_ledger(self, "state", scope=f"job:{job_id}", wake_workers=True)
        return self.get_job(job_id)

    def update_job_pid(self, job_id: str, pid: int | None) -> Job:
        with self.database.transaction() as connection:
            connection.execute("UPDATE job SET pid=? WHERE id=? AND state='running'", (pid, job_id))
        return self.get_job(job_id)

    def release_job_slot(self, job_id: str, *, at: str | None = None) -> Job:
        now = at or timestamp()
        with self.database.transaction() as connection:
            row = connection.execute(
                """
                UPDATE job
                SET slot_released_at=?
                WHERE id=?
                  AND state='running'
                  AND class='build'
                  AND deployment_instance IS NOT NULL
                  AND slot_released_at IS NULL
                  AND EXISTS (
                      SELECT 1
                      FROM deployment
                      WHERE deployment.instance=job.deployment_instance
                        AND deployment.unit_name=job.unit_name
                  )
                RETURNING deployment_instance
                """,
                (now, job_id),
            ).fetchone()
            if row:
                self._append_event(
                    connection,
                    "job.slot_released",
                    job_id,
                    f"released build slot for serving deployment {row['deployment_instance']}",
                    at=now,
                )
            else:
                existing = connection.execute(
                    "SELECT state, class, deployment_instance, slot_released_at "
                    "FROM job WHERE id=?",
                    (job_id,),
                ).fetchone()
                if not existing:
                    raise LedgerError(f"job {job_id!r} does not exist")
                if existing["slot_released_at"] is None:
                    raise LedgerError(f"job {job_id!r} is not a running deployment build")
        if row:
            wake.signal_ledger(self, "admission", "state", scope=f"job:{job_id}")
        return self.get_job(job_id)

    def release_ready_deployment_slots(self, *, at: str | None = None) -> list[str]:
        now = at or timestamp()
        released: list[str] = []
        with self.database.transaction() as connection:
            rows = connection.execute(
                """
                UPDATE job
                SET slot_released_at=?
                WHERE state='running'
                  AND class='build'
                  AND slot_released_at IS NULL
                  AND EXISTS (
                      SELECT 1
                      FROM deployment
                      WHERE deployment.instance=job.deployment_instance
                        AND deployment.adapter_unknown=0
                        AND deployment.readiness_failure IS NULL
                        AND COALESCE(deployment.notes,'') NOT LIKE 'destroy failed%'
                        AND (deployment.state='ready' OR (deployment.state='retained'
                             AND deployment.ready_at IS NOT NULL)
                             OR (deployment.app_contract=1
                                 AND deployment.state IN ('starting','degraded')
                                 AND deployment.namespace!=''
                                 AND deployment.readiness_state='ready'))
                        AND deployment.unit_name=job.unit_name
                  )
                RETURNING id, deployment_instance
                """,
                (now,),
            ).fetchall()
            for row in rows:
                self._append_event(
                    connection,
                    "job.slot_released",
                    row["id"],
                    f"released build slot for serving deployment {row['deployment_instance']}",
                    at=now,
                )
                released.append(row["id"])
        if released:
            for released_id in released:
                wake.signal_ledger(self, "admission", "state", scope=f"job:{released_id}")
        return released

    def record_job_stop(self, job_id: str, reason: str) -> None:
        """Record why cobox stops an unfinished job, before it signals the job's unit."""
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT state FROM job WHERE id=?", (job_id,)).fetchone()
            if row and row["state"] not in {"succeeded", "failed", "cancelled"}:
                self._append_event(connection, "job.stopping", job_id, reason)

    def record_job_stop_failed(self, job_id: str, error: str) -> None:
        """Close a recorded stop that never reached the unit, so the real outcome stands."""
        self.append_event("job.stop_failed", job_id, error)

    def record_supervisor_loss(
        self, instance: str, *, uid: str | None, unit_name: str | None, now: str | None = None
    ) -> None:
        """Start the supervisor_recovery cleanup hold without overwriting an earlier loss."""
        when = now or timestamp()
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET supervisor_lost_at=COALESCE(supervisor_lost_at, ?) "
                "WHERE instance=? AND uid IS ? AND unit_name IS ?",
                (when, instance, uid, unit_name),
            )

    def job_stop_reason(self, job_id: str) -> str | None:
        """Return why cobox is stopping this job, unless that stop was recorded as failed."""
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT kind, message FROM event WHERE subject=? "
                "AND kind IN ('job.stopping', 'job.stop_failed') ORDER BY id DESC LIMIT 1",
                (job_id,),
            ).fetchone()
        return row["message"] if row and row["kind"] == "job.stopping" else None

    def finish_job(
        self,
        job_id: str,
        final_state: str,
        *,
        exit_code: int | None = None,
        error: str | None = None,
        at: str | None = None,
        expected_state: str | None = None,
        end_reason: str | None = None,
    ) -> Job:
        if final_state not in {"succeeded", "failed", "cancelled"}:
            raise LedgerError(f"invalid terminal job state {final_state!r}")
        now = at or timestamp()
        if final_state == "cancelled" and end_reason is None:
            end_reason = "stopped_by_cobox"
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state, class, owner FROM job WHERE id=?", (job_id,)
            ).fetchone()
            if not row:
                raise LedgerError(f"job {job_id!r} does not exist")
            if (expected_state is not None and row["state"] != expected_state) or row["state"] in {
                "succeeded",
                "failed",
                "cancelled",
            }:
                return self.get_job(job_id)
            self._set_job_hold(connection, job_id, [], evidence={"state": final_state}, at=now)
            connection.execute(
                """
                UPDATE job
                SET state=?, finished_at=?, exit_code=?, error=?, pid=NULL, end_reason=?
                WHERE id=?
                """,
                (final_state, now, exit_code, error, end_reason, job_id),
            )
            message = f"{row['class']} job for {row['owner']} {final_state}"
            if error:
                message = f"{message}: {error}"
            self._append_event(
                connection,
                f"job.{final_state}",
                job_id,
                message,
                at=now,
            )
        with attempts.recording():
            attempts.job_step(self.database, job_id)
        wake.signal_ledger(
            self, "admission", "state", "attempts", scope=f"job:{job_id}", wake_workers=True
        )
        return self.get_job(job_id)

    def get_job(self, job_id: str) -> Job:
        with self.database.transaction() as connection:
            row = connection.execute("SELECT * FROM job WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise LedgerError(f"job {job_id!r} does not exist")
        return _job(row)

    def running_job_counts(self, classes: Iterable[str] | None = None) -> dict[str, int]:
        counts = dict.fromkeys(load_defaults().classes.as_dict() if classes is None else classes, 0)
        with self.database.transaction() as connection:
            rows = connection.execute(
                "SELECT class, COUNT(*) AS count FROM job "
                "WHERE state IN ('launching', 'running') "
                "AND slot_released_at IS NULL GROUP BY class"
            ).fetchall()
        counts.update({row["class"]: row["count"] for row in rows})
        return counts

    def serving_job_counts(self, classes: Iterable[str] | None = None) -> dict[str, int]:
        counts = dict.fromkeys(load_defaults().classes.as_dict() if classes is None else classes, 0)
        with self.database.transaction() as connection:
            rows = connection.execute(
                "SELECT class, COUNT(*) AS count FROM job "
                "WHERE state='running' AND slot_released_at IS NOT NULL "
                "GROUP BY class"
            ).fetchall()
        counts.update({row["class"]: row["count"] for row in rows})
        return counts
