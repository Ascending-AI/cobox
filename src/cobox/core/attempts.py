"""Durable attempt records and the context shared by callers and their workers."""

from __future__ import annotations

import atexit
import inspect
import json
import logging
import sqlite3
import threading
import time
import uuid
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import wraps

from cobox.core import daemon_leases, wake
from cobox.core.db import Database
from cobox.core.models import parse_timestamp

LOGGER = logging.getLogger(__name__)


@contextmanager
def recording():
    """Accounting must never change the outcome of the work it observes."""
    try:
        yield
    except sqlite3.OperationalError as error:
        if WRITING.get() and ("locked" in str(error) or "busy" in str(error)):
            raise
        LOGGER.exception("attempt recording failed")
    except Exception:
        LOGGER.exception("attempt recording failed")


def best_effort(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        with recording():
            return function(*args, **kwargs)
        return None

    return wrapped


@contextmanager
def transaction(database):
    with database.transaction() as connection:
        yield connection


# One ordered writer per ledger and process. Resource claims still link attempts
# inside their own transaction, seeding the row if its queued begin is pending.
QUEUE_LIMIT = 1024
DRAIN_SECONDS = 5
WRITING: ContextVar[bool] = ContextVar("cobox_attempt_writer", default=False)
_WRITERS = {}
_WRITERS_LOCK = threading.Lock()


class Writer:
    def __init__(self, database):
        self.database = database
        self.condition = threading.Condition()
        self.pending = deque()
        self.recovering = set()
        self.active = False
        self.stopping = False
        self.dropped = 0
        self.incomplete = set()
        self.incomplete_pending = False
        self.thread = threading.Thread(target=self.run, name="attempt-writer", daemon=True)
        self.thread.start()

    def mark_incomplete(self, context, args, *, maintenance=False):
        if maintenance:
            return
        current = context.get(CURRENT)
        attempt_id = current.id if current else None
        if not attempt_id and len(args) > 1:
            candidate = args[1]
            attempt_id = candidate.get("id") if isinstance(candidate, dict) else candidate
        with self.condition:
            if isinstance(attempt_id, str) and len(self.incomplete) < QUEUE_LIMIT:
                self.incomplete.add(attempt_id)
            else:
                self.incomplete_pending = True

    def recovery_ready(self):
        with self.condition:
            return not self.stopping and len(self.pending) < QUEUE_LIMIT // 8

    def submit(self, function, *args, recovery_id=None, maintenance=False, **kwargs):
        context = copy_context()
        with self.condition:
            if recovery_id is not None and (
                not self.recovery_ready() or recovery_id in self.recovering
            ):
                return False
            if self.stopping or len(self.pending) >= QUEUE_LIMIT:
                self.dropped += 1
                self.mark_incomplete(context, args, maintenance=maintenance)
                LOGGER.error("attempt queue dropped writes: count=%s", self.dropped)
                return False
            self.pending.append((context, function, args, kwargs, recovery_id, maintenance))
            if recovery_id is not None:
                self.recovering.add(recovery_id)
            self.condition.notify_all()
        return True

    def run(self):
        while True:
            with self.condition:
                self.condition.wait_for(lambda: self.pending or self.stopping)
                if not self.pending:
                    return
                context, function, args, kwargs, recovery_id, maintenance = self.pending[0]
                self.active = True

            def write(function=function, args=args, kwargs=kwargs):
                WRITING.set(True)
                return function(*args, **kwargs)

            try:
                context.run(write)
            except sqlite3.OperationalError as error:
                if "locked" in str(error) or "busy" in str(error):
                    # Keep the head until it commits. Later writes cannot pass it.
                    time.sleep(0.01)
                    continue
                LOGGER.exception("attempt write failed")
                self.mark_incomplete(context, args, maintenance=maintenance)
            except Exception:
                LOGGER.exception("attempt write failed")
                self.mark_incomplete(context, args, maintenance=maintenance)
            with self.condition:
                self.pending.popleft()
                self.recovering.discard(recovery_id)
                incomplete = set(self.incomplete)
                incomplete_pending = self.incomplete_pending
                self.incomplete.clear()
                self.incomplete_pending = False
            if incomplete or incomplete_pending:
                try:
                    with transaction(self.database) as connection:
                        connection.executemany(
                            "UPDATE attempt SET timing_complete=0 WHERE id=?",
                            [(attempt_id,) for attempt_id in incomplete],
                        )
                        if incomplete_pending:
                            connection.execute(
                                "UPDATE attempt SET timing_complete=0 WHERE finished_at IS NULL"
                            )
                except Exception:
                    with self.condition:
                        self.incomplete.update(incomplete)
                        self.incomplete_pending |= incomplete_pending
                    LOGGER.exception("attempt incomplete timing write failed")
            with self.condition:
                self.active = False
                self.condition.notify_all()

    def flush(self, timeout=None):
        with self.condition:
            return self.condition.wait_for(lambda: not self.pending and not self.active, timeout)


def writer(database):
    key = str(database.path.resolve())
    with _WRITERS_LOCK:
        if key not in _WRITERS:
            _WRITERS[key] = Writer(database)
        return _WRITERS[key]


def submit(database, function, *args, **kwargs):
    if WRITING.get():
        return function(*args, **kwargs)
    return writer(database).submit(function, *args, **kwargs)


def queued(function):
    @wraps(function)
    def wrapped(database, *args, **kwargs):
        return submit(database, function, database, *args, **kwargs)

    return wrapped


def flush(database, timeout=None):
    if WRITING.get():
        return True
    with _WRITERS_LOCK:
        current = _WRITERS.get(str(database.path.resolve()))
    return current.flush(timeout) if current else True


def drain(database=None, timeout=DRAIN_SECONDS):
    deadline = time.monotonic() + timeout
    with _WRITERS_LOCK:
        writers = [
            item
            for key, item in _WRITERS.items()
            if database is None or key == str(database.path.resolve())
        ]
    for item in writers:
        if not item.flush(max(0, deadline - time.monotonic())):
            LOGGER.error("attempt shutdown drain timed out: pending=%s", len(item.pending))
        with item.condition:
            item.stopping = True
            item.condition.notify_all()
        if not item.pending:
            with _WRITERS_LOCK:
                _WRITERS.pop(str(item.database.path.resolve()), None)


atexit.register(drain)


def seed(connection, values):
    if values:
        connection.execute(
            f"INSERT OR IGNORE INTO attempt ({', '.join(values)}) "
            f"VALUES ({', '.join('?' for _ in values)})",
            tuple(values.values()),
        )


@queued
def begin(database, values):
    with transaction(database) as connection:
        seed(connection, values)


@queued
def update_work(database, **values):
    with transaction(database) as connection:
        bind_work(connection, **values)


def readiness_next_command(verdict):
    """Keep the start remedy separate from a failed stop's own advice."""
    _, marker, command = (
        (verdict or "").partition("; job stop refused or failed:")[0].rpartition("; next: ")
    )
    return command if marker else None


def summary(reason) -> str:
    # AdapterUnknown's diagnostic repr and lifecycle errors can contain stderr.
    text = str(getattr(reason, "reason", reason))
    for marker in ("; adapter detail:", "; stderr=", "; stderr tail:"):
        text = text.partition(marker)[0]
    return text[:512]


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def seconds(start: str | None, end: str | None) -> float:
    return (
        max(0.0, (parse_timestamp(end) - parse_timestamp(start)).total_seconds())
        if (start and end)
        else 0.0
    )


@dataclass
class Context:
    database: Database
    id: str
    accepted: bool = False
    initial: dict | None = None
    record: dict | None = None
    ready_answers: dict = field(default_factory=dict)


CURRENT: ContextVar[Context | None] = ContextVar("cobox_attempt", default=None)
IN_APPLICATION: ContextVar[bool] = ContextVar("cobox_application_call", default=False)

REUSE_LIMIT = 64
RUNTIME_IDENTITY_MAX_BYTES = 128


@best_effort
def reuse_candidate(
    deployment,
    stage,
    code=None,
    *,
    relevant=True,
    contention_cause=None,
    classification=None,
):
    context = CURRENT.get()
    if context is None:
        return
    row = deployment if isinstance(deployment, dict) else deployment.as_dict()
    evidence = {
        key: str(row[key])[:128] if row.get(key) is not None else None
        for key in ("instance", "uid", "app", "revision", "fixture_id", "build_mode", "state")
    }
    evidence.update(
        {
            key: row.get(key)
            for key in (
                "legacy",
                "protected",
                "adapter_unknown",
                "fixture_verification",
                "configuration_default",
            )
        }
    )
    evidence.update(stage=stage, code=code, refused=code is not None, relevant=relevant)
    if contention_cause is not None:
        evidence["contention_cause"] = str(contention_cause)[:128]
    if classification is not None:
        evidence["classification"] = str(classification)[:64]
    submit(context.database, _reuse_candidate, context.database, context.id, evidence)


def _reuse_candidate(database, attempt_id, evidence):
    with transaction(database) as connection:
        row = connection.execute(
            "SELECT reuse_candidates FROM attempt WHERE id=?", (attempt_id,)
        ).fetchone()
        if row is None:
            return
        candidates = json.loads(row[0] or "[]")
        if len(candidates) >= REUSE_LIMIT:
            connection.execute("UPDATE attempt SET reuse_complete=0 WHERE id=?", (attempt_id,))
            return
        candidates.append(evidence)
        connection.execute(
            "UPDATE attempt SET reuse_candidates=? WHERE id=?",
            (json.dumps(candidates, separators=(",", ":")), attempt_id),
        )


def reuse_walk(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        context = CURRENT.get()
        with recording():
            if context:
                submit(context.database, _reuse_boundary, context.database, context.id, None)
        result = function(*args, **kwargs)
        with recording():
            if context:
                submit(context.database, _reuse_boundary, context.database, context.id, now())
        return result

    return wrapped


@best_effort
def reuse_not_requested():
    context = CURRENT.get()
    if context:
        submit(context.database, _reuse_boundary, context.database, context.id, None)
        submit(context.database, _reuse_boundary, context.database, context.id, now())


def _reuse_boundary(database, attempt_id, end):
    with transaction(database) as connection:
        row = connection.execute("SELECT * FROM attempt WHERE id=?", (attempt_id,)).fetchone()
        if row is None:
            return
        if end is None:
            connection.execute(
                "UPDATE attempt SET reuse_candidates=COALESCE(reuse_candidates,'[]'), "
                "reuse_complete=COALESCE(reuse_complete,1) WHERE id=?",
                (attempt_id,),
            )
        else:
            timing = timings(connection, row, end)
            connection.execute(
                "UPDATE attempt SET reuse_finished_at=?,reuse_cobox_seconds=?,"
                "reuse_queue_seconds=?,reuse_adapter_seconds=? "
                "WHERE id=?",
                (
                    end,
                    timing["cobox_seconds"],
                    timing["queue_seconds"],
                    timing["adapter_seconds"],
                    attempt_id,
                ),
            )


def start_identity(connection, instance):
    row = connection.execute(
        "SELECT d.uid AS deployment_uid,d.revision,d.unit_name,j.id AS job_id,"
        "j.admitted_at,j.pid FROM deployment d "
        "JOIN job j ON j.deployment_instance=d.instance AND j.unit_name=d.unit_name "
        "WHERE d.instance=? AND j.state='running' AND j.end_reason IS NULL "
        "AND j.admitted_at IS NOT NULL ORDER BY j.created_at DESC LIMIT 1",
        (instance,),
    ).fetchone()
    if row and row["pid"]:
        try:
            return dict(row) | dict(
                boot_id=daemon_leases.boot_id(),
                process_start=daemon_leases.process_start(row["pid"]),
            )
        except (OSError, ValueError):
            pass
    return None


@best_effort
def observe_retarget_ready(database, deployment, revision):
    context = CURRENT.get()
    if context:
        submit(
            database,
            _observe_retarget_ready,
            database,
            context.id,
            deployment.instance,
            deployment.uid,
            revision,
            now(),
        )


def _observe_retarget_ready(database, attempt_id, instance, uid, revision, at):
    with transaction(database) as connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute("SELECT * FROM attempt WHERE id=?", (attempt_id,)).fetchone()
        if (
            not row
            or row["instance"] != instance
            or row["deployment_uid"] != uid
            or row["target_revision"] != revision
            or row["finished_at"]
            or row["first_ready_at"]
            or parse_timestamp(at) < parse_timestamp(row["received_at"])
        ):
            return
        timing = timings(connection, row, at)
        connection.execute(
            "UPDATE attempt SET first_ready_at=?,ready_cobox_seconds=?,"
            "ready_queue_seconds=?,ready_adapter_seconds=? WHERE id=?",
            (
                at,
                timing["cobox_seconds"],
                timing["queue_seconds"],
                timing["adapter_seconds"],
                attempt_id,
            ),
        )


@best_effort
def observe_ready(database, instance, answer, *, at=None, uid=None):
    # Evidence-only metadata must not turn a readable ready answer into a refusal.
    runtime = (getattr(answer, "raw", None) or {}).get("runtime_identity")
    if (
        not isinstance(runtime, str)
        or not runtime
        or len(runtime) > RUNTIME_IDENTITY_MAX_BYTES
        or not runtime.strip()
    ):
        runtime = None
    if runtime is not None:
        try:
            if len(runtime.encode()) > RUNTIME_IDENTITY_MAX_BYTES:
                runtime = None
        except UnicodeError:
            runtime = None
    if answer.state == "ready" or runtime is not None:
        at = at or now()
        context = CURRENT.get()
        witness = None
        if (
            context
            and uid
            and len(context.ready_answers) < REUSE_LIMIT
            and instance not in context.ready_answers
            and answer.state == "ready"
        ):
            witness = dict(uid=uid, revision=answer.revision, at=at)
            context.ready_answers[instance] = witness
        submit(
            database,
            _observe_ready,
            database,
            instance,
            at,
            answer.revision,
            uid,
            context.id if context else None,
            witness,
            answer.state,
            runtime,
        )


def _observe_ready(
    database,
    instance,
    at,
    revision,
    uid=None,
    attempt_id=None,
    witness=None,
    state="ready",
    runtime=None,
):
    with transaction(database) as connection:
        connection.execute("BEGIN IMMEDIATE")
        deployment = connection.execute(
            "SELECT uid,revision FROM deployment WHERE instance=?", (instance,)
        ).fetchone()
        if (
            not deployment
            or (uid is not None and uid != deployment["uid"])
            or (revision is not None and revision != deployment["revision"])
        ):
            return
        if witness is not None:
            row = connection.execute("SELECT * FROM attempt WHERE id=?", (attempt_id,)).fetchone()
            if row:
                witness.update(timings(connection, row, at))
        rows = connection.execute(
            "SELECT * FROM attempt WHERE instance=? AND deployment_uid=? "
            "AND (target_revision IS NULL OR target_revision=?) "
            "AND (finished_at IS NULL OR julianday(finished_at)>=julianday(?) OR "
            "(outcome='failed' AND failure_start IS NOT NULL "
            "AND healthy_after_failure_at IS NULL))",
            (instance, deployment["uid"], deployment["revision"], at),
        ).fetchall()
        identity = start_identity(connection, instance)
        for row in rows:
            observed = parse_timestamp(at)
            if observed < parse_timestamp(row["received_at"]):
                continue
            proof = json.loads(row["failure_start"] or "null")
            if (
                not row["finished_at"]
                and row["kind"] == "deploy"
                and state != "ready"
                and runtime
                and identity
            ):
                connection.execute(
                    "UPDATE attempt SET failure_start=? WHERE id=? AND finished_at IS NULL",
                    (
                        json.dumps(dict(start=identity, runtime_identity=runtime, observed_at=at)),
                        row["id"],
                    ),
                )
            if (
                state == "ready"
                and (not row["finished_at"] or observed <= parse_timestamp(row["finished_at"]))
                and (not row["first_ready_at"] or observed < parse_timestamp(row["first_ready_at"]))
            ):
                timing = (
                    timings(connection, row, at)
                    if not row["first_ready_at"] and not row["finished_at"]
                    else dict(cobox_seconds=None, queue_seconds=None, adapter_seconds=None)
                )
                connection.execute(
                    "UPDATE attempt SET first_ready_at=?,ready_cobox_seconds=?,"
                    "ready_queue_seconds=?,ready_adapter_seconds=? "
                    "WHERE id=?",
                    (
                        at,
                        timing["cobox_seconds"],
                        timing["queue_seconds"],
                        timing["adapter_seconds"],
                        row["id"],
                    ),
                )
            elif (
                row["outcome"] == "failed"
                and row["failure_start"]
                and state == "ready"
                and runtime
                and identity
                and isinstance(proof, dict)
                and proof.get("start") == identity
                and proof.get("runtime_identity") == runtime
                and proof.get("failed_at") == row["finished_at"]
                and parse_timestamp(row["finished_at"]) < observed
                and not row["healthy_after_failure_at"]
            ):
                changes = connection.execute(
                    "SELECT ts FROM event WHERE subject=? "
                    "AND kind IN ('deployment.retry','deployment.retargeted','deployment.resumed') "
                    "UNION ALL SELECT created_at FROM lifecycle_operation WHERE instance=? "
                    "UNION ALL SELECT ts FROM event WHERE subject=? AND kind='job.stopping'",
                    (instance, instance, identity["job_id"]),
                )
                changed = any(
                    parse_timestamp(proof["observed_at"]).replace(microsecond=0)
                    <= parse_timestamp(change[0])
                    <= observed
                    for change in changes
                )
                if not changed:
                    connection.execute(
                        "UPDATE attempt SET healthy_after_failure_at=? WHERE id=?",
                        (at, row["id"]),
                    )


@best_effort
def selected_ready(deployment):
    context = CURRENT.get()
    if context is None:
        return
    witness = context.ready_answers.get(deployment.instance)
    if witness and witness["uid"] == deployment.uid and witness["revision"] == deployment.revision:
        submit(context.database, _selected_ready, context.database, context.id, witness)


def _selected_ready(database, attempt_id, witness):
    if "cobox_seconds" not in witness:
        return
    with transaction(database) as connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute("SELECT * FROM attempt WHERE id=?", (attempt_id,)).fetchone()
        if (
            not row
            or (row["target_revision"] and row["target_revision"] != witness["revision"])
            or parse_timestamp(witness["at"]) < parse_timestamp(row["received_at"])
            or (
                row["finished_at"]
                and parse_timestamp(witness["at"]) > parse_timestamp(row["finished_at"])
            )
            or (
                row["first_ready_at"]
                and parse_timestamp(witness["at"]) >= parse_timestamp(row["first_ready_at"])
            )
        ):
            return
        connection.execute(
            "UPDATE attempt SET first_ready_at=?,ready_cobox_seconds=?,ready_queue_seconds=?,"
            "ready_adapter_seconds=? "
            "WHERE id=?",
            (
                witness["at"],
                witness["cobox_seconds"],
                witness["queue_seconds"],
                witness["adapter_seconds"],
                attempt_id,
            ),
        )


COBOX_HARM_CAUSES = frozenset({"cobox", "cobox_contributed"})
NON_COBOX_HARM_CAUSES = frozenset({"workload", "caller", "external", "unresolved"})
VALID_OWNER_SOURCES = frozenset(
    {"lease", "job_claim", "data_ownership", "daemon", "ownership_stamp"}
)


def _valid_iso_timestamp(value: str) -> bool:
    if not isinstance(value, str) or not value or value != value.strip():
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return False
        parsed.astimezone(UTC)
        return True
    except (ValueError, OverflowError):
        return False


@best_effort
def incident(
    database,
    guardrail,
    *,
    cause=None,
    attempt_id=None,
    at=None,
    caused_by=None,
    affected_owner=None,
    actor_owner=None,
    owner_source=None,
    dataset=None,
):
    context = CURRENT.get()
    resolved_attempt_id = attempt_id or (context.id if context else None)
    bounded_cause = cause[:128] if cause else None
    occurred_at = at or now()
    valid_owner_source = owner_source
    if owner_source is not None and owner_source not in VALID_OWNER_SOURCES:
        LOGGER.warning("Ignoring invalid owner_source %r on guardrail incident", owner_source)
        valid_owner_source = None
    if caused_by in NON_COBOX_HARM_CAUSES:
        submit(
            database,
            _disruption,
            database,
            uuid.uuid4().hex,
            occurred_at,
            caused_by,
            affected_owner[:128] if affected_owner else None,
            actor_owner[:128] if actor_owner else None,
            valid_owner_source,
            resolved_attempt_id,
            bounded_cause,
        )
        return
    valid_caused_by = caused_by
    if caused_by is not None and caused_by not in COBOX_HARM_CAUSES:
        LOGGER.warning(
            "Ignoring invalid caused_by %r on guardrail incident; storing incident unattributed",
            caused_by,
        )
        valid_caused_by = None
    attribution = (
        dict(
            caused_by=valid_caused_by,
            affected_owner=affected_owner[:128] if affected_owner else None,
            actor_owner=actor_owner[:128] if actor_owner else None,
            owner_source=valid_owner_source,
            dataset=dataset[:128] if dataset else None,
        )
        if valid_caused_by is not None
        or any(
            value is not None
            for value in (affected_owner, actor_owner, valid_owner_source, dataset)
        )
        else None
    )
    if attribution is not None and attribution["caused_by"] is None:
        # Preserve partial metadata under unresolved rather than inventing a cobox verdict.
        attribution["caused_by"] = "unresolved"
    submit(
        database,
        _incident,
        database,
        uuid.uuid4().hex,
        guardrail,
        occurred_at,
        resolved_attempt_id,
        bounded_cause,
        attribution,
    )


def _incident(database, id, guardrail, at, attempt_id, cause, attribution=None):
    with transaction(database) as connection:
        connection.execute(
            "INSERT INTO guardrail_incident VALUES (?,?,?,?,?)",
            (id, guardrail, at, attempt_id, cause),
        )
        if attribution is not None:
            connection.execute("SAVEPOINT guardrail_incident_attribution")
            try:
                connection.execute(
                    "INSERT INTO guardrail_incident_attribution "
                    "(incident_id, caused_by, affected_owner, actor_owner, owner_source, dataset) "
                    "VALUES (?,?,?,?,?,?)",
                    (
                        id,
                        attribution["caused_by"],
                        attribution["affected_owner"],
                        attribution["actor_owner"],
                        attribution["owner_source"],
                        attribution["dataset"],
                    ),
                )
            except sqlite3.IntegrityError as error:
                connection.execute("ROLLBACK TO guardrail_incident_attribution")
                LOGGER.warning(
                    "Skipped invalid guardrail_incident_attribution for %s: %s", id, error
                )
            finally:
                connection.execute("RELEASE guardrail_incident_attribution")


@best_effort
def disruption(
    database,
    *,
    caused_by,
    affected_owner=None,
    actor_owner=None,
    owner_source=None,
    attempt_id=None,
    cause=None,
    at=None,
):
    context = CURRENT.get()
    valid_caused_by = caused_by if caused_by in NON_COBOX_HARM_CAUSES else "unresolved"
    if caused_by not in NON_COBOX_HARM_CAUSES:
        LOGGER.warning("Coercing invalid disruption caused_by %r to 'unresolved'", caused_by)
    valid_owner_source = owner_source if owner_source in VALID_OWNER_SOURCES else None
    if owner_source is not None and valid_owner_source is None:
        LOGGER.warning("Ignoring invalid owner_source %r on harm disruption", owner_source)
    submit(
        database,
        _disruption,
        database,
        uuid.uuid4().hex,
        at or now(),
        valid_caused_by,
        affected_owner[:128] if affected_owner else None,
        actor_owner[:128] if actor_owner else None,
        valid_owner_source,
        attempt_id or (context.id if context else None),
        cause[:128] if cause else None,
    )


def _disruption(
    database,
    id,
    occurred_at,
    caused_by,
    affected_owner,
    actor_owner,
    owner_source,
    attempt_id,
    cause,
):
    with transaction(database) as connection:
        connection.execute(
            "INSERT INTO harm_disruption "
            "(id, occurred_at, caused_by, affected_owner, actor_owner, owner_source, "
            "attempt_id, cause) VALUES (?,?,?,?,?,?,?,?)",
            (
                id,
                occurred_at,
                caused_by,
                affected_owner,
                actor_owner,
                owner_source,
                attempt_id,
                cause,
            ),
        )


@best_effort
def record_false_failure_verdict(database, attempt_id, verdict, *, subtype=None, evidence=None):
    bounded_evidence = (
        json.dumps(evidence, separators=(",", ":"))[:512]
        if isinstance(evidence, dict)
        else (str(evidence)[:512] if evidence is not None else None)
    )
    submit(
        database,
        _record_false_failure_verdict,
        database,
        attempt_id,
        verdict,
        subtype[:64] if subtype else None,
        bounded_evidence,
    )


def _record_false_failure_verdict(database, attempt_id, verdict, subtype, evidence):
    with transaction(database) as connection:
        connection.execute(
            "UPDATE attempt SET false_failure_verdict=?, false_failure_subtype=?, "
            "false_failure_evidence=? WHERE id=?",
            (verdict, subtype, evidence, attempt_id),
        )


@best_effort
def record_coverage_start(database, part, started_at, *, verified=True, notes=None):
    if started_at is not None and not _valid_iso_timestamp(started_at):
        LOGGER.warning(
            "Ignoring invalid scoring_coverage timestamp %r for part %s", started_at, part
        )
        return
    submit(
        database,
        _record_coverage_start,
        database,
        part,
        started_at,
        1 if verified else 0,
        notes[:256] if notes else None,
    )


def _record_coverage_start(database, part, started_at, verified, notes):
    with transaction(database) as connection:
        connection.execute(
            "INSERT INTO scoring_coverage(part, started_at, verified, notes) "
            "VALUES (?,?,?,?) "
            "ON CONFLICT(part) DO UPDATE SET started_at=excluded.started_at, "
            "verified=excluded.verified, notes=excluded.notes",
            (part, started_at, verified, notes),
        )


@contextmanager
def bound(database: Database, attempt_id: str | None, *, initial=None):
    token = CURRENT.set(Context(database, attempt_id, initial=initial) if attempt_id else None)
    try:
        yield CURRENT.get()
    finally:
        CURRENT.reset(token)


@best_effort
def bind_work(connection, **values) -> None:
    """Link accepted work in the transaction which creates its durable claim."""
    context = CURRENT.get()
    if context is None:
        return
    seed(connection, context.initial)
    if values.get("operation_id") or values.get("deploy_unit_name"):
        context.accepted = True
    assignments = ", ".join(f"{key}=?" for key in values)
    connection.execute(
        f"UPDATE attempt SET {assignments} WHERE id=? AND finished_at IS NULL",
        (*values.values(), context.id),
    )
    inherit_clock(connection, context.id)


def participants(connection, attempt_id):
    return connection.execute(
        "SELECT DISTINCT a.id, a.received_at FROM attempt a JOIN attempt current ON current.id=? "
        "WHERE a.finished_at IS NULL AND (a.id=current.id OR a.operation_id=current.operation_id "
        "OR EXISTS (SELECT 1 FROM attempt_job x JOIN attempt_job y ON x.job_id=y.job_id "
        "WHERE x.attempt_id=current.id AND y.attempt_id=a.id AND x.role='worker'))",
        (attempt_id,),
    ).fetchall()


def inherit_clock(connection, attempt_id):
    peers = participants(connection, attempt_id)
    for peer in peers:
        clock = connection.execute(
            "SELECT adapter_started_at FROM attempt WHERE id=?", (peer["id"],)
        ).fetchone()[0]
        if clock:
            connection.execute(
                "UPDATE attempt SET adapter_started_at=MAX(received_at, ?) "
                "WHERE id=? AND adapter_started_at IS NULL AND finished_at IS NULL",
                (clock, attempt_id),
            )
            break


@best_effort
def bind_job(connection, job_id: str, *, application: bool) -> None:
    context = CURRENT.get()
    if context is not None:
        context.accepted = True
        seed(connection, context.initial)
        connection.execute(
            "INSERT OR IGNORE INTO attempt_job SELECT id, ?, ? FROM attempt "
            "WHERE id=? AND finished_at IS NULL",
            (job_id, "application" if application else "worker", context.id),
        )


@best_effort
def for_work(database: Database, *, job_id=None, operation_id=None) -> str | None:
    with transaction(database) as connection:
        row = connection.execute(
            "SELECT a.id FROM attempt a LEFT JOIN attempt_job j ON j.attempt_id=a.id "
            "WHERE a.finished_at IS NULL AND (j.job_id=? OR a.operation_id=?) "
            "ORDER BY a.received_at LIMIT 1",
            (job_id, operation_id),
        ).fetchone()
    return row[0] if row else None


def jobs(connection, attempt_id: str, *, shared=False) -> list[dict]:
    return [
        dict(row)
        for row in connection.execute(
            "SELECT j.*, aj.role FROM attempt_job aj JOIN job j ON j.id=aj.job_id "
            "WHERE aj.attempt_id IN (SELECT ? UNION SELECT y.attempt_id "
            "FROM attempt_job x JOIN attempt_job y ON x.job_id=y.job_id "
            "WHERE ? AND x.attempt_id=? AND x.role='worker' AND y.role='worker') "
            "GROUP BY j.id, aj.role ORDER BY j.created_at, j.rowid",
            (attempt_id, shared, attempt_id),
        )
    ]


def _intervals(work, end, *, queue=False):
    for job in work:
        if queue:
            yield job["created_at"], job["started_at"] or job["finished_at"] or end
        elif job["role"] == "application" and job["started_at"]:
            yield job["started_at"], job["slot_released_at"] or job["finished_at"] or end


def union_seconds(intervals, start, end) -> float:
    start, end = parse_timestamp(start), parse_timestamp(end)
    intervals = sorted(
        (max(parse_timestamp(a), start), min(parse_timestamp(b), end)) for a, b in intervals
    )
    total = 0.0
    previous = start
    for a, b in intervals:
        total += max(0.0, (b - max(a, previous)).total_seconds())
        previous = max(previous, b)
    return total


@contextmanager
def application_call():
    """Accumulate adapter time, excluding time already covered by an app job."""
    context = CURRENT.get()
    if context is None or IN_APPLICATION.get():
        yield
        return
    start = now()
    token = IN_APPLICATION.set(True)

    def open_clock():
        with transaction(context.database) as connection:
            for peer in participants(connection, context.id):
                connection.execute(
                    "UPDATE attempt SET adapter_started_at=? WHERE id=? AND finished_at IS NULL",
                    (start, peer["id"]),
                )

    def close_clock(end):
        with transaction(context.database) as connection:
            for peer in participants(connection, context.id):
                since = max(start, peer["received_at"], key=parse_timestamp)
                work = jobs(connection, peer["id"], shared=True)
                covered = union_seconds(_intervals(work, end), since, end)
                connection.execute(
                    "UPDATE attempt SET adapter_seconds=adapter_seconds+?, "
                    "adapter_started_at=NULL WHERE id=? AND finished_at IS NULL",
                    (max(0.0, seconds(since, end) - covered), peer["id"]),
                )

    try:
        with recording():
            submit(context.database, open_clock)
        yield
    finally:
        try:
            with recording():
                submit(context.database, close_clock, now())
        finally:
            IN_APPLICATION.reset(token)


STEP: ContextVar[str | None] = ContextVar("cobox_attempt_step", default=None)


@contextmanager
def step(name, *, scope="cobox"):
    context = CURRENT.get()
    if context is None:
        yield
        return
    step_id = uuid.uuid4().hex
    parent_id = STEP.get()
    start, clock = now(), time.monotonic()
    token = STEP.set(step_id)
    outcome, error_type = "succeeded", None
    with recording():
        submit(
            context.database,
            _open_step,
            context.database,
            context.id,
            step_id,
            parent_id,
            scope,
            name,
            start,
        )
    try:
        yield
    except BaseException as error:
        outcome, error_type = "failed", type(error).__name__
        raise
    finally:
        STEP.reset(token)
        with recording():
            submit(
                context.database,
                _close_step,
                context.database,
                step_id,
                now(),
                max(0, time.monotonic() - clock),
                outcome,
                error_type,
            )


def timed_step(function):
    if inspect.iscoroutinefunction(function):

        @wraps(function)
        async def asynchronous(*args, **kwargs):
            with step(function.__qualname__):
                return await function(*args, **kwargs)

        return asynchronous

    @wraps(function)
    def synchronous(*args, **kwargs):
        with step(function.__qualname__):
            return function(*args, **kwargs)

    return synchronous


def _open_step(database, attempt_id, step_id, parent_id, scope, name, start):
    with transaction(database) as connection:
        connection.execute(
            "INSERT OR IGNORE INTO attempt_detail(attempt_id) VALUES (?)", (attempt_id,)
        )
        state = connection.execute(
            "SELECT expired_at FROM attempt_detail WHERE attempt_id=?", (attempt_id,)
        ).fetchone()
        if state[0]:
            return
        connection.execute(
            "INSERT OR IGNORE INTO attempt_step "
            "(id, attempt_id, parent_id, scope, name, started_at) VALUES (?, ?, ?, ?, ?, ?)",
            (
                step_id,
                attempt_id,
                parent_id,
                scope,
                name[:128],
                parse_timestamp(start).isoformat(timespec="microseconds").replace("+00:00", "Z"),
            ),
        )


def _close_step(database, step_id, end, elapsed, outcome, error_type):
    from cobox.core.details import STEP_LIMIT

    with transaction(database) as connection:
        row = connection.execute(
            "UPDATE attempt_step SET finished_at=?, elapsed_seconds=?, outcome=?, error_type=? "
            "WHERE id=? AND finished_at IS NULL RETURNING *",
            (end, elapsed, outcome, error_type, step_id),
        ).fetchone()
        if row is None:
            return
        # Only consecutive successful leaf calls collapse. Failed calls, jobs
        # and open parent spans retain their individual identity.
        if (
            outcome == "succeeded"
            and row["scope"] == "adapter"
            and row["name"] in {"ready", "provider-check"}
        ):
            previous = connection.execute(
                "SELECT * FROM attempt_step WHERE attempt_id=? AND id!=? "
                "AND parent_id IS ? AND started_at < ? "
                "ORDER BY started_at DESC, rowid DESC LIMIT 1",
                (row["attempt_id"], step_id, row["parent_id"], row["started_at"]),
            ).fetchone()
            if (
                previous
                and previous["name"] == row["name"]
                and previous["scope"] == row["scope"]
                and previous["outcome"] == outcome
                and not connection.execute(
                    "SELECT 1 FROM attempt_step WHERE parent_id IN (?,?) LIMIT 1",
                    (step_id, previous["id"]),
                ).fetchone()
            ):
                connection.execute(
                    "UPDATE attempt_step SET finished_at=?, elapsed_seconds=elapsed_seconds+?, "
                    "count=count+1 WHERE id=?",
                    (end, elapsed, previous["id"]),
                )
                connection.execute("DELETE FROM attempt_step WHERE id=?", (step_id,))
        removed = connection.execute(
            "DELETE FROM attempt_step WHERE attempt_id=? AND finished_at IS NOT NULL "
            "AND id NOT IN (SELECT id FROM attempt_step WHERE attempt_id=? "
            "AND finished_at IS NOT NULL ORDER BY started_at, rowid LIMIT ?)",
            (row["attempt_id"], row["attempt_id"], STEP_LIMIT),
        ).rowcount
        if removed:
            connection.execute(
                "UPDATE attempt_detail SET dropped_steps=dropped_steps+? WHERE attempt_id=?",
                (removed, row["attempt_id"]),
            )


def receipt(record: dict) -> str:
    suffix = "" if record["finished_at"] else " so far"
    if not record["timing_complete"]:
        suffix += "; interrupted adapter timing is incomplete"
    return (
        f"Time: cobox {record['cobox_seconds']:.3f}s; "
        f"application {record['application_seconds']:.3f}s; "
        f"elapsed {record['elapsed_seconds']:.3f}s{suffix}"
    )


def timings(connection, record, end):
    work = jobs(connection, record["id"], shared=True)
    elapsed = seconds(record["received_at"], end)
    queue = union_seconds(_intervals(work, end, queue=True), record["received_at"], end)
    run = union_seconds(_intervals(work, end), record["received_at"], end)
    adapter = record["adapter_seconds"]
    if record["adapter_started_at"]:
        adapter += max(
            0.0,
            seconds(record["adapter_started_at"], end)
            - union_seconds(_intervals(work, end), record["adapter_started_at"], end),
        )
    adapter = min(adapter, max(0.0, elapsed - run))
    application = run + adapter
    return dict(
        elapsed_seconds=elapsed,
        queue_seconds=queue,
        run_seconds=run,
        adapter_seconds=adapter,
        application_seconds=application,
        cobox_seconds=max(0.0, elapsed - application),
    )


def get(database: Database, attempt_id: str, *, wait=True) -> dict:
    if wait:
        flush(database, timeout=1)
    with transaction(database) as connection:
        row = connection.execute("SELECT * FROM attempt WHERE id=?", (attempt_id,)).fetchone()
        if row is None:
            if not wait:
                return None
            raise KeyError(attempt_id)
        result = dict(row)
        if not result["finished_at"]:
            result.update(timings(connection, result, now()))
        result["jobs"] = [
            job["job_id"]
            for job in connection.execute(
                "SELECT job_id FROM attempt_job WHERE attempt_id=?", (attempt_id,)
            )
        ]
        result["steps"] = [
            dict(step)
            for step in connection.execute(
                "SELECT * FROM attempt_step WHERE attempt_id=? ORDER BY started_at, id",
                (attempt_id,),
            )
        ]
        detail = connection.execute(
            "SELECT expired_at, dropped_steps, diagnose_status FROM attempt_detail "
            "WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        result["detail"] = dict(detail) if detail else None
    result["time_receipt"] = receipt(result)
    return result


def finish(database: Database, attempt_id: str, *, outcome: str, at=None, **values) -> None:
    # Capture completion on the caller's clock, before a contended write waits.
    submit(database, _finish, database, attempt_id, outcome=outcome, at=at or now(), **values)


def _finish(database: Database, attempt_id: str, *, outcome: str, at=None, **values) -> None:
    if outcome in {"failed", "refused", "interrupted", "cancelled"}:
        # Explicit final fields have known provenance. Older writers omit these
        # nullable columns, preserving unknown history rather than guessing.
        values.setdefault("reason_fallback", False)
        values.setdefault("next_command_fallback", False)
    if values.get("reason_code") and not values.get("reason_code_source"):
        values["reason_code_source"] = "cobox"
    if values.get("reason") is not None:
        values["reason"] = summary(values["reason"])
    with transaction(database) as connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute("SELECT * FROM attempt WHERE id=?", (attempt_id,)).fetchone()
        if row is None or row["finished_at"]:
            return
        end = max(at or now(), row["received_at"], key=parse_timestamp)
        values["failure_start"] = None
        if (
            outcome == "failed"
            and row["instance"]
            and row["kind"] == "deploy"
            and not row["first_ready_at"]
        ):
            failure = connection.execute(
                "SELECT readiness_failure FROM deployment WHERE instance=? AND uid=? "
                "AND fixture_verification IS NOT 'failed'",
                (row["instance"], row["deployment_uid"]),
            ).fetchone()
            if failure and failure[0]:
                evidence = json.loads(row["failure_start"] or "null")
                if (
                    isinstance(evidence, dict)
                    and evidence.get("runtime_identity")
                    and evidence.get("observed_at")
                    and parse_timestamp(evidence["observed_at"]) <= parse_timestamp(end)
                    and evidence.get("start") == start_identity(connection, row["instance"])
                ):
                    values["failure_start"] = json.dumps(evidence | dict(failed_at=end))
        values.update(timings(connection, row, end), outcome=outcome, finished_at=end)
        # Final job boundaries can arrive after the observation. Reconcile both
        # snapshots against those boundaries, retaining each adapter clock.
        for prefix, stamp in (
            ("reuse", row["reuse_finished_at"]),
            ("ready", row["first_ready_at"]),
        ):
            adapter = row[f"{prefix}_adapter_seconds"]
            if stamp and adapter is not None:
                snapshot = timings(
                    connection,
                    dict(row) | dict(adapter_seconds=adapter, adapter_started_at=None),
                    stamp,
                )
                values.update(
                    {f"{prefix}_{key}": snapshot[key] for key in ("cobox_seconds", "queue_seconds")}
                )
        if row["adapter_started_at"]:
            values.update(timing_complete=0, adapter_started_at=None)
        assignments = ", ".join(f"{key}=?" for key in values)
        connection.execute(
            f"UPDATE attempt SET {assignments} WHERE id=? AND finished_at IS NULL",
            (*values.values(), attempt_id),
        )
    if outcome in {"failed", "interrupted"}:
        from cobox.core.details import schedule

        schedule(database, attempt_id)
        wake.signal_database(database, "attempts")


@queued
def job_step(database, job_id):
    with transaction(database) as connection:
        work = connection.execute(
            "SELECT j.*, aj.attempt_id, aj.role FROM job j JOIN attempt_job aj ON aj.job_id=j.id "
            "WHERE j.id=?",
            (job_id,),
        ).fetchall()
    for job in work:
        queue_id = f"queue:{job_id}:{job['attempt_id']}"
        _open_step(
            database, job["attempt_id"], queue_id, None, "cobox", "job.queue", job["created_at"]
        )
        admitted = job["started_at"] or job["finished_at"]
        if admitted:
            _close_step(
                database,
                queue_id,
                admitted,
                seconds(job["created_at"], admitted),
                "admitted" if job["started_at"] else job["state"],
                None,
            )
        if not job["started_at"]:
            continue
        step_id = f"job:{job_id}:{job['attempt_id']}"
        _open_step(
            database,
            job["attempt_id"],
            step_id,
            None,
            "adapter" if job["role"] == "application" else "cobox",
            "job." + job["class"],
            job["started_at"],
        )
        if job["finished_at"]:
            _close_step(
                database,
                step_id,
                job["finished_at"],
                seconds(job["started_at"], job["finished_at"]),
                job["end_reason"] or job["state"],
                None,
            )


def recorder_alive(record) -> bool:
    if record["recorder_boot"] != daemon_leases.boot_id():
        return False
    try:
        return daemon_leases.process_start(record["recorder_pid"]) == record["recorder_start"]
    except (FileNotFoundError, ProcessLookupError):
        return False


def target(*, source, revision, instance, fixture, recipe, build_mode) -> str:
    return json.dumps(
        dict(
            source=source,
            revision=revision,
            instance=instance,
            fixture=fixture,
            recipe=recipe,
            build_mode=build_mode,
        ),
        sort_keys=True,
        separators=(",", ":"),
    )
