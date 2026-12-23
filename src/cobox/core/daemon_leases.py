"""Local process evidence for leases carried by shared admission."""

from __future__ import annotations

import fcntl
import json
import os
import subprocess
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

from cobox.core.models import parse_duration, parse_timestamp, timestamp, utc_now

LEASE_TTL_SECONDS = 60
RENEW_INTERVAL_SECONDS = 15
# Starting freshness bound for per-daemon live shared-claim memory observations.
CLAIM_OBSERVED_MAX_AGE_SECONDS = 2 * LEASE_TTL_SECONDS
LEASE_RETENTION = timedelta(days=90)
PROC_ROOT = Path("/proc")


def process_start(pid: int) -> str:
    # comm can contain spaces and parentheses. Field 3 follows the last ')'.
    fields = (PROC_ROOT / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
    return str(int(fields[19]))


def boot_id() -> str:
    return (PROC_ROOT / "sys/kernel/random/boot_id").read_text().strip()


def process_started_at() -> datetime:
    start = int(process_start(os.getpid())) / os.sysconf("SC_CLK_TCK")
    boot = next(
        int(line.split()[1])
        for line in (PROC_ROOT / "stat").read_text().splitlines()
        if line.startswith("btime ")
    )
    return datetime.fromtimestamp(boot + start, UTC)


def start_receiver(ledger):
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO daemon_lease_receiver(id,started_at,pid,process_start) VALUES (1,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET started_at=excluded.started_at, "
            "pid=excluded.pid,process_start=excluded.process_start",
            (timestamp(process_started_at()), os.getpid(), process_start(os.getpid())),
        )


@contextmanager
def lease_lock(config, daemon):
    directory = config.state_dir / "daemon-lease-locks"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / daemon).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


class LeaseTakenOver(RuntimeError):
    pass


def client_incarnation(ledger):
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT OR IGNORE INTO daemon_lease_identity(id,incarnation) VALUES (1,?)",
            (uuid.uuid4().hex,),
        )
        return connection.execute("SELECT incarnation FROM daemon_lease_identity").fetchone()[0]


def renew(
    ledger,
    daemon_id,
    *,
    pid,
    process_start,
    boot_id,
    state_dir,
    incarnation,
    protected=None,
    pinned=None,
    claim_observed=None,
):
    from cobox.core.config import validate_isolated_daemon_id

    validate_isolated_daemon_id(daemon_id)
    if daemon_id == ledger.config.require_daemon_id():
        raise ValueError("cannot lease the receiving daemon's own id")
    normalized_observed = None
    if claim_observed is not None:
        if not isinstance(claim_observed, dict):
            raise ValueError("claim_observed must be a mapping")
        normalized_observed = {}
        for claim_id, entry in claim_observed.items():
            if not isinstance(claim_id, str) or not claim_id:
                raise ValueError("claim_observed keys must be non-empty strings")
            if not isinstance(entry, dict):
                raise ValueError(f"claim_observed[{claim_id!r}] must be an object")
            mem = entry.get("mem_current_bytes")
            observed_at = entry.get("observed_at")
            if isinstance(mem, bool) or not isinstance(mem, int) or mem < 0:
                raise ValueError(
                    f"claim_observed[{claim_id!r}].mem_current_bytes must be a non-negative integer"
                )
            if (
                not isinstance(observed_at, str)
                or not observed_at
                or observed_at != observed_at.strip()
            ):
                raise ValueError(
                    f"claim_observed[{claim_id!r}].observed_at must be a timezone-aware "
                    "ISO-8601 timestamp"
                )
            try:
                parsed_observed = parse_timestamp(observed_at)
                if parsed_observed.tzinfo is None:
                    raise ValueError("missing timezone")
                parsed_observed.astimezone(UTC)
            except (ValueError, OverflowError) as error:
                raise ValueError(
                    f"claim_observed[{claim_id!r}].observed_at is not a valid timezone-aware "
                    f"ISO-8601 timestamp: {error}"
                ) from error
            normalized_observed[claim_id] = (mem, observed_at)
    now = utc_now()
    refusal = None
    with lease_lock(ledger.config, daemon_id), ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        takeover = connection.execute(
            "SELECT * FROM daemon_lease_takeover WHERE daemon_id=? AND incarnation=?",
            (daemon_id, incarnation),
        ).fetchone()
        if takeover:
            connection.execute(
                "UPDATE daemon_lease_takeover SET refused_at=?,refused_pid=?,"
                "refused_process_start=?,refused_boot_id=? WHERE daemon_id=? AND incarnation=?",
                (timestamp(now), pid, process_start, boot_id, daemon_id, incarnation),
            )
            # Mirror evidence onto the current row so takeover can recheck
            # lease continuity with one row read inside its write transaction.
            connection.execute(
                "UPDATE daemon_lease SET refused_at=?,refused_pid=?,refused_process_start=?,"
                "refused_boot_id=? WHERE daemon_id=?",
                (timestamp(now), pid, process_start, boot_id, daemon_id),
            )
            refusal = (
                f"its deployments were taken over at {takeover['taken_over_at']}; "
                "start a fresh daemon"
            )
        else:
            now_ts = timestamp(now)
            connection.execute(
                "INSERT INTO daemon_lease(daemon_id,incarnation,pid,process_start,boot_id,"
                "state_dir,renewed_at,expires_at,protected,pinned) VALUES (?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(daemon_id) DO UPDATE SET incarnation=excluded.incarnation,"
                "pid=excluded.pid,process_start=excluded.process_start,boot_id=excluded.boot_id,"
                "state_dir=excluded.state_dir,renewed_at=excluded.renewed_at,"
                "expires_at=excluded.expires_at,protected=excluded.protected,pinned=excluded.pinned,"
                "taken_over_at=NULL,refused_at=NULL,refused_pid=NULL,"
                "refused_process_start=NULL,refused_boot_id=NULL",
                (
                    daemon_id,
                    incarnation,
                    pid,
                    process_start,
                    boot_id,
                    state_dir,
                    now_ts,
                    timestamp(now + timedelta(seconds=LEASE_TTL_SECONDS)),
                    json.dumps(protected) if protected is not None else None,
                    json.dumps(pinned) if pinned is not None else None,
                ),
            )
            if normalized_observed is not None:
                # Ownership-scoped by daemon_id: a daemon can only replace its own observations.
                connection.execute(
                    "DELETE FROM shared_claim_observed WHERE daemon_id=?",
                    (daemon_id,),
                )
                if normalized_observed:
                    connection.executemany(
                        "INSERT INTO shared_claim_observed("
                        "daemon_id,claim_identity,mem_current_bytes,observed_at,updated_at"
                        ") VALUES (?,?,?,?,?)",
                        [
                            (daemon_id, claim_id, mem, observed_at, now_ts)
                            for claim_id, (mem, observed_at) in normalized_observed.items()
                        ],
                    )
        row = connection.execute(
            "SELECT * FROM daemon_lease WHERE daemon_id=?", (daemon_id,)
        ).fetchone()
    # Commit refused evidence before returning HTTP 409.
    if refusal:
        raise LeaseTakenOver(refusal)
    return dict(row)


def mark_taken_over(connection, daemon):
    connection.execute(
        "UPDATE daemon_lease SET taken_over_at=COALESCE(taken_over_at,?) WHERE daemon_id=?",
        (timestamp(), daemon),
    )
    connection.execute(
        "INSERT OR IGNORE INTO daemon_lease_takeover(daemon_id,incarnation,taken_over_at) "
        "SELECT daemon_id,incarnation,taken_over_at FROM daemon_lease WHERE daemon_id=?",
        (daemon,),
    )


def prune(ledger, *, now=None):
    cutoff = timestamp((now or utc_now()) - LEASE_RETENTION)
    with ledger.database.transaction() as connection:
        connection.execute(
            "DELETE FROM daemon_lease WHERE expires_at < ? "
            "AND (refused_at IS NULL OR refused_at < ?) AND NOT EXISTS "
            "(SELECT 1 FROM deployment WHERE taken_from_daemon=daemon_lease.daemon_id "
            "AND state != 'gone') AND NOT EXISTS "
            "(SELECT 1 FROM port_reservation WHERE daemon_id=daemon_lease.daemon_id "
            "AND state='reserved')",
            (cutoff, cutoff),
        )
        connection.execute(
            "DELETE FROM shared_claim_observed WHERE NOT EXISTS "
            "(SELECT 1 FROM daemon_lease WHERE daemon_lease.daemon_id="
            "shared_claim_observed.daemon_id) "
            "OR EXISTS (SELECT 1 FROM job WHERE job.id=shared_claim_observed.claim_identity "
            "AND (job.state IN ('succeeded', 'failed', 'cancelled') "
            "OR job.slot_released_at IS NOT NULL))"
        )


def snapshot(ledger, daemon, *, connection=None):
    if connection is None:
        with ledger.database.transaction() as connection:
            return snapshot(ledger, daemon, connection=connection)
    lease = connection.execute("SELECT * FROM daemon_lease WHERE daemon_id=?", (daemon,)).fetchone()
    receiver = connection.execute("SELECT * FROM daemon_lease_receiver WHERE id=1").fetchone()
    takeovers = connection.execute(
        "SELECT * FROM daemon_lease_takeover WHERE daemon_id=? ORDER BY incarnation",
        (daemon,),
    ).fetchall()
    return dict(
        lease=dict(lease) if lease else None,
        receiver=dict(receiver) if receiver else None,
        takeovers=[dict(row) for row in takeovers],
        refusals=[dict(row) for row in takeovers if row["refused_at"] is not None],
    )


def refusal_process_runs(refused):
    """A PID identifies the refused daemon only with matching start ticks and boot."""
    if boot_id() != refused["refused_boot_id"]:
        return False
    try:
        return process_start(refused["refused_pid"]) == refused["refused_process_start"]
    except FileNotFoundError:
        return False


def refusal_reason(refused, *, recent=False):
    alive = refusal_process_runs(refused)
    if recent:
        reason = "recent refused renewal"
        return f"{reason}; process still runs: {refused['refused_pid']}" if alive else reason
    if alive:
        return f"refused renewal process still runs: {refused['refused_pid']}"
    return None


def proof(ledger, daemon, grace, *, now=None, state=None, supervisor_units=()):
    """Read the ledger first, then gather process and worker evidence without a transaction."""
    state = state if state is not None else snapshot(ledger, daemon)
    lease, receiver = state["lease"], state["receiver"]
    now = now or utc_now()
    if lease is None:
        return None, "holds no lease here"
    expiry = parse_timestamp(lease["expires_at"])
    if expiry > now:
        return None, "lease alive"
    try:
        if receiver is None or process_start(receiver["pid"]) != receiver["process_start"]:
            return None, "lease receiver is not running"
        for refused in state["refusals"]:
            recent = now < parse_timestamp(refused["refused_at"]) + timedelta(
                seconds=LEASE_TTL_SECONDS
            )
            reason = refusal_reason(refused, recent=recent)
            if reason:
                return None, reason
    except FileNotFoundError:
        return None, "lease receiver is not running"
    except (OSError, ValueError, IndexError) as error:
        return None, f"process evidence unavailable: {error}"
    started = parse_timestamp(receiver["started_at"])
    effective = max(expiry, started + timedelta(seconds=LEASE_TTL_SECONDS))
    if now < effective + parse_duration(grace):
        return None, "inside the grace period"
    try:
        if boot_id() != lease["boot_id"]:
            signal = "boot id differs"
        else:
            try:
                current = process_start(lease["pid"])
            except FileNotFoundError:
                signal = f"process {lease['pid']} is absent"
            else:
                if current == lease["process_start"]:
                    return None, "lease expired but its process still runs"
                signal = f"process {lease['pid']} start time differs"
    except (OSError, ValueError, IndexError) as error:
        return None, f"process evidence unavailable: {error}"
    from cobox.core.units import daemon_workers

    try:
        supervisors = supervisor_units() if callable(supervisor_units) else supervisor_units
        workers = daemon_workers(daemon, supervisor_units=supervisors)
        if workers:
            return None, f"workers of daemon {daemon} still run: {', '.join(workers)}"
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        return None, f"worker evidence unavailable: {error}"
    return (
        f"lease expired at {lease['expires_at']}; effective expiry {timestamp(effective)}; "
        f"{signal}; state directory {lease['state_dir']}"
    ), None


def takeover_proof(ledger, daemon, uid, *, supervisor_units=()):
    """A recorded takeover follows its permanently refused lease, not its replacement."""
    with ledger.database.transaction() as connection:
        row = connection.execute(
            "SELECT t.* FROM deployment d JOIN daemon_lease_takeover t "
            "ON t.daemon_id=d.taken_from_daemon AND t.incarnation=d.taken_from_incarnation "
            "WHERE d.uid=? AND d.taken_from_daemon=?",
            (uid, daemon),
        ).fetchone()
    if row is None:
        return None, "recorded takeover has no lease incarnation evidence"
    refused = dict(row)
    try:
        if refused["refused_at"]:
            reason = refusal_reason(refused)
            if reason:
                return None, reason
    except (OSError, ValueError, IndexError) as error:
        return None, f"process evidence unavailable: {error}"
    from cobox.core.units import daemon_workers

    try:
        workers = daemon_workers(daemon, deployment_uid=uid, supervisor_units=supervisor_units)
        if workers:
            return None, f"workers of daemon {daemon} still run: {', '.join(workers)}"
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        return None, f"worker evidence unavailable: {error}"
    return (
        f"lease incarnation {refused['incarnation']} permanently refused since "
        f"{refused['taken_over_at']}; no live refused process or workers for deployment {uid}"
    ), None


def protection(ledger, daemon, instance, *, connection=None):
    if connection is None:
        with ledger.database.transaction() as connection:
            return protection(ledger, daemon, instance, connection=connection)
    lease = connection.execute(
        "SELECT protected,pinned FROM daemon_lease WHERE daemon_id=?", (daemon,)
    ).fetchone()
    if lease is None or lease["protected"] is None or lease["pinned"] is None:
        return "daemon lease does not establish protection; protects everything"
    if instance in json.loads(lease["protected"]):
        return "deployment is protected by its daemon lease"
    if instance in json.loads(lease["pinned"]):
        return "deployment is pinned by its daemon lease"
    return None


def protection_snapshot(ledger, protected):
    protected = ledger.protected_instances(protected)
    with ledger.database.transaction() as connection:
        rows = connection.execute("SELECT instance,protected,pinned FROM deployment").fetchall()
    return dict(
        protected=sorted(protected | {row["instance"] for row in rows if row["protected"]}),
        pinned=sorted(row["instance"] for row in rows if row["pinned"]),
    )


def start_client(ledger, shared_url):
    """Invalidate restart authority before recovery, reconciliation or API effects."""
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        membership = connection.execute("SELECT * FROM shared_daemon_lease WHERE id=1").fetchone()
        if membership is None:
            return
        url = membership["shared_url"]
        if shared_url is None or shared_url.rstrip("/") != url:
            raise RuntimeError(
                f"this daemon's stacks are leased at {url}; "
                f"start with shared admission at {url} and get a renewal accepted"
            )
        connection.execute(
            "UPDATE shared_daemon_lease SET accepted=0,reason=? WHERE id=1",
            ("waiting for an accepted renewal after restart",),
        )


def accepted(ledger, url):
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO shared_daemon_lease(id,shared_url,accepted) VALUES (1,?,1) "
            "ON CONFLICT(id) DO UPDATE SET accepted=1,reason=NULL",
            (url,),
        )


def refused(ledger, reason):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE shared_daemon_lease SET accepted=0,reason=? WHERE id=1", (reason,)
        )


def require_accepted(config, *, ledger=None):
    from cobox.core.db import Database
    from cobox.core.ownership import NotOwned

    database = ledger.database if ledger is not None else Database(config.database_path)
    with database.transaction() as connection:
        membership = connection.execute("SELECT * FROM shared_daemon_lease WHERE id=1").fetchone()
    if membership is not None and not membership["accepted"]:
        raise NotOwned(
            f"stacks are leased at {membership['shared_url']}; "
            f"{membership['reason']}; an accepted daemon lease renewal is required before effects"
        )
