"""Bounded, local attempt detail, independent of resource lifetimes."""

from __future__ import annotations

import json
import logging
import os
import selectors
import signal
import subprocess
import threading
import time
from contextlib import contextmanager, suppress
from pathlib import Path

from cobox.core import attempts, daemon_leases
from cobox.core import logs as logs_module
from cobox.core.config import Recording
from cobox.core.models import parse_duration, parse_timestamp

LOGGER = logging.getLogger(__name__)
STEP_LIMIT = 1024
_CAPTURES = threading.BoundedSemaphore(4)
_CAPTURE_LEDGERS = {}
_LOG_WORKERS = set()
_LOG_LOCK = threading.Lock()
RUNNING_LOG_BATCH = 8
RUNNING_LOG_SECONDS = 0.05
# A missing stamp is unfenced only if neither record nor current deployment shows
# an incarnation. The source stamp covers lifecycle attempts without a bound uid.
SOURCE_FENCE = "COALESCE(detail.deployment_uid, a.deployment_uid) IS d.uid"
ELIGIBLE = (
    "COALESCE(a.reason_code, '') NOT IN ('stopped_externally','stopped_by_cobox') "
    "AND julianday(a.finished_at) >= "
    "julianday((SELECT installed_at FROM attempt_detail_epoch)) AND " + SOURCE_FENCE
)
SOURCE_JOIN = (
    "FROM attempt a JOIN attempt_detail detail ON detail.attempt_id=a.id "
    "LEFT JOIN deployment d ON d.instance=COALESCE(detail.instance, a.instance) "
)


def enable(database, place=None):
    """Capture `diagnose` for this ledger. `place(record)` yields the working directory and
    argv of one capture; by default the recorded checkout."""
    _CAPTURE_LEDGERS[str(database.path.resolve())] = place or recorded_checkout


def enabled(database):
    return str(database.path.resolve()) in _CAPTURE_LEDGERS


@attempts.best_effort
def deployment_source(checkout, instance, deployment_uid=None):
    context = attempts.CURRENT.get()
    if context is not None:
        attempts.submit(
            context.database,
            _deployment_source,
            context.database,
            context.id,
            checkout,
            instance,
            deployment_uid,
        )


def _deployment_source(database, attempt_id, checkout, instance, deployment_uid):
    with attempts.transaction(database) as connection:
        connection.execute(
            "INSERT OR IGNORE INTO attempt_detail(attempt_id) VALUES (?)", (attempt_id,)
        )
        connection.execute(
            "UPDATE attempt_detail SET checkout=?, instance=?, deployment_uid=? WHERE attempt_id=? "
            "AND argv IS NULL AND diagnose_status IS NULL AND expired_at IS NULL",
            (checkout, instance, deployment_uid, attempt_id),
        )


@attempts.best_effort
def source(checkout, argv, *, instance=None, kubeconfig=None, settings=None, revision=None):
    """Record where a failure's `diagnose` runs: `argv` in `checkout`, or, with `revision`, in a
    checkout of that commit of the repository `checkout` names."""
    context = attempts.CURRENT.get()
    if context is None:
        return
    settings = settings or Recording()
    with attempts.transaction(context.database) as connection:
        row = connection.execute(
            "SELECT uid FROM deployment WHERE instance=?", (instance,)
        ).fetchone()
    deployment_uid = row[0] if row else None
    attempts.submit(
        context.database,
        _source,
        context.database,
        context.id,
        str(checkout),
        json.dumps(argv),
        instance,
        str(kubeconfig) if kubeconfig else None,
        settings,
        deployment_uid,
        revision,
    )


def _source(
    database, attempt_id, checkout, argv, instance, kubeconfig, settings, deployment_uid, revision
):
    with attempts.transaction(database) as connection:
        connection.execute(
            "INSERT OR IGNORE INTO attempt_detail(attempt_id) VALUES (?)", (attempt_id,)
        )
        connection.execute(
            "UPDATE attempt_detail SET deployment_uid=CASE "
            "WHEN instance IS ? AND checkout IS NOT NULL "
            "THEN deployment_uid ELSE ? END, checkout=?, argv=?, instance=?, kubeconfig=?, "
            "revision=?, diagnose_timeout=?, diagnose_max_bytes=? WHERE attempt_id=? "
            "AND expired_at IS NULL AND diagnose_status IS NULL "
            "AND (instance IS NULL OR ? IS NOT NULL)",
            (
                instance,
                deployment_uid,
                checkout,
                argv,
                instance,
                kubeconfig,
                revision,
                settings.diagnose_timeout_seconds,
                settings.diagnose_max_bytes,
                attempt_id,
                instance,
            ),
        )


def answer(argv, checkout, *, timeout, limit, env=None):
    """Drain stdout with a byte cap and kill the whole group at the deadline."""
    started = time.monotonic()
    data = bytearray()
    truncated = False
    with subprocess.Popen(
        argv,
        cwd=checkout,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env=env,
        start_new_session=True,
    ) as process:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                while selector.get_map():
                    remaining = timeout - (time.monotonic() - started)
                    if remaining <= 0:
                        return "timed_out", bytes(data), truncated, None
                    for key, _ in selector.select(min(remaining, 0.1)):
                        chunk = os.read(key.fileobj.fileno(), 65536)
                        if not chunk:
                            selector.unregister(key.fileobj)
                            continue
                        space = max(0, limit - len(data))
                        data.extend(chunk[:space])
                        truncated |= len(chunk) > space
                while True:
                    # Observe exit without reaping: its pid still fences group cleanup.
                    exited = os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                    if exited is not None:
                        code = (
                            exited.si_status
                            if exited.si_code == os.CLD_EXITED
                            else -exited.si_status
                        )
                        break
                    remaining = timeout - (time.monotonic() - started)
                    if remaining <= 0:
                        return "timed_out", bytes(data), truncated, None
                    time.sleep(min(remaining, 0.01))
                status = "unavailable" if code == 2 else ("captured" if code == 0 else "failed")
                return status, bytes(data), truncated, code
        finally:
            # Descendants can keep stdout open even after the adapter exits.
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.stdout.close()
            process.wait()


@contextmanager
def recorded_checkout(record):
    """Run in the recorded checkout. A detail recorded at a revision names a repository, whose
    working tree cobox never runs, so it needs a `place` that checks out that commit."""
    if record.get("revision"):
        raise RuntimeError("no checkout of the recorded revision")
    yield record["checkout"], json.loads(record["argv"])


@attempts.best_effort
def schedule(database, attempt_id):
    place = _CAPTURE_LEDGERS.get(str(database.path.resolve()))
    if place is None:
        return
    skip_ineligible(database)
    if not _CAPTURES.acquire(blocking=False):
        return
    launched = False
    try:
        with attempts.transaction(database) as connection:
            row = connection.execute(
                "SELECT detail.* "
                + SOURCE_JOIN
                + "WHERE detail.attempt_id=? AND expired_at IS NULL "
                "AND diagnose_status IS NULL AND argv IS NOT NULL "
                "AND a.outcome IN ('failed','interrupted') AND " + ELIGIBLE,
                (attempt_id,),
            ).fetchone()
            if row is None:
                return
            changed = connection.execute(
                "UPDATE attempt_detail SET diagnose_status='running', diagnose_started_at=?, "
                "recorder_pid=?, recorder_start=?, recorder_boot=? WHERE attempt_id=? "
                "AND diagnose_status IS NULL",
                (
                    attempts.now(),
                    os.getpid(),
                    daemon_leases.process_start(os.getpid()),
                    daemon_leases.boot_id(),
                    attempt_id,
                ),
            ).rowcount
        if not changed:
            return
        thread = threading.Thread(
            target=_capture,
            args=(database, dict(row), place),
            name="attempt-diagnose",
            daemon=True,
        )
        thread.start()
        launched = True
    finally:
        if not launched:
            _CAPTURES.release()


def _capture(database, record, place):
    from cobox.core.kubernetes import kubectl_environment

    try:
        status, content, truncated, code = "failed", b"", False, None
        with (
            attempts.recording(),
            attempts.bound(database, record["attempt_id"]),
            attempts.step("diagnose", scope="adapter"),
        ):
            env = dict(os.environ)
            if record["kubeconfig"]:
                env["KUBECONFIG"] = record["kubeconfig"]
            with place(record) as (checkout, argv):
                status, content, truncated, code = answer(
                    argv,
                    checkout,
                    timeout=record["diagnose_timeout"],
                    limit=record["diagnose_max_bytes"],
                    env=kubectl_environment(env),
                )
        with attempts.recording():
            attempts.submit(
                database,
                _save,
                database,
                record["attempt_id"],
                status,
                content,
                truncated,
                code,
                attempts.now(),
            )
    finally:
        _CAPTURES.release()


def _save(database, attempt_id, status, content, truncated, code, finished):
    with attempts.transaction(database) as connection:
        row = connection.execute(
            "UPDATE attempt_detail SET diagnose_status=?, diagnose_finished_at=?, "
            "diagnose_exit_code=?, diagnose_truncated=? WHERE attempt_id=? "
            "AND expired_at IS NULL RETURNING attempt_id",
            (status, finished, code, truncated, attempt_id),
        ).fetchone()
        if row and status != "unavailable":
            connection.execute(
                "INSERT OR IGNORE INTO attempt_diagnose VALUES (?, ?)", (attempt_id, content)
            )


def get(database, attempt_id):
    with attempts.transaction(database) as connection:
        row = connection.execute(
            "SELECT diagnose_status AS status, diagnose_started_at AS started_at, "
            "diagnose_finished_at AS finished_at, diagnose_exit_code AS exit_code, "
            "diagnose_truncated AS truncated, revision, expired_at "
            "FROM attempt_detail WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        answer_row = connection.execute(
            "SELECT answer FROM attempt_diagnose WHERE attempt_id=?", (attempt_id,)
        ).fetchone()
    return dict(row or {}, answer=answer_row[0].decode(errors="replace") if answer_row else None)


def skip_ineligible(database):
    with attempts.transaction(database) as connection:
        connection.execute(
            "UPDATE attempt_detail SET diagnose_status='skipped', diagnose_finished_at=? "
            "WHERE attempt_id IN (SELECT a.id "
            + SOURCE_JOIN
            + "WHERE detail.expired_at IS NULL AND detail.diagnose_status IS NULL "
            "AND a.outcome IN ('failed','interrupted') AND NOT (" + ELIGIBLE + ") "
            "ORDER BY a.finished_at, a.id LIMIT 128)",
            (attempts.now(),),
        )


@attempts.queued
def maintain(database, config):
    skip_ineligible(database)
    with attempts.transaction(database) as connection:
        pending = connection.execute(
            "SELECT d.* FROM attempt_detail d JOIN attempt a ON a.id=d.attempt_id "
            "WHERE d.expired_at IS NULL AND a.outcome IN ('failed', 'interrupted') "
            "AND d.argv IS NOT NULL AND (d.diagnose_status IS NULL OR d.diagnose_status='running') "
            "ORDER BY a.finished_at, a.id LIMIT 128"
        ).fetchall()
    for row in pending:
        if row["diagnose_status"] == "running":
            if not attempts.recorder_alive(row):
                _save(database, row["attempt_id"], "interrupted", b"", False, None, attempts.now())
        else:
            schedule(database, row["attempt_id"])


def prune(database, config, *, at=None):
    cutoff = parse_timestamp(at or attempts.now()) - parse_duration(
        config.recording.detail_retention
    )
    with attempts.transaction(database) as connection:
        # Non-deploy actions are singleton requests. Deploys use the shared grouping rule.
        expired = connection.execute(
            "SELECT a.id FROM attempt a LEFT JOIN request_attempt ra ON ra.attempt_id=a.id "
            "LEFT JOIN request r ON r.id=ra.request_id "
            "WHERE a.finished_at IS NOT NULL AND julianday(CASE WHEN ra.request_id IS NULL "
            "THEN a.finished_at ELSE r.closed_at END) < julianday(?) "
            "AND NOT EXISTS (SELECT 1 FROM attempt_detail d WHERE d.attempt_id=a.id "
            "AND d.expired_at IS NOT NULL) LIMIT 256",
            (cutoff.isoformat(),),
        ).fetchall()
        for row in expired:
            attempt_id = row["id"]
            connection.execute(
                "INSERT OR IGNORE INTO attempt_detail(attempt_id) VALUES (?)", (attempt_id,)
            )
            connection.execute(
                "UPDATE attempt_detail SET expired_at=?, checkout=NULL, argv=NULL, "
                "kubeconfig=NULL, revision=NULL, "
                "diagnose_status='expired' WHERE attempt_id=?",
                (at or attempts.now(), attempt_id),
            )
            connection.execute("DELETE FROM attempt_step WHERE attempt_id=?", (attempt_id,))
            connection.execute("DELETE FROM attempt_diagnose WHERE attempt_id=?", (attempt_id,))
        logs = connection.execute(
            "SELECT j.id, j.log_path, j.finished_at FROM job j WHERE j.finished_at IS NOT NULL AND "
            "(EXISTS (SELECT 1 FROM attempt_job linked WHERE linked.job_id=j.id) "
            "OR julianday(j.finished_at) < julianday(?)) "
            "AND NOT EXISTS (SELECT 1 FROM deployment d WHERE d.state='retained' "
            "AND d.kind='cobox' AND (d.unit_name=j.unit_name OR EXISTS "
            "(SELECT 1 FROM fixture_build_deployment b WHERE b.deployment_instance=d.instance "
            "AND b.job_id=j.id) OR EXISTS (SELECT 1 FROM attempt_job kept "
            "JOIN attempt a ON a.id=kept.attempt_id WHERE kept.job_id=j.id "
            "AND a.fixture_id=d.retained_fixture_id))) "
            "AND NOT EXISTS (SELECT 1 FROM attempt_job aj JOIN attempt a ON a.id=aj.attempt_id "
            "LEFT JOIN request_attempt ra ON ra.attempt_id=a.id LEFT JOIN request r "
            "ON r.id=ra.request_id WHERE aj.job_id=j.id AND (a.finished_at IS NULL "
            "OR (ra.request_id IS NOT NULL AND r.closed_at IS NULL) "
            "OR julianday(COALESCE(r.closed_at, a.finished_at)) >= julianday(?)))",
            (cutoff.isoformat(), cutoff.isoformat()),
        ).fetchall()
        all_logs = connection.execute(
            "SELECT id, log_path FROM job WHERE finished_at IS NOT NULL"
        ).fetchall()
        workers = connection.execute(
            "SELECT a.deploy_unit_name, MIN(CASE WHEN a.finished_at IS NOT NULL "
            "AND d.expired_at IS NOT NULL THEN 1 ELSE 0 END) AS expired "
            "FROM attempt a LEFT JOIN attempt_detail d ON d.attempt_id=a.id "
            "WHERE a.deploy_unit_name IS NOT NULL GROUP BY a.deploy_unit_name"
        ).fetchall()
    root = (config.state_dir / "jobs").resolve()
    expired_ids = {job["id"] for job in logs}
    for job in all_logs:
        path = Path(job["log_path"] or "")
        try:
            if not (
                path.is_absolute()
                and path.resolve().parent == root
                and path.name == f"{job['id']}.log"
            ):
                continue
            if job["id"] in expired_ids:
                path.unlink(missing_ok=True)
            elif path.exists():
                logs_module.trim(path, config.recording.log_max_bytes)
        except OSError:
            LOGGER.exception("job log maintenance failed: %s", path)
    deploy_root = (config.state_dir / "deploys").resolve()
    for worker in workers:
        path = deploy_root / f"{worker['deploy_unit_name']}.log"
        try:
            if path.resolve().parent != deploy_root or not path.exists():
                continue
            # A final attempt can precede worker exit. Keep its file while the
            # unit is active; a failed status read also keeps it for the next tick.
            if worker["expired"]:
                from cobox.core.units import service_state

                if service_state(worker["deploy_unit_name"])["active_state"] not in {
                    "active",
                    "activating",
                    "deactivating",
                    "reloading",
                }:
                    path.unlink(missing_ok=True)
                    continue
            if path.exists():
                logs_module.trim(path, config.recording.log_max_bytes)
        except (OSError, RuntimeError, subprocess.SubprocessError):
            LOGGER.exception("deploy log maintenance failed: %s", path)


@attempts.best_effort
def maintain_running_logs(database, config):
    """Keep disk work off the attempts writer and recovery's calling thread."""
    key = str(database.path.resolve())
    with _LOG_LOCK:
        if key in _LOG_WORKERS:
            return
        _LOG_WORKERS.add(key)

    def work():
        try:
            trim_running_logs(database, config)
        except Exception:
            LOGGER.exception("running job log pass failed")
        finally:
            with _LOG_LOCK:
                _LOG_WORKERS.discard(key)

    try:
        threading.Thread(target=work, name="running-job-logs", daemon=True).start()
    except BaseException:
        with _LOG_LOCK:
            _LOG_WORKERS.discard(key)
        raise


def trim_running_logs(database, config):
    deadline = time.monotonic() + RUNNING_LOG_SECONDS
    cursor = getattr(database, "_running_log_cursor", "")
    with attempts.transaction(database) as connection:

        def batch(after):
            return connection.execute(
                "SELECT id, log_path FROM job WHERE state IN ('launching','running') AND id>? "
                "ORDER BY id LIMIT ?",
                (after, RUNNING_LOG_BATCH),
            ).fetchall()

        rows = batch(cursor)
        if not rows and cursor:
            rows = batch("")
    if not rows:
        database._running_log_cursor = ""
        return
    root = (config.state_dir / "jobs").resolve()
    for row in rows:
        if time.monotonic() >= deadline:
            break
        database._running_log_cursor = row["id"]
        path = Path(row["log_path"] or "")
        try:
            if (
                path.is_absolute()
                and path.resolve().parent == root
                and path.name == f"{row['id']}.log"
            ):
                # trim stats first and takes no blocking file lock on this path.
                logs_module.trim(path, config.recording.log_max_bytes, blocking=False)
        except OSError:
            LOGGER.exception("running job log maintenance failed: %s", path)
    else:
        if len(rows) < RUNNING_LOG_BATCH:
            database._running_log_cursor = ""
