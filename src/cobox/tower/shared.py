"""Borrow shared cobox slots for an isolated daemon's jobs."""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from pathlib import Path

from cobox.core import wake
from cobox.core.ledger import Ledger
from cobox.core.models import Job
from cobox.core.resource_usage import SHARED_HOLD_MARKER
from cobox.core.shared_transport import (
    POLL_FAILURE_GRACE_SECONDS,
    SUPPORT_RECHECK_SECONDS,
    SharedAdmissionError,
    SharedAdmissionUnavailable,
    SharedJobNotFound,
    SharedTransport,
)

LOGGER = logging.getLogger(__name__)
TERMINAL_STATES = {"succeeded", "failed", "cancelled"}


class SharedAdmission(SharedTransport):
    """One durable outbox and one reconciler for all shared claim effects.

    Admission only records intent and reads the last acknowledged answer. The
    reconciler runs outside its lock, including during cancellation and shutdown.
    """

    def __init__(self, url: str, ledger: Ledger, state_dir: Path, daemon_id: str):
        super().__init__(url, ledger, state_dir, daemon_id)
        self._support: bool | None = None
        self._support_checked_at = 0.0
        self._reconcile_lock = threading.Lock()
        with self.ledger.database.transaction() as connection:
            # A new process never uses an earlier process's holder, even if its
            # local worker survived. Closure must be acknowledged before requeue.
            connection.execute(
                "UPDATE shared_claim SET release_requested=1, restart=1, "
                "error=NULL, failed_at=NULL "
                "WHERE daemon_id=?",
                (self.daemon_id,),
            )

    def _claims(self):
        with self.ledger.database.transaction() as connection:
            return [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM shared_claim WHERE daemon_id=? AND released=0 "
                    "ORDER BY local_job_id,generation",
                    (self.daemon_id,),
                )
            ]

    @property
    def jobs(self) -> dict[str, str]:
        return {row["local_job_id"]: row["identity"] for row in self._claims()}

    def active_claim_jobs(self) -> set[str]:
        """Local queued job IDs with an active unreleased shared claim (pending or running)."""
        return {row["local_job_id"] for row in self._claims() if not row["release_requested"]}

    def running_claim_jobs(self) -> set[str]:
        """Local queued job IDs whose active box shared claim is already running."""
        running: set[str] = set()
        for row in self._claims():
            if row["release_requested"] or not row["response"]:
                continue
            try:
                shared = json.loads(row["response"])
            except (TypeError, ValueError):
                continue
            if isinstance(shared, dict) and shared.get("state") == "running":
                running.add(row["local_job_id"])
        return running

    def _claim(self, job: Job):
        from cobox.core.shared_claims import claim_identity

        with self.ledger.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM shared_claim WHERE local_job_id=? ORDER BY generation DESC LIMIT 1",
                (job.id,),
            ).fetchone()
            if row and row["daemon_id"] != self.daemon_id:
                raise SharedAdmissionError(
                    "local claim belongs to another daemon; next: cobox status"
                )
            if row and not row["released"]:
                return dict(row)
            # A released claim only permits another generation after restart.
            if row and not row["restart"]:
                return dict(row)
            generation = row["generation"] + 1 if row else 0
            identity = claim_identity(self.daemon_id, job.id, generation)
            parameters = dict(
                daemon_id=self.daemon_id,
                local_job_id=job.id,
                generation=generation,
                **{"class": job.job_class},
                owner=f"isolated:{job.owner}",
                cwd=self.cwd,
                argv=[
                    "/bin/sh",
                    "-c",
                    'while kill -0 "$1" 2>/dev/null; do sleep 5; done',
                    SHARED_HOLD_MARKER,
                    str(os.getpid()),
                    job.id,
                ],
            )
            # Freeze local demand/provenance/priority as immutable claim parameters
            # (ADR 0017 + ADR 0028 §1). Live memory is NEVER sent here.
            if job.demand is not None:
                parameters["demand"] = job.demand
            if job.demand_source is not None:
                parameters["demand_source"] = job.demand_source
            if job.priority is not None:
                parameters["priority"] = job.priority
            connection.execute(
                "INSERT INTO shared_claim(local_job_id,generation,identity,daemon_id,parameters) "
                "SELECT ?,?,?,?,? WHERE EXISTS (SELECT 1 FROM job WHERE id=? "
                "AND state='queued' AND slot_released_at IS NULL)",
                (
                    job.id,
                    generation,
                    identity,
                    self.daemon_id,
                    json.dumps(parameters, sort_keys=True),
                    job.id,
                ),
            )
            row = connection.execute(
                "SELECT * FROM shared_claim WHERE identity=?",
                (identity,),
            ).fetchone()
            return dict(row) if row else None

    def failures(self) -> dict[str, str]:
        """Recovery bounds still apply while another ceiling or provider holds."""
        with self.ledger.database.transaction() as connection:
            rows = connection.execute(
                "SELECT c.local_job_id,c.error,c.failed_at FROM shared_claim c "
                "JOIN job j ON j.id=c.local_job_id WHERE c.daemon_id=? AND c.released=0 "
                "AND j.state='queued' AND c.error IS NOT NULL",
                (self.daemon_id,),
            ).fetchall()
        return {
            row["local_job_id"]: row["error"]
            for row in rows
            if row["failed_at"] is None
            or time.time() - row["failed_at"] >= POLL_FAILURE_GRACE_SECONDS
        }

    def allows_launch(self, job: Job, *, evidence=None) -> bool:
        row = self._claim(job)
        if row is None:
            return False
        identity = row["identity"]
        if row["error"] and (
            row["failed_at"] is None or time.time() - row["failed_at"] >= POLL_FAILURE_GRACE_SECONDS
        ):
            raise SharedAdmissionError(row["error"])
        if row["release_requested"] or row["released"]:
            self._hold(
                job,
                identity,
                f"waiting for shared cobox claim {identity} release at {self.url}; "
                f"next: cobox job show {job.id}",
                evidence=evidence,
            )
            return False
        shared = json.loads(row["response"]) if row["response"] else None
        # An unavailable observation never licenses a launch from stale evidence.
        if shared and not row["error"]:
            if shared["state"] == "running":
                self.ledger.set_job_hold(job.id, [], evidence=evidence)
                return True
            if shared["state"] not in {"queued", "launching"}:
                raise SharedAdmissionError(
                    f"shared cobox at {self.url}: claim {identity} ended before local launch: "
                    f"{shared['state']}; {shared.get('error') or ''}; "
                    f"next: cobox job show {job.id}"
                )
        message = (
            f"waiting for shared cobox claim {identity} in class {job.job_class} at {self.url}"
        )
        if self._support is None:
            message += "; waiting for declared shared claim support"
        if row["error"]:
            message += f"; {row['error']}"
        elif shared and shared.get("held_reason"):
            message += f"; {shared['held_reason']}"
        message += f"; next: cobox job show {job.id}"
        self._hold(job, identity, message, evidence=evidence)
        return False

    def _update(self, row, **values):
        with self.ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE shared_claim SET "
                + ",".join(f"{key}=?" for key in values)
                + " WHERE identity=? AND daemon_id=?",
                (*values.values(), row["identity"], self.daemon_id),
            )

    def _discover_support(self):
        self._support = None
        self._support = self.feature_support("shared_claim_identity")
        self._support_checked_at = time.monotonic()

    def _legacy(self, row, parameters):
        shared = json.loads(row["response"]) if row["response"] else None
        if row["release_requested"]:
            if shared is None:
                # Legacy submission errors are cleaned up by the listing path.
                return {"id": row["identity"], "state": "cancelled"}
            try:
                current = self._request("GET", f"/{shared['id']}")
                if current["state"] not in TERMINAL_STATES:
                    return self._request("POST", f"/{shared['id']}/cancel")
                return current
            except SharedJobNotFound:
                return {"id": shared["id"], "state": "cancelled"}
        if shared is not None:
            return self._request("GET", f"/{shared['id']}")
        try:
            return self._request(
                "POST",
                "",
                json={key: parameters[key] for key in ("class", "owner", "argv", "cwd")}
                | {"detach": True},
            )
        except SharedAdmissionUnavailable:
            try:
                job = self.ledger.get_job(row["local_job_id"])
                self._cancel_unconfirmed(job, parameters["argv"])
            except ValueError:
                pass
            raise

    def reconcile(self, *, wait: bool = False):
        # A concurrent tick or cancellation records intent and leaves I/O to the
        # current reconciler. The next pass sees it even if creation commits late.
        if not self._reconcile_lock.acquire(blocking=wait):
            return
        try:
            for row in self._claims():
                if row["error"] and row["failed_at"] is None and not row["release_requested"]:
                    continue
                if not row["release_requested"]:
                    try:
                        if self.ledger.get_job(row["local_job_id"]).state != "queued":
                            continue
                    except ValueError:
                        continue
                try:
                    if self._support is None or (
                        self._support is False
                        and time.monotonic() - self._support_checked_at >= SUPPORT_RECHECK_SECONDS
                    ):
                        self._discover_support()
                    parameters = json.loads(row["parameters"])
                    protocol = row["protocol"] or ("identity" if self._support else "legacy")
                    if row["protocol"] is None:
                        self._update(row, protocol=protocol)
                    if protocol == "identity" and not self._support:
                        # Keep probing so an upgraded peer can acknowledge the
                        # earlier identity. Never fall back to legacy submission.
                        self._support = None
                        raise SharedAdmissionUnavailable(
                            "shared cobox no longer declares claim support; next: cobox update"
                        )
                    if protocol == "identity":
                        path = f"/claims/{row['identity']}"
                        try:
                            if row["release_requested"]:
                                shared = self._request("POST", path + "/cancel", json=parameters)
                            elif row["response"]:
                                shared = self._request("GET", f"/{row['identity']}")
                            else:
                                shared = self._request("PUT", path, json=parameters)
                        except SharedJobNotFound as error:
                            # A rollback can remove the routes after declaring support.
                            self._support = None
                            raise SharedAdmissionUnavailable(str(error)) from error
                        if shared["id"] != row["identity"]:
                            raise SharedAdmissionError(
                                "shared cobox returned a different claim identity; "
                                "next: cobox status"
                            )
                    else:
                        shared = self._legacy(row, parameters)
                    previous = json.loads(row["response"]) if row["response"] else None
                    values = dict(response=json.dumps(shared), error=None, failed_at=None)
                    if row["release_requested"] and shared["state"] in TERMINAL_STATES:
                        values["released"] = 1
                    self._update(row, **values)
                    # Wake local admission immediately when a shared claim becomes actionable
                    # (admitted, terminal, or released) without skipping the initial queued hold.
                    if values.get("released") or (
                        shared["state"] not in {"queued", "launching"}
                        and (previous is None or previous.get("state") != shared["state"])
                    ):
                        wake.signal_ledger(
                            self.ledger,
                            "admission",
                            "state",
                            scope=f"job:{row['local_job_id']}",
                            cross_process=False,
                        )
                except SharedAdmissionError as error:
                    transient = isinstance(error, SharedAdmissionUnavailable)
                    # Legacy creation cannot be safely repeated. Its existing
                    # listing cleanup and immediate refusal behavior are retained.
                    if (
                        (
                            row["protocol"] == "legacy"
                            or row["protocol"] is None
                            and self._support is False
                        )
                        and not row["response"]
                        and not row["release_requested"]
                    ):
                        transient = False
                    self._update(
                        row,
                        error=str(error),
                        failed_at=(row["failed_at"] or time.time()) if transient else None,
                    )
                    if row["release_requested"] and row["local_job_id"] not in self._release_failed:
                        self._release_failed.add(row["local_job_id"])
                        self.ledger.append_event(
                            "job.shared_release_failed", row["local_job_id"], str(error)
                        )
                        LOGGER.warning(
                            "could not release shared cobox job %s: %s", row["identity"], error
                        )
        finally:
            self._reconcile_lock.release()

    def release_finished(self, *, shutdown: bool = False) -> None:
        if shutdown:
            with self.ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE shared_claim SET release_requested=1 WHERE daemon_id=? AND released=0",
                    (self.daemon_id,),
                )
        self.reconcile(wait=shutdown)
