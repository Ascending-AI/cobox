"""Shared daemon transport used by durable capacity and port claims."""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

from cobox.core import daemon_leases
from cobox.core.models import Job
from cobox.core.ports import PortRefused

if TYPE_CHECKING:
    from cobox.core.ledger import Ledger

LOGGER = logging.getLogger(__name__)
TERMINAL_STATES = {"succeeded", "failed", "cancelled"}
POLL_FAILURE_GRACE_SECONDS = 30
SUPPORT_RECHECK_SECONDS = 30


class SharedAdmissionError(ValueError):
    pass


class SharedAdmissionUnavailable(SharedAdmissionError):
    pass


class SharedJobNotFound(SharedAdmissionError):
    pass


class SharedTransport:
    def __init__(self, url: str, ledger: Ledger, state_dir: Path, daemon_id: str):
        self.url = url.rstrip("/")
        self.ledger = ledger
        self.cwd = str(state_dir.expanduser().resolve())
        self._release_failed: set[str] = set()
        self.daemon_id = daemon_id
        self._renew_after = 0.0
        self._lease_failed = False

    def renew_lease(self, *, protected=(), claim_observed=None):
        now = time.monotonic()
        if now < self._renew_after:
            return
        self._renew_after = now + daemon_leases.RENEW_INTERVAL_SECONDS
        observed_payload = None
        if callable(claim_observed):
            try:
                observed_payload = claim_observed()
            except Exception:  # noqa: BLE001 - observation failure must never skip lease renewal
                LOGGER.warning(
                    "could not collect claim_observed for daemon lease renewal", exc_info=True
                )
                observed_payload = None
        else:
            observed_payload = claim_observed
        try:
            payload = dict(
                incarnation=daemon_leases.client_incarnation(self.ledger),
                pid=os.getpid(),
                process_start=daemon_leases.process_start(os.getpid()),
                boot_id=daemon_leases.boot_id(),
                state_dir=self.cwd,
                **daemon_leases.protection_snapshot(self.ledger, protected),
            )
            if observed_payload is not None:
                payload["claim_observed"] = observed_payload
            response = self._send("PUT", f"/api/daemons/{self.daemon_id}/lease", json=payload)
            if response.status_code == 409:
                reason = response.json().get("detail", response.text)
                daemon_leases.refused(self.ledger, reason)
                raise SharedAdmissionError(reason)
            response.raise_for_status()
            daemon_leases.accepted(self.ledger, self.url)
        except Exception as error:  # noqa: BLE001 - liveness must never fail admission
            if not self._lease_failed:
                self._lease_failed = True
                LOGGER.warning("could not renew daemon lease at %s: %s", self.url, error)
                try:
                    self.ledger.append_event(
                        "daemon.shared_lease_failed", self.daemon_id, str(error)
                    )
                except Exception:  # noqa: BLE001 - ledger failure cannot fail jobs either
                    LOGGER.warning("could not record daemon lease failure", exc_info=True)
            return
        self._lease_failed = False

    def _send(self, method: str, path: str, **kwargs):
        with httpx.Client(timeout=3, trust_env=False) as client:
            return client.request(method, f"{self.url}{path}", **kwargs)

    def feature_support(self, feature: str) -> bool:
        try:
            response = self._send("GET", "/api/version")
            response.raise_for_status()
            value = response.json()
            if not isinstance(value, dict) or not isinstance(value.get("code_version"), str):
                raise ValueError("expected a cobox version answer")
            declaration = value.get(feature, False)
            if type(declaration) is not bool:
                raise ValueError(f"expected a boolean {feature} support declaration")
            return declaration
        except (httpx.HTTPError, ValueError) as error:
            raise SharedAdmissionUnavailable(
                f"waiting for shared cobox support at {self.url}: {error}; next: cobox status"
            ) from error

    def request_json(self, method: str, path: str, **kwargs):
        try:
            response = self._send(method, path, **kwargs)
            response.raise_for_status()
            return response.json()
        except (httpx.HTTPError, ValueError) as error:
            status = (
                error.response.status_code if isinstance(error, httpx.HTTPStatusError) else None
            )
            transient = status is None or status >= 500 or status in {408, 429}
            reason = str(error)
            if status is not None:
                try:
                    body = error.response.json()
                    reason = (
                        body.get("detail", error.response.text)
                        if isinstance(body, dict)
                        else error.response.text
                    )
                except ValueError:
                    reason = error.response.text
            guidance = "" if "next:" in reason else "; next: cobox status"
            error_class = SharedAdmissionUnavailable if transient else SharedAdmissionError
            if status == 409 and error.response.headers.get("Cobox-Port-Refusal") == "collision":
                error_class = PortRefused
            raise error_class(f"shared cobox at {self.url}: {reason}{guidance}") from error

    def _request(self, method: str, path: str, **kwargs) -> dict | list[dict]:
        try:
            response = self._send(method, f"/api/jobs{path}", **kwargs)
            response.raise_for_status()
            body = response.json()
            listing = method == "GET" and path == ""
            if listing and not isinstance(body, list):
                raise ValueError("expected a list of jobs")
            jobs = body if listing else [body]
            if any(
                not isinstance(job, dict)
                or not isinstance(job.get("id"), str)
                or not isinstance(job.get("state"), str)
                for job in jobs
            ):
                raise ValueError("expected a job object with string id and state")
            return body
        except httpx.TransportError as error:
            raise SharedAdmissionUnavailable(
                f"shared cobox at {self.url} is unreachable: {error}; start it, or run "
                "the isolated daemon with --no-shared-admission; next: cobox status"
            ) from error
        except (httpx.HTTPError, ValueError) as error:
            reason = error.response.text if isinstance(error, httpx.HTTPStatusError) else str(error)
            error_class = (
                SharedAdmissionUnavailable
                if isinstance(error, httpx.HTTPStatusError)
                and (error.response.status_code >= 500 or error.response.status_code in {408, 429})
                else SharedJobNotFound
                if isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 404
                else SharedAdmissionError
            )
            raise error_class(
                f"shared cobox at {self.url} rejected the request: {error}; {reason}; "
                "next: cobox status"
            ) from error

    def _hold(self, job: Job, shared_id: str, message: str, *, evidence=None) -> None:
        self.ledger.set_job_hold(
            job.id,
            [
                dict(
                    ceiling="shared_cobox",
                    resource=shared_id,
                    current=None,
                    threshold=None,
                    configured_threshold=None,
                    comparison="queued",
                    message=message,
                )
            ],
            evidence=evidence,
        )

    def _cancel_unconfirmed(self, job: Job, argv: list[str]) -> None:
        holders = []
        for state in ("queued", "launching", "running"):
            try:
                holders += self._request("GET", "", params={"state": state})
            except SharedAdmissionError as error:
                LOGGER.warning(
                    "could not find shared cobox holder for local job %s: %s", job.id, error
                )
                return
        for holder in {holder["id"]: holder for holder in holders}.values():
            if holder["state"] in TERMINAL_STATES or holder.get("owner") != f"isolated:{job.owner}":
                continue
            holder_argv = holder.get("argv")
            if isinstance(holder_argv, str):
                try:
                    holder_argv = json.loads(holder_argv)
                except ValueError:
                    continue
            if holder_argv != argv:
                continue
            try:
                self._request("POST", f"/{holder['id']}/cancel")
            except SharedJobNotFound:
                pass
            except SharedAdmissionError as error:
                LOGGER.warning("could not cancel shared cobox holder %s: %s", holder["id"], error)
