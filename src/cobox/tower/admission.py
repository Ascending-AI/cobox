"""Startup admission for deployments that cobox does not start itself.

The application calls `cobox admit` before its supervisor starts. It queues a job in the `build`
class whose process is `cobox _admission-hold`, and returns once the daemon has
admitted that job. The hold job keeps the slot until a fresh rollout is available,
a managed stack is freshly ready, a namespaceless supervisor stays alive through the startup window,
the caller exits or the timeout passes. It never changes deployment readiness.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import suppress

import httpx

from cobox.core import shell
from cobox.core.http import request
from cobox.core.models import parse_duration, parse_timestamp, utc_now
from cobox.core.version import cli_prog

TERMINAL_STATES = {"succeeded", "failed", "cancelled"}
POLL_SECONDS = 2.0
HOLD_POLL_SECONDS = 5.0
REPORT_SECONDS = 30.0
EXTERNAL_STARTUP_SECONDS = 600.0
INTERRUPTED = 130
ADMISSION_STARTED = "cobox: startup admission hold initialized"
ADMISSION_CONFIG_FAILED = "cobox: startup admission configuration failed"


class AdmissionError(RuntimeError):
    pass


def _json(response: httpx.Response) -> dict:
    if response.status_code >= 400:
        try:
            detail = response.json().get("detail", response.text)
        except ValueError:
            detail = response.text
        raise AdmissionError(str(detail))
    return response.json()


def _deployment(client: httpx.Client, instance: str) -> dict | None:
    response = request(client, "GET", f"/api/deployments/{instance}")
    if response.status_code == 404:
        return None
    return _json(response)


def _waiting_message(client: httpx.Client, job_class: str) -> str:
    try:
        status = _json(request(client, "GET", "/api/status"))
    except (httpx.HTTPError, AdmissionError):
        return f"waiting for a {job_class} slot"
    held = status.get("held_reason")
    if held:
        return f"waiting for admission: {held}"
    reservations = status.get("reservations") or {}
    active = reservations.get("active_count")
    if isinstance(active, int) and active > 0:
        return f"waiting for {job_class} admission headroom ({active} active job(s))"
    holding = (status.get("jobs_slot_holding") or {}).get(job_class)
    slots = (status.get("slots") or {}).get(job_class)
    if holding is not None and slots is not None:
        return f"waiting for a {job_class} slot ({holding}/{slots} in use)"
    return f"waiting for {job_class} admission"


def admit(
    client: httpx.Client,
    *,
    instance: str,
    job_class: str,
    owner: str,
    checkout: str,
    pid: int,
    timeout: str,
    demand: dict | None = None,
    priority: str | None = None,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> int:
    """Queue a startup hold for INSTANCE and wait until cobox admits it."""
    try:
        parse_duration(timeout)
    except ValueError as error:
        raise AdmissionError(f"--timeout: {error}") from error
    deployment = _deployment(client, instance)
    if deployment and deployment.get("kind") == "cobox" and deployment.get("state") != "gone":
        print(
            f"{cli_prog()}: {instance} is a cobox deployment; its deploy job holds admission",
            file=sys.stderr,
        )
        return 0

    environment = {key: os.environ[key] for key in ("PATH", "HOME") if key in os.environ}
    for key in ("COBOX_URL", "COBOX_CONFIG"):
        if key in os.environ:
            environment[key] = os.environ[key]
    payload: dict = {
        "class": job_class,
        "owner": owner,
        "argv": [
            sys.executable,
            "-m",
            "cobox",
            "_admission-hold",
            "--instance",
            instance,
            "--pid",
            str(pid),
            "--timeout",
            timeout,
        ],
        "cwd": checkout,
        "env": environment,
        "detach": True,
    }
    if demand is not None:
        payload["demand"] = demand
    if priority is not None:
        payload["priority"] = priority
    submit_response = request(client, "POST", "/api/jobs", json=payload)
    job = _json(submit_response)
    job_id = job["id"]
    print(
        f"{cli_prog()}: queued startup admission for {instance} as job {job_id}",
        file=sys.stderr,
    )

    def _header_version(response: httpx.Response) -> int | None:
        raw = response.headers.get("Cobox-State-Version")
        if raw is not None:
            try:
                return int(raw)
            except ValueError:
                return None
        return None

    use_long_poll = sleep is time.sleep
    state_version = _header_version(submit_response) if use_long_poll else None
    last_state: str | None = None
    last_held: str | None = None
    running_poll_seconds = 0.05
    min_poll_floor_seconds = 0.25

    def cancel() -> None:
        with suppress(httpx.HTTPError):
            request(client, "POST", f"/api/jobs/{job_id}/cancel")

    previous = signal.getsignal(signal.SIGTERM)

    def on_term(_signum, _frame) -> None:
        raise KeyboardInterrupt

    try:
        signal.signal(signal.SIGTERM, on_term)
    except ValueError:
        previous = None
    try:
        last_report = monotonic()
        while True:
            prev_state = last_state
            prev_held = last_held
            poll_started = monotonic()
            long_polled = False
            try:
                if (
                    use_long_poll
                    and state_version is not None
                    and last_state in {"queued", "launching"}
                ):
                    until_report = max(0.5, REPORT_SECONDS - (monotonic() - last_report))
                    wait_s = min(10.0, until_report)
                    long_polled = True
                    job_response = request(
                        client,
                        "GET",
                        f"/api/jobs/{job_id}",
                        params={
                            "wait_seconds": wait_s,
                            "after_state": last_state,
                            "after_version": state_version,
                        },
                        timeout=max(20.0, wait_s + 10.0),
                    )
                else:
                    job_response = request(client, "GET", f"/api/jobs/{job_id}")
                job = _json(job_response)
                state_version = _header_version(job_response) if use_long_poll else None
            except httpx.TransportError:
                cancel()
                raise AdmissionError(
                    f"lost contact with the daemon while job {job_id} was queued"
                ) from None
            state = job["state"]
            held_reason = job.get("held_reason")
            last_state = state
            last_held = held_reason
            initialized = state == "succeeded"
            if state == "running":
                try:
                    log = request(client, "GET", f"/api/jobs/{job_id}/log", params={"tail": 4000})
                except httpx.TransportError:
                    cancel()
                    raise AdmissionError(
                        f"lost contact with the daemon while job {job_id} was starting"
                    ) from None
                if log.is_success:
                    if ADMISSION_CONFIG_FAILED in log.text:
                        raise AdmissionError(log.text.strip()[-4000:])
                    initialized = ADMISSION_STARTED in log.text
            if initialized:
                print(f"{cli_prog()}: admitted {instance} (job {job_id})", file=sys.stderr)
                return 0
            if state in TERMINAL_STATES:
                try:
                    log = request(client, "GET", f"/api/jobs/{job_id}/log", params={"tail": 4000})
                    if log.is_success and log.text.strip():
                        print(log.text.strip()[-4000:], file=sys.stderr)
                except httpx.HTTPError:
                    pass
                raise AdmissionError(
                    f"startup admission job {job_id} {state}: {job.get('error') or 'no reason'}"
                )
            if monotonic() - last_report >= REPORT_SECONDS:
                print(f"{cli_prog()}: {_waiting_message(client, job_class)}", file=sys.stderr)
                last_report = monotonic()
            if use_long_poll and state_version is not None:
                if state == "running":
                    sleep(running_poll_seconds)
                    running_poll_seconds = min(POLL_SECONDS, running_poll_seconds * 2.0)
                elif long_polled and (state, held_reason) == (prev_state, prev_held):
                    remaining = min_poll_floor_seconds - (monotonic() - poll_started)
                    if remaining > 0:
                        sleep(remaining)
            else:
                sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        cancel()
        print(f"{cli_prog()}: cancelled startup admission job {job_id}", file=sys.stderr)
        return INTERRUPTED
    finally:
        if previous is not None:
            signal.signal(signal.SIGTERM, previous)


def _process_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _namespace_available(namespace: str, started, generations: dict[str, dict[str, int]]) -> bool:
    """Require all Deployments available and evidence of a rollout since startup."""
    try:
        result = shell.run(
            [
                "kubectl",
                "-n",
                namespace,
                "get",
                "deployments",
                "--request-timeout=10s",
                "-o",
                "json",
            ],
            timeout=15,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip()[-500:] or "kubectl failed")
        deployments = json.loads(result.stdout)["items"]
        if not isinstance(deployments, list) or not deployments:
            return False
        has_replicas = False
        current = {}
        for deployment in deployments:
            desired = deployment["spec"].get("replicas", 1)
            metadata = deployment.get("metadata", {})
            generation = metadata.get("generation")
            uid = metadata.get("uid")
            if (
                type(desired) is not int
                or desired < 0
                or type(generation) is not int
                or generation <= 0
                or not isinstance(uid, str)
                or not uid
            ):
                return False
            current[uid] = generation
            has_replicas |= desired > 0
        baseline = generations.setdefault(namespace, current.copy())
        for deployment in deployments:
            desired = deployment["spec"].get("replicas", 1)
            generation = deployment["metadata"]["generation"]
            status = deployment.get("status", {})
            for key, required in (
                ("observedGeneration", generation),
                ("updatedReplicas", desired),
                ("availableReplicas", desired),
            ):
                value = status.get(key, 0)
                if type(value) is not int or value < required:
                    return False
        if not has_replicas:
            return False
        if any(
            uid not in baseline or generation > baseline[uid] for uid, generation in current.items()
        ):
            return True
        result = shell.run(
            [
                "kubectl",
                "-n",
                namespace,
                "get",
                "replicasets",
                "--request-timeout=10s",
                "-o",
                "json",
            ],
            timeout=15,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip()[-500:] or "kubectl failed")
        newest = {}
        for replica_set in json.loads(result.stdout)["items"]:
            metadata = replica_set["metadata"]
            for owner in metadata.get("ownerReferences", []):
                uid = owner.get("uid")
                if (
                    owner.get("kind") == "Deployment"
                    and owner.get("controller") is True
                    and uid in current
                ):
                    created = parse_timestamp(metadata["creationTimestamp"])
                    newest[uid] = max(newest.get(uid, created), created)
        return any(created >= started for created in newest.values())
    except (
        OSError,
        RuntimeError,
        subprocess.SubprocessError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
    ) as error:
        print(f"could not read Deployments in {namespace}: {error}")
        return False


def hold(
    client: httpx.Client,
    *,
    instance: str,
    pid: int,
    timeout: str,
    sleep: Callable[[float], None] = time.sleep,
    alive: Callable[[int], bool] = _process_alive,
    available: Callable[[str], bool] | None = None,
    now=utc_now,
) -> int:
    """Hold startup admission until readiness, stable external startup, exit or timeout."""
    # Compared with whole-second timestamps (last_seen_at, Kubernetes creationTimestamp).
    started = now().replace(microsecond=0)
    deadline = started + parse_duration(timeout)
    observed_pid = None
    observed_since = None
    generations = {}
    available = available or (
        lambda namespace: _namespace_available(namespace, started, generations)
    )
    while True:
        if not alive(pid):
            print(f"caller {pid} exited; releasing the slot for {instance}")
            return 0
        try:
            deployment = _deployment(client, instance)
        except (httpx.HTTPError, AdmissionError, ValueError) as error:
            print(f"could not read {instance}: {error}")
            deployment = None
        if (
            deployment
            and deployment.get("namespace")
            and not deployment.get("adapter_unknown")
            and deployment.get("state") not in {"gone", "paused", "stopping", "retained"}
            and not (deployment.get("notes") or "").startswith("destroy failed")
        ):
            if _freshly_ready(deployment, started, alive):
                print(f"{instance} freshly ready with live supervisor; releasing the slot")
                return 0
            # Only Kubernetes stacks have namespace Deployments that show a fresh rollout.
            if deployment.get("runtime") in (None, "kubernetes") and available(
                deployment["namespace"]
            ):
                print(
                    f"{instance} namespace Deployments are available after a fresh rollout; "
                    "releasing the slot"
                )
                return 0
        stack_pid = _startup_process(deployment, started, alive) if deployment else None
        if stack_pid != observed_pid or stack_pid is None:
            observed_pid = stack_pid
            observed_since = now() if stack_pid is not None else None
        if observed_since is not None and (now() - observed_since).total_seconds() >= (
            EXTERNAL_STARTUP_SECONDS
        ):
            print(
                f"{instance} supervisor stayed alive for {EXTERNAL_STARTUP_SECONDS:g}s; "
                "releasing the startup slot"
            )
            return 0
        if now() >= deadline:
            print(f"{instance} not ready after {timeout}; releasing the slot")
            return 0
        sleep(HOLD_POLL_SECONDS)


def _startup_process(deployment, started, alive):
    if (
        deployment.get("kind") not in {"registered", "adopted"}
        or deployment.get("namespace")
        or deployment.get("adapter_unknown")
        or deployment.get("state") in {"gone", "paused", "stopping", "retained"}
        or (deployment.get("notes") or "").startswith("destroy failed")
    ):
        return None
    pid = (
        deployment.get("supervisor_pid")
        if "supervisor_pid" in deployment
        else deployment.get("tilt_pid")
    )
    seen = deployment.get("last_seen_at")
    if not pid or not seen:
        return None
    try:
        return pid if parse_timestamp(seen) >= started and alive(pid) else None
    except ValueError:
        return None


def _freshly_ready(deployment, started, alive):
    if deployment.get("legacy") is not False or deployment.get("state") != "ready":
        return False
    pid = (
        deployment.get("supervisor_pid")
        if "supervisor_pid" in deployment
        else deployment.get("tilt_pid")
    )
    seen = deployment.get("last_seen_at")
    if type(pid) is not int or pid <= 0 or not seen:
        return False
    try:
        return parse_timestamp(seen) >= started and alive(pid)
    except (ValueError, TypeError):
        return False
