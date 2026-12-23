"""HTTP attempt boundaries and recovery using cobox's existing durable work."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import threading
import time
import uuid
from pathlib import Path

from fastapi import HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from starlette.concurrency import run_in_threadpool

from cobox.core import attempts, daemon_leases
from cobox.core.refusals import Refusal
from cobox.hangar import lifecycle
from cobox.tower.jobs import CANCELLED_BY_REQUEST, MISSING_PATH

LOGGER = logging.getLogger(__name__)
REV_PARSE_TIMEOUT = 0.05

PATHS = dict(
    register="register",
    put_prepared_state="prepared-state",
    lease="lease",
    release_lease="release",
    release_for_deployment="release",
    submit_job="run",
    create_shared_claim="run",
    cancel_shared_claim="cancel",
    cancel_job="cancel",
    adopt_deployment="adopt",
    build_fixture="build",
    ensure_fixture="select",
    resume_fixture="resume",
    discard_fixture="discard",
    remove_fixture="remove",
    verify_fixture="verify",
    borrow_fixture="borrow",
    release_fixture_borrow="release",
)


def advice(record) -> str:
    if record["kind"] == "submit_job":
        return "cobox jobs"
    if record["instance"]:
        return f"cobox show {record['instance']}"
    return "cobox events"


def failure(detail, record, *, next_command=None, fallback_command=None) -> dict:
    code, command = None, None
    reason_fallback = False
    code_source = None
    if isinstance(detail, dict):
        blockers = detail.get("blockers") or []
        first = blockers[0] if blockers else detail
        code = first.get("code")
        code_source = first.get("source", "cobox") if code else None
        reason = first.get("reason") or detail.get("reason")
        reason_fallback = not bool(reason)
        reason = reason or "request refused"
        command = first.get("next") or detail.get("build_command")
        evidence = first.get("evidence") or {}
        command = (
            command
            or evidence.get("next")
            or evidence.get("command")
            or evidence.get("next_command")
        )
    else:
        reason_fallback = detail is None or not str(detail).strip()
        reason = str(detail) if detail is not None else "request failed"
    command_reason = str(getattr(reason, "reason", reason))
    for marker in (
        "; job stop refused or failed:",
        "; adapter detail:",
        "; stderr=",
        "; stderr tail:",
    ):
        command_reason = command_reason.partition(marker)[0]
    if not command and "next: " in command_reason:
        command = command_reason.rpartition("next: ")[2]
    return dict(
        reason_code=code,
        reason_code_source=code_source,
        reason=attempts.summary(reason),
        next_command=next_command or command or fallback_command or advice(record),
        reason_fallback=reason_fallback,
        next_command_fallback=not bool(next_command or command),
    )


@attempts.queued
def project(database, attempt_id, result):
    if not isinstance(result, dict):
        return
    deployment = result.get("deployment") or (result if "uid" in result else {})
    fixture = result.get("fixture") or (result if "corpus" in result else {})
    drift = result.get("fixture_drift") or {}
    values = {}
    for key, value in dict(
        path=result.get("action"),
        instance=deployment.get("instance")
        or result.get("instance")
        or result.get("deployment_instance"),
        deployment_uid=deployment.get("uid") or result.get("uid"),
        deploy_unit_name=deployment.get("deploy_unit_name"),
        fixture_id=fixture.get("id") or deployment.get("fixture_id"),
        fixture_identity=fixture.get("identity"),
        fixture_inputs=fixture.get("inputs"),
        lease_id=(result.get("lease") or {}).get("id"),
        target_revision=result.get("target_revision")
        or drift.get("target_revision")
        or deployment.get("revision")
        or result.get("revision")
        or fixture.get("source_rev"),
        result_state=deployment.get("state")
        or result.get("state")
        or result.get("status")
        or fixture.get("state"),
        subject_id=result.get("id") or result.get("materialization_id"),
        fixture_drift_summary=drift.get("summary"),
        target_identity=deployment.get("target_identity"),
        target_migrations_tree=deployment.get("target_migrations_tree"),
        configuration_fingerprint=deployment.get("configuration_fingerprint"),
        fixture_verification=deployment.get("fixture_verification"),
    ).items():
        if value is not None:
            values[key] = value
    for key in (
        "target_identity",
        "target_migrations_tree",
        "configuration_fingerprint",
        "fixture_verification",
    ):
        if key in deployment:
            values[key] = deployment[key]
    if result.get("reused") is not None and "dry_run" not in result:
        values["path"] = (
            "share"
            if result["reused"]
            else ("capture" if fixture.get("provenance") == "capture" else "build")
        )
    if values or result.get("job") or result.get("operation"):
        with attempts.transaction(database) as connection:
            if values:
                assignments = ", ".join(f"{key}=?" for key in values)
                connection.execute(
                    f"UPDATE attempt SET {assignments} WHERE id=? AND finished_at IS NULL",
                    (*values.values(), attempt_id),
                )
            job = result.get("job")
            if job:
                connection.execute(
                    "INSERT OR IGNORE INTO attempt_job SELECT id, ?, 'worker' FROM attempt "
                    "WHERE id=? AND finished_at IS NULL",
                    (job["id"], attempt_id),
                )
            operation = result.get("operation")
            if operation:
                connection.execute(
                    "UPDATE attempt SET operation_id=? WHERE id=? AND finished_at IS NULL",
                    (operation["id"], attempt_id),
                )
            attempts.inherit_clock(connection, attempt_id)


def settle(ledger, attempt_id, *, recovering=False):
    database = ledger.database
    record = attempts.get(database, attempt_id, wait=False)
    if record is None or record["finished_at"]:
        return
    with attempts.transaction(database) as connection:
        work = attempts.jobs(connection, attempt_id)
        operation = connection.execute(
            "SELECT * FROM lifecycle_operation WHERE id=?", (record["operation_id"],)
        ).fetchone()
        deployment = connection.execute(
            "SELECT * FROM deployment WHERE instance=? AND uid=?",
            (record["instance"], record["deployment_uid"]),
        ).fetchone()
        failed_start = bool(deployment and deployment["readiness_failure"])
        verdict_command = (
            attempts.readiness_next_command(deployment["readiness_failure"]) if deployment else None
        )
    if operation is not None:
        if operation["state"] in lifecycle.ACTIVE:
            return
        result = json.loads(operation["result"]) if operation["result"] else {}
        project(database, attempt_id, result)
        error = operation["error"] or "; ".join(result.get("errors") or [])
        attempts.finish(
            database,
            attempt_id,
            outcome="failed" if error else "succeeded",
            at=operation["finished_at"],
            **(
                failure(
                    error,
                    record,
                    next_command=verdict_command
                    if verdict_command and deployment["readiness_failure"] in error
                    else None,
                )
                if error
                else {}
            ),
        )
        return
    if (
        record["kind"] == "deploy"
        and deployment
        and deployment["state"] != "gone"
        and not any(job["role"] == "worker" for job in work)
        and (deployment["adapter_unknown"] or deployment["state"] in {"starting", "stopping"})
        and not failed_start
    ):
        # Wait for discovery's verdict. A recorded failure ends the client wait
        # even if the deployment can recover later; the final attempt stays frozen.
        return
    if (
        record["kind"] == "deploy"
        and record["deploy_unit_name"]
        and not any(job["role"] == "worker" for job in work)
    ):
        if record["responded_at"] is None and attempts.recorder_alive(record):
            return
        # A ready observation can precede the deploy worker's return from its
        # adapter call and fixture verification. Let that worker close its clock
        # and report the outcome; recovery only supplies a lost worker's result.
        if not failed_start and lifecycle._unit_alive(record["deploy_unit_name"]) is True:
            return
        # Discovery resolves stopped workers and uncertain adapter answers. Never
        # freeze a starting claim before its readiness observation arrives.
        if deployment:
            project(database, attempt_id, {"deployment": dict(deployment)})
            succeeded = deployment["state"] == "ready" and (
                not record["target_revision"]
                or (deployment["revision"] or deployment["checkout_revision"]) is None
                or (deployment["revision"] or deployment["checkout_revision"])
                == record["target_revision"]
            )
            external = next(
                (
                    job
                    for job in work
                    if job["end_reason"] in {"stopped_externally", "stopped_by_cobox"}
                ),
                None,
            )
            if deployment["readiness_failure"]:
                external = None
            attempts.finish(
                database,
                attempt_id,
                outcome="succeeded" if succeeded else "interrupted" if external else "failed",
                result_state=deployment["state"],
                **(
                    {}
                    if succeeded
                    else {
                        **failure(
                            deployment["readiness_failure"]
                            or deployment["notes"]
                            or "deploy interrupted",
                            record,
                            next_command=verdict_command,
                        ),
                        "reason_fallback": not bool(
                            deployment["readiness_failure"] or deployment["notes"]
                        ),
                        **(
                            {
                                "reason_code": external["end_reason"],
                                "reason": external["error"],
                                "reason_fallback": not bool(external["error"]),
                            }
                            if external and not deployment["readiness_failure"]
                            else {}
                        ),
                    }
                ),
            )
            return
        if recovering and (
            record["responded_at"] is not None or not attempts.recorder_alive(record)
        ):
            attempts.finish(
                database,
                attempt_id,
                outcome="interrupted",
                reason="deployment claim was removed",
                next_command="cobox events",
                next_command_fallback=True,
            )
        return
    if work:
        primary = next((job for job in work if job["role"] == "worker"), work[0])
        if primary["state"] in {"queued", "launching", "running"}:
            return
        succeeded = primary["state"] == "succeeded"
        readiness_failure = bool(
            deployment
            and deployment["readiness_failure"]
            and deployment["readiness_failure"] in (primary["error"] or "")
        )
        values = dict(result_state=primary["state"], exit_code=primary["exit_code"])
        if record["kind"] == "deploy" and deployment:
            project(database, attempt_id, {"deployment": dict(deployment)})
            # A retarget worker exits successfully only after verification and
            # readiness. A later pause, retarget or destroy cannot undo that.
        if not succeeded:
            values.update(
                failure(
                    primary["error"] or primary["state"],
                    record,
                    next_command=verdict_command if readiness_failure else None,
                    fallback_command=f"cobox job show {primary['id']}",
                )
            )
            values["reason_fallback"] = not bool(primary["error"])
            if (
                primary["end_reason"] in {"stopped_externally", "stopped_by_cobox", MISSING_PATH}
                and not readiness_failure
            ):
                values["reason_code"] = primary["end_reason"]
            elif primary["exit_code"] is not None:
                values["reason_code"] = "command_exit"
        if record["kind"] in {"build_fixture", "resume_fixture"} and record["fixture_id"]:
            with attempts.transaction(database) as connection:
                fixture = connection.execute(
                    "SELECT * FROM fixture WHERE id=?", (record["fixture_id"],)
                ).fetchone()
            if fixture:
                project(database, attempt_id, {"fixture": dict(fixture)})
                values["result_state"] = fixture["state"]
                if fixture["notes"] and not succeeded:
                    values["reason"] = fixture["notes"]
                    values["reason_fallback"] = False
        attempts.finish(
            database,
            attempt_id,
            outcome="succeeded"
            if succeeded
            else (
                "interrupted"
                if primary["end_reason"] == "stopped_externally"
                or (
                    record["kind"] == "deploy"
                    and primary["end_reason"] == "stopped_by_cobox"
                    and not readiness_failure
                )
                else "cancelled"
                if primary["error"] == CANCELLED_BY_REQUEST
                else "failed"
            ),
            at=primary["finished_at"],
            **values,
        )
        return
    if recovering and not attempts.recorder_alive(record):
        attempts.finish(
            database,
            attempt_id,
            outcome="interrupted",
            reason="daemon stopped before recording an outcome",
            next_command=advice(record),
            next_command_fallback=True,
        )


def _app_repository(config, checkout):
    """The configured app entry whose repository `checkout` is, if any."""
    try:
        path = Path(checkout).resolve()
    except (OSError, RuntimeError, ValueError):
        return None
    return next(
        (
            app
            for app in config.app_entries
            if app.repository is not None and Path(app.repository).resolve() == path
        ),
        None,
    )


def _repository_revision(app, row):
    """The commit a no-call attempt's `diagnose` reads its repository at: the attempt's resolved
    target, else, for an attempt that resolved none, the repository's current revision. A target
    that no longer resolves raises, so the capture records `unavailable`; never the working tree."""
    from cobox.hangar.app import revision as app_revision

    repository = Path(app.repository)
    if row["target_revision"]:
        return app_revision.resolve(repository, row["target_revision"])
    return app_revision.current(repository, setting=app.repository_setting)[1]


def diagnose_sources(ledger):
    from cobox.core import details
    from cobox.hangar.app.runtime import at_recorded_revision, in_checkout

    details.skip_ineligible(ledger.database)
    with attempts.transaction(ledger.database) as connection:
        rows = connection.execute(
            "SELECT a.*, d.checkout_path, detail.checkout AS adapter_checkout, "
            "COALESCE(detail.instance,a.instance) AS source_instance "
            "FROM attempt a LEFT JOIN attempt_detail detail "
            "ON detail.attempt_id=a.id LEFT JOIN deployment d "
            "ON d.instance=COALESCE(detail.instance,a.instance) "
            "WHERE a.outcome IN ('failed','interrupted') AND "
            + details.ELIGIBLE
            + " AND detail.argv IS NULL AND detail.diagnose_status IS NULL "
            "AND detail.expired_at IS NULL ORDER BY a.finished_at, a.id LIMIT 128"
        ).fetchall()
    for row in rows:
        with attempts.recording():
            try:
                source = json.loads(row["target"]).get("source")
            except (ValueError, AttributeError):
                source = None
            config = ledger.config_provider() if ledger.config_provider else ledger.config
            checkout = row["adapter_checkout"] or row["checkout_path"] or source
            revision = None
            try:
                if not checkout:
                    raise ValueError("no recorded checkout")
                # A request source that is an app's repository is read at a commit, never
                # through its working tree; a deployment fork or a caller's checkout is its own.
                app = (
                    None
                    if row["adapter_checkout"] or row["checkout_path"]
                    else _app_repository(config, checkout)
                )
                if app is None:
                    adapter = in_checkout(checkout, config)
                else:
                    revision = _repository_revision(app, row)
                    adapter = at_recorded_revision(app.repository, revision, config)
            except (OSError, ValueError, RuntimeError):
                with attempts.transaction(ledger.database) as connection:
                    connection.execute(
                        "INSERT OR IGNORE INTO attempt_detail(attempt_id) VALUES (?)", (row["id"],)
                    )
                    connection.execute(
                        "UPDATE attempt_detail SET diagnose_status='unavailable' "
                        "WHERE attempt_id=? "
                        "AND diagnose_status IS NULL",
                        (row["id"],),
                    )
                continue
            if not adapter.manifest.supports("diagnose"):
                with attempts.transaction(ledger.database) as connection:
                    connection.execute(
                        "INSERT OR IGNORE INTO attempt_detail(attempt_id) VALUES (?)", (row["id"],)
                    )
                    connection.execute(
                        "UPDATE attempt_detail SET diagnose_status='unavailable' "
                        "WHERE attempt_id=? "
                        "AND diagnose_status IS NULL",
                        (row["id"],),
                    )
                continue
            flags = ["--instance", row["source_instance"]] if row["source_instance"] else []
            with attempts.bound(ledger.database, row["id"]):
                details.source(
                    adapter.checkout,
                    adapter._argv(["diagnose"], flags),
                    instance=row["source_instance"],
                    kubeconfig=adapter.env.get("KUBECONFIG"),
                    settings=config.recording,
                    revision=revision,
                )


def diagnose_place(ledger):
    """Where a retained `diagnose` runs: its recorded checkout, or, for a detail recorded at a
    commit, a checkout of that commit that nobody edits."""
    from contextlib import contextmanager

    from cobox.hangar.app.revision import at_commit

    @contextmanager
    def place(record):
        argv = json.loads(record["argv"])
        if not record.get("revision"):
            yield record["checkout"], argv
            return
        config = ledger.config_provider() if ledger.config_provider else ledger.config
        repository = Path(record["checkout"])
        with at_commit(repository, record["revision"], config.state_dir) as checkout:
            command = Path(argv[0])
            if command.is_absolute() and command.is_relative_to(repository):
                argv[0] = str(checkout / command.relative_to(repository))
            yield str(checkout), argv

    return place


def maintain_details(ledger):
    from cobox.core import details

    diagnose_sources(ledger)
    config = ledger.config_provider() if ledger.config_provider else ledger.config
    details.maintain(ledger.database, config)


def recover(ledger):
    from cobox.core import details

    with attempts.recording():
        if details.enabled(ledger.database):
            config = ledger.config_provider() if ledger.config_provider else ledger.config
            details.maintain_running_logs(ledger.database, config)
            if time.monotonic() >= getattr(ledger, "_detail_maintenance_at", 0):
                config = ledger.config_provider() if ledger.config_provider else ledger.config
                writer = attempts.writer(ledger.database)
                writer.submit(details.prune, ledger.database, config, maintenance=True)
                ledger._detail_maintenance_at = time.monotonic() + 30
            writer = attempts.writer(ledger.database)
            writer.submit(maintain_details, ledger, recovery_id="attempt-details", maintenance=True)
    writer = attempts.writer(ledger.database)
    if not writer.recovery_ready():
        return
    deadline = time.monotonic() + 1
    cursor = getattr(ledger, "_attempt_recovery_cursor", ("", ""))
    with attempts.transaction(ledger.database) as connection:
        pending = connection.execute(
            "SELECT received_at, id FROM attempt WHERE finished_at IS NULL "
            "AND (received_at, id) > (?, ?) ORDER BY received_at, id LIMIT 128",
            cursor,
        ).fetchall()
        if not pending and cursor != ("", ""):
            pending = connection.execute(
                "SELECT received_at, id FROM attempt WHERE finished_at IS NULL "
                "ORDER BY received_at, id LIMIT 128"
            ).fetchall()
    if not pending:
        ledger._attempt_recovery_cursor = ("", "")
    for row in pending:
        if time.monotonic() >= deadline:
            break
        # Advance even when a row raises or stays active, so later work gets a turn.
        ledger._attempt_recovery_cursor = (row["received_at"], row["id"])
        with attempts.recording():
            writer.submit(settle, ledger, row["id"], recovering=True, recovery_id=row["id"])


def with_metadata(response, metadata):
    response.headers["Cobox-Attempt-Id"] = metadata["attempt_id"]
    response.headers["Cobox-Time-Receipt"] = metadata["time_receipt"]
    with attempts.recording():
        result = json.loads(response.body)
        if isinstance(result, dict):
            result.update(metadata)
        elif isinstance(result, list):
            result = [dict(item, **metadata) if isinstance(item, dict) else item for item in result]
        response.body = json.dumps(result).encode()
        response.headers["content-length"] = str(len(response.body))
    return response


def _default_source(config):
    """The only app's repository; with several apps an attempt records no default source."""
    entries = config.app_entries
    return entries[0].repository if len(entries) == 1 else None


def route_class(ledger, config):
    creating_claim = asyncio.Lock()

    class AttemptRoute(APIRoute):
        def get_route_handler(self):
            handler = super().get_route_handler()
            if self.methods <= {"GET", "HEAD", "OPTIONS"} or self.name in {
                "provider_check",
                "heartbeat",
                "renew_daemon_lease",
            }:
                return handler
            headers = {
                "Cobox-Attempt-Id": {"schema": {"type": "string"}},
                "Cobox-Time-Receipt": {"schema": {"type": "string"}},
            }
            self.responses.setdefault(self.status_code or 200, {}).setdefault("headers", headers)

            async def record_request(request: Request):
                attempt_id = uuid.uuid4().hex
                values = dict(kind=self.name, instance=None)

                with attempts.recording():
                    try:
                        body = await request.json()
                    except (ValueError, UnicodeError):
                        body = {}
                    if not isinstance(body, dict):
                        body = {}
                    body = {
                        key: value
                        for key, value in body.items()
                        if isinstance(value, (str, bool, type(None)))
                    }
                    instance = request.path_params.get("instance") or body.get("instance")
                    source = body.get("source") or body.get("checkout") or _default_source(config)
                    if isinstance(source, (str, Path)):
                        try:
                            source = str(Path(source).resolve())
                        except (OSError, RuntimeError, ValueError):
                            source = str(source)
                    else:
                        source = None
                    revision = body.get("rev")
                    local = body.get("source") or body.get("checkout")
                    if self.name == "deploy":
                        # Local identity lookup only, with a small deadline and no fetch.
                        with attempts.recording():
                            if instance:
                                instance = await run_in_threadpool(
                                    ledger.resolve_instance, instance
                                )
                        # With no checkout of its own, a name means origin's ref, which only
                        # the handler asks for; the repository's local branches never answer.
                        with attempts.recording():
                            resolved = None
                            if local:
                                resolved = await run_in_threadpool(
                                    subprocess.run,
                                    [
                                        "git",
                                        "-C",
                                        str(source),
                                        "rev-parse",
                                        "--verify",
                                        "--end-of-options",
                                        f"{revision}^{{commit}}",
                                    ],
                                    capture_output=True,
                                    text=True,
                                    timeout=REV_PARSE_TIMEOUT,
                                    check=False,
                                )
                            if resolved is not None and resolved.returncode == 0:
                                revision = resolved.stdout.strip()
                    values = dict(
                        id=attempt_id,
                        kind=self.name,
                        owner=body.get("owner") or "unknown",
                        target=attempts.target(
                            source=source,
                            revision=revision,
                            instance=instance,
                            fixture=body.get("fixture"),
                            recipe=body.get("recipe"),
                            build_mode="release" if body.get("release") else "fastbuild",
                        ),
                        # A name not yet resolved is not a target; the handler records it.
                        target_revision=revision if self.name == "deploy" and local else None,
                        requested_revision=body.get("rev"),
                        recipe=body.get("recipe"),
                        requested_fixture=body.get("fixture"),
                        fixture_id=request.path_params.get("fixture_id"),
                        build_mode="release" if body.get("release") else "fastbuild",
                        dry_run=bool(body.get("dry_run")),
                        received_at=attempts.now(),
                        instance=instance,
                        subject_id=next(
                            (
                                request.path_params[key]
                                for key in (
                                    "job_id",
                                    "lease_id",
                                    "borrow_id",
                                    "daemon_id",
                                    "identity",
                                )
                                if key in request.path_params
                            ),
                            None,
                        ),
                        path=PATHS.get(self.name, self.name),
                        recorder_pid=os.getpid(),
                        recorder_start=daemon_leases.process_start(os.getpid()),
                        recorder_boot=daemon_leases.boot_id(),
                    )
                    # Validation failures must be durable too. Store only scalar identity fields.
                    for key in (
                        "owner",
                        "requested_revision",
                        "recipe",
                        "requested_fixture",
                        "instance",
                    ):
                        if not isinstance(values[key], (str, type(None))):
                            values[key] = "unknown" if key == "owner" else None

                    attempts.begin(ledger.database, dict(values))

                def accepted_work():
                    with attempts.transaction(ledger.database) as connection:
                        row = connection.execute(
                            "SELECT deploy_unit_name, operation_id, EXISTS (SELECT 1 "
                            "FROM attempt_job WHERE attempt_id=attempt.id) AS jobs, "
                            "EXISTS (SELECT 1 FROM deployment WHERE instance=attempt.instance "
                            "AND uid=attempt.deployment_uid) AS deployment "
                            "FROM attempt WHERE id=?",
                            (attempt_id,),
                        ).fetchone()
                    context = attempts.CURRENT.get()
                    if row and row["deploy_unit_name"] and not row["deployment"]:
                        return False
                    return bool(
                        (row and (row["deploy_unit_name"] or row["operation_id"] or row["jobs"]))
                        or (context and context.accepted)
                    )

                response_reason = {}
                completed_at = None
                with attempts.bound(
                    ledger.database, attempt_id, initial=dict(values)
                ) as request_context:
                    try:
                        if getattr(request.app.state, "stopping", False):
                            raise HTTPException(status_code=503, detail="cobox is stopping")
                        with attempts.step(self.name):
                            response = await handler(request)
                    except (HTTPException, RequestValidationError) as error:
                        detail = (
                            error.detail if isinstance(error, HTTPException) else error.errors()
                        )
                        status = error.status_code if isinstance(error, HTTPException) else 422
                        # Construct the handler's response before touching recording.
                        from fastapi.encoders import jsonable_encoder

                        response = JSONResponse(
                            jsonable_encoder({"detail": detail}),
                            status_code=status,
                            headers=error.headers if isinstance(error, HTTPException) else None,
                        )
                        if status == 503 and getattr(request.app.state, "stopping", False):
                            response.headers.update(
                                {"Cobox-Retry-Safe": "1", "Connection": "close"}
                            )
                        completed_at = attempts.now()
                        with attempts.recording():
                            cause = error.__cause__
                            evidence = getattr(cause, "evidence", None)
                            command = (
                                cause.next_command
                                if isinstance(cause, Refusal)
                                else (
                                    evidence.get("next_command")
                                    if isinstance(evidence, dict)
                                    else None
                                )
                            )
                            reason = failure(detail, values, next_command=command)
                            if reason["reason_code"] is None and isinstance(evidence, dict):
                                reason["reason_code"] = evidence.get("code")
                                reason["reason_code_source"] = (
                                    "cobox" if evidence.get("code") else None
                                )
                            if status == 422:
                                reason.update(
                                    reason="request validation failed",
                                    next_command="cobox --help",
                                    reason_fallback=False,
                                    next_command_fallback=True,
                                )

                            if (
                                attempts.CURRENT.get().accepted
                                and reason["reason_code"] != "port_collision"
                            ):
                                reason["next_command"] = "cobox events"
                                reason["next_command_fallback"] = True
                            response_reason = dict(
                                reason_code=reason["reason_code"],
                                next_command=reason["next_command"],
                            )

                            def refused():
                                if not accepted_work():
                                    context = attempts.CURRENT.get()
                                    failed = (
                                        context
                                        and context.accepted
                                        and reason["reason_code"] != "port_collision"
                                    )
                                    if failed:
                                        reason["next_command"] = "cobox events"
                                        reason["next_command_fallback"] = True
                                    attempts.finish(
                                        ledger.database,
                                        attempt_id,
                                        outcome="failed" if failed else "refused",
                                        at=completed_at,
                                        **({} if failed else {"path": "refused"}),
                                        **reason,
                                    )

                            attempts.submit(ledger.database, refused)
                    except Exception:
                        completed_at = attempts.now()
                        LOGGER.exception("cobox handler failed for attempt %s", attempt_id)
                        response = JSONResponse(
                            {"detail": "unhandled cobox error", "next_command": "cobox status"},
                            status_code=500,
                        )

                        # An accepted worker can outlive the handler. Settlement owns its result.
                        def failed():
                            if not accepted_work():
                                attempts.finish(
                                    ledger.database,
                                    attempt_id,
                                    outcome="failed",
                                    reason="unhandled cobox error",
                                    at=completed_at,
                                    next_command="cobox status",
                                    reason_fallback=True,
                                    next_command_fallback=True,
                                )

                        attempts.submit(ledger.database, failed)
                    else:
                        completed_at = attempts.now()
                        with attempts.recording():
                            result = json.loads(response.body)
                            project(ledger.database, attempt_id, result)

                        def accepted():
                            with (
                                attempts.recording(),
                                attempts.transaction(ledger.database) as connection,
                            ):
                                attempts.bind_work(connection, responded_at=completed_at)
                            work = accepted_work()
                            if work:
                                settle(ledger, attempt_id)
                            elif work is False and not request_context.accepted:
                                attempts.finish(
                                    ledger.database,
                                    attempt_id,
                                    outcome="succeeded",
                                    at=completed_at,
                                )

                        attempts.submit(ledger.database, accepted)
                    # Errors after acceptance must also let settlement proceed.
                    snapshot_ready = threading.Event()
                    snapshot_queued = False
                    with attempts.recording():
                        attempts.update_work(ledger.database, responded_at=completed_at)

                        def snapshot():
                            try:
                                request_context.record = attempts.get(
                                    ledger.database, attempt_id, wait=False
                                )
                            finally:
                                snapshot_ready.set()

                        snapshot_queued = attempts.submit(ledger.database, snapshot)
                    if snapshot_queued:
                        with attempts.recording():
                            await run_in_threadpool(snapshot_ready.wait, 0.25)
                metadata = {
                    **response_reason,
                    "attempt_id": attempt_id,
                    "time_receipt": "Time: pending; attempt recording is queued",
                }
                record_value = request_context.record
                if record_value:
                    metadata["time_receipt"] = record_value["time_receipt"]
                    if record_value["reason"]:
                        metadata.update(
                            reason_code=record_value["reason_code"],
                            next_command=record_value["next_command"],
                        )
                return with_metadata(response, metadata)

            if self.name == "create_shared_claim":
                # Serialize first-create accounting, including retries that overlap
                # before either row exists. Acknowledged repeats bypass both locks.
                async def existing_claim(request):
                    try:
                        body = await request.json()
                    except (ValueError, UnicodeError):
                        return False
                    if not isinstance(body, dict):
                        return False
                    from cobox.core.demand import (
                        DemandError,
                        resolve_priority,
                        resolve_shared_claim_demand,
                        validate_explicit_demand,
                    )
                    from cobox.core.shared_claims import encode_legacy_claim_parameters

                    encoded_legacy = encode_legacy_claim_parameters(body)
                    with ledger.database.transaction() as connection:
                        row = connection.execute(
                            "SELECT claim_parameters, claim_tombstone, demand_json, "
                            "demand_source, priority FROM job WHERE id=?",
                            (request.path_params["identity"],),
                        ).fetchone()
                    if not row or row["claim_parameters"] != encoded_legacy:
                        return False
                    if row["claim_tombstone"] or (
                        row["demand_json"] is None
                        and row["demand_source"] is None
                        and row["priority"] is None
                    ):
                        return True
                    current_config = ledger.config_provider() if ledger.config_provider else config
                    job_class = str(body.get("class", ""))
                    if current_config is not None and job_class in current_config.classes:
                        try:
                            resolved = resolve_shared_claim_demand(
                                current_config,
                                job_class,
                                demand=body.get("demand"),
                                demand_source=body.get("demand_source"),
                                priority=body.get("priority"),
                            )
                        except DemandError:
                            return False
                        return (
                            row["demand_json"] == json.dumps(resolved.demand, sort_keys=True)
                            and row["demand_source"] == resolved.source
                            and row["priority"] == resolved.priority
                        )
                    if body.get("demand") is not None:
                        try:
                            validated = validate_explicit_demand(body["demand"])
                            expected_source = body.get("demand_source") or "explicit"
                            expected_priority = resolve_priority(
                                job_class, priority=body.get("priority"), config=current_config
                            )
                        except DemandError:
                            return False
                        return (
                            row["demand_json"] == json.dumps(validated, sort_keys=True)
                            and row["demand_source"] == expected_source
                            and row["priority"] == expected_priority
                        )
                    return (
                        body.get("demand_source") is None
                        and body.get("priority") is None
                        and row["demand_source"] == "default"
                        and row["priority"]
                        == resolve_priority(job_class, priority=None, config=current_config)
                    )

                async def repeat_claim(request):
                    response = await handler(request)
                    with attempts.recording():
                        identity = request.path_params["identity"]
                        with ledger.database.transaction() as connection:
                            row = connection.execute(
                                "SELECT a.id FROM attempt a LEFT JOIN attempt_job j "
                                "ON j.attempt_id=a.id WHERE j.job_id=? OR "
                                "(a.subject_id=? AND a.kind='cancel_shared_claim') "
                                "ORDER BY a.received_at,a.id LIMIT 1",
                                (identity, identity),
                            ).fetchone()
                        if row:
                            record = attempts.get(ledger.database, row["id"], wait=False)
                            return with_metadata(
                                response,
                                dict(attempt_id=row["id"], time_receipt=record["time_receipt"]),
                            )
                    return response

                async def claim_request(request: Request):
                    if await existing_claim(request):
                        return await repeat_claim(request)
                    async with creating_claim:
                        if await existing_claim(request):
                            return await repeat_claim(request)
                        return await record_request(request)

                return claim_request
            return record_request

    return AttemptRoute
