from __future__ import annotations

import asyncio
import json
import shlex
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request, Response
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.concurrency import run_in_threadpool

from cobox.attempts import route_class, settle
from cobox.core import (
    attempts,
    daemon_leases,
    details,
    improvements,
    infra,
    ownership,
    port_reservations,
    runtimes,
)
from cobox.core import (
    demand as demand_mod,
)
from cobox.core.ledger import (
    DEFAULT_EVENT_LIMIT,
    MAX_EVENT_LIMIT,
    DeploymentExists,
    Ledger,
    LedgerError,
)
from cobox.core.models import (
    DEFAULT_LEASE_TTL,
    LIFECYCLE_ACTIVE,
    MAX_LOG_TAIL,
    default_owner,
    parse_duration,
)
from cobox.core.ports import PortRefused
from cobox.core.units import supervisor_unit_name
from cobox.core.units import unit_name as realm_unit_name
from cobox.core.wake import StateNotifier
from cobox.fixtures.api import (
    BORROW_TTL_SECONDS,
    FixtureError,
    FixtureManager,
    IdentityError,
    QdrantFixtureError,
    default_repository,
    default_revision,
    for_deployment,
    pinned_revision,
)
from cobox.hangar import fork_tools, lifecycle, qdrant_memory
from cobox.hangar.app import AppContractError, read_manifest_at
from cobox.hangar.app.manifest import LegacyManifestError, RecipeHasNoFixture, refusal
from cobox.hangar.app.runtime import check_ports, describe_and_reserve_ports, in_checkout
from cobox.hangar.deploy import launch
from cobox.hangar.discovery import Discovery
from cobox.hangar.provider_check import ProviderCheckError, check_provider_routes
from cobox.hangar.provision import Provisioner, ProvisionError
from cobox.hangar.retention import RetentionPlanner
from cobox.hangar.reuse import ReuseBlocked
from cobox.tower.jobs import DEFAULT_LOG_TAIL, TERMINAL_STATES, JobError, JobManager

MAX_WAIT_SECONDS = 30.0
COARSE_REREAD_FLOOR_SECONDS = 0.25

LOG_READ_RESPONSES = {
    200: {
        "headers": {
            "Cobox-Log-Offset": {
                "description": "Next logical byte offset when since is supplied",
                "schema": {"type": "integer"},
            },
            "Cobox-Log-Trimmed": {
                "description": "Whether bytes after since were omitted",
                "schema": {"type": "boolean"},
            },
        }
    }
}


class WindowErrorResponse(BaseModel):
    detail: str


class MissingStoreResponse(BaseModel):
    kind: Literal["postgres", "qdrant"]
    store: str
    reason: str


class ActiveReservationResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: str | None = None
    job_class: str | None = Field(default=None, alias="class")
    owner: str | None = None
    priority: str | None = None
    demand: dict | None = None
    demand_source: str | None = None
    memory_current_bytes: int | None = None
    age_seconds: float | None = None
    unmaterialized_ram_bytes: int | None = None
    unmaterialized_cpu_cores: float | None = None


class ReservationsResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    active_jobs: list[ActiveReservationResponse] = Field(default_factory=list)
    active_count: int = 0
    unmaterialized_ram_bytes: int = 0
    unmaterialized_cpu_cores: float = 0.0
    store_connections: dict[str, int] = Field(default_factory=dict)
    queue_heads: dict[str, str] = Field(default_factory=dict)


class HeadroomResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    usable_ram_bytes: int | None = None
    available_ram_headroom_bytes: int | None = None
    effective_ram_bytes: int | None = None
    usable_cpu_cores: float | None = None
    available_cpu_headroom_cores: float | None = None
    effective_cpu_cores: float | None = None
    active_unmaterialized_ram_bytes: int = 0
    active_unmaterialized_cpu_cores: float = 0.0
    active_booked_ram_bytes: int = 0
    active_booked_cpu_cores: float = 0.0


class StatusResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    daemon_id: str | None = None
    classes: dict[str, dict] = Field(default_factory=dict)
    slots: dict[str, int | None] = Field(
        default_factory=dict,
        deprecated=True,
        description=(
            "Deprecated compatibility projection from [classes] retained for HTTP API clients "
            "(null means enabled / demand-gated; 0 means disabled)."
        ),
    )
    reservations: ReservationsResponse | None = None
    headroom: HeadroomResponse | None = None


class DeploymentResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    instance: str
    uid: str | None = None
    # The named stores its database and Qdrant effects go to; null is `default`, empty is none.
    postgres_store: str | None = None
    qdrant_store: str | None = None
    # Recorded stores the config no longer names: the row is unknown and every effect refuses.
    missing_stores: list[MissingStoreResponse] = Field(default_factory=list)
    supervisor_state: Literal["attached", "detached", "unknown"] | None = None
    supervisor_reason: str | None = None
    supervisor_checked_at: str | None = None
    readiness_checked_at: str | None = None
    readiness_age_seconds: float | None = None


class PortReservationRequest(BaseModel):
    epoch: int = Field(default=0, ge=0, strict=True)
    model_config = ConfigDict(extra="forbid")
    daemon_id: str = Field(min_length=1)
    deployment_uid: str = Field(min_length=1)
    generation: int = Field(default=0, ge=0, strict=True)
    instance: str = Field(min_length=1, max_length=14, pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
    ports: dict[str, Annotated[int, Field(strict=True, ge=1, le=65535)]]


class RegisterRequest(BaseModel):
    instance: str
    checkout: str
    owner: str = "unknown"
    supervisor_port: int | None = None
    tilt_port: int | None = None
    build_mode: Literal["fastbuild", "release", "unknown"] = "unknown"


class LeaseRequest(BaseModel):
    owner: str
    ttl: str = DEFAULT_LEASE_TTL
    purpose: str | None = None


class HeartbeatRequest(BaseModel):
    ttl: str | None = None


class ClaimObservedEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mem_current_bytes: int = Field(ge=0, strict=True)
    observed_at: str = Field(min_length=1)


class DemandRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ram_bytes: int | None = Field(default=None, gt=0, strict=True)
    cpu_cores: float | None = Field(default=None, gt=0)
    store_connections: dict[str, Annotated[int, Field(ge=0, strict=True)]] | None = None

    @field_validator("cpu_cores", mode="before")
    @classmethod
    def _reject_bool_cpu(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("cpu_cores must be a positive number, not a boolean")
        return value


class DaemonLeaseRequest(BaseModel):
    incarnation: str = Field(min_length=1)
    pid: int = Field(gt=1, strict=True)
    process_start: str = Field(pattern=r"^[0-9]+$")
    boot_id: str = Field(min_length=1)
    state_dir: str = Field(min_length=1)
    protected: list[str] | None = None
    pinned: list[str] | None = None
    claim_observed: dict[str, ClaimObservedEntry] | None = None


class ReleaseRequest(BaseModel):
    instance: str
    owner: str
    all: bool = False


class JobRequest(BaseModel):
    job_class: str = Field(alias="class")
    owner: str = "unknown"
    argv: list[str]
    cwd: str | None = None
    env: dict[str, str] = Field(default_factory=dict)
    deployment_instance: str | None = None
    detach: bool = False
    demand: DemandRequest | None = None
    priority: Literal["foreground", "background"] | None = None
    background: bool = False


class SharedClaimRequest(BaseModel):
    daemon_id: str = Field(min_length=1)
    local_job_id: str = Field(min_length=1)
    generation: int = Field(ge=0, strict=True)
    job_class: str = Field(alias="class", min_length=1)
    owner: str = Field(min_length=1)
    argv: list[str] = Field(min_length=1)
    cwd: str
    demand: DemandRequest | None = None
    demand_source: Literal["explicit", "learned", "default"] | None = None
    priority: Literal["foreground", "background"] | None = None


class DeployRequest(BaseModel):
    rev: str
    instance: str | None = None
    owner: str = "unknown"
    ttl: str = DEFAULT_LEASE_TTL
    checkout: str | None = None
    fork: bool = False
    release: bool = False
    source: str | None = None
    fixture: str | None = None
    recipe: str | None = None
    dry_run: bool = False
    demand: DemandRequest | None = None
    priority: Literal["foreground", "background"] | None = None
    background: bool = False


class GcRequest(BaseModel):
    dry_run: bool = False


class PinRequest(BaseModel):
    owner: str = Field(min_length=1)


class FixtureBuildRequest(BaseModel):
    recipe: str
    rev: str
    source: str | None = None
    instance: str | None = None
    owner: str = "unknown"
    fresh: bool = False
    demand: DemandRequest | None = None
    priority: Literal["foreground", "background"] | None = None
    background: bool = False


class FixtureBorrowRequest(BaseModel):
    borrower: str
    ttl_s: int = Field(default=BORROW_TTL_SECONDS, ge=1, le=86400)


class FixtureResumeRequest(BaseModel):
    prepare_args: list[str] = Field(default_factory=list)


class FixtureEnsureRequest(BaseModel):
    dry_run: bool = False
    recipe: str
    rev: str | None = None
    source: str | None = None
    owner: str = "unknown"


class PreparedStateRequest(BaseModel):
    suite_id: str
    materialization_id: str
    recipe: str
    state_path: str
    revision: str


def create_router(
    ledger: Ledger,
    discovery: Discovery,
    jobs: JobManager,
    provisioner: Provisioner,
    fixtures: FixtureManager,
    *,
    state_notifier: StateNotifier | None = None,
) -> APIRouter:
    notifier = state_notifier or StateNotifier()
    router = APIRouter(
        prefix="/api", route_class=route_class(ledger, getattr(jobs, "config", None))
    )

    async def _long_poll(
        response: Response,
        scope: str,
        read_fn: Callable[[], dict],
        signature_fn: Callable[[dict], tuple],
        is_terminal: Callable[[dict], bool],
        *,
        wait_seconds: float,
        after_state: str | None,
        after_version: int | None,
    ) -> dict:
        version = notifier.version_for(scope)
        exact_version = notifier.exact_version_for(scope)
        item = await run_in_threadpool(read_fn)
        if (
            wait_seconds <= 0
            or notifier.stopping
            or is_terminal(item)
            or (after_state is not None and item.get("state") != after_state)
            or (after_version is not None and version > after_version)
        ):
            response.headers["Cobox-State-Version"] = str(version)
            return item
        initial_sig = signature_fn(item)
        deadline = time.monotonic() + wait_seconds
        last_read_at = time.monotonic()
        while not notifier.stopping:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            changed = await notifier.wait_async(version, remaining, scope=scope)
            if changed and notifier.exact_version_for(scope) == exact_version:
                # Coarse cross-process wake: coalesce re-reads so concurrent external
                # workers never trigger a thundering herd of SQLite / subprocess probes.
                since_read = time.monotonic() - last_read_at
                if since_read < COARSE_REREAD_FLOOR_SECONDS:
                    sleep_s = min(
                        COARSE_REREAD_FLOOR_SECONDS - since_read,
                        max(0.0, deadline - time.monotonic()),
                    )
                    if sleep_s > 0 and not notifier.stopping:
                        await asyncio.sleep(sleep_s)
            version = notifier.version_for(scope)
            exact_version = notifier.exact_version_for(scope)
            item = await run_in_threadpool(read_fn)
            last_read_at = time.monotonic()
            if (
                not changed
                or is_terminal(item)
                or (after_state is not None and item.get("state") != after_state)
                or signature_fn(item) != initial_sig
            ):
                break
        response.headers["Cobox-State-Version"] = str(version)
        return item

    def log_read(job_id, tail, since, response):
        if since is None:
            return jobs.read_log(job_id, tail=tail)
        content, offset, trimmed = jobs.read_log_since(job_id, since=since)
        response.headers["Cobox-Log-Offset"] = str(offset)
        response.headers["Cobox-Log-Trimmed"] = str(trimmed).lower()
        return content

    @router.get(
        "/improvement-targets",
        responses={
            400: {
                "model": WindowErrorResponse,
                "description": "Invalid timezone-aware measurement window",
            }
        },
    )
    async def improvement_targets(
        start: str,
        end: str,
        claimed: Annotated[list[str] | None, Query()] = None,
    ) -> dict:
        try:
            window = improvements.Window(start, end)
        except ValueError as error:
            raise HTTPException(
                status_code=400,
                detail=f"{error}; next: supply timezone-aware start and end timestamps",
            ) from error
        config = ledger.config_provider() if ledger.config_provider else jobs.config
        return await run_in_threadpool(
            improvements.read,
            ledger.database.path,
            window=window,
            settings=config.improvements,
            claimed=claimed or (),
        )

    @router.get("/attempts/{attempt_id}/diagnose")
    def attempt_diagnose(attempt_id: str) -> dict:
        try:
            attempts.get(ledger.database, attempt_id)
        except KeyError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        return details.get(ledger.database, attempt_id)

    @router.get(
        "/attempts/{attempt_id}/logs/{job_id}",
        response_class=PlainTextResponse,
        responses=LOG_READ_RESPONSES,
    )
    def attempt_log(
        attempt_id: str,
        job_id: str,
        response: Response,
        since: Annotated[int | None, Query(ge=0)] = None,
        tail: Annotated[int, Query(ge=0, le=MAX_LOG_TAIL)] = DEFAULT_LOG_TAIL,
    ) -> str:
        try:
            record = attempts.get(ledger.database, attempt_id)
            if job_id not in record["jobs"]:
                raise KeyError(job_id)
            return log_read(job_id, tail, since, response)
        except (KeyError, LedgerError) as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.get(
        "/attempts/{attempt_id}",
        responses={503: {"model": dict, "description": "Recording is queued"}},
    )
    def get_attempt(attempt_id: str) -> dict:
        with attempts.recording():
            settle(ledger, attempt_id)
        flushed = attempts.flush(ledger.database, timeout=1)
        record = attempts.get(ledger.database, attempt_id, wait=False)
        if record is None:
            if not flushed:
                raise HTTPException(
                    status_code=503,
                    detail=f"attempt recording is queued; retry GET /api/attempts/{attempt_id}",
                )
            raise HTTPException(status_code=404, detail="unknown attempt")
        return record

    @router.put("/daemons/{daemon_id}/lease")
    def renew_daemon_lease(daemon_id: str, request: DaemonLeaseRequest) -> dict:
        try:
            return daemon_leases.renew(ledger, daemon_id, **request.model_dump())
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except daemon_leases.LeaseTakenOver as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    def _source(path: str | None) -> Path:
        return Path(path).resolve() if path else default_repository(jobs.config)

    @router.get("/status", response_model=StatusResponse)
    def get_status() -> dict:
        return jobs.status()

    def _with_stores(item: dict) -> dict:
        item["missing_stores"] = [
            dict(kind=kind, store=name, reason=str(infra.MissingStore(kind, name)))
            for kind, name in infra.missing_stores(jobs.config, item)
        ]
        return item

    @router.get("/deployments", response_model=list[DeploymentResponse])
    def get_deployments() -> list[dict]:
        from cobox.core.supervisor import observed_deployments

        return [_with_stores(item) for item in observed_deployments(ledger)]

    def _read_deployment(instance: str) -> dict:
        resolved = ledger.resolve_instance(instance)
        try:
            from cobox.core.supervisor import observe, present

            observe(ledger, ledger.get_deployment(resolved))
            item = _with_stores(present(ledger.get_deployment(resolved)))
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        item["leases"] = [
            lease for lease in ledger.list_leases() if lease["deployment_instance"] == resolved
        ]
        item["held"] = any(lease["status"] == "active" for lease in item["leases"])
        item["fixture_receipt"] = ledger.fixture_receipt_state(
            item["fixture_id"],
            item["target_migrations_tree"],
            item["target_identity"],
            item["state"],
        )
        item["prepared_states"] = ledger.list_prepared_states(resolved)
        item["pause"] = ledger.pause_record(resolved)
        return item

    @router.get("/deployments/{instance}", response_model=DeploymentResponse)
    async def get_deployment(
        instance: str,
        response: Response,
        wait_seconds: Annotated[float, Query(ge=0, le=MAX_WAIT_SECONDS)] = 0.0,
        after_state: str | None = None,
        after_version: Annotated[int | None, Query(ge=0)] = None,
    ) -> dict:
        resolved = await run_in_threadpool(ledger.resolve_instance, instance)
        return await _long_poll(
            response,
            f"dep:{resolved}",
            lambda: _read_deployment(resolved),
            lambda item: (
                item.get("state"),
                item.get("revision"),
                item.get("readiness_reason"),
                item.get("readiness_failure"),
                item.get("waiting"),
                item.get("adapter_unknown"),
                item.get("notes"),
                item.get("fixture_verification"),
            ),
            lambda item: bool(item.get("readiness_failure")),
            wait_seconds=wait_seconds,
            after_state=after_state,
            after_version=after_version,
        )

    @router.get("/deployments/{instance}/prepared-states")
    def get_prepared_states(instance: str) -> list[dict]:
        instance = ledger.resolve_instance(instance)
        try:
            return ledger.list_prepared_states(instance)
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.post("/deployments/{instance}/provider-check")
    def provider_check(instance: str) -> dict:
        instance = ledger.resolve_instance(instance)
        try:
            deployment = ledger.get_deployment(instance)
            _result, payload = check_provider_routes(deployment, ledger)
            return {**payload, "ingress_url": deployment.ingress_url}
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except ProviderCheckError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.put("/deployments/{instance}/prepared-states", status_code=201)
    def put_prepared_state(instance: str, request: PreparedStateRequest) -> dict:
        instance = ledger.resolve_instance(instance)
        try:
            return ledger.record_prepared_state(
                instance,
                suite_id=request.suite_id,
                materialization_id=request.materialization_id,
                recipe=request.recipe,
                state_path=request.state_path,
                revision=request.revision,
            )
        except LedgerError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.get("/leases")
    def get_leases() -> list[dict]:
        return ledger.list_leases()

    @router.get("/jobs")
    def get_jobs(state_filter: Annotated[str | None, Query(alias="state")] = None) -> list[dict]:
        return [job.as_dict() for job in ledger.list_jobs(state_filter)]

    def _read_job(job_id: str) -> dict:
        try:
            return ledger.get_job(job_id).as_dict()
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.get("/jobs/{job_id}")
    async def get_job(
        job_id: str,
        response: Response,
        wait_seconds: Annotated[float, Query(ge=0, le=MAX_WAIT_SECONDS)] = 0.0,
        after_state: str | None = None,
        after_version: Annotated[int | None, Query(ge=0)] = None,
    ) -> dict:
        return await _long_poll(
            response,
            f"job:{job_id}",
            lambda: _read_job(job_id),
            lambda job: (
                job.get("state"),
                job.get("admission_state"),
                job.get("held_reason"),
                job.get("held_details"),
                job.get("exit_code"),
                job.get("error"),
                job.get("slot_released_at"),
            ),
            lambda job: job.get("state") in TERMINAL_STATES,
            wait_seconds=wait_seconds,
            after_state=after_state,
            after_version=after_version,
        )

    @router.get(
        "/jobs/{job_id}/log", response_class=PlainTextResponse, responses=LOG_READ_RESPONSES
    )
    def get_job_log(
        job_id: str,
        response: Response,
        tail: Annotated[int, Query(ge=0, le=MAX_LOG_TAIL)] = DEFAULT_LOG_TAIL,
        since: Annotated[int | None, Query(ge=0)] = None,
    ) -> str:
        try:
            return log_read(job_id, tail, since, response)
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.get("/fixtures")
    def get_fixtures() -> list[dict]:
        return [fixture.as_dict() for fixture in fixtures.registry.list()]

    @router.get("/fixtures/{fixture_id}")
    def get_fixture(fixture_id: str) -> dict:
        try:
            return fixtures.registry.get(fixture_id).as_dict()
        except FixtureError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.get("/fixtures/{fixture_id}/receipts")
    def get_fixture_receipts(fixture_id: str) -> list[dict]:
        try:
            fixtures.registry.get(fixture_id)
        except FixtureError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        return [receipt.as_dict() for receipt in fixtures.receipts.list(fixture_id)]

    @router.get("/events")
    def get_events(
        limit: Annotated[int, Query(ge=1, le=MAX_EVENT_LIMIT)] = DEFAULT_EVENT_LIMIT,
        kind: str | None = None,
        sample_id: Annotated[int | None, Query(ge=1)] = None,
    ) -> list[dict]:
        return [
            event.as_dict() for event in ledger.list_events(limit, kind=kind, sample_id=sample_id)
        ]

    @router.get("/port-reservations/{identity}")
    def inspect_port_reservation(identity: str) -> dict:
        try:
            return port_reservations.inspect(ledger.database, identity)
        except ValueError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.put("/port-reservations/{identity}/claims/{operation}")
    def reserve_ports(
        identity: str, operation: str, request: PortReservationRequest, http_request: Request
    ) -> dict:
        try:
            return port_reservations.decide(
                ledger.database,
                identity,
                request.model_dump(exclude_unset=True),
                operation=operation,
            )
        except ValueError as error:
            reason = port_reservations.inspection_refusal(
                str(error), str(http_request.base_url).rstrip("/")
            )
            headers = (
                {"Cobox-Port-Refusal": "collision"} if isinstance(error, PortRefused) else None
            )
            raise HTTPException(status_code=409, detail=reason, headers=headers) from error

    @router.post("/port-reservations/{identity}/cancel")
    def cancel_port_reservation(identity: str, request: PortReservationRequest) -> dict:
        try:
            return port_reservations.decide(
                ledger.database, identity, request.model_dump(exclude_unset=True), cancel=True
            )
        except ValueError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/deployments/register", status_code=201)
    def register(request: RegisterRequest) -> dict:
        try:
            with lifecycle.deployment_lock(jobs.config, request.instance):
                return register_locked(request)
        except lifecycle.OperationError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    def register_locked(request: RegisterRequest) -> dict:
        with ledger.database.transaction() as connection:
            old = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (request.instance,)
            ).fetchone()
            old = dict(old) if old else None
        written = False
        try:
            try:
                adapter = in_checkout(request.checkout, jobs.config)
            except LegacyManifestError:
                adapter = None
            stores = None
            if not jobs.config.has_apps:
                raise infra.UnboundApp(
                    infra.no_apps_message(adapter.manifest.app if adapter else None)
                )
            if jobs.config.apps:
                # A registered stack belongs to its app's entry, refused before any write.
                if adapter is None:
                    raise ValueError(
                        f"{request.checkout} has no cobox.yaml app, so it binds no app entry; "
                        "next: add cobox.yaml with its app, and an [apps.<app>] entry"
                    )
                stores = infra.store_names(infra.app_entry(jobs.config, adapter.manifest.app))
            description = adapter.describe(request.instance) if adapter is not None else None
            if description is not None:
                check_ports(
                    description.ports,
                    ledger.list_deployments(),
                    request.instance,
                    check_listening=False,
                )
            deployment = ledger.register_deployment(
                request.instance,
                request.checkout,
                request.owner,
                supervisor_port=(
                    request.supervisor_port
                    if request.supervisor_port is not None
                    else request.tilt_port
                ),
                description=description,
                app=adapter.manifest.app if adapter else None,
                build_mode=request.build_mode,
                protected=request.instance in discovery.config.protected,
                stores=stores,
            )
            written = True
            if deployment.state != "gone":
                port_reservations.require(ledger, jobs.config, request.instance)
            return ledger.get_deployment(deployment.instance).as_dict()
        except (LedgerError, ValueError, RuntimeError) as error:
            if written:
                with ledger.database.transaction() as connection:
                    connection.execute("BEGIN IMMEDIATE")
                    current = connection.execute(
                        "SELECT * FROM deployment WHERE instance=?", (request.instance,)
                    ).fetchone()
                    if (
                        current
                        and current["checkout_path"] == request.checkout
                        and current["kind"] == "registered"
                    ):
                        if old:
                            connection.execute(
                                "UPDATE deployment SET "
                                + ",".join(f"{key}=?" for key in old)
                                + " WHERE instance=?",
                                (*old.values(), request.instance),
                            )
                        else:
                            connection.execute(
                                "DELETE FROM deployment WHERE instance=?", (request.instance,)
                            )
                port_reservations.release_finished(ledger, jobs.config, request.instance)
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/deployments/{instance}/lease", status_code=201)
    def lease(instance: str, request: LeaseRequest) -> dict:
        instance = ledger.resolve_instance(instance)
        # FastAPI runs this synchronous handler in a worker, outside the request loop.
        try:
            return qdrant_memory.lease_deployment(
                jobs.config, ledger, instance, request.owner, request.ttl, request.purpose
            ).as_dict()
        except (LedgerError, QdrantFixtureError) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/leases/{lease_id}/release")
    def release_lease(lease_id: str) -> dict:
        try:
            return ledger.release_lease(lease_id).as_dict()
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.post("/leases/release")
    def release_for_deployment(request: ReleaseRequest) -> list[dict]:
        try:
            return [
                lease.as_dict()
                for lease in ledger.release_for_deployment(
                    ledger.resolve_instance(request.instance), request.owner, all_leases=request.all
                )
            ]
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.post("/leases/{lease_id}/heartbeat")
    def heartbeat(lease_id: str, request: HeartbeatRequest | None = None) -> dict:
        try:
            return ledger.heartbeat_lease(lease_id, ttl=request.ttl if request else None).as_dict()
        except LedgerError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/deployments/{instance}/forget")
    def forget(instance: str) -> dict[str, str]:
        instance = ledger.resolve_instance(instance)
        try:
            if fork_tools.forget_interrupted(jobs.config, ledger, instance):
                return {"instance": instance, "status": "forgotten"}
            deployment = ledger.get_deployment(instance)
            live = runtimes.for_deployment(deployment).exists(discovery.config, deployment)
            if not deployment.namespace:
                # Only the row's own app's discovery can report it.
                app = infra.row_app(jobs.config, deployment) if jobs.config.apps else None
                if jobs.config.apps and app is None:
                    raise LedgerError(
                        f"cannot confirm discovery for app {deployment.app!r}: it has no entry "
                        f"in the config; next: add [apps.{deployment.app}]"
                    )
                stacks = (
                    discovery.discover_deployments(app) if app else discovery.discover_deployments()
                )
                if any(stack["instance"] == instance for stack in stacks):
                    raise LedgerError("cannot forget a deployment still reported by discovery")
            ledger.forget_deployment(instance, namespace_live=live)
            port_reservations.release_finished(ledger, jobs.config, instance)
        except (LedgerError, RuntimeError) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        return {"instance": instance, "status": "forgotten"}

    @router.post("/jobs", status_code=201)
    def submit_job(request: JobRequest) -> dict:
        try:
            explicit_demand = (
                request.demand.model_dump(exclude_none=True) if request.demand is not None else None
            )
            return jobs.submit_job(
                job_class=request.job_class,
                owner=request.owner,
                argv=request.argv,
                cwd=request.cwd,
                env=request.env,
                deployment_instance=ledger.resolve_instance(request.deployment_instance)
                if request.deployment_instance
                else None,
                detach=request.detach,
                demand=explicit_demand,
                priority=request.priority,
                background=request.background,
            ).as_dict()
        except demand_mod.DemandError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except (JobError, LedgerError) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.put("/jobs/claims/{identity}")
    def create_shared_claim(identity: str, request: SharedClaimRequest) -> dict:
        try:
            return jobs.decide_shared_claim(
                identity,
                request.model_dump(by_alias=True, exclude_none=True),
                cancel=False,
            ).as_dict()
        except demand_mod.DemandError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except (JobError, LedgerError, ownership.NotOwned) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/jobs/claims/{identity}/cancel")
    def cancel_shared_claim(identity: str, request: SharedClaimRequest) -> dict:
        try:
            return jobs.decide_shared_claim(
                identity,
                request.model_dump(by_alias=True, exclude_none=True),
                cancel=True,
            ).as_dict()
        except demand_mod.DemandError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except (JobError, LedgerError, ownership.NotOwned) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/jobs/{job_id}/cancel")
    def cancel_job(job_id: str, requester: str | None = None) -> dict:
        try:
            return jobs.cancel(job_id, requester=requester).as_dict()
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (JobError, ownership.NotOwned) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/deployments", status_code=201)
    def deploy(request: DeployRequest) -> dict:
        owner_borrow = None
        pinned = None

        def answer(result: dict) -> dict:
            return result | {"pinned_revision": pinned.as_dict()} if pinned else result

        with attempts.recording():
            attempts.update_work(
                ledger.database,
                dry_run=request.dry_run,
                build_mode="release" if request.release else "fastbuild",
            )
        try:
            explicit_demand = (
                request.demand.model_dump(exclude_none=True) if request.demand is not None else None
            )
            resolved_priority = (
                demand_mod.resolve_priority(
                    "build",
                    priority=request.priority,
                    background=request.background,
                    config=jobs.config,
                )
                if (request.priority is not None or request.background)
                else None
            )
            if explicit_demand is not None:
                demand_mod.resolve_demand(
                    jobs.config,
                    demand_mod.DemandKey(job_class="build", kind="deploy"),
                    explicit=explicit_demand,
                    priority=resolved_priority,
                )
            if not request.dry_run:
                daemon_leases.require_accepted(jobs.config, ledger=ledger)
            if request.instance:
                request.instance = ledger.resolve_instance(request.instance)
            if request.recipe is not None and request.fixture is not None:
                raise ProvisionError("choose either recipe or fixture")
            fixture_id = request.fixture
            decision = None
            source = _source(request.source or request.checkout)
            if request.source or request.checkout:
                # The caller's own checkout: Git's order applies there.
                request.rev = provisioner._checked(
                    [
                        "git",
                        "-C",
                        str(source),
                        "rev-parse",
                        "--verify",
                        "--end-of-options",
                        f"{request.rev}^{{commit}} ".strip(),
                    ]
                )
            else:
                command = ["cobox", "deploy", "--fork"]
                for flag in ("instance", "owner", "ttl", "recipe", "fixture"):
                    if value := getattr(request, flag):
                        command += [f"--{flag}", value]
                if request.release:
                    command += ["--release"]
                pinned = pinned_revision(jobs.config, request.rev, command)
                request.rev = pinned.commit
            manifest = read_manifest_at(source, request.rev)
            # The app's entry names its stores; an app without one is refused before any effect.
            stores = infra.store_names(provisioner.app_for(manifest))
            provisioner.runtime_for(manifest)
            with attempts.recording():
                attempts.update_work(
                    ledger.database,
                    target_revision=request.rev,
                    target=attempts.target(
                        source=str(source.resolve()),
                        revision=request.rev,
                        instance=request.instance,
                        fixture=request.fixture,
                        recipe=request.recipe,
                        build_mode="release" if request.release else "fastbuild",
                    ),
                )
            if request.recipe or fixture_id:
                decision = provisioner.fixture_reuse_decision(
                    recipe=request.recipe,
                    fixture_id=fixture_id,
                    revision=request.rev,
                    source=source,
                    instance=request.instance,
                    owner=request.owner,
                    release=request.release,
                    allow_retarget=request.checkout is None,
                )
                fixture_id = decision["fixture"]["id"]
                request.rev = decision["fixture_drift"]["target_revision"]
                with attempts.recording():
                    attempts.update_work(
                        ledger.database,
                        fixture_id=fixture_id,
                        fixture_identity=decision["fixture"].get("identity"),
                        fixture_inputs=decision["fixture"].get("inputs"),
                        fixture_drift_summary=decision["fixture_drift"]["summary"],
                    )
                if request.dry_run:
                    return answer(decision | {"dry_run": True})
                selected = provisioner.reuse_fixture_deployment(
                    decision,
                    revision=request.rev,
                    source=source,
                    owner=request.owner,
                    ttl=request.ttl,
                    wait=False,
                    named=request.instance is not None,
                )
                if selected is not None:
                    return answer(selected)
            elif request.dry_run:
                raise ProvisionError("deploy --dry-run requires a recipe or fixture")
            elif request.instance is None or request.checkout is None:
                selected = provisioner.choose_deployment(
                    fixture_id=None,
                    revision=request.rev,
                    owner=request.owner,
                    ttl=request.ttl,
                    source=source,
                    allow_retarget=request.checkout is None,
                    instance=request.instance,
                    release=request.release,
                    wait=False,
                )
                if selected is not None:
                    return answer(selected)
            else:
                attempts.reuse_not_requested()
            if request.instance:
                try:
                    named = ledger.get_deployment(request.instance)
                except LedgerError:
                    named = None
                if named and named.state != "gone" and named.pinned:
                    raise ReuseBlocked(
                        dict(
                            action="blocked",
                            blockers=[
                                dict(
                                    code="pinned",
                                    reason=f"deployment {named.instance!r} is pinned; "
                                    "cannot replace",
                                    evidence={"instance": named.instance},
                                )
                            ],
                        )
                    )
            parse_duration(request.ttl)
            if fixture_id and fixtures.registry.get(fixture_id).owner_url:
                candidate_borrow = fixtures.registry.attaching(fixture_id)
                candidate_borrow.__enter__()
                owner_borrow = candidate_borrow
            prepared_fork = None
            for attempt in range(1000):
                instance = jobs.config.qualify_instance(
                    request.instance
                    or (
                        f"fx-{uuid.uuid4().hex[:10]}"
                        if jobs.config.require_daemon_id() == "box"
                        else f"fx{uuid.uuid4().hex[:7]}"
                    )
                )
                if request.checkout:
                    provisioner.prepare_supplied_checkout(instance, request.checkout)
                unit_name = realm_unit_name(jobs.config, "deploy", instance, uuid.uuid4().hex[:8])
                try:
                    deployment = ledger.create_cobox_deployment(
                        instance,
                        request.checkout or "",
                        request.owner,
                        revision=request.rev,
                        build_mode="release" if request.release else "fastbuild",
                        unit_name=supervisor_unit_name(instance, jobs.config),
                        fixture_id=fixture_id,
                        protected=instance in jobs.config.protected,
                        deploy_unit_name=unit_name,
                        app=manifest.app,
                        app_contract=manifest.schema,
                        exclusive_checkout=True,
                        source=source,
                        runtime=manifest.runtime,
                        stores=stores,
                    )
                except LedgerError as error:
                    if (
                        not request.instance
                        and isinstance(error, DeploymentExists)
                        and attempt < 999
                    ):
                        continue
                    raise
                try:
                    checkout = (
                        provisioner._fork_checkout(instance, manifest.app)
                        if request.fork
                        else Path(request.checkout)
                    )
                    if request.fork:
                        prepared_fork = str(checkout)
                    ledger.record_provision_checkout(
                        instance,
                        unit_name,
                        checkout,
                        fork_created=request.fork,
                        owner=request.owner,
                        revision=request.rev,
                        app=manifest.app,
                        fork_tool=jobs.config.fork_tool if request.fork else None,
                        runtime=manifest.runtime,
                        stores=stores,
                    )
                    ownership.write_fork(
                        jobs.config, ledger.get_deployment(instance), ledger=ledger
                    )
                    if request.fork:
                        ledger.clear_fork_intents(instance, manifest.app, jobs.config.fork_tool)
                    provisioner._prepare_checkout(checkout, request.rev, source)
                    provisioner._copy_secrets(checkout)
                    adapter = in_checkout(checkout, jobs.config, request.rev)
                    describe_and_reserve_ports(adapter, ledger, jobs.config, instance)

                    deployment = ledger.get_deployment(instance)
                    break
                except (ValueError, RuntimeError, OSError) as error:
                    reason = str(error)
                    cleanup_failed = False
                    try:
                        provisioner.cleanup_unstarted_namespace(ledger.get_deployment(instance))
                        if prepared_fork:
                            provisioner._remove_fork(instance, manifest.app)
                            prepared_fork = None
                        elif request.checkout:
                            ownership.remove_fork_marker(
                                jobs.config, ledger.get_deployment(instance), ledger=ledger
                            )
                    except (ValueError, RuntimeError, OSError) as cleanup_error:
                        cleanup_failed = True
                        reason += (
                            f"; cleanup failed: {cleanup_error}; next: cobox destroy {instance}"
                        )
                        ledger.degrade_stopped_deploy(instance, unit_name, reason)
                    ledger.fail_unstarted_deployment(instance, unit_name)
                    port_reservations.release_finished(ledger, jobs.config, instance)
                    if cleanup_failed:
                        if isinstance(error, AppContractError):
                            raise AppContractError(reason) from error
                        raise ProvisionError(reason) from error
                    if not request.instance and isinstance(error, PortRefused) and attempt < 999:
                        continue
                    if isinstance(error, AppContractError):
                        raise
                    if isinstance(error, PortRefused):
                        raise ReuseBlocked(
                            dict(
                                action="blocked",
                                blockers=[
                                    dict(
                                        code="port_collision",
                                        reason=str(error),
                                        evidence={"instance": instance},
                                    )
                                ],
                            )
                        ) from error
                    raise ProvisionError(str(error)) from error
            lease = ledger.create_lease(instance, request.owner, request.ttl, "cobox deployment")
            payload = request.model_dump(
                exclude={"dry_run", "background", "demand", "priority"}
            ) | dict(
                instance=instance,
                unit_name=unit_name,
                fixture=fixture_id,
                lease_id=lease.id,
                reuse_decision=dict(decision) if decision else None,
                prepared_fork=prepared_fork,
                attempt_id=attempts.CURRENT.get().id if attempts.CURRENT.get() else None,
            )
            if explicit_demand is not None:
                payload["demand"] = explicit_demand
            if resolved_priority is not None:
                payload["priority"] = resolved_priority
            try:
                launch(jobs.config, payload, unit_name)
            except (OSError, RuntimeError) as error:
                ledger.release_lease(lease.id)
                provisioner.cleanup_unstarted_namespace(ledger.get_deployment(instance))
                if prepared_fork:
                    provisioner._remove_fork(instance, manifest.app)
                elif request.checkout:
                    ownership.remove_fork_marker(
                        jobs.config, ledger.get_deployment(instance), ledger=ledger
                    )
                ledger.fail_unstarted_deployment(instance, unit_name)
                raise ProvisionError(str(error)) from error
            result = {"deployment": deployment.as_dict(), "lease": lease.as_dict()}
            if decision is not None:
                result.update(
                    action="attach",
                    fixture=decision["fixture"],
                    blockers=[],
                    fixture_drift=for_deployment(
                        decision["fixture_drift"], instance, action="attach"
                    ),
                    target_revision=request.rev,
                )
            return answer(result)
        except demand_mod.DemandError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except ReuseBlocked as error:
            raise HTTPException(status_code=409, detail=error.result) from error
        except RecipeHasNoFixture as error:
            command = ["cobox", "deploy", "--rev", request.rev]
            if request.checkout:
                command += ["--checkout", request.checkout]
            else:
                command += ["--fork"]
            for flag in ("source", "instance", "owner", "ttl"):
                if value := getattr(request, flag):
                    command += [f"--{flag}", value]
            if request.release:
                command += ["--release"]
            detail = refusal(RecipeHasNoFixture(error.recipe, shlex.join(command)))
            raise HTTPException(status_code=409, detail=detail) from error
        except AppContractError as error:
            raise HTTPException(status_code=409, detail=refusal(error)) from error
        except (
            FixtureError,
            IdentityError,
            LedgerError,
            ProvisionError,
            ValueError,
            RuntimeError,
        ) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        finally:
            if owner_borrow is not None:
                owner_borrow.__exit__(None, None, None)

    @router.post("/deployments/{instance}/adopt", response_model=DeploymentResponse)
    def adopt_deployment(instance: str) -> dict:
        from cobox.hangar.adopt import adopt

        try:
            return adopt(jobs.config, ledger, instance)
        except LedgerError as error:
            if not jobs.config.has_apps:
                raise HTTPException(status_code=409, detail=infra.no_apps_message()) from error
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (ValueError, RuntimeError) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/fixtures/{fixture_id}/borrows", status_code=201)
    def borrow_fixture(fixture_id: str, request: FixtureBorrowRequest) -> dict:
        try:
            return fixtures.registry.borrow(fixture_id, request.borrower, request.ttl_s)
        except KeyError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (ValueError, RuntimeError) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.delete("/fixtures/{fixture_id}/borrows/{borrow_id}")
    def release_fixture_borrow(
        fixture_id: str, borrow_id: str, borrower: str | None = None
    ) -> dict:
        try:
            fixtures.registry.release_borrow(fixture_id, borrow_id, borrower)
        except FixtureError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        return {"id": borrow_id, "released": True}

    def _read_operation(operation_id: str) -> dict:
        try:
            return lifecycle.get(ledger, operation_id)
        except lifecycle.OperationError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error

    @router.get("/operations/{operation_id}")
    async def get_operation(
        operation_id: str,
        response: Response,
        wait_seconds: Annotated[float, Query(ge=0, le=MAX_WAIT_SECONDS)] = 0.0,
        after_state: str | None = None,
        after_version: Annotated[int | None, Query(ge=0)] = None,
    ) -> dict:
        return await _long_poll(
            response,
            f"op:{operation_id}",
            lambda: _read_operation(operation_id),
            lambda op: (op.get("state"), op.get("error")),
            lambda op: op.get("state") not in LIFECYCLE_ACTIVE,
            wait_seconds=wait_seconds,
            after_state=after_state,
            after_version=after_version,
        )

    @router.post("/deployments/{instance}/verify", status_code=202)
    def verify_fixture(instance: str) -> dict:
        instance = ledger.resolve_instance(instance)
        try:
            return lifecycle.schedule(jobs.config, ledger, "verify", instance)
        except LedgerError as error:
            if not jobs.config.has_apps:
                raise HTTPException(status_code=409, detail=infra.no_apps_message()) from error
            raise HTTPException(status_code=409, detail=str(error)) from error
        except lifecycle.OperationError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/fixtures/build", status_code=201)
    def build_fixture(request: FixtureBuildRequest) -> dict:
        try:
            explicit_demand = (
                request.demand.model_dump(exclude_none=True) if request.demand is not None else None
            )
            resolved_priority = (
                demand_mod.resolve_priority(
                    "ingest", priority=request.priority, background=request.background
                )
                if (request.priority is not None or request.background)
                else None
            )
            if explicit_demand is not None:
                demand_mod.resolve_demand(
                    jobs.config,
                    demand_mod.DemandKey(
                        job_class="ingest", kind="fixture_build", recipe_or_target=request.recipe
                    ),
                    explicit=explicit_demand,
                    priority=resolved_priority,
                )
            command = ["cobox", "fixture", "build", "--recipe", request.recipe]
            for flag in ("instance", "owner"):
                if value := getattr(request, flag):
                    command += [f"--{flag}", value]
            if request.fresh:
                command += ["--fresh"]
            pinned = None if request.source else pinned_revision(jobs.config, request.rev, command)
            extra_build_args = {}
            if explicit_demand is not None:
                extra_build_args["demand"] = explicit_demand
            if resolved_priority is not None:
                extra_build_args["priority"] = resolved_priority
            result = fixtures.schedule_build(
                recipe=request.recipe,
                revision=pinned.commit if pinned else request.rev,
                source=_source(request.source),
                owner=request.owner,
                instance=request.instance,
                fresh=request.fresh,
                **extra_build_args,
            )
            return result | {"pinned_revision": pinned.as_dict()} if pinned else result
        except demand_mod.DemandError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except AppContractError as error:
            raise HTTPException(status_code=409, detail=refusal(error)) from error
        except FixtureError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/fixtures/ensure")
    def ensure_fixture(request: FixtureEnsureRequest) -> dict:
        try:
            # A caller's own checkout is read at its HEAD; the app's repository never is.
            pinned = None
            if request.source:
                revision = request.rev
            elif request.rev:
                command = ["cobox", "fixture", "ensure", "--recipe", request.recipe]
                pinned = pinned_revision(jobs.config, request.rev, command)
                revision = pinned.commit
            else:
                revision = default_revision(jobs.config)
            result = fixtures.ensure(
                recipe=request.recipe,
                revision=revision,
                source=_source(request.source),
                owner=request.owner,
                dry_run=request.dry_run,
            )
            return result | {"pinned_revision": pinned.as_dict()} if pinned else result
        except demand_mod.DemandError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except ReuseBlocked as error:
            raise HTTPException(status_code=409, detail=error.result) from error
        except AppContractError as error:
            raise HTTPException(status_code=409, detail=refusal(error)) from error
        except FixtureError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/fixtures/{fixture_id}/resume", status_code=201)
    def resume_fixture(fixture_id: str, request: FixtureResumeRequest) -> dict:
        if not jobs.config.has_apps:
            try:
                fixtures.registry.get(fixture_id)
            except FixtureError as error:
                raise HTTPException(status_code=409, detail=infra.no_apps_message()) from error
        try:
            return fixtures.resume(fixture_id, prepare_args=request.prepare_args)
        except (FixtureError, LedgerError, ProvisionError) as error:
            raise HTTPException(status_code=400, detail=str(error)) from error

    @router.post("/fixtures/{fixture_id}/discard")
    def discard_fixture(fixture_id: str) -> dict:
        if not jobs.config.has_apps:
            try:
                fixtures.registry.get(fixture_id)
            except FixtureError as error:
                raise HTTPException(status_code=409, detail=infra.no_apps_message()) from error
        try:
            return fixtures.discard(fixture_id)
        except (FixtureError, LedgerError, ProvisionError, lifecycle.OperationError) as error:
            raise HTTPException(status_code=400, detail=str(error)) from error

    @router.delete("/fixtures/{fixture_id}")
    def remove_fixture(fixture_id: str) -> dict:
        if not jobs.config.has_apps:
            try:
                fixtures.registry.get(fixture_id)
            except FixtureError as error:
                raise HTTPException(status_code=409, detail=infra.no_apps_message()) from error
        try:
            return fixtures.remove(fixture_id).as_dict()
        except FixtureError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    def change_pin(instance: str, request: PinRequest, pinned: bool) -> dict:
        instance = ledger.resolve_instance(instance)
        try:
            ledger.get_deployment(instance)
        except LedgerError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        try:
            return ledger.set_deployment_pin(instance, pinned, request.owner).as_dict()
        except LedgerError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/deployments/{instance}/pin")
    def pin(instance: str, request: PinRequest) -> dict:
        instance = ledger.resolve_instance(instance)
        return change_pin(instance, request, True)

    @router.post("/deployments/{instance}/unpin")
    def unpin(instance: str, request: PinRequest) -> dict:
        instance = ledger.resolve_instance(instance)
        return change_pin(instance, request, False)

    @router.post("/deployments/{instance}/pause", status_code=202)
    def pause(instance: str) -> dict:
        instance = ledger.resolve_instance(instance)
        try:
            ledger.get_deployment(instance)
        except LedgerError as error:
            if not jobs.config.has_apps:
                raise HTTPException(status_code=409, detail=infra.no_apps_message()) from error
            raise HTTPException(status_code=404, detail=str(error)) from error
        try:
            return lifecycle.schedule(jobs.config, ledger, "pause", instance)
        except AppContractError as error:
            raise HTTPException(status_code=409, detail=refusal(error)) from error
        except lifecycle.OperationError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.post("/deployments/{instance}/resume", status_code=202)
    def resume(instance: str) -> dict:
        instance = ledger.resolve_instance(instance)
        try:
            ledger.get_deployment(instance)
        except LedgerError as error:
            if not jobs.config.has_apps:
                raise HTTPException(status_code=409, detail=infra.no_apps_message()) from error
            raise HTTPException(status_code=404, detail=str(error)) from error
        try:
            return lifecycle.schedule(jobs.config, ledger, "resume", instance)
        except AppContractError as error:
            raise HTTPException(status_code=409, detail=refusal(error)) from error
        except lifecycle.OperationError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.delete("/deployments/{instance}", status_code=202)
    def destroy(
        instance: str,
        keep_data: bool = False,
        requester: str | None = None,
    ) -> dict:
        try:
            instance = ledger.resolve_instance(instance)
            ledger.append_event(
                "deployment.destroy_requested",
                instance,
                json.dumps({"requester": requester if requester is not None else default_owner()}),
            )
            return lifecycle.schedule(
                jobs.config,
                ledger,
                "destroy",
                instance,
                options={"keep_data": keep_data},
            )
        except (LedgerError, lifecycle.OperationError) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    @router.get("/gc/plan")
    def gc_plan() -> dict:
        return RetentionPlanner(jobs.config, ledger).plan()

    @router.post("/gc", status_code=202)
    def gc(request: GcRequest | None = None) -> dict:
        try:
            return lifecycle.schedule(
                jobs.config,
                ledger,
                "gc",
                options={"dry_run": request.dry_run if request else False},
            )
        except lifecycle.OperationError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error

    return router
