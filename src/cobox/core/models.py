from __future__ import annotations

import json
import os
import shlex
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

DEFAULT_LEASE_TTL = "4h"
# Request defaults and reason codes the CLI shares with the daemon, kept here so
# client commands need not import the ledger or job manager.
DEFAULT_EVENT_LIMIT = 50
DEFAULT_LOG_TAIL = 200
MAX_LOG_TAIL = 100_000
MISSING_PATH = "job_environment_missing_path"

CALLER_CHECKOUT_RETARGET_REASON = (
    "checkout is not recorded as a cobox-created fork; cobox retargets only forks it created; "
    "deploy a fresh instance with --fork. To reuse this instance name, preserve needed data "
    "and explicitly tear down through cobox's destroy path, then redeploy under the same name"
)


def default_owner() -> str:
    owner = os.environ.get("COBOX_OWNER")
    if owner:
        return owner
    if owner is not None:
        return owner
    return os.environ.get("USER", "unknown")


def fresh_deploy_command(revision, source, fixture_id=None, *, release=False) -> str:
    command = [
        "cobox",
        "deploy",
        "--rev",
        revision,
        "--instance",
        "r" + uuid4().hex[:7],
        "--fork",
        "--source",
        str(source),
    ]
    if fixture_id:
        command.extend(["--fixture", fixture_id])
    if release:
        command.append("--release")
    return shlex.join(command)


def target_shape_known(identity: str | None, migrations_tree: str | None) -> bool:
    return all(
        value and value.partition(":")[0].upper() != "UNKNOWN"
        for value in (identity, migrations_tree)
    )


def retarget_recovery_advice(instance: str, revision: str | None, fixture_id: str | None) -> str:
    command = (
        f"cobox deploy --instance {shlex.quote(instance)} --rev {shlex.quote(revision or 'REV')}"
    )
    if fixture_id:
        command += f" --fixture {shlex.quote(fixture_id)}"
    return (
        f"retarget again with {command} --fork "
        f"(or a new revision once the cause is fixed), or cobox destroy {shlex.quote(instance)} "
        "and deploy again"
    )


def utc_now() -> datetime:
    return datetime.now(UTC)


def timestamp(value: datetime | None = None) -> str:
    current = value or utc_now()
    if current.tzinfo is not None:
        current = current.astimezone(UTC)
    return current.isoformat(timespec="microseconds").replace("+00:00", "Z")


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def parse_duration(value: str) -> timedelta:
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    if len(value) < 2 or value[-1] not in units:
        raise ValueError("duration must end in s, m, h, or d")
    try:
        amount = float(value[:-1])
    except ValueError as error:
        raise ValueError(f"invalid duration: {value}") from error
    if amount <= 0:
        raise ValueError("duration must be positive")
    return timedelta(seconds=amount * units[value[-1]])


def deployment_ingress_url(app_host, ingress_url, base_url):
    raw = ingress_url or base_url
    try:
        url = urlsplit(ingress_url or "")
        port = url.port or {"http": 80, "https": 443}.get(url.scheme)
    except ValueError:
        port = None
    if app_host and port is not None:
        host = f"[{app_host}]" if ":" in app_host and not app_host.startswith("[") else app_host
        return f"http://{host}:{port}"
    return raw


@dataclass(slots=True)
class Deployment:
    id: int | None
    instance: str
    namespace: str
    release: str
    checkout_path: str
    revision: str | None
    branch: str | None
    kind: str
    state: str
    owner: str
    protected: bool
    supervisor_port: int | None
    supervisor_pid: int | None
    unit_name: str | None
    app_host: str
    base_url: str
    fixture_id: str | None
    fixture_state_path: str | None
    keep_data: bool
    created_at: str
    last_seen_at: str | None
    ready_at: str | None
    notes: str | None
    fork_created: bool
    checkout_revision: str | None
    build_identity: str | None
    configuration_fingerprint: str | None
    target_migrations_tree: str | None
    target_identity: str | None
    deploy_unit_name: str | None
    fork_tool: str | None

    control_plane_port: int | None = None
    uid: str | None = None
    taken_from_daemon: str | None = None
    fixture_verification: str | None = None
    fixture_verification_reason: str | None = None
    build_mode: str = "unknown"
    # "kubernetes", "host", or "container" (ADR 0021, ADR 0027), from cobox.yaml at deploy.
    runtime: str = "kubernetes"
    # The named stores its database and Qdrant effects go to (ADR 0023); see cobox.core.infra.
    postgres_store: str | None = None
    qdrant_store: str | None = None
    supervisor_attached: bool = True
    retained_fixture_id: str | None = None
    expires_at: str | None = None
    last_used_at: str | None = None
    head_commit: str | None = None
    pushed: bool | None = None
    pr_number: int | None = None
    pinned: bool = False
    pin_changed_at: str | None = None
    pin_changed_by: str | None = None

    databases: dict[str, str] = field(default_factory=dict)
    ports: dict[str, int] = field(default_factory=dict)
    qdrant: dict | None = None
    volumes: dict[str, dict[str, Any]] = field(default_factory=dict)
    app: str | None = None
    app_contract: int | None = None
    configuration_default: bool | None = None
    recorded_ingress_url: str | None = None
    adapter_unknown: bool = False
    adapter_unknown_reason: str | None = None
    adapter_unknown_source: str | None = None
    adapter_unknown_sources: dict[str, str] = field(default_factory=dict)
    waiting: str | None = None
    readiness_failure: str | None = None
    readiness_reason: str | None = None
    readiness_state: str | None = None
    legacy_ingress_url: str | None = None
    supervisor_state: str | None = None
    supervisor_reason: str | None = None
    supervisor_checked_at: str | None = None
    supervisor_lost_at: str | None = None
    readiness_checked_at: str | None = None
    readiness_boot_id: str | None = None
    degraded_at: str | None = None
    stack_command: list[str] | None = None
    retarget_progress: dict | None = None

    @property
    def legacy(self) -> bool:
        return self.app_contract != 1

    @property
    def gc_deletion_held(self) -> bool:
        """Shared deletion hold for GC; pinning does not prevent pause."""
        return self.protected or self.pinned or self.legacy or self.adapter_unknown or not self.uid

    @property
    def ingress_url(self) -> str:
        return self.legacy_ingress_url or deployment_ingress_url(
            self.app_host, self.recorded_ingress_url, self.base_url
        )

    @property
    def shared_ingress_url(self) -> str | None:
        return self.recorded_ingress_url

    def as_dict(self) -> dict[str, Any]:
        return {
            **asdict(self),
            "ingress_url": self.ingress_url,
            "shared_ingress_url": self.shared_ingress_url,
            "legacy": self.legacy,
            # Backwards-compatibility aliases for API clients during transition.
            "tilt_port": self.supervisor_port,
            "control_plane_port": self.ports.get("control_plane", self.control_plane_port),
            "tilt_pid": self.supervisor_pid,
            "tilt_attached": self.supervisor_attached,
            "product_db": self.databases.get("product"),
            "lash_db": self.databases.get("lash"),
        }


@dataclass(slots=True)
class Lease:
    id: str
    deployment_instance: str
    owner: str
    purpose: str | None
    created_at: str
    expires_at: str
    heartbeat_at: str
    released_at: str | None
    ttl_seconds: float

    def as_dict(self, now: datetime | None = None) -> dict[str, Any]:
        data = asdict(self)
        now = now or utc_now()
        data["status"] = (
            "released"
            if self.released_at
            else "expired"
            if parse_timestamp(self.expires_at) <= now
            else "active"
        )
        return data


@dataclass(slots=True)
class Job:
    id: str
    job_class: str
    owner: str
    argv: str
    cwd: str | None
    env_keys: str
    state: str
    unit_name: str | None
    pid: int | None
    log_path: str | None
    created_at: str
    admitted_at: str | None
    started_at: str | None
    finished_at: str | None
    exit_code: int | None
    error: str | None
    deployment_instance: str | None
    detach: bool
    slot_released_at: str | None
    boot_id: str | None = None
    held_reason: str | None = None
    held_details: str | None = None
    end_reason: str | None = None
    claim_tombstone: bool = False
    demand: dict[str, Any] | None = None
    demand_source: str | None = None
    priority: str | None = None
    demand_note: str | None = None

    def as_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["class"] = data.pop("job_class")
        data["held_details"] = json.loads(self.held_details) if self.held_details else []
        data["slot_holding"] = (
            self.state in {"launching", "running"} and self.slot_released_at is None
        )
        if self.state == "queued":
            data["admission_state"] = "waiting"
        elif self.state == "launching":
            data["admission_state"] = "launching"
        elif data["slot_holding"]:
            data["admission_state"] = "holding"
        elif self.state == "running":
            data["admission_state"] = "serving"
        elif self.end_reason == "paused":
            data["admission_state"] = "ended"
        else:
            data["admission_state"] = "finished"
        return data


@dataclass(slots=True)
class Event:
    id: int
    ts: str
    kind: str
    subject: str
    message: str

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


# Lifecycle operation states that still hold the deployment.
LIFECYCLE_ACTIVE = ("pending", "running")
