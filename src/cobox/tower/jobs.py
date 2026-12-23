from __future__ import annotations

import errno
import json
import logging
import os
import re
import shlex
import signal
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import Any

from cobox.core import daemon_leases, infra, logs, port_reservations, shell
from cobox.core.config import Config
from cobox.core.demand import (
    DemandKey,
    box_usable_capacity,
    clamped_cold_start_demand,
    default_priority_for_class,
    resolve_demand,
    resolve_shared_claim_demand,
)
from cobox.core.ledger import Ledger, LedgerError, placement_failed
from cobox.core.models import (
    DEFAULT_LOG_TAIL,
    LIFECYCLE_ACTIVE,
    MISSING_PATH,
    Job,
    default_owner,
    parse_timestamp,
    timestamp,
    utc_now,
)
from cobox.core.resource_usage import pid_memory_current
from cobox.core.units import stop as stop_unit
from cobox.core.units import systemd_command
from cobox.core.units import unit_name as realm_unit_name
from cobox.tower import qdrant_memory
from cobox.tower.decision_recording import DecisionRecorder, extract_box_pressure
from cobox.tower.decisions import (
    STORE_CEILINGS,
    MachineSnapshot,
    StoreReading,
    admit_queue,
    ceiling_hold_reason,
    compute_reservations_and_headroom,
    qdrant_available,
    qdrant_pressure_available,
    select_next,
)
from cobox.tower.hooks import HangarHooks
from cobox.tower.readings import ResourceSampler
from cobox.tower.shared import SharedAdmission, SharedAdmissionError

LOGGER = logging.getLogger(__name__)


TERMINAL_STATES = {"succeeded", "failed", "cancelled"}
CANCELLED_BY_REQUEST = "cancelled by request"
SYSTEMD_MISSING_MESSAGE = (
    "systemd-run not found; cobox requires Linux with systemd --user; next: cobox doctor"
)
_TIMEOUT_MARKERS = ("timed out", "timeout")
_NO_SYSTEMD_BUS_MARKERS = (
    "failed to connect to user scope bus",
    "failed to connect to bus",
    "$dbus_session_bus_address and $xdg_runtime_dir not defined",
    "system has not been booted with systemd",
    "no medium found",
)


def _is_enoent(error: BaseException) -> bool:
    return isinstance(error, FileNotFoundError) or (
        isinstance(error, OSError) and error.errno == errno.ENOENT
    )


def _is_timeout_message(message: str) -> bool:
    lower = message.lower()
    return any(marker in lower for marker in _TIMEOUT_MARKERS)


def _is_no_systemd_user_bus(message: str) -> bool:
    lower = message.lower()
    if _is_timeout_message(lower):
        return False
    return any(marker in lower for marker in _NO_SYSTEMD_BUS_MARKERS)


# A deactivating unit is still stopping; its main process may be gone while others run.
RUNNING_UNIT_STATES = {"active", "activating", "reloading", "deactivating"}
PROVIDER_OK_SECONDS = 300
PROVIDER_RECHECK_SECONDS = 60
ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
UNIT_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.@-]*$")
EXIT_WRAPPER = (
    'exit_file=$1; shift; printf started >"$exit_file.started"; '
    'case "$1" in */*) ;; *) command -v -- "$1" >/dev/null 2>&1 || '
    'printf unresolved >"$exit_file.unresolved";; esac; '
    "got_term=; trap 'term=1; got_term=1' TERM; "
    '"$@" & child=$!; '
    'while :; do term=; wait "$child"; status=$?; '
    '[ -n "$term" ] && [ "$status" -gt 128 ] || break; done; '
    'if [ -n "$got_term" ] && [ "$status" -eq 143 ]; then trap - TERM; kill -TERM $$; fi; '
    'printf "%s\\n" "$status" >"$exit_file"; exit "$status"'
)


class JobError(ValueError):
    pass


class MachineSnapshotter:
    """Read admission inputs, caching the two PostgreSQL probes for ten seconds."""

    def __init__(
        self,
        *,
        proc_root: Path = Path("/proc"),
        core_count: Callable[[], int | None] = os.cpu_count,
        monotonic: Callable[[], float] = time.monotonic,
        pg_cache_seconds: float = 10.0,
        config_provider: Callable[[], Config] | None = None,
    ):
        self.proc_root = proc_root
        self.core_count = core_count
        self.monotonic = monotonic
        self.pg_cache_seconds = pg_cache_seconds
        self.config_provider = config_provider
        self._pg_cached_at: float | None = None
        self._pg_cached_value: tuple[int | None, int | None] = (None, None)
        self._pg_observed_at: str | None = None
        self._qdrant_pressure = qdrant_memory.PressureSampler()
        # Named stores' probes: (cached_at, value, observed_at) and pressure samplers by name.
        self._store_pg: dict[str, tuple[float, tuple[int | None, int | None], str]] = {}
        self._store_pressure: dict[str, qdrant_memory.PressureSampler] = {}

    @staticmethod
    def _postgres_value(query: str, config: Config | None = None) -> int | None:
        # A timeout reads as unavailable, which holds admission, rather than failing the tick
        # and skipping the other probes.
        try:
            from cobox.core.infra import postgres_psql

            argv, env = postgres_psql(
                config,
                database="postgres",
                interactive=True,
                extra=("-tA", "-v", "ON_ERROR_STOP=1"),
            )
            result = shell.run(
                argv,
                env=env or None,
                input_text=query,
                timeout=15,
            )
            if result.returncode:
                return None
            output = result.stdout.strip()
            return int(output) if output.isdigit() else None
        except (RuntimeError, ValueError, subprocess.TimeoutExpired):
            return None

    def postgres_stats(self) -> tuple[int | None, int | None]:
        now = self.monotonic()
        if self._pg_cached_at is not None and now - self._pg_cached_at < self.pg_cache_seconds:
            return self._pg_cached_value
        observed_at = timestamp()
        backends = self._postgres_value(
            "select count(*) from pg_stat_activity where backend_type='client backend'"
        )
        maximum = self._postgres_value("show max_connections")
        self._pg_cached_at = now
        self._pg_observed_at = observed_at
        self._pg_cached_value = (backends, maximum)
        return self._pg_cached_value

    def store_postgres_stats(self, config: Config, name: str) -> tuple[int | None, int | None, str]:
        """One PostgreSQL store's client backends and max_connections, cached like the
        single-store probe."""
        now = self.monotonic()
        cached = self._store_pg.get(name)
        if cached is not None and now - cached[0] < self.pg_cache_seconds:
            return (*cached[1], cached[2])
        observed_at = timestamp()
        try:
            bound = infra.for_store(config, "postgres", name)
        except infra.MissingStore:
            return None, None, observed_at
        value = (
            self._postgres_value(
                "select count(*) from pg_stat_activity where backend_type='client backend'", bound
            ),
            self._postgres_value("show max_connections", bound),
        )
        self._store_pg[name] = (now, value, observed_at)
        return (*value, observed_at)

    def store_readings(self, config: Config) -> tuple[StoreReading, ...]:
        """Each named store's readings, for a config with app entries (ADR 0023)."""
        readings = []
        for name in sorted(config.stores_of("postgres")):
            backends, maximum, observed_at = self.store_postgres_stats(config, name)
            readings.append(
                StoreReading(
                    name,
                    "postgres",
                    observed_at,
                    pg_client_backends=backends,
                    pg_max_connections=maximum,
                )
            )
        for name in sorted(config.stores_of("qdrant")):
            bound = infra.for_store(config, "qdrant", name)
            resident, allocated, limit, observed_at = qdrant_memory.measure(bound)
            sampler = self._store_pressure.setdefault(name, qdrant_memory.PressureSampler())
            sampler.config = bound
            readings.append(
                StoreReading(
                    name,
                    "qdrant",
                    observed_at,
                    qdrant_resident_bytes=resident,
                    qdrant_allocated_bytes=allocated,
                    qdrant_memory_limit_bytes=limit,
                    qdrant_memory_pressure=sampler.sample(),
                )
            )
        return tuple(readings)

    def snapshot(self) -> MachineSnapshot:
        observed_at = timestamp()
        load1 = None
        mem_available = None
        with suppress(OSError, ValueError, IndexError):
            load1 = float((self.proc_root / "loadavg").read_text().split()[0])
        try:
            for line in (self.proc_root / "meminfo").read_text().splitlines():
                if line.startswith("MemAvailable:"):
                    mem_available = int(line.split()[1]) * 1024
                    break
        except (OSError, ValueError, IndexError):
            pass
        config = self.config_provider() if self.config_provider is not None else None
        if config is not None and (config.apps or not config.has_apps):
            # Box-wide load and memory, then each named store on its own (empty with zero apps).
            return MachineSnapshot(
                load1=load1,
                cores=self.core_count() or 1,
                mem_available_bytes=mem_available,
                pg_client_backends=None,
                pg_max_connections=None,
                observed_at=observed_at,
                stores=self.store_readings(config),
            )
        pg_backends, pg_maximum = self.postgres_stats()
        resident, allocated, limit, qdrant_at = qdrant_memory.measure()
        return MachineSnapshot(
            load1=load1,
            cores=self.core_count() or 1,
            mem_available_bytes=mem_available,
            pg_client_backends=pg_backends,
            pg_max_connections=pg_maximum,
            observed_at=observed_at,
            pg_observed_at=self._pg_observed_at,
            qdrant_resident_bytes=resident,
            qdrant_allocated_bytes=allocated,
            qdrant_memory_limit_bytes=limit,
            qdrant_observed_at=qdrant_at,
            qdrant_memory_pressure=self._qdrant_pressure.sample(),
        )


def _qdrant_available(snapshot: MachineSnapshot) -> bool:
    """Whether every Qdrant's memory reading is available; no Qdrant store means nothing to
    measure."""
    if snapshot.stores is None:
        return qdrant_available(snapshot)
    return all(
        qdrant_available(_as_snapshot(reading))
        for reading in snapshot.stores
        if reading.kind == "qdrant"
    )


def _qdrant_pressure_available(snapshot: MachineSnapshot) -> bool:
    if snapshot.stores is None:
        return qdrant_pressure_available(snapshot)
    return all(
        reading.qdrant_memory_pressure is not None
        for reading in snapshot.stores
        if reading.kind == "qdrant"
    )


def _touches(stores, scope) -> bool:
    """Whether a job bound to these stores (None: every store) touches any store in scope."""
    return stores is None or any(stores.get(kind) == name for kind, name in scope)


def _as_snapshot(reading: StoreReading) -> MachineSnapshot:
    return MachineSnapshot(
        load1=None,
        cores=1,
        mem_available_bytes=None,
        pg_client_backends=reading.pg_client_backends,
        pg_max_connections=reading.pg_max_connections,
        qdrant_resident_bytes=reading.qdrant_resident_bytes,
        qdrant_allocated_bytes=reading.qdrant_allocated_bytes,
        qdrant_memory_limit_bytes=reading.qdrant_memory_limit_bytes,
    )


RELIEVED_CEILINGS = {
    "mem_available_min_gib",
    "pg_backends_max_fraction",
    "qdrant_memory_max_fraction",
}


def _job_paths(config: Config, job_id: str) -> tuple[Path, Path, Path]:
    jobs_dir = config.state_dir.expanduser() / "jobs"
    return jobs_dir / f"{job_id}.log", jobs_dir / f"{job_id}.env", jobs_dir / f"{job_id}.exit"


def _environment_file(environment: Mapping[str, str]) -> str:
    lines = []
    for key, value in environment.items():
        if "\0" in value:
            raise JobError(f"environment value for {key} contains NUL")
        escaped = (
            value.replace("\\", "\\\\").replace('"', '\\"').replace("`", "\\`").replace("$", "\\$")
        )
        lines.append(f'{key}="{escaped}"\n')
    return "".join(lines)


def _infer_demand_key(
    ledger: Ledger,
    *,
    job_id: str,
    job_class: str,
    argv: Sequence[str],
    deployment_instance: str | None,
    retarget: dict | None,
    demand_app: str | None,
    demand_kind: str | None,
    demand_target: str | None,
) -> DemandKey:
    """Infer cobox-owned (app, class, kind, recipe_or_target) identifiers for demand sizing."""
    app = demand_app
    kind = demand_kind
    target = demand_target
    if kind is None:
        if retarget is not None:
            kind = "retarget"
        elif len(argv) >= 4 and argv[1:3] == ["-m", "cobox"] and argv[3] == "_admission-hold":
            kind = "admit"
        elif "-m" in argv:
            try:
                module_idx = argv.index("-m")
                module_name = argv[module_idx + 1] if module_idx + 1 < len(argv) else ""
                sub = argv[module_idx + 2] if module_idx + 2 < len(argv) else ""
                if module_name == "cobox.fixtures" and sub in {
                    "build",
                    "capture",
                    "resume",
                }:
                    kind = f"fixture_{sub}"
                elif module_name == "cobox.hangar.recovery":
                    kind = "recovery"
                elif module_name in {
                    "cobox.retarget",
                    "cobox.hangar.retarget",
                }:
                    kind = "retarget"
            except ValueError:
                pass
        if kind is None and deployment_instance is not None:
            kind = "deploy"
        if kind is None:
            kind = "run"
    if app is None or target is None:
        with ledger.database.transaction() as connection:
            if deployment_instance is not None:
                dep = connection.execute(
                    "SELECT app, fixture_id FROM deployment WHERE instance=?",
                    (deployment_instance,),
                ).fetchone()
                if dep is not None:
                    if app is None:
                        app = dep["app"]
                    if target is None and dep["fixture_id"]:
                        fx = connection.execute(
                            "SELECT corpus FROM fixture WHERE id=?",
                            (dep["fixture_id"],),
                        ).fetchone()
                        if fx is not None:
                            target = fx["corpus"]
            if app is None or target is None:
                fx = connection.execute(
                    "SELECT app, corpus FROM fixture WHERE job_id=? LIMIT 1",
                    (job_id,),
                ).fetchone()
                if fx is not None:
                    if app is None:
                        app = fx["app"]
                    if target is None:
                        target = fx["corpus"]
    return DemandKey(
        job_class=job_class,
        app=app,
        kind=kind,
        recipe_or_target=target,
    )


def submit_job(
    ledger: Ledger,
    config: Config,
    *,
    job_class: str,
    owner: str,
    argv: Sequence[str],
    cwd: str | None = None,
    env: Mapping[str, str] | None = None,
    deployment_instance: str | None = None,
    detach: bool = False,
    unit_name: str | None = None,
    job_id: str | None = None,
    retarget: dict | None = None,
    attempt_role: str = "application",
    demand: Mapping[str, Any] | None = None,
    priority: str | None = None,
    background: bool = False,
    demand_app: str | None = None,
    demand_kind: str | None = None,
    demand_target: str | None = None,
) -> Job:
    """Queue a durable job. Provisioning uses this function for build work."""
    job_classes = config.classes.names()
    if job_class not in config.classes:
        raise JobError(f"class must be one of {', '.join(job_classes)}")
    command = [str(value) for value in argv]
    if not command:
        raise JobError("argv must contain a command")
    owner = owner.strip() or "unknown"
    if cwd is not None:
        working_directory = Path(cwd).expanduser()
        if not working_directory.is_dir():
            raise JobError(f"working directory does not exist: {cwd}")
        cwd = str(working_directory.resolve())
    environment = {
        str(key): str(value)
        for key, value in (env or {}).items()
        if key
        not in {
            "COBOX_DAEMON_ID",
            "COBOX_DEPLOYMENT_UID",
        }
    }
    invalid_keys = sorted(key for key in environment if not ENV_KEY_RE.fullmatch(key))
    if invalid_keys:
        raise JobError(f"invalid environment key: {invalid_keys[0]}")
    environment_contents = _environment_file(environment)

    job_id = job_id or uuid.uuid4().hex
    unit_name = unit_name or realm_unit_name(config, job_class, job_id)
    if not UNIT_NAME_RE.fullmatch(unit_name):
        raise JobError(f"invalid systemd unit name: {unit_name!r}")

    # Resolve and freeze demand before any filesystem or ledger side effects.
    # Oversized explicit demand raises DemandError immediately (fail fast).
    demand_key = _infer_demand_key(
        ledger,
        job_id=job_id,
        job_class=job_class,
        argv=command,
        deployment_instance=deployment_instance,
        retarget=retarget,
        demand_app=demand_app,
        demand_kind=demand_kind,
        demand_target=demand_target,
    )
    resolved_demand = resolve_demand(
        config,
        demand_key,
        database=ledger.database,
        explicit=demand,
        priority=priority,
        background=background,
    )

    log_path, env_path, exit_path = _job_paths(config, job_id)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.touch(mode=0o600, exist_ok=False)
    if environment:
        descriptor = os.open(env_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as stream:
            stream.write(environment_contents)
    try:
        return ledger.create_job(
            job_id,
            job_class,
            owner,
            command,
            cwd=cwd,
            env_keys=sorted(environment),
            unit_name=unit_name,
            log_path=str(log_path),
            deployment_instance=deployment_instance,
            detach=detach,
            retarget=retarget,
            attempt_role=attempt_role,
            demand=resolved_demand.demand,
            demand_source=resolved_demand.source,
            priority=resolved_demand.priority,
            demand_note=resolved_demand.note,
            demand_app=demand_key.app,
            demand_kind=demand_key.kind,
            demand_target=demand_key.recipe_or_target,
        )
    except Exception:
        log_path.unlink(missing_ok=True)
        env_path.unlink(missing_ok=True)
        exit_path.unlink(missing_ok=True)
        raise


def finish_job(ledger: Ledger, job_id: str, state: str, **values) -> Job:
    """Finish a job and remove its private environment payload."""
    job = ledger.finish_job(job_id, state, **values)
    if values.get("expected_state") and job.state not in TERMINAL_STATES:
        return job
    if job.log_path:
        Path(job.log_path).with_suffix(".env").unlink(missing_ok=True)
    return job


class JobManager:
    def __init__(
        self,
        ledger: Ledger,
        config: Config,
        *,
        hooks: HangarHooks,
        snapshot: Callable[[], MachineSnapshot] | None = None,
        config_provider: Callable[[], Config] | None = None,
        shared_cobox_url: str | None = None,
    ):
        self._shared = (
            SharedAdmission(shared_cobox_url, ledger, config.state_dir, config.require_daemon_id())
            if shared_cobox_url is not None
            else None
        )
        self.hooks = hooks
        self.ledger = ledger
        self._config = config
        self._config_provider = config_provider
        self.readings = ResourceSampler(
            ledger,
            config,
            snapshot or MachineSnapshotter(config_provider=lambda: self.config).snapshot,
        )
        self._snapshot = self.readings.snapshot
        self._decision_evidence = None
        self.decisions = DecisionRecorder(ledger.database)
        self._replay_inputs = {}
        self._queue_epochs = {}
        self._tier_queue_epochs: dict[str, str] = {}
        self._queue_heads: dict[str, str] = {}
        self._tick_finished_ids: set[str] = set()
        self._provider_results: dict[tuple[str, str], tuple[str, float, str]] = {}
        self._recovered = False
        self._reported_orphan_units: set[str] = set()
        self._lock = threading.RLock()
        self._qdrant_warning_at: float | None = None
        self._qdrant_pressure_warning_at: float | None = None
        # Sustained-pressure windows: None for the single-store form, else by Qdrant store name.
        self._pressure_windows: dict[str | None, dict[str, Any]] = {}
        self._job_stores: dict[str, dict[str, str | None] | None] = {}

    @staticmethod
    def _relief_stores(operation) -> set[tuple[str, str]] | None:
        """The stores a relief operation relieved, or None when it relieved a box-wide ceiling
        or was recorded before relief named its stores."""
        stores = ((operation.get("payload") or {}).get("evidence") or {}).get("stores_relieved")
        return {(kind, name) for kind, name in stores} if stores else None

    def _pressure_snapshot_ready(self, snapshot: MachineSnapshot) -> bool | set[tuple[str, str]]:
        """Whether relief has settled: True, False while box-wide relief runs or awaits fresh
        readings, or the stores whose relief does, which keeps out only jobs bound to them."""
        operations = self.hooks.relief_operations()
        active = [operation for operation in operations if operation["state"] in LIFECYCLE_ACTIVE]
        if not active:
            if not operations or self._relief_measured(operations[-1], snapshot):
                return True
            active = [operations[-1]]
        scope: set[tuple[str, str]] = set()
        for operation in active:
            stores = self._relief_stores(operation)
            if stores is None:
                return False
            scope |= stores
        return scope

    def _relief_measured(self, operation, snapshot: MachineSnapshot) -> bool:
        """Whether every reading the operation relieved was taken after it finished."""
        demoting = operation["action"] == "demote"
        if demoting and not _qdrant_available(snapshot):
            return True
        completed = parse_timestamp(operation["finished_at"])
        if snapshot.stores is None:
            probes = (
                (snapshot.qdrant_observed_at,)
                if demoting
                else (snapshot.observed_at, snapshot.pg_observed_at)
            )
        else:
            kind = "qdrant" if demoting else "postgres"
            stores = self._relief_stores(operation)
            probes = (() if demoting or stores else (snapshot.observed_at,)) + tuple(
                reading.observed_at
                for reading in snapshot.stores
                if reading.kind == kind and (stores is None or (kind, reading.name) in stores)
            )
        return all(
            observed is not None and parse_timestamp(observed) > completed for observed in probes
        )

    @staticmethod
    def _is_relievable_hold(hold: Mapping[str, Any]) -> bool:
        ceiling = str(hold.get("ceiling", ""))
        if ceiling in RELIEVED_CEILINGS:
            return hold.get("current") is not None and hold.get("threshold") is not None
        # Foreground RAM or store-connection demand shortfalls trigger cache pressure relief;
        # CPU shortfalls NEVER trigger pressure relief (ADR 0028 §3).
        if ceiling == "demand.ram":
            return hold.get("shortfall_bytes") is not None and hold["shortfall_bytes"] > 0
        if ceiling.startswith("demand.store."):
            return (
                hold.get("shortfall_connections") is not None and hold["shortfall_connections"] > 0
            )
        return False

    def _relieve_pressure(
        self, queued: list[Job], holds: list[dict[str, Any]], snapshot: MachineSnapshot
    ) -> None:
        config = self.config
        relieved = [hold for hold in holds if self._is_relievable_hold(hold)]
        if not config.pressure_relief or not relieved:
            return
        # Completed attempts are scoped to idle periods, including across daemon restarts.
        skipped = {
            (
                operation["action"],
                operation["instance"],
                operation["payload"]["evidence"]["last_used_at"],
            )
            for operation in self.hooks.relief_operations()
            if operation["state"] not in LIFECYCLE_ACTIVE
        }
        classes = self._class_inputs(config)
        for demoting in (True, False):
            selected = [
                hold
                for hold in relieved
                if (hold["ceiling"] == "qdrant_memory_max_fraction") == demoting
            ]
            if not selected:
                continue
            action = "demote" if demoting else "pause"
            # Relief for a store's ceiling or store-connection demand picks only deployments
            # recorded on that store; a box-wide ceiling/RAM demand may pick any.
            stores: set[tuple[str, str]] = set()
            box_wide = False
            for hold in selected:
                ceiling = str(hold["ceiling"])
                store_name = hold.get("store")
                if store_name is None:
                    box_wide = True
                elif ceiling.startswith("demand.store."):
                    if config.apps:
                        stores.add(("postgres", str(store_name)))
                    else:
                        box_wide = True
                else:
                    stores.add((STORE_CEILINGS[ceiling], str(store_name)))
            demand_shortfall: dict[str, Any] = {}
            for hold in selected:
                if hold["ceiling"] == "demand.ram" and hold.get("shortfall_bytes") is not None:
                    demand_shortfall["ram_bytes"] = hold["shortfall_bytes"]
                elif (
                    str(hold["ceiling"]).startswith("demand.store.")
                    and hold.get("shortfall_connections") is not None
                ):
                    demand_shortfall.setdefault("store_connections", {})[
                        str(hold.get("store") or hold.get("resource") or "default")
                    ] = hold["shortfall_connections"]
            for candidate in self.hooks.reclaim_candidates(config, include_paused=demoting):
                instance = candidate["instance"]
                if (
                    placement_failed(candidate)
                    or (action, instance, candidate["idle_since"]) in skipped
                ):
                    continue
                if not box_wide and not any(
                    infra.canonical_store(config, candidate, kind) == name for kind, name in stores
                ):
                    continue
                if config.apps and infra.missing_stores(config, candidate):
                    # A row on a store the config no longer names is unknown: never relieved.
                    continue
                evidence = dict(
                    held_job=queued[0].id,
                    ceilings_relieved=[hold["ceiling"] for hold in selected],
                    holds=holds,
                    snapshot=snapshot.as_dict(),
                    readings=self.readings.current(),
                    classes=classes,
                    slots=config.classes.compatibility_slots(),
                    running=self.ledger.running_job_counts(classes),
                    ceilings=config.ceilings.as_dict(),
                    last_used_at=candidate["idle_since"],
                    ready_at=candidate["ready_at"],
                    created_at=candidate["created_at"],
                    min_warm=config.gc_grace,
                    pinned=bool(candidate["pinned"]),
                )
                if demand_shortfall:
                    evidence["demand_shortfall"] = demand_shortfall
                if config.apps:
                    # Admission waits on this relief only for jobs bound to these stores.
                    evidence["stores_relieved"] = (
                        None if box_wide else sorted([kind, name] for kind, name in stores)
                    )
                options = {"min_warm": config.gc_grace}
                if demoting:
                    options["previous"] = {"state": candidate["state"], "notes": candidate["notes"]}
                if self.hooks.reclaim(config, action, instance, options=options, evidence=evidence):
                    return

    def _hold_elapsed(self, job_id: str) -> float:
        now = time.time()
        with self.ledger.database.transaction() as connection:
            held_at = connection.execute(
                "UPDATE job SET provider_held_at=COALESCE(provider_held_at, ?) "
                "WHERE id=? RETURNING provider_held_at",
                (now, job_id),
            ).fetchone()[0]
        return now - held_at

    def _clear_hold(self, job_id: str) -> None:
        with self.ledger.database.transaction() as connection:
            connection.execute("UPDATE job SET provider_held_at=NULL WHERE id=?", (job_id,))

    @property
    def config(self) -> Config:
        return self._config

    def _refresh_config(self) -> Config:
        if self._config_provider is not None:
            candidate = self._config_provider()
            from cobox.core.ownership import lock_identity

            lock_identity(candidate, self.ledger.database)
            self._config = candidate
        return self._config

    def _pressure_window(self, store, pressure, now):
        """Return the pressure reading to judge and how long it has been sustained.

        Status reads and admission ticks share one window per Qdrant. Only a reading at or below
        the threshold clears it. A tick that fails, runs slow or misses a reading leaves the
        window running, and a missed reading mid-stall reuses the last one, until the gap since
        that reading is longer than the window itself.
        """
        ceilings = self.config.ceilings
        window = ceilings.qdrant_memory_pressure_window_seconds
        state = self._pressure_windows.setdefault(
            store, dict(since=None, last=None, reading=None, key=None)
        )
        if pressure is None:
            if state["since"] is not None and now - state["last"] <= window:
                pressure = state["reading"]
            else:
                state["since"] = None
        else:
            key = (pressure.pod_uid, ceilings.qdrant_memory_pressure_max_percent, window)
            if (
                pressure.some_avg10 <= ceilings.qdrant_memory_pressure_max_percent
                or state["key"] != key
                or state["last"] is None
                or now - state["last"] > window
            ):
                state["since"] = None
            if (
                pressure.some_avg10 > ceilings.qdrant_memory_pressure_max_percent
                and state["since"] is None
            ):
                state["since"] = now
            state.update(key=key, last=now, reading=pressure)
        return pressure, (now - state["since"] if state["since"] is not None else 0.0)

    def _admission_snapshot(self) -> MachineSnapshot:
        snapshot = self._snapshot()
        now = time.monotonic()
        if snapshot.stores is None:
            pressure, sustained = self._pressure_window(None, snapshot.qdrant_memory_pressure, now)
            snapshot = replace(
                snapshot,
                qdrant_memory_pressure=pressure,
                qdrant_pressure_sustained_seconds=sustained,
            )
        else:
            readings = []
            for reading in snapshot.stores:
                if reading.kind == "qdrant":
                    pressure, sustained = self._pressure_window(
                        reading.name, reading.qdrant_memory_pressure, now
                    )
                    reading = replace(
                        reading,
                        qdrant_memory_pressure=pressure,
                        qdrant_pressure_sustained_seconds=sustained,
                    )
                readings.append(reading)
            snapshot = replace(snapshot, stores=tuple(readings))
        self.readings.observe(snapshot, self.config)
        return snapshot

    def submit_job(
        self,
        *,
        job_class: str,
        owner: str,
        argv: Sequence[str],
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        deployment_instance: str | None = None,
        detach: bool = False,
        unit_name: str | None = None,
        demand: Mapping[str, Any] | None = None,
        priority: str | None = None,
        background: bool = False,
        demand_app: str | None = None,
        demand_kind: str | None = None,
        demand_target: str | None = None,
    ) -> Job:
        with self._lock:
            return submit_job(
                self.ledger,
                self._refresh_config(),
                job_class=job_class,
                owner=owner,
                argv=argv,
                cwd=cwd,
                env=env,
                deployment_instance=deployment_instance,
                detach=detach,
                unit_name=unit_name,
                demand=demand,
                priority=priority,
                background=background,
                demand_app=demand_app,
                demand_kind=demand_kind,
                demand_target=demand_target,
            )

    def decide_shared_claim(self, identity: str, parameters: dict, *, cancel: bool) -> Job:
        from cobox.core.shared_claims import claim_identity

        daemon_id = parameters["daemon_id"]
        expected = claim_identity(daemon_id, parameters["local_job_id"], parameters["generation"])
        if identity != expected:
            raise JobError(
                f"claim identity does not match its scope; next: cobox job show {identity}"
            )
        if not parameters["owner"].startswith("isolated:"):
            raise JobError(
                f"shared claims require an isolated owner; next: cobox job show {identity}"
            )
        if not cancel:
            existing = self.ledger.get_shared_claim(identity, daemon_id, parameters)
            if existing is not None:
                if existing.claim_tombstone or (
                    existing.demand is None
                    and existing.demand_source is None
                    and existing.priority is None
                ):
                    return existing
                from cobox.core.demand import resolve_priority, validate_explicit_demand

                raw_demand = parameters.get("demand")
                expected_priority = resolve_priority(
                    parameters["class"],
                    priority=parameters.get("priority"),
                    config=self._config,
                )
                if raw_demand is not None:
                    validated = validate_explicit_demand(raw_demand)
                    expected_source = parameters.get("demand_source") or "explicit"
                    if (
                        existing.demand == validated
                        and existing.demand_source == expected_source
                        and existing.priority == expected_priority
                    ):
                        return existing
                if parameters["class"] in self._config.classes:
                    resolved_fast = resolve_shared_claim_demand(
                        self._config,
                        parameters["class"],
                        demand=raw_demand,
                        demand_source=parameters.get("demand_source"),
                        priority=parameters.get("priority"),
                    )
                    if (
                        existing.demand == resolved_fast.demand
                        and existing.demand_source == resolved_fast.source
                        and existing.priority == resolved_fast.priority
                    ):
                        return existing
                    raise LedgerError(
                        f"claim {identity} ownership or parameters differ; "
                        f"next: cobox job show {identity}"
                    )
        with self._lock:
            config = self._refresh_config()
            resolved = None
            if not cancel:
                if parameters["class"] in config.classes:
                    resolved = resolve_shared_claim_demand(
                        config,
                        parameters["class"],
                        demand=parameters.get("demand"),
                        demand_source=parameters.get("demand_source"),
                        priority=parameters.get("priority"),
                    )
                existing = self.ledger.get_shared_claim(
                    identity,
                    daemon_id,
                    parameters,
                    demand=resolved.demand if resolved is not None else None,
                    demand_source=resolved.source if resolved is not None else None,
                    priority=resolved.priority if resolved is not None else None,
                    check_demand=True,
                )
                if existing is not None:
                    return existing
            job = self.ledger.decide_shared_claim(
                identity,
                daemon_id,
                parameters,
                cancel=cancel,
                unit_name=realm_unit_name(config, parameters["class"], identity),
                log_path=str(_job_paths(config, identity)[0]),
                classes=config.classes.as_dict(),
                demand=resolved.demand if resolved is not None else None,
                demand_source=resolved.source if resolved is not None else None,
                priority=resolved.priority if resolved is not None else None,
                demand_note=resolved.note if resolved is not None else None,
            )
            if not cancel and job.state == "queued":
                log_path = Path(job.log_path)
                log_path.parent.mkdir(parents=True, exist_ok=True)
                log_path.touch(mode=0o600, exist_ok=True)
            if cancel and job.state not in TERMINAL_STATES:
                # Row ownership was checked by decide_shared_claim, and unit ownership
                # is checked again by _stop_job_unit immediately before the signal.
                return self._cancel(identity)
            return job

    @staticmethod
    def _parse_unit_status(output: str) -> dict[str, str]:
        return {
            key: value
            for line in output.splitlines()
            if "=" in line
            for key, value in [line.split("=", 1)]
        }

    def _unit_status(self, unit_name: str | None) -> dict[str, str] | None:
        if not unit_name:
            return None
        result = shell.run(
            [
                "systemctl",
                "--user",
                "show",
                unit_name,
                "--property=LoadState",
                "--property=ActiveState",
                "--property=SubState",
                "--property=MainPID",
                "--property=ExecMainStatus",
                "--property=ExecMainCode",
                "--property=Result",
            ],
            timeout=10,
        )
        if result.returncode != 0:
            message = result.stderr.strip() or result.stdout.strip()
            if "not found" in message.lower() or "could not be found" in message.lower():
                return None
            raise JobError(message or f"systemctl show failed for {unit_name}")
        values = self._parse_unit_status(result.stdout)
        if values.get("LoadState") == "not-found":
            return None
        if values.get("LoadState") != "loaded" or values.get("ActiveState") not in {
            "active",
            "activating",
            "reloading",
            "deactivating",
            "inactive",
            "failed",
            "maintenance",
            "refreshing",
        }:
            raise JobError(f"systemd state of {unit_name} is unknown")
        return values

    def _exit_path(self, job: Job) -> Path:
        return Path(job.log_path or "").with_suffix(".exit")

    def _env_path(self, job: Job) -> Path:
        return Path(job.log_path or "").with_suffix(".env")

    def _finish_job(self, job_id: str, state: str, **values) -> Job:
        job = finish_job(self.ledger, job_id, state, **values)
        if job.state in TERMINAL_STATES:
            self._tick_finished_ids.add(job_id)
        self.hooks.job_finished(self.config, job)
        return job

    @staticmethod
    def _exit_from_status(status: Mapping[str, str]) -> tuple[int, int | None]:
        """Return the unit's exit status and, when systemd saw a signal kill it, the signal."""
        exit_code = int(status.get("ExecMainStatus", "1") or 1)
        # ExecMainCode is the waitid si_code: CLD_KILLED (2) or CLD_DUMPED (3) means a signal.
        killed = status.get("ExecMainCode") in {"2", "3"}
        if status.get("Result") == "oom-kill":
            return exit_code, signal.SIGKILL
        return exit_code, exit_code if killed else None

    def _serving_supervisor(self, job):
        if job.deployment_instance and job.detach:
            deployment = self.ledger.get_deployment(job.deployment_instance)
            return bool(job.slot_released_at) or (
                deployment.unit_name == job.unit_name and bool(deployment.ready_at)
            )
        return False

    def _record_exit(self, job: Job, exit_code: int, *, killed_by: int | None = None) -> Job:
        if self._serving_supervisor(job) and not self.ledger.job_stop_reason(job.id):
            result = self._finish_job(
                job.id, "succeeded", exit_code=exit_code, end_reason="supervisor_stopped"
            )
        elif stopped_for := self.ledger.job_stop_reason(job.id):
            result = self._finish_job(job.id, "cancelled", exit_code=exit_code, error=stopped_for)
        elif exit_code == 0 and killed_by is None:
            result = self._finish_job(job.id, "succeeded", exit_code=0)
        elif exit_code == 137 or killed_by in {
            signal.SIGTERM,
            signal.SIGKILL,
            signal.SIGINT,
            signal.SIGHUP,
        }:
            result = self._finish_job(
                job.id,
                "failed",
                exit_code=exit_code,
                error=self._external_stop(job, killed_by or signal.SIGKILL),
                end_reason="stopped_externally",
            )
        elif (
            exit_code == 127
            and killed_by is None
            and "PATH" not in json.loads(job.env_keys)
            and Path(str(self._exit_path(job)) + ".unresolved").exists()
        ):
            command = ["cobox", "run", "--class", job.job_class, "--owner", job.owner]
            if job.cwd:
                command.extend(["--cwd", job.cwd])
            command.extend(["--env", "PATH", "--env", "HOME", "--", *json.loads(job.argv)])
            result = self._finish_job(
                job.id,
                "failed",
                exit_code=exit_code,
                error=(
                    "command exited with status 127; cobox searched its installed unit PATH "
                    "because jobs get only their explicitly supplied caller environment and "
                    "caller PATH was not forwarded. Forward PATH and HOME from "
                    f"the submitting shell; next: {shlex.join(command)}"
                ),
                end_reason=MISSING_PATH,
            )
        else:
            result = self._finish_job(
                job.id,
                "failed",
                exit_code=exit_code,
                error=f"command exited with status {exit_code}",
            )
        self._env_path(job).unlink(missing_ok=True)
        return result

    def _record_file_exit(self, job: Job, exit_code: int) -> Job:
        try:
            status = self._unit_status(job.unit_name) or {}
        except (JobError, OSError, subprocess.SubprocessError):
            # The durable exit file remains usable when systemd is unavailable.
            status = {}
        return self._record_exit(
            job,
            exit_code,
            killed_by=signal.SIGKILL if status.get("Result") == "oom-kill" else None,
        )

    @staticmethod
    def _external_stop(job: Job, number: int | None, unit_error: str | None = None) -> str:
        if unit_error:
            # The exit wrapper records every status it sees, so no status means a kill.
            reason = (
                f"{unit_error}; the job left no exit status, "
                "so a signal cobox did not send ended it"
            )
        else:
            try:
                name = signal.Signals(number).name
            except ValueError:
                name = f"signal {number}"
            reason = f"killed by {name} (signal {number}), which cobox did not send"
        if job.cwd and not Path(job.cwd).exists():
            reason += f"; its working directory {job.cwd} is gone"
        return reason

    def _record_lost_unit(self, job: Job, error: str) -> Job:
        """Finish a job whose unit vanished, as cancelled when cobox had stopped it."""
        if self._serving_supervisor(job) and not self.ledger.job_stop_reason(job.id):
            result = self._finish_job(
                job.id, "succeeded", error=error, end_reason="supervisor_stopped"
            )
        elif stopped_for := self.ledger.job_stop_reason(job.id):
            result = self._finish_job(job.id, "cancelled", error=stopped_for)
        else:
            result = self._finish_job(
                job.id,
                "failed",
                error=self._external_stop(job, None, error),
                end_reason="stopped_externally",
            )
        self._env_path(job).unlink(missing_ok=True)
        return result

    def _exit_code_file(self, job: Job) -> int | None:
        path = self._exit_path(job)
        try:
            return int(path.read_text().strip())
        except (OSError, ValueError):
            return None

    def _recover_launching_jobs(self) -> None:
        for job in self.ledger.list_jobs("launching"):
            if self._changed_boot(job):
                continue
            exit_code = self._exit_code_file(job)
            try:
                status = self._unit_status(job.unit_name)
            except OSError as error:
                if not _is_enoent(error):
                    raise
                if exit_code is not None:
                    self.ledger.mark_job_running(job.id)
                    self._record_file_exit(job, exit_code)
                    continue
                LOGGER.warning(
                    "systemctl not found while recovering launching job %s; "
                    "retaining launching reservation",
                    job.id,
                )
                continue
            if status or exit_code is not None:
                self.ledger.mark_job_running(job.id)
                if exit_code is not None:
                    self._record_file_exit(job, exit_code)
                elif status and status.get("ActiveState") != "deactivating":
                    pid = int(status.get("MainPID", "0") or 0) or None
                    self.ledger.update_job_pid(job.id, pid)
                continue
            if Path(str(self._exit_path(job)) + ".started").exists():
                self._finish_job(
                    job.id,
                    "failed",
                    error=(
                        "launch interrupted; command started but its unit and exit status "
                        "are gone; unsafe to retry"
                    ),
                    end_reason="stopped_externally",
                )
                self._env_path(job).unlink(missing_ok=True)
            elif (job.unit_name or "").startswith(realm_unit_name(self.config, "retarget") + "-"):
                self._finish_job(
                    job.id, "failed", error="daemon restarted; retarget unit never started"
                )
                self._env_path(job).unlink(missing_ok=True)
            else:
                self.ledger.requeue_launching_job(job.id)

    def _report_orphan_units(self) -> None:
        result = shell.run(
            [
                "systemctl",
                "--user",
                "list-units",
                "--all",
                "--type=service",
                "--no-legend",
                "--plain",
                "--no-pager",
                "cobox-*.service",
            ],
            timeout=10,
        )
        if result.returncode:
            raise JobError(result.stderr.strip() or "could not list cobox units")
        known = {
            job.unit_name.removesuffix(".service")
            for job in self.ledger.list_jobs()
            if job.unit_name
        }
        prefixes = tuple(
            f"cobox-{name}-" for name in (*self.config.classes.names(), "retarget", "supervisor")
        )
        unmatched = {
            line.split()[0].removesuffix(".service")
            for line in result.stdout.splitlines()
            if line.split()
        }
        unmatched = {unit for unit in unmatched if unit.startswith(prefixes) and unit not in known}
        for unit in sorted(unmatched - self._reported_orphan_units):
            self.ledger.append_event(
                "job.orphaned_unit", unit, "systemd unit has no job row; left running"
            )
        self._reported_orphan_units = unmatched

    def _changed_boot(self, job):
        from cobox.core.daemon_leases import boot_id

        if (
            job.detach
            and job.deployment_instance
            and self.ledger.get_deployment(job.deployment_instance).unit_name == job.unit_name
            and job.boot_id
            and job.boot_id != boot_id()
        ):
            self._record_lost_unit(job, "host reboot interrupted the supervisor")
            return True
        return False

    def recover_running_jobs(self) -> None:
        with self._lock:
            self._recover_launching_jobs()
            try:
                self._report_orphan_units()
            except (OSError, JobError) as error:
                if _is_enoent(error) or _is_no_systemd_user_bus(str(error)):
                    LOGGER.warning(
                        "systemd --user unavailable; skipping orphaned unit scan: %s", error
                    )
                else:
                    raise
            for job in self.ledger.list_jobs("running"):
                if self._changed_boot(job):
                    continue
                exit_code = self._exit_code_file(job)
                if exit_code is not None:
                    self._record_file_exit(job, exit_code)
                    continue
                try:
                    status = self._unit_status(job.unit_name)
                except FileNotFoundError:
                    LOGGER.warning(
                        "systemctl not found while recovering running job %s; "
                        "cobox requires Linux with systemd --user",
                        job.id,
                    )
                    continue
                if status and status.get("ActiveState") in RUNNING_UNIT_STATES:
                    if status["ActiveState"] != "deactivating":
                        pid = int(status.get("MainPID", "0") or 0) or None
                        self.ledger.update_job_pid(job.id, pid)
                    if reason := self.ledger.job_stop_reason(job.id):
                        # The daemon stopped after recording the stop; finish it now.
                        self._resume_stop(job, reason)
                    continue
                if status:
                    exit_code, killed_by = self._exit_from_status(status)
                    self._record_exit(job, exit_code, killed_by=killed_by)
                    continue
                self._record_lost_unit(job, "daemon restarted; systemd unit is gone")
            self.hooks.reconcile_startup(self.config)
            self._recovered = True

    def _poll_running_jobs(self) -> None:
        for job in self.ledger.list_jobs("running"):
            if self._changed_boot(job):
                continue
            exit_code = self._exit_code_file(job)
            if exit_code is not None:
                self._record_file_exit(job, exit_code)
                continue
            try:
                status = self._unit_status(job.unit_name)
            except FileNotFoundError:
                LOGGER.warning(
                    "systemctl not found while polling running job %s; "
                    "cobox requires Linux with systemd --user",
                    job.id,
                )
                continue
            if status and status.get("ActiveState") in RUNNING_UNIT_STATES:
                pid = int(status.get("MainPID", "0") or 0) or None
                if status["ActiveState"] != "deactivating" and pid != job.pid:
                    self.ledger.update_job_pid(job.id, pid)
                continue
            if status:
                exit_code, killed_by = self._exit_from_status(status)
                self._record_exit(job, exit_code, killed_by=killed_by)
            else:
                self._record_lost_unit(
                    job, "systemd unit disappeared before reporting an exit status"
                )

    def _select_next(
        self,
        queued: list[Job],
        job_class: str,
        *,
        classes: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> Job | None:
        if not any(job.job_class == job_class for job in queued):
            return None
        with self.ledger.database.transaction() as connection:
            row = connection.execute(
                "SELECT owner FROM job WHERE class=? AND started_at IS NOT NULL "
                "ORDER BY started_at DESC, rowid DESC LIMIT 1",
                (job_class,),
            ).fetchone()
        last_owner = row[0] if row else None
        queue = self._queue_inputs(queued, classes)
        selected = select_next(queue, job_class, last_owner)
        self._record_decision(
            "selection",
            selected,
            queued=queue,
            job_class=job_class,
            last_owner=last_owner,
        )
        return next((job for job in queued if job.id == selected), None)

    @staticmethod
    def _class_inputs(config: Config) -> dict[str, dict[str, Any]]:
        return config.classes.as_dict()

    @staticmethod
    def _job_priority(job: Job, classes: Mapping[str, Mapping[str, Any]]) -> str:
        explicit = getattr(job, "priority", None)
        if isinstance(explicit, str) and explicit:
            return explicit
        return str(classes.get(job.job_class, {}).get("priority", "foreground"))

    @staticmethod
    def _read_job_memory_bytes(pid: int | None, unit_name: str | None) -> int | None:
        return pid_memory_current(pid, unit_name=unit_name)

    def _rotate_tier_epochs(self, held_tiers: set[str]) -> None:
        """Close any priority tier's queue epoch when a pass leaves zero held jobs in it."""
        for tier in ("foreground", "background", *tuple(self._tier_queue_epochs)):
            if tier in held_tiers:
                self._tier_queue_epochs.setdefault(tier, uuid.uuid4().hex)
            else:
                self._tier_queue_epochs[tier] = uuid.uuid4().hex

    def _active_job_inputs(
        self, classes: Mapping[str, Mapping[str, Any]]
    ) -> list[dict[str, Any]] | None:
        try:
            with self.ledger.database.transaction() as connection:
                rows = connection.execute(
                    "SELECT j.id, j.class, j.owner, j.admitted_at, j.started_at, "
                    "j.unit_name, j.pid, j.claim_daemon, "
                    "j.demand_json, j.demand_source, j.priority, "
                    "sco.mem_current_bytes AS claim_observed_bytes, "
                    "sco.updated_at AS claim_observed_updated_at, "
                    "(SELECT sc.identity FROM shared_claim sc "
                    " WHERE sc.local_job_id = j.id AND sc.released = 0 "
                    " ORDER BY sc.generation DESC LIMIT 1) AS local_claim_identity "
                    "FROM job j "
                    "LEFT JOIN shared_claim_observed sco "
                    " ON sco.daemon_id = j.claim_daemon AND sco.claim_identity = j.id "
                    "WHERE j.state IN ('launching', 'running') AND j.slot_released_at IS NULL "
                    "ORDER BY j.created_at, j.rowid"
                ).fetchall()
        except Exception:
            LOGGER.warning("could not collect active jobs for decision recording", exc_info=True)
            return None
        sampled_memory = self.readings.current_job_memory()
        now = utc_now()
        active: list[dict[str, Any]] = []
        for row in rows:
            job_id = row["id"]
            job_class = row["class"]
            if row["claim_daemon"]:
                # Shared-claim holders are placeholder units; use live memory reported
                # by the owning isolated daemon via PUT /api/daemons/{id}/lease,
                # ignoring stale reports older than CLAIM_OBSERVED_MAX_AGE_SECONDS.
                memory_bytes = row["claim_observed_bytes"]
                updated_at = row["claim_observed_updated_at"]
                if memory_bytes is not None:
                    try:
                        age_s = (
                            (now - parse_timestamp(updated_at)).total_seconds()
                            if updated_at
                            else float("inf")
                        )
                    except (ValueError, TypeError):
                        age_s = float("inf")
                    if age_s > daemon_leases.CLAIM_OBSERVED_MAX_AGE_SECONDS:
                        memory_bytes = None
            else:
                memory_bytes = sampled_memory.get(job_id)
                if memory_bytes is None and row["pid"]:
                    memory_bytes = self._read_job_memory_bytes(row["pid"], row["unit_name"])
            shared_claim_identity = job_id if row["claim_daemon"] else row["local_claim_identity"]
            raw_demand = row["demand_json"]
            demand_value = json.loads(raw_demand) if isinstance(raw_demand, str) else None
            demand_source = row["demand_source"]
            if demand_value is None:
                demand_value = clamped_cold_start_demand(self.config, job_class)
                demand_source = demand_source or "default"
            priority_value = row["priority"] or str(
                classes.get(job_class, {}).get("priority", default_priority_for_class(job_class))
            )
            active.append(
                dict(
                    id=job_id,
                    job_class=job_class,
                    owner=row["owner"],
                    priority=priority_value,
                    admitted_at=row["admitted_at"],
                    started_at=row["started_at"],
                    memory_current_bytes=memory_bytes,
                    demand=demand_value,
                    demand_source=demand_source,
                    shared_claim_identity=shared_claim_identity,
                )
            )
        return active

    def _queue_inputs(
        self, queued, classes: Mapping[str, Mapping[str, Any]] | None = None
    ) -> list[dict[str, Any]]:
        stores = self._job_stores
        class_map = classes if classes is not None else self._class_inputs(self.config)
        items: list[dict[str, Any]] = []
        for position, job in enumerate(queued):
            demand_value = getattr(job, "demand", None)
            demand_source = getattr(job, "demand_source", None)
            if demand_value is None:
                demand_value = clamped_cold_start_demand(self.config, job.job_class)
                demand_source = demand_source or "default"
            entry = dict(
                id=job.id,
                owner=job.owner,
                job_class=job.job_class,
                position=position,
                priority=self._job_priority(job, class_map),
                created_at=job.created_at,
                demand=demand_value,
                demand_source=demand_source,
            )
            # With app entries, the stores each job is bound to; absent means every store.
            if stores.get(job.id) is not None:
                entry["stores"] = stores[job.id]
            items.append(entry)
        return items

    def _stores_by_job(self, queued) -> dict[str, dict[str, str | None] | None]:
        """The stores each queued job's work reaches: its deployment's recorded stores, else its
        fixture's. A job with neither checks every store."""
        config = self.config
        result = {}
        for job in queued:
            row = None
            if job.deployment_instance:
                try:
                    row = self.ledger.get_deployment(job.deployment_instance)
                except LedgerError:
                    row = None
            if row is None:
                with self.ledger.database.transaction() as connection:
                    row = connection.execute(
                        "SELECT postgres_store, qdrant_store FROM fixture WHERE job_id=?",
                        (job.id,),
                    ).fetchone()
            result[job.id] = (
                None
                if row is None
                else {
                    kind: infra.canonical_store(config, row, kind)
                    for kind in ("postgres", "qdrant")
                }
            )
        return result

    def _record_decision(self, kind, outcome, **values):
        # Recording is optional; no writer or serialization failure gates work.
        if not self._replay_inputs:
            return
        try:
            self.decisions.record(kind, self._replay_inputs | {"_context": values}, outcome)
        except Exception:
            LOGGER.warning("admission recording failed", exc_info=True)

    def _launch(self, job: Job) -> bool:
        env_path = self._env_path(job)
        try:
            argv = json.loads(job.argv)
        except (OSError, json.JSONDecodeError, TypeError) as error:
            self._finish_job(job.id, "failed", error=f"could not read job payload: {error}")
            env_path.unlink(missing_ok=True)
            return False

        if job.deployment_instance:
            deployment = self.ledger.get_deployment(job.deployment_instance)
            if deployment.unit_name == job.unit_name:
                from cobox.core.ownership import NotOwned, check_anchor

                try:
                    check_anchor(self.config, deployment, "start", ledger=self.ledger)
                    if not port_reservations.check_cached(self.ledger, self.config, deployment):
                        return False
                except (NotOwned, ValueError) as error:
                    self._finish_job(job.id, "failed", error=str(error))
                    env_path.unlink(missing_ok=True)
                    return False
        self.ledger.mark_job_launching(job.id, evidence=self._decision_evidence)
        from cobox.core.restart_test_hook import pause_point

        pause_point("job_launching_before_unit")
        exit_path = self._exit_path(job)
        daemon_path = os.environ.get("PATH")
        command = systemd_command(
            self.config,
            job.unit_name or "",
            Path(job.log_path or ""),
            [
                "/bin/sh",
                "-c",
                EXIT_WRAPPER,
                "cobox-job",
                str(exit_path),
                *argv,
            ],
            cwd=job.cwd,
            env_path=env_path,
            env={"PATH": daemon_path} if daemon_path else None,
            account_usage=True,
            deployment_uid=self.ledger.get_deployment(job.deployment_instance).uid
            if job.deployment_instance
            else None,
        )
        failure = None
        ambiguous_failure = False
        try:
            result = shell.run(command, timeout=20)
            if result.returncode:
                failure = result.stderr.strip() or result.stdout.strip() or "systemd-run failed"
                ambiguous_failure = _is_timeout_message(failure)
        except OSError as error:
            if _is_enoent(error):
                env_path.unlink(missing_ok=True)
                self._finish_job(job.id, "failed", error=SYSTEMD_MISSING_MESSAGE)
                return False
            failure = str(error)
            ambiguous_failure = True
        except subprocess.SubprocessError as error:
            failure = str(error)
            ambiguous_failure = True
        pause_point("job_unit_before_running")
        # An interrupted systemd-run client can leave an accepted unit behind. Inspect
        # the manager even when the client reports failure, before releasing its slot.
        try:
            status = self._unit_status(job.unit_name)
        except (OSError, subprocess.SubprocessError, JobError) as status_error:
            exit_code = self._exit_code_file(job)
            if exit_code is not None:
                self.ledger.mark_job_running(job.id)
                self._record_file_exit(job, exit_code)
                return True
            if (
                failure
                and not ambiguous_failure
                and not Path(str(exit_path) + ".started").exists()
                and (_is_enoent(status_error) or _is_no_systemd_user_bus(str(status_error)))
            ):
                env_path.unlink(missing_ok=True)
                self._finish_job(
                    job.id,
                    "failed",
                    error=f"systemd-run failed: {failure}; next: cobox doctor",
                )
                return False
            # Retain the launching reservation whenever unit acceptance is uncertain
            # (systemd-run succeeded, timed out, or systemctl failed transiently);
            # the next tick resolves it once systemd answers.
            LOGGER.warning(
                "could not confirm systemd unit %s after launch attempt: %s",
                job.unit_name,
                status_error,
            )
            return True
        exit_code = self._exit_code_file(job)
        if status or exit_code is not None:
            self.ledger.mark_job_running(job.id)
            if exit_code is not None:
                self._record_file_exit(job, exit_code)
            elif status:
                pid = int(status.get("MainPID", "0") or 0) or None
                self.ledger.update_job_pid(job.id, pid)
            return True
        if failure:
            if Path(str(exit_path) + ".started").exists():
                return True
            env_path.unlink(missing_ok=True)
            self._finish_job(
                job.id,
                "failed",
                error=f"systemd-run failed: {failure}; next: cobox doctor",
            )
            return False
        # Retain the reservation if acceptance is uncertain; the next tick resolves it.
        return True

    def _provider_allows_launch(self, job: Job) -> bool:
        instance = job.deployment_instance
        if instance is None:
            return True
        now = time.monotonic()
        try:
            deployment = self.ledger.get_deployment(instance)
        except LedgerError:
            return True
        except Exception as error:
            self.ledger.append_event_if_changed(
                "provider.check.error",
                instance,
                f"provider check could not run: {type(error).__name__}: {error}",
            )
            self.ledger.set_job_hold(
                job.id,
                [
                    dict(
                        ceiling="provider",
                        resource=instance,
                        current=max(0, self._hold_elapsed(job.id)),
                        threshold=None,
                        comparison="transient",
                        provider_reason=str(error),
                        message=f"provider check unavailable: {error}",
                    )
                ],
                evidence=self._decision_evidence,
            )
            return False
        if deployment.state != "ready":
            return True
        # A recorded supervisor must start even if a caller used a paid job class.
        if deployment.unit_name and job.unit_name == deployment.unit_name:
            return True
        cache_key = (instance, deployment.created_at)
        cached = self._provider_results.get(cache_key)
        if cached is not None and now < cached[1]:
            result, _, reason = cached
        else:
            try:
                result, payload = self.hooks.provider_check(deployment)
                self.ledger.clear_event_dedup(instance, kinds=("provider.check.error",))
            except Exception as error:
                self.ledger.append_event_if_changed(
                    "provider.check.error",
                    instance,
                    f"provider check could not run: {type(error).__name__}: {error}",
                )
                result, payload = "transient", {"reason": str(error), "routes": []}
            reason = self.hooks.provider_failure_reason(result, payload)
            if result in {"ok", "transient", "unavailable"}:
                duration = (
                    PROVIDER_RECHECK_SECONDS if result == "transient" else PROVIDER_OK_SECONDS
                )
                self._provider_results[cache_key] = (result, now + duration, reason)
            else:
                self._provider_results.pop(cache_key, None)
        if result == "transient":
            elapsed = max(0, self._hold_elapsed(job.id))
            self.ledger.set_job_hold(
                job.id,
                [
                    dict(
                        ceiling="provider",
                        resource=instance,
                        current=elapsed,
                        threshold=None,
                        configured_threshold=None,
                        comparison="transient",
                        provider_reason=reason,
                        message=f"provider held for {int(elapsed)}s: {reason}",
                    )
                ],
                evidence=self._decision_evidence,
            )
            return False
        if result == "permanent":
            self._finish_job(job.id, "failed", error=reason)
            self._env_path(job).unlink(missing_ok=True)
            self._clear_hold(job.id)
            return False
        return True

    port_reconcile_in_background = False

    def tick(self) -> None:
        self.renew_daemon_lease()
        if not self.port_reconcile_in_background:
            port_reservations.reconcile(self.ledger, self.config)
        # Only the reconciler does claim I/O. Never hold admission's lock on it.
        try:
            self._tick()
        finally:
            if self._shared is not None:
                self._shared.reconcile()

    def _last_started_owner(self) -> str | None:
        with self.ledger.database.transaction() as connection:
            row = connection.execute(
                "SELECT owner FROM job WHERE started_at IS NOT NULL "
                "ORDER BY started_at DESC, rowid DESC LIMIT 1"
            ).fetchone()
        return row[0] if row else None

    def _apply_pressure_relief(
        self,
        outcome: Mapping[str, Any],
        jobs_by_id: Mapping[str, Job],
        waiting_on_relief: set[str],
        snapshot: MachineSnapshot,
    ) -> None:
        """Relieve reactive ceiling holds first, else foreground RAM/store queue-head holds."""
        reactive_held_jobs = [
            jobs_by_id[job_id]
            for job_id, job_holds in outcome["holds"].items()
            if job_id not in waiting_on_relief
            and any(hold["ceiling"] in RELIEVED_CEILINGS for hold in job_holds)
        ]
        if reactive_held_jobs:
            seen_holds: list[dict[str, Any]] = []
            for job in reactive_held_jobs:
                for hold in outcome["holds"][job.id]:
                    if hold not in seen_holds:
                        seen_holds.append(hold)
            self._relieve_pressure(reactive_held_jobs, seen_holds, snapshot)
            return
        fg_head_id = outcome["queue_heads"].get("foreground")
        if not fg_head_id or fg_head_id in waiting_on_relief:
            return
        fg_demand_holds = [
            hold
            for hold in outcome["holds"].get(fg_head_id, [])
            if hold["ceiling"] == "demand.ram" or str(hold["ceiling"]).startswith("demand.store.")
        ]
        if fg_demand_holds:
            self._relieve_pressure([jobs_by_id[fg_head_id]], fg_demand_holds, snapshot)

    def _launch_admitted(
        self,
        outcome: Mapping[str, Any],
        jobs_by_id: Mapping[str, Job],
        waiting_on_relief: set[str],
        measured: Mapping[str, Any],
        running: dict[str, int],
    ) -> set[str]:
        launched_ids: set[str] = set()
        for job_id in outcome["admitted"]:
            if job_id in waiting_on_relief:
                continue
            selected = jobs_by_id[job_id]
            self._decision_evidence = dict(measured) | {"running": dict(running)}
            if self._provider_allows_launch(selected):
                if selected.held_reason:
                    self.ledger.set_job_hold(selected.id, [], evidence=measured)
                if self._shared is not None:
                    try:
                        admitted = self._shared.allows_launch(
                            selected, evidence=self._decision_evidence
                        )
                    except SharedAdmissionError as error:
                        self._finish_job(selected.id, "failed", error=str(error))
                        self._env_path(selected).unlink(missing_ok=True)
                        self._clear_hold(selected.id)
                        continue
                    if not admitted:
                        running[selected.job_class] = running.get(selected.job_class, 0) + 1
                        continue
                launched = self._launch(selected)
                self._clear_hold(selected.id)
                if launched:
                    running[selected.job_class] = running.get(selected.job_class, 0) + 1
                    launched_ids.add(selected.id)
                elif self._shared is not None and selected.id in self._shared.jobs:
                    running[selected.job_class] = running.get(selected.job_class, 0) + 1
            elif self._shared is not None and selected.id in self._shared.jobs:
                running[selected.job_class] = running.get(selected.job_class, 0) + 1
        return launched_ids

    def _tick(self) -> None:
        with self._lock:
            self._tick_finished_ids.clear()
            config = self._refresh_config()
            if not self._recovered:
                self.recover_running_jobs()
            self._recover_launching_jobs()
            self._poll_running_jobs()
            self.hooks.reconcile(config)
            self.ledger.release_ready_deployment_slots()
            if self._shared is not None:
                for job_id, error in self._shared.failures().items():
                    self._finish_job(job_id, "failed", error=error, expected_state="queued")
            snapshot = self._admission_snapshot()
            queued = self.ledger.list_jobs("queued")
            for job_class in config.classes.names():
                if not any(job.job_class == job_class for job in queued):
                    self._queue_epochs[job_class] = uuid.uuid4().hex
                else:
                    self._queue_epochs.setdefault(job_class, uuid.uuid4().hex)
            if not queued:
                self._rotate_tier_epochs(set())
                self._queue_heads.clear()
                return
            if not _qdrant_available(snapshot):
                now = time.monotonic()
                if self._qdrant_warning_at is None or now - self._qdrant_warning_at >= 5 * 60:
                    self.ledger.append_event(
                        "admission.qdrant_measurement_unavailable",
                        "qdrant",
                        json.dumps(
                            dict(
                                warning="Qdrant ceiling skipped: memory measurement unavailable",
                                snapshot=snapshot.as_dict(),
                                ceilings=config.ceilings.as_dict(),
                            )
                        ),
                    )
                    self._qdrant_warning_at = now
            if not _qdrant_pressure_available(snapshot):
                now = time.monotonic()
                if (
                    self._qdrant_pressure_warning_at is None
                    or now - self._qdrant_pressure_warning_at >= 5 * 60
                ):
                    self.ledger.append_event(
                        "admission.qdrant_pressure_measurement_unavailable",
                        "qdrant",
                        json.dumps(
                            dict(
                                warning="Qdrant pressure ceiling skipped: probe unavailable",
                                snapshot=snapshot.as_dict(),
                                ceilings=config.ceilings.as_dict(),
                            )
                        ),
                    )
                    self._qdrant_pressure_warning_at = now
            classes = self._class_inputs(config)
            compat_slots = config.classes.compatibility_slots()
            readings = self.readings.current()
            running = self.ledger.running_job_counts(classes)
            measured = {
                "snapshot": snapshot.as_dict(),
                "ceilings": config.ceilings.as_dict(),
                "slots": compat_slots,
                "classes": classes,
                "running": running,
                "readings": readings,
            }
            measured["decision_tick"] = uuid.uuid4().hex
            self._decision_evidence = measured
            self._job_stores = self._stores_by_job(queued) if config.apps else {}
            initial_queued = list(queued)
            jobs_by_id = {job.id: job for job in queued}
            clock = timestamp()
            _, usable_ram, _, _ = box_usable_capacity(config)
            previous_queue_heads = {
                tier: jid for tier, jid in self._queue_heads.items() if jid in jobs_by_id
            }
            queued_inputs = self._queue_inputs(queued, classes)
            active_jobs: list[dict[str, Any]] | None = None
            active_jobs_failed = False
            try:
                active_jobs = self._active_job_inputs(classes)
                if active_jobs is None:
                    active_jobs_failed = True
            except Exception:
                LOGGER.warning("could not collect active jobs for admission", exc_info=True)
                active_jobs = None
                active_jobs_failed = True
            active_claim_fn = getattr(self._shared, "active_claim_jobs", None)
            if not callable(active_claim_fn):
                active_claim_fn = getattr(self._shared, "running_claim_jobs", None)
            running_shared_jobs = (
                sorted(active_claim_fn() & set(jobs_by_id)) if callable(active_claim_fn) else []
            )
            last_owner = self._last_started_owner()
            try:
                for tier in (
                    "foreground",
                    "background",
                    *{item["priority"] for item in queued_inputs},
                ):
                    self._tier_queue_epochs.setdefault(tier, uuid.uuid4().hex)
                replay_extra: dict[str, Any] = dict(
                    queued=queued_inputs,
                    active_jobs=active_jobs,
                    pressure=extract_box_pressure(readings),
                    classes=classes,
                    clock=clock,
                    queue_epochs=dict(self._queue_epochs),
                    tier_queue_epochs=dict(self._tier_queue_epochs),
                    previous_queue_heads=previous_queue_heads,
                    box_usable_ram_bytes=usable_ram,
                    last_owner=last_owner,
                )
                if running_shared_jobs:
                    replay_extra["running_shared_jobs"] = running_shared_jobs
                if active_jobs_failed:
                    replay_extra["active_jobs_unavailable"] = "query_failed"
                self._replay_inputs = measured | replay_extra
            except Exception:
                LOGGER.warning("could not build admission recording inputs", exc_info=True)
                self._replay_inputs = {}

            outcome = admit_queue(
                snapshot,
                config.ceilings,
                classes=classes,
                queued=queued_inputs,
                active_jobs=active_jobs,
                clock=clock,
                previous_queue_heads=previous_queue_heads,
                box_usable_ram_bytes=usable_ram,
                running_shared_jobs=running_shared_jobs,
                last_owner=last_owner,
            )
            self._record_decision("admission", outcome, queued=queued_inputs)
            self._queue_heads = dict(outcome["queue_heads"])
            for warning in outcome["warnings"]:
                LOGGER.warning("admission warning: %s", warning["message"])
                self.ledger.append_event_if_changed(
                    f"admission.{warning['code']}",
                    warning["job_id"],
                    json.dumps(warning, sort_keys=True),
                )

            ready = self._pressure_snapshot_ready(snapshot)
            if ready is True:
                waiting_on_relief: set[str] = set()
            elif ready is False:
                waiting_on_relief = set(jobs_by_id)
            else:
                waiting_on_relief = {
                    job.id for job in queued if _touches(self._job_stores.get(job.id), ready)
                }

            # Apply holds for all jobs held by reactive ceilings, disabled classes, or demand.
            for job_id, job_holds in outcome["holds"].items():
                self.ledger.set_job_hold(job_id, job_holds, evidence=measured)

            # Clear stale holds on jobs that passed admission but await pressure relief settling.
            for job_id in outcome["admitted"]:
                if job_id in waiting_on_relief and jobs_by_id[job_id].held_reason:
                    self.ledger.set_job_hold(job_id, [], evidence=measured)

            self._apply_pressure_relief(outcome, jobs_by_id, waiting_on_relief, snapshot)
            launched_ids = self._launch_admitted(
                outcome, jobs_by_id, waiting_on_relief, measured, running
            )

            resolved_ids = launched_ids | self._tick_finished_ids
            self._rotate_tier_epochs(
                {
                    self._job_priority(job, classes)
                    for job in initial_queued
                    if job.id not in resolved_ids
                }
            )

    def _collect_claim_observed(self) -> dict[str, dict[str, Any]]:
        """Sample live cgroup memory for this isolated daemon's active shared claims."""
        if self._shared is None:
            return {}
        daemon_id = self._shared.daemon_id
        with self.ledger.database.transaction() as connection:
            rows = connection.execute(
                "SELECT sc.identity, j.id AS local_job_id, j.pid, j.unit_name "
                "FROM shared_claim sc "
                "JOIN job j ON j.id = sc.local_job_id "
                "WHERE sc.daemon_id = ? AND sc.released = 0 "
                "AND j.state IN ('launching', 'running') AND j.slot_released_at IS NULL",
                (daemon_id,),
            ).fetchall()
        if not rows:
            return {}
        sampled_memory = self.readings.current_job_memory()
        sampled_at = self.readings.current().get("observed_at")
        now_ts = timestamp()
        observed: dict[str, dict[str, Any]] = {}
        for row in rows:
            local_job_id = row["local_job_id"]
            memory_bytes = sampled_memory.get(local_job_id)
            reading_at = sampled_at or now_ts
            if memory_bytes is None and row["pid"]:
                memory_bytes = self._read_job_memory_bytes(row["pid"], row["unit_name"])
                reading_at = now_ts
            if memory_bytes is not None:
                observed[row["identity"]] = {
                    "mem_current_bytes": int(memory_bytes),
                    "observed_at": reading_at,
                }
        return observed

    def renew_daemon_lease(self) -> None:
        if self._shared is not None:
            try:
                protected = self._refresh_config().protected
            except Exception:  # noqa: BLE001 - renewal must never fail startup or admission
                LOGGER.warning("could not refresh daemon lease configuration", exc_info=True)
                return
            self._shared.renew_lease(
                protected=protected,
                claim_observed=self._collect_claim_observed,
            )

    def close_shared_admission(self) -> None:
        if self._shared is not None:
            self._shared.release_finished(shutdown=True)

    def cancel(self, job_id: str, *, requester: str | None = None) -> Job:
        try:
            with self._lock:
                return self._cancel(job_id, requester if requester is not None else default_owner())
        finally:
            if self._shared is not None:
                self._shared.reconcile()

    def _stop_job_unit(self, job: Job, reason: str | None) -> None:
        """Stop a job's owned unit, recording ``reason`` after the ownership check passes.

        Callers close the record with ``job.stop_failed`` only once they see the unit
        still running after a failed stop, so the job's real exit stands. A timed-out
        stop may still finish, so its record stays.
        """
        deployment = (
            self.ledger.get_deployment(job.deployment_instance) if job.deployment_instance else None
        )
        stop_unit(
            job.unit_name or "",
            config=self.config,
            ledger=self.ledger,
            deployment=deployment if deployment and deployment.uid else None,
            before_stop=(lambda: self.ledger.record_job_stop(job.id, reason)) if reason else None,
        )

    def _resume_stop(self, job: Job, reason: str) -> None:
        serving_deployment = (
            self._serving_supervisor_deployment(job) if reason == CANCELLED_BY_REQUEST else None
        )
        try:
            self._stop_job_unit(job, None)
        except (RuntimeError, OSError, subprocess.SubprocessError) as error:
            LOGGER.warning("could not finish stopping job %s: %s", job.id, error)
            try:
                status = self._unit_status(job.unit_name)
            except (JobError, OSError, subprocess.SubprocessError):
                status = None
            if not isinstance(error, subprocess.TimeoutExpired) and (
                status and status.get("ActiveState") in RUNNING_UNIT_STATES
            ):
                self.ledger.record_job_stop_failed(job.id, str(error))
            return
        self._env_path(job).unlink(missing_ok=True)
        self._finish_job(job.id, "cancelled", error=reason)
        if serving_deployment is not None:
            self.ledger.record_supervisor_loss(
                serving_deployment.instance,
                uid=serving_deployment.uid,
                unit_name=job.unit_name,
            )

    def _serving_supervisor_deployment(self, job: Job):
        if job.state != "running" or not (job.detach and job.deployment_instance and job.unit_name):
            return None
        deployment = self.ledger.get_deployment(job.deployment_instance)
        if deployment.unit_name != job.unit_name or not deployment.ready_at:
            return None
        return deployment

    def _check_supervisor_cancel(self, job: Job, requester: str):
        deployment = self._serving_supervisor_deployment(job)
        if deployment is None:
            return None

        next_command = f"cobox show {shlex.quote(deployment.instance)}"
        config = self._refresh_config()
        if deployment.protected or deployment.instance in self.ledger.protected_instances(
            config.protected
        ):
            raise JobError(
                f"deployment {deployment.instance} is protected and belongs to {deployment.owner}; "
                f"cannot cancel its serving supervisor; next: {next_command}"
            )
        if requester != deployment.owner:
            raise JobError(
                f"only deployment owner {deployment.owner} may cancel the supervisor for "
                f"{deployment.instance}; next: {next_command}"
            )
        holders = [
            f"lease {lease['id']} held by {lease['owner']}"
            for lease in self.ledger.list_leases()
            if lease["deployment_instance"] == deployment.instance
            and lease["status"] == "active"
            and lease["owner"] != requester
        ]
        holders.extend(
            f"{other.state} job {other.id} held by {other.owner}"
            for other in self.ledger.list_jobs()
            if other.deployment_instance == deployment.instance
            and other.id != job.id
            and other.state in {"queued", "launching", "running"}
        )
        if holders:
            raise JobError(
                f"deployment {deployment.instance} held by {', '.join(holders)}; "
                f"next: {next_command}"
            )
        return deployment

    def _cancel(self, job_id: str, requester: str | None = None) -> Job:
        with self._lock:
            job = self.ledger.get_job(job_id)
            serving_deployment = None
            if requester is not None:
                serving_deployment = self._check_supervisor_cancel(job, requester)
                self.ledger.append_event(
                    "job.cancel_requested", job.id, json.dumps({"requester": requester})
                )
            if job.state in TERMINAL_STATES:
                return self._finish_job(job.id, job.state)
            if job.state == "launching":
                self._recover_launching_jobs()
                job = self.ledger.get_job(job_id)
            if job.state == "running":
                self._poll_running_jobs()
                job = self.ledger.get_job(job_id)
                if job.state in TERMINAL_STATES:
                    return job
                try:
                    self._stop_job_unit(job, CANCELLED_BY_REQUEST)
                except subprocess.TimeoutExpired as error:
                    raise JobError(f"timed out stopping job {job_id}; check its status") from error
                except (RuntimeError, OSError) as error:
                    from cobox.core.ownership import NotOwned

                    if isinstance(error, NotOwned):
                        raise
                    self._poll_running_jobs()
                    job = self.ledger.get_job(job_id)
                    if job.state in TERMINAL_STATES:
                        return job
                    # The unit is still running, so this stop never happened.
                    self.ledger.record_job_stop_failed(job_id, str(error))
                    raise JobError(str(error)) from error
            self._env_path(job).unlink(missing_ok=True)
            self._clear_hold(job_id)
            finished = self._finish_job(job_id, "cancelled", error=CANCELLED_BY_REQUEST)
            if serving_deployment is not None:
                self.ledger.record_supervisor_loss(
                    serving_deployment.instance,
                    uid=serving_deployment.uid,
                    unit_name=job.unit_name,
                )
            return finished

    def read_log(self, job_id: str, *, tail: int = DEFAULT_LOG_TAIL) -> str:
        job = self.ledger.get_job(job_id)
        if not job.log_path:
            return ""
        return logs.read(Path(job.log_path), limit=self.config.recording.log_max_bytes, tail=tail)

    def read_log_since(self, job_id: str, *, since: int) -> tuple[str, int, bool]:
        job = self.ledger.get_job(job_id)
        if not job.log_path:
            return "", since, False
        return logs.read_since(
            Path(job.log_path),
            limit=self.config.recording.log_max_bytes,
            since=since,
            finished=job.state in TERMINAL_STATES,
        )

    def status(self) -> dict[str, Any]:
        deployments = self.hooks.list_deployments()
        with self._lock:
            config = self._refresh_config()
            snapshot = self._admission_snapshot()
            classes = self._class_inputs(config)
            compat_slots = config.classes.compatibility_slots()
            queued = self.ledger.list_jobs("queued")
            slot_holding = self.ledger.running_job_counts(classes)
            clock = timestamp()
            try:
                active_jobs = self._active_job_inputs(classes) or []
            except Exception:
                active_jobs = []
            _, usable_ram, _, _ = box_usable_capacity(config)
            res_state = compute_reservations_and_headroom(
                snapshot,
                config.ceilings,
                active_jobs,
                clock,
                box_usable_ram_bytes=usable_ram,
            )
            queued_ids = {job.id for job in queued}
            queue_heads = {
                tier: jid for tier, jid in self._queue_heads.items() if jid in queued_ids
            }
            held_reason = ceiling_hold_reason(snapshot, config.ceilings) if queued else None
            if held_reason is None and queued:
                held_reason = next((job.held_reason for job in queued if job.held_reason), None)
            result = snapshot.as_dict()
            result.update(
                {
                    "daemon_id": config.require_daemon_id(),
                    "jobs_running": slot_holding,
                    "jobs_slot_holding": slot_holding,
                    "jobs_serving": self.ledger.serving_job_counts(classes),
                    "jobs_queued": len(queued),
                    "classes": classes,
                    "slots": compat_slots,
                    "ceilings": config.ceilings.as_dict(),
                    "reservations": {
                        "active_jobs": res_state["active_details"],
                        "active_count": res_state["active_count"],
                        "unmaterialized_ram_bytes": res_state["unmaterialized_ram_bytes"],
                        "unmaterialized_cpu_cores": round(res_state["unmaterialized_cpu_cores"], 3),
                        "store_connections": res_state["store_connections"],
                        "queue_heads": queue_heads,
                    },
                    "headroom": {
                        "usable_ram_bytes": res_state["usable_ram_bytes"],
                        "available_ram_headroom_bytes": res_state["available_ram_headroom_bytes"],
                        "effective_ram_bytes": res_state["effective_ram_bytes"],
                        "usable_cpu_cores": res_state["usable_cpu_cores"],
                        "available_cpu_headroom_cores": (
                            round(res_state["available_cpu_headroom_cores"], 3)
                            if res_state["available_cpu_headroom_cores"] is not None
                            else None
                        ),
                        "effective_cpu_cores": (
                            round(res_state["effective_cpu_cores"], 3)
                            if res_state["effective_cpu_cores"] is not None
                            else None
                        ),
                        "active_unmaterialized_ram_bytes": res_state["unmaterialized_ram_bytes"],
                        "active_unmaterialized_cpu_cores": round(
                            res_state["unmaterialized_cpu_cores"], 3
                        ),
                        "active_booked_ram_bytes": res_state["booked_ram_bytes"],
                        "active_booked_cpu_cores": round(res_state["booked_cpu_cores"], 3),
                    },
                    "held_reason": held_reason,
                    # Compatibility response field for existing clients; apps own proxy teardown.
                    "orphaned_tilt_proxies": [],
                    "deployments": deployments,
                }
            )
            return result
