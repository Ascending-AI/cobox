"""Pure admission rules. All observations and ordering arrive as inputs."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass, fields
from types import SimpleNamespace
from typing import Any, Protocol

# Starting constants for demand-based admission (ADR 0028 §2 & §3).
# Calibrated from ledger evidence rather than fixed architecture.
TAU_LOAD1_SECONDS = 60.0
UNATTRIBUTABLE_RAM_FALLBACK_SECONDS = 600.0
AGING_THRESHOLD_SECONDS = 600.0
PRIORITY_RANK = {"foreground": 0, "background": 1}
_E = 2.718281828459045
_MONTH_DAYS = (0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)
_COLD_START_PRIORS: dict[str, tuple[float, float]] = {
    "build": (0.125, 0.25),
    "ingest": (0.125, 0.20),
    "eval": (0.0625, 0.125),
    "other": (0.0625, 0.125),
}
_DEFAULT_COLD_START_PRIOR = (0.0625, 0.125)
_MIN_RAM_BYTES = 64 * 1024 * 1024
_MIN_CPU_CORES = 0.1
_FALLBACK_HOST_RAM_BYTES = 8 * 1024**3
_DEMAND_NEXT = "next: run `cobox status` or resubmit with `--demand`"


class Ceilings(Protocol):
    load1_max: float
    mem_available_min_gib: float
    pg_backends_max_fraction: float
    qdrant_memory_max_fraction: float
    qdrant_memory_pressure_max_percent: float
    qdrant_memory_pressure_window_seconds: float


@dataclass(frozen=True, slots=True)
class PressureReading:
    pod_uid: str
    cgroup: str
    observed_at: str
    some_avg10: float
    some_avg60: float
    max_events: int
    high_events: int
    max_events_per_second: float | None = None
    high_events_per_second: float | None = None
    interval_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class StoreReading:
    """One named store's readings (ADR 0023): a PostgreSQL server's connections, or a Qdrant's
    memory and pressure. None is unavailable."""

    name: str
    kind: str
    observed_at: str | None = None
    pg_client_backends: int | None = None
    pg_max_connections: int | None = None
    qdrant_resident_bytes: int | None = None
    qdrant_allocated_bytes: int | None = None
    qdrant_memory_limit_bytes: int | None = None
    qdrant_memory_pressure: PressureReading | None = None
    qdrant_pressure_sustained_seconds: float = 0.0


@dataclass(frozen=True, slots=True)
class MachineSnapshot:
    load1: float | None
    cores: int
    mem_available_bytes: int | None
    pg_client_backends: int | None
    pg_max_connections: int | None
    observed_at: str | None = None
    pg_observed_at: str | None = None
    qdrant_resident_bytes: int | None = None
    qdrant_allocated_bytes: int | None = None
    qdrant_memory_limit_bytes: int | None = None
    qdrant_observed_at: str | None = None
    qdrant_memory_pressure: PressureReading | None = None
    qdrant_pressure_sustained_seconds: float = 0.0
    # With app entries, each named store's readings; the PostgreSQL and Qdrant fields above
    # then stay unset. None is the single-store form, which those fields describe.
    stores: tuple[StoreReading, ...] | None = None

    def as_dict(self) -> dict[str, Any]:
        values = asdict(self)
        if self.stores is None:
            del values["stores"]
        else:
            values["stores"] = [asdict(reading) for reading in self.stores]
        return values


STORE_CEILINGS = {
    "pg_backends_max_fraction": "postgres",
    "qdrant_memory_max_fraction": "qdrant",
    "qdrant_memory_pressure_max_percent": "qdrant",
}


def applies(hold: Mapping[str, Any], stores: Mapping[str, str | None] | None) -> bool:
    """Whether a hold holds a job bound to these stores."""
    store = hold.get("store")
    if store is None or stores is None:
        return True
    ceiling = str(hold.get("ceiling", ""))
    kind = "postgres" if ceiling.startswith("demand.store.") else STORE_CEILINGS.get(ceiling, "")
    return stores.get(kind) == store


def qdrant_available(snapshot: MachineSnapshot) -> bool:
    return bool(
        snapshot.qdrant_memory_limit_bytes
        and snapshot.qdrant_memory_limit_bytes > 0
        and (
            snapshot.qdrant_resident_bytes is not None
            or snapshot.qdrant_allocated_bytes is not None
        )
    )


def qdrant_pressure_available(snapshot: MachineSnapshot) -> bool:
    return snapshot.qdrant_memory_pressure is not None


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and value == value
        and abs(value) != float("inf")
    )


def _exp(value: float) -> float:
    """Pure-Python exp() using only builtins so replay workers need no extra imports."""
    if value < -700.0:
        return 0.0
    return float("inf") if value > 700.0 else _E**value


def _days_from_civil(year: int, month: int, day: int) -> int:
    """Days since 1970-01-01 (Howard Hinnant's proleptic Gregorian algorithm)."""
    y = year - (1 if month <= 2 else 0)
    era = y // 400 if y >= 0 else (y - 399) // 400
    yoe = y - era * 400
    doy = (153 * (month + (-3 if month > 2 else 9)) + 2) // 5 + day - 1
    return era * 146097 + yoe * 365 + yoe // 4 - yoe // 100 + doy - 719468


def _ascii_uint(value: str) -> int | None:
    return int(value) if value and all("0" <= ch <= "9" for ch in value) else None


def _parse_epoch_seconds(stamp: Any) -> float | None:
    """Parse an ISO-8601 UTC/offset timestamp to epoch seconds without importing datetime."""
    if not isinstance(stamp, str):
        return None
    t = stamp.strip()
    if (
        len(t) < 19
        or (t[4], t[7], t[13], t[16]) != ("-", "-", ":", ":")
        or t[10] not in {"T", "t", " "}
    ):
        return None
    parts = [
        _ascii_uint(t[a:b]) for a, b in ((0, 4), (5, 7), (8, 10), (11, 13), (14, 16), (17, 19))
    ]
    if any(p is None for p in parts):
        return None
    year, month, day, hour, minute, second = (int(p) for p in parts)  # type: ignore[arg-type]
    if not (1 <= month <= 12 and 0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        return None
    leap = (year % 4 == 0 and year % 100 != 0) or (year % 400 == 0)
    if not (1 <= day <= (29 if month == 2 and leap else _MONTH_DAYS[month])):
        return None
    rest, frac = t[19:], 0.0
    if rest.startswith("."):
        idx = 1
        while idx < len(rest) and "0" <= rest[idx] <= "9":
            idx += 1
        if idx == 1:
            return None
        frac, rest = float("0." + rest[1:idx]), rest[idx:]
    tz_offset = 0
    if rest not in {"", "Z", "z"}:
        if len(rest) not in {5, 6} or rest[0] not in {"+", "-"}:
            return None
        body = rest[1:]
        tz_parts = (
            body.split(":", 1) if ":" in body else ([body[:2], body[2:]] if len(body) == 4 else [])
        )
        if len(tz_parts) != 2 or any(len(p) != 2 for p in tz_parts):
            return None
        tz_h, tz_m = _ascii_uint(tz_parts[0]), _ascii_uint(tz_parts[1])
        if tz_h is None or tz_m is None or not (0 <= tz_h <= 23 and 0 <= tz_m <= 59):
            return None
        tz_offset = (1 if rest[0] == "+" else -1) * (tz_h * 3600 + tz_m * 60)
    return (
        float(
            _days_from_civil(year, month, day) * 86400
            + hour * 3600
            + minute * 60
            + second
            - tz_offset
        )
        + frac
    )


def _fmt_bytes(value: int) -> str:
    sign, mag = ("-" if value < 0 else ""), abs(value)
    if mag >= 1024**3:
        return f"{sign}{mag / (1024**3):.2f} GiB"
    return f"{sign}{mag / (1024**2):.1f} MiB" if mag >= 1024**2 else f"{sign}{mag} B"


def _fmt_cores(value: float) -> str:
    r = round(float(value), 2)
    return f"{int(r)}" if r == int(r) else f"{r:.2f}".rstrip("0").rstrip(".")


def _fmt_conns(value: float) -> str:
    return f"{round(float(value), 1):g}"


def ceiling_holds(snapshot: MachineSnapshot, ceilings: Ceilings) -> list[dict[str, Any]]:
    holds = []

    def hold(ceiling, current, threshold, comparison, message, resource=None, store=None):
        entry = dict(
            ceiling=ceiling,
            current=current,
            threshold=threshold,
            comparison=comparison,
            message=message,
            resource=resource,
            configured_threshold=getattr(ceilings, ceiling),
        )
        if store is not None:
            entry["store"] = store
        holds.append(entry)

    if snapshot.load1 is None:
        hold("load1_max", None, ceilings.load1_max, ">", "one-minute load is unavailable")
    elif snapshot.load1 > ceilings.load1_max:
        hold(
            "load1_max",
            snapshot.load1,
            ceilings.load1_max,
            ">",
            f"load1 {snapshot.load1:.2f} exceeds {ceilings.load1_max:g}",
        )

    minimum_memory = int(ceilings.mem_available_min_gib * 1024**3)
    if snapshot.mem_available_bytes is None:
        hold("mem_available_min_gib", None, minimum_memory, "<", "available memory is unavailable")
    elif snapshot.mem_available_bytes < minimum_memory:
        hold(
            "mem_available_min_gib",
            snapshot.mem_available_bytes,
            minimum_memory,
            "<",
            f"available memory {snapshot.mem_available_bytes / 1024**3:.1f} GiB is below "
            f"{ceilings.mem_available_min_gib:g} GiB",
        )

    def postgres(reading, store=None):
        prefix = f"Postgres store {store}: " if store is not None else ""
        if reading.pg_client_backends is None or reading.pg_max_connections is None:
            hold(
                "pg_backends_max_fraction",
                reading.pg_client_backends,
                None,
                ">=",
                f"{prefix}Postgres connection counts are unavailable",
                store=store,
            )
        else:
            maximum = reading.pg_max_connections * ceilings.pg_backends_max_fraction
            if reading.pg_client_backends >= maximum:
                hold(
                    "pg_backends_max_fraction",
                    reading.pg_client_backends,
                    maximum,
                    ">=",
                    f"{prefix}Postgres client backends {reading.pg_client_backends} reached "
                    f"{ceilings.pg_backends_max_fraction:g} of {reading.pg_max_connections}",
                    store=store,
                )

    def qdrant(reading, store=None):
        prefix = f"Qdrant store {store}: " if store is not None else ""
        readings = [
            v
            for v in (reading.qdrant_resident_bytes, reading.qdrant_allocated_bytes)
            if v is not None
        ]
        current = max(readings) if readings else None
        limit = reading.qdrant_memory_limit_bytes
        maximum = limit * ceilings.qdrant_memory_max_fraction if limit else None
        if current is not None and maximum is not None and current >= maximum:
            hold(
                "qdrant_memory_max_fraction",
                current,
                maximum,
                ">=",
                f"{prefix}Qdrant allocator memory {current} bytes reached "
                f"{ceilings.qdrant_memory_max_fraction:g} of pod limit {limit} bytes",
                resource="qdrant",
                store=store,
            )
        pressure = reading.qdrant_memory_pressure
        if (
            pressure is not None
            and pressure.some_avg10 > ceilings.qdrant_memory_pressure_max_percent
            and reading.qdrant_pressure_sustained_seconds
            >= ceilings.qdrant_memory_pressure_window_seconds
        ):
            hold(
                "qdrant_memory_pressure_max_percent",
                pressure.some_avg10,
                ceilings.qdrant_memory_pressure_max_percent,
                ">",
                f"{prefix}Qdrant memory pressure some avg10 {pressure.some_avg10:g}% exceeds "
                f"{ceilings.qdrant_memory_pressure_max_percent:g}% for "
                f"{reading.qdrant_pressure_sustained_seconds:.1f}s",
                resource="qdrant",
                store=store,
            )
            holds[-1].update(
                pressure=asdict(pressure),
                sustained_seconds=reading.qdrant_pressure_sustained_seconds,
                window_seconds=ceilings.qdrant_memory_pressure_window_seconds,
            )

    if snapshot.stores is None:
        postgres(snapshot)
        qdrant(snapshot)
        return holds
    for reading in sorted(snapshot.stores, key=lambda item: (item.kind, item.name)):
        (postgres if reading.kind == "postgres" else qdrant)(reading, reading.name)
    return holds


def slot_holds(
    job_class: str, running: Mapping[str, int], slots: Mapping[str, int]
) -> list[dict[str, Any]]:
    """Legacy slot hold helper retained for historical replay compatibility."""
    limit, current = slots.get(job_class), running.get(job_class, 0)
    if limit is None or current < limit:
        return []
    return [
        dict(
            ceiling=f"slots.{job_class}",
            current=current,
            threshold=limit,
            comparison=">=",
            message=(
                f"all {limit} {job_class} slots are in use"
                if limit
                else f"{job_class} has no slots"
            ),
            resource=job_class,
            configured_threshold=limit,
        )
    ]


def ceiling_hold_reason(snapshot: MachineSnapshot, ceilings: Ceilings) -> str | None:
    return "; ".join(hold["message"] for hold in ceiling_holds(snapshot, ceilings)) or None


def select_next(queued: list[dict], job_class: str, last_owner: str | None) -> str | None:
    """Legacy per-class round-robin selector retained for historical replay compatibility."""
    candidates = sorted(
        (job for job in queued if job["job_class"] == job_class),
        key=lambda job: job["position"],
    )
    if not candidates:
        return None
    owners = list(dict.fromkeys(job["owner"] for job in candidates))
    if last_owner in owners:
        idx = (owners.index(last_owner) + 1) % len(owners)
        owners = owners[idx:] + owners[:idx]
    return next(job["id"] for job in candidates if job["owner"] == owners[0])


def _cold_start_fallback_demand(
    job_class: str,
    *,
    snapshot: MachineSnapshot,
    ceilings: Ceilings,
    box_usable_ram_bytes: int | None,
) -> tuple[int, float]:
    """Hardware-relative clamped cold-start default for legacy jobs lacking frozen demand."""
    ram_frac, cpu_frac = _COLD_START_PRIORS.get(job_class, _DEFAULT_COLD_START_PRIOR)
    min_mem = int(ceilings.mem_available_min_gib * 1024**3)
    usable_ram: int | None = None
    if _is_int(box_usable_ram_bytes) and box_usable_ram_bytes >= 0:  # type: ignore[operator]
        usable_ram = int(box_usable_ram_bytes)  # type: ignore[arg-type]
        total_ram = usable_ram + min_mem
    elif snapshot.mem_available_bytes is not None:
        total_ram = max(snapshot.mem_available_bytes, _FALLBACK_HOST_RAM_BYTES)
        usable_ram = max(0, total_ram - min_mem)
    else:
        total_ram = _FALLBACK_HOST_RAM_BYTES
    ram_bytes = max(_MIN_RAM_BYTES, int(round(total_ram * ram_frac)))
    if usable_ram is not None:
        ram_bytes = _MIN_RAM_BYTES if usable_ram <= 0 else min(ram_bytes, usable_ram)
    cpu_cores = round(max(_MIN_CPU_CORES, max(1, int(snapshot.cores or 0)) * cpu_frac), 3)
    load1_max = float(ceilings.load1_max)
    return ram_bytes, (_MIN_CPU_CORES if load1_max <= 0 else min(cpu_cores, round(load1_max, 3)))


def _extract_demand(
    job: Mapping[str, Any],
    *,
    snapshot: MachineSnapshot | None = None,
    ceilings: Ceilings | None = None,
    box_usable_ram_bytes: int | None = None,
) -> tuple[int, float, dict[str, int], str]:
    raw, source = job.get("demand"), str(job.get("demand_source") or "default")
    if not isinstance(raw, Mapping):
        if snapshot is not None and ceilings is not None:
            fb_ram, fb_cpu = _cold_start_fallback_demand(
                str(job.get("job_class") or "other"),
                snapshot=snapshot,
                ceilings=ceilings,
                box_usable_ram_bytes=box_usable_ram_bytes,
            )
            return fb_ram, fb_cpu, {}, source
        return 0, 0.0, {}, source
    raw_ram, raw_cpu, raw_stores = (
        raw.get("ram_bytes"),
        raw.get("cpu_cores"),
        raw.get("store_connections"),
    )
    ram = int(raw_ram) if _is_int(raw_ram) and raw_ram > 0 else 0
    cpu = float(raw_cpu) if _is_finite(raw_cpu) and float(raw_cpu) > 0.0 else 0.0
    stores = (
        {
            str(k): int(raw_stores[k])
            for k in sorted(raw_stores)
            if _is_int(raw_stores[k]) and raw_stores[k] > 0
        }
        if isinstance(raw_stores, Mapping)
        else {}
    )
    return ram, cpu, stores, source


def _job_priority(job: Mapping[str, Any], classes: Mapping[str, Mapping[str, Any]] | None) -> str:
    explicit = job.get("priority")
    if isinstance(explicit, str) and explicit in PRIORITY_RANK:
        return explicit
    entry = classes.get(job.get("job_class", "")) if isinstance(classes, Mapping) else None
    tier = entry.get("priority") if isinstance(entry, Mapping) else None
    return tier if isinstance(tier, str) and tier in PRIORITY_RANK else "foreground"


def _postgres_store_headroom(
    snapshot: MachineSnapshot, ceilings: Ceilings, active_store_conns: Mapping[str, int]
) -> dict[str, float]:
    readings: list[tuple[str, Any]] = (
        [("default", snapshot)]
        if snapshot.stores is None
        else [
            (r.name, r)
            for r in sorted(snapshot.stores, key=lambda item: (item.kind, item.name))
            if r.kind == "postgres"
        ]
    )
    return {
        name: reading.pg_max_connections * ceilings.pg_backends_max_fraction
        - reading.pg_client_backends
        - active_store_conns.get(name, 0)
        for name, reading in readings
        if reading.pg_client_backends is not None and reading.pg_max_connections is not None
    }


def compute_reservations_and_headroom(
    snapshot: MachineSnapshot,
    ceilings: Ceilings,
    active_jobs: list[dict[str, Any]],
    clock: str | None,
    *,
    box_usable_ram_bytes: int | None = None,
) -> dict[str, Any]:
    """Compute asymmetric unmaterialized demand reservations and effective headroom (ADR 0028)."""
    clock_ts = _parse_epoch_seconds(clock)
    ordered = sorted(active_jobs, key=lambda item: str(item.get("id", "")))

    unmat_ram = booked_ram = booked_cpu_milli = observed_ram = 0
    unmat_cpu = 0.0
    store_conns: dict[str, int] = {}
    owner_ram: dict[str, int] = {}
    owner_cpu_milli: dict[str, int] = {}
    details: list[dict[str, Any]] = []

    for job in ordered:
        d_ram, d_cpu, d_stores, d_source = _extract_demand(
            job, snapshot=snapshot, ceilings=ceilings, box_usable_ram_bytes=box_usable_ram_bytes
        )
        adm_ts = _parse_epoch_seconds(job.get("admitted_at") or job.get("started_at"))
        age_s = max(0.0, clock_ts - adm_ts) if clock_ts is not None and adm_ts is not None else 0.0
        mem_i = job.get("memory_current_bytes")
        has_mem = _is_int(mem_i) and mem_i >= 0
        if has_mem:
            j_unmat_ram, j_booked_ram = max(0, d_ram - mem_i), max(d_ram, mem_i)
            observed_ram += mem_i
        else:
            j_unmat_ram = 0 if age_s >= UNATTRIBUTABLE_RAM_FALLBACK_SECONDS else d_ram
            j_booked_ram = d_ram
        j_unmat_cpu = d_cpu * _exp(-age_s / TAU_LOAD1_SECONDS)
        j_cpu_milli = int(round(d_cpu * 1000.0))

        unmat_ram += j_unmat_ram
        unmat_cpu += j_unmat_cpu
        booked_ram += j_booked_ram
        booked_cpu_milli += j_cpu_milli
        owner = str(job.get("owner") or "unknown")
        owner_ram[owner] = owner_ram.get(owner, 0) + j_booked_ram
        owner_cpu_milli[owner] = owner_cpu_milli.get(owner, 0) + j_cpu_milli
        for name, count in d_stores.items():
            store_conns[name] = store_conns.get(name, 0) + count
        details.append(
            {
                "id": job.get("id"),
                "class": job.get("job_class"),
                "owner": owner,
                "priority": job.get("priority") or "foreground",
                "demand": job.get("demand"),
                "demand_source": d_source,
                "memory_current_bytes": mem_i if has_mem else None,
                "age_seconds": round(age_s, 1),
                "unmaterialized_ram_bytes": j_unmat_ram,
                "unmaterialized_cpu_cores": round(j_unmat_cpu, 3),
            }
        )

    min_mem = int(ceilings.mem_available_min_gib * 1024**3)
    raw_ram_h = (
        snapshot.mem_available_bytes - min_mem if snapshot.mem_available_bytes is not None else None
    )
    raw_cpu_h = (
        float(ceilings.load1_max) - float(snapshot.load1) if snapshot.load1 is not None else None
    )
    has_usable = _is_int(box_usable_ram_bytes)
    capacity_ram = (
        int(box_usable_ram_bytes)  # type: ignore[arg-type]
        if has_usable and box_usable_ram_bytes > 0  # type: ignore[operator]
        else max(1, (snapshot.mem_available_bytes or 0) + observed_ram - min_mem, 1024**3)
    )
    capacity_cpu = (
        float(ceilings.load1_max) if ceilings.load1_max > 0 else float(max(1, snapshot.cores))
    )
    return {
        "active_details": details,
        "active_count": len(ordered),
        "unmaterialized_ram_bytes": unmat_ram,
        "unmaterialized_cpu_cores": unmat_cpu,
        "booked_ram_bytes": booked_ram,
        "booked_cpu_cores": booked_cpu_milli / 1000.0,
        "store_connections": dict(sorted(store_conns.items())),
        "owner_booked_ram": owner_ram,
        "owner_booked_cpu_milli": owner_cpu_milli,
        "usable_ram_bytes": box_usable_ram_bytes if has_usable else None,
        "available_ram_headroom_bytes": raw_ram_h,
        "effective_ram_bytes": raw_ram_h - unmat_ram if raw_ram_h is not None else None,
        "usable_cpu_cores": float(ceilings.load1_max),
        "available_cpu_headroom_cores": raw_cpu_h,
        "effective_cpu_cores": raw_cpu_h - unmat_cpu if raw_cpu_h is not None else None,
        "store_headroom": _postgres_store_headroom(snapshot, ceilings, store_conns),
        "capacity_ram": capacity_ram,
        "capacity_cpu": capacity_cpu,
    }


def _class_disabled_hold(job_class: str) -> dict[str, Any]:
    return {
        "ceiling": f"classes.{job_class}",
        "current": 0,
        "threshold": 1,
        "comparison": "==",
        "resource": job_class,
        "configured_threshold": False,
        "message": (
            f"class {job_class} is disabled ([classes.{job_class}].enabled = false); "
            f"next: set [classes.{job_class}] enabled = true in config.toml"
        ),
    }


def _active_jobs_unavailable_hold() -> dict[str, Any]:
    return {
        "ceiling": "demand.active_jobs_unavailable",
        "resource": "active_jobs",
        "current": None,
        "threshold": None,
        "configured_threshold": None,
        "comparison": "unavailable",
        "message": (
            "active job reservations are unavailable (ledger query failed); "
            "admission is held fail-closed; next: check `cobox status` and daemon logs"
        ),
    }


# (field_unit, headroom_label, head_label, unit_suffix, formatter, round_digits)
_HOLD_SPECS = {
    "ram": ("bytes", "RAM", "RAM", "", _fmt_bytes, None),
    "cpu": ("cores", "CPU", "cores", "cores", _fmt_cores, 3),
}


def _demand_hold(
    kind: str,
    need: int | float,
    working_h: int | float,
    active_h: int | float,
    active_reserved: int | float,
    head_reserved: int | float,
    demand_source: str,
    head_id: str | None,
    *,
    store: str | None = None,
) -> dict[str, Any]:
    """Build a structured demand.<resource> hold dict with consistent head/behind-head messages."""
    if store is not None:
        ceiling, resource = f"demand.store.{store}", store
        field_unit, h_label, head_label, suffix, fmt, digits = (
            "connections",
            f"Postgres store {store} connection",
            f"Postgres {store} connections",
            "connections",
            _fmt_conns,
            3,
        )
    else:
        ceiling, resource = f"demand.{kind}", kind
        field_unit, h_label, head_label, suffix, fmt, digits = _HOLD_SPECS[kind]
    shortfall = max(0, need - working_h) if digits is None else max(0.0, need - working_h)
    num = (lambda v: v) if digits is None else (lambda v: round(v, digits))
    suf = f" {suffix}" if suffix else ""
    if head_id:
        message = (
            f"waiting behind queue head {head_id} "
            f"(head reserves {fmt(head_reserved)} {head_label}): "
            f"need {fmt(need)}{suf} (source={demand_source}), "
            f"active headroom {fmt(active_h)}{suf}, "
            f"active reservations {fmt(active_reserved)}{suf}; {_DEMAND_NEXT}"
        )
    else:
        message = (
            f"insufficient {h_label} headroom: need {fmt(need)}{suf} (source={demand_source}), "
            f"effective headroom {fmt(working_h)}{suf} (shortfall {fmt(shortfall)}{suf}, "
            f"active reservations {fmt(active_reserved)}{suf}); {_DEMAND_NEXT}"
        )
    hold: dict[str, Any] = {
        "ceiling": ceiling,
        "resource": resource,
        "current": num(active_h if head_id else working_h),
        "threshold": num(need),
        "configured_threshold": num(need),
        "comparison": "<",
        f"shortfall_{field_unit}": num(shortfall),
        f"active_reservations_{field_unit}": num(active_reserved),
        "demand_source": demand_source,
        "queue_head": head_id,
        "message": message,
    }
    if store is not None:
        hold["store"] = store
    if head_id:
        hold[f"head_reserved_{field_unit}"] = num(head_reserved)
    return hold


class _Budget:
    """Mutable working headroom, queue-head reservations, and DRF shares for one admission tick."""

    __slots__ = (
        "active_h_ram",
        "active_h_cpu",
        "active_store_h",
        "active_reserved_ram",
        "active_reserved_cpu",
        "active_store_reserved",
        "head_reserved_ram",
        "head_reserved_cpu",
        "head_store_reserved",
        "owner_booked_ram",
        "owner_booked_cpu_milli",
        "capacity_ram",
        "capacity_cpu",
        "in_flight_count",
    )

    def __init__(self, state: Mapping[str, Any]) -> None:
        self.active_h_ram: int | None = state["effective_ram_bytes"]
        self.active_h_cpu: float | None = state["effective_cpu_cores"]
        self.active_store_h: dict[str, float] = dict(state["store_headroom"])
        self.active_reserved_ram: int = state["unmaterialized_ram_bytes"]
        self.active_reserved_cpu: float = state["unmaterialized_cpu_cores"]
        self.active_store_reserved: dict[str, int] = dict(state["store_connections"])
        self.head_reserved_ram: int = 0
        self.head_reserved_cpu: float = 0.0
        self.head_store_reserved: dict[str, int] = {}
        self.owner_booked_ram: dict[str, int] = dict(state["owner_booked_ram"])
        self.owner_booked_cpu_milli: dict[str, int] = dict(state["owner_booked_cpu_milli"])
        self.capacity_ram: int = state["capacity_ram"]
        self.capacity_cpu: float = state["capacity_cpu"]
        self.in_flight_count: int = state["active_count"]

    def owner_share(self, owner: str) -> float:
        return max(
            self.owner_booked_ram.get(owner, 0) / self.capacity_ram,
            (self.owner_booked_cpu_milli.get(owner, 0) / 1000.0) / self.capacity_cpu,
        )

    def working_ram(self) -> int | None:
        return None if self.active_h_ram is None else self.active_h_ram - self.head_reserved_ram

    def working_cpu(self) -> float | None:
        return None if self.active_h_cpu is None else self.active_h_cpu - self.head_reserved_cpu

    def check_fit(
        self, d_ram: int, d_cpu: float, d_stores: Mapping[str, int]
    ) -> tuple[bool, bool, list[tuple[str, int, float, float]]]:
        w_ram, w_cpu = self.working_ram(), self.working_cpu()
        failed_stores = [
            (name, count, active_h - self.head_store_reserved.get(name, 0), active_h)
            for name, count in d_stores.items()
            if name in self.active_store_h
            and count
            > (active_h := self.active_store_h[name]) - self.head_store_reserved.get(name, 0)
        ]
        return (
            (w_ram is None or d_ram <= w_ram),
            (w_cpu is None or d_cpu <= w_cpu + 1e-9),
            failed_stores,
        )

    def admit(self, owner: str, d_ram: int, d_cpu: float, d_stores: Mapping[str, int]) -> None:
        self.in_flight_count += 1
        if self.active_h_ram is not None:
            self.active_h_ram -= d_ram
        if self.active_h_cpu is not None:
            self.active_h_cpu -= d_cpu
        for name, count in d_stores.items():
            if name in self.active_store_h:
                self.active_store_h[name] -= count
            self.active_store_reserved[name] = self.active_store_reserved.get(name, 0) + count
        self.active_reserved_ram += d_ram
        self.active_reserved_cpu += d_cpu
        self.owner_booked_ram[owner] = self.owner_booked_ram.get(owner, 0) + d_ram
        self.owner_booked_cpu_milli[owner] = self.owner_booked_cpu_milli.get(owner, 0) + int(
            round(d_cpu * 1000.0)
        )

    def reserve_head(self, d_ram: int, d_cpu: float, d_stores: Mapping[str, int]) -> None:
        self.head_reserved_ram += d_ram
        self.head_reserved_cpu += d_cpu
        for name, count in d_stores.items():
            self.head_store_reserved[name] = self.head_store_reserved.get(name, 0) + count

    def build_holds(
        self,
        d_ram: int,
        d_cpu: float,
        d_source: str,
        *,
        ram_ok: bool,
        cpu_ok: bool,
        failed_stores: list[tuple[str, int, float, float]],
        head_id: str | None,
    ) -> list[dict[str, Any]]:
        holds: list[dict[str, Any]] = []
        w_ram, w_cpu = self.working_ram(), self.working_cpu()
        if not ram_ok and w_ram is not None and self.active_h_ram is not None:
            holds.append(
                _demand_hold(
                    "ram",
                    d_ram,
                    w_ram,
                    self.active_h_ram,
                    self.active_reserved_ram,
                    self.head_reserved_ram,
                    d_source,
                    head_id,
                )
            )
        if not cpu_ok and w_cpu is not None and self.active_h_cpu is not None:
            holds.append(
                _demand_hold(
                    "cpu",
                    d_cpu,
                    w_cpu,
                    self.active_h_cpu,
                    self.active_reserved_cpu,
                    self.head_reserved_cpu,
                    d_source,
                    head_id,
                )
            )
        for name, count, working_h, active_h in failed_stores:
            holds.append(
                _demand_hold(
                    "store",
                    count,
                    working_h,
                    active_h,
                    self.active_store_reserved.get(name, 0),
                    self.head_store_reserved.get(name, 0),
                    d_source,
                    head_id,
                    store=name,
                )
            )
        return holds


def _pick_candidate(
    candidates: list[dict[str, Any]],
    *,
    budget: _Budget,
    sticky_id: str | None,
    running_shared: frozenset[str],
    last_owner: str | None,
    clock_ts: float | None,
) -> dict[str, Any]:
    """Select the next candidate in one tier respecting sticky-head and DRF/aging rules."""

    def fairness_key(job: Mapping[str, Any]) -> tuple[int, float]:
        return (
            0 if job["id"] in running_shared else 1,
            budget.owner_share(str(job.get("owner") or "unknown")),
        )

    def rank_key(job: Mapping[str, Any]) -> tuple[int, float, int, int, float, int]:
        owner = str(job.get("owner") or "unknown")
        s_rank, share = fairness_key(job)
        created_ts = _parse_epoch_seconds(job.get("created_at"))
        aged = (
            clock_ts is not None
            and created_ts is not None
            and (clock_ts - created_ts) >= AGING_THRESHOLD_SECONDS
        )
        return (
            s_rank,
            share,
            1 if (last_owner is not None and owner == last_owner) else 0,
            0 if aged else 1,
            created_ts if (aged and created_ts is not None) else 0.0,
            int(job["position"]),
        )

    if sticky_id:
        sticky = next((job for job in candidates if job["id"] == sticky_id), None)
        if sticky is not None:
            sticky_key = fairness_key(sticky)
            # Displace sticky head only on strictly fairer share (or active local shared claim).
            if not any(fairness_key(c) < sticky_key for c in candidates if c["id"] != sticky_id):
                return sticky
    return min(candidates, key=rank_key)


def admit_queue(
    snapshot: MachineSnapshot,
    ceilings: Ceilings,
    *,
    classes: Mapping[str, Mapping[str, Any]] | None,
    queued: list[dict[str, Any]],
    active_jobs: list[dict[str, Any]] | None,
    clock: str | None,
    previous_queue_heads: Mapping[str, str] | None = None,
    box_usable_ram_bytes: int | None = None,
    running_shared_jobs: list[str] | tuple[str, ...] | None = None,
    last_owner: str | None = None,
) -> dict[str, Any]:
    """Unified pure-function demand-based admission controller (ADR 0028)."""
    ordered_queued = sorted(queued, key=lambda job: job["position"])
    if active_jobs is None:
        return {
            "admitted": [],
            "holds": {job["id"]: [_active_jobs_unavailable_hold()] for job in ordered_queued},
            "queue_heads": {},
            "warnings": [],
        }

    reactive = ceiling_holds(snapshot, ceilings)
    budget = _Budget(
        compute_reservations_and_headroom(
            snapshot, ceilings, active_jobs, clock, box_usable_ram_bytes=box_usable_ram_bytes
        )
    )
    clock_ts = _parse_epoch_seconds(clock)
    running_shared = frozenset(running_shared_jobs or ())
    prev_heads: Mapping[str, str] = previous_queue_heads or {}

    holds: dict[str, list[dict[str, Any]]] = {}
    eligible: list[dict[str, Any]] = []
    for job in ordered_queued:
        job_reactive = [hold for hold in reactive if applies(hold, job.get("stores"))]
        if job_reactive:
            holds[job["id"]] = job_reactive
        elif isinstance(classes, Mapping) and (
            isinstance(cls_cfg := classes.get(job["job_class"]), Mapping)
            and cls_cfg.get("enabled") is False
        ):
            holds[job["id"]] = [_class_disabled_hold(job["job_class"])]
        else:
            eligible.append(job)

    admitted: list[str] = []
    queue_heads: dict[str, str] = {}
    warnings: list[dict[str, Any]] = []
    tiers = list(
        dict.fromkeys(
            ("foreground", "background", *sorted({_job_priority(j, classes) for j in eligible}))
        )
    )

    for tier in tiers:
        tier_candidates = [job for job in eligible if _job_priority(job, classes) == tier]
        while tier_candidates:
            candidate = _pick_candidate(
                tier_candidates,
                budget=budget,
                sticky_id=None if tier in queue_heads else prev_heads.get(tier),
                running_shared=running_shared,
                last_owner=last_owner,
                clock_ts=clock_ts,
            )
            tier_candidates.remove(candidate)

            job_id, owner = candidate["id"], str(candidate.get("owner") or "unknown")
            d_ram, d_cpu, d_stores, d_source = _extract_demand(
                candidate,
                snapshot=snapshot,
                ceilings=ceilings,
                box_usable_ram_bytes=box_usable_ram_bytes,
            )
            ram_ok, cpu_ok, failed_stores = budget.check_fit(d_ram, d_cpu, d_stores)
            stores_ok = not failed_stores
            escape = (
                not (ram_ok and cpu_ok)
                and stores_ok
                and budget.in_flight_count == 0
                and not queue_heads
            )
            if escape:
                w_ram, w_cpu = budget.working_ram(), budget.working_cpu()
                parts = [
                    *(
                        []
                        if ram_ok or w_ram is None
                        else [f"RAM need {_fmt_bytes(d_ram)} > headroom {_fmt_bytes(w_ram)}"]
                    ),
                    *(
                        []
                        if cpu_ok or w_cpu is None
                        else [f"CPU need {_fmt_cores(d_cpu)} > headroom {_fmt_cores(w_cpu)}"]
                    ),
                ]
                warnings.append(
                    {
                        "job_id": job_id,
                        "code": "liveness_escape_hatch",
                        "message": (
                            f"admitted job {job_id} via empty-in-flight liveness escape hatch "
                            f"({'; '.join(parts)}); zero other jobs active and all reactive "
                            "ceilings passed"
                        ),
                    }
                )
            if (ram_ok and cpu_ok and stores_ok) or escape:
                admitted.append(job_id)
                budget.admit(owner, d_ram, d_cpu, d_stores)
                continue

            head_id = queue_heads.get(tier) or (
                queue_heads.get("foreground") if tier != "foreground" else None
            )
            holds[job_id] = budget.build_holds(
                d_ram,
                d_cpu,
                d_source,
                ram_ok=ram_ok,
                cpu_ok=cpu_ok,
                failed_stores=failed_stores,
                head_id=head_id,
            )
            if tier not in queue_heads:
                queue_heads[tier] = job_id
                budget.reserve_head(d_ram, d_cpu, d_stores)

    return {"admitted": admitted, "holds": holds, "queue_heads": queue_heads, "warnings": warnings}


def _pressure(pressure):
    if pressure is None:
        return None
    for field in fields(PressureReading):
        pressure[field.name]
    return PressureReading(**pressure)


def _build_snapshot(raw_snapshot: Mapping[str, Any]) -> MachineSnapshot:
    for field in fields(MachineSnapshot):
        if field.name != "stores":
            raw_snapshot[field.name]
    snapshot = dict(raw_snapshot)
    snapshot["qdrant_memory_pressure"] = _pressure(snapshot["qdrant_memory_pressure"])
    if "stores" in snapshot:
        readings = []
        for reading in snapshot["stores"]:
            for field in fields(StoreReading):
                reading[field.name]
            item = dict(reading)
            item["qdrant_memory_pressure"] = _pressure(item["qdrant_memory_pressure"])
            readings.append(StoreReading(**item))
        snapshot["stores"] = tuple(readings)
    return MachineSnapshot(**snapshot)


def _promote_same_tick_launches(
    inputs: Mapping[str, Any],
    *,
    queued: list[dict[str, Any]],
    active_jobs: list[dict[str, Any]],
    running: Mapping[str, int],
    target_id: str | None,
    target_ids: set[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]] | None:
    """Promote identifiable same-tick launches into active_jobs for legacy `slot` replay."""
    active_counts: dict[str, int] = {}
    for active in active_jobs:
        if isinstance(cls := active.get("job_class"), str):
            active_counts[cls] = active_counts.get(cls, 0) + 1
    extra = {
        cls: int(cnt) - active_counts.get(cls, 0)
        for cls, cnt in running.items()
        if int(cnt) > active_counts.get(cls, 0)
    }
    pool: list[dict[str, Any]] = []
    if extra:
        if target_id is None:
            tq = inputs.get("tick_queued")
            rem = {j["id"] for j in queued}
            if isinstance(tq, list) and target_ids <= {
                j.get("id") for j in tq if isinstance(j, Mapping)
            }:
                pool = [j for j in tq if isinstance(j, Mapping) and j.get("id") not in rem]
        elif isinstance(sel := inputs.get("same_tick_selected_ids"), list):
            sel_set = set(sel)
            pool = [j for j in queued if j["id"] in sel_set and j["id"] != target_id]

    effective_active, promoted_ids, clock = list(active_jobs), set(), inputs["clock"]
    for cls in sorted(extra):
        matched = [j for j in pool if j.get("job_class") == cls]
        if len(matched) == extra[cls]:
            if any(j.get("demand") is None for j in matched):
                return None
            for job in matched:
                effective_active.append(
                    {
                        "id": job["id"],
                        "job_class": job["job_class"],
                        "owner": job.get("owner") or "unknown",
                        "priority": job.get("priority") or "foreground",
                        "admitted_at": clock,
                        "started_at": clock,
                        "memory_current_bytes": None,
                        "demand": job.get("demand"),
                        "demand_source": job.get("demand_source") or "default",
                        "shared_claim_identity": None,
                    }
                )
                promoted_ids.add(job["id"])
            active_counts[cls] = active_counts.get(cls, 0) + extra[cls]

    if any(int(cnt) > active_counts.get(cls, 0) for cls, cnt in running.items()):
        return None
    plan = list(queued) if target_id is None else [j for j in queued if j["id"] not in promoted_ids]
    return None if any(j.get("demand") is None for j in plan) else (plan, effective_active)


def _decide_slot(inputs: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Evaluate a recorded `slot` decision under demand-based admission for two-sided replay."""
    job_class, running, slots = inputs["job_class"], inputs["running"], inputs["slots"]
    classes = inputs.get("classes")
    if (
        inputs.get("schema", 4) < 4
        or inputs["active_jobs"] is None
        or slots.get(job_class) == 0
        or (isinstance(classes, Mapping) and classes.get(job_class, {}).get("enabled") is False)
    ):
        return slot_holds(job_class, running, slots)

    queued, target_id = inputs["queued"], inputs.get("job_id")
    targets = [
        j
        for j in queued
        if (j["id"] == target_id if target_id is not None else j["job_class"] == job_class)
    ]
    if not targets:
        return slot_holds(job_class, running, slots)
    promoted = _promote_same_tick_launches(
        inputs,
        queued=queued,
        active_jobs=inputs["active_jobs"],
        running=running,
        target_id=target_id,
        target_ids={j["id"] for j in targets},
    )
    if promoted is None:
        return slot_holds(job_class, running, slots)
    plan_queued, effective_active = promoted

    effective_classes = (
        dict(classes)
        if isinstance(classes, Mapping)
        else {
            name: {"priority": "foreground", "enabled": c is None or c > 0}
            for name, c in slots.items()
        }
    )
    outcome = admit_queue(
        _build_snapshot(inputs["snapshot"]),
        SimpleNamespace(**inputs["ceilings"]),
        classes=effective_classes,
        queued=plan_queued,
        active_jobs=effective_active,
        clock=inputs["clock"],
        previous_queue_heads=inputs.get("previous_queue_heads"),
        box_usable_ram_bytes=inputs.get("box_usable_ram_bytes"),
    )
    if target_id is not None:
        return [
            h
            for h in outcome["holds"].get(target_id, [])
            if str(h.get("ceiling", "")).startswith("demand.")
        ]
    admitted_set = set(outcome["admitted"])
    if any(j["id"] in admitted_set for j in targets):
        return []
    for job in sorted(targets, key=lambda item: item["position"]):
        if demand_holds := [
            h
            for h in outcome["holds"].get(job["id"], [])
            if str(h.get("ceiling", "")).startswith("demand.")
        ]:
            return demand_holds
    return []


def decide(kind: str, inputs: dict):
    # Metadata is mandatory even when a rule does not consult it.
    for key in ("clock", "revision", "config_version", "readings", "queued", "slots", "ceilings"):
        inputs[key]
    if kind == "admission":
        return admit_queue(
            _build_snapshot(inputs["snapshot"]),
            SimpleNamespace(**inputs["ceilings"]),
            classes=inputs["classes"],
            queued=inputs["queued"],
            active_jobs=inputs["active_jobs"],
            clock=inputs["clock"],
            previous_queue_heads=inputs.get("previous_queue_heads"),
            box_usable_ram_bytes=inputs.get("box_usable_ram_bytes"),
            running_shared_jobs=inputs.get("running_shared_jobs"),
            last_owner=inputs.get("last_owner"),
        )
    if kind == "ceiling":
        return ceiling_holds(
            _build_snapshot(inputs["snapshot"]), SimpleNamespace(**inputs["ceilings"])
        )
    if kind == "slot":
        return _decide_slot(inputs)
    if kind == "shared_selection":
        return next(
            (
                job["id"]
                for job in sorted(inputs["queued"], key=lambda job: job["position"])
                if job["job_class"] == inputs["job_class"] and job["id"] in inputs["shared_jobs"]
            ),
            None,
        )
    if kind == "selection":
        return select_next(inputs["queued"], inputs["job_class"], inputs["last_owner"])
    raise KeyError(f"unknown admission decision kind: {kind}")
