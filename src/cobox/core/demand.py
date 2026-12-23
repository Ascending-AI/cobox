"""Job demand vectors, CLI/API parsing, hierarchical usage estimation, and clamping (ADR 0028)."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from cobox.core.config import host_cpu_count, host_memory_total_bytes
from cobox.core.models import parse_timestamp, utc_now

if TYPE_CHECKING:
    from cobox.core.config import Config
    from cobox.core.db import Database

# Starting parameters for demand estimation (ADR 0028 §1).
# Calibrated retrospectively against realized job_usage peaks, not fixed architecture.
MIN_SAMPLES = 3
RAM_QUANTILE = 0.95
CPU_QUANTILE = 0.90
RAM_HALF_LIFE_DAYS = 14.0
CPU_HALF_LIFE_DAYS = 3.0
OOM_BUMP_MULTIPLIER = 1.5
MIN_RAM_BYTES = 64 * 1024 * 1024
MIN_CPU_CORES = 0.1
FALLBACK_HOST_RAM_BYTES = 8 * 1024**3
LEVEL_SAMPLE_CAP = 200

VALID_PRIORITIES = frozenset({"foreground", "background"})
VALID_DEMAND_SOURCES = frozenset({"explicit", "learned", "default"})

# Default priority tier per semantic job class until [classes.<name>] lands (ADR 0028 §3/§4).
# Keeping all classes foreground by default avoids silently demoting interactive fixture builds
# before per-class priority is configurable; callers can still pass --background.
DEFAULT_CLASS_PRIORITY: dict[str, str] = {
    "build": "foreground",
    "eval": "foreground",
    "other": "foreground",
    "ingest": "foreground",
}

# Hardware-relative cold-start priors per semantic class:
# (fraction of host total RAM, fraction of host logical cores). Starting values.
COLD_START_PRIORS: dict[str, tuple[float, float]] = {
    "build": (0.125, 0.25),
    "ingest": (0.125, 0.20),
    "eval": (0.0625, 0.125),
    "other": (0.0625, 0.125),
}
DEFAULT_COLD_START_PRIOR: tuple[float, float] = (0.0625, 0.125)

_SIZE_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]*)\s*$")
_SIZE_UNITS: dict[str, int] = {
    "": 1,
    "b": 1,
    "k": 1000,
    "kb": 1000,
    "kib": 1024,
    "m": 1000**2,
    "mb": 1000**2,
    "mib": 1024**2,
    "g": 1000**3,
    "gb": 1000**3,
    "gib": 1024**3,
    "t": 1000**4,
    "tb": 1000**4,
    "tib": 1024**4,
}


class DemandError(ValueError):
    """Raised when a caller's demand or priority specification is invalid or exceeds capacity."""


@dataclass(frozen=True, slots=True)
class DemandKey:
    """cobox-owned identifiers used strictly for demand sizing (never fixture selection)."""

    job_class: str
    app: str | None = None
    kind: str | None = None
    recipe_or_target: str | None = None


@dataclass(frozen=True, slots=True)
class ResolvedDemand:
    """Frozen demand vector, provenance, priority, and optional diagnostic note."""

    demand: dict[str, Any]
    source: str
    priority: str
    note: str | None = None


def default_priority_for_class(
    job_class: str,
    *,
    config: Config | None = None,
    classes: Mapping[str, Any] | None = None,
) -> str:
    """Default priority tier for a semantic job class from [classes.<name>] or fallback."""
    if classes is not None:
        entry = classes.get(job_class)
        if isinstance(entry, Mapping):
            tier = entry.get("priority")
            if isinstance(tier, str) and tier in VALID_PRIORITIES:
                return tier
    if config is not None and hasattr(config, "classes"):
        entry = config.classes.get(job_class)
        if entry is not None and entry.priority in VALID_PRIORITIES:
            return entry.priority
    return DEFAULT_CLASS_PRIORITY.get(job_class, "foreground")


def format_bytes(value: int) -> str:
    """Format byte counts concisely for human-facing diagnostics."""
    if value >= 1024**3 and value % (1024**3) == 0:
        return f"{value // (1024**3)} GiB"
    if value >= 1024**3:
        return f"{value / (1024**3):.2f} GiB"
    if value >= 1024**2 and value % (1024**2) == 0:
        return f"{value // (1024**2)} MiB"
    if value >= 1024**2:
        return f"{value / (1024**2):.1f} MiB"
    return f"{value} B"


def parse_ram_bytes(value: Any) -> int:
    """Parse a positive byte count from an integer or human-readable size string."""
    if isinstance(value, bool):
        raise DemandError(
            "demand ram_bytes must be a positive integer or size string; "
            "next: pass e.g. --demand ram=4GiB,cpu=2"
        )
    if isinstance(value, int):
        if value <= 0:
            raise DemandError(
                f"demand ram_bytes must be positive (got {value}); "
                "next: pass e.g. --demand ram=4GiB,cpu=2"
            )
        return value
    if isinstance(value, str):
        match = _SIZE_RE.fullmatch(value)
        if not match:
            raise DemandError(
                f"invalid demand ram value {value!r}; "
                "next: use a positive size like ram=4GiB, ram=512MiB, or ram_bytes=1073741824"
            )
        amount_str, unit_raw = match.groups()
        multiplier = _SIZE_UNITS.get(unit_raw.lower())
        if multiplier is None:
            raise DemandError(
                f"unknown demand ram unit {unit_raw!r} in {value!r}; "
                "next: use B, KiB, MiB, GiB, TiB, KB, MB, GB, or TB"
            )
        amount = float(amount_str)
        if not math.isfinite(amount) or amount <= 0:
            raise DemandError(
                f"demand ram must be positive (got {value!r}); "
                "next: pass e.g. --demand ram=4GiB,cpu=2"
            )
        result = int(round(amount * multiplier))
        if result <= 0:
            raise DemandError(
                f"demand ram must be at least 1 byte (got {value!r}); "
                "next: pass e.g. --demand ram=512MiB"
            )
        return result
    raise DemandError(
        "demand ram_bytes must be a positive integer; next: pass e.g. --demand ram=4GiB,cpu=2"
    )


def parse_cpu_cores(value: Any) -> float:
    """Parse a positive finite CPU core count."""
    if isinstance(value, bool):
        raise DemandError(
            "demand cpu_cores must be a positive number; next: pass e.g. --demand ram=4GiB,cpu=2"
        )
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise DemandError(
                "demand cpu_cores must be a positive number; "
                "next: pass e.g. --demand ram=4GiB,cpu=2"
            )
        try:
            parsed = float(stripped)
        except ValueError as error:
            raise DemandError(
                f"invalid demand cpu value {value!r}; next: pass e.g. --demand cpu=2"
            ) from error
    elif isinstance(value, (int, float)):
        parsed = float(value)
    else:
        raise DemandError(
            "demand cpu_cores must be a positive number; next: pass e.g. --demand cpu=2"
        )
    if not math.isfinite(parsed) or parsed <= 0:
        raise DemandError(
            f"demand cpu_cores must be finite and positive (got {value!r}); "
            "next: pass e.g. --demand cpu=2"
        )
    return round(parsed, 3)


def parse_store_connections(value: Any) -> dict[str, int]:
    """Validate optional per-store connection demand map."""
    if not isinstance(value, Mapping):
        raise DemandError(
            "demand store_connections must be a mapping of store name to non-negative integer; "
            'next: pass e.g. --demand \'{"store_connections":{"default":4}}\''
        )
    result: dict[str, int] = {}
    for store_name, count in value.items():
        if (
            not isinstance(store_name, str)
            or not store_name.strip()
            or store_name != store_name.strip()
        ):
            raise DemandError(
                f"invalid store name {store_name!r} in demand store_connections; "
                "next: name a configured store such as store.default=4"
            )
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise DemandError(
                f"demand store_connections[{store_name!r}] must be a non-negative integer "
                f"(got {count!r}); next: pass e.g. --demand store.{store_name}=4"
            )
        result[store_name] = count
    return result


def validate_explicit_demand(
    raw: Mapping[str, Any], *, allow_aliases: bool = False
) -> dict[str, Any]:
    """Validate an explicit demand dict and return canonical keys."""
    if not isinstance(raw, Mapping):
        raise DemandError(
            "demand must be a JSON object; "
            'next: pass e.g. --demand ram=4GiB,cpu=2 or {"ram_bytes":4294967296,"cpu_cores":2}'
        )
    allowed = {"ram_bytes", "cpu_cores", "store_connections"}
    if allow_aliases:
        allowed |= {"ram", "cpu"}
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise DemandError(
            f"unknown demand field {unknown[0]!r}; "
            "next: use only ram_bytes, cpu_cores, and optional store_connections"
        )
    result: dict[str, Any] = {}
    ram_provided = False
    if "ram" in raw and "ram_bytes" in raw:
        raise DemandError(
            "demand cannot specify both 'ram' and 'ram_bytes'; next: specify only one"
        )
    if "ram_bytes" in raw and raw["ram_bytes"] is not None:
        if not allow_aliases and (
            isinstance(raw["ram_bytes"], bool) or not isinstance(raw["ram_bytes"], int)
        ):
            raise DemandError(
                f"demand ram_bytes must be a positive integer (got {raw['ram_bytes']!r}); "
                'next: pass e.g. {"ram_bytes": 4294967296, "cpu_cores": 2}'
            )
        result["ram_bytes"] = parse_ram_bytes(raw["ram_bytes"])
        ram_provided = True
    elif allow_aliases and "ram" in raw and raw["ram"] is not None:
        result["ram_bytes"] = parse_ram_bytes(raw["ram"])
        ram_provided = True

    cpu_provided = False
    if "cpu" in raw and "cpu_cores" in raw:
        raise DemandError(
            "demand cannot specify both 'cpu' and 'cpu_cores'; next: specify only one"
        )
    if "cpu_cores" in raw and raw["cpu_cores"] is not None:
        if not allow_aliases and isinstance(raw["cpu_cores"], str):
            raise DemandError(
                f"demand cpu_cores must be a positive number (got {raw['cpu_cores']!r}); "
                'next: pass e.g. {"ram_bytes": 4294967296, "cpu_cores": 2}'
            )
        result["cpu_cores"] = parse_cpu_cores(raw["cpu_cores"])
        cpu_provided = True
    elif allow_aliases and "cpu" in raw and raw["cpu"] is not None:
        result["cpu_cores"] = parse_cpu_cores(raw["cpu"])
        cpu_provided = True

    store_provided = False
    if "store_connections" in raw and raw["store_connections"] is not None:
        connections = parse_store_connections(raw["store_connections"])
        if connections:
            result["store_connections"] = connections
            store_provided = True

    if not (ram_provided or cpu_provided or store_provided):
        raise DemandError(
            "demand must specify at least one of ram_bytes, cpu_cores, or store_connections; "
            "next: pass e.g. --demand ram=4GiB,cpu=2"
        )
    return result


def parse_demand_spec(spec: str) -> dict[str, Any]:
    """Parse a CLI `--demand` value (either JSON object or `key=value,...` string)."""
    if not isinstance(spec, str) or not spec.strip():
        raise DemandError("--demand cannot be empty; next: pass e.g. --demand ram=4GiB,cpu=2")
    stripped = spec.strip()
    if stripped.startswith("{"):
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as error:
            raise DemandError(
                f"invalid JSON in --demand: {error}; "
                "next: pass e.g. --demand ram=4GiB,cpu=2 or "
                '\'{"ram_bytes":4294967296,"cpu_cores":2}\''
            ) from error
        return validate_explicit_demand(parsed, allow_aliases=True)

    raw: dict[str, Any] = {}
    store_connections: dict[str, int] = {}
    for entry in stripped.split(","):
        token = entry.strip()
        if not token:
            raise DemandError(
                f"empty entry in --demand {spec!r}; next: pass e.g. --demand ram=4GiB,cpu=2"
            )
        key, sep, value = token.partition("=")
        if not sep:
            raise DemandError(
                f"expected key=value in --demand entry {token!r}; "
                "next: pass e.g. --demand ram=4GiB,cpu=2"
            )
        key = key.strip()
        value = value.strip()
        if key in {"ram", "ram_bytes"}:
            if "ram_bytes" in raw:
                raise DemandError("duplicate RAM entry in --demand; next: specify ram only once")
            raw["ram_bytes"] = parse_ram_bytes(value)
        elif key in {"cpu", "cpu_cores"}:
            if "cpu_cores" in raw:
                raise DemandError("duplicate CPU entry in --demand; next: specify cpu only once")
            raw["cpu_cores"] = parse_cpu_cores(value)
        elif key.startswith(("store.", "conn.", "store_connections.")):
            store_name = key.split(".", 1)[1].strip()
            if not store_name:
                raise DemandError(
                    f"missing store name in --demand entry {token!r}; "
                    "next: pass e.g. --demand store.default=4"
                )
            if store_name in store_connections:
                raise DemandError(
                    f"duplicate store connection entry for {store_name!r} in --demand; "
                    "next: specify each store only once"
                )
            try:
                count = int(value)
            except ValueError as error:
                raise DemandError(
                    f"invalid connection count {value!r} for store {store_name!r}; "
                    f"next: pass a non-negative integer like --demand store.{store_name}=4"
                ) from error
            if count < 0:
                raise DemandError(
                    f"connection count for store {store_name!r} must be non-negative "
                    f"(got {count}); next: pass e.g. --demand store.{store_name}=4"
                )
            store_connections[store_name] = count
        else:
            raise DemandError(
                f"unknown --demand key {key!r}; "
                "next: use ram=<size>, cpu=<cores>, or store.<name>=<count>"
            )
    if store_connections:
        raw["store_connections"] = store_connections
    return validate_explicit_demand(raw)


def resolve_priority(
    job_class: str,
    *,
    priority: str | None = None,
    background: bool = False,
    config: Config | None = None,
    classes: Mapping[str, Any] | None = None,
) -> str:
    """Resolve job priority tier from explicit flags or [classes.<name>].priority default."""
    if priority is not None:
        if priority not in VALID_PRIORITIES:
            raise DemandError(
                f"priority must be 'foreground' or 'background' (got {priority!r}); "
                "next: pass --background or priority='foreground'"
            )
        if background and priority != "background":
            raise DemandError(
                "cannot combine background=true with priority='foreground'; "
                "next: specify only one priority override"
            )
        return priority
    if background:
        return "background"
    return default_priority_for_class(job_class, config=config, classes=classes)


def box_usable_capacity(
    config: Config,
    *,
    total_ram_bytes: int | None = None,
    cpu_count: int | None = None,
) -> tuple[int | None, int | None, float, int]:
    """Return (total_ram_bytes, usable_ram_bytes, load1_max, logical_cores)."""
    total_ram = host_memory_total_bytes() if total_ram_bytes is None else total_ram_bytes
    cores = host_cpu_count() if cpu_count is None else max(1, int(cpu_count))
    mem_min_bytes = max(0, int(config.ceilings.mem_available_min_gib * 1024**3))
    usable_ram = (total_ram - mem_min_bytes) if total_ram is not None else None
    load1_max = float(config.ceilings.load1_max)
    return total_ram, usable_ram, load1_max, cores


def cold_start_demand(
    job_class: str,
    *,
    total_ram_bytes: int | None,
    cores: int,
) -> tuple[int, float]:
    """Hardware-relative cold-start class default (RAM bytes, CPU cores)."""
    ram_frac, cpu_frac = COLD_START_PRIORS.get(job_class, DEFAULT_COLD_START_PRIOR)
    base_ram = (
        total_ram_bytes
        if total_ram_bytes is not None and total_ram_bytes > 0
        else FALLBACK_HOST_RAM_BYTES
    )
    ram_bytes = max(MIN_RAM_BYTES, int(round(base_ram * ram_frac)))
    cpu_cores = round(max(MIN_CPU_CORES, max(1, cores) * cpu_frac), 3)
    return ram_bytes, cpu_cores


def weighted_quantile(samples: Sequence[tuple[float, float]], quantile: float) -> float:
    """Upper weighted empirical quantile over `(value, weight)` pairs.

    If every weight underflows to <= 0 (e.g. extremely old timestamps), falls back cleanly
    to an unweighted empirical quantile over the sample values rather than returning min.
    """
    ordered = sorted(samples, key=lambda pair: pair[0])
    total_weight = sum(weight for _, weight in ordered if weight > 0.0 and math.isfinite(weight))
    if total_weight <= 0.0:
        ordered = [(value, 1.0) for value, _ in ordered]
        total_weight = float(len(ordered))
    target = quantile * total_weight
    cumulative = 0.0
    for value, weight in ordered:
        if weight > 0.0 and math.isfinite(weight):
            cumulative += weight
            if cumulative >= target:
                return value
    return ordered[-1][0]


def _clamp_non_explicit(
    ram_bytes: int,
    cpu_cores: float,
    *,
    usable_ram: int | None,
    load1_max: float,
    notes: list[str],
) -> tuple[int, float]:
    ram_bytes = max(MIN_RAM_BYTES, int(round(ram_bytes)))
    cpu_cores = round(max(MIN_CPU_CORES, float(cpu_cores)), 3)
    if usable_ram is not None:
        if usable_ram <= 0:
            if ram_bytes > MIN_RAM_BYTES:
                notes.append(
                    f"clamped ram_bytes from {format_bytes(ram_bytes)} to "
                    f"{format_bytes(MIN_RAM_BYTES)} (box usable RAM <= 0)"
                )
                ram_bytes = MIN_RAM_BYTES
        elif ram_bytes > usable_ram:
            notes.append(
                f"clamped ram_bytes from {format_bytes(ram_bytes)} to "
                f"usable RAM {format_bytes(usable_ram)}"
            )
            ram_bytes = usable_ram
    if load1_max <= 0:
        if cpu_cores > MIN_CPU_CORES:
            notes.append(
                f"clamped cpu_cores from {cpu_cores:g} to {MIN_CPU_CORES:g} (load1_max <= 0)"
            )
            cpu_cores = MIN_CPU_CORES
    elif cpu_cores > load1_max:
        notes.append(f"clamped cpu_cores from {cpu_cores:g} to load1_max {load1_max:g}")
        cpu_cores = round(load1_max, 3)
    return ram_bytes, cpu_cores


def clamped_cold_start_demand(
    config: Config,
    job_class: str,
    *,
    total_ram_bytes: int | None = None,
    cpu_count: int | None = None,
) -> dict[str, Any]:
    """Return a clamped cold-start demand vector for a class without querying the database."""
    total_ram, usable_ram, load1_max, cores = box_usable_capacity(
        config, total_ram_bytes=total_ram_bytes, cpu_count=cpu_count
    )
    default_ram, default_cpu = cold_start_demand(job_class, total_ram_bytes=total_ram, cores=cores)
    ram_bytes, cpu_cores = _clamp_non_explicit(
        default_ram, default_cpu, usable_ram=usable_ram, load1_max=load1_max, notes=[]
    )
    return {"ram_bytes": ram_bytes, "cpu_cores": cpu_cores}


def _check_store_connections(explicit: Mapping[str, Any], *, config: Config) -> None:
    store_conns = explicit.get("store_connections")
    if not store_conns:
        return
    configured = sorted(config.stores_of("postgres"))
    if not configured:
        unknown_name = next(iter(sorted(store_conns)))
        raise DemandError(
            f"store_connections names {unknown_name!r}, but no Postgres stores are configured; "
            "next: omit store_connections or configure a Postgres store in config.toml"
        )
    allowed = set(configured)
    unknown = [name for name in sorted(store_conns) if name not in allowed]
    if unknown:
        suggestions = ", ".join(f"store.{name}=<N>" for name in configured)
        raise DemandError(
            f"unknown Postgres store {unknown[0]!r} in demand store_connections "
            f"(configured stores: {', '.join(configured)}); "
            f"next: resubmit with one of {suggestions}"
        )


def _check_explicit_capacity(
    explicit: Mapping[str, Any],
    *,
    config: Config,
    total_ram: int | None,
    usable_ram: int | None,
    load1_max: float,
) -> None:
    _check_store_connections(explicit, config=config)
    if "ram_bytes" in explicit and usable_ram is not None and explicit["ram_bytes"] > usable_ram:
        usable_display = max(0, usable_ram)
        total_display = format_bytes(total_ram) if total_ram is not None else "unknown"
        raise DemandError(
            f"explicit demand ram_bytes ({format_bytes(explicit['ram_bytes'])}) exceeds box "
            f"usable RAM ({format_bytes(usable_display)}; total {total_display} minus "
            f"mem_available_min_gib {config.ceilings.mem_available_min_gib:g} GiB); "
            "next: resubmit with --demand ram within box capacity or run `cobox status`"
        )
    if "cpu_cores" in explicit and explicit["cpu_cores"] > load1_max:
        raise DemandError(
            f"explicit demand cpu_cores ({explicit['cpu_cores']:g}) exceeds box "
            f"load1_max ({load1_max:g}); "
            "next: resubmit with --demand cpu within box capacity or run `cobox status`"
        )


_SPECIFIC_SQL = (
    "SELECT finalized_at, peak_memory_bytes, peak_cpu_cores, oom_killed "
    "FROM job_usage "
    "WHERE finalized_at IS NOT NULL AND usage_kind = 'workload' "
    "AND app = ? AND job_class = ? AND work_kind = ? AND recipe_or_target = ? "
    "ORDER BY finalized_at DESC LIMIT ?"
)
_KIND_SQL = (
    "SELECT finalized_at, peak_memory_bytes, peak_cpu_cores, oom_killed "
    "FROM job_usage "
    "WHERE finalized_at IS NOT NULL AND usage_kind = 'workload' "
    "AND app = ? AND job_class = ? AND work_kind = ? "
    "ORDER BY finalized_at DESC LIMIT ?"
)
_CLASS_SQL = (
    "SELECT finalized_at, peak_memory_bytes, peak_cpu_cores, oom_killed "
    "FROM job_usage "
    "WHERE finalized_at IS NOT NULL AND usage_kind = 'workload' "
    "AND job_class = ? "
    "ORDER BY finalized_at DESC LIMIT ?"
)


def _hierarchy_queries(
    key: DemandKey, *, sample_cap: int
) -> list[tuple[str, str, tuple[Any, ...]]]:
    """Return ordered (level_name, sql, params) queries matching the 0051 partial indexes."""
    queries: list[tuple[str, str, tuple[Any, ...]]] = []
    if key.app and key.kind and key.recipe_or_target:
        queries.append(
            (
                "app/class/kind/target",
                _SPECIFIC_SQL,
                (key.app, key.job_class, key.kind, key.recipe_or_target, sample_cap),
            )
        )
    if key.app and key.kind:
        queries.append(
            (
                "app/class/kind",
                _KIND_SQL,
                (key.app, key.job_class, key.kind, sample_cap),
            )
        )
    queries.append(("class", _CLASS_SQL, (key.job_class, sample_cap)))
    return queries


def estimate_learned_demand(
    database: Database,
    key: DemandKey,
    *,
    now: datetime | None = None,
    sample_cap: int = LEVEL_SAMPLE_CAP,
) -> tuple[int | None, float | None, list[str]]:
    """Estimate (ram_bytes, cpu_cores) via indexed hierarchical `job_usage` queries."""
    reference = now or utc_now()

    def age_days(stamp: str) -> float:
        try:
            delta = (reference - parse_timestamp(stamp)).total_seconds()
            return max(0.0, delta / 86400.0)
        except (ValueError, TypeError):
            return 0.0

    notes: list[str] = []
    learned_ram: int | None = None
    learned_cpu: float | None = None

    with database.transaction() as connection:
        for level_name, sql, params in _hierarchy_queries(key, sample_cap=sample_cap):
            if learned_ram is not None and learned_cpu is not None:
                break
            rows = connection.execute(sql, params).fetchall()
            if not rows:
                continue

            if learned_ram is None:
                mem_samples: list[tuple[float, float, bool]] = []
                for row in rows:
                    peak = row["peak_memory_bytes"]
                    if (
                        isinstance(peak, (int, float))
                        and not isinstance(peak, bool)
                        and math.isfinite(peak)
                        and peak > 0
                    ):
                        weight = 0.5 ** (age_days(row["finalized_at"]) / RAM_HALF_LIFE_DAYS)
                        mem_samples.append((float(peak), weight, bool(row["oom_killed"])))
                if mem_samples:
                    latest_oom = next((sample for sample in mem_samples if sample[2]), None)
                    if len(mem_samples) >= MIN_SAMPLES:
                        quantile_ram = weighted_quantile(
                            [(peak, weight) for peak, weight, _ in mem_samples],
                            RAM_QUANTILE,
                        )
                        if latest_oom is not None and (
                            mem_samples[0][2] or latest_oom[0] >= quantile_ram
                        ):
                            bumped = latest_oom[0] * OOM_BUMP_MULTIPLIER
                            learned_ram = int(round(max(quantile_ram, bumped)))
                            notes.append(
                                f"oom_bump({level_name}: {OOM_BUMP_MULTIPLIER:g}x "
                                f"{format_bytes(int(round(latest_oom[0])))})"
                            )
                        else:
                            learned_ram = int(round(quantile_ram))
                    elif latest_oom is not None:
                        # Confirmed OOM kill bypasses min_samples smoothing (ADR 0028 §1).
                        learned_ram = int(round(latest_oom[0] * OOM_BUMP_MULTIPLIER))
                        notes.append(
                            f"oom_bump({level_name}: {OOM_BUMP_MULTIPLIER:g}x "
                            f"{format_bytes(int(round(latest_oom[0])))})"
                        )

            if learned_cpu is None:
                cpu_samples: list[tuple[float, float]] = []
                for row in rows:
                    peak = row["peak_cpu_cores"]
                    if (
                        isinstance(peak, (int, float))
                        and not isinstance(peak, bool)
                        and math.isfinite(peak)
                        and peak > 0
                    ):
                        weight = 0.5 ** (age_days(row["finalized_at"]) / CPU_HALF_LIFE_DAYS)
                        cpu_samples.append((float(peak), weight))
                if len(cpu_samples) >= MIN_SAMPLES:
                    learned_cpu = round(weighted_quantile(cpu_samples, CPU_QUANTILE), 3)

    return learned_ram, learned_cpu, notes


def resolve_demand(
    config: Config,
    key: DemandKey,
    *,
    database: Database | None = None,
    explicit: Mapping[str, Any] | None = None,
    priority: str | None = None,
    background: bool = False,
    total_ram_bytes: int | None = None,
    cpu_count: int | None = None,
    now: datetime | None = None,
) -> ResolvedDemand:
    """Resolve and freeze a job's demand vector, provenance, and priority at enqueue."""
    resolved_priority = resolve_priority(
        key.job_class, priority=priority, background=background, config=config
    )
    total_ram, usable_ram, load1_max, cores = box_usable_capacity(
        config, total_ram_bytes=total_ram_bytes, cpu_count=cpu_count
    )
    default_ram, default_cpu = cold_start_demand(
        key.job_class, total_ram_bytes=total_ram, cores=cores
    )

    if explicit is not None:
        validated = validate_explicit_demand(explicit)
        _check_explicit_capacity(
            validated,
            config=config,
            total_ram=total_ram,
            usable_ram=usable_ram,
            load1_max=load1_max,
        )
        notes: list[str] = []
        if "ram_bytes" in validated and "cpu_cores" in validated:
            demand: dict[str, Any] = {
                "ram_bytes": validated["ram_bytes"],
                "cpu_cores": validated["cpu_cores"],
            }
        else:
            learned_ram = learned_cpu = None
            if database is not None:
                learned_ram, learned_cpu, learned_notes = estimate_learned_demand(
                    database, key, now=now
                )
                notes.extend(learned_notes)
            fb_ram = learned_ram if learned_ram is not None else default_ram
            fb_cpu = learned_cpu if learned_cpu is not None else default_cpu
            if "ram_bytes" not in validated and learned_ram is None:
                notes.append(f"ram_bytes defaulted to cold-start ({format_bytes(default_ram)})")
            if "cpu_cores" not in validated and learned_cpu is None:
                notes.append(f"cpu_cores defaulted to cold-start ({default_cpu:g})")
            fb_ram, fb_cpu = _clamp_non_explicit(
                fb_ram, fb_cpu, usable_ram=usable_ram, load1_max=load1_max, notes=notes
            )
            demand = {
                "ram_bytes": validated.get("ram_bytes", fb_ram),
                "cpu_cores": validated.get("cpu_cores", fb_cpu),
            }
        if "store_connections" in validated:
            demand["store_connections"] = validated["store_connections"]
        return ResolvedDemand(
            demand=demand,
            source="explicit",
            priority=resolved_priority,
            note="; ".join(notes) if notes else None,
        )

    notes = []
    learned_ram = learned_cpu = None
    if database is not None:
        learned_ram, learned_cpu, learned_notes = estimate_learned_demand(database, key, now=now)
        notes.extend(learned_notes)
    source = "learned" if (learned_ram is not None or learned_cpu is not None) else "default"
    if source == "learned" and learned_ram is None:
        notes.append(
            f"ram_bytes defaulted to cold-start ({format_bytes(default_ram)}; "
            "insufficient RAM samples)"
        )
    if source == "learned" and learned_cpu is None:
        notes.append(
            f"cpu_cores defaulted to cold-start ({default_cpu:g}; insufficient CPU samples)"
        )
    raw_ram = learned_ram if learned_ram is not None else default_ram
    raw_cpu = learned_cpu if learned_cpu is not None else default_cpu
    ram_bytes, cpu_cores = _clamp_non_explicit(
        raw_ram, raw_cpu, usable_ram=usable_ram, load1_max=load1_max, notes=notes
    )
    return ResolvedDemand(
        demand={"ram_bytes": ram_bytes, "cpu_cores": cpu_cores},
        source=source,
        priority=resolved_priority,
        note="; ".join(notes) if notes else None,
    )


def resolve_shared_claim_demand(
    config: Config,
    job_class: str,
    *,
    demand: Mapping[str, Any] | None = None,
    demand_source: str | None = None,
    priority: str | None = None,
    total_ram_bytes: int | None = None,
    cpu_count: int | None = None,
) -> ResolvedDemand:
    """Resolve demand for an incoming shared claim on the box daemon (ADR 0017 + ADR 0028)."""
    resolved_priority = resolve_priority(job_class, priority=priority, config=config)
    total_ram, usable_ram, load1_max, cores = box_usable_capacity(
        config, total_ram_bytes=total_ram_bytes, cpu_count=cpu_count
    )
    default_ram, default_cpu = cold_start_demand(job_class, total_ram_bytes=total_ram, cores=cores)
    notes: list[str] = []

    if demand is None:
        ram_bytes, cpu_cores = _clamp_non_explicit(
            default_ram, default_cpu, usable_ram=usable_ram, load1_max=load1_max, notes=notes
        )
        return ResolvedDemand(
            demand={"ram_bytes": ram_bytes, "cpu_cores": cpu_cores},
            source="default",
            priority=resolved_priority,
            note="; ".join(notes) if notes else None,
        )

    validated = validate_explicit_demand(demand)
    _check_store_connections(validated, config=config)
    source = demand_source or "explicit"
    if source not in VALID_DEMAND_SOURCES:
        raise DemandError(
            f"demand_source must be explicit, learned, or default (got {source!r}); "
            "next: omit demand_source or supply one of explicit, learned, default"
        )
    if source == "explicit":
        _check_explicit_capacity(
            validated,
            config=config,
            total_ram=total_ram,
            usable_ram=usable_ram,
            load1_max=load1_max,
        )
        fb_ram, fb_cpu = _clamp_non_explicit(
            default_ram, default_cpu, usable_ram=usable_ram, load1_max=load1_max, notes=notes
        )
        resolved_vector: dict[str, Any] = {
            "ram_bytes": validated.get("ram_bytes", fb_ram),
            "cpu_cores": validated.get("cpu_cores", fb_cpu),
        }
    else:
        raw_ram = validated.get("ram_bytes", default_ram)
        raw_cpu = validated.get("cpu_cores", default_cpu)
        clamped_ram, clamped_cpu = _clamp_non_explicit(
            raw_ram, raw_cpu, usable_ram=usable_ram, load1_max=load1_max, notes=notes
        )
        resolved_vector = {"ram_bytes": clamped_ram, "cpu_cores": clamped_cpu}
    if "store_connections" in validated:
        resolved_vector["store_connections"] = validated["store_connections"]
    return ResolvedDemand(
        demand=resolved_vector,
        source=source,
        priority=resolved_priority,
        note="; ".join(notes) if notes else None,
    )
