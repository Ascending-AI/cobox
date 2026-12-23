"""Bounded diagnostic readings; none of these values participates in admission."""

from __future__ import annotations

import json
import logging
import math
import os
import subprocess
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

from cobox.core.models import parse_duration, timestamp
from cobox.core.resource_usage import (
    SHARED_HOLD_MARKER,
    number,
    pressure,
    read_stop_outcome,
    read_text,
    unit_loaded,
    unit_usage,
)

LOGGER = logging.getLogger(__name__)
MAX_JOBS = 64
MAX_SAMPLE_BYTES = 64 * 1024
MAX_CYCLE_SECONDS = 2.0


def accumulate(previous: dict, reading: dict, *, max_gap: float, final: bool = False) -> dict:
    result = dict(previous)
    result.setdefault("cpu_seconds", None)
    result.setdefault("cpu_peak_cores", None)
    result.setdefault("memory_peak_bytes", None)
    result.setdefault("memory_byte_seconds", None)
    result.setdefault("memory_observed_seconds", 0.0)
    result.setdefault("memory_anon_peak_bytes", None)
    result.setdefault("memory_anon_byte_seconds", None)
    result.setdefault("memory_anon_observed_seconds", 0.0)
    result.setdefault("memory_oom_kill", None)
    result.setdefault("samples", 0)
    result.setdefault("missing_samples", 0)
    last = result.get("last") or {}
    cpu = reading.get("cpu_seconds")
    if cpu is not None:
        carry = result.get("cpu_carry_seconds", 0.0)
        if result.get("cpu_identity") and result["cpu_identity"] != reading.get("identity"):
            carry = result["cpu_seconds"] or 0.0
        result["cpu_identity"] = reading.get("identity")
        result["cpu_carry_seconds"] = carry
        result["cpu_seconds"] = carry + cpu
    memory = reading.get("memory_bytes")
    peak = reading.get("memory_peak_bytes")
    for value in (memory, peak):
        if value is not None:
            result["memory_peak_bytes"] = max(result["memory_peak_bytes"] or 0, value)
    anon = reading.get("memory_anon_bytes")
    if not final and anon is not None:
        result["memory_anon_peak_bytes"] = max(result["memory_anon_peak_bytes"] or 0, anon)
    oom_kill = reading.get("memory_oom_kill")
    if isinstance(oom_kill, (int, float)) and not isinstance(oom_kill, bool) and oom_kill >= 0:
        previous_oom = result.get("memory_oom_kill")
        result["memory_oom_kill"] = (
            max(int(previous_oom), int(oom_kill)) if previous_oom is not None else int(oom_kill)
        )
    elapsed = (reading.get("monotonic") or 0) - (last.get("monotonic") or 0)
    continuous = (
        last.get("identity") is not None
        and last.get("identity") == reading.get("identity")
        and 0 < elapsed <= max_gap
    )
    if continuous:
        if (
            not final
            and cpu is not None
            and last.get("cpu_seconds") is not None
            and cpu >= last["cpu_seconds"]
        ):
            result["cpu_peak_cores"] = max(
                result["cpu_peak_cores"] or 0, (cpu - last["cpu_seconds"]) / elapsed
            )
        if memory is not None and last.get("memory_bytes") is not None:
            result["memory_byte_seconds"] = (result["memory_byte_seconds"] or 0) + (
                memory + last["memory_bytes"]
            ) / 2 * elapsed
            result["memory_observed_seconds"] += elapsed
        if not final and anon is not None and last.get("memory_anon_bytes") is not None:
            result["memory_anon_byte_seconds"] = (result["memory_anon_byte_seconds"] or 0) + (
                anon + last["memory_anon_bytes"]
            ) / 2 * elapsed
            result["memory_anon_observed_seconds"] += elapsed
    if cpu is None or memory is None:
        result["missing_samples"] += 1
    result["samples"] += 1
    result["last"] = reading
    return result


def probe_availability(value):
    """Keep missing probes and job membership, without their gauges or clocks."""
    if isinstance(value, dict):
        return {
            key: probe_availability(item)
            for key, item in value.items()
            if not key.endswith("_at") and key != "monotonic"
        }
    if isinstance(value, list):
        return [probe_availability(item) for item in value]
    return value is not None


def history_key(record):
    return dict(
        ceilings=record.get("ceilings"),
        classes=record.get("classes"),
        slots=record.get("slots"),
        unavailable=record.get("unavailable"),
        probes=probe_availability({key: record.get(key) for key in ("box", "shared", "jobs")}),
    )


class ResourceSampler:
    def __init__(self, ledger, config, snapshot):
        self.ledger = ledger
        self.config = config
        self._snapshot = snapshot
        self._inputs = None
        self._latest = None
        self._stop = threading.Event()
        self._thread = None
        self._cursor = ""
        self._active_cursor = ""
        self._sweep_cursor = ""
        self._persisted = None
        self._persist_key = None
        self._persisted_at = 0.0

    def snapshot(self):
        # Preserve the existing ceiling probes and their freshness semantics.
        return self._snapshot()

    def observe(self, snapshot, config):
        self.config = config
        self._inputs = dict(
            shared={
                key: value
                for key, value in snapshot.as_dict().items()
                if key not in {"cores", "load1", "mem_available_bytes", "observed_at"}
            },
            ceilings=config.ceilings.as_dict(),
            classes=config.classes.as_dict(),
            slots=config.classes.compatibility_slots(),
        )

    def current(self) -> dict:
        latest = self._latest
        if (
            latest is None
            or time.monotonic() - latest[0] > 2 * self.config.readings.interval_seconds
        ):
            return dict(schema=1, observed_at=None, box=None)
        record = latest[1]
        return {
            key: record.get(key)
            for key in ("schema", "observed_at", "box", "sample_id", "unavailable")
        }

    def current_job_memory(self) -> dict[str, int]:
        """Latest sampled cgroup memory.current bytes per active job, without blocking."""
        latest = self._latest
        if (
            latest is None
            or time.monotonic() - latest[0] > 2 * self.config.readings.interval_seconds
        ):
            return {}
        jobs = latest[1].get("jobs")
        if not isinstance(jobs, dict):
            return {}
        result: dict[str, int] = {}
        for job_id, reading in jobs.items():
            if not isinstance(reading, dict):
                continue
            memory = reading.get("memory_bytes")
            if isinstance(memory, (int, float)) and not isinstance(memory, bool) and memory >= 0:
                result[job_id] = int(memory)
        return result

    def start(self):
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="cobox-resource-sampler", daemon=True
        )
        self._thread.start()

    def stop(self):
        self._stop.set()

    def _run(self):
        while not self._stop.is_set():
            started = time.monotonic()
            try:
                self.sample()
            except Exception:  # noqa: BLE001 - diagnostics must not affect admission
                self._latest = None
                LOGGER.warning("resource sampling failed; readings unknown", exc_info=True)
                try:
                    self._publish(dict(schema=1, observed_at=timestamp(), box=None), started)
                    self._latest = None
                except Exception:  # noqa: BLE001 - retry ledger writes at the next interval
                    LOGGER.warning("could not persist unknown resource reading", exc_info=True)
            self._stop.wait(
                max(1.0, self.config.readings.interval_seconds - (time.monotonic() - started))
            )

    def box(self):
        memory_total = memory_available = None
        for line in (read_text(Path("/proc/meminfo")) or "").splitlines():
            fields = line.split()
            if len(fields) >= 2 and fields[0] in {"MemTotal:", "MemAvailable:"}:
                value = number(fields[1])
                value = value * 1024 if value is not None else None
                if fields[0] == "MemTotal:":
                    memory_total = value
                else:
                    memory_available = value
        try:
            disk = os.statvfs(self.config.state_dir)
            disk_free = disk.f_bavail * disk.f_frsize
        except OSError:
            disk_free = None
        counters = None
        text = read_text(Path("/proc/stat"))
        if text:
            parts = text.splitlines()[0].split()
            if parts and parts[0] == "cpu":
                counters = [number(value) for value in parts[1:]]
        load = (read_text(Path("/proc/loadavg")) or "").split()
        return dict(
            load1=number(load[0]) if load else None,
            cpu_ticks=counters,
            cpu_ticks_per_second=os.sysconf("SC_CLK_TCK"),
            cores=os.cpu_count(),
            memory_total_bytes=memory_total,
            memory_available_bytes=memory_available,
            disk_free_bytes=disk_free,
            pressure={
                name: pressure(Path("/proc/pressure") / name) for name in ("cpu", "memory", "io")
            },
        )

    def sample(self):
        started = time.monotonic()
        observed = timestamp()
        record = dict(schema=1, observed_at=observed, box=self.box(), **(self._inputs or {}))
        record["jobs"] = {}
        columns = (
            "SELECT j.id, j.class AS job_class, j.state, j.argv, j.unit_name, j.log_path, "
            "j.end_reason, j.error, "
            "COALESCE(j.demand_app, d.app, "
            "  (SELECT f.app FROM fixture f WHERE f.job_id=j.id LIMIT 1)) AS app, "
            "COALESCE(j.demand_kind, "
            "  (SELECT a.kind FROM attempt_job aj JOIN attempt a ON a.id=aj.attempt_id "
            "   WHERE aj.job_id=j.id ORDER BY a.received_at DESC LIMIT 1)) AS work_kind, "
            "COALESCE(j.demand_target, "
            "  (SELECT f.corpus FROM fixture f WHERE f.job_id=j.id LIMIT 1), "
            "  (SELECT a.recipe FROM attempt_job aj JOIN attempt a ON a.id=aj.attempt_id "
            "   WHERE aj.job_id=j.id ORDER BY a.received_at DESC LIMIT 1)) AS recipe_or_target, "
            "u.usage, u.finalized "
        )
        join = (
            "FROM job j "
            "LEFT JOIN job_usage u ON j.id=u.job_id "
            "LEFT JOIN deployment d ON d.instance=j.deployment_instance "
        )
        with self.ledger.database.transaction() as connection:
            active = connection.execute(
                columns + join + "WHERE j.state IN ('launching', 'running') "
                "ORDER BY CASE WHEN j.id>? THEN 0 ELSE 1 END, j.id LIMIT ?",
                (self._active_cursor, MAX_JOBS),
            ).fetchall()
            pending_limit = max(0, MAX_JOBS - len(active))
            pending = connection.execute(
                columns
                + join
                + "WHERE j.claim_tombstone=0 AND j.state NOT IN ('queued', 'launching', 'running') "
                "AND (u.finalized IS NULL OR u.finalized=0) "
                "AND j.id>? ORDER BY j.id LIMIT ?",
                (self._cursor, pending_limit),
            ).fetchall()
            sweep_limit = pending_limit - len(pending)
            sweep = connection.execute(
                columns
                + join
                + "WHERE j.claim_tombstone=0 AND j.state NOT IN ('queued', 'launching', 'running') "
                "AND u.finalized=1 AND j.id>? ORDER BY j.id LIMIT ?",
                (self._sweep_cursor, sweep_limit),
            ).fetchall()
        for rows, cursor, limit in (
            (active, "_active_cursor", MAX_JOBS),
            (pending, "_cursor", pending_limit),
            (sweep, "_sweep_cursor", sweep_limit),
        ):
            for row in rows:
                if time.monotonic() - started > MAX_CYCLE_SECONDS:
                    break
                self._sample_job(row, observed, record)
                setattr(self, cursor, row["id"])
            else:
                if len(rows) < limit:
                    setattr(self, cursor, "")
        if len(json.dumps(record).encode()) > MAX_SAMPLE_BYTES:
            record = dict(schema=1, observed_at=observed, box=None, unavailable="size_limit")
        self._publish(record, started)

    def _publish(self, record, started):
        settings = self.config.readings
        # Ceilings, slots, availability and sampled job membership force history
        # rows; the coarse interval retains changing gauges.
        key = history_key(record)
        if (
            key != self._persist_key
            or started - self._persisted_at >= settings.persist_interval_seconds
        ):
            sample_id = self._persist(record)
            self._persisted = {**record, "sample_id": sample_id}
            self._persist_key = key
            self._persisted_at = started
        # Keep the latest cycle's evidence, with the nearest persisted history
        # row as context rather than the source of its gauges or timestamp.
        self._latest = (started, {**record, "sample_id": self._persisted["sample_id"]})

    def _sample_job(self, row, observed, record):
        terminal = row["state"] in {"succeeded", "failed", "cancelled"}
        final_path = Path(row["log_path"]).with_suffix(".usage") if row["log_path"] else None
        if row["finalized"]:
            # A hook can arrive after the bounded grace; sweep those files too.
            if final_path:
                final_path.unlink(missing_ok=True)
                final_path.with_suffix(".usage.new").unlink(missing_ok=True)
            return
        had_final = False
        try:
            previous = json.loads(row["usage"]) if row["usage"] else {}
            finalized = False
            seen = previous.get("terminal_seen_at", observed)
            if terminal:
                elapsed = (
                    datetime.fromisoformat(observed) - datetime.fromisoformat(seen)
                ).total_seconds()
                try:
                    loaded = bool(row["unit_name"]) and unit_loaded(row["unit_name"])
                except (OSError, subprocess.SubprocessError):
                    loaded = True
                finalized = not loaded or elapsed >= self.config.readings.final_grace_seconds
            # Check collection before reading the file: an unloaded unit has
            # already run stop-post. Never delete a hook file arriving mid-probe.
            had_final = final_path is not None and final_path.exists()
            final_text = read_text(final_path) if had_final else None
            try:
                reading = (
                    json.loads(final_text)
                    if final_text is not None
                    else unit_usage(row["unit_name"])
                    if row["unit_name"] and not previous.get("final_counters")
                    else {}
                )
                if not isinstance(reading, dict):
                    reading = {}
            except (OSError, ValueError, TypeError, subprocess.SubprocessError):
                reading = {}
            usage = (
                dict(previous)
                if previous.get("final_counters") and final_text is None
                else accumulate(
                    previous,
                    reading,
                    max_gap=2 * self.config.readings.interval_seconds,
                    final=final_text is not None,
                )
            )
            record["jobs"][row["id"]] = reading
            argv = json.loads(row["argv"])
            usage["kind"] = (
                "shared_hold"
                if len(argv) > 3 and argv[:2] == ["/bin/sh", "-c"] and argv[3] == SHARED_HOLD_MARKER
                else "workload"
            )
            usage["final_counters"] = previous.get("final_counters", False) or (
                final_text is not None and bool(reading)
            )
            if terminal:
                usage["terminal_seen_at"] = seen
            oom_killed = self._classify_oom_killed(row, usage, terminal=terminal)
            raw_peak_mem = usage.get("memory_peak_bytes")
            peak_memory_bytes = (
                int(round(raw_peak_mem))
                if isinstance(raw_peak_mem, (int, float))
                and not isinstance(raw_peak_mem, bool)
                and math.isfinite(raw_peak_mem)
                and raw_peak_mem >= 0
                else None
            )
            raw_peak_cpu = usage.get("cpu_peak_cores")
            peak_cpu_cores = (
                float(raw_peak_cpu)
                if isinstance(raw_peak_cpu, (int, float))
                and not isinstance(raw_peak_cpu, bool)
                and math.isfinite(raw_peak_cpu)
                and raw_peak_cpu >= 0
                else None
            )
            finalized_at = observed if finalized else None
            with self.ledger.database.transaction() as connection:
                connection.execute(
                    "INSERT INTO job_usage("
                    "job_id, updated_at, finalized, usage, "
                    "oom_killed, job_class, app, work_kind, recipe_or_target, "
                    "peak_memory_bytes, peak_cpu_cores, finalized_at, usage_kind"
                    ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(job_id) DO UPDATE SET updated_at=excluded.updated_at, "
                    "finalized=excluded.finalized, usage=excluded.usage, "
                    "oom_killed=COALESCE(excluded.oom_killed, job_usage.oom_killed), "
                    "job_class=COALESCE(excluded.job_class, job_usage.job_class), "
                    "app=COALESCE(excluded.app, job_usage.app), "
                    "work_kind=COALESCE(excluded.work_kind, job_usage.work_kind), "
                    "recipe_or_target=COALESCE("
                    "excluded.recipe_or_target, job_usage.recipe_or_target), "
                    "peak_memory_bytes=COALESCE("
                    "excluded.peak_memory_bytes, job_usage.peak_memory_bytes), "
                    "peak_cpu_cores=COALESCE(excluded.peak_cpu_cores, job_usage.peak_cpu_cores), "
                    "finalized_at=COALESCE(job_usage.finalized_at, excluded.finalized_at), "
                    "usage_kind=COALESCE(excluded.usage_kind, job_usage.usage_kind)",
                    (
                        row["id"],
                        observed,
                        int(finalized),
                        json.dumps(usage),
                        oom_killed,
                        row["job_class"],
                        row["app"],
                        row["work_kind"],
                        row["recipe_or_target"],
                        peak_memory_bytes,
                        peak_cpu_cores,
                        finalized_at,
                        usage["kind"],
                    ),
                )
            if had_final:
                final_path.unlink(missing_ok=True)
        except (OSError, ValueError, TypeError, subprocess.SubprocessError):
            LOGGER.warning("job usage unavailable for %s", row["id"])

    def _classify_oom_killed(self, row, usage: dict, *, terminal: bool) -> int | None:
        """Confirm cgroup OOM kills or unrecorded-intent external SIGKILL (never raw exit alone)."""
        oom_counter = usage.get("memory_oom_kill")
        if isinstance(oom_counter, int) and not isinstance(oom_counter, bool) and oom_counter > 0:
            return 1
        stop_outcome = None
        if terminal and row["log_path"]:
            try:
                stop_outcome = read_stop_outcome(Path(row["log_path"]))
            except (OSError, ValueError):
                stop_outcome = None
        if stop_outcome and stop_outcome.get("service_result") == "oom-kill":
            return 1
        if isinstance(oom_counter, int) and not isinstance(oom_counter, bool):
            # Cgroup OOM counters are available and reported zero kills.
            return 0
        if not terminal:
            return None
        cobox_stopped = (
            row["state"] == "cancelled"
            or row["end_reason"] == "stopped_by_cobox"
            or bool(self.ledger.job_stop_reason(row["id"]))
        )
        if cobox_stopped:
            return 0
        if (
            stop_outcome
            and stop_outcome.get("exit_code") == "killed"
            and stop_outcome.get("exit_status") in {"9", "KILL", "SIGKILL"}
        ):
            return 1
        if row["end_reason"] == "stopped_externally" and "SIGKILL" in (row["error"] or ""):
            return 1
        return 0

    def _persist(self, record):
        settings = self.config.readings
        cutoff = datetime.now(UTC) - parse_duration(settings.retention)
        with self.ledger.database.transaction() as connection:
            cursor = connection.execute(
                "INSERT INTO resource_sample(ts, subject, message) VALUES(?,?,?)",
                (record["observed_at"], self.config.require_daemon_id(), json.dumps(record)),
            )
            sample_id = cursor.lastrowid
            connection.execute(
                "DELETE FROM resource_sample WHERE ts<?",
                (cutoff.isoformat().replace("+00:00", "Z"),),
            )
            # Monotonic ids allow an indexed trim without scanning the retained
            # history on every insert. Gaps from age expiry are harmless.
            connection.execute(
                "DELETE FROM resource_sample WHERE id<=?",
                (sample_id - settings.max_rows,),
            )
        return sample_id
