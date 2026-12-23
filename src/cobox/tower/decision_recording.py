"""Bounded admission evidence, written outside the admission path."""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import subprocess
import threading
from collections import Counter
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Any

from cobox.core import attempts
from cobox.core.version import git_revision, installation_origin

LOGGER = logging.getLogger(__name__)
INPUT_SCHEMA = 4
# Starting retention and size bounds. Expiry bounds the guardrail history.
RETENTION = timedelta(days=30)
MAX_ROWS = 200_000
MAX_INPUT_BYTES = 256 * 1024
MAX_PENDING = 64
MAX_QUEUED_JOBS = 1024
MAX_ACTIVE_JOBS = 1024


def extract_box_pressure(readings: Mapping[str, Any] | None) -> dict[str, float | None]:
    """Extract inline box PSI avg10 readings from the current resource sampler snapshot."""
    box = readings.get("box") if isinstance(readings, Mapping) else None
    raw = box.get("pressure") if isinstance(box, Mapping) else None
    result: dict[str, float | None] = {}
    for resource in ("cpu", "memory", "io"):
        entry = raw.get(resource) if isinstance(raw, Mapping) else None
        some = entry.get("some") if isinstance(entry, Mapping) else None
        avg10 = some.get("avg10") if isinstance(some, Mapping) else None
        result[f"{resource}_some10"] = (
            float(avg10)
            if isinstance(avg10, (int, float)) and not isinstance(avg10, bool)
            else None
        )
    return result


@lru_cache(maxsize=1)
def recording_revision():
    try:
        return git_revision(installation_origin())
    except Exception:
        # Editable validation still names its commit; the source digest fences dirty code.
        try:
            return subprocess.run(
                ["git", "-C", str(Path(__file__).parent), "rev-parse", "HEAD"],
                capture_output=True,
                text=True,
                check=True,
                timeout=2,
            ).stdout.strip()
        except Exception:
            return None


@lru_cache(maxsize=1)
def decision_digest():
    return hashlib.sha256(Path(__file__).with_name("decisions.py").read_bytes()).hexdigest()


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


class DecisionRecorder:
    def __init__(self, database):
        self.database = database
        self._pending = threading.BoundedSemaphore(MAX_PENDING)
        self._gaps = Counter()
        self._gap_lock = threading.Lock()

    def record(self, kind, inputs, outcome):
        if not self._pending.acquire(blocking=False):
            with self._gap_lock:
                self._gaps[kind] += 1
            LOGGER.error("admission recording queue full; kind=%s", kind)
            return
        if len(inputs.get("queued") or []) > MAX_QUEUED_JOBS:
            inputs = inputs | dict(queued=None, unavailable="queue_size_limit")
        if len(inputs.get("active_jobs") or []) > MAX_ACTIVE_JOBS:
            inputs = inputs | dict(
                active_jobs=None, active_jobs_unavailable="active_jobs_size_limit"
            )
        with self._gap_lock:
            gaps = dict(self._gaps)
            self._gaps.clear()
        inputs = inputs | dict(recording_gaps=gaps)
        try:
            accepted = attempts.submit(
                self.database, self._write_pending, kind, inputs, outcome, maintenance=True
            )
        except Exception:
            self._pending.release()
            with self._gap_lock:
                self._gaps.update(gaps)
                self._gaps[kind] += 1
            raise
        if not accepted:
            self._pending.release()
            with self._gap_lock:
                self._gaps.update(gaps)
                self._gaps[kind] += 1

    def _write_pending(self, *args):
        # Lock retries keep the bounded slot until the existing writer commits.
        try:
            self._write(*args)
        except Exception as error:
            if isinstance(error, sqlite3.OperationalError) and (
                "locked" in str(error) or "busy" in str(error)
            ):
                raise
            with self._gap_lock:
                self._gaps.update(args[1].get("recording_gaps", {}))
                self._gaps[args[0]] += 1
            self._pending.release()
            raise
        self._pending.release()

    def _write(self, kind, inputs, outcome):
        inputs = dict(inputs)
        context = inputs.pop("_context", {}) | {"recording_gaps": inputs.pop("recording_gaps", {})}
        if "queued" in context:
            context["queue_ids"] = [job["id"] for job in context.pop("queued")]
        inputs["schema"] = INPUT_SCHEMA
        inputs["revision"] = recording_revision()
        config_keys = (
            ("slots", "ceilings", "classes") if "classes" in inputs else ("slots", "ceilings")
        )
        inputs["config_version"] = digest({key: inputs[key] for key in config_keys})
        inputs["decision_digest"] = decision_digest()
        readings = inputs["readings"] or {}
        if "pressure" not in inputs:
            inputs["pressure"] = extract_box_pressure(readings)
        inputs["readings"] = {
            key: readings.get(key) for key in ("sample_id", "observed_at", "unavailable")
        }
        payload = json.dumps(inputs, sort_keys=True)
        if len(payload.encode()) + len(json.dumps(context).encode()) > MAX_INPUT_BYTES:
            LOGGER.error("admission input exceeds size bound; kind=%s", kind)
            payload = json.dumps(
                {
                    **{
                        key: inputs[key]
                        for key in (
                            "schema",
                            "clock",
                            "revision",
                            "config_version",
                            "decision_digest",
                        )
                    },
                    "unavailable": "size_limit",
                    "recording_gaps": context.pop("recording_gaps"),
                }
            )
            context = {}
        input_id = hashlib.sha256(payload.encode()).hexdigest()
        cutoff = (datetime.now(UTC) - RETENTION).isoformat().replace("+00:00", "Z")
        with self.database.transaction(timeout=0.01) as connection:
            connection.execute(
                "INSERT OR IGNORE INTO decision_recording_state(id, started_at) VALUES(1,?)",
                (inputs["clock"],),
            )
            connection.execute(
                "INSERT OR IGNORE INTO decision_input(id, ts, message) VALUES(?,?,?)",
                (input_id, inputs["clock"], payload),
            )
            cursor = connection.execute(
                "INSERT INTO decision_record(ts, kind, input_id, outcome, context) "
                "VALUES(?,?,?,?,?)",
                (
                    inputs["clock"],
                    kind,
                    input_id,
                    json.dumps(outcome, sort_keys=True),
                    json.dumps(context, sort_keys=True),
                ),
            )
            capped = connection.execute(
                "SELECT MAX(ts), COUNT(*) FROM decision_record WHERE id<=? AND ts>=?",
                (cursor.lastrowid - MAX_ROWS, cutoff),
            ).fetchone()
            if capped[1]:
                LOGGER.error(
                    "decision row cap shortens retention; lost=%s through=%s", *reversed(capped)
                )
                connection.execute(
                    "UPDATE decision_recording_state SET capped_through=?, "
                    "capped_count=capped_count+? WHERE id=1",
                    (capped[0], capped[1]),
                )
            expired = connection.execute(
                "DELETE FROM decision_record WHERE ts<? OR id<=? RETURNING input_id",
                (cutoff, cursor.lastrowid - MAX_ROWS),
            ).fetchall()
            connection.executemany(
                "DELETE FROM decision_input WHERE id=? AND NOT EXISTS "
                "(SELECT 1 FROM decision_record WHERE input_id=decision_input.id)",
                [(row[0],) for row in expired],
            )
