"""Read systemd job cgroup accounting, including before unit collection."""

from __future__ import annotations

import json
import math
import os
import sys
import time
from contextlib import suppress
from pathlib import Path

from cobox.core import shell

CGROUP_ROOT = Path("/sys/fs/cgroup")
SHARED_HOLD_MARKER = "cobox-shared-hold"


def read_text(path: Path) -> str | None:
    try:
        with path.open() as stream:
            return stream.read(16 * 1024)
    except (OSError, UnicodeError):
        return None


def number(value: str | None) -> float | None:
    try:
        parsed = float(value)
        return parsed if math.isfinite(parsed) and parsed >= 0 else None
    except (TypeError, ValueError):
        return None


def pressure(path: Path) -> dict | None:
    text = read_text(path)
    if text is None:
        return None
    try:
        result = {}
        for line in text.splitlines():
            kind, *fields = line.split()
            values = dict(field.split("=", 1) for field in fields)
            result[kind] = {
                key: number(values.get(key)) for key in ("avg10", "avg60", "avg300", "total")
            }
        return result or None
    except ValueError:
        return None


def cgroup_usage(path: Path, *, root: Path = CGROUP_ROOT) -> dict:
    result = dict(
        cpu_seconds=None,
        memory_bytes=None,
        memory_peak_bytes=None,
        memory_anon_bytes=None,
        memory_file_bytes=None,
        memory_oom_kill=None,
        identity=None,
        memory_pressure=None,
        monotonic=time.monotonic(),
    )
    path = path.resolve()
    if not path.is_relative_to(root.resolve()) or path == root.resolve():
        return result
    try:
        result["identity"] = (
            f"{read_text(Path('/proc/sys/kernel/random/boot_id'))}:{path.stat().st_ino}"
        )
    except OSError:
        return result
    counters = read_text(path / "cpu.stat") or ""
    for line in counters.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == "usage_usec":
            value = number(parts[1])
            result["cpu_seconds"] = value / 1e6 if value is not None else None
    result["memory_bytes"] = number(read_text(path / "memory.current"))
    result["memory_peak_bytes"] = number(read_text(path / "memory.peak"))
    for line in (read_text(path / "memory.stat") or "").splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] in {"anon", "file"}:
            result[f"memory_{parts[0]}_bytes"] = number(parts[1])
    oom_events = read_text(path / "memory.events")
    if oom_events is not None:
        oom_kill = None
        for line in oom_events.splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0] in {"oom_kill", "oom_group_kill"}:
                value = number(parts[1])
                if value is not None:
                    oom_kill = max(oom_kill or 0, int(value))
        result["memory_oom_kill"] = oom_kill
    result["memory_pressure"] = pressure(path / "memory.pressure")
    return result


def unit_usage(unit: str) -> dict:
    result = shell.run(
        ["systemctl", "--user", "show", "-p", "ControlGroup", "--value", unit], timeout=1
    )
    group = result.stdout.strip()
    if result.returncode or not group.startswith("/") or not group.endswith(".service"):
        return {}
    return cgroup_usage(CGROUP_ROOT / group.lstrip("/"))


def pid_memory_current(
    pid: int | None,
    *,
    unit_name: str | None = None,
    proc_root: Path = Path("/proc"),
    cgroup_root: Path = CGROUP_ROOT,
) -> int | None:
    """Read memory.current for a process's systemd service cgroup without spawning systemctl."""
    if not pid or pid <= 0:
        return None
    text = read_text(proc_root / str(pid) / "cgroup")
    if not text:
        return None
    group = next((line[3:].strip() for line in text.splitlines() if line.startswith("0::")), "")
    if not group or not group.startswith("/"):
        return None
    if unit_name:
        expected = unit_name if unit_name.endswith(".service") else f"{unit_name}.service"
        if Path(group).name != expected:
            return None
    root = cgroup_root.resolve()
    path = (root / group.lstrip("/")).resolve()
    if not path.is_relative_to(root) or path == root:
        return None
    value = number(read_text(path / "memory.current"))
    return int(value) if value is not None else None


def unit_loaded(unit: str) -> bool:
    result = shell.run(
        ["systemctl", "--user", "show", "-p", "LoadState", "--value", unit], timeout=1
    )
    # Errors are unknown, so allow the bounded grace rather than finalize early.
    return result.returncode != 0 or result.stdout.strip() not in {
        "not-found",
        "LoadState=not-found",
    }


def stop_outcome_path(log_path: Path) -> Path:
    """Sidecar JSON file where ExecStopPost records systemd's stop outcome."""
    return log_path.with_suffix(".stop.json")


def capture_stop_outcome(path: Path) -> dict[str, str | None] | None:
    """Atomically write systemd's SERVICE_RESULT/EXIT_CODE/EXIT_STATUS beside the job log."""
    service_result = os.environ.get("SERVICE_RESULT")
    exit_code = os.environ.get("EXIT_CODE")
    exit_status = os.environ.get("EXIT_STATUS")
    if service_result is None and exit_code is None and exit_status is None:
        return None
    payload = {
        "service_result": service_result,
        "exit_code": exit_code,
        "exit_status": exit_status,
    }
    target = stop_outcome_path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    encoded = (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.write(fd, encoded)
        os.fsync(fd)
    finally:
        os.close(fd)
    temporary.replace(target)
    return payload


def read_stop_outcome(log_path: Path) -> dict[str, str | None] | None:
    """Read the ExecStopPost stop outcome for `log_path`, or None if absent."""
    target = stop_outcome_path(log_path)
    if not target.is_file():
        return None
    parsed = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError(f"stop outcome file {target} is not a JSON object")
    return {
        "service_result": None
        if parsed.get("service_result") is None
        else str(parsed.get("service_result")),
        "exit_code": None if parsed.get("exit_code") is None else str(parsed.get("exit_code")),
        "exit_status": None
        if parsed.get("exit_status") is None
        else str(parsed.get("exit_status")),
    }


def capture_final(path: Path) -> None:
    """ExecStopPost runs inside the job cgroup, before systemd removes it."""
    with suppress(Exception):
        capture_stop_outcome(path)
    text = read_text(Path("/proc/self/cgroup")) or ""
    group = next((line[3:] for line in text.splitlines() if line.startswith("0::")), "")
    if not group.endswith(".service"):
        return
    usage = cgroup_usage(CGROUP_ROOT / group.lstrip("/"))
    temporary = path.with_suffix(".usage.new")
    temporary.write_text(json.dumps(usage))
    temporary.replace(path)


if __name__ == "__main__":
    with suppress(Exception):
        capture_final(Path(sys.argv[1]))
