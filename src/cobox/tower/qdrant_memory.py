"""Qdrant allocator and cgroup pressure measurements for admission."""

from __future__ import annotations

import json
import math
import re
import subprocess
import time
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path

import httpx

from cobox.core import shell
from cobox.core.infra import settings
from cobox.core.models import timestamp
from cobox.tower.decisions import PressureReading


@contextmanager
def shared_client(config=None):
    infra = settings(config)
    with httpx.Client(
        base_url=infra.require("qdrant_http_url"),
        headers={"Host": infra.qdrant_host} if infra.qdrant_host else {},
        timeout=5,
    ) as client:
        yield client


def memory_quantity(value: str) -> int:
    if re.fullmatch(r"[0-9]+(?:\.[0-9]+)?[eE][+-]?[0-9]+", value):
        return int(Decimal(value))
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([KMGTPE]i|[kKMGTPE]|[mun])?", value)
    if not match:
        raise ValueError(f"invalid Kubernetes memory limit: {value!r}")
    suffix = match[2] or ""
    if suffix.endswith("i"):
        factor = Decimal(1024) ** ("KMGTPE".index(suffix[0]) + 1)
    elif suffix in {"m", "u", "n"}:
        factor = Decimal(10) ** (-3 * ("mun".index(suffix) + 1))
    elif suffix:
        factor = Decimal(1000) ** ("KMGTPE".index(suffix.upper()) + 1)
    else:
        factor = Decimal(1)
    return int(Decimal(match[1]) * factor)


def running_pod(config=None) -> dict | None:
    infra = settings(config)
    result = shell.run(
        [
            "kubectl",
            "-n",
            infra.require("qdrant_namespace"),
            "get",
            "pods",
            "-l",
            infra.require("qdrant_pod_label"),
            "-o",
            "json",
        ],
        timeout=5,
    )
    if result.returncode:
        return None
    pods = [
        pod
        for pod in json.loads(result.stdout)["items"]
        if not pod["metadata"].get("deletionTimestamp")
        and pod.get("status", {}).get("phase") == "Running"
    ]
    return pods[0] if len(pods) == 1 else None


class PressureSampler:
    """Read pod PSI and hierarchical events, never memory occupancy.

    Exact UID paths cover cgroupfs and systemd without a recursive host scan.
    An absent local pod cgroup (including a remote peer) is unavailable.
    """

    def __init__(
        self, root: Path = Path("/sys/fs/cgroup"), *, monotonic=time.monotonic, config=None
    ):
        self.root = root
        self.monotonic = monotonic
        # The config bound to the Qdrant store this sampler reads; None reads `[infra]`.
        self.config = config
        self._previous: tuple[str, float, int, int] | None = None

    def sample(self) -> PressureReading | None:
        observed_at = timestamp()
        try:
            pod = running_pod(self.config) if self.config is not None else running_pod()
            if pod is None:
                raise ValueError("single running Qdrant peer required")
            uid = pod["metadata"]["uid"]
            if not re.fullmatch(r"[0-9a-f-]{36}", uid):
                raise ValueError("invalid pod UID")
            systemd_uid = uid.replace("-", "_")
            paths = [self.root / "kubepods" / f"pod{uid}"]
            paths += [self.root / "kubepods.slice" / f"kubepods-pod{systemd_uid}.slice"]
            for qos in ("burstable", "besteffort"):
                paths += [self.root / "kubepods" / qos / f"pod{uid}"]
                paths += [
                    self.root
                    / "kubepods.slice"
                    / f"kubepods-{qos}.slice"
                    / f"kubepods-{qos}-pod{systemd_uid}.slice"
                ]
            found = [path for path in paths if path.is_dir()]
            if len(found) != 1:
                raise ValueError("unique local pod cgroup required")
            cgroup = found[0]
            some = next(
                line
                for line in (cgroup / "memory.pressure").read_text().splitlines()
                if line.startswith("some ")
            )
            averages = dict(item.split("=", 1) for item in some.split()[1:])
            avg10, avg60 = float(averages["avg10"]), float(averages["avg60"])
            if not all(math.isfinite(value) and 0 <= value <= 100 for value in (avg10, avg60)):
                raise ValueError("invalid PSI averages")
            events = dict(
                line.split() for line in (cgroup / "memory.events").read_text().splitlines()
            )
            maximum, high = int(events["max"]), int(events["high"])
            if min(maximum, high) < 0:
                raise ValueError("invalid memory events")
            now = self.monotonic()
            max_rate = high_rate = interval = None
            if self._previous is not None:
                old_uid, old_at, old_max, old_high = self._previous
                if uid == old_uid and now > old_at and maximum >= old_max and high >= old_high:
                    interval = now - old_at
                    max_rate, high_rate = (
                        (maximum - old_max) / interval,
                        (high - old_high) / interval,
                    )
            self._previous = (uid, now, maximum, high)
            return PressureReading(
                uid,
                str(cgroup),
                observed_at,
                avg10,
                avg60,
                maximum,
                high,
                max_rate,
                high_rate,
                interval,
            )
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            StopIteration,
            subprocess.TimeoutExpired,
        ):
            self._previous = None
            return None


def measure(config=None) -> tuple[int | None, int | None, int | None, str]:
    """Return allocator resident, allocated, pod limit and probe start time.

    Require one running peer: ingress metrics and a multi-peer pod limit would
    describe different processes. Never substitute cgroup usage or page cache.
    """
    observed = timestamp()
    resident = allocated = limit = None
    try:
        with shared_client(config) if config is not None else shared_client() as client:
            response = client.get("/metrics")
            response.raise_for_status()
            metrics = {}
            for line in response.text.splitlines():
                parts = line.split()
                if len(parts) >= 2 and parts[0] in {
                    "memory_resident_bytes",
                    "memory_allocated_bytes",
                }:
                    value = float(parts[1])
                    if math.isfinite(value) and value >= 0:
                        metrics[parts[0]] = int(value)
            resident = metrics.get("memory_resident_bytes")
            allocated = metrics.get("memory_allocated_bytes")
        pod = running_pod(config) if config is not None else running_pod()
        if pod is not None:
            containers = [
                c
                for c in pod["spec"]["containers"]
                if c["name"] == settings(config).require("qdrant_container")
            ]
            if len(containers) == 1:
                limit = memory_quantity(containers[0]["resources"]["limits"]["memory"])
                if limit <= 0:
                    limit = None
    except (OSError, httpx.HTTPError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired):
        pass
    return resident, allocated, limit, observed
