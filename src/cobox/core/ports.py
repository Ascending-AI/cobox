"""Check adapter-declared host ports without assigning application ports."""

import shlex
from collections.abc import Iterable, Mapping
from pathlib import Path

from cobox.core.refusals import Refusal


class PortRefused(Refusal, ValueError):
    """A declared port is held by another deployment or listener."""


class PortListening(PortRefused):
    """A declared port is already listening on this host; cobox composes the whole message."""


def listening_ports() -> set[int]:
    ports = set()
    for protocol in ("tcp", "tcp6", "udp", "udp6"):
        try:
            lines = Path(f"/proc/net/{protocol}").read_text().splitlines()[1:]
        except OSError as error:
            raise ValueError(f"cannot inspect host ports: {error}") from error
        for line in lines:
            fields = line.split()
            if protocol.startswith("tcp") and fields[3] != "0A":
                continue
            ports.add(int(fields[1].rsplit(":", 1)[1], 16))
    return ports


def require_available(
    instance: str,
    ports: Mapping[str, int],
    deployments: Iterable[dict],
    *,
    check_listening: bool = True,
    owned_ports: set[int] = frozenset(),
) -> None:
    values = list(ports.values())
    if any(type(port) is not int or not 1 <= port <= 65535 for port in values):
        raise ValueError("describe.ports must contain valid host ports")
    if len(set(values)) != len(values):
        raise ValueError("describe.ports contains colliding host ports")
    for row in deployments:
        if row["instance"] == instance or row["state"] == "gone":
            continue
        recorded = set(row.get("ports", {}).values())
        recorded.update(
            p
            for p in (
                row.get("supervisor_port"),
                row.get("tilt_port"),
                row.get("control_plane_port"),
            )
            if p
        )
        overlap = set(values) & recorded
        if overlap:
            daemon = row.get("daemon_id")
            location = f"of daemon {daemon}" if daemon else "recorded in this ledger"
            holder = row["instance"]
            reason = (
                f"ports {sorted(overlap)} collide with deployment {holder} {location}, "
                f"incarnation {row.get('uid') or 'unknown'}"
            )
            raise PortRefused(
                reason,
                f"cobox show {shlex.quote(holder)} --json",
                message=f"{reason}; next: cobox show {holder} --json",
            )
    overlap = (set(values) & listening_ports()) - owned_ports if check_listening else set()
    if overlap:
        raise PortListening(
            f"ports {sorted(overlap)} already listening on host, holder is an unidentified process",
            "ss -lntup",
        )


def stack_listening_ports(deployment: dict, *, proc_root: Path = Path("/proc")) -> set[int]:
    """Exclude only sockets owned by a recorded stack process or its descendants."""
    pid = (
        deployment.get("supervisor_pid")
        if "supervisor_pid" in deployment
        else deployment.get("tilt_pid")
    )
    if not pid or pid <= 1:
        return set()
    root = proc_root / str(pid)
    try:
        command = root.joinpath("cmdline").read_bytes().rstrip(b"\0").decode().split("\0")
        recorded = deployment.get("stack_command")
        if recorded:
            if command != recorded:
                return set()
        elif (
            root.joinpath("cwd").resolve(strict=True) != Path(deployment["checkout_path"]).resolve()
        ):
            return set()
        processes = {pid}
        parents = {}
        for path in proc_root.iterdir():
            if path.name.isdigit():
                try:
                    status = path.joinpath("status").read_text()
                    parents[int(path.name)] = int(
                        next(
                            line.split()[1]
                            for line in status.splitlines()
                            if line.startswith("PPid:")
                        )
                    )
                except (OSError, ValueError, StopIteration):
                    continue
        while (
            descendants := {child for child, parent in parents.items() if parent in processes}
            - processes
        ):
            processes.update(descendants)
        sockets = set()
        for process in processes:
            try:
                for descriptor in (proc_root / str(process) / "fd").iterdir():
                    try:
                        target = descriptor.readlink().as_posix()
                        if target.startswith("socket:["):
                            sockets.add(target[8:-1])
                    except OSError:
                        continue
            except OSError:
                continue
        by_port = {}
        for protocol in ("tcp", "tcp6", "udp", "udp6"):
            for line in (proc_root / "net" / protocol).read_text().splitlines()[1:]:
                fields = line.split()
                if protocol.startswith("tcp") and fields[3] != "0A":
                    continue
                by_port.setdefault(int(fields[1].rsplit(":", 1)[1], 16), set()).add(fields[9])
        return {port for port, inodes in by_port.items() if inodes <= sockets}
    except (OSError, ValueError, KeyError):
        return set()


def rerun_listener_ports(reservation: Mapping, rerun_safety: Mapping | None = None) -> set[int]:
    """Only a positive app answer and a reservation identify surviving listeners.

    No answer, an unknown answer or an unreserved port grants an exemption.
    A recorded PID alone cannot identify a surviving proxy.
    """
    if not rerun_safety or rerun_safety.get("allowed") is not True:
        return set()
    owned = rerun_safety.get("owned_ports", [])
    if not isinstance(owned, list) or any(type(port) is not int for port in owned):
        return set()
    if reservation.get("state") != "reserved":
        return set()
    return set(owned) & set(reservation.get("ports", {}).values())
