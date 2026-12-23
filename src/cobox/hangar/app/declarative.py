"""Built-in internal adapter for declarative `schema: 1` `cobox.yaml` manifests (ADR 0027).

Compiles `services:` (`runtime: container`) and `processes:` (`runtime: host`) manifests onto
the exact schema-1 App Contract so lifecycle, ownership, ADR 0019 port reservation, pause/resume,
recovery, and CoW volume fixture paths remain completely uniform.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import posixpath
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from collections.abc import Collection, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any

from cobox.core import ownership, ports, runtimes, shell, units
from cobox.core.attempts import step
from cobox.core.config import DEFAULT_SHORTHAND_PORT_MAX, DEFAULT_SHORTHAND_PORT_MIN
from cobox.core.db import Database
from cobox.core.ledger import Ledger, LedgerError
from cobox.core.ports import PortRefused, stack_listening_ports
from cobox.hangar.app.adapter import Adapter
from cobox.hangar.app.manifest import (
    SUPPORTED_SCHEMA,
    AppContractError,
    AppManifest,
    ReadyProbe,
    ServiceSpec,
    read_manifest,
)
from cobox.hangar.app.results import (
    Describe,
    Discover,
    Ready,
    RecoverCheck,
    Stop,
    parse_result,
)

PROBE_TIMEOUT_SECONDS = 5.0
EXEC_PROBE_TIMEOUT_SECONDS = 15
DEFAULT_HOST_STOP_GRACE_SECONDS = 25.0


def volume_env_name(name: str, *, prefix: str = "COBOX") -> str:
    """Environment variable name carrying a declared volume path."""
    return f"{prefix}_VOLUME_" + name.replace("-", "_").upper()


def port_env_name(name: str, *, prefix: str = "COBOX") -> str:
    """Environment variable name carrying a reserved host port."""
    key = "".join(ch if ch.isalnum() else "_" for ch in name.upper())
    return f"{prefix}_PORT_{key}"


def namespace_for(app: str, instance: str) -> str:
    """Deterministic DNS-label namespace / Docker bridge network name for an instance."""
    raw = f"{app}-{instance}".strip("-")
    if len(raw) <= 63:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    return f"{raw[:54].rstrip('-')}-{digest}"


def container_name_for(namespace: str, service: str) -> str:
    """Deterministic Docker container name carrying the deployment namespace."""
    raw = f"{namespace}-{service}".strip("-")
    if len(raw) <= 63:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    return f"{raw[:54].rstrip('-')}-{digest}"


def build_image_tag(app: str, service: str, instance: str) -> str:
    """Deterministic local Docker image tag for a declarative `build:` service."""
    return f"cobox-{app}-{service}:{instance}".lower()


def resolve_service_user(user: str | None) -> str | None:
    """Resolve a declarative service's `user:` setting into a Docker `--user` value."""
    if user is None:
        return None
    if user == "current":
        return f"{os.getuid()}:{os.getgid()}"
    return user


def allocate_shorthand_ports(
    instance: str,
    port_names: Sequence[str],
    *,
    port_min: int = DEFAULT_SHORTHAND_PORT_MIN,
    port_max: int = DEFAULT_SHORTHAND_PORT_MAX,
    occupied: Collection[int] = (),
    existing: Mapping[str, int] | None = None,
) -> dict[str, int]:
    """Deterministically select non-colliding loopback host ports for declarative shorthand."""
    if not port_names:
        return {}
    span = port_max - port_min + 1
    if span <= 0 or len(port_names) > span:
        raise AppContractError(
            f"declarative port range {port_min}..{port_max} cannot fit {len(port_names)} port(s); "
            "next: widen [ports].shorthand_min..shorthand_max in config.toml"
        )
    used: set[int] = set(occupied)
    allocated: dict[str, int] = {}
    if existing:
        for name in port_names:
            port = existing.get(name)
            if type(port) is int and 1 <= port <= 65535:
                allocated[name] = port
                used.add(port)
    for name in port_names:
        if name in allocated:
            continue
        digest = hashlib.sha256(f"{instance}:{name}".encode()).digest()
        start = int.from_bytes(digest[:8], "big") % span
        chosen: int | None = None
        for offset in range(span):
            candidate = port_min + ((start + offset) % span)
            if candidate not in used:
                chosen = candidate
                break
        if chosen is None:
            raise AppContractError(
                f"no free loopback port available for {instance!r}.{name} in "
                f"{port_min}..{port_max}; "
                "next: destroy idle deployments or widen [ports] in config.toml"
            )
        allocated[name] = chosen
        used.add(chosen)
    return {name: allocated[name] for name in port_names}


def _git_head(checkout: Path) -> str | None:
    try:
        result = subprocess.run(
            ["git", "-C", str(checkout), "rev-parse", "HEAD"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return None


def _probe_http(port: int, path: str) -> tuple[bool, str | None]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=PROBE_TIMEOUT_SECONDS)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        resp.read()
        if 200 <= resp.status < 300:
            return True, None
        return False, f"HTTP {resp.status} from http://127.0.0.1:{port}{path}"
    except (OSError, http.client.HTTPException) as error:
        return False, f"http://127.0.0.1:{port}{path}: {error}"
    finally:
        with suppress(Exception):
            conn.close()


def _probe_tcp(port: int) -> tuple[bool, str | None]:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=PROBE_TIMEOUT_SECONDS):
            return True, None
    except OSError as error:
        return False, f"127.0.0.1:{port}: {error}"


def _probe_container_exec(cname: str, command: Sequence[str]) -> tuple[bool, str | None]:
    try:
        result = shell.run(["docker", "exec", cname, *command], timeout=EXEC_PROBE_TIMEOUT_SECONDS)
    except (OSError, subprocess.SubprocessError) as error:
        return False, f"docker exec failed: {error}"
    if result.returncode == 0:
        return True, None
    detail = (result.stderr or result.stdout or "").strip()[:200]
    suffix = f": {detail}" if detail else ""
    return False, f"exec probe exited {result.returncode}{suffix}"


def _resolve_host_command(command: Sequence[str], *, cwd: Path, checkout: Path) -> list[str]:
    argv = list(command)
    if argv and "/" in argv[0] and not Path(argv[0]).is_absolute():
        candidate = cwd / argv[0]
        if candidate.exists():
            argv[0] = str(candidate)
        else:
            argv[0] = str(checkout / argv[0])
    return argv


def _probe_host_exec(
    command: Sequence[str], *, cwd: Path, checkout: Path, env: Mapping[str, str]
) -> tuple[bool, str | None]:
    argv = _resolve_host_command(command, cwd=cwd, checkout=checkout)
    try:
        result = subprocess.run(
            argv,
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=EXEC_PROBE_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.SubprocessError) as error:
        return False, f"exec probe failed: {error}"
    if result.returncode == 0:
        return True, None
    detail = (result.stderr or result.stdout or "").strip()[:200]
    suffix = f": {detail}" if detail else ""
    return False, f"exec probe exited {result.returncode}{suffix}"


def _evaluate_probe(
    probe: ReadyProbe,
    *,
    allocated_ports: Mapping[str, int],
    container_name: str | None = None,
    host_cwd: Path | None = None,
    host_checkout: Path | None = None,
    host_env: Mapping[str, str] | None = None,
) -> tuple[bool, str | None]:
    if probe.kind == "http":
        assert probe.port is not None and probe.path is not None
        port = allocated_ports.get(probe.port)
        if port is None:
            return False, f"reserved port {probe.port!r} is missing"
        return _probe_http(port, probe.path)
    if probe.kind == "tcp":
        assert probe.port is not None
        port = allocated_ports.get(probe.port)
        if port is None:
            return False, f"reserved port {probe.port!r} is missing"
        return _probe_tcp(port)
    if container_name is not None:
        return _probe_container_exec(container_name, probe.command)
    assert host_cwd is not None and host_checkout is not None
    return _probe_host_exec(
        probe.command,
        cwd=host_cwd,
        checkout=host_checkout,
        env=host_env or os.environ,
    )


def _ensure_image_local(service: ServiceSpec, image: str) -> None:
    """Ensure a declarative `image:` exists locally before inspecting `Config.Volumes`."""
    inspected = shell.run(["docker", "image", "inspect", image], timeout=30)
    if inspected.returncode == 0:
        return
    pulled = subprocess.run(
        ["docker", "pull", image],
        stdin=subprocess.DEVNULL,
        stdout=sys.stderr,
        stderr=sys.stderr,
    )
    if pulled.returncode != 0:
        raise AppContractError(
            f"failed to pull image {image!r} for service {service.name!r} "
            f"(exit={pulled.returncode}); "
            f"next: verify the image name/registry access or run `docker pull {image}`"
        )


def check_service_image_volumes(
    manifest: AppManifest,
    service: ServiceSpec,
    image: str,
    *,
    strict: bool = True,
) -> bool:
    """Refuse uncovered Dockerfile VOLUME paths before starting declarative containers.

    Returns True if the image was inspected and verified, or False when `strict=False` and
    the image is not pulled locally (allowing `cobox app verify` to report a skipped note).
    """
    if not strict:
        inspected = shell.run(["docker", "image", "inspect", image], timeout=30)
        if inspected.returncode != 0:
            return False
    try:
        declared = runtimes._image_volumes(image, strict=True)
    except runtimes.StackError as error:
        raise AppContractError(
            f"cannot inspect image {image!r} for service {service.name!r}: {error}; "
            f"next: run `docker pull {image}` or verify Docker daemon health"
        ) from error
    if not declared:
        return True
    vol_map = manifest.volume_map()
    covered: set[str] = {
        posixpath.normpath(vol_map[name].mount)
        for name in service.volumes
        if name in vol_map and vol_map[name].mount
    }
    covered.update(posixpath.normpath(path) for path in service.tmpfs)
    for volume_path in sorted(declared):
        normalized = posixpath.normpath(volume_path)
        if normalized not in covered:
            raise AppContractError(
                f"service {service.name!r} image {image!r} declares VOLUME {volume_path!r} "
                "without a declared cobox volume or tmpfs mount; "
                f"next: map {volume_path!r} in top-level volumes: and services.{service.name}"
                f".volumes, or add {volume_path!r} to services.{service.name}.tmpfs in cobox.yaml"
            )
    return True


class DeclarativeAdapter(Adapter):
    """Built-in schema-1 App Contract adapter compiled from declarative `cobox.yaml`."""

    def __init__(
        self,
        manifest: AppManifest,
        checkout: Path,
        sha: str | None = None,
        env: Mapping[str, str] | None = None,
        *,
        config=None,
        offline: bool = False,
        kubeconfig: str | Path | None = None,
        on_unknown=None,
        inspection_repository: Path | None = None,
        check_effect=None,
        recording_settings=None,
        stderr_sink=None,
    ) -> None:
        super().__init__(
            manifest,
            checkout,
            sha,
            env,
            kubeconfig=kubeconfig,
            on_unknown=on_unknown,
            inspection_repository=inspection_repository,
            check_effect=check_effect,
            recording_settings=recording_settings,
            stderr_sink=stderr_sink,
        )
        self.config = config
        self.offline = offline

    def _clear_unknown(self, subject: str, command: str) -> None:
        if self.on_unknown is not None and hasattr(self.on_unknown, "clear"):
            self.on_unknown.clear(subject, command)

    def _port_bounds(self) -> tuple[int, int]:
        if self.config is not None and getattr(self.config, "ports", None) is not None:
            return self.config.ports.shorthand_min, self.config.ports.shorthand_max
        return DEFAULT_SHORTHAND_PORT_MIN, DEFAULT_SHORTHAND_PORT_MAX

    def _ledger_context(self, instance: str) -> tuple[dict[str, int], set[int], Any]:
        """Read recorded deployment ports, occupied ports, and deployment row if available.

        Fails closed on ledger read errors rather than silently reallocating ports.
        """
        if (
            self.offline
            or self.config is None
            or not getattr(self.config, "database_path", None)
            or not self.config.database_path.exists()
        ):
            return {}, set(), None
        existing_ports: dict[str, int] = {}
        occupied: set[int] = set()
        deployment_row = None
        has_live_row = False
        try:
            db = Database(self.config.database_path)
            with db.transaction() as connection:
                rows = connection.execute("SELECT * FROM deployment").fetchall()
                for row in rows:
                    row_dict = dict(row)
                    if row_dict.get("state") == "gone":
                        continue
                    raw_ports = row_dict.get("ports") or "{}"
                    parsed_ports = (
                        json.loads(raw_ports) if isinstance(raw_ports, str) else dict(raw_ports)
                    )
                    if row_dict.get("instance") == instance:
                        has_live_row = True
                        if parsed_ports:
                            existing_ports = dict(parsed_ports)
                    else:
                        occupied.update(parsed_ports.values())
                        for col in ("tilt_port", "control_plane_port"):
                            if row_dict.get(col):
                                occupied.add(int(row_dict[col]))
                for res in connection.execute(
                    "SELECT rp.port, pr.instance FROM reserved_port rp "
                    "JOIN port_reservation pr ON pr.id = rp.reservation_id "
                    "WHERE pr.state = 'reserved'"
                ):
                    if res["instance"] != instance:
                        occupied.add(int(res["port"]))
            if has_live_row:
                ledger = Ledger(db, config=self.config)
                try:
                    candidate = ledger.get_deployment(instance)
                except LedgerError:
                    candidate = None
                if candidate is not None and candidate.state != "gone":
                    deployment_row = candidate
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
            raise AppContractError(
                f"cannot read cobox ledger {self.config.database_path} while describing "
                f"{instance!r}: {error}; next: inspect ledger health with `cobox status`"
            ) from error
        return existing_ports, occupied, deployment_row

    def start_environment(self, deployment) -> dict[str, str]:
        """Fixed shorthand environment variables injected into declarative start jobs only."""
        ports_json = json.dumps(deployment.ports or {}, sort_keys=True)
        env: dict[str, str] = {
            "COBOX_INSTANCE": deployment.instance,
            "COBOX_PORTS_JSON": ports_json,
        }
        for name, port in sorted((deployment.ports or {}).items()):
            env[port_env_name(name)] = str(port)
        return env

    def start_argv(self, instance: str, release: bool = False) -> list[str]:
        subcommand = "start-container" if self.manifest.runtime == "container" else "start-host"
        return [
            sys.executable,
            "-P",
            "-m",
            "cobox.hangar.app.declarative",
            subcommand,
            "--instance",
            instance,
            "--checkout",
            str(self.checkout),
        ]

    def describe(self, instance: str, *, exclude_ports: Collection[int] = ()) -> Describe:
        with step("describe", scope="adapter"):
            port_min, port_max = self._port_bounds()
            port_names = self.manifest.all_port_names()
            existing_ports, occupied, _ = self._ledger_context(instance)
            if exclude_ports:
                # Collision retry: allocate fresh candidates rather than reusing refused ports.
                existing_ports = {}
            all_covered = bool(port_names) and all(name in existing_ports for name in port_names)
            if port_names and not all_covered and not self.offline:
                with suppress(ValueError):
                    occupied.update(ports.listening_ports())
            occupied.update(exclude_ports)
            allocated = allocate_shorthand_ports(
                instance,
                port_names,
                port_min=port_min,
                port_max=port_max,
                occupied=occupied,
                existing=existing_ports,
            )
            namespace = namespace_for(self.manifest.app, instance)
            primary_port = next(iter(allocated.values()), None)
            base_url = f"http://127.0.0.1:{primary_port}" if primary_port is not None else ""
            volumes = {vol.name: vol.as_dict() for vol in self.manifest.volumes}
            raw: dict[str, Any] = {
                "schema": SUPPORTED_SCHEMA,
                "namespace": namespace,
                "release": namespace,
                "app_host": "127.0.0.1",
                "base_url": base_url,
                "ingress_url": base_url,
                "ports": allocated,
                "databases": {},
                "qdrant": None,
                "volumes": volumes,
                "runtime": self.manifest.runtime,
                "configuration_default": True,
                "configuration_fingerprint": self.manifest.configuration_fingerprint(),
            }
            answer = parse_result(Describe, raw)
            self._clear_unknown(instance, "describe")
            return answer

    def _ready_container(self, instance: str) -> dict[str, Any]:
        description = self.describe(instance)
        fingerprint = self.manifest.configuration_fingerprint()
        revision = _git_head(self.checkout) or self.sha
        base: dict[str, Any] = {
            "schema": SUPPORTED_SCHEMA,
            "revision": revision,
            "configuration_default": True,
            "configuration_fingerprint": fingerprint,
        }
        for svc in self.manifest.ordered_services():
            cname = container_name_for(description.namespace, svc.name)
            info, stamp = ownership.inspect_docker_container(cname)
            if stamp.error:
                return base | {
                    "state": "degraded",
                    "reason": f"service {svc.name} container {cname} unreadable: {stamp.error}",
                }
            if stamp.missing or info is None:
                return base | {
                    "state": "starting",
                    "reason": f"service {svc.name} container {cname} is not created yet",
                }
            state_obj = info.get("State") or {}
            if not state_obj.get("Running"):
                exit_code = state_obj.get("ExitCode")
                status = state_obj.get("Status") or "stopped"
                if state_obj.get("OOMKilled") or (type(exit_code) is int and exit_code != 0):
                    return base | {
                        "state": "degraded",
                        "reason": (
                            f"service {svc.name} container {cname} exited "
                            f"(status={status}, exit_code={exit_code})"
                        ),
                    }
                return base | {
                    "state": "starting",
                    "reason": f"service {svc.name} container {cname} is {status}",
                }
            if svc.ready is not None:
                ok, reason = _evaluate_probe(
                    svc.ready,
                    allocated_ports=description.ports,
                    container_name=cname,
                )
                if not ok:
                    return base | {
                        "state": "starting",
                        "reason": f"service {svc.name} readiness probe failed: {reason}",
                    }
        return base | {"state": "ready", "reason": None}

    def _ready_host(self, instance: str) -> dict[str, Any]:
        description = self.describe(instance)
        _, _, deployment = self._ledger_context(instance)
        fingerprint = self.manifest.configuration_fingerprint()
        revision = _git_head(self.checkout) or self.sha
        base: dict[str, Any] = {
            "schema": SUPPORTED_SCHEMA,
            "revision": revision,
            "configuration_default": True,
            "configuration_fingerprint": fingerprint,
        }
        if deployment is not None and deployment.unit_name:
            try:
                state_info = units.service_state(deployment.unit_name)
            except (OSError, RuntimeError) as error:
                return base | {
                    "state": "starting",
                    "reason": f"host unit {deployment.unit_name} state unavailable: {error}",
                }
            active_state = state_info.get("active_state", "unknown")
            if active_state == "failed":
                return base | {
                    "state": "degraded",
                    "reason": f"host start unit {deployment.unit_name} is failed",
                }
            if active_state != "active":
                return base | {
                    "state": "starting",
                    "reason": f"host start unit {deployment.unit_name} is {active_state}",
                }
        base_env = dict(self.env)
        ports_json = json.dumps(description.ports, sort_keys=True)
        base_env["COBOX_INSTANCE"] = instance
        base_env["COBOX_APP"] = self.manifest.app
        base_env["COBOX_CHECKOUT"] = str(self.checkout)
        base_env["COBOX_PORTS_JSON"] = ports_json
        for name, port in description.ports.items():
            base_env[port_env_name(name)] = str(port)
        if deployment is not None and deployment.volumes:
            for vol_name, meta in deployment.volumes.items():
                if isinstance(meta, dict) and meta.get("data_path"):
                    base_env[volume_env_name(vol_name)] = str(meta["data_path"])
        for proc in self.manifest.ordered_processes():
            if proc.ready is None:
                continue
            cwd = (self.checkout / proc.cwd).resolve() if proc.cwd else self.checkout
            proc_env = base_env | dict(proc.env)
            ok, reason = _evaluate_probe(
                proc.ready,
                allocated_ports=description.ports,
                host_cwd=cwd,
                host_checkout=self.checkout,
                host_env=proc_env,
            )
            if not ok:
                return base | {
                    "state": "starting",
                    "reason": f"process {proc.name} readiness probe failed: {reason}",
                }
        return base | {"state": "ready", "reason": None}

    def ready(self, instance: str) -> Ready:
        with step("ready", scope="adapter"):
            raw = (
                self._ready_container(instance)
                if self.manifest.runtime == "container"
                else self._ready_host(instance)
            )
            answer = parse_result(Ready, raw)
            self._clear_unknown(instance, "ready")
            return answer

    def discover(self) -> Discover:
        self.require_capability("discover")
        with step("discover", scope="adapter"):
            stacks: list[dict[str, Any]] = []
            if (
                not self.offline
                and self.config is not None
                and getattr(self.config, "database_path", None)
                and self.config.database_path.exists()
            ):
                with suppress(OSError, ValueError, sqlite3.Error):
                    ledger = Ledger(Database(self.config.database_path), config=self.config)
                    for row in ledger.list_deployments():
                        if (
                            row.get("state") == "gone"
                            or row.get("app") != self.manifest.app
                            or row.get("runtime") != self.manifest.runtime
                        ):
                            continue
                        checkout_path = row.get("checkout_path") or ""
                        if not checkout_path or not Path(checkout_path).is_absolute():
                            continue
                        primary_port = next(iter((row.get("ports") or {}).values()), None)
                        if self.manifest.runtime == "container":
                            namespace = row.get("namespace") or namespace_for(
                                self.manifest.app, row["instance"]
                            )
                            try:
                                cids = runtimes._stack_containers(
                                    namespace, deployment_uid=row.get("uid")
                                )
                            except runtimes.StackError:
                                continue
                            live_pid: int | None = None
                            for cid in cids:
                                info, stamp = ownership.inspect_docker_container(cid)
                                if stamp.missing or stamp.error or info is None:
                                    continue
                                state_obj = info.get("State") or {}
                                pid = state_obj.get("Pid")
                                if state_obj.get("Running") and type(pid) is int and pid > 1:
                                    live_pid = pid
                                    break
                            if live_pid is not None:
                                stacks.append(
                                    {
                                        "instance": row["instance"],
                                        "checkout": checkout_path,
                                        "pid": live_pid,
                                        "ui_port": primary_port,
                                    }
                                )
                        else:
                            unit_name = row.get("unit_name")
                            if not unit_name:
                                continue
                            try:
                                props_text = units.show_properties(
                                    unit_name, "LoadState", "ActiveState", "MainPID"
                                )
                            except (OSError, RuntimeError):
                                continue
                            props = {
                                key: val
                                for line in props_text.splitlines()
                                if "=" in line
                                for key, val in [line.split("=", 1)]
                            }
                            main_pid_str = props.get("MainPID", "0")
                            if (
                                props.get("ActiveState") == "active"
                                and main_pid_str.isdigit()
                                and int(main_pid_str) > 1
                            ):
                                stacks.append(
                                    {
                                        "instance": row["instance"],
                                        "checkout": checkout_path,
                                        "pid": int(main_pid_str),
                                        "ui_port": primary_port,
                                    }
                                )
            raw: dict[str, Any] = {"schema": SUPPORTED_SCHEMA, "stacks": stacks}
            answer = parse_result(Discover, raw)
            self._clear_unknown(self.sha or str(self.checkout), "discover")
            return answer

    def stop(self, instance: str, *, keep_data: bool = False) -> Stop:
        flags = ["--instance", instance] + (["--keep-data"] if keep_data else [])
        with step("stop", scope="adapter"):
            if self.check_effect is None:
                from cobox.hangar.app.runtime import guard_effect

                guard_effect(self.checkout, self.config, ["stop"], flags)
            else:
                self.check_effect(["stop"], flags)
            warnings: list[str] = []
            if self.manifest.runtime == "container" and self.config is not None:
                _, _, deployment = self._ledger_context(instance)
                if deployment is not None:
                    ledger = Ledger(Database(self.config.database_path), config=self.config)
                    namespace = deployment.namespace or namespace_for(self.manifest.app, instance)
                    containers = runtimes._stack_containers(
                        namespace, deployment_uid=deployment.uid
                    )
                    for cid in containers:
                        ownership.check_docker_container(
                            self.config, deployment, cid, "stop", ledger=ledger
                        )
                        ownership.stop_container(
                            self.config,
                            deployment,
                            cid,
                            timeout=runtimes.DEFAULT_STOP_GRACE_SECONDS,
                            ledger=ledger,
                        )
                        ownership.remove_container(self.config, deployment, cid, ledger=ledger)
            raw: dict[str, Any] = {"schema": SUPPORTED_SCHEMA, "warnings": warnings}
            answer = parse_result(Stop, raw)
            self._clear_unknown(instance, "stop")
            return answer

    def recover_check(self, instance: str) -> RecoverCheck:
        self.require_capability("recover")
        with step("recover check", scope="adapter"):
            description = self.describe(instance)
            _, _, deployment = self._ledger_context(instance)
            if self.manifest.runtime == "container":
                namespace = description.namespace
                deployment_uid = getattr(deployment, "uid", None)
                daemon = self.config.require_daemon_id() if self.config is not None else None
                try:
                    cids = runtimes._stack_containers(namespace, deployment_uid=deployment_uid)
                except runtimes.StackError as error:
                    raw = {
                        "schema": SUPPORTED_SCHEMA,
                        "allowed": False,
                        "reason": f"cannot inspect stack containers: {error}",
                        "evidence": {"runtime": "container", "namespace": namespace},
                        "owned_ports": [],
                    }
                    return parse_result(RecoverCheck, raw)
                container_evidence: list[dict[str, Any]] = []
                owned_ports: set[int] = set()
                declared_port_values = set(description.ports.values())
                for cid in cids:
                    info, stamp = ownership.inspect_docker_container(cid)
                    if stamp.error or stamp.missing or info is None:
                        raw = {
                            "schema": SUPPORTED_SCHEMA,
                            "allowed": False,
                            "reason": (
                                f"container {cid} has unreadable or missing ownership metadata"
                            ),
                            "evidence": {"runtime": "container", "container": cid},
                            "owned_ports": [],
                        }
                        return parse_result(RecoverCheck, raw)
                    if daemon and (
                        stamp.daemon != daemon
                        or (
                            deployment_uid
                            and (stamp.value or {}).get("deployment") != deployment_uid
                        )
                    ):
                        raw = {
                            "schema": SUPPORTED_SCHEMA,
                            "allowed": False,
                            "reason": f"container {cid} belongs to another daemon or deployment",
                            "evidence": {"runtime": "container", "container": cid},
                            "owned_ports": [],
                        }
                        return parse_result(RecoverCheck, raw)
                    state_obj = info.get("State") or {}
                    running = bool(state_obj.get("Running"))
                    container_evidence.append(
                        {
                            "id": info.get("Id") or cid,
                            "name": (info.get("Name") or "").lstrip("/") or cid,
                            "running": running,
                            "exit_code": state_obj.get("ExitCode"),
                        }
                    )
                    if running:
                        port_bindings = (info.get("HostConfig") or {}).get("PortBindings") or {}
                        for bindings in port_bindings.values():
                            for binding in bindings or ():
                                hp = binding.get("HostPort")
                                if isinstance(hp, str) and hp.isdigit():
                                    port_int = int(hp)
                                    if port_int in declared_port_values:
                                        owned_ports.add(port_int)
                raw = {
                    "schema": SUPPORTED_SCHEMA,
                    "allowed": True,
                    "reason": "declarative container stack can be started idempotently",
                    "evidence": {
                        "runtime": "container",
                        "namespace": namespace,
                        "containers": container_evidence,
                    },
                    "owned_ports": sorted(owned_ports),
                }
            else:
                unit_name = getattr(deployment, "unit_name", None)
                unit_state = "unknown"
                owned_ports = set()
                if unit_name:
                    with suppress(OSError, RuntimeError):
                        unit_state = units.service_state(unit_name).get("active_state", "unknown")
                if deployment is not None and unit_state == "active":
                    owned_ports = stack_listening_ports(deployment.as_dict()) & set(
                        description.ports.values()
                    )
                raw = {
                    "schema": SUPPORTED_SCHEMA,
                    "allowed": True,
                    "reason": "declarative host processes can be started against retained volumes",
                    "evidence": {
                        "runtime": "host",
                        "unit_name": unit_name,
                        "unit_state": unit_state,
                        "ports": dict(description.ports),
                    },
                    "owned_ports": sorted(owned_ports),
                }
            answer = parse_result(RecoverCheck, raw)
            self._clear_unknown(instance, "recover check")
            return answer


def describe_and_reserve_ports(
    adapter: Adapter,
    ledger: Ledger,
    config,
    instance: str,
    *,
    check_deployments: bool = False,
) -> Describe:
    """Describe an instance and atomically reserve its ports via ADR 0019.

    For external adapters, cobox computes no ports and runs describe + reservation once.
    For declarative shorthand only, colliding candidate ports retry cleanly through ADR 0019's
    reservation authority until a free loopback set is reserved.
    """
    from cobox.core import port_reservations
    from cobox.hangar.app.runtime import check_ports

    if not adapter.manifest.is_declarative or not isinstance(adapter, DeclarativeAdapter):
        description = adapter.describe(instance)
        if check_deployments:
            check_ports(description.ports, ledger.list_deployments(), instance)
        ledger.reserve_provision_ports(instance, description.ports)
        port_reservations.require(ledger, config, instance, description.ports)
        return description

    # If this deployment already has recorded ports (e.g. reserved by the API before launching
    # the deploy worker), keep them verbatim and verify/require without replacing.
    existing_recorded: dict[str, int] = {}
    with suppress(Exception):
        row = ledger.get_deployment(instance)
        if row.state != "gone" and row.ports:
            existing_recorded = dict(row.ports)
    if existing_recorded:
        description = adapter.describe(instance)
        if check_deployments:
            check_ports(description.ports, ledger.list_deployments(), instance)
        ledger.reserve_provision_ports(instance, description.ports)
        port_reservations.require(ledger, config, instance, description.ports)
        return description

    excluded: set[int] = set()
    port_span = config.ports.shorthand_max - config.ports.shorthand_min + 1
    max_attempts = max(1, min(64, port_span))
    for attempt in range(max_attempts):
        description = adapter.describe(instance, exclude_ports=excluded)
        try:
            if check_deployments:
                check_ports(description.ports, ledger.list_deployments(), instance)
            ledger.reserve_provision_ports(instance, description.ports)
            port_reservations.require(
                ledger,
                config,
                instance,
                description.ports,
                replace_unconfirmed=(attempt > 0),
            )
            return description
        except PortRefused:
            if not description.ports or attempt + 1 >= max_attempts:
                raise
            excluded.update(description.ports.values())
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE deployment SET ports='{}' "
                    "WHERE instance=? AND namespace='' AND state='starting'",
                    (instance,),
                )
    raise AssertionError("unreachable")


def _run_start_container(instance: str, checkout: Path) -> int:
    manifest = read_manifest(checkout)
    if not manifest.is_declarative or manifest.runtime != "container":
        print(
            f"cobox.yaml at {checkout} is not a declarative container manifest",
            file=sys.stderr,
        )
        return 1
    network = os.environ.get("COBOX_CONTAINER_NETWORK") or namespace_for(manifest.app, instance)
    daemon_id = (os.environ.get("COBOX_DAEMON_ID") or "").strip()
    deployment_uid = (os.environ.get("COBOX_DEPLOYMENT_UID") or "").strip()
    if not daemon_id or not deployment_uid:
        print(
            "missing COBOX_DAEMON_ID or COBOX_DEPLOYMENT_UID "
            "in container start environment; next: start via cobox deploy",
            file=sys.stderr,
        )
        return 1
    try:
        raw_ports = os.environ.get("COBOX_PORTS_JSON") or "{}"
        reserved_ports: dict[str, int] = json.loads(raw_ports)
    except ValueError as error:
        print(f"invalid PORTS_JSON: {error}", file=sys.stderr)
        return 1
    vol_map = manifest.volume_map()
    ordered = manifest.ordered_services()

    # 1. Build any `build:` service images first.
    resolved_images: dict[str, str] = {}
    for svc in ordered:
        if svc.build is not None:
            tag = build_image_tag(manifest.app, svc.name, instance)
            context_dir = (checkout / svc.build.context).resolve()
            if not context_dir.is_dir() or not context_dir.is_relative_to(checkout.resolve()):
                print(
                    f"service {svc.name!r} build context {svc.build.context!r} is missing or "
                    "outside checkout",
                    file=sys.stderr,
                )
                return 1
            build_cmd = ["docker", "build", "-t", tag]
            if svc.build.dockerfile is not None:
                dockerfile_path = (checkout / svc.build.dockerfile).resolve()
                if not dockerfile_path.is_file() or not dockerfile_path.is_relative_to(
                    checkout.resolve()
                ):
                    print(
                        f"service {svc.name!r} dockerfile {svc.build.dockerfile!r} is missing or "
                        "outside checkout",
                        file=sys.stderr,
                    )
                    return 1
                build_cmd.extend(["-f", str(dockerfile_path)])
            build_cmd.append(str(context_dir))
            result = subprocess.run(
                build_cmd,
                cwd=checkout,
                stdin=subprocess.DEVNULL,
                stdout=sys.stderr,
                stderr=sys.stderr,
            )
            if result.returncode != 0:
                print(
                    f"docker build failed for service {svc.name!r} (exit={result.returncode})",
                    file=sys.stderr,
                )
                return result.returncode or 1
            resolved_images[svc.name] = tag
        else:
            assert svc.image is not None
            try:
                _ensure_image_local(svc, svc.image)
            except AppContractError as error:
                print(str(error), file=sys.stderr)
                return 1
            resolved_images[svc.name] = svc.image

    # 2. Enforce anonymous image VOLUME guard strictly before starting any container (ADR 0027).
    for svc in ordered:
        try:
            check_service_image_volumes(manifest, svc, resolved_images[svc.name], strict=True)
        except AppContractError as error:
            print(str(error), file=sys.stderr)
            return 1

    # 3. Start containers in topological `depends_on` order with atomic ownership labels.
    labels = ownership.docker_labels(daemon_id, deployment_uid)
    use_host_gateway = os.environ.get("COBOX_HOST_GATEWAY") == "1"
    for svc in ordered:
        cname = container_name_for(network, svc.name)
        info, stamp = ownership.inspect_docker_container(cname)
        if not stamp.missing:
            if stamp.error:
                print(
                    f"existing container {cname} has unreadable ownership metadata: {stamp.error}",
                    file=sys.stderr,
                )
                return 1
            if (
                stamp.daemon != daemon_id
                or (stamp.value or {}).get("deployment") != deployment_uid
                or (stamp.value or {}).get("managed_by") != ownership.MANAGED_BY_VALUE
            ):
                print(
                    f"container {cname} already exists and does not belong to this deployment; "
                    "next: choose another instance name",
                    file=sys.stderr,
                )
                return 1
            if info and (info.get("State") or {}).get("Running"):
                continue
            started = subprocess.run(
                ["docker", "start", cname],
                stdin=subprocess.DEVNULL,
                stdout=sys.stderr,
                stderr=sys.stderr,
            )
            if started.returncode != 0:
                print(f"docker start failed for {cname}", file=sys.stderr)
                return started.returncode or 1
            continue

        run_cmd = [
            "docker",
            "run",
            "-d",
            "--name",
            cname,
            "--network",
            network,
            "--network-alias",
            svc.name,
            "--init",
            "--restart=no",
        ]
        for key, value in labels.items():
            run_cmd.extend(["--label", f"{key}={value}"])
        run_cmd.extend(["--label", f"cobox/service={svc.name}"])
        resolved_user = resolve_service_user(svc.user)
        if resolved_user is not None:
            run_cmd.extend(["--user", resolved_user])
        if use_host_gateway:
            run_cmd.append("--add-host=host.docker.internal:host-gateway")
        for port_name, container_port in svc.ports:
            if port_name not in reserved_ports:
                print(
                    f"service {svc.name!r} port {port_name!r} missing from COBOX_PORTS_JSON",
                    file=sys.stderr,
                )
                return 1
            host_port = reserved_ports[port_name]
            run_cmd.extend(["-p", f"127.0.0.1:{host_port}:{container_port}"])
        for vol_name in svc.volumes:
            vol_key = volume_env_name(vol_name)
            host_path = os.environ.get(vol_key)
            if not host_path:
                print(
                    f"service {svc.name!r} volume {vol_name!r} missing {vol_key} in environment",
                    file=sys.stderr,
                )
                return 1
            mount_path = vol_map[vol_name].mount
            assert mount_path is not None
            run_cmd.extend(["-v", f"{host_path}:{mount_path}"])
        for tmpfs_path in svc.tmpfs:
            run_cmd.extend(["--tmpfs", tmpfs_path])

        # Fixed environment convention (zero templating) + service literal env.
        container_env: dict[str, str] = {
            "COBOX_INSTANCE": instance,
            "COBOX_APP": manifest.app,
        }
        for port_name, host_port in sorted(reserved_ports.items()):
            container_env[port_env_name(port_name)] = str(host_port)
        for vol_name in svc.volumes:
            mount_path = vol_map[vol_name].mount
            assert mount_path is not None
            container_env[volume_env_name(vol_name)] = mount_path
        for key, value in svc.env:
            container_env[key] = value
        for key, value in container_env.items():
            run_cmd.extend(["-e", f"{key}={value}"])

        run_cmd.append(resolved_images[svc.name])
        run_cmd.extend(svc.command)

        result = subprocess.run(
            run_cmd,
            cwd=checkout,
            stdin=subprocess.DEVNULL,
            stdout=sys.stderr,
            stderr=sys.stderr,
        )
        if result.returncode != 0:
            print(
                f"docker run failed for service {svc.name!r} (exit={result.returncode})",
                file=sys.stderr,
            )
            return result.returncode or 1
    return 0


def _pgid_alive(pgid: int) -> bool:
    """Return True if any process in process group `pgid` still exists."""
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _terminate_children(
    children: list[tuple[str, subprocess.Popen[bytes]]], *, grace_seconds: float
) -> bool:
    """Forward SIGTERM to every child process group; escalate to SIGKILL after grace.

    Signals every launched process group even if the direct child already exited so
    orphaned grandchildren cannot outlive the host stack.
    Returns True iff every child exited cleanly (0 or terminated by SIGTERM without SIGKILL).
    """
    for _, proc in children:
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(proc.pid, signal.SIGTERM)
    deadline = time.monotonic() + grace_seconds
    while time.monotonic() < deadline:
        if all(proc.poll() is not None and not _pgid_alive(proc.pid) for _, proc in children):
            break
        time.sleep(0.05)
    killed_hard = False
    for name, proc in children:
        direct_alive = proc.poll() is None
        group_alive = _pgid_alive(proc.pid)
        if direct_alive or group_alive:
            killed_hard = True
            print(
                f"process {name!r} did not exit within {grace_seconds:.1f}s; sending SIGKILL",
                file=sys.stderr,
            )
            with suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, signal.SIGKILL)
    for _, proc in children:
        with suppress(Exception):
            proc.wait(timeout=5)
    if killed_hard:
        return False
    clean_codes = {0, -signal.SIGTERM, 128 + signal.SIGTERM, -signal.SIGINT, 128 + signal.SIGINT}
    return all(proc.returncode in clean_codes for _, proc in children)


def _run_start_host(instance: str, checkout: Path, *, stop_grace: float) -> int:
    manifest = read_manifest(checkout)
    if not manifest.is_declarative or manifest.runtime != "host":
        print(
            f"cobox.yaml at {checkout} is not a declarative host manifest",
            file=sys.stderr,
        )
        return 1
    try:
        raw_ports = os.environ.get("COBOX_PORTS_JSON") or "{}"
        reserved_ports: dict[str, int] = json.loads(raw_ports)
    except ValueError as error:
        print(f"invalid PORTS_JSON: {error}", file=sys.stderr)
        return 1

    shutting_down = False

    def _handle_stop(_signum: int, _frame: Any) -> None:
        nonlocal shutting_down
        shutting_down = True

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    base_env = os.environ.copy()
    ports_json = json.dumps(reserved_ports, sort_keys=True)
    base_env["COBOX_INSTANCE"] = instance
    base_env["COBOX_APP"] = manifest.app
    base_env["COBOX_CHECKOUT"] = str(checkout)
    base_env["COBOX_PORTS_JSON"] = ports_json
    for port_name, host_port in sorted(reserved_ports.items()):
        base_env[port_env_name(port_name)] = str(host_port)

    children: list[tuple[str, subprocess.Popen[bytes]]] = []
    try:
        for proc_spec in manifest.ordered_processes():
            for vol_name in proc_spec.volumes:
                vol_key = volume_env_name(vol_name)
                vol_val = base_env.get(vol_key)
                if not vol_val:
                    print(
                        f"process {proc_spec.name!r} volume {vol_name!r} missing "
                        f"{vol_key} in environment",
                        file=sys.stderr,
                    )
                    _terminate_children(children, grace_seconds=stop_grace)
                    return 1
                base_env[vol_key] = vol_val
            cwd = (checkout / proc_spec.cwd).resolve() if proc_spec.cwd else checkout
            if not cwd.is_dir() or not cwd.is_relative_to(checkout.resolve()):
                print(
                    f"process {proc_spec.name!r} cwd {proc_spec.cwd!r} is missing or outside "
                    "checkout",
                    file=sys.stderr,
                )
                _terminate_children(children, grace_seconds=stop_grace)
                return 1
            argv = _resolve_host_command(proc_spec.command, cwd=cwd, checkout=checkout)
            proc_env = base_env | dict(proc_spec.env)
            try:
                child = subprocess.Popen(
                    argv,
                    cwd=cwd,
                    env=proc_env,
                    stdin=subprocess.DEVNULL,
                    start_new_session=True,
                )
            except OSError as error:
                print(f"failed to launch process {proc_spec.name!r}: {error}", file=sys.stderr)
                _terminate_children(children, grace_seconds=stop_grace)
                return 1
            children.append((proc_spec.name, child))

        while not shutting_down:
            for name, child in children:
                rc = child.poll()
                if rc is not None:
                    if shutting_down:
                        break
                    print(
                        f"process {name!r} exited unexpectedly with code {rc}",
                        file=sys.stderr,
                    )
                    _terminate_children(children, grace_seconds=stop_grace)
                    return rc if rc > 0 else (128 - rc if rc < 0 else 1)
            time.sleep(0.05)

        clean = _terminate_children(children, grace_seconds=stop_grace)
        return 0 if clean else 1
    except Exception as error:
        print(f"host runner failed: {error}", file=sys.stderr)
        _terminate_children(children, grace_seconds=stop_grace)
        return 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="cobox.hangar.app.declarative")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("start-container", "start-host", "run-host"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--instance", required=True)
        cmd.add_argument("--checkout", required=True)
        if name in {"start-host", "run-host"}:
            cmd.add_argument("--stop-grace", type=float, default=DEFAULT_HOST_STOP_GRACE_SECONDS)
    args = parser.parse_args(argv)
    checkout = Path(args.checkout).resolve()
    if args.command == "start-container":
        return _run_start_container(args.instance, checkout)
    return _run_start_host(args.instance, checkout, stop_grace=args.stop_grace)


if __name__ == "__main__":
    raise SystemExit(main())
