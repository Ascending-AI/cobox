"""The revision-owned, data-only entry point to an application's adapter."""

from __future__ import annotations

import hashlib
import json
import posixpath
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from cobox.core.refusals import Refusal

SUPPORTED_SCHEMA = 1
PRIMARY_MANIFEST_NAME = "cobox.yaml"
MANIFEST_NAMES = (PRIMARY_MANIFEST_NAME,)
SUPPORTED_RUNTIMES = ("kubernetes", "host", "container")
CORE_HOOKS = ("describe", "start", "ready", "stop")
OPTIONAL_CAPABILITIES = frozenset(
    {
        "discover",
        "pause",
        "recover",
        "retarget",
        "fixtures",
        "provider-check",
        "retry",
        "diagnose",
        "selftest",
    }
)
DECLARATIVE_CONTAINER_CAPABILITIES = frozenset({"pause", "discover", "recover"})
DECLARATIVE_HOST_CAPABILITIES = frozenset({"discover", "recover"})
DECLARATIVE_ALLOWED_CAPABILITIES = frozenset({"pause", "discover", "recover"})

_IDENTIFIER_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")
_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SERVICE_USER_RE = re.compile(r"^[0-9]+(?::[0-9]+)?$")
_MAX_POSIX_ID = 0xFFFFFFFF
_SERVICE_KEYS = frozenset(
    {"image", "build", "command", "user", "env", "volumes", "tmpfs", "ports", "depends_on", "ready"}
)
_PROCESS_KEYS = frozenset({"command", "cwd", "env", "ports", "volumes", "depends_on", "ready"})
_BUILD_KEYS = frozenset({"context", "dockerfile"})
_VOLUME_SPEC_KEYS = frozenset({"mount"})


class AppContractError(RuntimeError):
    """A contract error whose message is suitable for display to the caller."""


class UnsupportedCapability(Refusal, AppContractError):
    """The app manifest does not declare the optional capability this operation requires."""

    def __init__(
        self,
        app: str,
        capability: str,
        next_command: str | None = None,
        *,
        reason: str | None = None,
    ) -> None:
        self.app = app
        self.capability = capability
        if reason is None:
            reason = f"app {app!r} does not declare the {capability!r} capability"
        if next_command is None:
            next_command = (
                f"add {capability!r} to capabilities in cobox.yaml "
                "and implement its adapter subcommand"
            )
        super().__init__(reason, next_command)


class RecipeHasNoFixture(AppContractError):
    """The adapter answered that this recipe has no reusable fixture state."""

    def __init__(self, recipe: str, next_command: str) -> None:
        self.recipe = recipe
        self.next_command = next_command
        super().__init__(
            f"recipe {recipe} has no reusable fixture; deploy without --recipe "
            f"and let the suite set up its trial data; next: {next_command}"
        )


class RevisionRefused(AppContractError):
    """A request's revision names nothing cobox may read; the message names the next command."""


class LegacyManifestError(Refusal, AppContractError):
    """The checkout has no supported application contract."""


class MissingManifestError(LegacyManifestError):
    """The checkout has no cobox.yaml."""


@dataclass(frozen=True)
class ReadyProbe:
    """Data-only readiness probe for a declarative service or host process."""

    kind: str  # "http" | "tcp" | "exec"
    path: str | None = None
    port: str | None = None
    command: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        if self.kind == "http":
            return {"http": self.path, "port": self.port}
        if self.kind == "tcp":
            return {"tcp": True, "port": self.port}
        return {"exec": list(self.command)}


@dataclass(frozen=True)
class VolumeSpec:
    """Declarative persistent volume managed by cobox CoW volume fixtures (ADR 0027)."""

    name: str
    mount: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"mount": self.mount} if self.mount is not None else {}


@dataclass(frozen=True)
class BuildSpec:
    """Container image build context relative to the repository checkout."""

    context: str
    dockerfile: str | None = None

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"context": self.context}
        if self.dockerfile is not None:
            data["dockerfile"] = self.dockerfile
        return data


@dataclass(frozen=True)
class ServiceSpec:
    """One declarative container service (`runtime: container`)."""

    name: str
    image: str | None = None
    build: BuildSpec | None = None
    command: tuple[str, ...] = ()
    user: str | None = None
    env: tuple[tuple[str, str], ...] = ()
    volumes: tuple[str, ...] = ()
    tmpfs: tuple[str, ...] = ()
    ports: tuple[tuple[str, int], ...] = ()
    depends_on: tuple[str, ...] = ()
    ready: ReadyProbe | None = None

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "name": self.name,
            "image": self.image,
            "build": self.build.as_dict() if self.build is not None else None,
            "command": list(self.command),
            "env": dict(self.env),
            "volumes": list(self.volumes),
            "tmpfs": list(self.tmpfs),
            "ports": dict(self.ports),
            "depends_on": list(self.depends_on),
            "ready": self.ready.as_dict() if self.ready is not None else None,
        }
        if self.user is not None:
            data["user"] = self.user
        return data


@dataclass(frozen=True)
class ProcessSpec:
    """One declarative host process (`runtime: host`)."""

    name: str
    command: tuple[str, ...]
    cwd: str | None = None
    env: tuple[tuple[str, str], ...] = ()
    ports: tuple[str, ...] = ()
    volumes: tuple[str, ...] = ()
    depends_on: tuple[str, ...] = ()
    ready: ReadyProbe | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "command": list(self.command),
            "cwd": self.cwd,
            "env": dict(self.env),
            "ports": list(self.ports),
            "volumes": list(self.volumes),
            "depends_on": list(self.depends_on),
            "ready": self.ready.as_dict() if self.ready is not None else None,
        }


@dataclass(frozen=True)
class AppManifest:
    schema: int
    app: str
    # None: the app needs no box secrets file.
    secrets: str | None
    adapter: tuple[str, ...] = ()
    revision: str | None = None
    # "kubernetes", "host", or "container": where the app's stacks run (ADR 0021, ADR 0027).
    runtime: str = "kubernetes"
    checkout: Path | None = None
    # Optional capabilities declared in cobox.yaml. Absent means the full contract for
    # external adapters, and runtime-specific defaults (without fixtures) for declarative shorthand.
    capabilities: frozenset[str] = OPTIONAL_CAPABILITIES
    capabilities_declared: bool = False
    # Declarative shorthand definitions (ADR 0027 Section 4). Empty for external adapters.
    volumes: tuple[VolumeSpec, ...] = ()
    services: tuple[ServiceSpec, ...] = ()
    processes: tuple[ProcessSpec, ...] = ()
    filename: str = PRIMARY_MANIFEST_NAME

    @property
    def is_declarative(self) -> bool:
        return bool(self.services or self.processes)

    def supports(self, capability: str) -> bool:
        return capability in self.capabilities

    def volume_map(self) -> dict[str, VolumeSpec]:
        return {volume.name: volume for volume in self.volumes}

    def ordered_services(self) -> tuple[ServiceSpec, ...]:
        """Services in topological `depends_on` order (dependencies first)."""
        if not self.services:
            return ()
        by_name = {service.name: service for service in self.services}
        order = _topological_order(
            [(service.name, service.depends_on) for service in self.services],
            prefix="cobox.yaml services",
        )
        return tuple(by_name[name] for name in order)

    def ordered_processes(self) -> tuple[ProcessSpec, ...]:
        """Processes in topological `depends_on` order (dependencies first)."""
        if not self.processes:
            return ()
        by_name = {proc.name: proc for proc in self.processes}
        order = _topological_order(
            [(proc.name, proc.depends_on) for proc in self.processes],
            prefix="cobox.yaml processes",
        )
        return tuple(by_name[name] for name in order)

    def all_port_names(self) -> tuple[str, ...]:
        """All declared logical port names in stable manifest declaration order."""
        names: list[str] = []
        for service in self.services:
            for port_name, _ in service.ports:
                names.append(port_name)
        for proc in self.processes:
            for port_name in proc.ports:
                names.append(port_name)
        return tuple(names)

    def configuration_fingerprint(self) -> str:
        """Deterministic SHA-256 digest of normalized declarative services, processes & volumes."""
        payload = {
            "schema": self.schema,
            "runtime": self.runtime,
            "volumes": {v.name: v.as_dict() for v in sorted(self.volumes, key=lambda x: x.name)},
            "services": {s.name: s.as_dict() for s in sorted(self.services, key=lambda x: x.name)},
            "processes": {
                p.name: p.as_dict() for p in sorted(self.processes, key=lambda x: x.name)
            },
        }
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _validate_relative_path(value: Any, *, field: str, prefix: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise AppContractError(
            f"{prefix} {field} must be a non-empty relative path; next: fix {field} in cobox.yaml"
        )
    path = Path(value)
    if path.is_absolute() or ".." in path.parts:
        raise AppContractError(
            f"{prefix} {field} {value!r} must be a relative path with no '..'; "
            f"next: use a relative path inside the repository for {field} in cobox.yaml"
        )
    return value


def _validate_container_mount_path(value: Any, *, field: str, prefix: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise AppContractError(
            f"{prefix} {field} must be an absolute container mount path; "
            f'next: set {field} to an absolute path like "/var/lib/data" in cobox.yaml'
        )
    if not value.startswith("/"):
        raise AppContractError(
            f"{prefix} {field} {value!r} must be an absolute container mount path starting "
            f'with "/"; next: set {field} to an absolute path like "/var/lib/data" in cobox.yaml'
        )
    raw_parts = value.split("/")
    if ".." in raw_parts:
        raise AppContractError(
            f"{prefix} {field} {value!r} must not contain '..' path segments; "
            f"next: use a clean absolute mount path for {field} in cobox.yaml"
        )
    normalized = posixpath.normpath(value)
    if normalized == "/":
        raise AppContractError(
            f"{prefix} {field} cannot mount over root '/'; "
            f'next: use a subdirectory mount path like "/data" for {field} in cobox.yaml'
        )
    return normalized


def _validate_string_list(
    value: Any, *, field: str, prefix: str, allow_empty: bool = False
) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise AppContractError(
            f"{prefix} {field} must be a list of strings; next: fix {field} in cobox.yaml"
        )
    if not allow_empty and not value:
        raise AppContractError(
            f"{prefix} {field} must be a non-empty list of strings; next: fix {field} in cobox.yaml"
        )
    if any("\x00" in item for item in value):
        raise AppContractError(
            f"{prefix} {field} entries must not contain NUL bytes; next: fix {field} in cobox.yaml"
        )
    return tuple(value)


def _validate_service_user(value: Any, *, field: str, prefix: str) -> str:
    if isinstance(value, str):
        if value == "current":
            return value
        if _SERVICE_USER_RE.fullmatch(value) and all(
            int(part) <= _MAX_POSIX_ID for part in value.split(":")
        ):
            return value
    raise AppContractError(
        f"{prefix} {field} must be 'current' or a numeric '<uid>' / '<uid>:<gid>' string "
        "(no leading '-' or invalid characters); "
        f'next: set {field} to "current" or a quoted "<uid>:<gid>" like "1000:1000" in cobox.yaml'
    )


def _validate_env(value: Any, *, field: str, prefix: str) -> tuple[tuple[str, str], ...]:
    if not isinstance(value, dict):
        raise AppContractError(
            f"{prefix} {field} must be a mapping of string keys to string values; "
            f"next: fix {field} in cobox.yaml"
        )
    items: list[tuple[str, str]] = []
    for key, val in value.items():
        if not isinstance(key, str) or not _ENV_KEY_RE.fullmatch(key):
            raise AppContractError(
                f"{prefix} {field} has invalid environment variable name {key!r}; "
                f"next: use [A-Za-z_][A-Za-z0-9_]* keys in {field}"
            )
        if not isinstance(val, str) or "\x00" in val:
            raise AppContractError(
                f"{prefix} {field}.{key} must be a string (no templates or non-string scalars); "
                f"next: quote {field}.{key} as a string in cobox.yaml"
            )
        items.append((key, val))
    return tuple(items)


def _parse_ready_probe(
    raw: Any,
    *,
    field: str,
    prefix: str,
    declared_ports: set[str],
) -> ReadyProbe:
    if not isinstance(raw, dict) or not raw:
        raise AppContractError(
            f"{prefix} {field} must be a mapping with http/port, tcp/port, or exec; "
            f"next: fix {field} in cobox.yaml"
        )
    probe_kinds = [k for k in ("http", "tcp", "exec") if k in raw]
    if len(probe_kinds) != 1:
        raise AppContractError(
            f"{prefix} {field} must specify exactly one of 'http', 'tcp', or 'exec'; "
            f"next: fix {field} in cobox.yaml"
        )
    kind = probe_kinds[0]
    allowed = {"exec"} if kind == "exec" else {kind, "port"}
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise AppContractError(
            f"{prefix} {field} has unknown key {unknown[0]!r}; "
            f"next: use only {', '.join(sorted(allowed))} in {field}"
        )
    if kind == "exec":
        command = _validate_string_list(raw["exec"], field=f"{field}.exec", prefix=prefix)
        return ReadyProbe(kind="exec", command=command)
    port = raw.get("port")
    if not isinstance(port, str) or not port.strip():
        raise AppContractError(
            f"{prefix} {field}.port must name a declared port; "
            f"next: set {field}.port to one of this entry's declared ports in cobox.yaml"
        )
    if port not in declared_ports:
        available = ", ".join(sorted(declared_ports)) if declared_ports else "none"
        raise AppContractError(
            f"{prefix} {field}.port references undeclared port {port!r} "
            f"(declared ports: {available}); "
            f"next: declare port {port!r} or update {field}.port in cobox.yaml"
        )
    if kind == "http":
        path = raw["http"]
        if (
            not isinstance(path, str)
            or not path.startswith("/")
            or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in path)
        ):
            raise AppContractError(
                f"{prefix} {field}.http must be a path starting with '/' without whitespace or "
                f'control characters; next: set {field}.http to a path like "/healthz" '
                "in cobox.yaml"
            )
        return ReadyProbe(kind="http", path=path, port=port)
    # tcp
    if type(raw["tcp"]) is not bool or raw["tcp"] is not True:
        raise AppContractError(
            f"{prefix} {field}.tcp must be true; next: set {field}.tcp: true in cobox.yaml"
        )
    return ReadyProbe(kind="tcp", port=port)


def _topological_order(
    entries: list[tuple[str, tuple[str, ...]]],
    *,
    prefix: str,
) -> list[str]:
    """Return dependency-first topological order, failing fast on unknown targets or cycles."""
    names = [name for name, _ in entries]
    known = set(names)
    deps_map: dict[str, tuple[str, ...]] = {}
    for name, deps in entries:
        for dep in deps:
            if dep == name:
                raise AppContractError(
                    f"{prefix} {name!r} cannot depend on itself in depends_on; "
                    "next: remove the self-reference from depends_on in cobox.yaml"
                )
            if dep not in known:
                raise AppContractError(
                    f"{prefix} {name!r} depends_on unknown entry {dep!r}; "
                    f"next: declare {dep!r} or fix depends_on in cobox.yaml"
                )
        deps_map[name] = deps

    # DFS with explicit path tracking for deterministic cycle diagnostics and order.
    visiting: list[str] = []
    visiting_set: set[str] = set()
    visited: set[str] = set()
    order: list[str] = []

    def visit(node: str) -> None:
        if node in visited:
            return
        if node in visiting_set:
            cycle_start = visiting.index(node)
            cycle = " -> ".join([*visiting[cycle_start:], node])
            raise AppContractError(
                f"{prefix} depends_on contains a cycle: {cycle}; "
                "next: break the circular depends_on dependency in cobox.yaml"
            )
        visiting.append(node)
        visiting_set.add(node)
        for dep in deps_map[node]:
            visit(dep)
        visiting.pop()
        visiting_set.remove(node)
        visited.add(node)
        order.append(node)

    for name in names:
        visit(name)
    return order


def _parse_volumes(raw: Any, *, runtime: str, prefix: str) -> tuple[VolumeSpec, ...]:
    if not isinstance(raw, dict):
        raise AppContractError(
            f"{prefix} volumes must be a mapping; next: declare volumes as <name>: {{mount: ...}}"
        )
    volumes: list[VolumeSpec] = []
    env_names: dict[str, str] = {}
    for name, spec in raw.items():
        if not isinstance(name, str) or not _IDENTIFIER_RE.fullmatch(name):
            raise AppContractError(
                f"{prefix} volume name {name!r} must match ^[a-z0-9][a-z0-9_-]{{0,62}}$; "
                "next: rename the volume in cobox.yaml"
            )
        env_key = "COBOX_VOLUME_" + name.replace("-", "_").upper()
        if env_key in env_names:
            raise AppContractError(
                f"{prefix} volumes {env_names[env_key]!r} and {name!r} collide on {env_key}; "
                "next: rename one of the volumes in cobox.yaml"
            )
        env_names[env_key] = name
        if spec is None and runtime == "host":
            spec = {}
        if not isinstance(spec, dict):
            raise AppContractError(
                f"{prefix} volumes.{name} must be a mapping; "
                f'next: write volumes.{name} as {{mount: "/path"}} in cobox.yaml'
            )
        unknown = sorted(set(spec) - _VOLUME_SPEC_KEYS)
        if unknown:
            raise AppContractError(
                f"{prefix} volumes.{name} has unknown key {unknown[0]!r}; "
                "next: use only 'mount' in volume definitions"
            )
        mount = spec.get("mount")
        if runtime == "container":
            if mount is None:
                raise AppContractError(
                    f"{prefix} volumes.{name}.mount is required for runtime: container; "
                    f'next: set volumes.{name}.mount to an absolute path like "/data" in cobox.yaml'
                )
            normalized_mount = _validate_container_mount_path(
                mount, field=f"volumes.{name}.mount", prefix=prefix
            )
            volumes.append(VolumeSpec(name=name, mount=normalized_mount))
        else:
            if mount is not None and (
                not isinstance(mount, str)
                or not mount.strip()
                or "\x00" in mount
                or ".." in Path(mount).parts
            ):
                raise AppContractError(
                    f"{prefix} volumes.{name}.mount must be a non-empty safe path; "
                    f"next: fix volumes.{name}.mount in cobox.yaml"
                )
            volumes.append(VolumeSpec(name=name, mount=mount))
    return tuple(volumes)


def _parse_services(
    raw: Any,
    *,
    volumes: dict[str, VolumeSpec],
    prefix: str,
) -> tuple[ServiceSpec, ...]:
    if not isinstance(raw, dict) or not raw:
        raise AppContractError(
            f"{prefix} services must be a non-empty mapping; "
            "next: declare at least one service under services: in cobox.yaml"
        )
    services: list[ServiceSpec] = []
    all_ports: dict[str, str] = {}
    all_port_envs: dict[str, str] = {}
    for svc_name, spec in raw.items():
        if not isinstance(svc_name, str) or not _IDENTIFIER_RE.fullmatch(svc_name):
            raise AppContractError(
                f"{prefix} service name {svc_name!r} must match ^[a-z0-9][a-z0-9_-]{{0,62}}$; "
                "next: rename the service in cobox.yaml"
            )
        field = f"services.{svc_name}"
        if not isinstance(spec, dict):
            raise AppContractError(
                f"{prefix} {field} must be a mapping; next: fix {field} in cobox.yaml"
            )
        unknown = sorted(set(spec) - _SERVICE_KEYS)
        if unknown:
            raise AppContractError(
                f"{prefix} {field} has unknown key {unknown[0]!r}; "
                f"next: use only {', '.join(sorted(_SERVICE_KEYS))} in {field}"
            )
        has_image = "image" in spec
        has_build = "build" in spec
        if has_image == has_build:
            raise AppContractError(
                f"{prefix} {field} must specify exactly one of 'image' or 'build'; "
                f"next: set either image: or build: on {field} in cobox.yaml"
            )
        image: str | None = None
        build: BuildSpec | None = None
        if has_image:
            raw_image = spec["image"]
            if (
                not isinstance(raw_image, str)
                or not raw_image.strip()
                or raw_image.startswith("-")
                or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw_image)
            ):
                raise AppContractError(
                    f"{prefix} {field}.image must be a non-empty image reference not starting "
                    "with '-' and without whitespace or control characters; "
                    f"next: fix {field}.image in cobox.yaml"
                )
            image = raw_image
        else:
            raw_build = spec["build"]
            if isinstance(raw_build, str):
                context = _validate_relative_path(raw_build, field=f"{field}.build", prefix=prefix)
                build = BuildSpec(context=context)
            elif isinstance(raw_build, dict):
                unknown_build = sorted(set(raw_build) - _BUILD_KEYS)
                if unknown_build:
                    raise AppContractError(
                        f"{prefix} {field}.build has unknown key {unknown_build[0]!r}; "
                        "next: use only 'context' and optional 'dockerfile' in build:"
                    )
                if "context" not in raw_build:
                    raise AppContractError(
                        f"{prefix} {field}.build is missing required key 'context'; "
                        f"next: set {field}.build.context in cobox.yaml"
                    )
                context = _validate_relative_path(
                    raw_build["context"], field=f"{field}.build.context", prefix=prefix
                )
                dockerfile = (
                    _validate_relative_path(
                        raw_build["dockerfile"],
                        field=f"{field}.build.dockerfile",
                        prefix=prefix,
                    )
                    if "dockerfile" in raw_build
                    else None
                )
                build = BuildSpec(context=context, dockerfile=dockerfile)
            else:
                raise AppContractError(
                    f"{prefix} {field}.build must be a relative path string or "
                    "{context, dockerfile} mapping; "
                    f"next: fix {field}.build in cobox.yaml"
                )
        command = (
            _validate_string_list(spec["command"], field=f"{field}.command", prefix=prefix)
            if "command" in spec
            else ()
        )
        user = (
            _validate_service_user(spec["user"], field=f"{field}.user", prefix=prefix)
            if "user" in spec
            else None
        )
        env = (
            _validate_env(spec["env"], field=f"{field}.env", prefix=prefix) if "env" in spec else ()
        )
        svc_volumes: list[str] = []
        used_mounts: dict[str, str] = {}
        if "volumes" in spec:
            raw_vols = _validate_string_list(
                spec["volumes"], field=f"{field}.volumes", prefix=prefix, allow_empty=True
            )
            for vol_name in raw_vols:
                if vol_name not in volumes:
                    raise AppContractError(
                        f"{prefix} {field}.volumes references undeclared volume {vol_name!r}; "
                        f"next: declare {vol_name!r} under top-level volumes: in cobox.yaml"
                    )
                if vol_name in svc_volumes:
                    raise AppContractError(
                        f"{prefix} {field}.volumes lists volume {vol_name!r} more than once; "
                        f"next: remove duplicate volume {vol_name!r} from {field}.volumes"
                    )
                mount = volumes[vol_name].mount
                assert mount is not None
                if mount in used_mounts:
                    raise AppContractError(
                        f"{prefix} {field}.volumes maps {used_mounts[mount]!r} and {vol_name!r} "
                        f"to the same mount path {mount!r}; "
                        "next: assign distinct container mount paths under volumes:"
                    )
                used_mounts[mount] = vol_name
                svc_volumes.append(vol_name)
        tmpfs: list[str] = []
        if "tmpfs" in spec:
            raw_tmpfs = _validate_string_list(
                spec["tmpfs"], field=f"{field}.tmpfs", prefix=prefix, allow_empty=True
            )
            for path in raw_tmpfs:
                normalized = _validate_container_mount_path(
                    path, field=f"{field}.tmpfs", prefix=prefix
                )
                if normalized in used_mounts:
                    raise AppContractError(
                        f"{prefix} {field}.tmpfs path {normalized!r} collides with volume "
                        f"{used_mounts[normalized]!r}; "
                        f"next: remove {normalized!r} from tmpfs or change the volume mount"
                    )
                if normalized in tmpfs:
                    raise AppContractError(
                        f"{prefix} {field}.tmpfs lists {normalized!r} more than once; "
                        f"next: deduplicate {field}.tmpfs in cobox.yaml"
                    )
                tmpfs.append(normalized)
        svc_ports: list[tuple[str, int]] = []
        if "ports" in spec:
            raw_ports = spec["ports"]
            if not isinstance(raw_ports, dict):
                raise AppContractError(
                    f"{prefix} {field}.ports must be a mapping of port name to container port int; "
                    f"next: write {field}.ports as {{http: 8080}} in cobox.yaml"
                )
            for port_name, container_port in raw_ports.items():
                if not isinstance(port_name, str) or not _IDENTIFIER_RE.fullmatch(port_name):
                    raise AppContractError(
                        f"{prefix} {field}.ports key {port_name!r} must match "
                        "^[a-z0-9][a-z0-9_-]{0,62}$; next: rename the port in cobox.yaml"
                    )
                if type(container_port) is not int or not (1 <= container_port <= 65535):
                    raise AppContractError(
                        f"{prefix} {field}.ports.{port_name} must be an integer in 1..65535; "
                        f"next: fix {field}.ports.{port_name} in cobox.yaml"
                    )
                if port_name in all_ports:
                    raise AppContractError(
                        f"{prefix} port name {port_name!r} is declared by both "
                        f"{all_ports[port_name]!r} and {svc_name!r}; "
                        "next: use unique logical port names across services in cobox.yaml"
                    )
                env_key = "COBOX_PORT_" + port_name.replace("-", "_").upper()
                if env_key in all_port_envs:
                    raise AppContractError(
                        f"{prefix} ports {all_port_envs[env_key]!r} and {port_name!r} "
                        f"collide on {env_key}; next: rename one of the ports in cobox.yaml"
                    )
                all_ports[port_name] = svc_name
                all_port_envs[env_key] = port_name
                svc_ports.append((port_name, container_port))
        depends_on: tuple[str, ...] = ()
        if "depends_on" in spec:
            raw_deps = _validate_string_list(
                spec["depends_on"],
                field=f"{field}.depends_on",
                prefix=prefix,
                allow_empty=True,
            )
            if len(set(raw_deps)) != len(raw_deps):
                raise AppContractError(
                    f"{prefix} {field}.depends_on contains duplicate entries; "
                    f"next: deduplicate {field}.depends_on in cobox.yaml"
                )
            depends_on = raw_deps
        ready = (
            _parse_ready_probe(
                spec["ready"],
                field=f"{field}.ready",
                prefix=prefix,
                declared_ports={name for name, _ in svc_ports},
            )
            if "ready" in spec
            else None
        )
        services.append(
            ServiceSpec(
                name=svc_name,
                image=image,
                build=build,
                command=command,
                user=user,
                env=env,
                volumes=tuple(svc_volumes),
                tmpfs=tuple(tmpfs),
                ports=tuple(svc_ports),
                depends_on=depends_on,
                ready=ready,
            )
        )
    # Validate all depends_on targets and reject cycles fail-fast.
    _topological_order([(s.name, s.depends_on) for s in services], prefix=f"{prefix} services")
    return tuple(services)


def _parse_processes(
    raw: Any,
    *,
    volumes: dict[str, VolumeSpec],
    prefix: str,
) -> tuple[ProcessSpec, ...]:
    if not isinstance(raw, dict) or not raw:
        raise AppContractError(
            f"{prefix} processes must be a non-empty mapping; "
            "next: declare at least one process under processes: in cobox.yaml"
        )
    processes: list[ProcessSpec] = []
    all_ports: dict[str, str] = {}
    all_port_envs: dict[str, str] = {}
    for proc_name, spec in raw.items():
        if not isinstance(proc_name, str) or not _IDENTIFIER_RE.fullmatch(proc_name):
            raise AppContractError(
                f"{prefix} process name {proc_name!r} must match ^[a-z0-9][a-z0-9_-]{{0,62}}$; "
                "next: rename the process in cobox.yaml"
            )
        field = f"processes.{proc_name}"
        if not isinstance(spec, dict):
            raise AppContractError(
                f"{prefix} {field} must be a mapping; next: fix {field} in cobox.yaml"
            )
        unknown = sorted(set(spec) - _PROCESS_KEYS)
        if unknown:
            raise AppContractError(
                f"{prefix} {field} has unknown key {unknown[0]!r}; "
                f"next: use only {', '.join(sorted(_PROCESS_KEYS))} in {field}"
            )
        if "command" not in spec:
            raise AppContractError(
                f"{prefix} {field} is missing required key 'command'; "
                f"next: set {field}.command as a list of strings in cobox.yaml"
            )
        command = _validate_string_list(spec["command"], field=f"{field}.command", prefix=prefix)
        cwd = (
            _validate_relative_path(spec["cwd"], field=f"{field}.cwd", prefix=prefix)
            if "cwd" in spec
            else None
        )
        env = (
            _validate_env(spec["env"], field=f"{field}.env", prefix=prefix) if "env" in spec else ()
        )
        proc_ports: list[str] = []
        if "ports" in spec:
            raw_ports = _validate_string_list(
                spec["ports"], field=f"{field}.ports", prefix=prefix, allow_empty=True
            )
            for port_name in raw_ports:
                if not _IDENTIFIER_RE.fullmatch(port_name):
                    raise AppContractError(
                        f"{prefix} {field}.ports entry {port_name!r} must match "
                        "^[a-z0-9][a-z0-9_-]{0,62}$; next: rename the port in cobox.yaml"
                    )
                if port_name in all_ports:
                    raise AppContractError(
                        f"{prefix} port name {port_name!r} is declared by both "
                        f"{all_ports[port_name]!r} and {proc_name!r}; "
                        "next: use unique logical port names across processes in cobox.yaml"
                    )
                env_key = "COBOX_PORT_" + port_name.replace("-", "_").upper()
                if env_key in all_port_envs:
                    raise AppContractError(
                        f"{prefix} ports {all_port_envs[env_key]!r} and {port_name!r} "
                        f"collide on {env_key}; next: rename one of the ports in cobox.yaml"
                    )
                all_ports[port_name] = proc_name
                all_port_envs[env_key] = port_name
                proc_ports.append(port_name)
        proc_volumes: list[str] = []
        if "volumes" in spec:
            raw_vols = _validate_string_list(
                spec["volumes"], field=f"{field}.volumes", prefix=prefix, allow_empty=True
            )
            for vol_name in raw_vols:
                if vol_name not in volumes:
                    raise AppContractError(
                        f"{prefix} {field}.volumes references undeclared volume {vol_name!r}; "
                        f"next: declare {vol_name!r} under top-level volumes: in cobox.yaml"
                    )
                if vol_name in proc_volumes:
                    raise AppContractError(
                        f"{prefix} {field}.volumes lists volume {vol_name!r} more than once; "
                        f"next: remove duplicate volume {vol_name!r} from {field}.volumes"
                    )
                proc_volumes.append(vol_name)
        depends_on: tuple[str, ...] = ()
        if "depends_on" in spec:
            raw_deps = _validate_string_list(
                spec["depends_on"],
                field=f"{field}.depends_on",
                prefix=prefix,
                allow_empty=True,
            )
            if len(set(raw_deps)) != len(raw_deps):
                raise AppContractError(
                    f"{prefix} {field}.depends_on contains duplicate entries; "
                    f"next: deduplicate {field}.depends_on in cobox.yaml"
                )
            depends_on = raw_deps
        ready = (
            _parse_ready_probe(
                spec["ready"],
                field=f"{field}.ready",
                prefix=prefix,
                declared_ports=set(proc_ports),
            )
            if "ready" in spec
            else None
        )
        processes.append(
            ProcessSpec(
                name=proc_name,
                command=command,
                cwd=cwd,
                env=env,
                ports=tuple(proc_ports),
                volumes=tuple(proc_volumes),
                depends_on=depends_on,
                ready=ready,
            )
        )
    _topological_order([(p.name, p.depends_on) for p in processes], prefix=f"{prefix} processes")
    return tuple(processes)


def _parse(
    text: str,
    *,
    revision: str | None = None,
    checkout: Path | None = None,
    filename: str = PRIMARY_MANIFEST_NAME,
) -> AppManifest:
    location = revision if revision is not None else str(checkout)
    prefix = f"{filename} at {location}"
    try:
        document = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise AppContractError(f"{prefix} is invalid YAML: {exc}") from exc
    if not isinstance(document, dict):
        raise AppContractError(f"{prefix} must be a mapping")
    # Missing schema has the same next step as any unsupported older schema.
    schema = document.get("schema")
    if type(schema) is not int or schema != SUPPORTED_SCHEMA:
        if type(schema) is int and schema > SUPPORTED_SCHEMA:
            step, command = "run cobox update", "cobox update"
        else:
            step = command = "rebase onto main"
        reason = f"{prefix} has schema {schema}; this cobox supports {SUPPORTED_SCHEMA}; {step}"
        raise LegacyManifestError(reason, command, message=reason)
    keys = {
        "schema",
        "app",
        "secrets",
        "adapter",
        "runtime",
        "capabilities",
        "volumes",
        "services",
        "processes",
    }
    for key in document:
        if key not in keys:
            raise AppContractError(f"{prefix} has unknown key {key!r}")
    if "app" not in document:
        raise AppContractError(f"{prefix} is missing key 'app'")
    app = document.get("app")
    secrets = document.get("secrets")
    if not isinstance(app, str) or re.fullmatch(r"[a-z0-9-]+", app) is None:
        raise AppContractError(f"{prefix} app must match [a-z0-9-]+")
    if "secrets" in document and (
        not isinstance(secrets, str) or Path(secrets).is_absolute() or ".." in Path(secrets).parts
    ):
        raise AppContractError(f"{prefix} secrets must be a relative path with no '..'")
    runtime = document.get("runtime", "kubernetes")
    if runtime not in SUPPORTED_RUNTIMES:
        raise AppContractError(f"{prefix} runtime must be kubernetes, host, or container")

    has_adapter = "adapter" in document
    has_services = "services" in document
    has_processes = "processes" in document
    is_declarative = has_services or has_processes

    if has_services and has_processes:
        raise AppContractError(
            f"{prefix} cannot declare both 'services' and 'processes'; "
            "next: use 'services' with runtime: container or 'processes' with runtime: host"
        )
    if has_adapter and is_declarative:
        raise AppContractError(
            f"{prefix} cannot declare both 'adapter' and inline 'services'/'processes'; "
            "next: keep either 'adapter' or declarative 'services'/'processes' in cobox.yaml"
        )
    if not has_adapter and not is_declarative:
        raise AppContractError(
            f"{prefix} must declare 'adapter', 'services' (for runtime: container), "
            "or 'processes' (for runtime: host); "
            "next: add adapter:, services:, or processes: to cobox.yaml"
        )

    adapter: tuple[str, ...] = ()
    volumes: tuple[VolumeSpec, ...] = ()
    services: tuple[ServiceSpec, ...] = ()
    processes: tuple[ProcessSpec, ...] = ()

    if has_adapter:
        if "volumes" in document:
            raise AppContractError(
                f"{prefix} cannot declare top-level 'volumes' alongside 'adapter'; "
                "external adapters declare volumes via describe.volumes; "
                "next: remove 'volumes' from cobox.yaml or switch to declarative shorthand"
            )
        raw_adapter = document["adapter"]
        if (
            not isinstance(raw_adapter, list)
            or not raw_adapter
            or any(not isinstance(v, str) for v in raw_adapter)
        ):
            raise AppContractError(f"{prefix} adapter must be a non-empty list of strings")
        adapter = tuple(raw_adapter)
    else:
        if has_services and runtime != "container":
            raise AppContractError(
                f"{prefix} declares 'services', which requires runtime: container "
                f"(got {runtime!r}); next: set runtime: container in cobox.yaml"
            )
        if has_processes and runtime != "host":
            raise AppContractError(
                f"{prefix} declares 'processes', which requires runtime: host "
                f"(got {runtime!r}); next: set runtime: host in cobox.yaml"
            )
        if "volumes" in document:
            volumes = _parse_volumes(document["volumes"], runtime=runtime, prefix=prefix)
        volume_map = {volume.name: volume for volume in volumes}
        if has_services:
            services = _parse_services(document["services"], volumes=volume_map, prefix=prefix)
        else:
            processes = _parse_processes(document["processes"], volumes=volume_map, prefix=prefix)

    capabilities_declared = "capabilities" in document
    if capabilities_declared:
        raw_capabilities = document["capabilities"]
        if not isinstance(raw_capabilities, list) or any(
            not isinstance(item, str) for item in raw_capabilities
        ):
            raise AppContractError(f"{prefix} capabilities must be a list of strings")
        unknown_capabilities = [
            item for item in raw_capabilities if item not in OPTIONAL_CAPABILITIES
        ]
        if unknown_capabilities:
            raise AppContractError(
                f"{prefix} has unknown capability {unknown_capabilities[0]!r}; "
                f"use {', '.join(sorted(OPTIONAL_CAPABILITIES))}"
            )
        capabilities = frozenset(raw_capabilities)
        if is_declarative:
            if "fixtures" in capabilities:
                raise AppContractError(
                    f"{prefix} cannot declare 'fixtures' capability on a declarative shorthand "
                    "manifest; recipe-driven fixtures require an external adapter "
                    "(ADR 0027, ADR 0011); "
                    "next: remove 'fixtures' from capabilities or use an external adapter:"
                )
            unsupported = sorted(capabilities - DECLARATIVE_ALLOWED_CAPABILITIES)
            if unsupported:
                raise AppContractError(
                    f"{prefix} declares capability {unsupported[0]!r}, which is not supported "
                    "by declarative shorthand; "
                    f"next: remove {unsupported[0]!r} from capabilities or use an external adapter:"
                )
            if runtime == "host" and "pause" in capabilities and "recover" not in capabilities:
                raise AppContractError(
                    f"{prefix} host runtime declares 'pause' without 'recover'; "
                    "next: add 'recover' to capabilities or remove 'pause'"
                )
    elif is_declarative:
        capabilities = (
            DECLARATIVE_CONTAINER_CAPABILITIES
            if runtime == "container"
            else DECLARATIVE_HOST_CAPABILITIES
        )
    else:
        capabilities = OPTIONAL_CAPABILITIES

    return AppManifest(
        schema,
        app,
        secrets,
        adapter,
        revision=revision,
        checkout=checkout,
        runtime=runtime,
        capabilities=capabilities,
        capabilities_declared=capabilities_declared,
        volumes=volumes,
        services=services,
        processes=processes,
        filename=filename,
    )


def _git_show_manifest(repository: Path, sha: str, filename: str) -> bytes | None:
    try:
        result = subprocess.run(
            ["git", "-C", str(repository), "show", "--end-of-options", f"{sha}:{filename}"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
        )
    except OSError as exc:
        raise AppContractError(f"{filename} at {sha} cannot be read: {exc}") from exc
    if result.returncode:
        return None
    return result.stdout


def read_manifest_at(repository: Path, sha: str) -> AppManifest:
    """Read `cobox.yaml` from Git without changing any checkout."""
    try:
        commit = subprocess.run(
            ["git", "-C", str(repository), "cat-file", "-e", f"{sha}^{{commit}}"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
        )
        if commit.returncode:
            raise AppContractError(
                f"revision {sha} is not in {repository}; fetch it there or pass --repo/--source "
                "with a checkout that has it"
            )
    except OSError as exc:
        raise AppContractError(f"cobox.yaml at {sha} cannot be read: {exc}") from exc
    raw = _git_show_manifest(repository, sha, PRIMARY_MANIFEST_NAME)
    if raw is None:
        raise AppContractError(f"revision {sha} has no {PRIMARY_MANIFEST_NAME}; rebase onto main")
    try:
        text = raw.decode("utf-8")
    except UnicodeError as exc:
        raise AppContractError(f"{PRIMARY_MANIFEST_NAME} at {sha} is not UTF-8") from exc
    return _parse(text, revision=sha, filename=PRIMARY_MANIFEST_NAME)


def read_manifest(checkout: Path) -> AppManifest:
    """Read `cobox.yaml` from the working tree."""
    if not checkout.is_dir():
        raise AppContractError(
            f"checkout {checkout} is gone; restore it or run cobox forget after manual teardown"
        )
    manifest_path = checkout / PRIMARY_MANIFEST_NAME
    try:
        text = manifest_path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise MissingManifestError(
            f"{checkout} has no {PRIMARY_MANIFEST_NAME}; rebase onto main"
        ) from exc
    except (OSError, UnicodeError) as exc:
        raise AppContractError(
            f"{PRIMARY_MANIFEST_NAME} at {checkout} cannot be read: {exc}"
        ) from exc
    return _parse(text, checkout=checkout, filename=PRIMARY_MANIFEST_NAME)


def refusal(error):
    """Use cobox's existing refusal envelope for contract preflight failures."""
    code = "app_contract_unavailable"
    evidence = {}
    if isinstance(error, RecipeHasNoFixture):
        code = "recipe_has_no_fixture"
        evidence = {"recipe": error.recipe, "next_command": error.next_command}
    elif isinstance(error, UnsupportedCapability):
        code = "unsupported_capability"
        evidence = {
            "app": error.app,
            "capability": error.capability,
            "next_command": error.next_command,
        }
    elif isinstance(error, RevisionRefused):
        code = "revision_refused"
    return {
        "action": "blocked",
        "fixture": None,
        "deployment": None,
        "blockers": [{"code": code, "reason": str(error), "evidence": evidence}],
        "fixture_drift": {"summary": str(error), "ingestion_commits": []},
    }
