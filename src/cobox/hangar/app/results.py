"""Typed adapter answers. App-owned evidence remains verbatim JSON."""

from __future__ import annotations

import dataclasses
import re
from dataclasses import MISSING, dataclass, fields
from typing import Any, NotRequired, TypedDict, get_args, get_origin, get_type_hints, is_typeddict

VOLUME_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")


class QdrantCollection(TypedDict):
    family: str
    spec: dict[str, Any]


class Qdrant(TypedDict):
    alias_prefix: str
    collections: list[QdrantCollection]


class Stack(TypedDict):
    instance: str
    checkout: str
    pid: int
    ui_port: NotRequired[int | None]


class RecipeTimeouts(TypedDict):
    setup_s: int
    prepare_s: int
    verify_s: int
    inputs_s: NotRequired[int]


class Blocker(TypedDict):
    code: str
    reason: str
    evidence: dict[str, Any]


class FixtureCompatibility(TypedDict):
    artifacts: str
    compatible: bool
    blockers: list[Blocker]
    qdrant_index_additions: list[str]


class SelftestCheck(TypedDict):
    name: str
    ok: bool
    detail: NotRequired[str | None]


# Result fields cobox fills itself; an adapter's JSON never sets them.
NOT_ANSWER_KEYS = frozenset({"raw", "stderr_tail"})


@dataclass(frozen=True)
class Result:
    raw: dict[str, Any]
    # The adapter's stderr tail, kept for failure reasons.
    stderr_tail: str = dataclasses.field(default="", kw_only=True, repr=False)


@dataclass(frozen=True)
class Describe(Result):
    namespace: str
    release: str
    app_host: str
    base_url: str
    ingress_url: str
    ports: dict[str, int]
    databases: dict[str, str]
    qdrant: Qdrant | None = None
    # Stores the adapter carries in fixtures itself (`fixture capture` and `fixture restore`).
    app_stores: list[str] | None = None
    # Persistent volumes managed by cobox CoW volume fixtures (ADR 0027).
    volumes: dict[str, dict[str, Any]] | None = None
    # Optional runtime declaration echoed by the adapter ("kubernetes", "host", or "container").
    runtime: str | None = None
    # Optional configuration provenance reported by declarative shorthand (ADR 0027).
    configuration_default: bool | None = None
    configuration_fingerprint: str | None = None

    @property
    def declared_volumes(self) -> dict[str, dict[str, Any]]:
        return self.volumes or {}


@dataclass(frozen=True)
class Discover(Result):
    stacks: list[Stack]


@dataclass(frozen=True)
class Ready(Result):
    state: str
    reason: str | None = None
    revision: str | None = None
    build_identity: str | None = None
    configuration_fingerprint: str | None = None
    configuration_default: bool | None = None
    qdrant_url: str | None = None
    # The PostgreSQL server the running app uses, as pg_control_system() reports it.
    postgres_system_identifier: str | None = None
    stalled: str | None = None
    progress: str | None = None
    waiting: str | None = None


@dataclass(frozen=True)
class Retry(Result):
    retried: list[str]


@dataclass(frozen=True)
class Stop(Result):
    warnings: list[str]


@dataclass(frozen=True)
class RetargetCheck(Result):
    allowed: bool
    evidence: dict[str, Any]
    reason: str | None = None
    expected_configuration_fingerprint: str | None = None
    qdrant: Qdrant | None = None


@dataclass(frozen=True)
class RecoverCheck(Result):
    allowed: bool
    evidence: dict[str, Any]
    reason: str | None = None
    owned_ports: list[int] = dataclasses.field(default_factory=list)


@dataclass(frozen=True)
class RetargetApply(Result):
    revision: str
    build_identity: str
    configuration_fingerprint: str


@dataclass(frozen=True)
class ProviderCheck(Result):
    result: str
    routes: Any
    reason: str | None = None


@dataclass(frozen=True)
class Identity(Result):
    identity: str
    paths: list[str]
    migrations_tree: str


@dataclass(frozen=True)
class FixtureInputs(Result):
    inputs: str
    summary: str | None = None


@dataclass(frozen=True)
class FixtureRecipe(Result):
    recipe: dict[str, Any]
    manual: bool
    state_file: str | None
    timeouts: RecipeTimeouts


@dataclass(frozen=True)
class FixtureOperation(Result):
    """The shared setup, prepare and verify answer."""

    ok: bool
    details: dict[str, Any]
    reason: str | None = None
    smoke: dict[str, Any] | None = None


@dataclass(frozen=True)
class FixtureAttachState(Result):
    state_file: str


@dataclass(frozen=True)
class FixtureEvidence(Result):
    ok: bool
    evidence: dict[str, Any]
    reason: str | None = None


@dataclass(frozen=True)
class FixtureCheck(Result):
    fixtures: list[FixtureCompatibility]


@dataclass(frozen=True)
class FixtureCheckAttached(Result):
    status: str
    checks: dict[str, Any]
    reason: str | None = None


@dataclass(frozen=True)
class Selftest(Result):
    ok: bool
    checks: list[SelftestCheck]


def _validate(value: Any, annotation: Any, key: str) -> None:
    """Validate required structure; never interpret opaque evidence or extra keys."""
    if annotation is Any:
        return
    if is_typeddict(annotation):
        if not isinstance(value, dict):
            raise ValueError(f"{key} must be an object")
        hints = get_type_hints(annotation, include_extras=True)
        for name, hint in hints.items():
            if get_origin(hint) is NotRequired:
                if name in value:
                    _validate(value[name], get_args(hint)[0], f"{key}.{name}")
                continue
            if name not in value:
                raise ValueError(f"missing required key {key}.{name}")
            _validate(value[name], hint, f"{key}.{name}")
        return
    origin, args = get_origin(annotation), get_args(annotation)
    if args and type(None) in args:
        if value is None:
            return
        for option in args:
            if option is not type(None):
                _validate(value, option, key)
                return
    if origin in (list, dict):
        if not isinstance(value, origin):
            raise ValueError(f"{key} must be a {origin.__name__}")
        if origin is list:
            for index, item in enumerate(value):
                _validate(item, args[0], f"{key}[{index}]")
        else:
            for name, item in value.items():
                _validate(name, args[0], f"{key} key")
                _validate(item, args[1], f"{key}.{name}")
        return
    # bool is an int subclass in Python, but not an integer in this contract.
    if type(value) is not annotation:
        raise ValueError(f"{key} must be {annotation.__name__}")


def _parse_describe_volumes(raw: Any) -> dict[str, dict[str, Any]] | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError("volumes must be an object")
    normalized: dict[str, dict[str, Any]] = {}
    env_names: dict[str, str] = {}
    for name, spec in raw.items():
        if not isinstance(name, str) or not VOLUME_NAME_RE.fullmatch(name):
            raise ValueError(
                f"volumes key {name!r} must be a safe non-empty name matching "
                "^[a-z0-9][a-z0-9_-]{0,62}$"
            )
        env_key = "COBOX_VOLUME_" + name.replace("-", "_").upper()
        if env_key in env_names:
            raise ValueError(f"volumes {env_names[env_key]!r} and {name!r} collide on {env_key}")
        env_names[env_key] = name
        if isinstance(spec, str):
            if not spec.strip() or "\x00" in spec:
                raise ValueError(f"volumes.{name} mount path must be a non-empty string")
            normalized[name] = {"mount": spec}
        elif isinstance(spec, dict):
            mount = spec.get("mount")
            if mount is not None and (
                not isinstance(mount, str) or not mount.strip() or "\x00" in mount
            ):
                raise ValueError(f"volumes.{name}.mount must be a non-empty string")
            normalized[name] = dict(spec)
        else:
            raise ValueError(f"volumes.{name} must be an object or non-empty string")
    return normalized


def parse_result[T: Result](kind: type[T], raw: dict[str, Any]) -> T:
    hints = get_type_hints(kind)
    values: dict[str, Any] = {"raw": raw}
    for field in fields(kind):
        if field.name in NOT_ANSWER_KEYS:
            continue
        if field.default is MISSING:
            if field.name not in raw:
                raise ValueError(f"missing required key {field.name}")
            _validate(raw[field.name], hints[field.name], field.name)
        if field.name in raw:
            if kind is Describe and field.name == "volumes":
                values["volumes"] = _parse_describe_volumes(raw["volumes"])
            else:
                _validate(raw[field.name], hints[field.name], field.name)
                values[field.name] = raw[field.name]
    required_text = {
        Describe: ("namespace", "release"),
        Identity: ("identity", "migrations_tree"),
        FixtureInputs: ("inputs",),
        RetargetApply: ("revision", "build_identity", "configuration_fingerprint"),
    }
    for key in required_text.get(kind, ()):
        if not raw[key].strip():
            raise ValueError(f"{key} must not be empty")
    for key in (
        "revision",
        "postgres_system_identifier",
        "expected_configuration_fingerprint",
        "configuration_fingerprint",
        "build_identity",
    ):
        if key in raw and raw[key] is not None and not raw[key].strip():
            raise ValueError(f"{key} must not be empty")
    if kind is Describe and any(
        not key.strip() or not value.strip() for key, value in raw["databases"].items()
    ):
        raise ValueError("database roles and names must not be empty")
    if (
        kind is Describe
        and raw.get("runtime") is not None
        and raw["runtime"] not in {"kubernetes", "host", "container"}
    ):
        raise ValueError("runtime must be kubernetes, host, or container")
    if kind is Discover:
        from pathlib import Path

        for stack in raw["stacks"]:
            if (
                not stack["instance"].strip()
                or not Path(stack["checkout"]).is_absolute()
                or stack["pid"] <= 1
            ):
                raise ValueError("discovery needs an instance, absolute checkout and live PID")
    # The optional Qdrant declaration has required members when supplied.
    if kind in (Describe, RetargetCheck) and raw.get("qdrant") is not None:
        _validate(raw["qdrant"], Qdrant, "qdrant")
        if not raw["qdrant"]["alias_prefix"].strip() or any(
            not item["family"].strip() for item in raw["qdrant"]["collections"]
        ):
            raise ValueError("Qdrant alias prefix and families must not be empty")
    if kind is FixtureRecipe:
        if raw["state_file"] is not None and not raw["state_file"].strip():
            raise ValueError("state_file must not be empty")
        for name, timeout in raw["timeouts"].items():
            if timeout <= 0:
                raise ValueError(f"timeouts.{name} must be positive")
    choices = {
        Ready: ("state", {"ready", "starting", "degraded"}),
        ProviderCheck: ("result", {"ok", "transient", "permanent", "unavailable"}),
        FixtureCheckAttached: ("status", {"passed", "failed", "unchecked"}),
    }
    if kind is Ready and raw.get("stalled") not in (None, "retryable", "permanent"):
        raise ValueError("stalled must be retryable, permanent or null")
    if kind in choices:
        key, allowed = choices[kind]
        if raw[key] not in allowed:
            raise ValueError(f"{key} must be one of {', '.join(sorted(allowed))}")
    return kind(**values)
