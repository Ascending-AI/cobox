from __future__ import annotations

import logging
import math
import os
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path
from threading import Lock
from typing import Any
from urllib.parse import unquote, urlsplit

from cobox.core.models import parse_duration

LOAD1_MAX_FLOOR = 4.0
LOAD1_MAX_PER_CPU = 1.5
MEM_AVAILABLE_MIN_GIB_FLOOR = 0.5
MEM_AVAILABLE_MIN_GIB_CAP = 16.0
MEM_AVAILABLE_MIN_FRACTION = 0.125
MEM_AVAILABLE_MIN_GIB_FALLBACK = 1.0


def host_cpu_count() -> int:
    """Logical CPU count on this host, at least 1."""
    return max(1, os.cpu_count() or 1)


def host_memory_total_bytes(proc_root: Path = Path("/proc")) -> int | None:
    """Total physical memory in bytes from /proc/meminfo, falling back to sysconf."""
    try:
        for line in (proc_root / "meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        if pages > 0 and page_size > 0:
            return pages * page_size
    except (OSError, ValueError, AttributeError):
        pass
    return None


def default_load1_max(cpus: int) -> float:
    """Hardware-relative default for ceilings.load1_max."""
    return round(max(LOAD1_MAX_FLOOR, max(1, cpus) * LOAD1_MAX_PER_CPU), 2)


def default_mem_available_min_gib(total_bytes: int | None) -> float:
    """Hardware-relative default for ceilings.mem_available_min_gib."""
    if total_bytes is None or total_bytes <= 0:
        return MEM_AVAILABLE_MIN_GIB_FALLBACK
    total_gib = total_bytes / (1024**3)
    raw = total_gib * MEM_AVAILABLE_MIN_FRACTION
    return round(min(MEM_AVAILABLE_MIN_GIB_CAP, max(MEM_AVAILABLE_MIN_GIB_FLOOR, raw)), 1)


def hardware_ceilings(
    *, cpus: int | None = None, total_memory_bytes: int | None = None
) -> dict[str, float]:
    """Compute host-relative defaults for unspecified load1_max and mem_available_min_gib."""
    detected_cpus = host_cpu_count() if cpus is None else cpus
    detected_mem = host_memory_total_bytes() if total_memory_bytes is None else total_memory_bytes
    return {
        "load1_max": default_load1_max(detected_cpus),
        "mem_available_min_gib": default_mem_available_min_gib(detected_mem),
    }


@dataclass(frozen=True, slots=True)
class FixtureSource:
    capture_instance: str
    state_file: Path


BUILTIN_FORK_TOOL = "git-worktree"
CANONICAL_FORK_STAMP_NAME = "cobox-owner.json"
BUILTIN_FORK_STAMP_NAMES = (CANONICAL_FORK_STAMP_NAME,)
PRIMARY_CONFIG_REL = Path(".config/cobox/config.toml")
PRIMARY_STATE_REL = Path(".local/state/cobox")
PRIMARY_DB_NAME = "cobox.db"
DEFAULT_STORE = "default"
STORAGE_DRIVERS = ("auto", "btrfs", "xfs-reflink", "zfs", "copy")
DISALLOWED_STORAGE_DRIVERS = {
    "overlayfs": (
        "OverlayFS is banned for volume fixtures due to copy-up write amplification on "
        "O_RDWR opens and broken cross-layer rename/fsync durability"
    ),
    "dm-thin": (
        "dm-thin is excluded as a cobox volume driver because it requires root on every clone "
        "and mount and suffers from thin-pool metadata exhaustion"
    ),
    "loop-lvm": (
        "loop-lvm is excluded as a cobox volume driver because it requires root on every clone "
        "and mount and suffers from loop-lvm reliability failures"
    ),
}
STORAGE_FALLBACKS = ("warn", "allow", "refuse")
DEFAULT_COPY_CAP_BYTES = 1073741824
STORAGE_KEYS = frozenset(
    {"cow_root", "driver", "fallback", "copy_cap_bytes", "zfs_dataset", "cleanup_image"}
)
DEFAULT_SHORTHAND_PORT_MIN = 20000
DEFAULT_SHORTHAND_PORT_MAX = 29999
PORTS_KEYS = frozenset({"shorthand_min", "shorthand_max"})
ZFS_DATASET_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,254}$")
POSTGRES_URL_SCHEMES = ("postgres", "postgresql")
_POSTGRES_URL_RE = re.compile(r"postgres(?:ql)?://[^\s'\"<>]+")
_SENSITIVE_QUERY_KEYS = frozenset({"password", "sslpassword"})
STORE_KINDS = {
    "postgres": ("namespace", "target", "user", "container", "url", "network"),
    "qdrant": ("url", "http_url", "host", "namespace", "pod_label", "container", "network"),
}
STORE_NAME_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")
DOCKER_NETWORK_NAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$")
UPDATE_REPOSITORY_RE = re.compile(r"^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$")
UPDATE_MODES = ("auto", "check", "off")
UPDATE_CHANNELS = ("stable", "main")
UPDATE_KEYS = frozenset({"repository", "mode", "channel", "soak_days", "public_keys", "url"})


def unsplit_postgres_url(scheme: str, netloc: str, path: str, query: str, fragment: str) -> str:
    """Assemble a PostgreSQL URI, keeping the `://` authority prefix even when netloc is empty."""
    url = f"{scheme}://{netloc}{path}"
    if query:
        url += f"?{query}"
    if fragment:
        url += f"#{fragment}"
    return url


def redact_postgres_url(url: str) -> str:
    """Redact userinfo and query-string credentials from a PostgreSQL connection URL.

    Non-sensitive query parameters are preserved byte-for-byte without re-encoding.
    """
    if not isinstance(url, str) or not url:
        return url
    try:
        parsed = urlsplit(url)
    except ValueError:
        return "<redacted-postgres-url>"
    netloc = parsed.netloc
    if "@" in netloc:
        userinfo, hostinfo = netloc.rsplit("@", 1)
        if ":" in userinfo:
            user, _ = userinfo.split(":", 1)
            netloc = f"{user}:***@{hostinfo}"
    query = parsed.query
    if query:
        parts = []
        for segment in query.split("&"):
            raw_key, sep, _ = segment.partition("=")
            if sep and unquote(raw_key).lower() in _SENSITIVE_QUERY_KEYS:
                parts.append(f"{raw_key}=***")
            else:
                parts.append(segment)
        query = "&".join(parts)
    if parsed.scheme:
        return unsplit_postgres_url(parsed.scheme, netloc, parsed.path, query, parsed.fragment)
    return url


def redact_postgres_text(text: str, *, secrets: tuple[str, ...] = ()) -> str:
    """Remove PostgreSQL URL credentials and known secret strings from log or error text."""
    if not text:
        return text
    result = _POSTGRES_URL_RE.sub(lambda match: redact_postgres_url(match.group(0)), text)
    for secret in secrets:
        if secret:
            result = result.replace(secret, "***")
    return result


@dataclass(frozen=True, slots=True)
class Storage:
    """Box storage settings for store-agnostic CoW volume fixtures (ADR 0027)."""

    cow_root: Path | None = None
    driver: str = "auto"
    fallback: str = "warn"
    copy_cap_bytes: int = DEFAULT_COPY_CAP_BYTES
    zfs_dataset: str | None = None
    cleanup_image: str | None = None

    def __post_init__(self) -> None:
        if self.cow_root is not None and (
            not isinstance(self.cow_root, Path) or not self.cow_root.is_absolute()
        ):
            raise ValueError(
                "storage.cow_root must be an absolute path; "
                'next: set [storage].cow_root = "/abs/path/to/volumes" in config.toml'
            )
        if not isinstance(self.driver, str):
            raise ValueError(
                "storage.driver must be a string; "
                f"next: set [storage].driver to one of {', '.join(STORAGE_DRIVERS)} in config.toml"
            )
        normalized = self.driver.strip().lower()
        if normalized in DISALLOWED_STORAGE_DRIVERS:
            raise ValueError(
                f"storage.driver = {self.driver!r} is refused: "
                f"{DISALLOWED_STORAGE_DRIVERS[normalized]}; "
                'next: set [storage].driver = "auto" or run `cobox init --cow-image`'
            )
        if self.driver not in STORAGE_DRIVERS:
            raise ValueError(
                f"storage.driver must be one of {', '.join(STORAGE_DRIVERS)} "
                f"(got {self.driver!r}); "
                'next: set [storage].driver = "auto" in config.toml'
            )
        if not isinstance(self.fallback, str) or self.fallback not in STORAGE_FALLBACKS:
            raise ValueError(
                f"storage.fallback must be one of {', '.join(STORAGE_FALLBACKS)} "
                f"(got {self.fallback!r}); "
                'next: set [storage].fallback = "warn" in config.toml'
            )
        if type(self.copy_cap_bytes) is not int or self.copy_cap_bytes <= 0:
            raise ValueError(
                "storage.copy_cap_bytes must be a positive integer; "
                f"next: set [storage].copy_cap_bytes = {DEFAULT_COPY_CAP_BYTES} in config.toml"
            )
        if self.zfs_dataset is not None and (
            not isinstance(self.zfs_dataset, str)
            or not ZFS_DATASET_RE.fullmatch(self.zfs_dataset)
            or ".." in self.zfs_dataset
            or "//" in self.zfs_dataset
            or self.zfs_dataset.endswith("/")
        ):
            raise ValueError(
                f"storage.zfs_dataset {self.zfs_dataset!r} is not a valid ZFS dataset name; "
                'next: set [storage].zfs_dataset = "pool/dataset" in config.toml'
            )
        if self.driver == "zfs" and not self.zfs_dataset:
            raise ValueError(
                'storage.driver = "zfs" requires storage.zfs_dataset; '
                'next: set [storage].zfs_dataset = "pool/dataset" in config.toml'
            )
        if self.cleanup_image is not None and (
            not isinstance(self.cleanup_image, str)
            or not self.cleanup_image.strip()
            or self.cleanup_image.startswith("-")
            or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in self.cleanup_image)
        ):
            raise ValueError(
                f"storage.cleanup_image {self.cleanup_image!r} must be a non-empty Docker image "
                "reference not starting with '-' and without whitespace or control characters; "
                'next: set [storage].cleanup_image = "busybox:latest" in config.toml'
            )


@dataclass(frozen=True, slots=True)
class Ports:
    """Loopback host port range for declarative cobox.yaml shorthand only (ADR 0027)."""

    shorthand_min: int = DEFAULT_SHORTHAND_PORT_MIN
    shorthand_max: int = DEFAULT_SHORTHAND_PORT_MAX

    def __post_init__(self) -> None:
        for name in ("shorthand_min", "shorthand_max"):
            value = getattr(self, name)
            if type(value) is not int or not (1024 <= value <= 65535):
                raise ValueError(
                    f"ports.{name} must be an integer between 1024 and 65535; "
                    f"next: set [ports].{name} in config.toml"
                )
        if self.shorthand_min > self.shorthand_max:
            raise ValueError(
                f"ports.shorthand_min ({self.shorthand_min}) must be <= "
                f"ports.shorthand_max ({self.shorthand_max}); "
                "next: fix [ports] in config.toml"
            )


@dataclass(frozen=True, slots=True)
class Update:
    """Automatic update origin and policy for the box daemon."""

    repository: str | None = None
    mode: str = "check"
    channel: str = "stable"
    soak_days: int | float = 3
    public_keys: tuple[str, ...] = ()
    url: str | None = None

    def __post_init__(self) -> None:
        if self.repository is not None:
            if not isinstance(self.repository, str) or not UPDATE_REPOSITORY_RE.fullmatch(
                self.repository
            ):
                raise ValueError(
                    'update.repository must be a GitHub "owner/repo" string; '
                    'next: set [update].repository = "Ascending-AI/cobox" in config.toml'
                )
            owner, repo = self.repository.split("/", 1)
            if owner in {".", ".."} or repo in {".", ".."} or repo.endswith(".git"):
                raise ValueError(
                    'update.repository must be a GitHub "owner/repo" string; '
                    'next: set [update].repository = "Ascending-AI/cobox" in config.toml'
                )
        if not isinstance(self.mode, str) or self.mode not in UPDATE_MODES:
            raise ValueError(
                f"update.mode must be one of {', '.join(UPDATE_MODES)} (got {self.mode!r}); "
                'next: set [update].mode = "check" in config.toml'
            )
        if not isinstance(self.channel, str) or self.channel not in UPDATE_CHANNELS:
            raise ValueError(
                f"update.channel must be one of {', '.join(UPDATE_CHANNELS)} "
                f"(got {self.channel!r}); "
                'next: set [update].channel = "stable" in config.toml'
            )
        if (
            isinstance(self.soak_days, bool)
            or not isinstance(self.soak_days, (int, float))
            or not math.isfinite(self.soak_days)
            or self.soak_days < 0
        ):
            raise ValueError(
                f"update.soak_days must be a non-negative number (got {self.soak_days!r}); "
                "next: set [update].soak_days = 3 in config.toml"
            )
        if not isinstance(self.public_keys, tuple):
            raise ValueError(
                "update.public_keys must be a list of minisign public key strings; "
                "next: set [update].public_keys = [] in config.toml"
            )
        for key in self.public_keys:
            if not isinstance(key, str) or not key.strip():
                raise ValueError(
                    "update.public_keys entries must be non-empty minisign public key strings; "
                    "next: fix [update].public_keys in config.toml"
                )
        if self.public_keys:
            from cobox.core.release_signing import parse_minisign_public_key

            for key in self.public_keys:
                parse_minisign_public_key(key)
        if self.url is not None:
            if (
                not isinstance(self.url, str)
                or not self.url.strip()
                or self.url != self.url.strip()
            ):
                raise ValueError(
                    "update.url must be a non-empty HTTP(S) base URL; "
                    'next: set [update].url = "https://..." in config.toml'
                )
            parsed = urlsplit(self.url)
            if (
                parsed.scheme not in {"http", "https"}
                or not parsed.netloc
                or parsed.username
                or parsed.password
                or parsed.query
                or parsed.fragment
            ):
                raise ValueError(
                    f"update.url must be a clean http:// or https:// base URL (got {self.url!r}); "
                    'next: set [update].url = "https://..." in config.toml'
                )


@dataclass(frozen=True, slots=True)
class Infra:
    """The stores one operation reaches, flattened into `[infra]`'s keys.

    The single-app form's `[infra]` table is both `default` stores. A config with `[apps]` has no
    stores of its own: `cobox.core.infra.bind` builds one from a row's or an app's named stores.
    A kind whose store name is None is unbound, and any operation needing it refuses.
    """

    postgres_namespace: str | None = None
    postgres_target: str | None = None
    postgres_user: str | None = None
    qdrant_url: str | None = None
    qdrant_http_url: str | None = None
    qdrant_host: str | None = None
    qdrant_namespace: str | None = None
    qdrant_pod_label: str | None = None
    qdrant_container: str | None = None
    postgres_container: str | None = None
    postgres_url: str | None = None
    postgres_network: str | None = None
    qdrant_network: str | None = None
    postgres_store: str | None = DEFAULT_STORE
    qdrant_store: str | None = DEFAULT_STORE
    # The config table the settings came from: "infra", or "stores" for named stores.
    table: str = "infra"

    def __repr__(self) -> str:
        values = {
            name: (
                redact_postgres_url(getattr(self, name))
                if name == "postgres_url" and getattr(self, name) is not None
                else getattr(self, name)
            )
            for name in self.__slots__
        }
        items = ", ".join(f"{name}={value!r}" for name, value in values.items())
        return f"Infra({items})"

    def __post_init__(self) -> None:
        if self.postgres_url is not None:
            key = (
                f"stores.{self.postgres_store}.url"
                if self.table == "stores"
                else "infra.postgres_url"
            )
            if not isinstance(self.postgres_url, str) or not self.postgres_url.strip():
                raise ValueError(
                    f"{key} must be a non-empty postgres:// or postgresql:// URL; "
                    f'next: set {key} = "postgresql://host:5432/postgres" in the cobox config'
                )
            try:
                parsed = urlsplit(self.postgres_url)
                _ = parsed.port
            except ValueError as error:
                raise ValueError(
                    f"{key} is not a valid PostgreSQL URL "
                    f"({redact_postgres_url(self.postgres_url)!r}): {error}; "
                    f"next: fix {key} in the cobox config"
                ) from error
            if parsed.scheme not in POSTGRES_URL_SCHEMES:
                raise ValueError(
                    f"{key} must use a postgres:// or postgresql:// scheme "
                    f"(got {redact_postgres_url(self.postgres_url)!r}); "
                    f"next: set {key} to a valid PostgreSQL connection URL"
                )
            query_keys = {
                unquote(segment.partition("=")[0]).lower()
                for segment in parsed.query.split("&")
                if segment
            }
            if "dbname" in query_keys:
                raise ValueError(
                    f"{key} must not set a 'dbname' query parameter because cobox selects the "
                    f"target database per operation; next: remove dbname=... from {key} in the "
                    "cobox config"
                )
            if self.postgres_container or self.postgres_namespace or self.postgres_target:
                if self.table == "stores":
                    raise ValueError(
                        f"stores.{self.postgres_store}.url replaces container, namespace and "
                        "target; set only one transport; next: remove container/namespace/target "
                        f"or remove url from [stores.{self.postgres_store}]"
                    )
                raise ValueError(
                    "infra.postgres_url replaces postgres_container, postgres_namespace and "
                    "postgres_target; set only one transport; next: remove the conflicting keys "
                    "from [infra]"
                )
        if self.postgres_container and (self.postgres_namespace or self.postgres_target):
            if self.table == "stores":
                raise ValueError(
                    f"stores.{self.postgres_store}.container replaces namespace and target; "
                    "set one or the other"
                )
            raise ValueError(
                "infra.postgres_container replaces postgres_namespace and postgres_target; "
                "set one or the other"
            )
        for kind in ("postgres", "qdrant"):
            network = getattr(self, f"{kind}_network")
            if network is None:
                continue
            store_name = getattr(self, f"{kind}_store")
            key = (
                f"stores.{store_name}.network"
                if self.table == "stores"
                else f"infra.{kind}_network"
            )
            if not isinstance(network, str) or not DOCKER_NETWORK_NAME_RE.fullmatch(network):
                raise ValueError(
                    f"{key} must be a non-empty Docker network name "
                    "(matching [a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}); "
                    f'next: set {key} = "<docker-network>" in the cobox config'
                )

    def require(self, key: str) -> str:
        kind, _, setting = key.partition("_")
        store = getattr(self, f"{kind}_store")
        if store is None:
            label = "PostgreSQL" if kind == "postgres" else "Qdrant"
            raise ValueError(
                f"no {label} store is bound to this operation; bind one with "
                f'{kind} = "<store>" in the app\'s [apps.<name>] entry'
            )
        value = getattr(self, key)
        if not isinstance(value, str) or not value.strip():
            if self.table == "stores":
                raise ValueError(f"stores.{store}.{setting} must be configured for this operation")
            raise ValueError(f"infra.{key} must be configured for this operation")
        return value

    def kind(self, kind: str) -> Infra:
        """Only this kind's settings, as a named store."""
        values = {f"{kind}_{key}": getattr(self, f"{kind}_{key}") for key in STORE_KINDS[kind]}
        other = "qdrant" if kind == "postgres" else "postgres"
        return Infra(
            **values,
            **{f"{kind}_store": getattr(self, f"{kind}_store"), f"{other}_store": None},
            table=self.table,
        )


@dataclass(frozen=True, slots=True)
class Store:
    """A PostgreSQL server or Qdrant named in the box config, which apps bind by name."""

    name: str
    kind: str
    settings: Infra
    # The store rows that record no store (NULL, written by the single-app form) used. Rows
    # always record a store's own name, so moving the flag never re-points a recorded row.
    default: bool = False

    @property
    def table(self) -> str:
        return f"stores.{self.name}" if self.settings.table == "stores" else "infra"


@dataclass(frozen=True, slots=True)
class App:
    """An app entry: its repository, secrets, fixture sources and store bindings.

    `name` is None for the single-app form's implicit app, which serves any `cobox.yaml` app.
    """

    name: str | None
    repository: Path | None
    secrets_source: Path | None = None
    fixture_sources: dict[str, FixtureSource] = field(default_factory=dict)
    postgres: str | None = DEFAULT_STORE
    qdrant: str | None = DEFAULT_STORE

    @property
    def label(self) -> str:
        return f"[apps.{self.name}]" if self.name else "the top-level config"

    @property
    def repository_setting(self) -> str:
        """The config key that names this app's repository, for refusals."""
        return f"[apps.{self.name}].repository" if self.name else "repository"


def _absolute_path(values: dict[str, Any], key: str) -> Path | None:
    value = values.get(key)
    if value is None:
        return None
    if not isinstance(value, str) or not Path(value).expanduser().is_absolute():
        raise ValueError(f"{key} must be an absolute path")
    return Path(value).expanduser()


JOB_CLASS_RE = re.compile(r"^[a-z][a-z0-9-]{0,31}$")
JOB_CLASS_PRIORITIES = frozenset({"foreground", "background"})
JOB_CLASS_KEYS = frozenset({"priority", "enabled"})


@dataclass(frozen=True, slots=True)
class JobClass:
    """Non-capacity policy for one semantic job class (ADR 0028 §4)."""

    priority: str = "foreground"
    enabled: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.priority, str) or self.priority not in JOB_CLASS_PRIORITIES:
            raise ValueError(
                f"class priority must be 'foreground' or 'background' (got {self.priority!r}); "
                'next: set priority = "foreground" or "background" under [classes.<name>]'
            )
        if not isinstance(self.enabled, bool):
            raise ValueError(
                f"class enabled must be a boolean (got {self.enabled!r}); "
                "next: set enabled = true or false under [classes.<name>]"
            )

    def as_dict(self) -> dict[str, Any]:
        return {"priority": self.priority, "enabled": self.enabled}


@dataclass(frozen=True, slots=True, init=False)
class Classes:
    """Configured semantic job classes, their default priorities, and enablement locks."""

    entries: tuple[tuple[str, JobClass], ...]

    def __init__(self, **classes: JobClass | dict[str, Any]) -> None:
        normalized: list[tuple[str, JobClass]] = []
        for name, value in classes.items():
            if not JOB_CLASS_RE.fullmatch(name):
                raise ValueError(
                    f"classes.{name} is not a valid job class name; "
                    "next: use lowercase [a-z][a-z0-9-] (at most 32 characters)"
                )
            if isinstance(value, JobClass):
                normalized.append((name, value))
            elif isinstance(value, dict):
                unknown = sorted(set(value) - JOB_CLASS_KEYS)
                if unknown:
                    raise ValueError(
                        f"classes.{name}.{unknown[0]} is not a valid [classes.{name}] setting; "
                        f"next: use only {', '.join(sorted(JOB_CLASS_KEYS))}"
                    )
                try:
                    normalized.append(
                        (
                            name,
                            JobClass(
                                priority=value.get("priority", "foreground"),
                                enabled=value.get("enabled", True),
                            ),
                        )
                    )
                except ValueError as error:
                    raise ValueError(f"classes.{name}: {error}") from error
            else:
                raise ValueError(
                    f"classes.{name} must be a table; "
                    f'next: set [classes.{name}] with priority = "foreground" and enabled = true'
                )
        object.__setattr__(self, "entries", tuple(normalized))

    def as_dict(self) -> dict[str, dict[str, Any]]:
        return {name: entry.as_dict() for name, entry in self.entries}

    def names(self) -> tuple[str, ...]:
        return tuple(name for name, _ in self.entries)

    def get(self, name: str) -> JobClass | None:
        for entry_name, entry in self.entries:
            if entry_name == name:
                return entry
        return None

    def is_enabled(self, name: str) -> bool:
        entry = self.get(name)
        return bool(entry.enabled) if entry is not None else False

    def priority_for(self, name: str) -> str:
        entry = self.get(name)
        return entry.priority if entry is not None else "foreground"

    def __contains__(self, name: object) -> bool:
        return any(entry_name == name for entry_name, _ in self.entries)

    def __iter__(self):
        return (name for name, _ in self.entries)

    def compatibility_slots(self) -> dict[str, int | None]:
        """Compatibility slot projection (None = enabled, 0 = disabled)."""
        return {name: (None if entry.enabled else 0) for name, entry in self.entries}


@dataclass(frozen=True, slots=True)
class Ceilings:
    pg_backends_max_fraction: float
    load1_max: float
    mem_available_min_gib: float
    qdrant_memory_max_fraction: float
    qdrant_memory_pressure_max_percent: float
    qdrant_memory_pressure_window_seconds: float

    def __post_init__(self) -> None:
        for name in ("load1_max", "mem_available_min_gib"):
            value = getattr(self, name)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
            ):
                raise ValueError(f"{name} must be finite")
        value = self.qdrant_memory_max_fraction
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value <= 1:
            raise ValueError("qdrant_memory_max_fraction must be in (0, 1]")
        for name in ("qdrant_memory_pressure_max_percent", "qdrant_memory_pressure_window_seconds"):
            value = getattr(self, name)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
            ):
                raise ValueError(f"{name} must be finite")
        if self.qdrant_memory_pressure_window_seconds <= 0:
            raise ValueError("qdrant_memory_pressure_window_seconds must be positive")

    def as_dict(self) -> dict[str, float]:
        return {
            "pg_backends_max_fraction": self.pg_backends_max_fraction,
            "load1_max": self.load1_max,
            "mem_available_min_gib": self.mem_available_min_gib,
            "qdrant_memory_max_fraction": self.qdrant_memory_max_fraction,
            "qdrant_memory_pressure_max_percent": self.qdrant_memory_pressure_max_percent,
            "qdrant_memory_pressure_window_seconds": self.qdrant_memory_pressure_window_seconds,
        }


@dataclass(frozen=True, slots=True)
class Retention:
    dead_idle: str
    paused: str
    fixture_build: str
    reclaim_grace: str
    supervisor_recovery: str

    def __post_init__(self) -> None:
        parse_duration(self.dead_idle)
        parse_duration(self.paused)
        parse_duration(self.fixture_build)
        parse_duration(self.reclaim_grace)
        parse_duration(self.supervisor_recovery)


@dataclass(frozen=True, slots=True)
class Readiness:
    no_progress: str = "20m"
    ceiling: str = "2h"

    def __post_init__(self) -> None:
        for name in ("no_progress", "ceiling"):
            if parse_duration(getattr(self, name)).total_seconds() <= 0:
                raise ValueError(f"readiness.{name} must be positive")


@dataclass(frozen=True, slots=True)
class Readings:
    interval_seconds: float
    retention: str
    max_rows: int
    persist_interval_seconds: float
    final_grace_seconds: float

    def __post_init__(self) -> None:
        value = self.interval_seconds
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 1 <= value <= 300:
            raise ValueError("readings.interval_seconds must be between 1 and 300")
        if not 0 < parse_duration(self.retention).total_seconds() <= 366 * 86400:
            raise ValueError("readings.retention must be positive and at most 366d")
        if (
            isinstance(self.max_rows, bool)
            or not isinstance(self.max_rows, int)
            or not 1 <= self.max_rows <= 10_000_000
        ):
            raise ValueError("readings.max_rows must be between 1 and 10000000")
        for name, lower, upper in (
            ("persist_interval_seconds", self.interval_seconds, 86400),
            ("final_grace_seconds", 1, 3600),
        ):
            value = getattr(self, name)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not lower <= value <= upper
            ):
                raise ValueError(f"readings.{name} must be between {lower} and {upper}")


@dataclass(frozen=True, slots=True)
class Recording:
    log_max_bytes: int = 20 * 1024 * 1024
    diagnose_max_bytes: int = 1024 * 1024
    diagnose_timeout_seconds: float = 60
    detail_retention: str = "30d"

    def __post_init__(self) -> None:
        from cobox.core.logs import MARKER

        if isinstance(self.log_max_bytes, int) and self.log_max_bytes < len(MARKER) + 2:
            raise ValueError(
                "recording.log_max_bytes must leave room for the cut marker and both ends"
            )
        for name in ("log_max_bytes", "diagnose_max_bytes"):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"recording.{name} must be a positive integer")
        value = self.diagnose_timeout_seconds
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value <= 0
        ):
            raise ValueError("recording.diagnose_timeout_seconds must be finite and positive")
        if parse_duration(self.detail_retention).total_seconds() <= 0:
            raise ValueError("recording.detail_retention must be positive")


DEFAULT_PROTECTED_DATASETS_RECORDED_AT = "2026-12-14T00:00:00Z"
COVERAGE_PART_NAMES = frozenset(
    {
        "queued_or_held",
        "failed_attempts",
        "forced_rebuilds",
        "readiness_delay",
        "protected_data",
        "cross_owner_harm",
        "false_failures",
        "unactionable_failures",
    }
)


def _validate_iso_timestamp(value: Any, key: str) -> None:
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(
            f"{key} must be a timezone-aware ISO-8601 timestamp string; "
            f'next: set {key} = "2026-12-14T00:00:00Z" in config.toml'
        )
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError(
                f"{key} must include a timezone; "
                f'next: set {key} = "2026-12-14T00:00:00Z" in config.toml'
            )
        parsed.astimezone(UTC)
    except (ValueError, OverflowError) as error:
        raise ValueError(
            f"{key} must be a valid timezone-aware ISO-8601 timestamp: {error}; "
            f'next: set {key} = "2026-12-14T00:00:00Z" in config.toml'
        ) from error


@dataclass(frozen=True, slots=True)
class Improvements:
    opportunities_per_bucket: int = 20
    baseline_buckets: int = 7
    minimum_events: int = 3
    variation_multiplier: float = 3.0
    loss_floor_seconds: float = 60.0
    guardrail_floor_events: int = 1
    protected_datasets: tuple[str, ...] = ()
    protected_datasets_recorded_at: str | None = DEFAULT_PROTECTED_DATASETS_RECORDED_AT
    coverage_starts: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in (
            "opportunities_per_bucket",
            "baseline_buckets",
            "minimum_events",
            "guardrail_floor_events",
        ):
            value = getattr(self, name)
            if type(value) is not int or value < (2 if name == "baseline_buckets" else 1):
                raise ValueError(f"improvements.{name} must be a positive integer")
        for name in ("variation_multiplier", "loss_floor_seconds"):
            value = getattr(self, name)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"improvements.{name} must be finite and positive")
        if not isinstance(self.protected_datasets, tuple):
            raise ValueError(
                "improvements.protected_datasets must be a list of dataset names; "
                "next: set [improvements].protected_datasets = [] in config.toml"
            )
        for item in self.protected_datasets:
            if not isinstance(item, str) or not item.strip() or item != item.strip():
                raise ValueError(
                    "improvements.protected_datasets entries must be non-empty strings without "
                    "leading or trailing whitespace; "
                    "next: fix [improvements].protected_datasets in config.toml"
                )
        if self.protected_datasets_recorded_at is not None:
            _validate_iso_timestamp(
                self.protected_datasets_recorded_at,
                "improvements.protected_datasets_recorded_at",
            )
        if not isinstance(self.coverage_starts, dict):
            raise ValueError(
                "improvements.coverage_starts must be a table mapping part names to timestamps; "
                "next: fix [improvements.coverage_starts] in config.toml"
            )
        unknown_parts = sorted(set(self.coverage_starts) - COVERAGE_PART_NAMES)
        if unknown_parts:
            raise ValueError(
                f"improvements.coverage_starts.{unknown_parts[0]} is not a valid coverage part; "
                f"next: use only {', '.join(sorted(COVERAGE_PART_NAMES))}"
            )
        for part, stamp in self.coverage_starts.items():
            _validate_iso_timestamp(stamp, f"improvements.coverage_starts.{part}")


def _parse_legacy_fork_stamp_names(raw: Any) -> tuple[str, ...]:
    if not isinstance(raw, (list, tuple)):
        raise ValueError(
            "legacy_fork_stamp_names must be a list of relative filenames; "
            "next: set legacy_fork_stamp_names = [] in config.toml"
        )
    names: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip() or item != item.strip():
            raise ValueError(
                "legacy_fork_stamp_names entries must be non-empty filenames without leading or "
                "trailing whitespace; next: fix legacy_fork_stamp_names in config.toml"
            )
        if item in BUILTIN_FORK_STAMP_NAMES:
            raise ValueError(
                f"legacy_fork_stamp_names must not include {item!r} "
                "(already a built-in ownership stamp filename); "
                f"next: remove {item!r} from legacy_fork_stamp_names "
                "in config.toml"
            )
        if (
            "/" in item
            or "\\" in item
            or ".." in item
            or item == "."
            or "\x00" in item
            or Path(item).name != item
        ):
            raise ValueError(
                f"legacy_fork_stamp_names entry {item!r} must be a relative filename "
                "(no '/', '\\\\', '.', or '..'); "
                "next: set legacy_fork_stamp_names to bare filenames in config.toml"
            )
        names.append(item)
    return tuple(dict.fromkeys(names))


def validate_isolated_daemon_id(daemon_id):
    if not isinstance(daemon_id, str) or not re.fullmatch(r"[a-z][a-z0-9]{3}", daemon_id):
        raise ValueError("daemon_id must match ^[a-z][a-z0-9]{3}$; box needs the default state_dir")


@dataclass(frozen=True, slots=True)
class Config:
    protected: tuple[str, ...]
    bind: str
    state_dir: Path
    kubeconfig: Path
    kube_context: str
    ceilings: Ceilings
    gc_grace: str
    pressure_relief: bool
    auto_update: bool
    retention: Retention
    readings: Readings
    # The `[apps]` form: each app's entry, and the named stores they bind. Empty in the
    # single-app form, whose top-level settings and `[infra]` are one implicit app.
    apps: dict[str, App]
    stores: dict[str, Store]
    classes: Classes = field(
        default_factory=lambda: Classes(
            build=JobClass(),
            ingest=JobClass(),
            eval=JobClass(),
            other=JobClass(),
        )
    )
    readiness: Readiness = field(default_factory=Readiness)
    recording: Recording = field(default_factory=Recording)
    improvements: Improvements = field(default_factory=Improvements)
    infra: Infra = field(default_factory=Infra)
    update: Update = field(default_factory=Update)
    storage: Storage = field(default_factory=Storage)
    ports: Ports = field(default_factory=Ports)
    fork_tool: str = BUILTIN_FORK_TOOL
    forks_dir: Path | None = None
    legacy_fork_stamp_names: tuple[str, ...] = ()
    fixture_sources: dict[str, FixtureSource] = field(default_factory=dict)
    # Optional in single-app form; omitted for zero-app (admission-only) or `[apps]` configs.
    repository: Path | None = None
    secrets_source: Path | None = None
    daemon_id: str | None = None
    fixture_owner_url: str | None = None
    kubernetes: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.kubernetes, bool):
            raise ValueError("kubernetes must be a boolean")
        if (
            not isinstance(self.fork_tool, str)
            or not self.fork_tool.strip()
            or self.fork_tool != self.fork_tool.strip()
        ):
            raise ValueError("fork_tool must be a non-empty string")
        if self.forks_dir is not None and not self.forks_dir.is_absolute():
            raise ValueError("forks_dir must be an absolute path")
        if not isinstance(self.legacy_fork_stamp_names, tuple):
            raise ValueError(
                "legacy_fork_stamp_names must be a tuple of relative filenames; "
                "next: set legacy_fork_stamp_names = [] in config.toml"
            )
        _parse_legacy_fork_stamp_names(self.legacy_fork_stamp_names)
        if not self.kubeconfig.is_absolute():
            raise ValueError("kubeconfig must be an absolute path")
        if not isinstance(self.kube_context, str) or not self.kube_context.strip():
            raise ValueError("kube_context must be a non-empty string")
        if self.fixture_owner_url is not None and (
            not isinstance(self.fixture_owner_url, str)
            or not self.fixture_owner_url.startswith(("http://", "https://"))
        ):
            raise ValueError("fixture_owner_url must be an HTTP URL")
        parse_duration(self.gc_grace)
        if not isinstance(self.pressure_relief, bool):
            raise ValueError("pressure_relief must be a boolean")
        if not isinstance(self.auto_update, bool):
            raise ValueError("auto_update must be a boolean")

    @property
    def has_apps(self) -> bool:
        """Whether at least one application is configured via `[apps]` or top-level `repository`."""
        return bool(self.apps or self.repository is not None)

    @property
    def app_entries(self) -> tuple[App, ...]:
        """Every configured app; the single-app form has one implicit app, zero apps returns ()."""
        if self.apps:
            return tuple(self.apps.values())
        if self.repository is None:
            return ()
        return (
            App(
                None,
                self.repository,
                self.secrets_source,
                self.fixture_sources,
                DEFAULT_STORE,
                DEFAULT_STORE,
            ),
        )

    def stores_of(self, kind: str) -> dict[str, Store]:
        """The stores of one kind by name; the single-app form's `[infra]` is each kind's
        `default`, and zero-app configs have no stores. Iterate this to visit each store once."""
        if self.apps:
            return {name: store for name, store in self.stores.items() if store.kind == kind}
        if not self.has_apps:
            return {}
        return {DEFAULT_STORE: Store(DEFAULT_STORE, kind, self.infra.kind(kind), True)}

    def default_store(self, kind: str) -> Store | None:
        """The store a row that records no store of this kind used, if the config names it."""
        return next((store for store in self.stores_of(kind).values() if store.default), None)

    def find_store(self, kind: str, name: str) -> Store | None:
        """A store by the name a row records. Only NULL columns, which read as `default`,
        resolve through the kind's default flag."""
        found = self.stores_of(kind).get(name)
        if found is None and name == DEFAULT_STORE:
            found = self.default_store(kind)
        return found

    def require_daemon_id(self) -> str:
        default_dir = primary_state_dir()
        daemon_id = self.daemon_id
        if daemon_id is None:
            if self.state_dir == default_dir:
                return "box"
            raise ValueError(
                f"daemon_id is not set for state_dir {self.state_dir}; "
                "an isolated daemon needs its own id (runbooks/sandbox.py writes one)"
            )
        if daemon_id == "box" and self.state_dir == default_dir:
            return daemon_id
        validate_isolated_daemon_id(daemon_id)
        return daemon_id

    def qualify_instance(self, instance: str) -> str:
        daemon_id = self.require_daemon_id()
        prefix = "" if daemon_id == "box" else daemon_id + "-"
        qualified = instance if instance.startswith(prefix) else prefix + instance
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", qualified) or len(qualified) > 14:
            raise ValueError(
                f"instance must be lowercase [a-z0-9-] and at most 14 characters; "
                f"room for user part: {14 - len(prefix)} characters"
            )
        return qualified

    @property
    def fixture_prefix(self) -> str:
        daemon_id = self.require_daemon_id()
        return "" if daemon_id == "box" else daemon_id + "-"

    def qualify_fixture(self, fixture_id: str) -> str:
        prefix = self.fixture_prefix
        return fixture_id if fixture_id.startswith(prefix) else prefix + fixture_id

    @property
    def database_path(self) -> Path:
        return database_path_for(self.state_dir)

    @property
    def forks_root(self) -> Path:
        return self.forks_dir if self.forks_dir is not None else self.state_dir / "forks"

    @property
    def cow_root(self) -> Path:
        return (
            self.storage.cow_root
            if self.storage.cow_root is not None
            else self.state_dir / "volumes"
        )

    @property
    def bind_host_port(self) -> tuple[str, int]:
        host, separator, port = self.bind.rpartition(":")
        if not separator or not host:
            raise ValueError(f"bind must be HOST:PORT, got {self.bind!r}")
        return host, int(port)


# The user file holds overrides so package updates can supply unpinned defaults.
INITIAL_CONFIG = """# cobox defaults live in defaults.toml in the installed cobox package.
# This file holds only this machine's overrides.
# Zero apps are required for job admission (`cobox run`).
# Optional: configure an application checkout:
# [apps.myapp]
# repository = "/abs/path/to/app"
# Example:
# [classes.build]
# priority = "foreground"
# enabled = true
"""


def _default_values() -> dict[str, Any]:
    return tomllib.loads(files("cobox").joinpath("defaults.toml").read_text())


def load_defaults() -> Config:
    """Load shipped settings, without machine paths or a user config."""
    return _parse_config(_default_values())


def env_get(
    name: str,
    default: str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> str | None:
    """Read `COBOX_<NAME>` from `environ`."""
    env = os.environ if environ is None else environ
    value = env.get(f"COBOX_{name}")
    if value is not None:
        return value
    return default


def env_is_set(name: str, *, environ: Mapping[str, str] | None = None) -> bool:
    """Whether `COBOX_<NAME>` is present in `environ`."""
    env = os.environ if environ is None else environ
    return f"COBOX_{name}" in env


def primary_config_path() -> Path:
    return (Path.home() / PRIMARY_CONFIG_REL).expanduser()


def primary_state_dir() -> Path:
    return (Path.home() / PRIMARY_STATE_REL).expanduser()


def default_state_dir(path: Path | None = None) -> Path:
    """Resolve the default `state_dir` when a config file omits `state_dir`."""
    return primary_state_dir()


def database_path_for(state_dir: Path) -> Path:
    """Resolve the SQLite ledger path inside `state_dir`."""
    return Path(state_dir).expanduser() / PRIMARY_DB_NAME


def config_path() -> Path:
    """Resolve the active config path (`COBOX_CONFIG` -> `~/.config/cobox/config.toml`)."""
    override = env_get("CONFIG")
    if override:
        return Path(override).expanduser()
    return primary_config_path()


def ensure_config(path: Path | None = None) -> Path:
    path = path or config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        path.write_text(INITIAL_CONFIG)
    return path


def _section(values: dict[str, Any], name: str) -> dict[str, Any]:
    section = values.get(name, {})
    if not isinstance(section, dict):
        raise ValueError(f"config field {name!r} must be a table")
    return section


def configured_state_dir(path: Path | None = None) -> Path:
    """Read only the state directory, for callers that need no other settings."""
    path = path or config_path()
    values = tomllib.loads(path.read_text()) if path.exists() else {}
    state_dir = values.get("state_dir", str(default_state_dir(path)))
    if not isinstance(state_dir, str):
        raise ValueError("state_dir must be a path")
    return Path(state_dir).expanduser()


def configured_daemon_id(path: Path | None = None) -> str:
    """Validate client identity without preempting the worker's configuration diagnostics."""
    path = path or config_path()
    values = tomllib.loads(path.read_text()) if path.exists() else {}
    defaults = load_defaults()
    state_dir = values.get("state_dir", str(default_state_dir(path)))
    if not isinstance(state_dir, str):
        raise ValueError("state_dir must be a path")
    return replace(
        defaults, state_dir=Path(state_dir).expanduser(), daemon_id=values.get("daemon_id")
    ).require_daemon_id()


def load_config(path: Path | None = None, *, create: bool = True) -> Config:
    path = path or config_path()
    if create:
        ensure_config(path)
    values = tomllib.loads(path.read_text()) if path.exists() else {}
    defaults = _default_values()
    if "state_dir" not in values:
        defaults["state_dir"] = str(default_state_dir(path))
    merged = defaults | values
    for name in (
        "ceilings",
        "retention",
        "infra",
        "readings",
        "update",
        "storage",
        "ports",
        "improvements",
    ):
        merged[name] = defaults[name] | _section(values, name)
    merged_classes: dict[str, Any] = {
        cls_name: dict(cls_cfg) if isinstance(cls_cfg, dict) else cls_cfg
        for cls_name, cls_cfg in _section(defaults, "classes").items()
    }
    for cls_name, cls_cfg in _section(values, "classes").items():
        if isinstance(cls_cfg, dict) and isinstance(merged_classes.get(cls_name), dict):
            merged_classes[cls_name] = merged_classes[cls_name] | cls_cfg
        else:
            merged_classes[cls_name] = cls_cfg
    merged["classes"] = merged_classes
    return _parse_config(merged, path=path, user=values)


class CachedConfigProvider:
    """Reload changed machine settings, retaining protection through incomplete edits."""

    def __init__(self, initial: Config, *, path: Path | None = None):
        self._path = path
        self._last_good = initial
        self._current = initial
        self._key = None
        self._lock = Lock()

    def __call__(self) -> Config:
        with self._lock:
            path = self._path or config_path()
            try:
                stat = path.stat()
                key = (path, stat.st_mtime_ns, stat.st_size)
            except OSError:
                key = (path, None, None)
            if key == self._key:
                return self._current
            try:
                if key[1] is None:
                    raise FileNotFoundError(f"config file does not exist: {path}")
                if key[2] == 0:
                    raise ValueError(f"config file is empty: {path}")
                candidate = load_config(path, create=False)
                if self._last_good.has_apps and not candidate.has_apps:
                    raise ValueError(
                        f"config reload dropped all configured apps in {path}; "
                        "restart the daemon to switch to zero-app mode"
                    )
                self._last_good = candidate
                self._current = self._last_good
            except (OSError, ValueError, TypeError, KeyError) as error:
                self._current = replace(
                    self._last_good,
                    protected=tuple(
                        dict.fromkeys((*self._current.protected, *_readable_protected(path)))
                    ),
                )
                logging.getLogger(__name__).warning(
                    "Cannot reload config %s; retaining last good settings and protection: %s",
                    path,
                    redact_postgres_text(str(error)),
                )
            self._key = key
            return self._current


def _readable_protected(path: Path) -> tuple[str, ...]:
    """Conservatively recover complete names even from an unfinished protected array."""
    try:
        text = path.read_text()
    except (OSError, UnicodeError):
        return ()
    match = re.search(r"(?m)^\s*protected\s*=\s*\[([^\]]*)", text)
    if match is None:
        return ()
    names = []
    for token in re.findall(r""" "(?:[^"\\]|\\.)*" | '[^']*' """, match[1], re.VERBOSE):
        try:
            names.append(tomllib.loads(f"name = {token}")["name"])
        except ValueError:
            continue
    return tuple(names)


def _fixture_sources(values: dict[str, Any], prefix: str = "") -> dict[str, FixtureSource]:
    fixture_sources = {}
    section = values.get("fixture_sources", {})
    if not isinstance(section, dict):
        raise ValueError(f"config field {prefix + 'fixture_sources'!r} must be a table")
    for name, value in section.items():
        key = f"{prefix}fixture_sources.{name}"
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,79}", name):
            raise ValueError(f"{key} has an invalid recipe name")
        if not isinstance(value, dict) or set(value) != {"capture_instance", "state_file"}:
            raise ValueError(f"{key} needs capture_instance and state_file")
        if not isinstance(value["capture_instance"], str) or not value["capture_instance"]:
            raise ValueError(f"{key}.capture_instance must be a name")
        if not isinstance(value["state_file"], str):
            raise ValueError(f"{key}.state_file must be an absolute path")
        state_file = Path(value["state_file"])
        if not state_file.is_absolute():
            raise ValueError(f"{key}.state_file must be absolute")
        fixture_sources[name] = FixtureSource(value["capture_instance"], state_file)
    return fixture_sources


def _stores(values: dict[str, Any]) -> dict[str, Store]:
    stores = {}
    for name, value in _section(values, "stores").items():
        if not STORE_NAME_RE.fullmatch(name):
            raise ValueError(
                f"stores.{name} has an invalid store name; use lowercase [a-z0-9_-], "
                "at most 63 characters"
            )
        if not isinstance(value, dict):
            raise ValueError(f"stores.{name} must be a table")
        kind = value.get("kind")
        if kind not in STORE_KINDS:
            raise ValueError(
                f"stores.{name}.kind must be one of {', '.join(sorted(STORE_KINDS))}; "
                f'set kind = "postgres" or kind = "qdrant"'
            )
        unknown = sorted(set(value) - {"kind", "default", *STORE_KINDS[kind]})
        if unknown:
            raise ValueError(
                f"stores.{name}.{unknown[0]} is not a {kind} store setting; "
                f"use {', '.join(('default', *STORE_KINDS[kind]))}"
            )
        default = value.get("default", False)
        if not isinstance(default, bool):
            raise ValueError(f"stores.{name}.default must be a boolean")
        for key in STORE_KINDS[kind]:
            if key in value and not isinstance(value[key], str):
                raise ValueError(f"stores.{name}.{key} must be a string")
        other = "qdrant" if kind == "postgres" else "postgres"
        settings = Infra(
            **{f"{kind}_{key}": value[key] for key in STORE_KINDS[kind] if key in value},
            **{f"{kind}_store": name, f"{other}_store": None},
            table="stores",
        )
        stores[name] = Store(name, kind, settings, default or name == DEFAULT_STORE)
    for kind in STORE_KINDS:
        defaults = sorted(
            name for name, store in stores.items() if store.kind == kind and store.default
        )
        if len(defaults) > 1:
            raise ValueError(
                f"stores.{defaults[1]} and stores.{defaults[0]} are both the default {kind} "
                "store; keep default = true, or the name default, on one of them"
            )
    return stores


APP_KEYS = {"repository", "secrets_source", "fixture_sources", "postgres", "qdrant"}
SINGLE_APP_KEYS = ("repository", "secrets_source", "fixture_sources", "infra")


def _apps(values: dict[str, Any], stores: dict[str, Store], path: Path | None) -> dict[str, App]:
    apps = {}
    for name, value in _section(values, "apps").items():
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", name):
            raise ValueError(f"apps.{name} has an invalid app name; use the app in its cobox.yaml")
        if not isinstance(value, dict):
            raise ValueError(f"apps.{name} must be a table")
        unknown = sorted(set(value) - APP_KEYS)
        if unknown:
            raise ValueError(
                f"apps.{name}.{unknown[0]} is not an app setting; use {', '.join(sorted(APP_KEYS))}"
            )
        try:
            repository = _absolute_path(value, "repository")
            secrets_source = _absolute_path(value, "secrets_source")
        except ValueError as error:
            raise ValueError(f"apps.{name}.{error}") from error
        if repository is None and path is not None:
            raise ValueError(
                f'apps.{name}.repository is required: set repository = "/abs/path/to/app" '
                f"in [apps.{name}] of {path}"
            )
        bindings = {}
        for kind in STORE_KINDS:
            store = value.get(kind)
            if store is None:
                bindings[kind] = None
                continue
            if not isinstance(store, str) or store not in stores:
                raise ValueError(
                    f"apps.{name}.{kind} names store {store!r}, which the config does not "
                    f'define; add [stores.{store}] with kind = "{kind}", or bind an existing '
                    "store"
                )
            if stores[store].kind != kind:
                raise ValueError(
                    f"apps.{name}.{kind} names store {store!r}, which is a "
                    f"{stores[store].kind} store; bind a {kind} store"
                )
            bindings[kind] = store
        apps[name] = App(
            name,
            repository,
            secrets_source,
            _fixture_sources(value, f"apps.{name}."),
            bindings["postgres"],
            bindings["qdrant"],
        )
    return apps


def _storage(values: dict[str, Any]) -> Storage:
    section = _section(values, "storage")
    unknown = sorted(set(section) - STORAGE_KEYS)
    if unknown:
        raise ValueError(
            f"storage.{unknown[0]} is not a valid [storage] setting; "
            f"next: use only {', '.join(sorted(STORAGE_KEYS))} in [storage]"
        )
    cow_root_raw = section.get("cow_root")
    if cow_root_raw is None:
        cow_root = None
    elif not isinstance(cow_root_raw, str) or not Path(cow_root_raw).expanduser().is_absolute():
        raise ValueError(
            "storage.cow_root must be an absolute path; "
            'next: set [storage].cow_root = "/abs/path/to/volumes" in config.toml'
        )
    else:
        cow_root = Path(cow_root_raw).expanduser()
    return Storage(
        cow_root=cow_root,
        driver=section.get("driver", "auto"),
        fallback=section.get("fallback", "warn"),
        copy_cap_bytes=section.get("copy_cap_bytes", DEFAULT_COPY_CAP_BYTES),
        zfs_dataset=section.get("zfs_dataset"),
        cleanup_image=section.get("cleanup_image"),
    )


def _ports(values: dict[str, Any]) -> Ports:
    section = _section(values, "ports")
    unknown = sorted(set(section) - PORTS_KEYS)
    if unknown:
        raise ValueError(
            f"ports.{unknown[0]} is not a valid [ports] setting; "
            f"next: use only {', '.join(sorted(PORTS_KEYS))} in [ports]"
        )
    return Ports(
        shorthand_min=section.get("shorthand_min", DEFAULT_SHORTHAND_PORT_MIN),
        shorthand_max=section.get("shorthand_max", DEFAULT_SHORTHAND_PORT_MAX),
    )


def _improvements(values: dict[str, Any]) -> Improvements:
    section = dict(_section(values, "improvements"))
    if "protected_datasets" in section:
        raw_datasets = section["protected_datasets"]
        if not isinstance(raw_datasets, (list, tuple)):
            raise ValueError(
                "improvements.protected_datasets must be a list of dataset names; "
                "next: set [improvements].protected_datasets = [] in config.toml"
            )
        section["protected_datasets"] = tuple(raw_datasets)
    if "coverage_starts" in section:
        raw_coverage = section["coverage_starts"]
        if not isinstance(raw_coverage, dict):
            raise ValueError(
                "improvements.coverage_starts must be a table mapping part names to timestamps; "
                "next: fix [improvements.coverage_starts] in config.toml"
            )
        section["coverage_starts"] = dict(raw_coverage)
    return Improvements(**section)


def _parse_classes(values: dict[str, Any], user_map: dict[str, Any]) -> Classes:
    """Parse `[classes.<name>]` and fail fast on removed `[slots]` (ADR 0028 §4)."""
    if "slots" in user_map or "slots" in values:
        raise ValueError(
            "[slots] was removed (ADR 0028: demand-based admission replaced static slot counts); "
            "next: replace [slots] with [classes.<name>] "
            '(enabled = false for disabled classes, priority = "foreground" | "background")'
        )
    return Classes(**_section(values, "classes"))


def _update(values: dict[str, Any]) -> Update:
    section = dict(_section(values, "update"))
    unknown = sorted(set(section) - UPDATE_KEYS)
    if unknown:
        raise ValueError(
            f"update.{unknown[0]} is not a valid [update] setting; "
            f"next: use only {', '.join(sorted(UPDATE_KEYS))} in [update]"
        )
    if "public_keys" in section:
        raw_keys = section["public_keys"]
        if not isinstance(raw_keys, (list, tuple)):
            raise ValueError(
                "update.public_keys must be a list of minisign public key strings; "
                "next: set [update].public_keys = [] in config.toml"
            )
        section["public_keys"] = tuple(raw_keys)
    return Update(**section)


def _parse_config(
    values: dict[str, Any], *, path: Path | None = None, user: dict[str, Any] | None = None
) -> Config:
    fork_tool = values.get("fork_tool", BUILTIN_FORK_TOOL)
    if not isinstance(fork_tool, str) or not fork_tool.strip() or fork_tool != fork_tool.strip():
        raise ValueError("fork_tool must be a non-empty string")
    forks_dir = _absolute_path(values, "forks_dir")
    legacy_fork_stamp_names = _parse_legacy_fork_stamp_names(
        values.get("legacy_fork_stamp_names", ())
    )
    user_map = values if user is None else user
    classes = _parse_classes(values, user_map)
    ceilings_section = dict(_section(values, "ceilings"))
    if "load1_max" not in ceilings_section or "mem_available_min_gib" not in ceilings_section:
        derived = hardware_ceilings()
        ceilings_section.setdefault("load1_max", derived["load1_max"])
        ceilings_section.setdefault("mem_available_min_gib", derived["mem_available_min_gib"])
    ceilings = Ceilings(**ceilings_section)
    state_dir = Path(values["state_dir"]).expanduser()
    user = user_map
    stores = _stores(user)
    apps = _apps(user, stores, path)
    if apps:
        mixed = [key for key in SINGLE_APP_KEYS if key in user]
        if mixed:
            raise ValueError(
                f"{mixed[0]} belongs to the single-app form, which [apps] replaces; move it "
                "into an [apps.<name>] entry, and [infra] settings into [stores.<name>]"
            )
    elif stores:
        raise ValueError(
            f"stores.{next(iter(stores))} is bound by no app; add an [apps.<name>] entry "
            "binding it, or move its settings into [infra]"
        )
    fixture_sources = _fixture_sources(values)
    repository = _absolute_path(values, "repository")
    secrets_source = _absolute_path(values, "secrets_source")
    infra = (
        Infra(postgres_store=None, qdrant_store=None, table="stores")
        if apps
        else Infra(**_section(values, "infra"))
    )
    kubernetes = values.get("kubernetes", False)
    if not isinstance(kubernetes, bool):
        raise ValueError("kubernetes must be a boolean")
    if not kubernetes:
        _check_no_kubernetes_settings(infra, stores)
    update = _update(values)
    storage = _storage(values)
    ports = _ports(values)
    auto_update = user.get("auto_update", update.repository is not None or update.url is not None)
    return Config(
        protected=tuple(values["protected"]),
        bind=str(values["bind"]),
        state_dir=state_dir,
        kubeconfig=_absolute_path(values, "kubeconfig"),
        kube_context=values["kube_context"],
        classes=classes,
        ceilings=ceilings,
        gc_grace=str(values["gc_grace"]),
        pressure_relief=values["pressure_relief"],
        auto_update=auto_update,
        retention=Retention(**_section(values, "retention")),
        readiness=Readiness(**_section(values, "readiness")),
        fixture_sources=fixture_sources,
        repository=repository,
        secrets_source=secrets_source,
        infra=infra,
        update=update,
        storage=storage,
        ports=ports,
        readings=Readings(**_section(values, "readings")),
        recording=Recording(**_section(values, "recording")),
        improvements=_improvements(values),
        fork_tool=fork_tool,
        forks_dir=forks_dir,
        legacy_fork_stamp_names=legacy_fork_stamp_names,
        daemon_id=values.get("daemon_id"),
        fixture_owner_url=values.get("fixture_owner_url"),
        kubernetes=kubernetes,
        apps=apps,
        stores=stores,
    )


KUBERNETES_INFRA_KEYS = (
    "postgres_namespace",
    "postgres_target",
    "qdrant_namespace",
    "qdrant_pod_label",
    "qdrant_container",
)
KUBERNETES_STORE_KEYS = {
    "postgres": ("namespace", "target"),
    "qdrant": ("namespace", "pod_label", "container"),
}


def _check_no_kubernetes_settings(infra: Infra, stores: dict[str, Store]) -> None:
    for key in KUBERNETES_INFRA_KEYS:
        if getattr(infra, key):
            raise ValueError(
                f"infra.{key} requires Kubernetes, but kubernetes = false; "
                "next: set kubernetes = true in config.toml or switch to host/docker store settings"
            )
    for name, store in sorted(stores.items()):
        for setting in KUBERNETES_STORE_KEYS[store.kind]:
            if getattr(store.settings, f"{store.kind}_{setting}"):
                raise ValueError(
                    f"stores.{name}.{setting} requires Kubernetes, but kubernetes = false; "
                    "next: set kubernetes = true in config.toml or switch to host/docker store "
                    "settings"
                )
