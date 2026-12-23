from __future__ import annotations

import base64
import json
import os
import pwd
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, nullcontext, suppress
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path
from urllib.parse import unquote, urlparse

import httpx

from cobox.core import release, shell, units
from cobox.core.config import (
    BUILTIN_FORK_TOOL,
    PRIMARY_CONFIG_REL,
    Config,
    config_path,
    load_config,
    load_defaults,
    primary_config_path,
)
from cobox.core.db import migrate, reader_floor
from cobox.core.ownership import lock_identity
from cobox.core.version import (
    RevisionUnavailable,
    canonical_origin,
    code_version,
    git_revision,
    installation_origin,
)

# The daemon and its socket, the daily `cobox gc` run, and the `cobox update` run,
# each with the timer that triggers it.
UNITS = (
    "cobox.socket",
    "cobox.service",
    "cobox-gc.service",
    "cobox-gc.timer",
    "cobox-update.service",
    "cobox-update.timer",
)
# Units `install` enables and starts; the timers start their services on schedule.
ENABLED_UNITS = ("cobox.socket", "cobox.service", "cobox-gc.timer", "cobox-update.timer")
# Only the box daemon on a canonical release gets the update timer.
UPDATE_UNITS = ("cobox-update.service", "cobox-update.timer")


# Searched after the installing user's own PATH, so no install finds less than these.
DEFAULT_PATH = (
    "~/.local/bin",
    "~/.nix-profile/bin",
    "/usr/local/sbin",
    "/usr/local/bin",
    "/usr/sbin",
    "/usr/bin",
    "/sbin",
    "/bin",
    "/snap/bin",
)
# Directories that last only as long as one login or shell, which a unit outlives.
SESSION_ROOTS = ("/tmp", "/var/tmp", "/dev/shm", "/run/user")
# Cache Directory Tagging Specification signature (https://bford.info/cachedir/).
CACHEDIR_TAG_SIGNATURE = b"Signature: 8a477f597d28d172789f06886806bc55"
# Content-addressed ephemeral version slots (e.g. 32+ hex hashes in agent harnesses).
HEX_SLOT_RE = re.compile(r"^[0-9a-fA-F]{32,}$")


def _own_venv_root() -> Path | None:
    if sys.prefix == sys.base_prefix:
        return None
    return Path(sys.prefix)


def _cache_roots() -> tuple[Path, ...]:
    raw_xdg = os.environ.get("XDG_CACHE_HOME", "")
    xdg = (
        Path(raw_xdg) if raw_xdg and Path(raw_xdg).is_absolute() else Path("~/.cache").expanduser()
    )
    return (xdg, Path("/var/cache"))


def _has_cachedir_tag(path: Path, resolved: Path | None) -> bool:
    candidates = [path, *path.parents]
    if resolved is not None and resolved != path:
        candidates.extend([resolved, *resolved.parents])
    seen: set[Path] = set()
    for directory in candidates:
        if directory in seen:
            continue
        seen.add(directory)
        tag = directory / "CACHEDIR.TAG"
        try:
            if not tag.is_file():
                continue
            # `uv venv` writes CACHEDIR.TAG beside pyvenv.cfg in durable venvs; do not treat
            # that tag alone as a cache directory (cobox's own venv and cache roots are still
            # dropped by their dedicated rules).
            if (directory / "pyvenv.cfg").is_file():
                continue
            with tag.open("rb") as handle:
                if handle.read(len(CACHEDIR_TAG_SIGNATURE)) == CACHEDIR_TAG_SIGNATURE:
                    return True
        except OSError:
            continue
    return False


def _matches_ephemeral_parts(candidate: Path) -> bool:
    return (
        any(candidate.is_relative_to(root) for root in SESSION_ROOTS)
        or any(part.endswith("multishells") for part in candidate.parts)
        or "node_modules" in candidate.parts
        or any(HEX_SLOT_RE.fullmatch(part) for part in candidate.parts)
    )


def _is_ephemeral_path(path: Path) -> bool:
    if _matches_ephemeral_parts(path):
        return True
    resolved: Path | None = None
    with suppress(OSError, RuntimeError):
        resolved = path.resolve()
    if resolved is not None and resolved != path and _matches_ephemeral_parts(resolved):
        return True
    venv = _own_venv_root()
    if venv is not None:
        if path.is_relative_to(venv):
            return True
        if resolved is not None:
            with suppress(OSError, RuntimeError):
                if resolved.is_relative_to(venv.resolve()):
                    return True
    for root in _cache_roots():
        if path.is_relative_to(root):
            return True
        if resolved is not None:
            with suppress(OSError, RuntimeError):
                if root.exists() and resolved.is_relative_to(root.resolve()):
                    return True
    return _has_cachedir_tag(path, resolved)


def sanitize_unit_path(environment_path: str | None = None) -> tuple[str, list[str]]:
    """Build the PATH cobox's units run with and return `(path, dropped_ephemeral_entries)`.

    Keeps the installing user's durable directories followed by `DEFAULT_PATH`, omitting
    session-only, cache, cobox-venv, `node_modules`, content-addressed hex slot, relative,
    and missing directories. Returned dropped entries are deduplicated in order.
    """
    entries: list[str] = []
    dropped: list[str] = []
    user = environment_path if environment_path is not None else os.environ.get("PATH", "")
    for raw, own in [
        *((raw, True) for raw in user.split(os.pathsep)),
        *((d, False) for d in DEFAULT_PATH),
    ]:
        if not raw:
            continue
        path = Path(raw).expanduser()
        rendered = str(path)
        if not path.is_absolute() or rendered in entries:
            continue
        if own:
            if _is_ephemeral_path(path):
                if rendered not in dropped:
                    dropped.append(rendered)
                continue
            try:
                is_dir = path.is_dir()
            except OSError:
                is_dir = False
            if not is_dir:
                continue
        entries.append(rendered)
    dropped = [entry for entry in dropped if entry not in entries]
    return os.pathsep.join(entries), dropped


def unit_path(environment_path: str | None = None) -> str:
    """The PATH cobox's units run with: the installing user's directories that outlive the
    session, then the defaults. Units do not inherit a login shell's PATH, so the directories
    the user's toolchains live in are recorded here, at install."""
    return sanitize_unit_path(environment_path)[0]


_DEFAULT_UNIT_PATH = unit_path


POSTGRES_URL_TOOLS = ("psql", "pg_dump", "pg_restore")


def missing_tools(path: str, config: Config) -> list[str]:
    """What cobox's configured fork backend cannot find on `path`."""
    required = "git" if config.fork_tool == BUILTIN_FORK_TOOL else config.fork_tool
    return [] if shutil.which(required, path=path) else [required]


def missing_postgres_url_tools(path: str, config: Config) -> list[str]:
    """PostgreSQL client tools missing from `path` when any store uses a direct URL."""
    uses_url = bool(config.infra.postgres_url) or any(
        bool(store.settings.postgres_url) for store in config.stores_of("postgres").values()
    )
    if not uses_url:
        return []
    return [tool for tool in POSTGRES_URL_TOOLS if not shutil.which(tool, path=path)]


def preflight_fork_tool(path: str, config: Config) -> str | None:
    """Run an external fork tool's optional `preflight` subcommand with the unit PATH."""
    if config.fork_tool == BUILTIN_FORK_TOOL:
        return None
    executable = shutil.which(config.fork_tool, path=path)
    if not executable:
        return None
    env = {**os.environ, "PATH": path}
    try:
        help_result = subprocess.run(
            [executable, "help"],
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if help_result.returncode != 0 or not re.search(
        r"\bpreflight\b", help_result.stdout + help_result.stderr
    ):
        return None
    argv = [executable, "preflight"]
    for app in config.app_entries:
        if app.repository is not None:
            argv.extend(["--repo", str(app.repository)])
    try:
        result = subprocess.run(
            argv,
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return str(error)
    if result.returncode != 0:
        return (
            result.stderr.strip()
            or result.stdout.strip()
            or f"exited with status {result.returncode}"
        )
    return None


def installed_unit_name(config: Config, name: str) -> str:
    """Map a template unit name onto this daemon's `cobox` unit name."""
    return units.installed_unit_name(config, name)


SYSTEMD_REACHABLE_STATES = frozenset(
    {"running", "degraded", "starting", "initializing", "maintenance"}
)


def check_linux_host() -> None:
    """Fail fast on non-Linux hosts before touching config, ledger, or systemd."""
    if sys.platform != "linux":
        raise RuntimeError(
            f"cobox requires Linux with systemd --user (detected platform {sys.platform!r}); "
            "next: run cobox on a Linux host or VM with systemd user services enabled"
        )


def check_systemd_user(search_path: str | None = None) -> None:
    """Fail fast when systemd --user is unavailable on this host."""
    effective_path = os.environ.get("PATH", "") if search_path is None else search_path
    executable = shutil.which("systemctl", path=effective_path)
    if not executable:
        raise RuntimeError(
            "systemd --user is unavailable: systemctl was not found on PATH; "
            "next: install systemd or run cobox on a Linux host with systemd --user"
        )
    try:
        result = subprocess.run(
            [executable, "--user", "is-system-running"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise RuntimeError(
            f"systemd --user is unavailable ({error}); "
            "next: ensure XDG_RUNTIME_DIR is set and `systemctl --user status` works "
            "(on WSL2 enable systemd in /etc/wsl.conf)"
        ) from error
    state = result.stdout.strip()
    if state in SYSTEMD_REACHABLE_STATES:
        return
    # Test shims may exit 0 with empty stdout/stderr.
    if result.returncode == 0 and not state and not result.stderr.strip():
        return
    detail = result.stderr.strip() or state or f"exited with status {result.returncode}"
    raise RuntimeError(
        f"systemd --user is unavailable ({detail}); "
        "next: ensure XDG_RUNTIME_DIR is set and a systemd --user session is active "
        "(on WSL2 enable systemd in /etc/wsl.conf; for containers see runbooks/isolated-serve.py)"
    )


def _current_user() -> str:
    env_user = os.environ.get("USER")
    if env_user:
        return env_user
    try:
        return pwd.getpwuid(os.getuid()).pw_name
    except KeyError:
        return str(os.getuid())


def check_linger(search_path: str | None = None, *, user: str | None = None) -> str | None:
    """Return a warning message if systemd linger is disabled; never run sudo or enable it."""
    effective_path = os.environ.get("PATH", "") if search_path is None else search_path
    executable = shutil.which("loginctl", path=effective_path)
    if not executable:
        return None
    username = user or _current_user()
    try:
        result = subprocess.run(
            [executable, "show-user", username, "-p", "Linger", "--value"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode == 0 and result.stdout.strip().lower() == "no":
        return (
            f"warning: systemd linger is disabled for {username}; cobox user services will stop "
            f"when you log out; next: loginctl enable-linger {username}"
        )
    return None


def daemon_units(config: Config, *, auto_update: bool) -> tuple[str, ...]:
    """The unit templates `install` writes for this config's daemon."""
    if auto_update and config.require_daemon_id() == "box" and config.update.mode != "off":
        return UNITS
    return tuple(name for name in UNITS if name not in UPDATE_UNITS)


def unit_text(
    python: str | None = None,
    name: str = "cobox.service",
    *,
    config: Config | None = None,
    path: str | None = None,
) -> str:
    """A user unit, running cobox with the interpreter of this installation.

    The templates ship inside the package, so an editable checkout install and a
    non-editable `uv tool install` of a pinned revision write the same units.
    """
    config = config or load_defaults()
    template = files("cobox").joinpath("systemd", name).read_text()
    for original in sorted(UNITS, key=len, reverse=True):
        template = template.replace(original, installed_unit_name(config, original))
    daemon_id = config.require_daemon_id()
    template = template.replace(
        "[Service]",
        f"[Service]\nEnvironment=COBOX_DAEMON_ID={daemon_id}",
    )
    if "COBOX_CONFIG=" not in template:
        template = template.replace("[Service]", '[Service]\nEnvironment="COBOX_CONFIG=@CONFIG@"')
    path = unit_path() if path is None else path
    template = template.replace(
        "@PATH@", path.replace("%", "%%").replace("\\", "\\\\").replace('"', '\\"')
    )
    executable = (python or sys.executable).replace("%", "%%")
    if any(char.isspace() or char in '\\"' for char in executable):
        executable = '"' + executable.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return (
        template.replace("@PYTHON@", executable)
        .replace("@BIND@", (config or load_defaults()).bind)
        .replace(
            "@CONFIG@",
            str(config_path().resolve())
            .replace("%", "%%")
            .replace("\\", "\\\\")
            .replace('"', '\\"'),
        )
    )


def unit_dir() -> Path:
    return Path("~/.config/systemd/user").expanduser()


def _systemctl(*args: str) -> None:
    argv = ["systemctl", "--user", *args]
    result = shell.run(argv, timeout=90)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or f"failed: {' '.join(argv)}")


def _disable(name: str) -> None:
    result = shell.run(["systemctl", "--user", "disable", "--now", name], timeout=90)
    # An installation from before a timer existed has no such unit to disable.
    if result.returncode != 0 and "does not exist" not in result.stderr:
        raise RuntimeError(result.stderr.strip() or f"could not disable {name}")


def _managed_release(config: Config) -> tuple[release.Release | None, bool]:
    if config.require_daemon_id() != "box":
        return None, False
    try:
        origin = installation_origin()
    except RevisionUnavailable:
        return None, False
    canonical = canonical_origin(origin, config.update.repository)
    if not canonical:
        # A non-editable pinned Git root or local Git checkout keeps its provenance for
        # side-by-side releases without enabling the update timer.
        if not origin or origin.get("subdirectory"):
            return None, False
        if origin.get("vcs_info", {}).get("vcs") == "git":
            pass
        elif urlparse(origin.get("url", "")).scheme == "file":
            local = Path(unquote(urlparse(origin["url"]).path))
            if not (local / ".git").exists():
                return None, False
            revision = release.command(["git", "rev-parse", "HEAD"], cwd=local, timeout=30)
            origin = {**origin, "vcs_info": {"vcs": "git", "commit_id": revision}}
        else:
            return None, False
    git_revision(origin)
    try:
        built = release.build_release(config.state_dir, origin)
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
        raise RuntimeError(
            f"could not build cobox release: {error}; next: cobox install"
        ) from error
    if built.code_version != code_version():
        raise RuntimeError(
            f"release {built.revision[:7]} differs from the invoking cobox code; "
            "next: install a clean pinned checkout, then run cobox install"
        )
    return built, canonical


def _launcher_names() -> tuple[str, ...]:
    return ("cobox", "cobox-repair")


def _install_launchers(
    data: Path,
    *,
    service_unit: str | None = None,
    socket_unit: str | None = None,
) -> None:
    bin_dir = Path("~/.local/bin").expanduser()
    bin_dir.mkdir(parents=True, exist_ok=True)
    service = service_unit or "cobox.service"
    socket = socket_unit or "cobox.socket"
    entries: list[tuple[str, str]] = [
        ("cobox", "cobox-launch"),
        ("cobox-repair", "cobox-repair"),
    ]
    for name, template in entries:
        script = (
            files("cobox")
            .joinpath("systemd", template)
            .read_text()
            .replace("@PROG@", name)
            .replace("@SERVICE@", service)
            .replace("@SOCKET@", socket)
        )
        release.atomic_write(data / name, script, mode=0o755)
        release.replace_symlink(bin_dir / name, data / name)


def _write_units(
    config: Config, search_path: str, built: release.Release | None, *, auto_update: bool
) -> tuple[dict[str, str], list[str], bool]:
    names = {name: installed_unit_name(config, name) for name in UNITS}
    units = daemon_units(config, auto_update=auto_update)
    directory = unit_dir()
    directory.mkdir(parents=True, exist_ok=True)
    socket_path = directory / names["cobox.socket"]
    service_exists = (directory / names["cobox.service"]).exists()
    socket_changed = (
        socket_path.exists()
        and f"ListenStream={config.bind}" not in socket_path.read_text().splitlines()
    )
    # Stop an existing listener only when adopting socket activation or rebinding.
    if service_exists and (built is None or not socket_path.exists() or socket_changed):
        _systemctl("stop", names["cobox.service"])
    if socket_changed:
        _systemctl("stop", names["cobox.socket"])
    # Remove a stale update timer. An update already running can finish its build
    # but must acquire the lock before it switches.
    for name in UNITS:
        path = directory / names[name]
        if name not in units and path.exists():
            if name in ENABLED_UNITS:
                _disable(names[name])
            path.unlink()
    python = str(config.state_dir / "current/.venv/bin/python") if built else None
    for name in units:
        target = directory / names[name]
        text = unit_text(python, name=name, config=config, path=search_path)
        # Never touch user drop-in overrides (`<unit>.d/*.conf`); only rewrite our unit file
        # when absent or changed.
        if not target.exists() or target.read_text() != text:
            release.atomic_write(target, text, mode=0o644)
    _systemctl("daemon-reload")
    return names, [names[name] for name in ENABLED_UNITS if name in units], service_exists


def _backup_ledger(
    database: Path,
    backups_dir: Path,
    *,
    from_revision: str,
    to_revision: str,
) -> Path:
    """Create a consistent, integrity-checked, mode-0600 SQLite backup before a one-way upgrade."""
    backups_dir.mkdir(parents=True, exist_ok=True)
    utc_stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    base = f"{database.name}.pre-{from_revision[:7]}-to-{to_revision[:7]}-{utc_stamp}"
    target = backups_dir / f"{base}.bak"
    suffix = 1
    while target.exists():
        target = backups_dir / f"{base}-{suffix}.bak"
        suffix += 1
    fd, temp_name = tempfile.mkstemp(prefix=f".{target.name}.", dir=backups_dir)
    os.close(fd)
    temp_path = Path(temp_name)
    try:
        temp_path.chmod(0o600)
        with (
            closing(sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True)) as src,
            closing(sqlite3.connect(temp_path)) as dst,
        ):
            src.backup(dst)
            check = dst.execute("PRAGMA integrity_check").fetchone()
            if not check or check[0] != "ok":
                raise RuntimeError(
                    f"ledger backup failed integrity check: {check[0] if check else 'empty'}"
                )
            dst.commit()
        with temp_path.open("rb") as handle:
            os.fsync(handle.fileno())
        temp_path.chmod(0o600)
        temp_path.replace(target)
    except BaseException:
        temp_path.unlink(missing_ok=True)
        raise
    return target


def _ledger_readable_by(database: Path, confirmed: release.Release) -> bool:
    supported = release.release_schema(confirmed)
    try:
        with closing(sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True)) as conn:
            conn.execute("BEGIN")
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
            recorded = reader_floor(conn)
    except sqlite3.Error:
        return False
    if version <= supported:
        return True
    return (recorded or version) <= supported


def _read_one_way_marker(marker: Path) -> dict | None:
    try:
        parsed = json.loads(marker.read_text())
    except (FileNotFoundError, OSError, ValueError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _manual_restore_hint(
    database: Path,
    backup_path: Path,
    marker: Path,
    data: Path,
    confirmed_revision: str,
    service: str,
    socket: str,
) -> str:
    wal_path = database.with_name(database.name + "-wal")
    shm_path = database.with_name(database.name + "-shm")
    return (
        f"stop {socket} and {service}, remove {wal_path} and {shm_path}, "
        f"restore {backup_path} to {database}, remove {marker}, "
        f"point {data / 'current'} at releases/{confirmed_revision} "
        f"and restart {socket} and {service}"
    )


def _restart_confirmed_service(service: str, socket: str) -> None:
    shell.run(["systemctl", "--user", "reset-failed", service, socket], timeout=10)
    shell.run(["systemctl", "--user", "start", socket], timeout=10)
    shell.run(["systemctl", "--user", "restart", service], timeout=110)


def _one_way_upgrade(
    config: Config,
    search_path: str,
    built: release.Release,
    canonical: bool,
    record: release.Releases,
    confirmed: release.Release,
    floor: int,
) -> list[str]:
    from cobox.core.update import _event, wait_until_ready

    data = config.state_dir
    marker = data / release.ONE_WAY_MARKER
    existing_marker = _read_one_way_marker(marker)
    names, enabled, _existing_service = _write_units(
        config, search_path, built, auto_update=canonical
    )
    service = names["cobox.service"]
    socket = names["cobox.socket"]
    # Stop both socket and service so no client can socket-activate the old release
    # while rechecking live workers, backing up, or migrating the ledger.
    _systemctl("stop", socket, service)
    try:
        release.check_compatibility(
            config.database_path,
            built,
            confirmed,
            allow_confirmed_floor_bump=True,
            service_unit=service,
            repository=config.update.repository,
        )
        if (
            existing_marker is not None
            and existing_marker.get("from_revision") == record.confirmed
            and isinstance(existing_marker.get("backup_path"), str)
            and existing_marker["backup_path"]
        ):
            # Preserve the original pre-migration snapshot across retries so recovery
            # instructions never point at an already-migrated ledger.
            backup_path = Path(existing_marker["backup_path"])
        elif existing_marker is not None and not _ledger_readable_by(
            config.database_path, confirmed
        ):
            raise RuntimeError(
                f"existing {marker} does not match confirmed release {record.confirmed[:7]} "
                "and the ledger is already above its schema floor; "
                f"next: inspect {marker} and {data / 'backups'}"
            )
        else:
            backup_path = _backup_ledger(
                config.database_path,
                data / "backups",
                from_revision=record.confirmed,
                to_revision=built.revision,
            )
    except BaseException:
        _restart_confirmed_service(service, socket)
        raise

    release.atomic_write(
        marker,
        json.dumps(
            {
                "from_revision": record.confirmed,
                "to_revision": built.revision,
                "backup_path": str(backup_path),
                "reader_floor": floor,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        mode=0o600,
    )
    failed_path = data / "failed-update-revision"
    try:
        migrate(config.database_path)
    except BaseException as error:
        if _ledger_readable_by(config.database_path, confirmed):
            marker.unlink(missing_ok=True)
            _restart_confirmed_service(service, socket)
            raise RuntimeError(
                f"one-way ledger migration to {built.revision[:7]} failed ({error}); "
                f"ledger is still readable by {confirmed.revision[:7]} and {service} was "
                f"restarted on it; pre-upgrade backup is at {backup_path}; "
                "next: inspect the failure and retry with --allow-incompatible-migration"
            ) from error
        release.write_releases(
            data, release.Releases(record.confirmed, previous=None, failed=built.revision)
        )
        release.atomic_write(failed_path, built.revision + "\n")
        restore_steps = _manual_restore_hint(
            config.database_path,
            backup_path,
            marker,
            data,
            record.confirmed,
            service,
            socket,
        )
        raise RuntimeError(
            f"one-way ledger migration to {built.revision[:7]} failed after raising "
            f"minimum_reader_version above {confirmed.revision[:7]}'s schema ({error}); "
            f"did not restart {confirmed.revision[:7]} because it cannot read the migrated "
            f"ledger; pre-upgrade backup is at {backup_path}; "
            f"next: inspect the migration error, or {restore_steps}"
        ) from error

    # Point of no return: the migrated ledger is now above the old release's schema floor.
    lock_identity(config)
    release.write_releases(
        data, release.Releases(record.confirmed, previous=None, failed=record.failed)
    )
    release.point_current(data, built)
    _install_launchers(
        data,
        service_unit=service,
        socket_unit=socket,
    )
    _systemctl("enable", socket)
    _systemctl("enable", service)
    try:
        shell.run(["systemctl", "--user", "reset-failed", service, socket], timeout=10)
        release.command(["systemctl", "--user", "start", socket], timeout=10)
        release.command(["systemctl", "--user", "restart", service], timeout=110)
        host, port = config.bind_host_port
        with httpx.Client(base_url=f"http://{host}:{port}", timeout=5) as client:
            wait_until_ready(client, built)
    except Exception as error:  # noqa: BLE001 - never roll back across an unreadable floor
        release.write_releases(
            data, release.Releases(record.confirmed, previous=None, failed=built.revision)
        )
        release.atomic_write(failed_path, built.revision + "\n")
        restore_steps = _manual_restore_hint(
            config.database_path,
            backup_path,
            marker,
            data,
            record.confirmed,
            service,
            socket,
        )
        raise RuntimeError(
            f"one-way upgrade to release {built.revision[:7]} failed daemon health check after "
            f"migrating the ledger ({error}); did not roll back to {record.confirmed[:7]} "
            f"because it cannot read schema floor {floor}; pre-upgrade backup is at "
            f"{backup_path}; next: inspect `journalctl --user -u {service}`, or {restore_steps}"
        ) from error

    for name in enabled:
        if name not in {socket, service}:
            _systemctl("enable", "--now", name)
    new_record = release.Releases(built.revision, previous=None, failed=None)
    release.write_releases(data, new_record)
    failed_path.unlink(missing_ok=True)
    marker.unlink(missing_ok=True)
    _event(
        config,
        "cobox.update",
        {
            "outcome": "updated",
            "from_revision": record.confirmed,
            "to_revision": built.revision,
            "one_way": True,
            "reader_floor": floor,
            "backup_path": str(backup_path),
            "reason": "human-confirmed one-way schema migration and healthy daemon",
        },
    )
    with suppress(OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.TimeoutExpired):
        release.prune_releases(data, new_record, database=config.database_path)
    return enabled


def _start_units(
    config: Config,
    search_path: str,
    built: release.Release | None,
    canonical: bool,
    *,
    allow_incompatible_migration: bool = False,
):
    data = config.state_dir
    service_name = installed_unit_name(config, "cobox.service")
    socket_name = installed_unit_name(config, "cobox.socket")
    record = release.read_releases(data) if built else None
    marker_exists = (data / release.ONE_WAY_MARKER).exists()
    if marker_exists and not allow_incompatible_migration:
        raise RuntimeError(
            "an earlier one-way cobox upgrade did not complete; "
            f"inspect {data / release.ONE_WAY_MARKER} and journalctl --user -u {service_name}, "
            "or retry with: cobox install --allow-incompatible-migration"
        )
    if record and release.current_revision(data) != record.confirmed and not marker_exists:
        raise RuntimeError("an earlier cobox switch was interrupted; next: cobox-repair")
    switching = bool(built and record and record.confirmed != built.revision)
    if switching:
        assert built is not None and record is not None
        release.check_ledger_owner(config.database_path, config.require_daemon_id())
        confirmed = release.load_release(data, record.confirmed)
        floor = release.check_compatibility(
            config.database_path,
            built,
            confirmed,
            allow_confirmed_floor_bump=allow_incompatible_migration,
            service_unit=service_name,
            repository=config.update.repository,
        )
        if allow_incompatible_migration and floor > release.release_schema(confirmed):
            return _one_way_upgrade(config, search_path, built, canonical, record, confirmed, floor)
    else:
        migrate(config.database_path)
        lock_identity(config)
    # The first move onto releases is a trial: nothing is confirmed until the daemon
    # answers from the release. Every file it touches is snapshotted first, on disk,
    # and any failure puts the whole snapshot back and restarts the previous install.
    cutover = bool(built) and record is None
    if not cutover:
        return _enable_units(config, search_path, built, canonical, record, switching)
    snapshot = _snapshot(config)
    release.atomic_write(data / CUTOVER_SNAPSHOT, json.dumps(snapshot), mode=0o600)
    try:
        release.point_current(data, built)
        _install_launchers(
            data,
            service_unit=service_name,
            socket_unit=socket_name,
        )
        enabled = _enable_units(config, search_path, built, canonical, record, switching)
        release.write_releases(data, release.Releases(built.revision))
    except BaseException as error:
        _restore(config, snapshot)
        raise RuntimeError(
            f"moving cobox onto release {built.revision[:7]} failed ({error}), so the "
            "previous install's units and launchers are back; "
            f"next: journalctl --user -u {service_name}"
        ) from error
    (data / CUTOVER_SNAPSHOT).unlink(missing_ok=True)
    return enabled


def _enable_units(config, search_path, built, canonical, record, switching):
    from cobox.core.update import _trial

    data = config.state_dir
    cutover = bool(built) and record is None
    names, enabled, existing_service = _write_units(
        config, search_path, built, auto_update=canonical
    )
    service = names["cobox.service"]
    socket = names["cobox.socket"]
    for name in enabled:
        if name == service and built and (existing_service or switching):
            _systemctl("enable", name)
            if switching:
                host, port = config.bind_host_port
                with httpx.Client(base_url=f"http://{host}:{port}", timeout=5) as client:
                    result = _trial(
                        config,
                        client,
                        {"from_revision": record.confirmed, "to_revision": built.revision},
                        service,
                        record,
                        built,
                    )
                if result["outcome"] != "updated":
                    raise RuntimeError(
                        f"cobox installation {result['outcome']}: {result['reason']}"
                    )
            elif cutover:
                _first_trial(config, service, built)
            else:
                _systemctl("restart", name)
        else:
            _systemctl("enable", "--now", name)
    if built:
        _install_launchers(
            data,
            service_unit=service,
            socket_unit=socket,
        )
    return enabled


CUTOVER_SNAPSHOT = "cutover-snapshot.json"


def _launcher_paths() -> list[Path]:
    return [Path("~/.local/bin").expanduser() / name for name in _launcher_names()]


def _snapshot(config: Config) -> dict:
    """Every file the first move changes: unit files and launchers, as they are now."""
    entries = {}
    paths = [unit_dir() / installed_unit_name(config, name) for name in UNITS]
    for path in paths + _launcher_paths():
        if path.is_symlink():
            entries[str(path)] = {"link": os.readlink(path)}
        elif path.exists():
            entries[str(path)] = {
                "file": base64.b64encode(path.read_bytes()).decode(),
                "mode": path.stat().st_mode & 0o777,
            }
        else:
            entries[str(path)] = None
    return entries


def _restore(config: Config, snapshot: dict) -> None:
    """Put back every snapshotted file and restart the previous install, best effort."""
    for name, entry in snapshot.items():
        path = Path(name)
        if entry is None:
            if path.is_symlink() or path.exists():
                path.unlink()
        elif "link" in entry:
            release.replace_symlink(path, Path(entry["link"]))
        else:
            release.atomic_write(path, base64.b64decode(entry["file"]).decode(), mode=entry["mode"])
    (config.state_dir / "current").unlink(missing_ok=True)
    service = installed_unit_name(config, "cobox.service")
    socket = installed_unit_name(config, "cobox.socket")
    for argv in (
        ["daemon-reload"],
        ["reset-failed", service, socket],
        ["start", socket],
        ["restart", service],
    ):
        shell.run(["systemctl", "--user", *argv], timeout=110)


def _first_trial(config: Config, service: str, built: release.Release) -> None:
    from cobox.core.update import restart_and_wait

    host, port = config.bind_host_port
    with httpx.Client(base_url=f"http://{host}:{port}", timeout=5) as client:
        restart_and_wait(client, built, service)


def install(*, allow_incompatible_migration: bool = False) -> list[str]:
    """Write, enable and start this daemon's units; return the enabled unit names."""
    check_linux_host()
    config = load_config()
    box = config.require_daemon_id() == "box"
    if unit_path is _DEFAULT_UNIT_PATH:
        search_path, dropped_path = sanitize_unit_path()
    else:
        search_path, dropped_path = unit_path(), []
    dropped_note = (
        f"; omitted ephemeral PATH entries: {', '.join(dropped_path)}" if dropped_path else ""
    )
    dropped_search = os.pathsep.join(dropped_path) if dropped_path else ""
    if missing := missing_tools(search_path, config):
        if any("/" in item or os.sep in item for item in missing):
            remedy = "check fork_tool in cobox's config or install it at that path"
        elif dropped_search and any(shutil.which(item, path=dropped_search) for item in missing):
            remedy = "install each in a durable PATH directory (not a cache or ephemeral path)"
        else:
            remedy = "put the directory of each on PATH"
        raise RuntimeError(
            f"{config.fork_tool} cannot fork from cobox's units: missing {', '.join(missing)} "
            f"on the PATH they would run with ({search_path}){dropped_note}; next: {remedy}, "
            "then run cobox install again"
        )
    if failure := preflight_fork_tool(search_path, config):
        raise RuntimeError(
            f"{config.fork_tool} preflight failed on the PATH cobox's units would run with "
            f"({search_path}){dropped_note}: {failure}; next: fix the preflight issue or adjust "
            "PATH, then run cobox install again"
        )
    if missing_pg := missing_postgres_url_tools(search_path, config):
        if dropped_search and any(shutil.which(item, path=dropped_search) for item in missing_pg):
            pg_remedy = (
                "install PostgreSQL client tools in a durable PATH directory "
                "(not a cache or ephemeral path)"
            )
        else:
            pg_remedy = (
                "install PostgreSQL client tools (e.g. postgresql-client) or put their directory "
                "on PATH"
            )
        raise RuntimeError(
            f"direct PostgreSQL URL transport requires {', '.join(missing_pg)} on the PATH "
            f"cobox's units would run with ({search_path}){dropped_note}; next: {pg_remedy}, "
            "then run cobox install again"
        )
    check_systemd_user()
    built, canonical = _managed_release(config)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    try:
        with release.update_lock(config.state_dir) if box else nullcontext():
            enabled = _start_units(
                config,
                search_path,
                built,
                canonical,
                allow_incompatible_migration=allow_incompatible_migration,
            )
    except BlockingIOError as error:
        raise RuntimeError(
            "another update or daemon restart is in progress; next: cobox install"
        ) from error
    if dropped_path:
        print(
            f"cobox: omitted ephemeral PATH entries: {', '.join(dropped_path)}",
            file=sys.stderr,
        )
    if linger_warning := check_linger():
        print(f"cobox: {linger_warning}", file=sys.stderr)
    return enabled


def _is_github_origin(url: object) -> bool:
    if not isinstance(url, str):
        return False
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.netloc != "github.com":
        return False
    parts = [part for part in parsed.path.removesuffix(".git").split("/") if part]
    return len(parts) == 2


def no_update_timer_reason(config: Config | None = None) -> str:
    """Explain why a default box daemon install did not enable `cobox-update.timer`."""
    try:
        cfg = config if config is not None else load_config()
    except Exception:
        cfg = None
    if cfg is not None and cfg.update.mode == "off":
        return '[update].mode is "off", so no update timer was installed'
    try:
        origin = installation_origin()
    except RevisionUnavailable:
        return "editable or noncanonical installs have no update timer"
    if (
        isinstance(origin, dict)
        and not origin.get("subdirectory")
        and origin.get("vcs_info", {}).get("vcs") == "git"
        and _is_github_origin(origin.get("url"))
        and cfg is not None
        and not cfg.update.repository
    ):
        return (
            "[update].repository is unset, so no update timer was installed "
            "(set it in config.toml and rerun cobox install to enable updates)"
        )
    return "editable or noncanonical installs have no update timer"


def doctor_next_after_install(
    enabled: list[str],
    *,
    config: Config | None = None,
    env_path: str | None = None,
    home: Path | None = None,
) -> str | None:
    """Return the post-install `next:` hint when `~/.local/bin/cobox` was linked."""
    if not enabled or enabled[0] != "cobox.socket":
        return None
    resolved_home = (home or Path.home()).expanduser()
    launcher = resolved_home / ".local/bin/cobox"
    if not (launcher.is_symlink() or launcher.exists()):
        return None
    try:
        cfg = config if config is not None else load_config()
    except Exception:
        return None
    expected_target = cfg.state_dir / "cobox"
    try:
        if launcher.resolve() != expected_target.resolve():
            return None
    except OSError:
        return None
    active_cfg = config_path().expanduser()
    primary_cfg = (
        (resolved_home / PRIMARY_CONFIG_REL) if home is not None else primary_config_path()
    )
    try:
        is_custom_config = active_cfg.resolve() != primary_cfg.resolve()
    except OSError:
        is_custom_config = active_cfg != primary_cfg
    cfg_flag = f" --config {shlex.quote(str(active_cfg))}" if is_custom_config else ""
    raw_path = os.environ.get("PATH", "") if env_path is None else env_path
    prefix_bin = (Path(sys.prefix) / "bin").resolve()
    filtered: list[str] = []
    for entry in raw_path.split(os.pathsep):
        if not entry:
            continue
        try:
            if Path(entry).expanduser().resolve() == prefix_bin:
                continue
        except OSError:
            pass
        filtered.append(entry)
    found = shutil.which("cobox", path=os.pathsep.join(filtered)) if filtered else None
    if found is not None:
        try:
            if Path(found).resolve() == launcher.resolve():
                return f"next: cobox doctor{cfg_flag}"
        except OSError:
            pass
    return (
        f"next: ~/.local/bin/cobox doctor{cfg_flag} "
        '(add ~/.local/bin to PATH: export PATH="$HOME/.local/bin:$PATH")'
    )


def uninstall() -> None:
    config = load_config(create=False)
    lock_identity(config)
    # Every unit, including update units an earlier install gave an isolated daemon.
    for original in reversed(ENABLED_UNITS):
        _disable(installed_unit_name(config, original))
    directory = unit_dir()
    for name in UNITS:
        (directory / installed_unit_name(config, name)).unlink(missing_ok=True)
    _systemctl("daemon-reload")
