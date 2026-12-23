"""Build and retain immutable cobox environments beside the running release."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import shlex
import shutil
import sqlite3
import sys
import tempfile
from collections.abc import Iterable, Iterator
from contextlib import closing, contextmanager, suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from cobox.core import shell
from cobox.core.db import _load_migrations, reader_floor
from cobox.core.units import RELEASE_DESCRIPTION
from cobox.core.version import (
    RELEASE_RECORD,
    git_revision,
    package_source,
    release_directory,
    repository_source,
)

INSTALL_TIMEOUT = 600
ONE_WAY_MARKER = "one-way-upgrade.json"


@dataclass(frozen=True)
class Release:
    directory: Path
    code_version: str
    package: Path

    @property
    def revision(self) -> str:
        return self.directory.name

    @property
    def python(self) -> Path:
        return self.directory / ".venv/bin/python"


@dataclass(frozen=True)
class Releases:
    confirmed: str
    previous: str | None = None
    failed: str | None = None


@dataclass(frozen=True, slots=True)
class InstallManager:
    """External package manager or checkout owning the running cobox installation."""

    name: str
    upgrade_command: str
    detail: str


def _path_has_segments(path: Path, first: str, second: str) -> bool:
    parts = path.parts
    return any(
        parts[index] == first and parts[index + 1] == second for index in range(len(parts) - 1)
    )


def _path_within(candidate: Path, root: Path) -> bool:
    with suppress(OSError):
        if candidate.is_relative_to(root) or candidate.resolve().is_relative_to(root):
            return True
    return False


def detect_install_manager(
    *,
    state_dir: Path | None = None,
    executable: Path | str | None = None,
    prefix: Path | str | None = None,
    pkg_source: Path | str | None = None,
    origin: dict[str, Any] | None = None,
) -> InstallManager | None:
    """Detect if cobox runs outside its managed `releases/` directory under an external manager.

    Always checks the managed `<state_dir>/releases/` receipt first so a state directory placed
    under `/usr/local/...` or a custom path is never misclassified as externally managed.
    """
    raw_exec = Path(executable if executable is not None else sys.executable)
    raw_prefix = Path(prefix if prefix is not None else sys.prefix)
    raw_pkg = Path(pkg_source if pkg_source is not None else package_source())

    if state_dir is not None:
        releases_root = state_dir.resolve() / "releases"
        for candidate in (raw_pkg, raw_prefix, raw_exec):
            if _path_within(candidate, releases_root):
                return None
    elif (
        executable is None
        and prefix is None
        and pkg_source is None
        and release_directory() is not None
    ):
        return None

    uv_tool_env = os.environ.get("UV_TOOL_DIR")
    uv_tool_root = Path(uv_tool_env).expanduser().resolve() if uv_tool_env else None
    pipx_venvs_env = os.environ.get("PIPX_LOCAL_VENVS")
    pipx_home_env = os.environ.get("PIPX_HOME")
    pipx_root: Path | None = None
    if pipx_venvs_env:
        pipx_root = Path(pipx_venvs_env).expanduser().resolve()
    elif pipx_home_env:
        pipx_root = (Path(pipx_home_env).expanduser() / "venvs").resolve()

    for candidate in (raw_prefix, raw_exec, raw_pkg):
        if _path_has_segments(candidate, "uv", "tools") or (
            uv_tool_root is not None and _path_within(candidate, uv_tool_root)
        ):
            return InstallManager(
                name="uv tool",
                upgrade_command="uv tool upgrade cobox",
                detail=str(candidate),
            )
        if _path_has_segments(candidate, "pipx", "venvs") or (
            pipx_root is not None and _path_within(candidate, pipx_root)
        ):
            return InstallManager(
                name="pipx",
                upgrade_command="pipx upgrade cobox",
                detail=str(candidate),
            )
        if candidate.is_relative_to(Path("/nix/store")):
            return InstallManager(
                name="Nix",
                upgrade_command="upgrade cobox via Nix / Home Manager",
                detail=str(candidate),
            )

    for distro_root in (Path("/usr/lib"), Path("/usr/share"), Path("/usr/local/lib")):
        if raw_pkg.is_relative_to(distro_root):
            return InstallManager(
                name="system package manager",
                upgrade_command="upgrade cobox via your OS package manager",
                detail=str(raw_pkg),
            )

    if origin is not None and origin.get("dir_info", {}).get("editable"):
        return InstallManager(
            name="editable checkout",
            upgrade_command="git pull in your cobox checkout",
            detail=str(origin.get("url") or raw_pkg),
        )

    return None


def _is_revision(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}", value) is not None


def load_release(data: Path, revision: str) -> Release:
    if not _is_revision(revision):
        raise ValueError(f"invalid cobox release revision {revision!r}")
    directory = data.resolve() / "releases" / revision
    marker = directory / RELEASE_RECORD
    if directory.parent.is_symlink() or directory.is_symlink() or marker.is_symlink():
        raise ValueError(f"unexpected symlink for cobox release {revision}")
    try:
        record = json.loads(marker.read_text())
        recorded_revision = git_revision(record["origin"])
        package = directory / record["package"]
        code_version = record["code_version"]
    except (AttributeError, KeyError, TypeError, ValueError) as error:
        raise ValueError(f"invalid cobox completion marker {marker}") from error
    if recorded_revision != revision:
        raise ValueError(f"cobox release {directory} has a different recorded revision")
    release = Release(directory, code_version, package)
    if (
        not isinstance(code_version, str)
        or not code_version
        or not package.resolve().is_relative_to(directory)
        or not release.python.is_file()
    ):
        raise ValueError(f"cobox release {directory} has no verified environment")
    return release


def read_releases(data: Path) -> Releases | None:
    try:
        record = Releases(**json.loads((data / "releases.json").read_text()))
    except FileNotFoundError:
        return None
    except (TypeError, ValueError) as error:
        raise ValueError("invalid cobox release record; inspect releases.json") from error
    if not _is_revision(record.confirmed) or any(
        revision is not None and not _is_revision(revision)
        for revision in (record.previous, record.failed)
    ):
        raise ValueError("invalid cobox release record; inspect releases.json")
    return record


def atomic_write(path: Path, contents: str, *, mode: int = 0o600) -> None:
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as temporary:
        temporary_path = Path(temporary.name)
        try:
            temporary.write(contents)
            temporary.flush()
            temporary_path.chmod(mode)
            os.fsync(temporary.fileno())
            temporary_path.replace(path)
        finally:
            temporary_path.unlink(missing_ok=True)


def write_releases(data: Path, record: Releases) -> None:
    atomic_write(data / "releases.json", json.dumps(asdict(record), indent=2) + "\n")


def replace_symlink(path: Path, target: str | Path) -> None:
    with tempfile.TemporaryDirectory(prefix=f".{path.name}-", dir=path.parent) as directory:
        link = Path(directory) / "link"
        link.symlink_to(target)
        link.replace(path)


def current_revision(data: Path) -> str | None:
    try:
        target = (data / "current").readlink()
    except FileNotFoundError:
        return None
    if target.parent != Path("releases") or not _is_revision(target.name):
        raise ValueError("invalid cobox current symlink; inspect the release directory")
    return target.name


def point_current(data: Path, release: Release) -> None:
    data = data.resolve()
    verified = load_release(data, release.revision)
    if verified.directory != release.directory:
        raise ValueError(f"cobox release {release.directory} belongs to another installation")
    current_revision(data)
    replace_symlink(data / "current", Path("releases") / release.revision)


@contextmanager
def update_lock(data: Path) -> Iterator[None]:
    # The installer, CLI restarts, updater and cobox-repair all use this inode.
    with (data / "daemon-update.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def command(
    argv: list[str], *, timeout: float, cwd: Path | None = None, env: dict | None = None
) -> str:
    result = shell.run(argv, timeout=timeout, cwd=cwd, env=env)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"failed: {' '.join(argv)}")
    return result.stdout.strip()


def _publish(staged: Path, target: Path) -> None:
    # Each builder uses a private directory. The first complete directory wins.
    try:
        staged.rename(target)
    except OSError as error:
        if error.errno not in {errno.EEXIST, errno.ENOTEMPTY}:
            raise


def _checkout(data: Path, origin: dict[str, Any], source: Path) -> None:
    revision = git_revision(origin)
    mirror = data / "release-mirror.git"
    if not mirror.is_dir():
        staged = source.parent / "mirror.git"
        command(["git", "init", "--bare", str(staged)], timeout=30)
        _publish(staged, mirror)
    git = ["git", "-C", str(mirror)]
    ref = f"refs/cobox/{revision}"
    if shell.run([*git, "cat-file", "-e", f"{revision}^{{commit}}"], timeout=30).returncode:
        command(
            [
                *git,
                "fetch",
                "--no-tags",
                "--no-write-fetch-head",
                "--",
                origin["url"],
                f"{revision}:{ref}",
            ],
            timeout=INSTALL_TIMEOUT,
        )
    else:
        command([*git, "update-ref", ref, revision], timeout=30)
    command(["git", "clone", "--shared", "--no-checkout", str(mirror), str(source)], timeout=30)
    command(["git", "checkout", "--detach", revision], cwd=source, timeout=30)


def build_release(data: Path, origin: dict[str, Any]) -> Release:
    """Verify a detached locked build before publishing its completion marker."""
    revision = git_revision(origin)
    data = data.resolve()
    releases = data / "releases"
    releases.mkdir(parents=True, exist_ok=True)
    if releases.is_symlink():
        raise ValueError(f"cobox release directory {releases} is a symlink")
    target = releases / revision
    if target.exists():
        return load_release(data, revision)
    with tempfile.TemporaryDirectory(prefix=".build-", dir=releases) as directory:
        workspace = Path(directory)
        source = workspace / "source"
        _checkout(data, origin, source)
        stage = workspace / "release"
        stage.mkdir()
        venv = stage / ".venv"
        python = str(venv / "bin/python")
        # uv console scripts need relative shebangs because the environment moves.
        command(["uv", "venv", "--relocatable", str(venv)], cwd=source, timeout=INSTALL_TIMEOUT)
        command(
            ["uv", "sync", "--locked", "--no-dev", "--no-editable", "--no-active"],
            cwd=source,
            env={"UV_PROJECT_ENVIRONMENT": str(venv), "UV_LINK_MODE": "copy"},
            timeout=INSTALL_TIMEOUT,
        )
        verified, package = json.loads(
            command(
                [
                    python,
                    "-I",
                    "-c",
                    "import cobox.cli, cobox.core.version as v, json; "
                    "print(json.dumps([v.code_version(), str(v.package_source())]))",
                ],
                timeout=30,
            )
        )
        expected = command(
            [
                python,
                "-I",
                "-c",
                "import sys; sys.path.insert(0, sys.argv[1]); "
                "import cobox.core.version as v; print(v.code_version())",
                str(source / "src"),
            ],
            timeout=30,
        )
        if not verified or verified != expected:
            raise RuntimeError(f"installed cobox code does not match checkout {revision[:7]}")
        record = {
            "origin": origin,
            "code_version": verified,
            "package": str(Path(package).relative_to(stage)),
        }
        atomic_write(stage / RELEASE_RECORD, json.dumps(record) + "\n")
        _publish(stage, target)
    return load_release(data, revision)


def build_locked_release(
    data: Path,
    *,
    revision: str,
    origin: dict[str, Any],
    requirements_bytes: bytes,
    expected_sha256: str,
    version_label: str | None = None,
) -> Release:
    """Build a side-by-side release from a hash-locked requirements file without git clone."""
    if not _is_revision(revision):
        raise ValueError(f"invalid cobox release revision {revision!r}")
    if git_revision(origin) != revision:
        raise ValueError(f"release origin commit does not match revision {revision[:7]}")
    actual_sha256 = hashlib.sha256(requirements_bytes).hexdigest()
    if actual_sha256 != expected_sha256:
        from cobox.core.release_signing import ReleaseVerificationError

        raise ReleaseVerificationError(
            f"requirements.txt SHA-256 mismatch (expected {expected_sha256}, got {actual_sha256}); "
            "next: do not install this release and check upstream release assets"
        )
    data = data.resolve()
    releases = data / "releases"
    releases.mkdir(parents=True, exist_ok=True)
    if releases.is_symlink():
        raise ValueError(f"cobox release directory {releases} is a symlink")
    target = releases / revision
    if target.exists():
        return load_release(data, revision)
    with tempfile.TemporaryDirectory(prefix=".build-", dir=releases) as directory:
        workspace = Path(directory)
        requirements_path = workspace / "requirements.txt"
        requirements_path.write_bytes(requirements_bytes)
        stage = workspace / "release"
        stage.mkdir()
        venv = stage / ".venv"
        python = str(venv / "bin/python")
        command(
            ["uv", "venv", "--relocatable", "--python", ">=3.12", str(venv)],
            timeout=INSTALL_TIMEOUT,
        )
        command(
            [
                "uv",
                "pip",
                "sync",
                "--require-hashes",
                "--only-binary",
                ":all:",
                "--python",
                python,
                str(requirements_path),
            ],
            env={"UV_LINK_MODE": "copy"},
            timeout=INSTALL_TIMEOUT,
        )
        probe = json.loads(
            command(
                [
                    python,
                    "-I",
                    "-c",
                    "import cobox.cli, cobox.core.version as v, importlib.metadata, json; "
                    "dist = None\n"
                    "try:\n"
                    "    dist = importlib.metadata.version('cobox')\n"
                    "except importlib.metadata.PackageNotFoundError:\n"
                    "    pass\n"
                    "print(json.dumps([v.code_version(), str(v.package_source()), dist]))",
                ],
                timeout=30,
            )
        )
        verified, package, installed_version = probe[0], probe[1], probe[2]
        package_path = Path(package)
        if not verified or not package_path.resolve().is_relative_to(stage.resolve()):
            raise RuntimeError(f"installed cobox release {revision[:7]} failed verification")
        if version_label is not None and installed_version != version_label:
            from cobox.core.release_signing import ReleaseVerificationError

            raise ReleaseVerificationError(
                f"installed cobox package version {installed_version!r} does not match signed "
                f"manifest version {version_label!r}; "
                "next: do not install this release and check upstream release assets"
            )
        record: dict[str, Any] = {
            "origin": origin,
            "code_version": verified,
            "package": str(package_path.relative_to(stage)),
            "channel": "stable",
        }
        if version_label is not None:
            record["version"] = version_label
        atomic_write(stage / RELEASE_RECORD, json.dumps(record) + "\n")
        _publish(stage, target)
    return load_release(data, revision)


def _revisions_in_paths(releases: Path, paths: Iterable[str]) -> Iterator[str]:
    for path in paths:
        candidate = Path(path)
        if candidate.is_relative_to(releases):
            relative = candidate.relative_to(releases)
            if relative.parts:
                yield relative.parts[0]


def _live_revisions(releases: Path, proc: Path) -> set[str]:
    held = set()
    for process in proc.iterdir():
        if not process.name.isdecimal():
            continue
        paths = []
        # uv's venv Python can be a symlink outside the release. Its invocation
        # and the arguments of processes using its entry points still name it.
        with suppress(OSError):
            paths.append(os.readlink(process / "exe").removesuffix(" (deleted)"))
        with suppress(OSError):
            paths.extend(
                os.fsdecode(arg) for arg in (process / "cmdline").read_bytes().split(b"\0")
            )
        # cobox's job units put the spawning release's kubectl wrapper on PATH.
        # Keep that release even when the job execs a program outside its venv.
        with suppress(OSError):
            for entry in (process / "environ").read_bytes().split(b"\0"):
                if entry.startswith(b"PATH="):
                    paths.extend(os.fsdecode(entry[5:]).split(os.pathsep))
                    break
        held.update(_revisions_in_paths(releases, paths))
    return held


def _unit_revisions(releases: Path) -> dict[str, list[str]]:
    # A transient unit holds its release even between the main process exiting
    # and ExecStopPost starting. Include every unit systemd still has loaded.
    output = command(
        [
            "systemctl",
            "--user",
            "list-units",
            "--all",
            "--type=service",
            "--no-legend",
            "--plain",
            "--no-pager",
            "--full",
        ],
        timeout=30,
    )
    uri_prefix = releases.as_uri() + "/"
    legacy_path = re.compile(rf"{re.escape(str(releases))}/([0-9a-f]{{40}})/")
    held: dict[str, list[str]] = {}
    for line in output.splitlines():
        fields = line.split(maxsplit=4)
        if len(fields) < 5:
            continue
        unit, _, _, _, description = fields
        # The description can be preceded by systemd's optional pending-job column.
        pending_job, marker, references = description.partition(RELEASE_DESCRIPTION)
        if marker and len(pending_job.split()) <= 1:
            for uri in references.split():
                revision = uri.removeprefix(uri_prefix)
                if uri.startswith(uri_prefix) and _is_revision(revision):
                    units_for_revision = held.setdefault(revision, [])
                    if unit not in units_for_revision:
                        units_for_revision.append(unit)
        elif " cobox-child " in description:
            # Units using systemd-run's default description include the command
            # and its release-local kubectl wrapper on PATH.
            for revision in legacy_path.findall(description):
                units_for_revision = held.setdefault(revision, [])
                if unit not in units_for_revision:
                    units_for_revision.append(unit)
    return held


def prune_releases(
    data: Path, record: Releases, *, database: Path, proc: Path = Path("/proc")
) -> None:
    """Called under the update lock, after the new confirmed record is written."""
    releases = data / "releases"
    if releases.is_symlink():
        raise ValueError(f"cobox release directory {releases} is a symlink")
    keep = {record.confirmed, record.previous, record.failed, current_revision(data)}
    with suppress(FileNotFoundError):
        keep.add((data / "failed-update-revision").read_text().strip())
    resolved = releases.resolve()
    keep |= _live_revisions(resolved, proc)
    keep.update(_unit_revisions(resolved))
    # A queued or launching job can name a release before it has a process.
    with closing(sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True)) as conn:
        for (argv,) in conn.execute(
            "SELECT argv FROM job WHERE state IN ('queued', 'launching', 'running')"
        ):
            keep.update(_revisions_in_paths(resolved, json.loads(argv)))
    for directory in releases.iterdir():
        if directory.name in keep or not _is_revision(directory.name):
            continue
        try:
            release = load_release(data, directory.name)
        except (OSError, ValueError, KeyError):
            continue
        shutil.rmtree(release.directory)


def release_schema(release: Release) -> int:
    return len(_load_migrations(release.package / "migrations"))


def _one_way_install_command(candidate: Release, repository: str | None = None) -> str:
    source: str | None = None
    origin_url: str | None = None
    with suppress(OSError, ValueError, KeyError, TypeError):
        record = json.loads((candidate.directory / RELEASE_RECORD).read_text())
        url = (record.get("origin") or {}).get("url")
        if isinstance(url, str):
            origin_url = url
    if origin_url and origin_url.startswith("https://github.com/"):
        source = origin_url.removesuffix(".git")
    elif not origin_url and repository:
        source = repository_source(repository)
    if source:
        return (
            f'uvx --isolated --from "git+{source}@{candidate.revision}" '
            "cobox install --allow-incompatible-migration"
        )
    return (
        f"{shlex.quote(str(candidate.python))} -P -m cobox install --allow-incompatible-migration"
    )


def check_compatibility(
    database: Path,
    candidate: Release,
    confirmed: Release,
    *,
    allow_confirmed_floor_bump: bool = False,
    service_unit: str | None = None,
    repository: str | None = None,
) -> int:
    """Return the reader floor after the candidate's normal startup migrations."""
    candidate_migrations = _load_migrations(candidate.package / "migrations")
    confirmed_schema = release_schema(confirmed)
    with closing(sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True)) as conn:
        conn.execute("BEGIN")
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        recorded = reader_floor(conn)
    candidate_schema = len(candidate_migrations)
    if version > candidate_schema and (recorded or version) > candidate_schema:
        raise IncompatibleRelease(
            f"release {candidate.revision[:7]} knows schema {candidate_schema}, "
            f"but ledger schema {version} requires reader {recorded or version}; "
            "next: cobox update --dry-run"
        )
    floor = recorded or version
    if version <= candidate_schema:
        floor = max(recorded or 0, *(step.minimum_reader_version for step in candidate_migrations))
    if floor > confirmed_schema and not allow_confirmed_floor_bump:
        install_cmd = _one_way_install_command(candidate, repository)
        raise IncompatibleRelease(
            f"release {candidate.revision[:7]} would leave ledger schema "
            f"{max(version, candidate_schema)} at minimum_reader_version {floor}, "
            f"above confirmed release {confirmed.revision[:7]}'s schema {confirmed_schema}; "
            f"next: {install_cmd}"
        )
    daemon_service = service_unit or "cobox.service"
    if not daemon_service.endswith(".service"):
        daemon_service += ".service"
    data = confirmed.directory.parent.parent
    for revision, units_for_revision in _unit_revisions(confirmed.directory.parent).items():
        if revision == confirmed.revision and not allow_confirmed_floor_bump:
            continue
        unit_schema = (
            confirmed_schema
            if revision == confirmed.revision
            else release_schema(load_release(data, revision))
        )
        if floor <= unit_schema:
            continue
        for unit in units_for_revision:
            normalized = unit if unit.endswith(".service") else f"{unit}.service"
            # Defensive guard: cobox.service's static unit description does not normally
            # appear in _unit_revisions, but if the daemon's own service unit is listed
            # under confirmed.revision during a one-way install, exclude only it because
            # cobox install stops and replaces it; refuse every other live unit.
            if (
                allow_confirmed_floor_bump
                and revision == confirmed.revision
                and normalized == daemon_service
            ):
                continue
            next_cmd = (
                f"{_one_way_install_command(candidate, repository)} after the unit finishes"
                if allow_confirmed_floor_bump
                else "cobox update after the unit finishes"
            )
            raise LiveReleaseConflict(
                f"release {candidate.revision[:7]} requires ledger reader {floor}, "
                f"but unit {unit} still uses release {revision[:7]} with schema {unit_schema}; "
                f"next: {next_cmd}"
            )
    return floor


class IncompatibleRelease(ValueError):
    pass


class LiveReleaseConflict(IncompatibleRelease):
    pass


def check_ledger_owner(database: Path, daemon_id: str) -> None:
    # The installer can be running newer code than the daemon it is switching.
    # Inspect the existing identity without requiring the candidate's schema.
    with closing(sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True)) as conn:
        recorded = conn.execute("SELECT daemon_id FROM daemon_identity WHERE id=1").fetchone()
    if recorded != (daemon_id,):
        raise ValueError(f"ledger {database} has no ownership stamp for daemon {daemon_id}")
