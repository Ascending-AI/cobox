"""Version of the cobox code visible to this process."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from importlib import metadata

RELEASE_RECORD = "release.json"


class RevisionUnavailable(ValueError):
    pass


def repository_source(repository: str) -> str:
    return f"https://github.com/{repository}"


def cli_prog(argv0: str | None = None) -> str:
    """Return the invoked CLI surface name (`cobox`)."""
    del argv0
    return "cobox"


def install_invocation() -> str:
    """Return the CLI prefix for bootstrap `next:` hints.

    Under ephemeral `uvx` execution (`.../archive-v*/...`), `cobox` is not yet
    installed on PATH, so reproduce the `uvx --isolated --from ... cobox`
    command from `direct_url.json` when it points to a Git VCS URL. Otherwise
    return `cli_prog()`.
    """
    if not any(part.startswith("archive-v") for part in Path(sys.prefix).parts):
        return cli_prog()
    from importlib import metadata

    try:
        try:
            dist = metadata.distribution("cobox")
        except metadata.PackageNotFoundError:
            dist = _distribution()
        direct_url = dist.read_text("direct_url.json")
    except Exception:
        return cli_prog()
    if not direct_url:
        return cli_prog()
    try:
        origin = json.loads(direct_url)
    except ValueError:
        return cli_prog()
    if not isinstance(origin, dict):
        return cli_prog()
    vcs = origin.get("vcs_info")
    url = origin.get("url")
    if not isinstance(vcs, dict) or vcs.get("vcs") != "git" or not isinstance(url, str) or not url:
        return cli_prog()
    ref = vcs.get("requested_revision") or vcs.get("commit_id")
    prefix = "" if url.startswith("git+") else "git+"
    spec = f"{prefix}{url}@{ref}" if isinstance(ref, str) and ref else f"{prefix}{url}"
    subdirectory = origin.get("subdirectory")
    if isinstance(subdirectory, str) and subdirectory:
        spec = f"{spec}#subdirectory={subdirectory}"
    if any(ch in spec for ch in ('"', "\\", "$", "`", "\n", "\r")):
        quoted = shlex.quote(spec)
    else:
        quoted = f'"{spec}"'
    return f"uvx --isolated --from {quoted} {cli_prog()}"


def _distribution() -> metadata.Distribution:
    """Resolve the installed distribution providing the `cobox` package."""
    # Imported here: reexec_release runs on every CLI start and needs none of it.
    from importlib import metadata

    for entry_point in metadata.entry_points(group="console_scripts", name="cobox"):
        if entry_point.value == "cobox.cli:entrypoint" and entry_point.dist is not None:
            return entry_point.dist
    pkgs = metadata.packages_distributions()
    names = pkgs.get("cobox") or ()
    if names:
        if "cobox" in names:
            return metadata.distribution("cobox")
        return metadata.distribution(names[0])
    return metadata.distribution("cobox")


def release_directory() -> Path | None:
    release = Path(sys.prefix).resolve().parent
    if release.parent.name == "releases" and (release / RELEASE_RECORD).is_file():
        return release
    return None


def installation_origin() -> dict[str, Any] | None:
    """Read installation provenance, refusing mutable editable sources."""
    if release := release_directory():
        return json.loads((release / RELEASE_RECORD).read_text())["origin"]
    direct_url = _distribution().read_text("direct_url.json")
    if not direct_url:
        return None
    origin = json.loads(direct_url)
    if origin.get("dir_info", {}).get("editable"):
        raise RevisionUnavailable("editable installation")
    return origin


def canonical_origin(origin: dict[str, Any] | None, repository: str | None) -> bool:
    if not repository or not origin:
        return False
    source = repository_source(repository)
    return bool(
        origin.get("url") in {source, f"{source}.git"}
        and not origin.get("subdirectory")
        and origin.get("vcs_info", {}).get("vcs") == "git"
    )


def git_revision(origin: dict[str, Any] | None) -> str:
    vcs = origin.get("vcs_info", {}) if origin is not None else {}
    revision = str(vcs.get("commit_id") or "")
    if vcs.get("vcs") != "git" or not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise RevisionUnavailable("installation has no pinned git revision")
    return revision


def package_version() -> str | None:
    """Return the installed cobox distribution version string, if available."""
    try:
        return _distribution().version or None
    except Exception:
        return None


def cli_version(prog: str | None = None) -> str:
    """Keep version reporting usable even when installation metadata is unreadable."""
    program = prog or cli_prog()
    try:
        package_version = _distribution().version or "unknown"
    except Exception:
        package_version = "unknown"
    try:
        revision = git_revision(installation_origin())
    except RevisionUnavailable as error:
        revision = f"unknown ({error})"
    except Exception:
        revision = "unknown (installation metadata unavailable)"
    return f"{program} {package_version} commit {revision}"


def package_source() -> Path:
    return Path(__file__).resolve().parent.parent


def code_version() -> str:
    package_dir = package_source()
    digest = hashlib.sha256()
    files = [(path.relative_to(package_dir).as_posix(), path) for path in package_dir.rglob("*.py")]
    defaults = package_dir / "defaults.toml"
    if defaults.is_file():
        files.append((defaults.name, defaults))
    kubectl = package_dir / "core/kubectl-bin/kubectl"
    if kubectl.is_file():
        files.append((kubectl.relative_to(package_dir).as_posix(), kubectl))
    migrations = package_dir / "migrations"
    files.extend(
        (path.relative_to(package_dir).as_posix(), path) for path in migrations.glob("*.sql")
    )
    compatibility = migrations / "compat.toml"
    if compatibility.is_file():
        files.append((compatibility.relative_to(package_dir).as_posix(), compatibility))
    for name, path in sorted(files):
        relative = name.encode()
        data = path.read_bytes()
        digest.update(len(relative).to_bytes(4, "big"))
        digest.update(relative)
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)
    return digest.hexdigest()


def reexec_release() -> None:
    """Pin the environment before importing the CLI or creating any workers."""
    python = Path(sys.executable)
    pointer = python.parent.parent.parent
    if pointer.name == "current" and pointer.is_symlink():
        # Resolve the environment path, never the Python symlink to the base interpreter.
        release = pointer.resolve()
        if (release / RELEASE_RECORD).is_file():
            executable = release / ".venv/bin" / python.name
            os.execv(executable, [str(executable), "-P", "-m", "cobox", *sys.argv[1:]])
