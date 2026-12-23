"""Store-agnostic CoW volume fixture drivers, capture, clone, drop, and scanning (ADR 0027)."""

from __future__ import annotations

import os
import re
import shlex
import shutil
import stat
import subprocess
from collections.abc import Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cobox.core import ownership, shell
from cobox.core.config import Config, Storage
from cobox.core.ownership import (
    BTRFS_SUPER_MAGIC,
    VOLUME_DATA_DIR_NAME,
    VOLUME_LOCK_NAME,
    VOLUME_MARKER_NAME,
    XFS_SUPER_MAGIC,
    ZFS_SUPER_MAGIC,
    NotOwned,
    btrfs_mount_has_user_subvol_rm_allowed,
    check_volume,
    filesystem_type,
    lock_identity,
    read_volume_stamp,
    require_not_overlayfs,
    stamp_volume,
    volume_wrapper_symlink_error,
)
from cobox.core.refusals import Refusal

VOLUME_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")
VOLUME_COMMAND_TIMEOUT_SECONDS = 600
ZFS_OWNER_PROPERTY = "cobox:owner"
DOCKER_CLEANUP_SCRIPT = "rm -rf -- /target/* /target/.[!.]* /target/..?*"
_MAX_CLEANUP_IMAGE_CANDIDATES = 5
_TRUSTED_CLEANUP_IMAGE_RANK: dict[str, int] = {
    "busybox": 0,
    "docker.io/library/busybox": 0,
    "alpine": 1,
    "docker.io/library/alpine": 1,
    "debian": 2,
    "docker.io/library/debian": 2,
    "ubuntu": 3,
    "docker.io/library/ubuntu": 3,
}


class VolumeError(Refusal, RuntimeError):
    """Actionable failure in CoW volume storage operations."""


@dataclass(frozen=True, slots=True)
class DriverSelection:
    driver: str
    filesystem: str
    filesystem_magic: int
    cow: bool
    immutability: str
    warning: str | None = None


def validate_volume_name(name: str) -> str:
    if not isinstance(name, str) or not VOLUME_NAME_RE.fullmatch(name):
        raise ValueError(f"invalid volume name {name!r}: must match ^[a-z0-9][a-z0-9_-]{{0,62}}$")
    return name


def volume_env_name(name: str, *, prefix: str = "COBOX") -> str:
    validate_volume_name(name)
    return f"{prefix}_VOLUME_" + name.replace("-", "_").upper()


def volume_env_vars(volumes: Mapping[str, Any]) -> dict[str, str]:
    """Build `COBOX_VOLUME_<UPPER_NAME>` mappings."""
    env: dict[str, str] = {}
    for name, value in sorted(volumes.items()):
        cobox_key = volume_env_name(name, prefix="COBOX")
        if cobox_key in env:
            raise ValueError(f"volume {name!r} collides on environment variable {cobox_key}")
        if isinstance(value, Mapping):
            data_path = value.get("data_path")
            if not isinstance(data_path, str) or not data_path:
                raise ValueError(f"volume {name!r} record is missing data_path")
            env[cobox_key] = data_path
        else:
            env[cobox_key] = str(value)
    return env


def _safe_id(value: str, label: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or value in {".", ".."}
        or "/" in value
        or "\\" in value
        or "\x00" in value
    ):
        raise ValueError(f"invalid {label} identifier: {value!r}")
    return value


def fixture_volume_wrapper(cow_root: Path, fixture_id: str, volume_name: str) -> Path:
    root = Path(cow_root)
    return root / "fixtures" / _safe_id(fixture_id, "fixture") / validate_volume_name(volume_name)


def deployment_volume_wrapper(cow_root: Path, deployment_uid: str, volume_name: str) -> Path:
    root = Path(cow_root)
    return (
        root
        / "deployments"
        / _safe_id(deployment_uid, "deployment")
        / validate_volume_name(volume_name)
    )


def dir_stats(path: Path) -> tuple[int, int]:
    """Return `(size_bytes, file_count)` for a directory tree without following symlinks."""
    path = Path(path)
    if not path.exists():
        return 0, 0
    total_bytes = 0
    file_count = 0
    for root, dirs, files in os.walk(path, followlinks=False):
        root_path = Path(root)
        for name in files:
            entry = root_path / name
            try:
                st = os.lstat(entry)
            except OSError:
                continue
            file_count += 1
            if stat.S_ISREG(st.st_mode):
                total_bytes += st.st_size
        # Also count symlinked directories without traversing them.
        for name in dirs:
            entry = root_path / name
            try:
                st = os.lstat(entry)
            except OSError:
                continue
            if stat.S_ISLNK(st.st_mode):
                file_count += 1
    return total_bytes, file_count


def _chmod_tree_readonly(path: Path) -> None:
    """Remove write bits from all files and directories under `path` without following symlinks."""
    path = Path(path)
    if not path.exists() or path.is_symlink():
        return
    for root, dirs, files in os.walk(path, topdown=False, followlinks=False):
        root_path = Path(root)
        for name in (*files, *dirs):
            entry = root_path / name
            try:
                st = os.lstat(entry)
            except OSError:
                continue
            if stat.S_ISLNK(st.st_mode):
                continue
            os.chmod(entry, stat.S_IMODE(st.st_mode) & ~0o222)
    st = os.lstat(path)
    if not stat.S_ISLNK(st.st_mode):
        os.chmod(path, stat.S_IMODE(st.st_mode) & ~0o222)


def _chmod_tree_writable(path: Path) -> None:
    """Restore owner write bits top-down under `path` without following symlinks."""
    path = Path(path)
    if not path.exists() or path.is_symlink():
        return
    st = os.lstat(path)
    if stat.S_ISDIR(st.st_mode):
        os.chmod(path, stat.S_IMODE(st.st_mode) | 0o700)
    for root, dirs, files in os.walk(path, topdown=True, followlinks=False):
        root_path = Path(root)
        for name in dirs:
            entry = root_path / name
            try:
                st = os.lstat(entry)
            except OSError:
                continue
            if stat.S_ISLNK(st.st_mode):
                continue
            os.chmod(entry, stat.S_IMODE(st.st_mode) | 0o700)
        for name in files:
            entry = root_path / name
            try:
                st = os.lstat(entry)
            except OSError:
                continue
            if stat.S_ISLNK(st.st_mode):
                continue
            os.chmod(entry, stat.S_IMODE(st.st_mode) | 0o200)


def _chmod_dirs_writable_for_remove(path: Path) -> None:
    """Restore owner rwx on directories only before `shutil.rmtree`, ignoring `chmod` errors.

    On POSIX, unlinking a regular file depends only on write/execute permission on its parent
    directory, whereas calling `chmod` on a container-created foreign-UID file fails with EPERM.
    """
    path = Path(path)
    if not path.exists() or path.is_symlink():
        return
    try:
        st = os.lstat(path)
        if stat.S_ISDIR(st.st_mode):
            os.chmod(path, stat.S_IMODE(st.st_mode) | 0o700)
    except OSError:
        pass
    for root, dirs, _files in os.walk(path, topdown=True, followlinks=False):
        root_path = Path(root)
        for name in dirs:
            entry = root_path / name
            try:
                st = os.lstat(entry)
                if stat.S_ISLNK(st.st_mode):
                    continue
                os.chmod(entry, stat.S_IMODE(st.st_mode) | 0o700)
            except OSError:
                continue


def _docker_cleanup_hint(data_dir: Path, image: str = "busybox:latest") -> str:
    """Build an exact, hardened `docker run --rm --pull=never` command to empty `data/`."""
    quoted_mount = shlex.quote(f"{data_dir}:/target:rw")
    return (
        "docker run --rm --pull=never --network none --user 0:0 --cap-drop ALL "
        "--cap-add DAC_OVERRIDE --cap-add FOWNER "
        "--security-opt no-new-privileges --entrypoint sh "
        f"-v {quoted_mount} {shlex.quote(image)} "
        f"-c {shlex.quote(DOCKER_CLEANUP_SCRIPT)}"
    )


def _trusted_cleanup_image_rank(ref: str) -> int | None:
    """Return preference rank for allowlisted official base images, or None for all others."""
    repo, sep, tag = ref.rpartition(":")
    if not sep or not repo or not tag or tag == "<none>":
        return None
    return _TRUSTED_CLEANUP_IMAGE_RANK.get(repo.lower())


def _select_local_cleanup_images(storage: Storage) -> tuple[list[str], str | None]:
    """Select an already-local cleanup image without ever triggering a network pull.

    Uses only `[storage].cleanup_image` when explicitly configured; otherwise restricts automatic
    fallback strictly to locally cached allowlisted official base images (`busybox`, `alpine`,
    `debian`, `ubuntu`, and their canonical `docker.io/library/` equivalents).
    """
    if storage.cleanup_image:
        try:
            result = shell.run(["docker", "image", "inspect", storage.cleanup_image], timeout=30)
        except (OSError, subprocess.SubprocessError) as error:
            return [], f"docker image inspect {storage.cleanup_image!r} failed: {error}"
        if result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip() or f"exited {result.returncode}"
            lower = detail.lower()
            if any(phrase in lower for phrase in ("no such image", "no such object", "not found")):
                return (
                    [],
                    f"configured storage.cleanup_image {storage.cleanup_image!r} is not "
                    "available locally",
                )
            return [], f"docker image inspect {storage.cleanup_image!r} failed: {detail}"
        return [storage.cleanup_image], None

    try:
        result = shell.run(
            ["docker", "image", "ls", "--format", "{{.Repository}}:{{.Tag}}"],
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as error:
        return [], f"docker image ls failed: {error}"
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip() or f"exited {result.returncode}"
        return [], f"docker image ls failed: {detail}"

    seen: set[str] = set()
    ranked_images: list[tuple[int, str]] = []
    for raw_line in result.stdout.splitlines():
        ref = raw_line.strip()
        if (
            not ref
            or "<none>" in ref
            or ref.startswith("-")
            or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in ref)
            or ref in seen
        ):
            continue
        rank = _trusted_cleanup_image_rank(ref)
        if rank is None:
            continue
        seen.add(ref)
        ranked_images.append((rank, ref))
    if not ranked_images:
        return (
            [],
            "no trusted local Docker cleanup image (busybox, alpine, debian, or ubuntu) is "
            "cached; pull a trusted image or set [storage].cleanup_image in config.toml",
        )
    ranked_images.sort(key=lambda item: item[0])
    return [ref for _, ref in ranked_images[:_MAX_CLEANUP_IMAGE_CANDIDATES]], None


def _is_missing_shell_error(returncode: int, detail: str) -> bool:
    lower = detail.lower()
    return returncode in {126, 127} or any(
        phrase in lower
        for phrase in (
            "executable file not found",
            "no such file or directory",
            "not found in $path",
            "starting container process caused",
            "failed to create task for container",
        )
    )


def _docker_cleanup_volume_data_dir(
    config: Config,
    wrapper_dir: Path,
    data_dir: Path,
    *,
    cow_root: Path,
    deployment=None,
    fixture_id: str | None = None,
    volume: str | None = None,
    ledger=None,
    perm_error: PermissionError,
) -> None:
    """Stamp-verified, hardened Docker-assisted cleanup for foreign-UID subtrees inside `data/`.

    Re-verifies `cobox-owner.json` and symlink safety immediately before invoking Docker
    (ADR 0008), bind-mounts ONLY `<wrapper>/data` as `/target:rw`, never invokes `sudo`, and
    never triggers an implicit network pull.
    """
    recheck = check_volume(
        config,
        wrapper_dir,
        "drop",
        deployment=deployment,
        fixture_id=fixture_id,
        volume=volume,
        cow_root=cow_root,
        ledger=ledger,
    )
    if recheck.missing or not data_dir.exists():
        return
    if symlink_error := volume_wrapper_symlink_error(wrapper_dir, cow_root=cow_root):
        raise NotOwned(f"refusing to drop volume {wrapper_dir}: {symlink_error}")
    if data_dir.is_symlink() or not data_dir.is_dir():
        raise NotOwned(
            f"refusing to drop volume {wrapper_dir}: data path {data_dir} is not a directory"
        )
    resolved_wrapper = wrapper_dir.resolve()
    resolved_data = data_dir.resolve()
    if resolved_data != resolved_wrapper / VOLUME_DATA_DIR_NAME:
        raise NotOwned(
            f"refusing to drop volume {wrapper_dir}: data path {data_dir} resolves outside "
            f"{resolved_wrapper}"
        )

    hint_image = config.storage.cleanup_image or "busybox:latest"
    hint = _docker_cleanup_hint(resolved_data, hint_image)
    if any(ch in str(resolved_data) for ch in (":", "\n", "\r", "\x00")):
        reason = (
            f"could not remove volume data {data_dir}: {perm_error} "
            "(volume data path contains characters unsafe for Docker -v bind mount)"
        )
        raise VolumeError(
            reason,
            hint,
            message=f"{reason}; next: inspect {data_dir} and retry",
        ) from perm_error

    if not shutil.which("docker"):
        reason = (
            f"could not remove volume data {data_dir}: {perm_error} "
            "(docker CLI not found on PATH for foreign-UID cleanup)"
        )
        raise VolumeError(
            reason,
            hint,
            message=f"{reason}; next: {hint}",
        ) from perm_error

    candidates, selection_error = _select_local_cleanup_images(config.storage)
    if not candidates:
        detail = selection_error or "no trusted local Docker cleanup image available"
        reason = f"could not remove volume data {data_dir}: {perm_error} ({detail})"
        next_cmd = f"docker pull {shlex.quote(hint_image)} && {hint}"
        raise VolumeError(
            reason,
            next_cmd,
            message=f"{reason}; next: {next_cmd}",
        ) from perm_error

    last_detail = "docker cleanup helper failed"
    cleaned = False
    for image in candidates:
        recheck = check_volume(
            config,
            wrapper_dir,
            "drop",
            deployment=deployment,
            fixture_id=fixture_id,
            volume=volume,
            cow_root=cow_root,
            ledger=ledger,
        )
        if recheck.missing or not data_dir.exists():
            return
        if symlink_error := volume_wrapper_symlink_error(wrapper_dir, cow_root=cow_root):
            raise NotOwned(f"refusing to drop volume {wrapper_dir}: {symlink_error}")
        argv = [
            "docker",
            "run",
            "--rm",
            "--pull=never",
            "--network",
            "none",
            "--user",
            "0:0",
            "--cap-drop",
            "ALL",
            "--cap-add",
            "DAC_OVERRIDE",
            "--cap-add",
            "FOWNER",
            "--security-opt",
            "no-new-privileges",
            "--entrypoint",
            "sh",
            "-v",
            f"{resolved_data}:/target:rw",
            image,
            "-c",
            DOCKER_CLEANUP_SCRIPT,
        ]
        try:
            result = shell.run(argv, timeout=VOLUME_COMMAND_TIMEOUT_SECONDS)
        except (OSError, subprocess.SubprocessError) as error:
            last_detail = str(error)
            break
        if result.returncode == 0:
            cleaned = True
            break
        detail = result.stderr.strip() or result.stdout.strip() or f"exited {result.returncode}"
        last_detail = f"image {image}: {detail}"
        if _is_missing_shell_error(result.returncode, detail):
            continue
        break

    if not cleaned:
        reason = (
            f"could not remove volume data {data_dir}: {perm_error} "
            f"(Docker-assisted cleanup failed: {last_detail})"
        )
        raise VolumeError(
            reason,
            hint,
            message=f"{reason}; next: {hint}",
        ) from perm_error

    # Remove the now-empty `data/` directory as the unprivileged cobox user.
    # Try direct `rmdir()` first: an empty foreign-UID 0700 directory (e.g. postgres:999)
    # inside our owned wrapper directory unlinks via rmdir() even when scandir() returns EACCES.
    try:
        data_dir.rmdir()
        return
    except FileNotFoundError:
        return
    except OSError:
        pass
    _chmod_dirs_writable_for_remove(data_dir)
    try:
        shutil.rmtree(data_dir)
    except OSError as error:
        reason = f"could not remove volume data {data_dir} after Docker-assisted cleanup: {error}"
        raise VolumeError(
            reason,
            hint,
            message=f"{reason}; next: {hint}",
        ) from error


def _remove_volume_data_dir(
    data_dir: Path,
    *,
    config: Config | None = None,
    wrapper_dir: Path | None = None,
    cow_root: Path | None = None,
    deployment=None,
    fixture_id: str | None = None,
    volume: str | None = None,
    ledger=None,
) -> None:
    """Remove a volume's `data/` tree cleanly, falling back to hardened Docker cleanup on EACCES."""
    _chmod_dirs_writable_for_remove(data_dir)
    try:
        shutil.rmtree(data_dir)
    except PermissionError as error:
        if config is not None and wrapper_dir is not None and cow_root is not None:
            _docker_cleanup_volume_data_dir(
                config,
                wrapper_dir,
                data_dir,
                cow_root=cow_root,
                deployment=deployment,
                fixture_id=fixture_id,
                volume=volume,
                ledger=ledger,
                perm_error=error,
            )
            return
        hint = _docker_cleanup_hint(data_dir)
        reason = f"could not remove volume data {data_dir}: {error}"
        raise VolumeError(
            reason,
            hint,
            message=f"{reason}; next: {hint}",
        ) from error
    except OSError as error:
        raise VolumeError(
            f"could not remove volume data {data_dir}: {error}; next: inspect {data_dir} and retry"
        ) from error


def probe_xfs_reflink(cow_root: Path, *, create_dir: bool = False) -> tuple[bool, str | None]:
    """Probe FICLONE support via `cp --reflink=always` on a tiny temp file in `cow_root`."""
    probe_dir = Path(cow_root)
    if create_dir:
        probe_dir.mkdir(parents=True, exist_ok=True)
    else:
        while not probe_dir.exists():
            parent = probe_dir.parent
            if parent == probe_dir:
                break
            probe_dir = parent
    if not probe_dir.is_dir():
        return False, f"directory does not exist: {probe_dir}"
    src = probe_dir / f".cobox-reflink-probe-{os.getpid()}.src"
    dst = probe_dir / f".cobox-reflink-probe-{os.getpid()}.dst"
    try:
        src.write_bytes(b"cobox-reflink-probe\n")
        result = shell.run(["cp", "--reflink=always", str(src), str(dst)], timeout=15)
        if result.returncode == 0:
            return True, None
        detail = result.stderr.strip() or result.stdout.strip() or "cp --reflink=always failed"
        return False, detail
    except (OSError, subprocess.SubprocessError) as error:
        return False, str(error)
    finally:
        with suppress(OSError):
            src.unlink(missing_ok=True)
        with suppress(OSError):
            dst.unlink(missing_ok=True)


def probe_zfs_dataset(dataset: str) -> tuple[bool, str | None]:
    """Check that a pre-delegated ZFS dataset is reachable and mounted without using sudo."""
    if not shutil.which("zfs"):
        return False, "zfs command not found on PATH"
    try:
        result = shell.run(["zfs", "list", "-H", "-o", "name,mountpoint", dataset], timeout=15)
    except (OSError, subprocess.SubprocessError) as error:
        return False, str(error)
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip() or "zfs list failed"
        return False, detail
    line = result.stdout.strip().splitlines()[0] if result.stdout.strip() else ""
    parts = line.split("\t")
    if len(parts) < 2 or parts[1] in {"", "none", "-", "legacy"}:
        return False, f"ZFS dataset {dataset!r} has no usable mountpoint"
    mountpoint = Path(parts[1])
    if not mountpoint.is_dir() or not os.access(mountpoint, os.R_OK | os.X_OK):
        return False, f"ZFS dataset {dataset!r} mountpoint {mountpoint} is not accessible"
    return True, None


def _require_btrfs_ready(
    cow_root: Path, *, mountinfo_path: Path = Path("/proc/self/mountinfo")
) -> None:
    if not shutil.which("btrfs"):
        reason = "btrfs CLI not found on PATH"
        raise VolumeError(
            reason,
            "install btrfs-progs",
            message=f"{reason}; next: install btrfs-progs or set [storage].driver in config.toml",
        )
    has_opt, mount_point = btrfs_mount_has_user_subvol_rm_allowed(
        cow_root, mountinfo_path=mountinfo_path
    )
    if not has_opt:
        target = mount_point or str(cow_root)
        remount = f"sudo mount -o remount,user_subvol_rm_allowed {target}"
        reason = (
            f"Btrfs mount at {target} for {cow_root} is missing the user_subvol_rm_allowed "
            "mount option required for unprivileged subvolume deletion"
        )
        raise VolumeError(
            reason,
            remount,
            message=f"{reason}; next: {remount} (or run `cobox init --cow-image`)",
        )


def detect_driver(
    cow_root: Path,
    storage: Storage,
    *,
    create_root: bool = False,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> DriverSelection:
    """Resolve the active volume storage driver for `cow_root`, enforcing ADR 0027 rules."""
    cow_root = Path(cow_root)
    require_not_overlayfs(cow_root)
    magic, fs_name = filesystem_type(cow_root)

    if storage.driver == "btrfs":
        if magic != BTRFS_SUPER_MAGIC:
            reason = (
                f"storage.driver = 'btrfs' requires a Btrfs filesystem, but {cow_root} is on "
                f"{fs_name}"
            )
            raise VolumeError(
                reason,
                "cobox init --cow-image",
                message=(
                    f"{reason}; next: run `cobox init --cow-image` or set "
                    '[storage].driver = "auto" in config.toml'
                ),
            )
        _require_btrfs_ready(cow_root, mountinfo_path=mountinfo_path)
        return DriverSelection("btrfs", fs_name, magic, cow=True, immutability="kernel-ro")

    if storage.driver == "xfs-reflink":
        if magic != XFS_SUPER_MAGIC:
            reason = (
                f"storage.driver = 'xfs-reflink' requires an XFS filesystem, but {cow_root} is on "
                f"{fs_name}"
            )
            raise VolumeError(
                reason,
                "cobox init --cow-image",
                message=(
                    f"{reason}; next: run `cobox init --cow-image` or set "
                    '[storage].driver = "auto" in config.toml'
                ),
            )
        ok, detail = probe_xfs_reflink(cow_root, create_dir=create_root)
        if not ok:
            reason = f"XFS filesystem at {cow_root} does not support FICLONE reflinks: {detail}"
            raise VolumeError(
                reason,
                "cobox init --cow-image",
                message=(
                    f"{reason}; next: recreate XFS with `mkfs.xfs -m reflink=1` or run "
                    "`cobox init --cow-image`"
                ),
            )
        return DriverSelection("xfs-reflink", fs_name, magic, cow=True, immutability="posix-ro")

    if storage.driver == "zfs":
        if not storage.zfs_dataset:
            reason = "storage.driver = 'zfs' requires storage.zfs_dataset"
            raise VolumeError(
                reason,
                'set [storage].zfs_dataset = "pool/dataset" in config.toml',
                message=(
                    f'{reason}; next: set [storage].zfs_dataset = "pool/dataset" in config.toml'
                ),
            )
        ok, detail = probe_zfs_dataset(storage.zfs_dataset)
        if not ok:
            reason = f"ZFS dataset {storage.zfs_dataset!r} is unavailable: {detail}"
            raise VolumeError(
                reason,
                "cobox init --cow-image",
                message=(
                    f"{reason}; next: delegate and mount {storage.zfs_dataset} for this user "
                    "(cobox never calls sudo) or run `cobox init --cow-image`"
                ),
            )
        return DriverSelection("zfs", fs_name, magic, cow=True, immutability="kernel-ro")

    if storage.driver == "copy":
        if storage.fallback == "refuse":
            reason = "storage.driver = 'copy' conflicts with storage.fallback = 'refuse'"
            raise VolumeError(
                reason,
                "cobox init --cow-image",
                message=(
                    f"{reason}; next: run `cobox init --cow-image` or set "
                    '[storage].fallback = "warn" in config.toml'
                ),
            )
        warning = (
            f"volume storage at {cow_root} uses non-CoW copy backend (not CoW; "
            f"fallback={storage.fallback}); run `cobox init --cow-image` for Btrfs CoW"
        )
        return DriverSelection(
            "copy", fs_name, magic, cow=False, immutability="posix-ro", warning=warning
        )

    # driver == "auto"
    if magic == BTRFS_SUPER_MAGIC:
        _require_btrfs_ready(cow_root, mountinfo_path=mountinfo_path)
        return DriverSelection("btrfs", fs_name, magic, cow=True, immutability="kernel-ro")

    if magic == XFS_SUPER_MAGIC:
        ok, _ = probe_xfs_reflink(cow_root, create_dir=create_root)
        if ok:
            return DriverSelection("xfs-reflink", fs_name, magic, cow=True, immutability="posix-ro")

    if storage.fallback == "refuse":
        hint = (
            'set [storage].driver = "zfs" and [storage].zfs_dataset'
            if magic == ZFS_SUPER_MAGIC
            else "cobox init --cow-image"
        )
        reason = (
            f"cow_root {cow_root} is on {fs_name} (no auto-detected CoW driver) and "
            "storage.fallback = 'refuse'"
        )
        raise VolumeError(
            reason,
            hint,
            message=f"{reason}; next: run `{hint}`",
        )

    extra = (
        ' (ZFS requires explicit driver = "zfs" and zfs_dataset)'
        if magic == ZFS_SUPER_MAGIC
        else ""
    )
    warning = (
        f"cow_root {cow_root} is on non-CoW {fs_name}{extra}; using copy backend "
        f"(not CoW, cap {storage.copy_cap_bytes} bytes, fallback={storage.fallback}); "
        "run `cobox init --cow-image` for Btrfs CoW"
    )
    return DriverSelection(
        "copy", fs_name, magic, cow=False, immutability="posix-ro", warning=warning
    )


def _enforce_copy_cap(size_bytes: int, storage: Storage, label: str) -> None:
    if storage.fallback == "refuse":
        reason = f"non-CoW copy for {label} is refused because storage.fallback = 'refuse'"
        raise VolumeError(
            reason,
            "cobox init --cow-image",
            message=f"{reason}; next: run `cobox init --cow-image` for Btrfs CoW",
        )
    if storage.fallback == "warn" and size_bytes > storage.copy_cap_bytes:
        reason = (
            f"refusing non-CoW copy for {label}: {size_bytes} bytes exceeds "
            f"storage.copy_cap_bytes ({storage.copy_cap_bytes} bytes)"
        )
        raise VolumeError(
            reason,
            "cobox init --cow-image",
            message=(
                f"{reason}; next: run `cobox init --cow-image` for Btrfs CoW or set "
                '[storage].fallback = "allow" in config.toml'
            ),
        )


def _run_volume_cmd(argv: list[str], *, label: str) -> str:
    try:
        result = shell.run(argv, timeout=VOLUME_COMMAND_TIMEOUT_SECONDS)
    except (OSError, subprocess.SubprocessError) as error:
        raise VolumeError(f"{label} failed: {error}") from error
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip() or f"exited {result.returncode}"
        raise VolumeError(f"{label} failed: {detail}")
    return result.stdout.strip()


def _zfs_owner_value(daemon: str, owner_id: str) -> str:
    return f"{daemon}:{owner_id}"


def _zfs_base_dataset(storage: Storage, fallback_dataset: str | None = None) -> str:
    if storage.zfs_dataset:
        return storage.zfs_dataset
    if fallback_dataset:
        for marker in ("/deployments/", "/fixtures/"):
            if marker in fallback_dataset:
                return fallback_dataset.split(marker, 1)[0]
    raise VolumeError(
        "storage.zfs_dataset is not configured for ZFS volume operation",
        'set [storage].zfs_dataset = "pool/dataset" in config.toml',
    )


def _zfs_deployment_dataset(
    storage: Storage,
    deployment_uid: str,
    volume_name: str,
    *,
    fallback_dataset: str | None = None,
) -> str:
    base = _zfs_base_dataset(storage, fallback_dataset=fallback_dataset)
    return f"{base}/deployments/{deployment_uid}/{volume_name}"


def _zfs_fixture_dataset(
    storage: Storage,
    fixture_id: str,
    volume_name: str,
    *,
    fallback_dataset: str | None = None,
) -> str:
    base = _zfs_base_dataset(storage, fallback_dataset=fallback_dataset)
    return f"{base}/fixtures/{fixture_id}/{volume_name}"


def _zfs_fixture_snapshot(fixture_dataset: str, fixture_id: str) -> str:
    return f"{fixture_dataset}@fixture-{fixture_id}"


def _verify_zfs_owner(
    dataset_or_snapshot: str, expected_owner: str, *, verb: str, allow_missing: bool = False
) -> bool:
    """Verify the ZFS user property `cobox:owner` on the dataset before acting.

    Returns True when the dataset exists and matches `expected_owner`, False when
    `allow_missing` is True and the dataset no longer exists, and raises `NotOwned` on any
    ownership mismatch.
    """
    dataset = dataset_or_snapshot.split("@", 1)[0]
    try:
        result = shell.run(
            ["zfs", "get", "-H", "-o", "value", ZFS_OWNER_PROPERTY, dataset],
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise VolumeError(f"zfs get {ZFS_OWNER_PROPERTY} {dataset} failed: {error}") from error
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip() or f"exited {result.returncode}"
        if allow_missing and "does not exist" in detail.lower():
            return False
        raise VolumeError(f"zfs get {ZFS_OWNER_PROPERTY} {dataset} failed: {detail}")
    actual = result.stdout.strip()
    if actual != expected_owner:
        raise NotOwned(
            f"refusing {verb} on ZFS dataset {dataset}: {ZFS_OWNER_PROPERTY} is {actual!r}, "
            f"expected {expected_owner!r}"
        )
    return True


def _cleanup_empty_wrapper(wrapper: Path, *, cow_root: Path) -> None:
    if volume_wrapper_symlink_error(wrapper, cow_root=cow_root):
        return
    with suppress(OSError):
        (wrapper / VOLUME_LOCK_NAME).unlink(missing_ok=True)
    with suppress(OSError):
        (wrapper / VOLUME_MARKER_NAME).unlink(missing_ok=True)
    with suppress(OSError):
        wrapper.rmdir()
    with suppress(OSError):
        wrapper.parent.rmdir()


def create_deployment_volume(
    config: Config,
    ledger,
    deployment,
    volume_name: str,
    *,
    mount_path: str | None = None,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> dict[str, Any]:
    """Create an empty, stamp-first writable deployment volume under `config.cow_root`."""
    validate_volume_name(volume_name)
    cow_root = config.cow_root
    selection = detect_driver(
        cow_root, config.storage, create_root=True, mountinfo_path=mountinfo_path
    )
    wrapper = deployment_volume_wrapper(cow_root, deployment.uid, volume_name)
    data_dir = wrapper / VOLUME_DATA_DIR_NAME
    intent_id = ledger.record_volume_intent(
        kind="deployment",
        owner_id=deployment.uid,
        instance=deployment.instance,
        volume_name=volume_name,
        cow_root=cow_root.resolve(),
        driver=selection.driver,
        wrapper_path=wrapper,
    )
    zfs_dataset: str | None = None
    try:
        stamp_volume(
            config,
            wrapper,
            kind="deployment",
            volume=volume_name,
            cow_root=cow_root,
            driver=selection.driver,
            deployment=deployment,
            ledger=ledger,
        )
        if data_dir.exists() or data_dir.is_symlink():
            raise VolumeError(f"volume data directory already exists: {data_dir}")
        if selection.driver == "btrfs":
            _run_volume_cmd(
                ["btrfs", "subvolume", "create", str(data_dir)],
                label=f"btrfs subvolume create {volume_name}",
            )
        elif selection.driver == "zfs":
            daemon = lock_identity(config, ledger.database if ledger else None)
            owner_tag = _zfs_owner_value(daemon, deployment.uid)
            zfs_dataset = _zfs_deployment_dataset(config.storage, deployment.uid, volume_name)
            _run_volume_cmd(
                [
                    "zfs",
                    "create",
                    "-p",
                    "-o",
                    f"mountpoint={data_dir}",
                    "-o",
                    f"{ZFS_OWNER_PROPERTY}={owner_tag}",
                    zfs_dataset,
                ],
                label=f"zfs create {zfs_dataset}",
            )
            if not data_dir.is_dir():
                raise VolumeError(
                    f"ZFS dataset {zfs_dataset} was created but mountpoint {data_dir} is not "
                    "accessible; ensure host ZFS mount delegation is configured"
                )
        else:
            data_dir.mkdir(mode=0o755, exist_ok=False)
        record = ledger.record_deployment_volume(
            deployment_instance=deployment.instance,
            deployment_uid=deployment.uid,
            volume_name=volume_name,
            mount_path=mount_path,
            cow_root=str(cow_root.resolve()),
            driver=selection.driver,
            path=str(wrapper),
            data_path=str(data_dir),
            size_bytes=0,
            file_count=0,
            source_fixture_id=None,
            backend=selection.driver,
            warning=selection.warning,
            zfs_dataset=zfs_dataset,
        )
        ledger.clear_volume_intent(intent_id)
        return record
    except BaseException:
        with suppress(Exception):
            if wrapper.exists():
                drop_volume(
                    config,
                    wrapper,
                    driver=selection.driver,
                    cow_root=cow_root,
                    deployment=deployment,
                    volume=volume_name,
                    zfs_dataset=zfs_dataset,
                    ledger=ledger,
                    mountinfo_path=mountinfo_path,
                )
            ledger.clear_volume_intent(intent_id)
        raise


def capture_fixture_volume(
    config: Config,
    ledger,
    fixture_id: str,
    deployment,
    volume_name: str,
    source_volume: Mapping[str, Any],
    *,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> dict[str, Any]:
    """Capture an immutable fixture volume snapshot from a frozen, cleanly stopped deployment."""
    validate_volume_name(volume_name)
    source_cow_root = Path(source_volume["cow_root"])
    driver = str(source_volume["driver"])
    source_wrapper = Path(source_volume["path"])
    source_data = Path(source_volume["data_path"])

    require_not_overlayfs(source_cow_root)
    require_not_overlayfs(source_wrapper)
    source_stamp = check_volume(
        config,
        source_wrapper,
        "capture",
        deployment=deployment,
        volume=volume_name,
        cow_root=source_cow_root,
        ledger=ledger,
    )
    if not source_data.is_dir() or source_data.is_symlink():
        raise VolumeError(f"source volume data directory missing or invalid: {source_data}")

    if driver == "btrfs":
        _require_btrfs_ready(source_cow_root, mountinfo_path=mountinfo_path)
        immutability = "kernel-ro"
        warning = None
    elif driver == "xfs-reflink":
        immutability = "posix-ro"
        warning = None
    elif driver == "zfs":
        immutability = "kernel-ro"
        warning = None
    elif driver == "copy":
        size_est, _ = dir_stats(source_data)
        _enforce_copy_cap(size_est, config.storage, f"fixture volume {fixture_id}/{volume_name}")
        immutability = "posix-ro"
        warning = (
            f"fixture volume {volume_name!r} captured with non-CoW copy backend (not CoW); "
            "run `cobox init --cow-image` for Btrfs CoW"
        )
    else:
        raise VolumeError(f"unsupported recorded volume driver {driver!r}")

    target_wrapper = fixture_volume_wrapper(source_cow_root, fixture_id, volume_name)
    target_data = target_wrapper / VOLUME_DATA_DIR_NAME
    intent_id = ledger.record_volume_intent(
        kind="fixture",
        owner_id=fixture_id,
        instance=deployment.instance,
        volume_name=volume_name,
        cow_root=source_cow_root.resolve(),
        driver=driver,
        wrapper_path=target_wrapper,
    )
    zfs_snapshot: str | None = None
    zfs_temp_snapshot: str | None = None
    zfs_fixture_dataset: str | None = None
    zfs_promoted = False
    try:
        stamp_volume(
            config,
            target_wrapper,
            kind="fixture",
            volume=volume_name,
            cow_root=source_cow_root,
            driver=driver,
            fixture_id=fixture_id,
            ledger=ledger,
        )
        if target_data.exists() or target_data.is_symlink():
            raise VolumeError(f"fixture volume data already exists: {target_data}")
        if driver == "btrfs":
            _run_volume_cmd(
                ["btrfs", "subvolume", "snapshot", "-r", str(source_data), str(target_data)],
                label=f"btrfs subvolume snapshot -r {volume_name}",
            )
        elif driver == "xfs-reflink":
            _run_volume_cmd(
                ["cp", "-a", "--reflink=always", str(source_data), str(target_data)],
                label=f"cp --reflink=always {volume_name}",
            )
            _chmod_tree_readonly(target_data)
        elif driver == "zfs":
            source_dataset = source_volume.get("zfs_dataset")
            if not source_dataset:
                raise VolumeError(f"source ZFS volume {volume_name!r} has no recorded zfs_dataset")
            source_daemon = source_stamp.daemon or lock_identity(
                config, ledger.database if ledger else None
            )
            _verify_zfs_owner(
                source_dataset,
                _zfs_owner_value(source_daemon, deployment.uid),
                verb="capture",
            )
            daemon = lock_identity(config, ledger.database if ledger else None)
            fixture_owner_tag = _zfs_owner_value(daemon, fixture_id)
            zfs_fixture_dataset = _zfs_fixture_dataset(
                config.storage,
                fixture_id,
                volume_name,
                fallback_dataset=source_dataset,
            )
            zfs_temp_snapshot = f"{source_dataset}@cobox-capture-{fixture_id}"
            _run_volume_cmd(
                ["zfs", "snapshot", zfs_temp_snapshot],
                label=f"zfs snapshot {zfs_temp_snapshot}",
            )
            # Clone into the fixture's own dataset and promote it so the build deployment's
            # dataset becomes an independent child clone that can be destroyed freely.
            _run_volume_cmd(
                [
                    "zfs",
                    "clone",
                    "-p",
                    "-o",
                    "mountpoint=none",
                    "-o",
                    f"{ZFS_OWNER_PROPERTY}={fixture_owner_tag}",
                    zfs_temp_snapshot,
                    zfs_fixture_dataset,
                ],
                label=f"zfs clone {zfs_temp_snapshot}",
            )
            _run_volume_cmd(
                ["zfs", "promote", zfs_fixture_dataset],
                label=f"zfs promote {zfs_fixture_dataset}",
            )
            zfs_promoted = True
            _run_volume_cmd(
                [
                    "zfs",
                    "set",
                    f"{ZFS_OWNER_PROPERTY}={fixture_owner_tag}",
                    zfs_fixture_dataset,
                ],
                label=f"zfs set {ZFS_OWNER_PROPERTY} {zfs_fixture_dataset}",
            )
            zfs_snapshot = _zfs_fixture_snapshot(zfs_fixture_dataset, fixture_id)
            _run_volume_cmd(
                ["zfs", "snapshot", zfs_snapshot],
                label=f"zfs snapshot {zfs_snapshot}",
            )
            # Defer-destroy the temporary capture snapshot now owned by the promoted fixture;
            # ZFS frees it automatically once the build deployment dataset is destroyed.
            promoted_temp = f"{zfs_fixture_dataset}@cobox-capture-{fixture_id}"
            _run_volume_cmd(
                ["zfs", "destroy", "-d", promoted_temp],
                label=f"zfs destroy -d {promoted_temp}",
            )
            target_data.mkdir(mode=0o555, exist_ok=True)
        else:
            _run_volume_cmd(
                ["cp", "-a", str(source_data), str(target_data)],
                label=f"cp -a {volume_name}",
            )
            _chmod_tree_readonly(target_data)

        size_bytes, file_count = dir_stats(source_data if driver == "zfs" else target_data)
        record = ledger.record_fixture_volume(
            fixture_id=fixture_id,
            volume_name=volume_name,
            mount_path=source_volume.get("mount_path"),
            cow_root=str(source_cow_root.resolve()),
            driver=driver,
            path=str(target_wrapper),
            data_path=str(target_data),
            size_bytes=size_bytes,
            file_count=file_count,
            backend=driver,
            immutability=immutability,
            warning=warning,
            zfs_snapshot=zfs_snapshot,
        )
        ledger.clear_volume_intent(intent_id)
        return record
    except BaseException:
        with suppress(Exception):
            if driver == "zfs" and not zfs_promoted:
                if zfs_fixture_dataset:
                    with suppress(Exception):
                        _run_volume_cmd(
                            ["zfs", "destroy", zfs_fixture_dataset],
                            label=f"zfs destroy {zfs_fixture_dataset}",
                        )
                if zfs_temp_snapshot:
                    with suppress(Exception):
                        _run_volume_cmd(
                            ["zfs", "destroy", "-d", zfs_temp_snapshot],
                            label=f"zfs destroy -d {zfs_temp_snapshot}",
                        )
            if target_wrapper.exists():
                drop_volume(
                    config,
                    target_wrapper,
                    driver=driver,
                    cow_root=source_cow_root,
                    fixture_id=fixture_id,
                    volume=volume_name,
                    zfs_dataset=zfs_snapshot or (zfs_fixture_dataset if zfs_promoted else None),
                    ledger=ledger,
                    mountinfo_path=mountinfo_path,
                )
            ledger.clear_volume_intent(intent_id)
        raise


def clone_fixture_volume(
    config: Config,
    ledger,
    deployment,
    fixture_id: str,
    volume_name: str,
    source_volume: Mapping[str, Any],
    *,
    mount_path: str | None = None,
    expected_owner: str | None = None,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> dict[str, Any]:
    """Clone an immutable fixture volume into a writable deployment volume."""
    validate_volume_name(volume_name)
    source_cow_root = Path(source_volume["cow_root"])
    driver = str(source_volume["driver"])
    source_wrapper = Path(source_volume["path"])
    source_data = Path(source_volume["data_path"])

    require_not_overlayfs(source_cow_root)
    require_not_overlayfs(source_wrapper)
    source_stamp = read_volume_stamp(source_wrapper, cow_root=source_cow_root)
    if source_stamp.missing or source_stamp.error or not source_stamp.value:
        raise VolumeError(
            f"fixture volume {fixture_id}/{volume_name} is missing or has an invalid stamp: "
            f"{source_stamp.error or 'missing'}"
        )
    if (
        source_stamp.value.get("kind") != "fixture"
        or source_stamp.value.get("fixture") != fixture_id
        or source_stamp.value.get("volume") != volume_name
        or (expected_owner and source_stamp.daemon != expected_owner)
    ):
        raise VolumeError(
            f"fixture volume {fixture_id}/{volume_name} ownership stamp does not match fixture"
        )
    if driver != "zfs" and (not source_data.is_dir() or source_data.is_symlink()):
        raise VolumeError(f"fixture volume data missing or invalid: {source_data}")

    warning: str | None = None
    if driver == "btrfs":
        _require_btrfs_ready(source_cow_root, mountinfo_path=mountinfo_path)
    elif driver == "copy":
        size_est = source_volume.get("size_bytes")
        if not isinstance(size_est, int):
            size_est, _ = dir_stats(source_data)
        _enforce_copy_cap(
            size_est, config.storage, f"deployment volume {deployment.instance}/{volume_name}"
        )
        warning = (
            f"deployment volume {volume_name!r} cloned with non-CoW copy backend (not CoW); "
            "run `cobox init --cow-image` for Btrfs CoW"
        )
    elif driver not in {"xfs-reflink", "zfs"}:
        raise VolumeError(f"unsupported fixture volume driver {driver!r}")

    target_wrapper = deployment_volume_wrapper(source_cow_root, deployment.uid, volume_name)
    target_data = target_wrapper / VOLUME_DATA_DIR_NAME
    intent_id = ledger.record_volume_intent(
        kind="deployment",
        owner_id=deployment.uid,
        instance=deployment.instance,
        volume_name=volume_name,
        cow_root=source_cow_root.resolve(),
        driver=driver,
        wrapper_path=target_wrapper,
        source_fixture_id=fixture_id,
    )
    zfs_dataset: str | None = None
    try:
        stamp_volume(
            config,
            target_wrapper,
            kind="deployment",
            volume=volume_name,
            cow_root=source_cow_root,
            driver=driver,
            deployment=deployment,
            ledger=ledger,
        )
        if target_data.exists() or target_data.is_symlink():
            raise VolumeError(f"deployment volume data already exists: {target_data}")
        if driver == "btrfs":
            _run_volume_cmd(
                ["btrfs", "subvolume", "snapshot", str(source_data), str(target_data)],
                label=f"btrfs subvolume snapshot {volume_name}",
            )
        elif driver == "xfs-reflink":
            _run_volume_cmd(
                ["cp", "-a", "--reflink=always", str(source_data), str(target_data)],
                label=f"cp --reflink=always {volume_name}",
            )
            _chmod_tree_writable(target_data)
        elif driver == "zfs":
            source_snapshot = source_volume.get("zfs_snapshot")
            if not source_snapshot:
                raise VolumeError(
                    f"fixture ZFS volume {fixture_id}/{volume_name} has no recorded zfs_snapshot"
                )
            fixture_owner_daemon = expected_owner or source_stamp.daemon
            if fixture_owner_daemon:
                _verify_zfs_owner(
                    source_snapshot,
                    _zfs_owner_value(fixture_owner_daemon, fixture_id),
                    verb="clone",
                )
            daemon = lock_identity(config, ledger.database if ledger else None)
            owner_tag = _zfs_owner_value(daemon, deployment.uid)
            zfs_dataset = _zfs_deployment_dataset(
                config.storage,
                deployment.uid,
                volume_name,
                fallback_dataset=source_snapshot.split("@", 1)[0],
            )
            _run_volume_cmd(
                [
                    "zfs",
                    "clone",
                    "-p",
                    "-o",
                    f"mountpoint={target_data}",
                    "-o",
                    f"{ZFS_OWNER_PROPERTY}={owner_tag}",
                    source_snapshot,
                    zfs_dataset,
                ],
                label=f"zfs clone {source_snapshot}",
            )
            if not target_data.is_dir():
                raise VolumeError(
                    f"ZFS clone {zfs_dataset} mountpoint {target_data} is not accessible; "
                    "ensure host ZFS mount delegation is configured"
                )
        else:
            _run_volume_cmd(
                ["cp", "-a", str(source_data), str(target_data)],
                label=f"cp -a {volume_name}",
            )
            _chmod_tree_writable(target_data)

        size_bytes, file_count = dir_stats(target_data)
        record = ledger.record_deployment_volume(
            deployment_instance=deployment.instance,
            deployment_uid=deployment.uid,
            volume_name=volume_name,
            mount_path=mount_path or source_volume.get("mount_path"),
            cow_root=str(source_cow_root.resolve()),
            driver=driver,
            path=str(target_wrapper),
            data_path=str(target_data),
            size_bytes=size_bytes,
            file_count=file_count,
            source_fixture_id=fixture_id,
            backend=driver,
            warning=warning,
            zfs_dataset=zfs_dataset,
        )
        ledger.clear_volume_intent(intent_id)
        return record
    except BaseException:
        with suppress(Exception):
            if target_wrapper.exists():
                drop_volume(
                    config,
                    target_wrapper,
                    driver=driver,
                    cow_root=source_cow_root,
                    deployment=deployment,
                    volume=volume_name,
                    zfs_dataset=zfs_dataset,
                    ledger=ledger,
                    mountinfo_path=mountinfo_path,
                )
            ledger.clear_volume_intent(intent_id)
        raise


def drop_volume(
    config: Config,
    wrapper_dir: Path,
    *,
    driver: str,
    cow_root: Path,
    deployment=None,
    fixture_id: str | None = None,
    volume: str | None = None,
    zfs_dataset: str | None = None,
    ledger=None,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> None:
    """Verify `cobox-owner.json` and remove a volume wrapper and its `data/` tree."""
    wrapper_dir = Path(wrapper_dir)
    cow_root = Path(cow_root)
    stamp = check_volume(
        config,
        wrapper_dir,
        "drop",
        deployment=deployment,
        fixture_id=fixture_id,
        volume=volume,
        cow_root=cow_root,
        ledger=ledger,
    )
    if stamp.missing:
        return
    effective_driver = (stamp.value or {}).get("driver") or driver
    data_dir = wrapper_dir / VOLUME_DATA_DIR_NAME
    if effective_driver == "btrfs":
        if data_dir.exists():
            _require_btrfs_ready(cow_root, mountinfo_path=mountinfo_path)
            if fixture_id is not None or (stamp.value or {}).get("kind") == "fixture":
                _run_volume_cmd(
                    ["btrfs", "property", "set", "-ts", str(data_dir), "ro", "false"],
                    label=f"btrfs property set ro false {data_dir}",
                )
            _run_volume_cmd(
                ["btrfs", "subvolume", "delete", str(data_dir)],
                label=f"btrfs subvolume delete {data_dir}",
            )
    elif effective_driver == "zfs":
        if zfs_dataset:
            stamp_val = stamp.value or {}
            owner_id = (
                deployment.uid
                if deployment is not None
                else fixture_id
                if fixture_id is not None
                else stamp_val.get(stamp_val.get("kind", ""))
            )
            if not stamp.daemon or not owner_id:
                raise NotOwned(
                    f"refusing drop on ZFS dataset {zfs_dataset}: missing ownership identity"
                )
            exists = _verify_zfs_owner(
                zfs_dataset,
                _zfs_owner_value(stamp.daemon, str(owner_id)),
                verb="drop",
                allow_missing=True,
            )
            if exists:
                if "@" in zfs_dataset:
                    _run_volume_cmd(
                        ["zfs", "destroy", "-d", zfs_dataset],
                        label=f"zfs destroy -d {zfs_dataset}",
                    )
                    parent_dataset = zfs_dataset.split("@", 1)[0]
                    # Remove the promoted fixture dataset if no live clones/snapshots remain.
                    cleanup = shell.run(["zfs", "destroy", parent_dataset], timeout=30)
                    if cleanup.returncode != 0:
                        detail = (cleanup.stderr or cleanup.stdout or "").lower()
                        if not any(
                            phrase in detail
                            for phrase in (
                                "does not exist",
                                "dependent clone",
                                "has children",
                                "has snapshots",
                                "dataset is busy",
                            )
                        ):
                            raise VolumeError(
                                f"zfs destroy {parent_dataset} failed: "
                                f"{cleanup.stderr.strip() or cleanup.stdout.strip()}"
                            )
                else:
                    _run_volume_cmd(
                        ["zfs", "destroy", zfs_dataset],
                        label=f"zfs destroy {zfs_dataset}",
                    )
        if data_dir.exists():
            _remove_volume_data_dir(
                data_dir,
                config=config,
                wrapper_dir=wrapper_dir,
                cow_root=cow_root,
                deployment=deployment,
                fixture_id=fixture_id,
                volume=volume,
                ledger=ledger,
            )
    else:
        if data_dir.exists():
            _remove_volume_data_dir(
                data_dir,
                config=config,
                wrapper_dir=wrapper_dir,
                cow_root=cow_root,
                deployment=deployment,
                fixture_id=fixture_id,
                volume=volume,
                ledger=ledger,
            )
    _cleanup_empty_wrapper(wrapper_dir, cow_root=cow_root)


def drop_deployment_volumes(
    config: Config,
    ledger,
    deployment,
    *,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> None:
    """Drop all recorded volumes for `deployment.uid`, checking ownership on each."""
    if not deployment.uid:
        return
    volumes = ledger.list_deployment_volumes(deployment.uid)
    for name, record in sorted(volumes.items()):
        drop_volume(
            config,
            Path(record["path"]),
            driver=record["driver"],
            cow_root=Path(record["cow_root"]),
            deployment=deployment,
            volume=name,
            zfs_dataset=record.get("zfs_dataset"),
            ledger=ledger,
            mountinfo_path=mountinfo_path,
        )
        ledger.delete_deployment_volume(deployment.uid, name)


def drop_fixture_volumes(
    config: Config,
    ledger,
    fixture_id: str,
    *,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> None:
    """Drop all recorded volumes for `fixture_id`, checking ownership on each."""
    volumes = ledger.list_fixture_volumes(fixture_id)
    for name, record in sorted(volumes.items()):
        drop_volume(
            config,
            Path(record["path"]),
            driver=record["driver"],
            cow_root=Path(record["cow_root"]),
            fixture_id=fixture_id,
            volume=name,
            zfs_dataset=record.get("zfs_snapshot"),
            ledger=ledger,
            mountinfo_path=mountinfo_path,
        )
        ledger.delete_fixture_volume(fixture_id, name)


def scan_cow_root_volumes(cow_roots: Iterable[Path]) -> list[dict[str, Any]]:
    """Read-only scan of `<cow_root>/{deployments,fixtures}/<owner>/<volume>` wrappers.

    Never follows symlinks and never modifies anything on disk. Reports stamped, unstamped,
    foreign, and symlinked entries so GC can reclaim only proven-owned expired volumes and
    report everything else per ADR 0009.
    """
    seen_roots: set[Path] = set()
    found: list[dict[str, Any]] = []
    for raw_root in cow_roots:
        root = Path(raw_root)
        if not root.exists():
            continue
        resolved_root = root.resolve()
        if resolved_root in seen_roots:
            continue
        seen_roots.add(resolved_root)
        for bucket, kind in (("deployments", "deployment"), ("fixtures", "fixture")):
            bucket_dir = resolved_root / bucket
            if bucket_dir.is_symlink():
                found.append(
                    {
                        "path": str(bucket_dir),
                        "cow_root": str(resolved_root),
                        "volume_kind": kind,
                        "owner_id": None,
                        "volume_name": None,
                        "stamp": ownership.Stamp(
                            error=f"volume root directory {bucket_dir} is a symlink; refusing"
                        ),
                    }
                )
                continue
            if not bucket_dir.is_dir():
                continue
            for owner_entry in sorted(bucket_dir.iterdir(), key=lambda p: p.name):
                if owner_entry.is_symlink():
                    found.append(
                        {
                            "path": str(owner_entry),
                            "cow_root": str(resolved_root),
                            "volume_kind": kind,
                            "owner_id": owner_entry.name,
                            "volume_name": None,
                            "stamp": ownership.Stamp(
                                error=(
                                    f"volume owner directory {owner_entry} is a symlink; refusing"
                                )
                            ),
                        }
                    )
                    continue
                if not owner_entry.is_dir():
                    found.append(
                        {
                            "path": str(owner_entry),
                            "cow_root": str(resolved_root),
                            "volume_kind": kind,
                            "owner_id": owner_entry.name,
                            "volume_name": None,
                            "stamp": ownership.Stamp(),
                        }
                    )
                    continue
                for vol_entry in sorted(owner_entry.iterdir(), key=lambda p: p.name):
                    stamp = read_volume_stamp(vol_entry, cow_root=resolved_root)
                    found.append(
                        {
                            "path": str(vol_entry),
                            "cow_root": str(resolved_root),
                            "volume_kind": kind,
                            "owner_id": owner_entry.name,
                            "volume_name": vol_entry.name,
                            "stamp": stamp,
                        }
                    )
    return found
