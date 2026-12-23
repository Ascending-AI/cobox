"""Resource stamps and fail-closed ownership checks shared by effect callers."""

from __future__ import annotations

import ctypes
import fcntl
import json
import os
import re
import shlex
import subprocess
import time
from collections.abc import Iterable
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path

from cobox.core import shell
from cobox.core.config import Config
from cobox.core.db import Database
from cobox.core.refusals import Refusal

DAEMON_LABEL = "cobox/daemon"
DEPLOYMENT_LABEL = "cobox/deployment"
MANAGED_BY_LABEL = "cobox/managed-by"
MANAGED_BY_VALUE = "cobox"
_DOCKER_TAKEOVER_VERBS = frozenset({"stop", "remove", "delete", "destroy"})

# Linux filesystem magic constants from <linux/magic.h>.
OVERLAYFS_SUPER_MAGIC = 0x794C7630
BTRFS_SUPER_MAGIC = 0x9123683E
XFS_SUPER_MAGIC = 0x58465342
ZFS_SUPER_MAGIC = 0x2FC12FC1
EXT4_SUPER_MAGIC = 0xEF53
TMPFS_MAGIC = 0x01021994

FILESYSTEM_NAMES = {
    OVERLAYFS_SUPER_MAGIC: "overlayfs",
    BTRFS_SUPER_MAGIC: "btrfs",
    XFS_SUPER_MAGIC: "xfs",
    ZFS_SUPER_MAGIC: "zfs",
    EXT4_SUPER_MAGIC: "ext4",
    TMPFS_MAGIC: "tmpfs",
}

VOLUME_MARKER_NAME = "cobox-owner.json"
VOLUME_DATA_DIR_NAME = "data"
VOLUME_LOCK_NAME = ".cobox-owner.lock"


class NotOwned(Refusal, RuntimeError):
    pass


class OverlayFSRefused(Refusal, RuntimeError):
    """Hard refusal when cow_root or a volume path resides on OverlayFS (ADR 0027)."""


class _LinuxStatfs(ctypes.Structure):
    # On Linux (x86_64, aarch64, etc.), struct statfs begins with __fsword_t f_type (c_long).
    # Extra padding guarantees space across architectures and libc variants.
    _fields_ = [("f_type", ctypes.c_long), ("_pad", ctypes.c_byte * 256)]


_LIBC: ctypes.CDLL | None = None


def _get_libc() -> ctypes.CDLL:
    global _LIBC
    if _LIBC is None:
        _LIBC = ctypes.CDLL(None, use_errno=True)
        _LIBC.statfs.argtypes = [ctypes.c_char_p, ctypes.POINTER(_LinuxStatfs)]
        _LIBC.statfs.restype = ctypes.c_int
    return _LIBC


def _nearest_existing_path(path: Path) -> Path:
    current = Path(path)
    while not current.exists():
        parent = current.parent
        if parent == current:
            break
        current = parent
    return current


def filesystem_magic(path: Path) -> int:
    """Return Linux statfs(2) f_type for `path` (or its nearest existing ancestor)."""
    probe = _nearest_existing_path(path)
    buf = _LinuxStatfs()
    libc = _get_libc()
    encoded = os.fsencode(str(probe))
    ctypes.set_errno(0)
    rc = libc.statfs(encoded, ctypes.byref(buf))
    if rc != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err), str(probe))
    return int(buf.f_type) & 0xFFFFFFFF


def filesystem_type(path: Path) -> tuple[int, str]:
    """Return `(magic, name)` for the filesystem backing `path`."""
    magic = filesystem_magic(path)
    return magic, FILESYSTEM_NAMES.get(magic, f"0x{magic:x}")


def require_not_overlayfs(path: Path) -> int:
    """Hard-refuse OverlayFS before creating or modifying any volume or fixture (ADR 0027)."""
    magic = filesystem_magic(path)
    if magic == OVERLAYFS_SUPER_MAGIC:
        reason = (
            f"refusing volume storage on OverlayFS at {path}: OverlayFS triggers multi-GB "
            "copy-up amplification on O_RDWR database opens and breaks POSIX rename/fsync "
            "durability"
        )
        raise OverlayFSRefused(
            reason,
            "cobox init --cow-image",
            message=(
                f"{reason}; next: point [storage].cow_root to a non-OverlayFS filesystem "
                "or run `cobox init --cow-image`"
            ),
        )
    return magic


def _unescape_mountinfo(field: str) -> str:
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), field)


def btrfs_mount_has_user_subvol_rm_allowed(
    path: Path,
    *,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> tuple[bool, str | None]:
    """Inspect `/proc/self/mountinfo` for `user_subvol_rm_allowed` on the mount backing `path`."""
    resolved = _nearest_existing_path(path).resolve()
    try:
        lines = mountinfo_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return False, None
    best_mount: Path | None = None
    best_len = -1
    best_has_opt = False
    for line in lines:
        head, sep, tail = line.partition(" - ")
        if not sep:
            continue
        head_fields = head.split()
        tail_fields = tail.split()
        if len(head_fields) < 6 or len(tail_fields) < 3:
            continue
        mount_point = Path(_unescape_mountinfo(head_fields[4]))
        if resolved == mount_point or resolved.is_relative_to(mount_point):
            mp_len = len(str(mount_point))
            if mp_len >= best_len:
                mount_opts = set(head_fields[5].split(","))
                super_opts = set(tail_fields[2].split(","))
                best_len = mp_len
                best_mount = mount_point
                best_has_opt = "user_subvol_rm_allowed" in (mount_opts | super_opts)
    return best_has_opt, (str(best_mount) if best_mount is not None else None)


def lock_identity(config: Config, database: Database | None = None) -> str:
    daemon = config.require_daemon_id()
    database = database or Database(config.database_path)
    with database.transaction() as connection:
        row = connection.execute("SELECT daemon_id FROM daemon_identity WHERE id=1").fetchone()
        if row:
            if row[0] != daemon:
                raise ValueError(f"this ledger belongs to daemon {row[0]}; config says {daemon}")
            return row[0]
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(
            "INSERT OR IGNORE INTO daemon_identity(id,daemon_id) VALUES (1,?)", (daemon,)
        )
        recorded = connection.execute(
            "SELECT daemon_id FROM daemon_identity WHERE id=1"
        ).fetchone()[0]
        if recorded != daemon:
            raise ValueError(f"this ledger belongs to daemon {recorded}; config says {daemon}")
    return daemon


@dataclass(frozen=True)
class ServiceMark:
    name: str | None = None
    unit: str | None = None
    resource: str | None = None
    error: str | None = None


def decode_service(value) -> ServiceMark:
    if not isinstance(value, dict):
        return ServiceMark(error="service must be an object")
    for key in ("name", "unit", "resource"):
        if not isinstance(value.get(key), str) or not value[key].strip():
            return ServiceMark(error=f"{key} must be a non-empty string")
    unit = value["unit"]
    if len(unit) > 255 or not re.fullmatch(r"[A-Za-z0-9:_.@][A-Za-z0-9:_.@-]*", unit):
        return ServiceMark(error="unit is not a plausible systemd unit name")
    return ServiceMark(value["name"], unit, value["resource"])


@dataclass(frozen=True)
class Stamp:
    value: dict | None = None
    error: str | None = None
    missing: bool = False
    terminating: bool = False
    service: ServiceMark | None = None
    resource_version: str | None = field(default=None, compare=False)
    error_next: str | None = field(default=None, compare=False)

    @property
    def daemon(self):
        return (self.value or {}).get("daemon")


def decode(value, *, envelope=False) -> Stamp:
    if value is None or value == "":
        return Stamp()
    try:
        parsed = json.loads(value) if isinstance(value, str) else value
        if envelope:
            if isinstance(parsed, dict):
                if "cobox" not in parsed and "service" in parsed:
                    return Stamp(service=decode_service(parsed["service"]))
                parsed = parsed.get("cobox")
            else:
                parsed = None
        return Stamp(parsed if isinstance(parsed, dict) else None)
    except (ValueError, TypeError):
        return Stamp()


def deployment_stamp(daemon: str, deployment) -> dict:
    if deployment is None or not deployment.uid:
        instance = getattr(deployment, "instance", "INSTANCE")
        reason = (
            f"refusing to change deployment {getattr(deployment, 'instance', 'unknown')}: "
            "carries no cobox stamp"
        )
        if getattr(deployment, "runtime", None) == "container":
            source = getattr(deployment, "checkout_path", None) or "."
            next_cmd = f"cobox deploy --rev HEAD --fork --source {shlex.quote(str(source))}"
            raise NotOwned(reason, next_cmd, message=f"{reason}; next: {next_cmd}")
        raise NotOwned(
            reason,
            f"cobox adopt {shlex.quote(instance)}",
            message=f"{reason}; next: cobox adopt {instance}",
        )
    return {"daemon": daemon, "deployment": deployment.uid}


_DEDUPLICATE_REFUSALS = ContextVar("deduplicate_ownership_refusals", default=False)


@contextmanager
def deduplicate_refusals():
    """Suppress unchanged refusals only during a GC run."""
    token = _DEDUPLICATE_REFUSALS.set(True)
    try:
        yield
    finally:
        _DEDUPLICATE_REFUSALS.reset(token)


def record_refusal(ledger, subject, message, *, scope=""):
    if _DEDUPLICATE_REFUSALS.get():
        ledger.append_event_if_changed("ownership.refused", subject, message, scope=scope)
    else:
        ledger.append_event("ownership.refused", subject, message)


def clear_refusal(ledger, subject, *, scope=""):
    if ledger is not None:
        ledger.clear_event_dedup(subject, kinds=("ownership.refused",), scope=scope)


def check(
    stamp: Stamp,
    expected: dict,
    verb: str,
    resource: str,
    *,
    instance=None,
    tool="resource",
    ledger=None,
    predecessor=None,
    anchor=None,
    adoptable: bool = True,
    unmanaged_next: str | None = None,
):
    if stamp.missing:
        clear_refusal(ledger, instance or resource, scope=f"{verb} {resource}")
        return
    next_command = None
    if stamp.error:
        reason = f"stamp unreadable: {stamp.error}" if stamp.error_next is None else stamp.error
        next_step = stamp.error_next or f"retry when {tool} answers"
    elif not stamp.daemon:
        if stamp.service is not None:
            reason = (
                "carries a service mark"
                if stamp.service.error
                else f"carries service {stamp.service.name}'s mark"
            )
            next_step = "leave it to that service"
        else:
            reason = "carries no cobox stamp"
            if not adoptable:
                next_step = unmanaged_next or "deploy a managed stack with cobox deploy"
                next_command = unmanaged_next
            else:
                next_step = (
                    f"cobox adopt {instance}" if instance else "leave it for its owner to stamp"
                )
                if instance:
                    next_command = f"cobox adopt {shlex.quote(instance)}"
    elif all(
        stamp.value.get(key) == value and value is not None for key, value in expected.items()
    ):
        clear_refusal(ledger, instance or resource, scope=f"{verb} {resource}")
        return
    elif (
        predecessor
        and expected.get("deployment")
        and stamp.daemon == predecessor
        and all(stamp.value.get(key) == value for key, value in expected.items() if key != "daemon")
        and anchor is not None
    ):
        anchor()
        clear_refusal(ledger, instance or resource, scope=f"{verb} {resource}")
        return
    else:
        reason = f"owned by daemon {stamp.daemon}"
        next_step = f"leave it to daemon {stamp.daemon}"
        if stamp.daemon == expected.get("daemon"):
            reason += " with a different incarnation"
            # This daemon is the owner: show the deployment that still holds it.
            if holder := stamp.value.get("instance"):
                next_step = f"cobox show {holder}"
                next_command = f"cobox show {shlex.quote(holder)}"
    reason = f"refusing to {verb} {resource}: {reason}"
    error = NotOwned(reason, next_command, message=f"{reason}; next: {next_step}")
    if ledger is not None:
        record_refusal(ledger, instance or resource, str(error), scope=f"{verb} {resource}")
    raise error


def read_namespace(namespace: str) -> Stamp:
    try:
        result = shell.run(["kubectl", "get", "namespace", namespace, "-o", "json"], timeout=30)
        if result.returncode:
            if "notfound" in result.stderr.lower() or "not found" in result.stderr.lower():
                return Stamp(missing=True)
            raise RuntimeError(result.stderr.strip() or "kubectl failed")
        resource = json.loads(result.stdout)
        metadata = resource["metadata"]
        labels = metadata.get("labels") or {}
        resource_version = metadata.get("resourceVersion")
        terminating = (
            bool(metadata.get("deletionTimestamp"))
            or resource.get("status", {}).get("phase") == "Terminating"
        )
        return Stamp(
            {"daemon": labels.get(DAEMON_LABEL), "deployment": labels.get(DEPLOYMENT_LABEL)},
            terminating=terminating,
            resource_version=resource_version,
        )
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
        return Stamp(error=str(error))


def check_namespace(config, deployment, verb, *, ledger=None):
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    daemon = lock_identity(config)
    stamp = read_namespace(deployment.namespace)
    check(
        stamp,
        {"daemon": daemon, "deployment": deployment.uid},
        verb,
        f"namespace {deployment.namespace}",
        instance=deployment.instance,
        tool="kubectl",
        ledger=ledger,
    )


def create_namespace(config, deployment, namespace, *, ledger=None):
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    daemon = lock_identity(config)
    expected = deployment_stamp(daemon, deployment)
    manifest = {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {
            "name": namespace,
            "labels": {
                DAEMON_LABEL: daemon,
                DEPLOYMENT_LABEL: expected["deployment"],
                "app.kubernetes.io/managed-by": MANAGED_BY_VALUE,
            },
        },
    }
    result = shell.run(
        ["kubectl", "create", "-f", "-"], input_text=json.dumps(manifest), timeout=30
    )
    if result.returncode == 0:
        return
    stamp = read_namespace(namespace)
    if stamp.terminating and stamp.daemon == daemon and (stamp.value or {}).get("deployment"):
        deadline = time.monotonic() + 60
        while not stamp.missing:
            check(
                stamp,
                {"daemon": daemon},
                "wait for deletion of",
                f"namespace {namespace}",
                instance=deployment.instance,
                tool="kubectl",
                ledger=ledger,
            )
            if time.monotonic() >= deadline:
                message = (
                    f"namespace {namespace} is still Terminating after waiting for deletion; "
                    f"retry once namespace {namespace} is gone"
                )
                if ledger:
                    ledger.append_event("ownership.refused", deployment.instance, message)
                raise NotOwned(message)
            time.sleep(1)
            stamp = read_namespace(namespace)
        result = shell.run(
            ["kubectl", "create", "-f", "-"], input_text=json.dumps(manifest), timeout=30
        )
        if result.returncode == 0:
            return
        stamp = read_namespace(namespace)
    if (
        not stamp.terminating
        and not stamp.error
        and not stamp.missing
        and all((stamp.value or {}).get(k) == v for k, v in expected.items())
    ):
        return
    if not stamp.error and not stamp.missing:
        reason = f"belongs to daemon {stamp.daemon}" if stamp.daemon else "carries no cobox stamp"
        message = (
            f"namespace {namespace} already exists and {reason}; next: choose another instance name"
        )
        if ledger:
            ledger.append_event("ownership.refused", deployment.instance, message)
        raise NotOwned(message)
    check(
        Stamp(error=stamp.error or result.stderr.strip() or "namespace creation failed"),
        expected,
        "create",
        f"namespace {namespace}",
        instance=deployment.instance,
        tool="kubectl",
        ledger=ledger,
    )


FORK_MARKER_NAME = "cobox-owner.json"


def _fork_git_dir(checkout) -> Path:
    result = shell.run(["git", "-C", str(checkout), "rev-parse", "--absolute-git-dir"], timeout=30)
    if result.returncode or not Path(result.stdout.strip()).is_absolute():
        raise RuntimeError(result.stderr.strip() or "git directory unreadable")
    return Path(result.stdout.strip())


def fork_git_dir(checkout) -> Path:
    return _fork_git_dir(checkout)


def marker_path(checkout) -> Path:
    return _fork_git_dir(checkout) / FORK_MARKER_NAME


def fork_stamp_path(checkout, legacy_names: Iterable[str] = ()) -> Path:
    git_dir = _fork_git_dir(checkout)
    for name in (FORK_MARKER_NAME, *legacy_names):
        candidate = git_dir / name
        if candidate.exists():
            return candidate
    return git_dir / FORK_MARKER_NAME


def _read_fork_file(path: Path) -> Stamp:
    text = path.read_text(encoding="utf-8")
    stamp = decode(text)
    return stamp if stamp.value else Stamp(error="invalid fork stamp")


def read_fork_in_git_dir(git_dir: Path, legacy_names: Iterable[str] = ()) -> Stamp:
    """Read fork ownership stamp from `git_dir` (`cobox-owner.json` or configured legacy names)."""
    for name in (FORK_MARKER_NAME, *legacy_names):
        candidate = git_dir / name
        if candidate.exists():
            return _read_fork_file(candidate)
    return Stamp()


def read_fork(checkout, legacy_names: Iterable[str] = ()) -> Stamp:
    try:
        git_dir = _fork_git_dir(checkout)
        return read_fork_in_git_dir(git_dir, legacy_names=legacy_names)
    except FileNotFoundError:
        return Stamp()
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        return Stamp(error=str(error))


def _ended_supplied_checkout(ledger, stamp) -> bool:
    """Whether this daemon's ledger records the stamped incarnation as a gone deployment
    on a supplied checkout. A missing row proves nothing: an isolated daemon sharing the
    id, or a ledger restored from an older copy, has none. cobox only removes forks it
    created, so a gone supplied checkout has no removal still pending."""
    uid = stamp.value.get("deployment")
    if ledger is None or not uid or stamp.value.get("created") is not False:
        return False
    with ledger.database.transaction() as connection:
        row = connection.execute(
            "SELECT state, fork_created FROM deployment WHERE uid=?", (uid,)
        ).fetchone()
    return row is not None and row["state"] == "gone" and not row["fork_created"]


def write_fork(config, deployment, *, ledger=None):
    value = deployment_stamp(lock_identity(config), deployment) | {
        "instance": deployment.instance,
        "created": bool(deployment.fork_created),
    }
    # Creating a checkout is authority to write its first marker, never replace someone else's.
    stamp = read_fork(deployment.checkout_path, legacy_names=config.legacy_fork_stamp_names)
    if (
        not stamp.error
        and stamp.daemon == value["daemon"]
        and stamp.value.get("deployment") != value["deployment"]
        and not value["created"]
        and _ended_supplied_checkout(ledger, stamp)
    ):
        # This daemon stamped this supplied checkout for a deployment its own ledger
        # records as gone, so the stamp is this daemon's to replace (#126). Anything
        # less certain, or another daemon's stamp, still refuses below.
        path = marker_path(deployment.checkout_path)
        _atomic_write_fsync(path, json.dumps(value) + "\n")
        return
    if stamp.daemon or stamp.error:
        check(
            stamp,
            {key: value[key] for key in ("daemon", "deployment", "instance")},
            "stamp",
            f"fork {deployment.checkout_path}",
            instance=deployment.instance,
            tool="git",
        )
    path = marker_path(deployment.checkout_path)
    try:
        with path.open("x") as stream:
            stream.write(json.dumps(value) + "\n")
    except FileExistsError:
        check(
            read_fork(deployment.checkout_path, legacy_names=config.legacy_fork_stamp_names),
            {key: value[key] for key in ("daemon", "deployment", "instance")},
            "stamp",
            f"fork {deployment.checkout_path}",
            instance=deployment.instance,
            tool="git",
        )


def check_fork(config, deployment, verb, *, ledger=None):
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    expected = {
        "daemon": lock_identity(config),
        "deployment": deployment.uid,
        "instance": deployment.instance,
    }
    check(
        read_fork(deployment.checkout_path, legacy_names=config.legacy_fork_stamp_names),
        expected,
        verb,
        f"fork {deployment.checkout_path}",
        instance=deployment.instance,
        tool="git",
        ledger=ledger,
    )


def check_anchor(config, deployment, verb, *, ledger=None):
    from cobox.core.daemon_leases import require_accepted
    from cobox.core.infra import require_stores

    require_accepted(config, ledger=ledger)
    # A deployment whose recorded store left the config is unknown: nothing is done to it.
    require_stores(config, deployment)
    check_fork(config, deployment, verb, ledger=ledger)
    if deployment.namespace:
        from cobox.core import runtimes

        runtimes.for_deployment(deployment).check_anchor(config, deployment, verb, ledger=ledger)


def check_deployment(stamp, config, deployment, verb, resource, *, ledger=None, tool="resource"):
    """Accept a predecessor only behind this incarnation's strictly owned anchor."""
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    if stamp.missing:
        clear_refusal(ledger, deployment.instance, scope=f"{verb} {resource}")
        return
    check(
        stamp,
        deployment_stamp(lock_identity(config), deployment),
        verb,
        resource,
        instance=deployment.instance,
        tool=tool,
        ledger=ledger,
        predecessor=getattr(deployment, "taken_from_daemon", None),
        anchor=lambda: check_anchor(config, deployment, verb, ledger=ledger),
    )


def remove_fork_marker(config, deployment, *, ledger=None):
    """Release only this provisional checkout stamp when no deployment was published."""
    daemon = lock_identity(config)
    git_dir = _fork_git_dir(deployment.checkout_path)
    present = [
        git_dir / name
        for name in (FORK_MARKER_NAME, *config.legacy_fork_stamp_names)
        if (git_dir / name).exists()
    ]
    if not present:
        return
    stamp = read_fork(deployment.checkout_path, legacy_names=config.legacy_fork_stamp_names)
    holder = (stamp.value or {}).get("instance")
    if not stamp.error and stamp.daemon and holder and holder != deployment.instance:
        # Another deployment's claim on this checkout: this one never held a marker here.
        return
    check_fork(config, deployment, "remove marker from", ledger=ledger)
    expected = {
        "daemon": daemon,
        "deployment": deployment.uid,
        "instance": deployment.instance,
    }
    # Verify EACH candidate file matches expected ownership right before unlinking it
    # so a foreign daemon's built-in or legacy stamp is never unlinked.
    for path in present:
        try:
            file_stamp = _read_fork_file(path)
        except FileNotFoundError:
            continue
        except (OSError, UnicodeError) as error:
            file_stamp = Stamp(error=str(error))
        if path.name == FORK_MARKER_NAME:
            check(
                file_stamp,
                expected,
                "remove marker from",
                f"fork {deployment.checkout_path}",
                instance=deployment.instance,
                tool="git",
                ledger=ledger,
            )
            path.unlink(missing_ok=True)
            continue
        if (
            file_stamp.error
            or not file_stamp.value
            or any(file_stamp.value.get(key) != val for key, val in expected.items())
        ):
            continue
        path.unlink(missing_ok=True)


def delete_namespace(config, deployment, *, ledger=None):
    """Delete an owned namespace while the row still carries its incarnation."""
    check_namespace(config, deployment, "delete", ledger=ledger)
    result = shell.run(
        [
            "kubectl",
            "delete",
            "namespace",
            deployment.namespace,
            "--ignore-not-found",
            "--wait=false",
        ],
        timeout=30,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "namespace deletion failed")


def docker_labels(daemon: str, deployment_uid: str) -> dict[str, str]:
    """Creation-time ownership labels required on every cobox Docker network and container."""
    return {
        DAEMON_LABEL: daemon,
        DEPLOYMENT_LABEL: deployment_uid,
        MANAGED_BY_LABEL: MANAGED_BY_VALUE,
    }


def _docker_not_found(stderr: str, *, kind: str | None = None, name: str | None = None) -> bool:
    """Match only specific Docker absent-object errors so context/daemon errors fail closed."""
    lower = stderr.lower()
    if any(
        phrase in lower
        for phrase in ("no such network", "no such container", "no such object", "error: no such ")
    ):
        return True
    return bool(kind and name and f"{kind.lower()} {name.lower()} not found" in lower)


def _docker_incomplete_stamp_next(kind: str) -> str:
    return (
        f"recreate the {kind} with labels {DAEMON_LABEL}, {DEPLOYMENT_LABEL}, "
        f"and {MANAGED_BY_LABEL}={MANAGED_BY_VALUE}"
    )


def _decode_docker_label_set(
    labels: dict,
    *,
    daemon_key: str,
    deployment_key: str,
    managed_by_key: str,
    managed_by_value: str,
    kind: str,
) -> Stamp | None:
    present = frozenset(
        key for key in (daemon_key, deployment_key, managed_by_key) if key in labels
    )
    if not present:
        return None
    daemon = labels.get(daemon_key)
    deployment_uid = labels.get(deployment_key)
    managed_by = labels.get(managed_by_key)
    if managed_by != managed_by_value:
        return Stamp(
            error=f"Docker {kind} is missing {managed_by_key}={managed_by_value}",
            error_next=_docker_incomplete_stamp_next(kind),
        )
    if not isinstance(daemon, str) or not daemon.strip():
        return Stamp(
            error=f"Docker {kind} has missing or empty {daemon_key}",
            error_next=_docker_incomplete_stamp_next(kind),
        )
    if not isinstance(deployment_uid, str) or not deployment_uid.strip():
        return Stamp(
            error=f"Docker {kind} has missing or empty {deployment_key}",
            error_next=_docker_incomplete_stamp_next(kind),
        )
    return Stamp(
        {"daemon": daemon, "deployment": deployment_uid, "managed_by": MANAGED_BY_VALUE},
    )


def _docker_stamp(labels: dict | None, *, kind: str) -> Stamp:
    """Decode cobox/* ownership labels from Docker inspect metadata."""
    if labels is not None and not isinstance(labels, dict):
        return Stamp(error=f"invalid Docker {kind} labels")
    labels = labels or {}
    stamp = _decode_docker_label_set(
        labels,
        daemon_key=DAEMON_LABEL,
        deployment_key=DEPLOYMENT_LABEL,
        managed_by_key=MANAGED_BY_LABEL,
        managed_by_value=MANAGED_BY_VALUE,
        kind=kind,
    )
    return stamp if stamp is not None else Stamp()


def inspect_docker_network(network: str) -> tuple[dict | None, Stamp]:
    """Read a Docker network object and its cobox ownership stamp directly via docker."""
    try:
        result = shell.run(["docker", "network", "inspect", network], timeout=30)
        if result.returncode:
            if _docker_not_found(result.stderr, kind="network", name=network):
                return None, Stamp(missing=True)
            raise RuntimeError(result.stderr.strip() or "docker network inspect failed")
        payload = json.loads(result.stdout)
        if isinstance(payload, list):
            if not payload:
                return None, Stamp(missing=True)
            obj = payload[0]
        elif isinstance(payload, dict):
            obj = payload
        else:
            raise ValueError("unexpected docker network inspect payload")
        if not isinstance(obj, dict):
            raise ValueError("unexpected docker network object")
        return obj, _docker_stamp(obj.get("Labels"), kind=f"network {network}")
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
        return None, Stamp(error=str(error))


def read_docker_network(network: str) -> Stamp:
    _, stamp = inspect_docker_network(network)
    return stamp


def inspect_docker_container(container: str) -> tuple[dict | None, Stamp]:
    """Read a Docker container object and its cobox ownership stamp directly via docker."""
    try:
        result = shell.run(["docker", "inspect", "--type", "container", container], timeout=30)
        if result.returncode:
            if _docker_not_found(result.stderr, kind="container", name=container):
                return None, Stamp(missing=True)
            raise RuntimeError(result.stderr.strip() or "docker inspect failed")
        payload = json.loads(result.stdout)
        if isinstance(payload, list):
            if not payload:
                return None, Stamp(missing=True)
            obj = payload[0]
        elif isinstance(payload, dict):
            obj = payload
        else:
            raise ValueError("unexpected docker inspect payload")
        if not isinstance(obj, dict):
            raise ValueError("unexpected docker container object")
        config_section = obj.get("Config")
        if config_section is not None and not isinstance(config_section, dict):
            raise ValueError("unexpected docker container Config")
        labels = (config_section or {}).get("Labels")
        return obj, _docker_stamp(labels, kind=f"container {container}")
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
        return None, Stamp(error=str(error))


def read_docker_container(container: str) -> Stamp:
    _, stamp = inspect_docker_container(container)
    return stamp


def _container_deploy_next(deployment) -> str:
    source = getattr(deployment, "checkout_path", None) or "."
    revision = (
        getattr(deployment, "revision", None)
        or getattr(deployment, "checkout_revision", None)
        or "HEAD"
    )
    return (
        f"cobox deploy --rev {shlex.quote(str(revision))} --fork "
        f"--source {shlex.quote(str(source))}"
    )


def check_docker_network(config, deployment, verb, *, network=None, ledger=None) -> Stamp:
    """Verify ownership labels directly on a Docker anchor network before acting."""
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    daemon = lock_identity(config)
    net_name = network or deployment.namespace
    expected = deployment_stamp(daemon, deployment) | {"managed_by": MANAGED_BY_VALUE}
    stamp = read_docker_network(net_name)
    predecessor = (
        getattr(deployment, "taken_from_daemon", None) if verb in _DOCKER_TAKEOVER_VERBS else None
    )
    check(
        stamp,
        expected,
        verb,
        f"network {net_name}",
        instance=deployment.instance,
        tool="docker",
        ledger=ledger,
        predecessor=predecessor,
        anchor=(
            (lambda: check_fork(config, deployment, verb, ledger=ledger)) if predecessor else None
        ),
        adoptable=False,
        unmanaged_next=_container_deploy_next(deployment),
    )
    return stamp


def check_docker_container(config, deployment, container, verb, *, ledger=None) -> Stamp:
    """Verify ownership labels directly on a Docker container before acting."""
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    daemon = lock_identity(config)
    expected = deployment_stamp(daemon, deployment) | {"managed_by": MANAGED_BY_VALUE}
    stamp = read_docker_container(container)
    predecessor = (
        getattr(deployment, "taken_from_daemon", None) if verb in _DOCKER_TAKEOVER_VERBS else None
    )
    check(
        stamp,
        expected,
        verb,
        f"container {container}",
        instance=deployment.instance,
        tool="docker",
        ledger=ledger,
        predecessor=predecessor,
        anchor=(
            (lambda: check_fork(config, deployment, verb, ledger=ledger)) if predecessor else None
        ),
        adoptable=False,
        unmanaged_next=_container_deploy_next(deployment),
    )
    return stamp


def create_docker_network(config, deployment, network, *, ledger=None) -> None:
    """Create a per-stack Docker bridge anchor stamped atomically at creation time (ADR 0015)."""
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    daemon = lock_identity(config)
    expected = deployment_stamp(daemon, deployment) | {"managed_by": MANAGED_BY_VALUE}
    labels = docker_labels(daemon, expected["deployment"])
    argv = ["docker", "network", "create", "--driver", "bridge"]
    for key, value in labels.items():
        argv.extend(["--label", f"{key}={value}"])
    argv.append(network)
    result = shell.run(argv, timeout=30)
    if result.returncode == 0:
        return
    stamp = read_docker_network(network)
    if (
        not stamp.error
        and not stamp.missing
        and all((stamp.value or {}).get(key) == value for key, value in expected.items())
    ):
        return
    if not stamp.error and not stamp.missing:
        reason = f"belongs to daemon {stamp.daemon}" if stamp.daemon else "carries no cobox stamp"
        message = (
            f"network {network} already exists and {reason}; next: choose another instance name"
        )
        if ledger:
            ledger.append_event("ownership.refused", deployment.instance, message)
        raise NotOwned(message)
    check(
        Stamp(error=stamp.error or result.stderr.strip() or "network creation failed"),
        expected,
        "create",
        f"network {network}",
        instance=deployment.instance,
        tool="docker",
        ledger=ledger,
    )


def stop_container(config, deployment, container, *, timeout: int = 30, ledger=None) -> None:
    """Gracefully stop a stamped Docker container after verifying its labels directly."""
    stamp = check_docker_container(config, deployment, container, "stop", ledger=ledger)
    if stamp.missing:
        return
    result = shell.run(
        ["docker", "stop", "--time", str(timeout), container],
        timeout=max(60, timeout + 30),
    )
    if result.returncode and not _docker_not_found(result.stderr, kind="container", name=container):
        raise RuntimeError(result.stderr.strip() or f"docker stop failed for {container}")


def start_container(config, deployment, container, *, ledger=None) -> None:
    """Start a stamped Docker container after verifying its labels directly."""
    stamp = check_docker_container(config, deployment, container, "start", ledger=ledger)
    if stamp.missing:
        raise RuntimeError(f"container {container} does not exist; cannot start")
    result = shell.run(["docker", "start", container], timeout=60)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"docker start failed for {container}")


def remove_container(
    config, deployment, container, *, force: bool = False, volumes: bool = False, ledger=None
) -> None:
    """Remove a stamped Docker container after verifying its labels directly."""
    stamp = check_docker_container(config, deployment, container, "remove", ledger=ledger)
    if stamp.missing:
        return
    argv = ["docker", "rm"]
    if force:
        argv.append("-f")
    if volumes:
        argv.append("-v")
    argv.append(container)
    result = shell.run(argv, timeout=60)
    if result.returncode and not _docker_not_found(result.stderr, kind="container", name=container):
        raise RuntimeError(result.stderr.strip() or f"docker rm failed for {container}")


def remove_network(config, deployment, network=None, *, ledger=None) -> None:
    """Remove a stamped Docker anchor network after verifying its labels directly."""
    net_name = network or deployment.namespace
    stamp = check_docker_network(config, deployment, "remove", network=net_name, ledger=ledger)
    if stamp.missing:
        return
    result = shell.run(["docker", "network", "rm", net_name], timeout=30)
    if result.returncode and not _docker_not_found(result.stderr, kind="network", name=net_name):
        raise RuntimeError(result.stderr.strip() or f"docker network rm failed for {net_name}")


def connect_container_network(config, deployment, container, network, *, ledger=None) -> None:
    """Attach a stamped container to a shared store Docker network with NO generic alias."""
    stamp = check_docker_container(config, deployment, container, "connect", ledger=ledger)
    if stamp.missing:
        raise RuntimeError(f"container {container} does not exist; cannot connect to {network}")
    result = shell.run(["docker", "network", "connect", network, container], timeout=30)
    if result.returncode and "already exists in network" not in result.stderr.lower():
        raise RuntimeError(
            result.stderr.strip() or f"docker network connect failed for {container} on {network}"
        )


def preflight(config, deployment, verb, *, ledger=None, audit=True):
    """Check the complete anchor and recorded units before changing lifecycle state."""
    from cobox.core import units

    check_anchor(config, deployment, verb, ledger=ledger if audit else None)
    for unit in {deployment.unit_name, deployment.deploy_unit_name} - {None, ""}:
        units.check_stop(unit, config=config, deployment=deployment, ledger=ledger, audit=audit)


def _safe_volume_segment(value: str, label: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or value in {".", ".."}
        or "/" in value
        or "\\" in value
        or "\x00" in value
    ):
        raise ValueError(f"invalid {label} segment: {value!r}")
    return value


def _atomic_write_fsync(path: Path, text: str) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        dir_fd = -1
        try:
            dir_fd = os.open(str(path.parent), os.O_RDONLY)
            os.fsync(dir_fd)
        except OSError:
            pass
        finally:
            if dir_fd >= 0:
                os.close(dir_fd)
    except BaseException:
        with suppress(OSError):
            temporary.unlink(missing_ok=True)
        raise


def volume_wrapper_symlink_error(wrapper_dir: Path, *, cow_root: Path | None = None) -> str | None:
    """Fail closed if a volume wrapper, its parents, sidecar, or data dir is a symlink."""
    wrapper_dir = Path(wrapper_dir)
    owner_dir = wrapper_dir.parent
    kind_dir = owner_dir.parent
    data_dir = wrapper_dir / VOLUME_DATA_DIR_NAME
    candidates = [
        (kind_dir, "volume root kind directory"),
        (owner_dir, "volume owner directory"),
        (wrapper_dir, "volume wrapper directory"),
        (wrapper_dir / VOLUME_MARKER_NAME, "volume ownership sidecar"),
        (data_dir, "volume data directory"),
    ]
    for candidate, label in candidates:
        if candidate.is_symlink():
            return f"{label} {candidate} is a symlink; refusing to follow"
    if cow_root is not None:
        root = Path(cow_root).resolve()
        for candidate, label in (
            (kind_dir, "volume root kind directory"),
            (owner_dir, "volume owner directory"),
            (wrapper_dir, "volume wrapper directory"),
        ):
            if candidate.exists() and not candidate.resolve().is_relative_to(root):
                return f"{label} {candidate} resolves outside {root}; refusing to follow"
        if wrapper_dir.exists() and data_dir.exists():
            expected_data = wrapper_dir.resolve() / VOLUME_DATA_DIR_NAME
            if data_dir.resolve() != expected_data:
                return f"volume data directory {data_dir} resolves outside {wrapper_dir}; refusing"
    return None


def _read_volume_marker_file(marker: Path) -> Stamp:
    try:
        text = marker.read_text(encoding="utf-8")
    except FileNotFoundError:
        return Stamp()
    except (OSError, UnicodeError) as error:
        return Stamp(error=str(error))
    stamp = decode(text)
    value = stamp.value
    if not isinstance(value, dict):
        return Stamp(error="invalid volume stamp")
    kind = value.get("kind")
    if kind not in {"deployment", "fixture"}:
        return Stamp(error="volume stamp missing valid kind")
    required = ("daemon", "volume", "cow_root", "driver", kind)
    if any(not isinstance(value.get(key), str) or not value[key].strip() for key in required):
        return Stamp(error="volume stamp missing required ownership fields")
    return stamp


def read_volume_stamp(wrapper_dir: Path, *, cow_root: Path | None = None) -> Stamp:
    """Read `cobox-owner.json` from `wrapper_dir`."""
    wrapper_dir = Path(wrapper_dir)
    if symlink_error := volume_wrapper_symlink_error(wrapper_dir, cow_root=cow_root):
        return Stamp(error=symlink_error)
    if not wrapper_dir.exists():
        return Stamp(missing=True)
    if not wrapper_dir.is_dir():
        return Stamp(error=f"volume path {wrapper_dir} is not a directory")
    marker = wrapper_dir / VOLUME_MARKER_NAME
    if marker.exists():
        return _read_volume_marker_file(marker)
    return Stamp()


def stamp_volume(
    config,
    wrapper_dir: Path,
    *,
    kind: str,
    volume: str,
    cow_root: Path,
    driver: str,
    deployment=None,
    fixture_id: str | None = None,
    ledger=None,
) -> dict:
    """Atomically write and fsync `cobox-owner.json` inside `wrapper_dir` BEFORE `data/` exists."""
    from cobox.core.daemon_leases import require_accepted

    if kind not in {"deployment", "fixture"}:
        raise ValueError(f"invalid volume kind: {kind!r}")
    _safe_volume_segment(volume, "volume")
    require_accepted(config, ledger=ledger)
    daemon = lock_identity(config, ledger.database if ledger else None)
    cow_root = Path(cow_root)
    wrapper_dir = Path(wrapper_dir)
    require_not_overlayfs(cow_root)
    require_not_overlayfs(wrapper_dir)
    if symlink_error := volume_wrapper_symlink_error(wrapper_dir, cow_root=cow_root):
        raise NotOwned(f"refusing to stamp volume {wrapper_dir}: {symlink_error}")
    if kind == "deployment":
        base = deployment_stamp(daemon, deployment)
        expected = {
            **base,
            "kind": "deployment",
            "volume": volume,
        }
        payload = {
            **expected,
            "instance": deployment.instance,
            "cow_root": str(cow_root.resolve()),
            "driver": driver,
        }
        instance = deployment.instance
    else:
        if not fixture_id or not isinstance(fixture_id, str):
            raise NotOwned(f"refusing to stamp fixture volume {wrapper_dir}: missing fixture id")
        _safe_volume_segment(fixture_id, "fixture")
        expected = {
            "daemon": daemon,
            "fixture": fixture_id,
            "kind": "fixture",
            "volume": volume,
        }
        payload = {
            **expected,
            "cow_root": str(cow_root.resolve()),
            "driver": driver,
        }
        instance = None

    wrapper_dir.mkdir(parents=True, exist_ok=True)
    require_not_overlayfs(wrapper_dir)
    if symlink_error := volume_wrapper_symlink_error(wrapper_dir, cow_root=cow_root):
        raise NotOwned(f"refusing to stamp volume {wrapper_dir}: {symlink_error}")
    marker = wrapper_dir / VOLUME_MARKER_NAME
    data_dir = wrapper_dir / VOLUME_DATA_DIR_NAME
    if marker.exists():
        existing = read_volume_stamp(wrapper_dir, cow_root=cow_root)
        check(
            existing,
            expected,
            "stamp",
            f"volume {wrapper_dir}",
            instance=instance,
            tool="filesystem",
            ledger=ledger,
        )
        return existing.value or payload
    if data_dir.exists() or data_dir.is_symlink():
        raise NotOwned(
            f"refusing to stamp volume {wrapper_dir}: data directory already exists without "
            f"{VOLUME_MARKER_NAME}; next: inspect {wrapper_dir} before retrying"
        )
    _atomic_write_fsync(marker, json.dumps(payload, sort_keys=True) + "\n")
    return payload


def check_volume(
    config,
    wrapper_dir: Path,
    verb: str,
    *,
    deployment=None,
    fixture_id: str | None = None,
    volume: str | None = None,
    cow_root: Path | None = None,
    ledger=None,
) -> Stamp:
    """Verify `<wrapper_dir>/cobox-owner.json` before any destructive volume effect."""
    from cobox.core.daemon_leases import require_accepted

    require_accepted(config, ledger=ledger)
    daemon = lock_identity(config, ledger.database if ledger else None)
    wrapper_dir = Path(wrapper_dir)
    stamp = read_volume_stamp(wrapper_dir, cow_root=cow_root)
    if deployment is not None and fixture_id is None:
        expected = {
            **deployment_stamp(daemon, deployment),
            "kind": "deployment",
        }
        if volume is not None:
            expected["volume"] = volume
        if stamp.missing:
            clear_refusal(ledger, deployment.instance, scope=f"{verb} volume {wrapper_dir}")
            return stamp
        check(
            stamp,
            expected,
            verb,
            f"volume {wrapper_dir}",
            instance=deployment.instance,
            tool="filesystem",
            ledger=ledger,
            predecessor=getattr(deployment, "taken_from_daemon", None),
            anchor=lambda: check_anchor(config, deployment, verb, ledger=ledger),
        )
        return stamp
    if fixture_id is not None:
        expected = {"daemon": daemon, "fixture": fixture_id, "kind": "fixture"}
        if volume is not None:
            expected["volume"] = volume
        check(
            stamp,
            expected,
            verb,
            f"volume {wrapper_dir}",
            tool="filesystem",
            ledger=ledger,
        )
        return stamp
    raise NotOwned(
        f"refusing to {verb} volume {wrapper_dir}: missing deployment or fixture identity"
    )


def replace_volume_stamp_for_takeover(
    wrapper_dir: Path,
    deployment,
    daemon: str,
    before_swap,
    *,
    cow_root: Path | None = None,
) -> None:
    """CAS-replace a dead predecessor daemon's volume sidecar stamp during ADR 0009 takeover."""
    wrapper_dir = Path(wrapper_dir)
    if symlink_error := volume_wrapper_symlink_error(wrapper_dir, cow_root=cow_root):
        raise NotOwned(f"refusing to take over volume {wrapper_dir}: {symlink_error}")
    if not wrapper_dir.exists():
        return
    lock_path = wrapper_dir / VOLUME_LOCK_NAME
    if lock_path.is_symlink():
        raise NotOwned(f"refusing to take over volume {wrapper_dir}: lock file is a symlink")
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        stamp = read_volume_stamp(wrapper_dir, cow_root=cow_root)
        if stamp.missing:
            return
        predecessor = getattr(deployment, "taken_from_daemon", None)
        owner = predecessor if predecessor and stamp.daemon == predecessor else daemon
        check(
            stamp,
            {"daemon": owner, "deployment": deployment.uid, "kind": "deployment"},
            "take over",
            f"volume {wrapper_dir}",
            instance=deployment.instance,
            tool="filesystem",
        )
        marker = wrapper_dir / VOLUME_MARKER_NAME
        if stamp.daemon == daemon:
            return
        updated_text = json.dumps({**(stamp.value or {}), "daemon": daemon}, sort_keys=True) + "\n"
        before_swap()
        _atomic_write_fsync(marker, updated_text)
