"""Host inspection, starter config generation (`cobox init`), and health checks (`cobox doctor`)."""

from __future__ import annotations

import grp
import ipaddress
import json
import os
import pwd
import shlex
import shutil
import socket
import subprocess
import tempfile
import tomllib
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import yaml

from cobox.core import ownership, shell
from cobox.core.config import (
    BUILTIN_FORK_TOOL,
    Config,
    Storage,
    config_path,
    env_get,
    hardware_ceilings,
    host_cpu_count,
    host_memory_total_bytes,
    load_config,
    load_defaults,
    primary_config_path,
    redact_postgres_text,
)
from cobox.core.install import (
    POSTGRES_URL_TOOLS,
    missing_tools,
    preflight_fork_tool,
    unit_path,
)
from cobox.core.version import cli_prog, install_invocation

SYSTEMD_REACHABLE_STATES = {"running", "degraded", "starting", "initializing", "maintenance"}
HOST_TOOLS = ("git", "docker", "podman", "kubectl")
DOCKER_DAEMON_JSON = Path("/etc/docker/daemon.json")
DOCKER_ADDRESS_POOL_REMEDIATION = (
    'add {"default-address-pools": [{"base": "10.200.0.0/16", "size": 24}]} '
    "to /etc/docker/daemon.json and restart docker (operator only on a shared host)"
)


class InitRefused(FileExistsError):
    """Refusal raised by `cobox init` with an actionable `next_command`."""

    def __init__(self, reason: str, *, next_command: str):
        self.reason = reason
        self.next_command = next_command
        super().__init__(f"{reason}; next: {next_command}")


def _current_user() -> str:
    env_user = os.environ.get("USER")
    if env_user:
        return env_user
    try:
        return pwd.getpwuid(os.getuid()).pw_name
    except KeyError:
        return str(os.getuid())


def _current_group() -> str:
    try:
        return grp.getgrgid(os.getgid()).gr_name
    except KeyError:
        return str(os.getgid())


def _systemd_mount_unit_name(mount_path: Path) -> str:
    """Escape an absolute mount path into its canonical systemd `.mount` unit name."""
    cleaned = os.path.normpath(str(mount_path)).strip("/")
    if not cleaned:
        return "-.mount"
    escaped: list[str] = []
    for index, char in enumerate(cleaned):
        if char == "/":
            escaped.append("-")
        elif char == "-":
            escaped.append("\\x2d")
        elif char == "." and index == 0:
            escaped.append("\\x2e")
        elif char.isalnum() or char in {":", "_", "."}:
            escaped.append(char)
        else:
            for byte in char.encode("utf-8"):
                escaped.append(f"\\x{byte:02x}")
    return "".join(escaped) + ".mount"


def render_cow_image_plan(
    path: Path | None = None,
    *,
    image_path: Path | None = None,
    mount_path: Path | None = None,
    size_gib: int = 50,
    user: str | None = None,
    group: str | None = None,
) -> dict[str, Any]:
    """Build the read-only offline Btrfs CoW loopback image bootstrap plan (ADR 0027).

    Never invokes sudo and never modifies the host filesystem or config.toml.
    """
    if type(size_gib) is not int or size_gib <= 0:
        raise ValueError(
            f"--size-gib must be a positive integer (got {size_gib!r}); "
            "next: pass e.g. `cobox init --cow-image --size-gib 50`"
        )
    target = (path or config_path()).expanduser()
    flag = _config_flag(path)
    config: Config = load_defaults()
    if target.exists():
        try:
            config = load_config(target, create=False)
        except (OSError, ValueError, TypeError, KeyError):
            config = load_defaults()

    if image_path is not None:
        resolved_image = image_path.expanduser()
        if not resolved_image.is_absolute():
            raise ValueError(
                f"--image-path must be an absolute path (got {image_path}); "
                "next: pass an absolute path such as /var/lib/cobox/cow-volumes.img"
            )
    else:
        resolved_image = config.state_dir / "cow-volumes.img"

    if mount_path is not None:
        resolved_mount = mount_path.expanduser()
        if not resolved_mount.is_absolute():
            raise ValueError(
                f"--mount-path must be an absolute path (got {mount_path}); "
                "next: pass an absolute path such as /var/lib/cobox/volumes"
            )
    else:
        resolved_mount = config.cow_root

    owner_user = user or _current_user()
    owner_group = group or _current_group()
    mount_unit_name = _systemd_mount_unit_name(resolved_mount)
    mount_unit_path = f"/etc/systemd/system/{mount_unit_name}"
    fstrim_service_name = "cobox-cow-fstrim.service"
    fstrim_timer_name = "cobox-cow-fstrim.timer"

    mount_unit = (
        "[Unit]\n"
        "Description=cobox CoW Btrfs volume store\n"
        "Before=docker.service\n"
        "\n"
        "[Mount]\n"
        f"What={resolved_image}\n"
        f"Where={resolved_mount}\n"
        "Type=btrfs\n"
        "Options=loop,user_subvol_rm_allowed,discard=async,noatime\n"
        "\n"
        "[Install]\n"
        "WantedBy=multi-user.target\n"
    )
    fstrim_service = (
        "[Unit]\n"
        "Description=Trim cobox CoW Btrfs loopback volume store\n"
        f"RequiresMountsFor={resolved_mount}\n"
        "\n"
        "[Service]\n"
        "Type=oneshot\n"
        f"ExecStart=/usr/sbin/fstrim -v {shlex.quote(str(resolved_mount))}\n"
    )
    fstrim_timer = (
        "[Unit]\n"
        "Description=Weekly fstrim for cobox CoW Btrfs loopback volume store\n"
        "\n"
        "[Timer]\n"
        "OnCalendar=weekly\n"
        "Persistent=true\n"
        "\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )
    config_snippet = f'[storage]\ncow_root = {json.dumps(str(resolved_mount))}\ndriver = "btrfs"\n'
    q_img = shlex.quote(str(resolved_image))
    q_img_dir = shlex.quote(str(resolved_image.parent))
    q_mnt = shlex.quote(str(resolved_mount))
    q_unit_path = shlex.quote(mount_unit_path)
    q_unit_name = shlex.quote(mount_unit_name)
    q_owner = shlex.quote(f"{owner_user}:{owner_group}")
    script = (
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "\n"
        "if ! command -v mkfs.btrfs >/dev/null 2>&1; then\n"
        '  echo "mkfs.btrfs not found; install btrfs-progs first" >&2\n'
        "  exit 1\n"
        "fi\n"
        "\n"
        f"mkdir -p {q_img_dir} {q_mnt}\n"
        f"if [ -d {q_mnt} ] && ! mountpoint -q {q_mnt} && "
        f'[ -n "$(ls -A {q_mnt} 2>/dev/null)" ]; then\n'
        f'  echo "refusing to mount over non-empty {resolved_mount}: '
        'existing volumes would be hidden" >&2\n'
        f'  echo "move or back up {resolved_mount} first, or pass --mount-path '
        'to choose an empty path" >&2\n'
        "  exit 1\n"
        "fi\n"
        f"if [ ! -e {q_img} ]; then\n"
        f"  truncate -s {size_gib}G {q_img}\n"
        f"  mkfs.btrfs -L cobox-cow {q_img}\n"
        "fi\n"
        "\n"
        f"cat <<'EOF' > {q_unit_path}\n"
        f"{mount_unit}"
        "EOF\n"
        "\n"
        f"cat <<'EOF' > /etc/systemd/system/{fstrim_service_name}\n"
        f"{fstrim_service}"
        "EOF\n"
        "\n"
        f"cat <<'EOF' > /etc/systemd/system/{fstrim_timer_name}\n"
        f"{fstrim_timer}"
        "EOF\n"
        "\n"
        "systemctl daemon-reload\n"
        f"systemctl enable --now {q_unit_name}\n"
        f"chown {q_owner} {q_mnt}\n"
        f"systemctl enable --now {fstrim_timer_name}\n"
    )
    return {
        "ok": True,
        "config_path": str(target),
        "image_path": str(resolved_image),
        "mount_path": str(resolved_mount),
        "size_gib": size_gib,
        "owner": f"{owner_user}:{owner_group}",
        "mount_options": "loop,user_subvol_rm_allowed,discard=async,noatime",
        "mount_unit_name": mount_unit_name,
        "mount_unit_path": mount_unit_path,
        "mount_unit": mount_unit,
        "fstrim_service_name": fstrim_service_name,
        "fstrim_service": fstrim_service,
        "fstrim_timer_name": fstrim_timer_name,
        "fstrim_timer": fstrim_timer,
        "config_snippet": config_snippet,
        "script": script,
        "next": [
            "review and run the generated bootstrap script once with sudo",
            f"add the [storage] snippet to {target}",
            f"cobox doctor{flag}",
        ],
    }


def _probe_systemd_user(search_path: str) -> dict[str, Any]:
    executable = shutil.which("systemctl", path=search_path)
    if not executable:
        return {
            "available": False,
            "state": "missing",
            "detail": "systemctl not found on PATH",
        }
    try:
        result = shell.run([executable, "--user", "is-system-running"], timeout=5)
    except (OSError, subprocess.TimeoutExpired) as error:
        return {"available": False, "state": "unavailable", "detail": str(error)}
    state = result.stdout.strip()
    if state in SYSTEMD_REACHABLE_STATES:
        return {"available": True, "state": state, "detail": None}
    detail = result.stderr.strip() or state or f"exited with status {result.returncode}"
    return {"available": False, "state": state or "unavailable", "detail": detail}


def _probe_linger(user: str, search_path: str) -> dict[str, Any]:
    executable = shutil.which("loginctl", path=search_path)
    if not executable:
        return {
            "user": user,
            "state": "unknown",
            "detail": "loginctl not found on PATH",
        }
    try:
        result = shell.run(
            [executable, "show-user", user, "-p", "Linger", "--value"],
            timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return {"user": user, "state": "unknown", "detail": str(error)}
    value = result.stdout.strip().lower()
    if result.returncode == 0 and value in {"yes", "no"}:
        return {"user": user, "state": value, "detail": None}
    detail = (
        result.stderr.strip() or result.stdout.strip() or f"exited with status {result.returncode}"
    )
    return {"user": user, "state": "unknown", "detail": detail}


def inspect_host(
    *,
    search_path: str | None = None,
    proc_root: Path = Path("/proc"),
    user: str | None = None,
) -> dict[str, Any]:
    """Read-only inspection of host hardware, runtimes, systemd --user, and linger."""
    effective_path = os.environ.get("PATH", "") if search_path is None else search_path
    cpus = host_cpu_count()
    memory_total_bytes = host_memory_total_bytes(proc_root)
    memory_total_gib = (
        round(memory_total_bytes / (1024**3), 1) if memory_total_bytes is not None else None
    )
    derived = hardware_ceilings(cpus=cpus, total_memory_bytes=memory_total_bytes)
    tools = {name: shutil.which(name, path=effective_path) for name in HOST_TOOLS}
    username = user or _current_user()
    return {
        "cpus": cpus,
        "memory_total_bytes": memory_total_bytes,
        "memory_total_gib": memory_total_gib,
        "derived_ceilings": derived,
        "tools": tools,
        "systemd_user": _probe_systemd_user(effective_path),
        "linger": _probe_linger(username, effective_path),
    }


def render_starter_config(host: dict[str, Any]) -> str:
    """Render a minimal, valid starter config.toml with zero apps required."""
    cpus = host["cpus"]
    mem_gib = host["memory_total_gib"]
    mem_label = f"{mem_gib:g} GiB" if mem_gib is not None else "unknown"
    load1_max = host["derived_ceilings"]["load1_max"]
    mem_min = host["derived_ceilings"]["mem_available_min_gib"]
    return (
        "# cobox configuration generated by `cobox init`.\n"
        "# Shipped defaults live in defaults.toml in the installed cobox package;\n"
        "# this file holds only this machine's overrides.\n"
        "#\n"
        f"# Detected host: {cpus} CPUs, {mem_label} RAM\n"
        f"# Derived ceilings (active while unset): load1_max = {load1_max:g}, "
        f"mem_available_min_gib = {mem_min:g}\n"
        "# Kubernetes is disabled by default (kubernetes = false).\n"
        "\n"
        "# Override capacity ceilings only if the hardware-relative defaults do not fit:\n"
        "# [ceilings]\n"
        f"# load1_max = {load1_max:g}\n"
        f"# mem_available_min_gib = {mem_min:g}\n"
        "\n"
        "# Configure job class priorities or enablement locks if needed:\n"
        "# [classes.build]\n"
        '# priority = "foreground"\n'
        "# enabled = true\n"
        "\n"
        "# Check for cobox updates; set before `cobox install`, or rerun it, to enable the timer:\n"
        "# [update]\n"
        '# repository = "Ascending-AI/cobox"\n'
        '# mode = "check"  # report only; "auto" applies updates\n'
        "\n"
        "# Zero apps are required for job admission (`cobox run`).\n"
        "# Add applications when ready by adding an [apps.<name>] entry below and restarting:\n"
        "# [apps.myapp]\n"
        '# repository = "/abs/path/to/app"\n'
        "\n"
        "# Large volume fixtures on ext4: see `cobox init --cow-image` for [storage].\n"
    )


def _config_flag(path: Path | None) -> str:
    return f" --config {shlex.quote(str(path))}" if path is not None else ""


def _install_next(path: Path | None, target: Path, config: Config | None = None) -> str:
    prog = install_invocation()
    env_var = "COBOX_CONFIG"
    is_custom = path is not None or target.resolve() != primary_config_path().resolve()
    daemon_id: str | None = None
    if config is not None:
        try:
            daemon_id = config.require_daemon_id()
        except ValueError:
            daemon_id = None
    if daemon_id is not None and daemon_id != "box":
        return (
            f"{env_var}={shlex.quote(str(target))} {prog} install "
            "(or use runbooks/isolated-serve.py for isolated validation)"
        )
    if is_custom:
        return f"{env_var}={shlex.quote(str(target))} {prog} install"
    return f"{prog} install"


def init_config(path: Path | None = None, *, force: bool = False) -> dict[str, Any]:
    """Inspect the host and write a clean starter config.toml."""
    prog = cli_prog()
    inv = install_invocation()
    target = (path or config_path()).expanduser()
    flag = _config_flag(path)
    next_overwrite = (
        f"run `{inv} init --force{flag}` to overwrite, or `{inv} doctor{flag}` to inspect it"
    )
    existed = target.exists() or target.is_symlink()
    if existed and not force:
        kind = "dangling symlink" if target.is_symlink() and not target.exists() else "config"
        raise InitRefused(f"{kind} already exists at {target}", next_command=next_overwrite)
    host = inspect_host()
    content = render_starter_config(host)
    # Guarantee generated starter config is always valid TOML before touching disk.
    tomllib.loads(content)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=target.parent,
            prefix=".config-",
            suffix=".tmp",
            delete=False,
        ) as stream:
            temporary = Path(stream.name)
            stream.write(content)
        if force:
            os.replace(temporary, target)
            temporary = None
        else:
            try:
                os.link(temporary, target)
            except FileExistsError as error:
                raise InitRefused(
                    f"config already exists at {target}", next_command=next_overwrite
                ) from error
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    if host["systemd_user"]["available"]:
        next_steps = [_install_next(path, target), f"{prog} doctor{flag}"]
    else:
        next_steps = [f"{inv} doctor{flag} (systemd --user is required before `{inv} install`)"]
    return {
        "config_path": str(target),
        "overwritten": existed,
        "host": host,
        "next": next_steps,
    }


def _check(
    name: str,
    status: str,
    summary: str,
    *,
    next_step: str | None = None,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "name": name,
        "status": status,
        "summary": summary,
        "next": next_step,
        "details": details or {},
    }


def _check_kubernetes(config: Config, search_path: str, config_file: Path) -> dict[str, Any]:
    if not config.kubernetes:
        return _check(
            "kubernetes",
            "ok",
            "disabled (kubernetes = false); kubectl not required",
            details={"enabled": False},
        )
    kubectl = shutil.which("kubectl", path=search_path)
    if not kubectl:
        return _check(
            "kubernetes",
            "fail",
            f"kubernetes = true but kubectl is missing on unit PATH ({search_path})",
            next_step=f"install kubectl on PATH or set kubernetes = false in {config_file}",
            details={"enabled": True, "kubectl": None},
        )
    if not config.kubeconfig.is_file():
        return _check(
            "kubernetes",
            "fail",
            f"kubeconfig not found at {config.kubeconfig}",
            next_step=f"fix kubeconfig in {config_file} or set kubernetes = false",
            details={"enabled": True, "kubeconfig": str(config.kubeconfig)},
        )
    try:
        result = shell.run(
            [
                kubectl,
                "config",
                "view",
                "--raw",
                "--flatten",
                "--minify",
                "-o",
                "json",
                f"--kubeconfig={config.kubeconfig}",
                f"--context={config.kube_context}",
            ],
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return _check(
            "kubernetes",
            "fail",
            f"could not inspect kubeconfig context {config.kube_context!r}: {error}",
            next_step=f"fix kubeconfig/kube_context in {config_file} or set kubernetes = false",
            details={"enabled": True, "context": config.kube_context},
        )
    if result.returncode != 0:
        detail = result.stderr.strip() or f"kubectl exited with status {result.returncode}"
        return _check(
            "kubernetes",
            "fail",
            f"kube_context {config.kube_context!r} is unusable: {detail}",
            next_step=f"fix kubeconfig/kube_context in {config_file} or set kubernetes = false",
            details={"enabled": True, "context": config.kube_context},
        )
    try:
        pinned = json.loads(result.stdout)
        server = pinned["clusters"][0]["cluster"]["server"]
        host = urlsplit(server).hostname
        if not host:
            raise ValueError("cluster server has no host")
        addresses = {ipaddress.ip_address(info[4][0]) for info in socket.getaddrinfo(host, None)}
        if any(not address.is_loopback for address in addresses):
            ip_result = shell.run(["ip", "-j", "address"], timeout=5)
            local = {
                ipaddress.ip_address(address["local"])
                for interface in json.loads(ip_result.stdout or "[]")
                for address in interface.get("addr_info", [])
            }
            if any(not address.is_loopback and address not in local for address in addresses):
                return _check(
                    "kubernetes",
                    "fail",
                    f"kube_context {config.kube_context!r} points to non-local server {server!r}",
                    next_step=(
                        f"point kube_context to a local cluster or set kubernetes = false "
                        f"in {config_file}"
                    ),
                    details={"enabled": True, "context": config.kube_context, "server": server},
                )
    except (KeyError, IndexError, ValueError, OSError, subprocess.TimeoutExpired) as error:
        return _check(
            "kubernetes",
            "fail",
            f"kube_context {config.kube_context!r} cluster validation failed: {error}",
            next_step=f"fix kubeconfig/kube_context in {config_file} or set kubernetes = false",
            details={"enabled": True, "context": config.kube_context},
        )
    return _check(
        "kubernetes",
        "ok",
        f"context {config.kube_context!r} reaches local server {server}",
        details={"enabled": True, "context": config.kube_context, "server": server},
    )


def _check_apps(config: Config, config_file: Path) -> dict[str, Any]:
    entries = config.app_entries
    if not entries:
        return _check(
            "apps",
            "ok",
            "0 apps configured (admission-only mode)",
            details={"count": 0},
        )
    bad = []
    for app in entries:
        label = app.name or "default"
        if app.repository is None or not app.repository.is_dir():
            bad.append(f"{label}: missing directory {app.repository}")
            continue
        if not (app.repository / ".git").exists():
            bad.append(f"{label}: {app.repository} is not a git repository")
    if bad:
        return _check(
            "apps",
            "fail",
            "; ".join(bad),
            next_step=f"fix repository paths in {config_file}",
            details={"count": len(entries), "errors": bad},
        )
    return _check(
        "apps",
        "ok",
        f"{len(entries)} app(s) configured",
        details={"count": len(entries), "apps": [app.name or "default" for app in entries]},
    )


def _check_stores(config: Config, search_path: str, config_file: Path) -> dict[str, Any]:
    if not config.has_apps:
        return _check(
            "stores",
            "ok",
            "no stores configured (admission-only mode)",
            details={"postgres": [], "qdrant": []},
        )
    pg_stores = config.stores_of("postgres")
    qdrant_stores = config.stores_of("qdrant")
    failures: list[str] = []
    warnings: list[str] = []
    next_steps: list[str] = []
    checked_pg: list[str] = []
    checked_qdrant: list[str] = []

    for name, store in sorted(pg_stores.items()):
        settings = store.settings
        has_url = bool(settings.postgres_url)
        has_container = bool(settings.postgres_container)
        has_k8s = bool(settings.postgres_namespace or settings.postgres_target)
        if not has_url and not has_container and not has_k8s:
            continue
        checked_pg.append(name)
        if has_url:
            missing_pg = [
                tool for tool in POSTGRES_URL_TOOLS if not shutil.which(tool, path=search_path)
            ]
            if missing_pg:
                failures.append(
                    f"postgres store {name!r} uses direct URL transport but "
                    f"{', '.join(missing_pg)} missing on PATH"
                )
                next_steps.append(
                    "install PostgreSQL client tools (e.g. postgresql-client) or put their "
                    "directory on PATH"
                )
        elif has_container:
            if not shutil.which("docker", path=search_path):
                failures.append(f"postgres store {name!r} uses docker exec but docker is missing")
                next_steps.append("install docker or update the PostgreSQL store config")
        elif has_k8s and not config.kubernetes:
            failures.append(f"postgres store {name!r} uses Kubernetes exec but kubernetes = false")
            next_steps.append(f"set kubernetes = true or configure container in {config_file}")

    for name, store in sorted(qdrant_stores.items()):
        settings = store.settings
        if not settings.qdrant_http_url:
            continue
        checked_qdrant.append(name)
        headers = {"Host": settings.qdrant_host} if settings.qdrant_host else {}
        try:
            with httpx.Client(
                base_url=settings.qdrant_http_url, headers=headers, timeout=3.0
            ) as client:
                response = client.get("/healthz")
                if response.status_code >= 500:
                    warnings.append(f"qdrant store {name!r} returned HTTP {response.status_code}")
                    next_steps.append(f"check Qdrant at {settings.qdrant_http_url}")
        except httpx.HTTPError as error:
            warnings.append(
                f"qdrant store {name!r} unreachable at {settings.qdrant_http_url}: {error}"
            )
            next_steps.append(f"verify Qdrant is running at {settings.qdrant_http_url}")

    details = {
        "postgres": checked_pg,
        "qdrant": checked_qdrant,
        "failures": failures,
        "warnings": warnings,
    }
    if failures:
        return _check(
            "stores",
            "fail",
            "; ".join(failures),
            next_step=next_steps[0] if next_steps else f"check store settings in {config_file}",
            details=details,
        )
    if warnings:
        return _check(
            "stores",
            "warn",
            "; ".join(warnings),
            next_step=next_steps[0] if next_steps else f"check store settings in {config_file}",
            details=details,
        )
    if not checked_pg and not checked_qdrant:
        return _check("stores", "ok", "no external stores configured", details=details)
    return _check(
        "stores",
        "ok",
        f"configured stores ready (postgres={len(checked_pg)}, qdrant={len(checked_qdrant)})",
        details=details,
    )


def _probe_xfs_reflink(cow_root: Path, search_path: str) -> tuple[bool, str | None]:
    """Probe FICLONE/reflink support on XFS without creating `cow_root`."""
    cp_bin = shutil.which("cp", path=search_path)
    if not cp_bin:
        return False, "cp not found on PATH"
    probe_dir = cow_root
    while not probe_dir.exists() and probe_dir != probe_dir.parent:
        probe_dir = probe_dir.parent
    if not probe_dir.is_dir():
        return False, f"no existing directory to probe under {cow_root}"
    src_path: Path | None = None
    dst_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=probe_dir, prefix=".cobox-doctor-reflink-src-", delete=False
        ) as handle:
            handle.write(b"cobox-reflink-probe\n")
            src_path = Path(handle.name)
        dst_path = src_path.with_name(src_path.name + ".dst")
        result = shell.run([cp_bin, "--reflink=always", str(src_path), str(dst_path)], timeout=10)
        if result.returncode == 0:
            return True, None
        detail = (
            result.stderr.strip() or result.stdout.strip() or f"cp exited with {result.returncode}"
        )
        return False, detail
    except (OSError, subprocess.TimeoutExpired) as error:
        return False, str(error)
    finally:
        if dst_path is not None:
            dst_path.unlink(missing_ok=True)
        if src_path is not None:
            src_path.unlink(missing_ok=True)


def _check_storage(
    config: Config,
    search_path: str,
    config_file: Path,
    *,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> dict[str, Any]:
    cow_root = config.cow_root
    storage = config.storage
    try:
        magic, fs_name = ownership.filesystem_type(cow_root)
    except OSError as error:
        return _check(
            "storage",
            "fail",
            f"could not inspect cow_root {cow_root}: {error}",
            next_step=f"fix [storage].cow_root in {config_file} or run `cobox init --cow-image`",
            details={"cow_root": str(cow_root), "driver": storage.driver},
        )

    base_details: dict[str, Any] = {
        "cow_root": str(cow_root),
        "filesystem": fs_name,
        "filesystem_magic": f"0x{magic:x}",
        "configured_driver": storage.driver,
        "fallback": storage.fallback,
        "copy_cap_bytes": storage.copy_cap_bytes,
    }

    if magic == ownership.OVERLAYFS_SUPER_MAGIC:
        return _check(
            "storage",
            "fail",
            f"cow_root {cow_root} is on OverlayFS, which is banned for CoW volume fixtures",
            next_step=(
                f"point [storage].cow_root to a non-OverlayFS path in {config_file} "
                "or run `cobox init --cow-image`"
            ),
            details={**base_details, "cow": False},
        )

    if storage.driver == "zfs":
        zfs_bin = shutil.which("zfs", path=search_path)
        if not zfs_bin:
            return _check(
                "storage",
                "fail",
                (
                    f"storage.driver = 'zfs' (dataset {storage.zfs_dataset}) "
                    "but zfs is missing on PATH"
                ),
                next_step="install zfs utilities or run `cobox init --cow-image`",
                details={**base_details, "zfs_dataset": storage.zfs_dataset, "cow": False},
            )
        try:
            result = shell.run(
                [zfs_bin, "list", "-H", "-o", "name,mountpoint", storage.zfs_dataset or ""],
                timeout=10,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            return _check(
                "storage",
                "fail",
                f"ZFS dataset {storage.zfs_dataset!r} probe failed: {error}",
                next_step="delegate and mount the ZFS dataset or run `cobox init --cow-image`",
                details={**base_details, "zfs_dataset": storage.zfs_dataset, "cow": False},
            )
        if result.returncode != 0:
            detail = result.stderr.strip() or f"zfs exited with status {result.returncode}"
            return _check(
                "storage",
                "fail",
                f"ZFS dataset {storage.zfs_dataset!r} unavailable: {detail}",
                next_step="delegate and mount the ZFS dataset or run `cobox init --cow-image`",
                details={**base_details, "zfs_dataset": storage.zfs_dataset, "cow": False},
            )
        return _check(
            "storage",
            "ok",
            f"cow_root {cow_root} configured for zfs dataset {storage.zfs_dataset} (kernel-ro CoW)",
            details={
                **base_details,
                "effective_driver": "zfs",
                "zfs_dataset": storage.zfs_dataset,
                "cow": True,
                "immutability": "kernel-ro",
            },
        )

    if magic == ownership.BTRFS_SUPER_MAGIC and storage.driver in {"auto", "btrfs"}:
        has_opt, mount_point = ownership.btrfs_mount_has_user_subvol_rm_allowed(
            cow_root, mountinfo_path=mountinfo_path
        )
        if not has_opt:
            target_mount = mount_point or str(cow_root)
            return _check(
                "storage",
                "fail",
                f"cow_root {cow_root} is on Btrfs ({target_mount}) without user_subvol_rm_allowed",
                next_step=(
                    f"sudo mount -o remount,user_subvol_rm_allowed {target_mount} "
                    "(or run `cobox init --cow-image`)"
                ),
                details={
                    **base_details,
                    "mount_point": target_mount,
                    "user_subvol_rm_allowed": False,
                    "cow": False,
                },
            )
        btrfs_bin = shutil.which("btrfs", path=search_path)
        if not btrfs_bin:
            return _check(
                "storage",
                "fail",
                f"cow_root {cow_root} is on Btrfs but btrfs CLI is missing on PATH",
                next_step="install btrfs-progs",
                details={
                    **base_details,
                    "mount_point": mount_point,
                    "user_subvol_rm_allowed": True,
                    "cow": False,
                },
            )
        return _check(
            "storage",
            "ok",
            f"cow_root {cow_root} on btrfs (user_subvol_rm_allowed enabled; kernel-ro CoW)",
            details={
                **base_details,
                "effective_driver": "btrfs",
                "mount_point": mount_point,
                "user_subvol_rm_allowed": True,
                "cow": True,
                "immutability": "kernel-ro",
            },
        )

    if magic == ownership.XFS_SUPER_MAGIC and storage.driver in {"auto", "xfs-reflink"}:
        reflink_ok, reflink_detail = _probe_xfs_reflink(cow_root, search_path)
        if reflink_ok:
            return _check(
                "storage",
                "ok",
                f"cow_root {cow_root} on xfs (xfs-reflink verified; posix-ro immutability)",
                details={
                    **base_details,
                    "effective_driver": "xfs-reflink",
                    "reflink": True,
                    "cow": True,
                    "immutability": "posix-ro",
                },
            )
        if storage.driver == "xfs-reflink" or storage.fallback == "refuse":
            return _check(
                "storage",
                "fail",
                f"cow_root {cow_root} is on XFS without reflink support ({reflink_detail})",
                next_step=(
                    "reformat XFS with `mkfs.xfs -m reflink=1` or run `cobox init --cow-image`"
                ),
                details={
                    **base_details,
                    "effective_driver": None,
                    "reflink": False,
                    "cow": False,
                },
            )
        cap_mib = round(storage.copy_cap_bytes / (1024 * 1024), 1)
        return _check(
            "storage",
            "warn",
            f"cow_root {cow_root} is on XFS without reflink support ({reflink_detail}); "
            f"volume fixtures fall back to copy (cap {cap_mib:g} MiB, fallback={storage.fallback})",
            next_step="cobox init --cow-image",
            details={
                **base_details,
                "effective_driver": "copy",
                "reflink": False,
                "cow": False,
                "immutability": "posix-ro",
            },
        )

    if storage.driver in {"btrfs", "xfs-reflink"}:
        return _check(
            "storage",
            "fail",
            f"storage.driver = {storage.driver!r} does not match {fs_name} at {cow_root}",
            next_step="cobox init --cow-image",
            details={**base_details, "cow": False},
        )

    if storage.fallback == "refuse":
        return _check(
            "storage",
            "fail",
            f"cow_root {cow_root} is on non-CoW {fs_name} and storage.fallback = 'refuse'",
            next_step="cobox init --cow-image",
            details={**base_details, "effective_driver": None, "cow": False},
        )

    cap_mib = round(storage.copy_cap_bytes / (1024 * 1024), 1)
    extra = (
        ' (ZFS requires explicit driver = "zfs" and zfs_dataset)'
        if magic == ownership.ZFS_SUPER_MAGIC
        else ""
    )
    return _check(
        "storage",
        "warn",
        f"cow_root {cow_root} is on non-CoW {fs_name}{extra}; volume fixtures fall back to "
        f"copy (cap {cap_mib:g} MiB, fallback={storage.fallback})",
        next_step="cobox init --cow-image",
        details={
            **base_details,
            "effective_driver": "copy",
            "cow": False,
            "immutability": "posix-ro",
        },
    )


def _volumes_in_use(config: Config) -> bool:
    """Return True when `[storage]` is explicitly configured or any app may use volumes."""
    if config.storage != Storage():
        return True
    for app in config.app_entries:
        if app.repository is None:
            return True
        manifest_path = app.repository / "cobox.yaml"
        if not manifest_path.is_file():
            return True
        try:
            doc = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, yaml.YAMLError, ValueError):
            return True
        if not isinstance(doc, dict):
            return True
        if doc.get("volumes") or doc.get("adapter"):
            return True
    return False


def _container_apps(config: Config | None) -> list[str]:
    """Return configured app names whose cobox.yaml declares `runtime: container`."""
    if config is None:
        return []
    found: list[str] = []
    for app in config.app_entries:
        if app.repository is None:
            continue
        candidate = app.repository / "cobox.yaml"
        manifest_path = candidate if candidate.is_file() else None
        if manifest_path is None:
            continue
        try:
            doc = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, yaml.YAMLError, ValueError):
            continue
        if isinstance(doc, dict) and doc.get("runtime") == "container":
            found.append(app.name or str(doc.get("app") or "default"))
    return found


def _observed_bridge_prefixes(docker_bin: str) -> list[int]:
    """Best-effort inspection of active Docker bridge subnet prefix lengths."""
    try:
        listed = shell.run(
            [docker_bin, "network", "ls", "--filter", "driver=bridge", "--format", "{{.Name}}"],
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    if listed.returncode != 0:
        return []
    names = [line.strip() for line in listed.stdout.splitlines() if line.strip()]
    if not names:
        return []
    try:
        inspected = shell.run([docker_bin, "network", "inspect", *names], timeout=5)
    except (OSError, subprocess.SubprocessError):
        return []
    if inspected.returncode != 0:
        return []
    try:
        payload = json.loads(inspected.stdout)
    except ValueError:
        return []
    if not isinstance(payload, list):
        return []
    prefixes: list[int] = []
    for net in payload:
        if not isinstance(net, dict):
            continue
        ipam = net.get("IPAM") or {}
        configs = ipam.get("Config") or []
        if not isinstance(configs, list):
            continue
        for item in configs:
            subnet = item.get("Subnet") if isinstance(item, dict) else None
            if not isinstance(subnet, str):
                continue
            try:
                network = ipaddress.ip_network(subnet, strict=False)
            except ValueError:
                continue
            if network.version != 4:
                continue
            prefixes.append(network.prefixlen)
    return sorted(set(prefixes))


def _check_docker_address_pools(
    config: Config | None,
    host: dict[str, Any],
    search_path: str,
    *,
    daemon_json_path: Path = DOCKER_DAEMON_JSON,
) -> dict[str, Any] | None:
    """Warn when Docker uses default /16 bridge address pools that risk subnet exhaustion."""
    container_apps = _container_apps(config)
    docker_bin = host["tools"].get("docker") or shutil.which("docker", path=search_path)
    if not docker_bin:
        if not container_apps:
            return None
        return _check(
            "docker",
            "fail",
            f"app(s) {', '.join(container_apps)} use runtime 'container', "
            "but docker is missing on PATH",
            next_step="install docker and ensure it is on PATH",
            details={"docker": None, "container_apps": container_apps},
        )

    configured_pools: list[dict[str, Any]] | None = None
    daemon_json_error: str | None = None
    if daemon_json_path.exists():
        try:
            raw = json.loads(daemon_json_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                pools = raw.get("default-address-pools")
                if isinstance(pools, list):
                    configured_pools = [p for p in pools if isinstance(p, dict)]
        except (OSError, UnicodeError, ValueError) as error:
            daemon_json_error = str(error)

    if configured_pools:
        sizes = [
            p.get("size")
            for p in configured_pools
            if type(p.get("size")) is int and 1 <= p["size"] <= 32
        ]
        summary_pools = ", ".join(
            f"{p.get('base', '?')}/{p.get('size', '?')}" for p in configured_pools
        )
        details = {
            "docker": docker_bin,
            "daemon_json": str(daemon_json_path),
            "configured_pools": configured_pools,
            "container_apps": container_apps,
        }
        if sizes and all(size > 16 for size in sizes):
            return _check(
                "docker",
                "ok",
                f"Docker default-address-pools configured ({summary_pools})",
                details=details,
            )
        smallest = min(sizes) if sizes else 16
        return _check(
            "docker",
            "warn",
            f"Docker default-address-pools uses /{smallest} subnets ({summary_pools}), "
            "which risks bridge subnet exhaustion across concurrent container stacks",
            next_step=DOCKER_ADDRESS_POOL_REMEDIATION,
            details=details,
        )

    observed = _observed_bridge_prefixes(docker_bin)
    details = {
        "docker": docker_bin,
        "daemon_json": str(daemon_json_path),
        "daemon_json_error": daemon_json_error,
        "configured_pools": None,
        "observed_bridge_prefixes": observed,
        "container_apps": container_apps,
    }
    if daemon_json_error and observed and all(prefix > 16 for prefix in observed):
        return _check(
            "docker",
            "ok",
            f"Docker bridge networks use /{min(observed)} subnets",
            details=details,
        )
    prefix_note = (
        f" (observed bridge subnets: {', '.join(f'/{p}' for p in observed)})" if observed else ""
    )
    return _check(
        "docker",
        "warn",
        f"Docker has no default-address-pools in {daemon_json_path} and defaults to /16 "
        f"bridge subnets{prefix_note}, risking subnet exhaustion across concurrent stacks",
        next_step=DOCKER_ADDRESS_POOL_REMEDIATION,
        details=details,
    )


def _path_has_segments(path: Path, first: str, second: str) -> bool:
    parts = path.parts
    return any(
        parts[index] == first and parts[index + 1] == second for index in range(len(parts) - 1)
    )


def _check_stray_installs(search_path: str, *, home: Path | None = None) -> dict[str, Any] | None:
    """Warn when a stray `uv tool` or `pipx` copy of cobox exists or shadows ~/.local/bin."""
    resolved_home = (home or Path.home()).expanduser()
    uv_tool_dir = Path(
        os.environ.get("UV_TOOL_DIR") or (resolved_home / ".local/share/uv/tools")
    ).expanduser()
    pipx_home = Path(
        os.environ.get("PIPX_HOME") or (resolved_home / ".local/share/pipx")
    ).expanduser()
    pipx_venvs = Path(os.environ.get("PIPX_LOCAL_VENVS") or (pipx_home / "venvs")).expanduser()

    findings: list[str] = []
    remedies: list[str] = []
    details: dict[str, Any] = {
        "uv_tools": [],
        "pipx_venvs": [],
        "shadowed_binaries": [],
    }

    for pkg in ("cobox",):
        uv_copy = uv_tool_dir / pkg
        if uv_copy.exists():
            details["uv_tools"].append(str(uv_copy))
            findings.append(f"stray uv tool installation at {uv_copy}")
            remedies.append(f"uv tool uninstall {pkg}")
        pipx_copy = pipx_venvs / pkg
        if pipx_copy.exists():
            details["pipx_venvs"].append(str(pipx_copy))
            findings.append(f"stray pipx installation at {pipx_copy}")
            remedies.append(f"pipx uninstall {pkg}")

    local_bin = resolved_home / ".local/bin"
    for cmd in ("cobox",):
        candidates: list[Path] = []
        local_cmd = local_bin / cmd
        if local_cmd.exists() or local_cmd.is_symlink():
            candidates.append(local_cmd)
        found = shutil.which(cmd, path=search_path)
        if found:
            found_path = Path(found)
            if found_path not in candidates:
                candidates.append(found_path)
        for candidate in candidates:
            target = candidate
            try:
                if candidate.is_symlink():
                    target = candidate.resolve()
            except OSError:
                continue
            for check_path in (candidate, target):
                if _path_has_segments(check_path, "uv", "tools"):
                    entry = f"{candidate} -> {target}"
                    if entry not in details["shadowed_binaries"]:
                        details["shadowed_binaries"].append(entry)
                        findings.append(f"{candidate} points to a uv tool install ({target})")
                        remedies.append(f"uv tool uninstall {cmd}")
                    break
                if _path_has_segments(check_path, "pipx", "venvs"):
                    entry = f"{candidate} -> {target}"
                    if entry not in details["shadowed_binaries"]:
                        details["shadowed_binaries"].append(entry)
                        findings.append(f"{candidate} points to a pipx install ({target})")
                        remedies.append(f"pipx uninstall {cmd}")
                    break

    if not findings:
        return None
    unique_remedies = list(dict.fromkeys(remedies))
    return _check(
        "install",
        "warn",
        "; ".join(findings),
        next_step=" && ".join(unique_remedies),
        details=details,
    )


def _check_daemon(
    config: Config | None,
    *,
    url: str | None = None,
    install_next: str | None = None,
) -> dict[str, Any]:
    prog = install_invocation()
    effective = config or load_defaults()
    target_url = url or env_get("URL") or f"http://{effective.bind}"
    try:
        with httpx.Client(base_url=target_url, timeout=2.0) as client:
            response = client.get("/api/version")
            response.raise_for_status()
            payload = response.json()
    except (httpx.HTTPError, ValueError) as error:
        return _check(
            "daemon",
            "warn",
            f"daemon not reachable at {target_url} ({error})",
            next_step=install_next or f"{prog} install",
            details={"url": target_url, "reachable": False},
        )
    daemon_id = payload.get("daemon_id")
    code_ver = payload.get("code_version")
    if config is not None:
        expected = config.require_daemon_id()
        if daemon_id and daemon_id != expected:
            return _check(
                "daemon",
                "fail",
                f"daemon at {target_url} reports daemon_id={daemon_id!r}, expected {expected!r}",
                next_step="check COBOX_URL and COBOX_CONFIG",
                details={
                    "url": target_url,
                    "reachable": True,
                    "daemon_id": daemon_id,
                    "expected_daemon_id": expected,
                },
            )
    return _check(
        "daemon",
        "ok",
        f"reachable at {target_url} (daemon_id={daemon_id}, code_version={code_ver})",
        details={
            "url": target_url,
            "reachable": True,
            "daemon_id": daemon_id,
            "code_version": code_ver,
        },
    )


def run_doctor(path: Path | None = None, *, url: str | None = None) -> dict[str, Any]:
    """Run read-only host, config, prerequisite, store, and daemon health checks."""
    target = (path or config_path()).expanduser()
    flag = _config_flag(path)
    search_path = unit_path()
    host = inspect_host()
    checks: list[dict[str, Any]] = []

    mem_label = (
        f"{host['memory_total_gib']:g} GiB" if host["memory_total_gib"] is not None else "unknown"
    )
    derived = host["derived_ceilings"]
    if host["memory_total_bytes"] is None:
        checks.append(
            _check(
                "host",
                "warn",
                f"{host['cpus']} CPUs, RAM unknown "
                f"(fallback load1_max={derived['load1_max']:g}, "
                f"mem_available_min_gib={derived['mem_available_min_gib']:g})",
                next_step="set explicit [ceilings].mem_available_min_gib in config.toml",
                details=host,
            )
        )
    else:
        checks.append(
            _check(
                "host",
                "ok",
                f"{host['cpus']} CPUs, {mem_label} RAM "
                f"(default load1_max={derived['load1_max']:g}, "
                f"mem_available_min_gib={derived['mem_available_min_gib']:g})",
                details={
                    "cpus": host["cpus"],
                    "memory_total_gib": host["memory_total_gib"],
                    "derived_ceilings": derived,
                },
            )
        )

    prog = install_invocation()
    loaded: Config | None = None
    if not target.exists():
        loaded = load_defaults()
        checks.append(
            _check(
                "config",
                "warn",
                f"config file not found at {target}; built-in defaults apply",
                next_step=f"{prog} init{flag}",
                details={"path": str(target), "exists": False},
            )
        )
    else:
        try:
            loaded = load_config(target, create=False)
            daemon_id = loaded.require_daemon_id()
            app_count = len(loaded.app_entries)
            mode = "admission-only" if app_count == 0 else f"{app_count} app(s)"
            checks.append(
                _check(
                    "config",
                    "ok",
                    f"{target} ({mode}, daemon_id={daemon_id}, "
                    f"kubernetes={str(loaded.kubernetes).lower()}, "
                    f"load1_max={loaded.ceilings.load1_max:g}, "
                    f"mem_available_min_gib={loaded.ceilings.mem_available_min_gib:g})",
                    details={
                        "path": str(target),
                        "exists": True,
                        "daemon_id": daemon_id,
                        "app_count": app_count,
                        "kubernetes": loaded.kubernetes,
                        "ceilings": loaded.ceilings.as_dict(),
                        "classes": loaded.classes.as_dict(),
                    },
                )
            )
        except (OSError, ValueError, TypeError, KeyError) as error:
            checks.append(
                _check(
                    "config",
                    "fail",
                    f"invalid config at {target}: {redact_postgres_text(str(error))}",
                    next_step=f"fix {target} or run `{prog} init --force{flag}`",
                    details={"path": str(target), "exists": True},
                )
            )

    effective = loaded or load_defaults()
    missing = missing_tools(search_path, effective)
    if missing:
        if effective.fork_tool == BUILTIN_FORK_TOOL:
            next_step = "install git and ensure it is on PATH"
        else:
            next_step = (
                f"install {effective.fork_tool} on PATH or set "
                f'fork_tool = "{BUILTIN_FORK_TOOL}" in {target}'
            )
        checks.append(
            _check(
                "fork_tool",
                "fail",
                f"{effective.fork_tool} missing required tool(s): {', '.join(missing)}",
                next_step=next_step,
                details={"fork_tool": effective.fork_tool, "missing": missing},
            )
        )
    elif failure := preflight_fork_tool(search_path, effective):
        checks.append(
            _check(
                "fork_tool",
                "fail",
                f"{effective.fork_tool} preflight failed: {failure}",
                next_step=f"fix {effective.fork_tool} preflight or adjust PATH",
                details={"fork_tool": effective.fork_tool},
            )
        )
    else:
        tool_name = "git" if effective.fork_tool == BUILTIN_FORK_TOOL else effective.fork_tool
        found_at = shutil.which(tool_name, path=search_path)
        checks.append(
            _check(
                "fork_tool",
                "ok",
                f"{effective.fork_tool} ({tool_name} at {found_at})",
                details={"fork_tool": effective.fork_tool, "executable": found_at},
            )
        )

    systemd = host["systemd_user"]
    linger = host["linger"]
    systemctl_missing = systemd.get("state") == "missing"
    linger_detail = str(linger.get("detail") or "").lower()
    loginctl_missing = linger.get("state") == "unknown" and (
        "not found" in linger_detail or "missing" in linger_detail
    )
    if systemd["available"]:
        systemd_summary = (
            "systemd --user is degraded "
            "(usable; a user unit failed, see `systemctl --user --failed`)"
            if systemd["state"] == "degraded"
            else f"systemd --user is {systemd['state']}"
        )
        checks.append(
            _check(
                "systemd_user",
                "ok",
                systemd_summary,
                details=systemd,
            )
        )
    else:
        if systemctl_missing:
            systemd_next = (
                "cobox requires a Linux host with systemd --user; "
                "run on a systemd-managed Linux host"
            )
        elif loginctl_missing:
            systemd_next = (
                "check XDG_RUNTIME_DIR and `systemctl --user status`; "
                "cobox requires a Linux host with systemd --user"
            )
        else:
            systemd_next = (
                "check XDG_RUNTIME_DIR and `systemctl --user status`, "
                "and ensure a systemd --user session is active "
                f"(e.g. `loginctl enable-linger {linger['user']}`)"
            )
        checks.append(
            _check(
                "systemd_user",
                "fail",
                f"systemd --user unavailable: {systemd['detail']}",
                next_step=systemd_next,
                details=systemd,
            )
        )

    if linger["state"] == "yes":
        checks.append(
            _check(
                "linger",
                "ok",
                f"linger enabled for {linger['user']}",
                details=linger,
            )
        )
    elif linger["state"] == "no":
        checks.append(
            _check(
                "linger",
                "warn",
                f"linger disabled for {linger['user']}; user services stop on logout",
                next_step=f"loginctl enable-linger {linger['user']}",
                details=linger,
            )
        )
    else:
        linger_next = (
            "cobox requires a Linux host with systemd --user and loginctl "
            "to keep user services running after logout"
            if (loginctl_missing or systemctl_missing)
            else f"loginctl enable-linger {linger['user']}"
        )
        checks.append(
            _check(
                "linger",
                "warn",
                f"could not determine linger state for {linger['user']}: {linger['detail']}",
                next_step=linger_next,
                details=linger,
            )
        )

    if loaded is not None:
        checks.append(_check_apps(loaded, target))
        checks.append(_check_kubernetes(loaded, search_path, target))
        if _container_apps(loaded) and (
            docker_check := _check_docker_address_pools(loaded, host, search_path)
        ):
            checks.append(docker_check)
        checks.append(_check_stores(loaded, search_path, target))
        if _volumes_in_use(loaded):
            checks.append(_check_storage(loaded, search_path, target))
        else:
            storage_summary = (
                "volume fixtures unused (admission-only mode)"
                if not loaded.app_entries
                else "volume fixtures unused (no configured app declares volumes)"
            )
            checks.append(
                _check(
                    "storage",
                    "ok",
                    storage_summary,
                    next_step=None,
                    details={"in_use": False, "cow_root": str(loaded.cow_root)},
                )
            )

    if install_check := _check_stray_installs(search_path):
        checks.append(install_check)

    checks.append(_check_daemon(loaded, url=url, install_next=_install_next(path, target, loaded)))

    ok = all(check["status"] != "fail" for check in checks)
    overall = (
        "fail" if not ok else "warn" if any(check["status"] == "warn" for check in checks) else "ok"
    )
    return {
        "ok": ok,
        "status": overall,
        "config_path": str(target),
        "host": host,
        "checks": checks,
    }
