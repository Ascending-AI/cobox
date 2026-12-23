from __future__ import annotations

import shlex
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

from cobox.core import ownership, shell
from cobox.core.config import Config, load_config
from cobox.core.kubernetes import KUBECTL_BIN
from cobox.core.version import release_directory

RELEASE_DESCRIPTION = "cobox releases "


def child_environment(environment):
    service_keys = {
        "JOURNAL_STREAM",
        "INVOCATION_ID",
        "NOTIFY_SOCKET",
        "MAINPID",
        "MANAGERPID",
        "SYSTEMD_EXEC_PID",
        "CREDENTIALS_DIRECTORY",
        "RUNTIME_DIRECTORY",
        "STATE_DIRECTORY",
        "CACHE_DIRECTORY",
        "LOGS_DIRECTORY",
        "CONFIGURATION_DIRECTORY",
        "EXIT_CODE",
        "EXIT_STATUS",
    }
    return {
        key: value
        for key, value in environment.items()
        if key not in service_keys and not key.startswith(("LISTEN_", "WATCHDOG_", "MONITOR_"))
    }


def unit_name(config: Config, *parts: str, prefix: str | None = None) -> str:
    daemon = config.require_daemon_id()
    resolved_prefix = prefix if prefix is not None else "cobox"
    return "-".join([resolved_prefix, *([] if daemon == "box" else [daemon]), *parts])


def installed_unit_name(config: Config, name: str, *, prefix: str | None = None) -> str:
    suffix = name.removeprefix("cobox")
    return unit_name(config, prefix=prefix) + suffix


def supervisor_unit_name(instance: str, config: Config | None = None) -> str:
    return unit_name(config or load_config(create=False), "supervisor", instance)


def show_properties(unit: str, *properties: str, value=False):
    argv = ["systemctl", "--user", "show"]
    for prop in properties:
        argv.extend(["-p", prop])
    if value:
        argv.append("--value")
    result = shell.run([*argv, unit], timeout=30)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "systemctl failed")
    return result.stdout.strip()


def service_state(unit: str) -> dict:
    output = show_properties(unit, "LoadState", "ActiveState")
    properties = dict(line.split("=", 1) for line in output.splitlines() if "=" in line)
    if not properties.get("LoadState"):
        raise RuntimeError("systemctl returned no LoadState")
    return {
        "load_state": properties["LoadState"],
        "active_state": properties.get("ActiveState", "unknown"),
    }


def unit_exit_state(unit: str) -> dict[str, str]:
    """Read systemd unit exit metadata for clean-exit verification after stopping a stack."""
    output = show_properties(
        unit, "LoadState", "ActiveState", "Result", "ExecMainCode", "ExecMainStatus"
    )
    return dict(line.split("=", 1) for line in output.splitlines() if "=" in line)


def read_stamp(unit: str) -> ownership.Stamp:
    try:
        result = shell.run(
            ["systemctl", "--user", "show", "-p", "Environment", "--value", unit], timeout=30
        )
        if "not loaded" in result.stderr.lower() or result.stdout.strip() == "LoadState=not-found":
            return ownership.Stamp(missing=True)
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or "systemctl failed")
        if not result.stdout.strip():
            state = show_properties(unit, "LoadState", value=True)
            if state in {"not-found", "LoadState=not-found"}:
                return ownership.Stamp(missing=True)
        environment = dict(item.split("=", 1) for item in shlex.split(result.stdout) if "=" in item)
        stamp = ownership.Stamp(
            {
                "daemon": environment.get("COBOX_DAEMON_ID"),
                "deployment": environment.get("COBOX_DEPLOYMENT_UID"),
            }
        )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        stamp = ownership.Stamp(error=str(error))
    return stamp


def daemon_workers(daemon, *, supervisor_units=(), deployment_uid=None):
    result = shell.run(
        [
            "systemctl",
            "--user",
            "list-units",
            "--type=service",
            "--state=active,activating,reloading",
            "--no-legend",
            "--plain",
            "--no-pager",
        ],
        timeout=30,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "cannot list active user units")
    supervisors = {unit.removesuffix(".service") for unit in supervisor_units}
    workers = []
    for line in result.stdout.splitlines():
        unit = line.split()[0]
        if unit.removesuffix(".service") in supervisors:
            continue
        stamp = read_stamp(unit)
        if stamp.error:
            raise RuntimeError(f"cannot inspect active unit {unit}: {stamp.error}")
        if stamp.daemon == daemon and (
            deployment_uid is None or (stamp.value or {}).get("deployment") == deployment_uid
        ):
            workers.append(unit)
    return workers


def supervisor_for_process(daemon, uid, instance, pid, *, proc_root=Path("/proc")):
    """Resolve the supervisor's per-job suffix without treating its name as authority."""
    base = f"cobox-{daemon}-supervisor-{instance}"
    try:
        cgroups = (proc_root / str(pid) / "cgroup").read_text()
    except FileNotFoundError:
        if (proc_root / str(pid)).exists():
            raise RuntimeError(
                f"process {pid} has no readable cgroup; inspect its supervisor"
            ) from None
        # Discovery can race process exit. A missing unit has no effect at destroy.
        return base
    candidates = {
        part.removesuffix(".service")
        for line in cgroups.splitlines()
        for part in line.split(":", 2)[-1].split("/")
        if part.endswith(".service") and (part == base + ".service" or part.startswith(base + "-"))
    }
    if len(candidates) != 1:
        raise RuntimeError(f"no unique supervisor unit for process {pid}; inspect its cgroup")
    unit = candidates.pop()
    stamp = read_stamp(unit)
    if stamp.missing:
        raise RuntimeError(f"supervisor unit {unit} disappeared; retry discovery")
    ownership.check(
        stamp,
        {"daemon": daemon, "deployment": uid},
        "record",
        f"unit {unit}",
        instance=instance,
        tool="systemctl",
    )
    return unit


def check_stop(unit: str, *, config=None, deployment=None, ledger=None, audit=True) -> bool:
    config = config or load_config(create=False)
    daemon = ownership.lock_identity(config, ledger.database if ledger else None)
    stamp = read_stamp(unit)
    if stamp.missing:
        if audit:
            ownership.clear_refusal(
                ledger,
                deployment.instance if deployment else f"unit {unit}",
                scope=f"stop unit {unit}",
            )
        return False
    expected = {"daemon": daemon}
    if deployment is not None or (stamp.value or {}).get("deployment"):
        expected["deployment"] = deployment.uid if deployment else None
    if deployment is not None:
        # Unit environments cannot be transferred. Even the original owner must
        # read the mutable anchor so a takeover fences a returning predecessor.
        ownership.check_anchor(config, deployment, "stop", ledger=ledger if audit else None)
        ownership.check_deployment(
            stamp,
            config,
            deployment,
            "stop",
            f"unit {unit}",
            tool="systemctl",
            ledger=ledger if audit else None,
        )
        if audit:
            ownership.clear_refusal(ledger, f"unit {unit}")
        return not stamp.missing
    ownership.check(
        stamp,
        expected,
        "stop",
        f"unit {unit}",
        instance=deployment.instance if deployment else None,
        tool="systemctl",
        ledger=ledger if audit else None,
    )
    if audit:
        ownership.clear_refusal(ledger, f"unit {unit}")
    return not stamp.missing


def stop(
    unit: str, *, config=None, deployment=None, ledger=None, before_stop=None, wait=True
) -> None:
    """Stop an owned unit; ``before_stop`` records why, after the ownership check passes."""
    if not check_stop(unit, config=config, deployment=deployment, ledger=ledger):
        return
    if before_stop is not None:
        before_stop()
    result = shell.run(
        ["systemctl", "--user", "stop", *([] if wait else ["--no-block"]), unit], timeout=120
    )
    if result.returncode != 0 and "not loaded" not in result.stderr.lower():
        raise RuntimeError(result.stderr.strip() or f"could not stop {unit}")


def systemd_command(
    config: Config,
    unit: str,
    log_path: Path,
    argv: Sequence[str],
    cwd: str | None = None,
    env_path: Path | None = None,
    env: Mapping[str, str] | None = None,
    deployment_uid: str | None = None,
    account_usage: bool = False,
) -> list[str]:
    daemon = ownership.lock_identity(config)
    command = ["systemd-run", "--user", f"--unit={unit}", "--collect"]
    if release := release_directory():
        releases = release.parent
        references = {release}
        # A queued worker can name a different release from the dispatcher's.
        for path in map(Path, argv):
            if path.is_relative_to(releases):
                parts = path.relative_to(releases).parts
                if parts:
                    references.add(releases / parts[0])
        paths = " ".join(path.as_uri() for path in sorted(references))
        command.append(f"--description={RELEASE_DESCRIPTION}{paths}")
    if account_usage:
        command.extend(["--property=CPUAccounting=yes", "--property=MemoryAccounting=yes"])
        capture = shlex.join(
            [
                sys.executable,
                "-P",
                "-m",
                "cobox.core.resource_usage",
                str(log_path.with_suffix(".usage")),
            ]
        )
        # A failed accounting hook must not change the job's exit status.
        command.append(f"--property=ExecStopPost=-{capture}")
    command += [f"--property=Standard{s}=append:{log_path}" for s in ("Output", "Error")]
    if cwd:
        command.append(f"--property=WorkingDirectory={cwd}")
    if env_path and env_path.exists():
        command.append(f"--property=EnvironmentFile=-{env_path}")
    environment = (
        {"KUBECONFIG": str(config.state_dir / "kubeconfig"), **(env or {})}
        if config.kubernetes
        else dict(env or {})
    )
    environment["COBOX_DAEMON_ID"] = daemon
    if deployment_uid:
        environment["COBOX_DEPLOYMENT_UID"] = deployment_uid
    else:
        environment.pop("COBOX_DEPLOYMENT_UID", None)
    command.extend(f"--setenv={key}={value}" for key, value in environment.items())
    if config.kubernetes:
        # Apply PATH after systemd loads EnvironmentFile, which can supply a job PATH.
        child = f'export PATH={shlex.quote(str(KUBECTL_BIN))}:"$PATH"; exec "$@"'
        return [*command, "--", "/bin/sh", "-c", child, "cobox-child", *argv]
    return [*command, "--", *argv]
