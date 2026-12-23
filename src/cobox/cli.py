from __future__ import annotations

import argparse
import fcntl
import importlib
import json
import os
import signal
import sys
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn
from urllib.parse import urlsplit

from cobox.core import shell
from cobox.core.config import (
    config_path,
    configured_daemon_id,
    env_get,
    load_config,
    load_defaults,
)
from cobox.core.ingress import with_ingress_urls
from cobox.core.models import (
    DEFAULT_EVENT_LIMIT,
    DEFAULT_LEASE_TTL,
    DEFAULT_LOG_TAIL,
    MAX_LOG_TAIL,
    MISSING_PATH,
    default_owner,
    parse_duration,
)
from cobox.core.version import cli_prog, cli_version, code_version, package_source, reexec_release
from cobox.fixtures.arguments import drift_parser, identity_parser


class _LazyModule:
    """A module imported on first attribute use, so commands that never touch it skip its cost.

    Writes and deletes go to the module too, so a patch through this name and one on the
    module itself change the same object and undo cleanly.
    """

    def __init__(self, name: str) -> None:
        object.__setattr__(self, "_name", name)

    def __getattr__(self, attribute: str) -> Any:
        return getattr(importlib.import_module(self._name), attribute)

    def __setattr__(self, attribute: str, value: Any) -> None:
        setattr(importlib.import_module(self._name), attribute, value)

    def __delattr__(self, attribute: str) -> None:
        delattr(importlib.import_module(self._name), attribute)


if TYPE_CHECKING:
    import httpx
else:
    httpx = _LazyModule("httpx")


# Every command parses arguments here, but only some need the daemon, the app
# contract or the installer. These names import their module on first call, so
# client commands start without FastAPI, pydantic or YAML, and tests can still
# patch them on this module.
def request(*args, **kwargs):
    from cobox.core.http import request as send

    return send(*args, **kwargs)


def install(*args, **kwargs):
    from cobox.core.install import install as run

    return run(*args, **kwargs)


def uninstall(*args, **kwargs):
    from cobox.core.install import uninstall as run

    return run(*args, **kwargs)


def pin_kubeconfig(*args, **kwargs):
    from cobox.core.kubernetes import pin_kubeconfig as pin

    return pin(*args, **kwargs)


def serve(*args, **kwargs):
    from cobox.daemon import serve as run

    return run(*args, **kwargs)


def at_revision(*args, **kwargs):
    from cobox.hangar.app.runtime import at_revision as checkout

    return checkout(*args, **kwargs)


def require_managed(*args, **kwargs):
    from cobox.hangar.app.runtime import require_managed as check

    return check(*args, **kwargs)


DEFAULT_URL = f"http://{load_defaults().bind}"
LONG_POLL_SECONDS = 10.0
LONG_POLL_MIN_INTERVAL_SECONDS = 0.25
_ATTEMPT_OUTPUT: ContextVar[dict | None] = ContextVar("cobox_attempt_output", default=None)
_STATE_VERSION: ContextVar[int | None] = ContextVar("cobox_state_version", default=None)


def _sleep_poll_floor(started: float) -> None:
    remaining = LONG_POLL_MIN_INTERVAL_SECONDS - (time.monotonic() - started)
    if remaining > 0:
        time.sleep(remaining)


def _capture_state_version(response: httpx.Response) -> None:
    raw = response.headers.get("Cobox-State-Version")
    if raw is not None:
        try:
            _STATE_VERSION.set(int(raw))
            return
        except ValueError:
            pass
    _STATE_VERSION.set(None)


def _capture_attempt(response: httpx.Response) -> None:
    state = _ATTEMPT_OUTPUT.get()
    if state is not None and response.headers.get("Cobox-Attempt-Id"):
        state.update(
            attempt_id=response.headers["Cobox-Attempt-Id"],
            time_receipt=response.headers["Cobox-Time-Receipt"],
        )


def _refresh_receipt() -> dict:
    state = _ATTEMPT_OUTPUT.get()
    if not state or not state.get("attempt_id"):
        return {}
    client = state.get("client")
    if client is not None:
        try:
            response = client.get(f"/api/attempts/{state['attempt_id']}", timeout=2)
            response.raise_for_status()
            record = response.json()
            state["time_receipt"] = record["time_receipt"]
            if record.get("outcome"):
                state["attempt_outcome"] = record.get("outcome")
            if record.get("reason"):
                state["attempt_reason"] = record.get("reason")
                state.update(
                    reason_code=record.get("reason_code"), next_command=record.get("next_command")
                )
        except (httpx.HTTPError, KeyError, ValueError):
            pass
    return {
        key: state[key]
        for key in ("attempt_id", "time_receipt", "reason_code", "next_command")
        if key in state
    }


def _add_json(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)


class _VersionAction(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        sys.stdout.write(cli_version() + "\n")
        parser.exit()


_INTERNAL_COMMANDS = frozenset({"_deploy", "_lifecycle", "_admission-hold"})


class _CoboxArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        if "invalid choice:" in message and "(choose from " in message:
            for hidden in _INTERNAL_COMMANDS:
                message = message.replace(f"'{hidden}', ", "").replace(f", '{hidden}'", "")
                message = message.replace(f"{hidden}, ", "").replace(f", {hidden}", "")
        super().error(message)


def parser(prog: str | None = None) -> argparse.ArgumentParser:
    root = _CoboxArgumentParser(prog=prog or cli_prog())
    root.add_argument(
        "--version",
        action=_VersionAction,
        nargs=0,
        default=argparse.SUPPRESS,
        help="show version and exit",
    )
    _add_json(root)
    commands = root.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "ingestion-identity",
        help="print ingestion identity locally",
        parents=[identity_parser(add_help=False)],
    )

    status = commands.add_parser("status", help="show machine capacity and daemon status")
    _add_json(status)
    listing = commands.add_parser("ls", help="list deployments and leases")
    _add_json(listing)
    show = commands.add_parser("show", help="show one deployment and its verification")
    show.add_argument("instance")
    _add_json(show)
    check = commands.add_parser("check", help="check provider routes or adapter retarget safety")
    check.add_argument("instance")
    check.add_argument("--rev", "--target", dest="rev", help="target revision for retarget safety")
    check.add_argument("--repo", type=Path, help="repository containing the target revision")
    check.add_argument(
        "--retarget-safe",
        "--restate-quiet",
        dest="retarget_safe",
        action="store_true",
        help="ask the adapter whether retargeting is safe",
    )
    check.add_argument(
        "--wait", metavar="DURATION", help="wait for the adapter safety check within this bound"
    )
    check.add_argument(
        "--strict", action="store_true", help="compatibility option; the adapter owns safety policy"
    )
    check.add_argument("--schedule-window", default=None, metavar="DURATION")
    _add_json(check)

    register = commands.add_parser("register", help="register an existing deployment")
    register.add_argument("--instance", required=True)
    register.add_argument("--checkout", required=True)
    register.add_argument("--owner", default=default_owner())
    register.add_argument("--supervisor-port", "--tilt-port", dest="supervisor_port", type=int)
    register.add_argument(
        "--build-mode", choices=("fastbuild", "release", "unknown"), default="unknown"
    )

    lease = commands.add_parser("lease", help="lease a deployment")
    lease.add_argument("instance")
    lease.add_argument("--owner", required=True)
    lease.add_argument("--ttl", default=DEFAULT_LEASE_TTL)
    lease.add_argument("--purpose")

    release = commands.add_parser("release", help="release a lease")
    release.add_argument("lease_id", nargs="?")
    release.add_argument("--instance")
    release.add_argument("--owner")
    release.add_argument("--all", action="store_true")

    heartbeat = commands.add_parser("heartbeat", help="heartbeat a lease")
    heartbeat.add_argument("lease_id")
    heartbeat.add_argument("--ttl")

    forget = commands.add_parser(
        "forget", help="remove a stale registered deployment or interrupted fork intent"
    )
    forget.add_argument("instance")

    run = commands.add_parser(
        "run",
        help="submit a durable job",
        description=(
            "Submit a durable job. Jobs run with cobox's installed unit PATH. "
            "Jobs do not inherit the caller's shell environment. "
            "For shell-only tools, pass --env PATH --env HOME "
            "and enter the application's pinned environment inside the job."
        ),
    )
    run.add_argument(
        "--class",
        dest="job_class",
        required=True,
        help="job class: build, ingest, eval, other, or one added under [classes.<name>] in config",
    )
    run.add_argument("--owner", default=default_owner())
    run.add_argument("--detach", action="store_true")
    run.add_argument("--cwd")
    run.add_argument(
        "--env",
        action="append",
        default=[],
        metavar="KEY[=VALUE]",
        help=(
            "forward a caller variable or set an explicit value (overrides cobox's "
            "installed PATH when KEY is PATH); repeat for more values"
        ),
    )
    run.add_argument(
        "--demand",
        metavar="SPEC",
        help="explicit demand override (e.g. ram=4GiB,cpu=2 or JSON object)",
    )
    run.add_argument(
        "--background",
        action="store_true",
        help="run in the background priority tier",
    )
    run.add_argument("argv", nargs=argparse.REMAINDER)

    jobs = commands.add_parser("jobs", help="list jobs")
    jobs.add_argument("--state")
    _add_json(jobs)
    job = commands.add_parser("job", help="inspect a job")
    job_commands = job.add_subparsers(dest="job_command", required=True)
    job_show = job_commands.add_parser("show", help="show one job and its admission hold")
    job_show.add_argument("job_id")
    _add_json(job_show)
    job_logs = job_commands.add_parser("logs", help="read a job's bounded log tail")
    job_logs.add_argument("job_id")
    job_logs.add_argument("--tail", type=int, default=DEFAULT_LOG_TAIL, metavar="N")
    cancel = commands.add_parser("cancel", help="cancel a job")
    cancel.add_argument("job_id")
    cancel.add_argument("--requester", default=default_owner())

    admit = commands.add_parser(
        "admit", help="wait for startup admission before starting a deployment by hand"
    )
    admit.add_argument("--instance", required=True)
    admit.add_argument("--checkout", required=True)
    admit.add_argument("--class", dest="job_class", default="build")
    admit.add_argument("--owner", default=default_owner())
    admit.add_argument(
        "--pid", type=int, required=True, help="release the slot when this process exits"
    )
    admit.add_argument("--timeout", default="40m", help="longest time to hold the slot")
    admit.add_argument(
        "--demand",
        metavar="SPEC",
        help="explicit demand override (e.g. ram=4GiB,cpu=2 or JSON object)",
    )
    admit.add_argument(
        "--background",
        action="store_true",
        help="run in the background priority tier",
    )

    deploy = commands.add_parser("deploy", help="provision a deployment")
    _add_json(deploy)
    deploy.add_argument("--dry-run", action="store_true")
    deploy.add_argument("--rev", required=True)
    deploy.add_argument("--release", action="store_true", help="use release builds")
    deploy.add_argument("--instance")
    deploy.add_argument("--owner")
    deploy.add_argument(
        "--ttl", default=DEFAULT_LEASE_TTL, help="lease duration, not deployment lifetime"
    )
    source = deploy.add_mutually_exclusive_group(required=True)
    source.add_argument("--checkout")
    source.add_argument("--fork", action="store_true")
    deploy.add_argument(
        "--source", help="fetch REV from this local checkout before checking it out"
    )
    corpus = deploy.add_mutually_exclusive_group()
    corpus.add_argument("--fixture")
    corpus.add_argument(
        "--recipe",
        help="reuse a recipe's corpus fixture; omit for suites that set up data per trial",
    )
    deploy.add_argument(
        "--demand",
        metavar="SPEC",
        help="explicit demand override for the deploy job (e.g. ram=4GiB,cpu=2 or JSON object)",
    )
    deploy.add_argument(
        "--background",
        action="store_true",
        help="run the deploy job in the background priority tier",
    )

    pause = commands.add_parser("pause", help="scale an idle deployment to zero and keep its data")
    pause.add_argument("instance")
    _add_json(pause)

    resume = commands.add_parser(
        "resume", help="restore a paused deployment without restarting its supervisor"
    )
    resume.add_argument("instance")
    _add_json(resume)

    for name, help_text in (
        ("pin", "hold a deployment against GC deletion"),
        ("unpin", "clear a deployment's GC deletion hold"),
    ):
        pin = commands.add_parser(name, help=help_text)
        pin.add_argument("instance")
        pin.add_argument("--owner", default=default_owner())
        _add_json(pin)

    adopt = commands.add_parser("adopt", help="stamp and claim an observed deployment")
    adopt.add_argument("instance")
    _add_json(adopt)
    destroy = commands.add_parser("destroy", help="destroy a deployment")
    destroy.add_argument("instance")
    destroy.add_argument("--keep-data", action="store_true")
    destroy.add_argument("--requester", default=default_owner())
    gc = commands.add_parser("gc", help="collect cobox resources by retention rule")
    gc_mode = gc.add_mutually_exclusive_group()
    gc_mode.add_argument("--dry-run", action="store_true")
    gc_mode.add_argument(
        "--plan", action="store_true", help="list idle deployments least recently used first"
    )
    _add_json(gc)

    fixture = commands.add_parser("fixture", help="fixture operations")
    fixture_commands = fixture.add_subparsers(dest="fixture_command", required=True)
    fixture_commands.add_parser(
        "drift",
        help="report fixture drift locally",
        parents=[drift_parser(add_help=False)],
    )
    fixture_ls = fixture_commands.add_parser("ls", help="list fixtures")
    fixture_ls.add_argument(
        "--failed-builds",
        action="store_true",
        help="show failed builds whose source instance still has a non-gone deployment",
    )
    _add_json(fixture_ls)
    fixture_show = fixture_commands.add_parser("show", help="show one fixture")
    fixture_show.add_argument("fixture_id")
    _add_json(fixture_show)
    fixture_ensure = fixture_commands.add_parser(
        "ensure", help="ensure a recipe's fixture is ready"
    )
    _add_json(fixture_ensure)
    fixture_ensure.add_argument("--dry-run", action="store_true")
    fixture_ensure.add_argument(
        "--recipe", required=True, help="select a reusable corpus fixture by recipe and inputs"
    )
    fixture_ensure.add_argument("--rev")
    fixture_ensure.add_argument("--source")
    fixture_ensure.add_argument("--owner", default=default_owner())
    fixture_build = fixture_commands.add_parser("build", help="build a fixture")
    _add_json(fixture_build)
    fixture_build.add_argument(
        "--recipe", required=True, help="recipe with reusable fixture state to build explicitly"
    )
    fixture_build.add_argument("--rev", required=True)
    fixture_build.add_argument("--source")
    fixture_build.add_argument("--instance")
    fixture_build.add_argument("--owner", default=default_owner())
    fixture_build.add_argument(
        "--fresh",
        action="store_true",
        help="build a new fixture even when a compatible ready fixture exists",
    )
    fixture_build.add_argument(
        "--demand",
        metavar="SPEC",
        help="explicit demand override for the build job (e.g. ram=4GiB,cpu=2 or JSON object)",
    )
    fixture_build.add_argument(
        "--background",
        action="store_true",
        help="run the fixture build in the background priority tier",
    )
    fixture_resume = fixture_commands.add_parser("resume", help="resume a retained fixture build")
    fixture_resume.add_argument("fixture_id")
    fixture_resume.add_argument("--prepare-arg", action="append", default=[])
    fixture_resume.add_argument(
        "--retry-terminal-failures",
        action="store_true",
        help="retry terminally failed ingestion after repair; keep completed documents",
    )
    fixture_discard = fixture_commands.add_parser(
        "discard", help="destroy a retained fixture build"
    )
    fixture_discard.add_argument("fixture_id")
    fixture_verify = fixture_commands.add_parser(
        "verify", help="verify the fixture attached to a deployment"
    )
    fixture_verify.add_argument("instance")
    fixture_rm = fixture_commands.add_parser("rm", help="remove a fixture")
    fixture_rm.add_argument("fixture_id")
    fixture_receipts = fixture_commands.add_parser(
        "receipts", help="list migrate-forward verification receipts"
    )
    fixture_receipts.add_argument("fixture_id")
    _add_json(fixture_receipts)

    app_cmd = commands.add_parser("app", help="register and verify application repositories")
    app_commands = app_cmd.add_subparsers(dest="app_command", required=True)
    app_add_cmd = app_commands.add_parser(
        "add", help="validate cobox.yaml and register an app entry in config.toml"
    )
    app_add_cmd.add_argument("repo_path", help="path to the application repository")
    app_add_cmd.add_argument("--config", type=Path, help="cobox config file path")
    app_add_cmd.add_argument("--postgres", help="named PostgreSQL store to bind")
    app_add_cmd.add_argument("--qdrant", help="named Qdrant store to bind")
    app_add_cmd.add_argument("--secrets-source", type=Path, help="box secrets file path")
    app_add_cmd.add_argument("--name", help="override [apps.<name>] key in config.toml")
    _add_json(app_add_cmd)

    app_verify_cmd = app_commands.add_parser(
        "verify", help="run non-destructive black-box app-contract checks"
    )
    app_verify_cmd.add_argument("target", help="repository path or registered app name")
    app_verify_cmd.add_argument("--config", type=Path, help="cobox config file path")
    _add_json(app_verify_cmd)

    events = commands.add_parser("events", help="show audit events")
    events.add_argument("--limit", type=int, default=DEFAULT_EVENT_LIMIT)
    _add_json(events)
    commands.add_parser("serve", help="run the cobox daemon")
    worker = commands.add_parser("_deploy")
    worker.add_argument("payload")
    lifecycle_worker = commands.add_parser("_lifecycle")
    lifecycle_worker.add_argument("operation_id")
    holder = commands.add_parser("_admission-hold")
    holder.add_argument("--instance", required=True)
    holder.add_argument("--pid", type=int, required=True)
    holder.add_argument("--timeout", required=True)
    install_cmd = commands.add_parser("install", help="install and start the systemd user service")
    install_cmd.add_argument(
        "--allow-incompatible-migration",
        action="store_true",
        help=(
            "confirm a one-way ledger migration whose minimum_reader_version exceeds "
            "the currently confirmed release"
        ),
    )
    init_cmd = commands.add_parser("init", help="inspect host and write a starter config.toml")
    init_cmd.add_argument("--config", type=Path, dest="config_file", help="config file path")
    init_cmd.add_argument("--force", action="store_true", help="overwrite an existing config file")
    init_cmd.add_argument(
        "--cow-image",
        action="store_true",
        help="print the offline Btrfs loopback CoW image bootstrap script and systemd units",
    )
    init_cmd.add_argument(
        "--image-path",
        type=Path,
        help="sparse Btrfs image file path (with --cow-image)",
    )
    init_cmd.add_argument(
        "--mount-path",
        type=Path,
        help="mount path for [storage].cow_root (with --cow-image)",
    )
    init_cmd.add_argument(
        "--size-gib",
        type=int,
        default=50,
        help="sparse Btrfs image size in GiB (with --cow-image; default 50)",
    )
    _add_json(init_cmd)
    doctor_cmd = commands.add_parser(
        "doctor", help="check host prerequisites, config, stores, and daemon health"
    )
    doctor_cmd.add_argument("--config", type=Path, dest="config_file", help="config file path")
    _add_json(doctor_cmd)
    update = commands.add_parser("update", help="check for or install a tested cobox revision")
    update_mode = update.add_mutually_exclusive_group()
    update_mode.add_argument("--dry-run", action="store_true")
    update_mode.add_argument(
        "--apply",
        action="store_true",
        help="apply an available update immediately (overrides check/off mode and soak delay)",
    )
    _add_json(update)
    commands.add_parser("uninstall", help="stop and remove the systemd user service")
    public_commands = [name for name in commands.choices if not name.startswith("_")]
    commands.metavar = "{" + ",".join(public_commands) + "}"
    return root


@contextmanager
def _client(*, read_only: bool = False) -> Iterator[httpx.Client]:
    url = env_get("URL") or DEFAULT_URL
    with httpx.Client(
        base_url=url, timeout=20, event_hooks={"response": [_capture_attempt]}
    ) as client:
        if not read_only:
            _update_daemon(client, url)
        state = _ATTEMPT_OUTPUT.get()
        if state is not None:
            state["client"] = client
        try:
            yield client
        finally:
            _refresh_receipt()
            if state is not None:
                state.pop("client", None)


def _daemon_identity(client: httpx.Client) -> tuple[str | None, str | None]:
    response = request(client, "GET", "/api/version")
    if response.status_code == 404:
        return None, None
    response.raise_for_status()
    value = response.json()
    return value["code_version"], value.get("source")


def _is_default_url(url: str) -> bool:
    parsed = urlsplit(url)
    return (
        parsed.scheme == "http"
        and parsed.hostname in {"localhost", "127.0.0.1"}
        and parsed.port == urlsplit(DEFAULT_URL).port
        and parsed.path in {"", "/"}
        and not (parsed.username or parsed.password or parsed.query or parsed.fragment)
    )


def _same_source(source: str | None) -> bool:
    if source is None:
        print(f"{cli_prog()}: daemon source unavailable; not restarting", file=sys.stderr)
        return False
    if Path(source).resolve() != package_source():
        print(f"{cli_prog()}: daemon runs code from {source}; not restarting", file=sys.stderr)
        return False
    return True


def _warn_non_systemd() -> None:
    print(
        f"{cli_prog()}: daemon code differs; restart the non-systemd daemon manually",
        file=sys.stderr,
    )


def _update_daemon(client: httpx.Client, url: str) -> None:
    expected = code_version()
    current, source = _daemon_identity(client)
    if current == expected:
        return
    if not _same_source(source):
        return
    if not _is_default_url(url):
        _warn_non_systemd()
        return
    from cobox.core.install import installed_unit_name

    config = load_config(create=False)
    service = installed_unit_name(config, "cobox.service")
    socket_unit = installed_unit_name(config, "cobox.socket")
    active = shell.run(["systemctl", "--user", "is-active", service], timeout=10)
    if active.returncode != 0 or active.stdout.strip() != "active":
        _warn_non_systemd()
        return

    socket_active = shell.run(["systemctl", "--user", "is-active", socket_unit], timeout=10)
    if socket_active.returncode != 0 or socket_active.stdout.strip() != "active":
        prog = cli_prog()
        print(f"{prog}: run {prog} install to enable the socket before restarting", file=sys.stderr)
        return

    state_dir = load_config(create=False).state_dir
    state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / "daemon-update.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        expected = code_version()
        current, source = _daemon_identity(client)
        if current == expected:
            return
        if not _same_source(source):
            return
        result = shell.run(["systemctl", "--user", "restart", service], timeout=90)
        if result.returncode != 0:
            raise RuntimeError(result.stderr.strip() or f"could not restart {service}")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                if _daemon_identity(client)[0] == expected:
                    print(f"{cli_prog()}: restarted the daemon to load new code", file=sys.stderr)
                    return
            except httpx.TransportError:
                pass
            time.sleep(0.2)
        print(
            f"{cli_prog()}: daemon did not load current code within 30 seconds; continuing",
            file=sys.stderr,
        )


def _response(response: httpx.Response) -> Any:
    _capture_attempt(response)
    _capture_state_version(response)
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as error:
        body = {}
        try:
            body = response.json()
            detail = body.get("detail", response.text)
        except (json.JSONDecodeError, AttributeError):
            detail = response.text
        if isinstance(detail, dict) and detail.get("action") == "blocked":
            from cobox.hangar.reuse import ReuseBlocked

            raise ReuseBlocked(detail) from error
        command = body.get("next_command") if isinstance(body, dict) else None
        message = str(detail)
        if command and command not in message:
            message += f"; next: {command}"
        raise RuntimeError(message) from error
    return with_ingress_urls(response.json())


class _WaitInterrupted(BaseException):
    def __init__(self, status: int):
        super().__init__(status)
        self.status = status


class _Terminated(KeyboardInterrupt):
    pass


def _interrupt_on_sigterm(_signum, _frame) -> None:
    raise _Terminated


@contextmanager
def _waiting(
    action: str,
    instance: str | None = None,
    operation_id: str | None = None,
    *,
    reattach: bool = True,
):
    previous = signal.signal(signal.SIGTERM, _interrupt_on_sigterm)
    try:
        yield
    except KeyboardInterrupt as error:
        name = "SIGTERM" if isinstance(error, _Terminated) else "SIGINT"
        work = f"{action} {instance}" if instance else action
        if operation_id:
            work += f" (operation {operation_id})"
        prog = cli_prog()
        inspect = f"{prog} show {instance} / {prog} events" if instance else f"{prog} events"
        follow = f"use {inspect} to inspect it."
        if reattach:
            follow = f"rerun the same command to wait for it again, or {follow}"
        print(
            f"{prog}: interrupted by {name}; {work} continues in the daemon; {follow}",
            file=sys.stderr,
        )
        raise _WaitInterrupted(143 if isinstance(error, _Terminated) else 130) from error
    finally:
        signal.signal(signal.SIGTERM, previous)


def _show_readiness(deployment: dict, previous: tuple | None) -> tuple:
    reason = deployment.get("readiness_failure") or (
        deployment.get("adapter_unknown_reason")
        if deployment.get("adapter_unknown")
        else deployment.get("readiness_reason") or deployment.get("notes")
    )
    display = (reason, deployment.get("waiting"))
    for index, text in enumerate(display):
        if text and (previous is None or text != previous[index]):
            print(text, file=sys.stderr)
    return display


def _wait_operation(
    client: httpx.Client,
    result: dict,
    *,
    reattach: bool = True,
    readiness_instance: str | None = None,
) -> dict:
    operation = result["operation"]
    state_version = _STATE_VERSION.get()
    with _waiting(
        operation.get("action", "operation"),
        operation.get("instance"),
        operation["id"],
        reattach=reattach,
    ):
        last_display = (
            _show_readiness(result.get("deployment", {}), None)
            if readiness_instance is not None
            else None
        )
        while operation["state"] in {"pending", "running"}:
            if state_version is not None:
                prev_state = operation["state"]
                started = time.monotonic()
                wait_s = 1.0 if readiness_instance is not None else LONG_POLL_SECONDS
                operation = _response(
                    request(
                        client,
                        "GET",
                        f"/api/operations/{operation['id']}",
                        params={
                            "wait_seconds": wait_s,
                            "after_state": prev_state,
                            "after_version": state_version,
                        },
                        timeout=max(20.0, wait_s + 10.0),
                    )
                )
                state_version = _STATE_VERSION.get()
                if readiness_instance is not None and operation["state"] in {"pending", "running"}:
                    deployment = _response(
                        request(client, "GET", f"/api/deployments/{readiness_instance}")
                    )
                    last_display = _show_readiness(deployment, last_display)
                if (
                    operation["state"] in {"pending", "running"}
                    and operation["state"] == prev_state
                ):
                    _sleep_poll_floor(started)
            else:
                time.sleep(1)
                if readiness_instance is not None:
                    deployment = _response(
                        request(client, "GET", f"/api/deployments/{readiness_instance}")
                    )
                    last_display = _show_readiness(deployment, last_display)
                operation = _response(request(client, "GET", f"/api/operations/{operation['id']}"))
        if operation["state"] != "succeeded":
            raise RuntimeError(operation["error"] or f"{operation['action']} failed")
        if state_version is not None:
            _STATE_VERSION.set(state_version)
        return with_ingress_urls(operation["result"])


def _poll_deployment(
    client: httpx.Client,
    instance: str,
    *,
    wait_seconds: float | None = None,
    after_version: int | None = None,
    after_state: str | None = None,
) -> dict[str, Any]:
    """Fetch deployment status during deploy wait, preserving unstarted rollback reasons."""
    kwargs: dict[str, Any] = {}
    if wait_seconds is not None and wait_seconds > 0:
        params: dict[str, Any] = {"wait_seconds": wait_seconds}
        if after_version is not None:
            params["after_version"] = after_version
        if after_state is not None:
            params["after_state"] = after_state
        kwargs["params"] = params
        kwargs["timeout"] = max(20.0, wait_seconds + 10.0)
    response = request(client, "GET", f"/api/deployments/{instance}", **kwargs)
    if response.status_code == 404:
        # Unstarted deploy rollback deletes the provisional deployment row before the worker
        # finishes writing the attempt outcome; read the attempt's recorded failure reason
        # instead of surfacing "deployment '<instance>' does not exist".
        reason = None
        next_cmd = None
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            _refresh_receipt()
            state = _ATTEMPT_OUTPUT.get() or {}
            reason = state.get("attempt_reason")
            next_cmd = state.get("next_command")
            if reason or state.get("attempt_outcome") in {"failed", "refused", "interrupted"}:
                break
            time.sleep(0.1)
        if reason:
            message = str(reason)
            if next_cmd and next_cmd not in message:
                message += f"; next: {next_cmd}"
            raise RuntimeError(message)
    return _response(response)


def _require_fixture_reuse(client: httpx.Client) -> None:
    """An older daemon can ignore dry_run and schedule ingestion. Fail before POST."""
    version = _response(request(client, "GET", "/api/version"))
    if version.get("fixture_reuse_dry_run") is not True:
        raise RuntimeError("daemon does not support automatic fixture reuse; upgrade cobox first")


def _print_json(value: Any) -> None:
    metadata = _refresh_receipt()
    if metadata:
        value = (
            dict(value, **metadata) if isinstance(value, dict) else {"result": value, **metadata}
        )
    print(json.dumps(value, indent=2, sort_keys=True))
    if (state := _ATTEMPT_OUTPUT.get()) is not None:
        state["json_printed"] = True


def _print_drift(result: dict, *, stream=None) -> None:
    drift = result.get("fixture_drift")
    if drift:
        print(drift["summary"], file=stream)
        for commit in drift["ingestion_commits"]:
            print(f"  {commit['sha'][:8]} {commit['subject']}", file=stream)
        total = drift.get("ingestion_commits_total")
        if total is not None and total > len(drift["ingestion_commits"]):
            print(f"  ... {total - len(drift['ingestion_commits'])} more commits", file=stream)


def _print_revision_notice(result: dict) -> None:
    """The response's word on the revision it read, kept off stdout."""
    if notice := (result.get("pinned_revision") or {}).get("notice"):
        print(f"notice: {notice}", file=sys.stderr)


def _format_bytes(value: int | None) -> str:
    if value is None:
        return "unknown"
    if value < 1024**3:
        return f"{value / (1024**2):.1f} MiB"
    return f"{value / (1024**3):.1f} GiB"


def _print_status(value: dict[str, Any]) -> None:
    pg = f"{value['pg_client_backends'] or '?'} / {value['pg_max_connections'] or '?'}"
    load = "unknown" if value["load1"] is None else f"{value['load1']:.2f}"
    print(f"load1             {load} / {value['ceilings']['load1_max']}")
    print(f"cores             {value['cores']}")
    print(f"memory available  {_format_bytes(value['mem_available_bytes'])}")
    stores = value.get("stores")
    if stores is None:
        print(f"Postgres backends {pg}")
    # With app entries, each named store is measured on its own.
    for store in stores or []:
        if store["kind"] == "postgres":
            backends = store["pg_client_backends"]
            maximum = store["pg_max_connections"]
            print(f"Postgres {store['name']}: {backends or '?'} / {maximum or '?'} backends")
        else:
            used = max(
                (
                    item
                    for item in (store["qdrant_resident_bytes"], store["qdrant_allocated_bytes"])
                    if item is not None
                ),
                default=None,
            )
            limit = _format_bytes(store["qdrant_memory_limit_bytes"])
            print(f"Qdrant {store['name']}: {_format_bytes(used)} / {limit}")
    print(f"active jobs       {value.get('jobs_slot_holding', value.get('jobs_running', '?'))}")
    print(f"serving jobs      {value.get('jobs_serving', '?')}")
    headroom = value.get("headroom")
    if isinstance(headroom, dict):
        eff_ram = _format_bytes(headroom.get("effective_ram_bytes"))
        usable_ram = _format_bytes(headroom.get("usable_ram_bytes"))
        eff_cpu = headroom.get("effective_cpu_cores")
        usable_cpu = headroom.get("usable_cpu_cores")
        cpu_text = (
            f"{eff_cpu:g} / {usable_cpu:g} cores"
            if eff_cpu is not None and usable_cpu is not None
            else "unknown"
        )
        print(f"headroom          RAM {eff_ram} / {usable_ram}, CPU {cpu_text}")
    reservations = value.get("reservations")
    if isinstance(reservations, dict):
        active_count = reservations.get("active_count", 0)
        unmat_ram = _format_bytes(reservations.get("unmaterialized_ram_bytes"))
        unmat_cpu = reservations.get("unmaterialized_cpu_cores", 0.0)
        heads = reservations.get("queue_heads") or {}
        head_suffix = f", queue_heads={heads}" if heads else ""
        print(
            f"reservations      {active_count} active "
            f"(unmaterialized RAM {unmat_ram}, CPU {unmat_cpu:g} cores){head_suffix}"
        )
    if value.get("classes"):
        print(f"classes           {value['classes']}")
    elif "slots" in value:
        print(f"slots             {value['slots']}")
    if value.get("held_reason"):
        print(f"held              {value['held_reason']}")
    if value.get("deployments"):
        _table(
            ["INSTANCE", "STATE", "BUILD MODE", "WAITING"],
            [
                [item["instance"], item["state"], item["build_mode"], item.get("waiting")]
                for item in value["deployments"]
            ],
        )


def _table(headers: list[str], rows: list[list[Any]]) -> None:
    text_rows = [["" if cell is None else str(cell) for cell in row] for row in rows]
    widths = [len(header) for header in headers]
    for row in text_rows:
        widths = [max(width, len(cell)) for width, cell in zip(widths, row, strict=True)]
    print("  ".join(header.ljust(width) for header, width in zip(headers, widths, strict=True)))
    print("  ".join("-" * width for width in widths))
    for row in text_rows:
        print("  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)))


def _print_deployments(items: list[dict[str, Any]]) -> None:
    rows = []
    for item in items:
        leases = ",".join(f"{lease['owner']}:{lease['status']}" for lease in item["leases"])
        # A row whose recorded store left the config is unknown until the store returns.
        missing = item["state"] != "gone" and "; ".join(
            store["reason"] for store in item.get("missing_stores") or []
        )
        rows.append(
            [
                item["instance"],
                "unknown" if missing else item["state"],
                item.get("build_mode", "unknown"),
                item["ingress_url"],
                item["kind"],
                item["owner"],
                "yes" if item.get("legacy") else "",
                "yes" if item["protected"] else "",
                "yes" if item.get("pinned") else "",
                item.get("pin_changed_by"),
                item.get("pin_changed_at"),
                item["checkout_path"],
                item.get("supervisor_state") or "unknown",
                item.get("supervisor_pid") if "supervisor_pid" in item else item.get("tilt_pid"),
                item.get("readiness_age_seconds"),
                json.dumps(item.get("ports", {}), sort_keys=True),
                json.dumps(item.get("databases", {}), sort_keys=True),
                item["fixture_id"],
                item.get("fixture_receipt"),
                item.get("fixture_verification"),
                missing
                or (
                    item.get("fixture_verification_reason")
                    if item.get("fixture_verification") in {"pending", "failed"}
                    else item.get("notes")
                ),
                item.get("waiting"),
                leases,
            ]
        )
    _table(
        [
            "INSTANCE",
            "STATE",
            "BUILD MODE",
            "URL",
            "KIND",
            "OWNER",
            "LEGACY",
            "PROTECTED",
            "PINNED",
            "PIN BY",
            "PIN AT",
            "CHECKOUT",
            "SUPERVISOR",
            "SUPERVISOR PID",
            "READY AGE S",
            "PORTS",
            "DATABASES",
            "FIXTURE",
            "RECEIPT",
            "VERIFICATION",
            "REASON",
            "WAITING",
            "LEASES",
        ],
        rows,
    )


def _environment(values: list[str]) -> dict[str, str]:
    environment = {}
    for value in values:
        key, separator, item = value.partition("=")
        if not key:
            raise ValueError(f"--env must be KEY or KEY=VALUE, got {value!r}")
        if not separator:
            if key not in os.environ:
                raise ValueError(f"{key} is not set in the caller; next: pass --env {key}=VALUE")
            item = os.environ[key]
        environment[key] = item
    return environment


def _stream_job(client: httpx.Client, job_id: str, *, as_json: bool = False) -> int:
    printed = ""
    offset = 0
    legacy = False
    cut = False
    legacy_cut = False
    state_version: int | None = None
    last_state: str | None = None
    last_held: str | None = None
    while True:
        prev_state = last_state
        prev_held = last_held
        started = time.monotonic()
        if state_version is not None and last_state is not None:
            wait_s = 0.5 if (last_state == "running" and not as_json) else LONG_POLL_SECONDS
            job = _response(
                request(
                    client,
                    "GET",
                    f"/api/jobs/{job_id}",
                    params={
                        "wait_seconds": wait_s,
                        "after_state": last_state,
                        "after_version": state_version,
                    },
                    timeout=max(20.0, wait_s + 10.0),
                )
            )
        else:
            job = _response(request(client, "GET", f"/api/jobs/{job_id}"))
        state_version = _STATE_VERSION.get()
        last_state = job["state"]
        last_held = job.get("held_reason")
        if not as_json:
            try:
                response = request(
                    client,
                    "GET",
                    f"/api/jobs/{job_id}/log",
                    params={"tail": MAX_LOG_TAIL, **({} if legacy else {"since": offset})},
                )
                # An older daemon may reject the additive query or ignore it.
                if response.status_code == 422 and not legacy and not offset:
                    legacy = True
                    continue
                response.raise_for_status()
                cursor = response.headers.get("Cobox-Log-Offset")
                if cursor is not None and not legacy:
                    next_offset = int(cursor)
                    if next_offset < offset:
                        raise ValueError("log cursor moved backwards")
                    addition = response.text
                    if response.headers.get("Cobox-Log-Trimmed") == "true":
                        if cut:
                            addition = addition.replace("\n[... log trimmed ...]\n", "")
                        cut = True
                    print(addition, end="", flush=True)
                    offset = next_offset
                else:
                    legacy = True
                    current = response.text
                    if not legacy_cut and not offset and current.startswith(printed):
                        print(current[len(printed) :], end="", flush=True)
                        printed = current
                    elif not legacy_cut:
                        legacy_cut = True
                        print(
                            f"\n[... log changed; read with {cli_prog()} job logs {job_id} ...]",
                            flush=True,
                        )
            except (httpx.HTTPError, ValueError):
                # Keep the cursor on read failure. A later successful read can catch up.
                if job["state"] in {"succeeded", "failed", "cancelled"}:
                    print(
                        f"{cli_prog()}: log read failed; next: cobox job logs {job_id}",
                        file=sys.stderr,
                    )
        if job["state"] in {"succeeded", "failed", "cancelled"}:
            if as_json:
                _print_json(job)
            elif job.get("end_reason") == MISSING_PATH:
                print(f"{cli_prog()}: {MISSING_PATH}: {job['error']}", file=sys.stderr)
            elif job["state"] == "failed" and job["exit_code"] is None and job.get("error"):
                print(f"{cli_prog()}: {job['error']}", file=sys.stderr)
            if job.get("end_reason") == "paused":
                return 0
            if job["state"] == "cancelled":
                return 130
            return job["exit_code"] if job["exit_code"] is not None else 1
        if state_version is None:
            time.sleep(0.5)
        elif prev_state is not None and (last_state, last_held) == (prev_state, prev_held):
            _sleep_poll_floor(started)


def main(argv: Sequence[str] | None = None) -> int:
    state = {}
    token = _ATTEMPT_OUTPUT.set(state)
    version_token = _STATE_VERSION.set(None)
    try:
        return _main(argv)
    except _WaitInterrupted as error:
        return error.status
    finally:
        if state.get("time_receipt"):
            if state.get("as_json") and not state.get("json_printed"):
                _print_json({})
            elif not state.get("as_json"):
                print(f"attempt {state['attempt_id']}; {state['time_receipt']}", file=sys.stderr)
        _STATE_VERSION.reset(version_token)
        _ATTEMPT_OUTPUT.reset(token)


def _main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.command == "ingestion-identity":
        from cobox.fixtures import identity

        return identity.main(args)
    if args.command == "fixture" and args.fixture_command == "drift":
        from cobox.fixtures import drift as fixture_drift

        return fixture_drift.main(args)
    if args.command == "deploy" and args.dry_run and not (args.recipe or args.fixture):
        parser().error("deploy --dry-run requires --recipe or --fixture")
    if not hasattr(args, "as_json"):
        args.as_json = False
    if (state := _ATTEMPT_OUTPUT.get()) is not None:
        state["as_json"] = args.as_json
    if args.command == "app":
        from cobox.hangar.app.manage import AppManageError, app_add, app_verify

        if args.app_command == "add":
            try:
                result = app_add(
                    args.repo_path,
                    config_file=args.config,
                    postgres=args.postgres,
                    qdrant=args.qdrant,
                    secrets_source=args.secrets_source,
                    name=args.name,
                )
            except (AppManageError, ValueError) as error:
                if args.as_json:
                    _print_json(
                        {
                            "ok": False,
                            "error": error.reason
                            if isinstance(error, AppManageError)
                            else str(error),
                            "next": (
                                error.next_command if isinstance(error, AppManageError) else None
                            ),
                        }
                    )
                else:
                    print(f"{cli_prog()}: {error}", file=sys.stderr)
                return 1
            if args.as_json:
                _print_json(result)
            else:
                print(f"registered [apps.{result['app']}] in {result['config']}")
                print(f"  repository: {result['repository']}")
                print(f"  runtime: {result['runtime']}")
                if result["postgres"]:
                    print(f"  postgres: {result['postgres']}")
                if result["qdrant"]:
                    print(f"  qdrant: {result['qdrant']}")
                for warning in result["warnings"]:
                    print(f"  warning: {warning}", file=sys.stderr)
                print(f"next: {result['next']}")
            return 0
        if args.app_command == "verify":
            try:
                result = app_verify(args.target, config_file=args.config)
            except ValueError as error:
                if args.as_json:
                    _print_json({"ok": False, "error": str(error), "next": None})
                else:
                    print(f"{cli_prog()}: {error}", file=sys.stderr)
                return 1
            if args.as_json:
                _print_json(result)
            else:
                for item in result["checks"]:
                    status_label = "PASS" if item["ok"] else "FAIL"
                    print(f"{status_label} {item['name']}: {item['detail']}")
                    if not item["ok"] and item.get("next"):
                        print(f"  next: {item['next']}")
                if result["ok"]:
                    print(f"verified app {result['app']} ({result['repository']})")
                else:
                    print("app verification failed", file=sys.stderr)
            return 0 if result["ok"] else 1
    if args.command == "check":
        if args.wait is not None and not args.retarget_safe:
            parser().error("check --wait requires --retarget-safe")
        if args.retarget_safe:
            try:
                wait_seconds = int(parse_duration(args.wait).total_seconds()) if args.wait else 0
            except (ValueError, OverflowError) as error:
                parser().error(str(error))
            from cobox.core.db import Database
            from cobox.core.ledger import Ledger
            from cobox.hangar.app import AppContractError

            try:
                config = load_config(create=False)
                deployment = Ledger(Database(config.database_path), config=config).get_deployment(
                    args.instance
                )
                require_managed(deployment)
                from cobox.core.supervisor import observe

                attachment, reason = observe(
                    Ledger(Database(config.database_path), config=config), deployment
                )
                if attachment != "attached":
                    raise RuntimeError(
                        f"supervisor is {attachment}: {reason}; next: cobox show {args.instance}"
                    )
                if args.strict or args.schedule_window is not None:
                    raise RuntimeError(
                        "--strict and --schedule-window are unsupported by the app contract"
                    )
                if args.rev is None:
                    raise RuntimeError("check --retarget-safe requires --rev TARGET")
                pin_kubeconfig(config)
                with at_revision(
                    args.repo or Path(deployment.checkout_path),
                    args.rev,
                    config.state_dir,
                    config,
                ) as adapter:
                    answer = adapter.retarget_check(
                        deployment.instance,
                        Path(deployment.checkout_path),
                        namespace=deployment.namespace,
                        databases=deployment.databases,
                        wait=wait_seconds,
                    )
                if args.as_json:
                    _print_json(answer.raw)
                else:
                    print(answer.reason or ("allowed" if answer.allowed else "refused"))
                return 0 if answer.allowed else 1
            except (RuntimeError, ValueError) as error:
                print(f"{cli_prog()}: {error}", file=sys.stderr)
                return 3 if isinstance(error, AppContractError) else 1
    if args.command == "serve":
        serve()
        return 0
    if args.command in {"_deploy", "_lifecycle"}:
        from cobox.core.ownership import lock_identity

        worker_config = load_config()
        lock_identity(worker_config)
        pin_kubeconfig(worker_config)
    if args.command == "_deploy":
        from cobox.hangar.deploy import run

        return run(args.payload)
    if args.command == "_lifecycle":
        from cobox.hangar.lifecycle import run

        return run(args.operation_id)
    if args.command == "_admission-hold":
        from cobox.tower.admission import ADMISSION_CONFIG_FAILED, ADMISSION_STARTED, hold

        try:
            from cobox.core.ownership import lock_identity

            hold_config = load_config()
            lock_identity(hold_config)
            pin_kubeconfig(hold_config)
        except (Exception, SystemExit) as error:  # noqa: BLE001 - report every setup failure
            print(f"{ADMISSION_CONFIG_FAILED}: {error}", file=sys.stderr)
            return 1
        print(ADMISSION_STARTED, flush=True)
        url = env_get("URL") or DEFAULT_URL
        with httpx.Client(base_url=url, timeout=20) as client:
            return hold(client, instance=args.instance, pid=args.pid, timeout=args.timeout)
    if args.command == "install":
        try:
            enabled = (
                install(allow_incompatible_migration=True)
                if args.allow_incompatible_migration
                else install()
            )
        except (OSError, RuntimeError, ValueError) as error:
            print(f"{cli_prog()}: {error}", file=sys.stderr)
            return 1
        from cobox.core.install import doctor_next_after_install, no_update_timer_reason

        message = f"{', '.join(enabled[:-1])} and {enabled[-1]} installed and started"
        if not any(name.endswith("-update.timer") for name in enabled):
            if enabled[0] == "cobox.socket":
                message += f"; {no_update_timer_reason()}"
            else:
                message += "; only the box daemon installs the update timer"
        print(message)
        if next_line := doctor_next_after_install(enabled):
            print(next_line)
        return 0
    if args.command == "init":
        from cobox.core.doctor import InitRefused, init_config, render_cow_image_plan

        if args.cow_image:
            try:
                plan = render_cow_image_plan(
                    args.config_file,
                    image_path=args.image_path,
                    mount_path=args.mount_path,
                    size_gib=args.size_gib,
                )
            except (OSError, RuntimeError, ValueError) as error:
                if args.as_json:
                    _print_json({"ok": False, "error": str(error), "next": None})
                else:
                    print(f"{cli_prog()}: {error}", file=sys.stderr)
                return 1
            if args.as_json:
                _print_json(plan)
            else:
                print(f"Btrfs CoW loopback image bootstrap plan ({plan['size_gib']} GiB sparse)")
                print(f"image      {plan['image_path']}")
                print(f"mount      {plan['mount_path']}")
                print(f"mount unit {plan['mount_unit_path']}")
                print(f"owner      {plan['owner']}")
                print()
                print("# --- bootstrap script (review and run once with sudo) ---")
                print(plan["script"].rstrip())
                print()
                print(f"# --- add to {plan['config_path']} ---")
                print(plan["config_snippet"].rstrip())
                print()
                for index, step in enumerate(plan["next"]):
                    prefix = "next       " if index == 0 else "           "
                    print(f"{prefix}{step}")
            return 0
        if args.image_path is not None or args.mount_path is not None:
            message = (
                "--image-path and --mount-path require --cow-image; "
                "next: run `cobox init --cow-image`"
            )
            if args.as_json:
                _print_json({"ok": False, "error": message, "next": "cobox init --cow-image"})
            else:
                print(f"{cli_prog()}: {message}", file=sys.stderr)
            return 1
        try:
            result = init_config(args.config_file, force=args.force)
        except (OSError, RuntimeError, ValueError) as error:
            if args.as_json:
                _print_json(
                    {
                        "ok": False,
                        "error": error.reason if isinstance(error, InitRefused) else str(error),
                        "next": error.next_command if isinstance(error, InitRefused) else None,
                    }
                )
            else:
                print(f"{cli_prog()}: {error}", file=sys.stderr)
            return 1
        if args.as_json:
            _print_json(result)
        else:
            verb = "overwrote" if result["overwritten"] else "wrote"
            host = result["host"]
            mem = (
                f"{host['memory_total_gib']:g} GiB"
                if host["memory_total_gib"] is not None
                else "unknown"
            )
            ceilings = host["derived_ceilings"]
            tools = " ".join(
                f"{name}={'yes' if found else 'no'}" for name, found in host["tools"].items()
            )
            systemd = "yes" if host["systemd_user"]["available"] else "no"
            linger = host["linger"]["state"]
            print(f"{verb} {result['config_path']}")
            print(
                f"host       {host['cpus']} CPUs, {mem} RAM "
                f"(default load1_max={ceilings['load1_max']:g}, "
                f"mem_available_min_gib={ceilings['mem_available_min_gib']:g})"
            )
            print(f"tools      {tools} systemd-user={systemd} linger={linger}")
            for index, step in enumerate(result["next"]):
                prefix = "next       " if index == 0 else "           "
                print(f"{prefix}{step}")
        return 0
    if args.command == "doctor":
        from cobox.core.doctor import run_doctor

        try:
            report = run_doctor(args.config_file)
        except ValueError as error:
            if args.as_json:
                _print_json({"ok": False, "error": str(error), "next": None})
            else:
                print(f"{cli_prog()}: {error}", file=sys.stderr)
            return 1
        if args.as_json:
            _print_json(report)
        else:
            for check in report["checks"]:
                tag = f"[{check['status']}]".ljust(6)
                print(f"{tag} {check['name'].ljust(13)} {check['summary']}")
                if check.get("next"):
                    print(f"       next: {check['next']}")
        return 0 if report["ok"] else 1
    if args.command == "uninstall":
        from cobox.core.install import installed_unit_name

        try:
            config = load_config(create=False)
            stopped = [
                installed_unit_name(config, name)
                for name in (
                    "cobox.socket",
                    "cobox.service",
                    "cobox-gc.timer",
                    "cobox-update.timer",
                )
            ]
            uninstall()
        except ValueError as error:
            print(f"{cli_prog()}: {error}", file=sys.stderr)
            return 1
        print(f"{', '.join(stopped[:-1])} and {stopped[-1]} stopped and removed")
        return 0
    if args.command == "update":
        from cobox.core.update import update

        try:
            result = update(dry_run=args.dry_run, apply=args.apply)
        except ValueError as error:
            if args.as_json:
                _print_json({"outcome": "failed", "reason": str(error)})
            else:
                print(f"{cli_prog()}: {error}", file=sys.stderr)
            return 1
        if args.as_json:
            _print_json(result)
        else:
            print(f"{cli_prog()} update: {result['outcome']}: {result['reason']}")
        return (
            0
            if result["outcome"]
            in {"skipped", "would_update", "update_available", "soaking", "updated"}
            else 1
        )
    if args.command == "release" and not (args.lease_id or (args.instance and args.owner)):
        parser().error("release needs a lease id or both --instance and --owner")

    try:
        if not env_get("URL"):
            config_path()
        mutations = {
            "register",
            "lease",
            "release",
            "heartbeat",
            "forget",
            "run",
            "cancel",
            "admit",
            "deploy",
            "destroy",
            "adopt",
            "pause",
            "resume",
            "pin",
            "unpin",
            "gc",
        }
        fixture_write = args.command == "fixture" and args.fixture_command not in {
            "ls",
            "show",
            "receipts",
            "drift",
        }
        planning = args.command == "gc" and args.plan
        if (args.command in mutations and not planning) or fixture_write:
            configured_daemon_id()
        log_read = args.command == "job" and args.job_command == "logs"
        with _client(read_only=True) if planning or log_read else _client() as client:
            if args.command == "status":
                result = _response(request(client, "GET", "/api/status"))
                _print_json(result) if args.as_json else _print_status(result)
            elif args.command == "ls":
                result = _response(request(client, "GET", "/api/deployments"))
                _print_json(result) if args.as_json else _print_deployments(result)
            elif args.command == "show":
                result = _response(request(client, "GET", f"/api/deployments/{args.instance}"))
                _print_json(result) if args.as_json else _print_deployments([result])
            elif args.command == "check":
                result = _response(
                    request(
                        client,
                        "POST",
                        f"/api/deployments/{args.instance}/provider-check",
                        timeout=90,
                    )
                )
                if args.as_json:
                    _print_json(result)
                else:
                    headers = ["route", "endpoint", "model", "status", "http_status", "message"]
                    _table(headers, [[row.get(key) for key in headers] for row in result["routes"]])
                    if not result["routes"]:
                        print(result.get("reason") or result.get("message") or "no routes returned")
                return 0 if result.get("result") == "ok" else 1
            elif args.command == "register":
                result = _response(
                    request(
                        client,
                        "POST",
                        "/api/deployments/register",
                        json={
                            "instance": args.instance,
                            "checkout": args.checkout,
                            "owner": args.owner,
                            "supervisor_port": args.supervisor_port,
                            "build_mode": args.build_mode,
                        },
                    )
                )
                _print_json(result) if args.as_json else print(f"registered {result['instance']}")
            elif args.command == "lease":
                result = _response(
                    request(
                        client,
                        "POST",
                        f"/api/deployments/{args.instance}/lease",
                        json={"owner": args.owner, "ttl": args.ttl, "purpose": args.purpose},
                    )
                )
                _print_json(result) if args.as_json else print(result["id"])
            elif args.command == "release":
                if args.lease_id:
                    result = _response(
                        request(client, "POST", f"/api/leases/{args.lease_id}/release")
                    )
                    _print_json(result) if args.as_json else print(f"released {result['id']}")
                elif args.instance and args.owner:
                    result = _response(
                        request(
                            client,
                            "POST",
                            "/api/leases/release",
                            json={"instance": args.instance, "owner": args.owner, "all": args.all},
                        )
                    )
                    _print_json(result) if args.as_json else print(
                        "\n".join(f"released {item['id']}" for item in result)
                    )
            elif args.command == "heartbeat":
                result = _response(
                    request(
                        client,
                        "POST",
                        f"/api/leases/{args.lease_id}/heartbeat",
                        json={"ttl": args.ttl},
                    )
                )
                _print_json(result) if args.as_json else print(
                    f"heartbeat {result['id']} at {result['heartbeat_at']}"
                )
            elif args.command == "forget":
                result = _response(
                    request(client, "POST", f"/api/deployments/{args.instance}/forget")
                )
                _print_json(result) if args.as_json else print(f"forgot {result['instance']}")
            elif args.command == "run":
                command = list(args.argv)
                if command[:1] == ["--"]:
                    command.pop(0)
                if not command:
                    parser().error("run needs a command after --")
                try:
                    environment = _environment(args.env)
                except ValueError as error:
                    parser().error(str(error))
                job_payload: dict[str, Any] = {
                    "class": args.job_class,
                    "owner": args.owner,
                    "argv": command,
                    "cwd": args.cwd or os.getcwd(),
                    "env": environment,
                    "detach": args.detach,
                }
                if args.demand is not None:
                    from cobox.core.demand import parse_demand_spec

                    try:
                        job_payload["demand"] = parse_demand_spec(args.demand)
                    except ValueError as error:
                        parser().error(str(error))
                if args.background:
                    job_payload["priority"] = "background"
                result = _response(
                    request(
                        client,
                        "POST",
                        "/api/jobs",
                        json=job_payload,
                    )
                )
                if args.detach:
                    _print_json(result) if args.as_json else print(result["id"])
                else:
                    print(f"{cli_prog()} job {result['id']}", file=sys.stderr)
                    return _stream_job(client, result["id"], as_json=args.as_json)
            elif args.command in {"pin", "unpin"}:
                result = _response(
                    request(
                        client,
                        "POST",
                        f"/api/deployments/{args.instance}/{args.command}",
                        json={"owner": args.owner},
                    )
                )
                if args.as_json:
                    _print_json(result)
                else:
                    action = "pinned" if result["pinned"] else "unpinned"
                    print(
                        f"{action} {result['instance']} by {result['pin_changed_by']} "
                        f"at {result['pin_changed_at']}"
                    )
            elif args.command in {"pause", "resume"}:
                result = _response(
                    request(client, "POST", f"/api/deployments/{args.instance}/{args.command}")
                )
                result = _wait_operation(client, result)
                if args.as_json:
                    _print_json(result)
                else:
                    action = "paused" if args.command == "pause" else "resumed"
                    detail = (
                        "data kept"
                        if args.command == "pause"
                        else "start ran again"
                        if result["deployment"].get("runtime") == "host"
                        else "containers started"
                        if result["deployment"].get("runtime") == "container"
                        else "detached"
                    )
                    print(f"{action} {result['deployment']['instance']}; {detail}")
            elif args.command == "deploy":
                if args.fixture or args.recipe:
                    _require_fixture_reuse(client)
                owner = args.owner or default_owner()
                deploy_payload: dict[str, Any] = {
                    "rev": args.rev,
                    "instance": args.instance,
                    "owner": owner,
                    "ttl": args.ttl,
                    "checkout": args.checkout,
                    "fork": args.fork,
                    "release": args.release,
                    "source": args.source,
                    "fixture": args.fixture,
                    "recipe": args.recipe,
                    "dry_run": args.dry_run,
                }
                if args.demand is not None:
                    from cobox.core.demand import parse_demand_spec

                    try:
                        deploy_payload["demand"] = parse_demand_spec(args.demand)
                    except ValueError as error:
                        parser().error(str(error))
                if args.background:
                    deploy_payload["priority"] = "background"
                result = _response(
                    request(
                        client,
                        "POST",
                        "/api/deployments",
                        json=deploy_payload,
                        timeout=None,
                    )
                )
                _print_revision_notice(result)
                if args.dry_run:
                    if args.as_json:
                        _print_json(result)
                    else:
                        _print_drift(result)
                        if result.get("retarget_check", {}).get("reason"):
                            print(result["retarget_check"]["reason"])
                        if result.get("recover_check", {}).get("reason"):
                            print(result["recover_check"]["reason"])
                    return 0
                _print_drift(result) if not args.as_json else None
                if not args.as_json and result.get("retarget_check", {}).get("reason"):
                    print(result["retarget_check"]["reason"])
                if not args.as_json and result.get("recover_check", {}).get("reason"):
                    print(result["recover_check"]["reason"])
                if result.get("operation"):
                    result |= _wait_operation(
                        client,
                        result,
                        reattach=False,
                        readiness_instance=(result.get("deployment") or {}).get("instance")
                        or result["operation"].get("instance"),
                    )
                instance = result["deployment"]["instance"]
                state_version = _STATE_VERSION.get()
                with _waiting(
                    "deploy", instance, (result.get("operation") or {}).get("id"), reattach=False
                ):
                    last_display = None
                    revision_grace = None
                    while True:
                        deployment = result["deployment"]
                        last_display = _show_readiness(deployment, last_display)
                        if deployment["state"] == "ready" and revision_grace is None:
                            revision_grace = time.monotonic() + 60
                        if deployment.get("readiness_failure") or not (
                            deployment["state"] in {"starting", "stopping"}
                            or (
                                deployment["state"] == "ready"
                                and deployment.get("revision") is None
                                and result.get("target_revision")
                                and time.monotonic() < revision_grace
                            )
                        ):
                            break
                        if state_version is not None:
                            prev_sig = (
                                deployment["state"],
                                deployment.get("revision"),
                                deployment.get("readiness_reason"),
                                deployment.get("readiness_failure"),
                                deployment.get("waiting"),
                                deployment.get("notes"),
                            )
                            started = time.monotonic()
                            wait_s = LONG_POLL_SECONDS
                            if revision_grace is not None:
                                wait_s = min(wait_s, max(0.1, revision_grace - time.monotonic()))
                            result["deployment"] = _poll_deployment(
                                client,
                                instance,
                                wait_seconds=wait_s,
                                after_version=state_version,
                                after_state=deployment["state"],
                            )
                            state_version = _STATE_VERSION.get()
                            updated = result["deployment"]
                            new_sig = (
                                updated["state"],
                                updated.get("revision"),
                                updated.get("readiness_reason"),
                                updated.get("readiness_failure"),
                                updated.get("waiting"),
                                updated.get("notes"),
                            )
                            if new_sig == prev_sig:
                                _sleep_poll_floor(started)
                        else:
                            time.sleep(2)
                            result["deployment"] = _poll_deployment(client, instance)
                    if result.get("action") == "retarget" and result.get("job"):
                        retarget_job = result["job"]
                        job_version = state_version
                        first_poll = True
                        while True:
                            prev_state = retarget_job.get("state")
                            started = time.monotonic()
                            if job_version is not None and not first_poll:
                                params = {
                                    "wait_seconds": LONG_POLL_SECONDS,
                                    "after_version": job_version,
                                }
                                if prev_state is not None:
                                    params["after_state"] = prev_state
                                job = _response(
                                    request(
                                        client,
                                        "GET",
                                        f"/api/jobs/{retarget_job['id']}",
                                        params=params,
                                        timeout=max(20.0, LONG_POLL_SECONDS + 10.0),
                                    )
                                )
                            else:
                                job = _response(
                                    request(client, "GET", f"/api/jobs/{retarget_job['id']}")
                                )
                            was_first = first_poll
                            first_poll = False
                            retarget_job = job
                            job_version = _STATE_VERSION.get()
                            if job["state"] not in {"queued", "launching", "running"}:
                                break
                            if job_version is None:
                                time.sleep(2)
                            elif not was_first and job["state"] == prev_state:
                                _sleep_poll_floor(started)
                        result["deployment"] = _response(
                            request(client, "GET", f"/api/deployments/{instance}")
                        )
                        if job["state"] != "succeeded":
                            if args.as_json:
                                _print_json(result)
                            raise RuntimeError(
                                f"retarget {instance} {job['state']}: "
                                f"{job.get('error') or 'refused before checkout'}"
                            )
                if result["deployment"]["state"] != "ready" or result["deployment"].get(
                    "readiness_failure"
                ):
                    if args.as_json:
                        _print_json(result)
                    failure = result["deployment"].get("readiness_failure") or result[
                        "deployment"
                    ].get("notes")
                    raise RuntimeError(
                        f"deployment {instance} is {result['deployment']['state']}: "
                        f"{failure}"
                        + (
                            f"; waiting: {result['deployment']['waiting']}"
                            if result["deployment"].get("waiting")
                            and not result["deployment"].get("readiness_failure")
                            else ""
                        )
                    )
                target = result.get("target_revision")
                if target and result["deployment"]["revision"] != target:
                    if args.as_json:
                        _print_json(result)
                    raise RuntimeError(
                        f"deployment {instance} did not reach target revision {target}; "
                        f"running {result['deployment']['revision']}; "
                        "retarget may have been refused"
                    )
                if args.as_json:
                    _print_json(result)
                else:
                    print(
                        f"deployed {result['deployment']['instance']} "
                        f"({result['deployment']['state']})"
                    )
                    if result["deployment"].get("fixture_verification"):
                        print(
                            f"fixture verification {result['deployment']['fixture_verification']}: "
                            f"{result['deployment']['fixture_verification_reason']}"
                        )
                if result.get("note"):
                    print(result["note"], file=sys.stderr)
            elif args.command == "adopt":
                result = _response(
                    request(client, "POST", f"/api/deployments/{args.instance}/adopt")
                )
                if args.as_json:
                    _print_json(result)
                else:
                    print(f"adopted {result['instance']}")
            elif args.command == "destroy":
                result = _response(
                    request(
                        client,
                        "DELETE",
                        f"/api/deployments/{args.instance}",
                        params={"keep_data": args.keep_data, "requester": args.requester},
                        timeout=15 * 60,
                    )
                )
                result = _wait_operation(client, result)
                _print_json(result) if args.as_json else print(f"destroyed {result['instance']}")
            elif args.command == "gc":
                if args.plan:
                    result = _response(request(client, "GET", "/api/gc/plan", timeout=None))
                    if args.as_json:
                        _print_json(result)
                    else:
                        print("read-only idle deployments; least recently used first")
                        for item in result["candidates"]:
                            print(
                                f"{item['instance']} {item['state']}: "
                                f"last-used={item['last_used_at']} "
                                f"idle={int(item['idle_seconds'])}s "
                                f"branch={item['branch']} head={item['head_commit']} "
                                f"pushed={item['pushed']} PR={item['pr_number']}"
                            )
                    return 0
                result = _response(
                    request(client, "POST", "/api/gc", json={"dry_run": args.dry_run})
                )
                result = _wait_operation(client, result)
                if args.as_json:
                    _print_json(result)
                else:
                    refresh = result.get("pr_refresh", {})
                    if refresh.get("warning"):
                        print(f"gc PR state: {refresh['warning']}")
                    prefix = "would destroy" if args.dry_run else "destroyed"
                    for instance in result["deployments"]:
                        reason = result.get("reasons", {}).get(instance)
                        suffix = f": {reason}" if reason else ""
                        print(f"{prefix} deployment {instance}{suffix}")
                    if "reclaim" in result:
                        print("reclaim:")
                        action = "would reclaim" if args.dry_run else "reclaimed"
                        for item in result["reclaim"]:
                            print(
                                f"  {action} {item['resource']} ({item['instance']}): "
                                f"{item['evidence']}"
                            )
                    if "unclaimed" in result:
                        print("unclaimed:")
                        for item in result["unclaimed"]:
                            print(
                                f"  {item['kind']} {item['name']}: {item['reason']}; "
                                f"next: {item['next']}"
                            )
                    if "service_owned" in result:
                        print("service_owned:")
                        for item in result["service_owned"]:
                            print(
                                f"  {item['kind']} {item['name']}: owned by service "
                                f"{item['service']} (unit {item['unit']}, "
                                f"{item['load_state']}/{item['active_state']}; "
                                f"size_bytes={item['cost']['size_bytes']}, "
                                f"connections={item['cost']['connections']}); "
                                f"next: {item['next']}"
                            )
                    for error in result["errors"]:
                        print(f"gc error: {error}", file=sys.stderr)
                    if result["errors"]:
                        return 1
            elif log_read:
                response = request(
                    client, "GET", f"/api/jobs/{args.job_id}/log", params={"tail": args.tail}
                )
                if response.status_code >= 400:
                    _response(response)
                print(response.text, end="")
            elif args.command == "job":
                result = _response(request(client, "GET", f"/api/jobs/{args.job_id}"))
                if args.as_json:
                    _print_json(result)
                else:
                    print(f"job {result['id']} {result['state']}")
                    if result.get("error"):
                        print(result["error"])
                    print(f"held {result.get('held_reason') or 'none'}")
                    for hold in result.get("held_details", []):
                        print(
                            f"{hold['ceiling']} current={hold['current']} "
                            f"threshold={hold['threshold']} comparison={hold['comparison']}"
                        )
            elif args.command == "jobs":
                result = _response(
                    request(
                        client,
                        "GET",
                        "/api/jobs",
                        params={"state": args.state} if args.state else None,
                    )
                )
                if args.as_json:
                    _print_json(result)
                else:
                    _table(
                        [
                            "ID",
                            "CLASS",
                            "OWNER",
                            "STATE",
                            "ADMISSION",
                            "PID",
                            "EXIT",
                            "CREATED",
                            "HELD REASON",
                        ],
                        [
                            [
                                x["id"],
                                x["class"],
                                x["owner"],
                                x["state"],
                                x.get("admission_state", "?")
                                + (f": {x['end_reason']}" if x.get("end_reason") else ""),
                                x["pid"],
                                x["exit_code"],
                                x["created_at"],
                                x.get("held_reason"),
                            ]
                            for x in result
                        ],
                    )
            elif args.command == "admit":
                from cobox.tower.admission import admit

                parsed_demand = None
                if args.demand is not None:
                    from cobox.core.demand import parse_demand_spec

                    try:
                        parsed_demand = parse_demand_spec(args.demand)
                    except ValueError as error:
                        parser().error(str(error))
                return admit(
                    client,
                    instance=args.instance,
                    job_class=args.job_class,
                    owner=args.owner,
                    checkout=str(Path(args.checkout).resolve()),
                    pid=args.pid,
                    timeout=args.timeout,
                    demand=parsed_demand,
                    priority="background" if args.background else None,
                )
            elif args.command == "cancel":
                result = _response(
                    request(
                        client,
                        "POST",
                        f"/api/jobs/{args.job_id}/cancel",
                        params={"requester": args.requester},
                    )
                )
                _print_json(result) if args.as_json else print(f"cancelled {result['id']}")
            elif args.command == "fixture":
                if args.fixture_command == "ls":
                    result = _response(request(client, "GET", "/api/fixtures"))
                    if args.failed_builds:
                        deployments = {
                            item["instance"]: item
                            for item in _response(request(client, "GET", "/api/deployments"))
                            if item["state"] != "gone"
                        }
                        result = [
                            {
                                **item,
                                "deployment_state": deployments[item["built_from_instance"]][
                                    "state"
                                ],
                                "deployment_owner": deployments[item["built_from_instance"]][
                                    "owner"
                                ],
                            }
                            for item in result
                            if item.get("provenance", "build") == "build"
                            and item["state"] == "failed"
                            and item.get("built_from_instance") in deployments
                        ]
                    if args.as_json:
                        _print_json(result)
                    elif args.failed_builds:
                        _table(
                            ["ID", "INSTANCE", "DEPLOYMENT", "OWNER", "NOTES"],
                            [
                                [
                                    item["id"],
                                    item["built_from_instance"],
                                    item["deployment_state"],
                                    item["deployment_owner"],
                                    item.get("notes"),
                                ]
                                for item in result
                            ],
                        )
                    else:
                        _table(
                            [
                                "ID",
                                "OWNER",
                                "CORPUS",
                                "IDENTITY",
                                "PROVENANCE",
                                "STATE",
                                "SIZE",
                                "READY",
                            ],
                            [
                                [
                                    x["id"],
                                    x.get("owner"),
                                    x["corpus"],
                                    x["identity"],
                                    x.get("provenance", "build"),
                                    x["state"],
                                    _format_bytes(x["size_bytes"]),
                                    x["ready_at"],
                                ]
                                for x in result
                            ],
                        )
                elif args.fixture_command == "show":
                    result = _response(request(client, "GET", f"/api/fixtures/{args.fixture_id}"))
                    _print_json(result)
                elif args.fixture_command == "ensure":
                    _require_fixture_reuse(client)
                    result = _response(
                        request(
                            client,
                            "POST",
                            "/api/fixtures/ensure",
                            json={
                                "recipe": args.recipe,
                                "rev": args.rev,
                                "source": args.source,
                                "owner": args.owner,
                                "dry_run": args.dry_run,
                            },
                            timeout=120,
                        )
                    )
                    _print_revision_notice(result)
                    if args.as_json:
                        _print_json(result)
                    else:
                        _print_drift(result)
                        if not args.dry_run:
                            print(result["fixture"]["id"])
                elif args.fixture_command == "build":
                    build_payload: dict[str, Any] = {
                        "recipe": args.recipe,
                        "rev": args.rev,
                        "source": args.source,
                        "instance": args.instance,
                        "owner": args.owner,
                        "fresh": args.fresh,
                    }
                    if args.demand is not None:
                        from cobox.core.demand import parse_demand_spec

                        try:
                            build_payload["demand"] = parse_demand_spec(args.demand)
                        except ValueError as error:
                            parser().error(str(error))
                    if args.background:
                        build_payload["priority"] = "background"
                    result = _response(
                        request(
                            client,
                            "POST",
                            "/api/fixtures/build",
                            json=build_payload,
                            timeout=120,
                        )
                    )
                    _print_revision_notice(result)
                    if args.as_json:
                        _print_json(result)
                    elif (
                        result["reused"]
                        and result["fixture"].get("state") == "building"
                        and result.get("job")
                    ):
                        print(
                            f"fixture {result['fixture']['id']} is already building "
                            f"as {cli_prog()} job {result['job']['id']}"
                        )
                    elif result["reused"]:
                        print(f"fixture {result['fixture']['id']} is already ready")
                    else:
                        print(
                            f"building {result['fixture']['id']} "
                            f"as {cli_prog()} job {result['job']['id']}"
                        )
                elif args.fixture_command == "resume":
                    prepare_args = args.prepare_arg
                    if args.retry_terminal_failures:
                        prepare_args = [*prepare_args, "--retry-terminal-failures"]
                    result = _response(
                        request(
                            client,
                            "POST",
                            f"/api/fixtures/{args.fixture_id}/resume",
                            json={"prepare_args": prepare_args},
                        )
                    )
                    _print_json(result) if args.as_json else print(
                        f"resuming {result['fixture']['id']} "
                        f"as {cli_prog()} job {result['job']['id']}"
                    )
                elif args.fixture_command == "discard":
                    result = _response(
                        request(
                            client,
                            "POST",
                            f"/api/fixtures/{args.fixture_id}/discard",
                            timeout=15 * 60,
                        )
                    )
                    _print_json(result)
                elif args.fixture_command == "verify":
                    result = _response(
                        request(
                            client,
                            "POST",
                            f"/api/deployments/{args.instance}/verify",
                            timeout=25 * 60,
                        )
                    )
                    result = _wait_operation(client, result)
                    if args.as_json:
                        _print_json(result)
                        return 0
                    print(
                        f"verified {result['deployment']['instance']} "
                        f"({result['receipt']['result']})"
                    )
                elif args.fixture_command == "rm":
                    result = _response(
                        request(client, "DELETE", f"/api/fixtures/{args.fixture_id}")
                    )
                    if args.as_json:
                        _print_json(result)
                    elif result.get("owner_url"):
                        print(
                            f"removed {result['id']}: local record and receipts only; "
                            "owner resources kept"
                        )
                    else:
                        print(f"removed {result['id']}")
                elif args.fixture_command == "receipts":
                    result = _response(
                        request(client, "GET", f"/api/fixtures/{args.fixture_id}/receipts")
                    )
                    if args.as_json:
                        _print_json(result)
                    else:
                        _table(
                            ["MIGRATIONS", "IDENTITY", "RESULT", "VERIFIED"],
                            [
                                [
                                    x["target_migrations_tree"],
                                    x["target_identity"],
                                    x["result"],
                                    x["verified_at"],
                                ]
                                for x in result
                            ],
                        )
                        for item in result:
                            if item["result"] == "failed" and item.get("details"):
                                print(
                                    f"\nFailure details for {item['target_migrations_tree']} "
                                    f"/ {item['target_identity']}:"
                                )
                                _print_json(item["details"])
            elif args.command == "events":
                result = _response(
                    request(client, "GET", "/api/events", params={"limit": args.limit})
                )
                if args.as_json:
                    _print_json(result)
                else:
                    _table(
                        ["TIME", "KIND", "SUBJECT", "MESSAGE"],
                        [[x["ts"], x["kind"], x["subject"], x["message"]] for x in result],
                    )
    except (httpx.HTTPError, RuntimeError, ValueError) as error:
        from cobox.hangar.reuse import ReuseBlocked

        if args.as_json and (_ATTEMPT_OUTPUT.get() or {}).get("json_printed"):
            print(f"{cli_prog()}: {error}", file=sys.stderr)
        elif args.as_json and (isinstance(error, ReuseBlocked) or _refresh_receipt()):
            _print_json(error.result if isinstance(error, ReuseBlocked) else {"detail": str(error)})
        else:
            if isinstance(error, ReuseBlocked):
                _print_drift(error.result)
            print(f"{cli_prog()}: {error}", file=sys.stderr)
        return 3 if isinstance(error, ReuseBlocked) else 1
    return 0


def entrypoint() -> None:
    reexec_release()
    raise SystemExit(main())
