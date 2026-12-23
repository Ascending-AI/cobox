from __future__ import annotations

import asyncio
import fcntl
import html
import json
import logging
import os
import socket
import sys
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

from cobox.api import create_router
from cobox.attempts import diagnose_place
from cobox.attempts import recover as recover_attempts
from cobox.core import attempts, details, port_reservations
from cobox.core.config import CachedConfigProvider, Config, load_config
from cobox.core.db import Database, migrate
from cobox.core.kubernetes import pin_kubeconfig
from cobox.core.ledger import Ledger
from cobox.core.version import code_version, package_source
from cobox.core.wake import (
    DaemonWakeBus,
    StateDirWatcher,
    WakeChannel,
    register_wake_bus,
    unregister_wake_bus,
)
from cobox.fixtures.api import FixtureManager
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import DeploymentHooks, HangarFixtureHooks
from cobox.hangar.provision import Provisioner
from cobox.tower.jobs import JobManager

LOGGER = logging.getLogger(__name__)
RECONCILE_INTERVAL_SECONDS = 30
ADMISSION_INTERVAL_SECONDS = 2
ATTEMPT_RECOVERY_INTERVAL_SECONDS = 1
GRACEFUL_SHUTDOWN_SECONDS = 25


def notify_systemd(message: str) -> None:
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notifier:
        notifier.connect(address)
        notifier.sendall(message.encode())


def activated_socket_fd() -> int | None:
    if os.environ.get("LISTEN_PID") != str(os.getpid()):
        return None
    count = int(os.environ.get("LISTEN_FDS", "0"))
    if count == 0:
        return None
    if count != 1:
        raise RuntimeError("cobox requires exactly one systemd listening socket")
    # Child commands must not receive activation metadata or the listener.
    os.set_inheritable(3, False)
    for name in ("LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES"):
        os.environ.pop(name, None)
    return 3


class CoboxServer(uvicorn.Server):
    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        await super().startup(sockets)
        if self.started and not self.should_exit:
            notify_systemd("READY=1")

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        self.config.app.state.stopping = True
        wake_bus = getattr(self.config.app.state, "wake_bus", None)
        loop = getattr(self.config.app.state, "event_loop", None)
        if wake_bus is not None and loop is not None and not loop.is_closed():
            # Never acquire wake_bus's threading.Lock inside a Python signal handler
            # running on the event-loop thread; schedule the stop onto the loop instead.
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(wake_bus.stop)
        for task in self.config.app.state.background_tasks:
            task.cancel()
        notify_systemd("STOPPING=1")
        super().handle_exit(sig, frame)


def _record_failure(ledger: Ledger, kind: str, error: Exception) -> None:
    try:
        ledger.append_event(kind, "daemon", str(error))
    except Exception:  # noqa: BLE001
        LOGGER.exception("cobox failed to record %s event", kind)


def _background_task_done(task: asyncio.Task[None]) -> None:
    if task.cancelled():
        return
    LOGGER.critical("cobox %s exited unexpectedly", task.get_name(), exc_info=task.exception())
    # Exit even if another task or worker thread is stuck. systemd restarts us;
    # job units keep running and their outcomes are recovered at startup.
    for stream in (sys.stdout, sys.stderr):
        with suppress(Exception):
            stream.flush()
    os._exit(1)


async def reconciler_loop(
    ledger: Ledger, discovery: Discovery, wake: WakeChannel | None = None
) -> None:
    while True:
        if wake is not None:
            wake.clear()
        try:
            await asyncio.to_thread(discovery.reconcile, ledger)
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001
            LOGGER.exception("cobox reconciliation failed")
            _record_failure(ledger, "reconcile.failed", error)
        if wake is not None:
            await wake.wait_async(RECONCILE_INTERVAL_SECONDS)
        else:
            await asyncio.sleep(RECONCILE_INTERVAL_SECONDS)


async def attempt_recovery_loop(ledger: Ledger, wake: WakeChannel | None = None) -> None:
    while True:
        if wake is not None:
            wake.clear()
        try:
            await asyncio.to_thread(recover_attempts, ledger)
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.exception("cobox attempt recovery failed")
        if wake is not None:
            await wake.wait_async(ATTEMPT_RECOVERY_INTERVAL_SECONDS)
        else:
            await asyncio.sleep(ATTEMPT_RECOVERY_INTERVAL_SECONDS)


async def admission_loop(jobs: JobManager, wake: WakeChannel | None = None) -> None:
    while True:
        if wake is not None:
            wake.clear()
        try:
            await asyncio.to_thread(jobs.tick)
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001
            LOGGER.exception("cobox admission tick failed")
            _record_failure(jobs.ledger, "admission.failed", error)
        if wake is not None:
            await wake.wait_async(ADMISSION_INTERVAL_SECONDS)
        else:
            await asyncio.sleep(ADMISSION_INTERVAL_SECONDS)


def _page(
    ledger: Ledger,
    discovery: Discovery,
    manager: JobManager,
    fixture_manager: FixtureManager | None = None,
) -> str:
    status = manager.status()
    deployments = status["deployments"]
    jobs = [job.as_dict() for job in ledger.list_jobs()]
    events = [event.as_dict() for event in ledger.list_events(50)]
    fixtures = (
        fixture_manager
        or FixtureManager(manager.config, ledger.database, hooks=HangarFixtureHooks())
    ).registry.list()

    def cell(value: object) -> str:
        if value is None:
            return ""
        return html.escape(str(value))

    def short_revision(value: object) -> str:
        return cell(str(value)[:8]) if value else ""

    deployment_rows = []
    for deployment in deployments:
        leases = deployment["leases"]
        lease_text = ", ".join(
            f"{lease['owner']} {lease['status']} until {lease['expires_at']}" for lease in leases
        )
        revision_mismatch = (
            deployment["revision"] is not None
            and deployment["checkout_revision"] is not None
            and deployment["revision"] != deployment["checkout_revision"]
        )
        mismatch_marker = (
            '<span class="revision-mismatch" title="checkout differs">mismatch</span>'
            if revision_mismatch
            else ""
        )
        deployment_rows.append(
            "<tr>"
            f"<td>{cell(deployment['instance'])}</td>"
            f"<td>{cell(deployment['state'])}</td>"
            f"<td>{cell(deployment['build_mode'])}</td>"
            f"<td>{cell(deployment['kind'])}</td>"
            f"<td>{cell(deployment['owner'])}</td>"
            f"<td>{'yes' if deployment['protected'] else ''}</td>"
            f"<td>{cell(deployment['checkout_path'])}</td>"
            f"<td><code>{short_revision(deployment['revision'])}</code>{mismatch_marker}</td>"
            f"<td><code>{short_revision(deployment['checkout_revision'])}</code></td>"
            f"<td><code>{cell(deployment['build_identity'])}</code></td>"
            f"<td>{cell(deployment.get('supervisor_state') or 'unknown')}</td>"
            f"<td>{cell(deployment['supervisor_pid'])}</td>"
            f"<td>{cell(deployment.get('readiness_age_seconds'))}</td>"
            f"<td>{cell(json.dumps(deployment['ports'], sort_keys=True))}</td>"
            f"<td>{cell(json.dumps(deployment['databases'], sort_keys=True))}</td>"
            f"<td>{cell(deployment['fixture_id'])}</td>"
            f"<td>{cell(deployment['fixture_receipt'])}</td>"
            f"<td>{cell(lease_text)}</td>"
            "</tr>"
        )
    job_rows = [
        "<tr>"
        f"<td>{cell(job['id'])}</td><td>{cell(job['class'])}</td>"
        f"<td>{cell(job['owner'])}</td><td>{cell(job['state'])}</td>"
        f"<td>{cell(job['admission_state'])}"
        f"{cell(': ' + job['end_reason'] if job['end_reason'] else '')}</td>"
        f"<td>{cell(job['created_at'])}</td>"
        "</tr>"
        for job in jobs
    ]
    event_rows = [
        "<tr>"
        f"<td>{cell(event['ts'])}</td><td>{cell(event['kind'])}</td>"
        f"<td>{cell(event['subject'])}</td><td>{cell(event['message'])}</td>"
        "</tr>"
        for event in events
    ]
    fixture_rows = [
        "<tr>"
        f"<td>{cell(fixture.id)}</td><td>{cell(fixture.corpus)}</td>"
        f"<td>{cell(fixture.state)}</td><td>{cell(fixture.source_rev)}</td>"
        f"<td>{cell(json.dumps(fixture.template_databases, sort_keys=True))}</td>"
        f"<td>{cell(fixture.size_bytes)}</td><td>{cell(fixture.ready_at)}</td>"
        "</tr>"
        for fixture in fixtures
    ]
    load_text = "unknown" if status["load1"] is None else f"{status['load1']:.2f}"
    held_text = status["held_reason"] or "none"
    if status.get("stores") is None:
        store_metrics = [
            f"Postgres: {cell(status['pg_client_backends'])} / {cell(status['pg_max_connections'])}"
        ]
    else:
        # With app entries, each named store is measured on its own.
        store_metrics = []
        for store in status["stores"]:
            if store["kind"] == "postgres":
                store_metrics.append(
                    f"Postgres {cell(store['name'])}: {cell(store['pg_client_backends'])} / "
                    f"{cell(store['pg_max_connections'])}"
                )
            else:
                used = max(
                    (
                        value
                        for value in (
                            store["qdrant_resident_bytes"],
                            store["qdrant_allocated_bytes"],
                        )
                        if value is not None
                    ),
                    default=None,
                )
                store_metrics.append(
                    f"Qdrant {cell(store['name'])}: {cell(used)} / "
                    f"{cell(store['qdrant_memory_limit_bytes'])} bytes"
                )
    store_text = "\n    ".join(f'<div class="metric">{metric}</div>' for metric in store_metrics)
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="10">
  <title>cobox</title>
  <style>
    body {{ font: 14px/1.4 system-ui, sans-serif; margin: 2rem; color: #202124; }}
    h1, h2 {{ margin-bottom: .5rem; }}
    .snapshot {{ display: flex; flex-wrap: wrap; gap: 1rem; }}
    .metric {{ background: #f2f4f7; border-radius: .4rem; padding: .6rem .9rem; }}
    table {{ border-collapse: collapse; width: 100%; margin-bottom: 2rem; }}
    th, td {{ border-bottom: 1px solid #ddd; padding: .45rem; text-align: left;
      vertical-align: top; }}
    th {{ background: #f7f7f7; position: sticky; top: 0; }}
    code {{ font-size: .9em; }}
    .revision-mismatch {{ color: #a33; font-weight: 700; margin-left: .25rem; }}
  </style>
</head>
<body>
  <h1>cobox</h1>
  <div class="snapshot">
    <div class="metric">load1: {load_text} / {status["ceilings"]["load1_max"]}</div>
    <div class="metric">cores: {status["cores"]}</div>
    <div class="metric">memory available: {cell(status["mem_available_bytes"])} bytes</div>
    {store_text}
    <div class="metric">slot-holding jobs: {cell(status["jobs_slot_holding"])}</div>
    <div class="metric">serving jobs: {cell(status["jobs_serving"])}</div>
  </div>
  <p>Admission hold: <code>{cell(held_text)}</code></p>
  <h2>Deployments</h2>
  <table><thead><tr><th>instance</th><th>state</th><th>build mode</th><th>kind</th>
  <th>owner</th>
  <th>protected</th><th>checkout</th><th>revision</th><th>checkout revision</th>
  <th>build identity</th><th>supervisor</th><th>supervisor PID</th>
  <th>ready age seconds</th><th>ports</th>
  <th>databases</th><th>fixture</th><th>receipt</th>
  <th>leases</th></tr></thead>
  <tbody>{"".join(deployment_rows)}</tbody></table>
  <h2>Fixtures</h2>
  <table><thead><tr><th>id</th><th>corpus</th><th>state</th><th>source revision</th>
  <th>template databases</th><th>size bytes</th><th>ready</th></tr></thead>
  <tbody>{"".join(fixture_rows)}</tbody></table>
  <h2>Jobs</h2>
  <table><thead><tr><th>id</th><th>class</th><th>owner</th><th>state</th>
  <th>admission</th><th>created</th></tr></thead>
  <tbody>{"".join(job_rows)}</tbody></table>
  <h2>Recent events</h2>
  <table><thead><tr><th>time</th><th>kind</th><th>subject</th><th>message</th></tr></thead>
  <tbody>{"".join(event_rows)}</tbody></table>
</body>
</html>"""


def create_app(
    config: Config | None = None,
    ledger: Ledger | None = None,
    discovery: Discovery | None = None,
    jobs: JobManager | None = None,
    provisioner: Provisioner | None = None,
    fixture_manager: FixtureManager | None = None,
    *,
    start_reconciler: bool = True,
    start_admission: bool | None = None,
    config_provider=None,
    shared_cobox_url: str | None = None,
) -> FastAPI:
    if config is None:
        config = load_config()
        config_provider = config_provider or CachedConfigProvider(config)
    ledger = ledger or Ledger(Database(config.database_path))
    ledger.config = config
    if config_provider is not None:
        ledger.config_provider = config_provider
    discovery = discovery or Discovery(config)
    jobs = jobs or JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        config_provider=config_provider,
        shared_cobox_url=shared_cobox_url,
    )
    if start_admission is None:
        start_admission = start_reconciler
    provisioner = provisioner or Provisioner(config, ledger, discovery)
    fixture_manager = fixture_manager or FixtureManager(
        config,
        ledger.database,
        config_provider=config_provider,
        hooks=HangarFixtureHooks(),
    )
    wake_bus = DaemonWakeBus()
    with suppress(AttributeError, TypeError):
        ledger._wake_bus = wake_bus
        if getattr(ledger, "database", None) is not None:
            ledger.database._wake_bus = wake_bus

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        from cobox.core.daemon_leases import start_client, start_receiver
        from cobox.core.ownership import lock_identity
        from cobox.fixtures.manager import backfill_box_stamps, initialize_box_fixture_owners

        details.enable(ledger.database, diagnose_place(ledger))
        await asyncio.to_thread(port_reservations.configure, ledger, shared_cobox_url)
        await asyncio.to_thread(start_client, ledger, shared_cobox_url)
        lock_identity(config, ledger.database)
        await asyncio.to_thread(start_receiver, ledger)
        await asyncio.to_thread(jobs.renew_daemon_lease)
        await asyncio.to_thread(initialize_box_fixture_owners, config, ledger)

        async def backfill():
            try:
                await asyncio.to_thread(backfill_box_stamps, config, ledger)
            except Exception:  # noqa: BLE001 - backfill must never delay or fail startup
                LOGGER.warning("fixture stamp backfill will retry at next start", exc_info=True)

        backfill_task = asyncio.create_task(backfill(), name="fixture_stamp_backfill")
        # Classification reads only local files and must precede admission and API reads.
        await asyncio.to_thread(Discovery.classify_legacy, ledger)
        try:
            await asyncio.to_thread(port_reservations.seed, ledger, config, wait=True)
        except Exception as error:  # noqa: BLE001 - durable requests retry after startup
            LOGGER.exception("port reservation startup reconciliation failed")
            _record_failure(ledger, "ports.reconcile_failed", error)
        # Recover jobs before reporting ready. Discovery stays in the background:
        # a slow or unreachable cluster must not hold up the restart, and
        # admission retries a failed recovery before it admits anything.
        if start_admission:
            try:
                await asyncio.to_thread(jobs.recover_running_jobs)
            except Exception as error:  # noqa: BLE001
                LOGGER.exception("cobox job recovery failed")
                _record_failure(ledger, "admission.failed", error)

        jobs.port_reconcile_in_background = True
        running_loop = asyncio.get_running_loop()
        app.state.event_loop = running_loop
        register_wake_bus(getattr(config, "state_dir", None), wake_bus)
        watcher = StateDirWatcher(config.state_dir, lambda topics: wake_bus.dispatch(*topics))
        watcher.start(running_loop)

        async def reconcile_ports():
            while True:
                await wake_bus.ports.wait_async(ADMISSION_INTERVAL_SECONDS)
                wake_bus.ports.clear()
                try:
                    await asyncio.to_thread(port_reservations.seed, ledger, config)
                except Exception as error:  # noqa: BLE001 - retry durable requests next tick
                    LOGGER.exception("port reservation reconciliation failed")
                    _record_failure(ledger, "ports.reconcile_failed", error)

        tasks = [asyncio.create_task(reconcile_ports(), name="port_reservations")]
        app.state.background_tasks = tasks
        if start_reconciler:
            tasks.append(
                asyncio.create_task(
                    attempt_recovery_loop(ledger, wake_bus.attempts),
                    name="attempt_recovery_loop",
                )
            )
            tasks.append(
                asyncio.create_task(
                    reconciler_loop(ledger, discovery, wake_bus.reconcile),
                    name="reconciler_loop",
                )
            )
        if start_admission:
            jobs.readings.start()
            tasks.append(
                asyncio.create_task(admission_loop(jobs, wake_bus.admission), name="admission_loop")
            )
        for task in tasks:
            task.add_done_callback(_background_task_done)
        try:
            yield
        finally:
            wake_bus.stop()
            unregister_wake_bus(getattr(config, "state_dir", None), wake_bus)
            app.state.event_loop = None
            watcher.stop()
            if start_admission:
                jobs.readings.stop()
            backfill_task.cancel()
            with suppress(asyncio.CancelledError):
                await backfill_task
            for task in tasks:
                task.cancel()
            for task in tasks:
                with suppress(asyncio.CancelledError):
                    await task
            await asyncio.to_thread(jobs.close_shared_admission)
            await asyncio.to_thread(attempts.drain, ledger.database)

    app = FastAPI(title="cobox", version="0.1.0", lifespan=lifespan)
    app.state.stopping = False
    app.state.background_tasks = []
    app.state.event_loop = None
    app.state.wake_bus = wake_bus
    app.state.state_notifier = wake_bus.state

    @app.middleware("http")
    async def reject_during_shutdown(request: Request, call_next):
        if app.state.stopping and (
            request.method in {"GET", "HEAD", "OPTIONS"}
            or request.url.path.endswith(("/provider-check", "/heartbeat"))
            or (
                request.method == "PUT"
                and request.url.path.startswith("/api/daemons/")
                and request.url.path.endswith("/lease")
            )
        ):
            return JSONResponse(
                {"detail": "cobox is stopping"},
                status_code=503,
                headers={"Cobox-Retry-Safe": "1", "Connection": "close"},
            )
        pre_version = wake_bus.state.version
        response = await call_next(request)
        response.headers.setdefault("Cobox-State-Version", str(pre_version))
        return response

    app.state.config = config
    app.state.ledger = ledger
    app.state.discovery = discovery
    app.state.jobs = jobs
    app.state.provisioner = provisioner
    app.state.fixture_manager = fixture_manager
    version = {
        "code_version": code_version(),
        "source": str(package_source()),
        "started_at": datetime.now(UTC).isoformat(),
        "fixture_reuse_dry_run": True,
        "shared_claim_identity": True,
        "port_reservations": True,
    }

    @app.get("/api/version")
    def get_version() -> dict:
        return version | {"daemon_id": config.require_daemon_id()}

    app.include_router(
        create_router(
            ledger,
            discovery,
            jobs,
            provisioner,
            fixture_manager,
            state_notifier=wake_bus.state,
        )
    )

    @app.get("/", response_class=HTMLResponse)
    def status_page() -> str:
        return _page(ledger, discovery, jobs, fixture_manager)

    return app


def daemon_lock_path() -> Path:
    # Independent of state_dir and checkout. User services on this machine
    # share one runtime directory, including installations with another ledger.
    runtime = Path(f"/run/user/{os.getuid()}")
    if not runtime.is_dir():
        runtime = Path(f"/tmp/cobox-{os.getuid()}")
    return runtime / "cobox/daemon.lock"


DAEMON_LOCK_EXIT_STATUS = 73


class DaemonLockError(RuntimeError):
    pass


def _lock_holder_pid(descriptor: int) -> str | None:
    # A contender can arrive before the holder publishes its PID in the file.
    # Linux exposes the actual flock owner, even in that publication window.
    stat = os.fstat(descriptor)
    expected = (os.major(stat.st_dev), os.minor(stat.st_dev), stat.st_ino)
    try:
        for line in Path("/proc/locks").read_text().splitlines():
            fields = line.split()
            if len(fields) < 6 or fields[1] != "FLOCK":
                continue
            major, minor, inode = fields[5].split(":")
            if (int(major, 16), int(minor, 16), int(inode)) == expected:
                return fields[4]
    except (OSError, ValueError):
        pass
    return None


@contextmanager
def daemon_lock(*, test_lock_path: Path | None = None) -> Iterator[None]:
    path = test_lock_path if test_lock_path is not None else daemon_lock_path()
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Never unlink: a waiter must not lock a new inode while the holder still
    # owns the old one. close releases flock even on a crash; exec cannot inherit.
    with path.open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            lock.seek(0)
            holder = _lock_holder_pid(lock.fileno()) or lock.read().strip() or "unknown"
            raise DaemonLockError(
                f"cobox daemon already running: holder PID {holder}, lock {path}"
            ) from error
        lock.seek(0)
        lock.truncate()
        lock.write(str(os.getpid()) + "\n")
        lock.flush()
        yield


def serve(
    config: Config | None = None,
    *,
    test_lock_path: Path | None = None,
    shared_cobox_url: str | None = None,
) -> None:
    try:
        with daemon_lock(test_lock_path=test_lock_path):
            config_provider = None
            if config is None:
                config = load_config()
                config_provider = CachedConfigProvider(config)
            config.require_daemon_id()
            migrate(config.database_path)
            from cobox.core.ownership import lock_identity

            lock_identity(config)
            pin_kubeconfig(config)
            host, port = config.bind_host_port
            fd = activated_socket_fd()
            app = create_app(
                config, config_provider=config_provider, shared_cobox_url=shared_cobox_url
            )
            server_config = uvicorn.Config(
                app,
                host=host,
                port=port,
                fd=fd,
                timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_SECONDS,
            )
            CoboxServer(server_config).run()
    except DaemonLockError as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(DAEMON_LOCK_EXIT_STATUS) from error
