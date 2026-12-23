"""Tests for edge-triggered daemon wakeups, inotify watchers, and long-poll waits."""

from __future__ import annotations

import asyncio
import os
import signal
import threading
import time
from contextlib import suppress
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

from cobox import cli, daemon
from cobox.core import port_reservations, wake
from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.hangar import lifecycle
from cobox.hangar.app.results import Ready
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower.jobs import JobManager


def _submit_queued_job(ledger, config, job_id: str = "job-1"):
    log_path = config.state_dir / "jobs" / f"{job_id}.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.touch()
    return ledger.create_job(
        job_id,
        "other",
        "alice",
        ["/bin/true"],
        cwd=str(config.state_dir),
        env_keys=[],
        unit_name=f"cobox-other-{job_id}",
        log_path=str(log_path),
        deployment_instance=None,
        detach=False,
    )


@pytest.mark.serial
def test_admission_loop_wakes_promptly_and_coalesces_mid_pass_mutations(monkeypatch):
    """Edge-triggered wakeups fire in <100ms (not 2s) and never miss mid-pass events."""
    monkeypatch.setattr(daemon, "ADMISSION_INTERVAL_SECONDS", 30.0)
    channel = wake.WakeChannel()
    ledger = SimpleNamespace(append_event=lambda *_args: None)
    ticks: list[float] = []
    pass_one_started = threading.Event()
    release_pass_one = threading.Event()
    third_tick = threading.Event()

    def tick():
        ticks.append(time.monotonic())
        count = len(ticks)
        if count == 2:
            pass_one_started.set()
            release_pass_one.wait(timeout=2.0)
        elif count >= 3:
            third_tick.set()

    async def run():
        task = asyncio.create_task(
            daemon.admission_loop(SimpleNamespace(tick=tick, ledger=ledger), channel)
        )
        try:
            # Wait for initial startup tick to settle into wait_async(30s).
            while len(ticks) < 1:
                await asyncio.sleep(0.005)
            await asyncio.sleep(0.02)

            # 1. Trigger a wakeup while the loop is sleeping -> must run in < 100ms.
            t0 = time.monotonic()
            channel.wake()
            assert await asyncio.to_thread(pass_one_started.wait, 1.0)
            first_wake_ms = (ticks[1] - t0) * 1000
            assert first_wake_ms < 100, f"expected wakeup < 100ms, got {first_wake_ms:.1f}ms"

            # 2. Trigger a second wakeup *during* tick #2 -> clear() ran before tick #2,
            #    so the flag re-arms and tick #3 runs immediately after tick #2 finishes.
            channel.wake()
            release_pass_one.set()
            t1 = time.monotonic()
            assert await asyncio.to_thread(third_tick.wait, 1.0)
            second_wake_ms = (ticks[2] - t1) * 1000
            assert second_wake_ms < 100, f"missed mid-pass wakeup: {second_wake_ms:.1f}ms"
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    asyncio.run(run())
    assert len(ticks) >= 3


@pytest.mark.serial
def test_state_dir_watcher_wakes_on_exit_file_and_topic_signal(tmp_path: Path):
    """Cross-process job `.exit` files and `.wake/<topic>` markers wake in <100ms."""

    async def run():
        received: list[tuple[set[str], float]] = []
        got_exit = asyncio.Event()
        got_state = asyncio.Event()

        def on_topics(topics: set[str]) -> None:
            received.append((set(topics), time.monotonic()))
            if "admission" in topics:
                got_exit.set()
            if "state" in topics:
                got_state.set()

        watcher = wake.StateDirWatcher(tmp_path, on_topics)
        started = watcher.start(asyncio.get_running_loop())
        if not started:
            pytest.skip("inotify unavailable in this environment")
        try:
            # 1. Writing a job `.exit` file wakes `"admission"` promptly.
            t0 = time.monotonic()
            (tmp_path / "jobs" / "job-xyz.exit").write_text("0\n")
            await asyncio.wait_for(got_exit.wait(), timeout=1.0)
            exit_ms = (time.monotonic() - t0) * 1000
            assert exit_ms < 100, f"expected .exit wakeup < 100ms, got {exit_ms:.1f}ms"

            # 2. Touching `.wake/state` wakes `"state"` promptly.
            t1 = time.monotonic()
            wake.signal_state_dir(tmp_path, "state")
            await asyncio.wait_for(got_state.wait(), timeout=1.0)
            state_ms = (time.monotonic() - t1) * 1000
            assert state_ms < 100, f"expected .wake/state wakeup < 100ms, got {state_ms:.1f}ms"
        finally:
            watcher.stop()

    asyncio.run(run())


@pytest.mark.serial
def test_topic_waiter_wakes_immediately_on_worker_signal(tmp_path: Path):
    """Detached workers using TopicWaiter wake in <100ms when `.wake/worker` is touched."""
    with wake.TopicWaiter(tmp_path, "worker") as waiter:
        t0 = time.monotonic()
        timer = threading.Timer(0.02, wake.signal_state_dir, args=(tmp_path, "worker"))
        timer.start()
        try:
            woke = waiter.wait(5.0)
            elapsed_ms = (time.monotonic() - t0) * 1000
        finally:
            timer.cancel()
    assert woke is True
    assert elapsed_ms < 250, f"expected TopicWaiter wakeup < 250ms, got {elapsed_ms:.1f}ms"


@pytest.mark.serial
def test_long_poll_job_wakes_on_state_change_timeout_and_shutdown(config, ledger):
    """GET /api/jobs/{id}?wait_seconds= handles state change, timeout, shutdown, and default."""
    jobs = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    app = daemon.create_app(
        config,
        ledger,
        jobs=jobs,
        start_reconciler=False,
        start_admission=False,
    )
    job = _submit_queued_job(ledger, config, "lp-job")

    with TestClient(app) as client:
        # 1. Default (wait_seconds=0) returns immediately with Cobox-State-Version header.
        t0 = time.monotonic()
        immediate = client.get(f"/api/jobs/{job.id}")
        assert immediate.status_code == 200
        assert immediate.json()["state"] == "queued"
        assert "Cobox-State-Version" in immediate.headers
        version = int(immediate.headers["Cobox-State-Version"])
        assert (time.monotonic() - t0) < 0.2

        # 2. Long-poll returns cleanly on timeout when nothing changes.
        t0 = time.monotonic()
        timed_out = client.get(
            f"/api/jobs/{job.id}",
            params={"wait_seconds": 0.08, "after_state": "queued", "after_version": version},
        )
        elapsed = time.monotonic() - t0
        assert timed_out.status_code == 200
        assert timed_out.json()["state"] == "queued"
        assert 0.05 <= elapsed < 0.5

        # 3. Long-poll wakes in < 150ms when job transitions to running.
        version = int(timed_out.headers["Cobox-State-Version"])
        t0 = time.monotonic()
        timer = threading.Timer(0.02, ledger.mark_job_running, args=(job.id,))
        timer.start()
        try:
            changed = client.get(
                f"/api/jobs/{job.id}",
                params={"wait_seconds": 5.0, "after_state": "queued", "after_version": version},
            )
            elapsed = time.monotonic() - t0
        finally:
            timer.cancel()
        assert changed.status_code == 200
        assert changed.json()["state"] == "running"
        assert elapsed < 0.25, f"expected long-poll wakeup < 250ms, got {elapsed:.3f}s"

        # 4. Terminal job always returns immediately even with wait_seconds=10.
        ledger.finish_job(job.id, "succeeded", exit_code=0)
        t0 = time.monotonic()
        done = client.get(
            f"/api/jobs/{job.id}",
            params={"wait_seconds": 10.0, "after_state": "succeeded"},
        )
        assert done.status_code == 200
        assert done.json()["state"] == "succeeded"
        assert (time.monotonic() - t0) < 0.2

        # 5. Shutdown wakes active long-poll immediately (never hangs daemon stop).
        job2 = _submit_queued_job(ledger, config, "lp-job-shutdown")
        version2 = int(client.get(f"/api/jobs/{job2.id}").headers["Cobox-State-Version"])
        t0 = time.monotonic()
        stopper = threading.Timer(0.03, app.state.wake_bus.stop)
        stopper.start()
        try:
            stopped = client.get(
                f"/api/jobs/{job2.id}",
                params={"wait_seconds": 10.0, "after_state": "queued", "after_version": version2},
            )
            elapsed = time.monotonic() - t0
        finally:
            stopper.cancel()
        assert stopped.status_code == 200
        assert elapsed < 0.3, f"shutdown long-poll hung: {elapsed:.3f}s"


@pytest.mark.serial
def test_long_poll_operation_wakes_immediately_on_finish(config, ledger):
    """GET /api/operations/{id}?wait_seconds= returns immediately when lifecycle.finish() runs."""
    jobs = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    app = daemon.create_app(
        config,
        ledger,
        jobs=jobs,
        start_reconciler=False,
        start_admission=False,
    )
    op_id = "op-longpoll-1"
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO lifecycle_operation "
            "(id,action,scope,instance,relief,payload,state,unit_name,log_path,created_at) "
            "VALUES (?,'gc','gc',NULL,0,'{\"options\":{},\"evidence\":null}','running',"
            "'cobox-gc-1','/tmp/gc.log','2026-01-01T00:00:00Z')",
            (op_id,),
        )

    with TestClient(app) as client:
        first = client.get(f"/api/operations/{op_id}")
        assert first.status_code == 200
        version = int(first.headers["Cobox-State-Version"])

        t0 = time.monotonic()
        timer = threading.Timer(
            0.02,
            lambda: lifecycle.finish(ledger, op_id, result={"deployments": [], "errors": []}),
        )
        timer.start()
        try:
            finished = client.get(
                f"/api/operations/{op_id}",
                params={"wait_seconds": 5.0, "after_state": "running", "after_version": version},
            )
            elapsed = time.monotonic() - t0
        finally:
            timer.cancel()
        assert finished.status_code == 200
        assert finished.json()["state"] == "succeeded"
        assert elapsed < 0.25, f"expected operation long-poll wakeup < 250ms, got {elapsed:.3f}s"


def test_cli_long_poll_negotiation_and_legacy_fallback(monkeypatch):
    """CLI sends ?wait_seconds= when daemon sends Cobox-State-Version and omits it for legacy."""
    seen_queries: list[str] = []
    slept: list[float] = []
    monkeypatch.setattr(cli.time, "sleep", slept.append)

    # 1. Modern daemon advertising Cobox-State-Version -> sends wait_seconds & never sleeps.
    def modern_transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/operations/op1":
            seen_queries.append(str(request.url.query, "utf-8"))
            return httpx.Response(
                200,
                json={"id": "op1", "action": "gc", "state": "succeeded", "result": {"ok": True}},
                headers={"Cobox-State-Version": "8"},
            )
        return httpx.Response(
            202,
            json={"operation": {"id": "op1", "action": "gc", "state": "pending"}},
            headers={"Cobox-State-Version": "7"},
        )

    with httpx.Client(
        base_url="http://test", transport=httpx.MockTransport(modern_transport)
    ) as client:
        token = cli._STATE_VERSION.set(None)
        try:
            accepted = cli._response(cli.request(client, "POST", "/api/gc"))
            result = cli._wait_operation(client, accepted)
        finally:
            cli._STATE_VERSION.reset(token)
    assert result == {"ok": True}
    assert slept == []
    assert len(seen_queries) == 1
    assert "wait_seconds=" in seen_queries[0]
    assert "after_version=7" in seen_queries[0]
    assert "after_state=pending" in seen_queries[0]

    # 2. Legacy daemon / minimal HTTP stub without Cobox-State-Version -> no query params.
    seen_queries.clear()
    slept.clear()

    def legacy_transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/operations/op2":
            seen_queries.append(str(request.url.query, "utf-8"))
            return httpx.Response(
                200,
                json={"id": "op2", "action": "gc", "state": "succeeded", "result": {"ok": True}},
            )
        return httpx.Response(
            202,
            json={"operation": {"id": "op2", "action": "gc", "state": "pending"}},
        )

    with httpx.Client(
        base_url="http://test", transport=httpx.MockTransport(legacy_transport)
    ) as client:
        token = cli._STATE_VERSION.set(None)
        try:
            accepted = cli._response(cli.request(client, "POST", "/api/gc"))
            result = cli._wait_operation(client, accepted)
        finally:
            cli._STATE_VERSION.reset(token)
    assert result == {"ok": True}
    assert slept == [1]
    assert seen_queries == [""]


@pytest.mark.serial
def test_handle_exit_signal_does_not_deadlock_when_notifier_lock_is_held(config, ledger):
    """SIGTERM/handle_exit on the event-loop thread must never block on StateNotifier._lock."""
    jobs = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    app = daemon.create_app(
        config,
        ledger,
        jobs=jobs,
        start_reconciler=False,
        start_admission=False,
    )
    server = daemon.CoboxServer(uvicorn.Config(app, host="127.0.0.1", port=0))

    async def run():
        loop = asyncio.get_running_loop()
        app.state.event_loop = loop
        wake_bus = app.state.wake_bus
        waiter_task = asyncio.create_task(
            wake_bus.state.wait_async(
                wake_bus.state.version_for("job:sigterm"), 10.0, scope="job:sigterm"
            )
        )
        await asyncio.sleep(0.01)

        previous = signal.signal(signal.SIGUSR1, server.handle_exit)
        try:
            # Hold the non-reentrant StateNotifier._lock on the event-loop thread
            # and deliver a synchronous signal to the same thread.
            with wake_bus.state._lock:
                os.kill(os.getpid(), signal.SIGUSR1)
                assert app.state.stopping is True
                # stop() was scheduled via call_soon_threadsafe, not run synchronously.
                assert wake_bus.state._stopping is False
            # Once the lock is released and the loop turns, stop() executes and wakes waiters.
            result = await asyncio.wait_for(waiter_task, timeout=1.0)
            assert result is False
            assert wake_bus.state.stopping is True
        finally:
            signal.signal(signal.SIGUSR1, previous)
            app.state.event_loop = None

    asyncio.run(run())


@pytest.mark.serial
def test_long_poll_ignores_unrelated_resource_mutations(config, ledger):
    """Unrelated job mutations must neither advance a watched job's version nor wake its wait."""
    jobs = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    app = daemon.create_app(
        config,
        ledger,
        jobs=jobs,
        start_reconciler=False,
        start_admission=False,
    )
    watched = _submit_queued_job(ledger, config, "lp-watched")
    other = _submit_queued_job(ledger, config, "lp-other")

    with TestClient(app) as client:
        first = client.get(f"/api/jobs/{watched.id}")
        assert first.status_code == 200
        watched_version = int(first.headers["Cobox-State-Version"])

        def mutate_other():
            ledger.mark_job_launching(other.id)
            ledger.mark_job_running(other.id)
            ledger.finish_job(other.id, "succeeded", exit_code=0)

        # Mutate `other` while `watched` is long-polling; `watched` must stay asleep until timeout.
        timer = threading.Timer(0.03, mutate_other)
        timer.start()
        t0 = time.monotonic()
        try:
            resp = client.get(
                f"/api/jobs/{watched.id}",
                params={
                    "wait_seconds": 0.2,
                    "after_state": "queued",
                    "after_version": watched_version,
                },
            )
            elapsed = time.monotonic() - t0
        finally:
            timer.cancel()
        assert resp.status_code == 200
        assert resp.json()["state"] == "queued"
        assert int(resp.headers["Cobox-State-Version"]) == watched_version
        assert elapsed >= 0.16, f"unrelated mutation woke watched long-poll early ({elapsed:.3f}s)"


def test_record_app_ready_signals_only_on_real_change(config, ledger):
    """Steady-state record_app_ready probes must not bump StateNotifier when nothing changed."""
    bus = wake.DaemonWakeBus()
    ledger._wake_bus = bus
    ledger.create_cobox_deployment(
        "ready-dep",
        str(config.state_dir),
        "alice",
        revision="abc123",
        unit_name="cobox-supervisor-ready-dep",
        app="fakeapp",
        app_contract=1,
    )
    scope = "dep:ready-dep"
    starting = Ready(raw={}, state="starting", reason="warming", waiting=None)
    ledger.record_app_ready("ready-dep", starting)
    v1 = bus.state.version_for(scope)
    assert v1 > 0

    # Identical answer: only readiness_checked_at changes -> no wakeup emitted.
    ledger.record_app_ready("ready-dep", starting)
    assert bus.state.version_for(scope) == v1

    # Real transition to ready -> bumps scoped version.
    ledger.record_app_ready(
        "ready-dep",
        Ready(raw={}, state="ready", reason="ok", waiting=None, revision="abc123"),
    )
    assert bus.state.version_for(scope) > v1


def test_port_reconcile_refused_retry_does_not_self_wake_ports_channel(config, ledger):
    """A refused retry inside port_reservations._reconcile must not immediately re-arm ports."""
    bus = wake.DaemonWakeBus()
    ledger._wake_bus = bus
    ledger.register_deployment("p1", str(config.state_dir), "alice", supervisor_port=45610)
    identity = port_reservations.queue(ledger, config, "p1", {"supervisor": 45610})
    assert bus.ports.is_set() is True

    # Simulate an unconfirmed refusal naming a non-reserved holder so _reconcile takes the retry
    # path (`queue(..., retry=True, _notify=False)`).
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE port_request SET error=?, failed_at=NULL, response=NULL WHERE id=?",
            ("port 45610 held by reservation ports-other; next: cobox ls", identity),
        )
    bus.ports.clear()

    # Make `inspect` return a non-reserved holder so retry runs, and force decide() to refuse again.
    original_inspect = port_reservations.inspect
    original_decide = port_reservations.decide
    try:
        port_reservations.inspect = lambda _db, _id: {"id": "ports-other", "state": "released"}

        def refuse(*_args, **_kwargs):
            raise port_reservations.PortRefused("still blocked")

        port_reservations.decide = refuse
        port_reservations.reconcile(ledger, config)
    finally:
        port_reservations.inspect = original_inspect
        port_reservations.decide = original_decide

    assert bus.ports.is_set() is False


def test_in_process_fresh_ledger_uses_registered_wake_bus(config, ledger):
    """Ledgers constructed inside the daemon process find the registered wake bus directly."""
    _ = ledger
    bus = wake.DaemonWakeBus()
    wake.register_wake_bus(config.state_dir, bus)
    try:
        fresh = Ledger(Database(config.database_path), config=config)
        assert getattr(fresh, "_wake_bus", None) is None
        wake.signal_ledger(fresh, "admission", "state", scope="job:direct-inproc")
        assert bus.admission.is_set() is True
        assert bus.state.version_for("job:direct-inproc") > 0
        # Direct in-process dispatch should not have needed to write a `.wake/admission` marker.
        assert not (wake.wake_dir(config.state_dir) / "admission").exists()
    finally:
        wake.unregister_wake_bus(config.state_dir, bus)


def test_cli_long_poll_enforces_client_floor_on_unchanged_fast_returns(monkeypatch):
    """CLI applies a defensive 250ms floor if long-poll returns immediately without state change."""
    slept: list[float] = []
    monkeypatch.setattr(cli.time, "sleep", slept.append)
    calls = 0

    def transport(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path == "/api/operations/op-floor":
            calls += 1
            state = "pending" if calls == 1 else "succeeded"
            return httpx.Response(
                200,
                json={"id": "op-floor", "action": "gc", "state": state, "result": {"ok": True}},
                headers={"Cobox-State-Version": str(10 + calls)},
            )
        return httpx.Response(
            202,
            json={"operation": {"id": "op-floor", "action": "gc", "state": "pending"}},
            headers={"Cobox-State-Version": "10"},
        )

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(transport)) as client:
        token = cli._STATE_VERSION.set(None)
        try:
            accepted = cli._response(cli.request(client, "POST", "/api/gc"))
            result = cli._wait_operation(client, accepted)
        finally:
            cli._STATE_VERSION.reset(token)
    assert result == {"ok": True}
    assert len(slept) == 1
    assert 0 < slept[0] <= cli.LONG_POLL_MIN_INTERVAL_SECONDS
