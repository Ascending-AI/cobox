from __future__ import annotations

import asyncio
import sqlite3
import subprocess
import sys
from contextlib import suppress
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cobox import daemon


@pytest.mark.parametrize("loop_name", ["admission_loop", "reconciler_loop"])
@pytest.mark.parametrize("event_fails", [False, True])
def test_failed_tick_continues_when_recording_failure_also_fails(
    monkeypatch, caplog, loop_name, event_fails
):
    append_event = Mock(
        side_effect=sqlite3.OperationalError("database is locked") if event_fails else None
    )
    ledger = SimpleNamespace(append_event=append_event)
    monkeypatch.setattr(daemon, "ADMISSION_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(daemon, "RECONCILE_INTERVAL_SECONDS", 0.01)
    ticks = []

    async def run():
        next_tick = asyncio.Event()
        loop = asyncio.get_running_loop()

        def tick(*_args):
            ticks.append(True)
            if len(ticks) == 1:
                raise RuntimeError("tick failed")
            loop.call_soon_threadsafe(next_tick.set)

        if loop_name == "admission_loop":
            coroutine = daemon.admission_loop(SimpleNamespace(tick=tick, ledger=ledger))
        else:
            coroutine = daemon.reconciler_loop(ledger, SimpleNamespace(reconcile=tick))
        task = asyncio.create_task(coroutine)
        try:
            await asyncio.wait_for(next_tick.wait(), timeout=2)
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        assert task.cancelled()

    asyncio.run(run())
    assert len(ticks) >= 2
    kind = "admission.failed" if loop_name == "admission_loop" else "reconcile.failed"
    append_event.assert_called_once_with(kind, "daemon", "tick failed")
    assert "tick failed" in caplog.text
    if event_fails:
        assert f"failed to record {kind}" in caplog.text
        assert "database is locked" in caplog.text


@pytest.mark.parametrize("loop_name", ["admission_loop", "reconciler_loop"])
def test_tick_cancellation_ends_loop_without_recording_failure(loop_name):
    tick = Mock(side_effect=asyncio.CancelledError)
    ledger = SimpleNamespace(append_event=Mock())

    async def run():
        if loop_name == "admission_loop":
            coroutine = daemon.admission_loop(SimpleNamespace(tick=tick, ledger=ledger))
        else:
            coroutine = daemon.reconciler_loop(ledger, SimpleNamespace(reconcile=tick))
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(coroutine, timeout=2)

    asyncio.run(run())
    tick.assert_called_once()
    ledger.append_event.assert_not_called()


@pytest.mark.parametrize("loop_name", ["admission_loop", "reconciler_loop"])
@pytest.mark.parametrize("outcome", ["exception", "return"])
def test_unexpected_loop_exit_terminates_daemon(config, loop_name, outcome):
    from conftest import copy_template_db

    # Exercise lifespan registration and the real process exit in a child,
    # without binding a socket, starting jobs or touching shared infrastructure.
    copy_template_db(config.database_path)
    source = f"""
import asyncio
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from cobox import daemon
from cobox.core.config import load_defaults

async def loop(*_args):
    await asyncio.sleep(0)
    if {outcome!r} == "exception":
        raise RuntimeError("loop escaped")

async def idle(*_args):
    await asyncio.Event().wait()

daemon.admission_loop = loop if {loop_name!r} == "admission_loop" else idle
daemon.reconciler_loop = loop if {loop_name!r} == "reconciler_loop" else idle
daemon.Discovery.classify_legacy = lambda *_args: None
config = replace(load_defaults(), state_dir=Path({str(config.state_dir)!r}))
app = daemon.create_app(config, jobs=SimpleNamespace(
    recover_running_jobs=lambda: None, close_shared_admission=lambda: None,
    renew_daemon_lease=lambda: None,
    readings=SimpleNamespace(start=lambda: None, stop=lambda: None)))

async def run():
    async with app.router.lifespan_context(app):
        await asyncio.sleep(0.2)

asyncio.run(run())
"""
    result = subprocess.run(
        [sys.executable, "-c", source], capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 1, result.stdout + result.stderr
    assert f"{loop_name} exited unexpectedly" in result.stderr
    if outcome == "exception":
        assert "RuntimeError: loop escaped" in result.stderr


def test_startup_recovery_failure_event_is_best_effort(config, ledger, monkeypatch, caplog):
    async def idle(*_args):
        await asyncio.Event().wait()

    def fail():
        raise RuntimeError("recovery failed")

    monkeypatch.setattr(daemon, "admission_loop", idle)
    monkeypatch.setattr(
        ledger, "append_event", Mock(side_effect=sqlite3.OperationalError("database is locked"))
    )
    app = daemon.create_app(
        config,
        ledger,
        start_reconciler=False,
        start_admission=True,
        jobs=SimpleNamespace(
            recover_running_jobs=fail,
            close_shared_admission=lambda: None,
            renew_daemon_lease=lambda: None,
            readings=SimpleNamespace(start=lambda: None, stop=lambda: None),
        ),
    )

    async def run():
        async with app.router.lifespan_context(app):
            await asyncio.sleep(0)

    asyncio.run(run())
    assert "recovery failed" in caplog.text
    assert "failed to record admission.failed" in caplog.text


def test_attempt_recovery_runs_while_discovery_fails(monkeypatch):
    recovered = Mock()
    monkeypatch.setattr(daemon, "recover_attempts", recovered)
    monkeypatch.setattr(daemon, "RECONCILE_INTERVAL_SECONDS", 0.01)
    ledger = SimpleNamespace(append_event=Mock())
    discovery = SimpleNamespace(reconcile=Mock(side_effect=RuntimeError("cluster unavailable")))

    async def run():
        tasks = [
            asyncio.create_task(daemon.reconciler_loop(ledger, discovery)),
            asyncio.create_task(daemon.attempt_recovery_loop(ledger)),
        ]
        try:
            async with asyncio.timeout(2):
                while not recovered.called or not discovery.reconcile.called:
                    await asyncio.sleep(0.01)
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with suppress(asyncio.CancelledError):
                    await task

    asyncio.run(run())
    recovered.assert_called_with(ledger)
    assert discovery.reconcile.called


def test_port_seed_precedes_ready_and_loop_claims_later_rows(config, ledger, monkeypatch):
    from cobox.core import port_reservations as ports

    monkeypatch.setattr(daemon, "ADMISSION_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(daemon.Discovery, "classify_legacy", lambda *_: None)
    monkeypatch.setattr("cobox.fixtures.manager.backfill_box_stamps", lambda *_: None)
    ledger.register_deployment("existing", str(config.state_dir), "owner", supervisor_port=45585)
    jobs = SimpleNamespace(close_shared_admission=lambda: None, renew_daemon_lease=lambda: None)
    app = daemon.create_app(
        config, ledger, jobs=jobs, start_admission=False, start_reconciler=False
    )

    async def run():
        async with app.router.lifespan_context(app):
            # No await after entering: a background task cannot seed this for startup.
            rows = ports._requests(ledger)
            assert len(rows) == 1 and rows[0]["response"] is not None
            ledger.register_deployment(
                "later", str(config.state_dir), "owner", supervisor_port=45586
            )
            async with asyncio.timeout(3):
                while not any(
                    row["instance"] == "later" and row["response"]
                    for row in ports._requests(ledger)
                ):
                    await asyncio.sleep(0.01)
            assert jobs.port_reconcile_in_background

    asyncio.run(run())
