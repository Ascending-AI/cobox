from __future__ import annotations

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from cobox import daemon


@pytest.mark.parametrize("listen_pid", [None, "0"])
def test_manual_serve_binds_without_activation(config, tmp_path, monkeypatch, listen_pid):
    if listen_pid is None:
        monkeypatch.delenv("LISTEN_PID", raising=False)
    else:
        monkeypatch.setenv("LISTEN_PID", listen_pid)
    monkeypatch.setenv("LISTEN_FDS", "1")
    monkeypatch.setattr(daemon, "create_app", lambda *_a, **_k: object())
    seen = []
    monkeypatch.setattr(daemon.CoboxServer, "run", lambda self: seen.append(self.config))
    daemon.serve(config, test_lock_path=tmp_path / "lock")
    assert seen[0].fd is None
    assert (seen[0].host, seen[0].port) == config.bind_host_port
    assert seen[0].timeout_graceful_shutdown < 40


def test_fd_handoff_clears_environment_and_child_inheritance(monkeypatch):
    monkeypatch.setenv("LISTEN_PID", str(os.getpid()))
    monkeypatch.setenv("LISTEN_FDS", "1")
    monkeypatch.setenv("LISTEN_FDNAMES", "cobox")
    inherited = []
    monkeypatch.setattr(
        daemon.os, "set_inheritable", lambda fd, value: inherited.append((fd, value))
    )
    assert daemon.activated_socket_fd() == 3
    assert inherited == [(3, False)]
    assert "LISTEN_PID" not in os.environ
    assert "LISTEN_FDS" not in os.environ
    assert "LISTEN_FDNAMES" not in os.environ


def test_multiple_activation_sockets_are_refused(monkeypatch):
    monkeypatch.setenv("LISTEN_PID", str(os.getpid()))
    monkeypatch.setenv("LISTEN_FDS", "2")
    with pytest.raises(RuntimeError, match="exactly one"):
        daemon.activated_socket_fd()


def test_uvicorn_serves_inherited_tcp_socket(config, tmp_path):
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    port = listener.getsockname()[1]
    source = f"""
import os
from pathlib import Path
from cobox import daemon
from dataclasses import replace
from cobox.core.config import load_defaults
os.dup2({listener.fileno()}, 3)
os.environ["LISTEN_PID"] = str(os.getpid())
os.environ["LISTEN_FDS"] = "1"
os.environ.pop("NOTIFY_SOCKET", None)
create_app = daemon.create_app
daemon.create_app = lambda config, **kw: create_app(config, start_reconciler=False)
# The configured bind is deliberately different from the inherited listener.
daemon.serve(replace(load_defaults(), bind="127.0.0.1:1",
                     state_dir=Path({str(config.state_dir)!r})),
             test_lock_path=Path({str(tmp_path / "lock")!r}))
"""
    with (tmp_path / "server.log").open("w+") as log:
        process = subprocess.Popen(
            [sys.executable, "-c", source], pass_fds=(listener.fileno(),), stdout=log, stderr=log
        )
        try:
            deadline = time.monotonic() + 10
            with httpx.Client(
                base_url=f"http://127.0.0.1:{port}", timeout=0.2, trust_env=False
            ) as client:
                while True:
                    try:
                        response = client.get("/api/version")
                        break
                    except httpx.TransportError:
                        assert process.poll() is None, (tmp_path / "server.log").read_text()
                        assert time.monotonic() < deadline
            assert response.status_code == 200
            assert response.json()["code_version"] == daemon.code_version()
        finally:
            process.terminate()
            process.wait(timeout=10)
            listener.close()


def test_readiness_follows_recovery_and_listener_startup(config, ledger, monkeypatch):
    events = []
    jobs = SimpleNamespace(
        recover_running_jobs=lambda: events.append("recover"),
        close_shared_admission=lambda: None,
        renew_daemon_lease=lambda: None,
        readings=SimpleNamespace(start=lambda: None, stop=lambda: None),
    )

    async def idle(*_args):
        await asyncio.Event().wait()

    monkeypatch.setattr(daemon, "reconciler_loop", idle)
    monkeypatch.setattr(daemon, "admission_loop", idle)
    app = daemon.create_app(config, ledger, jobs=jobs)

    async def startup(self, sockets=None):
        async with app.router.lifespan_context(app):
            assert events == ["recover"]
            events.append("listen")
            self.started = True

    monkeypatch.setattr(daemon.uvicorn.Server, "startup", startup)
    monkeypatch.setattr(daemon, "notify_systemd", events.append)
    server = daemon.CoboxServer(daemon.uvicorn.Config(app))
    asyncio.run(server.startup())
    assert events == ["recover", "listen", "READY=1"]


def test_startup_serves_when_cluster_and_recovery_fail(config, ledger, monkeypatch):
    def fail(*_args):
        raise RuntimeError("unavailable")

    async def idle(*_args):
        await asyncio.Event().wait()

    monkeypatch.setattr(daemon, "admission_loop", idle)
    app = daemon.create_app(
        config,
        ledger,
        discovery=SimpleNamespace(reconcile=fail),
        jobs=SimpleNamespace(
            recover_running_jobs=fail,
            close_shared_admission=lambda: None,
            renew_daemon_lease=lambda: None,
            readings=SimpleNamespace(start=lambda: None, stop=lambda: None),
        ),
    )
    with TestClient(app) as client:
        assert client.get("/api/version").status_code == 200
    kinds = {event.kind for event in ledger.list_events(10)}
    assert "admission.failed" in kinds


def test_shutdown_rejects_work_before_handler_and_cancels_loops(config, ledger, monkeypatch):
    app = daemon.create_app(config, ledger, start_reconciler=False)
    notifications = []
    monkeypatch.setattr(daemon, "notify_systemd", notifications.append)
    server = daemon.CoboxServer(daemon.uvicorn.Config(app))
    with TestClient(app) as client:
        task = SimpleNamespace(cancel=lambda: notifications.append("cancel"))
        app.state.background_tasks.append(task)
        server.handle_exit(signal.SIGTERM, None)
        response = client.post(
            "/api/jobs", json={"class": "other", "owner": "test", "argv": ["true"]}
        )
        assert response.status_code == 503
        assert response.headers["Cobox-Retry-Safe"] == "1"
        assert ledger.list_jobs() == []
        app.state.background_tasks.clear()
    assert server.should_exit
    assert notifications == ["cancel", "STOPPING=1"]


def test_systemd_notification_datagram(tmp_path, monkeypatch):
    address = str(tmp_path / "notify.sock")
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
        receiver.bind(address)
        receiver.settimeout(1)
        monkeypatch.setenv("NOTIFY_SOCKET", address)
        daemon.notify_systemd("READY=1")
        assert receiver.recv(1024) == b"READY=1"
