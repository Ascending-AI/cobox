from __future__ import annotations

import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import httpx
import pytest

from cobox import cli
from cobox.core import http as cobox_http


@pytest.mark.parametrize("method", ["GET", "POST"])
def test_connection_refused_then_live_server_accepts(monkeypatch, method):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        address = probe.getsockname()
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            received.append(self.command)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        do_POST = do_GET

        def log_message(self, *_args):
            pass

    servers = []

    def after_refusal(_seconds):
        assert not servers
        server = ThreadingHTTPServer(address, Handler)
        servers.append(server)
        Thread(target=server.serve_forever, daemon=True).start()

    monkeypatch.setattr(cobox_http.time, "sleep", after_refusal)
    try:
        with httpx.Client(base_url=f"http://{address[0]}:{address[1]}", trust_env=False) as client:
            assert cobox_http.request(client, method, "/api/jobs").json() == {"ok": True}
        assert len(servers) == 1  # A real refused connection reached the retry backoff.
        assert received == [method]
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()


@pytest.mark.parametrize("method", ["GET", "POST"])
def test_503_before_handling_retries(method, monkeypatch):
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(
            503 if len(calls) == 1 else 200,
            headers={"Cobox-Retry-Safe": "1"},
            json={"ok": True},
        )

    monkeypatch.setattr(cobox_http.time, "sleep", lambda _: None)
    with httpx.Client(base_url="http://cobox", transport=httpx.MockTransport(handle)) as client:
        assert (
            cobox_http.request(client, method, "/api/jobs", json={"argv": ["true"]}).status_code
            == 200
        )
    assert len(calls) == 2
    assert calls[0].content == calls[1].content


@pytest.mark.parametrize(
    "failure", [httpx.ReadError, httpx.ReadTimeout, httpx.WriteError, httpx.RemoteProtocolError]
)
def test_ambiguous_write_does_not_retry(failure):
    calls = []

    def handle(request):
        calls.append(request)
        raise failure("response lost", request=request)

    with (
        httpx.Client(base_url="http://cobox", transport=httpx.MockTransport(handle)) as client,
        pytest.raises(failure),
    ):
        cobox_http.request(client, "POST", "/api/jobs")
    assert len(calls) == 1


def test_unmarked_503_write_does_not_retry():
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(503)

    with httpx.Client(base_url="http://cobox", transport=httpx.MockTransport(handle)) as client:
        assert cobox_http.request(client, "POST", "/api/jobs").status_code == 503
    assert len(calls) == 1


@pytest.mark.parametrize("unavailable", ["connection", "503"])
def test_retry_deadline_is_bounded(monkeypatch, unavailable):
    clock = [0.0]
    attempts = []
    monkeypatch.setattr(cobox_http.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        cobox_http.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    monkeypatch.setattr(cobox_http, "RETRY_SECONDS", 0.5)

    def handle(request):
        attempts.append(request)
        if unavailable == "connection":
            raise httpx.ConnectError("refused", request=request)
        return httpx.Response(503)

    with httpx.Client(base_url="http://cobox", transport=httpx.MockTransport(handle)) as client:
        if unavailable == "connection":
            with pytest.raises(httpx.ConnectError):
                cobox_http.request(client, "GET", "/api/jobs/job")
        else:
            assert cobox_http.request(client, "GET", "/api/jobs/job").status_code == 503
    assert clock[0] == pytest.approx(0.5)
    assert len(attempts) == 4
    assert attempts[-1].extensions["timeout"]["read"] < 0.01


def test_log_stream_retries_broken_connection_and_503(monkeypatch, capsys):
    calls = []

    def handle(request):
        calls.append(request.url.path)
        if len(calls) == 1:
            raise httpx.ReadError("daemon restarted", request=request)
        if request.url.path.endswith("/log"):
            if calls.count(request.url.path) == 1:
                return httpx.Response(503)
            return httpx.Response(200, text="before\nafter\n")
        return httpx.Response(200, json={"state": "succeeded", "exit_code": 0})

    monkeypatch.setattr(cobox_http.time, "sleep", lambda _: None)
    with httpx.Client(base_url="http://cobox", transport=httpx.MockTransport(handle)) as client:
        assert cli._stream_job(client, "job") == 0
    assert capsys.readouterr().out == "before\nafter\n"
    assert len(calls) == 4
