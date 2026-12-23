#!/usr/bin/env python3
"""Minimal HTTP server for the zero-adapter declarative cobox starter.

Defaults to loopback (`LISTEN_HOST=127.0.0.1`) and reads its port from
`LISTEN_PORT` (falling back to `$COBOX_PORT_HTTP`, then `8080`)
and its cobox-managed persistent directory from `$COBOX_VOLUME_DATA`.
Exits cleanly (status 0) on SIGTERM.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit


def _data_file() -> Path:
    base = Path(os.environ.get("COBOX_VOLUME_DATA") or ".declarative-starter-data")
    base.mkdir(parents=True, exist_ok=True)
    return base / "state.json"


class StarterHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        print(f"[starter] {self.address_string()} - {format % args}", file=sys.stderr, flush=True)

    def _reply(self, status: HTTPStatus, body: dict[str, object]) -> None:
        raw = (json.dumps(body, sort_keys=True) + "\n").encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        if path == "/":
            self._reply(
                HTTPStatus.OK,
                {
                    "app": os.environ.get("COBOX_APP") or "declarative-starter",
                    "instance": os.environ.get("COBOX_INSTANCE") or "local",
                    "routes": ["/", "/healthz", "/notes"],
                },
            )
            return
        if path == "/healthz":
            self._reply(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "app": os.environ.get("COBOX_APP") or "declarative-starter",
                    "instance": os.environ.get("COBOX_INSTANCE") or "local",
                    "data_dir": str(_data_file().parent),
                },
            )
            return
        if path == "/notes":
            target = _data_file()
            notes = json.loads(target.read_text(encoding="utf-8")) if target.is_file() else []
            self._reply(HTTPStatus.OK, {"notes": notes})
            return
        self._reply(HTTPStatus.NOT_FOUND, {"error": f"unknown route: {path}"})

    def do_POST(self) -> None:
        if urlsplit(self.path).path != "/notes":
            self._reply(HTTPStatus.NOT_FOUND, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length", "0") or "0")
        payload = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
        target = _data_file()
        notes = json.loads(target.read_text(encoding="utf-8")) if target.is_file() else []
        notes.append(str(payload.get("text", "")))
        target.write_text(json.dumps(notes, indent=2) + "\n", encoding="utf-8")
        self._reply(HTTPStatus.CREATED, {"count": len(notes)})


def main() -> int:
    host = os.environ.get("LISTEN_HOST", "127.0.0.1")
    port = int(os.environ.get("LISTEN_PORT") or os.environ.get("COBOX_PORT_HTTP") or "8080")
    _data_file()
    ThreadingHTTPServer.allow_reuse_address = True
    httpd = ThreadingHTTPServer((host, port), StarterHandler)

    shutdown_event = threading.Event()

    def _shutdown(_signum: int, _frame: object) -> None:
        shutdown_event.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    print(f"[starter] listening on http://{host}:{port}", file=sys.stderr, flush=True)
    server_thread = threading.Thread(
        target=httpd.serve_forever, kwargs={"poll_interval": 0.1}, name="starter-http"
    )
    server_thread.start()
    try:
        while server_thread.is_alive() and not shutdown_event.wait(timeout=0.5):
            pass
    finally:
        httpd.shutdown()
        server_thread.join(timeout=5.0)
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
