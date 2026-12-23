#!/usr/bin/env python3
"""Self-contained SQLite FTS5 corpus search server for the cobox search-lab example.

Uses only the Python standard library (`sqlite3` + `http.server`). Stores its
index in `$COBOX_VOLUME_DATA/index.db` (or `--db`)
and handles SIGTERM cleanly so cobox's cold volume capture always observes a clean
exit (status 0).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import sqlite3
import sys
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit


def corpus_digest(corpus_path: Path) -> tuple[str, int, list[dict[str, str]]]:
    """Parse corpus.jsonl and compute a deterministic SHA-256 inputs digest."""
    docs: list[dict[str, str]] = []
    hasher = hashlib.sha256()
    for line_no, raw in enumerate(corpus_path.read_text(encoding="utf-8").splitlines(), start=1):
        stripped = raw.strip()
        if not stripped:
            continue
        item = json.loads(stripped)
        if not isinstance(item, dict) or not {"id", "title", "body"} <= item.keys():
            raise ValueError(f"{corpus_path}:{line_no}: expected id, title, and body keys")
        doc = {
            "id": str(item["id"]),
            "title": str(item["title"]),
            "topic": str(item.get("topic", "general")),
            "body": str(item["body"]),
        }
        docs.append(doc)
        canonical = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode("utf-8")
        hasher.update(canonical + b"\n")
    return f"sha256:{hasher.hexdigest()}", len(docs), docs


def init_db(db_path: Path) -> None:
    """Create the SQLite FTS5 schema if absent using DELETE journal mode."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS docs ("
            "id TEXT PRIMARY KEY, title TEXT NOT NULL, topic TEXT NOT NULL, body TEXT NOT NULL"
            ")"
        )
        conn.execute(
            "CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts "
            "USING fts5(id UNINDEXED, title, topic, body)"
        )
        conn.commit()


def index_corpus(corpus_path: Path, db_path: Path) -> dict[str, Any]:
    """Rebuild the SQLite FTS5 index from corpus_path inside db_path."""
    digest, count, docs = corpus_digest(corpus_path)
    init_db(db_path)
    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("DELETE FROM docs")
        conn.execute("DELETE FROM docs_fts")
        conn.executemany(
            "INSERT INTO docs(id, title, topic, body) VALUES (?, ?, ?, ?)",
            [(d["id"], d["title"], d["topic"], d["body"]) for d in docs],
        )
        conn.executemany(
            "INSERT INTO docs_fts(id, title, topic, body) VALUES (?, ?, ?, ?)",
            [(d["id"], d["title"], d["topic"], d["body"]) for d in docs],
        )
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES ('corpus_sha256', ?)",
            (digest,),
        )
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES ('doc_count', ?)",
            (str(count),),
        )
        conn.commit()
    return {"corpus_sha256": digest, "indexed_docs": count, "db_path": str(db_path)}


def db_stats(db_path: Path, *, read_only: bool = False) -> dict[str, Any]:
    """Read current indexed document count and corpus digest from db_path."""
    if not db_path.exists():
        return {"indexed_docs": 0, "corpus_sha256": None}
    uri = f"file:{db_path}?mode=ro" if read_only else str(db_path)
    with sqlite3.connect(uri, uri=read_only) as conn:
        count_row = conn.execute("SELECT COUNT(*) FROM docs").fetchone()
        meta_row = conn.execute("SELECT value FROM meta WHERE key = 'corpus_sha256'").fetchone()
    return {
        "indexed_docs": int(count_row[0]) if count_row else 0,
        "corpus_sha256": str(meta_row[0]) if meta_row else None,
    }


def search_docs(db_path: Path, query: str, *, limit: int = 5) -> list[dict[str, str]]:
    """Run an FTS5 search query against db_path, returning top ranked hits."""
    cleaned = "".join(ch if ch.isalnum() or ch in {"-", "_"} else " " for ch in query).strip()
    if not cleaned or not db_path.exists():
        return []
    tokens = [f'"{tok}"' for tok in cleaned.split() if tok]
    if not tokens:
        return []
    fts_expr = " AND ".join(tokens)
    with sqlite3.connect(db_path) as conn:
        rows = conn.execute(
            "SELECT id, title, topic, snippet(docs_fts, 3, '[', ']', '...', 18) "
            "FROM docs_fts WHERE docs_fts MATCH ? ORDER BY bm25(docs_fts) LIMIT ?",
            (fts_expr, max(1, min(limit, 50))),
        ).fetchall()
    return [{"id": row[0], "title": row[1], "topic": row[2], "snippet": row[3]} for row in rows]


class SearchHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        address: tuple[str, int],
        *,
        db_path: Path,
        default_corpus: Path,
        revision: str,
        runtime_identity: str,
        configuration_fingerprint: str,
    ) -> None:
        self.db_path = db_path
        self.default_corpus = default_corpus
        self.revision = revision
        self.runtime_identity = runtime_identity
        self.configuration_fingerprint = configuration_fingerprint
        self.index_lock = threading.Lock()
        super().__init__(address, SearchRequestHandler)


class SearchRequestHandler(BaseHTTPRequestHandler):
    server: SearchHTTPServer

    def log_message(self, format: str, *args: object) -> None:
        print(
            f"[search-lab] {self.address_string()} - {format % args}", file=sys.stderr, flush=True
        )

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        if parsed.path == "/health":
            with self.server.index_lock:
                stats = db_stats(self.server.db_path)
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "revision": self.server.revision,
                    "runtime_identity": self.server.runtime_identity,
                    "configuration_fingerprint": self.server.configuration_fingerprint,
                    **stats,
                },
            )
            return

        if parsed.path == "/search":
            params = parse_qs(parsed.query)
            query = (params.get("q") or [""])[0].strip()
            try:
                limit = int((params.get("limit") or ["5"])[0])
            except ValueError:
                limit = 5
            with self.server.index_lock:
                stats = db_stats(self.server.db_path)
                hits = search_docs(self.server.db_path, query, limit=limit)
            self._send_json(
                HTTPStatus.OK,
                {
                    "query": query,
                    "count": len(hits),
                    "indexed_docs": stats["indexed_docs"],
                    "corpus_sha256": stats["corpus_sha256"],
                    "hits": hits,
                },
            )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"unknown route: {parsed.path}"})

    def do_POST(self) -> None:
        parsed = urlsplit(self.path)
        if parsed.path != "/index":
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"unknown route: {parsed.path}"})
            return
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8")) if raw.strip() else {}
        except ValueError as error:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"invalid JSON: {error}"})
            return
        corpus_arg = body.get("corpus_path")
        corpus_path = Path(corpus_arg) if corpus_arg else self.server.default_corpus
        if not corpus_path.is_file():
            self._send_json(
                HTTPStatus.BAD_REQUEST, {"error": f"corpus file not found: {corpus_path}"}
            )
            return
        with self.server.index_lock:
            result = index_corpus(corpus_path, self.server.db_path)
        self._send_json(HTTPStatus.OK, {"ok": True, **result})


def _default_db_path() -> Path:
    vol_dir = os.environ.get("COBOX_VOLUME_DATA")
    if vol_dir:
        return Path(vol_dir) / "index.db"
    return Path.cwd() / ".search-lab-data" / "index.db"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="SQLite FTS5 corpus search server")
    sub = parser.add_subparsers(dest="command", required=True)

    idx = sub.add_parser("index", help="index corpus.jsonl into a SQLite database")
    idx.add_argument(
        "--corpus", type=Path, default=Path(__file__).resolve().parent / "corpus.jsonl"
    )
    idx.add_argument("--db", type=Path, default=None)

    srv = sub.add_parser("serve", help="serve /health, /search, and /index on 127.0.0.1")
    srv.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("COBOX_PORT_HTTP") or "18080"),
    )
    srv.add_argument("--db", type=Path, default=None)
    srv.add_argument(
        "--corpus", type=Path, default=Path(__file__).resolve().parent / "corpus.jsonl"
    )
    srv.add_argument("--revision", default="dev")
    srv.add_argument("--runtime-id", default="local")
    srv.add_argument("--config-fp", default="sha256:local")

    args = parser.parse_args(argv)
    db_path = args.db or _default_db_path()

    if args.command == "index":
        result = index_corpus(args.corpus, db_path)
        print(json.dumps(result, sort_keys=True))
        return 0

    init_db(db_path)
    httpd = SearchHTTPServer(
        ("127.0.0.1", args.port),
        db_path=db_path,
        default_corpus=args.corpus,
        revision=args.revision,
        runtime_identity=args.runtime_id,
        configuration_fingerprint=args.config_fp,
    )

    shutdown_event = threading.Event()

    def _request_shutdown(_signum: int, _frame: object) -> None:
        shutdown_event.set()

    signal.signal(signal.SIGTERM, _request_shutdown)
    signal.signal(signal.SIGINT, _request_shutdown)

    print(
        f"[search-lab] serving http://127.0.0.1:{args.port} with db={db_path}",
        file=sys.stderr,
        flush=True,
    )
    server_thread = threading.Thread(
        target=httpd.serve_forever, kwargs={"poll_interval": 0.1}, name="search-lab-http"
    )
    server_thread.start()
    try:
        while server_thread.is_alive() and not shutdown_event.wait(timeout=0.5):
            pass
    finally:
        if shutdown_event.is_set():
            print(
                "[search-lab] received stop signal, shutting down cleanly",
                file=sys.stderr,
                flush=True,
            )
        httpd.shutdown()
        server_thread.join(timeout=5.0)
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
