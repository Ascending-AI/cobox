#!/usr/bin/env python3
"""Reference schema-1 cobox app adapter for search-lab (zero cobox imports).

Demonstrates a volume-backed host-runtime app (`databases: {}`,
`volumes: {"data": {"mount": "/data"}}`) with recipe-driven SQLite FTS5 fixtures,
deterministic input digests, clean SIGTERM shutdown, and attach-time verification.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any

from app import corpus_digest, db_stats

ROOT = Path(__file__).resolve().parent
CORPUS_PATH = ROOT / "corpus.jsonl"
RECIPE_NAME = "corpus-smoke"
SMOKE_QUERY = "consensus"
PORT_BASE = 18000
PORT_SPAN = 2000


def _emit(payload: dict[str, Any]) -> int:
    print(json.dumps({"schema": 1, **payload}, sort_keys=True))
    return 0


def _git(*args: str) -> str | None:
    try:
        res = subprocess.run(
            ["git", "-C", str(ROOT), *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except OSError:
        return None
    return res.stdout.strip() if res.returncode == 0 and res.stdout.strip() else None


def _instance_port(instance: str) -> int:
    digest = hashlib.sha256(f"search-lab:{instance}".encode()).digest()
    return PORT_BASE + (int.from_bytes(digest[:4], "big") % PORT_SPAN)


def _config_fingerprint() -> str:
    hasher = hashlib.sha256()
    for name in ("cobox.yaml", "app.py"):
        path = ROOT / name
        if path.is_file():
            hasher.update(path.read_bytes())
    return f"sha256:{hasher.hexdigest()[:16]}"


def _runtime_state_path(instance: str) -> Path | None:
    git_dir = _git("rev-parse", "--absolute-git-dir")
    if not git_dir:
        return None
    return Path(git_dir) / f"search-lab-runtime-{instance}.json"


def _read_runtime_state(instance: str) -> dict[str, Any]:
    path = _runtime_state_path(instance)
    if path is None or not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _write_runtime_state(instance: str, payload: dict[str, Any]) -> None:
    path = _runtime_state_path(instance)
    if path is None:
        return
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _http_json(
    url: str, *, method: str = "GET", payload: dict[str, Any] | None = None
) -> dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _describe_payload(instance: str) -> dict[str, Any]:
    port = _instance_port(instance)
    url = f"http://127.0.0.1:{port}"
    return {
        "runtime": "host",
        "namespace": f"search-lab-{instance}",
        "release": f"search-lab-{instance}",
        "app_host": "127.0.0.1",
        "base_url": url,
        "ingress_url": url,
        "ports": {"http": port},
        "databases": {},
        "qdrant": None,
        "volumes": {"data": {"mount": "/data"}},
        "configuration_default": True,
        "configuration_fingerprint": _config_fingerprint(),
    }


def _cmd_describe(args: argparse.Namespace) -> int:
    return _emit(_describe_payload(args.instance))


def _cmd_start(args: argparse.Namespace) -> int:
    port = _instance_port(args.instance)
    vol_dir = (os.environ.get("COBOX_VOLUME_DATA") or "").strip()
    if not vol_dir:
        print(
            "search-lab start requires COBOX_VOLUME_DATA to be set by "
            "cobox; next: deploy through `cobox deploy` or export COBOX_VOLUME_DATA=/path/to/dir",
            file=sys.stderr,
        )
        return 1
    db_path = Path(vol_dir) / "index.db"
    revision = _git("rev-parse", "HEAD") or "dev"
    config_fp = _config_fingerprint()
    runtime_id = f"search-lab-{args.instance}-{uuid.uuid4().hex[:8]}"

    _write_runtime_state(
        args.instance,
        {
            "port": port,
            "db_path": str(db_path),
            "revision": revision,
            "configuration_fingerprint": config_fp,
            "runtime_identity": runtime_id,
        },
    )

    # Exec app.py directly so there is one process in the systemd unit and SIGTERM
    # reaches the HTTP server cleanly without parent/child signal races.
    argv = [
        sys.executable,
        str(ROOT / "app.py"),
        "serve",
        "--port",
        str(port),
        "--db",
        str(db_path),
        "--corpus",
        str(CORPUS_PATH),
        "--revision",
        revision,
        "--runtime-id",
        runtime_id,
        "--config-fp",
        config_fp,
    ]
    os.chdir(ROOT)
    os.execv(sys.executable, argv)
    return 1  # unreachable


def _cmd_ready(args: argparse.Namespace) -> int:
    port = _instance_port(args.instance)
    saved = _read_runtime_state(args.instance)
    fallback_rev = saved.get("revision") or _git("rev-parse", "HEAD") or "dev"
    fallback_fp = saved.get("configuration_fingerprint") or _config_fingerprint()
    try:
        health = _http_json(f"http://127.0.0.1:{port}/health")
    except (OSError, urllib.error.URLError, ValueError) as error:
        return _emit(
            {
                "state": "starting",
                "reason": f"waiting for http://127.0.0.1:{port}/health ({error})",
                "revision": fallback_rev,
                "runtime_identity": saved.get("runtime_identity"),
                "configuration_fingerprint": fallback_fp,
                "configuration_default": True,
            }
        )
    rev = str(health.get("revision") or fallback_rev)
    fp = str(health.get("configuration_fingerprint") or fallback_fp)
    return _emit(
        {
            "state": "ready",
            "reason": None,
            "revision": rev,
            "build_identity": f"search-lab:{rev[:12]}",
            "runtime_identity": health.get("runtime_identity"),
            "configuration_fingerprint": fp,
            "configuration_default": True,
        }
    )


def _cmd_stop(args: argparse.Namespace) -> int:
    state_path = _runtime_state_path(args.instance)
    if state_path is not None:
        state_path.unlink(missing_ok=True)
    return _emit({"warnings": []})


def _cmd_recover_check(args: argparse.Namespace) -> int:
    return _emit(
        {
            "allowed": True,
            "reason": "SQLite FTS5 volume is safe to reopen on restart",
            "evidence": {"instance": args.instance, "app_present": (ROOT / "app.py").is_file()},
            "owned_ports": [],
        }
    )


def _cmd_identity(_args: argparse.Namespace) -> int:
    digest, _, _ = corpus_digest(CORPUS_PATH)
    code_hash = hashlib.sha256((ROOT / "app.py").read_bytes()).hexdigest()[:8]
    combined = hashlib.sha256(f"{digest}:{code_hash}".encode()).hexdigest()[:16]
    return _emit(
        {
            "identity": f"search-lab:{combined}",
            "paths": ["corpus.jsonl", "app.py"],
            "migrations_tree": "MISSING",
        }
    )


def _require_recipe(recipe: str) -> None:
    if recipe != RECIPE_NAME:
        print(f"no recipe {recipe}", file=sys.stderr)
        raise SystemExit(1)


def _cmd_fixture_recipe(args: argparse.Namespace) -> int:
    _require_recipe(args.recipe)
    return _emit(
        {
            "recipe": {
                "name": RECIPE_NAME,
                "corpus": "corpus.jsonl",
                "smoke_query": SMOKE_QUERY,
            },
            "manual": False,
            "state_file": "state.json",
            "timeouts": {"setup_s": 60, "prepare_s": 120, "verify_s": 60, "inputs_s": 60},
        }
    )


def _cmd_fixture_inputs(args: argparse.Namespace) -> int:
    _require_recipe(args.recipe)
    if args.artifacts:
        state_path = Path(args.artifacts) / "state.json"
        if not state_path.is_file():
            print(f"missing {state_path}", file=sys.stderr)
            return 1
        state = json.loads(state_path.read_text(encoding="utf-8"))
        return _emit({"inputs": state["inputs"], "summary": state["summary"]})
    digest, count, _ = corpus_digest(CORPUS_PATH)
    return _emit({"inputs": digest, "summary": f"corpus.jsonl ({count} documents)"})


def _cmd_fixture_setup(args: argparse.Namespace) -> int:
    recipe_path = Path(args.artifacts) / "recipe.json"
    if not recipe_path.is_file():
        return _emit({"ok": False, "reason": f"missing {recipe_path}", "details": {}})
    digest, count, _ = corpus_digest(CORPUS_PATH)
    return _emit(
        {"ok": True, "reason": None, "details": {"corpus_sha256": digest, "doc_count": count}}
    )


def _cmd_fixture_prepare(args: argparse.Namespace) -> int:
    port = _instance_port(args.instance)
    digest, count, _ = corpus_digest(CORPUS_PATH)
    result = _http_json(
        f"http://127.0.0.1:{port}/index",
        method="POST",
        payload={"corpus_path": str(CORPUS_PATH)},
    )
    state = {
        "recipe": RECIPE_NAME,
        "fixture_id": args.fixture_id,
        "inputs": digest,
        "summary": f"corpus.jsonl ({count} documents)",
        "doc_count": result["indexed_docs"],
        "smoke_query": SMOKE_QUERY,
    }
    artifacts = Path(args.artifacts)
    artifacts.mkdir(parents=True, exist_ok=True)
    (artifacts / "state.json").write_text(
        json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return _emit(
        {
            "ok": True,
            "reason": None,
            "details": {"indexed_docs": result["indexed_docs"], "inputs": digest},
        }
    )


def _cmd_fixture_verify(args: argparse.Namespace) -> int:
    port = _instance_port(args.instance)
    state = json.loads((Path(args.artifacts) / "state.json").read_text(encoding="utf-8"))
    health = _http_json(f"http://127.0.0.1:{port}/health")
    if (
        health.get("indexed_docs") != state["doc_count"]
        or health.get("corpus_sha256") != state["inputs"]
    ):
        return _emit(
            {
                "ok": False,
                "reason": (
                    f"index mismatch: live={health.get('indexed_docs')} "
                    f"({health.get('corpus_sha256')}) "
                    f"expected={state['doc_count']} ({state['inputs']})"
                ),
                "details": {"health": health, "expected": state},
                "smoke": None,
            }
        )
    query = state.get("smoke_query", SMOKE_QUERY)
    search = _http_json(f"http://127.0.0.1:{port}/search?q={urllib.parse.quote(query)}")
    smoke = {"query": query, "result_count": search["count"]} if args.smoke else None
    if search["count"] < 1:
        return _emit(
            {
                "ok": False,
                "reason": f"smoke query {query!r} returned 0 hits",
                "details": {"search": search},
                "smoke": smoke,
            }
        )
    return _emit(
        {
            "ok": True,
            "reason": None,
            "details": {
                "indexed_docs": health["indexed_docs"],
                "corpus_sha256": health["corpus_sha256"],
            },
            "smoke": smoke,
        }
    )


def _cmd_fixture_evidence(args: argparse.Namespace) -> int:
    state = json.loads((Path(args.artifacts) / "state.json").read_text(encoding="utf-8"))
    saved = _read_runtime_state(args.instance)
    db_path_str = saved.get("db_path")
    if db_path_str and Path(db_path_str).is_file():
        frozen = db_stats(Path(db_path_str), read_only=True)
        if (
            frozen["indexed_docs"] != state["doc_count"]
            or frozen["corpus_sha256"] != state["inputs"]
        ):
            return _emit(
                {
                    "ok": False,
                    "reason": f"frozen SQLite index {frozen} disagrees with state.json",
                    "evidence": {"frozen": frozen, "expected": state},
                }
            )
    return _emit(
        {
            "ok": True,
            "reason": None,
            "evidence": {
                "doc_count": state["doc_count"],
                "corpus_sha256": state["inputs"],
            },
        }
    )


def _cmd_fixture_check(args: argparse.Namespace) -> int:
    results = []
    for raw_dir in args.artifacts:
        artifacts = Path(raw_dir)
        state_path = artifacts / "state.json"
        if not state_path.is_file():
            results.append(
                {
                    "artifacts": raw_dir,
                    "compatible": False,
                    "blockers": [
                        {
                            "code": "missing_artifacts",
                            "reason": f"{state_path} is missing",
                            "evidence": {"path": str(state_path)},
                        }
                    ],
                    "qdrant_index_additions": [],
                }
            )
        else:
            results.append(
                {
                    "artifacts": raw_dir,
                    "compatible": True,
                    "blockers": [],
                    "qdrant_index_additions": [],
                }
            )
    return _emit({"fixtures": results})


def _cmd_fixture_attach_state(args: argparse.Namespace) -> int:
    target_dir = Path(args.dir).resolve()
    state_path = target_dir / "state.json"
    if not state_path.is_file():
        print(f"missing {state_path}", file=sys.stderr)
        return 1
    state = json.loads(state_path.read_text(encoding="utf-8"))
    state["attached_instance"] = args.instance
    state_path.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return _emit({"state_file": str(state_path)})


def _cmd_fixture_check_attached(args: argparse.Namespace) -> int:
    port = _instance_port(args.instance)
    state = json.loads((Path(args.artifacts) / "state.json").read_text(encoding="utf-8"))
    health = _http_json(f"http://127.0.0.1:{port}/health")
    matched = (
        health.get("indexed_docs") == state["doc_count"]
        and health.get("corpus_sha256") == state["inputs"]
    )
    return _emit(
        {
            "status": "passed" if matched else "failed",
            "reason": None if matched else f"attached index {health} does not match {state}",
            "checks": {
                "indexed_docs": health.get("indexed_docs"),
                "expected_docs": state["doc_count"],
                "corpus_sha256": health.get("corpus_sha256"),
            },
        }
    )


def _cmd_selftest(_args: argparse.Namespace) -> int:
    checks: list[dict[str, Any]] = []
    desc = _describe_payload("selftest01")
    checks.append(
        {
            "name": "describe",
            "ok": desc["databases"] == {} and "data" in desc["volumes"],
            "detail": None,
        }
    )
    digest, count, _ = corpus_digest(CORPUS_PATH)
    checks.append(
        {
            "name": "corpus_inputs",
            "ok": count > 0 and digest.startswith("sha256:"),
            "detail": f"{count} docs",
        }
    )
    return _emit({"ok": all(item["ok"] for item in checks), "checks": checks})


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="adapter.py")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("describe")
    p.add_argument("--instance", required=True)
    p.set_defaults(func=_cmd_describe)

    p = sub.add_parser("start")
    p.add_argument("--instance", required=True)
    p.add_argument("--release", action="store_true")
    p.set_defaults(func=_cmd_start)

    p = sub.add_parser("ready")
    p.add_argument("--instance", required=True)
    p.set_defaults(func=_cmd_ready)

    p = sub.add_parser("stop")
    p.add_argument("--instance", required=True)
    p.add_argument("--keep-data", action="store_true")
    p.set_defaults(func=_cmd_stop)

    rec = sub.add_parser("recover")
    rec_sub = rec.add_subparsers(dest="recover_cmd", required=True)
    p = rec_sub.add_parser("check")
    p.add_argument("--instance", required=True)
    p.set_defaults(func=_cmd_recover_check)

    p = sub.add_parser("identity")
    p.set_defaults(func=_cmd_identity)

    fx = sub.add_parser("fixture")
    fx_sub = fx.add_subparsers(dest="fx_cmd", required=True)

    p = fx_sub.add_parser("recipe")
    p.add_argument("--recipe", required=True)
    p.set_defaults(func=_cmd_fixture_recipe)

    p = fx_sub.add_parser("inputs")
    p.add_argument("--recipe", required=True)
    p.add_argument("--artifacts")
    p.set_defaults(func=_cmd_fixture_inputs)

    p = fx_sub.add_parser("setup")
    p.add_argument("--artifacts", required=True)
    p.set_defaults(func=_cmd_fixture_setup)

    p = fx_sub.add_parser("prepare")
    p.add_argument("--instance", required=True)
    p.add_argument("--artifacts", required=True)
    p.add_argument("--fixture-id", required=True)
    p.add_argument("--resume", action="store_true")
    p.add_argument("extra", nargs="*")
    p.set_defaults(func=_cmd_fixture_prepare)

    p = fx_sub.add_parser("verify")
    p.add_argument("--instance", required=True)
    p.add_argument("--artifacts", required=True)
    p.add_argument("--smoke", action="store_true")
    p.set_defaults(func=_cmd_fixture_verify)

    p = fx_sub.add_parser("evidence")
    p.add_argument("--instance", required=True)
    p.add_argument("--artifacts", required=True)
    p.add_argument("--database", action="append", default=[])
    p.set_defaults(func=_cmd_fixture_evidence)

    p = fx_sub.add_parser("check")
    p.add_argument("--artifacts", action="append", required=True)
    p.set_defaults(func=_cmd_fixture_check)

    p = fx_sub.add_parser("attach-state")
    p.add_argument("--instance", required=True)
    p.add_argument("--dir", required=True)
    p.set_defaults(func=_cmd_fixture_attach_state)

    p = fx_sub.add_parser("check-attached")
    p.add_argument("--instance", required=True)
    p.add_argument("--artifacts", required=True)
    p.set_defaults(func=_cmd_fixture_check_attached)

    p = sub.add_parser("selftest")
    p.set_defaults(func=_cmd_selftest)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
