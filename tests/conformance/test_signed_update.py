"""Black-box conformance tests for signed stable updates, doctor hygiene, and install guards."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tomllib
from contextlib import closing
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

ROOT = Path(__file__).resolve().parents[2]
OLD_COMMIT = "a" * 40
NEW_COMMIT = "b" * 40
MIGRATIONS_DIR = ROOT / "src" / "cobox" / "migrations"


def _encode_minisign_pub(pub_bytes: bytes, key_id: bytes) -> str:
    return base64.b64encode(b"Ed" + key_id + pub_bytes).decode("ascii")


def _sign_minisign(payload: bytes, priv: Ed25519PrivateKey, key_id: bytes, comment: str) -> str:
    digest = hashlib.blake2b(payload, digest_size=64).digest()
    sig = priv.sign(digest)
    global_sig = priv.sign(sig + comment.encode("utf-8"))
    return (
        "untrusted comment: conformance test key\n"
        f"{base64.b64encode(b'ED' + key_id + sig).decode('ascii')}\n"
        f"trusted comment: {comment}\n"
        f"{base64.b64encode(global_sig).decode('ascii')}\n"
    )


def _schema_bounds() -> tuple[int, int]:
    sql_files = sorted(MIGRATIONS_DIR.glob("[0-9][0-9][0-9][0-9]_*.sql"))
    compat = tomllib.loads((MIGRATIONS_DIR / "compat.toml").read_text(encoding="utf-8"))
    floors = [compat[f"{idx:04}"]["minimum_reader_version"] for idx in range(1, len(sql_files) + 1)]
    return len(sql_files), max(floors)


def _start_server(routes: dict[str, tuple[int, bytes, dict[str, str]]]):
    seen: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            seen.append(self.path)
            entry = routes.get(self.path)
            if entry is None:
                self.send_response(404)
                self.end_headers()
                return
            status, body, headers = entry
            self.send_response(status)
            for key, value in headers.items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_port}", seen


def _seed_managed_release(home: Path, repo: str) -> tuple[Path, Path]:
    """Create a realistic managed `releases/<commit>/` directory using this checkout's package."""
    state_dir = home / ".local/state/cobox"
    rel_dir = state_dir / "releases" / OLD_COMMIT
    venv_dir = rel_dir / ".venv"
    site_pkg = venv_dir / "lib/python3.12/site-packages"
    site_pkg.mkdir(parents=True)
    # Symlink the current checkout's cobox & site-packages entries into a clean relocatable venv.
    shutil.copytree(ROOT / "src" / "cobox", site_pkg / "cobox")
    bin_dir = venv_dir / "bin"
    bin_dir.mkdir(parents=True)
    python_bin = bin_dir / "python"
    python_bin.symlink_to(Path(sys.executable).resolve())
    # Copy pyvenv.cfg so `sys.prefix` resolves inside `<state_dir>/releases/<OLD_COMMIT>/.venv`
    # while still seeing the test venv's installed dependencies via a .pth file.
    py_ver = f"python{sys.version_info.major}.{sys.version_info.minor}"
    current_site = Path(sys.prefix) / "lib" / py_ver / "site-packages"
    (site_pkg / "deps.pth").write_text(str(current_site) + "\n", encoding="utf-8")
    (venv_dir / "pyvenv.cfg").write_text(
        f"home = {Path(sys.executable).resolve().parent}\ninclude-system-site-packages = false\n",
        encoding="utf-8",
    )
    record = {
        "origin": {
            "url": f"https://github.com/{repo}",
            "vcs_info": {"vcs": "git", "commit_id": OLD_COMMIT},
        },
        "code_version": "conformance-old",
        "version": "0.1.0",
        "package": str((site_pkg / "cobox").relative_to(rel_dir)),
    }
    (rel_dir / "release.json").write_text(json.dumps(record), encoding="utf-8")
    (state_dir / "current").symlink_to(Path("releases") / OLD_COMMIT)
    (state_dir / "releases.json").write_text(
        json.dumps({"confirmed": OLD_COMMIT, "previous": None, "failed": None}),
        encoding="utf-8",
    )
    # Seed a minimal SQLite ledger at current schema.
    schema, floor = _schema_bounds()
    db_path = state_dir / "cobox.db"
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(f"PRAGMA user_version = {schema}")
        conn.execute("CREATE TABLE daemon_identity (id INTEGER PRIMARY KEY, daemon_id TEXT)")
        conn.execute("INSERT INTO daemon_identity (id, daemon_id) VALUES (1, 'box')")
        conn.execute(
            "CREATE TABLE schema_compatibility "
            "(id INTEGER PRIMARY KEY, minimum_reader_version INTEGER)"
        )
        conn.execute(
            "INSERT INTO schema_compatibility (id, minimum_reader_version) VALUES (1, ?)",
            (floor,),
        )
    return state_dir, python_bin


def _base_env(home: Path, extra_path: Path | None = None) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COBOX_", "COBOX_", "LISTEN_", "UV_TOOL_DIR", "PIPX_"))
        and key != "DBUS_SESSION_BUS_ADDRESS"
    }
    env["HOME"] = str(home)
    env["XDG_CONFIG_HOME"] = str(home / ".config")
    env["XDG_STATE_HOME"] = str(home / ".local/state")
    env["XDG_RUNTIME_DIR"] = str(home / "runtime")
    if extra_path is not None:
        env["PATH"] = f"{extra_path}:{Path(sys.executable).parent}:{env.get('PATH', '')}"
    else:
        env["PATH"] = f"{Path(sys.executable).parent}:{env.get('PATH', '')}"
    return env


def test_signed_stable_update_check_soak_floor_and_tamper_conformance(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    repo = "Ascending-AI/cobox"
    _state_dir, release_python = _seed_managed_release(home, repo)

    priv = Ed25519PrivateKey.generate()
    key_id = b"\xde\xad\xbe\xef\x01\x02\x03\x04"
    pub_b64 = _encode_minisign_pub(
        priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw), key_id
    )
    schema, floor = _schema_bounds()
    req_bytes = b"cobox==0.2.0 --hash=sha256:" + (b"9" * 64) + b"\n"
    req_sha = hashlib.sha256(req_bytes).hexdigest()

    routes: dict[str, tuple[int, bytes, dict[str, str]]] = {}
    server, base_url, seen = _start_server(routes)
    cfg_path = home / ".config/cobox/config.toml"
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    env = _base_env(home)

    def publish_manifest(
        *,
        published_at: str,
        version: str = "0.2.0",
        min_reader: int = floor,
        ledger_schema: int = schema,
        tamper: bool = False,
    ):
        manifest = {
            "schema": 1,
            "version": version,
            "commit": NEW_COMMIT,
            "published_at": published_at,
            "urgent": False,
            "ledger_schema": ledger_schema,
            "minimum_reader_version": min_reader,
            "requirements_url": f"{base_url}/releases/download/v{version}/requirements.txt",
            "requirements_sha256": req_sha,
        }
        raw = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")
        sig = _sign_minisign(raw, priv, key_id, f"version={version} commit={NEW_COMMIT}")
        routes["/releases/latest/download/release.json"] = (
            302,
            b"",
            {"Location": f"/releases/download/v{version}/release.json"},
        )
        routes[f"/releases/download/v{version}/release.json"] = (
            200,
            raw + b" " if tamper else raw,
            {"Content-Type": "application/json"},
        )
        routes["/releases/latest/download/release.json.minisig"] = (
            302,
            b"",
            {"Location": f"/releases/download/v{version}/release.json.minisig"},
        )
        routes[f"/releases/download/v{version}/release.json.minisig"] = (
            200,
            sig.encode("utf-8"),
            {"Content-Type": "text/plain"},
        )
        routes[f"/releases/download/v{version}/requirements.txt"] = (
            200,
            req_bytes,
            {"Content-Type": "text/plain"},
        )

    def run_update(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(release_python), "-P", "-m", "cobox", "update", *args],
            env=env,
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=30,
        )

    try:
        recent = (datetime.now(UTC) - timedelta(hours=6)).strftime("%Y-%m-%dT%H:%M:%SZ")
        publish_manifest(published_at=recent)

        # 1. Default mode = "check" exits 0 with update_available and skips requirements.txt.
        cfg_path.write_text(
            f'[update]\nrepository = "{repo}"\nurl = "{base_url}"\npublic_keys = ["{pub_b64}"]\n',
            encoding="utf-8",
        )
        res = run_update("--json")
        assert res.returncode == 0, res.stderr
        body = json.loads(res.stdout)
        assert body["outcome"] == "update_available"
        assert body["to_version"] == "0.2.0"
        assert "cobox update --apply" in body["reason"]
        assert "/releases/download/v0.2.0/requirements.txt" not in seen

        # 2. mode = "auto" respects soak_days and returns exit 0 with soaking.
        cfg_path.write_text(
            "[update]\n"
            f'repository = "{repo}"\n'
            'mode = "auto"\n'
            "soak_days = 3\n"
            f'url = "{base_url}"\n'
            f'public_keys = ["{pub_b64}"]\n',
            encoding="utf-8",
        )
        res_soak = run_update("--json")
        assert res_soak.returncode == 0, res_soak.stderr
        soak_body = json.loads(res_soak.stdout)
        assert soak_body["outcome"] == "soaking"
        assert "cobox update --apply" in soak_body["reason"]
        assert "/releases/download/v0.2.0/requirements.txt" not in seen

        # 3. Pre-download minimum_reader_version refusal never downloads requirements.txt.
        publish_manifest(published_at=recent, ledger_schema=schema + 2, min_reader=schema + 2)
        res_floor = run_update("--apply", "--json")
        assert res_floor.returncode == 0, res_floor.stderr
        floor_body = json.loads(res_floor.stdout)
        assert floor_body["outcome"] == "skipped"
        assert "cobox install --allow-incompatible-migration" in floor_body["reason"]
        assert "/releases/download/v0.2.0/requirements.txt" not in seen

        # 4. Tampered manifest fails closed with exit 1.
        publish_manifest(published_at=recent, tamper=True)
        res_tamper = run_update("--json")
        assert res_tamper.returncode == 1
        tamper_body = json.loads(res_tamper.stdout)
        assert tamper_body["outcome"] == "failed"
        assert "signature verification failed" in tamper_body["reason"]

        # 5. Missing pinned public keys fails closed with exit 1.
        publish_manifest(published_at=recent, tamper=False)
        cfg_path.write_text(
            f'[update]\nrepository = "{repo}"\nurl = "{base_url}"\n',
            encoding="utf-8",
        )
        res_nokey = run_update("--json")
        assert res_nokey.returncode == 1
        nokey_body = json.loads(res_nokey.stdout)
        assert nokey_body["outcome"] == "failed"
        assert "no release signing public keys are pinned" in nokey_body["reason"]

        # 6. Downgrade replay fails closed with exit 1 even with --apply.
        cfg_path.write_text(
            "[update]\n"
            f'repository = "{repo}"\n'
            'mode = "auto"\n'
            f'url = "{base_url}"\n'
            f'public_keys = ["{pub_b64}"]\n',
            encoding="utf-8",
        )
        publish_manifest(published_at=recent, version="0.0.9")
        res_down = run_update("--apply", "--json")
        assert res_down.returncode == 1
        assert "refusing downgrade or replay" in json.loads(res_down.stdout)["reason"]

        # 7. HTTP 404 on release.json skips cleanly with exit 0.
        routes.clear()
        res_404 = run_update("--json")
        assert res_404.returncode == 0, res_404.stderr
        body_404 = json.loads(res_404.stdout)
        assert body_404["outcome"] == "skipped"
        assert "no published stable release yet" in body_404["reason"]

        # 8. --dry-run and --apply together fail fast.
        res_conflict = run_update("--dry-run", "--apply")
        assert res_conflict.returncode != 0
    finally:
        server.shutdown()


def test_doctor_stray_uv_tool_warning_and_install_systemd_guard_conformance(tmp_path: Path) -> None:
    home = tmp_path / "home2"
    (home / ".local/share/uv/tools/cobox/bin").mkdir(parents=True)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    bad_systemctl = bin_dir / "systemctl"
    bad_systemctl.write_text("#!/bin/sh\necho 'Failed to connect to bus' >&2\nexit 1\n")
    bad_systemctl.chmod(0o755)
    env = _base_env(home, extra_path=bin_dir)

    cfg = tmp_path / "config.toml"
    cfg.write_text(f'state_dir = {json.dumps(str(tmp_path / "state"))}\ndaemon_id = "c123"\n')
    env["COBOX_CONFIG"] = str(cfg)

    doc = subprocess.run(
        ["cobox", "doctor", "--config", str(cfg), "--json"],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    report = json.loads(doc.stdout)
    by_name = {item["name"]: item for item in report["checks"]}
    assert by_name["install"]["status"] == "warn"
    assert "uv tool uninstall cobox" in by_name["install"]["next"]

    inst = subprocess.run(
        ["cobox", "install"],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert inst.returncode == 1
    assert "systemd --user is unavailable" in inst.stderr
    assert "next:" in inst.stderr
    assert not (home / ".config/systemd/user").exists()
