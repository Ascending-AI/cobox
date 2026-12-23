"""Black-box harness. Run with --confcutdir to exclude unit-test Python fakes."""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing, contextmanager, suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import pytest
from jsonschema import Draft202012Validator

from .sharding import HERE, assign, conformance_files, parse
from .shims import FORBIDDEN, KUBECTL, PGREP, SYSTEMCTL, SYSTEMD_RUN

ROOT = Path(__file__).resolve().parents[2]
OPENAPI = json.loads((ROOT / "openapi.json").read_text())
_MIGRATION_SEED_TABLES = frozenset(
    {
        "attempt_detail_epoch",
        "attempt_recording_epoch",
        "decision_recording_state",
        "schema_compatibility",
        "sqlite_sequence",
    }
)


def _refresh_seed_timestamps(path: Path) -> None:
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA synchronous = OFF")
        with connection:
            connection.execute(
                "UPDATE attempt_detail_epoch "
                "SET installed_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
            )
            connection.execute(
                "UPDATE attempt_recording_epoch "
                "SET installed_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
            )
            connection.execute(
                "UPDATE decision_recording_state "
                "SET started_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now') WHERE id = 1"
            )


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--conformance-shard",
        metavar="K/N",
        help="run only shard K of N; CI runs each shard on its own runner",
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    value = config.getoption("--conformance-shard")
    if not value:
        return
    try:
        index, count = parse(value)
    except ValueError as error:
        raise pytest.UsageError(f"--conformance-shard: {error}") from None
    shards = assign(conformance_files(), count)
    selected, deselected = [], []
    for item in items:
        name = item.path.resolve().relative_to(HERE).as_posix()
        (selected if shards[name] == index else deselected).append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
    items[:] = selected


class Infrastructure(BaseHTTPRequestHandler):
    """Local proxy catches even hardcoded ingress URLs; it never forwards."""

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/metrics":
            body = b"memory_resident_bytes 100\nmemory_allocated_bytes 80\n"
            content_type = "text/plain"
        elif path == "/api/health" and self.headers.get("Host") == "app-cf-probe.figs.test":
            body = b"{}"
            content_type = "application/json"
        elif (
            path.startswith("/collections/")
            and path.removeprefix("/collections/") in self.server.collections
        ):
            name = path.removeprefix("/collections/")
            body = json.dumps({"result": self.server.collections[name], "status": "ok"}).encode()
            content_type = "application/json"
        elif self.server.allow_qdrant and path == "/collections":
            body = json.dumps(
                {
                    "result": {"collections": [{"name": name} for name in self.server.collections]},
                    "status": "ok",
                }
            ).encode()
            content_type = "application/json"
        elif self.server.allow_qdrant and path in {"/healthz", "/aliases"}:
            body = b'{"result": {"aliases": []}, "status": "ok"}'
            content_type = "application/json"
        else:
            self.send_error(502, f"unexpected infrastructure HTTP request: {self.path}")
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if path == "/api/health":
            self.send_header("x-app-build-identity", f"control-plane:{'1' * 40}:{'a' * 64}")
        self.end_headers()
        self.wfile.write(body)

    def do_PATCH(self):
        name = urlsplit(self.path).path.removeprefix("/collections/")
        assert name in self.server.collections
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.collections[name].update(body)
        self._ok()

    def do_DELETE(self):
        name = urlsplit(self.path).path.removeprefix("/collections/")
        assert name in self.server.collections
        del self.server.collections[name]
        self._ok()

    def _ok(self):
        body = b'{"result": true, "status": "ok"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


class CoboxProcess:
    def __init__(
        self,
        root: Path,
        proxy_url: str,
        *,
        fork_tool: str | None = "forktool",
        forks_dir: Path | None = None,
        template_repo: tuple[Path, str] | None = None,
        template_recipe_repo: Path | None = None,
        template_db: Path | None = None,
    ):
        self.root = root
        self._template_recipe_repo = template_recipe_repo
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        if template_repo is not None:
            template_dir, self.revision = template_repo
            for name in ("cobox.yaml", "adapter.py"):
                shutil.copy2(template_dir / name, root / name)
            shutil.copytree(template_dir / ".git", root / ".git")
        else:
            for name in ("cobox.yaml", "adapter.py"):
                shutil.copy2(ROOT / "tests/fixtures/fakeapp" / name, root / name)

            def git(*args):
                return subprocess.run(
                    [
                        "git",
                        "-C",
                        str(root),
                        "-c",
                        "core.hooksPath=/dev/null",
                        "-c",
                        "user.name=Conformance",
                        "-c",
                        "user.email=conformance@example.invalid",
                        *args,
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            git("init", "-q")
            git("add", "cobox.yaml", "adapter.py")
            git("commit", "-qm", "Fake app contract")
            self.revision = git("rev-parse", "HEAD")
            # cobox reads the app repository at origin/main, as a fork tool's fetch leaves it.
            git("update-ref", "refs/remotes/origin/main", self.revision)
        self.overrides = root / "answers.json"
        self.overrides.write_text(
            json.dumps(
                {
                    "ready": {
                        "json": {
                            "schema": 1,
                            "state": "starting",
                            "revision": None,
                            "configuration_default": True,
                        }
                    }
                }
            )
        )
        self.state = root / "home/.local/state/cobox"
        if template_db is not None:
            self.state.mkdir(parents=True, exist_ok=True)
            target_db = self.state / "cobox.db"
            shutil.copyfile(template_db, target_db)
            _refresh_seed_timestamps(target_db)
        self.config = root / "config.toml"
        fork_lines = ""
        if fork_tool is not None:
            fork_lines += f"fork_tool = {json.dumps(fork_tool)}\n"
        if forks_dir is not None:
            fork_lines += f"forks_dir = {json.dumps(str(forks_dir))}\n"
        self.config.write_text(
            "kubernetes = true\n"
            f"repository = {json.dumps(str(root))}\n"
            f"state_dir = {json.dumps(str(self.state))}\n"
            f"{fork_lines}"
            f'bind = "127.0.0.1:{port}"\n'
            f"secrets_source = {json.dumps(str(root / 'secrets.env'))}\n"
            "pressure_relief = false\nauto_update = false\n"
            '[infra]\npostgres_namespace = "test-infra"\n'
            'postgres_target = "deployment/postgres"\npostgres_user = "test"\n'
            f"qdrant_http_url = {json.dumps(proxy_url)}\n"
            'qdrant_url = "http://shared-qdrant:6333"\n'
            'qdrant_namespace = "test-infra"\nqdrant_pod_label = "app=qdrant"\n'
            'qdrant_container = "qdrant"\n'
            "[classes.ingest]\nenabled = false\n"
            "[ceilings]\nload1_max = 1000000\nmem_available_min_gib = 0\n"
        )
        bin_dir = root / "bin"
        bin_dir.mkdir()
        (root / "secrets.env").write_text("test secret")
        self.units = root / "units"
        self.units.mkdir()
        shims = {
            "kubectl": KUBECTL,
            "systemctl": SYSTEMCTL,
            "systemd-run": SYSTEMD_RUN,
            "pgrep": PGREP,
            **dict.fromkeys(("just", "tilt", "helm", "direnv", "buck2"), FORBIDDEN),
        }
        if fork_tool == "forktool":
            shims["forktool"] = """#!/usr/bin/env python3
import json, os, pathlib, shutil, signal, subprocess, sys
root = pathlib.Path(os.environ['CONFORMANCE_UNITS']).parent
if sys.argv[1] == 'help':
    print('fork --stamp TEXT; ls --json' if (root / 'stamped-tool').exists() else 'fork; ls')
    sys.exit(0)
args = sys.argv[1:]
if args[0] == 'fork':
    if args[1:2] == ['--stamp']:
        if len(args) != 5 or any(a.startswith('--') for a in args[3:]):
            sys.exit(2)
    elif len(args) != 3 or any(a.startswith('--') for a in args[1:]):
        sys.exit(2)
if args[0] == 'rm' and (len(args) != 3 or any(a.startswith('--') for a in args[1:])):
    sys.exit(2)
if args[0] in ('fork', 'rm', 'ls') and args[-2 if args[0] != 'ls' else -1] != 'fakeapp':
    sys.exit(1)
if sys.argv[1] == 'ls':
    if len(args) != 3 or args[1] != '--json':
        sys.exit(2)
    rows = []
    for checkout in (root / 'forks').glob('*'):
        marker = checkout / '.git' / 'cobox-owner.json'
        repo = (checkout / '.git' / 'fake-repo').read_text()
        if repo != args[2]:
            continue
        rows.append(dict(repo=repo, name=checkout.name, path=str(checkout), kind='worktree',
                         stamp=marker.read_text() if marker.exists() else None, error=None))
    print(json.dumps(dict(forks=rows)))
    sys.exit(0)
checkout = root / 'forks' / sys.argv[-1]
if sys.argv[1] == 'fork':
    if '--stamp' in sys.argv and not (root / 'stamped-tool').exists():
        print('unknown option --stamp', file=sys.stderr)
        sys.exit(2)
    checkout.parent.mkdir(exist_ok=True)
    subprocess.run(['git', 'clone', '--quiet', str(root), str(checkout)], check=True)
    (checkout / '.git' / 'fake-repo').write_text(args[-2])
    if '--stamp' in sys.argv:
        (checkout / '.git' / 'cobox-owner.json').write_text(sys.argv[sys.argv.index('--stamp') + 1])
    print('lost-path' if (root / 'lose-fork-path').exists() else checkout, flush=True)
    # Crash injection: the daemon dies after the fork exists and before it reads the path.
    if (root / 'kill-daemon-after-fork').exists():
        os.kill(os.getppid(), signal.SIGKILL)
elif sys.argv[1] == 'rm':
    shutil.rmtree(checkout)
"""
        for name, source in shims.items():
            path = bin_dir / name
            path.write_text(source)
            path.chmod(0o755)
        # Discard inherited cobox, proxy and socket-activation settings.
        self.env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith(("COBOX_", "LISTEN_"))
            and key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
            and key not in {"NOTIFY_SOCKET", "DBUS_SESSION_BUS_ADDRESS"}
        }
        self.env.update(
            HOME=str(root / "home"),
            XDG_STATE_HOME=str(root / "xdg-state"),
            XDG_CONFIG_HOME=str(root / "xdg-config"),
            XDG_RUNTIME_DIR=str(root / "runtime"),
            COBOX_CONFIG=str(self.config),
            COBOX_URL=self.url,
            COBOX_OWNER="conformance",
            FAKEAPP_OVERRIDES=str(self.overrides),
            FAKEAPP_LOG=str(root / "adapter-calls.jsonl"),
            CONFORMANCE_UNITS=str(self.units),
            CONFORMANCE_KUBECONFIG=str(self.state / "kubeconfig"),
            CONFORMANCE_DISCOVERY=str(root / "discover-registered"),
            PATH=f"{bin_dir}:{Path(sys.executable).parent}:{os.environ['PATH']}",
            HTTP_PROXY=proxy_url,
            HTTPS_PROXY=proxy_url,
            ALL_PROXY=proxy_url,
            NO_PROXY=f"127.0.0.1:{port}",
        )
        self.log_path = root / "daemon.log"
        self.process = None
        self.client = httpx.Client(base_url=self.url, timeout=3, trust_env=False)

    def start(self, *, ready=True, shared_cobox_url=None):
        admission_args = (
            ["--no-shared-admission"]
            if shared_cobox_url is None
            else ["--shared-cobox-url", shared_cobox_url]
        )
        with self.log_path.open("ab") as log:
            self.process = subprocess.Popen(
                [
                    sys.executable,
                    str(ROOT / "runbooks/isolated-serve.py"),
                    str(self.root),
                    *admission_args,
                ],
                env=self.env,
                cwd=self.root,
                stdout=log,
                stderr=log,
                start_new_session=True,
            )
        if ready:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                assert self.process.poll() is None, self.log_path.read_text()
                try:
                    if self.client.get("/api/version").status_code == 200:
                        return
                except httpx.TransportError:
                    pass
                time.sleep(0.025)
            pytest.fail(f"daemon not ready:\n{self.log_path.read_text()}")

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)

    def close(self):
        self.stop()
        # Also clean workers when a test fails before cancellation or completion.
        for path in self.units.glob("*.json"):
            pid = json.loads(path.read_text())["pid"]
            if pid:
                with suppress(ProcessLookupError):
                    os.killpg(pid, signal.SIGKILL)
        self.client.close()

    def cli(self, *args, code=0):
        result = subprocess.run(
            ["cobox", *args],
            env=self.env,
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert result.returncode == code, result.stdout + result.stderr
        return result

    def request(self, method, path, *, status=200, **kwargs):
        response = self.client.request(method, path, **kwargs)
        assert response.status_code == status, response.text + "\n" + self.log_path.read_text()
        # Resolve concrete resource paths against the checked-in OpenAPI document.
        route = next(
            route
            for route in OPENAPI["paths"]
            if re.fullmatch(re.sub(r"\{[^}]+\}", "[^/]+", route), path)
            and method.lower() in OPENAPI["paths"][route]
        )
        responses = OPENAPI["paths"][route][method.lower()]["responses"]
        if str(status) in responses:
            content_type, media = next(iter(responses[str(status)]["content"].items()))
            assert response.headers["content-type"].split(";")[0] == content_type
            value = response.json() if content_type == "application/json" else response.text
            schema = media["schema"] | {"components": OPENAPI["components"]}
            Draft202012Validator(schema).validate(value)
        else:
            # Domain errors are not described by the generic success schemas.
            assert "detail" in response.json()
        liveness = path.endswith("/heartbeat") or (
            method == "PUT" and re.fullmatch(r"/api/daemons/[^/]+/lease", path)
        )
        if (
            method not in {"GET", "HEAD", "OPTIONS"}
            and not path.endswith("/provider-check")
            and not liveness
        ):
            assert response.headers["Cobox-Attempt-Id"]
            receipt = response.headers["Cobox-Time-Receipt"]
            assert receipt.startswith("Time: cobox ") or receipt == (
                "Time: pending; attempt recording is queued"
            )
        return response

    def register(self):
        self.cli(
            "register",
            "--instance",
            "cf-probe",
            "--checkout",
            str(self.root),
            "--owner",
            "eval-contract",
            "--build-mode",
            "release",
        )
        return "cf-probe"

    def discover_registered(self):
        self.register()
        self.stop()
        (self.root / "discover-registered").touch()
        self.overrides.write_text(
            json.dumps(
                {
                    "ready": {
                        "json": {
                            "schema": 1,
                            "state": "ready",
                            "revision": "1" * 40,
                            "configuration_default": True,
                        }
                    }
                }
            )
        )
        self.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            deployment = self.request("GET", "/api/deployments/cf-probe").json()
            if deployment["revision"] == "1" * 40 and deployment["state"] == "ready":
                return
            time.sleep(0.05)
        pytest.fail(f"registered deployment not discovered: {deployment}")

    def recipe_source(self):
        source = self.root / "source"
        if self._template_recipe_repo is not None:
            shutil.copytree(self._template_recipe_repo, source)
            return source
        source.mkdir()
        for name in ("cobox.yaml", "adapter.py"):
            shutil.copy2(ROOT / "tests/fixtures/fakeapp" / name, source / name)
        for args in (("init", "-q"), ("add", "."), ("commit", "-qm", "Synthetic recipe")):
            subprocess.run(
                [
                    "git",
                    "-c",
                    "core.hooksPath=/dev/null",
                    "-c",
                    "user.name=Conformance",
                    "-c",
                    "user.email=conformance@example.invalid",
                    "-C",
                    str(source),
                    *args,
                ],
                env=self.env,
                check=True,
                capture_output=True,
                timeout=5,
            )
        return source

    def wait_job(self, job_id):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            job = self.request("GET", f"/api/jobs/{job_id}").json()
            if job["state"] in {"succeeded", "failed", "cancelled"}:
                return job
            time.sleep(0.05)
        pytest.fail(f"job did not finish: {job}\n{self.log_path.read_text()}")


def _init_template_repo(repo: Path, message: str) -> str:
    for name in ("cobox.yaml", "adapter.py"):
        shutil.copy2(ROOT / "tests/fixtures/fakeapp" / name, repo / name)
    env = {
        **os.environ,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
    }

    def git(*args: str) -> str:
        return subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "user.name=Conformance",
                "-c",
                "user.email=conformance@example.invalid",
                *args,
            ],
            check=True,
            capture_output=True,
            text=True,
            env=env,
        ).stdout.strip()

    git("init", "-q")
    git("add", "cobox.yaml", "adapter.py")
    git("commit", "-qm", message)
    revision = git("rev-parse", "HEAD")
    # cobox reads the app repository at origin/main, as a fork tool's fetch leaves it.
    git("update-ref", "refs/remotes/origin/main", revision)
    for sample in (repo / ".git" / "hooks").glob("*.sample"):
        sample.unlink()
    return revision


@pytest.fixture(scope="session")
def _template_repo(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, str]:
    """Initialize one committed fakeapp git repo per worker for fast copies."""
    repo = tmp_path_factory.mktemp("template-repo")
    return repo, _init_template_repo(repo, "Fake app contract")


@pytest.fixture(scope="session")
def _template_recipe_repo(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Initialize a distinct-SHA fakeapp git repo per worker for recipe_source() copies."""
    repo = tmp_path_factory.mktemp("template-recipe-repo")
    _init_template_repo(repo, "Synthetic recipe")
    return repo


@pytest.fixture(scope="session")
def _template_db(
    tmp_path_factory: pytest.TempPathFactory,
    _template_repo: tuple[Path, str],
) -> Path:
    """Start one isolated daemon per worker to produce a cleanly migrated black-box template DB."""
    root = tmp_path_factory.mktemp("template-db-daemon")
    server = ThreadingHTTPServer(("127.0.0.1", 0), Infrastructure)
    server.allow_qdrant = False
    server.collections = {}
    thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.05), daemon=True)
    thread.start()
    daemon = CoboxProcess(
        root,
        f"http://127.0.0.1:{server.server_port}",
        template_repo=_template_repo,
        template_db=None,
    )
    try:
        daemon.start(ready=True)
    finally:
        daemon.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)

    source_db = daemon.state / "cobox.db"
    with closing(sqlite3.connect(source_db)) as connection:
        connection.execute("PRAGMA foreign_keys = OFF")
        tables = [
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        ]
        with connection:
            for table in tables:
                if table not in _MIGRATION_SEED_TABLES:
                    connection.execute(f'DELETE FROM "{table}"')
            if "sqlite_sequence" in tables:
                connection.execute("UPDATE sqlite_sequence SET seq = 0")
            if "decision_recording_state" in tables:
                connection.execute(
                    "UPDATE decision_recording_state "
                    "SET started_event_id = 0, capped_through = NULL, capped_count = 0"
                )
        connection.execute("PRAGMA foreign_keys = ON")
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        busy, _log, _checkpointed = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        assert busy == 0
    template_path = tmp_path_factory.mktemp("template-db") / "cobox.db"
    shutil.copyfile(source_db, template_path)
    return template_path


@pytest.fixture
def daemon_factory(tmp_path, _template_repo, _template_recipe_repo, _template_db):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Infrastructure)
    server.allow_qdrant = False
    server.collections = {}
    thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.05), daemon=True)
    thread.start()

    @contextmanager
    def launch(
        *,
        ready=True,
        name=None,
        shared_cobox_url=None,
        allow_qdrant=False,
        daemon_id=None,
        fork_tool="forktool",
        forks_dir=None,
        legacy_fork_stamp_names=None,
        fresh_state=False,
    ):
        server.allow_qdrant = allow_qdrant
        root = tmp_path / name if name else tmp_path
        root.mkdir(exist_ok=True)
        daemon = CoboxProcess(
            root,
            f"http://127.0.0.1:{server.server_port}",
            fork_tool=fork_tool,
            forks_dir=forks_dir,
            template_repo=_template_repo,
            template_recipe_repo=_template_recipe_repo,
            template_db=None if fresh_state else _template_db,
        )
        if daemon_id is not None:
            daemon.config.write_text(f'daemon_id = "{daemon_id}"\n' + daemon.config.read_text())
        if legacy_fork_stamp_names is not None:
            daemon.config.write_text(
                f"legacy_fork_stamp_names = {json.dumps(list(legacy_fork_stamp_names))}\n"
                + daemon.config.read_text()
            )
        daemon.infrastructure = server
        try:
            daemon.start(ready=ready, shared_cobox_url=shared_cobox_url)
            yield daemon
        finally:
            daemon.close()

    try:
        yield launch
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.fixture
def cobox(daemon_factory):
    with daemon_factory() as daemon:
        yield daemon
