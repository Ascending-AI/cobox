"""Unit tests for additive schema 1 declarative cobox.yaml shorthand (ADR 0027 Section 4)."""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
from conftest import copy_template_db

from cobox.core import ownership, port_reservations, runtimes
from cobox.core.config import Ports, load_config, load_defaults
from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.core.ports import PortRefused
from cobox.hangar.app import (
    DECLARATIVE_CONTAINER_CAPABILITIES,
    DECLARATIVE_HOST_CAPABILITIES,
    Adapter,
    DeclarativeAdapter,
    read_manifest,
)
from cobox.hangar.app.declarative import (
    allocate_shorthand_ports,
    container_name_for,
    describe_and_reserve_ports,
    namespace_for,
)
from cobox.hangar.app.manage import app_add, app_verify
from cobox.hangar.app.manifest import AppContractError, _parse
from cobox.hangar.app.runtime import in_checkout


def _write_manifest(directory: Path, content: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "cobox.yaml").write_text(content, encoding="utf-8")
    return directory


def _make_config(tmp_path: Path, *, ports_block: str = "") -> tuple[Path, object, Ledger]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    cfg_path = tmp_path / "config.toml"
    state_dir = tmp_path / "state"
    cfg_path.write_text(
        f'daemon_id = "s123"\nstate_dir = "{state_dir}"\nkubernetes = false\n{ports_block}',
        encoding="utf-8",
    )
    cfg = load_config(cfg_path, create=False)
    state_dir.mkdir(parents=True, exist_ok=True)
    copy_template_db(cfg.database_path)
    ledger = Ledger(Database(cfg.database_path), config=cfg)
    return cfg_path, cfg, ledger


def test_ports_config_defaults_and_validation(tmp_path: Path):
    defaults = load_defaults()
    assert defaults.ports == Ports(shorthand_min=20000, shorthand_max=29999)

    _, cfg, _ = _make_config(
        tmp_path, ports_block="[ports]\nshorthand_min = 25000\nshorthand_max = 25050\n"
    )
    assert cfg.ports.shorthand_min == 25000
    assert cfg.ports.shorthand_max == 25050

    bad_range = tmp_path / "bad-range.toml"
    bad_range.write_text("[ports]\nshorthand_min = 26000\nshorthand_max = 25000\n")
    with pytest.raises(ValueError, match="shorthand_min.*<=.*shorthand_max"):
        load_config(bad_range, create=False)

    bad_low = tmp_path / "bad-low.toml"
    bad_low.write_text("[ports]\nshorthand_min = 80\n")
    with pytest.raises(ValueError, match="between 1024 and 65535"):
        load_config(bad_low, create=False)

    bad_key = tmp_path / "bad-key.toml"
    bad_key.write_text("[ports]\nunknown_key = 1\n")
    with pytest.raises(ValueError, match="not a valid \\[ports\\] setting"):
        load_config(bad_key, create=False)


def test_existing_external_adapter_manifest_unchanged():
    manifest = _parse(
        """
schema: 1
app: legacy-app
adapter: [python3, scripts/adapter.py]
"""
    )
    assert not manifest.is_declarative
    assert manifest.adapter == ("python3", "scripts/adapter.py")
    assert manifest.runtime == "kubernetes"
    assert "fixtures" in manifest.capabilities
    assert "pause" in manifest.capabilities


def test_declarative_container_manifest_valid_and_defaults():
    manifest = _parse(
        """
schema: 1
app: demo-ctr
runtime: container
volumes:
  db_data:
    mount: /var/lib/data
services:
  web:
    build:
      context: .
      dockerfile: Dockerfile.web
    command: ["python3", "server.py"]
    env:
      APP_MODE: "dev"
      LITERAL_NO_EXPAND: "${NOT_EXPANDED}"
    volumes: [db_data]
    tmpfs: ["/tmp"]
    ports:
      http: 8080
    depends_on: [db]
    ready:
      http: /healthz
      port: http
  db:
    image: busybox:1.36
    command: ["sh", "-c", "sleep 60"]
    tmpfs: ["/var/run"]
    ready:
      exec: ["true"]
"""
    )
    assert manifest.is_declarative
    assert manifest.runtime == "container"
    assert manifest.adapter == ()
    assert manifest.capabilities == DECLARATIVE_CONTAINER_CAPABILITIES
    assert "fixtures" not in manifest.capabilities
    assert [s.name for s in manifest.ordered_services()] == ["db", "web"]
    assert manifest.all_port_names() == ("http",)
    assert dict(manifest.services[0].env)["LITERAL_NO_EXPAND"] == "${NOT_EXPANDED}"
    assert manifest.configuration_fingerprint().startswith("sha256:")


def test_declarative_host_manifest_valid_and_defaults():
    manifest = _parse(
        """
schema: 1
app: demo-host
runtime: host
volumes:
  state: {}
processes:
  api:
    command: ["python3", "api.py"]
    cwd: app
    env:
      GREETING: "hello"
    ports: [http, admin]
    volumes: [state]
    depends_on: [worker]
    ready:
      tcp: true
      port: http
  worker:
    command: ["python3", "worker.py"]
    ready:
      exec: ["python3", "-c", "import sys; sys.exit(0)"]
"""
    )
    assert manifest.is_declarative
    assert manifest.runtime == "host"
    assert manifest.adapter == ()
    assert manifest.capabilities == DECLARATIVE_HOST_CAPABILITIES
    assert "fixtures" not in manifest.capabilities
    assert "pause" not in manifest.capabilities
    assert [p.name for p in manifest.ordered_processes()] == ["worker", "api"]
    assert manifest.all_port_names() == ("http", "admin")


@pytest.mark.parametrize(
    ("yaml_text", "pattern"),
    [
        # Neither adapter nor services/processes
        ("schema: 1\napp: bad\nruntime: host\n", "must declare 'adapter', 'services'.*next:"),
        # Both adapter and services
        (
            "schema: 1\napp: bad\nruntime: container\nadapter: [a]\n"
            "services:\n  web:\n    image: alpine\n",
            "cannot declare both 'adapter'.*next:",
        ),
        # Both services and processes
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "services:\n  web:\n    image: alpine\n"
            "processes:\n  p:\n    command: ['true']\n",
            "cannot declare both 'services' and 'processes'.*next:",
        ),
        # Volumes with external adapter
        (
            "schema: 1\napp: bad\nadapter: [a]\nvolumes:\n  data:\n    mount: /data\n",
            "cannot declare top-level 'volumes' alongside 'adapter'.*next:",
        ),
        # services with runtime != container
        (
            "schema: 1\napp: bad\nruntime: host\nservices:\n  web:\n    image: alpine\n",
            "requires runtime: container.*next:",
        ),
        (
            "schema: 1\napp: bad\nservices:\n  web:\n    image: alpine\n",
            "requires runtime: container.*next:",
        ),
        # processes with runtime != host
        (
            "schema: 1\napp: bad\nruntime: container\nprocesses:\n  web:\n    command: ['true']\n",
            "requires runtime: host.*next:",
        ),
        # fixtures capability refused on declarative shorthand
        (
            "schema: 1\napp: bad\nruntime: container\ncapabilities: [fixtures]\n"
            "services:\n  web:\n    image: alpine\n",
            "cannot declare 'fixtures' capability.*ADR 0027.*next:",
        ),
        (
            "schema: 1\napp: bad\nruntime: host\ncapabilities: [discover, fixtures]\n"
            "processes:\n  web:\n    command: ['true']\n",
            "cannot declare 'fixtures' capability.*next:",
        ),
        # Unsupported external-only capability on declarative shorthand
        (
            "schema: 1\napp: bad\nruntime: host\ncapabilities: [retarget]\n"
            "processes:\n  web:\n    command: ['true']\n",
            "not supported by declarative shorthand.*next:",
        ),
        # depends_on unknown service
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "services:\n  web:\n    image: alpine\n    depends_on: [ghost]\n",
            "depends_on unknown entry 'ghost'.*next:",
        ),
        # depends_on self cycle
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "services:\n  web:\n    image: alpine\n    depends_on: [web]\n",
            "cannot depend on itself.*next:",
        ),
        # depends_on 2-node cycle
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "services:\n"
            "  a:\n    image: alpine\n    depends_on: [b]\n"
            "  b:\n    image: alpine\n    depends_on: [a]\n",
            "depends_on contains a cycle: a -> b -> a.*next:",
        ),
        # depends_on 3-node cycle on host processes
        (
            "schema: 1\napp: bad\nruntime: host\n"
            "processes:\n"
            "  a:\n    command: ['true']\n    depends_on: [b]\n"
            "  b:\n    command: ['true']\n    depends_on: [c]\n"
            "  c:\n    command: ['true']\n    depends_on: [a]\n",
            "depends_on contains a cycle: a -> b -> c -> a.*next:",
        ),
        # undeclared volume reference
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "services:\n  web:\n    image: alpine\n    volumes: [missing]\n",
            "references undeclared volume 'missing'.*next:",
        ),
        # relative container mount path
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "volumes:\n  data:\n    mount: relative/path\n"
            "services:\n  web:\n    image: alpine\n    volumes: [data]\n",
            "must be an absolute container mount path.*next:",
        ),
        # unsafe .. container mount path
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "volumes:\n  data:\n    mount: /var/../etc\n"
            "services:\n  web:\n    image: alpine\n    volumes: [data]\n",
            "must not contain '\\.\\.' path segments.*next:",
        ),
        # root mount path
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "volumes:\n  data:\n    mount: /\n"
            "services:\n  web:\n    image: alpine\n    volumes: [data]\n",
            "cannot mount over root.*next:",
        ),
        # non-string env value
        (
            "schema: 1\napp: bad\nruntime: host\n"
            "processes:\n  web:\n    command: ['true']\n    env:\n      PORT: 8080\n",
            "must be a string.*next:",
        ),
        # ready probe referencing undeclared port
        (
            "schema: 1\napp: bad\nruntime: host\n"
            "processes:\n  web:\n    command: ['true']\n"
            "    ready:\n      http: /ok\n      port: web\n",
            "references undeclared port 'web'.*next:",
        ),
        # both image and build on service
        (
            "schema: 1\napp: bad\nruntime: container\n"
            "services:\n  web:\n    image: alpine\n    build: .\n",
            "must specify exactly one of 'image' or 'build'.*next:",
        ),
        # dash-prefixed Docker image rejected (option injection guard)
        (
            "schema: 1\napp: bad\nruntime: container\nservices:\n  web:\n    image: --privileged\n",
            "not starting with '-'.*next:",
        ),
        (
            "schema: 1\napp: bad\nruntime: container\nservices:\n  web:\n    image: -v\n",
            "not starting with '-'.*next:",
        ),
        # HTTP readiness path with whitespace or control characters rejected
        (
            "schema: 1\napp: bad\nruntime: host\n"
            "processes:\n  web:\n    command: ['true']\n    ports: [web]\n"
            '    ready:\n      http: "/healthz HTTP/1.1"\n      port: web\n',
            "without whitespace or control characters.*next:",
        ),
        (
            "schema: 1\napp: bad\nruntime: host\n"
            "processes:\n  web:\n    command: ['true']\n    ports: [web]\n"
            '    ready:\n      http: "/ok\\r\\nX-Test: 1"\n      port: web\n',
            "without whitespace or control characters.*next:",
        ),
        (
            "schema: 1\napp: bad\nruntime: host\n"
            "processes:\n  web:\n    command: ['true']\n    ports: [web]\n"
            '    ready:\n      http: "/ok\\x7f"\n      port: web\n',
            "without whitespace or control characters.*next:",
        ),
    ],
)
def test_declarative_manifest_refusals(yaml_text: str, pattern: str):
    with pytest.raises(AppContractError, match=pattern):
        _parse(yaml_text)


def test_configuration_fingerprint_is_deterministic_and_sensitive():
    base = """
schema: 1
app: fp-app
runtime: host
volumes:
  data: {}
processes:
  web:
    command: ["python3", "server.py"]
    ports: [http]
    volumes: [data]
"""
    m1 = _parse(base)
    m2 = _parse(base)
    m3 = _parse(base.replace("server.py", "server2.py"))
    assert m1.configuration_fingerprint() == m2.configuration_fingerprint()
    assert m1.configuration_fingerprint() != m3.configuration_fingerprint()


def test_allocate_shorthand_ports_deterministic_and_avoids_collisions():
    p1 = allocate_shorthand_ports("inst1", ("http", "admin"), port_min=21000, port_max=21010)
    p2 = allocate_shorthand_ports("inst1", ("http", "admin"), port_min=21000, port_max=21010)
    assert p1 == p2
    assert p1["http"] != p1["admin"]
    assert all(21000 <= v <= 21010 for v in p1.values())

    # Occupying the first candidate advances deterministically.
    p3 = allocate_shorthand_ports(
        "inst1", ("http", "admin"), port_min=21000, port_max=21010, occupied={p1["http"]}
    )
    assert p3["http"] != p1["http"]
    assert p3["http"] != p3["admin"]
    assert all(21000 <= v <= 21010 for v in p3.values())

    # Exhausting the range fails fast with next hint.
    with pytest.raises(AppContractError, match="no free loopback port.*next:"):
        allocate_shorthand_ports(
            "inst1",
            ("http",),
            port_min=21000,
            port_max=21001,
            occupied={21000, 21001},
        )


def test_describe_and_reserve_ports_retries_on_adr0019_collision(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    _, cfg, ledger = _make_config(
        tmp_path,
        ports_block="[ports]\nshorthand_min = 24000\nshorthand_max = 24005\n",
    )
    repo = _write_manifest(
        tmp_path / "repo",
        """
schema: 1
app: retry-app
runtime: host
processes:
  web:
    command: ["python3", "-c", "pass"]
    ports: [http]
""",
    )
    adapter = in_checkout(repo, cfg)
    assert isinstance(adapter, DeclarativeAdapter)

    # Compute the exact initial candidate for instance `s123-a`, then pre-reserve it on the
    # ADR 0019 authority as another daemon so the local ledger does not know about it!
    first_candidate = allocate_shorthand_ports("s123-a", ("http",), port_min=24000, port_max=24005)[
        "http"
    ]
    foreign_id = port_reservations.reservation_id("other", "uid-foreign")
    port_reservations.decide(
        ledger.database,
        foreign_id,
        {
            "daemon_id": "other",
            "deployment_uid": "uid-foreign",
            "instance": "other-a",
            "ports": {"http": first_candidate},
        },
    )

    # Create starting deployment row for s123-a.
    ledger.create_cobox_deployment(
        "s123-a",
        str(repo),
        "tester",
        revision="abc123",
        unit_name="cobox-s123-supervisor-s123-a",
        app="retry-app",
        app_contract=1,
        runtime="host",
    )

    # Force describe's initial ledger scan not to see the foreign reservation (simulating a
    # cross-daemon race on the shared authority), so the ADR 0019 retry loop handles PortRefused!
    original_context = adapter._ledger_context

    def blind_context(inst: str):
        existing, _occupied, row = original_context(inst)
        return existing, set(), row

    monkeypatch.setattr(adapter, "_ledger_context", blind_context)

    desc = describe_and_reserve_ports(adapter, ledger, cfg, "s123-a", check_deployments=True)
    assert desc.ports["http"] != first_candidate
    assert 24000 <= desc.ports["http"] <= 24005
    assert desc.base_url == f"http://127.0.0.1:{desc.ports['http']}"
    assert desc.ingress_url == f"http://127.0.0.1:{desc.ports['http']}"
    assert "localhost" not in desc.base_url
    assert desc.configuration_default is True
    assert desc.configuration_fingerprint == adapter.manifest.configuration_fingerprint()

    # Subsequent describe (e.g. during provision/recovery) returns the exact recorded port!
    monkeypatch.setattr(adapter, "_ledger_context", original_context)
    desc_again = adapter.describe("s123-a")
    assert desc_again.ports == desc.ports

    # Exhausting all ports in the range raises PortRefused cleanly.
    for port in range(24000, 24006):
        if port in {first_candidate, desc.ports["http"]}:
            continue
        fid = port_reservations.reservation_id("other", f"uid-{port}")
        port_reservations.decide(
            ledger.database,
            fid,
            {
                "daemon_id": "other",
                "deployment_uid": f"uid-{port}",
                "instance": f"other-{port}",
                "ports": {"http": port},
            },
        )
    ledger.create_cobox_deployment(
        "s123-b",
        str(repo),
        "tester",
        revision="abc123",
        unit_name="cobox-s123-supervisor-s123-b",
        app="retry-app",
        app_contract=1,
        runtime="host",
    )
    monkeypatch.setattr(adapter, "_ledger_context", blind_context)
    with pytest.raises(PortRefused):
        describe_and_reserve_ports(adapter, ledger, cfg, "s123-b", check_deployments=True)


def test_host_runner_env_probes_clean_sigterm_and_crash_exit(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    _, cfg, ledger = _make_config(tmp_path)
    vol_dir = tmp_path / "vol-data"
    vol_dir.mkdir()
    marker_file = vol_dir / "env.json"

    repo = _write_manifest(
        tmp_path / "hostapp",
        """
schema: 1
app: hostdemo
runtime: host
volumes:
  data: {}
processes:
  web:
    command: ["python3", "server.py"]
    env:
      CUSTOM_LITERAL: "${SHOULD_NOT_EXPAND}"
    ports: [http]
    volumes: [data]
    ready:
      http: /healthz
      port: http
""",
    )
    (repo / "server.py").write_text(
        """
import json, os, signal, sys
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

port = int(os.environ["COBOX_PORT_HTTP"])
data_dir = Path(os.environ["COBOX_VOLUME_DATA"])
(data_dir / "env.json").write_text(json.dumps({
    "instance": os.environ["COBOX_INSTANCE"],
    "app": os.environ["COBOX_APP"],
    "port": port,
    "volume": str(data_dir),
    "checkout": os.environ["COBOX_CHECKOUT"],
    "literal": os.environ["CUSTOM_LITERAL"],
}))

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            self.send_response(404)
            self.end_headers()
    def log_message(self, *args):
        pass

server = HTTPServer(("127.0.0.1", port), Handler)
def stop(*_):
    sys.exit(0)
signal.signal(signal.SIGTERM, stop)
server.serve_forever()
""",
        encoding="utf-8",
    )

    adapter = in_checkout(repo, cfg)
    assert isinstance(adapter, DeclarativeAdapter)
    desc = adapter.describe("s123-h1")
    assert desc.base_url == f"http://127.0.0.1:{desc.ports['http']}"
    assert desc.volumes == {"data": {}}
    assert desc.configuration_default is True

    # Before starting, HTTP probe reports starting.
    before = adapter.ready("s123-h1")
    assert before.state == "starting"
    assert before.configuration_default is True
    assert before.configuration_fingerprint == adapter.manifest.configuration_fingerprint()

    # Launch the built-in host runner directly as a subprocess.
    env = os.environ.copy()
    env.update(
        {
            "COBOX_INSTANCE": "s123-h1",
            "COBOX_PORTS_JSON": json.dumps(desc.ports),
            "COBOX_PORT_HTTP": str(desc.ports["http"]),
            "COBOX_VOLUME_DATA": str(vol_dir),
        }
    )
    proc = subprocess.Popen(
        adapter.start_argv("s123-h1"),
        cwd=repo,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 10
        ready = adapter.ready("s123-h1")
        while ready.state != "ready" and time.monotonic() < deadline:
            time.sleep(0.1)
            ready = adapter.ready("s123-h1")
        assert ready.state == "ready", f"not ready: {ready}"
        assert marker_file.is_file()
        recorded = json.loads(marker_file.read_text(encoding="utf-8"))
        assert recorded["instance"] == "s123-h1"
        assert recorded["app"] == "hostdemo"
        assert recorded["port"] == desc.ports["http"]
        assert recorded["volume"] == str(vol_dir)
        assert recorded["checkout"] == str(repo.resolve())
        assert recorded["literal"] == "${SHOULD_NOT_EXPAND}"

        # recover_check returns allowed=True cleanly.
        rec = adapter.recover_check("s123-h1")
        assert rec.allowed is True
        assert rec.evidence["runtime"] == "host"

        # Forward SIGTERM cleanly -> exits 0!
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=10)
        assert rc == 0, f"stderr: {proc.stderr.read().decode()}"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    # Unexpected child crash causes host runner to exit non-zero!
    crash_repo = _write_manifest(
        tmp_path / "crashapp",
        """
schema: 1
app: crashdemo
runtime: host
processes:
  crasher:
    command: ["python3", "-c", "import sys; sys.exit(7)"]
""",
    )
    crash_adapter = in_checkout(crash_repo, cfg)
    crash_res = subprocess.run(
        crash_adapter.start_argv("s123-c1"),
        cwd=crash_repo,
        env=os.environ | {"COBOX_PORTS_JSON": "{}"},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert crash_res.returncode == 7
    assert "exited unexpectedly" in crash_res.stderr


def test_container_declarative_adapter_start_ready_stop_and_recover(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    _, cfg, ledger = _make_config(tmp_path)
    repo = _write_manifest(
        tmp_path / "ctrapp",
        """
schema: 1
app: ctrdemo
runtime: container
volumes:
  dbdata:
    mount: /var/lib/data
services:
  web:
    build: .
    command: ["web", "--serve"]
    env:
      MODE: "test"
    volumes: [dbdata]
    tmpfs: ["/tmp"]
    ports:
      http: 8080
    depends_on: [db]
    ready:
      http: /health
      port: http
  db:
    image: fake-db:1
    tmpfs: ["/var/run"]
    ready:
      exec: ["pg_isready"]
""",
    )
    (repo / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")

    # Spin up a tiny local HTTP server to answer the HTTP readiness probe!
    class OkHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args):
            pass

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    probe_port = sock.getsockname()[1]
    sock.close()

    # Pin [ports] range to probe_port so describe deterministically selects it.
    _, cfg, ledger = _make_config(
        tmp_path / "pinned",
        ports_block=f"[ports]\nshorthand_min = {probe_port}\nshorthand_max = {probe_port}\n",
    )
    adapter = in_checkout(repo, cfg)
    assert isinstance(adapter, DeclarativeAdapter)
    desc = adapter.describe("s123-c1")
    ns = namespace_for("ctrdemo", "s123-c1")
    assert desc.namespace == ns
    assert desc.ports == {"http": probe_port}
    assert desc.base_url == f"http://127.0.0.1:{probe_port}"
    assert desc.volumes == {"dbdata": {"mount": "/var/lib/data"}}

    ledger.create_cobox_deployment(
        "s123-c1",
        str(repo),
        "tester",
        revision="deadbeef",
        unit_name="cobox-s123-supervisor-s123-c1",
        description=desc,
        app="ctrdemo",
        app_contract=1,
        runtime="container",
    )
    row = ledger.get_deployment("s123-c1")
    daemon = cfg.require_daemon_id()
    labels = ownership.docker_labels(daemon, row.uid)

    # Install a stateful fake docker script on PATH for start-container subprocess AND shell.run!
    docker_state = tmp_path / "docker-state.json"
    docker_log = tmp_path / "docker-log.jsonl"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_docker = bin_dir / "docker"
    fake_docker.write_text(
        f"""#!{sys.executable}
import json, os, sys
from pathlib import Path

state_path = Path({str(docker_state)!r})
log_path = Path({str(docker_log)!r})
args = sys.argv[1:]
with log_path.open("a") as f:
    f.write(json.dumps(args) + "\\n")
if state_path.exists():
    data = json.loads(state_path.read_text())
else:
    data = {{"containers": {{}}, "images": {{"fake-db:1": {{"Config": {{"Volumes": {{}}}}}}}}}}
def save():
    state_path.write_text(json.dumps(data))

if args[:1] == ["build"]:
    tag = args[args.index("-t") + 1]
    data["images"][tag] = {{"Config": {{"Volumes": {{}}}}}}
    save()
    sys.exit(0)
if args[:2] == ["image", "inspect"]:
    img = args[2]
    if img not in data["images"]:
        print(f"Error: No such image: {{img}}", file=sys.stderr)
        sys.exit(1)
    print(json.dumps([data["images"][img]]))
    sys.exit(0)
if args[:1] == ["run"]:
    name = args[args.index("--name") + 1]
    net = args[args.index("--network") + 1]
    run_labels = {{}}
    ports = {{}}
    mounts = []
    tmpfs = {{}}
    i = 1
    while i < len(args):
        if args[i] == "--label":
            k, v = args[i + 1].split("=", 1)
            run_labels[k] = v
            i += 2
        elif args[i] == "-p":
            ip, hp, cp = args[i + 1].split(":")
            ports[f"{{cp}}/tcp"] = [{{"HostIp": ip, "HostPort": hp}}]
            i += 2
        elif args[i] == "-v":
            src, dst = args[i + 1].split(":", 1)
            mounts.append({{"Type": "bind", "Source": src, "Destination": dst}})
            i += 2
        elif args[i] == "--tmpfs":
            tmpfs[args[i + 1]] = ""
            i += 2
        else:
            i += 1
    cid = f"cid-{{name}}"
    data["containers"][cid] = {{
        "Id": cid,
        "Name": f"/{{name}}",
        "Config": {{"Image": "img", "Labels": run_labels, "Volumes": {{}}}},
        "HostConfig": {{"RestartPolicy": {{"Name": "no"}}, "PortBindings": ports, "Tmpfs": tmpfs}},
        "NetworkSettings": {{"Networks": {{net: {{"Aliases": []}}}}, "Ports": ports}},
        "Mounts": mounts,
        "State": {{"Running": True, "ExitCode": 0, "OOMKilled": False, "Pid": 4242}},
    }}
    save()
    print(cid)
    sys.exit(0)
if args[:1] == ["inspect"]:
    ref = args[-1]
    for cid, info in data["containers"].items():
        if cid == ref or info["Name"].lstrip("/") == ref:
            print(json.dumps([info]))
            sys.exit(0)
    print(f"Error: No such container: {{ref}}", file=sys.stderr)
    sys.exit(1)
if args[:2] == ["network", "inspect"]:
    print(json.dumps([{{"Name": args[2], "Labels": {json.dumps(labels)}, "Containers": {{}}}}]))
    sys.exit(0)
if args[:1] == ["ps"]:
    for cid in data["containers"]:
        print(cid)
    sys.exit(0)
if args[:1] == ["exec"]:
    sys.exit(0)
if args[:1] == ["stop"]:
    ref = args[-1]
    for cid, info in data["containers"].items():
        if cid == ref or info["Name"].lstrip("/") == ref:
            info["State"]["Running"] = False
            save()
            sys.exit(0)
    sys.exit(0)
if args[:1] == ["rm"]:
    ref = args[-1]
    for cid in list(data["containers"]):
        if cid == ref or data["containers"][cid]["Name"].lstrip("/") == ref:
            del data["containers"][cid]
            save()
            sys.exit(0)
    sys.exit(0)
print(f"unexpected docker args: {{args}}", file=sys.stderr)
sys.exit(99)
""",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ.get('PATH', '')}")

    vol_host_dir = tmp_path / "vol-dbdata"
    vol_host_dir.mkdir()
    start_env = os.environ.copy() | runtimes.CONTAINER.start_environment(cfg, row)
    start_env["COBOX_VOLUME_DBDATA"] = str(vol_host_dir)

    res = subprocess.run(
        adapter.start_argv("s123-c1"),
        cwd=repo,
        env=start_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res.returncode == 0, res.stderr

    calls = [json.loads(line) for line in docker_log.read_text().splitlines()]
    # Verify build ran, then db started BEFORE web (topological depends_on order!).
    build_calls = [c for c in calls if c[:1] == ["build"]]
    run_calls = [c for c in calls if c[:1] == ["run"]]
    assert len(build_calls) == 1
    assert len(run_calls) == 2
    assert run_calls[0][run_calls[0].index("--network-alias") + 1] == "db"
    assert run_calls[1][run_calls[1].index("--network-alias") + 1] == "web"
    web_run = run_calls[1]
    assert "--init" in web_run
    assert "--restart=no" in web_run
    assert f"127.0.0.1:{probe_port}:8080" in web_run
    assert f"{vol_host_dir}:/var/lib/data" in web_run
    assert "--tmpfs" in web_run and "/tmp" in web_run
    assert f"{ownership.DAEMON_LABEL}={daemon}" in web_run
    assert f"{ownership.DEPLOYMENT_LABEL}={row.uid}" in web_run
    assert f"{ownership.MANAGED_BY_LABEL}={ownership.MANAGED_BY_VALUE}" in web_run
    assert f"COBOX_PORT_HTTP={probe_port}" in web_run
    assert "COBOX_VOLUME_DBDATA=/var/lib/data" in web_run
    assert "MODE=test" in web_run

    # Verify policy checks pass cleanly on the started containers (including HostConfig.Tmpfs!).
    runtimes.verify_container_policies(cfg, row, ledger=ledger)

    # Start HTTP server to satisfy web's http probe and verify `ready` returns ready!
    httpd = HTTPServer(("127.0.0.1", probe_port), OkHandler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        ready = adapter.ready("s123-c1")
        assert ready.state == "ready", ready
        assert ready.configuration_default is True
        assert ready.configuration_fingerprint == adapter.manifest.configuration_fingerprint()

        # discover observes live container PID!
        disc = adapter.discover()
        assert len(disc.stacks) == 1
        assert disc.stacks[0]["instance"] == "s123-c1"
        assert disc.stacks[0]["pid"] == 4242

        # recover_check observes stamped containers and owned port!
        rec = adapter.recover_check("s123-c1")
        assert rec.allowed is True
        assert probe_port in rec.owned_ports
    finally:
        httpd.shutdown()
        httpd.server_close()

    # Stamp-checked stop removes both containers cleanly.
    adapter.check_effect = lambda *_: None
    stop_res = adapter.stop("s123-c1")
    assert stop_res.warnings == []
    state = json.loads(docker_state.read_text())
    assert state["containers"] == {}

    # Uncovered image VOLUME is refused BEFORE starting containers.
    state["images"]["bad-vol:1"] = {"Config": {"Volumes": {"/var/lib/uncovered": {}}}}
    docker_state.write_text(json.dumps(state))
    bad_repo = _write_manifest(
        tmp_path / "badvol",
        """
schema: 1
app: badvol
runtime: container
services:
  db:
    image: bad-vol:1
""",
    )
    bad_adapter = in_checkout(bad_repo, cfg)
    bad_res = subprocess.run(
        bad_adapter.start_argv("s123-c1"),
        cwd=bad_repo,
        env=start_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert bad_res.returncode != 0
    assert "VOLUME '/var/lib/uncovered'" in bad_res.stderr
    assert container_name_for(ns, "db") not in json.loads(docker_state.read_text())["containers"]


def test_app_add_and_app_verify_for_declarative_manifests(tmp_path: Path, monkeypatch):
    cfg_path, _, _ = _make_config(tmp_path)

    # 1. Host declarative app
    host_repo = _write_manifest(
        tmp_path / "my-host-app",
        """
schema: 1
app: my-host-app
runtime: host
volumes:
  data: {}
processes:
  web:
    command: ["python3", "app.py"]
    ports: [http]
    volumes: [data]
    ready:
      http: /healthz
      port: http
""",
    )
    (host_repo / "app.py").write_text("print('hi')\n", encoding="utf-8")

    added = app_add(host_repo, config_file=cfg_path)
    assert added["ok"] is True
    assert added["runtime"] == "host"
    assert added["declarative"] is True
    assert added["capabilities"] == ["discover", "recover"]

    verified = app_verify("my-host-app", config_file=cfg_path)
    assert verified["ok"] is True, verified
    assert verified["declarative"] is True
    checks = {c["name"]: c for c in verified["checks"]}
    assert checks["manifest"]["ok"] is True
    assert "(declarative)" in checks["manifest"]["detail"]
    assert checks["adapter_executable"]["ok"] is True
    assert "built-in declarative host adapter" in checks["adapter_executable"]["detail"]
    assert checks["describe"]["ok"] is True
    assert checks["capabilities"]["ok"] is True

    # Missing host script fails verify cleanly!
    (host_repo / "app.py").unlink()
    failed = app_verify("my-host-app", config_file=cfg_path)
    assert failed["ok"] is False
    failed_checks = {c["name"]: c for c in failed["checks"]}
    assert failed_checks["adapter_executable"]["ok"] is False
    assert "does not exist" in failed_checks["adapter_executable"]["detail"]

    # 2. Container declarative app with fake docker on PATH
    bin_dir = tmp_path / "docker-bin"
    bin_dir.mkdir()
    fake_docker = bin_dir / "docker"
    fake_docker.write_text(
        f"#!{sys.executable}\nimport json, sys\n"
        "if sys.argv[1:3] == ['image', 'inspect']:\n"
        "    if sys.argv[3] == 'uncovered:1':\n"
        "        print(json.dumps([{'Config': {'Volumes': {'/var/data': {}}}}]))\n"
        "        sys.exit(0)\n"
        "    print('Error: No such image', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "sys.exit(0)\n",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ.get('PATH', '')}")

    ctr_repo = _write_manifest(
        tmp_path / "my-ctr-app",
        """
schema: 1
app: my-ctr-app
runtime: container
volumes:
  store:
    mount: /var/store
services:
  web:
    build: .
    ports:
      http: 8080
    volumes: [store]
    tmpfs: ["/tmp"]
    ready:
      tcp: true
      port: http
""",
    )
    added_ctr = app_add(ctr_repo, config_file=cfg_path)
    assert added_ctr["ok"] is True
    assert added_ctr["capabilities"] == ["discover", "pause", "recover"]

    verified_ctr = app_verify("my-ctr-app", config_file=cfg_path)
    assert verified_ctr["ok"] is True, verified_ctr
    ctr_checks = {c["name"]: c for c in verified_ctr["checks"]}
    assert ctr_checks["runtime"]["ok"] is True
    assert ctr_checks["describe"]["ok"] is True

    # Local image with uncovered VOLUME fails `cobox app verify` fail-fast!
    bad_ctr = _write_manifest(
        tmp_path / "bad-ctr-app",
        """
schema: 1
app: bad-ctr-app
runtime: container
services:
  db:
    image: uncovered:1
""",
    )
    bad_verified = app_verify(str(bad_ctr), config_file=cfg_path)
    assert bad_verified["ok"] is False
    bad_checks = {c["name"]: c for c in bad_verified["checks"]}
    assert bad_checks["adapter_executable"]["ok"] is False
    assert "VOLUME '/var/data'" in bad_checks["adapter_executable"]["detail"]

    # Confirm read_manifest returns the expected parsed manifest directly.
    parsed = read_manifest(ctr_repo)
    assert parsed.is_declarative and parsed.runtime == "container"

    # Unpulled image reports a clear skipped-check note with `next: docker pull ...`.
    unpulled_ctr = _write_manifest(
        tmp_path / "unpulled-ctr-app",
        """
schema: 1
app: unpulled-ctr-app
runtime: container
services:
  db:
    image: not-yet-pulled:16
""",
    )
    unpulled_verified = app_verify(str(unpulled_ctr), config_file=cfg_path)
    assert unpulled_verified["ok"] is True, unpulled_verified
    unpulled_checks = {c["name"]: c for c in unpulled_verified["checks"]}
    assert (
        "skipped image VOLUME check for unpulled image(s): not-yet-pulled:16"
        in (unpulled_checks["adapter_executable"]["detail"])
    )
    assert unpulled_checks["adapter_executable"]["next"] == "docker pull not-yet-pulled:16"


def test_start_container_pulls_unpulled_image_before_strict_volume_check(
    tmp_path: Path, monkeypatch
):
    """Unpulled image: services must be pulled and strictly VOLUME-checked BEFORE docker run."""
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    _, cfg, ledger = _make_config(tmp_path)
    docker_state = tmp_path / "docker-state.json"
    docker_log = tmp_path / "docker-log.jsonl"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_docker = bin_dir / "docker"
    fake_docker.write_text(
        f"""#!{sys.executable}
import json, sys
from pathlib import Path

state_path = Path({str(docker_state)!r})
log_path = Path({str(docker_log)!r})
args = sys.argv[1:]
with log_path.open("a") as f:
    f.write(json.dumps(args) + "\\n")
if state_path.exists():
    data = json.loads(state_path.read_text())
else:
    data = {{"images": {{}}, "containers": {{}}}}
def save():
    state_path.write_text(json.dumps(data))

if args[:2] == ["image", "inspect"]:
    img = args[2]
    if img not in data["images"]:
        print(f"Error: No such image: {{img}}", file=sys.stderr)
        sys.exit(1)
    print(json.dumps([data["images"][img]]))
    sys.exit(0)
if args[:1] == ["pull"]:
    img = args[1]
    if img == "fail-pull:1":
        print("Error response from daemon: pull access denied", file=sys.stderr)
        sys.exit(1)
    data["images"][img] = {{"Config": {{"Volumes": {{"/var/lib/postgresql/data": {{}}}}}}}}
    save()
    sys.exit(0)
if args[:1] == ["inspect"]:
    print("Error: No such container", file=sys.stderr)
    sys.exit(1)
if args[:1] == ["run"]:
    data["containers"]["c1"] = True
    save()
    print("c1")
    sys.exit(0)
sys.exit(99)
""",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ.get('PATH', '')}")

    base_env = os.environ.copy() | {
        "COBOX_CONTAINER_NETWORK": "net-pull",
        "COBOX_DAEMON_ID": "s123",
        "COBOX_DEPLOYMENT_UID": "uid-pull",
        "COBOX_PORTS_JSON": "{}",
    }

    # 1. Unpulled image with uncovered VOLUME: pulled first, strictly refused BEFORE docker run!
    uncovered_repo = _write_manifest(
        tmp_path / "uncovered",
        """
schema: 1
app: pulltest
runtime: container
services:
  db:
    image: remote-pg:16
""",
    )
    res = subprocess.run(
        in_checkout(uncovered_repo, cfg).start_argv("s123-p1"),
        cwd=uncovered_repo,
        env=base_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res.returncode != 0
    assert "VOLUME '/var/lib/postgresql/data'" in res.stderr
    calls = [json.loads(line) for line in docker_log.read_text().splitlines()]
    assert ["pull", "remote-pg:16"] in calls
    assert not any(c[:1] == ["run"] for c in calls)

    # 2. Failed pull refuses fail-fast with next hint and never calls docker run!
    docker_log.unlink()
    fail_repo = _write_manifest(
        tmp_path / "failpull",
        """
schema: 1
app: failpull
runtime: container
services:
  db:
    image: fail-pull:1
""",
    )
    fail_res = subprocess.run(
        in_checkout(fail_repo, cfg).start_argv("s123-p2"),
        cwd=fail_repo,
        env=base_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert fail_res.returncode != 0
    assert "failed to pull image 'fail-pull:1'" in fail_res.stderr
    assert "next:" in fail_res.stderr
    calls2 = [json.loads(line) for line in docker_log.read_text().splitlines()]
    assert not any(c[:1] == ["run"] for c in calls2)

    # 3. Covered VOLUME after pull succeeds cleanly!
    docker_log.unlink()
    docker_state.unlink(missing_ok=True)
    covered_repo = _write_manifest(
        tmp_path / "covered",
        """
schema: 1
app: covered
runtime: container
services:
  db:
    image: remote-pg:16
    tmpfs: ["/var/lib/postgresql/data"]
""",
    )
    ok_res = subprocess.run(
        in_checkout(covered_repo, cfg).start_argv("s123-p3"),
        cwd=covered_repo,
        env=base_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert ok_res.returncode == 0, ok_res.stderr
    calls3 = [json.loads(line) for line in docker_log.read_text().splitlines()]
    pull_idx = calls3.index(["pull", "remote-pg:16"])
    run_idx = next(i for i, c in enumerate(calls3) if c[:1] == ["run"])
    assert pull_idx < run_idx


def test_declarative_describe_fails_closed_on_ledger_read_error(tmp_path: Path):
    """Ledger read errors must fail closed instead of silently reallocating fresh ports."""
    _, cfg, _ = _make_config(tmp_path)
    repo = _write_manifest(
        tmp_path / "repo",
        """
schema: 1
app: failclosed
runtime: host
processes:
  web:
    command: ["python3", "-c", "pass"]
    ports: [http]
""",
    )
    adapter = in_checkout(repo, cfg)
    assert isinstance(adapter, DeclarativeAdapter)

    # Corrupt the SQLite ledger file on disk.
    cfg.database_path.write_bytes(b"not a valid sqlite database")
    with pytest.raises(AppContractError, match="cannot read cobox ledger.*next:"):
        adapter.describe("s123-x1")


def test_host_runner_signals_all_child_process_groups_including_orphaned_grandchildren(
    tmp_path: Path,
):
    """Host runner shutdown signals every launched process group, reaping orphaned grandchildren."""
    _, cfg, _ = _make_config(tmp_path)
    pid_file = tmp_path / "grandchild.pid"
    repo = _write_manifest(
        tmp_path / "orphan-app",
        """
schema: 1
app: orphanapp
runtime: host
processes:
  spawner:
    command: ["python3", "spawner.py"]
""",
    )
    (repo / "spawner.py").write_text(
        f"""
import signal, subprocess, sys, time
from pathlib import Path

# Spawn a grandchild in the same process group, write its PID, then wait for SIGTERM.
# On SIGTERM, exit 0 immediately WITHOUT terminating the grandchild!
grandchild = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path({str(pid_file)!r}).write_text(str(grandchild.pid))

def _stop(*_args):
    sys.exit(0)

signal.signal(signal.SIGTERM, _stop)
while True:
    time.sleep(0.1)
""",
        encoding="utf-8",
    )

    adapter = in_checkout(repo, cfg)
    proc = subprocess.Popen(
        adapter.start_argv("s123-o1"),
        cwd=repo,
        env=os.environ | {"COBOX_PORTS_JSON": "{}"},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    grandchild_pid: int | None = None
    try:
        deadline = time.monotonic() + 10
        while not pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert pid_file.exists()
        grandchild_pid = int(pid_file.read_text().strip())

        # Verify grandchild is alive before SIGTERM.
        os.kill(grandchild_pid, 0)

        # Send SIGTERM to start-host: it must terminate the entire process group!
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=10)
        assert rc == 0, proc.stderr.read().decode()

        # Grandchild must no longer be alive (reaped or terminated by SIGTERM to pgid).
        wait_deadline = time.monotonic() + 5
        alive = True
        while time.monotonic() < wait_deadline:
            try:
                os.kill(grandchild_pid, 0)
            except ProcessLookupError:
                alive = False
                break
            time.sleep(0.05)
        assert not alive, f"orphaned grandchild {grandchild_pid} survived start-host shutdown"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        if grandchild_pid is not None:
            with suppress(ProcessLookupError):
                os.kill(grandchild_pid, signal.SIGKILL)


def test_external_host_and_k8s_adapters_untouched_by_shorthand_start_environment(tmp_path: Path):
    """External host/k8s adapters keep empty start_environment; declarative shorthand injects it."""
    _, cfg, ledger = _make_config(tmp_path)
    ext_repo = _write_manifest(
        tmp_path / "ext",
        """
schema: 1
app: extapp
runtime: host
adapter: [python3, adapter.py]
""",
    )
    decl_repo = _write_manifest(
        tmp_path / "decl",
        """
schema: 1
app: declapp
runtime: host
processes:
  web:
    command: ["python3", "-c", "pass"]
    ports: [http]
""",
    )
    ext_adapter = in_checkout(ext_repo, cfg)
    decl_adapter = in_checkout(decl_repo, cfg)
    assert type(ext_adapter) is Adapter
    assert isinstance(decl_adapter, DeclarativeAdapter)

    desc = decl_adapter.describe("s123-e1")
    ledger.create_cobox_deployment(
        "s123-e1",
        str(decl_repo),
        "tester",
        revision="abc",
        unit_name="u-e1",
        description=desc,
        app="declapp",
        app_contract=1,
        runtime="host",
    )
    row = ledger.get_deployment("s123-e1")
    assert runtimes.KUBERNETES.start_environment(cfg, row) == {}
    assert runtimes.HOST.start_environment(cfg, row) == {}
    assert ext_adapter.start_environment(row) == {}
    decl_env = decl_adapter.start_environment(row)
    assert decl_env["COBOX_INSTANCE"] == "s123-e1"
    assert decl_env["COBOX_PORT_HTTP"] == str(desc.ports["http"])
    assert json.loads(decl_env["COBOX_PORTS_JSON"]) == desc.ports


def test_declarative_service_user_validation_and_fingerprint():
    """Issue #203: validate services.<name>.user and reflect it in configuration_fingerprint."""
    base = _parse(
        """
schema: 1
app: userapp
runtime: container
services:
  web:
    image: python:3.12-slim
"""
    )
    assert base.services[0].user is None
    assert "user" not in base.services[0].as_dict()

    for valid_user in ("current", "1000", "1000:1000", "0:0"):
        parsed = _parse(
            f"""
schema: 1
app: userapp
runtime: container
services:
  web:
    image: python:3.12-slim
    user: "{valid_user}"
"""
        )
        assert parsed.services[0].user == valid_user
        assert parsed.services[0].as_dict()["user"] == valid_user
        assert parsed.configuration_fingerprint() != base.configuration_fingerprint()

    # Unquoted `user: current` works naturally in YAML.
    unquoted = _parse(
        """
schema: 1
app: userapp
runtime: container
services:
  web:
    image: python:3.12-slim
    user: current
"""
    )
    assert unquoted.services[0].user == "current"

    # Reject flag injection, usernames, unquoted ints, malformed uid:gid, and out-of-range IDs.
    bad_users = [
        '"--privileged"',
        '"-u"',
        '"-1000:1000"',
        '"root"',
        '"1000:"',
        '":1000"',
        '"1000:1000:1000"',
        '"1000;id"',
        '"1000 1000"',
        '""',
        "1000",
        "true",
        '"4294967296:1000"',
        '"current:1000"',
    ]
    for bad in bad_users:
        with pytest.raises(AppContractError, match="services\\.web\\.user.*next:"):
            _parse(
                f"""
schema: 1
app: userapp
runtime: container
services:
  web:
    image: python:3.12-slim
    user: {bad}
"""
            )


def test_declarative_container_start_passes_resolved_user_flag(tmp_path: Path, monkeypatch):
    """start-container resolves user: current to <uid>:<gid>, passes explicit user, omits unset."""
    _, cfg, ledger = _make_config(tmp_path)
    repo = _write_manifest(
        tmp_path / "repo",
        """
schema: 1
app: userctr
runtime: container
services:
  db:
    image: fake-db:1
  web:
    image: fake-db:1
    user: current
    depends_on: [db]
  worker:
    image: fake-db:1
    user: "1000:1000"
    depends_on: [db]
""",
    )
    adapter = in_checkout(repo, cfg)
    desc = adapter.describe("s123-u1")
    ledger.create_cobox_deployment(
        "s123-u1",
        str(repo),
        "tester",
        revision="deadbeef",
        unit_name="cobox-s123-supervisor-s123-u1",
        description=desc,
        app="userctr",
        app_contract=1,
        runtime="container",
    )
    row = ledger.get_deployment("s123-u1")

    docker_log = tmp_path / "docker-log.jsonl"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_docker = bin_dir / "docker"
    fake_docker.write_text(
        f"""#!{sys.executable}
import json, sys
from pathlib import Path

log_path = Path({str(docker_log)!r})
args = sys.argv[1:]
with log_path.open("a") as f:
    f.write(json.dumps(args) + "\\n")
if args[:2] == ["image", "inspect"]:
    print(json.dumps([{{"Config": {{"Volumes": {{}}}}}}]))
    sys.exit(0)
if args[:1] == ["inspect"]:
    print("Error: No such container", file=sys.stderr)
    sys.exit(1)
if args[:1] == ["run"]:
    print("cid-" + args[args.index("--name") + 1])
    sys.exit(0)
sys.exit(99)
""",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ.get('PATH', '')}")

    start_env = os.environ.copy() | runtimes.CONTAINER.start_environment(cfg, row)
    res = subprocess.run(
        adapter.start_argv("s123-u1"),
        cwd=repo,
        env=start_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res.returncode == 0, res.stderr

    calls = [json.loads(line) for line in docker_log.read_text().splitlines()]
    run_by_alias = {
        call[call.index("--network-alias") + 1]: call for call in calls if call[:1] == ["run"]
    }
    assert "--user" not in run_by_alias["db"]
    assert run_by_alias["web"][run_by_alias["web"].index("--user") + 1] == (
        f"{os.getuid()}:{os.getgid()}"
    )
    assert run_by_alias["worker"][run_by_alias["worker"].index("--user") + 1] == "1000:1000"
