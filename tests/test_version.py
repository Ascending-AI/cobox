from __future__ import annotations

import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from importlib import metadata
from itertools import count
from threading import Barrier, Lock
from types import SimpleNamespace

import httpx
import pytest
from conftest import config_defaults
from fastapi.testclient import TestClient

from cobox import cli
from cobox.core import version
from cobox.core.config import Config
from cobox.daemon import create_app


@pytest.mark.parametrize(
    ("origin", "commit"),
    [
        (
            {
                "url": "https://github.com/example/cobox",
                "vcs_info": {"vcs": "git", "commit_id": "a" * 40},
            },
            "a" * 40,
        ),
        (
            {"url": "file:///checkout", "dir_info": {"editable": True}},
            "unknown (editable installation)",
        ),
        (None, "unknown (installation has no pinned git revision)"),
        ({}, "unknown (installation has no pinned git revision)"),
        ({"url": "file:///checkout"}, "unknown (installation has no pinned git revision)"),
        (
            {"vcs_info": {"vcs": "git", "commit_id": "main"}},
            "unknown (installation has no pinned git revision)",
        ),
        (
            {"vcs_info": {"vcs": "git", "commit_id": None}},
            "unknown (installation has no pinned git revision)",
        ),
        ("malformed", "unknown (installation metadata unavailable)"),
    ],
)
def test_cli_version_is_local(monkeypatch, capsys, origin, commit):
    def read_text(filename):
        assert filename == "direct_url.json"
        return (
            None
            if origin is None
            else "invalid json"
            if origin == "malformed"
            else json.dumps(origin)
        )

    dist = SimpleNamespace(version="9.8.7", read_text=read_text)
    entry_point = SimpleNamespace(name="cobox", value="cobox.cli:entrypoint", dist=dist)
    monkeypatch.setattr(
        metadata,
        "entry_points",
        lambda *, group, name: (
            [entry_point] if (group, name) == ("console_scripts", "cobox") else []
        ),
    )
    monkeypatch.setattr(cli, "load_config", lambda **_: pytest.fail("config accessed"))
    monkeypatch.setattr(httpx, "Client", lambda **_: pytest.fail("HTTP client created"))
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["--version"])
    assert exit_info.value.code == 0
    output = capsys.readouterr()
    assert output.out == f"cobox 9.8.7 commit {commit}\n"
    assert output.err == ""


def test_patching_cli_httpx_patches_httpx_and_undoes_cleanly():
    original = httpx.Client
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cli.httpx, "Client", "through cli")
        assert httpx.Client == "through cli"
    assert httpx.Client is original
    assert "Client" not in vars(cli.httpx)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(httpx, "Client", "on httpx")
        assert cli.httpx.Client == "on httpx"
    assert cli.httpx.Client is original


def test_distribution_resolves_dynamically_without_hardcoded_name(monkeypatch):
    dist = SimpleNamespace(version="2.3.4", read_text=lambda _: None)
    monkeypatch.setattr(metadata, "entry_points", lambda **_: [])
    monkeypatch.setattr(metadata, "packages_distributions", lambda: {"cobox": ["renamed-cobox"]})
    monkeypatch.setattr(
        metadata,
        "distribution",
        lambda name: dist if name == "renamed-cobox" else pytest.fail(name),
    )
    assert version._distribution() is dist
    assert version.cli_version().startswith("cobox 2.3.4 ")


def test_cli_version_stays_on_one_line_in_narrow_terminal(monkeypatch, capsys):
    expected = f"cobox 9.8.7 commit {'a' * 40}"
    monkeypatch.setenv("COLUMNS", "20")
    monkeypatch.setattr(cli, "cli_version", lambda: expected)
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["--version"])
    assert exit_info.value.code == 0
    output = capsys.readouterr()
    assert output.out == expected + "\n"
    assert output.err == ""


def test_parser_defers_version_lookup(monkeypatch):
    monkeypatch.setattr(cli, "cli_version", lambda: pytest.fail("version metadata accessed"))
    assert cli.parser().parse_args(["status"]).command == "status"


@pytest.mark.parametrize("error", [metadata.PackageNotFoundError, OSError, UnicodeError])
def test_cli_version_survives_unreadable_distribution(monkeypatch, capsys, error):
    def missing(*_args, **_kwargs):
        raise error("cobox")

    monkeypatch.setattr(metadata, "entry_points", lambda **_: [])
    monkeypatch.setattr(metadata, "packages_distributions", lambda: {})
    monkeypatch.setattr(metadata, "distribution", missing)
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["--version"])
    assert exit_info.value.code == 0
    output = capsys.readouterr()
    assert output.out == "cobox unknown commit unknown (installation metadata unavailable)\n"
    assert output.err == ""


def test_code_version_tracks_package_files(tmp_path, monkeypatch) -> None:
    package = tmp_path / "src" / "cobox"
    package.mkdir(parents=True)
    (package / "a.py").write_bytes(b"a")
    monkeypatch.setattr(version, "__file__", str(package / "core" / "version.py"))
    first = version.code_version()
    (package / "b.py").write_bytes(b"b")
    second = version.code_version()
    assert second != first
    (package / "b.py").write_bytes(b"c")
    third = version.code_version()
    assert third != second
    (package / "ignored.txt").write_bytes(b"ignored")
    assert version.code_version() == third
    defaults = package / "defaults.toml"
    defaults.write_bytes(b'bind = "127.0.0.1:8770"\n')
    fourth = version.code_version()
    assert fourth != third
    defaults.write_bytes(b'bind = "127.0.0.1:8771"\n')
    fifth = version.code_version()
    assert fifth != fourth
    manifest = tmp_path / "config-fingerprint.json"
    manifest.write_bytes(b"{}")
    assert version.code_version() == fifth
    kubectl = package / "core/kubectl-bin/kubectl"
    kubectl.parent.mkdir(parents=True)
    kubectl.write_bytes(b"first wrapper")
    sixth = version.code_version()
    assert sixth != fifth
    kubectl.write_bytes(b"changed wrapper")
    assert version.code_version() != sixth
    kubectl.unlink()
    assert version.code_version() == fifth


@pytest.mark.parametrize("filename", ["0001_initial.sql", "compat.toml"])
def test_code_version_tracks_migration_files(tmp_path, monkeypatch, filename) -> None:
    package = tmp_path / "cobox"
    migrations = package / "migrations"
    migrations.mkdir(parents=True)
    monkeypatch.setattr(version, "__file__", str(package / "core" / "version.py"))
    original = version.code_version()
    path = migrations / filename
    path.write_bytes(b"first")
    added = version.code_version()
    assert added != original
    path.write_bytes(b"second")
    assert version.code_version() != added
    path.unlink()
    assert version.code_version() == original


def test_api_version_is_snapshot(config: Config, ledger, monkeypatch) -> None:
    monkeypatch.setattr("cobox.daemon.code_version", lambda: "initial")
    app = create_app(config, ledger, start_reconciler=False)
    monkeypatch.setattr("cobox.daemon.code_version", lambda: "changed")
    with TestClient(app) as client:
        value = client.get("/api/version").json()
        assert value["code_version"] == "initial"
        assert value["source"] == str(version.package_source())
        datetime.fromisoformat(value["started_at"])
        assert client.get("/api/version").json() == value


def _mock_cli(
    monkeypatch,
    tmp_path,
    *,
    daemon_version: str | None,
    daemon_source: str | None = "same",
    url: str = cli.DEFAULT_URL,
):
    state = {
        "version": daemon_version,
        "restart": 0,
        "active": 0,
        "systemd_active": True,
        "socket_active": True,
        "converge": True,
    }
    guard = Lock()
    monkeypatch.setattr(cli, "code_version", lambda: "current")
    monkeypatch.setattr(cli, "load_config", lambda **kwargs: config_defaults())
    monkeypatch.setenv("COBOX_URL", url)

    def transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/version":
            with guard:
                current = state["version"]
            if current is None:
                return httpx.Response(404, request=request)
            payload = {"code_version": current}
            if daemon_source is not None:
                payload["source"] = (
                    str(cli.package_source()) if daemon_source == "same" else daemon_source
                )
            return httpx.Response(200, request=request, json=payload)
        if request.url.path == "/api/status":
            return httpx.Response(200, request=request, json={"ok": True})
        raise AssertionError(request.url.path)

    original_client = httpx.Client
    monkeypatch.setattr(
        cli.httpx,
        "Client",
        lambda **kwargs: original_client(transport=httpx.MockTransport(transport), **kwargs),
    )

    def systemctl(argv, **kwargs):
        assert argv[:2] == ["systemctl", "--user"]
        with guard:
            if argv[2] == "is-active":
                state["active"] += 1
                if state["systemd_active"] and (
                    argv[-1] not in {"cobox.socket"} or state["socket_active"]
                ):
                    return subprocess.CompletedProcess(argv, 0, "active\n", "")
                return subprocess.CompletedProcess(argv, 3, "inactive\n", "")
            assert argv[2] == "restart"
            state["restart"] += 1
        time.sleep(0.02)
        with guard:
            if state["converge"]:
                state["version"] = "current"
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(cli.shell, "run", systemctl)
    return state


def test_same_version_does_not_restart(monkeypatch, tmp_path, capsys) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="current")
    assert cli.main(["status", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {"ok": True}
    assert state["restart"] == state["active"] == 0


def test_different_version_restarts_then_continues(monkeypatch, tmp_path, capsys) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old")
    assert cli.main(["status", "--json"]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out) == {"ok": True}
    assert output.err == "cobox: restarted the daemon to load new code\n"
    assert state["restart"] == 1


def test_different_source_warns_and_continues(monkeypatch, tmp_path, capsys) -> None:
    source = str(tmp_path / "other" / "cobox")
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old", daemon_source=source)
    assert cli.main(["status", "--json"]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out) == {"ok": True}
    assert output.err == f"cobox: daemon runs code from {source}; not restarting\n"
    assert state["restart"] == state["active"] == 0


def test_missing_version_endpoint_warns_and_continues(monkeypatch, tmp_path, capsys) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version=None)
    assert cli.main(["status", "--json"]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out) == {"ok": True}
    assert output.err == "cobox: daemon source unavailable; not restarting\n"
    assert state["restart"] == state["active"] == 0


def test_missing_source_warns_and_continues(monkeypatch, tmp_path, capsys) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old", daemon_source=None)
    assert cli.main(["status", "--json"]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out) == {"ok": True}
    assert output.err == "cobox: daemon source unavailable; not restarting\n"
    assert state["restart"] == state["active"] == 0


def test_restart_timeout_warns_and_continues(monkeypatch, tmp_path, capsys) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old")
    state["converge"] = False
    times = count(step=31)
    monkeypatch.setattr(cli.time, "monotonic", lambda: next(times))
    monkeypatch.setattr(cli.time, "sleep", lambda _: None)
    assert cli.main(["status", "--json"]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out) == {"ok": True}
    assert output.err == "cobox: daemon did not load current code within 30 seconds; continuing\n"
    assert state["restart"] == 1


@pytest.mark.parametrize("url", ["http://localhost:8770/", "http://127.0.0.1:8770/"])
def test_default_url_alias_restarts(monkeypatch, tmp_path, capsys, url) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old", url=url)
    assert cli.main(["status", "--json"]) == 0
    assert state["restart"] == 1
    assert "restarted the daemon" in capsys.readouterr().err


def test_non_systemd_daemon_warns_and_continues(monkeypatch, tmp_path, capsys) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old", url="http://cobox.test")
    assert cli.main(["status", "--json"]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out) == {"ok": True}
    assert output.err == "cobox: daemon code differs; restart the non-systemd daemon manually\n"
    assert state["restart"] == state["active"] == 0


def test_inactive_local_unit_warns_and_continues(monkeypatch, tmp_path, capsys) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old")
    state["systemd_active"] = False
    assert cli.main(["status", "--json"]) == 0
    assert "restart the non-systemd daemon manually" in capsys.readouterr().err
    assert state["active"] == 1
    assert state["restart"] == 0


def test_concurrent_callers_restart_once(monkeypatch, tmp_path) -> None:
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old")
    barrier = Barrier(6)

    def call() -> dict:
        barrier.wait()
        with cli._client() as client:
            return client.get("/api/status").json()

    with ThreadPoolExecutor(max_workers=6) as pool:
        assert list(pool.map(lambda _: call(), range(6))) == [{"ok": True}] * 6
    assert state["restart"] == 1


def test_auto_restart_requires_active_socket(monkeypatch, tmp_path, capsys):
    state = _mock_cli(monkeypatch, tmp_path, daemon_version="old")
    state["socket_active"] = False
    assert cli.main(["status", "--json"]) == 0
    assert state["restart"] == 0
    assert "run cobox install to enable the socket" in capsys.readouterr().err


def test_install_invocation_detects_uvx_ephemeral_archive(monkeypatch) -> None:
    # Normal install returns bare `cobox`.
    monkeypatch.setattr(version.sys, "prefix", "/home/alice/.local/state/cobox/releases/abc/.venv")
    assert version.install_invocation() == "cobox"

    # Ephemeral uvx archive with requested_revision reproduces `uvx --isolated --from ... cobox`.
    monkeypatch.setattr(version.sys, "prefix", "/home/alice/.cache/uv/archive-v0/deadbeef")

    def fake_dist(origin: dict | None):
        raw = None if origin is None else json.dumps(origin)
        dist = SimpleNamespace(version="0.1.0", read_text=lambda name: raw)
        monkeypatch.setattr(metadata, "distribution", lambda name: dist)

    fake_dist(
        {
            "url": "https://github.com/Ascending-AI/cobox",
            "vcs_info": {
                "vcs": "git",
                "requested_revision": "main",
                "commit_id": "a" * 40,
            },
        }
    )
    assert (
        version.install_invocation()
        == 'uvx --isolated --from "git+https://github.com/Ascending-AI/cobox@main" cobox'
    )

    # Falls back to commit_id when requested_revision is absent.
    fake_dist(
        {
            "url": "https://github.com/Ascending-AI/cobox",
            "vcs_info": {"vcs": "git", "commit_id": "b" * 40},
        }
    )
    assert (
        version.install_invocation()
        == f'uvx --isolated --from "git+https://github.com/Ascending-AI/cobox@{"b" * 40}" cobox'
    )

    # Preserves subdirectory fragment when present in direct_url.json.
    fake_dist(
        {
            "url": "https://github.com/Ascending-AI/cobox",
            "subdirectory": "packages/cobox",
            "vcs_info": {"vcs": "git", "requested_revision": "main", "commit_id": "c" * 40},
        }
    )
    assert version.install_invocation() == (
        'uvx --isolated --from "git+https://github.com/Ascending-AI/cobox@main'
        '#subdirectory=packages/cobox" cobox'
    )

    # Non-git or missing direct_url falls back to `cobox`.
    fake_dist({"url": "file:///local/cobox", "dir_info": {"editable": True}})
    assert version.install_invocation() == "cobox"
    fake_dist(None)
    assert version.install_invocation() == "cobox"
