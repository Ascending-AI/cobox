from __future__ import annotations

import json
import tomllib
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from cobox import cli
from cobox.core import config as config_mod
from cobox.core import doctor
from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.daemon import create_app
from cobox.hangar.discovery import Discovery
from cobox.hangar.gc import GarbageCollector
from cobox.hangar.hooks import DeploymentHooks
from cobox.hangar.provision import Provisioner
from cobox.tower.decisions import MachineSnapshot
from cobox.tower.jobs import JobManager, MachineSnapshotter


def _zero_app_config(tmp_path: Path, **overrides) -> config_mod.Config:
    state = tmp_path / "state"
    base = config_mod.load_defaults()
    values = dict(
        state_dir=state,
        daemon_id="zapp",
        kubernetes=False,
        repository=None,
        apps={},
        stores={},
        ceilings=replace(base.ceilings, load1_max=1000.0, mem_available_min_gib=0.0),
        pressure_relief=False,
    )
    values.update(overrides)
    return replace(base, **values)


def test_zero_app_snapshotter_skips_postgres_and_qdrant_probes(tmp_path, monkeypatch):
    cfg = _zero_app_config(tmp_path)
    monkeypatch.setattr(
        MachineSnapshotter,
        "postgres_stats",
        lambda self: pytest.fail("postgres_stats must not run with zero apps"),
    )
    monkeypatch.setattr(
        "cobox.tower.qdrant_memory.measure",
        lambda *a, **k: pytest.fail("qdrant measure must not run with zero apps"),
    )
    proc = tmp_path / "proc"
    proc.mkdir()
    (proc / "loadavg").write_text("0.50 0.40 0.30 1/100 1234\n")
    (proc / "meminfo").write_text("MemTotal:       16777216 kB\nMemAvailable:   12582912 kB\n")
    snap = MachineSnapshotter(
        proc_root=proc, core_count=lambda: 8, config_provider=lambda: cfg
    ).snapshot()
    assert snap.stores == ()
    assert snap.load1 == 0.5
    assert snap.mem_available_bytes == 12582912 * 1024
    assert snap.pg_client_backends is None
    assert snap.pg_max_connections is None


def test_zero_app_discovery_and_gc_run_cleanly_without_external_tools(tmp_path, monkeypatch):
    from conftest import copy_template_db

    cfg = _zero_app_config(tmp_path)
    copy_template_db(cfg.database_path)
    ledger = Ledger(Database(cfg.database_path), config=cfg)
    discovery = Discovery(cfg)
    provisioner = Provisioner(cfg, ledger, discovery)

    def forbid_shell(*args, **kwargs):
        pytest.fail(f"unexpected shell command in zero-app mode: {args}")

    monkeypatch.setattr("cobox.core.shell.run", forbid_shell)
    reconcile_result = discovery.reconcile(ledger)
    assert reconcile_result["discovered"] == []
    assert reconcile_result["gone"] == []
    assert [e for e in ledger.list_events() if e.kind == "discovery.unknown"] == []

    gc = GarbageCollector(cfg, ledger, discovery, provisioner)
    gc_result = gc.collect(dry_run=True)
    assert gc_result["errors"] == []
    assert gc_result["deployments"] == []
    assert gc_result["pr_refresh"]["warning"] is None


def test_zero_app_api_admits_jobs_and_refuses_app_operations_with_next_hint(tmp_path, app_repo):
    from conftest import copy_template_db

    cfg = _zero_app_config(tmp_path)
    copy_template_db(cfg.database_path)
    ledger = Ledger(Database(cfg.database_path), config=cfg)
    discovery = Discovery(cfg)
    snapshot = lambda: MachineSnapshot(  # noqa: E731
        load1=0.5,
        cores=8,
        mem_available_bytes=12 * 1024**3,
        pg_client_backends=None,
        pg_max_connections=None,
        stores=(),
    )
    jobs = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger), snapshot=snapshot)
    app = create_app(cfg, ledger, discovery, jobs, start_reconciler=False, start_admission=False)

    with TestClient(app) as client:
        status = client.get("/api/status")
        assert status.status_code == 200
        body = status.json()
        assert body["stores"] == []
        assert body["held_reason"] is None

        assert client.get("/api/deployments").json() == []
        assert client.get("/api/fixtures").json() == []

        submitted = client.post(
            "/api/jobs",
            json={"class": "other", "owner": "tester", "argv": ["true"], "cwd": str(tmp_path)},
        )
        assert submitted.status_code == 201

        for method, path, payload in (
            ("POST", "/api/deployments", {"rev": "HEAD", "owner": "tester", "fork": True}),
            (
                "POST",
                "/api/deployments",
                {"rev": "HEAD", "owner": "tester", "checkout": str(app_repo)},
            ),
            (
                "POST",
                "/api/deployments/register",
                {"instance": "demo", "checkout": str(app_repo), "owner": "tester"},
            ),
            ("POST", "/api/deployments/demo/pause", None),
            ("POST", "/api/deployments/demo/resume", None),
            ("POST", "/api/deployments/demo/verify", None),
            ("POST", "/api/deployments/demo/adopt", None),
            ("POST", "/api/fixtures/ensure", {"recipe": "small", "owner": "tester"}),
            (
                "POST",
                "/api/fixtures/ensure",
                {"recipe": "small", "source": str(app_repo), "owner": "tester"},
            ),
            ("POST", "/api/fixtures/build", {"recipe": "small", "rev": "HEAD", "owner": "tester"}),
            (
                "POST",
                "/api/fixtures/build",
                {"recipe": "small", "rev": "HEAD", "source": str(app_repo), "owner": "tester"},
            ),
            ("POST", "/api/fixtures/fx-missing/resume", {"prepare_args": []}),
            ("POST", "/api/fixtures/fx-missing/discard", None),
            ("DELETE", "/api/fixtures/fx-missing", None),
        ):
            response = client.request(method, path, json=payload)
            assert response.status_code == 409, (method, path, response.text)
            detail = response.json()["detail"]
            assert "no applications are configured" in detail
            assert "next:" in detail
            assert "config.toml" in detail
            assert "cobox app add" not in detail


def test_zero_app_reclaim_retains_dead_foreign_port_reservations(tmp_path, monkeypatch):
    from datetime import UTC, datetime, timedelta

    from conftest import copy_template_db

    from cobox.core import daemon_leases, port_reservations
    from cobox.hangar import reclaim

    cfg = _zero_app_config(tmp_path)
    copy_template_db(cfg.database_path)
    ledger = Ledger(Database(cfg.database_path), config=cfg)
    discovery = Discovery(cfg)
    provisioner = Provisioner(cfg, ledger, discovery)

    expired = (datetime.now(UTC) - timedelta(hours=3)).isoformat()
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO daemon_lease "
            "(daemon_id, incarnation, pid, process_start, boot_id, state_dir, "
            "renewed_at, expires_at, protected, pinned) "
            "VALUES ('dead', 'inc-1', 999999, '1', 'old-boot', '/tmp/dead', ?, ?, '[]', '[]')",
            (expired, expired),
        )
        connection.execute(
            "INSERT INTO port_reservation "
            "(id, daemon_id, deployment_uid, instance, state) "
            "VALUES ('res-1', 'dead', 'uid-dead', 'dead-inst', 'reserved')"
        )
        connection.execute(
            "INSERT INTO reserved_port (port, reservation_id, name) VALUES (8080, 'res-1', 'http')"
        )

    monkeypatch.setattr(daemon_leases, "require_accepted", lambda *_a, **_k: None)
    monkeypatch.setattr(daemon_leases, "proof", lambda *_a, **_k: ("dead", None))
    result = {"reclaim": [], "unclaimed": [], "errors": []}
    reclaim.collect(
        cfg,
        ledger,
        discovery,
        provisioner,
        result,
        dry_run=False,
        resources=[],
        namespace_evidence_complete=True,
    )
    assert result["errors"] == []
    # Without apps configured, discovery could not verify whether stacks exist:
    # the foreign daemon's port reservation must stay reserved.
    held = port_reservations.inspect(ledger.database, "res-1")
    assert held["state"] == "reserved"
    assert any(item["kind"] == "port_reservation" for item in result["unclaimed"])


def _mock_host(
    monkeypatch,
    *,
    cpus: int = 8,
    mem_gib: int | None = 16,
    systemd_available: bool = True,
    systemd_state: str = "running",
    linger_state: str = "yes",
    tools: dict[str, str | None] | None = None,
) -> None:
    monkeypatch.setattr(doctor, "host_cpu_count", lambda: cpus)
    monkeypatch.setattr(
        doctor,
        "host_memory_total_bytes",
        lambda *_: None if mem_gib is None else mem_gib * 1024**3,
    )
    monkeypatch.setattr(
        doctor,
        "_probe_systemd_user",
        lambda _path: {
            "available": systemd_available,
            "state": systemd_state,
            "detail": None if systemd_available else "Failed to connect to bus",
        },
    )
    monkeypatch.setattr(
        doctor,
        "_probe_linger",
        lambda user, _path: {
            "user": user,
            "state": linger_state,
            "detail": None if linger_state in {"yes", "no"} else "loginctl missing",
        },
    )
    if tools is not None:
        monkeypatch.setattr(doctor.shutil, "which", lambda name, path=None: tools.get(name))


def test_cobox_init_writes_starter_config_and_refuses_overwrite_without_force(
    tmp_path, monkeypatch, capsys
):
    _mock_host(
        monkeypatch,
        cpus=8,
        mem_gib=16,
        tools={"git": "/usr/bin/git", "docker": "/usr/bin/docker", "podman": None, "kubectl": None},
    )
    target = tmp_path / "nested" / "config.toml"

    assert cli.main(["init", "--config", str(target), "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["config_path"] == str(target)
    assert payload["overwritten"] is False
    assert payload["host"]["cpus"] == 8
    assert payload["host"]["derived_ceilings"] == {"load1_max": 12.0, "mem_available_min_gib": 2.0}
    assert len(payload["next"]) == 2
    assert f"COBOX_CONFIG={target}" in payload["next"][0]
    assert payload["next"][0].endswith("install")
    assert "doctor" in payload["next"][1]
    assert target.is_file()
    content = target.read_text()
    assert "cobox app add" not in content
    assert "# [update]" in content
    assert '# repository = "Ascending-AI/cobox"' in content
    assert "cobox init --cow-image" in content
    assert tomllib.loads(content) == {}
    loaded = config_mod.load_config(target, create=False)
    assert loaded.has_apps is False
    assert loaded.kubernetes is False

    # Refuses overwrite without --force and leaves file intact.
    target.write_text("# custom\n")
    assert cli.main(["init", "--config", str(target)]) == 1
    err = capsys.readouterr().err
    assert "already exists" in err
    assert "--force" in err
    assert "next:" in err
    assert target.read_text() == "# custom\n"

    # --json refusal emits structured JSON with ok=false and next.
    assert cli.main(["init", "--config", str(target), "--json"]) == 1
    err_payload = json.loads(capsys.readouterr().out)
    assert err_payload["ok"] is False
    assert "already exists" in err_payload["error"]
    assert "--force" in err_payload["next"]
    assert target.read_text() == "# custom\n"

    # Dangling symlink is also refused without --force.
    dangling = tmp_path / "dangling.toml"
    dangling.symlink_to(tmp_path / "nowhere.toml")
    assert cli.main(["init", "--config", str(dangling), "--json"]) == 1
    dangling_payload = json.loads(capsys.readouterr().out)
    assert dangling_payload["ok"] is False
    assert "symlink" in dangling_payload["error"]
    assert dangling.is_symlink() and not dangling.exists()

    # --force overwrites cleanly.
    assert cli.main(["init", "--config", str(target), "--force"]) == 0
    out = capsys.readouterr().out
    assert f"overwrote {target}" in out
    assert "next" in out
    assert tomllib.loads(target.read_text()) == {}


def test_cobox_doctor_is_read_only_and_reports_structured_checks(tmp_path, monkeypatch, capsys):
    _mock_host(
        monkeypatch,
        cpus=16,
        mem_gib=32,
        systemd_available=True,
        linger_state="no",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)
    monkeypatch.setattr(
        doctor,
        "_check_daemon",
        lambda cfg, url=None, install_next="cobox install": doctor._check(
            "daemon", "warn", "daemon not reachable", next_step=install_next
        ),
    )

    missing = tmp_path / "does-not-exist.toml"
    assert cli.main(["doctor", "--config", str(missing), "--json"]) == 0
    assert not missing.exists()
    report = json.loads(capsys.readouterr().out)
    assert report["ok"] is True
    assert report["status"] == "warn"
    by_name = {check["name"]: check for check in report["checks"]}
    assert by_name["config"]["status"] == "warn"
    assert "cobox init" in by_name["config"]["next"]
    assert f"COBOX_CONFIG={missing}" in by_name["daemon"]["next"]
    assert by_name["linger"]["status"] == "warn"
    assert "loginctl enable-linger" in by_name["linger"]["next"]
    assert by_name["kubernetes"]["status"] == "ok"
    assert "disabled" in by_name["kubernetes"]["summary"]
    assert by_name["apps"]["status"] == "ok"
    assert by_name["stores"]["status"] == "ok"


def test_cobox_doctor_fails_on_invalid_config_missing_fork_tool_or_bad_k8s(
    tmp_path, monkeypatch, capsys
):
    _mock_host(
        monkeypatch,
        cpus=4,
        mem_gib=8,
        systemd_available=False,
        linger_state="yes",
        tools={"git": None, "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: ["git"])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)
    monkeypatch.setattr(
        doctor,
        "_check_daemon",
        lambda cfg, url=None, install_next="cobox install": doctor._check(
            "daemon", "ok", "reachable"
        ),
    )

    bad = tmp_path / "bad.toml"
    bad.write_text("kubernetes = [broken\n")
    assert cli.main(["doctor", "--config", str(bad), "--json"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["ok"] is False
    assert report["status"] == "fail"
    by_name = {check["name"]: check for check in report["checks"]}
    assert by_name["config"]["status"] == "fail"
    assert by_name["config"]["next"]
    assert by_name["fork_tool"]["status"] == "fail"
    assert by_name["systemd_user"]["status"] == "fail"
    assert "XDG_RUNTIME_DIR" in by_name["systemd_user"]["next"]
    assert "systemctl --user status" in by_name["systemd_user"]["next"]

    # Now valid config with kubernetes = true but missing kubectl.
    k8s_cfg = tmp_path / "k8s.toml"
    k8s_cfg.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
        'daemon_id = "k8st"\n'
        "kubernetes = true\n"
    )
    _mock_host(
        monkeypatch,
        cpus=4,
        mem_gib=8,
        systemd_available=True,
        linger_state="yes",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    assert cli.main(["doctor", "--config", str(k8s_cfg)]) == 1
    out = capsys.readouterr().out
    assert "[fail] kubernetes" in out
    assert "next:" in out


def test_cobox_doctor_checks_store_and_app_prerequisites(tmp_path, monkeypatch, app_repo):
    _mock_host(
        monkeypatch,
        cpus=8,
        mem_gib=16,
        systemd_available=True,
        linger_state="yes",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)
    monkeypatch.setattr(
        doctor,
        "_check_daemon",
        lambda cfg, url=None, install_next="cobox install": doctor._check(
            "daemon", "warn", "unreachable", next_step=install_next
        ),
    )

    # Postgres k8s store with kubernetes = false fails cleanly at config load.
    cfg_path = tmp_path / "store.toml"
    cfg_path.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
        'daemon_id = "st01"\n'
        "kubernetes = false\n"
        '[stores.pg]\nkind = "postgres"\nnamespace = "ns"\ntarget = "deploy/pg"\nuser = "u"\n'
        f'[apps.demo]\nrepository = {json.dumps(str(app_repo))}\npostgres = "pg"\n'
    )
    report = doctor.run_doctor(cfg_path)
    by_name = {check["name"]: check for check in report["checks"]}
    assert report["ok"] is False
    assert by_name["config"]["status"] == "fail"
    assert "kubernetes = false" in by_name["config"]["summary"]

    # Postgres docker store with missing docker fails stores check, and non-box daemon
    # gets the isolated install hint.
    cfg_path.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
        'daemon_id = "st01"\n'
        "kubernetes = false\n"
        '[stores.pg]\nkind = "postgres"\ncontainer = "pg-1"\nuser = "u"\n'
        f'[apps.demo]\nrepository = {json.dumps(str(app_repo))}\npostgres = "pg"\n'
    )
    report = doctor.run_doctor(cfg_path)
    by_name = {check["name"]: check for check in report["checks"]}
    assert report["ok"] is False
    assert by_name["apps"]["status"] == "ok"
    assert by_name["stores"]["status"] == "fail"
    assert "docker is missing" in by_name["stores"]["summary"]
    assert f"COBOX_CONFIG={cfg_path}" in by_name["daemon"]["next"]
    assert "isolated-serve.py" in by_name["daemon"]["next"]

    # Missing app repository fails clearly.
    missing_repo = tmp_path / "missing-repo"
    cfg_path.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
        'daemon_id = "st01"\n'
        f"repository = {json.dumps(str(missing_repo))}\n"
    )
    report = doctor.run_doctor(cfg_path)
    by_name = {check["name"]: check for check in report["checks"]}
    assert report["ok"] is False
    assert by_name["apps"]["status"] == "fail"
    assert "missing directory" in by_name["apps"]["summary"]


def test_cobox_doctor_checks_daemon_identity_match(tmp_path, monkeypatch):
    _mock_host(
        monkeypatch,
        cpus=8,
        mem_gib=16,
        systemd_available=True,
        linger_state="yes",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)

    cfg_path = tmp_path / "id.toml"
    cfg_path.write_text(f'state_dir = {json.dumps(str(tmp_path / "state"))}\ndaemon_id = "a123"\n')

    class FakeClient:
        def __init__(self, *a, **k):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

        def get(self, path):
            assert path == "/api/version"
            return httpx.Response(
                200,
                json={"daemon_id": "other", "code_version": "abc"},
                request=httpx.Request("GET", "http://127.0.0.1:8770/api/version"),
            )

    monkeypatch.setattr(doctor.httpx, "Client", FakeClient)
    report = doctor.run_doctor(cfg_path)
    by_name = {check["name"]: check for check in report["checks"]}
    assert report["ok"] is False
    assert by_name["daemon"]["status"] == "fail"
    assert "a123" in by_name["daemon"]["summary"]
    assert "other" in by_name["daemon"]["summary"]


@pytest.mark.parametrize(
    ("rel_dir", "expected_next"),
    [
        (".local/share/uv/tools/cobox", "uv tool uninstall cobox"),
        (".local/share/pipx/venvs/cobox", "pipx uninstall cobox"),
    ],
)
def test_doctor_warns_on_stray_uv_tool_or_pipx_install(
    tmp_path, monkeypatch, rel_dir, expected_next
):
    home = tmp_path / "home-stray"
    (home / rel_dir / "bin").mkdir(parents=True)
    stray_bin = home / rel_dir / "bin" / "cobox"
    stray_bin.write_text("#!/bin/sh\n")
    stray_bin.chmod(0o755)
    local_bin = home / ".local/bin"
    local_bin.mkdir(parents=True)
    (local_bin / "cobox").symlink_to(stray_bin)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("UV_TOOL_DIR", raising=False)
    monkeypatch.delenv("PIPX_HOME", raising=False)
    monkeypatch.delenv("PIPX_LOCAL_VENVS", raising=False)

    _mock_host(
        monkeypatch,
        cpus=8,
        mem_gib=16,
        systemd_available=True,
        linger_state="yes",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)
    monkeypatch.setattr(
        doctor,
        "_check_daemon",
        lambda cfg, url=None, install_next="cobox install": doctor._check("daemon", "ok", "ok"),
    )

    cfg_path = tmp_path / "cobox.toml"
    cfg_path.write_text(f'state_dir = {json.dumps(str(tmp_path / "state"))}\ndaemon_id = "d123"\n')
    report = doctor.run_doctor(cfg_path)
    by_name = {check["name"]: check for check in report["checks"]}
    assert report["ok"] is True
    assert report["status"] == "warn"
    assert "install" in by_name
    assert by_name["install"]["status"] == "warn"
    assert expected_next in by_name["install"]["next"]


def test_doctor_and_init_give_actionable_non_systemd_hints(tmp_path, monkeypatch) -> None:
    # 1. Both systemctl and loginctl missing (minimal Linux container).
    _mock_host(
        monkeypatch,
        cpus=4,
        mem_gib=8,
        systemd_available=False,
        systemd_state="missing",
        linger_state="unknown",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)
    monkeypatch.setattr(
        doctor,
        "_check_daemon",
        lambda cfg, url=None, install_next="cobox install": doctor._check("daemon", "warn", "down"),
    )

    cfg_path = tmp_path / "non-systemd.toml"
    init_result = doctor.init_config(cfg_path)
    content = cfg_path.read_text()
    assert content.startswith("# cobox configuration generated by `cobox init`.\n")
    assert len(init_result["next"]) == 1
    assert "doctor" in init_result["next"][0]
    assert "systemd --user" in init_result["next"][0]
    assert not any(step.endswith("install") for step in init_result["next"])

    report = doctor.run_doctor(cfg_path)
    by_name = {check["name"]: check for check in report["checks"]}
    assert by_name["systemd_user"]["status"] == "fail"
    assert "systemd --user" in by_name["systemd_user"]["next"]
    assert "loginctl enable-linger" not in by_name["systemd_user"]["next"]
    assert "XDG_RUNTIME_DIR" not in by_name["systemd_user"]["next"]
    assert by_name["linger"]["status"] == "warn"
    assert "loginctl enable-linger" not in by_name["linger"]["next"]

    # 2. systemctl present on PATH, but bus unavailable and loginctl missing.
    _mock_host(
        monkeypatch,
        cpus=4,
        mem_gib=8,
        systemd_available=False,
        systemd_state="unavailable",
        linger_state="unknown",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    report_no_loginctl = doctor.run_doctor(cfg_path)
    by_name2 = {check["name"]: check for check in report_no_loginctl["checks"]}
    assert by_name2["systemd_user"]["status"] == "fail"
    assert "XDG_RUNTIME_DIR" in by_name2["systemd_user"]["next"]
    assert "systemctl --user status" in by_name2["systemd_user"]["next"]
    assert "loginctl enable-linger" not in by_name2["systemd_user"]["next"]
    assert "loginctl enable-linger" not in by_name2["linger"]["next"]


def test_doctor_scopes_docker_and_storage_checks_to_configured_features(
    tmp_path: Path, monkeypatch
) -> None:
    from cobox.core import ownership

    _mock_host(
        monkeypatch,
        cpus=8,
        mem_gib=16,
        systemd_available=True,
        linger_state="yes",
        tools={"git": "/usr/bin/git", "docker": "/usr/bin/docker", "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)
    monkeypatch.setattr(
        doctor,
        "_check_daemon",
        lambda cfg, url=None, install_next="cobox install": doctor._check("daemon", "ok", "ok"),
    )
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(doctor, "_observed_bridge_prefixes", lambda _bin: [16])
    monkeypatch.setattr(doctor, "DOCKER_DAEMON_JSON", tmp_path / "missing-daemon.json")

    # 1. Admission-only mode (0 apps, default [storage]): omits `docker`, reports `storage` ok.
    zero_cfg = tmp_path / "zero.toml"
    zero_cfg.write_text(f"state_dir = {json.dumps(str(tmp_path / 's0'))}\ndaemon_id = 'z001'\n")
    report = doctor.run_doctor(zero_cfg)
    by_name = {c["name"]: c for c in report["checks"]}
    assert "docker" not in by_name
    assert by_name["storage"]["status"] == "ok"
    assert by_name["storage"]["summary"] == "volume fixtures unused (admission-only mode)"
    assert by_name["storage"]["next"] is None
    assert by_name["storage"]["details"]["in_use"] is False
    assert report["status"] == "ok"

    # 2. Host app with declarative processes and no volumes: omits `docker`, reports `storage` ok.
    host_repo = tmp_path / "host-app"
    (host_repo / ".git").mkdir(parents=True)
    (host_repo / "cobox.yaml").write_text(
        "schema: 1\napp: hostapp\nruntime: host\nprocesses:\n  web:\n    command: [true]\n"
    )
    host_cfg = tmp_path / "host.toml"
    host_cfg.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 's1'))}\n"
        'daemon_id = "h001"\n'
        f"[apps.hostapp]\nrepository = {json.dumps(str(host_repo))}\n"
    )
    host_report = doctor.run_doctor(host_cfg)
    host_checks = {c["name"]: c for c in host_report["checks"]}
    assert "docker" not in host_checks
    assert host_checks["storage"]["status"] == "ok"
    assert (
        host_checks["storage"]["summary"]
        == "volume fixtures unused (no configured app declares volumes)"
    )
    assert host_checks["storage"]["details"]["in_use"] is False

    # 3. Explicit [storage] override (e.g. driver = "copy") even with 0 apps checks storage & warns.
    copy_cfg = tmp_path / "copy.toml"
    copy_cfg.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 's2'))}\n"
        'daemon_id = "c001"\n'
        '[storage]\ndriver = "copy"\n'
    )
    copy_report = doctor.run_doctor(copy_cfg)
    copy_checks = {c["name"]: c for c in copy_report["checks"]}
    assert "docker" not in copy_checks
    assert copy_checks["storage"]["status"] == "warn"
    assert copy_checks["storage"]["next"] == "cobox init --cow-image"

    # 4. Container app with volumes: runs BOTH `docker` (with operator-only caveat) and `storage`.
    ctr_repo = tmp_path / "ctr-app"
    (ctr_repo / ".git").mkdir(parents=True)
    (ctr_repo / "cobox.yaml").write_text(
        "schema: 1\napp: ctrapp\nruntime: container\n"
        "volumes:\n  data:\n    mount: /data\n"
        "services:\n  web:\n    image: alpine:latest\n"
    )
    ctr_cfg = tmp_path / "ctr.toml"
    ctr_cfg.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 's3'))}\n"
        'daemon_id = "t001"\n'
        f"[apps.ctrapp]\nrepository = {json.dumps(str(ctr_repo))}\n"
    )
    ctr_report = doctor.run_doctor(ctr_cfg)
    ctr_checks = {c["name"]: c for c in ctr_report["checks"]}
    assert "docker" in ctr_checks
    assert ctr_checks["docker"]["status"] == "warn"
    assert "(operator only on a shared host)" in ctr_checks["docker"]["next"]
    assert ctr_checks["storage"]["status"] == "warn"

    # 5. Custom adapter app (volumes unknown until adapter runs) triggers storage check.
    adapter_repo = tmp_path / "adapter-app"
    (adapter_repo / ".git").mkdir(parents=True)
    (adapter_repo / "cobox.yaml").write_text(
        "schema: 1\napp: adapp\nruntime: host\nadapter: [python3, adapter.py]\n"
    )
    adapter_cfg = tmp_path / "adapter.toml"
    adapter_cfg.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 's4'))}\n"
        'daemon_id = "a001"\n'
        f"[apps.adapp]\nrepository = {json.dumps(str(adapter_repo))}\n"
    )
    adapter_checks = {c["name"]: c for c in doctor.run_doctor(adapter_cfg)["checks"]}
    assert adapter_checks["storage"]["status"] == "warn"

    # 6. Unreadable / malformed cobox.yaml counts as volumes in use.
    broken_repo = tmp_path / "broken-app"
    (broken_repo / ".git").mkdir(parents=True)
    (broken_repo / "cobox.yaml").write_text(":\n  - [bad yaml\n")
    broken_cfg = tmp_path / "broken-app.toml"
    broken_cfg.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 's5'))}\n"
        'daemon_id = "b001"\n'
        f"[apps.bad]\nrepository = {json.dumps(str(broken_repo))}\n"
    )
    broken_checks = {c["name"]: c for c in doctor.run_doctor(broken_cfg)["checks"]}
    assert broken_checks["storage"]["status"] == "warn"


def test_doctor_systemd_degraded_explains_usability(tmp_path: Path, monkeypatch) -> None:
    _mock_host(
        monkeypatch,
        cpus=4,
        mem_gib=8,
        systemd_available=True,
        systemd_state="degraded",
        linger_state="yes",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)
    monkeypatch.setattr(
        doctor,
        "_check_daemon",
        lambda cfg, url=None, install_next="cobox install": doctor._check("daemon", "ok", "ok"),
    )
    cfg = tmp_path / "deg.toml"
    cfg.write_text(f"state_dir = {json.dumps(str(tmp_path / 's'))}\ndaemon_id = 'd001'\n")

    report = doctor.run_doctor(cfg)
    by_name = {c["name"]: c for c in report["checks"]}
    assert by_name["systemd_user"]["status"] == "ok"
    assert by_name["systemd_user"]["next"] is None
    assert by_name["systemd_user"]["summary"] == (
        "systemd --user is degraded (usable; a user unit failed, see `systemctl --user --failed`)"
    )


def test_init_and_doctor_use_uvx_invocation_for_bootstrap_hints(
    tmp_path: Path, monkeypatch
) -> None:
    uvx_cmd = 'uvx --isolated --from "git+https://github.com/Ascending-AI/cobox@main" cobox'
    monkeypatch.setattr(doctor, "install_invocation", lambda: uvx_cmd)
    _mock_host(
        monkeypatch,
        cpus=4,
        mem_gib=8,
        systemd_available=True,
        linger_state="yes",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    monkeypatch.setattr(doctor, "missing_tools", lambda path, cfg: [])
    monkeypatch.setattr(doctor, "preflight_fork_tool", lambda path, cfg: None)

    target = tmp_path / "cfg.toml"
    result = doctor.init_config(target)
    assert result["next"][0] == f"COBOX_CONFIG={target} {uvx_cmd} install"
    assert result["next"][1] == f"cobox doctor --config {target}"

    with pytest.raises(doctor.InitRefused) as err:
        doctor.init_config(target)
    assert f"`{uvx_cmd} init --force --config {target}`" in err.value.next_command
    assert f"`{uvx_cmd} doctor --config {target}`" in err.value.next_command

    # Doctor on missing config and unreachable daemon uses uvx invocation.
    missing = tmp_path / "missing.toml"
    monkeypatch.setattr(
        doctor,
        "_check_daemon",
        lambda cfg, url=None, install_next=None: doctor._check(
            "daemon", "warn", "down", next_step=install_next
        ),
    )
    report = doctor.run_doctor(missing)
    by_name = {c["name"]: c for c in report["checks"]}
    assert by_name["config"]["next"] == f"{uvx_cmd} init --config {missing}"
    assert by_name["daemon"]["next"] == f"COBOX_CONFIG={missing} {uvx_cmd} install"

    # Without systemd --user, single step uses uvx invocation for both doctor and install.
    _mock_host(
        monkeypatch,
        cpus=4,
        mem_gib=8,
        systemd_available=False,
        systemd_state="unavailable",
        linger_state="unknown",
        tools={"git": "/usr/bin/git", "docker": None, "podman": None, "kubectl": None},
    )
    no_sd = doctor.init_config(tmp_path / "nosd.toml")
    assert len(no_sd["next"]) == 1
    assert no_sd["next"][0].startswith(f"{uvx_cmd} doctor ")
    assert f"`{uvx_cmd} install`" in no_sd["next"][0]


def test_html_dashboard_uses_active_jobs_label(tmp_path: Path) -> None:
    from conftest import copy_template_db

    cfg = _zero_app_config(tmp_path)
    copy_template_db(cfg.database_path)
    ledger = Ledger(Database(cfg.database_path), config=cfg)
    discovery = Discovery(cfg)
    snapshot = lambda: MachineSnapshot(  # noqa: E731
        load1=0.5,
        cores=8,
        mem_available_bytes=12 * 1024**3,
        pg_client_backends=None,
        pg_max_connections=None,
        stores=(),
    )
    jobs = JobManager(ledger, cfg, hooks=DeploymentHooks(ledger), snapshot=snapshot)
    app = create_app(cfg, ledger, discovery, jobs, start_reconciler=False, start_admission=False)

    with TestClient(app) as client:
        html = client.get("/").text
        assert "active jobs:" in html
        assert "slot-holding jobs" not in html
        status_json = client.get("/api/status").json()
        assert "jobs_slot_holding" in status_json
