"""Unit tests for pure `cobox` public surfaces, stamps, launchers, and manifests."""

from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import config_defaults

from cobox import cli, openapi
from cobox.core import config as cfg_mod
from cobox.core import doctor, install, models, ownership, runtimes, units
from cobox.hangar import git_worktree, reclaim, unclaimed
from cobox.hangar.app import AppContractError, read_manifest, read_manifest_at
from cobox.tower import jobs


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            *args,
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def test_env_get_reads_cobox_only(monkeypatch) -> None:
    monkeypatch.delenv("COBOX_URL", raising=False)
    monkeypatch.delenv("OTHER_URL", raising=False)
    assert cfg_mod.env_get("URL", "default") == "default"

    monkeypatch.setenv("OTHER_URL", "http://127.0.0.1:9001")
    assert cfg_mod.env_get("URL", "default") == "default"

    monkeypatch.setenv("COBOX_URL", "http://127.0.0.1:9002")
    assert cfg_mod.env_get("URL") == "http://127.0.0.1:9002"

    monkeypatch.delenv("COBOX_OWNER", raising=False)
    monkeypatch.setenv("OTHER_OWNER", "ignored-user")
    assert models.default_owner() != "ignored-user"
    monkeypatch.setenv("COBOX_OWNER", "cobox-user")
    assert models.default_owner() == "cobox-user"


def test_config_and_state_resolution_uses_cobox_paths(tmp_path: Path, monkeypatch) -> None:
    home = tmp_path / "fresh-home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("COBOX_CONFIG", raising=False)

    assert cfg_mod.config_path() == home / ".config/cobox/config.toml"
    fresh = cfg_mod.load_config(create=False)
    assert fresh.state_dir == home / ".local/state/cobox"
    assert fresh.database_path == home / ".local/state/cobox/cobox.db"
    assert fresh.require_daemon_id() == "box"
    assert units.unit_name(fresh, "job") == "cobox-job"

    explicit_cobox = tmp_path / "explicit-cobox.toml"
    monkeypatch.setenv("COBOX_CONFIG", str(explicit_cobox))
    assert cfg_mod.config_path() == explicit_cobox


def test_legacy_fork_stamp_names_rejects_builtin_cobox_marker(tmp_path: Path) -> None:
    cfg = tmp_path / "cobox-owner.toml"
    cfg.write_text('legacy_fork_stamp_names = ["cobox-owner.json"]\n')
    with pytest.raises(ValueError, match="already a built-in ownership stamp filename"):
        cfg_mod.load_config(cfg, create=False)


def test_manifest_discovery_requires_cobox_yaml(tmp_path: Path) -> None:
    repo = tmp_path / "app"
    repo.mkdir()
    _git(repo, "init", "-q")

    cobox_doc = "schema: 1\napp: coboxapp\nruntime: host\nadapter: [python3, adapter.py]\n"
    (repo / "cobox.yaml").write_text(cobox_doc)
    _git(repo, "add", "cobox.yaml")
    _git(repo, "commit", "-qm", "add cobox.yaml")
    sha_cobox = _git(repo, "rev-parse", "HEAD")

    m_wt = read_manifest(repo)
    assert m_wt.app == "coboxapp" and m_wt.filename == "cobox.yaml"
    m_git = read_manifest_at(repo, sha_cobox)
    assert m_git.app == "coboxapp" and m_git.filename == "cobox.yaml"

    # Without cobox.yaml, manifest reading fails fast.
    (repo / "cobox.yaml").unlink()
    with pytest.raises(AppContractError, match=r"has no cobox\.yaml"):
        read_manifest(repo)

    # doctor._container_apps detects runtime: container in cobox.yaml.
    ctr_repo = tmp_path / "ctr-app"
    ctr_repo.mkdir()
    (ctr_repo / "cobox.yaml").write_text(
        "schema: 1\napp: ctrapp\nruntime: container\nadapter: [python3, adapter.py]\n"
    )
    cfg = config_defaults(repository=ctr_repo)
    assert doctor._container_apps(cfg) == ["ctrapp"]


def test_fork_volume_docker_and_k8s_cobox_stamps(
    config, ledger, app_repo, tmp_path: Path, monkeypatch
) -> None:
    dep = ledger.create_cobox_deployment(
        "expand", str(app_repo), "owner", revision="HEAD", unit_name="cobox-expand", app_contract=1
    )
    # 1. Fork write produces cobox-owner.json; git_worktree.create writes cobox-owner.json.
    ownership.write_fork(config, dep, ledger=ledger)
    git_dir = Path(_git(app_repo, "rev-parse", "--absolute-git-dir"))
    assert (git_dir / "cobox-owner.json").is_file()
    ownership.check_fork(config, dep, "remove", ledger=ledger)
    entry = git_worktree.inspect_entry("fakeapp", "expand", app_repo)
    assert entry["error"] is None and json.loads(entry["stamp"])["daemon"] == "box"

    forks_root = tmp_path / "forks"
    wt_stamp = json.dumps(
        {"daemon": "box", "deployment": dep.uid, "instance": "wt1", "created": True}
    )
    wt_checkout = git_worktree.create(forks_root, app_repo, "fakeapp", "wt1", wt_stamp)
    wt_git_dir = Path(_git(wt_checkout, "rev-parse", "--absolute-git-dir"))
    assert (wt_git_dir / "cobox-owner.json").is_file()

    # Foreign daemon in cobox-owner.json is refused.
    (git_dir / "cobox-owner.json").write_text(
        json.dumps(
            {"daemon": "s999", "deployment": dep.uid, "instance": "expand", "created": False}
        )
    )
    with pytest.raises(ownership.NotOwned, match="owned by daemon s999"):
        ownership.check_fork(config, dep, "remove", ledger=ledger)

    # 2. Volume write produces cobox-owner.json and enforces foreign refusal.
    cow_root = tmp_path / "cow"
    cow_root.mkdir()
    wrapper = cow_root / "deployments" / dep.uid / "data"
    ownership.stamp_volume(
        config,
        wrapper,
        kind="deployment",
        volume="data",
        cow_root=cow_root,
        driver="copy",
        deployment=dep,
        ledger=ledger,
    )
    assert (wrapper / "cobox-owner.json").is_file()
    ownership.check_volume(
        config, wrapper, "drop", deployment=dep, volume="data", cow_root=cow_root, ledger=ledger
    )

    foreign_vol = json.loads((wrapper / "cobox-owner.json").read_text()) | {"daemon": "s999"}
    (wrapper / "cobox-owner.json").write_text(json.dumps(foreign_vol))
    with pytest.raises(ownership.NotOwned, match="owned by daemon s999"):
        ownership.check_volume(
            config, wrapper, "drop", deployment=dep, volume="data", cow_root=cow_root, ledger=ledger
        )

    # 3. Docker labels and Kubernetes namespace creation write cobox/* labels.
    cobox_labels = {
        "cobox/daemon": "box",
        "cobox/deployment": dep.uid,
        "cobox/managed-by": "cobox",
    }
    assert ownership.docker_labels("box", dep.uid) == cobox_labels
    assert ownership._docker_stamp(cobox_labels, kind="container c1").value == {
        "daemon": "box",
        "deployment": dep.uid,
        "managed_by": "cobox",
    }
    partial = ownership._docker_stamp(
        {"cobox/daemon": "box", "cobox/deployment": dep.uid}, kind="container c1"
    )
    assert partial.error and "cobox/managed-by=cobox" in partial.error

    ns_calls: list[dict] = []

    def fake_create_ns(argv, *, input_text=None, **_kw):
        ns_calls.append(json.loads(input_text))
        return subprocess.CompletedProcess(argv, 0, "", "")

    with monkeypatch.context() as mp:
        mp.setattr(ownership.shell, "run", fake_create_ns)
        ownership.create_namespace(config, dep, "ns-expand", ledger=ledger)
    assert ns_calls[0]["metadata"]["labels"] == {
        "cobox/daemon": "box",
        "cobox/deployment": dep.uid,
        "app.kubernetes.io/managed-by": "cobox",
    }

    # unclaimed.docker_networks lists cobox/managed-by=cobox networks.
    def fake_docker(argv, **_kw):
        if argv[:3] == ["docker", "network", "ls"]:
            assert "label=cobox/managed-by=cobox" in argv
            return subprocess.CompletedProcess(argv, 0, "net-cobox\n", "")
        if argv[:3] == ["docker", "network", "inspect"]:
            return subprocess.CompletedProcess(argv, 0, json.dumps([{"Labels": cobox_labels}]), "")
        raise AssertionError(argv)

    monkeypatch.setattr(unclaimed.shell, "run", fake_docker)
    monkeypatch.setattr(ownership.shell, "run", fake_docker)
    found = unclaimed.docker_networks([])
    assert [r.name for r in found] == ["net-cobox"]


def test_units_read_stamp_and_job_strips_cobox_stamp_vars(config, ledger, monkeypatch) -> None:
    def fake_cobox_only(argv, **_kw):
        return subprocess.CompletedProcess(
            argv, 0, "COBOX_DAEMON_ID=box COBOX_DEPLOYMENT_UID=u1\n", ""
        )

    monkeypatch.setattr(units.shell, "run", fake_cobox_only)
    ok = units.read_stamp("test.service")
    assert ok.value == {"daemon": "box", "deployment": "u1"}

    job = jobs.submit_job(
        ledger,
        config,
        job_class="other",
        owner="tester",
        argv=["true"],
        env={
            "COBOX_DAEMON_ID": "spoof",
            "COBOX_DEPLOYMENT_UID": "spoof",
            "SAFE_VAR": "1",
        },
    )
    env_text = Path(job.log_path or "").with_suffix(".env").read_text()
    assert 'SAFE_VAR="1"' in env_text
    assert "spoof" not in env_text


def test_cobox_install_launchers(tmp_path: Path, monkeypatch) -> None:
    fresh_home = tmp_path / "fresh"
    fresh_home.mkdir()
    monkeypatch.setenv("HOME", str(fresh_home))
    monkeypatch.delenv("COBOX_CONFIG", raising=False)
    fresh_data = fresh_home / ".local/state/cobox"
    fresh_data.mkdir(parents=True)
    install._install_launchers(fresh_data)
    bin_dir = fresh_home / ".local/bin"
    assert (bin_dir / "cobox").is_symlink()
    assert (bin_dir / "cobox-repair").is_symlink()
    assert "-m cobox" in (fresh_data / "cobox").read_text()
    repair_script = (fresh_data / "cobox-repair").read_text()
    assert "systemctl --user restart cobox.service" in repair_script
    assert "COBOX_CONFIG" in repair_script


def test_cli_prog_version_and_openapi_title(monkeypatch, capsys) -> None:
    monkeypatch.setattr(sys, "argv", ["/usr/local/bin/cobox", "--version"])
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["--version"])
    assert exit_info.value.code == 0
    assert capsys.readouterr().out.startswith("cobox ")

    assert cli.parser().prog == "cobox"
    assert json.loads(openapi.generate())["info"]["title"] == "cobox"


def test_defaults_toml_uses_cobox_state_dir(tmp_path: Path, monkeypatch) -> None:
    raw = cfg_mod._default_values()
    assert raw["state_dir"] == "~/.local/state/cobox"
    assert cfg_mod.load_defaults().state_dir == Path("~/.local/state/cobox").expanduser()

    home = tmp_path / "fresh"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("COBOX_CONFIG", raising=False)
    fresh = cfg_mod.load_config(create=False)
    assert fresh.state_dir == home / ".local/state/cobox"
    assert fresh.database_path == home / ".local/state/cobox/cobox.db"


def test_fork_volume_and_k8s_takeover_updates_cobox_stamps(
    app_repo, tmp_path: Path, monkeypatch
) -> None:
    git_dir = Path(_git(app_repo, "rev-parse", "--absolute-git-dir"))
    dep = SimpleNamespace(
        uid="uid-takeover",
        instance="take1",
        checkout_path=str(app_repo),
        taken_from_daemon="d123",
    )
    old_fork = {
        "daemon": "d123",
        "deployment": "uid-takeover",
        "instance": "take1",
        "created": True,
    }
    (git_dir / "cobox-owner.json").write_text(json.dumps(old_fork) + "\n")
    reclaim._fork(dep, "box", lambda: None)
    assert json.loads((git_dir / "cobox-owner.json").read_text())["daemon"] == "box"
    assert ownership.read_fork(app_repo).daemon == "box"

    cow_root = tmp_path / "cow"
    wrapper = cow_root / "deployments" / "uid-takeover" / "data"
    wrapper.mkdir(parents=True)
    old_vol = {
        "daemon": "d123",
        "deployment": "uid-takeover",
        "kind": "deployment",
        "volume": "data",
        "cow_root": str(cow_root.resolve()),
        "driver": "copy",
    }
    (wrapper / "cobox-owner.json").write_text(json.dumps(old_vol) + "\n")
    ownership.replace_volume_stamp_for_takeover(
        wrapper, dep, "box", lambda: None, cow_root=cow_root
    )
    assert json.loads((wrapper / "cobox-owner.json").read_text())["daemon"] == "box"
    assert ownership.read_volume_stamp(wrapper, cow_root=cow_root).daemon == "box"

    patches: list[list[dict]] = []

    def fake_run(argv, **_kw):
        if argv[:3] == ["kubectl", "get", "namespace"]:
            return subprocess.CompletedProcess(
                argv,
                0,
                json.dumps(
                    {
                        "metadata": {
                            "labels": {"cobox/daemon": "d123", "cobox/deployment": "uid-takeover"},
                            "resourceVersion": "99",
                        }
                    }
                ),
                "",
            )
        if argv[:3] == ["kubectl", "patch", "namespace"]:
            patches.append(json.loads(argv[-1]))
            return subprocess.CompletedProcess(argv, 0, "", "")
        raise AssertionError(argv)

    monkeypatch.setattr(ownership.shell, "run", fake_run)
    monkeypatch.setattr(runtimes.shell, "run", fake_run)
    anchors = runtimes.KUBERNETES.read_anchors("ns-cobox")
    runtimes.KUBERNETES.take_over_anchor(dep, anchors[0], "box")
    assert patches == [
        [
            {"op": "test", "path": "/metadata/resourceVersion", "value": "99"},
            {"op": "test", "path": "/metadata/labels/cobox~1daemon", "value": "d123"},
            {"op": "test", "path": "/metadata/labels/cobox~1deployment", "value": "uid-takeover"},
            {"op": "replace", "path": "/metadata/labels/cobox~1daemon", "value": "box"},
        ]
    ]


def test_orphan_unit_reporting_scans_cobox_units(config, ledger, monkeypatch) -> None:
    listed_argvs: list[list[str]] = []

    def fake_run(argv, **_kw):
        listed_argvs.append(list(argv))
        return subprocess.CompletedProcess(
            argv,
            0,
            (
                "cobox-other-orphan1.service loaded active running\n"
                "cobox-supervisor-demo.service loaded active running\n"
                "unrelated.service loaded active running\n"
            ),
            "",
        )

    from cobox.hangar.hooks import DeploymentHooks

    monkeypatch.setattr(jobs.shell, "run", fake_run)
    manager = jobs.JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    manager._report_orphan_units()
    assert listed_argvs and "cobox-*.service" in listed_argvs[0]
    subjects = sorted(ev.subject for ev in ledger.list_events() if ev.kind == "job.orphaned_unit")
    assert subjects == ["cobox-other-orphan1", "cobox-supervisor-demo"]


def test_remove_fork_marker_checks_ownership_per_file_and_preserves_foreign_legacy_stamp(
    config, ledger, app_repo
) -> None:
    cfg = replace(config, legacy_fork_stamp_names=("legacy-stamp",))
    dep = ledger.create_cobox_deployment(
        "rmchk", str(app_repo), "owner", revision="HEAD", unit_name="cobox-rmchk", app_contract=1
    )
    git_dir = Path(_git(app_repo, "rev-parse", "--absolute-git-dir"))
    own = {"daemon": cfg.require_daemon_id(), "deployment": dep.uid, "instance": "rmchk"}
    foreign = {"daemon": "s999", "deployment": "other-uid", "instance": "rmchk"}

    (git_dir / "cobox-owner.json").write_text(json.dumps(own) + "\n")
    (git_dir / "legacy-stamp").write_text(json.dumps(foreign) + "\n")
    ownership.remove_fork_marker(cfg, dep, ledger=ledger)
    assert not (git_dir / "cobox-owner.json").exists()
    assert json.loads((git_dir / "legacy-stamp").read_text()) == foreign

    with pytest.raises(ownership.NotOwned, match="owned by daemon s999"):
        ownership.remove_fork_marker(cfg, dep, ledger=ledger)
    assert json.loads((git_dir / "legacy-stamp").read_text()) == foreign


def test_qdrant_takeover_updates_cobox_metadata_key(config, ledger, monkeypatch) -> None:
    from contextlib import nullcontext

    stored_metadata: dict = {
        "cobox": {"daemon": "d123", "deployment": "uid-q1", "instance": "q1"},
        "custom": "keep-me",
    }
    patches: list[dict] = []

    def fake_qdrant(client, method, path, *, json=None):
        if method == "GET" and path == "/collections":
            return {"collections": [{"name": "col-q1"}]}
        if method == "GET" and path == "/collections/col-q1":
            return {"config": {"metadata": dict(stored_metadata)}}
        if method == "PATCH" and path == "/collections/col-q1":
            patches.append(json)
            stored_metadata.update(json["metadata"])
            return {}
        raise AssertionError(f"unexpected qdrant call: {method} {path}")

    monkeypatch.setattr(reclaim, "_require_dead", lambda *args, **kwargs: None)
    monkeypatch.setattr(reclaim, "_namespace", lambda *args, **kwargs: None)
    monkeypatch.setattr(reclaim, "_fork", lambda *args, **kwargs: None)
    monkeypatch.setattr(reclaim, "database_existence", lambda *args, **kwargs: [])
    monkeypatch.setattr(reclaim, "qdrant_shared_client", lambda _cfg: nullcontext(object()))
    monkeypatch.setattr(reclaim, "qdrant_request", fake_qdrant)
    monkeypatch.setattr(
        "cobox.hangar.qdrant_memory.collection_names", lambda _client, _q: ["col-q1"]
    )
    dep = SimpleNamespace(
        uid="uid-q1",
        instance="q1",
        taken_from_daemon="d123",
        app="",
        postgres_store="",
        qdrant_store="",
        databases={},
        volumes={},
        qdrant="col-q1",
    )
    reclaim._restamp(config, ledger, dep)

    assert len(patches) == 1
    assert patches[0]["metadata"]["cobox"]["daemon"] == "box"
    assert patches[0]["metadata"]["custom"] == "keep-me"
    decoded = ownership.decode(stored_metadata, envelope=True)
    assert decoded.daemon == "box"
    assert decoded.error is None
