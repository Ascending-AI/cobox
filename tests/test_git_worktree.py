"""Unit tests for the built-in git-worktree fork backend and generic external fork-tool contract."""

from __future__ import annotations

import json
import subprocess
from dataclasses import replace
from pathlib import Path

import pytest

from cobox.core import ownership
from cobox.core.config import App
from cobox.hangar import fork_tools, git_worktree, unclaimed
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner, ProvisionError


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _worktree_case(config, ledger, app_repo, *, forks_dir: Path | None = None):
    cfg = replace(config, repository=app_repo, forks_dir=forks_dir)
    ledger.config = cfg
    worker = Provisioner(cfg, ledger, Discovery(cfg))
    return cfg, ledger, worker


def test_git_worktree_create_stamp_list_and_remove_lifecycle(config, ledger, app_repo, tmp_path):
    cfg, ledger, worker = _worktree_case(config, ledger, app_repo)
    assert cfg.fork_tool == "git-worktree"

    # An unrelated worktree on the same repo must never be disturbed or pruned.
    bystander = tmp_path / "bystander-wt"
    _git(app_repo, "worktree", "add", "--detach", str(bystander), "HEAD")
    repo_head_before = _git(app_repo, "rev-parse", "HEAD")

    checkout = worker._fork_checkout("sample", "fakeapp")
    assert checkout == (cfg.forks_root / "fakeapp" / "sample").resolve()
    assert checkout.is_dir()
    assert _git(checkout, "status", "--porcelain") == ""

    git_dir = Path(_git(checkout, "rev-parse", "--absolute-git-dir"))
    assert git_dir != (app_repo / ".git").resolve()
    assert (git_dir / "cobox-owner.json").is_file()

    stamp = ownership.read_fork(checkout)
    assert not stamp.error and stamp.daemon == cfg.require_daemon_id()
    assert stamp.value["instance"] == "sample" and stamp.value["created"] is True

    # Read-only listing and lookup see the stamped fork without mutating anything.
    listed = git_worktree.list_forks(cfg.forks_root, "fakeapp")
    assert len(listed) == 1
    assert listed[0]["repo"] == "fakeapp"
    assert listed[0]["name"] == "sample"
    assert listed[0]["path"] == str(checkout)
    assert listed[0]["kind"] == "worktree"
    assert listed[0]["error"] is None
    assert json.loads(listed[0]["stamp"]) == stamp.value
    assert git_worktree.list_forks(cfg.forks_root, "other-app") == []
    assert git_worktree.lookup(cfg.forks_root, "fakeapp", "missing") is None

    # Record deployment, add an untracked file (like secrets.env), then remove via checked effect.
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=cfg.fork_tool,
    )
    row = ledger.get_deployment("sample")
    assert row.uid == stamp.value["deployment"]
    ownership.write_fork(cfg, row, ledger=ledger)
    ledger.clear_fork_intents("sample", "fakeapp", cfg.fork_tool)

    (checkout / "untracked-secrets.env").write_text("secret=1\n")
    worker._remove_fork("sample", "fakeapp")

    assert not checkout.exists()
    assert not git_dir.exists()
    assert git_worktree.lookup(cfg.forks_root, "fakeapp", "sample") is None
    assert bystander.is_dir()
    assert _git(app_repo, "rev-parse", "HEAD") == repo_head_before


def test_git_worktree_uses_configured_forks_dir_and_refuses_existing_path(
    config, ledger, app_repo, tmp_path
):
    custom_root = tmp_path / "custom-forks"
    cfg, _, worker = _worktree_case(config, ledger, app_repo, forks_dir=custom_root)

    checkout = worker._fork_checkout("sample", "fakeapp")
    assert checkout == (custom_root / "fakeapp" / "sample").resolve()

    # Second create at the same path refuses without touching the existing checkout.
    with pytest.raises(ProvisionError, match="already exists"):
        worker._fork_checkout("sample", "fakeapp")
    assert checkout.is_dir()


def test_git_worktree_remove_enforces_ownership_and_refuses_main_repo(config, ledger, app_repo):
    cfg, ledger, worker = _worktree_case(config, ledger, app_repo)
    checkout = worker._fork_checkout("sample", "fakeapp")
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=cfg.fork_tool,
    )
    marker = ownership.marker_path(checkout)
    original = json.loads(marker.read_text())

    # Foreign daemon stamp refuses removal.
    marker.write_text(json.dumps(original | {"daemon": "other"}))
    with pytest.raises(ownership.NotOwned, match="owned by daemon other"):
        worker._remove_fork("sample", "fakeapp")
    assert checkout.is_dir()

    # Mismatched incarnation refuses removal.
    marker.write_text(json.dumps(original | {"deployment": "wrong-uid"}))
    with pytest.raises(ownership.NotOwned, match="different incarnation"):
        worker._remove_fork("sample", "fakeapp")
    assert checkout.is_dir()

    # Missing stamp refuses removal.
    marker.unlink()
    with pytest.raises(ownership.NotOwned, match="carries no cobox stamp"):
        worker._remove_fork("sample", "fakeapp")
    assert checkout.is_dir()

    # Even a stamped main repository (not a linked worktree) is refused by git_worktree.remove.
    with pytest.raises(RuntimeError, match="main git repository, not a linked worktree"):
        git_worktree.remove(app_repo)
    assert app_repo.is_dir()


def test_git_worktree_recovers_interrupted_stamped_fork(config, ledger, app_repo):
    cfg, ledger, worker = _worktree_case(config, ledger, app_repo)
    checkout = worker._fork_checkout("sample", "fakeapp")
    [intent] = ledger.list_fork_intents()
    ledger.release_fork_intent(intent["id"])

    # Dry-run plans reclaim without deleting.
    dry = {"reclaim": []}
    fork_tools.recover(cfg, ledger, worker, dry, dry_run=True)
    assert len(dry["reclaim"]) == 1
    assert dry["reclaim"][0]["resource"] == f"fork {checkout}"
    assert checkout.is_dir() and ledger.list_fork_intents()

    # Real GC removes the worktree and clears the intent.
    real = {"reclaim": []}
    fork_tools.recover(cfg, ledger, worker, real, dry_run=False)
    assert len(real["reclaim"]) == 1
    assert not checkout.exists()
    assert not ledger.list_fork_intents()


def test_git_worktree_reports_unstamped_or_foreign_interrupted_fork_without_removing(
    config, ledger, app_repo
):
    cfg, ledger, worker = _worktree_case(config, ledger, app_repo)
    checkout = worker._fork_checkout("sample", "fakeapp")
    [intent] = ledger.list_fork_intents()
    ledger.release_fork_intent(intent["id"])

    # Remove the stamp so Cobox cannot prove ownership.
    ownership.marker_path(checkout).unlink()

    result = {"reclaim": []}
    fork_tools.recover(cfg, ledger, worker, result, dry_run=False)
    assert not result["reclaim"]
    assert checkout.is_dir()
    assert ledger.list_fork_intents()

    [entry] = unclaimed.interrupted_forks(cfg, ledger, [])
    assert "no cobox stamp" in entry["reason"]
    assert f"git -C {app_repo} worktree remove --force {checkout}" in entry["next"]
    assert "cobox forget sample" in entry["next"]


def test_git_worktree_confirmed_absence_clears_completed_intent(config, ledger, app_repo):
    cfg, ledger, worker = _worktree_case(config, ledger, app_repo)
    intent = ledger.record_fork_intent(
        "sample", "fakeapp", cfg.fork_tool, deployment_uid="uid-1", gated=True
    )
    ledger.release_fork_intent(intent)

    result = {"reclaim": []}
    fork_tools.recover(cfg, ledger, worker, result, dry_run=False)
    assert not result["reclaim"]
    assert not ledger.list_fork_intents()


def test_git_worktree_multi_app_forks_from_each_app_repository(config, ledger, app_repo, tmp_path):
    second_repo = tmp_path / "app-two"
    subprocess.run(["git", "clone", "-q", str(app_repo), str(second_repo)], check=True)
    cfg = replace(
        config,
        repository=None,
        apps={
            "alpha": App("alpha", app_repo),
            "beta": App("beta", second_repo),
        },
    )
    ledger.config = cfg
    worker = Provisioner(cfg, ledger, Discovery(cfg))

    a_checkout = worker._fork_checkout("inst-a", "alpha")
    b_checkout = worker._fork_checkout("inst-b", "beta")
    assert a_checkout == (cfg.forks_root / "alpha" / "inst-a").resolve()
    assert b_checkout == (cfg.forks_root / "beta" / "inst-b").resolve()
    assert (
        Path(_git(a_checkout, "rev-parse", "--git-common-dir")).resolve()
        == (app_repo / ".git").resolve()
    )
    assert (
        Path(_git(b_checkout, "rev-parse", "--git-common-dir")).resolve()
        == (second_repo / ".git").resolve()
    )


@pytest.mark.parametrize("bad", ["", ".", "..", "a/b", "a\\b", "a\x00b"])
def test_git_worktree_rejects_unsafe_path_segments(tmp_path, bad):
    with pytest.raises(ValueError, match="invalid"):
        git_worktree.fork_path(tmp_path, bad, "sample")
    with pytest.raises(ValueError, match="invalid"):
        git_worktree.fork_path(tmp_path, "fakeapp", bad)


def test_external_fork_tool_writing_cobox_owner_json_recovers_and_removes(
    config, ledger, app_repo, tmp_path
):
    """A generic external tool implementing the documented contract writes cobox-owner.json."""
    root = tmp_path / "ext-forks"
    root.mkdir()
    tool = tmp_path / "my-forker"
    tool.write_text(
        "#!/usr/bin/env python3\n"
        "import json, shutil, subprocess, sys\n"
        "from pathlib import Path\n"
        f"root = Path({str(root)!r}); repo = {str(app_repo)!r}\n"
        "args = sys.argv[1:]\n"
        "if args == ['help']:\n"
        "    print('fork --stamp TEXT APP INSTANCE; ls --json APP; rm APP INSTANCE')\n"
        "    sys.exit(0)\n"
        "if args[0] == 'fork' and args[1] == '--stamp' and len(args) == 5:\n"
        "    stamp, app, instance = args[2], args[3], args[4]\n"
        "    dest = root / app / instance\n"
        "    dest.parent.mkdir(parents=True, exist_ok=True)\n"
        "    subprocess.run(['git', 'clone', '-q', repo, str(dest)], check=True)\n"
        "    git_dir = Path(subprocess.check_output(\n"
        "        ['git', '-C', str(dest), 'rev-parse', '--absolute-git-dir'], text=True\n"
        "    ).strip())\n"
        "    (git_dir / 'cobox-owner.json').write_text(stamp)\n"
        "    print(dest, flush=True)\n"
        "    sys.exit(0)\n"
        "if args[:2] == ['ls', '--json'] and len(args) == 3:\n"
        "    app = args[2]\n"
        "    app_dir = root / app\n"
        "    rows = []\n"
        "    if app_dir.is_dir():\n"
        "        for p in sorted(app_dir.iterdir()):\n"
        "            f = p / '.git' / 'cobox-owner.json'\n"
        "            rows.append(dict(repo=app, name=p.name, path=str(p), kind='clone',\n"
        "                             stamp=f.read_text() if f.exists() else None, error=None))\n"
        "    print(json.dumps({'forks': rows}))\n"
        "    sys.exit(0)\n"
        "if args[0] == 'rm' and len(args) == 3:\n"
        "    shutil.rmtree(root / args[1] / args[2])\n"
        "    sys.exit(0)\n"
        "sys.exit(2)\n"
    )
    tool.chmod(0o755)
    cfg = replace(config, fork_tool=str(tool), repository=app_repo)
    ledger.config = cfg
    worker = Provisioner(cfg, ledger, Discovery(cfg))

    checkout = worker._fork_checkout("sample", "fakeapp")
    assert (checkout / ".git" / "cobox-owner.json").is_file()

    # Recovery works via ls --json + cobox-owner.json readback.
    [intent] = ledger.list_fork_intents()
    ledger.release_fork_intent(intent["id"])
    reclaimed = {"reclaim": []}
    fork_tools.recover(cfg, ledger, worker, reclaimed, dry_run=False)
    assert len(reclaimed["reclaim"]) == 1
    assert not checkout.exists()
    assert not ledger.list_fork_intents()


def test_recorded_external_fork_tool_removes_via_recorded_tool_when_default_is_git_worktree(
    config, ledger, app_repo, tmp_path
):
    """Switching box default to git-worktree keeps removing recorded external-tool deployments."""
    removed: list[list[str]] = []
    forktool_checkout = tmp_path / "forktool-fork"
    subprocess.run(["git", "clone", "-q", str(app_repo), str(forktool_checkout)], check=True)
    cfg = replace(config, fork_tool="git-worktree", repository=app_repo)
    ledger.config = cfg
    ledger.record_provision_checkout(
        "recorded-ext",
        None,
        forktool_checkout,
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool="forktool",
    )
    row = ledger.get_deployment("recorded-ext")
    git_dir = Path(_git(forktool_checkout, "rev-parse", "--absolute-git-dir"))
    (git_dir / "cobox-owner.json").write_text(
        json.dumps(
            dict(
                daemon=cfg.require_daemon_id(),
                deployment=row.uid,
                instance="recorded-ext",
                created=True,
            )
        )
    )
    assert ownership.read_fork(forktool_checkout).value["deployment"] == row.uid

    fork_tools.remove(cfg, ledger, row, lambda argv, **kw: removed.append(argv) or "")
    assert removed == [["forktool", "rm", "fakeapp", "recorded-ext"]]


def test_git_worktree_refuses_symlinks_in_create_lookup_list_and_remove(app_repo, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    forks_root = tmp_path / "forks"
    forks_root.mkdir()

    # 1. Symlinked <forks_root>/<app> directory must be refused everywhere and fail closed.
    app_link = forks_root / "fakeapp"
    app_link.symlink_to(outside)
    with pytest.raises(RuntimeError, match="symlink; refusing to follow"):
        git_worktree.create(forks_root, app_repo, "fakeapp", "sample", '{"created": true}')
    looked = git_worktree.lookup(forks_root, "fakeapp", "sample")
    assert looked is not None and looked["stamp"] is None and "symlink" in (looked["error"] or "")
    listed = git_worktree.list_forks(forks_root, "fakeapp")
    assert (
        len(listed) == 1 and listed[0]["stamp"] is None and "symlink" in (listed[0]["error"] or "")
    )
    app_link.unlink()

    # 2. Symlinked <forks_root>/<app>/<instance> entry pointing to a real worktree must fail closed.
    real_checkout = git_worktree.create(
        forks_root, app_repo, "fakeapp", "real", '{"daemon": "box", "created": true}'
    )
    evil_link = forks_root / "fakeapp" / "evil"
    evil_link.symlink_to(real_checkout)
    looked_evil = git_worktree.lookup(forks_root, "fakeapp", "evil")
    assert (
        looked_evil is not None
        and looked_evil["stamp"] is None
        and "symlink" in (looked_evil["error"] or "")
    )
    entries = {item["name"]: item for item in git_worktree.list_forks(forks_root, "fakeapp")}
    assert entries["evil"]["stamp"] is None and "symlink" in (entries["evil"]["error"] or "")
    with pytest.raises(RuntimeError, match="symlink; refusing to follow"):
        git_worktree.remove(evil_link)
    assert real_checkout.is_dir()

    # 2b. Symlinked <forks_root>/<app> parent containing a real linked worktree must be refused.
    escaped_root = tmp_path / "escaped-forks"
    escaped_root.mkdir()
    outside_worktree = git_worktree.create(
        outside, app_repo, "outer", "real", '{"daemon": "box", "created": true}'
    )
    (escaped_root / "fakeapp").symlink_to(outside / "outer")
    with pytest.raises(RuntimeError, match="symlink; refusing to follow"):
        git_worktree.remove(escaped_root / "fakeapp" / "real", forks_root=escaped_root)
    assert outside_worktree.is_dir()

    # 3. Non-toplevel subdirectory inside a worktree must be refused by remove().
    subdir = real_checkout / "nested"
    subdir.mkdir()
    with pytest.raises(RuntimeError, match="not the worktree root"):
        git_worktree.remove(subdir)
    assert real_checkout.is_dir()


def test_git_worktree_recovery_honors_recorded_checkout_path_after_forks_dir_change(
    config, ledger, app_repo, tmp_path
):
    cfg, ledger, worker = _worktree_case(config, ledger, app_repo)
    checkout = worker._fork_checkout("sample", "fakeapp")
    [intent] = ledger.list_fork_intents()
    ledger.release_fork_intent(intent["id"])

    # Switch forks_dir to a new empty location; recovery must still inspect the recorded path
    # rather than concluding the fork is absent and silently clearing the intent.
    moved_cfg = replace(cfg, forks_dir=tmp_path / "new-forks-dir")
    ledger.config = moved_cfg
    moved_worker = Provisioner(moved_cfg, ledger, Discovery(moved_cfg))

    item = fork_tools.lookup(intent, config=moved_cfg)
    assert item is not None
    assert Path(item["path"]) == checkout

    reclaimed = {"reclaim": []}
    fork_tools.recover(moved_cfg, ledger, moved_worker, reclaimed, dry_run=False)
    assert len(reclaimed["reclaim"]) == 1
    assert not checkout.exists()
    assert not ledger.list_fork_intents()
