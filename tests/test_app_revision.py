"""Cobox reads an app's repository at a revision, never through its working tree."""

from __future__ import annotations

import json
import shutil
from dataclasses import replace
from pathlib import Path

import pytest
from app_support import git

from cobox.hangar.app import AppContractError, inspection
from cobox.hangar.app.revision import CACHE, current_checkout, default_ref
from cobox.hangar.discovery import Discovery

FAKEAPP = Path(__file__).parent / "fixtures/fakeapp"


def commit(repository, message):
    git(repository, "add", "-A")
    git(repository, "commit", "-qm", message)
    return git(repository, "rev-parse", "HEAD")


_STALE_TEMPLATE: tuple[Path, str, str] | None = None


@pytest.fixture(scope="session", autouse=True)
def _stale_repository_template(tmp_path_factory):
    global _STALE_TEMPLATE
    root = tmp_path_factory.mktemp("template-stale") / "stale"
    root.mkdir()
    git(root, "init", "-q")
    git(root, "config", "user.name", "Cobox tests")
    git(root, "config", "user.email", "cobox@example.invalid")
    (root / "README").write_text("before the app contract\n")
    old = commit(root, "Before cobox.yaml")
    for name in ("cobox.yaml", "adapter.py"):
        shutil.copy2(FAKEAPP / name, root / name)
    new = commit(root, "Add the app contract")
    git(root, "update-ref", "refs/remotes/origin/main", new)
    git(root, "reset", "-q", "--hard", old)
    assert not (root / "cobox.yaml").exists()
    _STALE_TEMPLATE = (root, old, new)
    return _STALE_TEMPLATE


def stale_repository(tmp_path):
    """A repository whose working tree sits behind origin/main and has no cobox.yaml,
    as a canonical checkout does once a fork tool has fetched newer commits into it."""
    assert _STALE_TEMPLATE is not None
    template_root, old, new = _STALE_TEMPLATE
    root = tmp_path / "stale"
    shutil.copytree(template_root, root)
    assert not (root / "cobox.yaml").exists()
    return root, old, new


def worktrees(repository):
    listing = git(repository, "worktree", "list", "--porcelain")
    return {
        Path(line.removeprefix("worktree ")).resolve()
        for line in listing.splitlines()
        if line.startswith("worktree ")
    }


@pytest.fixture
def adapter_log(tmp_path, monkeypatch):
    path = tmp_path / "adapter-calls.jsonl"
    monkeypatch.setenv("FAKEAPP_LOG", str(path))

    def calls(command):
        if not path.exists():
            return []
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        return [row for row in rows if row["command"] == command]

    return calls


def test_discovery_reads_origin_main_when_the_working_tree_is_behind(config, tmp_path, adapter_log):
    root, old, new = stale_repository(tmp_path)
    discovery = Discovery(replace(config, repository=root))

    assert discovery.discover_deployments() == []

    [call] = adapter_log("discover")
    checkout = Path(call["checkout"])
    assert checkout.parent == (config.state_dir / CACHE).resolve()
    assert git(checkout, "rev-parse", "HEAD") == new
    # The working tree is never read or moved.
    assert git(root, "rev-parse", "HEAD") == old
    assert not (root / "cobox.yaml").exists()


def test_discovery_reuses_its_worktree_and_removes_only_its_own_older_ones(
    config, tmp_path, adapter_log
):
    root, _old, first = stale_repository(tmp_path)
    # A fork that shares the repository, and one deleted by hand: neither is Cobox's.
    fork = tmp_path / "fork"
    git(root, "worktree", "add", "-q", "--detach", str(fork), first)
    lost = tmp_path / "lost-fork"
    git(root, "worktree", "add", "-q", "--detach", str(lost), first)
    shutil.rmtree(lost)
    discovery = Discovery(replace(config, repository=root))

    discovery.discover_deployments()
    discovery.discover_deployments()
    first_checkouts = {call["checkout"] for call in adapter_log("discover")}
    assert len(first_checkouts) == 1
    [cached] = (Path(path) for path in first_checkouts)

    # origin/main moves, as after another fork fetches.
    scratch = tmp_path / "scratch"
    git(root, "worktree", "add", "-q", "--detach", str(scratch), first)
    (scratch / "input.txt").write_text("changed\n")
    second = commit(scratch, "Change inputs")
    git(root, "worktree", "remove", "--force", str(scratch))
    git(root, "update-ref", "refs/remotes/origin/main", second)

    discovery.discover_deployments()
    latest = Path(adapter_log("discover")[-1]["checkout"])
    assert latest != cached and git(latest, "rev-parse", "HEAD") == second
    assert not cached.exists()
    listed = worktrees(root)
    assert cached.resolve() not in listed
    assert {fork.resolve(), lost.resolve(), latest.resolve()} <= listed


def test_discovery_follows_origin_head(config, tmp_path, adapter_log):
    root, _old, new = stale_repository(tmp_path)
    git(root, "update-ref", "refs/remotes/origin/trunk", new)
    git(root, "update-ref", "-d", "refs/remotes/origin/main")
    git(root, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/trunk")
    assert default_ref(root) == "refs/remotes/origin/trunk"

    Discovery(replace(config, repository=root)).discover_deployments()

    [call] = adapter_log("discover")
    assert git(Path(call["checkout"]), "rev-parse", "HEAD") == new


def test_a_repository_without_its_default_branch_fails_fast(config, tmp_path, app_repo):
    git(app_repo, "update-ref", "-d", "refs/remotes/origin/main")
    discovery = Discovery(replace(config, repository=app_repo))
    with pytest.raises(AppContractError) as raised:
        discovery.discover_deployments()
    message = str(raised.value)
    assert f"app repository {app_repo} has no origin/main" in message
    assert f"next: git -C {app_repo} fetch origin, or check repository" in message
    assert not (config.state_dir / CACHE).exists() or not any((config.state_dir / CACHE).iterdir())


def test_an_app_entrys_refusal_names_its_repository_setting(config, tmp_path):
    from cobox.core.config import App

    missing = tmp_path / "missing"
    app = App("appb", missing)
    with pytest.raises(AppContractError, match=r"check \[apps\.appb\]\.repository"):
        Discovery(config).discover_deployments(app)


def test_a_used_worktree_is_not_removed(config, tmp_path):
    root, _old, first = stale_repository(tmp_path)
    with current_checkout(root, config.state_dir) as (sha, held):
        assert sha == first
        (root / "next.txt").write_text("next\n")
        git(root, "update-ref", "refs/remotes/origin/main", commit(root, "Next"))
        with current_checkout(root, config.state_dir) as (_sha, latest):
            assert latest != held
        assert held.is_dir()
    with current_checkout(root, config.state_dir) as (_sha, again):
        assert again == latest
    assert not held.exists()


def test_inspection_never_prunes_other_worktrees(config, app_repo, app_revision, tmp_path):
    lost = tmp_path / "lost-fork"
    git(app_repo, "worktree", "add", "-q", "--detach", str(lost), app_revision)
    shutil.rmtree(lost)

    with inspection(app_repo, app_revision, config.state_dir / "insp") as checkout:
        assert (checkout / "cobox.yaml").is_file()

    assert not checkout.exists()
    listed = worktrees(app_repo)
    assert lost.resolve() in listed
    assert checkout.resolve() not in listed


def test_uses_at_one_commit_share_the_checkout(tmp_path):
    import threading

    root, _old, new = stale_repository(tmp_path)
    state = tmp_path / "state"
    with current_checkout(root, state) as (sha, path):
        assert sha == new
        entered = threading.Event()

        def second():
            with current_checkout(root, state) as (_sha, other):
                assert other == path
                entered.set()

        thread = threading.Thread(target=second)
        thread.start()
        # The first use still holds its lock: the second must enter alongside it.
        assert entered.wait(10)
        thread.join(10)


def test_a_local_branch_named_like_the_remote_never_shadows_it(tmp_path):
    root, old, new = stale_repository(tmp_path)
    git(root, "branch", "origin/main", old)
    with current_checkout(root, tmp_path / "state") as (sha, _path):
        assert sha == new


def test_a_dangling_origin_head_falls_back_to_origin_main(tmp_path):
    root, _old, new = stale_repository(tmp_path)
    git(root, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/master")
    assert default_ref(root) == "refs/remotes/origin/main"
    with current_checkout(root, tmp_path / "state") as (sha, _path):
        assert sha == new


def test_a_symlink_at_the_checkout_path_is_replaced_not_followed(tmp_path):
    root, _old, new = stale_repository(tmp_path)
    state = tmp_path / "state"
    with current_checkout(root, state) as (_sha, path):
        pass
    git(root, "worktree", "remove", "--force", str(path))
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "keep.txt").write_text("not Cobox's\n")
    path.symlink_to(elsewhere)
    with current_checkout(root, state) as (sha, again):
        assert sha == new and again.is_dir() and not again.is_symlink()
    assert (elsewhere / "keep.txt").read_text() == "not Cobox's\n"
