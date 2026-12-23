"""Retained `diagnose` runs the adapter of the commit that failed, never a working tree."""

from __future__ import annotations

import json
import os
from dataclasses import replace
from pathlib import Path

import pytest
from app_support import git
from test_attempt_details import begin, wait_capture

from cobox.attempts import diagnose_place, diagnose_sources, maintain_details
from cobox.core import attempts, details
from cobox.hangar.app import AppContractError
from cobox.hangar.app.revision import CACHE
from cobox.hangar.app.runtime import at_current, at_revision

ADAPTER = """#!/bin/sh
case "$1" in
  diagnose) printf '%s %s' "$(cat marker)" "$PWD" ;;
  *) exit 1 ;;
esac
"""


def commit(repository, marker):
    (repository / "marker").write_text(marker)
    git(repository, "add", "-A")
    git(repository, "commit", "-qm", marker)
    return git(repository, "rev-parse", "HEAD")


@pytest.fixture(scope="session")
def _template_marker_repo(tmp_path_factory):
    root = tmp_path_factory.mktemp("template-diagnose-repo") / "repository"
    root.mkdir()
    git(root, "init", "-q", "-b", "main")
    git(root, "config", "user.name", "Cobox tests")
    git(root, "config", "user.email", "cobox@example.invalid")
    (root / "cobox.yaml").write_text(
        "schema: 1\napp: markerapp\nsecrets: local.secrets.env\nadapter: [./adapter]\n"
    )
    (root / "adapter").write_text(ADAPTER)
    (root / "adapter").chmod(0o755)
    return root


@pytest.fixture
def repository(tmp_path, _template_marker_repo):
    """An app whose `diagnose` names its own commit's marker and where it ran."""
    import shutil

    root = tmp_path / "repository"
    shutil.copytree(_template_marker_repo, root)
    return root


@pytest.fixture
def app_ledger(ledger, config, repository):
    ledger.config = replace(config, repository=repository)
    details.enable(ledger.database, diagnose_place(ledger))
    return ledger


def worktrees(repository):
    listing = git(repository, "worktree", "list", "--porcelain")
    return [line for line in listing.splitlines() if line.startswith("worktree ")]


def fail_inspection(ledger, repository, revision):
    """A failed attempt whose only adapter call ran in an inspection checkout."""
    begin(ledger.database)
    state = ledger.config.state_dir
    with attempts.bound(ledger.database, "test"):
        with (
            at_revision(repository, revision, state, ledger.config) as adapter,
            pytest.raises(AppContractError),
        ):
            adapter.identity()
        attempts.finish(ledger.database, "test", outcome="failed", reason="identity failed")
    attempts.flush(ledger.database, 2)


def capture(ledger):
    maintain_details(ledger)
    attempts.flush(ledger.database, 2)
    return wait_capture(ledger.database)


def test_diagnose_runs_in_the_current_worktree_while_the_failed_commit_is_current(
    app_ledger, repository
):
    failed = commit(repository, "failed")
    git(repository, "update-ref", "refs/remotes/origin/main", failed)
    fail_inspection(app_ledger, repository, failed)
    # The working tree moves on; it is never what `diagnose` runs.
    commit(repository, "working tree")

    result = capture(app_ledger)

    assert result["status"] == "captured" and result["revision"] == failed
    marker, ran_in = result["answer"].split(" ")
    assert marker == "failed"
    assert Path(ran_in).resolve().parent == (app_ledger.config.state_dir / CACHE).resolve()


def test_diagnose_runs_at_the_failed_commit_after_the_current_revision_moves(
    app_ledger, repository
):
    failed = commit(repository, "failed")
    git(repository, "update-ref", "refs/remotes/origin/main", failed)
    begin(app_ledger.database)
    with attempts.bound(app_ledger.database, "test"):
        with at_current(repository, app_ledger.config) as adapter, pytest.raises(AppContractError):
            adapter.identity()
        # The current revision moves on before the failure is recorded.
        newer = commit(repository, "newer")
        git(repository, "update-ref", "refs/remotes/origin/main", newer)
        before = worktrees(repository)
        attempts.finish(app_ledger.database, "test", outcome="failed")
    attempts.flush(app_ledger.database, 2)

    result = capture(app_ledger)

    assert result["status"] == "captured" and result["revision"] == failed
    marker, ran_in = result["answer"].split(" ")
    assert marker == "failed"
    assert Path(ran_in).resolve().parent != (app_ledger.config.state_dir / CACHE).resolve()
    assert not Path(ran_in).exists()
    assert worktrees(repository) == before


def test_a_no_call_attempt_on_the_repository_diagnoses_its_target_not_the_working_tree(
    app_ledger, repository
):
    target = commit(repository, "target")
    git(repository, "update-ref", "refs/remotes/origin/main", commit(repository, "current"))
    git(repository, "reset", "-q", "--hard", target)
    commit(repository, "working tree")
    attempts.begin(
        app_ledger.database,
        dict(
            id="test",
            kind="deploy",
            owner="test",
            target=attempts.target(
                source=str(repository),
                revision=target,
                instance=None,
                fixture=None,
                recipe=None,
                build_mode="fastbuild",
            ),
            target_revision=target,
            received_at=attempts.now(),
            recorder_pid=os.getpid(),
            recorder_start="test",
            recorder_boot="test",
        ),
    )
    attempts.finish(app_ledger.database, "test", outcome="failed")
    attempts.flush(app_ledger.database, 2)

    diagnose_sources(app_ledger)
    attempts.flush(app_ledger.database, 2)
    with app_ledger.database.transaction() as connection:
        row = connection.execute(
            "SELECT checkout, argv, revision FROM attempt_detail WHERE attempt_id='test'"
        ).fetchone()
    assert row["checkout"] == str(repository.resolve()) and row["revision"] == target
    assert json.loads(row["argv"])[:2] == [str(repository.resolve() / "adapter"), "diagnose"]

    result = capture(app_ledger)
    assert result["status"] == "captured" and result["answer"].split(" ")[0] == "target"


def test_a_detail_at_a_revision_never_runs_without_a_checkout_of_it(app_ledger, repository):
    details.enable(app_ledger.database)
    failed = commit(repository, "failed")
    fail_inspection(app_ledger, repository, failed)
    assert wait_capture(app_ledger.database)["status"] == "failed"


def branches(repository):
    base = commit(repository, "base")
    ahead = commit(repository, "ahead")
    git(repository, "update-ref", "refs/remotes/origin/main", base)
    return base, ahead


def test_a_target_that_no_longer_resolves_is_unavailable_not_the_current_revision(repository):
    from types import SimpleNamespace

    from cobox.attempts import _repository_revision

    git(repository, "add", "-A")
    git(repository, "commit", "-qm", "app")
    git(repository, "update-ref", "refs/remotes/origin/main", "HEAD")
    app = SimpleNamespace(repository=repository, repository_setting="repository")
    with pytest.raises(AppContractError):
        _repository_revision(app, {"target_revision": "0" * 40})
    # An attempt that resolved no target reads the current revision.
    assert _repository_revision(app, {"target_revision": None}) == git(
        repository, "rev-parse", "refs/remotes/origin/main"
    )
