"""Disposable, detached checkouts for revision inspection."""

from __future__ import annotations

import fcntl
import os
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from .manifest import AppContractError, read_manifest_at


def git(repository: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repository), *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise AppContractError(f"git {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


@contextmanager
def worktree_admin_lock(repository: Path) -> Iterator[None]:
    """Serialize cobox's own worktree adds and removes in one repository."""
    common = Path(git(repository, "rev-parse", "--git-common-dir"))
    if not common.is_absolute():
        common = repository / common
    with open(common / "cobox-inspection.lock", "a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


@contextmanager
def inspection(repository: Path, sha: str, root: Path) -> Iterator[Path]:
    """Validate before creating anything; remove the worktree even if the caller fails.
    Never prune: forks share the repository's worktree list, and only this one is cobox's."""
    read_manifest_at(repository, sha)
    resolved = git(repository, "rev-parse", "--verify", "--end-of-options", f"{sha}^{{commit}}")
    # A symbolic revision can move between the first read and resolution.
    read_manifest_at(repository, resolved)
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    temporary = None
    # Reserve room for application-local Unix socket names, including long state paths.
    if len(os.fsencode(root / (resolved[:12] + "-0000"))) > 75:
        temporary = tempfile.TemporaryDirectory(prefix="fi-")
        parent = Path(temporary.name)
    else:
        parent = root
    while True:
        checkout = parent / f"{resolved[:12]}-{uuid4().hex[:4]}"
        try:
            checkout.mkdir()
            break
        except FileExistsError:
            continue
    try:
        with worktree_admin_lock(repository):
            git(repository, "worktree", "add", "--detach", str(checkout), resolved)
        yield checkout
    finally:
        try:
            with worktree_admin_lock(repository):
                # Also removes the registration when the directory is already gone.
                git(repository, "worktree", "remove", "--force", str(checkout))
        finally:
            if temporary is not None:
                temporary.cleanup()
