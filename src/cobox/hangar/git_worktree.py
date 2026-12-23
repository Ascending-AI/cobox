"""Built-in Git worktree fork backend with atomic ADR 0008 / ADR 0015 stamping."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys
from collections.abc import Iterable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path

from cobox.core.ownership import FORK_MARKER_NAME


def _safe_segment(value: str, label: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or value in {".", ".."}
        or "/" in value
        or "\\" in value
        or "\x00" in value
    ):
        raise ValueError(f"invalid {label} name for git-worktree fork: {value!r}")
    return value


def fork_path(forks_root: Path, app: str, instance: str) -> Path:
    root = forks_root.resolve()
    path = root / _safe_segment(app, "app") / _safe_segment(instance, "instance")
    if path.parent.parent != root:
        raise ValueError(f"git-worktree fork path escapes forks root: {path}")
    return path


def _git(
    cwd: Path | None,
    *args: str,
    git_dir: Path | None = None,
    timeout: float = 120,
) -> subprocess.CompletedProcess[str]:
    argv = ["git"]
    if git_dir is not None:
        argv.append(f"--git-dir={git_dir}")
    elif cwd is not None:
        argv.extend(["-C", str(cwd)])
    argv.extend(args)
    return subprocess.run(
        argv,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _git_checked(
    cwd: Path | None,
    *args: str,
    git_dir: Path | None = None,
    timeout: float = 120,
) -> str:
    result = _git(cwd, *args, git_dir=git_dir, timeout=timeout)
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip() or "git command failed"
        raise RuntimeError(f"git {' '.join(args[:2])} failed: {detail}")
    return result.stdout.strip()


def _common_dir(repo_or_checkout: Path) -> Path:
    raw = Path(_git_checked(repo_or_checkout, "rev-parse", "--git-common-dir", timeout=30))
    return raw.resolve() if raw.is_absolute() else (repo_or_checkout / raw).resolve()


@contextmanager
def _worktree_lock(common_dir: Path) -> Iterator[None]:
    """Serialize worktree admin writes on one repository (shared with inspection worktrees)."""
    with open(common_dir / "cobox-inspection.lock", "a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _starting_commit(repo: Path) -> str:
    for ref in ("refs/remotes/origin/HEAD", "refs/remotes/origin/main", "HEAD"):
        result = _git(repo, "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}", timeout=30)
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    raise RuntimeError(
        f"git-worktree fork: repository {repo} has no commit to fork from; "
        f"next: git -C {repo} fetch origin"
    )


def _atomic_write(path: Path, text: str) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except BaseException:
        with suppress(OSError):
            temporary.unlink(missing_ok=True)
        raise


def _symlink_error(checkout: Path, *, forks_root: Path | None = None) -> str | None:
    if checkout.parent.is_symlink():
        return f"fork directory {checkout.parent} is a symlink; refusing to follow"
    if checkout.is_symlink():
        return f"fork path {checkout} is a symlink; refusing to follow"
    if forks_root is not None:
        root = forks_root.resolve()
        if checkout.parent.exists() and checkout.parent.resolve() != root / checkout.parent.name:
            return f"fork directory {checkout.parent} resolves outside {root}; refusing to follow"
        if checkout.exists() and not checkout.resolve().is_relative_to(root):
            return f"fork path {checkout} resolves outside {root}; refusing to follow"
    return None


def create(forks_root: Path, repo: Path, app: str, instance: str, stamp: str) -> Path:
    """Create a detached Git worktree and atomically stamp its private git dir before checkout."""
    repo = Path(repo)
    if not repo.is_dir():
        raise RuntimeError(f"git-worktree fork: repository does not exist: {repo}")
    checkout = fork_path(forks_root, app, instance)
    if symlink_error := _symlink_error(checkout, forks_root=forks_root):
        link = checkout if checkout.is_symlink() else checkout.parent
        raise RuntimeError(
            f"git-worktree fork: {symlink_error}; "
            f"next: remove the symlink at {link} or choose another forks_dir"
        )
    if checkout.exists() or checkout.is_symlink():
        raise RuntimeError(
            f"git-worktree fork: {checkout} already exists; "
            f"next: inspect {checkout} or run cobox gc"
        )
    common = _common_dir(repo)
    commit = _starting_commit(repo)
    checkout.parent.mkdir(parents=True, exist_ok=True)
    if symlink_error := _symlink_error(checkout, forks_root=forks_root):
        link = checkout if checkout.is_symlink() else checkout.parent
        raise RuntimeError(
            f"git-worktree fork: {symlink_error}; "
            f"next: remove the symlink at {link} or choose another forks_dir"
        )
    with _worktree_lock(common):
        if checkout.exists() or checkout.is_symlink():
            raise RuntimeError(
                f"git-worktree fork: {checkout} already exists; "
                f"next: inspect {checkout} or run cobox gc"
            )
        result = _git(
            repo, "worktree", "add", "--no-checkout", "--detach", str(checkout), commit, timeout=120
        )
        if result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip() or "git worktree add failed"
            raise RuntimeError(f"git-worktree fork: {detail}")
        private_git_dir = Path(
            _git_checked(checkout, "rev-parse", "--absolute-git-dir", timeout=30)
        )
        _atomic_write(private_git_dir / FORK_MARKER_NAME, stamp)
    try:
        checkout_result = _git(checkout, "checkout", "--force", "HEAD", timeout=300)
        if checkout_result.returncode != 0:
            detail = (
                checkout_result.stderr.strip()
                or checkout_result.stdout.strip()
                or "git checkout failed"
            )
            raise RuntimeError(f"git-worktree fork: {detail}")
    except BaseException:
        with suppress(OSError, RuntimeError, subprocess.SubprocessError), _worktree_lock(common):
            _git(None, "worktree", "remove", "--force", str(checkout), git_dir=common, timeout=120)
        raise
    return checkout


def inspect_entry(
    app: str,
    instance: str,
    checkout: Path,
    *,
    forks_root: Path | None = None,
    legacy_stamp_names: Iterable[str] = (),
) -> dict[str, str | None]:
    """Read-only inspection of one fork directory for ADR 0015 recovery."""
    if symlink_error := _symlink_error(checkout, forks_root=forks_root):
        return {
            "repo": app,
            "name": instance,
            "path": str(checkout),
            "kind": "worktree",
            "stamp": None,
            "error": symlink_error,
        }
    result = _git(checkout, "rev-parse", "--absolute-git-dir", timeout=30)
    if result.returncode != 0 or not Path(result.stdout.strip()).is_absolute():
        detail = result.stderr.strip() or "git directory unreadable"
        return {
            "repo": app,
            "name": instance,
            "path": str(checkout),
            "kind": "worktree",
            "stamp": None,
            "error": detail,
        }
    git_dir = Path(result.stdout.strip())
    stamp_path = git_dir / FORK_MARKER_NAME
    if not stamp_path.exists():
        for candidate_name in legacy_stamp_names:
            candidate = git_dir / candidate_name
            if candidate.exists():
                stamp_path = candidate
                break
    stamp: str | None = None
    error: str | None = None
    if stamp_path.exists():
        try:
            stamp = stamp_path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as read_error:
            error = str(read_error)
    return {
        "repo": app,
        "name": instance,
        "path": str(checkout),
        "kind": "worktree",
        "stamp": stamp,
        "error": error,
    }


def lookup(
    forks_root: Path,
    app: str,
    instance: str,
    *,
    legacy_stamp_names: Iterable[str] = (),
) -> dict[str, str | None] | None:
    """Locate one fork by app and instance without creating or modifying anything."""
    checkout = fork_path(forks_root, app, instance)
    if checkout.parent.is_symlink():
        return inspect_entry(
            app,
            instance,
            checkout,
            forks_root=forks_root,
            legacy_stamp_names=legacy_stamp_names,
        )
    if not checkout.exists() and not checkout.is_symlink():
        return None
    return inspect_entry(
        app,
        instance,
        checkout,
        forks_root=forks_root,
        legacy_stamp_names=legacy_stamp_names,
    )


def list_forks(
    forks_root: Path,
    app: str,
    *,
    legacy_stamp_names: Iterable[str] = (),
) -> list[dict[str, str | None]]:
    """List every fork under `<forks_root>/<app>` without mutating anything."""
    app_dir = forks_root.resolve() / _safe_segment(app, "app")
    if app_dir.is_symlink():
        return [
            {
                "repo": app,
                "name": app,
                "path": str(app_dir),
                "kind": "worktree",
                "stamp": None,
                "error": f"fork directory {app_dir} is a symlink; refusing to follow",
            }
        ]
    if not app_dir.is_dir():
        return []
    return [
        inspect_entry(
            app,
            entry.name,
            entry,
            forks_root=forks_root,
            legacy_stamp_names=legacy_stamp_names,
        )
        for entry in sorted(app_dir.iterdir())
        if entry.is_dir() or entry.is_symlink()
    ]


def remove(checkout: Path, *, forks_root: Path | None = None) -> None:
    """Remove a linked Git worktree without pruning the repository's other worktrees.

    Callers MUST verify ownership via `ownership.check_fork` before calling this function.
    """
    checkout = Path(checkout)
    if symlink_error := _symlink_error(checkout, forks_root=forks_root):
        link = checkout if checkout.is_symlink() else checkout.parent
        raise RuntimeError(
            f"refusing to remove {checkout}: {symlink_error}; "
            f"next: inspect and unlink {link} manually if unwanted"
        )
    if not checkout.exists():
        return
    toplevel = Path(_git_checked(checkout, "rev-parse", "--show-toplevel", timeout=30)).resolve()
    if toplevel != checkout.resolve():
        raise RuntimeError(
            f"refusing to remove {checkout}: path is not the worktree root ({toplevel}); "
            f"next: inspect {checkout}"
        )
    git_dir = Path(_git_checked(checkout, "rev-parse", "--absolute-git-dir", timeout=30))
    common = _common_dir(checkout)
    if git_dir.resolve() == common.resolve():
        raise RuntimeError(
            f"refusing to remove {checkout}: main git repository, not a linked worktree"
        )
    with _worktree_lock(common):
        result = _git(
            None,
            "worktree",
            "remove",
            "--force",
            str(checkout),
            git_dir=common,
            timeout=300,
        )
        if result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip() or "git worktree remove failed"
            raise RuntimeError(f"git-worktree rm: {detail}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="cobox.hangar.git_worktree")
    subparsers = parser.add_subparsers(dest="command", required=True)

    fork_cmd = subparsers.add_parser("fork")
    fork_cmd.add_argument("--root", type=Path, required=True)
    fork_cmd.add_argument("--repo", type=Path, required=True)
    fork_cmd.add_argument("--stamp", required=True)
    fork_cmd.add_argument("app")
    fork_cmd.add_argument("instance")

    ls_cmd = subparsers.add_parser("ls")
    ls_cmd.add_argument("--root", type=Path, required=True)
    ls_cmd.add_argument("--json", action="store_true", required=True)
    ls_cmd.add_argument("app")

    rm_cmd = subparsers.add_parser("rm")
    rm_cmd.add_argument("--root", type=Path, required=True)
    rm_cmd.add_argument("app")
    rm_cmd.add_argument("instance")

    args = parser.parse_args(argv)
    try:
        if args.command == "fork":
            checkout = create(args.root, args.repo, args.app, args.instance, args.stamp)
            print(checkout, flush=True)
            return 0
        if args.command == "ls":
            print(json.dumps({"forks": list_forks(args.root, args.app)}), flush=True)
            return 0
        if args.command == "rm":
            remove(fork_path(args.root, args.app, args.instance), forks_root=args.root)
            return 0
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(str(error), file=sys.stderr, flush=True)
        return 1
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
