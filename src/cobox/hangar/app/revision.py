"""An app's repository read at a revision, never through its working tree.

Forks fetch the remote into the repository's shared object store, so its
remote-tracking refs stay current while its own branch and files do not. cobox
therefore reads a request with no revision at the remote's default branch, and a
request that names a revision at the remote's ref of that name, never at the
repository's own branches, which every fork shares and nothing keeps current.
"""

from __future__ import annotations

import fcntl
import hashlib
import os
import re
import shlex
import shutil
import signal
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from pathlib import Path

from .inspection import git, inspection, worktree_admin_lock
from .manifest import AppContractError, RevisionRefused

# The one place that names where an app's current revision lives.
REMOTE = "origin"
FALLBACK_BRANCH = "main"
# cobox's own detached worktrees, under its state directory.
CACHE = "app-revisions"


def _git(repository: Path, *args: str, timeout: float | None = None) -> subprocess.CompletedProcess:
    argv = ["git", "-C", str(repository), *args]
    process = subprocess.Popen(
        argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        # A daemon has no terminal to answer a credential prompt.
        env=os.environ | {"GIT_TERMINAL_PROMPT": "0"},
        # Its own group, so a timeout also stops the helpers Git starts: a transport such
        # as git-remote-https, upload-pack and index-pack.
        process_group=0,
    )
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except BaseException:
        # Only while Git is unreaped does its group id still name its group.
        if process.returncode is None:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
        try:
            # A helper that left the group may still hold the pipes: never wait on it.
            process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.wait()
            for stream in (process.stdout, process.stderr):
                if stream is not None:
                    stream.close()
        raise
    return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)


def _short(ref: str) -> str:
    return ref.removeprefix("refs/remotes/")


def default_ref(repository: Path) -> str:
    """`origin/HEAD`'s branch when the remote names one that exists, else `origin/main`.

    Returned in full (`refs/remotes/origin/main`), so a local branch that happens to be
    named `origin/main` can never shadow it."""
    fallback = f"refs/remotes/{REMOTE}/{FALLBACK_BRANCH}"
    result = _git(repository, "symbolic-ref", "--quiet", f"refs/remotes/{REMOTE}/HEAD")
    ref = result.stdout.strip()
    if result.returncode or not ref.startswith(f"refs/remotes/{REMOTE}/"):
        return fallback
    # A dangling origin/HEAD (its branch was deleted) falls back too.
    exists = _git(repository, "show-ref", "--verify", "--quiet", ref)
    return ref if exists.returncode == 0 else fallback


def resolve(repository: Path, ref: str, *, setting: str = "repository") -> str:
    """The commit `ref` names in the repository, or a refusal naming the ref and the fix."""
    if not Path(repository).is_dir():
        raise AppContractError(
            f"app repository {repository} does not exist; next: check {setting} in cobox's config"
        )
    result = _git(
        repository, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{commit}}"
    )
    sha = result.stdout.strip()
    if result.returncode or not sha:
        raise AppContractError(
            f"app repository {repository} has no {_short(ref)}; next: git -C {repository} fetch "
            f"{REMOTE}, or check {setting} in cobox's config"
        )
    return sha


def current(repository: Path, *, setting: str = "repository") -> tuple[str, str]:
    """The ref and commit cobox reads an app at when a request names no revision."""
    ref = default_ref(repository)
    return ref, resolve(repository, ref, setting=setting)


def _common_dir(path: Path) -> Path | None:
    result = _git(path, "rev-parse", "--path-format=absolute", "--git-common-dir")
    return Path(result.stdout.strip()).resolve() if result.returncode == 0 else None


def _at(path: Path, sha: str, common: Path) -> bool:
    """Whether `path` is a worktree of this repository with `sha` checked out."""
    if not path.is_dir():
        return False
    head = _git(path, "rev-parse", "--verify", "--quiet", "HEAD")
    return head.returncode == 0 and head.stdout.strip() == sha and _common_dir(path) == common


def _remove(repository: Path, path: Path) -> None:
    """Remove one of cobox's own worktrees, and only that one: never prune, since forks
    share the repository's worktree list."""
    with worktree_admin_lock(repository):
        _git(repository, "worktree", "remove", "--force", str(path))
    if path.is_symlink():
        path.unlink()
    elif path.exists():
        # Not registered with the repository: a leftover cobox made under its own cache.
        shutil.rmtree(path)


@contextmanager
def current_checkout(
    repository: Path, state_dir: Path, *, setting: str = "repository"
) -> Iterator[tuple[str, Path]]:
    """A detached worktree cobox owns at the repository's current revision.

    It is made once per commit and reused while that commit stays current; each use
    holds a shared lock on it, so uses at one commit run side by side, and cobox removes
    its worktrees of older commits once no use holds them. Lock files are never removed:
    a use and an eviction always lock the same file."""
    repository = Path(repository).resolve()
    _, sha = current(repository, setting=setting)
    common = _common_dir(repository)
    if common is None:
        raise AppContractError(
            f"app repository {repository} is not a Git repository; "
            f"next: check {setting} in cobox's config"
        )
    root = (Path(state_dir) / CACHE).resolve()
    root.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha256(str(common).encode()).hexdigest()[:10]
    path = root / f"{key}-{sha[:12]}"
    with open(root / f"{path.name}.lock", "a") as handle:
        while True:
            fcntl.flock(handle, fcntl.LOCK_SH)
            if _at(path, sha, common):
                break
            # Missing or wrong: make it under the exclusive lock, then share it again.
            fcntl.flock(handle, fcntl.LOCK_UN)
            fcntl.flock(handle, fcntl.LOCK_EX)
            if not _at(path, sha, common):
                if path.exists() or path.is_symlink():
                    _remove(repository, path)
                with worktree_admin_lock(repository):
                    # --force: a registered entry whose directory is gone may remain.
                    git(repository, "worktree", "add", "--force", "--detach", str(path), sha)
            fcntl.flock(handle, fcntl.LOCK_UN)
        _evict(repository, root, key, keep=path.name)
        yield sha, path


def _evict(repository: Path, root: Path, key: str, *, keep: str) -> None:
    for lock in sorted(root.glob(f"{key}-*.lock")):
        name = lock.name.removesuffix(".lock")
        if name == keep:
            continue
        with open(lock, "a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                continue  # Still in use; a later read removes it.
            try:
                _remove(repository, root / name)
            except (OSError, AppContractError):
                continue


@contextmanager
def at_commit(
    repository: Path, sha: str, state_dir: Path, *, setting: str = "repository"
) -> Iterator[Path]:
    """A checkout of `sha` that nobody edits: cobox's own worktree while `sha` is still the
    current revision, else a disposable inspection worktree, removed on exit."""
    repository = Path(repository).resolve()
    try:
        is_current = current(repository, setting=setting)[1] == sha
    except AppContractError:
        is_current = False
    if is_current:
        with current_checkout(repository, state_dir, setting=setting) as (head, path):
            # The current revision can move between the two reads.
            if head == sha:
                yield path
                return
    with inspection(repository, sha, Path(state_dir) / "insp") as path:
        yield path


# Asking the remote: one call's deadline, the whole resolution's, and the waits before
# retries. The resolution's deadline keeps a refusal inside a CLI client's timeout.
REMOTE_TIMEOUT = 30
REMOTE_BUDGET = 90
RETRY_WAITS = (1, 4)
_DEADLINE: ContextVar[float | None] = ContextVar("revision_deadline", default=None)
# Failures a retry can cure: the network, the remote's load, or a concurrent ref update.
TRANSIENT = re.compile(
    r"could not resolve host|temporary failure|timed out|connection (reset|refused|closed)"
    r"|early eof|remote end hung up|rpc failed|unexpected disconnect|http (429|5\d\d)"
    r"|the requested url returned error: (429|5\d\d)|cannot lock ref|unable to access",
    re.IGNORECASE,
)
FULL_SHA = re.compile(r"[0-9a-fA-F]{40}")
SHORT_SHA = re.compile(r"[0-9a-fA-F]{4,39}")
# `main~2`, `v1^`: ancestry applied to the commit the name resolves to.
ANCESTRY = re.compile(r"(?P<name>.+?)(?P<path>(?:[~^][0-9]*)*)")
# What a remote answers when it has no object of that name.
NOT_THERE = re.compile(
    r"not our ref|couldn't find remote ref|no such remote ref|unadvertised object", re.IGNORECASE
)
# Origin's tips missing locally are fetched this many per call, fewer after a timeout: a
# finished fetch keeps its objects, a killed one keeps nothing.
TIP_BATCH = 8


@dataclass(frozen=True)
class Pinned:
    """What a request's revision resolved to when it was received.

    `requested` is the name as given, `ref` the full ref it read (None for a commit),
    and `commit` the SHA every later step uses. `notice` says when the repository's
    own branch of that name differs from what cobox read."""

    requested: str
    ref: str | None
    commit: str
    notice: str | None = None

    def as_dict(self) -> dict:
        return asdict(self)


class _RemoteFailed(Exception):
    pass


class _TimedOut(_RemoteFailed):
    pass


def _remote(repository: Path, *args: str, retry_timeout: bool = True) -> str:
    """Run a Git command that talks to the remote, retrying transient failures until
    the resolution's deadline. Without `retry_timeout`, a call that times out is
    raised at once, for a caller that retries with less work."""
    deadline = _DEADLINE.get() or time.monotonic() + REMOTE_BUDGET
    error = f"no answer from {REMOTE} within {REMOTE_BUDGET}s"
    for wait in (*RETRY_WAITS, None):
        left = deadline - time.monotonic()
        if left < 1:
            break
        timeout = min(REMOTE_TIMEOUT, left)
        try:
            result = _git(repository, *args, timeout=timeout)
            if result.returncode == 0:
                return result.stdout
            error = result.stderr.strip() or f"git {args[0]} exited {result.returncode}"
            transient = bool(TRANSIENT.search(error)) and not NOT_THERE.search(error)
        except subprocess.TimeoutExpired:
            error, transient = f"git {args[0]} timed out after {timeout:.0f}s", True
            if not retry_timeout:
                raise _TimedOut(error) from None
        if not transient or wait is None or deadline - time.monotonic() < wait + 1:
            break
        time.sleep(wait)
    raise _RemoteFailed(_first_fatal(error))


def _first_fatal(error: str) -> str:
    """Git's own reason, not the advice it prints after it."""
    lines = [line.strip() for line in error.splitlines() if line.strip()]
    return next((line for line in lines if line.startswith(("fatal:", "error:"))), lines[0])


def _commit(repository: Path, rev: str) -> str | None:
    result = _git(
        repository, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{rev}^{{commit}}"
    )
    return result.stdout.strip() if result.returncode == 0 and result.stdout.strip() else None


def _local_branch(repository: Path, branch: str) -> str | None:
    """The repository's own branch, read only to tell the caller it differs."""
    return _commit(repository, f"refs/heads/{branch}")


def _fetch(repository: Path, *refspec: str, retry_timeout: bool = True) -> None:
    # Only the named refs or objects: no tags follow them, nothing is pruned and no
    # FETCH_HEAD is written, so no local branch or tag of the shared repository moves.
    _remote(
        repository,
        "fetch",
        "--quiet",
        "--no-tags",
        "--no-write-fetch-head",
        "--no-recurse-submodules",
        "--no-auto-gc",
        REMOTE,
        *refspec,
        retry_timeout=retry_timeout,
    )


def _origin_refs(
    repository: Path, name: str, wanted: tuple[str, ...], command: str
) -> dict[str, str]:
    """Origin's refs among `wanted`, each with the commit it names (tags peeled)."""
    patterns = [*wanted, *(f"{ref}^{{}}" for ref in wanted if ref.startswith("refs/tags/"))]
    try:
        listing = _remote(repository, "ls-remote", REMOTE, *patterns)
    except _RemoteFailed as error:
        raise _fetch_refused(repository, name, error, command) from error
    found: dict[str, str] = {}
    for line in listing.splitlines():
        sha, _, ref = line.partition("\t")
        base = ref.removesuffix("^{}")
        if base in wanted and (ref.endswith("^{}") or base not in found):
            found[base] = sha
    return found


def _fetch_refused(repository: Path, name: str, error: Exception, command: str) -> RevisionRefused:
    """Origin did not answer: offer only the forms that resolve without it. A commit is
    accepted only once origin is seen to have it, so offline that leaves the caller's
    own checkout and a branch's last fetch."""
    asked = f"could not ask {REMOTE} for {name}: {error}"
    own = f"{command} --source <checkout> --rev {shlex.quote(name)}"
    branch = name.removeprefix("refs/heads/")
    tracking = f"{REMOTE}/{branch}"
    # A tag or a commit has no remote-tracking ref; a branch has one once it was fetched.
    if (
        FULL_SHA.fullmatch(name)
        or name.startswith("refs/tags/")
        or _commit(repository, f"refs/remotes/{tracking}") is None
    ):
        return RevisionRefused(f"{asked}; next: {own}")
    return RevisionRefused(
        f"{asked}; {tracking} is its last fetch; next: {command} --rev {shlex.quote(tracking)}, "
        f"or {own}"
    )


def _not_on_origin(sha: str, command: str) -> RevisionRefused:
    return RevisionRefused(
        f"commit {sha} is not on {REMOTE}; next: git push {REMOTE} {sha}:refs/heads/<branch>, "
        f"then {command} --rev {sha}, or use your checkout: "
        f"{command} --source <checkout> --rev {sha}"
    )


def _from_origin(
    repository: Path,
    name: str,
    wanted: tuple[str, ...],
    command: str,
    found: dict[str, str] | None = None,
) -> Pinned:
    if found is None:
        found = _origin_refs(repository, name, wanted, command)
    quoted = shlex.quote(name)
    if not found:
        branch = next(
            (ref.removeprefix("refs/heads/") for ref in wanted if ref.startswith("refs/heads/")),
            None,
        )
        local = _local_branch(repository, branch) if branch else None
        unpushed = (
            f"; the app repository's local branch {branch} is at {local} and is not pushed"
            if local
            else ""
        )
        kind = "branch or tag " if len(wanted) > 1 else ""
        raise RevisionRefused(
            f"{REMOTE} has no {kind}{name}{unpushed}; next: git push {REMOTE} {quoted}, "
            f"or use your checkout: {command} --source <checkout> --rev {quoted}"
        )
    if len(set(found.values())) > 1:
        both = ", ".join(f"{ref} at {sha}" for ref, sha in sorted(found.items()))
        raise RevisionRefused(
            f"{REMOTE} has {both}; next: "
            + ", or ".join(f"{command} --rev {shlex.quote(ref)}" for ref in sorted(found))
        )
    # Git's own order, should both name one commit: a tag before a branch.
    ref = next(ref for ref in wanted if ref in found)
    try:
        if ref.startswith("refs/heads/"):
            tracking = f"refs/remotes/{REMOTE}/{ref.removeprefix('refs/heads/')}"
            if _commit(repository, tracking) != found[ref]:
                _fetch(repository, f"+{ref}:{tracking}")
            sha = _commit(repository, tracking)
        else:
            if _commit(repository, found[ref]) is None:
                _fetch(repository, ref)
            sha = _commit(repository, found[ref])
    except _RemoteFailed as error:
        raise _fetch_refused(repository, name, error, command) from error
    if sha is None:
        raise _fetch_refused(repository, name, RuntimeError(f"{ref} did not arrive"), command)
    notice = None
    if ref.startswith("refs/heads/"):
        branch = ref.removeprefix("refs/heads/")
        local = _local_branch(repository, branch)
        if local is not None and local != sha:
            notice = (
                f"the app repository's local branch {branch} is at {local}, not {REMOTE}'s "
                f"{sha}; cobox read {REMOTE}'s. To deploy the local one, push it, or use "
                f"--source <checkout>"
            )
    return Pinned(name, ref, sha, notice)


def _present(repository: Path, objects: set[str]) -> set[str]:
    """The objects among `objects` that the repository's object store holds."""
    listed = subprocess.run(
        ["git", "-C", str(repository), "cat-file", "--batch-check=%(objectname)"],
        input="".join(f"{sha}\n" for sha in sorted(objects)),
        capture_output=True,
        text=True,
    ).stdout
    # An absent object is listed as `<sha> missing`.
    return {line for line in listed.splitlines() if FULL_SHA.fullmatch(line)}


def _reachable(repository: Path, sha: str, tips: set[str]) -> bool:
    """Whether `sha` is an ancestor of any of `tips`, all of them present locally."""
    if not tips:
        return False
    result = subprocess.run(
        ["git", "-C", str(repository), "rev-list", "--max-count=1", "--stdin"],
        input=f"{sha}\n" + "".join(f"^{tip}\n" for tip in sorted(tips)),
        capture_output=True,
        text=True,
    )
    return result.returncode == 0 and not result.stdout.strip()


def _origin_tips(repository: Path) -> list[str]:
    """The commits origin's branches and tags name, branches first."""
    listing = _remote(repository, "ls-remote", "--heads", "--tags", REMOTE)
    # Each ref's commit: an annotated tag's peeled line replaces the tag object.
    named: dict[str, str] = {}
    for line in listing.splitlines():
        tip, _, ref = line.partition("\t")
        if ref.endswith("^{}") or ref not in named:
            named[ref.removesuffix("^{}")] = tip
    ordered = sorted(named, key=lambda ref: (not ref.startswith("refs/heads/"), ref))
    return list(dict.fromkeys(named[ref] for ref in ordered))


class _Progress:
    """Origin's tips fetched so far in one resolution."""

    def __init__(self) -> None:
        self.fetched = 0


def _fetch_tips(
    repository: Path, sha: str, tips: list[str], have: set[str], progress: _Progress
) -> tuple[bool, set[str]]:
    """Fetch `tips` as objects only, a batch per call, until one reaches `sha`.

    Returns whether one does, and the tips origin no longer had: a ref moved or deleted
    since it was listed skips that tip, not the check. A batch that times out is retried
    in halves; each finished batch stays in the object store for later requests."""
    queue, gone, size = list(tips), set(), TIP_BATCH
    while queue:
        batch = queue[:size]
        try:
            _fetch(repository, *batch, retry_timeout=len(batch) == 1)
        except _TimedOut:
            size = max(1, len(batch) // 2)
            continue
        except _RemoteFailed as error:
            if not NOT_THERE.search(str(error)):
                raise
            named = {tip for tip in batch if tip in str(error).lower()}
            if named or len(batch) == 1:
                vanished = named or set(batch)
                gone |= vanished
                queue = [tip for tip in queue if tip not in vanished]
            else:
                size = 1  # Origin did not say which: ask for each in turn.
            continue
        queue = queue[len(batch) :]
        have |= set(batch)
        progress.fetched += len(batch)
        if _reachable(repository, sha, have):
            return True, gone
    return False, gone


def _require_on_origin(repository: Path, sha: str, command: str) -> None:
    """Refuse a commit no branch or tag of origin reaches.

    Forks share the object store, so a commit present locally may be another agent's,
    never pushed. Origin's tips are listed; tips missing locally are fetched as objects
    only, never as refs. Should a tip vanish before its fetch, origin is listed again,
    since the ref may have moved to a commit that reaches `sha`."""
    progress, tried = _Progress(), set()
    try:
        while True:
            tips = _origin_tips(repository)
            present = _present(repository, set(tips))
            if _reachable(repository, sha, present):
                return
            missing = [tip for tip in tips if tip not in present and tip not in tried]
            if not missing:
                break
            tried |= set(missing)
            reached, gone = _fetch_tips(repository, sha, missing, present, progress)
            if reached:
                return
            if not gone:
                break
    except _RemoteFailed as error:
        if not progress.fetched:
            raise _fetch_refused(repository, sha, error, command) from error
        raise RevisionRefused(
            f"could not ask {REMOTE} for {sha}: {error}; {progress.fetched} of {REMOTE}'s tips "
            f"were fetched and are kept; next: {command} --rev {sha}, which continues, "
            f"or {command} --source <checkout> --rev {sha}"
        ) from error
    raise _not_on_origin(sha, command)


def _full_sha(repository: Path, sha: str, command: str) -> Pinned:
    sha = sha.lower()
    if (found := _commit(repository, sha)) is not None:
        _require_on_origin(repository, found, command)
        return Pinned(sha, None, found)
    try:
        # A fetch by SHA proves only that origin will send the object (a pull request's or a
        # force-pushed commit may still be fetchable), so reachability is checked below too.
        _fetch(repository, sha)
    except _RemoteFailed as error:
        if NOT_THERE.search(str(error)):
            raise _not_on_origin(sha, command) from error
        raise _fetch_refused(repository, sha, error, command) from error
    if (found := _commit(repository, sha)) is None:
        raise _not_on_origin(sha, command)
    _require_on_origin(repository, found, command)
    return Pinned(sha, None, found)


def _short_sha(repository: Path, prefix: str) -> list[str]:
    """Commits whose SHA starts with `prefix`, read from the object store, never from refs."""
    listed = _git(repository, "rev-parse", f"--disambiguate={prefix.lower()}")
    objects = listed.stdout.split() if listed.returncode == 0 else []
    if not objects:
        return []
    types = subprocess.run(
        ["git", "-C", str(repository), "cat-file", "--batch-check=%(objectname) %(objecttype)"],
        input="\n".join(objects) + "\n",
        capture_output=True,
        text=True,
    ).stdout
    return sorted(line.split()[0] for line in types.splitlines() if line.endswith(" commit"))


def _hex_name(repository: Path, name: str, command: str) -> Pinned:
    """An all-hex name may be origin's branch or tag, or an abbreviated commit."""
    wanted = (f"refs/tags/{name}", f"refs/heads/{name}")
    found = _origin_refs(repository, name, wanted, command)
    commits = _short_sha(repository, name)
    if found and commits:
        forms = sorted(found) + commits
        raise RevisionRefused(
            f"{name} names {REMOTE}'s "
            + ", ".join(f"{ref} at {sha}" for ref, sha in sorted(found.items()))
            + f" and the commit{'s' if len(commits) > 1 else ''} {', '.join(commits)}; next: "
            + ", or ".join(f"{command} --rev {form}" for form in forms)
        )
    if found:
        return _from_origin(repository, name, wanted, command, found)
    if len(commits) > 1:
        raise RevisionRefused(
            f"{name} is ambiguous: {', '.join(commits)}; next: "
            + ", or ".join(f"{command} --rev {sha}" for sha in commits)
        )
    if commits:
        _require_on_origin(repository, commits[0], command)
        return Pinned(name, None, commits[0])
    raise RevisionRefused(
        f"{REMOTE} has no branch or tag {name}, and no commit in the app repository starts "
        f"with {name}; if it is a commit not fetched yet, cobox fetches it by its full SHA; "
        f"next: {command} --rev <full-sha>, or git push {REMOTE} {name}, "
        f"or use your checkout: {command} --source <checkout> --rev {name}"
    )


def pin(
    repository: Path, rev: str, *, setting: str = "repository", command: str = "cobox deploy --fork"
) -> Pinned:
    """The commit a request's `rev` names when the request names no checkout of its own.

    A name means the remote's branch or tag, asked of the remote and fetched; the
    repository's own branches are never read for it, and a commit must be on the
    remote. `command` is the request's own command without `--rev`, which a refusal's
    next step completes. See ADR 0024."""
    repository = Path(repository)
    if not repository.is_dir():
        raise AppContractError(
            f"app repository {repository} does not exist; next: check {setting} in cobox's config"
        )
    unknown = f"{rev!r} is not a branch, tag or commit; next: {command} --rev <revision>"
    match = ANCESTRY.fullmatch(rev)
    if not rev or match is None or rev.startswith("-"):
        raise RevisionRefused(unknown)
    name, path = match["name"], match["path"]
    token = _DEADLINE.set(time.monotonic() + REMOTE_BUDGET)
    try:
        pinned = _pin_name(repository, name, setting=setting, command=command, unknown=unknown)
    finally:
        _DEADLINE.reset(token)
    if not path:
        return pinned
    sha = _commit(repository, f"{pinned.commit}{path}")
    if sha is None:
        raise RevisionRefused(
            f"{rev} names no commit: {pinned.commit} has no {path}; "
            f"next: {command} --rev {shlex.quote(name)}"
        )
    return Pinned(rev, pinned.ref, sha, pinned.notice)


def _pin_name(repository: Path, rev: str, *, setting: str, command: str, unknown: str) -> Pinned:
    tracking = f"refs/remotes/{REMOTE}/"
    if rev == "HEAD":
        # The repository's current revision, as for a request with no revision.
        ref, sha = current(repository, setting=setting)
        return Pinned(rev, ref, sha)
    if rev.startswith((tracking, f"{REMOTE}/")):
        # The remote-tracking ref as last fetched: the offline form.
        branch = rev.removeprefix(tracking).removeprefix(f"{REMOTE}/")
        ref = tracking + branch
        sha = _commit(repository, ref)
        if sha is None:
            raise RevisionRefused(
                f"the app repository has no {REMOTE}/{branch}: it was never fetched; "
                f"next: {command} --rev {shlex.quote(branch)}, which asks {REMOTE}"
            )
        return Pinned(rev, ref, sha)
    if FULL_SHA.fullmatch(rev):
        return _full_sha(repository, rev, command)
    if SHORT_SHA.fullmatch(rev):
        return _hex_name(repository, rev, command)
    # A full ref is origin's ref exactly; a bare name is origin's branch or tag.
    wanted = (rev,) if rev.startswith("refs/") else (f"refs/tags/{rev}", f"refs/heads/{rev}")
    for ref in wanted:
        if _git(repository, "check-ref-format", ref).returncode:
            raise RevisionRefused(unknown)
    return _from_origin(repository, rev, wanted, command)
