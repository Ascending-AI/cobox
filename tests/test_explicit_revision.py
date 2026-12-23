"""A revision named without a checkout of the caller's own means origin's ref (ADR 0024)."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from dataclasses import replace
from pathlib import Path

import pytest
from app_support import git
from command_support import assert_commands_parse
from fastapi.testclient import TestClient

from cobox.core import attempts
from cobox.daemon import create_app
from cobox.fixtures.manager import FixtureManager
from cobox.hangar.app import AppContractError
from cobox.hangar.app.revision import pin
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import DeploymentHooks, HangarFixtureHooks
from cobox.hangar.provision import Provisioner
from cobox.tower.jobs import JobManager, MachineSnapshot

FAKEAPP = Path(__file__).parent / "fixtures/fakeapp"


def commit(checkout, message):
    (checkout / "change.txt").write_text(message + "\n")
    git(checkout, "add", "change.txt")
    git(checkout, "commit", "-qm", message)
    return git(checkout, "rev-parse", "HEAD")


def identify(checkout):
    git(checkout, "config", "user.name", "Cobox tests")
    git(checkout, "config", "user.email", "cobox@example.invalid")


class Repos:
    """A bare origin, an app repository cloned from it as a fork tool's source checkout is,
    and a teammate's clone that pushes to origin."""

    def __init__(self, root: Path, *, template: tuple[Path, str] | None = None):
        self.origin = root / "origin.git"
        self.repository = root / "app"
        self.teammate = root / "teammate"
        if template is not None:
            template_root, self.main = template
            shutil.copytree(template_root / "origin.git", self.origin)
            shutil.copytree(template_root / "teammate", self.teammate)
            shutil.copytree(template_root / "app", self.repository)
            template_origin = str(template_root / "origin.git")
            target_origin = str(self.origin)
            for repo in (self.teammate, self.repository):
                config_file = repo / ".git" / "config"
                config_file.write_text(
                    config_file.read_text().replace(template_origin, target_origin)
                )
            return
        git(root, "init", "-q", "--bare", "-b", "main", str(self.origin))
        shutil.copytree(FAKEAPP, self.teammate)
        git(self.teammate, "init", "-q", "-b", "main")
        identify(self.teammate)
        git(self.teammate, "add", "-A")
        git(self.teammate, "commit", "-qm", "Fake app")
        git(self.teammate, "remote", "add", "origin", str(self.origin))
        git(self.teammate, "push", "-q", "origin", "main")
        git(root, "clone", "-q", str(self.origin), str(self.repository))
        identify(self.repository)
        self.main = git(self.repository, "rev-parse", "HEAD")

    def push(self, branch, message):
        git(self.teammate, "switch", "-q", "-C", branch)
        sha = commit(self.teammate, message)
        git(self.teammate, "push", "-q", "-f", "origin", f"HEAD:refs/heads/{branch}")
        return sha

    def local_refs(self):
        """The repository's own branches and tags, which Cobox must never create or move."""
        return git(self.repository, "for-each-ref", "refs/heads", "refs/tags")

    def tracking(self, branch):
        result = subprocess.run(
            ["git", "-C", str(self.repository), "rev-parse", "--verify", "--quiet",
             f"refs/remotes/origin/{branch}"],
            capture_output=True, text=True,
        )  # fmt: skip
        return result.stdout.strip() or None


@pytest.fixture(scope="session")
def _template_repos(tmp_path_factory):
    root = tmp_path_factory.mktemp("template-explicit-repos")
    seed = Repos(root)
    return root, seed.main


@pytest.fixture
def repos(tmp_path, _template_repos):
    return Repos(tmp_path, template=_template_repos)


def test_a_stale_local_branch_reads_origins_and_says_so(repos):
    old = repos.push("feature", "first")
    git(repos.repository, "fetch", "-q", "origin")
    git(repos.repository, "branch", "feature", "origin/feature")
    new = repos.push("feature", "second")
    before = repos.local_refs()

    pinned = pin(repos.repository, "feature")

    assert (pinned.requested, pinned.ref, pinned.commit) == ("feature", "refs/heads/feature", new)
    assert repos.tracking("feature") == new
    assert pinned.notice == (
        f"the app repository's local branch feature is at {old}, not origin's {new}; "
        "cobox read origin's. To deploy the local one, push it, or use --source <checkout>"
    )
    assert repos.local_refs() == before


def test_no_notice_when_the_local_branch_matches(repos):
    assert pin(repos.repository, "main").notice is None


def test_a_branch_only_on_origin_is_fetched_without_a_local_branch(repos):
    sha = repos.push("only-origin", "pushed by a teammate")
    before = repos.local_refs()
    assert repos.tracking("only-origin") is None

    pinned = pin(repos.repository, "only-origin")

    assert pinned.commit == sha and pinned.ref == "refs/heads/only-origin"
    assert repos.tracking("only-origin") == sha
    assert repos.local_refs() == before


def test_a_missing_branch_is_refused_with_the_next_command(repos):
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, "nope")
    assert str(raised.value) == (
        "origin has no branch or tag nope; next: git push origin nope, "
        "or use your checkout: cobox deploy --fork --source <checkout> --rev nope"
    )
    assert_commands_parse(str(raised.value))


def test_an_unpushed_local_branch_is_named_in_the_refusal(repos):
    git(repos.repository, "switch", "-q", "-c", "unpushed")
    sha = commit(repos.repository, "not pushed")
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, "unpushed")
    assert (
        f"origin has no branch or tag unpushed; the app repository's local branch unpushed "
        f"is at {sha} and is not pushed; next: git push origin unpushed" in str(raised.value)
    )


def test_a_tag_and_a_branch_of_one_name_at_different_commits_are_refused(repos):
    tagged = repos.push("main", "tagged")
    git(repos.teammate, "tag", "both")
    git(repos.teammate, "push", "-q", "origin", "both")
    branch = repos.push("both", "branch")
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, "both")
    assert str(raised.value) == (
        f"origin has refs/heads/both at {branch}, refs/tags/both at {tagged}; "
        "next: cobox deploy --fork --rev refs/heads/both, "
        "or cobox deploy --fork --rev refs/tags/both"
    )
    assert_commands_parse(str(raised.value))
    assert pin(repos.repository, "refs/heads/both").commit == branch
    assert pin(repos.repository, "refs/tags/both").commit == tagged


def test_a_tag_resolves_to_its_commit_without_a_local_tag(repos):
    sha = repos.push("main", "release")
    git(repos.teammate, "tag", "-a", "v1", "-m", "Release")
    git(repos.teammate, "push", "-q", "origin", "v1")
    # A local branch of the tag's name, as an earlier attempt once read first.
    git(repos.repository, "branch", "v1", repos.main)
    before = repos.local_refs()

    pinned = pin(repos.repository, "v1")

    assert (pinned.ref, pinned.commit) == ("refs/tags/v1", sha)
    assert repos.local_refs() == before


def test_origin_slash_name_reads_the_last_fetch_and_never_asks_origin(repos):
    old = repos.push("feature", "first")
    git(repos.repository, "fetch", "-q", "origin")
    repos.push("feature", "second")
    shutil.rmtree(repos.origin)  # Any fetch or ls-remote would now fail.

    assert pin(repos.repository, "origin/feature").commit == old
    pinned = pin(repos.repository, "refs/remotes/origin/feature")
    assert (pinned.ref, pinned.commit) == ("refs/remotes/origin/feature", old)
    assert repos.tracking("feature") == old


def test_a_full_sha_missing_locally_is_fetched_from_origin(repos):
    sha = repos.push("elsewhere", "only on origin")
    git(repos.teammate, "push", "-q", "origin", "--delete", "elsewhere")
    git(repos.teammate, "push", "-q", "origin", f"{sha}:refs/heads/kept")

    pinned = pin(repos.repository, sha)

    assert (pinned.ref, pinned.commit) == (None, sha)


def test_a_sha_origin_sends_but_no_branch_or_tag_reaches_is_refused(repos):
    # As a pull request from another fork: fetchable by SHA, on no branch or tag of origin.
    git(repos.origin, "config", "uploadpack.allowAnySHA1InWant", "true")
    sha = repos.push("contribution", "from a pull request")
    git(repos.teammate, "push", "-q", "origin", f"{sha}:refs/pull/1/head")
    git(repos.teammate, "push", "-q", "origin", "--delete", "contribution")
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, sha)
    assert str(raised.value).startswith(f"commit {sha} is not on origin; next: git push")


def test_a_sha_not_on_origin_is_refused(repos):
    missing = "1" * 40
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, missing)
    assert str(raised.value) == (
        f"commit {missing} is not on origin; "
        f"next: git push origin {missing}:refs/heads/<branch>, "
        f"then cobox deploy --fork --rev {missing}, "
        f"or use your checkout: cobox deploy --fork --source <checkout> --rev {missing}"
    )
    assert_commands_parse(str(raised.value))


def test_a_local_commit_origin_lacks_is_refused_by_full_and_abbreviated_sha(repos):
    # Forks share the object store: another agent's unpushed commit is present locally.
    git(repos.repository, "switch", "-q", "-c", "unpushed")
    sha = commit(repos.repository, "never pushed")
    for rev in (sha, sha[:12]):
        with pytest.raises(AppContractError) as raised:
            pin(repos.repository, rev)
        assert str(raised.value).startswith(f"commit {sha} is not on origin; next: git push")
        assert_commands_parse(str(raised.value))


def test_a_local_sha_is_accepted_once_origin_reaches_it(repos):
    git(repos.repository, "switch", "-q", "-c", "pushed-later")
    sha = commit(repos.repository, "pushed after it was made")
    git(repos.repository, "push", "-q", "origin", "HEAD:refs/heads/elsewhere")
    git(repos.repository, "update-ref", "-d", "refs/remotes/origin/elsewhere")
    assert pin(repos.repository, sha).commit == sha


def test_a_sha_on_a_branch_never_fetched_is_accepted_without_new_refs(repos):
    sha = repos.push("unfetched", "first")
    repos.push("unfetched", "tip beyond it")
    # The commit's object is present (another fork fetched it), but its branch tip is not.
    git(repos.repository, "fetch", "-q", "--no-write-fetch-head", "origin", sha)
    before = git(repos.repository, "for-each-ref")

    assert pin(repos.repository, sha).commit == sha
    assert git(repos.repository, "for-each-ref") == before


def test_an_abbreviated_sha_resolves_locally(repos):
    pinned = pin(repos.repository, repos.main[:10])
    assert (pinned.ref, pinned.commit) == (None, repos.main)


def test_head_is_the_current_revision(repos):
    git(repos.repository, "switch", "-q", "-c", "elsewhere")
    commit(repos.repository, "local HEAD moved")
    pinned = pin(repos.repository, "HEAD")
    assert (pinned.ref, pinned.commit) == ("refs/remotes/origin/main", repos.main)


def test_ancestry_applies_to_origins_commit(repos):
    first = repos.push("feature", "first")
    repos.push("feature", "second")
    pinned = pin(repos.repository, "feature~1")
    assert (pinned.requested, pinned.ref, pinned.commit) == (
        "feature~1",
        "refs/heads/feature",
        first,
    )


def test_an_unreachable_origin_offers_the_last_fetch_of_a_fetched_branch(repos):
    repos.push("feature", "first")
    git(repos.repository, "fetch", "-q", "origin")
    shutil.rmtree(repos.origin)
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, "feature")
    message = str(raised.value)
    assert message.startswith("could not ask origin for feature: fatal: ")
    assert "does not appear to be a git repository" in message
    assert message.endswith(
        "; origin/feature is its last fetch; "
        "next: cobox deploy --fork --rev origin/feature, "
        "or cobox deploy --fork --source <checkout> --rev feature"
    )
    assert_commands_parse(message)


@pytest.mark.parametrize("rev", ["v1", "refs/tags/v1", "never-fetched"])
def test_an_unreachable_origin_offers_only_a_sha_without_a_tracking_ref(repos, rev):
    git(repos.teammate, "tag", "v1")
    git(repos.teammate, "push", "-q", "origin", "v1")
    git(repos.repository, "fetch", "-q", "origin", "refs/tags/v1:refs/tags/v1")
    shutil.rmtree(repos.origin)
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, rev)
    message = str(raised.value)
    assert message.endswith(f"; next: cobox deploy --fork --source <checkout> --rev {rev}")
    assert "origin/" not in message.partition("; next: ")[2]
    assert_commands_parse(message)


def test_origin_slash_name_never_fetched_points_at_the_name(repos):
    repos.push("pushed", "on origin only")
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, "origin/pushed")
    assert str(raised.value) == (
        "the app repository has no origin/pushed: it was never fetched; "
        "next: cobox deploy --fork --rev pushed, which asks origin"
    )
    assert_commands_parse(str(raised.value))


def test_an_all_hex_branch_and_a_local_commit_of_that_prefix_are_refused(repos):
    git(repos.repository, "switch", "-q", "-c", "local")
    local = commit(repos.repository, "a local commit")
    name = local[:8]
    branch = repos.push(name, "origin's branch named like the commit")
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, name)
    assert str(raised.value) == (
        f"{name} names origin's refs/heads/{name} at {branch} and the commit {local}; "
        f"next: cobox deploy --fork --rev refs/heads/{name}, "
        f"or cobox deploy --fork --rev {local}"
    )
    assert_commands_parse(str(raised.value))
    assert pin(repos.repository, f"refs/heads/{name}").commit == branch


def test_an_all_hex_branch_only_on_origin_is_read_as_the_branch(repos):
    sha = repos.push("deadbeefcafe", "an all-hex branch name")
    pinned = pin(repos.repository, "deadbeefcafe")
    assert (pinned.ref, pinned.commit) == ("refs/heads/deadbeefcafe", sha)


def test_an_unknown_hex_name_mentions_the_full_sha_form(repos):
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, "abcdef12")
    message = str(raised.value)
    assert "no commit in the app repository starts with abcdef12" in message
    assert "if it is a commit not fetched yet, cobox fetches it by its full SHA" in message
    assert "next: cobox deploy --fork --rev <full-sha>, or git push origin abcdef12" in message
    assert_commands_parse(message)


def test_names_are_quoted_in_next_commands(repos):
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, "odd$name")
    message = str(raised.value)
    assert "next: git push origin 'odd$name'" in message
    assert "--rev 'odd$name'" in message
    assert_commands_parse(message)


def test_refusals_for_unreadable_revisions_name_a_command(repos):
    for rev in ("bad..name", f"{repos.main}~5"):
        with pytest.raises(AppContractError) as raised:
            pin(repos.repository, rev)
        assert_commands_parse(str(raised.value))


def test_an_unanswering_origin_is_refused_within_the_resolution_deadline(repos, monkeypatch):
    from cobox.hangar.app import revision

    monkeypatch.setattr(revision, "REMOTE_BUDGET", 3)
    monkeypatch.setattr(revision, "RETRY_WAITS", (0.1, 0.1))
    original = revision._git
    calls = []

    def hanging(repository, *args, timeout=None):
        if args[0] in {"ls-remote", "fetch"}:
            calls.append(timeout)
            time.sleep(min(timeout, 1))
            raise subprocess.TimeoutExpired(["git", *args], timeout)
        return original(repository, *args, timeout=timeout)

    monkeypatch.setattr(revision, "_git", hanging)
    started = time.monotonic()
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, "feature")
    assert time.monotonic() - started < 4
    # Each retry gets only what is left of the deadline, and none starts too late.
    assert len(calls) >= 2 and all(timeout <= 3 for timeout in calls)
    assert calls == sorted(calls, reverse=True)
    assert "timed out" in str(raised.value)


# A SHA no tip in the app repository reaches: origin's missing tips are fetched in batches.


def unfetched_commit(repos):
    """A commit present locally (another fork fetched it) that only a branch of origin the
    app repository lacks reaches, as `target` sorts after every other branch."""
    sha = repos.push("target", "reached only from target")
    repos.push("target", "target's tip")
    git(repos.repository, "fetch", "-q", "--no-write-fetch-head", "origin", sha)
    return sha


def add_branches(repos, count):
    """`count` branches on origin, each at its own commit off main, in one push."""
    refspecs = []
    for index in range(count):
        tree = git(repos.teammate, "rev-parse", "main^{tree}")
        sha = git(repos.teammate, "commit-tree", tree, "-p", "main", "-m", f"branch {index}")
        refspecs.append(f"{sha}:refs/heads/b-{index:02}")
    git(repos.teammate, "push", "-q", "origin", *refspecs)


def prune(origin):
    git(origin, "reflog", "expire", "--expire=now", "--all")
    git(origin, "gc", "-q", "--prune=now")


class UploadPack:
    """Origin's upload-pack behind a wrapper that counts its calls and, from call
    `slow_after + 1` on, records its PID and hangs."""

    def __init__(self, repos, root: Path):
        self.root = root
        root.mkdir()
        script = root / "upload-pack"
        script.write_text(
            "#!/bin/sh\n"
            f"d={root}\n"
            'n=$(( $(cat "$d/count" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$d/count"\n'
            'if [ -e "$d/slow" ] && [ "$n" -gt "$(cat "$d/slow")" ]; then\n'
            '  echo "$$" >> "$d/pids"; exec sleep 60\n'
            "fi\n"
            'exec git upload-pack "$@"\n'
        )
        script.chmod(0o755)
        git(repos.repository, "config", "remote.origin.uploadpack", str(script))

    def slow_after(self, calls: int | None):
        slow = self.root / "slow"
        slow.unlink(missing_ok=True)
        if calls is not None:
            slow.write_text(str(calls))

    def calls(self) -> int:
        count = self.root / "count"
        return int(count.read_text()) if count.exists() else 0

    def pids(self) -> list[int]:
        pids = self.root / "pids"
        return [int(line) for line in pids.read_text().split()] if pids.exists() else []


def alive(pid: int) -> bool:
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except (FileNotFoundError, ProcessLookupError):
        return False
    return state != "Z"


@pytest.fixture
def short_deadline(monkeypatch):
    from cobox.hangar.app import revision

    monkeypatch.setattr(revision, "REMOTE_TIMEOUT", 1)
    monkeypatch.setattr(revision, "REMOTE_BUDGET", 4)
    monkeypatch.setattr(revision, "RETRY_WAITS", (0.1, 0.1))


def present(repos, shas):
    listed = subprocess.run(
        ["git", "-C", str(repos.repository), "cat-file", "--batch-check=%(objectname)"],
        input="".join(f"{sha}\n" for sha in shas), capture_output=True, text=True,
    ).stdout  # fmt: skip
    return {line for line in listed.splitlines() if " " not in line}


def test_tips_fetched_before_the_deadline_are_kept_for_the_next_request(
    repos, tmp_path, short_deadline
):
    add_branches(repos, 20)
    sha = unfetched_commit(repos)
    branches = git(repos.origin, "for-each-ref", "--format=%(objectname)", "refs/heads/b-*")
    tips = branches.split()
    upload = UploadPack(repos, tmp_path / "upload-pack")
    # The listing and the first batch answer; every later fetch hangs.
    upload.slow_after(2)

    started = time.monotonic()
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, sha)
    assert time.monotonic() - started < 6
    message = str(raised.value)
    assert message.startswith(f"could not ask origin for {sha}: ")
    assert "8 of origin's tips were fetched and are kept" in message
    assert f"next: cobox deploy --fork --rev {sha}, which continues" in message
    assert_commands_parse(message)
    assert len(present(repos, tips)) == 8

    upload.slow_after(None)
    before = upload.calls()
    assert pin(repos.repository, sha).commit == sha
    # One listing and two batches for the 13 tips left; all 21 would take three.
    assert upload.calls() - before == 3


def test_a_tip_deleted_or_moved_after_the_listing_does_not_fail_the_check(repos, monkeypatch):
    from cobox.hangar.app import revision

    add_branches(repos, 4)
    tree = git(repos.teammate, "rev-parse", "main^{tree}")
    sha = git(repos.teammate, "commit-tree", tree, "-p", "main", "-m", "the commit asked for")
    moved = git(repos.teammate, "commit-tree", tree, "-p", sha, "-m", "moving, force-pushed")
    old = git(repos.teammate, "commit-tree", tree, "-p", "main", "-m", "moving, before")
    git(repos.teammate, "push", "-q", "origin", f"{sha}:refs/heads/tmp", f"{old}:refs/heads/moving")
    git(repos.repository, "fetch", "-q", "--no-write-fetch-head", "origin", sha)
    git(repos.teammate, "push", "-q", "origin", "--delete", "tmp")
    prune(repos.origin)
    original, changed = revision._present, []

    def then_origin_changes(repository, objects):
        # Between the listing and the fetch: one branch deleted, one force-pushed.
        if not changed:
            changed.append(True)
            git(repos.teammate, "push", "-q", "origin", "--delete", "b-02")
            git(repos.teammate, "push", "-q", "-f", "origin", f"{moved}:refs/heads/moving")
            prune(repos.origin)
        return original(repository, objects)

    monkeypatch.setattr(revision, "_present", then_origin_changes)

    assert pin(repos.repository, sha).commit == sha
    assert changed


def test_a_tip_deleted_after_the_listing_still_refuses_an_unreachable_commit(repos, monkeypatch):
    from cobox.hangar.app import revision

    add_branches(repos, 4)
    git(repos.repository, "switch", "-q", "-c", "unpushed")
    sha = commit(repos.repository, "never pushed")
    original = revision._present

    def then_a_branch_goes(repository, objects):
        if git(repos.origin, "for-each-ref", "refs/heads/b-01"):
            git(repos.teammate, "push", "-q", "origin", "--delete", "b-01")
            prune(repos.origin)
        return original(repository, objects)

    monkeypatch.setattr(revision, "_present", then_a_branch_goes)
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, sha)
    assert str(raised.value).startswith(f"commit {sha} is not on origin; next: git push")


def test_a_hanging_fetch_is_refused_by_the_deadline_and_leaves_no_git_helper(
    repos, tmp_path, short_deadline
):
    add_branches(repos, 3)
    sha = unfetched_commit(repos)
    upload = UploadPack(repos, tmp_path / "upload-pack")
    upload.slow_after(1)  # The listing answers; every fetch hangs.

    started = time.monotonic()
    with pytest.raises(AppContractError) as raised:
        pin(repos.repository, sha)
    assert time.monotonic() - started < 6
    assert str(raised.value).startswith(f"could not ask origin for {sha}: git fetch timed out")
    assert_commands_parse(str(raised.value))
    pids = upload.pids()
    assert pids
    deadline = time.monotonic() + 2
    while any(alive(pid) for pid in pids) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert not [pid for pid in pids if alive(pid)]


# Through the API: deploy and the fixture endpoints resolve the same way.


@pytest.fixture
def legacy_forktool(tmp_path, monkeypatch):
    # A report-only fork tool, whatever external fork tool the host has installed.
    directory = tmp_path / "legacy-forktool-bin"
    directory.mkdir()
    forktool = directory / "forktool"
    forktool.write_text(
        "#!/bin/sh\n[ \"$1\" = help ] && { echo 'fork APP NAME; rm APP NAME'; exit 0; }\nexit 99\n"
    )
    forktool.chmod(0o755)
    monkeypatch.setenv("PATH", f"{directory}:{os.environ['PATH']}")


@pytest.fixture
def client(config, ledger, repos, monkeypatch, tmp_path, legacy_forktool):
    config = replace(
        config, repository=repos.repository, secrets_source=repos.repository / "secrets.env"
    )
    (repos.repository / "secrets.env").write_text("test secret")
    monkeypatch.setattr(Provisioner, "_prepare_checkout", lambda *args: None)
    monkeypatch.setattr("cobox.api.launch", lambda *args: None)
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda *args: False)
    monkeypatch.setattr(Discovery, "discover_deployments", lambda *args: [])
    original = Provisioner._checked

    def checked(argv, **kwargs):
        # The fork tool: a clone of the repository, keyed by app and instance.
        if argv[1:2] == ["fork"]:
            checkout = tmp_path / "forks" / argv[3]
            git(tmp_path, "clone", "-q", str(repos.repository), str(checkout))
            return str(checkout)
        return original(argv, **kwargs)

    monkeypatch.setattr(Provisioner, "_checked", staticmethod(checked))
    jobs = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=lambda: MachineSnapshot(
            load1=1,
            cores=4,
            mem_available_bytes=100 * 1024**3,
            pg_client_backends=1,
            pg_max_connections=1000,
            qdrant_resident_bytes=1,
            qdrant_allocated_bytes=1,
            qdrant_memory_limit_bytes=1000,
        ),
    )
    app = create_app(
        config,
        ledger,
        Discovery(config),
        jobs,
        Provisioner(config, ledger, Discovery(config)),
        FixtureManager(config, ledger.database, hooks=HangarFixtureHooks()),
        start_reconciler=False,
    )
    with TestClient(app) as client:
        yield client


def deploy(client, rev, **extra):
    return client.post(
        "/api/deployments",
        json={"instance": "sample", "rev": rev, "fork": True, "owner": "owner"} | extra,
    )


def test_deploy_reads_origins_branch_over_a_stale_local_one(client, ledger, repos):
    old = repos.push("feature", "first")
    git(repos.repository, "fetch", "-q", "origin")
    git(repos.repository, "branch", "feature", "origin/feature")
    new = repos.push("feature", "second")

    response = deploy(client, "feature")

    assert response.status_code == 201, response.text
    body = response.json()
    assert body["deployment"]["checkout_revision"] == new
    assert body["pinned_revision"]["requested"] == "feature"
    assert body["pinned_revision"]["ref"] == "refs/heads/feature"
    assert body["pinned_revision"]["commit"] == new
    assert old in body["pinned_revision"]["notice"]
    assert ledger.get_deployment("sample").checkout_revision == new
    attempts.flush(ledger.database)
    with ledger.database.transaction() as connection:
        recorded = connection.execute(
            "SELECT requested_revision, target_revision FROM attempt WHERE kind='deploy'"
        ).fetchone()
    assert tuple(recorded) == ("feature", new)
    assert git(repos.repository, "rev-parse", "refs/heads/feature") == old


def test_deploy_with_source_keeps_gits_own_order(client, ledger, repos):
    repos.push("feature", "first")
    git(repos.repository, "fetch", "-q", "origin")
    git(repos.repository, "switch", "-q", "-c", "feature", "origin/feature")
    local = commit(repos.repository, "local, unpushed")
    git(repos.repository, "switch", "-q", "main")

    response = deploy(client, "feature", source=str(repos.repository))

    assert response.status_code == 201, response.text
    assert response.json()["deployment"]["checkout_revision"] == local
    assert "pinned_revision" not in response.json()


def test_deploy_of_a_missing_branch_is_refused_before_any_deployment(client, ledger, repos):
    response = deploy(client, "nope")

    assert response.status_code == 409
    [blocker] = response.json()["detail"]["blockers"]
    assert blocker["code"] == "revision_refused"
    assert blocker["reason"].startswith("origin has no branch or tag nope; next: git push")
    assert "cobox deploy --fork --instance sample --owner owner --ttl" in blocker["reason"]
    assert ledger.list_deployments() == []
    attempts.flush(ledger.database)
    with ledger.database.transaction() as connection:
        recorded = connection.execute(
            "SELECT requested_revision, target_revision, reason_code FROM attempt"
        ).fetchone()
    # A name that resolved to nothing is not recorded as a target.
    assert tuple(recorded) == ("nope", None, "revision_refused")


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/api/fixtures/build", {"recipe": "corpus", "rev": "nope"}),
        ("/api/fixtures/ensure", {"recipe": "corpus", "rev": "nope"}),
    ],
)
def test_fixture_requests_ask_origin_too(client, path, body):
    response = client.post(path, json=body)

    assert response.status_code == 409
    [blocker] = response.json()["detail"]["blockers"]
    assert blocker["code"] == "revision_refused"
    assert blocker["reason"].startswith("origin has no branch or tag nope")
    command = f"cobox fixture {path.rsplit('/', 1)[-1]} --recipe corpus"
    assert command in blocker["reason"]
    assert_commands_parse(blocker["reason"])
