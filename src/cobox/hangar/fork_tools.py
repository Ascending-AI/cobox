"""Pluggable fork backend: built-in git-worktree and the external fork-tool contract."""

import json
import shlex
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

from cobox.core import daemon_leases, infra, ownership, shell
from cobox.core.config import BUILTIN_FORK_TOOL
from cobox.core.ledger import INSTANCE_RE, fork_intent_in_flight
from cobox.hangar import git_worktree


def is_builtin(tool: str) -> bool:
    return tool == BUILTIN_FORK_TOOL


def capabilities(tool):
    if is_builtin(tool):
        return True
    try:
        result = shell.run([tool, "help"], timeout=30)
        help_text = result.stdout + result.stderr
        return result.returncode == 0 and "--stamp" in help_text
    except (OSError, subprocess.SubprocessError):
        return False


def create_argv(config, app: str, instance: str, *, stamp: dict | None, stamped: bool) -> list[str]:
    if is_builtin(config.fork_tool):
        entry = infra.app_entry(config, app)
        repo = entry.repository
        if repo is None:
            raise RuntimeError(
                f"cannot create {BUILTIN_FORK_TOOL} fork for {app}: "
                f"{entry.repository_setting} is not set; "
                f"next: set {entry.repository_setting} in cobox's config"
            )
        if not repo.is_dir():
            raise RuntimeError(
                f"cannot create {BUILTIN_FORK_TOOL} fork for {app}: repository {repo} "
                f"does not exist; next: check {entry.repository_setting} in cobox's config"
            )
        return [
            sys.executable,
            "-m",
            "cobox.hangar.git_worktree",
            "fork",
            "--root",
            str(config.forks_root),
            "--repo",
            str(repo),
            "--stamp",
            json.dumps(stamp),
            app,
            instance,
        ]
    argv = [config.fork_tool, "fork"]
    if stamped:
        argv += ["--stamp", json.dumps(stamp)]
    return argv + [app, instance]


def manual_remove_command(
    config, tool: str, app: str | None, instance: str, checkout: str | Path | None = None
) -> str:
    if is_builtin(tool):
        target = (
            Path(checkout)
            if checkout
            else git_worktree.fork_path(config.forks_root, app or "APP", instance)
        )
        entry = infra.row_app(config, {"app": app})
        if entry and entry.repository:
            return shlex.join(
                ["git", "-C", str(entry.repository), "worktree", "remove", "--force", str(target)]
            )
        return shlex.join(["git", "worktree", "remove", "--force", str(target)])
    return shlex.join([tool, "rm", app or "APP", instance])


def lookup(intent, *, config=None):
    tool, app, instance = (intent[key] for key in ("fork_tool", "app", "instance"))
    if is_builtin(tool):
        if config is None:
            raise RuntimeError(f"config is required to look up {BUILTIN_FORK_TOOL} forks")
        recorded = intent.get("checkout_path")
        item = None
        if recorded:
            recorded_path = Path(recorded)
            if (
                recorded_path.parent.is_symlink()
                or recorded_path.exists()
                or recorded_path.is_symlink()
            ):
                item = git_worktree.inspect_entry(
                    app,
                    instance,
                    recorded_path,
                    legacy_stamp_names=config.legacy_fork_stamp_names,
                )
        if item is None:
            item = git_worktree.lookup(
                config.forks_root,
                app,
                instance,
                legacy_stamp_names=config.legacy_fork_stamp_names,
            )
        if item is None:
            return None
        if item["error"] is not None:
            raise RuntimeError(f"fork stamp unreadable: {item['error']}")
        if not isinstance(item["path"], str) or not Path(item["path"]).is_absolute():
            raise ValueError("fork lookup returned an invalid path")
        return item
    if not capabilities(tool):
        raise RuntimeError(f"{tool} cannot be asked for stamped forks")
    result = shell.run([tool, "ls", "--json", app], timeout=30)
    if result.returncode:
        raise RuntimeError(f"{tool} ls --json failed: {result.stderr.strip()}")
    data = json.loads(result.stdout)
    forks = data["forks"]
    if not isinstance(forks, list) or any(
        not isinstance(item, dict)
        or not all(key in item for key in ("repo", "name", "path", "kind", "stamp", "error"))
        or not all(
            isinstance(item[key], str) and item[key] for key in ("repo", "name", "path", "kind")
        )
        or (item["stamp"] is not None and not isinstance(item["stamp"], str))
        for item in forks
    ):
        raise ValueError("fork lookup returned an invalid listing")
    matches = [item for item in forks if item["repo"] == app and item["name"] == instance]
    if not matches:
        return None
    if len(matches) != 1:
        raise ValueError("fork lookup returned duplicate names")
    item = matches[0]
    if item["error"] is not None:
        raise RuntimeError(f"fork stamp unreadable: {item['error']}")
    if not isinstance(item["path"], str) or not Path(item["path"]).is_absolute():
        raise ValueError("fork lookup returned an invalid path")
    return item


def expected(config, intent):
    return dict(
        daemon=config.require_daemon_id(),
        deployment=intent["deployment_uid"],
        instance=intent["instance"],
        created=True,
    )


def inspect(config, intent, *, item=...):
    if (
        intent["pid"]
        and intent.get("tool_pid") is None
        and intent["boot_id"] == daemon_leases.boot_id()
    ):
        raise RuntimeError(
            "fork tool process was not recorded; cannot establish that its call ended"
        )
    if item is ...:
        item = lookup(intent, config=config)
    if item is None:
        return None
    value = expected(config, intent)
    # The lookup's stamp and the checkout's own stamp must both agree. A lookup
    # error is unknown even if the path happens to have a readable marker.
    ownership.check(
        ownership.decode(item["stamp"]),
        value,
        "recover",
        f"fork {item['path']}",
        tool=intent["fork_tool"],
    )
    ownership.check(
        ownership.read_fork(item["path"], legacy_names=config.legacy_fork_stamp_names),
        value,
        "recover",
        f"fork {item['path']}",
        tool="git",
    )
    return item


def same_checkout(left, right):
    return bool(left and right and Path(left).resolve() == Path(right).resolve())


def checkout_matches_intent(config, intent, checkout, *, fork_path=None):
    """Link a checkout to this call by its path or creation stamp, never its name."""
    if not checkout:
        return False
    if same_checkout(intent["checkout_path"] or fork_path, checkout):
        return True
    stamp = ownership.read_fork(checkout, legacy_names=config.legacy_fork_stamp_names)
    return not stamp.error and all(
        (stamp.value or {}).get(key) == val for key, val in expected(config, intent).items()
    )


def checkout_intent(config, ledger, checkout):
    """Find an open call linked to a checkout by its recorded path or stamp."""
    for intent in ledger.list_fork_intents():
        if checkout_matches_intent(config, intent, checkout):
            return intent
    return None


LOOKUP_ERRORS = (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError)


def observe_interrupted(intent, *, config=None):
    """Ask the tool outside lifecycle locks, retaining unknown lookup evidence."""
    try:
        return lookup(intent, config=config), None
    except LOOKUP_ERRORS as error:
        return None, str(error)


def live_checkout_rows(ledger, *paths):
    """Every live checkout holder counts, regardless of instance or kind."""
    return [
        row
        for row in ledger.list_deployments()
        if row["state"] != "gone"
        and any(same_checkout(row["checkout_path"], path) for path in paths)
    ]


def recovery_hold(ledger, intent, *, fork_path=None):
    """An uncovered intent cannot authorize removing a checkout in use."""
    if rows := live_checkout_rows(ledger, intent["checkout_path"], fork_path):
        return f"live deployment {rows[0]['instance']} uses the fork as its checkout"
    return None


def assess_interrupted(config, ledger, intent, *, observation=...):
    """One recovery rule for reporting and forgetting interrupted fork intents."""
    if row_owns_fork(config, ledger, intent):
        return "covered", "live row owns the fork"
    item, error = observe_interrupted(intent, config=config) if observation is ... else observation
    if error is None:
        if row_owns_fork(config, ledger, intent, fork_path=item["path"] if item else None):
            return "covered", "live row owns the fork"
        if item is not None and (hold := recovery_hold(ledger, intent, fork_path=item["path"])):
            return "unknown", hold
        try:
            inspect(config, intent, item=item)
            if item is not None:
                return "recoverable", "matching stamped creation awaits recovery"
            detail = "tool reports no fork"
        except LOOKUP_ERRORS as failure:
            detail = str(failure)
    else:
        detail = error
        if hold := recovery_hold(ledger, intent):
            return "unknown", hold
    if intent["instance"] in ledger.protected_instances(config.protected):
        return "unknown", f"instance {intent['instance']} is protected; {detail}"
    rows = [row for row in ledger.list_deployments() if row["state"] != "gone"]
    # A missing or unreadable checkout supplies no ownership evidence, but its
    # recorded path can still be compared. Never require row teardown to drop
    # only an uncovered intent.
    unrelated = error is None and (
        item is None
        or all(
            row["checkout_path"] and not same_checkout(row["checkout_path"], item["path"])
            for row in rows
        )
    )
    return ("unrelated" if unrelated else "unknown"), detail


def forget_interrupted(config, ledger, instance):
    """Drop only uncovered, unrecoverable intents, preserving every live row."""
    from cobox.hangar import lifecycle

    observations = {
        intent["id"]: observe_interrupted(intent, config=config)
        for intent in ledger.list_fork_intents()
        if intent["instance"] == instance and not fork_intent_in_flight(intent)
    }
    with lifecycle.deployment_lock(config, instance):
        covered = []
        for intent in ledger.list_fork_intents():
            if intent["instance"] != instance or fork_intent_in_flight(intent):
                continue
            if intent["id"] not in observations:
                raise RuntimeError("fork intent changed during lookup; next: cobox gc")
            status, _ = assess_interrupted(
                config, ledger, intent, observation=observations[intent["id"]]
            )
            if status == "recoverable":
                raise RuntimeError(f"fork for {instance} awaits stamped recovery; next: cobox gc")
            if status == "covered":
                covered.append(intent["id"])
        return ledger.forget_fork_intents(instance, exclude=covered)


def require_checkout_available(config, ledger, checkout):
    stamp = ownership.read_fork(checkout, legacy_names=config.legacy_fork_stamp_names)
    daemon = stamp.daemon
    if stamp.error or (stamp.value and not (isinstance(daemon, str) and daemon)):
        problem = stamp.error or "invalid daemon id"
        raise ownership.NotOwned(
            f"checkout {checkout}: fork stamp unreadable ({problem}); "
            "inspect its Git directory to identify the owner",
            shlex.join(["git", "-C", str(checkout), "rev-parse", "--absolute-git-dir"]),
        )
    if daemon and daemon != config.require_daemon_id():
        holder = stamp.value.get("instance")
        command = (
            f"cobox show {holder}"
            if isinstance(holder, str) and INSTANCE_RE.fullmatch(holder)
            else "cobox ls"
        )
        raise ownership.NotOwned(
            f"checkout {checkout} is owned by daemon {daemon}; "
            "run the next command against the owning daemon",
            command,
        )
    intent = checkout_intent(config, ledger, checkout)
    if intent:
        raise RuntimeError(
            f"checkout {checkout} has an open fork intent for {intent['instance']}; "
            "recover it before retrying deploy with --fork; next: cobox gc"
        )


def row_owns_fork(config, ledger, intent, *, fork_path=None):
    """A live row's verified marker hands recovery to that incarnation.

    A checkout deployment can hold a fork without having created it. Its marker,
    tool and app must agree; an instance name alone never covers an intent.
    """
    path = intent["checkout_path"] or fork_path
    if not path:
        return False
    for row in ledger.list_deployments():
        if (
            row["instance"] == intent["instance"]
            and row["state"] != "gone"
            and row["uid"]
            and row["checkout_path"]
            and row["app"] == intent["app"]
            and (row["fork_tool"] or config.fork_tool) == intent["fork_tool"]
        ):
            if not same_checkout(path, row["checkout_path"]):
                continue
            value = expected(config, intent) | {
                "deployment": row["uid"],
                "created": bool(row["fork_created"]),
            }
            stamp = ownership.read_fork(
                row["checkout_path"], legacy_names=config.legacy_fork_stamp_names
            )
            return not stamp.error and all(
                (stamp.value or {}).get(key) == val for key, val in value.items()
            )
    return False


def remove(config, ledger, deployment, checked):
    """The fork removal effect shared with ordinary failed deployment cleanup."""
    ownership.check_fork(config, deployment, "remove", ledger=ledger)
    tool = deployment.fork_tool or config.fork_tool
    if is_builtin(tool):
        git_worktree.remove(Path(deployment.checkout_path))
        return
    checked(
        [tool, "rm", deployment.app, deployment.instance],
        timeout=300,
    )


def recover(config, ledger, provisioner, result, *, dry_run):
    from cobox.hangar import lifecycle

    for candidate in ledger.interrupted_fork_intents():
        intent = candidate
        instance = intent["instance"]

        def lock(instance=instance):
            return nullcontext() if dry_run else lifecycle.deployment_lock(config, instance)

        def current(candidate=candidate):
            row = ledger.get_fork_intent(candidate["id"])
            return row if row and not fork_intent_in_flight(row) else None

        try:
            with lock():
                intent = current()
                if intent is None:
                    continue
                if row_owns_fork(config, ledger, intent):
                    if not dry_run:
                        ledger.clear_fork_intent(intent["id"])
                    continue
            # Help and listing may block. Neither runs under a lifecycle lock.
            item = lookup(intent, config=config)
            with lock():
                intent = current()
                if intent is None:
                    continue
                status, _ = assess_interrupted(config, ledger, intent, observation=(item, None))
                if status == "covered":
                    if not dry_run:
                        ledger.clear_fork_intent(intent["id"])
                    continue
                if status == "unrelated" and item is None:
                    # A legacy call with no recorded tool process can still finish
                    # after an empty listing. Absence alone cannot end its intent.
                    inspect(config, intent, item=item)
                    if not dry_run:
                        ledger.clear_fork_intent(intent["id"])
                    continue
                if status != "recoverable":
                    continue
                row = SimpleNamespace(
                    uid=intent["deployment_uid"],
                    instance=instance,
                    checkout_path=item["path"],
                    app=intent["app"],
                    fork_tool=intent["fork_tool"],
                )
                if not dry_run:
                    ledger.record_fork_result(intent["id"], item["path"])
                    if recovery_hold(ledger, intent, fork_path=item["path"]):
                        continue
                    try:
                        remove(config, ledger, row, provisioner._checked)
                    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                        ledger.note_fork_recovery_failure(intent["id"], error)
                        raise
                    ledger.append_event(
                        "gc.reclaimed",
                        instance,
                        json.dumps(
                            dict(
                                intent=intent["id"], deployment=row.uid, checkout=row.checkout_path
                            )
                        ),
                    )
                    ledger.clear_fork_intent(intent["id"])
                result["reclaim"].append(
                    dict(
                        instance=instance,
                        resource=f"fork {item['path']}",
                        evidence=f"fork intent {intent['id']} and matching creation stamp",
                    )
                )
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            # The report repeats lookup and includes its precise refusal and remedy.
            continue
