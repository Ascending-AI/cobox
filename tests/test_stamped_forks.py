"""Crash boundaries use an executable fork tool and killed creator processes."""

import json
import multiprocessing
import os
import signal
import subprocess
import time
from dataclasses import replace

import pytest

from cobox.core import ownership
from cobox.hangar import fork_tools, unclaimed
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.provision import Provisioner, ProvisionError


def wait_until(predicate):
    deadline = time.monotonic() + 15
    while not predicate():
        assert time.monotonic() < deadline, "crash boundary timed out"
        time.sleep(0.02)


@pytest.fixture
def tool_case(config, ledger, app_repo, tmp_path):
    tool = tmp_path / "forktool"
    root = tmp_path / "forks"
    root.mkdir()
    mode = tmp_path / "mode"
    mode.write_text("normal")
    tool.write_text(
        "#!/usr/bin/env python3\n"
        "import os,sys\n"
        f"root={str(root)!r}\n"
        f"with open({str(mode)!r}) as _f: mode=_f.read()\n"
        "args=sys.argv[1:]\n"
        'if args[0]=="fork":\n'
        ' if args[1:2]==["--stamp"]:\n'
        '  if len(args)!=5 or any(a.startswith("--") for a in args[3:]): sys.exit(2)\n'
        " else:\n"
        '  if len(args)!=3 or any(a.startswith("--") for a in args[1:]): sys.exit(2)\n'
        'if args[0]=="rm":\n'
        ' if len(args)!=3 or any(a.startswith("--") for a in args[1:]): sys.exit(2)\n'
        'if args[0] in ("fork","rm","ls"):\n'
        ' if args[-2 if args[0]!="ls" else -1] not in ("fakeapp","another-app"): sys.exit(1)\n'
        'if args[0]=="help":\n'
        ' print("fork; ls" if mode.startswith("old") else "fork --stamp TEXT; ls --json")\n'
        " sys.exit(0)\n"
        'if args[0]=="ls":\n'
        " import json\n"
        ' open(os.path.join(root,"ls-called"),"a").close()\n'
        ' if mode=="ls-fail": print("unknown option --json",file=sys.stderr); sys.exit(2)\n'
        ' if len(args)!=3 or args[1]!="--json": sys.exit(2)\n'
        " rows=[]\n"
        " for entry in os.scandir(root):\n"
        "  if not entry.is_dir(): continue\n"
        "  p=entry.path\n"
        '  f=os.path.join(p,".git","cobox-owner.json")\n'
        '  with open(os.path.join(p,".git","fake-repo")) as _r: repo=_r.read()\n'
        "  if repo!=args[2]: continue\n"
        "  stamp=open(f).read() if os.path.exists(f) else None\n"
        '  rows.append(dict(repo=repo,name=entry.name,path=p,kind="worktree",\n'
        "   stamp=stamp,\n"
        '   error="unreadable" if mode=="ls-error" else None))\n'
        " print(json.dumps(dict(forks=rows))); sys.exit(0)\n"
        'if args[0]=="rm":\n'
        " import shutil\n"
        " shutil.rmtree(os.path.join(root,args[-1])); sys.exit(0)\n"
        'if args[0]!="fork": sys.exit(99)\n'
        'if mode.startswith("old") and "--stamp" in args: sys.exit(98)\n'
        'if mode in ("fail","old-fail"): sys.exit(1)\n'
        "import shutil,signal,time\n"
        "p=os.path.join(root,args[-1])\n"
        'if mode=="outlive":\n'
        " os.kill(os.getppid(),signal.SIGKILL)\n"
        ' open(os.path.join(root,"boundary"),"w").write(str(os.getpid()))\n'
        ' while not os.path.exists(os.path.join(root,"release")): time.sleep(.02)\n'
        f"shutil.copytree({str(app_repo)!r},p)\n"
        'open(os.path.join(p,".git","fake-repo"),"w").write(args[-2])\n'
        'if mode=="before": os.kill(os.getpid(),signal.SIGKILL)\n'
        'if "--stamp" in args:\n'
        ' stamp=args[args.index("--stamp")+1]\n'
        ' if mode=="wrong": stamp="{}"\n'
        ' open(os.path.join(p,".git","cobox-owner.json"),"w").write(stamp)\n'
        'if mode=="after":\n'
        " os.kill(os.getppid(),signal.SIGKILL)\n"
        ' open(os.path.join(root,"boundary"),"w").write(str(os.getpid()))\n'
        'if mode in ("timeout","old-timeout"): time.sleep(60)\n'
        "print(p)\n"
    )
    tool.chmod(0o755)
    config = replace(config, fork_tool=str(tool))
    return config, ledger, Provisioner(config, ledger, Discovery(config)), root, mode


def intents(ledger):
    with ledger.database.transaction() as c:
        return [dict(row) for row in c.execute("SELECT * FROM fork_intent")]


def recover(case, dry_run=False):
    config, ledger, worker, _, _ = case
    result = {"reclaim": []}
    fork_tools.recover(config, ledger, worker, result, dry_run=dry_run)
    return result


def crash(case, mode, instance="sample"):
    _, ledger, worker, root, control = case
    control.write_text(mode)
    child = multiprocessing.get_context("fork").Process(
        target=lambda: worker._fork_checkout(instance, "fakeapp")
    )
    child.start()
    child.join(15)
    assert child.exitcode == -signal.SIGKILL
    wait_until(lambda: (root / "boundary").exists())
    assert intents(ledger)


@pytest.mark.parametrize(
    "kind,state", [("adopted", "ready"), ("cobox", "degraded"), ("registered", "ready")]
)
@pytest.mark.parametrize("instance", ["sample", "other"])
def test_discovered_live_stack_on_recoverable_fork(tool_case, kind, state, instance):
    config, ledger, _, root, control = tool_case
    crash(tool_case, "after")
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    with ledger.database.transaction() as c:
        c.execute("UPDATE fork_intent SET checkout_path=NULL")
    ledger.adopt_deployment(
        dict(
            instance=instance,
            namespace=f"cobox-{instance}",
            release=instance,
            app_host="",
            base_url="",
            checkout_path=str(root / "sample"),
            supervisor_pid=os.getpid(),
            state=state,
            notes="",
        )
    )
    with ledger.database.transaction() as c:
        c.execute("UPDATE deployment SET kind=?", (kind,))
    ledger.create_lease(instance, "owner", "1h")
    before = ledger.get_deployment(instance).as_dict()
    control.write_text("normal")
    for dry_run in (True, False, False):
        [entry] = unclaimed.interrupted_forks(config, ledger, [])
        assert f"cobox show {instance}" in entry["next"]
        assert " rm " not in entry["next"] and "cobox destroy" not in entry["next"]
        assert not recover(tool_case, dry_run=dry_run)["reclaim"]
        assert (root / "sample").exists() and intents(ledger)
        assert ledger.get_deployment(instance).as_dict() == before
    assert fork_tools.forget_interrupted(config, ledger, "sample")
    assert not intents(ledger) and (root / "sample").exists()
    assert ledger.get_deployment(instance).as_dict() == before


def test_recoverable_protected_fork_allows_fresh_retry(tool_case):
    config, ledger, worker, root, control = tool_case
    assert "protected-demo" in ledger.protected_instances(config.protected)
    crash(tool_case, "after", "protected-demo")
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    control.write_text("normal")
    [entry] = unclaimed.interrupted_forks(config, ledger, [])
    assert entry["next"] == "cobox gc"
    with pytest.raises(RuntimeError, match="next: cobox gc"):
        fork_tools.forget_interrupted(config, ledger, "protected-demo")
    assert recover(tool_case, dry_run=True)["reclaim"]
    assert intents(ledger) and (root / "protected-demo").exists()
    assert recover(tool_case)["reclaim"]
    assert not intents(ledger) and not (root / "protected-demo").exists()
    assert not recover(tool_case)["reclaim"]
    checkout = worker._fork_checkout("protected-demo", "fakeapp")
    assert checkout == root / "protected-demo"
    assert ownership.read_fork(checkout).value["deployment"] == intents(ledger)[0]["deployment_uid"]


def test_killed_after_stamp_is_recovered_without_deployment_row(tool_case):
    config, ledger, _, root, _ = tool_case
    crash(tool_case, "after")
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    uid = intents(ledger)[0]["deployment_uid"]
    assert uid and not ledger.list_deployments()
    assert ownership.read_fork(root / "sample").value["deployment"] == uid
    assert recover(tool_case, dry_run=True)["reclaim"]
    assert (root / "sample").exists() and intents(ledger)
    assert recover(tool_case)["reclaim"]
    assert not (root / "sample").exists() and not intents(ledger)
    assert not recover(tool_case)["reclaim"]


def test_killed_before_stamp_is_reported_each_time(tool_case):
    config, ledger, worker, root, control = tool_case
    control.write_text("before")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    for _ in range(2):
        assert not recover(tool_case)["reclaim"]
        [entry] = unclaimed.interrupted_forks(config, ledger, [])
        assert "no cobox stamp" in entry["reason"] and "rm fakeapp sample" in entry["next"]
        assert (root / "sample").exists()


def test_tool_outlives_killed_caller(tool_case):
    _, ledger, _, root, _ = tool_case
    crash(tool_case, "outlive")
    try:
        assert not ledger.interrupted_fork_intents()
        assert not recover(tool_case)["reclaim"]
        assert not (root / "sample").exists()
    finally:
        (root / "release").touch()
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    assert recover(tool_case)["reclaim"] and not intents(ledger)


@pytest.mark.parametrize("mode", ["ls-fail", "ls-error", "wrong", "foreign", "mismatch", "corrupt"])
def test_unknown_and_mismatched_forks_are_never_removed(tool_case, mode):
    config, ledger, _, root, control = tool_case
    crash(tool_case, "after")
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    marker = root / "sample" / ".git" / "cobox-owner.json"
    if mode in ("wrong", "foreign", "mismatch", "corrupt"):
        stamp = json.loads(marker.read_text())
        if mode == "foreign":
            stamp["daemon"] = "another"
        if mode == "mismatch":
            stamp["deployment"] = "other-incarnation"
        marker.write_text(
            "broken" if mode == "corrupt" else json.dumps({} if mode == "wrong" else stamp)
        )
    control.write_text(mode)
    for _ in range(2):
        assert not recover(tool_case)["reclaim"]
        [entry] = unclaimed.interrupted_forks(config, ledger, [])
        if mode in ("ls-fail", "ls-error"):
            assert " rm " not in entry["next"]
            assert "cobox ls --json" in entry["next"]
        else:
            assert "rm fakeapp sample" in entry["next"]
        assert intents(ledger) and (root / "sample").exists()
        if mode == "ls-error":
            assert "unreadable" in entry["reason"]
        if mode == "ls-fail":
            assert "ls --json failed" in entry["reason"]


def test_failed_create_then_someone_elses_same_name(tool_case, app_repo):
    config, ledger, worker, root, control = tool_case
    control.write_text("fail")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    subprocess.run(["git", "clone", "-q", str(app_repo), str(root / "sample")], check=True)
    (root / "sample/.git/fake-repo").write_text("fakeapp")
    control.write_text("normal")
    assert not recover(tool_case)["reclaim"]
    assert intents(ledger) and (root / "sample").exists()
    assert "no cobox stamp" in unclaimed.interrupted_forks(config, ledger, [])[0]["reason"]


def test_confirmed_absence_clears_only_completed_intent(tool_case):
    _, ledger, worker, _, control = tool_case
    control.write_text("fail")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    control.write_text("ls-fail")
    recover(tool_case)
    assert intents(ledger)
    control.write_text("normal")
    recover(tool_case)
    assert not intents(ledger)


def test_old_tool_degrades_and_uid_survives_rowless_fixture_checkout(tool_case):
    config, ledger, worker, root, control = tool_case
    control.write_text("old")
    checkout = worker._fork_checkout("sample", "fakeapp")
    [intent] = intents(ledger)
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=config.fork_tool,
    )
    row = ledger.get_deployment("sample")
    assert row.uid == intent["deployment_uid"]
    ownership.write_fork(config, row)
    ledger.clear_fork_intents("sample", "fakeapp", config.fork_tool)
    assert not intents(ledger) and ownership.read_fork(checkout).daemon


def test_readback_refuses_mismatch_before_recording(tool_case):
    _, ledger, worker, _, control = tool_case
    control.write_text("wrong")
    with pytest.raises(ownership.NotOwned):
        worker._fork_checkout("sample", "fakeapp")
    assert not ledger.list_deployments() and intents(ledger)


def test_effect_rechecks_stamp_after_recovery_lookup(tool_case, monkeypatch):
    config, ledger, _, root, _ = tool_case
    crash(tool_case, "after")
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    original = ledger.record_fork_result

    def swap_stamp(intent, checkout):
        original(intent, checkout)
        path = root / "sample/.git/cobox-owner.json"
        value = json.loads(path.read_text())
        value["daemon"] = "somebody-else"
        path.write_text(json.dumps(value))

    monkeypatch.setattr(ledger, "record_fork_result", swap_stamp)
    assert not recover(tool_case)["reclaim"]
    assert (root / "sample").exists() and intents(ledger)
    assert "somebody-else" in unclaimed.interrupted_forks(config, ledger, [])[0]["reason"]


def test_stamped_fork_marker_remains_readable_and_checked(tool_case):
    config, ledger, worker, _, _ = tool_case
    checkout = worker._fork_checkout("sample", "fakeapp")
    stamp = ownership.read_fork(checkout)
    path = ownership.marker_path(checkout)
    assert path.name == "cobox-owner.json" and path.exists()
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=config.fork_tool,
    )
    row = ledger.get_deployment("sample")
    ownership.write_fork(config, row)
    assert path.exists() and ownership.read_fork(checkout) == stamp
    assert json.loads(path.read_text()) == stamp.value
    assert json.loads(path.read_text())["deployment"] == row.uid
    ownership.check_fork(config, row, "remove", ledger=ledger)


def test_cannot_ask_tool_never_clears_even_without_a_fork(tool_case):
    _, ledger, _, _, control = tool_case
    control.write_text("old")
    intent = ledger.record_fork_intent(
        "sample", "fakeapp", str(tool_case[0].fork_tool), deployment_uid="uid"
    )
    ledger.release_fork_intent(intent)
    recover(tool_case)
    assert len(intents(ledger)) == 1


def test_legacy_intent_cannot_prove_an_orphaned_tools_call_has_ended(tool_case):
    config, ledger, _, _, _ = tool_case
    # An intent written by an older worker has no tool process evidence. A
    # confirmed empty lookup now cannot exclude that tool completing later.
    intent = ledger.record_fork_intent("sample", "fakeapp", config.fork_tool, deployment_uid="uid")
    with ledger.database.transaction() as c:
        c.execute("UPDATE fork_intent SET process_start='reused-pid' WHERE id=?", (intent,))
    recover(tool_case)
    assert intents(ledger)
    assert "cannot establish" in unclaimed.interrupted_forks(config, ledger, [])[0]["reason"]


@pytest.mark.parametrize("fork_present", [True, False])
def test_recovery_finishes_intent_after_row_already_records_fork(tool_case, fork_present):
    config, ledger, worker, _, _ = tool_case
    checkout = worker._fork_checkout("sample", "fakeapp")
    [intent] = intents(ledger)
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=config.fork_tool,
    )
    # Crash after the row is durable but before its intent is cleared. The tool
    # has finished; a stamped row handles its own cleanup, including missing forks.
    ledger.release_fork_intent(intent["id"])
    if not fork_present:
        subprocess.run([config.fork_tool, "rm", "fakeapp", "sample"], check=True)
    assert not recover(tool_case)["reclaim"]
    assert not intents(ledger)
    assert checkout.exists() == fork_present


def test_killed_before_tool_identity_is_durable_cannot_release_create_gate(tool_case, monkeypatch):
    _, ledger, worker, root, _ = tool_case

    def kill_before_binding(*args):
        os.kill(os.getpid(), signal.SIGKILL)

    monkeypatch.setattr(ledger, "bind_fork_process", kill_before_binding)
    child = multiprocessing.get_context("fork").Process(
        target=lambda: worker._fork_checkout("sample", "fakeapp")
    )
    child.start()
    child.join(15)
    assert child.exitcode == -signal.SIGKILL
    [intent] = intents(ledger)
    assert intent["tool_pid"] == 0
    assert not (root / "sample").exists()
    recover(tool_case)
    assert not intents(ledger) and not (root / "sample").exists()


def test_reused_fixture_name_keeps_new_uid_when_intent_clocks_tie(tool_case):
    config, ledger, worker, root, _ = tool_case
    older = ledger.record_fork_intent(
        "sample", "fakeapp", config.fork_tool, deployment_uid="older-incarnation"
    )
    ledger.record_fork_result(older, root / "sample")
    ledger.release_fork_intent(older)
    checkout = worker._fork_checkout("sample", "fakeapp")
    current = next(item for item in intents(ledger) if item["id"] != older)
    with ledger.database.transaction() as c:
        c.execute("UPDATE fork_intent SET recorded_at='2026-01-01T00:00:00Z'")
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=config.fork_tool,
    )
    row = ledger.get_deployment("sample")
    assert row.uid == current["deployment_uid"]
    ownership.write_fork(config, row)
    ledger.clear_fork_intents("sample", "fakeapp", config.fork_tool)
    assert [item["id"] for item in intents(ledger)] == [older]


def record_row(case, checkout, *, created=True):
    config, ledger, _, _, _ = case
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=created,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=config.fork_tool,
    )
    row = ledger.get_deployment("sample")
    ownership.write_fork(config, row)
    return row


@pytest.mark.parametrize("tool_mode", ["normal", "old"])
def test_failed_create_retry_requires_lookup_to_link_unknown_intent_path(tool_case, tool_mode):
    config, ledger, worker, root, control = tool_case
    control.write_text("fail")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    [earlier] = intents(ledger)
    control.write_text("normal")
    checkout = worker._fork_checkout("sample", "fakeapp")
    row = record_row(tool_case, checkout)
    assert earlier["deployment_uid"] != row.uid
    ledger.clear_fork_intents("sample", "fakeapp", config.fork_tool)
    assert [item["id"] for item in intents(ledger)] == [earlier["id"]]
    control.write_text(tool_mode)
    assert bool(unclaimed.interrupted_forks(config, ledger, [row])) is (tool_mode == "old")
    assert not recover(tool_case)["reclaim"]
    assert bool(intents(ledger)) is (tool_mode == "old")
    assert (root / "sample").exists()


@pytest.mark.parametrize("tool_mode", ["normal", "old"])
def test_marker_only_row_handoff_precedes_tool_lookup(tool_case, tool_mode):
    config, ledger, worker, _, control = tool_case
    control.write_text("old")
    checkout = worker._fork_checkout("sample", "fakeapp")
    row = record_row(tool_case, checkout)
    [intent] = intents(ledger)
    ledger.release_fork_intent(intent["id"])
    control.write_text(tool_mode)
    assert (checkout / ".git/cobox-owner.json").exists()
    assert unclaimed.interrupted_forks(config, ledger, [row]) == []
    assert not recover(tool_case)["reclaim"]
    assert checkout.exists() and not intents(ledger)


def test_direct_checkout_deploy_refuses_open_intent_before_recording_row(tool_case):
    config, ledger, worker, _, _ = tool_case
    checkout = worker._fork_checkout("sample", "fakeapp")
    original = ownership.read_fork(checkout).value
    with ledger.database.transaction() as c:
        c.execute("UPDATE fork_intent SET checkout_path=NULL")
    with pytest.raises(RuntimeError, match="open fork intent.*cobox gc"):
        worker.deploy(
            revision="HEAD", instance="sample", owner="owner", ttl="10m", checkout=checkout
        )
    assert not ledger.list_deployments()
    assert ownership.read_fork(checkout).value == original


@pytest.mark.parametrize("created", [True, False])
@pytest.mark.parametrize("damage", ["missing", "foreign", "incarnation", "app", "tool", "path"])
def test_row_handoff_requires_ownership_and_matching_tool_and_app(tool_case, damage, created):
    config, ledger, worker, _, control = tool_case
    control.write_text("old")
    checkout = worker._fork_checkout("sample", "fakeapp")
    row = record_row(tool_case, checkout, created=created)
    [intent] = intents(ledger)
    ledger.release_fork_intent(intent["id"])
    marker = ownership.marker_path(checkout)
    if damage == "missing":
        marker.unlink()
    elif damage in ("foreign", "incarnation"):
        stamp = json.loads(marker.read_text())
        stamp["daemon" if damage == "foreign" else "deployment"] = "another"
        marker.write_text(json.dumps(stamp))
    elif damage == "path":
        ledger.record_fork_result(intent["id"], checkout.parent / "another-fork")
    else:
        with ledger.database.transaction() as c:
            column = "app" if damage == "app" else "fork_tool"
            c.execute(f"UPDATE deployment SET {column}='another'")
    assert not recover(tool_case)["reclaim"]
    assert intents(ledger) and checkout.exists()
    [entry] = unclaimed.interrupted_forks(config, ledger, [row])
    assert " rm " not in entry["next"] and "cobox show sample" in entry["next"]
    assert "cobox destroy" not in entry["next"]
    assert "compare the fork's path" in entry["next"]


@pytest.mark.parametrize("fork_present", [True, False])
def test_legacy_intent_from_another_boot_can_be_looked_up(tool_case, fork_present):
    config, ledger, worker, root, _ = tool_case
    if fork_present:
        worker._fork_checkout("sample", "fakeapp")
    else:
        ledger.record_fork_intent("sample", "fakeapp", config.fork_tool)
    with ledger.database.transaction() as c:
        c.execute("UPDATE fork_intent SET boot_id='previous-boot', tool_pid=NULL")
    assert bool(recover(tool_case)["reclaim"]) == fork_present
    assert not intents(ledger) and not (root / "sample").exists()


@pytest.mark.serial
def test_fork_timeout_bounds_pipe_drain_and_kills_descendants(tool_case, tmp_path):
    from cobox.core import daemon_leases, fork_call

    config, ledger, _, root, _ = tool_case
    tool = tmp_path / "sleeping-tool"
    pid_file = tmp_path / "descendant"
    tool.write_text(
        "#!/usr/bin/env python3\nimport subprocess,time\n"
        f"child=subprocess.Popen(['sleep','8'])\nopen({str(pid_file)!r},'w').write(str(child.pid))\n"
        "child.wait()\n"
    )
    tool.chmod(0o755)
    intent = ledger.record_fork_intent("sample", "fakeapp", config.fork_tool, gated=True)
    before = time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired):
        fork_call.run([str(tool)], ledger=ledger, intent=intent, timeout=1)
    assert time.monotonic() - before < 3
    ledger.release_fork_intent(intent)
    pid = int(pid_file.read_text())

    def gone():
        try:
            return (daemon_leases.PROC_ROOT / str(pid) / "stat").read_text().rsplit(")", 1)[
                1
            ].split()[0] == "Z"
        except FileNotFoundError:
            return True

    wait_until(gone)
    assert not recover(tool_case)["reclaim"]
    assert not intents(ledger) and not (root / "sample").exists()


@pytest.mark.parametrize("dry_run", [True, False])
def test_lookup_does_not_hold_lifecycle_lock(tool_case, dry_run):
    from cobox.hangar import lifecycle

    config, ledger, worker, root, control = tool_case
    control.write_text("fail")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    tool = root.parent / "forktool"
    source = tool.read_text().replace(
        'if args[0]=="ls":\n',
        'if args[0]=="ls":\n import time\n open(os.path.join(root,"lookup"),"w").close()\n'
        ' while not os.path.exists(os.path.join(root,"lookup-release")): time.sleep(.02)\n',
    )
    tool.write_text(source)
    control.write_text("normal")
    ctx = multiprocessing.get_context("fork")
    child = ctx.Process(target=lambda: recover(tool_case, dry_run=dry_run))
    child.start()
    try:
        wait_until(lambda: (root / "lookup").exists() or not child.is_alive())
        assert child.is_alive()
        # A separate process's actual lock acquisition detects lock retention.
        acquired = root / "lock-acquired"

        def acquire():
            with lifecycle.deployment_lock(config, "sample"):
                acquired.touch()

        locker = ctx.Process(target=acquire)
        locker.start()
        locker.join(2)
        assert acquired.exists(), "tool lookup held the lifecycle lock"
    finally:
        (root / "lookup-release").touch()
        child.join(10)
        if child.is_alive():
            child.kill()
            child.join()
        if "locker" in locals():
            locker.join(10)
    assert child.exitcode == 0
    assert bool(intents(ledger)) == dry_run


def test_dry_run_never_acquires_lifecycle_lock(tool_case):
    from cobox.hangar import lifecycle

    config, ledger, worker, root, control = tool_case
    control.write_text("fail")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    control.write_text("normal")
    # The holder starts separately so no reentrant lock bookkeeping is inherited.
    ctx = multiprocessing.get_context("fork")
    acquired, release = ctx.Event(), ctx.Event()

    def hold():
        with lifecycle.deployment_lock(config, "sample"):
            acquired.set()
            assert release.wait(15)

    holder = ctx.Process(target=hold)
    holder.start()
    assert acquired.wait(15)
    child = ctx.Process(target=lambda: recover(tool_case, dry_run=True))
    try:
        child.start()
        child.join(2)
        completed = not child.is_alive()
    finally:
        release.set()
        holder.join(10)
        child.join(10)
    assert completed and child.exitcode == holder.exitcode == 0
    assert (root / "ls-called").exists(), "a held lifecycle lock skipped dry-run lookup"
    assert intents(ledger)


def test_lookup_scopes_same_named_fork_to_repo(tool_case):
    config, ledger, worker, root, _ = tool_case
    worker._fork_checkout("sample", "another-app")
    [intent] = intents(ledger)
    assert fork_tools.lookup(intent)["repo"] == "another-app"
    assert fork_tools.lookup(intent | {"app": "fakeapp"}) is None
    # The fake CLI itself enforces the repository filter.
    data = json.loads(subprocess.check_output([config.fork_tool, "ls", "--json", "fakeapp"]))
    assert data == {"forks": []}
    assert (root / "sample").exists()


def test_fake_tool_rejects_stamp_after_positionals(tool_case):
    config, _, _, _, _ = tool_case
    result = subprocess.run([config.fork_tool, "fork", "fakeapp", "sample", "--stamp", "{}"])
    assert result.returncode != 0


@pytest.mark.parametrize("dry_run", [True, False])
def test_recovery_rereads_process_bound_after_snapshot(tool_case, monkeypatch, dry_run):
    from contextlib import contextmanager

    _, ledger, worker, root, control = tool_case
    ctx = multiprocessing.get_context("fork")
    binding = ctx.Event()
    release_binding = ctx.Event()
    original_bind = ledger.bind_fork_process

    def bind(intent, pid, start):
        binding.set()
        assert release_binding.wait(15)
        original_bind(intent, pid, start)

    monkeypatch.setattr(ledger, "bind_fork_process", bind)
    control.write_text("outlive")
    creator = ctx.Process(target=lambda: worker._fork_checkout("sample", "fakeapp"))
    creator.start()
    assert binding.wait(15)
    transaction = ledger.database.transaction
    observed = []

    class Cursor:
        def __init__(self, cursor):
            self.cursor = cursor

        def fetchall(self):
            snapshot = self.cursor.fetchall()
            assert snapshot[0]["tool_pid"] == 0
            # Bind and release the real tool after the SELECT took its snapshot.
            # It kills its caller and stays alive, waiting before creating a fork.
            release_binding.set()
            creator.join(15)
            assert creator.exitcode == -signal.SIGKILL
            wait_until(lambda: (root / "boundary").exists())
            observed.append(True)
            return snapshot

    class Connection:
        def __init__(self, connection):
            self.connection = connection

        def execute(self, sql, *args):
            cursor = self.connection.execute(sql, *args)
            if sql == "SELECT * FROM fork_intent ORDER BY recorded_at, id" and not observed:
                return Cursor(cursor)
            return cursor

        def __getattr__(self, name):
            return getattr(self.connection, name)

    @contextmanager
    def snapshot_boundary(*args, **kwargs):
        with transaction(*args, **kwargs) as connection:
            yield Connection(connection)

    monkeypatch.setattr(ledger.database, "transaction", snapshot_boundary)
    try:
        assert not recover(tool_case, dry_run=dry_run)["reclaim"]
        assert observed and intents(ledger), "stale process evidence cleared an active call"
        assert not (root / "ls-called").exists(), "lookup raced a still active fork call"
        assert not (root / "sample").exists()
    finally:
        release_binding.set()
        (root / "release").touch()
        creator.join(15)
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    assert recover(tool_case)["reclaim"] and not intents(ledger)


def test_orphaned_group_member_keeps_call_in_flight_after_tool_exits(tool_case, tmp_path):
    from cobox.core import fork_call

    config, ledger, _, root, _ = tool_case
    intent = ledger.record_fork_intent(
        "sample", "fakeapp", config.fork_tool, deployment_uid="orphan-incarnation", gated=True
    )
    value = fork_tools.expected(config, ledger.get_fork_intent(intent))
    create = [config.fork_tool, "fork", "--stamp", json.dumps(value), "fakeapp", "sample"]
    creator = tmp_path / "orphan-creator.py"
    creator.write_text(
        "import subprocess,time\nfrom pathlib import Path\n"
        f"while not Path({str(root / 'release')!r}).exists(): time.sleep(.02)\n"
        f"subprocess.run({create!r}, check=True)\n"
    )
    tool = tmp_path / "exiting-tool"
    tool.write_text(
        "#!/usr/bin/env python3\nimport subprocess,sys\n"
        f"subprocess.Popen([sys.executable,{str(creator)!r}], "
        "stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
    )
    tool.chmod(0o755)
    assert fork_call.run([str(tool)], ledger=ledger, intent=intent, timeout=5).returncode == 0
    ledger.release_fork_intent(intent)
    try:
        assert not ledger.interrupted_fork_intents()
        assert not recover(tool_case)["reclaim"]
        assert intents(ledger) and not (root / "ls-called").exists()
    finally:
        (root / "release").touch()
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    assert recover(tool_case)["reclaim"] and not intents(ledger)


@pytest.mark.parametrize("created", [True, False])
@pytest.mark.parametrize("tool_mode", ["normal", "old"])
def test_unknown_fork_path_needs_lookup_before_verified_checkout_covers_it(
    tool_case, created, tool_mode
):
    config, ledger, worker, root, control = tool_case
    # Both tools can create a fork but lose the path before Cobox records it.
    control.write_text("before")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    checkout = root / "sample"
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=created,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=config.fork_tool if created else None,
    )
    row = ledger.get_deployment("sample")
    ownership.write_fork(config, row)
    control.write_text(tool_mode)
    assert bool(unclaimed.interrupted_forks(config, ledger, [row])) is (tool_mode == "old")
    assert not recover(tool_case)["reclaim"]
    assert bool(intents(ledger)) is (tool_mode == "old")
    assert checkout.exists()


def test_old_tool_positive_exit_proves_call_failed_without_a_fork(tool_case):
    _, ledger, worker, root, control = tool_case
    control.write_text("old-fail")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    assert not intents(ledger) and not (root / "sample").exists()


def test_rowless_unstamped_fork_report_does_not_recommend_adoption(tool_case):
    config, ledger, worker, _, control = tool_case
    control.write_text("before")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    [entry] = unclaimed.interrupted_forks(config, ledger, [])
    assert "cobox adopt" not in entry["reason"]
    assert "rm fakeapp sample" in entry["next"] and "cobox forget sample" in entry["next"]


def test_gone_row_does_not_hold_fork_from_reused_instance_name(tool_case):
    config, ledger, _, root, _ = tool_case
    # A destroyed incarnation still has a checkout path in its tombstone.
    ledger.record_provision_checkout(
        "sample",
        None,
        root / "old",
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=config.fork_tool,
    )
    ledger.set_deployment_state("sample", "gone")
    crash(tool_case, "after")
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    assert recover(tool_case, dry_run=True)["reclaim"]
    assert recover(tool_case)["reclaim"]
    assert not intents(ledger) and not (root / "sample").exists()


def test_reused_process_group_leader_does_not_keep_old_call_in_flight(tool_case):
    from cobox.core import daemon_leases
    from cobox.core.ledger import fork_intent_in_flight

    config, ledger, _, _, _ = tool_case
    child = subprocess.Popen(["sleep", "60"], start_new_session=True)
    try:
        intent = ledger.record_fork_intent("sample", "fakeapp", config.fork_tool, gated=True)
        # Same group number, different start ticks: this is a different call.
        ledger.bind_fork_process(
            intent, child.pid, str(int(daemon_leases.process_start(child.pid)) - 1)
        )
        ledger.release_fork_intent(intent)
        assert not fork_intent_in_flight(ledger.get_fork_intent(intent))
    finally:
        child.kill()
        child.wait()


def test_gated_tool_signal_ignores_match_direct_exec(tool_case):
    from cobox.core import fork_call

    config, ledger, _, _, _ = tool_case
    argv = ["/bin/sh", "-c", "sed -n '/^SigIgn:/p' /proc/$$/status"]
    direct = subprocess.run(argv, capture_output=True, text=True, check=True)
    intent = ledger.record_fork_intent("sample", "fakeapp", config.fork_tool, gated=True)
    gated = fork_call.run(argv, ledger=ledger, intent=intent, timeout=5)
    assert gated.returncode == 0
    assert gated.stdout == direct.stdout


@pytest.mark.parametrize("use_fixture", [False, True])
@pytest.mark.parametrize("old_tool", [True, False])
def test_fork_timeout_returns_recovery_command_and_releases_api_row(
    tool_case,
    app_repo,
    app_revision,
    monkeypatch,
    use_fixture,
    old_tool,
):
    from app_support import seed_fixture
    from fastapi.testclient import TestClient

    from cobox.core import fork_call
    from cobox.daemon import create_app
    from cobox.fixtures.manager import FixtureManager
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.tower.jobs import JobManager

    config, ledger, _, root, control = tool_case
    config = replace(config, repository=app_repo, secrets_source=app_repo / "secrets.env")
    config.secrets_source.write_text("secret")
    discovery = Discovery(config)
    worker = Provisioner(config, ledger, discovery)
    manager = FixtureManager(config, ledger.database, hooks=HangarFixtureHooks())
    jobs = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    monkeypatch.setattr("cobox.api.launch", lambda *a: None)
    monkeypatch.setattr(worker, "_prepare_checkout", lambda *a: None)
    run = fork_call.run
    monkeypatch.setattr(fork_call, "run", lambda argv, **kw: run(argv, **(kw | {"timeout": 1})))
    fixture = seed_fixture(config, ledger, app_revision) if use_fixture else None
    if fixture:
        monkeypatch.setattr(
            "cobox.fixtures.manager.database_existence", lambda *a, **kw: {"source", "audit"}
        )
    app = create_app(config, ledger, discovery, jobs, worker, manager, start_reconciler=False)
    payload = dict(
        instance="sample", rev=app_revision, source=str(app_repo), fork=True, owner="owner"
    )
    if fixture:
        payload["fixture"] = fixture.id
    control.write_text("old-timeout" if old_tool else "timeout")
    with TestClient(app) as client:
        response = client.post("/api/deployments", json=payload)
        assert response.status_code == 409, response.text
        assert "timed out" in response.text and "next: cobox gc --dry-run" in response.text
        assert not ledger.list_deployments() and intents(ledger)
        # Discovery cannot otherwise expire a fresh row with no namespace or last_seen_at.
        discovery.reconcile(ledger)
        assert not ledger.list_deployments() and intents(ledger)
        if old_tool:
            assert not recover((config, ledger, worker, root, control))["reclaim"]
            # Old tools need an explicit inspection and manual removal before forget.
            subprocess.run([config.fork_tool, "rm", "fakeapp", "sample"], check=True)
            assert client.post("/api/deployments/sample/forget").status_code == 200
        else:
            assert recover((config, ledger, worker, root, control))["reclaim"]
        control.write_text("normal")
        retry = client.post("/api/deployments", json=payload)
        assert retry.status_code == 201, retry.text


def test_unreadable_process_start_keeps_call_in_flight(tool_case, monkeypatch):
    from cobox.core import daemon_leases
    from cobox.core.ledger import fork_intent_in_flight

    config, ledger, _, _, _ = tool_case
    child = subprocess.Popen(["sleep", "60"], start_new_session=True)
    try:
        intent = ledger.record_fork_intent("sample", "fakeapp", config.fork_tool, gated=True)
        ledger.bind_fork_process(intent, child.pid, daemon_leases.process_start(child.pid))
        ledger.release_fork_intent(intent)

        def unreadable(pid):
            raise PermissionError("process start unreadable")

        monkeypatch.setattr(daemon_leases, "process_start", unreadable)
        assert fork_intent_in_flight(ledger.get_fork_intent(intent))
    finally:
        child.kill()
        child.wait()


@pytest.mark.parametrize(
    "argv,code",
    [
        (["rm", "sample"], 2),
        (["rm", "--force", "fakeapp", "sample"], 2),
        (["rm", "unknown", "sample"], 1),
        (["ls", "--json", "unknown"], 1),
        (["fork", "unknown", "sample"], 1),
    ],
)
def test_fake_forktool_enforces_rm_and_unknown_repo_contract(tool_case, argv, code):
    result = subprocess.run([tool_case[0].fork_tool, *argv], capture_output=True, text=True)
    assert result.returncode == code


@pytest.mark.parametrize(
    "row_path", ["absent", "existing", "missing", "unknown", "unreadable", "same"]
)
@pytest.mark.parametrize("tool_mode", ["normal", "old", "ls-fail"])
def test_interrupted_fork_report_and_forget_share_recovery_rule(tool_case, row_path, tool_mode):
    from app_support import create_managed_deployment

    config, ledger, worker, root, control = tool_case
    fork = worker._fork_checkout("sample", "fakeapp")
    [intent] = intents(ledger)
    ledger.release_fork_intent(intent["id"])
    # The call lost its path, while the tool kept the creation stamp.
    with ledger.database.transaction() as c:
        c.execute("UPDATE fork_intent SET checkout_path=NULL")
    rows = []
    if row_path != "absent":
        checkout = root.parent / "unrelated"
        row = create_managed_deployment(
            ledger, "sample", str(checkout), "owner", revision="HEAD", unit_name=None
        )
        ledger.create_lease("sample", "owner", "1h")
        if row_path == "missing":
            checkout.rename(checkout.with_name("moved"))
        elif row_path in ("unknown", "same"):
            with ledger.database.transaction() as c:
                c.execute(
                    "UPDATE deployment SET checkout_path=?",
                    ("" if row_path == "unknown" else str(fork),),
                )
        elif row_path == "unreadable":
            ownership.marker_path(checkout).write_text("unreadable marker")
        row = ledger.get_deployment("sample")
        rows = [row]
    control.write_text(tool_mode)
    [entry] = unclaimed.interrupted_forks(config, ledger, rows)
    before = [ledger.get_deployment("sample").as_dict()] if rows else []
    assert "cobox destroy" not in entry["next"]
    if tool_mode == "normal" and row_path != "same":
        assert entry["next"] == "cobox gc"
        with pytest.raises(RuntimeError, match="next: cobox gc"):
            fork_tools.forget_interrupted(config, ledger, "sample")
        assert ledger.get_fork_intent(intent["id"])
        assert recover(tool_case)["reclaim"]
        assert not fork.exists() and not intents(ledger)
    else:
        if rows:
            assert "cannot tell whether the fork is sample's live checkout" in entry["next"]
            assert "cobox show sample" in entry["next"]
            assert (
                "compare the fork's path with sample's checkout before any removal" in entry["next"]
            )
            assert " rm " not in entry["next"]
        assert "cobox forget sample" in entry["next"]
        assert not recover(tool_case)["reclaim"]
        assert fork_tools.forget_interrupted(config, ledger, "sample")
        assert fork.exists() and not intents(ledger)
    assert ([ledger.get_deployment("sample").as_dict()] if rows else []) == before


@pytest.mark.parametrize("fork_present", [False, True])
@pytest.mark.parametrize("row_path", ["existing", "missing", "unknown", "same"])
def test_successful_lookup_only_allows_manual_removal_away_from_live_checkout(
    tool_case, fork_present, row_path
):
    from app_support import create_managed_deployment

    config, ledger, worker, root, control = tool_case
    control.write_text("before" if fork_present else "fail")
    with pytest.raises(ProvisionError):
        worker._fork_checkout("sample", "fakeapp")
    checkout = root.parent / "unrelated"
    create_managed_deployment(
        ledger, "sample", str(checkout), "owner", revision="HEAD", unit_name=None
    )
    ledger.create_lease("sample", "owner", "1h")
    if row_path == "missing":
        checkout.rename(checkout.with_name("moved"))
    elif row_path in ("unknown", "same"):
        with ledger.database.transaction() as c:
            c.execute(
                "UPDATE deployment SET checkout_path=?",
                ("" if row_path == "unknown" else str(root / "sample"),),
            )
    control.write_text("normal")
    row = ledger.get_deployment("sample")
    before = row.as_dict()
    [entry] = unclaimed.interrupted_forks(config, ledger, [row])
    assert "cobox destroy" not in entry["next"]
    if fork_present and row_path in ("unknown", "same"):
        assert "cobox show sample" in entry["next"] and " rm " not in entry["next"]
    else:
        assert "rm fakeapp sample" in entry["next"]
        assert "if a person confirms it is waste" in entry["next"]
    assert fork_tools.forget_interrupted(config, ledger, "sample")
    assert ledger.get_deployment("sample").as_dict() == before
    assert (root / "sample").exists() is fork_present


@pytest.mark.parametrize("tool_mode", ["normal", "old", "ls-fail"])
@pytest.mark.parametrize("path", ["recorded", "lost", "symlink"])
def test_other_instance_checkout_is_unknown_and_advice_names_its_instance(
    tool_case, tool_mode, path
):
    from app_support import create_managed_deployment

    config, ledger, _, root, control = tool_case
    crash(tool_case, "after")
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    with ledger.database.transaction() as c:
        c.execute(
            "UPDATE fork_intent SET checkout_path=?",
            (str(root / "sample") if path == "recorded" else None,),
        )
    checkout = root / "sample"
    if path == "symlink":
        checkout = root.parent / "link"
        checkout.symlink_to(root / "sample")
    create_managed_deployment(
        ledger, "other", str(checkout), "owner", revision="HEAD", unit_name=None
    )
    ledger.create_lease("other", "owner", "1h")
    before = ledger.get_deployment("other").as_dict()
    control.write_text(tool_mode)
    for dry_run in (True, False, False):
        [entry] = unclaimed.interrupted_forks(config, ledger, [])
        assert fork_tools.assess_interrupted(config, ledger, intents(ledger)[0])[0] == "unknown"
        assert " rm " not in entry["next"] and "cobox destroy" not in entry["next"]
        assert "cobox show other" in entry["next"]
        assert "cobox show sample" not in entry["next"]
        assert not recover(tool_case, dry_run=dry_run)["reclaim"]
        assert (root / "sample").exists() and intents(ledger)
        assert ledger.get_deployment("other").as_dict() == before
    assert fork_tools.forget_interrupted(config, ledger, "sample")
    assert not intents(ledger) and (root / "sample").exists()
    assert ledger.get_deployment("other").as_dict() == before


@pytest.mark.parametrize("tool_mode", ["old", "ls-fail"])
def test_unavailable_lookup_without_rows_is_unknown(tool_case, tool_mode):
    config, ledger, worker, _, control = tool_case
    worker._fork_checkout("sample", "fakeapp")
    ledger.release_fork_intent(intents(ledger)[0]["id"])
    with ledger.database.transaction() as c:
        c.execute("UPDATE fork_intent SET checkout_path=NULL")
    control.write_text(tool_mode)
    assert fork_tools.assess_interrupted(config, ledger, intents(ledger)[0])[0] == "unknown"
    [entry] = unclaimed.interrupted_forks(config, ledger, [])
    assert " rm " not in entry["next"] and "cobox forget sample" in entry["next"]


@pytest.mark.parametrize("row_state", ["gone", "unrelated"])
def test_protected_unused_stamped_fork_reclaims_without_touching_rows(tool_case, row_state):
    config, ledger, _, root, control = tool_case
    crash(tool_case, "after", "protected-demo")
    wait_until(lambda: bool(ledger.interrupted_fork_intents()))
    checkout = root / "protected-demo" if row_state == "gone" else root.parent / "unrelated"
    # The row never took ownership of the checkout's creation stamp.
    ledger.create_cobox_deployment(
        "other", str(checkout), "owner", revision="HEAD", unit_name=None, app="fakeapp"
    )
    if row_state == "gone":
        ledger.set_deployment_state("other", "gone")
    ledger.create_lease("other", "owner", "1h")
    before = ledger.get_deployment("other").as_dict()
    control.write_text("normal")
    assert recover(tool_case)["reclaim"]
    assert not (root / "protected-demo").exists() and not intents(ledger)
    assert ledger.get_deployment("other").as_dict() == before


@pytest.mark.parametrize("case", ["used", "unstamped", "foreign", "old", "ls-fail", "absent"])
def test_other_protected_fork_cases_stay_unknown(tool_case, case):
    from app_support import create_managed_deployment

    config, ledger, worker, root, control = tool_case
    control.write_text(
        "before" if case == "unstamped" else "fail" if case == "absent" else "normal"
    )
    if case in ("unstamped", "absent"):
        with pytest.raises(ProvisionError):
            worker._fork_checkout("protected-demo", "fakeapp")
    else:
        worker._fork_checkout("protected-demo", "fakeapp")
        ledger.release_fork_intent(intents(ledger)[0]["id"])
    if case == "foreign":
        (root / "protected-demo/.git/cobox-owner.json").write_text(
            json.dumps({"daemon": "another"})
        )
    if case == "used":
        create_managed_deployment(
            ledger, "other", str(root / "protected-demo"), "owner", revision="HEAD", unit_name=None
        )
    control.write_text(case if case in ("old", "ls-fail") else "normal")
    assert fork_tools.assess_interrupted(config, ledger, intents(ledger)[0])[0] == "unknown"
    [entry] = unclaimed.interrupted_forks(config, ledger, [])
    assert "Keep this protected fork" not in entry["next"]
    assert " rm " not in entry["next"] and "cobox destroy" not in entry["next"]
    assert not recover(tool_case)["reclaim"] and intents(ledger)
    assert fork_tools.forget_interrupted(config, ledger, "protected-demo")
    assert not intents(ledger)
    assert (root / "protected-demo").exists() is (case != "absent")


def test_legacy_fork_stamp_names_opt_in_deploy_foreign_refusal_and_gc_reclaim(
    config, ledger, app_repo, tmp_path
):
    tool = tmp_path / "legacy-forktool"
    root = tmp_path / "legacy-forks"
    root.mkdir()
    tool.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, shutil, sys\n"
        f"repo = {str(app_repo)!r}\n"
        f"root = {str(root)!r}\n"
        "args = sys.argv[1:]\n"
        "if args == ['help']:\n"
        "    print('fork --stamp TEXT; ls --json')\n"
        "    sys.exit(0)\n"
        "if args[:2] == ['ls', '--json'] and len(args) == 3:\n"
        "    rows = []\n"
        "    for entry in os.scandir(root):\n"
        "        if not entry.is_dir(): continue\n"
        "        stamp_file = os.path.join(entry.path, '.git', 'legacy-stamp')\n"
        "        stamp = open(stamp_file).read() if os.path.exists(stamp_file) else None\n"
        "        rows.append(dict(repo=args[2], name=entry.name, path=entry.path, "
        "kind='worktree', stamp=stamp, error=None))\n"
        "    print(json.dumps(dict(forks=rows)))\n"
        "    sys.exit(0)\n"
        "if args[:2] == ['fork', '--stamp'] and len(args) == 5:\n"
        "    dest = os.path.join(root, args[4])\n"
        "    shutil.copytree(repo, dest)\n"
        "    open(os.path.join(dest, '.git', 'legacy-stamp'), 'w').write(args[2])\n"
        "    print(dest)\n"
        "    sys.exit(0)\n"
        "if args[:1] == ['rm'] and len(args) == 3:\n"
        "    shutil.rmtree(os.path.join(root, args[2]))\n"
        "    sys.exit(0)\n"
        "sys.exit(2)\n"
    )
    tool.chmod(0o755)

    # 1. Default config (legacy_fork_stamp_names=()): legacy-only stamp is rejected at deploy
    # and ignored on checkout inspection.
    default_cfg = replace(config, fork_tool=str(tool), legacy_fork_stamp_names=())
    default_worker = Provisioner(default_cfg, ledger, Discovery(default_cfg))
    with pytest.raises(ownership.NotOwned, match="carries no cobox stamp"):
        default_worker._fork_checkout("sample", "fakeapp")
    default_fork = root / "sample"
    assert (default_fork / ".git" / "legacy-stamp").is_file()
    assert not (default_fork / ".git" / "cobox-owner.json").exists()
    assert ownership.read_fork(default_fork).daemon is None

    # Clean up the rejected fork and its intent before testing opt-in mode.
    ledger.forget_fork_intents("sample")
    subprocess.run(["rm", "-rf", str(default_fork)], check=True)

    # 2. Opt-in config: deploy accepts legacy-stamp, write_fork writes cobox-owner.json beside it.
    optin_cfg = replace(config, fork_tool=str(tool), legacy_fork_stamp_names=("legacy-stamp",))
    optin_worker = Provisioner(optin_cfg, ledger, Discovery(optin_cfg))
    checkout = optin_worker._fork_checkout("sample", "fakeapp")
    assert (checkout / ".git" / "legacy-stamp").is_file()
    assert not (checkout / ".git" / "cobox-owner.json").exists()
    ledger.record_provision_checkout(
        "sample",
        None,
        checkout,
        fork_created=True,
        owner="owner",
        revision="HEAD",
        app="fakeapp",
        fork_tool=str(tool),
    )
    row = ledger.get_deployment("sample")
    ownership.write_fork(optin_cfg, row, ledger=ledger)
    assert (checkout / ".git" / "cobox-owner.json").is_file()
    ownership.check_fork(optin_cfg, row, "remove", ledger=ledger)
    ledger.clear_fork_intents("sample", "fakeapp", str(tool))

    # 3. Foreign checkout carrying only legacy-stamp is refused by require_checkout_available.
    foreign = tmp_path / "foreign-checkout"
    subprocess.run(["git", "clone", "-q", str(app_repo), str(foreign)], check=True)
    (foreign / ".git" / "legacy-stamp").write_text(
        json.dumps({"daemon": "s999", "deployment": "foreign-uid", "instance": "other"})
    )
    fork_tools.require_checkout_available(default_cfg, ledger, foreign)
    with pytest.raises(ownership.NotOwned, match="owned by daemon s999"):
        fork_tools.require_checkout_available(optin_cfg, ledger, foreign)

    # 4. Interrupted fork carrying only legacy-stamp is verified and reclaimed by GC.
    interrupted = optin_worker._fork_checkout("orphan", "fakeapp")
    assert (interrupted / ".git" / "legacy-stamp").is_file()
    assert not (interrupted / ".git" / "cobox-owner.json").exists()
    [intent] = ledger.list_fork_intents()
    ledger.release_fork_intent(intent["id"])
    reclaimed = {"reclaim": []}
    fork_tools.recover(optin_cfg, ledger, optin_worker, reclaimed, dry_run=False)
    assert len(reclaimed["reclaim"]) == 1
    assert not interrupted.exists()
    assert not ledger.list_fork_intents()
