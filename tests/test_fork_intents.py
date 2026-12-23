"""A fork tool call is recorded before it runs, so a crash before stamping is reported."""

import os
import subprocess
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from cobox.core import ownership
from cobox.daemon import create_app
from cobox.fixtures.manager import FixtureManager
from cobox.hangar import unclaimed
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import DeploymentHooks, HangarFixtureHooks
from cobox.hangar.provision import Provisioner, ProvisionError
from cobox.tower.jobs import JobManager, MachineSnapshot


@pytest.fixture
def config(config):
    return replace(config, fork_tool="forktool")


@pytest.fixture(autouse=True)
def legacy_forktool_help(tmp_path, monkeypatch):
    # These exercise the report-only tool contract regardless of which fork tool
    # version happens to be installed on the host.
    directory = tmp_path / "legacy-forktool-bin"
    directory.mkdir()
    forktool = directory / "forktool"
    forktool.write_text(
        "#!/bin/sh\n[ \"$1\" = help ] && { echo 'fork APP NAME; rm APP NAME'; exit 0; }\nexit 99\n"
    )
    forktool.chmod(0o755)
    monkeypatch.setenv("PATH", f"{directory}:{os.environ['PATH']}")


def dead_pid():
    process = subprocess.Popen(["true"])
    process.wait()
    return process.pid


def die(ledger):
    """The recording process is gone; its intents are no longer in flight."""
    pid = dead_pid()
    with ledger.database.transaction() as connection:
        # Ledgers from before fork intents have nothing to update; the report then shows the leak.
        if connection.execute("SELECT 1 FROM sqlite_master WHERE name='fork_intent'").fetchone():
            connection.execute("UPDATE fork_intent SET pid=?", (pid,))


@pytest.fixture
def forks(tmp_path, app_repo, monkeypatch):
    """A fork tool that clones the app, keyed by app and instance."""
    root = tmp_path / "forks"
    calls = []
    original = Provisioner._checked

    def checked(argv, **kwargs):
        if argv[1:2] == ["fork"]:
            calls.append(argv)
            checkout = root / argv[3]
            if checkout.exists():
                raise ProvisionError(f"forktool fork: {checkout} already exists")
            subprocess.run(
                ["git", "clone", "-q", str(app_repo), str(checkout)],
                check=True,
                capture_output=True,
            )
            return str(checkout)
        if argv[1:2] == ["rm"]:
            calls.append(argv)
            subprocess.run(["rm", "-rf", str(root / argv[3])], check=True)
            return ""
        return original(argv, **kwargs)

    monkeypatch.setattr(Provisioner, "_checked", staticmethod(checked))
    return root, calls


@pytest.fixture
def client(config, ledger, app_repo, monkeypatch):
    config = replace(config, repository=app_repo, secrets_source=app_repo / "secrets.env")
    (app_repo / "secrets.env").write_text("test secret")
    monkeypatch.setattr(Provisioner, "_prepare_checkout", lambda *args: None)
    monkeypatch.setattr("cobox.api.launch", lambda *args: None)
    monkeypatch.setattr("cobox.hangar.lifecycle.launch", lambda *args: None)
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda *args: False)
    monkeypatch.setattr(Discovery, "discover_deployments", lambda *args: [])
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


def deploy(client, app_repo, app_revision):
    return client.post(
        "/api/deployments",
        json={
            "instance": "sample",
            "rev": app_revision,
            "source": str(app_repo),
            "fork": True,
            "owner": "owner",
        },
    )


def report(config, ledger):
    entries = unclaimed.report(config, ledger, [])
    return [entry for entry in entries if entry["kind"] == "fork"]


def test_crash_between_fork_and_stamp_is_reported_after_recovery_deletes_the_row(
    client, config, ledger, app_repo, forks
):
    root, calls = forks
    # The deploy route's steps up to the crash: record the request, then run the fork tool.
    # The daemon dies before record_provision_checkout and write_fork.
    ledger.create_cobox_deployment(
        "sample",
        "",
        "owner",
        revision=None,
        unit_name="cobox-stack-sample",
        deploy_unit_name="cobox-deploy-sample",
        app="fakeapp",
        app_contract=1,
    )
    Provisioner(config, ledger, Discovery(config))._fork_checkout("sample", "fakeapp")
    fork = root / "sample"
    assert fork.is_dir() and not ownership.read_fork(fork).daemon
    row = ledger.get_deployment("sample")
    assert row.state == "starting" and not row.checkout_path and not row.fork_created
    # While the daemon runs, the call may still be in flight; nothing is reported.
    assert report(config, ledger) == []

    die(ledger)
    # Restart recovery deletes the unstarted request, which records no checkout or fork.
    worker = Provisioner(config, ledger, Discovery(config))
    worker.cleanup_unstarted("sample", row.deploy_unit_name)
    assert not ledger.list_deployments()
    assert fork.is_dir(), "recovery must not remove a fork it cannot prove is Cobox's"

    [entry] = report(config, ledger)
    assert entry["name"] == "sample"
    assert entry["owner"] == config.require_daemon_id()
    assert entry["reason"].startswith("possible fork from an interrupted deploy of sample")
    assert row.uid in entry["reason"]
    assert " rm " not in entry["next"] and "cobox destroy" not in entry["next"]
    assert "cobox ls --json" in entry["next"]
    assert entry["next"].endswith("then run cobox forget sample to drop only the fork intent")
    assert [call[1] for call in calls] == ["fork"], "nothing may remove the fork"

    # A person removes the fork and forgets the fork intent.
    subprocess.run(["rm", "-rf", str(fork)], check=True)
    response = client.post("/api/deployments/sample/forget")
    assert response.status_code == 200, response.text
    assert response.json() == {
        "instance": "sample",
        "status": "forgotten",
        "attempt_id": response.headers["Cobox-Attempt-Id"],
        "time_receipt": response.headers["Cobox-Time-Receipt"],
    }
    assert report(config, ledger) == []
    again = client.post("/api/deployments/sample/forget")
    assert again.status_code == 409 and "does not exist" in again.text


def test_stamped_row_cannot_cover_unknown_intent_path_without_lookup(
    client, config, ledger, app_repo, app_revision, forks
):
    # An earlier call crashed; its fork was then removed by hand.
    earlier = ledger.record_fork_intent("sample", "fakeapp", "forktool")
    # Another tool's fork under the same name is not proven gone by forktool's fresh fork.
    other = ledger.record_fork_intent("sample", "fakeapp", "other-tool")
    die(ledger)
    assert len(report(config, ledger)) == 2
    response = deploy(client, app_repo, app_revision)
    assert response.status_code == 201, response.text
    row = ledger.get_deployment("sample")
    assert row.fork_created and ownership.read_fork(row.checkout_path).daemon
    with ledger.database.transaction() as connection:
        assert {row["id"] for row in connection.execute("SELECT id FROM fork_intent")} == {
            earlier,
            other,
        }
    # Neither old tool can locate its fork. The row's own marker cannot link
    # either earlier intent to this checkout.
    entries = report(config, ledger)
    assert len(entries) == 2
    assert any("other-tool" in entry["reason"] for entry in entries)
    assert all(" rm " not in entry["next"] for entry in entries)
    assert all("cobox show sample" in entry["next"] for entry in entries)
    assert all("compare the fork's path" in entry["next"] for entry in entries)
    assert all("cobox destroy" not in entry["next"] for entry in entries)


def test_old_tool_failure_clears_intent_but_unusable_output_and_timeout_keep_it(
    config, ledger, monkeypatch, tmp_path
):
    from cobox.core import fork_call

    mode = tmp_path / "mode"
    mode.write_text("fail")
    tool = tmp_path / "legacy-tool"
    tool.write_text(
        "#!/bin/sh\n"
        "[ \"$1\" = help ] && { echo 'fork APP NAME; rm APP NAME'; exit 0; }\n"
        '[ "$1" = fork ] && [ "$#" = 3 ] || exit 2\n'
        '[ "$2" = fakeapp ] || exit 1\n'
        f"case $(cat '{mode}') in\n"
        "fail) echo exists >&2; exit 1;;\n"
        "path) echo 'not a path';;\n"
        "timeout) sleep 60;;\nesac\n"
    )
    tool.chmod(0o755)
    worker = Provisioner(replace(config, fork_tool=str(tool)), ledger, Discovery(config))
    with pytest.raises(ProvisionError, match="exists"):
        worker._fork_checkout("sample", "fakeapp")
    with ledger.database.transaction() as connection:
        assert not connection.execute("SELECT * FROM fork_intent").fetchall()

    mode.write_text("path")
    with pytest.raises(ProvisionError, match="not an existing checkout path"):
        worker._fork_checkout("other", "fakeapp")
    # The call returned, so the fork intent is reported while this process still runs.
    entry = next(item for item in report(config, ledger) if item["name"] == "other")
    assert entry["name"] == "other" and "cobox ls --json" in entry["next"]
    assert " rm " not in entry["next"] and "cobox forget other" in entry["next"]

    mode.write_text("timeout")
    run = fork_call.run
    monkeypatch.setattr(fork_call, "run", lambda argv, **kw: run(argv, **(kw | {"timeout": 1})))
    with pytest.raises(ProvisionError, match="timed out.*next: cobox gc --dry-run"):
        worker._fork_checkout("slow", "fakeapp")
    assert {entry["name"] for entry in report(config, ledger)} == {"other", "slow"}


def test_row_recording_the_name_never_hides_a_different_fork_intent(
    config, ledger, app_repo, tmp_path
):
    from app_support import create_managed_deployment

    checkout = tmp_path / "recorded"
    create_managed_deployment(
        ledger, "sample", str(checkout), "owner", revision="HEAD", unit_name=None, fork_created=True
    )
    ledger.record_fork_intent("sample", "fakeapp", "forktool")
    die(ledger)
    # A row under this name is not evidence about the intent's incarnation.
    assert len(report(config, ledger)) == 1
    ledger.set_deployment_state("sample", "gone")
    assert checkout.exists() and len(report(config, ledger)) == 1
    subprocess.run(["rm", "-rf", str(checkout)], check=True)
    [entry] = report(config, ledger)
    assert "cobox ls --json" in entry["next"] and " rm " not in entry["next"]
    assert entry["next"].endswith("then run cobox forget sample to drop only the fork intent")


def test_fork_intent_under_live_row_with_unknown_path_requires_comparison(config, ledger, app_repo):
    from app_support import create_managed_deployment

    create_managed_deployment(
        ledger, "sample", str(app_repo), "owner", revision="HEAD", unit_name=None
    )
    ledger.record_fork_intent("sample", "fakeapp", "forktool")
    die(ledger)
    [entry] = report(config, ledger)
    assert " rm " not in entry["next"]
    assert "cobox destroy" not in entry["next"]
    assert "cobox show sample" in entry["next"]
    assert "compare the fork's path" in entry["next"]
    assert "cobox forget sample" in entry["next"]
    assert not ledger.forget_fork_intents("missing")


@pytest.mark.parametrize("known_path", [False, True])
@pytest.mark.parametrize("call", ["caller", "tool", "ended"])
def test_forget_uncovered_intent_leaves_live_deployment_untouched(
    client, config, ledger, app_repo, tmp_path, known_path, call
):
    from app_support import create_managed_deployment

    from cobox.core import daemon_leases

    row = create_managed_deployment(
        ledger, "sample", str(app_repo), "owner", revision="HEAD", unit_name=None
    )
    ledger.create_lease(row.instance, "owner", "1h")
    intent = ledger.record_fork_intent("sample", "fakeapp", "forktool", deployment_uid="old-fork")
    if known_path:
        ledger.record_fork_result(intent, tmp_path / "interrupted-fork")
    if call != "caller":
        die(ledger)
    if call == "tool":
        ledger.bind_fork_process(intent, os.getpid(), daemon_leases.process_start(os.getpid()))
    before = ledger.get_deployment("sample").as_dict()
    marker = (app_repo / ".git/cobox-owner.json").read_text()

    response = client.post("/api/deployments/sample/forget")
    assert response.status_code == (200 if call == "ended" else 409), response.text
    assert ledger.get_deployment("sample").as_dict() == before
    assert (app_repo / ".git/cobox-owner.json").read_text() == marker
    assert bool(ledger.get_fork_intent(intent)) is (call != "ended")
    if call == "ended":
        # Without an intent, the usual live-checkout refusal still applies.
        assert client.post("/api/deployments/sample/forget").status_code == 409


@pytest.mark.parametrize("link", ["path", "stamp"])
def test_forget_only_verified_row_coverage_keeps_usual_refusal(
    client, config, ledger, app_repo, link
):
    from app_support import create_managed_deployment

    row = create_managed_deployment(
        ledger,
        "sample",
        str(app_repo),
        "owner",
        revision="HEAD",
        unit_name=None,
        fork_created=True,
    )
    # The managed-row helper seeds a legacy marker without creation evidence.
    ownership.marker_path(app_repo).unlink()
    ownership.write_fork(config, row)
    intent = ledger.record_fork_intent("sample", "fakeapp", "forktool", deployment_uid=row.uid)
    if link == "path":
        ledger.record_fork_result(intent, app_repo)
    die(ledger)
    before = ledger.get_deployment("sample").as_dict()
    response = client.post("/api/deployments/sample/forget")
    assert response.status_code == (409 if link == "path" else 200), response.text
    if link == "path":
        assert "forget accepts registered, legacy or missing-checkout deployments" in response.text
    assert ledger.get_deployment("sample").as_dict() == before
    assert bool(ledger.get_fork_intent(intent)) is (link == "path")


def test_reused_pid_does_not_keep_a_fork_intent_in_flight(config, ledger):
    ledger.record_fork_intent("sample", "fakeapp", "forktool")
    assert report(config, ledger) == []
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fork_intent SET process_start='1'")
    assert len(report(config, ledger)) == 1
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fork_intent SET process_start=?, boot_id='other-boot'", ("1",))
    assert len(report(config, ledger)) == 1


def test_fixture_build_fork_path_records_the_call_before_any_row(config, ledger, forks):
    root, _calls = forks
    worker = Provisioner(config, ledger, Discovery(config))
    checkout = worker._fork_checkout("fx-build", "fakeapp")
    assert checkout == root / "fx-build" and not ledger.list_deployments()
    with ledger.database.transaction() as connection:
        [intent] = connection.execute("SELECT * FROM fork_intent").fetchall()
    assert intent["instance"] == "fx-build" and intent["deployment_uid"] is not None
    assert Path(checkout).is_dir()


def test_fork_tool_killed_by_a_signal_keeps_and_reports_the_fork_intent(config, ledger, tmp_path):
    # SIGKILL skips the tool's own cleanup, such as forktool's EXIT trap, so a partial fork stays.
    forks = tmp_path / "partial-forks"
    tool = tmp_path / "killed-fork-tool"
    tool.write_text(f'#!/bin/sh\nmkdir -p "{forks}/$3"\nkill -9 $$\n')
    tool.chmod(0o755)
    worker = Provisioner(replace(config, fork_tool=str(tool)), ledger, Discovery(config))
    with pytest.raises(ProvisionError) as raised:
        worker._fork_checkout("sample", "fakeapp")
    assert raised.value.returncode == -9
    assert (forks / "sample").is_dir()
    with ledger.database.transaction() as connection:
        assert len(connection.execute("SELECT * FROM fork_intent").fetchall()) == 1
    # The call returned, so it is reported while this process still runs.
    [entry] = report(config, ledger)
    assert entry["name"] == "sample" and "cobox ls --json" in entry["next"]
    assert " rm " not in entry["next"] and "cobox forget sample" in entry["next"]
