from __future__ import annotations

import base64
import fcntl
import json
import shutil
import subprocess
import sys
from dataclasses import replace
from itertools import count
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs

import httpx
import pytest
from app_support import create_managed_deployment

from cobox import cli
from cobox.core import release, units, update, version
from cobox.core.config import Update, load_config
from cobox.core.db import MIGRATIONS
from cobox.core.ownership import lock_identity
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower.jobs import JobManager, submit_job

OLD, NEW, NEWEST = "a" * 40, "b" * 40, "c" * 40
TEST_REPOSITORY = "example/cobox"
TEST_SOURCE = version.repository_source(TEST_REPOSITORY)
TEST_REINSTALL = update.reinstall_command(TEST_REPOSITORY)
INSTALLED_DATE = "2026-10-01T12:00:00Z"
MIGRATIONS_DIR = version.package_source() / "migrations"


def make_release(data, revision, *, source=TEST_SOURCE, executable=None):
    directory = data / "releases" / revision
    package = directory / ".venv/lib/cobox"
    package.mkdir(parents=True)
    python = directory / ".venv/bin/python"
    python.parent.mkdir()
    python.symlink_to(executable or sys.executable)
    shutil.copytree(MIGRATIONS_DIR, package / "migrations")
    record = {
        "origin": {"url": source, "vcs_info": {"vcs": "git", "commit_id": revision}},
        "code_version": "old-code" if revision == OLD else "new-code",
        "package": str(package.relative_to(directory)),
    }
    (directory / release.RELEASE_RECORD).write_text(json.dumps(record))
    return release.load_release(data, revision)


def _add_migration(rel: release.Release, step: int, floor: int) -> None:
    migrations = rel.package / "migrations"
    (migrations / f"{step:04}_extra.sql").write_text(f"CREATE TABLE extra_{step}(v TEXT);")
    with (migrations / "compat.toml").open("a") as out:
        out.write(f"\n[{step:04}]\nminimum_reader_version = {floor}\n")


def make_older_release(data):
    return make_release(data, "d" * 40)


def origin(monkeypatch, value):
    dist = SimpleNamespace(
        version="0.1.0", read_text=lambda _: None if value is None else json.dumps(value)
    )
    monkeypatch.setattr(version, "_distribution", lambda: dist)


def canonical(monkeypatch):
    origin(
        monkeypatch,
        {
            "url": TEST_SOURCE,
            "vcs_info": {"vcs": "git", "commit_id": OLD},
        },
    )


def workflow(revision, conclusion="success", number=1, status="completed"):
    return {
        "head_sha": revision,
        "path": ".github/workflows/ci.yml",
        "head_branch": "main",
        "event": "push",
        "status": status,
        "conclusion": conclusion,
        "run_number": number,
        "run_attempt": 1,
    }


@pytest.fixture
def scenario(config, ledger, monkeypatch):
    config = replace(
        config,
        auto_update=True,
        update=Update(repository=TEST_REPOSITORY, mode="auto", channel="main"),
    )
    canonical(monkeypatch)
    lock_identity(config, ledger.database)
    data = config.state_dir
    old = make_release(data, OLD)
    release.point_current(data, old)
    release.write_releases(data, release.Releases(OLD))
    monkeypatch.setattr(update, "package_source", lambda: old.package)
    monkeypatch.delenv("COBOX_URL", raising=False)
    monkeypatch.setattr(update, "load_config", lambda **_: config)
    monkeypatch.setattr(update, "code_version", lambda: "old-code")
    state = {
        "commands": [],
        "locks": [],
        "pinned": [],
        "commits": [NEW, OLD],
        "runs": {NEW: [workflow(NEW)]},
        "runs_answers": {},
        "sleeps": [],
        "compare": "ahead",
        "comparisons": {},
        "dates": {},
        "version": "old-code",
        "daemon_source": old.package,
        "restart": 0,
        "fail_health": False,
        "fail_ledger": False,
        "fail_build": False,
        "fail_verify": False,
        "reader_floor": None,
        "fail_rollback": False,
        "inactive": False,
    }

    def command(argv, **kwargs):
        state["commands"].append(argv)
        if argv[0] in {"gh", "git", "uv"}:
            assert not state["restart"] or not state.get("offline_on_restart")
        if argv[:3] == ["gh", "api", "--hostname"]:
            endpoint = argv[-1]
            assert endpoint == "user" or endpoint.startswith(f"repos/{TEST_REPOSITORY}/")
            if endpoint == "user":
                value = {"login": "tester"}
            elif "/commits?" in endpoint:
                query = parse_qs(endpoint.split("?", 1)[1])
                assert query["sha"] == ["main"]
                assert "path" not in query
                assert query["since"] == [INSTALLED_DATE]
                assert "page" not in query
                value = [
                    {"sha": sha}
                    for sha in state["commits"]
                    if state["dates"].get(sha, INSTALLED_DATE) >= query["since"][0]
                ][: int(query["per_page"][0])]
            elif "/commits/" in endpoint:
                assert endpoint.endswith(OLD)
                value = {
                    "commit": {
                        "author": {"date": "2020-01-01T00:00:00Z"},
                        "committer": {"date": INSTALLED_DATE},
                    }
                }
            elif "/compare/" in endpoint:
                sha = endpoint.split("...")[1].split("?")[0]
                base = endpoint.split("/compare/")[1].split("...")[0]
                value = {
                    "status": state["comparisons"].get(
                        (base, sha), state["comparisons"].get(sha, state["compare"])
                    )
                }
            elif "/contents/" in endpoint:
                name, ref = endpoint.split("/contents/")[1].split("?ref=")
                state["locks"].append((name, ref))
                if state.get("fail_lock") == ref:
                    if state.get("lock_answer") is not None:
                        return subprocess.CompletedProcess(argv, 0, state["lock_answer"], "")
                    return subprocess.CompletedProcess(argv, 1, "", "HTTP 403: rate limit")
                value = {"encoding": "base64", "content": base64.b64encode(ref.encode()).decode()}
            else:
                assert "/actions/workflows/ci.yml/runs?" in endpoint
                query = parse_qs(endpoint.split("?", 1)[1])
                assert query["branch"] == ["main"]
                assert query["event"] == ["push"]
                sha = endpoint.split("head_sha=")[1].split("&")[0]
                answers = state["runs_answers"].get(sha)
                runs = answers.pop(0) if answers else state["runs"].get(sha, [])
                value = {"workflow_runs": runs}
            return subprocess.CompletedProcess(argv, 0, json.dumps(value), "")
        if argv[:3] == ["git", "init", "--bare"]:
            Path(argv[-1]).mkdir()
        elif argv[:2] == ["git", "-C"]:
            pass
        elif argv[:2] == ["git", "clone"]:
            Path(argv[-1]).mkdir()
        elif argv[:3] == ["git", "checkout", "--detach"]:
            state["revision"] = argv[-1]
        elif argv[:2] == ["uv", "venv"]:
            assert argv[2] == "--relocatable"
            venv = Path(argv[-1])
            (venv / "bin").mkdir(parents=True)
            (venv / "bin/python").symlink_to(sys.executable)
        elif argv[:2] == ["uv", "sync"]:
            assert argv[2:] == ["--locked", "--no-dev", "--no-editable", "--no-active"]
            if "on_build" in state:
                state["on_build"]()
            if state["fail_build"]:
                return subprocess.CompletedProcess(argv, 1, "", "build failed")
            package = Path(kwargs["env"]["UV_PROJECT_ENVIRONMENT"]) / "lib/cobox"
            assert package.is_relative_to(data / "releases")
            assert kwargs["cwd"].name == "source"
            package.mkdir(parents=True)
            state["package"] = package
            shutil.copytree(MIGRATIONS_DIR, package / "migrations")
            if state["reader_floor"] is not None:
                next_step = len(MIGRATIONS) + 1
                migrations = package / "migrations"
                (migrations / f"{next_step:04}_extra.sql").write_text(
                    "CREATE TABLE candidate_only(value TEXT);"
                )
                with (migrations / "compat.toml").open("a") as out:
                    out.write(
                        f"\n[{next_step:04}]\nminimum_reader_version = {state['reader_floor']}\n"
                    )
        elif argv[1:3] == ["-I", "-c"]:
            assert Path(argv[0]) == state["package"].parents[1] / "bin/python"
            if len(argv) == 4:
                value = json.dumps(["new-code", str(state["package"])])
            else:
                value = "different-code" if state["fail_verify"] else "new-code"
            return subprocess.CompletedProcess(argv, 0, value, "")
        else:
            return systemctl(argv)
        return subprocess.CompletedProcess(argv, 0, "", "")

    def systemctl(argv):
        if argv == ["systemctl", "--user", "is-active", "cobox.service"]:
            if state["inactive"]:
                return subprocess.CompletedProcess(argv, 3, "inactive\n", "")
            return subprocess.CompletedProcess(argv, 0, "active\n", "")
        if argv[:3] == ["systemctl", "--user", "list-units"]:
            if error := state.get("list_units_error"):
                return subprocess.CompletedProcess(argv, 1, "", error)
            return subprocess.CompletedProcess(argv, 0, state.get("units", ""), "")
        if argv[:3] in (["systemctl", "--user", "reset-failed"], ["systemctl", "--user", "start"]):
            # Each restart first clears systemd's start limit and reopens the socket.
            return subprocess.CompletedProcess(argv, 0, "", "")
        assert argv == ["systemctl", "--user", "restart", "cobox.service"]
        # Every restart first clears systemd's start limit and reopens the socket.
        assert state["commands"][-3:-1] == [
            ["systemctl", "--user", "reset-failed", "cobox.service", "cobox.socket"],
            ["systemctl", "--user", "start", "cobox.socket"],
        ], state["commands"][-3:]
        assert not config.database_path.with_suffix(".db.pre-update").exists()
        state["restart"] += 1
        if state["restart"] == 2 and state["fail_rollback"]:
            return subprocess.CompletedProcess(argv, 1, "", "fallback restart failed")
        if "on_restart" in state:
            state["on_restart"]()

        selected = release.load_release(data, release.current_revision(data))
        state["version"] = (
            "unhealthy" if state["fail_health"] and state["restart"] == 1 else selected.code_version
        )
        state["daemon_source"] = (
            old.package if state.get("fail_source") and state["restart"] == 1 else selected.package
        )
        return subprocess.CompletedProcess(argv, 0, "", "")

    def transport(request):
        if request.url.path == "/api/version":
            value = {"code_version": state["version"], "source": str(state["daemon_source"])}
        else:
            assert request.url.path == "/api/jobs"
            if state["fail_ledger"] and state["restart"] == 1:
                return httpx.Response(503)
            value = []
        return httpx.Response(200, json=value)

    original_client = update._REAL_HTTPX_CLIENT
    monkeypatch.setattr(update.shell, "run", command)
    monkeypatch.setattr(
        update.httpx,
        "Client",
        lambda **kwargs: original_client(transport=httpx.MockTransport(transport), **kwargs),
    )
    monkeypatch.setattr(update, "HEALTH_TIMEOUT", 0.01)
    monkeypatch.setattr(update.time, "sleep", state["sleeps"].append)
    return state


def build_commands(state):
    return [argv for argv in state["commands"] if argv[:2] == ["uv", "sync"]]


def github_endpoints(state):
    return [argv[-1] for argv in state["commands"] if argv[:2] == ["gh", "api"]]


@pytest.mark.parametrize("commits", [[OLD], []])
def test_up_to_date_skips_without_restart(scenario, commits):
    scenario["commits"] = commits
    result = update.update()
    assert result["outcome"] == "skipped"
    assert "up to date" in result["reason"]
    assert result["from_revision"] == result["to_revision"] == OLD
    assert build_commands(scenario) == []
    assert scenario["restart"] == 0


def test_up_to_date_keeps_releases_if_unit_listing_fails(scenario, config):
    unused = make_release(config.state_dir, "d" * 40)
    scenario.update(commits=[OLD], list_units_error="systemd user manager unavailable")

    result = update.update()

    assert result["outcome"] == "skipped"
    assert result["pruning_error"] == "systemd user manager unavailable; next: cobox update"
    assert unused.directory.exists()


@pytest.mark.parametrize("job_class", ["build", "ingest", "eval", "other"])
@pytest.mark.parametrize("running", [True, False])
def test_queued_and_slot_holding_jobs_allow_update(scenario, ledger, config, job_class, running):
    job = submit_job(ledger, config, job_class=job_class, owner="test", argv=["true"])
    if running:
        ledger.mark_job_running(job.id)
    result = update.update()
    assert result["outcome"] == "updated"
    assert len(build_commands(scenario)) == 1
    assert scenario["restart"] == 1
    assert ledger.get_job(job.id).state == ("running" if running else "queued")


def test_update_never_rereads_config_after_building(scenario, monkeypatch):
    def break_config():
        def unparseable(**_kw):
            raise TypeError("new key")

        monkeypatch.setattr(update, "load_config", unparseable)

    scenario["on_build"] = break_config
    result = update.update()
    assert result["outcome"] == "updated"
    assert scenario["restart"] == 1


def test_unexpected_error_during_trial_rolls_back(scenario, config, monkeypatch):
    restart = update.restart_and_wait
    calls = []

    def fail_trial(client, expected, service):
        calls.append(expected.revision)
        if expected.revision == NEW:
            raise TypeError("could not read trial health response")
        restart(client, expected, service)

    monkeypatch.setattr(update, "restart_and_wait", fail_trial)
    result = update.update()
    assert result["outcome"] == "rolled_back"
    assert "could not read trial" in result["reason"]
    assert calls == [NEW, OLD]
    assert (config.state_dir / "failed-update-revision").read_text().strip() == NEW
    assert release.read_releases(config.state_dir) == release.Releases(OLD, failed=NEW)


def test_success_confirms_candidate_and_retains_previous(scenario, config):
    result = update.update()
    assert result["outcome"] == "updated"
    assert release.current_revision(config.state_dir) == NEW
    assert release.read_releases(config.state_dir) == release.Releases(NEW, previous=OLD)
    assert len(build_commands(scenario)) == 1
    assert scenario["restart"] == 1


def test_serving_jobs_do_not_block_success(scenario, ledger, config):
    create_managed_deployment(
        ledger, "serving", "/checkout", "test", revision=OLD, unit_name="cobox-tilt-serving"
    )
    job = submit_job(
        ledger,
        config,
        job_class="build",
        owner="test",
        argv=["tilt", "up"],
        deployment_instance="serving",
        detach=True,
        unit_name="cobox-tilt-serving",
    )
    ledger.mark_job_running(job.id)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='ready' WHERE instance='serving'")
    ledger.release_job_slot(job.id)
    result = update.update()
    assert result["outcome"] == "updated"
    assert result["from_revision"] == OLD and result["to_revision"] == NEW
    assert scenario["restart"] == 1
    assert build_commands(scenario) == [
        ["uv", "sync", "--locked", "--no-dev", "--no-editable", "--no-active"]
    ]
    event = ledger.list_events()[0]
    assert event.kind == "cobox.update"
    assert json.loads(event.message) == result
    assert ledger.get_job(job.id).state == "running"


def test_retarget_does_not_block_even_without_a_job(scenario, ledger):
    create_managed_deployment(
        ledger, "retarget", "/checkout", "test", revision=OLD, unit_name="cobox-tilt-retarget"
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='stopping', deploy_unit_name='retarget-unit'"
        )
    result = update.update()
    assert result["outcome"] == "updated"
    assert len(build_commands(scenario)) == 1
    assert ledger.get_deployment("retarget").state == "stopping"


@pytest.mark.parametrize("failed_step", ["fail_health", "fail_ledger", "fail_source"])
def test_failed_trial_rolls_back_offline(scenario, ledger, config, failed_step):
    scenario.update({failed_step: True, "offline_on_restart": True})
    result = update.update()
    assert result["outcome"] == "rolled_back"
    assert len(build_commands(scenario)) == 1
    assert scenario["version"] == "old-code"
    assert scenario["restart"] == 2
    assert release.current_revision(config.state_dir) == OLD
    event = ledger.list_events()[0]
    assert event.kind == "cobox.update_rolled_back"
    assert json.loads(event.message) == result


@pytest.mark.parametrize("failed_step", ["fail_build", "fail_verify"])
def test_failed_build_changes_nothing_live(scenario, ledger, config, failed_step):
    scenario[failed_step] = True
    result = update.update()
    assert result["outcome"] == "failed"
    assert "build failed" in result["reason"] or "does not match checkout" in result["reason"]
    assert len(build_commands(scenario)) == 1
    assert scenario["restart"] == 0
    assert release.current_revision(config.state_dir) == OLD
    assert release.read_releases(config.state_dir) == release.Releases(OLD)
    assert not (config.state_dir / "releases" / NEW).exists()
    assert not (config.state_dir / "failed-update-revision").exists()
    assert not (config.state_dir / "daemon-update.lock").exists()
    assert ledger.list_events() == []


def test_rollback_failure_is_reported(scenario, ledger, config):
    scenario.update(fail_health=True, fail_rollback=True)
    result = update.update()
    assert result["outcome"] == "rollback_failed"
    assert result["rollback_reason"] == "fallback restart failed"
    assert result["reason"].endswith("next: cobox-repair")
    assert release.current_revision(config.state_dir) == OLD
    assert ledger.list_events()[0].kind == "cobox.update_rolled_back"


def test_dry_run_has_no_install_restart_or_event(scenario, ledger, config):
    result = update.update(dry_run=True)
    assert result["outcome"] == "would_update"
    assert build_commands(scenario) == []
    assert scenario["restart"] == 0
    assert ledger.list_events() == []
    assert not config.database_path.with_suffix(".db.pre-update").exists()
    assert not (config.state_dir / "failed-update-revision").exists()


def test_inactive_systemd_service_skips(scenario, ledger):
    scenario["inactive"] = True
    result = update.update()
    assert result["outcome"] == "skipped"
    assert result["reason"].startswith("cobox.service is not active")
    assert build_commands(scenario) == []
    assert ledger.list_events() == []


def test_editable_install_skips_before_config_or_github(monkeypatch):
    origin(monkeypatch, {"url": "file:///checkout", "dir_info": {"editable": True}})
    monkeypatch.setattr(update, "load_config", lambda **_: pytest.fail("config accessed"))
    monkeypatch.setattr(update.shell, "run", lambda *_a, **_kw: pytest.fail("subprocess called"))
    result = update.update()
    assert result["outcome"] == "skipped"
    assert "editable installation" in result["reason"]
    assert "git pull" in result["reason"]


@pytest.mark.parametrize(
    "value",
    [
        {},
        {
            "url": "https://github.com/other/app",
            "subdirectory": "tools/cobox",
            "vcs_info": {"vcs": "git", "commit_id": OLD},
        },
        {
            "url": "https://github.com/another/repo",
            "vcs_info": {"vcs": "git", "commit_id": OLD},
        },
        {
            "url": TEST_SOURCE,
            "subdirectory": "other",
            "vcs_info": {"vcs": "git", "commit_id": OLD},
        },
        {
            "url": TEST_SOURCE,
            "vcs_info": {"vcs": "hg", "commit_id": OLD},
        },
    ],
)
def test_noncanonical_install_skips(config, monkeypatch, value):
    configured = replace(config, auto_update=True, update=Update(repository=TEST_REPOSITORY))
    origin(monkeypatch, value)
    monkeypatch.setattr(update, "load_config", lambda **_: configured)
    monkeypatch.setattr(update.shell, "run", lambda *_a, **_kw: pytest.fail("subprocess called"))
    result = update.update()
    assert result["outcome"] == "skipped"
    assert result["reason"] == (
        f"installation is not from the {TEST_REPOSITORY} repository root; "
        f"reinstall with: {TEST_REINSTALL}"
    )


def test_install_without_origin_reports_reinstall(config, monkeypatch):
    configured = replace(config, auto_update=True, update=Update(repository=TEST_REPOSITORY))
    origin(monkeypatch, None)
    monkeypatch.setattr(update, "load_config", lambda **_: configured)
    monkeypatch.setattr(update.shell, "run", lambda *_a, **_kw: pytest.fail("subprocess called"))
    result = update.update()
    assert result["outcome"] == "skipped"
    assert result["reason"] == (
        f"installation is not from {TEST_REPOSITORY}; reinstall with: {TEST_REINSTALL}"
    )


@pytest.mark.parametrize("commit", [{}, {"commit_id": "main"}, {"commit_id": None}])
def test_install_without_pinned_revision_reports_exact_reason(config, monkeypatch, commit):
    configured = replace(config, auto_update=True, update=Update(repository=TEST_REPOSITORY))
    origin(monkeypatch, {"url": TEST_SOURCE, "vcs_info": {"vcs": "git", **commit}})
    monkeypatch.setattr(update, "load_config", lambda **_: configured)
    monkeypatch.setattr(update.shell, "run", lambda *_a, **_kw: pytest.fail("subprocess called"))
    result = update.update()
    assert result["outcome"] == "skipped"
    assert result["reason"] == "installation has no pinned git revision"


@pytest.mark.parametrize("json_mode", [False, True])
def test_foreign_origin_cli_prints_reinstall_command(config, monkeypatch, capsys, json_mode):
    configured = replace(config, auto_update=True, update=Update(repository=TEST_REPOSITORY))
    monkeypatch.setattr(update, "load_config", lambda **_: configured)
    origin(
        monkeypatch,
        {
            "url": "https://github.com/other/app",
            "subdirectory": "tools/cobox",
            "vcs_info": {"vcs": "git", "commit_id": OLD},
        },
    )
    assert cli.main(["update", *(["--json"] if json_mode else [])]) == 0
    output = capsys.readouterr().out
    reason = (
        f"installation is not from the {TEST_REPOSITORY} repository root; "
        f"reinstall with: {TEST_REINSTALL}"
    )
    if json_mode:
        assert json.loads(output)["reason"] == reason
    else:
        assert output == f"cobox update: skipped: {reason}\n"


@pytest.mark.parametrize("suffix", ["", ".git"])
def test_repository_root_origin_is_accepted(monkeypatch, suffix):
    origin(
        monkeypatch,
        {
            "url": TEST_SOURCE + suffix,
            "vcs_info": {"vcs": "git", "commit_id": OLD},
        },
    )
    assert update.installed_revision(TEST_REPOSITORY) == OLD


def test_disabled_skips_github(scenario, config, monkeypatch):
    monkeypatch.setattr(
        update,
        "load_config",
        lambda **_: replace(config, auto_update=False, update=Update(repository=TEST_REPOSITORY)),
    )
    assert "disabled" in update.update()["reason"]
    assert scenario["commands"] == []


@pytest.mark.parametrize("auto_update", [False, True])
def test_unconfigured_update_repository_skips_github(scenario, config, monkeypatch, auto_update):
    monkeypatch.setattr(
        update,
        "load_config",
        lambda **_: replace(config, auto_update=auto_update, update=Update(repository=None)),
    )
    result = update.update()
    assert result["outcome"] == "skipped"
    assert "[update].repository" in result["reason"]
    assert scenario["commands"] == []


@pytest.mark.parametrize("dry_run", [False, True])
def test_isolated_daemon_skips_before_github(scenario, config, monkeypatch, tmp_path, dry_run):
    # auto_update stays true: a hand-written isolated config need not disable it.
    isolated = replace(config, state_dir=tmp_path / "isolated", daemon_id="s123")
    monkeypatch.setattr(update, "load_config", lambda **_: isolated)

    result = update.update(dry_run=dry_run)

    assert result["outcome"] == "skipped"
    assert result["reason"].startswith(
        "only the box daemon updates cobox; this config is isolated daemon s123's"
    )
    assert "unset COBOX_CONFIG and COBOX_URL and run `cobox update`" in result["reason"]
    assert result["to_revision"] is None
    assert scenario["commands"] == []
    assert scenario["restart"] == 0


NOT_VISIBLE = "has no cobox CI result visible on GitHub yet; rerun `cobox update` in 30 s"
FAILED = "failed cobox CI on main (failure)"


@pytest.mark.parametrize(
    ("runs", "verdict"),
    [
        ([], NOT_VISIBLE),
        ([workflow(NEW, "failure")], FAILED),
        ([workflow(NEW, None, status="in_progress")], "is still running cobox CI on main"),
        ([workflow(NEW), workflow(NEW, "failure", number=2)], FAILED),
        ([workflow(NEWEST)], NOT_VISIBLE),
        ([{**workflow(NEW), "path": ".github/workflows/other.yml"}], NOT_VISIBLE),
        ([{**workflow(NEW), "head_branch": "feature"}], NOT_VISIBLE),
        ([{**workflow(NEW), "event": "pull_request"}], NOT_VISIBLE),
    ],
)
def test_ci_not_green_skips(scenario, runs, verdict):
    scenario["commits"] = [NEW, OLD]
    scenario["runs"][NEW] = runs
    result = update.update()
    assert result["outcome"] == "skipped"
    assert result["reason"] == f"newer cobox commit {NEW[:7]} {verdict}; staying on {OLD[:7]}"
    assert "up to date" not in result["reason"]
    assert build_commands(scenario) == []


def test_briefly_empty_runs_answer_is_retried_before_installing(scenario):
    scenario["runs_answers"][NEW] = [[], []]
    result = update.update()
    assert result["outcome"] == "updated" and result["to_revision"] == NEW
    assert scenario["sleeps"] == list(update.RUNS_RETRY_DELAYS[:2])


def test_failed_ci_is_not_retried_or_installed(scenario):
    scenario["runs"][NEW] = [workflow(NEW, "failure")]
    result = update.update()
    assert result["reason"] == f"newer cobox commit {NEW[:7]} {FAILED}; staying on {OLD[:7]}"
    assert scenario["sleeps"] == []
    assert build_commands(scenario) == []


def test_persistently_empty_runs_answer_skips_after_retries(scenario):
    scenario["runs"] = {}
    result = update.update()
    assert result["outcome"] == "skipped"
    assert result["reason"] == f"newer cobox commit {NEW[:7]} {NOT_VISIBLE}; staying on {OLD[:7]}"
    assert scenario["sleeps"] == list(update.RUNS_RETRY_DELAYS)
    assert build_commands(scenario) == []


def test_empty_answer_retries_stop_at_the_discovery_deadline(scenario, monkeypatch):
    scenario["runs"] = {}
    monkeypatch.setattr(update, "DISCOVERY_TIMEOUT", 3.0)
    result = update.update()
    assert result["reason"] == f"newer cobox commit {NEW[:7]} {NOT_VISIBLE}; staying on {OLD[:7]}"
    assert scenario["sleeps"] == [update.RUNS_RETRY_DELAYS[0]]
    assert build_commands(scenario) == []


def test_only_the_newest_commit_retries_an_empty_answer(scenario):
    scenario["commits"] = [NEWEST, NEW, "d" * 40]
    scenario["runs"] = {}
    update.update()
    assert len(scenario["sleeps"]) == len(update.RUNS_RETRY_DELAYS)


def test_selects_newest_green_commit(scenario):
    scenario["commits"] = [NEWEST, NEW, OLD]
    scenario["runs"][NEWEST] = [workflow(NEWEST, "failure")]
    assert update.candidate_revision(OLD, TEST_REPOSITORY) == NEW
    assert len(github_endpoints(scenario)) == 7


def test_pin_with_only_older_history_has_bounded_calls(scenario):
    history = [f"{i:040x}" for i in range(200)]
    scenario["commits"] = history
    scenario["dates"] = dict.fromkeys(history, "2026-09-30T12:00:00Z")
    result = update.update()
    assert result["outcome"] == "skipped" and "up to date" in result["reason"]
    assert len(github_endpoints(scenario)) == 3
    assert build_commands(scenario) == []


def test_stops_at_first_passing_candidate(scenario):
    scenario["commits"] = [NEWEST, NEW, *[f"{i:040x}" for i in range(200)]]
    scenario["runs"][NEWEST] = [workflow(NEWEST)]
    assert update.candidate_revision(OLD, TEST_REPOSITORY) == NEWEST
    assert len(github_endpoints(scenario)) == 5


def test_no_passing_ci_has_bounded_calls(scenario):
    scenario["commits"] = [NEWEST, NEW]
    scenario["runs"] = {}
    result = update.update()
    assert result["reason"] == (
        f"newer cobox commit {NEWEST[:7]} {NOT_VISIBLE}; staying on {OLD[:7]}"
    )
    assert len(github_endpoints(scenario)) == 7 + len(update.RUNS_RETRY_DELAYS)
    assert build_commands(scenario) == []


def test_discovery_call_limit_skips_without_paging_history(scenario):
    scenario["commits"] = [f"{i:040x}" for i in range(200)]
    scenario["runs"] = {}
    result = update.update()
    assert result["outcome"] == "skipped"
    assert result["reason"] == (
        f"newer cobox commit {scenario['commits'][0][:7]} {NOT_VISIBLE}; "
        f"staying on {OLD[:7]}; "
        f"no passing cobox CI among the newest {update.DISCOVERY_LIMIT} cobox commits; "
        "waiting for one to pass"
    )
    assert "up to date" not in result["reason"]
    assert len(github_endpoints(scenario)) == (
        3 + 2 * update.DISCOVERY_LIMIT + len(update.RUNS_RETRY_DELAYS)
    )
    assert build_commands(scenario) == []


def test_older_passing_commit_does_not_hide_newer_commit_without_ci(scenario):
    scenario["commits"] = [NEWEST, NEW]
    scenario["comparisons"][NEW] = "behind"
    result = update.update()
    assert result["reason"] == (
        f"newer cobox commit {NEWEST[:7]} {NOT_VISIBLE}; staying on {OLD[:7]}"
    )
    assert not any(f"head_sha={NEW}&" in endpoint for endpoint in github_endpoints(scenario))
    assert build_commands(scenario) == []


def test_considers_only_push_runs_on_main(scenario):
    update.candidate_revision(OLD, TEST_REPOSITORY)
    runs = [argv[-1] for argv in scenario["commands"] if "/runs?" in argv[-1]]
    assert runs and all("event=push" in endpoint for endpoint in runs)


@pytest.mark.parametrize("status", ["behind", "identical"])
def test_install_pinned_past_newest_green_commit_does_not_move_back(scenario, status):
    scenario["commits"] = [NEW]
    scenario["compare"] = status
    result = update.update()
    assert result["outcome"] == "skipped" and "up to date" in result["reason"]
    assert result["to_revision"] == OLD
    assert build_commands(scenario) == []


def test_discovery_deadline_skips_without_replacing_tool(scenario, monkeypatch):
    times = count(step=update.DISCOVERY_TIMEOUT + 1)
    monkeypatch.setattr(update.time, "monotonic", lambda: next(times))
    result = update.update()
    assert result["outcome"] == "skipped" and "discovery exceeded" in result["reason"]
    assert build_commands(scenario) == []


@pytest.mark.parametrize("missing", [True, False])
def test_gh_missing_or_unauthenticated_skips(scenario, monkeypatch, missing):
    def gh(argv, **kwargs):
        if missing:
            raise FileNotFoundError("gh")
        return subprocess.CompletedProcess(argv, 1, "", "authentication required")

    monkeypatch.setattr(update.shell, "run", gh)
    result = update.update()
    assert result["outcome"] == "skipped"
    assert "unavailable" in result["reason"]


def test_submissions_and_retarget_claims_proceed_during_install(scenario, ledger, config):
    create_managed_deployment(
        ledger, "sample", "/checkout", "test", revision=OLD, unit_name="cobox-tilt-sample"
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='ready', fork_created=1, tilt_attached=1, tilt_port=12345"
        )

    def submit_during_build():
        assert scenario["restart"] == 0
        job = submit_job(ledger, config, job_class="build", owner="test", argv=["true"])
        assert job.state == "queued"
        lease = ledger.begin_retarget(ledger.get_deployment("sample"), "unit", "test", "5m")
        assert lease.deployment_instance == "sample"

    scenario["on_build"] = submit_during_build
    assert update.update()["outcome"] == "updated"
    assert len(ledger.list_jobs()) == 1
    assert ledger.get_deployment("sample").notes == "retarget requested"


def test_running_job_outcome_is_recovered_after_update(scenario, ledger, config, monkeypatch):
    job = submit_job(ledger, config, job_class="build", owner="test", argv=["true"])
    ledger.mark_job_running(job.id)
    assert update.update()["outcome"] == "updated"
    assert ledger.get_job(job.id).as_dict()["slot_holding"]
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    monkeypatch.setattr(
        manager, "_unit_status", lambda _: {"ActiveState": "active", "MainPID": "123"}
    )
    manager.recover_running_jobs()
    assert ledger.get_job(job.id).state == "running"
    Path(job.log_path).with_suffix(".exit").write_text("0\n")
    recovered = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    monkeypatch.setattr(
        recovered, "_unit_status", lambda _: {"ActiveState": "inactive", "Result": "success"}
    )
    recovered.recover_running_jobs()
    assert ledger.get_job(job.id).state == "succeeded"
    assert ledger.get_job(job.id).exit_code == 0


def test_rollback_keeps_migration_and_worker_writes(scenario, ledger, config):
    job = submit_job(ledger, config, job_class="build", owner="before", argv=["true"])

    def candidate_migration():
        if scenario["restart"] == 1:
            with ledger.database.transaction() as connection:
                connection.execute("CREATE TABLE candidate_only(value TEXT)")
                connection.execute("INSERT INTO candidate_only VALUES ('candidate')")
                connection.execute(f"PRAGMA user_version={len(MIGRATIONS) + 1}")
            submit_job(ledger, config, job_class="build", owner="during", argv=["true"])

    scenario.update(on_restart=candidate_migration, fail_ledger=True, reader_floor=len(MIGRATIONS))
    result = update.update()
    assert result["outcome"] == "rolled_back"
    assert ledger.get_job(job.id).owner == "before"
    assert {job.owner for job in ledger.list_jobs()} == {"before", "during"}
    with ledger.database.transaction() as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == len(MIGRATIONS) + 1
        assert connection.execute("SELECT value FROM candidate_only").fetchone()[0] == "candidate"


def test_incompatible_migration_is_refused_and_recorded(scenario, ledger, config):
    scenario["reader_floor"] = len(MIGRATIONS) + 1
    result = update.update()
    assert result["outcome"] == "skipped"
    assert f"minimum_reader_version {len(MIGRATIONS) + 1}" in result["reason"]
    assert (
        f'next: uvx --isolated --from "git+{TEST_SOURCE}@{NEW}" '
        "cobox install --allow-incompatible-migration"
    ) in result["reason"]
    assert scenario["restart"] == 0
    assert release.current_revision(config.state_dir) == OLD
    assert release.read_releases(config.state_dir) == release.Releases(OLD, failed=NEW)
    assert (config.state_dir / "failed-update-revision").read_text().strip() == NEW
    event = ledger.list_events()[0]
    assert event.kind == "cobox.update_skipped"
    assert json.loads(event.message) == result


def test_check_compatibility_one_way_still_refuses_downgrades_and_live_workers(
    tmp_path, ledger, config, monkeypatch
):
    data = config.state_dir
    older = make_older_release(data)
    current = make_release(data, OLD)
    step2 = len(MIGRATIONS) + 1
    _add_migration(current, step2, step2)
    # Candidate adds a migration raising floor above `current`'s schema.
    candidate = make_release(data, NEW)
    next_step = step2 + 1
    _add_migration(candidate, step2, step2)
    _add_migration(candidate, next_step, next_step)

    # 1. Downgrade is STILL refused even with allow_confirmed_floor_bump=True.
    create_managed_deployment(
        ledger,
        "recovering",
        "/checkout",
        "test",
        revision=OLD,
        unit_name="cobox-supervisor-recovering-1",
    )
    with ledger.database.transaction() as conn:
        conn.execute(
            "UPDATE schema_compatibility SET minimum_reader_version=? WHERE id=1",
            (step2,),
        )
        conn.execute(f"PRAGMA user_version = {step2}")
    monkeypatch.setattr(
        release.shell,
        "run",
        lambda argv, **_kw: subprocess.CompletedProcess(argv, 0, "", ""),
    )
    with pytest.raises(release.IncompatibleRelease, match="knows schema"):
        release.check_compatibility(
            config.database_path, older, current, allow_confirmed_floor_bump=True
        )

    # 2. Live worker unit on `confirmed` blocks even when cobox.service also appears
    # in either order.
    uri = current.directory.as_uri()
    for units_output in (
        f"cobox.service loaded active running cobox releases {uri}\n"
        f"cobox-job-xyz.service loaded active running cobox releases {uri}\n",
        f"cobox-job-xyz.service loaded active running cobox releases {uri}\n"
        f"cobox.service loaded active running cobox releases {uri}\n",
    ):
        monkeypatch.setattr(
            release.shell,
            "run",
            lambda argv, out=units_output, **_kw: subprocess.CompletedProcess(argv, 0, out, ""),
        )
        with pytest.raises(
            release.LiveReleaseConflict,
            match=(
                r"cobox-job-xyz\.service.*cobox install "
                r"--allow-incompatible-migration after the unit finishes"
            ),
        ):
            release.check_compatibility(
                config.database_path,
                candidate,
                current,
                allow_confirmed_floor_bump=True,
                service_unit="cobox.service",
            )

    # 3. `service_unit` itself IS properly matched and excluded during a one-way install
    # (both with and without the `.service` suffix).
    daemon_only_output = f"cobox.service loaded active running cobox releases {uri}\n"
    monkeypatch.setattr(
        release.shell,
        "run",
        lambda argv, **_kw: subprocess.CompletedProcess(argv, 0, daemon_only_output, ""),
    )
    for unit_arg in ("cobox.service", "cobox"):
        assert (
            release.check_compatibility(
                config.database_path,
                candidate,
                current,
                allow_confirmed_floor_bump=True,
                service_unit=unit_arg,
            )
            == next_step
        )

    # 4. A live recovery/deployment supervisor unit running an incompatible release IS
    # refused by BOTH cobox install --allow-incompatible-migration AND plain cobox update.
    recovery_output = (
        f"cobox.service loaded active running cobox releases {uri}\n"
        f"cobox-supervisor-recovering-1.service loaded active running cobox releases {uri}\n"
    )
    monkeypatch.setattr(
        release.shell,
        "run",
        lambda argv, **_kw: subprocess.CompletedProcess(argv, 0, recovery_output, ""),
    )
    with pytest.raises(
        release.LiveReleaseConflict, match=r"cobox-supervisor-recovering-1\.service"
    ):
        release.check_compatibility(
            config.database_path,
            candidate,
            current,
            allow_confirmed_floor_bump=True,
            service_unit="cobox.service",
        )

    older_supervisor_output = (
        "cobox-supervisor-recovering-1.service loaded active running "
        f"cobox releases {older.directory.as_uri()}\n"
    )
    monkeypatch.setattr(
        release.shell,
        "run",
        lambda argv, **_kw: subprocess.CompletedProcess(argv, 0, older_supervisor_output, ""),
    )
    with pytest.raises(
        release.LiveReleaseConflict,
        match=r"cobox-supervisor-recovering-1\.service.*next: cobox update after the unit finishes",
    ):
        release.check_compatibility(config.database_path, current, current)

    # 5. Non-GitHub (local checkout) candidate hints name the candidate's own Python binary,
    # never bare `cobox install` (which runs the old release) or an unpushed GitHub URL.
    local_candidate = make_release(data, "e" * 40, source="file:///tmp/local-cobox")
    _add_migration(local_candidate, step2, step2)
    _add_migration(local_candidate, next_step, next_step)
    with pytest.raises(release.IncompatibleRelease) as local_error:
        release.check_compatibility(
            config.database_path,
            local_candidate,
            current,
            repository=TEST_REPOSITORY,
        )
    assert str(local_candidate.python) in str(local_error.value)
    assert "install --allow-incompatible-migration" in str(local_error.value)
    assert "github.com" not in str(local_error.value)


def test_update_skips_when_one_way_upgrade_marker_is_present(scenario, config):
    (config.state_dir / release.ONE_WAY_MARKER).write_text("{}\n")
    result = update.update()
    assert result["outcome"] == "skipped"
    assert "one-way cobox upgrade did not complete" in result["reason"]
    assert scenario["restart"] == 0


def test_failed_trial_retires_an_unreadable_previous_release(scenario, config):
    data = config.state_dir
    previous = make_older_release(data)
    _add_migration(release.load_release(data, OLD), len(MIGRATIONS) + 1, len(MIGRATIONS))
    release.write_releases(data, release.Releases(OLD, previous.revision))
    scenario.update(reader_floor=len(MIGRATIONS) + 1, fail_ledger=True)

    assert update.update()["outcome"] == "rolled_back"
    assert release.read_releases(data) == release.Releases(OLD, failed=NEW)
    assert release.current_revision(data) == OLD


def test_update_waits_for_an_older_worker_before_raising_the_reader_floor(scenario, config):
    data = config.state_dir
    older = make_older_release(data)
    _add_migration(release.load_release(data, OLD), len(MIGRATIONS) + 1, len(MIGRATIONS))
    unit = "cobox-deploy-example.service"
    scenario.update(
        reader_floor=len(MIGRATIONS) + 1,
        units=f"{unit} loaded active running cobox releases {older.directory.as_uri()}\n",
    )

    result = update.update()

    assert result["outcome"] == "skipped"
    assert unit in result["reason"]
    assert older.revision[:7] in result["reason"]
    assert f"schema {len(MIGRATIONS)}" in result["reason"]
    assert "next: cobox update" in result["reason"]
    assert scenario["restart"] == 0
    assert release.current_revision(data) == OLD

    scenario["units"] = ""
    assert update.update()["outcome"] == "updated"


@pytest.mark.parametrize("account_usage", [False, True])
def test_dispatched_unit_records_its_release(tmp_path, ledger, config, monkeypatch, account_usage):
    built = make_release(tmp_path, OLD)
    worker = make_release(tmp_path, NEW)
    monkeypatch.setattr(sys, "prefix", str(built.directory / ".venv"))
    monkeypatch.setattr(sys, "executable", str(built.python))

    command = units.systemd_command(
        config,
        "cobox-worker",
        tmp_path / "worker.log",
        [str(worker.python), "-m", "cobox"],
        account_usage=account_usage,
    )

    assert (
        f"--description=cobox releases {built.directory.as_uri()} {worker.directory.as_uri()}"
        in (command)
    )


def test_reexec_pins_the_virtual_environment_not_the_base_python(tmp_path, monkeypatch):
    built = make_release(tmp_path, OLD)
    release.point_current(tmp_path, built)
    monkeypatch.setattr(sys, "executable", str(tmp_path / "current/.venv/bin/python"))
    monkeypatch.setattr(sys, "argv", ["cobox", "serve"])
    calls = []
    monkeypatch.setattr(version.os, "execv", lambda exe, args: calls.append((exe, args)))

    version.reexec_release()

    assert calls == [(built.python, [str(built.python), "-P", "-m", "cobox", "serve"])]


def test_pruning_keeps_referenced_live_and_incomplete_releases(
    tmp_path, ledger, config, monkeypatch
):
    data = tmp_path / "release data"
    proc = tmp_path / "proc"
    proc.mkdir()
    current, previous, failed, exe, cmdline, env, queued, unused, incomplete, hook, old = (
        "abcdef12045"
    )
    for letter in (current, previous, failed, exe, cmdline, env, queued, unused, hook, old):
        make_release(data, letter * 40)
    releases = data / "releases"
    (releases / (incomplete * 40)).mkdir()
    (releases / ".build-other").mkdir()
    (releases / ("3" * 40)).symlink_to(releases / (current * 40))
    for pid in ("10", "20", "30"):
        (proc / pid).mkdir()
    (proc / "10/exe").symlink_to(releases / (exe * 40) / ".venv/bin/python")
    (proc / "20/cmdline").write_bytes(
        str(releases / (cmdline * 40) / ".venv/bin/python").encode() + b"\0-m\0cobox\0"
    )
    (proc / "30/environ").write_bytes(
        f"PATH={releases / (env * 40) / 'bin'}:/usr/bin\0HOME=/none\0".encode()
    )

    def list_units(argv, **_kwargs):
        assert argv[:3] == ["systemctl", "--user", "list-units"]
        assert "--all" in argv
        assert not any(arg.startswith("--state=") for arg in argv)
        output = (
            "cobox-other-finishing.service loaded deactivating stop-post stop "
            f"cobox releases {(releases / (hook * 40)).as_uri()}\n"
            "cobox-other-old.service loaded deactivating stop-post "
            f"/bin/sh -c export PATH='{releases / (old * 40)}/.venv/lib/cobox/core/kubectl-bin' "
            "cobox-child /usr/bin/true 'cobox releases log line'\n"
            "cobox-other-unrelated.service loaded active running "
            f"cobox releases {(tmp_path / 'other' / 'releases' / (unused * 40)).as_uri()}\n"
        )
        return subprocess.CompletedProcess(argv, 0, output, "")

    monkeypatch.setattr(release.shell, "run", list_units)
    submit_job(
        ledger,
        config,
        job_class="build",
        owner="queued",
        argv=[str(releases / (queued * 40) / ".venv/bin/python"), "-m", "cobox"],
    )
    obsolete = submit_job(
        ledger,
        config,
        job_class="build",
        owner="finished",
        argv=[str(releases / (unused * 40) / ".venv/bin/python"), "-m", "cobox"],
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET state='succeeded' WHERE id=?", (obsolete.id,))
    release.point_current(data, release.load_release(data, current * 40))
    record = release.Releases(current * 40, previous * 40, failed * 40)
    release.prune_releases(data, record, database=config.database_path, proc=proc)
    kept = (current, previous, failed, exe, cmdline, env, queued, incomplete, hook, old, "3")
    assert {p.name for p in releases.iterdir()} == {letter * 40 for letter in kept} | {
        ".build-other"
    }


@pytest.mark.parametrize("source", [TEST_SOURCE, "file:///checkout/cobox"])
def test_release_installation_origin_comes_from_the_record(tmp_path, monkeypatch, source):
    built = make_release(tmp_path, OLD, source=source)
    monkeypatch.setattr(sys, "prefix", str(built.directory / ".venv"))
    monkeypatch.setattr(version, "_distribution", lambda: pytest.fail("read wheel provenance"))
    assert version.installation_origin() == {
        "url": source,
        "vcs_info": {"vcs": "git", "commit_id": OLD},
    }
    if source == TEST_SOURCE:
        assert update.installed_revision(TEST_REPOSITORY) == OLD


@pytest.mark.parametrize("dry_run", [False, True])
def test_failed_candidate_is_skipped_but_newer_candidate_proceeds(scenario, config, dry_run):
    scenario["fail_health"] = True
    assert update.update()["outcome"] == "rolled_back"
    assert (config.state_dir / "failed-update-revision").read_text().strip() == NEW
    count_before = len(build_commands(scenario))
    result = update.update(dry_run=dry_run)
    assert result["outcome"] == "skipped"
    assert result["reason"] == (
        f"candidate {NEW[:7]} was refused or rolled back earlier; waiting for a newer tested commit"
    )
    assert len(build_commands(scenario)) == count_before
    scenario["commits"] = [NEWEST, NEW, OLD]
    scenario["runs"][NEWEST] = [workflow(NEWEST)]
    result = update.update(dry_run=dry_run)
    assert result["to_revision"] == NEWEST
    assert result["outcome"] == ("would_update" if dry_run else "updated")
    # A successful update forgets the rolled-back revision; a dry run changes nothing.
    assert (config.state_dir / "failed-update-revision").exists() is dry_run


def test_candidate_older_than_failed_revision_is_skipped(scenario, config):
    (config.state_dir / "failed-update-revision").write_text(NEWEST)
    scenario["comparisons"][(NEWEST, NEW)] = "behind"
    result = update.update()
    assert result["outcome"] == "skipped"
    assert "failed candidate" in result["reason"]
    assert build_commands(scenario) == []


def test_overlapping_update_skips(scenario, config):
    with (config.state_dir / "daemon-update.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = update.update()
    assert result["outcome"] == "skipped"
    assert "in progress" in result["reason"]
    assert len(build_commands(scenario)) == 1
    assert scenario["restart"] == 0
    assert release.current_revision(config.state_dir) == OLD


def test_health_deadline_is_bounded(monkeypatch, tmp_path):
    times = count(step=10)
    monkeypatch.setattr(update.time, "monotonic", lambda: next(times))
    monkeypatch.setattr(update.time, "sleep", lambda _: None)
    monkeypatch.setattr(release, "command", lambda *_a, **_kw: "")
    client = httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(503)))
    with client, pytest.raises(RuntimeError, match="deadline"):
        update.restart_and_wait(client, make_release(tmp_path, OLD), "cobox.service")


@pytest.mark.parametrize(
    "outcome, exit_code",
    [("skipped", 0), ("updated", 0), ("rolled_back", 1), ("rollback_failed", 1)],
)
def test_update_cli_json_and_exit_status(monkeypatch, capsys, outcome, exit_code):
    monkeypatch.setattr(update, "update", lambda **kwargs: {"outcome": outcome, "reason": "test"})
    assert cli.main(["update", "--json"]) == exit_code
    assert json.loads(capsys.readouterr().out)["outcome"] == outcome


def test_auto_update_config_default_disable_and_validation(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text('repository = "/checkout"\n')
    assert load_config(path, create=False).auto_update is False
    path.write_text('repository = "/checkout"\n[update]\nrepository = "example/cobox"\n')
    assert load_config(path, create=False).auto_update is True
    path.write_text(
        'repository = "/checkout"\nauto_update = false\n[update]\nrepository = "example/cobox"\n'
    )
    assert load_config(path, create=False).auto_update is False
    path.write_text('repository = "/checkout"\nauto_update = "false"\n')
    with pytest.raises(ValueError, match="auto_update must be a boolean"):
        load_config(path, create=False)


def _start_release_server(routes: dict[str, tuple[int, bytes, dict[str, str]]]):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    requests_seen: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            requests_seen.append(self.path)
            entry = routes.get(self.path)
            if entry is None:
                self.send_response(404)
                self.end_headers()
                return
            status, body, headers = entry
            self.send_response(status)
            for key, value in headers.items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_port}", requests_seen


def _stable_scenario(
    config,
    ledger,
    monkeypatch,
    *,
    mode: str = "check",
    soak_days: int | float = 3,
    published_at: str = "2026-12-10T10:00:00Z",
    urgent: bool = False,
    installed_version: str = "0.1.0",
    manifest_version: str = "0.2.0",
    manifest_commit: str = NEW,
    installed_package_version: str | None = None,
    trusted_comment_override: str | None = None,
    manifest_ledger_schema: int | None = None,
    manifest_min_reader: int | None = None,
    tamper_manifest: bool = False,
    tamper_requirements: bool = False,
    manifest_404: bool = False,
    sig_404: bool = False,
    pin_keys: bool = True,
):
    import hashlib
    from datetime import UTC, datetime

    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

    from cobox.core.release_signing import encode_minisign_public_key, sign_minisign

    priv = Ed25519PrivateKey.generate()
    key_id = b"\x01\x02\x03\x04\x05\x06\x07\x08"
    pub_b64 = encode_minisign_public_key(
        priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw), key_id
    )
    req_bytes = f"cobox=={manifest_version} --hash=sha256:".encode() + (b"a" * 64) + b"\n"
    req_sha = hashlib.sha256(req_bytes).hexdigest()

    routes: dict[str, tuple[int, bytes, dict[str, str]]] = {}
    server, base_url, requests_seen = _start_release_server(routes)

    manifest_dict = {
        "schema": 1,
        "version": manifest_version,
        "commit": manifest_commit,
        "published_at": published_at,
        "urgent": urgent,
        "ledger_schema": manifest_ledger_schema or len(MIGRATIONS),
        "minimum_reader_version": manifest_min_reader
        if manifest_min_reader is not None
        else max(step.minimum_reader_version for step in MIGRATIONS),
        "requirements_url": f"{base_url}/releases/download/v{manifest_version}/requirements.txt",
        "requirements_sha256": req_sha,
    }
    manifest_bytes = (json.dumps(manifest_dict, indent=2, sort_keys=True) + "\n").encode("utf-8")
    comment = trusted_comment_override or f"version={manifest_version} commit={manifest_commit}"
    sig_text = sign_minisign(
        manifest_bytes,
        priv,
        key_id,
        trusted_comment=comment,
        prehashed=True,
    )
    served_manifest = manifest_bytes + b" " if tamper_manifest else manifest_bytes
    served_req = req_bytes + b"# tampered\n" if tamper_requirements else req_bytes

    # Exercise real 302 redirects matching github.com/<repo>/releases/latest/download/...
    if not manifest_404:
        routes["/releases/latest/download/release.json"] = (
            302,
            b"",
            {"Location": f"/releases/download/v{manifest_version}/release.json"},
        )
        routes[f"/releases/download/v{manifest_version}/release.json"] = (
            200,
            served_manifest,
            {"Content-Type": "application/json"},
        )
    if not sig_404:
        routes["/releases/latest/download/release.json.minisig"] = (
            302,
            b"",
            {"Location": f"/releases/download/v{manifest_version}/release.json.minisig"},
        )
        routes[f"/releases/download/v{manifest_version}/release.json.minisig"] = (
            200,
            sig_text.encode("utf-8"),
            {"Content-Type": "text/plain"},
        )
    routes[f"/releases/download/v{manifest_version}/requirements.txt"] = (
        200,
        served_req,
        {"Content-Type": "text/plain"},
    )

    configured = replace(
        config,
        auto_update=True,
        update=Update(
            repository=TEST_REPOSITORY,
            mode=mode,
            channel="stable",
            soak_days=soak_days,
            public_keys=(pub_b64,) if pin_keys else (),
            url=base_url,
        ),
    )
    canonical(monkeypatch)
    lock_identity(configured, ledger.database)
    data = configured.state_dir
    if (data / "releases" / OLD).exists():
        shutil.rmtree(data / "releases" / OLD)
    old = make_release(data, OLD)
    # Stamp installed version onto the confirmed release marker.
    marker_path = old.directory / release.RELEASE_RECORD
    marker_data = json.loads(marker_path.read_text())
    marker_data["version"] = installed_version
    marker_path.write_text(json.dumps(marker_data))
    release.point_current(data, old)
    release.write_releases(data, release.Releases(OLD))
    monkeypatch.setattr(update, "package_source", lambda: old.package)
    monkeypatch.delenv("COBOX_URL", raising=False)
    monkeypatch.delenv("COBOX_URL", raising=False)
    monkeypatch.setattr(update, "load_config", lambda **_: configured)
    monkeypatch.setattr(update, "code_version", lambda: "old-code")
    monkeypatch.setattr(update, "_utcnow", lambda: datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC))

    built_ver = (
        installed_package_version if installed_package_version is not None else manifest_version
    )
    state: dict = {
        "commands": [],
        "version": "old-code",
        "daemon_source": old.package,
        "restart": 0,
        "package": None,
        "server": server,
        "requests": requests_seen,
    }

    def command(argv, **kwargs):
        state["commands"].append(argv)
        assert argv[0] != "gh", "stable channel must never invoke gh CLI"
        if argv[:2] == ["uv", "venv"]:
            assert argv[2] == "--relocatable"
            assert "--python" in argv and ">=3.12" in argv
            venv = Path(argv[-1])
            (venv / "bin").mkdir(parents=True)
            (venv / "bin/python").symlink_to(sys.executable)
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:3] == ["uv", "pip", "sync"]:
            assert "--require-hashes" in argv
            assert "--only-binary" in argv and ":all:" in argv
            py_idx = argv.index("--python")
            venv_dir = Path(argv[py_idx + 1]).parents[1]
            package = venv_dir / "lib/cobox"
            package.mkdir(parents=True)
            shutil.copytree(MIGRATIONS_DIR, package / "migrations")
            state["package"] = package
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[1:3] == ["-I", "-c"]:
            return subprocess.CompletedProcess(
                argv, 0, json.dumps(["new-code", str(state["package"]), built_ver]), ""
            )
        if argv == ["systemctl", "--user", "is-active", "cobox.service"]:
            return subprocess.CompletedProcess(argv, 0, "active\n", "")
        if argv[:3] == ["systemctl", "--user", "list-units"]:
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:3] in (["systemctl", "--user", "reset-failed"], ["systemctl", "--user", "start"]):
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv == ["systemctl", "--user", "restart", "cobox.service"]:
            state["restart"] += 1
            selected = release.load_release(data, release.current_revision(data))
            state["version"] = selected.code_version
            state["daemon_source"] = selected.package
            return subprocess.CompletedProcess(argv, 0, "", "")
        raise AssertionError(f"unexpected command: {argv}")

    def transport(request):
        if request.url.path == "/api/version":
            return httpx.Response(
                200,
                json={"code_version": state["version"], "source": str(state["daemon_source"])},
            )
        assert request.url.path == "/api/jobs"
        return httpx.Response(200, json=[])

    original_client = update._REAL_HTTPX_CLIENT
    monkeypatch.setattr(update.shell, "run", command)
    monkeypatch.setattr(
        update.httpx,
        "Client",
        lambda **kwargs: original_client(transport=httpx.MockTransport(transport), **kwargs),
    )
    monkeypatch.setattr(update, "HEALTH_TIMEOUT", 0.05)
    return state, configured


def test_stable_check_mode_reports_update_available_without_download_or_build(
    config, ledger, monkeypatch, capsys
):
    state, _ = _stable_scenario(config, ledger, monkeypatch, mode="check")
    try:
        assert cli.main(["update", "--json"]) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["outcome"] == "update_available"
        assert payload["to_revision"] == NEW
        assert payload["to_version"] == "0.2.0"
        assert "cobox update --apply" in payload["reason"]
        assert "/releases/latest/download/release.json" in state["requests"]
        assert "/releases/download/v0.2.0/release.json" in state["requests"]
        assert "/releases/download/v0.2.0/requirements.txt" not in state["requests"]
        assert state["commands"] == []
    finally:
        state["server"].shutdown()


def test_stable_mode_off_skips_and_apply_overrides(config, ledger, monkeypatch):
    state, _ = _stable_scenario(config, ledger, monkeypatch, mode="off")
    try:
        skipped = update.update()
        assert skipped["outcome"] == "skipped"
        assert '[update].mode = "off"' in skipped["reason"]
        assert "cobox update --apply" in skipped["reason"]
        assert state["requests"] == []

        applied = update.update(apply=True)
        assert applied["outcome"] == "updated"
        assert applied["to_revision"] == NEW
        assert any(cmd[:3] == ["uv", "pip", "sync"] for cmd in state["commands"])
    finally:
        state["server"].shutdown()


def test_stable_soak_delay_and_apply_override(config, ledger, monkeypatch, capsys):
    # Published 1 day ago with soak_days=3 -> soaking (exit 0), no download.
    state, _ = _stable_scenario(
        config,
        ledger,
        monkeypatch,
        mode="auto",
        soak_days=3,
        published_at="2026-12-21T12:00:00Z",
        urgent=False,
    )
    try:
        assert cli.main(["update", "--json"]) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["outcome"] == "soaking"
        assert "2d" in payload["reason"]
        assert "cobox update --apply" in payload["reason"]
        assert "/releases/download/v0.2.0/requirements.txt" not in state["requests"]

        # --apply overrides soak immediately.
        applied = update.update(apply=True)
        assert applied["outcome"] == "updated"
        assert "/releases/download/v0.2.0/requirements.txt" in state["requests"]
        assert state["restart"] == 1
    finally:
        state["server"].shutdown()


def test_stable_urgent_bypasses_soak_window(config, ledger, monkeypatch):
    # urgent=true bypasses soak window automatically.
    urgent_state, _ = _stable_scenario(
        config,
        ledger,
        monkeypatch,
        mode="auto",
        soak_days=3,
        published_at="2026-12-22T11:55:00Z",
        urgent=True,
    )
    try:
        result = update.update()
        assert result["outcome"] == "updated"
        assert urgent_state["restart"] == 1
    finally:
        urgent_state["server"].shutdown()


def test_stable_pre_download_schema_floor_refuses_before_downloading_requirements(
    config, ledger, monkeypatch
):
    future_floor = len(MIGRATIONS) + 2
    state, _ = _stable_scenario(
        config,
        ledger,
        monkeypatch,
        mode="auto",
        manifest_ledger_schema=future_floor,
        manifest_min_reader=future_floor,
    )
    try:
        result = update.update(apply=True)
        assert result["outcome"] == "skipped"
        assert f"minimum_reader_version {future_floor}" in result["reason"]
        assert "cobox install --allow-incompatible-migration" in result["reason"]
        assert "/releases/download/v0.2.0/requirements.txt" not in state["requests"]
        assert state["commands"] == []
        assert state["restart"] == 0
    finally:
        state["server"].shutdown()


@pytest.mark.parametrize(
    ("kwargs", "expected_error"),
    [
        ({"tamper_manifest": True}, "signature verification failed"),
        ({"pin_keys": False}, "no release signing public keys are pinned"),
        ({"tamper_requirements": True}, "SHA-256 mismatch"),
    ],
)
def test_stable_verification_failures_fail_closed(
    config, ledger, monkeypatch, capsys, kwargs, expected_error
):
    state, _ = _stable_scenario(config, ledger, monkeypatch, mode="auto", **kwargs)
    try:
        assert cli.main(["update", "--apply", "--json"]) == 1
        payload = json.loads(capsys.readouterr().out)
        assert payload["outcome"] == "failed"
        assert expected_error in payload["reason"]
        assert state["restart"] == 0
        assert not any(cmd[:2] == ["uv", "venv"] for cmd in state["commands"])
    finally:
        state["server"].shutdown()


def test_update_refuses_dry_run_and_apply_together(capsys):
    with pytest.raises(ValueError, match="cannot be combined"):
        update.update(dry_run=True, apply=True)
    with pytest.raises(SystemExit) as exc:
        cli.main(["update", "--dry-run", "--apply"])
    assert exc.value.code == 2
    assert "not allowed with argument" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("kwargs", "expected_name", "expected_cmd"),
    [
        (
            {"prefix": "/home/u/.local/share/uv/tools/cobox"},
            "uv tool",
            "uv tool upgrade cobox",
        ),
        (
            {"prefix": "/home/u/.local/share/pipx/venvs/cobox"},
            "pipx",
            "pipx upgrade cobox",
        ),
        (
            {"prefix": "/nix/store/abc123-cobox-0.1.0"},
            "Nix",
            "Nix / Home Manager",
        ),
        (
            {"pkg_source": "/usr/lib/python3/dist-packages/cobox"},
            "system package manager",
            "OS package manager",
        ),
        (
            {"pkg_source": "/usr/share/cobox/cobox"},
            "system package manager",
            "OS package manager",
        ),
        (
            {"origin": {"url": "file:///src/cobox", "dir_info": {"editable": True}}},
            "editable checkout",
            "git pull",
        ),
    ],
)
def test_detect_install_manager_and_refusal(
    tmp_path, monkeypatch, kwargs, expected_name, expected_cmd
):
    detected = update.detect_install_manager(
        state_dir=tmp_path / "state",
        executable=tmp_path / "other/bin/python",
        prefix=kwargs.get("prefix", tmp_path / "other"),
        pkg_source=kwargs.get("pkg_source", tmp_path / "other/site-packages/cobox"),
        origin=kwargs.get("origin"),
    )
    assert detected is not None
    assert detected.name == expected_name
    assert expected_cmd in detected.upgrade_command

    # Managed release under <state_dir>/releases/ returns None (self-update allowed).
    managed_pkg = tmp_path / "state" / "releases" / OLD / ".venv/lib/cobox"
    managed_pkg.mkdir(parents=True)
    assert (
        update.detect_install_manager(
            state_dir=tmp_path / "state",
            executable=tmp_path / "state" / "releases" / OLD / ".venv/bin/python",
            prefix=tmp_path / "state" / "releases" / OLD / ".venv",
            pkg_source=managed_pkg,
        )
        is None
    )

    # update() refuses uv tool installs before touching network or building.
    canonical(monkeypatch)
    monkeypatch.setattr(
        update,
        "load_config",
        lambda **_: replace(
            config_defaults_for_detect(tmp_path),
            update=Update(repository=TEST_REPOSITORY, mode="auto", channel="main"),
        ),
    )
    monkeypatch.setattr(update, "require_box_daemon", lambda _cfg: None)
    monkeypatch.setattr(
        update,
        "detect_install_manager",
        lambda **_kw: update.InstallManager("uv tool", "uv tool upgrade cobox", "/uv/tools/cobox"),
    )
    monkeypatch.setattr(update.shell, "run", lambda *_a, **_kw: pytest.fail("subprocess called"))
    res = update.update()
    assert res["outcome"] == "skipped"
    assert "uv tool" in res["reason"]
    assert "uv tool upgrade cobox" in res["reason"]


def config_defaults_for_detect(tmp_path: Path):
    from conftest import config_defaults

    return config_defaults(state_dir=tmp_path / "state")


def test_detect_install_manager_checks_state_dir_first_and_uv_tool_dir_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # Managed release placed under a path that also contains `/usr/local/lib` or `uv/tools`
    # MUST be treated as managed when `state_dir` is passed.
    custom_state = tmp_path / "usr/local/lib/cobox-state"
    managed_pkg = custom_state / "releases" / OLD / ".venv/lib/cobox"
    managed_pkg.mkdir(parents=True)
    assert (
        update.detect_install_manager(
            state_dir=custom_state,
            executable=custom_state / "releases" / OLD / ".venv/bin/python",
            prefix=custom_state / "releases" / OLD / ".venv",
            pkg_source=managed_pkg,
        )
        is None
    )

    # Custom UV_TOOL_DIR env var is detected even when path does not contain `uv/tools/`.
    custom_uv = tmp_path / "custom-tools"
    custom_uv.mkdir()
    monkeypatch.setenv("UV_TOOL_DIR", str(custom_uv))
    detected = update.detect_install_manager(
        state_dir=tmp_path / "other-state",
        executable=custom_uv / "cobox/bin/python",
        prefix=custom_uv / "cobox",
        pkg_source=custom_uv / "cobox/lib/cobox",
    )
    assert detected is not None
    assert detected.name == "uv tool"
    assert detected.upgrade_command == "uv tool upgrade cobox"


@pytest.mark.parametrize(
    ("installed_version", "manifest_version", "manifest_commit", "apply_flag"),
    [
        ("9.9.9", "0.0.1", NEW, False),
        ("9.9.9", "0.0.1", NEW, True),
        ("0.2.0", "0.1.5", NEW, True),
        ("0.2.0.dev3", "0.1.9", NEW, True),
        ("0.2.0", "0.2.0", NEW, True),  # equal version, different commit replay
    ],
)
def test_stable_strict_semver_downgrade_and_replay_refused(
    config,
    ledger,
    monkeypatch,
    installed_version,
    manifest_version,
    manifest_commit,
    apply_flag,
):
    state, _ = _stable_scenario(
        config,
        ledger,
        monkeypatch,
        mode="auto",
        installed_version=installed_version,
        manifest_version=manifest_version,
        manifest_commit=manifest_commit,
    )
    try:
        res = update.update(apply=apply_flag)
        assert res["outcome"] == "failed"
        assert "refusing downgrade or replay" in res["reason"]
        assert state["restart"] == 0
        assert not any(cmd[:2] == ["uv", "venv"] for cmd in state["commands"])
    finally:
        state["server"].shutdown()


def test_stable_trusted_comment_mismatch_and_built_version_mismatch_fail_closed(
    config, ledger, monkeypatch
):
    state, _ = _stable_scenario(
        config,
        ledger,
        monkeypatch,
        mode="auto",
        trusted_comment_override=f"version=0.2.0 commit={OLD}",
    )
    try:
        res = update.update(apply=True)
        assert res["outcome"] == "failed"
        assert "trusted comment does not match manifest" in res["reason"]
        assert state["restart"] == 0
    finally:
        state["server"].shutdown()

    # Built wheel package version != manifest version fails closed before switching.
    state2, _ = _stable_scenario(
        config,
        ledger,
        monkeypatch,
        mode="auto",
        installed_package_version="0.1.0",
    )
    try:
        res2 = update.update(apply=True)
        assert res2["outcome"] == "failed"
        assert "does not match signed manifest version" in res2["reason"]
        assert state2["restart"] == 0
    finally:
        state2["server"].shutdown()


def test_stable_failed_update_revision_and_version_skips(config, ledger, monkeypatch):
    state, configured = _stable_scenario(
        config,
        ledger,
        monkeypatch,
        mode="auto",
        installed_version="0.1.0",
        manifest_version="0.2.0",
        manifest_commit=NEW,
    )
    try:
        (configured.state_dir / "failed-update-revision").write_text(NEWEST + "\n")
        (configured.state_dir / "failed-update-version").write_text("0.2.0\n")
        res = update.update(apply=True)
        assert res["outcome"] == "skipped"
        assert "not newer than failed version 0.2.0" in res["reason"]
        assert state["restart"] == 0
    finally:
        state["server"].shutdown()


def test_stable_404_manifest_skips_while_404_sig_and_oversized_assets_fail_closed(
    config, ledger, monkeypatch, capsys
):
    # 404 on release.json -> skipped (exit 0).
    state_404, _ = _stable_scenario(config, ledger, monkeypatch, mode="check", manifest_404=True)
    try:
        assert cli.main(["update", "--json"]) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["outcome"] == "skipped"
        assert "no published stable release yet" in payload["reason"]
    finally:
        state_404["server"].shutdown()

    # 404 on release.json.minisig when release.json exists -> fail closed (exit 1).
    state_sig_404, _ = _stable_scenario(config, ledger, monkeypatch, mode="check", sig_404=True)
    try:
        assert cli.main(["update", "--json"]) == 1
        payload = json.loads(capsys.readouterr().out)
        assert payload["outcome"] == "failed"
        assert "404" in payload["reason"]
    finally:
        state_sig_404["server"].shutdown()

    # Oversized manifest fails closed against size cap.
    monkeypatch.setattr(update, "MAX_MANIFEST_BYTES", 32)
    state_big, _ = _stable_scenario(config, ledger, monkeypatch, mode="check")
    try:
        assert cli.main(["update", "--json"]) == 1
        payload = json.loads(capsys.readouterr().out)
        assert payload["outcome"] == "failed"
        assert "exceeds maximum allowed size" in payload["reason"]
    finally:
        state_big["server"].shutdown()


def test_main_channel_check_mode_and_apply(scenario, config, monkeypatch):
    check_cfg = replace(
        config,
        auto_update=True,
        update=Update(repository=TEST_REPOSITORY, mode="check", channel="main"),
    )
    monkeypatch.setattr(update, "load_config", lambda **_: check_cfg)
    result = update.update()
    assert result["outcome"] == "update_available"
    assert "cobox update --apply" in result["reason"]
    assert build_commands(scenario) == []

    applied = update.update(apply=True)
    assert applied["outcome"] == "updated"
    assert len(build_commands(scenario)) == 1
