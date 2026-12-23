import json

import pytest

from cobox.fixtures.drift import fixture_drift, for_deployment
from cobox.fixtures.identity import IdentityResolver
from cobox.hangar.app import AppContractError


def test_identity_caches_by_sha_and_ignores_dirty_inputs(
    app_repo, app_revision, tmp_path, monkeypatch, adapter_overrides
):
    log = tmp_path / "calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    resolver = IdentityResolver(tmp_path / "state")
    first = resolver.resolve(app_revision, app_repo)
    (app_repo / "adapter.py").write_text("raise RuntimeError('dirty')")
    second = resolver.resolve(app_revision, app_repo)
    assert first == second
    assert first.identity == "fake:abc"
    assert (
        sum(json.loads(line)["command"] == "identity" for line in log.read_text().splitlines()) == 1
    )
    assert not list((tmp_path / "state/insp").glob("*"))


def test_unknown_identity_is_not_cached(app_repo, app_revision, tmp_path, adapter_overrides):
    adapter_overrides(identity={"exit_code": 7})
    resolver = IdentityResolver(tmp_path / "state")
    assert resolver.resolve(app_revision, app_repo).identity == "unknown:adapter failed"
    assert not (tmp_path / "state/ingestion-identities" / f"{app_revision}.json").exists()
    adapter_overrides()
    assert resolver.resolve(app_revision, app_repo).identity == "fake:abc"


def test_drift_counts_only_adapter_paths(history, tmp_path):
    repo, old, new, _ = history
    report = fixture_drift(
        {"id": "corpus", "source_rev": old, "identity": "fake:abc"},
        new,
        repo,
        state_dir=tmp_path / "state",
    )
    assert report["commits_behind"] == 1
    assert report["ingestion_commits_total"] == 1
    assert report["identity_matches"] is True
    assert "1 ingestion-path commit since" in report["summary"]
    assert "Inputs not compared: fixture recipe unavailable" in report["summary"]


@pytest.mark.parametrize("action", ["share", "resume", "retarget", "attach"])
@pytest.mark.parametrize("planned_deployment", [None, "planned"])
def test_drift_summary_names_actual_action_and_preserves_history(
    history, tmp_path, action, planned_deployment
):
    repo, old, new, _ = history
    report = fixture_drift(
        {"id": "corpus", "source_rev": old, "identity": "fake:abc"},
        new,
        repo,
        planned_deployment,
        state_dir=tmp_path / "state",
    )
    original = dict(report)
    result = for_deployment(report, "actual", action=action)
    details = report["summary"].split(" (", 1)[1]
    prefix = (
        "Attaching fixture corpus to new deployment actual"
        if action == "attach"
        else "Reusing deployment actual with fixture corpus"
    )
    assert result == report | {"summary": f"{prefix} ({details}"}
    assert report == original


@pytest.mark.parametrize("schema", [None, 2])
def test_identity_refuses_contract_before_inspection(app_repo, app_revision, tmp_path, schema):
    from app_support import git

    if schema is None:
        (app_repo / "cobox.yaml").unlink()
    else:
        (app_repo / "cobox.yaml").write_text("schema: 2")
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Unsupported app")
    with pytest.raises(AppContractError):
        IdentityResolver(tmp_path / "state").resolve("HEAD", app_repo)
    assert not (tmp_path / "state").exists()


def test_drift_cli_refuses_missing_manifest_with_blocked_exit(
    app_repo, app_revision, monkeypatch, capsys
):
    import argparse
    import io

    from app_support import git

    from cobox.fixtures.drift import main

    (app_repo / "cobox.yaml").unlink()
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Missing contract")
    monkeypatch.setattr(
        "sys.stdin", io.StringIO(json.dumps({"id": "fixture", "source_rev": app_revision}))
    )
    assert main(argparse.Namespace(repo=app_repo, revision="HEAD", deployment=None)) == 3
    output = capsys.readouterr()
    assert json.loads(output.out)["action"] == "blocked"
    assert "has no cobox.yaml; rebase onto main" in output.err


def test_answered_unknown_identity_uses_no_real_migration_tree(
    app_repo, app_revision, tmp_path, adapter_overrides
):
    adapter_overrides(
        identity={
            "json": {
                "schema": 1,
                "identity": "unknown:inputs unavailable",
                "paths": [],
                "migrations_tree": "MISSING",
            }
        }
    )
    answer = IdentityResolver(tmp_path).resolve(app_revision, app_repo)
    assert answer.identity == "unknown:inputs unavailable" and answer.migrations_tree != "MISSING"
    assert not (tmp_path / "ingestion-identities").exists()
