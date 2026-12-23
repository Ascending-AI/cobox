import io
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from cobox import cli


@pytest.fixture(autouse=True)
def no_daemon(monkeypatch):
    monkeypatch.setattr(cli, "_client", lambda *a, **kw: pytest.fail("contacted daemon"))


@pytest.mark.parametrize("deployment", [None, "sample"])
def test_fixture_drift(monkeypatch, capsys, tmp_path, deployment):
    provenance = {"fixture_id": "fixture"}
    drift = {"summary": "fixture drift evidence"}

    def report(value, revision, repo, instance):
        assert (value, revision, repo, instance) == (provenance, "HEAD", tmp_path, deployment)
        return drift

    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(provenance)))
    monkeypatch.setattr("cobox.fixtures.drift.fixture_drift", report)
    arguments = ["fixture", "drift", "--repo", str(tmp_path), "--revision", "HEAD"]
    assert cli.main(arguments + (["--deployment", deployment] if deployment else [])) == 0
    assert json.loads(capsys.readouterr().out) == drift


@pytest.mark.parametrize("explicit_repo", [False, True])
def test_ingestion_identity(monkeypatch, capsys, tmp_path, explicit_repo):
    identity = {"ingestion_identity": "buck2:evidence"}

    def resolve(self, revision, repo):
        assert (revision, repo) == ("HEAD", tmp_path if explicit_repo else Path())
        return SimpleNamespace(as_dict=lambda: identity)

    monkeypatch.setattr("cobox.fixtures.identity.IdentityResolver.resolve", resolve)
    arguments = ["ingestion-identity", "HEAD"]
    assert cli.main(arguments + (["--repo", str(tmp_path)] if explicit_repo else [])) == 0
    assert json.loads(capsys.readouterr().out) == identity


@pytest.mark.parametrize("flag", ["--retarget-safe", "--restate-quiet"])
def test_generic_safety_name_keeps_old_flag_alias(flag):
    assert cli.parser().parse_args(["check", flag, "sample"]).retarget_safe


@pytest.mark.parametrize("flag", ["--supervisor-port", "--tilt-port"])
def test_generic_supervisor_name_keeps_old_port_flag_alias(flag):
    assert (
        cli.parser()
        .parse_args(["register", "--instance", "sample", "--checkout", "/tmp/app", flag, "12345"])
        .supervisor_port
        == 12345
    )


def test_listing_uses_generic_headers(managed, capsys):
    row = managed().as_dict()
    row["leases"] = []
    cli._print_deployments([row])
    output = capsys.readouterr().out
    assert "SUPERVISOR PID" in output and "DATABASES" in output
    assert "TILT" not in output and "LASH" not in output
