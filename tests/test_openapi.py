from __future__ import annotations

import json

import pytest

from cobox import daemon, openapi


def test_generation_without_runtime_services(monkeypatch):
    def forbidden(*_args, **_kwargs):
        pytest.fail("schema generation accessed runtime services")

    for name in (
        "load_config",
        "Database",
        "Ledger",
        "Discovery",
        "JobManager",
        "Provisioner",
        "FixtureManager",
    ):
        monkeypatch.setattr(daemon, name, forbidden)
    monkeypatch.setattr("sqlite3.connect", forbidden)
    monkeypatch.setattr("socket.socket.connect", forbidden)
    monkeypatch.setattr("subprocess.run", forbidden)
    monkeypatch.setattr("asyncio.create_task", forbidden)
    monkeypatch.setattr("pathlib.Path.mkdir", forbidden)
    monkeypatch.setattr("pathlib.Path.write_text", forbidden)
    monkeypatch.setattr("pathlib.Path.write_bytes", forbidden)

    generated = openapi.generate()
    assert openapi.generate() == generated
    schema = json.loads(generated)
    assert "/api/version" in schema["paths"]
    assert "/api/deployments" in schema["paths"]
    assert "rev" in schema["components"]["schemas"]["DeployRequest"]["required"]
    assert generated == json.dumps(schema, indent=2, sort_keys=True) + "\n"


@pytest.mark.parametrize("contents", [None, b"{}\n"])
def test_check_rejects_missing_or_stale_schema(tmp_path, monkeypatch, capsys, contents):
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "openapi.json"
    if contents is not None:
        path.write_bytes(contents)

    assert openapi.main(["--check"]) == 1
    assert "just openapi" in capsys.readouterr().err
    assert (path.read_bytes() if path.exists() else None) == contents


def test_generate_and_check_schema(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert openapi.main([]) == 0
    path = tmp_path / "openapi.json"
    contents = path.read_bytes()
    assert openapi.main(["--check"]) == 0
    assert not capsys.readouterr().err

    # Even a formatting-only difference requires regeneration.
    path.write_bytes(contents + b"\n")
    assert openapi.main(["--check"]) == 1
    assert path.read_bytes() == contents + b"\n"
