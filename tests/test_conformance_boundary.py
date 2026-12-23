"""Conformance boundary and `cobox.*` module-entrypoint invariants."""

from __future__ import annotations

import ast
import importlib
import subprocess
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    "old,new",
    [
        ("retarget", "hangar.retarget"),
        ("reuse", "hangar.reuse"),
        ("restart_test_hook", "core.restart_test_hook"),
    ],
)
def test_old_paths_alias_the_owned_module(old: str, new: str) -> None:
    assert importlib.import_module(f"cobox.{old}") is importlib.import_module(f"cobox.{new}")


def test_hangar_fixtures_shim_forwards_symbols_and_wires_main(monkeypatch) -> None:
    import cobox.fixtures.__main__ as fixtures_main
    import cobox.fixtures.manager as owned
    import cobox.hangar.fixtures as shim

    assert shim.FixtureManager is owned.FixtureManager
    assert shim.FixtureRegistry is owned.FixtureRegistry
    assert shim.FixtureError is owned.FixtureError

    seen: list[object] = []

    def fake_main(argv=None):
        seen.append(argv)
        return 0

    monkeypatch.setattr(fixtures_main, "main", fake_main)
    assert shim.main(["--help"]) == 0
    assert seen == [["--help"]]


def test_fixtures_api_exports_only_public_non_module_symbols() -> None:
    import cobox.fixtures.api as fixtures_api

    assert fixtures_api.__all__
    for name in fixtures_api.__all__:
        assert not name.startswith("_"), f"private symbol leaked in __all__: {name}"
        value = getattr(fixtures_api, name)
        assert not isinstance(value, types.ModuleType), f"submodule leaked in __all__: {name}"


def test_fixture_manager_requires_explicit_hooks(config, ledger) -> None:
    from cobox.fixtures.manager import FixtureManager

    with pytest.raises(TypeError, match="hooks"):
        FixtureManager(config, ledger.database)  # type: ignore[call-arg]


@pytest.mark.parametrize("module", ["cobox.fixtures", "cobox.hangar.fixtures"])
def test_fixture_worker_entrypoint(module: str) -> None:
    result = subprocess.run(
        [sys.executable, "-P", "-m", module, "--help"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert "capture" in result.stdout and "resume" in result.stdout
    assert "RuntimeWarning" not in result.stderr


def test_fixture_drift_entrypoint_has_no_runtime_warning() -> None:
    result = subprocess.run(
        [sys.executable, "-P", "-m", "cobox.fixtures.drift", "--help"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert "--revision" in result.stdout
    assert "RuntimeWarning" not in result.stderr


def test_cli_module_version_entrypoint() -> None:
    result = subprocess.run(
        [sys.executable, "-P", "-m", "cobox", "--version"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert "0.1.0" in result.stdout
    assert "RuntimeWarning" not in result.stderr


def test_openapi_module_check_entrypoint() -> None:
    result = subprocess.run(
        [sys.executable, "-P", "-m", "cobox.openapi", "--check"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 0, result.stderr
    assert "RuntimeWarning" not in result.stderr


def test_version_probe_keeps_core_callable() -> None:
    from cobox.core.version import code_version as owned_version
    from cobox.version import code_version

    assert code_version is owned_version


def test_conformance_tests_never_import_cobox() -> None:
    violations: list[str] = []
    for path in sorted((ROOT / "tests/conformance").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.split(".", 1)[0] == "cobox":
                        violations.append(f"{path.relative_to(ROOT)}:{node.lineno}: {alias.name}")
            elif (
                isinstance(node, ast.ImportFrom)
                and node.module
                and node.module.split(".", 1)[0] == "cobox"
            ):
                violations.append(f"{path.relative_to(ROOT)}:{node.lineno}: {node.module}")
    assert violations == [], f"conformance tests must never import cobox: {violations}"
