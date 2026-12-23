"""Fake checkout seeding belongs to the test's scratch tree."""

import tempfile

from app_support import create_managed_deployment


def test_managed_checkout_uses_test_root_outside_system_temp(ledger, tmp_path, monkeypatch):
    # Model --basetemp outside gettempdir without changing pytest's default.
    system_temp = tmp_path / "unrelated-temp"
    system_temp.mkdir()
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(system_temp))
    checkout = tmp_path / "checkout"
    row = create_managed_deployment(
        ledger, "sample", str(checkout), "test", revision="fake", unit_name="cobox-test"
    )
    assert not row.legacy
    assert (checkout / "cobox.yaml").is_file()
    assert (checkout / "adapter.py").is_file()


def test_managed_checkout_does_not_seed_outside_test_root(ledger, tmp_path, monkeypatch):
    checkout = tmp_path / "another-tests-checkout"
    checkout.mkdir()
    manifest = checkout / "cobox.yaml"
    manifest.write_text("another application's manifest")
    own_root = tmp_path / "own-test"
    own_root.mkdir()
    namespaces = own_root / "namespaces"
    namespaces.mkdir()
    monkeypatch.setenv("TEST_NAMESPACES", str(namespaces))
    create_managed_deployment(
        ledger, "sample", str(checkout), "test", revision="fake", unit_name="cobox-test"
    )
    assert manifest.read_text() == "another application's manifest"
    assert not (checkout / "adapter.py").exists()
