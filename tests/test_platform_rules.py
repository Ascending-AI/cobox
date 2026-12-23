"""Executable Cobox platform rules."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path

import pytest
from conftest import config_defaults, copy_template_db

from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.fixtures.identity import IngestionIdentity
from cobox.fixtures.manager import FixtureRegistry
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner, ProvisionError


def test_cobox_leases_are_shared_two_owners_can_lease_one_deployment(
    tmp_path: Path,
) -> None:
    """ADR 0111: independent owners can hold leases on one deployment."""
    copy_template_db(tmp_path / "cobox.db")
    ledger = Ledger(Database(tmp_path / "cobox.db"))
    ledger.register_deployment("shared", str(tmp_path), "builder")

    first = ledger.create_lease("shared", "alice", "1h")
    second = ledger.create_lease("shared", "bob", "1h")

    assert first.id != second.id
    assert {(item["owner"], item["deployment_instance"]) for item in ledger.list_leases()} == {
        ("alice", "shared"),
        ("bob", "shared"),
    }


def test_cobox_refuses_to_destroy_a_protected_deployment_even_with_force(
    tmp_path: Path,
) -> None:
    """ADR 0117: force cannot destroy a protected deployment."""
    config = config_defaults(state_dir=tmp_path / "cobox", protected=("guarded",))
    copy_template_db(config.database_path)
    ledger = Ledger(Database(config.database_path), config=config)
    for name in ("cobox.yaml", "adapter.py"):
        shutil.copy2(Path(__file__).parent / "fixtures/fakeapp" / name, tmp_path / name)
    from cobox.hangar.app.runtime import in_checkout

    ledger.register_deployment(
        "guarded",
        str(tmp_path),
        "builder",
        protected=True,
        description=in_checkout(tmp_path, config).describe("guarded"),
    )
    provisioner = Provisioner(config, ledger, Discovery(config))

    with pytest.raises(ProvisionError, match="protected"):
        provisioner.destroy("guarded")
    assert ledger.get_deployment("guarded").state != "gone"


def test_cobox_build_sharing_requires_identity_and_recipe_inputs(tmp_path: Path) -> None:
    """Explicit builds preserve ingestion identity as well as recipe inputs."""
    copy_template_db(tmp_path / "cobox.db")
    registry = FixtureRegistry(Database(tmp_path / "cobox.db"))
    identity = IngestionIdentity("a" * 40, "fake:" + "1" * 16, "migration-a")
    fixture, claimed = registry.claim(
        "corpus",
        identity,
        tmp_path / "fixture",
        "builder",
        "build",
        "first",
        inputs="corpus:one",
        inputs_summary="first corpus",
    )
    assert claimed
    changed_code = replace(identity, rev="c" * 40, identity="fake:" + "2" * 16)
    reused, claimed = registry.claim(
        "corpus",
        changed_code,
        tmp_path / "other",
        "builder",
        "build",
        "other",
        inputs="corpus:one",
    )
    assert reused.id != fixture.id and claimed
    reused, claimed = registry.claim(
        "corpus",
        replace(identity, rev="d" * 40),
        tmp_path / "same",
        "builder",
        "build",
        "same",
        inputs="corpus:one",
    )
    assert reused.id == fixture.id and not claimed
    different, new_claim = registry.claim(
        "corpus",
        identity,
        tmp_path / "new",
        "builder",
        "build",
        "new",
        inputs="corpus:two",
    )
    assert new_claim and different.id != fixture.id
    registry.ready(fixture.id, size_bytes=100)
    assert registry.newest_ready("corpus", "build", inputs="corpus:one").id == fixture.id
    assert registry.newest_ready("corpus", "build", inputs="corpus:two") is None
