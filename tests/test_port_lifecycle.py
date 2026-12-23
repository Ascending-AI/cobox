"""Port lifetime assertions through the existing deployment lifecycle writers."""

import pytest
from app_support import create_managed_deployment
from test_provision import provisioner as provisioner

from cobox.core import ownership, port_reservations
from cobox.hangar.provision import ProvisionError


def request(ledger, config, instance):
    return next(row for row in port_reservations._requests(ledger) if row["instance"] == instance)


def test_failed_empty_start_releases_but_surviving_start_keeps(
    provisioner, ledger, app_repo, app_revision, monkeypatch
):
    original = ledger.create_cobox_deployment
    monkeypatch.setattr(
        ledger,
        "create_cobox_deployment",
        lambda *a, **k: (_ for _ in ()).throw(ValueError("before publication")),
    )
    with pytest.raises(ProvisionError, match="before publication"):
        provisioner.deploy(
            instance="empty", revision=app_revision, owner="owner", checkout=app_repo, ttl="10m"
        )
    with ledger.database.transaction() as connection:
        ended = connection.execute("SELECT * FROM port_request WHERE instance='empty'").fetchone()
    assert ended["release_requested"] == ended["released"] == 1
    assert port_reservations.inspect(ledger.database, ended["id"])["state"] == "released"
    monkeypatch.setattr(ledger, "create_cobox_deployment", original)
    monkeypatch.setattr(
        provisioner,
        "_wait_ready",
        lambda *a: (_ for _ in ()).throw(ValueError("after publication")),
    )
    with pytest.raises(ProvisionError, match="after publication"):
        provisioner.deploy(
            instance="survivor", revision=app_revision, owner="owner", checkout=app_repo, ttl="10m"
        )
    assert ledger.get_deployment("survivor").state == "degraded"
    kept = request(ledger, provisioner.config, "survivor")
    assert not kept["release_requested"]
    assert port_reservations.inspect(ledger.database, kept["id"])["state"] == "reserved"


def test_cleanup_unstarted_releases(provisioner, ledger, app_repo):
    ledger.record_provision_checkout(
        "empty",
        "prepare-unit",
        app_repo,
        fork_created=False,
        owner="owner",
        revision="rev",
        app="fakeapp",
        fork_tool=None,
    )
    ownership.write_fork(provisioner.config, ledger.get_deployment("empty"))
    ledger.reserve_provision_ports("empty", {"web": 45517})
    held = port_reservations.require(ledger, provisioner.config, "empty", {"web": 45517})
    provisioner.cleanup_unstarted("empty", "prepare-unit")
    assert port_reservations.inspect(ledger.database, held["id"])["state"] == "released"


@pytest.mark.parametrize("end", ["destroy", "reconciled_gone", "forget"])
def test_end_writers_record_release(provisioner, ledger, config, end):
    if end == "forget":
        ledger.register_deployment(
            "sample", str(config.state_dir / "absent"), "owner", supervisor_port=45518
        )
        held = port_reservations.require(ledger, config, "sample", {"tilt": 45518})
        ledger.forget_deployment("sample", namespace_live=False)
    else:
        create_managed_deployment(
            ledger,
            "sample",
            str(config.state_dir / "sample"),
            "owner",
            revision="rev",
            unit_name=None,
        )
        ledger.set_deployment_state("sample", "ready")
        held = port_reservations.require(ledger, config, "sample")
        if end == "destroy":
            provisioner.destroy("sample")
        else:
            assert ledger.mark_missing_gone(set()) == ["sample"]
    port_reservations.release_finished(ledger, config, "sample")
    assert port_reservations.inspect(ledger.database, held["id"])["state"] == "released"


def test_destroy_never_contacts_reservation_authority(
    provisioner, ledger, app_repo, app_revision, monkeypatch
):
    provisioner.deploy(
        instance="sample", revision=app_revision, owner="owner", checkout=app_repo, ttl="10m"
    )

    def unavailable(*args, **kwargs):
        raise ValueError("box is down")

    ledger.note_adapter_unknown("sample", "retry describe", source="describe")
    monkeypatch.setattr(port_reservations, "require", unavailable)
    provisioner.destroy("sample")
    assert ledger.get_deployment("sample").state == "gone"


def test_extension_requires_authority_before_returning(config, ledger, monkeypatch):
    from cobox.hangar.app.runtime import check_port_extension

    def refuse(*args, **kwargs):
        raise ValueError("held by another daemon; next: cobox gc --dry-run")

    monkeypatch.setattr(port_reservations, "require", refuse)
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    with pytest.raises(ValueError, match="held by another daemon"):
        check_port_extension(
            {"web": 45530},
            {"web": 45530, "extra": 45531},
            [],
            "sample",
            ledger=ledger,
            config=config,
        )
