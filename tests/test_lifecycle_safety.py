"""Lifecycle and compatibility safety through the fake application."""

import json
import socket
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import pytest
from app_support import seed_fixture

from cobox.fixtures.identity import IngestionIdentity
from cobox.fixtures.qdrant import QdrantUnavailableError
from cobox.hangar.app import AppContractError
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner


def provisioner(config, ledger):
    return Provisioner(config, ledger, Discovery(config))


@pytest.mark.parametrize("keep_data", [False, True])
@pytest.mark.parametrize("unknown", [False, True])
def test_destroy_orders_supervisor_detach_stop_and_retains_failed_rows(
    config,
    ledger,
    managed,
    app_repo,
    app_revision,
    monkeypatch,
    adapter_overrides,
    keep_data,
    unknown,
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id)
    declaration = {"alias_prefix": "recorded_", "collections": []}
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET qdrant=?", (json.dumps(declaration),))
    lease = ledger.create_lease(row.instance, "owner", "1h")
    instance = provisioner(config, ledger)
    calls = []

    @contextmanager
    def client(*args, **kwargs):
        yield object()

    monkeypatch.setattr("cobox.fixtures.qdrant.shared_client", client)
    monkeypatch.setattr("cobox.core.units.stop", lambda *args, **_ownership: calls.append("unit"))

    def detach(client, fixture_id, instance, artifacts, *, qdrant, **context):
        assert qdrant == declaration and fixture_id == fixture.id
        assert artifacts == Path(fixture.artifacts_dir)
        calls.append("detach")

    monkeypatch.setattr("cobox.fixtures.qdrant.detach", detach)
    original = in_checkout(app_repo).stop

    def stop(self, *args, **kwargs):
        calls.append("stop")
        return original(*args, **kwargs)

    monkeypatch.setattr("cobox.hangar.app.Adapter.stop", stop)
    monkeypatch.setattr(instance, "_remove_fork", lambda *args: calls.append("fork"))
    if unknown:
        adapter_overrides(stop={"exit_code": 7})
        with pytest.raises(RuntimeError, match="adapter exited"):
            instance.destroy(row.instance, keep_data=keep_data)
        current = ledger.get_deployment(row.instance)
        assert current.state == "degraded" and current.notes.startswith("destroy failed")
        assert ledger.get_lease(lease.id).released_at is None and app_repo.exists()
        # A known ready answer cannot erase the failed teardown, even if discover is empty.
        instance.discovery.discover_deployments = lambda: []
        instance.discovery.reconcile(ledger)
        assert ledger.get_deployment(row.instance).notes == current.notes
    else:
        assert instance.destroy(row.instance, keep_data=keep_data)["state"] == "gone"
    assert calls == [
        "unit",
        *([] if keep_data else ["detach"]),
        "stop",
        *([] if unknown else ["fork"]),
    ]


@pytest.mark.parametrize("error", ["yaml", "io", "describe"])
def test_manifest_errors_do_not_turn_managed_rows_legacy(
    config, ledger, managed, app_repo, adapter_overrides, monkeypatch, error
):
    row = managed()
    if error == "yaml":
        (app_repo / "cobox.yaml").write_text("schema: [invalid")
    elif error == "io":

        def unreadable(*args):
            raise AppContractError("cannot read manifest: temporary I/O failure")

        monkeypatch.setattr("cobox.hangar.discovery.read_manifest", unreadable)
    else:
        ledger.mark_legacy(row.instance)
        adapter_overrides(describe={"exit_code": 7})
    prior = ledger.get_deployment(row.instance).legacy
    Discovery.classify_legacy(ledger)
    current = ledger.get_deployment(row.instance)
    assert current.legacy == prior and current.adapter_unknown
    assert current.databases == row.databases


@pytest.mark.parametrize("state", ["ready", "paused"])
def test_supported_manifest_promotes_legacy_and_keeps_pause_resumable(
    config, ledger, managed, monkeypatch, state
):
    from cobox.hangar.resume import resume_deployment

    row = managed()
    if state == "paused":
        ledger.begin_pause(row.instance)
        ledger.record_pause_resources(row.instance, [], [])
        ledger.complete_pause(row.instance)
    ledger.mark_legacy(row.instance)
    ledger.note_adapter_unknown(row.instance, "old manifest error", source="manifest")
    Discovery.classify_legacy(ledger)
    current = ledger.get_deployment(row.instance)
    assert not current.legacy and not current.adapter_unknown and current.state == state
    if state == "paused":
        assert resume_deployment(config, ledger, row.instance)["deployment"]["state"] == "ready"
    worker = provisioner(config, ledger)
    monkeypatch.setattr("cobox.core.units.stop", lambda *args, **_ownership: None)
    monkeypatch.setattr(worker, "_remove_fork", lambda *args: None)
    assert worker.destroy(row.instance)["state"] == "gone"


@pytest.mark.parametrize("state", ["stopping", "gone"])
def test_classification_skips_checkout_mutation_windows(ledger, managed, app_repo, state):
    row = managed()
    ledger.set_deployment_state(row.instance, state)
    (app_repo / "cobox.yaml").unlink()
    Discovery.classify_legacy(ledger)
    assert not ledger.get_deployment(row.instance).legacy


def test_reconcile_marks_vanished_cobox_gone_releases_leases_and_revives(
    config, ledger, managed, app_repo, adapter_overrides
):
    row = managed()
    lease = ledger.create_lease(row.instance, "owner", "1h")
    discovery = Discovery(replace(config, repository=app_repo))
    import os

    namespace = Path(os.environ["TEST_NAMESPACES"]) / row.namespace
    stamp = namespace.read_text()
    namespace.unlink()
    assert discovery.reconcile(ledger)["gone"] == [row.instance]
    assert ledger.get_deployment(row.instance).state == "gone"
    assert ledger.get_lease(lease.id).released_at is not None
    namespace.write_text(stamp)
    adapter_overrides(
        discover={
            "json": {
                "schema": 1,
                "stacks": [{"instance": row.instance, "checkout": str(app_repo), "pid": 123}],
            }
        }
    )
    assert discovery.reconcile(ledger)["discovered"] == [row.instance]
    assert ledger.get_deployment(row.instance).state == "ready"


def test_unknown_discovery_preserves_existing_rows(
    config, ledger, managed, app_repo, adapter_overrides
):
    row = managed()
    adapter_overrides(discover={"exit_code": 7})
    assert Discovery(replace(config, repository=app_repo)).reconcile(ledger)["gone"] == []
    assert ledger.get_deployment(row.instance).state == "ready"


@pytest.mark.parametrize("verification", ["ok", "failed"])
def test_unknown_identity_forces_verify_without_reading_or_writing_receipts(
    config, ledger, managed, app_repo, app_revision, adapter_overrides, monkeypatch, verification
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id)
    worker = provisioner(config, ledger)
    log = config.state_dir / "verify-calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    monkeypatch.setattr(worker.receipt_store, "get", lambda *a: pytest.fail("read unknown receipt"))
    monkeypatch.setattr(
        worker.receipt_store, "put", lambda *a: pytest.fail("wrote unknown receipt")
    )
    adapter_overrides(
        **{
            "fixture verify": {
                "json": {
                    "schema": 1,
                    "ok": verification == "ok",
                    "reason": "verification answer",
                    "details": {},
                }
            }
        }
    )
    identity = IngestionIdentity(app_revision, "unknown:adapter failed", "MISSING")
    if verification == "failed":
        with pytest.raises(RuntimeError, match="verification answer"):
            worker._verify_attached_fixture(fixture.id, app_repo, row.instance, identity)
    else:
        assert worker._verify_attached_fixture(fixture.id, app_repo, row.instance, identity) is None
    assert any(
        json.loads(line)["command"] == "fixture verify" for line in log.read_text().splitlines()
    )
    assert (
        ledger.fixture_receipt_state(fixture.id, "MISSING", identity.identity, "ready")
        == "unverified"
    )


def test_null_qdrant_url_is_unavailable_and_does_not_fail_attachment(
    config, ledger, managed, app_revision, adapter_overrides
):
    from cobox.fixtures.qdrant import client_for_instance

    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id)
    adapter_overrides(ready={"json": {"schema": 1, "state": "ready", "qdrant_url": None}})
    with (
        pytest.raises(QdrantUnavailableError, match="qdrant_url"),
        client_for_instance(row.instance, config=config, checkout=row.checkout_path),
    ):
        pytest.fail("unknown placement client")
    assert ledger.get_deployment(row.instance).fixture_verification == "ok"


def test_description_keeps_compatibility_port_when_omitted(config, ledger, managed, app_repo):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET tilt_port=10401")
    description = in_checkout(app_repo).describe(row.instance)
    ledger.record_app_description(row.instance, description)
    assert ledger.get_deployment(row.instance).supervisor_port == 10401
    assert (
        ledger.get_deployment(row.instance).as_dict()["product_db"]
        == description.databases["product"]
    )
    assert ledger.get_deployment(row.instance).databases == description.databases


def test_concurrent_port_recording_allows_only_one_deployment(
    config, ledger, app_repo, app_revision
):
    description = in_checkout(app_repo).describe("one")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    description = replace(description, ports={"web": port})
    barrier = Barrier(2)

    def create(name):
        barrier.wait()
        try:
            ledger.create_cobox_deployment(
                name,
                str(app_repo),
                "owner",
                revision=app_revision,
                unit_name="test-unit",
                description=description,
                app="fakeapp",
            )
            return "created"
        except ValueError as error:
            assert "collide" in str(error)
            return "refused"

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(create, ["one", "two"])) == ["created", "refused"]
    assert len(ledger.list_deployments()) == 1


def test_drift_report_uses_fake_adapter_paths_and_summary(config, ledger, history):
    from cobox.hangar.reuse import drift_report

    source, old, new, _ = history
    fixture = seed_fixture(config, ledger, old)
    report = drift_report(fixture, new, source, state_dir=config.state_dir)
    assert report["target_revision"] == new and report["fixture_revision"] == old
    assert report["ingestion_commits_total"] == 1
    assert "1 ingestion-path commit" in report["summary"]


def test_missing_supervisor_does_not_mark_a_live_recorded_namespace_gone(
    config, ledger, managed, app_repo, monkeypatch
):
    row = managed()
    lease = ledger.create_lease(row.instance, "owner", "1h")
    discovery = Discovery(replace(config, repository=app_repo))
    monkeypatch.setattr(
        "cobox.core.runtimes.namespace_exists",
        lambda _config, namespace: namespace == row.namespace,
    )
    assert discovery.reconcile(ledger)["gone"] == []
    assert ledger.get_deployment(row.instance).state == "ready"
    assert ledger.get_lease(lease.id).released_at is None


def test_fixture_detach_failure_has_destroy_retry(
    config, ledger, managed, app_revision, monkeypatch
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET qdrant=?", (json.dumps({"alias_prefix": "recorded_"}),)
        )

    @contextmanager
    def unavailable(*args, **kwargs):
        raise QdrantUnavailableError("Qdrant /aliases: HTTP 503")
        yield

    monkeypatch.setattr("cobox.fixtures.qdrant.shared_client", unavailable)
    monkeypatch.setattr("cobox.core.units.stop", lambda *args, **kwargs: None)
    with pytest.raises(
        RuntimeError,
        match=(
            "cleanup incomplete: fixture detach failed: Qdrant /aliases: HTTP 503; "
            "next: cobox destroy"
        ),
    ):
        provisioner(config, ledger).destroy(row.instance)
    row = ledger.get_deployment(row.instance)
    assert row.state == "degraded" and ledger.cleanup_backoff(row)
