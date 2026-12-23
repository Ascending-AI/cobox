"""Runtime config edits govern readers and lifecycle decisions without a restart."""

from dataclasses import replace

import pytest
from fastapi.testclient import TestClient
from test_provision import provisioner as provisioner

from cobox.core.config import CachedConfigProvider
from cobox.core.ledger import LedgerError
from cobox.core.models import utc_now
from cobox.daemon import create_app
from cobox.hangar import lifecycle
from cobox.hangar.hooks import DeploymentHooks
from cobox.hangar.pause import pause_deployment
from cobox.hangar.resume import resume_deployment


def test_create_app_preserves_existing_ledger_provider(config, ledger):
    def provider():
        return replace(config, protected=("sample",))

    ledger.config_provider = provider
    create_app(config, ledger, start_reconciler=False)
    assert ledger.config_provider is provider
    assert ledger.protected == ("sample",)


@pytest.mark.parametrize(
    "malformed",
    [
        "protected = []\n[slots",
        'protected = ["extra"]\n[slots',
        'protected = ["extra",',
    ],
)
def test_malformed_config_preserves_reads_and_protection(
    config, ledger, managed, provisioner, monkeypatch, tmp_path, caplog, malformed
):
    row = managed()
    managed("extra")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET created_at='2000-01-01T00:00:00Z', "
            "ready_at=NULL, last_used_at=NULL"
        )
    assert len(ledger.gc_candidates("1s", namespace_names=set(), pr_state=lambda _: {})) == 2
    path = tmp_path / "config.toml"
    valid = f'repository = "{config.repository}"\n'
    path.write_text(f'protected = ["{row.instance}"]\n' + valid)
    provider = CachedConfigProvider(config, path=path)
    app = create_app(config, ledger, config_provider=provider, start_reconciler=False)
    monkeypatch.setattr(lifecycle, "launch", lambda *_: pytest.fail("protected launch"))
    with TestClient(app) as client:
        assert client.get(f"/api/deployments/{row.instance}").json()["protected"] is True
        path.write_text(malformed)
        assert client.get(f"/api/deployments/{row.instance}").json()["protected"] is True
        assert client.get("/api/deployments").status_code == 200
        assert ledger.get_deployment(row.instance).protected
        protected = {row.instance} | ({"extra"} if '"extra"' in malformed else set())
        assert {r["instance"] for r in ledger.list_deployments() if r["protected"]} == protected
        candidates = ledger.gc_candidates("1s", namespace_names=set(), pr_state=lambda _: {})
        assert not (protected & {r.instance for r, _ in candidates})
        plan = client.get("/api/gc/plan")
        assert plan.status_code == 200
        assert not (protected & {r["instance"] for r in plan.json()["candidates"]})
        for instance in protected:
            assert client.post(f"/api/deployments/{instance}/pause").status_code == 409
            assert client.delete(f"/api/deployments/{instance}?force=true").status_code == 409
            for action in (
                lambda instance=instance: pause_deployment(config, ledger, instance),
                lambda instance=instance: provisioner.destroy(instance),
            ):
                with pytest.raises(RuntimeError, match="protected"):
                    action()
        lease = ledger.create_lease(row.instance, "reader", "1h")
        ledger.release_lease(lease.id)
        assert len([r for r in caplog.records if "Cannot reload config" in r.message]) == 1
        path.write_text(valid)
        assert not ledger.get_deployment(row.instance).protected
        assert not ledger.get_deployment("extra").protected


def test_config_edits_reach_readers_and_destructive_checks(
    config, ledger, managed, provisioner, monkeypatch
):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET created_at='2000-01-01T00:00:00Z', "
            "ready_at=NULL, last_used_at=NULL"
        )
    current = config

    def provider():
        return current

    app = create_app(config, ledger, config_provider=provider, start_reconciler=False)
    monkeypatch.setattr(lifecycle, "launch", lambda *_: pytest.fail("protected launch"))
    with TestClient(app) as client:
        for protected in (False, True, False):
            current = replace(config, protected=(row.instance,) if protected else ())
            assert client.get(f"/api/deployments/{row.instance}").json()["protected"] is protected
            assert client.get("/api/deployments").json()[0]["protected"] is protected
            candidates = ledger.gc_candidates("1s", namespace_names=set(), pr_state=lambda _: {})
            assert bool(candidates) is not protected
            assert (
                bool(
                    DeploymentHooks(ledger).reclaim_candidates(
                        replace(config, gc_grace="1s"), include_paused=True
                    )
                )
                is not protected
            )
            if not protected:
                continue
            for action in ("pause", "resume"):
                assert client.post(f"/api/deployments/{row.instance}/{action}").status_code == 409
            assert client.delete(f"/api/deployments/{row.instance}?force=true").status_code == 409
            for action in (
                lambda: pause_deployment(config, ledger, row.instance),
                lambda: resume_deployment(config, ledger, row.instance),
                lambda: provisioner.destroy(row.instance),
            ):
                with pytest.raises(RuntimeError, match="protected"):
                    action()
            lease = ledger.create_lease(row.instance, "reader", "1h")
            ledger.release_lease(lease.id)
            with ledger.database.transaction() as connection:
                connection.execute("UPDATE deployment SET last_used_at=NULL")
    assert ledger.get_deployment(row.instance).state == "ready"
    assert ledger.idle_deployments(now=utc_now())
    for action in ("pause", "resume"):
        events = [e for e in ledger.list_events() if e.kind == f"deployment.{action}_refused"]
        assert len(events) == 2
        assert all("protected" in e.message for e in events)


def test_retarget_claim_rechecks_protection_after_selection(config, ledger, managed):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET tilt_attached=1, fork_created=1")
    selected = ledger.get_deployment(row.instance)
    current = replace(config, protected=(row.instance,))
    ledger.config_provider = lambda: current
    protected_selection = ledger.get_deployment(row.instance)
    with pytest.raises(LedgerError, match="unprotected"):
        ledger.begin_retarget(selected, "retarget-unit", "owner", "1h")
    assert ledger.get_deployment(row.instance).state == "ready"
    assert not ledger.list_leases()
    current = config
    ledger.begin_retarget(protected_selection, "retarget-unit", "owner", "1h")
    assert ledger.get_deployment(row.instance).state == "stopping"
