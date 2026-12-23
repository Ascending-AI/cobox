import json
from dataclasses import replace

import pytest
from app_support import seed_fixture

from cobox.fixtures.identity import IdentityResolver
from cobox.fixtures.manager import FixtureRegistry
from cobox.hangar.reuse import ReuseBlocked, decide_reuse


def decide(config, ledger, app_repo, app_revision, **options):
    return decide_reuse(
        registry=FixtureRegistry(ledger.database),
        resolver=IdentityResolver(config.state_dir),
        ledger=ledger,
        config=replace(config, repository=app_repo),
        source=app_repo,
        revision=app_revision,
        recipe="corpus",
        **options,
    )


def test_named_pinned_deployment_can_still_share_matching_revision(
    config, ledger, managed, app_repo, app_revision
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(
        fixture_id=fixture.id,
        revision=app_revision,
        target_identity=fixture.identity,
        target_migrations_tree=fixture.migrations_tree,
    )
    ledger.set_deployment_pin(row.instance, True, "owner")
    decision = decide(config, ledger, app_repo, app_revision, instance=row.instance)
    assert decision["action"] == "share" and decision["blockers"] == []
    assert ledger.get_deployment(row.instance).pinned


def test_newest_fixture_is_never_replaced(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    old = seed_fixture(config, ledger, app_revision, fixture_id="corpus-old")
    new = seed_fixture(config, ledger, app_revision, fixture_id="corpus-new")
    adapter_overrides(
        **{
            "fixture check": {
                "json": {
                    "schema": 1,
                    "fixtures": [
                        {
                            "artifacts": new.artifacts_dir,
                            "compatible": False,
                            "blockers": [
                                {
                                    "code": "migration_not_forward",
                                    "reason": "changed",
                                    "evidence": {},
                                }
                            ],
                            "qdrant_index_additions": [],
                        }
                    ],
                }
            }
        }
    )
    with pytest.raises(ReuseBlocked) as error:
        decide(config, ledger, app_repo, app_revision)
    assert error.value.result["fixture"]["id"] == new.id
    assert old.id != new.id


def test_unknown_fixture_check_blocks_every_rung(
    config, ledger, app_repo, app_revision, managed, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    managed(fixture_id=fixture.id, target_identity="fake:abc", target_migrations_tree="MISSING")
    adapter_overrides(**{"fixture check": {"exit_code": 7}})
    with pytest.raises(ReuseBlocked) as error:
        decide(config, ledger, app_repo, app_revision)
    assert error.value.result["blockers"][0]["code"] == "fixture_check_unavailable"
    assert "repro=" in error.value.result["blockers"][0]["reason"]
    assert not ledger.list_leases()


def test_unanswered_fixture_check_repro_recreates_the_inspection_checkout(
    config, ledger, app_repo, app_revision, managed, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    managed(fixture_id=fixture.id, target_identity="fake:abc", target_migrations_tree="MISSING")
    adapter_overrides(**{"fixture check": {"json": {"schema": 1, "fixtures": []}}})
    with pytest.raises(ReuseBlocked) as error:
        decide(config, ledger, app_repo, app_revision)
    blocker = error.value.result["blockers"][0]
    assert blocker["code"] == "fixture_check_unavailable"
    assert blocker["reason"] == "fixture check did not answer the requested artifact directory"
    repro = blocker["evidence"]["repro"]
    assert "worktree add --quiet --detach" in repro
    assert str(config.state_dir / "insp") not in repro


def test_ensure_never_builds_and_dry_run_writes_nothing(config, ledger, app_repo, app_revision):
    fixture = seed_fixture(config, ledger, app_revision)
    before = ledger.list_events()
    result = decide(
        config, ledger, app_repo, app_revision, select_deployment=False, emit_events=False
    )
    assert result["fixture"]["id"] == fixture.id
    assert result["fixture_drift"]["summary"].startswith("Reusing fixture")
    assert ledger.list_jobs() == []
    assert ledger.list_leases() == []
    assert ledger.list_events() == before


@pytest.mark.parametrize("default", [False, None, True])
def test_sharing_requires_positive_default_configuration(
    config, ledger, app_repo, app_revision, managed, adapter_overrides, default
):
    fixture = seed_fixture(config, ledger, app_revision)
    current = managed(
        fixture_id=fixture.id, target_identity="fake:abc", target_migrations_tree="MISSING"
    )
    ledger.record_fixture_verification(current.instance, "ok", "test")
    adapter_overrides(
        ready={
            "json": {
                "schema": 1,
                "state": "ready",
                "revision": app_revision,
                "configuration_default": default,
            }
        }
    )
    result = decide(config, ledger, app_repo, app_revision, allow_retarget=False)
    assert result["action"] == ("share" if default else "attach")


def test_missing_source_spec_is_evidence_missing(config, ledger, app_repo, app_revision):
    fixture = seed_fixture(config, ledger, app_revision)
    (__import__("pathlib").Path(fixture.artifacts_dir) / "qdrant.json").write_text(
        json.dumps({"version": 1, "collections": [{"alias_suffix": "docs__one"}]})
    )
    with pytest.raises(ReuseBlocked) as error:
        decide(config, ledger, app_repo, app_revision)
    assert error.value.result["blockers"][0]["code"] == "evidence_missing"
    assert FixtureRegistry(ledger.database).get(fixture.id).state == "ready"


def test_planning_logs_only_plausible_retarget_candidates(
    config, ledger, app_repo, app_revision, managed
):
    fixture = seed_fixture(config, ledger, app_revision)
    other = seed_fixture(config, ledger, app_revision, fixture_id="other-fixture")
    eligible = managed(instance="eligible", fixture_id=fixture.id)
    gone = managed(instance="gone", fixture_id=fixture.id)
    ledger.set_deployment_state(gone.instance, "gone")
    adopted = managed(instance="adopted", fixture_id=fixture.id)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET kind='adopted' WHERE instance=?", (adopted.instance,)
        )
    managed(instance="different", fixture_id=other.id)
    before = max(event.id for event in ledger.list_events())
    result = decide(config, ledger, app_repo, app_revision, fixture_id=fixture.id)
    assert result["fixture"]["id"] == fixture.id
    events = [
        event
        for event in ledger.list_events()
        if event.id > before and event.kind == "deployment.retarget_decision"
    ]
    assert [event.subject for event in events] == [eligible.instance]


def test_shared_deployment_does_not_emit_retarget_skip(
    config, ledger, app_repo, app_revision, managed
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(
        fixture_id=fixture.id, target_identity="fake:abc", target_migrations_tree="MISSING"
    )
    ledger.record_fixture_verification(row.instance, "ok", "test")
    result = decide(config, ledger, app_repo, app_revision)
    assert result["action"] == "share"
    assert not [
        event for event in ledger.list_events() if event.kind == "deployment.retarget_decision"
    ]


@pytest.mark.parametrize("with_fixture", [False, True])
@pytest.mark.parametrize("named", [False, True])
def test_same_revision_nondefault_only_retargets_when_named(
    config,
    ledger,
    app_repo,
    app_revision,
    managed,
    adapter_overrides,
    monkeypatch,
    with_fixture,
    named,
):
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner

    fixture = seed_fixture(config, ledger, app_revision) if with_fixture else None
    row = managed(
        fixture_id=fixture.id if fixture else None,
        target_identity="fake:abc",
        target_migrations_tree="MISSING",
    )
    adapter_overrides(
        ready={
            "json": {
                "schema": 1,
                "state": "ready",
                "revision": app_revision,
                "configuration_default": False,
            }
        }
    )
    if with_fixture:
        result = decide(
            config, ledger, app_repo, app_revision, instance=row.instance if named else None
        )
        assert result["action"] == ("retarget" if named else "attach")
    else:
        monkeypatch.setattr(
            "cobox.hangar.retarget.schedule_retarget",
            lambda *a, **kw: {"action": "retarget", "named": kw["named"]},
        )
        result = Provisioner(config, ledger, Discovery(config)).choose_deployment(
            fixture_id=None,
            revision=app_revision,
            source=app_repo,
            owner="owner",
            ttl="1h",
            instance=row.instance if named else None,
        )
        assert result == ({"action": "retarget", "named": True} if named else None)
    events = [
        json.loads(e.message)
        for e in ledger.list_events()
        if e.kind == "deployment.retarget_decision"
    ]
    if named:
        assert events[0]["outcome"] == "allowed"
    else:
        assert len(events) == 1
        assert events[0]["outcome"] == "skipped" and events[0]["code"] == "same_revision"
        assert events[0]["reason"] == "already at the target revision; only sharing can reuse it"


@pytest.mark.parametrize("allow_retarget", [False, True])
def test_named_missing_no_fixture_falls_through_to_fresh_deploy(
    config, ledger, managed, app_repo, app_revision, monkeypatch, allow_retarget
):
    from unittest.mock import Mock

    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner

    managed()
    ready = Mock(side_effect=AssertionError("named request inspected another deployment"))
    schedule = Mock(side_effect=AssertionError("named request retargeted another deployment"))
    monkeypatch.setattr("cobox.hangar.app.Adapter.ready", ready)
    monkeypatch.setattr("cobox.hangar.retarget.schedule_retarget", schedule)
    result = Provisioner(config, ledger, Discovery(config)).choose_deployment(
        fixture_id=None,
        revision=app_revision,
        source=app_repo,
        owner="owner",
        ttl="1h",
        instance="missing",
        allow_retarget=allow_retarget,
    )
    assert result is None
    ready.assert_not_called()
    schedule.assert_not_called()
    assert not ledger.list_jobs() and not ledger.list_leases()
