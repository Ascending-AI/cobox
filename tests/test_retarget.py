import json
from dataclasses import replace
from unittest.mock import Mock

import pytest
from app_support import git
from test_adapter_flows import retarget_case as retarget_case

from cobox.hangar.app import AppContractError
from cobox.hangar.hooks import DeploymentHooks
from cobox.hangar.retarget import candidate_check, retarget_deployment


@pytest.mark.parametrize(
    "gate", ["protected", "pinned", "legacy", "active", "dirty", "mode", "fixture", "ownership"]
)
def test_cobox_gates_run_before_adapter(
    config, ledger, managed, app_repo, app_revision, monkeypatch, gate
):
    current = managed()
    if gate == "protected":
        current = replace(current, protected=True)
    elif gate == "pinned":
        current = replace(current, pinned=True)
    elif gate == "legacy":
        current = replace(current, app_contract=None)
    elif gate == "active":
        ledger.create_lease(current.instance, "owner", "1h")
    elif gate == "dirty":
        (app_repo / "dirty").write_text("dirty")
    elif gate == "ownership":
        monkeypatch.setattr(
            "cobox.hangar.retarget.ownership.preflight", Mock(side_effect=RuntimeError("not ours"))
        )
    adapter = Mock()
    answer = candidate_check(
        config,
        ledger,
        current,
        app_revision,
        app_repo,
        fixture_id="different" if gate == "fixture" else None,
        build_mode="release" if gate == "mode" else "fastbuild",
        adapter=adapter,
    )
    assert answer is None
    assert not adapter.retarget_check.called
    event = ledger.list_events()[0]
    assert event.kind == "deployment.retarget_decision"
    evidence = json.loads(event.message)
    assert evidence["reason"]
    assert evidence["outcome"] == "skipped"
    assert evidence["code"] == {"mode": "build_mode", "dirty": "checkout_or_migrations"}.get(
        gate, gate
    )


def test_unknown_retarget_check_skips_candidate_and_logs(
    config, ledger, managed, app_repo, app_revision, adapter_overrides
):
    current = managed()
    adapter_overrides(**{"retarget check": {"exit_code": 7}})
    assert (
        candidate_check(
            config, ledger, current, app_revision, app_repo, build_mode=current.build_mode
        )
        is None
    )
    assert "adapter exited" in ledger.list_events()[0].message
    assert git(app_repo, "rev-parse", "HEAD") == app_revision


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("schema", [None, 2])
def test_retarget_target_refused_before_claim(
    config, ledger, managed, app_repo, monkeypatch, dry_run, schema
):
    current = managed()
    if schema is None:
        (app_repo / "cobox.yaml").unlink()
    else:
        (app_repo / "cobox.yaml").write_text("schema: 2")
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Unsupported")
    with pytest.raises(AppContractError):
        retarget_deployment(
            config,
            ledger,
            current.instance,
            "HEAD",
            source=app_repo,
            owner="owner",
            dry_run=dry_run,
        )
    assert ledger.get_deployment(current.instance).state == "ready"
    assert ledger.list_leases() == []
    assert ledger.list_jobs() == []


def test_retarget_check_receives_recorded_resource_names(
    config, ledger, managed, app_repo, app_revision, tmp_path, monkeypatch
):
    current = managed()
    log = tmp_path / "calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    assert candidate_check(
        config, ledger, current, app_revision, app_repo, build_mode=current.build_mode
    )
    call = next(
        json.loads(line)
        for line in log.read_text().splitlines()
        if json.loads(line)["command"] == "retarget check"
    )
    assert call["checkout"] != current.checkout_path
    assert call["argv"][call["argv"].index("--namespace") + 1] == current.namespace
    for role, name in current.databases.items():
        assert f"{role}={name}" in call["argv"]
    assert call["argv"][call["argv"].index("--wait") + 1] == "0"


def test_crash_between_claim_and_job_rolls_back_both(
    config, ledger, managed, app_repo, app_revision, monkeypatch
):
    from cobox.core import restart_test_hook
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.retarget import schedule_retarget
    from cobox.tower.jobs import JobManager, submit_job

    class Crash(BaseException):
        pass

    row = managed()
    from cobox.core.supervisor import observe

    observe(ledger, row)
    before = ledger.get_deployment(row.instance).as_dict()
    worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit_job)

    def crash(point):
        assert point == "retarget_claim_before_job"
        raise Crash

    monkeypatch.setattr(restart_test_hook, "pause_point", crash)
    with pytest.raises(Crash):
        schedule_retarget(
            worker, row.instance, revision=app_revision, source=app_repo, owner="owner", wait=False
        )
    JobManager(ledger, config, hooks=DeploymentHooks(ledger)).recover_running_jobs()
    after = ledger.get_deployment(row.instance).as_dict()
    before["supervisor_checked_at"] = after["supervisor_checked_at"]
    assert after == before
    assert not ledger.list_jobs() and not ledger.list_leases()


@pytest.mark.parametrize("startup", [False, True])
@pytest.mark.parametrize("old_event_shape", [False, True])
def test_orphan_retarget_claim_restored_on_startup_and_reconcile(
    config, ledger, managed, startup, old_event_shape
):
    from cobox.hangar.retarget import reconcile_retarget_claims
    from cobox.tower.jobs import JobManager

    previous = managed()
    lease = ledger.begin_retarget(previous, "cobox-retarget-orphan", "owner", "1h")
    if old_event_shape:
        with ledger.database.transaction() as connection:
            event = connection.execute(
                "SELECT id, message FROM event WHERE kind='deployment.retarget_claim'"
            ).fetchone()
            evidence = json.loads(event["message"])
            for key in (
                "unit",
                "lease_id",
                "previous_state",
                "previous_notes",
                "previous_unit",
                "previous_revision",
            ):
                evidence.pop(key, None)
            connection.execute(
                "UPDATE event SET message=? WHERE id=?", (json.dumps(evidence), event["id"])
            )
    if startup:
        JobManager(ledger, config, hooks=DeploymentHooks(ledger)).recover_running_jobs()
    else:
        reconcile_retarget_claims(config, ledger)
    current = ledger.get_deployment(previous.instance)
    assert (current.state, current.notes, current.deploy_unit_name) == (
        previous.state,
        previous.notes,
        previous.deploy_unit_name,
    )
    assert ledger.get_lease(lease.id).released_at is not None
    assert any(event.kind == "deployment.retarget_recovered" for event in ledger.list_events())


@pytest.mark.parametrize("terminal", ["failed", "cancelled"])
@pytest.mark.parametrize("safe_path", [False, True])
def test_cleanup_terminal_retarget_job_restores_unused_claim_and_releases_lease(
    config, ledger, managed, app_repo, app_revision, terminal, safe_path
):
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.retarget import cleanup_terminal_job

    row = managed()
    unit = "cobox-retarget-terminal"
    lease = ledger.begin_retarget(row, unit, "owner", "1h")
    payload = {
        "instance": row.instance,
        "unit": unit,
        "lease_id": lease.id,
        "previous_revision": row.revision,
        "previous_state": row.state,
        "previous_notes": row.notes,
        "previous_unit": row.deploy_unit_name,
    }
    job = ledger.create_job(
        "retarget-job",
        "build",
        "owner",
        [
            "python",
            *(["-P"] if safe_path else []),
            "-m",
            "cobox.hangar.retarget",
            json.dumps(payload),
        ],
        cwd=str(app_repo),
        env_keys=[],
        unit_name=unit,
        log_path=None,
        deployment_instance=row.instance,
        detach=False,
    )
    job = ledger.finish_job(job.id, terminal, error="worker never started")
    cleanup_terminal_job(Provisioner(config, ledger, Discovery(config)), job)
    restored = ledger.get_deployment(row.instance)
    assert restored.state == "ready" and restored.deploy_unit_name == row.deploy_unit_name
    assert ledger.get_lease(lease.id).released_at is not None


@pytest.mark.parametrize("error", [KeyError("unexpected missing family"), RuntimeError()])
def test_unexpected_candidate_exception_is_never_logged_allowed(
    config, ledger, managed, app_repo, app_revision, error
):
    row = managed()
    adapter = Mock()
    adapter.retarget_check.side_effect = error
    assert (
        candidate_check(
            config, ledger, row, app_revision, app_repo, build_mode=row.build_mode, adapter=adapter
        )
        is None
    )
    event = json.loads(ledger.list_events()[0].message)
    assert event["outcome"] == "refused" and event["reason"]


@pytest.mark.parametrize("gate", ["payload_indexes", "fixture_collections", "unexpected"])
def test_payload_index_additions_skip_retarget_in_favor_of_attach(
    config, ledger, managed, app_repo, app_revision, monkeypatch, gate
):

    from app_support import seed_fixture

    from cobox.fixtures import qdrant as qdrant_fixtures
    from cobox.hangar.app.results import RetargetCheck

    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id)
    spec = {"vectors": {}, "payload_indexes": {}}
    manifest = {
        "collections": [
            {
                "family": "records",
                "alias_suffix": "records__tenant",
                "spec": spec,
                "config_fingerprint": qdrant_fixtures._digest(
                    qdrant_fixtures._declared_spec(1, 1, spec)
                ),
            }
        ]
    }
    monkeypatch.setattr(qdrant_fixtures, "_manifest", lambda directory, fixture_id: manifest)
    adapter = Mock()
    adapter.retarget_check.return_value = RetargetCheck(
        {},
        True,
        {},
        expected_configuration_fingerprint="opaque",
        qdrant={
            "alias_prefix": "opaque_",
            "collections": [
                {
                    "family": "other" if gate == "fixture_collections" else "records",
                    "spec": {**spec, "payload_indexes": {"added": "keyword"}},
                }
            ],
        },
    )
    if gate == "unexpected":
        monkeypatch.setattr(
            qdrant_fixtures, "added_payload_indexes", Mock(side_effect=KeyError("bad spec"))
        )
    assert (
        candidate_check(
            config,
            ledger,
            row,
            app_revision,
            app_repo,
            fixture_id=fixture.id,
            build_mode=row.build_mode,
            adapter=adapter,
        )
        is None
    )
    event = json.loads(ledger.list_events()[0].message)
    assert event["code"] == ("adapter_check" if gate == "unexpected" else gate)
    assert event["outcome"] == ("refused" if gate == "unexpected" else "skipped")


def test_active_direct_retarget_claim_survives_reconcile_and_run_admitted_finishes(
    config, ledger, managed, app_repo, app_revision, monkeypatch
):
    from cobox.hangar.app.runtime import in_checkout
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.retarget import _direct_retarget_lock, reconcile_retarget_claims, run_admitted

    row = managed()
    ledger.record_app_description(
        row.instance, in_checkout(app_repo, config).describe(row.instance), app="fakeapp"
    )
    row = ledger.get_deployment(row.instance)
    unit = "cobox-retarget-direct"
    lease = ledger.begin_retarget(row, unit, "owner", "1h")
    payload = {
        "instance": row.instance,
        "unit": unit,
        "lease_id": lease.id,
        "revision": app_revision,
        "source": str(app_repo),
        "owner": "owner",
        "previous_revision": row.revision,
        "previous_unit": row.deploy_unit_name,
        "previous_state": row.state,
        "previous_notes": row.notes,
    }
    with _direct_retarget_lock(config, row.instance):
        reconcile_retarget_claims(config, ledger)
        assert ledger.get_deployment(row.instance).state == "stopping"
    worker = Provisioner(config, ledger, Discovery(config))
    monkeypatch.setattr(worker, "_deploy_metadata", lambda *args: (None, None, None))
    from app_support import submit_running

    submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["worker"],
        unit_name=unit,
        deployment_instance=row.instance,
    )
    assert run_admitted(worker, payload) == 0
    current = ledger.get_deployment(row.instance)
    assert current.state == "ready" and current.revision == app_revision
    assert ledger.get_lease(lease.id).released_at is None


# Every failure runs once. Recovery at the same or a new revision is crossed with
# both outcomes the failure leaves (retarget apply unknown, or no unknown source)
# and runs both ways after the interrupted-worker path.
@pytest.mark.parametrize(
    "failure,same_revision",
    [
        ("unknown_apply", True),
        ("raised_apply", False),
        ("revision_mismatch", True),
        ("fingerprint_mismatch", False),
        ("interrupted", False),
        ("interrupted", True),
        ("verification", True),
        ("ledger", False),
    ],
)
def test_retarget_recovers_apply_and_rewrites_fixture(
    config, ledger, retarget_case, adapter_overrides, monkeypatch, failure, same_revision
):
    from pathlib import Path

    from app_support import seed_fixture

    from cobox.fixtures.receipts import ReceiptStore
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.retarget import _recover_interrupted

    row, source, target, log = retarget_case
    fixture = seed_fixture(config, ledger, row.revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?,fixture_state_path=?,fixture_verification='ok',"
            "target_identity='fake:abc',target_migrations_tree='MISSING' WHERE instance=?",
            (fixture.id, str(source.parent / "state.json"), row.instance),
        )
    if failure == "interrupted":
        row = ledger.get_deployment(row.instance)
        lease = ledger.begin_retarget(row, "interrupted", "owner", "1h")
        git(Path(row.checkout_path), "fetch", str(source), target)
        git(Path(row.checkout_path), "checkout", "--detach", target)
        ledger.record_retarget_progress(
            row.instance, "interrupted", {"phase": "applying", "revision": target}
        )
        _recover_interrupted(
            Provisioner(config, ledger, Discovery(config)),
            dict(
                instance=row.instance,
                unit="interrupted",
                lease_id=lease.id,
                previous_revision=row.revision,
                previous_state=row.state,
                previous_notes=row.notes,
                previous_unit=row.deploy_unit_name,
                revision=target,
            ),
            reason="worker interrupted",
        )
        event_kind = "deployment.retarget_recovered"
    else:
        if failure == "raised_apply":
            from cobox.hangar.app import Adapter

            with monkeypatch.context() as patch:
                patch.setattr(
                    Adapter, "retarget_apply", Mock(side_effect=RuntimeError("apply lost"))
                )
                with pytest.raises(RuntimeError, match="failed"):
                    retarget_deployment(
                        config, ledger, row.instance, target, source=source, owner="owner"
                    )
        elif failure == "ledger":
            with monkeypatch.context() as patch:
                patch.setattr(
                    ledger, "record_app_description", Mock(side_effect=RuntimeError("write failed"))
                )
                with pytest.raises(RuntimeError, match="failed"):
                    retarget_deployment(
                        config, ledger, row.instance, target, source=source, owner="owner"
                    )
        else:
            overrides = {
                "unknown_apply": {"retarget apply": {"exit_code": 7}},
                "revision_mismatch": {
                    "retarget apply": {
                        "json": {
                            "schema": 1,
                            "revision": "wrong",
                            "build_identity": "build",
                            "configuration_fingerprint": "default",
                        }
                    }
                },
                "fingerprint_mismatch": {
                    "retarget apply": {
                        "json": {
                            "schema": 1,
                            "revision": target,
                            "build_identity": "build",
                            "configuration_fingerprint": "wrong",
                        }
                    }
                },
                "verification": {
                    "fixture check-attached": {
                        "json": {
                            "schema": 1,
                            "status": "failed",
                            "reason": "count mismatch",
                            "checks": {},
                        }
                    }
                },
            }
            adapter_overrides(**overrides[failure])
            with pytest.raises(RuntimeError, match="failed"):
                retarget_deployment(
                    config, ledger, row.instance, target, source=source, owner="owner"
                )
            adapter_overrides()
        event_kind = "deployment.retarget_failed"
    failed = ledger.get_deployment(row.instance)
    assert failed.state == "degraded" and failed.revision == target
    assert set(failed.adapter_unknown_sources) == (
        set() if failure in {"verification", "ledger"} else {"retarget apply"}
    )
    assert failed.uid == row.uid
    assert failed.target_identity is None and failed.target_migrations_tree is None
    command = f"cobox deploy --instance {row.instance} --rev {target} --fixture {fixture.id} --fork"
    assert command in failed.notes and f"cobox destroy {row.instance}" in failed.notes
    assert command in next(e for e in ledger.list_events(100) if e.kind == event_kind).message
    if not same_revision:
        git(source, "commit", "--allow-empty", "-qm", "Recovery target")
        target = git(source, "rev-parse", "HEAD")
    log.write_text("")
    result = retarget_deployment(config, ledger, row.instance, target, source=source, owner="next")
    assert result is not None
    recovered = ledger.get_deployment(row.instance)
    assert (
        recovered.state == "ready" and recovered.revision == recovered.checkout_revision == target
    )
    assert recovered.uid == row.uid
    from cobox.core import ownership

    assert ownership.read_fork(recovered.checkout_path).value == {
        "daemon": config.require_daemon_id(),
        "deployment": row.uid,
        "instance": row.instance,
    }
    ownership.check_anchor(config, recovered, "retarget", ledger=ledger)
    assert not recovered.adapter_unknown and recovered.adapter_unknown_sources == {}
    assert (recovered.target_identity, recovered.target_migrations_tree) == ("fake:abc", "MISSING")
    assert recovered.fixture_verification == "ok"
    receipt = ReceiptStore(ledger.database).get(fixture.id, "MISSING", "fake:abc")
    assert receipt.result == "ok" and receipt.details["target_rev"] == target
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert [
        call["argv"][call["argv"].index("--wait") + 1]
        for call in calls
        if call["command"] == "retarget check"
    ] == ["300", "300"]
    assert any(call["command"] == "fixture check-attached" for call in calls)
    assert result["fixture_drift"]["summary"]


@pytest.mark.parametrize(
    "cause,code",
    [
        ("app unhealthy", None),
        ("destroy failed: partial teardown", "state"),
        ("other unknown", "adapter_unknown"),
    ],
)
def test_degraded_retarget_gates(config, ledger, managed, app_repo, app_revision, cause, code):
    from cobox.core.ledger import LedgerError

    row = managed()
    if cause == "other unknown":
        ledger.note_adapter_unknown(row.instance, "bad answer", source="ready")
        ledger.note_adapter_unknown(row.instance, "bad apply", source="retarget apply")
    row = ledger.set_deployment_state(row.instance, "degraded", notes=cause)
    answer = candidate_check(config, ledger, row, app_revision, app_repo, build_mode=row.build_mode)
    if code:
        assert answer is None
        assert json.loads(ledger.list_events()[0].message)["code"] == code
        with pytest.raises(LedgerError):
            ledger.begin_retarget(row, "worker", "owner", "1h")
    else:
        result = retarget_deployment(
            config, ledger, row.instance, app_revision, source=app_repo, owner="owner"
        )
        assert result["deployment"]["state"] == "ready"


@pytest.mark.parametrize("verification", ["pending", "failed"])
def test_refused_recovery_preserves_degraded_evidence(
    config, ledger, managed, app_repo, app_revision, adapter_overrides, verification
):
    from app_support import seed_fixture

    from cobox.core.models import utc_now
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.retarget import _retarget_claimed

    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id)
    ledger.record_fixture_verification(row.instance, verification, "previous fixture evidence")
    ledger.note_adapter_unknown(row.instance, "lost apply", source="retarget apply")
    row = ledger.set_deployment_state(row.instance, "degraded", notes="retarget interrupted")
    assert ledger.idle_deployments(now=utc_now()) == []
    assert [
        r["instance"]
        for r in ledger.idle_deployments(now=utc_now(), include_retarget_recovery=True)
    ] == [row.instance]
    lease = ledger.begin_retarget(row, "worker", "owner", "1h")
    adapter_overrides(
        **{
            "retarget check": {
                "json": {"schema": 1, "allowed": False, "reason": "Restate busy", "evidence": {}}
            }
        }
    )
    assert (
        _retarget_claimed(
            Provisioner(config, ledger, Discovery(config)),
            dict(
                instance=row.instance,
                revision=app_revision,
                source=str(app_repo),
                owner="owner",
                unit="worker",
                lease_id=lease.id,
                previous_revision=row.revision,
                previous_state=row.state,
                previous_notes=row.notes,
                previous_unit=row.deploy_unit_name,
            ),
        )
        == 3
    )
    restored = ledger.get_deployment(row.instance)
    assert restored.state == "degraded" and restored.notes == row.notes
    assert restored.adapter_unknown_sources == row.adapter_unknown_sources
    assert ledger.get_lease(lease.id).released_at


@pytest.mark.parametrize("resumed", [False, True])
def test_resumed_candidate_explains_missing_supervisor(
    config, ledger, managed, app_repo, app_revision, resumed, monkeypatch
):
    monkeypatch.setattr("cobox.core.units.show_properties", lambda *a, **k: "LoadState=not-found")
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET tilt_attached=0, unit_name=? WHERE instance=?",
            (None if resumed else row.unit_name, row.instance),
        )
    row = ledger.get_deployment(row.instance)
    assert (
        candidate_check(config, ledger, row, app_revision, app_repo, build_mode=row.build_mode)
        is None
    )
    event = json.loads(ledger.list_events()[0].message)
    assert event["code"] == "not_attached" and event["outcome"] == "skipped"
    assert "supervisor is detached" in event["reason"] and "next: cobox deploy" in event["reason"]


@pytest.mark.parametrize(
    "identity,tree",
    [(None, None), ("unknown:failed", "MISSING"), ("fake:abc", "UNKNOWN:interrupted")],
)
def test_missing_target_shape_advice_avoids_fixture_verify(
    config, ledger, managed, app_revision, identity, tree
):
    from app_support import seed_fixture

    from cobox.fixtures.qdrant import QdrantFixtureError
    from cobox.fixtures.readiness import verify_qdrant
    from cobox.hangar import qdrant_memory
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner, ProvisionError

    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id, fixture_state_path="/recorded/state.json")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='degraded',fixture_verification='pending', "
            "target_identity=?, target_migrations_tree=?",
            (identity, tree),
        )
    row = ledger.get_deployment(row.instance)
    command = (
        f"cobox deploy --instance {row.instance} --rev {row.revision} --fixture {fixture.id} --fork"
    )
    for action, error_type in (
        (lambda: verify_qdrant(ledger, row), QdrantFixtureError),
        (
            lambda: Provisioner(config, ledger, Discovery(config)).verify_fixture(row.instance),
            ProvisionError,
        ),
    ):
        with pytest.raises(error_type) as error:
            action()
        assert command in str(error.value)
        assert "cobox fixture verify" not in str(error.value)
    qdrant_memory.fail_placement(ledger, row, RuntimeError("verification blocked"))
    notes = ledger.get_deployment(row.instance).notes
    assert f"Qdrant placement failed; retarget again with {command}" in notes
    assert "retry retarget" not in notes


@pytest.mark.parametrize("stage", ["candidate", "admitted", "apply"])
@pytest.mark.parametrize("stamp", ["missing", "foreign", "old_incarnation"])
def test_recovery_refuses_bad_stamp_at_each_effect(
    config, ledger, retarget_case, monkeypatch, stage, stamp
):
    import os
    from pathlib import Path

    from cobox.hangar.app import Adapter

    row, source, target, log = retarget_case
    ledger.note_adapter_unknown(row.instance, "lost apply", source="retarget apply")
    ledger.set_deployment_state(row.instance, "degraded", notes="retarget interrupted")
    namespace = Path(os.environ["TEST_NAMESPACES"]) / row.namespace

    def corrupt_stamp():
        value = json.loads(namespace.read_text())
        value["metadata"]["labels"] = (
            {}
            if stamp == "missing"
            else {
                "cobox/daemon": "foreign" if stamp == "foreign" else config.require_daemon_id(),
                "cobox/deployment": "old" if stamp == "old_incarnation" else row.uid,
            }
        )
        namespace.write_text(json.dumps(value))

    if stage == "candidate":
        corrupt_stamp()
    elif stage == "admitted":
        original = ledger.begin_retarget

        def claim(*args, **kwargs):
            lease = original(*args, **kwargs)
            corrupt_stamp()
            return lease

        monkeypatch.setattr(ledger, "begin_retarget", claim)
    else:
        original = Adapter.describe

        def describe(self, instance):
            answer = original(self, instance)
            corrupt_stamp()
            return answer

        monkeypatch.setattr(Adapter, "describe", describe)
    if stage == "apply":
        with pytest.raises(RuntimeError, match="failed"):
            retarget_deployment(config, ledger, row.instance, target, source=source, owner="next")
    else:
        assert (
            retarget_deployment(config, ledger, row.instance, target, source=source, owner="next")
            is None
        )
    current = ledger.get_deployment(row.instance)
    assert current.uid == row.uid and current.state == "degraded"
    assert "retarget apply" in current.adapter_unknown_sources
    calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
    assert not any(call["command"] == "retarget apply" for call in calls)
    refusal = next(event for event in ledger.list_events(100) if event.kind == "ownership.refused")
    assert {
        "missing": "carries no cobox stamp",
        "foreign": "owned by daemon foreign",
        "old_incarnation": "different incarnation",
    }[stamp] in refusal.message


def test_post_apply_unknown_advises_destroy_not_retarget(
    config, ledger, retarget_case, adapter_overrides
):
    from app_support import seed_fixture

    row, source, target, _log = retarget_case
    fixture = seed_fixture(config, ledger, row.revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?,fixture_state_path=?,fixture_verification='ok',"
            "target_identity='fake:abc',target_migrations_tree='MISSING' WHERE instance=?",
            (fixture.id, str(source.parent / "state.json"), row.instance),
        )
    adapter_overrides(**{"fixture check-attached": {"exit_code": 7}})
    with pytest.raises(RuntimeError, match="failed"):
        retarget_deployment(config, ledger, row.instance, target, source=source, owner="owner")
    adapter_overrides()
    failed = ledger.get_deployment(row.instance)
    assert failed.state == "degraded" and "retarget apply" not in failed.adapter_unknown_sources
    assert failed.adapter_unknown
    message = next(e for e in ledger.list_events(100) if e.kind == "deployment.retarget_failed")
    for text in (failed.notes, message.message):
        assert "retarget again" not in text
        assert f"cobox show {row.instance}" in text and f"cobox destroy {row.instance}" in text


def test_paused_refusal_names_resume(config, ledger, managed, app_repo, app_revision):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='paused' WHERE instance=?", (row.instance,))
    row = ledger.get_deployment(row.instance)
    assert (
        candidate_check(config, ledger, row, app_revision, app_repo, build_mode=row.build_mode)
        is None
    )
    event = json.loads(ledger.list_events()[0].message)
    assert event["code"] == "state"
    assert f"resume it with cobox resume {row.instance} to use it" in event["reason"]
    assert event["reason"].endswith("deploy a fresh instance")


def test_failed_rollback_at_unapplied_revision_refuses_recovery(config, ledger, retarget_case):
    from pathlib import Path

    from cobox.hangar.discovery import Discovery
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.retarget import _finish_failed_rollback

    row, source, target, _log = retarget_case
    lease = ledger.begin_retarget(row, "worker", "owner", "1h")
    git(Path(row.checkout_path), "fetch", str(source), target)
    git(Path(row.checkout_path), "checkout", "--detach", target)
    _finish_failed_rollback(
        Provisioner(config, ledger, Discovery(config)),
        dict(
            instance=row.instance,
            unit="worker",
            lease_id=lease.id,
            previous_revision=row.revision,
            previous_unit=row.deploy_unit_name,
        ),
        "checkout restore failed",
    )
    failed = ledger.get_deployment(row.instance)
    assert failed.state == "degraded" and failed.revision == target
    assert "rollback" in failed.adapter_unknown_sources
    assert f"cobox destroy {row.instance}" in failed.notes
    Discovery(config).classify_legacy(ledger)
    failed = ledger.get_deployment(row.instance)
    assert "rollback" in failed.adapter_unknown_sources
    assert (
        candidate_check(config, ledger, failed, target, source, build_mode=failed.build_mode)
        is None
    )
    assert json.loads(ledger.list_events()[0].message)["code"] == "adapter_unknown"
