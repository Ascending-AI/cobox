"""Regression coverage for failed teardown, paused reuse and adapter diagnostics."""

import json
import shutil
import socket
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest
from app_support import git, seed_fixture
from test_adapter_flows import retarget_case as retarget_case
from test_adapter_flows import worker_case as worker_case
from test_fixture_resume import build_case as build_case

from cobox.fixtures.identity import IdentityResolver
from cobox.fixtures.manager import _cleanup_failed_build_deployment, _worker_build
from cobox.hangar.app import AdapterUnknown
from cobox.hangar.app.results import Ready
from cobox.hangar.app.runtime import at_revision, in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.provision import Provisioner
from cobox.hangar.retarget import retarget_deployment


def pause(ledger, instance):
    ledger.begin_pause(instance)
    ledger.record_pause_resources(instance, [], [])
    ledger.complete_pause(instance)


@pytest.mark.parametrize("state", ["paused", "degraded"])
@pytest.mark.parametrize("failure", [None, "detach", "unit"])
def test_destroy_uses_infra_without_any_ready_call(
    config, ledger, managed, app_repo, app_revision, monkeypatch, state, failure
):
    fixture = seed_fixture(config, ledger, app_revision)
    row = managed(fixture_id=fixture.id)
    declaration = {"alias_prefix": "recorded_", "collections": []}
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET qdrant=?", (json.dumps(declaration),))
    if state == "paused":
        pause(ledger, row.instance)
    else:
        ledger.set_deployment_state(row.instance, "degraded")
    lease = ledger.create_lease(row.instance, "owner", "1h") if state != "paused" else None
    calls = []
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.ready", lambda *a: pytest.fail("destroy polled ready")
    )
    monkeypatch.setattr(
        "cobox.fixtures.qdrant.client_for_instance",
        lambda *a, **k: pytest.fail("ready-gated client"),
    )

    @contextmanager
    def shared(config_arg):
        assert config_arg.infra == config.infra
        calls.append("client")
        yield object()

    def stop_unit(*args, **kwargs):
        calls.append("unit")
        if failure == "unit":
            raise ValueError("unit failure")

    def detach(*args, **kwargs):
        calls.append("detach")
        assert args[1:4] == (fixture.id, row.instance, Path(fixture.artifacts_dir))
        assert kwargs["qdrant"] == declaration
        if failure == "detach":
            raise RuntimeError("detach failure")

    monkeypatch.setattr("cobox.fixtures.qdrant.shared_client", shared)
    monkeypatch.setattr("cobox.fixtures.qdrant.detach", detach)
    monkeypatch.setattr("cobox.core.units.stop", stop_unit)
    worker = Provisioner(config, ledger, Discovery(config))
    monkeypatch.setattr(worker, "_remove_fork", lambda *a: calls.append("fork"))
    # Pausing clears the supervisor unit, so its stop cannot fail.
    fails = failure == "detach" or (failure == "unit" and state != "paused")
    if fails:
        with pytest.raises(RuntimeError, match="failure"):
            worker.destroy(row.instance)
        current = ledger.get_deployment(row.instance)
        assert current.state == "degraded" and current.notes.startswith("destroy failed")
        assert "fork" not in calls and app_repo.is_dir()
        if lease:
            assert ledger.get_lease(lease.id).released_at is None
    else:
        assert worker.destroy(row.instance)["state"] == "gone"
    assert (Path(fixture.artifacts_dir) / "receipt.json").is_file()


@pytest.mark.parametrize("fixture_mode", [False, True])
@pytest.mark.parametrize("unknown", [False, True])
def test_paused_reuse_uses_recorded_configuration(
    config,
    ledger,
    managed,
    app_repo,
    app_revision,
    adapter_overrides,
    monkeypatch,
    fixture_mode,
    unknown,
):
    fixture = seed_fixture(config, ledger, app_revision) if fixture_mode else None
    row = managed(
        fixture_id=fixture.id if fixture else None,
        target_identity="fake:abc",
        target_migrations_tree="MISSING",
    )
    pause(ledger, row.instance)
    before = ledger.get_deployment(row.instance)
    adapter_overrides(
        ready={"exit_code": 7}
        if unknown
        else {
            "json": {
                "schema": 1,
                "state": "starting",
                "configuration_default": None,
                "configuration_fingerprint": None,
            }
        }
    )
    monkeypatch.setattr("cobox.hangar.app.Adapter.ready", lambda *a: pytest.fail("paused ready"))
    worker = Provisioner(config, ledger, Discovery(config))
    if fixture:
        result = worker.fixture_reuse_decision(
            revision=app_revision, source=app_repo, fixture_id=fixture.id
        )
        assert result["action"] == "resume"
    else:
        monkeypatch.setattr(
            "cobox.hangar.lifecycle.schedule", lambda *a, **k: {"operation": "resume"}
        )
        result = worker.choose_deployment(
            fixture_id=None,
            revision=app_revision,
            source=app_repo,
            owner="next",
            ttl="1h",
            wait=False,
        )
        assert result["operation"] == "resume"
    after = ledger.get_deployment(row.instance)
    assert after.configuration_default is True
    assert after.configuration_fingerprint == before.configuration_fingerprint
    assert not after.adapter_unknown and after.state == "paused"


def test_unknown_reason_does_not_erase_failed_destroy_or_resume_marker(
    config, ledger, managed, app_repo, monkeypatch
):
    row = managed()
    ledger.set_deployment_state(row.instance, "degraded", notes="destroy failed: original")
    ledger.note_adapter_unknown(row.instance, "temporary manifest read error")
    current = ledger.get_deployment(row.instance)
    assert current.notes == "destroy failed: original"
    assert current.adapter_unknown_reason == "temporary manifest read error"
    monkeypatch.setattr(
        "cobox.hangar.discovery.read_manifest", lambda *a: pytest.fail("failed destroy classified")
    )
    discovery = Discovery(config)
    monkeypatch.setattr(
        discovery,
        "discover_deployments",
        lambda: [
            {"instance": row.instance, "checkout": str(app_repo), "pid": 555, "ui_port": 19000}
        ],
    )
    monkeypatch.setattr(discovery, "ready", lambda *a: pytest.fail("failed destroy polled"))
    discovery.reconcile(ledger)
    after = ledger.get_deployment(row.instance).as_dict()
    assert {key: value for key, value in after.items() if not key.startswith("supervisor_")} == {
        key: value for key, value in current.as_dict().items() if not key.startswith("supervisor_")
    }
    assert any(event.kind == "deployment.adapter_unknown" for event in ledger.list_events())


def test_destroy_gone_missing_fork_is_idempotent(config, ledger, managed, app_repo, monkeypatch):
    row = managed()
    ledger.set_deployment_state(row.instance, "gone")
    shutil.rmtree(app_repo)
    monkeypatch.setattr(
        "cobox.hangar.provision.require_managed", lambda *a: pytest.fail("gone preflight")
    )
    monkeypatch.setattr("cobox.hangar.unclaimed.deployment_inventory", lambda *a, **k: [])
    worker = Provisioner(config, ledger, Discovery(config))
    for _ in range(2):
        assert worker.destroy(row.instance)["state"] == "gone"


@pytest.mark.parametrize("long_path", [False, True])
def test_inspection_path_leaves_room_for_app_unix_sockets(
    config, app_repo, app_revision, long_path
):
    state = config.state_dir / ("a" * 100) if long_path else config.state_dir
    with at_revision(app_repo, app_revision, state) as adapter:
        path = adapter.checkout
        assert path.name.startswith(app_revision[:12] + "-")
        assert len(path.name) == 17
        sock_path = path / ".buck2/watchman/sock"
        assert len(bytes(sock_path)) < 108
        sock_path.parent.mkdir(parents=True)
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(str(sock_path))
    assert not path.exists()
    assert "inspection-" not in git(app_repo, "worktree", "list", "--porcelain")


def test_swallowed_identity_error_has_structured_event(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    adapter_overrides(identity={"exit_code": 7, "stderr": "x" * 6000 + "watcher failed"})
    answer = IdentityResolver(config.state_dir).resolve(app_revision, app_repo)
    assert answer.identity == "unknown:adapter failed"
    event = next(event for event in ledger.list_events() if event.kind == "adapter.unknown")
    details = json.loads(event.message)
    assert details["reason"] and details["exit_code"] == 7
    assert details["subcommand"] == ["identity"] and "identity" in details["repro"]
    assert details["stderr_tail"].endswith("watcher failed")
    assert len(details["stderr_tail"].encode()) <= 4096
    assert not (config.state_dir / "ingestion-identities" / f"{app_revision}.json").exists()


@pytest.mark.parametrize(
    "command",
    [
        "describe",
        "discover",
        "ready",
        "stop",
        "retarget check",
        "retarget apply",
        "provider-check",
        "fixture check",
        "fixture check-attached",
        "fixture prepare",
        "fixture verify",
        "identity",
        "fixture recipe",
        "fixture setup",
        "fixture attach-state",
        "fixture evidence",
        "selftest",
    ],
)
def test_every_unknown_adapter_answer_is_recorded_before_it_can_be_swallowed(
    config, ledger, app_repo, managed, adapter_overrides, command
):
    row = managed()
    adapter_overrides(**{command: {"exit_code": 9, "stderr": "unknown detail"}})
    adapter = in_checkout(app_repo, config)
    calls = {
        "describe": lambda: adapter.describe(row.instance),
        "discover": adapter.discover,
        "ready": lambda: adapter.ready(row.instance),
        "stop": lambda: adapter.stop(row.instance),
        "retarget check": lambda: adapter.retarget_check(
            row.instance, app_repo, namespace=row.namespace, databases=row.databases
        ),
        "retarget apply": lambda: adapter.retarget_apply(row.instance, row.revision),
        "provider-check": lambda: adapter.provider_check(row.instance),
        "identity": adapter.identity,
        "fixture recipe": lambda: adapter.fixture_recipe("corpus"),
        "fixture setup": lambda: adapter.fixture_setup(app_repo, timeout=1),
        "fixture attach-state": lambda: adapter.fixture_attach_state(row.instance, app_repo),
        "fixture evidence": lambda: adapter.fixture_evidence(row.instance, app_repo, row.databases),
        "selftest": adapter.selftest,
        "fixture check": lambda: adapter.fixture_check([app_repo]),
        "fixture check-attached": lambda: adapter.fixture_check_attached(row.instance, app_repo),
        "fixture prepare": lambda: adapter.fixture_prepare(
            row.instance, app_repo, "fixture", timeout=1
        ),
        "fixture verify": lambda: adapter.fixture_verify(row.instance, app_repo, timeout=1),
    }
    with pytest.raises(AdapterUnknown):
        calls[command]()
    evidence = json.loads(
        next(e.message for e in ledger.list_events() if e.kind == "adapter.unknown")
    )
    assert evidence["exit_code"] == 9 and evidence["subcommand"] == command.split()
    assert evidence["stderr_tail"] == "unknown detail" and "adapter.py" in evidence["repro"]


@pytest.mark.parametrize("fail_guard", [False, True])
def test_retention_releases_only_builder_leases_and_guard_failure_is_safe(
    config, ledger, build_case, fail_guard
):
    fixture, row, job = build_case
    other = ledger.create_lease(row.instance, "another-owner", "1h")
    if fail_guard:
        with ledger.database.transaction() as connection:
            connection.execute(
                "CREATE TRIGGER refuse_retention BEFORE UPDATE ON deployment "
                "WHEN NEW.state='retained' BEGIN SELECT RAISE(FAIL,'guard failed'); END"
            )
    destroy = Mock(side_effect=AssertionError("retention cannot destroy"))
    note = _cleanup_failed_build_deployment(config, ledger, fixture, job.id, "failed", destroy)
    assert not destroy.called
    assert ledger.get_lease(other.id).released_at is None
    assert ledger.get_deployment(row.instance).state == ("ready" if fail_guard else "retained")
    assert ("retention failed" in note) == fail_guard
    owner_leases = [item for item in ledger.list_leases() if item["owner"] == "owner"]
    assert all(item["status"] == ("active" if fail_guard else "released") for item in owner_leases)


def test_failed_build_worker_destroys_proven_unready_deployment(
    worker_case, ledger, app_repo, monkeypatch
):
    config, manager, calls, dropped, schedule = worker_case
    fixture, job = schedule()

    def deploy(worker, **kwargs):
        description = replace(
            in_checkout(app_repo, config).describe(fixture.built_from_instance), ports={}
        )
        row = ledger.create_cobox_deployment(
            fixture.built_from_instance,
            str(app_repo),
            "owner",
            revision=fixture.source_rev,
            unit_name="owned-supervisor",
            description=description,
            fixture_build_job_id=job,
            app="fakeapp",
        )
        from app_support import seed_ownership

        seed_ownership(ledger, row.instance, config)
        return {"deployment": row.as_dict()}

    monkeypatch.setattr(Provisioner, "deploy", deploy)
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    assert manager.registry.get(fixture.id).state == "failed"
    assert ledger.get_deployment(fixture.built_from_instance).state == "gone"
    assert "stop" in [json.loads(line)["command"] for line in calls.read_text().splitlines()]


def test_unknown_retained_resume_retries_inside_readiness_deadline(
    worker_case, ledger, app_repo, adapter_overrides, monkeypatch
):
    config, manager, calls, dropped, schedule = worker_case
    fixture, job = schedule()
    adapter_overrides(**{"fixture prepare": {"exit_code": 7}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    ledger.finish_job(job, "failed", error="failed")
    adapter_overrides()
    original = in_checkout(app_repo, config).ready
    checks = []

    def ready(adapter, instance):
        checks.append(instance)
        if len(checks) == 1:
            return adapter._answer(
                Ready,
                "ready",
                ["--instance", instance],
                60,
            )
        return original(instance)

    # The first real fake-app call fails; the retry sees the new answer.
    adapter_overrides(ready={"exit_code": 7})

    def thaw_sleep(*args):
        adapter_overrides()

    # Provisioner stores its injected sleep on the instance, so patch construction.
    original_init = Provisioner.__init__

    def init(self, *args, **kwargs):
        kwargs.update(poll_interval=0, sleep=thaw_sleep, readiness_timeout=2)
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(Provisioner, "__init__", init)
    monkeypatch.setattr("cobox.hangar.app.Adapter.ready", ready)
    result = manager.resume(fixture.id)
    assert (
        _worker_build(
            fixture.id, app_repo, result["job"]["id"], resume=True, hooks=HangarFixtureHooks()
        )
        == 0
    )
    assert len(checks) >= 2 and manager.registry.get(fixture.id).state == "ready"


@pytest.mark.parametrize("failure", ["describe", "partial-promotion"])
def test_retarget_refusal_restores_exact_previous_placement(
    config, ledger, retarget_case, app_repo, adapter_overrides, monkeypatch, failure
):
    from cobox.hangar.retarget import retarget_deployment

    row, source, revision, log = retarget_case
    previous = {"recorded-collection": {"hnsw_config": {"on_disk": True}}}
    promoted = []
    restored = []

    def promote(*args, **kwargs):
        kwargs["previous_placement"].update(previous)
        promoted.append(True)
        if failure == "partial-promotion":
            raise RuntimeError("promotion failed after a patch")

    def restore(_config, _ledger, instance, snapshot):
        assert instance == row.instance
        restored.append(snapshot.copy())

    adapter_overrides(
        **{
            "retarget check": {
                "json": {
                    "schema": 1,
                    "allowed": True,
                    "expected_configuration_fingerprint": "sha256:fake",
                    "evidence": {},
                    "qdrant": {"alias_prefix": "new_", "collections": []},
                }
            },
            "describe": {
                "json": {
                    **in_checkout(app_repo, config).describe(row.instance).raw,
                    "namespace": "changed",
                }
            },
        }
    )
    monkeypatch.setattr("cobox.hangar.qdrant_memory.promote_deployment", promote)
    monkeypatch.setattr("cobox.hangar.qdrant_memory.restore_placement", restore)
    assert (
        retarget_deployment(config, ledger, row.instance, revision, source=source, owner="next")
        is None
    )
    assert promoted == [True] and restored == [previous]
    assert git(app_repo, "rev-parse", "HEAD") == row.revision
    assert ledger.get_deployment(row.instance).state == "ready"
    assert "retarget apply" not in [
        json.loads(line)["command"] for line in log.read_text().splitlines()
    ]


def test_retarget_bad_apply_answer_keeps_target_as_degraded(
    config, ledger, retarget_case, app_repo, adapter_overrides
):
    row, source, revision, log = retarget_case
    adapter_overrides(
        **{
            "retarget apply": {
                "json": {
                    "schema": 1,
                    "revision": revision,
                    "configuration_fingerprint": "wrong",
                    "build_identity": "new-build",
                }
            }
        }
    )
    with pytest.raises(RuntimeError, match="failed"):
        retarget_deployment(config, ledger, row.instance, revision, source=source, owner="next")
    current = ledger.get_deployment(row.instance)
    assert current.state == "degraded" and current.revision == current.checkout_revision == revision
    assert current.build_identity == "new-build" and "after apply" in current.notes
    assert git(app_repo, "rev-parse", "HEAD") == revision
    assert all(lease["status"] == "released" for lease in ledger.list_leases())


@pytest.mark.parametrize("check", ["indexes", "unknown", "incompatible"])
def test_admitted_retarget_rechecks_fixture_compatibility_and_index_additions(
    config, ledger, retarget_case, app_repo, app_revision, adapter_overrides, check
):
    from app_support import submit_running

    from cobox.hangar.retarget import run_admitted, schedule_retarget

    row, source, revision, log = retarget_case
    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?, target_identity='fake:abc', "
            "target_migrations_tree='MISSING', fixture_verification='ok'",
            (fixture.id,),
        )
    worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    result = schedule_retarget(
        worker, row.instance, revision=revision, source=source, owner="next", wait=False
    )
    assert result is not None
    if check == "unknown":
        adapter_overrides(**{"fixture check": {"exit_code": 7}})
    else:
        adapter_overrides(
            **{
                "fixture check": {
                    "json": {
                        "schema": 1,
                        "fixtures": [
                            {
                                "artifacts": fixture.artifacts_dir,
                                "compatible": check != "incompatible",
                                "blockers": []
                                if check != "incompatible"
                                else [{"code": "changed", "reason": "changed", "evidence": {}}],
                                "qdrant_index_additions": ["new-index"]
                                if check == "indexes"
                                else [],
                            }
                        ],
                    }
                }
            }
        )
    payload = json.loads(json.loads(result["job"]["argv"])[-1])
    assert run_admitted(worker, payload) == 3
    assert ledger.get_deployment(row.instance).state == "ready"
    assert ledger.get_lease(result["lease"]["id"]).released_at is not None
    assert git(app_repo, "rev-parse", "HEAD") == row.revision
    assert "retarget apply" not in [
        json.loads(line)["command"] for line in log.read_text().splitlines()
    ]


@pytest.mark.parametrize("recovers", [False, True])
def test_running_resume_retries_unknown_until_its_deadline(
    config, ledger, managed, adapter_overrides, recovers
):
    from cobox.hangar.resume import ResumeError, resume_deployment

    row = managed()
    adapter_overrides(ready={"exit_code": 7, "stderr": "temporary readiness failure"})
    elapsed = [0]

    def sleep(_seconds):
        elapsed[0] += 1
        if recovers:
            adapter_overrides()

    options = dict(readiness_timeout=2, poll_interval=0, monotonic=lambda: elapsed[0], sleep=sleep)
    if recovers:
        result = resume_deployment(config, ledger, row.instance, owner="next", **options)
        assert result["deployment"]["state"] == "ready"
        assert not result["deployment"]["adapter_unknown"]
        assert result["lease"]["owner"] == "next"
    else:
        with pytest.raises(ResumeError, match="readiness ceiling expired"):
            resume_deployment(config, ledger, row.instance, owner="next", **options)
        assert not ledger.list_leases()
        assert ledger.get_deployment(row.instance).adapter_unknown
    assert elapsed[0] == (1 if recovers else 2)


@pytest.mark.parametrize("guard", ["legacy", "protected", "pinned"])
def test_gone_destroy_worker_refuses_held_or_legacy_rows_with_leftovers(
    config, ledger, managed, app_repo, monkeypatch, guard
):
    from fastapi.testclient import TestClient

    from cobox.core import ownership
    from cobox.daemon import create_app
    from cobox.hangar import lifecycle, unclaimed

    row = managed()
    ledger.set_deployment_state(row.instance, "gone")
    shutil.rmtree(app_repo)
    with ledger.database.transaction() as connection:
        if guard == "legacy":
            connection.execute("UPDATE deployment SET app_contract=NULL")
        else:
            connection.execute(f"UPDATE deployment SET {guard}=1")
    monkeypatch.setattr(lifecycle, "launch", lambda *a: None)
    monkeypatch.setattr(
        unclaimed,
        "deployment_inventory",
        lambda *args, **kwargs: [
            unclaimed.Resource("database", next(iter(row.databases.values())), ownership.Stamp())
        ],
    )
    monkeypatch.setattr("cobox.hangar.app.Adapter.stop", lambda *a, **k: pytest.fail("gone stop"))
    before = ledger.get_deployment(row.instance).as_dict()
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        response = client.delete(f"/api/deployments/{row.instance}")
        assert response.status_code == 202, response.text
        operation = response.json()["operation"]
        assert lifecycle.run(operation["id"], config=config, ledger=ledger) == 1
        error = lifecycle.get(ledger, operation["id"])["error"]
        assert ("manual teardown" if guard == "legacy" else guard) in error
    assert ledger.get_deployment(row.instance).as_dict() == before
