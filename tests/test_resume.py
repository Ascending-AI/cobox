from __future__ import annotations

import fcntl
import json
from dataclasses import replace
from subprocess import CompletedProcess
from types import SimpleNamespace

import pytest
from app_support import create_managed_deployment
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cobox.api import create_router
from cobox.core.ledger import LedgerError
from cobox.hangar import lifecycle
from cobox.hangar.app.results import Ready
from cobox.hangar.hooks import DeploymentHooks
from cobox.hangar.provision import Provisioner, ProvisionError
from cobox.hangar.resume import ResumeError, resume_deployment
from cobox.tower.jobs import JobManager


@pytest.fixture
def paused(config, ledger, monkeypatch):
    create_managed_deployment(
        ledger,
        "sample",
        str(config.state_dir),
        "owner",
        revision="rev",
        unit_name="tilt-sample",
        databases={"product": "product", "lash": "lash"},
    )
    ledger.set_deployment_state("sample", "ready")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET revision='rev', "
            "created_at='2000-01-01T00:00:00Z', last_used_at='2000-01-01T00:00:00Z'"
        )
    ledger.begin_pause("sample")
    ledger.record_pause_resources(
        "sample",
        [
            dict(kind="Deployment", name="app", replicas=3),
            dict(kind="StatefulSet", name="restate", replicas=2),
            dict(kind="Deployment", name="off", replicas=0),
        ],
        [dict(name="catalog", was_suspended=False), dict(name="off", was_suspended=True)],
    )
    ledger.complete_pause("sample")
    commands = []

    def run(argv, **kwargs):
        from app_support import ownership_read

        answer = ownership_read(argv, ledger)
        if answer is not None:
            return answer
        assert ledger.get_deployment("sample").state == "stopping"
        commands.append(argv)
        assert argv[:3] == ["kubectl", "-n", "fake-sample"]
        assert argv[3] in {"scale", "patch"}
        return CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr("cobox.core.shell.run", run)
    return commands


class Readiness:
    def __init__(self, ledger):
        self.ledger = ledger
        self.checks = 0
        self.registrations = 0

    def ready(self, deployment):
        instance = deployment.instance
        assert self.ledger.get_deployment(instance).state == "stopping"
        # Discovery must not expose partially resumed deployments to sharing.
        self.ledger.record_detached_readiness(instance, "ready", None, None, None)
        assert self.ledger.get_deployment(instance).state == "stopping"
        with pytest.raises(LedgerError, match="cannot lease"):
            self.ledger.create_lease(instance, "other", "1h")
        self.checks += 1
        return (
            Ready({}, "degraded", reason="pods starting")
            if self.checks == 1
            else Ready({}, "ready", configuration_default=True)
        )

    def unregistered_restate_endpoints(self, namespace, instance):
        self.registrations += 1
        return (["lash-runtime"], None) if self.registrations == 1 else ([], None)


def test_resume_restores_counts_checks_registration_and_touches_use(config, ledger, paused):
    before = ledger.get_deployment("sample").as_dict()
    discovery = Readiness(ledger)
    result = resume_deployment(
        config,
        ledger,
        "sample",
        discovery=discovery,
        sleep=lambda _: None,
        owner="new-owner",
        ttl="1h",
    )
    after = result["deployment"]
    assert after["state"] == "ready" and after["tilt_attached"] is False
    assert all(
        after[field] is None
        for field in (
            "tilt_pid",
            "tilt_port",
            "unit_name",
            "deploy_unit_name",
        )
    )
    for field in (
        "revision",
        "checkout_path",
        "product_db",
        "lash_db",
        "fixture_id",
        "target_identity",
        "target_migrations_tree",
        "configuration_fingerprint",
    ):
        assert after[field] == before[field]
    assert after["last_used_at"] > before["last_used_at"]
    assert result["lease"]["owner"] == "new-owner"
    assert [cmd[4:] for cmd in paused[:3]] == [
        ["deployment/app", "--replicas=3"],
        ["statefulset/restate", "--replicas=2"],
        ["deployment/off", "--replicas=0"],
    ]
    assert len(paused) == 4
    assert paused[-1][4] == "cronjob/catalog"
    assert json.loads(paused[-1][-1]) == {"spec": {"suspend": False}}
    assert discovery.checks == 2
    assert ledger.pause_record("sample") is None
    assert sum(event.kind == "deployment.resumed" for event in ledger.list_events()) == 1
    ledger.release_lease(result["lease"]["id"])
    ledger.begin_pause("sample")
    ledger.record_pause_resources("sample", [], [])
    assert ledger.pause_record("sample")["replicas"] == []


@pytest.mark.parametrize("failure", ["scale", "patch", "readiness"])
def test_resume_failure_keeps_snapshot_and_is_retryable(
    config, ledger, paused, monkeypatch, failure
):
    snapshot = ledger.pause_record("sample")
    before = ledger.get_deployment("sample").last_used_at
    run = __import__("cobox.core.shell", fromlist=["run"]).run

    def fail(argv, **kwargs):
        if argv[3] == failure:
            return CompletedProcess(argv, 1, "", "injected failure")
        return run(argv, **kwargs)

    monkeypatch.setattr("cobox.core.shell.run", fail)
    elapsed = [0]
    discovery = Readiness(ledger)
    if failure == "readiness":
        discovery.ready = lambda _: Ready({}, "starting")
    with pytest.raises(ResumeError, match="retry with cobox resume sample"):
        resume_deployment(
            config,
            ledger,
            "sample",
            discovery=discovery,
            sleep=lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds),
            readiness_timeout=2,
            monotonic=lambda: elapsed[0],
        )
    assert ledger.pause_record("sample") == snapshot
    assert ledger.get_deployment("sample").state == "stopping"
    assert ledger.get_deployment("sample").last_used_at == before
    assert not any(event.kind == "deployment.resumed" for event in ledger.list_events())
    monkeypatch.setattr("cobox.core.shell.run", run)
    assert (
        resume_deployment(
            config,
            ledger,
            "sample",
            discovery=Readiness(ledger),
            sleep=lambda _: None,
        )["deployment"]["state"]
        == "ready"
    )


@pytest.mark.parametrize("reason", ["protected", "configured", "registered", "incomplete"])
def test_resume_refuses_before_scaling(config, ledger, paused, reason):
    if reason in {"protected", "configured"}:
        config = replace(config, protected=("sample",))
    else:
        with ledger.database.transaction() as connection:
            if reason == "protected":
                connection.execute("UPDATE deployment SET protected=1")
            elif reason == "registered":
                connection.execute("UPDATE deployment SET kind='registered'")
            else:
                connection.execute("UPDATE deployment_pause SET completed_at=NULL")
    with pytest.raises(ResumeError):
        resume_deployment(config, ledger, "sample")
    assert not paused
    event = ledger.list_events()[0]
    if reason in {"protected", "configured"}:
        assert event.kind == "deployment.resume_refused" and "protected" in event.message
        return
    evidence = json.loads(event.message)
    assert evidence["outcome"] == "refused" and evidence["reason"]


def test_resume_uses_pause_lock(config, ledger, paused):
    locks = config.state_dir / "pause-locks"
    locks.mkdir()
    with (locks / "sample").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ResumeError, match="already running"):
            resume_deployment(config, ledger, "sample")
    assert not paused and ledger.get_deployment("sample").state == "paused"


def test_resume_route(config, ledger, paused, monkeypatch):
    monkeypatch.setattr(lifecycle, "launch", lambda *_a, **_k: None)
    discovery = Readiness(ledger)
    # Avoid delays while still exercising the route and actual library.
    discovery.checks = discovery.registrations = 2
    monkeypatch.setattr(
        lifecycle,
        "execute",
        lambda config, ledger, operation: resume_deployment(
            config, ledger, operation["instance"], discovery=discovery
        ),
    )
    app = FastAPI()
    app.include_router(
        create_router(
            ledger,
            discovery,
            JobManager(ledger, config, hooks=DeploymentHooks(ledger)),
            None,
            None,
        )
    )
    with TestClient(app) as client:
        assert client.post("/api/deployments/missing/resume").status_code == 404
        response = client.post("/api/deployments/sample/resume")
        assert response.status_code == 202
        operation_id = response.json()["operation"]["id"]
        assert lifecycle.run(operation_id, config=config, ledger=ledger) == 0
        assert (
            client.get(f"/api/operations/{operation_id}").json()["result"]["deployment"]["state"]
            == "ready"
        )
        # A running deployment only re-applies its Qdrant placement.
        assert client.post("/api/deployments/sample/resume").status_code == 202


@pytest.mark.parametrize("verification", [None, "pending", "ok", "failed"])
def test_api_lease_refuses_paused_without_resuming(config, ledger, paused, verification):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id='fixture', fixture_verification=?",
            (verification,),
        )
    before = ledger.get_deployment("sample")
    snapshot = ledger.pause_record("sample")
    app = FastAPI()
    app.include_router(
        create_router(
            ledger,
            Readiness(ledger),
            JobManager(ledger, config, hooks=DeploymentHooks(ledger)),
            None,
            None,
        )
    )
    with TestClient(app) as client:
        response = client.post("/api/deployments/sample/lease", json=dict(owner="caller", ttl="1h"))
    assert response.status_code == 409
    assert "is paused; cannot lease" in response.json()["detail"]
    assert ledger.get_deployment("sample") == before
    assert ledger.pause_record("sample") == snapshot
    assert not ledger.list_leases()
    assert not paused


@pytest.mark.parametrize("fixture", [None])
def test_deploy_prefers_share_then_resumes_matching_pause(
    config, ledger, paused, monkeypatch, fixture
):
    provisioner = Provisioner(config, ledger, Readiness(ledger), poll_interval=0)
    monkeypatch.setattr(provisioner, "_checked", lambda *_a, **_k: "rev")
    monkeypatch.setattr(
        provisioner.discovery, "_manifest_at_revision", lambda *_a: {}, raising=False
    )
    monkeypatch.setattr("cobox.hangar.provision.read_manifest_at", lambda *_a, **_k: None)
    from cobox.hangar.app.results import Ready

    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.ready",
        lambda *args: Ready(
            {},
            "ready",
            revision="rev",
            configuration_default=ledger.get_deployment(args[-1]).configuration_default,
        ),
    )
    monkeypatch.setattr(ledger, "fixture_receipt_state", lambda *_a: "ok")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET configuration_fingerprint=?, fixture_id=?", ("config", fixture)
        )
    create_managed_deployment(
        ledger,
        "running",
        str(config.state_dir),
        "owner",
        revision="rev",
        fixture_id=fixture,
        unit_name="tilt-running",
    )
    ledger.set_deployment_state("running", "ready")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET revision='rev', configuration_fingerprint='config'"
        )
    kwargs = dict(
        fixture_id=fixture, revision="rev", owner="caller", ttl="1h", source=config.state_dir
    )
    assert provisioner.choose_deployment(**kwargs)["deployment"]["instance"] == "running"
    assert not paused
    ledger.set_deployment_state("running", "gone")
    from app_support import seed_ownership

    seed_ownership(ledger, "sample", config)
    # Each mismatch must force a new build rather than resuming.
    for field, value in (
        ("kind", "adopted"),
        ("revision", "other"),
        ("configuration_default", False),
        ("fixture_id", "other"),
    ):
        original = getattr(ledger.get_deployment("sample"), field)
        with ledger.database.transaction() as connection:
            connection.execute(f"UPDATE deployment SET {field}=? WHERE instance='sample'", (value,))
        assert provisioner.choose_deployment(**kwargs) is None
        with ledger.database.transaction() as connection:
            connection.execute(
                f"UPDATE deployment SET {field}=? WHERE instance='sample'", (original,)
            )
    provisioner.config = replace(config, protected=("sample",))
    assert provisioner.choose_deployment(**kwargs) is None
    provisioner.config = config
    if fixture is not None:
        monkeypatch.setattr(ledger, "fixture_receipt_state", lambda *_a: "unverified")
        assert provisioner.choose_deployment(**kwargs) is None
        assert not paused
        monkeypatch.setattr(ledger, "fixture_receipt_state", lambda *_a: "ok")
    result = provisioner.choose_deployment(**kwargs)
    assert result["deployment"]["instance"] == "sample"
    assert result["deployment"]["state"] == "ready"
    assert result["lease"]["owner"] == "caller"
    assert len(paused) == 4


def test_deploy_resume_failure_does_not_build(config, ledger, paused, monkeypatch):
    provisioner = Provisioner(config, ledger, SimpleNamespace(_manifest_at_revision=lambda *_a: {}))
    monkeypatch.setattr(provisioner, "_checked", lambda *_a, **_k: "rev")
    monkeypatch.setattr("cobox.hangar.provision.read_manifest_at", lambda *_a, **_k: None)
    from cobox.hangar.app.results import Ready

    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.ready",
        lambda *args: Ready(
            {},
            "ready",
            revision="rev",
            configuration_default=ledger.get_deployment(args[-1]).configuration_default,
        ),
    )
    monkeypatch.setattr(
        "cobox.hangar.provision.resume_deployment",
        lambda *_a, **_k: (_ for _ in ()).throw(
            ResumeError("injected resume failure"),
        ),
    )
    with pytest.raises(ProvisionError, match="injected resume failure"):
        provisioner.choose_deployment(
            fixture_id=None,
            revision="rev",
            owner="caller",
            ttl="1h",
            source=config.state_dir,
        )


def test_resume_invalid_lease_ttl_does_not_scale(config, ledger, paused):
    with pytest.raises(ResumeError, match="duration"):
        resume_deployment(config, ledger, "sample", owner="caller", ttl="invalid")
    assert not paused and ledger.get_deployment("sample").state == "paused"


def test_resume_cannot_clear_a_failed_attachment(config, ledger, paused):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id='fixture', fixture_verification='failed', "
            "fixture_verification_reason='expected 154, got 0', "
            "target_identity='fake:abc', target_migrations_tree='MISSING'"
        )
    with pytest.raises(ResumeError, match="expected 154, got 0"):
        resume_deployment(config, ledger, "sample", discovery=Readiness(ledger))
    assert ledger.get_deployment("sample").fixture_verification == "failed"
    assert paused == []


@pytest.mark.parametrize("verification", [None, "pending", "ok"])
def test_resume_checks_only_unverified_fixture(config, ledger, paused, monkeypatch, verification):
    from contextlib import nullcontext

    from cobox.fixtures import qdrant as qf

    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id='fixture', fixture_verification=?, "
            "target_identity='fake:abc', target_migrations_tree='MISSING'",
            (verification,),
        )
    monkeypatch.setattr(qf, "client_for_instance", lambda *args, **kwargs: nullcontext(object()))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET qdrant=?",
            (json.dumps({"alias_prefix": "fake_", "collections": []}),),
        )
    checks = []

    def verify(*_args, **_kwargs):
        checks.append(True)
        if verification == "ok":
            raise qf.QdrantFixtureError("tenant counts differ after ingestion")
        return {}

    monkeypatch.setattr(qf, "verify", verify)
    if verification in {None, "pending"}:
        with pytest.raises(ResumeError, match="run cobox fixture verify sample"):
            resume_deployment(
                config, ledger, "sample", discovery=Readiness(ledger), sleep=lambda _: None
            )
        deployment = ledger.get_deployment("sample")
        assert deployment.state == "degraded"
        assert deployment.fixture_verification == verification
    else:
        result = resume_deployment(
            config, ledger, "sample", discovery=Readiness(ledger), sleep=lambda _: None
        )
        assert result["deployment"]["state"] == "ready"
        assert result["deployment"]["fixture_verification"] == "ok"
    assert checks == []


@pytest.mark.parametrize("recovery", ["resume", "pause-scale", "pause-timeout"])
@pytest.mark.parametrize("verification", [None, "pending"])
def test_paused_fixture_verification_recovers_through_full_verify(
    config, ledger, paused, monkeypatch, recovery, verification, app_repo, app_revision
):
    from contextlib import nullcontext

    from cobox.fixtures import qdrant as qf
    from cobox.fixtures.identity import IngestionIdentity

    provisioner = Provisioner(config, ledger, Readiness(ledger), poll_interval=0)
    fixture = provisioner.fixture_registry.begin(
        "corpus", IngestionIdentity("rev", "identity", "tree"), config.state_dir, "source"
    )
    provisioner.fixture_registry.ready(fixture.id, size_bytes=0)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?, fixture_verification=?, "
            "fixture_state_path='state.json', target_migrations_tree='tree', "
            "target_identity='identity'",
            (fixture.id, verification),
        )
    monkeypatch.setattr(qf, "client_for_instance", lambda *args, **kwargs: nullcontext(object()))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET qdrant=?",
            (json.dumps({"alias_prefix": "fake_", "collections": []}),),
        )
    calls = []

    # Resume must refuse before any partial verify, whatever verify would answer.
    def verify(*_args, **_kwargs):
        calls.append(True)
        return {}

    monkeypatch.setattr(qf, "verify", verify)

    def attempt():
        return resume_deployment(
            config, ledger, "sample", discovery=Readiness(ledger), sleep=lambda _: None
        )

    retry = "cobox fixture verify sample"
    with pytest.raises(RuntimeError, match=retry):
        attempt()
    result = ledger.get_deployment("sample")
    assert result.state == "degraded"
    assert result.fixture_verification == verification
    assert ledger.pause_record("sample") is not None
    assert not ledger.list_leases() and not calls
    assert retry in result.notes

    # Full verification asks the app for evidence and records a target receipt.
    from pathlib import Path

    (Path(fixture.artifacts_dir) / "contract-recipe.json").write_text(
        json.dumps({"timeouts": {"verify_s": 300}})
    )
    monkeypatch.setattr(qf, "verify", lambda *_a, **_k: {})
    from cobox.hangar.app import Adapter
    from cobox.hangar.app.results import FixtureCheckAttached, Ready

    checks = []

    def attached(*args):
        checks.append(True)
        return FixtureCheckAttached({}, "passed", {"status": "passed"})

    monkeypatch.setattr(Adapter, "fixture_check_attached", attached)
    monkeypatch.setattr(
        provisioner.discovery, "ready", lambda *_: Ready({}, "ready"), raising=False
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET checkout_path=?, checkout_revision=?",
            (str(app_repo), app_revision),
        )
    from app_support import seed_ownership

    seed_ownership(ledger, "sample", config)
    recovered = provisioner.verify_fixture("sample")
    assert recovered["deployment"]["state"] == "ready"
    assert recovered["deployment"]["fixture_verification"] == "ok"
    assert recovered["receipt"]["details"]["attach_checks"] == {"status": "passed"}
    assert checks == [True]
    if recovery.startswith("pause-"):
        from test_pause import Cluster

        from cobox.hangar.pause import PauseError, pause_deployment

        cluster = Cluster(ledger)
        cluster.workloads[0]["spec"]["replicas"] = 5
        with monkeypatch.context() as patch:
            patch.setattr("cobox.core.shell.run", cluster.run)
            if recovery == "pause-scale":
                cluster.fail_at = ("scale", "deployment/off")
            else:
                patch.setattr(
                    "cobox.core.runtimes._wait_stopped",
                    lambda _: (_ for _ in ()).throw(PauseError("pods still active")),
                )
            with pytest.raises(PauseError, match="retry cobox pause sample"):
                pause_deployment(config, ledger, "sample")
            snapshot = ledger.pause_record("sample")
            assert snapshot["completed_at"] is None
            assert snapshot["replicas"][0]["replicas"] == 5
            assert ledger.get_deployment("sample").state == "stopping"
            cluster.fail_at = None
            patch.setattr("cobox.core.runtimes._wait_stopped", lambda _: None)
            result = pause_deployment(config, ledger, "sample")
            assert result["deployment"]["state"] == "paused"
            assert result["pause"]["replicas"] == snapshot["replicas"]
    attempt()
    assert ledger.get_deployment("sample").state == "ready"
    assert ledger.pause_record("sample") is None
    if recovery.startswith("pause-"):
        assert ["deployment/app", "--replicas=5"] in [cmd[4:] for cmd in paused]
    else:
        assert len(paused) == 8


def test_paused_resume_checks_default_configuration_after_scaling(config, ledger, paused):
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET configuration_default=NULL")

    class LiveReadiness:
        def ready(self, deployment):
            assert paused, "configuration was checked before the workloads were restored"
            with ledger.database.transaction() as connection:
                connection.execute("UPDATE deployment SET configuration_default=1")
            return Ready({}, "ready", configuration_default=True)

    assert (
        resume_deployment(config, ledger, "sample", discovery=LiveReadiness())["deployment"][
            "state"
        ]
        == "ready"
    )


def test_paused_resume_unknown_ready_is_typed_and_preserves_snapshot(
    config, ledger, paused, adapter_overrides
):
    snapshot = ledger.pause_record("sample")
    adapter_overrides(ready={"exit_code": 7})
    with pytest.raises(ResumeError, match="resume failed"):
        resume_deployment(config, ledger, "sample", sleep=lambda _: None, readiness_timeout=0.1)
    assert paused and ledger.pause_record("sample") == snapshot
    assert ledger.get_deployment("sample").adapter_unknown
    adapter_overrides()
    result = resume_deployment(config, ledger, "sample", sleep=lambda _: None)
    assert result["deployment"]["state"] == "ready"
    assert not result["deployment"]["adapter_unknown"]


def test_resume_retries_unknown_ready_within_deadline(config, ledger, paused, monkeypatch):
    from cobox.hangar.app.runtime import in_checkout

    current = ledger.get_deployment("sample")
    adapter = in_checkout(current.checkout_path, config)
    unknown = adapter._unknown(
        "transient ready", ["ready"], ["--instance", "sample"], 7, "starting"
    )

    class InitiallyUnknown(Readiness):
        def ready(self, deployment):
            instance = deployment.instance
            if self.checks == 0:
                self.checks += 1
                raise unknown
            from cobox.hangar.app.results import Ready

            ledger.record_app_ready(instance, Ready({}, "ready", configuration_default=True))
            return super().ready(deployment)

    discovery = InitiallyUnknown(ledger)
    result = resume_deployment(
        config, ledger, "sample", discovery=discovery, readiness_timeout=2, poll_interval=0
    )
    assert discovery.checks >= 2 and result["deployment"]["state"] == "ready"
    assert not result["deployment"]["adapter_unknown"]


def test_resume_missing_target_shape_advises_retarget(config, ledger, paused):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id='fixture', fixture_verification='pending', "
            "target_identity=NULL, target_migrations_tree=NULL"
        )
    with pytest.raises(ResumeError) as error:
        resume_deployment(
            config, ledger, "sample", discovery=Readiness(ledger), sleep=lambda _: None
        )
    assert (
        "resume failed for 'sample'; retarget again with "
        "cobox deploy --instance sample --rev rev --fixture fixture --fork"
    ) in str(error.value)
    assert "retry retarget" not in str(error.value)
    assert "cobox fixture verify" not in str(error.value)
    assert "cobox fixture verify" not in ledger.get_deployment("sample").notes


def test_permanent_resume_stall_keeps_scaled_snapshot_and_names_resume(
    config,
    ledger,
    paused,
    adapter_overrides,
    monkeypatch,
):
    snapshot = ledger.pause_record("sample")
    adapter_overrides(
        ready={
            "json": {
                "schema": 1,
                "state": "starting",
                "stalled": "permanent",
                "reason": "workload cannot recover",
                "progress": "new",
                "waiting": "remote pool; inspect queue",
            }
        }
    )
    monkeypatch.setattr(
        "cobox.core.units.stop", lambda *a, **k: pytest.fail("resume stopped a job")
    )
    with pytest.raises(ResumeError, match="cobox resume sample") as error:
        resume_deployment(config, ledger, "sample")
    assert "remote pool; inspect queue" in str(error.value)
    assert ledger.pause_record("sample") == snapshot and paused
    current = ledger.get_deployment("sample")
    assert current.state == "stopping" and current.notes == "resume requested"
    assert "permanent stall" in current.readiness_failure
    assert current.readiness_reason == "workload cannot recover"
    assert not ledger.list_jobs()


@pytest.mark.parametrize("answer", ["ready", "starting", "unknown"])
@pytest.mark.parametrize("state", ["gone", "degraded", "paused"])
def test_resume_exits_when_its_claim_ends(config, ledger, paused, answer, state):
    from cobox.hangar.app import AdapterUnknown

    clock = [0]

    class Interrupted:
        def ready(self, deployment):
            ledger.set_deployment_state(deployment.instance, state)
            if answer == "unknown":
                raise AdapterUnknown(
                    "unreadable",
                    subcommand=["ready"],
                    checkout=deployment.checkout_path,
                    sha=None,
                    exit_code=1,
                    stderr_tail="",
                    repro="ready",
                )
            return Ready({}, answer)

    with pytest.raises(ResumeError, match=f"resume interrupted: deployment is {state}"):
        resume_deployment(
            config,
            ledger,
            "sample",
            discovery=Interrupted(),
            readiness_timeout=10,
            monotonic=lambda: clock[0],
            sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds),
        )
    assert clock[0] <= 5
    assert ledger.get_deployment("sample").state == state


def test_resume_exits_if_claim_ends_between_verification_attempts(
    config, ledger, paused, monkeypatch
):
    from cobox.hangar import resume
    from cobox.hangar.app import AdapterUnknown

    checks = []

    def verify(_ledger, deployment):
        checks.append(deployment.instance)
        raise AdapterUnknown(
            "unreadable fixture",
            subcommand=["fixture", "check-attached"],
            checkout=deployment.checkout_path,
            sha=None,
            exit_code=1,
            stderr_tail="",
            repro="fixture check-attached",
        )

    monkeypatch.setattr(resume, "verify_qdrant", verify)
    with pytest.raises(ResumeError, match="resume interrupted: deployment is gone"):
        resume_deployment(
            config,
            ledger,
            "sample",
            discovery=SimpleNamespace(ready=lambda _: Ready({}, "ready")),
            sleep=lambda _: ledger.set_deployment_state("sample", "gone"),
        )
    assert checks == ["sample"]


def test_resume_port_mismatch_refuses_before_scaling(config, ledger, paused):
    from cobox.core import port_reservations

    current = ledger.get_deployment("sample")
    payload = dict(
        daemon_id=config.require_daemon_id(),
        deployment_uid=current.uid,
        instance="sample",
        ports={"web": 45516},
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET ports=? WHERE instance='sample'", (json.dumps(payload["ports"]),)
        )
    port_reservations.require(ledger, config, "sample", payload["ports"])
    identity = port_reservations.reservation_id(payload["daemon_id"], current.uid)
    port_reservations.decide(ledger.database, identity, payload, cancel=True)
    other = payload | {"daemon_id": "other", "deployment_uid": "new", "instance": "other-app"}
    other_id = port_reservations.reservation_id("other", "new")
    port_reservations.decide(ledger.database, other_id, other)
    with pytest.raises(ResumeError, match="held by deployment other-app.*next:"):
        resume_deployment(config, ledger, "sample")
    assert paused == []
    assert ledger.get_deployment("sample").state == "paused"
