import json
from dataclasses import replace
from unittest.mock import Mock

import pytest
from app_support import git, seed_fixture, submit_running

from cobox.core.models import parse_timestamp
from cobox.hangar.app import AdapterUnknown, AppContractError
from cobox.hangar.app.results import Ready, Retry
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner, ProvisionError
from cobox.hangar.recovery import deploy_command


@pytest.fixture
def provisioner(config, ledger, app_repo, app_revision, monkeypatch):
    config = replace(config, repository=app_repo, secrets_source=app_repo / "secrets.env")
    (app_repo / "secrets.env").write_text("test")
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Test secrets")
    monkeypatch.setattr(Provisioner, "_prepare_checkout", lambda *args: None)
    monkeypatch.setattr(Provisioner, "_deploy_metadata", lambda *args: (None, None, None))
    return Provisioner(
        config,
        ledger,
        Discovery(config),
        job_submitter=submit_running,
        readiness_timeout=1,
        poll_interval=0,
    )


@pytest.fixture
def readiness_wait(provisioner, ledger, managed, monkeypatch):
    row = managed()
    ledger.set_deployment_state(row.instance, "starting")
    job = submit_running(
        ledger,
        provisioner.config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        unit_name=row.unit_name,
    )
    admitted_at = parse_timestamp(job.admitted_at)
    monkeypatch.setattr("cobox.hangar.readiness.utc_now", lambda: admitted_at)
    clock = [0]
    provisioner.monotonic = lambda: clock[0]
    provisioner.sleep = lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    provisioner.poll_interval = 10
    provisioner.readiness_timeout = 2400
    return row.instance, job.id, clock


def test_retryable_stall_recovers(
    provisioner, ledger, readiness_wait, adapter_overrides, monkeypatch
):
    instance, job_id, clock = readiness_wait
    reason = "image build failed: runtime, worker: registry 500"
    adapter_overrides(retry={"json": {"schema": 1, "retried": ["runtime", "worker"]}})
    retried = []
    retry = provisioner.discovery.retry

    def retry_and_observe(deployment):
        assert ledger.get_deployment(instance).notes == reason
        retried.append(clock[0])
        return retry(deployment)

    monkeypatch.setattr(provisioner.discovery, "retry", retry_and_observe)
    monkeypatch.setattr(
        provisioner.discovery,
        "ready",
        lambda _: (
            Ready({}, "ready")
            if retried
            else Ready({}, "starting", reason=reason, stalled="retryable")
        ),
    )
    assert provisioner._wait_ready(instance, job_id) == ("ready", None)
    assert retried == [30]
    events = ledger.list_events()
    assert [e.message for e in events if e.kind == "deployment.readiness_wait"] == [reason]
    assert ledger.get_deployment(instance).notes is None
    event = next(e for e in events if e.kind == "deployment.retry")
    assert json.loads(event.message) == dict(
        attempt=1, reason=reason, retried=["runtime", "worker"]
    )
    assert ledger.get_job(job_id).slot_released_at is not None


@pytest.mark.parametrize("stalled", ["retryable", "permanent"])
def test_stall_leaves_a_row_no_longer_starting_alone(
    provisioner, ledger, readiness_wait, monkeypatch, stalled
):
    instance, job_id, clock = readiness_wait
    retry = Mock()
    monkeypatch.setattr(provisioner.discovery, "retry", retry)

    def ready(_):
        # Another claim moves the row on while the adapter answers.
        ledger.set_deployment_state(instance, "degraded", notes="destroy failed: test")
        return Ready({}, "starting", reason="image build failed", stalled=stalled)

    monkeypatch.setattr(provisioner.discovery, "ready", ready)
    provisioner.readiness_timeout = 60
    state, reason = provisioner._wait_ready(instance, job_id)
    assert state == "degraded" and reason.startswith("readiness ceiling expired")
    retry.assert_not_called()
    assert ledger.get_deployment(instance).notes == "destroy failed: test"


@pytest.mark.parametrize("clears", [False, True])
def test_persistent_retryable_stall_exhausts_attempts(
    provisioner, ledger, readiness_wait, monkeypatch, clears
):
    instance, job_id, clock = readiness_wait
    retries = []
    reason = "image build failed: worker: registry 500"

    def ready(_):
        if clears and any(when < clock[0] < when + 60 for when in retries):
            return Ready({}, "starting", reason="building")
        return Ready({}, "starting", reason=reason, stalled="retryable")

    def retry(_):
        retries.append(clock[0])
        return Retry({}, ["worker"])

    monkeypatch.setattr(provisioner.discovery, "ready", ready)
    monkeypatch.setattr(provisioner.discovery, "retry", retry)
    state, message = provisioner._wait_ready(instance, job_id)
    assert state == "degraded"
    assert message == (
        f"{reason}; 3 retries did not help; next: "
        f"{deploy_command(provisioner.ledger.get_deployment(instance))}"
    )
    assert retries == [30, 150, 450]
    assert clock[0] == 750 < provisioner.readiness_timeout
    events = [e for e in reversed(ledger.list_events()) if e.kind == "deployment.retry"]
    assert [json.loads(e.message)["attempt"] for e in events] == [1, 2, 3]
    assert ledger.get_job(job_id).slot_released_at is None


def test_stall_clearing_after_last_retry_keeps_waiting(provisioner, readiness_wait, monkeypatch):
    instance, job_id, clock = readiness_wait
    retries = []

    def ready(_):
        if clock[0] >= 900:
            return Ready({}, "ready")
        if len(retries) == 3:
            return Ready({}, "starting", reason="building")
        return Ready({}, "starting", reason="registry 500", stalled="retryable")

    def retry(_):
        retries.append(clock[0])
        return Retry({}, ["runtime"])

    monkeypatch.setattr(provisioner.discovery, "ready", ready)
    monkeypatch.setattr(provisioner.discovery, "retry", retry)
    assert provisioner._wait_ready(instance, job_id) == ("ready", None)
    assert retries == [30, 150, 450]
    assert clock[0] == 900


def test_permanent_stall_fails_immediately(provisioner, readiness_wait, monkeypatch):
    instance, job_id, clock = readiness_wait
    reason = "image build failed: worker: invalid Dockerfile"
    monkeypatch.setattr(
        provisioner.discovery,
        "ready",
        lambda _: Ready({}, "starting", reason=reason, stalled="permanent"),
    )
    retry = Mock(side_effect=AssertionError("permanent failure must not retry"))
    monkeypatch.setattr(provisioner.discovery, "retry", retry)
    assert provisioner._wait_ready(instance, job_id) == (
        "degraded",
        f"{reason}; permanent stall; it will not recover on its own; "
        f"next: {deploy_command(provisioner.ledger.get_deployment(instance))}",
    )
    assert clock[0] == 0
    retry.assert_not_called()


def test_permanent_stall_preserves_failed_fixture_deploy(
    provisioner, ledger, app_repo, adapter_overrides, monkeypatch
):
    fixture = seed_fixture(provisioner.config, ledger, git(app_repo, "rev-parse", "HEAD"))
    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", lambda *a, **kw: None)
    adapter_overrides(
        ready={
            "json": {
                "schema": 1,
                "state": "starting",
                "reason": "invalid Dockerfile",
                "stalled": "permanent",
            }
        }
    )
    result = provisioner.deploy(
        revision="HEAD",
        instance="sample",
        owner="owner",
        ttl="1h",
        checkout=app_repo,
        fixture=fixture.id,
        reuse_decision={},
    )
    row = ledger.get_deployment("sample")
    assert result["deployment"]["state"] == "degraded"
    assert row.fixture_verification == "failed"
    assert row.fixture_verification_reason == row.notes
    assert "invalid Dockerfile" in row.notes
    assert "next: cobox deploy --instance r" in row.notes
    assert "cobox destroy" not in row.notes
    assert ledger.list_jobs()[0].state == "cancelled"
    assert ledger.list_jobs()[0].slot_released_at is None


@pytest.mark.parametrize("override", [{"exit_code": 2}, {"exit_code": 7}, {"json": {"schema": 1}}])
def test_unknown_retry_consumes_attempt_and_keeps_waiting(
    provisioner, ledger, readiness_wait, adapter_overrides, monkeypatch, override
):
    instance, job_id, clock = readiness_wait
    adapter_overrides(retry=override)
    monkeypatch.setattr(
        provisioner.discovery,
        "ready",
        lambda _: (
            Ready({}, "ready")
            if clock[0] >= 40
            else Ready({}, "starting", reason="registry 500", stalled="retryable")
        ),
    )
    assert provisioner._wait_ready(instance, job_id) == ("ready", None)
    events = [e for e in ledger.list_events() if e.kind == "deployment.retry"]
    assert len(events) == 1
    detail = json.loads(events[0].message)
    assert detail["attempt"] == 1
    assert detail["reason"] == "registry 500"
    assert "retried" not in detail
    assert "subcommand=retry" in detail["error"]
    assert not ledger.get_deployment(instance).adapter_unknown


def test_old_adapter_readiness_times_out_with_visible_reason(
    provisioner, ledger, readiness_wait, adapter_overrides, monkeypatch
):
    instance, job_id, clock = readiness_wait
    provisioner.readiness_timeout = 50
    adapter_overrides(ready={"json": {"schema": 1, "state": "starting", "reason": "building"}})
    retry = Mock(side_effect=AssertionError("old ready answers must not retry"))
    monkeypatch.setattr(provisioner.discovery, "retry", retry)
    assert provisioner._wait_ready(instance, job_id) == (
        "degraded",
        f"readiness ceiling expired: building; next: "
        f"{deploy_command(provisioner.ledger.get_deployment(instance))}",
    )
    assert clock[0] == 50
    assert ledger.get_deployment(instance).notes == "building"
    events = [e for e in ledger.list_events() if e.kind == "deployment.readiness_wait"]
    assert [e.message for e in events] == ["building"]
    retry.assert_not_called()


@pytest.mark.parametrize("state", ["starting", "ready", "degraded", "paused", "stopping", "gone"])
def test_readiness_wait_only_updates_starting_rows(ledger, managed, state):
    row = managed()
    ledger.set_deployment_state(row.instance, state, notes="original")
    for reason in ("building", "building", "registry 500", "building"):
        ledger.record_readiness_wait(row.instance, reason)
    events = [e for e in reversed(ledger.list_events()) if e.kind == "deployment.readiness_wait"]
    assert [e.message for e in events] == (
        ["building", "registry 500", "building"] if state == "starting" else []
    )
    assert ledger.get_deployment(row.instance).notes == (
        "building" if state == "starting" else "original"
    )


@pytest.mark.parametrize("fork", [False, True])
@pytest.mark.parametrize("schema", [None, 2, 0])
def test_refusal_before_fork_clone_or_job(provisioner, app_repo, ledger, monkeypatch, schema, fork):
    if schema is None:
        (app_repo / "cobox.yaml").unlink()
    else:
        (app_repo / "cobox.yaml").write_text(f"schema: {schema}")
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Unsupported")
    fork_call = Mock(side_effect=AssertionError("must not fork"))
    monkeypatch.setattr(provisioner, "_fork_checkout", fork_call)
    with pytest.raises(AppContractError) as error:
        provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            source=app_repo,
            create_fork=fork,
            checkout=None if fork else app_repo,
        )
    if schema is None:
        assert "has no cobox.yaml; rebase onto main" in str(error.value)
    else:
        assert f"has schema {schema}; this cobox supports 1" in str(error.value)
    assert not fork_call.called
    assert not ledger.list_jobs()
    assert not ledger.list_deployments()
    assert not ledger.list_leases()


def test_start_job_uses_adapter_argv_and_records_role_maps(provisioner, app_repo, ledger):
    result = provisioner.deploy(
        revision="HEAD", instance="sample", owner="owner", ttl="1h", checkout=app_repo
    )
    deployment = result["deployment"]
    assert deployment["state"] == "ready"
    assert deployment["databases"] == {"product": "fake_sample", "audit": "audit_sample"}
    assert deployment["product_db"] == deployment["databases"]["product"]
    assert deployment["lash_db"] is None
    assert deployment["legacy"] is False
    job = ledger.list_jobs()[0]
    assert json.loads(job.argv)[-3:] == ["start", "--instance", "sample"]
    assert job.slot_released_at is not None


def test_new_attach_summary_names_new_deployment(provisioner, app_repo, ledger, monkeypatch):
    from cobox.fixtures.drift import fixture_drift

    revision = git(app_repo, "rev-parse", "HEAD")
    fixture = seed_fixture(provisioner.config, ledger, revision)
    drift = fixture_drift(
        fixture.as_dict(), revision, app_repo, "planned", state_dir=provisioner.config.state_dir
    )
    monkeypatch.setattr(provisioner, "_fork_checkout", lambda *args: app_repo)
    monkeypatch.setattr("cobox.hangar.provision.clone_fixture_databases", lambda *a, **kw: None)
    result = provisioner.deploy(
        revision=revision,
        instance="sample",
        owner="owner",
        ttl="1h",
        source=app_repo,
        create_fork=True,
        fixture=fixture.id,
        reuse_decision={"fixture": fixture.as_dict(), "fixture_drift": drift},
    )
    assert result["action"] == "attach"
    assert result["deployment"]["state"] == "ready"
    assert result["fixture_drift"]["summary"] == (
        f"Attaching fixture {fixture.id} to new deployment sample ("
        + drift["summary"].split(" (", 1)[1]
    )


@pytest.mark.parametrize("command", ["describe", "fixture attach-state"])
def test_unknown_prestart_answer_never_starts(
    provisioner, ledger, app_repo, monkeypatch, adapter_overrides, command
):
    fixture = seed_fixture(provisioner.config, ledger, git(app_repo, "rev-parse", "HEAD"))
    adapter_overrides(**{command: {"exit_code": 7}})
    clones = []
    monkeypatch.setattr(
        "cobox.hangar.provision.clone_fixture_databases", lambda *args, **kw: clones.append(args)
    )
    dropped = []
    monkeypatch.setattr(
        "cobox.hangar.provision.drop_clone_databases", lambda names, **kw: dropped.extend(names)
    )
    # The fixture preflight itself is known and compatible.
    with pytest.raises(ProvisionError):
        provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            checkout=app_repo,
            fixture=fixture.id,
            reuse_decision={},
        )
    assert not ledger.list_jobs()
    assert bool(clones) == (command == "fixture attach-state")
    assert bool(dropped) == bool(clones)


def test_unknown_ready_keeps_recorded_state(provisioner, ledger, app_repo, adapter_overrides):
    adapter_overrides(ready={"exit_code": 7})
    result = provisioner.deploy(
        revision="HEAD", instance="sample", owner="owner", ttl="1h", checkout=app_repo
    )
    assert result["deployment"]["state"] == "starting"
    assert ledger.get_deployment("sample").adapter_unknown
    assert ledger.list_jobs()[0].slot_released_at is None


@pytest.mark.parametrize("old_claim", [False, True])
def test_completed_deploy_clears_unit_and_observes_starting_then_degraded(
    provisioner, ledger, app_repo, adapter_overrides, monkeypatch, old_claim
):
    result = provisioner.deploy(
        revision="HEAD",
        instance="sample",
        owner="owner",
        ttl="1h",
        checkout=app_repo,
        deploy_unit_name="completed-deploy",
    )
    assert result["deployment"]["state"] == "ready"
    assert result["deployment"]["deploy_unit_name"] is None
    monkeypatch.setattr(provisioner.discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda _config, ns: True)
    if old_claim:
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET deploy_unit_name='completed-deploy'")
        provisioner.discovery.reconcile(ledger)
        assert ledger.get_deployment("sample").deploy_unit_name is None
    monkeypatch.setattr(
        provisioner.discovery,
        "_unit_running",
        Mock(
            side_effect=AssertionError(
                "a completed deploy unit must not suppress readiness observations"
            )
        ),
    )
    for state in ["starting", "degraded"]:
        adapter_overrides(ready={"json": {"schema": 1, "state": state, "reason": "app answer"}})
        provisioner.discovery.reconcile(ledger)
        assert ledger.get_deployment("sample").state == state
    assert ledger.get_lease(result["lease"]["id"]).released_at is None


@pytest.mark.parametrize("protected", [True, False])
def test_destroy_protection_and_unknown_stop_keep_resources(
    provisioner, ledger, managed, adapter_overrides, monkeypatch, protected
):
    current = managed(protected=protected)
    lease = ledger.create_lease(current.instance, "owner", "1h")
    adapter_overrides(stop={"exit_code": 7})
    removed = Mock()
    monkeypatch.setattr(provisioner, "_remove_fork", removed)
    monkeypatch.setattr("cobox.core.units.stop", lambda unit, **kw: None)
    with pytest.raises((ProvisionError, AppContractError)):
        provisioner.destroy(current.instance)
    assert not removed.called
    assert ledger.get_lease(lease.id).released_at is None
    assert ledger.get_deployment(current.instance).state == ("ready" if protected else "degraded")


@pytest.mark.parametrize("keep_data", [False, True])
def test_failed_app_cleanup_names_destroy_retry_and_keeps_its_context(
    provisioner, ledger, managed, adapter_overrides, monkeypatch, keep_data
):
    row = managed()
    lease = ledger.create_lease(row.instance, "owner", "1h")
    removed = Mock()
    monkeypatch.setattr(provisioner, "_remove_fork", removed)
    monkeypatch.setattr("cobox.core.units.stop", lambda *a, **kw: None)
    adapter_overrides(stop={"exit_code": 7, "stderr": "external cleanup timed out"})
    command = f"cobox destroy {row.instance}" + (" --keep-data" if keep_data else "")

    with pytest.raises(ProvisionError) as raised:
        provisioner.destroy(row.instance, keep_data=keep_data)
    assert str(raised.value).startswith("cleanup incomplete:")
    assert "external cleanup timed out" in str(raised.value)
    assert f"next: {command}; adapter detail:" in str(raised.value)
    assert not removed.called
    assert ledger.get_lease(lease.id).released_at is None
    failed = ledger.get_deployment(row.instance)
    assert failed.state == "degraded" and failed.uid == row.uid
    assert "stop" in failed.adapter_unknown_sources

    adapter_overrides(stop={})
    result = provisioner.destroy(row.instance, keep_data=keep_data)
    assert result["state"] == "gone" and result["keep_data"] == keep_data
    assert ledger.get_lease(lease.id).released_at is not None
    removed.assert_called_once()


@pytest.mark.parametrize("keep_data", [False, True])
def test_gone_fork_stop_failure_preserves_its_retry_context(
    provisioner, ledger, managed, adapter_overrides, monkeypatch, keep_data
):
    row = managed()
    row = ledger.set_deployment_state(row.instance, "gone", keep_data=keep_data)
    removed = Mock()
    monkeypatch.setattr(provisioner, "_remove_fork", removed)
    adapter_overrides(stop={"exit_code": 7, "stderr": "external cleanup timed out"})
    command = f"cobox destroy {row.instance}" + (" --keep-data" if keep_data else "")
    with pytest.raises(ProvisionError, match="cleanup incomplete:") as raised:
        provisioner._destroy_gone_fork(row)
    assert f"next: {command}; adapter detail:" in str(raised.value)
    assert ledger.get_deployment(row.instance).state == "gone"
    assert "stop" in ledger.get_deployment(row.instance).adapter_unknown_sources
    removed.assert_not_called()

    adapter_overrides(stop={})
    provisioner._destroy_gone_fork(row)
    removed.assert_called_once_with(row.instance, row.app, expected=row)


def test_destroy_missing_fork_never_uses_other_checkout(
    provisioner, managed, ledger, app_repo, tmp_path
):
    current = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET checkout_path=? WHERE instance=?",
            (str(tmp_path / "gone"), current.instance),
        )
    with pytest.raises(AppContractError, match="cobox forget sample"):
        provisioner.destroy(current.instance)
    assert ledger.get_deployment(current.instance).state == "ready"


@pytest.mark.parametrize("command", ["fixture check-attached", "fixture verify"])
def test_unknown_verification_never_writes_receipt(
    provisioner, managed, ledger, app_repo, app_revision, adapter_overrides, command
):
    from cobox.fixtures.identity import IngestionIdentity

    fixture = seed_fixture(provisioner.config, ledger, app_revision, provenance="capture")
    current = managed(fixture_id=fixture.id)
    adapter_overrides(**{command: {"exit_code": 7}})
    with pytest.raises(AdapterUnknown):
        provisioner._verify_attached_fixture(
            fixture.id,
            app_repo,
            current.instance,
            IngestionIdentity(app_revision, "fake:abc", "MISSING"),
        )
    assert provisioner.receipt_store.list(fixture.id) == []


@pytest.mark.parametrize("status", ["failed", "unchecked", "passed"])
def test_attached_answers_control_receipt(
    provisioner, managed, ledger, app_repo, app_revision, adapter_overrides, status
):
    from cobox.fixtures.identity import IngestionIdentity

    fixture = seed_fixture(provisioner.config, ledger, app_revision)
    current = managed(fixture_id=fixture.id)
    adapter_overrides(
        **{
            "fixture check-attached": {
                "json": {
                    "schema": 1,
                    "status": status,
                    "reason": "app evidence",
                    "checks": {"count": 3},
                },
                "stderr": "count check: expected 3, found 0\n",
            }
        }
    )
    identity = IngestionIdentity(app_revision, "fake:abc", "MISSING")
    if status == "failed":
        with pytest.raises(ProvisionError, match="app evidence; stderr tail: .*found 0"):
            provisioner._verify_attached_fixture(fixture.id, app_repo, current.instance, identity)
    else:
        provisioner._verify_attached_fixture(fixture.id, app_repo, current.instance, identity)
    assert provisioner.receipt_store.list(fixture.id)[0].result == (
        "failed" if status == "failed" else "ok"
    )
    if status == "unchecked":
        assert any(event.kind == "fixture.verify.unchecked" for event in ledger.list_events())


def test_fork_records_configured_tool_and_generic_supervisor_name(
    provisioner, app_repo, monkeypatch
):
    provisioner.config = replace(provisioner.config, fork_tool="custom-forks")
    monkeypatch.setattr(provisioner, "_fork_checkout", lambda *args: app_repo)
    result = provisioner.deploy(
        revision="HEAD",
        instance="custom",
        owner="owner",
        ttl="1h",
        create_fork=True,
        source=app_repo,
    )
    assert result["deployment"]["fork_tool"] == "custom-forks"
    assert result["deployment"]["unit_name"].startswith("cobox-supervisor-custom-")


def test_artifact_copy_omits_snapshots_but_keeps_app_artifacts(
    provisioner, app_repo, ledger, managed
):
    managed()
    from pathlib import Path

    fixture = seed_fixture(provisioner.config, ledger, git(app_repo, "rev-parse", "HEAD"))
    artifacts = Path(fixture.artifacts_dir)
    (artifacts / "qdrant-0.snapshot").write_bytes(b"large collection")
    (artifacts / "qdrant-0-shard-7.snapshot").write_bytes(b"large shard")
    (artifacts / "qdrant.json").write_text("{}")
    state = provisioner._copy_fixture_artifacts(fixture.id, "sample", app_repo)
    copied = Path(state).parent
    assert (copied / "qdrant.json").read_text() == "{}"
    assert (copied / "receipt.json").is_file()
    assert not list(copied.rglob("*.snapshot"))


def test_gone_caller_checkout_hands_its_marker_to_new_incarnation(
    provisioner, ledger, managed, app_repo
):
    from cobox.core.ownership import marker_path

    row = managed(fork_created=False)
    marker = marker_path(app_repo)
    assert marker.exists()
    assert provisioner.destroy(row.instance)["state"] == "gone"
    assert app_repo.is_dir() and marker.exists()
    result = provisioner.deploy(
        revision="HEAD", instance=row.instance, owner="owner", ttl="1h", checkout=app_repo
    )
    assert result["deployment"]["uid"] != row.uid
    assert json.loads(marker.read_text())["deployment"] == result["deployment"]["uid"]


def test_failed_before_start_releases_namespace_and_name(
    provisioner, ledger, app_repo, app_revision, monkeypatch
):
    import os
    from pathlib import Path

    from cobox.core.ledger import LedgerError
    from cobox.fixtures.manager import FixtureError

    namespace = Path(os.environ["TEST_NAMESPACES"]) / "fake-retry"
    failed = False
    original = ledger.create_cobox_deployment

    def register(*args, **kwargs):
        nonlocal failed
        assert namespace.exists()
        if not failed:
            failed = True
            raise FixtureError("failed before start")
        return original(*args, **kwargs)

    monkeypatch.setattr(ledger, "create_cobox_deployment", register)
    request = dict(
        instance="retry", revision=app_revision, owner="owner", checkout=app_repo, ttl="1h"
    )
    with pytest.raises(ProvisionError, match="failed before start"):
        provisioner.deploy(**request)
    assert not namespace.exists()
    with pytest.raises(LedgerError, match="does not exist"):
        ledger.get_deployment("retry")
    assert provisioner.deploy(**request)["deployment"]["instance"] == "retry"


@pytest.mark.parametrize("stamp", ["unstamped", "foreign", "old-incarnation"])
def test_refused_namespace_create_recovers_without_deleting_it(
    provisioner, ledger, app_repo, app_revision, monkeypatch, stamp
):
    import os
    from pathlib import Path

    from cobox.core import ownership
    from cobox.core.ledger import LedgerError

    namespace = Path(os.environ["TEST_NAMESPACES"]) / "fake-retry"
    labels = (
        {}
        if stamp == "unstamped"
        else {
            ownership.DAEMON_LABEL: "s999" if stamp == "foreign" else "box",
            ownership.DEPLOYMENT_LABEL: "previous-uid",
        }
    )
    resource = json.dumps({"metadata": {"labels": labels}})
    namespace.write_text(resource)
    create = ownership.create_namespace

    def killed(config, row, name, **kwargs):
        try:
            create(config, row, name, **kwargs)
        except ownership.NotOwned:
            raise SystemExit("worker died after refused create") from None
        pytest.fail("foreign namespace create succeeded")

    monkeypatch.setattr(ownership, "create_namespace", killed)
    monkeypatch.setattr(provisioner, "_fork_checkout", lambda *a: app_repo)
    removed = []
    monkeypatch.setattr(
        Provisioner, "_remove_fork", lambda self, *args, **kwargs: removed.append(args)
    )
    with pytest.raises(SystemExit, match="worker died"):
        provisioner.deploy(
            revision=app_revision,
            instance="retry",
            owner="owner",
            ttl="1h",
            create_fork=True,
            source=app_repo,
            deploy_unit_name="worker",
        )
    with ledger.database.transaction() as connection:
        # Deploy records the namespace before creating it.
        assert (
            connection.execute("SELECT count(*) FROM deployment_provision_namespace").fetchone()[0]
            == 1
        )
        connection.execute("UPDATE deployment SET created_at='2000-01-01T00:00:00Z'")
    monkeypatch.setattr(Discovery, "_unit_running", lambda *a: False)
    provisioner.discovery.reconcile_deploy_requests(ledger)
    assert removed == [("retry", "fakeapp")]
    assert namespace.read_text() == resource
    with pytest.raises(LedgerError, match="does not exist"):
        ledger.get_deployment("retry")


def test_worker_dying_after_namespace_create_lets_recovery_free_the_name(
    provisioner, ledger, app_repo, app_revision, monkeypatch
):
    import os
    from pathlib import Path

    from cobox.core import ownership
    from cobox.core.ledger import LedgerError

    namespace = Path(os.environ["TEST_NAMESPACES"]) / "fake-retry"
    create = ownership.create_namespace

    def killed(config, row, name, **kwargs):
        create(config, row, name, **kwargs)
        raise SystemExit("worker died after creating the namespace")

    monkeypatch.setattr(ownership, "create_namespace", killed)
    monkeypatch.setattr(provisioner, "_fork_checkout", lambda *a: app_repo)
    # Removing the fork removes its marker with it.
    monkeypatch.setattr(
        Provisioner,
        "_remove_fork",
        lambda self, *args, **kwargs: ownership.marker_path(app_repo).unlink(missing_ok=True),
    )
    request = dict(
        revision=app_revision,
        instance="retry",
        owner="owner",
        ttl="1h",
        create_fork=True,
        source=app_repo,
        deploy_unit_name="worker",
    )
    with pytest.raises(SystemExit, match="worker died"):
        provisioner.deploy(**request)
    assert namespace.exists()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET created_at='2000-01-01T00:00:00Z'")
    monkeypatch.setattr(Discovery, "_unit_running", lambda *a: False)
    provisioner.discovery.reconcile_deploy_requests(ledger)
    assert not namespace.exists()
    with pytest.raises(LedgerError, match="does not exist"):
        ledger.get_deployment("retry")
    monkeypatch.setattr(ownership, "create_namespace", create)
    assert provisioner.deploy(**request)["deployment"]["instance"] == "retry"


def _admitted_at(ledger, provisioner, instance, clock, admitted_at, monkeypatch):
    """A start job queued until just before admitted_at, then launching, then running."""
    job = ledger.create_job(
        "queued-start",
        "build",
        "owner",
        ["start"],
        cwd=None,
        env_keys=[],
        unit_name=ledger.get_deployment(instance).unit_name,
        log_path=str(provisioner.config.state_dir / "queued-start.log"),
        deployment_instance=instance,
        detach=True,
    )
    get_job = ledger.get_job

    def admit_late(job_id):
        state = get_job(job_id).state
        if clock[0] >= admitted_at - 10 and state == "queued":
            ledger.mark_job_launching(job_id)
        elif clock[0] >= admitted_at and state == "launching":
            ledger.mark_job_running(job_id)
        return get_job(job_id)

    monkeypatch.setattr(ledger, "get_job", admit_late)
    return job.id


def test_build_slot_wait_does_not_count_against_readiness(
    provisioner, ledger, readiness_wait, monkeypatch
):
    instance, _, clock = readiness_wait
    provisioner.readiness_timeout = 120
    admitted_at = provisioner.readiness_timeout + 60
    job_id = _admitted_at(ledger, provisioner, instance, clock, admitted_at, monkeypatch)

    def ready(_):
        assert clock[0] >= admitted_at
        if clock[0] >= admitted_at + 30:
            return Ready({}, "ready")
        return Ready({}, "starting", reason="building")

    monkeypatch.setattr(provisioner.discovery, "ready", ready)
    assert provisioner._wait_ready(instance, job_id) == ("ready", None)
    assert clock[0] == admitted_at + 30
    events = [e for e in reversed(ledger.list_events()) if e.kind == "deployment.readiness_wait"]
    assert [e.message for e in events] == ["building"]


def test_readiness_deadline_counts_from_admission(provisioner, ledger, readiness_wait, monkeypatch):
    instance, _, clock = readiness_wait
    provisioner.readiness_timeout = 120
    admitted_at = 60
    job_id = _admitted_at(ledger, provisioner, instance, clock, admitted_at, monkeypatch)
    monkeypatch.setattr(
        provisioner.discovery, "ready", lambda _: Ready({}, "starting", reason="building")
    )
    assert provisioner._wait_ready(instance, job_id) == (
        "degraded",
        f"readiness ceiling expired: building; next: "
        f"{deploy_command(provisioner.ledger.get_deployment(instance))}",
    )
    assert clock[0] == admitted_at - 10 + provisioner.readiness_timeout


def test_cancelling_a_queued_start_job_ends_the_wait(
    provisioner, ledger, readiness_wait, monkeypatch
):
    instance, _, clock = readiness_wait
    provisioner.readiness_timeout = 120
    job_id = _admitted_at(ledger, provisioner, instance, clock, float("inf"), monkeypatch)
    sleep = provisioner.sleep

    def cancel_later(seconds):
        sleep(seconds)
        if clock[0] >= 2 * provisioner.readiness_timeout:
            ledger.finish_job(job_id, "cancelled", error="deployment destroyed by request")

    monkeypatch.setattr(provisioner, "sleep", cancel_later)
    monkeypatch.setattr(
        provisioner.discovery, "ready", Mock(side_effect=AssertionError("job never ran"))
    )
    state, reason = provisioner._wait_ready(instance, job_id)
    assert state == "degraded"
    assert reason.startswith("start job exited: ") and " cancelled " in reason
    assert clock[0] == 2 * provisioner.readiness_timeout


@pytest.mark.parametrize("stopped", ["killed", "unit gone"])
def test_destroy_records_why_it_stops_the_supervisor_before_a_poll_sees_it_exit(
    provisioner, ledger, managed, monkeypatch, stopped
):
    """A poll racing destroy's unit stop sees the job cancelled by Cobox, not failed."""
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.tower.jobs import JobManager

    row = managed()
    job = submit_running(
        ledger,
        provisioner.config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        unit_name=row.unit_name,
    )
    manager = JobManager(ledger, provisioner.config, hooks=DeploymentHooks(ledger))
    # A unit whose main process was killed reports signal 15.
    status = {"ActiveState": "failed", "ExecMainStatus": "15", "ExecMainCode": "2"}
    monkeypatch.setattr(
        manager, "_unit_status", lambda _unit: status if stopped == "killed" else None
    )

    def stop(unit, **kwargs):
        assert unit == row.unit_name
        kwargs.get("before_stop", lambda: None)()
        manager._poll_running_jobs()

    monkeypatch.setattr("cobox.core.units.stop", stop)
    monkeypatch.setattr(provisioner, "_remove_fork", Mock())
    provisioner.destroy(row.instance)
    ended = ledger.get_job(job.id)
    assert ended.state == "cancelled"
    assert ended.error == "deployment destroyed by request"
    assert not any(event.kind == "job.failed" for event in ledger.list_events())
    stopping = [event for event in ledger.list_events() if event.kind == "job.stopping"]
    assert [(event.subject, event.message) for event in stopping] == [
        (job.id, "deployment destroyed by request")
    ]


def test_failed_destroy_stop_keeps_the_start_job_real_exit(
    provisioner, ledger, managed, monkeypatch
):
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.tower.jobs import JobManager

    row = managed()
    job = submit_running(
        ledger,
        provisioner.config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        unit_name=row.unit_name,
    )

    def stop(unit, **kwargs):
        kwargs["before_stop"]()
        raise RuntimeError("Failed to stop unit: Access denied")

    monkeypatch.setattr("cobox.core.units.stop", stop)
    with pytest.raises(ProvisionError, match="Access denied"):
        provisioner.destroy(row.instance)
    assert ledger.get_job(job.id).state == "running"
    assert ledger.job_stop_reason(job.id) is None
    manager = JobManager(ledger, provisioner.config, hooks=DeploymentHooks(ledger))
    assert manager._record_exit(ledger.get_job(job.id), 0).state == "succeeded"
    kinds = [event.kind for event in reversed(ledger.list_events()) if event.subject == job.id]
    assert kinds[-3:] == ["job.stopping", "job.stop_failed", "job.succeeded"]


def test_destroy_before_describe_records_why_it_stops_the_start_job(
    provisioner, ledger, managed, monkeypatch
):
    """A deploy that failed before describe still has its start job recorded as stopped."""
    from cobox.hangar.hooks import DeploymentHooks
    from cobox.tower.jobs import JobManager

    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET namespace='', state='degraded', deploy_unit_name=? "
            "WHERE instance=?",
            (f"cobox-deploy-{row.instance}", row.instance),
        )
    job = submit_running(
        ledger,
        provisioner.config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        unit_name=row.unit_name,
    )
    manager = JobManager(ledger, provisioner.config, hooks=DeploymentHooks(ledger))
    killed = {"ActiveState": "failed", "ExecMainStatus": "15", "ExecMainCode": "2"}
    stopped = []
    monkeypatch.setattr(
        manager,
        "_unit_status",
        lambda unit: killed if unit in stopped else {"ActiveState": "active", "MainPID": "1"},
    )

    def stop(unit, **kwargs):
        stopped.append(unit)
        kwargs.get("before_stop", lambda: None)()
        manager._poll_running_jobs()

    monkeypatch.setattr("cobox.core.units.stop", stop)
    monkeypatch.setattr(provisioner, "_cleanup_unstarted_resources", Mock())
    result = provisioner._destroy(row.instance, reason="deployment destroyed by GC: test rule")
    assert result["state"] == "gone" and result["notes"] == "destroyed before describe"
    assert sorted(stopped) == sorted([row.unit_name, f"cobox-deploy-{row.instance}"])
    ended = ledger.get_job(job.id)
    assert (ended.state, ended.error) == ("cancelled", "deployment destroyed by GC: test rule")
    stopping = [(e.subject, e.message) for e in ledger.list_events() if e.kind == "job.stopping"]
    assert stopping == [(job.id, "deployment destroyed by GC: test rule")]


def test_worker_final_write_failure_keeps_ready_deployment_and_lease(
    provisioner, ledger, app_repo, monkeypatch
):
    from test_attempts import begin

    from cobox.core import attempts
    from cobox.hangar.deploy import run

    with attempts.bound(ledger.database, begin(ledger.database)):
        deployment = ledger.create_cobox_deployment(
            "sample",
            str(app_repo),
            "owner",
            revision=git(app_repo, "rev-parse", "HEAD"),
            unit_name="cobox-start-sample",
            deploy_unit_name="worker",
            app="fakeapp",
        )
    lease = ledger.create_lease(deployment.instance, "owner", "1h")
    payload = dict(
        instance="sample",
        rev=git(app_repo, "rev-parse", "HEAD"),
        fork=False,
        unit_name="worker",
        lease_id=lease.id,
        attempt_id="attempt",
        owner="owner",
        ttl="1h",
        checkout=str(app_repo),
    )
    with monkeypatch.context() as broken:
        broken.setattr(attempts, "finish", Mock(side_effect=RuntimeError("write failed")))
        assert run(json.dumps(payload), provisioner, ledger) == 0
    assert ledger.get_deployment("sample").state == "ready"
    assert ledger.get_lease(lease.id).released_at is None
    from cobox.attempts import recover

    recover(ledger)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["outcome"] == "succeeded"


@pytest.mark.parametrize("resolved", ["ready", "degraded"])
def test_unknown_worker_result_settles_from_discovery(
    provisioner, ledger, app_repo, adapter_overrides, monkeypatch, resolved
):
    from test_attempts import begin

    from cobox.attempts import recover
    from cobox.core import attempts
    from cobox.hangar.deploy import run

    with attempts.bound(ledger.database, begin(ledger.database)):
        deployment = ledger.create_cobox_deployment(
            "sample",
            str(app_repo),
            "owner",
            revision=git(app_repo, "rev-parse", "HEAD"),
            unit_name="cobox-start-sample",
            deploy_unit_name="worker",
            app="fakeapp",
        )
    lease = ledger.create_lease(deployment.instance, "owner", "1h")
    payload = dict(
        instance="sample",
        rev=git(app_repo, "rev-parse", "HEAD"),
        fork=False,
        unit_name="worker",
        lease_id=lease.id,
        attempt_id="attempt",
        owner="owner",
        ttl="1h",
        checkout=str(app_repo),
    )
    adapter_overrides(ready={"exit_code": 7, "stderr": "private stderr"})

    def interrupted_wait(instance, _job_id):
        # Lose the worker on an unknown probe before a ceiling verdict stops the start.
        return provisioner.discovery.ready(ledger.get_deployment(instance)).state, None

    monkeypatch.setattr(provisioner, "_wait_ready", interrupted_wait)
    assert run(json.dumps(payload), provisioner, ledger) == 1
    assert ledger.get_deployment("sample").adapter_unknown
    assert ledger.get_deployment("sample").readiness_failure is None
    assert ledger.get_lease(lease.id).released_at is None
    recover(ledger)
    attempts.flush(ledger.database)
    assert attempts.get(ledger.database, "attempt")["finished_at"] is None
    if resolved == "ready":
        adapter_overrides()
    else:
        adapter_overrides(ready={"json": {"schema": 1, "state": "degraded", "reason": "failed"}})
    monkeypatch.setattr(provisioner.discovery, "discover_deployments", lambda: [])
    monkeypatch.setattr("cobox.core.runtimes.namespace_exists", lambda _config, _ns: True)
    monkeypatch.setattr(provisioner.discovery, "_unit_running", lambda _unit: False)
    provisioner.discovery.reconcile(ledger)
    recover(ledger)
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == ("succeeded" if resolved == "ready" else "failed")
    assert record["result_state"] == resolved
    assert "private stderr" not in str(record)


def test_worker_records_real_failure_when_unstarted_claim_is_removed(
    provisioner, ledger, app_repo, monkeypatch
):
    from test_attempts import begin

    from cobox.core import attempts
    from cobox.hangar.deploy import run

    with attempts.bound(ledger.database, begin(ledger.database)):
        deployment = ledger.create_cobox_deployment(
            "sample",
            "",
            "owner",
            revision="revision",
            unit_name="cobox-start-sample",
            deploy_unit_name="worker",
            app="fakeapp",
        )
    lease = ledger.create_lease(deployment.instance, "owner", "1h")

    def fail(**_kwargs):
        ledger.fail_unstarted_deployment("sample", "worker")
        raise RuntimeError("checkout failed: disk full")

    monkeypatch.setattr(provisioner, "deploy", fail)
    payload = dict(
        instance="sample",
        rev="revision",
        fork=True,
        unit_name="worker",
        lease_id=lease.id,
        attempt_id="attempt",
        owner="owner",
        ttl="1h",
        source=str(app_repo),
    )
    assert run(json.dumps(payload), provisioner, ledger) == 1
    record = attempts.get(ledger.database, "attempt")
    assert record["outcome"] == "failed" and record["reason"] == "checkout failed: disk full"
    assert record["next_command"] == "cobox events" and record["finished_at"]
