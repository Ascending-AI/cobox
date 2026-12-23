"""Supervisor truth, recovery eligibility and effect-time fencing for ADR 0018."""

import json
import multiprocessing
import shlex
import signal
from dataclasses import replace
from datetime import timedelta

import pytest
from app_support import seed_fixture, submit_running

from cobox.cli import parser as build_parser
from cobox.core import daemon_leases, ownership, port_reservations, supervisor, units
from cobox.core.models import timestamp, utc_now
from cobox.hangar import recovery
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner
from cobox.hangar.reuse import ReuseBlocked
from cobox.tower.jobs import JobManager


def test_listing_tolerates_concurrent_cleanup_of_unstarted_deployment(ledger, monkeypatch):
    ledger.create_cobox_deployment(
        "sample", "", "owner", revision=None, unit_name=None, app="fakeapp", app_contract=1
    )
    original = ledger.list_deployments
    snapshots = []

    def listed():
        rows = original()
        if not snapshots:
            assert rows[0]["instance"] == "sample"
            cleanup = multiprocessing.get_context("fork").Process(
                target=ledger.fail_unstarted_deployment, args=("sample", None)
            )
            cleanup.start()
            cleanup.join(10)
            assert cleanup.exitcode == 0
        snapshots.append(rows)
        return rows

    monkeypatch.setattr(ledger, "list_deployments", listed)
    assert supervisor.observed_deployments(ledger) == []
    assert len(snapshots) == 2 and snapshots[-1] == []


@pytest.fixture
def recovery_case(config, ledger, managed, app_repo, adapter_overrides, monkeypatch):
    config = replace(config, repository=app_repo)
    ledger.config = config
    row = managed()
    ledger.record_app_description(
        row.instance, in_checkout(app_repo, config).describe(row.instance)
    )
    port_reservations.require(ledger, config, row.instance)
    # A ledger unit name is history; the manager observes it absent.
    monkeypatch.setattr(units, "show_properties", lambda *a, **k: "LoadState=not-found")
    adapter_overrides(
        ready={
            "json": dict(
                schema=1,
                state="degraded",
                reason="not serving",
                configuration_fingerprint="sha256:fake",
                configuration_default=True,
            )
        }
    )
    row = ledger.set_deployment_state(row.instance, "degraded")
    return config, ledger, row


def check(case, **options):
    config, ledger, row = case
    return recovery.check(
        config,
        ledger,
        ledger.get_deployment(row.instance),
        **(
            dict(
                owner="owner",
                revision=row.revision,
                fixture_id=row.fixture_id,
                build_mode=row.build_mode,
            )
            | options
        ),
    )


@pytest.mark.parametrize(
    "answer,expected",
    [
        ("LoadState=loaded\nActiveState=active\nMainPID=77", "attached"),
        ("LoadState=not-found", "detached"),
        ("LoadState=loaded\nActiveState=inactive", "detached"),
        ("LoadState=loaded", "unknown"),
        ("", "unknown"),
    ],
)
def test_attachment_requires_systemd(config, ledger, managed, monkeypatch, answer, expected):
    row = managed()
    monkeypatch.setattr(units, "show_properties", lambda *a, **k: answer)
    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda *_: ownership.Stamp({"daemon": config.require_daemon_id(), "deployment": row.uid}),
    )
    state, reason = supervisor.observe(ledger, row)
    current = ledger.get_deployment(row.instance)
    assert state == current.supervisor_state == expected
    assert current.state == "ready"
    assert current.supervisor_attached == (expected == "attached")
    assert current.supervisor_pid == (77 if expected == "attached" else None)
    assert reason and current.supervisor_checked_at


@pytest.mark.parametrize(
    "stamp",
    [
        ownership.Stamp({}),
        ownership.Stamp(error="unreadable"),
        ownership.Stamp({"daemon": "foreign"}),
    ],
)
def test_missing_or_foreign_metadata_is_unknown(config, ledger, managed, monkeypatch, stamp):
    row = managed()
    monkeypatch.setattr(
        units, "show_properties", lambda *a, **k: "LoadState=loaded\nActiveState=active"
    )
    monkeypatch.setattr(units, "read_stamp", lambda *_: stamp)
    assert supervisor.observe(ledger, row)[0] == "unknown"
    with pytest.raises(ownership.NotOwned):
        units.check_stop(row.unit_name, config=config, deployment=row, ledger=ledger)


def test_changed_boot_proves_loss_and_preserves_state(config, ledger, managed, monkeypatch):
    row = managed()
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["sleep", "100"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    assert job.boot_id == daemon_leases.boot_id()
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "another-boot")
    monkeypatch.setattr(units, "show_properties", lambda *a, **k: "LoadState=not-found")
    state, reason = supervisor.observe(ledger, row)
    assert state == "detached" and "boot changed" in reason
    assert ledger.get_deployment(row.instance).state == "ready"
    assert ledger.get_deployment(row.instance).readiness_checked_at
    assert supervisor.present(ledger.get_deployment(row.instance))["readiness_age_seconds"] >= 0


@pytest.mark.parametrize("served", [False, True])
@pytest.mark.parametrize("exit_kind", ["signal", "missing", "reboot"])
def test_supervisor_end_verdict(config, ledger, managed, monkeypatch, served, exit_kind):
    row = managed()
    if not served:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET state='starting',ready_at=NULL WHERE instance=?",
                (row.instance,),
            )
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["sleep", "100"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    if served:
        ledger.release_job_slot(job.id)
        job = ledger.get_job(job.id)
    from cobox.hangar.hooks import DeploymentHooks

    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    if exit_kind == "signal":
        manager._record_exit(job, 9, killed_by=signal.SIGKILL)
    elif exit_kind == "missing":
        manager._record_lost_unit(job, "unit disappeared")
    else:
        monkeypatch.setattr(daemon_leases, "boot_id", lambda: "new-boot")
        assert manager._changed_boot(job)
    ended = ledger.get_job(job.id)
    assert ended.state == ("succeeded" if served else "failed")
    assert ended.slot_released_at or ended.finished_at
    current = ledger.get_deployment(row.instance)
    assert current.state == ("ready" if served else "degraded")
    if not served:
        assert current.readiness_failure and "next: cobox deploy" in current.readiness_failure
    else:
        assert ended.end_reason == "supervisor_stopped"


def test_recovery_checks_app_answer_and_keeps_data(recovery_case):
    config, ledger, row = recovery_case
    check(recovery_case)
    current = ledger.get_deployment(row.instance)
    assert current.owner == row.owner and current.databases == row.databases
    assert current.fixture_id == row.fixture_id
    assert current.supervisor_state == "detached"
    assert any(event.kind == "deployment.recover_decision" for event in ledger.list_events(100))


@pytest.mark.parametrize(
    "problem",
    [
        "ready",
        "unknown-ready",
        "unknown-check",
        "unsafe",
        "config",
        "revision",
        "foreign-fork",
        "adopted",
        "unfinished-fixture",
        "lease",
        "queued",
        "running",
        "protected",
        "attached",
        "unknown",
        "port",
    ],
)
def test_recovery_refuses_every_gate(recovery_case, adapter_overrides, monkeypatch, problem):
    config, ledger, row = recovery_case
    if problem in {"ready", "unknown-ready", "unknown-check", "unsafe", "config"}:
        commands = {
            "ready": {
                "json": dict(
                    schema=1,
                    state="degraded",
                    configuration_default=True,
                    configuration_fingerprint="sha256:fake",
                )
            }
        }
        if problem == "ready":
            commands["ready"]["json"]["state"] = "ready"
        if problem == "unknown-ready":
            commands["ready"] = {"exit_code": 2}
        if problem == "unknown-check":
            commands["recover check"] = {"exit_code": 2}
        if problem == "unsafe":
            commands["recover check"] = {
                "json": dict(
                    schema=1, allowed=False, reason="initialization cannot replay", evidence={}
                )
            }
        if problem == "config":
            commands["ready"]["json"]["configuration_fingerprint"] = "changed"
        adapter_overrides(**commands)
    elif problem in {"revision", "adopted", "unfinished-fixture", "protected"}:
        update = {
            "revision": "checkout_revision='wrong'",
            "adopted": "fork_created=0",
            "unfinished-fixture": "fixture_id='incomplete',fixture_verification=NULL",
            "protected": "protected=1",
        }[problem]
        with ledger.database.transaction() as connection:
            connection.execute(f"UPDATE deployment SET {update} WHERE instance=?", (row.instance,))
        if problem == "protected":
            ledger.config = replace(config, protected=(row.instance,))
    elif problem == "foreign-fork":
        monkeypatch.setattr(
            ownership,
            "check_fork",
            lambda *a, **k: (_ for _ in ()).throw(ownership.NotOwned("foreign fork")),
        )
    elif problem == "lease":
        ledger.create_lease(row.instance, "teammate", "1h", "using retained data")
    elif problem in {"queued", "running"}:
        job = submit_running(
            ledger,
            config,
            job_class="other",
            owner="teammate",
            argv=["true"],
            deployment_instance=row.instance,
        )
        if problem == "queued":
            with ledger.database.transaction() as connection:
                connection.execute("UPDATE job SET state='queued' WHERE id=?", (job.id,))
    elif problem in {"attached", "unknown"}:
        monkeypatch.setattr(
            units,
            "show_properties",
            lambda *a, **k: "LoadState=loaded\nActiveState=active" if problem == "attached" else "",
        )
        monkeypatch.setattr(
            units,
            "read_stamp",
            lambda *_: ownership.Stamp(
                {"daemon": config.require_daemon_id(), "deployment": row.uid}
            ),
        )
    elif problem == "port":
        monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: {12345})
    with pytest.raises((recovery.RecoveryRefused, ownership.NotOwned)) as error:
        check(recovery_case)
    if problem == "protected":
        assert "protected" in str(error.value)
        assert error.value.next_command == f"cobox show {row.instance}"
    if problem in {"lease", "queued", "running"}:
        assert "teammate" in str(error.value)
    assert ledger.get_deployment(row.instance).owner == row.owner
    assert (
        ledger.list_jobs() == []
        if problem not in {"queued", "running"}
        else len(ledger.list_jobs()) == 1
    )


@pytest.mark.parametrize("fixture", [False, True])
def test_next_commands_parse_and_destroy_only_safe(recovery_case, fixture):
    config, ledger, row = recovery_case
    if fixture:
        fixture_row = seed_fixture(config, ledger, row.revision)
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET fixture_id=? WHERE instance=?",
                (fixture_row.id, row.instance),
            )
        row = ledger.get_deployment(row.instance)
    parser = build_parser()
    for owner in ["owner", "teammate"]:
        command = recovery.advice(ledger, row, owner)
        for part in command.split(" && "):
            parser.parse_args(shlex.split(part)[1:])
        assert not command.startswith("cobox destroy")  # Its canonical source is this fork.
        assert "--source " + str(config.repository) in command


def test_retention_starts_at_later_loss_and_degrade(recovery_case):
    config, ledger, row = recovery_case
    now = utc_now()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET supervisor_lost_at=?,degraded_at=? WHERE instance=?",
            (timestamp(now - timedelta(days=2)), timestamp(now), row.instance),
        )

    def candidates(at):
        return ledger.gc_candidates(
            "1d",
            namespace_names={row.namespace},
            pr_state=lambda _: dict(pr_fetched_at=None, pr_state=None),
            now=at,
            supervisor_recovery="1h",
        )

    assert candidates(now + timedelta(minutes=59)) == []
    assert candidates(now + timedelta(hours=2))[0][1]["rule"] == "failed_unleased"
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET supervisor_lost_at=?,degraded_at=? WHERE instance=?",
            (timestamp(now), timestamp(now - timedelta(days=2)), row.instance),
        )
    assert candidates(now + timedelta(minutes=59)) == []


def test_named_deploy_schedules_recovery_and_preserves_identity(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    launches = []
    monkeypatch.setattr(
        "cobox.hangar.deploy.launch", lambda config, payload, unit: launches.append(payload)
    )
    provisioner = Provisioner(config, ledger, Discovery(config))
    result = provisioner.choose_deployment(
        fixture_id=None,
        revision=row.revision,
        owner="owner",
        ttl="1h",
        source=config.repository,
        instance=row.instance,
        wait=False,
    )
    assert result["action"] == "recover" and len(launches) == 1
    assert result["deployment"]["owner"] == row.owner
    with pytest.raises(ReuseBlocked):
        provisioner.choose_deployment(
            fixture_id=None,
            revision=row.revision,
            owner="owner",
            ttl="1h",
            source=config.repository,
            instance=row.instance,
            wait=False,
        )
    assert len(launches) == 1


def test_clock_failed_start_can_recover_before_any_reported_revision(recovery_case):
    config, ledger, row = recovery_case
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET revision=NULL,"
            "readiness_failure='readiness ceiling expired' WHERE instance=?",
            (row.instance,),
        )
    check(recovery_case)
    assert row.checkout_revision in recovery.deploy_command(ledger.get_deployment(row.instance))


def test_unknown_unit_never_becomes_detached_from_repeated_reads(config, ledger, managed):
    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET unit_name=NULL,tilt_attached=1,tilt_pid=123 WHERE instance=?",
            (row.instance,),
        )
    for _ in range(3):
        assert supervisor.observe(ledger, ledger.get_deployment(row.instance))[0] == "unknown"


def test_recovery_runs_as_build_and_rechecks_at_start(recovery_case, monkeypatch):
    config, ledger, row = recovery_case
    worker = "recovery-worker"
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting',ready_at=NULL,deploy_unit_name=? "
            "WHERE instance=?",
            (worker, row.instance),
        )
    payload = dict(
        instance=row.instance,
        rev=row.revision,
        owner="owner",
        fixture=None,
        release=False,
        previous_unit=row.unit_name,
        unit_name=worker,
        lease_id=ledger.create_lease(row.instance, "owner", "1h").id,
        job_id="new-job",
        supervisor_unit=row.unit_name,
    )
    submitted = []

    def submit(*args, **kwargs):
        submitted.append(kwargs)
        assert kwargs["job_class"] == "build" and kwargs["detach"]
        assert kwargs["argv"][1:4] == ["-P", "-m", "cobox.hangar.recovery"]
        return submit_running(*args, **kwargs)

    provisioner = Provisioner(config, ledger, Discovery(config), job_submitter=submit)

    def ready(instance, job_id):
        # The app's health is read at execution time, after admission.
        start_payload = json.loads(submitted[0]["argv"][-1])
        monkeypatch.setattr("cobox.core.config.load_config", lambda: config)
        monkeypatch.setattr("sys.argv", ["recovery", json.dumps(start_payload)])
        late = ledger.create_lease(instance, "late-teammate", "1h")
        with pytest.raises(recovery.RecoveryRefused, match="late-teammate"):
            recovery.main()
        ledger.release_lease(late.id)
        return "degraded", "refused at effect"

    monkeypatch.setattr(provisioner, "_wait_ready", ready)
    recovery.run(provisioner, payload)
    assert len(submitted) == 1
    assert ledger.get_deployment(row.instance).owner == row.owner


def test_holder_arriving_during_adapter_check_fences_exec(recovery_case, monkeypatch):
    from cobox.hangar.app import Adapter

    config, ledger, row = recovery_case
    unit = "new-supervisor"
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting',ready_at=NULL,unit_name=?,"
            "deploy_unit_name='worker' WHERE instance=?",
            (unit, row.instance),
        )
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=unit,
    )
    payload = dict(
        instance=row.instance,
        uid=row.uid,
        job_id=job.id,
        rev=row.revision,
        fixture=None,
        release=False,
        owner="owner",
        unit_name="worker",
        previous_unit=row.unit_name,
    )
    original = Adapter.recover_check

    def safety(adapter, instance):
        answer = original(adapter, instance)
        ledger.create_lease(instance, "arriving-holder", "1h")
        return answer

    monkeypatch.setattr(Adapter, "recover_check", safety)
    monkeypatch.setattr("cobox.core.config.load_config", lambda: config)
    monkeypatch.setattr("sys.argv", ["recover", json.dumps(payload)])
    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda *a: ownership.Stamp({"daemon": config.require_daemon_id(), "deployment": row.uid}),
    )
    monkeypatch.setattr("os.execvpe", lambda *a: pytest.fail("start ran under another owner hold"))
    with pytest.raises(recovery.RecoveryRefused, match="arriving-holder"):
        recovery.main()


def test_pin_keeps_recovery_available_at_the_same_target(recovery_case):
    config, ledger, row = recovery_case
    ledger.set_deployment_pin(row.instance, True, "owner")
    check(recovery_case)
    assert ledger.get_deployment(row.instance).pinned


@pytest.mark.parametrize("hold", ["own-lease", "expired-lease", "own-job", "completed-job"])
def test_recovery_accepts_compatible_or_finished_holds(recovery_case, hold):
    config, ledger, row = recovery_case
    if hold == "own-lease":
        ledger.create_lease(row.instance, "owner", "1h")
    elif hold == "expired-lease":
        ledger.create_lease(row.instance, "teammate", "1h", now=utc_now() - timedelta(hours=2))
    else:
        job = submit_running(
            ledger,
            config,
            job_class="other",
            owner="owner" if hold == "own-job" else "teammate",
            argv=["true"],
            deployment_instance=row.instance,
        )
        if hold == "completed-job":
            ledger.finish_job(job.id, "succeeded")
    check(recovery_case)


@pytest.mark.parametrize("manager", ["unavailable", "replacement"])
def test_boot_loss_does_not_authorize_recovery_when_unit_name_is_unknown(
    config, ledger, managed, monkeypatch, manager
):
    row = managed()
    submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "next-boot")

    def inspect(*args, **kwargs):
        if manager == "unavailable":
            raise RuntimeError("manager unavailable")
        return "LoadState=loaded\nActiveState=active"

    monkeypatch.setattr(units, "show_properties", inspect)
    state, reason = supervisor.observe(ledger, row)
    assert state == "unknown" and "boot changed" in reason
    current = ledger.get_deployment(row.instance)
    assert current.state == "ready" and current.supervisor_lost_at


def test_fixture_recovery_preserves_attachment_receipt_and_never_ingests(
    recovery_case, tmp_path, monkeypatch
):
    config, ledger, row = recovery_case
    fixture = seed_fixture(config, ledger, row.revision)
    state_path = tmp_path / "attached-state.json"
    state_path.write_text("{}")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?,fixture_state_path=?,fixture_verification='ok',"
            "target_identity=?,target_migrations_tree=? WHERE instance=?",
            (fixture.id, str(state_path), fixture.identity, fixture.migrations_tree, row.instance),
        )
    row = ledger.get_deployment(row.instance)
    launches = []
    monkeypatch.setattr(
        "cobox.hangar.deploy.launch", lambda config, payload, unit: launches.append(payload)
    )
    provisioner = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    decision = provisioner.fixture_reuse_decision(
        fixture_id=fixture.id,
        revision=row.revision,
        source=config.repository,
        instance=row.instance,
        owner="owner",
    )
    assert decision["action"] == "recover"
    result = provisioner.reuse_fixture_deployment(
        decision,
        revision=row.revision,
        source=config.repository,
        owner="owner",
        ttl="1h",
        wait=False,
        named=True,
    )
    assert result["action"] == "recover" and result["fixture"]["id"] == fixture.id
    assert result["fixture_drift"]["summary"]

    def ready(instance, job_id):
        ledger.release_job_slot(job_id)
        return "ready", None

    monkeypatch.setattr(provisioner, "_wait_ready", ready)
    monkeypatch.setattr(
        "cobox.fixtures.manager.clone_fixture_databases",
        lambda *a, **k: pytest.fail("fixture cloned during recovery"),
    )
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.fixture_prepare",
        lambda *a, **k: pytest.fail("ingestion ran during recovery"),
    )
    finished = recovery.run(provisioner, launches[0])["deployment"]
    for key in (
        "uid",
        "owner",
        "fixture_id",
        "fixture_state_path",
        "fixture_verification",
        "target_identity",
        "target_migrations_tree",
        "databases",
    ):
        assert finished[key] == getattr(row, key)
    assert finished["state"] == "ready" and state_path.read_text() == "{}"
    assert len(ledger.list_jobs()) == 1 and ledger.list_jobs()[0].job_class == "build"


@pytest.mark.parametrize(
    "guard",
    [
        "none",
        "other_owner",
        "protected",
        "pinned",
        "fixture_not_ready",
        "attached_flag",
        "live_unit",
        "unknown_unit",
        "other_lease",
        "sibling_lease",
        "other_job",
        "sibling_job",
        "own_deploy_lease",
        "sibling_deploy_lease",
        "checkout_or_migrations",
        "checkout_moved",
    ],
)
def test_destroy_advice_guards(recovery_case, tmp_path, monkeypatch, guard):
    from app_support import git

    from cobox.hangar.retarget import refusal_blocker

    config, ledger, row = recovery_case
    canonical = tmp_path / "canonical"
    git(tmp_path, "clone", "--quiet", row.checkout_path, str(canonical))
    fixture = seed_fixture(config, ledger, row.revision)
    supervisor.observe(ledger, row)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=? WHERE instance=?", (fixture.id, row.instance)
        )
        if guard == "fixture_not_ready":
            connection.execute("UPDATE fixture SET state='failed' WHERE id=?", (fixture.id,))
    row = ledger.get_deployment(row.instance)
    if guard == "protected":
        ledger.config = replace(config, protected=(row.instance,))
    if guard == "pinned":
        row = replace(row, pinned=True)
    if guard == "attached_flag":
        row = replace(row, supervisor_attached=True)
    if guard in {"live_unit", "unknown_unit"}:
        active = "ActiveState=active" if guard == "live_unit" else "ActiveState=deactivating"
        monkeypatch.setattr(units, "show_properties", lambda *a: f"LoadState=loaded\n{active}")
    if guard in {"other_lease", "sibling_lease"}:
        ledger.create_lease(row.instance, "other" if guard == "other_lease" else row.owner, "1h")
    if guard in {"other_job", "sibling_job"}:
        submit_running(
            ledger,
            config,
            job_class="eval",
            owner="other" if guard == "other_job" else row.owner,
            argv=["true"],
            deployment_instance=row.instance,
        )
    deploy_lease_id = None
    if guard in {"own_deploy_lease", "sibling_deploy_lease"}:
        deploy_lease_id = ledger.create_lease(row.instance, row.owner, "1h", "cobox deployment").id
        if guard == "sibling_deploy_lease":
            ledger.create_lease(row.instance, row.owner, "1h", "cobox deployment")
    owner = "other" if guard == "other_owner" else row.owner
    refusal_is_checkout_mismatch = guard in {"checkout_or_migrations", "checkout_moved"}
    command = recovery.advice(
        ledger,
        row,
        owner,
        source=canonical,
        deploy_lease_id=deploy_lease_id,
        allow_destroy=not refusal_is_checkout_mismatch,
    )
    assert command.startswith("cobox destroy ") == (guard in {"none", "own_deploy_lease"})
    if guard == "protected":
        assert command == f"cobox show {row.instance}"
    else:
        assert ("--instance r" in command) == (guard not in {"none", "own_deploy_lease"})
    for part in command.split(" && "):
        build_parser().parse_args(shlex.split(part)[1:])
    blocker = refusal_blocker(
        ledger,
        row,
        dict(
            code=guard if refusal_is_checkout_mismatch else "not_attached",
            reason="reason",
            evidence={},
        ),
        owner=owner,
        revision=row.revision,
        source=canonical,
        fixture_id=fixture.id,
        release=False,
    )
    commands = [entry["command"] for entry in blocker["evidence"]["alternatives"]]
    assert (f"cobox destroy {row.instance}" in commands) == (guard == "none")
    assert f"cobox show {row.instance}" in commands
    assert any("cobox deploy" in command and "--instance r" in command for command in commands)


def test_recovery_cannot_recreate_a_missing_namespace_anchor(recovery_case, monkeypatch):
    monkeypatch.setattr(ownership, "read_namespace", lambda *a: ownership.Stamp(missing=True))
    with pytest.raises(recovery.RecoveryRefused, match="retained namespace is gone"):
        check(recovery_case)


def test_detached_retarget_names_recovery_before_an_existing_own_hold(recovery_case):
    from cobox.hangar.retarget import candidate_check, refusal_blocker

    config, ledger, row = recovery_case
    ledger.create_lease(row.instance, "owner", "1h")
    refusal = {}
    assert (
        candidate_check(
            config,
            ledger,
            row,
            "1" * 40,
            config.repository,
            build_mode=row.build_mode,
            refusal=refusal,
        )
        is None
    )
    assert (
        refusal["code"] == "not_attached" and refusal["evidence"]["readiness_state"] == "degraded"
    )
    blocker = refusal_blocker(
        ledger,
        row,
        refusal,
        owner="owner",
        revision="1" * 40,
        source=config.repository,
        fixture_id=None,
        release=False,
    )
    command = blocker["evidence"]["alternatives"][0]["command"]
    args = build_parser().parse_args(shlex.split(command)[1:])
    assert args.rev == row.revision and args.instance == row.instance


@pytest.mark.parametrize(
    "failure,held",
    [
        ("readiness ceiling expired", True),
        ("readiness no-progress deadline expired", True),
        ("application refused its configuration", False),
    ],
)
def test_cleanup_hold_covers_clock_failures_only(recovery_case, failure, held):
    config, ledger, row = recovery_case
    now = utc_now()
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["true"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    ledger.record_job_stop(job.id, failure)
    ledger.finish_job(job.id, "cancelled", error=failure)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET ready_at=NULL,readiness_failure=?,degraded_at=? "
            "WHERE instance=?",
            (failure, timestamp(now), row.instance),
        )
    supervisor.observe(ledger, ledger.get_deployment(row.instance))
    options = dict(
        namespace_names={row.namespace},
        supervisor_recovery="1h",
        pr_state=lambda _: dict(pr_fetched_at=None, pr_state=None),
    )
    candidates = ledger.gc_candidates("1d", now=now, **options)
    assert (not candidates) == held
    expired = ledger.gc_candidates("1d", now=now + timedelta(hours=2), **options)
    assert expired[0][1]["rule"] == "failed_unleased"
    # The hold changes only failed_unleased. Missing infrastructure keeps its own rule.
    missing = ledger.gc_candidates("1d", now=now, **{**options, "namespace_names": set()})
    assert missing[0][1]["rule"] == "namespace_missing"


@pytest.mark.parametrize("served", [True, False])
def test_requested_stop_cleanup_hold_covers_serving_supervisors_only(
    recovery_case, monkeypatch, served
):
    from cobox.hangar.hooks import DeploymentHooks

    config, ledger, row = recovery_case
    now = utc_now()
    if not served:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET ready_at=NULL,degraded_at=? WHERE instance=?",
                (timestamp(now), row.instance),
            )
    else:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET degraded_at=? WHERE instance=?",
                (timestamp(now), row.instance),
            )
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["sleep", "100"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    monkeypatch.setattr(manager, "_stop_job_unit", lambda j, r: ledger.record_job_stop(j.id, r))
    cancelled = manager.cancel(job.id, requester="owner")
    assert cancelled.state == "cancelled"
    current = ledger.get_deployment(row.instance)
    assert bool(current.supervisor_lost_at) == served
    supervisor.observe(ledger, current)
    current = ledger.get_deployment(row.instance)
    assert bool(current.supervisor_lost_at) == served
    options = dict(
        namespace_names={row.namespace},
        supervisor_recovery="1h",
        pr_state=lambda _: dict(pr_fetched_at=None, pr_state=None),
    )
    candidates = ledger.gc_candidates("1d", now=now + timedelta(minutes=30), **options)
    assert (not candidates) == served
    expired = ledger.gc_candidates("1d", now=now + timedelta(hours=2), **options)
    assert expired[0][1]["rule"] == "failed_unleased"


def test_reboot_interrupted_launch_is_failed_without_requeue(config, ledger, managed, monkeypatch):
    from cobox.hangar.hooks import DeploymentHooks

    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='starting',ready_at=NULL WHERE instance=?",
            (row.instance,),
        )
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["sleep", "100"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE job SET state='launching' WHERE id=?", (job.id,))
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "another-boot")
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    monkeypatch.setattr(manager, "_report_orphan_units", lambda: None)
    manager.recover_running_jobs()
    assert ledger.get_job(job.id).state == "failed"
    assert not ledger.list_jobs("queued")
    verdict = ledger.get_deployment(row.instance).readiness_failure
    assert "reboot" in verdict and "; next: cobox deploy" in verdict
    build_parser().parse_args(shlex.split(verdict.split("; next: ")[-1])[1:])


@pytest.mark.parametrize("phase", ["completed", "unstarted"])
def test_generic_jobs_keep_their_recorded_exit_or_safe_requeue(config, ledger, monkeypatch, phase):
    job = submit_running(
        ledger,
        config,
        job_class="other",
        owner="owner",
        argv=["true"],
        detach=False,
    )
    from cobox.hangar.hooks import DeploymentHooks

    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    if phase == "completed":
        manager._exit_path(job).write_text("0")
    else:
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE job SET state='launching' WHERE id=?", (job.id,))
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "another-boot")
    monkeypatch.setattr(manager, "_unit_status", lambda _: None)
    monkeypatch.setattr(manager, "_report_orphan_units", lambda: None)
    manager.recover_running_jobs()
    assert ledger.get_job(job.id).state == ("succeeded" if phase == "completed" else "queued")


def test_replaced_serving_supervisor_keeps_its_successful_outcome(config, ledger, managed):
    from cobox.hangar.hooks import DeploymentHooks

    row = managed()
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["sleep", "100"],
        deployment_instance=row.instance,
        detach=True,
        unit_name=row.unit_name,
    )
    ledger.release_job_slot(job.id)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET unit_name=? WHERE instance=?",
            ("replacement", row.instance),
        )
    manager = JobManager(ledger, config, hooks=DeploymentHooks(ledger))
    manager._record_lost_unit(ledger.get_job(job.id), "old supervisor disappeared")
    ended = ledger.get_job(job.id)
    assert ended.state == "succeeded" and ended.end_reason == "supervisor_stopped"
    assert ledger.get_deployment(row.instance).state == "ready"
