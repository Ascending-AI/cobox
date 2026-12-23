"""Port storage ownership and interrupted worker recovery to the fake application."""

import json
import os
import subprocess
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app_support import git, seed_fixture, submit_running
from test_adapter_flows import retarget_case as retarget_case
from test_adapter_flows import worker_case as worker_case

from cobox.fixtures import manager as fixtures
from cobox.fixtures.identity import IngestionIdentity
from cobox.fixtures.manager import FixtureError, FixtureManager, FixtureRegistry, _worker_build
from cobox.hangar.discovery import Discovery
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.provision import Provisioner
from cobox.hangar.retarget import cleanup_terminal_job, run_admitted, schedule_retarget


@pytest.fixture(autouse=True)
def storage_database(config, ledger, monkeypatch):
    """Seed template resources and comments for storage transport tests."""
    from cobox.core.ownership import Stamp

    names = {role: "cobox_fx_" + role for role in ("target", "first", "second", "third")}
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at,owner,template_databases) "
            "VALUES ('storage','storage','test:storage','ready','now','box',?)",
            (json.dumps(names),),
        )

    def read_comment(name, **kwargs):
        with ledger.database.transaction() as connection:
            row = connection.execute(
                "SELECT f.id,f.owner FROM fixture f,json_each(f.template_databases) d "
                "WHERE d.value=?",
                (name,),
            ).fetchone()
        return Stamp({"daemon": row["owner"] or "box", "fixture": row["id"]}) if row else Stamp()

    monkeypatch.setattr(fixtures, "read_database_stamp", read_comment)


@pytest.mark.parametrize("operation", ["drop", "capture", "freeze", "clone", "terminate", "stream"])
def test_template_guard_refuses_unsafe_identifiers_before_any_sql(monkeypatch, operation):
    monkeypatch.setattr(fixtures, "postgres_sql", lambda *a, **k: pytest.fail("unsafe SQL"))
    monkeypatch.setattr(
        fixtures, "database_existence", lambda *a, **k: pytest.fail("unsafe template")
    )
    calls = {
        "drop": lambda: fixtures.drop_template_databases(['unsafe"database']),
        "capture": lambda: fixtures.capture_fixture_databases(
            {"role": "source"}, {"role": 'unsafe"database'}
        ),
        "freeze": lambda: fixtures.freeze_databases(
            "namespace", {"role": "source"}, {"role": 'unsafe"database'}
        ),
        "clone": lambda: fixtures.clone_fixture_databases(
            {"role": "clone"}, {"role": 'unsafe"database'}
        ),
        "terminate": lambda: fixtures._terminate_capture_connections('unsafe"database'),
        "stream": lambda: fixtures._stream_database_copy("source", 'unsafe"database'),
    }
    with pytest.raises(FixtureError, match="unsafe database name"):
        calls[operation]()


@pytest.mark.parametrize("prefix", ["cobox_fx_", "appa_fx_"])
@pytest.mark.parametrize("operation", ["clone", "drop"])
def test_template_guard_preserves_recorded_legacy_template_names(
    config, ledger, monkeypatch, prefix, operation, managed
):
    deployment = managed()
    name = prefix + "recorded"
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at,template_databases,owner) "
            "VALUES ('old','c','i','ready','now',?,'box')",
            (json.dumps({"role": name}),),
        )
    sql = []
    monkeypatch.setattr(fixtures, "postgres_sql", lambda statement, **k: sql.append(statement))
    monkeypatch.setattr(
        fixtures,
        "database_existence",
        lambda names, **k: set(names) if operation == "drop" else set(),
    )
    if operation == "clone":
        fixtures.clone_fixture_databases(
            {"role": "target"}, {"role": name}, config=config, deployment=deployment
        )
        assert len(sql) == 1
        assert sql[0].startswith(
            f'CREATE DATABASE "target" TEMPLATE "{name}" STRATEGY FILE_COPY;\n'
            'COMMENT ON DATABASE "target" IS'
        )
    else:
        fixtures.drop_template_databases([name], config=config)
        assert f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)' in sql[0]


@pytest.mark.parametrize("failure", [None, "dump", "restore"])
def test_stream_capture_uses_configured_user_and_reports_each_pipe_failure(
    config, tmp_path, monkeypatch, failure
):
    bin_dir = tmp_path / "capture-bin"
    bin_dir.mkdir()
    log = tmp_path / "capture-clients"
    for name, script in {
        "kubectl": '#!/bin/sh\nwhile [ "$1" != "--" ]; do shift; done\nshift\nexec "$@"\n',
        "pg_dump": (
            '#!/bin/sh\ntest "$1 $2" = "-U test" || exit 41\n'
            'printf "dump\\n" >> "$CLIENT_LOG"\nprintf dump-data\n'
            'test "$CAPTURE_FAILURE" != dump\n'
        ),
        "pg_restore": (
            '#!/bin/sh\ntest "$1 $2" = "-U test" || exit 41\n'
            'printf "restore\\n" >> "$CLIENT_LOG"\ncat >/dev/null\n'
            'test "$CAPTURE_FAILURE" != restore\n'
        ),
    }.items():
        path = bin_dir / name
        path.write_text(script)
        path.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    monkeypatch.setenv("CLIENT_LOG", str(log))
    monkeypatch.setenv("CAPTURE_FAILURE", failure or "")
    terminated = []
    monkeypatch.setattr(
        fixtures, "_terminate_capture_connections", lambda name, **k: terminated.append(name)
    )
    if failure:
        with pytest.raises(FixtureError):
            fixtures._stream_database_copy("source_db", "cobox_fx_target", config=config)
    else:
        fixtures._stream_database_copy("source_db", "cobox_fx_target", config=config)
    assert sorted(log.read_text().splitlines()) == ["dump", "restore"]
    assert terminated == (["cobox_fx_target"] if failure else [])


def test_stream_capture_passes_pinned_kubeconfig(config, monkeypatch):
    monkeypatch.setenv("KUBECONFIG", "/pinned")
    process = Mock(returncode=0)
    process.communicate.return_value = ("", "")
    popen = Mock(return_value=process)
    monkeypatch.setattr(fixtures.subprocess, "Popen", popen)

    fixtures._stream_database_copy("source_db", "cobox_fx_target", config=config)

    command = popen.call_args.args[0]
    assert command[:2] == ["kubectl", "--kubeconfig=/pinned"]
    assert command[2:8] == ["-n", "test-infra", "exec", "-i", "deployment/postgres", "--"]


@pytest.mark.parametrize("escalates", [False, True])
def test_stream_timeout_stops_transport_and_terminates_only_capture_connections(
    config, monkeypatch, escalates
):
    class HungProcess:
        returncode = None
        calls = 0
        terminated = False
        killed = False

        def communicate(self, timeout=None):
            self.calls += 1
            if self.calls == 1 or (escalates and self.calls == 2):
                raise subprocess.TimeoutExpired("capture", timeout)
            return "", ""

        def terminate(self):
            self.terminated = True

        def kill(self):
            self.killed = True

    process = HungProcess()
    monkeypatch.setattr(fixtures.subprocess, "Popen", lambda *a, **k: process)
    terminated = []
    monkeypatch.setattr(
        fixtures, "_terminate_capture_connections", lambda name, **k: terminated.append(name)
    )
    with pytest.raises(subprocess.TimeoutExpired):
        fixtures._stream_database_copy("source_db", "cobox_fx_target", config=config)
    assert process.terminated and process.killed == escalates
    assert terminated == ["cobox_fx_target"]


def test_terminate_capture_connections_is_scoped_to_target_and_application(config, monkeypatch):
    sql = Mock()
    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    fixtures._terminate_capture_connections("cobox_fx_target", config=config)
    statement = sql.call_args.args[0]
    assert "application_name='cobox-capture-cobox_fx_target'" in statement
    assert "datname='cobox_fx_target'" in statement and "pid<>pg_backend_pid()" in statement
    assert sql.call_args.kwargs["config"] == config


@pytest.mark.parametrize("free", ["100", "not-a-number"])
def test_capture_refuses_low_or_unknown_space_before_creating_templates(config, monkeypatch, free):
    monkeypatch.setattr(fixtures, "database_existence", lambda *a, **k: set())
    monkeypatch.setattr(fixtures, "database_sizes", lambda *a, **k: {"size_bytes": 1000})
    monkeypatch.setattr(
        fixtures.shell, "run", lambda *a, **k: SimpleNamespace(returncode=0, stdout=free)
    )
    sql = Mock()
    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    with pytest.raises(FixtureError, match="space|measure"):
        fixtures.capture_fixture_databases(
            {"role": "source_db"}, {"role": "cobox_fx_target"}, config=config
        )
    assert not sql.called


def test_capture_midstream_failure_drops_only_created_templates(config, monkeypatch):
    monkeypatch.setattr(fixtures, "database_existence", lambda *a, **k: set())
    monkeypatch.setattr(fixtures, "database_sizes", lambda *a, **k: {"size_bytes": 100})
    monkeypatch.setattr(
        fixtures.shell, "run", lambda *a, **k: SimpleNamespace(returncode=0, stdout="1000000")
    )
    sql, dropped, copied = [], [], []
    monkeypatch.setattr(fixtures, "postgres_sql", lambda command, **k: sql.append(command))

    def stream(source, target, **kwargs):
        copied.append((source, target))
        if target == "cobox_fx_second":
            raise FixtureError("stream failed")

    monkeypatch.setattr(fixtures, "_stream_database_copy", stream)
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda names, **k: dropped.extend(names)
    )
    with pytest.raises(FixtureError, match="stream failed"):
        fixtures.capture_fixture_databases(
            {"first": "source_a", "second": "source_b", "third": "source_c"},
            {"first": "cobox_fx_first", "second": "cobox_fx_second", "third": "cobox_fx_third"},
            config=config,
        )
    assert dropped == ["cobox_fx_first", "cobox_fx_second"]
    assert copied == [("source_a", "cobox_fx_first"), ("source_b", "cobox_fx_second")]
    assert all("source_c" not in statement for statement in sql)
    assert all(
        "COMMENT ON DATABASE" in statement
        for statement in sql
        if statement.startswith("CREATE DATABASE")
    )


@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize("stale", [False, True])
def test_failed_capture_cleanup_uses_json_role_ownership(
    config, ledger, app_revision, monkeypatch, shared, stale
):
    first = seed_fixture(config, ledger, app_revision)
    second = seed_fixture(config, ledger, app_revision, fixture_id="other")
    registry = FixtureRegistry(ledger.database)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET template_databases=? WHERE id=?",
            (json.dumps({"opaque-role": "cobox_fx_ours"}), first.id),
        )
        connection.execute(
            "UPDATE fixture SET template_databases=? WHERE id=?",
            (
                json.dumps({"different-role": "cobox_fx_ours" if shared else "cobox_fx_theirs"}),
                second.id,
            ),
        )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building', job_id='winner' WHERE id=?", (first.id,)
        )
    dropped, terminated = [], []
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda names, **k: dropped.extend(names)
    )
    monkeypatch.setattr(
        fixtures, "_terminate_capture_connections", lambda name, **k: terminated.append(name)
    )
    assert registry.fail_capture_and_cleanup(
        first.id, "stale" if stale else "winner", "capture failed"
    ) == (not stale)
    assert dropped == terminated == (["cobox_fx_ours"] if not stale and not shared else [])
    assert registry.get(second.id).state == "ready"
    if shared and not stale:
        assert "also belongs" in registry.get(first.id).notes


@pytest.mark.parametrize("shared", [False, True])
def test_retry_cleanup_preserves_other_fixtures_templates(
    config, ledger, app_revision, monkeypatch, shared
):
    old = seed_fixture(config, ledger, app_revision)
    other = seed_fixture(config, ledger, app_revision, fixture_id="other")
    registry = FixtureRegistry(ledger.database)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET template_databases=? WHERE id=?",
            (json.dumps({"role-a": "cobox_fx_old"}), old.id),
        )
        connection.execute(
            "UPDATE fixture SET template_databases=? WHERE id=?",
            (json.dumps({"role-b": "cobox_fx_old" if shared else "cobox_fx_other"}), other.id),
        )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET state='failed', job_id='old' WHERE id=?", (old.id,))
    previous = registry.get(old.id)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building', job_id='new' WHERE id=?", (old.id,)
        )
    current = registry.get(old.id)
    dropped = []
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda names, **k: dropped.extend(names)
    )
    if shared:
        with pytest.raises(FixtureError, match="also belongs"):
            registry.cleanup_claimed_templates(current, previous)
        assert not dropped
    else:
        registry.cleanup_claimed_templates(current, previous)
        assert dropped == ["cobox_fx_old"]
    with pytest.raises(FixtureError, match="replaced"):
        registry.cleanup_claimed_templates(replace(current, job_id="stale"), previous)


@pytest.mark.parametrize("missing", [None, "missing-job"])
def test_reconcile_fails_stale_pending_builds_and_allows_retry(
    config, ledger, app_repo, app_revision, monkeypatch, missing
):
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    identity = IngestionIdentity(app_revision, "fake:abc", "MISSING")
    fixture, _ = manager.registry.claim(
        "corpus", identity, config.state_dir / "old", "old-build", "build", "old", missing
    )
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET created_at='2000-01-01T00:00:00Z' WHERE id=?", (fixture.id,)
        )
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda *a, **k: pytest.fail("stale data drop")
    )
    manager.reconcile_build_jobs()
    assert manager.registry.get(fixture.id).state == "failed"
    result = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="next"
    )
    assert result["fixture"]["id"] != fixture.id and result["job"]["id"]


@pytest.mark.parametrize("cleanup", ["capture", "retry"])
@pytest.mark.parametrize(
    "job_state", ["failed", "cancelled", "succeeded", "missing", None, "running", "queued"]
)
def test_reconcile_retries_failed_template_drops(
    config, ledger, app_revision, monkeypatch, cleanup, job_state
):
    fixture = seed_fixture(config, ledger, app_revision)
    manager = FixtureManager(config, ledger.database, hooks=HangarFixtureHooks())
    job_id = "missing-job" if job_state == "missing" else None
    if job_state not in {None, "missing"}:
        job = submit_running(ledger, config, job_class="ingest", owner="owner", argv=["capture"])
        job_id = job.id
        if job_state == "queued":
            with ledger.database.transaction() as connection:
                connection.execute("UPDATE job SET state='queued' WHERE id=?", (job_id,))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building', job_id=?, provenance=? WHERE id=?",
            (job_id, "capture" if cleanup == "capture" else "build", fixture.id),
        )
    fail = True
    drops = []

    def drop(*args, **kwargs):
        assert fixture.id in fixtures._removal_locks.get()
        ledger.append_event("test.concurrent_write", fixture.id, "drop")
        drops.append(args[0])
        if fail:
            raise FixtureError("drop refused")
        return ""

    monkeypatch.setattr(fixtures, "database_existence", lambda names, **kw: set(names))
    monkeypatch.setattr(fixtures, "postgres_sql", drop)
    monkeypatch.setattr(fixtures, "_terminate_capture_connections", lambda *a, **kw: None)
    current = manager.registry.get(fixture.id)
    if cleanup == "capture" and job_id:
        manager.registry.fail_capture_and_cleanup(fixture.id, job_id, "capture failed")
    else:
        with pytest.raises(FixtureError, match="drop refused"):
            manager.registry.cleanup_claimed_templates(current, replace(fixture, state="failed"))
    claimed_state = manager.registry.get(fixture.id).state
    assert claimed_state == (
        "removing-templates:failed"
        if cleanup == "capture" and job_id
        else "removing-templates:building"
    )
    identity = IngestionIdentity(app_revision, fixture.identity, fixture.migrations_tree)
    with pytest.raises(FixtureError, match=f"run cobox fixture rm {fixture.id}"):
        manager.registry.claim(
            fixture.corpus,
            identity,
            Path(fixture.artifacts_dir),
            "builder",
            current.provenance,
            fixture.id,
            "next-job",
        )
    if job_state in {"failed", "cancelled", "succeeded"}:
        ledger.finish_job(job_id, job_state, error="worker stopped")
    count = len(drops)
    manager.reconcile_build_jobs()
    row = manager.registry.get(fixture.id)
    assert row.state == claimed_state
    if job_state in {"running", "queued"}:
        assert len(drops) == count
        return
    assert "template cleanup failed: drop refused" in row.notes
    fail = False
    # A failed cleanup is retried at most once per interval, not on every tick, even though
    # the scheduler builds a fresh manager each tick.
    count = len(drops)
    fixtures.FixtureManager(
        config, ledger.database, hooks=HangarFixtureHooks()
    ).reconcile_build_jobs()
    assert len(drops) == count
    assert manager.registry.get(fixture.id).state == claimed_state
    fixtures._cleanup_attempts.clear()
    manager.reconcile_build_jobs()
    row = manager.registry.get(fixture.id)
    assert row.state == "failed"
    assert "fixture job" in row.notes or "no queued job" in row.notes
    rebuilt, claimed = manager.registry.claim(
        fixture.corpus,
        identity,
        Path(fixture.artifacts_dir),
        "builder",
        current.provenance,
        fixture.id,
        "next-job",
    )
    assert claimed and rebuilt.state == "building"


def test_failed_template_drop_reconciles_then_rebuild_succeeds(
    worker_case, ledger, app_repo, adapter_overrides, monkeypatch
):
    config, manager, calls, dropped, schedule = worker_case
    fixture, job_id = schedule()

    def refused(names, **kwargs):
        with fixtures.removing_templates(config, fixture.id):
            raise FixtureError("drop refused")

    monkeypatch.setattr(fixtures, "drop_template_databases", refused)
    adapter_overrides(**{"fixture evidence": {"exit_code": 7}})
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1
    assert manager.registry.get(fixture.id).state == "removing-templates:building"
    ledger.finish_job(job_id, "failed", error="evidence and cleanup failed")
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda names, **kw: dropped.extend(names)
    )
    manager.reconcile_build_jobs()
    failed = manager.registry.get(fixture.id)
    assert failed.state == "failed" and "evidence and cleanup failed" in failed.notes
    assert ledger.get_deployment(fixture.built_from_instance).state == "retained"
    adapter_overrides()
    resumed = manager.resume(fixture.id)
    assert (
        _worker_build(
            fixture.id, app_repo, resumed["job"]["id"], resume=True, hooks=HangarFixtureHooks()
        )
        == 0
    )
    assert manager.registry.get(fixture.id).state == "ready"


def test_freeze_keeps_deployment_only_scope_and_legacy_replica_format(
    config, tmp_path, monkeypatch, ledger, managed
):
    managed()
    path = tmp_path / "replicas.json"
    calls = []

    def run(argv, **kwargs):
        from app_support import ownership_read

        answer = ownership_read(argv, ledger)
        if answer is not None:
            return answer
        calls.append(argv)
        if "get" in argv:
            return SimpleNamespace(
                returncode=0,
                stdout=json.dumps(
                    {
                        "items": [
                            dict(
                                metadata={"name": "api"},
                                spec={"replicas": 3},
                                status={"readyReplicas": 0},
                            )
                        ]
                    }
                ),
                stderr="",
            )
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(fixtures.shell, "run", run)
    monkeypatch.setattr(fixtures, "database_existence", lambda *a, **k: set())
    sql = []
    monkeypatch.setattr(fixtures, "postgres_sql", lambda statement, **k: sql.append(statement))
    monkeypatch.setattr(fixtures, "database_sizes", lambda *a, **k: {"size_bytes": 1})
    fixtures.freeze_databases(
        "fake-sample", {"role": "source_db"}, {"role": "cobox_fx_target"}, path, config=config
    )
    assert json.loads(path.read_text()) == {"api": 3}
    assert ["kubectl", "-n", "fake-sample", "scale", "deployment", "--all", "--replicas=0"] in calls
    assert not any("stateful" in " ".join(argv).lower() for argv in calls)
    assert all(
        "COMMENT ON DATABASE" in statement
        for statement in sql
        if statement.startswith("CREATE DATABASE")
    )
    assert any(
        'CREATE DATABASE "cobox_fx_target" TEMPLATE "source_db" STRATEGY FILE_COPY' in statement
        for statement in sql
    )


@pytest.mark.parametrize("format", ["legacy", "typed"])
def test_retained_build_resume_reads_both_replica_formats(
    worker_case, ledger, app_repo, adapter_overrides, monkeypatch, format
):
    config, manager, log, dropped, schedule = worker_case
    fixture, job_id = schedule()
    adapter_overrides(**{"fixture prepare": {"exit_code": 7}})
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1
    ledger.finish_job(job_id, "failed", error="failed")
    adapter_overrides()
    replicas = (
        {"api": 3} if format == "legacy" else [dict(kind="Deployment", name="api", replicas=3)]
    )
    (Path(fixture.artifacts_dir) / "replicas.json").write_text(json.dumps(replicas))
    scaled = []
    monkeypatch.setattr("cobox.core.runtimes._kubectl", lambda *args, **kw: scaled.append(args))
    result = manager.resume(fixture.id)
    assert (
        _worker_build(
            fixture.id, app_repo, result["job"]["id"], resume=True, hooks=HangarFixtureHooks()
        )
        == 0
    )
    assert scaled == [("fake-builder", "scale", "deployment/api", "--replicas=3")]


@pytest.mark.parametrize("phase", ["checkout", "applying"])
def test_interrupted_retarget_recovers_durable_phase(
    config, ledger, retarget_case, app_repo, monkeypatch, phase
):
    row, source, revision, log = retarget_case
    worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    result = schedule_retarget(
        worker, row.instance, revision=revision, source=source, owner="next", wait=False
    )
    payload = json.loads(json.loads(result["job"]["argv"])[-1])
    if phase == "checkout":
        original = worker._checked

        def checked(argv, **kwargs):
            value = original(argv, **kwargs)
            if "checkout" in argv and argv[-1] == revision:
                raise SystemExit("worker killed after checkout")
            return value

        monkeypatch.setattr(worker, "_checked", checked)
    else:
        from cobox.hangar.app import Adapter

        original = Adapter.retarget_apply

        def apply(adapter, *args):
            original(adapter, *args)
            raise SystemExit("worker killed after apply")

        monkeypatch.setattr(Adapter, "retarget_apply", apply)
    with pytest.raises(SystemExit):
        run_admitted(worker, payload)
    assert ledger.get_deployment(row.instance).retarget_progress["phase"] == phase
    ledger.finish_job(result["job"]["id"], "failed", error="worker killed")
    monkeypatch.setattr(Discovery, "_unit_running", lambda *a: False)
    cleanup_terminal_job(worker, ledger.get_job(result["job"]["id"]))
    current = ledger.get_deployment(row.instance)
    assert current.state == ("ready" if phase == "checkout" else "degraded")
    assert current.revision == (row.revision if phase == "checkout" else revision)
    assert git(app_repo, "rev-parse", "HEAD") == current.revision
    assert current.retarget_progress is None
    assert ledger.get_lease(result["lease"]["id"]).released_at is not None


def test_retarget_refuses_changed_ports_after_checkout(
    config, ledger, retarget_case, app_repo, monkeypatch
):
    row, source, revision, log = retarget_case
    from cobox.hangar.app import Adapter

    original = Adapter.describe

    def describe(adapter, instance):
        answer = original(adapter, instance)
        if adapter.checkout == app_repo and git(app_repo, "rev-parse", "HEAD") == revision:
            return replace(answer, ports={"web": 12346})
        return answer

    monkeypatch.setattr(Adapter, "describe", describe)
    worker = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    result = schedule_retarget(
        worker, row.instance, revision=revision, source=source, owner="next", wait=False
    )
    payload = json.loads(json.loads(result["job"]["argv"])[-1])
    assert run_admitted(worker, payload) == 3
    assert git(app_repo, "rev-parse", "HEAD") == row.revision
    assert ledger.get_lease(result["lease"]["id"]).released_at is not None
    assert "retarget apply" not in [
        json.loads(line)["command"] for line in log.read_text().splitlines()
    ]


@pytest.mark.parametrize(
    "source", ["manifest", "ready", "fixture check-attached", "retarget apply"]
)
def test_unknown_source_set_preserves_lifecycle_notes(config, ledger, source):
    row = ledger.register_deployment("sample", "/missing", "owner")
    ledger.set_deployment_state(row.instance, "degraded", notes="resume requested")
    ledger.note_adapter_unknown(row.instance, "reason", source=source)
    row = ledger.get_deployment(row.instance)
    assert row.notes == "resume requested" and row.adapter_unknown_sources == {source: "reason"}
    assert row.stack_command is None and row.retarget_progress is None


@pytest.mark.parametrize("operation", ["remove", "templates", "capture", "retry"])
def test_fixture_cleanup_releases_writer_blocks_borrows_and_recovers(
    config, ledger, app_revision, monkeypatch, operation
):
    fixture = seed_fixture(config, ledger, app_revision)
    manager = FixtureManager(config, ledger.database, hooks=HangarFixtureHooks())
    if operation != "remove":
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE fixture SET state=?,job_id='cleanup' WHERE id=?",
                ("building" if operation in {"capture", "retry"} else "failed", fixture.id),
            )
    effects = []
    fail = True

    def probe(label):
        # A different connection must be able to write during every slow effect.
        ledger.append_event("test.concurrent_write", fixture.id, label)
        assert manager.registry.get(fixture.id).state.startswith("removing")
        with pytest.raises(FixtureError, match="removing"):
            manager.registry.borrow(fixture.id, "s123")
        effects.append(label)
        if fail and label == "drop":
            raise FixtureError("interrupted drop")

    monkeypatch.setattr(fixtures, "database_existence", lambda names, **kwargs: set(names))
    monkeypatch.setattr(
        fixtures,
        "read_database_stamp",
        lambda name, **kwargs: fixtures.ownership.Stamp({"daemon": "box", "fixture": fixture.id}),
    )
    monkeypatch.setattr(fixtures, "postgres_sql", lambda *args, **kwargs: probe("drop"))
    monkeypatch.setattr(
        fixtures, "_terminate_capture_connections", lambda *args, **kwargs: probe("terminate")
    )
    original_rmtree = fixtures.shutil.rmtree

    def rmtree(path, **kwargs):
        probe("rmtree")
        original_rmtree(path, **kwargs)

    monkeypatch.setattr(fixtures.shutil, "rmtree", rmtree)

    def cleanup():
        if operation == "remove":
            manager.remove(fixture.id)
        elif operation == "templates":
            fixtures.drop_template_databases(
                list(fixture.template_databases.values()), config=config, fixture_id=fixture.id
            )
        elif operation == "retry":
            manager.registry.cleanup_claimed_templates(
                replace(fixture, job_id="cleanup"), replace(fixture, state="failed"), config=config
            )
        else:
            assert manager.registry.fail_capture_and_cleanup(
                fixture.id, "cleanup", "capture failed", config=config
            )

    if operation == "capture":
        cleanup()
    else:
        with pytest.raises(FixtureError, match="interrupted drop"):
            cleanup()
    assert manager.registry.get(fixture.id).state.startswith("removing")
    fail = False
    cleanup()
    assert manager.registry.get(fixture.id).state == (
        "retired" if operation == "remove" else "building" if operation == "retry" else "failed"
    )
    assert "drop" in effects
    assert ("rmtree" in effects) == (operation == "remove")


def test_reconcile_defers_a_fixture_whose_removal_lock_is_busy(worker_case, ledger, monkeypatch):
    config, manager, calls, dropped, schedule = worker_case
    fixture, job_id = schedule()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='removing-templates:building' WHERE id=?", (fixture.id,)
        )
    ledger.finish_job(job_id, "failed", error="worker stopped")

    def busy(*args, **kwargs):
        raise FixtureError("fixture removal is already running")

    monkeypatch.setattr(manager, "_fail_build", busy)
    manager.reconcile_build_jobs()
    assert manager.registry.get(fixture.id).state == "removing-templates:building"
