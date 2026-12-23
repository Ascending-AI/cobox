"""Exercise complete adapter flows with local Git and isolated infrastructure fakes."""

import json
import shutil
from dataclasses import replace
from pathlib import Path

import pytest
from app_support import git, submit_running

from cobox.core.config import config_path
from cobox.fixtures import manager as fixtures
from cobox.fixtures.manager import FixtureManager, _worker_build
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.provision import Provisioner
from cobox.hangar.retarget import retarget_deployment


@pytest.fixture
def worker_case(config, ledger, app_repo, app_revision, tmp_path, monkeypatch):
    config = replace(config, repository=app_repo, secrets_source=app_repo / "secrets.env")
    (app_repo / "secrets.env").write_text("test secret")
    calls = tmp_path / "adapter-calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(calls))
    monkeypatch.setattr(fixtures, "load_config", lambda **kw: config)
    monkeypatch.setattr(Provisioner, "_fork_checkout", lambda *_: app_repo)
    monkeypatch.setattr(Provisioner, "_remove_fork", lambda *_a, **_k: None)
    monkeypatch.setattr(Provisioner, "_prepare_checkout", lambda *_a, **_k: None)
    monkeypatch.setattr(Provisioner, "_deploy_metadata", lambda *_: (None, None, None))
    monkeypatch.setattr("cobox.core.units.stop", lambda *_a, **_k: None)

    def submit(*args, **kwargs):
        if kwargs["job_class"] == "build":
            with calls.open("a") as stream:
                stream.write(
                    json.dumps(
                        {"command": "start", "argv": kwargs["argv"], "checkout": kwargs["cwd"]}
                    )
                    + "\n"
                )
        return submit_running(*args, **kwargs)

    monkeypatch.setattr("cobox.hangar.provision.submit_job", submit)

    def freeze(namespace, databases, templates, *args, **kwargs):
        with calls.open("a") as stream:
            stream.write(json.dumps({"command": "freeze", "templates": templates}) + "\n")
        return {
            "database_sizes": {name: 10 for name in templates.values()},
            "size_bytes": 10 * len(templates),
        }

    monkeypatch.setattr(fixtures, "freeze_databases", freeze)
    dropped = []
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda names, **kw: dropped.extend(names)
    )
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )

    def schedule(recipe="corpus"):
        result = manager.schedule_build(
            recipe=recipe,
            revision=app_revision,
            source=app_repo,
            owner="owner",
            instance="builder",
        )
        return manager.registry.get(result["fixture"]["id"]), result["job"]["id"]

    return config, manager, calls, dropped, schedule


def test_fixture_build_call_order_and_opaque_receipt(worker_case, app_repo, adapter_overrides):
    config, manager, calls, dropped, schedule = worker_case
    adapter_overrides(
        **{
            "fixture evidence": {
                "json": {
                    "schema": 1,
                    "ok": True,
                    "evidence": {"app_fact": ["opaque", 3], "size_bytes": -1},
                }
            }
        }
    )
    fixture, job = schedule()
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 0
    observed = [json.loads(line) for line in calls.read_text().splitlines()]
    names = [entry["command"] for entry in observed]
    expected = [
        "identity",
        "fixture recipe",
        "fixture inputs",
        "fixture inputs",
        "fixture setup",
        "describe",
        "start",
        "ready",
        "provider-check",
        "fixture prepare",
        "fixture verify",
        "fixture inputs",
        "describe",
        "freeze",
        "fixture evidence",
        "stop",
    ]
    assert names == expected
    assert all(
        entry["checkout"] == str(app_repo)
        for entry in observed
        if entry["command"] in {"describe", "ready", "fixture prepare", "fixture verify", "stop"}
    )
    ready = manager.registry.get(fixture.id)
    assert ready.state == "ready"
    assert set(ready.template_databases) == {"product", "audit"}
    receipt = json.loads((Path(fixture.artifacts_dir) / "receipt.json").read_text())
    assert receipt["app_fact"] == ["opaque", 3]
    assert receipt["size_bytes"] == 20
    assert receipt["smoke_query"] == {"result_count": 1}
    assert not dropped


def test_verified_fixture_survives_stop_failure(
    worker_case, app_repo, adapter_overrides, ledger, capsys, monkeypatch
):
    config, manager, calls, dropped, schedule = worker_case
    fixture, job = schedule()
    publish = fixtures._publish_evidence

    def shared_builder(*args, **kwargs):
        answer = publish(*args, **kwargs)
        ledger.create_lease("builder", "other-reader", "1h")
        return answer

    monkeypatch.setattr(fixtures, "_publish_evidence", shared_builder)
    adapter_overrides(stop={"exit_code": 7, "json": {"schema": 1, "reason": "Qdrant timeout"}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 0
    ready = manager.registry.get(fixture.id)
    assert ready.state == "ready" and ready.size_bytes > 0
    assert (Path(ready.artifacts_dir) / "receipt.json").is_file()
    assert not dropped
    row = ledger.get_deployment("builder")
    assert row.state == "degraded" and row.adapter_unknown_sources == {"stop": "Qdrant timeout"}
    assert ledger.cleanup_failure(row)
    leases = [lease for lease in ledger.list_leases() if lease["deployment_instance"] == "builder"]
    assert leases
    assert all(bool(lease["released_at"]) == (lease["owner"] != "other-reader") for lease in leases)
    assert "fixture ready; cleanup incomplete" in capsys.readouterr().err


def test_long_recipe_build_passes_a_bounded_fixture_id(worker_case, app_repo):
    _, manager, calls, _, schedule = worker_case
    fixture, job = schedule("a-recipe-name-much-longer-than-any-fixture-id-should-be")
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 0
    prepare = next(
        entry
        for entry in map(json.loads, calls.read_text().splitlines())
        if entry["command"] == "fixture prepare"
    )
    passed = prepare["argv"][prepare["argv"].index("--fixture-id") + 1]
    assert passed == fixture.id and len(passed) <= 63
    assert manager.registry.get(fixture.id).state == "ready"


@pytest.mark.parametrize(
    "command", ["fixture setup", "fixture prepare", "fixture verify", "fixture evidence"]
)
def test_refused_build_step_reports_adapter_stderr_tail(
    worker_case, app_repo, adapter_overrides, capsys, command
):
    _, manager, _, _, schedule = worker_case
    fixture, job = schedule()
    noise = "progress line\n" * 500
    adapter_overrides(
        **{
            command: {
                "json": {
                    "schema": 1,
                    "ok": False,
                    "reason": "recipe step exited 1",
                    "details": {},
                    "evidence": {},
                },
                "stderr": noise + "harness: materialization ID has an invalid format\n",
            }
        }
    )
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    notes = manager.registry.get(fixture.id).notes
    log = capsys.readouterr().err
    for text in (notes, log):
        assert f"{command}: recipe step exited 1; stderr tail: " in text
        assert "materialization ID has an invalid format" in text
    assert len(notes) < 1200


@pytest.mark.parametrize(
    "command", ["fixture setup", "fixture prepare", "fixture verify", "fixture evidence"]
)
def test_unknown_build_step_never_publishes(worker_case, app_repo, adapter_overrides, command):
    _, manager, calls, dropped, schedule = worker_case
    fixture, job = schedule()
    adapter_overrides(**{command: {"exit_code": 7}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    failed = manager.registry.get(fixture.id)
    assert failed.state == "failed"
    assert "adapter exited" in failed.notes
    if command == "fixture evidence":
        assert set(dropped) == set(failed.template_databases.values())
        assert not (Path(fixture.artifacts_dir) / "receipt.json").exists()
    if command == "fixture setup":
        assert not any(
            entry["command"] == "start" for entry in map(json.loads, calls.read_text().splitlines())
        )


def test_protected_build_never_prepares_or_stops(
    worker_case, ledger, app_repo, adapter_overrides, monkeypatch
):
    _, manager, calls, _, schedule = worker_case
    fixture, job = schedule()
    # Protection comes from Cobox config, never adapter output.
    monkeypatch.setattr(
        fixtures, "load_config", lambda: replace(manager.config, protected=("builder",))
    )
    path = config_path()
    path.write_text('protected = ["builder"]\n' + path.read_text())
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    names = [json.loads(line)["command"] for line in calls.read_text().splitlines()]
    assert "fixture prepare" not in names
    assert "stop" not in names


@pytest.fixture
def retarget_case(config, ledger, managed, app_repo, tmp_path, monkeypatch):
    current = managed()
    from cobox.hangar.app.runtime import in_checkout

    ledger.record_app_description(
        current.instance, in_checkout(app_repo, config).describe(current.instance)
    )
    current = ledger.get_deployment(current.instance)
    target = tmp_path / "target"
    shutil.copytree(app_repo, target)
    (target / "input.txt").write_text("new target")
    git(target, "add", ".")
    git(target, "commit", "-qm", "Next app revision")
    target_revision = git(target, "rev-parse", "HEAD")
    log = tmp_path / "retarget-calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    monkeypatch.setattr(Provisioner, "_deploy_metadata", lambda *_: (None, None, None))
    return current, target, target_revision, log


@pytest.mark.parametrize("answer", ["ok", "renamed", "unknown-apply", "unknown-check"])
def test_retarget_flow_and_rollback(
    config, ledger, retarget_case, app_repo, adapter_overrides, answer
):
    current, source, revision, log = retarget_case
    if answer == "renamed":
        from cobox.hangar.app.runtime import in_checkout

        description = in_checkout(app_repo, config).describe(current.instance).raw
        description["namespace"] = "renamed"
        adapter_overrides(describe={"json": description})
    elif answer == "unknown-apply":
        adapter_overrides(**{"retarget apply": {"exit_code": 7}})
    elif answer == "unknown-check":
        adapter_overrides(**{"retarget check": {"exit_code": 7}})
    if answer == "unknown-apply":
        with pytest.raises(RuntimeError, match="failed"):
            retarget_deployment(
                config, ledger, current.instance, revision, source=source, owner="next"
            )
        assert ledger.get_deployment(current.instance).state == "degraded"
        assert git(app_repo, "rev-parse", "HEAD") == revision
        assert ledger.get_deployment(current.instance).revision == revision
    else:
        result = retarget_deployment(
            config, ledger, current.instance, revision, source=source, owner="next"
        )
        if answer == "ok":
            assert result["deployment"]["revision"] == revision
            assert result["deployment"]["databases"] == current.databases
        else:
            assert result is None
            assert git(app_repo, "rev-parse", "HEAD") == current.revision
            assert ledger.get_deployment(current.instance).state == "ready"
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    if answer != "unknown-check":
        checks = [call for call in calls if call["command"] == "retarget check"]
        assert [call["argv"][call["argv"].index("--wait") + 1] for call in checks] == ["300", "300"]
    if answer == "renamed":
        assert not any(call["command"] == "retarget apply" for call in calls)
        refused = next(e for e in ledger.list_events(100) if e.kind == "deployment.retarget_failed")
        assert "namespace, databases or Qdrant alias prefix" in refused.message
        assert "ports" not in refused.message


@pytest.mark.parametrize("result", ["ok", "unknown-evidence", "existing-template"])
@pytest.mark.parametrize("old_format", [False, True])
def test_manual_capture_preserves_source_and_cleans_only_created_templates(
    config,
    ledger,
    managed,
    app_repo,
    app_revision,
    tmp_path,
    monkeypatch,
    adapter_overrides,
    result,
    old_format,
):
    from cobox.fixtures.manager import FixtureError, _worker_capture

    current = managed()
    state_file = tmp_path / "source-state.json"
    state_file.write_text("{}")
    config = replace(config, repository=app_repo)
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    scheduled = manager.schedule_capture(
        instance=current.instance, recipe="corpus", state_file=state_file, owner="owner"
    )
    fixture = manager.registry.get(scheduled["fixture"]["id"])
    if old_format:
        (Path(fixture.artifacts_dir) / "contract-recipe.json").unlink()
    monkeypatch.setattr(fixtures, "load_config", lambda **kw: config)

    def capture(databases, templates, **kwargs):
        assert databases == current.databases
        if result == "existing-template":
            raise FixtureError("refusing to replace existing template databases")
        return {
            "database_sizes": {name: 1 for name in templates.values()},
            "size_bytes": len(templates),
        }

    monkeypatch.setattr(fixtures, "capture_fixture_databases", capture)
    dropped = []
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda names, **kwargs: dropped.extend(names)
    )
    monkeypatch.setattr(fixtures, "_terminate_capture_connections", lambda *a, **kw: None)
    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.stop", lambda *args, **kw: pytest.fail("capture stopped source")
    )
    if result == "unknown-evidence":
        adapter_overrides(**{"fixture evidence": {"exit_code": 7}})
    code = _worker_capture(fixture.id, scheduled["job"]["id"])
    final = manager.registry.get(fixture.id)
    assert ledger.get_deployment(current.instance).state == current.state
    if result == "ok":
        assert code == 0 and final.state == "ready"
        receipt = json.loads((Path(fixture.artifacts_dir) / "receipt.json").read_text())
        assert receipt["verify"]["status"] == "deferred"
        assert not dropped
    else:
        assert code == 1 and final.state == "failed"
        assert bool(dropped) == (result == "unknown-evidence")


@pytest.mark.parametrize("old_format", [False, True])
def test_retained_resume_waits_for_ready_then_prepares_and_publishes(
    worker_case, ledger, app_repo, adapter_overrides, monkeypatch, old_format
):
    from cobox.hangar.app.results import Ready
    from cobox.hangar.app.runtime import in_checkout

    config, manager, calls, dropped, schedule = worker_case
    fixture, job = schedule()
    adapter_overrides(**{"fixture prepare": {"exit_code": 7}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    retained = ledger.get_deployment(fixture.built_from_instance)
    assert retained.state == "retained"
    ledger.finish_job(job, "failed", error="prepare failed")
    adapter_overrides()
    if old_format:
        (Path(fixture.artifacts_dir) / "contract-recipe.json").unlink()
        (Path(fixture.artifacts_dir) / "recipe.json").write_text(
            json.dumps({"frozen-old-inputs": ["preserve", 42]})
        )
    frozen_recipe = (Path(fixture.artifacts_dir) / "recipe.json").read_text()
    replicas = Path(fixture.artifacts_dir) / "replicas.json"
    replicas.write_text(json.dumps([{"kind": "Deployment", "name": "work", "replicas": 1}]))
    steps = []
    monkeypatch.setattr("cobox.core.runtimes._kubectl", lambda *args, **kw: steps.append("scale"))
    original = in_checkout(app_repo).fixture_prepare

    def ready(*args, **kwargs):
        assert steps and steps[0] == "scale"
        steps.append("ready")
        return Ready({}, "ready", revision=fixture.source_rev, configuration_default=True)

    def prepare(self, *args, **kwargs):
        assert "ready" in steps
        assert (Path(args[1]) / "recipe.json").read_text() == frozen_recipe
        current = ledger.get_deployment(retained.instance)
        assert current.readiness_state == "ready"
        assert current.state == "retained" and "fixture prepare" in current.adapter_unknown_sources
        steps.append("prepare")
        return original(*args, **kwargs)

    monkeypatch.setattr("cobox.hangar.app.Adapter.ready", ready)
    monkeypatch.setattr("cobox.hangar.app.Adapter.fixture_prepare", prepare)
    result = manager.resume(fixture.id, prepare_args=["--retry-failed", "--limit", "3"])
    assert (
        _worker_build(
            fixture.id,
            app_repo,
            result["job"]["id"],
            resume=True,
            prepare_args=["--retry-failed", "--limit", "3"],
            hooks=HangarFixtureHooks(),
        )
        == 0
    )
    assert manager.registry.get(fixture.id).state == "ready"
    assert (Path(fixture.artifacts_dir) / "recipe.json").read_text() == frozen_recipe
    receipt = json.loads((Path(fixture.artifacts_dir) / "receipt.json").read_text())
    assert receipt["recipe"] == json.loads(frozen_recipe)
    assert steps.index("ready") < steps.index("prepare")
    provenance = json.loads((Path(fixture.artifacts_dir) / "prepare-provenance.json").read_text())
    assert provenance["attempts"][-1]["resume_overrides"] == ["--retry-failed", "--limit", "3"]
    assert "--prepare-arg=--retry-failed" in json.loads(ledger.get_job(result["job"]["id"]).argv)


@pytest.mark.parametrize("changed", [False, True])
def test_manual_qdrant_capture_precedes_evidence_and_rechecks_live_point_counts(
    config,
    ledger,
    managed,
    app_repo,
    app_revision,
    tmp_path,
    monkeypatch,
    adapter_overrides,
    changed,
):
    from contextlib import contextmanager

    from cobox.fixtures.manager import _worker_capture
    from cobox.hangar.app.runtime import in_checkout

    row = managed()
    state = tmp_path / "state.json"
    state.write_text("{}")
    config = replace(config, repository=app_repo)
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    result = manager.schedule_capture(
        instance=row.instance, recipe="corpus", state_file=state, owner="owner"
    )
    fixture = manager.registry.get(result["fixture"]["id"])
    description = in_checkout(app_repo).describe(row.instance).raw
    description["qdrant"] = {
        "alias_prefix": "opaque_",
        "collections": [{"family": "records", "spec": {}}],
    }
    adapter_overrides(describe={"json": description})
    ledger.record_app_description(row.instance, in_checkout(app_repo).describe(row.instance))
    row = ledger.get_deployment(row.instance)
    monkeypatch.setattr(fixtures, "load_config", lambda **kw: config)
    monkeypatch.setattr(
        fixtures,
        "capture_fixture_databases",
        lambda *args, **kwargs: {"database_sizes": {}, "size_bytes": 1},
    )
    dropped = []
    monkeypatch.setattr(
        fixtures, "drop_template_databases", lambda names, **kw: dropped.extend(names)
    )
    monkeypatch.setattr(fixtures, "_terminate_capture_connections", lambda *a, **kw: None)
    steps = []

    @contextmanager
    def client(*args, **kwargs):
        yield object()

    monkeypatch.setattr("cobox.fixtures.qdrant.client_for_instance", client)

    def capture(*args, **kwargs):
        steps.append("capture")
        return {"collections": [{"alias_suffix": "records__tenant", "point_count": 7}]}

    monkeypatch.setattr("cobox.fixtures.qdrant.capture", capture)
    original = in_checkout(app_repo).fixture_evidence

    def evidence(self, *args, **kwargs):
        assert steps == ["capture"]
        steps.append("evidence")
        return original(*args, **kwargs)

    monkeypatch.setattr("cobox.hangar.app.Adapter.fixture_evidence", evidence)
    monkeypatch.setattr(
        "cobox.fixtures.qdrant._aliases", lambda client: {"opaque_records__tenant": "source"}
    )

    def count(client, name):
        assert name == "source" and steps == ["capture", "evidence"]
        steps.append("count")
        return 8 if changed else 7

    monkeypatch.setattr("cobox.fixtures.qdrant._point_count", count)
    assert _worker_capture(fixture.id, result["job"]["id"]) == int(changed)
    final = manager.registry.get(fixture.id)
    assert final.state == ("failed" if changed else "ready")
    assert bool(dropped) == changed
    assert steps == ["capture", "evidence", "count"]
    assert (Path(fixture.artifacts_dir) / "receipt.json").exists() is not changed


def test_freeze_reuses_the_verified_qdrant_url_without_polling_scaled_down_app(
    worker_case, ledger, app_repo, monkeypatch, adapter_overrides
):
    import httpx

    from cobox.hangar.app.results import Ready
    from cobox.hangar.app.runtime import in_checkout

    config, manager, calls, dropped, schedule = worker_case
    fixture, job = schedule()
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 0
    # Exercise publication separately with a running deployment and the same immutable recipe.
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='ready' WHERE instance=?", (fixture.built_from_instance,)
        )
    row = ledger.get_deployment(fixture.built_from_instance)
    description = in_checkout(app_repo).describe(row.instance).raw
    description["qdrant"] = {
        "alias_prefix": "opaque_",
        "collections": [{"family": "records", "spec": {}}],
    }
    adapter_overrides(describe={"json": description})
    ledger.record_app_description(row.instance, in_checkout(app_repo).describe(row.instance))
    row = ledger.get_deployment(row.instance)
    frozen = []

    def ready(*args):
        assert not frozen, "ready was polled after scaling to zero"
        return Ready({}, "ready", qdrant_url=config.infra.qdrant_url)

    monkeypatch.setattr("cobox.hangar.app.Adapter.ready", ready)
    monkeypatch.setattr(
        fixtures,
        "freeze_databases",
        lambda *a, **kw: frozen.append(True) or {"size_bytes": 1, "database_sizes": {}},
    )
    client_type = httpx.Client
    monkeypatch.setattr(
        "cobox.fixtures.qdrant.httpx.Client",
        lambda **kw: client_type(
            **kw, transport=httpx.MockTransport(lambda request: httpx.Response(200, json={}))
        ),
    )

    def capture(*args, **kwargs):
        assert frozen
        return {"collections": []}

    monkeypatch.setattr("cobox.fixtures.qdrant.capture", capture)
    definition = json.loads((Path(fixture.artifacts_dir) / "contract-recipe.json").read_text())
    assert (
        fixtures._publish_evidence(config, ledger, fixture, row, definition, prepare={}, verify={})[
            "size_bytes"
        ]
        == 1
    )


@pytest.mark.parametrize("failure", ["ledger", "family", "dirty"])
def test_retarget_failures_keep_checkout_consistent_with_apply_boundary(
    config, ledger, retarget_case, app_repo, monkeypatch, failure
):
    from cobox.core.ledger import LedgerError
    from cobox.hangar.app.runtime import in_checkout

    current, source, revision, log = retarget_case
    if failure == "dirty":
        original = in_checkout(app_repo).describe

        def describe(self, instance):
            (app_repo / "input.txt").write_text("preserve these edits")
            return original(instance)

        monkeypatch.setattr("cobox.hangar.app.Adapter.describe", describe)
    else:
        error = (
            LedgerError("ledger write failed")
            if failure == "ledger"
            else KeyError("removed family")
        )

        def fail(*args, **kwargs):
            raise error

        monkeypatch.setattr(ledger, "record_app_description", fail)
    with pytest.raises(RuntimeError):
        retarget_deployment(config, ledger, current.instance, revision, source=source, owner="next")
    assert git(app_repo, "rev-parse", "HEAD") == (
        current.revision if failure == "dirty" else revision
    )
    assert ledger.get_deployment(current.instance).revision == (
        current.revision if failure == "dirty" else revision
    )
    assert ledger.get_deployment(current.instance).state == "degraded"
    assert all(item["status"] == "released" for item in ledger.list_leases())
    if failure == "dirty":
        assert (app_repo / "input.txt").read_text() == "preserve these edits"


@pytest.mark.parametrize(
    "stored",
    [
        {"json": {"schema": 1, "inputs": "different:stored", "summary": "different corpus"}},
        {"exit_code": 1},
        {"exit_code": 2},
        {"stdout": "bad json"},
        {"json": {"schema": 1, "inputs": ""}},
    ],
)
def test_stored_inputs_must_reproduce_claim_before_publication(
    worker_case, app_repo, ledger, adapter_overrides, stored
):
    _, manager, calls, _, schedule = worker_case
    fixture, job = schedule()
    assert fixture.inputs == "sha256:fake-inputs"
    adapter_overrides(**{"fixture inputs": {"stored": stored}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    failed = manager.registry.get(fixture.id)
    assert failed.state == "failed"
    assert (
        "recipe inputs not reproducible" in failed.notes
        if "json" in stored and stored["json"]["inputs"]
        else "fixture inputs inspection unavailable" in failed.notes and "repro=" in failed.notes
    )
    assert not ledger.get_deployment(fixture.built_from_instance).adapter_unknown
    observed = [json.loads(line) for line in calls.read_text().splitlines()]
    assert "fixture verify" in [entry["command"] for entry in observed]
    assert "freeze" not in [entry["command"] for entry in observed]
    assert not (Path(fixture.artifacts_dir) / "receipt.json").exists()


def test_unknown_stored_inputs_can_resume_and_publish_after_repair(
    worker_case, app_repo, ledger, adapter_overrides
):
    config, manager, _, _, schedule = worker_case
    fixture, job = schedule()
    adapter_overrides(**{"fixture inputs": {"stored": {"exit_code": 1}}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    ledger.finish_job(job, "failed", error="stored inputs unavailable")
    retained = ledger.get_deployment(fixture.built_from_instance)
    assert retained.state == "retained" and not retained.adapter_unknown
    assert "fixture inputs" not in retained.adapter_unknown_sources
    failed = manager.registry.get(fixture.id)
    assert "fixture inputs inspection unavailable" in failed.notes and "repro=" in failed.notes
    assert all(item["status"] == "released" for item in ledger.list_leases())
    adapter_overrides()
    resumed = manager.resume(fixture.id)
    # The resume worker runs in the state directory, as `python -m cobox.fixtures resume`.
    resume_source = config.state_dir
    assert (
        _worker_build(
            fixture.id, resume_source, resumed["job"]["id"], resume=True, hooks=HangarFixtureHooks()
        )
        == 0
    )
    assert manager.registry.get(fixture.id).state == "ready"
    assert not ledger.get_deployment(fixture.built_from_instance).adapter_unknown


def test_legacy_retained_build_resolves_claim_inputs_and_publishes_on_resume(
    worker_case, app_repo, ledger, adapter_overrides
):
    config, manager, calls, _, schedule = worker_case
    fixture, job = schedule()
    adapter_overrides(**{"fixture prepare": {"exit_code": 2}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    ledger.finish_job(job, "failed", error="prepare failed")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET inputs=NULL, inputs_summary=NULL WHERE id=?", (fixture.id,)
        )
    for cache in (config.state_dir / "fixture-inputs").glob("*.json"):
        cache.unlink()
    adapter_overrides()
    resumed = manager.resume(fixture.id)
    assert resumed["fixture"]["inputs"] == fixture.inputs
    assert resumed["fixture"]["inputs_summary"] == fixture.inputs_summary
    assert (
        _worker_build(
            fixture.id, app_repo, resumed["job"]["id"], resume=True, hooks=HangarFixtureHooks()
        )
        == 0
    )
    assert manager.registry.get(fixture.id).state == "ready"
    observed = [json.loads(line) for line in calls.read_text().splitlines()]
    target_calls = [
        c for c in observed if c["command"] == "fixture inputs" and "--artifacts" not in c["argv"]
    ]
    # Claim, the first worker's check, resume's backfill and the resumed worker's check.
    assert len(target_calls) == 4


def test_build_preserves_recipe_inputs_timeout_through_publication(
    worker_case, app_repo, adapter_overrides, monkeypatch
):
    from cobox.hangar.app import Adapter

    _, manager, _, _, schedule = worker_case
    adapter_overrides(
        **{
            "fixture recipe": {
                "json": {
                    "schema": 1,
                    "recipe": {"opaque": True},
                    "manual": False,
                    "state_file": "state.json",
                    "timeouts": {"setup_s": 30, "prepare_s": 30, "verify_s": 30, "inputs_s": 17},
                }
            }
        }
    )
    observed = []
    original = Adapter.fixture_inputs

    def inputs(adapter, recipe, artifacts=None, *, timeout=600):
        observed.append((artifacts is not None, timeout))
        return original(adapter, recipe, artifacts, timeout=timeout)

    monkeypatch.setattr(Adapter, "fixture_inputs", inputs)
    fixture, job = schedule()
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 0
    assert manager.registry.get(fixture.id).state == "ready"
    assert observed == [(False, 17), (False, 17), (True, 17)]


def test_joined_fixture_build_receipt_includes_child_start_runtime(
    worker_case, ledger, app_repo, monkeypatch
):
    from test_attempts import begin

    from cobox.attempts import project, recover
    from cobox.core import attempts

    _, manager, _, _, schedule = worker_case
    for name in ("builder", "joiner"):
        begin(ledger.database, name, kind="build_fixture")
        with attempts.bound(ledger.database, name):
            fixture, job_id = schedule()
            project(ledger.database, name, manager._result(fixture, reused=name == "joiner"))
    assert len(ledger.list_jobs()) == 1
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 0
    # Drain real adapter timings before installing the synthetic timeline.
    assert attempts.flush(ledger.database, timeout=5)
    with ledger.database.transaction() as connection:
        child = connection.execute("SELECT id FROM job WHERE id != ?", (job_id,)).fetchone()[0]
        connection.execute(
            "UPDATE job SET created_at='2026-01-01T00:00:01Z', "
            "started_at='2026-01-01T00:00:02Z', finished_at='2026-01-01T00:00:08Z', "
            "slot_released_at='2026-01-01T00:00:08Z', state='succeeded' WHERE id=?",
            (child,),
        )
        connection.execute(
            "UPDATE job SET finished_at='2026-01-01T00:00:10Z', state='succeeded' WHERE id=?",
            (job_id,),
        )
        connection.execute("UPDATE attempt SET adapter_seconds=0, adapter_started_at=NULL")
    monkeypatch.setattr(attempts, "now", lambda: "2026-01-01T00:00:10Z")
    recover(ledger)
    attempts.flush(ledger.database)
    record = attempts.get(ledger.database, "joiner")
    assert record["outcome"] == "succeeded"
    assert record["run_seconds"] == record["application_seconds"] == 6
    assert record["cobox_seconds"] == 4
    assert attempts.get(ledger.database, "builder")["application_seconds"] == 6


def test_fresh_fixture_start_failure_stops_nested_start_before_cleanup(
    worker_case,
    ledger,
    app_repo,
    adapter_overrides,
    monkeypatch,
):
    config, manager, calls, dropped, schedule = worker_case
    fixture, job_id = schedule()
    adapter_overrides(
        ready={
            "json": {
                "schema": 1,
                "state": "starting",
                "stalled": "permanent",
                "reason": "build cannot recover",
                "progress": "new",
                "waiting": "remote pool",
            }
        }
    )
    stops = []

    def stop(unit, **kw):
        if kw.get("before_stop"):
            kw["before_stop"]()
        stops.append(unit)

    monkeypatch.setattr("cobox.core.units.stop", stop)
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1
    start_job = next(job for job in ledger.list_jobs() if job.job_class == "build")
    assert stops[0] == start_job.unit_name
    assert start_job.state == "cancelled" and "build cannot recover" in start_job.error
    assert "waiting: remote pool" in start_job.error
    assert ledger.get_job(job_id).state == "running"
    assert ledger.get_deployment(fixture.built_from_instance).state == "gone"
    assert manager.registry.get(fixture.id).state == "failed"
    assert "stop" in [json.loads(line)["command"] for line in calls.read_text().splitlines()]
    assert ledger.job_stop_reason(start_job.id) == start_job.error


def test_retained_fixture_start_failure_stops_build_and_retains_resources(
    worker_case,
    ledger,
    app_repo,
    adapter_overrides,
    monkeypatch,
):
    config, manager, calls, dropped, schedule = worker_case
    fixture, job_id = schedule()
    adapter_overrides(**{"fixture prepare": {"exit_code": 7}})
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1
    ledger.finish_job(job_id, "failed", error="prepare failed")
    adapter_overrides(
        ready={
            "json": {
                "schema": 1,
                "state": "starting",
                "stalled": "permanent",
                "reason": "retained build stuck",
            }
        }
    )
    resumed = manager.resume(fixture.id)
    resume_id = resumed["job"]["id"]
    stops = []

    def stop(unit, **kw):
        kw["before_stop"]()
        assert ledger.job_stop_reason(resume_id)
        assert ledger.get_deployment(fixture.built_from_instance).readiness_failure
        stops.append((unit, kw["wait"]))

    monkeypatch.setattr("cobox.core.units.stop", stop)
    assert (
        _worker_build(fixture.id, app_repo, resume_id, resume=True, hooks=HangarFixtureHooks()) == 1
    )
    assert stops == [(resumed["job"]["unit_name"], False)]
    assert "retained build stuck" in ledger.job_stop_reason(resume_id)
    row = ledger.get_deployment(fixture.built_from_instance)
    assert row.state == "retained" and row.retained_fixture_id == fixture.id
    assert row.readiness_failure and "cobox fixture resume" in row.readiness_failure
    assert "stop" not in [json.loads(line)["command"] for line in calls.read_text().splitlines()]
    assert Path(fixture.artifacts_dir).is_dir()


def test_retained_self_stop_signal_keeps_stop_record_during_cleanup(
    worker_case,
    ledger,
    app_repo,
    adapter_overrides,
    monkeypatch,
):
    import signal

    config, manager, calls, dropped, schedule = worker_case
    fixture, job_id = schedule()
    adapter_overrides(**{"fixture prepare": {"exit_code": 7}})
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1
    ledger.finish_job(job_id, "failed", error="prepare failed")
    adapter_overrides(
        ready={
            "json": {
                "schema": 1,
                "state": "starting",
                "stalled": "permanent",
                "reason": "retained build stuck",
            }
        }
    )
    resumed = manager.resume(fixture.id)
    resume_id = resumed["job"]["id"]

    def stop(unit, **kw):
        kw["before_stop"]()
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)

    monkeypatch.setattr("cobox.core.units.stop", stop)
    assert (
        _worker_build(fixture.id, app_repo, resume_id, resume=True, hooks=HangarFixtureHooks()) == 1
    )
    assert "retained build stuck" in ledger.job_stop_reason(resume_id)
    assert not any(e.kind == "job.stop_failed" for e in ledger.list_events())
    assert ledger.get_deployment(fixture.built_from_instance).state == "retained"


@pytest.mark.parametrize("unknown", [False, True])
def test_fresh_fixture_ceiling_note_keeps_verdict_and_fixture_command(
    worker_case, ledger, app_repo, adapter_overrides, monkeypatch, unknown
):
    from cobox.cli import parser

    config, manager, calls, dropped, schedule = worker_case
    fixture, job_id = schedule()
    adapter_overrides(
        ready={"exit_code": 7}
        if unknown
        else {"json": {"schema": 1, "state": "starting", "reason": "building"}}
    )
    original_init = Provisioner.__init__

    def init(self, *a, **kw):
        original_init(self, *a, **kw)
        self.readiness_timeout = 0.01
        self.poll_interval = 0.01

    monkeypatch.setattr(Provisioner, "__init__", init)
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1
    failed = manager.registry.get(fixture.id)
    row = ledger.get_deployment(fixture.built_from_instance)
    assert failed.state == "failed" and "readiness ceiling expired" in failed.notes
    assert "cobox destroy builder" not in failed.notes
    command = f"cobox fixture show {fixture.id}"
    assert command in failed.notes
    parser().parse_args(command.split()[1:])
    assert row.state == ("starting" if unknown else "gone")
    if unknown:
        assert row.readiness_failure in failed.notes
        assert "unknown since" in failed.notes


def test_fixture_sigterm_during_cleanup_is_consumed_and_claim_resolved(
    worker_case, ledger, app_repo, adapter_overrides, monkeypatch
):
    import os
    import signal

    config, manager, calls, dropped, schedule = worker_case
    fixture, job_id = schedule()
    adapter_overrides(**{"fixture prepare": {"exit_code": 7}})
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1
    ledger.finish_job(job_id, "failed", error="prepare failed")
    adapter_overrides(
        ready={
            "json": {
                "schema": 1,
                "state": "starting",
                "stalled": "permanent",
                "reason": "still stuck",
            }
        }
    )
    resumed = manager.resume(fixture.id)
    monkeypatch.setattr("cobox.core.units.stop", lambda *a, **kw: kw["before_stop"]())
    original_cleanup = fixtures._cleanup_failed_build_deployment
    delivered = []

    def cleanup(*a, **kw):
        # Deliver after systemctl queued a self-stop and the except block began.
        os.kill(os.getpid(), signal.SIGTERM)
        delivered.append(True)
        return original_cleanup(*a, **kw)

    monkeypatch.setattr(fixtures, "_cleanup_failed_build_deployment", cleanup)
    previous = signal.getsignal(signal.SIGTERM)
    assert (
        _worker_build(
            fixture.id, app_repo, resumed["job"]["id"], resume=True, hooks=HangarFixtureHooks()
        )
        == 1
    )
    assert delivered and signal.getsignal(signal.SIGTERM) == previous
    assert manager.registry.get(fixture.id).state == "failed"
    assert ledger.get_deployment(fixture.built_from_instance).state == "retained"
    assert "still stuck" in ledger.job_stop_reason(resumed["job"]["id"])


def test_fixture_cancel_before_registration_cleans_provisional_row(
    worker_case, ledger, app_repo, monkeypatch
):
    import signal

    from cobox.core.ledger import LedgerError

    config, manager, calls, dropped, schedule = worker_case
    fixture, job_id = schedule()

    def cancel(self, *a, **kw):
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)

    monkeypatch.setattr(Provisioner, "_copy_secrets", cancel)
    assert _worker_build(fixture.id, app_repo, job_id, hooks=HangarFixtureHooks()) == 1
    with pytest.raises(LedgerError, match="does not exist"):
        ledger.get_deployment(fixture.built_from_instance)
    failed = manager.registry.get(fixture.id)
    assert failed.state == "failed" and "build cancelled" in failed.notes
    assert "could not destroy" not in failed.notes
    assert not any(json.loads(line)["command"] == "stop" for line in calls.read_text().splitlines())


def test_inputs_changed_after_claim_refuse_build_before_any_work(
    worker_case, app_repo, app_revision, ledger, adapter_overrides
):
    _, manager, calls, _, schedule = worker_case
    fixture, job = schedule()
    assert fixture.inputs == "sha256:fake-inputs"
    calls.unlink()
    # The data outside the repository changed while the build waited for admission.
    adapter_overrides(
        **{"fixture inputs": {"json": {"schema": 1, "inputs": "sha256:new", "summary": "new"}}}
    )
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    failed = manager.registry.get(fixture.id)
    assert failed.state == "failed"
    assert (
        "inputs_changed: recipe corpus inputs changed since the claim, before prepare: "
        "claim sha256:fake-inputs, now sha256:new (new); next: cobox fixture build "
        f"--recipe corpus --rev {fixture.source_rev} --source {app_repo}"
    ) in failed.notes
    names = [json.loads(line)["command"] for line in calls.read_text().splitlines()]
    assert names == ["fixture inputs"]
    assert fixture.built_from_instance not in {d["instance"] for d in ledger.list_deployments()}


def test_unknown_inputs_after_claim_refuse_build_before_any_work(
    worker_case, app_repo, ledger, adapter_overrides
):
    _, manager, calls, _, schedule = worker_case
    fixture, job = schedule()
    calls.unlink()
    adapter_overrides(**{"fixture inputs": {"exit_code": 2, "stderr": "data directory unreadable"}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    failed = manager.registry.get(fixture.id)
    assert failed.state == "failed"
    assert "fixture inputs inspection unavailable" in failed.notes
    assert "next: fix the adapter's fixture inputs, then cobox fixture build" in failed.notes
    names = [json.loads(line)["command"] for line in calls.read_text().splitlines()]
    assert names == ["fixture inputs"]
    assert fixture.built_from_instance not in {d["instance"] for d in ledger.list_deployments()}


def test_inputs_changed_before_resume_keep_the_retained_build_and_refuse(
    worker_case, app_repo, ledger, adapter_overrides
):
    _, manager, calls, _, schedule = worker_case
    fixture, job = schedule()
    adapter_overrides(**{"fixture prepare": {"exit_code": 2}})
    assert _worker_build(fixture.id, app_repo, job, hooks=HangarFixtureHooks()) == 1
    ledger.finish_job(job, "failed", error="prepare failed")
    adapter_overrides(**{"fixture inputs": {"json": {"schema": 1, "inputs": "sha256:new"}}})
    resumed = manager.resume(fixture.id)
    calls.unlink()
    assert (
        _worker_build(
            fixture.id, app_repo, resumed["job"]["id"], resume=True, hooks=HangarFixtureHooks()
        )
        == 1
    )
    failed = manager.registry.get(fixture.id)
    assert failed.state == "failed"
    assert "claim sha256:fake-inputs, now sha256:new;" in failed.notes
    assert (
        f"next: cobox fixture discard {fixture.id}, then cobox fixture build --recipe corpus "
        f"--rev {fixture.source_rev};"
    ) in failed.notes
    names = [json.loads(line)["command"] for line in calls.read_text().splitlines()]
    assert names == ["fixture inputs"]
    assert ledger.get_deployment(fixture.built_from_instance).state == "retained"
