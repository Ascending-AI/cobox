"""Apps that run as host processes on a box without Kubernetes (ADR 0021)."""

from __future__ import annotations

from dataclasses import replace
from unittest.mock import Mock

import pytest
from test_pause import Cluster, deployment, job
from test_provision import provisioner  # noqa: F401  (fixture)

from cobox.core import infra, kubernetes, ownership, runtimes
from cobox.hangar import recovery
from cobox.hangar.app.manifest import AppContractError, _parse
from cobox.hangar.pause import pause_deployment
from cobox.hangar.resume import resume_deployment


def host_row(ledger, config):
    """A ready managed deployment whose app declares the host runtime."""
    deployment(ledger, config)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET runtime='host', fork_created=1 WHERE instance='sample'"
        )
    return ledger.get_deployment("sample")


def test_runtime_comes_from_cobox_yaml(tmp_path):
    base = "schema: 1\napp: appb\nadapter: [python3, a.py]\n"
    assert _parse(base, checkout=tmp_path).runtime == "kubernetes"
    assert _parse(base + "runtime: host\n", checkout=tmp_path).runtime == "host"
    assert _parse(base + "runtime: container\n", checkout=tmp_path).runtime == "container"
    with pytest.raises(AppContractError, match="runtime must be kubernetes, host, or container"):
        _parse(base + "runtime: vm\n", checkout=tmp_path)
    assert runtimes.for_runtime("host") is runtimes.HOST
    assert runtimes.for_runtime("kubernetes") is runtimes.KUBERNETES
    assert runtimes.for_runtime("container") is runtimes.CONTAINER
    assert runtimes.KUBERNETES.resumes_in_place and not runtimes.HOST.resumes_in_place
    assert runtimes.CONTAINER.resumes_in_place


def test_manifest_secrets_are_optional(tmp_path):
    manifest = _parse("schema: 1\napp: appb\nadapter: [python3, a.py]\n", checkout=tmp_path)
    assert manifest.secrets is None
    with pytest.raises(AppContractError, match="relative path"):
        _parse("schema: 1\napp: x\nsecrets: /abs\nadapter: [a]\n", checkout=tmp_path)


def test_postgres_runs_in_a_docker_container(config):
    docker = replace(
        config,
        infra=replace(
            config.infra,
            postgres_namespace=None,
            postgres_target=None,
            postgres_container="appb-postgres-1",
        ),
    )
    assert infra.postgres_exec(docker, interactive=True) == [
        "docker",
        "exec",
        "-i",
        "appb-postgres-1",
    ]
    assert infra.postgres_exec(config)[0] == "kubectl"


def test_a_box_without_kubernetes_never_pins_a_kubeconfig(config, monkeypatch):
    monkeypatch.setattr(kubernetes.shell, "run", lambda *a, **k: pytest.fail("kubectl called"))
    kubernetes.pin_kubeconfig(replace(config, kubernetes=False))


def test_a_host_stack_is_anchored_by_its_fork_alone(config, ledger, monkeypatch):
    row = host_row(ledger, config)
    monkeypatch.setattr(ownership.shell, "run", lambda *a, **k: pytest.fail("kubectl called"))
    monkeypatch.setattr(ownership, "read_namespace", lambda *_: pytest.fail("namespace read"))
    monkeypatch.setattr(
        ownership,
        "read_fork",
        lambda *_, **__: ownership.Stamp(
            {"daemon": config.require_daemon_id(), "deployment": row.uid, "instance": "sample"}
        ),
    )
    runtimes.HOST.create_anchor(config, row, row.namespace, ledger=ledger)
    ownership.check_anchor(config, row, "stop", ledger=ledger)
    runtimes.HOST.delete_anchor(config, row, ledger=ledger)
    # A fork without Cobox's stamp anchors nothing, so effects refuse instead of passing.
    monkeypatch.setattr(ownership, "read_fork", lambda *_, **__: ownership.Stamp())
    with pytest.raises(ownership.NotOwned, match="carries no cobox stamp"):
        ownership.check_anchor(config, row, "stop", ledger=ledger)


def test_pausing_a_host_stack_stops_its_unit_and_scales_nothing(config, ledger, monkeypatch):
    host_row(ledger, config)
    job(ledger, config)
    cluster = Cluster(ledger)
    monkeypatch.setattr("cobox.core.shell.run", cluster.run)
    result = pause_deployment(config, ledger, "sample")
    assert result["deployment"]["state"] == "paused"
    assert result["pause"]["replicas"] == [] and result["pause"]["cronjobs"] == []
    assert cluster.commands == [["systemctl", "--user", "stop", "cobox-tilt-sample"]]
    # Recovery observes the start unit pause stopped, not an unknown supervisor.
    assert recovery.recorded_supervisor(ledger, ledger.get_deployment("sample")) == (
        "cobox-tilt-sample"
    )


def test_resuming_a_host_stack_is_recovery(config, ledger, monkeypatch):
    host_row(ledger, config)
    ledger.begin_pause("sample")
    ledger.record_pause_resources("sample", [], [])
    ledger.complete_pause("sample")
    monkeypatch.setattr(ownership, "preflight", lambda *a, **k: None)
    monkeypatch.setattr("cobox.hangar.resume.port_reservations.require", lambda *a, **k: None)
    schedule = Mock(
        return_value={"deployment": {"state": "ready"}, "lease": {"id": "lease"}, "action": "x"}
    )
    monkeypatch.setattr(recovery, "schedule", schedule)
    result = resume_deployment(config, ledger, "sample", owner="casey", ttl="1h")
    assert result == {"deployment": {"state": "ready"}, "lease": {"id": "lease"}}
    (_, row), options = schedule.call_args
    assert row.instance == "sample" and row.state == "paused"
    assert options["revision"] == "rev" and options["owner"] == "casey"


@pytest.mark.parametrize("runtime", ["host", "kubernetes"])
def test_recovery_admits_a_paused_stack_only_when_its_supervisor_is_the_stack(
    config, ledger, runtime
):
    deployment(ledger, config)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET runtime=?, state='paused', fork_created=1 "
            "WHERE instance='sample'",
            (runtime,),
        )
    with pytest.raises(recovery.RecoveryRefused) as refused:
        recovery.check(
            config,
            ledger,
            ledger.get_deployment("sample"),
            owner="casey",
            revision="rev",
            fixture_id="fixture",
            build_mode="fastbuild",
        )
    # Both refuse here (the test row is incomplete), but only Kubernetes on its state.
    assert ("cannot recover from paused" in str(refused.value)) is (runtime == "kubernetes")


def test_gc_never_reads_a_host_namespace_as_missing(config, ledger, tmp_path):
    host_row(ledger, config)
    ledger.release_all_deployment_leases("sample")
    ledger.set_deployment_state("sample", "degraded", notes="server exited")
    for item in ledger.list_jobs():
        ledger.finish_job(item.id, "succeeded")
    rules = [
        reason["rule"]
        for _, reason in ledger.gc_candidates(
            "1s", namespace_names=set(), protected=(), pr_state=lambda d: {}
        )
    ]
    assert "namespace_missing" not in rules


def test_without_kubernetes_a_kubernetes_row_makes_namespaces_unknown(config, ledger):
    from cobox.hangar.discovery import Discovery

    deployment(ledger, config)
    discovery = Discovery(replace(config, kubernetes=False))
    discovery.ledger = ledger
    with pytest.raises(
        RuntimeError, match="Kubernetes is disabled.*sample.*next:.*kubernetes = true"
    ):
        discovery.namespace_names()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET runtime='host'")
    assert discovery.namespace_names() == set()


def test_a_kubernetes_app_is_refused_before_forking_on_a_box_without_kubernetes(
    provisioner,  # noqa: F811
    ledger,
    monkeypatch,
):
    provisioner.config = replace(provisioner.config, kubernetes=False)
    monkeypatch.setattr(provisioner, "_fork_checkout", Mock(side_effect=AssertionError("forked")))
    with pytest.raises(Exception, match="runs on Kubernetes, which this box's config disables"):
        provisioner.deploy(
            revision="HEAD",
            instance="sample",
            owner="owner",
            ttl="1h",
            create_fork=True,
            checkout=None,
        )
    assert not ledger.list_deployments()


def test_the_runtime_is_recorded_on_a_row_the_api_created_first(config, ledger, tmp_path):
    # The deploy API creates the provisional row before forking, then records the checkout.
    ledger.create_cobox_deployment(
        "sample",
        "",
        "owner",
        revision="rev",
        unit_name="cobox-tilt-sample",
        deploy_unit_name="deploy-unit",
        app="fakeapp",
        app_contract=1,
        exclusive_checkout=True,
    )
    ledger.record_provision_checkout(
        "sample",
        "deploy-unit",
        tmp_path,
        fork_created=True,
        owner="owner",
        revision="rev",
        app="fakeapp",
        fork_tool="forktool",
        runtime="host",
    )
    assert ledger.get_deployment("sample").runtime == "host"


def test_a_found_host_stack_is_recorded_as_one(ledger):
    ledger.adopt_deployment(
        dict(
            instance="found",
            namespace="appb-found",
            release="appb-found",
            app_host="127.0.0.1",
            base_url="http://127.0.0.1:61000",
            checkout_path="/workspace/fork",
            supervisor_pid=4242,
            state="ready",
            runtime="host",
        )
    )
    assert ledger.get_deployment("found").runtime == "host"


def test_a_host_stack_on_a_supplied_checkout_is_never_paused(config, ledger, monkeypatch):
    host_row(ledger, config)
    job(ledger, config)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET fork_created=0 WHERE instance='sample'")
    monkeypatch.setattr("cobox.core.shell.run", Cluster(ledger).run)
    with pytest.raises(Exception, match="supplied checkout and could not resume"):
        pause_deployment(config, ledger, "sample")
    assert ledger.get_deployment("sample").state == "ready"


def test_a_host_stack_exists_while_its_unit_runs_after_its_fork_is_gone(
    config, monkeypatch, tmp_path
):
    from types import SimpleNamespace

    from cobox.core import units

    gone = SimpleNamespace(checkout_path=str(tmp_path / "removed"), unit_name="cobox-start-x")
    monkeypatch.setattr(units, "show_properties", lambda *a, **k: "active")
    assert runtimes.HOST.exists(config, gone)
    monkeypatch.setattr(units, "show_properties", lambda *a, **k: "inactive")
    assert not runtimes.HOST.exists(config, gone)
    assert runtimes.HOST.exists(
        config, SimpleNamespace(checkout_path=str(tmp_path), unit_name=None)
    )


def test_runtime_lookup_is_strict():
    assert runtimes.for_runtime(None) is runtimes.KUBERNETES
    with pytest.raises(ValueError, match="unknown runtime"):
        runtimes.for_runtime("vm")


def test_postgres_container_replaces_the_kubectl_target(config):
    with pytest.raises(ValueError, match="replaces postgres_namespace"):
        replace(config.infra, postgres_container="appb-postgres-1")


def test_the_api_records_the_runtime_when_it_creates_the_row(ledger):
    ledger.create_cobox_deployment(
        "sample", "", "owner", revision="rev", unit_name="u", deploy_unit_name="d", runtime="host"
    )
    assert ledger.get_deployment("sample").runtime == "host"


def test_freezing_a_host_build_stops_its_unit_and_never_reads_a_namespace(
    config, tmp_path, monkeypatch, ledger, managed
):
    import json

    from cobox.core import units
    from cobox.fixtures import manager as fixtures

    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET runtime='host' WHERE instance=?", (row.instance,))

    def run(argv, **kwargs):
        from app_support import ownership_read

        answer = ownership_read(argv, ledger)
        if answer is not None:
            return answer
        pytest.fail(f"a host freeze runs no command: {argv}")

    stopped = []
    monkeypatch.setattr(fixtures.shell, "run", run)
    monkeypatch.setattr(ownership, "read_namespace", lambda *_: pytest.fail("namespace read"))
    monkeypatch.setattr(units, "stop", lambda unit, **_: stopped.append(unit))
    monkeypatch.setattr(fixtures, "database_existence", lambda *a, **k: set())
    sql = []
    monkeypatch.setattr(fixtures, "postgres_sql", lambda statement, **k: sql.append(statement))
    monkeypatch.setattr(fixtures, "database_sizes", lambda *a, **k: {"size_bytes": 1})
    path = tmp_path / "replicas.json"
    deployment = ledger.get_deployment(row.instance)
    fixtures.freeze_databases(
        deployment.namespace,
        {"role": "source_db"},
        {"role": "cobox_fx_target"},
        path,
        config=config,
        fixture_id="fixture",
        deployment=deployment,
    )
    assert stopped == [deployment.unit_name]
    assert json.loads(path.read_text()) == {}
    assert any('TEMPLATE "source_db"' in statement for statement in sql)


def test_a_same_named_process_elsewhere_is_never_a_host_deployment(
    config, ledger, managed, app_repo, adapter_overrides, tmp_path
):
    from cobox.hangar.discovery import Discovery

    current = managed()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET runtime='host', tilt_pid=NULL WHERE instance=?",
            (current.instance,),
        )
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    adapter_overrides(
        discover={
            "json": {
                "schema": 1,
                "stacks": [{"instance": current.instance, "checkout": str(elsewhere), "pid": 999}],
            }
        },
    )
    Discovery(replace(config, repository=app_repo)).reconcile(ledger)
    assert ledger.get_deployment(current.instance).supervisor_pid is None
