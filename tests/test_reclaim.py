import json
import subprocess
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import httpx
import pytest
from test_daemon_leases import NOW, record

from cobox.core import daemon_leases, ownership, shell, units
from cobox.core.ledger import LedgerError
from cobox.fixtures import manager as fixtures
from cobox.fixtures import qdrant as qdrant_fixtures
from cobox.hangar import reclaim, unclaimed
from cobox.hangar.app import AppContractError
from cobox.hangar.app.manifest import LegacyManifestError
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.gc import GarbageCollector


@pytest.fixture
def case(config, ledger, app_repo, monkeypatch):
    from functools import partial

    monkeypatch.setattr(
        units,
        "supervisor_for_process",
        partial(units.supervisor_for_process, proc_root=app_repo.parent / "fake-proc"),
    )
    instance, uid, predecessor = "d123-test", "incarnation", "d123"
    config = replace(config, repository=app_repo)
    ledger.config = config
    own = config.require_daemon_id()
    old = {"daemon": predecessor, "deployment": uid}
    marker = ownership.marker_path(app_repo)
    marker.write_text(json.dumps(old | {"instance": instance, "created": True}))
    description = in_checkout(app_repo, config).describe(instance)
    namespace = [ownership.Stamp(old)]
    databases = {name: old.copy() for name in description.databases.values()}
    metadata = {"application": "keep", "cobox": old.copy()}
    description = replace(
        description,
        qdrant={"alias_prefix": "d123_", "collections": [{"family": "docs", "spec": {}}]},
    )
    adapter = SimpleNamespace(
        manifest=SimpleNamespace(app="fakeapp"), describe=lambda instance: description
    )
    monkeypatch.setattr(reclaim, "in_checkout", lambda *args: adapter)
    record(ledger, monkeypatch)
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "other-boot")
    monkeypatch.setattr(daemon_leases, "utc_now", lambda: NOW)
    monkeypatch.setattr(ownership, "read_namespace", lambda name: namespace[0])
    real_run = shell.run
    patches = []

    def run(argv, **kwargs):
        if argv[:3] == ["kubectl", "patch", "namespace"]:
            patch = json.loads(argv[-1])
            assert namespace[0].value == old
            assert patch[0]["value"] == predecessor and patch[1]["value"] == uid
            assert ledger.get_deployment(instance).taken_from_daemon == predecessor
            namespace[0] = ownership.Stamp({"daemon": own, "deployment": uid})
            patches.append("namespace")
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:3] == ["gh", "pr", "list"]:
            return subprocess.CompletedProcess(argv, 0, "[]", "")
        return real_run(argv, **kwargs)

    monkeypatch.setattr(shell, "run", run)
    monkeypatch.setattr(fixtures, "database_existence", lambda names, **kwargs: set(names))
    monkeypatch.setattr(
        fixtures, "read_database_stamp", lambda name, **kwargs: ownership.Stamp(databases[name])
    )

    def stamp(name, value, *, previous, **kwargs):
        assert databases[name] in [previous, value]
        assert ledger.get_deployment(instance).uid == uid
        databases[name] = value.copy()
        patches.append(name)

    monkeypatch.setattr(fixtures, "stamp_database", stamp)
    monkeypatch.setattr(
        unclaimed,
        "databases",
        lambda config: [
            unclaimed.Resource(
                "database",
                "d123_template",
                ownership.Stamp({"daemon": predecessor, "fixture": "d123-fixture"}),
            )
        ],
    )

    def respond(request):
        if request.url.path == "/aliases":
            answer = {"aliases": [{"alias_name": "d123_docs__tenant", "collection_name": "data"}]}
        elif request.url.path == "/collections":
            answer = {"collections": [{"name": "data"}]}
        elif request.method == "PATCH":
            assert metadata["cobox"] == old
            metadata.update(json.loads(request.content)["metadata"])
            patches.append("collection")
            answer = True
        else:
            answer = {"metadata": metadata.copy()}
        return httpx.Response(200, json={"status": "ok", "result": answer})

    @contextmanager
    def client(config):
        with httpx.Client(base_url="http://fake", transport=httpx.MockTransport(respond)) as client:
            yield client

    monkeypatch.setattr(qdrant_fixtures, "shared_client", client)
    stacks = [dict(instance=instance, checkout=str(app_repo), pid=12345)]
    discovery = SimpleNamespace(
        discover_deployments=lambda: stacks, namespace_names=lambda: {description.namespace}
    )
    destroyed = []

    def destroy(instance, *, reason):
        assert reason == f"deployment destroyed by GC: reclaimed from daemon {predecessor}"
        row = ledger.get_deployment(instance)
        assert row.uid == uid and row.taken_from_daemon == predecessor
        assert row.kind == "cobox" and not row.legacy
        assert namespace[0].daemon == own
        assert ownership.read_fork(app_repo).daemon == own
        assert all(stamp["daemon"] == own for stamp in databases.values())
        assert metadata["cobox"]["daemon"] == own
        destroyed.append(instance)
        ledger.set_deployment_state(instance, "gone")

    provisioner = SimpleNamespace(destroy=destroy)
    collector = GarbageCollector(config, ledger, discovery, provisioner)
    return SimpleNamespace(**locals())


def test_takeover_records_supported_incarnation_restamps_and_destroys(case, ledger):
    result = case.collector.collect()
    assert result["errors"] == []
    assert result["reclaim"] == [
        dict(
            instance=case.instance, resource="deployment", evidence=result["reclaim"][0]["evidence"]
        )
    ]
    assert (
        "lease expired" in result["reclaim"][0]["evidence"]
        and "boot id differs" in result["reclaim"][0]["evidence"]
    )
    row = ledger.get_deployment(case.instance)
    assert row.uid == case.uid and row.taken_from_daemon == case.predecessor
    assert row.unit_name == "cobox-d123-supervisor-d123-test"
    assert row.fork_created is True
    assert row.databases == case.description.databases and row.ports == case.description.ports
    assert row.qdrant == case.description.qdrant and row.app == "fakeapp"
    assert case.metadata["application"] == "keep" and case.destroyed == [case.instance]
    assert any(e.kind == "gc.taken_over" and case.uid in e.message for e in ledger.list_events())
    assert result["unclaimed"][0]["kind"] == "database"
    assert result["unclaimed"][0]["owner"] == case.predecessor


def test_dry_run_has_evidence_and_no_effect(case, ledger):
    result = case.collector.collect(dry_run=True)
    assert result["reclaim"][0]["instance"] == case.instance
    assert not case.destroyed and not case.patches
    assert ownership.read_fork(case.app_repo).daemon == case.predecessor
    with pytest.raises(LedgerError):
        ledger.get_deployment(case.instance)


@pytest.mark.parametrize(
    "guard",
    [
        "missing",
        "daemon",
        "uid",
        "instance",
        "protected",
        "describe",
        "legacy",
        "namespace",
        "no-lease",
        "alive",
        "process",
        "grace",
    ],
)
def test_unproven_or_mismatched_stack_is_left_alone(case, ledger, monkeypatch, guard):
    if guard == "missing":
        case.marker.unlink()
    elif guard in {"daemon", "uid", "instance"}:
        marker = json.loads(case.marker.read_text())
        marker[{"daemon": "daemon", "uid": "deployment", "instance": "instance"}[guard]] = "wrong"
        case.marker.write_text(json.dumps(marker))
    elif guard == "protected":
        ledger.config = case.collector.config = replace(case.config, protected=(case.instance,))
    elif guard in {"describe", "legacy"}:

        def fail(instance):
            raise (LegacyManifestError if guard == "legacy" else AppContractError)("bad manifest")

        case.adapter.describe = fail
    elif guard == "namespace":
        case.adapter.describe = lambda instance: replace(case.description, namespace="changed")
        monkeypatch.setattr(
            ownership,
            "read_namespace",
            lambda name: ownership.Stamp(
                case.old
                if name == case.description.namespace
                else {"daemon": "d123", "deployment": "other"}
            ),
        )
    elif guard == "no-lease":
        with ledger.database.transaction() as c:
            c.execute("DELETE FROM daemon_lease")
    elif guard == "alive":
        from cobox.core.models import timestamp

        with ledger.database.transaction() as c:
            c.execute("UPDATE daemon_lease SET expires_at=?", (timestamp(NOW.replace(year=2027)),))
    elif guard == "process":
        monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")
    elif guard == "grace":
        from cobox.core.models import timestamp

        with ledger.database.transaction() as c:
            c.execute("UPDATE daemon_lease_receiver SET started_at=?", (timestamp(NOW),))
    result = case.collector.collect()
    assert not case.destroyed and not case.patches and result["reclaim"] == []
    if guard != "alive":
        assert any(item["kind"] in {"deployment", "namespace"} for item in result["unclaimed"])
    else:
        assert not result["unclaimed"]
    with pytest.raises(LedgerError):
        ledger.get_deployment(case.instance)


@pytest.mark.parametrize("stage", ["recorded", "namespace", "database", "destroy"])
def test_interrupted_takeover_resumes_same_row(case, ledger, monkeypatch, stage):
    if stage == "recorded":
        real = reclaim._restamp

        def fail(*args):
            raise RuntimeError("interrupted after recording")

        monkeypatch.setattr(reclaim, "_restamp", fail)
    elif stage == "namespace":
        real = reclaim._fork

        def fail(*args):
            raise RuntimeError("interrupted after namespace")

        monkeypatch.setattr(reclaim, "_fork", fail)
    elif stage == "database":
        real = fixtures.stamp_database
        calls = []

        def fail(*args, **kwargs):
            if calls:
                raise RuntimeError("interrupted after first database")
            calls.append(True)
            return real(*args, **kwargs)

        monkeypatch.setattr(fixtures, "stamp_database", fail)
    else:
        real = case.provisioner.destroy
        case.provisioner.destroy = lambda instance, **_reason: (_ for _ in ()).throw(
            RuntimeError("destroy interrupted")
        )
    result = case.collector.collect()
    assert result["errors"] and not case.destroyed
    row = ledger.get_deployment(case.instance)
    assert row.uid == case.uid and row.taken_from_daemon == case.predecessor
    if stage == "recorded":
        monkeypatch.setattr(reclaim, "_restamp", real)
    elif stage == "namespace":
        monkeypatch.setattr(reclaim, "_fork", real)
    elif stage == "database":
        monkeypatch.setattr(fixtures, "stamp_database", real)
    else:
        case.provisioner.destroy = real
    # Recovery also works after its supervisor disappears from app discovery.
    case.stacks.clear()
    assert case.collector.collect()["errors"] == []
    assert case.destroyed == [case.instance]


@pytest.mark.parametrize("resource", ["database", "collection"])
def test_foreign_resource_uid_stops_cas(case, resource):
    if resource == "database":
        case.databases[next(iter(case.databases))] = case.old | {"deployment": "foreign"}
    else:
        case.metadata["cobox"] = case.old | {"deployment": "foreign"}
    result = case.collector.collect()
    assert result["errors"] and not case.destroyed
    assert any(item["kind"] in {"deployment", "namespace"} for item in result["unclaimed"])


def test_old_marker_does_not_claim_fork_creation(case, ledger):
    marker = json.loads(case.marker.read_text())
    del marker["created"]
    case.marker.write_text(json.dumps(marker))
    assert case.collector.collect()["errors"] == []
    assert ledger.get_deployment(case.instance).fork_created is False


def test_returning_predecessor_is_fenced_by_anchor(case, ledger):
    assert case.collector.collect()["errors"] == []
    old_config = replace(
        case.config, daemon_id="d123", state_dir=case.config.state_dir / "predecessor"
    )
    from conftest import copy_template_db

    copy_template_db(old_config.database_path)
    row = ledger.get_deployment(case.instance)
    with pytest.raises(ownership.NotOwned, match="owned by daemon"):
        ownership.check_anchor(old_config, row, "destroy")


@pytest.mark.parametrize(
    "owner,uid,predecessor,allowed",
    [
        ("d123", "incarnation", "d123", True),
        ("d123", "another", "d123", False),
        ("e123", "incarnation", "d123", False),
        ("d123", "incarnation", None, False),
    ],
)
def test_predecessor_unit_requires_exact_row_and_live_anchor(
    case, ledger, monkeypatch, owner, uid, predecessor, allowed
):
    assert case.collector.collect()["errors"] == []
    row = replace(ledger.get_deployment(case.instance), taken_from_daemon=predecessor)
    real_run = units.shell.run

    def run(argv, **kwargs):
        if argv[0] != "systemctl":
            return real_run(argv, **kwargs)
        return subprocess.CompletedProcess(
            argv, 0, f"COBOX_DAEMON_ID={owner} COBOX_DEPLOYMENT_UID={uid}", ""
        )

    monkeypatch.setattr(units.shell, "run", run)
    if allowed:
        units.stop(row.unit_name, config=case.config, deployment=row, ledger=ledger)
        case.namespace[0] = ownership.Stamp(case.old)
        with pytest.raises(ownership.NotOwned):
            units.stop(row.unit_name, config=case.config, deployment=row, ledger=ledger)
    else:
        with pytest.raises(ownership.NotOwned):
            units.stop(row.unit_name, config=case.config, deployment=row, ledger=ledger)


@pytest.mark.parametrize("anchor", ["namespace", "fork", "both"])
def test_returning_predecessor_cannot_stop_its_original_unit(case, ledger, monkeypatch, anchor):
    assert case.collector.collect()["errors"] == []
    if anchor == "namespace":
        case.marker.write_text(json.dumps(case.old | {"instance": case.instance}))
    elif anchor == "fork":
        case.namespace[0] = ownership.Stamp(case.old)
    row = replace(ledger.get_deployment(case.instance), taken_from_daemon=None)
    old_config = replace(case.config, daemon_id="d123", state_dir=case.config.state_dir / "old")
    from conftest import copy_template_db

    copy_template_db(old_config.database_path)
    real_run = units.shell.run
    stops = []

    def run(argv, **kwargs):
        if argv[0] != "systemctl":
            return real_run(argv, **kwargs)
        if argv[2] == "stop":
            stops.append(argv)
        return subprocess.CompletedProcess(
            argv, 0, f"COBOX_DAEMON_ID=d123 COBOX_DEPLOYMENT_UID={case.uid}", ""
        )

    monkeypatch.setattr(units.shell, "run", run)
    with pytest.raises(ownership.NotOwned):
        units.stop(row.unit_name, config=old_config, deployment=row)
    assert not stops


def test_no_lease_for_box_means_isolated_holder_never_touches_it(case, monkeypatch):
    from conftest import copy_template_db

    from cobox.core.db import Database
    from cobox.core.ledger import Ledger

    config = replace(case.config, daemon_id="a123", state_dir=case.config.state_dir / "holder")
    copy_template_db(config.database_path)
    ledger = Ledger(Database(config.database_path), config=config)
    case.namespace[0] = ownership.Stamp(case.old | {"daemon": "box"})
    case.marker.write_text(json.dumps(case.old | {"daemon": "box", "instance": case.instance}))
    result = {"errors": []}
    reclaim.collect(config, ledger, case.discovery, case.provisioner, result, dry_run=False)
    assert not case.destroyed and not case.patches and not result["reclaim"]
    assert result["unclaimed"][0]["owner"] == "box"
    assert result["unclaimed"][0]["reason"] == "holds no lease here"


def test_bad_stack_does_not_abort_gc_for_other_stacks(case):
    case.stacks.insert(0, dict(instance="bad/name", checkout=str(case.app_repo), pid=1))
    result = case.collector.collect()
    assert len(result["errors"]) == 1
    assert case.destroyed == [case.instance]


def test_renewal_under_takeover_lock_prevents_any_mutation(case, ledger, monkeypatch):
    from cobox.core.models import timestamp

    real = reclaim.lifecycle.deployment_lock

    @contextmanager
    def lock(*args):
        with real(*args):
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE daemon_lease SET expires_at=?", (timestamp(NOW.replace(year=2027)),)
                )
            yield

    monkeypatch.setattr(reclaim.lifecycle, "deployment_lock", lock)
    assert case.collector.collect()["reclaim"] == []
    assert not case.patches and not case.destroyed
    with pytest.raises(LedgerError):
        ledger.get_deployment(case.instance)


def test_live_owner_describe_failure_is_not_unclaimed(case, ledger):
    from cobox.core.models import timestamp

    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE daemon_lease SET expires_at=?", (timestamp(NOW.replace(year=2027)),)
        )

    def fail(instance):
        raise AppContractError("temporarily unavailable")

    case.adapter.describe = fail
    result = case.collector.collect()
    assert not result["unclaimed"] and not result["reclaim"]


def test_deployment_lock_reenters_only_in_same_thread(config):
    from concurrent.futures import ThreadPoolExecutor

    from cobox.hangar.lifecycle import OperationError, deployment_lock

    with deployment_lock(config, "sample"), deployment_lock(config, "sample"):

        def other_thread():
            with (
                pytest.raises(OperationError, match="already running"),
                deployment_lock(config, "sample"),
            ):
                pytest.fail("another thread entered the held lock")

        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(other_thread).result()
    with deployment_lock(config, "sample"):
        pass


def test_real_destroy_keeps_uncreated_checkout_and_removes_marker(case, ledger):
    from cobox.hangar.provision import Provisioner

    marker = json.loads(case.marker.read_text())
    marker.pop("created")
    case.marker.write_text(json.dumps(marker))
    provisioner = Provisioner(case.config, ledger, case.discovery)
    case.collector.provisioner = provisioner
    result = case.collector.collect()
    assert result["errors"] == []
    assert ledger.get_deployment(case.instance).state == "gone"
    assert case.app_repo.is_dir() and not case.marker.exists()


@pytest.mark.parametrize(
    "owner,uid,allowed", [("d123", "uid", True), ("d123", "other", False), ("e123", "uid", False)]
)
def test_supervisor_suffix_is_resolved_from_cgroup_and_verified(
    tmp_path, monkeypatch, owner, uid, allowed
):
    unit = "cobox-d123-supervisor-d123-test-jobid"
    (tmp_path / "123").mkdir()
    (tmp_path / "123/cgroup").write_text(
        f"0::/user.slice/user@1000.service/app.slice/{unit}.service\n"
    )
    monkeypatch.setattr(
        units, "read_stamp", lambda _: ownership.Stamp({"daemon": owner, "deployment": uid})
    )
    if allowed:
        assert (
            units.supervisor_for_process("d123", "uid", "d123-test", 123, proc_root=tmp_path)
            == unit
        )
    else:
        with pytest.raises(ownership.NotOwned):
            units.supervisor_for_process("d123", "uid", "d123-test", 123, proc_root=tmp_path)


def test_failed_destroy_reports_completed_authority_transfer(case):
    def fail(instance, *, reason):
        raise RuntimeError("destroy failed")

    case.provisioner.destroy = fail
    result = case.collector.collect()
    assert result["errors"] == [f"{case.instance}: destroy failed"]
    assert result["reclaim"][0]["instance"] == case.instance
    assert not any(item["kind"] in {"deployment", "namespace"} for item in result["unclaimed"])


def test_recorded_takeover_resumes_when_repository_discovery_fails(case, monkeypatch):
    real = reclaim._restamp

    def interrupt(*args):
        raise RuntimeError("interrupted after recording")

    monkeypatch.setattr(reclaim, "_restamp", interrupt)
    assert case.collector.collect()["errors"]
    monkeypatch.setattr(reclaim, "_restamp", real)

    def unavailable():
        raise AppContractError("repository discovery unavailable")

    case.discovery.discover_deployments = unavailable
    result = case.collector.collect()
    assert result["errors"] == ["reclaim discovery: repository discovery unavailable"]
    assert case.destroyed == [case.instance]
    assert result["reclaim"][0]["instance"] == case.instance


def test_failed_resumed_cas_cannot_fall_through_to_retention_destroy(case, ledger):
    case.databases[next(iter(case.databases))] = case.old | {"deployment": "foreign"}
    assert case.collector.collect()["errors"]
    ledger.set_deployment_state(case.instance, "degraded")
    result = case.collector.collect()
    assert result["errors"] and not result["deployments"]
    assert not case.destroyed


@pytest.mark.parametrize("protection", ["protected", "pinned", "unknown"])
@pytest.mark.parametrize("dry_run", [False, True])
def test_owner_lease_protection_prevents_takeover(case, ledger, protection, dry_run):
    with ledger.database.transaction() as connection:
        if protection == "unknown":
            connection.execute("UPDATE daemon_lease SET protected=NULL")
        else:
            connection.execute(
                f"UPDATE daemon_lease SET {protection}=?", (json.dumps([case.instance]),)
            )
    result = case.collector.collect(dry_run=dry_run)
    assert not result["errors"] and not result["reclaim"]
    report = next(
        item for item in result["unclaimed"] if item["kind"] in {"deployment", "namespace"}
    )
    assert (protection if protection != "unknown" else "protects everything") in report["reason"]
    assert not case.patches and not case.destroyed
    with pytest.raises(LedgerError):
        ledger.get_deployment(case.instance)


@pytest.mark.parametrize("signal", ["recent-refusal", "old-refusal"])
@pytest.mark.parametrize("swap", [0, 1, 2, 3, 4])
def test_death_proof_is_rechecked_before_each_swap_and_abandonment_resumes(
    case, ledger, monkeypatch, signal, swap
):
    from datetime import timedelta

    from test_daemon_leases import PAYLOAD

    original = reclaim._require_dead
    checks = []

    def check(config, ledger, daemon, instance, **kwargs):
        # _record and _restamp's entry precede the five effect checks:
        # namespace, fork, both databases, collection.
        checks.append(True)
        if len(checks) == swap + 3:
            refused_at = NOW if signal == "recent-refusal" else NOW - timedelta(hours=2)
            monkeypatch.setattr(daemon_leases, "utc_now", lambda: refused_at)
            with pytest.raises(daemon_leases.LeaseTakenOver):
                daemon_leases.renew(ledger, case.predecessor, **PAYLOAD)
            monkeypatch.setattr(daemon_leases, "utc_now", lambda: NOW)
            monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")
        return original(config, ledger, daemon, instance, **kwargs)

    monkeypatch.setattr(reclaim, "_require_dead", check)
    result = case.collector.collect()
    assert result["errors"] and "takeover abandoned:" in result["errors"][0]
    assert not case.destroyed and not result["reclaim"]
    report = next(
        item for item in result["unclaimed"] if item["kind"] in {"deployment", "namespace"}
    )
    assert report["next"] == "stop daemon d123's process 1234, then run cobox gc"
    assert any(
        e.kind == "gc.failed" and "takeover abandoned:" in e.message for e in ledger.list_events()
    )
    assert ledger.get_deployment(case.instance).taken_from_daemon == case.predecessor
    # No later swaps run, and no rollback changes the stamps that already moved.
    assert (case.namespace[0].daemon == case.own) == (swap > 0)
    assert (ownership.read_fork(case.app_repo).daemon == case.own) == (swap > 1)
    assert sum(value["daemon"] == case.own for value in case.databases.values()) == max(0, swap - 2)
    assert case.metadata["cobox"] == case.old
    monkeypatch.setattr(reclaim, "_require_dead", original)
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "other-boot")
    resumed = case.collector.collect()
    assert resumed["errors"] == [] and resumed["reclaim"]
    assert case.destroyed == [case.instance]
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT takeover_abandoned FROM deployment").fetchone()[0] is None


def test_refused_process_returning_immediately_after_record_abandons_without_swaps(
    case, ledger, monkeypatch
):
    from test_daemon_leases import PAYLOAD

    original = reclaim._record

    def record(*args):
        row = original(*args)
        with pytest.raises(daemon_leases.LeaseTakenOver):
            daemon_leases.renew(ledger, case.predecessor, **PAYLOAD)
        monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")
        return row

    monkeypatch.setattr(reclaim, "_record", record)
    result = case.collector.collect()
    assert result["errors"] and not case.patches and not case.destroyed
    assert ledger.get_deployment(case.instance).taken_from_daemon == case.predecessor
    assert "refused renewal process still runs: 1234" in result["errors"][0]


@pytest.mark.parametrize("expiry", ["alive", "expired"])
@pytest.mark.parametrize("dry_run", [False, True])
def test_new_lease_incarnation_keeps_its_stack_while_recorded_takeover_continues(
    case, ledger, monkeypatch, tmp_path, expiry, dry_run
):
    import shutil

    from test_daemon_leases import PAYLOAD

    from cobox.core.models import timestamp

    restamp = reclaim._restamp

    def interrupted(*args):
        raise RuntimeError("interrupted after recording")

    monkeypatch.setattr(reclaim, "_restamp", interrupted)
    assert case.collector.collect()["errors"]
    monkeypatch.setattr(reclaim, "_restamp", restamp)
    new = PAYLOAD | dict(incarnation="new-ledger", pid=4242, process_start="new-start")
    daemon_leases.renew(ledger, case.predecessor, **new, protected=[], pinned=[])
    if expiry == "expired":
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE daemon_lease SET expires_at=?", (timestamp(NOW.replace(year=2025)),)
            )
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")
    monkeypatch.setattr(
        daemon_leases, "process_start", lambda pid: "receiver" if pid == 9876 else "new-start"
    )
    second = "d123-new"
    checkout = tmp_path / second
    shutil.copytree(case.app_repo, checkout)
    stamp = {"daemon": case.predecessor, "deployment": "new-deployment-uid"}
    ownership.marker_path(checkout).write_text(json.dumps(stamp | {"instance": second}))
    description = replace(case.description, namespace="new-namespace")
    case.adapter.describe = lambda instance: description if instance == second else case.description
    read_namespace = ownership.read_namespace
    monkeypatch.setattr(
        ownership,
        "read_namespace",
        lambda name: (
            ownership.Stamp(stamp) if name == description.namespace else read_namespace(name)
        ),
    )
    case.stacks.append(dict(instance=second, checkout=str(checkout), pid=4243))
    case.discovery.namespace_names = lambda: {description.namespace, case.description.namespace}
    result = case.collector.collect(dry_run=dry_run)
    assert result["errors"] == []
    assert [r["instance"] for r in result["reclaim"]] == [case.instance]
    assert case.destroyed == ([] if dry_run else [case.instance])
    assert bool(case.patches) is not dry_run
    assert all(
        "4242" not in r["next"] and "stop daemon" not in r["next"] for r in result["unclaimed"]
    )
    assert ownership.read_fork(checkout).value == stamp | {"instance": second}
    assert ownership.read_namespace(description.namespace).value == stamp
    with pytest.raises(LedgerError):
        ledger.get_deployment(second)
    with ledger.database.transaction() as connection:
        assert [
            r[0] for r in connection.execute("SELECT incarnation FROM daemon_lease_takeover")
        ] == [PAYLOAD["incarnation"]]


@pytest.mark.parametrize(
    "hold, expected",
    [
        ("protected", "remove d123-test from cobox's protected config"),
        ("pinned", "cobox unpin d123-test"),
        ("keep_data", "clear keep_data in cobox's deployment record for d123-test"),
    ],
)
def test_abandoned_takeover_names_the_hold_release(case, ledger, monkeypatch, hold, expected):
    restamp = reclaim._restamp

    def held(*args):
        if hold == "protected":
            ledger.config = replace(case.config, protected=(case.instance,))
        else:
            with ledger.database.transaction() as connection:
                connection.execute(f"UPDATE deployment SET {hold}=1")
        return restamp(*args)

    monkeypatch.setattr(reclaim, "_restamp", held)
    result = case.collector.collect()
    assert "takeover abandoned:" in result["errors"][0]
    report = next(r for r in result["unclaimed"] if r["kind"] == "namespace")
    assert expected in report["next"] and "stop daemon" not in report["next"]
    assert not case.patches and not case.destroyed


@pytest.mark.parametrize("recorded", [False, True])
def test_process_guidance_requires_a_taken_over_lease_incarnation(case, ledger, recorded):
    if recorded:
        with ledger.database.transaction() as connection:
            daemon_leases.mark_taken_over(connection, case.predecessor)
    for cause in ("lease alive", "lease expired but its process still runs"):
        next_step = unclaimed.foreign_next(ledger, case.predecessor, f"takeover abandoned: {cause}")
        assert "process 1234" not in next_step
        assert "cobox gc --dry-run" in next_step


@pytest.mark.parametrize("pruned", [False, True])
def test_process_guidance_uses_matched_refusal_after_lease_replacement(
    case, ledger, monkeypatch, pruned
):
    from test_daemon_leases import PAYLOAD

    with ledger.database.transaction() as connection:
        daemon_leases.mark_taken_over(connection, case.predecessor)
    with pytest.raises(daemon_leases.LeaseTakenOver):
        daemon_leases.renew(ledger, case.predecessor, **(PAYLOAD | {"pid": 5555}))
    daemon_leases.renew(
        ledger, case.predecessor, **(PAYLOAD | {"incarnation": "new-ledger", "pid": 4242})
    )
    if pruned:
        with ledger.database.transaction() as connection:
            connection.execute("DELETE FROM daemon_lease")
    state = daemon_leases.snapshot(ledger, case.predecessor)
    refused = state["refusals"][0]
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")
    monkeypatch.setattr(
        daemon_leases, "process_start", lambda pid: "5678" if pid == 5555 else "gone"
    )
    cause = daemon_leases.refusal_reason(refused)
    assert cause == "refused renewal process still runs: 5555"
    assert unclaimed.foreign_next(ledger, case.predecessor, f"takeover abandoned: {cause}") == (
        "stop daemon d123's process 5555, then run cobox gc"
    )


@pytest.mark.parametrize("identity", ["matching", "reused", "rebooted", "absent"])
def test_recent_refusal_names_only_a_matching_process(case, ledger, monkeypatch, identity):
    from test_daemon_leases import PAYLOAD

    with ledger.database.transaction() as connection:
        daemon_leases.mark_taken_over(connection, case.predecessor)
    with pytest.raises(daemon_leases.LeaseTakenOver):
        daemon_leases.renew(ledger, case.predecessor, **PAYLOAD)
    refused = daemon_leases.snapshot(ledger, case.predecessor)["refusals"][0]
    monkeypatch.setattr(
        daemon_leases, "boot_id", lambda: "other" if identity == "rebooted" else "boot"
    )

    def start(pid):
        if identity == "absent":
            raise FileNotFoundError()
        return "reused" if identity == "reused" else PAYLOAD["process_start"]

    monkeypatch.setattr(daemon_leases, "process_start", start)
    cause = daemon_leases.refusal_reason(refused, recent=True)
    next_step = unclaimed.foreign_next(ledger, case.predecessor, f"takeover abandoned: {cause}")
    assert ("process 1234" in next_step) is (identity == "matching")


def test_abandoned_takeover_names_all_active_workers(case, monkeypatch):
    restamp = reclaim._restamp

    def workers(*args):
        monkeypatch.setattr(
            units, "daemon_workers", lambda *args, **kwargs: ["job.service", "lifecycle.service"]
        )
        return restamp(*args)

    monkeypatch.setattr(reclaim, "_restamp", workers)
    result = case.collector.collect()
    assert "takeover abandoned:" in result["errors"][0]
    report = next(r for r in result["unclaimed"] if r["kind"] == "namespace")
    assert report["next"] == (
        "Wait for active units job.service, lifecycle.service to finish, then run cobox gc"
    )
    assert not case.patches and not case.destroyed


@pytest.mark.parametrize("stage", ["before-swap", "resume", "manual-destroy"])
@pytest.mark.parametrize("worker", ["matching", "other-deployment", "other-daemon", "supervisor"])
def test_recorded_takeover_scopes_active_workers_to_its_deployment(
    case, ledger, monkeypatch, stage, worker
):
    original = reclaim._restamp
    if stage != "before-swap":

        def interrupt(*args):
            raise RuntimeError("holder interrupted")

        monkeypatch.setattr(reclaim, "_restamp", interrupt)
        assert case.collector.collect()["errors"]
        monkeypatch.setattr(reclaim, "_restamp", original)

    real = shell.run
    supervisor = f"cobox-d123-supervisor-{case.instance}.service"
    unit = supervisor if worker == "supervisor" else "worker.service"
    stamp = case.old | (
        {"deployment": "other-uid"}
        if worker == "other-deployment"
        else {"daemon": "e123"}
        if worker == "other-daemon"
        else {}
    )

    def run(argv, **kwargs):
        if argv[:3] == ["systemctl", "--user", "list-units"]:
            return subprocess.CompletedProcess(argv, 0, f"{unit} loaded active running\n", "")
        return real(argv, **kwargs)

    def activate():
        monkeypatch.setattr(shell, "run", run)
        monkeypatch.setattr(units, "read_stamp", lambda unit: ownership.Stamp(stamp))

    if stage == "before-swap":

        def restamp(*args):
            activate()
            return original(*args)

        monkeypatch.setattr(reclaim, "_restamp", restamp)
    else:
        activate()
    if stage == "manual-destroy":
        # check_takeover is the proof gate used before the anchor checks in destroy.
        row = ledger.get_deployment(case.instance)
        if worker == "matching":
            with pytest.raises(reclaim.TakeoverAbandoned, match="worker.service"):
                reclaim.check_takeover(case.config, ledger, case.discovery, row)
        else:
            assert reclaim.check_takeover(case.config, ledger, case.discovery, row)
        return
    result = case.collector.collect()
    if worker == "matching":
        assert result["errors"] and "worker.service" in result["errors"][0]
        assert not case.destroyed and not case.patches
    else:
        assert result["errors"] == []
        assert case.destroyed == [case.instance]


def test_renewal_winning_before_record_transaction_abandons_takeover(case, ledger, monkeypatch):
    from test_daemon_leases import PAYLOAD

    original = units.supervisor_for_process

    def supervisor(*args):
        unit = original(*args)
        daemon_leases.renew(ledger, case.predecessor, **PAYLOAD, protected=[], pinned=[])
        return unit

    monkeypatch.setattr(units, "supervisor_for_process", supervisor)
    result = case.collector.collect()
    assert not case.patches and not case.destroyed and not result["reclaim"]
    assert not result["errors"]
    with pytest.raises(LedgerError):
        ledger.get_deployment(case.instance)
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT taken_over_at FROM daemon_lease").fetchone()[0] is None


def test_takeover_transaction_winning_refuses_racing_renewal(case, ledger, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from test_daemon_leases import PAYLOAD

    entered = Event()
    original = ledger._record_app_description
    futures = []

    def renew():
        entered.set()
        with pytest.raises(daemon_leases.LeaseTakenOver, match="start a fresh daemon"):
            daemon_leases.renew(
                ledger,
                case.predecessor,
                **(PAYLOAD | {"boot_id": "other-boot"}),
                protected=[],
                pinned=[],
            )

    with ThreadPoolExecutor(max_workers=1) as pool:

        def description(*args, **kwargs):
            futures.append(pool.submit(renew))
            assert entered.wait(5)
            return original(*args, **kwargs)

        monkeypatch.setattr(ledger, "_record_app_description", description)
        restamp = reclaim._restamp

        def after_refusal(*args):
            futures[0].result(timeout=5)
            return restamp(*args)

        monkeypatch.setattr(reclaim, "_restamp", after_refusal)
        result = case.collector.collect()
        assert "refused renewal process still runs: 1234" in result["errors"][0]
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT taken_over_at FROM daemon_lease").fetchone()[0]
    assert not case.destroyed and not case.patches


def test_record_failure_rolls_back_takeover_row_and_lease_mark_together(case, ledger, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("cannot record description")

    monkeypatch.setattr(ledger, "_record_app_description", fail)
    assert "cannot record description" in case.collector.collect()["errors"][0]
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT taken_over_at FROM daemon_lease").fetchone()[0] is None
    with pytest.raises(LedgerError):
        ledger.get_deployment(case.instance)


def test_returned_process_abandons_interrupted_takeover_even_when_describe_fails(
    case, ledger, monkeypatch
):
    from test_daemon_leases import PAYLOAD

    original = reclaim._fork

    def fail(*args):
        raise RuntimeError("interrupted after namespace swap")

    monkeypatch.setattr(reclaim, "_fork", fail)
    assert case.collector.collect()["errors"]
    before = case.patches.copy()
    monkeypatch.setattr(reclaim, "_fork", original)
    with pytest.raises(daemon_leases.LeaseTakenOver):
        daemon_leases.renew(ledger, case.predecessor, **PAYLOAD)
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")

    def describe(instance):
        pytest.fail("process evidence must abandon the partial takeover before describe")

    case.adapter.describe = describe
    result = case.collector.collect()
    assert "takeover abandoned:" in result["errors"][0]
    assert not case.destroyed and case.patches == before
    assert any(
        item["next"] == "stop daemon d123's process 1234, then run cobox gc"
        for item in result["unclaimed"]
    )


@pytest.mark.parametrize("stage", ["recorded", "namespace"])
def test_holder_restart_resumes_recorded_takeover_without_receiver_grace(
    case, ledger, monkeypatch, stage
):
    name = "_restamp" if stage == "recorded" else "_fork"
    original = getattr(reclaim, name)

    def interrupt(*args):
        raise RuntimeError("holder interrupted")

    monkeypatch.setattr(reclaim, name, interrupt)
    assert case.collector.collect()["errors"]
    monkeypatch.setattr(reclaim, name, original)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE daemon_lease_receiver SET started_at=?", (NOW.isoformat(),))
    assert case.collector.collect()["errors"] == []
    assert case.destroyed == [case.instance]


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("worker", ["deploy", "lifecycle", "job", "arbitrary"])
def test_active_stamped_workers_block_takeover_but_own_supervisor_does_not(
    case, monkeypatch, worker, dry_run
):
    supervisor = f"cobox-d123-supervisor-{case.instance}"
    worker_unit = f"{worker}-worker.service"
    running = [True]
    real = shell.run

    def run(argv, **kwargs):
        if argv[:3] == ["systemctl", "--user", "list-units"]:
            output = f"{supervisor}.service loaded active running\n"
            if running[0]:
                output += f"{worker_unit} loaded active running\n"
            return subprocess.CompletedProcess(argv, 0, output, "")
        if argv[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(argv, 0, "COBOX_DAEMON_ID=d123", "")
        return real(argv, **kwargs)

    monkeypatch.setattr(shell, "run", run)
    result = case.collector.collect(dry_run=dry_run)
    assert not result["errors"] and not result["reclaim"]
    assert not case.patches and not case.destroyed
    assert any("workers of daemon d123 still run" in r["reason"] for r in result["unclaimed"])
    running[0] = False
    assert case.collector.collect(dry_run=dry_run)["reclaim"]


@pytest.mark.parametrize("failure", ["discovery", "stack", "abandoned"])
def test_dry_run_never_changes_ledger_even_when_reporting_failures(
    case, ledger, monkeypatch, failure
):
    if failure == "discovery":

        def fail():
            raise RuntimeError("cannot discover")

        case.discovery.discover_deployments = fail
    elif failure == "stack":

        def fail(*args, **kwargs):
            raise RuntimeError("cannot read stamp")

        monkeypatch.setattr(ownership, "read_fork", fail)
    else:
        original = reclaim._fork

        def fail(*args, **kwargs):
            raise RuntimeError("interrupted")

        monkeypatch.setattr(reclaim, "_fork", fail)
        assert case.collector.collect()["errors"]
        monkeypatch.setattr(reclaim, "_fork", original)
        monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")
    with ledger.database.transaction() as connection:
        before = list(connection.iterdump())
    case.collector.collect(dry_run=True)
    with ledger.database.transaction() as connection:
        assert list(connection.iterdump()) == before


@pytest.mark.parametrize("failure", ["list", "audit", "abandon", "marker", "prune", "report"])
def test_takeover_ledger_and_diagnostic_errors_stay_in_result(case, ledger, monkeypatch, failure):
    def fail(*args, **kwargs):
        raise RuntimeError(f"injected {failure}")

    if failure == "list":
        monkeypatch.setattr(ledger, "list_deployments", fail)
    elif failure == "marker":
        monkeypatch.setattr(ownership, "read_fork", fail)
    elif failure == "prune":
        monkeypatch.setattr(daemon_leases, "prune", fail)
    elif failure == "report":
        monkeypatch.setattr(unclaimed, "foreign_next", fail)
        monkeypatch.setattr(reclaim, "_restamp", fail)
    else:
        monkeypatch.setattr(ledger, "append_event_if_changed", fail)
        if failure == "abandon":
            monkeypatch.setattr(reclaim, "_abandon", fail)

            def abandon(*args):
                raise reclaim.TakeoverAbandoned("takeover abandoned: process still runs")

            monkeypatch.setattr(reclaim, "_restamp", abandon)
        else:
            monkeypatch.setattr(reclaim, "_restamp", fail)
    result = {"errors": []}
    reclaim.collect(case.config, ledger, case.discovery, case.provisioner, result, dry_run=False)
    assert result["errors"] and any(f"injected {failure}" in e for e in result["errors"])


@pytest.mark.parametrize("kind", ["namespace", "database"])
@pytest.mark.parametrize(
    "state", ["no-lease", "alive", "process", "grace", "dead", "taken-over", "abandoned"]
)
def test_foreign_resource_report_uses_lease_state(case, ledger, monkeypatch, kind, state):
    from cobox.core.models import timestamp

    reasons = {}
    if state == "no-lease":
        with ledger.database.transaction() as connection:
            connection.execute("DELETE FROM daemon_lease")
        expected = "holds no lease here"
    elif state == "alive":
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE daemon_lease SET expires_at=?", (timestamp(NOW.replace(year=2027)),)
            )
        expected = None
    elif state == "process":
        monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")
        expected = "lease expired but its process still runs"
    elif state == "grace":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE daemon_lease_receiver SET started_at=?", (timestamp(NOW),))
        expected = "inside the grace period"
    elif state == "dead":
        expected = "owner is proven dead; no validated stack to take over"
    elif state == "taken-over":
        reasons[(case.predecessor, case.uid)] = "taken over"
        expected = None
    else:
        expected = "takeover abandoned: recent refused renewal"
        reasons[(case.predecessor, case.uid)] = expected
    resource = unclaimed.Resource(kind, "foreign", ownership.Stamp(case.old))
    entries = unclaimed.report(case.config, ledger, [resource], foreign_reasons=reasons)
    if expected is None:
        assert entries == []
    else:
        assert len(entries) == 1 and entries[0]["reason"] == expected
        assert entries[0]["owner"] == case.predecessor


@pytest.mark.parametrize("field", ["daemon", "deployment", "instance"])
def test_mismatched_marker_reports_namespace_once_with_actual_owner(case, field):
    marker = json.loads(case.marker.read_text())
    marker[field] = "wrong"
    case.marker.write_text(json.dumps(marker))
    result = case.collector.collect(dry_run=True)
    stacks = [r for r in result["unclaimed"] if r["kind"] != "database"]
    assert len(stacks) == 1
    assert stacks[0]["kind"] == "namespace" and stacks[0]["owner"] == case.predecessor
    assert "marker missing or mismatched" in stacks[0]["reason"]


def test_external_death_evidence_does_not_hold_ledger_write_lock(case, ledger, monkeypatch):
    from cobox.core.db import Database

    checked = []
    original = units.daemon_workers

    def workers(*args, **kwargs):
        # A separate connection can write while systemctl/process evidence runs.
        with Database(ledger.database.path).transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("UPDATE daemon_lease_receiver SET started_at=started_at")
        checked.append(True)
        return original(*args, **kwargs)

    monkeypatch.setattr(units, "daemon_workers", workers)
    assert case.collector.collect()["errors"] == []
    assert checked and case.destroyed == [case.instance]


@pytest.mark.parametrize("renewal", ["accepted", "refused"])
def test_lease_evidence_change_before_record_write_transaction_prevents_takeover(
    case, ledger, monkeypatch, renewal
):
    from test_daemon_leases import PAYLOAD

    original = reclaim._require_dead

    def require(*args, **kwargs):
        answer = original(*args, **kwargs)
        if kwargs.get("state") is not None:
            if renewal == "refused":
                with ledger.database.transaction() as connection:
                    daemon_leases.mark_taken_over(connection, case.predecessor)
                with pytest.raises(daemon_leases.LeaseTakenOver):
                    daemon_leases.renew(ledger, case.predecessor, **PAYLOAD)
            else:
                daemon_leases.renew(ledger, case.predecessor, **PAYLOAD)
        return answer

    monkeypatch.setattr(reclaim, "_require_dead", require)
    result = case.collector.collect()
    assert not result["errors"] and not case.destroyed and not case.patches
    assert any("renewed or refused since" in r["reason"] for r in result["unclaimed"])
    with pytest.raises(LedgerError):
        ledger.get_deployment(case.instance)


@pytest.mark.parametrize("worker", [False, True])
def test_two_stacks_exclude_both_resolved_supervisors_from_worker_evidence(
    case, ledger, monkeypatch, worker
):
    import shutil

    second = "d123-second"
    checkout = case.app_repo.parent / "second"
    shutil.copytree(case.app_repo, checkout)
    second_stamp = case.old | {"deployment": "second-uid"}
    ownership.marker_path(checkout).write_text(json.dumps(second_stamp | {"instance": second}))
    second_description = replace(case.description, namespace="second-namespace")
    case.adapter.describe = lambda instance: (
        second_description if instance == second else case.description
    )
    original_namespace = ownership.read_namespace
    monkeypatch.setattr(
        ownership,
        "read_namespace",
        lambda name: (
            ownership.Stamp(second_stamp)
            if name == "second-namespace"
            else original_namespace(name)
        ),
    )
    case.stacks.append(dict(instance=second, checkout=str(checkout), pid=12346))
    proc = case.app_repo.parent / "fake-proc"
    names = {}
    for instance, pid, uid in [(case.instance, 12345, case.uid), (second, 12346, "second-uid")]:
        unit = f"cobox-d123-supervisor-{instance}-jobid"
        names[unit] = uid
        directory = proc / str(pid)
        directory.mkdir(parents=True)
        (directory / "cgroup").write_text(f"0::/app.slice/{unit}.service\n")
    monkeypatch.setattr(
        units,
        "read_stamp",
        lambda unit: ownership.Stamp(
            {
                "daemon": case.predecessor,
                "deployment": names.get(unit.removesuffix(".service"), "worker-uid"),
            }
        ),
    )
    real = shell.run

    def run(argv, **kwargs):
        if argv[:3] == ["systemctl", "--user", "list-units"]:
            assert "--type=service" in argv
            active = list(names) + (["detached-worker"] if worker else [])
            return subprocess.CompletedProcess(
                argv, 0, "".join(f"{unit}.service loaded active running\n" for unit in active), ""
            )
        return real(argv, **kwargs)

    monkeypatch.setattr(shell, "run", run)
    result = {"errors": []}
    reclaim.collect(case.config, ledger, case.discovery, case.provisioner, result, dry_run=True)
    assert result["errors"] == []
    assert {r["instance"] for r in result["reclaim"]} == (
        set() if worker else {case.instance, second}
    )
    if worker:
        assert all(
            r["reason"] == "workers of daemon d123 still run: detached-worker.service"
            for r in result["unclaimed"]
        )


@pytest.mark.parametrize("dry_run", [False, True])
def test_foreign_inventory_proves_each_daemon_once_and_refreshes_next_gc(
    case, ledger, monkeypatch, dry_run
):
    from test_daemon_leases import PAYLOAD

    case.stacks.clear()
    resources = [
        unclaimed.Resource(kind, f"{kind}-{index}", ownership.Stamp(case.old))
        for kind in ("namespace", "database")
        for index in range(5)
    ]
    resources.append(
        unclaimed.Resource("database", "other-owner", ownership.Stamp({"daemon": "d456"}))
    )
    monkeypatch.setattr(unclaimed, "inventory", lambda *args: resources)
    original = daemon_leases.proof
    proofs = []

    def proof(ledger, daemon, *args, **kwargs):
        proofs.append(daemon)
        return original(ledger, daemon, *args, **kwargs)

    monkeypatch.setattr(daemon_leases, "proof", proof)
    result = case.collector.collect(dry_run=dry_run)
    assert not result["errors"] and not result["reclaim"]
    assert len(result["unclaimed"]) == len(resources)
    assert proofs == [case.predecessor, "d456"]
    assert all(
        r["reason"] == "owner is proven dead; no validated stack to take over"
        for r in result["unclaimed"]
        if r["owner"] == case.predecessor
    )
    # A different GC must read the renewed lease, including in dry runs.
    daemon_leases.renew(ledger, case.predecessor, **PAYLOAD, protected=[], pinned=[])
    result = case.collector.collect(dry_run=dry_run)
    assert not result["errors"] and not result["reclaim"]
    assert [r["owner"] for r in result["unclaimed"]] == ["d456"]
    assert proofs == [case.predecessor, "d456", case.predecessor, "d456"]


def test_foreign_inventory_reuses_stack_proof_with_supervisor_exclusion(case, monkeypatch):
    supervisor = f"cobox-d123-supervisor-{case.instance}.service"
    resources = [
        unclaimed.Resource("namespace", case.description.namespace, ownership.Stamp(case.old)),
        *[
            unclaimed.Resource(
                "database",
                f"unmatched-{index}",
                ownership.Stamp(case.old | {"deployment": "other"}),
            )
            for index in range(10)
        ],
    ]
    monkeypatch.setattr(unclaimed, "inventory", lambda *args: resources)
    scans = []
    original = shell.run

    def run(argv, **kwargs):
        if argv[:3] == ["systemctl", "--user", "list-units"]:
            scans.append(argv)
            return subprocess.CompletedProcess(argv, 0, f"{supervisor} loaded active running\n", "")
        return original(argv, **kwargs)

    monkeypatch.setattr(shell, "run", run)
    monkeypatch.setattr(units, "read_stamp", lambda unit: ownership.Stamp(case.old))
    result = case.collector.collect(dry_run=True)
    assert not result["errors"] and len(result["reclaim"]) == 1
    assert len(scans) == 1
    assert len(result["unclaimed"]) == 10
    assert all(
        r["reason"] == "owner is proven dead; no validated stack to take over"
        for r in result["unclaimed"]
    )


@pytest.mark.parametrize("dry_run", [False, True])
def test_gone_row_is_replaced_by_takeover_without_old_resource_conflicts(case, ledger, dry_run):
    ledger.register_deployment(case.instance, "/old", "old-owner")
    ledger.set_deployment_state(case.instance, "gone")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET uid='old-uid',namespace='old-namespace',"
            'databases=\'{"role":"old-database"}\''
        )
    result = case.collector.collect(dry_run=dry_run)
    assert result["errors"] == [] and result["reclaim"]
    row = ledger.get_deployment(case.instance)
    if dry_run:
        assert row.uid == "old-uid" and not case.destroyed
    else:
        assert row.uid == case.uid and row.taken_from_daemon == case.predecessor
        assert (
            row.namespace == case.description.namespace
            and row.databases == case.description.databases
        )
        assert case.destroyed == [case.instance]


@pytest.mark.parametrize("swapped", [False, True])
def test_manual_destroy_of_abandoned_takeover_requires_dead_process_and_owned_anchor(
    case, ledger, monkeypatch, swapped
):
    from test_daemon_leases import PAYLOAD

    from cobox.hangar.provision import Provisioner, ProvisionError

    marker = json.loads(case.marker.read_text())
    marker["created"] = False
    case.marker.write_text(json.dumps(marker))
    original = reclaim._restamp

    def abandon(*args):
        if swapped:
            original(*args)
        with pytest.raises(daemon_leases.LeaseTakenOver):
            daemon_leases.renew(ledger, case.predecessor, **PAYLOAD)
        monkeypatch.setattr(daemon_leases, "boot_id", lambda: "boot")
        raise reclaim.TakeoverAbandoned(
            "takeover abandoned: refused renewal process still runs: 1234"
        )

    monkeypatch.setattr(reclaim, "_restamp", abandon)
    assert case.collector.collect()["errors"]
    provisioner = Provisioner(case.config, ledger, case.discovery)
    with pytest.raises(ProvisionError, match="takeover abandoned:.*process still runs"):
        provisioner.destroy(case.instance)
    assert ledger.get_deployment(case.instance).state == "stopping"
    monkeypatch.setattr(daemon_leases, "boot_id", lambda: "other-boot")
    if not swapped:
        with pytest.raises(ownership.NotOwned, match="owned by daemon d123"):
            provisioner.destroy(case.instance)
        # GC completes the fenced swaps after the registered process is gone.
        monkeypatch.setattr(reclaim, "_restamp", original)
        assert case.collector.collect()["errors"] == []
        assert case.destroyed == [case.instance]
    else:
        provisioner.destroy(case.instance)
        assert ledger.get_deployment(case.instance).state == "gone"


@pytest.mark.parametrize("kind", ["namespace", "database"])
@pytest.mark.parametrize("owner", ["box", "d123"])
def test_foreign_resource_without_lease_leaves_resources_to_owner(case, ledger, kind, owner):
    with ledger.database.transaction() as connection:
        connection.execute("DELETE FROM daemon_lease")
    resource = unclaimed.Resource(kind, "foreign", ownership.Stamp(case.old | {"daemon": owner}))
    observer = replace(case.config, daemon_id="a123", state_dir=case.app_repo.parent / "observer")
    entries = unclaimed.report(observer, ledger, [resource])
    assert entries[0]["reason"] == "holds no lease here"
    next_step = entries[0]["next"]
    assert next_step.startswith(f"Leave it to daemon {owner}")
    if owner == "box":
        assert next_step == "Leave it to daemon box"
    else:
        assert next_step.endswith(
            "if daemon d123 no longer exists, tear it down by hand from its checkout"
        )


def test_takeover_moves_the_authority_reservation_at_record_effect(case, ledger):
    from cobox.core import port_reservations as ports

    payload = dict(
        daemon_id=case.predecessor,
        deployment_uid=case.uid,
        instance=case.instance,
        ports=case.description.ports,
    )
    old = ports.decide(ledger.database, ports.reservation_id(case.predecessor, case.uid), payload)
    assert case.collector.collect()["errors"] == []
    answer = ports.inspect(ledger.database, old["id"])
    assert answer["state"] == "moved" and answer["holder"]["daemon_id"] == case.own


@pytest.mark.parametrize("dry_run", [True, False])
def test_dead_reservation_without_discovered_stack_is_reported_and_released(case, ledger, dry_run):
    from cobox.core import port_reservations as ports

    case.stacks.clear()
    case.discovery.namespace_names = lambda: set()
    payload = dict(
        daemon_id=case.predecessor,
        deployment_uid=case.uid,
        instance=case.instance,
        ports=case.description.ports,
    )
    old = ports.decide(ledger.database, ports.reservation_id(case.predecessor, case.uid), payload)
    result = case.collector.collect(dry_run=dry_run)
    assert result["errors"] == []
    assert any(item["port_reservations"] == [old] for item in result["unclaimed"])
    assert ports.inspect(ledger.database, old["id"])["state"] == (
        "reserved" if dry_run else "released"
    )
    if not dry_run:
        assert ports.decide(ledger.database, old["id"], payload)["state"] == "released"
        assert ledger.list_events(kind="gc.ports_released")


def test_failed_discovery_never_releases_dead_reservation(case, ledger, monkeypatch):
    from cobox.core import port_reservations as ports

    payload = dict(
        daemon_id=case.predecessor,
        deployment_uid=case.uid,
        instance=case.instance,
        ports=case.description.ports,
    )
    old = ports.decide(ledger.database, ports.reservation_id(case.predecessor, case.uid), payload)

    def unavailable():
        raise RuntimeError("discovery unavailable")

    monkeypatch.setattr(case.discovery, "discover_deployments", unavailable)
    result = dict(errors=[])
    reclaim.collect(
        case.config,
        ledger,
        case.discovery,
        case.provisioner,
        result,
        dry_run=False,
        namespace_evidence_complete=True,
    )
    assert any("discovery unavailable" in error for error in result["errors"])
    assert ports.inspect(ledger.database, old["id"])["state"] == "reserved"


def test_lease_evidence_survives_while_a_reservation_needs_collection(case, ledger):
    from datetime import timedelta

    from cobox.core import port_reservations as ports
    from cobox.core.models import timestamp

    payload = dict(
        daemon_id=case.predecessor,
        deployment_uid=case.uid,
        instance=case.instance,
        ports=case.description.ports,
    )
    held = ports.decide(ledger.database, ports.reservation_id(case.predecessor, case.uid), payload)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE daemon_lease SET expires_at=?",
            (timestamp(NOW - daemon_leases.LEASE_RETENTION - timedelta(days=1)),),
        )
    daemon_leases.prune(ledger, now=NOW)
    assert daemon_leases.snapshot(ledger, case.predecessor)["lease"] is not None
    ports.decide(ledger.database, held["id"], payload, cancel=True)
    daemon_leases.prune(ledger, now=NOW)
    assert daemon_leases.snapshot(ledger, case.predecessor)["lease"] is None


@pytest.mark.parametrize("unreadable", [False, True])
def test_namespace_evidence_keeps_an_undiscovered_stacks_reservation(case, ledger, unreadable):
    from cobox.core import port_reservations as ports

    case.stacks.clear()
    payload = dict(
        daemon_id=case.predecessor,
        deployment_uid=case.uid,
        instance=case.instance,
        ports=case.description.ports,
    )
    held = ports.decide(ledger.database, ports.reservation_id(case.predecessor, case.uid), payload)
    stamp = ownership.Stamp(error="unreadable") if unreadable else case.namespace[0]
    namespace = unclaimed.Resource("namespace", case.description.namespace, stamp)
    result = dict(errors=[])
    reclaim.collect(
        case.config,
        ledger,
        case.discovery,
        case.provisioner,
        result,
        dry_run=False,
        resources=[namespace],
        namespace_evidence_complete=True,
    )
    assert result["errors"] == []
    assert ports.inspect(ledger.database, held["id"])["state"] == "reserved"
    assert any("namespace still exists" in item["reason"] for item in result["unclaimed"])


def test_failed_takeover_teardown_over_gone_row_keeps_its_reservation(case, ledger):
    from cobox.core import port_reservations as ports

    ledger.adopt_deployment(
        dict(
            instance=case.instance,
            namespace="old",
            release="old",
            app_host="old",
            base_url="old",
            checkout_path="/old",
            state="ready",
        )
    )
    ledger.set_deployment_state(case.instance, "gone")
    payload = dict(
        daemon_id=case.predecessor,
        deployment_uid=case.uid,
        instance=case.instance,
        ports=case.description.ports,
    )
    old = ports.decide(ledger.database, ports.reservation_id(case.predecessor, case.uid), payload)

    def fail(instance, *, reason):
        raise RuntimeError("teardown failed, stack still running")

    case.provisioner.destroy = fail
    result = case.collector.collect()
    assert any("stack still running" in error for error in result["errors"])
    row = ledger.get_deployment(case.instance)
    assert row.state == "stopping" and row.uid == case.uid
    request = ports._requests(ledger)[0]
    assert request["deployment_uid"] == case.uid
    assert not request["release_requested"]
    ports.reconcile(ledger, case.config, wait=True)
    moved = ports.inspect(ledger.database, old["id"])
    assert moved["state"] == "moved"
    assert moved["holder"]["state"] == "reserved"
    assert moved["holder"]["ports"] == payload["ports"]
    rival = payload | dict(daemon_id="rival", deployment_uid="other", instance="rival-app")
    with pytest.raises(ports.PortRefused, match=case.instance):
        ports.decide(ledger.database, ports.reservation_id("rival", "other"), rival)


@pytest.mark.parametrize(
    "failure",
    [
        "namespace_list",
        "stamp",
        "inventory",
        "inventory_source",
        "protected",
        "pinned",
        "unknown_protection",
    ],
)
def test_incomplete_evidence_or_protection_keeps_dead_reservation(
    case, ledger, monkeypatch, failure
):
    from cobox.core import port_reservations as ports

    case.stacks.clear()
    payload = dict(
        daemon_id=case.predecessor,
        deployment_uid=case.uid,
        instance=case.instance,
        ports=case.description.ports,
    )
    held = ports.decide(ledger.database, ports.reservation_id(case.predecessor, case.uid), payload)
    case.discovery.namespace_names = lambda: set()

    def unavailable(*args):
        raise RuntimeError("inventory unavailable")

    if failure == "namespace_list":
        case.discovery.namespace_names = unavailable
    elif failure == "stamp":
        case.discovery.namespace_names = lambda: {case.description.namespace}
        monkeypatch.setattr(
            ownership, "read_namespace", lambda name: ownership.Stamp(error="unreadable")
        )
    elif failure == "inventory":
        monkeypatch.setattr(unclaimed, "inventory", unavailable)
    elif failure == "inventory_source":
        monkeypatch.setattr(unclaimed, "databases", unavailable)
    else:
        with ledger.database.transaction() as connection:
            if failure == "unknown_protection":
                connection.execute("UPDATE daemon_lease SET protected=NULL")
            else:
                connection.execute(
                    f"UPDATE daemon_lease SET {failure}=?", (json.dumps([case.instance]),)
                )
    result = case.collector.collect()
    assert ports.inspect(ledger.database, held["id"])["state"] == "reserved"
    assert not ledger.list_events(kind="gc.ports_released")
    assert not daemon_leases.snapshot(ledger, case.predecessor)["lease"]["taken_over_at"]
    assert any(item["kind"] == "port_reservation" for item in result["unclaimed"])


def test_release_rechecks_death_proof_under_lease_lock(case, ledger, monkeypatch):
    from cobox.core import port_reservations as ports

    case.stacks.clear()
    payload = dict(
        daemon_id=case.predecessor,
        deployment_uid=case.uid,
        instance=case.instance,
        ports=case.description.ports,
    )
    held = ports.decide(ledger.database, ports.reservation_id(case.predecessor, case.uid), payload)
    original_lock = daemon_leases.lease_lock
    original_proof = daemon_leases.proof
    locked = False
    checks = []

    @contextmanager
    def lease_lock(*args):
        nonlocal locked
        with original_lock(*args):
            locked = True
            try:
                yield
            finally:
                locked = False

    def proof(*args, **kwargs):
        checks.append(locked)
        if locked:
            return None, "lease expired but its process still runs"
        return original_proof(*args, **kwargs)

    monkeypatch.setattr(daemon_leases, "lease_lock", lease_lock)
    monkeypatch.setattr(daemon_leases, "proof", proof)
    result = dict(errors=[])
    reclaim.collect(
        case.config,
        ledger,
        case.discovery,
        case.provisioner,
        result,
        dry_run=False,
        namespace_evidence_complete=True,
    )
    assert checks == [False, True]
    assert any("process still runs" in error for error in result["errors"])
    assert ports.inspect(ledger.database, held["id"])["state"] == "reserved"
    assert not daemon_leases.snapshot(ledger, case.predecessor)["lease"]["taken_over_at"]
    assert not ledger.list_events(kind="gc.ports_released")
