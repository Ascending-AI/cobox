"""GC authority and reporting through the normal collector and stamp-checked effects."""

import json
import os
import re
import shutil
import subprocess
from contextlib import contextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from app_support import create_managed_deployment

from cobox.core import ownership, shell
from cobox.core.models import timestamp
from cobox.fixtures import qdrant as qdrant_fixtures
from cobox.hangar import lifecycle
from cobox.hangar.discovery import Discovery
from cobox.hangar.gc import GarbageCollector
from cobox.hangar.provision import Provisioner

NOW = datetime(2026, 10, 23, tzinfo=UTC)
KINDS = ["namespace", "database", "provision_database", "collection", "fork"]


@pytest.fixture
def reclaim_case(config, ledger, app_repo, monkeypatch, tmp_path):
    config = replace(config, fork_tool="forktool")
    ledger.config = config
    monkeypatch.setattr(Discovery, "discover_deployments", lambda self: [])
    row = create_managed_deployment(
        ledger,
        "sample",
        str(app_repo),
        "owner",
        revision="HEAD",
        unit_name=None,
        fork_created=True,
    )
    ledger.set_deployment_state(row.instance, "gone", destroyed_uid=row.uid)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET created_at=?", (timestamp(NOW - timedelta(days=2)),)
        )
        connection.execute("UPDATE event SET ts=?", (timestamp(NOW - timedelta(hours=2)),))
    monkeypatch.setattr("cobox.hangar.tombstones.utc_now", lambda: NOW)
    namespace_dir = Path(os.environ["TEST_NAMESPACES"])
    namespace_path = namespace_dir / row.namespace
    original_namespace = namespace_path.read_text()
    marker = ownership.marker_path(app_repo)
    original_marker = marker.read_text()
    namespace_path.unlink()
    log = tmp_path / "adapter.log"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    effects = []
    dbs = {}
    cols = {}
    unreadable = set()
    failures = set()
    run = shell.run

    def command(argv, **kwargs):
        if argv[:3] == ["gh", "pr", "list"]:
            return subprocess.CompletedProcess(argv, 0, "[]", "")
        if argv[:2] == ["kubectl", "get"] and "namespaces" in argv:
            if "namespace" in failures:
                return subprocess.CompletedProcess(argv, 1, "", "kubectl unavailable")
            return subprocess.CompletedProcess(
                argv,
                0,
                json.dumps(
                    {
                        "items": [
                            {"metadata": {"name": path.name}} for path in namespace_dir.iterdir()
                        ]
                    }
                ),
                "",
            )
        if argv[:3] == ["kubectl", "get", "namespace"] and "namespace" in unreadable:
            return subprocess.CompletedProcess(argv, 1, "", "namespace stamp unreadable")
        if argv[:3] == ["kubectl", "delete", "namespace"]:
            effects.append(("namespace", argv[3]))
        if (
            argv[:3] == ["git", "-C", str(app_repo)]
            and "--absolute-git-dir" in argv
            and "fork" in unreadable
        ):
            return subprocess.CompletedProcess(argv, 1, "", "fork stamp unreadable")
        if argv[:2] == [config.fork_tool, "rm"]:
            assert '"stop"' in log.read_text(), "app stop must precede fork removal"
            effects.append(("fork", str(app_repo)))
            shutil.rmtree(app_repo)
            return subprocess.CompletedProcess(argv, 0, "", "")
        if "psql" in argv:
            query = kwargs["input_text"]
            if "database" in failures or "database" in unreadable:
                return subprocess.CompletedProcess(argv, 1, "", "psql unavailable")
            if "json_agg(resource)" in query:
                output = json.dumps(
                    [
                        dict(
                            name=name,
                            size_bytes=4096,
                            connections=2,
                            stamp=json.dumps({"cobox": stamp}) if stamp else None,
                        )
                        for name, stamp in dbs.items()
                    ]
                )
            elif "shobj_description" in query:
                name = re.search(r"WHERE datname='([^']+)'", query)[1]
                output = json.dumps({"cobox": dbs[name]}) if dbs.get(name) else ""
            elif query.startswith("SELECT datname"):
                output = "\n".join(name for name in re.findall(r"'([^']+)'", query) if name in dbs)
            elif query.startswith("DROP DATABASE"):
                name = re.search(r'IF EXISTS "([^"]+)"', query)[1]
                effects.append(("database", name))
                del dbs[name]
                output = ""
            else:
                pytest.fail(f"unexpected SQL {query}")
            return subprocess.CompletedProcess(argv, 0, output, "")
        return run(argv, **kwargs)

    def qdrant(request):
        if "collection" in failures or "collection" in unreadable:
            return httpx.Response(503)
        name = request.url.path.removeprefix("/collections/")
        if "collection_disappeared" in failures and request.url.path != "/collections":
            return httpx.Response(404)
        if request.url.path == "/aliases":
            result = {"aliases": []}
        elif request.url.path == "/collections":
            result = {"collections": [{"name": name} for name in cols]}
        elif name in cols:
            if request.method == "DELETE":
                effects.append(("collection", name))
                del cols[name]
                result = True
            else:
                result = {"metadata": {"cobox": cols[name]}}
        else:
            return httpx.Response(404)
        return httpx.Response(200, json={"result": result, "status": "ok"})

    @contextmanager
    def shared_client(_config):
        with httpx.Client(
            base_url="http://qdrant.test", transport=httpx.MockTransport(qdrant)
        ) as client:
            yield client

    monkeypatch.setattr(shell, "run", command)
    monkeypatch.setattr(qdrant_fixtures, "shared_client", shared_client)
    discovery = Discovery(config)
    collector = GarbageCollector(config, ledger, discovery, Provisioner(config, ledger, discovery))

    def seed(kind, stamp="own"):
        value = {"daemon": config.require_daemon_id(), "deployment": row.uid}
        if stamp == "foreign":
            value["daemon"] = "s999"
        elif stamp in {"other_uid", "unknown_uid"}:
            value["deployment"] = stamp
        elif stamp == "none":
            value = None
        if kind == "namespace":
            obj = json.loads(original_namespace)
            obj["metadata"]["labels"] = (
                {
                    ownership.DAEMON_LABEL: value["daemon"],
                    ownership.DEPLOYMENT_LABEL: value["deployment"],
                }
                if value
                else {}
            )
            namespace_path.write_text(json.dumps(obj))
            name = row.namespace
        elif kind in {"database", "provision_database"}:
            name = (
                "provisional"
                if kind == "provision_database"
                else next(iter(row.databases.values()))
            )
            dbs[name] = value
            if kind == "provision_database":
                with ledger.database.transaction() as connection:
                    connection.execute(
                        "UPDATE deployment SET provision_databases=? WHERE instance=?",
                        (json.dumps([name]), row.instance),
                    )
        elif kind == "collection":
            name = "owned_collection"
            cols[name] = value
        else:
            value = dict(value, instance=row.instance) if value else None
            marker.write_text(json.dumps(value))
            name = str(app_repo)
        if stamp == "unreadable":
            unreadable.add("database" if kind == "provision_database" else kind)
        return name

    return SimpleNamespace(
        collector=collector,
        row=row,
        seed=seed,
        effects=effects,
        dbs=dbs,
        cols=cols,
        failures=failures,
        unreadable=unreadable,
        marker=marker,
        original_marker=original_marker,
        namespace_path=namespace_path,
        log=log,
    )


@pytest.mark.parametrize("kind", KINDS)
def test_reclaim_exact_stamp_dry_run_and_events(reclaim_case, ledger, kind):
    case = reclaim_case
    name = case.seed(kind)
    # Only the selected leftover exists; a recorded fork is scanned independently.
    if kind != "fork":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fork_created=0")
    dry = case.collector.collect(dry_run=True)
    assert case.effects == []
    assert not case.log.exists()
    assert len(dry["reclaim"]) == 1
    entry = dry["reclaim"][0]
    assert entry["resource"] == f"{'database' if kind == 'provision_database' else kind} {name}"
    assert case.row.uid in entry["evidence"] and "gone at" in entry["evidence"]
    real = case.collector.collect()
    assert real["reclaim"] == dry["reclaim"]
    assert not real["errors"]
    assert len(case.effects) == 1
    assert any(
        e.kind == "gc.reclaimed" and name in e.message and case.row.uid in e.message
        for e in ledger.list_events()
    )


@pytest.mark.parametrize("failure", ["none", "anchor", "unit", "lock"])
def test_gc_dry_run_leaves_entire_ledger_unchanged(reclaim_case, ledger, monkeypatch, failure):
    case = reclaim_case
    case.seed("fork")
    if failure == "anchor":
        case.seed("namespace", "foreign")
    elif failure == "unit":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET unit_name='foreign-unit'")
        run = shell.run

        def foreign_unit(argv, **kwargs):
            if argv[:3] == ["systemctl", "--user", "show"]:
                return subprocess.CompletedProcess(argv, 0, "COBOX_DAEMON_ID=s999", "")
            return run(argv, **kwargs)

        monkeypatch.setattr(shell, "run", foreign_unit)
    elif failure == "lock":

        @contextmanager
        def locked(*args):
            raise RuntimeError("lifecycle lock unavailable")
            yield

        monkeypatch.setattr(lifecycle, "deployment_lock", locked)
    with ledger.database.transaction() as connection:
        before = list(connection.iterdump())
    for _ in range(2):
        result = case.collector.collect(dry_run=True)
        assert bool(result["errors"]) == (failure in {"anchor", "unit"})
        with ledger.database.transaction() as connection:
            assert list(connection.iterdump()) == before
    assert not case.effects and not case.log.exists()


def test_gc_deduplicates_persistent_refusals(reclaim_case, ledger, monkeypatch):
    case = reclaim_case
    case.seed("fork")
    case.seed("namespace", "foreign")
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: NOW)
    first = case.collector.collect()
    second = case.collector.collect()
    assert first["errors"] and not second["errors"]
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: NOW + timedelta(seconds=61))
    monkeypatch.setattr("cobox.hangar.tombstones.utc_now", lambda: NOW + timedelta(seconds=61))
    third = case.collector.collect()
    assert third["errors"] == first["errors"]
    for kind in ("ownership.refused", "gc.failed"):
        assert sum(e.kind == kind for e in ledger.list_events()) == 1
    assert not case.effects and not case.log.exists()


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("stamp", ["foreign", "other_uid", "unknown_uid", "none", "unreadable"])
def test_reclaim_never_infers_authority(reclaim_case, ledger, kind, stamp):
    case = reclaim_case
    if stamp == "other_uid":
        other = create_managed_deployment(
            ledger,
            "other",
            str(case.marker.parent.parent.parent / "other"),
            "owner",
            revision="HEAD",
            unit_name=None,
        )
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET uid='other_uid', state='gone' WHERE instance=?",
                (other.instance,),
            )
    case.seed(kind, stamp)
    case.log.unlink(missing_ok=True)
    if kind != "fork":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fork_created=0 WHERE instance='sample'")
    result = case.collector.collect()
    assert result["reclaim"] == []
    assert case.effects == []
    assert not case.log.exists()
    if kind != "collection" or stamp in {"unknown_uid", "other_uid"}:
        assert result["unclaimed"] or result["errors"]


@pytest.mark.parametrize(
    "guard",
    [
        "keep_data",
        "protected",
        "config_protected",
        "pinned",
        "legacy",
        "registered",
        "adopted",
        "uid_null",
        "grace",
        "missing_event",
        "newer_state_event",
    ],
)
def test_reclaim_honors_all_row_gates(reclaim_case, ledger, config, guard):
    case = reclaim_case
    for kind in KINDS:
        case.seed(kind)
    with ledger.database.transaction() as connection:
        if guard in {"keep_data", "protected", "pinned"}:
            connection.execute(f"UPDATE deployment SET {guard}=1")
        elif guard == "legacy":
            connection.execute("UPDATE deployment SET app_contract=NULL")
        elif guard in {"registered", "adopted"}:
            connection.execute("UPDATE deployment SET kind=?", (guard,))
        elif guard == "uid_null":
            connection.execute("UPDATE deployment SET uid=NULL")
        elif guard == "grace":
            connection.execute(
                "UPDATE event SET ts=? WHERE kind='deployment.gone'", (timestamp(NOW),)
            )
        elif guard == "missing_event":
            connection.execute("DELETE FROM event WHERE kind='deployment.gone'")
        elif guard == "newer_state_event":
            ledger._append_event(connection, "deployment.ready", "sample", "revived")
    if guard == "config_protected":
        ledger.config_provider = lambda: __import__("dataclasses").replace(
            config, protected=("sample",)
        )
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects and not case.log.exists()
    if guard == "keep_data":
        assert not any(entry["kind"] == "database" for entry in result["unclaimed"])
    if guard in {"protected", "config_protected", "pinned"}:
        assert any(
            guard.removeprefix("config_") in entry["reason"] for entry in result["unclaimed"]
        )


@pytest.mark.parametrize("replacement", ["empty", "different_uid"])
def test_lost_or_replaced_ledger_reclaims_nothing(reclaim_case, ledger, replacement):
    case = reclaim_case
    for kind in KINDS:
        case.seed(kind)
    with ledger.database.transaction() as connection:
        if replacement == "empty":
            connection.execute("DELETE FROM event")
            connection.execute("DELETE FROM deployment")
        else:
            connection.execute("UPDATE deployment SET uid='replacement'")
    result = case.collector.collect()
    assert not case.effects and not result["reclaim"]
    assert any("ledger does not know" in entry["reason"] for entry in result["unclaimed"])


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("change", ["revived", "uid_changed"])
def test_row_rechecked_at_each_effect(reclaim_case, ledger, monkeypatch, kind, change):
    case = reclaim_case
    case.seed(kind)
    if kind != "fork":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fork_created=0")
    original = lifecycle.deployment_lock

    @contextmanager
    def changed(config, instance):
        with original(config, instance):
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE deployment SET "
                    + ("state='ready'" if change == "revived" else "uid='replacement'")
                )
            yield

    monkeypatch.setattr(lifecycle, "deployment_lock", changed)
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects and not case.log.exists()


@pytest.mark.parametrize("kind", KINDS)
def test_resource_stamp_rechecked_at_the_effect(reclaim_case, ledger, monkeypatch, kind):
    case = reclaim_case
    case.seed(kind)
    if kind != "fork":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fork_created=0")
    original = lifecycle.deployment_lock

    @contextmanager
    def changed(config, instance):
        with original(config, instance):
            case.seed(kind, "foreign")
            yield

    monkeypatch.setattr(lifecycle, "deployment_lock", changed)
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects and not case.log.exists()
    assert any(e.kind == "gc.failed" for e in ledger.list_events())
    assert result["errors"]


@pytest.mark.parametrize("manifest", ["supported", "missing", "unsupported"])
def test_unclaimed_legacy_explains_adopt_or_manual_teardown(reclaim_case, ledger, manifest):
    case = reclaim_case
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='ready', app_contract=NULL, uid=NULL")
    checkout = case.marker.parent.parent
    if manifest == "missing":
        (checkout / "cobox.yaml").unlink()
    elif manifest == "unsupported":
        (checkout / "cobox.yaml").write_text("schema: 999\n")
    result = case.collector.collect(dry_run=True)
    item = next(entry for entry in result["unclaimed"] if entry["kind"] == "deployment")
    assert "never changes legacy" in item["reason"]
    assert item["owner"] == "owner"
    if manifest == "supported":
        assert item["next"] == "cobox adopt sample"
    else:
        assert str(checkout) in item["next"]
        assert "cobox forget sample" in item["next"]
    assert not case.effects


@pytest.mark.parametrize("kind", ["registered", "adopted"])
def test_unclaimed_found_stack_names_adopt_and_lease_owner(reclaim_case, ledger, kind):
    case = reclaim_case
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='ready', kind=?, uid=NULL", (kind,))
    ledger.create_lease("sample", "current-user", "1h")
    result = case.collector.collect(dry_run=True)
    item = next(entry for entry in result["unclaimed"] if entry["kind"] == "deployment")
    assert item["next"] == "cobox adopt sample"
    assert item["owner"] == "current-user"
    assert "without a cobox stamp" in item["reason"]


def test_unclaimed_foreign_namespace_has_owner_cost_and_action(reclaim_case):
    case = reclaim_case
    name = case.seed("namespace", "foreign")
    result = case.collector.collect(dry_run=True)
    item = next(entry for entry in result["unclaimed"] if entry["kind"] == "namespace")
    assert item["name"] == name and item["owner"] == "s999"
    assert item["cost"] == {"present": True}
    assert item["reason"] == "holds no lease here" and "daemon s999" in item["next"]


@pytest.mark.parametrize("kind", ["namespace", "database", "collection", "fork"])
def test_unclaimed_unknown_incarnation_never_authorizes_cleanup(reclaim_case, kind):
    case = reclaim_case
    name = case.seed(kind, "unknown_uid")
    result = case.collector.collect(dry_run=True)
    item = next(entry for entry in result["unclaimed"] if entry["name"] == name)
    assert item["reason"] == "stamped by this daemon for an incarnation its ledger does not know"
    assert item["owner"] == "box" and item["next"]
    assert not case.effects


@pytest.mark.parametrize("stamp", ["none", "foreign", "other_uid", "unreadable"])
def test_unclaimed_fork_names_clean_check_and_configured_tool(reclaim_case, stamp):
    case = reclaim_case
    name = case.seed("fork", stamp)
    item = next(entry for entry in case.collector.collect()["unclaimed"] if entry["name"] == name)
    assert "clean" in item["next"] and "forktool rm fakeapp sample" in item["next"]
    assert not case.effects


def test_unclaimed_database_reports_usage_and_configured_manual_command(reclaim_case):
    case = reclaim_case
    case.dbs["hand-named"] = None
    item = next(
        entry
        for entry in case.collector.collect(dry_run=True)["unclaimed"]
        if entry["name"] == "hand-named"
    )
    assert item["kind"] == "database" and item["owner"] == "unknown"
    assert item["cost"] == {"size_bytes": 4096, "connections": 2}
    assert (
        "connections=2" in item["reason"] and "usage requires owner confirmation" in item["reason"]
    )
    assert "Confirm with its owner" in item["next"]
    assert (
        "kubectl -n test-infra exec deployment/postgres -- psql -U test -d postgres" in item["next"]
    )
    assert 'DROP DATABASE "hand-named";' in item["next"]
    assert not case.effects


@pytest.mark.parametrize("daemon,owner", [("box", "s999"), ("s999", "box")])
@pytest.mark.parametrize("stamp_kind", ["deployment", "fixture"])
def test_foreign_databases_stay_with_their_daemon(
    reclaim_case, config, ledger, daemon, owner, stamp_kind
):
    from dataclasses import replace

    from cobox.hangar import unclaimed

    case = reclaim_case
    # Include a name recorded here: a foreign stamp takes precedence over local exclusions.
    for name in ("foreign", next(iter(case.row.databases.values()))):
        case.dbs[name] = {"daemon": owner, stamp_kind: "foreign-owner"}
    resources = unclaimed.databases(config)
    entries = unclaimed.report(replace(config, daemon_id=daemon), ledger, resources)
    assert {entry["name"] for entry in entries} == set(case.dbs)
    for entry in entries:
        assert entry["owner"] == owner
        assert entry["cost"] == {"size_bytes": 4096, "connections": 2}
        assert f"daemon {owner}" in entry["next"]
        assert "holds no lease here" in entry["reason"]
        assert "DROP" not in entry["next"]
    assert not case.effects


@pytest.mark.parametrize("stamp_kind", ["deployment", "fixture"])
def test_own_unknown_stamped_database_never_suggests_drop(reclaim_case, stamp_kind):
    case = reclaim_case
    case.dbs["unknown"] = {"daemon": "box", stamp_kind: "lost-ledger"}
    entry = next(
        e for e in case.collector.collect(dry_run=True)["unclaimed"] if e["name"] == "unknown"
    )
    assert entry["owner"] == "box"
    assert "DROP" not in entry["next"]


def test_unclaimed_excludes_recorded_live_provisional_and_fixture_databases(
    reclaim_case, ledger, config
):
    from app_support import seed_fixture

    case = reclaim_case
    case.seed("database")
    case.seed("provision_database")
    live_stamp = {"daemon": "box", "deployment": case.row.uid}
    case.dbs["live_but_not_named"] = live_stamp
    fixture = seed_fixture(config, ledger, "HEAD")
    case.dbs.update({name: None for name in fixture.template_databases.values()})
    case.dbs["fixture_stamped"] = {"daemon": "box", "fixture": fixture.id}
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='ready'")
    result = case.collector.collect(dry_run=True)
    assert not any(entry["kind"] == "database" for entry in result["unclaimed"])


@pytest.mark.parametrize("source", ["namespace", "database", "collection"])
def test_unclaimed_source_failure_reports_error_and_keeps_other_sources(reclaim_case, source):
    case = reclaim_case
    case.seed("namespace", "foreign")
    case.dbs["manual"] = None
    case.seed("collection", "unknown_uid")
    case.failures.add(source)
    result = case.collector.collect(dry_run=True)
    assert result["errors"]
    kinds = {entry["kind"] for entry in result["unclaimed"]}
    assert {"namespace", "database", "collection"} - {source} <= kinds
    assert not case.effects


def test_qdrant_inventory_reads_only_stamps_and_ignores_unstamped(reclaim_case):
    case = reclaim_case
    case.cols["manual_collection"] = None
    assert not any(
        entry["name"] == "manual_collection"
        for entry in case.collector.collect(dry_run=True)["unclaimed"]
    )
    assert not case.effects


def test_collection_disappearing_during_inventory_is_already_absent(reclaim_case):
    case = reclaim_case
    case.seed("collection", "unknown_uid")
    case.failures.add("collection_disappeared")
    result = case.collector.collect(dry_run=True)
    assert not result["errors"]
    assert not any(entry["kind"] == "collection" for entry in result["unclaimed"])
    assert not case.effects


def test_gone_fork_with_foreign_namespace_never_calls_stop(reclaim_case):
    case = reclaim_case
    case.seed("fork")
    case.seed("namespace", "foreign")
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects and not case.log.exists()
    assert any(
        entry["kind"] == "fork" and "daemon s999" in entry["reason"]
        for entry in result["unclaimed"]
    )


def test_gone_describe_failure_preserves_tombstone(reclaim_case, ledger, monkeypatch):
    from cobox.hangar.app import Adapter, AppContractError
    from cobox.hangar.tombstones import gone_at

    case = reclaim_case
    case.seed("fork")
    ledger.note_adapter_unknown(case.row.instance, "describe unavailable", source="describe")
    before = ledger.get_deployment(case.row.instance)
    receipt = gone_at(ledger, before)

    def fail(*args):
        raise AppContractError("describe unavailable")

    monkeypatch.setattr(Adapter, "describe", fail)
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects and not case.log.exists()
    assert result["errors"] and "describe unavailable" in result["errors"][0]
    entry = next(e for e in result["unclaimed"] if e["kind"] == "fork")
    assert "describe unavailable" in entry["reason"]
    assert ledger.get_deployment(case.row.instance) == before
    assert gone_at(ledger, before) == receipt
    assert not any(e.kind == "deployment.degraded" for e in ledger.list_events())


@pytest.mark.parametrize("guard", ["none", "pinned", "protected", "legacy"])
@pytest.mark.parametrize("source", ["database", "collection", "both"])
def test_empty_gone_destroy_is_noop_despite_unreachable_sources(
    reclaim_case, ledger, guard, source
):
    case = reclaim_case
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET databases='{}', provision_databases='[]', fork_created=0"
        )
        if guard in {"pinned", "protected"}:
            connection.execute(f"UPDATE deployment SET {guard}=1")
        elif guard == "legacy":
            connection.execute("UPDATE deployment SET app_contract=NULL")
    case.failures.update({"database", "collection"} if source == "both" else {source})
    before = ledger.get_deployment(case.row.instance)
    events = ledger.list_events()
    for _ in range(2):
        assert case.collector.provisioner.destroy(case.row.instance) == before.as_dict()
    assert ledger.get_deployment(case.row.instance) == before
    assert ledger.list_events() == events
    assert not case.effects


@pytest.mark.parametrize("source", ["database", "collection"])
def test_gone_destroy_refuses_unreachable_recorded_data(reclaim_case, ledger, source):
    case = reclaim_case
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fork_created=0, qdrant=?",
            (json.dumps({"alias_prefix": "recorded_", "collections": []}),),
        )
    case.failures.add(source)
    before = ledger.get_deployment(case.row.instance)
    with pytest.raises(RuntimeError, match="PostgreSQL|Qdrant"):
        case.collector.provisioner.destroy(case.row.instance)
    assert ledger.get_deployment(case.row.instance) == before
    assert not case.effects


def test_revived_row_stops_reclaim_between_resources(reclaim_case, ledger, monkeypatch):
    case = reclaim_case
    for kind in KINDS:
        case.seed(kind)
    original = lifecycle.deployment_lock

    @contextmanager
    def changed(config, instance):
        with original(config, instance):
            if case.effects:
                with ledger.database.transaction() as connection:
                    connection.execute("UPDATE deployment SET state='ready'")
            yield

    monkeypatch.setattr(lifecycle, "deployment_lock", changed)
    result = case.collector.collect()
    assert len(case.effects) == 1
    assert len(result["reclaim"]) == 1
    assert case.effects[0][0] == "fork"
    # The app's stop removed its namespace during fork cleanup. Later data effects stop.
    assert case.dbs and case.cols


def test_fork_marker_must_match_instance_as_well_as_daemon_and_uid(reclaim_case):
    case = reclaim_case
    case.seed("fork")
    marker = json.loads(case.marker.read_text())
    marker["instance"] = "other"
    case.marker.write_text(json.dumps(marker))
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects and not case.log.exists()
    assert any("recorded instance" in entry["reason"] for entry in result["unclaimed"])


def test_reclaim_grace_uses_configured_duration(reclaim_case, config):
    from dataclasses import replace

    case = reclaim_case
    case.seed("namespace")
    case.collector.config = replace(config, retention=replace(config.retention, reclaim_grace="3h"))
    assert not case.collector.collect()["reclaim"]
    assert not case.effects


@pytest.mark.parametrize("kind", ["namespace", "database", "provision_database", "fork"])
def test_changed_resource_record_does_not_redirect_reclaim(reclaim_case, ledger, monkeypatch, kind):
    case = reclaim_case
    case.seed(kind)
    if kind != "fork":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fork_created=0")
    original = lifecycle.deployment_lock
    changes = {
        "namespace": "namespace='replacement'",
        "database": "databases='{}'",
        "provision_database": "provision_databases='[]'",
        "fork": "fork_created=0",
    }

    @contextmanager
    def changed(config, instance):
        with original(config, instance):
            with ledger.database.transaction() as connection:
                connection.execute(f"UPDATE deployment SET {changes[kind]}")
            yield

    monkeypatch.setattr(lifecycle, "deployment_lock", changed)
    result = case.collector.collect()
    assert not result["reclaim"]
    assert any("recorded resource changed" in entry["reason"] for entry in result["unclaimed"])
    assert not case.effects and not case.log.exists()


@pytest.mark.parametrize("kind", KINDS)
def test_missing_namespace_is_reported_until_explicit_destroy(reclaim_case, ledger, kind):
    case = reclaim_case
    name = case.seed(kind)
    if kind != "fork":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fork_created=0")
    ledger.set_deployment_state(case.row.instance, "ready")
    assert ledger.mark_missing_gone(set()) == [case.row.instance]
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE event SET ts=?", (timestamp(NOW - timedelta(hours=2)),))
    missing = next(e for e in ledger.list_events() if e.kind == "deployment.missing")
    assert json.loads(missing.message) == {"uid": case.row.uid}
    for dry_run in (True, False):
        result = case.collector.collect(dry_run=dry_run)
        assert not result["reclaim"] and not case.effects and not case.log.exists()
        entry = next(entry for entry in result["unclaimed"] if entry["name"] == name)
        assert "no teardown receipt" in entry["reason"]
        assert entry["next"] == f"cobox destroy {case.row.instance}"
    result = case.collector.provisioner.destroy(case.row.instance)
    assert result["state"] == "gone" and len(case.effects) == 1
    receipt = next(e for e in ledger.list_events() if e.kind == "deployment.destroyed")
    assert json.loads(receipt.message) == {"uid": case.row.uid}
    gone = next(e for e in ledger.list_events() if e.kind == "deployment.gone")
    assert gone.ts == receipt.ts


@pytest.mark.parametrize("receipt", [None, "wrong_uid", "malformed", "other_type"])
def test_tombstone_requires_structured_receipt_for_exact_uid(reclaim_case, ledger, receipt):
    case = reclaim_case
    case.seed("database")
    with ledger.database.transaction() as connection:
        if receipt is None:
            connection.execute("DELETE FROM event WHERE kind='deployment.destroyed'")
        else:
            connection.execute(
                "UPDATE event SET message=? WHERE kind='deployment.destroyed'",
                (
                    {"wrong_uid": '{"uid":"wrong"}', "malformed": "not json", "other_type": "[]"}[
                        receipt
                    ],
                ),
            )
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects
    entry = next(e for e in result["unclaimed"] if e["kind"] == "database")
    assert "no teardown receipt" in entry["reason"]
    assert entry["next"] == "cobox destroy sample"


@pytest.mark.parametrize("guard", ["protected", "config_protected", "pinned"])
def test_explicit_gone_destroy_keeps_held_resources(reclaim_case, ledger, config, guard):
    from dataclasses import replace

    case = reclaim_case
    for kind in KINDS:
        case.seed(kind)
    if guard == "config_protected":
        case.collector.provisioner.config = replace(config, protected=("sample",))
    else:
        with ledger.database.transaction() as connection:
            connection.execute(f"UPDATE deployment SET {guard}=1")
    with pytest.raises(RuntimeError, match=guard.removeprefix("config_")):
        case.collector.provisioner.destroy(case.row.instance)
    assert not case.effects and not case.log.exists()


def test_explicit_gone_destroy_preserves_kept_data(reclaim_case, ledger):
    case = reclaim_case
    for kind in KINDS:
        case.seed(kind)
    result = case.collector.provisioner.destroy(case.row.instance, keep_data=True)
    assert result["keep_data"]
    assert case.dbs and case.cols
    assert {kind for kind, _ in case.effects} == {"fork", "namespace"}
    stop = next(json.loads(line) for line in case.log.read_text().splitlines() if '"stop"' in line)
    assert "--keep-data" in stop["argv"]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("stamp", ["foreign", "other_uid", "none", "unreadable"])
def test_explicit_gone_destroy_still_requires_resource_ownership(reclaim_case, ledger, kind, stamp):
    case = reclaim_case
    case.seed(kind, stamp)
    if kind != "fork":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fork_created=0")
    with suppress(RuntimeError, ValueError):
        case.collector.provisioner.destroy(case.row.instance)
    assert not case.effects and not case.log.exists()


def test_teardown_receipt_is_rechecked_before_effect(reclaim_case, ledger, monkeypatch):
    case = reclaim_case
    for kind in KINDS:
        case.seed(kind)
    lock = lifecycle.deployment_lock

    @contextmanager
    def lose_receipt(config, instance):
        with lock(config, instance):
            with ledger.database.transaction() as connection:
                connection.execute("DELETE FROM event WHERE kind='deployment.destroyed'")
            yield

    monkeypatch.setattr(lifecycle, "deployment_lock", lose_receipt)
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects and not case.log.exists()
    assert all(entry["next"] == "cobox destroy sample" for entry in result["unclaimed"])


@pytest.mark.parametrize(
    "change", ["state='ready'", "uid='replacement'", "protected=1", "pinned=1"]
)
def test_gone_fork_rechecks_row_after_app_stop(reclaim_case, ledger, monkeypatch, change):
    from cobox.hangar.app import Adapter

    case = reclaim_case
    case.seed("fork")
    stop = Adapter.stop

    def change_row(adapter, *args, **kwargs):
        answer = stop(adapter, *args, **kwargs)
        with ledger.database.transaction() as connection:
            connection.execute(f"UPDATE deployment SET {change}")
        return answer

    monkeypatch.setattr(Adapter, "stop", change_row)
    result = case.collector.collect()
    assert not result["reclaim"] and not case.effects
    assert result["errors"]
    assert case.marker.exists()


@pytest.mark.parametrize("guard", ["protected", "config_protected", "pinned", "legacy"])
@pytest.mark.parametrize("kind", ["database", "provision_database"])
def test_recorded_unstamped_database_never_offers_drop(reclaim_case, ledger, config, guard, kind):
    from dataclasses import replace

    case = reclaim_case
    name = case.seed(kind, "none")
    if guard == "config_protected":
        case.collector.config = replace(config, protected=("sample",))
    else:
        with ledger.database.transaction() as connection:
            assignment = "app_contract=NULL" if guard == "legacy" else f"{guard}=1"
            connection.execute(f"UPDATE deployment SET {assignment}")
    for dry_run in (True, False):
        result = case.collector.collect(dry_run=dry_run)
        item = next(item for item in result["unclaimed"] if item["name"] == name)
        assert "DROP DATABASE" not in item["next"]
        if guard in {"protected", "config_protected"}:
            assert "protected" in item["reason"] and "protected config" in item["next"]
        elif guard == "pinned":
            assert "pinned" in item["reason"] and "cobox unpin sample" in item["next"]
        else:
            assert "legacy" in item["reason"] and "cobox forget sample" in item["next"]
    assert not case.effects


def test_ordinary_gc_does_not_reclaim_row_reconciled_after_recheck(
    reclaim_case, ledger, monkeypatch
):
    case = reclaim_case
    case.seed("database")
    ledger.set_deployment_state(case.row.instance, "degraded")
    original = case.collector.provisioner._destroy

    def reconcile_then_destroy(instance, **kwargs):
        ledger.set_deployment_state(instance, "ready")
        assert ledger.mark_missing_gone(set()) == [instance]
        return original(instance, **kwargs)

    monkeypatch.setattr(case.collector.provisioner, "_destroy", reconcile_then_destroy)
    result = case.collector.collect()
    assert result["deployments"] == [case.row.instance]
    assert not result["errors"] and not case.effects and case.dbs
    assert ledger.get_deployment(case.row.instance).state == "gone"
    assert not any(
        e.kind == "deployment.destroyed" and e.ts > timestamp(NOW - timedelta(hours=2))
        for e in ledger.list_events()
    )


@pytest.mark.parametrize("kind", KINDS)
def test_gc_dry_run_never_takes_deployment_locks(reclaim_case, ledger, monkeypatch, kind):
    case = reclaim_case
    name = case.seed(kind)
    if kind != "fork":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fork_created=0")

    def forbidden(*args):
        pytest.fail("dry run must not acquire a deployment lock")

    monkeypatch.setattr(lifecycle, "deployment_lock", forbidden)
    result = case.collector.collect(dry_run=True)
    assert not result["errors"] and not case.effects
    assert any(item["resource"].endswith(name) for item in result["reclaim"])


@pytest.mark.parametrize("keep_data", [False, True])
@pytest.mark.parametrize("qdrant", [False, True])
def test_gone_destroy_ignores_other_rows_fork_and_collection_errors(
    reclaim_case, ledger, monkeypatch, tmp_path, keep_data, qdrant
):
    case = reclaim_case
    case.seed("namespace")
    if qdrant:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET qdrant=? WHERE instance=?",
                (json.dumps({"alias_prefix": "recorded_", "collections": []}), case.row.instance),
            )
    other = tmp_path / "other-fork"
    other.mkdir()
    create_managed_deployment(
        ledger, "other", str(other), "other", revision="HEAD", unit_name=None, fork_created=True
    )
    ledger.set_deployment_state("other", "gone")
    read_fork = ownership.read_fork

    def unreadable_fork(path, *args, **kwargs):
        if str(path) == str(other):
            return ownership.Stamp(error="other fork unreadable")
        return read_fork(path, *args, **kwargs)

    @contextmanager
    def client(_config):
        def respond(request):
            if request.url.path == "/aliases":
                result = {"aliases": []}
            elif request.url.path == "/collections":
                result = {"collections": [{"name": "other_collection"}]}
            else:
                return httpx.Response(503)
            return httpx.Response(200, json={"result": result, "status": "ok"})

        with httpx.Client(
            base_url="http://qdrant.test", transport=httpx.MockTransport(respond)
        ) as c:
            yield c

    monkeypatch.setattr(ownership, "read_fork", unreadable_fork)
    monkeypatch.setattr(qdrant_fixtures, "shared_client", client)
    # The real inventory still reports both failures for GC.
    from cobox.hangar import unclaimed

    errors = []
    unclaimed.inventory(case.collector.config, ledger, set(), errors)
    assert any("unclaimed collection other_collection:" in error for error in errors), errors
    assert any("unclaimed fork" in error and "other fork unreadable" in error for error in errors)
    result = case.collector.provisioner.destroy(case.row.instance, keep_data=keep_data)
    assert result["state"] == "gone"
    assert ("namespace", case.row.namespace) in case.effects
    assert other.exists() and ledger.get_deployment("other").state == "gone"


@pytest.mark.parametrize("reference", ["alias", "fixture"])
def test_gone_destroy_refuses_unreadable_referenced_collection(
    reclaim_case, ledger, config, monkeypatch, reference
):
    from app_support import seed_fixture

    case = reclaim_case
    name = case.seed("collection")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET qdrant=? WHERE instance=?",
            (json.dumps({"alias_prefix": "recorded_", "collections": []}), case.row.instance),
        )
    if reference == "fixture":
        fixture = seed_fixture(config, ledger, "HEAD")
        name = qdrant_fixtures._fixture_collection("recorded_docs__one", fixture.id)
        manifest = {
            "version": 1,
            "collections": [
                {
                    "alias_suffix": "docs__one",
                    "family": "docs",
                    "spec": {},
                    "config_fingerprint": "fp",
                    "point_count": 0,
                    "snapshot_sha256": "sha",
                    "snapshot": "snapshot",
                    "shards": [],
                }
            ],
        }
        (Path(fixture.artifacts_dir) / "qdrant.json").write_text(json.dumps(manifest))
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET fixture_id=?", (fixture.id,))

    @contextmanager
    def client(_config):
        def respond(request):
            if request.url.path == "/aliases":
                result = {
                    "aliases": [{"alias_name": "recorded_docs", "collection_name": name}]
                    if reference == "alias"
                    else []
                }
            elif request.url.path == "/collections":
                result = {"collections": [{"name": name}]}
            else:
                return httpx.Response(503)
            return httpx.Response(200, json={"result": result, "status": "ok"})

        with httpx.Client(
            base_url="http://qdrant.test", transport=httpx.MockTransport(respond)
        ) as c:
            yield c

    monkeypatch.setattr(qdrant_fixtures, "shared_client", client)
    with pytest.raises(RuntimeError, match=f"unclaimed collection {name}:"):
        case.collector.provisioner.destroy(case.row.instance)
    assert not case.effects


@pytest.mark.parametrize("declared", [False, True])
def test_gone_destroy_reclaims_exact_stamped_collections_without_other_collection_errors(
    reclaim_case, ledger, monkeypatch, declared
):
    case = reclaim_case
    name = case.seed("collection")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fork_created=0, qdrant=?",
            (json.dumps({"alias_prefix": "recorded_", "collections": []}) if declared else None,),
        )
    original = qdrant_fixtures.shared_client

    @contextmanager
    def client(config):
        with original(config) as c:
            request = c.request

            def respond(method, url, **kwargs):
                if str(url) == "/collections":
                    return httpx.Response(
                        200,
                        json={
                            "status": "ok",
                            "result": {
                                "collections": [{"name": name}, {"name": "other_collection"}]
                            },
                        },
                        request=httpx.Request(method, "http://qdrant.test/collections"),
                    )
                if str(url) == "/collections/other_collection":
                    return httpx.Response(
                        503, request=httpx.Request(method, "http://qdrant.test" + str(url))
                    )
                return request(method, url, **kwargs)

            monkeypatch.setattr(c, "request", respond)
            yield c

    monkeypatch.setattr(qdrant_fixtures, "shared_client", client)
    result = case.collector.provisioner.destroy(case.row.instance)
    assert result["state"] == "gone"
    assert case.effects == [("collection", name)] and not case.cols


def test_gone_fork_cleanup_retries_after_backoff(
    reclaim_case, ledger, adapter_overrides, monkeypatch
):
    case = reclaim_case
    case.seed("fork")
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: NOW)
    adapter_overrides(stop={"exit_code": 7})
    first = case.collector.collect()
    assert first["errors"] and ledger.get_deployment(case.row.instance).state == "gone"
    calls = case.log.read_text()
    assert ledger.cleanup_failure(case.row)["failures"] == 1
    case.collector.collect()
    assert case.log.read_text() == calls
    assert ledger.cleanup_failure(case.row)["failures"] == 1
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: NOW + timedelta(seconds=61))
    monkeypatch.setattr("cobox.hangar.tombstones.utc_now", lambda: NOW + timedelta(seconds=61))
    adapter_overrides()
    retry = case.collector.collect()
    assert retry["reclaim"] and not retry["errors"]
    assert ledger.cleanup_failure(case.row) is None
    assert not ledger.get_deployment(case.row.instance).adapter_unknown
