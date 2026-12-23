import json
import subprocess
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import copy_template_db

from cobox.core import ownership, units
from cobox.core.config import load_defaults
from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.fixtures import manager as fixtures
from cobox.fixtures.qdrant import _fixture_collection
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.hooks import HangarFixtureHooks


def test_identity_default_missing_and_realm(config, tmp_path):
    assert load_defaults().require_daemon_id() == "box"
    isolated = replace(config, state_dir=tmp_path / "isolated", daemon_id=None)
    with pytest.raises(ValueError, match="daemon_id is not set for state_dir.*isolated daemon"):
        isolated.require_daemon_id()
    with pytest.raises(ValueError, match="box needs the default"):
        replace(isolated, daemon_id="box").require_daemon_id()
    for value in ("a", "test-1", "abcdx", "1234", "ABCD"):
        with pytest.raises(ValueError):
            replace(isolated, daemon_id=value).require_daemon_id()
    realm = replace(isolated, daemon_id="s123")
    assert realm.qualify_instance("demo") == "s123-demo"
    assert realm.qualify_instance("s123-demo") == "s123-demo"
    assert len(realm.qualify_instance("x" * 9)) == 14
    with pytest.raises(ValueError, match="room for user part: 9"):
        realm.qualify_instance("x" * 10)


@pytest.mark.parametrize(
    "comment", [None, "", "ordinary comment", "[]", '"text"', '{"application": "note"}']
)
def test_comments_without_service_key_have_no_service_mark(comment):
    stamp = ownership.decode(comment, envelope=True)
    assert stamp.service is None and not stamp.daemon and not stamp.error


@pytest.mark.parametrize("field", ["name", "unit", "resource"])
@pytest.mark.parametrize("invalid", [None, "", "  ", 42, [], {}])
def test_service_mark_requires_nonempty_strings(field, invalid):
    mark = dict(name="results-store", unit="example-store.service", resource="store")
    mark[field] = invalid
    stamp = ownership.decode(json.dumps({"service": mark}), envelope=True)
    assert stamp.service.error == f"{field} must be a non-empty string"
    del mark[field]
    assert ownership.decode({"service": mark}, envelope=True).service.error == stamp.service.error


@pytest.mark.parametrize(
    "unit",
    [
        "-example.service",
        "two units.service",
        "bad\nunit",
        "bad/unit.service",
        "$(command).service",
        "example;stop",
        "a" * 256,
    ],
)
def test_service_mark_rejects_unsafe_unit_names(unit):
    stamp = ownership.decode(
        {"service": dict(name="store", unit=unit, resource="store")}, envelope=True
    )
    assert stamp.service.error == "unit is not a plausible systemd unit name"


def test_service_mark_allows_extra_fields_and_cobox_keeps_its_decode_contract():
    mark = dict(name="any free text", unit="example:store@one.service", resource="store", extra=1)
    stamp = ownership.decode({"service": mark}, envelope=True)
    assert stamp.service == ownership.ServiceMark(mark["name"], mark["unit"], mark["resource"])
    assert stamp.value is None and not stamp.daemon and not stamp.error
    for cobox_stamp in (None, {}, {"daemon": "box", "deployment": "uid"}):
        decoded = ownership.decode({"cobox": cobox_stamp, "service": mark}, envelope=True)
        assert decoded == ownership.Stamp(cobox_stamp)
    assert ownership.decode({"daemon": "box"}) == ownership.Stamp({"daemon": "box"})


@pytest.mark.parametrize(
    "mark,reason",
    [
        (
            dict(name="results-store", unit="example-store.service", resource="store"),
            "carries service results-store's mark",
        ),
        (None, "carries a service mark"),
    ],
)
def test_effect_refuses_service_mark_without_adopt_remedy(ledger, mark, reason):
    with pytest.raises(ownership.NotOwned) as refused:
        ownership.check(
            ownership.decode({"service": mark}, envelope=True),
            dict(daemon="box", deployment="uid"),
            "drop",
            "database store",
            instance="example",
            ledger=ledger,
        )
    assert reason in str(refused.value)
    assert "next: leave it to that service" in str(refused.value)
    assert "cobox adopt" not in str(refused.value)
    [event] = ledger.list_events(1)
    assert event.kind == "ownership.refused" and event.message == str(refused.value)


@pytest.mark.parametrize("previous", [None, dict(daemon="s123", deployment="uid")])
@pytest.mark.parametrize("refused", [False, True])
def test_stamp_database_guards_service_marks_in_write_transaction(
    config, monkeypatch, previous, refused
):
    expected = dict(daemon="box", deployment="uid")
    queries = []

    def sql(query, **kwargs):
        queries.append(query)
        if refused:
            raise fixtures.FixtureError("ERROR: database carries a service mark")
        return ""

    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    if refused:
        with pytest.raises(
            ownership.NotOwned, match="carries a service mark; next: leave it to that service"
        ):
            fixtures.stamp_database("store", expected, config=config, previous=previous)
    else:
        fixtures.stamp_database("store", expected, config=config, previous=previous)
    [query] = queries
    assert query.startswith("DO $cobox_stamp$") and query.endswith("END $cobox_stamp$;")
    assert "LOCK TABLE" not in query
    assert ("FOR UPDATE" in query) == (previous is not None)
    assert "SELECT description INTO comment_text" in query
    assert "EXCEPTION WHEN invalid_text_representation THEN actual := NULL; END;" in query
    guard = "IF jsonb_typeof(actual) = 'object' AND actual ? 'service' THEN"
    assert query.index(guard) < query.index('COMMENT ON DATABASE "store"')
    assert query.index("comment_text::jsonb") < query.index("EXCEPTION WHEN") < query.index(guard)
    assert ("database ownership changed" in query) == (previous is not None)
    if previous is not None:
        assert query.index(guard) < query.index("actual := actual->'cobox'")
        assert json.dumps(previous) in query and json.dumps(expected) in query


def test_stamp_database_preserves_unrelated_psql_errors(monkeypatch):
    def fail(*args, **kwargs):
        raise fixtures.FixtureError("connection refused")

    monkeypatch.setattr(fixtures, "postgres_sql", fail)
    with pytest.raises(fixtures.FixtureError, match="connection refused"):
        fixtures.stamp_database("store", dict(daemon="box"))


@pytest.mark.parametrize("load", ["loaded", "not-found", "masked"])
def test_service_state_uses_bounded_user_systemctl_argv(monkeypatch, load):
    def run(argv, **kwargs):
        assert argv == [
            "systemctl",
            "--user",
            "show",
            "-p",
            "LoadState",
            "-p",
            "ActiveState",
            "example-store.service",
        ]
        assert kwargs == {"timeout": 30}
        return subprocess.CompletedProcess(argv, 0, f"ActiveState=inactive\nLoadState={load}\n", "")

    monkeypatch.setattr(units.shell, "run", run)
    assert units.service_state("example-store.service") == dict(
        load_state=load, active_state="inactive"
    )


@pytest.mark.parametrize("code,output,error", [(1, "", "bus unavailable"), (0, "", "no LoadState")])
def test_service_state_refuses_failed_or_incomplete_show(monkeypatch, code, output, error):
    monkeypatch.setattr(
        units.shell,
        "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(argv, code, output, "bus unavailable"),
    )
    with pytest.raises(RuntimeError, match=error):
        units.service_state("example-store.service")


def test_identity_lock(config, ledger):
    assert ownership.lock_identity(config) == "box"
    assert ownership.lock_identity(config) == "box"
    with pytest.raises(ValueError, match="this ledger belongs to daemon box; config says s123"):
        ownership.lock_identity(replace(config, daemon_id="s123"))
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT count(*) FROM daemon_identity").fetchone()[0] == 1


def test_missing_id_rejected_before_ledger_write(config, tmp_path):
    config = replace(config, state_dir=tmp_path / "other", daemon_id=None)
    copy_template_db(config.database_path)
    with pytest.raises(ValueError, match="daemon_id is not set"):
        Ledger(Database(config.database_path), config=config)
    with Database(config.database_path).transaction() as connection:
        assert connection.execute("SELECT count(*) FROM daemon_identity").fetchone()[0] == 0


@pytest.mark.parametrize(
    "stamp",
    [
        ownership.Stamp(),
        ownership.Stamp({"daemon": "box", "deployment": "old"}),
        ownership.Stamp({"daemon": "s999", "deployment": "uid"}),
        ownership.Stamp(error="offline"),
    ],
)
def test_refusal_verdicts_audited(config, ledger, stamp):
    with pytest.raises(
        ownership.NotOwned, match="refusing to drop database target:.*next:"
    ) as refused:
        ownership.check(
            stamp,
            {"daemon": "box", "deployment": "uid"},
            "drop",
            "database target",
            instance="demo",
            ledger=ledger,
            tool="psql",
        )
    event = ledger.list_events(1)[0]
    assert event.kind == "ownership.refused"
    if stamp == ownership.Stamp():
        assert refused.value.next_command == "cobox adopt demo"
        assert str(refused.value) == (
            "refusing to drop database target: carries no cobox stamp; next: cobox adopt demo"
        )
    else:
        assert refused.value.next_command is None


def test_mine_and_missing():
    ownership.check(
        ownership.Stamp({"daemon": "box", "deployment": "uid"}),
        {"daemon": "box", "deployment": "uid"},
        "delete",
        "resource",
    )
    ownership.check(ownership.Stamp(missing=True), {"daemon": "box"}, "delete", "resource")


@pytest.mark.parametrize("state", ["fresh", "mine", "foreign", "unstamped", "unreadable"])
def test_namespace_precreate(config, ledger, monkeypatch, state):
    calls = []
    deployment = SimpleNamespace(instance="demo", uid="uid")
    labels = {
        ownership.DAEMON_LABEL: "box" if state == "mine" else "s999",
        ownership.DEPLOYMENT_LABEL: "uid",
    }
    if state == "unstamped":
        labels = {}

    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        if argv[1] == "create":
            return subprocess.CompletedProcess(
                argv, 0 if state == "fresh" else 1, "", "AlreadyExists"
            )
        return subprocess.CompletedProcess(
            argv,
            1 if state == "unreadable" else 0,
            json.dumps({"metadata": {"labels": labels}}),
            "offline",
        )

    monkeypatch.setattr(ownership.shell, "run", run)
    if state in {"fresh", "mine"}:
        ownership.create_namespace(config, deployment, "app-demo", ledger=ledger)
    else:
        with pytest.raises(ownership.NotOwned):
            ownership.create_namespace(config, deployment, "app-demo", ledger=ledger)
    assert calls[0][0] == ["kubectl", "create", "-f", "-"]
    manifest = json.loads(calls[0][1]["input_text"])
    assert manifest["metadata"]["labels"][ownership.DAEMON_LABEL] == "box"
    assert manifest["metadata"]["labels"][ownership.DEPLOYMENT_LABEL] == "uid"
    assert ownership.DAEMON_LABEL == "cobox/daemon"
    assert ownership.DEPLOYMENT_LABEL == "cobox/deployment"


@pytest.mark.parametrize(
    ("labels", "expected_value"),
    [
        (
            {ownership.DAEMON_LABEL: "box", ownership.DEPLOYMENT_LABEL: "uid"},
            {"daemon": "box", "deployment": "uid"},
        ),
        (
            {},
            {"daemon": None, "deployment": None},
        ),
        (
            None,
            {"daemon": None, "deployment": None},
        ),
    ],
)
def test_read_namespace_reads_neutral_labels_and_handles_null_labels(
    monkeypatch, labels, expected_value
):
    monkeypatch.setattr(
        ownership.shell,
        "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(
            argv, 0, json.dumps({"metadata": {"labels": labels}}), ""
        ),
    )
    stamp = ownership.read_namespace("app-demo")
    assert stamp.error is None
    assert stamp.value == expected_value


def test_take_over_anchor_replaces_namespace_daemon_label_atomically(monkeypatch):
    from cobox.core import runtimes

    labels = {
        ownership.DAEMON_LABEL: "d123",
        ownership.DEPLOYMENT_LABEL: "uid-1",
    }
    patches = []

    def run(argv, **kwargs):
        if argv[:3] == ["kubectl", "get", "namespace"]:
            return subprocess.CompletedProcess(
                argv,
                0,
                json.dumps({"metadata": {"labels": labels, "resourceVersion": "42"}}),
                "",
            )
        assert argv[:4] == ["kubectl", "patch", "namespace", "app-demo"]
        patches.append(json.loads(argv[-1]))
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(ownership.shell, "run", run)
    monkeypatch.setattr(runtimes.shell, "run", run)
    stack = runtimes.KUBERNETES
    anchors = stack.read_anchors("app-demo")
    deployment = SimpleNamespace(uid="uid-1", taken_from_daemon="d123")
    stack.take_over_anchor(deployment, anchors[0], "box")
    assert len(patches) == 1
    assert patches[0] == [
        {"op": "test", "path": "/metadata/resourceVersion", "value": "42"},
        {"op": "test", "path": "/metadata/labels/cobox~1daemon", "value": "d123"},
        {"op": "test", "path": "/metadata/labels/cobox~1deployment", "value": "uid-1"},
        {"op": "replace", "path": "/metadata/labels/cobox~1daemon", "value": "box"},
    ]


def test_uid_provisional_and_gone_reuse(config, ledger, app_repo, app_revision):
    def create():
        return ledger.create_cobox_deployment(
            "demo",
            str(app_repo),
            "owner",
            revision=app_revision,
            unit_name="cobox-supervisor-demo",
            app_contract=1,
        )

    first = create()
    assert len(first.uid) == 32
    ledger.record_provision_checkout(
        "demo",
        None,
        app_repo,
        fork_created=True,
        owner="owner",
        revision=app_revision,
        app="fakeapp",
        fork_tool="forktool",
    )
    assert ledger.get_deployment("demo").uid == first.uid
    assert create().uid == first.uid
    ledger.set_deployment_state("demo", "gone")
    assert create().uid != first.uid


def test_fork_marker_private_and_guard(config, ledger, app_repo, app_revision):
    deployment = ledger.create_cobox_deployment(
        "demo",
        str(app_repo),
        "owner",
        revision=app_revision,
        unit_name="cobox-demo",
        app_contract=1,
    )
    with pytest.raises(ownership.NotOwned, match="cobox adopt demo"):
        ownership.check_fork(config, deployment, "remove", ledger=ledger)
    ownership.write_fork(config, deployment)
    ownership.check_fork(config, deployment, "remove", ledger=ledger)
    marker = ownership.marker_path(app_repo)
    assert marker.parent == app_repo / ".git"
    assert json.loads(marker.read_text())["instance"] == "demo"
    assert not (app_repo / "cobox-owner.json").exists()
    marker.write_text('{"daemon":"s999","deployment":"uid"}')
    with pytest.raises(ownership.NotOwned, match="owned by daemon s999"):
        ownership.check_fork(config, deployment, "checkout")


def _supplied(ledger, app_repo, app_revision, instance):
    return ledger.create_cobox_deployment(
        instance,
        str(app_repo),
        "owner",
        revision=app_revision,
        unit_name=f"cobox-{instance}",
        app_contract=1,
    )


def test_own_ended_incarnation_stamp_is_replaced(config, ledger, app_repo, app_revision):
    # #126: a supplied checkout this daemon stamped for a destroyed deployment.
    old = _supplied(ledger, app_repo, app_revision, "first")
    ownership.write_fork(config, old, ledger=ledger)
    ledger.set_deployment_state("first", "gone")
    new = _supplied(ledger, app_repo, app_revision, "second")
    ownership.write_fork(config, new, ledger=ledger)
    marker = json.loads(ownership.marker_path(app_repo).read_text())
    assert marker["instance"] == "second" and marker["deployment"] == new.uid
    ownership.check_fork(config, new, "remove", ledger=ledger)


def test_own_live_incarnation_stamp_refuses_with_show(config, ledger, app_repo, app_revision):
    held = _supplied(ledger, app_repo, app_revision, "holder")
    ownership.write_fork(config, held, ledger=ledger)
    other = _supplied(ledger, app_repo, app_revision, "other")
    with pytest.raises(ownership.NotOwned) as refused:
        ownership.write_fork(config, other, ledger=ledger)
    assert "different incarnation" in str(refused.value)
    assert str(refused.value).endswith("; next: cobox show holder")
    assert refused.value.next_command == "cobox show holder"
    assert json.loads(ownership.marker_path(app_repo).read_text())["instance"] == "holder"


def test_missing_row_never_proves_an_ended_incarnation(config, ledger, app_repo, app_revision):
    # An isolated daemon sharing the id, or an older ledger copy, has no row for the uid.
    deployment = _supplied(ledger, app_repo, app_revision, "mine")
    ownership.marker_path(app_repo).write_text(
        json.dumps(
            {
                "daemon": config.require_daemon_id(),
                "deployment": "unknown-uid",
                "instance": "elsewhere",
                "created": False,
            }
        )
    )
    with pytest.raises(ownership.NotOwned, match="different incarnation"):
        ownership.write_fork(config, deployment, ledger=ledger)


def test_a_gone_cobox_created_fork_is_never_restamped(config, ledger, app_repo, app_revision):
    # Its removal may still be pending; only supplied checkouts are re-stamped.
    old = _supplied(ledger, app_repo, app_revision, "forked")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET fork_created=1 WHERE instance='forked'")
    old = ledger.get_deployment("forked")
    ownership.write_fork(config, old, ledger=ledger)
    ledger.set_deployment_state("forked", "gone")
    new = _supplied(ledger, app_repo, app_revision, "later")
    with pytest.raises(ownership.NotOwned):
        ownership.write_fork(config, new, ledger=ledger)


def test_another_daemons_stamp_is_never_replaced(config, ledger, app_repo, app_revision):
    deployment = _supplied(ledger, app_repo, app_revision, "mine")
    ownership.marker_path(app_repo).write_text('{"daemon":"s999","deployment":"gone-uid"}')
    with pytest.raises(ownership.NotOwned, match="owned by daemon s999"):
        ownership.write_fork(config, deployment, ledger=ledger)


def test_unit_names_and_suffix_limits(config):
    realm = replace(config, daemon_id="s123")
    instance = realm.qualify_instance("x" * 9)
    description = in_checkout(Path(__file__).parent / "fixtures/fakeapp", realm).describe(instance)
    assert len(description.namespace) <= 63
    assert all(len(name.encode()) <= 63 for name in description.databases.values())
    assert units.unit_name(config, "build", "job") == "cobox-build-job"
    assert units.supervisor_unit_name(instance, realm) == f"cobox-s123-supervisor-{instance}"
    assert len(units.unit_name(realm, "supervisor", instance, "a" * 32) + ".service") <= 255
    assert (
        len(fixtures.template_database_name("a" * 80, "corpus", "product", config=realm).encode())
        <= 63
    )
    assert fixtures.template_database_name("a", "corpus", "product", config=realm).startswith(
        "cobox_s123_fx_"
    )
    assert (
        len(_fixture_collection("fake_" + instance + "_documents__tenant", "fixture").encode())
        <= 255
    )


@pytest.mark.parametrize("kind", ["mine", "unstamped", "foreign", "old", "unreadable", "absent"])
def test_unit_stop_reads_environment(config, ledger, monkeypatch, kind):
    calls = []
    # This test isolates environment matching; anchor fencing has its own cases.
    monkeypatch.setattr(ownership, "check_anchor", lambda *args, **kwargs: None)

    def run(argv, **kwargs):
        calls.append(argv)
        if argv[2] == "stop":
            return subprocess.CompletedProcess(argv, 0, "", "")
        return subprocess.CompletedProcess(
            argv,
            1 if kind == "unreadable" else 0,
            {
                "mine": "COBOX_DAEMON_ID=box COBOX_DEPLOYMENT_UID=uid",
                "foreign": "COBOX_DAEMON_ID=s999 COBOX_DEPLOYMENT_UID=uid",
                "old": "COBOX_DAEMON_ID=box COBOX_DEPLOYMENT_UID=old",
                "absent": "LoadState=not-found",
            }.get(kind, ""),
            "offline" if kind == "unreadable" else "",
        )

    monkeypatch.setattr(units.shell, "run", run)
    recorded = []

    def before_stop():
        # The caller's stop reason lands after the ownership check, before any signal.
        assert not any(argv[2] == "stop" for argv in calls)
        recorded.append(kind)

    if kind in {"mine", "absent"}:
        units.stop(
            "cobox-demo",
            config=config,
            deployment=SimpleNamespace(uid="uid", instance="demo"),
            ledger=ledger,
            before_stop=before_stop,
        )
    else:
        with pytest.raises(ownership.NotOwned):
            units.stop(
                "cobox-demo",
                config=config,
                deployment=SimpleNamespace(uid="uid", instance="demo"),
                ledger=ledger,
                before_stop=before_stop,
            )
    assert any(argv[2] == "stop" for argv in calls) == (kind == "mine")
    assert recorded == ([kind] if kind == "mine" else [])


def test_sandbox_template_drop_refuses_box(config, ledger, monkeypatch):
    realm = replace(config, state_dir=config.state_dir / "sandbox", daemon_id="s123")
    copy_template_db(realm.database_path)
    ownership.lock_identity(realm)
    monkeypatch.setattr(fixtures, "database_existence", lambda *a, **k: {"cobox_fx_box"})
    writes = []

    def sql(query, **kwargs):
        if query.startswith("SELECT"):
            return json.dumps({"cobox": {"daemon": "box", "fixture": "box-data"}})
        writes.append(query)

    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    with pytest.raises(ownership.NotOwned, match="not owned by daemon s123"):
        fixtures.drop_template_databases(["cobox_fx_box"], config=realm, fixture_id="box-data")
    assert writes == []


def test_fixture_borrow_owner_and_borrower(config, ledger, app_revision, monkeypatch):
    from app_support import seed_fixture
    from fastapi.testclient import TestClient

    from cobox.daemon import create_app
    from cobox.fixtures.manager import FixtureError, FixtureManager, FixtureRegistry

    fixture = seed_fixture(config, ledger, app_revision)
    owner = FixtureManager(config, ledger.database, hooks=HangarFixtureHooks())
    client = TestClient(create_app(config, ledger, fixture_manager=owner, start_reconciler=False))
    borrow_config = replace(
        config,
        state_dir=config.state_dir / "sandbox",
        daemon_id="s123",
        fixture_owner_url="http://owner",
    )
    copy_template_db(borrow_config.database_path)
    borrower = FixtureRegistry(Database(borrow_config.database_path), config=borrow_config)
    monkeypatch.setattr(
        fixtures.httpx,
        "request",
        lambda method, url, **kw: client.request(
            method,
            url.removeprefix("http://owner"),
            **{k: v for k, v in kw.items() if k != "timeout"},
        ),
    )
    imported = borrower.get(fixture.id)
    assert imported.owner == "box"
    assert imported.artifacts_dir == fixture.artifacts_dir
    assert imported.template_databases == fixture.template_databases
    assert borrower.ready_for_recipe(fixture.corpus) == []
    with (
        borrower.attaching(fixture.id),
        pytest.raises(FixtureError, match="being attached by daemon s123"),
    ):
        owner.remove(fixture.id)
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT count(*) FROM fixture_borrow").fetchone()[0] == 0
    # Exceptions release the owner lease too.
    with pytest.raises(RuntimeError, match="attach failed"), borrower.attaching(fixture.id):
        raise RuntimeError("attach failed")
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT count(*) FROM fixture_borrow").fetchone()[0] == 0
    result = FixtureManager(borrow_config, borrower.database, hooks=HangarFixtureHooks()).remove(
        fixture.id
    )
    assert "local borrowed record" in result.notes
    assert Path(fixture.artifacts_dir).exists()
    assert owner.registry.get(fixture.id).state == "ready"
    # A cached row cannot attach after the owner retires it.
    borrower.get(fixture.id)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET state='retired' WHERE id=?", (fixture.id,))
    with (
        pytest.raises(FixtureError, match="daemon box.*refused:.*retired"),
        borrower.attaching(fixture.id),
    ):
        pytest.fail("no attach effects after owner refusal")


@pytest.mark.parametrize(
    ("status", "detail", "message"),
    [
        (409, "borrower id does not match the borrow", "refused: borrower id does not match"),
        (409, "fixture is removing", "refused: fixture is removing"),
        (404, "fixture missing", "gone from its owner.*choose another fixture"),
    ],
)
def test_fixture_owner_request_preserves_conflict_reason(
    config, ledger, monkeypatch, status, detail, message
):
    import httpx

    monkeypatch.setattr(
        fixtures.httpx, "request", lambda *a, **kw: httpx.Response(status, json={"detail": detail})
    )
    registry = fixtures.FixtureRegistry(ledger.database, config=config)
    with pytest.raises(fixtures.FixtureError, match=message):
        registry._owner_request(
            "http://owner",
            "DELETE",
            "/fixtures/example/borrows/id",
            fixture_id="example",
            owner="box",
        )


def test_backfill_idempotent_comments_and_nonready(config, ledger, app_revision, monkeypatch):
    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision)
    other = seed_fixture(config, ledger, app_revision, fixture_id="other", provenance="capture")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET owner=NULL")
        connection.execute("UPDATE fixture SET state='failed' WHERE id=?", (other.id,))
    names = list(fixture.template_databases.values())
    statements = []
    monkeypatch.setattr(fixtures, "database_existence", lambda ns, **kw: set(ns))

    def sql(query, **kwargs):
        statements.append(query)
        if "shobj_description" in query:
            return (
                json.dumps("   ")
                if names[0] in query or any(q.startswith("DO $cobox_stamp$") for q in statements)
                else "null"
            )
        return ""

    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    fixtures.backfill_box_stamps(config, ledger)
    fixtures.backfill_box_stamps(config, ledger)
    assert sum(query.startswith("DO $cobox_stamp$") for query in statements) == 1
    assert not any(
        name in query for name in other.template_databases.values() for query in statements
    )
    events = [event for event in ledger.list_events() if event.kind == "fixture.stamp_backfill"]
    assert len(events) == 1
    assert json.loads(events[0].message) == {"stamped": 1, "commented": 1, "missing": 0}
    assert fixtures.FixtureRegistry(ledger.database).get(other.id).owner == "box"


def test_backfill_retries_unreachable_postgres(config, ledger, app_revision, monkeypatch):
    from app_support import seed_fixture

    seed_fixture(config, ledger, app_revision)
    monkeypatch.setattr(
        fixtures,
        "database_existence",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("offline")),
    )
    fixtures.backfill_box_stamps(config, ledger)
    with ledger.database.transaction() as connection:
        assert (
            connection.execute("SELECT fixture_backfill_done FROM daemon_identity").fetchone()[0]
            == 0
        )
    assert not any(event.kind == "fixture.stamp_backfill" for event in ledger.list_events())


@pytest.mark.parametrize("kind", ["mine", "foreign", "unstamped", "unknown"])
@pytest.mark.parametrize("primitive", ["namespace", "fork", "clone", "template"])
def test_effect_checks_all_verdicts(
    config, ledger, app_repo, app_revision, monkeypatch, kind, primitive
):
    deployment = ledger.create_cobox_deployment(
        "demo",
        str(app_repo),
        "owner",
        revision=app_revision,
        unit_name="cobox-demo",
        app_contract=1,
    )
    deployment.namespace = "fake-demo"
    value = {
        "daemon": "box" if kind == "mine" else "s999",
        "deployment": deployment.uid,
        "instance": "demo",
        "fixture": "data",
    }
    stamp = (
        ownership.Stamp(value)
        if kind in {"mine", "foreign"}
        else ownership.Stamp(error="offline")
        if kind == "unknown"
        else ownership.Stamp()
    )
    monkeypatch.setattr(ownership, "read_namespace", lambda *_: stamp)
    monkeypatch.setattr(ownership, "read_fork", lambda *_, **__: stamp)
    monkeypatch.setattr(fixtures, "read_database_stamp", lambda *a, **k: stamp)
    monkeypatch.setattr(fixtures, "database_existence", lambda *a, **k: {"target"})
    writes = []
    monkeypatch.setattr(fixtures, "postgres_sql", lambda query, **kw: writes.append(query))
    if primitive == "template":
        with ledger.database.transaction() as connection:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,state,created_at,owner) "
                "VALUES ('data','c','i','ready','now','box')"
            )
    action = {
        "namespace": lambda: ownership.check_namespace(config, deployment, "scale", ledger=ledger),
        "fork": lambda: ownership.check_fork(config, deployment, "remove", ledger=ledger),
        "clone": lambda: fixtures.drop_clone_databases(
            ["target"], config=config, deployment=deployment, ledger=ledger
        ),
        "template": lambda: fixtures.drop_template_databases(
            ["target"], config=config, fixture_id="data"
        ),
    }[primitive]
    if kind == "mine":
        action()
    else:
        with pytest.raises(ownership.NotOwned):
            action()
        assert writes == []


def test_sandbox_writes_identity_owner_url_without_snapshots(config, ledger, tmp_path, monkeypatch):
    import os
    import sys
    import tomllib

    default_config = Path.home() / ".config/cobox/config.toml"
    default_config.parent.mkdir(parents=True)
    default_config.write_text(
        'repository="/checkout"\nbind="127.0.0.1:9876"\nprotected=["precious"]\n'
    )
    environment = dict(os.environ)
    environment.pop("COBOX_CONFIG", None)
    environment.pop("COBOX_URL", None)
    destination = tmp_path / "sandbox"
    result = subprocess.run(
        [sys.executable, "runbooks/sandbox.py", str(destination)],
        env=environment,
        capture_output=True,
        text=True,
        check=True,
    )
    values = tomllib.loads((destination / "config.toml").read_text())
    import re

    assert re.fullmatch(r"s[a-z0-9]{3}", values["daemon_id"])
    assert values["daemon_id"] in result.stdout
    assert values["fixture_owner_url"] == "http://127.0.0.1:9876"
    assert "protected" not in values
    assert not (destination / "state/cobox.db").exists()


def test_sandbox_env_and_wrapper_resolve_strictly_to_sandbox(config, ledger, tmp_path):
    import os
    import shlex
    import sys
    import tomllib

    default_config = Path.home() / ".config/cobox/config.toml"
    default_config.parent.mkdir(parents=True)
    default_config.write_text('repository="/checkout"\nbind="127.0.0.1:8770"\n')

    environment = dict(os.environ)
    environment.pop("COBOX_CONFIG", None)
    environment.pop("COBOX_URL", None)

    destination = tmp_path / "sandbox-env"
    subprocess.run(
        [sys.executable, "runbooks/sandbox.py", str(destination)],
        env=environment,
        capture_output=True,
        text=True,
        check=True,
    )

    sandbox_config = destination / "config.toml"
    values = tomllib.loads(sandbox_config.read_text())
    expected_url = f"http://{values['bind']}"
    assert expected_url != "http://127.0.0.1:8770"

    wrapper = destination / "bin/cobox"
    assert wrapper.is_file() and os.access(wrapper, os.X_OK)
    assert [entry.name for entry in (destination / "bin").iterdir()] == ["cobox"]
    env_text = (destination / "env.sh").read_text()
    assert "COBOX_SANDBOX=" in env_text
    assert "COBOX_CONFIG=" in env_text
    assert "COBOX_URL=" in env_text
    exports = [
        line.removeprefix("export ").split("=", 1)[0]
        for line in env_text.splitlines()
        if line.startswith("export ")
    ]
    assert exports and all(name == "PATH" or name.startswith("COBOX_") for name in exports)

    # Sourcing env.sh must resolve both config_path() and CLI client base_url strictly to sandbox.
    probe = (
        "import json, os; "
        "from cobox import cli; "
        "from cobox.core.config import config_path; "
        "client_cm = cli._client(read_only=True); "
        "client = client_cm.__enter__(); "
        "url = str(client.base_url); "
        "client_cm.__exit__(None, None, None); "
        "print(json.dumps({'config': str(config_path()), 'url': url, "
        "'sandbox': os.environ.get('COBOX_SANDBOX')}))"
    )
    sourced = subprocess.run(
        [
            "bash",
            "-lc",
            f"source {shlex.quote(str(destination / 'env.sh'))} && "
            f"{shlex.quote(sys.executable)} -c {shlex.quote(probe)}",
        ],
        env=environment,
        capture_output=True,
        text=True,
        check=True,
    )
    resolved = json.loads(sourced.stdout)
    assert resolved == {
        "config": str(sandbox_config.resolve()),
        "url": expected_url,
        "sandbox": str(destination.resolve()),
    }
    assert resolved["config"] != str(default_config.resolve())
    assert resolved["url"] != "http://127.0.0.1:8770"

    # Running bin/cobox directly must override caller COBOX_CONFIG/COBOX_URL to the sandbox.
    polluted = dict(environment)
    polluted["COBOX_CONFIG"] = str(default_config)
    polluted["COBOX_URL"] = "http://127.0.0.1:8770"
    doctor_res = subprocess.run(
        [str(wrapper), "doctor", "--json"],
        env=polluted,
        capture_output=True,
        text=True,
    )
    doctor_payload = json.loads(doctor_res.stdout)
    checks_by_name = {item["name"]: item for item in doctor_payload["checks"]}
    assert str(sandbox_config.resolve()) in checks_by_name["config"]["summary"]
    assert str(default_config.resolve()) not in checks_by_name["config"]["summary"]
    assert expected_url in checks_by_name["daemon"]["summary"]
    assert "127.0.0.1:8770" not in checks_by_name["daemon"]["summary"]

    # Guard refuses creating a sandbox when COBOX_CONFIG or COBOX_URL is already set.
    guarded = subprocess.run(
        [sys.executable, "runbooks/sandbox.py", str(tmp_path / "blocked")],
        env=polluted,
        capture_output=True,
        text=True,
    )
    assert guarded.returncode != 0
    assert "COBOX_CONFIG" in guarded.stderr and "COBOX_URL" in guarded.stderr


@pytest.mark.parametrize("config_text", [None, '# admission-only\nbind = "127.0.0.1:9876"\n'])
def test_sandbox_admission_only_omits_repository_and_loads_cleanly(tmp_path, config_text):
    import os
    import re
    import sys
    import tomllib

    from cobox.core.config import load_config

    if config_text is not None:
        default_config = Path.home() / ".config/cobox/config.toml"
        default_config.parent.mkdir(parents=True, exist_ok=True)
        default_config.write_text(config_text)

    environment = dict(os.environ)
    environment.pop("COBOX_CONFIG", None)
    environment.pop("COBOX_URL", None)

    destination = tmp_path / "sandbox-admission-only"
    subprocess.run(
        [sys.executable, "runbooks/sandbox.py", str(destination)],
        env=environment,
        capture_output=True,
        text=True,
        check=True,
    )

    sandbox_config = destination / "config.toml"
    text = sandbox_config.read_text()
    assert "None" not in text
    assert "None" not in (destination / "infra.sh").read_text()

    values = tomllib.loads(text)
    assert "repository" not in values
    assert "infra" not in values

    loaded = load_config(sandbox_config, create=False)
    assert loaded.repository is None
    assert loaded.apps == {}
    assert not loaded.has_apps
    assert loaded.pressure_relief is False
    assert loaded.auto_update is False
    assert re.fullmatch(r"s[a-z0-9]{3}", loaded.require_daemon_id())


def test_sandbox_apps_without_stores_loads_cleanly(tmp_path):
    import os
    import sys

    from cobox.core.config import load_config

    default_config = Path.home() / ".config/cobox/config.toml"
    default_config.parent.mkdir(parents=True, exist_ok=True)
    default_config.write_text('[apps.demo]\nrepository = "/checkout"\n')

    environment = dict(os.environ)
    environment.pop("COBOX_CONFIG", None)
    environment.pop("COBOX_URL", None)

    destination = tmp_path / "sandbox-apps-no-stores"
    subprocess.run(
        [sys.executable, "runbooks/sandbox.py", str(destination)],
        env=environment,
        capture_output=True,
        text=True,
        check=True,
    )

    sandbox_config = destination / "config.toml"
    loaded = load_config(sandbox_config, create=False)
    assert list(loaded.apps) == ["demo"]
    assert loaded.apps["demo"].repository == Path("/checkout")
    assert loaded.stores == {}
    assert loaded.repository is None


def test_discovery_skips_foreign_namespace(config, ledger, app_repo, monkeypatch):
    from cobox.hangar.discovery import Discovery

    discovery = Discovery(config)
    monkeypatch.setattr(
        discovery,
        "discover_deployments",
        lambda: [{"instance": "foreign", "checkout": str(app_repo), "pid": 123}],
    )
    monkeypatch.setattr(
        ownership,
        "read_namespace",
        lambda *_: ownership.Stamp({"daemon": "s999", "deployment": "other"}),
    )
    discovery.reconcile(ledger)
    assert ledger.list_deployments() == []
    assert not any(event.subject == "foreign" for event in ledger.list_events())


@pytest.mark.parametrize("kind", ["mine", "foreign", "unstamped", "unknown"])
@pytest.mark.parametrize("primitive", ["alias", "collection", "placement"])
def test_qdrant_effect_checks(config, ledger, managed, kind, primitive):
    import httpx

    from cobox.fixtures import qdrant as qf
    from cobox.hangar import qdrant_memory as qm

    deployment = managed()
    effects = []

    def respond(request):
        if request.method == "GET":
            if kind == "unknown":
                return httpx.Response(503)
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "result": {
                        "metadata": {}
                        if kind == "unstamped"
                        else {
                            "cobox": {
                                "daemon": "box" if kind == "mine" else "s999",
                                "deployment": deployment.uid,
                            }
                        },
                        "config": {"hnsw_config": {"on_disk": False}},
                        "status": "green",
                        "optimizer_status": "ok",
                    },
                },
            )
        effects.append(request.method)
        return httpx.Response(200, json={"status": "ok", "result": True})

    with httpx.Client(base_url="http://fake", transport=httpx.MockTransport(respond)) as client:
        context = dict(config=config, deployment=deployment, ledger=ledger)
        action = {
            "alias": lambda: qf._set_alias(client, "alias", "collection__fx_hash", None, **context),
            "collection": lambda: qf._delete_collection(client, "collection__fx_hash", **context),
            "placement": lambda: qm.apply_placement(
                client,
                ["collection__fx_hash"],
                None,
                timeout=1,
                poll_interval=0,
                monotonic=lambda: 0,
                sleep=lambda _: None,
                **context,
            ),
        }[primitive]
        if kind == "mine":
            action()
            assert effects
        else:
            with pytest.raises(ownership.NotOwned):
                action()
            assert effects == []


def test_nonbox_deploy_returns_qualified_name_and_resolves_short_name(
    config, app_repo, app_revision, monkeypatch
):
    from fastapi.testclient import TestClient

    from cobox.daemon import create_app
    from cobox.hangar.provision import Provisioner

    realm = replace(
        config, state_dir=config.state_dir / "realm", daemon_id="s123", repository=app_repo
    )
    copy_template_db(realm.database_path)
    ledger = Ledger(Database(realm.database_path), config=realm)
    monkeypatch.setattr(Provisioner, "_fork_checkout", lambda *args: app_repo)
    monkeypatch.setattr(Provisioner, "_prepare_checkout", lambda *args: None)
    monkeypatch.setattr(Provisioner, "_copy_secrets", lambda *args: None)
    monkeypatch.setattr("cobox.api.launch", lambda *args: None)
    with TestClient(create_app(realm, ledger, start_reconciler=False)) as client:
        response = client.post(
            "/api/deployments",
            json={"instance": "demo", "rev": app_revision, "source": str(app_repo), "fork": True},
        )
        assert response.status_code == 201, response.text
        deployment = response.json()["deployment"]
        assert deployment["instance"] == "s123-demo"
        assert len(deployment["uid"]) == 32
        assert deployment["deploy_unit_name"].startswith("cobox-s123-deploy-s123-demo-")
        assert client.get("/api/deployments/demo").json()["instance"] == "s123-demo"
        assert client.get("/api/version").json()["daemon_id"] == "s123"


def test_nonbox_fixture_build_names_fit_realm(config, app_repo, app_revision):
    from app_support import submit_running

    realm = replace(
        config, state_dir=config.state_dir / "realm", daemon_id="s123", repository=app_repo
    )
    copy_template_db(realm.database_path)
    manager = fixtures.FixtureManager(
        realm,
        Database(realm.database_path),
        job_submitter=submit_running,
        hooks=HangarFixtureHooks(),
    )
    result = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
    )
    assert result["fixture"]["owner"] == "s123"
    assert result["fixture"]["id"].startswith("s123-")
    assert result["fixture"]["built_from_instance"].startswith("s123-fx")
    assert len(result["fixture"]["built_from_instance"]) == 14


@pytest.mark.parametrize(
    "command",
    [
        "stop",
        "retry",
        "retarget apply",
        "fixture prepare",
        "fixture verify",
        "fixture attach-state",
    ],
)
@pytest.mark.parametrize("anchor", ["fork", "namespace"])
@pytest.mark.parametrize("kind", ["unstamped", "foreign", "unknown"])
def test_adapter_mutations_require_both_anchors(
    config, ledger, managed, monkeypatch, command, anchor, kind
):
    deployment = managed()
    mine = ownership.Stamp(
        {"daemon": "box", "deployment": deployment.uid, "instance": deployment.instance}
    )
    bad = (
        ownership.Stamp()
        if kind == "unstamped"
        else ownership.Stamp(error="offline")
        if kind == "unknown"
        else ownership.Stamp({"daemon": "s999", "deployment": deployment.uid})
    )
    monkeypatch.setattr(ownership, "read_fork", lambda *_, **__: bad if anchor == "fork" else mine)
    monkeypatch.setattr(
        ownership, "read_namespace", lambda *_: bad if anchor == "namespace" else mine
    )
    monkeypatch.setattr(
        "cobox.hangar.app.adapter.subprocess.Popen",
        lambda *a, **kw: pytest.fail("adapter mutation ran"),
    )
    with pytest.raises(ownership.NotOwned):
        in_checkout(deployment.checkout_path, config).call(
            command.split(), ["--instance", deployment.instance], 1
        )
    assert ledger.list_events(1)[0].kind == "ownership.refused"


def test_remove_missing_local_fixture_fetches_then_removes_only_local_evidence(
    config, ledger, app_revision, monkeypatch
):
    from app_support import seed_fixture
    from fastapi.testclient import TestClient

    from cobox.daemon import create_app

    fixture = seed_fixture(config, ledger, app_revision)
    owner = TestClient(create_app(config, ledger, start_reconciler=False))
    realm = replace(
        config,
        state_dir=config.state_dir / "borrower",
        daemon_id="s123",
        fixture_owner_url="http://owner",
    )
    copy_template_db(realm.database_path)
    manager = fixtures.FixtureManager(
        realm, Database(realm.database_path), hooks=HangarFixtureHooks()
    )
    monkeypatch.setattr(
        fixtures.httpx,
        "request",
        lambda method, url, **kw: owner.request(
            method,
            url.removeprefix("http://owner"),
            **{key: value for key, value in kw.items() if key != "timeout"},
        ),
    )
    result = manager.remove(fixture.id)
    assert result.owner == "box" and result.owner_url == "http://owner"
    assert "local borrowed record" in result.notes
    assert manager.registry.list() == []
    assert Path(fixture.artifacts_dir).exists()


def test_installed_realm_units_keep_their_config(config, monkeypatch):
    from cobox.core.install import UNITS, unit_text
    from cobox.core.units import installed_unit_name

    realm = replace(config, state_dir=config.state_dir / "realm", daemon_id="s123")
    for name in UNITS:
        assert installed_unit_name(realm, name).startswith("cobox-s123")
        text = unit_text(name=name, config=realm)
        if name.endswith(".service"):
            assert "Environment=COBOX_DAEMON_ID=s123" in text
            assert 'Environment="COBOX_CONFIG=' in text
            assert "COBOX_CONFIG=@CONFIG@" not in text


def test_box_fixture_owners_are_assigned_before_serving(config, ledger, app_revision, monkeypatch):
    from app_support import seed_fixture
    from fastapi.testclient import TestClient

    from cobox.daemon import create_app

    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET owner=NULL")
    monkeypatch.setattr(fixtures, "backfill_box_stamps", lambda *args: None)
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        assert client.get(f"/api/fixtures/{fixture.id}").json()["owner"] == "box"


def test_nonbox_lookup_of_a_name_too_long_to_qualify_resolves_to_itself(config):
    realm = replace(config, state_dir=config.state_dir / "realm", daemon_id="s123")
    copy_template_db(realm.database_path)
    ledger = Ledger(Database(realm.database_path), config=realm)
    # Discovery looks up another realm's stacks by their own names; a name that cannot
    # carry this daemon's prefix must not abort the reconcile round.
    assert ledger.resolve_instance("people-slice") == "people-slice"
    assert ledger.resolve_instance("demo") == "s123-demo"
    with pytest.raises(ValueError):
        realm.qualify_instance("people-slice")


def test_borrowing_from_a_cobox_without_fixture_owners_refuses_with_next_step(config, monkeypatch):
    realm = replace(
        config,
        state_dir=config.state_dir / "borrower",
        daemon_id="s123",
        fixture_owner_url="http://owner",
    )
    copy_template_db(realm.database_path)
    manager = fixtures.FixtureManager(
        realm, Database(realm.database_path), hooks=HangarFixtureHooks()
    )

    class Answer:
        status_code = 200

        def raise_for_status(self):
            return None

        def json(self):
            return {"id": "fx", "state": "ready"}

    monkeypatch.setattr(fixtures.httpx, "request", lambda *a, **kw: Answer())
    with pytest.raises(fixtures.FixtureError, match="cobox update"):
        manager.registry.fetch_owned("fx")
    assert manager.registry.list() == []


@pytest.mark.parametrize("owner", ["box", "s999", None])
@pytest.mark.parametrize("timeout", [False, True])
def test_terminating_namespace_waits_only_for_own_daemon(
    config, ledger, monkeypatch, owner, timeout
):
    calls = []
    stamps = [
        ownership.Stamp({"daemon": owner, "deployment": "old"}, terminating=True),
        ownership.Stamp({"daemon": owner, "deployment": "old"}, terminating=True)
        if timeout
        else ownership.Stamp(missing=True),
    ]
    monkeypatch.setattr(ownership, "read_namespace", lambda ns: stamps.pop(0))
    clock = iter([0, 61] if timeout else [0, 1])
    monkeypatch.setattr(ownership.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(ownership.time, "sleep", lambda _: None)

    def run(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1 if len(calls) == 1 else 0, "", "AlreadyExists")

    monkeypatch.setattr(ownership.shell, "run", run)
    row = SimpleNamespace(instance="demo", uid="new")
    if owner == "box" and not timeout:
        ownership.create_namespace(config, row, "fake-demo", ledger=ledger)
        assert len(calls) == 2
    else:
        with pytest.raises(
            ownership.NotOwned,
            match="retry once namespace fake-demo is gone" if owner == "box" else "already exists",
        ):
            ownership.create_namespace(config, row, "fake-demo", ledger=ledger)
        assert len(calls) == 1


@pytest.mark.parametrize("operation", ["pause", "destroy"])
@pytest.mark.parametrize("resource", ["namespace", "fork", "unit"])
def test_lifecycle_refusal_has_no_effect_and_keeps_state(
    config, ledger, managed, monkeypatch, operation, resource
):
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.pause import pause_deployment
    from cobox.hangar.provision import Provisioner

    row = managed()
    original_run = ownership.shell.run
    effects = []

    def run(argv, **kwargs):
        if resource == "unit" and argv[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(
                argv, 0, "COBOX_DAEMON_ID=s999 COBOX_DEPLOYMENT_UID=old", ""
            )
        if argv[:3] == ["systemctl", "--user", "stop"] or "scale" in argv or "delete" in argv:
            effects.append(argv)
        return original_run(argv, **kwargs)

    monkeypatch.setattr(ownership.shell, "run", run)
    if resource == "namespace":
        monkeypatch.setattr(
            ownership,
            "read_namespace",
            lambda _: ownership.Stamp({"daemon": "s999", "deployment": "old"}),
        )
    if resource == "fork":
        monkeypatch.setattr(
            ownership,
            "read_fork",
            lambda *_, **__: ownership.Stamp({"daemon": "s999", "deployment": "old"}),
        )
    before = ledger.get_deployment(row.instance).as_dict()
    with pytest.raises(ownership.NotOwned):
        if operation == "pause":
            pause_deployment(config, ledger, row.instance)
        else:
            Provisioner(config, ledger, Discovery(config)).destroy(row.instance)
    assert ledger.get_deployment(row.instance).as_dict() == before
    assert not ledger.pause_record(row.instance)
    assert effects == []


def test_borrow_release_requires_matching_caller(config, ledger, app_revision):
    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision)
    registry = fixtures.FixtureRegistry(ledger.database, config=config)
    borrow = registry.borrow(fixture.id, "s123")
    for caller in (None, "box", "s999"):
        with pytest.raises(fixtures.FixtureError, match="borrower id does not match"):
            registry.release_borrow(fixture.id, borrow["id"], caller)
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT count(*) FROM fixture_borrow").fetchone()[0] == 1
    registry.release_borrow(fixture.id, borrow["id"], "s123")
    registry.release_borrow(fixture.id, borrow["id"], "s123")
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT count(*) FROM fixture_borrow").fetchone()[0] == 0


@pytest.mark.parametrize("attach_fails", [False, True])
def test_unreachable_owner_release_logs_without_masking_attach(
    config, ledger, app_revision, monkeypatch, caplog, attach_fails
):
    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET owner='s999',owner_url='http://owner' WHERE id=?", (fixture.id,)
        )
    registry = fixtures.FixtureRegistry(ledger.database, config=config)
    fixture = registry.get(fixture.id)

    def request(url, method, path, **kwargs):
        if method == "DELETE":
            assert kwargs["params"] == {"borrower": "box"}
            raise fixtures.FixtureError("owner unreachable")
        return {"id": "borrow-id", "fixture": fixture.as_dict(), "receipts": []}

    monkeypatch.setattr(registry, "_owner_request", request)
    if attach_fails:
        with (
            pytest.raises(RuntimeError, match="original attach failure"),
            registry.attaching(fixture.id),
        ):
            raise RuntimeError("original attach failure")
    else:
        with registry.attaching(fixture.id):
            pass
    assert "owner unreachable" in caplog.text
    assert any(
        event.kind == "fixture.borrow_release_failed" and "will expire" in event.message
        for event in ledger.list_events()
    )


def test_box_start_backfills_fixtures_that_become_ready_later(
    config, ledger, app_revision, monkeypatch
):
    from app_support import seed_fixture

    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET state='building', owner=NULL WHERE id=?", (fixture.id,)
        )
    comments = {}
    monkeypatch.setattr(fixtures, "database_existence", lambda names, **kwargs: set(names))

    def sql(query, **kwargs):
        if "shobj_description" in query:
            name = next(name for name in fixture.template_databases.values() if name in query)
            return json.dumps(comments.get(name))
        if query.startswith("DO $cobox_stamp$"):
            name = next(name for name in fixture.template_databases.values() if name in query)
            comments[name] = "stamped"
        return ""

    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    fixtures.backfill_box_stamps(config, ledger)
    assert not comments
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET state='ready', owner=NULL WHERE id=?", (fixture.id,))
    fixtures.backfill_box_stamps(config, ledger)
    assert set(comments) == set(fixture.template_databases.values())
    assert fixtures.FixtureRegistry(ledger.database).get(fixture.id).owner == "box"
    fixtures.backfill_box_stamps(config, ledger)


def test_sandbox_cannot_adopt_box_name(config, ledger, managed, monkeypatch):
    from cobox.hangar.adopt import adopt

    row = managed()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE daemon_identity SET daemon_id='s123'")
    realm = replace(config, daemon_id="s123")
    monkeypatch.setattr(ownership, "read_namespace", lambda _: pytest.fail("probed another realm"))
    with pytest.raises(ownership.NotOwned, match="only the box or the realm owner adopts it"):
        adopt(realm, ledger, row.instance)


@pytest.mark.parametrize("record", ["deployment", "deploy", "job", "unrecorded"])
@pytest.mark.parametrize("anchor", ["mine", "foreign"])
def test_legacy_units_require_own_record_and_deployment_anchor(
    config, ledger, managed, monkeypatch, record, anchor
):
    row = managed()
    unit = row.unit_name if record == "deployment" else "legacy-unit"
    with ledger.database.transaction() as connection:
        if record == "deploy":
            connection.execute(
                "UPDATE deployment SET deploy_unit_name=? WHERE instance=?", (unit, row.instance)
            )
    if record == "job":
        from app_support import submit_running

        job = submit_running(
            ledger,
            config,
            job_class="eval",
            owner="owner",
            argv=["fake"],
            unit_name=unit,
            deployment_instance=row.instance,
        )
    original = ownership.shell.run
    calls = []

    def run(argv, **kwargs):
        if argv[:3] == ["systemctl", "--user", "show"]:
            output = "" if "Environment" in argv else "loaded"
            if "ExecStart" in argv:
                output = (
                    f"ExecStart={{ argv[]=/bin/sh {Path(job.log_path).with_suffix('.exit')} ; }}"
                )
            return subprocess.CompletedProcess(argv, 0, output, "")
        if argv[:3] == ["systemctl", "--user", "stop"]:
            calls.append(unit)
            return subprocess.CompletedProcess(argv, 0, "", "")
        return original(argv, **kwargs)

    monkeypatch.setattr(ownership.shell, "run", run)
    if anchor == "foreign":
        monkeypatch.setattr(
            ownership, "read_namespace", lambda _: ownership.Stamp({"daemon": "s999"})
        )
    allowed = False
    if allowed:
        units.stop(unit, config=config, deployment=row, ledger=ledger)
    else:
        with pytest.raises(ownership.NotOwned):
            units.stop(unit, config=config, deployment=row, ledger=ledger)
    assert calls == ([unit] if allowed else [])


@pytest.mark.parametrize("provenance", ["build", "capture"])
def test_claim_records_owner_even_if_caller_fails_after_commit(
    config, ledger, app_revision, monkeypatch, provenance
):
    from cobox.fixtures.identity import IngestionIdentity

    registry = fixtures.FixtureRegistry(ledger.database, config=config)

    def failed_read(*args):
        raise RuntimeError("caller lost after claim")

    monkeypatch.setattr(registry, "get", failed_read)
    with pytest.raises(RuntimeError, match="caller lost"):
        registry.claim(
            "tiny",
            IngestionIdentity(app_revision, "test:owner", "tree"),
            config.state_dir / "artifacts",
            "build",
            provenance,
            "owner-proof",
        )
    with ledger.database.transaction() as connection:
        assert (
            connection.execute("SELECT owner FROM fixture WHERE id='owner-proof'").fetchone()[0]
            == "box"
        )


@pytest.mark.parametrize("foreign_ledger", [False, True])
def test_legacy_unit_requires_ledger_identity_and_stamped_incarnation(
    config, ledger, monkeypatch, foreign_ledger
):
    other_config = replace(config, state_dir=config.state_dir / "other", daemon_id="s123")
    copy_template_db(other_config.database_path)
    other = Ledger(Database(other_config.database_path), config=other_config)
    other.create_job(
        "legacy",
        "eval",
        "owner",
        ["fake"],
        cwd=None,
        env_keys=[],
        unit_name="legacy-unit",
        log_path="/tmp/legacy.log",
        deployment_instance=None,
        detach=False,
    )

    def run(argv, **kwargs):
        assert argv[2] == "show"
        value = (
            "loaded"
            if "LoadState" in argv
            else ""
            if foreign_ledger
            else "COBOX_DAEMON_ID=box COBOX_DEPLOYMENT_UID=unanchored"
        )
        return subprocess.CompletedProcess(argv, 0, value, "")

    monkeypatch.setattr(units.shell, "run", run)
    with pytest.raises(ValueError if foreign_ledger else ownership.NotOwned):
        units.stop("legacy-unit", config=config, ledger=other if foreign_ledger else ledger)


@pytest.mark.parametrize(
    "proof,allowed",
    [
        ("command", False),
        ("output", False),
        ("output_file", False),
        ("no_path", False),
        ("sibling", False),
        ("parent", False),
        ("symlink", False),
        ("different_job", False),
        ("nested_daemon", False),
        ("outside_recorded", False),
        ("no_recorded_path", False),
        ("relative_recorded_path", False),
        ("unreadable", False),
    ],
)
def test_unstamped_job_requires_unit_side_state_path(
    config, ledger, monkeypatch, tmp_path, proof, allowed
):
    from app_support import submit_running

    unit = "same-recorded-name"
    job = submit_running(
        ledger, config, job_class="eval", owner="owner", argv=["fake"], unit_name=unit
    )
    log = Path(job.log_path)
    if proof in {"outside_recorded", "no_recorded_path", "relative_recorded_path"}:
        recorded = {
            "outside_recorded": str(tmp_path / "other/job.log"),
            "no_recorded_path": None,
            "relative_recorded_path": "job.log",
        }[proof]
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE job SET log_path=? WHERE id=?", (recorded, job.id))
    root = config.state_dir
    root.mkdir(parents=True, exist_ok=True)
    (root / "outside").symlink_to(tmp_path)
    properties = {
        "command": (
            f"ExecStart={{ path=/bin/sh ; argv[]=/bin/sh cobox-job {log.with_suffix('.exit')} ; }}"
        ),
        "output": f"StandardOutput=append:{log}",
        "output_file": f"StandardErrorFile={log}",
        "no_path": "ExecStart={ path=/bin/sleep ; argv[]=/bin/sleep 60 ; }",
        "sibling": f"ExecStart={{ argv[]=/bin/sh {root}-other/jobs/job.exit ; }}",
        "parent": f"StandardOutput=append:{root}/../other/job.log",
        "symlink": f"StandardOutput=append:{root}/outside/job.log",
        "different_job": f"StandardOutput=append:{root}/another-job.log",
        "nested_daemon": f"StandardOutput=append:{root}/isolated/jobs/job.log",
        "outside_recorded": f"StandardOutput=append:{tmp_path}/other/job.log",
        "no_recorded_path": f"StandardOutput=append:{log}",
        "relative_recorded_path": f"StandardOutput=append:{log}",
        "unreadable": "",
    }
    stopped = []

    def run(argv, **kwargs):
        if argv[2] == "stop":
            stopped.append(argv[-1])
            return subprocess.CompletedProcess(argv, 0, "", "")
        if "Environment" in argv:
            return subprocess.CompletedProcess(argv, 0, "", "")
        if "LoadState" in argv:
            return subprocess.CompletedProcess(argv, 0, "loaded", "")
        assert "ExecStart" in argv
        return subprocess.CompletedProcess(
            argv,
            1 if proof == "unreadable" else 0,
            properties[proof],
            "offline" if proof == "unreadable" else "",
        )

    monkeypatch.setattr(ownership.shell, "run", run)
    if allowed:
        units.stop(unit, config=config, ledger=ledger)
    else:
        with pytest.raises(ownership.NotOwned, match="next:"):
            units.stop(unit, config=config, ledger=ledger)
        assert any(e.kind == "ownership.refused" for e in ledger.list_events())
    assert stopped == ([unit] if allowed else [])


@pytest.mark.parametrize("gc", [False, True])
def test_refusal_audit_records_recurrence_after_success(ledger, gc):
    from contextlib import nullcontext

    expected = {"daemon": "box", "deployment": "uid"}

    def check(stamp):
        ownership.check(stamp, expected, "drop", "database target", instance="demo", ledger=ledger)

    with ownership.deduplicate_refusals() if gc else nullcontext():
        for _ in range(2):
            with pytest.raises(ownership.NotOwned):
                check(ownership.Stamp())
        check(ownership.Stamp(expected))
        with pytest.raises(ownership.NotOwned):
            check(ownership.Stamp())
    assert sum(e.kind == "ownership.refused" for e in ledger.list_events()) == (2 if gc else 3)
    # Leaving GC restores auditing for each human request, including the same refusal.
    with pytest.raises(ownership.NotOwned):
        check(ownership.Stamp())
    assert sum(e.kind == "ownership.refused" for e in ledger.list_events()) == (3 if gc else 4)


@pytest.mark.parametrize("gc", [False, True])
@pytest.mark.parametrize("success", ["stamp", "missing"])
def test_job_unit_refusal_recurs_after_success(config, ledger, monkeypatch, gc, success):
    from contextlib import nullcontext

    from app_support import submit_running

    unit = "recorded-job"
    job = submit_running(
        ledger, config, job_class="eval", owner="owner", argv=["fake"], unit_name=unit
    )
    state = "refusal"

    def run(argv, **kwargs):
        if state == "missing":
            return subprocess.CompletedProcess(argv, 0, "LoadState=not-found", "")
        if "Environment" in argv:
            value = "COBOX_DAEMON_ID=box" if state == "stamp" else ""
        elif "LoadState" in argv:
            value = "loaded"
        else:
            value = f"StandardOutput=append:{job.log_path}" if state == "proof" else ""
        return subprocess.CompletedProcess(argv, 0, value, "")

    monkeypatch.setattr(units.shell, "run", run)
    with ownership.deduplicate_refusals() if gc else nullcontext():
        for _ in range(2):
            with pytest.raises(ownership.NotOwned):
                units.check_stop(unit, config=config, ledger=ledger)
        state = success
        assert units.check_stop(unit, config=config, ledger=ledger) == (success != "missing")
        state = "refusal"
        with pytest.raises(ownership.NotOwned):
            units.check_stop(unit, config=config, ledger=ledger)
    assert sum(e.kind == "ownership.refused" for e in ledger.list_events()) == (2 if gc else 3)


@pytest.mark.parametrize("resource", ["database", "collection"])
def test_absent_data_resource_passes_for_legacy_row_without_uid(
    ledger, config, monkeypatch, resource
):
    import httpx

    from cobox.fixtures import manager as fixtures
    from cobox.fixtures import qdrant as qdrant_fixtures

    row = ledger.register_deployment("legacy-absent", "/checkout", "owner")
    assert row.uid is None
    if resource == "database":
        monkeypatch.setattr(
            fixtures, "read_database_stamp", lambda *a, **k: ownership.Stamp(missing=True)
        )
        fixtures.check_database("absent", config=config, deployment=row, ledger=ledger)
    else:
        with httpx.Client(
            base_url="http://fake",
            transport=httpx.MockTransport(lambda request: httpx.Response(404)),
        ) as client:
            qdrant_fixtures.check_collection(
                client, "absent", "delete", config=config, deployment=row, ledger=ledger
            )
