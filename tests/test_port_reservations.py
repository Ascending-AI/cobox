"""ADR 0019: complete sets, durable lifetime, fencing and unavailable authorities."""

import json
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from app_support import create_managed_deployment

from cobox.core import port_reservations as ports
from cobox.core import shared_transport
from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.core.ports import rerun_listener_ports


def parameters(daemon="one", uid="incarnation", instance="one-app", **declared):
    return dict(daemon_id=daemon, deployment_uid=uid, instance=instance, ports=declared)


def decide(ledger, payload, **kwargs):
    return ports.decide(
        ledger.database,
        ports.reservation_id(payload["daemon_id"], payload["deployment_uid"]),
        payload,
        **kwargs,
    )


def test_atomic_complete_set_race_and_no_displacement(ledger):
    contenders = [
        parameters(web=45501, admin=45502),
        parameters("two", "second", "two-app", web=45501, admin=45502),
    ]

    def reserve(payload):
        try:
            return decide(ledger, payload)
        except ValueError as error:
            return str(error)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(reserve, contenders))
    assert len([value for value in results if isinstance(value, dict)]) == 1
    refusal = next(value for value in results if isinstance(value, str))
    assert "held by deployment" in refusal and "incarnation" in refusal
    assert "next: cobox show" in refusal and "destroy" not in refusal
    with ledger.database.transaction() as connection:
        rows = connection.execute("SELECT * FROM reserved_port").fetchall()
    assert len(rows) == 2 and len({row["reservation_id"] for row in rows}) == 1


def test_extension_all_or_none_and_changed_operation_refuses(ledger):
    first = parameters(web=45503)
    identity = decide(ledger, first)["id"]
    decide(ledger, parameters("two", "second", "two-app", taken=45504))
    expanded = first | {"ports": {"web": 45503, "new": 45505, "collision": 45504}}
    with pytest.raises(ValueError, match="two-app"):
        decide(ledger, expanded)
    assert ports.inspect(ledger.database, identity)["ports"] == first["ports"]
    expanded["ports"].pop("collision")
    assert decide(ledger, expanded)["ports"] == expanded["ports"]
    assert decide(ledger, first)["ports"] == expanded["ports"]
    with pytest.raises(ValueError, match="parameters differ"):
        decide(ledger, expanded, operation=ports.claim_id(first))
    with pytest.raises(ValueError, match="changed recorded ports"):
        decide(ledger, first | {"ports": {"web": 45506}})


@pytest.mark.parametrize("cancel_first", [True, False])
def test_cancel_tombstones_late_creation_and_never_releases_other_owner(ledger, cancel_first):
    first = parameters(web=45507)
    if not cancel_first:
        decide(ledger, first)
    ended = decide(ledger, first, cancel=True)
    assert ended["state"] == "released"
    assert decide(ledger, first)["state"] == "released"
    second = parameters("two", "second", "two-app", web=45507)
    live = decide(ledger, second)
    decide(ledger, first, cancel=True)
    assert ports.inspect(ledger.database, live["id"])["ports"] == second["ports"]


def test_takeover_moves_and_fences_returning_daemon(ledger):
    first = parameters(web=45508, admin=45509)
    original = decide(ledger, first)
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        ports.move(connection, "one", "box", "incarnation", "one-app", first["ports"])
    moved = decide(ledger, first)
    assert moved["state"] == "moved" and moved["holder"]["daemon_id"] == "box"
    assert moved["holder"]["ports"] == first["ports"]
    decide(ledger, first, cancel=True)
    assert ports.inspect(ledger.database, moved["moved_to"])["state"] == "reserved"
    decide(ledger, first | {"daemon_id": "box"}, cancel=True)
    assert ports.inspect(ledger.database, original["id"])["holder"]["state"] == "released"


@pytest.mark.parametrize("end", ["gone", "delete", "new_uid"])
def test_lifetime_intent_is_atomic_with_deployment_end(config, ledger, end):
    create_managed_deployment(
        ledger, "sample", str(config.state_dir), "owner", revision="rev", unit_name="fake-sample"
    )
    row = ledger.get_deployment("sample")
    identity = ports.reservation_id(config.require_daemon_id(), row.uid)
    with ledger.database.transaction() as connection:
        if end == "delete":
            connection.execute("DELETE FROM deployment WHERE instance='sample'")
        elif end == "new_uid":
            connection.execute("UPDATE deployment SET uid='replacement' WHERE instance='sample'")
        else:
            connection.execute("UPDATE deployment SET state='gone' WHERE instance='sample'")
        request = connection.execute(
            "SELECT * FROM port_request WHERE id=?", (identity,)
        ).fetchone()
        assert request["release_requested"] == 1
    ports.reconcile(ledger, config)
    assert ports.inspect(ledger.database, identity)["state"] == "released"


def test_pause_failure_and_restart_keep_reservation(config, ledger):
    create_managed_deployment(
        ledger, "sample", str(config.state_dir), "owner", revision="rev", unit_name="fake-sample"
    )
    row = ledger.get_deployment("sample")
    first = ports.require(ledger, config, "sample")
    ledger.set_deployment_state("sample", "degraded")
    ports.reconcile(ledger, config)
    restarted = Ledger(Database(ledger.database.path), config=config)
    assert ports.require(restarted, config, "sample", verify=True) == first
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET state='paused' WHERE instance='sample'")
    assert ports.require(ledger, config, "sample", verify=True)["deployment_uid"] == row.uid


@pytest.fixture
def remote(config, ledger, monkeypatch):
    create_managed_deployment(
        ledger, "sample", str(config.state_dir), "owner", revision="rev", unit_name="fake-sample"
    )
    from conftest import copy_template_db

    authority_path = config.state_dir / "authority.db"
    copy_template_db(authority_path)
    authority = Database(authority_path)
    # Configure before creating remote request, as startup does.
    with ledger.database.transaction() as connection:
        connection.execute("DELETE FROM port_request")
    ports.configure(ledger, "http://box")
    calls, failures = [], {}
    support = {"code_version": "test", "port_reservations": True}
    original = httpx.Client

    def respond(request):
        calls.append(request)
        if request.url.path == "/api/version":
            if failures.get("support"):
                raise httpx.ReadTimeout("lost support", request=request)
            return httpx.Response(200, json=support)
        payload = json.loads(request.content) if request.content else None
        identity = request.url.path.split("/")[3]
        try:
            if request.method == "GET":
                result = ports.inspect(authority, identity)
            else:
                result = ports.decide(authority, identity, payload, cancel=request.method == "POST")
        except ValueError as error:
            return httpx.Response(
                404 if request.method == "GET" else 409,
                json={"detail": str(error)},
                headers={"Cobox-Port-Refusal": "collision"}
                if isinstance(error, ports.PortRefused)
                else {},
            )
        if failures.get("response"):
            raise httpx.ReadTimeout("lost reply after commit", request=request)
        return httpx.Response(200, json=result)

    monkeypatch.setattr(
        shared_transport.httpx,
        "Client",
        lambda **kw: original(transport=httpx.MockTransport(respond), **kw),
    )
    return authority, calls, failures, support


def test_lost_reply_retries_same_identity_and_release_survives_restart(config, ledger, remote):
    authority, calls, failure, _ = remote
    identity = ports.queue(ledger, config, "sample")
    failure["response"] = True
    ports.reconcile(ledger, config)
    assert ports.inspect(authority, identity)["state"] == "reserved"
    assert ports._requests(ledger)[0]["error"]
    failure.clear()
    assert ports.require(ledger, config, "sample")["id"] == identity
    ledger.set_deployment_state("sample", "gone")
    failure["response"] = True
    ports.reconcile(ledger, config)
    assert ports._requests(ledger)[0]["release_requested"]
    failure.clear()
    restarted = Ledger(Database(ledger.database.path), config=config)
    ports.reconcile(restarted, config)
    assert ports._requests(restarted) == []
    assert ports.inspect(authority, identity)["state"] == "released"
    writes = [request for request in calls if request.method == "PUT"]
    assert len({str(request.url) for request in writes}) == 1
    assert len({request.content for request in writes}) == 1


def test_unknown_support_waits_then_fails_without_starting(config, ledger, remote, monkeypatch):
    _, calls, failure, _ = remote
    failure["support"] = True
    identity = ports.queue(ledger, config, "sample")
    ports.reconcile(ledger, config)
    assert not ports.check_cached(ledger, config, ledger.get_deployment("sample"))
    assert not any(request.method != "GET" for request in calls)
    monkeypatch.setattr(ports, "POLL_FAILURE_GRACE_SECONDS", 0)
    with pytest.raises(ValueError, match="waiting for shared cobox support.*next: cobox status"):
        ports.require(ledger, config, "sample")
    assert ports._requests(ledger, identity)[0]["released"] == 0


def test_legacy_support_and_support_rollback(config, ledger, remote):
    _, calls, _, support = remote
    # A new authority has not yet promised identity support for this request.
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE port_request SET protocol=NULL")
    support.pop("port_reservations")
    assert ports.require(ledger, config, "sample")["state"] == "legacy"
    assert all(request.method == "GET" for request in calls)
    support["port_reservations"] = True
    assert ports.require(ledger, config, "sample")["state"] == "reserved"
    support.pop("port_reservations")
    ports.reconcile(ledger, config)
    assert "no longer declares" in ports._requests(ledger)[0]["error"]
    assert not ports.check_cached(ledger, config, ledger.get_deployment("sample"))


def test_resume_verifies_without_recreating_missing_reservation(
    config, ledger, remote, monkeypatch
):
    _, calls, _, _ = remote
    monkeypatch.setattr(ports, "POLL_FAILURE_GRACE_SECONDS", 0)
    with pytest.raises(ValueError, match="unknown port reservation") as error:
        ports.require(ledger, config, "sample", verify=True)
    assert not isinstance(error.value, ports.PortRefused)
    assert all(request.method == "GET" for request in calls)


def test_unconfirmed_verification_refusal_retries_on_reconcile(config, ledger, remote):
    authority, calls, _, _ = remote
    with pytest.raises(ValueError, match="unknown port reservation"):
        ports.require(ledger, config, "sample", verify=True)
    row = ports._requests(ledger)[0]
    assert row["confirmed_parameters"] is None
    assert row["error"] and row["response"] is None
    ports.reconcile(ledger, config)
    revived = ports._requests(ledger)[0]
    assert revived["generation"] == row["generation"] + 1
    assert revived["confirmed_parameters"] and revived["error"] is None
    assert ports.inspect(authority, revived["id"])["state"] == "reserved"
    assert any(request.method == "PUT" for request in calls)


def test_rollout_reports_overlaps_and_seeds_registered_rows(config, ledger):
    first = ledger.register_deployment(
        "first", str(config.state_dir / "first"), "owner", supervisor_port=45510
    )
    ledger.register_deployment(
        "second", str(config.state_dir / "second"), "owner", supervisor_port=45510
    )
    ports.seed(ledger, config)
    first = ledger.get_deployment(first.instance)
    assert ports.inspect(
        ledger.database,
        next(row["id"] for row in ports._requests(ledger) if row["instance"] == first.instance),
    )["ports"] == {"supervisor": 45510}
    conflicts = ledger.list_events(kind="deployment.port_conflict")
    assert len(conflicts) == 1 and conflicts[0].subject == "second"
    assert "first" in conflicts[0].message


def test_rerun_listener_seam_requires_app_answer_and_reserved_ports():
    reservation = {"state": "reserved", "ports": {"proxy": 45511}}
    assert rerun_listener_ports(reservation) == set()
    assert rerun_listener_ports(reservation, {"allowed": False, "owned_ports": [45511]}) == set()
    assert rerun_listener_ports(reservation, {"allowed": True, "owned_ports": [45511, 45512]}) == {
        45511
    }
    assert (
        rerun_listener_ports(
            reservation | {"state": "legacy"}, {"allowed": True, "owned_ports": [45511]}
        )
        == set()
    )


def test_unclaimed_stack_reports_held_reservation(config, ledger):
    from cobox.hangar.reclaim import _report

    payload = parameters(web=45515)
    held = decide(ledger, payload)
    result = {}
    _report(ledger, result, "deployment", payload["instance"], "description unavailable", "one")
    assert result["unclaimed"][0]["port_reservations"] == [held]
    assert ports.inspect(ledger.database, held["id"])["state"] == "reserved"


def test_refused_extension_cannot_acquire_later_without_a_new_operation(config, ledger):
    create_managed_deployment(
        ledger, "sample", str(config.state_dir), "owner", revision="rev", unit_name=None
    )
    held = ports.require(ledger, config, "sample", {"web": 45519})
    # Match the published contract to the acknowledged set.
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET ports=?", (json.dumps({"web": 45519}),))
    blocker = parameters("two", "second", "two-app", proxy=45520)
    decide(ledger, blocker)
    expanded = {"web": 45519, "proxy": 45520}
    with pytest.raises(ValueError, match="two-app"):
        ports.require(ledger, config, "sample", expanded)
    # A late arrival under the failed operation stays refused after the blocker ends.
    with ledger.database.transaction() as connection:
        failed = json.loads(
            connection.execute(
                "SELECT parameters FROM port_claim WHERE reservation_id=? AND error IS NOT NULL",
                (held["id"],),
            ).fetchone()[0]
        )
    decide(ledger, blocker, cancel=True)
    with pytest.raises(ValueError, match="two-app"):
        decide(ledger, failed)
    ports.seed(ledger, config)
    assert ports.inspect(ledger.database, held["id"])["ports"] == {"web": 45519}
    assert ports.require(ledger, config, "sample", expanded)["ports"] == expanded


def test_refresh_in_flight_never_licenses_a_cached_launch(config, ledger, remote, monkeypatch):
    from threading import Event

    ports.require(ledger, config, "sample")
    entered, finish = Event(), Event()
    original = shared_transport.SharedTransport.feature_support

    def wait_for_support(self, feature):
        entered.set()
        assert finish.wait(5)
        return original(self, feature)

    monkeypatch.setattr(shared_transport.SharedTransport, "feature_support", wait_for_support)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(ports.reconcile, ledger, config)
        try:
            assert entered.wait(5)
            assert not ports.check_cached(ledger, config, ledger.get_deployment("sample"))
        finally:
            finish.set()
        future.result()
    assert ports.check_cached(ledger, config, ledger.get_deployment("sample"))


def test_acknowledged_reservation_is_observed_without_another_mutation(config, ledger, remote):
    _, calls, _, _ = remote
    held = ports.require(ledger, config, "sample")
    before = len([request for request in calls if request.method == "PUT"])
    for _ in range(3):
        ports.reconcile(ledger, config)
    assert len([request for request in calls if request.method == "PUT"]) == before
    assert any(
        str(request.url).endswith(held["id"]) and request.method == "GET" for request in calls
    )


def test_registered_legacy_row_reserves_its_known_port_immediately(config, ledger):
    ledger.register_deployment(
        "legacy", str(config.state_dir / "legacy"), "owner", supervisor_port=45521
    )
    assert ports.require(ledger, config, "legacy")["ports"] == {"supervisor": 45521}


def test_existing_pre_upgrade_tilt_reservation_survives_requeue(config, ledger):
    ledger.register_deployment(
        "legacy", str(config.state_dir / "legacy"), "owner", supervisor_port=45521
    )
    ports.require(ledger, config, "legacy", {"tilt": 45521})
    assert ports.require(ledger, config, "legacy")["ports"] == {"tilt": 45521}


def test_rollout_does_not_seed_stale_ports_before_new_incarnation_describe(config, ledger):
    ledger.record_provision_checkout(
        "sample",
        "unit",
        config.state_dir,
        fork_created=False,
        owner="owner",
        revision="rev",
        app="fakeapp",
        fork_tool=None,
    )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET tilt_port=45522 WHERE instance='sample'")
    ports.seed(ledger, config)
    assert ports._requests(ledger) == []
    assert ports.require(ledger, config, "sample", {"web": 45523})["ports"] == {"web": 45523}


def test_complete_contract_map_does_not_inherit_stale_compatibility_ports():
    assert ports.recorded_ports(dict(app_contract=1, ports={"web": 45523}, tilt_port=45522)) == {
        "web": 45523
    }


def test_aborted_and_late_extension_keeps_original_ports_usable(config, ledger, remote):
    authority, _, failure, _ = remote
    original = ports.require(ledger, config, "sample")
    expanded = original["ports"] | {"extra": 45599}
    ports.queue(ledger, config, "sample", expanded)
    failure["response"] = True
    ports.reconcile(ledger, config)
    assert ports.inspect(authority, original["id"])["ports"] == expanded
    failure.clear()
    assert ports.require(ledger, config, "sample", verify=True)["ports"] == expanded
    assert ports.require(ledger, config, "sample", original["ports"])["ports"] == expanded
    assert ports.check_cached(ledger, config, ledger.get_deployment("sample"))


def test_refused_seed_verification_names_holder_and_retries_after_release(config, ledger):
    ledger.register_deployment("first", str(config.state_dir), "owner", supervisor_port=45570)
    ledger.register_deployment("second", str(config.state_dir), "owner", supervisor_port=45570)
    ports.seed(ledger, config)
    with pytest.raises(ValueError, match="held by deployment first"):
        ports.require(ledger, config, "second", verify=True)
    refused = next(row for row in ports._requests(ledger) if row["instance"] == "second")
    assert refused["response"] is None and refused["failed_at"] is None
    ledger.set_deployment_state("first", "gone")
    ports.seed(ledger, config)
    ports.seed(ledger, config)
    assert ports.require(ledger, config, "second", verify=True)["ports"] == {"supervisor": 45570}


def test_gone_incarnation_revival_uses_new_reservation_and_fences_late_claim(config, ledger):
    create_managed_deployment(
        ledger, "sample", str(config.state_dir), "owner", revision="rev", unit_name=None
    )
    old = ports.require(ledger, config, "sample")
    old_request = ports._requests(ledger, old["id"])[0]
    uid = ledger.get_deployment("sample").uid
    ledger.set_deployment_state("sample", "gone")
    ports.reconcile(ledger, config)
    ledger.set_deployment_state("sample", "degraded")
    new = ports.require(ledger, config, "sample")
    assert new["id"] != old["id"] and new["deployment_uid"] == uid
    assert (
        ports.decide(ledger.database, old["id"], json.loads(old_request["parameters"]))["state"]
        == "released"
    )
    assert ports.check_cached(ledger, config, ledger.get_deployment("sample"))


def test_seed_does_not_stamp_found_stack(config, ledger):
    ledger.adopt_deployment(
        dict(
            instance="found",
            namespace="ns-found",
            release="r",
            app_host="h",
            base_url="u",
            checkout_path=str(config.state_dir),
            state="ready",
        )
    )
    ports.seed(ledger, config)
    assert ledger.get_deployment("found").uid is None
    assert ports._requests(ledger)[0]["response"] is not None


def test_old_worker_launch_queues_missing_request(config, ledger):
    ledger.register_deployment("old", str(config.state_dir), "owner", supervisor_port=45571)
    assert not ports.check_cached(ledger, config, ledger.get_deployment("old"))
    assert len(ports._requests(ledger)) == 1
    ports.reconcile(ledger, config)
    assert ports.check_cached(ledger, config, ledger.get_deployment("old"))


def test_idle_reconcile_probes_support_once_and_writes_nothing(config, ledger, remote, monkeypatch):
    _, calls, _, _ = remote
    ports.require(ledger, config, "sample")
    ledger.register_deployment("second", str(config.state_dir), "owner", supervisor_port=45572)
    ports.require(ledger, config, "second")
    writes = []
    original = ports._update

    def updated(ledger, row, **values):
        writes.extend(key for key, value in values.items() if row.get(key) != value)
        return original(ledger, row, **values)

    monkeypatch.setattr(ports, "_update", updated)
    calls.clear()
    ports.reconcile(ledger, config)
    assert sum(request.url.path == "/api/version" for request in calls) == 1
    assert len(calls) == 3
    assert writes == []


def test_first_transport_failure_stops_the_pass(config, ledger, remote):
    _, calls, failure, _ = remote
    for i in range(10):
        ledger.register_deployment(
            f"r{i}", str(config.state_dir), "owner", supervisor_port=45600 + i
        )
        ports.queue(ledger, config, f"r{i}")
    failure["support"] = True
    ports.reconcile(ledger, config)
    assert len(calls) == 1
    assert not ledger.list_events(kind="deployment.port_conflict")


def test_authority_cannot_change_while_claims_are_live(config, ledger, remote):
    ports.require(ledger, config, "sample")
    with pytest.raises(ValueError, match="belong to http://box"):
        ports.configure(ledger, "http://different/")
    ports.configure(ledger, "http://box/")


def test_deployment_ending_during_reservation_cannot_start(config, ledger, remote, monkeypatch):
    original = ports.reconcile

    def ending(*args, **kwargs):
        result = original(*args, **kwargs)
        from dataclasses import replace

        original_get = ledger.get_deployment
        monkeypatch.setattr(
            ledger, "get_deployment", lambda name: replace(original_get(name), state="gone")
        )
        return result

    monkeypatch.setattr(ports, "reconcile", ending)
    with pytest.raises(ValueError, match="changed during reservation"):
        ports.require(ledger, config, "sample")


def test_takeover_preserves_ports_added_by_aborted_retarget(ledger):
    payload = parameters(web=45583, extra=45584)
    original = decide(ledger, payload)
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        ports.move(connection, "one", "box", "incarnation", "one-app", {"web": 45583})
    moved = ports.inspect(ledger.database, original["id"])
    assert moved["state"] == "moved" and moved["holder"]["ports"] == payload["ports"]


def test_first_support_promise_survives_lost_claim_response(config, ledger, remote):
    _, calls, failure, support = remote
    ports.queue(ledger, config, "sample")
    failure["response"] = True
    ports.reconcile(ledger, config)
    assert ports._requests(ledger)[0]["protocol"] == "identity"
    support.pop("port_reservations")
    failure.clear()
    calls.clear()
    ports.reconcile(ledger, config)
    assert "no longer declares" in ports._requests(ledger)[0]["error"]
    assert not ports.check_cached(ledger, config, ledger.get_deployment("sample"))
    assert all(request.url.path == "/api/version" for request in calls)


@pytest.mark.parametrize("holder", ["self", "confirmed-self", "missing"])
@pytest.mark.parametrize("authority", ["local", "remote"])
def test_failed_holder_lookup_does_not_block_other_requests(
    config, ledger, remote, holder, authority
):
    database, calls, _, _ = remote
    if authority == "local":
        with ledger.database.transaction() as connection:
            connection.execute("DELETE FROM port_authority")
        database = ledger.database
    identity = ports.queue(ledger, config, "sample")
    if holder == "confirmed-self":
        ports.require(ledger, config, "sample")
        calls.clear()
    target = identity if holder in {"self", "confirmed-self"} else "ports-missing"
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE port_request SET error=?,failed_at=NULL WHERE id=?",
            (f"unknown port reservation {target}; next: cobox ls --json", identity),
        )
    ledger.register_deployment("other", str(config.state_dir), "owner", supervisor_port=45590)
    other = ports.queue(ledger, config, "other")
    ports.reconcile(ledger, config, wait=True)
    assert ports.inspect(database, other)["state"] == "reserved"
    if holder == "self":
        assert ports.inspect(database, identity)["state"] == "reserved"
        assert ports._requests(ledger, identity)[0]["error"] is None
    else:
        assert ports._requests(ledger, identity)[0]["error"]
    if holder == "confirmed-self":
        assert not any(identity in request.url.path for request in calls)


def test_retry_queue_failure_does_not_block_other_requests(config, ledger, monkeypatch):
    ledger.register_deployment("bad", str(config.state_dir), "owner", supervisor_port=45591)
    identity = ports.queue(ledger, config, "bad")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE port_request SET error='retry refused' WHERE id=?", (identity,))
    ledger.register_deployment("other", str(config.state_dir), "owner", supervisor_port=45592)
    other = ports.queue(ledger, config, "other")
    original = ports.queue

    def queue(ledger, config, instance, *args, **kwargs):
        if instance == "bad":
            raise ValueError("cannot retry this row; next: cobox show bad --json")
        return original(ledger, config, instance, *args, **kwargs)

    monkeypatch.setattr(ports, "queue", queue)
    ports.reconcile(ledger, config, wait=True)
    assert "cannot retry" in ports._requests(ledger, identity)[0]["error"]
    assert ports.inspect(ledger.database, other)["state"] == "reserved"


def test_takeover_rejects_aliasing_an_aborted_extension_port_atomically(ledger):
    payload = parameters(web=45585, aborted=45586)
    original = decide(ledger, payload)
    with (
        pytest.raises(ValueError, match="colliding host ports"),
        ledger.database.transaction() as connection,
    ):
        connection.execute("BEGIN IMMEDIATE")
        ports.move(
            connection, "one", "box", "incarnation", "one-app", {"web": 45585, "proxy": 45586}
        )
    assert ports.inspect(ledger.database, original["id"]) == original


def test_replace_unconfirmed_refuses_transient_unknown_failure_and_allows_definite_refusal(
    config, ledger
):
    """replace_unconfirmed only replaces after a definite refusal (failed_at IS NULL)."""
    ledger.create_cobox_deployment(
        "decl-retry",
        str(config.state_dir),
        "owner",
        revision="abc123",
        unit_name="u-decl-retry",
        app="declapp",
        app_contract=1,
        runtime="host",
    )
    identity = ports.queue(ledger, config, "decl-retry", {"http": 25100})

    # Simulate a transient/unknown authority failure (error set AND failed_at set).
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE port_request SET error=?, failed_at=? WHERE id=?",
            ("shared authority timed out", 1700000000.0, identity),
        )
    with pytest.raises(ValueError, match="describe changed reserved ports"):
        ports.queue(ledger, config, "decl-retry", {"http": 25101}, replace_unconfirmed=True)

    # Once a definite authority refusal is recorded (failed_at IS NULL, confirmed_parameters NULL),
    # replace_unconfirmed cleanly replaces the candidate ports and advances generation.
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE port_request SET error=?, failed_at=NULL WHERE id=?",
            ("ports [25100] held by deployment other", identity),
        )
    same_id = ports.queue(ledger, config, "decl-retry", {"http": 25101}, replace_unconfirmed=True)
    assert same_id == identity
    row = ports._requests(ledger, identity)[0]
    assert json.loads(row["parameters"])["ports"] == {"http": 25101}
    assert row["generation"] == 1
    assert row["error"] is None
