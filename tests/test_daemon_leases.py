from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fastapi.testclient import TestClient

from cobox.core import daemon_leases as leases
from cobox.core.models import timestamp
from cobox.daemon import create_app
from cobox.tower.shared import SharedAdmission

NOW = datetime(2026, 10, 22, tzinfo=UTC)
PAYLOAD = dict(
    incarnation="lease-one",
    pid=1234,
    process_start="5678",
    boot_id="boot",
    state_dir="/missing/state",
)


def record(
    ledger, monkeypatch, *, expiry=NOW - timedelta(hours=2), started=NOW - timedelta(days=1)
):
    monkeypatch.setattr(
        leases, "utc_now", lambda: expiry - timedelta(seconds=leases.LEASE_TTL_SECONDS)
    )
    leases.renew(ledger, "d123", **PAYLOAD, protected=[], pinned=[])
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT OR REPLACE INTO daemon_lease_receiver VALUES (1,?,9876,'receiver')",
            (timestamp(started),),
        )
    monkeypatch.setattr(leases, "boot_id", lambda: "boot")
    monkeypatch.setattr(leases, "process_start", lambda pid: "receiver" if pid == 9876 else "5678")


def test_route_upserts_and_renews_without_duplicate(ledger, config, monkeypatch):
    monkeypatch.setattr(leases, "utc_now", lambda: NOW)
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        first = client.put("/api/daemons/d123/lease", json=PAYLOAD)
        assert first.status_code == 200
        assert first.json() == dict(
            daemon_id="d123",
            **PAYLOAD,
            renewed_at=timestamp(NOW),
            expires_at=timestamp(NOW + timedelta(seconds=leases.LEASE_TTL_SECONDS)),
            protected=None,
            pinned=None,
            taken_over_at=None,
            refused_at=None,
            refused_pid=None,
            refused_process_start=None,
            refused_boot_id=None,
        )
        monkeypatch.setattr(leases, "utc_now", lambda: NOW + timedelta(seconds=10))
        second = client.put("/api/daemons/d123/lease", json=PAYLOAD | {"pid": 6789}).json()
        assert second["pid"] == 6789 and second["expires_at"] > first.json()["expires_at"]
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT COUNT(*) FROM daemon_lease").fetchone()[0] == 1


@pytest.mark.parametrize("daemon", ["box", "Test", "x", "a1234", "1234", "bad-id"])
def test_route_refuses_invalid_ids(ledger, config, daemon):
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        assert client.put(f"/api/daemons/{daemon}/lease", json=PAYLOAD).status_code == 400


def test_refuses_receivers_own_id(ledger, config):
    from conftest import copy_template_db

    from cobox.core.db import Database
    from cobox.core.ledger import Ledger

    config = replace(config, daemon_id="a123", state_dir=config.state_dir / "isolated")
    copy_template_db(config.database_path)
    ledger = Ledger(Database(config.database_path), config=config)
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        assert client.put("/api/daemons/a123/lease", json=PAYLOAD).status_code == 400


@pytest.mark.parametrize("signal", ["boot", "missing", "reused"])
def test_expired_lease_needs_each_independent_death_signal(ledger, monkeypatch, signal):
    record(ledger, monkeypatch)
    if signal == "boot":
        monkeypatch.setattr(leases, "boot_id", lambda: "other-boot")
    elif signal == "missing":

        def missing(pid):
            if pid == 9876:
                return "receiver"
            raise FileNotFoundError()

        monkeypatch.setattr(leases, "process_start", missing)
    else:
        monkeypatch.setattr(
            leases, "process_start", lambda pid: "receiver" if pid == 9876 else "9999"
        )
    evidence, reason = leases.proof(ledger, "d123", "1h", now=NOW)
    assert reason is None and signal.split()[0] in ("boot" if signal == "boot" else signal)
    assert "lease expired at" in evidence and "/missing/state" in evidence


def test_expired_lease_with_same_process_and_missing_state_directory_is_alive(ledger, monkeypatch):
    record(ledger, monkeypatch)
    assert leases.proof(ledger, "d123", "1h", now=NOW) == (
        None,
        "lease expired but its process still runs",
    )


@pytest.mark.parametrize("case", ["fresh", "grace", "holder-down", "absent"])
def test_time_and_missing_lease_never_prove_death(ledger, monkeypatch, case):
    record(
        ledger,
        monkeypatch,
        expiry=NOW + timedelta(seconds=10)
        if case == "fresh"
        else NOW - timedelta(seconds=10)
        if case == "grace"
        else NOW - timedelta(days=1),
        started=NOW if case == "holder-down" else NOW - timedelta(days=2),
    )
    monkeypatch.setattr(leases, "boot_id", lambda: "other-boot")
    evidence, reason = leases.proof(ledger, "none" if case == "absent" else "d123", "1h", now=NOW)
    assert evidence is None
    assert (
        reason
        == {
            "fresh": "lease alive",
            "grace": "inside the grace period",
            "holder-down": "inside the grace period",
            "absent": "holds no lease here",
        }[case]
    )
    if case == "holder-down":
        assert leases.proof(
            ledger, "d123", "1h", now=NOW + timedelta(seconds=leases.LEASE_TTL_SECONDS + 3600)
        )[0]


def test_renewed_lease_is_alive_again(ledger, monkeypatch):
    record(ledger, monkeypatch)
    monkeypatch.setattr(leases, "boot_id", lambda: "other-boot")
    assert leases.proof(ledger, "d123", "1h", now=NOW)[0]
    monkeypatch.setattr(leases, "utc_now", lambda: NOW)
    leases.renew(ledger, "d123", **PAYLOAD)
    assert leases.proof(ledger, "d123", "1h", now=NOW) == (None, "lease alive")


def test_unreadable_process_is_not_death(ledger, monkeypatch):
    record(ledger, monkeypatch)

    def unreadable(pid):
        if pid == 9876:
            return "receiver"
        raise PermissionError("denied")

    monkeypatch.setattr(leases, "process_start", unreadable)
    evidence, reason = leases.proof(ledger, "d123", "1h", now=NOW)
    assert evidence is None and "unavailable" in reason


def test_proc_stat_comm_can_contain_spaces_and_parentheses(tmp_path, monkeypatch):
    monkeypatch.setattr(leases, "PROC_ROOT", tmp_path)
    (tmp_path / "1234").mkdir()
    (tmp_path / "1234/stat").write_text("1234 (a daemon) (with spaces)) S " + "0 " * 18 + "5678 0")
    assert leases.process_start(1234) == "5678"


def test_renewal_rate_limit_and_one_event_per_failure_streak(ledger, config, monkeypatch):
    transport = httpx.Client
    calls, failing, clock = [], [True], [100.0]

    def respond(request):
        calls.append(request)
        assert request.url.path == "/api/daemons/a123/lease"
        return httpx.Response(503 if failing[0] else 200, json={})

    monkeypatch.setattr(
        "cobox.core.shared_transport.httpx.Client",
        lambda **kwargs: transport(transport=httpx.MockTransport(respond), **kwargs),
    )
    monkeypatch.setattr("cobox.tower.shared.time.monotonic", lambda: clock[0])
    admission = SharedAdmission("http://holder/", ledger, config.state_dir, "a123")
    for _ in range(2):
        admission.renew_lease()
        admission.renew_lease()
        clock[0] += leases.RENEW_INTERVAL_SECONDS
    assert len(calls) == 2
    assert len([e for e in ledger.list_events() if e.kind == "daemon.shared_lease_failed"]) == 1
    failing[0] = False
    admission.renew_lease()
    clock[0] += leases.RENEW_INTERVAL_SECONDS
    failing[0] = True
    admission.renew_lease()
    assert len([e for e in ledger.list_events() if e.kind == "daemon.shared_lease_failed"]) == 2


def test_migration_on_copy_preserves_previous_ledger_and_refuses_old_lifecycle(
    tmp_path, monkeypatch
):
    import sqlite3
    from contextlib import closing

    from cobox.core import db
    from cobox.core.db import MIGRATIONS, Database, Migration, migrate
    from cobox.core.ledger import Ledger

    lease_migrations = [
        *MIGRATIONS,
        Migration(len(MIGRATIONS) + 1, "CREATE TABLE lease_extension(id TEXT);"),
    ]
    monkeypatch.setattr(db, "MIGRATIONS", lease_migrations)
    source, target = tmp_path / "previous.db", tmp_path / "copy.db"
    with monkeypatch.context() as older:
        older.setattr(db, "MIGRATIONS", lease_migrations[:-1])
        migrate(source)
        old = Ledger(Database(source))
        old.register_deployment("sample", "/checkout", "owner")
        with closing(sqlite3.connect(source)) as before, closing(sqlite3.connect(target)) as after:
            before.backup(after)
    migrate(target)
    current = Ledger(Database(target))
    assert current.get_deployment("sample").taken_from_daemon is None
    assert current.get_deployment("sample").owner == "owner"
    with current.database.transaction() as connection:
        assert connection.execute("SELECT * FROM daemon_lease").fetchall() == []
        assert connection.execute("SELECT * FROM daemon_lease_takeover").fetchall() == []
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    with closing(sqlite3.connect(source)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == len(lease_migrations) - 1
    with monkeypatch.context() as older:
        older.setattr(db, "MIGRATIONS", lease_migrations[:-1])
        with pytest.raises(RuntimeError, match="requires a binary knowing schema"):
            Database(target)


def test_reclaim_grace_uses_retention_duration_validation(config):
    assert config.retention.reclaim_grace == "1h"
    assert replace(config.retention, reclaim_grace="0.5m").reclaim_grace == "0.5m"
    with pytest.raises(ValueError):
        replace(config.retention, reclaim_grace="0s")


def test_renewal_replaces_protection_and_boot_evidence(ledger, config):
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        client.put(
            "/api/daemons/d123/lease",
            json=PAYLOAD | dict(protected=["d123-corpus"], pinned=["d123-pin"]),
        ).raise_for_status()
        assert "protected" in leases.protection(ledger, "d123", "d123-corpus")
        assert "pinned" in leases.protection(ledger, "d123", "d123-pin")
        assert leases.protection(ledger, "d123", "d123-other") is None
        response = client.put(
            "/api/daemons/d123/lease",
            json=PAYLOAD | dict(boot_id="restarted", protected=[], pinned=[]),
        )
        assert response.status_code == 200 and response.json()["boot_id"] == "restarted"
        assert leases.protection(ledger, "d123", "d123-corpus") is None
        assert leases.protection(ledger, "d123", "d123-pin") is None


@pytest.mark.parametrize("missing", ["protected", "pinned", "both"])
def test_missing_protection_information_protects_everything(ledger, missing):
    payload = PAYLOAD | dict(protected=[], pinned=[])
    for field in ("protected", "pinned") if missing == "both" else (missing,):
        payload.pop(field)
    leases.renew(ledger, "d123", **payload)
    assert "protects everything" in leases.protection(ledger, "d123", "d123-anything")


def test_shared_client_carries_config_and_row_protection_and_pins(ledger, config, monkeypatch):
    ledger.register_deployment("row-protected", "/checkout", "owner", protected=True)
    ledger.register_deployment("row-pinned", "/checkout2", "owner")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET pinned=1 WHERE instance='row-pinned'")
    requests = []

    def send(method, path, **kwargs):
        requests.append(kwargs["json"])
        return httpx.Response(200, request=httpx.Request(method, "http://holder" + path))

    admission = SharedAdmission("http://holder/", ledger, config.state_dir, "a123")
    monkeypatch.setattr(admission, "_send", send)
    admission.renew_lease(protected=("config-protected",))
    assert set(requests[0]["protected"]) == {"row-protected", "config-protected", *config.protected}
    assert requests[0]["pinned"] == ["row-pinned"]
    with ledger.database.transaction() as connection:
        row = connection.execute("SELECT * FROM shared_daemon_lease").fetchone()
        assert row["shared_url"] == "http://holder" and row["accepted"] == 1


@pytest.mark.parametrize("url", [None, "http://another-holder"])
def test_leased_daemon_cannot_opt_out_or_change_holder(ledger, config, url):
    leases.accepted(ledger, "http://holder")
    with (
        pytest.raises(RuntimeError, match="stacks are leased at http://holder"),
        TestClient(create_app(config, ledger, start_reconciler=False, shared_cobox_url=url)),
    ):
        pytest.fail("a leased daemon started without its holder")


def test_restart_waits_for_accepted_renewal_and_refusal_revokes_authority(
    ledger, config, monkeypatch
):
    from cobox.core.ownership import NotOwned

    admission = SharedAdmission("http://holder", ledger, config.state_dir, "a123")
    replies = [200]

    def send(method, path, **kwargs):
        return httpx.Response(
            replies[0],
            json={"detail": "its deployments were taken over at yesterday; start a fresh daemon"},
            request=httpx.Request(method, "http://holder" + path),
        )

    monkeypatch.setattr(admission, "_send", send)
    admission.renew_lease()
    leases.start_client(ledger, "http://holder/")
    replies[0] = 503
    admission._renew_after = 0
    admission.renew_lease()
    with pytest.raises(NotOwned, match="accepted daemon lease renewal"):
        leases.require_accepted(config, ledger=ledger)
    replies[0] = 200
    admission._renew_after = 0
    admission.renew_lease()
    leases.require_accepted(config, ledger=ledger)
    # A transient failure within the accepted run does not revoke authority.
    replies[0] = 503
    admission._renew_after = 0
    admission.renew_lease()
    leases.require_accepted(config, ledger=ledger)
    replies[0] = 409
    admission._renew_after = 0
    admission.renew_lease()
    with pytest.raises(NotOwned, match="start a fresh daemon"):
        leases.require_accepted(config, ledger=ledger)


@pytest.mark.parametrize(
    "operation", ["deploy", "destroy", "pause", "resume", "retarget", "attach", "gc"]
)
def test_stack_operations_refuse_before_effects_until_renewal(ledger, config, operation):
    from cobox.core import ownership
    from cobox.fixtures.manager import clone_fixture_databases
    from cobox.hangar.discovery import Discovery
    from cobox.hangar.gc import GarbageCollector
    from cobox.hangar.pause import pause_deployment
    from cobox.hangar.provision import Provisioner
    from cobox.hangar.resume import resume_deployment
    from cobox.hangar.retarget import retarget_deployment

    leases.accepted(ledger, "http://holder")
    leases.start_client(ledger, "http://holder")
    provisioner = Provisioner(config, ledger, Discovery(config))
    ledger.register_deployment("sample", "/checkout", "owner")
    original_state = ledger.get_deployment("sample").state
    calls = dict(
        deploy=lambda: provisioner.deploy(),
        destroy=lambda: provisioner.destroy("sample"),
        pause=lambda: pause_deployment(config, ledger, "sample"),
        resume=lambda: resume_deployment(config, ledger, "sample"),
        retarget=lambda: retarget_deployment(
            config, ledger, "sample", "main", source=config.state_dir, owner="owner"
        ),
        attach=lambda: clone_fixture_databases(
            {"role": "clone"}, {"role": "template"}, config=config
        ),
        gc=lambda: GarbageCollector(config, ledger, None, provisioner).collect(),
    )
    with pytest.raises(ownership.NotOwned, match="http://holder.*accepted daemon lease renewal"):
        calls[operation]()
    assert ledger.get_deployment("sample").state == original_state


def test_refused_probe_renewal_records_life_without_restoring_authority(ledger, monkeypatch):
    record(ledger, monkeypatch)
    monkeypatch.setattr(leases, "boot_id", lambda: "other-boot")
    monkeypatch.setattr(leases, "utc_now", lambda: NOW)
    with ledger.database.transaction() as connection:
        leases.mark_taken_over(connection, "d123")
    payload = PAYLOAD | dict(pid=4242, process_start="9999", boot_id="other-boot")
    with pytest.raises(leases.LeaseTakenOver):
        leases.renew(ledger, "d123", **payload)
    assert leases.proof(ledger, "d123", "1h", now=NOW) == (None, "recent refused renewal")
    monkeypatch.setattr(leases, "process_start", lambda pid: "receiver" if pid == 9876 else "9999")
    later = NOW + timedelta(seconds=leases.LEASE_TTL_SECONDS)
    assert leases.proof(ledger, "d123", "1h", now=later) == (
        None,
        "refused renewal process still runs: 4242",
    )

    def absent(pid):
        if pid == 9876:
            return "receiver"
        raise FileNotFoundError()

    monkeypatch.setattr(leases, "process_start", absent)
    assert leases.proof(ledger, "d123", "1h", now=later)[0]
    with ledger.database.transaction() as connection:
        row = connection.execute("SELECT * FROM daemon_lease").fetchone()
        assert row["pid"] == PAYLOAD["pid"] and row["taken_over_at"]
        assert row["refused_pid"] == 4242 and row["refused_at"] == timestamp(NOW)


def test_new_incarnation_replaces_predecessor_process_and_takeover(ledger, monkeypatch):
    record(ledger, monkeypatch)
    with ledger.database.transaction() as connection:
        leases.mark_taken_over(connection, "d123")
    monkeypatch.setattr(leases, "utc_now", lambda: NOW)
    new = PAYLOAD | dict(incarnation="lease-two", pid=4242, process_start="9999")
    row = leases.renew(ledger, "d123", **new, protected=[], pinned=[])
    assert row["incarnation"] == "lease-two" and row["taken_over_at"] is None
    assert row["refused_at"] is None and row["pid"] == 4242
    assert leases.proof(ledger, "d123", "1h", now=NOW) == (None, "lease alive")

    def process(pid):
        if pid == 9876:
            return "receiver"
        assert pid == 4242, "never inspect the predecessor's process"
        return "9999"

    monkeypatch.setattr(leases, "process_start", process)
    assert leases.proof(ledger, "d123", "1h", now=NOW + timedelta(hours=2)) == (
        None,
        "lease expired but its process still runs",
    )


def test_proof_names_the_matched_refusal_instead_of_the_latest(ledger, monkeypatch):
    record(ledger, monkeypatch)
    monkeypatch.setattr(leases, "utc_now", lambda: NOW - timedelta(minutes=5))
    with ledger.database.transaction() as connection:
        leases.mark_taken_over(connection, "d123")
    with pytest.raises(leases.LeaseTakenOver):
        leases.renew(ledger, "d123", **(PAYLOAD | {"pid": 5555}))
    leases.renew(ledger, "d123", **(PAYLOAD | {"incarnation": "lease-two"}))
    with ledger.database.transaction() as connection:
        leases.mark_taken_over(connection, "d123")
    monkeypatch.setattr(leases, "utc_now", lambda: NOW - timedelta(minutes=2))
    with pytest.raises(leases.LeaseTakenOver):
        leases.renew(ledger, "d123", **(PAYLOAD | {"incarnation": "lease-two", "pid": 6666}))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE daemon_lease SET expires_at=?", (timestamp(NOW - timedelta(hours=2)),)
        )
    monkeypatch.setattr(
        leases,
        "process_start",
        lambda pid: "5678" if pid == 5555 else "receiver" if pid == 9876 else "exited",
    )
    assert leases.proof(ledger, "d123", "1h", now=NOW) == (
        None,
        "refused renewal process still runs: 5555",
    )


@pytest.mark.parametrize("pruned", [False, True])
@pytest.mark.parametrize(
    "identity", ["matching", "reused", "rebooted", "absent", "unreadable", "none"]
)
def test_recorded_proof_checks_only_its_lease_incarnation(ledger, monkeypatch, identity, pruned):
    record(ledger, monkeypatch)
    ledger.register_deployment("sample", "/checkout", "owner")
    with ledger.database.transaction() as connection:
        leases.mark_taken_over(connection, "d123")
        connection.execute(
            "UPDATE deployment SET uid='old-uid',taken_from_daemon='d123',"
            "taken_from_incarnation=?,state='stopping'",
            (PAYLOAD["incarnation"],),
        )
    monkeypatch.setattr(leases, "utc_now", lambda: NOW)
    if identity != "none":
        with pytest.raises(leases.LeaseTakenOver):
            leases.renew(ledger, "d123", **(PAYLOAD | {"pid": 5555}))
    # A different taken-over incarnation has a live refused process too.
    leases.renew(ledger, "d123", **(PAYLOAD | {"incarnation": "other-taken"}))
    with ledger.database.transaction() as connection:
        leases.mark_taken_over(connection, "d123")
    with pytest.raises(leases.LeaseTakenOver):
        leases.renew(ledger, "d123", **(PAYLOAD | {"incarnation": "other-taken", "pid": 6666}))
    leases.renew(
        ledger,
        "d123",
        **(PAYLOAD | {"incarnation": "fresh", "pid": 7777}),
        protected=["sample"],
        pinned=["sample"],
    )
    if pruned:
        with ledger.database.transaction() as connection:
            connection.execute("DELETE FROM daemon_lease")
            connection.execute("DELETE FROM daemon_lease_receiver")
    monkeypatch.setattr(
        leases, "boot_id", lambda: "different" if identity == "rebooted" else "boot"
    )

    def start(pid):
        assert pid == 5555, "other incarnations and the receiver are irrelevant"
        if identity == "absent":
            raise FileNotFoundError()
        if identity == "unreadable":
            raise PermissionError("denied")
        return "reused" if identity == "reused" else PAYLOAD["process_start"]

    monkeypatch.setattr(leases, "process_start", start)
    evidence, reason = leases.takeover_proof(ledger, "d123", "old-uid")
    if identity == "matching":
        assert reason == "refused renewal process still runs: 5555" and evidence is None
    elif identity == "unreadable":
        assert reason == "process evidence unavailable: denied" and evidence is None
    else:
        assert reason is None and "lease incarnation lease-one permanently refused" in evidence


def test_lease_incarnation_persists_in_its_own_ledger(ledger, config):
    from cobox.core.db import Database
    from cobox.core.ledger import Ledger

    first = leases.client_incarnation(ledger)
    assert len(first) == 32
    reopened = Ledger(Database(config.database_path), config=config)
    assert leases.client_incarnation(reopened) == first
    from conftest import copy_template_db

    other = replace(config, state_dir=config.state_dir / "other", daemon_id="b123")
    copy_template_db(other.database_path)
    assert leases.client_incarnation(Ledger(Database(other.database_path), config=other)) != first


@pytest.mark.parametrize("receiver", ["missing", "reused", "unrecorded"])
def test_expired_lease_requires_receiving_daemon_to_still_run(ledger, monkeypatch, receiver):
    record(ledger, monkeypatch)
    monkeypatch.setattr(leases, "boot_id", lambda: "other-boot")
    if receiver == "unrecorded":
        with ledger.database.transaction() as connection:
            connection.execute("DELETE FROM daemon_lease_receiver")
    else:

        def process(pid):
            if receiver == "missing":
                raise FileNotFoundError()
            return "different"

        monkeypatch.setattr(leases, "process_start", process)
    assert leases.proof(ledger, "d123", "1h", now=NOW) == (None, "lease receiver is not running")


@pytest.mark.parametrize("state", [None, "gone", "stopping", "abandoned"])
def test_prune_long_expired_leases_preserves_unfinished_takeovers(ledger, monkeypatch, state):
    record(ledger, monkeypatch, expiry=NOW - leases.LEASE_RETENTION - timedelta(days=1))
    if state:
        ledger.register_deployment("sample", "/checkout", "owner")
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET taken_from_daemon='d123', state=?, takeover_abandoned=?",
                (
                    "stopping" if state == "abandoned" else state,
                    "returned" if state == "abandoned" else None,
                ),
            )
    leases.prune(ledger, now=NOW)
    with ledger.database.transaction() as connection:
        assert bool(connection.execute("SELECT * FROM daemon_lease").fetchall()) == (
            state in {"stopping", "abandoned"}
        )


@pytest.mark.parametrize("value", [None, "", "missing"])
def test_route_requires_lease_incarnation(ledger, config, value):
    payload = PAYLOAD | {"incarnation": value}
    if value == "missing":
        del payload["incarnation"]
    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        assert client.put("/api/daemons/d123/lease", json=payload).status_code == 422


@pytest.mark.parametrize("pruned", [False, True])
def test_taken_over_pair_stays_refused_after_replacement_or_pruning(ledger, monkeypatch, pruned):
    record(ledger, monkeypatch, expiry=NOW - leases.LEASE_RETENTION - timedelta(days=1))
    with ledger.database.transaction() as connection:
        leases.mark_taken_over(connection, "d123")
    monkeypatch.setattr(leases, "utc_now", lambda: NOW)
    if pruned:
        leases.prune(ledger, now=NOW)
        assert leases.snapshot(ledger, "d123")["lease"] is None
    else:
        leases.renew(ledger, "d123", **(PAYLOAD | {"incarnation": "lease-two"}))
    returned = PAYLOAD | dict(pid=4242, process_start="returned")
    with pytest.raises(leases.LeaseTakenOver):
        leases.renew(ledger, "d123", **returned)
    state = leases.snapshot(ledger, "d123")
    assert state["refusals"][0]["refused_at"] == timestamp(NOW)
    assert state["refusals"][0]["refused_pid"] == 4242
    assert state["lease"] is None if pruned else state["lease"]["incarnation"] == "lease-two"
    # Replacing the current row cannot erase evidence from the refused pair.
    leases.renew(ledger, "d123", **(PAYLOAD | {"incarnation": "lease-three"}))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE daemon_lease SET expires_at=?", (timestamp(NOW - timedelta(hours=2)),)
        )
    assert leases.proof(ledger, "d123", "1h", now=NOW) == (None, "recent refused renewal")
    monkeypatch.setattr(
        leases, "process_start", lambda pid: "receiver" if pid == 9876 else "returned"
    )
    assert leases.proof(ledger, "d123", "1h", now=NOW + timedelta(minutes=2)) == (
        None,
        "refused renewal process still runs: 4242",
    )
