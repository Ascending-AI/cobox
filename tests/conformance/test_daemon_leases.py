"""Daemon liveness uses the shared-admission relationship and public HTTP route."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest


def lease_rows(cobox):
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.row_factory = sqlite3.Row
        return [dict(row) for row in connection.execute("SELECT * FROM daemon_lease")]


def test_lease_upsert_and_identity_refusals(cobox):
    payload = dict(
        incarnation="lease-one",
        pid=1234,
        process_start="5678",
        boot_id="boot",
        state_dir="/missing/state",
    )
    first = cobox.request("PUT", "/api/daemons/d123/lease", json=payload).json()
    assert first["daemon_id"] == "d123" and first["expires_at"] > first["renewed_at"]
    second = cobox.request("PUT", "/api/daemons/d123/lease", json=payload | {"pid": 6789}).json()
    assert second["pid"] == 6789
    assert "attempt_id" not in second
    assert lease_rows(cobox) == [second]
    for daemon in ("box", "Bad!", "a", "1234", "abcde"):
        cobox.request("PUT", f"/api/daemons/{daemon}/lease", json=payload, status=400)


def test_lease_starts_with_shared_admission_and_survives_child_exit(daemon_factory):
    with daemon_factory(name="holder", daemon_id="a123") as holder:
        assert lease_rows(holder) == []
        with daemon_factory(name="child", daemon_id="b123", shared_cobox_url=holder.url) as child:
            rows = lease_rows(holder)
            assert len(rows) == 1
            row = rows[0]
            assert row["daemon_id"] == "b123" and row["pid"] == child.process.pid
            assert row["state_dir"] == str(child.state)
            fields = Path(f"/proc/{child.process.pid}/stat").read_text().rsplit(")", 1)[1].split()
            assert row["process_start"] == fields[19]
            assert row["boot_id"] == Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            assert lease_rows(child) == []
            payload = {
                key: row[key]
                for key in ("incarnation", "pid", "process_start", "boot_id", "state_dir")
            }
            holder.request("PUT", "/api/daemons/a123/lease", json=payload, status=400)
        # Shutdown does not release or erase the durable lease.
        assert lease_rows(holder) == [row]


@pytest.mark.parametrize(
    "key,value", [("pid", 1), ("pid", "1234"), ("process_start", "bad"), ("boot_id", "")]
)
def test_lease_rejects_invalid_process_evidence(cobox, key, value):
    payload = dict(
        incarnation="lease-one", pid=1234, process_start="5678", boot_id="boot", state_dir="/state"
    )
    cobox.request("PUT", "/api/daemons/d123/lease", json=payload | {key: value}, status=422)
    assert lease_rows(cobox) == []


def test_takeover_refuses_renewal_without_replacing_lease(cobox):
    payload = dict(
        incarnation="lease-one",
        pid=1234,
        process_start="5678",
        boot_id="boot",
        state_dir="/state",
        protected=["d123-corpus"],
        pinned=["d123-pin"],
    )
    cobox.request("PUT", "/api/daemons/d123/lease", json=payload)
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE daemon_lease SET taken_over_at='2026-10-23T00:00:00Z' WHERE daemon_id='d123'"
        )
        connection.execute(
            "INSERT OR IGNORE INTO daemon_lease_takeover(daemon_id,incarnation,taken_over_at) "
            "SELECT daemon_id,incarnation,taken_over_at FROM daemon_lease "
            "WHERE taken_over_at IS NOT NULL"
        )
        connection.commit()
    before = lease_rows(cobox)
    response = cobox.request(
        "PUT", "/api/daemons/d123/lease", json=payload | {"boot_id": "returned"}, status=409
    )
    assert response.json()["detail"] == (
        "its deployments were taken over at 2026-10-23T00:00:00Z; start a fresh daemon"
    )
    after = lease_rows(cobox)[0]
    assert after["refused_at"] and after["refused_pid"] == payload["pid"]
    assert after["refused_process_start"] == payload["process_start"]
    assert after["refused_boot_id"] == "returned"
    assert {k: v for k, v in after.items() if not k.startswith("refused_")} == {
        k: v for k, v in before[0].items() if not k.startswith("refused_")
    }


def test_leased_daemon_restart_requires_its_holder_and_acceptance(daemon_factory):
    with (
        daemon_factory(name="holder", daemon_id="a123") as holder,
        daemon_factory(name="child", daemon_id="b123", shared_cobox_url=holder.url) as child,
    ):
        with closing(sqlite3.connect(child.state / "cobox.db")) as connection:
            assert (
                connection.execute("SELECT shared_url FROM shared_daemon_lease").fetchone()[0]
                == holder.url
            )
        child.stop()
        child.start(ready=False)
        child.process.wait(timeout=10)
        assert child.process.returncode != 0
        assert f"stacks are leased at {holder.url}" in child.log_path.read_text()
        # A returned daemon can serve reads, but cannot act after its
        # holder refuses renewal. The gate survives detached workers.
        with closing(sqlite3.connect(holder.state / "cobox.db")) as connection:
            connection.execute("UPDATE daemon_lease SET taken_over_at='2026-10-23T00:00:00Z'")
            connection.execute(
                "INSERT OR IGNORE INTO daemon_lease_takeover(daemon_id,incarnation,taken_over_at) "
                "SELECT daemon_id,incarnation,taken_over_at FROM daemon_lease "
                "WHERE taken_over_at IS NOT NULL"
            )
            connection.commit()
        child.start(shared_cobox_url=holder.url)
        response = child.request(
            "POST",
            "/api/deployments",
            status=409,
            json=dict(
                instance="b123-probe",
                rev=child.revision,
                checkout=str(child.root),
                owner="test",
            ),
        )
        assert "start a fresh daemon" in response.json()["detail"]
        with closing(sqlite3.connect(child.state / "cobox.db")) as connection:
            assert connection.execute("SELECT accepted FROM shared_daemon_lease").fetchone()[0] == 0
        dry = json.loads(child.cli("gc", "--dry-run", "--json").stdout)
        assert dry["dry_run"] is True and not dry["reclaim"]
        refused = child.request("POST", "/api/gc", json={"dry_run": False}, status=409)
        assert "accepted daemon lease renewal is required" in refused.json()["detail"]


def test_new_incarnation_reusing_daemon_id_replaces_taken_over_lease(cobox):
    payload = dict(
        incarnation="old-ledger",
        pid=1234,
        process_start="5678",
        boot_id="boot",
        state_dir="/old",
        protected=[],
        pinned=[],
    )
    cobox.request("PUT", "/api/daemons/d123/lease", json=payload)
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("UPDATE daemon_lease SET taken_over_at='2026-10-23T00:00:00Z'")
        connection.execute(
            "INSERT OR IGNORE INTO daemon_lease_takeover(daemon_id,incarnation,taken_over_at) "
            "SELECT daemon_id,incarnation,taken_over_at FROM daemon_lease "
            "WHERE taken_over_at IS NOT NULL"
        )
        connection.commit()
    cobox.request("PUT", "/api/daemons/d123/lease", json=payload | {"pid": 4242}, status=409)
    refused = lease_rows(cobox)[0]
    assert refused["refused_pid"] == 4242 and refused["pid"] == 1234
    fresh = payload | dict(
        incarnation="fresh-ledger", pid=4242, process_start="9999", state_dir="/new"
    )
    row = cobox.request("PUT", "/api/daemons/d123/lease", json=fresh).json()
    assert row["incarnation"] == "fresh-ledger" and row["pid"] == 4242
    assert row["taken_over_at"] is None and row["refused_at"] is None
    assert "attempt_id" not in row
    assert lease_rows(cobox) == [row]


def test_client_incarnation_survives_restart_but_changes_with_ledger(daemon_factory):
    with daemon_factory(name="holder", daemon_id="a123") as holder:
        with daemon_factory(name="child", daemon_id="b123", shared_cobox_url=holder.url) as child:
            incarnation = lease_rows(holder)[0]["incarnation"]
            assert incarnation
            child.stop()
            child.start(shared_cobox_url=holder.url)
            assert lease_rows(holder)[0]["incarnation"] == incarnation
            with closing(sqlite3.connect(child.state / "cobox.db")) as connection:
                assert (
                    connection.execute("SELECT incarnation FROM daemon_lease_identity").fetchone()[
                        0
                    ]
                    == incarnation
                )
        with daemon_factory(name="fresh", daemon_id="b123", shared_cobox_url=holder.url):
            assert lease_rows(holder)[0]["incarnation"] != incarnation


@pytest.mark.parametrize("value", [None, "", "missing"])
def test_lease_requires_incarnation(cobox, value):
    payload = dict(
        incarnation=value, pid=1234, process_start="5678", boot_id="boot", state_dir="/state"
    )
    if value == "missing":
        del payload["incarnation"]
    cobox.request("PUT", "/api/daemons/d123/lease", json=payload, status=422)
    assert lease_rows(cobox) == []


@pytest.mark.parametrize("pruned", [False, True])
def test_takeover_refusal_survives_lease_replacement_and_removal(cobox, pruned):
    payload = dict(
        incarnation="taken", pid=1234, process_start="5678", boot_id="boot", state_dir="/old"
    )
    cobox.request("PUT", "/api/daemons/d123/lease", json=payload)
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "INSERT INTO daemon_lease_takeover(daemon_id,incarnation,taken_over_at) "
            "VALUES ('d123','taken','2026-10-23T00:00:00Z')"
        )
        if pruned:
            connection.execute("DELETE FROM daemon_lease")
        connection.commit()
    if not pruned:
        cobox.request("PUT", "/api/daemons/d123/lease", json=payload | {"incarnation": "fresh"})
    cobox.request("PUT", "/api/daemons/d123/lease", json=payload, status=409)
    rows = lease_rows(cobox)
    assert rows == [] if pruned else rows[0]["incarnation"] == "fresh"
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        row = connection.execute(
            "SELECT refused_at,refused_pid FROM daemon_lease_takeover"
        ).fetchone()
        assert row[0] and row[1] == 1234


@pytest.mark.parametrize("completion", ["gc", "destroy"])
def test_manual_destroy_cannot_bypass_live_process_on_recorded_takeover(cobox, completion):
    import os

    cobox.infrastructure.allow_qdrant = True
    instance = cobox.register()
    row = cobox.request("GET", f"/api/deployments/{instance}").json()
    namespaces = cobox.root / "namespaces"
    namespaces.mkdir(exist_ok=True)
    path = namespaces / row["namespace"]
    path.write_text(json.dumps({"metadata": {"name": row["namespace"], "labels": {}}}))
    cobox.request("POST", f"/api/deployments/{instance}/adopt")
    pid = os.getpid()
    start = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
    payload = dict(
        incarnation="taken",
        pid=pid,
        process_start=start,
        boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        state_dir="/old",
        protected=[],
        pinned=[],
    )
    cobox.request(
        "PUT",
        "/api/daemons/d123/lease",
        json=payload,
    )
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("UPDATE daemon_lease SET expires_at='2000-01-01T00:00:00Z'")
        connection.execute("UPDATE daemon_lease_receiver SET started_at='2000-01-01T00:00:00Z'")
        connection.execute(
            "UPDATE deployment SET taken_from_daemon='d123',taken_from_incarnation='taken',"
            "state='stopping'"
        )
        connection.execute(
            "INSERT INTO daemon_lease_takeover(daemon_id,incarnation,taken_over_at) "
            "VALUES ('d123','taken','2026-10-23T00:00:00Z')"
        )
        connection.commit()
    cobox.request("PUT", "/api/daemons/d123/lease", json=payload, status=409)
    # Both anchors already belong to the holder, but the owner process is alive.
    result = cobox.cli("destroy", instance, code=1)
    assert f"takeover abandoned: refused renewal process still runs: {pid}" in result.stderr
    assert cobox.request("GET", f"/api/deployments/{instance}").json()["state"] == "stopping"
    assert path.exists() and (cobox.root / ".git/cobox-owner.json").exists()

    # A fresh ledger under the same daemon id must keep its own resources.
    fresh = dict(
        incarnation="fresh",
        pid=cobox.process.pid,
        process_start=Path(f"/proc/{cobox.process.pid}/stat")
        .read_text()
        .rsplit(")", 1)[1]
        .split()[19],
        boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        state_dir="/fresh",
        protected=[],
        pinned=[],
    )
    cobox.request("PUT", "/api/daemons/d123/lease", json=fresh)
    new_namespace = namespaces / "new-incarnation-stack"
    new_namespace.write_text(
        json.dumps(
            {
                "metadata": {
                    "name": new_namespace.name,
                    "labels": {
                        "cobox/daemon": "d123",
                        "cobox/deployment": "never-held-by-taken-incarnation",
                    },
                }
            }
        )
    )
    before = new_namespace.read_text()
    for flags in (("--dry-run", "--json"), ("--json",)):
        gc = json.loads(cobox.cli("gc", *flags).stdout)
        assert not gc["reclaim"]
        partial = next(r for r in gc["unclaimed"] if r["owner"] == "d123")
        assert partial["next"] == f"stop daemon d123's process {pid}, then run cobox gc"
        assert all(str(cobox.process.pid) not in r["next"] for r in gc["unclaimed"])
        assert new_namespace.read_text() == before
        assert lease_rows(cobox)[0]["incarnation"] == "fresh"
    # The old refusal no longer names a live process. The replacement lease is
    # still alive, but cannot hold up this recorded takeover's manual destroy.
    cobox.request(
        "PUT", "/api/daemons/d123/lease", json=payload | {"boot_id": "other-boot"}, status=409
    )
    if completion == "destroy":
        cobox.cli("destroy", instance)
    else:
        planned = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        assert any(item["instance"] == instance for item in planned["reclaim"])
        result = json.loads(cobox.cli("gc", "--json").stdout)
        assert result["errors"] == []
        assert any(item["instance"] == instance for item in result["reclaim"])
    assert cobox.request("GET", f"/api/deployments/{instance}").json()["state"] == "gone"
    assert new_namespace.read_text() == before
    assert lease_rows(cobox)[0]["incarnation"] == "fresh"
