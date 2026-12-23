"""Isolated daemons borrow admission with durable shared claim identities."""

import json
import socket
import time

import pytest


def wait_for(cobox, job_id, predicate, timeout=15):
    deadline = time.monotonic() + timeout
    job = None
    while time.monotonic() < deadline:
        response = cobox.client.get(f"/api/jobs/{job_id}")
        # A local hold publishes its durable identity before the shared create.
        if response.status_code == 404:
            time.sleep(0.05)
            continue
        assert response.status_code == 200, response.text
        job = response.json()
        if predicate(job):
            return job
        time.sleep(0.05)
    pytest.fail(f"job did not reach expected state: {job}\n{cobox.log_path.read_text()}")


def _non_decaying_ram_demand(cobox, *, fraction=0.65):
    headroom = cobox.request("GET", "/api/status").json()["headroom"]
    effective = int(headroom["effective_ram_bytes"])
    usable = int(headroom["usable_ram_bytes"])
    ram_bytes = min(int(usable * 0.9), max(128 * 1024**2, int(effective * fraction)))
    return {"ram_bytes": ram_bytes, "cpu_cores": 1.0}


def test_isolated_daemon_shares_admission(daemon_factory):
    with daemon_factory(name="shared") as shared:
        heavy = _non_decaying_ram_demand(shared)
        blocker = shared.request(
            "POST",
            "/api/jobs",
            status=201,
            json={
                "class": "other",
                "owner": "blocker",
                "argv": ["/bin/sleep", "60"],
                "demand": heavy,
            },
        ).json()
        wait_for(shared, blocker["id"], lambda job: job["state"] == "running")
        with daemon_factory(name="child", shared_cobox_url=shared.url) as child:
            child_job = child.request(
                "POST",
                "/api/jobs",
                status=201,
                json={
                    "class": "other",
                    "owner": "child",
                    "argv": ["/bin/sleep", "1"],
                    "demand": heavy,
                },
            ).json()
            held = wait_for(
                child,
                child_job["id"],
                lambda job: any(h["ceiling"] == "shared_cobox" for h in job["held_details"]),
            )
            assert held["state"] == "queued" and held["started_at"] is None
            holder_id = held["held_details"][0]["resource"]
            holder = wait_for(
                shared,
                holder_id,
                lambda job: bool(job["held_reason"]),
            )
            assert holder["state"] == "queued"
            assert holder["class"] == "other" and holder["owner"] == "isolated:child"
            # Observe another child tick while the shared class remains full.
            wait_for(
                child,
                child_job["id"],
                lambda job: holder["held_reason"] in (job["held_reason"] or ""),
            )
            assert child.request("GET", f"/api/jobs/{child_job['id']}").json()["state"] == "queued"
            shared.request("POST", f"/api/jobs/{blocker['id']}/cancel")
            wait_for(child, child_job["id"], lambda job: job["state"] == "running")
            assert child.wait_job(child_job["id"])["state"] == "succeeded"
            released = wait_for(
                shared,
                holder_id,
                lambda job: job["state"] in {"cancelled", "succeeded", "failed"},
            )
            assert released["state"] in {"cancelled", "succeeded"}


def test_shared_holder_is_not_stranded_by_another_owner(daemon_factory):
    with (
        daemon_factory(name="shared", daemon_id="a123") as shared,
        daemon_factory(name="child", daemon_id="b123", shared_cobox_url=shared.url) as child,
    ):

        def submit(cobox, owner, argv, demand=None):
            payload = {"class": "other", "owner": owner, "argv": argv}
            if demand is not None:
                payload["demand"] = demand
            return cobox.request(
                "POST",
                "/api/jobs",
                status=201,
                json=payload,
            ).json()

        # Alice started last, so Bob would normally have the next owner turn.
        previous = submit(child, "alice", ["/bin/true"])
        assert child.wait_job(previous["id"])["state"] == "succeeded"
        heavy = _non_decaying_ram_demand(shared)
        blocker = submit(shared, "blocker", ["/bin/sleep", "60"], demand=heavy)
        wait_for(shared, blocker["id"], lambda job: job["state"] == "running")
        first = submit(child, "alice", ["/bin/sleep", "60"], demand=heavy)
        held = wait_for(
            child,
            first["id"],
            lambda job: any(h["ceiling"] == "shared_cobox" for h in job["held_details"]),
        )
        holder_id = held["held_details"][0]["resource"]
        holder = wait_for(shared, holder_id, lambda job: bool(job["held_reason"]))
        second = submit(child, "bob", ["/bin/true"], demand=heavy)
        wait_for(
            child,
            second["id"],
            lambda job: any(h["ceiling"] == "demand.ram" for h in job["held_details"]),
        )
        # The first holder must still be polled after Bob joins the queue.
        wait_for(
            child,
            first["id"],
            lambda job: holder["held_reason"] in (job["held_reason"] or ""),
        )
        holders = [
            job
            for job in shared.request("GET", "/api/jobs").json()
            if job["owner"].startswith("isolated:")
            and job["state"] in {"queued", "launching", "running"}
        ]
        assert [job["id"] for job in holders] == [holder_id]
        assert json.loads(holders[0]["argv"])[-2:] == [str(child.process.pid), first["id"]]
        shared.request("POST", f"/api/jobs/{blocker['id']}/cancel")
        wait_for(child, first["id"], lambda job: job["state"] == "running")
        second_state = child.request("GET", f"/api/jobs/{second['id']}").json()
        assert second_state["state"] == "queued" and second_state["started_at"] is None
        child.request("POST", f"/api/jobs/{first['id']}/cancel")
        assert child.wait_job(second["id"])["state"] == "succeeded"


def test_isolated_daemon_requires_reachable_shared_cobox(daemon_factory):
    with socket.socket() as unavailable:
        unavailable.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{unavailable.getsockname()[1]}"
        with daemon_factory(ready=False, shared_cobox_url=url) as daemon:
            assert daemon.process.wait(timeout=10) != 0
            message = daemon.log_path.read_text()
            assert url in message and "unreachable" in message
            assert "--no-shared-admission" in message


def test_isolated_daemon_refuses_its_own_bind(daemon_factory):
    with daemon_factory() as daemon:
        daemon.stop()
        daemon.start(ready=False, shared_cobox_url=daemon.url.replace("127.0.0.1", "localhost"))
        assert daemon.process.wait(timeout=10) != 0
        assert "resolves to the isolated daemon's own bind" in daemon.log_path.read_text()


@pytest.mark.parametrize("crash", [False, True])
def test_shared_holder_released_when_child_exits(daemon_factory, crash):
    with (
        daemon_factory(name="shared", daemon_id="a123") as shared,
        daemon_factory(name="child", daemon_id="b123", shared_cobox_url=shared.url) as child,
    ):
        job = child.request(
            "POST",
            "/api/jobs",
            status=201,
            json={"class": "other", "argv": ["/bin/sleep", "60"]},
        ).json()
        held = wait_for(
            child,
            job["id"],
            lambda job: any(h["ceiling"] == "shared_cobox" for h in job["held_details"]),
        )
        holder_id = held["held_details"][0]["resource"]
        wait_for(child, job["id"], lambda job: job["state"] == "running")
        if crash:
            child.process.kill()
            child.process.wait(timeout=5)
        else:
            child.stop()
        finished = wait_for(
            shared,
            holder_id,
            lambda job: job["state"] in {"cancelled", "succeeded"},
        )
        assert finished["state"] == ("succeeded" if crash else "cancelled")


def test_shared_claim_forwards_immutable_demand_and_lease_reports_claim_observed(daemon_factory):
    import sqlite3
    from contextlib import closing

    with (
        daemon_factory(name="shared", daemon_id="a123") as shared,
        daemon_factory(name="child", daemon_id="b123", shared_cobox_url=shared.url) as child,
    ):
        # Submit a job with explicit demand and background priority on the isolated child daemon.
        child_job = child.request(
            "POST",
            "/api/jobs",
            status=201,
            json={
                "class": "other",
                "owner": "alice",
                "argv": ["/bin/sleep", "60"],
                "demand": {"ram_bytes": 384 * 1024**2, "cpu_cores": 0.75},
                "priority": "background",
            },
        ).json()
        wait_for(child, child_job["id"], lambda job: job["state"] == "running")

        # Locate the shared holder on the box daemon and confirm frozen demand/provenance/priority.
        holders = [
            job
            for job in shared.request("GET", "/api/jobs").json()
            if job["owner"] == "isolated:alice" and job["state"] == "running"
        ]
        assert len(holders) == 1
        holder = holders[0]
        assert holder["demand"] == {"ram_bytes": 384 * 1024**2, "cpu_cores": 0.75}
        assert holder["demand_source"] == "explicit"
        assert holder["priority"] == "background"

        # Mutating demand on the same claim identity is refused with HTTP 409 per ADR 0017.
        with closing(sqlite3.connect(shared.state / "cobox.db")) as connection:
            raw_params = connection.execute(
                "SELECT claim_daemon, claim_parameters FROM job WHERE id=?", (holder["id"],)
            ).fetchone()
        daemon_id, params_json = raw_params
        params = json.loads(params_json)
        assert "claim_observed" not in params
        shared.request(
            "PUT",
            f"/api/jobs/claims/{holder['id']}",
            status=409,
            json=params | {"demand": {"ram_bytes": 128 * 1024**2, "cpu_cores": 0.75}},
        )

        # Report live claim_observed memory on the daemon lease renewal and confirm it surfaces
        # in schema 4 decision_input.active_jobs on the next admission tick.
        with closing(sqlite3.connect(shared.state / "cobox.db")) as connection:
            lease = connection.execute(
                "SELECT incarnation, pid, process_start, boot_id, state_dir "
                "FROM daemon_lease WHERE daemon_id=?",
                (daemon_id,),
            ).fetchone()
        assert lease is not None
        shared.request(
            "PUT",
            f"/api/daemons/{daemon_id}/lease",
            status=200,
            json={
                "incarnation": lease[0],
                "pid": lease[1],
                "process_start": lease[2],
                "boot_id": lease[3],
                "state_dir": lease[4],
                "claim_observed": {
                    holder["id"]: {
                        "mem_current_bytes": 200 * 1024**2,
                        "observed_at": "2026-12-14T12:00:00Z",
                    }
                },
            },
        )
        # Queue a second job on shared to trigger a schema 4 recording tick while holder runs.
        trigger = shared.request(
            "POST",
            "/api/jobs",
            status=201,
            json={"class": "other", "owner": "bob", "argv": ["/bin/true"]},
        ).json()
        deadline = time.monotonic() + 15
        found = None
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(shared.state / "cobox.db")) as connection:
                rows = connection.execute(
                    "SELECT i.message FROM decision_record r "
                    "JOIN decision_input i ON i.id = r.input_id ORDER BY r.id DESC"
                ).fetchall()
            for (msg,) in rows:
                inputs = json.loads(msg)
                active = inputs.get("active_jobs") or []
                match = next((a for a in active if a["id"] == holder["id"]), None)
                if match and match["memory_current_bytes"] == 200 * 1024**2:
                    found = (inputs, match)
                    break
            if found is not None:
                break
            time.sleep(0.05)
        assert found is not None, "claim_observed memory did not surface in active_jobs"
        inputs, match = found
        assert inputs["schema"] == 4
        assert match["shared_claim_identity"] == holder["id"]
        assert match["demand"] == {"ram_bytes": 384 * 1024**2, "cpu_cores": 0.75}
        assert match["demand_source"] == "explicit"
        assert match["priority"] == "background"

        shared.request("POST", f"/api/jobs/{trigger['id']}/cancel")
        child.request("POST", f"/api/jobs/{child_job['id']}/cancel")
