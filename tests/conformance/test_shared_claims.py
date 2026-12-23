"""Shared claim identity contract, exercised only through HTTP and ledger reads."""

import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest


def claim(cobox, **values):
    payload = (
        dict(
            daemon_id="b123",
            local_job_id="local-probe",
            generation=0,
            **{"class": "ingest"},
            owner="isolated:conformance",
            argv=["/bin/true"],
            cwd=str(cobox.root),
        )
        | values
    )
    scope = json.dumps(
        [payload[key] for key in ("daemon_id", "local_job_id", "generation")], separators=(",", ":")
    )
    return "claim-" + hashlib.sha256(scope.encode()).hexdigest(), payload


@pytest.mark.parametrize("cancel_first", [False, True])
def test_identity_repeats_and_cancel_fences_late_create(cobox, cancel_first):
    assert cobox.request("GET", "/api/version").json()["shared_claim_identity"] is True
    identity, payload = claim(cobox)
    path = f"/api/jobs/claims/{identity}"
    if cancel_first:
        first = cobox.request("POST", path + "/cancel", json=payload).json()
    else:
        first = cobox.request("PUT", path, json=payload).json()
    assert first["state"] == ("cancelled" if cancel_first else "queued")
    for _ in range(3):
        repeated = cobox.request("PUT", path, json=payload).json()
        assert repeated["id"] == identity and repeated["state"] == first["state"]
    ended = cobox.request("POST", path + "/cancel", json=payload).json()
    assert ended["state"] == "cancelled"
    assert cobox.request("PUT", path, json=payload).json()["state"] == "cancelled"
    jobs = cobox.request("GET", "/api/jobs").json()
    assert len([job for job in jobs if job["id"] == identity]) == 1
    if cancel_first:
        assert first["claim_tombstone"] is True and first["unit_name"] is None
    for key, value in (
        ("owner", "isolated:other"),
        ("argv", ["false"]),
        ("class", "other"),
        ("cwd", "/elsewhere"),
        ("daemon_id", "c123"),
        ("generation", 1),
    ):
        cobox.request("PUT", path, json=payload | {key: value}, status=409)
        cobox.request("POST", path + "/cancel", json=payload | {key: value}, status=409)


def test_concurrent_create_and_cancel_leave_one_ended_job(cobox):
    identity, payload = claim(cobox)
    path = f"/api/jobs/claims/{identity}"
    with ThreadPoolExecutor(max_workers=2) as pool:
        creating = pool.submit(cobox.client.put, path, json=payload)
        cancelling = pool.submit(cobox.client.post, path + "/cancel", json=payload)
        assert creating.result().status_code == 200
        assert cancelling.result().json()["state"] == "cancelled"
    assert cobox.request("PUT", path, json=payload).json()["state"] == "cancelled"
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        assert (
            connection.execute("SELECT COUNT(*) FROM job WHERE id=?", (identity,)).fetchone()[0]
            == 1
        )


def test_retries_keep_one_attempt_bound_to_holder_outcome(cobox):
    import time

    identity, payload = claim(cobox)
    path = f"/api/jobs/claims/{identity}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        responses = list(pool.map(lambda _: cobox.client.put(path, json=payload), range(12)))
    assert all(response.status_code == 200 for response in responses)
    attempt_ids = {response.headers["Cobox-Attempt-Id"] for response in responses}
    assert len(attempt_ids) == 1
    attempt_id = attempt_ids.pop()
    attempt = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
    assert attempt["finished_at"] is None and attempt["jobs"] == [identity]
    assert any(step["name"] == "job.queue" for step in attempt["steps"])
    cobox.request("POST", path + "/cancel", json=payload)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        attempt = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
        if attempt["finished_at"]:
            break
        time.sleep(0.05)
    assert attempt["outcome"] == "cancelled"
    assert any(step["name"] == "job.queue" and step["finished_at"] for step in attempt["steps"])
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        assert (
            connection.execute(
                "SELECT COUNT(*) FROM attempt WHERE kind='create_shared_claim'"
            ).fetchone()[0]
            == 1
        )
