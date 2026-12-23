"""Portable box authority contract. No Cobox implementation imports."""

import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing


def reservation(daemon, uid, instance, declared, generation=None):
    payload = dict(daemon_id=daemon, deployment_uid=uid, instance=instance, ports=declared)
    if generation is not None:
        payload["generation"] = generation
    identity = (
        "ports-" + hashlib.sha256(json.dumps([daemon, uid], sort_keys=True).encode()).hexdigest()
    )
    operation = (
        "port-claim-" + hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    )
    root = f"/api/port-reservations/{identity}"
    return payload, root, root + f"/claims/{operation}"


def test_atomic_set_idempotence_extension_and_safe_refusal(cobox):
    assert cobox.request("GET", "/api/version").json()["port_reservations"] is True
    a, root_a, path_a = reservation("b123", "first", "b123-port", {"web": 46101, "admin": 46102})
    b, root_b, path_b = reservation("c123", "second", "c123-port", {"web": 46101, "admin": 46102})
    with ThreadPoolExecutor(max_workers=2) as pool:
        a_result = pool.submit(cobox.client.put, path_a, json=a)
        b_result = pool.submit(cobox.client.put, path_b, json=b)
        responses = [a_result.result(), b_result.result()]
    assert sorted(response.status_code for response in responses) == [200, 409]
    assert (
        next(response for response in responses if response.status_code == 409).headers[
            "Cobox-Port-Refusal"
        ]
        == "collision"
    )
    winner, loser = ((a, root_a, path_a), (b, root_b, path_b))
    if responses[0].status_code != 200:
        winner, loser = loser, winner
    payload, root, path = winner
    refused = next(
        response.json()["detail"] for response in responses if response.status_code == 409
    )
    assert payload["daemon_id"] in refused and payload["instance"] in refused
    assert payload["deployment_uid"] in refused and "next:" in refused
    assert "destroy" not in refused
    assert cobox.request("PUT", path, json=payload).json()["ports"] == payload["ports"]
    # Same operation with different intent refuses, rather than silently extending.
    cobox.request("PUT", path, json=payload | {"ports": {"web": 46103}}, status=409)
    expanded, _, extension = reservation(
        payload["daemon_id"],
        payload["deployment_uid"],
        payload["instance"],
        payload["ports"] | {"proxy": 46103},
    )
    assert cobox.request("PUT", extension, json=expanded).json()["ports"] == expanded["ports"]
    assert cobox.request("PUT", path, json=payload).json()["ports"] == expanded["ports"]
    cobox.stop()
    cobox.start()
    assert cobox.request("GET", root).json()["state"] == "reserved"
    cobox.request("POST", root + "/cancel", json=expanded)
    assert cobox.request("PUT", extension, json=expanded).json()["state"] == "released"
    cobox.request("PUT", loser[2], json=loser[0], status=409)
    retry, _, retry_path = reservation(
        loser[0]["daemon_id"],
        loser[0]["deployment_uid"],
        loser[0]["instance"],
        loser[0]["ports"],
        generation=1,
    )
    assert cobox.request("PUT", retry_path, json=retry).json()["ports"] == retry["ports"]


def test_cancel_before_create_fences_late_arrival(cobox):
    payload, root, path = reservation("b123", "absent", "b123-port", {"proxy": 46104})
    assert cobox.request("POST", root + "/cancel", json=payload).json()["state"] == "released"
    assert cobox.request("PUT", path, json=payload).json()["state"] == "released"
    other, _, other_path = reservation("c123", "next", "c123-port", payload["ports"])
    assert cobox.request("PUT", other_path, json=other).json()["state"] == "reserved"


def test_restart_with_unknown_own_reservation_keeps_api_and_reconciliation_available(cobox):
    daemon = cobox.request("GET", "/api/version").json()["daemon_id"]
    cobox.request(
        "POST",
        "/api/deployments/register",
        json=dict(instance="poisoned", checkout=str(cobox.root), owner="owner"),
        status=201,
    )
    healthy, healthy_root, _ = reservation(daemon, "healthy", "healthy", {"web": 46106})
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        identity = connection.execute(
            "SELECT id FROM port_request WHERE instance='poisoned' AND released=0"
        ).fetchone()[0]
        connection.execute("DELETE FROM reserved_port WHERE reservation_id=?", (identity,))
        connection.execute("DELETE FROM port_claim WHERE reservation_id=?", (identity,))
        connection.execute("DELETE FROM port_reservation WHERE id=?", (identity,))
        connection.execute(
            "UPDATE port_request SET response=NULL,confirmed_response=NULL,error=?,failed_at=NULL "
            "WHERE id=?",
            (f"unknown port reservation {identity}; next: cobox ls --json", identity),
        )
        connection.execute(
            "INSERT INTO port_request(id,daemon_id,deployment_uid,instance,parameters) "
            "VALUES (?,?,?,?,?)",
            (healthy_root.rsplit("/", 1)[1], daemon, "healthy", "healthy", json.dumps(healthy)),
        )
        connection.commit()
    cobox.start()
    assert cobox.request("GET", "/api/version").status_code == 200
    assert cobox.request("GET", healthy_root).json()["state"] == "reserved"


def test_refused_registration_leaves_no_row_and_gone_registration_succeeds(cobox):
    payload, _, path = reservation("b123", "holder", "b123-holder", {"web": 12345})
    cobox.request("PUT", path, json=payload)
    body = dict(instance="refused", checkout=str(cobox.root), owner="owner")
    cobox.request("POST", "/api/deployments/register", json=body, status=409)
    cobox.request("GET", "/api/deployments/refused", status=404)
    assert not any(
        row["instance"] == "refused" for row in cobox.request("GET", "/api/deployments").json()
    )
    cobox.request("POST", path.split("/claims/")[0] + "/cancel", json=payload)
    assert (
        cobox.request("POST", "/api/deployments/register", json=body, status=201).json()["uid"]
        is None
    )
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("UPDATE deployment SET state='gone' WHERE instance='refused'")
        connection.commit()
    assert (
        cobox.request("POST", "/api/deployments/register", json=body, status=201).json()["state"]
        == "gone"
    )


def test_new_reservation_epoch_cannot_revive_an_ended_identity(cobox):
    payload, root, path = reservation("b123", "revived", "b123-row", {"web": 46105})
    cobox.request("PUT", path, json=payload)
    cobox.request("POST", root + "/cancel", json=payload)
    payload = payload | {"epoch": 1}
    identity = (
        "ports-"
        + hashlib.sha256(json.dumps(["b123", "revived", 1], sort_keys=True).encode()).hexdigest()
    )
    operation = (
        "port-claim-" + hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    )
    new_root = f"/api/port-reservations/{identity}"
    assert (
        cobox.request("PUT", new_root + f"/claims/{operation}", json=payload).json()["state"]
        == "reserved"
    )
    assert cobox.request("GET", root).json()["state"] == "released"
