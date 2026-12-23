"""Supervisor attachment is a public observation, separate from app lifecycle."""

import json
import signal
import socket
import sqlite3
import subprocess
import time
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pytest


@pytest.mark.parametrize("listener", ["own", "foreign", "unknown", "malformed", "lost_reservation"])
def test_recovery_listener_requires_app_identity_and_held_reservation(cobox, listener):
    from .test_contract import prepare_retarget
    from .test_port_reservations import reservation

    with socket.socket() as proxy:
        proxy.bind(("127.0.0.1", 0))
        port = proxy.getsockname()[1]
        # Declare the surviving proxy's port before the initial reservation.
        description = dict(
            schema=1,
            namespace="fake-cf-eval",
            release="fake-cf-eval",
            app_host="cf-eval.test",
            base_url="http://cf-eval.test",
            ingress_url="http://127.0.0.1:8088",
            ports={"proxy": port},
            databases={"product": "fake_cf_eval", "audit": "audit_cf_eval"},
            qdrant=None,
        )
        cobox.overrides.write_text(json.dumps({"describe": {"json": description}}))
        uid, _, _ = prepare_retarget(cobox)
        (cobox.units / "cobox-supervisor-cf-eval.json").unlink()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            connection.execute(
                "UPDATE deployment SET deploy_unit_name=NULL,adapter_unknown=0,"
                "adapter_unknown_sources='{}',configuration_fingerprint='sha256:fake' "
                "WHERE instance='cf-eval'"
            )
            connection.commit()
        proxy.listen()
        daemon = cobox.request("GET", "/api/version").json()["daemon_id"]
        payload, root, _ = reservation(daemon, uid, "cf-eval", {"proxy": port})
        held = cobox.request("GET", root).json()
        assert held["state"] == "reserved" and held["ports"] == {"proxy": port}
        if listener == "lost_reservation":
            cobox.request("POST", root + "/cancel", json=payload)
            other, _, claim = reservation("other", "foreign", "other-stack", {"proxy": port})
            cobox.request("PUT", claim, json=other)
        answer = dict(schema=1, allowed=True, evidence={}, owned_ports=[port])
        if listener == "foreign":
            answer["owned_ports"] = []
        elif listener == "malformed":
            answer["owned_ports"] = [str(port)]
        safety = {"exit_code": 2} if listener == "unknown" else {"json": answer}
        cobox.overrides.write_text(
            json.dumps(
                {
                    "describe": {"json": description},
                    "ready": {
                        "json": dict(
                            schema=1,
                            state="degraded",
                            revision=cobox.revision,
                            configuration_default=True,
                            configuration_fingerprint="sha256:fake",
                        )
                    },
                    "recover check": safety,
                }
            )
        )
        result = cobox.request(
            "POST",
            "/api/deployments",
            status=201 if listener == "own" else 409,
            json=dict(
                rev=cobox.revision,
                instance="cf-eval",
                owner="requesting-owner",
                fork=True,
                source=str(cobox.root),
            ),
        ).json()
        if listener == "own":
            assert result["action"] == "recover" and result["deployment"]["uid"] == uid
            assert cobox.request("GET", root).json() == held
            with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
                assert connection.execute(
                    "SELECT release_requested FROM port_request WHERE id=?", (held["id"],)
                ).fetchone() == (0,)
        elif listener == "lost_reservation":
            assert "other-stack" in str(result)
        else:
            assert "rerun safety" in str(result) or "listening" in str(result)


@pytest.mark.parametrize("heal_queued", [False, True])
def test_cli_waits_for_clock_failed_recovery_and_records_success(cobox, heal_queued):
    from .test_contract import prepare_retarget

    uid, checkout, _ = prepare_retarget(cobox)
    (cobox.units / "cobox-supervisor-cf-eval.json").unlink()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET deploy_unit_name=NULL,adapter_unknown=0,"
            "adapter_unknown_sources='{}',configuration_fingerprint='sha256:fake',"
            "ready_at=NULL,supervisor_lost_at=NULL,"
            "readiness_failure='readiness ceiling expired; next: cobox show cf-eval' "
            "WHERE instance='cf-eval'"
        )
        connection.commit()
    ready = dict(
        schema=1,
        state="degraded",
        revision=cobox.revision,
        configuration_default=True,
        configuration_fingerprint="sha256:fake",
    )
    cobox.overrides.write_text(json.dumps({"ready": {"json": ready}, "start": {"sleep": 120}}))
    original = cobox.request("GET", "/api/deployments/cf-eval").json()["unit_name"]
    config = cobox.config.read_text()
    if heal_queued:
        cobox.config.write_text(config + "\n[classes.build]\nenabled = false\n")
    client = subprocess.Popen(
        [
            "cobox",
            "deploy",
            "--instance",
            "cf-eval",
            "--rev",
            cobox.revision,
            "--fork",
            "--source",
            str(cobox.root),
            "--owner",
            "recovering-owner",
            "--json",
        ],
        env=cobox.env,
        cwd=cobox.root,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    worker = None
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            claimed = cobox.request("GET", "/api/deployments/cf-eval").json()
            if claimed["notes"] == "recovery requested":
                break
            assert client.poll() is None, client.communicate()
            time.sleep(0.05)
        assert claimed["notes"] == "recovery requested"
        assert claimed["readiness_failure"] is None and claimed["supervisor_lost_at"]
        assert client.poll() is None, client.communicate()
        deadline = time.monotonic() + 10
        attempt_id = None
        unit_path = cobox.units / (claimed["deploy_unit_name"] + ".json")
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
                attempt = connection.execute(
                    "SELECT id FROM attempt WHERE path='recover' ORDER BY rowid DESC LIMIT 1"
                ).fetchone()
            if attempt and unit_path.exists():
                attempt_id = attempt[0]
                break
            assert client.poll() is None, client.communicate()
            time.sleep(0.05)
        assert attempt_id
        pending = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
        assert pending["finished_at"] is None
        record = json.loads(unit_path.read_text())
        unit_path.write_text(json.dumps(record | {"active_state": "active"}))
        with (cobox.root / "recovery-worker.log").open("w") as log:
            worker = subprocess.Popen(
                record["command"],
                cwd=cobox.root,
                env=cobox.env,
                stdout=log,
                stderr=log,
                start_new_session=True,
            )
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            calls = [
                json.loads(line)["command"]
                for line in (cobox.root / "adapter-calls.jsonl").read_text().splitlines()
            ]
            jobs = cobox.request("GET", "/api/jobs").json() if heal_queued else []
            queued = [job for job in jobs if job["state"] == "queued"]
            started = bool(queued) if heal_queued else "start" in calls
            if started:
                break
            assert worker.poll() is None, (cobox.root / "recovery-worker.log").read_text()
            time.sleep(0.05)
        assert started
        # Keep start's override: a start that reads the file after this write must still run.
        cobox.overrides.write_text(
            json.dumps({"ready": {"json": ready | {"state": "ready"}}, "start": {"sleep": 120}})
        )
        if heal_queued:
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                current = cobox.request("GET", "/api/deployments/cf-eval").json()
                if current["state"] == "ready" and current["deploy_unit_name"] is None:
                    break
                time.sleep(0.05)
            assert current["state"] == "ready" and current["deploy_unit_name"] is None
            cobox.config.write_text(config)
        stdout, stderr = client.communicate(timeout=15)
        assert client.returncode == 0, stdout + stderr
        result = json.loads(stdout)
        assert result["action"] == "recover" and result["attempt_id"] == attempt_id
        current = result["deployment"]
        assert current["state"] == "ready" and current["uid"] == uid
        assert current["checkout_path"] == str(checkout)
        assert current["readiness_failure"] is None
        attempt = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
        assert attempt["outcome"] == "succeeded" and attempt["finished_at"]
        assert worker.wait(timeout=10) == 0, (cobox.root / "recovery-worker.log").read_text()
        if heal_queued:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                job = cobox.request("GET", f"/api/jobs/{queued[0]['id']}").json()
                if job["state"] in {"succeeded", "failed", "cancelled"}:
                    break
                time.sleep(0.05)
            assert job["finished_at"] and job["exit_code"] == 3
            # The worker refused before exec and recorded that as its own stop.
            assert job["state"] == "cancelled" and job["error"].startswith("recovery refused: ")
            calls = [
                json.loads(line)["command"]
                for line in (cobox.root / "adapter-calls.jsonl").read_text().splitlines()
            ]
            assert "start" not in calls
            # The refused worker never took over the stack: it hands the record back to the
            # supervisor it replaced, and observing that keeps the original loss.
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                current = cobox.request("GET", "/api/deployments/cf-eval").json()
                if (current["supervisor_checked_at"] or "") > job["finished_at"]:
                    break
                time.sleep(0.05)
            assert (current["supervisor_checked_at"] or "") > job["finished_at"]
            assert current["unit_name"] == original and current["supervisor_state"] == "detached"
        # The CLI can see readiness before the worker observes attachment.
        # Check the loss in a fresh observation after the worker finishes.
        current = cobox.request("GET", "/api/deployments/cf-eval").json()
        assert current["state"] == "ready" and current["readiness_failure"] is None
        lost_at = claimed["supervisor_lost_at"] if heal_queued else None
        assert current["supervisor_lost_at"] == lost_at
        assert "fixture ingest" not in calls and "stop" not in calls
    finally:
        if client.poll() is None:
            client.terminate()
            client.communicate(timeout=5)
        if worker and worker.poll() is None:
            worker.send_signal(signal.SIGTERM)
            worker.wait(timeout=5)


@pytest.mark.parametrize("state", ["attached", "detached", "unknown"])
def test_show_observes_supervisor_without_changing_health(cobox, state):
    instance = cobox.register()
    initial = cobox.request("GET", "/api/deployments/" + instance).json()
    unit = "cobox-supervisor-contract"
    uid = initial["uid"] or "d" * 32
    daemon_id = cobox.request("GET", "/api/version").json()["daemon_id"]
    properties = dict(
        pid=0,
        load_state="loaded",
        active_state="active",
        environment=dict(COBOX_DAEMON_ID=daemon_id, COBOX_DEPLOYMENT_UID=uid),
    )
    if state == "unknown":
        properties["environment"] = {}
    if state != "detached":
        (cobox.units / (unit + ".json")).write_text(json.dumps(properties))
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET uid=?,unit_name=?,tilt_attached=1,tilt_pid=456 WHERE instance=?",
            (uid, unit, instance),
        )
        connection.commit()
    current = cobox.request("GET", "/api/deployments/" + instance).json()
    assert current["supervisor_state"] == state
    assert current["supervisor_reason"] and current["supervisor_checked_at"]
    assert current["tilt_attached"] == (state == "attached")
    assert current["tilt_pid"] is None
    assert current["state"] == initial["state"]
    output = cobox.cli("show", instance).stdout
    assert "SUPERVISOR" in output and state in output and "READY AGE S" in output
    (cobox.units / (unit + ".json")).unlink(missing_ok=True)


def test_named_recovery_is_explicit_and_claimed_once(cobox):
    from .test_contract import prepare_retarget

    uid, checkout, _ = prepare_retarget(cobox)
    (cobox.units / "cobox-supervisor-cf-eval.json").unlink()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET deploy_unit_name=NULL,adapter_unknown=0,"
            "adapter_unknown_sources='{}',configuration_fingerprint='sha256:fake' "
            "WHERE instance='cf-eval'"
        )
        connection.commit()
    ready = dict(
        schema=1,
        state="degraded",
        revision=cobox.revision,
        configuration_default=True,
        configuration_fingerprint="sha256:fake",
    )
    request = dict(
        rev=cobox.revision,
        instance="cf-eval",
        owner="requesting-owner",
        fork=True,
        source=str(cobox.root),
    )
    # An absent optional answer must refuse rather than replay initialization.
    cobox.overrides.write_text(
        json.dumps(
            {
                "ready": {"json": ready},
                "recover check": {"exit_code": 2},
            }
        )
    )
    refused = cobox.request("POST", "/api/deployments", status=409, json=request).json()
    assert "rerun safety" in str(refused)
    refusal_record = cobox.request("GET", f"/api/attempts/{refused['attempt_id']}").json()
    refused_candidates = json.loads(refusal_record["reuse_candidates"])
    assert any(
        item["stage"] == "recover" and item["refused"] and item["relevant"]
        for item in refused_candidates
    )
    assert cobox.request("GET", "/api/deployments/cf-eval").json()["state"] == "degraded"
    cobox.overrides.write_text(json.dumps({"ready": {"json": ready}}))
    result = cobox.request("POST", "/api/deployments", status=201, json=request).json()
    assert result["action"] == "recover"
    record = cobox.request("GET", f"/api/attempts/{result['attempt_id']}").json()
    assert record["path"] == "recover" and record["reuse_complete"] == 1
    assert record["reuse_finished_at"] and record["rebuild_job_id"] is None
    assert any(
        item["stage"] == "recover" and not item["refused"] and item["uid"] == uid
        for item in json.loads(record["reuse_candidates"])
    )
    measure = cobox.request(
        "GET",
        "/api/improvement-targets",
        params={
            "start": refusal_record["received_at"],
            "end": (datetime.now(UTC) + timedelta(seconds=1)).isoformat(),
        },
    ).json()
    assert measure["measure"]["parts"]["forced_rebuilds"]["value"] == 0
    assert measure["drivers"]["avoidable_rebuilds_by_cause"]["value"] == 0
    assert result["deployment"]["uid"] == uid
    assert result["deployment"]["owner"] == "eval-run:contract"
    assert result["deployment"]["checkout_path"] == str(checkout)
    assert result["lease"]["owner"] == "requesting-owner"
    worker = result["deployment"]["deploy_unit_name"]
    refused = cobox.request("POST", "/api/deployments", status=409, json=request).json()
    assert "unfinished" in str(refused)
    assert cobox.request("GET", "/api/deployments/cf-eval").json()["deploy_unit_name"] == worker
    calls = [
        json.loads(line)["command"]
        for line in (cobox.root / "adapter-calls.jsonl").read_text().splitlines()
    ]
    assert "start" not in calls and "fixture ingest" not in calls


@pytest.mark.parametrize("unit", [None, "cobox-recorded-supervisor"])
def test_observation_preserves_discovered_stack_pid(cobox, unit):
    instance = cobox.register()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET unit_name=?,tilt_pid=4242,tilt_attached=1,"
            'stack_command=\'["tilt","up"]\' WHERE instance=?',
            (unit, instance),
        )
        connection.commit()
    for _ in range(2):
        current = cobox.request("GET", "/api/deployments/" + instance).json()
        assert current["tilt_pid"] == 4242
        if unit is None:
            assert current["supervisor_state"] == "unknown" and current["tilt_attached"]
    status = cobox.request("GET", "/api/status").json()
    current = next(row for row in status["deployments"] if row["instance"] == instance)
    assert current["tilt_pid"] == 4242


def test_protected_deployment_refuses_recovery_and_supervisor_cancel(cobox):
    from .test_contract import prepare_retarget

    prepare_retarget(cobox)
    deployment = cobox.request("GET", "/api/deployments/cf-eval").json()
    owner = deployment["owner"]
    unit = deployment["unit_name"]
    assert unit

    # Mark deployment protected in live config (reloaded without daemon restart).
    original_config = cobox.config.read_text()
    cobox.config.write_text('protected = ["cf-eval"]\n' + original_config)
    try:
        # 1. Seed a running serving supervisor job and verify cancel refuses even the owner.
        now = datetime.now(UTC).isoformat()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            connection.execute(
                "UPDATE deployment SET ready_at=? WHERE instance='cf-eval'",
                (now,),
            )
            connection.execute(
                "INSERT INTO job (id, class, owner, state, argv, cwd, env_keys, "
                "deployment_instance, detach, unit_name, created_at, admitted_at, started_at, "
                "slot_released_at) VALUES ('sup-protected', 'build', ?, 'running', '[\"true\"]', "
                "?, '[]', 'cf-eval', 1, ?, ?, ?, ?, ?)",
                (owner, str(cobox.root), unit, now, now, now, now),
            )
            connection.commit()
        refused_cancel = cobox.request(
            "POST",
            "/api/jobs/sup-protected/cancel",
            status=409,
            params={"requester": owner},
        ).json()
        assert "protected" in refused_cancel["detail"]
        assert owner in refused_cancel["detail"]
        assert "next: cobox show cf-eval" in refused_cancel["detail"]
        assert cobox.request("GET", "/api/jobs/sup-protected").json()["state"] == "running"

        # 2. Detach supervisor and verify named recovery refuses even the owner with cobox show.
        (cobox.units / (unit + ".json")).unlink(missing_ok=True)
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            connection.execute(
                "UPDATE job SET state='succeeded', finished_at=?, end_reason='supervisor_stopped' "
                "WHERE id='sup-protected'",
                (now,),
            )
            connection.execute(
                "UPDATE deployment SET deploy_unit_name=NULL, adapter_unknown=0, "
                "adapter_unknown_sources='{}', configuration_fingerprint='sha256:fake' "
                "WHERE instance='cf-eval'"
            )
            connection.commit()
        ready = dict(
            schema=1,
            state="degraded",
            revision=cobox.revision,
            configuration_default=True,
            configuration_fingerprint="sha256:fake",
        )
        cobox.overrides.write_text(json.dumps({"ready": {"json": ready}}))
        refused_recover = cobox.request(
            "POST",
            "/api/deployments",
            status=409,
            json=dict(
                rev=cobox.revision,
                instance="cf-eval",
                owner=owner,
                fork=True,
                source=str(cobox.root),
            ),
        ).json()
        detail = str(refused_recover)
        assert "protected" in detail and owner in detail
        assert "next: cobox show cf-eval" in detail
        assert "cobox deploy --instance r" not in detail
        assert "cobox destroy" not in detail
        calls = [
            json.loads(line)["command"]
            for line in (cobox.root / "adapter-calls.jsonl").read_text().splitlines()
        ]
        assert "start" not in calls
    finally:
        cobox.config.write_text(original_config)
