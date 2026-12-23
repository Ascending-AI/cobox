"""Attempts and receipts are public contracts; this suite never imports Cobox."""

import json
import os
import re
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest


@pytest.mark.parametrize("with_command", [False, True])
def test_terminal_resume_operation_closes_deploy_ladder_attempt(cobox, with_command):
    registered = cobox.request(
        "POST",
        "/api/deployments/register",
        status=201,
        json={"instance": "cf-probe", "checkout": str(cobox.root), "owner": "contract"},
    ).json()
    cobox.stop()
    verdict = "readiness ceiling expired"
    command = "cobox show cf-probe"
    if with_command:
        command = "cobox resume cf-probe"
        verdict += f"; next: {command}"
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET uid='resume-incarnation',state='stopping',"
            "notes='resume requested',readiness_failure=? WHERE instance='cf-probe'",
            (verdict,),
        )
        connection.execute(
            "INSERT INTO lifecycle_operation "
            "(id,action,scope,instance,payload,state,unit_name,log_path,"
            "created_at,finished_at,error) "
            "VALUES ('resume','resume','deployment:cf-probe','cf-probe','{}','failed',"
            "'resume-unit','/missing','2026-01-01T00:00:00Z','2026-01-01T00:00:01Z',?)",
            (verdict,),
        )
        connection.execute(
            "INSERT INTO attempt (id,kind,owner,target,path,instance,deployment_uid,operation_id,"
            "received_at,responded_at,recorder_pid,recorder_start,recorder_boot) "
            "SELECT 'deploy-resume','deploy',owner,target,'resume','cf-probe','resume-incarnation',"
            "'resume',received_at,responded_at,recorder_pid,recorder_start,recorder_boot "
            "FROM attempt WHERE id=?",
            (registered["attempt_id"],),
        )
        connection.commit()
    cobox.start()
    record = cobox.request("GET", "/api/attempts/deploy-resume").json()
    assert record["outcome"] == "failed" and record["finished_at"]
    assert record["reason"] == verdict and record["next_command"] == command


@pytest.mark.parametrize(
    "reason,outcome,next_command",
    [
        ("cancelled by request", "cancelled", "cobox job show {job_id}"),
        ("readiness ceiling expired", "failed", "cobox job show {job_id}"),
        (
            "readiness ceiling expired; next: cobox fixture resume {fixture_id}",
            "failed",
            "cobox fixture resume {fixture_id}",
        ),
        (
            "readiness ceiling expired; next: cobox fixture resume {fixture_id}; "
            "job stop refused or failed: systemctl failed; next: inspect systemd",
            "failed",
            "cobox fixture resume {fixture_id}",
        ),
    ],
)
def test_fixture_worker_stop_reason_defines_attempt_outcome(cobox, reason, outcome, next_command):
    source = cobox.recipe_source()
    result = cobox.request(
        "POST",
        "/api/fixtures/build",
        status=201,
        json={"recipe": "tiny", "rev": "HEAD", "source": str(source), "owner": "contract"},
    ).json()
    reason = reason.format(fixture_id=result["fixture"]["id"])
    next_command = next_command.format(
        fixture_id=result["fixture"]["id"], job_id=result["job"]["id"]
    )
    # The disabled ingestion slot leaves the worker queued. Persist the terminal
    # evidence that recovery reads, without constructing a fixture.
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE job SET state='cancelled',finished_at=created_at,error=? WHERE id=?",
            (reason, result["job"]["id"]),
        )
        connection.commit()
    cobox.start()
    record = cobox.request("GET", f"/api/attempts/{result['attempt_id']}").json()
    assert record["outcome"] == outcome and record["finished_at"]
    assert reason in record["reason"] and record["fixture_id"] == result["fixture"]["id"]
    assert record["next_command"] == next_command


def assert_receipt(value):
    assert re.fullmatch(
        r"Time: cobox \d+\.\d{3}s; application \d+\.\d{3}s; elapsed \d+\.\d{3}s(?: so far)?",
        value,
    ), value


def test_success_refusal_and_validation_return_durable_ids(cobox):
    responses = [
        cobox.request(
            "POST",
            "/api/deployments/register",
            status=201,
            json={"instance": "cf-probe", "checkout": str(cobox.root), "owner": "contract"},
        ),
        cobox.request(
            "POST", "/api/jobs", status=409, json={"class": "no-such-class", "argv": ["true"]}
        ),
        cobox.request("POST", "/api/jobs", status=422, json={"class": "eval"}),
    ]
    for response in responses:
        value = response.json()
        attempt_id = value["attempt_id"]
        assert re.fullmatch("[0-9a-f]{32}", attempt_id)
        assert response.headers["Cobox-Attempt-Id"] == attempt_id
        assert response.headers["Cobox-Time-Receipt"] == value["time_receipt"]
        assert_receipt(value["time_receipt"])
        record = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
        assert record["outcome"] == ("succeeded" if response.status_code == 201 else "refused")
        assert record["finished_at"]
        assert_receipt(record["time_receipt"])
        assert "so far" not in record["time_receipt"]
        if response.status_code != 201:
            assert record["reason"] and record["next_command"]
            assert record["path"] == "refused"
        if response.status_code == 422:
            assert record["next_command"] == "cobox --help"
            assert record["next_command_fallback"] == 1
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            assert connection.execute(
                "SELECT COUNT(*) FROM attempt WHERE id=?", (attempt_id,)
            ).fetchone() == (1,)


def test_cli_receipt_in_text_json_and_errors(cobox):
    text = cobox.cli("lease", "missing", "--owner", "contract", code=1)
    lines = [line for line in text.stderr.splitlines() if "; Time: " in line]
    assert len(lines) == 1
    assert_receipt(lines[0].partition("; ")[2])
    output = cobox.cli("--json", "lease", "missing", "--owner", "contract", code=1)
    value = json.loads(output.stdout)
    assert value["attempt_id"]
    assert_receipt(value["time_receipt"])
    assert "Time: " not in output.stderr
    cobox.register()
    value = json.loads(cobox.cli("--json", "lease", "cf-probe", "--owner", "contract").stdout)
    assert value["attempt_id"] and value["id"]
    assert_receipt(value["time_receipt"])


def test_cli_json_job_failure_is_one_object_with_a_final_receipt(cobox):
    result = cobox.cli(
        "--json",
        "run",
        "--class",
        "other",
        "--owner",
        "attempt-contract",
        "--",
        "/bin/sh",
        "-c",
        "printf job-output; exit 7",
        code=7,
    )
    value = json.loads(result.stdout)
    assert value["exit_code"] == 7 and value["state"] == "failed"
    assert value["reason_code"] == "command_exit" and value["next_command"]
    assert_receipt(value["time_receipt"])
    assert "so far" not in value["time_receipt"]

    record = cobox.request("GET", f"/api/attempts/{value['attempt_id']}").json()
    assert record["reason_code"] == "command_exit"
    assert record["next_command_fallback"] == 1
    answer = cobox.request(
        "GET",
        "/api/improvement-targets",
        params={"start": record["received_at"], "end": "9999-12-31T23:59:59Z"},
    ).json()
    assert answer["guardrails"]["unactionable_failures"]["known_value"] == 1
    assert (
        "guidance:submit_job:next_command"
        not in answer["evaluations"]["unactionable_failures"]["causes"]
    )
    assert answer["targets"] == []


def test_job_attempt_finishes_after_daemon_restart(cobox):
    value = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "eval",
            "owner": "attempt-contract",
            "argv": ["/bin/sh", "-c", "exit 7"],
            "detach": True,
        },
    ).json()
    assert value["attempt_id"]
    cobox.stop()
    cobox.start()
    assert cobox.wait_job(value["id"])["state"] == "failed"
    record = cobox.request("GET", f"/api/attempts/{value['attempt_id']}").json()
    assert record["outcome"] == "failed" and record["exit_code"] == 7
    assert record["reason_code"] == "command_exit" and record["next_command"]
    assert record["jobs"] == [value["id"]]
    assert record["elapsed_seconds"] >= record["application_seconds"] >= 0
    assert (
        abs(record["cobox_seconds"] + record["application_seconds"] - record["elapsed_seconds"])
        < 0.001
    )
    assert_receipt(record["time_receipt"])


def test_heartbeat_keeps_lease_live_without_recording_an_attempt(cobox):
    cobox.register()
    lease = cobox.request(
        "POST",
        "/api/deployments/cf-probe/lease",
        status=201,
        json={"owner": "contract", "ttl": "1h"},
    ).json()
    cobox.request("GET", f"/api/attempts/{lease['attempt_id']}")
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        before = connection.execute("SELECT COUNT(*) FROM attempt").fetchone()[0]
    for _ in range(3):
        response = cobox.request("POST", f"/api/leases/{lease['id']}/heartbeat")
        assert response.json()["status"] == "active"
        assert "Cobox-Attempt-Id" not in response.headers
    refused = cobox.request("POST", "/api/leases/missing/heartbeat", status=409)
    assert "Cobox-Attempt-Id" not in refused.headers
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        assert connection.execute("SELECT COUNT(*) FROM attempt").fetchone()[0] == before


def test_contended_recording_keeps_finished_calls_and_queries_queued_ids(cobox):
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=4) as pool:
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as locked:
            locked.execute("BEGIN IMMEDIATE")

            # Validation runs before JobManager, whose admission lock may
            # legitimately wait for the ledger independently of recording.
            def refuse(_index):
                response = cobox.request("POST", "/api/jobs", status=422, json={"class": "eval"})
                assert (
                    response.json()["time_receipt"] == "Time: pending; attempt recording is queued"
                )
                assert response.headers["Cobox-Time-Receipt"] == response.json()["time_receipt"]
                return response.json()["attempt_id"]

            ids = list(pool.map(refuse, range(32)))
            # A read may wait for recording, but cannot call this queued id unknown.
            pending_read = pool.submit(cobox.request, "GET", f"/api/attempts/{ids[0]}", timeout=10)
            locked.rollback()
        assert pending_read.result(timeout=15).json()["outcome"] == "refused"
    assert len(set(ids)) == 32
    for attempt_id in ids:
        record = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
        assert record["outcome"] == "refused" and record["finished_at"]
        assert record["reason"] and record["next_command"]
        assert record["timing_complete"] and "so far" not in record["time_receipt"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        assert connection.execute("SELECT COUNT(*) FROM attempt").fetchone()[0] == len(ids)


def test_attempt_read_returns_saved_record_while_writer_is_blocked(cobox):
    registered = cobox.request(
        "POST",
        "/api/deployments/register",
        status=201,
        json={"instance": "cf-probe", "checkout": str(cobox.root), "owner": "contract"},
    ).json()
    path = "/api/attempts/" + registered["attempt_id"]
    saved = cobox.request("GET", path).json()
    assert saved["finished_at"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as locked:
        locked.execute("BEGIN IMMEDIATE")
        response = cobox.client.post("/api/jobs", json={"class": "eval"})
        assert response.status_code == 422
        assert response.json()["time_receipt"] == "Time: pending; attempt recording is queued"
        started = time.monotonic()
        assert cobox.request("GET", path).json() == saved
        assert time.monotonic() - started < 2.5
        locked.rollback()


def wait_diagnose(cobox, attempt_id):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        value = cobox.request("GET", f"/api/attempts/{attempt_id}/diagnose").json()
        if value.get("status") not in {None, "running"}:
            return value
        time.sleep(0.025)
    raise AssertionError(value)


def test_failed_job_has_steps_bounded_log_and_opaque_diagnose(cobox):
    cobox.stop()
    cobox.config.write_text(
        cobox.config.read_text() + "\n[recording]\nlog_max_bytes = 37\ndiagnose_max_bytes = 19\n"
    )
    cobox.overrides.write_text(json.dumps({"diagnose": {"stdout": "opaque failure " * 100}}))
    cobox.start()
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "other",
            "owner": "details-contract",
            "argv": [
                "/bin/sh",
                "-c",
                "printf head!; yes output | head -c 200000; printf final!; exit 7",
            ],
            "detach": True,
        },
    ).json()
    assert cobox.wait_job(job["id"])["state"] == "failed"
    captured = wait_diagnose(cobox, job["attempt_id"])
    assert captured["status"] == "captured" and captured["truncated"]
    assert captured["answer"] == ("opaque failure " * 100)[:19]
    path = f"/api/attempts/{job['attempt_id']}"
    record = cobox.request("GET", path).json()
    assert record["outcome"] == "failed" and record["reason_code"] == "command_exit"
    assert record["steps"] and {s["scope"] for s in record["steps"]} == {"cobox", "adapter"}
    assert all(s["elapsed_seconds"] >= 0 for s in record["steps"])
    log = cobox.request("GET", path + "/logs/" + job["id"]).text
    assert len(log.encode()) == 37 and log.startswith("head!") and log.endswith("final!")
    assert "[... log trimmed ...]" in log
    # Sparse trimming bounds allocated bytes; logical offsets stay stable for appenders.
    deadline = time.monotonic() + 40
    log_path = Path(job["log_path"])
    while log_path.stat().st_blocks * 512 > 37 + 2 * os.statvfs(log_path).f_bsize:
        assert time.monotonic() < deadline
        time.sleep(0.05)
    cobox.request("GET", path + "/logs/missing", status=404)
    cobox.stop()
    cobox.start()
    assert wait_diagnose(cobox, job["attempt_id"]) == captured


def test_optional_diagnose_absence_is_normal(cobox):
    cobox.overrides.write_text(json.dumps({"diagnose": {"exit_code": 2}}))
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "other",
            "argv": ["false"],
            "detach": True,
        },
    ).json()
    cobox.wait_job(job["id"])
    value = wait_diagnose(cobox, job["attempt_id"])
    assert value["status"] == "unavailable" and value["answer"] is None
    assert cobox.request("GET", f"/api/attempts/{job['attempt_id']}").json()["outcome"] == "failed"


def test_retention_removes_detail_and_preserves_final_record(cobox):
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "other",
            "argv": ["/bin/echo", "expired-output"],
            "detach": True,
        },
    ).json()
    assert cobox.wait_job(job["id"])["state"] == "succeeded"
    path = f"/api/attempts/{job['attempt_id']}"
    record = cobox.request("GET", path).json()
    assert record["steps"]
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE attempt SET received_at='2020-01-01T00:00:00Z', "
            "finished_at='2020-01-01T00:01:00Z' WHERE id=?",
            (job["attempt_id"],),
        )
        connection.execute(
            "UPDATE job SET finished_at='2020-01-01T00:01:00Z' WHERE id=?", (job["id"],)
        )
        connection.commit()
    cobox.start()
    deadline = time.monotonic() + 10
    while True:
        retained = cobox.request("GET", path).json()
        if retained["detail"]["expired_at"]:
            break
        assert time.monotonic() < deadline
        time.sleep(0.025)
    assert retained["outcome"] == record["outcome"] and retained["id"] == record["id"]
    assert retained["steps"] == []
    assert not Path(job["log_path"]).exists()
    assert cobox.request("GET", path + "/logs/" + job["id"]).text == ""
    assert cobox.request("GET", path + "/diagnose").json()["status"] == "expired"


def test_attached_job_captures_from_its_checkout_instead_of_the_repository(cobox):
    import shutil

    checkout = cobox.root / "job-checkout"
    checkout.mkdir()
    for name in ("cobox.yaml", "adapter.py"):
        shutil.copy2(cobox.root / name, checkout / name)
    cobox.overrides.write_text(json.dumps({"diagnose": {"echo_argv": True}}))
    cobox.request(
        "POST",
        "/api/deployments/register",
        status=201,
        json={
            "instance": "cf-probe",
            "checkout": str(checkout),
            "owner": "details-contract",
        },
    )
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "other",
            "argv": ["false"],
            "deployment_instance": "cf-probe",
            "detach": True,
        },
    ).json()
    assert cobox.wait_job(job["id"])["state"] == "failed"
    captured = wait_diagnose(cobox, job["attempt_id"])
    assert captured["status"] == "captured"
    assert json.loads(captured["answer"])["cwd"] == str(checkout)


def test_background_child_does_not_keep_job_or_slot_open(cobox):
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "other",
            "owner": "background-contract",
            "detach": True,
            "argv": ["/bin/sh", "-c", "sleep 30 & printf main-finished; exit 0"],
        },
    ).json()
    ended = cobox.wait_job(job["id"])
    assert ended["state"] == "succeeded" and ended["exit_code"] == 0
    assert not ended["slot_holding"]
    assert cobox.request("GET", f"/api/jobs/{job['id']}/log").text == "main-finished"


@pytest.mark.parametrize("external", [False, True])
def test_cli_stop_returns_failure_or_cancel_status(cobox, external):
    import signal
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(
            cobox.cli,
            "--json",
            "run",
            "--class",
            "other",
            "--owner",
            "cli-stop-contract",
            "--",
            "sleep",
            "60",
            code=15 if external else 130,
        )
        deadline = time.monotonic() + 15
        while True:
            jobs = cobox.request("GET", "/api/jobs").json()
            job = next((j for j in jobs if j["owner"] == "cli-stop-contract" and j["pid"]), None)
            if job:
                break
            assert time.monotonic() < deadline
            time.sleep(0.05)
        if external:
            os.killpg(job["pid"], signal.SIGTERM)
        else:
            cobox.request("POST", f"/api/jobs/{job['id']}/cancel")
        ended = json.loads(result.result(timeout=20).stdout)
    assert ended["state"] == ("failed" if external else "cancelled")
    assert ended["end_reason"] == ("stopped_externally" if external else "stopped_by_cobox")


def test_log_cursor_reads_retained_bytes_once(cobox):
    cobox.stop()
    cobox.config.write_text(cobox.config.read_text() + "\n[recording]\nlog_max_bytes = 4096\n")
    cobox.start()
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "other",
            "argv": [
                "sh",
                "-c",
                'printf HEAD; head -c 100000 /dev/zero | tr "\\000" x; printf END',
            ],
            "detach": True,
        },
    ).json()
    assert cobox.wait_job(job["id"])["state"] == "succeeded"
    for path in (
        f"/api/jobs/{job['id']}/log",
        f"/api/attempts/{job['attempt_id']}/logs/{job['id']}",
    ):
        first = cobox.request("GET", path, params={"since": 0, "tail": 0})
        assert len(first.content) == 4096
        assert first.text.startswith("HEAD") and first.text.endswith("END")
        assert first.text.count("[... log trimmed ...]") == 1
        assert first.headers["Cobox-Log-Trimmed"] == "true"
        assert int(first.headers["Cobox-Log-Offset"]) == 100007
        second = cobox.request("GET", path, params={"since": 100007})
        assert not second.content and second.headers["Cobox-Log-Trimmed"] == "false"
        assert second.headers["Cobox-Log-Offset"] == "100007"
        cobox.request("GET", path, params={"since": -1}, status=422)


@pytest.mark.parametrize("code,external", [(137, True), (143, False)])
def test_exit_137_is_external_and_143_is_application(cobox, code, external):
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={"class": "other", "argv": ["sh", "-c", f"exit {code}"], "detach": True},
    ).json()
    ended = cobox.wait_job(job["id"])
    assert ended["state"] == "failed" and ended["exit_code"] == code
    assert ended["end_reason"] == ("stopped_externally" if external else None)
    deadline = time.monotonic() + 10
    while True:
        record = cobox.request("GET", f"/api/attempts/{job['attempt_id']}").json()
        if record["finished_at"]:
            break
        assert time.monotonic() < deadline
        time.sleep(0.025)
    assert record["outcome"] == ("interrupted" if external else "failed")
    assert record["reason_code"] == ("stopped_externally" if external else "command_exit")


@pytest.mark.parametrize("action", ["destroy", "pause", "resume"])
@pytest.mark.parametrize("changed", [False, True])
def test_lifecycle_diagnose_uses_recorded_source_uid(cobox, action, changed):
    cobox.register()
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET uid=? WHERE instance='cf-probe'",
            ("replacement" if changed else "source-uid",),
        )
        connection.execute(
            "INSERT INTO attempt(id,kind,owner,target,received_at,finished_at,outcome,"
            "instance,operation_id,recorder_pid,recorder_start,recorder_boot) "
            "VALUES ('lifecycle-probe',?,'contract','{}',strftime('%Y-%m-%dT%H:%M:%fZ','now'),"
            "strftime('%Y-%m-%dT%H:%M:%fZ','now'),'failed','cf-probe','failed-operation',1,'dead','dead')",
            (action,),
        )
        connection.execute(
            "INSERT INTO attempt_detail(attempt_id,checkout,instance,deployment_uid) "
            "VALUES ('lifecycle-probe',?,'cf-probe','source-uid')",
            (str(cobox.root),),
        )
        connection.commit()
    cobox.start()
    diagnosed = wait_diagnose(cobox, "lifecycle-probe")
    assert diagnosed["status"] == ("skipped" if changed else "captured")
    record = cobox.request("GET", "/api/attempts/lifecycle-probe").json()
    assert record["deployment_uid"] is None and record["outcome"] == "failed"


def test_attempt_read_during_recording_stall_is_retryable(cobox):
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("BEGIN IMMEDIATE")
        result = cobox.request("POST", "/api/jobs", status=422, json={"class": "eval"}).json()
        path = f"/api/attempts/{result['attempt_id']}"
        response = cobox.request("GET", path, status=503)
        assert f"retry GET {path}" in response.json()["detail"]
        connection.rollback()
    record = cobox.request("GET", path).json()
    assert record["outcome"] == "refused"
    cobox.request("GET", "/api/attempts/no-such-attempt", status=404)
