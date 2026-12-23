"""Decision evidence and durable usage are additive ledger contracts."""

import json
import sqlite3
import time
from contextlib import closing

import pytest


def test_decisions_and_unknown_usage_survive_restart(daemon_factory):
    with daemon_factory() as cobox:
        job = cobox.request(
            "POST",
            "/api/jobs",
            status=201,
            json={"class": "other", "owner": "readings", "argv": ["/bin/true"]},
        ).json()
        assert cobox.wait_job(job["id"])["state"] == "succeeded"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
                row = connection.execute(
                    "SELECT finalized, usage FROM job_usage WHERE job_id=?", (job["id"],)
                ).fetchone()
                event = connection.execute(
                    "SELECT message FROM event WHERE kind='job.launching' AND subject=?",
                    (job["id"],),
                ).fetchone()
            if row and row[0]:
                break
            time.sleep(0.05)
        else:
            pytest.fail("job accounting did not finalize")
        evidence = json.loads(event[0])
        assert evidence["outcome"] == "admitted"
        assert evidence["snapshot"]["pg_max_connections"] > 0
        assert {"readings", "ceilings", "slots", "running"} <= evidence.keys()
        usage = json.loads(row[1])
        assert usage["kind"] == "workload"
        # The fake systemd has no cgroup. Unknown is preserved, including on restart.
        assert usage["cpu_seconds"] is usage["memory_byte_seconds"] is None
        assert usage["memory_anon_peak_bytes"] is usage["memory_anon_byte_seconds"] is None
        assert usage["memory_anon_observed_seconds"] == 0
        assert usage["final_counters"] is False
        cobox.stop()
        cobox.start()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            assert (
                connection.execute(
                    "SELECT finalized, usage FROM job_usage WHERE job_id=?", (job["id"],)
                ).fetchone()
                == row
            )


def test_samples_are_explicitly_selected_without_displacing_the_audit_feed(daemon_factory):
    with daemon_factory() as cobox:
        job = cobox.request(
            "POST",
            "/api/jobs",
            status=201,
            json={"class": "other", "owner": "readings", "argv": ["/bin/true"]},
        ).json()
        cobox.wait_job(job["id"])
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            samples = cobox.request("GET", "/api/events", params={"kind": "resource.sample"}).json()
            if samples:
                break
            time.sleep(0.05)
        else:
            pytest.fail("no resource samples")
        # Use the ledger to create enough observations to bury a default audit
        # page if the API accidentally merges these independent histories.
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            sample = samples[0]
            connection.executemany(
                "INSERT INTO resource_sample(ts,subject,message) VALUES(?,?,?)",
                [(sample["ts"], sample["subject"], sample["message"])] * 60,
            )
            connection.commit()
        audit = cobox.request("GET", "/api/events").json()
        assert all(event["kind"] != "resource.sample" for event in audit)
        assert any(event["subject"] == job["id"] for event in audit)
        cli_audit = json.loads(cobox.cli("events", "--json").stdout)
        assert all(event["kind"] != "resource.sample" for event in cli_audit)
        assert any(event["subject"] == job["id"] for event in cli_audit)
        selected = cobox.request("GET", "/api/events", params={"kind": "job.launching"}).json()
        assert selected and all(event["kind"] == "job.launching" for event in selected)
        assert (
            len(
                cobox.request(
                    "GET", "/api/events", params={"kind": "resource.sample", "limit": 2}
                ).json()
            )
            == 2
        )
        assert "resource.sample" not in cobox.request("GET", "/").text

        assert cobox.request(
            "GET", "/api/events", params={"kind": "resource.sample", "sample_id": sample["id"]}
        ).json() == [sample]
        assert (
            cobox.request(
                "GET", "/api/events", params={"kind": "resource.sample", "sample_id": 999999999}
            ).json()
            == []
        )


@pytest.mark.parametrize("held", [False, True])
def test_decision_readings_refresh_between_history_rows(daemon_factory, held):
    with daemon_factory() as cobox:
        cobox.stop()
        config = cobox.config.read_text()
        if held:
            config = config.replace("load1_max = 1000000", "load1_max = -1")
        cobox.config.write_text(
            config + "\n[readings]\ninterval_seconds = 1\npersist_interval_seconds = 300\n"
        )
        cobox.start()
        previous = []
        stable_since = time.monotonic()
        deadline = stable_since + 15
        while time.monotonic() < deadline:
            samples = cobox.request("GET", "/api/events", params={"kind": "resource.sample"}).json()
            if samples != previous:
                previous = samples
                stable_since = time.monotonic()
            if samples and time.monotonic() - stable_since >= 3:
                break
            time.sleep(0.05)
        else:
            pytest.fail("diagnostic history did not settle between coarse rows")

        sample = samples[0]
        job = cobox.request(
            "POST",
            "/api/jobs",
            status=201,
            json={"class": "other", "owner": "readings", "argv": ["/bin/true"]},
        ).json()
        kind = "job.held" if held else "job.launching"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            events = cobox.request("GET", "/api/events", params={"kind": kind}).json()
            event = next((event for event in events if event["subject"] == job["id"]), None)
            if event:
                break
            time.sleep(0.05)
        else:
            pytest.fail("job did not record its decision")
        evidence = json.loads(event["message"])["readings"]
        assert evidence["sample_id"] == sample["id"]
        assert evidence["observed_at"] > json.loads(sample["message"])["observed_at"]
        assert evidence["box"] is not None
        assert cobox.request(
            "GET", "/api/events", params={"kind": "resource.sample", "sample_id": sample["id"]}
        ).json() == [sample]


def test_shared_placeholder_usage_has_an_explicit_kind(daemon_factory):
    with daemon_factory() as cobox:
        job = cobox.request(
            "POST",
            "/api/jobs",
            status=201,
            json={
                "class": "other",
                "owner": "plain-owner",
                "argv": ["/bin/sh", "-c", "true", "cobox-shared-hold", "0", "local-job"],
            },
        ).json()
        assert cobox.wait_job(job["id"])["state"] == "succeeded"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
                row = connection.execute(
                    "SELECT usage FROM job_usage WHERE job_id=? AND finalized=1", (job["id"],)
                ).fetchone()
            if row:
                assert json.loads(row[0])["kind"] == "shared_hold"
                break
            time.sleep(0.05)
        else:
            pytest.fail("placeholder accounting did not finalize")


def test_admission_inputs_are_bounded_named_and_survive_restart(daemon_factory):
    with daemon_factory() as cobox:
        job = cobox.request(
            "POST",
            "/api/jobs",
            status=201,
            json={"class": "other", "owner": "replay", "argv": ["/bin/true"]},
        ).json()
        assert cobox.wait_job(job["id"])["state"] == "succeeded"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
                rows = connection.execute(
                    "SELECT r.id, r.kind, i.message, r.outcome, r.context FROM decision_record r "
                    "JOIN decision_input i ON i.id=r.input_id ORDER BY r.id"
                ).fetchall()
            admissions = [row for row in rows if row[1] == "admission"]
            if admissions:
                break
            time.sleep(0.05)
        else:
            pytest.fail("admission inputs were not recorded")
        _, _, payload, outcome, context = admissions[0]
        inputs = json.loads(payload)
        details = json.loads(context)
        assert details["queue_ids"] == [job["id"]]
        inputs.update({key: value for key, value in details.items() if key != "queue_ids"})
        assert json.loads(outcome)["admitted"] == [job["id"]]
        assert inputs["schema"] == 4
        assert {
            "queued",
            "active_jobs",
            "pressure",
            "classes",
            "tier_queue_epochs",
            "previous_queue_heads",
            "box_usable_ram_bytes",
            "clock",
            "running",
            "slots",
            "ceilings",
            "readings",
            "config_version",
            "revision",
            "decision_digest",
            "queue_epochs",
        } <= inputs.keys()
        queued_entry = inputs["queued"][0]
        assert queued_entry["id"] == job["id"]
        assert queued_entry["owner"] == "replay"
        assert queued_entry["job_class"] == "other"
        assert queued_entry["position"] == 0
        assert queued_entry["priority"] == "foreground"
        assert queued_entry["created_at"] == job["created_at"]
        assert queued_entry["demand_source"] == "default"
        assert queued_entry["demand"] == job["demand"]
        assert queued_entry["demand"]["ram_bytes"] > 0
        assert queued_entry["demand"]["cpu_cores"] > 0
        assert {"cpu_some10", "memory_some10", "io_some10"} == set(inputs["pressure"])
        assert inputs["classes"]["other"] == {"priority": "foreground", "enabled": True}
        assert inputs["classes"]["ingest"]["priority"] == "foreground"
        assert {"foreground", "background"} <= set(inputs["tier_queue_epochs"])
        assert inputs["previous_queue_heads"] == {}
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            assert (
                connection.execute(
                    "SELECT COUNT(DISTINCT input_id) FROM decision_record r "
                    "JOIN decision_input i ON i.id=r.input_id "
                    "WHERE json_extract(i.message, '$.decision_tick')=?",
                    (inputs["decision_tick"],),
                ).fetchone()[0]
                == 1
            )
            assert connection.execute(
                "SELECT started_at FROM decision_recording_state WHERE id=1"
            ).fetchone()[0]
        assert len(inputs["config_version"]) == len(inputs["decision_digest"]) == 64
        assert len(payload.encode()) <= 256 * 1024
        assert "argv" not in payload and "env" not in inputs
        assert "box" not in inputs["readings"]
        cobox.stop()
        cobox.start()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            assert connection.execute(
                "SELECT kind, outcome FROM decision_record WHERE id=?", (admissions[0][0],)
            ).fetchone() == ("admission", outcome)


def test_explicit_demand_freeze_oversized_fail_fast_and_zero_flip_self_replay(daemon_factory):
    import subprocess
    import sys
    from pathlib import Path

    with daemon_factory() as cobox:
        # 1. Oversized explicit --demand fails fast on both HTTP (400) and CLI (non-zero)
        #    and never enqueues a job.
        oversized_http = cobox.request(
            "POST",
            "/api/jobs",
            status=400,
            json={
                "class": "other",
                "owner": "demand-test",
                "argv": ["/bin/true"],
                "demand": {"ram_bytes": 1024**5, "cpu_cores": 1.0},
            },
        )
        assert "ram_bytes" in oversized_http.json()["detail"]
        assert "next:" in oversized_http.json()["detail"]

        oversized_cli = cobox.cli(
            "run",
            "--class",
            "other",
            "--detach",
            "--demand",
            "ram=1000TiB,cpu=1",
            "--",
            "/bin/true",
            code=1,
        )
        assert "next:" in oversized_cli.stderr
        assert cobox.request("GET", "/api/jobs").json() == []

        # 2. Valid explicit --demand + --background freezes onto the job and schema 4 recording.
        submitted = json.loads(
            cobox.cli(
                "--json",
                "run",
                "--class",
                "other",
                "--detach",
                "--demand",
                "ram=256MiB,cpu=0.5",
                "--background",
                "--",
                "/bin/true",
            ).stdout
        )
        assert submitted["demand"] == {"ram_bytes": 256 * 1024**2, "cpu_cores": 0.5}
        assert submitted["demand_source"] == "explicit"
        assert submitted["priority"] == "background"
        assert cobox.wait_job(submitted["id"])["state"] == "succeeded"

        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
                rows = connection.execute(
                    "SELECT r.kind, i.message FROM decision_record r "
                    "JOIN decision_input i ON i.id = r.input_id"
                ).fetchall()
            if any(kind == "admission" for kind, _ in rows):
                break
            time.sleep(0.05)
        else:
            pytest.fail("schema 4 admission decision was not recorded")
        selection_inputs = json.loads(next(msg for kind, msg in rows if kind == "admission"))
        assert selection_inputs["schema"] == 4
        assert selection_inputs["queued"][0]["demand"] == {
            "ram_bytes": 256 * 1024**2,
            "cpu_cores": 0.5,
        }
        assert selection_inputs["queued"][0]["demand_source"] == "explicit"
        assert selection_inputs["queued"][0]["priority"] == "background"

        # 3. Black-box zero-flip self-replay via scripts/replay.py --self (no cobox imports).
        # Stop the daemon first so the background decision writer drains every record cleanly.
        cobox.stop()
        repo_root = Path(__file__).resolve().parents[2]
        report_path = cobox.root / "self-replay.json"
        replay_proc = subprocess.run(
            [
                sys.executable,
                str(repo_root / "scripts" / "replay.py"),
                str(cobox.state / "cobox.db"),
                "--self",
                "--output",
                str(report_path),
            ],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert replay_proc.returncode == 0, replay_proc.stderr or replay_proc.stdout
        report = json.loads(report_path.read_text())
        assert report["self_replay"], report
        for sub in report["self_replay"]:
            assert sub["flips"] == 0, sub
            assert sub["compared_flips"] == 0, sub
            assert sub["guardrails"]["status"] == "pass", sub
        for kind, stats in report["coverage"].items():
            assert stats["coverage"] == 1.0, (kind, stats)
            assert stats["fidelity"] == 1.0, (kind, stats)
