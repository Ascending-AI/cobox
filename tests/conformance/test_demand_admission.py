"""Black-box conformance tests for ADR 0028 demand-based admission and [classes] config."""

import json
import subprocess
import time

import pytest


def _wait_for_job(cobox, job_id, predicate, timeout=15):
    deadline = time.monotonic() + timeout
    job = None
    while time.monotonic() < deadline:
        response = cobox.client.get(f"/api/jobs/{job_id}")
        assert response.status_code == 200, response.text
        job = response.json()
        if predicate(job):
            return job
        time.sleep(0.05)
    pytest.fail(f"job {job_id} did not reach expected state: {job}\n{cobox.log_path.read_text()}")


def test_startup_burst_demand_gating_and_status_headroom_and_reservations(daemon_factory):
    with daemon_factory() as cobox:
        # Size each job to 40% of current effective RAM headroom (non-compressible, no decay):
        # at most 2 of 4 jobs fit synchronously (80% <= 100%); 2 must queue on demand.ram.
        initial_headroom = cobox.request("GET", "/api/status").json()["headroom"]
        burst_ram = min(
            int(initial_headroom["usable_ram_bytes"] * 0.45),
            max(128 * 1024**2, int(initial_headroom["effective_ram_bytes"] * 0.4)),
        )
        jobs = []
        for idx in range(4):
            job = cobox.request(
                "POST",
                "/api/jobs",
                status=201,
                json={
                    "class": "other",
                    "owner": f"owner-{idx}",
                    "argv": ["/bin/sleep", "60"],
                    "demand": {"ram_bytes": burst_ram, "cpu_cores": 1.0},
                },
            ).json()
            jobs.append(job)

        deadline = time.monotonic() + 15
        running = []
        held = []
        while time.monotonic() < deadline:
            current = [cobox.request("GET", f"/api/jobs/{j['id']}").json() for j in jobs]
            running = [j for j in current if j["state"] == "running"]
            held = [
                j
                for j in current
                if j["state"] == "queued"
                and any(h["ceiling"] == "demand.ram" for h in j["held_details"])
            ]
            if len(running) == 2 and len(held) == 2:
                break
            time.sleep(0.05)
        else:
            pytest.fail(
                f"expected 2 running and 2 held on demand.ram, got running={len(running)} "
                f"held={len(held)}: {current}"
            )

        for job in held:
            detail = next(h for h in job["held_details"] if h["ceiling"] == "demand.ram")
            assert "next:" in detail["message"]

        # GET /api/status and `cobox status` report reservations, headroom, classes, and slots.
        status = cobox.request("GET", "/api/status").json()
        assert {"reservations", "headroom", "classes", "slots"} <= status.keys()
        assert status["reservations"]["active_count"] == 2
        assert status["reservations"]["unmaterialized_ram_bytes"] > 0
        assert status["reservations"]["queue_heads"]["foreground"] in {j["id"] for j in held}
        assert status["headroom"]["usable_cpu_cores"] == pytest.approx(1000000.0)
        assert status["headroom"]["effective_ram_bytes"] < burst_ram
        assert status["headroom"]["usable_ram_bytes"] >= 0

        cli_status = cobox.cli("status").stdout
        assert "headroom" in cli_status
        assert "reservations" in cli_status

        # Releasing the 2 running jobs lets the 2 held jobs run.
        for job in running:
            cobox.request("POST", f"/api/jobs/{job['id']}/cancel")
        for job in held:
            _wait_for_job(cobox, job["id"], lambda j: j["state"] == "running")
            cobox.request("POST", f"/api/jobs/{job['id']}/cancel")


def test_slots_config_fails_fast_in_doctor_and_daemon_startup(daemon_factory):
    with daemon_factory() as cobox:
        # Clean config exposes compatibility slots projection without deprecation_warnings.
        clean_status = cobox.request("GET", "/api/status").json()
        assert "deprecation_warnings" not in clean_status
        assert clean_status["slots"]["build"] is None
        assert clean_status["slots"]["other"] is None

        cobox.stop()
        config_text = cobox.config.read_text()
        cobox.config.write_text(config_text + "\n[slots]\neval = 0\nother = 1\ncustom-slot = 2\n")

        # 1. `cobox doctor` fails config check naming [slots] and next: [classes.<name>].
        doctor_result = subprocess.run(
            ["cobox", "doctor", "--json"],
            env=cobox.env,
            cwd=cobox.root,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert doctor_result.returncode == 1, doctor_result.stdout + doctor_result.stderr
        doctor_report = json.loads(doctor_result.stdout)
        checks = {c["name"]: c for c in doctor_report["checks"]}
        assert checks["config"]["status"] == "fail"
        assert "[slots]" in checks["config"]["summary"]
        assert "[classes.<name>]" in checks["config"]["summary"]
        assert "next:" in checks["config"]["summary"]
        assert "slots" not in checks

        # 2. Starting the daemon with [slots] fails fast with a next: hint.
        log_offset = len(cobox.log_path.read_text())
        cobox.start(ready=False)
        exit_code = cobox.process.wait(timeout=15)
        assert exit_code != 0
        output = cobox.log_path.read_text()[log_offset:]
        assert "[slots]" in output
        assert "[classes.<name>]" in output
        assert "next:" in output

        # Restore clean config so fixture teardown exits cleanly.
        cobox.config.write_text(config_text)
        cobox.start()


def test_classes_config_default_priority_and_disabled_hold(daemon_factory):
    with daemon_factory() as cobox:
        cobox.stop()
        config_text = cobox.config.read_text()
        cobox.config.write_text(
            config_text
            + '\n[classes.batch]\npriority = "background"\nenabled = true\n'
            + '[classes.paused-cls]\npriority = "foreground"\nenabled = false\n'
        )
        cobox.start()

        batch_job = cobox.request(
            "POST",
            "/api/jobs",
            status=201,
            json={"class": "batch", "owner": "alice", "argv": ["/bin/true"]},
        ).json()
        assert batch_job["priority"] == "background"
        assert cobox.wait_job(batch_job["id"])["state"] == "succeeded"

        disabled_job = cobox.request(
            "POST",
            "/api/jobs",
            status=201,
            json={"class": "paused-cls", "owner": "alice", "argv": ["/bin/true"]},
        ).json()
        held = _wait_for_job(
            cobox,
            disabled_job["id"],
            lambda j: any(h["ceiling"] == "classes.paused-cls" for h in j["held_details"]),
        )
        assert held["state"] == "queued"
        assert "next:" in held["held_details"][0]["message"]
        cobox.request("POST", f"/api/jobs/{disabled_job['id']}/cancel")
