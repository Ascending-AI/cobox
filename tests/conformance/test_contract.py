"""Portable CLI/HTTP contracts used by application dev scripts and eval servers."""

from __future__ import annotations

import json
import os
import re
import shlex
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

# Persisted ledger format, deliberately independent of the implementation's migration list.
LEDGER_VERSION = 1
REVISION = "1" * 40


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
@pytest.mark.parametrize("phase", ["destroy", "deploy"])
def test_interrupted_cli_wait_contract(cobox, signum, phase):
    version = cobox.request("GET", "/api/version").json()
    polling = threading.Event()
    requests = []
    operation = {
        "id": "durable-operation",
        "action": "destroy",
        "instance": "cf-wait",
        "state": "running",
    }
    deployment = {"instance": "cf-wait", "state": "starting"}

    class Handler(BaseHTTPRequestHandler):
        def respond(self, value, status=200):
            body = json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            requests.append(("GET", self.path))
            if self.path == "/api/version":
                self.respond(version)
            else:
                self.respond(operation if phase == "destroy" else deployment)
                polling.set()

        def do_DELETE(self):
            requests.append(("DELETE", self.path))
            self.respond({"operation": operation}, 202)

        def do_POST(self):
            requests.append(("POST", self.path))
            self.rfile.read(int(self.headers["Content-Length"]))
            self.respond({"deployment": deployment}, 201)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.05), daemon=True)
    thread.start()
    args = (
        ["destroy", "cf-wait", "--keep-data"]
        if phase == "destroy"
        else ["deploy", "--rev", cobox.revision, "--fork"]
    )
    process = subprocess.Popen(
        ["cobox", *args],
        env=cobox.env | {"COBOX_URL": f"http://127.0.0.1:{server.server_port}", "NO_PROXY": "*"},
        cwd=cobox.root,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert polling.wait(timeout=10), "CLI did not reach its accepted-work wait"
        process.send_signal(signum)
        stdout, stderr = process.communicate(timeout=5)
        assert process.returncode == 128 + signum
        assert stdout == ""
        assert len(stderr.splitlines()) == 1
        assert "Traceback" not in stderr
        assert f"{phase} cf-wait" in stderr
        assert "continues in the daemon" in stderr
        assert ("rerun the same command" in stderr) == (phase == "destroy")
        assert "cobox show cf-wait" in stderr and "cobox events" in stderr
        if phase == "destroy":
            assert operation["id"] in stderr
        mutations = [request for request in requests if request[0] != "GET"]
        assert mutations == [
            ("DELETE", "/api/deployments/cf-wait?keep_data=true&requester=conformance")
            if phase == "destroy"
            else ("POST", "/api/deployments")
        ]
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def assert_fields(value, fields):
    for key, kind in fields.items():
        assert key in value, f"missing {key}: {value}"
        assert isinstance(value[key], kind), f"invalid {key}: {value[key]!r}"


def assert_deployment(value, cobox):
    assert_fields(
        value,
        {
            "instance": str,
            "state": str,
            "kind": str,
            "owner": str,
            "checkout_path": str,
            "revision": (str, type(None)),
            "ingress_url": str,
            "build_mode": str,
            "fixture_id": (str, type(None)),
            "fixture_receipt": (str, type(None)),
            "leases": list,
            "held": bool,
            "protected": bool,
            "legacy": bool,
            "databases": dict,
            "ports": dict,
        },
    )
    assert value["instance"] == "cf-probe"
    assert value["kind"] == "registered"
    assert value["owner"] == "eval-contract"
    assert value["checkout_path"] == str(cobox.root)
    assert value["build_mode"] == "release"
    assert value["ingress_url"] == "http://cf-probe.test:8088"
    assert value["shared_ingress_url"] == "http://127.0.0.1:8088"
    assert value["revision"] is None
    assert value["fixture_id"] is None
    assert value["fixture_receipt"] is None


def deploy(cobox, *, instance="cf-eval", checkout=None):
    # Only the scheduling response is under test; the systemd shim never runs a build.
    return cobox.request(
        "POST",
        "/api/deployments",
        status=201,
        json={
            "rev": cobox.revision,
            "instance": instance,
            "owner": "eval-run:contract",
            "ttl": "2h",
            **({"checkout": str(checkout)} if checkout else {"fork": True}),
            "source": str(cobox.root),
        },
    ).json()


def test_same_name_deploy_refusal_names_destroy(cobox):
    row = deploy(cobox)["deployment"]
    response = cobox.request(
        "POST",
        "/api/deployments",
        status=409,
        json={
            "rev": cobox.revision,
            "instance": row["instance"],
            "owner": "contract",
            "checkout": row["checkout_path"],
        },
    )
    assert f"next: cobox destroy {row['instance']}" in response.json()["detail"]


def test_deploy_refuses_a_checkout_held_by_another_live_row(cobox):
    first = deploy(cobox)["deployment"]
    assert first["state"] == "starting"

    response = cobox.request(
        "POST",
        "/api/deployments",
        status=409,
        json=dict(
            rev=cobox.revision,
            instance="cf-two",
            checkout=first["checkout_path"],
            owner="conformance",
            ttl="1h",
        ),
    )

    reason = response.json()["detail"]
    assert "cf-eval" in reason and "checkout" in reason
    assert "next:" in reason and "--fork" in reason and "separate checkout" in reason
    cobox.request("GET", "/api/deployments/cf-two", status=404)
    assert cobox.request("GET", "/api/deployments/cf-eval").json()["uid"] == first["uid"]


def test_empty_startup_migrates_and_restart_preserves_state(daemon_factory):
    with daemon_factory(fresh_state=True) as cobox:
        database = cobox.state / "cobox.db"
        with closing(sqlite3.connect(database)) as connection:
            assert connection.execute("PRAGMA user_version").fetchone() == (LEDGER_VERSION,)
            minimum = connection.execute(
                "SELECT minimum_reader_version FROM schema_compatibility WHERE id=1"
            ).fetchone()[0]
            assert minimum == 1
            assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        cobox.register()
        cobox.stop()
        cobox.start()
        assert_deployment(json.loads(cobox.cli("show", "cf-probe", "--json").stdout), cobox)
        assert (cobox.root / "daemon.lock").read_text().strip() == str(cobox.process.pid)


@pytest.mark.parametrize("qdrant", [None, {"alias_prefix": "fake_cf_eval_", "collections": []}])
def test_verification_refusal_preserves_promotion_failure_event_contract(daemon_factory, qdrant):
    with daemon_factory(allow_qdrant=qdrant is not None) as cobox:
        deploy(cobox)
        overrides = json.loads(cobox.overrides.read_text())
        overrides["ready"]["json"]["qdrant_url"] = "http://shared-qdrant:6333"
        cobox.overrides.write_text(json.dumps(overrides))
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            connection.execute(
                "UPDATE deployment SET state='degraded', fixture_id='cf-fixture', "
                "fixture_verification='failed', fixture_verification_reason=?, qdrant=?, "
                "target_identity='fake:abc', target_migrations_tree='MISSING' "
                "WHERE instance='cf-eval'",
                (
                    "expected 154, got 0",
                    json.dumps(qdrant) if qdrant is not None else None,
                ),
            )
            connection.commit()
        response = cobox.request(
            "POST",
            "/api/deployments/cf-eval/lease",
            status=409,
            json={"owner": "refused-caller", "ttl": "1h"},
        )
        assert "expected 154, got 0" in response.json()["detail"]
        events = {
            event["kind"]: event["message"]
            for event in cobox.request("GET", "/api/events").json()
            if event["subject"] == "cf-eval"
        }
        reason = "fixture verification failed: expected 154, got 0"
        assert events["deployment.qdrant_promote_refused"] == reason
        if qdrant is not None:
            assert events["deployment.qdrant_promote_failed"] == "expected 154, got 0"
        else:
            assert "deployment.qdrant_promote_requested" not in events
            assert "deployment.qdrant_promote_failed" not in events
        assert "deployment.qdrant_promote_succeeded" not in events
        deployment = cobox.request("GET", "/api/deployments/cf-eval").json()
        assert deployment["fixture_verification"] == "failed"
        refused = [lease for lease in deployment["leases"] if lease["owner"] == "refused-caller"]
        assert refused and all(lease["released_at"] for lease in refused)


def test_newer_minimum_reader_is_refused(cobox):
    cobox.stop()
    future = LEDGER_VERSION + 1
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(f"PRAGMA user_version = {future}")
        connection.execute(
            "UPDATE schema_compatibility SET minimum_reader_version=? WHERE id=1", (future,)
        )
        connection.commit()
    cobox.start(ready=False)
    assert cobox.process.wait(timeout=5) != 0
    log = cobox.log_path.read_text()
    assert f"schema {future}" in log
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        assert connection.execute("PRAGMA user_version").fetchone() == (future,)
        assert connection.execute(
            "SELECT minimum_reader_version FROM schema_compatibility WHERE id=1"
        ).fetchone() == (future,)


def test_unusable_kubernetes_context_is_refused(cobox):
    cobox.stop()
    cobox.config.write_text('kube_context = "remote"\n' + cobox.config.read_text())
    cobox.start(ready=False)
    assert cobox.process.wait(timeout=5) != 0
    log = cobox.log_path.read_text()
    assert "cobox refuses Kubernetes context 'remote'" in log
    assert "Traceback" not in log


def test_empty_cli_listing_and_missing_show(cobox):
    assert json.loads(cobox.cli("ls", "--json").stdout) == []
    missing = cobox.cli("show", "absent", "--json", code=1)
    assert "absent" in missing.stderr
    assert "does not exist" in missing.stderr
    response = cobox.request("GET", "/api/deployments/absent", status=404)
    assert "absent" in response.json()["detail"]


def stable_deployment(row):
    return {
        key: value
        for key, value in row.items()
        if key not in {"supervisor_checked_at", "readiness_checked_at", "readiness_age_seconds"}
    }


def test_registered_deployment_cli_and_http_shapes(cobox):
    instance = cobox.register()
    listed = json.loads(cobox.cli("ls", "--json").stdout)
    assert len(listed) == 1
    assert_deployment(listed[0], cobox)
    shown = json.loads(cobox.cli("show", instance, "--json").stdout)
    assert_deployment(shown, cobox)
    assert shown["leases"] == []
    assert shown["prepared_states"] == []
    assert shown["held"] is False
    assert stable_deployment(shown) == stable_deployment(
        cobox.request("GET", f"/api/deployments/{instance}").json()
    )
    assert [stable_deployment(row) for row in listed] == [
        stable_deployment(row) for row in cobox.request("GET", "/api/deployments").json()
    ]


def test_version_and_status_contract(cobox):
    version = cobox.request("GET", "/api/version").json()
    assert_fields(version, {"code_version": str, "source": str, "started_at": str})
    assert version["code_version"]
    datetime.fromisoformat(version["started_at"])
    assert version["fixture_reuse_dry_run"] is True
    status = cobox.request("GET", "/api/status").json()
    assert_fields(
        status,
        {"slots": dict, "jobs_running": dict, "deployments": list, "ceilings": dict},
    )
    assert {"build", "ingest", "eval", "other"} <= status["slots"].keys()
    assert status["deployments"] == []
    assert status["pg_client_backends"] == 1
    assert status["pg_max_connections"] == 1000
    assert status["held_reason"] is None


def test_runtime_protection_in_cli_http_and_refusal_events(cobox):
    instance = cobox.register()
    assert not any(
        event["kind"] == "deployment.promoted"
        for event in cobox.request("GET", "/api/events").json()
    )
    pid = cobox.process.pid
    original = cobox.config.read_text()
    cobox.config.write_text(f'protected = ["{instance}"]\n' + original)
    assert cobox.request("GET", f"/api/deployments/{instance}").json()["protected"] is True
    cobox.config.write_text("protected = []\n[slots")
    for result in (
        json.loads(cobox.cli("show", instance, "--json").stdout),
        json.loads(cobox.cli("ls", "--json").stdout)[0],
        cobox.request("GET", f"/api/deployments/{instance}").json(),
        cobox.request("GET", "/api/deployments").json()[0],
    ):
        assert result["protected"] is True
    for action in ("pause", "resume"):
        response = cobox.request("POST", f"/api/deployments/{instance}/{action}", status=409)
        assert "protected" in response.json()["detail"]
        events = cobox.request("GET", "/api/events").json()
        refusals = [e for e in events if e["kind"] == f"deployment.{action}_refused"]
        assert len(refusals) == 1
        assert refusals[0]["subject"] == instance
        assert "protected" in refusals[0]["message"]
    response = cobox.request("DELETE", f"/api/deployments/{instance}?force=true", status=409)
    assert "protected" in response.json()["detail"]
    assert cobox.request("GET", "/api/gc/plan").json()["candidates"] == []
    cobox.config.write_text(original)
    assert json.loads(cobox.cli("show", instance, "--json").stdout)["protected"] is False
    assert cobox.process.pid == pid


def test_adapter_maps_populate_eval_and_deploy_client_compatibility_fields(cobox):
    cobox.overrides.write_text(
        json.dumps(
            {
                "describe": {
                    "json": {
                        "schema": 1,
                        "namespace": "fake-cf-probe",
                        "release": "fake-cf-probe",
                        "app_host": "cf-probe.test",
                        "base_url": "http://cf-probe.test",
                        "ingress_url": "http://127.0.0.1:8088",
                        "ports": {"tilt": 43121, "control_plane": 43122},
                        "databases": {
                            "product": "catalog_db",
                            "lash": "workflow_db",
                            "audit": "audit_db",
                        },
                    }
                }
            }
        )
    )
    instance = cobox.register()
    row = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert row["product_db"] == row["databases"]["product"] == "catalog_db"
    assert row["lash_db"] == row["databases"]["lash"] == "workflow_db"
    assert row["supervisor_port"] == row["tilt_port"] == row["ports"]["tilt"] == 43121
    assert row["control_plane_port"] == row["ports"]["control_plane"] == 43122
    assert row["supervisor_attached"] == row["tilt_attached"]
    assert row["supervisor_pid"] == row["tilt_pid"]
    assert row["databases"]["audit"] == "audit_db"


def test_shared_leases_heartbeat_and_release(cobox):
    instance = cobox.register()
    leases = [
        cobox.request(
            "POST",
            f"/api/deployments/{instance}/lease",
            status=201,
            json={"owner": owner, "ttl": "2h", "purpose": "conformance eval"},
        ).json()
        for owner in ("eval-run:first", "eval-run:second")
    ]
    assert leases[0]["id"] != leases[1]["id"]
    for lease in leases:
        assert_fields(lease, {"id": str, "expires_at": str, "heartbeat_at": str})
        assert lease["status"] == "active"
        assert lease["deployment_instance"] == instance
    renewed = cobox.request("POST", f"/api/leases/{leases[0]['id']}/heartbeat", json={}).json()
    assert renewed["id"] == leases[0]["id"]
    assert datetime.fromisoformat(renewed["expires_at"]) >= datetime.fromisoformat(
        leases[0]["expires_at"]
    )
    released = cobox.request("POST", f"/api/leases/{leases[0]['id']}/release").json()
    assert released["status"] == "released"
    shown = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert shown["held"] is True
    assert {item["owner"] for item in shown["leases"] if item["status"] == "active"} == {
        "eval-run:second"
    }


@pytest.mark.parametrize("exit_code", [0, 7], ids=["success", "failure"])
def test_cli_run_log_and_terminal_state(cobox, exit_code):
    result = cobox.cli(
        "run",
        "--class",
        "other",
        "--owner",
        "cli-contract",
        "--cwd",
        str(cobox.root),
        "--env",
        "CONTRACT_TOKEN=cli-value",
        "--",
        "/bin/sh",
        "-c",
        f'printf "cli:%s\\n" "$CONTRACT_TOKEN"; exit {exit_code}',
        code=exit_code,
    )
    assert result.stdout == "cli:cli-value\n"
    match = re.search(r"cobox job (\S+)", result.stderr)
    assert match, result.stderr
    job_id = match[1]
    job = json.loads(cobox.cli("job", "show", job_id, "--json").stdout)
    assert job["state"] == ("failed" if exit_code else "succeeded")
    assert job["exit_code"] == exit_code
    assert job["error"] == (f"command exited with status {exit_code}" if exit_code else None)
    assert job["owner"] == "cli-contract"
    assert job["class"] == "other"
    assert job["started_at"] and job["finished_at"]
    assert cobox.request("GET", f"/api/jobs/{job_id}/log").text == result.stdout
    assert cobox.cli("job", "logs", job_id).stdout == result.stdout
    assert cobox.cli("job", "logs", job_id, "--tail", "1").stdout == result.stdout
    assert cobox.cli("job", "logs", job_id, "--tail", "0").stdout == ""
    jobs = json.loads(cobox.cli("jobs", "--json").stdout)
    assert [item["id"] for item in jobs] == [job_id]


@pytest.mark.parametrize("forward", [False, True], ids=["manager-path", "caller-path"])
def test_cli_run_explicit_environment_contract(daemon_factory, forward):
    with daemon_factory(daemon_id="cfen") as cobox:
        tools = cobox.root / "caller tools"
        tools.mkdir()
        executable = tools / "caller-only-tool"
        executable.write_text('#!/bin/sh\nprintf "%s|%s\\n" "$HOME" "${CALLER_ONLY-unset}"\n')
        executable.chmod(0o755)
        # The daemon is already running with its own environment. Only the submitting
        # CLI sees these values, like a caller entering a pinned development shell.
        cobox.env.update(
            PATH=f"{tools}:{cobox.env['PATH']}",
            HOME=str(cobox.root / "caller home"),
            CALLER_ONLY="must-not-leak",
        )
        environment = (
            ["--env", f"PATH={cobox.env['PATH']}", "--env", f"HOME={cobox.env['HOME']}"]
            if forward
            else []
        )
        result = cobox.cli(
            "run",
            "--class",
            "eval",
            *environment,
            "--",
            executable.name,
            code=0 if forward else 127,
        )
        job_id = re.search(r"cobox job (\S+)", result.stderr)[1]
        job = json.loads(cobox.cli("job", "show", job_id, "--json").stdout)
        assert job["state"] == ("succeeded" if forward else "failed")
        if forward:
            assert result.stdout == f"{cobox.env['HOME']}|unset\n"
        else:
            assert "caller-only-tool: not found" in result.stdout


def test_cli_run_uses_daemon_baseline_path_and_allows_override(daemon_factory):
    with daemon_factory(daemon_id="cfbp") as cobox:
        daemon_tool = cobox.root / "bin/daemon-baseline-tool"
        daemon_tool.write_text('#!/bin/sh\nprintf "from-daemon\\n"\n')
        daemon_tool.chmod(0o755)
        daemon_only = cobox.root / "bin/daemon-only-tool"
        daemon_only.write_text('#!/bin/sh\nprintf "daemon-only\\n"\n')
        daemon_only.chmod(0o755)

        # (a) Without --env PATH, a tool on the daemon's PATH resolves and env_keys stays [].
        baseline = cobox.cli("run", "--class", "other", "--", daemon_tool.name)
        assert baseline.stdout == "from-daemon\n"
        baseline_id = re.search(r"cobox job (\S+)", baseline.stderr)[1]
        baseline_job = json.loads(cobox.cli("job", "show", baseline_id, "--json").stdout)
        assert baseline_job["state"] == "succeeded"
        assert baseline_job["env_keys"] == "[]"

        # (b) Explicit --env PATH overrides the daemon's baseline PATH (EnvironmentFile > --setenv).
        override_dir = cobox.root / "caller-override"
        override_dir.mkdir()
        override_tool = override_dir / daemon_tool.name
        override_tool.write_text('#!/bin/sh\nprintf "from-caller\\n"\n')
        override_tool.chmod(0o755)
        override_path = f"{override_dir}:/usr/bin:/bin"

        overridden = cobox.cli(
            "run", "--class", "other", "--env", f"PATH={override_path}", "--", daemon_tool.name
        )
        assert overridden.stdout == "from-caller\n"
        overridden_id = re.search(r"cobox job (\S+)", overridden.stderr)[1]
        overridden_job = json.loads(cobox.cli("job", "show", overridden_id, "--json").stdout)
        assert overridden_job["state"] == "succeeded"
        assert json.loads(overridden_job["env_keys"]) == ["PATH"]

        # Daemon-only tool is not visible when caller overrides PATH without the daemon's dir.
        hidden = cobox.cli(
            "run",
            "--class",
            "other",
            "--env",
            f"PATH={override_path}",
            "--",
            daemon_only.name,
            code=127,
        )
        assert "daemon-only-tool: not found" in hidden.stdout


@pytest.mark.parametrize("argument", ["argument with spaces", "long quoted argument " * 80])
def test_cli_missing_path_failure_gives_working_retry_command(daemon_factory, argument):
    with daemon_factory(daemon_id="cfmp") as cobox:
        tools = cobox.root / "caller tools"
        tools.mkdir()
        executable = tools / "caller-only-tool"
        executable.write_text(
            '#!/bin/sh\n[ "$2" = --no-publish ] || exit 9\n'
            'printf "%s|%s|%s\\n" "$HOME" "$1" "${CALLER_ONLY-unset}"\n'
        )
        executable.chmod(0o755)
        cwd = cobox.root / "job cwd"
        cwd.mkdir()
        cobox.env.update(
            PATH=f"{tools}:{cobox.env['PATH']}",
            HOME=str(cobox.root / "caller home"),
            CALLER_ONLY="must-not-leak",
        )
        result = cobox.cli(
            "run",
            "--class",
            "eval",
            "--owner",
            "environment-contract",
            "--cwd",
            str(cwd),
            "--",
            executable.name,
            argument,
            "--no-publish",
            code=127,
        )
        assert "jobs get only their explicitly supplied caller environment" in result.stderr
        assert "PATH was not forwarded" in result.stderr
        assert "job_environment_missing_path" in result.stderr
        job_id = re.search(r"cobox job (\S+)", result.stderr)[1]
        job = json.loads(cobox.cli("job", "show", job_id, "--json").stdout)
        assert job["env_keys"] == "[]"
        shown = cobox.cli("job", "show", job_id).stdout
        assert job["error"] in shown
        assert "next: cobox run" in shown
        attempt_id = re.search(r"attempt (\S+);", result.stderr)[1]
        record = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
        assert record["reason_code"] == "job_environment_missing_path"
        assert record["reason_code_source"] == "cobox"
        assert record["reason_fallback"] == record["next_command_fallback"] == 0
        assert "PATH was not forwarded" in record["reason"]
        command = shlex.split(record["next_command"])
        assert command[:3] == ["cobox", "run", "--class"]
        assert command[command.index("--cwd") + 1] == str(cwd)
        assert command[command.index("--owner") + 1] == "environment-contract"
        assert command[command.index("--") + 1 :] == [executable.name, argument, "--no-publish"]
        retried = cobox.cli(*command[1:])
        assert retried.stdout == f"{cobox.env['HOME']}|{argument}|unset\n"


@pytest.mark.parametrize("script", ["echo ran; exit 127", "echo ran; cobox-nonexistent-inner-tool"])
def test_resolved_command_exit_127_keeps_application_failure(cobox, script):
    submitted = json.loads(
        cobox.cli("--json", "run", "--class", "eval", "--detach", "--", "sh", "-c", script).stdout
    )
    job_id = submitted["id"]
    job = cobox.wait_job(job_id)
    assert job["exit_code"] == 127
    assert job["end_reason"] is None
    assert job["error"] == "command exited with status 127"
    assert "ran" in cobox.cli("job", "logs", job_id).stdout
    assert job["error"] in cobox.cli("job", "show", job_id).stdout
    record = cobox.request("GET", f"/api/attempts/{submitted['attempt_id']}").json()
    assert record["reason_code"] == "command_exit"
    assert record["next_command_fallback"] == 1
    answer = cobox.request(
        "GET",
        "/api/improvement-targets",
        params={"start": record["received_at"], "end": "9999-12-31T23:59:59Z"},
    ).json()
    assert answer["guardrails"]["unactionable_failures"]["known_value"] >= 1


@pytest.mark.parametrize("plugin", [False, True])
def test_job_and_adapter_kubectl_survive_environment_replacement(cobox, plugin):
    kubectl = cobox.root / "bin/kubectl"
    backend = kubectl.with_name("kubectl-backend")
    kubectl.rename(backend)
    kubectl.write_text(
        f'#!/bin/sh\nexport KUBECONFIG=/wrong\nexec {shlex.quote(str(backend))} "$@"\n'
    )
    kubectl.chmod(0o755)
    command = ["kubectl", "config", "current-context"]
    if plugin:
        executable = kubectl.with_name("kubectl-probe")
        executable.write_text(
            "#!/bin/sh\n"
            'test "$KUBECONFIG" = "$CONFORMANCE_KUBECONFIG" || exit 1\n'
            'test "$#" = 2 && test "$1" = --probe && test "$2" = "two words" || exit 2\n'
            'printf "%s\\n" microk8s\n'
        )
        executable.chmod(0o755)
        command = ["kubectl", "probe", "--probe", "two words"]
    result = cobox.cli("run", "--class", "other", "--", "/bin/sh", "-c", shlex.join(command))
    assert result.stdout == "microk8s\n"

    # Exercise the adapter subprocess through the public provider-check route.
    adapter = cobox.root / "adapter.py"
    source = adapter.read_text()
    adapter.write_text(
        source.replace(
            "    argv = sys.argv[1:]",
            f"    subprocess.run({command!r}, "
            "check=True, stdout=subprocess.DEVNULL)\n    argv = sys.argv[1:]",
        )
    )
    cobox.register()
    answer = cobox.request("POST", "/api/deployments/cf-probe/provider-check").json()
    assert answer["result"] == "ok"


@pytest.mark.parametrize(
    "args,plugins,selected",
    [
        (["probe-name", "--flag", "two words"], ["probe_name"], "probe_name"),
        (["probe", "nested", "--flag"], ["probe", "probe-nested"], "probe-nested"),
        (["probe", "nested", "tail"], ["probe", "probe-nested"], "probe-nested"),
        (["probe", "missing", "--flag"], ["probe"], "probe"),
        (["create", "widget", "--flag"], ["create", "create-widget"], "create-widget"),
        # One builtin and one builtin create subcommand stand for their lists.
        (["config", "current-context"], ["config", "config-current_context"], None),
        (["create", "service", "clusterip"], ["create", "create-service"], None),
    ],
)
def test_job_kubectl_plugin_lookup_contract(cobox, args, plugins, selected):
    backend = cobox.root / "bin/kubectl"
    if selected is None:
        original = backend.with_name("kubectl-original")
        backend.rename(original)
        expected = shlex.quote(" ".join([f"--kubeconfig={cobox.state / 'kubeconfig'}", *args]))
        backend.write_text(
            f'#!/bin/sh\nif [ "$*" = {expected} ]; then\n'
            '    printf "%s\\n" backend "$KUBECONFIG" "$PATH" "$@"\nelse\n'
            f'    exec {shlex.quote(str(original))} "$@"\nfi\n'
        )
        backend.chmod(0o755)
    for name in plugins:
        executable = backend.with_name(f"kubectl-{name}")
        executable.write_text(
            f'#!/bin/sh\nprintf "%s\\n" {shlex.quote(name)} "$KUBECONFIG" "$PATH" "$@"\n'
        )
        executable.chmod(0o755)
    path = f"{backend.parent}:{Path(sys.executable).parent}"
    result = cobox.cli("run", "--class", "other", "--env", f"PATH={path}", "--", "kubectl", *args)
    output = result.stdout.splitlines()
    assert output[:2] == [selected or "backend", str(cobox.state / "kubeconfig")]
    assert str(backend.parent) in output[2].split(os.pathsep)
    if selected:
        assert output[3:] == args[len(selected.split("-")) :]
    else:
        assert output[3:] == [f"--kubeconfig={cobox.state / 'kubeconfig'}", *args]


def test_job_kubectl_credential_helper_starts_fresh_lookup(cobox):
    backend = cobox.root / "bin/kubectl"
    original = backend.with_name("kubectl-original")
    backend.rename(original)
    helper = cobox.root / "credential-helper"
    helper.write_text("#!/bin/sh\nexec kubectl config current-context\n")
    helper.chmod(0o755)
    # The helper execs kubectl, so the real kubectl remains its parent. Inherited
    # lookup state or a PPID check must not exclude this same backend again.
    pin = f"--kubeconfig={cobox.state / 'kubeconfig'}"
    backend.write_text(
        f'#!/bin/sh\ncase "$*" in {shlex.quote(pin + " get pods")})\n'
        f"    KUBERNETES_EXEC_INFO=credential-request {shlex.quote(str(helper))}\n"
        '    exit "$?" ;;\nesac\n'
        'if [ -n "${KUBERNETES_EXEC_INFO-}" ]; then\n'
        '    printf "%s\\n" "$@"\nelse\n'
        f'    exec {shlex.quote(str(original))} "$@"\nfi\n'
    )
    backend.chmod(0o755)
    path = f"{backend.parent}:{Path(sys.executable).parent}"
    result = cobox.cli(
        "run", "--class", "other", "--env", f"PATH={path}", "--", "kubectl", "get", "pods"
    )
    assert result.stdout.splitlines() == [
        f"--kubeconfig={cobox.state / 'kubeconfig'}",
        "config",
        "current-context",
    ]


def test_job_kubectl_non_exec_shim_has_bounded_processes(cobox):
    shim = cobox.root / "bin/kubectl"
    real = cobox.root / "backend/kubectl"
    real.parent.mkdir()
    shim.rename(real)
    # Independently cap creation at sixteen shim children even if the wrapper's
    # recursion guard regresses. No timeout can leave an unbounded process tree.
    shim.write_text(
        '#!/bin/sh\ncase "$*" in\n'
        f"    {shlex.quote(f'--kubeconfig={cobox.state / "kubeconfig"} version')}) ;;\n"
        f'    *) exec {shlex.quote(str(real))} "$@" ;;\nesac\n'
        "export TEST_SHIM_HOPS=$((${TEST_SHIM_HOPS:-0} + 1))\n"
        'if [ "$TEST_SHIM_HOPS" -ge 16 ]; then\n'
        '    echo "test shim process limit reached" >&2\n    exit 99\nfi\n'
        '"$TEST_WRAPPER" "$@"\nexit "$?"\n'
    )
    shim.chmod(0o755)
    path = f"{shim.parent}:{real.parent}:{Path(sys.executable).parent}"
    result = cobox.cli(
        "run",
        "--class",
        "other",
        "--",
        "/bin/sh",
        "-c",
        "export TEST_WRAPPER=$(command -v kubectl); "
        f'export PATH="${{TEST_WRAPPER%/*}}":{shlex.quote(path)}; kubectl version',
        code=127,
    )
    assert "kubectl wrapper hop limit" in result.stdout
    assert "next:" in result.stdout and "PATH" in result.stdout
    assert "test shim process limit reached" not in result.stdout


def test_job_log_cursor_preserves_utf8_across_polls(cobox):
    script = """
import os
import time
from pathlib import Path

os.write(1, b'prefix ')
for n, byte in enumerate('€'.encode()):
    os.write(1, bytes([byte]))
    Path(f'written-{n}').touch()
    while not Path(f'release-{n}').exists():
        time.sleep(0.01)
os.write(1, b' suffix\\xe2\\x82')
"""
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={"class": "other", "argv": [sys.executable, "-c", script], "cwd": str(cobox.root)},
    ).json()
    route = f"/api/jobs/{job['id']}/log"
    offset = 0
    output = ""
    try:
        for n in range(3):
            deadline = time.monotonic() + 10
            while not (cobox.root / f"written-{n}").exists():
                assert time.monotonic() < deadline, "job did not write the next UTF-8 byte"
                time.sleep(0.01)
            response = cobox.request("GET", route, params={"since": offset})
            output += response.text
            offset = int(response.headers["Cobox-Log-Offset"])
            assert output == ("prefix " if n < 2 else "prefix €")
            assert offset == len(output.encode())
            assert cobox.request("GET", route, params={"since": offset}).text == ""
            (cobox.root / f"release-{n}").touch()
        assert cobox.wait_job(job["id"])["state"] == "succeeded"
        response = cobox.request("GET", route, params={"since": offset})
        assert output + response.text == "prefix € suffix�"
        assert int(response.headers["Cobox-Log-Offset"]) == len(
            b"prefix \xe2\x82\xac suffix\xe2\x82"
        )
    finally:
        for n in range(3):
            (cobox.root / f"release-{n}").touch()


def test_eval_job_submission_and_polling(cobox):
    payload = {
        "class": "eval",
        "owner": "eval-run:api-contract",
        "argv": ["/bin/sh", "-c", 'printf "%s:%s\\n" "$CONTRACT_TOKEN" "$PWD"'],
        "cwd": str(cobox.root),
        "env": {"CONTRACT_TOKEN": "api-value"},
        "deployment_instance": None,
        "detach": True,
    }
    submitted = cobox.request("POST", "/api/jobs", status=201, json=payload).json()
    assert submitted["state"] == "queued"
    assert_fields(submitted, {"id": str, "argv": str, "owner": str, "class": str})
    completed = cobox.wait_job(submitted["id"])
    assert completed["state"] == "succeeded", completed.get("error")
    assert json.loads(completed["argv"]) == payload["argv"]
    assert completed["exit_code"] == 0
    assert completed["deployment_instance"] is None
    assert cobox.request("GET", f"/api/jobs/{completed['id']}/log").text == (
        f"api-value:{cobox.root}\n"
    )


def test_jobs_finish_and_admission_continues_after_ledger_lock(cobox):
    release = cobox.root / "release-job"
    source = (
        "import time\nfrom pathlib import Path\n"
        f"while not Path({str(release)!r}).exists(): time.sleep(0.05)\n"
        "raise SystemExit(7)\n"
    )
    payload = {
        "class": "other",
        "owner": "ledger-lock-contract",
        "argv": [sys.executable, "-c", source],
        "cwd": str(cobox.root),
        "detach": True,
    }
    job_id = cobox.request("POST", "/api/jobs", status=201, json=payload).json()["id"]
    deadline = time.monotonic() + 10
    while True:
        job = cobox.request("GET", f"/api/jobs/{job_id}").json()
        if job["state"] == "running":
            break
        assert time.monotonic() < deadline, job
        time.sleep(0.05)

    pid = cobox.process.pid
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("BEGIN IMMEDIATE")
        release.touch()
        # Keep the lock until both the tick and its failure-event write time out.
        # The log line is the only outside signal that the event write failed.
        deadline = time.monotonic() + 45
        while "failed to record admission.failed" not in cobox.log_path.read_text():
            assert cobox.process.poll() is None, cobox.log_path.read_text()
            assert time.monotonic() < deadline, cobox.log_path.read_text()
            time.sleep(0.05)
        connection.rollback()

    completed = cobox.wait_job(job_id)
    assert completed["state"] == "failed", completed
    assert completed["exit_code"] == 7
    payload["argv"] = [sys.executable, "-c", "pass"]
    next_id = cobox.request("POST", "/api/jobs", status=201, json=payload).json()["id"]
    assert cobox.wait_job(next_id)["state"] == "succeeded"
    assert cobox.process.pid == pid and cobox.process.poll() is None


def test_eval_job_cancel(cobox):
    submitted = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "eval",
            "owner": "eval-run:cancel",
            "argv": ["sleep", "30"],
            "cwd": str(cobox.root),
            "env": {},
            "deployment_instance": None,
            "detach": True,
        },
    ).json()
    job_id = submitted["id"]
    cancelled = cobox.request("POST", f"/api/jobs/{job_id}/cancel").json()
    assert cancelled["id"] == job_id
    assert cancelled["state"] == "cancelled"
    assert cobox.wait_job(job_id)["state"] == "cancelled"


def test_running_job_cancel_records_why_cobox_stopped_it(cobox):
    payload = {
        "class": "other",
        "owner": "cobox-stop-contract",
        "argv": ["sleep", "30"],
        "cwd": str(cobox.root),
        "detach": True,
    }
    job_id = cobox.request("POST", "/api/jobs", status=201, json=payload).json()["id"]
    deadline = time.monotonic() + 10
    while (job := cobox.request("GET", f"/api/jobs/{job_id}").json())["state"] != "running":
        assert time.monotonic() < deadline, job
        time.sleep(0.05)
    cancelled = cobox.request("POST", f"/api/jobs/{job_id}/cancel").json()
    assert (cancelled["state"], cancelled["error"]) == ("cancelled", "cancelled by request")
    ended = cobox.wait_job(job_id)
    assert (ended["state"], ended["error"]) == ("cancelled", "cancelled by request")
    events = cobox.request("GET", "/api/events", params={"limit": 200}).json()
    kinds = [event["kind"] for event in reversed(events) if event["subject"] == job_id]
    assert kinds.index("job.stopping") < kinds.index("job.cancelled")
    stopping = next(event for event in events if event["kind"] == "job.stopping")
    assert (stopping["subject"], stopping["message"]) == (job_id, "cancelled by request")


def test_job_killed_by_a_signal_cobox_did_not_send_says_so(cobox):
    payload = {
        "class": "other",
        "owner": "external-stop-contract",
        "argv": ["sleep", "30"],
        "cwd": str(cobox.root),
        "detach": True,
    }
    submitted = cobox.request("POST", "/api/jobs", status=201, json=payload).json()
    job_id = submitted["id"]
    deadline = time.monotonic() + 10
    while not (job := cobox.request("GET", f"/api/jobs/{job_id}").json())["pid"]:
        assert time.monotonic() < deadline, job
        time.sleep(0.05)
    os.killpg(job["pid"], signal.SIGTERM)
    ended = cobox.wait_job(job_id)
    assert ended["state"] == "failed"
    assert ended["admission_state"] == "finished"
    assert ended["end_reason"] == "stopped_externally"
    assert ended["exit_code"] == 15
    assert ended["error"] == "killed by SIGTERM (signal 15), which cobox did not send"

    record = cobox.request("GET", f"/api/attempts/{submitted['attempt_id']}").json()
    assert record["outcome"] == "interrupted" and record["reason_code"] == "stopped_externally"


def test_deploy_scheduling_response(cobox):
    result = deploy(cobox)
    assert_fields(result, {"deployment": dict, "lease": dict})
    deployment = result["deployment"]
    assert deployment["instance"] == "cf-eval"
    assert deployment["revision"] is None
    assert deployment["checkout_revision"] == cobox.revision
    assert deployment["state"] == "starting"
    assert deployment["legacy"] is False
    assert deployment["kind"] == "cobox"
    assert result["lease"]["owner"] == "eval-run:contract"
    shown = cobox.request("GET", "/api/deployments/cf-eval").json()
    assert shown["revision"] is None
    assert shown["checkout_revision"] == cobox.revision
    assert shown["leases"][0]["id"] == result["lease"]["id"]


def test_deploy_stall_reasons_retries_and_remedy_are_observable(cobox):
    reason = "image build failed: runtime: registry 500"
    overrides = {
        "start": {"sleep": 120},
        "ready": {
            "json": {
                "schema": 1,
                "state": "starting",
                "reason": reason,
                "stalled": "retryable",
                "progress": "step",
                "waiting": "remote pool: inspect queue",
            }
        },
        "retry": {"json": {"schema": 1, "retried": ["runtime"]}},
    }
    cobox.overrides.write_text(json.dumps(overrides))
    result = deploy(cobox)
    unit = result["deployment"]["deploy_unit_name"]
    unit_path = cobox.units / f"{unit}.json"
    record = json.loads(unit_path.read_text())
    command = record["command"]
    # The worker runs outside the systemd shim, so mark its unit alive; otherwise a
    # reconcile tick after the 30 s grace degrades the row before the first retry.
    unit_path.write_text(json.dumps({**record, "active_state": "active"}))
    with (cobox.root / "deploy-worker.log").open("w") as log:
        worker = subprocess.Popen(
            command, cwd=cobox.root, env=cobox.env, stdout=log, stderr=log, start_new_session=True
        )
        try:
            deadline = time.monotonic() + 80
            while time.monotonic() < deadline:
                assert worker.poll() is None, (cobox.root / "deploy-worker.log").read_text()
                row = cobox.request("GET", "/api/deployments/cf-eval").json()
                events = cobox.request("GET", "/api/events").json()
                retries = [e for e in events if e["kind"] == "deployment.retry"]
                if retries:
                    break
                time.sleep(0.1)
            else:
                pytest.fail(f"retry missing: {row}, {events}")
            assert row["state"] == "starting" and row["notes"] == reason
            assert reason in cobox.cli("ls").stdout
            assert row["waiting"] == "remote pool: inspect queue"
            assert row["readiness_reason"] == reason
            status = cobox.request("GET", "/api/status").json()
            assert (
                next(d for d in status["deployments"] if d["instance"] == "cf-eval")["notes"]
                == reason
            )
            waits = [e for e in events if e["kind"] == "deployment.readiness_wait"]
            assert [e["message"] for e in waits] == [reason]
            assert len(retries) == 1 and retries[0]["subject"] == "cf-eval"
            assert json.loads(retries[0]["message"]) == dict(
                attempt=1, reason=reason, retried=["runtime"]
            )
            overrides["ready"]["json"]["stalled"] = "permanent"
            cobox.overrides.write_text(json.dumps(overrides))
            assert worker.wait(timeout=15) == 1
            row = cobox.request("GET", "/api/deployments/cf-eval").json()
            assert row["state"] == "degraded"
            assert row["notes"] == (
                f"{reason}; permanent stall; it will not recover on its own; "
                "waiting: remote pool: inspect queue; "
                f"next: {row['readiness_failure'].split('; next: ', 1)[1]}"
            )
        finally:
            if worker.poll() is None:
                os.killpg(worker.pid, signal.SIGTERM)
                worker.wait(timeout=5)


def test_prepared_state_round_trip(cobox):
    cobox.discover_registered()
    path = "/api/deployments/cf-probe/prepared-states"
    assert cobox.request("GET", path).json() == []
    state_path = cobox.root / "prepared.json"
    state_path.write_text("{}")
    payload = dict(
        suite_id="suite",
        materialization_id="materialization",
        recipe="recipe",
        state_path=str(state_path),
        revision=REVISION,
    )
    recorded = cobox.request("PUT", path, status=201, json=payload).json()
    assert recorded.items() >= payload.items()
    assert recorded["deployment_instance"] == "cf-probe"
    assert_fields(recorded, {"prepared_at": str, "verified_at": str})
    attempt_id = recorded.pop("attempt_id")
    receipt = recorded.pop("time_receipt")
    assert receipt.startswith("Time: cobox ")
    attempt = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
    assert attempt["outcome"] == "succeeded" and attempt["finished_at"]
    assert cobox.request("GET", path).json() == [recorded]
    shown = cobox.request("GET", "/api/deployments/cf-probe").json()
    assert shown["prepared_states"] == [recorded]
    rejected = cobox.request("PUT", path, status=409, json=payload | {"revision": "2" * 40})
    assert "revision" in rejected.json()["detail"]


def test_fixture_build_scheduling_listing_and_receipts(cobox):
    assert cobox.request("GET", "/api/fixtures").json() == []
    error = cobox.request("GET", "/api/fixtures/absent/receipts", status=404).json()
    assert "absent" in error["detail"]
    source = cobox.recipe_source()
    result = cobox.request(
        "POST",
        "/api/fixtures/build",
        status=201,
        json={"recipe": "tiny", "rev": "HEAD", "source": str(source), "owner": "eval-builder"},
    ).json()
    assert_fields(result, {"fixture": dict, "job": dict, "reused": bool})
    assert result["reused"] is False
    fixture = result["fixture"]
    assert_fields(
        fixture,
        {
            "id": str,
            "source_rev": str,
            "identity": str,
            "inputs": str,
            "inputs_summary": (str, type(None)),
        },
    )
    assert fixture["corpus"] == "tiny"
    assert fixture["state"] == "building"
    assert result["job"]["class"] == "ingest"
    assert result["job"]["state"] == "queued"
    assert cobox.request("GET", "/api/fixtures").json() == [fixture]
    assert cobox.request("GET", f"/api/fixtures/{fixture['id']}/receipts").json() == []
    assert (
        cobox.request("POST", f"/api/jobs/{result['job']['id']}/cancel").json()["state"]
        == "cancelled"
    )


def test_fixture_build_ids_fit_a_dns_label_for_long_recipe_names(cobox):
    source = cobox.recipe_source()
    recipe = "a-recipe-name-" + "x" * 66
    result = cobox.request(
        "POST",
        "/api/fixtures/build",
        status=201,
        json={"recipe": recipe, "rev": "HEAD", "source": str(source), "owner": "eval-builder"},
    ).json()
    fixture_id = result["fixture"]["id"]
    assert re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", fixture_id), fixture_id
    assert result["fixture"]["corpus"] == recipe
    cobox.request("POST", f"/api/jobs/{result['job']['id']}/cancel")


@pytest.mark.parametrize("same_identity,same_inputs", [(True, True), (True, False), (False, True)])
def test_fixture_build_sharing_preserves_identity_and_inputs(cobox, same_identity, same_inputs):
    source = cobox.recipe_source()
    payload = {"recipe": "tiny", "rev": "HEAD", "source": str(source), "owner": "eval-builder"}
    first = cobox.request("POST", "/api/fixtures/build", status=201, json=payload).json()
    fixture_id = first["fixture"]["id"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE fixture SET identity=?, inputs=? WHERE id=?",
            (
                first["fixture"]["identity"] if same_identity else "other:ingestion",
                first["fixture"]["inputs"] if same_inputs else "opaque:different",
                fixture_id,
            ),
        )
        connection.commit()
    second = cobox.request("POST", "/api/fixtures/build", status=201, json=payload).json()
    shares = same_identity and same_inputs
    assert second["reused"] is shares
    assert (second["fixture"]["id"] == fixture_id) is shares
    assert (second["job"]["id"] == first["job"]["id"]) is shares


def test_fixture_build_respects_fixture_check_and_fresh_flag(cobox):
    source = cobox.recipe_source()
    payload = {"recipe": "tiny", "rev": "HEAD", "source": str(source), "owner": "eval-builder"}
    initial = cobox.request("POST", "/api/fixtures/build", status=201, json=payload).json()
    fixture_id = initial["fixture"]["id"]
    artifacts = Path(initial["fixture"]["artifacts_dir"])
    (artifacts / "state.json").write_text("{}")
    (artifacts / "receipt.json").write_text(
        json.dumps({"state_file": "state.json", "recipe": {"name": "fake"}})
    )
    cobox.request("POST", f"/api/jobs/{initial['job']['id']}/cancel")
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE fixture SET state='ready', ready_at='2026-01-01T00:00:00Z', "
            "size_bytes=42, template_databases=? WHERE id=?",
            (json.dumps({"product": "cobox_fx_product", "audit": "cobox_fx_audit"}), fixture_id),
        )
        connection.commit()

    # Compatible ready fixture is selected by ensure and reused by build when fresh=false.
    ensured_ok = json.loads(
        cobox.cli(
            "fixture",
            "ensure",
            "--recipe",
            "tiny",
            "--rev",
            "HEAD",
            "--source",
            str(source),
            "--json",
        ).stdout
    )
    assert ensured_ok["fixture"]["id"] == fixture_id
    reused_api = cobox.request("POST", "/api/fixtures/build", status=201, json=payload).json()
    assert reused_api["reused"] is True
    assert reused_api["fixture"]["id"] == fixture_id
    assert reused_api["job"] is None

    reused_cli = json.loads(
        cobox.cli(
            "fixture",
            "build",
            "--recipe",
            "tiny",
            "--rev",
            "HEAD",
            "--source",
            str(source),
            "--json",
        ).stdout
    )
    assert reused_cli["reused"] is True
    assert reused_cli["fixture"]["id"] == fixture_id

    # --fresh on CLI and fresh=true on API force a new build even when a compatible fixture exists.
    fresh_cli = json.loads(
        cobox.cli(
            "fixture",
            "build",
            "--recipe",
            "tiny",
            "--rev",
            "HEAD",
            "--source",
            str(source),
            "--fresh",
            "--json",
        ).stdout
    )
    assert fresh_cli["reused"] is False
    assert fresh_cli["fixture"]["id"] != fixture_id
    assert fresh_cli["job"]["class"] == "ingest"
    cobox.request("POST", f"/api/jobs/{fresh_cli['job']['id']}/cancel")

    fresh_api = cobox.request(
        "POST", "/api/fixtures/build", status=201, json=payload | {"fresh": True}
    ).json()
    assert fresh_api["reused"] is False
    assert fresh_api["fixture"]["id"] not in {fixture_id, fresh_cli["fixture"]["id"]}
    assert fresh_api["job"]["class"] == "ingest"
    cobox.request("POST", f"/api/jobs/{fresh_api['job']['id']}/cancel")

    # Issue #188: when ensure refuses the ready fixture for migration_not_forward, running
    # the exact build_command it returns schedules a new build instead of reusing the refused one.
    existing_overrides = json.loads(cobox.overrides.read_text())
    existing_overrides["fixture check"] = {
        "json": {
            "schema": 1,
            "fixtures": [
                {
                    "artifacts": str(artifacts),
                    "compatible": False,
                    "blockers": [
                        {
                            "code": "migration_not_forward",
                            "reason": "the migrations changed since the fixture was built",
                            "evidence": {
                                "fixture_migrations_tree": "e32ca640",
                                "target_migrations_tree": "189215ef",
                            },
                        }
                    ],
                    "qdrant_index_additions": [],
                }
            ],
        }
    }
    cobox.overrides.write_text(json.dumps(existing_overrides))

    blocked = json.loads(
        cobox.cli(
            "fixture",
            "ensure",
            "--recipe",
            "tiny",
            "--rev",
            "HEAD",
            "--source",
            str(source),
            "--json",
            code=3,
        ).stdout
    )
    assert blocked["action"] == "blocked"
    assert blocked["blockers"][0]["code"] == "migration_not_forward"
    build_argv = shlex.split(blocked["build_command"])
    assert build_argv[:3] == ["cobox", "fixture", "build"]

    rebuilt = json.loads(cobox.cli(*build_argv[1:], "--json").stdout)
    assert rebuilt["reused"] is False
    assert rebuilt["fixture"]["id"] != fixture_id
    assert rebuilt["fixture"]["state"] == "building"
    assert rebuilt["job"]["class"] == "ingest"
    cobox.request("POST", f"/api/jobs/{rebuilt['job']['id']}/cancel")

    # Scenario D: fixture_check_unavailable fails fast with single repro= and --fresh next_command.
    existing_overrides["fixture check"] = {"exit_code": 1, "stderr": "check crashed"}
    cobox.overrides.write_text(json.dumps(existing_overrides))
    unavailable_run = cobox.cli(
        "fixture",
        "build",
        "--recipe",
        "tiny",
        "--rev",
        "HEAD",
        "--source",
        str(source),
        "--json",
        code=1,
    )
    unavailable_body = json.loads(unavailable_run.stdout)
    assert unavailable_body["reason_code"] == "fixture_check_unavailable"
    assert unavailable_body["next_command"].startswith("cobox fixture build ")
    assert unavailable_body["next_command"].endswith(" --fresh")
    assert unavailable_body["detail"].count("repro=") == 1
    assert "cobox events" not in unavailable_body["detail"]


@pytest.mark.parametrize("path", ["/api/fixtures/build", "/api/deployments"])
def test_eval_mutations_validate_requests_before_scheduling(cobox, path):
    error = cobox.request("POST", path, status=422, json={}).json()
    assert isinstance(error["detail"], list)
    assert any(item["loc"][0] == "body" and item["type"] == "missing" for item in error["detail"])
    assert cobox.request("GET", "/api/jobs").json() == []
    assert cobox.request("GET", "/api/deployments").json() == []


@pytest.mark.parametrize("schema", [None, 2])
@pytest.mark.parametrize("flow", ["deploy", "build", "plan"])
def test_contract_revision_refusal_before_scheduling(cobox, schema, flow):

    source = cobox.recipe_source()
    if schema is None:
        (source / "cobox.yaml").unlink()
    else:
        (source / "cobox.yaml").write_text("schema: 2\n")
    for args in (("add", "-A"), ("commit", "-qm", "Unsupported contract")):
        subprocess.run(
            [
                "git",
                "-C",
                str(source),
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "user.name=Conformance",
                "-c",
                "user.email=test@example.invalid",
                *args,
            ],
            check=True,
            capture_output=True,
            env=cobox.env,
        )
    payload = {"rev": "HEAD", "source": str(source), "owner": "conformance"}
    if flow == "build":
        path = "/api/fixtures/build"
        payload["recipe"] = "tiny"
    else:
        path = "/api/deployments"
        payload.update(fork=True, instance="refused")
        if flow == "plan":
            payload.update(recipe="tiny", dry_run=True)
    result = cobox.request("POST", path, status=409, json=payload).json()["detail"]
    assert result["action"] == "blocked"
    reason = result["blockers"][0]["reason"]
    assert "cobox.yaml" in reason
    assert "rebase onto main" in reason if schema is None else "cobox update" in reason
    assert not cobox.request("GET", "/api/jobs").json()
    assert not cobox.request("GET", "/api/deployments").json()
    assert not cobox.request("GET", "/api/fixtures").json()
    assert not list(cobox.units.glob("*.json"))
    if flow == "plan":
        result = cobox.cli(
            "deploy",
            "--rev",
            "HEAD",
            "--fork",
            "--source",
            str(source),
            "--recipe",
            "tiny",
            "--dry-run",
            "--json",
            code=3,
        )
        assert json.loads(result.stdout)["action"] == "blocked"
        text = cobox.cli(
            "deploy",
            "--rev",
            "HEAD",
            "--fork",
            "--source",
            str(source),
            "--recipe",
            "tiny",
            "--dry-run",
            code=3,
        )
        assert "cobox.yaml" in text.stdout + text.stderr
        assert "Traceback" not in text.stderr


def test_legacy_rows_remain_visible_and_leaseable_but_cannot_destroy(cobox):
    cobox.register()
    before = cobox.request("GET", "/api/deployments/cf-probe").json()
    cobox.stop()
    (cobox.root / "cobox.yaml").unlink()
    cobox.start()
    after = cobox.request("GET", "/api/deployments/cf-probe").json()
    assert after["legacy"] is True
    for key in ("namespace", "databases", "ingress_url", "checkout_path", "state"):
        assert after[key] == before[key]
    lease = cobox.request(
        "POST",
        "/api/deployments/cf-probe/lease",
        status=201,
        json={"owner": "legacy-reader", "ttl": "1h"},
    ).json()
    refused = cobox.request("DELETE", "/api/deployments/cf-probe", status=409).json()["detail"]
    assert refused == (
        f"cf-probe predates cobox.yaml; tear it down from {cobox.root} "
        "with the app's own command, then run cobox forget cf-probe"
    )
    assert not list(cobox.units.glob("*.json"))
    cobox.request("POST", f"/api/leases/{lease['id']}/release")
    assert cobox.request("POST", "/api/deployments/cf-probe/forget").json()["status"] == "forgotten"
    assert not cobox.request("GET", "/api/deployments").json()


def test_unknown_provider_answer_holds_job_until_cancelled(cobox):
    cobox.discover_registered()
    overrides = json.loads(cobox.overrides.read_text())
    overrides["provider-check"] = {"exit_code": 7, "stderr": "provider result uncertain"}
    cobox.overrides.write_text(json.dumps(overrides))
    queued = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": "eval",
            "owner": "provider-contract",
            "argv": ["/bin/echo", "must-not-run"],
            "deployment_instance": "cf-probe",
        },
    ).json()
    import time

    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        job = cobox.request("GET", f"/api/jobs/{queued['id']}").json()
        if "provider result uncertain" in (job["held_reason"] or ""):
            break
        time.sleep(0.05)
    assert job["state"] == "queued" and job["started_at"] is None
    assert "provider result uncertain" in job["held_reason"]
    assert not list(cobox.units.glob("*.json"))
    cobox.request("POST", f"/api/jobs/{job['id']}/cancel")
    finished = cobox.wait_job(job["id"])
    assert finished["state"] == "cancelled"
    assert finished["finished_at"]
    assert any(
        "provider result uncertain" in event["message"]
        for event in cobox.request("GET", "/api/events").json()
    )


def test_forget_legacy_without_namespace_checks_live_leases(cobox):
    checkout = cobox.root / "plain-legacy"
    checkout.mkdir()
    row = cobox.request(
        "POST",
        "/api/deployments/register",
        status=201,
        json={"instance": "plain", "checkout": str(checkout), "owner": "owner"},
    ).json()
    assert row["legacy"] and row["namespace"] == ""
    lease = cobox.request(
        "POST", "/api/deployments/plain/lease", status=201, json={"owner": "owner", "ttl": "1h"}
    ).json()
    cobox.request("POST", "/api/deployments/plain/forget", status=409)
    cobox.request("POST", f"/api/leases/{lease['id']}/release")
    cobox.request("POST", "/api/deployments/plain/forget")
    cobox.request("GET", "/api/deployments/plain", status=404)


@pytest.mark.parametrize("named", [False, True])
def test_dry_run_explains_pinned_retarget_candidate(cobox, named):
    source = cobox.recipe_source()
    revision = subprocess.run(
        ["git", "-C", str(source), "rev-parse", "HEAD"],
        env=cobox.env,
        check=True,
        capture_output=True,
        text=True,
        timeout=5,
    ).stdout.strip()
    deploy(cobox)
    artifacts = cobox.root / "fixture-artifacts"
    artifacts.mkdir()
    (artifacts / "state.json").write_text("{}")
    (artifacts / "receipt.json").write_text(json.dumps({"state_file": "state.json"}))
    # Seed owned fixture metadata and the fake adapter's stable configuration fact.
    # Background readiness observations must not race the before/after comparison.
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at,"
            "artifacts_dir,template_databases) "
            "VALUES ('cf-fixture','tiny','fake:abc','ready','2026-01-01T00:00:00Z',?,?)",
            (str(artifacts), json.dumps({"product": "recorded_template"})),
        )
        connection.execute(
            "UPDATE deployment SET fixture_id='cf-fixture', configuration_default=1, "
            "namespace='fake-cf-eval',checkout_path=? WHERE instance='cf-eval'",
            (str(cobox.root),),
        )
        connection.commit()
    cobox.request("POST", "/api/deployments/cf-eval/pin", json={"owner": "conformance"})
    before = cobox.request("GET", "/api/deployments/cf-eval").json()
    payload = {
        "rev": revision,
        "fixture": "cf-fixture",
        "source": str(source),
        "fork": True,
        "dry_run": True,
    }
    if named:
        payload["instance"] = "cf-eval"
    decision = cobox.request(
        "POST", "/api/deployments", status=409 if named else 201, json=payload
    ).json()
    events = [
        event
        for event in cobox.request("GET", "/api/events").json()
        if event["kind"] == "deployment.retarget_decision"
    ]
    assert len(events) == 1
    evidence = json.loads(events[0]["message"])
    assert (
        evidence.items()
        >= dict(
            stage="candidate",
            outcome="skipped",
            code="pinned",
            target_revision=revision,
            fixture_id="cf-fixture",
        ).items()
    )
    assert evidence["reason"]
    assert stable_deployment(
        cobox.request("GET", "/api/deployments/cf-eval").json()
    ) == stable_deployment(before)
    result = decision["detail"] if named else decision
    assert result["fixture_drift"]["summary"]
    if named:
        assert any(b["code"] == "pinned" and "pinned" in b["reason"] for b in result["blockers"])
        command = cobox.cli(
            "deploy",
            "--rev",
            revision,
            "--source",
            str(source),
            "--fork",
            "--dry-run",
            "--fixture",
            "cf-fixture",
            "--instance",
            "cf-eval",
            "--owner",
            "conformance",
            code=3,
        )
        assert "pinned" in command.stderr


# The provider gate ignores job class; every state x class pair is in
# tests/test_adapter_recovery.py::test_provider_gate_checks_only_ready_targets.
@pytest.mark.parametrize(
    "state,job_class", [("starting", "build"), ("retained", "eval"), ("degraded", "build")]
)
def test_non_ready_deployment_jobs_bypass_provider_holds(cobox, job_class, state):
    result = deploy(cobox)
    assert result["deployment"]["state"] == "starting"
    overrides = json.loads(cobox.overrides.read_text())
    overrides["provider-check"] = {"exit_code": 7, "stderr": "stack not ready"}
    cobox.overrides.write_text(json.dumps(overrides))
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("UPDATE deployment SET state=? WHERE instance='cf-eval'", (state,))
        connection.commit()
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": job_class,
            "owner": "eval-run:startup",
            "argv": ["/bin/true"],
            "deployment_instance": "cf-eval",
            "detach": True,
        },
    ).json()
    completed = cobox.wait_job(job["id"])
    assert completed["state"] == "succeeded" and completed["held_reason"] is None


def test_swallowed_identity_failure_is_visible_through_events(cobox):
    overrides = json.loads(cobox.overrides.read_text())
    overrides["identity"] = {"exit_code": 7, "stderr": "identity watcher failed"}
    cobox.overrides.write_text(json.dumps(overrides))
    result = json.loads(
        cobox.cli("ingestion-identity", cobox.revision, "--repo", str(cobox.root)).stdout
    )
    assert result["identity"] == "unknown:adapter failed"
    events = cobox.request("GET", "/api/events").json()
    event = next(event for event in events if event["kind"] == "adapter.unknown")
    details = json.loads(event["message"])
    assert details["exit_code"] == 7 and details["reason"]
    assert details["stderr_tail"] == "identity watcher failed"
    assert "identity" in details["repro"]


@pytest.mark.parametrize("keep_data", [False, True])
def test_destroy_reports_incomplete_app_cleanup_and_supports_retry(cobox, keep_data):
    result = deploy(cobox)
    before = result["deployment"]
    instance = before["instance"]
    checkout = Path(before["checkout_path"])
    # Startup is left to the scenario by the systemd shim. Seed its description
    # so destroy exercises app teardown rather than never-described cleanup.
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET namespace=?,state='ready' WHERE instance=?",
            (f"fake-{instance}", instance),
        )
        connection.commit()
    overrides = json.loads(cobox.overrides.read_text())
    overrides["stop"] = {
        "exit_code": 7,
        "stderr": "external cleanup timed out; private diagnostic tail",
        "json": {"schema": 1, "reason": "Qdrant cleanup Job still running"},
    }
    cobox.overrides.write_text(json.dumps(overrides))
    args = ["destroy", instance] + (["--keep-data"] if keep_data else [])
    failed = cobox.cli(*args, code=1)
    assert "cleanup incomplete:" in failed.stderr
    assert "external cleanup timed out" in failed.stderr
    assert f"next: {shlex.join(['cobox', *args])}" in failed.stderr
    assert f"destroyed {instance}" not in failed.stdout
    row = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert row["state"] == "degraded" and row["uid"] == before["uid"]
    assert checkout.is_dir()
    assert any(
        lease["id"] == result["lease"]["id"] and not lease["released_at"] for lease in row["leases"]
    )
    attempt_id = re.search(r"attempt ([0-9a-f]{32});", failed.stderr).group(1)
    record = cobox.request("GET", f"/api/attempts/{attempt_id}").json()
    assert record["outcome"] == "failed"
    assert "Qdrant cleanup Job still running" in record["reason"]
    assert "private diagnostic tail" not in record["reason"]
    assert record["next_command"] == shlex.join(["cobox", *args])

    overrides.pop("stop")
    cobox.overrides.write_text(json.dumps(overrides))
    assert f"destroyed {instance}" in cobox.cli(*args).stdout
    row = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert row["state"] == "gone" and row["keep_data"] == keep_data
    assert not row["adapter_unknown"]


def test_gc_retries_cleanup_failure_with_backoff(cobox):
    result = deploy(cobox)
    instance = result["deployment"]["instance"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET namespace=?,state='ready' WHERE instance=?",
            (f"fake-{instance}", instance),
        )
        connection.commit()
    overrides = json.loads(cobox.overrides.read_text())
    overrides["stop"] = {"exit_code": 7, "json": {"schema": 1, "reason": "Qdrant timeout"}}
    cobox.overrides.write_text(json.dumps(overrides))
    cobox.cli("destroy", instance, code=1)
    cobox.cli("release", "--instance", instance, "--owner", "eval-run:contract", "--all")
    calls = (cobox.root / "adapter-calls.jsonl").read_text()
    assert instance not in json.loads(cobox.cli("gc", "--json").stdout)["deployments"]

    # Discovery may probe readiness; only stop calls count as cleanup attempts.
    def stops(text):
        return sum(json.loads(line)["command"] == "stop" for line in text.splitlines())

    assert stops((cobox.root / "adapter-calls.jsonl").read_text()) == stops(calls)
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE event SET message=json_set(message,'$.retry_at','2000-01-01T00:00:00Z') "
            "WHERE subject=? AND kind='deployment.cleanup_failed'",
            (instance,),
        )
        connection.commit()
    overrides.pop("stop")
    cobox.overrides.write_text(json.dumps(overrides))
    retry = json.loads(cobox.cli("gc", "--json").stdout)
    assert instance in retry["deployments"], retry
    row = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert row["state"] == "gone" and not row["adapter_unknown"]


def test_gc_backs_off_gone_fork_cleanup(cobox):
    result = deploy(cobox)
    row = result["deployment"]
    instance = row["instance"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET namespace=?,state='gone',created_at='2000-01-01T00:00:00Z' "
            "WHERE instance=?",
            (f"fake-{instance}", instance),
        )
        for kind, message in (
            ("deployment.gone", "destroyed"),
            ("deployment.destroyed", json.dumps({"uid": row["uid"]})),
        ):
            connection.execute(
                "INSERT INTO event(ts,kind,subject,message) VALUES ('2000-01-02T00:00:00Z',?,?,?)",
                (kind, instance, message),
            )
        connection.commit()
    overrides = json.loads(cobox.overrides.read_text())
    overrides["stop"] = {"exit_code": 7}
    cobox.overrides.write_text(json.dumps(overrides))
    first = json.loads(cobox.cli("gc", "--json").stdout)
    assert first["errors"], first
    calls = (cobox.root / "adapter-calls.jsonl").read_text()
    json.loads(cobox.cli("gc", "--json").stdout)

    def stops(text):
        return sum(json.loads(line)["command"] == "stop" for line in text.splitlines())

    assert stops((cobox.root / "adapter-calls.jsonl").read_text()) == stops(calls)
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE event SET message=json_set(message,'$.retry_at','2000-01-01T00:00:00Z') "
            "WHERE subject=? AND kind='deployment.cleanup_failed'",
            (instance,),
        )
        connection.commit()
    overrides.pop("stop")
    cobox.overrides.write_text(json.dumps(overrides))
    retry = json.loads(cobox.cli("gc", "--json").stdout)
    assert any(item["resource"].startswith("fork ") for item in retry["reclaim"]), retry
    assert not Path(row["checkout_path"]).exists()
    final = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert final["state"] == "gone" and not final["adapter_unknown"]


@pytest.mark.parametrize("guard", ["legacy", "protected", "pinned"])
def test_gone_destroy_worker_refuses_held_or_legacy_leftovers(cobox, guard):
    cobox.register()
    cobox.stop()
    missing = str(cobox.root / "removed-fork")
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        databases = json.loads(
            connection.execute(
                "SELECT databases FROM deployment WHERE instance='cf-probe'"
            ).fetchone()[0]
        )
        connection.execute(
            "UPDATE deployment SET state='gone', checkout_path=?, fork_created=1, "
            "protected=?, pinned=?, app_contract=? WHERE instance='cf-probe'",
            (
                missing,
                int(guard == "protected"),
                int(guard == "pinned"),
                None if guard == "legacy" else 1,
            ),
        )
        connection.commit()
    database_path = cobox.root / "databases.json"
    database_path.write_text(json.dumps({name: "" for name in databases.values()}))
    cobox.start()
    plan = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
    entries = [entry for entry in plan["unclaimed"] if entry["kind"] == "database"]
    assert {entry["name"] for entry in entries} == set(databases.values())
    assert all("DROP DATABASE" not in entry["next"] for entry in entries)
    if guard == "pinned":
        assert all("cobox unpin cf-probe" in entry["next"] for entry in entries)
    elif guard == "protected":
        assert all("protected config" in entry["next"] for entry in entries)
    else:
        assert all("cobox forget cf-probe" in entry["next"] for entry in entries)
    operation = cobox.request("DELETE", "/api/deployments/cf-probe", status=202).json()["operation"]
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        operation = cobox.request("GET", f"/api/operations/{operation['id']}").json()
        if operation["state"] in {"succeeded", "failed"}:
            break
        time.sleep(0.05)
    assert operation["state"] == "failed", operation
    if guard != "legacy":
        assert guard in operation["error"]
    cobox.cli("destroy", "cf-probe", code=1)
    row = cobox.request("GET", "/api/deployments/cf-probe").json()
    assert row["state"] == "gone" and row["checkout_path"] == missing
    assert row["legacy"] == (guard == "legacy")
    assert json.loads(database_path.read_text()) == {name: "" for name in databases.values()}


# The provider gate ignores job class; ingest also needs its admission limit.
@pytest.mark.parametrize("job_class", ["eval", "ingest"])
def test_legacy_ready_deployment_jobs_pass_provider_gate(cobox, job_class):
    cobox.discover_registered()
    cobox.stop()
    adapter_log = cobox.root / "legacy-adapter-calls"
    cobox.env["FAKEAPP_LOG"] = str(adapter_log)
    (cobox.root / "cobox.yaml").unlink()
    cobox.config.write_text(
        cobox.config.read_text().replace(
            "[classes.ingest]\nenabled = false", "[classes.ingest]\nenabled = true"
        )
    )
    cobox.start()
    assert cobox.request("GET", "/api/deployments/cf-probe").json()["legacy"]
    answer = cobox.request("POST", "/api/deployments/cf-probe/provider-check").json()
    assert answer["result"] == "unavailable"
    assert "legacy deployment" in cobox.cli("check", "cf-probe", code=1).stdout
    job = cobox.request(
        "POST",
        "/api/jobs",
        status=201,
        json={
            "class": job_class,
            "owner": "legacy-client",
            "argv": ["/bin/true"],
            "deployment_instance": "cf-probe",
            "detach": True,
        },
    ).json()
    assert cobox.wait_job(job["id"])["state"] == "succeeded"
    calls = adapter_log.read_text().splitlines() if adapter_log.exists() else []
    assert not any(json.loads(line)["command"] == "provider-check" for line in calls)


@pytest.mark.parametrize("all_available", [False, True])
@pytest.mark.parametrize("fresh", [False, True])
def test_legacy_admission_hold_waits_for_fresh_available_namespace(cobox, all_available, fresh):
    cobox.register()
    cobox.stop()
    (cobox.root / "cobox.yaml").unlink()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("UPDATE deployment SET namespace='cf-startup',app_contract=NULL")
        connection.commit()
    (cobox.root / "startup-deployments.json").write_text(
        json.dumps(
            {
                "fresh": fresh,
                "items": [
                    {
                        "metadata": {"uid": "startup-a", "generation": 1},
                        "spec": {"replicas": 1},
                        "status": {
                            "observedGeneration": 1,
                            "updatedReplicas": 1,
                            "availableReplicas": 1,
                        },
                    },
                    {
                        "metadata": {"uid": "startup-b", "generation": 1},
                        "spec": {"replicas": 1},
                        "status": {
                            "observedGeneration": 1,
                            "updatedReplicas": 1,
                            "availableReplicas": int(all_available),
                        },
                    },
                ],
            }
        )
    )
    cobox.start()
    result = cobox.cli(
        "_admission-hold", "--instance", "cf-probe", "--pid", str(os.getpid()), "--timeout", "1s"
    )
    assert ("namespace Deployments are available" in result.stdout) == (all_available and fresh)
    assert ("not ready after 1s" in result.stdout) == (not (all_available and fresh))
    assert cobox.request("GET", "/api/deployments/cf-probe").json()["legacy"]


def test_unknown_discovery_preserves_known_readiness_and_deduplicates_events(cobox):
    cobox.register()
    cobox.stop()
    cobox.overrides.write_text(
        json.dumps(
            {
                "discover": {"exit_code": 7, "stderr": "discovery unavailable"},
                "ready": {
                    "json": {
                        "schema": 1,
                        "state": "ready",
                        "revision": cobox.revision,
                        "configuration_default": True,
                    }
                },
            }
        )
    )
    for _ in range(2):
        cobox.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            row = cobox.request("GET", "/api/deployments/cf-probe").json()
            if row["state"] == "ready" and row["revision"] == cobox.revision:
                break
            time.sleep(0.025)
        assert row["state"] == "ready" and row["revision"] == cobox.revision
        cobox.stop()
    cobox.start()
    events = cobox.request("GET", "/api/events", params={"limit": 1000}).json()
    assert len([e for e in events if e["kind"] == "adapter.unknown"]) == 1
    assert len([e for e in events if e["kind"] == "discovery.unknown"]) == 1


def app_git(cobox, *args):
    return subprocess.run(
        [
            "git",
            "-C",
            str(cobox.root),
            "-c",
            "user.name=Conformance",
            "-c",
            "user.email=conformance@example.invalid",
            *args,
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def adapter_calls(cobox, command):
    log = cobox.root / "adapter-calls.jsonl"
    if not log.exists():
        return []
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    return [row for row in rows if row["command"] == command]


def test_discovery_reads_the_app_repository_at_origin_main(cobox):
    """The repository's working tree may lag or lack cobox.yaml; discovery reads origin/main,
    and a repository without it is refused with the fetch to run."""
    cobox.stop()
    app_git(cobox, "rm", "-q", "cobox.yaml")
    app_git(cobox, "commit", "-qm", "The working tree drifts from origin/main")
    (cobox.root / "adapter-calls.jsonl").unlink(missing_ok=True)
    cobox.start()
    deadline = time.monotonic() + 10
    while not (calls := adapter_calls(cobox, "discover")) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert calls, cobox.log_path.read_text()
    checkout = Path(calls[0]["checkout"])
    assert checkout.resolve() != cobox.root.resolve()
    assert (checkout / "cobox.yaml").is_file()
    assert app_git(cobox, "-C", str(checkout), "rev-parse", "HEAD") == cobox.revision
    events = cobox.request("GET", "/api/events", params={"limit": 1000}).json()
    assert not [e for e in events if e["kind"] == "discovery.unknown"]

    cobox.stop()
    app_git(cobox, "update-ref", "-d", "refs/remotes/origin/main")
    cobox.start()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        events = cobox.request("GET", "/api/events", params={"limit": 1000}).json()
        unknown = [e for e in events if e["kind"] == "discovery.unknown"]
        if unknown:
            break
        time.sleep(0.05)
    [event] = unknown
    assert f"app repository {cobox.root} has no origin/main" in event["message"]
    assert f"next: git -C {cobox.root} fetch origin" in event["message"]


@pytest.mark.parametrize("result", ["ok", "transient", "permanent", "unavailable"])
def test_provider_check_cli_output_and_exit_code(cobox, result):
    cobox.discover_registered()
    overrides = json.loads(cobox.overrides.read_text())
    payload = {
        "schema": 1,
        "result": result,
        "reason": None if result == "ok" else "provider check reason",
        "routes": [{"route": "chat", "endpoint": "fake-provider", "status": result}],
    }
    overrides["provider-check"] = {"json": payload}
    cobox.overrides.write_text(json.dumps(overrides))
    exit_code = 0 if result == "ok" else 1
    answer = json.loads(cobox.cli("check", "cf-probe", "--json", code=exit_code).stdout)
    assert answer == {**payload, "ingress_url": "http://cf-probe.test:8088"}
    output = cobox.cli("check", "cf-probe", code=exit_code).stdout
    assert "chat" in output and "fake-provider" in output and result in output


def test_unknown_provider_diagnostics_change_only_with_the_cause(cobox):
    cobox.discover_registered()
    overrides = json.loads(cobox.overrides.read_text())
    for reason in ["same", "same", "changed"]:
        overrides["provider-check"] = {"exit_code": 7, "stderr": reason}
        cobox.overrides.write_text(json.dumps(overrides))
        result = cobox.request("POST", "/api/deployments/cf-probe/provider-check").json()
        assert result["result"] == "transient"
    events = cobox.request("GET", "/api/events", params={"limit": 1000}).json()
    assert len([e for e in events if e["kind"] == "adapter.unknown"]) == 2


def test_degraded_deploy_stays_degraded_across_reconcile_restarts(cobox):
    cobox.discover_registered()
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET kind='cobox', state='degraded', ready_at=NULL, "
            "notes='deploy unit stopped before readiness', deploy_unit_name='stopped', "
            "created_at='2000-01-01T00:00:00Z'"
        )
        connection.commit()
    cobox.overrides.write_text(
        json.dumps(
            {
                "ready": {
                    "json": {
                        "schema": 1,
                        "state": "starting",
                        "reason": "namespace has no deployments",
                    }
                },
            }
        )
    )
    for _ in range(2):
        cobox.start()
        row = cobox.request("GET", "/api/deployments/cf-probe").json()
        assert row["state"] == "degraded" and row["notes"] == "deploy unit stopped before readiness"
        cobox.stop()
    cobox.start()
    events = cobox.request("GET", "/api/events", params={"limit": 1000}).json()
    assert not [e for e in events if e["kind"] in {"deployment.starting", "deployment.degraded"}]


def test_destroy_removes_a_degraded_deploy_that_was_never_described(cobox):
    cobox.discover_registered()
    cobox.stop()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET kind='cobox', state='degraded', ready_at=NULL, "
            "namespace='', release='', databases='{}', ports='{}', "
            "notes='deploy unit stopped before readiness', deploy_unit_name='stopped', "
            "created_at='2000-01-01T00:00:00Z' WHERE instance='cf-probe'"
        )
        connection.commit()
    (cobox.root / "discover-registered").unlink()
    cobox.start()
    before = cobox.request("GET", "/api/deployments/cf-probe").json()
    assert before["state"] == "degraded" and not before["namespace"] and not before["legacy"]

    cobox.cli("destroy", "cf-probe")

    row = cobox.request("GET", "/api/deployments/cf-probe").json()
    assert row["state"] == "gone" and row["uid"] == before["uid"]
    assert row["notes"] == "destroyed before describe"


def test_malformed_registration_is_refused_without_reclassifying_or_replacing(cobox):
    instance = cobox.register()
    before = cobox.request("GET", f"/api/deployments/{instance}").json()
    (cobox.root / "cobox.yaml").write_text("schema: [invalid")
    result = cobox.request(
        "POST",
        "/api/deployments/register",
        status=409,
        json={"instance": instance, "checkout": str(cobox.root), "owner": "replacement"},
    )
    assert "invalid YAML" in result.json()["detail"]
    after = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert not after["legacy"] and after["owner"] == before["owner"]
    assert after["databases"] == before["databases"]


def test_interleaved_unknown_provider_events_are_durable_and_deduplicated(cobox):
    instance = cobox.register()
    for reason in ("A", "B", "A", "B"):
        cobox.overrides.write_text(
            json.dumps({"provider-check": {"exit_code": 7, "stderr": reason}})
        )
        answer = cobox.request("POST", f"/api/deployments/{instance}/provider-check").json()
        assert answer["result"] == "transient"
    events = cobox.request("GET", "/api/events", params={"limit": 1000}).json()
    for kind in ("adapter.unknown", "provider.check.transient"):
        relevant = [
            event for event in events if event["kind"] == kind and event["subject"] == instance
        ]
        assert len(relevant) == 4
    row = cobox.request("GET", f"/api/deployments/{instance}").json()
    assert isinstance(row["adapter_unknown_sources"], dict)
    status = cobox.request("GET", "/api/status").json()
    assert status["orphaned_tilt_proxies"] == []
    assert "Orphaned" not in cobox.client.get("/").text


def test_admit_reports_hold_configuration_failure(cobox):
    bad_config = cobox.root / "invalid-worker-config.toml"
    bad_config.write_text('repository = "relative-path"\n')
    cobox.env["COBOX_CONFIG"] = str(bad_config)
    result = cobox.cli(
        "admit",
        "--instance",
        "cf-probe",
        "--checkout",
        str(cobox.root),
        "--pid",
        str(os.getpid()),
        "--timeout",
        "1s",
        code=1,
    )
    assert "startup admission configuration failed:" in result.stderr
    assert "repository must be an absolute path" in result.stderr
    assert "admitted cf-probe" not in result.stderr
    assert "Traceback" not in result.stderr
    jobs = cobox.request("GET", "/api/jobs").json()
    job = cobox.wait_job(jobs[0]["id"])
    assert job["state"] == "failed" and job["exit_code"] == 1
    log = cobox.request("GET", f"/api/jobs/{job['id']}/log").text
    assert "startup admission configuration failed:" in log


def prepare_retarget(cobox, with_fixture=False, stamp="owned", *, caller_checkout=False):
    checkout = cobox.root / ("supplied" if caller_checkout else "forks/cf-eval")
    if caller_checkout:
        subprocess.run(["git", "clone", "--quiet", str(cobox.root), str(checkout)], check=True)
    scheduled = deploy(cobox, checkout=checkout if caller_checkout else None)
    original_uid = scheduled["deployment"]["uid"]
    daemon_id = cobox.request("GET", "/api/version").json()["daemon_id"]
    # The deployment shim leaves startup to the scenario. Seed a failed apply
    # against this scenario's clean fork, with its own released lease.
    (checkout / ".git" / "info" / "exclude").write_text("local.secrets.env\n")
    fixture_id = "recovery-fixture" if with_fixture else None
    if with_fixture:
        artifacts = cobox.root / "recovery-artifacts"
        artifacts.mkdir()
        (artifacts / "state.json").write_text("{}")
        (artifacts / "receipt.json").write_text(json.dumps({"state_file": "state.json"}))
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        if with_fixture:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,migrations_tree,state,created_at,"
                "artifacts_dir,template_databases) VALUES (?, 'tiny', 'fake:abc', 'MISSING',"
                "'ready','2026-01-01T00:00:00Z',?,?)",
                (fixture_id, str(artifacts), json.dumps({"product": "recovery_template"})),
            )
        connection.execute(
            "UPDATE deployment SET state='degraded', revision=checkout_revision, "
            "notes='retarget failed after apply',"
            "namespace='fake-cf-eval', databases=?, adapter_unknown=1,adapter_unknown_sources=?,"
            "fixture_id=?,fixture_verification='pending',"
            "target_identity=NULL,target_migrations_tree=NULL "
            "WHERE instance='cf-eval'",
            (
                json.dumps({"product": "fake_cf_eval", "audit": "audit_cf_eval"}),
                json.dumps({"retarget apply": "lost receipt"}),
                fixture_id,
            ),
        )
        connection.execute(
            "UPDATE lease SET released_at=created_at WHERE id=?", (scheduled["lease"]["id"],)
        )
        connection.commit()
    namespace_path = cobox.root / "namespaces" / "fake-cf-eval"
    namespace_path.parent.mkdir(exist_ok=True)
    namespace_path.write_text(
        json.dumps(
            {
                "metadata": {
                    "name": "fake-cf-eval",
                    "labels": {}
                    if stamp == "missing"
                    else {
                        "cobox/daemon": "s999" if stamp == "foreign" else daemon_id,
                        "cobox/deployment": original_uid,
                    },
                },
            }
        )
    )
    unit = "cobox-supervisor-cf-eval"
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET unit_name=?,tilt_attached=1 WHERE instance='cf-eval'", (unit,)
        )
        connection.commit()
    (cobox.units / (unit + ".json")).write_text(
        json.dumps(
            dict(
                pid=0,
                load_state="loaded",
                active_state="active",
                environment=dict(COBOX_DAEMON_ID=daemon_id, COBOX_DEPLOYMENT_UID=original_uid),
            )
        )
    )
    return original_uid, checkout, fixture_id


# Stamp refusals happen before fixture selection, so each refusal runs once.
@pytest.mark.parametrize(
    "stamp,with_fixture",
    [("owned", False), ("owned", True), ("missing", False), ("foreign", True)],
)
def test_named_same_revision_recovers_failed_retarget(cobox, with_fixture, stamp):
    original_uid, checkout, fixture_id = prepare_retarget(cobox, with_fixture, stamp)
    daemon_id = cobox.request("GET", "/api/version").json()["daemon_id"]
    reason = "Paused task upload-18 will replay on resume; run fakeapp cancel upload-18"
    cobox.overrides.write_text(
        json.dumps(
            {
                "retarget check": {
                    "quiet_after": 1,
                    "time_scale": 0.0001,
                    "quiet_reason": reason,
                    "busy_reason": "Started upload-17 blocks; run fakeapp cancel upload-17",
                }
            }
        )
    )
    args = [
        "deploy",
        "--instance",
        "cf-eval",
        "--rev",
        cobox.revision,
        "--fork",
        "--source",
        str(cobox.root),
        "--json",
    ]
    if with_fixture:
        args.extend(["--fixture", fixture_id])
    if stamp != "owned":
        refused = json.loads(cobox.cli(*args, code=3).stdout)
        blocker = refused["blockers"][0]
        assert "cannot be retargeted" in blocker["reason"]
        assert (
            "carries no cobox stamp" if stamp == "missing" else "owned by daemon s999"
        ) in blocker["reason"]
        unchanged = cobox.request("GET", "/api/deployments/cf-eval").json()
        assert unchanged["uid"] == original_uid and unchanged["state"] == "degraded"
        assert unchanged["adapter_unknown_sources"] == {"retarget apply": "lost receipt"}
        return
    if with_fixture:
        plan = json.loads(cobox.cli(*args, "--dry-run").stdout)
        assert plan["retarget_check"]["reason"] == reason
        assert reason in cobox.cli(*[arg for arg in args if arg != "--json"], "--dry-run").stdout
    result = json.loads(cobox.cli(*args).stdout)
    assert result["retarget_check"]["reason"] == reason
    checks = [
        json.loads(line)
        for line in (cobox.root / "adapter-calls.jsonl").read_text().splitlines()
        if json.loads(line)["command"] == "retarget check"
    ]
    assert checks and all(
        call["argv"][call["argv"].index("--wait") + 1] == "300" for call in checks
    )
    assert result["deployment"]["state"] == "ready"
    assert result["deployment"]["revision"] == cobox.revision
    assert result["deployment"]["uid"] == original_uid
    marker = json.loads((checkout / ".git" / "cobox-owner.json").read_text())
    assert marker == {
        "daemon": daemon_id,
        "deployment": original_uid,
        "instance": "cf-eval",
        "created": True,
    }
    assert result["deployment"]["adapter_unknown_sources"] == {}
    if with_fixture:
        assert result["deployment"]["fixture_verification"] == "ok"
        assert result["fixture_drift"]["summary"]
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            receipt = connection.execute(
                "SELECT result,details FROM fixture_receipt WHERE fixture_id=?", (fixture_id,)
            ).fetchone()
        assert receipt[0] == "ok" and json.loads(receipt[1])["target_rev"] == cobox.revision


# Every guard runs once, alternating --fixture; the busy-check refusal runs both
# ways. tests/test_retarget.py checks each gate refuses before the adapter runs.
@pytest.mark.parametrize(
    "with_fixture,guard",
    [
        (False, "owned"),
        (True, "owned"),
        (False, "other"),
        (True, "protected"),
        (False, "pinned"),
        (True, "caller_checkout"),
    ],
)
def test_named_retarget_refusal_commands(cobox, guard, with_fixture):
    prepare_retarget(cobox, with_fixture, caller_checkout=guard == "caller_checkout")
    before = cobox.request("GET", "/api/deployments/cf-eval").json()
    assert before["tilt_attached"] and before["unit_name"]
    reason = "Started upload-17 blocks the swap; run fakeapp cancel upload-17"
    cobox.overrides.write_text(
        json.dumps(
            {
                "retarget check": {
                    "quiet_after": 301,
                    "time_scale": 0.0001,
                    "quiet_reason": "quiet",
                    "busy_reason": reason,
                }
            }
        )
    )
    if guard == "pinned":
        cobox.cli("pin", "cf-eval")
    if guard == "protected":
        cobox.stop()
        cobox.config.write_text('protected = ["cf-eval"]\n' + cobox.config.read_text())
        cobox.start()
    args = [
        "deploy",
        "--instance",
        "cf-eval",
        "--rev",
        cobox.revision,
        "--fork",
        "--source",
        str(cobox.root),
        "--owner",
        "other" if guard == "other" else "eval-run:contract",
    ]
    if with_fixture:
        args.extend(["--fixture", "recovery-fixture"])
    refused = json.loads(cobox.cli(*args, "--json", code=3).stdout)
    blocker = refused["blockers"][0]
    expected = {
        "protected": "deployment is protected",
        "pinned": "deployment is pinned",
        "caller_checkout": "checkout is not recorded as a cobox-created fork",
    }
    assert expected.get(guard, reason) in blocker["reason"]
    if guard not in expected:
        assert blocker["evidence"]["elapsed_seconds"] == 300
    if guard == "caller_checkout":
        assert blocker["code"] == "caller_checkout"
        assert "cobox retargets only forks it created" in blocker["reason"]
        assert "deploy a fresh instance with --fork" in blocker["reason"]
        assert "cobox's destroy path, then redeploy under the same name" in blocker["reason"]
    commands = [item["command"] for item in blocker["evidence"]["alternatives"]]
    assert any("cobox deploy" in command and "--instance r" in command for command in commands)
    assert "cobox show cf-eval" in commands
    assert "cobox destroy cf-eval" not in commands
    text = cobox.cli(*args, code=3).stderr
    assert blocker["reason"] in text
    assert "cobox deploy" in text
    assert "cobox destroy cf-eval" not in text
    assert cobox.request("GET", "/api/deployments/cf-eval").json()["state"] == "degraded"
    if guard == "caller_checkout":
        after = cobox.request("GET", "/api/deployments/cf-eval").json()
        for field in ("revision", "checkout_revision", "checkout_path", "uid", "fork_created"):
            assert after[field] == before[field]
    assert not cobox.request("GET", "/api/jobs").json()


def test_detached_owned_retarget_refusal_offers_destroy(cobox):
    _, _, fixture_id = prepare_retarget(cobox, with_fixture=True)
    before = cobox.request("GET", "/api/deployments/cf-eval").json()
    (cobox.units / (before["unit_name"] + ".json")).unlink()
    detached = cobox.request("GET", "/api/deployments/cf-eval").json()
    assert detached["supervisor_state"] == "detached" and not detached["tilt_attached"]
    assert not detached["held"]
    assert not cobox.request("GET", "/api/jobs").json()
    subprocess.run(
        [
            "git",
            "-C",
            str(cobox.root),
            "-c",
            "user.name=Conformance",
            "-c",
            "user.email=conformance@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "Next",
        ],
        check=True,
    )
    refused = json.loads(
        cobox.cli(
            "deploy",
            "--instance",
            "cf-eval",
            "--rev",
            "HEAD",
            "--fork",
            "--source",
            str(cobox.root),
            "--owner",
            "eval-run:contract",
            "--fixture",
            fixture_id,
            "--json",
            code=3,
        ).stdout
    )
    blocker = refused["blockers"][0]
    assert blocker["code"] == "not_attached"
    commands = [item["command"] for item in blocker["evidence"]["alternatives"]]
    assert "cobox destroy cf-eval" in commands
    assert "cobox show cf-eval" in commands
    assert any("cobox deploy" in command and "--instance r" in command for command in commands)


@pytest.mark.parametrize("live_lease", [False, True])
def test_supplied_checkout_refusals_and_same_name_redeploy(cobox, live_lease):
    original_uid, checkout, _fixture = prepare_retarget(cobox, caller_checkout=True)
    if live_lease:
        cobox.cli("lease", "cf-eval", "--owner", "another", "--ttl", "1h")
    subprocess.run(
        [
            "git",
            "-C",
            str(cobox.root),
            "-c",
            "user.name=Conformance",
            "-c",
            "user.email=conformance@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "Next",
        ],
        check=True,
    )
    target = subprocess.check_output(
        ["git", "-C", str(cobox.root), "rev-parse", "HEAD"], text=True
    ).strip()
    before = cobox.request("GET", "/api/deployments/cf-eval").json()
    assert before["kind"] == "cobox" and not before["fork_created"]
    args = [
        "deploy",
        "--instance",
        "cf-eval",
        "--rev",
        target,
        "--owner",
        "eval-run:contract",
        "--source",
        str(cobox.root),
    ]
    supplied = cobox.cli(*args, "--checkout", str(checkout), code=1).stderr
    retarget = json.loads(cobox.cli(*args, "--fork", "--json", code=3).stdout)
    blocker = retarget["blockers"][0]
    assert blocker["code"] == "caller_checkout"
    assert blocker["reason"] in supplied
    assert "cobox's destroy path, then redeploy under the same name" in supplied
    assert "next: cobox deploy" in supplied and "next: cobox show" not in supplied
    assert f"--source {cobox.root}" in supplied
    assert not any("cobox destroy" in a["command"] for a in blocker["evidence"]["alternatives"])
    after = cobox.request("GET", "/api/deployments/cf-eval").json()
    for field in ("revision", "checkout_revision", "checkout_path", "uid", "fork_created"):
        assert after[field] == before[field]
    assert not cobox.request("GET", "/api/jobs").json()
    assert (
        subprocess.check_output(
            ["git", "-C", str(checkout), "rev-parse", "HEAD"], text=True
        ).strip()
        == cobox.revision
    )

    if live_lease:
        cobox.cli("release", "--instance", "cf-eval", "--owner", "another", "--all")
    cobox.cli("destroy", "cf-eval")
    assert cobox.request("GET", "/api/deployments/cf-eval").json()["state"] == "gone"
    redeployed = cobox.request(
        "POST",
        "/api/deployments",
        status=201,
        json=dict(
            instance="cf-eval",
            rev=target,
            owner="eval-run:contract",
            ttl="1h",
            source=str(cobox.root),
            checkout=str(checkout),
        ),
    ).json()
    assert redeployed["deployment"]["instance"] == "cf-eval"
    assert redeployed["deployment"]["uid"] != original_uid
    assert redeployed["deployment"]["checkout_revision"] == target
    assert not redeployed["deployment"]["fork_created"]
    assert (
        subprocess.check_output(
            ["git", "-C", str(checkout), "rev-parse", "HEAD"], text=True
        ).strip()
        == target
    )


@pytest.mark.parametrize("requested", ["fixture", "none", "release"])
def test_named_refusal_fresh_command_preserves_request(cobox, requested):
    prepare_retarget(cobox, with_fixture=True)
    requested_fixture = "other-fixture" if requested == "fixture" else "recovery-fixture"
    if requested == "none":
        requested_fixture = None
    if requested == "fixture":
        artifacts = cobox.root / "other-artifacts"
        artifacts.mkdir()
        (artifacts / "state.json").write_text("{}")
        (artifacts / "receipt.json").write_text(json.dumps({"state_file": "state.json"}))
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,migrations_tree,state,created_at,"
                "artifacts_dir,template_databases) VALUES (?, 'tiny', 'fake:abc', 'MISSING',"
                "'ready','2026-01-01T00:00:00Z',?,?)",
                (requested_fixture, str(artifacts), json.dumps({"product": "other_template"})),
            )
            connection.commit()
    args = [
        "deploy",
        "--instance",
        "cf-eval",
        "--rev",
        cobox.revision,
        "--fork",
        "--source",
        str(cobox.root),
    ]
    if requested_fixture:
        args.extend(["--fixture", requested_fixture])
    if requested == "release":
        args.append("--release")
    result = json.loads(cobox.cli(*args, "--json", code=3).stdout)
    blocker = result["blockers"][0]
    commands = [item["command"] for item in blocker["evidence"]["alternatives"]]
    command = shlex.split(commands[0])
    assert command == [
        "cobox",
        "deploy",
        "--rev",
        cobox.revision,
        "--instance",
        command[5],
        "--fork",
        "--source",
        str(cobox.root),
        *(["--fixture", requested_fixture] if requested_fixture else []),
        *(["--release"] if requested == "release" else []),
    ]
    human = cobox.cli(*args, code=3).stderr
    # Each refusal offers a new valid name, preserving the requested shape.
    names = re.findall(r"--instance (r[0-9a-f]{7})", human)
    assert names
    human_command = [*command]
    human_command[5] = names[0]
    assert shlex.join(human_command) in human
    assert not cobox.request("GET", "/api/jobs").json()


@pytest.mark.parametrize("checkout", [False, True])
@pytest.mark.parametrize("dry_run", [False, True])
def test_recipe_without_fixture_refuses_before_admission(cobox, checkout, dry_run):
    cobox.overrides.write_text(
        json.dumps(
            {
                "fixture recipe": {
                    "json": {
                        "schema": 1,
                        "recipe": {"name": "trial-suite"},
                        "manual": False,
                        "state_file": None,
                        "timeouts": {"setup_s": 10, "prepare_s": 10, "verify_s": 10},
                    }
                }
            }
        )
    )
    args = [
        "deploy",
        "--rev",
        cobox.revision,
        "--recipe",
        "trial-suite",
        "--instance",
        "cf-trial",
        "--owner",
        "trial-owner",
        "--ttl",
        "15m",
        "--release",
        *(["--checkout", str(cobox.root)] if checkout else ["--fork"]),
        "--source",
        str(cobox.root),
        *(["--dry-run"] if dry_run else []),
    ]
    result = json.loads(cobox.cli(*args, "--json", code=3).stdout)
    assert result["action"] == "blocked"
    (blocker,) = result["blockers"]
    assert blocker["code"] == "recipe_has_no_fixture"
    assert "trial-suite" in blocker["reason"]
    assert "has no reusable fixture" in blocker["reason"]
    command = blocker["evidence"]["next_command"]
    retry = shlex.split(command)
    assert retry[:2] == ["cobox", "deploy"]
    expected = args.copy()
    recipe_index = expected.index("--recipe")
    del expected[recipe_index : recipe_index + 2]
    if dry_run:
        expected.remove("--dry-run")
    assert sorted(retry[1:]) == sorted(expected)
    assert command in blocker["reason"]
    assert result["fixture_drift"]["summary"] == blocker["reason"]
    assert result["fixture"] is None and result["deployment"] is None
    assert "build_command" not in result
    attempt = cobox.request("GET", f"/api/attempts/{result['attempt_id']}").json()
    assert attempt["reason_code"] == "recipe_has_no_fixture"
    assert attempt["next_command"] == command
    assert not attempt["next_command_fallback"]
    human = cobox.cli(*args, code=3)
    assert "has no reusable fixture" in human.stderr and command in human.stderr
    for route in ("jobs", "leases", "deployments", "fixtures"):
        assert cobox.request("GET", f"/api/{route}").json() == []
    assert not (cobox.root / "forks").exists()
    calls = [
        json.loads(line)["command"]
        for line in (cobox.root / "adapter-calls.jsonl").read_text().splitlines()
    ]
    assert "fixture inputs" not in calls
    assert not {"describe", "start", "fixture setup", "fixture prepare"}.intersection(calls)


@pytest.mark.parametrize("route", ["ensure", "build"])
def test_recipe_without_fixture_cannot_ensure_or_build(cobox, route):
    cobox.overrides.write_text(
        json.dumps(
            {
                "fixture recipe": {
                    "json": {
                        "schema": 1,
                        "recipe": {"name": "trial-suite"},
                        "manual": False,
                        "state_file": None,
                        "timeouts": {"setup_s": 1, "prepare_s": 1, "verify_s": 1},
                    }
                }
            }
        )
    )
    response = cobox.request(
        "POST",
        f"/api/fixtures/{route}",
        status=409,
        json={
            "recipe": "trial-suite",
            "rev": cobox.revision,
            "source": str(cobox.root),
        },
    ).json()["detail"]
    (blocker,) = response["blockers"]
    assert blocker["code"] == "recipe_has_no_fixture"
    assert "--recipe" not in shlex.split(blocker["evidence"]["next_command"])
    assert cobox.request("GET", "/api/jobs").json() == []
    assert cobox.request("GET", "/api/fixtures").json() == []


@pytest.mark.parametrize("answer", ["exit", "null-exit", "missing", "empty", "invalid-json"])
def test_unavailable_recipe_contract_is_not_no_fixture(cobox, answer):
    raw = {
        "schema": 1,
        "recipe": {"name": "trial-suite"},
        "manual": False,
        "state_file": None,
        "timeouts": {"setup_s": 1, "prepare_s": 1, "verify_s": 1},
    }
    override = {"json": raw}
    if answer == "exit":
        override = {"exit_code": 1}
    elif answer == "null-exit":
        override["exit_code"] = 1
    elif answer == "missing":
        del raw["state_file"]
    elif answer == "empty":
        raw["state_file"] = ""
    else:
        override["stdout"] = "not JSON"
    override["stderr"] = "cobox adapter fixture: recipe trial-suite has no fixture state_file"
    cobox.overrides.write_text(json.dumps({"fixture recipe": override}))
    result = cobox.request(
        "POST",
        "/api/deployments",
        status=409,
        json={
            "rev": cobox.revision,
            "recipe": "trial-suite",
            "fork": True,
            "source": str(cobox.root),
            "owner": "contract",
        },
    ).json()["detail"]
    assert result["blockers"][0]["code"] == "app_contract_unavailable"
    for route in ("jobs", "leases", "deployments", "fixtures"):
        assert cobox.request("GET", f"/api/{route}").json() == []


def test_fixture_inputs_selection_and_drift_contract(cobox):
    artifacts = cobox.root / "inputs-artifacts"
    artifacts.mkdir()
    (artifacts / "state.json").write_text("{}")
    (artifacts / "receipt.json").write_text('{"state_file":"state.json"}')
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "INSERT INTO fixture(id,corpus,identity,state,created_at,owner,artifacts_dir,"
            "template_databases,inputs,inputs_summary) VALUES "
            "('inputs-fixture','tiny','fake:abc','ready','2026-01-01T00:00:00Z','box',?,?,?,?)",
            (str(artifacts), '{"product":"template"}', "opaque:other", "other release"),
        )
        connection.commit()
    payload = {"recipe": "tiny", "rev": cobox.revision, "source": str(cobox.root), "dry_run": True}
    blocked = cobox.request("POST", "/api/fixtures/ensure", status=409, json=payload).json()[
        "detail"
    ]
    assert any(b["code"] == "inputs_changed" for b in blocked["blockers"]), blocked
    mismatch = next(b for b in blocked["blockers"] if b["code"] == "inputs_changed")
    assert mismatch["evidence"]["fixture_inputs"] == "opaque:other"
    assert mismatch["evidence"]["target_inputs"] == "sha256:fake-inputs"
    assert "Inputs differ" in blocked["fixture_drift"]["summary"]
    assert "cobox fixture build" in blocked["build_command"]
    fixture = cobox.request("GET", "/api/fixtures/inputs-fixture").json()
    assert fixture["inputs"] == "opaque:other" and fixture["inputs_summary"] == "other release"
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE fixture SET inputs='sha256:fake-inputs' WHERE id='inputs-fixture'"
        )
        connection.commit()
    reused = cobox.request("POST", "/api/fixtures/ensure", json=payload).json()
    assert reused["fixture_drift"]["inputs_match"] is True
    assert "Inputs match" in reused["fixture_drift"]["summary"]
    assert cobox.request("GET", "/api/jobs").json() == []
    assert cobox.request("GET", "/api/leases").json() == []
    # CLI preserves blocked exit status and the actionable build command.
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute("UPDATE fixture SET inputs='different' WHERE id='inputs-fixture'")
        connection.commit()
    cli = cobox.cli(
        "fixture",
        "ensure",
        "--recipe",
        "tiny",
        "--rev",
        cobox.revision,
        "--source",
        str(cobox.root),
        "--dry-run",
        code=3,
    )
    assert cli.returncode == 3
    assert "cobox fixture build --recipe tiny" in cli.stderr + cli.stdout


@pytest.mark.parametrize("unknown", [False, True])
def test_failed_start_stops_owned_job_and_preserves_resources(cobox, unknown):
    with cobox.config.open("a") as stream:
        stream.write(f'\n[readiness]\nceiling = "{6 if unknown else 30}s"\nno_progress = "1s"\n')
    cobox.overrides.write_text(
        json.dumps(
            {
                "start": {"sleep": 120},
                "ready": {"exit_code": 7}
                if unknown
                else {
                    "json": {
                        "schema": 1,
                        "state": "starting",
                        "reason": "building",
                        "progress": "finished-step",
                    }
                },
            }
        )
    )
    result = deploy(cobox)
    unit = result["deployment"]["deploy_unit_name"]
    unit_path = cobox.units / f"{unit}.json"
    record = json.loads(unit_path.read_text())
    unit_path.write_text(json.dumps({**record, "active_state": "active"}))
    with (cobox.root / "deploy-worker.log").open("w") as log:
        worker = subprocess.Popen(
            record["command"],
            cwd=cobox.root,
            env=cobox.env,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
        try:
            assert worker.wait(timeout=25) == 1, (cobox.root / "deploy-worker.log").read_text()
            row = cobox.request("GET", "/api/deployments/cf-eval").json()
            assert row["state"] == ("starting" if unknown else "degraded")
            failure = row["readiness_failure"]
            assert ("ceiling" if unknown else "no-progress") in failure
            assert "cobox deploy --instance cf-eval" in failure
            if unknown:
                assert row["adapter_unknown"] and "unknown since" in failure
            jobs = cobox.request("GET", "/api/jobs").json()
            start = next(job for job in jobs if job["deployment_instance"] == "cf-eval")
            assert start["state"] == "cancelled" and not start["slot_holding"]
            assert start["error"] == failure
            attempt = cobox.request("GET", f"/api/attempts/{result['attempt_id']}").json()
            assert attempt["outcome"] == "failed" and attempt["finished_at"]
            assert attempt["reason"] and failure.startswith(attempt["reason"])
            assert ("ceiling" if unknown else "no-progress") in attempt["reason"]
            assert "stderr=" not in attempt["reason"]
            assert attempt["next_command"].startswith("cobox deploy --instance cf-eval --rev ")
            events = cobox.request("GET", "/api/events").json()
            assert any(e["kind"] == "job.stopping" and e["message"] == failure for e in events)
            assert not any(e["kind"] == "job.requeued" for e in events)
            assert (cobox.root / "forks/cf-eval").is_dir()
            assert (cobox.root / "namespaces" / row["namespace"]).exists()
            calls = [
                json.loads(line)["command"]
                for line in (cobox.root / "adapter-calls.jsonl").read_text().splitlines()
            ]
            assert "stop" not in calls
        finally:
            if worker.poll() is None:
                os.killpg(worker.pid, signal.SIGTERM)
                worker.wait(timeout=5)


@pytest.mark.parametrize("through_operation", [False, True])
def test_deploy_client_prints_waits_and_exits_on_unknown_state_verdict(cobox, through_operation):
    version = cobox.request("GET", "/api/version").json()
    reads = []
    failure = (
        "readiness ceiling expired; adapter ready unknown since T; next: cobox destroy cf-wait"
    )

    class Handler(BaseHTTPRequestHandler):
        def respond(self, value):
            body = json.dumps(value).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/api/version":
                self.respond(version)
                return
            if self.path == "/api/operations/resuming":
                self.respond(
                    {
                        "id": "resuming",
                        "action": "resume",
                        "state": "failed" if len(reads) > 1 else "running",
                        "error": failure,
                    }
                )
                return
            assert self.path == "/api/deployments/cf-wait"
            reads.append(self.path)
            self.respond(
                {
                    "instance": "cf-wait",
                    "state": "starting",
                    "notes": "resume requested" if through_operation else "building",
                    "readiness_reason": "building",
                    "waiting": "pool B; inspect B" if len(reads) == 1 else None,
                    "readiness_failure": failure if len(reads) > 1 else None,
                    "adapter_unknown": len(reads) > 1,
                }
            )

        def do_POST(self):
            assert self.path == "/api/deployments"
            self.rfile.read(int(self.headers["Content-Length"]))
            self.respond(
                {
                    **(
                        {
                            "operation": {
                                "id": "resuming",
                                "state": "running",
                                "action": "resume",
                                "instance": "cf-wait",
                            }
                        }
                        if through_operation
                        else {}
                    ),
                    "deployment": {
                        "instance": "cf-wait",
                        "state": "starting",
                        "notes": "queued outside Cobox",
                        "waiting": "pool A; inspect A",
                    },
                }
            )

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.05), daemon=True)
    thread.start()
    try:
        result = subprocess.run(
            ["cobox", "deploy", "--rev", cobox.revision, "--fork", "--json"],
            env=cobox.env
            | {"COBOX_URL": f"http://127.0.0.1:{server.server_port}", "NO_PROXY": "*"},
            cwd=cobox.root,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert result.returncode == 1
        if through_operation:
            assert result.stdout == ""
        else:
            assert json.loads(result.stdout)["deployment"]["readiness_failure"] == failure
        assert "queued outside Cobox" in result.stderr and "building" in result.stderr
        assert "pool A; inspect A" in result.stderr and "pool B; inspect B" in result.stderr
        assert failure in result.stderr
        assert len(reads) == 2
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


# One case per path across the restart. Stale-ready runs with a readable answer,
# so the slot alone keeps the row starting; the unknown answer at each
# stale-ready and recovery step is covered without a restart in
# tests/test_readiness_recovery.py.
@pytest.mark.parametrize(
    "unknown,recover_ready,stale_ready,no_start_job",
    [
        (False, False, False, False),
        (True, False, False, False),
        (False, False, True, False),
        (False, True, False, False),
        (True, False, False, True),
    ],
)
def test_lost_readiness_worker_ceiling_survives_restart_and_answer_recovery(
    cobox, unknown, recover_ready, stale_ready, no_start_job
):
    def final_record(record):
        # Diagnose and step detail can finish after the durable outcome is frozen.
        return {key: value for key, value in record.items() if key not in {"detail", "steps"}}

    with cobox.config.open("a") as stream:
        stream.write('\n[readiness]\nceiling = "2h"\nno_progress = "20m"\n')
    cobox.overrides.write_text(
        json.dumps(
            {
                "start": {"sleep": 120},
                "ready": {"exit_code": 7}
                if unknown
                else {"json": {"schema": 1, "state": "starting", "reason": "building"}},
            }
        )
    )
    result = deploy(cobox)
    unit_path = cobox.units / f"{result['deployment']['deploy_unit_name']}.json"
    record = json.loads(unit_path.read_text())
    unit_path.write_text(json.dumps({**record, "active_state": "active"}))
    with (cobox.root / "lost-worker.log").open("w") as log:
        worker = subprocess.Popen(
            record["command"],
            cwd=cobox.root,
            env=cobox.env,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
        try:
            end = time.monotonic() + 20
            start = None
            while time.monotonic() < end:
                jobs = cobox.request("GET", "/api/jobs").json()
                start = next(
                    (
                        j
                        for j in jobs
                        if j["deployment_instance"] == "cf-eval" and j["state"] == "running"
                    ),
                    None,
                )
                if start:
                    break
                assert worker.poll() is None, (cobox.root / "lost-worker.log").read_text()
                time.sleep(0.05)
            assert start
            os.killpg(worker.pid, signal.SIGKILL)
            worker.wait(timeout=5)
            unit_path.write_text(json.dumps({**record, "active_state": "inactive"}))
            # The durable admission precedes a daemon restart; no worker clock remains.
            cobox.stop()
            if not recover_ready:
                with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
                    connection.execute(
                        "UPDATE job SET admitted_at='2000-01-01T00:00:00Z' WHERE id=?",
                        (start["id"],),
                    )
                    if stale_ready:
                        connection.execute("UPDATE deployment SET readiness_state='ready'")
                        connection.execute("UPDATE job SET slot_released_at='2000-01-01T00:00:00Z'")
                    if no_start_job:
                        # Simulate worker loss after namespace creation, before job submission.
                        connection.execute("DELETE FROM job WHERE id=?", (start["id"],))
                        connection.execute(
                            "UPDATE deployment SET created_at='2000-01-01T00:00:00Z'"
                        )
                    connection.commit()
            cobox.start()
            if no_start_job:
                end = time.monotonic() + 15
                while time.monotonic() < end:
                    row = cobox.request("GET", "/api/deployments/cf-eval").json()
                    if row["readiness_failure"]:
                        break
                    time.sleep(0.05)
                assert row["state"] == "starting" and row["adapter_unknown"]
                assert "stopped before readiness" in row["readiness_failure"]
                assert "next: cobox deploy" in row["readiness_failure"]
                assert cobox.request("GET", "/api/jobs").json() == []
                attempt_path = f"/api/attempts/{result['attempt_id']}"
                failed_attempt = cobox.request("GET", attempt_path).json()
                assert failed_attempt["outcome"] == "failed" and failed_attempt["finished_at"]
                cobox.overrides.write_text(
                    json.dumps({"ready": {"json": {"schema": 1, "state": "starting"}}})
                )
                end = time.monotonic() + 40
                while time.monotonic() < end:
                    row = cobox.request("GET", "/api/deployments/cf-eval").json()
                    if not row["adapter_unknown"] and row["state"] == "degraded":
                        break
                    time.sleep(0.05)
                assert row["state"] == "degraded" and row["readiness_failure"] is None
                cobox.overrides.write_text(
                    json.dumps(
                        {
                            "ready": {
                                "json": {
                                    "schema": 1,
                                    "state": "ready",
                                    "revision": cobox.revision,
                                    "configuration_default": True,
                                }
                            }
                        }
                    )
                )
                end = time.monotonic() + 40
                while time.monotonic() < end:
                    row = cobox.request("GET", "/api/deployments/cf-eval").json()
                    if row["state"] == "ready":
                        break
                    time.sleep(0.05)
                assert row["state"] == "ready" and row["readiness_failure"] is None
                assert not row["adapter_unknown"]
                assert all(lease["status"] == "released" for lease in row["leases"])
                assert final_record(cobox.request("GET", attempt_path).json()) == final_record(
                    failed_attempt
                )
                retry = deploy(cobox, instance=None)
                assert retry["deployment"]["instance"] == "cf-eval"
                retry_attempt = cobox.request("GET", f"/api/attempts/{retry['attempt_id']}").json()
                assert retry_attempt["outcome"] == "succeeded"
                return
            if recover_ready:
                # A dead observer gives readable app work its chance to finish.
                row = cobox.request("GET", "/api/deployments/cf-eval").json()
                assert row["state"] == "starting" and row["readiness_failure"] is None
                cobox.overrides.write_text(
                    json.dumps(
                        {
                            "ready": {
                                "json": {
                                    "schema": 1,
                                    "state": "ready",
                                    "revision": cobox.revision,
                                    "configuration_default": True,
                                }
                            }
                        }
                    )
                )
                end = time.monotonic() + 40
                while time.monotonic() < end:
                    row = cobox.request("GET", "/api/deployments/cf-eval").json()
                    job = cobox.request("GET", f"/api/jobs/{start['id']}").json()
                    if row["state"] == "ready" and job["slot_released_at"]:
                        break
                    time.sleep(0.05)
                assert row["state"] == "ready" and row["readiness_failure"] is None
                assert job["state"] == "running" and not job["slot_holding"]
                return
            end = time.monotonic() + 15
            while time.monotonic() < end:
                row = cobox.request("GET", "/api/deployments/cf-eval").json()
                job = cobox.request("GET", f"/api/jobs/{start['id']}").json()
                if row["readiness_failure"] and (stale_ready or job["state"] == "cancelled"):
                    break
                time.sleep(0.05)
            expected = "ceiling"
            assert expected in row["readiness_failure"]
            assert row["state"] == ("starting" if unknown or stale_ready else "degraded")
            if stale_ready:
                assert job["state"] == "running" and not job["slot_holding"]
                events = cobox.request("GET", "/api/events").json()
                assert not any(
                    e["kind"] == "job.stopping" and e["subject"] == start["id"] for e in events
                )
                attempt_path = f"/api/attempts/{result['attempt_id']}"
                failed_attempt = cobox.request("GET", attempt_path).json()
                assert failed_attempt["outcome"] == "failed" and failed_attempt["finished_at"]
                cobox.overrides.write_text(
                    json.dumps(
                        {
                            "ready": {
                                "json": {
                                    "schema": 1,
                                    "state": "ready",
                                    "revision": cobox.revision,
                                    "configuration_default": True,
                                }
                            }
                        }
                    )
                )
                end = time.monotonic() + 40
                while time.monotonic() < end:
                    row = cobox.request("GET", "/api/deployments/cf-eval").json()
                    if row["state"] == "ready":
                        break
                    time.sleep(0.05)
                assert row["state"] == "ready" and row["readiness_failure"] is None
                assert any(lease["status"] == "active" for lease in row["leases"])
                assert cobox.request("GET", f"/api/jobs/{start['id']}").json()["state"] == "running"
                assert final_record(cobox.request("GET", attempt_path).json()) == final_record(
                    failed_attempt
                )
                retry = deploy(cobox, instance=None)
                assert retry["deployment"]["instance"] == "cf-eval"
                retry_attempt = cobox.request("GET", f"/api/attempts/{retry['attempt_id']}").json()
                assert retry_attempt["outcome"] == "succeeded"
                return
            assert job["state"] == "cancelled" and not job["slot_holding"]
            assert expected in job["error"]
            attempt = cobox.request("GET", f"/api/attempts/{result['attempt_id']}").json()
            assert attempt["outcome"] == "failed" and attempt["finished_at"]
            assert attempt["reason"] and row["readiness_failure"].startswith(attempt["reason"])
            assert "ceiling" in attempt["reason"] and "stderr=" not in attempt["reason"]
            assert attempt["next_command"].startswith("cobox deploy --instance cf-eval --rev ")
            assert not Path(job["log_path"]).with_suffix(".env").exists()
            events = cobox.request("GET", "/api/events").json()
            stopping = next(
                e for e in events if e["kind"] == "job.stopping" and e["subject"] == start["id"]
            )
            cancelled = next(
                e for e in events if e["kind"] == "job.cancelled" and e["subject"] == start["id"]
            )
            assert stopping["id"] < cancelled["id"]
            if unknown:
                cobox.overrides.write_text(
                    json.dumps(
                        {
                            "ready": {
                                "json": {
                                    "schema": 1,
                                    "state": "ready",
                                    "revision": cobox.revision,
                                    "configuration_default": True,
                                }
                            }
                        }
                    )
                )
                end = time.monotonic() + 40
                while time.monotonic() < end:
                    row = cobox.request("GET", "/api/deployments/cf-eval").json()
                    if not row["adapter_unknown"]:
                        break
                    time.sleep(0.05)
                assert row["state"] == "degraded" and row["readiness_failure"]
        finally:
            if worker.poll() is None:
                os.killpg(worker.pid, signal.SIGKILL)
                worker.wait(timeout=5)
