"""CLI log reads and UTF-8 cursors through the job API."""

from contextlib import nullcontext
from pathlib import Path

import pytest
from app_support import submit_running
from command_support import assert_commands_parse
from test_api import client as client

from cobox import cli
from cobox.core import logs
from cobox.hangar.app.results import Ready
from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner, ProvisionError
from cobox.hangar.retarget import schedule_retarget
from cobox.tower.jobs import submit_job


def running_log(client, content):
    job = client.post("/api/jobs", json={"class": "other", "argv": ["true"]}).json()
    client.app.state.ledger.mark_job_running(job["id"])
    path = Path(job["log_path"])
    path.write_bytes(content)
    return job["id"], path


@pytest.mark.parametrize("tail,expected", [(None, "first\nlast €"), (1, "last €"), (0, "")])
def test_cli_job_logs_uses_parser_and_api(client, monkeypatch, capsys, tail, expected):
    job_id, _ = running_log(client, "first\nlast €".encode())
    requests = []
    client.event_hooks["request"].append(lambda request: requests.append(request))

    def read_client(*, read_only):
        assert read_only
        return nullcontext(client)

    monkeypatch.setattr(cli, "_client", read_client)
    argv = ["job", "logs", job_id]
    if tail is not None:
        argv += ["--tail", str(tail)]
    assert cli.main(argv) == 0
    assert capsys.readouterr().out == expected
    assert [(request.method, request.url.path) for request in requests] == [
        ("GET", f"/api/jobs/{job_id}/log")
    ]
    assert dict(requests[0].url.params) == {"tail": str(200 if tail is None else tail)}


def test_cli_job_logs_reports_unknown_job_through_cobox_errors(client, monkeypatch, capsys):
    monkeypatch.setattr(cli, "_client", lambda *, read_only: nullcontext(client))
    assert cli.main(["job", "logs", "missing"]) == 1
    error = capsys.readouterr().err
    assert error.startswith("cobox: ")
    assert "Client error" not in error


@pytest.mark.parametrize("split", [1, 2])
def test_cursor_keeps_incomplete_utf8_for_next_poll(client, split):
    encoded = "€".encode()
    job_id, path = running_log(client, b"before " + encoded[:split])
    route = f"/api/jobs/{job_id}/log"
    first = client.get(route, params={"since": 0})
    assert first.text == "before "
    assert int(first.headers["Cobox-Log-Offset"]) == len(b"before ")
    again = client.get(route, params={"since": first.headers["Cobox-Log-Offset"]})
    assert again.text == ""
    assert again.headers["Cobox-Log-Offset"] == first.headers["Cobox-Log-Offset"]
    with path.open("ab") as writer:
        writer.write(encoded[split:] + b" after")
    second = client.get(route, params={"since": first.headers["Cobox-Log-Offset"]})
    assert first.text + second.text == "before € after"
    assert int(second.headers["Cobox-Log-Offset"]) == path.stat().st_size


@pytest.mark.parametrize("ending", [b"\xe2", b"\xe2\x82", b"\xff", b"\xe2\xff"])
@pytest.mark.parametrize("state", ["succeeded", "failed", "cancelled"])
def test_finished_cursor_consumes_invalid_or_truncated_utf8(client, ending, state):
    job_id, path = running_log(client, b"prefix " + ending)
    route = f"/api/jobs/{job_id}/log"
    first = client.get(route, params={"since": 0})
    client.app.state.ledger.finish_job(job_id, state, exit_code=0)
    final = client.get(route, params={"since": first.headers["Cobox-Log-Offset"]})
    assert first.text + final.text == path.read_bytes().decode(errors="replace")
    assert int(final.headers["Cobox-Log-Offset"]) == path.stat().st_size
    assert client.get(route, params={"since": final.headers["Cobox-Log-Offset"]}).text == ""


def test_cursor_invalid_bytes_do_not_hold_back_valid_text(tmp_path):
    path = tmp_path / "log"
    path.write_bytes(b"before\xffafter\xe2")
    text, offset, trimmed = logs.read_since(path, limit=1024, since=0)
    assert text == "before�after" and offset == len(b"before\xffafter")
    assert not trimmed


def test_discovery_log_guidance_parses(config, ledger, managed):
    row = managed()
    ledger.set_deployment_state(row.instance, "starting")
    ledger.record_app_ready(row.instance, Ready({}, "starting"))
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET ready_at=NULL WHERE instance=?", (row.instance,))
    job = submit_running(
        ledger,
        config,
        job_class="build",
        owner="owner",
        argv=["start"],
        deployment_instance=row.instance,
        unit_name=row.unit_name,
    )
    ledger.finish_job(job.id, "failed", exit_code=7)
    Discovery(config).reconcile_deploy_requests(ledger)
    reason = ledger.get_deployment(row.instance).readiness_failure
    assert f"cobox job logs {job.id}" in reason
    assert_commands_parse(reason)


def test_retarget_log_guidance_parses(config, ledger, managed, app_repo, app_revision):
    row = managed()

    def failed_job(*args, **kwargs):
        job = submit_job(*args, **kwargs)
        return ledger.finish_job(job.id, "failed", exit_code=7, error="start failed")

    worker = Provisioner(config, ledger, Discovery(config), job_submitter=failed_job)
    with pytest.raises(ProvisionError) as error:
        schedule_retarget(
            worker, row.instance, revision=app_revision, source=app_repo, owner="owner"
        )
    assert f"cobox job logs {ledger.list_jobs()[0].id}" in str(error.value)
    assert_commands_parse(str(error.value))


def test_final_log_read_failure_guidance_parses(client, capsys):
    job_id, _ = running_log(client, b"log")
    client.app.state.ledger.finish_job(job_id, "failed", exit_code=7)

    # A negative cursor response header exercises the stream's recorded failure
    # guidance without replacing the real parser or API routes.
    def bad_cursor(response):
        if response.url.path.endswith("/log"):
            response.headers["Cobox-Log-Offset"] = "-1"

    client.event_hooks["response"].append(bad_cursor)
    assert cli._stream_job(client, job_id) == 7
    assert_commands_parse(capsys.readouterr().err)


def test_fixture_worker_log_respects_log_max_bytes_and_separates_stages(client, monkeypatch):
    from dataclasses import replace

    from cobox.fixtures.manager import _WorkerLog

    job_id, path = running_log(client, b"")
    config = replace(
        client.app.state.config,
        recording=replace(client.app.state.config.recording, log_max_bytes=200),
    )
    monkeypatch.setattr(client.app.state.jobs, "_config", config)

    with path.open("a", encoding="utf-8") as stream:
        log = _WorkerLog(config, stream=stream)
        log.stage("running fixture prepare (instance builder)")
        log.write("partial line without newline")
        log.stage("running fixture verify --smoke (instance builder)")

    content = path.read_text(encoding="utf-8")
    assert "partial line without newline\n[" in content

    # Large streamed stderr remains bounded by recording.log_max_bytes on read.
    with path.open("a", encoding="utf-8") as stream:
        log = _WorkerLog(config, stream=stream)
        for index in range(20):
            log.write(f"prepare progress line {index:02d}: " + "x" * 20 + "\n")

    response = client.get(f"/api/jobs/{job_id}/log", params={"tail": 200})
    assert response.status_code == 200
    assert "[... log trimmed ...]" in response.text
    assert "running fixture prepare (instance builder)" in response.text
    assert "prepare progress line 19:" in response.text
    assert len(response.text.encode("utf-8")) <= 200
