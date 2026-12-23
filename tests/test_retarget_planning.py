import json
import shlex
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest
from app_support import seed_fixture, submit_running
from test_adapter_flows import retarget_case as retarget_case

from cobox.hangar.discovery import Discovery
from cobox.hangar.provision import Provisioner
from cobox.hangar.retarget import retarget_deployment, run_admitted
from cobox.hangar.reuse import ReuseBlocked


@pytest.mark.parametrize("with_fixture", [False, True])
@pytest.mark.parametrize("quiet_after", [1, 301])
@pytest.mark.parametrize("owner", ["owner", "other"])
def test_named_planning_waits_before_claiming(
    config, ledger, retarget_case, adapter_overrides, with_fixture, quiet_after, owner
):
    row, source, revision, log = retarget_case
    fixture = seed_fixture(config, ledger, row.revision) if with_fixture else None
    if fixture:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET fixture_id=? WHERE instance=?", (fixture.id, row.instance)
            )
    busy = "Started work upload-17 blocks the swap; run fakeapp cancel upload-17"
    quiet = "Paused upload-18 will replay on resume; run fakeapp cancel upload-18"
    adapter_overrides(
        **{
            "retarget check": {
                "quiet_after": quiet_after,
                "time_scale": 0.0001,
                "busy_reason": busy,
                "quiet_reason": quiet,
            }
        }
    )

    def submit(*args, **kwargs):
        # Planning must leave the deployment unclaimed and hold no retarget lock.
        assert ledger.get_deployment(row.instance).state == "ready"
        assert ledger.list_leases() == [] and ledger.list_jobs() == []
        assert not list(config.state_dir.glob("retarget-*.lock"))
        job = submit_running(*args, **kwargs)
        payload = json.loads(kwargs["argv"][-1])
        assert run_admitted(provisioner, payload) == 0
        ledger.finish_job(job.id, "succeeded", exit_code=0)
        return ledger.get_job(job.id)

    provisioner = Provisioner(config, ledger, Discovery(config), job_submitter=submit)

    def deploy():
        return provisioner.choose_deployment(
            fixture_id=fixture.id if fixture else None,
            revision=revision,
            source=source,
            owner=owner,
            ttl="1h",
            instance=row.instance,
        )

    if quiet_after > 300:
        with pytest.raises(ReuseBlocked) as error:
            deploy()
        blocker = error.value.result["blockers"][0]
        assert busy in blocker["reason"] and busy in str(error.value)
        assert blocker["evidence"]["elapsed_seconds"] == 300
        commands = [a["command"] for a in blocker["evidence"]["alternatives"]]
        assert any("cobox deploy" in command and "--instance" in command for command in commands)
        assert f"cobox destroy {row.instance}" not in commands
        assert ledger.list_leases() == [] and ledger.list_jobs() == []
        assert ledger.get_deployment(row.instance).state == "ready"
    else:
        result = deploy()
        assert result["deployment"]["revision"] == revision
        assert result["retarget_check"]["reason"] == quiet
        assert result["retarget_check"]["allowed"] is True
    checks = [
        json.loads(line)
        for line in log.read_text().splitlines()
        if json.loads(line)["command"] == "retarget check"
    ]
    assert [call["argv"][call["argv"].index("--wait") + 1] for call in checks] == (
        ["300"] if quiet_after > 300 else ["300", "300"]
    )
    events = [
        json.loads(event.message)
        for event in ledger.list_events(100)
        if event.kind == "deployment.retarget_decision"
    ]
    assert all("retarget_check" not in event for event in events)
    assert events and all(
        event["reason"] == (busy if quiet_after > 300 else quiet) for event in events
    )


@pytest.mark.parametrize("with_fixture", [False, True])
def test_automatic_planning_does_not_wait(
    config, ledger, retarget_case, adapter_overrides, with_fixture
):
    row, source, revision, log = retarget_case
    fixture = seed_fixture(config, ledger, row.revision) if with_fixture else None
    if fixture:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET fixture_id=? WHERE instance=?", (fixture.id, row.instance)
            )
    adapter_overrides(
        **{
            "retarget check": {
                "quiet_after": 1,
                "time_scale": 0.0001,
                "busy_reason": "busy; run fakeapp cancel upload-17",
                "quiet_reason": "quiet",
            }
        }
    )
    result = Provisioner(config, ledger, Discovery(config)).choose_deployment(
        fixture_id=fixture.id if fixture else None,
        revision=revision,
        source=source,
        owner="owner",
        ttl="1h",
    )
    assert result is None
    checks = [
        json.loads(line)
        for line in log.read_text().splitlines()
        if json.loads(line)["command"] == "retarget check"
    ]
    assert len(checks) == 1
    assert checks[0]["argv"][checks[0]["argv"].index("--wait") + 1] == "0"


def test_admitted_job_rechecks_after_planning(config, ledger, retarget_case, adapter_overrides):
    row, source, revision, log = retarget_case
    provisioner = Provisioner(config, ledger, Discovery(config), job_submitter=submit_running)
    result = provisioner.choose_deployment(
        fixture_id=None,
        revision=revision,
        source=source,
        owner="owner",
        ttl="1h",
        instance=row.instance,
        wait=False,
    )
    reason = "New work upload-19 blocks the swap; run fakeapp cancel upload-19"
    adapter_overrides(
        **{
            "retarget check": {
                "json": {"schema": 1, "allowed": False, "reason": reason, "evidence": {}},
            }
        }
    )
    job = ledger.get_job(result["job"]["id"])
    payload = json.loads(json.loads(job.argv)[-1])
    assert run_admitted(provisioner, payload) == 3
    current = ledger.get_deployment(row.instance)
    assert current.state == row.state and current.revision == row.revision
    assert ledger.get_lease(result["lease"]["id"]).released_at
    decision = next(
        json.loads(event.message)
        for event in ledger.list_events(100)
        if event.kind == "deployment.retarget_decision"
    )
    assert decision["stage"] == "admitted" and decision["reason"] == reason
    assert not decision["allowed"]
    assert "retarget apply" not in [
        json.loads(line)["command"] for line in log.read_text().splitlines()
    ]


@pytest.mark.parametrize(
    "occupied_fixture,requested_fixture,release",
    [
        ("corpus-one", "corpus-two", False),
        ("corpus-one", None, False),
        (None, None, True),
        ("corpus-one", "corpus-one", True),
    ],
)
def test_refusal_fresh_command_preserves_request(
    config, ledger, retarget_case, occupied_fixture, requested_fixture, release
):
    row, source, revision, _ = retarget_case
    for fixture_id in {occupied_fixture, requested_fixture} - {None}:
        seed_fixture(config, ledger, row.revision, fixture_id=fixture_id)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=? WHERE instance=?", (occupied_fixture, row.instance)
        )
    with pytest.raises(ReuseBlocked) as error:
        Provisioner(config, ledger, Discovery(config)).choose_deployment(
            fixture_id=requested_fixture,
            revision=revision,
            source=source,
            owner=row.owner,
            ttl="1h",
            instance=row.instance,
            release=release,
        )
    command = shlex.split(
        error.value.result["blockers"][0]["evidence"]["alternatives"][0]["command"]
    )
    assert command == [
        "cobox",
        "deploy",
        "--rev",
        revision,
        "--instance",
        command[5],
        "--fork",
        "--source",
        str(source),
        *(["--fixture", requested_fixture] if requested_fixture else []),
        *(["--release"] if release else []),
    ]
    assert not ledger.list_leases() and not ledger.list_jobs()


@pytest.mark.parametrize("with_fixture", [False, True])
@pytest.mark.parametrize("guard", ["owned", "other", "protected", "config_protected", "pinned"])
def test_destroy_hint_requires_reproducible_unprotected_owned_data(
    config, ledger, retarget_case, monkeypatch, with_fixture, guard
):
    from cobox.core import units

    row, source, revision, _ = retarget_case
    monkeypatch.setattr(units, "show_properties", lambda *a: "LoadState=not-found")
    fixture = seed_fixture(config, ledger, row.revision) if with_fixture else None
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id=?,pinned=? WHERE instance=?",
            (fixture.id if fixture else None, guard == "pinned", row.instance),
        )
    if guard == "config_protected":
        config = replace(config, protected=(*config.protected, row.instance))
    provisioner = Provisioner(config, ledger, Discovery(config))
    if guard == "protected":
        ledger.config = replace(config, protected=(*config.protected, row.instance))
    with pytest.raises(ReuseBlocked) as error:
        provisioner.choose_deployment(
            fixture_id=fixture.id if fixture else None,
            revision=revision,
            source=source,
            owner="other" if guard == "other" else row.owner,
            ttl="1h",
            instance=row.instance,
        )
    commands = [a["command"] for a in error.value.result["blockers"][0]["evidence"]["alternatives"]]
    assert any("cobox deploy" in command and "--instance r" in command for command in commands)
    assert (f"cobox destroy {row.instance}" in commands) == (with_fixture and guard == "owned")


@pytest.mark.parametrize("with_fixture,library", [(False, False), (True, False), (True, True)])
@pytest.mark.parametrize("change", ["deploy", "destroy"])
def test_row_changes_inside_planning_wait_make_no_claim(
    config, ledger, retarget_case, adapter_overrides, with_fixture, change, library
):
    row, source, revision, _ = retarget_case
    fixture = seed_fixture(config, ledger, row.revision) if with_fixture else None
    if fixture:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET fixture_id=? WHERE instance=?", (fixture.id, row.instance)
            )
    observations = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            # The slow adapter calls back while planning still has no claim or lock.
            observations.append(
                (
                    ledger.get_deployment(row.instance).state,
                    ledger.list_leases(),
                    ledger.list_jobs(),
                    list(config.state_dir.glob("retarget-*.lock")),
                )
            )
            with ledger.database.transaction() as connection:
                if change == "destroy":
                    connection.execute(
                        "UPDATE deployment SET state='gone' WHERE instance=?", (row.instance,)
                    )
                else:
                    connection.execute(
                        "UPDATE deployment SET revision=? WHERE instance=?",
                        (revision, row.instance),
                    )
            self.send_response(200)
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {
                        "schema": 1,
                        "allowed": True,
                        "reason": "quiet",
                        "expected_configuration_fingerprint": "sha256:fake",
                        "evidence": {},
                    }
                ).encode()
            )

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        adapter_overrides(
            **{
                "retarget check": {
                    "quiet_after": 1,
                    "time_scale": 0.01,
                    "quiet_reason": "quiet",
                    "busy_reason": "busy",
                    "http_json": f"http://127.0.0.1:{server.server_port}/change",
                }
            }
        )
        try:
            if library:
                result = retarget_deployment(
                    config, ledger, row.instance, revision, source=source, owner=row.owner
                )
            else:
                result = Provisioner(
                    config, ledger, Discovery(config), job_submitter=submit_running
                ).choose_deployment(
                    fixture_id=fixture.id if fixture else None,
                    revision=revision,
                    source=source,
                    owner=row.owner,
                    ttl="1h",
                    instance=row.instance,
                    wait=False,
                )
        finally:
            server.shutdown()
            thread.join()
    assert result is None
    assert observations == [("ready", [], [], [])]
    assert not ledger.list_jobs() and not ledger.list_leases()
    assert ledger.get_deployment(row.instance).state == ("gone" if change == "destroy" else "ready")
    if change == "deploy" and not library:
        assert any("selected deployment changed" in event.message for event in ledger.list_events())
