from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event

import httpx
import pytest
from conftest import config_defaults
from test_jobs import good_snapshot

from cobox.core import shared_transport
from cobox.hangar.hooks import DeploymentHooks
from cobox.tower import shared
from cobox.tower.jobs import JobManager


@pytest.fixture
def admission(ledger, config, monkeypatch):
    requests, answer, failure = [], {"state": "queued", "held_reason": "slots busy"}, {}
    support = {"code_version": "test", "shared_claim_identity": True}
    client_class = httpx.Client

    def respond(request):
        if request.url.path.startswith("/api/daemons/"):
            return httpx.Response(200, json={})
        requests.append(request)
        if request.url.path == "/api/version":
            value = failure.get("version")
            if value:
                raise value
            return httpx.Response(200, json=support)
        if error := failure.get(request.method):
            if callable(error):
                return error(request)
            if isinstance(error, int):
                return httpx.Response(error, json={"detail": "unknown class"})
            raise error
        if request.method == "GET" and request.url.path == "/api/jobs":
            return httpx.Response(200, json=[])
        path = request.url.path.removesuffix("/cancel")
        identity = path.rsplit("/", 1)[-1] if "claim-" in path else "legacy-holder"
        state = "cancelled" if request.url.path.endswith("/cancel") else answer["state"]
        return httpx.Response(200, json={"id": identity, **answer, "state": state})

    def client(**kwargs):
        assert kwargs == {"timeout": 3, "trust_env": False}
        return client_class(transport=httpx.MockTransport(respond), **kwargs)

    monkeypatch.setattr(shared_transport.httpx, "Client", client)
    manager = JobManager(
        ledger,
        config,
        hooks=DeploymentHooks(ledger),
        snapshot=good_snapshot,
        shared_cobox_url="http://shared:8770/",
    )
    manager._recovered = True
    monkeypatch.setattr(manager, "_poll_running_jobs", lambda: None)
    launches = []

    def launch(job):
        launches.append(job.id)
        ledger.mark_job_running(job.id)
        return True

    monkeypatch.setattr(manager, "_launch", launch)
    return manager, answer, failure, requests, launches, support


def submit(manager, job_class="other", owner="alice", demand=None):
    return manager.submit_job(job_class=job_class, owner=owner, argv=["/bin/true"], demand=demand)


def claim(ledger, job):
    with ledger.database.transaction() as connection:
        return dict(
            connection.execute(
                "SELECT * FROM shared_claim WHERE local_job_id=? ORDER BY generation DESC LIMIT 1",
                (job.id,),
            ).fetchone()
        )


def effects(requests):
    return [r for r in requests if r.url.path != "/api/version"]


@pytest.mark.parametrize("job_class", ["build", "ingest", "eval", "other", "gpu"])
def test_identity_is_committed_before_first_request(admission, ledger, config, job_class):
    manager, answer, failures, requests, launches, _ = admission
    if job_class == "gpu":
        manager._config = config_defaults(
            state_dir=config.state_dir,
            classes={"gpu": {"priority": "foreground", "enabled": True}},
        )
    job = submit(manager, job_class)

    def create(request):
        row = claim(ledger, job)
        assert row["generation"] == 0 and row["protocol"] == "identity"
        assert request.url.path.endswith(row["identity"])
        assert json.loads(row["parameters"]) == json.loads(request.content)
        return httpx.Response(200, json={"id": row["identity"], **answer})

    failures["PUT"] = create
    manager.tick()
    manager.tick()
    assert ledger.get_job(job.id).state == "queued" and not launches
    assert "slots busy" in ledger.get_job(job.id).held_reason
    payload = json.loads(effects(requests)[0].content)
    assert payload["class"] == job_class and payload["owner"] == "isolated:alice"
    assert payload["argv"][-2:] == [str(os.getpid()), job.id]
    assert 'kill -0 "$1"' in payload["argv"][2]
    answer["state"] = "running"
    manager.tick()
    manager.tick()
    assert launches == [job.id]
    assert ledger.get_job(job.id).held_reason is None


def test_submit_timeout_repeats_identity_keeps_slot_and_never_lists(admission, ledger):
    manager, answer, failures, requests, launches, _ = admission
    manager._config = replace(
        manager.config, ceilings=replace(manager.config.ceilings, load1_max=10.0)
    )
    demand = {"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0}
    first = submit(manager, demand=demand)
    failures["PUT"] = httpx.ReadTimeout("late commit")
    manager.tick()
    second = submit(manager, owner="bob", demand=demand)
    for _ in range(3):
        manager.tick()
        assert ledger.get_job(first.id).state == "queued"
        assert "late commit" in ledger.get_job(first.id).held_reason
        assert json.loads(ledger.get_job(second.id).held_details)[0]["ceiling"] == "demand.cpu"
    sent = effects(requests)
    assert {r.method for r in sent} == {"PUT"}
    assert len({r.url.path for r in sent}) == 1
    assert len({r.content for r in sent}) == 1
    failures.clear()
    answer["state"] = "running"
    manager.tick()
    manager.tick()
    assert launches == [first.id]


@pytest.mark.parametrize("failure", [409, 404, httpx.ReadTimeout("ambiguous")])
def test_refusal_or_grace_records_pending_release(admission, ledger, monkeypatch, failure):
    manager, _, failures, _, launches, _ = admission
    now = [100.0]
    monkeypatch.setattr(shared.time, "time", lambda: now[0])
    job = submit(manager)
    failures["PUT"] = failure
    failures["POST"] = httpx.ReadTimeout("cancel ambiguous")
    manager.tick()
    manager.tick()
    if failure != 409:
        assert ledger.get_job(job.id).state == "queued"
        now[0] += shared.POLL_FAILURE_GRACE_SECONDS
        manager.tick()
    assert ledger.get_job(job.id).state == "failed" and not launches
    row = claim(ledger, job)
    assert row["release_requested"] and not row["released"]
    failures.clear()
    manager.tick()
    assert claim(ledger, job)["released"]


@pytest.mark.parametrize("ending", ["success", "failure", "cancel", "slot", "delete", "shutdown"])
def test_release_is_durable_before_cancel(admission, ledger, ending):
    manager, _, failures, requests, _, _ = admission
    job = submit(manager)
    manager.tick()
    identity = claim(ledger, job)["identity"]

    def cancel(request):
        row = claim(ledger, job)
        assert row["release_requested"] and not row["released"]
        return httpx.Response(200, json={"id": identity, "state": "cancelled"})

    failures["POST"] = cancel
    if ending in {"success", "failure"}:
        ledger.finish_job(job.id, "succeeded" if ending == "success" else "failed")
    elif ending == "cancel":
        manager.cancel(job.id)
    elif ending == "slot":
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE job SET slot_released_at='ready' WHERE id=?", (job.id,))
    elif ending == "delete":
        with ledger.database.transaction() as connection:
            connection.execute("DELETE FROM job WHERE id=?", (job.id,))
    else:
        manager.close_shared_admission()
    manager._shared.reconcile()
    assert claim(ledger, job)["released"]
    assert effects(requests)[-1].url.path == f"/api/jobs/claims/{identity}/cancel"


def test_cancel_overlaps_unknown_submission(admission, ledger):
    manager, _, failures, requests, _, _ = admission
    job = submit(manager)
    failures["PUT"] = httpx.ReadTimeout("create may still commit")
    manager.tick()
    identity = claim(ledger, job)["identity"]
    failures["POST"] = httpx.ReadTimeout("cancel may still commit")
    manager.cancel(job.id)
    assert ledger.get_job(job.id).state == "cancelled"
    assert claim(ledger, job)["release_requested"] and not claim(ledger, job)["released"]
    failures.clear()
    manager.tick()
    assert claim(ledger, job)["released"]
    assert {r.url.path for r in effects(requests)} == {
        f"/api/jobs/claims/{identity}",
        f"/api/jobs/claims/{identity}/cancel",
    }


@pytest.mark.parametrize("local_state", ["queued", "running", "failed"])
def test_restart_closes_old_identity_before_new_generation(admission, ledger, local_state):
    manager, _, failures, requests, _, _ = admission
    job = submit(manager)
    manager.tick()
    old = claim(ledger, job)
    if local_state == "running":
        ledger.mark_job_running(job.id)
    elif local_state == "failed":
        ledger.finish_job(job.id, "failed")
    restarted = shared.SharedAdmission(
        "http://shared:8770", ledger, manager.config.state_dir, manager.config.require_daemon_id()
    )
    failures["POST"] = httpx.ReadTimeout("restart cancellation")
    restarted.reconcile()
    if local_state == "queued":
        assert not restarted.allows_launch(job)
        assert claim(ledger, job)["generation"] == 0
    failures.clear()
    restarted.reconcile()
    assert claim(ledger, job)["released"]
    if local_state == "queued":
        assert not restarted.allows_launch(job)
        new = claim(ledger, job)
        assert new["generation"] == 1 and new["identity"] != old["identity"]
        assert json.loads(new["parameters"])["argv"][-2] == str(os.getpid())
    else:
        assert not restarted.jobs
    assert any(r.url.path.endswith(old["identity"] + "/cancel") for r in requests)


def test_support_unknown_holds_without_sending_then_legacy_cleanup(admission, ledger):
    manager, _, failures, requests, _, support = admission
    job = submit(manager)
    failures["version"] = httpx.ReadTimeout("version delayed")
    for _ in range(3):
        manager.tick()
    assert not effects(requests)
    assert ledger.get_job(job.id).state == "queued"
    assert "declared shared claim support" in ledger.get_job(job.id).held_reason
    failures.clear()
    support.pop("shared_claim_identity")
    failures["POST"] = httpx.ReadTimeout("old submit timed out")
    manager.tick()
    manager.tick()
    assert ledger.get_job(job.id).state == "failed"
    sent = effects(requests)
    assert len([r for r in sent if r.method == "POST" and r.url.path == "/api/jobs"]) == 1
    assert {r.url.params.get("state") for r in sent if r.method == "GET"} == {
        "queued",
        "launching",
        "running",
    }
    assert not any("/claims/" in r.url.path for r in sent)


def test_old_daemon_holds_launches_and_releases(admission, ledger):
    manager, answer, _, requests, launches, support = admission
    support["shared_claim_identity"] = False
    job = submit(manager)
    manager.tick()
    answer["state"] = "running"
    manager.tick()
    manager.tick()
    assert launches == [job.id]
    ledger.finish_job(job.id, "succeeded")
    manager.tick()
    assert claim(ledger, job)["released"]
    assert effects(requests)[-1].url.path == "/api/jobs/legacy-holder/cancel"


@pytest.mark.parametrize("phase", ["create", "cancel", "lease"])
def test_network_never_holds_admission_lock(admission, phase, monkeypatch):
    manager, _, _, _, _, _ = admission
    job = submit(manager)
    entered, release = Event(), Event()
    if phase == "cancel":
        manager.tick()
        ledger = manager.ledger
        ledger.finish_job(job.id, "failed")
    original = manager._shared._send

    def send(method, path, **kwargs):
        selected = (
            path.startswith("/api/daemons/")
            if phase == "lease"
            else path.endswith("/cancel")
            if phase == "cancel"
            else method == "PUT"
        )
        if selected:
            entered.set()
            assert release.wait(5)
        return original(method, path, **kwargs)

    manager._shared._renew_after = 0
    monkeypatch.setattr(manager._shared, "_send", send)
    with ThreadPoolExecutor(max_workers=2) as pool:
        ticking = pool.submit(manager.tick)
        try:
            assert entered.wait(5)
            assert pool.submit(submit, manager).result(timeout=2).state == "queued"
        finally:
            release.set()
        ticking.result(timeout=5)


def test_provider_hold_reserves_existing_local_slot(admission, ledger, monkeypatch):
    manager, _, _, requests, _, _ = admission
    manager._config = replace(
        manager.config, ceilings=replace(manager.config.ceilings, load1_max=10.0)
    )
    demand = {"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0}
    first = submit(manager, demand=demand)
    manager.tick()
    second = submit(manager, owner="bob", demand=demand)
    monkeypatch.setattr(manager, "_provider_allows_launch", lambda job: job.id != first.id)
    manager.tick()
    assert set(manager._shared.jobs) == {first.id}
    assert json.loads(ledger.get_job(second.id).held_details)[0]["ceiling"] == "demand.cpu"
    identity = claim(ledger, first)["identity"]
    assert [(r.method, r.url.path) for r in effects(requests)] == [
        ("PUT", f"/api/jobs/claims/{identity}"),
        ("GET", f"/api/jobs/{identity}"),
    ]


@pytest.mark.parametrize("transition", ["terminal", "slot", "delete"])
def test_release_intent_rolls_back_with_local_transition(admission, ledger, transition):
    manager, _, _, _, _, _ = admission
    job = submit(manager)
    manager.tick()
    with pytest.raises(RuntimeError, match="rollback"), ledger.database.transaction() as connection:
        if transition == "terminal":
            connection.execute("UPDATE job SET state='failed' WHERE id=?", (job.id,))
        elif transition == "slot":
            connection.execute("UPDATE job SET slot_released_at='ready' WHERE id=?", (job.id,))
        else:
            connection.execute("DELETE FROM job WHERE id=?", (job.id,))
        row = connection.execute("SELECT release_requested FROM shared_claim").fetchone()
        assert row[0] == 1
        raise RuntimeError("rollback")
    assert not claim(ledger, job)["release_requested"]
    assert ledger.get_job(job.id).state == "queued"


@pytest.mark.parametrize("body", [None, [], {}, {"id": 1, "state": "queued"}])
def test_malformed_claim_answer_fails_and_preserves_release(admission, ledger, body):
    manager, _, failures, _, launches, _ = admission
    failures["PUT"] = lambda _: httpx.Response(200, content=json.dumps(body))
    failures["POST"] = httpx.ReadTimeout("cancel pending")
    job = submit(manager)
    manager.tick()
    manager.tick()
    assert ledger.get_job(job.id).state == "failed" and not launches
    assert claim(ledger, job)["release_requested"] and not claim(ledger, job)["released"]


def test_lease_renewal_failure_keeps_admission_independent(admission, ledger, monkeypatch):
    manager, answer, _, _, launches, _ = admission
    original = manager._shared._send

    def send(method, path, **kwargs):
        if path.startswith("/api/daemons/"):
            raise httpx.ConnectError("lease unavailable")
        return original(method, path, **kwargs)

    monkeypatch.setattr(manager._shared, "_send", send)
    job = submit(manager)
    manager.tick()
    answer["state"] = "running"
    manager.tick()
    manager.tick()
    assert launches == [job.id]
    assert (
        len([event for event in ledger.list_events() if event.kind == "daemon.shared_lease_failed"])
        == 1
    )


def test_graceful_restart_also_raises_generation_after_ack(admission, ledger):
    manager, _, _, _, _, _ = admission
    job = submit(manager)
    manager.tick()
    original = claim(ledger, job)
    manager.close_shared_admission()
    assert claim(ledger, job)["released"]
    restarted = shared.SharedAdmission(
        "http://shared:8770", ledger, manager.config.state_dir, manager.config.require_daemon_id()
    )
    assert not restarted.allows_launch(job)
    current = claim(ledger, job)
    assert current["generation"] == original["generation"] + 1
    assert current["identity"] != original["identity"]


@pytest.mark.parametrize("status", [408, 429, 500, 503])
def test_temporary_http_failure_holds_the_same_identity(admission, ledger, status):
    manager, _, failures, requests, _, _ = admission
    job = submit(manager)
    failures["PUT"] = status
    manager.tick()
    manager.tick()
    assert ledger.get_job(job.id).state == "queued"
    assert str(status) in ledger.get_job(job.id).held_reason
    assert len({r.url.path for r in effects(requests)}) == 1


def test_tombstone_is_visible_but_excluded_from_work_readers(admission, ledger):
    from datetime import UTC, datetime, timedelta

    from cobox.core.improvements import Window, read
    from cobox.tower import replay

    manager, _, _, _, _, _ = admission
    now = datetime.now(UTC)
    window = Window((now - timedelta(hours=1)).isoformat(), (now + timedelta(hours=1)).isoformat())
    before = read(ledger.database.path, window=window, settings=manager.config.improvements)
    job = submit(manager)
    manager.tick()
    row = claim(ledger, job)
    ledger.decide_shared_claim(
        row["identity"],
        manager.config.require_daemon_id(),
        json.loads(row["parameters"]),
        cancel=True,
        unit_name="unused",
        log_path="unused",
        classes=manager.config.classes.as_dict(),
    )
    # Remove only the local workload from this test's comparison. Its claim
    # release remains durable; the tombstone is the sole remaining job row.
    with ledger.database.transaction() as connection:
        connection.execute("DELETE FROM job WHERE id=?", (job.id,))
    tombstone = ledger.get_job(row["identity"])
    assert tombstone.claim_tombstone and tombstone.state == "cancelled"
    assert len(ledger.list_jobs()) == 1
    assert read(ledger.database.path, window=window, settings=manager.config.improvements) == before
    manager.readings.sample()
    with ledger.database.transaction() as connection:
        assert not connection.execute(
            "SELECT 1 FROM job_usage WHERE job_id=?", (tombstone.id,)
        ).fetchone()
    from cobox.core import attempts

    assert attempts.flush(ledger.database, 5)
    snapshots = replay.read_snapshot(ledger.database.path)
    assert snapshots
    assert all(tombstone.id not in snapshot.get("jobs", {}) for snapshot in snapshots)


@pytest.mark.parametrize("declaration", [None, "true", 1, {}])
def test_invalid_support_answer_never_sends_a_claim(admission, ledger, declaration):
    manager, _, _, requests, _, support = admission
    support["shared_claim_identity"] = declaration
    job = submit(manager)
    manager.tick()
    manager.tick()
    assert ledger.get_job(job.id).state == "queued"
    assert not effects(requests)


@pytest.mark.parametrize("other_hold", ["ceiling", "provider"])
def test_grace_expires_even_behind_another_hold(admission, ledger, monkeypatch, other_hold):
    manager, _, failures, _, _, _ = admission
    now = [100.0]
    monkeypatch.setattr(shared.time, "time", lambda: now[0])
    failures["PUT"] = httpx.ReadTimeout("ambiguous submission")
    failures["POST"] = httpx.ReadTimeout("release remains pending")
    job = submit(manager)
    manager.tick()
    if other_hold == "ceiling":
        manager._config = replace(
            manager.config, ceilings=replace(manager.config.ceilings, load1_max=0)
        )
    else:
        monkeypatch.setattr(manager, "_provider_allows_launch", lambda job: False)
    now[0] += shared.POLL_FAILURE_GRACE_SECONDS
    manager.tick()
    result = ledger.get_job(job.id)
    assert result.state == "failed" and "ambiguous submission" in result.error
    assert "next:" in result.error
    assert claim(ledger, job)["release_requested"] and not claim(ledger, job)["released"]


def test_legacy_timeout_cleanup_matches_owner_and_exact_command(admission, ledger):
    manager, _, failures, requests, _, support = admission
    support["shared_claim_identity"] = False
    holders = []
    job = submit(manager)

    def post(request):
        if request.url.path.endswith("/cancel"):
            return httpx.Response(200, json={"id": "accepted", "state": "cancelled"})
        payload = json.loads(request.content)
        holder = dict(id="accepted", state="queued", owner=payload["owner"], argv=payload["argv"])
        holders.extend(
            [
                holder,
                holder | dict(id="other-owner", owner="isolated:bob"),
                holder | dict(id="other-command", argv=["false"]),
                holder | dict(id="ended", state="succeeded"),
                holder | dict(id="malformed", argv="bad json"),
            ]
        )
        raise httpx.ReadTimeout("accepted but not confirmed")

    failures["POST"] = post
    failures["GET"] = lambda _: httpx.Response(200, json=holders)
    manager.tick()
    manager.tick()
    assert ledger.get_job(job.id).state == "failed"
    assert [r.url.path for r in requests if r.url.path.endswith("/cancel")] == [
        "/api/jobs/accepted/cancel",
    ]


def test_release_requires_a_terminal_acknowledgement(admission, ledger):
    manager, _, failures, requests, _, _ = admission
    job = submit(manager)
    manager.tick()
    row = claim(ledger, job)
    ledger.finish_job(job.id, "failed")
    failures["POST"] = lambda _: httpx.Response(
        200, json={"id": row["identity"], "state": "running"}
    )
    manager.tick()
    assert claim(ledger, job)["release_requested"] and not claim(ledger, job)["released"]
    failures.clear()
    manager.tick()
    assert claim(ledger, job)["released"]
    assert len([request for request in requests if request.url.path.endswith("/cancel")]) == 2


def test_restart_never_downgrades_an_identity_claim_and_recovers_support(admission, ledger):
    manager, _, _, requests, _, support = admission
    job = submit(manager)
    manager.tick()
    original = claim(ledger, job)
    restarted = shared.SharedAdmission(
        "http://shared:8770", ledger, manager.config.state_dir, manager.config.require_daemon_id()
    )
    support["shared_claim_identity"] = False
    before = len(requests)
    restarted.reconcile()
    assert not claim(ledger, job)["released"]
    assert claim(ledger, job)["protocol"] == "identity"
    assert [request.url.path for request in requests[before:]] == ["/api/version"]
    assert "next: cobox update" in claim(ledger, job)["error"]
    support["shared_claim_identity"] = True
    restarted.reconcile()
    assert claim(ledger, job)["released"]
    assert requests[-1].url.path.endswith(original["identity"] + "/cancel")


def test_shutdown_waits_for_inflight_submission_without_admission_lock(
    admission, ledger, monkeypatch
):
    manager, _, _, requests, _, _ = admission
    job = submit(manager)
    entered, release, closing = Event(), Event(), Event()
    original_send = manager._shared._send
    original_reconcile = manager._shared.reconcile

    def send(method, path, **kwargs):
        if method == "PUT" and path.startswith("/api/jobs/claims/"):
            entered.set()
            assert release.wait(5)
        return original_send(method, path, **kwargs)

    def reconcile(*, wait=False):
        if wait:
            closing.set()
        return original_reconcile(wait=wait)

    monkeypatch.setattr(manager._shared, "_send", send)
    monkeypatch.setattr(manager._shared, "reconcile", reconcile)
    with ThreadPoolExecutor(max_workers=3) as pool:
        ticking = pool.submit(manager.tick)
        try:
            assert entered.wait(5)
            shutdown = pool.submit(manager.close_shared_admission)
            assert closing.wait(5)
            assert not shutdown.done()
            assert pool.submit(submit, manager).result(timeout=2).state == "queued"
        finally:
            release.set()
        ticking.result(timeout=5)
        shutdown.result(timeout=5)
    assert claim(ledger, job)["released"]
    assert requests[-1].url.path.endswith(claim(ledger, job)["identity"] + "/cancel")


def test_acknowledged_claim_uses_get_until_local_launch(admission, ledger):
    manager, answer, _, requests, launches, _ = admission
    job = submit(manager)
    for _ in range(8):
        manager.tick()
    identity = claim(ledger, job)["identity"]
    sent = effects(requests)
    assert [r.method for r in sent] == ["PUT", *(["GET"] * 7)]
    assert all(r.url.path == f"/api/jobs/{identity}" for r in sent[1:])
    answer["state"] = "running"
    manager.tick()
    manager.tick()
    assert launches == [job.id]
    observed = len(effects(requests))
    for _ in range(5):
        manager.tick()
    assert len(effects(requests)) == observed
    ledger.finish_job(job.id, "succeeded")
    manager.tick()
    assert effects(requests)[-1].method == "POST"
    assert claim(ledger, job)["released"]


@pytest.mark.parametrize("failed_at", [None, 1.0])
def test_restart_clears_failure_before_first_admission_tick(admission, ledger, failed_at):
    manager, _, _, _, _, _ = admission
    job = submit(manager)
    manager.tick()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE shared_claim SET error='old failure',failed_at=?", (failed_at,))
    manager._shared = shared.SharedAdmission(
        "http://shared:8770", ledger, manager.config.state_dir, manager.config.require_daemon_id()
    )
    assert manager._shared.failures() == {}
    assert claim(ledger, job)["error"] is None
    assert claim(ledger, job)["failed_at"] is None
    manager._tick()
    assert ledger.get_job(job.id).state == "queued"
    assert claim(ledger, job)["release_requested"]


@pytest.mark.parametrize("phase", ["create", "observe", "cancel"])
def test_missing_claim_route_reprobes_support_without_refusal(admission, ledger, phase):
    manager, _, failures, requests, _, support = admission
    job = submit(manager)
    if phase == "create":
        failures["PUT"] = 404
    else:
        manager.tick()
        failures["GET" if phase == "observe" else "POST"] = 404
        if phase == "cancel":
            ledger.finish_job(job.id, "failed")
    manager.tick()
    assert manager._shared._support is None
    assert claim(ledger, job)["failed_at"] is not None
    assert manager._shared.failures() == {}
    support["shared_claim_identity"] = False
    probes = sum(r.url.path == "/api/version" for r in requests)
    manager.tick()
    assert sum(r.url.path == "/api/version" for r in requests) == probes + 1
    assert claim(ledger, job)["protocol"] == "identity"
    assert not any(r.url.path == "/api/jobs" for r in requests)
    failures.clear()
    support["shared_claim_identity"] = True
    manager.tick()
    assert claim(ledger, job)["error"] is None


def test_legacy_support_expires_and_new_claim_uses_identity(admission, ledger, monkeypatch):
    manager, _, _, requests, _, support = admission
    now = [100.0]
    monkeypatch.setattr(shared.time, "monotonic", lambda: now[0])
    support["shared_claim_identity"] = False
    first = submit(manager)
    manager.tick()
    support["shared_claim_identity"] = True
    manager.tick()
    assert sum(r.url.path == "/api/version" for r in requests) == 1
    now[0] += shared.SUPPORT_RECHECK_SECONDS
    second = submit(manager, owner="bob")
    manager.tick()
    assert sum(r.url.path == "/api/version" for r in requests) == 2
    assert claim(ledger, first)["protocol"] == "legacy"
    assert claim(ledger, second)["protocol"] == "identity"


def test_expired_negative_support_probe_failure_keeps_new_claim_queued(
    admission, ledger, monkeypatch
):
    manager, _, failures, requests, _, support = admission
    now = [100.0]
    monkeypatch.setattr(shared.time, "monotonic", lambda: now[0])
    support["shared_claim_identity"] = False
    submit(manager)
    manager.tick()
    now[0] += shared.SUPPORT_RECHECK_SECONDS
    failures["version"] = httpx.ReadTimeout("upgrade in progress")
    job = submit(manager, owner="bob")
    before = len(effects(requests))
    manager.tick()
    manager.tick()
    assert manager._shared._support is None
    assert ledger.get_job(job.id).state == "queued"
    assert claim(ledger, job)["protocol"] is None
    assert manager._shared.failures() == {}
    assert len(effects(requests)) == before
    failures.clear()
    support["shared_claim_identity"] = True
    manager.tick()
    assert claim(ledger, job)["protocol"] == "identity"
    assert claim(ledger, job)["error"] is None


def test_pending_launch_keeps_its_existing_shared_slot(admission, ledger, monkeypatch):
    manager, answer, _, _, launches, _ = admission
    manager._config = replace(
        manager.config, ceilings=replace(manager.config.ceilings, load1_max=10.0)
    )
    demand = {"ram_bytes": 512 * 1024**2, "cpu_cores": 6.0}
    first = submit(manager, demand=demand)
    manager.tick()
    second = submit(manager, owner="bob", demand=demand)
    answer["state"] = "running"
    monkeypatch.setattr(manager, "_launch", lambda job: False)
    manager.tick()
    assert set(manager._shared.jobs) == {first.id}
    assert launches == []
    assert json.loads(ledger.get_job(second.id).held_details)[0]["ceiling"] == "demand.cpu"


def test_shared_claim_forwards_frozen_demand_and_never_sends_observed_memory(
    admission, ledger, monkeypatch
):
    manager, answer, _, requests, _, _ = admission
    lease_payloads = []
    original_send = manager._shared._send

    def spy_send(method, path, **kwargs):
        if path.startswith("/api/daemons/"):
            lease_payloads.append(kwargs["json"])
        return original_send(method, path, **kwargs)

    monkeypatch.setattr(manager._shared, "_send", spy_send)
    job = manager.submit_job(
        job_class="other",
        owner="alice",
        argv=["/bin/true"],
        demand={"ram_bytes": 512 * 1024**2, "cpu_cores": 1.0},
        background=True,
    )
    manager.tick()
    row = claim(ledger, job)
    params = json.loads(row["parameters"])
    assert params["demand"] == {"ram_bytes": 512 * 1024**2, "cpu_cores": 1.0}
    assert params["demand_source"] == "explicit"
    assert params["priority"] == "background"
    assert "claim_observed" not in params
    assert "mem_current_bytes" not in params

    put_requests = [r for r in effects(requests) if r.method == "PUT"]
    assert len(put_requests) == 1
    assert json.loads(put_requests[0].content) == params

    # Once admitted and running, live memory is reported via daemon lease renewal, NOT claim PUT.
    answer["state"] = "running"
    manager.tick()
    manager.tick()
    assert ledger.get_job(job.id).state == "running"
    ledger.update_job_pid(job.id, 4321)
    monkeypatch.setattr(
        manager, "_read_job_memory_bytes", lambda pid, _unit: 256 * 1024**2 if pid == 4321 else None
    )
    manager._shared._renew_after = 0.0
    manager.renew_daemon_lease()
    assert lease_payloads
    observed = lease_payloads[-1]["claim_observed"]
    assert row["identity"] in observed
    assert observed[row["identity"]]["mem_current_bytes"] == 256 * 1024**2
    assert observed[row["identity"]]["observed_at"]


def test_box_shared_claim_enforces_immutable_demand_and_defaults_legacy_clients(config, ledger):
    from fastapi.testclient import TestClient

    from cobox.core.shared_claims import claim_identity
    from cobox.daemon import create_app

    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        # 1. Legacy client omitting demand receives class cold-start default and stays idempotent.
        legacy_id = claim_identity("iso1", "legacy-1", 0)
        legacy_body = {
            "daemon_id": "iso1",
            "local_job_id": "legacy-1",
            "generation": 0,
            "class": "ingest",
            "owner": "isolated:alice",
            "argv": ["/bin/true"],
            "cwd": "/tmp",
        }
        first = client.put(f"/api/jobs/claims/{legacy_id}", json=legacy_body)
        assert first.status_code == 200
        job_data = first.json()
        assert job_data["demand_source"] == "default"
        assert job_data["priority"] == "foreground"
        assert job_data["demand"]["ram_bytes"] > 0
        assert job_data["demand"]["cpu_cores"] > 0
        # Repeat PUT with identical parameters succeeds idempotently.
        assert client.put(f"/api/jobs/claims/{legacy_id}", json=legacy_body).status_code == 200
        # Mutating demand on the same identity refuses per ADR 0017!
        mutated = client.put(
            f"/api/jobs/claims/{legacy_id}",
            json=legacy_body | {"demand": {"ram_bytes": 1024**3, "cpu_cores": 1.0}},
        )
        assert mutated.status_code == 409

        # 2. Modern client forwarding immutable demand + demand_source + priority.
        modern_id = claim_identity("iso1", "modern-1", 0)
        modern_body = {
            "daemon_id": "iso1",
            "local_job_id": "modern-1",
            "generation": 0,
            "class": "build",
            "owner": "isolated:bob",
            "argv": ["/bin/true"],
            "cwd": "/tmp",
            "demand": {"ram_bytes": 512 * 1024**2, "cpu_cores": 1.0},
            "demand_source": "learned",
            "priority": "background",
        }
        created = client.put(f"/api/jobs/claims/{modern_id}", json=modern_body)
        assert created.status_code == 200
        assert created.json()["demand"] == {"ram_bytes": 512 * 1024**2, "cpu_cores": 1.0}
        assert created.json()["demand_source"] == "learned"
        assert created.json()["priority"] == "background"
        # Repeat PUT is idempotent (keeping attempt_id); changed demand/priority/source is 409.
        repeat = client.put(f"/api/jobs/claims/{modern_id}", json=modern_body)
        assert repeat.status_code == 200
        assert repeat.json()["attempt_id"] == created.json()["attempt_id"]
        changed = client.put(
            f"/api/jobs/claims/{modern_id}",
            json=modern_body | {"demand": {"ram_bytes": 256 * 1024**2, "cpu_cores": 1.0}},
        )
        assert changed.status_code == 409
        changed_priority = client.put(
            f"/api/jobs/claims/{modern_id}",
            json=modern_body | {"priority": "foreground"},
        )
        assert changed_priority.status_code == 409
        changed_source = client.put(
            f"/api/jobs/claims/{modern_id}",
            json=modern_body | {"demand_source": "explicit"},
        )
        assert changed_source.status_code == 409

        # 3. Explicit oversized demand on a shared claim fails fast with HTTP 400.
        huge_id = claim_identity("iso1", "huge-1", 0)
        huge = client.put(
            f"/api/jobs/claims/{huge_id}",
            json=modern_body
            | {
                "local_job_id": "huge-1",
                "demand": {"ram_bytes": 1024**5, "cpu_cores": 1.0},
                "demand_source": "explicit",
            },
        )
        assert huge.status_code == 400
        assert "next:" in huge.json()["detail"]


def test_shared_claim_upgrade_and_rollback_preserve_release_and_immutability(
    config, ledger, tmp_path
):
    """Box upgrade and rollback mid-claim must never return 409 on retry PUT or cancel/release."""
    from fastapi.testclient import TestClient

    from cobox.core.shared_claims import LEGACY_CLAIM_PARAMETER_KEYS, claim_identity
    from cobox.daemon import create_app

    with TestClient(create_app(config, ledger, start_reconciler=False)) as client:
        # Direction 1 (Rollback safety): PR box stores claim with demand/demand_source/priority.
        # Legacy job.claim_parameters JSON MUST NOT include those 3 keys so a rolled-back box
        # comparing legacy parameters accepts retry PUT and cancel/release cleanly without 409.
        modern_id = claim_identity("iso-rb", "job-rb", 0)
        legacy_fields = {
            "daemon_id": "iso-rb",
            "local_job_id": "job-rb",
            "generation": 0,
            "class": "eval",
            "owner": "isolated:tester",
            "argv": ["/bin/sh", "-c", "sleep 5"],
            "cwd": str(tmp_path),
        }
        modern_body = legacy_fields | {
            "demand": {"ram_bytes": 512 * 1024**2, "cpu_cores": 1.0},
            "demand_source": "explicit",
            "priority": "background",
        }
        created = client.put(f"/api/jobs/claims/{modern_id}", json=modern_body)
        assert created.status_code == 200
        with ledger.database.transaction() as connection:
            stored = connection.execute(
                "SELECT claim_parameters, demand_json, demand_source, priority FROM job WHERE id=?",
                (modern_id,),
            ).fetchone()
        stored_params = json.loads(stored["claim_parameters"])
        assert set(stored_params) == set(LEGACY_CLAIM_PARAMETER_KEYS)
        assert "demand" not in stored_params
        assert "demand_source" not in stored_params
        assert "priority" not in stored_params
        assert json.loads(stored["demand_json"]) == {"ram_bytes": 512 * 1024**2, "cpu_cores": 1.0}
        assert stored["demand_source"] == "explicit"
        assert stored["priority"] == "background"

        # ADR 0017 immutability still refuses changed demand or priority on repeat PUT.
        assert (
            client.put(
                f"/api/jobs/claims/{modern_id}",
                json=modern_body | {"demand": {"ram_bytes": 1024**3, "cpu_cores": 1.0}},
            ).status_code
            == 409
        )
        assert (
            client.put(
                f"/api/jobs/claims/{modern_id}",
                json=modern_body | {"priority": "foreground"},
            ).status_code
            == 409
        )

        # Cancel/release NEVER fails with 409 due to demand/priority differences (or omission).
        released = client.post(
            f"/api/jobs/claims/{modern_id}/cancel",
            json=legacy_fields,
        )
        assert released.status_code == 200
        assert released.json()["state"] == "cancelled"

        # Direction 2 (Upgrade safety): Old box created claim with only legacy claim_parameters
        # and NULL demand_json/demand_source/priority; upgraded box receives PR client retry PUT
        # and cancel/release with demand/demand_source/priority -> both succeed cleanly (no 409).
        upgrade_id = claim_identity("iso-up", "job-up", 0)
        upgrade_legacy = {
            "daemon_id": "iso-up",
            "local_job_id": "job-up",
            "generation": 0,
            "class": "eval",
            "owner": "isolated:tester",
            "argv": ["/bin/sh", "-c", "sleep 5"],
            "cwd": str(tmp_path),
        }
        # Seed pre-upgrade claim row exactly as main (schema < 51) wrote it.
        ledger.decide_shared_claim(
            upgrade_id,
            "iso-up",
            upgrade_legacy,
            cancel=False,
            unit_name="cobox-job-upgrade-test",
            log_path=str(tmp_path / "upgrade.log"),
            classes=config.classes.as_dict(),
        )
        with ledger.database.transaction() as connection:
            pre = connection.execute(
                "SELECT claim_parameters, demand_json, demand_source, priority FROM job WHERE id=?",
                (upgrade_id,),
            ).fetchone()
        assert pre["demand_json"] is None
        assert pre["demand_source"] is None
        assert pre["priority"] is None

        upgrade_modern = upgrade_legacy | {
            "demand": {"ram_bytes": 512 * 1024**2, "cpu_cores": 1.0},
            "demand_source": "learned",
            "priority": "background",
        }
        retried = client.put(f"/api/jobs/claims/{upgrade_id}", json=upgrade_modern)
        assert retried.status_code == 200
        assert retried.json()["id"] == upgrade_id

        released_upgrade = client.post(
            f"/api/jobs/claims/{upgrade_id}/cancel",
            json=upgrade_modern,
        )
        assert released_upgrade.status_code == 200
        assert released_upgrade.json()["state"] == "cancelled"


def test_claim_observed_collection_is_throttled_and_error_never_skips_lease_renewal(
    admission, monkeypatch
):
    manager, _, _, _, _, _ = admission
    lease_payloads = []
    collect_calls = []
    original_send = manager._shared._send

    def spy_send(method, path, **kwargs):
        if path.startswith("/api/daemons/"):
            lease_payloads.append(kwargs["json"])
        return original_send(method, path, **kwargs)

    monkeypatch.setattr(manager._shared, "_send", spy_send)
    monkeypatch.setattr(
        manager, "_collect_claim_observed", lambda: (collect_calls.append(1), {})[1]
    )

    # First call is due -> collects once and renews.
    manager._shared._renew_after = 0.0
    manager.renew_daemon_lease()
    assert len(collect_calls) == 1
    assert len(lease_payloads) == 1
    assert lease_payloads[-1]["claim_observed"] == {}

    # Immediate second call is throttled -> neither collects nor sends.
    manager.renew_daemon_lease()
    assert len(collect_calls) == 1
    assert len(lease_payloads) == 1

    # When collection raises an exception, renewal STILL fires without claim_observed!
    def boom():
        collect_calls.append("boom")
        raise RuntimeError("readings query failed")

    monkeypatch.setattr(manager, "_collect_claim_observed", boom)
    manager._shared._renew_after = 0.0
    manager.renew_daemon_lease()
    assert collect_calls[-1] == "boom"
    assert len(lease_payloads) == 2
    assert "claim_observed" not in lease_payloads[-1]


@pytest.mark.parametrize(
    "extra_body",
    [
        # Clamped learned demand (exceeds box load1_max -> gets clamped on server).
        {
            "demand": {"ram_bytes": 512 * 1024**2, "cpu_cores": 9999.0},
            "demand_source": "learned",
        },
        # Partial-explicit demand (only ram_bytes provided, cpu_cores filled by server).
        {
            "demand": {"ram_bytes": 512 * 1024**2},
            "demand_source": "explicit",
        },
        # Priority-only claim (no demand field, explicit priority).
        {
            "priority": "background",
        },
    ],
)
def test_retried_clamped_partial_or_priority_shared_claim_keeps_original_attempt_id(
    config, ledger, tmp_path, extra_body
):
    from fastapi.testclient import TestClient

    from cobox.core import attempts as attempts_mod
    from cobox.core.shared_claims import claim_identity
    from cobox.daemon import create_app

    cfg = replace(config, ceilings=replace(config.ceilings, load1_max=8.0))
    app = create_app(cfg, ledger, start_reconciler=False, start_admission=False)
    identity = claim_identity("iso1", "job-retry-id", 0)
    payload = {
        "daemon_id": "iso1",
        "local_job_id": "job-retry-id",
        "generation": 0,
        "class": "other",
        "owner": "isolated:alice",
        "argv": ["/bin/sh", "-c", "sleep 5"],
        "cwd": str(tmp_path),
        **extra_body,
    }
    with TestClient(app) as client:
        first = client.put(f"/api/jobs/claims/{identity}", json=payload)
        assert first.status_code == 200, first.text
        first_attempt = first.headers["Cobox-Attempt-Id"]
        assert attempts_mod.flush(ledger.database, 5)

        retry = client.put(f"/api/jobs/claims/{identity}", json=payload)
        assert retry.status_code == 200, retry.text
        assert retry.headers["Cobox-Attempt-Id"] == first_attempt
        assert retry.json()["attempt_id"] == first_attempt
        assert attempts_mod.flush(ledger.database, 5)

    with ledger.database.transaction() as connection:
        count = connection.execute(
            "SELECT COUNT(*) FROM attempt WHERE kind='create_shared_claim'"
        ).fetchone()[0]
    assert count == 1
