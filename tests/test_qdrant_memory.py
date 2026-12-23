from __future__ import annotations

import copy
import fcntl
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from subprocess import CompletedProcess
from types import SimpleNamespace

import httpx
import pytest
from app_support import create_managed_deployment
from conftest import config_defaults
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cobox.api import create_router
from cobox.core.db import Database
from cobox.core.ledger import Ledger, LedgerError
from cobox.fixtures.qdrant import QdrantFixtureError
from cobox.hangar import qdrant_memory as memory
from cobox.hangar.app.results import Ready
from cobox.hangar.resume import resume_deployment
from cobox.tower import qdrant_memory as measurements
from cobox.tower.decisions import ceiling_holds
from cobox.tower.jobs import MachineSnapshot

MEASURE, PROMOTE = measurements.measure, memory.promote_deployment
COLLECTION = "appa_sample_doc_search_chunks__space__v1"
OTHER = "appa_other_doc_search_chunks__space__v1"
SPEC = {"quantization_config": {"scalar": {"type": "int8", "memory": "pinned"}}, "hnsw_config": {}}
LIVE = {
    "quantization_config": {
        "binary": {
            "memory": "cached",
            "always_ram": False,
            "encoding": "two_bits",
            "query_encoding": "four_bits",
        }
    },
    "hnsw_config": {"memory": "cached", "on_disk": False, "m": 32},
    "params": {"sharding_method": "custom"},
    "vectors": {"dense": {"size": 42, "memory": "cold"}},
    "payload_indexes": {"tenant_id": "keyword"},
}


@pytest.fixture
def qdrant_case(config, ledger, monkeypatch):
    create_managed_deployment(
        ledger, "sample", str(config.state_dir), "owner", revision="rev", unit_name="tilt"
    )
    ledger.set_deployment_state("sample", "ready")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET revision='rev', checkout_revision='rev', "
            "created_at='2000-01-01T00:00:00Z', "
            "ready_at='2000-01-01T00:00:00Z', last_used_at='2000-01-01T00:00:00Z'"
        )
    data = dict(
        settings={COLLECTION: copy.deepcopy(LIVE), OTHER: copy.deepcopy(LIVE)},
        patches=[],
        statuses=[],
        failure=False,
        spec=SPEC,
    )

    def respond(request, instance):
        path = request.url.path
        if path == "/collections":
            result = {"collections": [{"name": n} for n in data["settings"]]}
        elif path == "/aliases":
            result = {
                "aliases": [
                    {"alias_name": name.removesuffix("__v1"), "collection_name": name}
                    for name in data["settings"]
                    if name.startswith(f"appa_{instance}_")
                ]
            }
        else:
            name = path.removeprefix("/collections/")
            assert name.startswith(f"appa_{instance}_doc_search_chunks__")
            if request.method == "PATCH":
                patch = json.loads(request.content)
                assert set(patch) <= {"quantization_config", "hnsw_config"}
                data["patches"].append((name, patch))
                if data.get("on_patch"):
                    data["on_patch"]()
                if data["failure"] or data.get("fail_name") == name:
                    return httpx.Response(500)
                for key, value in patch.items():
                    data["settings"][name][key] = (
                        data["settings"][name][key] | value if key == "hnsw_config" else value
                    )
                result = True
            else:
                result = dict(
                    status=data["statuses"].pop(0) if data["statuses"] else "green",
                    optimizer_status="ok",
                    config=data["settings"][name],
                )
        return httpx.Response(200, json=dict(status="ok", result=result))

    @contextmanager
    def client(instance, **kwargs):
        with httpx.Client(
            base_url="http://fake",
            transport=httpx.MockTransport(lambda request: respond(request, instance)),
        ) as qdrant:
            yield qdrant

    monkeypatch.setattr("cobox.fixtures.qdrant.client_for_instance", client)
    monkeypatch.setattr("cobox.fixtures.qdrant.shared_client", lambda config=None: client("sample"))
    monkeypatch.setattr(memory, "promote_deployment", PROMOTE)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET qdrant=?",
            (
                json.dumps(
                    {
                        "alias_prefix": "appa_sample_",
                        "collections": [{"family": "doc_search_chunks", "spec": SPEC}],
                    }
                ),
            ),
        )
    original_specs = memory.collection_specs
    monkeypatch.setattr(
        memory,
        "collection_specs",
        lambda client, decl: {name: data["spec"] for name in original_specs(client, decl)},
    )
    return data


def demote(config, ledger, **kwargs):
    return memory.demote_deployment(
        config, ledger, "sample", min_warm="30m", sleep=lambda _: None, **kwargs
    )


def assert_placement(data, cold):
    actual = data["settings"][COLLECTION]
    assert actual["quantization_config"]["binary"]["memory"] == ("cold" if cold else "pinned")
    assert actual["hnsw_config"]["on_disk"] == cold
    assert actual["hnsw_config"]["memory"] == ("cold" if cold else "cached")
    assert actual["quantization_config"]["binary"]["encoding"] == "two_bits"
    assert (
        actual["vectors"] == LIVE["vectors"]
        and actual["payload_indexes"] == LIVE["payload_indexes"]
    )
    assert actual["params"] == LIVE["params"] and actual["hnsw_config"]["m"] == 32
    assert data["settings"][OTHER] == LIVE


def test_demote_and_promote_read_live_preserve_type_options_and_are_idempotent(
    config, ledger, qdrant_case
):
    original_use = ledger.get_deployment("sample").last_used_at
    assert demote(config, ledger)["changed"]
    assert_placement(qdrant_case, True)
    assert not demote(config, ledger)["changed"]
    assert ledger.get_deployment("sample").last_used_at == original_use
    assert len(qdrant_case["patches"]) == 1
    # Changes outside Cobox survive promotion, including a different quantization type.
    qdrant_case["settings"][COLLECTION]["quantization_config"] = {
        "product": {"compression": "x16", "memory": "cold"}
    }
    restarted = Ledger(Database(config.database_path))
    memory.promote_deployment(config, restarted, "sample", sleep=lambda _: None)
    assert qdrant_case["settings"][COLLECTION]["quantization_config"] == {
        "product": {"compression": "x16", "memory": "pinned"}
    }
    memory.promote_deployment(config, restarted, "sample")
    assert len(qdrant_case["patches"]) == 2
    assert {e.kind for e in ledger.list_events()} >= {
        f"deployment.qdrant_{action}_{outcome}"
        for action in ("demote", "promote")
        for outcome in ("requested", "succeeded")
    }


@pytest.mark.parametrize("action", ["demote", "promote"])
def test_failure_degrades_then_new_lease_reapplies_spec(config, ledger, qdrant_case, action):
    demote(config, ledger) if action == "promote" else None
    qdrant_case["failure"] = True
    with pytest.raises(QdrantFixtureError):
        if action == "demote":
            demote(config, ledger)
        else:
            memory.lease_deployment(config, ledger, "sample", "new-user", "1h")
    failed = ledger.get_deployment("sample")
    assert failed.state == "degraded" and "retry with cobox resume sample" in failed.notes
    assert any(e.kind == f"deployment.qdrant_{action}_failed" for e in ledger.list_events())
    assert not any(e.kind == "deployment.qdrant_promote_refused" for e in ledger.list_events())
    assert all(item["released_at"] for item in ledger.list_leases())
    ledger.adopt_deployment(dict(instance="sample", state="ready"))
    assert ledger.get_deployment("sample").state == "degraded"
    qdrant_case["failure"] = False
    lease = memory.lease_deployment(config, ledger, "sample", "new-user", "1h")
    assert lease.owner == "new-user" and ledger.get_deployment("sample").state == "ready"
    assert_placement(qdrant_case, False)


def test_crash_after_patch_reapplies_spec_and_resume_preserves_attachment(
    config, ledger, qdrant_case
):
    demote(config, ledger)
    ledger.set_deployment_state("sample", "stopping", notes="Qdrant demotion requested")
    restarted = Ledger(Database(config.database_path))
    ready = SimpleNamespace(
        ready=lambda *_: Ready({}, "ready", configuration_default=True),
        unregistered_restate_endpoints=lambda *_: ([], None),
    )
    result = resume_deployment(config, restarted, "sample", discovery=ready)
    assert result["deployment"]["state"] == "ready" and result["deployment"]["tilt_attached"]
    assert_placement(qdrant_case, False)


@pytest.mark.parametrize("observed_state", ["degraded", "stopping"])
@pytest.mark.parametrize("claim", ["pause", "paused", "retarget"])
def test_promotion_recovery_preserves_concurrent_claim(
    config, ledger, qdrant_case, monkeypatch, observed_state, claim
):
    notes = (
        memory.failure_note(RuntimeError("interrupted"), remedy="retry with cobox resume sample")
        if observed_state == "degraded"
        else "Qdrant demotion requested"
    )
    ledger.set_deployment_state("sample", observed_state, notes=notes)
    competitor = Ledger(Database(config.database_path))
    original = ledger.set_deployment_state
    claimed = []

    def race(instance, state, **kwargs):
        assert kwargs["expected"].state == observed_state
        # Complete recovery in another process, then claim the lifecycle operation.
        competitor.set_deployment_state(instance, "ready")
        if claim == "retarget":
            with competitor.database.transaction() as connection:
                connection.execute(
                    "UPDATE deployment SET fork_created=1, tilt_port=12345 WHERE instance=?",
                    (instance,),
                )
            competitor.begin_retarget(
                competitor.get_deployment(instance), "retarget-unit", "owner", "1h"
            )
        else:
            competitor.begin_pause(instance)
            if claim == "paused":
                competitor.record_pause_resources(instance, [], [])
                competitor.complete_pause(instance)
        claimed.append(competitor.get_deployment(instance))
        return original(instance, state, **kwargs)

    monkeypatch.setattr(ledger, "set_deployment_state", race)
    memory.promote_deployment(config, ledger, "sample")
    assert ledger.get_deployment("sample") == claimed[0]
    [event] = [e for e in ledger.list_events() if e.kind == "deployment.state_change_skipped"]
    assert json.loads(event.message) == dict(
        reason="Qdrant promotion recovery",
        expected_state=observed_state,
        expected_notes=notes,
        current_state=claimed[0].state,
        current_notes=claimed[0].notes,
        target_state="ready",
        outcome="skipped",
    )
    assert_placement(qdrant_case, False)


def test_promotion_failure_preserves_pause_committed_after_error_read(
    config, ledger, qdrant_case, monkeypatch
):
    qdrant_case["failure"] = True
    competitor = Ledger(Database(config.database_path))
    original = ledger.set_deployment_state

    def race(instance, state, **kwargs):
        competitor.begin_pause(instance)
        return original(instance, state, **kwargs)

    monkeypatch.setattr(ledger, "set_deployment_state", race)
    with pytest.raises(QdrantFixtureError):
        memory.promote_deployment(config, ledger, "sample")
    current = ledger.get_deployment("sample")
    assert (current.state, current.notes) == ("stopping", "pause requested")
    assert any(e.kind == "deployment.state_change_skipped" for e in ledger.list_events())


def test_green_poll_has_bound_and_retries_already_applied_placement(config, ledger, qdrant_case):
    clock = {"at": 0}
    qdrant_case["statuses"] = ["green"] + ["yellow"] * 10
    with pytest.raises(QdrantFixtureError, match="deadline"):
        memory.demote_deployment(
            config,
            ledger,
            "sample",
            min_warm="30m",
            timeout=3,
            poll_interval=1,
            monotonic=lambda: clock["at"],
            sleep=lambda delay: clock.update(at=clock["at"] + delay),
        )
    assert clock["at"] == 3 and ledger.get_deployment("sample").state == "degraded"
    qdrant_case["statuses"] = []
    memory.promote_deployment(config, ledger, "sample")
    assert_placement(qdrant_case, False)


@pytest.mark.parametrize("race", ["lease", "work", "use"])
def test_demote_rechecks_idle_claim(config, ledger, qdrant_case, race):
    if race == "lease":
        ledger.create_lease("sample", "owner", "1h")
    elif race == "work":
        ledger.create_job(
            "work",
            "other",
            "owner",
            ["true"],
            cwd=None,
            env_keys=[],
            unit_name="fake",
            log_path="/tmp/log",
            deployment_instance="sample",
            detach=False,
        )
    else:
        ledger.touch_last_used("sample")
    with pytest.raises(LedgerError, match="eligible"):
        demote(config, ledger)
    assert not qdrant_case["patches"]


@pytest.mark.parametrize(
    "live",
    [
        {
            "quantization_config": {
                "scalar": {"type": "int8", "quantile": 0.9, "always_ram": True}
            },
            "hnsw_config": {"on_disk": False},
        },
        {"quantization_config": None, "hnsw_config": {"on_disk": False}},
    ],
)
def test_legacy_placement_and_absent_quantization_stay_compatible(live):
    cold = memory.placement_patch(live)
    assert cold["hnsw_config"] == {"on_disk": True}
    if live["quantization_config"] is None:
        assert "quantization_config" not in cold
    else:
        assert cold["quantization_config"] == {
            "scalar": {"type": "int8", "quantile": 0.9, "always_ram": False}
        }
        assert memory.placement_patch(dict(live, **cold), SPEC)["quantization_config"]["scalar"][
            "always_ram"
        ]


@pytest.mark.parametrize("metric", ["resident", "allocated"])
def test_ceiling_inputs_and_unavailable(metric):
    snapshot = MachineSnapshot(
        1,
        8,
        64 * 1024**3,
        4,
        1000,
        qdrant_resident_bytes=10,
        qdrant_allocated_bytes=10,
        qdrant_memory_limit_bytes=1000,
    )
    snapshot = replace(snapshot, **{f"qdrant_{metric}_bytes": 800})
    (hold,) = ceiling_holds(snapshot, config_defaults().ceilings)
    assert hold["current"] == hold["threshold"] == 800
    assert hold["configured_threshold"] == 0.8
    assert "pod limit 1000" in hold["message"]
    assert (
        ceiling_holds(
            replace(snapshot, qdrant_memory_limit_bytes=None),
            config_defaults().ceilings,
        )
        == []
    )


@pytest.mark.parametrize("limit", ["4Gi", "4000M", "4e9"])
def test_metrics_use_allocator_and_actual_pod_limit(monkeypatch, limit):
    @contextmanager
    def client():
        with httpx.Client(
            base_url="http://fake",
            transport=httpx.MockTransport(
                lambda _: httpx.Response(
                    200,
                    text=(
                        "memory_resident_bytes 800\nmemory_allocated_bytes 700\n"
                        "cgroup_memory_usage_bytes 99999999999\n"
                    ),
                )
            ),
        ) as qdrant:
            yield qdrant

    monkeypatch.setattr(measurements, "shared_client", client)
    pod = {
        "metadata": {},
        "status": {"phase": "Running"},
        "spec": {"containers": [{"name": "qdrant", "resources": {"limits": {"memory": limit}}}]},
    }
    monkeypatch.setattr(
        measurements.shell,
        "run",
        lambda *_a, **_k: CompletedProcess([], 0, json.dumps({"items": [pod]}), ""),
    )
    resident, allocated, maximum, at = MEASURE()
    assert (resident, allocated) == (800, 700)
    assert maximum == (4 * 1024**3 if limit == "4Gi" else 4_000_000_000)
    assert at


@pytest.mark.parametrize("value", [0, -1, 2, True, float("nan"), "0.8"])
def test_invalid_ceiling(value):
    with pytest.raises(ValueError):
        config_defaults(ceilings=dict(qdrant_memory_max_fraction=value))


def test_api_lease_maps_failure_and_waits_for_green_without_blocking_requests(
    config, ledger, qdrant_case
):
    demote(config, ledger)
    entered, release = threading.Event(), threading.Event()

    def delay():
        assert any(item["status"] == "active" for item in ledger.list_leases())
        entered.set()
        assert release.wait(timeout=5)

    app = FastAPI()
    app.include_router(
        create_router(
            ledger, SimpleNamespace(config=config), SimpleNamespace(config=config), None, None
        )
    )
    with TestClient(app) as client, ThreadPoolExecutor(max_workers=2) as pool:
        qdrant_case["failure"] = True
        lease = dict(owner="new-user", ttl="1h")
        assert client.post("/api/deployments/sample/lease", json=lease).status_code == 409
        assert all(item["status"] == "released" for item in ledger.list_leases())
        assert not entered.is_set()
        qdrant_case["failure"] = False
        # Hold only the green-path PATCH: armed earlier, the hook would also hold the
        # failure lease's PATCH until its own wait timed out, and that 409 would come
        # from the hook's assertion instead of Qdrant's 500.
        qdrant_case["on_patch"] = delay
        future = pool.submit(
            client.post, "/api/deployments/sample/lease", json=dict(owner="new-user", ttl="1h")
        )
        try:
            assert entered.wait(timeout=5)
            assert not future.done()
            response = pool.submit(client.get, "/api/events").result(timeout=3)
            assert response.status_code == 200
        finally:
            release.set()
        response = future.result(timeout=5)
        assert response.status_code == 201 and response.json()["owner"] == "new-user"
    assert_placement(qdrant_case, False)


def test_lease_never_repatches_protected_deployment(config, ledger, qdrant_case):
    protected = replace(config, protected=("sample",))
    memory.lease_deployment(protected, ledger, "sample", "caller", "1h")
    assert not qdrant_case["patches"]


@pytest.mark.parametrize("path", ["lease", "share", "resume"])
@pytest.mark.parametrize("status", ["green", "yellow"])
def test_warm_lease_does_not_wait_for_another_deployments_demotion(
    config, ledger, qdrant_case, monkeypatch, path, status
):
    from cobox.hangar.provision import Provisioner

    memory.promote_deployment(config, ledger, "sample")
    qdrant_case["patches"].clear()
    if path == "resume":
        ledger.begin_pause("sample")
        ledger.record_pause_resources("sample", [], [])
        ledger.complete_pause("sample")
    create_managed_deployment(
        ledger,
        "other",
        str(config.state_dir / "other-checkout"),
        "owner",
        revision="rev",
        unit_name="other-tilt",
    )
    ledger.set_deployment_state("other", "ready")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET created_at='2000-01-01T00:00:00Z', "
            "ready_at='2000-01-01T00:00:00Z', last_used_at='2000-01-01T00:00:00Z' "
            "WHERE instance='other'"
        )
        connection.execute(
            "UPDATE deployment SET qdrant=? WHERE instance='other'",
            (
                json.dumps(
                    {
                        "alias_prefix": "appa_other_",
                        "collections": [{"family": "doc_search_chunks", "spec": SPEC}],
                    }
                ),
            ),
        )
    entered, release = threading.Event(), threading.Event()

    def delay_demotion():
        entered.set()
        assert release.wait(timeout=10)

    qdrant_case["on_patch"] = delay_demotion
    discovery = SimpleNamespace(
        _manifest_at_revision=lambda *_: {},
        ready=lambda *_: Ready({}, "ready", configuration_default=True),
        unregistered_restate_endpoints=lambda *_: ([], None),
    )
    provisioner = Provisioner(config, ledger, discovery)
    monkeypatch.setattr(provisioner, "_checked", lambda *_: "rev")
    monkeypatch.setattr("cobox.hangar.provision.read_manifest_at", lambda *_a, **_k: None)

    monkeypatch.setattr(
        "cobox.hangar.app.Adapter.ready",
        lambda *args: Ready({}, "ready", revision="rev", configuration_default=True),
    )

    def acquire():
        if path == "lease":
            return memory.lease_deployment(config, ledger, "sample", "caller", "1h").as_dict()
        result = provisioner.choose_deployment(
            fixture_id=None, revision="rev", owner="caller", ttl="1h", source=config.state_dir
        )
        assert result is not None and result["deployment"]["instance"] == "sample"
        return result["lease"]

    with ThreadPoolExecutor(max_workers=2) as pool:
        demotion = pool.submit(memory.demote_deployment, config, ledger, "other", min_warm="30m")
        try:
            assert entered.wait(timeout=5)
            assert ledger.get_deployment("other").state == "stopping"
            qdrant_case["statuses"] = [status]
            lease = pool.submit(acquire).result(timeout=3)
            assert lease["deployment_instance"] == "sample" and lease["owner"] == "caller"
            assert not demotion.done()
            assert [name for name, _ in qdrant_case["patches"]] == [OTHER]
        finally:
            release.set()
        assert demotion.result(timeout=5)["changed"]


def test_promotion_rereads_live_options_after_acquiring_placement_lock(
    config, ledger, qdrant_case, monkeypatch
):
    demote(config, ledger)
    original_lock = memory.placement_lock

    @contextmanager
    def changed_while_waiting(config):
        with original_lock(config):
            qdrant_case["settings"][COLLECTION]["quantization_config"] = {
                "product": {"compression": "x16", "memory": "cold"}
            }
            yield

    monkeypatch.setattr(memory, "placement_lock", changed_while_waiting)
    memory.lease_deployment(config, ledger, "sample", "caller", "1h")
    assert qdrant_case["settings"][COLLECTION]["quantization_config"] == {
        "product": {"compression": "x16", "memory": "pinned"}
    }


def test_demote_respects_pause_lock(config, ledger, qdrant_case):
    locks = config.state_dir / "pause-locks"
    locks.mkdir()
    with (locks / "sample").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(QdrantFixtureError, match="already running"):
            demote(config, ledger)


def test_partial_demote_failure_is_repaired_from_live_after_restart(config, ledger, qdrant_case):
    second = COLLECTION.replace("__v1", "__v2")
    qdrant_case["settings"][second] = copy.deepcopy(LIVE)
    qdrant_case["fail_name"] = second
    with pytest.raises(QdrantFixtureError):
        demote(config, ledger)
    assert ledger.get_deployment("sample").state == "degraded"
    assert qdrant_case["settings"][COLLECTION]["quantization_config"]["binary"]["memory"] == "cold"
    qdrant_case["settings"][COLLECTION]["quantization_config"]["binary"]["encoding"] = "one_bit"
    qdrant_case["fail_name"] = None
    restarted = Ledger(Database(config.database_path))
    memory.lease_deployment(config, restarted, "sample", "caller", "1h")
    for name in (COLLECTION, second):
        assert qdrant_case["settings"][name]["quantization_config"]["binary"]["memory"] == "pinned"
    assert (
        qdrant_case["settings"][COLLECTION]["quantization_config"]["binary"]["encoding"]
        == "one_bit"
    )


@pytest.mark.parametrize("state", ["ready", "paused"])
def test_interrupted_relief_demotion_finishes_with_original_state(
    config, ledger, qdrant_case, state
):
    if state == "paused":
        ledger.set_deployment_state("sample", state)
    previous = memory.claim_demote(config, ledger, "sample", "30m")
    assert ledger.get_deployment("sample").state == "stopping"
    restarted = Ledger(Database(config.database_path))
    assert demote(config, restarted, previous=previous)["changed"]
    assert restarted.get_deployment("sample").state == state
    assert_placement(qdrant_case, True)


def test_demotion_preflights_once_before_claim(config, ledger, qdrant_case, monkeypatch):
    preflight = memory.ownership.preflight
    calls = []

    def checked(*args, **kwargs):
        calls.append(args[2])
        return preflight(*args, **kwargs)

    monkeypatch.setattr(memory.ownership, "preflight", checked)
    assert demote(config, ledger)["changed"]
    assert calls == ["demote"]
    assert ledger.get_deployment("sample").state == "ready"


def test_default_hnsw_memory_does_not_repatch_absent_legacy_flag():
    live = dict(quantization_config=None, hnsw_config=dict(memory="cached", on_disk=None))
    assert memory.placement_patch(live, SPEC) == {}
    assert memory.placement_patch(live) == {"hnsw_config": {"memory": "cold"}}


@pytest.mark.parametrize("action", ["promotion", "lease"])
@pytest.mark.parametrize(
    "qdrant",
    [
        None,
        {
            "alias_prefix": "appa_sample_",
            "collections": [{"family": "doc_search_chunks", "spec": SPEC}],
        },
    ],
)
def test_promotion_cannot_clear_a_failed_attachment(config, ledger, qdrant_case, action, qdrant):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id='fixture', qdrant=?, "
            "target_identity='fake:abc', target_migrations_tree='MISSING'",
            (json.dumps(qdrant) if qdrant is not None else None,),
        )
    ledger.record_fixture_verification("sample", "failed", "expected 154, got 0")
    with pytest.raises(QdrantFixtureError, match="expected 154, got 0"):
        if action == "promotion":
            memory.promote_deployment(config, ledger, "sample")
        else:
            memory.lease_deployment(config, ledger, "sample", "caller", "1h")
    deployment = ledger.get_deployment("sample")
    assert deployment.state == "degraded"
    assert deployment.notes == deployment.fixture_verification_reason == "expected 154, got 0"
    events = {event.kind: event.message for event in ledger.list_events()}
    reason = "fixture verification failed: expected 154, got 0"
    assert events["deployment.qdrant_promote_refused"] == reason
    assert events["deployment.fixture_verification.failed"] == "expected 154, got 0"
    if qdrant is not None:
        assert events["deployment.qdrant_promote_failed"] == "expected 154, got 0"
    else:
        assert "deployment.qdrant_promote_requested" not in events
        assert "deployment.qdrant_promote_failed" not in events
    assert "deployment.qdrant_promote_succeeded" not in events
    assert all(lease["released_at"] for lease in ledger.list_leases())


@pytest.mark.parametrize("paused", [False, True])
def test_legacy_resume_outage_retries_without_target_shape(
    config, ledger, qdrant_case, monkeypatch, paused
):
    from cobox.hangar.provision import Provisioner, ProvisionError
    from cobox.hangar.resume import ResumeError

    if paused:
        ledger.begin_pause("sample")
        ledger.record_pause_resources("sample", [], [])
        ledger.complete_pause("sample")
    snapshot = ledger.pause_record("sample")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id='fixture', fixture_verification=NULL, "
            "fixture_state_path='state.json', target_identity=NULL, target_migrations_tree=NULL"
        )
    discovery = SimpleNamespace(ready=lambda *_: Ready({}, "ready", configuration_default=True))
    with pytest.raises(ResumeError) as error:
        resume_deployment(config, ledger, "sample", discovery=discovery)
    deployment = ledger.get_deployment("sample")
    command = f"cobox deploy --instance sample --rev {deployment.revision} --fixture fixture --fork"
    assert command in str(error.value) and "cobox fixture verify" not in str(error.value)
    assert deployment.state == "degraded"
    assert deployment.fixture_verification is None
    assert ledger.pause_record("sample") == snapshot
    with pytest.raises(ProvisionError, match="no recorded target shape"):
        Provisioner(config, ledger, discovery).verify_fixture("sample")


@pytest.mark.parametrize("action", ["promotion", "lease"])
@pytest.mark.parametrize("verification", [None, "pending", "ok"])
def test_promotion_and_lease_check_only_unverified_counts(
    config, ledger, qdrant_case, monkeypatch, action, verification
):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_id='fixture', "
            "target_identity='fake:abc', target_migrations_tree='MISSING'"
        )
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET fixture_verification=?", (verification,))
    checks = []

    def changed_counts(*_args, **_kwargs):
        checks.append(True)
        if verification == "ok":
            raise QdrantFixtureError("tenant counts differ after ingestion")
        return {}

    monkeypatch.setattr("cobox.fixtures.qdrant.verify", changed_counts)
    if verification in {None, "pending"}:
        with pytest.raises(QdrantFixtureError, match="run cobox fixture verify sample"):
            if action == "promotion":
                memory.promote_deployment(config, ledger, "sample")
            else:
                memory.lease_deployment(config, ledger, "sample", "caller", "1h")
        deployment = ledger.get_deployment("sample")
        assert deployment.state == "degraded"
        assert deployment.fixture_verification == verification
        assert checks == []
        assert all(lease["released_at"] for lease in ledger.list_leases())
        event = next(
            e for e in ledger.list_events() if e.kind == "deployment.qdrant_promote_refused"
        )
        assert event.message == (
            "fixture verification failed: fixture attachment requires full verification; "
            "run cobox fixture verify sample"
        )
        return
    # Leasing requires verified data before admitting a caller. Promotion is the
    # readiness transition for a deployment with no verification result.
    if verification != "ok":
        memory.promote_deployment(config, ledger, "sample")
    if action == "promotion":
        memory.promote_deployment(config, ledger, "sample")
    else:
        memory.lease_deployment(config, ledger, "sample", "caller", "1h")
    deployment = ledger.get_deployment("sample")
    assert deployment.state == "ready"
    assert deployment.fixture_verification == "ok"
    assert checks == ([] if verification == "ok" else [True])


def test_promotion_captures_live_placement_and_rollback_restores_it(config, ledger, qdrant_case):
    previous = copy.deepcopy(qdrant_case["settings"])
    snapshot = {}
    memory.promote_deployment(config, ledger, "sample", previous_placement=snapshot)
    assert set(snapshot) == {COLLECTION}
    assert qdrant_case["settings"] != previous
    memory.restore_placement(config, ledger, "sample", snapshot)
    assert qdrant_case["settings"] == previous
