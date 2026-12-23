from __future__ import annotations

import json
import shutil
import subprocess
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from app_support import create_managed_deployment

from cobox.core import shell
from cobox.core.config import Config
from cobox.core.ledger import Ledger
from cobox.core.models import timestamp
from cobox.hangar.gc import GarbageCollector

NOW = datetime(2026, 9, 30, tzinfo=UTC)


def pull(*, number=42, state=None, merged=True, branch="topic", head="a" * 40):
    return dict(
        number=number,
        state=state or ("MERGED" if merged else "CLOSED"),
        mergedAt=timestamp(NOW) if merged else None,
        headRefName=branch,
        headRefOid=head,
    )


class RecordingProvisioner:
    def __init__(self) -> None:
        self.destroyed: list[str] = []
        self.reasons: list[str] = []

    def _destroy(self, instance: str, *, reclaim_gone: bool, reason: str) -> None:
        assert reclaim_gone is False
        self.destroyed.append(instance)
        self.reasons.append(reason)


class FakeDiscovery:
    def discover_deployments(self):
        return []

    def __init__(self) -> None:
        self.namespaces: set[str] = set()
        self.proxies: list[str] = []
        self.collections: list[str] = []
        self.buckets: list[str] = []

    def namespace_names(self) -> set[str]:
        return self.namespaces

    def qdrant_collection_names(self) -> list[str]:
        return self.collections

    def garage_bucket_names(self) -> list[str]:
        return self.buckets

    def orphaned_tilt_proxies(self, namespace_names: set[str]) -> list[str]:
        return [
            proxy
            for proxy in self.proxies
            if f"appa-{proxy.removeprefix('tilt-ui-proxy-')}" not in namespace_names
        ]


@pytest.fixture
def gc_case(tmp_path: Path, config: Config, ledger: Ledger, monkeypatch):
    monkeypatch.setattr("cobox.hangar.unclaimed.inventory", lambda *_: [])
    discovery = FakeDiscovery()
    provisioner = RecordingProvisioner()
    commands = []
    pulls = []

    def run(argv, **kwargs):
        from app_support import ownership_read

        answer = ownership_read(argv, ledger)
        if answer is not None:
            return answer
        commands.append((argv, kwargs))
        if argv[:3] == ["gh", "pr", "list"]:
            return subprocess.CompletedProcess(argv, 0, json.dumps(pulls), "")
        assert argv[:5] == [
            "kubectl",
            "-n",
            "appa-tilt-proxy",
            "delete",
            "deployment,service,ingress",
        ]
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(shell, "run", run)
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: NOW)
    monkeypatch.setattr("cobox.hangar.pr_state.timestamp", lambda: timestamp(NOW))
    collector = GarbageCollector(config, ledger, discovery, provisioner)  # type: ignore[arg-type]

    def deployment(instance="sample", *, state="ready", protected=False, age="old"):
        checkout = tmp_path / instance
        checkout.mkdir()
        create_managed_deployment(
            ledger,
            instance,
            str(checkout),
            "casey",
            revision="a" * 40,
            branch="topic",
            head_commit="a" * 40,
            pr_number=42,
            unit_name=f"cobox-tilt-{instance}",
            protected=protected,
        )
        ledger.set_deployment_state(instance, state)
        created = NOW - timedelta(days=10 if age == "old" else 1)
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET created_at=?, last_used_at=? WHERE instance=?",
                (timestamp(created), timestamp(created), instance),
            )
        discovery.namespaces.add(f"fake-{instance}")
        return checkout

    return collector, discovery, provisioner, commands, pulls, deployment


def test_expired_lease_keeps_healthy_warm_deployment(gc_case, ledger: Ledger) -> None:
    collector, _, provisioner, _, _, deployment = gc_case
    deployment()
    ledger.create_lease("sample", "casey", "1m", now=NOW - timedelta(days=5))
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


@pytest.mark.parametrize("rule", ["namespace", "checkout", "degraded", "merged", "closed"])
def test_gc_dead_rules_and_dry_run_reasons(gc_case, ledger, rule: str) -> None:
    collector, discovery, provisioner, commands, pulls, deployment = gc_case
    checkout = deployment(
        state="degraded" if rule == "degraded" else "ready",
        age="old" if rule in {"merged", "closed"} else "young",
    )
    if rule == "namespace":
        discovery.namespaces.clear()
    elif rule == "checkout":
        shutil.rmtree(checkout)
    elif rule in {"merged", "closed"}:
        pulls.append(pull(merged=rule == "merged"))
    result = collector.collect(dry_run=True)
    assert result["deployments"] == ["sample"]
    assert rule in result["reasons"]["sample"]
    assert result["errors"] == []
    assert provisioner.destroyed == []
    assert all(argv[0] == "gh" for argv, _ in commands)
    assert collector.collect()["deployments"] == ["sample"]
    assert provisioner.destroyed == ["sample"]
    # Jobs the destroy stops record that GC stopped them, and under which rule.
    assert provisioner.reasons == [
        f"deployment destroyed by GC: {result['candidates'][0]['rule']}: "
        f"{result['candidates'][0]['reason']}"
    ]
    event = next(event for event in ledger.list_events() if event.kind == "gc.selected")
    assert json.loads(event.message)["rule"] == result["candidates"][0]["rule"]


@pytest.mark.parametrize("rule", ["namespace", "checkout", "degraded", "merged", "paused"])
@pytest.mark.parametrize(
    "guard",
    ["protected", "config", "lease", "queued", "running", "pinned", "registered", "adopted"],
)
def test_dead_rules_preserve_protected_and_active_deployments(gc_case, ledger, rule, guard):
    collector, discovery, provisioner, _, pulls, deployment = gc_case
    checkout = deployment(
        state="degraded" if rule == "degraded" else "ready", protected=guard == "protected"
    )
    if guard == "pinned":
        ledger.set_deployment_pin("sample", True, "casey")
    elif guard in {"registered", "adopted"}:
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET kind=?", (guard,))
    elif guard in {"protected", "config"}:
        collector.config = replace(collector.config, protected=("sample",))
    elif guard == "lease":
        ledger.create_lease("sample", "casey", "1d", now=NOW)
    elif guard in {"queued", "running"}:
        job = _job(ledger)
        if guard == "running":
            ledger.mark_job_running(job.id)
    if rule == "paused":
        set_paused(
            ledger, paused_since=NOW - timedelta(days=31), last_used_at=NOW - timedelta(days=31)
        )
    if rule == "namespace":
        discovery.namespaces.clear()
    elif rule == "checkout":
        shutil.rmtree(checkout)
    if rule == "merged":
        pulls.append(pull())
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


def _job(ledger: Ledger, *, job_class="eval", unit_name="cobox-job-test", detach=False):
    return ledger.create_job(
        "test",
        job_class,
        "casey",
        ["true"],
        cwd=None,
        env_keys=[],
        unit_name=unit_name,
        log_path=None,
        deployment_instance="sample",
        detach=detach,
    )


@pytest.mark.parametrize("state", ["starting", "stopping", "gone"])
def test_transitional_and_gone_deployments_are_kept(gc_case, state):
    collector, discovery, provisioner, _, _, deployment = gc_case
    deployment(state=state)
    discovery.namespaces.clear()
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


@pytest.mark.parametrize("kind", ["adopted", "registered"])
def test_gc_preserves_non_cobox_deployments(gc_case, ledger, kind):
    collector, discovery, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET kind=?", (kind,))
    discovery.namespaces.clear()
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


@pytest.mark.parametrize("pulls_state", ["open", "none", "mixed", "error", "malformed", "timeout"])
def test_unknown_or_open_pr_keeps_old_healthy_deployment(gc_case, monkeypatch, pulls_state):
    collector, _, provisioner, _, pulls, deployment = gc_case
    deployment()
    if pulls_state in {"open", "mixed"}:
        pulls.append(pull(state="OPEN", merged=False))
    if pulls_state == "mixed":
        pulls.append(pull(number=43))
    if pulls_state in {"error", "malformed", "timeout"}:

        def run(argv, **kwargs):
            if pulls_state == "timeout":
                raise subprocess.TimeoutExpired(argv, 30)
            return subprocess.CompletedProcess(argv, 1 if pulls_state == "error" else 0, "bad", "")

        monkeypatch.setattr(shell, "run", run)
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


@pytest.mark.parametrize("activity", ["creation", "lease", "heartbeat", "resume"])
def test_closed_pr_requires_dead_idle_after_last_use(gc_case, ledger, activity):
    collector, _, provisioner, _, pulls, deployment = gc_case
    deployment(age="young" if activity == "creation" else "old")
    pulls.append(pull())
    recent = NOW - timedelta(days=1)
    if activity == "lease":
        ledger.create_lease("sample", "casey", "1h", now=recent)
    elif activity == "heartbeat":
        lease = ledger.create_lease("sample", "casey", "10d", now=NOW - timedelta(days=5))
        ledger.heartbeat_lease(lease.id, ttl="1h", now=recent)
    elif activity == "resume":
        ledger.touch_last_used("sample", at=timestamp(recent))
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


def test_closed_pr_dead_idle_boundary_and_config_override(gc_case, ledger):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    pulls.append(pull())
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET last_used_at=?", (timestamp(NOW - timedelta(days=3)),)
        )
    assert collector.collect(dry_run=True)["deployments"] == ["sample"]
    collector.config = replace(
        collector.config, retention=replace(collector.config.retention, dead_idle="4d")
    )
    assert collector.collect(dry_run=True)["deployments"] == []


@pytest.mark.parametrize("matching_supervisor", [True, False])
def test_only_serving_tilt_supervisor_does_not_block_gc(gc_case, ledger, matching_supervisor):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")
    job = _job(
        ledger,
        job_class="build",
        detach=True,
        unit_name="cobox-tilt-sample" if matching_supervisor else "cobox-job-other",
    )
    ledger.mark_job_running(job.id)
    if matching_supervisor:
        ledger.release_job_slot(job.id)
    else:
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE job SET slot_released_at=?", (timestamp(NOW),))
    collector.collect()
    assert provisioner.destroyed == (["sample"] if matching_supervisor else [])


def test_gc_rechecks_claims_before_destroy(gc_case, ledger, monkeypatch):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")

    def acquire_lease(namespace_names):
        ledger.create_lease("sample", "casey", "1d", now=NOW)
        return []

    monkeypatch.setattr(collector, "_safe_orphans", acquire_lease)
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


def test_gc_rechecks_recovery_retention_before_destroy(gc_case, ledger, monkeypatch):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")
    collector.config = replace(
        collector.config, retention=replace(collector.config.retention, supervisor_recovery="3d")
    )
    lost_at = timestamp(NOW - timedelta(days=2))
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET degraded_at=?", (lost_at,))

    def observe_loss(namespace_names):
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET supervisor_lost_at=?", (lost_at,))
        return []

    monkeypatch.setattr(collector, "_safe_orphans", observe_loss)
    result = collector.collect()
    assert not result["errors"] and not result["deployments"]
    assert not result["candidates"] and not result["reasons"]
    assert provisioner.destroyed == []


def test_namespace_lookup_failure_never_means_all_namespaces_gone(gc_case, monkeypatch):
    collector, discovery, provisioner, _, _, deployment = gc_case
    deployment()

    def unavailable():
        raise RuntimeError("kubectl unavailable")

    monkeypatch.setattr(discovery, "namespace_names", unavailable)
    result = collector.collect()
    assert result["deployments"] == []
    assert result["errors"] == ["namespaces: kubectl unavailable"]
    assert provisioner.destroyed == []


def test_namespace_recreated_since_plan_is_kept(gc_case, monkeypatch):
    collector, discovery, provisioner, _, _, deployment = gc_case
    deployment()
    discovery.namespaces.clear()

    def recreate_namespace(namespace_names):
        discovery.namespaces.add("fake-sample")
        return []

    monkeypatch.setattr(collector, "_safe_orphans", recreate_namespace)
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


def test_pr_refresh_is_batched_and_uses_recorded_number(gc_case, ledger):
    collector, _, provisioner, commands, pulls, deployment = gc_case
    deployment("first")
    deployment("second")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET revision=?, branch=?, head_commit=?",
            ("b" * 40, "renamed", "c" * 40),
        )
    pulls.append(pull())
    assert collector.collect()["deployments"] == ["first", "second"]
    assert provisioner.destroyed == ["first", "second"]
    assert len(commands) == 1
    argv, _ = commands[0]
    assert argv[:3] == ["gh", "pr", "list"]
    assert argv[argv.index("--state") + 1] == "all"
    assert "number,state,mergedAt,headRefName,headRefOid" in argv


@pytest.mark.parametrize(
    "failure",
    [
        RuntimeError("cleanup failed"),
        OSError("missing command"),
        subprocess.TimeoutExpired("just down", 600),
    ],
)
def test_destroy_failure_is_recorded_and_collection_continues(
    gc_case, ledger, monkeypatch, failure
):
    collector, discovery, provisioner, commands, _, deployment = gc_case
    deployment("failed", state="degraded")
    deployment("next", state="degraded")
    discovery.proxies = ["tilt-ui-proxy-orphan"]

    def destroy(instance, *, reclaim_gone, reason):
        assert reclaim_gone is False and reason.startswith("deployment destroyed by GC: ")
        if instance == "failed":
            raise failure
        provisioner.destroyed.append(instance)

    monkeypatch.setattr(provisioner, "_destroy", destroy)
    result = collector.collect()
    assert result["errors"] == [f"failed: {failure}"]
    assert provisioner.destroyed == ["next"]
    assert not any("delete" in command for command, _ in commands)
    assert any(
        event.kind == "gc.failed" and event.subject == "failed" for event in ledger.list_events()
    )


@pytest.mark.parametrize("expired", [False, True])
def test_gc_retained_builds_use_expiry_instead_of_dead_rules(gc_case, ledger, expired):
    collector, discovery, provisioner, _, pulls, deployment = gc_case
    checkout = deployment()
    # Neither a vanished checkout/namespace nor a closed PR shortens retention.
    shutil.rmtree(checkout)
    discovery.namespaces.clear()
    pulls.append(pull())
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='retained', retained_fixture_id='fixture', expires_at=?",
            (timestamp(NOW + timedelta(seconds=-1 if expired else 1)),),
        )
    dry = collector.collect(dry_run=True)
    assert dry["deployments"] == (["sample"] if expired else [])
    if expired:
        assert "retained fixture build expired" in dry["reasons"]["sample"]
    assert provisioner.destroyed == []
    collector.collect()
    assert provisioner.destroyed == (["sample"] if expired else [])


@pytest.mark.parametrize("work_class", ["build", "ingest"])
def test_expired_retained_build_ignores_only_its_tilt_supervisor(gc_case, ledger, work_class):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment()
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='retained', expires_at=?",
            (timestamp(NOW - timedelta(seconds=1)),),
        )
    job = _job(ledger, job_class=work_class, unit_name="cobox-tilt-sample", detach=True)
    ledger.mark_job_running(job.id)
    collector.collect()
    assert provisioner.destroyed == (["sample"] if work_class == "build" else [])


def test_cancelled_queued_resume_does_not_block_expiry(gc_case, ledger):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment()
    job = _job(ledger, job_class="ingest")
    ledger.finish_job(job.id, "cancelled")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET state='retained', expires_at=?",
            (timestamp(NOW - timedelta(seconds=1)),),
        )
        connection.execute(
            """INSERT INTO fixture(id,corpus,identity,state,built_from_instance,created_at,job_id)
               VALUES ('fixture','corpus','identity','building','sample',?,?)""",
            (timestamp(NOW), job.id),
        )
    collector.collect()
    assert provisioner.destroyed == ["sample"]


@pytest.mark.parametrize(
    ("state", "attached"), [("paused", True), ("paused", False), ("ready", False)]
)
@pytest.mark.parametrize("rule", ["namespace", "checkout", "merged", "closed"])
def test_gc_rules_apply_to_paused_and_detached_deployments(gc_case, ledger, state, attached, rule):
    collector, discovery, provisioner, _, pulls, deployment = gc_case
    checkout = deployment(state=state)
    ledger.set_supervisor_attachment("sample", attached)
    if rule == "namespace":
        discovery.namespaces.clear()
    elif rule == "checkout":
        shutil.rmtree(checkout)
    elif rule in {"merged", "closed"}:
        pulls.append(pull(merged=rule == "merged"))
    assert collector.collect(dry_run=True)["deployments"] == ["sample"]
    assert collector.collect()["deployments"] == ["sample"]
    assert provisioner.destroyed == ["sample"]


def test_degraded_detached_deployment_is_collectible(gc_case, ledger):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")
    ledger.set_supervisor_attachment("sample", False)
    assert collector.collect()["deployments"] == ["sample"]
    assert provisioner.destroyed == ["sample"]


def test_gc_rechecks_pause_before_destroy(gc_case, ledger, monkeypatch):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")

    def pause(namespace_names):
        ledger.set_supervisor_attachment("sample", False)
        ledger.set_deployment_state("sample", "paused")
        return []

    monkeypatch.setattr(collector, "_safe_orphans", pause)
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


@pytest.mark.parametrize(
    "rule", ["namespace", "checkout", "degraded", "merged", "closed", "retained"]
)
def test_gc_skips_pinned_deployments_under_every_deletion_rule(gc_case, ledger, rule):
    collector, discovery, provisioner, commands, pulls, deployment = gc_case
    checkout = deployment(state="degraded" if rule == "degraded" else "ready")
    ledger.set_deployment_pin("sample", True, "alex")
    if rule == "namespace":
        discovery.namespaces.clear()
    elif rule == "checkout":
        shutil.rmtree(checkout)
    elif rule in {"merged", "closed"}:
        pulls.append(pull(merged=rule == "merged"))
    elif rule == "retained":
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET state='retained', expires_at=?",
                (timestamp(NOW - timedelta(seconds=1)),),
            )
    assert collector.collect(dry_run=True)["deployments"] == []
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []
    assert all(argv[0] == "gh" for argv, _ in commands)
    ledger.set_deployment_pin("sample", False, "blair")
    assert collector.collect()["deployments"] == ["sample"]
    assert provisioner.destroyed == ["sample"]


def test_gc_rechecks_pin_before_destroy(gc_case, ledger, monkeypatch):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")

    def pin(namespace_names):
        ledger.set_deployment_pin("sample", True, "alex")
        return []

    monkeypatch.setattr(collector, "_safe_orphans", pin)
    assert collector.collect()["deployments"] == []
    assert provisioner.destroyed == []


def set_paused(ledger, *, paused_since, last_used_at):
    ledger.set_deployment_state("sample", "paused")
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO deployment_pause(deployment_instance,started_at,completed_at) "
            "VALUES ('sample',?,?)",
            (timestamp(paused_since), timestamp(paused_since)),
        )
        connection.execute("UPDATE deployment SET last_used_at=?", (timestamp(last_used_at),))


@pytest.mark.parametrize("rule", ["pr", "paused"])
@pytest.mark.parametrize("offset", [-1, 0, 1])
def test_gc_retention_boundaries(gc_case, ledger, rule, offset):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    days = 3 if rule == "pr" else 30
    boundary = NOW - timedelta(days=days) + timedelta(seconds=offset)
    if rule == "pr":
        pulls.append(pull())
        ledger.touch_last_used("sample", at=timestamp(boundary))
    else:
        set_paused(ledger, paused_since=boundary, last_used_at=boundary)
    result = collector.collect(dry_run=True)
    assert result["deployments"] == (["sample"] if offset <= 0 else [])
    if result["candidates"]:
        decision = result["candidates"][0]
        assert decision["rule"] == ("pr_dead_idle" if rule == "pr" else "paused_unused")
        assert decision["last_used_at"] == timestamp(boundary)
        assert decision["pr_state"] == ("merged" if rule == "pr" else None)
        assert decision["pr_fetched_at"] == (timestamp(NOW) if rule == "pr" else None)
        assert decision["paused_since"] == (timestamp(boundary) if rule == "paused" else None)


@pytest.mark.parametrize("recent_field", ["paused_since", "last_used_at"])
def test_paused_rule_requires_both_pause_and_use_to_be_old(gc_case, ledger, recent_field):
    collector, _, _, _, _, deployment = gc_case
    deployment()
    fields = dict.fromkeys(("paused_since", "last_used_at"), NOW - timedelta(days=31))
    fields[recent_field] = NOW - timedelta(days=29)
    set_paused(ledger, **fields)
    assert collector.collect(dry_run=True)["deployments"] == []
    collector.config = replace(
        collector.config, retention=replace(collector.config.retention, paused="28d")
    )
    assert collector.collect(dry_run=True)["deployments"] == ["sample"]


def test_paused_without_record_never_deleted_on_pause_grounds(gc_case):
    collector, _, _, _, _, deployment = gc_case
    deployment(state="paused")
    assert collector.collect(dry_run=True)["deployments"] == []


@pytest.mark.parametrize("failure", ["exit", "timeout", "malformed"])
def test_pr_cache_survives_restart_and_refresh_failure(gc_case, ledger, monkeypatch, failure):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    pulls.append(pull())
    first = collector.collect(dry_run=True)
    assert first["pr_refresh"]["source"] == "github"
    assert (collector.config.state_dir / "pr-state.json").is_file()
    collector = GarbageCollector(
        collector.config, ledger, collector.discovery, collector.provisioner
    )

    def unavailable(argv, **kwargs):
        assert argv[:3] == ["gh", "pr", "list"]
        if failure == "timeout":
            raise subprocess.TimeoutExpired(argv, 60)
        return subprocess.CompletedProcess(argv, 1 if failure == "exit" else 0, "bad", "offline")

    monkeypatch.setattr(shell, "run", unavailable)
    monkeypatch.setattr(
        "cobox.hangar.pr_state.timestamp", lambda: timestamp(NOW + timedelta(days=1))
    )
    result = collector.collect()
    assert result["deployments"] == ["sample"]
    assert result["pr_refresh"]["source"] == "cache"
    assert "using cache" in result["pr_refresh"]["warning"]
    assert result["candidates"][0]["pr_fetched_at"] == timestamp(NOW)
    event = next(event for event in ledger.list_events() if event.kind == "gc.selected")
    decision = json.loads(event.message)
    assert decision["rule"] == "pr_dead_idle" and decision["pr_source"] == "cache"
    assert decision["pr_fetched_at"] == timestamp(NOW)
    assert any(
        '"source": "cache"' in event.message
        for event in ledger.list_events()
        if event.kind == "gc.pr_state"
    )


@pytest.mark.parametrize("cache", [None, "bad", '{"fetched_at": null, "pulls": []}'])
def test_never_fetched_pr_is_kept_when_github_is_unavailable(gc_case, monkeypatch, cache):
    collector, _, _, _, _, deployment = gc_case
    deployment()
    if cache is not None:
        (collector.config.state_dir / "pr-state.json").write_text(cache)
    monkeypatch.setattr(
        shell, "run", lambda argv, **kwargs: subprocess.CompletedProcess(argv, 1, "", "offline")
    )
    result = collector.collect(dry_run=True)
    assert result["deployments"] == []
    assert result["pr_refresh"]["source"] == "unavailable"
    assert "no cached PR state" in result["pr_refresh"]["warning"]


@pytest.mark.parametrize("match", ["branch_head", "wrong_branch", "wrong_head", "ambiguous"])
def test_pr_match_requires_recorded_branch_and_head_without_number(gc_case, ledger, match):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET pr_number=NULL")
    pulls.append(
        pull(
            branch="other" if match == "wrong_branch" else "topic",
            head="b" * 40 if match == "wrong_head" else "a" * 40,
        )
    )
    if match == "ambiguous":
        pulls.append(pull(number=43))
    assert collector.collect(dry_run=True)["deployments"] == (
        ["sample"] if match == "branch_head" else []
    )


def test_omitted_cached_pr_keeps_its_original_fetch_time(gc_case, monkeypatch):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    pulls.append(pull())
    collector.collect(dry_run=True)
    pulls.clear()
    monkeypatch.setattr(
        "cobox.hangar.pr_state.timestamp", lambda: timestamp(NOW + timedelta(days=1))
    )
    result = collector.collect(dry_run=True)
    assert result["candidates"][0]["pr_fetched_at"] == timestamp(NOW)
    assert result["pr_refresh"]["fetched_at"] == timestamp(NOW + timedelta(days=1))


def test_refreshed_open_pr_replaces_cached_closed_state(gc_case):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    pulls.append(pull())
    collector.collect(dry_run=True)
    pulls[:] = [pull(state="OPEN", merged=False)]
    assert collector.collect(dry_run=True)["deployments"] == []


def test_lease_release_and_expiry_do_not_reset_last_use(gc_case, ledger):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    pulls.append(pull())
    lease = ledger.create_lease("sample", "casey", "10d", now=NOW - timedelta(days=5))
    ledger.release_lease(lease.id)
    assert collector.collect(dry_run=True)["deployments"] == ["sample"]


def test_cached_other_pr_does_not_authorize_never_fetched_deployment(gc_case, ledger, monkeypatch):
    collector, _, _, _, pulls, deployment = gc_case
    deployment("known")
    deployment("unknown")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET pr_number=99, branch='other', head_commit=? "
            "WHERE instance='unknown'",
            ("b" * 40,),
        )
    pulls.append(pull())
    collector.collect(dry_run=True)
    monkeypatch.setattr(
        shell, "run", lambda argv, **kwargs: subprocess.CompletedProcess(argv, 1, "", "offline")
    )
    result = collector.collect(dry_run=True)
    assert result["deployments"] == ["known"]
    assert result["pr_refresh"]["source"] == "cache"


def test_failed_pr_cache_write_keeps_live_observation(gc_case, monkeypatch):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    pulls.append(pull())

    def unwritable(self, target):
        raise OSError("read-only cache")

    monkeypatch.setattr(Path, "replace", unwritable)
    result = collector.collect(dry_run=True)
    assert result["deployments"] == ["sample"]
    assert result["pr_refresh"]["source"] == "github"
    assert "cache write failed" in result["pr_refresh"]["warning"]
    assert not (collector.config.state_dir / "pr-state.json").exists()
    assert not list(collector.config.state_dir.glob("tmp*"))


def test_old_row_without_last_use_falls_back_to_creation(gc_case, ledger):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    pulls.append(pull())
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET last_used_at=NULL")
    result = collector.collect(dry_run=True)
    assert result["deployments"] == ["sample"]
    assert result["candidates"][0]["last_used_at"] == timestamp(NOW - timedelta(days=10))


def test_recent_job_completion_does_not_reset_last_use(gc_case, ledger):
    collector, _, _, _, pulls, deployment = gc_case
    deployment()
    pulls.append(pull())
    job = _job(ledger)
    ledger.finish_job(job.id, "succeeded")
    assert collector.collect(dry_run=True)["deployments"] == ["sample"]


def test_paused_deletion_uses_destroy_and_records_rule(gc_case, ledger):
    collector, _, provisioner, _, _, deployment = gc_case
    deployment()
    set_paused(ledger, paused_since=NOW - timedelta(days=31), last_used_at=NOW - timedelta(days=31))
    ledger.set_deployment_pin("sample", True, "casey")
    assert collector.collect()["deployments"] == []
    ledger.set_deployment_pin("sample", False, "casey")
    result = collector.collect()
    assert result["deployments"] == ["sample"]
    assert provisioner.destroyed == ["sample"]
    event = next(event for event in ledger.list_events() if event.kind == "gc.selected")
    decision = json.loads(event.message)
    assert decision["rule"] == "paused_unused"
    assert decision["paused_since"] == timestamp(NOW - timedelta(days=31))
    assert decision["paused_retention"] == "30d"


def test_gc_ignores_removed_protection(gc_case, ledger):
    collector, discovery, _, _, _, deployment = gc_case
    deployment(protected=True)
    discovery.namespaces.clear()
    discovery.proxies = ["tilt-ui-proxy-sample"]
    result = collector.collect(dry_run=True)
    assert result["deployments"] == ["sample"]
    assert result["orphaned_proxies"] == []


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("phase", ["inventory", "planning", "report"])
def test_unexpected_reclaim_errors_do_not_block_ordinary_gc(gc_case, monkeypatch, phase, dry_run):
    from cobox.core import ownership
    from cobox.hangar import unclaimed

    collector, _, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")
    monkeypatch.setattr(
        unclaimed,
        "inventory",
        lambda *args: [unclaimed.Resource("database", "manual", ownership.Stamp())],
    )

    def fail(*args, **kwargs):
        raise LookupError(f"unexpected {phase} failure")

    monkeypatch.setattr(
        {
            "inventory": "cobox.hangar.unclaimed.inventory",
            "planning": "cobox.hangar.tombstones.recorded_databases",
            "report": "cobox.hangar.unclaimed.manual_next",
        }[phase],
        fail,
    )
    result = collector.collect(dry_run=dry_run)
    assert result["service_owned"] == []
    assert result["deployments"] == ["sample"]
    assert provisioner.destroyed == ([] if dry_run else ["sample"])
    assert any(f"unexpected {phase} failure" in error for error in result["errors"])


@pytest.mark.parametrize("change", ["gone", "lease", "pin"])
def test_gc_rechecks_candidates_under_deployment_lock(gc_case, ledger, monkeypatch, change):
    from contextlib import contextmanager

    from cobox.hangar import lifecycle

    collector, _, provisioner, _, _, deployment = gc_case
    deployment(state="degraded")
    lock = lifecycle.deployment_lock

    @contextmanager
    def changed(config, instance):
        with lock(config, instance):
            if change == "gone":
                ledger.set_deployment_state(instance, "ready")
                assert ledger.mark_missing_gone(set()) == [instance]
            elif change == "lease":
                ledger.create_lease(instance, "casey", "1d", now=NOW)
            else:
                ledger.set_deployment_pin(instance, True, "casey")
            yield

    monkeypatch.setattr(lifecycle, "deployment_lock", changed)
    result = collector.collect()
    assert not result["errors"] and not result["deployments"]
    assert not provisioner.destroyed


@pytest.fixture
def service_gc(gc_case, monkeypatch):
    from cobox.fixtures import manager as fixtures
    from cobox.hangar import unclaimed

    collector, _, provisioner, _, _, _ = gc_case
    comments = {}
    monkeypatch.setattr(unclaimed, "inventory", lambda *args: unclaimed.databases(collector.config))

    def snapshot(query, **kwargs):
        assert "shobj_description" in query
        return json.dumps(
            [
                dict(name=name, stamp=comment, size_bytes=4096, connections=2)
                for name, comment in comments.items()
            ]
        )

    monkeypatch.setattr(fixtures, "postgres_sql", snapshot)
    return collector, provisioner, comments


def service_comment(*, name="results-store", unit="example-store.service", resource="store"):
    return json.dumps({"service": dict(name=name, unit=unit, resource=resource)})


@pytest.mark.parametrize(
    "comment,reason",
    [
        (service_comment(), "carries service results-store's mark"),
        ('{"service": null}', "carries a service mark"),
        ('{"service": {}}', "carries a service mark"),
        (None, "carries no cobox stamp"),
    ],
)
def test_stamp_reason_reports_service_marks(comment, reason):
    from cobox.core import ownership
    from cobox.hangar import unclaimed

    stamp = ownership.decode(comment, envelope=True)
    assert unclaimed.stamp_reason(stamp, "box", "uid") == reason


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("active", ["active", "inactive", "failed", "activating"])
def test_gc_reports_installed_service_owner(service_gc, monkeypatch, dry_run, active):
    from cobox.core import units

    collector, provisioner, comments = service_gc
    comments["store"] = service_comment()
    calls = []

    def state(unit):
        calls.append(unit)
        return dict(load_state="loaded", active_state=active)

    monkeypatch.setattr(units, "service_state", state)
    result = collector.collect(dry_run=dry_run)
    assert not result["unclaimed"] and not result["errors"] and not result["reclaim"]
    assert not provisioner.destroyed
    assert calls == ["example-store.service"]
    [entry] = result["service_owned"]
    assert entry == dict(
        kind="database",
        name="store",
        service="results-store",
        unit="example-store.service",
        load_state="loaded",
        active_state=active,
        cost=dict(size_bytes=4096, connections=2),
        next=(
            "Owned by service results-store (unit example-store.service). To release it, "
            "disable and remove that unit; cobox then lists it as unclaimed."
        ),
    )
    assert "DROP" not in json.dumps(entry)


@pytest.mark.parametrize("state", ["not-found", "masked", "error", "bad-setting"])
def test_gc_uninstalled_service_extends_existing_report(service_gc, monkeypatch, state):
    from cobox.core import units

    collector, _, comments = service_gc
    comments["store"] = None
    [original] = collector.collect(dry_run=True)["unclaimed"]
    comments["store"] = service_comment()
    monkeypatch.setattr(
        units, "service_state", lambda unit: dict(load_state=state, active_state="inactive")
    )
    result = collector.collect(dry_run=True)
    [entry] = result["unclaimed"]
    assert entry["reason"].startswith(original["reason"] + "; ")
    suffix = "is not installed" if state == "not-found" else f"has LoadState={state}"
    assert entry["reason"].endswith(
        f"marked as owned by service results-store, but its unit example-store.service {suffix}"
    )
    assert entry["next"] == original["next"] and "DROP DATABASE" in entry["next"]
    assert entry["owner"] == "results-store"
    assert not result["service_owned"] and not result["errors"]


@pytest.mark.parametrize(
    "mark,cause,owner",
    [
        (
            dict(name="results-store", unit="example-store.service", resource="original"),
            "service mark was written for original",
            "results-store",
        ),
        ([], "service mark unreadable: service must be an object", "unknown"),
        (None, "service mark unreadable: service must be an object", "unknown"),
        ({}, "service mark unreadable: name must be a non-empty string", "unknown"),
        (
            dict(name="results-store", unit="", resource="store"),
            "service mark unreadable: unit must be a non-empty string",
            "unknown",
        ),
        (
            dict(name="results-store", unit="-bad.service", resource="store"),
            "service mark unreadable: unit is not a plausible systemd unit name",
            "unknown",
        ),
    ],
)
def test_gc_invalid_service_mark_never_checks_unit(service_gc, monkeypatch, mark, cause, owner):
    from cobox.core import units

    collector, _, comments = service_gc
    comments["store"] = None
    [original] = collector.collect(dry_run=True)["unclaimed"]
    comments["store"] = json.dumps({"service": mark})
    monkeypatch.setattr(units, "service_state", lambda unit: pytest.fail("unexpected unit check"))
    result = collector.collect(dry_run=True)
    [entry] = result["unclaimed"]
    assert entry["reason"] == original["reason"] + "; " + cause
    assert entry["owner"] == owner and entry["next"] == original["next"]
    assert not result["service_owned"] and not result["errors"]


@pytest.mark.parametrize(
    "failure", [RuntimeError("bus unavailable"), subprocess.TimeoutExpired(["systemctl"], 30)]
)
def test_gc_service_check_failure_and_per_run_cache(service_gc, monkeypatch, failure):
    from cobox.core import units

    collector, _, comments = service_gc
    comments.update({name: service_comment(resource=name) for name in ("first", "second")})
    calls = []

    def state(unit):
        calls.append(unit)
        raise failure

    monkeypatch.setattr(units, "service_state", state)
    for _ in range(2):
        result = collector.collect(dry_run=True)
        assert not result["service_owned"]
        assert len(result["errors"]) == 2
        for entry in result["unclaimed"]:
            assert entry["owner"] == "results-store" and "DROP DATABASE" in entry["next"]
            reason = "service mark names unit example-store.service; unit state unknown: "
            assert reason + str(failure) in entry["reason"]
            assert any(entry["name"] in error and reason in error for error in result["errors"])
    assert calls == ["example-store.service"] * 2


def test_gc_checks_each_distinct_service_unit_once(service_gc, monkeypatch):
    from cobox.core import units

    collector, _, comments = service_gc
    comments.update({name: service_comment(resource=name) for name in ("first", "second")})
    comments["third"] = service_comment(resource="third", unit="another.service")
    calls = []

    def state(unit):
        calls.append(unit)
        return dict(load_state="loaded", active_state="inactive")

    monkeypatch.setattr(units, "service_state", state)
    result = collector.collect(dry_run=True)
    assert calls == ["example-store.service", "another.service"]
    assert len(result["service_owned"]) == 3


@pytest.mark.parametrize("dry_run", [False, True])
def test_gc_empty_service_owned_list(gc_case, dry_run):
    result = gc_case[0].collect(dry_run=dry_run)
    assert result["service_owned"] == []


def test_gc_cobox_stamp_takes_precedence_over_service_key(service_gc, monkeypatch):
    from cobox.core import units

    collector, _, comments = service_gc
    comments["store"] = json.dumps(
        {
            "cobox": {"daemon": "box", "deployment": "lost"},
            "service": dict(name="results-store", unit="example-store.service", resource="store"),
        }
    )
    monkeypatch.setattr(units, "service_state", lambda unit: pytest.fail("unexpected unit check"))
    result = collector.collect(dry_run=True)
    [entry] = result["unclaimed"]
    assert entry["owner"] == "box" and "incarnation its ledger does not know" in entry["reason"]
    assert not result["service_owned"] and not result["reclaim"]


@pytest.mark.parametrize("record", ["deployment", "provisional", "fixture"])
def test_gc_recorded_service_marked_database_keeps_existing_rules(
    service_gc, gc_case, ledger, monkeypatch, record
):
    from cobox.core import units

    collector, _, comments = service_gc
    comments["store"] = service_comment()
    if record == "fixture":
        with ledger.database.transaction() as connection:
            connection.execute(
                "INSERT INTO fixture(id,corpus,identity,state,created_at,template_databases) "
                "VALUES ('example','tiny','identity','ready','2026-01-01T00:00:00Z',?)",
                (json.dumps(dict(role="store")),),
            )
    else:
        gc_case[-1]()
        field = "databases" if record == "deployment" else "provision_databases"
        value = dict(role="store") if record == "deployment" else ["store"]
        with ledger.database.transaction() as connection:
            connection.execute(f"UPDATE deployment SET {field}=?", (json.dumps(value),))
    monkeypatch.setattr(units, "service_state", lambda unit: pytest.fail("unexpected unit check"))
    result = collector.collect(dry_run=True)
    assert not result["service_owned"] and not result["unclaimed"]


def test_cleanup_retry_is_bounded_and_only_allows_stop_unknown(gc_case, ledger, monkeypatch):
    collector, discovery, provisioner, _, _, deployment = gc_case
    deployment("failed", state="degraded")
    row = ledger.get_deployment("failed")
    ledger.note_adapter_unknown(row.instance, "Qdrant timeout", source="stop")
    ledger.note_cleanup_failure(row, "Qdrant timeout")

    def candidates():
        return ledger.gc_candidates(
            "1s", namespace_names=set(), pr_state=lambda _: {"pr_fetched_at": None}
        )

    assert not candidates()
    failure = ledger.cleanup_failure(row)
    assert failure["failures"] == 1
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: NOW + timedelta(seconds=61))
    assert [r.instance for r, _ in candidates()] == ["failed"]
    ledger.note_cleanup_failure(row, "Qdrant timeout")
    assert ledger.cleanup_failure(row)["failures"] == 2
    assert not candidates()
    monkeypatch.setattr("cobox.core.ledger.utc_now", lambda: NOW + timedelta(seconds=182))
    assert candidates()
    ledger.note_adapter_unknown(row.instance, "unknown readiness", source="ready")
    assert not candidates()
    ledger.clear_adapter_unknown(row.instance, "ready")
    ledger.complete_cleanup(row)
    assert not ledger.get_deployment(row.instance).adapter_unknown
    assert ledger.cleanup_failure(row) is None


def test_unknown_stop_without_cleanup_receipt_is_never_a_gc_candidate(gc_case, ledger):
    _, _, _, _, _, deployment = gc_case
    deployment("unknown", state="degraded")
    ledger.note_adapter_unknown("unknown", "unknown", source="stop")
    assert not ledger.gc_candidates("1s", namespace_names=set(), pr_state=lambda _: None)
