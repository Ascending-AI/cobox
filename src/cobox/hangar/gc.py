from __future__ import annotations

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

from cobox.core import attempts, ownership
from cobox.core.config import Config
from cobox.core.daemon_leases import require_accepted
from cobox.core.ledger import Ledger, volume_intent_in_flight
from cobox.fixtures.api import drop_volume
from cobox.hangar import fork_tools, lifecycle, reclaim, tombstones, unclaimed
from cobox.hangar.discovery import Discovery
from cobox.hangar.pr_state import refresh_pr_state
from cobox.hangar.provision import Provisioner


class GarbageCollector:
    def __init__(
        self,
        config: Config,
        ledger: Ledger,
        discovery: Discovery,
        provisioner: Provisioner,
    ):
        self.config = config
        self.ledger = ledger
        self.discovery = discovery
        self.provisioner = provisioner

    def _safe_orphans(self, namespace_names: set[str]) -> list[str]:
        return []

    @ownership.deduplicate_refusals()
    @attempts.timed_step
    def collect(self, *, dry_run: bool = False) -> dict:
        if not dry_run:
            require_accepted(self.config, ledger=self.ledger)
        # A failed namespace listing is not evidence that every namespace disappeared.
        errors = []
        try:
            namespace_names = self.discovery.namespace_names()
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            namespace_names = None
            errors.append(f"namespaces: {error}")
        from cobox.core.supervisor import observe

        for item in self.ledger.list_deployments():
            if item["state"] == "degraded" and not item["legacy"]:
                observe(self.ledger, self.ledger.get_deployment(item["instance"]))
        pr_snapshot = refresh_pr_state(self.config)
        if not dry_run:
            self.ledger.append_event("gc.pr_state", "gc", json.dumps(pr_snapshot.status()))
        candidates = (
            self.ledger.gc_candidates(
                self.config.retention.dead_idle,
                paused=self.config.retention.paused,
                supervisor_recovery=self.config.retention.supervisor_recovery,
                namespace_names=namespace_names,
                protected=self.config.protected,
                pr_state=pr_snapshot.observation,
            )
            if namespace_names is not None
            else []
        )
        # Takeovers must finish their proof and CAS checks before normal teardown.
        candidates = [item for item in candidates if not item[0].taken_from_daemon]
        deployments = [deployment.instance for deployment, _ in candidates]
        proxies = self._safe_orphans(namespace_names) if namespace_names is not None else []
        result = {
            "dry_run": dry_run,
            "deployments": deployments.copy(),
            "orphaned_proxies": proxies.copy(),
            "candidates": [decision for _, decision in candidates],
            "pr_refresh": pr_snapshot.status(),
            "reasons": {
                **{
                    deployment.instance: self._reason(decision)
                    for deployment, decision in candidates
                },
            },
            "orphaned_qdrant_collections": [],
            "orphaned_garage_buckets": [],
            "errors": errors,
            "reclaim": [],
            "unclaimed": [],
            "service_owned": [],
        }
        fork_tools.recover(self.config, self.ledger, self.provisioner, result, dry_run=dry_run)
        resources, claimed, refusals = [], set(), {}
        try:
            claimed.update(self._recover_volume_intents(result, dry_run=dry_run))
        except Exception as error:
            errors.append(f"volume intent recovery: {error}")
        inventory_errors = len(errors)
        namespace_evidence_complete = False
        try:
            resources = unclaimed.inventory(self.config, self.ledger, namespace_names, errors)
            namespace_evidence_complete = (
                namespace_names is not None and len(errors) == inventory_errors
            )
        except Exception as error:
            errors.append(f"unclaimed inventory: {error}")
        try:
            tombstone_claimed, refusals = tombstones.collect(
                self.config, self.ledger, self.provisioner, resources, result, dry_run=dry_run
            )
            claimed.update(tombstone_claimed)
        except Exception as error:
            errors.append(f"reclaim: {error}")
        foreign_reasons = {}
        try:
            foreign_reasons = reclaim.collect(
                self.config,
                self.ledger,
                self.discovery,
                self.provisioner,
                result,
                dry_run=dry_run,
                resources=resources,
                namespace_evidence_complete=namespace_evidence_complete,
            )
        except Exception as error:
            errors.append(f"daemon reclaim: {error}")
        try:
            result["unclaimed"].extend(
                unclaimed.report(
                    self.config,
                    self.ledger,
                    resources,
                    claimed=claimed,
                    refusals=refusals,
                    foreign_reasons=foreign_reasons,
                    service_owned=result["service_owned"],
                    errors=errors,
                )
            )
        except Exception as error:
            errors.append(f"unclaimed report: {error}")
        if dry_run:
            return result
        for instance in deployments:
            try:
                with lifecycle.deployment_lock(self.config, instance):
                    # Recheck ledger claims immediately before each destructive action.
                    current = self.ledger.gc_candidates(
                        self.config.retention.dead_idle,
                        paused=self.config.retention.paused,
                        supervisor_recovery=self.config.retention.supervisor_recovery,
                        namespace_names=self.discovery.namespace_names(),
                        protected=self.config.protected,
                        pr_state=pr_snapshot.observation,
                        instance=instance,
                    )
                    if not current:
                        result["deployments"].remove(instance)
                        result["reasons"].pop(instance)
                        result["candidates"] = [
                            item for item in result["candidates"] if item["instance"] != instance
                        ]
                        continue
                    decision = current[0][1]
                    result["reasons"][instance] = self._reason(decision)
                    result["candidates"] = [
                        decision if item["instance"] == instance else item
                        for item in result["candidates"]
                    ]
                    self.ledger.append_event(
                        "gc.selected",
                        instance,
                        json.dumps({**decision, "pr_source": pr_snapshot.source}),
                    )
                    failure = self.ledger.cleanup_failure(current[0][0])
                    self.provisioner._destroy(
                        instance,
                        **({"keep_data": failure["keep_data"]} if failure else {}),
                        reclaim_gone=False,
                        reason="deployment destroyed by GC: "
                        f"{decision['rule']}: {decision['reason']}",
                    )
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
                result["errors"].append(f"{instance}: {error}")
                self.ledger.append_event_if_changed("gc.failed", instance, str(error))
        return result

    def _recover_volume_intents(self, result: dict, *, dry_run: bool) -> set[tuple]:
        """Reclaim stamped volumes left by dead volume_intent processes; leave everything else."""
        daemon = ownership.lock_identity(self.config, self.ledger.database)
        claimed: set[tuple] = set()
        deployments = self.ledger.list_deployments()
        protected_instances = self.ledger.protected_instances(self.config.protected)
        live_uids = {row["uid"] for row in deployments if row["state"] != "gone" and row["uid"]}
        kept_uids = {
            row["uid"]
            for row in deployments
            if row["uid"]
            and (
                row.get("keep_data")
                or row.get("pinned")
                or row.get("protected")
                or row["instance"] in protected_instances
            )
        }
        with self.ledger.database.transaction() as connection:
            live_fixtures = {
                row["id"]
                for row in connection.execute(
                    "SELECT id FROM fixture WHERE state NOT IN ('retired', 'failed')"
                ).fetchall()
            }
        for intent in self.ledger.interrupted_volume_intents():
            current = self.ledger.get_volume_intent(intent["id"])
            if current is None or volume_intent_in_flight(current):
                continue
            kind = current["kind"]
            owner_id = current["owner_id"]
            volume_name = current["volume_name"]
            wrapper = Path(current["wrapper_path"])
            cow_root = Path(current["cow_root"])
            if kind == "deployment" and (
                owner_id in kept_uids or current.get("instance") in protected_instances
            ):
                continue
            if (kind == "deployment" and owner_id in live_uids) or (
                kind == "fixture" and owner_id in live_fixtures
            ):
                if not dry_run:
                    self.ledger.clear_volume_intent(current["id"])
                continue
            if not wrapper.exists() and not wrapper.is_symlink():
                if not dry_run:
                    self.ledger.clear_volume_intent(current["id"])
                continue
            stamp = ownership.read_volume_stamp(wrapper, cow_root=cow_root)
            if (
                stamp.error
                or stamp.missing
                or not stamp.value
                or stamp.daemon != daemon
                or stamp.value.get("kind") != kind
                or stamp.value.get(kind) != owner_id
                or stamp.value.get("volume") != volume_name
            ):
                continue
            evidence = (
                f"interrupted volume intent {current['id']} for {kind} {owner_id}/{volume_name}; "
                f"stamp daemon={daemon}"
            )
            if not dry_run:
                deployment_stub = (
                    SimpleNamespace(
                        uid=owner_id,
                        instance=current.get("instance") or owner_id,
                        taken_from_daemon=None,
                    )
                    if kind == "deployment"
                    else None
                )
                drop_volume(
                    self.config,
                    wrapper,
                    driver=stamp.value.get("driver") or current["driver"],
                    cow_root=cow_root,
                    deployment=deployment_stub,
                    fixture_id=owner_id if kind == "fixture" else None,
                    volume=volume_name,
                    ledger=self.ledger,
                )
                self.ledger.clear_volume_intent(current["id"])
                self.ledger.append_event(
                    "gc.reclaimed",
                    current.get("instance") or owner_id,
                    f"volume {wrapper}: {evidence}",
                )
            result["reclaim"].append(
                dict(
                    instance=current.get("instance") or owner_id,
                    resource=f"volume {wrapper}",
                    evidence=evidence,
                )
            )
            claimed.add(("volume", str(wrapper)))
        return claimed

    @staticmethod
    def _reason(decision: dict) -> str:
        return (
            f"{decision['rule']}: {decision['reason']}; "
            f"last use={decision['last_used_at']}; "
            f"PR={decision['pr_state']} fetched={decision['pr_fetched_at']}; "
            f"paused since={decision['paused_since']}"
        )
