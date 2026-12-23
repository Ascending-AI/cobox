"""Reclaim only resources proved to belong to a recorded gone incarnation."""

from __future__ import annotations

import json
from contextlib import nullcontext
from pathlib import Path

from cobox.core import infra, ownership, runtimes
from cobox.core.models import parse_duration, parse_timestamp, utc_now
from cobox.fixtures.api import (
    delete_qdrant_collection,
    drop_clone_databases,
    drop_volume,
    qdrant_shared_client,
)
from cobox.hangar import lifecycle
from cobox.hangar.app.runtime import require_managed
from cobox.hangar.unclaimed import SOURCE_ERRORS, on_store, recorded_databases, stamp_reason

STATE_EVENTS = tuple(
    f"deployment.{state}"
    for state in ("unknown", "starting", "ready", "degraded", "paused", "stopping", "gone")
)
NO_TOMBSTONE = "no teardown receipt for this gone incarnation; namespace absence is not proof"


def gone_at(ledger, row):
    # Only teardown writes the uid receipt, atomically with its gone state event.
    # A later state transition invalidates it, even when the uid has not changed.
    with ledger.database.transaction() as connection:
        event = connection.execute(
            f"SELECT id, kind, ts FROM event WHERE subject=? AND kind IN "
            f"({','.join('?' for _ in STATE_EVENTS)}) ORDER BY id DESC LIMIT 1",
            (row.instance, *STATE_EVENTS),
        ).fetchone()
        if event and event["kind"] == "deployment.gone" and event["ts"] >= row.created_at:
            receipt = connection.execute(
                "SELECT message FROM event WHERE subject=? AND kind='deployment.destroyed' "
                "AND id>? AND ts=? ORDER BY id DESC LIMIT 1",
                (row.instance, event["id"], event["ts"]),
            ).fetchone()
            if receipt:
                try:
                    if json.loads(receipt["message"]).get("uid") == row.uid and row.uid:
                        return event["ts"]
                except (ValueError, AttributeError):
                    pass
    return None


def ineligible_reason(config, ledger, row):
    if row.state != "gone":
        return "row is no longer gone"
    if reason := ledger.cleanup_backoff(row, now=utc_now()):
        return reason
    if row.legacy:
        return "cobox never changes legacy rows"
    if row.keep_data:
        return "data was kept by destroy --keep-data"
    with ledger.database.transaction() as connection:
        protected = connection.execute(
            "SELECT protected FROM deployment WHERE instance=?", (row.instance,)
        ).fetchone()
    if (
        row.protected
        or (protected and protected[0])
        or row.instance in ledger.protected_instances(config.protected)
    ):
        return "gone row is protected"
    if row.pinned:
        return "gone row is pinned"
    if not row.uid:
        return "gone row carries no incarnation uid"
    if row.kind != "cobox":
        return "gone row is not kind=cobox"
    at = gone_at(ledger, row)
    if not at:
        return NO_TOMBSTONE
    if utc_now() - parse_timestamp(at) < parse_duration(config.retention.reclaim_grace):
        return "gone row is inside retention.reclaim_grace"
    return None


def recorded_resource(row, resource, databases, daemon, config=None):
    if resource.kind in {"namespace", "network"}:
        return resource.name == row.namespace
    if resource.kind == "database":
        return resource.name in databases and on_store(row, resource, config)
    if resource.kind == "collection":
        return (
            resource.stamp.daemon == daemon
            and (resource.stamp.value or {}).get("deployment") == row.uid
            and on_store(row, resource, config)
        )
    if resource.kind == "fork":
        return row.fork_created and resource.name == row.checkout_path
    if resource.kind == "volume":
        return (
            resource.stamp.daemon == daemon
            and (resource.stamp.value or {}).get("kind") == "deployment"
            and (resource.stamp.value or {}).get("deployment") == row.uid
        )
    return False


def reclaim_resource(config, ledger, provisioner, row, resource):
    """Shared checked effects for GC tombstones and explicit gone-row destroy."""
    # Each effect reaches the store the row records, where its resource was found.
    config = infra.for_row(config, row)
    if resource.kind == "namespace":
        ownership.delete_namespace(config, row, ledger=ledger)
    elif resource.kind == "network":
        runtimes.for_deployment(row).delete_anchor(config, row, ledger=ledger)
    elif resource.kind == "database":
        drop_clone_databases([resource.name], config=config, deployment=row, ledger=ledger)
    elif resource.kind == "collection":
        with qdrant_shared_client(config) as client:
            delete_qdrant_collection(
                client, resource.name, config=config, deployment=row, ledger=ledger
            )
    elif resource.kind == "fork":
        provisioner._destroy_gone_fork(row)
    elif resource.kind == "volume":
        stamp_value = resource.stamp.value or {}
        cost = resource.cost or {}
        vol_name = stamp_value.get("volume") or cost.get("volume")
        vol_meta = (row.volumes or {}).get(vol_name, {}) if vol_name else {}
        driver = vol_meta.get("driver") or stamp_value.get("driver") or cost.get("driver") or "copy"
        cow_root = Path(
            vol_meta.get("cow_root")
            or stamp_value.get("cow_root")
            or cost.get("cow_root")
            or config.cow_root
        )
        drop_volume(
            config,
            Path(resource.name),
            driver=driver,
            cow_root=cow_root,
            deployment=row,
            volume=vol_name,
            zfs_dataset=vol_meta.get("zfs_dataset") or cost.get("zfs_dataset"),
            ledger=ledger,
        )
        if row.uid and vol_name:
            ledger.delete_deployment_volume(row.uid, vol_name)


def collect(config, ledger, provisioner, resources, result, *, dry_run):
    daemon = ownership.lock_identity(config, ledger.database)
    recorded = recorded_databases(ledger)
    plan = []
    refusals = {}
    claimed = set()

    def failed(instance, resource, error):
        refusals[resource.key] = str(error)
        message = f"{resource.kind} {resource.name}: {error}"
        result["errors"].append(f"reclaim {instance} {message}")
        if not dry_run:
            ledger.note_cleanup_failure(ledger.get_deployment(instance), error)
            ledger.append_event_if_changed(
                "gc.failed", instance, message, scope=f"{resource.kind} {resource.name}"
            )

    # Stop in the owned checkout before removing resources the app names itself.
    resources = sorted(resources, key=lambda resource: resource.kind != "fork")
    for item in ledger.list_deployments():
        row = ledger.get_deployment(item["instance"])
        if row.state != "gone" or ineligible_reason(config, ledger, row):
            continue
        for resource in resources:
            belongs = recorded_resource(row, resource, recorded[row.instance], daemon, config)
            if not belongs or stamp_reason(
                resource.stamp,
                daemon,
                row.uid,
                instance=row.instance if resource.kind == "fork" else None,
            ):
                continue
            if resource.kind == "fork":
                try:
                    require_managed(row)
                    ownership.preflight(config, row, "reclaim", ledger=ledger, audit=not dry_run)
                except SOURCE_ERRORS as error:
                    failed(row.instance, resource, error)
                    continue
            evidence = (
                f"stamp daemon={daemon}, uid={row.uid}; ledger {row.instance} "
                f"uid={row.uid} teardown receipt, gone at {gone_at(ledger, row)}"
            )
            plan.append((row.instance, row.uid, resource, evidence))
    for instance, uid, resource, evidence in plan:
        key = resource.key
        try:
            with nullcontext() if dry_run else lifecycle.deployment_lock(config, instance):
                # Re-read under the lifecycle lock, separately for every effect.
                row = ledger.get_deployment(instance)
                reason = ineligible_reason(config, ledger, row)
                if reason or row.uid != uid:
                    refusals[key] = reason or "row incarnation changed before reclaim"
                    continue
                current_databases = recorded_databases(ledger).get(instance, set())
                if not recorded_resource(row, resource, current_databases, daemon, config):
                    refusals[key] = "recorded resource changed before reclaim"
                    continue
                if dry_run:
                    pass
                else:
                    reclaim_resource(config, ledger, provisioner, row, resource)
                    if resource.kind == "fork":
                        ledger.complete_cleanup(row)
                result["reclaim"].append(
                    dict(
                        instance=instance,
                        resource=f"{resource.kind} {resource.name}",
                        evidence=evidence,
                    )
                )
                claimed.add(key)
                if not dry_run:
                    ledger.append_event(
                        "gc.reclaimed", instance, f"{resource.kind} {resource.name}: {evidence}"
                    )
        except SOURCE_ERRORS as error:
            failed(instance, resource, error)
    return claimed, refusals
