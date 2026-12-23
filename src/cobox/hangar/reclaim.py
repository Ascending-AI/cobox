"""Take over proven-dead daemon stacks before normal, stamp-checked teardown."""

from __future__ import annotations

import fcntl
import json
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote

from cobox.core import daemon_leases, infra, ownership, port_reservations, runtimes, units
from cobox.core.ledger import INSTANCE_RE, LedgerError
from cobox.core.models import timestamp
from cobox.fixtures.api import (
    database_existence,
    qdrant_request,
    qdrant_shared_client,
    read_database_stamp,
    stamp_database,
)
from cobox.hangar import lifecycle, unclaimed
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.discovery import Discovery


def _report(ledger, result, kind, name, reason, daemon, checkout=None):
    if reason == "lease alive":
        return
    held_ports = (
        port_reservations.held_for(ledger.database, daemon, name) if kind == "deployment" else []
    )
    result.setdefault("unclaimed", []).append(
        dict(
            kind=kind,
            name=name,
            reason=reason,
            owner=daemon,
            cost=None,
            port_reservations=held_ports,
            next=unclaimed.foreign_next(
                ledger,
                daemon,
                reason,
                fixture=kind == "fixture",
                checkout=checkout,
                instance=name if kind == "deployment" else None,
            ),
        )
    )


def _expected(deployment, daemon):
    return {"daemon": daemon, "deployment": deployment.uid}


def _cas_check(stamp, deployment, daemon, resource, *, instance=False):
    # Takeover may replace only the predecessor stamp or resume its own stamp.
    owner = deployment.taken_from_daemon if stamp.daemon == deployment.taken_from_daemon else daemon
    expected = _expected(deployment, owner)
    if instance:
        expected["instance"] = deployment.instance
    # A missing resource during resumed teardown needs no re-stamp.
    ownership.check(
        stamp,
        expected,
        "take over",
        resource,
        instance=deployment.instance,
    )


def _namespace(config, deployment, daemon, before_swap):
    # A host stack has no anchor besides its fork, swapped by _fork.
    stack = runtimes.for_deployment(deployment)
    for anchor in stack.read_anchors(deployment.namespace):
        _cas_check(anchor.stamp, deployment, daemon, anchor.resource)
        if anchor.stamp.missing or anchor.stamp.daemon == daemon:
            continue
        before_swap()
        stack.take_over_anchor(deployment, anchor, daemon)


def _fork(deployment, daemon, before_swap, *, legacy_names=()):
    git_dir = ownership.fork_git_dir(deployment.checkout_path)
    lock_path = git_dir / "cobox-owner.lock"
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        stamp = ownership.read_fork_in_git_dir(git_dir, legacy_names=legacy_names)
        _cas_check(stamp, deployment, daemon, f"fork {deployment.checkout_path}", instance=True)
        marker_path = git_dir / ownership.FORK_MARKER_NAME
        if stamp.daemon == daemon:
            return
        updated_text = json.dumps(stamp.value | {"daemon": daemon}) + "\n"
        before_swap()
        had_marker = marker_path.exists()
        ownership._atomic_write_fsync(marker_path, updated_text)
        if not had_marker:
            for name in legacy_names:
                legacy_path = git_dir / name
                if legacy_path.exists():
                    legacy_stamp = ownership._read_fork_file(legacy_path)
                    if (
                        not legacy_stamp.error
                        and (legacy_stamp.value or {}).get("daemon") == deployment.taken_from_daemon
                        and (legacy_stamp.value or {}).get("deployment") == deployment.uid
                        and (legacy_stamp.value or {}).get("instance") == deployment.instance
                    ):
                        ownership._atomic_write_fsync(legacy_path, updated_text)


def _restamp(config, ledger, deployment):
    daemon = config.require_daemon_id()
    config = infra.for_row(config, deployment)

    def before_swap():
        _require_dead(
            config,
            ledger,
            deployment.taken_from_daemon,
            deployment.instance,
            deployment=deployment,
        )

    # Recheck even when an interrupted takeover has no remaining swaps.
    before_swap()
    _namespace(config, deployment, daemon, before_swap)
    _fork(deployment, daemon, before_swap, legacy_names=config.legacy_fork_stamp_names)
    for _vol_name, vol in sorted((deployment.volumes or {}).items()):
        ownership.replace_volume_stamp_for_takeover(
            Path(vol["path"]),
            deployment,
            daemon,
            before_swap,
            cow_root=Path(vol["cow_root"]),
        )
    expected = _expected(deployment, daemon)
    for name in sorted(database_existence(list(deployment.databases.values()), config=config)):
        _cas_check(
            read_database_stamp(name, config=config),
            deployment,
            daemon,
            f"database {name}",
        )
        before_swap()
        stamp_database(
            name,
            expected,
            config=config,
            previous=_expected(deployment, deployment.taken_from_daemon),
        )
    if deployment.qdrant:
        from cobox.hangar.qdrant_memory import collection_names

        with qdrant_shared_client(config) as client:
            declared = set(collection_names(client, deployment.qdrant))
            names = qdrant_request(client, "GET", "/collections")["collections"]
            for item in names:
                name = item["name"]
                info = qdrant_request(client, "GET", f"/collections/{quote(name, safe='')}")
                metadata = info.get("metadata", info.get("config", {}).get("metadata")) or {}
                stamp = ownership.decode(metadata, envelope=True)
                if name not in declared and (stamp.value or {}).get("deployment") != deployment.uid:
                    continue
                _cas_check(stamp, deployment, daemon, f"collection {name}")
                if stamp.daemon != daemon:
                    # Read immediately before the effect; preserve unrelated metadata.
                    before_swap()
                    updated_metadata = {**metadata, "cobox": expected}
                    qdrant_request(
                        client,
                        "PATCH",
                        f"/collections/{quote(name, safe='')}",
                        json={"metadata": updated_metadata},
                    )


class TakeoverWaiting(RuntimeError):
    pass


class TakeoverAbandoned(RuntimeError):
    pass


def _abandon(ledger, instance, reason):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET takeover_abandoned=? "
            "WHERE instance=? AND taken_from_daemon IS NOT NULL",
            (reason, instance),
        )


def _must_abandon(reason):
    return (
        reason
        in {
            "lease alive",
            "lease expired but its process still runs",
            "recent refused renewal",
            "refused renewal process still runs",
        }
        or reason.startswith("recent refused renewal;")
        or reason.startswith("refused renewal process still runs:")
        or reason.startswith("workers of daemon ")
        or "protect" in reason
        or "pinned" in reason
        or "data is kept" in reason
    )


def _resume_reason(reason):
    if _must_abandon(reason):
        raise TakeoverAbandoned(f"takeover abandoned: {reason}")
    raise TakeoverWaiting(reason)


def _continuation_proof(ledger, deployment):
    return daemon_leases.takeover_proof(
        ledger,
        deployment.taken_from_daemon,
        deployment.uid,
        supervisor_units=(deployment.unit_name,) if deployment.unit_name else (),
    )


def _require_dead(
    config, ledger, daemon, instance, *, state=None, supervisor_units=(), deployment=None
):
    if deployment is not None:
        evidence, reason = _continuation_proof(ledger, deployment)
    else:
        evidence, reason = daemon_leases.proof(
            ledger,
            daemon,
            config.retention.reclaim_grace,
            state=state,
            supervisor_units=supervisor_units,
        )
        reason = reason or daemon_leases.protection(ledger, daemon, instance)
    reason = reason or _held(config, ledger, instance)
    if reason:
        if not _must_abandon(reason):
            raise TakeoverWaiting(reason)
        reason = f"takeover abandoned: {reason}"
        _abandon(ledger, instance, reason)
        raise TakeoverAbandoned(reason)
    return evidence


def _record(config, ledger, stack, description, app, marker, daemon, supervisors):
    runtime = stack.get("runtime", "kubernetes")
    instance = stack["instance"]
    uid = marker.value["deployment"]
    # The taken-over stack's databases and collections are on its app's stores, as this daemon's
    # config binds them; a dead daemon bound elsewhere left stamped resources this one won't touch.
    stores = infra.store_names(infra.app_entry(config, app)) if config.apps else None
    unit = units.supervisor_for_process(daemon, uid, instance, stack.get("pid"))
    state = daemon_leases.snapshot(ledger, daemon)
    _require_dead(
        config, ledger, daemon, instance, state=state, supervisor_units=lambda: supervisors(daemon)
    )
    with daemon_leases.lease_lock(config, daemon), ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        # Only ledger reads belong under the write lock. Evidence was gathered
        # against this snapshot; a racing accepted or refused renewal invalidates it.
        current = connection.execute(
            "SELECT * FROM daemon_lease WHERE daemon_id=?", (daemon,)
        ).fetchone()
        if (dict(current) if current else None) != state["lease"]:
            raise TakeoverWaiting("daemon lease renewed or refused since death proof; run cobox gc")
        daemon_leases.mark_taken_over(connection, daemon)
        from cobox.core.port_reservations import move

        move(connection, daemon, config.require_daemon_id(), uid, instance, description.ports)
        existing = connection.execute(
            "SELECT * FROM deployment WHERE instance=?", (instance,)
        ).fetchone()
        if existing and existing["state"] != "gone":
            if existing["uid"] != uid or existing["taken_from_daemon"] != daemon:
                raise RuntimeError("recorded deployment has a different owner or incarnation")
            connection.execute(
                "UPDATE deployment SET takeover_abandoned=NULL WHERE instance=?", (instance,)
            )
            return ledger._deployment(existing)
        if existing:
            connection.execute(
                "DELETE FROM deployment_pause WHERE deployment_instance=?", (instance,)
            )
            connection.execute(
                "DELETE FROM fixture_build_deployment WHERE deployment_instance=?", (instance,)
            )
            connection.execute("DELETE FROM event_dedup WHERE subject=?", (instance,))
        connection.execute(
            "INSERT INTO deployment(instance,namespace,release,checkout_path,kind,state,owner,"
            "protected,app_host,base_url,keep_data,created_at,uid,taken_from_daemon,"
            "taken_from_incarnation,unit_name,"
            "fork_created,fork_tool,app_contract,tilt_pid,runtime) "
            "VALUES (?,?,?,?,'cobox','stopping',?,0,?,?,0,?,?,?,?,?,?,?,1,?,?) "
            "ON CONFLICT(instance) DO UPDATE SET "
            "namespace=excluded.namespace,release=excluded.release,checkout_path=excluded.checkout_path,"
            "kind='cobox',state='stopping',owner=excluded.owner,protected=0,app_host=excluded.app_host,"
            "base_url=excluded.base_url,keep_data=0,created_at=excluded.created_at,uid=excluded.uid,"
            "taken_from_daemon=excluded.taken_from_daemon,"
            "taken_from_incarnation=excluded.taken_from_incarnation,unit_name=excluded.unit_name,"
            "fork_created=excluded.fork_created,fork_tool=excluded.fork_tool,app_contract=1,"
            "tilt_pid=excluded.tilt_pid,runtime=excluded.runtime,"
            "takeover_abandoned=NULL,revision=NULL,checkout_revision=NULL,"
            "branch=NULL,build_identity=NULL,configuration_fingerprint=NULL,fixture_id=NULL,"
            "fixture_state_path=NULL,target_migrations_tree=NULL,target_identity=NULL,"
            "retained_fixture_id=NULL,expires_at=NULL,pinned=0,pin_changed_at=NULL,pin_changed_by=NULL,"
            "deploy_unit_name=NULL,ready_at=NULL,last_seen_at=NULL,last_used_at=NULL,notes=NULL,"
            "head_commit=NULL,pushed=NULL,pr_number=NULL,provision_databases='[]',"
            "adapter_unknown=0,adapter_unknown_sources='{}',readiness_state=NULL",
            (
                instance,
                description.namespace,
                description.release,
                str(stack["checkout"]),
                daemon,
                description.app_host,
                description.base_url,
                timestamp(),
                uid,
                daemon,
                state["lease"]["incarnation"],
                unit,
                int(marker.value.get("created") is True),
                config.fork_tool,
                stack.get("pid"),
                runtime,
            ),
        )
        ledger._record_app_description(connection, instance, description, app=app)
        if stores:
            connection.execute(
                "UPDATE deployment SET postgres_store=?, qdrant_store=? WHERE instance=?",
                (stores["postgres_store"], stores["qdrant_store"], instance),
            )
    return ledger.get_deployment(instance)


def _held(config, ledger, instance):
    if instance in ledger.protected_instances(config.protected):
        return "deployment is protected"
    try:
        row = ledger.get_deployment(instance)
    except LedgerError:
        return None
    if row.pinned:
        return "deployment is pinned"
    if row.keep_data:
        return "deployment data is kept"
    return None


def _takeover(
    config, ledger, discovery, provisioner, stack, result, dry_run, identity, supervisors, proof
):
    instance, checkout = stack["instance"], stack["checkout"]
    if not INSTANCE_RE.fullmatch(instance):
        raise ValueError(f"invalid discovered instance {instance!r}")
    own = config.require_daemon_id()
    marker = ownership.read_fork(checkout, legacy_names=config.legacy_fork_stamp_names)
    try:
        existing = ledger.get_deployment(instance)
    except LedgerError:
        existing = None
    predecessor = existing.taken_from_daemon if existing and existing.state != "gone" else None
    if predecessor:
        identity.update(owner=predecessor, uid=existing.uid)
        evidence, reason = _continuation_proof(ledger, existing)
        if reason:
            _resume_reason(reason)
    try:
        adapter = in_checkout(checkout, config)
        description = adapter.describe(instance)
    except Exception as error:
        owner = (existing.taken_from_daemon if existing else None) or marker.daemon
        if owner and owner != own:
            _, reason = _continuation_proof(ledger, existing) if predecessor else proof(owner)
            if reason == "lease alive":
                return
            _report(
                ledger, result, "deployment", instance, f"describe failed: {error}", owner, checkout
            )
        return
    namespace = runtimes.for_adapter(adapter).read_stamp(
        checkout,
        description.namespace,
        legacy_fork_stamp_names=config.legacy_fork_stamp_names,
    )
    daemon = predecessor or namespace.daemon
    if not daemon or daemon == own:
        return
    identity.update(
        owner=daemon, uid=existing.uid if predecessor else (namespace.value or {}).get("deployment")
    )
    uid = identity["uid"]
    if not predecessor:
        evidence, reason = proof(daemon)
    if predecessor and reason:
        _resume_reason(reason)
    if not predecessor:
        reason = reason or daemon_leases.protection(ledger, daemon, instance)
    reason = reason or _held(config, ledger, instance)
    if reason:
        _report(ledger, result, "deployment", instance, reason, daemon, checkout)
        return
    uid = existing.uid if predecessor else (namespace.value or {}).get("deployment")
    candidate = marker.value or {}
    if (
        marker.error
        or candidate.get("daemon") not in ({daemon, own} if predecessor else {daemon})
        or not uid
        or candidate.get("deployment") != uid
        or candidate.get("instance") != instance
    ):
        _report(
            ledger,
            result,
            "deployment",
            instance,
            "fork marker missing or mismatched",
            daemon,
            checkout,
        )
        return
    if namespace.error or (
        existing
        and existing.state != "gone"
        and Discovery.description_conflicts(existing, description)
    ):
        _report(
            ledger,
            result,
            "deployment",
            instance,
            "namespace differs or its stamp is unreadable",
            daemon,
            checkout,
        )
        return
    _cas_check(
        namespace,
        SimpleNamespace(uid=uid, instance=instance, taken_from_daemon=daemon),
        own if predecessor else daemon,
        f"namespace {description.namespace}",
    )
    if dry_run:
        result.setdefault("reclaim", []).append(
            dict(instance=instance, resource="deployment", evidence=evidence)
        )
        return
    with lifecycle.deployment_lock(config, instance):
        if predecessor:
            evidence, reason = _continuation_proof(ledger, existing)
        else:
            evidence, reason = daemon_leases.proof(
                ledger,
                daemon,
                config.retention.reclaim_grace,
                supervisor_units=lambda daemon=daemon: supervisors(daemon),
            )
            reason = reason or daemon_leases.protection(ledger, daemon, instance)
        reason = reason or _held(config, ledger, instance)
        if reason:
            if predecessor:
                _resume_reason(reason)
            _report(ledger, result, "deployment", instance, reason, daemon, checkout)
            return
        # Repeat describe and all anchors inside the lock before persisting authority.
        namespace_name = description.namespace
        adapter = in_checkout(checkout, config)
        description = adapter.describe(instance)
        if description.namespace != namespace_name:
            raise RuntimeError("describe changed namespace")
        if (
            existing
            and existing.state != "gone"
            and Discovery.description_conflicts(existing, description)
        ):
            raise RuntimeError("describe conflicts with recorded resources")
        marker = ownership.read_fork(checkout, legacy_names=config.legacy_fork_stamp_names)
        temporary = SimpleNamespace(uid=uid, instance=instance, taken_from_daemon=daemon)
        _cas_check(
            marker, temporary, own if predecessor else daemon, f"fork {checkout}", instance=True
        )
        for anchor in runtimes.for_adapter(adapter).read_anchors(description.namespace):
            _cas_check(anchor.stamp, temporary, own if predecessor else daemon, anchor.resource)
        if predecessor:
            deployment = ledger.get_deployment(instance)
            if deployment.uid != uid or deployment.taken_from_daemon != daemon:
                raise RuntimeError("recorded deployment has a different owner or incarnation")
        else:
            deployment = _record(
                config,
                ledger,
                {**stack, "runtime": runtimes.for_adapter(adapter).name},
                description,
                adapter.manifest.app,
                marker,
                daemon,
                supervisors,
            )
        _restamp(config, ledger, deployment)
        _require_dead(config, ledger, daemon, instance, deployment=deployment)
        _abandon(ledger, instance, None)
        ledger.append_event(
            "gc.taken_over", instance, f"taken from daemon {daemon}, incarnation {uid}; {evidence}"
        )
        result.setdefault("reclaim", []).append(
            dict(instance=instance, resource="deployment", evidence=evidence)
        )
        # The normal path re-enters this thread's lock and checks every effect.
        provisioner.destroy(
            instance, reason=f"deployment destroyed by GC: reclaimed from daemon {daemon}"
        )


def _supervisors(config, ledger, stacks, daemon):
    """Exclude only supervisors resolved from stacks carrying the owner's stamp."""
    supervisors = set()
    for stack in stacks:
        instance = stack["instance"]
        try:
            row = ledger.get_deployment(instance)
        except LedgerError:
            row = None
        if row and row.state != "gone" and row.taken_from_daemon == daemon:
            if row.unit_name:
                supervisors.add(row.unit_name)
            continue
        try:
            adapter = in_checkout(stack["checkout"], config)
            description = adapter.describe(instance)
        except Exception:  # noqa: BLE001 - unresolved supervisors remain in the worker scan
            continue
        stamp = runtimes.for_adapter(adapter).read_stamp(
            stack["checkout"],
            description.namespace,
            legacy_fork_stamp_names=config.legacy_fork_stamp_names,
        )
        uid = (stamp.value or {}).get("deployment")
        if stamp.daemon == daemon and uid and not stamp.error:
            supervisors.add(units.supervisor_for_process(daemon, uid, instance, stack.get("pid")))
    return supervisors


def check_takeover(config, ledger, discovery, deployment):
    """A human destroy cannot bypass the death proof of an unfinished takeover."""
    return _require_dead(
        config,
        ledger,
        deployment.taken_from_daemon,
        deployment.instance,
        deployment=deployment,
    )


def collect(
    config,
    ledger,
    discovery,
    provisioner,
    result,
    *,
    dry_run,
    resources=(),
    namespace_evidence_complete=False,
):
    result.setdefault("reclaim", [])
    result.setdefault("unclaimed", [])
    foreign_reasons = {}

    def failed(subject, error):
        result["errors"].append(f"{subject}: {error}")
        if not dry_run:
            try:
                ledger.append_event_if_changed("gc.failed", subject, str(error))
            except Exception as audit_error:  # noqa: BLE001 - diagnostics cannot abort GC
                result["errors"].append(f"reclaim audit {subject}: {audit_error}")

    if not dry_run:
        try:
            daemon_leases.require_accepted(config, ledger=ledger)
        except Exception as error:  # noqa: BLE001 - refuse effects and report the ledger error
            failed("reclaim lease authority", error)
            return foreign_reasons
    if not config.has_apps:
        stacks = {}
        discovery_failed = True
    else:
        try:
            stacks = {stack["instance"]: stack for stack in discovery.discover_deployments()}
        except Exception as error:  # noqa: BLE001 - discovery failure leaves recorded recovery
            failed("reclaim discovery", error)
            stacks = {}
            discovery_failed = True
        else:
            discovery_failed = False
    try:
        for row in ledger.list_deployments():
            if row["taken_from_daemon"] and row["state"] != "gone":
                stacks.setdefault(
                    row["instance"],
                    dict(
                        instance=row["instance"],
                        checkout=row["checkout_path"],
                        pid=row["supervisor_pid"],
                    ),
                )
    except Exception as error:  # noqa: BLE001 - ledger failure must not abort other stacks
        failed("reclaim ledger", error)

    def supervisors(daemon):
        return _supervisors(config, ledger, stacks.values(), daemon)

    proofs = {}

    def report_proof(daemon):
        if daemon not in proofs:
            proofs[daemon] = daemon_leases.proof(
                ledger,
                daemon,
                config.retention.reclaim_grace,
                supervisor_units=lambda daemon=daemon: supervisors(daemon),
            )
        return proofs[daemon]

    def report_failure(instance, reason, owner, checkout):
        try:
            _report(ledger, result, "deployment", instance, reason, owner, checkout)
        except Exception as error:  # noqa: BLE001 - report reads cannot abort other stacks
            failed(f"reclaim report {instance}", error)

    for instance, stack in stacks.items():
        first_report = len(result["unclaimed"])
        marker = ownership.Stamp()
        identity = {}
        try:
            marker = ownership.read_fork(
                stack["checkout"], legacy_names=config.legacy_fork_stamp_names
            )
            _takeover(
                config,
                ledger,
                discovery,
                provisioner,
                stack,
                result,
                dry_run,
                identity,
                supervisors,
                report_proof,
            )
        except TakeoverWaiting as error:
            report_failure(
                instance, str(error), identity.get("owner", marker.daemon), stack["checkout"]
            )
        except Exception as error:  # noqa: BLE001 - failures are per-stack
            if isinstance(error, TakeoverAbandoned) and not dry_run:
                try:
                    _abandon(ledger, instance, str(error))
                except Exception as abandon_error:  # noqa: BLE001 - report ledger failure
                    failed(f"reclaim abandonment {instance}", abandon_error)
            failed(instance, error)
            if not any(item["instance"] == instance for item in result["reclaim"]):
                report_failure(
                    instance, str(error), identity.get("owner", marker.daemon), stack["checkout"]
                )
        # Namespace and database inventory share this stack's classification.
        # Retain deployment diagnostics only when no resource inventory covers it.
        try:
            uid = (marker.value or {}).get("deployment")
            owner = marker.daemon
            try:
                row = ledger.get_deployment(instance)
                owner, uid = row.taken_from_daemon or owner, row.uid or uid
            except LedgerError:
                pass
            owner, uid = identity.get("owner", owner), identity.get("uid", uid)
            reports = result["unclaimed"][first_report:]
            if uid and owner:
                if any(item["instance"] == instance for item in result["reclaim"]):
                    foreign_reasons[(owner, uid)] = "taken over"
                elif reports:
                    foreign_reasons[(owner, uid)] = reports[-1]["reason"]
                covered = any(
                    r.kind in {"namespace", "network"}
                    and r.stamp.daemon == owner
                    and (r.stamp.value or {}).get("deployment") == uid
                    for r in resources
                )
                if covered:
                    del result["unclaimed"][first_report:]
        except Exception as error:  # noqa: BLE001 - supplemental diagnostics are isolated
            failed(f"reclaim report {instance}", error)
    # Inventory has no takeover effects. Share one reporting proof per foreign
    # daemon, excluding the same resolved stack supervisors as the takeover checks.
    own = config.require_daemon_id()
    for resource in resources:
        owner = resource.stamp.daemon
        uid = (resource.stamp.value or {}).get("deployment")
        if (
            resource.kind not in {"namespace", "network", "database"}
            or not owner
            or owner == own
            or (owner, uid) in foreign_reasons
            or (owner, None) in foreign_reasons
        ):
            continue
        try:
            unclaimed.foreign_reason(
                config,
                ledger,
                owner,
                foreign_reasons,
                proof=report_proof,
            )
        except Exception as error:  # noqa: BLE001 - proof failures are per-daemon
            foreign_reasons[(owner, None)] = f"death proof unavailable: {error}"
            failed(f"reclaim report {owner}", error)
    # Reservations can outlive all discoverable stacks. Death alone never
    # licenses a release while discovery is unavailable or a stack still exists.
    with ledger.database.transaction() as connection:
        reservations = [
            dict(row)
            for row in connection.execute(
                "SELECT * FROM port_reservation WHERE state='reserved' AND daemon_id!=?",
                (own,),
            )
        ]
    for reservation in reservations:
        daemon, instance = reservation["daemon_id"], reservation["instance"]
        try:
            evidence, reason = report_proof(daemon)
            if reason == "lease alive":
                continue
            reason = reason or daemon_leases.protection(ledger, daemon, instance)
            held = port_reservations.inspect(ledger.database, reservation["id"])
            report = dict(
                kind="port_reservation",
                name=reservation["id"],
                owner=daemon,
                reason=reason or evidence,
                cost=None,
                port_reservations=[held],
                next="cobox gc --dry-run",
            )
            result["unclaimed"].append(report)
            anchored = any(
                resource.stamp.error
                or (
                    resource.kind in {"namespace", "network"}
                    and resource.stamp.daemon == daemon
                    and (resource.stamp.value or {}).get("deployment")
                    == reservation["deployment_uid"]
                )
                for resource in resources
            )
            if (
                reason
                or discovery_failed
                or not namespace_evidence_complete
                or instance in stacks
                or anchored
            ):
                if not reason and not namespace_evidence_complete:
                    report["reason"] = "namespace evidence incomplete; reservation retained"
                elif anchored and not reason:
                    report["reason"] = "deployment namespace still exists; reservation retained"
                continue
            report["reason"] = "dead owner and no discovered stack; release reservation"
            if dry_run:
                continue
            with daemon_leases.lease_lock(config, daemon):
                state = daemon_leases.snapshot(ledger, daemon)
                evidence, reason = daemon_leases.proof(
                    ledger,
                    daemon,
                    config.retention.reclaim_grace,
                    state=state,
                    supervisor_units=lambda daemon=daemon: supervisors(daemon),
                )
                if reason:
                    raise TakeoverWaiting(reason)
                with ledger.database.transaction() as connection:
                    connection.execute("BEGIN IMMEDIATE")
                    current = connection.execute(
                        "SELECT * FROM daemon_lease WHERE daemon_id=?", (daemon,)
                    ).fetchone()
                    if (dict(current) if current else None) != state["lease"]:
                        raise TakeoverWaiting(
                            "daemon lease changed since death proof; next: cobox gc --dry-run"
                        )
                    reason = daemon_leases.protection(
                        ledger, daemon, instance, connection=connection
                    )
                    if reason:
                        raise TakeoverWaiting(reason)
                    # Re-read the owner at the release effect, inside the same
                    # transaction as the permanent returned-process fence.
                    current = connection.execute(
                        "SELECT * FROM port_reservation WHERE id=?", (reservation["id"],)
                    ).fetchone()
                    if (
                        not current
                        or current["state"] != "reserved"
                        or current["daemon_id"] != daemon
                        or current["deployment_uid"] != reservation["deployment_uid"]
                    ):
                        continue
                    daemon_leases.mark_taken_over(connection, daemon)
                    connection.execute(
                        "DELETE FROM reserved_port WHERE reservation_id=?", (reservation["id"],)
                    )
                    connection.execute(
                        "UPDATE port_reservation SET state='released' WHERE id=?",
                        (reservation["id"],),
                    )
                ledger.append_event("gc.ports_released", instance, reservation["id"])
                report["reason"] = "released reservation of dead owner with no discovered stack"
        except Exception as error:  # noqa: BLE001 - failures are per reservation
            failed(f"reservation {reservation['id']}", error)

    if not dry_run:
        try:
            daemon_leases.prune(ledger)
        except Exception as error:  # noqa: BLE001 - retention must not abort GC
            failed("reclaim lease pruning", error)
    return foreign_reasons
