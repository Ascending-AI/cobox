"""Read-only resource inventory and explanations for resources GC cannot claim."""

from __future__ import annotations

import json
import shlex
import subprocess
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote

import httpx

from cobox.core import daemon_leases, infra, ownership, runtimes, shell, units
from cobox.core.config import DEFAULT_STORE
from cobox.core.infra import postgres_psql
from cobox.core.ledger import fork_intent_in_flight
from cobox.fixtures.api import (
    FixtureRegistry,
    postgres_sql,
    qdrant_aliases,
    qdrant_fixture_collection,
    qdrant_request,
    qdrant_shared_client,
    read_qdrant_manifest,
    scan_cow_root_volumes,
)
from cobox.hangar import fork_tools
from cobox.hangar.app import AppContractError, read_manifest
from cobox.hangar.app.runtime import legacy_reason

SOURCE_ERRORS = (
    OSError,
    RuntimeError,
    ValueError,
    KeyError,
    TypeError,
    subprocess.SubprocessError,
    httpx.HTTPError,
)


@dataclass(frozen=True)
class Resource:
    kind: str
    name: str
    stamp: ownership.Stamp
    cost: dict | None = None
    # The named store a database or collection was found on; None is `default`.
    store: str | None = None

    @property
    def key(self):
        if self.store in (None, DEFAULT_STORE):
            return (self.kind, self.name)
        return (self.kind, self.name, self.store)


STORE_KIND = {"database": "postgres", "collection": "qdrant"}


def on_store(row, resource, config=None) -> bool:
    """Whether a row records the store its database or collection was found on. Resources carry
    the store's real name; a row's NULL column is the kind's current default store."""
    kind = STORE_KIND.get(resource.kind)
    if kind is None:
        return True
    if config is None or not config.apps:
        return infra.recorded_store(row, kind) == (resource.store or DEFAULT_STORE)
    return infra.canonical_store(config, row, kind) == (resource.store or DEFAULT_STORE)


def _source(config, kind, name):
    label = "PostgreSQL" if kind == "postgres" else "Qdrant"
    return label if not config.apps else f"{label} store {name}"


def databases(config, store=None):
    """One cheap PostgreSQL snapshot, including comments and current connections."""
    output = postgres_sql(
        "SELECT COALESCE(json_agg(resource),'[]'::json) FROM ("
        "SELECT d.datname AS name, pg_database_size(d.oid) AS size_bytes, "
        "(SELECT count(*) FROM pg_stat_activity a WHERE a.datid=d.oid) AS connections, "
        "shobj_description(d.oid,'pg_database') AS stamp FROM pg_database d "
        "WHERE d.datname NOT IN ('postgres','template0','template1') ORDER BY d.datname"
        ") resource;",
        config=config,
        timeout=15,
    )
    return [
        Resource(
            "database",
            item["name"],
            ownership.decode(item["stamp"], envelope=True),
            {"size_bytes": item["size_bytes"], "connections": item["connections"]},
            store,
        )
        for item in json.loads(output)
    ]


def collections(config, errors, *, deployment=None, recorded_collections=(), store=None):
    """Read only collection stamps. Unstamped collections are outside this inventory."""
    found = []
    with qdrant_shared_client(config) as client:
        relevant = None
        if deployment is not None:
            relevant = set(recorded_collections)
            if deployment.qdrant:
                relevant.update(
                    name
                    for alias, name in qdrant_aliases(client).items()
                    if alias.startswith(deployment.qdrant["alias_prefix"])
                )
        listing = qdrant_request(client, "GET", "/collections", timeout=15)
        for item in listing["collections"]:
            name = item["name"]
            try:
                response = client.get(f"/collections/{quote(name, safe='')}", timeout=15)
                if response.status_code == 404:
                    continue
                response.raise_for_status()
                info = response.json()["result"]
                stamp = ownership.decode(
                    info.get("metadata", info.get("config", {}).get("metadata")), envelope=True
                )
                if stamp.daemon:
                    found.append(Resource("collection", name, stamp, store=store))
            except SOURCE_ERRORS as error:
                if relevant is None or name in relevant:
                    errors.append(f"unclaimed collection {name}: {error}")
    return found


def _uses_container_runtime(config, ledger) -> bool:
    if any(row.get("runtime") == "container" for row in ledger.list_deployments()):
        return True
    for app in config.app_entries:
        if app.repository is None:
            continue
        try:
            if read_manifest(app.repository).runtime == "container":
                return True
        except AppContractError:
            continue
    return False


def docker_networks(errors) -> list[Resource]:
    """List cobox-labeled Docker anchor networks for GC and unclaimed reporting."""
    found: list[Resource] = []
    result = shell.run(
        [
            "docker",
            "network",
            "ls",
            "--filter",
            f"label={ownership.MANAGED_BY_LABEL}={ownership.MANAGED_BY_VALUE}",
            "--format",
            "{{.Name}}",
        ],
        timeout=15,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "docker network ls failed")
    names = {line.strip() for line in result.stdout.splitlines() if line.strip()}
    for name in sorted(names):
        stamp = ownership.read_docker_network(name)
        if not stamp.missing:
            found.append(Resource("network", name, stamp, {"present": True}))
            if stamp.error:
                errors.append(f"unclaimed network {name}: {stamp.error}")
    return found


def inventory(config, ledger, namespace_names, errors):
    resources = []
    if namespace_names is not None:
        for name in sorted(namespace_names):
            stamp = ownership.read_namespace(name)
            if not stamp.missing:
                resources.append(Resource("namespace", name, stamp, {"present": True}))
                if stamp.error:
                    errors.append(f"unclaimed namespace {name}: {stamp.error}")
    if config.has_apps and _uses_container_runtime(config, ledger):
        try:
            resources.extend(docker_networks(errors))
        except SOURCE_ERRORS as error:
            errors.append(f"unclaimed Docker networks: {error}")
    # Each named store is read on its own; a row's leftovers match only on its recorded store.
    reads = (
        [("PostgreSQL", lambda: databases(config)), ("Qdrant", lambda: collections(config, errors))]
        if not config.apps and config.has_apps
        else []
    )
    reads += [
        (
            _source(config, "postgres", name),
            lambda name=name: databases(infra.for_store(config, "postgres", name), store=name),
        )
        for name in (config.stores_of("postgres") if config.apps else ())
    ] + [
        (
            _source(config, "qdrant", name),
            lambda name=name: collections(
                infra.for_store(config, "qdrant", name), errors, store=name
            ),
        )
        for name in (config.stores_of("qdrant") if config.apps else ())
    ]
    for source, read in reads:
        try:
            resources.extend(read())
        except SOURCE_ERRORS as error:
            errors.append(f"unclaimed {source}: {error}")
    for item in ledger.list_deployments():
        if (
            item["state"] == "gone"
            and item["fork_created"]
            and Path(item["checkout_path"]).exists()
        ):
            stamp = ownership.read_fork(
                item["checkout_path"], legacy_names=config.legacy_fork_stamp_names
            )
            resources.append(Resource("fork", item["checkout_path"], stamp))
            if stamp.error:
                errors.append(f"unclaimed fork {item['checkout_path']}: {stamp.error}")
    try:
        cow_roots = [config.cow_root, *ledger.recorded_cow_roots()]
        for item in scan_cow_root_volumes(cow_roots):
            stamp = item["stamp"]
            resources.append(
                Resource(
                    "volume",
                    item["path"],
                    stamp,
                    {
                        "cow_root": item["cow_root"],
                        "volume_kind": item["volume_kind"],
                        "volume": item["volume_name"],
                        "driver": (stamp.value or {}).get("driver"),
                    },
                )
            )
    except SOURCE_ERRORS as error:
        errors.append(f"unclaimed volumes: {error}")
    return resources


def deployment_inventory(config, ledger, row, errors, *, keep_data):
    """Find this row's resources and report only relevant source failures."""
    resources = []
    anchors = runtimes.for_deployment(row).read_anchors(row.namespace) if row.namespace else []
    for anchor in anchors:
        if not anchor.stamp.missing:
            resources.append(Resource(anchor.kind, anchor.name, anchor.stamp))
            if anchor.stamp.error:
                errors.append(f"unclaimed {anchor.resource}: {anchor.stamp.error}")
    if not keep_data:
        recorded = recorded_databases(ledger)[row.instance]
        postgres = infra.canonical_store(config, row, "postgres")
        if recorded and postgres:
            try:
                found = (
                    databases(infra.for_row(config, row), store=postgres)
                    if config.apps
                    else databases(config)
                )
                resources.extend(item for item in found if item.name in recorded)
            except SOURCE_ERRORS as error:
                errors.append(f"unclaimed PostgreSQL: {error}")
        try:
            names = set()
            if row.qdrant and row.fixture_id:
                fixture = FixtureRegistry(ledger.database, config=config).get(row.fixture_id)
                artifacts = Path(fixture.artifacts_dir)
                if (artifacts / "qdrant.json").is_file():
                    manifest = read_qdrant_manifest(artifacts, fixture.id)
                    names = {
                        qdrant_fixture_collection(
                            row.qdrant["alias_prefix"] + entry["alias_suffix"], fixture.id
                        )
                        for entry in manifest["collections"]
                    }
            qdrant = infra.canonical_store(config, row, "qdrant")
            if qdrant and config.apps:
                resources.extend(
                    collections(
                        infra.for_row(config, row),
                        errors,
                        deployment=row,
                        recorded_collections=names,
                        store=qdrant,
                    )
                )
            elif qdrant:
                resources.extend(
                    collections(config, errors, deployment=row, recorded_collections=names)
                )
        except SOURCE_ERRORS as error:
            if row.qdrant:
                errors.append(f"unclaimed Qdrant: {error}")
    if row.fork_created and Path(row.checkout_path).exists():
        stamp = ownership.read_fork(row.checkout_path, legacy_names=config.legacy_fork_stamp_names)
        resources.append(Resource("fork", row.checkout_path, stamp))
        if stamp.error:
            errors.append(f"unclaimed fork {row.checkout_path}: {stamp.error}")
    if not keep_data and row.uid:
        for vol_name, vol in sorted(ledger.list_deployment_volumes(row.uid).items()):
            wrapper = Path(vol["path"])
            if wrapper.exists() or wrapper.is_symlink():
                stamp = ownership.read_volume_stamp(wrapper, cow_root=Path(vol["cow_root"]))
                resources.append(
                    Resource(
                        "volume",
                        vol["path"],
                        stamp,
                        {
                            "cow_root": vol["cow_root"],
                            "volume_kind": "deployment",
                            "volume": vol_name,
                            "driver": vol["driver"],
                            "zfs_dataset": vol.get("zfs_dataset"),
                        },
                    )
                )
                if stamp.error:
                    errors.append(f"unclaimed volume {vol['path']}: {stamp.error}")
    return resources


def recorded_databases(ledger):
    with ledger.database.transaction() as connection:
        rows = connection.execute(
            "SELECT instance, databases, provision_databases FROM deployment"
        ).fetchall()
    return {
        row["instance"]: set(json.loads(row["databases"]).values())
        | set(json.loads(row["provision_databases"]))
        for row in rows
    }


def stamp_reason(stamp, daemon, uid, *, instance=None):
    if stamp.error:
        return f"stamp unreadable: {stamp.error}"
    if not stamp.daemon:
        if stamp.service is not None:
            return (
                "carries a service mark"
                if stamp.service.error
                else f"carries service {stamp.service.name}'s mark"
            )
        return "carries no cobox stamp"
    if stamp.daemon != daemon:
        return f"stamped by daemon {stamp.daemon}, not this daemon"
    if (stamp.value or {}).get("deployment") != uid or not uid:
        return "stamp does not match the gone row's incarnation uid"
    if instance is not None and (stamp.value or {}).get("instance") != instance:
        return "fork marker does not match the recorded instance"
    return None


def entry(resource, reason, next_step, *, owner=None):
    return dict(
        kind=resource.kind,
        name=resource.name,
        reason=reason,
        owner=owner or resource.stamp.daemon or "unknown",
        cost=resource.cost,
        next=next_step,
    )


def foreign_reason(config, ledger, daemon, reasons, *, proof=None):
    """Cache reporting evidence per daemon; takeover effects still gather fresh proof."""
    key = (daemon, None)
    if key not in reasons:
        _, reason = (
            proof(daemon)
            if proof is not None
            else daemon_leases.proof(ledger, daemon, config.retention.reclaim_grace)
        )
        reasons[key] = reason or "owner is proven dead; no validated stack to take over"
    return reasons[key]


def foreign_resource(config, ledger, resource, reasons):
    daemon = resource.stamp.daemon
    stamp = resource.stamp.value or {}
    reason = reasons.get((daemon, stamp.get("deployment")))
    if reason == "taken over":
        return None
    if reason is None:
        reason = foreign_reason(config, ledger, daemon, reasons)
    if reason == "lease alive":
        return None
    if stamp.get("fixture"):
        reason += "; only its fixture owner may drop templates"
    return entry(
        resource,
        reason,
        foreign_next(
            ledger,
            daemon,
            reason,
            fixture=bool(stamp.get("fixture")),
            uid=stamp.get("deployment"),
        ),
    )


def foreign_next(ledger, daemon, reason, *, fixture=False, checkout=None, instance=None, uid=None):
    leave = f"Leave it to daemon {daemon}"
    if daemon == "box" or fixture:
        return leave
    cause = reason.removeprefix("takeover abandoned: ")
    if cause.startswith(
        ("recent refused renewal; process still runs: ", "refused renewal process still runs: ")
    ):
        pid = cause.rpartition(": ")[2]
        return f"stop daemon {daemon}'s process {pid}, then run cobox gc"
    if instance is None and uid:
        with ledger.database.transaction() as connection:
            row = connection.execute(
                "SELECT instance FROM deployment WHERE uid=? AND taken_from_daemon=?",
                (uid, daemon),
            ).fetchone()
        instance = row["instance"] if row else None
    if "does not establish protection" in cause:
        return f"Ask daemon {daemon}'s owner to renew with protection and pin information"
    if "protect" in cause:
        return (
            f"Have its owner capture the corpus in a fixture, then remove {instance or 'INSTANCE'} "
            "from cobox's protected config and run cobox gc"
        )
    if "pinned" in cause:
        where = f"On daemon {daemon}, " if "daemon lease" in cause else ""
        return f"{where}cobox unpin {instance or 'INSTANCE'}, then run cobox gc"
    if "data is kept" in cause:
        return (
            f"Have its owner capture the kept data in a fixture, then clear keep_data in "
            f"cobox's deployment record for {instance or 'INSTANCE'} and run cobox gc"
        )
    if cause.startswith(f"workers of daemon {daemon} still run:"):
        active = cause.partition("still run: ")[2]
        return f"Wait for active units {active} to finish, then run cobox gc"
    if cause == "recorded takeover has no lease incarnation evidence":
        return (
            f"Inspect cobox show {instance or 'INSTANCE'} --json and the recorded takeover's "
            "lease incarnation before running cobox gc"
        )
    if reason.startswith("takeover abandoned:"):
        return f"run cobox gc --dry-run to check takeover evidence for {instance or 'INSTANCE'}"
    if reason in {"inside the grace period", "recent refused renewal"} or "still run" in reason:
        return leave
    return (
        f"{leave}; if daemon {daemon} no longer exists, tear it down by hand "
        f"from {checkout or 'its checkout'}"
    )


def manual_next(config, resource, row=None, *, ledger=None):
    if row and ledger:
        from cobox.hangar.tombstones import NO_TOMBSTONE, ineligible_reason

        reason = ineligible_reason(config, ledger, row)
        if reason == "gone row is protected":
            return (
                f"Keep this protected corpus until its owner captures it in a fixture; "
                f"then remove {row.instance} from cobox's protected config and run "
                f"cobox destroy {row.instance}"
            )
        if reason == "gone row is pinned":
            return f"cobox unpin {row.instance}, then cobox destroy {row.instance}"
        if reason == NO_TOMBSTONE:
            return f"cobox destroy {row.instance}"
    if (
        row is None
        and resource.kind == "database"
        and not resource.stamp.daemon
        and not resource.stamp.error
    ):
        quoted = '"' + resource.name.replace('"', '""') + '"'
        config = infra.for_store(config, "postgres", resource.store or DEFAULT_STORE)
        argv, env_hints = postgres_psql(
            config,
            database="postgres",
            redact=True,
            extra=("-v", "ON_ERROR_STOP=1", "-c", f"DROP DATABASE {quoted};"),
        )
        prefix = " ".join(f"{key}={value}" for key, value in env_hints.items())
        command = f"{prefix} {shlex.join(argv)}" if prefix else shlex.join(argv)
        return f"Confirm with its owner that it is unused, then run {command}"
    if resource.kind == "fork" and row:
        command = fork_tools.manual_remove_command(
            config, row.fork_tool or config.fork_tool, row.app, row.instance, resource.name
        )
        return f"Check that fork {resource.name} is clean, then run {command}"
    if resource.kind == "volume":
        return (
            f"Inspect {resource.name} and verify with its owner before removing manually; "
            "cobox never deletes unstamped or unreadable volume directories"
        )
    if row:
        return (
            f"Inspect its stamp and tear it down from {row.checkout_path} "
            f"with the app's own command, then cobox forget {row.instance}"
        )
    return "Inspect the stamp and ask its owner to tear it down with its own tools"


def interrupted_forks(config, ledger, rows):
    """Report ended fork calls with the same recovery rule used by forget."""
    found = []
    for intent in ledger.interrupted_fork_intents():
        # Reports use fresh process evidence too, and never recommend deleting
        # a fork already covered by a live row's ownership checks.
        intent = ledger.get_fork_intent(intent["id"])
        if intent is None or fork_intent_in_flight(intent):
            continue
        if fork_tools.row_owns_fork(config, ledger, intent):
            continue
        observation = fork_tools.observe_interrupted(intent, config=config)
        status, detail = fork_tools.assess_interrupted(
            config, ledger, intent, observation=observation
        )
        if status == "covered":
            continue
        instance, app, tool = intent["instance"], intent["app"], intent["fork_tool"]
        incarnation = (
            f" (incarnation {intent['deployment_uid']})" if intent["deployment_uid"] else ""
        )
        if intent.get("recovery_error"):
            detail += f"; last removal failed: {intent['recovery_error']}"
        if status == "recoverable":
            next_step = "cobox gc"
        elif status == "unknown":
            item, _ = observation
            holders = fork_tools.live_checkout_rows(
                ledger, intent["checkout_path"], item["path"] if item else None
            )
            candidates = holders or [
                row for row in ledger.list_deployments() if row["state"] != "gone"
            ]
            instances = [row["instance"] for row in candidates]
            shows = " and ".join(f"cobox show {name}" for name in instances) or "cobox ls --json"
            checkout_owner = " and ".join(instances)
            checkout = f"{checkout_owner}'s checkout" if instances else "recorded checkouts"
            uncertainty = (
                f"cobox cannot tell whether the fork is {checkout_owner}'s live checkout"
                if instances
                else "cobox cannot rule out a live checkout"
            )
            inspect_tool = "git worktree list" if fork_tools.is_builtin(tool) else tool
            next_step = (
                f"{uncertainty}; "
                f"inspect with {inspect_tool} and {shows}, then compare the fork's "
                f"path with {checkout} before any removal; "
                f"then run cobox forget {instance} to drop only the fork intent"
            )
        else:
            item, _ = observation
            remove = fork_tools.manual_remove_command(
                config,
                tool,
                app,
                instance,
                intent["checkout_path"] or (item["path"] if item else None),
            )
            next_step = (
                f"Check whether {tool} left a fork for {app} {instance}; if a person "
                f"confirms it is waste, run {remove}; then run cobox forget {instance} "
                "to drop the fork intent"
            )
        found.append(
            dict(
                kind="fork",
                name=instance,
                reason=(
                    f"possible fork from an interrupted deploy of {instance}{incarnation}: "
                    f"{tool} fork {app} {instance} started at {intent['recorded_at']} and "
                    f"{detail}; its fork intent remains"
                ),
                owner=config.require_daemon_id(),
                cost=None,
                next=next_step,
            )
        )
    return found


def service_report(resource, states, service_owned, errors):
    """Return a reason suffix for an unclaimed mark, or None for an installed owner."""
    mark = resource.stamp.service
    if mark.error:
        return f"service mark unreadable: {mark.error}"
    if mark.resource != resource.name:
        return f"service mark was written for {mark.resource}"
    if mark.unit not in states:
        try:
            states[mark.unit] = (units.service_state(mark.unit), None)
        except SOURCE_ERRORS as error:
            states[mark.unit] = (None, str(error))
    state, error = states[mark.unit]
    if error is not None:
        reason = f"service mark names unit {mark.unit}; unit state unknown: {error}"
        errors.append(f"unclaimed database {resource.name}: {reason}")
        return reason
    if state["load_state"] != "loaded":
        reason = (
            "is not installed"
            if state["load_state"] == "not-found"
            else f"has LoadState={state['load_state']}"
        )
        return f"marked as owned by service {mark.name}, but its unit {mark.unit} {reason}"
    service_owned.append(
        dict(
            kind=resource.kind,
            name=resource.name,
            service=mark.name,
            unit=mark.unit,
            **state,
            cost=resource.cost,
            next=(
                f"Owned by service {mark.name} (unit {mark.unit}). To release it, disable and "
                "remove that unit; cobox then lists it as unclaimed."
            ),
        )
    )
    return None


def report(
    config,
    ledger,
    resources,
    *,
    claimed=(),
    refusals=None,
    foreign_reasons=None,
    service_owned=None,
    errors=None,
):
    """Explain each unclaimed resource without treating age or silence as authority."""
    from cobox.hangar.tombstones import ineligible_reason

    daemon = config.require_daemon_id()
    refusals = refusals or {}
    claimed = set(claimed)
    rows = [ledger.get_deployment(item["instance"]) for item in ledger.list_deployments()]
    by_uid = {row.uid: row for row in rows if row.uid}
    recorded = recorded_databases(ledger)
    with ledger.database.transaction() as connection:
        fixture_rows = connection.execute(
            "SELECT id, state, template_databases, postgres_store FROM fixture"
        ).fetchall()
    templates = {
        (name, infra.canonical_store(config, row, "postgres"))
        for row in fixture_rows
        for name in json.loads(row["template_databases"]).values()
    }
    fixture_ids = {row["id"] for row in fixture_rows}
    live_fixture_ids = {
        row["id"] for row in fixture_rows if row["state"] not in {"retired", "failed"}
    }
    foreign_reasons = dict(foreign_reasons or {})
    result = []
    service_owned = service_owned if service_owned is not None else []
    errors = errors if errors is not None else []
    service_states = {}
    for item in ledger.list_deployments():
        if item["state"] == "gone":
            continue
        row = ledger.get_deployment(item["instance"])
        owner = next(
            (lease["owner"] for lease in item["leases"] if lease["status"] == "active"),
            row.owner or (f"PR {row.pr_number}" if row.pr_number else "unknown"),
        )
        resource = Resource("deployment", row.instance, ownership.Stamp(), None)
        if row.legacy:
            try:
                manifest = read_manifest(Path(row.checkout_path))
                if manifest.runtime == "container":
                    next_step = (
                        f"cobox deploy --rev HEAD --fork --source {shlex.quote(row.checkout_path)}"
                    )
                else:
                    next_step = f"cobox adopt {row.instance}"
            except AppContractError:
                next_step = legacy_reason(row)
                if f"cobox forget {row.instance}" not in next_step:
                    next_step += (
                        f"; tear down from {row.checkout_path} with the app's own command, "
                        f"then cobox forget {row.instance}"
                    )
            result.append(
                entry(resource, "cobox never changes legacy rows", next_step, owner=owner)
            )
        elif row.kind in {"registered", "adopted"} and not row.uid:
            next_step = (
                f"cobox deploy --rev HEAD --fork --source {shlex.quote(row.checkout_path)}"
                if row.runtime == "container"
                else f"cobox adopt {row.instance}"
            )
            result.append(
                entry(
                    resource,
                    "found stack without a cobox stamp",
                    next_step,
                    owner=owner,
                )
            )
    result.extend(interrupted_forks(config, ledger, rows))
    for resource in resources:
        key = resource.key
        if key in claimed:
            continue
        stamp = resource.stamp
        uid = (stamp.value or {}).get("deployment")
        stamped_row = by_uid.get(uid)
        if (
            resource.kind in {"namespace", "network", "database", "volume"}
            and stamp.daemon
            and stamp.daemon != daemon
        ):
            foreign = foreign_resource(config, ledger, resource, foreign_reasons)
            if foreign is not None:
                result.append(foreign)
            continue
        if resource.kind == "volume":
            if stamp.error or not stamp.daemon:
                reason = (
                    f"stamp unreadable: {stamp.error}" if stamp.error else "carries no cobox stamp"
                )
                result.append(
                    entry(
                        resource,
                        reason,
                        manual_next(config, resource),
                        owner="unknown",
                    )
                )
                continue
            vol_kind = (stamp.value or {}).get("kind")
            if vol_kind == "fixture":
                fid = (stamp.value or {}).get("fixture")
                if fid in live_fixture_ids:
                    continue
                result.append(
                    entry(
                        resource,
                        f"volume stamped for non-active fixture {fid!r}",
                        manual_next(config, resource),
                    )
                )
                continue
            if stamped_row and (stamped_row.state != "gone" or stamped_row.keep_data):
                continue
        if resource.kind == "database" and (
            (resource.name, resource.store or DEFAULT_STORE) in templates
            or any(
                resource.name in recorded[row.instance] and on_store(row, resource, config)
                for row in rows
                if row.state != "gone" or row.keep_data
            )
            or (
                stamped_row
                and (stamped_row.keep_data or stamped_row.state != "gone")
                and stamp.daemon == daemon
            )
            or ((stamp.value or {}).get("fixture") in fixture_ids and stamp.daemon == daemon)
        ):
            continue
        if stamp.daemon == daemon and not stamped_row and not (stamp.value or {}).get("fixture"):
            fork_row = next(
                (
                    row
                    for row in rows
                    if row.state == "gone"
                    and resource.kind == "fork"
                    and row.checkout_path == resource.name
                ),
                None,
            )
            result.append(
                entry(
                    resource,
                    "stamped by this daemon for an incarnation its ledger does not know",
                    manual_next(config, resource, fork_row, ledger=ledger),
                )
            )
            continue
        if key in refusals and stamped_row and stamped_row.state == "gone":
            result.append(
                entry(
                    resource,
                    f"leftover of gone {stamped_row.instance}: {refusals[key]}",
                    manual_next(config, resource, stamped_row, ledger=ledger),
                )
            )
            continue
        matching = [
            row
            for row in rows
            if row.state == "gone"
            and (
                (resource.kind in {"namespace", "network"} and resource.name == row.namespace)
                or (
                    resource.kind == "database"
                    and resource.name in recorded[row.instance]
                    and on_store(row, resource, config)
                )
                or (resource.kind == "fork" and resource.name == row.checkout_path)
                or (resource.kind == "collection" and row.uid == uid and stamp.daemon == daemon)
                or (resource.kind == "volume" and row.uid == uid and stamp.daemon == daemon)
            )
        ]
        if matching:
            row = matching[0]
            reason = (
                refusals.get(key)
                or ineligible_reason(config, ledger, row)
                or stamp_reason(
                    stamp,
                    daemon,
                    row.uid,
                    instance=row.instance if resource.kind == "fork" else None,
                )
            )
            if reason:
                result.append(
                    entry(
                        resource,
                        f"leftover of gone {row.instance}: {reason}",
                        manual_next(config, resource, row, ledger=ledger),
                    )
                )
        elif resource.kind == "database":
            connections = (resource.cost or {}).get("connections", "unknown")
            reason = (
                f"no deployment records this database; current connections={connections}; "
                f"cobox stamp={json.dumps(stamp.value, sort_keys=True)}; "
                "usage requires owner confirmation"
            )
            owner = None
            if not stamp.daemon and not stamp.error and stamp.service is not None:
                suffix = service_report(resource, service_states, service_owned, errors)
                if suffix is None:
                    continue
                reason += f"; {suffix}"
                owner = stamp.service.name if not stamp.service.error else None
            result.append(
                entry(
                    resource,
                    reason,
                    manual_next(config, resource),
                    owner=owner,
                )
            )
    return result
