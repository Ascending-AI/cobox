"""Explicitly claim an observed stack without taking ownership of its checkout."""

import uuid
from pathlib import Path

from cobox.core import infra, ownership, port_reservations, runtimes, units
from cobox.fixtures.api import (
    FixtureRegistry,
    adopt_qdrant_collections,
    check_database,
    database_existence,
    qdrant_shared_client,
    read_database_stamp,
    stamp_database,
)
from cobox.hangar import lifecycle
from cobox.hangar.app import AppContractError
from cobox.hangar.app.runtime import require_managed
from cobox.hangar.discovery import Discovery


def adopt(config, ledger, instance):
    instance = ledger.resolve_instance(instance)
    daemon = ownership.lock_identity(config, ledger.database)
    if daemon != "box" and not instance.startswith(daemon + "-"):
        raise ownership.NotOwned(
            f"refusing to adopt {instance}: only the box or the realm owner adopts it"
        )
    with lifecycle.deployment_lock(config, instance):
        deployment = ledger.get_deployment(instance)
        if deployment.legacy:
            reason = Discovery.confirm_contract(ledger, deployment.as_dict())
            if reason:
                raise AppContractError(reason)
            deployment = ledger.get_deployment(instance)
        require_managed(deployment)
        if deployment.state == "gone":
            raise ValueError("cannot adopt a gone deployment")
        # Its databases and collections are on the stores it records.
        config = infra.for_row(config, deployment)
        if not Path(deployment.checkout_path).is_dir():
            raise ValueError("deployment checkout is gone")
        stack = runtimes.for_deployment(deployment)
        stack.check_adoptable(deployment)
        # A host stack's only anchor is its fork, stamped below.
        anchors = stack.read_anchors(deployment.namespace)
        for anchor in anchors:
            if anchor.stamp.missing:
                raise ValueError(f"{anchor.resource} is absent; cannot adopt")
            if anchor.stamp.error or anchor.stamp.daemon:
                ownership.check(
                    anchor.stamp,
                    {"daemon": daemon, "deployment": deployment.uid},
                    "adopt",
                    anchor.resource,
                    instance=instance,
                    tool=anchor.tool,
                    ledger=ledger,
                )
        marker = ownership.read_fork(
            deployment.checkout_path, legacy_names=config.legacy_fork_stamp_names
        )
        if marker.error or marker.daemon:
            ownership.check(
                marker,
                {"daemon": daemon, "deployment": deployment.uid, "instance": instance},
                "adopt",
                f"fork {deployment.checkout_path}",
                instance=instance,
                tool="git",
                ledger=ledger,
            )
        # Persist the incarnation before stamping, so interrupted adoption can retry it.
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET uid=COALESCE(uid,?) WHERE instance=?",
                (uuid.uuid4().hex, instance),
            )
        deployment = ledger.get_deployment(instance)
        port_reservations.require(ledger, config, instance)
        for anchor in anchors:
            stack.stamp_anchor(config, deployment, anchor, daemon, "adopt", ledger=ledger)
        ownership.write_fork(config, deployment, ledger=ledger)
        for unit in {deployment.unit_name, deployment.deploy_unit_name} - {None, ""}:
            units.check_stop(unit, config=config, deployment=deployment, ledger=ledger)
        if deployment.fixture_id:
            expected = ownership.deployment_stamp(daemon, deployment)
            for name in database_existence(list(deployment.databases.values()), config=config):
                stamp = read_database_stamp(name, config=config)
                if stamp.error or stamp.daemon or stamp.service is not None:
                    check_database(
                        name, config=config, deployment=deployment, verb="adopt", ledger=ledger
                    )
                else:
                    try:
                        stamp_database(name, expected, config=config)
                    except ownership.NotOwned as error:
                        ownership.record_refusal(ledger, instance, str(error))
                        raise
            fixture = FixtureRegistry(ledger.database, config=config).get(deployment.fixture_id)
            if deployment.qdrant:
                with qdrant_shared_client(config) as client:
                    adopt_qdrant_collections(
                        client, deployment, fixture, config=config, ledger=ledger
                    )
        with ledger.database.transaction() as connection:
            connection.execute("UPDATE deployment SET kind='cobox' WHERE instance=?", (instance,))
            ledger._append_event(
                connection,
                "deployment.adopted",
                instance,
                f"adopted by daemon {daemon} with incarnation {deployment.uid}",
            )
        return ledger.get_deployment(instance).as_dict()
