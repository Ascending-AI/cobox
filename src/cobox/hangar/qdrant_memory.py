"""Reversible in-place collection memory changes for deployments."""

from __future__ import annotations

import copy
import fcntl
import json
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import httpx

from cobox.core import attempts, ownership
from cobox.core.config import Config
from cobox.core.ledger import Ledger, LedgerError, placement_failed
from cobox.core.models import Deployment, retarget_recovery_advice, target_shape_known, utc_now
from cobox.fixtures.api import (
    QdrantFixtureError,
    check_qdrant_collection,
    qdrant_aliases,
    qdrant_client_for_instance,
    qdrant_collection,
    qdrant_config_for_instance,
    qdrant_request,
    qdrant_shared_client,
    validate_qdrant_name,
)
from cobox.hangar.app import AdapterUnknown
from cobox.hangar.app.runtime import require_managed

PLACEMENT_TIMEOUT_SECONDS = 20 * 60
PLACEMENT_POLL_SECONDS = 2


@contextmanager
def placement_lock(config: Config):
    config.state_dir.mkdir(parents=True, exist_ok=True)
    with (config.state_dir / "qdrant-placement.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def collection_names(client, declaration):
    if not declaration:
        return []
    aliases = qdrant_aliases(client)
    prefixes = [
        declaration["alias_prefix"] + item["family"] + "__" for item in declaration["collections"]
    ]
    return sorted(
        {
            name
            for alias, name in aliases.items()
            if any(alias.startswith(prefix) for prefix in prefixes)
        }
    )


def collection_specs(client, declaration):
    if not declaration:
        return {}
    aliases = qdrant_aliases(client)
    return {
        name: item["spec"]
        for item in declaration["collections"]
        for alias, name in aliases.items()
        if alias.startswith(declaration["alias_prefix"] + item["family"] + "__")
    }


def placement_patch(live: dict, spec: dict | None = None) -> dict:
    """Change placement alone; quantization type and options always come from live."""
    cold = spec is None
    target_hnsw = (spec or {}).get("hnsw_config", {})
    disk = cold or bool(target_hnsw.get("on_disk", False))
    hnsw = live["hnsw_config"]
    desired_hnsw = (
        {"on_disk": disk} if hnsw.get("on_disk") is not None or hnsw.get("memory") is None else {}
    )
    if hnsw.get("memory") is not None:
        desired_hnsw["memory"] = (
            "cold" if cold else target_hnsw.get("memory", "cold" if disk else "cached")
        )
    patch = {}
    if any(hnsw.get(key) != value for key, value in desired_hnsw.items()):
        patch["hnsw_config"] = desired_hnsw
    quantization = live.get("quantization_config")
    if quantization:
        target_options = next(iter((spec or {}).get("quantization_config", {}).values()), {})
        target_memory = (
            "cold"
            if cold
            else target_options.get(
                "memory", "pinned" if target_options.get("always_ram", False) else "cached"
            )
        )
        updated = copy.deepcopy(quantization)
        for options in updated.values():
            if "memory" in options or ("always_ram" not in options and "memory" in hnsw):
                options["memory"] = target_memory
            if "always_ram" in options or "memory" not in options:
                options["always_ram"] = target_memory == "pinned"
        if updated != quantization:
            patch["quantization_config"] = updated
    return patch


def failure_note(error: Exception, *, remedy: str) -> str:
    return f"Qdrant placement failed; {remedy}: {error}"


def fail_placement(ledger: Ledger, expected: Deployment, error: Exception) -> None:
    if isinstance(error, AdapterUnknown):
        ledger.note_adapter_unknown(expected.instance, error)
        return
    remedy = f"retry with cobox resume {expected.instance}"
    if expected.fixture_id and expected.fixture_verification != "ok":
        remedy = (
            f"retry with cobox fixture verify {expected.instance}"
            if target_shape_known(expected.target_identity, expected.target_migrations_tree)
            else retarget_recovery_advice(expected.instance, expected.revision, expected.fixture_id)
        )
    ledger.set_deployment_state(
        expected.instance,
        "degraded",
        notes=failure_note(
            error,
            remedy=remedy,
        ),
        expected=expected,
        reason="Qdrant placement failure",
    )


def interrupted_demotion(row) -> bool:
    return row["state"] == "stopping" and row["notes"] == "Qdrant demotion requested"


def claim_demote(config: Config, ledger: Ledger, instance: str, min_warm: str):
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        candidates = ledger.idle_deployments(
            now=utc_now(), protected=config.protected, min_warm=min_warm, include_paused=True
        )
        previous = next((row for row in candidates if row["instance"] == instance), None)
        if previous is None or placement_failed(previous):
            raise LedgerError(f"deployment {instance!r} is no longer eligible for demotion")
        previous = ledger._deployment(
            connection.execute("SELECT * FROM deployment WHERE instance=?", (instance,)).fetchone()
        )
        connection.execute(
            "UPDATE deployment SET state='stopping', notes='Qdrant demotion requested' "
            "WHERE instance=?",
            (instance,),
        )
    return previous


def wait_for_green(
    client: httpx.Client,
    name: str,
    *,
    deadline: float,
    poll_interval: float,
    monotonic: Callable[[], float],
    sleep: Callable[[float], None],
) -> None:
    while True:
        if monotonic() >= deadline:
            raise QdrantFixtureError(
                f"collection {name} did not become green within the placement deadline"
            )
        info = qdrant_request(
            client,
            "GET",
            f"/collections/{name}",
            timeout=max(0.001, deadline - monotonic()),
        )
        optimizer = info.get("optimizer_status", "ok")
        if info["status"] == "green" and optimizer == "ok":
            return
        if info["status"] == "red" or optimizer != "ok":
            raise QdrantFixtureError(f"collection {name} optimizer failed: {optimizer}")
        sleep(min(poll_interval, max(0, deadline - monotonic())))


@attempts.timed_step
def apply_placement(
    client: httpx.Client,
    names: list[str],
    spec: dict | None,
    *,
    timeout: float,
    poll_interval: float,
    monotonic: Callable[[], float],
    sleep: Callable[[float], None],
    config=None,
    deployment=None,
    ledger=None,
) -> list[str]:
    """Serially patch collections whose live placement differs; wait for each to be green."""
    changed = []
    for name in names:
        check_qdrant_collection(
            client,
            name,
            "change placement of",
            config=config,
            deployment=deployment,
            ledger=ledger,
            strict="__fx_" in name,
        )
        info = qdrant_collection(client, name)
        patch = placement_patch(info["config"], spec)
        if not patch and info["status"] == "green" and info.get("optimizer_status", "ok") == "ok":
            continue
        deadline = monotonic() + timeout
        if patch:
            changed.append(name)
            qdrant_request(
                client,
                "PATCH",
                f"/collections/{validate_qdrant_name(name)}",
                json=patch,
                timeout=timeout,
            )
        wait_for_green(
            client,
            name,
            deadline=deadline,
            poll_interval=poll_interval,
            monotonic=monotonic,
            sleep=sleep,
        )
    return changed


@attempts.timed_step
def demote_deployment(
    config: Config,
    ledger: Ledger,
    instance: str,
    *,
    min_warm: str,
    previous: dict | None = None,
    timeout: float = PLACEMENT_TIMEOUT_SECONDS,
    poll_interval: float = PLACEMENT_POLL_SECONDS,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> dict:
    locks = config.state_dir / "pause-locks"
    locks.mkdir(parents=True, exist_ok=True)
    with placement_lock(config), (locks / instance).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise QdrantFixtureError(f"pause or resume already running for {instance}") from error
        deployment = ledger.get_deployment(instance)
        require_managed(deployment)
        if deployment.protected:
            raise QdrantFixtureError("deployment is protected")
        ownership.preflight(config, deployment, "demote", ledger=ledger)
        current = deployment.as_dict()
        if previous is None or not interrupted_demotion(current):
            previous = claim_demote(config, ledger, instance, min_warm)
        ledger.append_event(
            "deployment.qdrant_demote_requested", instance, json.dumps(dict(min_warm=min_warm))
        )
        try:
            client_context = (
                qdrant_shared_client(qdrant_config_for_instance(config, instance))
                if previous.state == "paused"
                else qdrant_client_for_instance(
                    instance, config=config, checkout=Path(deployment.checkout_path)
                )
            )
            with client_context as client:
                changed = apply_placement(
                    client,
                    collection_names(client, ledger.get_deployment(instance).qdrant),
                    None,
                    timeout=timeout,
                    poll_interval=poll_interval,
                    monotonic=monotonic,
                    sleep=sleep,
                    config=config,
                    deployment=deployment,
                    ledger=ledger,
                )
            # Preserve last use and warm time. No placement is persisted in the ledger.
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE deployment SET state=?, notes=? WHERE instance=? "
                    "AND state='stopping' AND notes='Qdrant demotion requested'",
                    (previous.state, previous.notes, instance),
                )
            result = dict(collections=changed, changed=bool(changed))
            ledger.append_event("deployment.qdrant_demote_succeeded", instance, json.dumps(result))
            return result
        except AdapterUnknown as error:
            if error.subcommand == ["ready"]:
                with ledger.database.transaction() as connection:
                    connection.execute(
                        "UPDATE deployment SET state=?, notes=? WHERE instance=? "
                        "AND state='stopping' AND notes='Qdrant demotion requested'",
                        (previous.state, previous.notes, instance),
                    )
                ledger.note_adapter_unknown(instance, error)
            else:
                fail_placement(ledger, ledger.get_deployment(instance), error)
            raise
        except Exception as error:
            fail_placement(
                ledger,
                replace(
                    previous,
                    state="stopping",
                    notes="Qdrant demotion requested",
                ),
                error,
            )
            ledger.append_event("deployment.qdrant_demote_failed", instance, str(error))
            raise


@attempts.timed_step
def promote_deployment(
    config: Config,
    ledger: Ledger,
    instance: str,
    *,
    revision: str | None = None,
    declaration: dict | None = None,
    previous_placement: dict | None = None,
    on_snapshot: Callable[[], None] | None = None,
    timeout: float = PLACEMENT_TIMEOUT_SECONDS,
    poll_interval: float = PLACEMENT_POLL_SECONDS,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    deployment = ledger.get_deployment(instance)
    # Relief never demotes protected deployments, so their placement is never touched.
    if (
        deployment.legacy
        or not deployment.uid
        or deployment.protected
        or instance in ledger.protected_instances(config.protected)
        or deployment.kind != "cobox"
    ):
        return
    ownership.preflight(config, deployment, "promote", ledger=ledger)
    if not deployment.qdrant and not declaration:
        from cobox.fixtures.api import verify_qdrant

        try:
            verify_qdrant(ledger, deployment)
        except QdrantFixtureError as error:
            ledger.append_event(
                "deployment.qdrant_promote_refused",
                instance,
                f"fixture verification failed: {error}",
            )
            raise
        return
    ledger.append_event(
        "deployment.qdrant_promote_requested",
        instance,
        json.dumps(dict(revision=revision or deployment.revision)),
    )
    verifying_fixture = False
    try:
        client_context = (
            qdrant_shared_client(qdrant_config_for_instance(config, instance))
            if ledger.pause_record(instance) or deployment.state == "paused"
            else qdrant_client_for_instance(
                instance, config=config, checkout=Path(deployment.checkout_path)
            )
        )
        with client_context as client:
            specs = collection_specs(client, declaration or deployment.qdrant)
            names = sorted(specs)
            live = {name: qdrant_collection(client, name) for name in names}
            if any(placement_patch(info["config"], specs[name]) for name, info in live.items()):
                with placement_lock(config):
                    specs = collection_specs(client, declaration or deployment.qdrant)
                    if previous_placement is not None:
                        previous_placement.update(
                            {
                                name: copy.deepcopy(qdrant_collection(client, name)["config"])
                                for name in specs
                            }
                        )
                    if on_snapshot is not None:
                        on_snapshot()
                    for name, spec in specs.items():
                        apply_placement(
                            client,
                            [name],
                            spec,
                            timeout=timeout,
                            poll_interval=poll_interval,
                            monotonic=monotonic,
                            sleep=sleep,
                            config=config,
                            deployment=deployment,
                            ledger=ledger,
                        )
            else:
                for name, info in live.items():
                    if info["status"] != "green" or info.get("optimizer_status", "ok") != "ok":
                        wait_for_green(
                            client,
                            name,
                            deadline=monotonic() + timeout,
                            poll_interval=poll_interval,
                            monotonic=monotonic,
                            sleep=sleep,
                        )
        from cobox.fixtures.api import verify_qdrant

        if ledger.get_deployment(instance).state not in {"stopping", "paused"}:
            verifying_fixture = True
            verify_qdrant(ledger, ledger.get_deployment(instance))
            verifying_fixture = False
        current = ledger.get_deployment(instance)
        if placement_failed(current.as_dict()) or interrupted_demotion(current.as_dict()):
            ledger.set_deployment_state(
                instance, "ready", expected=current, reason="Qdrant promotion recovery"
            )
        ledger.append_event(
            "deployment.qdrant_promote_succeeded",
            instance,
            json.dumps(dict(collections=names, revision=revision or deployment.revision)),
        )
    except AdapterUnknown as error:
        if error.subcommand == ["ready"]:
            ledger.note_adapter_unknown(instance, error)
        else:
            fail_placement(ledger, ledger.get_deployment(instance), error)
        raise
    except Exception as error:
        # A stopping claim (resume or retarget) records its own failure.
        current = ledger.get_deployment(instance)
        if current.state != "stopping":
            fail_placement(ledger, current, error)
        if verifying_fixture:
            ledger.append_event(
                "deployment.qdrant_promote_refused",
                instance,
                f"fixture verification failed: {error}",
            )
        # Preserve the documented promotion event and its message for existing consumers.
        ledger.append_event("deployment.qdrant_promote_failed", instance, str(error))
        raise QdrantFixtureError(str(error)) from error


def lease_deployment(
    config: Config, ledger: Ledger, instance: str, owner: str, ttl: str, purpose: str | None = None
):
    """Reserve shared use before I/O; hand out the lease only after green promotion."""
    instance = ledger.resolve_instance(instance)
    current = ledger.get_deployment(instance)
    if current.legacy or not current.uid:
        return ledger.create_lease(instance, owner, ttl, purpose)
    deployment = current.as_dict()
    if interrupted_demotion(deployment) or (
        deployment["state"] in {"ready", "degraded"} and ledger.pause_record(instance)
    ):
        from cobox.hangar.resume import ResumeError, resume_deployment

        try:
            return ledger.get_lease(
                resume_deployment(config, ledger, instance, owner=owner, ttl=ttl)["lease"]["id"]
            )
        except ResumeError as error:
            raise QdrantFixtureError(str(error)) from error
    lease = ledger.create_lease(instance, owner, ttl, purpose)
    try:
        promote_deployment(config, ledger, instance)
        return ledger.get_lease(lease.id)
    except Exception:
        ledger.release_lease(lease.id)
        raise


@attempts.timed_step
def restore_placement(config: Config, ledger: Ledger, instance: str, previous: dict):
    """Undo only placement patches on the exact collections recorded before promotion."""
    if not previous:
        return
    if ledger.get_deployment(instance).protected or instance in ledger.protected_instances(
        config.protected
    ):
        raise QdrantFixtureError("deployment became protected before placement rollback")
    with (
        placement_lock(config),
        qdrant_shared_client(qdrant_config_for_instance(config, instance)) as client,
    ):
        for name, spec in previous.items():
            apply_placement(
                client,
                [name],
                spec,
                timeout=PLACEMENT_TIMEOUT_SECONDS,
                poll_interval=PLACEMENT_POLL_SECONDS,
                monotonic=time.monotonic,
                sleep=time.sleep,
                config=config,
                deployment=ledger.get_deployment(instance),
                ledger=ledger,
            )
    ledger.append_event(
        "deployment.qdrant_placement_restored",
        instance,
        json.dumps(dict(collections=sorted(previous))),
    )
