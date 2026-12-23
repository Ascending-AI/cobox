"""Explicit same-target recovery, through deploy and build admission."""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
import uuid
from dataclasses import replace
from pathlib import Path

from cobox.core import (
    attempts,
    infra,
    ownership,
    port_reservations,
    runtimes,
    shell,
    supervisor,
    units,
)
from cobox.core.models import timestamp
from cobox.core.ownership import NotOwned
from cobox.core.port_reservations import ReservationRefused
from cobox.core.ports import PortListening, PortRefused, rerun_listener_ports
from cobox.core.refusals import Refusal
from cobox.fixtures.api import volume_env_vars
from cobox.hangar.app import AdapterUnknown, AppContractError
from cobox.hangar.app.runtime import check_ports, in_checkout, require_managed


class RecoveryRefused(Refusal, RuntimeError):
    pass


def _is_protected(ledger, deployment, config=None) -> bool:
    extra = config.protected if config is not None else ()
    return bool(deployment.protected or deployment.instance in ledger.protected_instances(extra))


def _protected_reason(deployment) -> str:
    return (
        f"deployment {deployment.instance!r} is protected and belongs to {deployment.owner}; "
        "cobox never reruns start on a protected deployment, even for its owner"
    )


def deploy_command(deployment, *, fresh=False, source=None):
    name = deployment.instance
    if fresh:
        # A real valid name; the deploy path refuses if it is already occupied.
        name = "r" + uuid.uuid4().hex[:7]
    command = [
        "cobox",
        "deploy",
        "--instance",
        name,
        "--rev",
        deployment.revision or deployment.checkout_revision or "HEAD",
        "--fork",
        "--source",
        str(source or deployment.checkout_path),
    ]
    if deployment.fixture_id:
        command.extend(["--fixture", deployment.fixture_id])
    if deployment.build_mode == "release":
        command.append("--release")
    return shlex.join(command)


def can_suggest_destroy(ledger, deployment, owner, *, deploy_lease_id=None):
    """Check the advice gates using only recorded holders and current unit state."""
    if (
        not owner
        or owner != deployment.owner
        or deployment.protected
        or deployment.instance in ledger.protected_instances()
        or deployment.pinned
        or deployment.supervisor_attached
    ):
        return False
    with ledger.database.transaction() as connection:
        reproducible = connection.execute(
            """
            SELECT 1 FROM fixture WHERE id=:fixture AND state='ready'
            AND NOT EXISTS (
                SELECT 1 FROM lease WHERE deployment_instance=:instance
                AND released_at IS NULL AND expires_at>:now
                AND NOT (
                    id IS :deploy_lease AND owner=:owner
                    AND COALESCE(purpose, '') IN ('cobox deployment', 'supervisor recovery')
                )
            )
            AND NOT EXISTS (
                SELECT 1 FROM job WHERE deployment_instance=:instance
                AND state IN ('queued','launching','running')
            )
            """,
            dict(
                fixture=deployment.fixture_id,
                instance=deployment.instance,
                now=timestamp(),
                deploy_lease=deploy_lease_id,
                owner=owner,
            ),
        ).fetchone()
    if not reproducible:
        return False
    unit = recorded_supervisor(ledger, deployment)
    if not unit:
        return deployment.supervisor_state in {None, "detached"}
    try:
        state = units.service_state(unit)
    except (OSError, RuntimeError, subprocess.SubprocessError):
        return False
    return state["load_state"] == "not-found" or state["active_state"] in {"inactive", "failed"}


def advice(
    ledger,
    deployment,
    owner=None,
    *,
    source=None,
    allow_destroy=True,
    deploy_lease_id=None,
    config=None,
):
    if _is_protected(ledger, deployment, config=config):
        return f"cobox show {shlex.quote(deployment.instance)}"
    if source is None and ledger.config:
        # The deployment's own app repository, never another app's.
        app = infra.row_app(ledger.config, deployment)
        source = app.repository if app else None
    if (
        allow_destroy
        and source
        and can_suggest_destroy(ledger, deployment, owner, deploy_lease_id=deploy_lease_id)
        and (
            not deployment.fork_created
            or Path(source).resolve() != Path(deployment.checkout_path).resolve()
        )
    ):
        return (
            f"cobox destroy {shlex.quote(deployment.instance)} && "
            f"{deploy_command(deployment, source=source)}"
        )
    return deploy_command(deployment, fresh=True, source=source)


def holders(ledger, deployment, owner, *, own_job=None, connection=None):
    if connection is None:
        with ledger.database.transaction() as connection:
            return holders(ledger, deployment, owner, own_job=own_job, connection=connection)
    leases = connection.execute(
        "SELECT id,owner,expires_at FROM lease WHERE deployment_instance=? AND owner!=? "
        "AND released_at IS NULL AND expires_at>?",
        (deployment.instance, owner, timestamp()),
    ).fetchall()
    jobs = connection.execute(
        "SELECT id,owner,state FROM job WHERE deployment_instance=? AND owner!=? "
        "AND state IN ('queued','launching','running') AND (? IS NULL OR id!=?)",
        (deployment.instance, owner, own_job, own_job),
    ).fetchall()
    return [
        f"lease {lease['id']} held by {lease['owner']} until {lease['expires_at']}"
        for lease in leases
    ] + [f"{job['state']} job {job['id']} held by {job['owner']}" for job in jobs]


def start_anchor(config, ledger, deployment):
    ownership.check_fork(config, deployment, "start", ledger=ledger)
    # A host stack's anchor is its fork, checked above.
    for anchor in runtimes.for_deployment(deployment).read_anchors(deployment.namespace):
        if anchor.stamp.missing:
            raise RecoveryRefused(
                f"retained {anchor.kind} is gone", f"cobox show {deployment.instance}"
            )
        ownership.check_deployment(
            anchor.stamp,
            config,
            deployment,
            "start",
            anchor.resource,
            ledger=ledger,
            tool=anchor.tool,
        )


def recorded_supervisor(ledger, deployment):
    """The recorded supervisor: a paused host stack's is the start unit pause stopped."""
    if deployment.unit_name or deployment.state != "paused":
        return deployment.unit_name
    record = ledger.pause_record(deployment.instance)
    return record["unit_name"] if record else None


def _check(
    config,
    ledger,
    deployment,
    *,
    owner,
    revision,
    fixture_id,
    build_mode,
    claimed=False,
    previous_unit=None,
    own_job=None,
    deploy_lease_id=None,
):
    def refuse(reason, *, allow_destroy=True):
        reason = str(reason).replace("; next:", "; guidance:")
        raise RecoveryRefused(
            reason,
            advice(
                ledger,
                deployment,
                owner,
                allow_destroy=allow_destroy,
                deploy_lease_id=deploy_lease_id,
                config=config,
            ),
        )

    require_managed(deployment)
    if _is_protected(ledger, deployment, config):
        refuse(_protected_reason(deployment), allow_destroy=False)
    if deployment.kind != "cobox" or not deployment.fork_created or not deployment.uid:
        refuse("recovery requires a stamped cobox-created fork")
    recoverable = {"ready", "degraded", "starting"}
    if not runtimes.for_deployment(deployment).resumes_in_place:
        # A paused host stack is its stopped start job with retained data: resuming it is
        # rerunning start (ADR 0021, ADR 0022).
        recoverable.add("paused")
    if deployment.state not in ({"starting"} if claimed else recoverable):
        refuse(f"cannot recover from {deployment.state}")
    if (
        not claimed
        and deployment.state == "starting"
        and deployment.deploy_unit_name
        and not deployment.readiness_failure
    ):
        refuse("a deploy or recovery request is still unfinished")
    if not claimed and deployment.deploy_unit_name:
        from cobox.hangar.discovery import Discovery

        try:
            if Discovery._unit_running(deployment.deploy_unit_name):
                refuse("a deploy or lifecycle operation is still unfinished")
        except (OSError, RuntimeError) as error:
            refuse(f"deploy worker attachment unknown: {error}")
    if held := holders(ledger, deployment, owner, own_job=own_job):
        refuse("deployment held by " + "; ".join(held))
    if deployment.fixture_id and (
        not deployment.fixture_state_path or deployment.fixture_verification != "ok"
    ):
        refuse("unfinished fixture attachment has unknown data state")
    recorded_revision = deployment.revision or deployment.checkout_revision
    revision_matches = revision == recorded_revision == deployment.checkout_revision
    if (
        not revision_matches
        or deployment.fixture_id != fixture_id
        or deployment.build_mode != build_mode
    ):
        refuse(
            "recovery requires the recorded revision, configuration, build mode and fixture",
            allow_destroy=revision_matches,
        )
    if deployment.adapter_unknown_sources and set(deployment.adapter_unknown_sources) - {
        "ready",
        "recover check",
    }:
        refuse("deployment has unknown adapter state")
    observed = replace(
        deployment,
        unit_name=previous_unit if claimed else recorded_supervisor(ledger, deployment),
    )
    state, reason = supervisor.observe(ledger, observed)
    if state != "detached":
        refuse(
            f"recovery needs observed detached supervision; {state}: {reason}", allow_destroy=False
        )
    # A historical supervisor could be running even if the last recorded one died.
    for job in ledger.list_jobs():
        if (
            job.id == own_job
            or job.deployment_instance != deployment.instance
            or not job.detach
            or job.unit_name == observed.unit_name
        ):
            continue
        state, reason = supervisor.observe(ledger, replace(deployment, unit_name=job.unit_name))
        if state != "detached":
            refuse(f"another supervisor is {state}: {reason}", allow_destroy=False)
    start_anchor(config, ledger, deployment)
    checkout = Path(deployment.checkout_path)
    head = shell.run(["git", "-C", str(checkout), "rev-parse", "HEAD"], timeout=30)
    status = shell.run(["git", "-C", str(checkout), "status", "--porcelain"], timeout=30)
    if (
        head.returncode
        or head.stdout.strip() != revision
        or status.returncode
        or status.stdout.strip()
    ):
        refuse("cobox fork is dirty, unreadable or at another revision", allow_destroy=False)
    adapter = in_checkout(checkout, config, revision)
    if not adapter.manifest.supports("recover"):
        refuse(f"app {adapter.manifest.app!r} does not declare the 'recover' capability")
    try:
        ready = adapter.ready(deployment.instance)
        if ready.revision is not None and ready.revision != revision:
            refuse("the app reports a different revision", allow_destroy=False)
        ledger.record_app_ready(deployment.instance, ready, preserve_failure=claimed)
        if ready.state == "ready":
            refuse("ready detached stacks are shared; start cannot be rerun")
        if (
            ready.configuration_default is not True
            or not deployment.configuration_fingerprint
            or not ready.configuration_fingerprint
            or (
                deployment.configuration_fingerprint is not None
                and ready.configuration_fingerprint != deployment.configuration_fingerprint
            )
        ):
            refuse("configuration is unknown or differs from the requested defaults")
        answer = adapter.recover_check(deployment.instance)
    except RecoveryRefused:
        raise
    except Exception as error:
        refuse(f"rerun safety or readiness unknown: {error}")
    ledger.clear_adapter_unknown(deployment.instance, "recover check")
    ledger.append_event("deployment.recover_decision", deployment.instance, json.dumps(answer.raw))
    if not answer.allowed:
        refuse(answer.reason or "app refused rerunning start")
    try:
        description = adapter.describe(deployment.instance)
    except (OSError, RuntimeError, ValueError) as error:
        refuse(error, allow_destroy=False)
    if (
        description.namespace != deployment.namespace
        or description.databases != deployment.databases
        or description.ports != deployment.ports
        or description.qdrant != deployment.qdrant
        or (
            (deployment.volumes or description.volumes)
            and set(description.volumes or {}) != set(deployment.volumes)
        )
    ):
        refuse("describe differs from the recorded resources", allow_destroy=False)
    reservation = port_reservations.require(ledger, config, deployment.instance, verify=True)
    check_ports(
        description.ports,
        ledger.list_deployments(),
        deployment.instance,
        owned_ports=rerun_listener_ports(reservation, answer.raw),
    )
    return adapter, answer


def check(config, ledger, deployment, **options):
    try:
        result = _check(config, ledger, deployment, **options)
    except RecoveryRefused:
        if not options.get("claimed"):
            attempts.reuse_candidate(deployment, "recover", "recovery_refused")
        raise
    except (OSError, RuntimeError, ValueError) as error:
        if not options.get("claimed"):
            attempts.reuse_candidate(deployment, "recover", "recovery_refused")
        reason = error.reason if isinstance(error, ReservationRefused) else str(error)
        reason = reason.replace("; next:", "; guidance:")
        if isinstance(error, (PortRefused, NotOwned)) and not isinstance(error, PortListening):
            # Inspect the retained deployment on an ownership failure or port conflict.
            command = f"cobox show {shlex.quote(deployment.instance)}"
        elif isinstance(error, Refusal) and error.next_command:
            raise RecoveryRefused(reason, error.next_command, fallback=error.fallback) from error
        else:
            command = advice(
                ledger,
                deployment,
                options.get("owner"),
                deploy_lease_id=options.get("deploy_lease_id"),
                config=config,
            )
        raise RecoveryRefused(reason, command) from error

    if not options.get("claimed"):
        attempts.reuse_candidate(deployment, "recover")
    return result


def schedule(provisioner, deployment, *, revision, fixture_id, build_mode, owner, ttl, wait=True):
    from cobox.hangar.deploy import launch
    from cobox.hangar.retarget import _direct_retarget_lock

    config, ledger = provisioner.config, provisioner.ledger
    _, answer = check(
        config,
        ledger,
        deployment,
        owner=owner,
        revision=revision,
        fixture_id=fixture_id,
        build_mode=build_mode,
    )
    deployment = ledger.get_deployment(deployment.instance)
    unit = units.unit_name(config, "deploy", deployment.instance, uuid.uuid4().hex[:8])
    job_id = uuid.uuid4().hex
    supervisor_unit = f"{units.supervisor_unit_name(deployment.instance, config)}-{job_id}"
    previous_unit = recorded_supervisor(ledger, deployment)
    with _direct_retarget_lock(config, deployment.instance):
        with ledger.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = connection.execute(
                "SELECT * FROM deployment WHERE instance=?", (deployment.instance,)
            ).fetchone()
            if not current or any(
                current[key] != getattr(deployment, key)
                for key in (
                    "uid",
                    "state",
                    "unit_name",
                    "deploy_unit_name",
                    "revision",
                    "fixture_id",
                    "configuration_fingerprint",
                    "owner",
                )
            ):
                raise RecoveryRefused(
                    "deployment changed during recovery", f"cobox show {deployment.instance}"
                )
            if _is_protected(ledger, deployment, config):
                raise RecoveryRefused(
                    _protected_reason(deployment),
                    f"cobox show {shlex.quote(deployment.instance)}",
                )
            if held := holders(ledger, deployment, owner, connection=connection):
                raise RecoveryRefused(
                    f"deployment held by {'; '.join(held)}", f"cobox show {deployment.instance}"
                )
            if current["state"] == "paused":
                connection.execute(
                    "DELETE FROM deployment_pause WHERE deployment_instance=?",
                    (deployment.instance,),
                )
            connection.execute(
                "UPDATE deployment SET "
                "state='starting',deploy_unit_name=?,unit_name=?,ready_at=NULL,"
                "readiness_failure=NULL,supervisor_lost_at=COALESCE(supervisor_lost_at,?),"
                "readiness_state=NULL,notes='recovery requested' WHERE instance=?",
                (
                    unit,
                    supervisor_unit,
                    # Resuming a paused host stack is intended, not a lost supervisor.
                    None if current["state"] == "paused" else timestamp(),
                    deployment.instance,
                ),
            )
            claimed_lost_at = connection.execute(
                "SELECT supervisor_lost_at FROM deployment WHERE instance=?",
                (deployment.instance,),
            ).fetchone()[0]
        lease = ledger.create_lease(deployment.instance, owner, ttl, "supervisor recovery")
        payload = dict(
            recovery=True,
            job_id=job_id,
            supervisor_unit=supervisor_unit,
            instance=deployment.instance,
            rev=revision,
            owner=owner,
            ttl=ttl,
            unit_name=unit,
            lease_id=lease.id,
            previous_unit=previous_unit,
            supervisor_lost_at=claimed_lost_at,
            fixture=fixture_id,
            release=build_mode == "release",
        )
        try:
            launch(config, payload, unit)
        except Exception as error:
            ledger.degrade_stopped_deploy(
                deployment.instance,
                unit,
                f"recovery launch failed: {error}; next: cobox show {deployment.instance}",
            )
            ledger.release_lease(lease.id)
            raise
    if wait:
        while ledger.get_deployment(deployment.instance).state == "starting":
            provisioner.sleep(provisioner.poll_interval)
    return dict(
        action="recover",
        deployment=ledger.get_deployment(deployment.instance).as_dict(),
        lease=lease.as_dict(),
        target_revision=revision,
        recover_check=answer.raw,
    )


def run(provisioner, payload):
    ledger, config = provisioner.ledger, provisioner.config
    current = ledger.get_deployment(payload["instance"])
    adapter, answer = check(
        config,
        ledger,
        current,
        owner=payload["owner"],
        revision=payload["rev"],
        fixture_id=payload["fixture"],
        build_mode="release" if payload["release"] else "fastbuild",
        claimed=True,
        previous_unit=payload["previous_unit"],
        deploy_lease_id=payload["lease_id"],
    )
    job_id = payload["job_id"]
    unit = payload["supervisor_unit"]
    with ledger.database.transaction() as connection:
        changed = connection.execute(
            "UPDATE deployment SET "
            "unit_name=?,tilt_pid=NULL,tilt_attached=0 "
            "WHERE instance=? AND uid=? AND deploy_unit_name=? AND unit_name=?",
            (unit, current.instance, current.uid, payload["unit_name"], unit),
        ).rowcount
        if changed != 1:
            raise RecoveryRefused("recovery claim changed", f"cobox show {current.instance}")
    start_payload = dict(payload, job_id=job_id, uid=current.uid)
    start_env = (
        adapter.env
        | runtimes.for_deployment(current).start_environment(config, current)
        | adapter.start_environment(current)
    )
    if current.volumes:
        start_env.update(volume_env_vars(current.volumes))
    job = provisioner.job_submitter(
        ledger,
        config,
        job_class="build",
        owner=payload["owner"],
        argv=[sys.executable, "-P", "-m", "cobox.hangar.recovery", json.dumps(start_payload)],
        cwd=current.checkout_path,
        env=units.child_environment(start_env),
        deployment_instance=current.instance,
        detach=True,
        unit_name=unit,
        job_id=job_id,
    )
    state, reason = provisioner._wait_ready(current.instance, job.id)
    observed = ledger.get_deployment(current.instance)
    # A refused start can degrade this claim; discovery can complete it first.
    # Neither outcome gives this worker authority over a later lifecycle claim.
    # A worker that refused handed the supervisor record back to the unit it replaced.
    if (
        observed.uid == current.uid
        and observed.unit_name in {unit, payload["previous_unit"]} - {None}
        and observed.state in {"starting", "degraded", "ready"}
        and (
            observed.deploy_unit_name == payload["unit_name"]
            or (observed.state == "ready" and observed.deploy_unit_name is None)
        )
    ):
        if state != "ready" and ledger.get_job(job.id).state in {
            "succeeded",
            "failed",
            "cancelled",
        }:
            try:
                ready = provisioner.discovery.ready(observed)
            except AppContractError as error:
                ledger.note_adapter_unknown(
                    observed.instance,
                    error,
                    source=None if isinstance(error, AdapterUnknown) else "manifest",
                )
            else:
                ledger.record_app_ready(observed.instance, ready, preserve_failure=True)
                if ready.state == "ready":
                    state, reason = "ready", None
        ledger.set_deployment_state(current.instance, state, notes=reason, expected=observed)
        # Readiness clears no loss: attachment, observed outside recovery, does.
        supervisor.observe(ledger, ledger.get_deployment(current.instance))
    return dict(
        action="recover",
        deployment=ledger.get_deployment(current.instance).as_dict(),
        lease=ledger.get_lease(payload["lease_id"]).as_dict(),
        recover_check=answer.raw,
    )


def main():
    from cobox.core.config import load_config
    from cobox.core.db import Database
    from cobox.core.ledger import Ledger

    payload = json.loads(sys.argv[1])
    config = load_config()
    ledger = Ledger(Database(config.database_path), config=config)
    current = ledger.get_deployment(payload["instance"])
    job = ledger.get_job(payload["job_id"])
    if (
        current.uid != payload["uid"]
        or current.deploy_unit_name != payload["unit_name"]
        or current.unit_name != job.unit_name
        or job.state not in {"launching", "running"}
    ):
        raise RecoveryRefused(
            "deployment or recovery claim changed", f"cobox show {current.instance}"
        )
    adapter, answer = check(
        config,
        ledger,
        current,
        owner=payload["owner"],
        revision=payload["rev"],
        fixture_id=payload["fixture"],
        build_mode="release" if payload["release"] else "fastbuild",
        claimed=True,
        previous_unit=payload["previous_unit"],
        own_job=payload["job_id"],
        deploy_lease_id=payload.get("lease_id"),
    )
    # Last effect gate, in the admitted supervisor unit itself.
    stamp = units.read_stamp(current.unit_name)
    if stamp.missing:
        raise RecoveryRefused(
            "supervisor unit metadata is missing", f"cobox show {current.instance}"
        )
    ownership.check_deployment(
        stamp,
        config,
        current,
        "start",
        f"unit {current.unit_name}",
        ledger=ledger,
        tool="systemctl",
    )
    start_anchor(config, ledger, ledger.get_deployment(current.instance))
    config = load_config()
    ledger.config = config
    argv = adapter.start_argv(current.instance, release=payload["release"])
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        live = ledger.get_deployment(current.instance)
        job = ledger.get_job(payload["job_id"])
        if (
            live.uid != current.uid
            or live.unit_name != current.unit_name
            or live.deploy_unit_name != payload["unit_name"]
            or live.state != "starting"
            or job.state not in {"launching", "running"}
        ):
            raise RecoveryRefused("recovery claim changed", f"cobox show {current.instance}")
        if _is_protected(ledger, live, config):
            raise RecoveryRefused(
                _protected_reason(live),
                f"cobox show {shlex.quote(live.instance)}",
            )
        if held := holders(ledger, live, payload["owner"], own_job=job.id, connection=connection):
            raise RecoveryRefused(
                f"deployment held by {'; '.join(held)}", f"cobox show {current.instance}"
            )
        exec_env = (
            adapter.env
            | runtimes.for_deployment(live).start_environment(config, live)
            | adapter.start_environment(live)
        )
        if live.volumes:
            exec_env.update(volume_env_vars(live.volumes))
        # SQLite's descriptors close at exec. The writer fence lasts until start
        # begins, so a competing lease or lifecycle claim cannot slip through.
        os.execvpe(argv[0], argv, exec_env)


def entrypoint():
    try:
        main()
    except Exception as error:
        from cobox.core.config import load_config
        from cobox.core.db import Database
        from cobox.core.ledger import Ledger

        payload = json.loads(sys.argv[1])
        reason = str(error)
        if not isinstance(error, RecoveryRefused):
            reason = reason.replace("; next:", "; guidance:")
            reason += f"; next: cobox show {payload['instance']}"
        ledger = Ledger(Database(load_config().database_path), config=load_config())
        deployment = ledger.get_deployment(payload["instance"])
        job = ledger.get_job(payload["job_id"])
        if (
            deployment.uid == payload["uid"]
            and deployment.unit_name == job.unit_name
            and deployment.deploy_unit_name == payload["unit_name"]
        ):
            ledger.record_readiness_failure(
                deployment.instance, reason, degrade=True, expected=deployment
            )
        # The worker stops itself before it execs start, so it never supervised the stack.
        # Recording that as the job's stop reason keeps its end from reading as a lost
        # supervisor, whatever the deployment has become meanwhile.
        ledger.record_job_stop(job.id, f"recovery refused: {reason}")
        # It never became the supervisor, so the record goes back to the one it replaced,
        # with the loss the claim recorded: seeing this worker's unit running before it
        # refused was no attachment. The write needs no deploy_unit_name, which a heal
        # clears; a newer claim or a replaced deployment has another unit or uid.
        if "previous_unit" in payload:
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE deployment SET unit_name=?,"
                    "supervisor_lost_at=COALESCE(supervisor_lost_at,?) "
                    "WHERE instance=? AND uid=? AND unit_name=? "
                    "AND state IN ('starting','degraded','ready')",
                    (
                        payload["previous_unit"],
                        payload.get("supervisor_lost_at"),
                        payload["instance"],
                        payload["uid"],
                        job.unit_name,
                    ),
                )
        print(reason, file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(entrypoint())
