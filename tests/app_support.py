"""Test data for the consumer side of the app contract."""

import json
import os
import subprocess
from pathlib import Path
from uuid import uuid4

from cobox.fixtures.identity import IngestionIdentity
from cobox.fixtures.manager import FixtureRegistry


def git(repository, *args):
    return subprocess.run(
        ["git", "-C", str(repository), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def seed_fixture(config, ledger, revision, *, fixture_id="corpus-one", provenance="build"):
    registry = FixtureRegistry(ledger.database)
    artifacts = config.state_dir / "fixtures" / fixture_id
    artifacts.mkdir(parents=True, exist_ok=True)
    (artifacts / "state.json").write_text("{}")
    (artifacts / "contract-recipe.json").write_text(json.dumps({"timeouts": {"verify_s": 300}}))
    (artifacts / "receipt.json").write_text(
        json.dumps({"state_file": "state.json", "recipe": {"name": "corpus"}})
    )
    identity = IngestionIdentity(revision, "fake:abc", "MISSING", ("input.txt",))
    registry.claim("corpus", identity, artifacts, "build-one", provenance, fixture_id)
    registry.set_templates(fixture_id, {"product": "source", "audit": "audit"})
    return registry.ready(fixture_id, size_bytes=42)


def submit_running(
    ledger,
    config,
    *,
    job_class,
    owner,
    argv,
    cwd=None,
    env=None,
    deployment_instance=None,
    detach=False,
    job_id=None,
    unit_name=None,
    retarget=None,
    attempt_role="application",
    demand=None,
    priority=None,
    **_extra,
):
    job_id = job_id or uuid4().hex
    job = ledger.create_job(
        job_id,
        job_class,
        owner,
        argv,
        cwd=cwd,
        env_keys=list(env or {}),
        unit_name=unit_name or f"cobox-job-{job_id}",
        log_path=str(config.state_dir / f"{job_id}.log"),
        deployment_instance=deployment_instance,
        detach=detach,
        retarget=retarget,
        attempt_role=attempt_role,
        demand=demand,
        demand_source="explicit" if demand is not None else None,
        priority=priority,
    )
    ledger.mark_job_running(job.id)
    return ledger.get_job(job.id)


def qdrant_declaration(spec=None):
    return {
        "alias_prefix": "fake_sample_",
        "collections": [{"family": "docs", "spec": spec or {"vectors": {}, "payload_indexes": {}}}],
    }


def create_managed_deployment(ledger, instance, checkout_path, owner, **options):
    """Seed managed rows explicitly; production callers must supply describe answers."""
    import shutil
    from dataclasses import replace

    from cobox.hangar.app.runtime import in_checkout

    checkout = Path(checkout_path)
    test_namespaces = os.environ.get("TEST_NAMESPACES")
    if test_namespaces and checkout.resolve().is_relative_to(
        Path(test_namespaces).resolve().parent
    ):
        checkout.mkdir(parents=True, exist_ok=True)
        for name in ("cobox.yaml", "adapter.py"):
            shutil.copy2(Path(__file__).parent / "fixtures/fakeapp" / name, checkout / name)
    fixture_checkout = Path(__file__).parent / "fixtures/fakeapp"
    description = in_checkout(fixture_checkout).describe(instance)
    databases = dict(description.databases)
    for role in ("product", "lash"):
        if options.get(role + "_db"):
            databases[role] = options[role + "_db"]
    description = replace(description, databases=databases, ports={})
    options.setdefault("description", description)
    options.setdefault("app", "fakeapp")
    ledger.create_cobox_deployment(instance, checkout_path, owner, **options)
    seed_ownership(ledger, instance)
    if ledger.config is not None:
        from cobox.core import port_reservations

        port_reservations.require(ledger, ledger.config, instance)
    if options.get("fixture_id"):
        ledger.record_fixture_verification(instance, "ok", "seeded verified attachment")
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET configuration_default=1 WHERE instance=?", (instance,)
        )
    return ledger.get_deployment(instance)


def seed_ownership(ledger, instance, config=None):
    """Create fake namespace and fork stamps for a seeded managed stack."""

    from cobox.core import ownership
    from cobox.core.config import load_config

    config = config or ledger.config or load_config(create=False)
    deployment = ledger.get_deployment(instance)
    daemon = config.require_daemon_id()
    namespace = {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {
            "name": deployment.namespace,
            "labels": {
                ownership.DAEMON_LABEL: daemon,
                ownership.DEPLOYMENT_LABEL: deployment.uid,
            },
        },
    }
    if os.environ.get("TEST_NAMESPACES"):
        (Path(os.environ["TEST_NAMESPACES"]) / deployment.namespace).write_text(
            json.dumps(namespace)
        )
    if unit_map := os.environ.get("TEST_UNIT_STAMPS"):
        path = Path(unit_map)
        path.mkdir(parents=True, exist_ok=True)
        for unit in {deployment.unit_name, deployment.deploy_unit_name} - {None, ""}:
            pid = deployment.supervisor_pid or 0
            (path / f"{unit}.env").write_text(
                f"COBOX_DAEMON_ID={daemon} COBOX_DEPLOYMENT_UID={deployment.uid} MainPID={pid}\n"
            )
            (path / f"{unit}.status").write_text(
                f"LoadState=loaded\nActiveState=active\nMainPID={pid}\n"
            )
    checkout = Path(deployment.checkout_path)
    if not checkout.is_dir():
        return
    if not (checkout / ".git").exists():
        git(checkout, "init", "-q")
    git_dir = git(checkout, "rev-parse", "--absolute-git-dir")
    (Path(git_dir) / ownership.FORK_MARKER_NAME).write_text(
        json.dumps({"daemon": daemon, "deployment": deployment.uid, "instance": instance})
    )


def ownership_read(argv, ledger):
    """Resource reads for cluster fakes seeded with managed deployment stamps."""
    import subprocess

    from cobox.core import ownership

    if argv[:3] == ["git", "-C", argv[2]] and argv[3:] == ["rev-parse", "--absolute-git-dir"]:
        return subprocess.run(argv, capture_output=True, text=True)
    if argv[:3] == ["kubectl", "get", "namespace"]:
        rows = [row for row in ledger.list_deployments() if row["namespace"] == argv[3]]
        if not rows:
            return subprocess.CompletedProcess(argv, 1, "", "NotFound")
        row = rows[0]
        daemon = ledger.config.require_daemon_id() if ledger.config else "box"
        return subprocess.CompletedProcess(
            argv,
            0,
            json.dumps(
                {
                    "metadata": {
                        "labels": {
                            ownership.DAEMON_LABEL: daemon,
                            ownership.DEPLOYMENT_LABEL: row["uid"],
                        }
                    }
                }
            ),
            "",
        )
    if argv[:3] == ["systemctl", "--user", "show"] and "Environment" not in argv:
        rows = [
            row
            for row in ledger.list_deployments()
            if row["unit_name"] in argv or row["deploy_unit_name"] in argv
        ]
        output = (
            f"LoadState=loaded\nActiveState=active\nMainPID={rows[0]['tilt_pid'] or 0}"
            if rows
            else "LoadState=not-found"
        )
        return subprocess.CompletedProcess(argv, 0, output, "")
    if argv[:5] == ["systemctl", "--user", "show", "-p", "Environment"]:
        row = ledger.get_deployment("sample")
        daemon = ledger.config.require_daemon_id() if ledger.config else "box"
        return subprocess.CompletedProcess(
            argv, 0, f"COBOX_DAEMON_ID={daemon} COBOX_DEPLOYMENT_UID={row.uid}", ""
        )
