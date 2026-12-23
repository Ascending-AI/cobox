from __future__ import annotations

import json
import logging
import os
import select
import shlex
import shutil
import signal
import subprocess
import tempfile
import time
import uuid
from collections.abc import Callable
from contextlib import suppress
from dataclasses import replace
from pathlib import Path

from cobox.core import attempts, fork_call, infra, ownership, runtimes, shell, units
from cobox.core.config import Config
from cobox.core.ledger import (
    INSTANCE_RE,
    Ledger,
    LedgerError,
    checkout_in_use,
    fork_intent_in_flight,
    placement_failed,
)
from cobox.core.models import (
    Deployment,
    Job,
    parse_duration,
    retarget_recovery_advice,
    target_shape_known,
)
from cobox.core.refusals import Refusal
from cobox.fixtures.api import (
    FixtureError,
    FixtureRegistry,
    IdentityResolver,
    IngestionIdentity,
    QdrantFixtureError,
    QdrantUnavailableError,
    ReceiptStore,
    attach_qdrant,
    clone_fixture_databases,
    clone_fixture_volume,
    create_deployment_volume,
    detach_qdrant,
    drop_clone_databases,
    drop_deployment_volumes,
    for_deployment,
    qdrant_client_for_instance,
    qdrant_shared_client,
    read_fixture_recipe,
    record_verification_success,
    require_same_stores,
    validate_qdrant_attach,
    verify_qdrant_attachment,
    volume_env_vars,
)
from cobox.hangar import (
    fork_tools,
    lifecycle,
    qdrant_memory,
    tombstones,
    unclaimed,
)
from cobox.hangar.app import (
    AdapterUnknown,
    AppContractError,
    UnsupportedCapability,
    read_manifest,
    read_manifest_at,
)
from cobox.hangar.app.adapter import failure_tail
from cobox.hangar.app.runtime import (
    check_ports,
    describe_and_reserve_ports,
    in_checkout,
    legacy_reason,
    never_described,
    require_managed,
    unstarted_destroy_refusal,
)
from cobox.hangar.discovery import Discovery
from cobox.hangar.readiness import wait_ready
from cobox.hangar.resume import (
    READINESS_POLL_SECONDS,
    ResumeError,
    resume_deployment,
)
from cobox.tower.api import JobError, submit_job

CHECKED_COMMAND_TIMEOUT_SECONDS = 120


class ProvisionError(RuntimeError):
    def __init__(self, *args, returncode: int | None = None):
        super().__init__(*args)
        # A checked command's exit status: negative when a signal killed it.
        self.returncode = returncode


class ProvisionRefused(Refusal, ProvisionError):
    pass


class AttachMismatch(FixtureError):
    pass


class Provisioner:
    def __init__(
        self,
        config: Config,
        ledger: Ledger,
        discovery: Discovery,
        *,
        secrets_source: Path | None = None,
        readiness_timeout: float | None = None,
        poll_interval: float = READINESS_POLL_SECONDS,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        job_submitter: Callable[..., Job] | None = None,
        fixture_registry: FixtureRegistry | None = None,
        identity_resolver: IdentityResolver | None = None,
        receipt_store: ReceiptStore | None = None,
    ):
        self.config = config
        self.ledger = ledger
        ownership.lock_identity(config, ledger.database)
        self.ledger.config = config
        self.discovery = discovery
        self.discovery.ledger = ledger
        self.secrets_source = secrets_source or config.secrets_source
        self._secrets_override = secrets_source
        self.readiness_timeout = (
            parse_duration(config.readiness.ceiling).total_seconds()
            if readiness_timeout is None
            else readiness_timeout
        )
        self.poll_interval = poll_interval
        self.monotonic = monotonic
        self.sleep = sleep
        self.job_submitter = job_submitter or submit_job
        self.fixture_registry = fixture_registry or FixtureRegistry(ledger.database, config=config)
        self.identity_resolver = identity_resolver or IdentityResolver(config.state_dir)
        self.receipt_store = receipt_store or ReceiptStore(ledger.database)

    @staticmethod
    def _checked(
        argv: list[str],
        *,
        cwd: Path | None = None,
        timeout: float = CHECKED_COMMAND_TIMEOUT_SECONDS,
        fork_intent=None,
    ) -> str:
        return Provisioner._checked_result(
            argv, cwd=cwd, timeout=timeout, fork_intent=fork_intent
        ).stdout.strip()

    @staticmethod
    def _checked_result(
        argv: list[str],
        *,
        cwd: Path | None = None,
        timeout: float = CHECKED_COMMAND_TIMEOUT_SECONDS,
        fork_intent=None,
    ) -> subprocess.CompletedProcess[str]:
        result = (
            fork_call.run(argv, ledger=fork_intent[0], intent=fork_intent[1], timeout=timeout)
            if fork_intent
            else shell.run(argv, cwd=cwd, timeout=timeout)
        )
        if result.returncode != 0:
            message = result.stderr.strip() or result.stdout.strip() or "command failed"
            raise ProvisionError(f"{' '.join(argv[:3])}: {message}", returncode=result.returncode)
        return result

    def app_for(self, manifest):
        """The app's entry in the box config, refused before any side effect when it has none."""
        try:
            return infra.app_entry(self.config, manifest.app)
        except infra.UnboundApp as error:
            raise ProvisionError(str(error)) from error

    def default_source(self) -> Path:
        """The only configured app's repository, for a request that names no source."""
        try:
            repository = infra.default_app(self.config).repository
        except infra.UnboundApp as error:
            raise ProvisionError(str(error)) from error
        return Path(repository or ".")

    def runtime_for(self, manifest):
        """The app's stack runtime, refused before any side effect when this box cannot run it."""
        stack = runtimes.for_runtime(manifest.runtime)
        if reason := stack.unavailable(self.config):
            raise ProvisionError(f"app {manifest.app} {reason}")
        return stack

    @attempts.timed_step
    def _fork_checkout(self, instance: str, app: str) -> Path:
        uid = self._starting_uid(instance) or uuid.uuid4().hex
        stamp = dict(
            daemon=self.config.require_daemon_id(), deployment=uid, instance=instance, created=True
        )
        stamped = fork_tools.capabilities(self.config.fork_tool)
        try:
            argv = fork_tools.create_argv(self.config, app, instance, stamp=stamp, stamped=stamped)
        except (ValueError, RuntimeError) as error:
            raise ProvisionError(str(error)) from error
        intent = self.ledger.record_fork_intent(
            instance, app, self.config.fork_tool, deployment_uid=uid, gated=True
        )
        try:
            output = self._checked(argv, timeout=300, fork_intent=(self.ledger, intent))
        except subprocess.TimeoutExpired as error:
            self.ledger.release_fork_intent(intent)
            raise ProvisionError(
                f"{self.config.fork_tool} fork {app} {instance} timed out after {error.timeout}s; "
                "fork intent kept; next: cobox gc --dry-run"
            ) from error
        except BaseException as error:
            self.ledger.release_fork_intent(intent)
            # An unstamped tool's ordinary failure reports no creation. Signals, timeouts
            # and calls with surviving group members still have an unknown outcome.
            if (
                not stamped
                and isinstance(error, ProvisionError)
                and error.returncode is not None
                and error.returncode > 0
                and not fork_intent_in_flight(self.ledger.get_fork_intent(intent))
            ):
                self.ledger.clear_fork_intent(intent)
            raise
        lines = [line.strip() for line in output.splitlines() if line.strip()]
        checkout = Path(lines[-1]) if lines else None
        if checkout is None or not checkout.is_absolute() or not checkout.is_dir():
            # A fork may exist where cobox cannot find it; GC reports the call from now on.
            self.ledger.release_fork_intent(intent)
            printed = lines[-1] if lines else "nothing"
            raise ProvisionError(
                f"{self.config.fork_tool} fork printed {printed!r}, not an existing checkout path; "
                "ownership cannot be read; inspect the fork by hand"
            )
        try:
            if stamped:
                ownership.check(
                    ownership.read_fork(checkout, legacy_names=self.config.legacy_fork_stamp_names),
                    stamp,
                    "record",
                    f"fork {checkout}",
                    instance=instance,
                    tool="git",
                    ledger=self.ledger,
                )
            self.ledger.record_fork_result(intent, checkout)
        except BaseException:
            self.ledger.release_fork_intent(intent)
            raise
        return checkout

    def _starting_uid(self, instance: str) -> str | None:
        try:
            row = self.ledger.get_deployment(instance)
        except LedgerError:
            return None
        return row.uid if row.state == "starting" and not row.namespace else None

    def _remove_fork(self, instance: str, app: str, *, expected: Deployment | None = None) -> None:
        deployment = self.ledger.get_deployment(instance)
        if expected is not None:
            if deployment.uid != expected.uid or deployment.state != expected.state:
                raise ProvisionError("deployment incarnation changed before fork removal")
            self._check_destroy_protection(deployment)
        if not Path(deployment.checkout_path).exists():
            return
        fork_tools.remove(self.config, self.ledger, replace(deployment, app=app), self._checked)

    def prepare_supplied_checkout(self, instance, checkout):
        """Refuse unresolved forks before claiming a checkout or releasing its old marker."""
        fork_tools.require_checkout_available(self.config, self.ledger, checkout)
        try:
            previous = self.ledger.get_deployment(instance)
        except LedgerError:
            return
        if (
            previous.state == "gone"
            and not previous.fork_created
            and previous.checkout_path
            and Path(previous.checkout_path).resolve() == Path(checkout).resolve()
        ):
            ownership.remove_fork_marker(self.config, previous, ledger=self.ledger)

    @attempts.timed_step
    def _prepare_checkout(self, checkout: Path, revision: str, source: Path | None) -> None:
        if not checkout.is_dir():
            raise ProvisionError(f"checkout does not exist: {checkout}")
        status = self._checked(["git", "-C", str(checkout), "status", "--porcelain"])
        if status:
            raise ProvisionError(f"checkout is dirty: {checkout}")
        if (
            source is None
            or shell.run(
                ["git", "-C", str(checkout), "remote", "get-url", "origin"], timeout=30
            ).returncode
            == 0
        ):
            self._checked(["git", "-C", str(checkout), "fetch", "origin"], timeout=300)
        if source is not None:
            self._checked(["git", "-C", str(checkout), "fetch", str(source), revision], timeout=300)
            checkout_revision = "FETCH_HEAD"
        else:
            checkout_revision = revision
        # A caller's checkout already at the target keeps its branch instead of detaching.
        target = shell.run(
            [
                "git",
                "-C",
                str(checkout),
                "rev-parse",
                "--verify",
                "--quiet",
                f"{checkout_revision}^{{commit}}",
            ],
            timeout=30,
        )
        head = self._checked(["git", "-C", str(checkout), "rev-parse", "HEAD"])
        if target.returncode != 0 or target.stdout.strip() != head:
            candidates = [
                self.ledger.get_deployment(row["instance"])
                for row in self.ledger.list_deployments()
                if row["state"] != "gone"
                and row["checkout_path"]
                and Path(row["checkout_path"]).resolve() == checkout.resolve()
            ]
            if len(candidates) != 1:
                raise ownership.NotOwned(
                    f"refusing checkout {checkout}: no unique deployment anchor"
                )
            ownership.check_fork(self.config, candidates[0], "checkout", ledger=self.ledger)
            self._checked(["git", "-C", str(checkout), "checkout", checkout_revision], timeout=120)

    @staticmethod
    @attempts.timed_step
    def _deploy_metadata(
        checkout: Path, head_commit: str, revision: str, source: Path | None
    ) -> tuple[str | None, bool | None, int | None]:
        def read(argv: list[str], repository: Path) -> str | None:
            try:
                result = shell.run(argv, cwd=repository, timeout=30)
                return result.stdout.strip() if result.returncode == 0 else None
            except (OSError, subprocess.SubprocessError):
                return None

        branch = read(["git", "branch", "--show-current"], checkout) or None
        repository = source or checkout
        if branch is None:
            refs = read(
                [
                    "git",
                    "for-each-ref",
                    f"--points-at={head_commit}",
                    "--format=%(refname)",
                    "refs/heads",
                    "refs/remotes",
                ],
                repository,
            )
            local = [
                ref.removeprefix("refs/heads/")
                for ref in (refs or "").splitlines()
                if ref.startswith("refs/heads/")
            ]
            remote = [
                ref.split("/", 3)[-1]
                for ref in (refs or "").splitlines()
                if ref.startswith("refs/remotes/") and not ref.endswith("/HEAD")
            ]
            requested = revision.removeprefix("refs/heads/").removeprefix("refs/remotes/")
            requested = requested.removeprefix("origin/")
            current = read(["git", "branch", "--show-current"], repository)
            if requested in local or requested in remote:
                branch = requested
            elif current in local:
                branch = current
            elif len(set(local or remote)) == 1:
                branch = (local or remote)[0]
        remotes = read(
            ["git", "branch", "--remotes", "--contains", head_commit, "--format=%(refname)"],
            checkout,
        )
        pushed = bool(remotes) if remotes is not None else None
        argv = (
            [
                "gh",
                "pr",
                "list",
                "--head",
                branch,
                "--state",
                "all",
                "--json",
                "number",
                "--limit",
                "1",
            ]
            if branch
            else ["gh", "api", f"repos/{{owner}}/{{repo}}/commits/{head_commit}/pulls"]
        )
        pr_number = None
        try:
            pulls = json.loads(read(argv, repository) or "[]")
            if pulls:
                number = pulls[0]["number"]
                if isinstance(number, int) and not isinstance(number, bool) and number > 0:
                    pr_number = number
        except (ValueError, KeyError, TypeError, IndexError):
            pass
        return branch, pushed, pr_number

    @attempts.timed_step
    def _copy_secrets(self, checkout: Path) -> None:
        manifest = read_manifest(checkout)
        secrets = manifest.secrets
        if secrets is None:
            return
        destination = checkout / secrets
        if destination.exists():
            return
        # Each app's entry names its own secrets file; a caller's explicit file wins.
        source = self._secrets_override or (
            self.app_for(manifest).secrets_source if self.config.apps else self.secrets_source
        )
        if source is None or not source.is_file():
            raise ProvisionError(f"secrets file does not exist: {source}")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)

    @attempts.timed_step
    def _copy_fixture_artifacts(self, fixture_id, instance, checkout):
        fixture = self.fixture_registry.get(fixture_id)
        if not fixture.artifacts_dir or not Path(fixture.artifacts_dir).is_dir():
            raise ProvisionError(f"fixture {fixture_id!r} has no artifacts directory")
        source = Path(fixture.artifacts_dir)
        destination = self.config.state_dir / "deployments" / instance / "fixture"
        shutil.copytree(
            source,
            destination,
            dirs_exist_ok=True,
            ignore=shutil.ignore_patterns("qdrant-*.snapshot"),
        )
        answer = in_checkout(checkout, self.config).fixture_attach_state(instance, destination)
        state_path = Path(answer.state_file).resolve()
        (state_path.parent / "cobox-fixture.json").write_text(json.dumps(fixture.as_dict()) + "\n")
        return str(state_path)

    @attempts.timed_step
    def _restore_app_stores(self, adapter, instance):
        from cobox.fixtures.api import APP_STORES_TIMEOUT

        directory = self.config.state_dir / "deployments" / instance / "fixture"
        answer = adapter.fixture_restore(instance, directory, timeout=APP_STORES_TIMEOUT)
        if not answer.ok:
            raise ProvisionError(f"fixture restore failed: {answer.reason or 'no reason given'}")

    @attempts.timed_step
    def _verify_fixture_readiness(
        self,
        fixture_id,
        checkout,
        instance,
        target_identity,
        *unused,
        force_verify=False,
        expected=None,
    ):
        deployment = expected or self.ledger.get_deployment(instance)
        fixture = self.fixture_registry.get(fixture_id)
        sources = self.ledger.get_deployment(instance).adapter_unknown_sources
        if set(sources) - {
            "fixture verify",
            "fixture check-attached",
            "fixture recipe",
        }:
            raise QdrantUnavailableError(
                "unresolved adapter evidence prevents fixture verification"
            )
        checks = {}
        if deployment.qdrant:
            with qdrant_client_for_instance(
                instance, config=self.config, checkout=checkout
            ) as client:
                checks = verify_qdrant_attachment(
                    client,
                    fixture_id,
                    instance,
                    Path(fixture.artifacts_dir),
                    qdrant=deployment.qdrant,
                )
        self._verify_attached_fixture(
            fixture_id,
            checkout,
            instance,
            target_identity,
            force_verify=force_verify,
            expected=deployment,
        )
        record_verification_success(self.ledger, deployment, checks)

    @attempts.timed_step
    def _verify_attached_fixture(
        self,
        fixture_id,
        checkout,
        instance,
        target_identity,
        *unused,
        force_verify=False,
        expected=None,
    ):
        expected = expected or self.ledger.get_deployment(instance)
        fixture = self.fixture_registry.get(fixture_id)
        adapter = in_checkout(checkout, self.config, target_identity.rev)
        answer = adapter.fixture_check_attached(instance, Path(fixture.artifacts_dir))
        details = {"target_rev": target_identity.rev, "attach_checks": answer.checks}
        known_identity = not target_identity.identity.startswith("unknown:")

        def record(result, evidence):
            if result == "ok" and self.ledger.get_deployment(instance).adapter_unknown:
                raise QdrantUnavailableError(
                    "unresolved adapter evidence prevents a verification receipt"
                )
            if known_identity:
                return self.receipt_store.put(
                    fixture_id,
                    target_identity.migrations_tree,
                    target_identity.identity,
                    result,
                    evidence,
                )
            return None

        self.ledger.clear_adapter_unknown(instance, "fixture check-attached")
        if answer.status == "failed":
            record("failed", {**details, "error": answer.reason})
            self.ledger.record_fixture_verification(
                instance, "failed", answer.reason or "attach checks failed", expected=expected
            )
            raise ProvisionError(
                (answer.reason or "fixture check-attached failed")
                + failure_tail(answer.stderr_tail)
            )
        if answer.status == "unchecked":
            self.ledger.append_event(
                "fixture.verify.unchecked", instance, answer.reason or "evidence unavailable"
            )
        force_verify = force_verify or bool(
            set(self.ledger.get_deployment(instance).adapter_unknown_sources)
            & {"fixture verify", "fixture recipe"}
        )
        prior = (
            self.receipt_store.get(
                fixture_id, target_identity.migrations_tree, target_identity.identity
            )
            if known_identity
            else None
        )
        native = (
            known_identity
            and target_identity.migrations_tree == fixture.migrations_tree
            and fixture.provenance != "capture"
        )
        if not force_verify and (native or (prior and prior.result == "ok")):
            details["verification"] = "native" if native else prior.details.get("verification")
        else:
            artifacts = self.config.state_dir / "deployments" / instance / "fixture"
            frozen = read_fixture_recipe(
                fixture,
                checkout,
                target_identity.rev,
                self.config,
                timeout_keys=("verify_s",),
                require_metadata=False,
            )
            timeout = frozen["timeouts"]["verify_s"]
            self.ledger.clear_adapter_unknown(instance, "fixture recipe")
            result = adapter.fixture_verify(instance, artifacts, timeout=timeout)
            self.ledger.clear_adapter_unknown(instance, "fixture verify")
            details["verification"] = result.details
            if not result.ok:
                record("failed", details)
                self.ledger.record_fixture_verification(
                    instance, "failed", result.reason or "verification failed", expected=expected
                )
                raise ProvisionError(
                    (result.reason or "fixture verify failed") + failure_tail(result.stderr_tail)
                )
        return record("ok", details)

    @attempts.timed_step
    def verify_fixture(self, instance):
        instance = self.ledger.resolve_instance(instance)
        with lifecycle.deployment_lock(self.config, instance):
            deployment = self.ledger.get_deployment(instance)
            require_managed(deployment)
            if deployment.state not in {"ready", "degraded"}:
                raise ProvisionError(
                    f"deployment {instance!r} is {deployment.state}, not ready or degraded"
                )
            if not deployment.fixture_id or not deployment.fixture_state_path:
                raise ProvisionError(f"deployment {instance!r} has no fixture")
            if not deployment.checkout_revision:
                raise ProvisionError(f"deployment {instance!r} has no checkout revision")
            if not deployment.databases or not all(deployment.databases.values()):
                raise ProvisionError(
                    f"deployment {instance!r} has no recorded database names; "
                    "next: declare databases in describe or deploy without --fixture/--recipe"
                )
            if not target_shape_known(
                deployment.target_identity, deployment.target_migrations_tree
            ):
                raise ProvisionError(
                    "deployment has no recorded target shape; "
                    + retarget_recovery_advice(instance, deployment.revision, deployment.fixture_id)
                )
            identity = IngestionIdentity(
                deployment.checkout_revision,
                deployment.target_identity,
                deployment.target_migrations_tree,
            )
            try:
                if "ready" in deployment.adapter_unknown_sources:
                    answer = self.discovery.ready(deployment)
                    self.ledger.record_app_ready(instance, answer)
                    if answer.state != "ready":
                        raise ProvisionError(answer.reason or "app is not ready")
                self._verify_fixture_readiness(
                    deployment.fixture_id,
                    Path(deployment.checkout_path),
                    instance,
                    identity,
                    force_verify=True,
                    expected=deployment,
                )
            except AdapterUnknown as error:
                self.ledger.note_adapter_unknown(instance, error)
                raise ProvisionError(str(error)) from error
            except QdrantUnavailableError as error:
                raise ProvisionError(f"Qdrant unavailable: {error}") from error
            except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as error:
                self.ledger.record_fixture_verification(
                    instance, "failed", str(error), expected=deployment
                )
                raise ProvisionError(str(error)) from error
            current = self.ledger.get_deployment(instance)
            if (
                deployment.state == "degraded"
                and current.state == "degraded"
                and current.fixture_id == deployment.fixture_id
                and current.checkout_revision == deployment.checkout_revision
                and current.target_identity == deployment.target_identity
                and current.target_migrations_tree == deployment.target_migrations_tree
            ):
                self.ledger.set_deployment_state(
                    instance, "ready", expected=current, notes="fixture verified"
                )
            receipt = (
                self.receipt_store.get(
                    deployment.fixture_id, identity.migrations_tree, identity.identity
                )
                if not identity.identity.startswith("unknown:")
                else None
            )
            return {
                "deployment": self.ledger.get_deployment(instance).as_dict(),
                "receipt": receipt.as_dict() if receipt is not None else None,
            }

    @attempts.timed_step
    def _wait_ready(self, instance: str, job_id: str) -> tuple[str, str | None]:
        return wait_ready(
            self.config,
            self.ledger,
            self.discovery,
            instance,
            job_id=job_id,
            ceiling=self.readiness_timeout,
            poll_interval=self.poll_interval,
            monotonic=self.monotonic,
            sleep=self.sleep,
        )

    @attempts.timed_step
    def fixture_reuse_decision(self, *, revision: str, source: Path, **options) -> dict:
        from cobox.hangar.reuse import decide_reuse

        if options.get("instance"):
            options["instance"] = self.ledger.resolve_instance(options["instance"])
        return decide_reuse(
            registry=self.fixture_registry,
            resolver=self.identity_resolver,
            ledger=self.ledger,
            config=self.config,
            source=source,
            revision=revision,
            **options,
        )

    @attempts.timed_step
    def reuse_fixture_deployment(
        self,
        decision: dict,
        *,
        revision: str,
        source: Path,
        owner: str,
        ttl: str,
        wait: bool = True,
        named: bool = False,
    ) -> dict | None:
        from cobox.hangar.retarget import schedule_retarget
        from cobox.hangar.reuse import ReuseBlocked

        revision = decision.get("fixture_drift", {}).get("target_revision") or revision
        placements = getattr(decision, "placements", None)
        if placements is None:
            placements = [decision] if decision.get("deployment") else []
        for placement in placements:
            current = placement["deployment"]
            action = placement["action"]
            lease = None
            try:
                if action == "resume":
                    updated = self.ledger.get_deployment(current["instance"])
                    if updated.state != "paused" or any(
                        getattr(updated, field) != current[field]
                        for field in (
                            "revision",
                            "fixture_id",
                            "configuration_fingerprint",
                            "build_mode",
                        )
                    ):
                        attempts.reuse_candidate(current, "resume", "changed")
                        continue
                    if not wait:
                        result = lifecycle.schedule(
                            self.config,
                            self.ledger,
                            "resume",
                            current["instance"],
                            options={"owner": owner, "ttl": ttl, "require_default": True},
                        ) | {"deployment": updated.as_dict()}
                    else:
                        result = resume_deployment(
                            self.config,
                            self.ledger,
                            current["instance"],
                            discovery=self.discovery,
                            readiness_timeout=self.readiness_timeout,
                            poll_interval=self.poll_interval,
                            monotonic=self.monotonic,
                            sleep=self.sleep,
                            owner=owner,
                            ttl=ttl,
                            require_default=True,
                        )
                elif action == "share":
                    lease = qdrant_memory.lease_deployment(
                        self.config,
                        self.ledger,
                        current["instance"],
                        owner,
                        ttl,
                        "shared deployment",
                    )
                    updated = self.ledger.get_deployment(current["instance"])
                    if (
                        updated.state != "ready"
                        or updated.legacy
                        or updated.adapter_unknown
                        or updated.configuration_default is not True
                        or updated.fixture_verification != "ok"
                    ) or any(
                        getattr(updated, field) != current[field]
                        for field in (
                            "revision",
                            "fixture_id",
                            "configuration_fingerprint",
                            "build_mode",
                        )
                    ):
                        self.ledger.release_lease(lease.id)
                        attempts.reuse_candidate(current, "share", "changed")
                        continue
                    result = {"deployment": updated.as_dict(), "lease": lease.as_dict()}
                    attempts.selected_ready(updated)
                elif action == "recover":
                    from cobox.hangar.recovery import schedule

                    result = schedule(
                        self,
                        self.ledger.get_deployment(current["instance"]),
                        revision=revision,
                        fixture_id=current["fixture_id"],
                        build_mode=current["build_mode"],
                        owner=owner,
                        ttl=ttl,
                        wait=wait,
                    )
                elif action == "retarget":
                    result = schedule_retarget(
                        self,
                        current["instance"],
                        revision=revision,
                        source=source,
                        owner=owner,
                        ttl=ttl,
                        wait=wait,
                        named=named,
                        decision=dict(
                            decision,
                            retarget_check=placement.get("retarget_check"),
                            deployment=current,
                            action=action,
                            fixture_drift=for_deployment(
                                decision["fixture_drift"], current["instance"], action=action
                            ),
                        ),
                    )
                    if result is None:
                        attempts.reuse_candidate(
                            current, "retarget", "claim_refused", contention_cause="claim_race"
                        )
                        continue
                else:
                    attempts.reuse_candidate(current, action, "unsupported_action")
                    continue
            except (
                LedgerError,
                ResumeError,
                lifecycle.OperationError,
                QdrantFixtureError,
            ):
                attempts.reuse_candidate(current, action, "lease_refused")
                if lease is not None:
                    with suppress(LedgerError):
                        self.ledger.release_lease(lease.id)
                continue
            if action in {"share", "resume"} and not result.get("operation"):
                if result["deployment"]["revision"] != revision:
                    self.ledger.release_lease(result["lease"]["id"])
                    raise ProvisionError(
                        f"deployment {current['instance']} did not reach target revision {revision}"
                    )
                self.ledger.append_event(
                    "deployment.shared",
                    current["instance"],
                    f"shared fixture {decision['fixture']['id']}",
                )
            result = result | {
                "fixture": decision["fixture"],
                "blockers": [],
                "fixture_drift": for_deployment(
                    decision["fixture_drift"], current["instance"], action=action
                ),
                "action": action,
                "target_revision": revision,
            }
            self.record_fixture_drift(result)
            return result
        blockers = getattr(decision, "attach_blockers", [])
        if blockers:
            raise ReuseBlocked(
                dict(
                    decision,
                    action="blocked",
                    deployment=None,
                    blockers=blockers,
                    build_command=getattr(decision, "build_command", None),
                )
            )
        return None

    def record_fixture_drift(self, result: dict) -> None:
        """Pass cobox's report to eval manifests alongside their cloned state."""
        temporary = None
        try:
            deployment = result["deployment"]
            path = deployment.get("fixture_state_path")
            if not (
                path
                and Path(path).is_absolute()
                and Path(path).is_file()
                and deployment["state"] == "ready"
                and deployment["revision"] == result.get("target_revision")
            ):
                return
            target = Path(path).with_name("cobox-deploy.json")
            with tempfile.NamedTemporaryFile(mode="w", dir=target.parent, delete=False) as stream:
                temporary = Path(stream.name)
                json.dump(
                    {
                        "fixture_id": deployment["fixture_id"],
                        "target_revision": deployment["revision"],
                        "fixture_drift": result.get("fixture_drift"),
                    },
                    stream,
                    sort_keys=True,
                )
                stream.write("\n")
            temporary.replace(target)
        except Exception as error:
            logging.getLogger(__name__).warning(
                "Could not record deployment fixture drift: %s", error
            )
        finally:
            if temporary is not None:
                with suppress(OSError):
                    temporary.unlink(missing_ok=True)

    @attempts.timed_step
    def choose_fixture_deployment(
        self, *, fixture_id: str, revision: str, owner: str, ttl: str, source: Path
    ) -> dict | None:
        return self.choose_deployment(
            fixture_id=fixture_id,
            revision=revision,
            owner=owner,
            ttl=ttl,
            source=source,
        )

    @attempts.timed_step
    @attempts.reuse_walk
    def choose_deployment(
        self,
        *,
        fixture_id: str | None,
        revision: str,
        owner: str,
        ttl: str,
        source: Path,
        allow_retarget: bool = True,
        instance: str | None = None,
        release: bool = False,
        wait: bool = True,
    ) -> dict | None:
        """Share, resume, then try idle attached forks in least recently used order."""
        parse_duration(ttl)
        if fixture_id is not None:
            decision = self.fixture_reuse_decision(
                fixture_id=fixture_id,
                revision=revision,
                source=source,
                release=release,
                allow_retarget=allow_retarget,
                instance=instance,
                owner=owner,
            )
            return self.reuse_fixture_deployment(
                decision,
                revision=revision,
                source=source,
                owner=owner,
                ttl=ttl,
                wait=wait,
                named=instance is not None,
            )
        resolved = self._checked(["git", "-C", str(source), "rev-parse", revision])
        manifest = read_manifest_at(source, resolved)
        # The single-app form has one store of each kind, so only app entries can differ.
        bound = infra.store_names(self.app_for(manifest)) if self.config.apps else None
        build_mode = "release" if release else "fastbuild"

        def on_bound_stores(current: Deployment) -> bool:
            return bound is None or infra.same_stores(self.config, current, bound)

        protected_candidates = ()

        def matches(current: Deployment, *, configuration: bool = True) -> bool:
            nonlocal protected_candidates
            return (
                current.kind == "cobox"
                and current.revision == resolved
                and current.build_mode == build_mode
                and not current.legacy
                and not current.adapter_unknown
                and (not configuration or current.configuration_default is True)
                and current.fixture_id == fixture_id
                and on_bound_stores(current)
                and not current.protected
                and current.instance
                not in (
                    protected_candidates := self.ledger.protected_instances(self.config.protected)
                )
                and (
                    fixture_id is None
                    or self.ledger.fixture_receipt_state(
                        fixture_id,
                        current.target_migrations_tree,
                        current.target_identity,
                        current.state,
                    )
                    in {"native", "ok"}
                )
            )

        candidates = [
            item
            for item in self.ledger.list_deployments()
            if instance is None or item["instance"] == instance
        ]
        for state in ("ready", "degraded", "paused"):
            for item in candidates:
                current = self.ledger.get_deployment(item["instance"])
                if (
                    current.state != state
                    or not matches(current, configuration=False)
                    or (state == "degraded" and not placement_failed(current.as_dict()))
                ):
                    if current.state == state:
                        with attempts.recording():
                            code = next(
                                code
                                for code, refused in (
                                    ("kind", current.kind != "cobox"),
                                    ("revision", current.revision != resolved),
                                    ("build_mode", current.build_mode != build_mode),
                                    ("legacy", current.legacy),
                                    ("adapter_unknown", current.adapter_unknown),
                                    ("fixture", current.fixture_id != fixture_id),
                                    ("stores", not on_bound_stores(current)),
                                    (
                                        "protected",
                                        current.protected
                                        or current.instance in protected_candidates,
                                    ),
                                    ("unverified_receipt", fixture_id is not None),
                                    ("placement_failed", True),
                                )
                                if refused
                            )
                            attempts.reuse_candidate(
                                current,
                                "resume" if state == "paused" else "share",
                                code,
                                relevant=current.kind == "cobox"
                                and current.revision == resolved
                                and current.build_mode == build_mode
                                and current.fixture_id == fixture_id,
                            )
                    continue
                if state != "paused":
                    try:
                        observed = in_checkout(
                            current.checkout_path, self.config, current.revision
                        ).ready(current.instance)
                    except AppContractError as error:
                        attempts.reuse_candidate(current, "share", "adapter_unknown")
                        self.ledger.note_adapter_unknown(current.instance, error)
                        continue
                    self.ledger.record_app_ready(current.instance, observed)
                    current = self.ledger.get_deployment(current.instance)
                    if observed.state != "ready":
                        attempts.reuse_candidate(current, "share", "not_ready")
                        continue
                if not matches(current):
                    attempts.reuse_candidate(
                        current, "resume" if state == "paused" else "share", "configuration"
                    )
                    self.ledger.append_event(
                        "deployment.configuration_skipped",
                        current.instance,
                        json.dumps(
                            dict(
                                target_revision=resolved,
                                action="resume" if state == "paused" else "share",
                                configuration_fingerprint=current.configuration_fingerprint,
                                configuration_default=current.configuration_default,
                                reason="deployment configuration does not match target defaults",
                            ),
                            sort_keys=True,
                        ),
                    )
                    continue
                if state == "paused":
                    record = self.ledger.pause_record(current.instance)
                    if not record or not record["completed_at"]:
                        attempts.reuse_candidate(current, "resume", "pause_incomplete")
                        continue
                    attempts.reuse_candidate(current, "resume")
                    try:
                        if not wait:
                            return lifecycle.schedule(
                                self.config,
                                self.ledger,
                                "resume",
                                current.instance,
                                options={"owner": owner, "ttl": ttl, "require_default": True},
                            ) | {"deployment": current.as_dict(), "action": "resume"}
                        return resume_deployment(
                            self.config,
                            self.ledger,
                            current.instance,
                            discovery=self.discovery,
                            readiness_timeout=self.readiness_timeout,
                            poll_interval=self.poll_interval,
                            monotonic=self.monotonic,
                            sleep=self.sleep,
                            owner=owner,
                            ttl=ttl,
                            require_default=True,
                        )
                    except ResumeError as error:
                        raise ProvisionError(str(error)) from error
                try:
                    lease = qdrant_memory.lease_deployment(
                        self.config, self.ledger, current.instance, owner, ttl, "shared deployment"
                    )
                except LedgerError:
                    attempts.reuse_candidate(current, "share", "lease_refused")
                    continue
                except QdrantFixtureError as error:
                    raise ProvisionError(str(error)) from error
                current = self.ledger.get_deployment(current.instance)
                if current.state != "ready" or not matches(current):
                    attempts.reuse_candidate(current, "share", "changed")
                    self.ledger.release_lease(lease.id)
                    continue
                attempts.reuse_candidate(current, "share")
                attempts.selected_ready(current)
                self.ledger.append_event(
                    "deployment.shared",
                    current.instance,
                    f"shared fixture {fixture_id}",
                )
                return {
                    "deployment": current.as_dict(),
                    "lease": lease.as_dict(),
                    "action": "share",
                }
        if instance is not None and candidates:
            from cobox.hangar.recovery import RecoveryRefused, schedule
            from cobox.hangar.reuse import ReuseBlocked

            current = self.ledger.get_deployment(candidates[0]["instance"])
            from cobox.core.supervisor import observe

            attachment, _ = observe(self.ledger, current)
            if (
                current.state != "gone"
                and attachment != "attached"
                and (current.revision or current.checkout_revision) == resolved
            ):
                try:
                    return schedule(
                        self,
                        current,
                        revision=resolved,
                        fixture_id=fixture_id,
                        build_mode=build_mode,
                        owner=owner,
                        ttl=ttl,
                        wait=wait,
                    )
                except RecoveryRefused as error:
                    raise ReuseBlocked(
                        dict(
                            action="blocked",
                            blockers=[
                                dict(code="recovery_refused", reason=str(error), evidence={})
                            ],
                        )
                    ) from error
        if allow_retarget:
            from cobox.hangar.retarget import (
                candidate_check,
                refusal_blocker,
                schedule_retarget,
                skip_same_revision,
            )
            from cobox.hangar.reuse import ReuseBlocked

            for item in sorted(
                candidates,
                key=lambda row: (row.get("last_used_at") or row["created_at"], row["instance"]),
            ):
                if (
                    item["kind"] != "cobox"
                    or item["state"] == "gone"
                    or (instance is None and item["fixture_id"] != fixture_id)
                ):
                    continue
                current = self.ledger.get_deployment(item["instance"])
                if instance is None and skip_same_revision(self.ledger, current, resolved):
                    continue
                refusal = {}
                answer = candidate_check(
                    self.config,
                    self.ledger,
                    current,
                    resolved,
                    source,
                    fixture_id=fixture_id,
                    build_mode=build_mode,
                    refusal=refusal,
                    wait=instance is not None,
                )
                if answer is None:
                    if instance is not None:
                        raise ReuseBlocked(
                            dict(
                                action="blocked",
                                blockers=[
                                    refusal_blocker(
                                        self.ledger,
                                        current,
                                        refusal,
                                        owner=owner,
                                        revision=resolved,
                                        source=source,
                                        fixture_id=fixture_id,
                                        release=release,
                                        protected=current.instance
                                        in self.ledger.protected_instances(self.config.protected),
                                    )
                                ],
                            )
                        )
                    continue
                result = schedule_retarget(
                    self,
                    current.instance,
                    revision=resolved,
                    source=source,
                    owner=owner,
                    ttl=ttl,
                    wait=wait,
                    named=instance is not None,
                    decision=dict(
                        deployment=current.as_dict(), retarget_check=answer.raw, fixture_drift=None
                    ),
                )
                if result is not None:
                    return result
                attempts.reuse_candidate(
                    current, "retarget", "claim_refused", contention_cause="claim_race"
                )
        return None

    @attempts.timed_step
    def deploy(self, **request) -> dict:
        from cobox.core.daemon_leases import require_accepted

        require_accepted(self.config, ledger=self.ledger)
        fixture_id = request.get("fixture")
        if fixture_id:
            with self.fixture_registry.attaching(fixture_id):
                return self._deploy(**request)
        return self._deploy(**request)

    def _deploy(
        self,
        *,
        revision: str,
        instance: str,
        owner: str,
        ttl: str,
        checkout: Path | None = None,
        create_fork: bool = False,
        source: Path | None = None,
        fixture: str | None = None,
        deploy_unit_name: str | None = None,
        lease_id: str | None = None,
        fixture_build_job_id: str | None = None,
        release: bool = False,
        reuse_decision: dict | None = None,
        prepared_fork: str | None = None,
        demand: dict | None = None,
        priority: str | None = None,
    ) -> dict:
        from cobox.core.daemon_leases import require_accepted

        require_accepted(self.config, ledger=self.ledger)
        ownership.lock_identity(self.config, self.ledger.database)
        try:
            instance = self.config.qualify_instance(instance)
        except ValueError as error:
            raise ProvisionError(str(error)) from error
        repository = Path(source or checkout or self.default_source()).resolve()
        resolved = self._checked(
            [
                "git",
                "-C",
                str(repository),
                "rev-parse",
                "--verify",
                "--end-of-options",
                f"{revision}^{{commit}}",
            ]
        )
        manifest = read_manifest_at(repository, resolved)
        if fixture is not None and not manifest.supports("fixtures"):
            next_cmd = shlex.join(
                ["cobox", "deploy", "--rev", resolved, "--fork", "--source", str(repository)]
            )
            raise UnsupportedCapability(manifest.app, "fixtures", next_cmd)
        stack = self.runtime_for(manifest)
        app = self.app_for(manifest)
        stores = infra.store_names(app)
        revision = resolved
        # A caller must not change an existing stack's checkout before claiming it.
        for item in self.ledger.list_deployments():
            if item["state"] == "gone":
                continue
            same_name = item["instance"] == instance
            same_checkout = (
                checkout is not None
                and item["checkout_path"]
                and Path(item["checkout_path"]).resolve() == Path(checkout).resolve()
            )
            own_request = (
                same_name
                and deploy_unit_name is not None
                and item["deploy_unit_name"] == deploy_unit_name
                and item["state"] == "starting"
                and not item["namespace"]
            )
            if own_request or not (same_name or same_checkout):
                continue
            if not same_name:
                # Another deployment's state is never this deploy's failure reason.
                raise ProvisionError(checkout_in_use(str(checkout), instance, item))
            current = self.ledger.get_deployment(item["instance"])
            require_managed(current)
            if current.protected:
                raise ProvisionError(f"deployment {current.instance!r} is protected")
            raise ProvisionError(
                f"deployment {current.instance!r} already exists; "
                f"next: cobox destroy {current.instance}"
            )
        decision = reuse_decision
        if fixture is not None and decision is None:
            decision = self.fixture_reuse_decision(
                fixture_id=fixture,
                revision=revision,
                source=Path(source or checkout or self.default_source()),
                select_deployment=False,
            )
        if not INSTANCE_RE.fullmatch(instance):
            raise ProvisionError("instance must be lowercase [a-z0-9-] and at most 14 characters")
        if (checkout is None) == (not create_fork):
            raise ProvisionError("choose exactly one of checkout or create_fork")
        if checkout is not None:
            self.prepare_supplied_checkout(instance, checkout)
        fork_created = False
        registered = False
        cloned_databases: list[str] = []
        qdrant_attached = False
        app_stores_restored = False
        created_namespace = None
        checkout_path = Path(checkout).resolve() if checkout is not None else None
        try:
            if create_fork:
                checkout_path = (
                    Path(prepared_fork)
                    if prepared_fork
                    else self._fork_checkout(instance, manifest.app)
                )
                fork_created = True
            assert checkout_path is not None
            active_fork_tool: str | None = None
            if fork_created:
                if prepared_fork:
                    with suppress(LedgerError):
                        active_fork_tool = self.ledger.get_deployment(instance).fork_tool
                active_fork_tool = active_fork_tool or self.config.fork_tool
            self.ledger.record_provision_checkout(
                instance,
                deploy_unit_name,
                checkout_path,
                fork_created=fork_created,
                owner=owner,
                revision=revision,
                app=manifest.app,
                fork_tool=active_fork_tool,
                fixture_build_job_id=fixture_build_job_id,
                runtime=manifest.runtime,
                stores=stores,
            )
            ownership.write_fork(
                self.config, self.ledger.get_deployment(instance), ledger=self.ledger
            )
            if fork_created:
                self.ledger.clear_fork_intents(
                    instance, manifest.app, active_fork_tool or self.config.fork_tool
                )
            if not prepared_fork:
                self._prepare_checkout(checkout_path, revision, source)
                self._copy_secrets(checkout_path)

            resolved_revision = self._checked(
                ["git", "-C", str(checkout_path), "rev-parse", "HEAD"]
            )
            if prepared_fork and resolved_revision != revision:
                raise ProvisionError("prepared checkout moved before start")
            branch, pushed, pr_number = self._deploy_metadata(
                checkout_path, resolved_revision, revision, source
            )
            adapter = in_checkout(checkout_path, self.config, resolved_revision)
            if adapter.manifest.is_declarative:
                description = describe_and_reserve_ports(
                    adapter,
                    self.ledger,
                    self.config,
                    instance,
                    check_deployments=True,
                )
            else:
                description = adapter.describe(instance)
                if description.declared_volumes and stack.name == "kubernetes":
                    raise ProvisionRefused(
                        "CoW volume fixtures (describe.volumes) are not supported on the "
                        "kubernetes runtime",
                        "set `runtime: host` or `runtime: container` in cobox.yaml, "
                        "or remove `volumes` from describe",
                    )
                check_ports(description.ports, self.ledger.list_deployments(), instance)
                self.ledger.reserve_provision_ports(instance, description.ports)
                from cobox.core import port_reservations

                port_reservations.require(self.ledger, self.config, instance, description.ports)
            # Record the namespace before creating it, so recovery after a crash between the
            # two can delete it; cleanup skips a namespace this incarnation did not stamp.
            self.ledger.record_provision_namespace(instance, description.namespace)
            stack.create_anchor(
                self.config,
                self.ledger.get_deployment(instance),
                description.namespace,
                ledger=self.ledger,
            )
            created_namespace = description.namespace
            fixture_state_path = None
            target_identity = None
            created_volumes: dict[str, dict] = {}
            if fixture is not None:
                fixture_record = self.fixture_registry.get(fixture)
                if fixture_record.state != "ready":
                    raise ProvisionError(
                        f"fixture {fixture!r} is {fixture_record.state}, not ready"
                    )
                if not fixture_record.template_databases and not fixture_record.volumes:
                    raise ProvisionError(
                        f"fixture {fixture!r} has no template databases or volumes"
                    )
                if fixture_record.template_databases and not description.databases:
                    roles = ", ".join(sorted(fixture_record.template_databases))
                    raise ProvisionError(
                        f"fixture {fixture!r} requires PostgreSQL databases ({roles}), but app "
                        f"{manifest.app!r} declared none; next: deploy without --fixture/--recipe "
                        "or declare databases in describe"
                    )
                declared_volumes = description.volumes or {}
                if fixture_record.volumes and set(declared_volumes) != set(fixture_record.volumes):
                    expected_vols = ", ".join(sorted(fixture_record.volumes))
                    declared_vols = ", ".join(sorted(declared_volumes)) or "none"
                    raise ProvisionError(
                        f"fixture {fixture!r} volumes ({expected_vols}) do not match app "
                        f"{manifest.app!r} describe.volumes ({declared_vols}); "
                        "next: rebuild the fixture or align describe.volumes"
                    )
                require_same_stores(
                    self.config, fixture_record, self.ledger.get_deployment(instance)
                )
                if (
                    not fixture_record.artifacts_dir
                    or not Path(fixture_record.artifacts_dir).is_dir()
                ):
                    raise ProvisionError(f"fixture {fixture!r} has no artifacts directory")
                if description.qdrant:
                    # A positive app check cannot substitute for cobox's snapshot evidence.
                    validate_qdrant_attach(
                        Path(fixture_record.artifacts_dir or ""), fixture, qdrant=description.qdrant
                    )
                target_identity = self.identity_resolver.resolve(resolved_revision, checkout_path)
                if fixture_record.template_databases:
                    clone_fixture_databases(
                        description.databases,
                        fixture_record.template_databases,
                        config=self.config,
                        deployment=self.ledger.get_deployment(instance),
                        on_created=lambda name: self.ledger.record_provision_database(
                            instance, name
                        ),
                    )
                    cloned_databases = list(description.databases.values())
                if fixture_record.volumes:
                    deployment_row = self.ledger.get_deployment(instance)
                    for vol_name in sorted(fixture_record.volumes):
                        vol_spec = declared_volumes.get(vol_name, {})
                        created_volumes[vol_name] = clone_fixture_volume(
                            self.config,
                            self.ledger,
                            deployment_row,
                            fixture,
                            vol_name,
                            fixture_record.volumes[vol_name],
                            mount_path=vol_spec.get("mount"),
                            expected_owner=fixture_record.owner,
                        )
                elif declared_volumes:
                    deployment_row = self.ledger.get_deployment(instance)
                    for vol_name, vol_spec in sorted(declared_volumes.items()):
                        created_volumes[vol_name] = create_deployment_volume(
                            self.config,
                            self.ledger,
                            deployment_row,
                            vol_name,
                            mount_path=vol_spec.get("mount"),
                        )
                fixture_state_path = self._copy_fixture_artifacts(fixture, instance, checkout_path)
                if description.app_stores:
                    app_stores_restored = True
                    self._restore_app_stores(adapter, instance)
            elif description.volumes:
                deployment_row = self.ledger.get_deployment(instance)
                for vol_name, vol_spec in sorted(description.volumes.items()):
                    created_volumes[vol_name] = create_deployment_volume(
                        self.config,
                        self.ledger,
                        deployment_row,
                        vol_name,
                        mount_path=vol_spec.get("mount"),
                    )
            job_id = uuid.uuid4().hex
            unit = f"{units.supervisor_unit_name(instance, self.config)}-{job_id}"
            self.ledger.create_cobox_deployment(
                instance,
                str(checkout_path),
                owner,
                revision=resolved_revision,
                build_mode="release" if release else "fastbuild",
                branch=branch,
                head_commit=resolved_revision,
                pushed=pushed,
                pr_number=pr_number,
                unit_name=unit,
                description=description,
                app=manifest.app,
                fork_created=fork_created,
                fork_tool=active_fork_tool,
                fixture_id=fixture,
                fixture_state_path=fixture_state_path,
                target_migrations_tree=(
                    target_identity.migrations_tree if target_identity is not None else None
                ),
                target_identity=(target_identity.identity if target_identity is not None else None),
                protected=instance in self.ledger.protected_instances(self.config.protected),
                deploy_unit_name=deploy_unit_name,
                fixture_build_job_id=fixture_build_job_id,
                stores=stores,
            )
            registered = True
            lease = (
                self.ledger.get_lease(lease_id)
                if lease_id is not None
                else self.ledger.create_lease(instance, owner, ttl, "cobox deployment")
            )

            deployment_row = self.ledger.get_deployment(instance)
            start_env = (
                adapter.env
                | stack.start_environment(self.config, deployment_row)
                | adapter.start_environment(deployment_row)
            )
            if created_volumes:
                start_env.update(volume_env_vars(created_volumes))
            extra_job_args: dict = {}
            if demand is not None:
                extra_job_args["demand"] = demand
            if priority is not None:
                extra_job_args["priority"] = priority
            job = self.job_submitter(
                self.ledger,
                self.config,
                job_class="build",
                owner=owner,
                argv=adapter.start_argv(instance, release=release),
                cwd=str(checkout_path),
                env=units.child_environment(start_env),
                deployment_instance=instance,
                detach=True,
                unit_name=unit,
                job_id=job_id,
                **extra_job_args,
            )
            with attempts.recording():
                attempts.update_work(self.ledger.database, rebuild_job_id=job.id)
            state, reason = self._wait_ready(instance, job.id)
            if (
                fixture is not None
                and state == "ready"
                and not self.ledger.get_deployment(instance).adapter_unknown
            ):
                assert target_identity is not None
                assert fixture_state_path is not None
                if description.qdrant:
                    with qdrant_client_for_instance(
                        instance, config=self.config, checkout=checkout_path
                    ) as qdrant:
                        attach_qdrant(
                            qdrant,
                            fixture,
                            instance,
                            Path(fixture_record.artifacts_dir),
                            qdrant=description.qdrant,
                            config=self.config,
                            deployment=self.ledger.get_deployment(instance),
                            ledger=self.ledger,
                            checksum_cache=self.config.state_dir / "snapshot-checksums.json",
                            on_indexes_added=lambda collection, indexes: self.ledger.append_event(
                                "fixture.qdrant_indexes_added",
                                instance,
                                json.dumps(dict(collection=collection, indexes=indexes)),
                            ),
                        )
                        qdrant_attached = True
                self._verify_fixture_readiness(fixture, checkout_path, instance, target_identity)
            unknown = self.ledger.get_deployment(instance).adapter_unknown
            if fixture is not None and state != "ready" and not unknown:
                self.ledger.record_fixture_verification(instance, "failed", reason or state)
            deployment = (
                self.ledger.get_deployment(instance)
                if unknown and state != "degraded"
                else self.ledger.set_deployment_state(instance, state, notes=reason)
            )
            result = {"deployment": deployment.as_dict(), "lease": lease.as_dict()}
            if decision:
                result.update(
                    action="attach",
                    fixture=decision["fixture"],
                    blockers=[],
                    fixture_drift=for_deployment(
                        decision["fixture_drift"], instance, action="attach"
                    ),
                    target_revision=decision["fixture_drift"]["target_revision"],
                )
                self.record_fixture_drift(result)
            return result
        except (
            AppContractError,
            FixtureError,
            JobError,
            KeyboardInterrupt,
            LedgerError,
            OSError,
            RuntimeError,
            subprocess.SubprocessError,
            ValueError,
        ) as error:
            qdrant_unavailable = isinstance(error, QdrantUnavailableError)
            if qdrant_unavailable:
                error = ProvisionError(f"Qdrant unavailable: {error}")
            if (
                qdrant_attached
                and fixture is not None
                and not (qdrant_unavailable or isinstance(error, AdapterUnknown))
            ):
                try:
                    with qdrant_shared_client(
                        infra.for_row(self.config, self.ledger.get_deployment(instance))
                    ) as qdrant:
                        detach_qdrant(
                            qdrant,
                            fixture,
                            instance,
                            Path(fixture_record.artifacts_dir or ""),
                            qdrant=description.qdrant,
                            config=self.config,
                            deployment=self.ledger.get_deployment(instance),
                            ledger=self.ledger,
                        )
                except Exception as cleanup_error:  # noqa: BLE001
                    error = ProvisionError(f"{error}; Qdrant cleanup failed: {cleanup_error}")
            if registered:
                if fixture is not None and not (
                    qdrant_unavailable or isinstance(error, AdapterUnknown)
                ):
                    self.ledger.record_fixture_verification(instance, "failed", str(error))
                if isinstance(error, AdapterUnknown):
                    self.ledger.note_adapter_unknown(instance, error)
                    if error.subcommand != ["ready"]:
                        self.ledger.set_deployment_state(
                            instance, "degraded", notes="adapter answer unknown"
                        )
                else:
                    self.ledger.set_deployment_state(instance, "degraded", notes=str(error))
            else:
                try:
                    with self.ledger.database.transaction() as connection:
                        row = connection.execute(
                            "SELECT provision_databases FROM deployment WHERE instance=? "
                            "AND deploy_unit_name IS ? AND namespace=''",
                            (instance, deploy_unit_name),
                        ).fetchone()
                    if app_stores_restored:
                        # The app's own stores, which only its stop drops; it never started.
                        adapter.stop(instance)
                    recorded_clones = json.loads(row["provision_databases"]) if row else []
                    clones = list(dict.fromkeys([*recorded_clones, *cloned_databases]))
                    if clones:
                        drop_clone_databases(
                            clones,
                            config=self.config,
                            deployment=self.ledger.get_deployment(instance),
                            ledger=self.ledger,
                        )
                    drop_deployment_volumes(
                        self.config, self.ledger, self.ledger.get_deployment(instance)
                    )
                    if created_namespace:
                        stack.delete_anchor(
                            self.config,
                            replace(
                                self.ledger.get_deployment(instance), namespace=created_namespace
                            ),
                            ledger=self.ledger,
                        )
                    if fork_created:
                        self._remove_fork(instance, manifest.app)
                    elif checkout_path is not None:
                        ownership.remove_fork_marker(
                            self.config, self.ledger.get_deployment(instance), ledger=self.ledger
                        )
                except (RuntimeError, OSError) as cleanup_error:
                    self.ledger.degrade_stopped_deploy(
                        instance, deploy_unit_name, f"cleanup failed: {cleanup_error}"
                    )
                else:
                    self.ledger.fail_unstarted_deployment(instance, deploy_unit_name)
                    from cobox.core import port_reservations

                    port_reservations.release_finished(self.ledger, self.config, instance)
            if isinstance(error, ProvisionError):
                raise error
            if isinstance(error, Refusal) and error.next_command:
                raise ProvisionRefused(
                    error.reason, error.next_command, fallback=error.fallback, message=str(error)
                ) from error
            raise ProvisionError(str(error)) from error

    def cleanup_unstarted(self, instance, unit):
        row = self.ledger.get_deployment(instance)
        if row.namespace or row.state != "starting" or row.deploy_unit_name != unit:
            raise ProvisionError("deployment is no longer an unstarted request")
        if row.protected or row.legacy or row.adapter_unknown:
            raise ProvisionError("unstarted deployment is protected or unknown")
        self._cleanup_unstarted_resources(row)
        self.ledger.fail_unstarted_deployment(instance, unit)
        from cobox.core import port_reservations

        port_reservations.release_finished(self.ledger, self.config, instance)

    @attempts.timed_step
    def _cleanup_unstarted_resources(self, row, *, keep_data: bool = False):
        """Remove stamped provisional resources without changing the deployment row."""
        with self.ledger.database.transaction() as connection:
            names = json.loads(
                connection.execute(
                    "SELECT provision_databases FROM deployment WHERE instance=?", (row.instance,)
                ).fetchone()[0]
            )
        if names and not keep_data:
            drop_clone_databases(names, config=self.config, deployment=row, ledger=self.ledger)
        if not keep_data:
            drop_deployment_volumes(self.config, self.ledger, row)
        self.cleanup_unstarted_namespace(row)
        if row.fork_created:
            if not row.app:
                raise ProvisionError("recorded fork app is missing")
            self._remove_fork(row.instance, row.app, expected=row)
        elif row.checkout_path and Path(row.checkout_path).is_dir():
            ownership.remove_fork_marker(self.config, row, ledger=self.ledger)

    def cleanup_unstarted_namespace(self, row):
        with self.ledger.database.transaction() as connection:
            anchor = connection.execute(
                "SELECT namespace FROM deployment_provision_namespace "
                "WHERE deployment_instance=? AND deployment_uid=?",
                (row.instance, row.uid),
            ).fetchone()
        if anchor:
            stack = runtimes.for_deployment(row)
            for stack_anchor in stack.read_anchors(anchor["namespace"]):
                stamp = stack_anchor.stamp
                expected = ownership.deployment_stamp(ownership.lock_identity(self.config), row)
                if (
                    not stamp.error
                    and not stamp.missing
                    and any(
                        (stamp.value or {}).get(key) != value for key, value in expected.items()
                    )
                ):
                    return
            stack.delete_anchor(
                self.config, replace(row, namespace=anchor["namespace"]), ledger=self.ledger
            )

    @attempts.timed_step
    def _stop_recorded_stack(self, deployment, *, after_check=lambda: None):
        ownership.check_anchor(self.config, deployment, "stop process", ledger=self.ledger)
        pid = deployment.supervisor_pid
        if pid is None:
            stacks = self.discovery.discover_deployments()
            matching = [stack for stack in stacks if stack["instance"] == deployment.instance]
            if not matching:
                after_check()
                return
            stack = matching[0]
            if Path(stack["checkout"]).resolve() != Path(deployment.checkout_path).resolve():
                raise ProvisionError("discovered process checkout differs; refusing teardown")
            pid = stack["pid"]
            command = self.discovery.process_command(pid)
            self.ledger.record_stack_process(deployment.instance, pid, command)
            deployment = self.ledger.get_deployment(deployment.instance)
        if pid <= 1:
            raise ProvisionError(f"invalid recorded stack PID {pid}; refusing teardown")
        try:
            process = os.pidfd_open(pid)
        except ProcessLookupError:
            after_check()
            return
        except OSError as error:
            raise ProvisionError(
                f"cannot inspect stack PID {pid}; refusing teardown: {error}"
            ) from error
        try:
            if select.select([process], [], [], 0)[0]:
                after_check()
                return
            command = self.discovery.process_command(pid)
            expected = deployment.stack_command
            if expected is None and command:
                # Older rows have a PID but no command snapshot. The app identifies its
                # processes; cobox never interprets application executables or flags.
                stacks = self.discovery.discover_deployments()
                confirmed = any(
                    stack["instance"] == deployment.instance
                    and stack["pid"] == pid
                    and Path(stack["checkout"]).resolve()
                    == Path(deployment.checkout_path).resolve()
                    for stack in stacks
                )
                if confirmed and self.discovery.process_command(pid) == command:
                    expected = command
                    self.ledger.record_stack_process(deployment.instance, pid, command)
            if not command or command != expected:
                if select.select([process], [], [], 0)[0]:
                    after_check()
                    return
                raise ProvisionError(
                    f"recorded PID {pid} does not match stack {deployment.instance!r}; "
                    "refusing teardown; re-register to refresh its process"
                )
            if self.ledger.get_deployment(
                deployment.instance
            ).protected or deployment.instance in self.ledger.protected_instances(
                self.config.protected
            ):
                raise ProvisionError("deployment became protected; refusing teardown")
            after_check()
            for stop_signal in (signal.SIGTERM, signal.SIGKILL):
                try:
                    signal.pidfd_send_signal(process, stop_signal)
                except ProcessLookupError:
                    return
                if select.select([process], [], [], 5)[0]:
                    return
            raise ProvisionError(f"stack PID {pid} did not stop; refusing teardown")
        except OSError as error:
            raise ProvisionError(
                f"could not stop recorded stack PID {pid}; refusing teardown: {error}"
            ) from error
        finally:
            os.close(process)

    @attempts.timed_step
    def destroy(
        self,
        instance: str,
        *,
        keep_data: bool = False,
        reclaim_gone: bool = True,
        reason: str = "deployment destroyed by request",
    ) -> dict:
        from cobox.core.daemon_leases import require_accepted

        require_accepted(self.config, ledger=self.ledger)
        instance = self.ledger.resolve_instance(instance)
        with lifecycle.deployment_lock(self.config, instance):
            result = self._destroy(
                instance, keep_data=keep_data, reclaim_gone=reclaim_gone, reason=reason
            )
        from cobox.core import port_reservations

        port_reservations.release_finished(self.ledger, self.config, instance)
        return result

    def _destroy(
        self,
        instance: str,
        *,
        keep_data: bool = False,
        reclaim_gone: bool = True,
        reason: str = "deployment destroyed by request",
    ) -> dict:
        """Destroy while the caller holds the deployment lock.

        ``reason`` is recorded on the deployment's start jobs before cobox stops them.
        """
        try:
            deployment = self.ledger.get_deployment(instance)
        except LedgerError as error:
            raise ProvisionError(str(error)) from error
        if deployment.state != "gone" or reclaim_gone:
            try:
                infra.require_stores(self.config, deployment)
            except infra.MissingStore as error:
                raise ProvisionError(str(error)) from error
        if deployment.state == "gone":
            if not reclaim_gone:
                return deployment.as_dict()
            try:
                result = self._destroy_gone(deployment, keep_data=keep_data or deployment.keep_data)
            except Exception as error:
                self.ledger.note_cleanup_failure(
                    deployment, error, keep_data=keep_data or deployment.keep_data
                )
                raise
            self.ledger.complete_cleanup(deployment)
            return result
        if never_described(deployment):
            return self._destroy_unstarted(
                deployment, keep_data=keep_data or deployment.keep_data, reason=reason
            )
        require_managed(deployment)
        self._check_destroy_protection(deployment)
        if deployment.taken_from_daemon:
            from cobox.hangar.reclaim import check_takeover

            try:
                check_takeover(self.config, self.ledger, self.discovery, deployment)
            except RuntimeError as error:
                raise ProvisionError(str(error)) from error
        adapter, deployment = self._destroy_adapter(deployment)
        if self.ledger.get_deployment(
            instance
        ).protected or instance in self.ledger.protected_instances(self.config.protected):
            raise ProvisionError("deployment became protected")
        self.ledger.set_deployment_state(instance, "stopping", notes="destroy requested")
        try:

            def stop_unit():
                self._stop_start_unit(deployment, deployment.unit_name, reason)

            if deployment.kind in {"registered", "adopted"} or (
                deployment.supervisor_pid is not None
                and not deployment.unit_name
                # A stack that does not resume in place is its start job's processes, stopped
                # only through its stamped units, never by PID.
                and runtimes.for_deployment(deployment).resumes_in_place
            ):
                self._stop_recorded_stack(deployment, after_check=stop_unit)
            else:
                stop_unit()
            self._cancel_start_jobs(deployment, deployment.unit_name, reason)
            if deployment.fixture_id and deployment.qdrant and not keep_data:
                fixture = self.fixture_registry.get(deployment.fixture_id)
                try:
                    with qdrant_shared_client(infra.for_row(self.config, deployment)) as client:
                        detach_qdrant(
                            client,
                            fixture.id,
                            instance,
                            Path(fixture.artifacts_dir),
                            qdrant=deployment.qdrant,
                            config=self.config,
                            deployment=deployment,
                            ledger=self.ledger,
                        )
                except Exception as error:
                    raise ProvisionError(
                        "cleanup incomplete: fixture detach failed: "
                        f"{attempts.summary(error)[:200]}; "
                        f"next: cobox destroy {instance}"
                    ) from error
            self._stop_app(adapter, deployment, keep_data=keep_data)
            runtimes.for_deployment(deployment).destroy_stack(
                self.config, deployment, ledger=self.ledger
            )
            if not keep_data:
                drop_deployment_volumes(self.config, self.ledger, deployment)
            if deployment.fork_created:
                self._remove_fork(instance, deployment.app or adapter.manifest.app)
            elif deployment.taken_from_daemon:
                ownership.remove_fork_marker(self.config, deployment, ledger=self.ledger)
            if not keep_data:
                shutil.rmtree(self.config.state_dir / "deployments" / instance, ignore_errors=True)
            self.ledger.release_all_deployment_leases(instance)
            self.ledger.complete_cleanup(deployment)
            return self.ledger.set_deployment_state(
                instance,
                "gone",
                keep_data=keep_data,
                notes="destroyed; databases kept" if keep_data else "destroyed",
                destroyed_uid=deployment.uid,
            ).as_dict()
        except Exception as error:
            self.ledger.note_cleanup_failure(deployment, error, keep_data=keep_data)
            self.ledger.set_deployment_state(instance, "degraded", notes=f"destroy failed: {error}")
            if isinstance(error, AdapterUnknown):
                self.ledger.note_adapter_unknown(instance, error)
            raise ProvisionError(str(error)) from error

    def _start_jobs(self, deployment, unit):
        return [
            job
            for job in self.ledger.list_jobs()
            if job.job_class == "build"
            and job.deployment_instance == deployment.instance
            and job.unit_name == unit
            and job.state in {"queued", "launching", "running"}
        ]

    @attempts.timed_step
    def _stop_start_unit(self, deployment, unit, reason: str) -> None:
        """Stop a deployment's unit, recording ``reason`` on its start jobs first."""
        if not unit:
            return
        stopping = []

        def record_stops():
            for job in self._start_jobs(deployment, unit):
                self.ledger.record_job_stop(job.id, reason)
                stopping.append(job.id)

        try:
            units.stop(
                unit,
                config=self.config,
                deployment=deployment,
                ledger=self.ledger,
                before_stop=record_stops,
            )
        except subprocess.TimeoutExpired:
            raise
        except (RuntimeError, OSError) as error:
            # The unit never stopped, so the start jobs' real exits stand.
            for job_id in stopping:
                self.ledger.record_job_stop_failed(job_id, str(error))
            raise

    def _cancel_start_jobs(self, deployment, unit, reason: str) -> None:
        for job in self._start_jobs(deployment, unit):
            self.ledger.finish_job(job.id, "cancelled", error=reason)

    def _destroy_unstarted(self, deployment, *, keep_data: bool, reason: str) -> dict:
        """Remove a deploy that failed before describe, checking each leftover's stamp."""
        instance = deployment.instance
        if refusal := unstarted_destroy_refusal(deployment):
            raise ProvisionError(refusal)
        self._check_destroy_protection(deployment)
        try:
            for unit in sorted({deployment.unit_name, deployment.deploy_unit_name} - {None, ""}):
                self._stop_start_unit(deployment, unit, reason)
                self._cancel_start_jobs(deployment, unit, reason)
            self._cleanup_unstarted_resources(deployment, keep_data=keep_data)
            self.ledger.release_all_deployment_leases(instance)
            return self.ledger.set_deployment_state(
                instance,
                "gone",
                keep_data=keep_data,
                notes="destroyed before describe",
                destroyed_uid=deployment.uid,
            ).as_dict()
        except Exception as error:
            self.ledger.set_deployment_state(instance, "degraded", notes=f"destroy failed: {error}")
            raise ProvisionError(str(error)) from error

    def _destroy_adapter(self, deployment):
        instance = deployment.instance
        ownership.preflight(self.config, deployment, "destroy", ledger=self.ledger)
        adapter = in_checkout(deployment.checkout_path, self.config, deployment.revision)
        if set(deployment.adapter_unknown_sources) & {"manifest", "describe", "checkout"}:
            try:
                description = adapter.describe(instance)
                if Discovery.description_conflicts(deployment, description):
                    raise ProvisionError(
                        "describe conflicts with recorded resources; refusing teardown"
                    )
                from cobox.hangar.app.runtime import check_port_extension

                check_port_extension(
                    deployment.ports,
                    description.ports,
                    self.ledger.list_deployments(),
                    instance,
                )
                self.ledger.clear_adapter_unknown(instance, "manifest")
                self.ledger.record_app_description(instance, description, app=adapter.manifest.app)
                deployment = self.ledger.get_deployment(instance)
            except (AppContractError, ValueError) as error:
                if deployment.state != "gone":
                    self.ledger.note_adapter_unknown(instance, error, source="describe")
                    self.ledger.set_deployment_state(
                        instance, "degraded", notes=f"destroy failed: {error}"
                    )
                raise ProvisionError(str(error)) from error
        return adapter, deployment

    def _check_destroy_protection(self, deployment):
        with self.ledger.database.transaction() as connection:
            held = connection.execute(
                "SELECT protected, pinned FROM deployment WHERE instance=?",
                (deployment.instance,),
            ).fetchone()
        if (
            deployment.protected
            or (held and held["protected"])
            or (deployment.instance in self.ledger.protected_instances(self.config.protected))
        ):
            raise ProvisionError(f"deployment {deployment.instance!r} is protected")
        if deployment.state == "gone" and held and held["pinned"]:
            raise ProvisionError(f"deployment {deployment.instance!r} is pinned")

    def _destroy_gone_fork(self, deployment):
        require_managed(deployment)
        self._check_destroy_protection(deployment)
        keep_data = deployment.keep_data
        adapter, _ = self._destroy_adapter(deployment)
        current = self.ledger.get_deployment(deployment.instance)
        if current.state != "gone" or current.uid != deployment.uid:
            raise ProvisionError("deployment incarnation changed before app stop")
        self._check_destroy_protection(current)
        self._stop_app(adapter, deployment, keep_data=keep_data)
        self._remove_fork(
            deployment.instance, deployment.app or adapter.manifest.app, expected=deployment
        )

    def _stop_app(self, adapter, deployment, *, keep_data):
        try:
            answer = adapter.stop(deployment.instance, keep_data=keep_data)
        except AdapterUnknown as error:
            self.ledger.note_adapter_unknown(deployment.instance, error)
            retry = f"cobox destroy {deployment.instance}" + (" --keep-data" if keep_data else "")
            raise ProvisionError(
                f"cleanup incomplete: app stop failed: {error.reason[:200]} "
                f"[exit_code={error.exit_code}]; next: {retry}; adapter detail: {error}"
            ) from error
        self.ledger.clear_adapter_unknown(deployment.instance, "stop")
        for warning in answer.warnings:
            self.ledger.append_event("destroy.cleanup_warning", deployment.instance, warning)

    def _destroy_gone(self, deployment, *, keep_data):
        # The human request supplies teardown authority, never resource ownership.
        # The caller holds the deployment lock throughout inventory and effects.
        errors = []
        resources = unclaimed.deployment_inventory(
            self.config, self.ledger, deployment, errors, keep_data=keep_data
        )
        daemon = self.config.require_daemon_id()
        recorded = unclaimed.recorded_databases(self.ledger)[deployment.instance]
        resources = [
            resource
            for resource in resources
            if tombstones.recorded_resource(deployment, resource, recorded, daemon, self.config)
        ]
        if not resources and not errors:
            return deployment.as_dict()
        if deployment.legacy:
            raise AppContractError(legacy_reason(deployment))
        self._check_destroy_protection(deployment)
        if errors:
            raise ProvisionError("; ".join(errors))
        for resource in sorted(resources, key=lambda resource: resource.kind != "fork"):
            row = self.ledger.get_deployment(deployment.instance)
            if row.state != "gone" or row.uid != deployment.uid:
                raise ProvisionError("deployment incarnation changed during teardown")
            self._check_destroy_protection(row)
            recorded = unclaimed.recorded_databases(self.ledger)[deployment.instance]
            if not tombstones.recorded_resource(row, resource, recorded, daemon, self.config):
                continue
            if keep_data and resource.kind in {"database", "collection", "volume"}:
                continue
            tombstones.reclaim_resource(
                self.config, self.ledger, self, replace(row, keep_data=keep_data), resource
            )
        self.ledger.release_all_deployment_leases(deployment.instance)
        return self.ledger.set_deployment_state(
            deployment.instance,
            "gone",
            keep_data=keep_data,
            notes="destroyed; databases kept" if keep_data else "destroyed",
            destroyed_uid=deployment.uid,
        ).as_dict()
