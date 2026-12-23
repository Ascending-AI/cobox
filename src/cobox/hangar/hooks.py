"""Deployment operations supplied to Tower and Fixtures by the composition layer."""

import json
import logging
from pathlib import Path
from typing import Any

from cobox.core import runtimes
from cobox.core.config import Config
from cobox.core.ledger import Ledger
from cobox.core.models import Deployment, Job, utc_now
from cobox.fixtures.api import FixtureManager, FixtureRegistry, IdentityResolver
from cobox.hangar import lifecycle, provider_check, readiness, reuse
from cobox.hangar.app import AppContractError, UnsupportedCapability
from cobox.hangar.app.runtime import check_pause_capability
from cobox.hangar.discovery import Discovery
from cobox.hangar.provider_check import check_provider_routes, failure_reason
from cobox.hangar.provision import Provisioner
from cobox.hangar.retarget import cleanup_terminal_job, reconcile_retarget_claims

LOGGER = logging.getLogger(__name__)


class HangarFixtureHooks:
    """Deployment operations supplied to Fixtures for builds, discards and reuse checks."""

    def decide_reuse(
        self,
        *,
        registry: FixtureRegistry,
        resolver: IdentityResolver,
        ledger: Ledger,
        config: Config,
        source: Path,
        revision: str,
        recipe: str,
        select_deployment: bool,
    ) -> dict[str, Any]:
        return reuse.decide_reuse(
            registry=registry,
            resolver=resolver,
            ledger=ledger,
            config=config,
            source=source,
            revision=revision,
            recipe=recipe,
            select_deployment=select_deployment,
        )

    def deploy_build(
        self,
        config: Config,
        ledger: Ledger,
        *,
        revision: str,
        instance: str,
        owner: str,
        ttl: str,
        source: Path,
        fixture_build_job_id: str,
    ) -> dict[str, Any]:
        return Provisioner(config, ledger, Discovery(config)).deploy(
            revision=revision,
            instance=instance,
            owner=owner,
            ttl=ttl,
            create_fork=True,
            source=source,
            fixture_build_job_id=fixture_build_job_id,
        )

    def wait_retained_ready(
        self,
        config: Config,
        ledger: Ledger,
        instance: str,
        *,
        job_id: str,
    ) -> tuple[str, str]:
        provisioner = Provisioner(config, ledger, Discovery(config))
        return readiness.wait_ready(
            config,
            ledger,
            provisioner.discovery,
            instance,
            job_id=job_id,
            retained=True,
            ceiling=provisioner.readiness_timeout,
            poll_interval=provisioner.poll_interval,
            monotonic=provisioner.monotonic,
            sleep=provisioner.sleep,
        )

    def check_before_prepare(self, deployment: Deployment, ledger: Ledger) -> None:
        provider_check.check_before_prepare(deployment, ledger)

    def destroy_deployment(
        self,
        config: Config,
        ledger: Ledger,
        instance: str,
        *,
        reclaim_gone: bool = True,
    ) -> dict[str, Any]:
        return Provisioner(config, ledger, Discovery(config)).destroy(
            instance, reclaim_gone=reclaim_gone
        )


class DeploymentHooks:
    def __init__(self, ledger: Ledger):
        self.ledger = ledger

    def reconcile_startup(self, config: Config) -> None:
        FixtureManager(
            config,
            self.ledger.database,
            config_provider=self.ledger.config_provider,
            hooks=HangarFixtureHooks(),
        ).reconcile_build_jobs()
        reconcile_retarget_claims(config, self.ledger, startup=True)

    def reconcile(self, config: Config) -> None:
        lifecycle.recover(config, self.ledger)
        FixtureManager(
            config,
            self.ledger.database,
            config_provider=self.ledger.config_provider,
            hooks=HangarFixtureHooks(),
        ).reconcile_build_jobs()

    def relief_operations(self) -> list[dict]:
        return lifecycle.list_operations(self.ledger, relief=True)

    def reclaim_candidates(self, config: Config, *, include_paused: bool) -> list[dict]:
        candidates = self.ledger.idle_deployments(
            now=utc_now(),
            protected=config.protected,
            min_warm=config.gc_grace,
            include_paused=include_paused,
        )
        if include_paused:
            return candidates
        eligible = []
        for candidate in candidates:
            instance = candidate["instance"]
            deployment = self.ledger.get_deployment(instance)
            try:
                check_pause_capability(config, deployment, "pause")
            except UnsupportedCapability as error:
                payload = {
                    "code": "unsupported_capability",
                    "app": error.app,
                    "capability": error.capability,
                    "reason": error.reason,
                    "next": error.next_command,
                }
                self.ledger.append_event_if_changed(
                    "admission.pause_skipped", instance, json.dumps(payload, sort_keys=True)
                )
                LOGGER.info("Pressure relief skipped deployment %s: %s", instance, error.reason)
                continue
            except AppContractError as error:
                payload = {"code": "app_contract_unavailable", "reason": str(error)}
                self.ledger.append_event_if_changed(
                    "admission.pause_skipped", instance, json.dumps(payload, sort_keys=True)
                )
                LOGGER.info("Pressure relief skipped deployment %s: %s", instance, error)
                continue
            self.ledger.clear_event_dedup(instance, kinds=("admission.pause_skipped",))
            eligible.append(candidate)
        return eligible

    def reclaim(
        self, config: Config, action: str, instance: str, *, options: dict, evidence: dict
    ) -> bool:
        try:
            lifecycle.schedule(
                config, self.ledger, action, instance, options=options, evidence=evidence
            )
        except (lifecycle.OperationError, UnsupportedCapability):
            # Another lifecycle claim or a launch failure leaves durable evidence.
            return False
        return True

    def provider_check(self, deployment: Deployment) -> tuple[str, dict]:
        return check_provider_routes(deployment, self.ledger)

    def provider_failure_reason(self, result: str, payload: dict) -> str:
        return failure_reason(result, payload) if result in {"transient", "permanent"} else ""

    def job_finished(self, config: Config, job: Job) -> None:
        if job.deployment_instance:
            from cobox.hangar.readiness import next_command

            deployment = self.ledger.get_deployment(job.deployment_instance)
            if (
                deployment.unit_name == job.unit_name
                and not job.slot_released_at
                and deployment.ready_at is None
                and not (
                    job.state == "succeeded" and runtimes.for_deployment(deployment).exits_on_start
                )
            ):
                reason = deployment.readiness_failure or (
                    f"supervisor stopped before ready: {job.error or job.state}; "
                    f"next: {next_command(self.ledger, deployment)}"
                )
                self.ledger.record_readiness_failure(
                    deployment.instance, reason, degrade=True, expected=deployment
                )
                self.ledger.degrade_stopped_deploy(
                    deployment.instance, deployment.deploy_unit_name, reason
                )
        from cobox.core.units import unit_name

        if (job.unit_name or "").startswith(unit_name(config, "retarget") + "-"):
            cleanup_terminal_job(Provisioner(config, self.ledger, Discovery(config)), job)

    def list_deployments(self) -> list[dict]:
        from cobox.core.supervisor import observed_deployments

        return observed_deployments(self.ledger)
