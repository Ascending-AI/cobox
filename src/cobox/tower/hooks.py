"""Hangar operations called under the scheduler's existing lock."""

from typing import Protocol

from cobox.core.config import Config
from cobox.core.models import Deployment, Job


class HangarHooks(Protocol):
    def reconcile_startup(self, config: Config) -> None:
        """Finish fixture and retarget recovery before allowing admission."""
        ...

    def reconcile(self, config: Config) -> None:
        """Recover lifecycle operations, then reconcile fixture build jobs."""
        ...

    def relief_operations(self) -> list[dict]:
        """Return relief attempts in ledger order, including active attempts."""
        ...

    def reclaim_candidates(self, config: Config, *, include_paused: bool) -> list[dict]: ...

    def reclaim(
        self, config: Config, action: str, instance: str, *, options: dict, evidence: dict
    ) -> bool:
        """Claim and schedule relief, returning false after a recorded operation failure."""
        ...

    def provider_check(self, deployment: Deployment) -> tuple[str, dict]:
        """Run provider routes without caching their result."""
        ...

    def provider_failure_reason(self, result: str, payload: dict) -> str: ...

    def job_finished(self, config: Config, job: Job) -> None: ...

    def list_deployments(self) -> list[dict]: ...
