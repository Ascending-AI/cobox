"""Hangar deployment operations called by fixture management and build workers."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from cobox.core.config import Config
from cobox.core.ledger import Ledger
from cobox.core.models import Deployment

if TYPE_CHECKING:
    from cobox.fixtures.identity import IdentityResolver
    from cobox.fixtures.manager import FixtureRegistry


class FixtureHangarHooks(Protocol):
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
    ) -> dict[str, Any]: ...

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
    ) -> dict[str, Any]: ...

    def wait_retained_ready(
        self,
        config: Config,
        ledger: Ledger,
        instance: str,
        *,
        job_id: str,
    ) -> tuple[str, str]: ...

    def check_before_prepare(self, deployment: Deployment, ledger: Ledger) -> None: ...

    def destroy_deployment(
        self,
        config: Config,
        ledger: Ledger,
        instance: str,
        *,
        reclaim_gone: bool = True,
    ) -> dict[str, Any]: ...
