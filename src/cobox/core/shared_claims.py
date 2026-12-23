"""Shared claim names and backwards-compatible parameter encoding across retries."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any

# Pre-ADR-0028 keys persisted in job.claim_parameters. Keeping demand metadata
# out of job.claim_parameters ensures zero-downtime box upgrades and rollbacks
# never trigger HTTP 409 on mid-claim retries or cancellation/release.
LEGACY_CLAIM_PARAMETER_KEYS = frozenset(
    {"daemon_id", "local_job_id", "generation", "class", "owner", "argv", "cwd"}
)


def claim_identity(daemon_id: str, local_job_id: str, generation: int) -> str:
    scope = json.dumps([daemon_id, local_job_id, generation], separators=(",", ":"))
    return "claim-" + hashlib.sha256(scope.encode()).hexdigest()


def legacy_claim_parameters(parameters: Mapping[str, Any]) -> dict[str, Any]:
    """Extract only the legacy shared-claim parameter keys stored in job.claim_parameters."""
    return {key: parameters[key] for key in LEGACY_CLAIM_PARAMETER_KEYS if key in parameters}


def encode_legacy_claim_parameters(parameters: Mapping[str, Any]) -> str:
    """Canonical JSON encoding of the legacy shared-claim parameter keys."""
    return json.dumps(legacy_claim_parameters(parameters), sort_keys=True)
