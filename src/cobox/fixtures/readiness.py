"""Live fixture checks for an attached deployment's readiness transitions."""

import json

from cobox.core.ledger import Ledger
from cobox.core.models import Deployment, retarget_recovery_advice, target_shape_known
from cobox.fixtures import qdrant as qdrant_fixtures


def record_verification_success(ledger: Ledger, deployment: Deployment, evidence: dict) -> None:
    ledger.record_fixture_verification(
        deployment.instance,
        "ok",
        "fixture attachment verified: " + json.dumps(evidence, sort_keys=True),
        expected=deployment,
    )


def verify_qdrant(ledger: Ledger, deployment: Deployment) -> None:
    if not deployment.fixture_id or deployment.fixture_verification == "ok":
        return
    if not target_shape_known(deployment.target_identity, deployment.target_migrations_tree):
        raise qdrant_fixtures.QdrantFixtureError(
            "fixture target shape is unknown; "
            + retarget_recovery_advice(
                deployment.instance, deployment.revision, deployment.fixture_id
            )
        )
    raise qdrant_fixtures.QdrantFixtureError(
        deployment.fixture_verification_reason
        if deployment.fixture_verification == "failed" and deployment.fixture_verification_reason
        else "fixture attachment requires full verification; run cobox fixture verify "
        + deployment.instance
    )
