"""Public fixture API for Hangar and the composition layer."""

from __future__ import annotations

from cobox.fixtures import check as _check
from cobox.fixtures import drift as _drift
from cobox.fixtures import inputs as _inputs
from cobox.fixtures import manager as _manager
from cobox.fixtures import qdrant as _qdrant
from cobox.fixtures import readiness as _readiness
from cobox.fixtures import volumes as _volumes
from cobox.fixtures.hooks import FixtureHangarHooks
from cobox.fixtures.identity import IdentityError, IdentityResolver, IngestionIdentity
from cobox.fixtures.manager import (
    APP_STORES_TIMEOUT,
    BORROW_TTL_SECONDS,
    Fixture,
    FixtureError,
    FixtureManager,
    FixtureRegistry,
)
from cobox.fixtures.qdrant import QdrantFixtureError, QdrantUnavailableError
from cobox.fixtures.receipts import FixtureReceipt, ReceiptStore
from cobox.fixtures.volumes import DriverSelection, VolumeError


def checked_fixture(*args, **kwargs):
    return _check.checked_fixture(*args, **kwargs)


def fixture_blockers(*args, **kwargs):
    return _check.fixture_blockers(*args, **kwargs)


def same_stores(*args, **kwargs):
    return _check.same_stores(*args, **kwargs)


def fixture_drift(*args, **kwargs):
    return _drift.fixture_drift(*args, **kwargs)


def for_deployment(*args, **kwargs):
    return _drift.for_deployment(*args, **kwargs)


def comparison(*args, **kwargs):
    return _inputs.comparison(*args, **kwargs)


def differing_contents(*args, **kwargs):
    return _inputs.differing_contents(*args, **kwargs)


def resolve_inputs(*args, **kwargs):
    return _inputs.resolve_inputs(*args, **kwargs)


def backfill_box_stamps(*args, **kwargs):
    return _manager.backfill_box_stamps(*args, **kwargs)


def binding_for(*args, **kwargs):
    return _manager.binding_for(*args, **kwargs)


def check_database(*args, **kwargs):
    return _manager.check_database(*args, **kwargs)


def clone_fixture_databases(*args, **kwargs):
    return _manager.clone_fixture_databases(*args, **kwargs)


def database_existence(*args, **kwargs):
    return _manager.database_existence(*args, **kwargs)


def default_repository(*args, **kwargs):
    return _manager.default_repository(*args, **kwargs)


def default_revision(*args, **kwargs):
    return _manager.default_revision(*args, **kwargs)


def drop_clone_databases(*args, **kwargs):
    return _manager.drop_clone_databases(*args, **kwargs)


def initialize_box_fixture_owners(*args, **kwargs):
    return _manager.initialize_box_fixture_owners(*args, **kwargs)


def matching(*args, **kwargs):
    return _manager.matching(*args, **kwargs)


def pinned_revision(*args, **kwargs):
    return _manager.pinned_revision(*args, **kwargs)


def postgres_sql(*args, **kwargs):
    return _manager.postgres_sql(*args, **kwargs)


def read_database_stamp(*args, **kwargs):
    return _manager.read_database_stamp(*args, **kwargs)


def read_fixture_recipe(*args, **kwargs):
    return _manager.read_fixture_recipe(*args, **kwargs)


def require_same_stores(*args, **kwargs):
    return _manager.require_same_stores(*args, **kwargs)


def stamp_database(*args, **kwargs):
    return _manager.stamp_database(*args, **kwargs)


def adopt_qdrant_collections(*args, **kwargs):
    return _qdrant.adopt_collections(*args, **kwargs)


def attach_qdrant(*args, **kwargs):
    return _qdrant.attach(*args, **kwargs)


def check_qdrant_collection(*args, **kwargs):
    return _qdrant.check_collection(*args, **kwargs)


def delete_qdrant_collection(*args, **kwargs):
    return _qdrant._delete_collection(*args, **kwargs)


def detach_qdrant(*args, **kwargs):
    return _qdrant.detach(*args, **kwargs)


def qdrant_added_payload_indexes(*args, **kwargs):
    return _qdrant.added_payload_indexes(*args, **kwargs)


def qdrant_aliases(*args, **kwargs):
    return _qdrant._aliases(*args, **kwargs)


def qdrant_client_for_instance(*args, **kwargs):
    return _qdrant.client_for_instance(*args, **kwargs)


def qdrant_collection(*args, **kwargs):
    return _qdrant._collection(*args, **kwargs)


def qdrant_config_for_instance(*args, **kwargs):
    return _qdrant.config_for_instance(*args, **kwargs)


def qdrant_fixture_collection(*args, **kwargs):
    return _qdrant._fixture_collection(*args, **kwargs)


def qdrant_request(*args, **kwargs):
    return _qdrant._request(*args, **kwargs)


def qdrant_shared_client(*args, **kwargs):
    return _qdrant.shared_client(*args, **kwargs)


def read_qdrant_manifest(*args, **kwargs):
    return _qdrant._manifest(*args, **kwargs)


def validate_qdrant_attach(*args, **kwargs):
    return _qdrant.validate_attach(*args, **kwargs)


def validate_qdrant_name(*args, **kwargs):
    return _qdrant._name(*args, **kwargs)


def verify_qdrant_attachment(*args, **kwargs):
    return _qdrant.verify(*args, **kwargs)


def record_verification_success(*args, **kwargs):
    return _readiness.record_verification_success(*args, **kwargs)


def verify_qdrant(*args, **kwargs):
    return _readiness.verify_qdrant(*args, **kwargs)


def capture_fixture_volume(*args, **kwargs):
    return _volumes.capture_fixture_volume(*args, **kwargs)


def clone_fixture_volume(*args, **kwargs):
    return _volumes.clone_fixture_volume(*args, **kwargs)


def create_deployment_volume(*args, **kwargs):
    return _volumes.create_deployment_volume(*args, **kwargs)


def detect_volume_driver(*args, **kwargs):
    return _volumes.detect_driver(*args, **kwargs)


def drop_deployment_volumes(*args, **kwargs):
    return _volumes.drop_deployment_volumes(*args, **kwargs)


def drop_fixture_volumes(*args, **kwargs):
    return _volumes.drop_fixture_volumes(*args, **kwargs)


def drop_volume(*args, **kwargs):
    return _volumes.drop_volume(*args, **kwargs)


def scan_cow_root_volumes(*args, **kwargs):
    return _volumes.scan_cow_root_volumes(*args, **kwargs)


def volume_env_name(*args, **kwargs):
    return _volumes.volume_env_name(*args, **kwargs)


def volume_env_vars(*args, **kwargs):
    return _volumes.volume_env_vars(*args, **kwargs)


__all__ = [
    "APP_STORES_TIMEOUT",
    "BORROW_TTL_SECONDS",
    "DriverSelection",
    "Fixture",
    "FixtureError",
    "FixtureHangarHooks",
    "FixtureManager",
    "FixtureReceipt",
    "FixtureRegistry",
    "IdentityError",
    "IdentityResolver",
    "IngestionIdentity",
    "QdrantFixtureError",
    "QdrantUnavailableError",
    "ReceiptStore",
    "VolumeError",
    "adopt_qdrant_collections",
    "attach_qdrant",
    "backfill_box_stamps",
    "binding_for",
    "capture_fixture_volume",
    "check_database",
    "check_qdrant_collection",
    "checked_fixture",
    "clone_fixture_databases",
    "clone_fixture_volume",
    "comparison",
    "create_deployment_volume",
    "database_existence",
    "default_repository",
    "default_revision",
    "delete_qdrant_collection",
    "detach_qdrant",
    "detect_volume_driver",
    "differing_contents",
    "drop_clone_databases",
    "drop_deployment_volumes",
    "drop_fixture_volumes",
    "drop_volume",
    "fixture_blockers",
    "fixture_drift",
    "for_deployment",
    "initialize_box_fixture_owners",
    "matching",
    "pinned_revision",
    "postgres_sql",
    "qdrant_added_payload_indexes",
    "qdrant_aliases",
    "qdrant_client_for_instance",
    "qdrant_collection",
    "qdrant_config_for_instance",
    "qdrant_fixture_collection",
    "qdrant_request",
    "qdrant_shared_client",
    "read_database_stamp",
    "read_fixture_recipe",
    "read_qdrant_manifest",
    "record_verification_success",
    "require_same_stores",
    "resolve_inputs",
    "same_stores",
    "scan_cow_root_volumes",
    "stamp_database",
    "validate_qdrant_attach",
    "validate_qdrant_name",
    "verify_qdrant",
    "verify_qdrant_attachment",
    "volume_env_name",
    "volume_env_vars",
]
