"""Generic app contract, independent of deployment, fixture and job machinery."""

from .adapter import Adapter, AdapterUnknown
from .declarative import DeclarativeAdapter
from .inspection import inspection
from .manifest import (
    CORE_HOOKS,
    DECLARATIVE_CONTAINER_CAPABILITIES,
    DECLARATIVE_HOST_CAPABILITIES,
    OPTIONAL_CAPABILITIES,
    SUPPORTED_SCHEMA,
    AppContractError,
    AppManifest,
    UnsupportedCapability,
    read_manifest,
    read_manifest_at,
)

__all__ = [
    "CORE_HOOKS",
    "DECLARATIVE_CONTAINER_CAPABILITIES",
    "DECLARATIVE_HOST_CAPABILITIES",
    "OPTIONAL_CAPABILITIES",
    "SUPPORTED_SCHEMA",
    "Adapter",
    "AdapterUnknown",
    "AppContractError",
    "AppManifest",
    "DeclarativeAdapter",
    "UnsupportedCapability",
    "inspection",
    "read_manifest",
    "read_manifest_at",
]
