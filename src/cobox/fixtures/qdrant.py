"""Qdrant snapshot artifacts paired with cobox's PostgreSQL fixture templates."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from collections.abc import Callable
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

from cobox.core import attempts, ownership
from cobox.core import infra as stores
from cobox.core.config import load_config
from cobox.core.db import Database
from cobox.core.infra import settings
from cobox.core.ledger import Ledger
from cobox.hangar.app.runtime import in_checkout

SNAPSHOT_TIMEOUT = httpx.Timeout(300, read=1800)
PAYLOAD_INDEX_TYPES = frozenset(
    {"keyword", "integer", "float", "bool", "geo", "text", "datetime", "uuid"}
)


NAME_RE = re.compile(r"^[a-zA-Z0-9_-]+$")


class QdrantFixtureError(RuntimeError):
    pass


class QdrantUnavailableError(QdrantFixtureError):
    """Qdrant could not answer; the fixture data was not checked."""


def _unavailable(error: httpx.HTTPError) -> bool:
    return not isinstance(error, httpx.HTTPStatusError) or error.response.is_server_error


def _name(value: str) -> str:
    if not NAME_RE.fullmatch(value) or len(value.encode()) > 255:
        raise QdrantFixtureError(f"unsafe Qdrant name: {value!r}")
    return value


def _digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _declared_spec(replication, consistency, spec):
    return {**spec, "replication_factor": replication, "write_consistency_factor": consistency}


def added_payload_indexes(entry, target):
    """Compare recorded source facts, never historical source Git."""
    if not isinstance(entry.get("spec"), dict):
        raise QdrantFixtureError("evidence_missing: qdrant.json collection lacks spec")
    captured = {
        key: value
        for key, value in entry["spec"].items()
        if key not in {"replication_factor", "write_consistency_factor"}
    }
    target = {
        k: v
        for k, v in target.items()
        if k not in {"replication_factor", "write_consistency_factor"}
    }
    if entry["config_fingerprint"] != _digest(_declared_spec(1, 1, captured)):
        raise QdrantFixtureError("Qdrant recorded spec differs from capture fingerprint")

    def differences(before, after, path=""):
        if isinstance(before, dict) and isinstance(after, dict):
            changed = []
            for key in sorted(before.keys() | after.keys()):
                child = f"{path}.{key}".lstrip(".")
                if key not in before or key not in after:
                    changed.append(child)
                else:
                    changed.extend(differences(before[key], after[key], child))
            return changed
        return [] if before == after else [path]

    changed = differences(
        {k: v for k, v in captured.items() if k != "payload_indexes"},
        {k: v for k, v in target.items() if k != "payload_indexes"},
    )
    old_indexes = captured.get("payload_indexes", {})
    target_indexes = target.get("payload_indexes", {})
    for field, schema in sorted(old_indexes.items()):
        if field not in target_indexes:
            changed.append(f"payload index {field} removed")
        elif schema != target_indexes[field]:
            changed.append(f"payload index {field} changed")
    if changed:
        raise QdrantFixtureError("Qdrant non-additive spec differences: " + ", ".join(changed))
    additions = {k: v for k, v in sorted(target_indexes.items()) if k not in old_indexes}
    for field, schema in additions.items():
        kind = schema if isinstance(schema, str) else schema["type"]
        if kind not in PAYLOAD_INDEX_TYPES:
            raise QdrantFixtureError(f"unsupported Qdrant payload index type for {field}: {kind}")
    return additions


def config_for_instance(config, instance):
    """The config bound to the Qdrant store the deployment records, whatever the caller bound."""
    config = config if config is not None else load_config(create=False)
    with Database(config.database_path).transaction() as connection:
        row = connection.execute(
            "SELECT * FROM deployment WHERE instance=?", (instance,)
        ).fetchone()
    return stores.for_row(config, row) if row is not None else config


def _url_key(infra) -> str:
    if infra.table == "stores":
        return f"stores.{infra.qdrant_store}.url"
    return "infra.qdrant_url"


@contextmanager
def client_for_instance(instance, *, config=None, checkout=None, ready_answer=None):
    config = config_for_instance(config, instance)
    infra = settings(config)
    if checkout is None:
        raise QdrantFixtureError("Qdrant operation requires the deployment's recorded checkout")
    answer = (
        ready_answer if ready_answer is not None else in_checkout(checkout, config).ready(instance)
    )
    expected = infra.require("qdrant_url")
    if answer.qdrant_url is None:
        raise QdrantUnavailableError(
            f"adapter ready.qdrant_url is unknown; requires {_url_key(infra)}"
        )
    if answer.qdrant_url != expected:
        raise QdrantFixtureError(
            f"adapter ready.qdrant_url {answer.qdrant_url} does not match {_url_key(infra)} "
            f"{expected}"
        )
    with shared_client(config) as client:
        yield client


@contextmanager
def shared_client(config=None):
    """Use box infrastructure for operations on cobox-recorded collection names."""
    infra = settings(config)
    headers = {"Host": infra.qdrant_host} if infra.qdrant_host else {}
    with httpx.Client(
        base_url=infra.require("qdrant_http_url"), headers=headers, timeout=300
    ) as client:
        try:
            client.get("/healthz", timeout=3).raise_for_status()
        except httpx.HTTPError as error:
            raise QdrantUnavailableError(f"shared Qdrant is unavailable: {error}") from error
        yield client


def _request(client: httpx.Client, method: str, path: str, **kwargs: Any) -> Any:
    try:
        response = client.request(method, path, **kwargs)
        response.raise_for_status()
        payload = response.json()
    except httpx.HTTPError as error:
        failure = QdrantUnavailableError if _unavailable(error) else QdrantFixtureError
        raise failure(f"Qdrant {method} {path} failed: {error}") from error
    except ValueError as error:
        raise QdrantFixtureError(f"Qdrant {method} {path} failed: {error}") from error
    if payload.get("status") not in ("ok", "acknowledged"):
        raise QdrantFixtureError(f"Qdrant {method} {path}: {payload.get('status')}")
    return payload["result"]


def _collection(client: httpx.Client, name: str) -> dict[str, Any]:
    return _request(client, "GET", f"/collections/{quote(_name(name))}")


def _point_count(client: httpx.Client, name: str) -> int:
    return int(
        _request(
            client, "POST", f"/collections/{quote(_name(name))}/points/count", json={"exact": True}
        )["count"]
    )


def _config_fingerprint(info: dict[str, Any], spec: dict[str, Any]) -> str:
    config = info["config"]
    params = config["params"]
    for key in (
        "vectors",
        "sparse_vectors",
        "sharding_method",
        "replication_factor",
        "write_consistency_factor",
        "payload",
    ):
        if params.get(key) != spec[key]:
            raise QdrantFixtureError(f"Qdrant collection config {key} differs from declared spec")
    for key in ("m", "ef_construct"):
        if config["hnsw_config"].get(key) != spec["hnsw_config"][key]:
            raise QdrantFixtureError(f"Qdrant collection HNSW {key} differs from declared spec")
    if config.get("quantization_config") != spec["quantization_config"]:
        raise QdrantFixtureError("Qdrant collection quantization differs from declared spec")
    indexes = info["payload_schema"]
    if set(indexes) != set(spec["payload_indexes"]):
        raise QdrantFixtureError("Qdrant payload indexes differ from declared spec")
    for field, declared in spec.get("payload_indexes", {}).items():
        kind = declared if isinstance(declared, str) else declared["type"]
        if kind not in PAYLOAD_INDEX_TYPES:
            raise QdrantFixtureError(f"unsupported Qdrant payload index type: {kind}")
        if indexes[field].get("data_type") != kind:
            raise QdrantFixtureError(f"Qdrant payload index {field} differs from declared spec")
        if isinstance(declared, dict):
            # Qdrant params also include defaults the spec leaves undeclared.
            params = indexes[field].get("params") or {}
            for option, value in declared.items():
                if option != "type" and params.get(option) != value:
                    raise QdrantFixtureError(f"Qdrant payload index {field} {option} differs")
    return _digest(spec)


def _aliases(client: httpx.Client) -> dict[str, str]:
    return {
        item["alias_name"]: item["collection_name"]
        for item in _request(client, "GET", "/aliases")["aliases"]
    }


def _version(client: httpx.Client) -> str:
    try:
        response = client.get("/")
        response.raise_for_status()
        return str(response.json()["version"])
    except (httpx.HTTPError, ValueError, KeyError) as error:
        raise QdrantFixtureError("could not read Qdrant version") from error


def _local_shards(client: httpx.Client, collection: str) -> list[dict[str, Any]]:
    cluster = _request(client, "GET", f"/collections/{quote(collection)}/cluster")
    if cluster.get("remote_shards"):
        raise QdrantFixtureError("Qdrant multi-peer snapshots require per-peer capture")
    return cluster["local_shards"]


def _download_snapshot(client: httpx.Client, path: str, destination: Path) -> str:
    digest = hashlib.sha256()
    try:
        with client.stream("GET", path) as stream, destination.open("wb") as output:
            stream.raise_for_status()
            for chunk in stream.iter_bytes():
                output.write(chunk)
                digest.update(chunk)
    except httpx.HTTPError as error:
        destination.unlink(missing_ok=True)
        raise QdrantFixtureError(f"could not download Qdrant snapshot: {error}") from error
    return digest.hexdigest()


@attempts.timed_step
def capture(
    client: httpx.Client,
    instance: str,
    artifacts: Path,
    *,
    replication: int = 1,
    consistency: int = 1,
    qdrant: dict,
) -> dict[str, Any]:
    """Capture aliases declared by the source adapter, with their source facts."""
    prefix = qdrant["alias_prefix"]
    families = {item["family"]: item["spec"] for item in qdrant["collections"]}
    sources = {}
    for alias, name in _aliases(client).items():
        if alias.startswith(prefix):
            suffix = alias.removeprefix(prefix)
            family = suffix.split("__", 1)[0]
            if family in families:
                sources[alias] = name
    if families and not sources:
        raise QdrantFixtureError(f"no declared Qdrant aliases for {instance}")
    version = _version(client)
    entries = []
    snapshots: list[str] = []
    try:
        for index, (alias, collection) in enumerate(sorted(sources.items())):
            family = alias.removeprefix(prefix).split("__", 1)[0]
            declared = {
                k: v
                for k, v in families[family].items()
                if k not in {"replication_factor", "write_consistency_factor"}
            }
            spec = _declared_spec(replication, consistency, declared)
            _name(collection)
            shards = _local_shards(client, collection)
            info = _collection(client, collection)
            fingerprint = _config_fingerprint(info, spec)
            count = _point_count(client, collection)
            snapshot_base = f"/collections/{quote(collection)}/snapshots"
            snapshot = _request(client, "POST", snapshot_base, timeout=SNAPSHOT_TIMEOUT)
            snapshots.append(f"{snapshot_base}/{quote(snapshot['name'])}")
            filename = f"qdrant-{index}.snapshot"
            destination = artifacts / filename
            checksum = _download_snapshot(client, snapshots[-1], destination)
            shard_entries = []
            for shard in shards:
                shard_id = int(shard["shard_id"])
                key = shard.get("shard_key")
                if not isinstance(key, str):
                    raise QdrantFixtureError("Qdrant custom shard has no string key")
                shard_base = f"/collections/{quote(collection)}/shards/{shard_id}/snapshots"
                shard_snapshot = _request(client, "POST", shard_base, timeout=SNAPSHOT_TIMEOUT)
                snapshots.append(f"{shard_base}/{quote(shard_snapshot['name'])}")
                shard_filename = f"qdrant-{index}-shard-{shard_id}.snapshot"
                shard_checksum = _download_snapshot(
                    client, snapshots[-1], artifacts / shard_filename
                )
                shard_entries.append(
                    {
                        "key": key,
                        "source_id": shard_id,
                        "snapshot": shard_filename,
                        "snapshot_sha256": shard_checksum,
                    }
                )
            if _point_count(client, collection) != count:
                raise QdrantFixtureError(
                    f"Qdrant collection changed during fixture capture: {collection}"
                )
            entries.append(
                {
                    "alias_suffix": alias.removeprefix(prefix),
                    "family": family,
                    "spec": declared,
                    "snapshot": filename,
                    "snapshot_sha256": checksum,
                    "qdrant_version": version,
                    "config_fingerprint": fingerprint,
                    "point_count": count,
                    "shards": shard_entries,
                }
            )
    finally:
        for path in reversed(snapshots):
            _request(client, "DELETE", path)
    manifest = {"version": 1, "collections": entries}
    (artifacts / "qdrant.json").write_text(json.dumps(manifest, sort_keys=True, indent=2) + "\n")
    return manifest


def _fixture_collection(alias: str, fixture_id: str) -> str:
    return f"{_name(alias)}__fx_{hashlib.sha256(fixture_id.encode()).hexdigest()[:16]}"


def ownership_context(config=None, deployment=None, instance=None, ledger=None):
    config = config or load_config(create=False)
    ledger = ledger or Ledger(Database(config.database_path), config=config)
    if deployment is None:
        if instance is None:
            raise ownership.NotOwned("refusing Qdrant effect: deployment anchor is required")
        deployment = ledger.get_deployment(instance)
    return dict(config=config, deployment=deployment, ledger=ledger)


def check_collection(client, name, verb, *, config=None, deployment=None, ledger=None, strict=True):
    context = ownership_context(config, deployment, ledger=ledger)
    deployment = context["deployment"]
    config = context["config"]
    ledger = context["ledger"]
    try:
        response = client.get(f"/collections/{quote(_name(name))}")
        if response.status_code == 404:
            return
        response.raise_for_status()
        info = response.json()["result"]
        stamp = ownership.decode(
            info.get("metadata", info.get("config", {}).get("metadata")), envelope=True
        )
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
        stamp = ownership.Stamp(error=str(error))
    if not strict and not stamp.daemon and not stamp.error:
        ownership.check_anchor(config, deployment, verb, ledger=ledger)
        return
    ownership.check_deployment(
        stamp,
        config,
        deployment,
        verb,
        f"collection {name}",
        tool="Qdrant",
        ledger=ledger,
    )


def _set_alias(
    client: httpx.Client, alias: str, target: str, previous: str | None, **context
) -> None:
    check_collection(client, target, "repoint alias to", strict="__fx_" in target, **context)
    if previous is not None:
        check_collection(
            client, previous, "repoint alias from", strict="__fx_" in previous, **context
        )
    actions = []
    if previous is not None:
        actions.append({"delete_alias": {"alias_name": alias}})
    actions.append({"create_alias": {"alias_name": alias, "collection_name": target}})
    _request(client, "POST", "/collections/aliases", json={"actions": actions})


def _delete_collection(client: httpx.Client, collection: str, **context) -> None:
    check_collection(client, collection, "delete", **context)
    try:
        response = client.delete(f"/collections/{quote(_name(collection))}")
        if response.status_code != 404:
            response.raise_for_status()
    except httpx.HTTPError as error:
        raise QdrantFixtureError(
            f"could not delete Qdrant collection {collection}: {error}"
        ) from error


def _read_checksum_cache(path: Path) -> dict[str, Any]:
    try:
        cache = json.loads(path.read_text())
        return cache if isinstance(cache, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_checksum(path: Path, key: str, entry: dict[str, Any]) -> None:
    temporary = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            cache = _read_checksum_cache(path)
            cache[key] = entry
            json.dump(cache, stream)
        os.replace(temporary, path)
    except OSError:
        pass  # Cache availability must never prevent attachment.
    finally:
        if temporary is not None:
            with suppress(OSError):
                temporary.unlink(missing_ok=True)


def _checked_snapshot(
    artifacts: Path, filename: str, checksum: str, checksum_cache: Path | None = None
) -> Path:
    if not isinstance(filename, str) or not re.fullmatch(
        r"qdrant-\d+(?:-shard-\d+)?\.snapshot", filename
    ):
        raise QdrantFixtureError("invalid Qdrant snapshot filename")
    snapshot = artifacts / filename
    if snapshot.is_symlink() or not snapshot.is_file():
        raise QdrantFixtureError("unsafe or missing Qdrant snapshot")
    key = str(snapshot.resolve())
    with snapshot.open("rb") as stream:
        stat = os.fstat(stream.fileno())
        identity = {
            field: getattr(stat, field) for field in ("st_dev", "st_ino", "st_size", "st_mtime_ns")
        }
        cached = _read_checksum_cache(checksum_cache).get(key) if checksum_cache else None
        hit = (
            isinstance(cached, dict)
            and isinstance(cached.get("sha256"), str)
            and all(cached.get(k) == v for k, v in identity.items())
        )
        if hit:
            digest = cached.get("sha256")
        else:
            hasher = hashlib.sha256()
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                hasher.update(chunk)
            digest = hasher.hexdigest()
    if digest != checksum:
        raise QdrantFixtureError("Qdrant fixture snapshot checksum differs")
    if checksum_cache is not None and not hit:
        _save_checksum(checksum_cache, key, {**identity, "sha256": digest})
    return snapshot


def _manifest(artifacts: Path, fixture_id: str) -> dict[str, Any]:
    path = artifacts / "qdrant.json"
    if not path.is_file():
        raise QdrantFixtureError(
            f"fixture {fixture_id} has no recorded Qdrant state; preserve and inspect its evidence"
        )
    try:
        manifest = json.loads(path.read_text())
        collections = manifest["collections"]
        if manifest["version"] != 1 or not isinstance(collections, list) or not collections:
            raise ValueError("wrong version or empty collection list")
        for entry in collections:
            if not isinstance(entry["alias_suffix"], str):
                raise ValueError("invalid alias suffix")
            if not isinstance(entry.get("family"), str) or not isinstance(entry.get("spec"), dict):
                raise ValueError("evidence_missing: collection lacks family or spec")
            if not entry["alias_suffix"].startswith(entry["family"] + "__"):
                raise ValueError("invalid alias family")
            if (
                not isinstance(entry["config_fingerprint"], str)
                or not isinstance(entry["point_count"], int)
                or entry["point_count"] < 0
            ):
                raise ValueError("invalid Qdrant provenance")
            if not isinstance(entry["snapshot_sha256"], str):
                raise ValueError("invalid snapshot checksum")
            if not isinstance(entry["snapshot"], str):
                raise ValueError("invalid snapshot name")
            if not isinstance(entry["shards"], list):
                raise ValueError("invalid shard list")
            for shard in entry["shards"]:
                if not isinstance(shard["key"], str) or not isinstance(shard["source_id"], int):
                    raise ValueError("invalid shard")
                if not isinstance(shard["snapshot"], str) or not isinstance(
                    shard["snapshot_sha256"], str
                ):
                    raise ValueError("invalid shard snapshot")
        return manifest
    except (OSError, ValueError, TypeError, KeyError) as error:
        raise QdrantFixtureError(f"invalid Qdrant fixture manifest: {error}") from error


@attempts.timed_step
def validate_attach(artifacts, fixture_id, *, qdrant):
    manifest = _manifest(artifacts, fixture_id)
    specs = {item["family"]: item["spec"] for item in qdrant["collections"]}
    additions = []
    for entry in manifest["collections"]:
        if entry["family"] not in specs:
            raise QdrantFixtureError(f"target does not declare Qdrant family {entry['family']!r}")
        additions.append(added_payload_indexes(entry, specs[entry["family"]]))
    return additions


@attempts.timed_step
def attach(
    client: httpx.Client,
    fixture_id: str,
    instance: str,
    artifacts: Path,
    *,
    replication: int = 1,
    consistency: int = 1,
    qdrant: dict,
    checksum_cache: Path | None = None,
    on_indexes_added: Callable[[str, list[str]], None] | None = None,
    config=None,
    deployment=None,
    ledger=None,
) -> list[str]:
    manifest = _manifest(artifacts, fixture_id)
    specs = {
        item["family"]: _declared_spec(replication, consistency, item["spec"])
        for item in qdrant["collections"]
    }
    additions = validate_attach(artifacts, fixture_id, qdrant=qdrant)
    context = ownership_context(config, deployment, instance, ledger)
    stamp = ownership.deployment_stamp(
        ownership.lock_identity(context["config"]), context["deployment"]
    )
    ownership.check_anchor(
        context["config"], context["deployment"], "attach Qdrant fixture", ledger=context["ledger"]
    )
    created: list[str] = []
    switched: list[tuple[str, str | None]] = []
    added: list[tuple[str, list[str]]] = []
    try:
        for entry, indexes in zip(manifest["collections"], additions, strict=True):
            spec = specs[entry["family"]]
            expected_fingerprint = _digest(spec)
            suffix = entry["alias_suffix"]
            alias = qdrant["alias_prefix"] + _name(suffix)
            target = _fixture_collection(alias, fixture_id)
            if client.get(f"/collections/{quote(target)}").status_code != 404:
                raise QdrantFixtureError(f"Qdrant fixture collection already exists: {target}")
            created.append(target)
            _request(
                client,
                "PUT",
                f"/collections/{quote(target)}",
                json={
                    **{key: value for key, value in spec.items() if key != "payload_indexes"},
                    "metadata": {"cobox": stamp},
                },
            )
            check_collection(client, target, "restore shards", **context)
            shards_by_key: dict[str, list[dict[str, Any]]] = {}
            for shard in entry["shards"]:
                shards_by_key.setdefault(shard["key"], []).append(shard)
            for key, shard_entries in sorted(shards_by_key.items()):
                _request(
                    client,
                    "PUT",
                    f"/collections/{quote(target)}/shards",
                    json={"shard_key": key, "shards_number": len(shard_entries)},
                )
            target_shards = _local_shards(client, target)
            target_by_key: dict[str, list[int]] = {}
            for shard in target_shards:
                target_by_key.setdefault(shard["shard_key"], []).append(int(shard["shard_id"]))
            if {key: len(value) for key, value in target_by_key.items()} != {
                key: len(value) for key, value in shards_by_key.items()
            }:
                raise QdrantFixtureError("Qdrant restored shard layout differs")
            # Index after the shard keys exist: with no shards Qdrant only acknowledges
            # an index request, and the captured indexes must exist before the restore.
            for field, schema in spec.get("payload_indexes", {}).items():
                if field in indexes:
                    continue
                result = _request(
                    client,
                    "PUT",
                    f"/collections/{quote(target)}/index?wait=true",
                    timeout=SNAPSHOT_TIMEOUT,
                    json={"field_name": field, "field_schema": schema},
                )
                if result.get("status") != "completed" and (
                    target_shards or result.get("status") != "acknowledged"
                ):
                    raise QdrantFixtureError(f"Qdrant payload index {field} did not complete")
            for key, shard_entries in shards_by_key.items():
                for shard, target_id in zip(
                    sorted(shard_entries, key=lambda item: item["source_id"]),
                    sorted(target_by_key[key]),
                    strict=True,
                ):
                    shard_snapshot = _checked_snapshot(
                        artifacts, shard["snapshot"], shard["snapshot_sha256"], checksum_cache
                    )
                    with shard_snapshot.open("rb") as data:
                        _request(
                            client,
                            "POST",
                            f"/collections/{quote(target)}/shards/{target_id}/snapshots/upload?priority=snapshot",
                            timeout=SNAPSHOT_TIMEOUT,
                            files={
                                "snapshot": (shard_snapshot.name, data, "application/octet-stream")
                            },
                        )
            for field, schema in indexes.items():
                result = _request(
                    client,
                    "PUT",
                    f"/collections/{quote(target)}/index?wait=true",
                    timeout=httpx.Timeout(300, read=1800),
                    json={"field_name": field, "field_schema": schema},
                )
                if result.get("status") != "completed":
                    raise QdrantFixtureError(f"Qdrant payload index {field} did not complete")
            check_collection(client, target, "finish shard restore", **context)
            info = _collection(client, target)
            if _config_fingerprint(info, spec) != expected_fingerprint:
                raise QdrantFixtureError(f"Qdrant restored collection config differs: {target}")
            actual_count = _point_count(client, target)
            if actual_count != entry["point_count"]:
                raise QdrantFixtureError(
                    f"Qdrant restored point count differs: {target}: "
                    f"expected {entry['point_count']}, got {actual_count}"
                )
            previous = _aliases(client).get(alias)
            switched.append((alias, previous))
            _set_alias(client, alias, target, previous, **context)
            if indexes:
                added.append((target, list(indexes)))
        if on_indexes_added is not None:
            for target, fields in added:
                on_indexes_added(target, fields)
        return created
    except Exception:
        for alias, previous in reversed(switched):
            current = _aliases(client).get(alias)
            if current is not None:
                check_collection(
                    client, current, "remove alias", strict="__fx_" in current, **context
                )
                _request(
                    client,
                    "POST",
                    "/collections/aliases",
                    json={"actions": [{"delete_alias": {"alias_name": alias}}]},
                )
            if previous is not None:
                _set_alias(client, alias, previous, None, **context)
        for target in reversed(created):
            _delete_collection(client, target, **context)
        raise


def adopt_collections(client, deployment, fixture, *, config, ledger):
    """Stamp only the recorded fixture clones, preserving other collection metadata."""
    artifacts = Path(fixture.artifacts_dir or "")
    if not (artifacts / "qdrant.json").is_file():
        return
    expected = ownership.deployment_stamp(ownership.lock_identity(config), deployment)
    for entry in _manifest(artifacts, fixture.id)["collections"]:
        alias = deployment.qdrant["alias_prefix"] + _name(entry["alias_suffix"])
        name = _fixture_collection(alias, fixture.id)
        response = client.get(f"/collections/{quote(_name(name))}")
        if response.status_code == 404:
            continue
        response.raise_for_status()
        info = response.json()["result"]
        metadata = info.get("metadata", info.get("config", {}).get("metadata")) or {}
        stamp = ownership.decode(metadata, envelope=True)
        if stamp.error or stamp.daemon:
            check_collection(
                client, name, "adopt", config=config, deployment=deployment, ledger=ledger
            )
            continue
        ownership.check_anchor(config, deployment, "adopt", ledger=ledger)
        _request(
            client,
            "PATCH",
            f"/collections/{quote(name)}",
            json={"metadata": {**metadata, "cobox": expected}},
        )


@attempts.timed_step
def detach(
    client: httpx.Client,
    fixture_id: str,
    instance: str,
    artifacts: Path,
    *,
    qdrant: dict,
    config=None,
    deployment=None,
    ledger=None,
) -> None:
    context = ownership_context(config, deployment, instance, ledger)
    manifest_path = artifacts / "qdrant.json"
    if not manifest_path.is_file():
        return
    manifest = _manifest(artifacts, fixture_id)
    for entry in manifest["collections"]:
        suffix = _name(entry["alias_suffix"])
        alias = qdrant["alias_prefix"] + suffix
        target = _fixture_collection(alias, fixture_id)
        if _aliases(client).get(alias) == target:
            check_collection(client, target, "remove alias", **context)
            _request(
                client,
                "POST",
                "/collections/aliases",
                json={"actions": [{"delete_alias": {"alias_name": alias}}]},
            )
        _delete_collection(client, target, **context)


@attempts.timed_step
def verify(
    client: httpx.Client,
    fixture_id: str,
    instance: str,
    artifacts: Path,
    *,
    replication: int = 1,
    consistency: int = 1,
    qdrant: dict,
) -> dict[str, Any]:
    manifest = _manifest(artifacts, fixture_id)
    specs = {
        item["family"]: _declared_spec(replication, consistency, item["spec"])
        for item in qdrant["collections"]
    }
    aliases = _aliases(client)
    collections = []
    for entry in manifest["collections"]:
        spec = specs[entry["family"]]
        alias = qdrant["alias_prefix"] + _name(entry["alias_suffix"])
        target = _fixture_collection(alias, fixture_id)
        actual_target = aliases.get(alias)
        if actual_target != target:
            actual_count = _point_count(client, actual_target) if actual_target else 0
            raise QdrantFixtureError(
                f"Qdrant alias {alias} targets {actual_target!r}, expected {target}; "
                f"point count expected {entry['point_count']}, got {actual_count}"
            )
        added_payload_indexes(entry, spec)
        _config_fingerprint(_collection(client, target), spec)
        actual_count = _point_count(client, target)
        if actual_count != entry["point_count"]:
            raise QdrantFixtureError(
                f"Qdrant point count differs: {target}: "
                f"expected {entry['point_count']}, got {actual_count}"
            )
        collections.append(
            {
                "alias": alias,
                "collection": target,
                "expected": entry["point_count"],
                "actual": actual_count,
            }
        )
    return {"collections": collections}
