from __future__ import annotations

import copy
import functools
import hashlib
import json
import os
from email import policy
from email.parser import BytesParser
from pathlib import Path

import httpx
import pytest

from cobox.fixtures import qdrant as qf

COBOX_SOURCE = Path(__file__).resolve().parents[1] / "src/cobox"
INDEX_SCHEMAS = {
    "keyword": {"type": "keyword", "is_tenant": True, "on_disk": True},
    "integer": {
        "type": "integer",
        "lookup": False,
        "range": True,
        "is_principal": True,
        "on_disk": True,
    },
    "float": {"type": "float", "is_principal": True, "on_disk": True},
    "bool": {"type": "bool", "on_disk": True},
    "geo": {"type": "geo", "on_disk": True},
    "text": {
        "type": "text",
        "tokenizer": "word",
        "min_token_len": 2,
        "max_token_len": 20,
        "lowercase": True,
        "ascii_folding": True,
        "phrase_matching": True,
        "stopwords": {"languages": ["english"], "custom": ["example"]},
        "stemmer": {"type": "snowball", "language": "english"},
        "on_disk": True,
    },
    "datetime": {"type": "datetime", "is_principal": True, "on_disk": True},
    "uuid": {"type": "uuid", "is_tenant": True, "on_disk": True},
}


def collection_info(spec):
    return {
        "config": {
            "params": {
                key: copy.deepcopy(spec[key])
                for key in (
                    "vectors",
                    "sparse_vectors",
                    "sharding_method",
                    "replication_factor",
                    "write_consistency_factor",
                    "payload",
                )
            },
            "hnsw_config": {**spec["hnsw_config"], "full_scan_threshold": 10000},
            "quantization_config": spec["quantization_config"],
        },
        "payload_schema": {
            field: {
                "data_type": schema if isinstance(schema, str) else schema["type"],
                "params": None if isinstance(schema, str) else copy.deepcopy(schema),
                "points": 2,
            }
            for field, schema in spec["payload_indexes"].items()
        },
    }


def test_collection_spec_payload_index_types_are_supported(collection_spec):
    spec = json.loads(collection_spec.read_text())
    declared_types = {
        schema if isinstance(schema, str) else schema["type"]
        for schema in spec["payload_indexes"].values()
    }
    assert declared_types <= qf.PAYLOAD_INDEX_TYPES
    assert set(INDEX_SCHEMAS) == qf.PAYLOAD_INDEX_TYPES


@pytest.mark.parametrize("kind", INDEX_SCHEMAS)
@pytest.mark.parametrize("form", ["string", "type_only", "options"])
def test_payload_index_schema_forms(collection_spec, kind, form):
    spec = qf._declared_spec(1, 1, json.loads(collection_spec.read_text()))
    schema = {"string": kind, "type_only": {"type": kind}, "options": INDEX_SCHEMAS[kind]}[form]
    spec["payload_indexes"] = {"field": schema}
    info = collection_info(spec)
    if info["payload_schema"]["field"]["params"] is not None:
        info["payload_schema"]["field"]["params"]["enable_hnsw"] = True
    assert qf._config_fingerprint(info, spec) == qf._digest(spec)
    info["payload_schema"]["field"]["data_type"] = "wrong"
    with pytest.raises(qf.QdrantFixtureError, match="index field differs"):
        qf._config_fingerprint(info, spec)


@pytest.mark.parametrize(
    "schema,option",
    [
        (schema, option)
        for schema in INDEX_SCHEMAS.values()
        for option in schema
        if option != "type"
    ],
)
def test_declared_payload_index_options_are_checked(collection_spec, schema, option):
    spec = qf._declared_spec(1, 1, json.loads(collection_spec.read_text()))
    spec["payload_indexes"] = {"field": schema}
    info = collection_info(spec)
    del info["payload_schema"]["field"]["params"][option]
    with pytest.raises(qf.QdrantFixtureError, match=f"index field {option} differs"):
        qf._config_fingerprint(info, spec)


def test_unsupported_payload_index_type_fails_explicitly(collection_spec):
    spec = qf._declared_spec(1, 1, json.loads(collection_spec.read_text()))
    spec["payload_indexes"] = {"field": "unsupported"}
    with pytest.raises(qf.QdrantFixtureError, match="unsupported Qdrant payload index type"):
        qf._config_fingerprint(collection_info(spec), spec)


@pytest.mark.parametrize(
    "additive,index_status", [(False, "completed"), (True, "completed"), (True, "acknowledged")]
)
@pytest.mark.parametrize(
    "artifact_state", ["intact", "missing_collection", "corrupt_collection", "corrupt_shard"]
)
@pytest.mark.parametrize("all_types", [False, True], ids=["collection-spec", "all-index-types"])
def test_capture_and_restore_round_trip_payload_indexes(
    collection_spec,
    tmp_path,
    all_types,
    additive,
    index_status,
    monkeypatch,
    artifact_state,
    managed,
):
    deployment = managed("target")
    spec_path = collection_spec
    if all_types:
        declared = json.loads(collection_spec.read_text())
        declared["payload_indexes"].update(INDEX_SCHEMAS)
        spec_path = tmp_path / "spec.json"
        spec_path.write_text(json.dumps(declared))
    spec = qf._declared_spec(1, 1, json.loads(spec_path.read_text()))
    source_decl = {
        "alias_prefix": "fake_source_",
        "collections": [
            {
                "family": "docs",
                "spec": {
                    k: v
                    for k, v in spec.items()
                    if k not in {"replication_factor", "write_consistency_factor"}
                },
            }
        ],
    }
    target_decl = {**source_decl, "alias_prefix": "fake_target_"}
    source = "source_collection"
    source_info = collection_info(spec)
    collections = {source: source_info}
    aliases = {"fake_source_docs__space": source}
    snapshots = {}
    shards = {source: [{"shard_key": "tenant", "shard_id": 7}]}
    indexed = []
    uploads = []
    events = []

    def respond(request):
        path = request.url.path
        method = request.method
        if path == "/":
            return httpx.Response(200, json={"version": "test-qdrant"})
        if path == "/aliases":
            result = {
                "aliases": [
                    {"alias_name": alias, "collection_name": name}
                    for alias, name in aliases.items()
                ]
            }
        elif path == "/collections/aliases":
            for action in json.loads(request.content)["actions"]:
                if "create_alias" in action:
                    entry = action["create_alias"]
                    aliases[entry["alias_name"]] = entry["collection_name"]
                else:
                    del aliases[action["delete_alias"]["alias_name"]]
            result = True
        else:
            name = path.split("/")[2]
            if path.endswith("/snapshots/upload"):
                message = BytesParser(policy=policy.default).parsebytes(
                    f"Content-Type: {request.headers['content-type']}\r\n\r\n".encode()
                    + request.content
                )
                data = next(message.iter_parts()).get_payload(decode=True)
                assert "/shards/" in path
                assert data == b"shard-snapshot"
                assert indexed == list(spec["payload_indexes"])
                uploads.append(path)
                result = True
            elif method == "GET" and path in snapshots:
                return httpx.Response(200, content=snapshots[path])
            elif method == "DELETE" and path in snapshots:
                del snapshots[path]
                result = True
            elif method == "POST" and path.endswith("/snapshots"):
                snapshots[f"{path}/snapshot"] = (
                    b"shard-snapshot"
                    if "/shards/" in path
                    else json.dumps(collections[name]).encode()
                )
                result = {"name": "snapshot"}
            elif path.endswith("/index") and method == "PUT":
                assert request.url.params["wait"] == "true"
                body = json.loads(request.content)
                field, schema = body["field_name"], body["field_schema"]
                indexed.append(field)
                collections[name]["payload_schema"][field] = {
                    "data_type": schema if isinstance(schema, str) else schema["type"],
                    "params": None if isinstance(schema, str) else schema,
                    "points": 2,
                }
                result = {"status": index_status if field.startswith("extra_") else "completed"}
            elif method == "PUT" and path == f"/collections/{name}":
                create = json.loads(request.content)
                assert create["replication_factor"] == 1
                assert create["write_consistency_factor"] == 1
                assert create["metadata"] == {
                    "cobox": {"daemon": "box", "deployment": deployment.uid}
                }
                create["payload_indexes"] = {}
                collections[name] = collection_info(create)
                collections[name]["metadata"] = create["metadata"]
                shards[name] = []
                result = True
            elif method == "DELETE":
                del collections[name]
                result = True
            elif path.endswith("/shards") and method == "PUT":
                body = json.loads(request.content)
                shards[name].append({"shard_key": body["shard_key"], "shard_id": 42})
                result = True
            elif path.endswith("/cluster"):
                result = {"local_shards": shards[name], "remote_shards": []}
            elif path.endswith("/points/count"):
                assert json.loads(request.content)["exact"] is True
                result = {"count": 2}
            elif method == "GET":
                if name not in collections:
                    return httpx.Response(404)
                result = collections[name]
            else:
                pytest.fail(f"unexpected request: {method} {path}")
        return httpx.Response(200, json={"status": "ok", "result": result})

    with httpx.Client(
        base_url="http://qdrant.test", transport=httpx.MockTransport(respond)
    ) as client:
        manifest = qf.capture(client, "source", tmp_path, qdrant=source_decl)
        entry = manifest["collections"][0]
        assert entry["config_fingerprint"] == qf._digest(spec)
        assert entry["family"] == "docs"
        assert entry["spec"] == source_decl["collections"][0]["spec"]
        assert "replication_factor" not in entry["spec"]
        assert snapshots == {}
        # Backfilled declarations may carry a different shared-infrastructure policy.
        # Cobox's explicit creation policy must override these recorded values.
        entry["spec"].update(replication_factor=2, write_consistency_factor=2)
        (tmp_path / "qdrant.json").write_text(json.dumps(manifest))
        original_manifest = (tmp_path / "qdrant.json").read_bytes()
        target_decl["collections"][0]["spec"].update(
            replication_factor=2, write_consistency_factor=2
        )
        if additive:
            target_spec = copy.deepcopy(spec)
            target_spec["payload_indexes"].update(
                {"extra_keyword": "keyword", "extra_text": INDEX_SCHEMAS["text"]}
            )
            spec_path = tmp_path / "target.json"
            spec_path.write_text(json.dumps(target_spec))
            target_decl = {
                **target_decl,
                "collections": [
                    {
                        "family": "docs",
                        "spec": {
                            k: v
                            for k, v in target_spec.items()
                            if k not in {"replication_factor", "write_consistency_factor"}
                        },
                    }
                ],
            }
        collection_snapshot = tmp_path / entry["snapshot"]
        if artifact_state == "missing_collection":
            collection_snapshot.unlink()
        elif artifact_state == "corrupt_collection":
            collection_snapshot.write_bytes(b"corrupt")
        elif artifact_state == "corrupt_shard":
            (tmp_path / entry["shards"][0]["snapshot"]).write_bytes(b"corrupt")
        original_open = Path.open

        def forbid_collection_read(path, *args, **kwargs):
            assert path != collection_snapshot, "attach read the collection snapshot"
            return original_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", forbid_collection_read)
        if index_status != "completed" or artifact_state == "corrupt_shard":
            with pytest.raises(
                qf.QdrantFixtureError,
                match="checksum differs"
                if artifact_state == "corrupt_shard"
                else "did not complete",
            ):
                qf.attach(
                    client,
                    "fixture",
                    "target",
                    tmp_path,
                    qdrant=target_decl,
                    on_indexes_added=lambda *args: events.append(args),
                )
            assert list(collections) == [source]
            assert "fake_target_docs__space" not in aliases
            assert events == []
            assert (tmp_path / "qdrant.json").read_bytes() == original_manifest
            return
        restored = qf.attach(
            client,
            "fixture",
            "target",
            tmp_path,
            qdrant=target_decl,
            on_indexes_added=lambda *args: events.append(args),
        )
        assert len(restored) == 1
        assert len(uploads) == 1
        assert (tmp_path / "qdrant.json").read_bytes() == original_manifest
        assert aliases["fake_target_docs__space"] == restored[0]
        if additive:
            assert [field for field in indexed if field.startswith("extra_")] == [
                "extra_keyword",
                "extra_text",
            ]
            assert events == [(restored[0], ["extra_keyword", "extra_text"])]
        else:
            assert set(indexed) == set(spec["payload_indexes"])
            assert events == []
            assert {
                k: {a: b for a, b in v.items() if a != "points"}
                for k, v in collections[restored[0]]["payload_schema"].items()
            } == {
                k: {a: b for a, b in v.items() if a != "points"}
                for k, v in source_info["payload_schema"].items()
            }
        verify = functools.partial(
            qf.verify,
            client,
            "fixture",
            "target",
            tmp_path,
            qdrant=target_decl,
        )
        (tmp_path / "receipt.json").write_text(
            json.dumps({"tenant_counts": {"chunks": {"tenant": 2}}})
        )
        verify()
        field = "people_names"
        collections[restored[0]]["payload_schema"][field]["params"]["phrase_matching"] = False
        with pytest.raises(qf.QdrantFixtureError, match=f"index {field} phrase_matching differs"):
            verify()


@pytest.mark.parametrize(
    "change",
    ["unchanged", "mtime", "size", "inode", "corrupt_cache", "unreadable_cache", "no_cache"],
)
def test_snapshot_checksum_cache(tmp_path, monkeypatch, change):
    snapshot = tmp_path / "qdrant-0-shard-7.snapshot"
    snapshot.write_bytes(b"snapshot")
    cache = tmp_path / "checksums.json"
    checksum = hashlib.sha256(snapshot.read_bytes()).hexdigest()
    qf._checked_snapshot(tmp_path, snapshot.name, checksum, cache)
    real_sha256 = hashlib.sha256
    calls = []

    def count_hash(*args):
        calls.append(True)
        return real_sha256(*args)

    monkeypatch.setattr(qf.hashlib, "sha256", count_hash)
    if change == "mtime":
        stat = snapshot.stat()
        os.utime(snapshot, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1))
    elif change == "size":
        snapshot.write_bytes(b"longer snapshot")
        checksum = real_sha256(b"longer snapshot").hexdigest()
    elif change == "inode":
        replacement = tmp_path / "replacement"
        replacement.write_bytes(b"snapshot")
        replacement.replace(snapshot)
    elif change == "corrupt_cache":
        cache.write_text("{broken")
    elif change == "unreadable_cache":
        cache.unlink()
        cache.mkdir()
    qf._checked_snapshot(tmp_path, snapshot.name, checksum, None if change == "no_cache" else cache)
    assert len(calls) == (0 if change == "unchanged" else 1)


def test_cached_checksum_must_match_manifest(tmp_path):
    snapshot = tmp_path / "qdrant-0-shard-7.snapshot"
    snapshot.write_bytes(b"snapshot")
    cache = tmp_path / "checksums.json"
    checksum = hashlib.sha256(b"snapshot").hexdigest()
    qf._checked_snapshot(tmp_path, snapshot.name, checksum, cache)
    entries = json.loads(cache.read_text())
    entries[str(snapshot.resolve())]["sha256"] = "wrong"
    cache.write_text(json.dumps(entries))
    with pytest.raises(qf.QdrantFixtureError, match="checksum differs"):
        qf._checked_snapshot(tmp_path, snapshot.name, checksum, cache)


@pytest.mark.parametrize("value", [None, 7, ["digest"]])
def test_cache_entry_without_string_digest_is_a_miss(tmp_path, value):
    snapshot = tmp_path / "qdrant-0-shard-7.snapshot"
    snapshot.write_bytes(b"snapshot")
    cache = tmp_path / "checksums.json"
    checksum = hashlib.sha256(b"snapshot").hexdigest()
    qf._checked_snapshot(tmp_path, snapshot.name, checksum, cache)
    entries = json.loads(cache.read_text())
    entries[str(snapshot.resolve())]["sha256"] = value
    cache.write_text(json.dumps(entries))
    qf._checked_snapshot(tmp_path, snapshot.name, checksum, cache)
    assert json.loads(cache.read_text())[str(snapshot.resolve())]["sha256"] == checksum


def test_failing_checksum_is_not_cached(tmp_path):
    snapshot = tmp_path / "qdrant-0-shard-7.snapshot"
    snapshot.write_bytes(b"snapshot")
    cache = tmp_path / "checksums.json"
    cache.write_text(json.dumps({"other": {"sha256": "retained"}}))
    with pytest.raises(qf.QdrantFixtureError, match="checksum differs"):
        qf._checked_snapshot(tmp_path, snapshot.name, "wrong", cache)
    assert json.loads(cache.read_text()) == {"other": {"sha256": "retained"}}


def test_checksum_cache_merges_latest_entries(tmp_path, monkeypatch):
    snapshot = tmp_path / "qdrant-0-shard-7.snapshot"
    snapshot.write_bytes(b"snapshot")
    cache = tmp_path / "checksums.json"
    checksum = hashlib.sha256(b"snapshot").hexdigest()
    original = qf._save_checksum

    def concurrent_write(path, key, entry):
        path.write_text(json.dumps({"other": {"sha256": "retained"}}))
        original(path, key, entry)

    monkeypatch.setattr(qf, "_save_checksum", concurrent_write)
    qf._checked_snapshot(tmp_path, snapshot.name, checksum, cache)
    entries = json.loads(cache.read_text())
    assert entries["other"] == {"sha256": "retained"}
    assert entries[str(snapshot.resolve())]["sha256"] == checksum
