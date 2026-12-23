"""Fixture artifact, volume, store and adapter compatibility checks."""

from __future__ import annotations

import json
from pathlib import Path

from cobox.core import attempts, infra, ownership
from cobox.fixtures.qdrant import QdrantFixtureError
from cobox.fixtures.qdrant import _manifest as read_qdrant_manifest
from cobox.hangar.app import AdapterUnknown


def same_stores(config, row, binding) -> bool:
    return binding is None or infra.same_stores(config, row, binding)


def fixture_blockers(
    fixture, revision=None, source=None, target_hashes=None, binding=None, config=None
):
    blockers = []

    def block(code, reason, **evidence):
        blockers.append(
            dict(code=code, reason=reason, evidence=dict(fixture_id=fixture.id, **evidence))
        )

    if binding is not None and not same_stores(config, fixture, binding):
        # A template clones only within its own server (ADR 0023).
        block(
            "store_mismatch",
            "fixture is on other stores than the app is bound to; build one on the app's stores",
            fixture_stores={
                kind: infra.canonical_store(config, fixture, kind)
                for kind in ("postgres", "qdrant")
            },
            app_stores={
                kind: infra.canonical_store(config, binding, kind)
                for kind in ("postgres", "qdrant")
            },
        )
    if fixture.state != "ready":
        block("no_ready_fixture", "fixture is not ready", state=fixture.state)
        return blockers
    if not fixture.template_databases and not fixture.volumes:
        block("missing_templates", "fixture has no recorded template databases or volumes")
    for vol_name, vol in sorted((fixture.volumes or {}).items()):
        wrapper = Path(vol["path"])
        cow_root = Path(vol["cow_root"])
        stamp = ownership.read_volume_stamp(wrapper, cow_root=cow_root)
        if stamp.missing or stamp.error or not stamp.value:
            block(
                "missing_volumes",
                f"fixture volume {vol_name!r} is missing or has an invalid stamp: "
                f"{stamp.error or 'missing'}",
                volume=vol_name,
            )
            continue
        if (
            stamp.value.get("kind") != "fixture"
            or stamp.value.get("fixture") != fixture.id
            or stamp.value.get("volume") != vol_name
            or (fixture.owner and stamp.daemon != fixture.owner)
        ):
            block(
                "missing_volumes",
                f"fixture volume {vol_name!r} ownership stamp does not match {fixture.id}",
                volume=vol_name,
            )
            continue
        data_path = Path(vol["data_path"])
        if vol.get("driver") != "zfs" and (not data_path.is_dir() or data_path.is_symlink()):
            block(
                "missing_volumes",
                f"fixture volume {vol_name!r} data directory missing: {data_path}",
                volume=vol_name,
            )
    try:
        artifacts = Path(fixture.artifacts_dir or "")
        if not fixture.artifacts_dir:
            raise ValueError("no artifact directory")
        receipt = json.loads((artifacts / "receipt.json").read_text())
        relative = Path(receipt["state_file"])
        required = [artifacts / relative]
        if relative.is_absolute():
            raise ValueError("unsafe state path")
        manifest_path = artifacts / "qdrant.json"
        if manifest_path.exists():
            manifest = read_qdrant_manifest(artifacts, fixture.id)
            for collection in manifest["collections"]:
                for item in collection["shards"]:
                    required.append(artifacts / item["snapshot"])
        for path in required:
            if (
                not path.resolve().is_relative_to(artifacts.resolve())
                or path.is_symlink()
                or not path.is_file()
            ):
                raise ValueError(f"missing or unsafe artifact: {path}")
    except (OSError, ValueError, KeyError, TypeError, QdrantFixtureError) as error:
        code = "evidence_missing" if "evidence_missing" in str(error) else "missing_artifacts"
        block(code, str(error))
    return blockers


@attempts.timed_step
def checked_fixture(adapter, fixture):
    directory = Path(fixture.artifacts_dir or "").resolve()
    repro = adapter.repro(["fixture", "check"], ["--artifacts", str(directory)])
    try:
        answer = adapter.fixture_check([Path(fixture.artifacts_dir or "")])
        matching = [
            entry
            for entry in answer.fixtures
            if Path(entry["artifacts"]).resolve() == Path(fixture.artifacts_dir or "").resolve()
        ]
        if len(matching) != 1:
            raise ValueError("fixture check did not answer the requested artifact directory")
        entry = matching[0]
        if not entry["compatible"] and not entry["blockers"]:
            raise ValueError("incompatible without blocker evidence")
        return [dict(blocker, source="adapter") for blocker in entry["blockers"]], entry[
            "qdrant_index_additions"
        ]
    except (AdapterUnknown, ValueError) as error:
        return [
            dict(
                code="fixture_check_unavailable",
                reason=str(error),
                evidence={"repro": getattr(error, "repro", repro)},
            )
        ], []
