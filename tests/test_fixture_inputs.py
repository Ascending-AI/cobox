"""Recipe inputs gate selection independently of ingestion provenance."""

import json
from dataclasses import replace
from pathlib import Path

import pytest
from app_support import git, seed_fixture, submit_running

from cobox.fixtures.drift import fixture_drift
from cobox.fixtures.inputs import resolve_inputs
from cobox.fixtures.manager import FixtureError, FixtureManager, FixtureRegistry
from cobox.hangar.app.runtime import at_revision
from cobox.hangar.hooks import HangarFixtureHooks
from cobox.hangar.reuse import ReuseBlocked, decide_reuse

TARGET = "opaque:target-corpus"


def answer(inputs=TARGET, summary="target release"):
    return {"schema": 1, "inputs": inputs, "summary": summary}


def record(ledger, fixture, inputs, summary="stored release"):
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET inputs=?, inputs_summary=? WHERE id=?",
            (inputs, summary, fixture.id),
        )


def decide(config, ledger, source, revision, **options):
    return decide_reuse(
        registry=FixtureRegistry(ledger.database, config),
        resolver=FixtureManager(
            config, ledger.database, hooks=HangarFixtureHooks()
        ).identity_resolver,
        ledger=ledger,
        config=replace(config, repository=source),
        source=source,
        revision=revision,
        **options,
    )


def test_matching_inputs_reuse_despite_different_ingestion_identity(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    record(ledger, fixture, TARGET)
    adapter_overrides(
        **{
            "fixture inputs": {"json": answer()},
            "identity": {
                "json": {
                    "schema": 1,
                    "identity": "different:producer",
                    "paths": [],
                    "migrations_tree": "MISSING",
                }
            },
        }
    )
    result = decide(config, ledger, app_repo, app_revision, recipe="corpus")
    assert result["fixture"]["id"] == fixture.id
    assert result["blockers"] == []
    assert result["fixture_drift"]["inputs_match"] is True
    assert result["fixture_drift"]["identity_matches"] is False
    assert "Inputs match" in result["fixture_drift"]["summary"]


def test_different_inputs_block_without_work_and_explain_next_command(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    record(ledger, fixture, "opaque:other")
    adapter_overrides(**{"fixture inputs": {"json": answer()}})
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, recipe="corpus")
    result = caught.value.result
    blocker = result["blockers"][0]
    assert blocker["code"] == "inputs_changed"
    assert blocker["evidence"] == dict(
        fixture_id=fixture.id,
        fixture_inputs="opaque:other",
        fixture_inputs_summary="stored release",
        target_inputs=TARGET,
        target_inputs_summary="target release",
        build_command=result["build_command"],
    )
    assert "stored release" in blocker["reason"] and "target release" in blocker["reason"]
    assert "cobox fixture build --recipe corpus --rev " in str(caught.value)
    assert (
        "Inputs differ from target: fixture opaque:other, stored release "
        f"vs target {TARGET}, target release."
    ) in result["fixture_drift"]["summary"]
    assert ledger.list_jobs() == ledger.list_leases() == ledger.list_deployments() == []


def test_different_inputs_with_equal_summaries_report_contents_and_history(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    fixture_inputs = "sha256:" + "a" * 63 + "1"
    target_inputs = "sha256:" + "a" * 63 + "2"
    summary = "corpus seed data and loaders"
    record(ledger, fixture, fixture_inputs, summary)
    adapter_overrides(**{"fixture inputs": {"json": answer(target_inputs, summary)}})
    (app_repo / "input.txt").write_text("new seed data")
    git(app_repo, "add", "input.txt")
    git(app_repo, "commit", "-qm", "Update seed data")
    revision = git(app_repo, "rev-parse", "HEAD")

    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, revision, recipe="corpus")

    result = caught.value.result
    (blocker,) = result["blockers"]
    assert blocker["code"] == "inputs_changed"
    fields = dict(
        fixture_inputs=fixture_inputs,
        fixture_inputs_summary=summary,
        target_inputs=target_inputs,
        target_inputs_summary=summary,
    )
    assert blocker["evidence"] == dict(
        fixture_id=fixture.id, **fields, build_command=result["build_command"]
    )
    message = (
        "The summaries match. The inputs' contents differ "
        f"(fixture {fixture_inputs}, target {target_inputs})."
    )
    assert blocker["reason"] == message
    drift = result["fixture_drift"]
    assert {key: drift[key] for key in fields} == fields
    assert drift["inputs_match"] is False
    history = f"1 ingestion-path commit since: {revision[:8]} Update seed data."
    assert f"{history} {message}" in drift["summary"]


def test_older_matching_inputs_are_selected_and_newer_difference_is_reported(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    older = seed_fixture(config, ledger, app_revision, fixture_id="older")
    newer = seed_fixture(config, ledger, app_revision, fixture_id="newer")
    record(ledger, older, TARGET)
    record(ledger, newer, "other")
    adapter_overrides(**{"fixture inputs": {"json": answer()}})
    result = decide(config, ledger, app_repo, app_revision, recipe="corpus")
    assert result["fixture"]["id"] == older.id
    assert "newer fixture inputs differ" in result["fixture_drift"]["summary"]
    assert newer.id in result["fixture_drift"]["summary"]


UNKNOWN = [
    {"exit_code": 1, "stderr": "inputs failed"},
    {"exit_code": 2},
    {"stdout": "not-json"},
    {"json": {"schema": 2, "inputs": TARGET}},
    {"json": {"schema": 1}},
    {"json": answer("")},
    {"json": answer(123)},
    {"sleep": 2},
]


@pytest.mark.parametrize("unknown", UNKNOWN)
def test_unknown_target_blocks_before_placements_and_is_never_cached(
    config,
    ledger,
    app_repo,
    app_revision,
    adapter_overrides,
    managed,
    monkeypatch,
    tmp_path,
    unknown,
):
    fixture = seed_fixture(config, ledger, app_revision)
    managed(fixture_id=fixture.id, target_identity="fake:abc", target_migrations_tree="MISSING")
    log = tmp_path / "calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    adapter_overrides(
        **{
            "fixture inputs": unknown,
            "fixture recipe": {
                "json": {
                    "schema": 1,
                    "recipe": {},
                    "manual": False,
                    "state_file": "state.json",
                    "timeouts": {"setup_s": 10, "prepare_s": 10, "verify_s": 10, "inputs_s": 1},
                }
            },
        }
    )
    monkeypatch.setattr(
        "cobox.hangar.reuse._placements", lambda *a, **k: pytest.fail("placement ran")
    )
    for _ in range(2):
        with pytest.raises(ReuseBlocked) as caught:
            decide(config, ledger, app_repo, app_revision, recipe="corpus")
        blocker = caught.value.result["blockers"][0]
        assert blocker["code"] == "inputs_unavailable"
        assert "worktree add --quiet --detach" in blocker["evidence"]["repro"]
        assert "--recipe corpus" in blocker["evidence"]["repro"]
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert sum(call["command"] == "fixture inputs" for call in calls) == 2
    assert not ledger.list_jobs() and not ledger.list_leases()
    assert FixtureRegistry(ledger.database).get(fixture.id).inputs is None
    with ledger.database.transaction() as connection:
        assert connection.execute("SELECT * FROM fixture_receipt").fetchall() == []


def test_backfill_records_only_owned_ledger_evidence(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    before = {p.name: p.read_bytes() for p in Path(fixture.artifacts_dir).iterdir()}
    adapter_overrides(**{"fixture inputs": {"json": answer()}})
    result = decide(config, ledger, app_repo, app_revision, recipe="corpus")
    stored = FixtureRegistry(ledger.database).get(fixture.id)
    assert stored.inputs == TARGET and stored.inputs_summary == "target release"
    assert result["fixture"]["inputs"] == TARGET
    assert before == {p.name: p.read_bytes() for p in Path(fixture.artifacts_dir).iterdir()}


def test_unknown_backfill_excludes_candidate_and_preserves_null(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    adapter_overrides(**{"fixture inputs": {"json": answer(), "stored": {"exit_code": 1}}})
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, recipe="corpus")
    missing = next(b for b in caught.value.result["blockers"] if b["code"] == "evidence_missing")
    assert all(b["code"] != "inputs_changed" for b in caught.value.result["blockers"])
    assert caught.value.result["build_command"].startswith("cobox fixture build")
    assert missing["evidence"]["fixture_id"] == fixture.id
    assert "--artifacts" in missing["evidence"]["repro"]
    assert FixtureRegistry(ledger.database).get(fixture.id).inputs is None


@pytest.mark.parametrize("target", [answer(), None])
def test_explicit_pins_allow_differing_or_unknown_inputs(
    config, ledger, app_repo, app_revision, adapter_overrides, target
):
    fixture = seed_fixture(config, ledger, app_revision)
    record(ledger, fixture, "other")
    adapter_overrides(**{"fixture inputs": {"json": target} if target else {"exit_code": 1}})
    result = decide(config, ledger, app_repo, app_revision, fixture_id=fixture.id)
    assert result["blockers"] == []
    assert result["fixture_drift"]["inputs_match"] is (False if target else None)
    assert ("Inputs differ" if target else "Inputs not compared") in result["fixture_drift"][
        "summary"
    ]


def test_borrowed_pin_backfill_is_used_without_writing_the_row(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE fixture SET owner='o123',owner_url='http://owner' WHERE id=?", (fixture.id,)
        )
    adapter_overrides(**{"fixture inputs": {"json": answer()}})
    result = decide(config, ledger, app_repo, app_revision, fixture_id=fixture.id)
    assert result["fixture_drift"]["inputs_match"] is True
    assert FixtureRegistry(ledger.database).get(fixture.id).inputs is None


def test_manual_corpora_never_ask_for_inputs(
    config, ledger, app_repo, app_revision, adapter_overrides, tmp_path, monkeypatch
):
    fixture = seed_fixture(config, ledger, app_revision, provenance="capture")
    log = tmp_path / "calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    adapter_overrides(
        **{
            "fixture recipe": {
                "json": {
                    "schema": 1,
                    "recipe": {},
                    "manual": True,
                    "state_file": "state.json",
                    "timeouts": {"setup_s": 10, "prepare_s": 10, "verify_s": 10},
                }
            },
            "fixture inputs": {"exit_code": 1},
        }
    )
    result = decide(config, ledger, app_repo, app_revision, recipe="corpus")
    assert result["fixture"]["id"] == fixture.id
    assert "Inputs not compared for captured corpora" in result["fixture_drift"]["summary"]
    assert "fixture inputs" not in [
        json.loads(line)["command"] for line in log.read_text().splitlines()
    ]


def test_stored_inputs_cache_by_resolved_artifacts_and_target_inputs_never_cache(
    config, app_repo, app_revision, tmp_path, monkeypatch, adapter_overrides
):
    log = tmp_path / "calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    directory = tmp_path / "artifacts"
    adapter_overrides(
        **{
            "fixture inputs": {
                "json": answer(),
                "recipes": {"other": {"json": answer("different")}},
                "artifacts": {str(directory): {"json": answer("stored")}},
            }
        }
    )
    with at_revision(app_repo, app_revision, config.state_dir, config) as adapter:
        assert resolve_inputs(adapter, "corpus", config.state_dir).inputs == TARGET
        assert resolve_inputs(adapter, "other", config.state_dir).inputs == "different"
        assert resolve_inputs(adapter, "corpus", config.state_dir, directory).inputs == "stored"
        assert (
            resolve_inputs(
                adapter, "corpus", config.state_dir, directory / ".." / "artifacts"
            ).inputs
            == "stored"
        )
        # Target inputs may cover data outside the repository, so the same revision can
        # answer differently and every call asks the adapter again.
        adapter_overrides(**{"fixture inputs": {"json": answer("changed")}})
        assert resolve_inputs(adapter, "corpus", config.state_dir).inputs == "changed"
    assert (
        sum(
            json.loads(line)["command"] == "fixture inputs" for line in log.read_text().splitlines()
        )
        == 4
    )


def test_build_refuses_unknown_inputs_before_claim_or_job(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    adapter_overrides(**{"fixture inputs": {"exit_code": 1}})
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    with pytest.raises(FixtureError, match="inputs_unavailable.*repro="):
        manager.schedule_build(
            recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
        )
    assert manager.registry.list() == [] and ledger.list_jobs() == []
    assert not (config.state_dir / "fixtures").exists()


@pytest.mark.parametrize("same_identity", [True, False])
@pytest.mark.parametrize("same_inputs", [True, False])
def test_pending_build_sharing_requires_identity_and_inputs_across_revisions(
    config, ledger, app_repo, app_revision, adapter_overrides, same_identity, same_inputs
):
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    first = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="one"
    )
    (app_repo / "input.txt").write_text("another revision")
    git(app_repo, "add", ".")
    git(app_repo, "commit", "-qm", "Another revision")
    overrides = {
        "identity": {
            "json": {
                "schema": 1,
                "identity": "fake:abc" if same_identity else "fake:different",
                "paths": [],
                "migrations_tree": "MISSING",
            }
        }
    }
    if not same_inputs:
        overrides["fixture inputs"] = {"json": answer("different")}
    adapter_overrides(**overrides)
    second = manager.schedule_build(recipe="corpus", revision="HEAD", source=app_repo, owner="two")
    shares = same_identity and same_inputs
    assert (first["fixture"]["id"] == second["fixture"]["id"]) is shares
    assert second["reused"] is shares
    assert len(ledger.list_jobs()) == (1 if shares else 2)
    assert first["fixture"]["inputs"] == "sha256:fake-inputs"


@pytest.mark.parametrize("identity", ["unknown:adapter failed", "legacy"])
@pytest.mark.parametrize("ready", [False, True])
@pytest.mark.parametrize("same_revision", [False, True])
def test_build_sharing_scopes_noncomparable_identity_to_revision(
    config, ledger, app_repo, app_revision, adapter_overrides, identity, ready, same_revision
):
    adapter_overrides(
        identity={
            "json": {
                "schema": 1,
                "identity": identity,
                "paths": [],
                "migrations_tree": "MISSING",
            }
        }
    )
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    first = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="one"
    )
    if ready:
        artifacts = Path(first["fixture"]["artifacts_dir"])
        (artifacts / "state.json").write_text("{}")
        (artifacts / "receipt.json").write_text(
            json.dumps({"state_file": "state.json", "recipe": {"name": "corpus"}})
        )
        manager.registry.set_templates(
            first["fixture"]["id"], {"product": "source", "audit": "audit"}
        )
        manager.registry.ready(first["fixture"]["id"], size_bytes=0)
        ledger.finish_job(first["job"]["id"], "succeeded")
    if not same_revision:
        (app_repo / "input.txt").write_text("another revision")
        git(app_repo, "add", ".")
        git(app_repo, "commit", "-qm", "Another revision")
    second = manager.schedule_build(recipe="corpus", revision="HEAD", source=app_repo, owner="two")
    assert second["reused"] is same_revision
    assert (first["fixture"]["id"] == second["fixture"]["id"]) is same_revision


def test_pending_matching_build_is_reported_when_ready_inputs_differ(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    fixture = seed_fixture(config, ledger, app_revision)
    record(ledger, fixture, "different")
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    built = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
    )
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, recipe="corpus")
    assert "a build is already running" in caught.value.result["blockers"][0]["reason"]
    assert caught.value.result["blockers"][0]["evidence"]["job"]["id"] == built["job"]["id"]
    assert "build_command" not in caught.value.result
    assert "build_command" not in caught.value.result["blockers"][0]["evidence"]


def test_standalone_drift_reports_inputs(config, ledger, app_repo, app_revision):
    fixture = seed_fixture(config, ledger, app_revision)
    drift = fixture_drift(fixture.as_dict(), app_revision, app_repo, state_dir=config.state_dir)
    assert drift["inputs_match"] is True
    assert "Inputs match" in drift["summary"]


@pytest.mark.parametrize("rung", ["share", "resume", "retarget", "attach"])
def test_unknown_inputs_gate_precedes_every_rung(
    config, ledger, app_repo, app_revision, adapter_overrides, managed, monkeypatch, rung
):
    fixture = seed_fixture(config, ledger, app_revision)
    revision = app_revision
    if rung != "attach":
        row = managed(
            fixture_id=fixture.id, target_identity="fake:abc", target_migrations_tree="MISSING"
        )
        if rung == "resume":
            ledger.begin_pause(row.instance)
            ledger.record_pause_resources(row.instance, [], [])
            ledger.complete_pause(row.instance)
        elif rung == "retarget":
            (app_repo / "input.txt").write_text("target")
            git(app_repo, "add", ".")
            git(app_repo, "commit", "-qm", "Target revision")
            revision = git(app_repo, "rev-parse", "HEAD")
            # The running fork stays at its recorded revision while the target differs.
            git(app_repo, "checkout", "--detach", app_revision)
    adapter_overrides(**{"fixture inputs": {"exit_code": 1}})
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, revision, recipe="corpus")
    assert caught.value.result["blockers"][0]["code"] == "inputs_unavailable"
    assert not ledger.list_jobs() and not ledger.list_leases()
    if rung == "resume":
        assert ledger.get_deployment(row.instance).state == "paused"

    adapter_overrides(**{"fixture inputs": {"json": answer()}})
    known = decide(config, ledger, app_repo, revision, recipe="corpus")
    assert known["action"] == rung
    assert known["fixture"]["id"] == fixture.id


@pytest.mark.parametrize("same_identity", [True, False])
@pytest.mark.parametrize("same_inputs", [True, False])
def test_ready_build_reuse_requires_identity_and_inputs(
    config, ledger, app_repo, app_revision, adapter_overrides, same_identity, same_inputs
):
    fixture = seed_fixture(config, ledger, app_revision)
    record(ledger, fixture, "sha256:fake-inputs")
    adapter_overrides(
        **{
            "identity": {
                "json": {
                    "schema": 1,
                    "identity": fixture.identity if same_identity else "other:ingestion",
                    "paths": [],
                    "migrations_tree": "MISSING",
                }
            },
            "fixture inputs": {
                "json": answer("sha256:fake-inputs" if same_inputs else "different")
            },
        }
    )
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    result = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
    )
    shares = same_identity and same_inputs
    assert result["reused"] is shares
    assert (result["fixture"]["id"] == fixture.id) is shares
    assert len(ledger.list_jobs()) == (0 if shares else 1)
    original = manager.registry.get(fixture.id)
    assert original.identity == fixture.identity and original.inputs == "sha256:fake-inputs"


def test_build_recipe_does_not_bypass_inputs_because_a_capture_exists(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    seed_fixture(config, ledger, app_revision, provenance="capture")
    # The target recipe's contract, rather than a candidate's provenance,
    # determines whether recipe selection compares inputs.
    adapter_overrides(**{"fixture inputs": {"exit_code": 1}})
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, recipe="corpus")
    assert caught.value.result["blockers"][0]["code"] == "inputs_unavailable"


def test_claim_cannot_replace_active_or_ready_fixture_with_other_inputs(
    config, ledger, app_revision
):
    from cobox.fixtures.identity import IngestionIdentity

    registry = FixtureRegistry(ledger.database, config)
    identity = IngestionIdentity(app_revision, "fake:abc", "MISSING")
    fixture, _ = registry.claim(
        "corpus",
        identity,
        config.state_dir / "claim",
        "builder",
        "build",
        "claimed",
        "first-job",
        inputs="first",
    )
    for ready in (False, True):
        if ready:
            registry.ready(fixture.id, size_bytes=1, job_id="first-job")
        with pytest.raises(FixtureError, match="different inputs claim"):
            registry.claim(
                "corpus",
                identity,
                config.state_dir / "other",
                "other",
                "build",
                "claimed",
                "other-job",
                inputs="other",
            )
        stored = registry.get(fixture.id)
        assert stored.inputs == "first" and stored.job_id == "first-job"


def test_compatible_alternatives_only_include_matching_inputs(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    different = seed_fixture(config, ledger, app_revision, fixture_id="different-inputs")
    matching = seed_fixture(config, ledger, app_revision, fixture_id="matching-inputs")
    selected = seed_fixture(config, ledger, app_revision, fixture_id="selected-inputs")
    for fixture in (different, matching, selected):
        record(ledger, fixture, "other" if fixture.id == different.id else TARGET)
    adapter_overrides(
        **{
            "fixture inputs": {"json": answer()},
            "fixture check": {
                "json": {
                    "schema": 1,
                    "fixtures": [
                        {
                            "artifacts": fixture.artifacts_dir,
                            "compatible": fixture.id != selected.id,
                            "blockers": [
                                {
                                    "code": "migration_not_forward",
                                    "reason": "selected is incompatible",
                                    "evidence": {},
                                }
                            ]
                            if fixture.id == selected.id
                            else [],
                            "qdrant_index_additions": [],
                        }
                        for fixture in (different, matching, selected)
                    ],
                }
            },
        }
    )
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, recipe="corpus")
    assert caught.value.result["fixture"]["id"] == selected.id
    alternatives = caught.value.result["blockers"][0]["evidence"]["alternatives"]
    assert [fixture["fixture_id"] for fixture in alternatives] == [matching.id]


def test_pin_drift_does_not_backfill_a_failed_build_claim(config, ledger, app_repo, app_revision):
    fixture = seed_fixture(config, ledger, app_revision)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET state='failed' WHERE id=?", (fixture.id,))
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, fixture_id=fixture.id)
    assert caught.value.result["blockers"][0]["code"] == "no_ready_fixture"
    assert FixtureRegistry(ledger.database).get(fixture.id).inputs is None


def test_backfill_stops_at_first_match_and_reports_newer_unknown(
    config, ledger, app_repo, app_revision, adapter_overrides, tmp_path, monkeypatch
):
    oldest = seed_fixture(config, ledger, app_revision, fixture_id="oldest")
    matching = seed_fixture(config, ledger, app_revision, fixture_id="matching")
    unknown = seed_fixture(config, ledger, app_revision, fixture_id="unknown")
    log = tmp_path / "calls"
    monkeypatch.setenv("FAKEAPP_LOG", str(log))
    adapter_overrides(
        **{
            "fixture inputs": {
                "json": answer(),
                "artifacts": {
                    unknown.artifacts_dir: {"exit_code": 1},
                    oldest.artifacts_dir: {"exit_code": 1},
                },
            }
        }
    )
    result = decide(config, ledger, app_repo, app_revision, recipe="corpus")
    assert result["fixture"]["id"] == matching.id
    summary = result["fixture_drift"]["summary"]
    assert f"newer fixture inputs unavailable: {unknown.id}" in summary
    assert "newer fixture inputs differ" not in summary
    assert FixtureRegistry(ledger.database).get(oldest.id).inputs is None
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert sum(call["command"] == "fixture inputs" for call in calls) == 3
    assert sum(call["command"] == "fixture recipe" for call in calls) == 1
    assert not any(oldest.artifacts_dir in call["argv"] for call in calls)


def test_unknown_newest_and_differing_older_inputs_report_distinct_evidence(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    differing = seed_fixture(config, ledger, app_revision, fixture_id="different")
    record(ledger, differing, "different")
    unknown = seed_fixture(config, ledger, app_revision, fixture_id="unknown")
    adapter_overrides(**{"fixture inputs": {"json": answer(), "stored": {"exit_code": 1}}})
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, recipe="corpus")
    blockers = {b["code"]: b for b in caught.value.result["blockers"]}
    assert blockers["evidence_missing"]["evidence"]["fixture_id"] == unknown.id
    assert blockers["inputs_changed"]["evidence"]["fixture_id"] == differing.id
    assert blockers["inputs_changed"]["evidence"]["fixture_inputs"] == "different"


def test_invalid_cached_inputs_are_requeried(
    config, app_repo, app_revision, tmp_path, adapter_overrides
):
    directory = tmp_path / "artifacts"
    with at_revision(app_repo, app_revision, config.state_dir, config) as adapter:
        stored = resolve_inputs(adapter, "corpus", config.state_dir, directory)
        assert stored.inputs == "sha256:fake-inputs"
        cache = next((config.state_dir / "fixture-inputs").glob("*.json"))
        cache.write_text(json.dumps({"schema": 1, "inputs": ""}))
        adapter_overrides(**{"fixture inputs": {"json": answer()}})
        assert resolve_inputs(adapter, "corpus", config.state_dir, directory).inputs == TARGET
        assert json.loads(cache.read_text())["inputs"] == TARGET


@pytest.mark.parametrize("known", [False, True])
def test_no_fixture_summary_describes_target_inputs_without_repeating_error(
    config, ledger, app_repo, app_revision, adapter_overrides, known
):
    adapter_overrides(
        **{
            "fixture inputs": (
                {"json": answer()}
                if known
                else {"exit_code": 1, "stderr": "unique adapter failure"}
            )
        }
    )
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, recipe="corpus")
    summary = caught.value.result["fixture_drift"]["summary"]
    if known:
        assert f"Target inputs: {TARGET}, target release" in summary
        assert "fixture inputs evidence unavailable" not in summary
    else:
        assert "Inputs not compared: target fixture inputs unavailable (see blocker)" in summary
        assert "unique adapter failure" not in summary and "repro=" not in summary
        assert "unique adapter failure" in caught.value.result["blockers"][0]["reason"]


def test_selection_and_build_claims_follow_inputs_that_change_at_one_revision(
    config, ledger, app_repo, app_revision, adapter_overrides
):
    # An app's inputs may cover data outside the repository (issue #148).
    fixture = seed_fixture(config, ledger, app_revision)
    record(ledger, fixture, TARGET)
    adapter_overrides(**{"fixture inputs": {"json": answer()}})
    assert decide(config, ledger, app_repo, app_revision, recipe="corpus")["fixture"]["id"] == (
        fixture.id
    )
    manager = FixtureManager(
        config, ledger.database, job_submitter=submit_running, hooks=HangarFixtureHooks()
    )
    shared = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
    )
    assert shared["reused"] and shared["fixture"]["id"] == fixture.id

    adapter_overrides(**{"fixture inputs": {"json": answer("opaque:new-data", "new data")}})
    with pytest.raises(ReuseBlocked) as caught:
        decide(config, ledger, app_repo, app_revision, recipe="corpus")
    blocker = caught.value.result["blockers"][0]
    assert blocker["code"] == "inputs_changed"
    assert blocker["evidence"]["target_inputs"] == "opaque:new-data"
    claimed = manager.schedule_build(
        recipe="corpus", revision=app_revision, source=app_repo, owner="owner"
    )
    assert not claimed["reused"] and claimed["fixture"]["id"] != fixture.id
    assert claimed["fixture"]["inputs"] == "opaque:new-data"
