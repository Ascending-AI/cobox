# Fixture attachment readiness

Follow [runbook rules](../RULES.md). Supply a scenario-owned fixture and a source
checkout implementing the [app contract](../../docs/app-contract.md). Use an
isolated daemon and fake infrastructure for failures. To inject adapter answers
into a real attached deployment, point the `adapter` in its fork's `cobox.yaml`
at a scenario wrapper that runs the real adapter and rewrites chosen answers;
cobox reads `cobox.yaml` from the fork's working tree.

1. Run `cobox deploy --rev "$TARGET_REV" --fixture "$FIXTURE_ID" --fork --source "$COBOX_APP_CHECKOUT" --json`.
   Require clone per role, artifact copy excluding snapshots, attach-state, start,
   ready, Qdrant attach, cobox checks and check-attached in contract order.
   Require a ready deployment and report `fixture_drift.summary`.
2. Run `cobox show "$INSTANCE" --json` and `cobox fixture receipts "$FIXTURE_ID" --json`.
   Require `fixture_verification=ok`, the expected target receipt and unchanged
   source fixture evidence. Inspect copied state and both cobox sidecars.
3. Make `fixture check-attached` answer `failed` with a distinct reason. Run
   `cobox fixture verify "$INSTANCE"`. Require degraded state and a failed
   receipt carrying that reason. A later ready observation must not clear it.
4. Make check-attached exit nonzero. Repeat verification. Require unchanged lifecycle
   state and no new receipt. Require unknown adapter state, unchanged verification
   evidence and the error's reproduction command. Release the lease and run
   `cobox gc --dry-run --json`; require the deployment absent from `candidates`.
   A new lease is refused until verification passes again.
5. Make check-attached answer `unchecked`. Repeat with successful recipe verify.
   Require `fixture.verify.unchecked` and the app's reason in events.
6. Restore passing answers and repeat verification. Require `ok` and recovery.
   Lease the deployment again.
7. Repeat with a mismatched alias, point count or declared collection config in
   the fake infrastructure. Require refusal before ready. An unavailable endpoint
   must preserve source snapshots and existing evidence.
8. Make `ready.qdrant_url` differ from the configured shared URL. Require no
   Qdrant attach request and a clear refusal. Repeat with unknown ready, then a
   null `ready.qdrant_url`. Require an unavailable result with no failed fixture
   evidence. Restore the URL and retry full verification before readiness.

9. Repeat reconciliation with the same unknown answer. Run `cobox events --json`
   and require one diagnostic event for that subject and cause. Change the
   adapter error and require another event. Restore passing answers and verify
   explicitly before reusing the deployment.
10. Freeze a distinct `verify_s` in the scenario fixture's `contract-recipe.json`
    and make `fixture verify` outlast it. Verify the attached fixture. Require
    `adapter timed out after <verify_s>s` and no target `fixture recipe` call: no
    inspection worktree appears under the state directory's `insp/`.
11. Release the lease and start a slow verification. While the adapter runs,
    run `cobox pause "$INSTANCE"` and `cobox destroy "$INSTANCE"`. Require both
    refused with `verify already running` and the row's state set only by the
    verification answer. Pause after it answers, then verify again. Require the
    row to remain paused and the verification refused.
12. Clear an unknown answer and make the same failure recur. Require a fresh
    diagnostic event; repeated unchanged failures must remain quiet.
