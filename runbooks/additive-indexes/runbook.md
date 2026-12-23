# Add payload indexes from recorded fixture facts

Follow [runbook rules](../RULES.md). Use scenario fixtures and fake Qdrant or
scenario-owned collections. Never edit an immutable fixture in place; copy its
artifacts into a separate test fixture when constructing invalid evidence.

1. Read the fixture's `qdrant.json`. Require every collection to carry `family`
   and `spec`, without replication settings. Record snapshot checksums.
2. In a scenario child revision, add one payload index to `describe.qdrant`.
   Run `cobox deploy --rev "$TARGET_REV" --fixture "$FIXTURE_ID" --fork --source "$COBOX_APP_CHECKOUT" --dry-run --json`.
   Require compatibility and the added index in `fixture_drift.summary`.
3. Repeat without dry-run. Require collection creation from the target spec,
   shard restore and completed index creation before the alias switch. Require
   `fixture.qdrant_indexes_added`, passing alias/count checks and readiness.
4. Run `cobox fixture verify "$INSTANCE"`. Require a passing receipt.
   Rehash the source snapshots and require the original checksums.
5. Test a removed index, changed option and changed vector config in separate
   target revisions. Require `qdrant_spec_incompatible` before clone or start.
6. Test a copied fixture missing `spec`. Require `evidence_missing`, no rebuild,
   no deletion, and no read of its source revision. Repeat with the fixture's
   source commit unavailable; complete recorded facts must remain usable.
