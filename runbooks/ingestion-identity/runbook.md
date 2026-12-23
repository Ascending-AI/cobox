# Adapter identity and drift

Follow [runbook rules](../RULES.md). Use a scenario-owned source repository with
`cobox.yaml`, a parent `P`, a child `X` changing one of the adapter's identity
`paths`, and a ready fixture JSON file `FIXTURE_JSON` captured at `P`.

1. Run `uv run --locked cobox ingestion-identity "$P" --repo "$COBOX_APP_CHECKOUT"`.
   Require the app's full identity and migration tree. Record the answer.
2. Run the same command again. Require the same answer and a cache entry under
   the isolated state directory's `ingestion-identities`. Require no remaining
   inspection worktree in `git -C "$COBOX_APP_CHECKOUT" worktree list`.
3. Run `uv run --locked cobox fixture drift --repo "$COBOX_APP_CHECKOUT" --revision "$X" < "$FIXTURE_JSON"`.
   Require `target_revision` to be `X`, the changed identity path commit to appear,
   and `summary` to name the fixture and drift. Report that summary.
4. In the fake app's override file, make `identity` exit nonzero. Repeat the
   identity command at an uncached revision. Require `unknown:adapter failed`,
   no cache entry and no leftover worktree. Drift must report unavailable
   identity without authorizing a build or changing the fixture.
5. Repeat with a revision missing `cobox.yaml` and one declaring an unsupported
   schema. Require refusal before an inspection directory, job or fixture exists.
   Require the diagnostic to name the revision and remedy.
