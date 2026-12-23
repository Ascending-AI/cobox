# Adapter retarget safety check

Follow [runbook rules](../RULES.md) and the
[retarget contract](../../docs/app-contract.md). App-specific quiet checks live
in the adapter. cobox's compatibility check option delegates to that check.

1. Record `cobox show "$INSTANCE" --json` for a scenario-owned deployment.
   Require a non-legacy row and record its checkout, namespace and database map.
   Set `X` to a child revision of its checkout that implements the app contract,
   committed in a scenario-owned clone `$REPO`. Route the adapter through a
   scenario wrapper committed in both revisions, so later steps can change its
   answers without dirtying the fork.
2. Run `cobox check --retarget-safe "$INSTANCE" --rev "$X" --repo "$REPO" --json`
   against the isolated daemon's config. Without `--repo`, cobox reads `X` from
   the fork and fails with `revision X has no cobox.yaml` when the fork lacks it.
   Require the adapter's retarget result, and require the `retarget check` call
   to pass the recorded checkout, namespace and databases; no names may come from
   an inspection path. If the application reports blocking work in flight,
   require its reason verbatim; repeat with a deadline until it allows retargeting.
3. Make the adapter answer `allowed: false` with a distinct app-owned
   reason. Repeat. Require exit 1, refusal with that reason and no checkout change.
   Make it answer `allowed: true` with a warning reason. Require exit 0 and that
   reason in both text and JSON output.
4. Make the adapter exit nonzero. Repeat. Require an unknown diagnostic with
   subcommand, checkout, revision, stderr tail and reproduction command, and exit 3.
   Require no stop, retarget apply or resource deletion.
5. Run `cobox check --retarget-safe "$INSTANCE" --rev "$X" --repo "$REPO" --wait 5m --json`.
   Require `--wait 300` in the adapter call and the same recorded namespace and databases.
