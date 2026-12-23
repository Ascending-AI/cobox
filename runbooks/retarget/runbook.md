# Retarget a warm deployment through its adapter

Follow [runbook rules](../RULES.md). Supply a scenario-owned cobox fork at `P`,
a clean source with child revision `X`, and one selected ready fixture. Both
revisions must implement the [app contract](../../docs/app-contract.md). Commit
`P`, `X` and every scenario target in a scenario-owned clone passed as `--source`,
and route the adapter through a scenario wrapper committed in `P`, so injected
answers never dirty the fork.

Pass `--instance "$INSTANCE"` to every deploy that is not a dry run. Without it, a
refused retarget falls back to attaching a new deployment. The application may
report blocking work in flight after an attach or a failed retarget. Require its
reason verbatim. A named deploy waits for that work to drain during planning.

1. Run `cobox show "$INSTANCE" --json`. Require `ready`, non-legacy,
   `fork_created=true`, no protection or pin, and the expected fixture and build
   mode. Save checkout, namespace, database map, ports, Qdrant alias prefix and
   incarnation `uid`, plus the daemon id from `cobox status --json`.
2. Run `cobox release --instance "$INSTANCE" --owner "$OWNER" --all`.
   Require no live lease or active work job on that instance.
3. Run `cobox deploy --rev "$X" --fixture "$FIXTURE_ID" --fork --source <clone> --dry-run --json`.
   Require retarget selection and a read-only adapter check with `--wait 0` using
   the saved namespace and database map. Require no lease or build job.
   Repeat with `--instance "$INSTANCE"` and work that drains within the quiet
   wait. Require the same bounded wait as the worker, retarget selection, the
   application's reason in text and JSON, and no lease, lock or build job.
   Repeat with work that outlasts the wait. Require refusal with the application's
   reason and its next command verbatim. Require `cobox destroy` guidance only
   for the caller's unprotected, unpinned deployment with a fixture; otherwise
   require only a fresh instance command. Repeat with a different requested
   fixture, no fixture and release mode. Require the fresh command to preserve
   the request. Change or destroy the scenario row during the planning wait;
   require refusal without a lease or build job.
4. Repeat without `--dry-run`. Poll the recorded build job to its terminal
   state. Require the worker check with `--wait 300`, checkout of `X`, `describe`
   in the fork, and `retarget apply` in that order. Require revision and expected
   configuration fingerprint to match before `ready` and fixture verification.
5. Read `cobox events --json`. Require a `deployment.retarget_decision` for every
   skipped candidate, naming its reason. Require the selected row to retain its
   fixture, namespace, database map, ports and alias prefix. Report fixture drift's
   `summary` from the deploy result.
6. In a scenario target revision, change a described resource name or port. Repeat
   retarget. Require the fork and Qdrant placement restored to `P`, no apply call
   and no data deletion.
7. Repeat with a pinned row, protected row, legacy row, live lease, dirty fork,
   then unknown adapter check. Dry runs test planning: require a skipped or
   refused `deployment.retarget_decision` naming the gate and no apply call.
   Then test the admitted job's recheck: start a real retarget while a lowered
   ceiling holds its job queued (see [admission holds](../admission-holds/runbook.md)),
   pin the row or add it to `protected` in the isolated daemon's config file,
   then restore the ceiling. Require the job to refuse before checkout
   with `deployment is protected or pinned` and no apply call. A claimed row is
   `stopping` and refuses new leases, so the live-lease gate is planning-only.

8. In the isolated fake adapter, fail apply or a ledger write after apply.
   Require the target checkout and recorded revision retained, the lease released
   and the deployment degraded. Refuse before apply and require the previous
   Qdrant placement restored. Require the degraded row's notes and failure event
   to advise retargeting again or destruction and redeployment.
   Require `retarget apply` unknown evidence only for a failed or unaccepted apply
   answer, including revision or fingerprint mismatch. A fixture verification or
   ledger failure after an accepted answer must not add that unknown source.
   Fix the injected cause and run
   `cobox deploy --instance "$INSTANCE" --rev "$X" --fixture "$FIXTURE_ID" --fork --source <clone> --json`.
   Require `ready` after recovery, cleared `retarget apply` unknown evidence,
   rewritten fixture target shape and receipt, and the saved daemon id and `uid`.
   Release the lease and repeat with a new revision.
9. Add a payload-index requirement after planning but before the job starts.
   Require the admitted check to refuse without apply or data deletion. A target
   requiring additions must select attachment and record its retarget refusal reason.

10. Kill only the scenario worker after checkout, then repeat during apply.
    Stop the isolated daemon before each kill, since a running daemon recovers
    the claim at once; then restart only the isolated daemon and run
    `cobox show "$INSTANCE" --json`.
    Require no permanent stopping claim: before apply, require the saved checkout
    and Qdrant placement; during apply, require the target revision, degraded
    state, unknown verification and released retarget lease.
    After each interruption during apply, run
    `cobox deploy --instance "$INSTANCE" --rev "$X" --fixture "$FIXTURE_ID" --fork --source <clone> --json`.
    Require `ready`, cleared `retarget apply` unknown evidence, a verified fixture
    target shape and the saved daemon id and `uid`. Release the lease before the
    next attempt. Repeat a recovery with a missing then foreign namespace stamp;
    require an ownership refusal and no apply call. Restore only this scenario's
    stamp before cleanup.
11. Repeat sharing, resume and retarget for both build modes. Require each result
    to preserve the requested mode and reject sharing when
    `configuration_default` is absent or false. Run this step last: resume leaves
    the deployment without a supervisor unit, and retarget then skips it with
    `not_attached`.
