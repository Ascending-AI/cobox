# Resume recorded workloads

Follow [runbook rules](../RULES.md) and the
[lifecycle reference](../../docs/reference.md#pause). Supply only scenario-owned
cobox deployments in an isolated daemon. Use app-owned read-only probes for data.
To inject adapter answers, point the `adapter` in the fork's `cobox.yaml` at a
scenario wrapper that runs the real adapter and rewrites chosen answers; cobox
reads `cobox.yaml` from the fork's working tree.

1. Run `cobox show "$INSTANCE" --json`. Save namespace, database roles, fixture,
   URLs, app readiness and data evidence. Require a non-legacy cobox deployment
   without protection. Record replica counts, CronJobs and persistent volume IDs.
2. Run `cobox lease "$INSTANCE" --owner "$OWNER" --ttl 1h`. Require pause and
   pressure relief to exclude that deployment while the lease lives. Release
   only that lease before proceeding.
3. Pause the deployment, then run `cobox resume "$INSTANCE" --json`. Require
   `ready` in the result. In `cobox events --json`, require
   `deployment.resume_decision`, `deployment.qdrant_promote_succeeded`,
   `deployment.resumed` and `lifecycle.succeeded` for one operation.
4. Read `cobox show "$INSTANCE" --json` and the namespace's saved resource names.
   Require database, fixture and volume identities unchanged. Pausing must keep
   the replica snapshot; resuming must restore it and poll the app adapter.
5. Repeat on a paused deployment made legacy and protected in turn: an
   unsupported `schema` in the fork's `cobox.yaml`, or the instance added to the
   isolated config's `protected`. Require refusal before scaling or mutation.
   Make the wrapper's `ready` exit nonzero after scaling, then restore the real
   answer before the deadline. Require retries and successful resume. Keep
   readiness unknown through the deadline and require a resume error, `stopping`
   with notes `resume requested`, workloads up, the pause snapshot retained and
   no data deletion. Set `[readiness].ceiling` to a short duration in the isolated
   config before restarting only the scenario daemon. Require the failure to name
   `cobox resume` and the time readiness became unknown. Then restore
   readiness and run `cobox resume "$INSTANCE" --json`; require `ready` and the
   same data identities.
6. Run `cobox resume "$INSTANCE" --json` after a completed pause. Require adapter
   readiness, the recorded Qdrant placement and passing fixture verification
   before `ready`. Check data through the app's own probes.
7. With an isolated paused row, clear its contract marker while keeping its
   supported manifest. Reconcile, then resume. Require promotion through
   `describe`, restored workloads and a positive configuration answer after
   readiness. A temporary malformed manifest must retain classification and
   record unknown state without teardown.
8. Read `cobox events --json`. Preserve decision inputs and final reasons, then
   clean up only scenario resources through the isolated daemon.
