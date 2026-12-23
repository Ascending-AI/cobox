# Pause without losing recorded data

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
3. Run `cobox pause "$INSTANCE" --json`. Require `paused` in the result. In
   `cobox events --json`, require `lifecycle.requested`,
   `deployment.pause_decision`, `deployment.paused` and `lifecycle.succeeded`
   for one operation.
4. Read `cobox show "$INSTANCE" --json` and the namespace's saved resource names.
   Require database, fixture and volume identities unchanged. Pausing must keep
   the replica snapshot; resuming must restore it and poll the app adapter.
5. Add the scenario instance to `protected` in the isolated config while the
   daemon runs. Require `protected=true` from `cobox show`, `cobox ls` and the
   deployment HTTP endpoints without a restart. Require pause, resume and
   destroy to refuse, one refusal event per pause or resume request, and omission
   from GC dry runs and the pressure relief candidate list. Remove the name and
   require `protected=false` before continuing. Repeat on a ready deployment made
   legacy, then unknown: legacy with an unsupported `schema` in the fork's
   `cobox.yaml`, unknown with a wrapper whose `ready` exits nonzero; wait for
   `legacy` or `adapter_unknown` in `cobox show`. Require a refusal and no scale,
   stop, retarget apply, collection mutation or deletion, then restore each change.
6. Run `cobox resume "$INSTANCE" --json` after a completed pause. Require adapter
   readiness, the recorded Qdrant placement and passing fixture verification
   before `ready`. Check data through the app's own probes.
7. Read `cobox events --json`. Preserve decision inputs and final reasons, then
   clean up only scenario resources through the isolated daemon.
