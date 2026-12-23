# Pressure relief preserves data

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
3. Run `cobox gc --plan --json`. Require `read_only` and the instance in
   `candidates`. Create pressure with isolated fake measurements: in the
   isolated config set `pressure_relief = true`, `gc_grace = "1s"` and
   `mem_available_min_gib` far above the box's available memory, then queue
   `cobox run --class other --owner "$OWNER" -- true`. The daemon rereads its
   config on each admission tick; `isolated-serve.py` checks only the starting
   config. Require `admission.pause_requested` and `admission.pause_succeeded`
   naming the instance, with `held_job`, `ceilings_relieved` and the snapshot in
   the message, the deployment `paused`, and no second relief while the job
   stays held. Lower the ceiling, require the job to succeed, then restore
   `pressure_relief = false`.
4. Read `cobox show "$INSTANCE" --json` and the namespace's saved resource names.
   Require database, fixture and volume identities unchanged. Pausing must keep
   the replica snapshot; resuming must restore it and poll the app adapter.
5. Repeat the pressure on a ready deployment made legacy, protected and unknown
   in turn: an unsupported `schema` in the fork's `cobox.yaml`, the instance in
   the isolated config's `protected`, or a wrapper `adapter` whose `ready`
   exits nonzero. Make each change before raising the ceiling. Require no
   `admission.pause_*` event, no plan candidate and no scale, stop, retarget
   apply, collection mutation or deletion while the job stays held.
6. Run `cobox resume "$INSTANCE" --json` after a completed pause. Require adapter
   readiness, the recorded Qdrant placement and passing fixture verification
   before `ready`. Check data through the app's own probes.
7. Read `cobox events --json`. Preserve decision inputs and final reasons, then
   clean up only scenario resources through the isolated daemon.
