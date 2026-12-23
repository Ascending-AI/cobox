# 0018 Supervisor loss is reported, and recovered on request

Status: accepted; extends the reuse ladder and amends the cleanup and retarget
rules of [ADR 0002](0002-cobox-treats-deployments-as-a-cache.md), and extends
[ADR 0013](0013-starts-fail-on-lack-of-progress-not-elapsed-time.md)'s next command;
the supervisor proof, the rerun answer and its next command, ownership evidence,
stalled supervisors, the cleanup window on a requested stop, the outcome of a failed
rerun, teardown, the configuration check and the protection rule amended by
[ADR 0020](0020-recovery-observes-then-reruns-start-or-refuses.md); what clears a
loss and a refused worker's supervisor record amended by
[the amendment below](#amendment-a-heal-does-not-clear-a-loss).

## Context

A deployment's supervisor is a unit that runs the app's `start`. A host reboot
kills it, and the app's workloads may come back by themselves. cobox then reports
a supervisor as attached that no longer exists, a deployment can stay degraded
with nothing supervising it, and `cobox resume` refuses it because it was not
paused. The caller is left with destroying data that may be expensive to rebuild.

Two things have been treated as one: whether a supervisor exists and whether the
app is healthy. Kubernetes keeps them apart: a readiness probe withdraws traffic
without restarting anything, and containers restart under a separate policy.
Nomad reattaches to tasks that survive, and treats a completed restart as separate
from health.

Automatic restart is a policy, not a default. Docker's `on-failure` does not
restart on a daemon restart, while `unless-stopped` does and honours intentional
stops. Kubernetes says init code should be idempotent, because it can run again.
cobox's `start` may migrate data, and cobox has neither a declared policy nor an
idempotence contract. Restarting every supervisor at boot
would also cost close to a fresh deploy for each deployment, competing for build
slots for deployments nobody may want.

## Decision

**cobox reports supervisor attachment and app health as separate facts.**
Attachment is observed from systemd as attached, detached or unknown. A recorded
unit is history, not evidence. cobox records the boot in the job's ledger row, so
a changed boot proves the unit died and gives the cause. Unknown stays unknown. A
verification receipt is not liveness: cobox polls `ready` promptly after a boot
and shows the age of the answer.

**After readiness, only `ready` answers for the stack.** A supervisor ending
before `ready` still fails its start. Once the app has been ready, loss of the
supervisor does not change the deployment's lifecycle state by itself, so cobox
stops degrading a deployment merely because it has no supervisor. A serving
supervisor's loss is not a failed start: its job closes, its slot is freed, and it
stays out of failure counts. The app contract changes to match: exit means the
supervisor stopped, and only `ready` answers for the stack.

**Automatic recovery is bookkeeping only.** A ready, detached deployment stays
shareable. An operation that needs the supervisor refuses up front, on observed
state, with its reason and next command; unknown also refuses. A start the reboot
interrupted gets a recorded verdict and a next command, and is not requeued. cobox
does not reattach deployments at boot: deployments are a cache, so recovery follows
demand.

**Cleanup waits.** A deployment that lost its supervisor and is degraded, or whose
start ADR 0013's clocks stopped, is held from failed-unleased cleanup for a
retention window, a cobox setting marked as a starting value. The window runs from
the later of the loss and the degrade, so a catch-up run after a boot cannot destroy
it before anyone can ask. A reboot would otherwise turn a recoverable deployment
into lost data.

**Recovery is an explicit, admitted request through the deploy path.** A deploy
that names the instance, with the same revision, configuration and fixture, can
rerun `start` in place on a new reuse rung, as admitted build work. The deployment
must be observed detached and not ready, and be on a cobox-created fork; unknown
refuses, so a second supervisor can never start. This covers a start failed by
ADR 0013's clocks as well as a lost one. The rung keeps the deployment's data and
its fixture identity, transfers no ownership, runs the port check before starting,
and never ingests or selects a replacement fixture. Success needs `ready`, under
fresh ADR 0013 clocks.

**An unfinished fixture attachment refuses.** Its data's state is unknown, and a
fixture can be attached again. The next command is destroy-then-deploy where that
is safe, and a fresh instance name where it is not.

**Retarget still refuses a detached deployment.** This amends ADR 0002's allowance
for expensive data. When the deployment is not ready, the next command is to recover
at the recorded revision, then retarget. A ready, detached deployment cannot be
recovered, because "not ready" guards against restarting a healthy stack, so its
next command is a fresh instance name, or destroy-then-deploy where that is safe.

**The app judges whether a rerun is safe,** through a new optional adapter answer,
as with [ADR 0014](0014-the-app-judges-whether-it-can-roll-forward-in-place.md). A
matching revision and retained data prove nothing, so an unknown answer refuses.
The refusal names destroy-then-deploy where that is safe, and a fresh instance name
where it is not.

**Protection and ownership hold at the effect.** cobox checks each resource's
ownership stamp at each effect, and missing unit metadata authorises nothing.
`start` may migrate, so only an uncaptured corpus's owner may recover it, and force
does not bypass that. Recovery refuses while another owner holds the deployment,
by lease or by a queued or running job, and names the holder.

## Consequences

cobox's status stops claiming supervisors that do not exist, and an agent can tell
a dead supervisor from a sick app. A broken deployment waits for someone to ask, up
to the cleanup window. The adapter contract gains one optional answer, and deploy
gains one rung. A not-ready deployment whose app gives no answer takes the refusal's
next command, as today.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Rebuild nothing that could be reused.** A deployment whose data survived a
  reboot can be recovered rather than rebuilt.
- **Protect irreplaceable data.** Nothing reruns `start` without the app saying it
  is safe, and owner-only rules hold.
- **Many agents and isolated daemons without harm.** Recovery is refused under
  another owner's hold, and stamps are checked at each effect.
- **Stay application-generic.** Replay safety belongs to the adapter.
- **Fail fast.** Lost supervision is visible, with a reason and next command.

Where it pulls against the goals:

- **Keep the shared box usable.** A deployment that someone wants stays broken until
  they ask. Automatic restart risks replaying initialisation on data cobox cannot
  judge, and it would fill the build slots.
- **Use as much of the box as possible.** A broken deployment keeps its room for
  the cleanup window. Its data may be expensive to rebuild, and the window is
  bounded.
- **Rebuild nothing that could be reused.** A ready, detached deployment cannot be
  retargeted, so a new revision needs a fresh instance or a rebuild. Recovering a
  healthy stack needs its own request, because a same-revision deploy means share.
- **Prefer the simplest design that is right.** It adds a separate attachment fact,
  an adapter answer and a rung. Conflating the facts is what produced this gap.

## Amendment: a heal does not clear a loss

Status: accepted; amends [Cleanup waits](#decision) above and the refusal outcome
of [ADR 0020](0020-recovery-observes-then-reruns-start-or-refuses.md).

### Context

This decision keeps attachment and health apart, but a `ready` answer cleared a
recorded loss. A stack that healed by itself then lost its loss time. After a
reboot, the next observation stamped a new, later loss. When the stack healed while
a recovery waited for admission, the refused worker stayed the recorded supervisor,
and its own stop mark kept a loss from being observed again. A healed stack that
degraded later could then be cleaned up with no hold, with nothing supervising it.

Comparable systems keep a failure as history after the failed process is gone.
Kubernetes conditions are observations, and `lastTransitionTime` should be when the
underlying condition changed. Under systemd's default collect mode, a failed unit is
not unloaded, and keeps its exit codes, until `systemctl reset-failed`. Borg records
all task events, and its logsaver keeps recovering local data after the alloc it was
attached to is terminated, commonly for a few days. AWS RDS retention windows start
at the destructive event.

### Decision

**A loss is an attachment fact, and a heal is a health fact.** Readiness clears no
loss. Only a supervisor observed attached outside recovery clears it, so a
successful recovery ends the loss once its new supervisor is observed after
readiness.

**The hold survives a heal.** A healed stack keeps its loss time and stays
detached. If it degrades again, the cleanup hold applies for the retention window
from that degrade, because the window runs from the later of loss and degrade.

**A refused worker never becomes the recorded supervisor.** A recovery worker that
refuses before running `start` hands the record back to the supervisor it replaced,
which for a paused stack is the unit pause stopped, with the loss its claim recorded.
Its unit can look attached in the moment before it refuses, and that observation
does not end the loss. It keeps its own job and stop mark. The write applies only while the deployment is the same incarnation and still
names the worker, so it never overwrites a newer claim or a replaced deployment.

A stack that heals after a reboot and one that heals while its recovery is queued
therefore end in the same record: ready and detached, naming the original supervisor
and its loss time, with the refused worker's job in history.

### Consequences

Status shows a healed stack as ready and detached with its original loss, so an
agent sees a healthy stack with no supervisor. The loss stays until a supervisor is
observed attached. A ready deployment still cannot be recovered, so the hold matters
only once the stack degrades.

### How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Protect irreplaceable data.** A stack whose data survived the loss of its
  supervisor stays held from cleanup when it degrades later.
- **Rebuild nothing that could be reused.** That stack can be recovered in place
  instead of rebuilt.
- **Fail fast.** Status keeps naming the dead supervisor and when it was lost, so
  nothing reports supervision that does not exist.
- **Prefer the simplest design that is right.** Supervisor observation is the only
  writer of a loss, and a refusal adds one conditional write.

Where it pulls against the goals:

- **Use as much of the box as possible.** A healed stack that later degrades keeps
  its room for up to the retention window. The window is bounded, and the data may
  be expensive to rebuild, as for any other lost supervisor.
