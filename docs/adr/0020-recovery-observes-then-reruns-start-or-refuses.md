# 0020 Recovery observes, then reruns `start` or refuses

Status: accepted; amends the supervisor proof, the rerun answer and its next
command, ownership evidence, stalled supervisors, the cleanup window on a requested
stop, the outcome of a failed rerun, teardown, the configuration check and the
protection rule of
[ADR 0018](0018-supervisor-loss-is-reported-and-recovered-on-request.md), and extends
listener identification in
[ADR 0019](0019-ports-are-reserved-before-a-start.md); a refusal's supervisor record
amended by
[ADR 0018's amendment](0018-supervisor-loss-is-reported-and-recovered-on-request.md#amendment-a-heal-does-not-clear-a-loss). The
[app contract](../app-contract.md) and [reference](../reference.md) describe the
cobox that is installed until it adopts this decision.

## Context

ADR 0018 lets a named deploy rerun `start` once the supervisor is lost, if the app
says that is safe. It leaves three questions open: what that answer must mean, how
cobox knows the old supervisor is gone and the surviving stack is its own, and what
happens when any of that cannot be shown.

Whether a rerun is safe depends on how far the last start got and what exists now,
so it cannot be a fixed property of an app. A declared promise fails silently.
[Temporal](https://docs.temporal.io/activity-definition) recommends idempotent
Activities, which may partially complete more than once, and a lack of idempotency
is no platform error, so nothing catches a wrong promise.

Systems that recover well compare what they find with what they recorded at launch,
and they have a named outcome for a mismatch. A
[Nomad](https://developer.hashicorp.com/nomad/plugins/author/task-driver)
client stores a task's handle at creation and passes it back to recover the task;
on an error it marks the task `lost`. When
[Docker live restore](https://docs.docker.com/engine/containers/live-restore/) cannot
reconnect, "you must stop them manually". Terraform does not recommend
[unlocking](https://developer.hashicorp.com/terraform/cli/state/recover) until you
determine why a lock is stuck. Doubt goes to a person. It does not go to a teardown.

Replacing an owner that might be alive needs proof. Force-deleting a
[StatefulSet Pod](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/)
asserts that it will never again make contact, and a wrong assertion can duplicate
a running Pod with disastrous results.
[Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)
shows why time cannot stand in for that proof: a paused holder can still act after
its lease ends, and "you simply cannot make any assumptions about timing". The
resource must take part in the check, and an app's stores check no token from
cobox. On one box, the box itself can give the proof instead: in `control-group`
mode,
[systemd](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html)
kills all remaining processes in a unit's control group on stop, and cobox can read
whether any remain. Identity follows the same pattern:
[Kubernetes owner references](https://kubernetes.io/docs/concepts/overview/working-with-objects/owners-dependents/)
carry a UID, and are kept distinct from labels and selectors.

cobox has no heartbeat from a supervisor, so by design it cannot tell a busy one
from a stuck one. Experiments on a real stack showed the remaining points:

- A frozen supervisor still looks alive to systemd, to `discover` and to cobox.
  Stopping the unit ends a frozen one and leaves no process behind.
- Work outside the supervisor's control group outlives it, so a dead supervisor
  does not mean quiet stores.
- A rerun before fixture attachment finished answered `ready` while the app's stores
  disagreed. Nothing in `ready` showed the problem.
- `stop --keep-data` keeps named stores, not the whole of an app's durable state.
  The stack rebuilt after it answered `ready`, disagreed with the kept stores, and
  carried no cobox stamps.
- The recorded configuration fingerprint is rewritten on every poll, so comparing
  it with the live value compares live with live. Its only effects are a refusal
  when the recorded value is empty and a false refusal when it is stale.

## Decision

**`recover check` stays the single answer.** There is no new subcommand, no rerun
flag and no app state that cobox classifies. cobox can do only two things with any
finding, start or refuse, so a richer answer would buy no decision and would put app
knowledge in cobox.

**`allowed: true` is computed from live observation each time cobox asks.** It
states that `start` at this revision can run to completion over everything retained,
including what an interrupted start left; that `start` will not drop, reset or
replace retained data, or reset a live non-default configuration; that anything it
seeds again changes no retained data; and that nothing left by an earlier start is
still writing in a way a rerun would conflict with. A fixed answer breaks the
contract. `allowed: true` authorises `start` and nothing else: it grants no teardown
and lowers no protection. An adapter that cannot answer stays refused, as ADR 0018
says.

**A condition that can pass by itself never suggests `cobox destroy`.** An
`allowed: false` answer may set an optional `retryable` key to say so, and the next
command is then the same deploy. cobox applies the same rule to its own passing
conditions, such as a unit still shutting down. Absent or null means false, and any
other non-boolean value makes the whole answer unknown. The key grants nothing, and
cobox neither waits nor loops on it.

**cobox decides ownership from its own stamps, and every check must agree.** At the
moment of checking, the namespace stamp and the fork marker name this daemon and
incarnation, the fork is clean at the recorded revision, the reservation is verified
for this incarnation, and `describe` equals the recorded resources. A recorded store
that cobox stamped must carry this incarnation's stamp, and a foreign or unreadable
stamp on any recorded store refuses. A store the app created carries no stamp, and
that absence claims nothing either way. Names, ports, PIDs, the ledger row alone and
app-reported runtime identity are not ownership evidence. A reported revision that
differs refuses, and one that matches proves nothing. Every failed ownership check
refuses with `cobox show` as its next command, never destroy: a stamp that
disagrees, a stamped resource that is gone, a dirty fork, a fork at another
revision, a `describe` mismatch or a differing reported revision. Destroy deletes a
fork and may lose uncommitted work. ADR 0009's report stands.

**`owned_ports` is proven from the actual holder, not the number.** A listener
cannot carry a stamp, so this is the one identification cobox takes from the app.
The app names a port only after finding what holds it and tying that holder to a
resource carrying this incarnation's stamp, directly or through that resource's live
identity. A ready host-network pod owned by the stack is such a proof. A port number
derived from the instance name is not identification, because names collide. This is
what "identifies" means in ADR 0019, and cobox still exempts only ports in the
verified reservation.

**A supervisor is gone only on proof from the box.** A changed boot is proof. So is
an ended unit with an empty control group. A control group is empty when it reports
no live processes or no longer exists. cobox finds its path from the unit's
`ControlGroup` property, and for a unit systemd no longer knows, from the manager's
`ControlGroup`, the slice the unit ran in and the unit's name. The proof covers the
recorded unit and every earlier supervisor unit of the deployment, and in every case
`discover` must list no stack for the instance, which catches a supervisor no unit
knows about. An app's `discover` lists a stack only while its supervising process
lives. Silence is never death.

**What is not proven refuses with a next command.** A unit in transition or a group
still emptying can pass by itself, so the next command is the same deploy. Where the
unit has ended and its group is empty but `discover` still lists a stack, or where a
control group or `discover` answer stays unknown, the next command is `cobox show`,
and the refusal gives the holding PID and checkout from `discover` where it has them.

**A stalled supervisor counts as attached.** cobox has no stalled state and never
stops a serving supervisor because it looks stalled. ADR 0013's clocks still end a
start that makes no progress, because that is a failed start and not a finding that a
supervisor died. After readiness, a running unit is attached however long it stays
quiet. A named deploy refuses an attached deployment that is not ready and cannot be
retargeted, and every other attached deployment shares or retargets as usual. During
a first start or a rerun in progress, the next command is the same deploy or `cobox
show`.

**Because of a stall, cobox offers one route: an explicit stop by the deployment's
owner.** `cobox pause`, pressure relief and cleanup also stop units, and they keep
their own rules from ADR 0002. `cobox cancel` takes the requester as an input and
records it. Stopping a serving supervisor requires that the deployment is
unprotected and reached readiness, that the requester is the deployment's owner, and
that nothing else holds the deployment. Every live lease and job counts as a holder,
whatever its owner, except the supervisor job being stopped and the owner's own
deploy lease on the deployment.

cobox does not run `recover check` while a supervisor is live, so the refusal offers
the stop on cobox's own evidence, only when those gates would pass, and says the
deploy after it may still refuse. Otherwise the next command is `cobox show`, naming
the owner or the holders, or `cobox release` for a lease of the requester's own. An
attached, not-ready protected deployment gets `cobox show`, naming the owner: no
rerun can follow, so a stop would only turn a stack that may be recovering into a
broken one. cobox never names `cobox destroy` for an attached deployment.

The stop ends the unit and never calls the app's `stop`. It counts only once it meets
the proof above, so a stop that fails leaves the deployment refused. A requested stop
of a serving supervisor starts the same cleanup window as a loss, so asking for this
route never exposes the deployment to cleanup.

**Recovery reruns `start` or refuses.** There is no third outcome. A refusal records
its reason and changes nothing else: workloads, data, reservation and ownership stay
as they were, and the cleanup hold is kept. A rerun that fails leaves the deployment
degraded with data, reservation and ownership intact, and the hold is kept. cobox
does not rerun it again and does not tear it down. A later request starts again from
the first check. Every refusal gives its reason and a next command: the one this
decision names, otherwise the one ADR 0018 or ADR 0019 names, and for a legacy
deployment its legacy remedy.

**Teardown is never part of recovery.** Recovery never calls `stop`, on any finding,
and an unknown answer changes nothing about that. Destroy-then-deploy stays two
separate requests a caller makes, under destroy's existing gates, and cobox never
runs it. cobox names `cobox destroy` only for a detached deployment, and only under
ADR 0018's conditions: to the deployment's owner, on a deployment that is
unprotected, unheld, unpinned and reproducible from a ready fixture. It never
suggests destroy to a teammate. `stop --keep-data` is not a recovery path, and cobox
neither uses nor suggests it for one.

**The recorded configuration fingerprint plays no part in recovery.** cobox refuses
when the app reports a known non-default configuration, because `start` would apply
this revision's defaults over it. A clean fork at the recorded revision fixes those
defaults, so whether live differs from default is the only question. Where the app
cannot say from `ready`, that is not a pass: `allowed: true` carries the claim.

**cobox never calls `start` on a protected deployment, for anyone, including its
owner.** This replaces ADR 0018's rule that an uncaptured corpus's owner may recover
it. Being the owner says who takes the risk, and it does not reduce the risk. The
adapter is not told what is protected, and a wrong answer on the only copy is silent
and irreversible. Neither force nor `allowed: true` changes this. The rule binds
cobox: the [non-negotiable](../../AGENTS.md#non-negotiables) on what only an
uncaptured corpus's owner may do stays the ceiling on anything done by hand.

**Capture's rules are unchanged.** While `ready` answers ready, a protected
deployment's route is capture under those rules, where a fixture source names it,
and a fresh instance then comes from that capture, leaving the original as it is.
Otherwise, including when it is not ready, no source is configured or capture
refuses, the next command is `cobox show` for the deployment, and the refusal names
its owner and their by-hand route. Doubt goes to a person. The refusal never names a
fresh-instance deploy, which would come up empty.

**A rerun still refuses before fixture attachment has finished,** whatever the app
answers. Recovery never finishes an attachment. ADR 0018's refusal and next command
stand, except that a protected deployment gets `cobox show` as above.

Rejected alternatives:

- **A typed `observe` answer that cobox maps to an action.** It has the same two
  outcomes, and the mapping would be app knowledge in cobox.
- **A declared rerun-safe flag.** It cannot depend on what is there now, and it goes
  stale silently.
- **Teardown then `start` when the answer is absent or a stack looks partial.** It
  turns a missing answer into authority to destroy, and a refusal into data loss.
- **A timeout or a no-progress test that declares a supervisor dead,** or stops it
  automatically. A busy supervisor and a stuck one look alike.
- **A token passed to the app to fence the old supervisor.** Nothing would check it,
  and a bind carries none. The box's proof is stronger than a token nobody reads.
- **Recording the fingerprint once at start.** A live value equal to default is safe
  whatever was recorded, and a different one refuses, so the record decides nothing.
- **Letting the owner rerun `start` on a protected deployment after a fresh capture.**
  A capture gives a restore point, but the rerun still runs on the only original.
- **An adapter claim that data will not change, as a gate for protected data.**
  Adapter output would be lowering protection.
- **Capturing a not-ready source on `allowed: true`.** An honest `allowed: true` is
  true of partial state, so it cannot vouch for a fixture. A fixture that verifies but
  holds partial data would invite lifting protection from the only original.
- **Finishing a fixture attachment during recovery.** It would be a second attach
  path, for a case destroy-then-deploy or a fresh instance already covers.
- **Refusing with no `retryable` key.** Only the app knows whether its condition can
  pass. Without the key, cobox must either suggest destroy for a condition that is
  about to clear, or repeat the same deploy for one that never will.

## Consequences

Apps that can compute an honest answer can recover, including from starts that were
interrupted partway. The adapter contract keeps one answer, with a stricter meaning
and one optional key. An app whose answer is a constant must change it. cobox cannot
verify the answer: on an unprotected deployment a wrong one costs a deployment that
can be rebuilt, and cobox's own gates still hold.

A protected deployment that lost its supervisor stays broken, even for its owner,
until a person changes that. As a known limit, capture's existing rules still accept
some not-ready sources for apps without a search store. cobox does not route a
not-ready protected deployment to capture, and this decision does not close that
path.

A stalled supervisor waits for a person. `cobox cancel` gains the requester, so a
cancel records who asked. A refusal can cost a rebuild that a rerun would have saved,
and refused candidates stay recorded as reuse loss, so the measures show what the
gates cost.

A killed first start with a fixture has no in-place recovery, only destroy-then-deploy
or a fresh name.

A gap remains between the last check and `start`. A stranger taking a port in that
gap can produce a failed bind, a start that never gets ready, or, as ADR 0019 records,
a `ready` answered by the wrong stack. A surviving worker outside cobox's sight could
write in it.

The evidence has limits. The experiments stood in a fixed `allowed: true`, so they
show `start` was safe in those cases, not that a computed answer would allow them.
These interrupted starts are untested: one interrupted during migrations, during
fixture attachment, or with long durable work in flight; a first start with no
fixture; and a real reboot.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Rebuild nothing that could be reused.** An app with an honest answer recovers
  retained data instead of rebuilding it, and a passing condition never points at
  destroy.
- **Protect irreplaceable data.** cobox's own recovery effects delete nothing, and
  cobox calls no `start` on a protected deployment.
- **Many agents and isolated daemons without harm.** Ownership rests on stamps read at
  the moment of checking, so a colliding name or a reused port proves nothing, and no
  second supervisor starts beside a living one.
- **Stay application-generic.** Every app judgement stays inside one adapter answer,
  and cobox classifies nothing.
- **Fail fast.** Each finding ends in a start or a refusal with a reason and next
  command.
- **Prefer the simplest design that is right.** It adds one optional key and a
  requester on `cobox cancel`, with no new subcommand, rerun flag or state.

Where it pulls against the goals:

- **Keep the shared box usable.** A stalled deployment waits for a person, because
  cobox offers a teammate no stop for a stall. Stopping a busy supervisor costs a working
  stack, and cobox cannot tell busy from stuck.
- **Keep the shared box usable and never block a teammate.** A protected deployment
  whose start was interrupted needs a person, even when its owner asks. Losing the
  corpus is worse than a refusal.
- **Rebuild nothing that could be reused.** Strict gates refuse some stacks a rerun
  would have saved. A refusal is cheap and recorded, and a wrong rerun is neither.
- **Use as much of the box as possible.** A refused deployment keeps its room, and a
  protected one holds it with no end date. Cleanup already leaves protected
  deployments alone.
- **Stay application-generic.** The honesty of `allowed` rests on the app. The
  obligation is general, and the app is the only party that can see its own data.
- **Prefer the simplest design that is right.** `retryable` is one more key. Without
  it, the refusal's next command would be wrong for one kind of condition or the
  other. Cancel's requester is one more input, and a stop of a serving supervisor
  cannot be gated without it.
