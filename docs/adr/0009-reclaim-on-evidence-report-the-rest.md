# 0009 Reclaim on evidence, report the rest

Status: accepted; extends
[ADR 0008](0008-ownership-is-stamped-on-each-resource.md) and amends its rule
that only `cobox adopt` makes an unstamped resource cobox's.

## Context

ADR 0008 makes cobox safe on a shared box: a daemon changes a resource only
when the resource's stamp names that daemon and the incarnation it is acting
for. It says nothing about liveness. A resource whose stamp names no one able
to act stays forever.

Three kinds of resource end up there:

- **A daemon's own leftovers.** A deployment's row is `gone`, yet a database,
  collection or fork stamped with its incarnation is still there, for example
  because teardown warned and went on, or because reconcile marked the row
  gone once its namespace disappeared before teardown removed the rest.
- **A dead daemon's deployments.** An isolated daemon exits or is killed
  without destroying what it deployed. Its stack keeps running under its
  supervisor unit. Its stamps name a daemon that will never act again, and
  realm names keep the stack out of every other daemon's ledger. Nothing in
  cobox can tear it down: `adopt` refuses a foreign or legacy stack, `destroy`
  needs a row, and `forget` refuses a live namespace or fork. Whether `adopt`
  refused such a stack also depended on when discovery last described it.
- **Resources no daemon stamped.** Legacy deployments, hand-started stacks and
  their data, and databases from before cobox.

Production systems split the same way. They delete on proof: the owner is
proven dead, as Kubernetes does for a node only after its lease lapses and the
cloud confirms the machine is gone, or the resource is proven to be the
deleter's own leftover, as Kubernetes garbage collection does when an owner's
UID is absent. Everything else is reported and left for a person or an
explicit import, as Terraform, Crossplane and driftctl do. Deleting on name,
age or silence is a throwaway-account practice and the classic wrong-target
incident.

## Decision

**Authority over a resource moves only on evidence.** This governs resources
a daemon does not already hold through a live row whose stamps match. A
daemon's eviction of its own live deployments under
[ADR 0002](0002-cobox-treats-deployments-as-a-cache.md)'s retention rules is
unchanged. cobox's scheduled garbage collection takes authority over a
resource when one of these holds:

- **Its own tombstone.** The resource carries this daemon's stamp, and this
  daemon's ledger records that its own teardown ended that incarnation. A row
  that reconcile marked `gone` only because its namespace disappeared is not a
  tombstone: a missing namespace is absence, not proof. Its leftovers are
  reported, and `cobox destroy` on the row is the human act that removes them.
  Data kept on purpose by `destroy --keep-data`, and anything of a protected
  or pinned instance, is not a leftover.
- **Corroborated creation.** An unstamped resource has two independent proofs
  that this daemon created it: its ledger records that the daemon's own
  provisioning created it, and the resource itself carries a fact pointing
  back to that record that is not derived from its name, such as a unit whose
  command names a job file this daemon recorded. Rows that discovery or `cobox
  adopt` recorded, and legacy rows, never qualify: they record an observation,
  not a creation. This makes the resource the daemon's own, as `cobox adopt`
  does; whether it is then removed follows the same rules as any of the
  daemon's own resources.
- **Proven owner death.** The owning daemon's lease with this daemon has
  expired past a grace period, counted only over time this daemon was running
  to receive renewals, and a second, independent signal shows the owner's
  process is gone: the box has restarted since the last accepted renewal, or
  the registered process, identified so that a reused process id does not read
  as the owner, no longer runs.
- **An explicit human act**, such as `cobox adopt` or a hand-edited stamp.

A name, an age, idleness, zero connections and absence from a ledger never
count. A lost or replaced ledger must never read as "delete everything".

**Isolated daemons hold a lease with the shared daemon.** An isolated daemon
already takes its job slots from the shared daemon. The same relationship
carries a liveness lease: while it runs, the isolated daemon renews a lease
naming its daemon id, its process, and the instances it protects or pins,
through the same client, URL and opt-out as shared admission. The shared
daemon records it in its ledger. A daemon that has never held a lease is never
proven dead, so its resources are never reclaimed automatically. A daemon that
has held a lease must renew it, and have the renewal accepted, before it acts
on its stacks again after a restart, and cannot drop out of the lease by
restarting without shared admission. The holder refuses a renewal from a
daemon whose takeover it has recorded, in the same ledger transaction as the
record.

**Reclaiming a dead daemon's deployment is a takeover, then a normal
destroy.** When the evidence holds, the lease holder first records the stack
as its own deployment, keeping the incarnation and noting the daemon it was
taken from, so an interrupted takeover resumes from that record. It then
re-stamps every resource that can carry a new stamp, replacing a stamp only
while it still names the predecessor and that incarnation. The re-stamp is a
fencing token: if the dead daemon ever returns, its own checks read a foreign
stamp and refuse. Until the re-stamp is complete, the holder re-checks the
proof of death before each swap, and a running registered process abandons
the takeover; an abandoned takeover is reported with its partial state and
the next command. A resource that cannot be re-stamped, such as a
running unit, is accepted under the predecessor's stamp for that row only.
Every daemon's effect on a unit checks its deployment's anchor as well as the
unit's own stamp, so the anchor is the fence. The deployment is then torn down
through the same destroy path and the same per-effect stamp checks as any
other. A stack whose application no longer gives a valid description, or whose
stamps disagree, is reported, not taken over. Nor is a stack its owner
protected or pinned, or one whose protection the holder cannot establish from
the lease. A dead daemon's fixtures are reported with their owner and the
command a person runs to drop them; cobox never drops another daemon's
fixtures.

**Classification is decided at the act.** A takeover records the stack as a
supported deployment from the application's own description at that moment.
`cobox adopt` confirms a recorded legacy row's description itself before it
decides, so whether it refuses never depends on when discovery last ran.

**Everything else is reported, never deleted.** `cobox gc --dry-run`, and
every garbage collection, lists unclaimed resources: legacy deployments,
found stacks without a stamp, stacks stamped by a daemon that holds no lease
or whose death is unproven, this daemon's stamps on incarnations its ledger
does not know, and databases, collections and forks no deployment records,
except [service-marked databases](0010-other-services-mark-what-they-own.md)
whose owner is installed.
Each entry gives its reason, what cobox knows about its owner and cost, and
the next command a person would run. There is no separate reclaim command.

## Consequences

A killed validation daemon's stack is torn down by the next garbage collection
after its lease lapses and its process is gone, without anyone proving its
death by hand. cobox's own leftovers from its own teardowns stop accumulating;
leftovers of an incarnation the ledger no longer records, for example after
the name was deployed again, are reported instead. Leaks cobox cannot prove
are its to remove become visible in one place instead of silent.

Reclaim depends on the ledger recording which teardowns it ran, and on the
lease holder seeing the same processes as the dead daemon; both daemons run
on one box. A daemon restarted after its stacks were taken over has its
lease renewal refused, finds those stacks refused at its own checks, and
must start afresh. `cobox destroy` on a `gone` row removes the leftovers it
recorded, under the same protection refusal as any destroy.

Resources with neither a stamp nor corroborated creation stay until a person
acts. cobox reports them with the command to run; it does not decide that
an old database or a hand-started stack is waste.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Keep the shared box usable.** Dead validation stacks and cobox's own
  leftovers stop holding memory, databases and disk, and every remaining leak
  is listed with its cost and owner.
- **Many agents and isolated daemons at once, without harm.** Every removal
  rests on positive proof and still passes ADR 0008's check at the effect.
  The fencing re-stamp keeps a returning daemon from acting on a stack it no
  longer owns.
- **Simplest design that is right; a small CLI.** Reclaim lives in the
  existing garbage collection and the report in its existing dry run. The
  lease rides on the existing shared-admission relationship rather than a new
  registry.
- **Fail fast with the next command.** Every unclaimed entry names why cobox
  will not act and what a person would run.
- **Protect irreplaceable data.** Protection, pins and kept data still hold;
  nothing is deleted without one of the proofs above.

Where it pulls against the goals:

- **Use as much of the box as possible.** Unstamped waste, such as databases
  from before cobox, keeps its cost until someone acts on the report. Safety
  wins over reclaiming that capacity automatically.
- **Never block a teammate.** A validation daemon's stack is reclaimed once
  its process is gone, even if someone meant to restart it and carry on. The
  grace period makes that rare, and it affects only validation daemons.
- **Rebuild nothing that could be reused.** A dead daemon's stack and data
  are torn down rather than kept for reuse. Nothing can lease or share a
  validation daemon's stack, so nothing reusable is lost.
- **Stay application-generic.** Takeover relies on the application's
  discovery and description answers to find and record a dead daemon's
  stack; cobox still interprets none of the application's names.
