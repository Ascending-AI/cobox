# 0019 Ports are reserved before a start

Status: accepted; listener identification extended by
[ADR 0020](0020-recovery-observes-then-reruns-start-or-refuses.md).

## Context

An app's adapter declares the host ports an instance needs, and those ports are
derived from its name, so two names can collide. cobox checks recorded deployments
and listening ports before it starts an instance. A check is not a claim: two
isolated daemons have passed the same check for the same ports and raced at bind.
Each daemon also sees only its own ledger.

Experiments showed that pausing is not a release. An idle holder cannot be moved
aside by pausing it. On a paused deployment of the first application (Kubernetes-hosted), a proxy in another namespace
kept one declared port listening and forwarded to whichever deployment took the
freed Tilt port. `cobox resume` then succeeded with another deployment holding the
port, and on the fake app readiness was answered by the wrong stack.

Exclusive resources are reserved through one authority. Kubernetes reserves a node
resource during scheduling and unreserves it on failure, and etcd's conditional
transactions make a claim atomic, with fencing because a stale holder can act after
it lost a lease. Nomad and Heroku avoid most collisions by assigning ports
dynamically, which here would change the app contract. Nomad does preempt for
reserved ports, and Kubernetes' port filter is a status preemption can retry. What
rules that out here is the experiment: pausing does not free the ports.

## Decision

**Each instance's complete declared port set is reserved atomically through the
box daemon before any start.** A reservation is keyed by the owning daemon and the
deployment's incarnation. It covers every declared port or none. Listener checks
stay, for processes cobox does not manage. Cooperating daemons on one box share
this one authority, because a name prefix does not partition ports.

**The call to the box daemon follows
[ADR 0017](0017-a-shared-claim-keeps-one-identity-through-timeouts.md).** A
reservation has an identity chosen before the first request, a repeat returns it,
a timeout is an unknown outcome the start waits through, and cancelling records
intent first. Unlike a capacity hold, a reservation outlives the job and process
that made it, so no process watch ends it. A box daemon that has not declared
support is treated as today, with local checks.

**A reservation lives as long as its deployment.** It ends when the deployment does:
on destroy, cleanup, forget, or a row reconciled gone. A start that failed and left
nothing to keep releases it. A start that left a deployment keeps it, because
[ADR 0018](0018-supervisor-loss-is-reported-and-recovered-on-request.md) can recover
that deployment in place. A takeover under [ADR 0009](0009-reclaim-on-evidence-report-the-rest.md) moves the reservation
to the new holder, and it ends when that deployment is destroyed; a daemon that
returns after the takeover fails at the reservation. A stack ADR 0009 will not take
over keeps its reservation, which cobox reports. Fencing sits at the
reservation API and cobox's own effects, because a bind carries no token.

**A deployment's port set can grow only by atomically extending its reservation,**
as retarget and destroy already check today.

**An incarnation's own surviving listeners do not refuse its own recovery.** On
ports it has reserved, a listener counts as its own when the app identifies it, in
the same answer that declares a rerun safe. Anything else still refuses. Without
this, an application proxy that survives a reboot would refuse every recovery.

**Pausing keeps a reservation.** Nothing transfers it.

**Resume and recovery verify the incarnation's reservation before starting** and
refuse on a mismatch, naming the holder.

**A refusal names the holder and a safe inspection command,** and never suggests
destroying with kept data. Seeing a reservation gives no right to touch another
daemon's deployment.

**A start never runs unreserved through a box daemon that supports this.** While
it cannot answer, the start waits, within ADR 0017's grace, and then fails with its
reason and next command.

**Existing deployments are seeded** with reservations at rollout. Rows that cobox
registers or adopts get one too.

**cobox does not displace a port holder,** by destroying or by pausing it.
Displacement stays undecided until an app can declare resources outside its
namespace, an experiment shows every declared port free and nothing forwarding to a
new holder, and recorded refusals show that displacement would help.

## Consequences

The check-then-start race closes among daemons using the authority. Something that
starts outside cobox, such as a local dev stack whose registration is refused, can
still take a port. A listener check catches that at a start, but not at resume: a
paused deployment's own proxy can stay listening, so resume checks only its
reservation and can succeed beside an outside taker. Attempt records will show
whether that needs more. A start can wait on, or
refuse because of, another daemon's reservation, and paused deployments keep their ports, so a colliding name
stays blocked until its holder is destroyed. Whether to record ports instead of
deriving them stays open, because it changes the app contract. Attempt records will
show how often collisions refuse and whether more is worth building.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Many agents and isolated daemons without harm.** Daemons using the authority
  cannot start on the same ports, and resume refuses a port another reservation holds.
- **Keep the shared box usable and never block a teammate.** A collision is refused
  before any build runs, with the holder named.
- **Protect irreplaceable data.** No holder is displaced.
- **Stay application-generic.** cobox treats declared ports as opaque names and
  numbers.
- **Fail fast.** A start refuses before bind, not after a build.

Where it pulls against the goals:

- **Prefer the simplest design that is right.** It adds reservations to the box
  daemon. A check cannot close the race.
- **Keep the shared box usable.** A start waits and then fails while the box daemon
  is down, and a paused holder keeps blocking its ports. Starting unreserved is what produced the
  race, and displacing a holder is shown to reach the wrong stack.
