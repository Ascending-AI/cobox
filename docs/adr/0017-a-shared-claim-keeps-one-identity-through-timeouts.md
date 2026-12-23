# 0017 A shared claim keeps one identity through timeouts

Status: accepted.

## Context

An isolated daemon asks the shared daemon for a capacity hold before it starts
a job. When that call times out, the isolated daemon cannot know whether the
hold was created. A listing cannot settle it: a request that has not committed
yet is absent from any listing, however consistent. Failing the deploy on a
transient timeout manufactures a false failure, and retrying blind can hold
twice. Cleaning up after giving up can miss a hold that commits later, which
then strands capacity.

Production systems solve this with an identity the client chooses before it
sends. EC2's client tokens, Stripe's idempotency keys and Google's AIP-155
request ids make creation atomic with the identity, and Kubernetes and Temporal
do the same with a client-chosen unique name. EC2 and Stripe reject a repeated
identity with changed parameters. Seata's TCC fence and TiKV's rollback records
go further for overlap with cancellation: a cancel of something not yet created
leaves a record that refuses the late arrival. Kubernetes finalizers keep a
durable intent to clean up until cleanup is acknowledged.

Sources differ on how long identities live. Stripe prunes them after a day, AWS
keeps them for the resource's lifetime and an interval, and Temporal uses its
namespace retention. cobox keeps its job rows, so identities can live as long as
they do.

## Decision

**A claim's identity is chosen by the isolated daemon and recorded in its own
ledger before the first request.** The identity is scoped to the owning daemon,
the local job and a generation. It replaces any in-memory record of what was
submitted.

**The shared daemon decides atomically.** The identity is the shared job's key,
so whichever of create or cancel lands first wins. Repeating an identity returns
the row as it stands. A repeat with changed parameters is refused.

**A timeout is an unknown outcome, not a failure.** The job stays queued, keeps
its local slot and names what it is waiting on. The isolated daemon repeats the
same identity on later ticks. It never uses a listing to prove a claim absent.
Admission's lock is not held for longer than it is today.

**Every release records an intent first.** Every path that ends a job or releases
its slot, whether cancellation, giving up, a local failure, normal completion or
slot release, writes release intent in the same transaction. The isolated daemon
then cancels by identity until the shared daemon acknowledges. Cancelling an
unknown identity writes a cancelled row, so a late request gets that row back
and takes no capacity.

**Giving up does not end the claim.** After cobox's existing bounded grace, the
job fails with its reason and next command. Its release stays pending, and the
reconciler keeps cancelling by identity until it is acknowledged.

**A restart never resumes a claim from an earlier process.** A holder watches
the process that made it, so it does not outlive that process. The isolated
daemon closes each earlier claim by identity: it cancels one that is live,
tombstones one that is absent, and leaves one that has ended. After that
acknowledgement it raises the generation for any job still queued, because a
replacement process must never replay an identity a previous process used.

**One reconciler owns submission, observation and release.** Every destructive
effect still checks ownership at the effect: an identity is not permission. The
holder's existing watch on its dead process stays the backstop.

**A shared daemon proves support before it gets a repeated request.** Support is
declared positively, such as in the version answer, and is never inferred from an
ignored field or a missing route. While support is unknown, the isolated daemon
holds without sending. A shared daemon that declares no support is treated as
today, including its listing cleanup, which is the one exception to the rule
against proving absence from a listing.

## Consequences

A transient timeout costs a wait, not a deploy. Identities live as long as job
rows do, so a tombstone is a job row and shows wherever job rows do; readers that
count work must exclude it. A claim ends only on an acknowledged answer or when
its watcher sees its process die. The watcher keeps its known gap on process-id
reuse, and a shared daemon without this contract can still strand a hold, as it
can today.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Keep the shared box usable and never block a teammate.** A claim is held at
  most once, and a hold committed late is released.
- **Use as much of the box as possible.** Capacity is not stranded by a call that
  timed out.
- **Rebuild nothing that could be reused.** A transient timeout no longer forces a
  new deploy.
- **Many agents and isolated daemons without harm.** Overlapping submission,
  cancellation and restart have one owner and one atomic decision.
- **Fail fast.** A real refusal still fails at once, with its reason and next
  command.

Where it pulls against the goals:

- **Prefer the simplest design that is right.** It adds an identity, durable intent
  and a reconciler. A longer timeout would be simpler but leaves the outcome
  unknown; no listing can settle that.
- **Fail fast.** A job can wait through its grace while the outcome is unknown. The
  wait is bounded and named, and guessing failure cannot safely release a claim.
