# 0016 Changes are scored by replaying recorded decisions

Status: accepted; extends
[ADR 0012](0012-development-is-steered-by-measured-goals.md); unified queue epochs
and two-sided policy-family replacement scoring amended by
[ADR 0028](0028-demand-based-admission-replaces-slot-counts.md).

## Context

ADR 0012 judges each change in order: CI scenarios, then replay of the
recorded ledger on a recent window held out from development, scored by the
reviewer, then live confirmation. It does not say what replay is.

Successful systems replay their real decision code against a recorded world,
not a model of it. Borg's Fauxmaster runs a complete copy of the production
Borgmaster code with its interfaces stubbed, and reads checkpoints. The YARN
Scheduler Load Simulator runs the real ResourceManager, and the Slurm
simulator is built from the actual Slurm code. VCR refuses a request it has
not recorded, OPA's decision logs keep each input and policy revision for
replay, and Bazel's execution log is diffed line by line.

Every one of them limits what it claims. Two Sigma's Cook simulator can compare
scheduling decisions but not performance changes. Offline evaluation of logged
decisions is unbiased only where the new policy agrees with the logged one,
unless the old policy explored at random, which cobox's does not. Replay with
fixed arrival times ignores how users react to the scheduler.

Fidelity is checked before results are trusted. Temporal's replayer fails when
current code cannot reproduce a recorded history. Diffy measures the noise
between two copies of the old code before it blames the new one. Google's LAVA
team validated its simulator against production over the same interval.

Scoring a change on data that also selected it flatters the change, because
spikes fall back by themselves. AlphaEvolve confirms on recent workloads unseen
in development. The Ladder's rules bound how often a holdout may be scored.

cobox's volume is small and arrives in campaigns, so most days hold few
contended decisions, and days are not independent of each other.

## Decision

### What is replayed

**One decision at a time, through the real decision code, always from what
really happened.** A decision's inputs are every answer the code read: state,
readings, configuration, adapter answers, the clock and the cobox revision.
The harness feeds them to the code under test and compares the outcome with
the recorded one. The next decision uses recorded inputs again. Nothing is
simulated forward, because a forward simulation yields a modelled queue time,
which ADR 0012 rules out, and cobox has too few events to validate one.

**Each decision kind becomes a pure function of its inputs, separated from its
effects.** The harness makes no adapter, git, filesystem or network call; any
such read is an error. Decision code that mixes reads, decisions and effects is
separated before its kind can be replayed.

**cobox records each decision's inputs,** bounded and in named fields, with
adapter answers opaque, and keeps them for a stated retention period that sets
how far back guardrails can be checked. Decisions in one admission tick may share one recorded
input. An input may be rebuilt from recorded events if a fidelity check covers
the rebuild. An input is never invented.

### How each decision is classed

| Class | Meaning | Scored |
|---|---|---|
| Unreplayable | An input is absent, or the code asked for one the record lacks | No; counted by kind |
| Fidelity miss | The revision that recorded the decision disagrees with the record | No; named, and a recording defect |
| Explained change | Main differs from the record, and a merged change explains it | Shown, with no bound: the recorded loss belongs to the old outcome |
| Same | The candidate agrees with main | No effect claimed |
| Target flip | The candidate differs in the way the change predicted | As a bound |
| Other flip | The candidate differs elsewhere | The reviewer explains each one |
| Downstream | Depends on a flipped decision, in the same request or the same contended queue until it empties | Shown, not scored |

The baseline is the revision installed when the decision was recorded, which
the record names, because the installed daemon can lag main. Replaying that
revision is also the fidelity check. The world after a flip is unknown. Replay
never estimates it.

### How results are stated

There is no combined score. A replay reports coverage by kind, each flip with
its direction against the effect stated before code, the recorded loss on
flipped decisions, and the guardrails.

- **Recorded loss is an upper bound,** in the main measure's parts: at most this
  much is recoverable. It is built from measured parts and never written as a
  predicted change in the main measure. A flip from recorded success to a hold
  or refusal is listed as exposure with no number.
- **Guardrails pass or fail, each failure naming the decisions that witness
  it.** One witness of protected-data or cross-owner harm fails the change, as
  does any refusal without a reason and next command. Each new failure on a
  request that recorded success is a false-failure witness the reviewer rules
  on. Guardrails are checked over all retained decision inputs, and each
  guardrail event becomes a permanent CI scenario.

The verdict is one of three:

- **Contradicts:** a guardrail fails, or target flips go the wrong way.
- **Supports:** target flips go the predicted way, the bound reaches the size
  stated before code, and no other flip is left unexplained.
- **Silent:** too few events, or coverage or fidelity too low. Silent is not a
  pass.

Live confirmation stays required for admission and reuse changes whatever replay
says. A refactor that claims no behaviour change has an exact test: no flips.

Count one flip per request, or per job for work outside a request, and treat a
burst from one campaign as one event.
Below the count at which a paired test could reach significance, report counts
only. The minimum counts and the coverage floor are settings of the harness,
marked as starting values.

### The held-out window

**The window is the events recorded after the commit under review.** The
change's expected effect is registered before any code, which fixes the claim.
The window opens later, at the commit, because events recorded during the build
are readable while the code still changes. A push that changes the candidate's
decision code reopens it; a rebase that leaves that code unchanged does not.
Flips are measured against the candidate's own base, so changes merged meanwhile
never count as its flips. Window events cannot have tuned the code, and the target's selection cannot flatter the
change, because targets are chosen from earlier events: a spike that fades
gives silent, not a false supports. So targets need no seal on recent data and
wait for nothing before qualifying.

- **Too few events: extend forward, never back.** The window closes on a stated
  count of targeted decisions or a stated time limit, both starting values. If
  the cause does not recur, the verdict is silent.
- **Silent at the limit does not block.** The change goes on to live
  confirmation, and its record says replay was silent.
- **Only a claimed improvement waits for a window.** A correctness fix from the
  friction intake, or a refactor that claims no behaviour change, replays
  retained decisions instead. A no-flip check and a guardrail check tune nothing,
  so seen data is safe for them.
- **One score per change per window.** A rescore needs events newer than the
  last score.
- **Validation work stays in the inputs and out of the score,** because it did
  hold slots, but a builder's own validation must not enter its own score.
- **Report several consecutive slices.** A result resting on one campaign counts
  as one event.
- **Never pool windows that straddle a change in what is recorded.**

Protected-data and ownership incidents do not wait for a window. A change aimed
at a rare decision may never reach the count. It is judged by CI scenarios and
guardrails, and its verdict says so.

### Who scores, and where it runs

**The reviewer scores, using the harness from main on a read-only snapshot of
the ledger,** and records the ledger hash and harness revision so the run can be
repeated. A change to the harness lands in its own PR before any decision code
that depends on it, so a builder cannot alter its own judge. Only counts and
decision ids go into a PR.

**Replay is not a user command.** The harness is a library beside the decision
code, with a recipe the reviewer runs, and the daemon never imports it. Because
one process imports one `cobox` tree, main's scorer runs each revision's decision
functions in a separate process and compares their logs; only those functions
come from the candidate. CI tests the harness on records generated from the fake
application; real history stays on the box, as ADR 0012 requires. The
orchestrator also replays recent records at the revisions that recorded them
before claiming targets, and rising misses become a target, since they mean
recording has broken.

A queue simulation that runs forward waits until demand-based admission needs
one, and is exploration only.

## Consequences

Most changes get a silent verdict at first, because recorded inputs do not yet
cover the decisions: reuse's are not recorded at all, and admission's are
partial. Build order follows from that: separate each decision from its effects
and record its inputs in the same change, because replaying the recording
revision is the fidelity check, admission first and then reuse. Until then, CI
scenarios and live confirmation carry the load, as ADR 0012 expects.

Replay answers a narrow question exactly. It shows which decisions a change
flips and what those decisions cost when they happened. It cannot show what
would have followed, how agents would have reacted, or contention effects.

A change for an improvement target waits, unmerged, for new events to be scored.
This strains short-lived branches. On recorded volume a window of a few days is
usually silent, even for the commonest decision kinds, and a week fills reliably
for none. The time limit bounds that wait, and silent at the limit moves on, so a change is delayed rather than
blocked. Once decision records exist, backtesting per target cause sets the limit.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Keep the shared box usable and never block a teammate.** Changes are judged
  offline first, and cross-owner harm is a hard check.
- **Use as much of the box as possible.** Admission changes are compared on
  recorded queues before they go live.
- **Rebuild nothing that could be reused.** Reuse decisions can be replayed
  exactly once their candidates are recorded.
- **Many agents and isolated daemons without harm.** Ownership effects are
  guardrail witnesses, and validation work cannot score itself.
- **Protect irreplaceable data.** Any decision that touches a protected
  deployment wrongly fails the change.
- **Stay application-generic.** Replay reads cobox's records, adapter answers
  stay opaque, and CI uses the fake application.
- **Fail fast.** A refusal without a reason and next command fails the change.

Where it pulls against the goals:

- **Prefer the simplest design that is right.** It adds a library, more recorded
  inputs and a refactor of decision code into pure functions. ADR 0002 already
  calls each controller a function of its state and readings, and ADR 0012
  requires the replay tier; this is the smallest design that gives an exact
  answer, and it adds no service or command.
- **Use as much of the box as possible.** One-step replay misses contention
  effects, so a good admission change can look silent. Live confirmation covers
  this.
- **Protect irreplaceable data.** Rare paths may never reach the event count, so
  they rely on CI scenarios and on guardrails, not on a replay verdict.
- **Keep the shared box usable.** A change that would help waits up to the time
  limit before it is installed. That delay is bounded, applies only to claimed
  improvements, and is the price of a verdict the change cannot have tuned.
