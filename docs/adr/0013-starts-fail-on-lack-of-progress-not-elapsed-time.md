# 0013 Starts fail on lack of progress, not elapsed time

Status: accepted; amends rule 2 of
[ADR 0007](0007-applications-describe-themselves-to-cobox.md); a failed start's
next command extended by
[ADR 0018](0018-supervisor-loss-is-reported-and-recovered-on-request.md).

## Context

A start runs the app until the adapter's `ready` answer reports ready. It
passes through work of different kinds: waiting in cobox's own admission
queue, waiting on capacity the app shares with others and does not control,
such as a remote build pool, and the app's own building and rollout.

A single deadline over elapsed time cannot tell these apart. It fails healthy
starts on days when shared capacity is busy, and it lets a start that has
stopped moving run until the deadline. A deadline that only changes the
deployment's label protects no one: the start job keeps running, keeps its
build slot, and often becomes ready later on its own.

The app's own reason text is display text. It changes too rarely to measure
progress with, and a reason that flaps would look like progress. Log activity
is not progress either: build tools write heartbeat lines while they wait in a
queue.

Production systems that supervise long, variable work run a short clock that
the worker renews under a long clock that nothing renews. AWS Step Functions
bounds a task's heartbeats by its overall timeout, "regardless of the number
of SendTaskHeartbeat requests". Temporal caps an activity's heartbeat timeout
by its Start-To-Close timeout. systemd lets a starting service extend its
start timeout with `EXTEND_TIMEOUT_USEC`, a window the service must renew
before it lapses. Kubernetes Deployments and Nomad reset their rollout
deadlines only on meaningful steps, such as a pod becoming ready.

Time spent queued on capacity the work does not control is not charged to its
deadline where the supervisor can see the queue. Kueue counts its readiness
timeout from admission, after outside capacity has been provisioned.
Temporal's Start-To-Close timeout excludes time in the task queue. The Remote
Execution API's action timeout excludes time the action spends queued. cobox
cannot see the app's build queue; only the app can report it, so the
precedent that fits is a worker claim renewed on every poll under a ceiling.

Most systems that own admission or resources act when a deadline fires: they
stop the work and free what it holds. Pure status reporters, which sit under a
layer that acts, report and leave the work running.

## Decision

**The app reports progress.** The adapter's `ready` answer gains two optional
fields:

- `progress`: an opaque marker the app changes only when it has moved toward
  ready, such as a finished build step or a workload that became ready. It
  never changes on heartbeats or clock ticks.
- `waiting`: text naming outside capacity the app is queued on, and how to
  look at it. cobox shows it in status and in failure messages.

Absent or null means no claim. A value that is not a string makes the answer
unknown. cobox compares both fields only for equality and treats them as
opaque. `stalled` keeps priority over both: a stalled answer neither resets
nor pauses the no-progress deadline, whatever its `progress` or `waiting`
says, and is handled as a stall.

**Two clocks.** The **ceiling** runs from admission; the **no-progress
deadline** runs from the first non-null `progress` in this start. Time in
cobox's own admission queue counts toward neither. Resume has no admission:
for resume, the ceiling runs from when cobox starts waiting on `ready` after
scaling up, and the no-progress deadline runs from the first non-null `progress`
after that.

- The no-progress deadline is reset only by a `progress` value cobox has not
  seen earlier in this start. A value that returns to an earlier one resets
  nothing.
- Time covered by `waiting` is excluded from the no-progress deadline's
  elapsed time. cobox evaluates the deadline at each poll after reading the
  answer: a readable answer with `waiting` set pauses the deadline until the
  next poll. The pause never carries over; each poll must report `waiting`
  again.
- The ceiling is reset and paused by nothing, and always applies.

Both values are cobox configuration settings, marked as starting values. An
app that never reports `progress` is bounded by the ceiling alone.

**Unknown answers.** An unreadable `ready` answer resets no clock and pauses
none. The no-progress deadline fires only when the latest answer was readable.
The ceiling is cobox's own clock over a job cobox launched, and it applies
while answers are unknown. This narrows rule 2 of ADR 0007. When the ceiling
fires while answers are unknown, the deployment keeps its recorded state with
an adapter-unknown note, alongside the recorded failure.

**Clocks act only between adapter calls.** A running mutating adapter call,
such as `retry`, is bounded by its own contract timeout and is never
interrupted by these clocks. An expired clock takes effect once that call
returns. cobox records that call's result first, then reads `ready` once and
judges the start on that answer: a ready start succeeds, and any other answer
lets the expired clock stop the job.

**A failed start stops.** When either clock expires, when `ready` reports
`stalled: permanent`, or when stall retries are exhausted, the start has
failed. cobox then:

1. stops the start's job, checking its ownership stamp at the effect, which
   frees the slot it holds. cobox stops that job only: it never runs the
   app's `stop` and drops nothing;
2. records the failure with the reason, the next command and, when answers
   were unknown, the time they became unknown;
3. leaves the fork, namespace and job log for inspection.

The stop is recorded in [ADR 0002](0002-cobox-treats-deployments-as-a-cache.md)'s
decision record with the clock or stall that drove it. ADR 0002's grace
protection applies: the job gets warning and time to stop cleanly before it
is ended.

The job stopped depends on the kind of start:

| Start | Job cobox stops |
|---|---|
| Deploy | the start unit running the app's `start` |
| Fresh fixture build | the nested deploy's start unit; the clocks run from that admission |
| Retained fixture build | the fixture build job; the clocks run from when cobox starts waiting on `ready` after rescaling |
| Resume | none: resume has no start job and holds no slot. The deployment stays as resume left it, with its pause snapshot, and the failure names `cobox resume` |

A fixture build whose start fails is the one exception to leaving resources in
place. Grace lets its job reach its own retain-or-destroy path, and the destroy
path may run the app's `stop`.

cobox never requeues a failed start by itself. A start stopped by preemption
has not failed; when it is admitted again it gets fresh clocks.

**Readiness ends the clocks.** Once the app reports ready, neither clock runs.
Health after ready is outside this decision.

**The daemon gives the verdict.** `cobox deploy` keeps no deadline of its own.
It waits for the daemon's verdict and shows the reason and any `waiting` text
as they change.

**Out of scope.**

- Retarget's rollout runs inside `retarget apply` and is bounded by that
  call's contract timeout; these clocks do not apply to it. Bringing it under
  them would need a contract change.
- `cobox admit` holds are not starts under this rule: the hold never reads
  `ready`, the stack belongs to the caller, and the caller sets its timeout.
- Whether a start that is waiting on outside capacity gives up its slot while
  it waits is not decided here.

## Consequences

A start that has stopped moving fails without waiting out a long total, and a
start that keeps moving or keeps waiting on outside capacity is bounded by the
ceiling rather than failed early. Every failed start frees its slot at
once. A stopped start loses its local build state; the retry reuses what the
app's build cache kept.

`waiting` is a heartbeat under a cap in all but name. Its label lets cobox
name the outside queue while a start waits and measure how long starts wait.
Adapters must report `progress` and `waiting` honestly for the no-progress
deadline to help. A marker that never changes gives only the ceiling; a false
marker or a false `waiting` claim delays failure up to the ceiling.

The client reports the verdict the daemon records, so the two never disagree
about whether a start failed. A caller that wants its own bound uses its shell.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Keep the box usable; never block a teammate.** A failed start frees its
  slot immediately instead of holding it while it keeps running. Time in
  cobox's admission queue is not charged to the start.
- **Use as much of the box as possible.** No slot stays held by a start that
  has already failed. cobox adds no fixed limit for outside capacity, which has
  its own scheduler.
- **Rebuild nothing reusable.** A start that keeps making progress, or is
  queued on outside capacity, is not failed and torn down for being slow.
  The fork and namespace survive a failure for inspection.
- **Many agents and daemons without harm.** Stopping a job is an owned-unit
  effect with its ownership check. Every daemon applies the same rule.
- **Stay application-generic.** cobox compares opaque values and shows text.
  What progress and waiting mean belongs to the app.
- **Fail fast.** Stuck starts fail on a short clock. Every failure names the
  reason and the next command, and the client reports the daemon's verdict.

Where it pulls against the goals:

- **Keep the box usable.** A start waiting on outside capacity keeps its build
  slot until it stops waiting or reaches the ceiling. Releasing that slot
  mid-start needs its own decision.
- **Rebuild nothing reusable.** Stopping a failed start discards its local
  build state, and a start that would have become ready later is lost.
  Keeping a failed start running is what let it hold a slot nobody could
  reclaim; the build cache keeps most of the work for the retry.
- **Stay application-generic.** The app contract grows by two optional fields,
  and a dishonest adapter can delay failure. The ceiling bounds that delay
  without cobox learning anything about the app.
- **Protect irreplaceable data.** The ceiling can stop a job while the app's
  answers are unknown, against the rule that unknown means don't touch. It
  stops only a job cobox launched, after its ownership check, and deletes,
  drops, publishes and reuses nothing; the deployment keeps its recorded
  state with an adapter-unknown note. A start that never ends would otherwise
  hold its slot for good.
- **Simplest design that is right.** Two clocks, a pause and a per-start set of
  seen markers replace one deadline. One elapsed-time deadline cannot tell
  stuck from slow or queued, and the seen set keeps a flapping marker from
  counting as progress.
