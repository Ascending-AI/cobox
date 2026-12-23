# 0012 Development is steered by measured goals

Status: accepted; extends
[the decision record of ADR 0002](0002-cobox-treats-deployments-as-a-cache.md#the-decision-record).

## Context

cobox's [goals](../../AGENTS.md#goals) say what cobox is for, but nothing
measures how well it meets them. Work is chosen from friction issues in the
order they are filed, and a fix is judged by whether its reporter stops
complaining. Friction reports arrive in bursts that follow campaigns, not
loss, so the largest losses are not necessarily the ones fixed first.

The ledger records much of what a measure needs, but not all of it. No record
ties a request to its attempts, so a refused request leaves no trace and
retries cannot be counted against the request that needed them. Which reuse
path a deploy took is recorded only for some paths. A failure's recorded
reason is often just an exit status, with no reason code or next command. A
job that cobox stopped looks the same as one that something else killed.
Context that explains a failure, such as the application's state at that
moment, is gone before an agent reads it, while job logs grow without bound.

Successful engineering organisations steer developer platforms the same way.
Meta steers code review by one time-in-review measure, guarded by a measure
that stops rubber-stamping. Google SRE pairs a service level objective with an
error-budget policy. DORA pairs throughput with stability. SPACE recommends
measuring several dimensions and warns against steering by activity counts
alone. Google's Goals, Signals, Metrics method derives each measure from a
stated goal and drops one that no decision depends on. Develocity reports
avoidable cache misses with a cause for each, not a bare hit rate.

Systems that explain their own failures keep one durable record per run in a
store they own, and derive metrics from it: Slurm job accounting, Temporal
event histories, Bazel's Build Event Protocol, Develocity build scans,
Stripe's canonical log lines and Honeycomb's wide events. Prometheus's own
documentation says it does not suit per-request accuracy or high-cardinality
labels such as owners and instances.

cobox is built mostly by agents, and its users are mostly agents. Results that
sit in a dashboard beside the workflow see little use; results get acted on
when pushed into the work queue of whoever can act. Google's static analysis
was acted on only once it surfaced few, high-confidence results inside code
review; filing every finding produced bugs nobody fixed. Agent loops that
improve a measure reliably, such as AlphaEvolve's work on Borg's scheduler,
state the objective up front, score each change on a simulator over recorded
history, confirm on a recent window held out from development, and then
confirm live.

## Decision

### Measures

**cobox's development is steered by measurements derived from its goals.**
There are three kinds:

- **One main measure: agent time lost to cobox per request.** It is the sum of
  measured parts: time queued or held, time spent on failed attempts before a
  later success on the same request, rebuilds forced by cobox refusing reuse,
  and time past the application's real readiness before cobox reported it. The
  application's own build and run time is excluded and reported beside it. The
  measure is built from those parts, never from a modelled counterfactual of
  how long the request should have taken.
- **Guardrails that must never regress:** protected-data incidents, harm to
  another owner's deployments, jobs or data, false failures, and failures or
  refusals that do not name their reason and next command. A change that
  lowers the main measure by worsening a guardrail is a regression.
- **Diagnostic drivers** explain why the main measure moved, such as queue wait
  by job class, avoidable rebuilds by cause, or idle capacity while work
  waited. Drivers are never targets. An improvement target may be one cause
  within a driver, such as one rebuild cause; it qualifies on its loss in the
  main measure or its guardrail events, never on the driver's value.

A goal that is a design property rather than a runtime outcome, such as
staying application-generic or keeping the design simple, stays a review
question and gets no measure. The definitions of the main measure and the
guardrails change only by ADR.

### Recording

**The ledger is the single source of truth.** Every measure is computed from
it, with no separate metrics pipeline.

- **Every attempt gets an id and one wide final record.** Each call to cobox
  is an attempt. cobox returns its id in success and error responses alike,
  and ends it in a final record, refusals included, that says what it got, by
  which path, how long each phase took, and, when it did not succeed, why and
  what to run next.
- **A request is the group of attempts** one owner makes for one deploy
  target, grouped by owner and deploy target under a rule the reference docs
  name. A request ends when one of its attempts succeeds, or when that rule
  closes it without a success.
- **Each cobox step and each adapter call records a timed step event** keyed by
  the attempt id, so a slow or failed attempt shows where its time went.
- **Admission and resource readings are part of
  [the decision record](0002-cobox-treats-deployments-as-a-cache.md#the-decision-record)**,
  so replay and diagnosis see the capacity and pressure behind each decision.
- **cobox records why it stops a job before stopping it.** A job that ends on a
  stop cobox did not record is classed as stopped externally, not as an
  application failure.
- **When an attempt fails, cobox captures the adapter's `diagnose` answer once**,
  if the adapter provides one, to keep the application's state at the moment
  of failure. The subcommand is optional and read-only, and cobox treats its
  answer as opaque.

The final record and step events hold named fields only. Job logs and
`diagnose` answers are stored separately, bounded in size, and kept for a
bounded period after their request ends, independent of the deployment's
lifetime; a retained build's logs are kept while the build is retained.
They are never copied into issues or PRs. cobox sends nothing off the box.

### Delivery

**Measurements are delivered to agents, not people.** There is no human-read
report and no metrics command.

- **cobox generates a machine-readable list of qualified improvement
  targets** from the ledger, read through cobox's existing API surface and
  documented when it is built, not through a new user command. An improvement
  target is one cause, such as a reason code or one cause within a driver,
  never a single request. It qualifies on criteria, not by rank or count:
  - its loss in agent time, or its guardrail events, stand out from routine
    variation;
  - it has one attributable cause that a single change could remove;
  - it carries evidence a builder can replay or reproduce;
  - it is traced to a named goal;
  - it is not already claimed.

  A chronic cause can stand out from noise without worsening. It qualifies when
  its loss or guardrail events exceed the configured floor across the minimum
  independent requests in the window, or when it rises above its own history.
  Repeated attempts on one request and a burst from one campaign count as one
  event for qualification. Non-deploy actions use distinct owner-target pairs.

- **Each protected-data or ownership incident becomes an improvement target
  ahead of all other work.** Rate guardrails, such as false failures, are
  judged against their routine variation.
- **Each attempt's CLI and JSON output carries a one-line time receipt** that
  splits cobox's share of the elapsed time from the application's.

Friction reported by agents stays a second intake beside the improvement
target list. A friction issue or PR names the goal and the measure it moves,
or the design-property goal it serves, such as simplicity or staying
application-generic. A behaviour change that no measure covers says so and
what the measures miss; that is a signal the measures need extending.

### The improvement loop

1. **A scheduled orchestrator agent claims every qualified improvement
   target** as a `cobox-friction` issue, following the existing
   search-and-comment procedure, and runs one builder per improvement target
   in parallel. Every heavy step a builder runs, including builds,
   isolated-daemon validation and throwaway deployments, is admitted as a job
   by the shared daemon before it starts, so cobox's admission bounds that
   parallelism. Improvement targets that touch the same code are serialised.
2. **Each change states its expected effect before any code**: the goal, the
   measure or guardrail it moves, and the direction and size of the move.
3. **Each change is judged in order**: CI scenarios on the fake application;
   then replay of the recorded ledger on a recent window held out from
   development, scored by the reviewer rather than the builder; then live
   confirmation, which only observes the installed change through the trend
   and the targeted events.
4. **Each change for an improvement target ends with a verdict**: kept,
   reverted, or no detectable change. A change with no detectable effect is
   kept only if it simplifies cobox. Correctness fixes from the friction
   intake are kept on their own merits.

### Decision rights for design decisions

A design decision ends in one of two states: **agents accept the ADR, or the
human arbitrates.**

- **Agents accept** when research makes it certain that successful comparable
  systems, guided by objectives similar to cobox's goals, use the design.
  Certainty is consensus: an independent reviewer, given the research but not
  its recommendation, reaches the same design.
- **Without consensus**, agents keep researching and experimenting until
  further research and experiments stop changing the answer. Experiments run
  on an isolated daemon or read the shared ledger read-only.
- **If there is still no consensus**, the human arbitrates.

**Some changes are the human's decision alone**, as a change of cobox's goals
is: changes to the goals, changes that redefine the main measure or a
guardrail, and changes that weaken a protection or ownership non-negotiable.
Research can show how comparable systems pursue an objective; it cannot
choose cobox's objectives or the limits on pursuing them.

## Consequences

Work is chosen by measured loss and guardrail events instead of by the order
complaints arrive, and every change carries a falsifiable claim that the loop
checks. Agents can explain a failure days later from the attempt's record,
step events, retained log and `diagnose` answer, without reproducing it.

cobox gains new records: attempt ids, the wide final record, request
grouping, step events, stop reasons and the improvement target list, and the decision record gains resource
readings. Job logs stop growing without bound, and detail older than the
retention period is gone; the final record keeps the durable facts.
Applications may add two optional, read-only adapter answers: `diagnose` at
failure, and their view of queues outside cobox, such as a remote build pool,
for the decision record. cobox works without either.

If grouping by owner and deploy target proves wrong, callers can pass an
attempt id back on a retry to join it to its request.

Replay compares decisions, not their downstream effects under contention, so
live confirmation stays required for admission and reuse changes. cobox's
volume is small, so live verdicts rest on counts of the targeted events more
than on aggregate trends.

Design decisions no longer wait on the human by default; they wait on
research and experiments until those settle them. The human remains the
arbiter of last resort and the owner of the goals, the measure definitions and
the protection rules.

Agents could tamper with what is measured; that risk is accepted and left
unmitigated until it is observed.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Keep the shared box usable and never block a teammate.** The main measure
  counts the time cobox costs every requester, and harm to another owner is a
  guardrail.
- **Use as much of the box as possible.** Queue and hold time count as loss,
  and the decision record shows idle capacity while work waited.
- **Rebuild nothing that could be reused.** Rebuilds forced by refused reuse
  count as loss, with their cause recorded.
- **Many agents and isolated daemons without harm.** Recording why cobox stops
  a job stops one owner's action reading as another owner's failure.
- **Protect irreplaceable data.** Protected-data incidents are a guardrail that
  no improvement may trade against, and each one is worked first.
- **Stay application-generic.** cobox records its own steps, timings and
  reasons; application detail arrives only through the adapter's opaque,
  optional answers.
- **Fail fast.** Failures without a reason and next command are a guardrail,
  and every attempt's final record carries both.

Where it pulls against the goals:

- **Prefer the simplest design that is right.** New record kinds, an
  improvement target list generator, a replay harness and optional adapter
  answers add parts. They are accepted because they live in the ledger and existing output, add no service,
  pipeline or user command, and replace guessing which friction matters.
- **Keep the shared box usable.** Builders running in parallel add load. Every
  heavy step they run is admitted by the shared daemon like any other job, so
  they get no capacity beyond what admission grants, and live confirmation
  adds no load of its own.
- **Protect irreplaceable data.** Agents accepting design decisions without the
  human could accept a change that weakens protection. A change that weakens a
  protection or ownership non-negotiable is the human's decision, so those
  rules keep holding whatever agents accept.
