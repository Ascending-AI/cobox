# 0002 cobox shares the box by priority and treats deployments as a cache

Status: accepted; retarget's in-flight work gate amended by
[ADR 0014](0014-the-app-judges-whether-it-can-roll-forward-in-place.md); the reuse
ladder, cleanup and retarget of detached deployments amended by
[ADR 0018](0018-supervisor-loss-is-reported-and-recovered-on-request.md); box RAM
and CPU admission amended by
[ADR 0028](0028-demand-based-admission-replaces-slot-counts.md).

## Context

cobox records every
deployment on the shared dev box and admits the heavy work that runs on it.

**Who uses the box.** Most work comes from agents: eval runs and experiments, deploys,
retargets and fixture builds, usually with an agent waiting on the result. Scheduled sweeps
run evals in the background, and nobody waits on them. People and agents also use deployments
interactively, from a browser or while debugging, without any cobox job. Sluice units
deploy and validate through cobox like any other agent.

**Early results matter most.** An eval run often shows its failures, or the answer its agent
was looking for, in its first few minutes. The agent then stops it, or fixes the failure and
restarts it. Work that waits for another run to finish loses that early signal, even when the
box would finish both runs in the same total time.

**Reuse saves more than anything else.** A new deployment takes minutes to build. A fixture
takes hours of paid ingestion ([ADR 0001](0001-ingest-once-fixtures.md)).
Sharing a running deployment costs nothing, resuming a paused one costs a scale-up, and
retargeting one costs an incremental rebuild.

**What actually limits work.** The box's CPU and memory are rarely what holds work back.
The limits are:

- external providers' rate limits and the shared GPU service, which every deployment calls;
- per-deployment services, such as document parsing and database connection pools;
- the shared Qdrant pod's memory;
- cobox's own fixed per-class job counts, which held builds while the box sat mostly idle;
- idle deployments, which keep holding memory and connections.

Each limit shows up in a different signal: kernel pressure, cgroup counters, provider errors
and rate-limit headers, pool and queue gauges. A fixed limit per job, or for cobox as a whole,
would hold work back on a quiet day and still overrun a real limit on a busy one.

**Where a deployment's state lives.** An application keeps some of its durable state, such
as a workflow runtime's journals, on volumes in the deployment's namespace. Its databases live
in the shared PostgreSQL, its collections in the shared Qdrant, and its objects in the shared
Garage. cobox cannot assume the application rebuilds the namespace's state from the shared
stores on startup, so losing the namespace's volumes while keeping the databases can leave a
deployment inconsistent.

## Decision

cobox uses as much of the box as possible, as much of the time as possible, without
rebuilding what could be reused. When work competes for the box, cobox divides it by
priority and fair shares instead of making work queue behind fixed limits.

### Jobs claim resources

A job is the only thing that claims resources. Every job has a class, a priority level and,
when it uses one, a deployment.

A job states its **demand**: its unit of work, how much work remains, the most slots it can
usefully run at once, its minimum viable size, and what each slot uses. cobox **grants** each
job a number of slots and changes the grant while the job runs. A job runs the smaller of its
grant and its remaining work.

Consumers never cap themselves. A fixed limit belongs only to a shared resource, reflects that
resource's real limit, and lives in one place next to the resource.

Priority levels, highest first:

1. **Foreground:** work an agent or person is waiting on, and active reservations.
2. **Background:** scheduled work, such as sweeps.
3. **Cache:** deployments that no job or active reservation uses.

A job's class sets its default priority level and minimum viable size. Registered `just dev`
deployments and protected deployments are never preempted.

### Reservations and holds

A **reservation** is a job that is granted no slots. It stands for interactive use of a
deployment that has no other cobox job: an agent debugging, a browser, a person. A reservation
has an owner, one expiry and a heartbeat. Any cobox request that names its deployment counts
as a heartbeat. A reservation is active while its heartbeat is recent, and idle after that
until it expires. An active reservation is foreground; an idle one is cache.

A deployment is **held** while any queued or running job, or any unexpired reservation, names it.
A hold fixes what the deployment is: its revision, configuration, build mode and fixture.
cobox never retargets, reconfigures or destroys a held deployment, except a forced destroy.
Holds are shared: any number of compatible jobs and reservations use one deployment, and a request
that needs something different uses another deployment. A refusal names each holder and when
its hold ends.

A hold does not keep a deployment running. Pausing depends only on priority levels. A
reservation on a paused deployment stays, shows as parked, and resumes the deployment on its next compatible
request.

The eval server names the deployment on each cobox job, and a sweep holds one reservation
across its jobs, so nothing retargets its deployment between them.

### Sharing within a priority level

Work at one priority level shares the box fairly, first across owners, then across each owner's jobs.

- A job starts at its minimum viable size. If there is no room, cobox makes room by shrinking
  peers at the same or higher priority levels that are above their minimum, largest first.
- If every such peer is already at its minimum, the new job queues.
- Capacity left over is divided fairly among the jobs that can use it, and a job that cannot
  use its share gives it back for others.

Shrinking loses no work. A job finishes its in-flight items at the old concurrency and starts
new items at the new one.

### Preemption across priority levels

When higher-priority work is waiting for room, cobox takes it from lower priority levels, gentlest step
first, and moves to the next step only when the measured effect of the previous one is not
enough:

1. **Shrink** lower-priority jobs towards their minimum.
2. **Pause** a deployment whose jobs and active reservations are all at lower priority
   levels, least recently used first.
3. **Stop and requeue** a lower-priority job that can resume.

cobox never throttles or freezes work. A frozen process keeps its memory and database
connections, and time-sensitive clients time out. Throttling memory makes a process thrash
rather than shrink, and throttling CPU silently skews eval latency.

Only a higher-priority job waiting for room triggers preemption. cobox keeps no capacity in
reserve for work that has not arrived.

Protections:

- **Minimum run time.** A job runs for a minimum time before it can be paused or stopped.
- **Grace.** A job gets warning and time to stop cleanly.
- **Work that cannot be redone** is never stopped mid-item. A job holding paid calls in flight
  stops after its current item.
- **Brakes.** Pressure must persist before cobox acts, cobox preempts a limited amount at
  a time, and it does not resume what it just paused until a cooldown passes.
- **Aging.** A job that has been preempted repeatedly is protected from further preemption.
- **Reserved room.** Room freed for a job is held for that job until it starts or gives up.
- **Measured effect.** Room counts as freed only when measured usage drops, not when cobox
  issues the command.

### Adaptive concurrency

cobox has no configured per-job or cobox-wide concurrency limits. It finds the limits by
measuring:

1. **Signals.** cobox reads each signal from its source: kernel pressure for the box, cgroup
   files for each pod and each cobox unit, service endpoints for PostgreSQL and Qdrant, and
   service endpoints the application declares for its runtime services. It reads current
   service metrics from Prometheus, and provider errors and rate-limit headers from the
   services that call the providers. The control path never
   depends on the trace pipeline.
2. **One estimate per resource domain.** Each domain (the box, PostgreSQL, Qdrant, the
   application's runtime services, the GPU service, each rate-limited provider) turns its
   signals into one verdict: room to grow, at target, saturated, or unknown. A GPU service
   that is starting up is warming, not saturated.
3. **One controller per domain.** Each controller keeps a concurrency budget for its domain.
   It grows the budget slowly, and only while the domain is the one limiting work. It cuts
   the budget quickly when the domain saturates, and waits for a cooldown before growing it
   again. Memory and connections kill work when they run out, so their controllers keep a
   margin below the hard limit, remember the level at which work failed, and approach it more
   carefully afterwards. A hard backstop below each such limit stops new work whatever the
   controller says.
4. **Fair division.** Each domain's budget is divided by priority level, then owner, then
   job, as above. A job's grant is the smallest of its shares across the domains it uses.
5. **Per-job control.** cobox tells each running job its grant, and the job adjusts without
   restarting.

Each rate-limited provider has one budget for the whole box, shared by every deployment, rather
than each pod backing off from the provider on its own.

### The decision record

cobox records what it saw and what it decided in its ledger, alongside jobs and
deployments:

- the readings behind each decision, whenever they change and at regular intervals;
- every admission, scaling change, pause, stop and requeue, with the readings and the rule
  that drove it;
- each job's concurrency over time.

The record lasts long enough to audit and tune the design. Each controller is a function of
its state and readings, so the recorded history can be replayed to test a change of
parameters before it ships. cobox can explain why any job is at its current concurrency.

cobox gives every job its identity. Clients send it with their requests, and services record
it on traces and logs, so usage can be attributed to a job as well as to a deployment.

### Evals under preemption

An eval result records any shrink or pause that touched its run, and comparisons flag it.
An eval job that cobox stops is requeued automatically.

### Deployments are a cache

A deployment that no job or active reservation uses is **warm**. It stays running, so later
work can reuse it, until higher-priority work needs the room.

A deployment is in one of these states:

- **Active:** a job or an active reservation uses it.
- **Warm:** it is running, and nothing uses it.
- **Paused:** its workloads are scaled to zero and it keeps all of its data.
- **Gone:** its namespace, databases, Qdrant collections and Garage bucket are deleted.

A running deployment is **attached** while cobox's Tilt unit runs for it, and **detached**
otherwise. A detached deployment still serves through the local ingress, and cobox manages
it as it does an attached one, through the adapter and the namespace.

**Pause and resume.**

- Pause ends the deploy job as intentional, not failed, and stops Tilt. It records replica
  counts, scales the workloads to zero and suspends the namespace's CronJobs. It keeps the
  namespace with its volumes, the databases, the Qdrant collections and the bucket. cobox does
  not wait for the application's work in flight before pausing; work the application keeps
  durably continues when the deployment resumes.
- Resume restores the replica counts, unsuspends the CronJobs it suspended, waits for the
  application to report ready and leaves the deployment detached. Restarting Tilt rebuilds
  images, which costs nearly a fresh deploy.
- Pausing does not free a deployment's Qdrant memory. cobox frees shared Qdrant memory by
  demoting a cache deployment's collections to cold memory tiers in place, least recently used
  first, and never by deleting them. Pressure on the Qdrant pod stops new Qdrant work; it
  does not trigger demotion.

**Reuse before rebuild.** For a deploy without a named instance, cobox tries the cheapest
step first:

1. sharing a running deployment with the same revision, configuration and fixture;
2. resuming a paused deployment with the same revision, configuration and fixture;
3. retargeting a warm, attached deployment that nothing holds;
4. only then, building a new deployment and attaching the fixture to it.

cobox selects the fixture once, before choosing a step, and every step uses that fixture.
Placement never substitutes another fixture, such as an older one already on an idle
deployment, because that would silently change what an eval compares. cobox never ingests
automatically; a fixture is built only on request.

Retargeting a detached deployment means restarting Tilt, so cobox only does it when the
deployment's data is expensive to rebuild.

**Retarget.** A retarget is admitted build work. cobox retargets a deployment only when:

- **it is not held, and has not been used for the minimum warm time.** Between the jobs of
  a sweep, a deployment is briefly unused, and retarget must not take it.
- **cobox owns the checkout.** cobox changes only checkouts it created. A deployment in a
  caller's own checkout can still be shared, paused and
  deleted by the gc.
- **The application judges that it can roll forward in place**
  ([ADR 0007](0007-applications-describe-themselves-to-cobox.md)). If the answer is unknown,
  cobox does not retarget. The application's judgement covers:
  - **Work in flight allows the swap**
    ([ADR 0014](0014-the-app-judges-whether-it-can-roll-forward-in-place.md)).
  - **Its migrations are a forward step.** Every migration applied to the deployment exists
    unchanged at the target revision, which only adds migrations. Otherwise cobox builds fresh,
    because resetting the databases while keeping the application's state in the namespace
    makes them inconsistent.
  - **Its configuration change applies on restart.** A deployment with configuration overrides
    is never retargeted. cobox retargets a deployment without overrides only when every setting
    that differs at the target applies when the service restarts. A setting that changes stored
    data does not.

A retarget reports ready only once `retarget apply` returns, reporting the target revision
and the configuration fingerprint that `retarget check` expected; the application's rollout
includes readiness at the target. The deployment keeps its fixture, and cobox establishes a
verification receipt for the new target, as it does after attach. Ownership
passes to the retargeting caller, and the event log records the previous owner.

**Cleanup.** Only the nightly gc deletes, and only by rule:

- a deployment that is obviously dead: its namespace or checkout disappeared, or it failed
  and nothing holds it;
- a deployment whose PR is merged or closed, and that has been unused for the dead-idle
  period;
- a deployment that has been paused and unused for the paused-retention period.

cobox records each deployment's branch, head commit and PR at deploy time, and the nightly gc
refreshes PR state in one query. A deployment whose PR state cobox never fetched is never
deleted on PR grounds. `cobox pin` keeps a deployment from the gc; preemption may still pause
it. Protected deployments hold irreplaceable data and are never paused, retargeted or
deleted. Disk is managed by box-level hygiene, not by cobox.

## Alternatives considered

**Fixed per-class job counts and ceilings.** Simple and predictable, but a count low enough for a busy
day wastes the box on a quiet one, and a count high enough for a quiet day overruns a real
limit on a busy one. The limiting resource also differs by workload and changes over time.
Rejected in favour of measured, per-domain budgets.

**Per-job resource limits.** cobox cannot predict what a job will need, and most limits sit
outside the box: provider rate limits, the GPU service, shared Qdrant. Rejected; concurrency
is the control, set from measurements.

**Work never preempts work at its own priority level.** This is what Borg does for production work, to
avoid preemption cascades. On this box it makes a second eval wait for the first to finish,
and its agent loses the early signal. Rejected in favour of fair shares down to each job's
minimum viable size, which shrinks work rather than stopping it and so cannot cascade.

**Throttling or freezing lower-priority work.** Rejected: frozen work keeps its memory and
connections, memory throttling thrashes, and CPU throttling corrupts eval measurements.

**Leases as "keep running" claims.** A lease that keeps its deployment running makes leased
deployments impossible to preempt, and most leased deployments sit idle. Rejected: jobs claim
resources, and reservations hold only what a deployment is.

**Keeping headroom in reserve for higher priority levels.** Rejected: it wastes the box most of the
time, against the goal.

**A fixed time to live for idle deployments.** It destroys reusable deployments on a clock
unrelated to demand, and pays a rebuild, sometimes an ingestion, to free room nothing needed.
Rejected.

**No gc.** Dead deployments would hold room until someone noticed. Rejected.

**Resuming by restarting Tilt.** It rebuilds images, which costs nearly a fresh deploy.
Rejected.

**Hibernation by fixture capture, or destroy with kept data.** Both delete the namespace and
with it the application's state on the namespace's volumes, so a restored deployment could
be inconsistent with its databases. Capture also needs its own provenance that fixture reuse
and eval comparisons must exclude. Rejected.

## Consequences

- Idle capacity holds reusable deployments, so agents and sweeps get one in resume or retarget
  time rather than build time.
- A second agent's eval starts at once with a fair share instead of waiting for the first, so
  both agents see early results.
- Sweeps give way to agent work and run in what is left.
- cobox changes running work: it shrinks jobs, pauses deployments that others are using at
  lower priority levels, and stops and requeues resumable jobs. Every job must accept a concurrency
  change while it runs, and every long job should be resumable.
- Work that goes around cobox is invisible to the controllers, so heavy work must run through
  cobox, and eval runs must go through the eval server or name their deployment.
- Agents and people using a deployment interactively hold it with a reservation, and must
  keep the reservation alive to keep it at foreground priority.
- Tuning needs the decision record, so the measurements and the record come before the
  controllers that depend on them.
- Retarget and Tilt re-attachment are builds after readiness that pass through admission.
  File-change rebuilds under a developer's `just dev` stay outside admission.
