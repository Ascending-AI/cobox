# 0014 The application judges whether it can roll forward in place

Status: accepted; amends retarget's in-flight work gate in
[ADR 0002](0002-cobox-treats-deployments-as-a-cache.md).

## Context

A retarget rolls a deployment forward in place: it keeps the namespace and the
application's durable state and swaps the code under them
([ADR 0007](0007-applications-describe-themselves-to-cobox.md)). Work that the
application has started may be replayed against the new code, and a
replay that takes a different path can wedge.

ADR 0007 gives the application the judgement of whether a deployment may roll
forward in place. ADR 0002 states one application's rule inside cobox: an
idle-time check on its durable workflow engine, with a window beyond which
scheduled work does not count. That rule fails for applications that run
recurring work forever. Such work always has a next run due soon, so no window
ever sees the deployment quiet, and every retarget is refused. A deployment that
cannot retarget is destroyed and rebuilt instead, which costs a full deploy.

A deploy that names an instance asks the application once during planning and
refuses on the first busy answer. The admitted retarget job waits a
bounded time for work to finish, but a named instance never reaches it.

Durable execution systems never block a deploy on work that has not started.
They keep started work on the code it began with, or rely on steps the new code
can still match. Restate sends new invocations to the latest deployment, and an
invocation is pinned to its deployment when it starts running. Temporal pins or
patches running workflows while new versions deploy. Step Functions runs an
execution on the version it started with. DBOS recovers a workflow only on the
version it started on. Inngest deploys while runs wait or sleep and matches
their completed steps by name. Waiting for a fully idle system is documented, by
Azure Durable Functions, only for applications with predictable idle periods.

A retarget swaps code in place and keeps no old code for started work to finish
on. Restate's [versioning guidance](https://docs.restate.dev/operate/versioning)
warns that overwriting the code at a deployed endpoint can make in-flight
invocations fail on replay. A gate on started work therefore stands in for the
pinning these systems provide.

## Decision

**The application judges whether a deployment can roll forward in place.** Its
`retarget check` answer covers every application gate, including whether work in
flight allows the swap ([ADR 0007](0007-applications-describe-themselves-to-cobox.md)).
cobox encodes no rule about which of an application's work in flight blocks the
swap. An unknown answer means cobox does not retarget.

**A named instance gets the bounded wait during planning.** When a deploy names
an instance, planning asks the application with the same bounded wait the
admitted retarget job uses, instead of refusing on the first busy answer.
Automatic candidate selection keeps asking without waiting and moves on to the
next rung of the reuse ladder. The planning wait holds no lease or lock, and the
admitted job checks again, so a named deploy may wait twice.

**cobox shows the application's reason on every answer.** On an allowed answer
it shows the reason too, so a warning about work that does not block, such as
paused work, reaches whoever might act on it.

**A refusal names what blocks and the next command.** The application's reason
says which work blocks the swap and how to clear it: retry once it finishes,
resume it, or cancel it. cobox passes that reason on. cobox offers destroying
the instance and deploying again only when the caller owns the deployment and
it holds no uncaptured corpus; otherwise it suggests deploying under a fresh
instance name.

## Consequences

- An application with recurring durable work can be retargeted between runs.
- The application's rule can change without a cobox change. Its contract docs
  record the rule.
- A named instance may wait during planning. The wait is bounded, and it ends
  as soon as the application answers that the swap is safe.
- The check runs before the swap, and the application can start new work in
  between. cobox accepts this; started-only checks make that window narrow.
- Reporting work that broke after the swap belongs to the application's
  adapter, alongside the rollout it performs. cobox does not inspect it.

### Guidance for applications with durable executions

This guidance is not part of the contract; it records what comparable systems
do.

- **Work blocks only once it has started.** Work has started once the runtime
  has journaled it or pinned it to the old code.
- **Scheduled work that has not started does not block.** It has no history to
  replay and runs on the new code. Report it as evidence.
- **Started work that waits on a long sleep or an external event blocks.** The
  sleep or event fires unattended and replays the work on the new code, with
  nobody there to see it. The application's reason names it with the command
  that cancels it.
- **Paused work does not block.** It resumes only when someone deliberately
  resumes it, and that person has been shown the warning. Report it as started
  work whose history will replay against the new code if it is resumed after
  the swap, with the commands to cancel it or to resume it before retargeting.
- **Keep a gate.** Checking for started work is cheap, rarely fires on an idle
  deployment, and catches real work left by a run that just ended.
- **Handler compatibility is the application's concern.** Removing or renaming
  a handler that still has scheduled work, or changing its input incompatibly,
  breaks that work whenever it runs. The application keeps such handlers until
  their work has drained, as it does for any release.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Rebuild nothing that could be reused.** Deployments with recurring work
  retarget in place instead of being destroyed and rebuilt.
- **Stay application-generic.** cobox encodes no rule about which of an
  application's work in flight blocks the swap; the application states its
  rule through the adapter.
- **Fail fast.** A refusal names the blocking work and the next command, and a
  named instance is not refused for work that would finish in moments.
- **Protect irreplaceable data.** Protection, pins and cobox's own retarget
  gates are unchanged, and an unknown answer blocks the swap.

Where it pulls against the goals:

- **Fail fast.** Planning for a named instance can wait. The wait is
  bounded and the caller asked for that instance; refusing on a busy moment
  sends the caller to a fresh deploy and a full rebuild.
- **Protect irreplaceable data.** cobox trusts the application's judgement
  about its own work. Only the application can see which of its executions
  are safe, and cobox's protection does not depend on that answer.
