# 0026 The score counts what cobox caused, from complete evidence

Status: accepted. The maintainer delegated cobox decisions on 7 Dec 2026 and asked for this to be
settled by research (#133). A research report and an independent designer, who was given
the evidence but not the report's recommendations, reached the same definitions. On the
one point where they differed, this record adopts the designer's answer, for the
reason given under "False failure". Refines
[ADR 0012](0012-development-is-steered-by-measured-goals.md), whose main measure and
guardrails change only by ADR.

## Context

ADR 0012 steers cobox by one main measure, agent time lost to cobox per request, and by
guardrails that must never regress. It left five terms undefined: irreplaceable data,
harm to another owner, false failure, rebuilds when reuse was blocked by a busy
deployment, and when each part of the measure starts counting. Without them, the
protected-data guardrail measures nothing, and the main measure stays null over any
window that includes older rows.

Comparable systems agree on the shape of each answer:
- **Attribution:** AWS's EC2 service-level agreement excludes customer-caused outages.
  Google SRE postmortems separate impact from triggering and contributing causes. Borg
  reports evictions by cause, and records a job's owner apart from its placement.
- **Failure classes:** Buildkite separates a command's own exit from an infrastructure
  error. Kubernetes separates a probe signal from the action taken on it, and lets a
  threshold absorb transient failures. Prometheus keeps a condition pending before it
  fires.
- **Cache misses:** Gradle, Develocity and Bazel explain each miss by its cause, and
  separate a legitimate input change from an avoidable one.
- **Partial data:** Prometheus recording rules, Monarch's partial results and Flink's
  per-input watermarks all track coverage for each input. A combined result waits for
  every input it needs.

## Decision

**Protected data is an explicit inventory, empty today.** The protected-data guardrail
counts confirmed loss of, or damage to, a dataset named as irreplaceable in cobox's
configuration. Nothing on the box is irreplaceable today: every fixture can be rebuilt
from its recipe. So the list is empty, and the guardrail is a known zero from the date
the list is recorded. Earlier periods stay unknown. Damage to rebuildable data counts as
harm to its owner, below.

**Cross-owner harm counts confirmed effects that cobox caused.**
- It counts an adverse effect that cobox caused, or materially contributed to, on work
  held under an owner label other than the one that requested or benefits from the
  effect.
- An owner is the recorded agent or owner label, never a daemon. Daemon ids and
  ownership stamps establish cobox's authority to act on a resource, not whose work
  was harmed.
- Whose work was affected comes from live leases and job claims, and, for data damaged
  without a live claim, from recorded data ownership.
- Disruptions caused by the workload, the caller or something external, and those
  whose cause is unresolved, are recorded with that cause and never counted.
- While attribution is incomplete, the confirmed count is reported as a lower bound.

**A false failure is a terminal verdict cobox got wrong.**
- It counts once per final attempt when cobox reported failure, or refused, on grounds
  that the evidence available at decision time contradicts under the applicable
  contract.
- A **wrongful refusal** is one of these, reported as its own subtype. A refusal that
  ends a request costs nothing in the main measure, because no later retry is charged,
  so this guardrail is the only place it is seen. Its retry loss is still charged to
  the main measure when a later attempt succeeds.
- Transient `degraded` flips are health events, not false failures. Any terminal
  outcome they lead to is judged by the same rule.
- A later ready answer contradicts a claimed exit only when it comes from the same
  start and the same workload identity, with no restart, retry or new prerequisite in
  between.
- A deadline failure is false only if readiness was already met by the deadline, or
  cobox ended the wait early.
- A workload's own exit, correctly reported, is a real outcome.

**A rebuild counts against cobox only when cobox passed over a reuse that was
possible.**
- The forced-rebuild part of the main measure charges a rebuild when the recorded walk
  shows that cobox overlooked, or wrongly refused, a safe reuse path.
- When genuine contention left no safe reuse path, the rebuild is recorded by cause,
  with its count and measured cobox time, as a diagnostic driver outside the main
  measure.
- A busy flag alone is not genuine contention, because shared leases may still permit
  reuse.

**Each part of the main measure counts from its own coverage start.**
- Each part publishes the date from which its evidence is verified complete.
- Earlier windows stay visible, with nulls, known subtotals and coverage counts.
  Backfill applies wherever retained evidence supports the same definition.
- The combined measure is published only over requests for which every part is known.
  Its start is the latest of the parts' starts, and a gap after that date leaves the
  affected window null.

## Consequences

- **Implementation is deferred.** These definitions change how
  `/api/improvement-targets` computes the guardrails and the main measure, and need new
  evidence: a false-failure verdict with its subtype, contention causes on reuse
  walks, and coverage start dates for each part. Their consumer is ADR 0012's
  improvement loop, which isn't running while cobox is low priority. So the computation
  is tracked in #181, and built when the loop restarts.
- **Pulls against simplicity:** each effect and verdict needs evidence of cause. The
  definitions trade that simplicity for guardrails that can't be gamed and a score
  that only blames cobox for what cobox did.
- **Slower headline:** the combined measure publishes later, because it waits for
  complete evidence.

## Goals

- **Advanced:**
  - never harming a teammate, because harm and its cause are recorded;
  - protecting irreplaceable data, because its scope is explicit;
  - failing fast, because a wrong verdict, wrongful refusals included, is visible;
  - rebuilding nothing reusable, because only avoidable rebuilds are charged.
- **Pulls against:** the simplest design, accepted because definitions that blame
  cobox for outside causes would steer work toward the wrong fixes.
