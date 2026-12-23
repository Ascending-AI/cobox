# Admission replay

The reviewer runs `just replay` from main against a read-only ledger snapshot. The
orchestrator runs the same recipe with `--self` before claiming targets. The
[decision library](../src/cobox/tower/decisions.py) contains unified demand-based
admission (`admission` decisions covering reactive ceilings, class enablement,
asymmetric unmaterialized RAM/CPU/store headroom, DRF/aging/FIFO ordering,
strict head-of-line reservation, and the empty-in-flight liveness escape hatch)
as well as legacy replay handlers for historical `ceiling`, `slot`, `selection`,
and `shared_selection` records. Provider gates, shared admission and launch
effects remain outside replay. The `_pressure_snapshot_ready` gate also stays
outside replay. It waits for pressure relief operations and subsequent fresh
readings before admission continues. No outcome after a changed decision is
simulated.

## Recording

Admission records inputs and outcomes in `decision_input` and `decision_record`
(currently input `schema: 4`; historical `schema: 2` and `schema: 3` records remain
replayable). Every decision in a tick shares one content-addressed input row. Per-decision
contexts retain the remaining queue ids, running counts and selection state. Queue
positions preserve the ledger's creation-time and rowid order, and each queued entry
carries its frozen `priority`, `created_at`, `demand` (`ram_bytes`, `cpu_cores`, and
optional `store_connections`) and `demand_source` (`explicit`, `learned`, or `default`).
Each tick also records `active_jobs` (in-flight jobs with admission/start timestamps,
live cgroup `memory_current_bytes` when readable—or the owning isolated daemon's latest
`claim_observed.mem_current_bytes` for shared-claim holders—frozen `demand` and
`demand_source`, `priority`, and shared-claim identity; recorded as `None` with a
field-scoped `active_jobs_unavailable` marker if active-job collection fails or exceeds
`MAX_ACTIVE_JOBS`), inline box PSI `pressure` (`cpu_some10`, `memory_some10`,
`io_some10`), configured `classes` alongside `slots` and `ceilings`, and
per-priority-tier `tier_queue_epochs`. In ADR 0028 step 1a (`schema: 3`), `demand` and
`demand_source` were `None`; step 1b bumped `INPUT_SCHEMA` to `4` when populating frozen
demand at enqueue and shared-claim demand forwarding so no prospective window pools
null-demand (`schema: 3`) and populated-demand (`schema: 4`) records, and ADR 0028's
cutover window opens only on `schema: 4` records (after any pre-upgrade queued jobs with
`demand: null` have drained). Shared-claim `claim_observed` readings expire after
`CLAIM_OBSERVED_MAX_AGE_SECONDS` (default `2 * LEASE_TTL_SECONDS`) so stale reports from an
offline or rolled-back isolated daemon revert to `None`. Selection records
the last started owner at each call, including calls after an earlier launch in
the same tick. Each input names the clock, configuration fingerprint, cobox
revision and decision source digest. Ceiling readings are inline; diagnostic
resource readings refer to retained `resource_sample` rows. A missing reference
stays missing.

The [recorder's bounds](../src/cobox/tower/decision_recording.py) govern input
size, pending writes, retained rows and age. Age retention expires on background
writes. The row cap can shorten that history; replay reports observed and
projected rows and bytes, the effective retention estimate, and an unreplayable
marker when the cap removes unexpired records. Oversized inputs retain an
unavailable marker. A full writer drops recording, reports the gap, and leaves
admission running. Broken or slow recording never waits in admission. Evidence
contains no environment values, job logs or diagnose answers. Replay checks
`job.held` and `job.launching` events within the retained age interval against
recorded decisions after the recording epoch, including after a rollback or lost writer. Unmatched events are
unreplayable. Legacy coverage and row-cap markers remain visible but do not enter
the quality floor; unmatched admission events lower coverage for their decision
kinds.

## Revision isolation

The [scorer](../src/cobox/tower/replay.py) runs each revision's decision module in
a separate Python process. The recipe loads source through git before replay; only
that module comes from the candidate. Direct imports of `cobox`, adapters, git,
filesystem, network and clock modules fail inside the worker. An audit hook
rejects ordinary file and process calls. This catches accidental external reads;
it is not a security boundary for hostile Python. Allowed modules expose
transitive references, including clocks and process state. Workers receive only
the hash seed in their environment. Review decision code for transitive reads.
Each worker repeats decisions and permutes map and queue storage order, keeping
recorded positions. Repeats also run in separate processes with different hash
seeds. Different answers are nondeterminism.

The recording revision must reproduce its outcome and match its source digest.
Absent inputs are unreplayable. If the recording revision and base succeed, a
candidate exception or nondeterministic answer contradicts the change. An actual
lookup of an absent recorded input stays unreplayable. Differences between the
recording and base need a merged-change explanation keyed by decision id.
Candidate flips compare against the candidate's own base. The report retains each
revision's log, coverage by kind, consecutive slices and the ledger and harness
hashes. Worker timeouts scale with the batch's row count. Process failures retry and
remain unreplayable if they persist. A repeated candidate timeout contradicts
the change only after the recording revision and base succeed; it is reported
as a timeout.

## Claims and windows

A refactor uses the retained records and requires zero compared flips, including
validation work. Every observed real kind must meet the coverage and fidelity
floors. Claims name the affected kinds; each must meet the per-kind minimum. With
no kinds declared, all core admission kinds are required. Correctness fixes also use
retained records. An improvement requires a JSON claim registered before code, a
candidate base and a window file:

```json
{
  "change": "admission-change",
  "registered_at": "<UTC timestamp before code>",
  "mode": "improvement",
  "kinds": ["ceiling"],
  "direction": "release",
  "minimum_loss_seconds": 60
}
```

An improvement must state a positive `minimum_loss_seconds`.

Run `just replay --open-window --candidate REF --base BASE --claim CLAIM
--window WINDOW` at the commit, before events arrive. This writes
window state without scoring a snapshot.

Hold claims use `direction="release"`. Selection claims use `fifo`,
`rotate_owner`, or `owner` with the claimed `owner`. An optional `job_class`
restricts the target. These predicates work on future job ids.

A policy-family replacement claim (ADR 0028) requires `mode: "improvement"` with a
prospective window and positive `minimum_loss_seconds`, sets `two_sided: true` (or
`direction: "replace"`) with `release_prefixes` (default `["slots."]`),
`protect_prefixes` (default `["demand."]`), and an explicit pre-registered
count/ratio exposure cap (`max_exposure_fraction` in `[0, 1)` and/or
`max_exposure_count`). Per ADR 0016, exposure carries no estimated seconds; caps
bound independent newly held events strictly below released events
(`exposed_events < released_events`). Expected protection holds matching
`protect_prefixes` are accounted against the exposure cap rather than failing
immediately as wrong-way flips; all newly held jobs (including explained
out-of-class flips) count toward the exposure cap, and any unidentifiable exposure
fails safe (`silent`, never `supports`). `supports` requires observed release
queue wait meeting `minimum_loss_seconds`, exposure within the registered cap,
zero unidentifiable exposures, zero unexplained out-of-class flips, and zero
guardrail failures; exceeding the exposure cap, missing the loss-bound floor once
minimum counts are met, or leaving an out-of-class flip unexplained yields
`contradicts`.

`--window` stores the opening commit time, decision digest, base and score
watermark. A changed decision digest reopens it. A rebase preserving that digest
keeps its opening time and changes its base. Scoring before the count or time limit is ready refuses without saving a score
or consuming events. Each accepted score consumes its interval;
a rescore needs newer events and starts after the watermark. Windows extend
forward only. Prospective windows never pool differing recording schemas, while
retained-history refactor and correctness checks replay `schema: 2`,
`schema: 3`, and `schema: 4` records together. Count, time limit, coverage
and fidelity settings live in [Settings](../src/cobox/tower/replay.py) and are
marked as starting values.
Self replay checks fidelity separately for each recording revision (scoped to
that revision's own decision source) and applies coverage floors and per-kind
counts to their pooled decisions.

Claim tombstones are excluded from replay job inputs. Validation owners beginning `isolated:` and shared-hold jobs remain queue inputs
but contribute no loss or event count. Requests count once; jobs outside requests
count once. Bursts by one owner and class with no hour-long idle gap count as one
campaign. Later decisions in the same request or the same observed contended queue
are downstream until the queue is observed empty. Legacy per-class decisions use
per-class `queue_epochs`; unified `admission` decisions use per-priority-tier
`tier_queue_epochs` that close as soon as an admission pass leaves zero held jobs
in that tier.

## Results

The [ADR's classes and verdicts](adr/0016-changes-are-scored-by-replaying-recorded-decisions.md)
govern the report. A flip's recorded queue loss is an upper bound, deduplicated
by request or job. Missing intervals carry no invented loss. Turning a passing
hold check into a hold is exposure without a number. Selection bounds use the
candidate winner's recorded wait. Selecting no job is unnumbered exposure for
the baseline job. Other main-measure parts are outside admission's recorded loss.

Admission guardrails name invalid selections separately, require a message on
every hold, and check any reported refusal or failure without a reason and next
command. Protected-data and ownership effects are outside these pure rules.
Guardrails inspect all retained inputs, including validation and downstream
decisions outside the score interval. False-failure witnesses need reviewer
rulings. Each guardrail witness must become a permanent fake-application CI
scenario. Live confirmation remains required, including when replay is silent at
its time limit.

Payloads and logs stay on the box. Only counts and decision ids belong in a PR. A
harness change lands before a decision change that relies on that judge. See the
[replay runbook](../runbooks/replay/runbook.md) for reviewer and isolated daemon
commands.
