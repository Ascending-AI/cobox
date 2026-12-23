# 0028 Demand-based admission replaces static per-class slot counts

Status: accepted; amends [ADR 0002](0002-cobox-treats-deployments-as-a-cache.md) (§Jobs claim resources and §Adaptive concurrency for box RAM and CPU), amends [ADR 0016](0016-changes-are-scored-by-replaying-recorded-decisions.md) (§How each decision is classed and §How results are stated for unified queue epochs and two-sided policy-family replacements), and refines [ADR 0017](0017-a-shared-claim-keeps-one-identity-through-timeouts.md) for immutable demand parameters on shared claims. Settled by independent blind consensus under [ADR 0012](0012-development-is-steered-by-measured-goals.md#decision-rights-for-design-decisions).

## Context

cobox's admission controller gates queued work behind static per-class `[slots]` (`build`, `ingest`, `eval`, `other`) alongside reactive box and store ceilings (`load1_max`, `mem_available_min_gib`, PostgreSQL backends, and Qdrant memory and pressure). Static per-class counts fail in both directions: they hold waiting work behind an artificial class wall while other classes sit idle, yet provide no real upper bound when multiple classes run concurrently. Raising one class's slot count merely shifts queuing onto the next class wall.

Simply removing `[slots]` and relying on reactive ceilings fails under startup lag. A newly admitted job takes tens of seconds to minutes to pull images, compile, allocate heap, and move Linux's exponentially damped `load1`; memory usage commonly peaks well after startup. Because cobox admits queued jobs in a tight loop inside one tick against a single `MachineSnapshot`, reactive ceilings alone allow an arrival burst to launch simultaneously before the first job's footprint appears, inviting thundering herds and OOM kills. Conversely, booking every running job's peak demand statically on top of `load1` and `MemAvailable` double-counts jobs whose footprint already appears in host telemetry and over-holds.

Ledger measurements on a shared development box also established three structural realities:

- Static per-class slots accounted for the vast majority of tracked real-job queue wait while box CPU, memory, and database ceilings had abundant headroom.
- Job footprints vary widely across corpora and attempt kinds, peak CPU far exceeds lifetime average CPU, and newly admitted jobs remain nearly invisible to host telemetry immediately after launch while memory peaks much later.
- The worst observed box saturation episodes came from non-cobox workloads while cobox held no slots, proving reactive box ceilings must remain as an unconditional hard backstop.

Comparable production schedulers—Google Borg and Autopilot, Kubernetes `kube-scheduler` (`assumedPod`), VPA, and Koordinator, Apache Impala (`admissiond`), Slurm (`cons_tres` and multifactor aging), Bazel local resource budgets, Ray, and Mesos DRF—converge on synchronous in-flight demand booking at admission, asymmetric handling of non-compressible memory versus compressible CPU, historically learned peak-usage defaults with explicit overrides and OOM bumps, unified priority and multi-resource fair-share queues, and reactive safety backstops.

[ADR 0002](0002-cobox-treats-deployments-as-a-cache.md) originally framed admission around elastic per-job slot grants driven by AIMD controllers per resource domain. On a single shared host running mostly discrete builds, deployments, and ingestions, box RAM and CPU are better governed by frozen per-job demand vectors deducted against measured headroom rather than AIMD grant controllers, while external rate-limited providers keep per-provider controllers and mid-run elastic grants remain deferred.

Under [ADR 0012](0012-development-is-steered-by-measured-goals.md#decision-rights-for-design-decisions), a production systems survey and the read-only box ledger analysis were given to an independent blind reviewer with the researcher's recommendation withheld. The blind reviewer independently derived the same core architecture across every settled choice below. The research synthesis, aggregate ledger evidence, blind consensus summary, and staged rollout plan are archived in the project's issue record. Numerical starting constants live in code and reference documentation rather than this ADR so they can be calibrated without reopening settled architecture.

## Decision

Replace static per-class `[slots]` with a unified, pure-function demand-based admission controller in `tower/decisions.py`, amending [ADR 0002](0002-cobox-treats-deployments-as-a-cache.md) for box RAM and CPU admission and amending [ADR 0016](0016-changes-are-scored-by-replaying-recorded-decisions.md) for unified queue epochs and two-sided replacement scoring.

### 1. Demand vector and resolution

Every queued job carries a **demand vector** and a **priority level**:

- **Vector:** `ram_bytes`, `cpu_cores`, and optional per-store `store_connections[store]`. Store-connection booking applies only when explicitly declared via `--demand` (or a future app-contract `describe` field under [ADR 0007](0007-applications-describe-themselves-to-cobox.md)); reactive store ceilings always apply. External provider rate-limit budgets stay with their per-provider controllers ([ADR 0002](0002-cobox-treats-deployments-as-a-cache.md)).
- **Priority:** `foreground` or `background`. Idle cache deployments are never queued jobs.

**Resolved once and frozen.** cobox resolves a job's demand once at enqueue time, persists it on the job row alongside its provenance (`source`: `explicit` | `learned` | `default`), and records both in `decision_input`. Freezing demand at enqueue keeps admission replay deterministic ([ADR 0016](0016-changes-are-scored-by-replaying-recorded-decisions.md)) and lets every hold explain the exact estimate and where it came from.

**Resolution precedence (first match wins):**

1. **Explicit caller override (`explicit`):** `--demand` on CLI commands or a `demand` JSON object on `POST /api/jobs` and `PUT /api/jobs/claims/{identity}`, intended for atypical workloads. If an explicit `ram_bytes` or `cpu_cores` exceeds the box's total usable capacity (`total_ram - mem_available_min` or `load1_max`), cobox fails fast at submission with the limiting dimension, usable capacity, and a `next:` command (`--demand` within box capacity or `cobox status`). An impossible job is never queued.
2. **Learned from `job_usage` (`learned`):** Hierarchical lookup keyed strictly on identifiers cobox already owns (no app-specific heuristics):
   `(app, class, kind, recipe_or_target)` → `(app, class, kind)` → `(class)`.
   The most specific level meeting the configured minimum sample count is used. Using `recipe_or_target` sizes resource demand only; it never selects fixtures ([ADR 0011](0011-fixtures-are-selected-by-recipe-and-inputs.md)).
   - `ram_bytes`: time-decayed upper-tail peak memory quantile with a slow decay half-life.
   - `cpu_cores`: time-decayed upper-tail peak CPU quantile with a faster decay half-life than memory.
   - **OOM-kill override:** A confirmed cgroup OOM kill (`memory.events` `oom_kill > 0`, or an external `SIGKILL` with no cobox stop intent when cgroup OOM counters are unavailable—never raw exit status alone, which includes cobox's intentional stops) bypasses quantile smoothing for that key and applies an immediate multiplicative upward bump above the observed peak.
3. **Hardware-relative cold-start class defaults (`default`):** Hardware-proportional starting priors per semantic job class when no explicit override or learned key is available.

**Clamping non-explicit estimates.** Every `learned` or `default` demand vector is clamped to the box's total usable capacity (`total_ram - mem_available_min` and `load1_max`) at resolution time, with a diagnostic note recorded when clamping applies. Clamping guarantees an inflated historical estimate or OOM bump can never exceed box capacity and stall the queue behind other owners.

**Isolated daemons and shared claims ([ADR 0017](0017-a-shared-claim-keeps-one-identity-through-timeouts.md)).** Because a shared-claim holder on the box daemon is a lightweight placeholder unit whose own cgroup reports near-zero usage:

- An isolated daemon resolves `demand` and `source` from its own ledger and persists them before first submission as **immutable claim parameters** on `PUT /api/jobs/claims/{identity}` (regenerating `openapi.json` via `just openapi`). Repeat submissions with identical parameters remain idempotent and changed parameters remain refused per ADR 0017. Claims from older clients omitting `demand` receive the class cold-start default.
- **Live observed memory is never sent on `PUT /api/jobs/claims/{identity}`.** Instead, the isolated daemon reports live cgroup memory (`mem_current_bytes`) for its active claims via an additive `claim_observed` map (keyed by claim identity) on the existing per-daemon lease renewal (`PUT /api/daemons/{daemon_id}/lease`). `claim_observed` is excluded from ADR 0017's immutable parameter comparison.
- The box daemon books the forwarded demand against the holder job so isolated-daemon bursts cannot blindside the shared host.

### 2. In-flight startup-burst accounting (unmaterialized demand)

**Definition of active.** For startup-burst accounting, a job is **active** (in flight) from admission (`admitted_at`) until its startup phase ends (`slot_released_at`, retaining the existing immutable ledger column name to mean startup phase ended) or the job reaches a terminal state. Running jobs past `slot_released_at` and steady-state serving deployments carry zero unmaterialized startup reservation because their steady-state footprint is already reflected in host readings and managed as cache by pressure relief. Interactive deployment leases are not queued jobs and carry no startup reservation.

**Synchronous within-tick deduction.** Under cobox's single-daemon admission lock, every candidate admitted earlier in a tick immediately deducts its full `demand` from the tick's working headroom before the next candidate is evaluated (Kubernetes `assumedPod` pattern). This eliminates single-tick thundering herds without adding cross-tick races.

**RAM (non-compressible — no short timer expiry).** Reserve only the portion of demand that has not yet materialized in measured memory, preventing both double-counting and premature release before late memory peaks:

- Let `M_i` be active job `i`'s attributable live memory (`memory.current` of the job systemd cgroup, pod/container cgroups for a deployment, or the latest `claim_observed.mem_current_bytes` reported on daemon lease renewal).
- When `M_i` is attributable:
  `unmaterialized_ram(i) = max(0, demand_ram(i) - M_i)` until `slot_released_at` or job exit. Attributable RAM reservations never expire on a short timer.
- When `M_i` is unreadable or out-of-cgroup (such as external `cobox admit` stacks or shared claims with no recent `claim_observed` reading):
  `unmaterialized_ram(i) = demand_ram(i)` until `slot_released_at` or a configured fallback cap approximating observed time-to-peak memory.
- Effective RAM headroom:
  `H_ram = (MemAvailable - mem_available_min) - sum_active(unmaterialized_ram(i))`.

**CPU / `load1` (compressible — exponential decay).** Because CPU is compressible and Linux `load1` is an exponentially weighted moving average, the unmaterialized share of an active job's CPU demand decays exponentially with `load1`'s moving-average time constant from `admitted_at`:

- `unmaterialized_cpu(i) = demand_cpu(i) * exp(-age_i / tau_load1)`.
- Effective CPU headroom:
  `H_cpu = (load1_max - load1) - sum_active(unmaterialized_cpu(i))`.

**Hard reactive backstop and admission predicate.** Existing box and bound-store ceilings (`load1_max`, `mem_available_min_gib`, `pg_backends_max_fraction`, and Qdrant memory and pressure ceilings) remain mandatory hard gates against non-cobox box load. A candidate `j` is admitted iff:

1. All applicable reactive box and store ceilings pass;
2. `demand_ram(j) <= H_ram`;
3. `demand_cpu(j) <= H_cpu`; and
4. For any bound store `s` with declared connection demand, `demand_conn(j, s) <= H_conn(s)`.

When a demand check fails, cobox records a `demand.<resource>` hold naming the limiting resource, shortfall, active reservations, demand provenance, and next command (`cobox status` or `--demand` override).

**Empty-in-flight single-job liveness escape hatch.** If a queued job's clamped demand still exceeds current headroom while **zero other jobs are active** (no in-flight startup reservations remain) and all reactive ceilings pass, cobox admits that single job and records a diagnostic warning. This ensures baseline host usage or conservative clamping can never deadlock the queue, without waiting for long-running serving deployments or post-startup jobs to exit.

### 3. Unified queue ordering, fairness, head-of-line reservation, and pressure relief

One unified queue replaces the per-class admission loop. Each tick, a pure ordering function ranks all queued jobs strictly by:

1. **Priority tier:** `foreground` strictly before `background`. Each class sets a default tier in `[classes.<name>]`; callers may override via `--background`.
2. **Owner fair-share (DRF):** Within a priority tier, rank owners by smallest dominant share of currently booked active demand across RAM and CPU:
   `max_r (sum_{i in owner, active} max(demand_{i,r}, observed_{i,r}) / capacity_r)`.
   An idle teammate with zero booked share always ranks ahead of an owner already holding active work, preserving [ADR 0002](0002-cobox-treats-deployments-as-a-cache.md)'s "first across owners, then across each owner's jobs".
3. **Aging within an owner:** Within an owner's own queued jobs, jobs waiting past the configured wait threshold rank ahead of newer jobs (oldest first). An aged job belonging to a busy owner never jumps ahead of an owner with a strictly smaller booked dominant share, and background jobs never age into foreground.
4. **FIFO:** Within the same owner and aging bucket, FIFO by queue position.

**Head-of-line reservation and displacement ([ADR 0002](0002-cobox-treats-deployments-as-a-cache.md)).** The first queued job in order that does not fit becomes its priority tier's **queue head**, reserving its `demand` (deducting it from working headroom for every later candidate in the same and lower priority tiers). Speculative backfill is excluded: strict head-of-line reservation prevents heavy jobs from starving behind streams of smaller jobs.

- **Head stickiness:** A queue head stays head against arrivals from the same owner or owners with equal or higher booked dominant share, and is never bypassed by smaller jobs behind it. The head is recomputed only when a job arrives in a higher priority tier or from an owner with a strictly smaller booked dominant share (such as an idle teammate), so one owner's waiting head never blocks another owner's fair turn.

**Pressure relief interaction.**

- A **foreground queue head** blocked by a RAM or store-connection shortfall triggers existing cache pressure relief for the shortfall `demand_head - H`: cobox pauses idle warm deployments least-recently-used first, one at a time, and waits for the measured effect. Every pressure-relief pause checks the deployment's ownership stamp at the effect ([ADR 0008](0008-ownership-is-stamped-on-each-resource.md)) and never pauses protected deployments or registered `just dev` deployments ([ADR 0002](0002-cobox-treats-deployments-as-a-cache.md)). Holding the head's reservation ensures freed room serves the waiting head rather than smaller lower-ranked jobs.
- A **CPU shortfall never triggers pressure relief.** Pausing idle warm deployments frees negligible CPU, and `load1` drains naturally.
- Running jobs are never throttled, frozen, or preempted ([ADR 0002](0002-cobox-treats-deployments-as-a-cache.md)).

**Shared-claim queue fairness.** Shared claims compete in the box daemon's unified queue by owner like any other job. The legacy `shared_selection` priority bypass is retired while already-claimed jobs keep their identity and lifecycle guarantees under [ADR 0017](0017-a-shared-claim-keeps-one-identity-through-timeouts.md).

### 4. Transition and deprecation of `[slots]`

No per-class capacity count remains in `[slots]`. Two non-capacity functions previously overloaded onto `[slots]`—disabling a class as a correctness lock (`slots.<class> = 0`, used by retargets and recovery/shared-claim runbooks) and registering custom class names—move into a non-capacity `[classes.<name>]` table:

```toml
[classes.build]
priority = "foreground"
enabled = true
```

Job `class` remains as a semantic label for default priority, demand estimation bucketing, unit naming, and CLI/API compatibility.

**Two-release transition:**

- **Deprecation release:** Default configuration and `cobox doctor` stop emitting `[slots]`. Existing user `[slots]` sections still parse with deprecation warnings at daemon startup, `cobox doctor`, and `cobox status` naming `[classes.<name>]`: zero counts map to `classes.<name>.enabled = false`, custom class names are registered, and positive counts are ignored. `cobox status` and the HTTP API add `reservations` and `headroom` fields while keeping `slots` deprecated for compatible transition (`just openapi`). Runbooks and validation harnesses that previously used positive slot counts to force queuing (such as shared-claims validation) transition to explicit `--demand` or `[classes.<name>]` `enabled = false`.
- **Removal release:** Any `[slots]` entry becomes a fail-fast configuration error with a `next:` hint pointing to `[classes.<name>]`.

If a real physical or external shared resource ever requires a fixed concurrency cap (such as a shared GPU or external provider quota), it belongs in a dedicated shared-resource limit table next to that resource—never as a per-class slot count. Applied ledger migrations remain immutable; `slot_released_at` keeps its column name and is documented as startup phase end.

### 5. Replay amendments and rollout sequencing ([ADR 0016](0016-changes-are-scored-by-replaying-recorded-decisions.md))

Replacing `[slots]` with demand-based admission amends [ADR 0016](0016-changes-are-scored-by-replaying-recorded-decisions.md) in two places and separates admission-policy replay from demand-estimator calibration:

1. **Unified queue epochs:** A **queue epoch** is scoped to one priority tier and one contiguous contention episode: it begins when a queued job in that tier is held and closes as soon as an admission pass leaves zero held jobs in that tier (even if already-admitted jobs continue running). Decisions after a flip are marked `downstream` only until that tier's epoch closes, preventing unrelated contention episodes on the unified queue from collapsing into a single silent block. Legacy per-class records retain per-class epochs.
2. **Two-sided policy-family replacement scoring:** When a pre-code claim replaces one admission policy family with another (static `[slots]` → demand-against-headroom), the claim may register both an expected release class (`slots.*` → admit) and an expected protection class (admit → `demand.*`) together with an **explicit pre-registered exposure cap** (strictly fewer newly held jobs than released slot-held jobs).
   - **Contradicts** fires if any existing [ADR 0012](0012-development-is-steered-by-measured-goals.md) / [ADR 0026](0026-the-score-counts-what-cobox-caused.md) guardrail fails, if any flip falls outside the registered classes without reviewer explanation, if exposure exceeds the pre-registered cap, or if the release side fails to achieve a net recovery meeting the pre-registered loss-bound floor.
   - **Supports** requires net release recovery meeting the claim's floor, exposure within the pre-registered cap, zero unexplained out-of-class flips, and zero guardrail failures.
   - No new guardrail is added; OOM guardrail witnesses follow the same confirmed cgroup `oom_kill` / unrecorded-intent `SIGKILL` rule above.
3. **Admission-policy replay vs. estimator validation:** Replay evaluates **admission-policy** changes against frozen `demand` vectors recorded in `decision_input`. Changes to the **demand estimator** (quantiles, decay half-lives, cold-start priors, OOM multipliers) cannot be evaluated by replaying frozen demand vectors; they are validated retrospectively by backtesting predicted demand against realized `job_usage` peaks and confirmed live under ADR 0012's main measure and guardrails.

**Rollout order.** Following ADR 0016's rule that harness changes land before decision code and windows never straddle a recording change:

1. Land recording and replay-harness preparation with zero admission behaviour changes: append-only ledger migration freezing resolved `demand`, `source`, and `priority` on enqueue; additive `demand`/`source` on shared claims and `claim_observed` on daemon lease renewal (`just openapi`); extended `decision_input` carrying queued demand/age, active job age/phase/demand/attributable memory, inline box PSI, and `[classes]`; unified `admission` decision kind and two-sided replacement scoring in `replay.py`; and per-revision source scoping in `scripts/replay.py`. Confirm with zero-flip self-replay.
2. Register the ADR 0012 / ADR 0016 improvement claim (loss-bound recovery floor, explicit exposure cap, and existing guardrails) before writing decision code.
3. Land demand-based admission, `[classes.<name>]`, `[slots]` deprecation, and isolated-daemon live burst validation; score on a fresh prospective replay window collected after step 1; then update the box daemon and observe live guardrails.
4. Once boxes and runbooks have migrated off `[slots]`, make `[slots]` a fail-fast configuration error.

## Consequences

- Removes artificial per-class walls across `build`, `ingest`, `eval`, and `other`, recovering idle-host queue wait while bounding single-tick arrival bursts.
- Preserves pure-function, deterministic replay for admission decisions while separating demand-estimator tuning into retrospective `job_usage` backtesting and live confirmation.
- Keeps ADR 0017's shared-claim idempotency intact by carrying mutable cgroup observations on daemon lease renewal rather than repeating claim `PUT`s with changing parameters.
- Explicitly deferred from this decision: elastic mid-run `grant` shrink/grow protocols ([ADR 0002](0002-cobox-treats-deployments-as-a-cache.md)), speculative backfill past a waiting queue head, host PSI as a hard admission ceiling (recorded inline first for calibration), and `cobox.yaml` static demand profiles.
- Shared-claim, daemon-lease, and status HTTP schemas evolve additively (`just openapi`); applied ledger migrations and `slot_released_at` remain immutable.

## Considered and not chosen

- **Removing `[slots]` with reactive ceilings only:** Fails under startup ramp lag; a single admission tick launches an entire arrival burst before `load1` or `MemAvailable` reacts.
- **Static booked-peak reservation (`max(load1, sum(booked))`):** Double-counts running jobs already reflected in host telemetry and over-holds.
- **Short timer decay on attributable RAM reservations:** Releases memory reservations well before late-peaking builds and ingests reach peak memory.
- **Global aging tier above owner fair-share:** Under sustained contention, degrades into global oldest-first and lets one owner's early burst crowd out idle teammates, violating ADR 0002's "first across owners".
- **Sending live `observed` memory on `PUT /api/jobs/claims/{identity}`:** Violates ADR 0017's immutable parameter check on repeat claim submissions.
- **Mandatory manual per-job `--demand` sizing:** Reintroduces manual over-provisioning slack and CLI friction.
- **Speculative backfill:** Requires reliable job duration bounds to avoid delaying heavy queue heads; strict head-of-line reservation with owner-fair displacement is simpler and safer.
- **AIMD / latency-gradient concurrency controllers for box RAM and CPU:** Designed for short, homogeneous, high-frequency RPCs rather than discrete, heterogeneous minutes-to-hours builds and non-compressible RAM cliffs.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Use as much of the box as possible:** Removes artificial per-class slot walls so all classes share real measured host capacity, keeping fixed limits only for genuine shared resources.
- **Keep the shared box usable and never block a teammate:** Synchronous in-flight demand booking prevents startup herds, DRF fair-share strictly outranks aging so idle teammates are never crowded out, oversized explicit requests fail fast instead of stalling the queue, and reactive ceilings stay as a hard backstop against non-cobox spikes.
- **Let many agents and isolated daemons work at once without harm:** Isolated daemons forward immutable job demand on shared claims and live cgroup memory on daemon lease renewal, and demand-triggered relief pauses verify ownership stamps and never touch protected deployments.
- **Stay application-generic:** Demand is learned from systemd cgroup usage under cobox-owned identifiers with zero hardcoded application knowledge.
- **Fail fast:** Oversized explicit `--demand` fails on submission, every `demand.*` hold names the limiting resource, shortfall, active reservations, demand provenance, and next command (`cobox status` or `--demand`), and the removal release rejects `[slots]` with a `next:` hint.

Where it pulls against the goals:

- **Prefer the simplest design that is right:** Replaces a small static count check with a demand estimator, asymmetric RAM/CPU unmaterialized accounting, unified DRF + head-of-line ordering, two new CLI flags (`--demand`, `--background`), a `[classes.<name>]` config table, extended decision recording, and two-sided replay scoring.
- **Use as much of the box as possible (theoretical peak utilization):** Holding `max(0, demand_ram - M_i)` strands overestimated RAM until startup phase end (or fallback cap for out-of-cgroup work), and strict head-of-line reservation without backfill leaves sub-head-sized headroom idle while the head waits.
- **Keep the shared box usable (CPU ramp under-reservation):** Decaying CPU reservations exponentially from `admitted_at` with `load1`'s time constant can under-reserve jobs whose initial phase (such as image pulls or setup) lasts longer than `load1`'s window before CPU-heavy compilation starts.
- **Fail-fast predictability:** Learned estimates can drift as workload footprints change.

Why these trades are accepted:

- Every added mechanism maps directly to an empirically observed failure mode (startup thundering herds, double-counting false holds, wide cross-corpus variance, and heavy-job starvation), while non-essential complexity (backfill, host PSI ceilings, elastic grants, app YAML demand profiles) is deferred and every decision remains a pure, replay-testable function.
- Conservative RAM stranding and strict head-of-line blocking trade a small margin of peak utilization for OOM safety on late peaks and bounded heavy-job wait—acceptable because memory rarely binds on shared boxes and CPU headroom clears as `load1` decays.
- Potential CPU under-reservation during long pre-compilation startup phases is acceptable because CPU is compressible and the reactive `load1_max` ceiling stays active as a hard backstop.
- Freezing resolved demand and provenance on each job row, clamping non-explicit estimates to usable capacity, exposing them in holds and status, providing `--demand` overrides, and applying immediate cgroup-OOM bumps keep learned estimates visible, safe, and controllable.
