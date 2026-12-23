# cobox concepts

## Why a host daemon instead of per-repo scripts

Per-repo dev-stack scripts operate at the repository boundary, while the scarce resources and failure modes live at the host boundary. Even an idealized per-repo stack manager cannot solve four host-level problems:

1. **Host-wide admission and cross-repo priority.** CPU load, available RAM and configured store limits (PostgreSQL connections and Qdrant memory) form one host-wide pool. Separate per-repo queues cannot see each other's in-flight builds, test runs or unmaterialized CPU and RAM reservations, so concurrent work across repositories stampedes the host and cannot arbitrate foreground against background priority across repositories.
2. **Global pressure relief across one memory pool.** Applications do not share each other's running stacks, but their warm stacks share the host's single RAM budget and configured store limits, like an OS page cache holding pages for different programs. Treating deployments as a cache ([ADR 0002](adr/0002-cobox-treats-deployments-as-a-cache.md)) requires one manager that can pause an idle, lease-expired stack from one repository—or move Qdrant collections to cold placement—to free RAM and store connections for incoming work in another, easing memory pressure without deleting data or forcing every repository to tear down warm stacks immediately. Pressure relief never deletes data or frees disk; disk space is reclaimed only by scheduled GC under retention rules or explicit destroy.
3. **Transactional reservation of host ports.** Loopback ports are a single host-wide namespace. Per-repo port allocators checking only their own state file race across repositories and collide on defaults; reserving an instance's full port set atomically in one ledger while checking live listening sockets before start requires one host authority ([ADR 0019](adr/0019-ports-are-reserved-before-a-start.md)). Shared-store resources are likewise guarded across repositories by resource-level ownership stamps ([ADR 0008](adr/0008-ownership-is-stamped-on-each-resource.md)).
4. **Continuous host-wide visibility and scheduled garbage collection.** Per-repo cleanup runs only when someone invokes that repository's script, leaving abandoned stacks from idle repositories consuming RAM and disk indefinitely. One resident daemon ([ADR 0003](adr/0003-cobox-runs-as-a-resident-daemon.md)) reconciles across every configured repository continuously, provides one `cobox status` and `cobox ls` view of the host, and runs scheduled GC periodically (daily by default via `cobox-gc.timer`) under [retention rules](reference.md#scheduled-gc), leaving pinned, protected, registered, adopted, legacy and kept-data deployments untouched.

A secondary, non-structural benefit is amortization: capabilities that *could* be implemented per repository—immutable, versioned fixtures with drift checks; crash-safe multi-owner leases; ownership verification before every destructive effect; and orphan unit recovery—are hard concurrency problems. Implementing them once behind a small `cobox.yaml` avoids maintaining N diverging stack managers.

Per-repo scripts fit better on a single-developer machine working on one lightweight repository at a time without cross-repo contention.

## Packages

cobox runs one daemon with one SQLite ledger and one `cobox` CLI.
Core (`cobox.core`) holds configuration, ledger transactions, shared models and process
helpers. Tower (`cobox.tower`) owns jobs, admission, resource measurements, provider holds
and pressure relief decisions. Fixtures (`cobox.fixtures`) owns fixture management: registry,
builds, captures, drift, inputs, receipts, identity and Qdrant snapshots.
Hangar (`cobox.hangar`) owns deployments, fixture reuse placement and lifecycle operations,
including the generic app contract in `cobox.hangar.app`.
The CLI, HTTP API and daemon compose these packages.

Tower calls Hangar through the [`HangarHooks` protocol](../src/cobox/tower/hooks.py),
and Fixtures calls Hangar through [`FixtureHangarHooks`](../src/cobox/fixtures/hooks.py).
The daemon supplies [`DeploymentHooks` and `HangarFixtureHooks`](../src/cobox/hangar/hooks.py);
the fixtures worker entrypoint supplies `HangarFixtureHooks`. Startup
fixture and retarget recovery finishes before admission. Each scheduler tick
reconciles Hangar, releases ready deployment slots, then admits jobs under the
same scheduler lock. Pressure relief selection stays in Tower; Hangar claims
and runs the deployment operation. Cross-table ledger changes stay in single
transactions in [`ledger`](../src/cobox/core/ledger.py).

The import contracts in [`pyproject.toml`](../pyproject.toml) keep Core independent
of Tower, Hangar and Fixtures, and Tower independent of Hangar and Fixtures.
Fixtures calls only Core, `cobox.hangar.app` and [`tower.api`](../src/cobox/tower/api.py).
Hangar submits jobs through [`tower.api`](../src/cobox/tower/api.py) and calls
Fixtures through [`fixtures.api`](../src/cobox/fixtures/api.py); neither
package imports the other's internals. `just check` and CI enforce these contracts
with `lint-imports`.

Compatibility worker entry points forward to Fixtures and Hangar retarget so queued
systemd commands survive installation updates, and `code_version` keeps the
replacement-interpreter probe used by running updaters valid across updates and rollbacks.

## Deployments

A deployment is one app instance described by the [app contract](app-contract.md). cobox observes unstamped discovered stacks as `adopted`, records caller-started stacks as `registered`, and marks instances created by `cobox deploy` or explicitly claimed with `cobox adopt` as `cobox` (managed). Listings preserve recorded URLs, ports, database roles and leases.

A deployment is `starting` during provisioning, `ready` after the adapter reports readiness and any attached fixture passes verification, `degraded` after a definite failure, `paused` while recorded workloads are stopped with data kept, and `gone` after teardown or confirmed namespace disappearance. Process attachment fields remain available for clients; readiness belongs to the adapter.

Sharing requires `ready` and the adapter's `configuration_default` to be true. Paused deployments are kept under [retention rules](reference.md#scheduled-gc). A checkout without a supported `cobox.yaml` is legacy. Legacy rows remain visible, leaseable and counted against capacity; cobox never polls, pauses, resumes, retargets, garbage-collects or stops them.

## Ownership

A daemon id is locked to one ledger. The shared daemon is `box`; isolated
daemons qualify resource names with their id. Each deployment cobox creates
has a fresh incarnation, its `uid`, even when its name is reused.

Namespaces, forks, units, clone databases and fixture collections carry the
daemon id and incarnation. Fixture template comments carry the daemon id and
fixture id. Every effect that stops, scales, drops, deletes, re-points or removes
a resource reads its stamp first. Missing, foreign or unreadable stamps refuse
with a reason and the next step. Missing unit metadata authorizes no effect. Lifecycle operations check the whole deployment
anchor and recorded units before their first effect; a preflight refusal leaves
its state unchanged. A private ledger alone grants no authority.
See [ADR 0008](adr/0008-ownership-is-stamped-on-each-resource.md).

GC reclaims a daemon's own leftovers only when each resource's stamp matches
the incarnation of a `gone` row whose teardown that daemon completed, and the row
passes [reclaim retention](reference.md#scheduled-gc). Namespace disappearance
alone grants no reclaim authority; its leftovers name `cobox destroy INSTANCE`.
Kept data, protection and pins prevent reclaim. An unknown incarnation grants no
authority, including after ledger loss. GC reports resources it cannot claim with
their owner, measured cost and the person's next action. See
[ADR 0009](adr/0009-reclaim-on-evidence-report-the-rest.md).

Other services may mark their own databases. GC lists a marked database whose
named unit is installed under `service_owned` with its cost, and reports it as
unclaimed with the claimed owner otherwise. A service mark is foreign at every
effect. See [ADR 0010](adr/0010-other-services-mark-what-they-own.md) and the
[service mark contract](reference.md#service-owned-databases).

Discovery skips another daemon's stamped stacks. Unstamped stacks remain
observe-only until `cobox adopt INSTANCE` stamps their namespace, checkout and recorded
fixture clones. A non-box daemon adopts only names in its own `<id>-` realm;
only the box or the realm owner adopts other observed names.
Adoption preserves whether cobox created the fork; cobox removes only forks it
created. Automatic lifecycle selection skips deployments without an incarnation.

Isolated daemons carry a liveness lease over their shared-admission relationship.
The holder can reclaim their deployments only after lease expiry, grace and
independent evidence of process death. Silence or a missing state directory
cannot grant authority. A daemon that held a lease must restore that relationship
before acting after a restart.

Takeover records the deployment before re-stamping it, preserves its incarnation,
and ends in normal stamp-checked destroy. The re-stamped anchor fences the
predecessor if it returns. Takeover is final once recorded; interrupted swaps
resume when death is proven again. Protection, pins and kept data still hold,
and foreign fixtures stay with their owners. See the [daemon lease contract](reference.md#daemon-leases),
[ADR 0009](adr/0009-reclaim-on-evidence-report-the-rest.md) and the
[reclaim runbook](../runbooks/reclaim/runbook.md).

A fixture has one owner daemon. Other daemons fetch its record and receipts
through that owner's API and read artifacts in place. An attach holds a short
borrow until it finishes; the owner refuses removal during a live borrow.
Only the owner drops templates and artifacts. Removing a borrowed fixture
removes local evidence only. See [fixtures](fixtures.md#ownership-and-borrowing).

## Leases

A lease is a shared, non-exclusive claim on a deployment, with an owner and optional purpose. Several owners may hold leases at once; cobox admission governs contention and tenants isolate their data. Heartbeats renew a lease, and release ends it early.

`--ttl` sets the claim duration, not deployment lifetime. Healthy deployments stay warm after their last lease expires or is released, ready for the next user. Hold a live lease to keep a deployment running through pressure relief. See [claim duration and lease commands](reference.md#commands) for renewal and release options.

## Jobs and admission

A job is a durable command in the `build`, `ingest`, `eval`, `other`, or a configured class under `[classes.<name>]` (legacy `[slots]` sections are rejected on config load with a `next:` hint pointing to `[classes.<name>]`). All queued jobs compete in one unified demand-based admission queue ordered by priority tier (`foreground` before `background`), smallest owner dominant share (DRF) of active booked RAM and CPU, within-owner aging, and FIFO, with strict head-of-line reservation. Reactive ceilings measure PostgreSQL connections, load, host memory, Qdrant allocator memory and sustained Qdrant memory stalls; demand reservations deduct unmaterialized RAM, exponentially decayed CPU, and declared store connections from effective headroom synchronously within each tick. A disabled class holds only that class; a breached load or memory ceiling holds every queue, and a breached PostgreSQL or Qdrant ceiling holds only work bound to that [store](reference.md#apps-and-stores). Running jobs continue. See [classes and demand-based admission](reference.md#classes-and-demand-based-admission), [ceilings](reference.md#ceilings) and [admission holds](reference.md#admission-holds).

A validation daemon started by [isolated-serve](../runbooks/isolated-serve.py) borrows a shared cobox claim in the same class until its job ends or releases its startup slot. The same client and shared daemon URL carry its daemon lease, renewed at startup and from admission ticks even without jobs. Renewal failures log and record one event per failure streak without holding or failing jobs. The lease expires without a shutdown release. `--no-shared-admission` opts out of both admission sharing and the daemon lease where no shared daemon exists.

A shared claim is recorded locally before submission, scoped to the daemon, job and generation. The shared daemon atomically creates or returns that identity. A timeout holds the queued job and its local slot through the recovery grace. Cancellation records durable release intent with the local terminal or slot transition and retries until acknowledged, even after the job fails. Cancelling an absent identity creates a terminal job tombstone that fences late creation. A restart closes earlier claims before raising queued jobs' generations. Slot holders watch their submitting process; jobs already running after restart continue without a replacement shared slot. Cancelling a shared holder does not stop a local job already running. See [ADR 0017](adr/0017-a-shared-claim-keeps-one-identity-through-timeouts.md).

The shared version answer must declare identity support before claim submission. An unavailable version answer holds without sending. A valid version answer without support selects legacy admission and its listing cleanup; legacy submission timeouts still fail. Claim reconciliation performs network work outside the admission lock.

An accepted daemon lease records the shared URL in the isolated daemon's own
ledger. Restarting that ledger requires shared admission at that URL and an
accepted renewal before deployment effects, including detached workers. A daemon
whose deployments were taken over must start with a fresh daemon identity and
ledger. See [daemon lease records](reference.md#sqlite-schema).

A deployment job runs the adapter's `start` command under build admission. cobox polls `ready`, releases the startup slot at readiness and leaves the supervisor running with admission state `serving`. Retarget builds hold a slot through adapter apply and fixture verification. See [classes and demand-based admission](reference.md#classes-and-demand-based-admission).

The daemon starts provisioning in its own systemd user unit. `cobox deploy` polls until the deployment is ready or degraded. After a readiness worker dies, readable unfinished app work can still become ready until the start ceiling. Unknown answers produce an immediate failure and owned-job stop. Reconciliation retries a refused stop and cancels queued starts before admission. The [start readiness rules](reference.md#start-readiness) define the verdict and recovery. Never-described rows are removed without calling the adapter. Readiness can recover health degradation; a failed start requires explicit lifecycle recovery. The scheduler derives owner turns from started jobs and stores transient provider hold start times in SQLite. Provider-check results are rechecked after a daemon restart.

## Pressure relief

When a measured PostgreSQL connection or host memory ceiling is breached—or a foreground queue head is blocked by a `demand.ram` or `demand.store.<name>` shortfall—cobox may pause the idle ready or degraded managed deployment with the earliest last use after `gc_grace`, on the breached store for a store's ceiling or connection shortfall. Load/CPU shortfalls, background queue heads, unavailable measurements and disabled classes never trigger a pause. The Qdrant allocator ceiling demotes an idle deployment's collections to cold/on-disk placement, including collections of paused deployments. The Qdrant memory stall ceiling holds admission without relief. Renewed use promotes cold collections back to the recorded spec. Relief never deletes deployments or data.

cobox acts on one deployment at a time, then waits for fresh measurements before admitting work or selecting another candidate. Live leases, queued or running work, unfinished fixture builds, protection, registered or adopted instances, legacy rows, unknown adapter state, and retained fixture builds exclude a deployment. Retained builds stay running for repair. Pins prevent GC deletion but allow pressure relief. Set `pressure_relief=false` to disable automatic pauses and demotions.

See [pressure relief](reference.md#pressure-relief) for eligibility, ordering, failure handling and Qdrant placement mechanics. Validate with the [pressure relief runbook](../runbooks/pressure-relief/runbook.md) and [Qdrant memory runbook](../runbooks/qdrant-memory/runbook.md).

## Deployment lifecycle

While a deployment is `starting`, cobox records changing readiness reasons in its notes and events, and outside-capacity claims as `waiting`. The [start readiness clocks](reference.md#start-readiness) stop failed starts and record their verdict. The [adapter's stall answer](app-contract.md#retry) controls bounded retries and early degradation when startup cannot recover.

A deployment without a fixture tries share, resume, retarget, then build. Fixture requests choose the fixture first, then try share, resume, retarget, then attach. Ingestion is explicit only. cobox checks ownership, protection, pins, clean checkout, build mode and idle claims before asking the target revision's adapter whether retargeting is allowed. The job repeats that check, checks out the target, confirms resource names have not changed, and calls `retarget apply`. See [retarget](reference.md#retarget).

A failed fixture attachment stays `degraded` until full verification succeeds. App readiness alone cannot clear fixture verification. cobox checks aliases, collection config and point counts; the app's `fixture check-attached` owns data checks and visibility. Unknown answers leave the deployment degraded without writing a verification receipt. See [fixture verification](fixtures.md#attach-time-verification-and-receipts).

`cobox pause` stops the recorded supervisor, scales recorded workloads to zero and suspends CronJobs while keeping data. It refuses active, protected, legacy, registered and adopted deployments. `cobox resume` restores the snapshot and polls the app adapter. Qdrant placement uses recorded collection specs. See [pause](reference.md#pause) and [resume](reference.md#resume).

`cobox destroy` stops the supervisor, detaches cobox's fixture collections, then calls `stop` in the deployment's own checkout and removes a fork only when cobox recorded creating it. The adapter owns collection, bucket and proxy teardown. A missing checkout requires manual teardown followed by `cobox forget`. Legacy destroy refuses with the [contract-specific remedy](reference.md#discovery-and-supervisor-attachment). See [destroy commands](reference.md#commands).

## Protected deployments

A protected deployment holds irreplaceable data without an immutable, versioned cobox fixture. Protection comes from cobox's current config. Adapter output cannot lower it; force cannot bypass it. cobox never calls `stop`, `retarget apply` or `fixture prepare` on a protected deployment, never reruns `start` during recovery (even for its owner), and never cancels its serving supervisor. Capture its corpus into a fixture so evaluations can use clones.

The [agent rules](../AGENTS.md#non-negotiables) reserve mutations of uncaptured corpora to their owner. See [general configuration](reference.md#general) for protection settings and exact restrictions.

## Pins

A pin holds a cobox-managed deployment through every GC deletion rule. `cobox pin INSTANCE` sets the hold, and `cobox unpin INSTANCE` clears it. cobox records the caller, time and an event; `cobox ls` shows the pin and its last change.

Pins allow sharing and pauses, but prevent retargeting and GC deletion. Explicit destroy can still delete a pinned deployment. See [deployment pins](reference.md#deployment-pins).

## Events

An event is an append-only audit record for deployment, lease, job and reconciliation changes. It lets you inspect cobox's decisions after the command has finished. Admission events record when a hold appears, changes or clears, including the measured values and thresholds; repeated readings of the same hold do not add another event.

```sh
cobox job show JOB_ID
cobox events --limit 20
```

See [admission holds](reference.md#admission-holds) for event semantics and [HTTP interface](reference.md#http-interface) for event queries.

## Fixtures and prepared state

A fixture contains immutable PostgreSQL templates by role, volume snapshots, app artifacts, and optional Qdrant snapshots. Source revision and identity are provenance. Verification receipts are tied to target identity and migration tree, whose meanings the adapter defines. See [fixtures](fixtures.md).

Prepared state is a reusable harness state path for one suite, recipe, materialization, deployment and exact deployed revision. The eval server records prepared state after setup and reuses it only while the path still exists.

## How other things use cobox

`cobox deploy --release` selects release builds; the default is fastbuild. Use release deployments for latency measurements. A deploy shares, resumes, or retargets only a deployment of the requested build mode. `cobox ls` and `cobox status` show each deployment's build mode, also available as `build_mode` in JSON.

An application may register its own stacks and call `cobox admit` before startup. Its adapter supplies discovery, names and readiness, and must avoid recursively registering or admitting a cobox-managed start. Job callers use cobox's classes and ceilings.

With cobox enabled, an eval server submits every harness command as an `eval` job. For a deployment target it gets the deployment, takes a lease owned by `eval-run:<job_id>`, submits the job, heartbeats while polling, and releases the lease at a terminal state. `EVALS_COBOX_URL` defaults to `http://127.0.0.1:8770`; an empty value disables the integration. `EVALS_COBOX_LEASE_TTL` defaults to `2h`.

Each eval run records its deployment and fixture IDs and its fixture drift, so unlike runs cannot pass as comparable. Parallel sweeps queue instead of exhausting PostgreSQL.
