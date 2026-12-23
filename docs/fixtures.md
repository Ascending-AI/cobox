# cobox fixtures

## Identity and deployment

A fixture is immutable data and evidence for an app-defined recipe. Its source
revision and ingestion identity record provenance; neither proves compatibility.
The [app contract](app-contract.md) defines the adapter answers cobox uses.
`cobox ingestion-identity REV --repo PATH` resolves identity in an inspection
checkout. Answers are cached by SHA, except `unknown:*`. Unknown identity is
provenance only and does not block evidence-based reuse. Inspections use short,
disposable paths under the state directory, or the system temporary directory
when the state path leaves insufficient room for app-local Unix sockets.

## Ownership and borrowing

Removal claims a fixture in a removing state before dropping templates or artifacts.
Borrow and build claims refuse it. cobox releases the ledger writer before those
effects; rerun `cobox fixture rm FIXTURE_ID` to finish a removal claim. Interrupted
build or capture template cleanup retries during reconciliation after its job ends
or disappears. Successful cleanup fails the fixture with the job reason; a refused
drop keeps the claim and records the cleanup reason. Discard uses
the same pattern for retained build teardown. Failed borrow release logs and
records `fixture.borrow_release_failed`; the borrow expires on its own.
A borrow release supplies the same `borrower` daemon id that acquired it.

Every fixture records its owner daemon. Explicit fixture ids missing locally
are fetched through `fixture_owner_url`, including the owner's verification
receipts. Artifacts and template names remain the owner's and are read in place.
Recipe selection uses only local, owned fixtures.

Each attach holds a borrow through the owner's API until success or failure.
The owner refuses template drops, retirement and removal while a borrow is live.
A missing or non-ready owner fixture fails before attachment effects; an
unreachable owner reports retry. Borrower verification writes only local receipts.
`fixture ls` shows the owner. Borrower `fixture rm` and `fixture discard` remove
only the local record and receipts, keeping the owner's resources.

Only the fixture owner can drop its templates. Each template database comment
must match that daemon and fixture id; a name prefix or ledger row is insufficient.
See [ownership](concepts.md#ownership) and
[ADR 0008](adr/0008-ownership-is-stamped-on-each-resource.md).

## Reuse decisions and blocked results

cobox selects the newest ready fixture whose recipe and app-reported inputs
match the target, among fixtures of the target's app on the stores its
[app entry](reference.md#apps-and-stores) binds: a PostgreSQL template clones only
within its own server. A fixture records its app and stores when it is claimed; a
capture records the captured deployment's. A fixture that records no app matches any
app on its stores, and one that records no store, written by the
single-app form, is on its kind's current default store. An explicit fixture on other stores blocks with
`store_mismatch`, and attaching or retargeting never moves a deployment to other
stores. Ingestion identity remains provenance. If an older fixture
matches while a newer one differs, cobox selects the matching corpus and says
so in drift. Compatibility checks then run on that selection; older compatible
alternatives must have matching inputs too. cobox never ingests automatically.

Unknown target inputs block every placement rung with `inputs_unavailable`.
A fixture without recorded inputs is backfilled lazily through the target
adapter's stored-mode answer. Only the owning daemon records that answer, in
the ledger; artifacts remain immutable. Unknown backfill excludes the candidate
with `evidence_missing`; unknown evidence does not report an inputs difference.
Selection stops backfilling at the newest match and reports newer candidates
whose inputs were unknown. Differing inputs block with `inputs_changed` and
the explicit build command. If the summaries match, the refusal says so and
shows both digests. Otherwise it shows both descriptions when available.
A matching pending build is reported.

An explicit fixture pin bypasses the inputs gate, including for borrowed
fixtures, and drift reports match, difference or the reason comparison is
unavailable. Manual recipes select captures without comparing inputs.

Before a fork, lease or job, cobox validates the target's `cobox.yaml` and calls
`fixture check` in an inspection checkout at the target SHA. That check reads
only artifacts. cobox adds blockers for non-ready fixtures, missing templates,
missing manifests and missing snapshots. Missing recorded collection `spec`
is `evidence_missing`; a failed adapter check is `fixture_check_unavailable`
with a reproduction command. Neither authorizes rebuilding or deleting data.
Missing artifacts or templates block attachment only; verified deployments
remain eligible for share, resume and retarget.

Placement tries share, resume, retarget, then attach, holding the same fixture
throughout. Share and resume require matching revision, fixture and build mode,
a usable receipt, and `configuration_default` true. Paused candidates use their
recorded configuration; cobox polls readiness only after restoring workloads.
Retarget keeps cobox's ownership, idle, protection, pin and clean-checkout gates
before the adapter's check. Each skipped candidate has a
`deployment.retarget_decision` event.

`fixture ensure` and deploy `--dry-run` never schedule ingestion. Blocked reuse
returns HTTP 409 with structured `detail`; the CLI exits 3 and prints the
structured result with `--json`. Ordinary failures exit 1. Each blocker has
`code`, `reason` and `evidence`. A build suggestion is an explicit command,
never permission for cobox to run it.

## Drift in evaluation runs

Drift reports commit counts over the identity answer's `paths`, source ancestry,
build age and a human `summary`. The summary puts ingestion history before
the inputs comparison. The comparison uses shortened digests except when inputs
differ and their descriptions match, in which case it shows both full digests.
Captured corpora state that inputs are not compared. Missing history leaves
fields unknown without blocking reuse. Payload-index additions are included in the summary.
When a fixture's volumes use the non-CoW `copy` backend, the drift summary explicitly warns
that the backend is not CoW and recommends `cobox init --cow-image`.
Share, resume and retarget summaries say `Reusing deployment`; a new attachment
says `Attaching fixture F to new deployment X`, followed by build age and history.

cobox preserves `cobox-fixture.json` and `cobox-deploy.json` alongside the app's
attached state. Evaluation clients can retain the same fixture and drift facts
without recomputing compatibility from commit identity.

## Build and capture flow

`cobox fixture build` is explicit admitted ingestion work. cobox resolves
identity, the opaque recipe and its inputs in an inspection checkout, claims a
build, and writes `identity.json` and `recipe.json`. The worker calls `fixture setup` in
inspection, deploys the build instance, passes the provider gate, then calls
`fixture prepare` and `fixture verify --smoke` in its own fork. Build, resume
and capture workers write timestamped stage headers and live redacted adapter
stderr to the job log, readable through `cobox job logs JOB_ID` while the job
runs and retained within `recording.log_max_bytes` afterwards. The claim records
inputs and their summary. Before `fixture setup`, the worker asks for the target
inputs again; a changed answer fails the build with `inputs_changed`, both answers
and the build command that claims the new inputs, before any paid work. Pending work and ready build reuse require matching
recipe, ingestion identity and inputs. Comparable identities share across revisions;
unknown or unprefixed identities also require the same build revision. Ready build reuse
additionally runs cobox's artifact, volume and store checks plus the target adapter's
`fixture check`: a blocked candidate (for example `migration_not_forward` or missing
artifacts) is never reused and proceeds to build a new fixture, while a failed adapter
check (`fixture_check_unavailable`) refuses the build with its reproduction command and
`--fresh`. Sharing an in-flight build requires a matching migrations tree; a differing
migrations tree refuses until that build finishes or is cancelled. Pass `--fresh`
(HTTP `fresh: true`) to skip ready-fixture reuse and force a new build. Unknown
inputs refuse the build before a claim or job.

Before freezing or publishing, cobox calls `fixture inputs --artifacts` in
inspection at the build revision. Stored inputs must equal the claim answer;
unknown or differing inputs fail through the retained-build path. An unknown
inspection answer records its reproduction command in the failure reason without
marking the retained deployment's adapter unknown.

cobox freezes Deployments in the recorded namespace, saves their replica counts,
and creates a PostgreSQL template for every declared database role. When the app
declares `describe.volumes`, cobox verifies that the frozen stack exited cleanly
(refusing capture if any host unit or container was killed by `SIGKILL` or exited
non-zero) and snapshots every declared volume into `<cow_root>/fixtures/<fixture_id>/<volume>/data`
after atomically writing its ownership sidecar (`cobox-owner.json`). Apps with `describe.volumes`
may omit `databases` entirely. Live manual captures (`[fixture_sources.NAME]`) refuse
volume-backed apps because volumes require cold stopped-stack capture.
`fixture evidence` reads those
templates; cobox merges its evidence into the immutable receipt and adds
`database_sizes`, `volume_sizes`, `volumes` and `size_bytes`. It captures optional Qdrant state, writes the
receipt, then calls `stop` before publishing the ready fixture. cobox retains
the verified Qdrant URL before freezing so capture does not poll the scaled-down
app. Unknown or negative setup, prepare, verify or evidence answers never publish a fixture.

Manual recipes use `[fixture_sources.NAME]`. Capture copies each recorded source
database online, captures Qdrant and asks the source adapter for evidence, then
compares captured and live point counts. Changed counts fail capture before
publication. It never prepares, ingests or stops the source, including protected sources.
Verification is deferred to first attachment. Clone and capture refuse existing
target database names; cleanup uses only names recorded for that claim. Template
operations check the database ownership comment; claim cleanup excludes
templates owned by another fixture. Stale build claims without a job become retryable failures.

## Attach-time verification and receipts

cobox clones templates by role before starting the app, copies artifacts except
Qdrant snapshots, and calls `fixture attach-state`. Its state path must remain
inside the deployment's artifact copy. The app owns state rewriting.

After `ready`, cobox restores optional Qdrant data, checks aliases, config and
point counts, then calls `fixture check-attached`. `failed` records a failed
receipt and degrades the deployment. `unchecked` records a
`fixture.verify.unchecked` event and continues. Unknown during attachment
degrades the deployment without a receipt. Manual verification preserves
lifecycle state on unknown answers. App readiness cannot clear a failed or pending attachment.

Native build fixtures can use their recorded migration tree. Other targets use
a successful receipt keyed by fixture, target migration tree and target identity,
or run `fixture verify`. Captures verify on first attach even at their native
migration tree. Unknown identity forces fresh verification and cannot read or
write receipts; it cannot qualify as native. Unknown verification writes no
receipt. Verification uses the timeout frozen in `contract-recipe.json` when
present. Missing budgets use the target revision's `fixture recipe` answer,
then cobox's bounded [defaults](../src/cobox/fixtures/manager.py). The opaque
`recipe.json` stays frozen, including for fixtures without a contract envelope.
`cobox fixture verify INSTANCE`
requires a ready or degraded deployment, repeats the full checks, and can recover
a degraded attachment whose fixture is unchanged. A concurrent pause or teardown
is preserved. Qdrant outages preserve prior verification; definite mismatches
record failure.

## Store-agnostic CoW volume fixtures

Apps with directory-backed or embedded persistent engines can declare `describe.volumes`
instead of (or alongside) shared PostgreSQL and Qdrant stores. Each volume lives under
`[storage].cow_root` (default `<state_dir>/volumes`) inside a dedicated wrapper directory:

- `<cow_root>/fixtures/<fixture_id>/<volume_name>/{cobox-owner.json, data/}`
- `<cow_root>/deployments/<deployment_uid>/<volume_name>/{cobox-owner.json, data/}`

Before creating or populating `data/`, cobox records a `volume_intent` in the ledger,
hard-refuses OverlayFS (`statfs(2)` `OVERLAYFS_SUPER_MAGIC`), rejects symlinks on wrapper
directories and `data/`, and atomically writes and `fsync`s the ownership sidecar (`cobox-owner.json`). Only `data/`
is exposed to the app via `COBOX_VOLUME_<UPPER_NAME>`. Each deployment and fixture records
its resolved `cow_root` and driver in the ledger so later `config.toml` changes never strand
or mis-delete existing volumes.

cobox auto-detects the filesystem of `cow_root` (overridable via `[storage].driver`):

- `btrfs`: captures read-only snapshots (`btrfs subvolume snapshot -r`, kernel-enforced
  `EROFS`), clones via `btrfs subvolume snapshot`, and requires `user_subvol_rm_allowed` so
  deletion runs unprivileged (`btrfs property set -ts <data> ro false` then `btrfs subvolume delete`).
- `xfs-reflink`: verified with a `cp --reflink=always` probe; captures and clones via
  `cp -a --reflink=always` with POSIX read-only permissions (`a-w`) on fixtures.
- `zfs`: supported only when explicitly configured with `driver = "zfs"` and `zfs_dataset`;
  uses `zfs snapshot`, `zfs clone`, and deferred destruction (`zfs destroy -d`) without `sudo`.
- `copy`: `cp -a` fallback on non-CoW filesystems (such as `ext4`) with POSIX read-only
  permissions on fixtures. Under `fallback = "warn"` (the default), copies exceeding
  `copy_cap_bytes` (default 1 GiB) fail fast with `cobox init --cow-image` guidance; under
  `fallback = "refuse"`, non-CoW storage refuses immediately. `copy` volumes record
  `backend = "copy"` and surface warnings in `cobox doctor`, fixture metadata, and drift summaries.

## Qdrant snapshots

The adapter's `describe.qdrant` declares alias prefix, collection families and
specs. No declaration means no Qdrant state. cobox attaches only when
`ready.qdrant_url` equals the `url` of the deployment's recorded Qdrant store
(`[infra].qdrant_url` in the single-app form), the app-visible endpoint; the store's
`http_url` and optional `host` select cobox's transport.

Capture records each alias suffix, family, declared `spec` without replication
settings, live config fingerprint, point count, version and snapshot checksums
in `qdrant.json`. cobox controls replication. Compatibility compares the recorded
source spec to the target spec; it never reads git at the fixture's source SHA.
Only additive payload indexes are accepted. Missing source spec blocks with
`evidence_missing`. Snapshots and source evidence remain immutable.

Attach creates target collections from the target spec, restores only shard
snapshots, adds
indexes and switches aliases. Alias targets and exact collection counts must
match the captured facts. Collection snapshots are retained capture evidence;
attach reads shard snapshots through the [checksum cache](reference.md#general).
PostgreSQL clones use file copies from the role templates. App payload semantics and visibility checks belong
to `fixture evidence` and `fixture check-attached`.

Unknown readiness, attachment checks and verification preserve pending evidence
and prevent GC; they never create a failed receipt. Fresh readiness alone does
not clear unknown fixture checks. A successful fixture answer clears only its
own unknown source; missing verification requires full fixture verification.

## Provider route checks

`provider-check` belongs to the adapter. cobox caches healthy results, holds and
retries transient or unknown answers, rejects permanent failures, and passes
`unavailable`. Legacy deployments return `unavailable` without calling an
adapter. Scheduler provider holds apply to every configured job class targeting
a `ready` deployment. Other deployment states, its own supervisor and jobs
targeting a missing deployment bypass the gate. A retained-build resume can
therefore rescale its stack before probing providers. Build preparation waits for
this gate. Each result is recorded as a deployment event; `cobox check INSTANCE`
invokes the same check.

A verified build publishes its frozen fixture and evidence before teardown. A
teardown failure keeps the fixture ready and records `fixture.cleanup_warning`
with the destroy retry. Only the builder's leases are released on that failure;
other owners' leases still hold the deployment.

## Retained builds

A failed build that reached readiness retains its claimed deployment for repair,
with `retained_fixture_id` and `expires_at`. Failures before readiness clean up
only a deployment proven to belong to that build. Retention releases only the
builder's leases after a known failure. Unknown adapter evidence keeps those
leases until the source recovers; another owner's lease prevents teardown. Protected and legacy
rows are never stopped during failure handling.

`cobox fixture resume FIXTURE_ID` continues the retained deployment and artifacts
under ingestion admission. It skips setup and deploy, passes resume overrides
to `fixture prepare --resume`, and records attempts in `prepare-provenance.json`.
It refuses expired or foreign claims, active previous work, and missing artifacts
or checkout. A retained resume uses the [start readiness clocks](reference.md#start-readiness); failure stops the build job through its retain-or-destroy path.
Replica recovery accepts both a Deployment-name map and typed workload entries.
A retained build without claimed inputs resolves the target-mode answer at its
source revision before resume admission. Unknown inputs refuse resume with
`inputs_unavailable` and a reproduction command; known inputs become part of the
resume claim. Before it rescales the retained build, a resume asks for the target
inputs again; a changed answer refuses with `inputs_changed`, keeps the build
retained and names `cobox fixture discard` and the build command. `fixture ensure`
never resumes a build.

## Heal a retained build

1. Read `cobox fixture show FIXTURE_ID --json`, `cobox ls --json` and
   `cobox jobs --json`. Require the deployment's retained fixture and expiry to
   match the failed build. Keep its artifacts and app checkpoint.
2. Inspect and repair only that deployment using the app's own tooling.
3. Run `cobox fixture resume FIXTURE_ID`, adding `--prepare-arg=VALUE` for
   app-owned overrides. Require the final job reason and ready fixture receipt.
4. Run `cobox fixture discard FIXTURE_ID` to abandon a retained deployment.
   `fixture rm` removes its recorded templates and artifacts only after no live
   deployment references it.
