# 0001 Reusable evaluation fixtures use PostgreSQL template clones

Status: accepted; reuse is by content rather than commit, so ingestion identity
is provenance and never a reuse key; build reuse and selection by recipe inputs
amended by [ADR 0011](0011-fixtures-are-selected-by-recipe-and-inputs.md).

## Context

Preparing an evaluation corpus exercises the ingestion services and can take
much longer than deploying the product revision under test. Repeating that work
for every deployment wastes time when the code that controls ingestion has not
changed.

Local deployments of the first application (Kubernetes-hosted) use one product database and one lash database.
Tilt creates either database only when it is absent, then applies the checkout's
migrations. PostgreSQL can clone an existing database at file level with
`CREATE DATABASE ... TEMPLATE ...`, which makes the prepared database pair a
natural reusable fixture.

A Git commit alone is too broad a cache key. Most commits do not affect
ingestion. A schema hash alone is too narrow because service, model, and lockfile
changes can alter the materialized corpus without changing the schema.

## Decision

cobox manages pairs of PostgreSQL template databases as reusable evaluation
fixtures. A fixture is named by its recipe and the ingestion identity it was
built from.
Each build attempt is a separate fixture with its own templates, artifacts and
prepare state, so rebuilding never inherits a failed attempt:

```text
<corpus>-<ingestion-identity>-<attempt>
```

The ingestion identity is the recursive Buck target hash of
`//ingestion:ingestion` over input paths and contents, with product
migrations recorded separately.

Building a fixture deploys the requested revision, runs the recipe's
`prepare-local` and `verify-local` commands, stops the deployment's workloads,
and clones its product and lash databases into templates. The fixture keeps the
harness state and verification evidence with the templates. cobox removes the
temporary build deployment after the templates are ready.

Attaching a fixture clones both templates into the target deployment's expected
database names before Tilt starts. Tilt then applies migrations from the
fixture's product migration tree to the target revision. cobox verifies the
result when the target migration tree differs and stores a receipt keyed by the
fixture, target migration tree, and target ingestion identity. A successful
receipt permits later equivalent deployments to skip that verification.

cobox records the fixture ID and state path on the deployment. The evaluation
server supplies the state path and `--fixture-id` when it resolves that
deployment. Harness manifests and the results store retain the fixture ID as
provenance, but it is not a comparability key. The canonical fixture content
hash remains the content identity used for comparisons.

## Consequences

Ingestion provenance follows the declared target's dependency and input closure.
Additions to the ingestion pipeline must be reachable from that target.

Template databases consume local disk until retired. They must have no active
connections while PostgreSQL clones them. cobox owns lifecycle checks and
refuses to remove a fixture referenced by a deployment.

This decision covers fixtures on one development machine. It deliberately does
not solve cross-machine sharing or package fixtures as `pg_dump` archives.
Those require distribution, compatibility, retention, and integrity policies
that are separate from the fast local clone path.

## Implementation notes

cobox stores a fixture as two PostgreSQL template databases and immutable harness artifacts. The
fixture ID combines the recipe name, a shortened ingestion identity and, for builds, an attempt
suffix. Template names start
with `cobox_fx_`; long recipe names use a deterministic hash so every identifier fits
PostgreSQL's 63-byte limit.

The build is an `ingest` job. Its worker uses the normal provisioning path for a temporary fork,
runs the recipe's prepare, verify, and optional smoke commands, scales the namespace to zero,
records row and index evidence, creates both templates, and tears the deployment down. A fixture
cannot become `ready` until teardown succeeds.

Attach happens before `just dev`. cobox refuses existing target database names, clones product then
Lash, and copies the fixture artifacts into deployment-owned state. Tilt attaches to those databases
and applies later migrations. cobox records the target migration tree and ingestion identity on the
deployment. When the migration tree differs, cobox verifies the clone and stores the result under
the fixture ID and that target shape. A later deployment at the same shape reuses an `ok` receipt.

Removal checks for live deployment references, validates the `cobox_fx_` prefix, clears the
PostgreSQL template flag, drops the recorded template databases, removes the artifact directory,
and retains a `retired` registry row for audit history.

## Addendum: provenance and reuse

Callers ask cobox for a recipe and revision. The recipe decides how cobox makes the corpus:
automatic recipes build, while `manual_corpus` recipes capture from the instance and state file
configured in this machine's `[fixture_sources.<name>]` table. A manual recipe without that
configuration fails. The caller cannot select build or capture.

`cobox deploy --recipe` and `cobox fixture ensure` select the newest ready fixture for the
recipe. The ingestion identity records provenance and scopes sharing of a build in progress; it
never gates reuse.
The app's `fixture check` and cobox's artifact checks decide whether the fixture fits the
requested revision. `cobox fixture build` always builds a new fixture unless a build with the same
identity is in progress. Captures reuse the newest ready captured fixture for the recipe across
revisions. cobox records `build` or `capture` on each fixture and marks fixtures created before
this addendum as `build`. The first attach of a capture verifies the target; equivalent later
attaches reuse its receipt. `cobox deploy --recipe` ensures the fixture and then attaches it,
while `--fixture` still selects an exact ID.
