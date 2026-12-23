# 0007 Applications describe themselves to cobox

Status: accepted; supersedes the revision-support, compatibility-check and
minimum-version parts of
[ADR 0004](0004-cobox-is-an-external-machine-installed-tool.md); ownership table
amended by [ADR 0011](0011-fixtures-are-selected-by-recipe-and-inputs.md);
rule 2 amended by
[ADR 0013](0013-starts-fail-on-lack-of-progress-not-elapsed-time.md); refined by
[ADR 0024](0024-cobox-reads-an-app-at-a-revision.md).

## Context

cobox hard-codes knowledge of the first application (Kubernetes-hosted): instance names and ports, readiness
endpoints, Restate services, database and search-collection names, evidence
queries, migration rules, recipes and the ingestion identity. The application in turn
calls cobox from its dev scripts and eval server. Each repository depends on
the other, and either can change many times a day. An application change can
break cobox without anyone touching cobox, and cobox must carry knowledge of
every layout it might deploy.

Only one developer's workflow depends on cobox. cobox or its integration
being broken is acceptable when the next run reports it clearly and an agent
fixes it then. Teammates must never be blocked by cobox. The development box
is disposable, but some corpora on it are irreplaceable.

## Decision

**cobox is generic. The application describes itself.** cobox never imports
or hard-codes application knowledge. The application ships two things:

- `cobox.yaml`, a small data file at the repository root: a schema number,
  the application name, the adapter command, and where a new fork receives
  the box's secrets file. It has no templates or expressions. cobox reads it
  from the revision or checkout it is about to use.
- One adapter executable, owned by the application, with fixed subcommands.
  Each prints one JSON object carrying the schema number. cobox runs
  per-deployment subcommands in the deployment's own checkout, because
  resource names may depend on the checkout path. Facts about a revision come
  from a throwaway checkout at that revision.

The subcommands, inputs and outputs are in the [app contract](../app-contract.md).

**Ownership.**

| cobox owns | The application owns |
|---|---|
| Forks, jobs and admission, leases, protection and pins, the ledger | Resource names, start and stop, what ready means |
| The reuse ladder: share, resume, retarget, then attach or build | Whether a fixture fits a revision, and whether a deployment may roll forward in place |
| PostgreSQL template capture, cloning and template removal; Qdrant snapshot, restore and placement | Tearing a deployment down, including its own databases and collections |
| | Recipes, ingestion, verification and the evidence that data agrees across stores |
| Garbage collection of resources cobox recorded, never by name pattern | Ingestion identity and provider checks |

**Three strict rules.** Everything else may change and be fixed forward.

1. Protection lives only in cobox. Neither `cobox.yaml` nor adapter output
   can lower it.
2. Unknown means don't touch. cobox never deletes, drops, stops,
   garbage-collects, unprotects, publishes or reuses anything on the strength
   of a failed, missing or unreadable answer. cobox may stop a job unit it
   launched, after checking its ownership stamp, when that job reaches the
   start ceiling while answers are unknown. It deletes, drops, publishes and
   reuses nothing on that basis, and records the failure with the time
   answers became unknown
   ([ADR 0013](0013-starts-fail-on-lack-of-progress-not-elapsed-time.md)).
3. One schema number. cobox stops before any side effect on a schema it does
   not support and names the revision, the schema and the next step.

There is no additive-only rule, handshake or compatibility window. A stored
field never takes on a new meaning under its old name.

**No legacy adapter.** cobox refuses a revision without `cobox.yaml` and tells
the caller to rebase onto main. Deployments whose checkout predates it stay
visible and untouched: cobox does not poll, pause, resume, retarget,
garbage-collect or stop them, and they remain until removed by hand.
Existing fixtures stay usable through facts recorded in their artifacts. Fixture checks read only those artifacts,
never the fixture's source commit, which may no longer exist.

**No cross-repository CI.** A mismatch between cobox and an adapter fails at
run time with the subcommand, revision and next step. The adapter has a
self-test that agents run by hand.

**Retarget stays.** Retarget rolls a deployment forward in place, keeping its
namespace and the application's durable state. The application judges the
data-safety gates and performs the rollout. cobox keeps its own gates: the
deployment is idle, unprotected, unpinned and runs from a clean cobox-owned
fork, and the resource names stay the same across the roll-forward. A deploy that names an
idle deployment of the same fixture retargets it in place rather than
replacing it. cobox records why it skipped each candidate.

## Consequences

Either repository can change quickly without coordinating releases. A broken
adapter blocks only that application's cobox operations; listing, leases and
unrelated jobs keep working, and nothing is deleted on an unknown answer.

A schema change needs both sides to move together, so a revision behind it
needs a rebase and a cobox behind it needs an update. Deployments that predate
`cobox.yaml` occupy capacity until someone removes them. A fixture whose
recorded facts are missing is blocked rather than judged from guesses.
