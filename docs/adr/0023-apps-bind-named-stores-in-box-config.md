# 0023 Apps bind named stores in the box config

Status: accepted; extends [ADR 0007](0007-applications-describe-themselves-to-cobox.md)
and [ADR 0021](0021-apps-may-run-as-host-processes.md); refined by
[ADR 0024](0024-cobox-reads-an-app-at-a-revision.md).

## Context

The box config named one app repository, one secrets file and one set of shared
stores: a PostgreSQL server and a Qdrant. Discovery, PR state, recovery and the
default source read that one repository, and every database and Qdrant effect went
to those stores. A daemon could deploy a second app's source, but could not point
it at its own stores, discover its stacks or read its PR state. Since ADR 0021 an
app may run as host processes against its own Docker Compose stores, so two apps on
one box need not share a server.

Single-host managers that serve many apps agree on where this belongs. Heroku's
`app.json`, Dokku's and Piku's repository files and CapRover's
`captain-definition` say what an app is and how it runs. The address of a store
that already exists lives on the host, never in the repository; repositories
declare stores only where the tool creates them (Kamal, Compose) or provisions them
(Render). A store that apps can share is its own named object, and each app holds
a binding to it: Heroku add-ons and attachments, Dokku's `postgres:link`, Fly's
`postgres attach`, Cloud Foundry service bindings. Bindings guard the store's
lifecycle: Dokku will not destroy a linked service and Heroku will not deprovision
an attached add-on. On a shared server each app gets its own database, which is
what cobox already does per deployment.

## Decision

**The box config names each store once, and binds each app to its stores.** A
store has a kind, PostgreSQL or Qdrant, and the settings cobox needs to reach it.
An app's entry, keyed by the `app` name in its `cobox.yaml`, holds its repository,
its secrets file, its fixture sources and the stores it uses. Two apps may bind one
store. `cobox.yaml` does not change: it still says what the app is, and the
adapter still names its databases and collections.

**cobox identifies an app by its `cobox.yaml`, read before any side effect.** An app
with no entry in the box config is refused, and the refusal names the entry to add.
With one app configured, that app is the default for commands given no source.
With several, such a command is refused and lists the apps. Instance names stay
unique across the box.

**Each app's repository answers for that app.** Discovery runs each app's adapter
in its own repository. An adapter that cannot answer makes only its own app's rows
unknown, as ADR 0007 already requires. PR state and recovery read the deployment's
app repository.

**The ledger records the stores each deployment and fixture used.** Every database
and Qdrant effect goes to the row's recorded store, never to the app's current
binding. A fixture is reused only by deployments on the same stores, because a
PostgreSQL template clones only within its own server. A row whose store has left
the config is unknown: cobox lists it with the missing store and does nothing else
to it.

**cobox checks that the app uses the stores it is bound to.** The adapter's `ready`
answer may report the PostgreSQL server's system identifier and the Qdrant URL its
app uses. cobox compares each with the bound store and fails the deployment, naming
both, when they differ.

**Admission ceilings sit on the resource they measure.** Load and memory stay
box-wide. Database-connection and Qdrant ceilings are measured per store and hold
only work whose app is bound to that store. Pressure relief on a store picks only
deployments on that store.

**A config with no app entries reads as one app.** Its top-level repository, secrets
file, fixture sources and `[infra]` stores are that app's, and its stores are each
kind's `default`. A row that records no store used its kind's `default` store. Store
names share one namespace in the config, so a named store marks itself as its kind's
default rather than both kinds' stores taking the name. The mark says only which store
unrecorded rows used: new rows record the store's own name, so moving the mark never
re-points a recorded row.

## Consequences

- One daemon serves several apps on one box, each against its own stores or a
  shared one.
- A loaded or unreachable store holds only the apps bound to it.
- cobox still does not create or remove stores; the box owner does, as with Docker
  Compose stores today.
- Renaming a store in the config makes its rows unknown until the old name returns.
  A box moving from the single-app form keeps its rows by marking the stores
  `[infra]` described as their kinds' defaults.
- The adapter keeps its own configuration for reaching its stores. cobox checks
  that configuration instead of supplying it.

## Considered and not chosen

- **Store addresses in `cobox.yaml`, as Cloud Foundry manifests and Render
  blueprints do.** It ties the repository to one box's names, and those systems
  provision the stores they name; cobox does not.
- **Store settings inline in each app's entry.** Simpler while no store is shared,
  but fixture reuse, per-store ceilings and the lifecycle guard all need a stable
  store identity, and two apps on one server would repeat its settings.
- **cobox passing the bound addresses to the app, as Heroku, Dokku and Cloud Foundry
  do with environment variables.** Those platforms create the store and hand out its
  address. cobox's stores already exist and the app is already configured for them,
  so cobox checks the app's answer instead of changing the contract to supply one.
- **Inferring the app from the working directory.** A source flag already names it,
  and a refusal that lists the apps is clearer than a guess.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Stay application-generic.** The box config holds only facts about the machine;
  what an app is stays in its `cobox.yaml` and adapter.
- **Let many agents work at once without harm.** One app's stores, ceilings and
  broken adapter cannot hold or harm another app.
- **Never block a teammate.** Pressure on one store holds and relieves only the apps
  that use it.
- **Use as much of the box as possible.** Each ceiling measures the resource that
  is actually under pressure.
- **Fail fast.** An unbound app, a missing store and an app on the wrong server are
  each refused with the reason and the config entry to fix.

Where it pulls against the goals:

- **Prefer the simplest design that is right.** Named stores add one indirection
  over per-app store settings. Fixture identity, per-store ceilings and the
  lifecycle guard need the store's name anyway.
- **Protect irreplaceable data.** cobox trusts the config's binding for where a
  protected database lives. The store check on `ready` and the ledger's recorded
  store keep every later effect on the server the data was found on.
