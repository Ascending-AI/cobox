# 0010 Other services mark what they own

Status: accepted; extends
[ADR 0008](0008-ownership-is-stamped-on-each-resource.md) with service marks and
[ADR 0009](0009-reclaim-on-evidence-report-the-rest.md) with service-owned reports.
Neither earlier decision changes.

## Context

A shared PostgreSQL holds databases belonging to long-lived services as well as
cobox deployments. Absence from cobox's ledger cannot distinguish a service's
store from a leak. Listing both with a drop command invites a person to remove
data whose owner is still present.

Production precedents put ownership on the resource and make it checkable:
[Kubernetes owner references and garbage collection](https://kubernetes.io/docs/concepts/architecture/garbage-collection/),
[Nix GC roots](https://nix.dev/manual/nix/stable/package-management/garbage-collector-roots.html),
[Argo CD tracking ids](https://argo-cd.readthedocs.io/en/stable/user-guide/resource_tracking/)
that bind tracking to the resource itself, and
[AWS `owned`/`shared` cluster tags](https://cloud-provider-aws.sigs.k8s.io/getting_started/).
cobox uses that evidence to explain ownership; it grants no deletion authority.

## Decision

**Any service may mark its own database.** Its PostgreSQL comment holds a JSON
object with a top-level `service` key, beside the place cobox uses for `cobox`:

```json
{"service": {"name": "<service short name>", "unit": "<systemd user unit>", "resource": "<database name>"}}
```

`name` is free text for people. `unit` names a checkable owner in cobox's systemd
user manager. `resource` binds the mark to this database: copies and restores
under another name inherit nothing. All fields must be non-empty strings, and
the unit must be a plausible systemd unit name. Extra service fields are ignored.
A comment holds a cobox stamp or a service mark; a `cobox` key follows cobox's
stamp rules. cobox keeps no curated list of services, units or databases.

**Installed is the owner check.** cobox reads the unit's `LoadState` and
`ActiveState` through its bounded user-unit inspection and checks each distinct
unit once per GC run. Only `loaded` establishes ownership. Activity is
informational: it flaps during restarts, whereas disabling and removing the unit
is the service's retirement act.

**Service-owned is a report class beside reclaimable and unclaimed.** A valid,
resource-matching mark with an installed unit moves an otherwise unrecorded,
unstamped database from `unclaimed` to `service_owned`. The entry shows its
owner, unit, state and cost, with a next step to retire the unit and no drop
command. Every other case stays in `unclaimed`, with its claimed owner when
readable, its reason and the existing owner-confirmation and drop step. Failed
unit reads also enter GC's errors. Only systemd user units are a supported owner
kind; services with other owner kinds stay unclaimed with their claimed owner.

**A service mark is foreign at every effect.** Valid and malformed marks refuse
cobox ownership checks and database stamping, including adoption and takeover.
Stamping checks the comment in the same statement, immediately before writing; a service that writes its first mark in between can be overwritten, which is accepted because cobox stamps only databases it created or adopts. Startup fixture
backfill skips commented databases. A mark changes reporting only and never
enables an effect. cobox already refuses effects on unstamped databases;
protection remains cobox's responsibility under ADR 0007. No dedicated
PostgreSQL role is part of this decision.

Rejected alternatives:

- A box-config name list makes cobox carry application knowledge and drifts
  from services creating and retiring their own stores.
- Registering leases with cobox's API couples service lifetime to cobox's
  availability and ledger instead of the resource and its checkable owner.
- PostgreSQL role ownership requires role and privilege changes without proving
  that a service still exists.
- Treating every non-cobox comment as ownership gives arbitrary notes and stale
  copied comments an indefinite claim.

## Consequences

Services describe their own stores without registering with cobox. Ownership is
inspectable in the database comment and survives ledger loss. A unit left
installed can keep an unused database in `service_owned`; its cost remains
visible and removal of the unit returns it to `unclaimed`. Unit inspection adds
a systemd dependency to reporting, with failures visible rather than hidden.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Keep the shared box usable.** A person working through `unclaimed` sees
  leaks without a live service's store beside them with a drop command.
- **Protect irreplaceable data; protection lives only in cobox.** The mark
  grants no protection or authority. cobox's existing refusal at every effect
  remains; the report stops telling people to drop a service's store.
- **Stay application-generic.** cobox learns no service names; each service
  writes its own mark.
- **Many agents and daemons at once, without harm.** Ownership lives on the
  resource, survives ledger loss and is inspectable with `psql`'s `\l+`. A mark
  is foreign at every effect, so no daemon stamps over it.
- **Fail fast with the next command.** Every outcome names its reason and next
  step.
- **Simplest design that is right.** A JSON key, a call cobox already makes and
  a list in the existing report need no new command, flag, config key or ledger
  table.

Where it pulls against the goals:

- **Use as much of the box as possible.** An installed unit keeps an unused
  store out of `unclaimed`. Its cost remains visible in `service_owned`, removal
  of the unit flags it again, and cobox never reclaimed this class automatically.
- **Simplest design.** Checking the owner adds a systemd dependency. Without a
  check a mark would claim ownership forever, including on copies; the resource
  binding and installed-unit check bound that claim.
- **Stay application-generic, strictly read.** Only systemd user units are
  supported. Other services fall back safely to `unclaimed` with their claimed
  owner; another owner kind can be added when a real service needs it.
