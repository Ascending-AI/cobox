# 0008 Ownership is stamped on each resource

Status: accepted.

## Context

Several cobox daemons run on one box: the shared daemon and isolated daemons
started to test cobox changes. Each keeps a private ledger, yet all of them
act on one shared set of resources: Kubernetes namespaces, PostgreSQL
databases, Qdrant collections, forks and systemd units. Those resources are
addressed by names derived from short instance names, and every daemon can
change any of them.

Ownership lived only in each daemon's ledger and was keyed by a name that is
reused once a deployment is gone. A daemon could therefore adopt another
daemon's stack through discovery, collide with a same-named deployment, act
on a stale row after a name was reused, or drop fixture templates that
another daemon built and depends on. Isolated daemons were held back by a
copied list of protected deployments, which missed anything created later.

## Decision

**Every daemon has an identity, and every deployment an incarnation.** A
daemon's id is fixed when it first starts and is fixed for the life of its ledger.
The shared daemon's (the box's) id is fixed; every other daemon gets a fresh short id.
Each deployment cobox creates gets a fresh id, even when its instance name
was used before.

**Names carry the daemon's realm.** A daemon other than the box puts its id
in every instance name, fork, unit and fixture id it creates. Because the
application derives its namespace, databases, collections and aliases from
the instance name, those carry the id too, so they can never collide with the box's or another daemon's. Its fixture
templates never use the box's template prefix. Box names are unchanged.

**Ownership is stamped on the resource.** cobox records its daemon id and
either the deployment's incarnation or, on fixture templates, the fixture's
id on what it creates: labels on the namespace, which cobox creates before
the application starts; a comment on each database; metadata on each Qdrant
collection; a marker in the fork's private git directory; and a property on
each systemd unit. Anyone can read
who owns a resource from the resource itself, without that daemon's ledger.

**One check at the effect.** Every operation that stops, scales, drops,
deletes, re-points or removes something passes through a small set of effect
functions, including each call to the application's stop and in-place
roll-forward, and each reads the resource's stamp first. It acts only when the
stamp names this daemon and, for a deployment, the incarnation in the row it
is acting for. A missing, unreadable or foreign stamp refuses with the reason
and the next command. The rule is the same for every daemon; there is no
sandbox mode and no copied protection list. Workflow-level filters remain a
first pass, not the authority.

**Found stacks are observed until adopted.** Stacks cobox did not create,
such as a developer's own `just dev`, carry no stamp. Discovery records them
as found stacks, and cobox lists them and never changes them. Only
`cobox adopt` stamps one and makes it cobox's; it replaces forcing
`cobox destroy` on a found stack. Stacks stamped by another daemon are left
to that daemon.

**Fixtures have one owning daemon.** The daemon that built or captured a
fixture owns it. Other daemons borrow it through the owning daemon's API:
they read its record and artifacts in place and keep their own verification
receipts in their own ledger. Only the owning daemon drops a fixture's
templates and snapshots. Clones are full copies, so dropping a fixture breaks
no running deployment; the owning daemon refuses only while a borrower's
attach is in progress, which the borrowing daemon marks with a short,
expiring borrow on the fixture. A borrower whose fixture has gone fails
fast.

**Existing resources.** The box's existing ready fixtures are stamped as the
box's, because only the box built them. Other existing deployments stay
unstamped and therefore untouched until someone adopts them.

## Consequences

Isolated daemons test the same code paths as the box, and cobox in any of
them refuses to change the box's deployments or fixtures, however many run at
once. The refusal is cobox's own check: every daemon still holds the same
database and cluster privileges. Ownership survives the
loss of a ledger and can be inspected with the tools that manage each
resource.

Each effect costs one extra read of the resource's stamp. cobox keeps a
stamping and reading routine per resource type. A stamp can be edited by
hand, which is an explicit, auditable override.

Unstamped resources stay put rather than being cleaned up: a deployment
created before stamping needs `cobox adopt` before cobox will stop or destroy
it, and templates of fixtures that were not ready when stamping began stay
until removed by hand.

The application must derive every resource name from the instance name or
the fork path, and must accept a namespace that already exists when it
starts.
