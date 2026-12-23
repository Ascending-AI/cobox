# 0021 Apps may run as host processes

Status: accepted, refined by [ADR 0022](0022-each-runtime-owns-its-stack-effects.md); extends [ADR 0007](0007-applications-describe-themselves-to-cobox.md),
[ADR 0008](0008-ownership-is-stamped-on-each-resource.md) and
[ADR 0020](0020-recovery-observes-then-reruns-start-or-refuses.md).

## Context

The first application (Kubernetes-hosted) runs in a Kubernetes namespace that cobox creates.
cobox stamps the namespace with its daemon and deployment, and treats it as the
deployment's anchor. It pauses the app by scaling the namespace's workloads to
zero and freezes a fixture build the same way.

A second application (host-process) runs its server as a plain process on the host against
shared Docker Compose stores on a box with no cluster. It had started to rebuild
cobox's model for itself: named instances, leases with owners, heartbeats and
expiry, and reclaim on evidence. cobox should run it instead.

Without a cluster, cobox failed at every layer. The daemon refused to start
without a kubeconfig. Admission held every job because it read PostgreSQL
through `kubectl exec`. Deploy refused at namespace creation, and every
ownership check refused because it could not read namespace labels.

## Decision

**An app states its runtime in `cobox.yaml`.** `runtime: host` says the app's
stacks are the `start` job's processes and live exactly as long as that job unit.
The runtime is a property of the app, not of an instance, so cobox reads it with the
manifest, before any side effect, and records it on each deployment.

**Each runtime is one implementation of a small stack interface.** It answers the
questions that differ: how to create, check and delete the stack's anchor beyond its
fork, and whether stopping the supervisor stops the stack. Kubernetes keeps its
namespace; every caller asks the deployment's stack instead of assuming one.

**A host stack's anchors are the stamps on its own resources.** cobox stamps the
fork when it creates it and stamps every job unit; those carry the same daemon and
deployment identity a namespace's labels carry, and any daemon can read them. There
is no namespace to create, stamp or delete, so ADR 0008's rule holds without a
cobox-made stand-in. A host stack whose fork carries no cobox stamp is refused like
an unstamped namespace. `describe` still names the stack, and cobox records the name.

**Stopping a host stack's supervisor stops the stack.** Pause, pressure relief and
fixture freeze stop the start unit. Resuming reruns `start` against retained data,
which is what recovery does: a paused host stack resumes through ADR 0020's recovery,
with the app's `recover check`, cobox's ownership, port and holder checks, and build
admission. There is no second path that starts a stack again.

**A box can run without Kubernetes.** `kubernetes = false` in the box config skips the
kubeconfig pin and refuses apps whose runtime is Kubernetes. `[infra]
postgres_container` reaches PostgreSQL through `docker exec` instead of `kubectl exec`.

**The adapter carries the stores cobox does not know.** cobox clones PostgreSQL
templates and copies artifacts as before. An app that also keeps object storage
or its own vector collections lists them in `describe.app_stores`. cobox then calls
`fixture capture` while the build is frozen, and `fixture restore` before an attached
deployment starts. cobox treats those stores as opaque, as it treats their stop and
drop.

## Consequences

- A host-process application runs under cobox with its leases, admission, pause, resume, recovery, fixtures
  and destroy, and can drop its own lease, registry and expiry code.
- The ledger records each deployment's runtime. The column defaults to Kubernetes, so the
  migration keeps older readers, including other repositories' vendored cobox, working. An
  older reader would misread a host row as a missing namespace, but only cobox at this
  version or later creates host rows, so none meets one short of a ledger downgrade, which
  cobox never supports.
- One daemon still serves one app's repository for discovery and PR state, and
  `[infra]` still names one PostgreSQL and one Qdrant. A box that runs both the first
  application and a host-process application needs per-app infrastructure first.
- Host stacks lose their processes when paused, so a resume pays the app's start time.
- A host app's ports are free while it is paused, so another process can take them.
  Apps choose ports outside the ephemeral range, and cobox's port reservations still
  hold them against other deployments.
- A frozen host fixture build cannot resume in place; it is discarded and rebuilt.

## Considered and not chosen

- **Encoding the runtime in the namespace (`host/<name>`) with a cobox-written
  anchor file.** It needed no ledger column, but scattered runtime checks over string
  prefixes, the file duplicated the fork stamp, and other daemons could not see it.
- **A separate resume path that reruns `start`.** It duplicated recovery's job, needed
  ledger exceptions of its own, and skipped `recover check`.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Stay application-generic.** cobox no longer assumes Kubernetes. Each application's store
  layout stays in its adapter.
- **Let many agents work at once without harm.** Host-process instances get cobox's
  leases, ownership stamps and admission instead of a second copy of them.
- **Rebuild nothing that could be reused.** Application datasets become fixtures that
  attach in seconds instead of being seeded for each instance.
- **Prefer the simplest design that is right.** One stack interface and one restart
  path, recovery, serve both runtimes.

Where it pulls against the goals:

- **Rebuild nothing that could be reused.** Resuming a host stack reruns its
  start. An app can make that cheap by reusing its build outputs.
- **Protect irreplaceable data.** cobox cannot check what `fixture capture`
  copied, as it checks templates and Qdrant snapshots. The receipt records the
  adapter's counts, and `fixture check-attached` stays the app's evidence.
