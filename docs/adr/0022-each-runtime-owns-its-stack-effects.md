# 0022 Each runtime owns its stack effects

Status: accepted; refines [ADR 0021](0021-apps-may-run-as-host-processes.md).

## Context

ADR 0021 let an app's stacks be Kubernetes namespaces or host processes. Its stack
interface answered only the anchor questions. Every other difference was a branch
in a caller on one of two properties: whether a stack has a namespace, and whether
its supervisor is the stack. The Kubernetes pause, resume and freeze effects stayed
inline in the pause, resume and fixture code. Adding a third runtime would have
meant editing every one of those branches.

Production systems that run work through more than one runtime share a shape.
Nomad's task drivers and Kubernetes' container runtime interface each have a small
required core. Optional behaviour is declared as a capability, and the orchestrator
branches on the capability, never on which runtime it is. Identity lives on the
resource, and the manager persists an opaque handle the runtime gave it. A driver
reattaches or reports a task lost; it never decides to restart. Neither interface
treats pause as a freeze: stopping frees memory, freezing holds it.

## Decision

**A runtime is one object that owns every effect that differs between runtimes.**
It creates, checks and deletes the stack's anchor, reads its stamp, stamps an
adopted anchor and takes one over, answers whether the stack exists, lists what
destroy removes, and pauses, resumes, freezes and thaws the stack. Callers call these and never branch on the runtime's name or
structure. A new runtime is a new object.

**One capability decides the lifecycle path: whether a stack resumes in place.**
A Kubernetes stack does: resume restores the state its pause recorded, and a frozen
fixture build thaws. A host stack does not: resume goes through recovery
([ADR 0020](0020-recovery-observes-then-reruns-start-or-refuses.md)), and a frozen
build is discarded and rebuilt.

**The runtime's pause state is opaque to the rest of cobox.** cobox records it
before the runtime acts on the stack, so an interrupted pause resumes from the
recorded state, as Nomad keeps a driver's handle.

**Pause frees capacity.** Pressure relief pauses to free memory and database
connections, so no runtime implements pause or freeze by freezing processes in
place.

**Ownership checks stay at the effect.** The runtime calls the stamp-checked effect
functions of [ADR 0008](0008-ownership-is-stamped-on-each-resource.md); moving code
behind the interface removes none of them.

**Recovery and capacity stay in cobox.** The runtime contributes only whether a
stack exists and whether its anchor is cobox's. Admission's rollout check for
stacks held by `cobox admit` stays outside the interface until a second runtime
needs one.

**The Kubernetes runtime is kept.** No Kubernetes app runs on the box, so its tests
against a stand-in `kubectl` are what check it.

## Consequences

- Adding a runtime touches one module and the docs, not the lifecycle code. Admission's
  rollout check and the CLI's resume message still name the Kubernetes runtime.
- The Kubernetes effects live in one place. Reviving or removing that runtime is a
  change to that place.
- The Kubernetes runtime gets no live use until a Kubernetes app joins, so a fault
  in it shows first in its stand-in tests or on that app's first deploy.

## Considered and not chosen

- **Properties plus branches in callers** (ADR 0021's first shape). Each runtime
  added would edit every lifecycle module.
- **Freezing a host stack with the cgroup freezer** so a frozen build could resume
  in place. A frozen stack holds its memory, its database connections are ended
  under it before templating, and an app's stores outside the unit are not frozen
  with it.
- **A suspend verb that checkpoints processes.** Checkpointing breaks live
  connections to shared databases.
- **A general capability map.** Two runtimes need one capability.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Prefer the simplest design that is right.** One object per runtime replaces
  branches spread over the lifecycle code.
- **Stay application-generic.** A new kind of app adds a runtime without changing
  cobox's lifecycle.
- **Protect irreplaceable data and check ownership at each effect.** The
  stamp-checked effects are unchanged; only their callers moved.

Where it pulls against the goals:

- **Fail fast.** The Kubernetes runtime is refactored without a live user, so a
  fault in it is found later than it would be on a running app. Its stand-in tests
  bound that risk, and keeping it costs less than rebuilding it for the next
  Kubernetes app.
