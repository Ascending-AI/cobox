# 0015 Fork tools stamp cobox's ownership when they create a fork

Status: accepted; extends
[ADR 0008](0008-ownership-is-stamped-on-each-resource.md)'s fork marker and
applies [ADR 0009](0009-reclaim-on-evidence-report-the-rest.md) to
interrupted fork creation. Neither earlier decision changes.

## Context

cobox does not create forks itself. It runs the box's fork tool, which picks
the fork's path and reports it. Under ADR 0008, cobox then writes its
ownership marker into the fork. A crash between the tool creating the fork and
cobox writing the marker leaves a fork with no stamp, and cobox's ledger does
not record its path.

ADR 0009 lets cobox remove a resource only on evidence. A fork whose name
matches an interrupted deploy is not evidence: the name is the only thing
linking them, and a person or another daemon could have created a fork with
that name after cobox's call failed. So cobox cannot prove it made an unstamped
fork, and must never remove one. Recovery that drops the interrupted deploy's
row also drops the only record that a fork might exist, so the fork leaks
without ever appearing in a report.

This is a general problem: an external creator makes a resource, a controller
records ownership afterwards, and a crash between the two orphans the
resource. Production systems that collect garbage automatically put the
ownership proof into the create call itself, so a resource never exists
without it:

- AWS takes tags in the create request
  ([`TagSpecifications`](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_RunInstances.html)),
  GCP takes labels in the insert body, and Azure takes tags in the
  create-or-update body.
- Karpenter's AWS provider tags instances when it launches them, and collects
  only instances that carry its tags.
- [Kubernetes](https://kubernetes.io/docs/concepts/overview/working-with-objects/owners-dependents/)
  sets owner references in the create request, and its garbage collector
  deletes a dependent only when every owner is verifiably gone.
- [`git worktree add --lock --reason`](https://git-scm.com/docs/git-worktree)
  locks a worktree as it is created, which avoids the race of locking it
  afterwards.

When the outcome of a create cannot be known,
[Crossplane](https://docs.crossplane.io/latest/managed-resources/managed-resources/)
writes a pending annotation before calling the external API. If it later
finds the annotation pending with no recorded result, it stops and waits for a
person rather than guess. Terraform writes state only after a create, so a
crash in between leaves an orphan that someone must import or delete by hand.
Idempotency tokens, such as AWS `ClientToken`, prevent duplicates on retry.
They prove ownership only when the resource keeps the token and can be looked
up by it, at which point the token is a stamp written at creation.

## Decision

**A fork tool takes cobox's stamp in the call that creates the fork.** Before
cobox calls the tool, it mints the incarnation the fork will belong to and
composes the
fork's ownership stamp: its daemon id, the incarnation, the instance, and the
fact that cobox created the checkout. It passes the stamp to the tool in the
create call. A fork tool cobox uses must:

- accept the stamp as an opaque value and never interpret it;
- store it in the fork as part of creating it, before it reports the fork's
  path, so a fork the tool reports always carries it;
- store it so it can be read back from the fork alone, whole or not at all,
  and goes when the fork goes;
- given the application and fork name, say where that fork is without
  creating or changing anything, so cobox can read the stamp of a fork whose
  path it never received.

The stored stamp is ADR 0008's fork marker; only the writer and where it is
stored change. cobox
reads it back before recording the checkout and refuses a fork whose stamp
does not match the one it passed. A fork cobox adopts, or a stamp cobox
replaces under ADR 0009's takeover, follows ADR 0008's rules as before. The
reference docs name each supported tool's option and where it stores the
stamp.

**cobox records a fork intent before calling the tool.** A fork intent is a
ledger record of its own, not part of a deployment row, so it outlives a row
that recovery deletes and exists for calls, such as fixture builds, that have
no row yet. It names the fork tool, the application, the instance, the
incarnation the stamp names, and the process making the call. cobox clears it
once the stamped fork is recorded. The fork intent tells recovery where to
look and what to report. It is never evidence of ownership.

**A fork intent stays until its call can no longer complete.** A call can
still complete while the fork tool's own process runs, even after the daemon
that started it has died: a killed daemon's fork tool can outlive it and
finish the fork later. The call is over only once the tool's process is gone,
or once the tool's own lock or timeout bounds it. Until then, recovery leaves
the fork intent alone and acts on no fork it names.

**Recovery removes only a fork whose stamp matches.** Once the call is over,
recovery asks the tool where the fork is. A fork whose stamp names this
daemon, the fork intent's incarnation and its instance is that incarnation's
own creation, and passes ADR 0008's ordinary check. cobox records it against
that incarnation and removes it the way it removes any fork of a failed
deploy, through the same checked effect. When the tool reports no fork, cobox
clears the fork intent.

**Everything else is reported, never removed.** A fork intent whose fork
has no stamp, a foreign or mismatched stamp, or an unreadable one, or whose
tool cannot be asked, stays in every garbage collection report. Each entry
gives its reason and the next command: inspect the fork, then remove it with
the tool if a person confirms it is waste. A name never counts as evidence,
as ADR 0009 already requires.

**Tools that cannot stamp get reports only.** With such a tool, cobox still
records the fork intent and writes its own marker after the call returns.
A fork left by a crash before that marker is written is reported and never
removed automatically.

Rejected alternatives:

- **Recording the fork's path before the call.** cobox does not choose the
  path, and an intent plus a fork of the same name is evidence from the name
  alone.
- **A fork intent with no stamp at creation.** This is safe and leaves no
  leak invisible, but every crash in the window costs a person a step. It
  remains the fallback for tools that cannot stamp.
- **An idempotency token alone.** A retry stops creating duplicates, but the
  token proves ownership only if the tool stores it on the fork, which is this
  decision.

## Consequences

Interrupted deploys and fixture builds no longer leak forks silently. A
stamped fork from a crash is removed by recovery with the usual checks.
Anything cobox cannot prove is its own is listed with what to run next.

The fork-tool contract grows by a stamp argument on create and a lookup by
application and name. Supporting a new fork tool means adding both, or
accepting that its interrupted forks are reported only. cobox keeps reading
markers both where the tool stores them and where cobox writes its own on
adopted forks.

A tool can still be killed after it creates the fork but before the stamp is
stored, for example by a signal it cannot trap. That fork is reported through
the fork intent, never removed. How rarely this happens depends on how
early in creation the tool stores the stamp.

The incarnation exists before the fork does, so the ledger can name an
incarnation whose fork never appeared. Its fork intent stays, and is
reported, until the call is over and the tool confirms there is no fork.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Keep the shared box usable.** Crashes during fork creation stop leaving
  forks that hold disk and an instance name and appear in no report.
- **Many agents and isolated daemons at once, without harm.** A fork carries
  its creator's stamp from the moment it exists, so recovery removes only what
  this daemon's incarnation created, and a same-named fork made by anyone else
  is never touched.
- **Fail fast with the next command.** Every unresolved fork intent is
  reported with its reason and the command a person would run.
- **Simplest design that is right.** The stamp travels in a call cobox already
  makes. There is no new command and no separate reconciliation pass.

Where it pulls against the goals:

- **Stay application-generic; a small contract.** The fork-tool contract
  grows. The fork tool is box tooling, not the application. The stamp is
  opaque to it, and the alternative is a gap no ledger ordering can close.
- **Use as much of the box as possible.** A fork interrupted before its stamp
  was stored, or one made by a tool that cannot stamp, keeps its disk until a
  person acts on the report. Safety wins: removing it would rest on its name.
- **Simplest design.** cobox reads markers from two writers. Adopted forks
  were never created through the tool, so only cobox can stamp them.
