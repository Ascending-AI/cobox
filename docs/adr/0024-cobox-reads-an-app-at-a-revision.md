# 0024 cobox reads an app at a revision, never its working tree

Status: accepted, by the human's decision; refines
[ADR 0007](0007-applications-describe-themselves-to-cobox.md) and
[ADR 0023](0023-apps-bind-named-stores-in-box-config.md);
[amended](#amendment-an-explicit-revision-means-origins-ref) for a request that names a
revision and no checkout of its own.

## Context

An app's entry names its repository, a Git checkout on the box. cobox resolved a
request's revision in that repository's refs and read `cobox.yaml` and ran the
adapter's pre-fork commands at that commit, but discovery, and a request that named
no revision, ran the adapter from the checkout's working tree as it stood.

Nothing keeps that working tree current. The fork tool fetches the remote into the
repository's shared object store before each fork, so the remote-tracking refs are
fresh, but it never moves the checkout's own branch or files. A canonical checkout
drifts behind for weeks. cobox then ran an old adapter without saying so, or found
no `cobox.yaml` and refused, and the fix was to fast-forward the checkout by hand.

Deployment tools that read an application from Git agree on the shape. Argo CD's
application names a repository and a target revision, where `HEAD` is the tip of the
default branch, and its repository server keeps its own local copy of the repository
to render from. Flux's source controller fetches a ref and hands consumers an artifact
for that revision. Heroku, Dokku and Piku each build the pushed commit in a checkout
they own. None of them reads a working tree that people or other tools also edit. Git's own answer to running another commit beside a working tree is
a detached worktree, and its worktree list is shared by every worktree of the
repository.

## Decision

**cobox reads an app's repository only through Git.** A request that names a
revision resolves it as the [amendment](#amendment-an-explicit-revision-means-origins-ref)
says. A call with no revision,
such as discovery, reads the repository's current revision: the branch `origin/HEAD`
names, or `origin/main` when it names none. cobox names that ref in one place.

**A ref that does not resolve is refused before any adapter call**, naming the ref,
the fetch to run and the config key that names the repository.

**cobox runs the adapter at the current revision in a detached worktree it owns.**
It lives under cobox's state directory, keyed by repository and commit, and is reused
while that commit stays current, so the adapter still sees a real checkout and can
run Git. Each use holds a shared lock on it, so uses at one commit run side by side. cobox removes its own worktrees of
older commits once no use holds them. Inspections at a requested revision keep their
disposable worktrees.

**cobox never prunes a repository's worktree list and never touches a worktree it
did not make**, because forks share the list.

**Where a tool other than cobox reads the working tree, cobox's check reads it too.**
The fork tool takes the app's toolchain from the repository's own environment file,
so `cobox install`'s check of that toolchain keeps reading the checkout as is. One
read still uses the working tree and does not choose which adapter answers: the
branch name recorded with a deploy. Retained failure detail records the commit whose
adapter ran and runs `diagnose` at that commit, in cobox's current worktree while it
is current and otherwise in a disposable inspection worktree.

## Consequences

- A stale or detached canonical checkout no longer changes which adapter cobox runs.
  cobox does not fetch: the current revision is as fresh as the last fetch of the
  remote's default branch, which the fork tool makes before each fork of that branch.
- A repository that has never been fetched, or whose remote is not `origin`, is
  refused with the fetch to run instead of being read as it stands.
- A caller who wants local, unpushed changes names its own checkout with `--source`,
  as before.
- cobox keeps one worktree per app repository for discovery, using disk until the
  current revision moves.

## Considered and not chosen

- **Fast-forwarding the repository's checkout.** It changes files people and other
  tools use, and fails on a dirty or diverged checkout.
- **Reading only `git show <rev>:cobox.yaml`.** Enough where no adapter runs, but
  discovery runs the adapter, which needs a checkout at the same commit.
- **A fresh disposable worktree per discovery.** Discovery runs on every
  reconciliation; a checkout per call costs a full tree write each time.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Fail fast.** A missing ref is refused with its fetch; an old adapter no longer
  answers silently.
- **Never block a teammate.** No one has to fast-forward a shared checkout before
  cobox can see their app, and cobox never moves a checkout someone else uses.
- **Let many agents work at once without harm.** cobox touches only worktrees it
  made, so forks sharing the repository are never pruned or disturbed.
- **Stay application-generic.** Which revision to read is cobox's; the adapter is
  unchanged.

Where it pulls against the goals:

- **Prefer the simplest design that is right.** A cached worktree with locks and
  eviction is more than reading the working tree. The working tree is not right, and
  discovery runs too often for a checkout per call.

## Amendment: an explicit revision means origin's ref

Status: accepted. The human decided that cobox fetches the one ref a request names.
This reverses "cobox does not fetch" for that case only; discovery and a request with
no revision still never fetch.

### Context

A request that named a revision and no `--source` or `--checkout` was resolved with
Git's own order in the app repository. Git reads a local branch before a
remote-tracking ref, so `--rev X` read the repository's own branch `X`. Nothing keeps
those branches current, and every fork shares them, so a deploy could silently read a
stale branch, or another agent's unpushed commits on a branch of the same name.

Comparable systems resolve a name against the remote. Argo CD resolves
`targetRevision` with `ls-remote` and advises full refs such as
`refs/heads/release-1.0`; Flux's `.spec.ref` takes full refs in `.name`. Heroku, Dokku
and Piku deploy only commits that were pushed to them.

### Decision

**With no checkout of the caller's own, a revision names origin's ref, never the
repository's own branches.** cobox resolves it once, when the request arrives, in the
module that names the remote:

| Revision | Reads | Fetch |
|---|---|---|
| `X` | origin's `refs/heads/X` or `refs/tags/X`, whichever exists. Both, at different commits: refused, naming both, with `--rev refs/heads/X` or `--rev refs/tags/X` as next. | That one ref |
| `refs/heads/X`, `refs/tags/X` | origin's ref exactly | That one ref |
| `origin/X`, `refs/remotes/origin/X` | the remote-tracking ref as last fetched; never fetched: refused, with `--rev X` as next | None |
| 40-hex SHA | that commit, once a branch or tag of origin reaches it; refused otherwise, even when the object store holds it | The commit when missing; else origin's branch and tag tips it lacks, as objects only |
| all-hex name | origin's branch or tag of that name, or the one local commit with that prefix, which origin must reach as for a full SHA. A ref and a commit both match, or several commits: refused, naming each full form | As the name or the SHA |
| `HEAD` | the repository's current revision, as a request with no revision | None |

**Fetching the named ref never creates or moves a local branch or tag.** A branch is
fetched into `refs/remotes/origin/X`; a tag's commit is fetched into the object store
alone.

**A commit must be on origin.** Forks share the repository's object store, so a
commit present there may be another agent's that was never pushed. cobox accepts a
SHA only when one of origin's branches or tags reaches it.

**A missing name is refused with the push or the checkout to use.** Each next step
completes the request's own command. Asking origin has one deadline for the whole
resolution, inside a CLI client's timeout; a failure after retrying transient errors
is refused with its error and the forms that need no origin: a fetched branch's
remote-tracking ref, or the caller's own checkout. A local branch of
the name that differs from origin's is reported as a notice, not a refusal.

**The resolution is pinned.** The name as given, the full ref and the commit go back
in the response, and the commit is the target revision every later step uses.

**A request with `--source` or `--checkout` is unchanged:** Git's order applies in
that checkout.

### Consequences

- A teammate's or a stale local branch never answers a deploy, a fixture build or a
  fixture ensure. A name means what was pushed.
- An unpushed branch must be pushed, or deployed from its checkout with `--source`.
- A request that names a branch costs one `ls-remote` and, when origin moved, one fetch
  of one ref. A SHA costs one `ls-remote` of origin's branches and tags, plus fetches of
  the tips the repository lacks, branches first, a few per fetch and fewer after a
  timeout, until one reaches the SHA. Each finished fetch stays in the object store, so
  a request the deadline cuts short is refused, saying so, and the next one continues
  from there. A tip origin no longer sends, deleted or force-pushed away after the
  listing, is skipped and origin is listed again. A killed fetch may leave temporary
  pack files, which Git's next garbage collection removes. An unreachable origin refuses such a request; `--rev origin/X` and
  `--source` still work offline.
- A Git command that times out is stopped with every helper it started, such as the
  transport and `index-pack`.
- cobox writes the repository's remote-tracking refs and object store, as the fork tool
  already does, and nothing else in it.

### Considered and not chosen

- **Reading `refs/remotes/origin/X` first, then Git's order.** A local tag or branch
  still answers when no remote-tracking ref exists, and the ref is as stale as the last
  fetch.
- **Never fetching.** A branch pushed since the last fork of `main` is refused or
  stale, so every caller has to fetch into a shared repository first.
- **Refusing names, accepting only SHAs.** Safe, but every caller resolves the name
  itself, against whatever it last fetched.

### How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Fail fast.** A name origin lacks, or one that is both a branch and a tag, is
  refused before any effect, with the next command.
- **Let many agents work at once without harm.** One agent's local branch can no longer
  choose what another agent's deploy runs.
- **Never block a teammate.** No one has to fetch into, or fix a branch of, the shared
  repository before a deploy reads what they pushed.

Where it pulls against the goals:

- **Prefer the simplest design that is right.** Resolution asks the remote and writes
  to the shared repository. Reading local refs alone is simpler and reads the wrong
  commit.
- **Rebuild nothing that could be reused.** A named branch costs a network round trip
  even when nothing moved; the offline forms remain for callers that cannot pay it.
