# cobox

**cobox** turns a shared Linux host into a deployment cache so several people and coding agents can build, deploy, and evaluate at once without stampeding the host, colliding on ports, or reloading the same dataset.

It sits between `docker compose` and a cluster scheduler as one local daemon, SQLite ledger, and CLI.

[Install](#getting-started) · [Why](#why-cobox) · [How it works](#how-it-works) · [Requirements](#requirements) · [Examples](#examples) · [Reference](docs/reference.md) · [Docs](docs/README.md) · [Where next](#where-next)

cobox has three opt-in layers. Each layer works without the next:

1. **Job admission** (`cobox run`): queues builds, bulk data loads (`ingest`), and test runs fairly against measured free CPU, RAM, and database/vector-store capacity instead of fixed slot counts.
2. **Shared running stacks** (`cobox deploy`, `cobox lease`): shares deployed stacks across callers via non-exclusive leases (expiring claims), reserves host ports, and pauses idle stacks under pressure.
3. **Versioned stateful fixtures** (`cobox fixture`): captures [fixtures](docs/fixtures.md) (immutable data snapshots) on explicit request, clones them into stacks, and refuses stale reuse when inputs change.

## Why cobox?

When several engineers and coding agents share one Linux host without coordination:

- **Parallel builds and test suites trigger OOM kills.** Layer 1 (`cobox run`) throttles concurrent work to fit the host.
- **Duplicate stacks and port collisions:** running separate copies of the same branch wastes RAM and clashes on host ports. cobox shares one running stack per revision and reserves host ports atomically (`cobox deploy`).
- **Teammates disrupt an active stack:** shared leases (`cobox lease`) prevent pauses, retargets, or reclaim while someone is querying it.
- **Repeated loads and stale data:** Layer 3 captures an immutable snapshot once (`cobox fixture build`) and clones it on demand (`cobox deploy --recipe`).

Why common alternatives miss the shared-host case:

- **`docker compose` and bare Git worktrees** assume one developer per machine and do not coordinate ports, share stacks, or throttle parallel builds.
- **Per-repo dev-stack scripts** manage one repository in isolation and cannot coordinate host-wide CPU/RAM admission, port reservations, cross-repo pressure relief, or cleanup across repositories sharing a box ([why a host daemon](docs/concepts.md#why-a-host-daemon-instead-of-per-repo-scripts)).
- **Kubernetes / Tilt:** Kubernetes requires running and maintaining a cluster; Tilt drives one developer's inner loop rather than sharing stacks or arbitrating local builds across teammates.
- **Remote CI** runs isolated batch pipelines instead of keeping running stateful stacks alive for interactive work on a shared host.

## How it works

```mermaid
flowchart LR
  CLI["cobox CLI / HTTP API"] --> Daemon["cobox serve daemon"]
  Daemon --> Ledger[("SQLite ledger")]
  Daemon -->|admits| Jobs["Jobs (cobox run)"]
  Capacity["Measured host & store capacity"] -->|gates| Jobs
  Daemon -->|manages| Deploys["Running deployments + shared leases"]
  Daemon -->|tracks| Fixtures["Immutable versioned fixtures"]
  Apps["App checkout"] -.->|cobox.yaml / adapter| Deploys
  Fixtures -.->|clone & verify| Deploys
  Deploys --> Stores["Optional stores (PostgreSQL, Qdrant, CoW volumes)"]
  Stores -.->|measured limits| Capacity
```

| Concept | Meaning |
| --- | --- |
| **Deployment** | One app stack instance described by `cobox.yaml` (declarative or custom schema-1 adapter). |
| **Lease** | Shared, expiring claim recording a caller's active use of a deployment. |
| **Job & admission** | Tracked command queued and started only when host capacity allows. |
| **Fixture** | Immutable, versioned snapshot of databases, volumes, or vector collections for a named recipe. |
| **Ownership stamp** | Identity tag stamped on each resource and checked before any destructive effect (see [concepts](docs/concepts.md#ownership)). |
| **Pressure relief** | Automatic pause of idle deployments (or cold placement of Qdrant collections) when host memory or store ceilings breach. |

See [docs/concepts.md](docs/concepts.md) for lifecycle details and [CONTEXT.md](CONTEXT.md) for the full glossary.

## Requirements

- **OS and service manager:** Linux only, with `systemd --user` and user lingering enabled (`loginctl enable-linger "$USER"`).
- **Toolchain:** Python ≥ 3.12, [uv](https://docs.astral.sh/uv/), and `git`.
- **Optional runtimes and stores:** Docker, Kubernetes, PostgreSQL, and Qdrant are all opt-in.
- **Volume fixtures:** Copy-on-write fixtures use Btrfs or XFS reflink (`ext4` falls back to copy; see `cobox init --cow-image` and [operating](docs/operating.md#installing-upgrading-and-developing)).

## Getting started

> [!TIP]
> **Try it first without installing:**
> ```sh
> git clone https://github.com/Ascending-AI/cobox.git && cd cobox && uv run python examples/search-lab/demo.py
> ```
> Leaves `~/.config/cobox` and installed units untouched, runs a temporary daemon process whose jobs use transient `systemd --user` units, and cleans up on exit. If a shared daemon is running, it coordinates admission through it.

Install cobox on a Linux host (job admission works with zero configured apps):

1. **Generate a starter config.** Inspects CPUs, RAM, and tools and writes `~/.config/cobox/config.toml` (touches no systemd units):

   ```sh
   uvx --isolated --from "git+https://github.com/Ascending-AI/cobox@main" cobox init
   ```

2. **Install the CLI and daemon.** Links `cobox` and `cobox-repair` in `~/.local/bin` and starts `cobox.socket`, `cobox.service`, and `cobox-gc.timer`:

   ```sh
   uvx --isolated --from "git+https://github.com/Ascending-AI/cobox@main" cobox install
   ```

   If you configure `[update].repository` on the default daemon, `cobox install` also enables `cobox-update.timer` ([automatic updates](docs/operating.md#automatic-updates)).

   Add `~/.local/bin` to `PATH` (`export PATH="$HOME/.local/bin:$PATH"`) before running `cobox` or `cobox-repair`.

   `cobox uninstall` removes the systemd units and leaves `~/.local/bin/cobox*`, `~/.config/cobox`, and `~/.local/state/cobox` (your ledger and fixture data; delete only if you no longer need them).

3. **Verify host readiness and daemon health.** Read-only check of prerequisites, config, storage, and daemon reachability:

   ```sh
   cobox doctor
   ```

   Expected `[ok]` output (trimmed; `box` is the default host daemon ID):

   ```text
   [ok]   fork_tool     git-worktree (git at /usr/bin/git)
   [ok]   systemd_user  systemd --user is running
   [ok]   linger        linger enabled for <user>
   [ok]   apps          0 apps configured (admission-only mode)
   [ok]   kubernetes    disabled (kubernetes = false); kubectl not required
   [ok]   stores        no stores configured (admission-only mode)
   [ok]   daemon        reachable at http://127.0.0.1:8770 (daemon_id=box, ...)
   ```

4. **Admit concurrent work on measured capacity.** Runs two parallel jobs across two owners, then prints cobox's job records and live capacity:

   ```sh
   cobox run --class other --owner agent-a -- /bin/sh -c 'sleep 1; echo job-a' &
   cobox run --class other --owner agent-b -- /bin/sh -c 'sleep 1; echo job-b' &
   wait
   cobox jobs
   cobox status
   ```

   Expected output (stderr job-ID/timing lines, wide `cobox jobs` columns, and extra `cobox status` lines trimmed; host values vary):

   ```text
   job-a
   job-b
   ID                                CLASS  OWNER    STATE      ADMISSION  EXIT
   --------------------------------  -----  -------  ---------  ---------  ----
   b2ca25c216324333a0217caef1bcdbe2  other  agent-a  succeeded  finished   0
   15f63124ccb5486abb24ceaf1fd13695  other  agent-b  succeeded  finished   0
   headroom          RAM 67.2 GiB / 110.1 GiB, CPU 63.4 / 72 cores
   reservations      0 active (unmaterialized RAM 0.0 MiB, CPU 0 cores)
   ```

5. **Deploy an app.** Register a Git repository with `cobox.yaml` committed at its root, verify it offline, restart `cobox.service` to load the app entry, and deploy (see [declarative starter](examples/declarative-starter/README.md) to initialize a standalone sample repo):

   ```sh
   cobox app add /path/to/your-app && cobox app verify <app>
   systemctl --user restart cobox.service  # operator only on a shared host; in-flight requests drain via cobox.socket
   cobox deploy --rev HEAD --instance my-branch --fork --source /path/to/your-app --owner "$USER" --ttl 2h
   ```

## Everyday commands

| Command | Purpose |
| --- | --- |
| `cobox deploy --rev REV (--fork --source PATH \| --checkout PATH) [--instance NAME] [--recipe NAME] [--owner USER] [--ttl DUR]` | Share, resume, retarget (advance an idle stack), or start a stack; `--recipe` attaches a verified fixture. |
| `cobox lease INSTANCE --owner USER --ttl DUR` | Take a shared lease on an instance. |
| `cobox release --instance INSTANCE --owner USER` | End your active lease early (healthy stacks stay running). |
| `cobox ls` / `cobox show INSTANCE` | List deployments and leases, or inspect one stack and its receipt. |
| `cobox run --class CLASS [--env KEY] -- CMD` | Queue a durable job (`build`, `ingest`, `eval`, `other`); pass `--env` to forward shell vars. |
| `cobox jobs` / `cobox job show ID` / `cobox job logs ID` | List jobs, inspect admission holds, or read recent job logs. |
| `cobox pause INSTANCE` / `cobox resume INSTANCE` | Stop an idle stack while keeping its data, or restore it. |
| `cobox fixture build --recipe NAME --rev REV --source PATH` / `cobox fixture ls` | Explicitly build a versioned fixture, or list ready fixtures. |
| `cobox events --limit 20` | Read recent audit events for admission holds, leases, and lifecycle. |
| `cobox doctor` / `cobox status` | Check host prerequisites and daemon health, or inspect live capacity. |
| `cobox destroy INSTANCE` | Stop a stamp-verified stack and tear down its data (`--keep-data` preserves it). |

- **Deploy flags:** pass `--fork --source PATH` (creates an isolated Git worktree fetching `REV` from `PATH`) or `--checkout PATH` (uses an existing clean checkout); `--ttl` sets lease duration, not deployment lifetime.
- **Job environment:** `cobox run` jobs run with cobox's installed `PATH` (from `cobox install`) and do not inherit your shell environment; pass `--env PATH` or `--env KEY[=VALUE]` for shell-only tools or vars. Full grammar: [docs/reference.md](docs/reference.md#commands).

### Sharing a stack and fail-fast refusals in action

In an isolated sandbox daemon (`examples/search-lab/demo.py`), cobox prefixes instance names with the daemon ID (`lab` becomes `dofr-lab`; `REPO` is a sample app checkout; `cobox ls` columns trimmed):

```console
$ cobox deploy --rev HEAD --instance lab --fork --source "$REPO" --owner agent-a --ttl 15m
deployed dofr-lab (ready)

$ cobox deploy --rev HEAD --fork --source "$REPO" --owner agent-b --ttl 15m
deployed dofr-lab (ready)

$ cobox ls
INSTANCE  STATE  BUILD MODE  URL                     OWNER    PORTS            LEASES
--------  -----  ----------  ----------------------  -------  ---------------  -----------------------------
dofr-lab  ready  fastbuild   http://127.0.0.1:19114  agent-a  {"http": 19114}  agent-a:active,agent-b:active

$ cobox pause dofr-lab
cobox: deployment 'dofr-lab' is active (held by live lease); next: release active leases or inspect with cobox show dofr-lab
```

## Boundaries and status

- **Scope and non-goals:** runs on one Linux host today; not a cluster scheduler, CI, or sandbox for untrusted code, and never ingests data automatically (multi-host and sandboxing are future stages in [the vision](docs/vision.md)).
- **Protection guarantee:** pressure relief never deletes data; every destructive effect checks its ownership stamp first; cobox never pauses, destroys, stops, or retargets a protected deployment, and force cannot bypass protection.
- **Status:** pre-1.0, targeting single-host workflows: CLI flags, HTTP endpoints, and ledger schema evolve between releases (see [CHANGELOG.md](CHANGELOG.md) and [operating](docs/operating.md) for upgrade rules).

## Examples

Both examples run locally without Kubernetes (the starter's `processes:` form runs without Docker; its `services:` variant uses Docker). Start at the simplest tier your repository needs:

1. **[Declarative starter](examples/declarative-starter/README.md):** zero-adapter `cobox.yaml` (`processes:` without Docker, or `services:` + `volumes:` with Docker) for stack reuse, port reservation, and shared leases.
2. **[Search lab](examples/search-lab/README.md):** custom schema-1 adapter adding explicit `cobox fixture build`, volume cloning, and stale-input refusal.

## Where next

- **Using a host that already runs cobox:** [Everyday commands](#everyday-commands), [command reference](docs/reference.md#commands), and [concepts](docs/concepts.md).
- **Installing or operating cobox on a host:** [operating guide](docs/operating.md) (install, upgrades, daemon recovery, named stores, and GC).
- **Onboarding a repository:** [Examples](#examples), then the [app contract](docs/app-contract.md).
- **Coding agents:** [onboarding skill](docs/agents/onboarding-skill.md) for using a host, and [AGENTS.md](AGENTS.md) when changing cobox.
- **Contributors:** [CONTRIBUTING.md](CONTRIBUTING.md), [runbook index](runbooks/README.md), and [Contributing](#contributing).

## Contributing

Run `just check` from the repository root before opening a pull request. Development uses short-lived branches and squash-merged PRs on `main` (see [CONTRIBUTING.md](CONTRIBUTING.md)).

### Reporting problems

Search or open a [GitHub issue](https://github.com/Ascending-AI/cobox/issues), including `cobox --version` and the failing command or ID.

### Security, help, and license

- **Security:** report vulnerabilities privately per [SECURITY.md](SECURITY.md) rather than opening a public issue.
- **Help:** browse [docs/README.md](docs/README.md) or open a [GitHub issue](https://github.com/Ascending-AI/cobox/issues).
- **License:** [Apache-2.0](LICENSE) (see [CHANGELOG.md](CHANGELOG.md) for release notes).
