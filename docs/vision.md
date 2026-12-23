# cobox architectural vision

cobox evolves through three progressive, strictly cumulative visions: **Vision A**, **Vision B**, and **Vision C**. **Vision A is the active build target.** Vision B and Vision C are deferred checkpoints to reconsider only once Vision A is built and proven in everyday use.

## Constants across every vision

Every vision preserves cobox's core architecture and non-negotiables:

- **One modular repository with progressive surfaces** ([ADR 0006](adr/0006-one-repository-two-packages.md)): one daemon, one SQLite ledger per host, and one CLI exposing strictly dormant opt-in layers—job admission (`cobox run`), warm deployment caching (`cobox deploy`, `cobox lease`), and versioned stateful fixtures (`cobox fixture`).
- **Application-generic boundary** ([ADR 0007](adr/0007-applications-describe-themselves-to-cobox.md)): application knowledge stays in each repository's `cobox.yaml` and adapter; cobox owns capacity admission, reuse, protection, and ownership enforcement.
- **Ownership stamped on every resource** ([ADR 0008](adr/0008-ownership-is-stamped-on-each-resource.md)): every destructive effect checks the resource's stamp directly. Shared leases remain non-exclusive, uncaptured corpora stay protected, and fixture ingestion stays explicit.

## Vision A: Modernized single-box control plane (active target)

Make cobox effortless to adopt on any single Linux box and capable of running heterogeneous stateful applications—including volume-backed services without PostgreSQL, Qdrant, or Kubernetes.

- **Zero-tax progressive entry:**
  - Allow the daemon to install and serve with zero configured apps so live-capacity job admission works immediately.
  - Default host capacity ceilings to hardware-relative bounds and default `kubernetes = false` unless configured.
  - Capability-gate optional app-contract subcommands beyond core lifecycle hooks (`describe`, `start`, `ready`, `stop`) so simple apps do not implement unused surfaces.
  - Support apps with no PostgreSQL databases (`databases: {}`) alongside direct PostgreSQL connection URLs (`psql`/TCP) in addition to container and Kubernetes exec targets.
- **Store-agnostic block-CoW fixtures and private-networked containers:**
  - Add a first-class container runtime with per-stack private networking and host routing so stacks avoid host-port collisions without per-app port hashing.
  - Add block- or extent-level Copy-on-Write (CoW) volume snapshots (Btrfs, XFS reflink, or optional ZFS) as a store-agnostic fixture backend capable of cloning PostgreSQL, vector indices, object stores, and directory-backed application stores atomically. Never use file-level OverlayFS for mutable database or store directories.
  - Keep existing Kubernetes, host-process, PostgreSQL template, and Qdrant fixture paths working cleanly alongside the container/CoW backend.
- **Clean internal `fixtures` package seam:**
  - Separate fixture management behind an import-enforced internal package boundary parallel to Tower and Hangar, keeping any future extraction cheap without introducing multi-repo version skew or distributed-state races.
- **Machine and repository onboarding automation:**
  - Provide `cobox init` and `cobox doctor` to bootstrap and verify a Linux host (`systemd --user`, linger, detected stores, relative ceilings).
  - Provide `cobox app add` and `cobox app verify` to register repositories and run black-box contract checks against a disposable worktree, plus declarative host/container defaults for common apps.

## Vision B: Zero-Kubernetes multi-box dev and eval mesh (future gate)

Extend Vision A across a small-to-medium pool of heterogeneous Linux and GPU hosts without introducing Kubernetes, etcd, or brittle VXLAN overlays.

- **Local authority plus peer catalog:**
  - Keep ownership stamps, leases, protection, and admission locking authoritative on each host's local SQLite ledger so network partitions never weaken safety.
  - Share a read-only peer catalog over a flat WireGuard or Tailscale mesh carrying live host headroom, hardware capabilities (CPU, RAM, GPU), warm deployments, and immutable fixture digests (Corrosion-style gossip or peer polling).
- **Locality-first placement and peer fixture mobility:**
  - Place deployments and jobs onto hosts that already hold matching warm stacks, fixtures, or required accelerators, queuing cleanly when no host satisfies hard constraints.
  - Transfer missing immutable fixtures peer-to-peer through the owner daemon's API—using incremental block-delta streaming (`zfs send | zfs recv` or `btrfs send | recv`) between matching filesystems and content-addressed object storage across heterogeneous hosts.
- **High-concurrency E2E and eval farm primitives:**
  - Enforce priority preemption so interactive developer work and PR checks preempt background sweeps without leaving half-provisioned stacks (atomic gang admission).
  - Support dedicated pooled worker classes (such as remote CDP headless browser pools) so high-concurrency UI and API test suites do not starve application hosts.

## Vision C: Self-hosted instant-fork eval and sandbox cloud (future gate)

Extend Vision B with hardware-isolated, sub-second forkable sandboxes for untrusted autonomous agents and high-fanout evaluation or trajectory sweeps.

- **MicroVM execution runtime:**
  - Add a KVM-backed MicroVM runtime (Firecracker with `dm-thin` and lazy `userfaultfd` memory restore for CPU-only sub-second warm forks; Cloud Hypervisor where GPU VFIO passthrough or dynamic memory reclamation is needed), treating warm VM snapshots as immutable versioned fixtures.
  - Reseed guest entropy and isolate egress (default-deny with allowlisted proxy routes) on every restored fork.
- **External sandbox driver and deterministic API governance:**
  - Expose a remote sandbox driver interface so external evaluation platforms can claim, snapshot, restore, and destroy cobox-managed sandboxes across self-hosted hardware.
  - Integrate optionally with a centralized HTTP/LLM egress proxy for per-sweep spend ceilings, rate smoothing, and deterministic record/replay cassettes in CI.

## Non-goals across all visions

- **No custom Raft/etcd control plane or VXLAN overlay:** prefer local SQLite authority plus flat WireGuard/Tailscale networking.
- **No CRIU checkpointing for live databases or multi-service stacks:** kernel fragility, live WAL divergence, and broken external sockets make CRIU unsuitable for general stateful stacks.
- **No OverlayFS for mutable stateful fixtures:** file-level copy-up causes severe write amplification on database and index files.
- **No unisolated mixing of batch sweeps and stateful deployments:** every workload stays behind cgroup and lease boundaries.
- **No duplicating application-level simulation engines or model relays:** cobox provides host/pool infrastructure underneath and beside them.

## How this serves cobox's goals

- **Advances** [stay application-generic](../AGENTS.md#goals), **rebuild nothing that could be reused**, **use as much of the box as possible**, **keep the shared development box usable**, and **prefer the simplest design that is right**: Vision A broadens cobox beyond PostgreSQL-only stacks via block-CoW snapshots and private container networking while cutting setup surface area, and defers multi-host and MicroVM complexity until single-box foundations are proven.
- **Pulls against** **simplicity** if Vision B or Vision C are pulled forward prematurely: adding cross-host networking, snapshot streaming, or KVM snapshot management before Vision A settles would multiply operational failure modes and maintenance cost.
- **Why the trade is accepted:** Each vision is strictly additive over the previous one. Building Vision A first delivers immediate value across diverse stateful apps and establishes the exact storage, runtime, and internal package boundaries that Vision B and Vision C rely on—without committing to their operational weight upfront.
