# 0027 Container runtime, CoW volume fixtures, and declarative shorthand

Status: accepted; refines [ADR 0007](0007-applications-describe-themselves-to-cobox.md), [ADR 0008](0008-ownership-is-stamped-on-each-resource.md), [ADR 0009](0009-reclaim-on-evidence-report-the-rest.md), [ADR 0015](0015-fork-tools-stamp-ownership-when-they-create.md), [ADR 0019](0019-ports-are-reserved-before-a-start.md), [ADR 0022](0022-each-runtime-owns-its-stack-effects.md), and [ADR 0023](0023-apps-bind-named-stores-in-box-config.md).

## Context

cobox runs applications as Kubernetes namespaces or host processes ([ADR 0021](0021-apps-may-run-as-host-processes.md), [ADR 0022](0022-each-runtime-owns-its-stack-effects.md)) and captures fixtures only for PostgreSQL databases (`CREATE DATABASE ... TEMPLATE`) and Qdrant snapshot tarballs. Three gaps remain for single-box workloads:

1. **Port isolation:** Host-process stacks share the host port namespace, forcing every app to hash and coordinate internal service ports.
2. **Volume-backed state:** Applications that persist state in directories or embedded engines (such as Hirsel stores, SQLite, DuckDB, local object stores, or per-stack databases) have no copy-on-write fixture path.
3. **Onboarding tax:** Simple applications with a handful of services or processes must still author an imperative adapter script to describe, start, probe, and stop their stack.

Meanwhile, stock Linux workstations commonly run `ext4` without pre-provisioned ZFS or Btrfs pools, and existing cobox boxes share named PostgreSQL and Qdrant stores ([ADR 0023](0023-apps-bind-named-stores-in-box-config.md)) across many deployments. Container isolation and volume fixtures must preserve box-wide store sharing without weakening ownership stamping ([ADR 0008](0008-ownership-is-stamped-on-each-resource.md)), takeover safety ([ADR 0009](0009-reclaim-on-evidence-report-the-rest.md)), or port reservation guarantees ([ADR 0019](0019-ports-are-reserved-before-a-start.md)).

## Decision

### 1. Container runtime (`runtime: container`)

**Add `ContainerStack` behind ADR 0022's runtime interface.** `ContainerStack` (`name = "container"`, `resumes_in_place = True`) owns network anchor creation, container stop/start/remove effects, stamp verification, pause, resume, freeze, thaw, and destroy without adding runtime branches to cobox's lifecycle modules.

**Stack anchor and supervision.** The stack's per-stack user-defined Docker bridge network is the container runtime's named stack anchor ([ADR 0022](0022-each-runtime-owns-its-stack-effects.md)), named from the deployment's `namespace` (which already carries any isolated daemon's realm prefix). cobox creates and stamps the anchor network before `start`, reads its stamp via `docker network inspect`, checks its existence during discovery and recovery, and removes it last on destroy after all stamped containers attached to it are removed. Because `dockerd` supervises container processes directly rather than a long-running systemd start unit, `start` exits once containers are created and started; supervisor-loss recovery ([ADR 0018](0018-supervisor-loss-is-reported-and-recovered-on-request.md)) observes container state rather than a systemd supervisor unit. Containers must run with restart policy `no`; auto-restart policies (`always`, `unless-stopped`, `on-failure`) are refused because `dockerd` restarting a stopped container silently undoes pause and pressure relief.

**Who creates and stamps containers (ADR 0007 and ADR 0015).** Every network and container must carry `cobox/daemon`, `cobox/deployment`, and `cobox/managed-by=cobox` labels atomically at creation time ([ADR 0015](0015-fork-tools-stamp-ownership-when-they-create.md)), and every destructive Docker effect verifies those labels directly via `docker inspect` ([ADR 0008](0008-ownership-is-stamped-on-each-resource.md)):

- For **declarative `runtime: container` manifests** (Section 4), cobox's built-in adapter and `ContainerStack` create and label the anchor network and every container directly, enforcing the private bridge, loopback port bindings, `restart=no`, and volume mounts.
- For **external `runtime: container` adapters**, cobox creates and labels the anchor network before calling `start` and passes the daemon id, deployment uid, anchor network name, reserved host ports, and volume paths to the adapter. The external adapter must attach its containers to the cobox-created anchor network, bind published host ports on `127.0.0.1` only, use restart policy `no`, and apply cobox's ownership labels at `docker create`/`run` time (paralleling ADR 0015's contract for external fork tools). cobox verifies those labels and policies on every attached container after start and before any destructive effect, refusing to act on unlabeled or foreign-labeled containers.

**Private networking and multi-homed shared store attachment.** Services inside one deployment resolve each other by service alias on their private bridge network, eliminating inter-stack internal port collisions. When an app also binds a named box store (`[stores.<name>]` for PostgreSQL or Qdrant under [ADR 0023](0023-apps-bind-named-stores-in-box-config.md)), the store entry may declare a Docker `network` name in box config. cobox connects the stack's containers to that shared store network with **no shared service alias** (or only an instance-unique name), never a generic service alias such as `web` or `api`, preventing cross-stack round-robin DNS leaks. Only the shared store container exposes its shared name on that network. When configured for a host-bound store listening on the Docker bridge gateway, cobox adds a `host.docker.internal:host-gateway` host entry on Linux containers; stores bound strictly to `127.0.0.1` on the host require a shared Docker network or `runtime: host`.

**Explicit loopback host ports (ADR 0019).** Exposed container ports publish strictly on `127.0.0.1:<reserved_host_port>:<container_port>` using ports reserved through [ADR 0019](0019-ports-are-reserved-before-a-start.md). Explicit loopback bindings avoid LAN exposure, support HTTP and raw TCP/gRPC/database protocols uniformly, and persist across `docker stop` and `docker start` (avoiding Docker's `-p 0:` ephemeral port reassignment). cobox reports `127.0.0.1` explicitly in `base_url` and `ingress_url` rather than `localhost` so IPv6-first clients never resolve `::1` and fail with `ECONNREFUSED`. A shared HTTP reverse proxy (`*.localhost`) is out of scope. `cobox doctor` warns if Docker's default `/16` address pool risks subnet exhaustion and prints the `/etc/docker/daemon.json` remediation.

**Anonymous image `VOLUME` guard.** Images such as PostgreSQL declare Dockerfile `VOLUME` paths that silently spawn unlabeled anonymous Docker volumes if left unmounted. Before starting declarative containers, after starting external-adapter containers, and during `cobox app verify`, cobox inspects image `Config.Volumes` and container `Mounts`: every persistent image `VOLUME` path must map to a declared cobox volume, and any remaining image `VOLUME` path must be mounted as `tmpfs` or refused fail-fast so unlabeled anonymous Docker volumes never escape capture, ownership stamping, or destroy.

**Graceful stop for pause and freeze.** `pause` and `freeze` stop stamped stack containers with `docker stop` (graceful `SIGTERM` with a configured stop grace period), freeing memory, CPU, and open connections per [ADR 0022](0022-each-runtime-owns-its-stack-effects.md); `docker pause` (cgroup freezer) is forbidden. cobox records stopped container identifiers as opaque pause state before stopping; `resume` and `thaw` verify port reservations and ownership stamps, then call `docker start`.

**Immutable Docker labels on `adopt` and `take_over` (ADR 0009).** Docker labels on containers and networks cannot be patched after creation:

- `cobox adopt` refuses unmanaged third-party Docker stacks and points the operator to `cobox deploy`.
- [ADR 0009](0009-reclaim-on-evidence-report-the-rest.md) daemon `take_over` exists strictly to reclaim and destroy a proven-dead daemon's stack—never to recreate or restart containers without admission. cobox verifies proof of death, records takeover authorization for that row in the ledger first, then re-verifies proof of death before swapping each mutable host-side ownership stamp (fork and volume sidecars) one resource at a time per ADR 0009, and finally destroys the dead daemon's labeled Docker containers and bridge network after verifying they still carry that dead daemon's `cobox/daemon` and `cobox/deployment` labels.

### 2. Store-agnostic CoW volume fixtures

**App contract volume declaration (`describe.volumes`).** To make volume fixtures available to both external adapters and declarative manifests, `describe` in the [app contract](../app-contract.md) gains an optional `volumes` mapping (defaulting to `{}` when omitted) naming each persistent volume the stack uses and its container mount path (or host-runtime logical name). cobox creates or clones every declared volume before `start` and passes the resolved host data directories to the adapter through the fixed environment convention (documented in [app-contract.md](../app-contract.md)).

**Hard ban on OverlayFS.** Before creating any volume or fixture, cobox checks the filesystem magic of the configured volume root (`cow_root`, defaulting to a directory under `state_dir`) via `statfs(2)` and refuses immediately if it is OverlayFS (`OVERLAYFS_SUPER_MAGIC`). File-level copy-up triggers multi-GB copy amplification on database `O_RDWR` opens and breaks POSIX `rename`/`fsync` durability in PostgreSQL and SQLite.

**Stamp-before-populate sidecar ownership (ADR 0008 and ADR 0015).** Each fixture and deployment volume lives in a dedicated wrapper directory under `cow_root`:

- `<cow_root>/fixtures/<fixture_id>/<volume_name>/{cobox-owner.json, data/}`
- `<cow_root>/deployments/<deployment_uid>/<volume_name>/{cobox-owner.json, data/}`

Before creating or populating `data/`, cobox records a volume intent in the ledger, creates the wrapper directory, and atomically writes and `fsync`s `cobox-owner.json` (recording daemon id, deployment uid or fixture id, volume name, `cow_root`, and driver) **before** creating or cloning `data/`—matching [ADR 0015](0015-fork-tools-stamp-ownership-when-they-create.md). Only `data/` is bind-mounted into containers or exposed to host processes, keeping `cobox-owner.json` outside the application's mount namespace. Every fixture and deployment ledger row records the resolved `cow_root` and storage driver used so later box config edits never strand or mis-delete existing volumes. Every destructive volume operation verifies `cobox-owner.json` directly, and cobox's unclaimed/GC scan inspects `cow_root` (and recorded volume paths) to reclaim expired stamped volumes while reporting unstamped or foreign-stamped directories without touching them ([ADR 0009](0009-reclaim-on-evidence-report-the-rest.md)).

**Tiered CoW storage drivers.** cobox auto-detects the filesystem of `cow_root` via `statfs(2)` (overridable via `[storage].driver`):

1. **`btrfs` (preferred on Btrfs):** Captures immutable fixtures with `btrfs subvolume snapshot -r` (kernel-enforced `EROFS`) and clones via `btrfs subvolume snapshot`. Extent refcounting allows independent fixture deletion while clones remain live ([ADR 0008](0008-ownership-is-stamped-on-each-resource.md)). Requires the `user_subvol_rm_allowed` mount option so deletion runs unprivileged after bootstrap; deleting a read-only fixture snapshot verifies `cobox-owner.json`, clears the subvolume's read-only flag (`btrfs property set -ts <path> ro false`), and runs `btrfs subvolume delete`. cobox and `cobox doctor` fail fast with the remount option if `user_subvol_rm_allowed` is absent.
2. **`xfs-reflink` (preferred on XFS with `reflink=1`):** Verified by a `FICLONE` probe; captures and clones via `cp -a --reflink=always` with read-only POSIX permissions (`a-w`) protecting immutable fixture trees. Runs unprivileged with independent fixture deletion.
3. **`zfs` (optional when explicitly configured):** Supported on pre-delegated datasets; handles ZFS's dependent-clone lineage via deferred destruction (`zfs destroy -d`) or `zfs promote` so dropping a fixture breaks no live clone. Because Linux blocks unprivileged `mount(2)` even under `zfs allow`, this driver requires pre-configured host mount delegation or operator-managed mounts; the cobox daemon itself never invokes `sudo`.

`dm-thin` / `loop-lvm` is excluded as a cobox volume driver because it requires root on every clone and mount and suffers from thin-pool metadata exhaustion and `loop-lvm` reliability failures. Immutability guarantees are reported honestly: kernel-enforced `EROFS` on `btrfs` and `zfs` snapshots, POSIX read-only permissions plus ownership checks on `xfs-reflink` and `copy`.

**Stock `ext4` workstations.** The cobox daemon never invokes `sudo` at runtime.

- `cobox init --cow-image` offers an explicit one-time root-assisted host bootstrap that creates one bounded sparse Btrfs image file, formats it, installs a systemd `.mount` unit with `loop,user_subvol_rm_allowed,discard=async,noatime` ordered `Before=docker.service` (preventing bind-mount propagation mismatches), enables periodic `fstrim` hole-punching back to host `ext4`, sets ownership to the cobox user, and records `[storage].cow_root`. Box-wide, this uses one loop device and runs unprivileged thereafter.
- On an unbootstrapped non-CoW filesystem (such as plain `ext4`), cobox permits a `copy` driver (`cp -a`) below a configured byte cap while surfacing explicit warnings in `cobox doctor`, fixture metadata (`backend = "copy"`), and fixture drift summaries—never presenting a full copy as CoW. Copies exceeding the cap fail fast with `cobox init --cow-image` guidance unless `[storage].fallback = "allow"` is explicitly set.

### 3. Cold stopped-stack snapshot capture with clean-exit verification

**Capture runs after `runtime.freeze()` and verifies clean shutdown.** cobox stops all stack containers or host processes cleanly (`docker stop` or unit stop) before snapshotting every declared volume. After stopping, cobox inspects each container's exit state (or host unit exit status): if any container was killed by `SIGKILL` (stop-timeout escalation or OOM) or did not exit cleanly, cobox refuses capture fail-fast with the offending container, exit status, and a remediation hint rather than snapshotting a potentially torn volume. Cold clean-exit capture guarantees engine checkpoints, eliminates stale lockfiles (`postmaster.pid`, RocksDB `LOCK`, SQLite `-wal`), provides cross-volume consistency across heterogeneous engines, works safely on both atomic (`btrfs`/`zfs`) and tree-walk (`xfs-reflink`/`copy`) backends, and keeps zero database-specific logic inside cobox ([ADR 0007](0007-applications-describe-themselves-to-cobox.md)).

Online `fixture quiesce` / `fixture thaw` adapter hooks are deferred until a concrete application requires live unstopped capture.

### 4. Additive `schema: 1` declarative `cobox.yaml` shorthand

**Optional `adapter` with data-only `services` or `processes`.** `cobox.yaml` remains at `schema: 1` ([ADR 0007](0007-applications-describe-themselves-to-cobox.md)), making `adapter` optional when the manifest provides either `services` (for `runtime: container`) or `processes` (for `runtime: host`), plus optional `volumes`. Existing `adapter:` manifests are unchanged. Specifying both `adapter` and inline `services`/`processes`, or neither, fails fast.

**Zero YAML templates or expressions.** Honoring [ADR 0007](0007-applications-describe-themselves-to-cobox.md), manifests contain no interpolation or expression language. Dynamic per-instance values pass solely through a fixed environment convention (documented in [app-contract.md](../app-contract.md)), container bind mounts, and per-stack Docker DNS aliases.

**Compiled into one built-in internal adapter.** cobox compiles declarative manifests into an internal built-in adapter implementing the exact schema-1 App Contract so every lifecycle, ownership, port-reservation, and fixture path stays uniform:

- **`describe` and ADR 0019 port selection:** For external adapters, cobox still computes no ports itself ([ADR 0019](0019-ports-are-reserved-before-a-start.md)). Refining ADR 0019 for declarative shorthand only (where no external adapter exists to hash ports), the built-in adapter allocates candidate loopback ports from a configured host port range and submits them through the same ADR 0019 reservation authority before start, retrying within the reservation lock on collision.
- **`ready`:** Evaluates each service's or process's declared HTTP, TCP, or exec readiness probe and returns the standard schema-1 `ready` answer.
- **`recover check`:** Observes live stamped containers (or host unit PIDs) and reserved ports and returns standard schema-1 recovery evidence.
- **`configuration_default` and `configuration_fingerprint`:** `describe` reports `configuration_default: true` and a deterministic digest of the manifest's declarative service, process, and volume definitions as `configuration_fingerprint`.
- **Default `capabilities` and fixtures:** Container shorthand defaults to `pause`, `discover`, and `recover`; host shorthand defaults to `discover` and `recover`. Declarative shorthand omits recipe-driven `fixtures` capability by default because a manifest digest does not describe ingested corpus inputs ([ADR 0011](0011-fixtures-are-selected-by-recipe-and-inputs.md)). Applications that need recipe selection, ingestion, or fixture verification use an external adapter.

## Consequences

- Implementation splits cleanly into three additive deliverables:
  - **Volume fixture subsystem (Section 2 & 3):** `cobox.fixtures` CoW volume drivers, OverlayFS ban, stamp-before-populate sidecars, `describe.volumes` contract, clean-exit capture, GC scanning, and `cobox init --cow-image` / `cobox doctor` checks. Usable immediately by external host and container adapters.
  - **Container runtime (Section 1):** `ContainerStack` in `cobox.core.runtimes`, per-stack bridge anchor, multi-homed shared store network attachment, loopback ADR 0019 bindings, `restart=no` and anonymous `VOLUME` guards, graceful stop/start pause and freeze, and ADR 0009 container takeover destruction.
  - **Declarative shorthand (Section 4):** Additive `schema: 1` `cobox.yaml` validation and built-in internal adapter compiling `services`/`processes`/`volumes` onto the existing App Contract.
- Applications with directory-backed or embedded persistent engines gain fast CoW fixtures and isolated container networking while existing PostgreSQL, Qdrant, host-process, and Kubernetes stacks keep working unchanged.
- Unmanaged third-party Docker stacks cannot be adopted via `cobox adopt`.

## Considered and not chosen

- **OverlayFS for volume fixtures:** Disqualified by file-level copy-up write amplification on `O_RDWR` opens and broken cross-layer `rename`/`fsync` durability.
- **`dm-thin` / `loop-lvm` volume driver:** Requires root on every clone and mount and carries thin-pool metadata exhaustion and `loop-lvm` reliability failures.
- **Recreating containers during ADR 0009 takeover:** Violates ADR 0009 (takeover exists to destroy a dead daemon's stack) and would start containers outside cobox admission.
- **Attaching generic service aliases to a shared store network:** Causes cross-stack round-robin DNS collisions across concurrent deployments.
- **Ephemeral Docker host ports (`-p 127.0.0.1:0:<port>`):** Mutates host ports across `docker stop`/`start`, breaking stable URLs and ADR 0019 reservations.
- **Built-in `*.localhost` HTTP reverse proxy:** Cannot multiplex non-HTTP protocols, adds a shared proxy port across isolated daemons, and suffers from Linux CLI resolver edge cases; deferred.
- **Online `quiesce`/`thaw` adapter hooks:** Adds crash-recovery failure states without a current app requiring live unstopped capture; deferred.
- **Bumping `cobox.yaml` to `schema: 2` or adding YAML templating:** Breaks ADR 0007's single-schema and zero-template rules without adding capability beyond fixed environment conventions.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Stay application-generic:** Store-agnostic CoW volume fixtures, clean-exit cold capture, and `ContainerStack` support arbitrary persistent engines without database-specific logic in cobox.
- **Rebuild nothing that could be reused:** Extent-level CoW clones attach large volume corpora without copying every byte, and `docker stop`/`start` pauses and resumes container stacks in place.
- **Let many agents and isolated daemons work at once without harm:** Per-stack bridge anchors eliminate internal port collisions, alias-free shared store network attachment prevents cross-stack DNS leaks, ADR 0019 loopback bindings prevent host port races, and creation-time Docker labels plus stamp-before-populate volume sidecars enforce ownership at every effect.
- **Protect irreplaceable data:** Kernel read-only Btrfs snapshots, the OverlayFS ban, clean-exit capture verification, independent fixture deletion, anonymous-volume guards, and stamp-checked drops protect corpora.
- **Prefer the simplest design that is right:** Reuses Docker, ADR 0022's runtime object, ADR 0019's port reservation authority, `runtime.freeze()`, and the existing App Contract rather than adding parallel orchestration code.
- **Fail fast:** Refuses OverlayFS, missing `user_subvol_rm_allowed`, non-clean container exits during capture, `restart != no`, unlabeled anonymous volumes, oversized non-CoW copies, and unmanaged Docker adoption with actionable next commands.

Where it pulls against the goals:

- **Simplest setup on stock `ext4`:** Achieving extent-level CoW on an `ext4` host requires one explicit root-assisted `cobox init --cow-image` step and a systemd `.mount` unit.
- **Container `adopt` ergonomics:** Immutable Docker labels mean unmanaged third-party Docker stacks cannot be adopted in place.
- **Strict capture cleanliness:** Refusing capture after a `SIGKILL` stop timeout requires slow engines to have an adequate stop grace period rather than silently accepting a crash-recovered snapshot.

Why these trades are accepted:

- One-time loopback Btrfs setup avoids repartitioning workstations and avoids the corruption and root-per-op failure modes of OverlayFS and `dm-thin`, while the capped, explicitly warned `copy` fallback keeps small `ext4` workflows zero-setup.
- Refusing unmanaged Docker adoption and requiring clean stops before capture uphold ADR 0008 and data-protection non-negotiables without weakening ownership or consistency guarantees.
