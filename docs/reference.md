# cobox reference

This page records the complete CLI grammar and machine-local HTTP interface for [cobox](../README.md).

## Environment

| Variable | Default | Meaning |
| --- | --- | --- |
| `COBOX_URL` | `http://127.0.0.1:8770` | Daemon URL used by the CLI; default derived from `bind` in [defaults.toml](../src/cobox/defaults.toml) |
| `COBOX_OWNER` | `$USER`, then `unknown` | Default owner for `register`, `run`, and `deploy`. Default requester for `cancel` and `destroy`. |
| `COBOX_CONFIG` | `~/.config/cobox/config.toml` | Daemon configuration file |
| `KUBECONFIG` | cobox-pinned file | Passed to app adapters and job units |

## Configuration

cobox uses `~/.config/cobox/config.toml`. `COBOX_CONFIG` selects another file, and the daemon reloads it before each admission tick.

Reloaded `[classes]`, ceilings, `pressure_relief` and `gc_grace` apply to the next tick. Any `[slots]` section or entry in `config.toml` fails fast on load with a `next:` hint pointing to `[classes.<name>]`. The [protected list](#general) has its own reload behavior. Restart the daemon after changing other general settings; changing `state_dir` without a restart can put new job files in the new directory while the open ledger remains in the old one.

Reloads cache by config path, nanosecond modification time and size. An unreadable or malformed file keeps the last valid settings and protection, adds any readable protected names, and logs one warning per failed file version. Protection can shrink only after a valid reload. Reloads never create a missing file.

cobox loads the shipped [defaults.toml](../src/cobox/defaults.toml), then overlays the user file key by key within each table. The user file holds only machine overrides; copied default values pin those keys until removed.

### General

`cobox deploy --fork` and fixture builds use `fork_tool` (default `git-worktree`)
to create an app fork; cobox removes recorded forks on destroy through the backend
recorded on the deployment. The built-in `git-worktree` backend creates detached
Git worktrees under `forks_dir` (default `<state_dir>/forks`) and atomically
writes `cobox-owner.json` in each worktree's private git directory before checkout.
Any other value of `fork_tool` names an external executable implementing the
[fork contract](fork-contract.md) (for example `fork_tool = "mytool"`). cobox probes
an external tool's read-only `help` for `--stamp` and `preflight`. Stamped tools
store the opaque JSON ownership stamp in the fork's private git directory before
printing the path, and cobox verifies daemon, incarnation, instance and `created`
before recording the checkout. Tools without `--stamp` use `fork APP INSTANCE`;
cobox writes `cobox-owner.json` in the private git directory after the call, and
interrupted calls receive reports only. A positive exit from an unstamped tool clears
the intent once its process group has ended. A timeout keeps the intent and
returns `cobox gc --dry-run` for recovery. A live deployment with a verified
marker covers its fork intent, including a deployment using `--checkout`.
Fork tools must keep all fork work in their process group; detached work,
including an orphan calling `setsid`, escapes cobox's process checks.
cobox writes and reads `cobox-owner.json` in the checkout's private git directory as
the authority for ownership. When an older external fork tool writes a different stamp
filename, set `legacy_fork_stamp_names = ["<filename>"]` (default `[]`, bare relative
filenames only, excluding `cobox-owner.json`) to accept those filenames as read
fallbacks when it is absent. `cobox-owner.json` takes precedence when present, and
cobox writes it after verifying the checkout. Read a checkout's stamp with
`cat "$(git -C FORK rev-parse --absolute-git-dir)/cobox-owner.json"`.
A supplied checkout this daemon stamped for one of its own deployments, which its ledger
records as gone and which didn't create the fork, is re-stamped for the new deployment. A
missing ledger row proves nothing, and a cobox-created fork is never re-stamped, because
its removal may still be pending. One stamped for a live incarnation refuses, naming `cobox show` for
the deployment that holds it. cobox refuses a supplied checkout with a foreign or unreadable
stamp before claiming a deployment row. A foreign-stamp refusal names the owning daemon.

- `protected` lists deployments holding irreplaceable data without a captured fixture. Destroy, pause, recovery reruns and serving-supervisor cancellation refuse protected instances (even for the owner), and GC skips their deployments; adapters cannot lower protection and leases remain available. Adding or removing a name takes effect on the next protection read, including listings, lifecycle checks, recovery, supervisor cancel, GC and pressure relief.
- `repository` configures the single-app form and is optional. A config with neither `repository` nor `[apps]` runs in admission-only mode (zero apps): `cobox run`, `cobox status`, `cobox jobs`, `cobox gc`, and `cobox update` work without an app checkout, while app-requiring commands fail fast and name `[apps.<name>]` in `config.toml`. When set and a deploy or fixture request names no `--source` or `--checkout`, cobox resolves its revision against this repository's `origin`, as [`--rev`](#revisions) describes, and reads recipes at that commit. cobox reads the app's `cobox.yaml` and runs its adapter through Git, never from its working tree: a request with no revision, and discovery, read its [current revision](app-contract.md#where-it-runs), `origin/HEAD`'s branch or else `origin/main`, as fresh as the repository's last fetch.
- `kubernetes` (default `false`) says whether the box runs Kubernetes. With `false`, cobox never pins a kubeconfig, injects `KUBECONFIG` into job units, or calls `kubectl`, deploys only apps whose `cobox.yaml` says `runtime: host` or `runtime: container` ([host runtime](app-contract.md#host-runtime), [container runtime](app-contract.md#container-runtime)), refuses Kubernetes apps before creating a fork, and refuses Kubernetes-only `[infra]` or `[stores.*]` settings (`namespace`, `target`, `pod_label`, `qdrant_container`) at config load. Set `kubernetes = true` on boxes running Kubernetes. Leave the Qdrant pod settings unset when Kubernetes is disabled: admission then has no Qdrant memory limit or pressure readings.
- `secrets_source` selects an explicit absolute box secrets file for the single-app form; an [app entry](#apps-and-stores) names its own. Deploys copy it to the manifest's `secrets` path if absent, and skip the copy for a manifest without `secrets`; a needed but missing source fails the deployment.
- `bind` selects the host and port passed to the HTTP server at startup, so a change needs a restart and clients need a matching `COBOX_URL`.
- `daemon_id` locks a ledger to its daemon. Unset uses `box` only at the expanded default `state_dir`; another state directory requires an id matching `^[a-z][a-z0-9]{3}$`. `box` is accepted only at the default state directory. Identity mismatches refuse daemon and worker startup and ledger-writing commands.
- `fixture_owner_url` is the owner daemon URL used to fetch explicitly named fixtures absent locally. See [borrowing](fixtures.md#ownership-and-borrowing).
- `state_dir` defaults to `~/.local/state/cobox`. It holds the snapshot checksum cache in `snapshot-checksums.json` (entries for removed fixtures are never read again and are safe to delete with the file), the PR-state cache in `pr-state.json` (`pr-state-<app>.json` per app entry), the SQLite ledger in `cobox.db` and each job's retained log and exit-status file under `jobs/`, plus a temporary mode-0600 environment file when the job has environment values. Back up the ledger and logs to retain deployment, lease, job, fixture, and event history; clearing the directory erases cobox's records but does not tear down deployments.
- Snapshot checksum cache entries use the resolved path, device, inode, size and nanosecond mtime of the opened file. A matching entry still must match the manifest checksum. Missing or unreadable caches are ignored; deleting the cache only costs a re-hash.
- `kubeconfig` selects the source kubeconfig file and `kube_context` selects its local context; their defaults live in [defaults.toml](../src/cobox/defaults.toml). Each daemon and worker start writes only that context, cluster and user to a mode-0600 `<state_dir>/kubeconfig` and exports it as `KUBECONFIG`. cobox's own `kubectl` calls, including fixture capture, pass a single-file `KUBECONFIG` as a leading `--kubeconfig` flag unless the call already supplies one before `--`. Colon-separated `KUBECONFIG` file lists remain in the environment without an added flag. This preserves the pin when wrappers such as the MicroK8s snap replace `KUBECONFIG` with their own file. cobox refuses startup with a single diagnostic naming the context, server and settings if the context or cluster is missing, or the server host is neither loopback nor an address on this host. cobox passes the pinned file explicitly to every systemd work unit. Jobs and adapters receive a `kubectl` wrapper first on `PATH`; it passes the same single-file pin as an explicit flag before invoking the next `kubectl` on their path. Wrapper searches carry skipped directories across execs. An inherited hop budget bounds recursion across forks and execs; lookup fails with a reason and next command when the budget is exhausted or no backend remains. Credential helpers start fresh directory searches without resetting that budget. Plugins use the longest matching `kubectl-...` executable on `PATH`, joining leading command arguments with `-` and replacing `-` within each argument with `_`. Builtins take precedence, including builtin subcommands of `create`; plugins can extend `create` with other subcommands. Plugins receive `KUBECONFIG` in their environment without an added flag. The full `PATH` remains available to plugins. Explicit flags before `--` keep their meaning. Absolute paths to kubectl bypass the child wrapper.

  A job's `cobox run --env KUBECONFIG=...` or inline `KUBECONFIG=... kubectl ...` overrides cobox's pin, including through the MicroK8s snap wrapper. cobox's local-only startup check covers its configured `kubeconfig` and `kube_context`; it does not validate job overrides from `--env` or inline assignments. Other caller environment variables reach jobs only through `--env`. Validate with the [local kubeconfig runbook](../runbooks/local-kubeconfig/runbook.md).
- `gc_grace` sets the minimum warm time before pressure may pause a deployment. It runs from the latest creation, readiness or last use, and does not control GC. Lease expiry leaves a healthy deployment warm. Changes take effect on the next admission tick.
- Set `pressure_relief` to `false` to keep ceiling-held work waiting without automatic pauses. Changes take effect on the next admission tick; a pause already running finishes.
- `[update]` configures the self-updater:
  - `repository` names the GitHub repository (`"owner/repo"`, e.g. `"Ascending-AI/cobox"`). When both `repository` and `url` are unset, `auto_update` defaults to `false`, `cobox install` omits `cobox-update.timer`, and `cobox update` skips.
  - `mode` selects `"check"` (default: verify and report `update_available` without switching), `"auto"` (apply automatically after `soak_days` on `stable`), or `"off"` (omit the update timer and skip unless `--apply` is passed).
  - `channel` selects `"stable"` (default: zero-auth signed GitHub Releases via `releases/latest/download/release.json` + `.minisig` and hash-locked `uv pip sync --require-hashes`) or `"main"` (green `main` commits via authenticated `gh api` + `uv sync --locked`).
  - `soak_days` (default `3`, non-negative number) delays `auto` switching on `stable` unless `release.json` sets `"urgent": true`.
  - `public_keys` (optional list of minisign Ed25519 public key strings) overrides the pinned keys in `src/cobox/core/release_signing.py` for mirrors or isolated tests.
  - `url` (optional HTTP/HTTPS base URL) points `stable` discovery at a mirror or local test server instead of `https://github.com/<repository>`.
  - Legacy `auto_update = false` still disables automatic updates unless `--apply` is passed. An isolated daemon's config always skips, and external package-manager installs (`uv tool`, `pipx`, Nix, distro, editable) refuse self-update naming that manager's upgrade command. The command reads these settings on each run, so no restart is needed. See [automatic updates](operating.md#automatic-updates).
- `retention.dead_idle` sets the minimum idle duration for deletion when a deployment's recorded PR is closed or merged. Configure it under `[retention]`.
- `retention.reclaim_grace` sets the grace after a daemon lease's effective expiry before GC can take over its deployments, and after a destroy receipt before GC reclaims stamped leftovers. It uses the same duration syntax as other retention settings. See [daemon leases](#daemon-leases) for the independent process evidence and [ADR 0009](adr/0009-reclaim-on-evidence-report-the-rest.md) for the decision.
- `retention.paused` sets the retention duration before GC deletes a paused deployment; both its completed pause and last use must be at least this old. Configure it under `[retention]`; restart cobox after changing it.
- `retention.fixture_build` sets how long automatic fixture builds that reached `ready` keep their deployment after exceptions, SIGTERM or a job crash. Worker failures before readiness destroy a proven build deployment; crash reconciliation leaves it for inspection. The expiry is set on first retention and never extended by a resume or another failure. Configure it under `[retention]`; restart cobox after changing it.
- `fixture_sources.<name>` names `capture_instance` and an absolute `state_file` for a recipe whose adapter reports `manual: true`; an [app entry](#apps-and-stores) holds its own as `apps.<app>.fixture_sources.<name>`. Explicit fixture builds read recipe provenance. The state file must exist when cobox starts a capture. For example:

  ```toml
  [fixture_sources.rag-answers]
  capture_instance = "corpus-source"
  state_file = "/abs/path/to/search-ready-state.json"
  ```

### Storage

`[storage]` configures store-agnostic CoW volume fixtures ([fixtures](fixtures.md#store-agnostic-cow-volume-fixtures)):

- `storage.cow_root` sets the root directory for deployment and fixture volumes; defaults to `<state_dir>/volumes`. Must be an absolute path. OverlayFS is hard-refused before any volume effect.
- `storage.driver` selects `"auto"` (default), `"btrfs"`, `"xfs-reflink"`, `"zfs"`, or `"copy"`. `"overlayfs"`, `"dm-thin"`, and `"loop-lvm"` are refused at config load.
- `storage.fallback` selects `"warn"` (default), `"allow"`, or `"refuse"` when `cow_root` is on a non-CoW filesystem (such as `ext4`).
- `storage.copy_cap_bytes` bounds non-CoW `copy` captures and clones when `fallback = "warn"` (default `1073741824`, 1 GiB).
- `storage.zfs_dataset` names a pre-delegated parent ZFS dataset; required when `storage.driver = "zfs"`.
- `storage.cleanup_image` optionally names a local Docker image reference (for example `"busybox:latest"`) used by the hardened fallback helper when removing container-created foreign-UID subdirectories inside verified cobox volume `data/` directories. When set, only that local image is used (verified via `docker image inspect` and run with `--pull=never`). When unset, cobox restricts automatic fallback strictly to locally cached trusted official base images (`busybox`, `alpine`, `debian`, or `ubuntu`, and their canonical `docker.io/library/` equivalents, preferred in that order), never executes arbitrary cached images or pulls from the network, and fails fast with an explicit `docker pull` + hardened `docker run --rm --pull=never` command if none is cached.

### Ports

`[ports]` configures loopback host port selection for declarative `cobox.yaml` shorthand manifests only ([ADR 0027](adr/0027-container-runtime-and-cow-volume-fixtures.md)); external adapters continue to supply their own host ports via `describe.ports`:

- `ports.shorthand_min` (default `20000`) sets the inclusive lower bound (integer in `1024..65535`) for declarative shorthand loopback port allocation.
- `ports.shorthand_max` (default `29999`) sets the inclusive upper bound (`shorthand_min <= shorthand_max <= 65535`).

### Shared infrastructure

`[infra]` contains the PostgreSQL namespace, exec target and user, and the Qdrant
app-visible URL, cobox HTTP URL, optional Host header, namespace, pod label and
container. Each key is documented in [defaults.toml](../src/cobox/defaults.toml).
On a box whose PostgreSQL runs in Docker, `postgres_container` names the container
and replaces `postgres_namespace` and `postgres_target`: cobox runs `psql` and its
other database commands through `docker exec` instead of `kubectl exec`.
For host or managed PostgreSQL reachable directly over TCP or a Unix socket,
`postgres_url` (`postgres://` or `postgresql://`) replaces `postgres_container`,
`postgres_namespace` and `postgres_target`: cobox invokes `psql` directly against
the URL, passes any embedded `password` or `sslpassword` via `PGPASSWORD` and
`PGSSLPASSWORD` instead of process arguments, preserves other query parameters
without re-encoding, refuses a `dbname` query parameter (cobox selects the target
database per operation), and redacts credentials from logs, errors and command
hints. `postgres_user` is optional when the URL already carries a user or uses
peer authentication. `cobox install` verifies that `psql`, `pg_dump` and
`pg_restore` are on the unit `PATH` when any PostgreSQL store uses a direct URL.
Required locators have no shipped app-specific default. Missing values fail the
operation that needs them with the config key in its diagnostic. `[infra]` belongs
to the single-app form, where it is both stores named `default`.

### Apps and stores

One daemon serves several apps, each bound to named stores
([ADR 0023](adr/0023-apps-bind-named-stores-in-box-config.md)):

```toml
[stores.myapp-pg]
kind = "postgres"
container = "myapp-postgres-1"
user = "myapp"

[stores.myapp-qdrant]
kind = "qdrant"
url = "http://127.0.0.1:56433"
http_url = "http://127.0.0.1:56433"

[apps.myapp]
repository = "/abs/path/to/myapp"
secrets_source = "/abs/path/to/myapp.env"
postgres = "myapp-pg"
qdrant = "myapp-qdrant"

[apps.myapp.fixture_sources.rag-answers]
capture_instance = "corpus-source"
state_file = "/abs/path/to/search-ready-state.json"
```

- `stores.<name>.kind` is `postgres` or `qdrant`. A store's other keys are the
  `[infra]` keys of its kind without the `postgres_` or `qdrant_` prefix:
  `namespace`, `target`, `user`, `container`, `url` and `network` for PostgreSQL;
  `url`, `http_url`, `host`, `namespace`, `pod_label`, `container` and `network`
  for Qdrant. `url`, `container` and `namespace` with `target` are mutually exclusive
  for a PostgreSQL store, as in `[infra]`. `network` (or `[infra]`'s
  `postgres_network` / `qdrant_network`) names an existing shared Docker network that
  container-runtime stacks attach to without generic service aliases.
- `stores.<name>.default = true` says which store of its kind the rows that record
  no store used: the single-app form writes those rows. Rows always record a store's
  own name, so the flag never re-points a recorded row; moving it changes only where
  unrecorded rows go. A store named `default` is its kind's default. Each kind has
  at most one.
- `apps.<app>` is keyed by the `app` in the app's `cobox.yaml`. It takes
  `repository` (required), `secrets_source`, `fixture_sources`, and `postgres` and
  `qdrant`, each naming a store of that kind. An app may bind no store of a kind;
  any database or Qdrant operation for it then refuses. Two apps may bind one store.
- Unknown store kinds, an app naming a missing store or a store of the other kind,
  `[stores]` without `[apps]`, and `[apps]` together with top-level `repository`,
  `secrets_source`, `fixture_sources` or `[infra]` are load errors naming the key and
  the fix. Every other setting stays box-wide.
- The **single-app form**, a config without `[apps]` that sets top-level `repository`, is one implicit app: its
  top-level `repository`, `secrets_source`, `fixture_sources` and `[infra]` stores,
  named `default`. It serves any `cobox.yaml` app.
- The **zero-app form**, a config with neither `[apps]` nor top-level `repository`, runs job admission without apps, discovery, or stores. App-requiring operations refuse and name `[apps.<name>]` in `config.toml`.

cobox reads the source's `cobox.yaml` before any effect and refuses an app with no
entry, naming the `[apps.<app>]` entry to add. A command given no `--source` uses
the only configured app's repository; with several apps it is refused and lists
them. Instance names stay unique across the box.

Each deployment and fixture records the real names of the stores it was created on,
in the `postgres_store` and `qdrant_store` ledger columns; NULL, written by the
single-app form, means the kind's current default store, and an empty string means
the app bound none. A fixture also records its app; a fixture that records no app
matches any app on its stores. Registering
or rediscovering a stack records its app's stores only where the row records none, so
a recorded store never moves. Every database and Qdrant effect goes
to the row's recorded store, never the app's current binding. A row whose recorded
store is not in the config is unknown: `cobox ls` and `cobox show` show it with
state `unknown` and the reason, deployment JSON lists it under `missing_stores`, and
every effect on it refuses with `next: restore [stores.<name>]`.

Discovery runs each app's adapter at its own repository's current revision; an app
whose discovery cannot answer makes only its own rows unknown. PR state and recovery read the
deployment's app repository, and `cobox install` passes each app repository to an external fork
tool's optional [`preflight`](fork-contract.md#install-preflight-preflight) check.

### Classes and demand-based admission

<a id="slots"></a>
Static per-class `[slots]` counts are replaced by unified demand-based admission ([ADR 0028](adr/0028-demand-based-admission-replaces-slot-counts.md)). Each semantic job class (`build`, `ingest`, `eval`, `other`, or a custom class) is configured under `[classes.<name>]` with a default priority tier (`priority = "foreground" | "background"`) and enablement lock (`enabled = true | false`):

```toml
[classes.build]
priority = "foreground"
enabled = true
```

The caller assigns a job class with `cobox run --class` or the HTTP `class` field; cobox does not infer it from the command. `cobox deploy` assigns its startup job to `build`. At enqueue time, cobox resolves and freezes the job's demand vector (`ram_bytes`, `cpu_cores`, and optional per-store `store_connections`) from `--demand` / API `demand` (`explicit`), hierarchical `job_usage` history (`learned`), or hardware-relative class defaults (`default`), and resolves its priority (`foreground` or `background`) from `--background` / `priority` or `[classes.<name>].priority`. Explicit requests exceeding usable box capacity (`total_ram - mem_available_min` or `load1_max`) fail fast at submission; non-explicit estimates clamp to usable capacity.

Each admission tick evaluates all queued jobs across all classes in one unified pure-function pass:

- **Hard reactive ceilings** (`load1_max`, `mem_available_min_gib`, PostgreSQL backends, Qdrant memory and pressure) remain mandatory gates.
- **Class enablement:** setting `[classes.<name>].enabled = false` holds queued jobs in that class with a `classes.<name>` hold without blocking other classes.
- **Asymmetric unmaterialized demand** for active in-flight jobs (`admitted_at` until `slot_released_at` or terminal state; serving deployments carry `0`):
  - **RAM (non-compressible):** `max(0, demand_ram - memory_current_bytes)` when live cgroup (or fresh `claim_observed`) memory is available, with no short timer expiry; otherwise `demand_ram` until `slot_released_at` or the `600s` starting fallback cap. Effective headroom is `H_ram = (MemAvailable - mem_available_min) - sum_active(unmaterialized_ram)`.
  - **CPU / `load1` (compressible):** `demand_cpu * exp(-age / 60.0)` (`tau_load1 = 60s`, starting value). Effective headroom is `H_cpu = (load1_max - load1) - sum_active(unmaterialized_cpu)`.
  - **Store connections:** active jobs declaring `store_connections[s]` deduct from that store's connection headroom.
  - **Synchronous within-tick deduction:** each job admitted earlier in a tick immediately deducts its full demand from working headroom before the next candidate is evaluated, preventing single-tick startup bursts.
- **Unified queue ordering and strict head-of-line reservation:** queued jobs rank strictly by (1) priority tier (`foreground` before `background`), (2) smallest owner dominant share (DRF) of currently booked active RAM and CPU, (3) aging past `600s` (starting value) oldest-first within the same owner (never jumping ahead of a strictly smaller-share owner, and background never ages into foreground), and (4) FIFO queue position. On an isolated daemon borrowing shared admission, a local job whose box shared claim is already `running` is preferred within its priority tier so it does not leave a booked box claim idle. The first queued job that does not fit becomes its tier's **queue head**, reserving its demand for all later candidates in the same and lower tiers (no speculative backfill). A queue head stays sticky in memory against same-owner or equal/higher-share arrivals (resetting on daemon restart, with `previous_queue_heads` recorded for replay) and is displaced only by a higher priority tier or a strictly fairer (smaller-share) owner.
- **Empty-in-flight liveness escape hatch:** if the queue-head candidate exceeds `H_ram` or `H_cpu` while zero other jobs are active and all reactive ceilings pass, cobox admits that single job and records a diagnostic `admission.liveness_escape_hatch` warning event.
- **Demand holds:** failed demand checks record `demand.ram`, `demand.cpu`, or `demand.store.<name>` naming the limiting resource, shortfall, active reservations, demand provenance, and `next:` command (`cobox status` or `--demand`).

A deploy job holds its startup reservation through the adapter's startup work. When discovery first reports adapter readiness, cobox sets the job's `slot_released_at` timestamp (retaining the immutable ledger column name to mark startup phase end) and writes a `job.slot_released` event. For fixture deployments, this happens before fixture verification. If verification then fails, the deployment becomes `degraded`, but its startup reservation remains released. The job remains `running` as the app supervisor and has an API `admission_state` of `serving`. `cobox jobs` shows both the process state and admission state. `cobox status` reports active startup reservations (`reservations`), effective `headroom`, `classes`, and active vs serving job counts (JSON keys `jobs_slot_holding` and `jobs_serving`). Reconciliation and admission ticks release startup reservations for ready deployments that were already running when the daemon upgraded. A recorded start failure prevents release as serving; stopping its job frees the reservation. Repeated reconciliation does not change the timestamp or add another event.

Retarget builds take a new startup reservation until rollout, registration and fixture verification finish. Developer file-change rebuilds after readiness remain outside admission.

**`[slots]` removal:** Default configuration and `cobox init` / `cobox doctor` do not emit `[slots]`, and any `[slots]` table or entry in `config.toml` fails fast on config load with a `next:` hint pointing to `[classes.<name>]` (`enabled = false` for disabled classes, `priority = "foreground" | "background"`). Class names are lowercase `[a-z][a-z0-9-]`, at most 32 characters. Class configuration changes take effect on the next admission tick without a restart.

### Job launch recovery

An admitted job is `launching` and holds its slot until its systemd unit exists;
then it is `running`. Job unit names, including app supervisors, derive from the
job ID, so systemd refuses a second unit for the same job.

Startup and admission ticks match `launching` jobs to units by name. A job whose
unit exists is `running` and keeps its slot, even when `systemd-run` reported an
error; a job whose command already exited records that exit status. A job whose unit never started returns to `queued` with a
`job.requeued` event; a retarget job fails instead. A command that started but whose
unit and exit status are gone fails with a reason that retrying is unsafe. Startup
reports job-named units without a job through `job.orphaned_unit` and leaves them running.

### Job outcomes

A job that exits 0 is `succeeded`; any other exit is `failed` with
`command exited with status N`. A unit that is still `deactivating` counts as
running until systemd finishes stopping it.

Before cobox stops a job's unit, on cancel or when destroy, GC or reclaim stops a
deployment's start job, it records why in a `job.stopping` event, after the
unit's ownership check passes. A job cobox stopped ends `cancelled` with that
reason as `error`, however its unit exited. A stop that fails without timing out,
leaving the unit running, appends `job.stop_failed`, which closes the record, so
the job's own exit decides its outcome. A record left open by a daemon crash is finished at startup: cobox
stops the still-running unit again, through the same ownership check, and records
the job `cancelled`; if that stop fails, cobox closes the record and leaves the job
running.

A job killed by a signal cobox did not send stays `failed`. Its `error` says
cobox did not send the signal, names the signal when systemd still reports it,
and notes when the job's working directory is gone. A job whose unit is gone
without an exit status was killed the same way. Pause ends the supervisor
before stopping it, as described in [pause](#pause).

See [retarget recovery](#retarget) for unused deployment reservations and the
[restart recovery runbook](../runbooks/restart-recovery/runbook.md)
for crash validation.

### Ceilings

Ceilings are admission gates, checked before cobox fills any class's slots. A breached boundary or unavailable host/PostgreSQL measurement holds queued jobs; jobs already running continue. An unavailable Qdrant measurement skips only that ceiling and records a rate-limited warning event.

Load and memory are box-wide. With [app entries](#apps-and-stores), cobox measures the PostgreSQL and Qdrant ceilings on each named store, and a store's hold holds only jobs bound to that store: a deployment's job by its recorded stores, a fixture job by its fixture's, and a job with neither a deployment nor a fixture is held by every store's ceilings. Pressure relief for a store's ceiling picks only deployments recorded on that store, and until that relief settles it keeps back only jobs bound to that store; relief for a box-wide ceiling keeps back every job. Each hold names its store in `store`, and recorded queue entries carry each job's `stores`.

- `ceilings.pg_backends_max_fraction` limits PostgreSQL connections to a fraction of `max_connections`. cobox queries the PostgreSQL exec target of `[infra]` or each PostgreSQL store, counts `pg_stat_activity` rows whose `backend_type` is `client backend`, and holds admission when that count is greater than or equal to `max_connections` multiplied by the configured fraction.
- `ceilings.load1_max` bounds host CPU load. cobox reads the raw one-minute load average from `/proc/loadavg`, without dividing by the core count, and holds admission only when the value is greater than the configured maximum; equality passes. When unset in user config, cobox derives a hardware-relative default from logical CPUs in [config.py](../src/cobox/core/config.py) (`default_load1_max`, documented in [defaults.toml](../src/cobox/defaults.toml)); an explicit value in `config.toml` always takes precedence.
- `ceilings.mem_available_min_gib` reserves host memory, in GiB. cobox reads Linux `MemAvailable` from `/proc/meminfo` and holds admission below the configured minimum; equality passes. When unset in user config, cobox derives a hardware-relative default from total host RAM in [config.py](../src/cobox/core/config.py) (`default_mem_available_min_gib`, documented in [defaults.toml](../src/cobox/defaults.toml)); an explicit value in `config.toml` always takes precedence.
- `ceilings.qdrant_memory_max_fraction` reserves Qdrant memory headroom and must be greater than zero and at most one. cobox reads `memory_resident_bytes` and `memory_allocated_bytes` from the shared Qdrant `/metrics` endpoint and compares their maximum with the running Qdrant container's Kubernetes memory limit. It requires a single running peer. Cgroup usage and page cache are excluded. Missing metrics or pod limits skip this ceiling and never trigger Qdrant relief. `admission.qdrant_measurement_unavailable` records a warning and decision inputs, rate-limited across ticks.
- `ceilings.qdrant_memory_pressure_max_percent` bounds the percentage of time with Qdrant tasks stalled on memory, and `ceilings.qdrant_memory_pressure_window_seconds` sets the sustained-pressure window in seconds. cobox reads PSI `some avg10` from the running Qdrant pod's memory cgroup and holds the same admissions as the allocator ceiling when it stays above the threshold for the whole window; equality passes. Both values must be finite and the window positive. A negative threshold holds even with no stalls, and `100` or more disables the ceiling. Only a reading at or below the threshold, a new peer, a configuration change or a gap between readings longer than the window restarts it. A failed or slow admission tick does not, and a missing reading during a stall reuses the last reading until that gap passes the window. A daemon restart also restarts the window, so a restart lifts a pressure hold for up to one window. cobox samples while queues are empty, and status reads share the admission window. The ceiling requires one running Qdrant peer whose pod cgroup is on this host; otherwise it is skipped and `admission.qdrant_pressure_measurement_unavailable` records a rate-limited warning. Cgroup occupancy, page cache and `memory.events` limit events do not hold work, and this ceiling never triggers pauses or cold placement.

The snapshot exposes `qdrant_resident_bytes`, `qdrant_allocated_bytes`,
`qdrant_memory_limit_bytes` and `qdrant_observed_at`, the probe's start time.
`qdrant_memory_pressure` holds the PSI `some avg10/avg60` readings,
`memory.events` `max/high` totals and per-second rates, the rate interval, pod
UID, cgroup path and probe time; `qdrant_pressure_sustained_seconds` is how long
the reading has stayed above the threshold. Pressure holds record these
readings and the window. Qdrant measurements are not cached.

PostgreSQL probes cache their results for ten seconds. A probe that times out counts as unavailable and holds admission. `/api/status` exposes `observed_at` and `pg_observed_at` so cached inputs have visible freshness.

### Pressure relief

A measured PostgreSQL connection or memory ceiling breach—or a **foreground queue head** blocked by a `demand.ram` or `demand.store.<name>` shortfall (`demand_head - H`)—starts a pause in a lifecycle worker unit. Load or CPU shortfalls (`load1_max`, `demand.cpu`), background queue heads, unavailable measurements, and disabled classes never start a pause. A load hold alongside a connection or memory breach stays in `held_details` while cobox relieves the other ceiling.

cobox chooses the least recently used idle deployment, with instance name
breaking ties, from the retention plan's order. Only ready or degraded,
unprotected `kind=cobox` deployments qualify. Live leases, queued or running
work, and unfinished fixture builds exclude their deployment. The serving app
supervisor with its startup slot released is not work. Pinned deployments may
pause. Registered, adopted and retained deployments never qualify. Retained
fixture-build deployments stay running for repair.

Pressure additionally requires `gc_grace` to have elapsed since creation,
readiness and last use. Resume updates last use, so it starts this floor again.
The pause rechecks claims, protection and the warm floor under the ledger
transaction before changing state. The read-only `gc --plan` lists idle
deployments without applying the warm floor or the off switch.

Only one pressure pause runs at a time. After it finishes, both host and
PostgreSQL probes must have started after completion before admission proceeds
or another candidate is chosen. Cached PostgreSQL results cannot trigger a
second pause. cobox re-evaluates every ceiling and admits work when all pass.
When no eligible candidate remains, the job stays queued. Pressure never calls
destroy or deletes data.

`admission.pause_requested`, `admission.pause_succeeded` and
`admission.pause_failed` events name the deployment in `subject`. Their JSON
messages contain `held_job`, `ceilings_relieved`, `last_used_at`, `created_at`,
`ready_at`, `min_warm`, `pinned`, every hold, the snapshot and configured ceilings.
A failed event also contains `error`. cobox records the operation ID and skips
completed attempts for the same action and idle period across daemon restarts.
It considers the next candidate after fresh measurements. A partially failed
pause stays stopping for an explicit
`cobox pause` retry, with its original resource snapshot. See the
[pressure relief runbook](../runbooks/pressure-relief/runbook.md).

Qdrant breaches select from the same LRU order and exclusions, also allowing
paused deployments whose collections have not been demoted. Qdrant demotion
runs before host or PostgreSQL relief when both ceilings are breached; with no
deployment left to demote, those ceilings still pause one. One
background relief action runs at a time. Demote and promote also share a ledger
file lock across processes. Demotion and resume also take the pause/resume lock
for each instance. Retarget holds a live lease and a stopping claim, both of
which exclude it from relief, including the final eligibility recheck.

Demotion reads live collection configs and changes only quantization placement to
`memory=cold` or `always_ram=false`, and HNSW placement to disk/cold using the
fields the server exposes. Quantization type and every other option remain live.
Vectors, payload, indexes, aliases and custom tenant shard keys are untouched.
Collection PATCHes and green/optimizer polling are bounded and serial.
Already-cold collections need no PATCH; relief checks the next LRU candidate and
skips that deployment until renewed use changes its last use.
It never snapshots or deletes. A fresh Qdrant measurement follows completion
before further Qdrant relief. If it becomes unavailable, that ceiling is skipped.

`admission.demote_*` events carry the same decision inputs as pause events and
name changed collections. `deployment.qdrant_demote_*` and
`deployment.qdrant_promote_*` record requested, succeeded, failed and refused changes; a refusal without Qdrant has no requested or failed event.
Lease or promotion refusals due to fixture verification emit
`deployment.qdrant_promote_refused` with the verification reason, including
deployments without Qdrant. When promotion was requested,
`deployment.qdrant_promote_failed` also records that reason for existing consumers.
Qdrant placement failures emit only the promotion failure event.
`deployment.fixture_verification.failed` records a failed verification result;
`deployment.qdrant_promote_refused` records refusal because of existing verification state.
`pressure_relief=false` disables new pauses and demotions.

A new lease, including API leases and unnamed deploy sharing, reserves use before
checking live placement. If placement matches the spec, handout never waits on
another deployment's placement lock. Otherwise promotion takes the lock and
re-reads live config before rebuilding. Resume makes the same check before
scaling or readiness. Retarget promotes before checkout and target readiness,
protected from relief by its live lease.
Promotion reads live config and the deployment's recorded collection specs.
Retarget uses the target adapter's collection specs. Live quantization type and options
survive promotion even when they differ from the spec. The API lease handler
waits in a worker thread so other daemon requests can proceed.

cobox reads collection settings from Qdrant. Demotion and promotion are
idempotent; crash recovery re-applies the desired placement. Placement recovery
and fixture verification update deployment state only when the observed state
and claim notes match inside the ledger's writer transaction. A concurrent
lifecycle claim is preserved, and `deployment.state_change_skipped` records
the operation, target state, and observed and actual state and notes. Destroy
intentionally overrides lifecycle claims.
A failed demotion, or a failed promotion for a lease or shared deploy, leaves
`degraded` with a retry note and a failure event unless a lifecycle claim has
changed. Discovery preserves that failure and work remains blocked
until promotion succeeds. Resume, a new lease, shared deploy or retarget can retry
promotion. Resuming a running deployment only re-applies placement and keeps the app supervisor
attached; it is idempotent.
GC and destroy delete collections through normal teardown. Validate with
the [Qdrant memory runbook](../runbooks/qdrant-memory/runbook.md) and
the [ledger concurrency runbook](../runbooks/ledger-concurrency/runbook.md).

### Admission holds

Queued jobs expose a nullable `held_reason` and a `held_details` list. Each detail names `ceiling`, `resource`, `current`, `threshold`, `configured_threshold`, `comparison`, and `message`. Memory values use bytes; a disabled class names `classes.<class>`; demand shortfalls name `demand.ram`, `demand.cpu`, or `demand.store.<name>` (historical pre-ADR-0028 records may still show `slots.<class>`); PostgreSQL uses backend counts and its computed connection threshold; load uses raw load. `configured_threshold` retains the configuration's units. An unavailable current value is null. Provider holds use elapsed seconds as `current`, null thresholds, the deployment as `resource` and the latest provider reason as `provider_reason`; see [provider route checks](fixtures.md#provider-route-checks) for their lifecycle and operator output.

A `shared_cobox` hold waits for the shared cobox to admit an isolated daemon's job. Its `resource` is the durable claim identity; its message names the shared URL, class and any shared `held_reason`. Current and threshold values are null.

`job.held` events use a JSON message with `held_reason`, `previous_reason`, `holds`, `previous_holds`, and `outcome`. Admission holds also carry the decision's [resource readings](#resource-readings) and capacity. A hold transition fires when the set of ceilings, affected resources, thresholds, measurement availability or provider reason changes, or the hold clears. Current values refresh each tick without repeating the event. Holds survive daemon restarts and clear when a job starts or finishes. A terminal clear names the job state. See the [admission runbook](../runbooks/admission-holds/runbook.md).

### Resource readings

Admission decision inputs and their bounded retention are described in
[admission replay](replay.md#recording).

The daemon's [sampler](../src/cobox/tower/readings.py) extends the ledger's
decision record. `resource_sample` holds timestamped host CPU counters, load,
memory capacity, filesystem space and CPU, memory and I/O PSI, alongside per-job cgroup
observations. Shared PostgreSQL and Qdrant measurements reuse the ceiling probes;
their probe timestamps describe their age. Host memory and load come from the
sample's own `/proc/meminfo` and `/proc/loadavg` reads. Samples are separate from the audit feed. Read them
through `GET /api/events?kind=resource.sample`, with the same envelope and limit
as audit events. Add `sample_id` to retrieve a decision's referenced sample; an
expired sample returns an empty list. Sample IDs refer to `resource_sample`.
Audit event IDs refer to `event`.

Admission's `job.launching` event records an admitted outcome and the rule used.
Admission hold transitions and relief evidence carry the same `snapshot`,
`ceilings`, `slots` and cached diagnostic `readings`; admission also records the
running counts. `readings` embeds the latest sampling cycle's `box` and
`observed_at`, with a `sample_id` reference to the nearest persisted history row.
That row can predate the embedded observation. The host evidence survives sample
expiry; the detailed job observations expire with the sample. Existing ceiling
probes keep their freshness and failure behavior. Diagnostic sampling runs in a
separate thread, holds no admission lock and never gates a decision. Failed
probes yield null. Missing or expired diagnostic samples have null `observed_at`
and `box`.

Configure `[readings]` through the [defaults](../src/cobox/defaults.toml) and
[validation](../src/cobox/core/config.py). Accounting uses `interval_seconds`.
History persists when ceilings, classes, probe availability or sampled job
membership change, and at `persist_interval_seconds` between changes. Gauge
values and probe timestamps persist in history only on that coarse interval unless a
decision-state change also requires a row. Decisions embed the latest cycle's
host evidence without forcing another history row. Sampler liveness
expires independently of the periodic history interval. Each cycle
bounds its job batch, probe timeout, processing budget and sample size. Active
jobs are sampled before the rotating backlog of terminal jobs whose usage is
not finalised; active jobs beyond the batch rotate too. Leftover batch slots
sweep finalised jobs for late capture files. A blocked probe cannot accumulate
concurrent cycles. Retention removes only samples by `retention` age and
`max_rows`; the default cap covers the age limit at the coarse interval. Changes
can reach the row cap sooner and shorten the retained history. Decision events and job summaries remain durable.

`job_usage` holds one summary per job, independent of deployment cleanup. Its
`usage.kind` is `workload` or `shared_hold`; the latter accounts only for an
isolated daemon's slot placeholder, not the work running in the isolated daemon.
[Systemd accounting](../src/cobox/core/resource_usage.py) supplies cumulative CPU
seconds and the kernel's memory peak. Memory occupancy and peak cover anonymous
memory, reclaimable page cache and kernel memory for the unit and its descendants. Each observation also records `memory_anon_bytes`
and `memory_file_bytes` from `memory.stat` to distinguish anonymous memory from
file cache. The durable `memory_anon_peak_bytes` is the largest sampled anonymous
occupancy. `memory_anon_byte_seconds` integrates those observations and
`memory_anon_observed_seconds` states their covered duration. All three exclude
the final hook reading and intervals ending in it. CPU peak is the largest
observed interval average in cores, excluding intervals ending in the final hook
read. Final CPU totals and the peaks and integrals of total memory include the
accounting hook's small startup floor, which can dominate short jobs.
Memory byte-seconds use trapezoidal integration of observed memory occupancy;
`memory_observed_seconds` states the covered duration. Missing samples, long gaps
and cgroup replacements are never interpolated. Unobserved values stay null,
including CPU peaks and memory integrals for jobs too short to sample. Counters
and the integration baseline survive daemon restart. `ExecStopPost` captures final
counters before systemd collects the cgroup; a missing final capture is explicit
in `final_counters`. Sampling waits for terminal units to unload, up to
`final_grace_seconds`, so children may finish before accounting ends. Capture
files are consumed after the summary commits, including malformed files. A
failed ledger write leaves the capture for retry. Late captures after grace
expiry are removed. Jobs from workers without the capture hook retain partial
or unknown usage. Image builds and deployment pods outside the unit cgroup are
excluded, so these summaries do not measure the whole deployment.

## CLI grammar

```sh
cobox --version
cobox status [--json]
cobox ls [--json]
cobox show INSTANCE [--json]
cobox check INSTANCE [--json]
cobox check --retarget-safe INSTANCE --rev TARGET [--repo PATH] [--wait DURATION] [--schedule-window DURATION] [--strict] [--json]
cobox pause INSTANCE [--json]
cobox resume INSTANCE [--json]
cobox pin INSTANCE [--owner OWNER] [--json]
cobox unpin INSTANCE [--owner OWNER] [--json]
cobox register --instance INSTANCE --checkout PATH [--owner OWNER] [--supervisor-port PORT] [--build-mode fastbuild|release|unknown]
cobox lease INSTANCE --owner OWNER [--ttl 4h] [--purpose TEXT]
cobox release LEASE_ID
cobox release --instance INSTANCE --owner OWNER [--all]
cobox heartbeat LEASE_ID [--ttl TTL]
cobox forget INSTANCE
cobox run --class CLASS [--owner OWNER] [--detach] [--cwd PATH] [--env KEY=VALUE]... [--demand SPEC] [--background] -- COMMAND...
cobox jobs [--state STATE] [--json]
cobox job show JOB_ID [--json]
cobox job logs JOB_ID [--tail N]
cobox cancel JOB_ID [--requester OWNER]
cobox admit --instance INSTANCE --checkout PATH --pid PID [--class build] [--owner OWNER] [--timeout 40m] [--demand SPEC] [--background]
cobox deploy --rev REVISION [--release] [--instance INSTANCE] [--owner OWNER] [--ttl 4h] (--checkout PATH | --fork) [--source PATH] [--recipe NAME | --fixture FIXTURE] [--demand SPEC] [--background] [--dry-run] [--json]
cobox adopt INSTANCE [--json]
cobox destroy INSTANCE [--keep-data] [--requester OWNER]
cobox gc [--dry-run | --plan] [--json]
cobox update [--dry-run | --apply] [--json]
cobox fixture ls [--json]
cobox fixture show ID [--json]
cobox fixture ensure --recipe NAME [--rev REVISION] [--source PATH] [--dry-run] [--json]
cobox fixture build --recipe NAME --rev REVISION [--source PATH] [--instance INSTANCE] [--owner OWNER] [--fresh] [--demand SPEC] [--background] [--json]
cobox fixture resume FIXTURE_ID [--retry-terminal-failures] [--prepare-arg=ARG ...]
cobox fixture discard FIXTURE_ID
cobox fixture verify INSTANCE
cobox fixture receipts ID [--json]
cobox fixture rm ID
cobox app add REPO_PATH [--config PATH] [--postgres STORE] [--qdrant STORE] [--secrets-source PATH] [--name APP] [--json]
cobox app verify REPO_PATH_OR_APP [--config PATH] [--json]
cobox events [--limit 50] [--json]
cobox serve
cobox init [--config PATH] [--force] [--json]
cobox init --cow-image [--image-path PATH] [--mount-path PATH] [--size-gib N] [--config PATH] [--json]
cobox doctor [--config PATH] [--json]
cobox install [--allow-incompatible-migration]
cobox uninstall
cobox-repair
```

`status`, `ls`, `check`, `pause`, `resume`, `jobs`, `fixture ls`, and `events` accept `--json`. `gc` accepts `--json` independently.

`cobox fixture drift --repo PATH --revision REV [--deployment NAME]` reads fixture
provenance JSON from stdin and writes drift JSON to stdout.
`cobox ingestion-identity REVISION [--repo PATH]` writes ingestion identity JSON
to stdout; the repository defaults to the working directory.
`cobox app add REPO_PATH` validates `cobox.yaml` and appends `[apps.<app>]` to the
config file atomically (preserving symlink targets, file permissions and comments
under an advisory file lock), refusing duplicates, `--name` mismatches, invalid
manifests, single-app config conflicts and missing stores.
`cobox app verify REPO_PATH_OR_APP` runs non-destructive checks against `cobox.yaml`,
the adapter executable (or declarative shorthand build contexts, host process commands,
and local Docker image `VOLUME` coverage when `services:` or `processes:` is declared),
`describe` output, declared capability consistency, container prerequisites (`docker`), and
configured store bindings, exiting non-zero on failure. These commands run locally
without contacting the daemon.

`check INSTANCE` calls the deployment's `provider-check` adapter command through
the daemon. Its opaque route details are preserved. The command exits 0 only for
`result: "ok"`; `transient`, `permanent`, `unavailable`, and unknown results exit 1
in both human and JSON output modes. With no routes, the human output prints
the answer's reason. Legacy rows answer `unavailable` (exit 1). Jobs against
them run without the provider gate because cobox never runs an adapter for
legacy rows.
`--retarget-safe --rev TARGET [--repo PATH]` uses the target adapter's read-only
`retarget check`, passing the recorded namespace and database roles; cobox contains no app SQL.
Unknown results refuse the check with a reproduction command. `--strict` and
`--schedule-window` parse for compatibility and refuse the check. The adapter
owns safety policy; the contract exposes only the wait budget.
`--restate-quiet` and `--tilt-port` remain aliases for `--retarget-safe` and
`--supervisor-port`.

## Revisions

`deploy`, `fixture build` and `fixture ensure` given `--source` or `--checkout` resolve
`--rev` in that checkout with Git's own order. Without one, `--rev` names a ref of the
app [`repository`](#general)'s `origin`, never one of the repository's own branches
([ADR 0024](adr/0024-cobox-reads-an-app-at-a-revision.md#amendment-an-explicit-revision-means-origins-ref)):

| `--rev` | Resolves to | Asks `origin` |
|---|---|---|
| `X` | `origin`'s `refs/heads/X` or `refs/tags/X` | `ls-remote`, then fetches that one ref |
| `refs/heads/X`, `refs/tags/X` | that ref of `origin` | as above |
| `origin/X`, `refs/remotes/origin/X` | the remote-tracking ref as last fetched | no |
| a full SHA | that commit, once a branch or tag of `origin` reaches it | `ls-remote` of branches and tags; fetches the commit, or tips the repository lacks, as objects only |
| an all-hex name | `origin`'s branch or tag of that name, else the one local commit with that prefix, checked as a full SHA | as the name, then as the SHA |
| `HEAD` | the repository's [current revision](app-contract.md#where-it-runs) | no |
| any of these with `~N` or `^N` | that ancestor of the resolved commit | as the name |

A branch is fetched into `refs/remotes/origin/X` and a tag's commit into the object
store; no local branch or tag is created or moved. Refusals carry the blocker code
`revision_refused` and come before any deployment, job or lease. Each next step
completes the request's own command, shown here for `deploy --fork`:

- `origin has no branch or tag X`, adding the commit of a local branch `X` that is not
  pushed; next: `git push origin X`, or `cobox deploy --fork --source <checkout> --rev X`.
- `origin has refs/heads/X at <sha>, refs/tags/X at <sha>`; next:
  `cobox deploy --fork --rev refs/heads/X`, or `... --rev refs/tags/X`.
- `X names origin's refs/heads/X at <sha> and the commit <sha>` for an all-hex `X`;
  next: `cobox deploy --fork --rev refs/heads/X`, or `... --rev <full sha>`. Several
  commits with one prefix are refused the same way. An all-hex name that matches
  nothing says it may be a commit not yet fetched, which cobox fetches by its full SHA.
- `commit <sha> is not on origin`, including a commit the repository holds that no
  branch or tag of `origin` reaches; next: `git push origin <sha>:refs/heads/<branch>`,
  then `cobox deploy --fork --rev <sha>`, or `... --source <checkout> --rev <sha>`.
- `the app repository has no origin/X: it was never fetched`; next:
  `cobox deploy --fork --rev X`.
- `could not ask origin for X: <error>`, after retrying transient failures within one
  deadline that keeps the refusal inside the CLI's timeout; next:
  `cobox deploy --fork --rev origin/X` when that branch was fetched, or
  `... --source <checkout> --rev X`.
- A name that is no branch, tag or commit; next: `cobox deploy --fork --rev <revision>`.

Names in next commands are shell-quoted.

The response's `pinned_revision` holds `requested` (the name as given), `ref` (the
full ref, `null` for a SHA), `commit` and `notice`. `notice` is set when the
repository's local branch `X` differs from what cobox read; the CLI prints it to
stderr. The commit is the request's target revision from then on, recorded with the
requested name in the attempt.

## Commands

`cobox --version` prints one line with the installed cobox package version and
the installed Git commit from `direct_url.json`, then exits 0 without loading
user configuration or contacting the daemon. Editable and unpinned installations
print `commit unknown (...)` with a reason. Unavailable package metadata prints
`unknown` in place of the version.

`cobox init [--config PATH] [--force] [--json]` inspects host hardware (logical CPUs and total RAM) and runtimes (`git`, `systemd --user`, `loginctl` linger, `docker`, `podman`, `kubectl`) and writes a minimal starter `config.toml` requiring zero apps. It refuses to overwrite an existing file unless `--force` is passed, exiting 1 with a `next:` command.

`cobox init --cow-image [--image-path PATH] [--mount-path PATH] [--size-gib N] [--config PATH] [--json]` prints an offline, read-only bootstrap plan (without creating files or calling `sudo`) for a bounded sparse Btrfs loopback image, systemd `.mount` unit (`Options=loop,user_subvol_rm_allowed,discard=async,noatime`, `Before=docker.service`), weekly `fstrim` timer, `chown`, and `[storage]` config snippet.

`cobox doctor [--config PATH] [--json]` performs a read-only check of host hardware, `config.toml`, `fork_tool` prerequisites, `systemd --user`, linger, configured apps, Kubernetes (only when `kubernetes = true`), Docker bridge address pools (only when a configured app uses `runtime: container`), configured stores, CoW volume storage (`storage` reports `ok` as unused when `[storage]` is at defaults and no configured app declares `volumes:` or a custom `adapter:`; otherwise inspects `[storage].cow_root`, failing on OverlayFS or Btrfs without `user_subvol_rm_allowed` and warning on non-CoW storage with `cobox init --cow-image`), and daemon reachability. Each check reports `ok`, `warn`, or `fail` with a `next:` command when action is needed; the command exits 1 when any check fails and 0 otherwise.

`register` records an existing deployment and checks every described port against
other recorded deployments. Its listening ports belong to the stack being
registered; deploy additionally checks host listeners before starting a stack.
The owner defaults to `COBOX_OWNER`, then `USER`, then `unknown`.

`--ttl` sets the duration of a claim, including the initial claim from `deploy`; it does not set deployment lifetime. A healthy deployment stays warm when its last lease expires or is released, and may pause for pressure after `gc_grace`. Hold a live lease to keep it running. `lease` prints the new lease ID. `heartbeat` renews from the heartbeat time with the lease's current TTL unless `--ttl` supplies a new one. `release --instance` releases the newest active matching lease; `--all` releases every active match.

`forget` accepts registered, legacy or missing-checkout rows once the namespace
is absent and no live lease remains. A legacy row with no recorded namespace
can also be forgotten after its live leases end. Protected rows cannot be
forgotten. Forget removes only the row, never data. Uncovered interrupted
[fork intents](#scheduled-gc) follow the recovery rule below, with or without a
live row. A recoverable stamped fork refuses forget with next command `cobox gc`.
Otherwise forget drops only the intent after a person checks it. It leaves the
row, its leases and data untouched, including when its checkout is missing or
unreadable. No lease release or row forget is needed to drop that intent.
Covered intents retain the row's usual forget checks. Forget refuses while the
caller, recorded fork tool or its process group can still complete the call.

`run` uses the current directory unless `--cwd` is set. Without `--detach`, it
streams the durable log and exits with the job's status. With `--detach`, it
prints the job ID after submission. Plain `job show` includes the recorded error
and its next command. `cancel` records the [requester](#environment) in
`job.cancel_requested` before cancelling the job. Once a deployment has reached
readiness, its running supervisor cannot be cancelled on a protected deployment
(even by its owner), and on an unprotected deployment only its owner can cancel
it. That job must be
detached and its unit must match the deployment's recorded unit. Another owner's
live lease or any other queued, launching or running job bound to the deployment
blocks cancellation. A refusal names protection, the owner or holders and points to
`cobox show INSTANCE`. A requested stop of an unprotected serving supervisor
starts the `retention.supervisor_recovery` cleanup hold.

Jobs run with cobox's installed unit `PATH` (recorded by `cobox install`) and do
not inherit the caller's shell environment, even when `cobox run` is submitted
from a pinned development shell. Repeat `--env KEY` to forward a caller variable
or `--env KEY=VALUE` to set an explicit value (including `--env PATH` to override
cobox's baseline `PATH` for shell-only tools). An unset caller variable is refused
with a command to supply its value. Jobs otherwise use the systemd user manager's
environment, the daemon's baseline `PATH`, and cobox's [pinned kubeconfig](#general).

An exit status of `127` without an explicit `PATH`, when the job wrapper recorded
that its command did not resolve on cobox's installed `PATH`, records the cobox
reason code `job_environment_missing_path`, explains the caller environment
boundary and gives a retry command forwarding `PATH` and `HOME`. cobox does not
change the job's environment. A resolved command that exits `127` keeps
`command_exit`, including when a command inside its shell script is missing.

For an application that uses devenv, forward `PATH` and `HOME` and enter the
checkout's pinned environment inside the admitted job:

```sh
cobox run --class eval --cwd "$PWD" --env PATH --env HOME \
  -- devenv shell -- uv --version
```

Run this from the application checkout and replace `uv --version` with the eval
command. The inner shell selects the checkout's pinned tools; bare `uv` picks up
an unpinned version from the forwarded `PATH`. Pass other required variables with
additional `--env` flags.

`admit` queues startup admission for a caller-started deployment. It returns
when the job runs and its hold worker has loaded configuration and pinned its
Kubernetes context. Configuration failures fail the job and are printed to the
caller; admission failures exit non-zero. The hold ends at startup availability,
caller exit or timeout. With a recorded namespace, startup availability requires
every Deployment there to be available in its current generation, with all desired
replicas updated, and at least one desired replica in the namespace. It also
requires a fresh rollout: a Deployment's newest ReplicaSet was created at or after
the hold began, or a Deployment's generation rose above the first observation,
or a new Deployment appeared. A contract row can also release the hold when it
is `ready`, was seen at or after the hold began and has a live supervisor PID.
Legacy rows cannot use this recorded-readiness signal. An unknown adapter state,
a paused, stopping, retained or gone row, or a failed destroy keeps the hold.
Without a namespace, a freshly discovered external supervisor must stay alive for
10 minutes. These signals change neither readiness nor leases and never call
adapter `ready`. A cobox-managed deployment already has its own build job.

`deploy --checkout PATH` uses a clean caller-owned checkout. `--fork` runs the
configured fork tool with the manifest's app and instance. cobox validates
`cobox.yaml` at the requested revision before any fork, clone, job or plan,
checks out the revision, copies secrets if absent, and runs `describe` there.
Every declared host port is checked against recorded deployments and listening
host ports, then the complete set is reserved through the box before a start. The build job runs `start`; `ready` supplies state and build facts.
cobox never removes a caller-owned checkout. A checkout serves one live
deployment at a time: a deploy whose checkout another non-gone deployment
records, including one still starting, is refused before cobox records a new
deployment or changes a checkout, naming that deployment and `--fork` or a
separate checkout as the next step. The check and the claim are one ledger transaction, so concurrent
deploys from one checkout cannot both start.

### Start readiness

`[readiness].ceiling` bounds an admitted start until ready. `[readiness].no_progress`
bounds time after the first non-null `progress`, excluding outside waits. Both use
cobox's duration syntax; their starting values live in
[defaults.toml](../src/cobox/defaults.toml). Workers read them at startup.

The ceiling runs from admission, including unit launch; cobox's queue counts toward
neither clock. Only a marker unseen earlier in this start resets no-progress.
Without progress claims, only the ceiling applies. Each readable `waiting` claim
pauses no-progress until the next poll, which must renew it. Unknown answers
reset and pause nothing. No-progress fires only on a readable answer; the ceiling
always applies. Resume starts its ceiling after scaling, when its readiness wait
begins, and its no-progress deadline from the first non-null `progress` after that.
A retained fixture build starts its ceiling when it waits after rescaling.
Readiness ends both clocks; retarget apply and `cobox admit` use their own contracts.
See [ADR 0013](adr/0013-starts-fail-on-lack-of-progress-not-elapsed-time.md).

cobox evaluates clocks between adapter calls. After `retry`, it records the result
and reads `ready` once before acting on an expired clock. A ready answer succeeds.
Permanent stalls and exhausted [stall retries](app-contract.md#retry) also fail the
start. `deployment.retry` records attempt, reason and retried steps or unknown error.

Failure stops the owned start job with systemd termination grace, recording
`job.stopping` before signalling it. Deploy and fresh fixture build stop the
start unit; retained fixture build stops its build job. Resume has no job to stop
and keeps its pause snapshot and scaled workloads. Stops check ownership at the
effect. cobox leaves the fork, namespace and log, calls no app `stop` and drops
nothing. A fixture build's own retain-or-destroy cleanup is the exception.
Failed starts never requeue automatically; preempted starts get fresh clocks at
readmission. Stop failures record their refusal and inspection command.

Deployment JSON carries `waiting`, the adapter's `readiness_reason` and a separate
`readiness_failure` verdict. Lifecycle claim notes stay in `notes`.
Failures name the reason, next command and, for unknown answers, when they became
unknown. A ceiling failure during unknown readiness keeps the deployment's state
and adapter-unknown note. Once answers recover, that failed start becomes
`degraded`, emits `deployment.degraded` and releases its leases. Discovery
preserves the verdict; an explicit new start or successful lifecycle recovery
clears it. If the readiness worker dies, unfinished work can still become ready
until the ceiling from the start job's durable admission time, whether answers
are readable or unknown. Unknown polls before the ceiling record no failure when
a start job exists. A dead worker with no start job records a verdict even while
answers are unknown, without stopping anything. Any readable answer clears that
verdict; a ready answer can complete the deployment. A ready answer also clears a verdict
recorded after a running start job released its slot, including a nested fixture
start. A terminal supervisor keeps its verdict and requires explicit recovery.
The ceiling still ends the client wait for a `starting` row after its slot was
released during fixture attachment, but keeps the row recoverable with its leases
and leaves the serving supervisor running, including when the ceiling poll is
readable. Unfinished answers keep the verdict without repeating its failure event.
The verdict closes the attempt as failed. Later readiness preserves that outcome
and its time receipt, and may append a [recovery witness](improvement-targets.md#guardrails-and-drivers).
A subsequent request records the success. A `degraded` row with a
released slot has finished startup; reconciliation leaves its serving supervisor
running through readiness blips.
Reconciliation cancels a queued start before it can be admitted and retries a
failed start's refused stop while preserving its recorded reason. A stop during
unit launch waits for launch to finish before reconciliation retries it.
A fresh fixture build's job is the readiness worker for its nested start.
Promotion of a running deployment reports a failed wait without recording a start
failure on that deployment.

`cobox deploy` has no start deadline of its own. A ready deployment missing its
requested revision gets a short grace to report it before the client fails.
It waits for the daemon's verdict, printing
changes to reason and `waiting` on stderr, including with `--json`. `cobox ls` and
`cobox status` show `waiting`; `notes` holds the reason. Changing reasons produce
deduplicated `deployment.readiness_wait` events. Failures produce
`deployment.readiness_failed` and return a non-zero deploy exit status.

Client interruptions follow the [lifecycle wait behavior](#lifecycle-workers).

Without `--instance`, deploy tries share, resume and [retarget](#retarget) before
creating a deployment. Matching requires revision, fixture and build mode, plus
`configuration_default` true. Fixture reuse also requires its target receipt.
Without a fixture, a named existing instance goes straight to retarget under the
same protection and admission gates; it does not share or resume. A missing
instance deploys fresh. With `--checkout`, an existing named deployment whose
checkout is not recorded as a cobox-created fork reports `caller_checkout`.
Supplied checkouts cannot advance in place through deploy;
use a fresh instance with `--fork --source PATH --rev REVISION`. A fixed instance
name requires explicit teardown before redeployment. `destroy --keep-data`
keeps adapter-defined data, not the namespace and its volumes; it is not an
in-place revision update.

`adopt INSTANCE` claims a non-legacy, non-gone deployment with an existing
checkout and an unstamped namespace, or retries this daemon's matching stamp.
It mints a missing `uid`, labels the namespace without overwriting foreign
labels, writes the fork marker, stamps unstamped recorded clone databases and
cobox fixture collections, and sets `kind=cobox`. It keeps `fork_created`.
Unstamped units can stop only when recorded in this daemon's ledger; deployment
units also require a matching deployment anchor. A job record alone is insufficient:
the unit's command or output properties must match the job's recorded log or exit
path, and that path must be under this daemon's `state_dir`. Otherwise cobox
refuses with a reason and inspection command.
A takeover's recorded predecessor is accepted only with that row's incarnation
and a matching re-stamped anchor; other foreign unit stamps refuse.
A non-box daemon adopts only names with its own `<id>-` prefix.
Foreign or unreadable stamps refuse. It records `deployment.adopted`.

`destroy` records the [requester](#environment) in `deployment.destroy_requested`,
then checks the deployment anchor and stops the stamped supervisor. A
hand-started stack must first be adopted. Process teardown verifies the recorded
command, signals through a pidfd and waits, escalating to SIGKILL. Missing command
evidence requires fresh discovery. cobox detaches stamped fixture collections,
then calls `stop` in the recorded checkout. `--keep-data` is passed through.
Warnings are recorded. Protection and legacy handling apply before any effect.
Teardown failure on a live row keeps the fork and leases and records `degraded`
with a destroy-failed reason; reconciliation preserves that state until teardown
is retried. Preflight refusals leave the row unchanged. A missing checkout on a live
row requires manual teardown, then `cobox forget`. A deploy that failed before
`describe` has no namespace and no adapter resources; `destroy` stops its stamped
units, drops its recorded clones, deletes a namespace it recorded and stamped,
removes its own fork or fork marker, and marks it gone, so the name is reusable.
A checkout marker naming another deployment is left in place. Such a deploy that
is still `starting` refuses destroy until its deploy finishes or fails. Other
lifecycle calls on it refuse and name `cobox destroy`, or name protection or
unknown adapter answers when those block destroy too. Unknown-answer refusals
name `cobox events` to inspect the failed adapter command; destroy refuses before
scheduling a worker. Destroy keeps clone databases when the row or the request
keeps data. On a `gone` row, `destroy` removes
recorded stamped leftovers through the same checked effects, even without a checkout. An existing
cobox-created fork runs the app's `stop` before removal. Protected, pinned and
legacy gone rows refuse removal. Gone rows stay gone after a reclaim failure.
When no recorded resources remain to remove, destroy is a no-op. An unavailable
data source blocks destroy only when the row records data that might remain there.
Collection inspection failures block only for targets referenced by the row's
Qdrant aliases or fixture manifest. Matching collection stamps still identify
leftovers when the row has no Qdrant declaration. Unrelated forks do not block destroy.
Kept data remains kept.

A failed app `stop` reports incomplete cleanup and names `cobox destroy INSTANCE`
as the retry, including `--keep-data` when requested. The failed operation keeps
the checkout and leases for retry; a gone row stays gone if reclaim fails.
A failed fixture detach reports the same cleanup reason and destroy retry.
Automatic cleanup retries recorded failures with exponential backoff. Only a
recorded stop failure for the current incarnation permits GC past unknown stop
evidence; other unknown sources still block GC. Gone-fork reclaim uses the same
backoff. Explicit destroy retries immediately. A successful stop clears its own
unknown evidence, and successful cleanup resets the retry history.
The [stop contract](app-contract.md#stop) requires the app to retain its own retry
prerequisites and report cleanup failures through its exit status.

`gc --dry-run` reports candidates, reclaim evidence and unclaimed resources under
[scheduled GC](#scheduled-gc). Collection rechecks claims under the deployment lock
before normal destroy.
The adapter owns its teardown; cobox reclaims stamped leftovers independently.
cobox performs no name-pattern orphan sweeps. Compatibility orphan fields remain
empty.

`fixture ensure` reports the chosen ready fixture, drift and blockers and never
schedules work. Without `--rev` it reads `--source`'s `HEAD`, or with no `--source` the
app repository's current revision; a `--rev` resolves as in [Revisions](#revisions). `deploy --recipe` selects a reusable corpus fixture by recipe and inputs;
`deploy --fixture` pins one. Both follow share, resume, retarget, attach without
ingestion. Suites that set up data per trial use `deploy` without `--recipe`;
their harness owns trial setup. An adapter's explicit
[no-state answer](app-contract.md#fixture-recipe) refuses selection before any
job, lease or deployment, with `recipe_has_no_fixture` and
`evidence.next_command`. Deploy's command preserves the requested deployment
options and omits `--recipe` and `--dry-run`. Genuinely unavailable contracts
retain `app_contract_unavailable`.
Blocked requests return HTTP 409 with structured `detail` and CLI
exit 3. See [reuse decisions](fixtures.md#reuse-decisions-and-blocked-results).

Inputs blockers preserve the envelope and existing blocker meanings:

| Code | Meaning and evidence |
|---|---|
| `inputs_unavailable` | Target recipe inputs unknown; every reuse rung blocked. Reason, `stderr_tail` and `repro` identify the failed inspection. |
| `inputs_changed` | No ready candidate matches target inputs. Evidence includes `fixture_id`, `fixture_inputs`, `fixture_inputs_summary`, `target_inputs`, `target_inputs_summary` and `build_command`; matching pending work includes its fixture and job. |
| `evidence_missing` | A candidate's stored inputs cannot be backfilled, or compatibility evidence is absent. Inputs failures include `fixture_id` and `repro`. |

Fixture JSON exposes nullable `inputs` and `inputs_summary`. The `fixture_drift`
object exposes `fixture_inputs`, `fixture_inputs_summary`, `target_inputs`,
`target_inputs_summary` and nullable boolean `inputs_match`. Its `summary` always
states the comparison, including why inputs were not compared. See
[drift](fixtures.md#drift-in-evaluation-runs).

`fixture build` explicitly admits an ingestion job. When a ready fixture with matching
recipe, ingestion identity, inputs and stores already passes cobox's artifact, volume and
store checks and the target adapter's `fixture check` (and is not shadowed by a newer
incompatible fixture with matching inputs), `fixture build` reuses it without ingesting.
Incompatible ready fixtures (such as `migration_not_forward`) are skipped and a new build is
scheduled. Pass `--fresh` (HTTP `POST /api/fixtures/build` with `fresh: true`, defaulting
to `false`) to force a new build even when a compatible ready fixture exists. In-flight
builds are shared only when their migrations tree matches the target; differing migrations
trees refuse with the running job id. The opaque app recipe sets
operation timeouts. cobox calls setup, deploy, provider-check, prepare, verify,
freeze, evidence, capture and stop in the [contract's order](app-contract.md).
The worker writes timestamped stage headers and live redacted adapter stderr to
the job log, readable with `cobox job logs JOB_ID` during and after the build.
Templates are recorded by role; the old template fields remain readable.
Manual recipes capture `[fixture_sources]` online without preparing or stopping
the source. First-attach verification is deferred for captures.

`fixture resume` continues a claimed, unexpired retained build, preserving its
artifacts. Repeat `--prepare-arg=VALUE` to pass app-owned overrides; the retry
flag is also passed through. Each invocation records its job, times and overrides
in `prepare-provenance.json`. `fixture discard` destroys the retained build,
skipping teardown when the deployment is already gone;
`fixture rm` removes only recorded templates and artifacts with no live references.
See [retained builds](fixtures.md#retained-builds).

`fixture verify INSTANCE` repeats the app and cobox attachment checks and recipe
verification. Unknown check or verify answers never create a receipt. Deployment
JSON preserves `fixture_verification` and `fixture_verification_reason`; readiness
alone cannot clear pending or failed fixture checks. See
[verification](fixtures.md#attach-time-verification-and-receipts).

`install` writes the packaged daemon, GC and update units to
`~/.config/systemd/user`, reloads the user manager, and enables and starts
`cobox.service`, `cobox-gc.timer` and `cobox-update.timer`. Pass
`--allow-incompatible-migration` to confirm a one-way ledger upgrade when the
target release raises `minimum_reader_version` above the confirmed release's
schema (backs up `cobox.db` under `<state_dir>/backups/`, enforces live-worker
compatibility, retires the unreadable `previous` pointer, and does not attempt
an automatic rollback after migration; see
[installing, upgrading and developing](operating.md#installing-upgrading-and-developing)).
An isolated daemon gets its own daemon, socket and GC units but no update units;
reinstalling one disables and removes update units an earlier install left.
`uninstall` disables them and removes their unit files. The units run with the
interpreter of the installation that ran `install`, independent of a checkout.
See [automatic updates](operating.md#automatic-updates) for revision selection,
configuration, uninterrupted job admission, ledger recovery and failed-candidate skips.

### Scheduled GC

`cobox-gc.timer` starts `cobox-gc.service` every day at 07:00 Europe/Amsterdam (`OnCalendar=*-*-* 07:00:00 Europe/Amsterdam`), whatever the machine's own time zone. With `Persistent=true`, a run missed because the machine was off happens once at the next boot. The service runs `cobox gc` without `--dry-run`, with the same `PATH` as `cobox.service`, and is ordered after it. Its output goes to the user journal. It exits non-zero when the daemon does not answer or any destroy fails; systemd retries a failed run twice, two minutes apart, and then leaves the unit failed until the next day.

Deployment deletion follows three rules:

- `namespace_missing`, `checkout_missing`, or `failed_unleased`: the namespace or checkout disappeared, or the deployment is degraded with no active claim.
- `pr_dead_idle`: the recorded PR is merged or closed and time since last use is at least `retention.dead_idle`.
- `paused_unused`: the deployment is paused, and both its completed pause and last use are at least `retention.paused` ago.

Retained fixture build deployments keep their separate `retained_expired` rule when
`expires_at` is reached. Unexpired retained builds survive the other rules.
Ordinary deployment deletion excludes legacy, unknown-adapter, pinned, protected, registered, adopted, starting, stopping,
and already gone deployments. Any unreleased, unexpired lease or queued or running work
job blocks collection, as does a live fixture build. A running detached build job whose
slot was released and whose unit is the deployment's app supervisor serves the deployment
and does not count as work. For an expired retained deployment, its supervisor does
not block cleanup even if startup never released the slot. Paused and healthy detached
cobox deployments follow the same retention rules as attached deployments.
Last use is cobox's `last_used_at`, falling back to creation for older rows. Lease release,
expiry and discovery do not reset it.

Each GC run makes one `gh pr list --state all --limit 10000` call from the configured
repository. It matches the deploy-time PR number first, then the
recorded branch and head commit together. Ambiguous matches authorize no deletion.
It never inspects each deployment's local git state or calls GitHub per deployment.
GC atomically caches observations and their fetch times in `<state_dir>/pr-state.json`.
PRs omitted from a later batch keep their previous observation and original fetch time.
When GitHub fails, GC uses that cache and reports the fallback in output and `gc.pr_state`
events. Missing or invalid cache entries provide no PR deletion grounds. An observation
must have a fetch time before it can select a deployment. Other deletion rules still apply.

Collection uses the normal destroy path without `--keep-data`, stops the recorded unit, removes a checkout only when cobox created it, releases leases, and marks the deployment gone. If the checkout disappeared, collection refuses and names `cobox forget` after manual teardown. Namespace-listing failure disables ordinary deployment deletion for that run and adds an error; other resource sources still report their results. GC records the rule, input timestamps, retention thresholds and PR source in `gc.selected` events and rechecks ledger claims before each destroy.

GC also reclaims leftovers of this daemon's `gone` cobox deployments after
`retention.reclaim_grace`. A row needs an incarnation uid and a supported app
contract, and must be unpinned, unprotected and without `keep_data`. The latest
deployment state event must be `deployment.gone` for that row's lifetime, paired
with a `deployment.destroyed` receipt carrying the exact uid. The receipt's
timestamp starts the grace period. Missing receipts authorize no reclaim.
Reconciliation records `deployment.missing` with the uid when namespace
disappearance marks a row gone. Those leftovers appear in
`unclaimed` with next `cobox destroy INSTANCE`; namespace absence is not a tombstone.
Each namespace, recorded or provisional database, stamped Qdrant collection and
cobox-created fork needs this daemon's stamp with the row's exact uid. Fork markers
must also match the instance. GC calls the app's `stop` in the fork after checking
its anchors, then removes it through the destroy path. Each effect checks its
stamp and rechecks the gone incarnation under the deployment lock.

The result's `reclaim` entries contain `instance`, `resource` and `evidence`.
Dry runs list the same proposed effects without taking deployment locks, executing
them or writing GC events or ownership refusals to the ledger. Completed resource
reclaims emit `gc.reclaimed`; failures emit `gc.failed` and appear in `errors`. Unchanged
GC refusals and failures emit no repeated events. Human lifecycle requests record
every ownership refusal.

Every result includes read-only `unclaimed` entries with `kind`, `name`, `reason`,
`owner`, `cost` and `next`. The report covers legacy and unstamped found stacks,
foreign namespaces and databases, this daemon's stamps on unknown incarnations,
and gone rows' leftovers without reclaim evidence. Kept databases are excluded.
It lists each fork intent whose call ended before cobox recorded or stamped its fork
as kind `fork`, named by instance, with reason `possible fork from an interrupted
deploy of INSTANCE`. A live row whose creation stamp or cobox marker proves it
owns the fork for the same app and tool covers earlier interrupted calls only when
the intent's recorded path or the tool's lookup links that fork to the row's checkout.
An unknown path requires a successful lookup before coverage; an unavailable tool
keeps the intent. A row on another checkout does not block recovery of the fork.
`--checkout` onto a fork linked to an open intent by its recorded path or either
ownership marker refuses before creating a row and names `cobox gc`, then a
`--fork` retry. An interrupted, uncovered intent uses one recovery rule:

- **Recoverable:** lookup finds a fork with a matching creation stamp, verified
  at the checkout, and no live row of any instance uses that path. This includes
  a protected instance name: an unused checkout holds no retained corpus.
  GC reclaims it through the checked fork-removal effect. The report names
  `cobox gc`, and forget refuses with that next command, including
  when no deployment row remains.
- **Proven unrelated:** lookup succeeds and finds no fork, or finds a fork at a
  known path other than every live row's recorded checkout. An unavailable
  lookup or unknown path is Unknown even when no live row remains.
  The report tells a person to inspect with the tool, remove with the tool only
  after confirming it is waste, then run `cobox forget INSTANCE`.
  Forget drops only the intent.
- **Unknown:** a protected instance's fork is not recoverable, any live row uses
  the fork's path, or unavailable lookup or unknown paths prevent ruling out a live checkout.
  A live row holds the path regardless of its kind or ownership handoff,
  including a degraded checkout retry. GC never removes that fork. The report
  names `cobox show INSTANCE` for the row holding the checkout and no tool
  removal command or `cobox destroy`. When the holding path is unknown, it names
  the candidate live rows, or `cobox ls --json` when none remain.
  It requires comparing checkout paths before any removal. After inspection,
  `cobox forget INSTANCE` drops only the intent, including for a protected instance. The
  deployment, leases and fork remain untouched.

The rule uses recorded paths even when the row's checkout is missing or
unreadable. Neither condition requires lease release or forgetting the row to
clear an uncovered intent. A missing row supplies no lookup or path evidence.
cobox never removes an unstamped fork.

A fork intent is skipped
while its caller, recorded fork tool or its process group can still complete the
call. Once they are gone, GC queries the recorded fork backend for the exact app and
instance (reading `<forks_root>/<app>/<instance>` for `git-worktree`, or running
`TOOL ls --json APP` for an external tool). A matching creation stamp is recorded against the intent's incarnation,
then removed through the ordinary checked fork-removal effect. A valid empty
lookup clears the intent. An unavailable lookup, non-null `error`, unreadable,
missing, foreign or mismatched stamp keeps the intent in every report with its
reason and next command. A name alone never covers an intent.
It also lists PostgreSQL databases outside live deployment and fixture records,
except [service-owned databases](#service-owned-databases), with size, current
connections and any cobox stamp. Connections describe usage and never
authorize deletion. Qdrant inspection reads stamps only and excludes unstamped
collections. Foreign databases stay with their stamped daemon; only unstamped
databases that no ledger row records name a `DROP DATABASE` command after owner
confirmation. Recorded databases name their protection or pin hold and its release
step, or manual teardown for legacy rows.
Each entry names the adoption command or manual action; GC executes
none of those actions. Source failures add errors without hiding other sources.
Unexpected reclaim or reporting failures add errors and leave ordinary deployment
deletion running.
The CLI prints `reclaim`, `unclaimed` and `service_owned` sections; `--json` returns
the result object unchanged.
See [ADR 0009](adr/0009-reclaim-on-evidence-report-the-rest.md) for the authority rule.

GC also discovers foreign stacks for [daemon lease takeover](#daemon-leases).
Discovery reconciliation leaves these stacks outside its ledger. GC reports
planned or completed takeovers in `reclaim`, with `instance`, `resource` and
`evidence`, and records `gc.taken_over` before normal destroy. Per-stack failures
emit `gc.failed` and enter `errors`. `unclaimed` entries contain `kind`, `name`,
`reason`, `owner`, `cost` and `next`. Live lease holders are omitted; foreign
fixtures are reported without takeover. Foreign resources without a lease name
the owning daemon first; manual teardown is suggested only if a non-box owner no
longer exists. Ordinary retention skips predecessor rows.
Validate with the [reclaim runbook](../runbooks/reclaim/runbook.md).

Healthy warm deployments survive lease expiry. `gc_grace` does not control collection. The timer performs no capacity-driven eviction.

Check the schedule and last run, and read the log:

```sh
systemctl --user list-timers cobox-gc.timer
journalctl --user -u cobox-gc
cobox gc --dry-run    # what the next run would remove now
```

Disable the schedule with `systemctl --user disable --now cobox-gc.timer`. `cobox install` re-enables it. To change the time, add a drop-in, which `cobox install` leaves alone:

```sh
systemctl --user edit cobox-gc.timer
# [Timer]
# OnCalendar=
# OnCalendar=*-*-* 05:30:00 Europe/Amsterdam
```

#### Service-owned databases

A service may write this JSON object as its PostgreSQL database comment:

```json
{"service": {"name": "<service short name>", "unit": "<systemd user unit>", "resource": "<database name>"}}
```

`service` must be an object whose `name`, `unit` and `resource` are non-empty
strings, excluding whitespace-only values. Extra fields are ignored. `unit`
allows only letters, digits, `:`, `_`, `.`, `@` and `-`, cannot start with `-`,
and is at most 255 characters. `name` is display text, never compared with an
installed service name. `resource` must equal the database name; a copy under
another name inherits no ownership. The top-level `service` key is a sibling of
`cobox`; reporting and ownership checks follow the `cobox` stamp when present.
Database stamping refuses any comment carrying a top-level `service` key, even
next to `cobox`. Non-JSON comments and JSON without `service` carry no service mark.

For a database with no cobox stamp or deployment or fixture record, GC checks
the named systemd user unit in cobox's user manager. A matching, valid mark and
`LoadState=loaded` put it in `service_owned` instead of `unclaimed`. Activity is
informational. Each distinct unit is checked once per run with a bounded wait.
The list is present in dry and real results, including failed reports, and is
empty when no database qualifies.

Each `service_owned` entry contains `kind` (`database`), database `name`, `service`
(the mark's name), `unit`, `load_state`, `active_state`, `cost` (`size_bytes` and
`connections`), and `next`. The next step says to disable and remove the unit to
release ownership; it contains no drop command. Human output follows `unclaimed:`
with `service_owned:` and lines in this form:

```text
  database <name>: owned by service <svc> (unit <unit>, <load>/<active>; size_bytes=<bytes>, connections=<count>); next: <next>
```

Other marks leave the database in `unclaimed` with the existing reason and drop
next step. The reason appends:

| Mark or unit outcome | Reason suffix |
| --- | --- |
| Unit `not-found` | `marked as owned by service <name>, but its unit <unit> is not installed` |
| Other LoadState | `marked as owned by service <name>, but its unit <unit> has LoadState=<state>` |
| Resource mismatch; unit not checked | `service mark was written for <other>` |
| Malformed mark; unit not checked | `service mark unreadable: <cause>` |
| Unit check fails or times out | `service mark names unit <unit>; unit state unknown: <error>` |

The `owner` is the mark's service name for valid marks and `unknown` for malformed
ones. Unit failures also appear in `errors`. A mark changes reporting only:
real GC acts on neither list's unstamped databases. Valid and malformed service
marks refuse ownership effects and database stamping, including adoption and
takeover, with a next step to leave the database to that service. Stamping checks
for the service key immediately before writing, in the same statement; ordinary non-JSON comments retain
their stamping behavior. See [ADR 0010](adr/0010-other-services-mark-what-they-own.md).

## Shared claims

`PUT /api/jobs/claims/{identity}` creates or returns a holder, and `POST /api/jobs/claims/{identity}/cancel` cancels or tombstones it.
Both take the same immutable intent, including `daemon_id`, `local_job_id`, `generation`, `class`, `owner`, `argv`, `cwd`, and optional `demand`, `demand_source` (`explicit`, `learned`, or `default`) and `priority` (`foreground` or `background`).
The identity is `claim-` followed by SHA-256 of the compact JSON array `[daemon_id,local_job_id,generation]`.
Changed intent or ownership is refused. Older clients omitting `demand` receive the class hardware-relative cold-start default on the box daemon. Live observed cgroup memory is never sent on `PUT /api/jobs/claims/{identity}`; instead, isolated daemons report live active-claim memory via the additive `claim_observed` map on `PUT /api/daemons/{daemon_id}/lease`. A cancel acknowledgement must report a terminal state. `GET /api/version` declares `shared_claim_identity: true`.
Tombstones remain visible in job listings with `claim_tombstone: true`, but do not count as work.
After creation is acknowledged, the isolated daemon observes `GET /api/jobs/{identity}` until its local job leaves `queued`.
Claim support is re-probed after an unavailable route or a bounded interval without support.
The local `shared_claim` ledger table retains generations, immutable parameters, the selected protocol and release acknowledgement. See [shared admission](concepts.md#jobs-and-admission).

## Port reservations

`GET /api/version` declares `port_reservations: true`. A reservation id is
`ports-` followed by the SHA-256 of JSON `[daemon_id, deployment_uid]` for
epoch zero, or `[daemon_id, deployment_uid, epoch]` for later epochs, with sorted keys and Python's default JSON separators. Its immutable claim id is `port-claim-`
followed by the SHA-256 of the complete request serialized the same way. The
request contains `daemon_id`, `deployment_uid`, `instance`, the complete
`ports` map and an optional nonnegative `generation`. Include the generation in
the hash when supplied. A new desired set or an explicit retry of a refused claim
advances the local generation; a restart or transport retry keeps it. These identities are recorded before transmission.

| Route | Meaning |
|---|---|
| `PUT /api/port-reservations/{id}/claims/{operation}` | Atomically reserve or extend the complete set. Changed parameters under one operation refuse. |
| `GET /api/port-reservations/{id}` | Inspect the current reservation and any takeover holder. |
| `POST /api/port-reservations/{id}/cancel` | Release only that daemon/incarnation, or tombstone an absent reservation. |

The optional nonnegative `epoch` distinguishes a revived row's new reservation
identity from its ended reservation, while `generation` distinguishes immutable
claim attempts within that reservation. Epoch zero retains the original identity
format. A caller persists both before sending, including them on cancellation.

Answers contain `id`, `daemon_id`, `deployment_uid`, `instance`, `state` and
`ports`. State is `reserved`, `released` or `moved`. A moved answer includes
`moved_to` and the current `holder`. Repeated old claims observe the current set;
they cannot shrink it or resurrect an ended reservation. A refused operation is
also retained and cannot acquire ports after its caller has observed the refusal.
An HTTP collision refusal carries `Cobox-Port-Refusal: collision`. Other errors,
including an unreachable authority, never trigger automatic name selection.
The local outbox restores the last acknowledged parameters when an extension
refuses, and discards the failed response. A successful or timed-out extension
retains its added ports even when retarget aborts; the deployment's recorded ports
may be an equal-valued subset of that reservation. Cancellation by a former
holder cannot release a takeover holder. No process watcher ends a reservation.

The authority's `port_reservation`, `reserved_port` and `port_claim` tables retain
ended identities. `reserved_port.port` is unique across holders. The local
`port_request` outbox keeps complete parameters, protocol, last answer, error,
first unavailable time and durable release intent. `port_authority` tells workers
which authority to use. Terminal deployment writes capture release in triggers,
including writes from compatible older workers. Network reconciliation occurs
outside admission's lock. A supervisor launch checks the recorded answer again;
unavailable evidence never licenses a launch.

Rollout and discovery seed all non-gone rows. Overlaps emit
`deployment.port_conflict` with the holder and inspection command, without failing
startup. Unclaimed deployment reports include their held `port_reservations`.
Pause retains reservations; resume verifies that its recorded ports are held
before scaling. A verification mismatch retains the refusal without caching a
successful answer. Explicit retries submit a new PUT, and reconciliation retries
refused seeds after their holder releases. Observed stacks get an independent
reservation identity without acquiring a deployment ownership uid. A revived row
uses a fresh reservation epoch; the old identity stays ended. Registration skips
a claim for a gone row and compensates a refused write. Destroy uses local checks
and never needs a reservation claim.

GC reports every foreign reservation whose owner is no longer live. When ADR 0009
proves owner death and successful discovery finds no stack, GC fences a returning
owner and releases the reservation under the lease lock, checking the reservation's
owner again at the effect. Discovery failures and protected or pinned stacks retain
their reservations. Lease evidence stays recorded while a reservation needs
collection. Dry runs report the release without performing it.

One reconciliation pass runs per daemon admission interval. It probes support once,
stops network calls after the first transport failure and skips unchanged outbox
writes. Admission's final launch fence queues compatible older workers' missing
requests and waits for reconciliation. Unknown outcomes wait through shared admission's grace, then
refuse, with release intent retained for later acknowledgment. A valid older
version answer without support permits local checks until that authority upgrades.
A supporting authority losing its declaration never permits a fallback.

## Daemon leases

Shared admission renews daemon leases through `PUT /api/daemons/{daemon_id}/lease`.
The [HTTP contract](#http-interface) lists request fields; `incarnation` is required and
missing, null or empty values return HTTP `422`. The client's random incarnation
persists for the life of its ledger. `--no-shared-admission` opts out of both job
sharing and this lease. After an accepted renewal, startup requires the recorded
holder URL and an accepted renewal there before deployment effects. A transient
renewal failure within an accepted run leaves authority intact; a takeover refusal
revokes it. `cobox gc --dry-run` remains available before renewal is accepted.

Effective expiry is the later of the lease expiry and the receiving process's
start plus the lease TTL. Death proof requires grace after that expiry and a
live receiving process with its recorded start ticks. It also requires a different
boot id, an absent owner PID or different start ticks at that PID. Active service
units stamped by the owner block proof, except supervisors resolved from all its
discovered stacks or unfinished takeover records. cobox gathers process and worker
evidence outside the write transaction and rechecks lease continuity inside it.
Unclaimed resource reports share one proof per foreign daemon per GC run, with the
same supervisor exclusions. Takeover effects require fresh proof.
A recent refused renewal or its live process also blocks proof. Missing protection
or pin information protects every instance; declared protection, pins and kept
data prevent takeover.

GC confirms the stack through its adapter, records it as `kind=cobox` with the
same incarnation and `taken_from_daemon`, and replaces only matching predecessor
stamps. A fork marker's `created` flag supplies `fork_created`; absent means keep
the checkout and remove only its marker after teardown. The supervisor comes from
the discovered PID's cgroup, including its job suffix, and must carry the expected
daemon and incarnation stamps.

GC records the deployment and the taken-over daemon and lease incarnation pair
in one transaction. A renewal accepted first prevents takeover. Once recorded,
that pair always receives HTTP `409` with the takeover timestamp and a request to
start a fresh daemon. A different incarnation can replace the current lease,
without erasing permanent refusals or their process evidence. Pruning removes
long-expired leases only when no unfinished takeover refers to them; it never
removes taken-over pairs. Timer and retention constants live in
[daemon_leases.py](../src/cobox/core/daemon_leases.py).

After recording a takeover, GC checks only its recorded lease incarnation before
resuming, before each stamp swap and before teardown. A refused renewal blocks it
only while its PID, start ticks and boot id still match a running process. Active
units stamped with the predecessor daemon and that deployment uid also block it,
except the row's own supervisor. The current lease, receiver grace and other
incarnations of the same daemon id do not hold up a recorded takeover. Local
protection, pins and kept data still apply.

A live refused process or matching worker records the reason in
`deployment.takeover_abandoned`, leaving the partial takeover `stopping`. Once
that process or worker exits, GC resumes it. `unclaimed.next` names the process
that blocked proof only after verifying its start ticks and boot id. Protection,
pins and kept data name their release step; active workers name their units.
Manual `cobox destroy` requires the same incarnation proof and the owned anchor.
Unavailable evidence waits without discarding the takeover. A takeover row
without lease incarnation evidence is refused, naming the evidence to inspect. A gone row
with the same name can be replaced by the takeover. Units retain their predecessor
stamp, accepted only for that row and incarnation behind the re-stamped anchor.
See [ADR 0009](adr/0009-reclaim-on-evidence-report-the-rest.md).

## SQLite schema

cobox appends migrations under [migrations](../src/cobox/migrations/), with reader
compatibility declared in `compat.toml`. Applied SQL and declarations are
immutable. `daemon_identity` locks the daemon id and records the initial fixture stamp audit.
`job.boot_id` records the boot at admission. Supervisor and readiness observations
are nullable deployment fields. In-flight workers can read and write the ledger, including
workers that run GC; the replacement daemon enforces observation and recovery
retention. The [v1 ledger schema](../src/cobox/migrations/0001_initial_ledger.sql)
includes nullable process and checkout evidence on `fork_intent`. Older workers keep
reading and writing deployment rows; the replacement daemon recovers fork intents
without changing deployment lifecycle or uniqueness. An intent without recorded
tool-process evidence stays reported after its caller dies on the same boot,
because that tool may still finish later. A different boot permits lookup.
`deployment.uid` identifies an incarnation; null means observe-only.
`deployment.taken_from_daemon` records a takeover's predecessor, scoped to that
incarnation. Its internal `taken_from_incarnation` column binds the row to the
predecessor's permanently refused lease. Reusing the instance name clears both.
The [daemon lease tables](../src/cobox/migrations/0001_initial_ledger.sql) store
the holder's liveness evidence and permanent takeover refusals, the receiver's
identity, and the client's lease identity and membership. See the
[daemon lease contract](#daemon-leases) for renewal, retention and effect gates.
`fixture.inputs` and `fixture.inputs_summary` hold the opaque recipe inputs and
human description; null means unrecorded. Pending build uniqueness uses recipe,
ingestion identity, build revision for unknown or unprefixed identities, and
non-null inputs. Older binaries are refused because they select by recipe alone
and share builds without checking inputs. Fixture lifecycle, ownership and GC
states keep their meanings.
`fixture.owner` records the owner id, and `fixture.owner_url` is set only for
borrowed rows. `fixture_borrow` records borrow ids, fixture ids, borrower daemon
ids, creation and expiry. Older readers that ignore these lifecycle and GC gates
are refused. Deployment responses expose generic `databases`, `ports`,
`supervisor_pid`, `supervisor_port` and `supervisor_attached` fields alongside
compatibility aliases (`product_db`, `lash_db`, `tilt_pid`, `tilt_port`,
`tilt_attached` and `control_plane_port`) derived from them during transition.
`app_contract` durably distinguishes legacy deployments. Readers that ignore
legacy protections cannot read this ledger. See [ledger migrations](operating.md#ledger-migrations).

## Improvement targets

`GET /api/improvement-targets` evaluates a required time window on a read-only ledger snapshot under [ADR 0012](adr/0012-development-is-steered-by-measured-goals.md) and [ADR 0026](adr/0026-the-score-counts-what-cobox-caused.md). `[improvements]` in `config.toml` configures qualification thresholds, the explicit `protected_datasets` inventory of irreplaceable datasets (empty by default), `protected_datasets_recorded_at` (the UTC timestamp from which that inventory is verified complete), and optional per-part `coverage_starts`. Production handlers emit retarget/claim contention causes, unchanged-start recovery witnesses, `command_exit` exit codes and `deployment.degraded` events; explicit false-failure verdicts, cross-owner harm attribution, non-cobox disruptions and `scoring_coverage` rows are stored through guarded internal recording APIs. See [improvement targets](improvement-targets.md) for accounting, coverage starts, unknown evidence, qualification settings and orchestrator-supplied claims.

## Attempts and requests

An attempt starts before API input validation. Its server-minted `attempt_id`
appears on success and error responses, including refusals. `Cobox-Attempt-Id`
and `Cobox-Time-Receipt` headers carry the id and receipt on every counted
response. JSON objects also carry `attempt_id` and `time_receipt`; list responses
keep their array shape and add those fields to each item. The headers remain
available for an empty array. `detail` keeps its existing error shape.

The caller asks for an action or outcome on these routes, so each call counts:

| Calls | Actions |
| --- | --- |
| `POST /deployments`, `/deployments/register` | Deploy or register |
| `POST /deployments/{instance}/{lease,adopt,forget,pin,unpin,pause,resume,verify}` | Claim, adopt, forget, pin, pause, resume or verify |
| `DELETE /deployments/{instance}` | Destroy |
| `PUT /deployments/{instance}/prepared-states` | Record prepared state |
| `POST /leases/{id}/release`, `/leases/release` | Release claims |
| `POST /jobs`, `/jobs/{id}/cancel` | Run or cancel a job |
| `POST /fixtures/{build,ensure}`, `/fixtures/{id}/{resume,discard,borrows}` | Build, select, resume, discard or borrow a fixture |
| `DELETE /fixtures/{id}`, `/fixtures/{id}/borrows/{borrow_id}` | Remove a fixture or release a borrow |
| `POST /gc` | Collect resources |

Paths in this table have the `/api` prefix. Dry runs count as planning attempts
and carry `dry_run`; they do not satisfy a deploy request. `fixture ensure`
asks cobox to select a fixture and counts with path `select`.
A shared claim creation counts once and tracks its holder through completion. Repeating the same claim intent reads its row and returns the original receipt without creating an attempt.
Every GET, HEAD and OPTIONS call reads state and does not count.
`POST /deployments/{instance}/provider-check` reads the application's provider
state and does not count. Lease heartbeats and daemon lease renewals maintain
liveness and do not count, including refused heartbeats because they ask for no
outcome. Local CLI installation, update, identity and drift commands do not make deployment or job attempts. Background reconciliation and
admission work belong to their accepted attempt, rather than creating API calls.

`attempt` holds one row per call. A pending row records accepted work; finalization
sets its outcome once. The [record declarations](../src/cobox/migrations/0001_initial_ledger.sql)
name its fields. Results retain instance incarnation, fixture identity and inputs,
target shape, configuration fingerprint, verification, drift summary, lease and
work ids, rather than copying deployment or job payloads. `attempt_job` links
accepted jobs in the transaction creating them. Lifecycle and deploy claims
likewise link before launch. These records have no cascading resource foreign
keys, so forget, destroy, fixture removal and GC retain attempt history.

Paths use cobox's action vocabulary: `share`, `resume`, `retarget`, `attach`,
`fresh`, `build`, `capture`, `select`, `run`, `register`, `lease`, `release`,
`adopt`, `forget`, `pin`, `unpin`, `pause`, `verify`, `destroy`,
`discard`, `remove`, `borrow`, `prepared-state` and `gc`. A refusal before accepted
work uses `refused`, including port collisions after a provisional claim; a
failure after acceptance keeps the chosen path. Final outcomes are `succeeded`, `refused`, `failed`, `cancelled` or `interrupted`.
Failure fields keep an available blocker code, its cobox or adapter source, reason and next command.
Nullable `reason_fallback` and `next_command_fallback` record whether each text
field came from fallback guidance; null preserves unknown provenance. Confirmed
protected-data or ownership verdicts live in `guardrail_incident`, independently
of resource cleanup. See [improvement targets](improvement-targets.md). Deploy
failures use the readiness verdict before lifecycle notes. When a deploy raises a
cobox refusal in the worker, the attempt records the refusal's command even if
cleanup removed the deployment. Worker failures recorded as job errors preserve
the reason's next command, including `cobox fixture resume ID` for retained
builds, and otherwise suggest `cobox job show ID`. Stop-failure detail stays in
the reason and is excluded from the next command. A stopped job's attempt
is `cancelled` only for cancellation by request; other stops are `failed`. Codes
without a stable source remain null, including input validation, unhandled errors
and lost in-process calls. Plain job exit statuses use `command_exit`.
Reasons are bounded summaries; next commands retain their complete arguments.
Adapter stderr and raw answers stay in their
existing stores. Recording writes use a bounded, ordered in-memory queue and
one background writer per ledger in each process. The writer uses the ledger's
normal busy timeout and retries lock contention without delaying the action. Claims seed and link
attempts in their own transaction even when the queued begin has not committed.
Shutdown drains the queue within a bound. Queue overflow logs the cumulative
number of dropped writes and marks affected timing incomplete where a row can
be updated. A process crash can lose queued evidence; recovery closes a lost
in-process outcome as `interrupted`.

Response decoration waits off the event loop for a bounded writer snapshot.
Recording errors never fail the action. If the snapshot is still queued when
the wait expires, the response retains its minted id and labels the receipt
`pending`. A saved receipt for active work reports `so far`; the attempt read
returns the final receipt after recording catches up.

`GET /api/attempts/{attempt_id}` returns pending or final evidence and the time
receipt. The read waits a bounded time for queued writes before looking up the id, then
returns saved evidence when available. A missing row returns HTTP 503 when recording
is still queued; retry the read. A missing row after recording catches up returns
HTTP 404. Settlement failures return the saved record.
Recovery runs independently of discovery and processes pending records in batches,
only while the writer queue is below its recovery limit. An attempt has at most
one queued settlement, leaving capacity for action recording.
The daemon closes accepted attempts from the same job, lifecycle and
deployment claims it already recovers. Unresolved worker outcomes keep their
attempts open. A live deploy worker records its own completion after closing its
adapter clock and finishing verification; a ready observation alone does not
finalize its attempt. A recorded readiness failure can still end the attempt.
Deployments with unknown adapter state or an unresolved starting or
stopping state stay open until discovery resolves them, unless a linked worker or
lifecycle operation supplies a durable terminal outcome, or a readiness verdict
has a terminal start job whose startup slot was never released. Verdicts that can
clear because no start job exists or its slot was released keep waiting for
readable recovery. A `gone` deployment cannot remain
open because of unknown adapter state. A removed deploy claim closes as
`interrupted` after the response or recorder death. A retarget's worker outcome survives later
changes to the deployment. An omitted application revision is unverified; a
recorded checkout revision supplies the comparison when available. A dead recorder
without accepted work closes as `interrupted`; its process start ticks and boot
id prevent PID reuse from keeping it open. Final records survive restarts unchanged. The bound attempt context in
[core attempts](../src/cobox/core/attempts.py) supplies the id for timed work and
for step writers keyed by that id.

The **owner-target session rule** derives requests through the `request_attempt`
and `request` views. Only deploy attempts with `dry_run=false` participate.
The target is the canonical source path, resolved revision, requested instance
or automatic placement, fixture pin or recipe, and build mode. A revision that
cannot resolve within a bounded local lookup keeps its requested spelling,
including calls refused before deployment validation. Attempts are ordered by
received time and id within an owner and target. A success ends its group at
completion,
including when an earlier attempt remains in flight. The next arrival after that
completion starts another group; a gap of at least one hour between arrivals also
starts another group. Other owners and targets do not split the group. A group
without success closes after that idle interval and after all its attempts have
finished. Its id is its first attempt's id. Group membership and closure are
derived, including while attempts are concurrent; no request id is stamped on
attempts. Changing the rule requires changing the views, without rewriting facts.

### Attempt detail

`GET /api/attempts/{attempt_id}` includes `steps` and `detail`. Each step names
its scope, start, finish, elapsed seconds, outcome, exception type and parent.
Adapter steps name the subcommand; cobox steps name the workflow function.
Jobs record their queue wait and run intervals, including the long-lived `start` call.
Elapsed intervals can nest or overlap and must not be summed as a time receipt.
A process that dies during a step leaves its finish unset. The
[step limit](../src/cobox/core/details.py) keeps open steps and the earliest completed rows;
consecutive successful readiness and provider polls collapse into one step with a `count`;
`detail.dropped_steps` counts evictions. Step rows contain no output or exception
text. They use the same bounded, ordered background writer as final records.

`GET /api/attempts/{attempt_id}/diagnose` returns capture status, timing, exit
code, truncation, the opaque answer and, for an adapter read from an app's repository,
the `revision` it ran at, separately from the final record.
The [optional adapter command](app-contract.md#diagnose) runs after an application
failure. cobox stops and external stops do not invoke it. Failures completed before
detail recording was installed are not captured. Capture skips a changed deployment
incarnation and uses only the recorded adapter checkout, deployment fork or request
source; it never falls back to the daemon's repository, and runs an app repository's
adapter at the [recorded commit](app-contract.md#diagnose), never from its working
tree; a recorded commit that no longer resolves records `unavailable`. A durable claim
prevents duplicate invocation across processes and restarts. An interrupted capture is
recorded as `interrupted` and is not retried.
Skipped external stops, cobox stops, historical failures and changed incarnations record
`skipped`, a terminal capture status. A NULL source uid is unfenced only when
neither the attempt nor the current deployment shows an incarnation.
Unavailable commands record `unavailable`; failed capture never changes the
failure verdict. Workers leave source information for the daemon, which owns
capture. Capture writes return through the ordered writer.

`GET /api/attempts/{attempt_id}/logs/{job_id}` reads a linked job's bounded log,
with the same `tail` and `since` queries as the job-log route. Missing links return `404`;
expired logs return an empty body. The `jobs` field supplies linked ids.
Jobs write directly to their logs through systemd's `append:` output. cobox keeps
the head and tail within `recording.log_max_bytes`, with a visible cut marker,
punching a sparse hole in the middle without changing the inode, logical length or
append offset. Running jobs are checked by a separate worker on the one-second
recovery loop. Each pass visits at most eight files and stops starting work after
50 milliseconds; file locks never block it. Files rotate by job id, so
more jobs or slow filesystem calls extend the revisit interval. Finished logs and
deploy-worker logs use the thirty-second detail-pruning pass. Active deploy-worker
units keep their logs.

The cap bounds retained data after trimming, with up to two filesystem blocks of
rounding slack. Between trims a log can overshoot by its write rate times the
revisit interval, normally one second for running jobs that fit in a pass.
Scheduling delays and a full batch extend that interval; this is no fixed byte
bound on writes in flight. Unsupported hole punching warns once per file and
leaves the file intact. Log reads remain bounded even then and before maintenance.
Use `cobox job logs ID [--tail N]` to read the bounded log tail once. `--tail`
selects the line count within the byte cap, from `0` to `100000`, default `200`. The byte
limit must leave room for the marker and both ends.

`GET /api/jobs/{id}/log?since=OFFSET` reads retained bytes after a nonnegative
logical byte offset, independent of `tail`. `Cobox-Log-Offset` gives the next
offset, including omitted bytes. While the job is unfinished, the cursor stops
before any incomplete trailing UTF-8 character so the next poll can complete it.
Finished jobs return any invalid or truncated remainder with replacement characters.
`Cobox-Log-Trimmed: true` means the read skipped
bytes and includes a cut marker. Empty or expired logs return no bytes. Without
`since`, the route returns its bounded line tail. `cobox run` follows offsets and
prints only one cut marker. Failed reads preserve its offset. For an older daemon,
it follows unchanged prefixes and stops streaming when the snapshot changes,
printing the command to inspect the log.

`recording.diagnose_max_bytes` bounds each stored diagnose answer and
`recording.diagnose_timeout_seconds` bounds its invocation. These settings and
`recording.detail_retention` live in
[defaults.toml](../src/cobox/defaults.toml) and accept machine overrides.

Detail maintenance runs with attempt recovery. Step events, logs and diagnose
answers expire after `recording.detail_retention` from request closure under the
owner-target session rule. Other actions are singleton requests ending at their
attempt's completion. A pending request keeps its detail. Jobs without attempt
links use their completion timestamp for retention. Retained fixture-build
deployments keep their job logs while retained. Deployment deletion
does not remove detail, and detail expiry does not remove final records or job
links. Running jobs keep their logs until they finish. Late writes cannot recreate
expired detail. Final records survive without a retention limit. Logs and diagnose answers stay on the box and must never be
copied into issues or PRs.

A cobox stop has a `job.stopping` reason before the stop effect, including pause,
destroy and cancellation. Cancelled jobs use `end_reason=stopped_by_cobox`.
A failed stop records `job.stop_failed` so the real exit remains authoritative.
A recovery worker that refuses before it runs `start` records its own stop,
`recovery refused: <reason>`, so its job ends `cancelled` and its deploy attempt
`interrupted`, unless the refusal recorded a readiness failure, which stays `failed`.
Pause preserves its successful serving-job outcome with `end_reason=paused`.
After readiness, a supervisor ending closes its job successfully with
`end_reason=supervisor_stopped` and changes no deployment lifecycle state.
Before readiness, TERM, KILL, INT or HUP, or a vanished unit without an active cobox stop intent,
leaves the job `failed` with `end_reason=stopped_externally`. Exit 137 and
systemd `Result=oom-kill` receive the same class, including when the wrapper
shell survives a killed child. Exit 143 alone remains an application failure
because an app can catch SIGTERM and return that status. The external-stop attempt is
`interrupted` with that reason code. cobox stops of deploy jobs also interrupt
the attempt with their recorded stop reason. Crash signals and plain nonzero
command exits remain application failures. A recorded readiness failure stays
`failed` even when cobox stops its start job. CLI job waits return zero for a
pause, exit `130` for cancellation, and the job's exit status for failure.

Each CLI attempt emits one `Time: cobox …; application …; elapsed …` line with
its id to stderr. JSON mode carries `attempt_id` and `time_receipt` in its output
object; array results use `result` inside that CLI object. Accepted background
work reports `so far`. Waiting CLI commands refresh the receipt from the same
attempt after work ends. Reads do not emit receipts.

All durations are seconds. Queue time is the union of linked jobs' queue and
launch waits, at the ledger job timestamps' resolution. Application time combines
timed adapter calls and application job runtime, with overlaps counted once.
A startup supervisor's runtime ends at slot
release or exit. cobox's fixture and retarget workers contribute their adapter
calls and child startup runtime, rather than their whole worker runtime.
cobox time is the remaining elapsed time, including admission, provisioning,
verification orchestration and observation delays. `adapter_seconds`,
`queue_seconds` and `run_seconds` retain the measured phases; queue time is part
of cobox time. Build and rollout share one runtime phase because the adapter
does not report their boundary. A crash or recording failure inside an adapter
call marks `timing_complete=false`; the receipt names its incomplete timing. When the
opening clock was saved, its interval through closure is attributed to the
application. Otherwise only recorded intervals contribute to application time.
The split is an accounting receipt, not the computed main measure of ADR 0012.

## Retention plan

`cobox gc --plan` and `GET /api/gc/plan` list idle deployments that pressure could
pause, least recently used first. Instance name breaks ties. They read only the
ledger, without discovery, subprocess lookups, events, expiry writes or teardown.
The CLI skips its automatic daemon restart. `--json` returns `read_only`,
`candidates` and `as_of`. The plan is separate from the nightly GC dry run.

Candidates are non-legacy, known-adapter, unprotected `kind=cobox` deployments with no live lease or queued
or running work job. Only ready and degraded deployments appear; starting,
stopping, gone, retained and already paused deployments are excluded. A running
build job with a released slot and the deployment's supervisor unit is a serving
supervisor, so it does not block listing. An unfinished fixture
build still holds its source. Detached deployments can appear.
Pinned deployments remain candidates.

cobox persists `last_used_at` on deploy, lease creation and heartbeat, including
renewal with `--ttl`. `Ledger.touch_last_used` records use for future resume and
retarget paths. Release, expiry and discovery do not count as fresh use.
`idle_seconds` is the time since last use. Reusing a gone instance resets its history.

Each candidate includes `instance`, `state`, `owner`, `last_used_at`,
`idle_seconds`, `branch`, `head_commit`, `pushed` and `pr_number`. cobox records
the deploy fields once after preparing the checkout. `head_commit` is separate
from the app-reported `revision` and discovery's `checkout_revision`. Discovery
preserves the cobox deployment's recorded branch and deploy fields. These fields
also appear in `cobox ls --json` and the deployment list and detail APIs.

For a detached checkout, cobox resolves the requested branch or a branch pointing
at the deployed commit in the source repository. `pushed` means the commit is
reachable from a remote-tracking branch after deploy's fetch. Git lookup failure
leaves it null. cobox resolves a PR with `gh pr list --head` or, without a branch,
by commit. PR lookup failure or no matching PR leaves `pr_number` null and never
fails the deploy. Legacy rows have null head, pushed and PR fields until their
next deploy.

## Deployment pins

`cobox pin INSTANCE` holds a cobox-managed deployment against every GC deletion
rule, including retained-build expiry.
`cobox unpin INSTANCE` clears the hold. Neither command needs a lease or the
deployment owner's identity. Registered and adopted deployments cannot use pins;
pinning a gone deployment is refused. An explicit destroy can still delete a
pinned deployment, and a pin does not block sharing or pause; a pinned deployment cannot retarget.
`protected` keeps its existing restrictions.

The caller defaults to `COBOX_OWNER`, then `USER`, then `unknown`; `--owner`
overrides it. HTTP callers must supply `owner`. Deployment JSON exposes boolean
`pinned` and nullable `pin_changed_by` and `pin_changed_at`, which record the last
pin or unpin. Text `cobox ls` shows these as `PINNED`, `PIN BY` and `PIN AT`.
Each call writes a `deployment.pinned` or `deployment.unpinned` event with the
same timestamp and caller. Pins survive discovery and deployment updates;
reusing a gone instance name starts a new deployment without the previous pin.

New deployment rows default to `pinned=false` with no change metadata. GC rules share `Deployment.gc_deletion_held` and recheck
it before deletion. Pause and the retention plan do not apply this hold.
The [cobox pins runbook](../runbooks/pins/runbook.md) checks the live
CLI, API, GC dry run and pause behavior on scenario-owned instances.

## Ledger transactions

A ledger change that depends on stored state reads and writes under one SQLite
writer lock, whichever cobox process makes it. A pause, resume or retarget claim
committed while discovery reconciles survives that reconciliation, and each lease
release or expiry records one event. The [ledger concurrency runbook](../runbooks/ledger-concurrency/runbook.md)
validates this across a daemon restart.

## Discovery and supervisor attachment

Deployment listings tolerate unstarted requests disappearing during restart cleanup
and return the remaining rows.

Discovery runs `discover` at each app's repository's [current revision](app-contract.md#where-it-runs). New stacks get `describe`
and `ready` in their own checkout before adoption, and are adopted onto their app's
stores; a stack whose app has no entry is not adopted. Known non-legacy stacks are
polled through `ready`; paused rows use recorded values. Unknown discovery skips
only adoption and gone marking for that app's rows, leaving known readiness and job
recovery active. Rows whose app has no entry are never marked gone.
An unknown answer is recorded without teardown or GC, except for a recorded
cleanup failure retried under [destroy commands](#commands).
`adapter.unknown` events include the reason, exit code, reproduction command and
truncated stderr tail, including failures used as safe fallbacks. For inspection
calls without an instance, the subject is the resolved SHA. Repeated
unknown and discovery errors retain only the latest comparison key per subject,
kind and source. Clearing a source, destroying or recreating a row, or pruning
its event clears suppression. Provider results record every check; only repeated
unknown and hold diagnostics are suppressed.
`adapter_unknown_sources` records each unresolved source and its reason without
changing lifecycle `notes`; the singular API fields derive from that map. A known
answer clears only its own source. A clean manifest clears manifest errors;
matching offline `describe` clears describe errors, including on paused and
retained rows. An unreadable rollback HEAD keeps the last recorded revisions
and a checkout unknown; matching HEAD and offline resource names clear it.
Reconciliation leaves `destroy failed` rows degraded and does not move degraded
rows back to starting; a ready observation can recover other degraded rows.
Successful provisioning clears its deploy-unit claim. A starting deployment defers
non-ready observations only while that unit runs or its status is unknown.
Successful discovery marks vanished cobox-owned stacks gone only after their
recorded namespace is absent, including paused rows, releasing their leases;
rediscovery can revive a gone row. Supervisor attachment is observed from systemd as `attached`, `detached` or
`unknown`, independently of lifecycle. `unit_name` records history. A changed job
`boot_id` proves loss; missing or foreign unit metadata proves no attachment and
authorizes no stop. Status and show expose the observation's reason and time,
and the last readable `ready` answer's age. cobox polls readiness before discovery
after a changed boot. A stopped supervisor with live workloads remains observable
through `ready` and a ready, detached deployment stays shareable.
Rows without a described namespace cannot trigger lifecycle calls. A supervisor that stops before readiness fails its start with exit details and
a next deploy command, without automatic requeue; unknown adapter evidence keeps
leases and verification unchanged. Late readiness leaves an unfinished fixture
attach degraded with verification pending; known app readiness releases its
supervisor build slot. Cleanup removes recorded provisional
clones and a cobox-created fork before deleting an undescribed request. Before running
the fork tool, cobox records a fork intent with the app, fork tool, instance, the
incarnation minted before creation and the calling process. A gated child records
its process identity before executing the tool in a private process group, so it
may safely outlive a killed daemon. Timeouts kill the whole group and bound the
output drain. Surviving group members keep the call in flight. Recovery re-reads
process evidence under the deployment lock before acting; tool lookup runs
outside that lock, and dry runs take no lifecycle lock. Fixture builds use the
same intent without requiring a deployment row.
Recording the stamped fork clears only its own incarnation's intent. Calls with
unknown outcomes keep the intent until recovery confirms
absence or removes a matching stamped creation. Cleanup preserves that evidence
when deleting an unstarted row. See [fork recovery](#general) for the tool contract.
When forgetting a deployment row with no recorded namespace, `cobox forget`
requires discovery to confirm absence.
The CLI and page show `databases`, `ports` and fixture `template_databases` maps;
legacy API fields remain readable but adapter answers do not populate their
app-specific role or port copies.
`ingress_url` is the per-host HTTP URL using `app_host` and the port from
`describe.ingress_url`; `shared_ingress_url` preserves that raw adapter URL.
Without both host and port, `ingress_url` uses the
recorded URL or `base_url`.

Startup and reconciliation mark rows legacy only when `cobox.yaml` is missing
or its schema is unsupported; other errors preserve classification and record
unknown adapter state. A supported manifest and successful `describe` promote
legacy rows only when recorded resource names are empty or match the answer;
conflicts preserve the row and record `deployment.contract_conflict`. Each
classification change records `deployment.legacy` or `deployment.promoted` with
its reason; repeated reconciliation of the same classification adds no event.
`cobox adopt` confirms a legacy row's manifest and description under the deployment
lock before deciding whether it can adopt. A failed confirmation returns its reason;
resource conflicts leave the row legacy.
Recorded ports must remain an equal-valued subset; added ports pass collision checks. Paused
rows can promote; stopping and gone rows are skipped. Missing checkouts do not
change classification. Legacy rows stay listed, leaseable, addressable and
counted against capacity. cobox never polls, pauses, resumes, retargets, garbage-collects or stops
legacy deployments. Fixtures and templates are unaffected. Destroy names the
checkout for manual teardown followed by `cobox forget INSTANCE` when
`cobox.yaml` is absent. An unsupported schema refusal names the declared and supported schemas. Older
or missing schemas say `rebase onto main`; newer schemas say `cobox update`.

### Pause

Pause requires an idle, unprotected, non-legacy cobox deployment. cobox records
replicas and CronJob suspension, stops the recorded supervisor and scales only
the recorded namespace. Data remains. StatefulSets that delete PVCs on scale-down
refuse pause. Interrupted pauses retain their snapshot for retry. Protected or
legacy pause and resume refusals each record one `deployment.pause_refused` or
`deployment.resume_refused` event with the reason.

### Resume

Resume restores the recorded workload counts and CronJobs, promotes Qdrant from
the recorded specs and waits on `ready`. Unknown readiness answers retry until the
[start ceiling](#start-readiness). After a readiness failure, the deployment stays `stopping`
with notes `resume requested`, workloads scaled up and the pause snapshot retained.
Run `cobox resume INSTANCE` to repair it. Reuse-ladder
resume requires `configuration_default` true before scaling and after readiness;
explicit resume accepts configuration overrides. Both verify the port reservation before restoring workloads. Missing or failed attachment
evidence requires full fixture verification. Pause and resume share a per-instance lock.

### Supervisor recovery

A deploy naming an existing instance may rerun `start` as admitted build work.
It requires observed detached supervision and a readable not-ready answer, a
stamped retained namespace and cobox-created clean fork at its recorded revision, matching default
configuration, build mode and fixture, completed fixture attachment and the
app's positive [`recover check`](app-contract.md#recover-check) answer. Unknown
refuses. Recovery checks every declared host port before start, retains data,
fixture evidence and ownership, and uses fresh [readiness clocks](#start-readiness).
It never ingests or substitutes another fixture. cobox never reruns `start` on a
protected deployment, even for its owner, including when it records a fixture;
refusals name protection and point to `cobox show INSTANCE`, never `cobox destroy`
or a fresh empty-name deploy. Another owner's live
lease, queued or running job refuses with the holder named; force bypasses none
of these checks.

If the start job ends before recovery succeeds, the worker reads `ready` again.
A ready answer completes recovery and clears its failure verdict, including when
the stack healed while queued. A later lifecycle claim survives the worker's state write.

Unfinished attachment and unsafe or unknown reruns can name a fresh instance
command. cobox suggests `cobox destroy` only to the owner of an unprotected,
unpinned deployment with a ready fixture and observed detachment. Both
`supervisor_attached` and live recorded supervisor units rule out the suggestion.
Every live lease and job counts as a hold, including the owner's, except the
deploy lease identified by the request. A dirty fork, revision mismatch or
`describe` mismatch rules out destroy advice.
Destroy-then-deploy advice also requires a source that teardown will preserve.
A start interrupted by a reboot gets a failure verdict and next deploy command
without requeue.
Recovery points to the reservation authority when it confirms a released
reservation with no current holder. A legacy deployment gets its legacy remedy.

`retention.supervisor_recovery` holds degraded deployments that lost their
supervisor, unprotected deployments whose serving supervisor was stopped by
request, and starts stopped by readiness clocks, from `failed_unleased`
cleanup. Its starting value lives in [defaults.toml](../src/cobox/defaults.toml).
The hold runs from the later of observed loss and degradation, so a stack that
heals and later degrades is held from that degrade. It does not
extend other GC rules or replace leases, pins or data protection. Claiming recovery
clears the previous readiness verdict and records a cleanup hold independently
of that verdict, preserving an existing loss timestamp. The hold survives queued
cancellation, reboot, a heal and an admitted recovery's refusal or failure.
Only an observed attached supervisor clears a loss observation, and not during
recovery, so a recovery's loss ends when its new supervisor is observed after
readiness succeeds. Readiness clears no loss: a stack that heals by itself stays
detached with its original loss time. A unit still waiting to be created,
a start stopped for an application failure, and a recovery worker that refused
before running `start` do not count as supervisor loss. A refused worker hands
`unit_name` back to the supervisor it replaced, with the loss its claim recorded,
even if its own unit was observed attached before it refused.

### Retarget

cobox checks its gates first: non-legacy, unprotected, unpinned, idle, attached
cobox-owned clean fork at its recorded revision, matching fixture and build mode. Each skipped
candidate gets one `deployment.retarget_decision` event with `outcome="skipped"`,
a stable `code` and `reason` for cobox gates; adapter refusals use `outcome="refused"`.
Checkouts not recorded as cobox-created forks use `caller_checkout` before
lease, lifecycle, fixture and build-mode gates, even when attached to a supervisor.
cobox changes revisions in forks it created only. The reason names explicit
teardown through cobox's destroy path and redeployment under the same instance
name, including when cobox cannot safely suggest a destroy command.
Missing fixture collection families use `fixture_collections`; payload-index
additions use `payload_indexes`. Automatic selection skips retargeting a deployment
already at the target revision with `same_revision`: only sharing can reuse it.
An explicitly named instance at its recorded revision shares when ready or uses
[supervisor recovery](#supervisor-recovery) when eligible. A named
instance refused for retarget reports the candidate's refusal code and the
application's reason verbatim, including its command to clear blocking work.
Alternatives include a fresh-instance deploy using the requested fixture and
build mode, and `cobox show` for inspecting the existing instance. cobox only
adds `cobox destroy` under the [supervisor recovery](#supervisor-recovery)
destroy advice rules.
Deploy results include the planning application's answer in `retarget_check`,
including its reason when allowed. The CLI prints that reason too.
Deploy dry runs also record candidate decisions; they schedule no work.
An explicitly named pinned deployment reports a `pinned` blocker when it cannot
be reused without retargeting or replacement. Pins still allow sharing.
Shared and resumed deployments do not emit candidate skip events. Deploy considers
only rows holding the selected fixture, including no fixture.
Detached and unknown supervisors refuse retarget before application mutation.
When not ready, recover at the recorded revision before retargeting. A ready,
detached stack is shared at its revision; changing revision requires a fresh
instance or a safe destroy and deploy.
Caller-supplied checkouts use `caller_checkout` and require a cobox-created fork for recovery.

`retarget check` runs in inspection at the target SHA with the deployment's
recorded namespace and `--database ROLE=NAME` values. Automatic planning passes
`--wait 0`. Named-instance planning uses the same bounded quiet wait as the
admitted build, holding no lease or lock. Deploys that name an instance, including
dry runs, can hold the synchronous HTTP request for up to that quiet wait before
returning a plan or refusal. The admitted build checks again and
rechecks fixture compatibility and payload-index additions. Unknown or negative
answers skip the candidate and allow attachment of the same selected fixture,
unless the instance is named, when cobox refuses with the reason. Payload-index
additions also select attachment, where cobox applies the additions.

The worker claims the row and lease atomically, promotes Qdrant from the answer's
spec, then checks out the target. It re-runs `describe` in the fork and restores
the old revision if namespace, database map, ports or alias prefix changed.
Only then may `retarget apply` run. Its revision and fingerprint must match expectations;
fixture checks run before publishing readiness. Refusals before apply restore
the previous revision and Qdrant placement. Once apply is invoked, failures keep
the target checkout and record its revision as degraded, releasing the lease.
The deployment keeps its data, fixture identity, daemon id and incarnation.
Missing or foreign ownership stamps refuse recovery at the same checks as a
normal retarget.
Ready and degraded deployments can retarget under the same gates, except a
degraded row whose notes start with `destroy failed`. Unknown evidence left only
by `retarget apply` permits a fresh `retarget check`; any other unknown source
refuses recovery. A refusal preserves the previous degraded state and evidence.
An apply answer whose revision and fingerprint match clears its unknown evidence.
Failures before that acceptance keep `retarget apply` unknown evidence. Later
fixture checks, verification or ledger failures leave the row degraded without
adding that unknown source. Successful fixture verification rewrites the target
shape and receipt before publishing readiness.

After a failed or interrupted apply, retry with
`cobox deploy --instance I --rev REV --fixture FIXTURE_ID --fork`, using the
recorded revision or a new revision once the cause is fixed. Omit `--fixture`
when the deployment has none. Alternatively, run `cobox destroy I` and deploy
again. Fixture verification cannot recover a missing or unknown target shape.
While `retarget apply` unknown evidence remains, GC and pressure relief skip the
row. A failed rollback that leaves the fork at an unapplied revision records a
`rollback` unknown that discovery never clears, so only `cobox destroy I` recovers it.

Retarget phases and previous Qdrant placement are durable. Interrupted workers
release their claim and lease: interruption before apply restores the previous
checkout and placement; interruption during apply records the target as degraded
with unknown verification. Active workers keep their claims. See the
[retarget runbook](../runbooks/retarget/runbook.md).

## Lifecycle workers

Destroy, GC, pause, resume and fixture verification run in separate systemd user
units. The daemon records a durable operation and returns after launching its
unit. The CLI polls that operation and prints its recorded result or error.
Accepted lifecycle routes return HTTP `202` with an `operation` envelope;
`GET /api/operations/{id}` reports completion and its result or error.
Deployment reuse also reports an operation when it resumes a paused deployment.
Library callers can execute the lifecycle functions directly.

SIGTERM or SIGINT during an accepted operation or deploy readiness wait prints
that work continues in the daemon, its operation id, action and instance where
available, and the next commands to stderr, then exits with 143 or 130 respectively.
Inspect progress with `cobox show INSTANCE` or `cobox events` (`cobox events` for
GC); repeating a lifecycle request with the same action and options waits on its
active operation again.

Each deployment has one active lifecycle claim; GC has a separate singleton
claim. Repeated requests with the same action and options return the active
operation. Conflicting requests are refused. Unit names and worker file locks
prevent duplicate execution, including recovery of the same operation.
Logs live under `<state_dir>/operations/`.

Daemon restarts leave worker units running. Admission checks durable operations
against their units on each tick, including without queued jobs. An unlaunched
claim is retried. A stopped user-requested worker records an interruption error
for its caller to retry. Interrupted pressure relief retries the same operation;
pause keeps its resource snapshot and Qdrant demotion keeps its original state.
Relief completion and the wait for fresh measurements survive daemon restarts.

Validate with the [lifecycle worker runbook](../runbooks/lifecycle-workers/runbook.md).

## HTTP interface

The status page is `GET /`. JSON endpoints use the `/api` prefix.

[openapi.json](../openapi.json) is the generated HTTP schema; `just check` rejects a missing or stale copy.

| Method and route | Input | Result |
| --- | --- | --- |
| `GET /api/improvement-targets` | `start`, `end`, repeated optional `claimed` cause keys | Machine-readable measures, guardrails, drivers and qualified causes |
| `GET /api/attempts/{id}` | none | Final or pending record, step events and detail metadata |
| `GET /api/attempts/{id}/diagnose` | none | Opaque answer and capture metadata |
| `GET /api/attempts/{id}/logs/{job_id}` | `tail`, optional nonnegative byte offset `since` | Linked job's bounded log |
| `GET /api/version` | none | Code version, source and locked `daemon_id` |
| `GET /api/status` | none | Machine ceilings, usage, `headroom` (usable and effective RAM/CPU), `reservations` (active startup jobs, unmaterialized RAM/CPU totals, queue heads), `classes`, `jobs_slot_holding` and `jobs_serving` counts, held reason, and orphaned proxies. `slots` (projected from `classes`: `null` for enabled, `0` for disabled) and `jobs_running` remain deprecated compatibility fields |
| `GET /api/deployments` | none | All deployments with leases |
| `GET /api/deployments/{instance}` | optional `wait_seconds` (`0..30`, default `0`), `after_state`, `after_version` | One deployment with leases, held state, and prepared states; `Cobox-State-Version` response header supports wait-on-change long polling |
| `GET /api/deployments/{instance}/prepared-states` | none | Deprecated: prepared-state records for one deployment. The eval server now keeps its own and reads this only as a fallback. |
| `PUT /api/deployments/{instance}/prepared-states` | `suite_id`, `materialization_id`, `recipe`, `state_path`, `revision` | Deprecated; the eval server no longer writes here. Created or replaced prepared-state record |
| `GET /api/leases` | none | All leases |
| `GET /api/jobs` | optional `state` query | Jobs with slot release time, slot ownership, admission state, frozen `demand`, `demand_source`, `priority`, and optional `demand_note`, optionally filtered by process state |
| `GET /api/jobs/{id}` | optional `wait_seconds` (`0..30`, default `0`), `after_state`, `after_version` | One job with slot release time, slot ownership, admission state, and frozen demand metadata; `Cobox-State-Version` response header supports wait-on-change long polling |
| `GET /api/jobs/{id}/log` | `tail` lines, default `200`, range `0..100000`; optional nonnegative byte offset `since` | Bounded plain-text log with logical cursor headers for `since` |
| `GET /api/fixtures` | none | Fixture catalog |
| `GET /api/fixtures/{id}` | none | One fixture |
| `POST /api/fixtures/{id}/resume` | optional `prepare_args` string list | Queued resume job and building fixture |
| `POST /api/fixtures/{id}/discard` | none | Destroyed retained deployment |
| `POST /api/fixtures/{id}/borrows` | `borrower`, optional `ttl_s` | HTTP 201 with borrow id, expiry, fixture including owner, and receipts; 404 if missing, 409 if non-ready or not owned here |
| `DELETE /api/fixtures/{id}/borrows/{borrow_id}` | none | Released borrow |
| `GET /api/fixtures/{id}/receipts` | none | Verification receipts for one fixture |
| `GET /api/events` | `limit`, default `50`, range `1..1000`; optional `kind` and `sample_id` | Newest audit events, or retained samples with `kind=resource.sample` |
| `POST /api/deployments/register` | `instance`, `checkout`, optional `owner`, `supervisor_port` (alias `tilt_port`) | Registered deployment |
| `POST /api/deployments/{instance}/lease` | `owner`, optional `ttl`, `purpose` | New lease; TTL defaults to `4h` |
| `POST /api/leases/{id}/release` | none | Released lease |
| `POST /api/leases/release` | `instance`, `owner`, optional `all` | Released matching leases |
| `POST /api/leases/{id}/heartbeat` | optional `ttl` | Renewed lease |
| `POST /api/deployments/{instance}/adopt` | none | Explicitly adopted deployment with `uid` |
| `POST /api/fixtures/{fixture_id}/borrows` | `borrower`, optional `ttl_s` | Expiring attach borrow for a ready owned fixture |
| `DELETE /api/fixtures/{fixture_id}/borrows/{borrow_id}` | `borrower` query | Release only when the caller matches the recorded borrower; mismatches refuse |
| `POST /api/deployments/{instance}/forget` | none | Forgotten registered deployment |
| `POST /api/jobs` | `class`, `argv`, optional `owner`, `cwd`, `env`, `deployment_instance`, `detach`, `demand`, `priority`, `background` | Queued job with frozen demand and priority; HTTP `400` if explicit `demand` exceeds usable box capacity (`total_ram - mem_available_min` or `load1_max`) |
| `POST /api/jobs/{id}/cancel` | optional `requester` query parameter | Cancelled or cancellation-requested job |
| `POST /api/deployments` | `rev`, one of `checkout` or `fork`, optional `instance`, `owner`, `ttl`, `source`, `recipe` or `fixture`, `dry_run`, `demand`, `priority`, `background` | Deployment with lease and drift, or read-only reuse decision; HTTP `400` if explicit `demand` exceeds usable box capacity |
| `POST /api/deployments/{instance}/verify` | none | Accepted lifecycle operation |
| `POST /api/deployments/{instance}/resume` | none | Accepted lifecycle operation; 404 if missing |
| `POST /api/deployments/{instance}/pause` | none | Accepted lifecycle operation; 404 if missing |
| `POST /api/deployments/{instance}/pin` | `owner` | Pinned deployment with caller and timestamp; 409 for registered, adopted or gone deployments |
| `POST /api/deployments/{instance}/unpin` | `owner` | Deployment with its GC deletion hold cleared and caller and timestamp recorded |
| `POST /api/fixtures/build` | `recipe`, `rev`, optional `source`, `instance`, `owner`, `fresh`, `demand`, `priority`, `background` | Queued fixture build or reused compatible ready fixture; HTTP `400` if explicit `demand` exceeds usable box capacity |
| `POST /api/fixtures/ensure` | `recipe`, optional `rev`, `source`, `owner`, `dry_run` | Selected fixture, drift and blockers without placement; HTTP 409 with a structured blocked envelope in `detail` when unavailable |
| `DELETE /api/fixtures/{id}` | none | Removed unused fixture templates and artifacts |
| `DELETE /api/deployments/{instance}` | optional `keep_data` and `requester` query parameters | Accepted lifecycle operation |
| `POST /api/gc` | optional `dry_run` | Accepted lifecycle operation |
| `PUT /api/daemons/{daemon_id}/lease` | `incarnation`, `pid`, `process_start`, `boot_id`, `state_dir`, `protected`, `pinned`, optional `claim_observed` (`{claim_id: {mem_current_bytes, observed_at}}`) | Upserted daemon lease with `renewed_at` and `expires_at`; stores per-daemon live shared-claim memory observations; refuses `box`, the receiver's own id and invalid isolated daemon ids; HTTP `409` if its deployments were taken over |
| `GET /api/operations/{id}` | optional `wait_seconds` (`0..30`, default `0`), `after_state`, `after_version` | Durable lifecycle state, result and error; 404 if missing; `Cobox-State-Version` response header supports wait-on-change long polling |
| `GET /api/gc/plan` | none | Read-only idle candidates in LRU order with recorded deploy fields |

Request and response bodies are JSON except for the job-log response. Error responses use FastAPI's `detail` field.

Cancel and destroy requests without `requester` use the daemon's
[default owner](#environment).

Ownership refusals emit `ownership.refused` where a ledger is available, with the
resource, reason and next step. `fixture.stamp_backfill` records box template
stamp counts. `deployment.adopted` records explicit adoption. Deployment JSON
includes nullable `uid`; fixture JSON includes `owner` and nullable `owner_url`.
`status --json` includes `daemon_id`.
