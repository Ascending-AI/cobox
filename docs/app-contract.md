# App contract

How an application describes itself to cobox. [ADR 0007](adr/0007-applications-describe-themselves-to-cobox.md) records the decision. This page is the interface an application's adapter implements and cobox is built against. Examples use a sample application (`myapp`).

## Short version

- The app ships a small `cobox.yaml` and an optional adapter executable.
- cobox runs `<adapter argv> <subcommand> [flags]` in a stated checkout. Every subcommand except `start` and `diagnose` prints exactly one JSON object on stdout carrying `"schema": 1`.
- Exit 0 means "answered". Any other exit, a timeout, unparseable JSON, a wrong `schema` or a missing required key means **unknown**. cobox never deletes, drops, stops, garbage-collects, unprotects, publishes or reuses anything on the strength of an unknown answer. A recorded failed cleanup can be retried under the [destroy rules](reference.md#commands); the unknown answer itself grants no teardown authority. The [start readiness ceiling](reference.md#start-readiness) can stop cobox's own start job while readiness is unknown.
- Protection lives only in cobox. Nothing in `cobox.yaml` or adapter output can lower it. cobox never calls `stop`, `retarget apply` or `fixture prepare` against a protected deployment.
- One schema number. cobox supports schema 1. Anything else stops the operation before any side effect.

cobox reserves the complete `describe.ports` map before starting. Port names and
numbers remain app-defined; a name prefix does not partition them. Pause keeps
the reservation; resume and recovery verify it. A changed description may only
add ports, through an atomic extension. Recovery exempts surviving listeners only
when the [rerun-safety answer](#recover-check) identifies them on reserved ports.

## 1. cobox.yaml v1

Lives at the repository root as `cobox.yaml`. cobox reads it with `git show <rev>:cobox.yaml` when it has a revision and no checkout yet, and from the working tree for a deployment's own checkout (dirty checkouts are allowed). It never reads the configured repository's working tree; see [where it runs](#where-it-runs).

```yaml
# How cobox runs this repository. See cobox's docs/app-contract.md.
schema: 1
app: myapp
secrets: deploy/local.secrets.env
adapter: [python3, scripts/cobox/adapter.py]
```

| Key | Type | Required | Meaning |
|---|---|---|---|
| `schema` | int | yes | Contract version. cobox supports `1`. |
| `app` | string, `[a-z0-9-]+` | yes | App name. cobox passes it to the configured [fork backend](fork-contract.md) and labels ledger rows. |
| `secrets` | string, relative path inside the checkout, no `..` | no | Where cobox copies the box's configured `secrets_source` file in a new fork, if the file is not already there. Absent: the app needs no box secrets and cobox copies nothing. |
| `adapter` | non-empty list of strings | yes unless `services` or `processes` is set | Argv prefix. cobox appends the subcommand and flags. Relative paths resolve against the checkout root, which is also the working directory. Mutually exclusive with `services`/`processes`. |
| `runtime` | `kubernetes` \| `host` \| `container` | no | How the app's stacks run; absent means `kubernetes`. cobox records it on each deployment. See [host runtime](#host-runtime) and [container runtime](#container-runtime). |
| `capabilities` | list of strings | no | Optional adapter capabilities implemented beyond the core lifecycle (`describe`, `start`, `ready`, `stop`). Valid values: `discover`, `pause`, `recover`, `retarget`, `fixtures`, `provider-check`, `retry`, `diagnose`, `selftest`. Absent means all optional capabilities for external adapters; for declarative shorthand, absent defaults to `["pause", "discover", "recover"]` (`container`) or `["discover", "recover"]` (`host`), and `fixtures` is refused. |
| `volumes` | mapping `name -> {mount}` | no (declarative shorthand only) | Persistent volumes managed by cobox CoW volume fixtures. `mount` must be a safe absolute container mount path for `runtime: container`, and is optional for `runtime: host`. Forbidden alongside `adapter:`. |
| `services` | non-empty mapping `name -> spec` | no (`runtime: container` shorthand) | Inline declarative container services compiled into cobox's built-in schema-1 adapter ([ADR 0027](adr/0027-container-runtime-and-cow-volume-fixtures.md)). Requires `runtime: container` and forbids `adapter:`/`processes:`. |
| `processes` | non-empty mapping `name -> spec` | no (`runtime: host` shorthand) | Inline declarative host processes compiled into cobox's built-in schema-1 adapter ([ADR 0027](adr/0027-container-runtime-and-cow-volume-fixtures.md)). Requires `runtime: host` and forbids `adapter:`/`services:`. |

Rules:
- Unknown top-level keys and unknown `capabilities` entries are errors, so typos fail.
- Calling an operation whose optional capability is absent refuses before any side effect without marking the deployment unknown (`discover` skips external discovery while known deployments still poll `ready`; `provider-check` reports `unavailable`; `diagnose` stays `unavailable`). A `host` runtime app that declares `pause` also requires `recover`.
- No templates, expressions or per-store settings. Anything else the app knows comes from adapter output or cobox's fixed environment convention below.
- A revision without `cobox.yaml` is refused before any side effect: `revision <sha> has no cobox.yaml; rebase onto main`.
- An unsupported `schema` is refused with its value and the supported schema. Older or missing schemas say `rebase onto main`; newer schemas say `run cobox update`.

### Declarative runtime shorthand (schema 1)

Simple applications on `runtime: container` or `runtime: host` may omit `adapter:` and declare `services:` or `processes:` (plus optional `volumes:`) directly in `cobox.yaml` ([ADR 0027](adr/0027-container-runtime-and-cow-volume-fixtures.md)):

```yaml
schema: 1
app: myapp
runtime: container
volumes:
  pgdata:
    mount: /var/lib/postgresql/data
services:
  db:
    image: postgres:16
    volumes: [pgdata]
    tmpfs: [/var/run/postgresql]
    ready:
      exec: [pg_isready]
  web:
    build:
      context: .
      dockerfile: Dockerfile
    command: [python3, server.py]
    env:
      APP_MODE: "dev"
    ports:
      http: 8080
    depends_on: [db]
    ready:
      http: /healthz
      port: http
```

- **Data-only, zero templating:** All `command` and `env` strings are literal data with no YAML interpolation or shell expansion.
- **`services` (`runtime: container`):** Each service specifies exactly one of `image` (string) or `build` (relative path string or `{context, dockerfile}`), plus optional `command` (`list[str]`), `user` (`"current"`, resolving to the host cobox user's `<uid>:<gid>` at container start, or a quoted numeric `"<uid>"` / `"<uid>:<gid>"` string passed as `--user` to `docker run`; services that do not need root inside the container can set `user: current` to avoid foreign-UID files in bind-mounted volumes), `env` (`dict[str, str]`), `volumes` (list of declared volume names), `tmpfs` (list of safe absolute container paths), `ports` (`{<port_name>: <container_port_int>}`), `depends_on` (`list[str]`, validated acyclic), and `ready` (`{http: "/path", port: "<port_name>"}` | `{tcp: true, port: "<port_name>"}` | `{exec: [...]}`). Containers start in topological `depends_on` order on `$COBOX_CONTAINER_NETWORK` with `--network-alias <service>`, `--init`, `--restart=no`, atomic ownership labels, loopback port binds (`127.0.0.1:<reserved>:<container>`), bind mounts, and `--tmpfs` mounts.
- **`processes` (`runtime: host`):** Each process specifies `command` (`list[str]`), plus optional `cwd` (relative path), `env` (`dict[str, str]`), `ports` (`list[str]` of logical port names), `volumes` (list of declared volume names), `depends_on` (`list[str]`, validated acyclic), and `ready` (same three probe forms). cobox runs a Python supervisor inside the start job unit that forwards `SIGTERM` cleanly to every child process group and exits `0` when all stop cleanly (or non-zero if any child crashes unexpectedly).
- **Port selection and URLs:** For declarative shorthand only, cobox's built-in adapter deterministically allocates candidate loopback host ports per `(instance, port_name)` from `[ports].shorthand_min..shorthand_max` (default `20000..29999`) and submits them through ADR 0019's reservation authority, retrying on collision. `describe` reports `base_url` and `ingress_url` with explicit `http://127.0.0.1:<primary_port>` (never `localhost`), `databases: {}`, `qdrant: null`, `configuration_default: true`, and a deterministic `configuration_fingerprint` digest of the manifest's declarative definitions.
- **Default capabilities and fixtures:** Container shorthand defaults to `["pause", "discover", "recover"]`; host shorthand defaults to `["discover", "recover"]`. Explicitly declaring `"fixtures"` on a declarative shorthand manifest is refused because recipe-driven fixtures require an external adapter ([ADR 0011](adr/0011-fixtures-are-selected-by-recipe-and-inputs.md)).
- **Fixed `COBOX_*` environment convention (external `runtime: host` and `runtime: kubernetes` adapters remain untouched):**

| Variable | Runtime | Meaning |
|---|---|---|
| `COBOX_INSTANCE` | host (shorthand), container | Deployment instance name |
| `COBOX_APP` | host (shorthand), container (shorthand) | Application name from `cobox.yaml` |
| `COBOX_CHECKOUT` | host (shorthand) | Absolute path to the deployment checkout |
| `COBOX_PORTS_JSON` | host (shorthand start env), container (start env) | JSON map of all reserved host ports |
| `COBOX_PORT_<UPPER_NAME>` | host (shorthand), container | Reserved loopback host port for logical port `<name>` (non-alphanumerics replaced by `_`) |
| `COBOX_VOLUME_<UPPER_NAME>` | host, container | Host data directory (`runtime: host`, and container start env) or container mount path (inside declarative containers) for declared volume `<name>` (`-` replaced by `_`) |
| `COBOX_CONTAINER_NETWORK`, `COBOX_DAEMON_ID`, `COBOX_DEPLOYMENT_UID` | container (start env) | Anchor Docker bridge network and atomic ownership stamp values |
| `COBOX_STORE_NETWORKS`, `COBOX_POSTGRES_NETWORK`, `COBOX_QDRANT_NETWORK`, `COBOX_HOST_GATEWAY` | container (start env) | Shared store Docker networks and bridge gateway hint when bound stores exist |

Box config, not app contract: the app's repository, the secrets source file, the fork tool, the kubeconfig and context, and the store locators (Postgres exec target and user, Qdrant URL and Host header, Qdrant pod label). These live in `~/.config/cobox/config.toml`, where each app's [entry](reference.md#apps-and-stores), keyed by this file's `app`, holds its repository, secrets and the stores it is bound to. cobox refuses an app without an entry in a config that has app entries.

## 2. Running the adapter

### Where it runs

| Name | What it is | Used for |
|---|---|---|
| **fork** | The deployment's own checkout, at its final path. Names derived from the path (database names hash the checkout path) are only valid here. | describe, start, ready, retry, stop, recover check, retarget apply, provider-check, fixture attach-state, fixture prepare, fixture verify, fixture evidence, fixture check-attached |
| **inspection** | A detached worktree of the configured repository at a resolved SHA, made and removed by cobox. No deployment, lease or paid work belongs to it. Its path never supplies resource names. | identity, fixture recipe, fixture inputs, fixture setup, fixture check, retarget check, selftest |
| **current** | A detached worktree of the configured repository at its current revision, owned by cobox under its state directory. cobox makes one per commit, reuses it while that commit stays current, and removes its own worktrees of older commits once no call uses them. Its path never supplies resource names. | discover |

cobox reads `cobox.yaml` from the same checkout it runs the adapter in, and checks `schema` before the first call.

cobox reads the configured repository's manifest and runs its adapter only through Git, never from its working tree, which nothing keeps current. A request that names a revision resolves it against the repository's `origin`, fetching only that ref, never reading the repository's own branches ([Revisions](reference.md#revisions)). A call with no revision, such as `discover`, uses the repository's **current revision**: the branch `origin/HEAD` names, or `origin/main` when it names none. For the current revision cobox does not fetch: it is as fresh as the repository's last fetch of that branch. A repository without that ref is refused before any adapter call: `app repository <path> has no origin/main; next: git -C <path> fetch origin, or check <setting> in cobox's config`. cobox removes only worktrees it made, and never prunes the repository's worktree list, which forks share ([ADR 0024](adr/0024-cobox-reads-an-app-at-a-revision.md)). One read still uses the working tree and chooses no adapter: a deploy records its current branch name.
Inspection failure reproduction commands create a fresh detached worktree at the
inspected SHA and remove it on exit. Fork failure reproduction commands run in
the existing checkout.

### Inputs

- Flags only. No stdin (cobox closes it). Paths are absolute. Instance names are DNS labels matching `[a-z0-9]([a-z0-9-]*[a-z0-9])?`, at most 14 characters.
- Environment: cobox's own environment (the systemd user manager's, which on this box carries the shared-infra override), plus `KUBECONFIG` pinned to cobox's kubeconfig and a `kubectl` wrapper first on `PATH` that passes the pin explicitly. See [Kubernetes configuration](reference.md#general). cobox adds nothing app-specific. `start` and job-run subcommands run in cobox job units with the same environment.

### Output

A nonzero adapter call may return
`{"schema":1,"reason":"Qdrant cleanup Job still running"}` on stdout. cobox retains
that bounded reason in the attempt; stderr remains diagnostic detail. Missing or
invalid failure JSON keeps the generic exit reason.

- stdout holds exactly one JSON object, nothing else. Child process output (supervisor, build tool, eval harness) goes to stderr. cobox keeps the stderr tail for messages and job logs, and ends the error of a failed step (`ok: false`, or `status: "failed"` from `fixture check-attached`) with a short tail of it. Keep secrets off stderr.
- Every object has `"schema": 1`. cobox ignores keys it does not read. A required key that is missing or of the wrong type makes the whole answer unknown.
- Optional keys may be `null` or absent; both mean "not known".

### Exit codes

| Exit | Meaning | cobox reaction |
|---|---|---|
| 0 | Answered. A negative answer (`ok: false`, `allowed: false`, `compatible: false`, `state: "degraded"`) is still an answer. | Acts on the answer. |
| 2 | Usage error: the adapter rejected the subcommand or a flag (argparse's exit). | Unknown. Message: `adapter at <sha> rejected <subcommand> <flags>`, with both remedies: rebase onto main when the adapter is older than cobox, `cobox update` when cobox is older. |
| anything else, timeout, bad JSON, schema ≠ 1 | Unknown. | Per-subcommand table below. No destructive or publishing step based on that answer; the start readiness ceiling still applies to cobox's own job. The error names subcommand, checkout, SHA, stderr tail and the exact command to repro. |

### Mutation and timeouts

cobox enforces these limits; the adapter must answer within them. The recipe ones come from `fixture recipe`.

| Subcommand | Where | Mutates? | Timeout |
|---|---|---|---|
| `describe` | fork | no | 30 s |
| `discover` | current | no | 60 s |
| `start` | fork, as a cobox `build` job | yes (brings the stack up) | none (lives as long as the job unit) |
| `ready` | fork | no | 60 s |
| `retry` | fork | yes (re-runs failed steps) | 60 s |
| `stop` | fork | yes (tears down; drops the instance's own data unless `--keep-data`) | 600 s |
| `recover check` | fork | no | 60 s |
| `retarget check` | inspection at target | no | 60 s + `--wait` |
| `retarget apply` | fork, after cobox checked out the target, inside the admitted retarget job | yes | 60 min |
| `provider-check` | fork | no (calls providers) | 60 s |
| `identity` | inspection | no | 15 min |
| `fixture recipe` | inspection | no | 30 s |
| `fixture inputs` | inspection at target or build revision | no | recipe `inputs_s`, with cobox's bounded fallback |
| `fixture setup` | inspection at the build revision, inside the build job | yes (writes under `--artifacts`) | recipe `setup_s` |
| `fixture prepare` | fork, inside the build job | yes (ingests) | recipe `prepare_s` |
| `fixture verify` | fork | yes (runs eval traffic against the deployment) | recipe `verify_s` |
| `fixture attach-state` | fork | yes (rewrites files under `--dir` only) | 60 s |
| `fixture evidence` | fork, after freeze | no (reads frozen databases and Qdrant) | 15 min |
| `fixture capture` | fork, after freeze | yes (writes under `--artifacts` only) | 60 min |
| `fixture restore` | fork, before start | yes (writes the instance's own stores) | 60 min |
| `fixture check` | inspection at target | no | 120 s |
| `fixture check-attached` | fork, after attach | no | 15 min |
| `selftest` | inspection or any checkout | no | 300 s |
| `diagnose` | the failed call's checkout, or a checkout of its commit | no | `recording.diagnose_timeout_seconds` |

## 3. Subcommands

Types: `str`, `int`, `bool`, `obj` (JSON object), `list[T]`, `?` = may be null or absent.

### describe

`describe --instance I` (fork). Offline: no cluster, no network. Names for this instance in this checkout.

```json
{
  "schema": 1,
  "namespace": "myapp-dx1",
  "release": "myapp-dx1",
  "app_host": "app-dx1.local.test",
  "base_url": "http://app-dx1.local.test",
  "ingress_url": "http://127.0.0.1:8088",
  "ports": {"supervisor": 10577, "frontend": 11177, "api": 13177, "debug": 14177},
  "databases": {"primary": "myapp_dx1_0a3f", "worker": "myapp_dx1_worker_0a3f"},
  "qdrant": {
    "alias_prefix": "myapp_dx1_",
    "collections": [{"family": "doc_search_chunks", "spec": {"vectors": {}, "payload_indexes": {}}}]
  }
}
```

| Key | Type | cobox uses it for |
|---|---|---|
| `namespace` | str | existence checks, pause/resume/freeze scaling, ledger |
| `release` | str | ledger `release` |
| `app_host`, `base_url`, `ingress_url` | str | ledger fields the eval server reads; display |
| `ports` | obj str→int | every host port the stack binds. cobox uses them for refusing a name whose ports collide with another deployment's recorded ports or with a port already listening on the host (this covers legacy rows and stacks cobox has not recorded); display. cobox computes no ports itself. |
| `databases` | obj role→name, may be empty | clone targets (refuse names that already exist), template capture per role, freeze, ledger. Roles are app words; cobox only matches them between deployment, fixture and evidence. Apps without PostgreSQL return `{}`; operations that require PostgreSQL fixture templates refuse when empty. |
| `qdrant.alias_prefix` | str | the instance's aliases are `alias_prefix + family + "__" + suffix`; capture takes every alias with that prefix and family; the stored `alias_suffix` is the alias minus `alias_prefix` |
| `qdrant.collections[].family` | str | alias family |
| `qdrant.collections[].spec` | obj | the declared collection spec; cobox sets replication itself. Attach creates the collection from it; payload-index additions and placement (pause/demote/promote) read it. At capture cobox writes each `qdrant.json` `collections[]` entry's `family` and `spec` (as declared, without replication settings), so later checks never read old git. |
| `qdrant` | obj? | absent = the app has no Qdrant state; cobox skips Qdrant capture/attach |
| `app_stores` | list[str]?, optional | stores the adapter carries in fixtures itself, such as object storage; non-empty means cobox calls [`fixture capture`](#fixture-capture) when it freezes a build and [`fixture restore`](#fixture-restore) when it attaches. The names are for display. |
| `volumes` | obj? | optional persistent volumes managed by cobox CoW volume fixtures (defaults to `{}` when omitted; supported on `runtime: host` and `runtime: container`). Keys are safe volume names matching `^[a-z0-9][a-z0-9_-]{0,62}$` with non-colliding `COBOX_VOLUME_<UPPER_NAME>` environment names (`-` replaced by `_`). Each value is an object (with optional non-empty `mount` string) or a non-empty mount-path string. cobox creates or clones every declared volume before `start` and passes `COBOX_VOLUME_<UPPER_NAME>=<host_data_path>` to `start`. |
| `runtime` | `"kubernetes"` \| `"host"` \| `"container"`, optional | optional echo of the app's declared `runtime`; validated against `cobox.yaml` during `cobox app verify` when supplied. |
| `configuration_default` | bool?, optional | reported `true` by declarative shorthand manifests so warm share, resume, and recovery can verify default configuration provenance. |
| `configuration_fingerprint` | str?, optional | deterministic digest of declarative `services`/`processes`/`volumes` reported by declarative shorthand manifests. |

Unknown → no fork use: deploy fails before cloning, starting or registering; a just-created fork is removed (cobox created it); a discovered stack is not adopted.

### Host runtime

An app whose `cobox.yaml` says `runtime: host` runs as host processes, not in Kubernetes ([ADR 0021](adr/0021-apps-may-run-as-host-processes.md)). cobox records the runtime on the deployment when it records the checkout, before any other side effect. A box configured with `kubernetes = false` refuses any other app at that point.

`describe` still answers `namespace`, a DNS label naming the stack. cobox records it but creates nothing for it. A host stack's ownership anchors are the stamps on its own resources: the fork stamp cobox writes when it creates the fork, and the stamps on its job units. Every ownership check that reads a Kubernetes stack's namespace labels reads the fork stamp instead, so a host stack whose fork carries no ownership stamp is refused, never treated as free.

The stack is the `start` job's processes and lives exactly as long as that job unit:

| Flow | Kubernetes runtime | Host runtime | Container runtime |
|---|---|---|---|
| deploy | create and stamp the namespace, then start | start | create and stamp the bridge network, run `start`, verify container policies |
| pause, pressure relief | stop the start unit, scale workloads to zero | stop the start unit | record stamped containers, stop with `docker stop --time <grace>` (never `docker pause`) |
| resume | scale workloads back | [recovery](#recover-check): `recover check`, then `start` again as admitted build work | verify port reservations and container labels, run `docker start` |
| fixture freeze | scale deployments to zero | stop the start unit | record stamped containers, stop with `docker stop`, verify clean exit before capture |
| destroy | `stop` (which deletes the namespace) | `stop` | `stop`, then remove stamped containers and remove the anchor bridge network last |

Because resuming means rerunning `start`, which recovery allows only on a cobox-created fork, cobox refuses to pause a host stack running on a supplied checkout, and pressure relief skips it. cobox attaches a found host stack only when the process runs in the recorded checkout, and never stops a cobox host stack by process id, only through its stamped units.

So a host app must implement `recover check`, and its `start` must reuse the instance's existing data: it creates its databases only when they are missing and never drops anything; only `stop` drops data. Its `ready` answer keeps the revision and configuration the stack was started with while the stack is down, so recovery can compare them. Ports should lie outside the box's ephemeral port range, because a paused host stack does not hold them.

### Container runtime

An app whose `cobox.yaml` says `runtime: container` runs in Docker containers anchored by a per-stack user-defined Docker bridge network named from `describe.namespace`. cobox creates and stamps that bridge network atomically at creation time (`cobox/daemon`, `cobox/deployment`, `cobox/managed-by=cobox`) before calling `start`, and removes it last on destroy after all stamped containers attached to it are removed.

Because `dockerd` supervises container processes directly, `start` exits 0 once containers are created and started; supervisor observation inspects container state rather than a long-running systemd start unit. cobox passes container-runtime context in `start`'s environment:

- `COBOX_CONTAINER_NETWORK`: anchor bridge network name (`describe.namespace`)
- `COBOX_DAEMON_ID`, `COBOX_DEPLOYMENT_UID`, `COBOX_INSTANCE`: ownership stamp values to apply at `docker create`/`run` time
- `COBOX_PORTS_JSON` and `COBOX_PORT_<NAME>`: reserved host ports from `describe.ports`
- `COBOX_STORE_NETWORKS`, `COBOX_POSTGRES_NETWORK`, `COBOX_QDRANT_NETWORK`: Docker networks declared on the app's bound box stores (when set)
- `COBOX_HOST_GATEWAY=1`: set when a bound store listens on the Docker bridge gateway

External `runtime: container` adapters must attach every labeled container to `COBOX_CONTAINER_NETWORK`, apply all three ownership labels at creation time, set `--restart=no`, publish host ports strictly on `127.0.0.1:<reserved_port>:<container_port>` (and publish none when `describe.ports` is empty), and map every image `VOLUME` path to a bind mount or `tmpfs` (no unlabeled anonymous Docker volumes). cobox verifies all policies after start, immediately stops any owned containers that fail policy verification (never touching unlabeled or foreign containers), and checks ownership labels directly via `docker inspect --type container` before every stop, start, connect, or remove effect. When the app binds named PostgreSQL or Qdrant stores with a configured `network`, cobox attaches stamped stack containers to those store networks with no generic service alias and refuses containers that register generic aliases on a shared store network.

Containers should run with `--init` (or handle `SIGTERM` directly in PID 1) so `docker stop --time <grace>` shuts them down cleanly with exit code 0. Because Docker labels are immutable after creation, `cobox adopt` refuses unmanaged third-party Docker stacks and points to `cobox deploy`. Clean-exit capture checks refuse fixture capture if any stopped container exited via `SIGKILL` (exit code 137), was OOM-killed, or exited non-zero.

### discover

`discover` (repository). Running app stacks on the box, whether cobox started them or not.

```json
{"schema": 1, "stacks": [{"instance": "lc1897ix", "checkout": "/srv/forks/myapp/lc1897ix", "pid": 812345, "ui_port": 10577}]}
```

| Key | Type | Meaning |
|---|---|---|
| `stacks[].instance` | str | instance name |
| `stacks[].checkout` | str | absolute checkout path (the stack's working directory) |
| `stacks[].pid` | int | process whose life is the stack; cobox records it as `supervisor_pid` (compatibility alias `tilt_pid`) |
| `stacks[].ui_port` | int? | recorded as `supervisor_port` (compatibility alias `tilt_port`) |

cobox reads namespace stamps after `describe`. It skips foreign or unreadable
stamps and observes unstamped stacks as `adopted` after `ready`. A checkout without `cobox.yaml` is recorded as legacy. Unknown → adopt nothing and mark nothing gone this round.

### start

`start --instance I [--release]` (fork). Runs as the cobox `build` job; brings the stack up and stays in the foreground as its supervisor (`--release` selects the release build). No JSON. Exit means the supervisor stopped. Only `ready` answers for the stack after readiness.

Adapter duties:
- Refuse (exit non-zero, before touching infra) whenever required shared-infra configuration is missing, so startup never resets a shared database that holds fixture templates.
- Refuse an instance whose ports collide with a running stack.
- Obtain any build credentials it needs itself; cobox passes none.
- Skip the app's own `cobox register` / `cobox admit` hooks for cobox-owned deployments.
- When `describe.volumes` is non-empty, read each volume's host data directory from `COBOX_VOLUME_<UPPER_NAME>` and handle `SIGTERM` cleanly so cold volume capture after `runtime.freeze()` can verify clean shutdown (exits killed by `SIGKILL` or non-zero exit codes refuse capture).

cobox reaction: the job ending before `ready` reports ready marks the deployment `degraded` with the job log path.

cobox creates the namespace from `describe` before cloning databases or starting,
with `cobox/daemon`, `cobox/deployment` and
`app.kubernetes.io/managed-by=cobox` labels. `start` must accept that namespace
and preserve its labels. `stop` keeps its teardown contract and runs only after
cobox verifies the deployment anchor.

### ready

`ready --instance I` (fork). Live state; read-only.

```json
{"schema": 1, "state": "ready", "reason": null, "revision": "6c77d41b…", "build_identity": "control-plane:6c77d41b…:9f1e…", "configuration_fingerprint": "sha256:…", "configuration_default": true}
```

| Key | Type | Meaning |
|---|---|---|
| `state` | `"ready"` \| `"starting"` \| `"degraded"` | ready means the stack is fully up and can do its work (for example, every workload ready and application health checks passing) |
| `reason` | str? | why not ready |
| `progress` | str? | opaque marker changed only when work moves toward ready, never on heartbeats or clock ticks |
| `waiting` | str? | outside capacity the app is queued on, with a command to inspect it |
| `stalled` | `"retryable"` \| `"permanent"` \| null, optional | the stack cannot become ready on its own because steps failed and nothing is building or queued. `retryable` means a transient failure that `retry` may fix; `permanent` means it needs a fix. Absent or null means not stalled. |
| `revision` | str? | revision the running app reports |
| `build_identity` | str? | stored verbatim |
| `runtime_identity` | str?, optional | evidence-only identity of the entire live runtime. It changes on any workload start, restart, replacement or runtime reconfiguration, and is never reused. Absence makes no claim about runtime continuity. |
| `configuration_fingerprint` | str? | live behaviour-setting fingerprint |
| `configuration_default` | bool? | the live configuration is the one a fresh deploy of this revision would run with the fixture the deployment carries, if any: this checkout's defaults, plus any settings that fixture's recipe chooses. `false` means it differs, so reusing the deployment would give a caller behaviour a fresh deploy would not. Share, reuse-ladder resume and recovery require `true`; each reuses only a deployment with the same revision and fixture. |
| `qdrant_url` | str? | the Qdrant URL the running app uses. cobox attaches Qdrant fixtures only when it equals the `url` of the deployment's [bound Qdrant store](reference.md#apps-and-stores) (`[infra]`'s `qdrant_url` in the single-app form); absent or different → no attach. |
| `postgres_system_identifier` | str?, optional | the PostgreSQL server the running app uses, as `SELECT system_identifier FROM pg_control_system()` reports it. When present, cobox reads the same value from the deployment's bound PostgreSQL store before accepting the deployment as ready, and fails the deployment naming both values when they differ. Until cobox can read the store's value, the deployment keeps waiting. Absent or null is not checked. |

Used by deploy and resume readiness waits, reconcile polling and slot release. Unknown → keep the recorded state, add a note, never mark gone or degraded on that basis, never GC. cobox's start readiness ceiling can stop its own job and record a separate failure while keeping that state.

`runtime_identity` supplies [false-failure evidence](improvement-targets.md#guardrails-and-drivers), alongside cobox's start identity. cobox records only nonblank strings of at most 128 UTF-8 bytes; absent, malformed or oversized values leave continuity unknown and never affect readiness or reuse. The adapter must return the identity while starting as well as when ready to witness recovery across a failure.

The answer carries no timestamp for the application's transition to readiness.
cobox records the first observed ready answer for [reporting-delay accounting](improvement-targets.md#measure).
Measuring the earlier transition requires an adapter-provided UTC timestamp,
scoped to the reported revision and runtime identity, with an explicit clock
relationship to cobox. It must describe readiness of the whole application,
remain stable across polls of that runtime, and distinguish a new transition
after readiness is lost. cobox cannot reconstruct that instant from poll times.

When `stalled` is set, `reason` names the failed parts and the first line of the error. Any other `stalled` value makes the answer unknown. `progress` and `waiting` accept strings only; absent or null makes no claim, and another type makes the whole answer unknown. cobox compares opaque markers only for equality. A marker seen earlier in this start resets nothing. A stalled answer neither resets nor pauses the no-progress clock, regardless of those fields.

The [start readiness rules](reference.md#start-readiness) define the two clocks, per-poll waiting renewal, unknown answers and the failed-start stop. Running adapter calls keep their contract timeouts. cobox records a `retry` result, reads `ready` once, then judges any clock that expired during the call; ready succeeds.

### retry

`retry --instance I` (fork). Optional. Re-runs failed steps after `ready` reports `stalled: "retryable"`.

```json
{"schema": 1, "retried": ["api-server", "indexing-worker"]}
```

`retried`: list[str], required. Names of the steps retried. Unknown, including exit 2 from an adapter without this subcommand, consumes an attempt and leaves the readiness wait running.

During a start, cobox retries with bounded backoff, then fails a persistent stall; a permanent stall fails immediately. A failed start stops only its job under the [start readiness rules](reference.md#start-readiness). Clearing the stall keeps the wait running without resetting attempts. [The readiness wait](../src/cobox/hangar/readiness.py) defines the retry budget and delays.

### diagnose

`diagnose [--instance I]`. Optional and read-only. Prints the application's
failure snapshot on stdout. cobox stores those bytes as an opaque answer,
without checking keys, schema or JSON syntax. The adapter must not repair,
retry, ingest or change application state. Exit `2` means the subcommand is
unavailable and is normal; other nonzero exits record a capture failure.
Stderr is discarded. Keep secrets out of the answer.

After an application failure, the daemon invokes this once in the
recorded adapter checkout. An attempt with no adapter call uses its recorded
deployment fork or request source. A call in an inspection or current checkout, and
a request source that is an app's repository, record the repository and the commit,
never the repository's working tree: the commit the call ran at, or for an attempt
with no adapter call its resolved target, else the current revision. `diagnose` then
runs in cobox's current checkout while that commit is still current, else in a
disposable inspection checkout of it. A missing checkout or commit records a capture
failure. cobox and external stops do not invoke it. Capture requires the
recorded deployment incarnation to match and never falls back to the daemon's
repository. No inspection checkout or deployment is created for capture.
The final failure verdict does not wait for it. A timeout kills the adapter's
process group; a byte cap truncates stored stdout while cobox drains the rest.
[Attempt detail](reference.md#attempt-detail) defines bounds, retention, API reads
and interrupted capture. `diagnose` never changes the attempt's outcome or the
adapter-unknown state.

### stop

`stop --instance I [--keep-data]` (fork). Tears the stack down: namespace, per-instance proxies, and, without `--keep-data`, the instance's own databases, collections and buckets. The app owns these resources: cobox does not sweep collections, buckets or proxies by name pattern.

```json
{"schema": 1, "warnings": ["Cleanup completed after a transient retry"]}
```

`warnings`: list[str], recorded as `destroy.cleanup_warning` events.

Warnings are advisory. If requested data cleanup fails or cannot be confirmed,
`stop` must exit nonzero. Preserve any application prerequisites needed to repeat
the call after partial teardown, such as a cleanup image captured before deleting
the namespace. cobox reports `cleanup incomplete` with `cobox destroy I` as the
retry command, preserving `--keep-data` when requested. It retains the checkout,
incarnation and leases when destroy fails. A retry checks ownership again and
must tolerate resources already removed by the previous call.

cobox calls it only for unprotected, non-legacy deployments, after it has stopped the job unit and detached the Qdrant collections it attached. An unstamped stack needs `cobox adopt` before teardown. If the fork no longer exists, cobox does not run `stop` from another checkout (names would be wrong); it refuses and says to tear the stack down by hand, then `cobox forget` the row (see [legacy rows](#5-legacy-rows) for what forget accepts). Unknown → deployment stays `degraded` ("destroy failed"), fork and leases kept, nothing dropped by cobox.

### recover check

`recover check --instance I` runs read-only in the deployment's own fork. This
optional answer judges whether `start` can safely run again against its retained
data at the recorded revision and configuration, including partly completed
initialization, migrations and durable work. Matching inputs alone prove no safety.

```json
{"schema": 1, "allowed": true, "reason": "initialization can replay", "evidence": {}, "owned_ports": [11177]}
```

`allowed` is a required boolean; `evidence` is a required opaque object. Optional
`reason` is shown on allowed and refused answers. Negative or unknown answers,
including an unsupported subcommand, refuse recovery. cobox checks ownership,
protection, holds, completed fixture attachment, readiness and ports separately.
It repeats the check in the admitted supervisor before calling `start`.

Optional `owned_ports` is a list of integer host ports whose current listeners the
app identifies as belonging to this incarnation, including surviving proxies
outside its supervisor or namespace. Omission means no listener exemptions. cobox
exempts only identified ports covered by this incarnation's verified reservation
and an `allowed: true` answer. Every other listening port refuses; an unknown
rerun-safety answer refuses recovery.

### retarget check

`retarget check --instance I --checkout F --namespace N --database ROLE=NAME… [--wait S]` (inspection at the target SHA). Judges whether the deployment in fork `F` can roll forward in place to this revision. cobox passes the deployment's recorded namespace and databases; the adapter uses those, never names recomputed by the target revision. Read-only; `--wait` lets it wait up to `S` seconds for blocking work in flight to drain. Named-instance planning and the admitted retarget job use the same bounded quiet wait; automatic selection passes no wait.
cobox may ask about a `degraded` deployment, including a failed apply whose fork
is already at the attempted revision; the adapter must apply the same data-safety
gates or answer not allowed.

```json
{
  "schema": 1,
  "allowed": false,
  "reason": "primary applied migration 153 changed",
  "expected_configuration_fingerprint": "sha256:…",
  "qdrant": {"alias_prefix": "myapp_dx1_", "collections": [{"family": "doc_search_chunks", "spec": {}}]},
  "evidence": {"applied_migrations": {}, "target_hashes": {}, "in_flight_work": {}, "supervisor_updates": {}, "configuration_reason": "…"}
}
```

| Key | Type | Meaning |
|---|---|---|
| `allowed` | bool | all application gates permit rolling forward in place, including work in flight |
| `reason` | str? | application explanation, shown verbatim on allowed and refused answers; a refusal names blocking work and a command to clear it |
| `expected_configuration_fingerprint` | str? | what `retarget apply` must report afterwards |
| `qdrant` | obj? | the target's `describe.qdrant`, path-independent parts; cobox applies target placement before checkout |
| `evidence` | obj | stored verbatim in the `deployment.retarget_decision` event |

cobox keeps its own gates first (unprotected, unpinned, cobox-owned clean fork at the recorded revision, idle: no live lease, no running job; same fixture and build mode) and logs a `retarget_decision` for every answer, with the reason. Adapter-supplied evidence keys are opaque to cobox. Unknown → not a candidate; logged; cobox attaches instead unless the instance is named.

### retarget apply

`retarget apply --instance I --revision SHA` (fork, already checked out at SHA by cobox, inside the admitted job). Rolls the running stack forward in place without deleting the namespace, and returns only once the stack is ready at SHA.

```json
{"schema": 1, "revision": "9c8325cc…", "build_identity": "control-plane:9c8325cc…:…", "configuration_fingerprint": "sha256:…"}
```

After checking out SHA and before `retarget apply`, cobox runs `describe` in the fork and refuses (checking the old revision back out) unless namespace, databases and `qdrant.alias_prefix` are unchanged. After `retarget apply`, cobox requires `revision == SHA` and `configuration_fingerprint == expected_configuration_fingerprint`, runs fixture checks, and records the new revision. Unknown → `stopping`/`degraded` with the reason, lease released.

### provider-check

`provider-check --instance I` (fork). Asks the running app whether its paid provider routes work.

```json
{"schema": 1, "result": "transient", "reason": "route=chat endpoint=… http_status=429", "routes": []}
```

`result`: `"ok"` \| `"transient"` \| `"permanent"` \| `"unavailable"` (the app has no check). `routes`: opaque, stored in the `provider.check.*` event. cobox keeps its gate: healthy-result caching, holding queued jobs on `transient`, rejecting on `permanent`, passing on `unavailable`, and the build retries before `fixture prepare`. Unknown → treated as `transient` (hold and retry; never reject, never launch paid work).

### identity

`identity` (inspection at the SHA). Ingestion identity of this checkout's revision.

```json
{"schema": 1, "identity": "build:3f9c…", "paths": ["ingestion/", "src/…"], "migrations_tree": "a1b2c3…"}
```

| Key | Type | Meaning (stored values keep these meanings) |
|---|---|---|
| `identity` | str | `<scheme>:<hex>` = content hash of the ingestion inputs (for example `build:<hex>`); `legacy` = revision predates the ingestion target; `unknown:<why>` = could not compute |
| `paths` | list[str] | ingestion input paths, for drift commit counting |
| `migrations_tree` | str | git tree of the product migrations directory, or `MISSING`; part of the verification-receipt key |

cobox caches answers by SHA except `unknown:*`. cobox keeps the generic parts: fixture id suffix, drift commit counts and summary. Unknown → identity recorded as `unknown:adapter failed` and drift says so. Identity is provenance for recipe selection, which uses the [recipe inputs answer](#fixture-inputs). Explicit build sharing requires matching recipe, ingestion identity and inputs; unknown or unprefixed identities also require the same build revision. Verification receipts retain their target identity key.

### fixture recipe

`fixture recipe --recipe R` (inspection). The recipe, to freeze into the fixture.

```json
{
  "schema": 1,
  "recipe": {"name": "search-smoke", "capability": "…", "prepare": [], "verify": [], "state_file": "{artifacts}/state.json"},
  "manual": false,
  "state_file": "state.json",
  "timeouts": {"setup_s": 3600, "prepare_s": 5400, "verify_s": 3600, "inputs_s": 600}
}
```

| Key | Type | Meaning |
|---|---|---|
| `recipe` | obj | app-owned, opaque to cobox; cobox writes it to `<artifacts>/recipe.json` and the receipt's `recipe`. The adapter must keep reading every recipe shape stored in existing fixtures. |
| `manual` | bool | the corpus is captured from a configured live deployment (`[fixture_sources.R]`), never built |
| `state_file` | str or null | path of the reusable fixture state file relative to the artifacts dir (receipt `state_file`); null explicitly answers that the recipe has no reusable fixture |
| `timeouts` | obj of ints | operation timeouts cobox enforces: `setup_s`, `prepare_s`, `verify_s` and optional `inputs_s`; absent `inputs_s` uses cobox's bounded fallback in [the adapter client](../src/cobox/hangar/app/adapter.py) |

A recipe that sets up data per trial and has no reusable corpus returns the same
envelope with `state_file: null` and exit 0. cobox refuses fixture selection and
build before admission with `recipe_has_no_fixture` and a deployment command
without `--recipe`. The recipe remains opaque; cobox never infers fixture support
from its name, contents or stderr. The other required keys remain required.

A recipe name the checkout does not have is an error: the adapter exits non-zero
with `no recipe R`, and cobox refuses the build. A missing or empty `state_file`,
invalid answer or nonzero exit is unknown, even if stderr says the recipe has no
state file. Unknown → contract refusal with `app_contract_unavailable`.

### fixture inputs

`fixture inputs --recipe R [--artifacts D]` (inspection at the target SHA).
Read-only. Without `--artifacts`, answers what this revision's recipe would
upload. With `--artifacts`, answers the inputs recorded in `D`, using only its
files and never the checkout's corpus. The recipe's harness defines the digest;
the adapter relays it and cobox compares it only for equality.

```json
{"schema": 1, "inputs": "sha256:…", "summary": "corpus release, document count"}
```

| Key | Type | Meaning |
|---|---|---|
| `inputs` | str, non-empty | opaque digest of uploaded inputs |
| `summary` | str? | short human description for display only |

cobox asks for the target answer afresh at every decision, because it may cover
data outside the repository. It caches known stored answers by SHA, recipe and
resolved artifacts path. Unknown answers are never cached. Unknown target inputs
block every recipe reuse rung with `inputs_unavailable`, stderr and a reproduction
command; unknown stored inputs exclude a candidate with `evidence_missing`.
An explicit fixture pin remains allowed, with the comparison in drift.
Manual recipes never receive this call.

Build claims require a known target answer. The build worker asks again in
inspection at the build revision before `fixture setup`, and a resume before it
rescales the retained build. A different answer refuses with `inputs_changed`, both
answers and the next command; an unknown answer fails the build. Neither runs any
paid work, and the claim keeps its inputs. After prepare and verify, cobox
calls stored mode at the build revision before publication; a different or
unknown answer fails through the retained-build path.

### fixture setup

`fixture setup --artifacts D` (inspection at the build revision, inside the build job, before any deployment exists). Runs the frozen recipe's setup steps (for example, pinned corpus acquisition). Reads `D/recipe.json`.

```json
{"schema": 1, "ok": true, "reason": null, "details": {}}
```

`ok: false` or unknown → the build fails, and the retained-build rules apply.

### fixture prepare

`fixture prepare --instance I --artifacts D --fixture-id F [--resume] [-- EXTRA…]` (fork, inside the build job). Ingests the corpus into the running deployment, writing the state file under `D`. `--resume` continues a retained build; `EXTRA` are the caller's resume overrides, passed through.

`F` is lowercase `[a-z0-9-]`, starts and ends with a letter or digit, and is at most 63 characters, so it fits a DNS label. It is unique per build and stays the same on `--resume`. Use it whole; its parts carry no contract.

```json
{"schema": 1, "ok": true, "reason": null, "details": {"argv": [], "exit_code": 0}}
```

`details` is stored as the receipt's `prepare`. cobox records attempts (job id, times, overrides) in `prepare-provenance.json`. `ok: false` or unknown → build fails and is retained for `cobox fixture resume`. Never called by attach: ingestion is explicit only.

### fixture verify

`fixture verify --instance I --artifacts D [--smoke]` (fork). Runs the frozen recipe's verification against the running deployment; `--smoke` also runs its smoke query (build only). `D` is the fixture's artifacts dir during build, and the deployment's fixture dir on attach.

```json
{"schema": 1, "ok": true, "reason": null, "details": {}, "smoke": {"result_count": 10}}
```

`details` → receipt `verify` (build) or receipt details `verification` (attach). `smoke`: obj?, receipt `smoke_query`. `ok: false` → definite failure: build fails; on attach the receipt is recorded `failed` and the deployment `degraded`. Unknown → no receipt written. During attach the deployment becomes `degraded` with the reason; on an explicit `cobox fixture verify` it keeps its state and receipt and records the unknown answer with a reproduction command. Retry with `cobox fixture verify`.

### fixture attach-state

`fixture attach-state --instance I --dir D` (fork). `D` is the deployment's copy of the fixture artifacts (cobox copies everything except Qdrant snapshots). Rewrites the app's state files in `D` for this instance and checks every state file the recipe needs is present inside `D`.

```json
{"schema": 1, "state_file": "/srv/cobox/state/deployments/dx1/fixture/state.json"}
```

`state_file` must be inside `D`; cobox records it as `fixture_state_path`. cobox writes the `cobox-fixture.json` sidecar itself. Unknown → deploy fails; clones dropped (cobox created them this call).

### fixture evidence

`fixture evidence --instance I --artifacts D --database ROLE=NAME…` (fork, after cobox froze the deployment and created templates; `--database` names the templates). Reads the frozen data and checks the stores agree (for example, database records against search points).

```json
{
  "schema": 1,
  "ok": true,
  "reason": null,
  "evidence": {
    "tenant_counts": {"documents": {"t1": 40}, "chunks": {"t1": 912}},
    "migration_versions": {"primary": [1, 2], "worker": [1]},
    "migration_hashes": {"primary": {"1": "…", "2": "…"}, "worker": {"1": "…"}}
  }
}
```

`evidence` keys are merged into `receipt.json` verbatim; cobox adds `database_sizes` and `size_bytes`. These receipt keys keep their meaning across adapter changes. `ok: false` or unknown → the build fails before publication; templates of a failed build are dropped (cobox created them).

### fixture capture

`fixture capture --instance I --artifacts D` (fork, after cobox froze the build deployment and created its templates, after `fixture evidence`). Called only when `describe.app_stores` is non-empty. Copies the instance's own stores that cobox does not know (object storage, an app-managed vector index) into `D`, writing nothing else.

```json
{"schema": 1, "ok": true, "reason": null, "details": {"s3": {"0": 41}, "qdrant": {"sources_local": 536}}}
```

`ok: false` or unknown → the build fails before publication, and its templates are dropped. A [manual capture](#4-flows-what-cobox-calls-in-order) copies a live deployment, so cobox refuses one for an app with `app_stores`: build its fixture from the recipe instead.

### fixture restore

`fixture restore --instance I --dir D` (fork, on attach, after `fixture attach-state` and before `start`; `D` is the deployment's copy of the fixture artifacts). Called only when `describe.app_stores` is non-empty. Puts what `fixture capture` copied under this instance's own names. Same answer shape as `fixture capture`. `ok: false` or unknown → deploy fails and cobox drops the clones and fork it made. cobox runs no `stop` for a stack that never started, so the adapter removes what a failed restore wrote.

### fixture check

`fixture check --artifacts D [--artifacts D2 …]` (inspection at the target SHA). Can each fixture be brought forward to this revision? Reads only the artifacts dirs, never git at the fixture's source revision.

```json
{
  "schema": 1,
  "fixtures": [
    {"artifacts": "/…/fixtures/search-smoke-…", "compatible": false,
     "blockers": [{"code": "migration_not_forward", "reason": "product migrations cannot be brought forward", "evidence": {}}],
     "qdrant_index_additions": []}
  ]
}
```

| Key | Type | Meaning |
|---|---|---|
| `fixtures[].artifacts` | str | echoes the input |
| `compatible` | bool | no blockers |
| `blockers[].code` | str | `migration_not_forward`, `qdrant_spec_incompatible`, `missing_artifacts`, `evidence_missing` (the fixture lacks the facts needed to judge) |
| `blockers[]` | obj | shown to the user and returned by the API, like cobox's own reuse blockers |
| `qdrant_index_additions` | list[str] | payload indexes attach will add; appended to the drift summary |

cobox keeps its own blockers: fixture not ready, missing templates, missing Qdrant manifest or snapshots. cobox checks the newest fixture whose recipe inputs match the target. An incompatible selected fixture blocks; alternatives must have matching inputs too. Unknown → blocked with `fixture_check_unavailable` and the repro command.

### fixture check-attached

`fixture check-attached --instance I --artifacts D` (fork, after clone, start, migrations and Qdrant attach; `D` is the fixture's artifacts dir). Does the attached data match the fixture's recorded evidence at this revision?

```json
{"schema": 1, "status": "passed", "reason": null, "checks": {"tenant_counts": {}, "migration_versions": {}, "migration_file_hashes": {}, "qdrant_tenant_counts": {}}}
```

`status`: `"passed"` \| `"failed"` \| `"unchecked"` (fixture lacks the evidence; cobox records `fixture.verify.unchecked` and continues). `checks` → receipt `attach_checks`. `failed` → receipt `failed`, deployment `degraded`. Unknown → no receipt; `degraded` during attach, state kept on an explicit `cobox fixture verify`, as for `fixture verify`.

cobox's own attach checks stay: each alias targets this fixture's collection, collection config fingerprint, per-collection point counts.

### selftest

`selftest` (any checkout). Offline: parses `cobox.yaml`, runs `describe` for a dummy instance, loads every recipe, runs `fixture check` against a trimmed test fixture. For agents to run by hand; not run by cobox or CI.

```json
{"schema": 1, "ok": true, "checks": [{"name": "describe", "ok": true, "detail": null}]}
```

## 4. Flows (what cobox calls, in order)

**Deploy at a revision.** read `cobox.yaml` at SHA (refuse a Kubernetes app on a box without Kubernetes) → [recipe: `fixture recipe`, `fixture inputs`, select matching fixture; pin: annotate inputs without gating] → fork → copy secrets → `describe` → port collision check → [fixture: `fixture check` (inspection) already passed in the reuse decision; clone templates per role; copy artifacts without snapshots; `fixture attach-state`; `fixture restore` when `app_stores`] → `start` job → poll `ready`, calling `retry` with backoff on retryable stalls and failing on permanent or exhausted stalls → [fixture: Qdrant attach from spec; cobox alias/count checks; `fixture check-attached`; receipt: native if `migrations_tree` matches the fixture's, else a prior `ok` receipt for (fixture, migrations_tree, identity), else `fixture verify`] → ready.

**Reuse ladder.** share (same revision, same fixture and build mode, receipt ok, `configuration_default`) → resume (same, paused) → named recovery when detached and not ready (`recover check`, same recorded target and completed attachment) → retarget (`retarget check`, per candidate) → attach. Named-instance planning uses the admitted job's bounded quiet wait, holding no lease or lock; automatic selection does not wait. The admitted job checks again, so a named deploy may wait twice. Recipe inputs are resolved before placement; unknown blocks every rung. The selected fixture stays fixed throughout placement. `fixture ensure` performs selection and checks without placement or ingestion.

**Retarget job.** claim → `retarget check` with the quiet wait → cobox promotes Qdrant placement from the returned spec → cobox checks out SHA in the fork → `describe` names unchanged → `retarget apply` → fixture checks as on deploy → record.

**Fixture build.** `identity` → `fixture recipe` → `fixture inputs` → claim by recipe, ingestion identity (scoped to the build revision when unknown or unprefixed) and inputs → write `identity.json`, `recipe.json` → `fixture inputs` again, equal to claim inputs → `fixture setup` → deploy build instance → `provider-check` gate → `fixture prepare` → `fixture verify --smoke` → `fixture inputs --artifacts D` in inspection at the build revision, equal to claim inputs → freeze (scale to zero, or stop a host stack's start unit; record replicas; template per role) → `fixture evidence` → `fixture capture` when `app_stores` → Qdrant capture → `receipt.json` → `stop` → ready.

**Fixture capture (manual corpus).** online dump per role from the configured source deployment → Qdrant capture → `fixture evidence` → receipt with verification deferred to first attach.

**Pause / resume / pressure relief.** cobox scales the recorded namespace and adjusts Qdrant placement from the recorded spec; resume waits on `ready`. A host stack's pause stops its start unit, and its resume is recovery.

**Reconcile.** `discover` → `describe` + `ready` for new stacks; `ready` for known non-legacy deployments.

## 5. Legacy rows

A deployment whose checkout has no `cobox.yaml` (or an unsupported schema) is **legacy**: listed, leases still work, its recorded URLs still serve the eval server, it counts against capacity. cobox never polls, pauses, resumes, retargets, garbage-collects or stops it. `cobox destroy` refuses with the [legacy remedy](reference.md#discovery-and-supervisor-attachment). Once the namespace is gone and no live lease remains, `cobox forget` removes the row. Forget accepts legacy rows and rows whose fork no longer exists. Fixtures and templates are untouched.
