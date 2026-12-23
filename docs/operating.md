# Operating cobox

## One daemon per box

Run one cobox daemon per box. Separate ledgers cannot see each other's allocations
and can over-admit work. Applications can assign colliding host ports.
Only `cobox serve` holds the process-lifetime lock; a
second daemon exits with status 73 and reports the holder PID. CLI commands,
`cobox gc`, and job workers continue while the daemon holds the lock.

See [agent rules](../AGENTS.md#non-negotiables) for the one-daemon rule and isolated validation exception.

Admission and reconciliation log failed ticks, attempt to record failure events
without propagating ledger errors, and continue on the next tick. If either
background loop exits unexpectedly, the daemon logs the exit and terminates with
a nonzero status; under `cobox.service`, systemd restarts it.

Run `cobox serve` only under systemd, as `cobox.service` or the runbooks' scenario
units: stopping the unit also kills a fork tool it started. A fork tool that outlives
its caller keeps its fork intent in flight until its recorded process is gone.
GC and `cobox forget` leave that intent alone. See [fork recovery](reference.md#scheduled-gc).

## Daemon identity and stamps

Startup locks `daemon_id` to the ledger's identity record. Workers repeat the
lock before effects. A mismatch refuses with both ids; changing config does not
transfer ownership. See [configuration](reference.md#general).

On every box startup, fixture rows without an owner get `owner=box`. cobox
stamps existing uncommented template databases of ready box fixtures. Missing
databases, commented databases and non-ready fixtures are left alone.
PostgreSQL failures log and retry at the next start without blocking startup.

Deploy records its provisional namespace before creating it and keeps it with
the incarnation until cleanup finishes. Unstarted deploy cleanup deletes the
namespace only when it carries this incarnation's stamp, and skips one stamped
for another incarnation or carrying no stamp. Reusing a name waits, with a
bounded timeout, for a Terminating namespace stamped by this daemon; other
daemons' namespaces and unstamped namespaces refuse immediately.

Discovered unstamped deployments require explicit adoption. A non-box daemon
adopts only names with its own `<id>-` prefix; only the box or the realm owner
adopts other observed names.

Inspect namespace owners with `kubectl get ns -L cobox/daemon`, container
anchor networks and containers with `docker network ls --filter label=cobox/managed-by=cobox`
and `docker inspect` (`cobox/daemon`, `cobox/deployment`, `cobox/managed-by=cobox`),
and database comments with `\l+` in psql. Fork markers live in the checkout's private
git directory as `cobox-owner.json`. Volume ownership sidecars live outside the
application data tree at `<cow_root>/{fixtures,deployments}/<id>/<volume>/cobox-owner.json`.
When tearing down a verified volume whose `data/` directory contains nested
subdirectories created by a non-daemon container UID (such as `root` or `postgres:999`),
cobox tries normal unprivileged removal first; only on `PermissionError`, after
re-verifying the ownership sidecar and symlink safety, cobox invokes a hardened ephemeral
Docker helper (`--rm --pull=never --network none --user 0:0 --cap-drop ALL --cap-add DAC_OVERRIDE --cap-add FOWNER --security-opt no-new-privileges`)
bind-mounting only `<wrapper>/data` at `/target:rw` using `[storage].cleanup_image` or
a locally cached trusted official base image (`busybox`, `alpine`, `debian`, or `ubuntu`,
including their canonical `docker.io/library/` equivalents; arbitrary cached images are
never run automatically, nothing is pulled from the network, and `sudo` is never invoked),
then removes the empty `data/` and wrapper directories as the cobox user. If Docker or a
trusted local image is unavailable, cobox fails fast with an explicit pull + hardened
`docker run --rm --pull=never` remediation command.
Unit environments expose `COBOX_DAEMON_ID`
and deployment units also expose `COBOX_DEPLOYMENT_UID`. Fixture collection
metadata stores its deployment stamp under `cobox`.

Because Docker labels are immutable after creation, `cobox adopt` refuses unmanaged
third-party Docker stacks and points to `cobox deploy`. ADR 0009 takeover of a
proven-dead daemon's container stack records takeover authority in the ledger and
swaps the mutable fork marker first, never recreating or restarting containers,
then destroys the dead daemon's labeled containers and anchor bridge network after
verifying they still carry the dead daemon's `cobox/daemon`, `cobox/deployment`,
and `cobox/managed-by=cobox` labels.

When a configured app uses `runtime: container`, `cobox doctor`
checks `/etc/docker/daemon.json` and active bridge subnets and warns with the
`default-address-pools` configuration snippet (restarting Docker is operator-only on a
shared host) if Docker is still on default `/16` pools that risk bridge subnet
exhaustion across concurrent stacks.

## Instance names and ports

Non-box daemons qualify created instances as `<id>-<name>`, keeping an already
qualified name. The complete name fits the app contract's instance limit; errors
state the remaining room for the user part. Commands resolve an exact recorded
name first, then the qualified name. Fixture ids and units carry the realm too;
non-box template databases use `cobox_<id>_fx_`. Box names are unchanged.

The app adapter's `describe` supplies every host port, namespace and database
name in the deployment's own checkout. For external adapters, cobox computes no
ports itself. For declarative `cobox.yaml` shorthand manifests (`services:` or
`processes:` without `adapter:`), cobox's built-in adapter deterministically
allocates candidate loopback ports per `(instance, port_name)` within
`[ports].shorthand_min..shorthand_max` (default `20000..29999`) and submits them
through the same box reservation authority, retrying candidate ports cleanly on
collision. Before scheduling a start, cobox checks
recorded ports and host listeners and reserves the entire declared set atomically
through the box daemon. All cooperating daemons use that authority. A collision
refuses with the holder's daemon, incarnation and a safe inspection command.
Unnamed deployments try another name. cobox never pauses or destroys the holder.

Reservations survive pause, job completion and daemon restart. Resume verifies its
reservation before scaling; recovery verifies it before rerunning `start`.
Destroy, cleanup, forget and reconciliation to `gone` record release intent with the deployment-ending write; reconciliation retries
release until acknowledged. A failed start that leaves a deployment keeps its
reservation. ADR 0009 takeover moves the reservation in the same transaction as
its authority record and fences the former daemon. A failed takeover teardown
keeps that reservation even when the name replaces a gone row. Releasing a dead
owner's reservation requires complete namespace and resource inventory evidence,
no matching namespace or discovered stack, and a lease that establishes the
instance is neither protected nor pinned. Death and protection are checked again
under the lease lock before release.

At rollout cobox seeds existing rows, including registered and adopted stacks.
Overlaps produce `deployment.port_conflict` events and leave the holder intact;
they do not abort startup. A failed reservation row leaves other rows reconciling;
startup reconciliation failures are recorded and retried in the background.
A growing port set must extend its reservation
atomically. Added ports of a live stack still exempt only sockets proven to
belong to its recorded process or descendants. Recovery's surviving listeners
require the app's [rerun-safety answer](app-contract.md#recover-check) to identify
them on ports covered by the incarnation's verified reservation.

A box daemon declares `port_reservations` in its version answer. Unknown support
or an unavailable supporting authority holds a start within shared-claim grace,
then refuses with its reason and next command. It never starts unreserved after
support was declared. An older daemon that gives a valid version answer without
support keeps today's local checks. See the [app contract](app-contract.md) and
[port reservation validation](../runbooks/port-reservations/runbook.md).

## Installing, upgrading and developing

cobox installs and runs job admission (`cobox run`) with zero configured apps.
Run `cobox init` to inspect host hardware and tools and write a starter
`config.toml` (`~/.config/cobox/config.toml`), install a pinned release and its user
services with `cobox install`, then run `cobox doctor` to verify host prerequisites,
configuration, and daemon health. On stock `ext4` hosts that need
extent-level CoW volume fixtures, run `cobox init --cow-image` to generate the one-time
root-assisted loopback Btrfs image and systemd `.mount`/`fstrim` setup script (the cobox
daemon itself never invokes `sudo`). Adding a top-level `repository` or
[app entries](reference.md#apps-and-stores) is required only for app deployments
and fixtures. Install a pinned release and its user services:

```sh
uvx --isolated --from "git+https://github.com/Ascending-AI/cobox@<commit>" cobox install
```

Use `@main` to install main's head. To select a different revision, run the same
command with its commit. If cobox is already installed as a `uv tool` and its
`cobox install` supports releases, run that tool's `cobox install` to build the
installed commit, replace the user units, and restart `cobox.service` once. The
tool environment stays available to any worker that started there.

The box's release data lives in `state_dir`, which defaults to `~/.local/state/cobox`.
The services and the `cobox` launcher use `current/.venv/bin/python` in `state_dir`;
each process then uses the concrete release path for its lifetime. `cobox install`
links `cobox` and `cobox-repair` into `~/.local/bin`. Use `cobox --version` to
report the release's recorded commit.

When a release's migrations raise `minimum_reader_version` above the currently
confirmed release's schema, both `cobox update` and plain `cobox install` refuse
the switch because the previous release cannot read the migrated ledger for
offline rollback. To cross that floor intentionally as a human-confirmed one-way
upgrade, run:

```sh
uvx --isolated --from "git+https://github.com/Ascending-AI/cobox@<commit>" cobox install --allow-incompatible-migration
```

`cobox install --allow-incompatible-migration` still checks ledger ownership,
still refuses downgrades, and still refuses if any live systemd unit still
references an incompatible release (including any unit running the confirmed
release, excluding only `cobox.service` itself). It writes updated units, stops
both `cobox.socket` and `cobox.service` so no client can socket-activate the
old daemon during migration, re-checks live units, writes an integrity-checked,
mode-0600 SQLite `.backup()` snapshot under `<state_dir>/backups/` for manual
disaster recovery only (backups under `<state_dir>/backups/` are retained and
not pruned automatically; retrying after an incomplete one-way upgrade preserves
the original pre-migration backup path in `one-way-upgrade.json`), and runs the
ledger migrations. If migration fails while the ledger is still readable by the
old release, the socket and service restart on the unchanged
confirmed release. Once migration raises the ledger floor, the upgrade is
one-way: cobox retires the unreadable `previous` fallback pointer, switches
`current`, starts the socket, restarts the service, and verifies
`/api/version` and `/api/jobs`. If health checks fail after migration, cobox
does not roll `current` back to the unreadable release, records the candidate
as failed in `releases.json` and `failed-update-revision`, and keeps
`one-way-upgrade.json` so `cobox-repair` refuses a doomed rollback; inspect
`journalctl --user -u cobox.service`, or stop `cobox.socket` and
`cobox.service`, remove `cobox.db-wal` and `cobox.db-shm` (or use
`sqlite3 cobox.db ".restore <backup>"`), restore the recorded backup over
`cobox.db`, remove `one-way-upgrade.json`, point `current` at the previous
release and restart `cobox.socket` and `cobox.service`. If the target release
is already backwards-compatible with the confirmed release,
`--allow-incompatible-migration` uses the normal trial switch and preserves
`previous`.

To develop cobox, install it editable from the repository root. Changes to
cobox's Python code or ledger migration files are picked up automatically on the
next CLI call.

Test daemon changes with fakes using the [contributing check](../README.md#contributing).
Validate restarts with the [isolated socket runbook](../runbooks/socket-restart/runbook.md),
ledger migrations with the [ledger migration runbook](../runbooks/ledger-migrations/runbook.md),
and installation and recovery with the
[isolated update runbook](../runbooks/auto-update/runbook.md).

```sh
uv tool install --editable .
cobox install
```

`cobox install` writes and starts `cobox.socket`, `cobox.service`, `cobox-gc.timer`
and, for a box release from the canonical repository, the
[update timer](#automatic-updates). Isolated daemons and editable installs run
with the installing interpreter and get no update timer.

Units do not inherit a login shell's `PATH`, so `cobox install` records one in them:
the installing shell's `PATH` without ephemeral directories (under `/tmp`, `/var/tmp`,
`/dev/shm` or `/run/user`, any `*multishells` directory, cobox's own virtual environment,
`$XDG_CACHE_HOME`/`~/.cache`, `/var/cache` or any directory under a `CACHEDIR.TAG`,
any `node_modules` path, any 32+ hex content-addressed slot, and missing ones),
followed by `~/.local/bin`, `~/.nix-profile/bin` and the system `bin`/`sbin`
directories. `cobox install` reports any omitted ephemeral entries on stderr. Jobs
(overridable per job with `--env PATH`) and adapters run with this recorded `PATH`.
Install from a shell that finds your toolchain. `cobox install` refuses before any
effect when the configured `fork_tool` cannot fork with that `PATH` (`git` for the
built-in `git-worktree` backend, or the configured external executable and its optional
[`preflight`](fork-contract.md#install-preflight-preflight) check), naming what is
missing or failed. Rerun `cobox install` after moving a toolchain or after upgrading
from an earlier release whose recorded unit `PATH` predates ephemeral-path filtering;
`cobox update` keeps the recorded `PATH`.
The socket listens at the configured `bind`; the service and GC use the config
file selected by `COBOX_CONFIG`. Reinstalling keeps the listener open unless its
configured address changes. `cobox uninstall` stops and removes these units.

For editable installs the CLI restarts the local `cobox.service` when its code
version differs and its source matches. The code version includes the packaged kubectl wrapper. Automatic restarts need an active socket unit; otherwise the
CLI asks you to run `cobox install`. Restart only the service unit: the socket
holds new connections until the daemon is ready, and the daemon finishes
requests it has already accepted before it exits. `cobox serve` without systemd
binds the configured address itself.

cobox clients wait through a restart for reads and for writes the daemon never
received. If a write's response is lost, the client reports an error instead of
resubmitting it; check `cobox jobs` or `cobox ls` before retrying.

See [general configuration](reference.md#general) for `repository` and `secrets_source`. The [configuration reference](reference.md#configuration) covers first use, reloads, defaults, `[classes]` and ceilings; any `[slots]` section in `config.toml` fails fast on load with a `next:` hint pointing to `[classes.<name>]` ([ADR 0028](adr/0028-demand-based-admission-replaces-slot-counts.md)).

## Ledger migrations

`cobox serve` migrates the ledger at startup, and `cobox install` migrates it
before enabling services. Only one migration runs at a time. An interrupted
migration rolls back and reruns at the next start.

CLI commands, workers and library callers never migrate. When the ledger is
missing or older than the installed cobox, they fail and name `cobox install` and
`cobox serve`. An older release can keep using a newer ledger when every newer
migration declares it compatible. Otherwise it fails, naming both schema versions;
upgrade cobox and never downgrade the ledger.

Add a ledger upgrade step as the next `NNNN_<short_name>.sql` file in
[`src/cobox/migrations/`](../src/cobox/migrations/), with a matching `[NNNN]` table
and `minimum_reader_version` in [`compat.toml`](../src/cobox/migrations/compat.toml).
Numbering starts at `0001` without gaps: `0001_initial_ledger.sql` is the v1 schema, and future migrations append cleanly (`0002_...`). cobox loads these packaged resources at
import and rejects gaps, missing compatibility entries and unknown keys.
Compatibility repairs append a migration; applied SQL and declarations remain
immutable, including when backfilling resource maps or recorded ingress URLs.
Recovery evidence records the source of unknown adapter state, process commands
and retarget phases. Readers must preserve those safety gates; the compatibility
manifest sets the required reader.

Set `minimum_reader_version` to the oldest schema whose code can still read and write the
result safely. Additive tables, nullable columns and indexes that keep older writes
valid can stay compatible. Destructive changes, tighter uniqueness, and states that
older code would misuse cannot. Prefer **expand-and-contract** migrations: ship
reader support first while keeping `minimum_reader_version` compatible with the
previous deployed release so `cobox update` remains automatic with offline
rollback, and raise `minimum_reader_version` above the deployed release only
when unavoidable (such as safety-gate or destructive changes that older readers
would misuse; crossing that floor requires a human-confirmed
`cobox install --allow-incompatible-migration`). Validate migrations with the
[ledger migration runbook](../runbooks/ledger-migrations/runbook.md).

## Automatic updates

`cobox install` fails fast on non-Linux hosts or when `systemd --user` is unavailable,
checks systemd linger without invoking `sudo` (printing the exact `loginctl enable-linger <user>`
command when disabled), preserves any user systemd drop-in overrides under
`~/.config/systemd/user/<unit>.d/*.conf`, and installs `cobox-update.timer`
unless `[update].mode = "off"`. The timer runs
`cobox update` on the schedule in its [systemd template](../src/cobox/systemd/);
rerun `cobox install` to add or remove it. Each run logs its JSON decision to the user journal.

Only the box daemon updates. `cobox install` removes any update timer left by
an earlier isolated or editable install. Isolated daemons keep their GC timers.
When cobox runs outside its managed `releases/` directory under an external package manager
(`uv tool`, `pipx`, Nix, distro packages, or an editable source checkout), `cobox update`
refuses self-update and prints that package manager's upgrade command. `cobox doctor` also
emits a `[warn]` check if a stray `uv tool` or `pipx` copy exists alongside or shadows
`~/.local/bin/cobox`.

Configure updates under `[update]` in `config.toml`:

- `repository` (`"owner/repo"`, for example `"Ascending-AI/cobox"`): GitHub repository checked
  for updates. Leaving `repository` (and `url`) unset disables automatic updates.
- `channel` (`"stable"` default, or `"main"`):
  - **`stable` (zero-auth signed GitHub Releases):** fetches
    `https://github.com/<repo>/releases/latest/download/release.json` and
    `release.json.minisig` directly over HTTPS (following redirects with strict download size
    caps and zero `gh` CLI or GitHub REST API calls; HTTP 404 on `release.json` skips cleanly
    with exit `0` when no stable release is published yet). Before trusting any manifest field,
    cobox verifies the prehashed (`ED`) minisign Ed25519 signature (key ID match, BLAKE2b-512
    payload signature, and global trusted-comment signature binding `version` and `commit`)
    against the pinned public keys (`RELEASE_PUBLIC_KEYS`, or host-configured
    `[update].public_keys`; failing closed if none are pinned). cobox enforces strict SemVer
    downgrade and replay refusal (`manifest.version > installed_version`, never accepting equal
    or lower versions even with `--apply`), checks `minimum_reader_version` before downloading
    `requirements.txt`, verifies its exact SHA-256 against `requirements_sha256`, and builds
    `releases/<commit>/` using `uv venv --relocatable --python '>=3.12'` +
    `uv pip sync --require-hashes --only-binary :all:` (verifying the installed `cobox`
    package version matches `manifest.version`, with no git clone or build backend on the host),
    then hands into the existing health-gated trial and offline rollback.
  - **`main` (green `main` commits via `gh`):** preserves authenticated `gh api` discovery of
    the newest `main` commit whose latest `ci.yml` push run passed, and builds from a detached
    git checkout with `uv sync --locked --no-dev --no-editable`.
- `mode` (`"check"` default, `"auto"`, or `"off"`):
  - **`check`:** discovers and verifies updates without downloading or switching, returning
    `outcome = "update_available"` (exit `0`) and `next: cobox update --apply`.
  - **`auto`:** applies updates automatically. On `stable`, waits `soak_days` (default `3`)
    after the signed `published_at` timestamp unless `release.json` sets `"urgent": true`,
    returning `outcome = "soaking"` (exit `0`) with the remaining wait and
    `next: cobox update --apply`.
  - **`off`:** disables scheduled/default updates (`cobox install` omits the update timer and
    `cobox update` skips with `next: cobox update --apply`).
- `soak_days` (default `3`, non-negative number): soak delay in days for non-urgent `stable`
  releases under `mode = "auto"`.
- `public_keys` (optional list of minisign public key strings): host-operator override for
  isolated testing or private mirrors.
- `url` (optional HTTP/HTTPS base URL): mirror or test endpoint serving
  `/releases/latest/download/release.json` and `.minisig`.

Pass `--apply` (`cobox update --apply`) to apply an available update immediately even when
`mode` is `"check"` or `"off"` or a `stable` release is still soaking (`--dry-run` and
`--apply` are mutually exclusive).

`cobox update` skips (exit `0`), naming the revisions involved, when:

- `[update].repository` (and `[update].url`) is unset, `[update].mode = "off"` (without
  `--apply`), or `auto_update = false` (without `--apply`);
- cobox is managed by an external package manager (`uv tool`, `pipx`, Nix, distro) or an
  editable checkout, or is not from the configured repository's git root;
- on `main`, `gh` is missing or unauthenticated, GitHub is unavailable, or no newer commit has
  passing CI (with short retry backoff when GitHub briefly hides a fresh run);
- the installed release is already up to date;
- `cobox.service` is inactive or runs different code from the confirmed release;
- the candidate is no newer than a refused or rolled-back revision;
- the candidate's ledger migrations would raise `minimum_reader_version`
  beyond what the confirmed release or a live job or worker unit can read.
  Automatic updates never take an irreversible one-way flag: when a live unit
  blocks the switch, retry with `cobox update` after it finishes; when the
  confirmed release's schema is below the candidate's floor, the skip names the
  human-confirmed `cobox install --allow-incompatible-migration` command.

Signature verification failures, unpinned keys, malformed manifests, and `requirements.txt`
SHA-256 mismatches fail closed with `outcome = "failed"` and exit `1`.

Submissions stay open throughout the switch. Jobs, app supervisors, deploy, retarget and
fixture workers run in their own systemd units and keep running through the
daemon restart, which recovers their outcomes. The ledger reader floor keeps
compatible in-flight workers able to read and write; the replacement daemon
enforces readiness verdicts and recovery retention. In-flight GC workers keep
their existing cleanup rules until they finish.

cobox takes `daemon-update.lock`, atomically points `current` at the candidate,
and restarts `cobox.service`. The socket unit holds new connections during
the restart. The trial succeeds once `/api/version` reports the expected code
and `/api/jobs` succeeds. Otherwise cobox flips the pointer back and restarts
the confirmed release using its existing environment. The rollback works
offline and keeps the ledger as it is. Restoring a ledger copy would discard
writes made by the trial and workers that kept running.

`releases.json` records the confirmed, previous and failed releases. Pruning
keeps those and releases referenced by queued or active jobs, running processes,
or loaded systemd units, including those with stop hooks pending. If a trial
raises the ledger's reader floor beyond an older fallback, cobox retires that
fallback before the trial. The trial's own fallback stays readable.

The failed revision is also saved in `failed-update-revision` in the state
directory. Later runs skip it and older candidates until a newer release or commit
is available. Remove that file to retry a candidate. A successful update
clears it.

`cobox events` records switches in `cobox.update`, compatibility refusals in
`cobox.update_skipped`, and rollbacks in `cobox.update_rolled_back`. Each
records both revisions and the outcome. A failed rollback includes
`rollback_reason`.

```sh
cobox update --dry-run --json
cobox update --apply --json
journalctl --user -u cobox-update.service
```

`--dry-run` reports the candidate or skip reason (including pre-download `stable` schema-floor
checks) without downloading or switching. It changes no release or ledger records. Skips,
`would_update`, `update_available`, `soaking`, and `updated` exit `0`; failures (including
signature/hash verification failures and completed rollbacks) exit `1`. Validate discovery
with the [discovery runbook](../runbooks/update-discovery/runbook.md),
and installation and recovery with the
[automatic update runbook](../runbooks/auto-update/runbook.md).

### Release pipeline and PyPI Trusted Publishing

Tagged releases (`v*.*.*`) are built, signed, and published by
[`.github/workflows/release.yml`](../.github/workflows/release.yml) across three
least-privilege jobs with every third-party Action pinned to a 40-character commit SHA,
`astral-sh/setup-uv` pinned to a fixed `version`, and caches disabled:

1. **`build` job** (`contents: read`, `actions: read`, no secrets, no `id-token`): checks out
   the explicit tag ref (`refs/tags/<tag>` on `workflow_dispatch`), verifies tag vs
   `pyproject.toml`, `origin/main` ancestry, and green push CI on `main`, runs
   `uv build --no-sources`, smoke-tests the wheel, exports hash-locked `requirements.txt`
   (including the built `cobox` wheel hash) and `constraints.txt` using hash-locked build
   constraints (`.github/build-constraints.txt`), and smoke-tests the wheel solely via
   `uv pip sync --require-hashes --only-binary :all:` in a relocatable Python `>=3.12` venv.
2. **`sign` job** (`needs: [build]`, `environment: release` human approval gate,
   `contents: read`, ONLY `secrets.MINISIGN_SECRET_KEY`, no `id-token`): checks out the tagged
   commit directly, exports its own minimal hash-locked signing requirements (`cryptography`,
   `cffi`, `pycparser`) from its own `uv.lock` with no secrets in `env`, creates an isolated
   wheel-only signing venv, then runs that venv's Python directly (no `uv run` or build
   backends) to generate `release.json` after approval (so `published_at` and soak time start
   post-approval), sign `release.json.minisig` with trusted comment `version=<ver> commit=<sha>`,
   and verify the signature against `RELEASE_PUBLIC_KEYS` in `src/cobox/core/release_signing.py`
   (failing immediately if unpinned or mismatched).
3. **`publish` job** (`needs: [build, sign]`, `environment: pypi` with tag policy and no second
   manual approval pause, `contents: write`, `id-token: write`, `attestations: write`, no
   `MINISIGN_SECRET_KEY`): verifies `SHA256SUMS`, attaches SLSA build provenance attestations,
   stages a draft GitHub Release idempotently (`gh release create --verify-tag --draft` /
   `gh release upload --clobber`), publishes to PyPI via `pypa/gh-action-pypi-publish`
   (`skip-existing: true`, OIDC Trusted Publishing with PEP 740 attestations), and publishes
   the GitHub Release (`--draft=false --latest`) only after PyPI succeeds so hosts never see a
   live release whose wheel is missing from PyPI.

To bootstrap the protected release environments and PyPI Trusted Publishing for
`Ascending-AI/cobox`:

1. Create a GitHub Actions environment named `release` with **Required reviewers** and a
   **Deployment branches and tags** policy restricted to tag pattern `v*.*.*`.
2. Create a GitHub Actions environment named `pypi` with a **Deployment branches and tags**
   policy restricted to tag pattern `v*.*.*` (no second manual reviewer pause so soak time is
   not delayed between `sign` and `publish`), and register a PyPI pending publisher for project
   `cobox`, owner `Ascending-AI`, repository `cobox`, workflow `release.yml`, environment `pypi`.
3. Generate active and standby Ed25519 keypairs with `uv run python scripts/sign_release.py --keygen`
   (or `minisign -G -W`), pin both public keys in `src/cobox/core/release_signing.py`
   (`RELEASE_PUBLIC_KEYS`), keep the standby secret key offline, and store the active secret
   key as `MINISIGN_SECRET_KEY` in the `release` environment.

### Repairing a release

If the confirmed release fails after the trial, use the previous confirmed
release. From the box shell run:

```sh
unset COBOX_CONFIG COBOX_URL
cobox-repair
cobox status
```

`cobox-repair` runs from the state directory and takes the update lock. It flips
`current` back and restarts `cobox.service` while keeping the socket open. If a
trial was interrupted, it selects the last confirmed release. It records the
switch only once the restart succeeds; if the restart fails, it points `current`
back where it was and says so. Every restart, by an update, a rollback or
`cobox-repair`, first clears systemd's start limit with `reset-failed` and
reopens the socket, so a burst of failed starts can't make systemd refuse the
restart that recovers the daemon.

The first `cobox install` on a box that runs cobox from a `uv tool` environment
is a trial too. It builds a release for the installed commit and installs
`cobox-repair`, then points the units at the release and restarts. Only once the
daemon answers with the release's code and a working `/api/jobs` does it record
the release as confirmed. Before changing anything it snapshots every unit file
and launcher it will touch to `cutover-snapshot.json` in the state directory; any
failure puts that whole snapshot back, restarts on the tool environment and
names the next command. If the process itself dies mid-move, the snapshot is
there to restore by hand. When `cobox-repair`'s restart fails, it falls back to
the confirmed release, never to an unconfirmed pointer. The script runs
without Python, GitHub or the cobox API. It refuses to run from a shell with
`COBOX_CONFIG` or `COBOX_URL` set. If there is no previous release, inspect
`journalctl --user -u cobox.service` and check the recorded releases before
retrying installation.

## Addressing an instance

Use the deployment's recorded `ingress_url`, `base_url` and `app_host` from
`cobox ls --json` or `/api/deployments/INSTANCE`. The adapter supplies these
addresses; cobox does not parse app config or derive DNS names. Legacy rows
continue serving their recorded addresses without readiness polling.

`databases` maps app-defined roles to names. Compatibility fields such as
`product_db` remain populated when the corresponding role exists. `ports`
records every host port declared by the app.

A legacy deployment cannot be destroyed by cobox. Follow the
[legacy remedy](reference.md#discovery-and-supervisor-attachment) for its contract.
After manual teardown, run `cobox forget INSTANCE` once its namespace and live
leases are gone. The same forget path accepts a deployment
whose checkout has disappeared. Fixtures and templates are untouched.

## Recovery after a host reboot

Inspect `cobox show INSTANCE` for observed supervisor attachment and the age of
readiness. A ready, detached stack can be shared. For a not-ready detached cobox
fork, deploy its recorded revision, fixture and build mode under the same instance
name. cobox checks rerun safety and admits the start; it retains the data and
fixture evidence. Follow the refusal's next command when the app cannot prove a
safe rerun or fixture attachment is unfinished. See
[supervisor recovery](reference.md#supervisor-recovery) and its
[validation runbook](../runbooks/supervisor-recovery/runbook.md).

## Shared infrastructure

Set `[infra]` locators in the box config, or name each store once under
`[stores.<name>]` and bind it from each [app entry](reference.md#apps-and-stores).
PostgreSQL stores connect through Kubernetes exec (`namespace` and `target`),
Docker exec (`container`), or a direct `psql` connection URL (`url` / `postgres_url`)
over TCP or a Unix socket; cobox passes embedded passwords through `PGPASSWORD` and
redacts credentials from logs, errors and operator commands.
The comments in [defaults.toml](../src/cobox/defaults.toml) define every key. No
app-specific locator has a shipped default; an operation requiring an unset locator
fails and names the config key. `secrets_source` is an explicit absolute box path;
cobox copies it to the app manifest's `secrets` path only when absent. Register a
repository with `cobox app add` and check its manifest, adapter and store bindings
with `cobox app verify` before deploying.

To move a box from the single-app form to app entries, keep its repository, secrets
and fixture sources under its app's entry, and set `default = true` on the
PostgreSQL and the Qdrant store that `[infra]` described: the rows the single-app
form wrote record no store and use each kind's default, and its fixtures stay
reusable by apps bound to those stores. The flag only says which store unrecorded
rows used; rows that record a store keep it wherever the flag moves. Renaming a store
makes its rows unknown until the old name returns.

## GC and pins

The app adapter owns proxy, bucket and collection teardown. cobox performs no name-pattern orphan sweeps. See [scheduled GC](reference.md#scheduled-gc) for the daily timer, the three retention rules, retained-build expiry, exclusions, batched PR refresh and offline cache behavior.

```sh
cobox gc --plan
cobox gc --dry-run
```

The [retention plan](reference.md#retention-plan) lists idle candidates in LRU order with recorded branch, head, pushed status and PR number. It changes no ledger state and does not restart the daemon. The [commands reference](reference.md#commands) describes the dry run's deletion reasons and timestamps. See [deployment pins](reference.md#deployment-pins) to retain a cobox deployment through GC and clear that hold.

## Where things live

Read job output with `cobox job logs <job-id>`, optionally limiting lines with
`--tail N`. It reads once; `cobox run` follows output. The backing file at
`<state_dir>/jobs/<job-id>.log` is sparse after trimming; `cat` emits its holes as
NUL bytes and plain `grep` can treat it as binary. Logs follow the [attempt detail bounds and retention](reference.md#attempt-detail). See [general configuration](reference.md#general) for the default state directory and SQLite ledger. See [install commands](reference.md#commands) for the user unit paths.

## Troubleshooting

- The daemon does not answer: run `systemctl --user status cobox.socket cobox.service`
  and `journalctl --user -u cobox.service`. An activating service is recovering jobs;
  a failed socket can indicate an occupied or invalid bind address.
- The CLI asks for a socket: run `cobox install` from the installed tool.
- Requests exhaust their retry window: inspect both units and the daemon journal.
  Restart `cobox.service` while keeping `cobox.socket` active; restarting the
  socket discards its queued connections.
- A job unit cannot find `just`: invoke it through `direnv exec <checkout> just ...`.
- A fresh fork is blocked by direnv: run `direnv allow <checkout>`. `cobox deploy` does this for forks it creates.
- A deployment has owner `unknown`: discovery adopted it without an explicit registration owner.
- A job stays queued with `held` in `cobox status`: the named ceiling is blocking admission; wait or adjust the machine-local configuration.
- Anything else that gets in your way: file or comment on a `cobox-friction` issue as [reporting problems](../README.md#reporting-problems) describes, then carry on.
