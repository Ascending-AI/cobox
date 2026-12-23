# 0025 cobox updates by switching between side-by-side releases

Status: accepted. The maintainer delegated cobox decisions on 7 Dec 2026. An independent
designer, given the research and not this design, reached the same core. Refines
[ADR 0004](0004-cobox-is-an-external-machine-installed-tool.md).

## Context

cobox is one `uv tool` environment, and `cobox update` replaced it in place. It ran
`uv tool install --force` for the candidate, restarted, and checked health. On
failure it ran the same install for the previous commit and restored a ledger copy.

That design failed on 4 Dec 2026. `uv tool install` ignores `uv.lock` by design
(astral-sh/uv#15361), and it installed a FastAPI release CI had never tested. Every
request failed. The rollback's reinstall resolved the same release. `cobox update`
refuses while the daemon can't answer, so the box stayed down for three days, until a
hand reinstall. Pinning each install to its commit's lock (#162) closed that cause.
But seven review rounds of hardening kept finding consequences of updating in place:
- two installs and two restarts racing the update unit's deadline;
- a rollback that needs GitHub;
- half-written environments and backups;
- a hand repair that could race the updater;
- workers loading replacement code mid-install;
- a ledger restore that erases writes made by workers that kept running.

Systems that update themselves safely don't do this:
- **Capistrano** deploys each release into `releases/` and flips a `current` symlink.
  Rollback flips it back.
- **Nix and Home Manager** switch atomically between generations, and roll back by
  pointing at the previous one. Garbage collection keeps every generation still
  referenced.
- **Android and ChromeOS** write the update to an inactive slot, and fall back unless
  the new slot is marked healthy.
- **systemd boot assessment** and **greenboot** gate that mark on health checks.
- **Homebrew**, which rolls back by reinstalling, is the counter-example.

For deploying an application, uv recommends `uv sync --locked`, which refuses a stale
lock, over `uv tool install`.

## Decision

**A release is a directory built once and never changed.**
- `cobox update` builds `<data>/releases/<commit>/` from a detached checkout of a green
  main commit, with `uv sync --locked --no-dev --no-editable`.
- It verifies the result by importing cobox with the new interpreter and checking its
  code version, then writes a completion marker.
- Building changes nothing live, so a failed build, a missing wheel or a stale lock
  only means there is no switch. Building runs before the update takes its locks, and
  counts against no restart deadline.

**One pointer names the running release.**
- `<data>/current` is a symlink to a release, replaced atomically with a rename. A
  record beside it names the confirmed release and the previous one.
- `cobox install` writes the units to run `<data>/current/.venv/bin/python`. The
  daemon and the CLI re-exec through the pointer's resolved path, so `sys.executable`
  names a concrete release.
- Workers spawned with `sys.executable` keep the release that spawned them, until
  they exit.

**A switch is a health-gated trial.**
- The update points `current` at the candidate, restarts `cobox.service`, and waits
  for the daemon to report the candidate's code version and a working jobs listing.
- If it does, the candidate becomes the confirmed release.
- If it doesn't, the update points `current` back at the confirmed release, restarts,
  and records the candidate as failed. That needs no network, resolver or install.
  The rollback takes seconds, not a second install.

**The ledger is never restored.**
- A candidate whose migrations raise `minimum_reader_version` above the confirmed
  release's schema is not switched to automatically. The update records why and
  waits for a human.
- Every switch it does make leaves a ledger that the fallback release reads and
  writes. A rollback therefore keeps every write made by workers and the trial.

**Repair is the same switch, by hand.**
- `cobox-repair` is a small shell script installed beside the pointer, not inside
  any release. It points `current` at the previous confirmed release and restarts
  `cobox.service`.
- It takes the same update lock, and needs neither Python nor the API to work.

**Pruning keeps what anything references:** the confirmed and previous releases, the
failed candidate until a newer one is confirmed, and any release a running process
still uses. Everything older is deleted.

**Migration from a `uv tool` install:**
- `cobox install` from a release builds the release, points `current` at it,
  rewrites the units and restarts once.
- The old tool environment stays until nothing runs from it.
- Isolated daemons keep running from an editable or tool install, and get no update
  timer (ADR 0004).

## Consequences

- **Box availability:** a bad release can no longer reach the box without passing
  the trial, and rollback no longer depends on GitHub, PyPI or the deadline.
- **Disk:** each release is a full virtual environment, about 100 MB. Pruning keeps
  three or four.
- **Migrations:** they must stay readable by the previous release, as the ledger
  rules already require for in-flight workers. One that can't be read is held for a
  human.
- **What this leaves out:**
  - building in CI and shipping signed artifacts, which the independent design
    preferred; the box's build is enough while one box runs cobox;
  - health failures that appear after the trial, which the repair script covers;
  - zero-downtime handoff. Requests wait on `cobox.socket` during each restart, as
    today.

## Goals

- **Keep the box usable:** advanced most. Rollback is offline and fast, and a failed
  build is harmless.
- **Protect irreplaceable data:** the ledger is never rolled back.
- **Fail fast:** a refused switch names the reason and `cobox-repair`.
- **Simplest design that is right:** a symlink and a record replace the backup,
  restore and reinstall paths.
- **Pulls against:** disk use, and schema cleanup, which moves more slowly.

## Refinement: human-confirmed one-way schema upgrades

ADR 0025 holds any candidate whose migrations raise `minimum_reader_version` above the
confirmed release's schema for a human, while keeping applied migrations and
`compat.toml` immutable. Two practices complete that contract:

- **Expand-and-contract norm:** prefer additive migrations that keep
  `minimum_reader_version` compatible with the prior deployed release so `cobox update`
  stays automatic with offline rollback. Raise `minimum_reader_version` above the
  deployed release only when older code would misuse the new schema or safety gates.
- **Explicit human-confirmed one-way upgrade (`cobox install --allow-incompatible-migration`):**
  `cobox update` continues to refuse floor bumps and prints the exact human install
  command. Running `cobox install --allow-incompatible-migration` still enforces ledger
  ownership, downgrade refusal, and `LiveReleaseConflict` across all non-daemon live
  units (including units running the confirmed release). It stops both `cobox.socket`
  and `cobox.service` so no client can socket-activate the old daemon during migration,
  re-checks live units, writes an integrity-checked SQLite `.backup()` snapshot under
  `<state_dir>/backups/` for manual disaster recovery only (retained unpruned, and
  preserved across retries in `one-way-upgrade.json`; automatic rollback still never
  restores a ledger), runs migrations, retires the unreadable `previous` fallback
  pointer, switches `current`, starts `cobox.socket`, restarts `cobox.service`, and
  verifies daemon health. If post-migration health checks fail, cobox leaves `current`
  on the candidate and keeps `one-way-upgrade.json` so `cobox-repair` refuses to roll
  back to an unreadable release, reporting the backup path and manual restore steps
  (including removing `cobox.db-wal` and `cobox.db-shm`).

**Goals and trade-offs:** advances **Keep the shared development box usable** (boxes
are no longer deadlocked behind an unavoidable floor bump), **Protect irreplaceable
data** (verified pre-upgrade backup without automatic ledger restore, and live worker
protection), **Fail fast** (every refusal names an actionable command), and **Prefer
the simplest design that is right** (one explicit flag on `cobox install`, no
auto-update override). Pulls against zero-interruption upgrades (brief daemon stop
while migrating, and no automatic offline rollback once the floor is crossed); this
trade is accepted because automatic updates remain strictly backwards-compatible with
offline rollback, and the one-way path runs only on explicit human confirmation.

## Refinement: zero-auth signed stable releases for public users

ADR 0025 originally deferred CI-built signed artifacts because only one box ran the
daemon. Open-sourcing cobox (`Ascending-AI/cobox`) removes that condition: public users
do not have `gh` auth against a private repository, cannot depend on unauthenticated
GitHub REST API quotas (60 req/hr per IP), and did not consent to unattended restarts.

This refinement keeps ADR 0025's side-by-side `releases/<commit>/` directory, `current`
symlink, health-gated trial, offline rollback, `cobox-repair`, and authoritative
`compat.toml` switch gate unchanged, and replaces only candidate discovery, verification,
and policy for public installs:

- **Zero-auth discovery (`channel = "stable"`, default):** `cobox update` fetches
  `https://github.com/<repo>/releases/latest/download/release.json` and
  `release.json.minisig` directly over HTTPS redirects without `gh` or `api.github.com`.
  The existing `gh`-authenticated green-main path remains available as `channel = "main"`.
- **Signed manifest and hash-locked release build:** `release.json` is signed with a
  minisign Ed25519 key (`scripts/sign_release.py`) and verified in-process via
  `cryptography` (`src/cobox/core/release_signing.py`) against two pinned public-key
  slots (active + standby) before trusting any field. It pins `commit`, `published_at`,
  `urgent`, `ledger_schema`, `minimum_reader_version`, and `requirements_sha256`. cobox
  checks `minimum_reader_version` before downloading anything, verifies the downloaded
  `requirements.txt` SHA-256, and builds `releases/<commit>/` with
  `uv venv --relocatable` + `uv pip sync --require-hashes` (no git clone or build backend
  on the host).
- **Default policy (`mode = "check"`, `soak_days = 3`):** public installs default to
  notify-only (`update_available`, exit `0`, `next: cobox update --apply`). Opt-in
  `mode = "auto"` waits `soak_days` after `published_at` (`soaking`, exit `0`) unless
  the signed manifest sets `urgent = true`. `mode = "off"` omits the update timer.
  `cobox update --apply` overrides `check`/`off`/soak on explicit request.
- **External package-manager guard:** installations outside `<state_dir>/releases/`
  (`uv tool`, `pipx`, Nix, distro packages, or editable checkouts) refuse self-update
  and name that manager's upgrade command; `cobox doctor` warns on stray `uv tool` or
  `pipx` installs.

**Goals and trade-offs:** advances **Keep the shared development box usable** (notify-only
default and soak window prevent surprise restarts or bad-release blasts), **Rebuild
nothing that could be reused** (CI builds once and both channels share commit-keyed
`releases/<commit>/`), and **Fail fast** (signature, hash, schema-floor, platform, and
package-manager refusals all fail before touching live state with an actionable `next:`).
Pulls against **Simplicity** by adding `cryptography`, a second release channel, and a
signing key; this trade is accepted because public users cannot use authenticated `gh`
discovery and offline Ed25519 verification avoids adding online trust roots or external
binaries to the update path.
