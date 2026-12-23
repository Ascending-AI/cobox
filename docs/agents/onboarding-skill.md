---
name: cobox-onboarding
description: Onboard a Linux box and application repository onto cobox—choosing between admission-only, declarative cobox.yaml shorthand, and custom schema-1 adapters with CoW volume or store-backed fixtures.
---

# Onboarding a Repository onto cobox

Use this skill when adopting cobox on a Linux host or adding a repository to cobox. It states the integration decision path, onboarding steps, and failure modes to avoid. For exact manifest fields, environment variables, and subcommand JSON schemas, read the [app contract](../app-contract.md).

## 1. Choose the Right Integration Tier

Start at the simplest tier that satisfies your repository's needs. Every tier is strictly additive.

```mermaid
flowchart TD
    Q1{"Need cobox to deploy<br/>the app stack?"}
    Q1 -->|No| T1["Tier 1: Admission-only<br/>cobox init + cobox install + cobox doctor + cobox run"]
    Q1 -->|Yes| Q2{"Need recipe-driven fixtures,<br/>PostgreSQL/Qdrant stores,<br/>or Kubernetes?"}
    Q2 -->|No| T2["Tier 2: Declarative cobox.yaml<br/>processes: or services: + volumes:<br/>Zero adapter code"]
    Q2 -->|Yes| T3["Tier 3: Custom schema-1 adapter<br/>cobox.yaml + adapter script<br/>Volume fixtures or bound stores"]
```

| Tier | What you write | What you get | Reference |
|---|---|---|---|
| **1. Admission-only** | Nothing in the repo | Live-capacity `cobox run` admission (`build`, `ingest`, `eval`, `other`) with hardware-relative ceilings and zero configured apps | [Getting started](../../README.md#getting-started) |
| **2. Declarative shorthand** | Short `cobox.yaml` (`processes:` or `services:` + `volumes:`) | Warm deployment caching, shared leases, loopback port reservation, supervision, stamped persistent volumes, and default `discover`/`recover` (plus `pause` on containers) | [Declarative starter](../../examples/declarative-starter/README.md) |
| **3. Custom adapter** | `cobox.yaml` + executable schema-1 adapter | Explicit `cobox fixture build`, instant volume/PostgreSQL/Qdrant fixture cloning, corpus drift refusal (`inputs_changed`), and custom lifecycle hooks | [Search lab](../../examples/search-lab/README.md), [App contract](../app-contract.md) |

## 2. Host Bootstrap (Once Per Linux Box)

1. Generate a starter `~/.config/cobox/config.toml` (defaults to `kubernetes = false` and hardware-relative ceilings):
   ```sh
   cobox init
   ```
2. Install and start the CLI launcher and box daemon (`cobox.socket`, `cobox.service`, GC timer):
   ```sh
   cobox install
   ```
   Add `~/.local/bin` to `PATH` (`export PATH="$HOME/.local/bin:$PATH"`) if needed.
3. Verify host prerequisites and daemon health (`systemd --user`, linger, fork tool, daemon reachability; `storage` is only checked once `[storage]` differs from defaults or an app uses `volumes:` / a custom `adapter:`, and `docker` address pools are only checked once a `runtime: container` app is configured):
   ```sh
   cobox doctor
   cobox status
   cobox run --class other -- true
   ```
4. If your apps need large CoW volume fixtures on `ext4` (and `cobox doctor` reports `storage` falling back to `copy`), generate and review the one-time root-assisted Btrfs loopback plan (cobox's daemon never invokes `sudo`):
   ```sh
   cobox init --cow-image
   ```
5. If running `runtime: container` stacks and `cobox doctor` warns about Docker `/16` bridge pools, have the box operator configure `/etc/docker/daemon.json` with `/24` `default-address-pools` before running many concurrent stacks.

## 3. Repository Onboarding Workflow

### Step A — Author `cobox.yaml` (and optional adapter)

- **Tier 2 (declarative shorthand):** omit `adapter:` and declare `processes:` (`runtime: host`) or `services:` (`runtime: container`), plus optional `volumes:`. See [declarative runtime shorthand](../app-contract.md#declarative-runtime-shorthand-schema-1) for exact fields and `COBOX_*` environment variables.
- **Tier 3 (custom adapter):** implement the required lifecycle hooks (`describe`, `start`, `ready`, `stop`) and declare only the optional `capabilities:` your adapter actually implements so absent hooks refuse cleanly instead of returning unknown. See the [app contract](../app-contract.md#3-subcommands) for exact subcommand flags, JSON envelopes, `databases: {}` + `volumes:` support, and [ADR 0011](../adr/0011-fixtures-are-selected-by-recipe-and-inputs.md) for target vs stored `--artifacts` `fixture inputs` digests.

### Step B — Register and Verify Offline

1. Register the repository in your target `config.toml` (an isolated sandbox config during agent validation, or `~/.config/cobox/config.toml` during box onboarding; bind `--postgres`, `--qdrant`, or `--secrets-source` only when required):
   ```sh
   cobox app add /abs/path/to/repo
   ```
2. Run non-destructive black-box contract checks before starting any stack:
   ```sh
   cobox app verify <app-name>
   ```
   Fix every failing check until `manifest`, `adapter_executable`, `describe`, `capabilities`, and `store_bindings` all report `PASS`.
3. Load the new `[apps.<name>]` entry into the daemon:
   - **During agent testing and validation:** restart only your **isolated sandbox daemon** (never start, stop, or restart shared `cobox.service` or `cobox.socket`).
   - **During final box onboarding (human operator):** restart `cobox.service` (`systemctl --user restart cobox.service`) while leaving `cobox.socket` untouched so in-flight requests drain cleanly ([Operating cobox](../operating.md#installing-upgrading-and-developing)).

### Step C — Isolated Smoke Validation

Validate the full lifecycle on an isolated sandbox daemon before merging `cobox.yaml` to `main`:

1. **Cold deploy:**
   ```sh
   cobox deploy --rev HEAD --instance smoke --fork --source /abs/path/to/repo --owner "$USER" --ttl 15m
   ```
   Confirm `state: ready` and probe `base_url` from `cobox ls --json`.
2. **Warm share:** run `cobox deploy --rev HEAD --fork --source /abs/path/to/repo --owner second-actor --ttl 15m` and confirm cobox reuses the running instance with two active leases and zero rebuild.
3. **Pause & resume (when `pause` is supported):** confirm `cobox pause <instance>` refuses while leased, then release all leases, run `cobox pause <instance>`, and verify `cobox resume <instance>` restores the stack with its data intact.
4. **Fixture build, clone & drift (Tier 3 with `fixtures`):**
   ```sh
   cobox fixture build --recipe <recipe> --rev HEAD --source /abs/path/to/repo --owner "$USER"
   cobox deploy --rev HEAD --recipe <recipe> --fork --source /abs/path/to/repo --owner "$USER" --ttl 15m
   ```
   Confirm the cloned deployment serves fixture data immediately without running `fixture prepare`, and verify that editing a corpus input causes `cobox deploy --dry-run --recipe <recipe>` to refuse with `inputs_changed` (exit `3`).
5. **Clean teardown:** release every lease (`cobox release --instance <instance> --owner <owner> --all`), run `cobox destroy <instance>`, and remove any throwaway fixture with `cobox fixture rm <fixture-id>`.

## 4. Common Pitfalls & Fail-Fast Checklist

| Pitfall | Symptom | Fix |
|---|---|---|
| **Unclean `SIGTERM` shutdown** | Cold volume fixture capture refuses with non-zero exit or `SIGKILL` (exit `137`) | Handle `SIGTERM` in the main process (flush DBs, exit `0`, avoid parent/child signal races by using `exec`); run containers with `--init` (automatic in declarative shorthand) |
| **Loopback vs container binds** | Container policy check stops the stack for `0.0.0.0` host publishing, or published host port returns connection reset | Publish **host** ports strictly on `127.0.0.1:<reserved>:<container>` (and bind host-runtime processes to `127.0.0.1` outside the ephemeral range); bind **in-container** listeners to `0.0.0.0:<container_port>` so Docker's loopback forward reaches them |
| **Container restart policy** | Container policy check fails after start | Set `--restart=no` on every cobox-managed container |
| **Uncovered image `VOLUME`** | `cobox app verify` or post-start policy check refuses unlabeled anonymous Docker volumes | Map every `VOLUME` declared by the image in `volumes:` (persistent state) or `tmpfs:` (scratch paths like `/var/run/postgresql`) |
| **Missing `origin/main`** | Revision resolution refuses with `has no origin/main` | Ensure the configured repository has an `origin` remote with fetched `origin/main` (or `origin/HEAD`) |
| **Dirty stdout from adapter** | cobox marks the call **unknown** and refuses destructive or reuse steps | Print one schema-1 JSON object to stdout; route child logs to stderr and keep secrets off stderr |
| **Missing ownership stamps ([ADR 0008](../adr/0008-ownership-is-stamped-on-each-resource.md))** | External container adapter fails policy check or teardown refuses | Apply `cobox/daemon`, `cobox/deployment`, and `cobox/managed-by=cobox` labels at container creation; never sweep resources by name pattern |
| **Missing stored-mode `fixture inputs`** | Fixture build fails before publication or reuse selects stale data | With `--artifacts D`, read only recorded files inside `D`, never the checkout's corpus |
| **Touching shared `cobox.service` during validation** | Disrupts teammates' running deployments and shared admission | Validate on an isolated daemon (`daemon_id`, `state_dir`, `127.0.0.1:<port>`, `pressure_relief = false`); never touch shared `cobox.service` during testing |
| **Unloaded `[apps.<name>]` after `cobox app add`** | `cobox deploy` reports `no applications are configured` or app unknown | Restart the isolated sandbox daemon during validation (or ask the box operator to restart `cobox.service` after final registration) |
