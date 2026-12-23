# cobox serializes ledger decisions through a daemon restart

Follow [runbook rules](../RULES.md). Run from the repository root. This scenario
uses an isolated systemd cobox daemon, config, SQLite ledger, loopback port and
unit name. Discovery's host observations and readiness responses are synthetic;
`Discovery.reconcile`, ledger operations, HTTP health checks, SQLite locking and
systemd restart are real. Qdrant promotion uses a disposable Docker container
with its own storage and loopback port. The throwaway deployment exists only in
this ledger. No Kubernetes workloads, fixtures, builds or shared deployments are
involved. Docker and the user systemd bus must be available.

1. Create an empty evidence directory and run the [probe](probe.py) in the pinned
   environment:

   ```sh
   export COBOX_APP_CHECKOUT=/path/to/disposable/app-checkout
   export LEDGER_PROBE_ROOT=$(mktemp -d -t cobox-ledger-races.XXXXXX)
   uv run --locked python \
     runbooks/ledger-concurrency/probe.py run "$LEDGER_PROBE_ROOT"
   ```

   Expect a private unit named for the directory, an unused loopback listener,
   and a config and state directory beneath `LEDGER_PROBE_ROOT`. Admission and
   pressure relief are disabled. The shared daemon and ledger remain untouched.

2. Inspect `result.json` and `daemon.log`. Require `locked_read=pass` and
   `restart_with_waiting_pause=pass`, with distinct systemd invocation IDs: a
   pause requested while discovery's guarded state write holds the ledger, after
   reading the row it decides from, commits after the daemon restarts and stays
   `stopping` through reconciliation.

   ```sh
   cat "$LEDGER_PROBE_ROOT/result.json" "$LEDGER_PROBE_ROOT/daemon.log"
   ```

   Expect no reconciliation error. A failed assertion aborts the probe and retains
   its evidence; never substitute a shared cobox restart to complete the check.

3. Inspect the lifecycle and event evidence:

   ```sh
   cat "$LEDGER_PROBE_ROOT/claims.json" "$LEDGER_PROBE_ROOT/events.json"
   ```

   Require `pause_resume_retarget_loop=pass` and `events_and_integrity=pass`:
   pause, resume and retarget claims made while discovery reconciles each survive
   later reconciles, every decision is accepted, each completion and lease release
   has one event, and SQLite integrity and foreign-key checks pass. Retarget only
   claims and releases its lease; no build is scheduled. Fixture drift is absent.

4. Inspect the promotion race evidence:

   ```sh
   cat "$LEDGER_PROBE_ROOT/promotion-pause.json" "$LEDGER_PROBE_ROOT/result.json"
   ```

   Require `qdrant_promotion_pause_restart=pass`. The probe promotes a cold
   collection against Qdrant and holds the recovery write after reading a
   demotion claim. It completes that claim, commits a pause, restarts the private
   daemon, and releases the held promotion. Require distinct promotion restart
   invocation IDs, green collection placement matching the recorded spec, and a
   deployment that stays `paused` with its readiness timestamp unchanged.
   The `deployment.state_change_skipped` event whose reason is Qdrant promotion
   recovery must identify the observed demotion claim and the committed pause.
   Discovery's own skipped ready transitions, recorded while claims are held,
   carry no reason. The shared daemon invocation ID must be unchanged.

5. Verify cleanup and retain evidence outside the checkout:

   ```sh
   env XDG_RUNTIME_DIR=/run/user/$(id -u) \
     DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/$(id -u)/bus \
     systemctl --user is-active "$(basename "$LEDGER_PROBE_ROOT").service"
   docker ps -a --filter "name=$(basename "$LEDGER_PROBE_ROOT")-qdrant" \
     --format '{{.Names}}'
   ```

   Expect `inactive` with a nonzero exit status. The probe stops its private unit,
   removes the unit file, and marks its ledger-only deployment `gone` on success
   or failure. The evidence directory remains for inspection. Remove only that
   directory when evidence collection is complete. The container query must
   return no names; the probe removes its private Qdrant container and storage.
