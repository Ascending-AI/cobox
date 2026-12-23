# cobox measures Qdrant stalls and manages allocator relief

Follow [runbook rules](../RULES.md). Run the pressure admission scenario against
an isolated daemon. It reads shared Qdrant without changing its limits,
collections or placement. The allocator relief scenario below has no driver
script: provision its disposable deployments through the isolated daemon.

## Pressure admission: isolate and measure

1. From the cobox checkout under test, create a temporary configuration,
   independent state and unused loopback port. Copy the box's `[infra]`
   locators from the shared config; without them the PostgreSQL ceiling fails
   closed and holds every job:

   ```sh
   export XDG_RUNTIME_DIR="/run/user/$(id -u)"
   export DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
   export CHECK_SHARED_PID=$(systemctl --user show cobox.service -p MainPID --value)
   export CHECK_ROOT=$(mktemp -d /tmp/cobox-qdrant-pressure.XXXXXX)
   export CHECK_REPO="$PWD"
   export CHECK_UNIT="cobox-qdrant-pressure-$(basename "$CHECK_ROOT")"
   export COBOX_CONFIG="$CHECK_ROOT/config.toml"
   export COBOX_URL="http://127.0.0.1:$(python -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
   cat >"$COBOX_CONFIG" <<EOF
   repository = "$COBOX_APP_CHECKOUT"
   state_dir = "$CHECK_ROOT/state"
   daemon_id = "sqd1"
   bind = "${COBOX_URL#http://}"
   pressure_relief = false
   [classes.other]
   enabled = false
   [ceilings]
   qdrant_memory_pressure_max_percent = 1.0
   qdrant_memory_pressure_window_seconds = 60
   EOF
   uv run --locked python -c 'import json, sys, tomllib; infra = tomllib.load(open(sys.argv[1], "rb"))["infra"]; print("[infra]", *(f"{k} = {json.dumps(v)}" for k, v in infra.items()), sep="\n")' "$HOME/.config/cobox/config.toml" >>"$COBOX_CONFIG"
   systemd-run --user --collect --unit="$CHECK_UNIT" \
     --property="WorkingDirectory=$CHECK_REPO" \
     --setenv="PATH=$PATH" --setenv="HOME=$HOME" \
     --setenv="COBOX_CONFIG=$COBOX_CONFIG" \
     uv run --locked python -c \
     'import os; from pathlib import Path; from cobox.daemon import serve; serve(test_lock_path=Path(os.environ["COBOX_CONFIG"]).with_suffix(".lock"))'
   ```

   Poll `uv run --locked cobox status --json` until it
   responds and `qdrant_memory_pressure.max_events_per_second` is non-null.
   Require the daemon's `/api/version` source to equal this checkout's
   `src/cobox`, its bind and ledger to match the temporary config,
   and every other ceiling to pass. Require the isolated daemon to exclude box-stamped deployments. Abort on a port race. The private lock
   argument is only for isolated validation; never use the shared lock or
   ledger, or restart `cobox.service`.
2. Run `uv run --locked cobox status --json` and compare
   `qdrant_memory_pressure` with `kubectl -n "$QDRANT_NAMESPACE" get pods -l
   "$QDRANT_POD_LABEL" -o json`, using the namespace and selector from `[infra]` and the named cgroup's `memory.pressure` and
   `memory.events`. Require the single running pod UID, nonnegative event
   rates, PSI `some avg10/avg60` and observation time. Preserve the output.
   Queue `uv run --locked cobox run --class other --detach
   -- true` and retain its job ID. Require it queued only on `classes.other`.
   This disabled-class hold keeps the harmless job available while the pressure
   window is established.

## Pressure admission: hold and release

1. Set only the temporary config's `qdrant_memory_pressure_max_percent` below
   the measured `some_avg10`. Use `-0.1` when the reading is zero; this
   deliberately forces a hold without generating shared pressure. Poll status and
   the job with `uv run --locked cobox job show ID --json`.
   Before the configured sustained window completes, require no pressure
   hold. If PSI falls below the threshold, the sustained window must reset.
   Never create shared load or change Qdrant to obtain a pass.
2. Once `qdrant_pressure_sustained_seconds` reaches the configured window,
   require the job to remain queued with
   `held_details[].ceiling = qdrant_memory_pressure_max_percent`. Read
   `uv run --locked cobox events --json`. Require the
   job's `job.held` event to contain PSI, event totals/rates, sample interval,
   cgroup path, pod UID, observation time, elapsed window and configured
   threshold in its hold and decision snapshot. Poll through further probe
   times and require one event for the unchanged pressure cause. Require no
   `admission.demote_requested` or `admission.pause_requested` event.
3. Set `enabled = true` under `[classes.other]` in the temporary config.
   Require the job to remain queued on pressure despite the class being
   enabled. Raise only the pressure
   threshold above the live reading, up to `100`. Poll the same job to
   `succeeded`, with `exit_code = 0`, empty `held_details` and a cleared
   `job.held` event containing passing pressure inputs. Abort on another
   ceiling; do not change shared workloads to force admission.
4. Run `systemctl --user stop "$CHECK_UNIT"` and require the isolated unit
   stopped. Run `test "$(systemctl --user show cobox.service -p MainPID --value)" = "$CHECK_SHARED_PID"`.
   Require the shared daemon's PID unchanged. Preserve the
   temporary ledger and recorded outputs outside the repository for review.
   There are no scenario deployments to destroy and no fixture drift result;
   this scenario does not select a fixture.

## Allocator relief: establish candidates

The scenario owns two disposable cobox deployments with app data, custom
tenant shard keys, and an isolated daemon at the revision under test. Use
temporary config/state and an unused loopback bind. Read Qdrant through a
scenario-owned port-forward. Never edit another owner's deployment. When box
capacity allows only one throwaway deployment, run the steps with OLD alone and
record the OLD-before-NEW ordering gate as not run.

1. Start the isolated daemon with `pressure_relief=false` and a short positive
   `gc_grace`. Deploy OLD and NEW through it. Require ready,
   unprotected cobox deployments with disposable fixtures. Require qualified instance names and exclude box-stamped deployments.
2. Seed distinguishable documents in separate tenants. Require the app to return
   only each tenant's own content. Record collection names, aliases, exact point
   counts, shard keys, quantization type/options and placement. Read each deployment's recorded `qdrant.collections[].spec` and compare its placement with the live config.
3. Use OLD before NEW, release only their scenario leases, then pin and pause
   OLD. Require unchanged Qdrant data and placement. Wait for `gc_grace` since
   creation, readiness and last use, with no live work or unfinished fixture
   builds on either instance.

## Allocator relief: trigger demotion

1. Read a fresh allocator/pod-limit snapshot. Lower only the temporary Qdrant
   ceiling below the measured ratio and queue an unrelated `other` job. Require
   `job.held` to carry allocator bytes, limit, timestamp and configured fraction.
   With relief off, require unchanged placement and no demotion.
2. Enable relief. Require `admission.demote_requested` and `succeeded` on OLD,
   with the held job, LRU inputs and collection names. Require OLD still paused.
   Inspect live configs for cold quantization and disk/cold HNSW, all green.
   Quantization type/options, vectors, payload indexes, aliases, counts and
   shard keys must match the baseline. Disable relief after the first success
   if the threshold permits another demotion.
3. Require a probe newer than completion before further Qdrant relief. If the
   threshold still holds, restore the temporary ceiling and require the exact
   queued job to succeed. Do not alter shared workloads to obtain a pass.

## Allocator relief: restart and renew use

1. Restart only the isolated daemon. Resume OLD and require green placement
   matching its recorded spec before workloads or readiness. Require
   unchanged live quantization type/options and tenant data, plus the usual
   pause-record cleanup and detached deployment behavior.
2. Repeat on a running scenario deployment, demoting then taking a new lease
   through the API. Require spec placement and green before the lease response.
   Release that lease, demote again, then request an unnamed matching deploy.
   Require sharing to promote and keep the deployment's data and identity.
3. With a fake Qdrant transport, fail a later collection PATCH or keep it yellow
   through the deadline. Require degraded, a retry note and a failed change
   event. Restart and retry resume or lease acquisition. Require re-reading live
   options and re-applying spec placement, without any saved-settings table.
   No live fake exists; `tests/test_qdrant_memory.py` covers this step.
4. In the isolated daemon, fake unavailable metrics or pod limit with every
   other ceiling passing. Queue unrelated work and require admission plus
   `admission.qdrant_measurement_unavailable`. Repeated ticks must not emit a
   warning per tick or trigger demotion. A breached host/PostgreSQL ceiling
   must still hold admission normally.

Repeat tenant query assertions and preserve events and before/after configs.
Destroy the scenario deployments through the isolated daemon, then stop it.
The [retarget runbook](../retarget/runbook.md) covers target-spec promotion.
