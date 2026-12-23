# cobox holds jobs through transient provider failures

Follow [runbook rules](../RULES.md). This scenario uses a loopback provider
stub, an isolated cobox daemon with its own config, state, port and lock, and
a harmless echo job in a real systemd user unit. It creates no deployment or
fixture. The shared cobox service is outside the scenario.

1. From the checkout under test, run:

   ```sh
   uv run --locked python runbooks/provider-holds/live.py
   ```

   Expect the daemon's code identity to match the checkout and `initial_hold`
   to show a queued job with the stub's transient provider reason.
2. Expect `long_hold` to show the same queued job held beyond fifteen minutes,
   without an error. The driver advances only the isolated ledger's hold start
   time and shortens the isolated daemon's provider recheck interval.
   Expect `cobox jobs` output to show the elapsed hold and the stub's updated
   reason, `provider recovering`.
3. Expect `finished` to show admission, success and exit code zero after the
   stub returns a healthy route. Expect the job log to contain exactly
   `provider-recovered`, empty hold fields, and provider and hold events in
   the evidence output.
4. Expect `PASS` confirming daemon shutdown and removal of the temporary
   config, state and lock. Record the job ID, long hold reason and final state
   from stdout. A failed assertion aborts the scenario and prints daemon logs;
   cleanup cancels only the scenario's job and terminates only its daemon.
