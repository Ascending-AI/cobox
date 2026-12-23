# cobox clients wait through daemon restarts

Follow [runbook rules](../RULES.md). Use the helper below to measure the
socket, service and clients, then assert its evidence. It creates a temporary
config, state directory, loopback port and uniquely named systemd user units.
The config copies the box config's `[infra]` locators; without them the
PostgreSQL ceiling reports unavailable and holds the helper's job.
It uses an isolated daemon lock under the isolated-daemon exception. It reads
host capacity and discovery but submits only its own harmless log-producing
job. Never restart the shared `cobox.service`, run GC, or create deployments.

1. From the repository root, run the measurement helper:

   ```sh
   XDG_RUNTIME_DIR=/run/user/$(id -u) \
     uv run --locked python runbooks/socket-restart/validate.py
   ```

   Expect `isolation and readiness` to pass with a distinct socket name, service
   name and port, the tested code identity, observed PostgreSQL connection
   counts, and the shared daemon's PID.
   Abort if machine ceilings hold admission. The helper prints the evidence
   directory; retain its `evidence.json`, `stream.log`, `stream.err` and
   `journal.log` for the following gates.

2. Read `evidence.json` and `stream.log`. Expect `attached log stream` to name
   one scenario-owned job. The helper runs the actual attached `cobox run`
   command while an HTTP client polls that same job.

3. Assert each `queued connection and continuing clients` gate passes. The
   helper restarts only the isolated service repeatedly and holds its startup
   behind a scenario-owned file. While the service is activating, it opens a
   TCP connection, sends an HTTP request, and requires that response to wait
   until startup is released. Expect HTTP success containing the tested code
   identity, the socket active throughout, increasing polling counts and log
   bytes, and no client error. This gate cannot pass from client retries alone:
   the raw connection must succeed during the restart.

4. Assert `in-flight request drains during SIGTERM` passes. An accepted request
   waits on another scenario-owned file while the daemon is deactivating. The
   helper releases it and requires its expected JSON response before the
   restart completes. Inspect `journal.log` for successful shutdown and
   startup; fail on a stop timeout or startup error.

5. Assert `job completes with complete log and no client errors` passes. Expect
   the job succeeded, the attached CLI exited successfully, log sequence numbers
   are consecutive with a final completion marker, and the poll loop reported
   no errors. `stream.err` contains only the job identifier.

6. Assert `blocked request reaches graceful deadline` passes. A raw probe
   enters a handler that waits indefinitely. Stopping the isolated service must
   cancel that probe at the graceful deadline and finish within the unit's stop
   timeout, with systemd reporting success. Expect a closed probe connection or
   HTTP failure and the corresponding graceful-timeout log. The helper restores
   the isolated service for cleanup.

7. Assert `cleanup and shared daemon unchanged` passes. Expect the shared PID
   unchanged, the helper's job terminal, and only its own socket and service
   stopped and removed. The helper retains its temporary evidence and ledger
   for inspection. Record pass or fail per gate with the job ID, unit names,
   queued HTTP results, polling counts and log sequence evidence.
