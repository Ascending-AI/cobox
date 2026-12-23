# cobox lifecycle workers survive daemon restarts

Follow [runbook rules](../RULES.md). This scenario owns an isolated daemon,
configuration, state directory, loopback port and throwaway deployment. It reads
shared infrastructure and protects every existing instance in its own config.
Never restart `cobox.service` or mutate another owner's deployment. The driver
uses the tested checkout's interpreter and a separate daemon lock.

1. Choose an instance name whose ports collide with no instance that is not
   `gone` in `cobox ls --json`; the app's adapter derives ports from the name
   (for example, from a name hash such as `cksum(name) % 1000`). From the repository root,
   run:

   ```sh
   cobox run --class build --cwd "$PWD" --env PATH="$PATH" --env HOME="$HOME" \
     --env COBOX_APP_CHECKOUT="$COBOX_APP_CHECKOUT" --env COBOX_RUNBOOK_INSTANCE=NAME \
     -- uv run --locked python runbooks/lifecycle-workers/live.py
   ```

   cobox jobs receive only the environment passed with `--env`. Without
   `COBOX_RUNBOOK_INSTANCE` the driver picks a random name, which can collide.
   Expect an evidence directory under `/tmp/cobox-lifecycle-live-*`. The driver
   checks adapter-declared ports against recorded and listening ports, starts its own systemd daemon unit and deploys
   a cobox fork without a fixture. Expect readiness and release of the scenario
   lease before lifecycle checks. No ingestion occurs.

2. The driver adds a scenario-owned workload whose termination and readiness
   can hold a lifecycle operation open. It posts a pause, waits for its worker
   to run, and restarts only the isolated daemon with
   `systemctl --user restart DAEMON_UNIT`. Expect a changed daemon PID and the
   same live worker PID. A repeated pause request must return the same operation
   ID. Poll `GET /api/operations/ID` for success and require deployment state
   `paused`, a completed pause snapshot and a finish timestamp.

3. The driver posts resume and holds the scenario workload unready during the
   isolated daemon restart. Expect the same worker PID and operation ID. The
   driver releases that workload's readiness gate. Require the operation to
   finish successfully with deployment state `ready` and the supervisor detached.

4. The driver sets a host memory ceiling above available memory in its own
   config and queues a harmless `true` command. Expect a pressure pause worker
   and its durable admission evidence. Restart the isolated daemon while that
   worker runs. Require successful pause, the same worker PID, and exactly one
   relief operation across subsequent admission observations. Cancel only the
   scenario's queued job and restore its isolated config.

5. The driver resumes its deployment, releases the workload readiness gate,
   and posts destroy. Restart the isolated daemon during teardown. Require
   the same worker PID, operation success, ledger state `gone`, and absence of
   the scenario namespace. Expect the driver to stop its own daemon and retain
   logs, ledger and `evidence.json` in the printed evidence directory.

6. Check checkout contention and teardown before `describe` through isolated
   daemon subprocesses with fake infrastructure:

   ```sh
   cobox run --class other --cwd "$PWD" --env PATH="$PATH" -- \
     uv run --locked pytest --confcutdir=tests/conformance --override-ini addopts= \
     tests/conformance/test_contract.py::test_deploy_refuses_a_checkout_held_by_another_live_row \
     tests/conformance/test_contract.py::test_destroy_removes_a_degraded_deploy_that_was_never_described \
     tests/conformance/test_contract.py::test_destroy_reports_incomplete_app_cleanup_and_supports_retry
   ```

   Expect a second deploy into an occupied checkout to return HTTP `409`, naming
   its holder and a next step. Destroy must turn a degraded, never-described row
   `gone`. Each test owns its config, state, port and daemon lock.
   Failed app cleanup must exit nonzero, name the destroy retry and keep its
   incarnation, checkout and lease. Retrying after the app recovers must finish
   destroy, including when the request keeps data.

Record pass or fail for pause, resume, pressure relief and destroy. Include
operation IDs, unit names, daemon and worker PIDs, finish timestamps, terminal
ledger states and the evidence directory. On failure, inspect the operation
error and its unit log; clean up only this scenario's instance through the
isolated daemon before stopping it.
