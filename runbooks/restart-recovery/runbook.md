# cobox restores claims and reconciles job units across daemon crashes

Follow [runbook rules](../RULES.md). Run from the repository root with a user
systemd manager available. This scenario owns a private config, ledger, loopback
port, daemon lock and transient units. It seeds a reservation in a disposable
Git checkout; it creates no Kubernetes deployment and selects no fixture.
Build slots are disabled so a retarget worker cannot mutate a deployment.
Generic jobs execute harmless commands in real systemd units.

1. Run the validation driver through the pinned environment:

   ```sh
   uv run --locked python \
     runbooks/restart-recovery/validate.py run
   ```

   Expect an `Evidence:` line naming a new `cobox-restart-recovery.*` directory
   in the temporary directory and a `PASS` line for each gate below. The driver enables
   `COBOX_RESTART_TEST_PAUSE_DIR` only for its isolated daemon. It waits for
   each pause marker to contain that daemon's PID, sends SIGKILL, and starts
   the same private daemon without the marker.

   | Gate | Expected evidence |
   | --- | --- |
   | Crash inside the claim/job transaction | Original state and notes; no committed claim, lease or job |
   | Committed claim without a job | Restored state and notes; released lease; recovery event naming the missing job |
   | Retarget launching without a unit | Failed job naming the unstarted unit; restored deployment; released lease |
   | Queued retarget at startup | Cancelled job and restored claim; released lease |
   | Orphan on a reconcile pass | Restored deployment and released lease |
   | Generic launch interrupted before unit creation | Requeue event, successful command and one execution |
   | Generic launch interrupted after unit creation | Same systemd invocation, held slot, successful command and one execution |
   | Duplicate launch with the same job unit name | systemd refuses the duplicate |
   | Unit without a job row | Orphan event and unchanged running invocation |

2. Read the evidence directory printed by the driver:

   ```sh
   cat "$EVIDENCE/scorecard.json"
   cat "$EVIDENCE/events.json"
   cat "$EVIDENCE/daemon-journal.txt"
   ```

   Set `EVIDENCE` to the printed directory. Require every scorecard result
   to be `PASS`, including the fixture drift summary. Require recovery reasons
   in the events and SIGKILL exits in the daemon journal. A failed assertion
   aborts the scenario and retains its evidence.

3. Require the cleanup line to name the same private directory. The driver
   stops only its isolated daemon and owned jobs, including on failure. It
   retains the ledger, logs, scorecard and events for inspection. The shared
   cobox daemon, ledger and deployments receive no mutations.

For host reboot and supervisor loss, run [supervisor recovery](../supervisor-recovery/runbook.md). Daemon restart preserves live units; host reboot requires fresh attachment and readiness observations, followed by a named deploy when recovery is eligible.
