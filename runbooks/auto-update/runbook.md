# Build, switch and repair a cobox release

Follow [runbook rules](../RULES.md). This scenario uses the checkout's fake app
and a private ledger, daemon lock and loopback socket. It runs Git and uv
against local candidate commits and starts real cobox HTTP processes. A
service-control stand-in owns those subprocesses. No command reaches the
user systemd manager, and no deployment or admission runs. Validate main and
CI selection separately with the [discovery runbook](../update-discovery/runbook.md).

1. From the repository root, commit the revision under test. Create an empty
   directory for the validation.

   ```sh
   git status --short
   UPDATE_TEST_ROOT=$(mktemp -d /tmp/cobox-auto-update.XXXXXX)
   uv run --locked python runbooks/auto-update/validate.py "$UPDATE_TEST_ROOT"
   ```

   Expect a JSON result with the revisions and the sequence of daemon starts.
   The first release starts from the committed checkout. The stale lock stops
   the build before the daemon restarts. A healthy candidate passes the
   version and jobs probes and becomes confirmed. A later candidate commits
   a compatible migration, then fails the jobs probe. cobox flips back and
   starts the confirmed release with Git and uv unavailable during the switch.
   The old process opens the migrated ledger and reads the trial's write.
   A candidate with an incompatible reader floor is recorded and never starts.

2. Inspect the records and the daemon log. The driver stops the private
   daemon before exiting, including after a failed assertion.

   ```sh
   cat "$UPDATE_TEST_ROOT"/{stale_lock,good,unhealthy,incompatible}.json
   cat "$UPDATE_TEST_ROOT/state/releases.json"
   readlink "$UPDATE_TEST_ROOT/state/current"
   ```

   Expect `failed`, `updated`, `rolled_back` and `skipped`, respectively.
   The pointer and confirmed record agree on the healthy candidate. Inspect
   `daemon.log` if a gate failed. No fixture drift summary applies because
   the scenario creates no deployment.

3. Use the temporary-HOME tests for the repair script's lock, refusal and
   service-control behavior. They pass a fake `systemctl` to the installed script.

   ```sh
   uv run --locked pytest -q tests/test_install.py -k repair
   ```

   Expect repair to select the previous confirmed release or undo an
   interrupted trial. The tests also check that it refuses an isolated shell
   and leaves the pointer alone when an update holds the lock.

4. After retaining the evidence, remove the disposable directory.

   ```sh
   uv run --locked python -c 'import shutil, sys; from pathlib import Path; p = Path(sys.argv[1]); assert p.parent == Path("/tmp") and p.name.startswith("cobox-auto-update."); shutil.rmtree(p)' "$UPDATE_TEST_ROOT"
   ```
