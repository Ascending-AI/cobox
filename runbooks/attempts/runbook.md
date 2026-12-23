# Attempts and time receipts

Follow [runbook rules](../RULES.md). Use the isolated daemon from
[fix and test](../fix-and-test/runbook.md#start-an-isolated-daemon), with its
`ROOT`, `COBOX_CONFIG`, `COBOX_URL`, `NAME` and `UNIT`. Keep all evidence under
`ROOT`. Do not build or ingest a fixture.

1. Run [eval end to end](../eval-e2e/runbook.md) through its eval-job step.
   Keep the deploy response at `$ROOT/deploy.json`. Require readiness and
   fixture verification, and record `fixture_drift.summary`. Inspect the attempt:

   ```sh
   ATTEMPT=$(jq -r .attempt_id "$ROOT/deploy.json")
   curl -fsS "$COBOX_URL/api/attempts/$ATTEMPT" > "$ROOT/deploy-attempt.json"
   jq '{id,outcome,path,instance,fixture_id,fixture_drift_summary,time_receipt}' "$ROOT/deploy-attempt.json"
   ```

   Require the response id, ledger id and requested instance to match,
   `outcome: succeeded`, path `attach`, and the selected fixture and drift summary.
   Require `finished_at` and nonnegative phase durations. Require `cobox_seconds`
   plus `application_seconds` to equal `elapsed_seconds`, within rounding.
   Poll the attempt to completion if the deploy worker is still returning from
   its adapter call. Require `timing_complete` and the reuse walk, queued build
   id, first ready answer and both boundary clock snapshots. A ready deployment
   observed by reconciliation must not finalize a live deploy worker's attempt.

2. Refuse an unknown job class and preserve its HTTP headers and body:

   ```sh
   curl -sS -D "$ROOT/refused.headers" -o "$ROOT/refused.json" \
     -H 'content-type: application/json' "$COBOX_URL/api/jobs" \
     -d '{"class":"no-such-attempt-class","owner":"attempt-validation","argv":["true"]}'
   ATTEMPT=$(jq -r .attempt_id "$ROOT/refused.json")
   curl -fsS "$COBOX_URL/api/attempts/$ATTEMPT" > "$ROOT/refused-attempt.json"
   ```

   Require HTTP 409, matching `Cobox-Attempt-Id` and body id, and a single receipt
   splitting cobox and application time. Ordinary calls must not return a pending
   receipt. Read the attempt for its final receipt. Require a final `refused`
   record with a reason and next command, and no queued job for the rejected class.

3. Submit an explicit failing job through admission, then restart only the
   isolated daemon while its job is in flight:

   ```sh
   curl -fsS -H 'content-type: application/json' "$COBOX_URL/api/jobs" \
     -d '{"class":"other","owner":"attempt-validation","argv":["/bin/sh","-c","sleep 10; exit 7"],"detach":true}' \
     > "$ROOT/failed-job.json"
   JOB=$(jq -r .id "$ROOT/failed-job.json")
   ATTEMPT=$(jq -r .attempt_id "$ROOT/failed-job.json")
   cobox job show "$JOB" --json
   systemctl --user restart "$UNIT"
   curl -fsS --retry 30 --retry-connrefused --retry-delay 1 "$COBOX_URL/api/version"
   cobox job show "$JOB" --json
   curl -fsS "$COBOX_URL/api/attempts/$ATTEMPT" > "$ROOT/failed-attempt.json"
   ```

   Poll the job until terminal before reading its final attempt. Require exit 7,
   `failed`, `reason_code: command_exit`, a next command and a final receipt.
   Require the original attempt id and one final row in the isolated ledger.
   Run the recorded next command and require it to inspect that job:

   ```sh
   NEXT=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["next_command"])' "$ROOT/failed-attempt.json")
   $NEXT --json
   ```

   Expect the same job id and terminal outcome.
   No retry may submit another job. Unknown or transient provider conditions
   must reach their recorded final outcome before judgment.

4. Test [ledger migration compatibility](../ledger-migrations/runbook.md) on an
   isolated copy of a realistic ledger. Open the source with SQLite `mode=ro`
   and use its backup API; never start a daemon or worker on the copied ledger.
   Require unchanged existing rows, a healthy integrity check, no foreign-key
   violations, and readable attempt and request tables or views. Open the
   migrated copy with main's reader and exercise registration, lease creation,
   heartbeat, release and forget only on a new probe row in that copy. Require
   main's reads, writes and cleanup to pass without changing the schema marker.

5. Renew a lease and inspect the ledger before and after the heartbeat:

   ```sh
   uv run --locked python - "$ROOT" <<'PY'
   import sqlite3, sys
   from pathlib import Path
   root = Path(sys.argv[1])
   with sqlite3.connect(root / "state/cobox.db") as connection:
       assert not connection.execute(
           "SELECT id FROM attempt WHERE kind IN ('heartbeat', 'renew_daemon_lease')"
       ).fetchall()
   PY
   cobox heartbeat "$LEASE"
   ```

   Repeat the ledger assertion after the heartbeat. Expect no liveness attempts.

6. Follow the [retarget runbook](../retarget/runbook.md) through an admitted
   failing retarget on the scenario-owned deployment. Preserve the deploy response,
   terminal job and `GET /api/attempts/{attempt_id}` result. Require path `retarget`,
   outcome `failed`, the job's exit code and reason, `reason_code: command_exit`
   for a plain nonzero exit, and `cobox job show <job-id>` as the next command.
   Require a final receipt even if the deployment was degraded or paused afterward.

7. Read the failed attempt's step timeline, diagnose answer and job log:

   ```sh
   curl -fsS "$COBOX_URL/api/attempts/$ATTEMPT" > "$ROOT/detail-attempt.json"
   curl -fsS "$COBOX_URL/api/attempts/$ATTEMPT/diagnose" > "$ROOT/diagnose.json"
   curl -fsS "$COBOX_URL/api/attempts/$ATTEMPT/logs/$JOB" > "$ROOT/job.log"
   ```

   Poll diagnose until `status` is neither null nor `running`; `skipped` is terminal. Require a timed
   cobox step and an admitted job interval with the same attempt id, named fields
   and no raw output in the final record or steps. An app with `diagnose` returns
   `captured`; an app without it returns `unavailable` without adapter-unknown
   state. For a known failed deployment, repeat these reads using its deploy
   attempt id, preserve its `job.stopping` event during teardown, and require the
   failed outcome to remain unchanged. Do not copy these files into an issue or PR.

8. Submit a scenario-owned sleeping job in an available class, wait until its
   API state is `running`, and record `JOB`, `ATTEMPT` and `JOB_UNIT` from that
   response. Kill only that unit:

   ```sh
   systemctl --user kill --kill-whom=all --signal=SIGTERM "$JOB_UNIT"
   curl -fsS "$COBOX_URL/api/jobs/$JOB" > "$ROOT/external-job.json"
   curl -fsS "$COBOX_URL/api/attempts/$ATTEMPT" > "$ROOT/external-attempt.json"
   ```

   Poll both to terminal. Require `end_reason: stopped_externally`, job state
   `failed`, attempt outcome `interrupted` and reason code
   `stopped_externally`. Require no `job.stopping` event or diagnose invocation for
   this job. Repeat with `sleep 600` as the job argv and kill only the wrapper's
   child with SIGKILL, leaving the shell alive:

   ```sh
   CHILD=$(pgrep -P "$(systemctl --user show "$JOB_UNIT" -p MainPID --value)")
   test "$(printf '%s\n' "$CHILD" | wc -l)" -eq 1
   kill -KILL "$CHILD"
   ```

   Require exit 137, state `failed` and `end_reason: stopped_externally`. An
   explicit `sh -c 'exit 143'` job must stay an application failure. Preserve
   systemd's `Result` with the job evidence; `oom-kill` also classes the failure
   as external when available.

9. In a fresh sandbox config, set `[recording]` to small `log_max_bytes`,
   `diagnose_max_bytes` and `detail_retention` values before submitting a noisy
   failing job. Use stdout larger than each byte cap and preserve the reads from
   step 7 before expiry. Require retained allocated log bytes at most the cap plus two filesystem blocks
   after a maintenance tick, with the head, final error and a cut marker intact.
   Run a second noisy job across several recovery ticks, preserving CLI output:

   ```sh
   cobox run --class other --owner attempt-log-stream -- python3 -u -c '
   import sys,time
   for batch in range(22):
       sys.stdout.write("".join(f"{batch*1000+n:08d} "+"x"*990+"\n" for n in range(1000)))
       sys.stdout.flush()
       time.sleep(.3)
   ' > "$ROOT/stream.out" 2> "$ROOT/stream.err"
   python3 - "$ROOT/stream.out" <<'PY'
   import re, sys
   from pathlib import Path
   output = Path(sys.argv[1]).read_text()
   numbers = [int(n) for n in re.findall(r"^(\d{8}) ", output, re.M)]
   assert numbers and numbers == sorted(set(numbers))
   assert output.count("[... log trimmed ...]") == 1
   assert len(output.encode()) <= 22_000_000 + len("\n[... log trimmed ...]\n")
   PY
   JOB=$(sed -n 's/^cobox job //p' "$ROOT/stream.err")
   curl -fsS -D "$ROOT/cursor.headers" "$COBOX_URL/api/jobs/$JOB/log?since=0" > "$ROOT/cursor.out"
   OFFSET=$(awk 'tolower($1)=="cobox-log-offset:" {print $2}' "$ROOT/cursor.headers" | tr -d '\r')
   curl -fsS "$COBOX_URL/api/jobs/$JOB/log?since=$OFFSET" > "$ROOT/cursor-empty.out"
   test ! -s "$ROOT/cursor-empty.out"
   ```

   Require one cut marker and increasing numbered output without repeats. Require
   no bytes on the second offset read after completion, and the same cursor
   behavior on the linked attempt-log route.
   Require the log API response at most the cap, diagnose bytes at
   most its cap with `truncated` set, and the original failure exit status.
   Keep a retained build's log if this sandbox already has a retained build;
   never build or ingest to create one for this check.

   Poll the attempt until `detail.expired_at` is set. Require empty `steps`,
   diagnose status `expired`, an empty log response and no log file. The final
   outcome, reason and receipt must survive unchanged. For a failed deploy group,
   wait for the owner-target session to close, or complete a successful attempt
   for that same target before waiting for retention. Other actions close at
   their attempt's completion. Preserve pass/fail evidence under `ROOT`.

10. Submit `sh -c 'sleep 30 & exit 0'` through admission. Require completion and
    slot release before the background sleep ends. Submit a job with a TERM
    handler that prints throughout slow cleanup. Wait for its ready marker,
    cancel through cobox and require its final cleanup marker in the log.
    Preserve unit identity, stop event and final job and attempt records.

11. Complete eval end to end's cleanup. Stop only `$UNIT`, verify the shared
   daemon's recorded PID and invocation id are unchanged, and preserve the
   isolated ledger and response evidence. Report pass or fail for deploy,
   refusal, failure, restart continuity, migration and cleanup.

## Job failure guidance

Run these checks against the isolated daemon independently when changing only
job failure guidance. No deployment or fixture is required. Preserve submission,
terminal job and final attempt responses under `ROOT`.

1. Submit a detached command that resolves and exits with a command-not-found
   status after producing output:

   ```sh
   cobox --json run --class eval --owner attempt-guidance --detach \
     -- sh -c 'echo ran; exit 127' > "$ROOT/resolved-job.json"
   ```

   Poll the submitted job until terminal, then its attempt until final. Require
   output `ran`, exit `127`, `reason_code: command_exit` and fallback next-command
   provenance. Plain `cobox job show ID` must print the recorded error. Repeat
   with `sh -c 'echo ran; cobox-nonexistent-inner-tool'` and require the same
   classification.

2. Create a caller-only executable outside the daemon's `PATH`:

   ```sh
   mkdir "$ROOT/caller-tools"
   cat > "$ROOT/caller-tools/guidance-tool" <<'SH'
   #!/bin/sh
   [ "$2" = --no-publish ] || exit 9
   printf '%s\n' "$1"
   SH
   chmod 700 "$ROOT/caller-tools/guidance-tool"
   export PATH="$ROOT/caller-tools:$PATH"
   ARG=$(python3 -c 'print("long quoted argument " * 80, end="")')
   cobox --json run --class eval --owner attempt-guidance --detach \
     -- guidance-tool "$ARG" --no-publish > "$ROOT/unresolved-job.json"
   ```

   Poll the job and attempt to final. Require `job_environment_missing_path`,
   explicit guidance provenance and a bounded reason. Parse `next_command` with
   `shlex.split`; require the complete quoted argument and final `--no-publish`.
   Plain `job show` must include the error and retry command. Execute the parsed
   command with the caller's environment; require success and the full argument
   in output. Wait for every scenario job to finish before stopping the isolated
   unit, and verify the shared daemon's recorded identity is unchanged.
