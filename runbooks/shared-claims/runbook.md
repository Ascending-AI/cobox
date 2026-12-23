# Shared claims survive ambiguous submission and restart

Follow [runbook rules](../RULES.md). This scenario uses real shared and isolated
HTTP daemons with private ledgers, ports and locks, and harmless jobs in real
systemd user units. The shared role is a scenario-owned stand-in, admitted with
its child through the outer cobox job. No deployment or fixture is selected.

1. Check shared `cobox status --json` for passing capacity ceilings. From the
   repository root, choose a fresh absolute evidence directory and admit the
   driver, forwarding the worker environment:

   ```sh
   cobox run --class other --owner shared-claims --cwd "$PWD" \
     --env PATH="$PATH" --env HOME="$HOME" -- \
     uv run --locked python runbooks/shared-claims/validate.py run "$EVIDENCE"
   ```

   Expect each gate below to print `PASS`. Each pair has its own config, state,
   loopback ports and daemon lock. Admission ticks are driven explicitly through
   scenario-only routes. A middleware gate delays the first shared create before
   commit beyond the isolated client's transport timeout. Later requests continue.
   The legacy peer runs the parent of the commit that introduced claim support;
   an uncommitted implementation uses `origin/main`. `COBOX_CLAIMS_BASE` can select
   an explicit older revision when forwarded through the outer job.

   | Gate | Expected result |
   | --- | --- |
   | Late commit after timeout | Local job stays queued, repeats one identity, then succeeds through a real watcher unit; one holder is released |
   | Cancel before create | Cancel creates a terminal tombstone; releasing the delayed create cannot start a watcher |
   | Restart mid-submission | The replacement closes the earlier identity before raising the queued job's generation; late create returns the earlier tombstone |
   | Legacy shared version | A version answer without the support declaration uses ordinary job submission, observation and cancellation |

2. Read `scorecard.json`, each pair's `versions.json`, `jobs.json`, `claims.json`,
   `http.jsonl`, `processes.jsonl`, `units.jsonl` and daemon logs. Require matching source paths,
   a durable identity and generation before shared effects, release acknowledgement,
   and terminal scenario holders. No fixture is selected; its drift summary is
   `inapplicable`.
3. Require `shared-service-before.txt` and `shared-service-after.txt` to match.
   The driver cancels only its own jobs through cobox, then stops only its own
   daemons. Inspect the retained evidence on any failed gate before changing code.
