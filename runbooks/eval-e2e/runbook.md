# Eval end to end

Follow [runbook rules](../RULES.md). This scenario deploys the app's main branch with a small ready fixture on an isolated daemon, runs an eval-class job against it the way the eval server does, and destroys it. It proves deploy, fixture attach and verification, leases, the provider gate, job admission and destroy cleanup together. It creates one throwaway deployment and changes nothing else.

1. Set `COBOX_APP_CHECKOUT` to the app checkout the shared daemon uses (`repository` in `~/.config/cobox/config.toml`) and fetch its main. Pick a small ready fixture:

   ```sh
   git -C "$COBOX_APP_CHECKOUT" fetch -q origin main
   REV=$(git -C "$COBOX_APP_CHECKOUT" rev-parse origin/main)
   cobox fixture ls
   ```

   Pick a small `ready` fixture (for example, the newest ready smoke fixture). Set `FIXTURE` to its id.
2. Start an isolated daemon with that fixture and choose a throwaway name, following [start an isolated daemon](../fix-and-test/runbook.md#start-an-isolated-daemon). Set `NAME` to the qualified `<id>-<name>` and check that name's ports. The sandbox borrows `$FIXTURE` through its owner at deploy.
3. Dry-run the deploy:

   ```sh
   cobox deploy --rev "$REV" --instance "$NAME" --fixture "$FIXTURE" --fork --owner e2e --ttl 1h --dry-run --json
   ```

   Expect `action: attach` and a `fixture_drift.summary`. Record the summary for the report.
4. Deploy and time it:

   ```sh
   time cobox deploy --rev "$REV" --instance "$NAME" --fixture "$FIXTURE" --fork --owner e2e --ttl 1h --json > "$ROOT/deploy.json"
   cobox show "$NAME" --json
   ```

   Expect exit 0, `state: ready` and `fixture_verification: ok`. Check the deploy JSON and `cobox ls --json` both show the qualified instance name. The shared daemon excludes the sandbox's stamped stack, and the sandbox excludes the box's stamped stacks. The deploy waits for the app to build and start; if `cobox show` stays `starting`, read the app's own logs (its supervisor or service logs) before assuming cobox is stuck.
5. Run an eval-class job against the deployment, as the eval server does: a lease, then a job naming the deployment so the provider gate applies.

   ```sh
   LEASE=$(cobox lease "$NAME" --owner eval-e2e --ttl 30m --purpose "eval job")
   DEPLOYMENT=$(cobox show "$NAME" --json)
   HEALTH="$(printf %s "$DEPLOYMENT" | jq -r '(.recorded_ingress_url // .ingress_url)')/api/health"
   APP_HOST=$(printf %s "$DEPLOYMENT" | jq -r .app_host)
   JOB_RESPONSE=$(curl --fail-with-body -sS "$COBOX_URL/api/jobs" -H 'content-type: application/json' \
     -d "$(jq -n --arg n "$NAME" --arg u "$HEALTH" --arg h "$APP_HOST" '{class:"eval", owner:"eval-e2e", deployment_instance:$n, argv:["curl","-sSf","-H",("Host: " + $h),$u]}')") || { printf '%s\n' "$JOB_RESPONSE" >&2; exit 1; }
   JOB=$(printf %s "$JOB_RESPONSE" | jq -r .id)
   cobox job show "$JOB" --json
   curl -s "$COBOX_URL/api/jobs/$JOB/log"
   ```

   Connect through `recorded_ingress_url` and route with the `app_host` Host header, so the job does not need application DNS. `ingress_url` is the fallback for a deployment without a recorded connection address. A refused submission prints cobox's response body with its reason and next command, then exits with failure. Curl writes connection and HTTP failures to the job log.

   Poll `cobox job show` until the job finishes. Replace `/api/health` with the app's own health route if it differs. Expect a `provider.check.ok` event for the deployment in `cobox events`, then `succeeded` and the app's health answer in the log. A job held on the provider gate shows `held_reason` and runs once the adapter's provider check passes.
6. Record the deployment's resources, release every lease and destroy:

   ```sh
   cobox show "$NAME" --json > "$ROOT/$NAME.json"
   cobox release "$LEASE"
   cobox release --instance "$NAME" --owner e2e --all
   time cobox destroy "$NAME"
   ```

   Expect `destroyed`.
7. Run steps 2 and 3 of [clean up](../fix-and-test/runbook.md#clean-up) with `<name>` set to `$NAME`. Expect no namespace, checkout, databases or Qdrant collections left, and the shared daemon's PID unchanged.

Report the cobox code version, `REV`, the fixture id and drift summary, deploy and destroy times, verification result, job id and outcome, and the cleanup checks.
