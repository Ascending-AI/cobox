# Readiness stall

A deploy whose app reports a stalled start shows the reason while it waits, retries a bounded number of times through the adapter's `retry`, then ends `degraded` with the reason and the next command. Follow the [runbook rules](../RULES.md) and run it from an isolated daemon started as in [fix and test](../fix-and-test/runbook.md#start-an-isolated-daemon). The [app contract](../../docs/app-contract.md#retry) describes `stalled` and `retry`.

1. In `COBOX_APP_CHECKOUT`, make a throwaway commit that no registry can serve, without moving any branch. For example, point a base image in the app's dev Dockerfile at a closed local port so image builds fail with a connection error that the adapter classes as retryable:

   ```sh
   cd "$COBOX_APP_CHECKOUT"
   export GIT_INDEX_FILE=$(mktemp -u) && git read-tree HEAD
   f=docker/dev/Dockerfile.dev-live
   blob=$(git show HEAD:$f | sed 's#^FROM ubuntu:24.04 AS runtime-base#FROM 127.0.0.1:9/library/ubuntu:24.04 AS runtime-base#' | git hash-object -w --stdin)
   git update-index --cacheinfo 100644,$blob,$f
   REV=$(git commit-tree "$(git write-tree)" -p HEAD -m "throwaway: unreachable base image")
   rm -f "$GIT_INDEX_FILE"; unset GIT_INDEX_FILE; cd -
   ```

2. Deploy it as a throwaway with no fixture:

   ```sh
   cobox deploy --json --rev "$REV" --instance <name> --fork --source "$COBOX_APP_CHECKOUT" --owner <owner> --ttl 1h > "$ROOT/deploy.json"
   ```

3. While it waits, run `cobox ls` and `cobox events --json`. Expect the row `starting` with REASON `image build failed: <resources>: ImageBuild: ...connection refused`, one `deployment.readiness_wait` event per distinct reason, and `deployment.retry` events with attempts 1, 2 and 3, each listing the retried resources.
4. Expect the deploy to exit non-zero once the last retry has had its backoff window. `deploy.json` shows the deployment `degraded` with `readiness_failure` naming `3 retries did not help`, its safe next command and a `deployment.readiness_failed` event. A complete attachment permits a named same-target deploy; an unfinished attachment names safe destroy then deploy or a fresh instance. Require the start job to end `cancelled`, a preceding `job.stopping` event naming the stall, and no app `stop` call or deleted namespace.
5. Clean up as in [fix and test](../fix-and-test/runbook.md#clean-up). The throwaway commit is unreferenced and needs no cleanup.

6. Exercise both clocks with a supported scenario app, real systemd jobs and
   isolated namespaces:

   ```sh
   ROOT=$(mktemp -d /tmp/cobox-readiness-live-XXXXXX)
   uv run --locked python runbooks/sandbox.py "$ROOT"
   uv run --locked python runbooks/readiness-stall/validate-clocks.py "$ROOT"
   ```

   Run from a shell without `COBOX_CONFIG` or `COBOX_URL`. Require each gate to
   pass: unchanged progress expires, renewed outside waiting reaches the ceiling,
   unknown readiness keeps `starting` with a separate failure, and ready releases
   its slot. Require the failed starts' logs to contain `grace complete`,
   `job.stopping` to precede cancellation, and their namespaces to survive until
   explicit destroy. The driver records its source, daemon identity, unit, jobs
   and events under `$ROOT`, cleans up its namespaces through cobox and confirms
   the shared daemon PID is unchanged. It also kills stamped readiness workers
   with known and unknown answers. Readable starts can become ready and remain
   running past their original ceiling; unfinished starts stop at the durable
   admission ceiling. Known and unknown answers leave the job running before
   the ceiling. An unknown poll followed by readable answers can still reach
   ready, release its slot and keep serving beyond the original ceiling. Unfinished
   starts with unknown answers stop at the ceiling; later recovery resolves that
   failure to `degraded` with an event and released leases. Released startup slots
   also cover unfinished attachment: readable unfinished polls keep one ceiling
   verdict and a failed attempt while the supervisor and leases remain live. A
   ready answer recovers the deployment without changing that attempt. A cancelled
   supervisor with a released slot keeps its verdict, degraded state and released
   leases after ready answers return. Run only these cases by passing
   `lost-slot lost-terminal` to the driver. The scenario shortens
   the reconcile interval to observe recovery within its short ceiling. It retargets
   a failed fork and requires CLI success, then resumes
   without progress claims and requires the ceiling alone to end that wait.
   Shared admission uses the real API with a longer HTTP transport wait for slow
   responses. The scenario `forktool` stand-in clones only the fake app and checks
   ownership before removing a fork. It creates no fixture or corpus.

7. Check an in-flight main worker across a daemon replacement and ledger migration.
   Install an archive of `origin/main` into its own virtual environment, then run:

   ```sh
   uv run --locked python runbooks/sandbox.py "$ROOT"
   COBOX_MAIN_PYTHON=<main archive>/.venv/bin/python \
     uv run --locked python runbooks/readiness-stall/validate-clocks.py "$ROOT" main-worker
   ```

   Use a fresh `$ROOT`. Require the schema to advance while the reader floor
   admits main, the worker PID and invocation to stay unchanged, and that worker
   to write its readiness reason after migration. Require deploy success and a
   released start slot. The driver replaces only its isolated daemon, destroys
   the deployment and confirms the shared daemon PID is unchanged.
