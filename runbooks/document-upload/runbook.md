# Application fixture verification

1. Read the [runbook rules](../RULES.md). Select a disposable deployment with a
   fixture and a live lease. Record its app-reported URLs and fixture drift:

   ```sh
   cobox ls --json
   cobox fixture show "$FIXTURE" --json | cobox fixture drift \
     --repo "$COBOX_APP_CHECKOUT" --revision "$REVISION" --deployment "$INSTANCE"
   ```

   Expect the selected deployment's recorded fixture and the drift `summary`.
   Use its recorded URLs for any application-specific upload scenario.

2. Run the app's fixture verification through cobox:

   ```sh
   cobox fixture verify "$INSTANCE"
   ```

   Expect a successful verification receipt. The adapter owns upload, ingestion
   and query checks required by its recipe; cobox records their evidence. See the
   [app contract](../../docs/app-contract.md) and the app's own upload runbook for
   direct application API checks.

3. Inspect the deployment and verification events:

   ```sh
   cobox ls --json
   cobox events --json
   ```

   Expect readiness and receipt status to agree. An unknown `fixture verify`
   answer keeps the deployment's state and receipt, and records
   `adapter_unknown` with the reproduction command; verify again to clear it.
   Retain evidence outside the checkout and release only the scenario's lease.
