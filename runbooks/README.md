# cobox runbooks

Runbooks are live validation an agent runs step by step. Read the [runbook rules](RULES.md) before running one. Each line says what the runbook proves and when to run it. Docs have their own [index](../docs/README.md).

## Start here

- [Fix and test](fix-and-test/runbook.md): how to fix a cobox problem and test the fix on an isolated daemon. Run it whenever you change cobox.
- [Eval end to end](eval-e2e/runbook.md): a fixture deployment of the app's main branch becomes ready, runs an eval job and is destroyed cleanly. Run it after changing deploy, attach, jobs or destroy, or to check the box works end to end.

## Scenarios

- [Attempts](attempts/runbook.md): actions and refusals return attempt ids and receipts, failures retain bounded detail, external stops are identified, and final records survive restart and detail expiry. Run it after changing attempt accounting or request grouping.
- [Additive indexes](additive-indexes/runbook.md): a fixture still attaches when the target revision adds a Qdrant payload index. Run it after changing fixture compatibility or Qdrant attach.
- [Admission holds](admission-holds/runbook.md): queued jobs record when and why a ceiling holds them and when it lets them go. Run it after changing admission or ceilings.
- [Auto-update](auto-update/runbook.md): cobox builds a locked release, confirms healthy code, rolls back offline and keeps ledger writes. Run it after changing `cobox update`, installation or the update timer.
- [Document upload](document-upload/runbook.md): `cobox fixture verify` runs the app's verification on an attached fixture and records a receipt. Run it after changing fixture verification or receipts.
- [Fixture readiness](fixture-readiness/runbook.md): attaching a fixture runs the contract's steps in order and ends ready with verification `ok`. Run it after changing fixture attach.
- [Ingestion identity](ingestion-identity/runbook.md): `cobox ingestion-identity` and `cobox fixture drift` give stable answers from the adapter and leave no inspection checkout behind. Run it after changing identity, drift or inspection checkouts.
- [Ledger concurrency](ledger-concurrency/runbook.md): ledger decisions stay serialized across a daemon restart. Run it after changing ledger transactions or discovery reconciliation.
- [Ledger migrations](ledger-migrations/runbook.md): a new ledger migration applies, and older readers keep working or refuse cleanly. Run it after adding a ledger migration.
- [Lifecycle workers](lifecycle-workers/runbook.md): pause, resume, pressure relief and destroy finish when the daemon restarts mid-operation. Run it after changing lifecycle workers.
- [Local kubeconfig](local-kubeconfig/runbook.md): cobox and its workers use only the configured local Kubernetes context. Run it after changing kubeconfig handling.
- [Pause](pause/runbook.md): pausing a deployment stops its workloads and keeps its data. Run it after changing pause.
- [Pins](pins/runbook.md): GC skips pinned deployments, pins are audited, and pressure relief can still pause a pinned one. Run it after changing pins or GC.
- [Pressure relief](pressure-relief/runbook.md): pressure relief pauses idle deployments without losing data. Run it after changing pressure relief.
- [Port reservations](port-reservations/runbook.md): simultaneous isolated deploys on one declared port set produce one holder and one refusal before bind; pause retains, resume verifies and teardown releases. Run it after changing reservations.
- [Provider holds](provider-holds/runbook.md): jobs wait through transient provider failures and run when the provider recovers. Run it after changing provider checks or the job provider gate.
- [Qdrant memory](qdrant-memory/runbook.md): cobox measures Qdrant memory stalls, admits work against them and relieves allocator pressure. Run it after changing Qdrant ceilings or relief.
- [Readiness stall](readiness-stall/runbook.md): a deploy whose app stalls on a failed build shows why, retries through the adapter, then degrades with the next command. Run it after changing the readiness wait or the `ready`/`retry` contract.
- [Reclaim](reclaim/runbook.md): a lease holder proves its killed child daemon dead, takes over its stacks and destroys them through GC. Run it after changing daemon leases or dead-owner takeover.
- [Replay](replay/runbook.md): contended admission records reproduce their recording revision, and a changed candidate shows its flips. Run it after changing decision recording or replay.
- [Supervisor recovery](supervisor-recovery/runbook.md): observed attachment, reboot verdicts and explicit recovery retain data without a second supervisor. Run it after changing supervisor observation or recovery.
- [Restart recovery](restart-recovery/runbook.md): claims and job units survive daemon crashes. Run it after changing job supervision or startup reconciliation.
- [Restate quiet](restate-quiet/runbook.md): `cobox check --retarget-safe` delegates to the adapter's retarget check and acts on its answer. Run it after changing the retarget safety check.
- [Resume](resume/runbook.md): resuming a paused deployment restores its recorded workloads and data. Run it after changing resume.
- [Retarget](retarget/runbook.md): a warm deployment moves to a child revision in place and keeps its fixture. Run it after changing retarget.
- [Socket restart](socket-restart/runbook.md): clients wait through a daemon restart instead of failing. Run it after changing the socket, service units or client retries.
- [Update discovery](update-discovery/runbook.md): `cobox update` finds its candidate with bounded GitHub queries and stops at its history boundary. Run it after changing update discovery.

- [Shared claims](shared-claims/runbook.md): ambiguous submission, cancellation and restart preserve one identity across real shared and isolated daemons. Run it after changing shared admission.

## Helpers

- [sandbox.py](sandbox.py) writes an isolated daemon's identity, owner API URL, config and shell helpers.
- [isolated-serve.py](isolated-serve.py) starts an isolated daemon with its own lock.
