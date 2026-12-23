# cobox pins hold deployments through GC

Follow [runbook rules](../RULES.md). The validation driver supplies two disposable
cobox deployments at the revision under test, one ready and one degraded, with
no live leases or work jobs. This scenario owns both. One deployment can play
both roles in turn: point the `adapter` in its fork's `cobox.yaml` at a wrapper
that merges `"state": "degraded"` into the real `ready` answer for the first
section, then restore the real answer and wait for `ready`. The build agent does
not start deployments or change the live daemon. Use only GC dry runs here.

## Pin and clear a deletion candidate

1. Record both instances and their deployment API responses. Require
   `kind=cobox`, `protected=false` and `pinned=false`. Run `cobox gc --dry-run
   --json`; require the degraded instance in `deployments` with a degraded
   reason. This baseline proves that a later omission comes from the pin.
2. Run `cobox pin DEGRADED --owner pin-check --json`. Require `pinned=true`,
   `pin_changed_by=pin-check` and a nonempty `pin_changed_at`. Require the same
   values from the deployment detail endpoint and `cobox ls --json`, and the
   pin and caller in text `cobox ls`. Require a `deployment.pinned` event with
   that caller, instance and timestamp.
3. Repeat the GC dry run. Require the degraded instance absent from both
   `deployments` and `reasons`, with its namespace and ledger state unchanged.
4. Run `cobox unpin DEGRADED --owner clear-check --json`. Require `pinned=false`,
   the new caller and timestamp, and a matching `deployment.unpinned` event.
   Require the degraded instance to appear in the next GC dry run again.

## Pause a pinned deployment

1. Pin the ready instance. Run `cobox gc --plan --json`; require that instance
   in `candidates` despite its pin.
2. Run `cobox pause READY --json`. Require `state=paused`, `pinned=true` and the
   original pin metadata. Require the namespace and app PVCs still present.
3. Unpin the paused instance. Require `state=paused`, `pinned=false` and the
   caller and time of the clear. Leave both instances for the driver to inspect.

## Scorecard

| Gate | Evidence |
| --- | --- |
| Pin is visible and audited | CLI, deployment API and event values |
| GC skips a known candidate | Dry runs before pin, during pin and after clear |
| Pressure can still pause | Retention plan and paused deployment JSON |

Abort on any failed gate and record the cobox responses and events before
investigating. Unit tests cover registered, adopted and gone refusals, each GC
rule, proxy cleanup, concurrent rechecks and the existing-ledger migration.
