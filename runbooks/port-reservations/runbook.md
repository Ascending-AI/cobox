# Reserve ports before a start

Follow [runbook rules](../RULES.md). Use the candidate checkout, the fake app and
real systemd user jobs. Keep evidence under a chosen absolute `ROOT` outside the
repository. No fixture build or ingestion runs, so fixture drift is inapplicable.

Run the [validation helper](validate.py) from the cobox checkout. It copies the
[scenario adapter](adapter.py) into a disposable Git repository and implements the
race, eval probe, pause, resume, mismatch, extension and cleanup gates below. Its
root must not already exist. The driver uses `other` admission; every app start
borrows a real shared `build` slot through the stand-in authority.

```sh
cobox run --class other --owner ports-validation --cwd "$PWD" \
  --env PATH="$PATH" --env HOME="$HOME" -- \
  uv run --locked python runbooks/port-reservations/validate.py "$ROOT/live"
```

The helper records code identity, configs, units, ledgers and each gate under its
root. Other transport, seeding, adoption and takeover cases have deterministic
unit and HTTP conformance tests and the linked reclaim runbook.

1. Record the shared service PID and invocation, version, deployment ports and
   status. Require passing capacity ceilings. Run setup and validation through
   `cobox run`, forwarding `PATH` and `HOME`. Leave pytest's default
   temporary directory alone when running `just check`.
2. Create three independent sandbox configs with `sandbox.py`, each with its own
   daemon id, ledger, lock and unused loopback bind. Point all repositories at a
   scenario-owned fake app checkout. Start each through `isolated-serve.py` in its
   own systemd user unit. Use one as the candidate reservation authority; it borrows
   capacity from the real shared daemon. The other two borrow capacity and hold
   daemon leases through it. This stand-in permits rollout validation without
   updating the shared daemon. It owns no box deployment.
3. Give the two fake instances exactly the same two ports. Check both against
   every shared deployment's recorded ports and host listeners. The fake adapter
   writes a marker immediately before bind and waits on a scenario barrier there.
   Its readiness answer stays starting until that incarnation has bound both ports.
4. Send both deploy requests concurrently. Poll with a deadline until one response
   is accepted and the other refuses. Before releasing the barrier, require exactly
   one pre-bind marker, no listeners, and the authority holding the complete set
   for the accepted incarnation. The losing refusal must name that holder and a
   safe inspection command. It must have no app start job or pre-bind marker.
5. Release the barrier. Require the winner ready, both listeners answering that
   exact instance, and no losing bind attempt. Record the deployment uid, reservation,
   attempts and jobs. Run an admitted eval-class probe against the winner.
6. Release the winner's lease and pause it. Require the reservation unchanged.
   Resume and require readiness with the same uid and reservation. In a separate
   disposable case, cancel its reservation through the authority and reserve that
   set for a different test incarnation. Resume must refuse before any scale or
   start, naming the new holder. Never modify a non-scenario reservation.
7. Exercise extension with one free and one held new port. Require the request to
   refuse without acquiring the free port, and preserve the existing set. Release
   the conflicting test holder and retry with a new operation identity. Require
   the entire extension. Unknown support must send no claims; a lost response
   must retry the same identity. Keep release intent when cancellation times out.
   These transport cases also have deterministic unit and HTTP conformance tests.
8. Destroy only scenario deployments through their owning daemon. Require gone
   rows, acknowledged reservation release, absent namespaces and no listeners.
   Forget registered rows and require their release too. Retain ledgers and logs,
   then stop only the scenario units. Confirm the shared service PID and invocation
   are unchanged. Preserve failed gates before investigating.

ADR 0009 takeover is covered by the [reclaim scenario](../reclaim/runbook.md).
Its authority record must move the reservation in the same transaction; the former
daemon's repeated create and cancel cannot regain or release it. An unclaimed
stack retains its reservation and appears in the unclaimed report.

Check failed takeover cleanup and release evidence with the fake application:

```sh
cobox run --class build --owner ports-reclaim-validation --cwd "$PWD" \
  --env PATH="$PATH" --env HOME="$HOME" -- \
  uv run --locked pytest tests/test_reclaim.py -k \
  'failed_takeover_teardown or incomplete_evidence_or_protection or release_rechecks_death'
```

Expect the reservation retained after failed teardown over a gone row, incomplete
namespace or inventory evidence, unknown protection, protection or pinning, and a
death proof that fails under the lease lock. None may record a release event or
fence the former daemon on a release refusal.

The [supervisor recovery scenario](../supervisor-recovery/runbook.md) verifies a
reserved proxy that survives supervisor loss, a foreign listener on a reserved
port, and reservation retention through recovery.
