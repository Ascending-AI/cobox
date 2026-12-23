# Supervisor loss and requested recovery

Follow the [runbook rules](../RULES.md). This scenario uses the fake application,
real supervisor units, scenario-owned namespaces and an isolated daemon sharing
box admission through a candidate reservation authority. A separately stamped
proxy unit serves the incarnation identity outside the supervisor, as a surviving
application proxy would. Its launcher waits longer for shared HTTP replies to avoid a
transport timeout during validation; admission and capacity checks are unchanged. It builds no fixture and ingests nothing.
The driver serves only the fake app, in the box config's form: one `[apps.fakeapp]`
entry and no stores for an apps-form config (ADR 0023), or a top-level `repository`
for the single-app form. On a box without Kubernetes the fake app runs as host
processes (ADR 0021).

1. From the worktree root, choose a fresh directory under the evidence destination:

   ```sh
   EVIDENCE=$(mktemp -d /tmp/cobox-recovery-evidence-XXXXXX)
   mkdir -p "$EVIDENCE/live"
   ```

2. Admit the driver, forwarding its command environment:

   ```sh
   cobox run --class other --owner isolated:supervisor-recovery --cwd "$PWD" \
     --env "PATH=$PATH" --env "HOME=$HOME" -- \
     uv run --locked python runbooks/supervisor-recovery/validate.py "$EVIDENCE/live"
   ```

   Expect a deployment to reach ready, lose its supervisor under SIGKILL and stay
   ready and shareable. When the stack degrades and heals by itself, it keeps its
   loss time, the lost unit and `supervisor_state=detached` (ADR 0018's amendment).
   When it heals while a requested recovery waits for a build slot, the admitted
   start job refuses and hands the record back: the same loss time, lost unit and
   detached state, with no deploy unit. The driver changes only its isolated job's boot id and
   restarts only its own daemon. Readiness is polled promptly with an answer age.
   The reservation survives supervisor loss and the isolated daemon restart.
   A foreign listener on a reserved port refuses even when the app identifies
   its own surviving proxy. Another owner's hold, unsafe reruns and unknown safety
   answers refuse.
   A named same-target deploy recovers with a new supervisor, retains its data,
   fixture identity and owner, and uses fresh readiness clocks.
   With a previous clock failure recorded, the CLI waits for recovery readiness,
   the attempt succeeds and the cleanup hold clears. The proxy remains listening
   throughout recovery, and the reservation remains held without release intent.
   Destroy releases the reservation; cleanup stops the scenario proxy and authority.

3. Inspect `$EVIDENCE/live/summary.json`. Require every gate to pass, cleanup to
   read `verified`, and the shared service's PID and invocation id to match before
   and after. No fixture is selected, so the fixture drift summary states that it
   is not applicable. On a failed gate, preserve the directory and clean only its
   recorded resources through the isolated daemon before removing its ledger.

4. Run `just check` from the worktree root as an admitted job. Conformance checks
   require observed attached, detached and unknown answers through show and the
   API. Unit scenarios cover every recovery gate, ownership at effects,
   interrupted starts, fresh clocks and the failed-unleased retention window.
   A stack that heals while recovery is queued stays ready and shareable after
   the start refuses, with no failure verdict. GC rechecks recovery retention
   immediately before deletion.
