# Replay admission records

Follow the [runbook rules](../RULES.md). Use the candidate checkout for live
recording and main for reviewer scoring. Keep evidence under a scenario-owned
`ROOT` on the box. No fixture, ingestion or application deployment is needed.

1. Create an isolated daemon with `runbooks/sandbox.py "$ROOT"` and start it
   through `runbooks/isolated-serve.py "$ROOT"` as described in
   [fix and test](../fix-and-test/runbook.md#start-an-isolated-daemon). Record
   the shared service's PID and invocation id. Poll passing ceilings before
   submitting work. Require `/api/version` to identify the candidate checkout.

2. Queue several harmless jobs with different `isolated:<scenario>:<owner>`
   owners through `POST /api/jobs` using `argv=["sleep", "10"]`,
   `class="other"`, `detach=true`, and an explicit `demand` sized so concurrent
   jobs exceed box usable RAM (for example, `ram_bytes` set to ~60% of
   `headroom.effective_ram_bytes` from `GET /api/status`), forcing demand-based
   queuing without altering `[classes]`. Queue enough jobs to meet
   `Settings.minimum_per_kind` for `admission`. After checking passing capacity,
   save the isolated config and set only its `load1_max` to zero. Wait for
   enough ceiling-held `admission` records to meet the same minimum, then
   restore its passing ceiling. Poll their final states. Require at least one
   `job.held` with `demand.ram` (or `demand.cpu`), jobs from both owners
   admitted, and every final state `succeeded`. Shared admission must remain
   enabled. Do not change the box's limits.

3. Stop only the isolated daemon, allow its background writer to drain, then
   snapshot its ledger through SQLite. The source is read-only:

   ```sh
   uv run --locked python - "$ROOT/state/cobox.db" "$ROOT/snapshot.db" <<'PY'
   import sqlite3, sys
   from contextlib import closing
   from pathlib import Path
   with closing(sqlite3.connect(Path(sys.argv[1]).resolve().as_uri() + "?mode=ro", uri=True)) as source:
       with closing(sqlite3.connect(sys.argv[2])) as target:
           source.backup(target)
   PY
   just replay "$ROOT/snapshot.db" --self --output "$ROOT/self.json"
   ```

   Require every recording-revision decision to be `same`, with no fidelity
   misses or unreplayable decisions. Validation records remain in this check.

4. Make a copy of the candidate's `decisions.py` under `ROOT`. Change
   `admit_queue` so a demand-held candidate admits anyway, and make a second
   copy that drops reactive ceiling holds or reverses queue ranking. Run each
   variant through the same command:

   ```sh
   just replay "$ROOT/snapshot.db" --base HEAD --candidate HEAD \
     --candidate-functions "$ROOT/changed-decisions.py" \
     --output "$ROOT/changed.json"
   ```

   Require `compared_flips_by_kind` to name `admission` with a positive count,
   and the refactor verdict to be `contradicts`. Scored loss and event counts
   remain zero for validation work.

5. For a real review, take a fresh read-only backup of the shared ledger through
   SQLite, leave it on the box, and run the recipe from main:

   ```sh
   just replay "$ROOT/snapshot.db" --base "$BASE" --candidate "$CANDIDATE" \
     --claim "$ROOT/claim.json" --window "$ROOT/window.json" \
     --output "$ROOT/review.json"
   ```

   `BASE` is the candidate's own base. Use the claim shape in
   [replay reference](../../docs/replay.md#claims-and-windows). A refactor claim
   needs only `{"mode":"refactor","kinds":[]}` and omits `--window`.
   Explain merged changes and other flips with `--explanations`, a JSON map
   from decision id to explanation. Use `--rulings` for false-failure witnesses.
   Require no unexplained other flips for `supports`; silent is not a pass.
   Keep the report's ledger and harness hashes with the evidence.

6. Confirm all scenario jobs are final and the shared service's PID and
   invocation id are unchanged. Keep the ledger, reports, config and unit ids
   under `ROOT`. Report fixture drift as not applicable because no fixture was
   selected.
