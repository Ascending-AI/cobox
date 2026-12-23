# Reclaim a killed daemon's stacks

Follow [runbook rules](../RULES.md). Use a throwaway app revision with a supported
`cobox.yaml`. A is a stand-in lease holder with no shared admission; B borrows
admission from A. Neither has authority over box deployments. Keep both ledgers
and logs as evidence. Select a ready fixture to borrow through its owner's API.
This scenario deploys explicitly and performs no ingestion.

1. From the cobox checkout, select the app checkout and revision. Record the
   shared daemon and its deployments, then create two sandboxes:

   ```sh
   export COBOX_CHECKOUT="$PWD"
   export COBOX_APP_CHECKOUT=/absolute/path/to/application
   export REV=$(git -C "$COBOX_APP_CHECKOUT" rev-parse HEAD)
   export FIXTURE=READY_FIXTURE_ID
   export ROOT=$(mktemp -d /tmp/cobox-reclaim-XXXXXX)
   export A="$ROOT/a" B="$ROOT/b"
   export BOX_URL=$(uv run --locked python -c 'from cobox.core.config import load_config; c=load_config(create=False); print("http://"+c.bind)')
   systemctl --user show cobox.service -p MainPID -p InvocationID > "$ROOT/box-service.before"
   curl -fsS "$BOX_URL/api/status" > "$ROOT/box-status.before.json"
   curl -fsS "$BOX_URL/api/deployments" > "$ROOT/box-deployments.before.json"
   curl -fsS "$BOX_URL/api/fixtures/$FIXTURE" > "$ROOT/fixture.json"
   jq -e '.state == "ready" and .owner == "box"' "$ROOT/fixture.json"
   uv run --locked python runbooks/sandbox.py "$A"
   uv run --locked python runbooks/sandbox.py "$B"
   export A_URL=$(sed -n 's/^export COBOX_URL=//p' "$A/env.sh" | tr -d "'")
   export B_URL=$(sed -n 's/^export COBOX_URL=//p' "$B/env.sh" | tr -d "'")
   export A_ID=$(sed -n 's/^daemon_id = "\([^"]*\)"/\1/p' "$A/config.toml")
   export B_ID=$(sed -n 's/^daemon_id = "\([^"]*\)"/\1/p' "$B/config.toml")
   export NAME="$B_ID-reclaim"
   uv run --locked python - <<'PYCONFIG'
   import json, os, re
   from pathlib import Path
   for role in ('A', 'B'):
       config = Path(os.environ[role]) / 'config.toml'
       text = config.read_text()
       line = 'repository = ' + json.dumps(os.environ['COBOX_APP_CHECKOUT'])
       assert re.search(r'^repository = .*$', text, flags=re.M)
       config.write_text(re.sub(r'^repository = .*$', lambda _: line, text, flags=re.M))
   PYCONFIG
   cat >> "$A/config.toml" <<'TOML'
   [retention]
   reclaim_grace = "5s"
   TOML
   fa() { env COBOX_CONFIG="$A/config.toml" COBOX_URL="$A_URL" uv run --locked python -m cobox "$@"; }
   fb() { env COBOX_CONFIG="$B/config.toml" COBOX_URL="$B_URL" uv run --locked python -m cobox "$@"; }
   ```

   Set `FIXTURE` to an actual ready box-owned fixture before running these commands.
   Expect its identity and evidence in `fixture.json`, plus distinct daemon ids,
   ports and state directories. Require the status
   measurements below their ceilings with enough headroom for a throwaway. Both
   configs name `COBOX_APP_CHECKOUT`. Stop if capacity or infrastructure is unavailable.

2. Start A and B through the isolated launcher. Record their process ids and
   require their code identity to match this checkout:

   ```sh
   env COBOX_CONFIG="$A/config.toml" COBOX_URL="$A_URL" \
     uv run --locked python runbooks/isolated-serve.py "$A" --no-shared-admission \
     > "$A/daemon.log" 2>&1 &
   A_LAUNCH=$!
   curl -fsS --retry 30 --retry-connrefused --retry-delay 1 "$A_URL/api/version" | tee "$A/version.json"
   env COBOX_CONFIG="$B/config.toml" COBOX_URL="$B_URL" \
     uv run --locked python runbooks/isolated-serve.py "$B" --shared-cobox-url "$A_URL" \
     > "$B/daemon.log" 2>&1 &
   B_LAUNCH=$!
   curl -fsS --retry 30 --retry-connrefused --retry-delay 1 "$B_URL/api/version" | tee "$B/version.json"
   fa status --json > "$A/status.json"
   fb status --json > "$B/status.json"
   uv run --locked python - <<'PY'
   import json, os, sqlite3
   from contextlib import closing
   from pathlib import Path
   for role in ('A', 'B'):
       version = json.loads((Path(os.environ[role]) / 'version.json').read_text())
       assert Path(version['source']).resolve() == Path(os.environ['COBOX_CHECKOUT']) / 'src/cobox'
       assert version['daemon_id'] == os.environ[role + '_ID']
   with closing(sqlite3.connect(Path(os.environ['A']) / 'state/cobox.db')) as db:
       row = db.execute('SELECT pid,protected,pinned,taken_over_at FROM daemon_lease WHERE daemon_id=?', (os.environ['B_ID'],)).fetchone()
       assert row and row[1] is not None and row[2] is not None and row[3] is None
       (Path(os.environ['ROOT']) / 'b.pid').write_text(str(row[0]))
   with closing(sqlite3.connect(Path(os.environ['B']) / 'state/cobox.db')) as db:
       assert db.execute('SELECT COUNT(*) FROM daemon_lease').fetchone()[0] == 0
       membership = db.execute('SELECT shared_url,accepted FROM shared_daemon_lease').fetchone()
       assert membership == (os.environ['A_URL'], 1)
   PY
   ```

   Expect B's lease only in A's ledger, naming B's actual Python process and
   carrying its protection and pins. B records A's URL and accepted renewal. A has
   opted out of holding a lease itself. Require both status files to show
   passing admission ceilings before deployment.

3. Check the planned instance's adapter-declared host ports against the box,
   A and B's recorded deployments and listening host ports. Then deploy one
   explicitly requested throwaway in B:

   ```sh
   uv run --locked python - <<'PY'
   import json, os, subprocess
   from pathlib import Path
   from cobox.core.config import load_config
   from cobox.core.ports import require_available
   from cobox.hangar.app.runtime import in_checkout
   config = load_config(Path(os.environ['B']) / 'config.toml', create=False)
   name = os.environ['NAME']
   description = in_checkout(os.environ['COBOX_APP_CHECKOUT'], config).describe(name)
   rows = json.loads((Path(os.environ['ROOT']) / 'box-deployments.before.json').read_text())
   for role in ('A', 'B'):
       rows += json.loads(subprocess.check_output(['curl', '-fsS', os.environ[role+'_URL']+'/api/deployments']))
   require_available(name, description.ports, rows)
   PY
   fb deploy --instance "$NAME" --rev "$REV" --source "$COBOX_APP_CHECKOUT" \
     --fork --fixture "$FIXTURE" --owner reclaim-validation --ttl 5m --json > "$B/deploy.json"
   fb show "$NAME" --json > "$ROOT/deployment.json"
   fa gc --dry-run --json > "$A/alive.json"
   jq -e --arg n "$NAME" '[.reclaim[] | select(.instance == $n)] == []' "$A/alive.json"
   ```

   Expect a ready deployment and no reclaim entry while B is alive. Record the
   selected fixture id, verification evidence and drift `summary` from
   `deploy.json` in the validation report. B borrows the fixture; its templates
   and artifacts stay with their owner. Save the deployment's
   namespace, databases, Qdrant declaration, supervisor unit, checkout and uid
   from `deployment.json`. Record actual collections before teardown:

   ```sh
   . "$B/infra.sh"
   curl -fsS ${QDRANT_HOST:+-H "Host: $QDRANT_HOST"} "$QDRANT_HTTP_URL/collections" > "$ROOT/collections.before.json"
   uv run --locked python - <<'PY'
   import json, os
   from pathlib import Path
   root = Path(os.environ['ROOT'])
   row = json.loads((root/'deployment.json').read_text())
   from cobox.core.config import load_config
   from cobox.fixtures.api import qdrant_shared_client as shared_client
   from cobox.hangar.qdrant_memory import collection_names
   with shared_client(load_config(Path(os.environ['B'])/'config.toml', create=False)) as client:
       names = collection_names(client, row['qdrant'])
   (root/'collections.json').write_text(json.dumps(names))
   PY
   ```

   Expect an inventory of the throwaway's collections, possibly empty for a
   fixture without Qdrant data.

4. Kill B's recorded daemon process, leaving its supervisor alone. Poll A's dry
   run to a reclaim entry with lease and process evidence:

   ```sh
   kill -9 "$(cat "$ROOT/b.pid")"
   deadline=$((SECONDS + 180))
   until fa gc --dry-run --json > "$A/dead.json" && \
     jq -e --arg n "$NAME" '.reclaim[] | select(.instance == $n) | .evidence | contains("lease expired at")' "$A/dead.json"; do
     test "$SECONDS" -lt "$deadline" || { cat "$A/daemon.log"; exit 1; }
     sleep 2
   done
   jq --arg n "$NAME" '.reclaim[] | select(.instance == $n)' "$A/dead.json"
   ```

   Expect the entry only after expiry plus grace, also showing the missing
   process or changed start time. A dry run must leave namespace, data, unit and
   fork intact. B remains absent from A's deployment listing until takeover.

5. Run A's real GC and inspect the takeover row and events:

   ```sh
   fa gc --json > "$A/reclaimed.json"
   jq -e --arg n "$NAME" '.errors == [] and any(.reclaim[]; .instance == $n)' "$A/reclaimed.json"
   fa show "$NAME" --json > "$A/deployment.json"
   fa events --limit 1000 --json > "$A/events.json"
   jq -e --arg d "$B_ID" --slurpfile old "$ROOT/deployment.json" \
     '.state == "gone" and .kind == "cobox" and .taken_from_daemon == $d and .uid == $old[0].uid' "$A/deployment.json"
   jq -e --arg n "$NAME" 'any(.[]; .kind == "gc.taken_over" and .subject == $n)' "$A/events.json"
   ```

   Expect the same uid, predecessor B, supported app resources, a gone row and a
   `gc.taken_over` event naming B, the uid and evidence. No `gc.failed` event may
   name this instance.

6. Verify each resource is gone and the box is untouched:

   ```sh
   . "$A/infra.sh"
   NS=$(jq -r .namespace "$ROOT/deployment.json")
   CHECKOUT=$(jq -r .checkout_path "$ROOT/deployment.json")
   UNIT=$(jq -r .unit_name "$ROOT/deployment.json")
   if kubectl --kubeconfig "$KUBECONFIG" --context "$KUBE_CONTEXT" get namespace "$NS" > "$ROOT/namespace.after" 2>&1; then
     echo 'namespace still exists'; exit 1
   fi
   rg -F '(NotFound)' "$ROOT/namespace.after"
   test ! -e "$CHECKOUT"
   ! systemctl --user is-active "$UNIT" || exit 1
   kubectl --kubeconfig "$KUBECONFIG" --context "$KUBE_CONTEXT" -n "$POSTGRES_NAMESPACE" \
     exec "$POSTGRES_TARGET" -- psql -U "$POSTGRES_USER" -d postgres -Atc \
     'select datname from pg_database' > "$ROOT/databases.after"
   ! rg -xF -f <(jq -r '.databases[]' "$ROOT/deployment.json") "$ROOT/databases.after" || exit 1
   curl -fsS ${QDRANT_HOST:+-H "Host: $QDRANT_HOST"} "$QDRANT_HTTP_URL/collections" > "$ROOT/collections.after.json"
   jq -e --slurpfile before "$ROOT/collections.json" \
     '[.result.collections[].name] as $after | all($before[0][]; . as $n | $after | index($n) | not)' "$ROOT/collections.after.json"
   systemctl --user show cobox.service -p MainPID -p InvocationID > "$ROOT/box-service.after"
   cmp "$ROOT/box-service.before" "$ROOT/box-service.after"
   curl -fsS "$BOX_URL/api/deployments" > "$ROOT/box-deployments.after.json"
   jq -S '[.[] | {instance, uid, namespace, state}] | sort_by(.instance)' "$ROOT/box-deployments.before.json" > "$ROOT/box.before"
   jq -S '[.[] | {instance, uid, namespace, state}] | sort_by(.instance)' "$ROOT/box-deployments.after.json" > "$ROOT/box.after"
   diff -u "$ROOT/box.before" "$ROOT/box.after"
   ```

   Expect namespace `NotFound`, an absent fork, an inactive or missing unit, no
   matching database or collection and unchanged box identity and deployments.
   Investigate unrelated concurrent box changes separately; never alter them.

7. Verify B cannot abandon its lease or act after takeover. Use the worktree's
   interpreter so each launch PID names the Python process:

   ```sh
   if timeout 15s env COBOX_CONFIG="$B/config.toml" COBOX_URL="$B_URL" \
     "$COBOX_CHECKOUT/.venv/bin/python" runbooks/isolated-serve.py "$B" --no-shared-admission \
     > "$B/opt-out.log" 2>&1; then
     echo 'unexpected opt-out success'; exit 1
   else
     result=$?
     test "$result" -ne 124 || { echo 'opt-out startup did not refuse'; exit 1; }
   fi
   rg -F "stacks are leased at $A_URL" "$B/opt-out.log"
   env COBOX_CONFIG="$B/config.toml" COBOX_URL="$B_URL" \
     "$COBOX_CHECKOUT/.venv/bin/python" runbooks/isolated-serve.py "$B" --shared-cobox-url "$A_URL" \
     > "$B/returned.log" 2>&1 &
   B_RETURN=$!
   curl -fsS --retry 30 --retry-connrefused --retry-delay 1 "$B_URL/api/version"
   test "$(curl -sS -o "$B/refused.json" -w '%{http_code}' -X POST \
     "$B_URL/api/deployments/$NAME/pause")" = 409
   jq -e '.detail | contains("start a fresh daemon")' "$B/refused.json"
   uv run --locked python - <<'PY'
   import os, sqlite3
   from contextlib import closing
   from pathlib import Path
   with closing(sqlite3.connect(Path(os.environ['A'])/'state/cobox.db')) as db:
       assert db.execute('SELECT taken_over_at FROM daemon_lease WHERE daemon_id=?', (os.environ['B_ID'],)).fetchone()[0]
   with closing(sqlite3.connect(Path(os.environ['B'])/'state/cobox.db')) as db:
       accepted, reason = db.execute('SELECT accepted,reason FROM shared_daemon_lease').fetchone()
       assert accepted == 0 and 'start a fresh daemon' in reason
   PY
   kill -TERM "$B_RETURN"
   wait "$B_RETURN"
   ```

   Expect opt-out startup to fail naming A's URL. Shared startup permits reads,
   but A refuses renewal and B refuses deployment effects with the recorded
   takeover reason. The reclaimed resources stay absent.

8. Stop only A and retain evidence:

   ```sh
   kill -TERM "$A_LAUNCH"
   wait "$A_LAUNCH"
   wait "$B_LAUNCH" || true
   echo "$ROOT"
   ```

   Expect A to exit and no scenario resources to remain. If any gate fails, stop
   the scenario and keep both ledgers, logs and resource inventories for repair.

9. Check recorded takeover continuation against a replacement lease through
   the isolated conformance daemons and fake infrastructure:

   ```sh
   uv run --locked pytest --confcutdir=tests/conformance --override-ini addopts= \
     tests/conformance/test_daemon_leases.py -k manual_destroy_cannot_bypass
   ```

   Expect passing cases for GC and manual destroy. A live refused process blocks
   both and supplies the reported PID. Once its boot identity no longer matches,
   the recorded takeover finishes while a replacement incarnation's lease stays
   alive and its namespace stays unchanged. No shared daemon or real deployment
   participates in these cases.
