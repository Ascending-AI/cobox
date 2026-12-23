# cobox ledger migration and rollback compatibility

Follow [runbook rules](../RULES.md). `0001_initial_ledger.sql` is the v1 schema
and future migrations append cleanly (`0002_...`). This scenario uses installed
cobox packages, SQLite and isolated systemd user services. It creates no
Kubernetes deployment or fixture. The helper writes the configs with one
isolated daemon id, disables discovery and admission, scopes the daemon lock to
its state directory, and accepts only scenario-owned config paths and unit
names. Its `install` runs cobox's installer with each role's own socket and
service, named after the role's service unit, and refuses service control of any
other unit. Never stop or restart `cobox.service`, or copy the shared ledger.

1. Set `READER_REV=origin/main`, `CANDIDATE_REV` to the committed revision under
   test, and `SEED_REV` to the ledger creation baseline. Use `SEED_REV=$READER_REV`
   to prove compatibility metadata does not advance the schema. Repeat with a
   seed preceding a numbered migration to exercise that migration too. The reader
   follows the candidate's declared reader floor. A reader below that floor
   must refuse before effects; repeat with `READER_REV=$CANDIDATE_REV` to exercise
   reads and writes. Create the sandbox from the cobox repository root:

   ```sh
   export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
   export DBUS_SESSION_BUS_ADDRESS="${DBUS_SESSION_BUS_ADDRESS:-unix:path=$XDG_RUNTIME_DIR/bus}"
   export COBOX_MIGRATION_ROOT=$(mktemp -d -t cobox-migration-XXXXXX)
   export COBOX_MIGRATION_UNIT="$(basename "$COBOX_MIGRATION_ROOT" | tr A-Z a-z)-candidate.service"
   export READER_UNIT="${COBOX_MIGRATION_UNIT%-candidate.service}-reader.service"
   export SEED_UNIT="${COBOX_MIGRATION_UNIT%-candidate.service}-seed.service"
   export HELPER="$PWD/runbooks/ledger-migrations/isolated.py"
   export REPOSITORY="$COBOX_APP_CHECKOUT"
   for role in reader candidate seed; do
     case "$role" in
       reader) revision=$READER_REV ;;
       candidate) revision=$CANDIDATE_REV ;;
       seed) revision=$SEED_REV ;;
     esac
     mkdir "$COBOX_MIGRATION_ROOT/$role"
     git archive "$revision" | tar -x -C "$COBOX_MIGRATION_ROOT/$role"
     uv sync --locked --no-editable --project "$COBOX_MIGRATION_ROOT/$role"
   done
   export READER="$COBOX_MIGRATION_ROOT/reader/.venv/bin/python"
   export CANDIDATE="$COBOX_MIGRATION_ROOT/candidate/.venv/bin/python"
   export SEED="$COBOX_MIGRATION_ROOT/seed/.venv/bin/python"
   export PORT=$("$CANDIDATE" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
   export COBOX_URL="http://127.0.0.1:$PORT"
   "$CANDIDATE" -P "$HELPER" configs
   mkdir "$COBOX_MIGRATION_ROOT/fresh-home"
   env -u COBOX_CONFIG HOME="$COBOX_MIGRATION_ROOT/fresh-home" \
     "$CANDIDATE" -P -m cobox install > "$COBOX_MIGRATION_ROOT/fresh-install.log" 2>&1
   ```

   Require the fresh install to exit `1`, create `.config/cobox/config.toml` under
   `fresh-home`, and name that file with the instruction to set `repository`.
   Require no traceback, ledger or systemd unit files under `fresh-home`. Record
   the shared service's `InvocationID` for comparison at cleanup. Each role's
   socket is its service unit name with `.socket`.

2. Install the seed's isolated service and poll `/api/version` to ready:

   ```sh
   export COBOX_CONFIG="$COBOX_MIGRATION_ROOT/seed.toml"
   COBOX_MIGRATION_UNIT="$SEED_UNIT" "$SEED" -P "$HELPER" install
   "$SEED" -P "$HELPER" wait
   "$SEED" -P "$HELPER" seed > "$COBOX_MIGRATION_ROOT/before.json"
   systemctl --user stop "${SEED_UNIT%.service}.socket" "$SEED_UNIT"
   "$CANDIDATE" - <<'PY'
   import os, sqlite3
   from contextlib import closing
   from pathlib import Path
   root = Path(os.environ['COBOX_MIGRATION_ROOT'])
   target = root / 'candidate-state' / 'cobox.db'
   target.parent.mkdir()
   with closing(sqlite3.connect(root / 'seed-state' / 'cobox.db')) as source:
       with closing(sqlite3.connect(target)) as destination:
           source.backup(destination)
           assert source.execute('PRAGMA user_version').fetchone() == destination.execute('PRAGMA user_version').fetchone()
   PY
   ```

   Require `before.json` to contain `mig-probe`, its lease and registration event,
   a healthy integrity check, no foreign-key violations and the seed's own
   compatibility record, or none when the seed predates compatibility metadata.
   Retain the source ledger unchanged. No shared state enters the copy.

3. Write the candidate's socket and service, and start it at the metadata
   boundary. The helper pauses immediately after its compatibility-table DDL
   executes, before the transaction commits:

   ```sh
   export COBOX_CONFIG="$COBOX_MIGRATION_ROOT/candidate.toml"
   export COBOX_MIGRATION_PAUSE="$COBOX_MIGRATION_ROOT/ddl-reached"
   export COBOX_MIGRATION_TRACE="$COBOX_MIGRATION_ROOT/startup.jsonl"
   "$CANDIDATE" -P "$HELPER" unit
   systemctl --user daemon-reload
   systemctl --user start --no-block "$COBOX_MIGRATION_UNIT"
   ```

   Starting the service starts its socket. The paused daemon never reports
   ready, so start without blocking. While `COBOX_MIGRATION_PAUSE` is set the
   helper writes `TimeoutStartSec=infinity`, so systemd never kills the paused
   daemon during this step's checks. Poll `ddl-reached`. Require `in_transaction=true`. A separate SQLite
   connection must see the copied schema and compatibility record from
   `before.json`. Run candidate `Database(path)` against that ledger: it must
   refuse with `cobox install` and `cobox serve` when numbered migrations are
   pending, or succeed when none are. Require no schema change. Save the isolated service PID and journal.

4. Kill only the candidate's main process at that boundary and poll to ready:

   ```sh
   systemctl --user kill --kill-whom=main --signal=SIGKILL "$COBOX_MIGRATION_UNIT"
   "$CANDIDATE" -P "$HELPER" wait
   "$CANDIDATE" -P "$HELPER" inspect > "$COBOX_MIGRATION_ROOT/migrated.json"
   ```

   Require a replacement PID, the candidate
   schema, the declared compatibility minimum and unchanged seeded deployment,
   lease and event. Require healthy integrity and foreign keys. The SQL trace
   must contain `BEGIN IMMEDIATE` from the killed process without its `COMMIT`,
   and a committed transaction from its replacement. Require one schema-marker
   write per pending numbered migration, and none for metadata alone. The pause
   marker makes the injection occur only on the first attempt.

5. Exercise installation and repeat startup with tracing independent of the pause:

   ```sh
   unset COBOX_MIGRATION_PAUSE
   cp "$COBOX_MIGRATION_TRACE" "$COBOX_MIGRATION_ROOT/trace-before-repeat.jsonl"
   "$CANDIDATE" -P "$HELPER" install
   systemctl --user restart "$COBOX_MIGRATION_UNIT"
   "$CANDIDATE" -P "$HELPER" wait
   ```

   Poll `/api/version` to ready. Require another PID, identical schema and
   compatibility minimum, and unchanged seeded rows. Inspect the unit to require
   `COBOX_MIGRATION_TRACE` and the absence of `COBOX_MIGRATION_PAUSE`. Require
   additional trace records with that daemon PID, including a `PRAGMA user_version`
   read and `BEGIN IMMEDIATE` / `COMMIT`. Require no additional
   `PRAGMA user_version =` write. An empty trace suffix fails this step.

6. Stop the candidate and start only main's isolated reader on the same ledger:

   ```sh
   systemctl --user stop "${COBOX_MIGRATION_UNIT%.service}.socket" "$COBOX_MIGRATION_UNIT"
   export COBOX_CONFIG="$COBOX_MIGRATION_ROOT/reader.toml"
   COBOX_MIGRATION_UNIT="$READER_UNIT" "$READER" -P "$HELPER" install
   "$READER" -P "$HELPER" wait
   "$READER" -P -m cobox ls --json
   "$READER" -P "$HELPER" probe > "$COBOX_MIGRATION_ROOT/reader-after.json"
   ```

   When main is below the declared reader floor, require install, startup and
   direct `Database(path)` reads to refuse with the required schema and upgrade
   command. Require the ledger and seeded rows to remain unchanged, with no
   reader worker running. Skip the following read/write gates for that reader.

   For a compatible reader, require its CLI to list `mig-probe`. The helper directly opens main's `Database(path)`; require it to
   create `mig-second`, heartbeat and release its own lease, and read the seeded
   events. The schema and compatibility minimum must match `migrated.json`.
   Require healthy integrity and foreign keys.

7. Save the isolated journals and JSON/SQL evidence. Disable and stop only
   `SEED_UNIT`, `READER_UNIT` and `COBOX_MIGRATION_UNIT` and their sockets, remove
   their files from `~/.config/systemd/user/`, run
   `systemctl --user reset-failed` on those six units so the killed candidate
   leaves no failed record, then run `systemctl --user daemon-reload`. Require all three
   services and sockets inactive and the sandbox port closed. Require the shared
   service active with its recorded `InvocationID`. Preserve the sandbox for
   inspection. No fixture is requested, so fixture drift is inapplicable.

Record pass or fail for fresh installation, seed and copy, interrupted uncommitted
DDL, restart recovery, repeat startup, main's CLI/library reads and writes, and
cleanup. On failure, capture the isolated journal and ledger state before
investigating; never repair the ledger by decrementing its schema marker.
