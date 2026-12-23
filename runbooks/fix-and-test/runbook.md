# Fix and test a cobox problem

This runbook takes a cobox problem from claim to installed fix, following the [cobox friction rules](../../AGENTS.md#cobox-friction). Only the sections from [start an isolated daemon](#start-an-isolated-daemon) to [clean up](#clean-up) are validation under the [runbook rules](../RULES.md); they run an isolated daemon with its own config, ledger, port and lock. The shared `cobox.service` changes only at the final `cobox update`.

## Claim the problem

1. Search open friction issues and PRs for the problem:

   ```sh
   gh issue list --repo Ascending-AI/cobox --label cobox-friction --search "<words>"
   gh pr list --repo Ascending-AI/cobox --search "<words>"
   ```

   If an open PR fixes it, use its workaround and stop. If an issue matches, comment on it that you are fixing it. Otherwise file one with `--label cobox-friction` and say the same.
2. Carry on with your own task using a workaround, and fix cobox in parallel, for example through a subagent. If the fix proves hard, write what you learned on the issue and leave it open.

## Make the change

1. Create a worktree from the latest main:

   ```sh
   git -C <cobox checkout> fetch origin
   git -C <cobox checkout> worktree add <new path> -b <branch> origin/main
   ```

2. Write a failing test, fix the code, and update the doc that describes the behaviour (see the [docs index](../../docs/README.md)). For HTTP changes, run `just openapi`.
3. Run `just check` from the worktree root. Expect every step to pass.
4. Decide whether the change needs a live test, using the [cobox friction rules](../../AGENTS.md#cobox-friction). If not, skip to [merge and install](#merge-and-install).

## Start an isolated daemon

Run these steps from the worktree root in a shell without `COBOX_CONFIG` or `COBOX_URL`, so `cobox` still addresses the shared daemon.

1. Check the box has room. Run your own throwaway deployments one at a time.

   ```sh
   cobox status --json | jq '{load1, mem_available_gib: ((.mem_available_bytes // 0) / 1073741824), ceilings: (.ceilings | {load1_max, mem_available_min_gib})}'
   ```

   Expect `load1` well below `load1_max` and available memory well above `mem_available_min_gib`. If not, wait.
2. Create the sandbox. Pick a ready fixture id from `cobox fixture ls` when the
   test attaches one. The sandbox borrows it at deploy.

   ```sh
   ROOT=$(mktemp -d /tmp/cobox-sandbox-XXXXXX)
   uv run --locked python runbooks/sandbox.py "$ROOT"
   systemctl --user show cobox.service -p MainPID --value > "$ROOT/shared-pid"
   ```

   Expect a fresh daemon id and `$ROOT/env.sh` printed.
3. Set `NAME` to `<id>-<name>` using that daemon id. Check the qualified name's
   adapter-declared ports against the shared daemon's recorded deployments and
   host listeners before starting. If the adapter derives ports from a name hash
   (for example `cksum(name) % 1000`), compare the hash:

   ```sh
   hash() { echo $(( $(printf %s "$1" | cksum | cut -d' ' -f1) % 1000 )); }
   hash "$NAME"
   for n in $(cobox ls --json | jq -r '.[] | select(.state != "gone") | .instance'); do echo "$(hash "$n") $n"; done | sort -n
   . "$ROOT/env.sh"
   ```

   Expect the qualified name's number absent, including paused deployments.
   From here on, `cobox` addresses the sandbox; use another shell for the box.
   The sandbox adopts only names with its own `<id>-` prefix; only the box or
   the realm owner adopts other observed names.
4. Start the isolated daemon as a user unit and record it:

   ```sh
   ID=$(sed -n 's/^daemon_id = "\([^"]*\)"/\1/p' "$COBOX_CONFIG")
   UNIT=cobox-$ID-sandbox
   systemd-run --user --unit="$UNIT" --working-directory="$PWD" \
     --property=StandardOutput=append:"$ROOT/daemon.log" \
     --property=StandardError=append:"$ROOT/daemon.log" \
     --setenv=PATH="$PATH" --setenv=HOME="$HOME" \
     --setenv=COBOX_CONFIG="$COBOX_CONFIG" --setenv=COBOX_URL="$COBOX_URL" \
     -- "$PWD/.venv/bin/python" runbooks/isolated-serve.py "$ROOT"
   curl -s --retry 30 --retry-connrefused --retry-delay 1 "$COBOX_URL/api/version"
   systemctl --user show "$UNIT" -p MainPID -p InvocationID | tee "$ROOT/unit"
   ```

   Expect `source` under this worktree's `src/cobox`. `cobox ls` excludes the box's stamped deployments. Check that the deploy JSON
   and `cobox ls --json` show the qualified instance name.

## Test live

1. Pick the runbook for the behaviour you changed from the [runbook index](../README.md) and run it against the isolated daemon. For deploy, attach, jobs or destroy, run [eval end to end](../eval-e2e/runbook.md).
2. For cleanup changes, inject a stop failure only in the scenario-owned adapter.
   Require `cleanup incomplete` and `cobox destroy INSTANCE` in the failure,
   a degraded row, retained checkout and leases, and a bounded attempt reason
   without stderr. Run GC twice and require no stop retry inside backoff. Restore
   the adapter, retry destroy explicitly and require gone state with no unknown
   stop evidence. Repeat with a gone fork and require GC to honor the same backoff.
   For fixture builds, inject the stop failure after verification and require the
   fixture and its evidence to remain ready. Use only the fake app for this build;
   never ingest an application corpus to test teardown.
3. Give every throwaway a short `--ttl` and your own `--owner`. Destroy it before starting the next.
4. For fork-intent recovery, make the scenario-owned tool lose its returned path
   after creating a fork. Retry the same instance with an unrelated checkout, then
   run `cobox gc --dry-run --json` and `cobox gc --json`. Require the intent to stay
   reported with an unstamped tool, or the stamped fork to be reclaimed with a stamped fork tool. Require
   the unrelated checkout and its marker to remain.
   Before GC, require `cobox forget` to refuse a recoverable stamped fork with
   next command `cobox gc`, both with and without the unrelated live row.
   With the old tool, require the report to say cobox cannot tell whether the
   fork is the live checkout, name `cobox show` and require comparing paths
   before any removal. It names neither tool removal nor `cobox destroy`.
   After comparing paths and confirming waste, remove only the scenario-owned
   fork through the tool and run `cobox forget`.
   Require the intent to disappear while the live row, its leases and checkout
   marker stay unchanged. Repeat with `--checkout`
   pointing at the interrupted fork carrying a `cobox-owner.json` stamp.
   Require refusal naming `cobox gc` before a row exists, then run `cobox gc` and
   retry with `--fork`. Require checked destroy to remove the retried fork.
5. For interrupted-fork GC, record a discovered live row on the stamped fork's
   path without a verified ownership handoff. Run dry-run and real GC twice.
   Require no reclaim, a report naming `cobox show`, and the checkout, row and
   leases unchanged. Follow `cobox forget` and require only the intent to go.
   Repeat with another instance's live row, including a symlink to the fork,
   and with lookup unavailable and the intent's path unknown. Require Unknown,
   no removal advice, and `cobox show` naming the holding row when its path is
   known. Forget drops only the intent, retaining the fork, row and leases.
   Repeat with a protected instance's interrupted fork. With a matching creation
   stamp and no live row using the fork, require dry-run reclaim, forget refusal
   naming `cobox gc`, then real reclaim and no intent. Retry `--fork` and require
   successful creation with the new incarnation's marker. A gone row at that path
   or an unrelated live row must not block reclaim. For every other protected
   case, require Unknown, no removal advice, and forget dropping only the intent.

## Clean up

1. Record each throwaway's resources, release its leases and destroy it through the isolated daemon:

   ```sh
   cobox show <name> --json > "$ROOT/<name>.json"
   cobox release --instance <name> --owner <owner> --all
   cobox destroy <name>
   ```

   Expect `destroyed`.
2. Check nothing is left, using the recorded names and the shared locators in `infra.sh`:

   ```sh
   . "$ROOT/infra.sh"; R="$ROOT/<name>.json"
   K="kubectl --kubeconfig $KUBECONFIG --context $KUBE_CONTEXT"
   $K get ns "$(jq -r .namespace "$R")"
   test -e "$(jq -r .checkout_path "$R")" && echo checkout left
   $K -n "$POSTGRES_NAMESPACE" exec "$POSTGRES_TARGET" -- psql -U "$POSTGRES_USER" -d postgres -Atc "select datname from pg_database" | grep -xF -f <(jq -r '.databases[]' "$R")
   for kind in collections aliases; do curl -s ${QDRANT_HOST:+-H "Host: $QDRANT_HOST"} "$QDRANT_HTTP_URL/$kind" | grep -o "$(jq -r '.qdrant.alias_prefix // empty' "$R")[^\"]*"; done
   ```

   Expect `NotFound` and no other output. Skip the Qdrant line when the deployment recorded no `alias_prefix`.
3. Stop the isolated daemon and confirm the shared one was not restarted:

   ```sh
   systemctl --user stop "$UNIT"
   [ "$(systemctl --user show cobox.service -p MainPID --value)" = "$(cat "$ROOT/shared-pid")" ] && echo shared daemon unchanged
   ```

   Expect `shared daemon unchanged`. Keep `$ROOT` as evidence until the PR merges.

## Merge and install

1. Open a PR. Get an independent review and green CI, rebase onto main if it moved, then squash merge.
2. In a new shell without the sandbox's `env.sh`, wait for the `cobox` CI run on the merge commit to pass, then install it on the box at once:

   ```sh
   gh run list --repo Ascending-AI/cobox --commit <merge sha> --workflow ci.yml
   cobox update --json
   ```

   Expect `outcome: updated` with `to_revision` containing the merge commit, or `outcome: skipped` with reason "up to date" when the update timer installed it first. Check either revision with `git merge-base --is-ancestor <merge sha> <revision>`. Any other outcome names its cause in `reason`; fix that and rerun. Never patch the installed cobox by hand.
3. Close the friction issue with the PR link, and remove the worktree with `git worktree remove`.
