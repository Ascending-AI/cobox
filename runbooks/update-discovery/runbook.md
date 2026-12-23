# cobox update discovery stops at its history boundary

Follow [runbook rules](../RULES.md). Run from the repository root in
`bash`, with authenticated `gh` access to the canonical repository.
This scenario invokes cobox from this checkout and only reads GitHub.
It reads `[update].repository` from cobox's config (or `COBOX_UPDATE_REPO`
when overridden).
Read [automatic updates](../../docs/operating.md#automatic-updates)
for update admission, ledger recovery, failed-candidate memory and skip outcomes.
Validate installation with the
[automatic update runbook](../auto-update/runbook.md). Abort on an API
error or a failed assertion; retain the printed evidence.

1. Use main's head as the installed pin.

   ```sh
   uv run --locked python - <<'PY'
   import json, os
   from unittest.mock import patch
   from cobox.core import update
   from cobox.core.config import load_config

   repo = os.environ.get("COBOX_UPDATE_REPO") or load_config(create=False).update.repository
   assert repo, "set [update].repository in cobox's config or COBOX_UPDATE_REPO"
   gh = update._gh
   head = gh(f"repos/{repo}/commits/main")
   installed = head["sha"]
   endpoints = []
   def counted(endpoint):
       endpoints.append(endpoint)
       return gh(endpoint)
   with patch.object(update, "_gh", counted):
       selected = update.candidate_revision(installed, repo)
   print(json.dumps({"installed": installed, "selected": selected, "endpoints": endpoints}))
   assert selected == installed
   assert len(endpoints) <= 3 + 2 * update.DISCOVERY_LIMIT + len(update.RUNS_RETRY_DELAYS)
   assert sum("/commits?" in e for e in endpoints) == 1
   assert any("since=" in e for e in endpoints)
   assert not any("path=" in e for e in endpoints)
   assert not any("/runs?" in e for e in endpoints)
   PY
   ```

   Expect the selected revision to equal the pin, one date-filtered history
   request, and no CI requests for commits the pin contains. The printed
   endpoints must stay within the updater's call bound. Abort if main advances
   during the check.

2. Withhold CI evidence for main's head while using live commit and ancestry
   responses. Pin its parent so the head is outside the installed history.

   ```sh
   uv run --locked python - <<'PY'
   import json, os
   from unittest.mock import patch
   from cobox.core import update
   from cobox.core.config import load_config

   repo = os.environ.get("COBOX_UPDATE_REPO") or load_config(create=False).update.repository
   assert repo, "set [update].repository in cobox's config or COBOX_UPDATE_REPO"
   gh = update._gh
   commits = gh(f"repos/{repo}/commits?sha=main&per_page=1")
   newest = commits[0]["sha"]
   installed = gh(f"repos/{repo}/commits/{newest}")["parents"][0]["sha"]
   endpoints = []
   def without_ci(endpoint):
       endpoints.append(endpoint)
       return {"workflow_runs": []} if "/runs?" in endpoint else gh(endpoint)
   with patch.object(update, "_gh", without_ci), patch.object(update.time, "sleep"):
       try:
           update.candidate_revision(installed, repo)
       except update.UpdateSkip as error:
           reason = str(error)
       else:
           raise AssertionError("discovery must skip without passing CI")
   print(json.dumps({"installed": installed, "newest": newest, "reason": reason, "endpoints": endpoints}))
   assert reason == (
       f"newer cobox commit {newest[:7]} has no cobox CI result visible on GitHub yet; "
       f"rerun `cobox update` in 30 s; staying on {installed[:7]}"
   )
   assert len(endpoints) <= 3 + 2 * update.DISCOVERY_LIMIT + len(update.RUNS_RETRY_DELAYS)
   assert sum("/commits?" in e for e in endpoints) == 1
   runs = [e for e in endpoints if "/runs?" in e]
   assert runs and all("/actions/workflows/ci.yml/runs?" in e for e in runs)
   assert all("branch=main" in e and "event=push" in e for e in runs)
   assert not any("path=" in e for e in endpoints)
   PY
   ```

   Expect the reason to identify the cobox commit without passing CI and the
   installed pin. Commit discovery and ancestry checks use live GitHub data;
   CI absence is injected in this process. Retain both outputs as evidence.
