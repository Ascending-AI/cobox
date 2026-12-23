# cobox runbook rules

Read these rules before running any scenario. Runbooks are agent-driven validation: execute each step, inspect the output and judge each gate. An app checkout with a supported `cobox.yaml` is an input; cobox code and its uv environment come from this repository.

## Inputs and isolation

1. Run commands from the cobox repository root and set `COBOX_CHECKOUT="$PWD"`. Set `COBOX_APP_CHECKOUT` to an absolute app checkout path. Use that checkout for application revisions, adapter commands, secrets and deployment sources. Run `git -C "$COBOX_APP_CHECKOUT" …` when inspecting application history.
2. Use the revision under test with `uv run --locked`. Require its reported code identity and source to match the cobox checkout.
3. Create a temporary config with an independent `state_dir`, an unused loopback `bind`, and `repository` set to `COBOX_APP_CHECKOUT`. Set `pressure_relief=false` unless a scenario explicitly tests relief.
4. Give the daemon a separate lock under the temporary directory. Start it through `runbooks/isolated-serve.py ROOT`; it shares the box's admission and renews a daemon lease by default. Its lease holder's GC reclaims a killed daemon's stacks after expiry, grace and independent process evidence. Use `--shared-cobox-url` or `COBOX_SHARED_URL` to select the shared cobox; use `--no-shared-admission` only where no shared daemon exists, or for the stand-in lease holder in the reclaim scenario. That flag opts out of both shared admission and the daemon lease. A ledger that held a lease must restart with its recorded holder and get a renewal accepted before deployment effects; it cannot opt out. A separate state directory alone does not isolate the daemon lock.
5. Export `COBOX_CONFIG` and `COBOX_URL` for every scenario client and worker. Forward them through scenario-owned wrappers where systemd jobs need them. Use uniquely named scenario units and record their PIDs, invocation IDs and ports.
6. Never start, stop or restart the shared `cobox.service` or `cobox.socket`. Never run `cobox install` or `cobox uninstall` against shared units during validation. Any installer or updater exercise must redirect service control to scenario-owned units. Only the box daemon updates cobox: an isolated daemon's `cobox install` installs no update timer and its `cobox update` skips, because release switches are owned by the box daemon.
7. Never edit the shared config or ledger. Discovery may observe shared deployments; keep unrelated instances adopted, registered or protected. Never import another owner's deployment as `kind=cobox` in an isolated ledger except the reclaim scenario's proven-dead child through GC. A non-box daemon adopts only names with its own `<id>-` prefix; only the box or the realm owner adopts other observed names.

## Execution and proof

1. Establish readiness and passing capacity ceilings before queuing work. Admit heavy work through cobox. Create only scenario-owned deployments, leases, tenants, fixtures and jobs.
2. Follow each numbered step and assert every gate. Assert output and persisted evidence as well as status; a successful request alone does not prove the behavior.
3. Poll for an explicit outcome with a deadline. Do not substitute fixed sleeps for completion gates. Probe distinguishable values that cannot pass by coincidence.
4. Use product paths for product validation. For MCP scenarios, establish the debug identity first, gate asynchronous work through the documented wait conditions, and assert the returned evidence. An isolation leak voids a scenario that requires isolation.
5. Treat captured fixtures, template databases and input artifacts as immutable. The document upload artifact lives beside its runbook at [document-upload/document.md](document-upload/document.md); different content requires a separate file.
6. Stop on any failed gate, unexpected shared mutation or unavailable prerequisite. Preserve the trace, decision inputs, events and logs before investigating. Never change shared limits or workloads to force a pass.

## Cleanup and evidence

1. Stop only scenario-owned daemons and units. Destroy only scenario-owned deployments through their isolated cobox daemon. Retain the ledger until its resources are cleaned up.
2. Verify cleanup and confirm the shared daemon's PID or invocation ID is unchanged.
3. Keep evidence outside the repository: pass/fail per gate, revision and code identity, config/state/lock/port, resource names, job IDs, events, traces and relevant before/after output.
4. If a fixture is selected, include its identity, verification and drift `summary` in the report. Preserve failed-gate evidence and any resources a validation driver owns.
