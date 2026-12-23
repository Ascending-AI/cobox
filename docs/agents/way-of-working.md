# Way of working

Planning, tracking, and everything in flight live in **GitHub Issues**. The repo holds only **durable, code-facing artifacts**: decisions, vocabulary, agent-executed runbooks and reference docs. The test for belonging in the repo: an agent needs it while touching code, at HEAD, offline. Research, plans, decision debates and status belong on the issue.

## Routing

| Artifact | Home |
| --- | --- |
| Work item, research report, implementation plan or design debate | GitHub Issues in `Ascending-AI/cobox` |
| Friction report from using cobox | GitHub issue in `Ascending-AI/cobox`, label `cobox-friction` |
| Decision with lasting architectural weight | `docs/adr/` |
| Domain vocabulary | Root `CONTEXT.md`; honor its `_Avoid_` lines |
| Live validation procedure | `runbooks/<scenario>/runbook.md` |
| Behavior, flags, edge cases, recovery or configuration | `docs/<topic>.md` |
| Human entry point: purpose, installation and everyday use | `README.md`, linking into `docs/` |
| Rule an agent cannot infer from code | `AGENTS.md`, with required-reading pointers |
| Claude rules import | `CLAUDE.md`, holding only `@AGENTS.md` |

[Doc style](doc-style.md) governs reference prose: current behavior, one home per fact, no ticket references or volatile numbers.

## Runbook norms

A runbook is an **agent-driven test scenario** against a live dev instance, with assertable gates: staged **do → expect**, following [shared rules](../../runbooks/RULES.md). Poll for outcomes, assert output as well as status, and probe values that cannot pass by coincidence.

- Keep one scenario per directory, at `runbooks/<scenario>/runbook.md`.
- Make every runbook safe to run wholesale. Mutations stay within its own seeded scenario state. Destructive maintenance belongs in operational reference docs with a read-first warning.
- Ship or update the runbook that proves a live behavior change, and list it in the [runbook index](../../runbooks/README.md). Validate against an isolated daemon with its own state, port and lock.
- Use an app checkout with a supported `cobox.yaml` as an input. Never control the shared `cobox.service` from a runbook.

## ADR norms

- Number ADRs from `0001`, taking the highest existing number plus one. Do not duplicate numbers.
- Keep one decision per ADR, named `NNNN-kebab-case-title.md`, with a matching H1 and the sections [doc style](doc-style.md#adrs) requires.
- Surface conflicts with an ADR explicitly; never silently override a settled decision.

## Closing design gaps

Close a design gap before building on it:

1. **Abstract the gap.** Strip cobox's names and state the problem as its general form, for example "who reclaims a shared resource that no live owner holds" rather than "who cleans up a deployment no live lease still holds". A gap may split into several abstract problems; name each.
2. **Brief researchers.** Ask for the most successful, production-grade, battle-tested designs that solve each abstract problem. Each answer names the design, how it closes the gap, its known failure modes, and source URLs.
3. **Add experimenters when cobox's own data would decide it.** Examples: how often a case occurs, how long a state lasts, which owners hit it. Experimenters read the ledger, events and logs, or run an isolated daemon per the [runbook rules](../../runbooks/RULES.md).
4. **Write the result.** The report names the gap abstractly, lists the strongest designs with sources, adds any measured data, and ends with a recommendation and a "How this serves cobox's goals" section: the [goals](../../AGENTS.md#goals) the recommendation advances, where it pulls against any of them, and why that trade is accepted. It goes on the issue.
5. **Settle it.** Agents accept the design when an independent reviewer, given the research but not the recommendation, reaches the same design. Otherwise research and experiment until further work stops changing the answer, then the human arbitrates. Goals, measure and guardrail definitions, and weakening a protection or ownership non-negotiable, are the human's decision ([ADR 0012](../adr/0012-development-is-steered-by-measured-goals.md)). Record the settled decision as an ADR.

## Validation and collaboration

- Validate live through the relevant runbook on an isolated daemon when [the cobox friction rules](../../AGENTS.md#cobox-friction) require it; otherwise run `just check` and get review. The [fix and test runbook](../../runbooks/fix-and-test/runbook.md) walks through both.
- Run `just check` for local validation. Gate merges on green CI and an independent review.
- Use trunk-based development: branch from latest main, keep branches short lived, and squash merge PRs. An agent may merge its own PR after an independent reviewer passes it and CI is green.
- Read `CONTEXT.md` and relevant ADRs before exploring.
- Keep load-bearing information in GitHub Issues or the repo. Private agent memory is a cache.
- For live diagnosis, query the request's record before perturbing the system. Report missing decision inputs or step events as instrumentation defects.
- Decision seams emit the inputs, consulted state and freshness, thresholds and outcome that explain a denial, pause, hold or reroute.
