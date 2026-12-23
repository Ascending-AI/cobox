# cobox agent rules

## Goals

- Keep the shared development box usable for every person and agent on it: record every deployment's use and never block a teammate.
- Use as much of the box as possible: divide measured capacity by stated demand and priority, with fixed limits only for shared resources ([ADR 0002](docs/adr/0002-cobox-treats-deployments-as-a-cache.md)).
- Rebuild nothing that could be reused. Build fixtures and ingest only on explicit request.
- Let many agents and isolated daemons work at once without harming each other's deployments, jobs or data ([ADR 0008](docs/adr/0008-ownership-is-stamped-on-each-resource.md)).
- Protect irreplaceable data; protection lives only in cobox ([ADR 0007](docs/adr/0007-applications-describe-themselves-to-cobox.md)).
- Stay application-generic: application knowledge lives in the application's `cobox.yaml` and adapter ([ADR 0007](docs/adr/0007-applications-describe-themselves-to-cobox.md)).
- Fail fast: every refusal or failure names the reason and the next command.
- Prefer the simplest design that is right: a small CLI whose main commands carry their own checks, with few flags.

## Non-negotiables

- Every effect that stops, scales, drops, deletes, re-points or removes a resource must check its ownership stamp at the effect. Workflow filters never replace this check.
- Never copy another daemon's fixture row. Borrow through its owner's API; only the fixture owner may drop its templates or artifacts.
- Keep leases shared. Several owners may lease one deployment; tenants isolate their data and admission governs contention.
- Admit builds, ingestion and eval jobs through cobox's job classes and capacity limits.
- Reuse the selected fixture by sharing, resuming or retargeting, then attaching. Never ingest automatically.
- Include fixture drift's `summary` in the summary to the human.
- Protect irreplaceable corpora with immutable, versioned fixtures. Only an uncaptured corpus's owner may redeploy at another revision, migrate, reset identities, reconfigure, destroy or add tenants. Force does not bypass protection.
- Select fixtures by recipe and the app's inputs answer; unknown inputs block recipe reuse; never select by recipe name alone.
- Never key fixture reuse only on a commit or migration tree. Keep verification receipts tied to the target shape.
- Preserve fixture identity and receipt evidence in deployment records. Keep ingestion inputs covered by the app adapter's identity answer.
- Keep app behavior settings and their configuration fingerprint in the app adapter; cobox treats those answers as opaque.
- State demand and let cobox divide capacity. Fixed concurrency limits belong only to shared resources, in one place.
- Let transient provider errors retry. Wait for the job's final state and read its recorded reason.
- Hold a live lease to keep a deployment running. `--ttl` sets lease duration; pins do not prevent pressure relief.
- Run one shared daemon. Isolated daemons follow the runbook rules; never start, stop or restart the shared `cobox.service` during validation.
- Check every adapter-declared host port against recorded deployments and listening host ports before starting an instance.
- Append ledger migrations following the ledger migration rules in the operating doc. Keep applied SQL and declarations immutable. Evaluate compatibility across reads, writes, uniqueness, lifecycle and GC.
- For API changes, regenerate and commit `openapi.json` with `just openapi`; renaming or removing a route or field breaks the eval server and needs a compatible transition.
- Behavior other software relies on gets a conformance test; conformance tests never import `cobox`.
- Raise rule conflicts and update the guidance after a decision; do not work around rules locally.

## cobox friction

- When cobox gets in your way, claim the problem before fixing it: search open `cobox-friction` issues and PRs, comment on a match, otherwise file an issue. Keep working with a workaround and fix cobox in parallel. If the fix proves hard, record what you learned on the issue.
- Test live, on an isolated daemon, only when a change alters what cobox does to deployments, jobs or its ledger: deploy, attach, retarget, pause, resume, destroy and cleanup, admission, or ledger migrations. Other changes need `just check` and review.
- After merging a cobox PR, run `cobox update` as soon as main's CI passes. Never patch the installed cobox by hand. If the box daemon stops answering after a release switch, run `cobox-repair` from the box shell, check `cobox status`, and claim the problem as [cobox friction](#cobox-friction) describes.

## Measured development

- cobox's development is steered by the main measure, guardrails and drivers in [ADR 0012](docs/adr/0012-development-is-steered-by-measured-goals.md). Drivers explain movement; an improvement target may be one cause within a driver, and qualifies on its loss in the main measure or its guardrail events, never on the driver's value.
- Every friction issue and PR names the goal and the measure or guardrail it moves, with the expected effect stated before code, or the design-property goal it serves, such as simplicity or staying application-generic. A behaviour change no measure covers says so and what the measures miss.
- Register improvement claims before code and open their replay windows at the commit; reviewers score with main's replay harness against the candidate's own base under [ADR 0016](docs/adr/0016-changes-are-scored-by-replaying-recorded-decisions.md).
- Never copy job logs or `diagnose` answers into issues or PRs.

## Design gaps

- A design gap is a question the design leaves unanswered, such as who cleans up a deployment no live lease still holds. A bug where the design is clear and the code is wrong follows the friction path.
- Close a design gap with online research: reduce it to its abstract essence, and have researchers find the most successful production designs that solve that abstract problem.
- When data on how cobox operates would inform the decision, add experimenters. They read the ledger, events and logs, or run an isolated daemon; they never change the shared daemon or others' deployments.
- Research yields a recommendation. Agents accept it as an ADR when research makes it certain that successful comparable systems, guided by similar objectives, use the design: an independent reviewer given the research but not the recommendation reaches the same design ([ADR 0012](docs/adr/0012-development-is-steered-by-measured-goals.md)).
- Without that consensus, keep researching and experimenting until further work stops changing the answer; then the human arbitrates.
- Changes to the [goals](#goals), to the definition of the main measure or a guardrail, or that weaken a protection or ownership non-negotiable are the human's decision.
- Every design, research report and ADR states which [goals](#goals) it advances, where it pulls against any of them, and why that trade is accepted.

## Checks and git flow

- Run `just check` from the repository root. Tests use the fake application in `tests/fixtures/fakeapp/` and must not require an app checkout.
- Use trunk-based development: branch from latest main, keep branches short lived, and squash merge PRs.
- An agent may merge its own PR once an independent reviewer has passed it and CI is green.
- Keep planning in GitHub Issues. Keep durable rules and reference docs in the repository.
- List every new doc in the [docs index](docs/README.md) and every new runbook in the [runbook index](runbooks/README.md); `just check` fails otherwise.

## Required reading

- Before changing cobox, find the docs that cover the change in the [docs index](docs/README.md) and read them, including the glossary before changing domain vocabulary.
- Before testing a change, read the [runbook index](runbooks/README.md); its fix-and-test runbook covers the whole path from claim to `cobox update`.
- Document behavior in `docs/` following the doc style, and change the README only when cobox's purpose or getting started changes.
