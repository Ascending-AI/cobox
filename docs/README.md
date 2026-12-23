# cobox docs

Each line names the question a doc answers. Read the doc before changing what it covers. Runbooks have their own [index](../runbooks/README.md).

- [Concepts](concepts.md): What are deployments, leases, jobs, admission, pressure relief, lifecycle, protection, pins and events, and how do eval servers and apps use cobox?
- [Fixtures](fixtures.md): How does cobox pick, attach, verify, build and capture a fixture, and what does drift mean?
- [Operating](operating.md): How is cobox installed, updated and recovered on a box; how are instance names and ports checked for collisions; how do I add a ledger migration?
- [Reference](reference.md): What exactly does each command, config key, ledger table and HTTP route do; which calls are attempts, how are requests grouped and timed, and how is bounded failure detail retained?
- [Improvement targets](improvement-targets.md): How does the read-only API compute ADR 0012's measure, guardrails, drivers and qualified causes over a time window, and which evidence stays unknown?
- [App contract](app-contract.md): What must an application's `cobox.yaml` and adapter provide, and when does cobox call each subcommand?
- [Fork contract](fork-contract.md): How does cobox create, stamp, look up and remove forks with the built-in `git-worktree` backend or an external fork tool?
- [Replay](replay.md): How are admission inputs retained and scored across revisions, and how do prospective windows work?
- [Conformance](conformance.md): Which behaviour do other programs rely on, and how is it tested without importing `cobox`?
- [ADRs](adr/): Why is cobox built the way it is? One settled decision per file.
- [Vision](vision.md): What are cobox's three progressive architectural visions (Vision A, B, and C), which one is the active build target, and what are cobox's non-goals?
- [Doc style](agents/doc-style.md): How do reference docs, runbooks, `AGENTS.md` and ADRs read?
- [Onboarding skill](agents/onboarding-skill.md): How does a coding agent onboard a host and repository onto cobox (admission-only, declarative `cobox.yaml`, or custom schema-1 adapter)?
- [Way of working](agents/way-of-working.md): Where does a fact, plan or friction report go, what validation does a change need, and how is a design gap closed?
- [Glossary](../CONTEXT.md): What does a cobox term mean, and which words should I avoid?
