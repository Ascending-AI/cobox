# Contributing to cobox

cobox uses trunk-based development on `main`: open short-lived branches from the latest `main` and merge pull requests with squash merges once CI is green and an independent reviewer approves.

## Local verification

Prerequisites: Python (matching [`.python-version`](.python-version)), [`uv`](https://docs.astral.sh/uv/), and [`just`](https://github.com/casey/just).

Run the full check suite from the repository root before opening or updating a pull request:

```sh
just check
```

See [`justfile`](justfile) for the checks included in `just check`. All tests use the fake application in [`tests/fixtures/fakeapp/`](tests/fixtures/fakeapp/) and require no external application checkout or running infrastructure.

## Rules and architecture

Before making changes, read the relevant docs in [`docs/README.md`](docs/README.md) and the non-negotiables in [`AGENTS.md`](AGENTS.md) (ownership stamps at every destructive effect, append-only ledger migrations, OpenAPI updates via `just openapi`, black-box conformance tests in [`docs/conformance.md`](docs/conformance.md), and doc/runbook index updates). Reference prose follows [`docs/agents/doc-style.md`](docs/agents/doc-style.md).

## AI coding agents

AI coding agents working in this repository must read and follow [`AGENTS.md`](AGENTS.md) and the docs indexed in [`docs/README.md`](docs/README.md).

## Reporting security issues

Do not open public issues for security vulnerabilities. Follow [`SECURITY.md`](SECURITY.md).

## License

Contributions to cobox are licensed under the [Apache License, Version 2.0](LICENSE).
