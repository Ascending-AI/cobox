# Search Lab — One Setup, Three Graduated Beats

> **Mental model:** cobox turns a shared Linux box into a lease-protected deployment cache with capacity-gated admission and ingest-once stateful fixtures.

## Why not `docker compose` or bare Git worktrees?

When two engineers or coding agents share one development box without cobox:

1. Parallel test suites and builds stampede CPU and RAM until the kernel OOM-kills a neighbor.
2. Two actors testing the same revision spin up duplicate stacks, collide on host ports, or tear down a stack someone else is still querying.
3. Every run re-ingests the same corpus from scratch—or silently runs against stale data after a corpus edit.

This self-contained example runs a real SQLite FTS5 corpus-search server ([app.py](app.py)) on a cobox-managed volume fixture with **zero Docker, zero Kubernetes, and zero cloud credentials**.

## Run the isolated walkthrough

```sh
uv run python examples/search-lab/demo.py
```

Add `--step` to pause between beats. The script creates a disposable Git repository and an isolated cobox daemon in a temporary directory (`127.0.0.1:<ephemeral-port>`, `pressure_relief = false`), attaches to a running shared box daemon for coordinated admission when one answers at `127.0.0.1:8770` (or runs standalone with `--no-shared-admission`), prints every `cobox` CLI command and real receipt, and removes every deployment, fixture, ownership-verified sandbox unit, and temp file on exit, `Ctrl-C`, `SIGTERM`, or `SIGHUP`. It never reads or modifies `~/.config/cobox` or shared `cobox.service`.

## The three beats (four concepts, introduced one at a time)

### Beat 1 — Capacity-gated admission (zero apps required)

Concept: **measured admission**. Before any application is registered, `cobox doctor` verifies host ceilings and `cobox run` admits two parallel jobs (`agent-a` and `agent-b`) against live CPU load and available memory:

```text
$ cobox doctor --config $COBOX_CONFIG
[ok]   apps          0 apps configured (admission-only mode)
[ok]   kubernetes    disabled (kubernetes = false); kubectl not required
[ok]   daemon        reachable at http://127.0.0.1:<port>

$ cobox run --class other --owner agent-a -- ... &
$ cobox run --class other --owner agent-b -- ... &
agent-a: admitted on measured headroom
agent-b: admitted on measured headroom
```

### Beat 2 — Warm cache sharing & lease protection

Concept: **shared leases**. Registering and verifying the app (`cobox app add` → `cobox app verify`) lets `agent-a` deploy revision `HEAD` once and lets `agent-b` attach to the exact same running stack with zero rebuild. Trying to pause the deployment while live leases exist fails fast with the exact remedy:

```text
$ cobox app verify search-lab --config $COBOX_CONFIG
PASS manifest: schema 1, app search-lab, runtime host
PASS describe: namespace search-lab-verify01, 1 port(s), 0 databases (store-agnostic), 1 volume(s)

$ cobox deploy --rev HEAD --fork --source $REPO --owner agent-b --ttl 15m
deployed <id>-lab (ready)
# cobox ls -> LEASES: agent-a:active,agent-b:active (same instance, zero rebuild)

$ cobox pause <id>-lab
cobox: deployment '<id>-lab' is active (held by live lease); next: release active leases or inspect with cobox show <id>-lab
```

### Beat 3 — Stateful volume fixtures, drift refusal & protection

Concepts: **volume fixtures** and **input digests**. `cobox fixture build` runs explicit ingestion once—indexing `corpus.jsonl` into SQLite FTS5, stopping the host stack cleanly (`SIGTERM` → exit `0`), and snapshotting `$COBOX_VOLUME_DATA` into a read-only fixture.

A subsequent `cobox deploy --recipe corpus-smoke` clones the pre-indexed volume and serves `GET /search?q=consensus` immediately without re-ingesting. Editing `corpus.jsonl` changes the adapter's SHA-256 input digest so cobox refuses stale reuse (exit `3`) and prints the exact rebuild command; removing the fixture while still attached is refused until the deployment is destroyed:

```text
$ cobox deploy --rev HEAD --recipe corpus-smoke --fork --source $REPO --owner agent-b --ttl 15m
Attaching fixture <fixture-id> to new deployment <instance> (built 0 days ago); 0 ingestion-path commits since. Inputs match (sha256:..., corpus.jsonl (60 documents)).
deployed <instance> (ready)

$ curl -s http://127.0.0.1:<port>/search?q=consensus
# -> {"count": 4, "indexed_docs": 60, "hits": [{"id": "doc-001", "title": "Raft Consensus Basics", ...}]}

$ cobox deploy --rev HEAD --recipe corpus-smoke --fork --source $REPO --owner agent-c --dry-run
cobox: inputs_changed: fixture inputs (corpus.jsonl (60 documents)) differ from target (corpus.jsonl (61 documents))
cobox fixture build --recipe corpus-smoke --rev <new-sha> --source $REPO

$ cobox fixture rm <fixture-id>
cobox: fixture '<fixture-id>' is referenced by deployments: <instance>; next: cobox events
```

## Copyable reference files

| File | Role |
|---|---|
| [cobox.yaml](cobox.yaml) | Schema-1 host-runtime manifest with explicit `capabilities` (`pause`, `recover`, `fixtures`, `selftest`) |
| [adapter.py](adapter.py) | Reference schema-1 adapter (`describe`, `start`, `ready`, `stop`, `recover check`, `identity`, `fixture *`, `selftest`; zero cobox imports) |
| [app.py](app.py) | Stdlib-only SQLite FTS5 HTTP search server handling `SIGTERM` cleanly |
| [corpus.jsonl](corpus.jsonl) | Bundled technical corpus indexed during `fixture prepare` |
| [demo.py](demo.py) | Isolated sandbox harness executing all three beats |

## Next steps

- Need a simpler starting point with **zero adapter script**? See [examples/declarative-starter](../declarative-starter/README.md) (`processes:` / `services:` + `volumes:`) and graduate back here when you need recipe-driven fixtures.
- Onboarding your own repository with a coding agent? Follow [docs/agents/onboarding-skill.md](../../docs/agents/onboarding-skill.md).
