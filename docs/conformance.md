# CLI and HTTP conformance

`just conformance` runs [the black-box suite](../tests/conformance/test_contract.py).
`just check` and CI run it separately from unit tests, with `--confcutdir` to exclude
their Python fakes. It requires no application checkout or running infrastructure.
Unit and conformance tests run in parallel (`-n auto` in CI, bounded to `-n 4` locally via
`just check`) with work stealing, so one file's tests may run concurrently on different
workers; each test therefore owns every port, path and daemon it uses.
CI splits both suites across parallel runners: conformance with `--conformance-shard K/N`
and unit tests with `--unit-shard K/N` (where CI derives `N` from `strategy.job-total`).
[The conformance shard split](../tests/conformance/sharding.py) and
[the unit shard split](../tests/unit_sharding.py) each assign every `test_*.py` file to
exactly one shard, balanced by measured per-file seconds;
[the conformance shard check](../scripts/check_conformance_shards.py) and
[the unit shard check](../scripts/check_unit_shards.py), run by CI and `just check`,
fail if a suite's shards miss or repeat a test. `just conformance` runs the full conformance
suite, and `just check` runs both suites unsharded. Tests marked `serial` depend on prompt
thread scheduling or assert wall-clock latency bounds and run afterwards without workers
(on the first unit shard in CI). Both groups run
with pytest's default temporary directory. Managed checkout helpers seed the fake
application only inside the test's scratch tree, identified by its namespace shim
directory. Seeding does not depend on the system temporary directory or on
pytest's basetemp location.

Each test owns a subprocess, temporary config, state directory, loopback port and
daemon lock. The [isolated launcher](../runbooks/isolated-serve.py) calls the daemon
entry point with that lock, following [runbook isolation rules](../runbooks/RULES.md).
Tests interact through `cobox` and HTTP. Migration checks inspect SQLite format
metadata; retarget checks seed fixture metadata without building data. The expected ledger step is pinned in the suite independently of
cobox's migration list. Update it when appending a migration.

[PATH shims](../tests/conformance/shims.py) and a local HTTP proxy stand in for
Kubernetes, PostgreSQL, systemd and Qdrant; no real infrastructure call ever succeeds.
Home and XDG directories point into the sandbox.

The contracts cover ledger startup and reader compatibility, CLI deployment JSON,
job outcomes and logs, explicit caller PATH and HOME forwarding without unrelated
caller variables, missing-PATH failure guidance with an executable retry command,
job and adapter kubectl pins through wrappers that replace the environment
variable, kubectl plugin arguments and environment, longest plugin matching and
builtin precedence, fresh credential-helper lookups and bounded non-exec shim
recursion, shared leases, deployment scheduling, and prepared state.
The `cobox --version` contract covers single-line output, exit 0 and no user configuration or daemon access.
The install contract covers an isolated daemon's `cobox install` succeeding on a clean box with the built-in `git-worktree` default (requiring no external fork tool or `rustc`), writing and enabling its socket, service and GC units with no update units, removing stale update units, refusing before any effect when a configured external fork tool is missing or fails `preflight`, and `cobox uninstall` removing what remains.
Fork contract conformance covers the built-in `git-worktree` default (deploy under default and custom `forks_dir`, atomic ownership stamping, interrupted-fork GC recovery, destroy, and foreign-stamp refusal) and the generic external fork-tool CLI contract (`help`, `fork --stamp`, `ls --json`, `rm`, and `preflight`) without importing `cobox`.
Client wait interruption contracts send real signals to CLI subprocesses polling
a local HTTP stub and check exit status, guidance and absence of cancellation requests.
The HTTP route inventory preserves the eval clients' route and field contracts, including
fixture build scheduling, listing, receipts, request validation, and fixture ids
that fit a DNS label for any recipe name. Fixture build
jobs stay queued behind a disabled ingestion slot; their inputs are the fake app committed into a temporary Git repository.
Recipe inputs contracts require ensure dry runs to return HTTP `409` with an
`inputs_changed` blocker on mismatch, fixture JSON to carry `inputs` and
`inputs_summary`, and drift summaries to state the inputs comparison. Matching
inputs allow selection without jobs or leases. The CLI preserves exit `3` and
the build command for blocked inputs. Explicit build requests share pending work
only when both ingestion identity and recipe inputs match.
Fixture construction and verification belong to unit tests and isolated runbooks.

Responses are checked against [openapi.json](../openapi.json). Its generic object
schemas do not describe response fields, so the suite also asserts fields consumed
by eval clients. A replacement implementation keeps the tests and provides its own
`cobox` executable on `PATH` and a launcher at `runbooks/isolated-serve.py`. The
suite checks deploy dry-run candidate skip evidence through the events API,
including pin protection for automatic and named requests.
Named retarget contracts cover the bounded planning wait, application reasons on
allowed and refused answers, and refusal commands that respect caller ownership
and corpus protection. Real supplied-checkout deploys report `caller_checkout`
before a live lease, leave the revision unchanged on refusal, and allow the same
name and checkout at a new revision after explicit destroy.
Lease verification refusals expose the verification reason through
`deployment.qdrant_promote_refused`, including deployments without Qdrant.
When promotion was requested, they preserve the promotion failure event for existing consumers.

Ownership contracts cover the daemon id in version and status, explicit adoption
through CLI and HTTP, destroy's adopt remedy for unstamped stacks, and fixture
borrows preventing owner removal until release. Service mark contracts cover
installed owners, absent units, resource binding and GC preserving marked
databases. Tests inspect only public
interfaces, fake resources and persisted ledger evidence.
Daemon lease contracts cover identity refusals, process evidence validation,
upserts, protection snapshots, startup renewal through shared admission, restart
continuity, takeover refusal and expiry without shutdown release.
Attempt contracts cover ids on success, refusal and validation errors, durable
final records after a daemon restart, job failure codes, and receipts in CLI
text, CLI JSON and HTTP responses. Reads create no attempts.
Destroy contracts require failed app cleanup to report a reason and a destroy
retry, retain its checkout, incarnation and lease, and complete when retried
after recovery. The retry preserves `--keep-data`.

Start contracts require daemon failure verdicts, preserved deployment state on unknown
readiness, recorded owned-job stops and released slots. Optional `waiting` claims
appear in deployment JSON, status and failures. See the
[start readiness rules](reference.md#start-readiness).
Clock-failed recovery contracts require the CLI to wait for the new start and
record a successful attempt when it reaches ready, with the cleanup hold cleared.
Recovery listener contracts require the app to identify surviving listeners on
the incarnation's verified reservation. Foreign listeners, unknown or malformed
safety answers and a reservation held by another deployment refuse recovery.
Supervisor loss and an accepted recovery keep the reservation without release intent.

Attempt detail contracts cover timed step fields, linked bounded logs, opaque
failure capture, optional-command absence, capture continuity across restart and
external-stop classification, CLI failure and cancellation exits, and background
children releasing their job slot. Unit tests inject broken and contended recording,
noisy and timed-out adapters, and retention across request groups and retained
builds.

Concurrent readers and appenders exercise sparse trimming; signal tests keep
crash failures separate from external stops.

Shared claim conformance verifies the positive support declaration, repeatable creation, cancellation before creation, changed-intent refusals, and overlapping create/cancel through HTTP.

Port reservation conformance covers the positive declaration, atomic complete-set
races, changed-operation refusal, monotonic extension, restart persistence,
cancellation tombstones and refusal guidance naming the holder. A stored unknown
reservation error cannot block daemon startup or another request's reconciliation.

Zero-tax progressive entry conformance ([test_zero_tax_entry.py](../tests/conformance/test_zero_tax_entry.py))
verifies zero-app daemon startup, job admission (`cobox run`), `cobox status`, `cobox gc`,
and `cobox install` with `kubernetes = false` (forbidding `kubectl` and `KUBECONFIG`),
hardware-relative ceiling defaults and explicit `[ceilings]` overrides, fail-fast `next:`
refusals on app-requiring commands, and `cobox init` and `cobox doctor` CLI contracts.

Store-agnostic app contract conformance ([test_store_agnostic.py](../tests/conformance/test_store_agnostic.py))
covers `cobox app add` and `cobox app verify` (including `--json` and failure exits),
deploying, sharing leases on, and destroying a zero-database host-runtime app declaring
only core lifecycle hooks (`capabilities: []`, `databases: {}`) without Kubernetes,
Docker or PostgreSQL tools, fail-fast refusals for undeclared optional capabilities
(`pause`, `fixtures`), and direct `postgres_url` `psql` probes passing credentials via
`PGPASSWORD` with redaction across CLI and HTTP outputs.

Container runtime conformance ([test_container_runtime.py](../tests/conformance/test_container_runtime.py))
verifies `runtime: container` end-to-end against a fake `docker` shim on `PATH`
without importing `cobox`: `cobox app add`/`verify` (including `docker` prerequisite
and `[stores.<name>].network`), stamped per-stack bridge anchor creation, `start`
environment forwarding (`COBOX_CONTAINER_NETWORK`, `COBOX_DAEMON_ID`,
`COBOX_DEPLOYMENT_UID`, `COBOX_STORE_NETWORKS`), post-start container policy
enforcement (`restart=no`, `127.0.0.1` binds, labels, no anonymous volumes), graceful
`docker stop`/`start` pause and resume, and ordered container-then-network destroy.

CoW volume fixture conformance ([test_volume_fixtures.py](../tests/conformance/test_volume_fixtures.py))
covers `cobox init --cow-image` offline bootstrap output, `cobox doctor` storage checks,
deploying and destroying a zero-database host app declaring `describe.volumes` with
`COBOX_VOLUME_<NAME>` injection and stamped sidecar directories, cold volume fixture build
and clean-exit verification (refusing capture on exit `137` / `SIGKILL`), cloning immutable
volume fixtures into new deployments with non-CoW `copy` drift warnings, preserving copy-cap
refusal details on unstarted deploy rollback, GC reporting unstamped and foreign volume
directories without touching them, and `cobox fixture rm`.

Declarative runtime shorthand conformance ([test_declarative_shorthand.py](../tests/conformance/test_declarative_shorthand.py))
verifies zero-adapter declarative `schema: 1` `cobox.yaml` apps end-to-end without importing
`cobox`: `cobox app add` and `cobox app verify` (default capabilities without `fixtures`),
deploying a declarative `runtime: host` app (`processes:`, `volumes:`, HTTP probe, fixed
`COBOX_*` environment variables, warm share, clean `SIGTERM` stop on `destroy`), and deploying
a declarative `runtime: container` app against a fake `docker` shim (`services:`, `build:`,
topological `depends_on` ordering, `--init`, `--restart=no`, `127.0.0.1` loopback port binds,
`HostConfig.Tmpfs` covering image `VOLUME` declarations, `exec` probes, warm share, graceful
`pause`/`resume`, and ordered container-then-network `destroy`).

CLI surface conformance ([test_cobox_surface.py](../tests/conformance/test_cobox_surface.py))
verifies `cobox` CLI invocation, `cobox.yaml` discovery, `COBOX_*` environment variables,
`cobox` unit and state defaults, and `cobox-owner.json` ownership stamps.
