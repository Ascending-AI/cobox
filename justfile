set positional-arguments

check:
    uv lock --check
    uv run --locked lint-imports
    uv run --locked python -m cobox.openapi --check --path {{justfile_directory()}}/openapi.json
    uv run --locked pytest -n 4 --dist=worksteal -m "not serial"
    uv run --locked pytest -m serial
    just conformance
    uv run --locked ruff check
    uv run --locked ruff format --check
    uv run --locked python scripts/check_conformance_shards.py 2
    uv run --locked python scripts/check_unit_shards.py 2

openapi:
    uv run --locked python -m cobox.openapi --path {{justfile_directory()}}/openapi.json

conformance:
    uv run --locked pytest -n 4 --dist=worksteal --confcutdir=tests/conformance --override-ini addopts= --durations=15 tests/conformance

# Reviewer and orchestrator only; ledger payloads stay on the box.
replay *args:
    uv run --locked python scripts/replay.py "$@"
