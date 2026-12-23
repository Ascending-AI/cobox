"""Generate the checked-in HTTP schema without daemon state or startup."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from types import SimpleNamespace

from cobox.daemon import create_app


def generate() -> str:
    # Schema generation only inspects routes and models. Inject inert services
    # so app construction cannot load local configuration or open a ledger.
    app = create_app(
        config=SimpleNamespace(),
        ledger=SimpleNamespace(),
        discovery=SimpleNamespace(),
        jobs=SimpleNamespace(),
        provisioner=SimpleNamespace(),
        fixture_manager=SimpleNamespace(),
        start_reconciler=False,
    )
    return json.dumps(app.openapi(), sort_keys=True, indent=2) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail if the file differs")
    parser.add_argument("--path", type=Path, default=Path("openapi.json"), help="schema file")
    args = parser.parse_args(argv)
    path = args.path
    schema = generate()
    if args.check:
        if not path.is_file() or path.read_bytes() != schema.encode("utf-8"):
            print(
                f"{path} is missing or stale; run `just openapi` and commit it.",
                file=sys.stderr,
            )
            return 1
    else:
        path.write_text(schema, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
