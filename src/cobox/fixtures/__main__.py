"""Executable worker entrypoint for `python -m cobox.fixtures`."""

from __future__ import annotations

from collections.abc import Sequence

from cobox.fixtures.manager import main as _manager_main


def main(argv: Sequence[str] | None = None) -> int:
    from cobox.hangar.hooks import HangarFixtureHooks

    return _manager_main(argv, hooks=HangarFixtureHooks())


if __name__ == "__main__":
    raise SystemExit(main())
