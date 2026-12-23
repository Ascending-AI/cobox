"""Old module path, kept for processes and commands from before the fixtures package split."""

from __future__ import annotations

from collections.abc import Sequence

from cobox.fixtures import manager as _module


def main(argv: Sequence[str] | None = None) -> int:
    from cobox.fixtures.__main__ import main as _main

    return _main(argv)


def __getattr__(name: str):
    return getattr(_module, name)


if __name__ == "__main__":
    raise SystemExit(main())
