"""Command-line arguments for the local fixture commands.

Kept apart from the commands themselves so building cobox's CLI parser does not
import the app contract, pydantic or YAML.
"""

from __future__ import annotations

import argparse
from pathlib import Path


def identity_parser(*, add_help: bool = True) -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(add_help=add_help)
    result.add_argument("revision")
    result.add_argument("--repo", type=Path, default=Path())
    return result


def drift_parser(
    *, add_help: bool = True, description: str | None = None
) -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=description, add_help=add_help)
    result.add_argument("--repo", type=Path, required=True)
    result.add_argument("--revision", required=True)
    result.add_argument("--deployment")
    return result
