from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path

from cobox.core import shell
from cobox.core.config import configured_state_dir
from cobox.fixtures.arguments import identity_parser
from cobox.hangar.app import AdapterUnknown, AppContractError, read_manifest_at
from cobox.hangar.app.runtime import at_revision

IdentityError = AppContractError
UNKNOWN_MIGRATIONS_TREE = "UNKNOWN:identity unavailable"
FIXTURE_SUFFIX_LENGTH = 22


def fixture_label(text):
    """Lowercase [a-z0-9-] text with a letter or digit at both ends, or an empty string."""
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def unavailable_summary(identity):
    if identity == "legacy":
        return "legacy ingestion identity, not comparable"
    if identity and identity.startswith("unknown:"):
        return "ingestion identity unavailable: " + identity.removeprefix("unknown:")
    return None


def comparable(identity):
    return bool(identity and ":" in identity and not identity.startswith("unknown:"))


@dataclass(frozen=True, slots=True)
class IngestionIdentity:
    rev: str
    identity: str
    migrations_tree: str
    paths: tuple[str, ...] = ()

    @property
    def build_revision(self):
        return None if comparable(self.identity) else self.rev

    @property
    def fixture_suffix(self):
        """A short, readable identity label for fixture ids; it does not make them unique."""
        label = self.identity
        if not comparable(label):
            label = label.split(":", 1)[0] + "-" + self.rev[:16]
        return fixture_label(label)[:FIXTURE_SUFFIX_LENGTH].strip("-")

    def as_dict(self):
        return asdict(self)


class IdentityResolver:
    def __init__(self, state_dir: Path | None = None):
        self.state_dir = state_dir if state_dir is not None else configured_state_dir()

    def resolve(self, revision: str, checkout: Path | str):
        repository = Path(checkout).expanduser().resolve()
        resolved = shell.run(
            [
                "git",
                "-C",
                str(repository),
                "rev-parse",
                "--verify",
                "--end-of-options",
                f"{revision}^{{commit}}",
            ],
            timeout=30,
        )
        if resolved.returncode:
            raise IdentityError(f"could not resolve revision {revision!r}")
        revision = resolved.stdout.strip()
        read_manifest_at(repository, revision)
        cache = self.state_dir / "ingestion-identities" / f"{revision}.json"
        try:
            raw = json.loads(cache.read_text())
            if (
                isinstance(raw["identity"], str)
                and raw["identity"]
                and not raw["identity"].startswith("unknown:")
            ):
                return IngestionIdentity(
                    revision, raw["identity"], raw["migrations_tree"], tuple(raw["paths"])
                )
        except (OSError, ValueError, KeyError, TypeError):
            pass
        try:
            with at_revision(repository, revision, self.state_dir) as adapter:
                answer = adapter.identity()
            identity = IngestionIdentity(
                revision,
                answer.identity,
                UNKNOWN_MIGRATIONS_TREE
                if answer.identity.startswith("unknown:")
                else answer.migrations_tree,
                tuple(answer.paths),
            )
        except AdapterUnknown:
            return IngestionIdentity(revision, "unknown:adapter failed", UNKNOWN_MIGRATIONS_TREE)
        if not identity.identity.startswith("unknown:"):
            cache.parent.mkdir(parents=True, exist_ok=True)
            cache.write_text(json.dumps(identity.as_dict()) + "\n")
        return identity


def parser(*, add_help=True):
    return identity_parser(add_help=add_help)


def main(args):
    import sys

    from cobox.core.version import cli_prog
    from cobox.hangar.app.manifest import refusal

    try:
        print(json.dumps(IdentityResolver().resolve(args.revision, args.repo).as_dict()))
        return 0
    except AppContractError as error:
        print(json.dumps(refusal(error)))
        print(f"{cli_prog()}: {error}", file=sys.stderr)
        return 3
