"""One GitHub refresh per GC run, with durable observations for offline runs."""

from __future__ import annotations

import json
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

from cobox.core import shell
from cobox.core.config import Config
from cobox.core.models import Deployment, parse_timestamp, timestamp


def _fetch_time(value: str) -> None:
    if not isinstance(value, str) or parse_timestamp(value).tzinfo is None:
        raise ValueError("invalid PR fetch time")


def _validate_pull(pull: dict) -> None:
    if (
        not isinstance(pull["number"], int)
        or isinstance(pull["number"], bool)
        or pull["number"] <= 0
        or pull["state"] not in {"OPEN", "CLOSED", "MERGED"}
        or not isinstance(pull["headRefName"], str)
        or not isinstance(pull["headRefOid"], str)
    ):
        raise ValueError("invalid PR observation")
    if pull["mergedAt"] is not None:
        _fetch_time(pull["mergedAt"])


@dataclass
class PRSnapshot:
    pulls: list[dict]
    source: str
    fetched_at: str | None
    warning: str | None = None

    def observation(self, deployment: Deployment) -> dict:
        matches = [pull for pull in self.pulls if pull["number"] == deployment.pr_number]
        if not matches and deployment.branch and deployment.head_commit:
            matches = [
                pull
                for pull in self.pulls
                if pull["headRefName"] == deployment.branch
                and pull["headRefOid"] == deployment.head_commit
            ]
        # Ambiguous branch/head matches never authorize deletion.
        if len(matches) != 1:
            return {"pr_number": deployment.pr_number, "pr_state": None, "pr_fetched_at": None}
        pull = matches[0]
        return {
            "pr_number": pull["number"],
            "pr_state": "merged" if pull["mergedAt"] else pull["state"].lower(),
            "pr_fetched_at": pull["fetched_at"],
        }

    def status(self) -> dict:
        return {"source": self.source, "fetched_at": self.fetched_at, "warning": self.warning}


@dataclass
class AppPRSnapshots:
    """Each app's PR state from its own repository; a deployment reads its app's (ADR 0023)."""

    apps: dict[str, PRSnapshot]

    @property
    def source(self) -> str:
        sources = {snapshot.source for snapshot in self.apps.values()}
        return sources.pop() if len(sources) == 1 else "mixed"

    def observation(self, deployment: Deployment) -> dict:
        snapshot = self.apps.get(deployment.app or "")
        if snapshot is None:
            return {"pr_number": deployment.pr_number, "pr_state": None, "pr_fetched_at": None}
        return snapshot.observation(deployment)

    def status(self) -> dict:
        warnings = [
            f"{name}: {snapshot.warning}"
            for name, snapshot in sorted(self.apps.items())
            if snapshot.warning
        ]
        fetched = [snapshot.fetched_at for snapshot in self.apps.values() if snapshot.fetched_at]
        return {
            "source": self.source,
            "fetched_at": min(fetched) if fetched else None,
            "warning": "; ".join(warnings) or None,
            "apps": {name: snapshot.status() for name, snapshot in sorted(self.apps.items())},
        }


def refresh_pr_state(config: Config) -> PRSnapshot | AppPRSnapshots:
    if not config.has_apps:
        return PRSnapshot([], "unavailable", None)
    if not config.apps:
        return _refresh(config.repository, config.state_dir / "pr-state.json")
    return AppPRSnapshots(
        {
            name: _refresh(app.repository, config.state_dir / f"pr-state-{name}.json")
            for name, app in config.apps.items()
        }
    )


def _refresh(repository: Path | None, path: Path) -> PRSnapshot:
    cached = PRSnapshot([], "unavailable", None)
    try:
        data = json.loads(path.read_text())
        _fetch_time(data["fetched_at"])
        for pull in data["pulls"]:
            _validate_pull(pull)
            _fetch_time(pull["fetched_at"])
        cached = PRSnapshot(data["pulls"], "cache", data["fetched_at"])
    except (OSError, ValueError, KeyError, TypeError):
        pass
    try:
        result = shell.run(
            [
                "gh",
                "pr",
                "list",
                "--state",
                "all",
                "--limit",
                "10000",
                "--json",
                "number,state,mergedAt,headRefName,headRefOid",
            ],
            cwd=repository,
            timeout=60,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or "gh pr list failed")
        pulls = json.loads(result.stdout)
        if not isinstance(pulls, list):
            raise ValueError("expected a PR list")
        fetched_at = timestamp()
        observations = {pull["number"]: pull for pull in cached.pulls}
        seen = set()
        for pull in pulls:
            _validate_pull(pull)
            if pull["number"] in seen:
                raise ValueError("duplicate PR observation")
            seen.add(pull["number"])
            observations[pull["number"]] = {**pull, "fetched_at": fetched_at}
        snapshot = PRSnapshot(list(observations.values()), "github", fetched_at)
    except (
        OSError,
        RuntimeError,
        subprocess.TimeoutExpired,
        ValueError,
        KeyError,
        TypeError,
    ) as error:
        fallback = "using cache" if cached.source == "cache" else "no cached PR state"
        cached.warning = f"GitHub PR refresh failed; {fallback}: {error}"
        return cached

    temporary: Path | None = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            json.dump({"fetched_at": fetched_at, "pulls": snapshot.pulls}, stream)
        temporary.replace(path)
    except OSError as error:
        snapshot.warning = f"PR cache write failed: {error}"
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return snapshot
