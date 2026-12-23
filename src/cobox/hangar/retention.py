"""Read-only LRU listing for future pressure relief."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from cobox.core.config import Config
from cobox.core.ledger import Ledger
from cobox.core.models import deployment_ingress_url, parse_timestamp, timestamp, utc_now


class RetentionPlanner:
    def __init__(self, config: Config, ledger: Ledger):
        self.config = config
        self.ledger = ledger

    def plan(self, *, now: datetime | None = None) -> dict[str, Any]:
        now = now or utc_now()
        candidates = []
        for row in self.ledger.idle_deployments(now=now, protected=self.config.protected):
            last_used_at = row["idle_since"]
            candidates.append(
                {
                    **{
                        key: row[key]
                        for key in (
                            "instance",
                            "state",
                            "owner",
                            "branch",
                            "head_commit",
                            "pr_number",
                        )
                    },
                    "ingress_url": deployment_ingress_url(
                        row["app_host"], row["recorded_ingress_url"], row["base_url"]
                    ),
                    "pushed": None if row["pushed"] is None else bool(row["pushed"]),
                    "last_used_at": last_used_at,
                    "idle_seconds": max(0, (now - parse_timestamp(last_used_at)).total_seconds()),
                }
            )
        return {"read_only": True, "candidates": candidates, "as_of": timestamp(now)}
