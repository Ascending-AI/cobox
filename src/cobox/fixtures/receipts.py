from __future__ import annotations

import json
from dataclasses import asdict, dataclass, fields
from typing import Any

from cobox.core.db import Database
from cobox.core.models import timestamp


@dataclass(frozen=True, slots=True)
class FixtureReceipt:
    fixture_id: str
    target_migrations_tree: str
    target_identity: str
    verified_at: str
    result: str
    details: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


RECEIPT_FIELDS = frozenset(field.name for field in fields(FixtureReceipt))


def _receipt(row: Any) -> FixtureReceipt:
    values = {key: value for key, value in dict(row).items() if key in RECEIPT_FIELDS}
    values["details"] = json.loads(values["details"])
    return FixtureReceipt(**values)


class ReceiptStore:
    def __init__(self, database: Database):
        self.database = database

    def get(
        self,
        fixture_id: str,
        target_migrations_tree: str,
        target_identity: str,
    ) -> FixtureReceipt | None:
        with self.database.transaction() as connection:
            row = connection.execute(
                """
                SELECT * FROM fixture_receipt
                WHERE fixture_id=? AND target_migrations_tree=? AND target_identity=?
                """,
                (fixture_id, target_migrations_tree, target_identity),
            ).fetchone()
        return _receipt(row) if row else None

    def put(
        self,
        fixture_id: str,
        target_migrations_tree: str,
        target_identity: str,
        result: str,
        details: dict[str, Any],
    ) -> FixtureReceipt:
        if result not in {"ok", "failed"}:
            raise ValueError("receipt result must be ok or failed")
        verified_at = timestamp()
        with self.database.transaction() as connection:
            connection.execute(
                """
                INSERT INTO fixture_receipt(
                    fixture_id, target_migrations_tree, target_identity,
                    verified_at, result, details
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(fixture_id, target_migrations_tree, target_identity) DO UPDATE SET
                    verified_at=excluded.verified_at,
                    result=excluded.result,
                    details=excluded.details
                """,
                (
                    fixture_id,
                    target_migrations_tree,
                    target_identity,
                    verified_at,
                    result,
                    json.dumps(details, sort_keys=True),
                ),
            )
        receipt = self.get(fixture_id, target_migrations_tree, target_identity)
        assert receipt is not None
        return receipt

    def list(self, fixture_id: str) -> list[FixtureReceipt]:
        with self.database.transaction() as connection:
            rows = connection.execute(
                "SELECT * FROM fixture_receipt WHERE fixture_id=? ORDER BY verified_at DESC",
                (fixture_id,),
            ).fetchall()
        return [_receipt(row) for row in rows]
