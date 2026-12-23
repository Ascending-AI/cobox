"""Persist adapter failures before callers turn unknown answers into safe fallbacks."""

import json
import logging
import sqlite3
from pathlib import Path

from cobox.core.config import database_path_for
from cobox.core.db import Database
from cobox.core.ledger import Ledger

LOGGER = logging.getLogger(__name__)


def unknown_observer(state_dir):
    def record(error, subject):
        evidence = json.dumps(
            dict(
                reason=error.reason,
                exit_code=error.exit_code,
                subcommand=error.subcommand,
                checkout=str(error.checkout),
                sha=error.sha,
                repro=error.repro,
                stderr_tail=error.stderr_tail,
            ),
            sort_keys=True,
        )
        # Local identity/drift commands also work before a daemon has created a ledger.
        path = database_path_for(Path(state_dir))
        try:
            if path.is_file():
                Ledger(Database(path)).append_event_if_changed(
                    "adapter.unknown",
                    subject,
                    evidence,
                    scope=" ".join(error.subcommand),
                    comparison_key=json.dumps(
                        [
                            error.reason,
                            error.exit_code,
                            error.stderr_tail.replace(str(error.checkout), "<checkout>"),
                            error.subcommand,
                        ],
                        sort_keys=True,
                    ),
                )
                return
        except (OSError, RuntimeError, sqlite3.Error) as failure:
            LOGGER.warning("adapter event could not be persisted: %s", failure)
        LOGGER.warning("adapter.unknown %s %s", subject, evidence)

    def clear(subject, scope):
        path = database_path_for(Path(state_dir))
        try:
            if path.is_file():
                with Database(path).transaction() as connection:
                    connection.execute(
                        "DELETE FROM event_dedup WHERE subject=? "
                        "AND kind='adapter.unknown' AND scope=?",
                        (subject, scope),
                    )
        except (OSError, RuntimeError, sqlite3.Error) as failure:
            LOGGER.warning("adapter event reset could not be persisted: %s", failure)

    record.clear = clear
    return record
