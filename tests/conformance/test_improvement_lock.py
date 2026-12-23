"""An improvement read waits through brief ledger contention."""

import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor


def test_improvement_read_waits_for_ledger_lock(cobox):
    # Exclusive WAL recovery/checkpoint access can briefly block even a read-only
    # connection. Exercise the real route and retain the daemon's exception.
    connection = sqlite3.connect(cobox.state / "cobox.db", timeout=5)
    try:
        connection.execute("PRAGMA locking_mode=EXCLUSIVE")
        connection.execute("BEGIN EXCLUSIVE")
        connection.execute("UPDATE attempt_recording_epoch SET installed_at=installed_at")
        connection.commit()
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(
                cobox.client.get,
                "/api/improvement-targets",
                params=dict(start="2026-10-01T00:00:00Z", end="2026-10-08T00:00:00Z"),
            )
            time.sleep(0.4)
            connection.close()
            response = result.result()
        assert response.status_code == 200, response.text + "\n" + cobox.log_path.read_text()
    finally:
        connection.close()
