"""Crash-test pause points, enabled only by an explicit environment setting."""

from __future__ import annotations

import os
import time
from pathlib import Path


def pause_point(name: str) -> None:
    directory = os.environ.get("COBOX_RESTART_TEST_PAUSE_DIR")
    if not directory:
        return
    marker = Path(directory) / name
    if not marker.exists():
        return
    marker.write_text(str(os.getpid()))
    while marker.exists():
        time.sleep(0.05)
