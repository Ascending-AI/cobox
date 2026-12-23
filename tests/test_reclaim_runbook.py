"""Cleanup gates must stop validation while a resource still exists."""

import subprocess
from pathlib import Path

import pytest


@pytest.mark.parametrize("command", ["systemctl", "rg"])
@pytest.mark.parametrize("exists", [False, True])
def test_reclaim_cleanup_gate_stops_the_block(command, exists):
    runbook = Path("runbooks/reclaim/runbook.md").read_text()
    gate = next(
        line.strip() for line in runbook.splitlines() if line.strip().startswith(f"! {command} ")
    )
    # Execute the documented shell gate, then another step as the runbook does.
    # Command fakes model both an absent resource and a surviving resource.
    code = (
        f"{command}() {{ return {0 if exists else 1}; }}\n"
        "jq() { echo database; }\n"
        f"{gate}\necho continued\n"
    )
    answer = subprocess.run(["bash", "-ec", code], text=True, capture_output=True)
    assert answer.returncode == (1 if exists else 0)
    assert ("continued" in answer.stdout) != exists
