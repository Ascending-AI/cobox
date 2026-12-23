"""Every doc and runbook is listed in its index, so agents can find it."""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("directory", ["docs", "runbooks"])
def test_index_lists_every_entry(directory):
    base = ROOT / directory
    links = set(re.findall(r"\]\(([^)#]+)", (base / "README.md").read_text()))
    broken = sorted(link for link in links if "://" not in link and not (base / link).exists())
    assert not broken, f"{directory}/README.md links to missing paths: {broken}"
    # A link to a directory ("adr/") covers it as a group.
    groups = {link for link in links if link.endswith("/")}
    entries = {
        path.relative_to(base).as_posix()
        for path in base.rglob("*")
        if path.is_file() and path.name != "README.md" and "__pycache__" not in path.parts
    }
    missing = [
        entry
        for entry in sorted(entries)
        if entry not in links
        and not any(entry.startswith(group) for group in groups)
        # A runbook directory is covered by a link to its runbook.md.
        and not (directory == "runbooks" and f"{entry.split('/')[0]}/runbook.md" in links)
    ]
    assert not missing, f"add these to {directory}/README.md: {missing}"
