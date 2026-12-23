"""Keep the PostgreSQL stand-in's ownership guards effective on emitted SQL."""

import json
import os
import subprocess
import sys

import pytest
from conformance.shims import KUBECTL

from cobox.fixtures import manager as fixtures


@pytest.mark.parametrize(
    "exists,comment,previous,error",
    [
        (False, None, None, "assert name in databases"),
        (True, None, None, None),
        (True, "human note", None, "refused overwriting a database comment"),
        (True, '{"cobox":{"daemon":"old","extra":true}}', {"daemon": "old"}, None),
        (True, '{"cobox":{"daemon":"new"}}', {"daemon": "old"}, None),
        (
            True,
            '{"cobox":{"daemon":"other"}}',
            {"daemon": "old"},
            "database ownership changed",
        ),
        (True, None, {"daemon": "old"}, "database ownership changed"),
        (True, "human note", {"daemon": "old"}, "database ownership changed"),
        (True, '{"service":null}', None, "database carries a service mark"),
        (
            True,
            '{"cobox":{"daemon":"old"},"service":{}}',
            {"daemon": "old"},
            "database carries a service mark",
        ),
    ],
)
def test_database_stamp_shim_guards(tmp_path, monkeypatch, exists, comment, previous, error):
    databases = tmp_path / "databases.json"
    before = {"store": comment} if exists else {}
    databases.write_text(json.dumps(before))
    shim = tmp_path / "kubectl.py"
    shim.write_text(KUBECTL)
    results = []

    def sql(query, **kwargs):
        result = subprocess.run(
            [sys.executable, str(shim), "--kubeconfig=shim-test", "-n", "test-infra", "exec", "-i"],
            input=query,
            text=True,
            capture_output=True,
            env={
                **os.environ,
                "CONFORMANCE_UNITS": str(tmp_path / "units"),
                "CONFORMANCE_KUBECONFIG": "shim-test",
                "KUBECONFIG": "shim-test",
            },
            timeout=10,
        )
        results.append(result)
        return result.stdout

    monkeypatch.setattr(fixtures, "postgres_sql", sql)
    fixtures.stamp_database("store", {"daemon": "new"}, previous=previous)
    [result] = results
    if error:
        assert result.returncode != 0 and error in result.stderr
        assert json.loads(databases.read_text()) == before
    else:
        assert result.returncode == 0, result.stderr
        assert json.loads(json.loads(databases.read_text())["store"]) == {
            "cobox": {"daemon": "new"}
        }
