import json
import os
import subprocess
from pathlib import Path

import pytest
from app_support import create_managed_deployment

from cobox.core import ownership, shell
from cobox.hangar.adopt import adopt
from cobox.hangar.app import AppContractError


@pytest.mark.parametrize("conflict", [False, True])
def test_adopt_confirms_legacy_description_at_the_act(
    config, ledger, app_repo, monkeypatch, conflict
):
    row = create_managed_deployment(
        ledger, "sample", str(app_repo), "owner", revision="HEAD", unit_name=None
    )
    marker = ownership.marker_path(app_repo)
    marker.unlink()
    namespace = Path(os.environ["TEST_NAMESPACES"]) / row.namespace
    namespace.write_text(json.dumps({"metadata": {"labels": {}}}))
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET app_contract=NULL, uid=NULL, kind='adopted', namespace=? "
            "WHERE instance='sample'",
            ("conflicting" if conflict else row.namespace,),
        )
    run = shell.run

    def label(argv, **kwargs):
        if argv[:3] == ["kubectl", "label", "namespace"]:
            namespace.write_text(
                json.dumps({"metadata": {"labels": dict(arg.split("=", 1) for arg in argv[4:])}})
            )
            return subprocess.CompletedProcess(argv, 0, "", "")
        return run(argv, **kwargs)

    monkeypatch.setattr(shell, "run", label)
    if conflict:
        with pytest.raises(AppContractError, match="describe conflicts.*namespace.*conflicting"):
            adopt(config, ledger, "sample")
        assert ledger.get_deployment("sample").legacy
        assert not marker.exists()
    else:
        result = adopt(config, ledger, "sample")
        assert result["kind"] == "cobox"
        assert not result["legacy"]
        assert result["uid"]
        assert json.loads(marker.read_text())["deployment"] == result["uid"]


def test_adopt_refuses_an_absent_namespace_before_stamping(config, ledger, app_repo):
    row = create_managed_deployment(
        ledger, "sample", str(app_repo), "owner", revision="HEAD", unit_name=None
    )
    marker = ownership.marker_path(app_repo)
    marker.unlink()
    (Path(os.environ["TEST_NAMESPACES"]) / row.namespace).unlink(missing_ok=True)
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE deployment SET uid=NULL, kind='adopted' WHERE instance='sample'")
    with pytest.raises(ValueError, match=f"namespace {row.namespace} is absent; cannot adopt"):
        adopt(config, ledger, "sample")
    assert ledger.get_deployment("sample").uid is None
    assert not marker.exists()
