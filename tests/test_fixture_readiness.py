import pytest
from app_support import seed_fixture

from cobox.fixtures.qdrant import QdrantFixtureError
from cobox.fixtures.readiness import verify_qdrant


@pytest.mark.parametrize("verification", ["failed", "pending", "ok", None])
def test_readiness_requires_verified_attachment(
    config, ledger, managed, app_revision, verification
):
    fixture = seed_fixture(config, ledger, app_revision)
    current = managed(fixture_id=fixture.id)
    if verification:
        ledger.record_fixture_verification(current.instance, verification, "test reason")
    else:
        with ledger.database.transaction() as connection:
            connection.execute(
                "UPDATE deployment SET fixture_verification=NULL WHERE instance=?",
                (current.instance,),
            )
    current = ledger.get_deployment(current.instance)
    if verification in {"failed", "pending", None}:
        with pytest.raises(QdrantFixtureError):
            verify_qdrant(ledger, current)
    else:
        verify_qdrant(ledger, current)
        assert ledger.get_deployment(current.instance).fixture_verification == "ok"


def test_missing_attachment_evidence_never_writes_success(
    config, ledger, managed, app_revision, adapter_overrides
):

    fixture = seed_fixture(config, ledger, app_revision)
    current = managed(fixture_id=fixture.id)
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET fixture_verification=NULL WHERE instance=?", (current.instance,)
        )
    adapter_overrides(**{"fixture check-attached": {"exit_code": 7}})
    with pytest.raises(QdrantFixtureError):
        verify_qdrant(ledger, ledger.get_deployment(current.instance))
    assert ledger.get_deployment(current.instance).fixture_verification is None
