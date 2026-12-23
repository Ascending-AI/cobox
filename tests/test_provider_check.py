from types import SimpleNamespace

import pytest

from cobox.hangar import provider_check


@pytest.mark.parametrize("result", ["ok", "unavailable", "permanent", "transient"])
def test_provider_answer_keeps_gate_semantics(
    managed, ledger, adapter_overrides, monkeypatch, result
):
    current = managed()
    adapter_overrides(
        **{
            "provider-check": {
                "json": {
                    "schema": 1,
                    "result": result,
                    "reason": "route reason",
                    "routes": {"opaque": True},
                }
            }
        }
    )
    monkeypatch.setattr(provider_check, "time", SimpleNamespace(sleep=lambda delay: None))
    if result in {"ok", "unavailable"}:
        provider_check.check_before_prepare(current, ledger)
    else:
        with pytest.raises(provider_check.ProviderCheckError, match=f"provider check {result}"):
            provider_check.check_before_prepare(current, ledger)
    assert ledger.list_events()[0].kind == f"provider.check.{result}"


def test_unknown_provider_is_transient_and_retried(managed, ledger, adapter_overrides, monkeypatch):
    current = managed()
    adapter_overrides(**{"provider-check": {"exit_code": 7}})
    waits = []
    monkeypatch.setattr(provider_check, "time", SimpleNamespace(sleep=waits.append))
    with pytest.raises(provider_check.ProviderCheckError, match="transient"):
        provider_check.check_before_prepare(current, ledger)
    assert waits == list(provider_check.RETRY_DELAYS)
    assert sum(event.kind == "provider.check.transient" for event in ledger.list_events()) == 1
