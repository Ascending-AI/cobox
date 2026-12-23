from __future__ import annotations

import json
import time

from cobox.hangar.app import AppContractError
from cobox.hangar.app.runtime import in_checkout

RETRY_DELAYS = (30, 60, 120)


class ProviderCheckError(RuntimeError):
    pass


def check_provider_routes(deployment, ledger):
    if deployment.legacy:
        result, payload = (
            "unavailable",
            {"result": "unavailable", "routes": [], "reason": "legacy deployment"},
        )
        ledger.append_event("provider.check.unavailable", deployment.instance, json.dumps(payload))
        return result, payload
    if not deployment.namespace or deployment.state == "starting":
        raise ProviderCheckError(
            f"deployment {deployment.instance!r} is {deployment.state}, not ready"
        )
    record = ledger.append_event
    try:
        adapter = in_checkout(deployment.checkout_path, ledger.config, deployment.revision)
        if not adapter.manifest.supports("provider-check"):
            result, payload = (
                "unavailable",
                {
                    "result": "unavailable",
                    "routes": [],
                    "reason": (
                        f"app {adapter.manifest.app!r} does not declare the "
                        "'provider-check' capability"
                    ),
                },
            )
            ledger.append_event(
                "provider.check.unavailable",
                deployment.instance,
                json.dumps(payload, sort_keys=True),
            )
            return result, payload
        answer = adapter.provider_check(deployment.instance)
        result, payload = answer.result, answer.raw
        ledger.clear_event_dedup(
            deployment.instance, kinds=("provider.check.transient", "provider.check.error")
        )
    except AppContractError as error:
        record = ledger.append_event_if_changed
        result, payload = "transient", {"result": "transient", "routes": [], "reason": str(error)}
    record(f"provider.check.{result}", deployment.instance, json.dumps(payload, sort_keys=True))
    return result, payload


def failure_reason(result, payload):
    reason = payload.get("reason") or payload.get("message") or "no reason provided"
    return f"provider check {result}: {reason}"


def check_before_prepare(deployment, ledger):
    for delay in (0, *RETRY_DELAYS):
        if delay:
            time.sleep(delay)
        result, payload = check_provider_routes(deployment, ledger)
        if result in {"ok", "unavailable"}:
            return
        if result == "permanent":
            break
    raise ProviderCheckError(failure_reason(result, payload))
