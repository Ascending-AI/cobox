"""Preserve app-provided addresses in responses, including older daemons."""

from typing import Any


def with_ingress_urls(value: Any) -> Any:
    if isinstance(value, list):
        return [with_ingress_urls(item) for item in value]
    if isinstance(value, dict):
        value = {key: with_ingress_urls(item) for key, item in value.items()}
        if "ingress_url" not in value and {"instance", "base_url"} <= value.keys():
            value["ingress_url"] = value["base_url"]
    return value
