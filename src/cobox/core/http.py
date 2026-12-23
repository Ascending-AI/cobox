"""Bounded retries while cobox's listener or daemon is unavailable."""

from __future__ import annotations

import time
from typing import Any

import httpx

RETRY_SECONDS = 60.0
RETRY_BACKOFF_SECONDS = 0.2


def request(client: httpx.Client, method: str, path: str, **kwargs: Any) -> httpx.Response:
    deadline = time.monotonic() + RETRY_SECONDS
    read_only = method.upper() in {"GET", "HEAD", "OPTIONS"}
    timeout = httpx.Timeout(kwargs.pop("timeout", client.timeout))
    while True:
        remaining = max(0.001, deadline - time.monotonic())
        # Keep explicit operation timeouts for slow write handlers. Only their
        # connection failures and pre-handler rejections are retryable.
        bounded = httpx.Timeout(
            **{
                key: (min(value, remaining) if value is not None else remaining)
                if read_only or key in {"connect", "pool"}
                else value
                for key, value in timeout.as_dict().items()
            }
        )
        try:
            response = client.request(method, path, timeout=bounded, **kwargs)
        except httpx.TransportError as error:
            # Connect failures occur before HTTP bytes are sent. A lost response
            # to a write is ambiguous: never resubmit a job or lease in that case.
            if not read_only and not isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout)):
                raise
            if time.monotonic() >= deadline:
                raise
        else:
            if (
                response.status_code != 503
                or (not read_only and response.headers.get("Cobox-Retry-Safe") != "1")
                or time.monotonic() >= deadline
            ):
                return response
            response.close()
        time.sleep(min(RETRY_BACKOFF_SECONDS, max(0, deadline - time.monotonic())))
