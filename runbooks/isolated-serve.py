"""Serve cobox with a validation-owned config, state directory and daemon lock."""

from __future__ import annotations

import argparse
import os
import socket
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from cobox.core.config import load_config
from cobox.daemon import serve

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", metavar="ROOT", type=Path)
    parser.add_argument(
        "--shared-cobox-url",
        default=os.environ.get("COBOX_SHARED_URL", "http://127.0.0.1:8770"),
    )
    parser.add_argument("--no-shared-admission", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve(strict=True)
    raw_config = os.environ["COBOX_CONFIG"]
    config_path = Path(raw_config).resolve(strict=True)
    config = load_config()
    if not (
        config_path.is_relative_to(root)
        and config.state_dir.resolve().is_relative_to(root)
        and config.bind_host_port[0] == "127.0.0.1"
        and not config.pressure_relief
    ):
        raise SystemExit(
            "isolated-serve: config and state must live under the sandbox root, bind "
            "127.0.0.1 and disable pressure relief"
        )
    shared_url = None if args.no_shared_admission else args.shared_cobox_url.rstrip("/")
    if shared_url is not None:
        try:
            parsed = urlsplit(shared_url)
            if parsed.scheme not in {"http", "https"} or not parsed.hostname:
                raise ValueError("expected an http or https URL")
            shared_port = parsed.port or (443 if parsed.scheme == "https" else 80)
            addresses = {
                item[4][0]
                for item in socket.getaddrinfo(
                    parsed.hostname, shared_port, type=socket.SOCK_STREAM
                )
            }
            host, port = config.bind_host_port
            if shared_port == port and host in addresses:
                parser.error(
                    f"shared cobox at {shared_url} resolves to the isolated daemon's own bind"
                )
            with httpx.Client(timeout=3, trust_env=False) as client:
                client.get(f"{shared_url}/api/version").raise_for_status()
        except (httpx.HTTPError, OSError, ValueError) as error:
            parser.error(
                f"shared cobox at {shared_url} is unreachable: {error}; start it, or use "
                "--no-shared-admission where no shared daemon exists"
            )
    # Serve without a fixed config so the daemon rereads COBOX_CONFIG on each admission
    # tick, as the shared daemon does; runbooks change ceilings while it runs.
    serve(test_lock_path=root / "daemon.lock", shared_cobox_url=shared_url)
