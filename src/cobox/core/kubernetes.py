"""Pin cobox's subprocesses to one local Kubernetes context at process startup."""

from __future__ import annotations

import ipaddress
import json
import os
import socket
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

from cobox.core import shell
from cobox.core.config import Config

KUBECTL_BIN = Path(__file__).with_name("kubectl-bin")


def kubectl_environment(environment: dict[str, str]) -> dict[str, str]:
    """Prepend the kubectl pin wrapper without changing the caller's environment."""
    environment = dict(environment)
    if environment.get("KUBECONFIG"):
        paths = environment.get("PATH", os.defpath).split(os.pathsep)
        environment["PATH"] = os.pathsep.join(
            [str(KUBECTL_BIN), *(path for path in paths if path != str(KUBECTL_BIN))]
        )
    return environment


def pin_kubeconfig(config: Config) -> None:
    if not config.kubernetes:
        # A box without Kubernetes runs host-runtime apps only; nothing calls kubectl.
        return
    server = "<missing>"

    def refuse() -> None:
        raise SystemExit(
            f"cobox refuses Kubernetes context {config.kube_context!r}, server {server!r}: "
            "context and cluster must exist and server must be local; fix kubeconfig and "
            "kube_context in cobox settings"
        )

    result = shell.run(
        [
            "kubectl",
            "config",
            "view",
            "--raw",
            "--flatten",
            "--minify",
            "-o",
            "json",
            f"--kubeconfig={config.kubeconfig}",
            f"--context={config.kube_context}",
        ],
        timeout=20,
    )
    if result.returncode:
        refuse()
    try:
        pinned = json.loads(result.stdout)
        server = pinned["clusters"][0]["cluster"]["server"]
        host = urlsplit(server).hostname
        if not host:
            refuse()
        addresses = {ipaddress.ip_address(info[4][0]) for info in socket.getaddrinfo(host, None)}
        local = {
            ipaddress.ip_address(address["local"])
            for interface in json.loads(shell.run(["ip", "-j", "address"]).stdout)
            for address in interface.get("addr_info", [])
        }
        if any(not address.is_loopback and address not in local for address in addresses):
            refuse()
    except (KeyError, IndexError, ValueError, socket.gaierror):
        refuse()
    path = config.state_dir / "kubeconfig"
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as temporary:
        try:
            json.dump(pinned, temporary)
            temporary.close()
            os.replace(temporary.name, path)
        finally:
            Path(temporary.name).unlink(missing_ok=True)
    os.environ["KUBECONFIG"] = str(path)
