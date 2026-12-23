"""Create an isolated daemon config and shell helpers from the box config.

Usage: uv run --locked python runbooks/sandbox.py DIR

Writes DIR/config.toml, DIR/bin/cobox, DIR/env.sh and DIR/infra.sh. The
sandbox has a fresh daemon id, realm-qualified resource names, its own ledger
and a free loopback port. It borrows explicitly named fixtures through the
shared daemon's API, reading owner artifacts in place. It copies the apps and
stores (or the single app's repository, secrets and infrastructure), Kubernetes
settings and admission settings, disables pressure
relief and auto-update, and never copies protection or fixture records.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shlex
import socket
import string
import sys
import tomllib
from dataclasses import asdict
from pathlib import Path

from cobox.core.config import config_path, load_config

# Fields of a bound Infra that name its stores rather than reach them.
BINDING_FIELDS = {"postgres_store", "qdrant_store", "table"}


def _table(name: str, values: dict) -> list[str]:
    """TOML for one table and its subtables, from a parsed box config."""
    lines = [f"[{name}]"]
    lines += [
        f"{key} = {json.dumps(value)}"
        for key, value in values.items()
        if not isinstance(value, dict)
    ]
    for key, value in values.items():
        if isinstance(value, dict):
            lines += _table(f"{name}.{key}", value)
    return lines


def _infra(values) -> dict:
    return {key: value for key, value in asdict(values).items() if key not in BINDING_FIELDS}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("dir", type=Path)
    args = parser.parse_args()
    if os.environ.get("COBOX_CONFIG") or os.environ.get("COBOX_URL"):
        raise SystemExit("unset COBOX_CONFIG and COBOX_URL so the sandbox copies the shared config")
    root = args.dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    if (root / "config.toml").exists():
        raise SystemExit(f"{root} already holds a sandbox")
    box = load_config(create=False)
    daemon_id = "s" + "".join(
        secrets.choice(string.ascii_lowercase + string.digits) for _ in range(3)
    )
    host, box_port = box.bind_host_port
    if host in {"0.0.0.0", "::"}:
        host = "127.0.0.1"
    owner_url = f"http://{'[' + host + ']' if ':' in host else host}:{box_port}"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    state = root / "state"
    lines = [
        f"kubernetes = {json.dumps(box.kubernetes)}",
        f"fork_tool = {json.dumps(box.fork_tool)}",
        *(
            [f"legacy_fork_stamp_names = {json.dumps(list(box.legacy_fork_stamp_names))}"]
            if box.legacy_fork_stamp_names
            else []
        ),
        f"state_dir = {json.dumps(str(state))}",
        f'bind = "127.0.0.1:{port}"',
        f"kubeconfig = {json.dumps(str(box.kubeconfig))}",
        f"kube_context = {json.dumps(box.kube_context)}",
        f"daemon_id = {json.dumps(daemon_id)}",
        f"fixture_owner_url = {json.dumps(owner_url)}",
        "pressure_relief = false",
        "auto_update = false",
    ]
    cfg = config_path()
    raw = tomllib.loads(cfg.read_text()) if cfg.exists() else {}
    class_sections = {f"classes.{name}": values for name, values in box.classes.as_dict().items()}
    if box.apps:
        # Apps and stores copy as written: the sandbox reaches the same stores and repositories.
        sections = class_sections | {"ceilings": asdict(box.ceilings)}
        sections |= {f"stores.{name}": values for name, values in raw.get("stores", {}).items()}
        # Fixture sources stay with the box, as in the single-app form.
        sections |= {
            f"apps.{name}": {
                key: value for key, value in values.items() if key != "fixture_sources"
            }
            for name, values in raw.get("apps", {}).items()
        }
        # infra.sh describes each kind's default store, for runbooks that reach one directly.
        infra_values = _infra(type(box.infra)())
        for store in box.stores.values():
            if store.default:
                infra_values |= {k: v for k, v in _infra(store.settings).items() if v is not None}
    else:
        if box.repository is not None:
            lines.insert(0, f"repository = {json.dumps(str(box.repository))}")
        if box.secrets_source:
            lines.append(f"secrets_source = {json.dumps(str(box.secrets_source))}")
        infra_values = _infra(box.infra)
        sections = class_sections | {"ceilings": asdict(box.ceilings)}
        if any(value is not None for value in infra_values.values()):
            sections["infra"] = infra_values
    for section, values in sections.items():
        lines += _table(section, {k: v for k, v in values.items() if v is not None})
    config = root / "config.toml"
    config.write_text("\n".join(lines) + "\n")
    url = f"http://127.0.0.1:{port}"
    # Jobs and app callbacks run `cobox` from PATH; this one addresses the sandbox.
    bin_dir = root / "bin"
    bin_dir.mkdir()
    wrapper = bin_dir / "cobox"
    wrapper.write_text(
        f"#!/bin/sh\nexec env COBOX_CONFIG={shlex.quote(str(config))} "
        f'COBOX_URL={url} {shlex.quote(sys.executable)} -m cobox "$@"\n'
    )
    wrapper.chmod(0o700)
    (root / "env.sh").write_text(
        f"export COBOX_SANDBOX={shlex.quote(str(root))}\n"
        f"export COBOX_CONFIG={shlex.quote(str(config))}\n"
        f"export COBOX_URL={url}\n"
        f'export PATH={shlex.quote(str(bin_dir))}:"$PATH"\n'
    )
    (root / "infra.sh").write_text(
        "".join(
            f"{name.upper()}={shlex.quote(str(value or ''))}\n"
            for name, value in infra_values.items()
        )
        + f"KUBECONFIG={shlex.quote(str(box.kubeconfig))}\n"
        + f"KUBE_CONTEXT={shlex.quote(box.kube_context)}\n"
    )
    print(f"daemon_id={daemon_id}")
    print(root / "env.sh")


if __name__ == "__main__":
    main()
