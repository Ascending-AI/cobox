"""Run installed cobox code with scenario-owned config, ledger and service names."""

from __future__ import annotations

import functools
import json
import os
import re
import secrets
import signal
import sqlite3
import string
import sys
import time
from contextlib import closing
from pathlib import Path

import httpx

from cobox import daemon
from cobox.core import install
from cobox.core.config import load_config
from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.core.version import code_version


def write_configs(root: Path) -> None:
    """Write the seed, reader and candidate configs for one isolated daemon id.

    The candidate ledger is a copy of the seed's, and a ledger is locked to one
    daemon id, so all three roles share the id.
    """
    daemon_id = "m" + "".join(
        secrets.choice(string.ascii_lowercase + string.digits) for _ in range(3)
    )
    for role in ("seed", "reader", "candidate"):
        state = root / ("seed-state" if role == "seed" else "candidate-state")
        (root / f"{role}.toml").write_text(
            f"repository = {json.dumps(os.environ['REPOSITORY'])}\n"
            f'bind = "127.0.0.1:{int(os.environ["PORT"])}"\n'
            f"state_dir = {json.dumps(str(state))}\n"
            f'daemon_id = "{daemon_id}"\n'
            "protected = []\npressure_relief = false\nauto_update = false\n"
        )
    print(f"daemon_id={daemon_id}")


def main() -> None:
    root = Path(os.environ["COBOX_MIGRATION_ROOT"]).resolve()
    if sys.argv[1] == "configs":
        write_configs(root)
        return
    config_path = Path(os.environ["COBOX_CONFIG"]).resolve()
    config = load_config()
    assert config_path.is_relative_to(root)
    assert config.state_dir.resolve().is_relative_to(root)
    unit = os.environ["COBOX_MIGRATION_UNIT"]
    assert re.fullmatch(r"cobox-migration-[a-z0-9-]+\.service", unit), unit
    action = sys.argv[1]

    if action == "wait":
        deadline = time.monotonic() + 30
        with httpx.Client(base_url=f"http://{config.bind}", timeout=1) as client:
            while time.monotonic() < deadline:
                try:
                    response = client.get("/api/version")
                    response.raise_for_status()
                    identity = response.json()
                    assert identity["code_version"] == code_version(), identity
                    print(json.dumps(identity))
                    return
                except httpx.TransportError:
                    time.sleep(0.1)
        raise TimeoutError("isolated cobox did not become ready")

    if trace_path := os.environ.get("COBOX_MIGRATION_TRACE"):
        trace = Path(trace_path).resolve()
        assert trace.is_relative_to(root)
        pause_path = os.environ.get("COBOX_MIGRATION_PAUSE")
        marker = Path(pause_path).resolve() if pause_path else None
        assert marker is None or marker.is_relative_to(root)
        connect = sqlite3.connect

        class PausingConnection(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                result = super().execute(sql, parameters)
                if marker and sql.lstrip().startswith(
                    "CREATE TABLE IF NOT EXISTS schema_compatibility"
                ):
                    try:
                        with marker.open("x") as output:
                            output.write(json.dumps({"in_transaction": self.in_transaction}))
                    except FileExistsError:
                        return result
                    while True:
                        signal.pause()
                return result

        def traced_connect(*args, **kwargs):
            connection = connect(*args, factory=PausingConnection, **kwargs)

            def record(sql):
                if sql.startswith(("BEGIN", "COMMIT", "ROLLBACK", "PRAGMA user_version")):
                    with trace.open("a") as output:
                        output.write(json.dumps({"pid": os.getpid(), "sql": sql}) + "\n")

            connection.set_trace_callback(record)
            return connection

        sqlite3.connect = traced_connect

    if action in {"install", "unit"}:
        if not hasattr(install, "installed_unit_name"):
            # Older installers write the literal shared unit names.
            raise SystemExit("this cobox revision's installer cannot name scenario units")
        # Give the scenario its own socket and service. install() and unit_text()
        # name every unit through installed_unit_name, so redirecting it keeps the
        # shared cobox.socket and cobox.service out of the scenario.
        names = {"cobox.socket": unit.removesuffix(".service") + ".socket", "cobox.service": unit}
        install.UNITS = tuple(names)
        install.ENABLED_UNITS = tuple(names)
        install.installed_unit_name = lambda _config, name: names[name]
        unit_text = install.unit_text
        environment = {"COBOX_MIGRATION_ROOT": str(root), "COBOX_MIGRATION_UNIT": unit}
        for key in ("COBOX_MIGRATION_PAUSE", "COBOX_MIGRATION_TRACE"):
            if value := os.environ.get(key):
                assert Path(value).resolve().is_relative_to(root)
                environment[key] = value

        def scenario_unit_text(python=None, name="cobox.service", *, config=None, path=None):
            text = unit_text(python, name, config=config, path=path)
            if name != "cobox.service":
                return text
            serve = f"ExecStart={sys.executable} -P -m cobox serve"
            assert serve in text, text
            text = text.replace(
                serve, f"ExecStart={sys.executable} -P {Path(__file__).resolve()} serve"
            )
            if "COBOX_MIGRATION_PAUSE" in environment:
                # The paused daemon never reports ready; systemd must not kill it mid-check.
                text, count = re.subn(r"(?m)^TimeoutStartSec=.*$", "TimeoutStartSec=infinity", text)
                assert count == 1, text
            return text.replace(
                "[Service]",
                "[Service]\n" + "\n".join(f'Environment="{k}={v}"' for k, v in environment.items()),
            )

        install.unit_text = scenario_unit_text
        systemctl = install._systemctl

        def scenario_systemctl(*args: str) -> None:
            if args != ("daemon-reload",) and args[-1] not in names.values():
                raise RuntimeError(f"refusing systemctl {' '.join(args)} outside the scenario")
            return systemctl(*args)

        install._systemctl = scenario_systemctl
        if action == "install":
            install.install()
        else:
            directory = install.unit_dir()
            directory.mkdir(parents=True, exist_ok=True)
            for original, name in names.items():
                (directory / name).write_text(scenario_unit_text(name=original, config=config))
        return

    if action == "serve":
        # An isolated ledger must not discover shared deployments or admit jobs.
        daemon.create_app = functools.partial(
            daemon.create_app, start_reconciler=False, start_admission=False
        )
        daemon.serve(config, test_lock_path=config.state_dir / "daemon.lock")
        return

    ledger = Ledger(Database(config.database_path), config=config)
    if action == "seed":
        ledger.register_deployment("mig-probe", str(root), "migration-runbook")
        ledger.create_lease("mig-probe", "migration-runbook", "1h")
    elif action == "probe":
        ledger.register_deployment("mig-second", str(root), "migration-runbook")
        lease = ledger.create_lease("mig-probe", "migration-runbook", "1h")
        ledger.heartbeat_lease(lease.id)
        ledger.release_lease(lease.id)
    elif action != "inspect":
        raise ValueError(action)
    with closing(sqlite3.connect(config.database_path)) as connection:
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        metadata = connection.execute(
            "SELECT name FROM sqlite_master WHERE name='schema_compatibility'"
        ).fetchone()
        minimum = (
            connection.execute(
                "SELECT minimum_reader_version FROM schema_compatibility"
            ).fetchone()[0]
            if metadata
            else None
        )
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    print(
        json.dumps(
            {
                "schema": version,
                "minimum_reader": minimum,
                "deployments": ledger.list_deployments(),
                "leases": ledger.list_leases(),
                "events": [item.as_dict() for item in ledger.list_events()],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
