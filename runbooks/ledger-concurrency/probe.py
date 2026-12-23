"""Isolated systemd/SQLite exercise; external deployment observations are synthetic."""

from __future__ import annotations

import json
import logging
import os
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from pathlib import Path

import httpx
import uvicorn

from cobox.core.config import load_config
from cobox.core.db import Database, migrate
from cobox.core.ledger import Ledger
from cobox.daemon import create_app, daemon_lock
from cobox.hangar import qdrant_memory
from cobox.hangar.app.results import Ready
from cobox.hangar.app.runtime import in_checkout
from cobox.hangar.discovery import Discovery
from cobox.hangar.retarget import _direct_retarget_lock

INSTANCE = "ledger-probe"
SCRIPT = Path(__file__).resolve()
APP_CHECKOUT = Path(os.environ["COBOX_APP_CHECKOUT"]).resolve()
REVISION = subprocess.check_output(
    ["git", "-C", str(APP_CHECKOUT), "rev-parse", "HEAD"], text=True
).strip()
COLLECTION = f"probe_{INSTANCE}_records__probe"


def poll(read, accept=lambda value: value):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        value = read()
        if accept(value):
            return value
        time.sleep(0.02)
    raise AssertionError("probe deadline exceeded")


def observe():
    return {
        "instance": INSTANCE,
        "namespace": f"probe-{INSTANCE}",
        "release": f"probe-{INSTANCE}",
        "checkout_path": str(APP_CHECKOUT),
        "app_host": f"{INSTANCE}.example.invalid",
        "base_url": f"http://{INSTANCE}.example.invalid",
        "state": "ready",
        "revision": REVISION,
        "tilt_port": 12345,
    }


def ledger_at(root):
    config = load_config(root / "config.toml", create=False)
    return Ledger(Database(config.database_path), config=config)


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2))
    temporary.replace(path)


class ProbeDiscovery(Discovery):
    def discover_deployments(self):
        return [dict(instance=INSTANCE, checkout=str(APP_CHECKOUT), pid=os.getpid(), ui_port=12345)]

    def ready(self, deployment):
        return Ready(raw={}, state="ready", revision=REVISION, configuration_default=True)

    def orphaned_tilt_proxies(self):
        return []


def serve(root):
    deciding = threading.local()

    class Connection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            cursor = super().execute(sql, parameters)
            # Discovery's guarded state write reads the row inside BEGIN IMMEDIATE and
            # decides from it. Holding after that read keeps the decision on the
            # writer lock while a competing pause queues behind it.
            if (
                getattr(deciding, "active", False)
                and self.in_transaction
                and sql.strip() == "SELECT * FROM deployment WHERE instance=?"
                and (root / "arm").exists()
            ):
                (root / "arm").unlink()
                (root / "read-held").write_text(str(os.getpid()))
                poll(lambda: (root / "release-read").exists())
            return cursor

    with daemon_lock(test_lock_path=root / "daemon.lock"):
        ledger = ledger_at(root)
        discovery = ProbeDiscovery(ledger.config)

        def connect():
            connection = sqlite3.connect(ledger.database.path, timeout=10, factory=Connection)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys=ON")
            return connection

        ledger.database.connect = connect
        set_state = ledger.set_deployment_state

        def set_deployment_state(*args, **kwargs):
            deciding.active = True
            try:
                return set_state(*args, **kwargs)
            finally:
                deciding.active = False

        ledger.set_deployment_state = set_deployment_state

        def reconcile():
            passes = 0
            try:
                while True:
                    result = discovery.reconcile(ledger)
                    assert result["gone"] == result["expired_leases"] == []
                    passes += 1
                    write_json(root / "passes", {"pid": os.getpid(), "passes": passes})
                    time.sleep(0.005)
            except Exception:
                logging.getLogger(__name__).exception("isolated reconciliation failed")
                (root / "reconcile-error").write_text(traceback.format_exc())
                os._exit(1)

        threading.Thread(target=reconcile, daemon=True).start()
        app = create_app(
            ledger.config,
            ledger=ledger,
            discovery=discovery,
            start_reconciler=False,
            start_admission=False,
        )
        host, port = ledger.config.bind_host_port
        uvicorn.run(app, host=host, port=port)


def pause_once(root):
    ledger = ledger_at(root)
    (root / "pause-started").touch()
    ledger.begin_pause(INSTANCE)
    (root / "pause-done").touch()


def stable(root, ledger, state, notes=None, unit=None):
    # The API can answer before the first reconcile pass has been recorded.
    poll(lambda: (root / "passes").exists())
    before = json.loads((root / "passes").read_text())
    poll(
        lambda: json.loads((root / "passes").read_text()),
        lambda item: item["pid"] == before["pid"] and item["passes"] >= before["passes"] + 10,
    )
    deployment = ledger.get_deployment(INSTANCE)
    assert deployment.state == state, deployment
    if notes:
        assert deployment.notes == notes, deployment
    if unit:
        assert deployment.deploy_unit_name == unit, deployment
    assert not (root / "reconcile-error").exists()


def lifecycle(root):
    ledger = ledger_at(root)
    rows = []
    for cycle in range(20):
        ledger.begin_pause(INSTANCE)
        stable(root, ledger, "stopping", "pause requested")
        ledger.record_pause_resources(INSTANCE, [], [])
        ledger.complete_pause(INSTANCE)
        stable(root, ledger, "paused", "paused; data kept")
        ledger.begin_resume(INSTANCE)
        stable(root, ledger, "stopping", "resume requested")
        ledger.complete_resume(INSTANCE)
        stable(root, ledger, "ready")
        # Reattach the ledger-only supervisor so the real retarget guard is exercised.
        # Reconcile refreshes only the stack process of a known deployment.
        ledger.set_tilt_attachment(INSTANCE, True)
        unit = f"probe-retarget-{cycle}"
        expected = ledger.get_deployment(INSTANCE)
        with _direct_retarget_lock(ledger.config, INSTANCE):
            lease = ledger.begin_retarget(expected, unit, "probe-owner", "1h")
            stable(root, ledger, "stopping", "retarget requested", unit)
            rows.append(ledger.get_deployment(INSTANCE).as_dict())
            # This is a claim-only dry path: no build, checkout or workload mutation.
            ledger.finish_retarget(
                INSTANCE,
                unit,
                state="ready",
                values={"notes": None, "deploy_unit_name": None},
            )
            ledger.release_lease(lease.id)
    write_json(root / "claims.json", rows)


def promote(root):
    ledger = ledger_at(root)
    original = ledger.set_deployment_state

    def held_transition(instance, state, **kwargs):
        assert state == "ready" and kwargs["expected"].state == "stopping"
        write_json(root / "promotion-read.json", kwargs["expected"].as_dict())
        poll(lambda: (root / "release-promotion").exists())
        return original(instance, state, **kwargs)

    @contextmanager
    def client(instance, **kwargs):
        assert instance == INSTANCE
        with httpx.Client(base_url=(root / "qdrant-url").read_text()) as connection:
            yield connection

    ledger.set_deployment_state = held_transition
    qdrant_memory.qdrant.client_for_instance = client
    qdrant_memory.promote_deployment(ledger.config, ledger, INSTANCE)
    (root / "promotion-done").touch()


def promotion_pause(root, ledger, unit, ready, children):
    container = f"{root.name}-qdrant"
    subprocess.check_output(
        [
            "docker",
            "run",
            "--detach",
            "--name",
            container,
            "--publish",
            "127.0.0.1::6333",
            "qdrant/qdrant:v1.19.1",
        ],
        text=True,
    )
    try:
        address = subprocess.check_output(
            ["docker", "port", container, "6333/tcp"], text=True
        ).strip()
        url = f"http://{address}"
        (root / "qdrant-url").write_text(url)
        with httpx.Client(base_url=url, timeout=5) as client:

            def qdrant_ready():
                try:
                    return client.get("/readyz").is_success
                except httpx.TransportError:
                    return False

            poll(qdrant_ready)
            response = client.put(
                f"/collections/{COLLECTION}",
                json={
                    "vectors": {"dense": {"size": 4, "distance": "Cosine"}},
                    "hnsw_config": {"memory": "cold"},
                    "quantization_config": {"scalar": {"type": "int8", "memory": "cold"}},
                },
            )
            response.raise_for_status()
            client.post(
                "/collections/aliases",
                json={
                    "actions": [
                        {
                            "create_alias": {
                                "collection_name": COLLECTION,
                                "alias_name": f"probe_{INSTANCE}_records__tenant",
                            }
                        }
                    ]
                },
            ).raise_for_status()
            before_collection = client.get(f"/collections/{COLLECTION}").json()["result"]
            ledger.set_deployment_state(INSTANCE, "stopping", notes="Qdrant demotion requested")
            worker = subprocess.Popen([sys.executable, str(SCRIPT), "promote", str(root)])
            children.append(worker)
            poll(lambda: (root / "promotion-read.json").exists())
            # A demotion completion restores ready, letting a pause claim and complete.
            ledger.set_deployment_state(INSTANCE, "ready")
            ledger.begin_pause(INSTANCE)
            ledger.record_pause_resources(INSTANCE, [], [])
            paused = ledger.complete_pause(INSTANCE)
            before = systemctl("show", unit, "--property=InvocationID", "--value")
            systemctl("restart", unit)
            poll(ready)
            after = systemctl("show", unit, "--property=InvocationID", "--value")
            assert before != after
            stable(root, ledger, "paused", "paused; data kept")
            (root / "release-promotion").touch()
            worker.wait(timeout=20)
            assert worker.returncode == 0 and (root / "promotion-done").exists()
            stable(root, ledger, "paused", "paused; data kept")
            current = ledger.get_deployment(INSTANCE)
            assert current.ready_at == paused.ready_at
            # Discovery's guarded ready transitions also skip while claims are held.
            [skipped] = [
                e.as_dict()
                for e in ledger.list_events(1000)
                if e.kind == "deployment.state_change_skipped"
                and json.loads(e.message)["reason"] == "Qdrant promotion recovery"
            ]
            decision = json.loads(skipped["message"])
            assert decision == {
                "expected_state": "stopping",
                "expected_notes": "Qdrant demotion requested",
                "current_state": "paused",
                "current_notes": "paused; data kept",
                "reason": "Qdrant promotion recovery",
                "target_state": "ready",
                "outcome": "skipped",
            }
            after_collection = client.get(f"/collections/{COLLECTION}").json()["result"]
            spec = current.qdrant["collections"][0]["spec"]
            assert qdrant_memory.placement_patch(after_collection["config"], spec) == {}
            assert after_collection["status"] == "green"
            assert before_collection["config"] != after_collection["config"]
            evidence = {
                "outcome": "pass",
                "before_invocation": before,
                "after_invocation": after,
                "observed": json.loads((root / "promotion-read.json").read_text()),
                "deployment": current.as_dict(),
                "event": skipped,
                "before_collection": before_collection,
                "after_collection": after_collection,
            }
            write_json(root / "promotion-pause.json", evidence)
            return evidence
    finally:
        subprocess.run(["docker", "rm", "--force", "--volumes", container], check=True)


def systemctl(*args):
    return subprocess.check_output(["systemctl", "--user", *args], text=True).strip()


def exercise(root):
    runtime = os.environ.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    os.environ.setdefault("DBUS_SESSION_BUS_ADDRESS", f"unix:path={runtime}/bus")
    root.mkdir(parents=True, exist_ok=True)
    assert not any(root.iterdir()), "use an empty disposable directory"
    unit = f"{root.name}.service"
    assert unit.startswith("cobox-ledger-races.")
    unit_file = Path.home() / ".config/systemd/user" / unit
    assert not unit_file.exists()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    (root / "config.toml").write_text(
        f'bind = "127.0.0.1:{port}"\nstate_dir = "{root / "state"}"\n'
        f'repository = "{APP_CHECKOUT}"\npressure_relief = false\n'
    )
    # Database() opens only a migrated ledger; create it as `cobox serve` would.
    migrate(load_config(root / "config.toml", create=False).database_path)
    ledger = ledger_at(root)
    ledger.create_cobox_deployment(
        INSTANCE,
        str(APP_CHECKOUT),
        "probe-owner",
        revision=REVISION,
        unit_name="probe-supervisor",
        description=in_checkout(APP_CHECKOUT).describe(INSTANCE),
        app=in_checkout(APP_CHECKOUT).manifest.app,
        fork_created=True,
    )
    ledger.adopt_deployment(observe())
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET qdrant=? WHERE instance=?",
            (
                json.dumps(
                    {
                        "alias_prefix": f"probe_{INSTANCE}_",
                        "collections": [
                            {
                                "family": "records",
                                "spec": {
                                    "hnsw_config": {"memory": "cached"},
                                    "quantization_config": {
                                        "scalar": {"type": "int8", "memory": "pinned"}
                                    },
                                },
                            }
                        ],
                    }
                ),
                INSTANCE,
            ),
        )
    unit_file.parent.mkdir(parents=True, exist_ok=True)
    unit_file.write_text(
        "[Unit]\nDescription=Isolated cobox ledger validation\n[Service]\nType=simple\n"
        f"ExecStart={sys.executable} {SCRIPT} serve {root}\n"
        f"Environment=PATH={os.environ['PATH']}\n"
        f'Environment="COBOX_APP_CHECKOUT={APP_CHECKOUT}"\n'
        "KillMode=mixed\nTimeoutStopSec=5\n"
    )
    children = []
    shared_invocation = systemctl("show", "cobox.service", "--property=InvocationID", "--value")
    client = httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=1)
    try:
        systemctl("daemon-reload")
        systemctl("start", unit)

        def ready():
            try:
                return client.get("/api/version").is_success
            except httpx.TransportError:
                return False

        poll(ready)
        stable(root, ledger, "ready")
        before = systemctl("show", unit, "--property=InvocationID", "--value")
        (root / "arm").touch()
        poll(lambda: (root / "read-held").exists())
        held_pid = int((root / "read-held").read_text())
        worker = subprocess.Popen([sys.executable, str(SCRIPT), "pause", str(root)])
        children.append(worker)
        poll(lambda: (root / "pause-started").exists())
        # SQLite itself proves discovery owns the writer lock, without a scheduling guess.
        with sqlite3.connect(ledger.database.path, timeout=0) as competitor:
            try:
                competitor.execute("UPDATE deployment SET notes='must not commit'")
            except sqlite3.OperationalError as error:
                assert "locked" in str(error)
            else:
                raise AssertionError("discovery failed to exclude a competing writer")
        assert not (root / "pause-done").exists()
        systemctl("restart", unit)
        worker.wait(timeout=20)
        assert worker.returncode == 0
        poll(ready)
        poll(lambda: json.loads((root / "passes").read_text())["pid"] != held_pid)
        stable(root, ledger, "stopping", "pause requested")
        after = systemctl("show", unit, "--property=InvocationID", "--value")
        assert before != after
        ledger.record_pause_resources(INSTANCE, [], [])
        ledger.complete_pause(INSTANCE)
        stable(root, ledger, "paused")
        ledger.begin_resume(INSTANCE)
        ledger.complete_resume(INSTANCE)
        worker = subprocess.Popen([sys.executable, str(SCRIPT), "lifecycle", str(root)])
        children.append(worker)
        worker.wait(timeout=120)
        assert worker.returncode == 0
        stable(root, ledger, "ready")
        events = [event.as_dict() for event in ledger.list_events(1000)]
        write_json(root / "events.json", events)
        counts = {
            kind: sum(event["kind"] == kind for event in events)
            for kind in (
                "deployment.pause_decision",
                "deployment.paused",
                "deployment.resume_decision",
                "deployment.resumed",
                "deployment.retarget_claim",
                "lease.created",
                "lease.released",
            )
        }
        assert counts["deployment.paused"] == counts["deployment.resumed"] == 21, counts
        assert counts["deployment.pause_decision"] == counts["deployment.resume_decision"] == 21
        assert counts["deployment.retarget_claim"] == counts["lease.created"] == 20
        assert counts["lease.released"] == 20
        assert all(
            json.loads(event["message"])["outcome"] == "accepted"
            for event in events
            if event["kind"].endswith(("_decision", "_claim"))
        )
        assert len([event for event in events if event["kind"] == "deployment.state"]) == 1
        with ledger.database.transaction() as connection:
            assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        report = {
            "isolation": "pass",
            "locked_read": "pass",
            "restart_with_waiting_pause": "pass",
            "pause_resume_retarget_loop": "pass",
            "events_and_integrity": "pass",
            "before_invocation": before,
            "after_invocation": after,
            "counts": counts,
            "passes": json.loads((root / "passes").read_text()),
            "fixture_drift_summary": None,
        }
        promotion = promotion_pause(root, ledger, unit, ready, children)
        report["qdrant_promotion_pause_restart"] = promotion["outcome"]
        report["promotion_before_invocation"] = promotion["before_invocation"]
        report["promotion_after_invocation"] = promotion["after_invocation"]
        assert shared_invocation == systemctl(
            "show", "cobox.service", "--property=InvocationID", "--value"
        )
        report["shared_invocation"] = shared_invocation
        write_json(root / "events.json", [e.as_dict() for e in ledger.list_events(1000)])
        with ledger.database.transaction() as connection:
            assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        write_json(root / "result.json", report)
        print(json.dumps(report, indent=2))
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=10)
        systemctl("stop", unit)
        ledger.set_deployment_state(INSTANCE, "gone", notes="ledger-only probe removed")
        (root / "daemon.log").write_text(
            subprocess.check_output(["journalctl", "--user", "-u", unit, "--no-pager"], text=True)
        )
        unit_file.unlink()
        systemctl("daemon-reload")
        client.close()
        print(f"Removed private unit {unit}; evidence retained at {root}")


if __name__ == "__main__":
    mode, directory = sys.argv[1:]
    {
        "run": exercise,
        "serve": serve,
        "pause": pause_once,
        "lifecycle": lifecycle,
        "promote": promote,
    }[mode](Path(directory).resolve())
