"""Run ADR 0018 against an isolated daemon and real, scenario-owned systemd units."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import tomllib
from pathlib import Path

import httpx

from cobox.core.ports import require_available
from cobox.core.version import code_version

REPO = Path(__file__).resolve().parents[2]
APP = "fakeapp"
# A loss's record, which a heal leaves alone (ADR 0018's amendment).
LOSS_FIELDS = ("supervisor_lost_at", "unit_name", "supervisor_state")


def _toml(values: dict, table: str | None = None) -> list[str]:
    """TOML for a parsed config: a table's scalars, then its subtables."""
    lines = [f"[{table}]"] if table else []
    lines += [
        f"{key} = {json.dumps(value)}"
        for key, value in values.items()
        if not isinstance(value, dict)
    ]
    for key, value in values.items():
        if isinstance(value, dict):
            lines += _toml(value, f"{table}.{key}" if table else key)
    return lines


def stand_in_config(text: str, app: Path, *, classes: dict | None = None) -> str:
    """A sandbox config that serves only the scenario app, in the form the box config uses.

    An apps-form config (ADR 0023) gets one `[apps.fakeapp]` entry and no stores, which no
    scenario app binds; the single-app form gets its top-level repository and secrets.
    """
    values = tomllib.loads(text)
    app_values = {"repository": str(app), "secrets_source": str(app / "secrets.env")}
    if "apps" in values:
        values.pop("stores", None)
        values["apps"] = {APP: app_values}
    else:
        values |= app_values
    values["fork_tool"] = "forktool"
    if classes:
        merged_classes = dict(values.get("classes", {}))
        for name, settings in classes.items():
            merged_classes[name] = dict(merged_classes.get(name, {})) | dict(settings)
        values["classes"] = merged_classes
    return "\n".join(_toml(values)) + "\n"


def run(argv, **kwargs):
    return subprocess.run(argv, check=True, capture_output=True, text=True, **kwargs).stdout.strip()


def until(probe, seconds=600, gate="scenario gate"):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = probe()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError(f"{gate} did not complete within {seconds}s")


def main():
    root = Path(sys.argv[1]).resolve()
    assert root.is_dir() and not (root / "config.toml").exists()
    shared_before = run(
        ["systemctl", "--user", "show", "cobox.service", "-p", "MainPID", "-p", "InvocationID"]
    )
    with httpx.Client(timeout=30, trust_env=False) as shared:
        status = shared.get("http://127.0.0.1:8770/api/status").raise_for_status().json()
        assert status["load1"] < status["ceilings"]["load1_max"]
        assert status["mem_available_bytes"] > status["ceilings"]["mem_available_min_gib"] * 1024**3
        shared_rows = shared.get("http://127.0.0.1:8770/api/deployments").raise_for_status().json()
    sockets = [socket.socket(), socket.socket()]
    for listener in sockets:
        listener.bind(("127.0.0.1", 0))
    ports = dict(zip(("proxy", "foreign"), [s.getsockname()[1] for s in sockets], strict=True))
    for listener in sockets:
        listener.close()
    require_available("recovery-scenario", ports, shared_rows)
    (root / "ports.json").write_text(json.dumps(ports))
    run([sys.executable, str(REPO / "runbooks/sandbox.py"), str(root)])
    app = root / "app"
    app.mkdir()
    shutil.copy2(REPO / "tests/fixtures/fakeapp/adapter.py", app / "adapter.py")
    (app / "secrets.env").write_text("scenario only\n")
    (app / "cobox").mkdir()
    (app / "cobox/__init__.py").write_text(
        "raise RuntimeError('application package shadowed cobox')\n"
    )
    # A box without Kubernetes (ADR 0021) runs the scenario app as host processes.
    kubernetes = tomllib.loads((root / "config.toml").read_text()).get("kubernetes", False)
    (app / "cobox.yaml").write_text(
        f"schema: 1\napp: {APP}\nsecrets: secrets.env\nadapter: [python3, live.py]\n"
        + ("" if kubernetes else "runtime: host\n")
    )
    (root / "answers.json").write_text("{}")
    (app / "live.py").write_text(
        """import json,os,subprocess,sys,time
from pathlib import Path
root=Path(ROOT)
os.environ['FAKEAPP_OVERRIDES']=str(root/'answers.json')
os.environ['FAKEAPP_LOG']=str(root/'adapter-calls.jsonl')
instance=sys.argv[sys.argv.index('--instance')+1] if '--instance' in sys.argv else 'dummy'
health=root/('health-'+instance)
if sys.argv[1]=='recover':
    import urllib.request
    owned=[]
    try:
        port=json.loads((root/'ports.json').read_text())['proxy']
        with urllib.request.urlopen('http://127.0.0.1:'+str(port),timeout=2) as response:
            identity=json.load(response)
        private=Path(subprocess.check_output(
            ['git','rev-parse','--absolute-git-dir'],text=True).strip())
        stamp=json.loads((private/'cobox-owner.json').read_text())
        if identity==dict(instance=instance,uid=stamp['deployment']):
            owned=[json.loads((root/'ports.json').read_text())['proxy']]
    except Exception: pass
    result=json.loads(subprocess.check_output([sys.executable,'adapter.py',*sys.argv[1:]]))
    result['owned_ports']=owned
    print(json.dumps(result)); sys.exit(0)
if sys.argv[1]=='start':
    health.write_text('ready')
    while True: time.sleep(1)
if sys.argv[1]=='ready':
    state=health.read_text() if health.exists() else 'degraded'
    print(json.dumps(dict(schema=1,state=state,reason='scenario health',
        configuration_default=True,configuration_fingerprint='sha256:fake',
        revision=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip())))
    sys.exit(0)
if sys.argv[1]=='describe':
    result=json.loads(subprocess.check_output([sys.executable,'adapter.py',*sys.argv[1:]]))
    result['ports']=(json.loads((root/'ports.json').read_text())
        if (root/'ports.json').exists() else {})
    print(json.dumps(result)); sys.exit(0)
if sys.argv[1]=='stop':
    marker=Path(subprocess.check_output(['git','rev-parse','--absolute-git-dir'],text=True).strip())/'cobox-owner.json'
    stamp=json.loads(marker.read_text())
    ns='fake-'+instance
    if KUBERNETES:
        obj=json.loads(subprocess.check_output(['kubectl','get','namespace',ns,'-o','json']))
        labels=obj['metadata'].get('labels') or {}
        assert labels['cobox/daemon']==stamp['daemon']
        assert labels['cobox/deployment']==stamp['deployment']
        subprocess.run(['kubectl','delete','namespace',ns,'--wait=true'],check=True,stdout=sys.stderr)
os.execv(sys.executable,[sys.executable,'adapter.py',*sys.argv[1:]])
""".replace("Path(ROOT)", f"Path({str(root)!r})").replace("KUBERNETES", repr(kubernetes))
    )
    for args in [
        ("init", "-q"),
        ("add", "."),
        (
            "-c",
            "user.name=cobox recovery",
            "-c",
            "user.email=recovery@example.invalid",
            "commit",
            "-qm",
            "Recovery scenario",
        ),
    ]:
        run(["git", "-C", str(app), *args])
    revision = run(["git", "-C", str(app), "rev-parse", "HEAD"])
    config_path = root / "config.toml"
    content = stand_in_config(
        config_path.read_text(), app, classes={"recovery-hold": {"enabled": False}}
    )
    config_path.write_text(content)
    config = tomllib.loads(content)
    daemon = config["daemon_id"]
    # A candidate authority exercises reservations even when the installed box
    # daemon predates the protocol. It borrows all work capacity from the box.
    authority_root = root / "authority"
    run([sys.executable, str(REPO / "runbooks/sandbox.py"), str(authority_root)])
    authority_path = authority_root / "config.toml"
    authority_path.write_text(stand_in_config(authority_path.read_text(), app))
    authority_config = tomllib.loads(authority_path.read_text())
    authority_url = "http://" + authority_config["bind"]
    authority_unit = "cobox-" + authority_config["daemon_id"] + "-recovery-authority"
    run(
        [
            "systemd-run",
            "--user",
            "--unit=" + authority_unit,
            "--setenv=COBOX_DAEMON_ID=" + authority_config["daemon_id"],
            "--working-directory=" + str(REPO),
            "--property=StandardOutput=append:" + str(authority_root / "daemon.log"),
            "--property=StandardError=append:" + str(authority_root / "daemon.log"),
            "--setenv=PATH=" + os.environ["PATH"],
            "--setenv=HOME=" + os.environ["HOME"],
            "--setenv=COBOX_CONFIG=" + str(authority_path),
            "--setenv=COBOX_URL=" + authority_url,
            "--",
            sys.executable,
            str(REPO / "runbooks/isolated-serve.py"),
            str(authority_root),
        ]
    )
    authority = httpx.Client(base_url=authority_url, timeout=90, trust_env=False)

    def authority_ready():
        try:
            return authority.get("/api/version").raise_for_status().json()
        except httpx.HTTPError:
            return None

    authority_version = until(authority_ready)
    assert authority_version["port_reservations"]
    assert authority_version["code_version"] == code_version()
    (root / "bin/forktool").write_text(f"""#!{sys.executable}
import json,shutil,subprocess,sys
from pathlib import Path
from cobox.core.config import load_config
from cobox.core.db import Database
from cobox.core.ledger import Ledger
config=load_config(); ledger=Ledger(Database(config.database_path),config=config)
instance=sys.argv[3]; row=ledger.get_deployment(instance)
checkout=Path({str(root)!r})/'forks'/instance
assert instance.startswith(config.require_daemon_id()+'-')
if sys.argv[1]=='fork':
    checkout.parent.mkdir(exist_ok=True)
    subprocess.run(['git','clone','--quiet',{str(app)!r},str(checkout)],check=True)
    private=Path(subprocess.check_output(['git','-C',str(checkout),'rev-parse','--absolute-git-dir'],text=True).strip())
    (private/'cobox-owner.json').write_text(json.dumps(dict(daemon=config.require_daemon_id(),deployment=row.uid,instance=instance)))
    print(checkout)
elif sys.argv[1]=='rm':
    private=Path(subprocess.check_output(['git','-C',str(checkout),'rev-parse','--absolute-git-dir'],text=True).strip())
    stamp=json.loads((private/'cobox-owner.json').read_text())
    assert stamp['daemon']==config.require_daemon_id() and stamp['deployment']==row.uid
    shutil.rmtree(checkout)
""")
    (root / "bin/forktool").chmod(0o700)
    env = os.environ | dict(
        COBOX_CONFIG=str(config_path),
        COBOX_URL="http://" + config["bind"],
        PATH=str(root / "bin") + ":" + os.environ["PATH"],
    )
    unit = "cobox-" + daemon + "-recovery-validation"
    # A shared submission can outlast its short transport timeout under load.
    # Keep admission unchanged while this validation waits for the same reply.
    bootstrap = root / "serve.py"
    bootstrap.write_text(
        """import httpx,runpy,sys
from cobox.tower.shared import SharedAdmission
def send(self,method,path,**kwargs):
    with httpx.Client(timeout=30,trust_env=False) as client:
        return client.request(method,self.url+path,**kwargs)
SharedAdmission._send=send
sys.argv=[SCRIPT,ROOT,'--shared-cobox-url',AUTHORITY]
runpy.run_path(SCRIPT,run_name='__main__')
""".replace("SCRIPT", repr(str(REPO / "runbooks/isolated-serve.py")))
        .replace("ROOT", repr(str(root)))
        .replace("AUTHORITY", repr(authority_url))
    )
    command = [
        "systemd-run",
        "--user",
        "--unit=" + unit,
        "--setenv=COBOX_DAEMON_ID=" + daemon,
        "--property=StandardOutput=append:" + str(root / "daemon.log"),
        "--property=StandardError=append:" + str(root / "daemon.log"),
    ]
    command += [
        "--setenv=" + key + "=" + env[key] for key in ("PATH", "HOME", "COBOX_CONFIG", "COBOX_URL")
    ]
    run([*command, "--", sys.executable, str(bootstrap)])
    client = httpx.Client(base_url=env["COBOX_URL"], timeout=90, trust_env=False)
    instance = daemon + "-recover"
    proxy_unit = "cobox-" + daemon + "-surviving-proxy"
    summary = dict(
        shared_before=shared_before,
        daemon_id=daemon,
        unit=unit,
        revision=revision,
        fixture_drift_summary="No fixture selected; fixture drift is not applicable.",
        shared_transport_timeout_seconds=30,
        shared_admission=True,
        authority=authority_version,
        ports=ports,
        gates={},
    )

    def owns_unit(name, uid=None):
        loaded = run(["systemctl", "--user", "show", name, "-p", "LoadState", "--value"])
        if loaded == "not-found":
            return False
        environment = run(
            [
                "systemctl",
                "--user",
                "show",
                name,
                "-p",
                "Environment",
                "--value",
            ]
        )
        stamp = dict(value.split("=", 1) for value in shlex.split(environment))
        assert stamp.get("COBOX_DAEMON_ID") == daemon, (name, "foreign or absent stamp")
        if uid is not None:
            assert stamp.get("COBOX_DEPLOYMENT_UID") == uid, (name, "wrong incarnation")
        return True

    def get():
        return client.get("/api/deployments/" + instance).raise_for_status().json()

    def deployment_ready():
        row = get()
        assert not row.get("readiness_failure"), row.get("readiness_failure")
        return row["state"] == "ready"

    def api_ready():
        try:
            return client.get("/api/version").status_code == 200
        except httpx.TransportError:
            return False

    def deploy(**extra):
        return client.post(
            "/api/deployments",
            json=dict(
                rev=revision,
                instance=instance,
                fork=True,
                source=str(app),
                owner="isolated:recovery",
                **extra,
            ),
        )

    def refuse(label):
        response = deploy()
        assert response.status_code in {409, 422}, response.text
        summary["gates"][label] = response.json()
        expected = {
            "other_owner_lease": "held by teammate",
            "other_owner_queued_job": "held by teammate",
            "other_owner_running_job": "held by teammate",
            "uncaptured_corpus_non_owner": "only its owner",
            "unfinished_fixture_attachment": "unfinished fixture attachment",
            "unknown_attachment_and_missing_unit_metadata": "unknown",
            "listening_host_port": "port",
            "unknown_rerun_safety": "rerun safety",
            "unsafe_rerun": "scenario unsafe replay",
            "attached_supervisor_cannot_restart": "deployment is active",
        }
        assert expected[label] in str(response.json()), response.text

    try:
        until(api_ready)
        summary["identity"] = client.get("/api/version").raise_for_status().json()
        assert str(REPO / "src/cobox") in summary["identity"]["source"]
        response = deploy()
        response.raise_for_status()
        until(deployment_ready)
        original = get()
        old_unit = original["unit_name"]
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            reservation_id = db.execute(
                "SELECT id FROM port_request WHERE instance=? AND release_requested=0", (instance,)
            ).fetchone()[0]
        reservation_path = "/api/port-reservations/" + reservation_id
        held = authority.get(reservation_path).raise_for_status().json()
        assert held["state"] == "reserved" and held["ports"] == ports

        def assert_held():
            current = authority.get(reservation_path).raise_for_status().json()
            assert current == held, dict(held=held, current=current)

        proxy_script = root / "proxy.py"
        proxy_script.write_text("""import json,os,sys
from http.server import BaseHTTPRequestHandler,HTTPServer
class Proxy(BaseHTTPRequestHandler):
    def do_GET(self):
        body=json.dumps(dict(instance=sys.argv[2],uid=os.environ['COBOX_DEPLOYMENT_UID'])).encode()
        self.send_response(200); self.send_header('Content-Length',str(len(body)))
        self.end_headers(); self.wfile.write(body)
HTTPServer(('127.0.0.1',int(sys.argv[1])),Proxy).serve_forever()
""")
        run(
            [
                "systemd-run",
                "--user",
                "--unit=" + proxy_unit,
                "--setenv=COBOX_DAEMON_ID=" + daemon,
                "--setenv=COBOX_DEPLOYMENT_UID=" + original["uid"],
                "--",
                sys.executable,
                str(proxy_script),
                str(ports["proxy"]),
                instance,
            ]
        )

        def proxy_ready():
            try:
                return httpx.get("http://127.0.0.1:" + str(ports["proxy"]), trust_env=False).json()
            except httpx.HTTPError:
                return None

        assert until(proxy_ready) == dict(instance=instance, uid=original["uid"])
        marker = Path(original["checkout_path"]) / "retained-data"
        marker.write_text("retain this")
        # Keep the fork clean while proving its retained data survives.
        run(
            [
                "git",
                "-C",
                original["checkout_path"],
                "config",
                "core.excludesFile",
                str(root / "ignore"),
            ]
        )
        (root / "ignore").write_text("retained-data\n")
        assert owns_unit(old_unit, original["uid"])
        run(["systemctl", "--user", "kill", "--signal=SIGKILL", "--kill-whom=all", old_unit])
        until(lambda: get()["supervisor_state"] == "detached")
        assert_held()
        summary["gates"]["supervisor_loss_keeps_reservation"] = held
        assert get()["state"] == "ready"
        shared = deploy()
        shared.raise_for_status()
        assert shared.json()["action"] == "share"
        summary["gates"]["serving_loss"] = "passed: detached, lifecycle ready, shared"
        # ADR 0018's amendment: a heal is a health fact and clears no loss.
        health = root / ("health-" + instance)
        lost = get()
        assert lost["supervisor_lost_at"] and lost["unit_name"] == old_unit, lost
        loss = {key: lost[key] for key in LOSS_FIELDS}

        def answered(state):
            row = get()
            return row["readiness_state"] == state and row["readiness_age_seconds"] < 10 and row

        health.write_text("degraded")
        until(lambda: answered("degraded"))
        health.write_text("ready")
        healed = until(lambda: answered("ready") and get()["state"] == "ready" and get())
        assert {key: healed[key] for key in LOSS_FIELDS} == loss, (loss, healed)
        summary["gates"]["heal_keeps_loss"] = dict(
            before=loss, after={key: healed[key] for key in LOSS_FIELDS}
        )
        # The same record when the stack heals while a requested recovery waits for a slot.
        health.write_text("degraded")
        until(lambda: answered("degraded"))
        no_build = tomllib.loads(content)
        no_build.setdefault("classes", {}).setdefault("build", {})["enabled"] = False
        config_path.write_text("\n".join(_toml(no_build)) + "\n")
        try:
            queued = deploy()
            queued.raise_for_status()
            claimed = until(lambda: get()["deploy_unit_name"] and get())

            def recovery_job():
                jobs = client.get("/api/jobs").raise_for_status().json()
                return next(
                    (
                        job
                        for job in jobs
                        if job["deployment_instance"] == instance
                        and job["unit_name"] == claimed["unit_name"]
                    ),
                    None,
                )

            assert until(recovery_job)["state"] == "queued"
            health.write_text("ready")
            # The deploy worker sees the heal and stops waiting for its start job.
            until(lambda: (row := get())["state"] == "ready" and row["deploy_unit_name"] is None)
        finally:
            config_path.write_text(content)
        # Admitted at last, the start job refuses and hands the record back to the lost unit.
        job = until(
            lambda: (job := recovery_job())["finished_at"] and job,
            gate="the refused recovery job",
        )
        assert job["state"] == "cancelled" and job["error"].startswith("recovery refused: "), job
        handed_back = until(
            lambda: (
                (row := get())["unit_name"] == old_unit
                and (row["supervisor_checked_at"] or "") > job["finished_at"]
                and row
            )
        )
        assert handed_back["state"] == "ready" and handed_back["deploy_unit_name"] is None
        assert {key: handed_back[key] for key in LOSS_FIELDS} == loss, (loss, handed_back)
        summary["gates"]["queued_heal_keeps_loss"] = dict(
            claimed={key: claimed[key] for key in (*LOSS_FIELDS, "deploy_unit_name")},
            after={key: handed_back[key] for key in (*LOSS_FIELDS, "deploy_unit_name")},
            refused_job={key: job[key] for key in ("id", "state", "error", "exit_code")},
        )
        (root / ("health-" + instance)).write_text("degraded")
        if owns_unit(unit):
            run(["systemctl", "--user", "stop", unit])
        # Only isolated evidence changes, while its daemon cannot refresh it.
        # Both the admitted job and the last ready answer belong to the old boot.
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            db.execute(
                "UPDATE job SET boot_id='simulated-previous-boot' WHERE unit_name=?", (old_unit,)
            )
            db.execute(
                "UPDATE deployment SET readiness_boot_id='simulated-previous-boot',"
                "readiness_checked_at='2000-01-01T00:00:00Z' WHERE instance=?",
                (instance,),
            )
        run([*command, "--", sys.executable, str(bootstrap)])
        until(api_ready)
        until(
            lambda: get()["readiness_state"] == "degraded" and get()["readiness_age_seconds"] < 10
        )
        summary["gates"]["boot_readiness"] = get()
        lease = (
            client.post(
                "/api/deployments/" + instance + "/lease", json=dict(owner="teammate", ttl="1h")
            )
            .raise_for_status()
            .json()
        )
        refuse("other_owner_lease")
        client.post("/api/leases/" + lease["id"] + "/release").raise_for_status()
        job = (
            client.post(
                "/api/jobs",
                json={
                    "class": "recovery-hold",
                    "owner": "teammate",
                    "argv": ["true"],
                    "deployment_instance": instance,
                },
            )
            .raise_for_status()
            .json()
        )
        refuse("other_owner_queued_job")
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            db.execute("UPDATE job SET state='running' WHERE id=?", (job["id"],))
        refuse("other_owner_running_job")
        client.post("/api/jobs/" + job["id"] + "/cancel").raise_for_status()
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            db.execute("UPDATE deployment SET owner='corpus-owner' WHERE instance=?", (instance,))
        config_path.write_text("protected = " + json.dumps([instance]) + "\n" + content)
        refuse("uncaptured_corpus_non_owner")
        forced = deploy(force=True)
        assert forced.status_code in {409, 422}, forced.text
        summary["gates"]["force_does_not_bypass_protection"] = forced.json()
        config_path.write_text(content)
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            db.execute(
                "UPDATE deployment SET owner=? WHERE instance=?", (original["owner"], instance)
            )
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            db.execute(
                "UPDATE deployment SET fixture_id='unfinished-attachment',"
                "fixture_verification='pending' WHERE instance=?",
                (instance,),
            )
        refuse("unfinished_fixture_attachment")
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            db.execute(
                "UPDATE deployment SET fixture_id=NULL,fixture_verification=NULL WHERE instance=?",
                (instance,),
            )
        # Missing metadata on a newly occupied historical name grants no authority.
        run(["systemd-run", "--user", "--unit=" + old_unit, "--collect", "--", "sleep", "60"])
        try:
            refuse("unknown_attachment_and_missing_unit_metadata")
        finally:
            # An unstamped unit grants no stop authority, even to this driver.
            # The scenario's sleep exits by itself.
            until(
                lambda: (
                    run(
                        [
                            "systemctl",
                            "--user",
                            "show",
                            old_unit,
                            "-p",
                            "ActiveState",
                            "--value",
                        ]
                    )
                    not in {"active", "activating", "reloading"}
                )
            )
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", ports["foreign"]))
            listener.listen()
            refuse("listening_host_port")
            assert_held()
        # A second revision must not retarget a ready, detached stack.
        (root / ("health-" + instance)).write_text("ready")
        (app / "next.txt").write_text("next revision")
        run(["git", "-C", str(app), "add", "next.txt"])
        run(
            [
                "git",
                "-C",
                str(app),
                "-c",
                "user.name=Recovery",
                "-c",
                "user.email=recovery@example.invalid",
                "commit",
                "-qm",
                "Next revision",
            ]
        )
        target_revision = run(["git", "-C", str(app), "rev-parse", "HEAD"])
        retarget = client.post(
            "/api/deployments",
            json=dict(
                rev=target_revision,
                instance=instance,
                fork=True,
                source=str(app),
                owner="isolated:recovery",
            ),
        )
        assert retarget.status_code in {409, 422}, retarget.text
        summary["gates"]["ready_detached_changed_target"] = retarget.json()
        (root / ("health-" + instance)).write_text("degraded")
        (root / "answers.json").write_text(json.dumps({"recover check": {"exit_code": 2}}))
        refuse("unknown_rerun_safety")
        (root / "answers.json").write_text(
            json.dumps(
                {
                    "recover check": {
                        "json": dict(
                            schema=1, allowed=False, reason="scenario unsafe replay", evidence={}
                        )
                    }
                }
            )
        )
        refuse("unsafe_rerun")
        (root / "answers.json").write_text("{}")
        # A prior clock verdict must not finish the new CLI wait or attempt.
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            db.execute(
                "UPDATE deployment SET ready_at=NULL,"
                "readiness_failure='readiness ceiling expired; next: cobox show ' || instance "
                "WHERE instance=?",
                (instance,),
            )
        response = json.loads(
            run(
                [
                    str(REPO / ".venv/bin/cobox"),
                    "deploy",
                    "--instance",
                    instance,
                    "--rev",
                    revision,
                    "--fork",
                    "--source",
                    str(app),
                    "--owner",
                    "isolated:recovery",
                    "--ttl",
                    "30m",
                    "--json",
                ],
                env=env,
                timeout=600,
            )
        )
        summary["recovery_response"] = response
        assert response["action"] == "recover" and response["deployment"]["state"] == "ready"
        attempt = client.get("/api/attempts/" + response["attempt_id"]).raise_for_status().json()
        assert attempt["outcome"] == "succeeded" and attempt["finished_at"]
        summary["gates"]["clock_failed_cli_recovery"] = attempt
        until(deployment_ready)
        recovered = get()
        assert recovered["supervisor_lost_at"] is None
        assert recovered["uid"] == original["uid"] and recovered["owner"] == original["owner"]
        assert (
            recovered["databases"] == original["databases"]
            and recovered["fixture_id"] == original["fixture_id"]
        )
        assert marker.read_text() == "retain this" and recovered["unit_name"] != old_unit
        assert recovered["supervisor_state"] == "attached"
        assert_held()
        assert response["recover_check"]["owned_ports"] == [ports["proxy"]]
        assert owns_unit(proxy_unit, original["uid"])
        with sqlite3.connect(Path(config["state_dir"]) / "cobox.db") as db:
            assert db.execute(
                "SELECT release_requested FROM port_request WHERE id=?", (reservation_id,)
            ).fetchone() == (0,)
        summary["gates"]["surviving_proxy_recovery_keeps_reservation"] = held
        summary["gates"]["recovery"] = recovered
        (root / ("health-" + instance)).write_text("degraded")
        refuse("attached_supervisor_cannot_restart")
        assert get()["unit_name"] == recovered["unit_name"]
        (root / ("health-" + instance)).write_text("ready")
        summary["outcome"] = "passed"
    finally:
        (root / "summary.json").write_text(json.dumps(summary, indent=2))
        try:
            client.delete(
                "/api/deployments/" + instance, params=dict(force=True)
            ).raise_for_status()
            until(lambda: get()["state"] == "gone")
            assert not Path(get()["checkout_path"]).exists()
            until(
                lambda: (
                    authority.get(reservation_path).raise_for_status().json()["state"] == "released"
                )
            )
            summary["cleanup"] = "verified"
        finally:
            if owns_unit(unit):
                run(["systemctl", "--user", "stop", unit])
            if owns_unit(proxy_unit, original["uid"]):
                run(["systemctl", "--user", "stop", proxy_unit])
            authority_env = run(
                ["systemctl", "--user", "show", authority_unit, "-p", "Environment", "--value"]
            )
            assert "COBOX_DAEMON_ID=" + authority_config["daemon_id"] in authority_env
            run(["systemctl", "--user", "stop", authority_unit])
            authority.close()
            shared_after = run(
                [
                    "systemctl",
                    "--user",
                    "show",
                    "cobox.service",
                    "-p",
                    "MainPID",
                    "-p",
                    "InvocationID",
                ]
            )
            summary["shared_after"] = shared_after
            if shared_before != shared_after:
                summary["outcome"] = "invalid: shared service identity changed during validation"
            (root / "summary.json").write_text(json.dumps(summary, indent=2))
            assert shared_before == shared_after
            client.close()


if __name__ == "__main__":
    main()
