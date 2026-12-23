"""Scenario-only real systemd/namespace/bind validation; run through cobox admission."""

import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

from cobox.core.port_reservations import claim_id, reservation_id
from cobox.core.ports import require_available
from cobox.core.version import code_version

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("root", type=Path)
parser.add_argument("--shared-cobox-url", default="http://127.0.0.1:8770")
args = parser.parse_args()
ROOT = args.root.expanduser().resolve()
ROOT.mkdir(parents=True, exist_ok=False)
REPO = Path(__file__).resolve().parents[2]
assert Path.cwd() == REPO, "run from the cobox checkout root"
PY = str(REPO / ".venv/bin/python")
BOX = args.shared_cobox_url.rstrip("/")
client = httpx.Client(timeout=90, trust_env=False)
roles = {}
claims = []


def run(argv, **kwargs):
    return subprocess.run(argv, check=True, capture_output=True, text=True, **kwargs).stdout.strip()


def save(name, value):
    (ROOT / name).write_text(json.dumps(value, indent=2, default=str) + "\n")


def wait(fn, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError(f"timed out: {fn}")


def api(role, method, path, **kwargs):
    response = client.request(method, roles[role]["url"] + "/api" + path, **kwargs)
    return response


before = run(
    ["systemctl", "--user", "show", "cobox.service", "-p", "MainPID", "-p", "InvocationID"]
)
(ROOT / "shared-before").write_text(before)
status = client.get(BOX + "/api/status").json()
save("box-status.json", status)
assert status["load1"] < status["ceilings"]["load1_max"]
assert status["mem_available_bytes"] > status["ceilings"]["mem_available_min_gib"] * 1024**3
box_rows = client.get(BOX + "/api/deployments").json()
save("box-rows.json", box_rows)

sockets = []
for _ in range(2):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sockets.append(sock)
declared = {key: sock.getsockname()[1] for key, sock in zip(("web", "admin"), sockets, strict=True)}
for sock in sockets:
    sock.close()
require_available("scenario", declared, box_rows)
save("ports.json", declared)
app = ROOT / "app"
app.mkdir(exist_ok=True)
(app / "cobox.yaml").write_text(
    json.dumps(
        dict(
            schema=1,
            app="fakeapp",
            secrets="local.secrets.env",
            adapter=["python3", "adapter.py", str(ROOT)],
        )
    )
)
shutil.copy2(REPO / "runbooks/port-reservations/adapter.py", app / "adapter.py")
(app / "local.secrets.env").write_text("FAKE=1\n")
run(["git", "init", "-q", str(app)])
run(["git", "-C", str(app), "add", "."])
run(
    [
        "git",
        "-C",
        str(app),
        "-c",
        "user.name=cobox scenario",
        "-c",
        "user.email=cobox@example.invalid",
        "commit",
        "-qm",
        "Port scenario fake app",
    ]
)
revision = run(["git", "-C", str(app), "rev-parse", "HEAD"])

candidate_version = code_version()
save(
    "identity.json",
    dict(
        cobox_revision=run(["git", "rev-parse", "HEAD"]),
        app_revision=revision,
        source=str(REPO / "src/cobox"),
    ),
)
try:
    for role in ("authority", "a", "b"):
        root = ROOT / role
        run(
            [PY, "runbooks/sandbox.py", str(root)],
            env={k: v for k, v in os.environ.items() if k not in ("COBOX_CONFIG", "COBOX_URL")},
        )
        path = root / "config.toml"
        text = path.read_text()
        text = re.sub(
            r"^repository = .*$", "repository = " + json.dumps(str(app)), text, flags=re.M
        )
        # Discovery is the fake adapter's empty observation; no external app is imported.
        path.write_text(text)
        identifier = re.search(r'^daemon_id = "(.*)"$', text, re.M)[1]
        url = "http://" + re.search(r'^bind = "(.*)"$', text, re.M)[1]
        unit = "cobox-" + identifier + "-ports"
        roles[role] = dict(root=root, id=identifier, url=url, unit=unit, config=path)
        upstream = BOX if role == "authority" else roles["authority"]["url"]
        run(
            [
                "systemd-run",
                "--user",
                "--unit=" + unit,
                "--working-directory=" + str(REPO),
                "--property=StandardOutput=append:" + str(root / "daemon.log"),
                "--property=StandardError=append:" + str(root / "daemon.log"),
                "--setenv=PATH=" + os.environ["PATH"],
                "--setenv=HOME=" + os.environ["HOME"],
                "--setenv=COBOX_CONFIG=" + str(path),
                "--setenv=COBOX_URL=" + url,
                "--",
                PY,
                "runbooks/isolated-serve.py",
                str(root),
                "--shared-cobox-url",
                upstream,
            ]
        )

        def ready(role=role):
            try:
                return api(role, "GET", "/version").json()
            except httpx.HTTPError:
                return None

        version = wait(ready, 45)
        assert version["source"] == str(REPO / "src/cobox") and version["port_reservations"]
        assert version["code_version"] == candidate_version
        save(role + "-version.json", version)
        (root / "unit.txt").write_text(
            run(["systemctl", "--user", "show", unit, "-p", "MainPID", "-p", "InvocationID"])
        )
    save("daemons.json", roles)

    def deploy(role):
        name = roles[role]["id"] + "-race"
        checkout = ROOT / (role + "-checkout")
        run(["git", "clone", "-q", str(app), str(checkout)])
        roles[role]["name"] = name
        response = api(
            role,
            "POST",
            "/deployments",
            json=dict(
                instance=name,
                rev=revision,
                checkout=str(checkout),
                source=str(app),
                owner="ports-live",
                ttl="15m",
            ),
        )
        save(role + "-deploy.json", dict(status=response.status_code, body=response.json()))
        return role, response

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(deploy, ("a", "b")))
    assert sorted(response.status_code for _, response in results) == [201, 409], [
        (role, response.text) for role, response in results
    ]
    winner = next(role for role, response in results if response.status_code == 201)
    loser = next(role for role, response in results if response.status_code == 409)
    name = roles[winner]["name"]
    lost = roles[loser]["name"]

    def before_bind():
        if (ROOT / (name + ".before-bind")).exists():
            return True
        observed = api(winner, "GET", "/deployments/" + name).json()
        assert observed["state"] == "starting", observed
        return False

    wait(before_bind, 600)
    assert not (ROOT / (lost + ".before-bind")).exists()
    for port in declared.values():
        with socket.socket() as sock:
            assert sock.connect_ex(("127.0.0.1", port)) != 0
    row = api(winner, "GET", "/deployments/" + name).json()
    rid = reservation_id(roles[winner]["id"], row["uid"])
    reservation = api("authority", "GET", "/port-reservations/" + rid).json()
    assert reservation["ports"] == declared
    save(
        "before-release.json",
        dict(winner=winner, loser=loser, deployment=row, reservation=reservation),
    )
    (ROOT / "release").touch()

    def app_ready():
        row = api(winner, "GET", "/deployments/" + name).json()
        return row if row["state"] in ("ready", "degraded") else None

    row = wait(app_ready, 120)
    assert row["state"] == "ready", row
    for port in declared.values():
        assert client.get("http://127.0.0.1:" + str(port)).json()["served_by"] == name
    assert not (ROOT / (lost + ".before-bind")).exists()
    save(
        "race-result.json",
        dict(winner=winner, loser=loser, deployment=row, reservation=reservation, passed=True),
    )
    # A normal admitted eval probe names the deployment and exercises its provider gate.
    job = api(
        winner,
        "POST",
        "/jobs",
        json={
            "class": "eval",
            "owner": "ports-live",
            "deployment_instance": name,
            "argv": ["/bin/true"],
            "env": {"PATH": os.environ["PATH"], "HOME": os.environ["HOME"]},
        },
    )
    assert job.status_code == 201, job.text
    jid = job.json()["id"]

    def job_done():
        row = api(winner, "GET", "/jobs/" + jid).json()
        return row if row["state"] in ("succeeded", "failed", "cancelled") else None

    outcome = wait(job_done, 90)
    save("eval.json", outcome)
    assert outcome["state"] == "succeeded"
    # Release only scenario leases, then pause through the actual lifecycle worker.
    for lease in api(winner, "GET", "/deployments/" + name).json().get("leases", []):
        response = api(winner, "POST", "/leases/" + lease["id"] + "/release")
        assert response.status_code == 200, response.text
    response = api(winner, "POST", "/deployments/" + name + "/pause")
    save("pause-request.json", response.json())
    assert response.status_code in (200, 202), response.text

    def operation_done(response, expected="succeeded"):
        operation = response.json().get("operation")
        if not operation:
            return response.json()
        oid = operation["id"]

        def done():
            row = api(winner, "GET", "/operations/" + oid).json()
            return row if row["state"] in ("succeeded", "failed") else None

        result = wait(done, 90)
        assert result["state"] == expected, result
        return result

    save("pause.json", operation_done(response))
    assert api("authority", "GET", "/port-reservations/" + rid).json()["ports"] == declared
    response = api(winner, "POST", "/deployments/" + name + "/resume")
    assert response.status_code in (200, 202), response.text
    save("resume.json", operation_done(response))
    assert api(winner, "GET", "/deployments/" + name).json()["uid"] == row["uid"]
    response = api(winner, "POST", "/deployments/" + name + "/pause")
    assert response.status_code in (200, 202), response.text
    operation_done(response)
    original = dict(
        daemon_id=roles[winner]["id"],
        deployment_uid=row["uid"],
        instance=name,
        ports=declared,
    )
    response = api("authority", "POST", "/port-reservations/" + rid + "/cancel", json=original)
    assert response.status_code == 200, response.text
    replacement = original | dict(
        daemon_id=roles[loser]["id"],
        deployment_uid="scenario-holder",
        instance=roles[loser]["id"] + "-claim",
    )

    def claim(payload, status=200):
        identity = reservation_id(payload["daemon_id"], payload["deployment_uid"])
        path = "/port-reservations/" + identity
        response = api("authority", "PUT", path + "/claims/" + claim_id(payload), json=payload)
        assert response.status_code == status, response.text
        if status == 200:
            claims.append((path, payload))
        return response

    claim(replacement)
    response = api(winner, "POST", "/deployments/" + name + "/resume")
    assert response.status_code in (200, 202), response.text
    refused = operation_done(response, expected="failed")
    assert replacement["instance"] in refused["error"] and "next: curl" in refused["error"]
    assert api(winner, "GET", "/deployments/" + name).json()["state"] == "paused"
    save("resume-mismatch.json", refused)

    sockets = [socket.socket(), socket.socket()]
    for sock in sockets:
        sock.bind(("127.0.0.1", 0))
    extra = [sock.getsockname()[1] for sock in sockets]
    for sock in sockets:
        sock.close()
    require_available("scenario", dict(free=extra[0], taken=extra[1]), box_rows)
    blocker = replacement | dict(
        deployment_uid="scenario-blocker",
        instance=roles[loser]["id"] + "-block",
        ports={"taken": extra[1]},
    )
    claim(blocker)
    expanded = replacement | dict(
        ports=declared | dict(free=extra[0], taken=extra[1]),
        generation=1,
    )
    failed = claim(expanded, status=409)
    replacement_id = reservation_id(replacement["daemon_id"], replacement["deployment_uid"])
    assert (
        api("authority", "GET", "/port-reservations/" + replacement_id).json()["ports"] == declared
    )
    blocker_id = reservation_id(blocker["daemon_id"], blocker["deployment_uid"])
    api(
        "authority", "POST", "/port-reservations/" + blocker_id + "/cancel", json=blocker
    ).raise_for_status()
    # The refused identity cannot acquire the formerly free extension later.
    claim(expanded, status=409)
    extended = claim(expanded | {"generation": 2})
    assert extended.json()["ports"] == expanded["ports"]
    save("extension.json", dict(refused=failed.json(), extended=extended.json()))
    save("events.json", api(winner, "GET", "/events", params={"limit": 1000}).json())
finally:
    # Release and destroy each scenario row through its own API, even after a failed gate.
    cleanup = []
    for path, payload in claims:
        try:
            api("authority", "POST", path + "/cancel", json=payload).raise_for_status()
        except Exception as error:
            cleanup.append(dict(error=repr(error), reservation=path))
    for role in ("a", "b"):
        if role not in roles:
            continue
        try:
            rows = api(role, "GET", "/deployments").json()
            for row in rows:
                assert row["instance"].startswith(roles[role]["id"] + "-")
                for lease in row.get("leases", []):
                    api(role, "POST", "/leases/" + lease["id"] + "/release")
                if row["state"] == "gone":
                    continue
                response = api(role, "DELETE", "/deployments/" + row["instance"])
                body = response.json()
                cleanup.append(dict(role=role, status=response.status_code, result=body))
                if response.status_code == 202:
                    oid = body["operation"]["id"]

                    def destroyed(role=role, oid=oid):
                        op = api(role, "GET", "/operations/" + oid).json()
                        return op if op["state"] in ("succeeded", "failed") else None

                    op = wait(destroyed, 90)
                    assert op["state"] == "succeeded", op
                wait(
                    lambda role=role, row=row: (
                        api(role, "GET", "/deployments/" + row["instance"]).json()["state"]
                        == "gone"
                    ),
                    30,
                )
                wait(
                    lambda row=row: (
                        subprocess.run(
                            ["kubectl", "get", "ns", row["namespace"]], capture_output=True
                        ).returncode
                        != 0
                    ),
                    60,
                )
            save(role + "-final.json", api(role, "GET", "/deployments").json())
        except Exception as error:
            cleanup.append(dict(role=role, error=repr(error)))
    if "authority" in roles:

        def no_reserved():
            import sqlite3

            with sqlite3.connect(roles["authority"]["root"] / "state/cobox.db") as conn:
                return conn.execute("select count(*) from reserved_port").fetchone()[0] == 0

        try:
            wait(no_reserved, 30)
        except Exception as error:
            cleanup.append(dict(error=repr(error)))
    for role in reversed(tuple(roles)):
        subprocess.run(["systemctl", "--user", "stop", roles[role]["unit"]], capture_output=True)
    after = run(
        ["systemctl", "--user", "show", "cobox.service", "-p", "MainPID", "-p", "InvocationID"]
    )
    (ROOT / "shared-after").write_text(after)
    assert before == after
    for port in declared.values():
        with socket.socket() as sock:
            assert sock.connect_ex(("127.0.0.1", port)) != 0
    save("cleanup.json", cleanup)
    assert not any("error" in item for item in cleanup), cleanup
