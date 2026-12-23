"""Scenario fake app with real listeners and a barrier immediately before bind."""

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(sys.argv.pop(1))
PORTS = json.loads((ROOT / "ports.json").read_text())
args = sys.argv[1:]
command = args[0]
instance = args[args.index("--instance") + 1] if "--instance" in args else "none"
marker = ROOT / (instance + ".before-bind")
bound = ROOT / (instance + ".bound")
if command == "start":
    marker.write_text(str(os.getpid()))
    deadline = time.monotonic() + 120
    while not (ROOT / "release").exists():
        if time.monotonic() > deadline:
            raise RuntimeError("barrier deadline")
        time.sleep(0.1)
    listeners = []
    for port in PORTS.values():
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", port))
        s.listen()
        listeners.append(s)
    bound.write_text(instance)
    import threading

    def serve(s):
        while True:
            conn, _ = s.accept()
            with conn:
                conn.recv(8192)
                body = json.dumps({"served_by": instance}).encode()
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Length: "
                    + str(len(body)).encode()
                    + b"\r\nConnection: close\r\n\r\n"
                    + body
                )

    for s in listeners:
        threading.Thread(target=serve, args=(s,), daemon=True).start()
    while True:
        time.sleep(1)
elif command == "describe":
    answer = dict(
        namespace="fake-" + instance,
        release="fake-" + instance,
        app_host=instance + ".test",
        base_url="http://" + instance + ".test",
        ingress_url="http://127.0.0.1:" + str(PORTS["web"]),
        ports=PORTS,
        databases={"product": "fake_" + instance.replace("-", "_")},
        qdrant=None,
    )
elif command == "ready":
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    answer = dict(
        state="ready" if bound.exists() else "starting",
        revision=revision,
        build_identity="fake:" + instance,
        configuration_fingerprint="sha256:ports",
        configuration_default=True,
        progress=None,
        waiting=None,
    )
elif command == "stop":
    name = "fake-" + instance
    item = json.loads(
        subprocess.check_output(["kubectl", "get", "namespace", name, "-o", "json"], text=True)
    )
    labels = item["metadata"].get("labels") or {}
    assert labels["cobox/daemon"] == os.environ["COBOX_DAEMON_ID"]
    assert labels["cobox/deployment"] == os.environ["COBOX_DEPLOYMENT_UID"]
    subprocess.run(
        ["kubectl", "delete", "namespace", name, "--wait=true"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    answer = dict(warnings=[])
elif command == "provider-check":
    answer = dict(result="ok", routes=[])
elif command == "discover":
    answer = dict(stacks=[])
elif command == "retry":
    answer = dict(retried=[])
elif command == "identity":
    answer = dict(identity="fake:ports", paths=["adapter.py"], migrations_tree="MISSING")
else:
    raise RuntimeError(command)
print(json.dumps(dict(schema=1, **answer)))
