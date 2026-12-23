"""Execute the health job recipe against distinct connection and routing names."""

import json
import os
import shutil
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest


@pytest.mark.parametrize("recorded", [True, False])
@pytest.mark.parametrize("refused", [False, True])
@pytest.mark.skipif(shutil.which("jq") is None, reason="runbook probe requires jq")
def test_health_job_uses_connection_address_and_host_header(tmp_path, recorded, refused):
    requests = []
    submitted = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append((self.path, self.headers.get("Host")))
            self.send_response(200 if requests[-1] == ("/api/health", "app-probe.invalid") else 404)
            self.end_headers()
            self.wfile.write(b'{"healthy":true}')

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            submitted.append(payload)
            if refused:
                self.send_response(409)
                self.end_headers()
                self.wfile.write(b'{"reason":"deployment not ready","next":"cobox show probe"}')
                return
            outcome = subprocess.run(
                payload["argv"], capture_output=True, timeout=5, env=os.environ | {"NO_PROXY": "*"}
            )
            self.send_response(200 if outcome.returncode == 0 else 500)
            self.end_headers()
            self.wfile.write(b'{"id":"health-job"}')

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}"
    deployment = {
        "recorded_ingress_url": url if recorded else None,
        "ingress_url": "http://unresolvable.invalid" if recorded else url,
        "app_host": "app-probe.invalid",
    }
    cobox = tmp_path / "cobox"
    cobox.write_text(
        '#!/bin/sh\ncase "$1" in\n'
        'lease) echo lease-id ;;\nshow) printf "%s" "$TEST_DEPLOYMENT" ;;\nesac\n'
    )
    cobox.chmod(0o755)
    recipe = Path("runbooks/eval-e2e/runbook.md").read_text()
    recipe = recipe[recipe.index("   LEASE=") : recipe.index('   cobox job show "$JOB"')]
    recipe = "\n".join(line.removeprefix("   ") for line in recipe.splitlines())
    try:
        result = subprocess.run(
            ["bash", "-euo", "pipefail", "-c", recipe + '\ntest "$JOB" = health-job'],
            env=os.environ
            | {
                "PATH": f"{tmp_path}:{os.environ['PATH']}",
                "COBOX_URL": url,
                "NAME": "probe",
                "TEST_DEPLOYMENT": json.dumps(deployment),
                "NO_PROXY": "*",
            },
            capture_output=True,
            text=True,
            timeout=10,
        )
        if refused:
            assert result.returncode != 0
            assert "deployment not ready" in result.stderr
            assert "cobox show probe" in result.stderr
            assert not requests
        else:
            assert result.returncode == 0, result.stderr
            assert requests == [("/api/health", "app-probe.invalid")]
        assert submitted[0]["deployment_instance"] == "probe"
        assert submitted[0]["argv"][-1] == url + "/api/health"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
