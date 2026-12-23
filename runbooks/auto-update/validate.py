"""Exercise release updates with Git, uv and a disposable loopback daemon."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import patch

import httpx

from cobox.core import release, shell, update
from cobox.core.config import load_config
from cobox.core.db import MIGRATIONS, Database

SERVE = """
import os
import sqlite3
from pathlib import Path

import uvicorn
from starlette.responses import Response

from cobox.core.config import load_config
from cobox.core.db import migrate
from cobox.core.ownership import lock_identity
from cobox.core.version import git_revision, installation_origin
from cobox.daemon import create_app, daemon_lock

root = Path(os.environ["UPDATE_TEST_ROOT"])
config = load_config()
revision = git_revision(installation_origin())
with daemon_lock(test_lock_path=root / "daemon.lock"):
    migrate(config.database_path)
    lock_identity(config)
    app = create_app(config, start_admission=False, start_reconciler=False)
    if revision == os.environ["UPDATE_FAILED_CANDIDATE"]:
        with sqlite3.connect(config.database_path) as db:
            db.execute("INSERT INTO update_probe VALUES ('written by the trial')")
        @app.middleware("http")
        async def fail_jobs(request, call_next):
            if request.url.path == "/api/jobs":
                return Response(status_code=503)
            return await call_next(request)
    uvicorn.run(app, fd=int(os.environ["UPDATE_SOCKET_FD"]), lifespan="off")
"""


def revisions(root: Path, checkout: Path) -> dict[str, str]:
    repo = root / "source"

    def git(*args: str) -> str:
        return release.command(["git", *args], cwd=repo, timeout=30)

    release.command(["git", "clone", "--shared", str(checkout), str(repo)], timeout=30)
    baseline = git("rev-parse", "HEAD")

    def commit(description: str) -> str:
        git("add", "-A")
        git(
            "-c",
            "user.name=cobox validation",
            "-c",
            "user.email=cobox-validation@example.invalid",
            "commit",
            "--no-gpg-sign",
            "-m",
            description,
        )
        return git("rev-parse", "HEAD")

    project = repo / "pyproject.toml"
    original = project.read_text()
    project.write_text(original.replace('"httpx>=0.27,<1"', '"httpx>=0.28.1,<1"'))
    stale_lock = commit("Change a dependency declaration without updating the lock")
    project.write_text(original)
    (repo / "src/cobox/update_probe.py").write_text("GOOD = True\n")
    good = commit("Update probe code")
    migrations = repo / "src/cobox/migrations"
    step = len(MIGRATIONS) + 1

    def migration(index: int, floor: int, table: str) -> None:
        (migrations / f"{index:04}_update_probe.sql").write_text(
            f"CREATE TABLE {table}(value TEXT);\n"
        )
        with (migrations / "compat.toml").open("a") as out:
            out.write(f"\n[{index:04}]\nminimum_reader_version = {floor}\n")

    migration(step, len(MIGRATIONS), "update_probe")
    unhealthy = commit("Migrate before failing the jobs health check")
    migration(step + 1, step + 1, "update_probe_incompatible")
    incompatible = commit("Raise the reader floor beyond the confirmed release")
    return dict(
        baseline=baseline,
        stale_lock=stale_lock,
        good=good,
        unhealthy=unhealthy,
        incompatible=incompatible,
    )


def validate(root: Path, checkout: Path) -> None:
    data = root / "state"
    source = (root / "source").as_uri()
    app = checkout / "tests/fixtures/fakeapp"
    config_path = root / "config.toml"
    serve = root / "serve.py"
    serve.write_text(SERVE)
    commits = revisions(root, checkout)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        url = f"http://127.0.0.1:{port}"
        config_path.write_text(
            f'bind = "127.0.0.1:{port}"\n'
            f'state_dir = "{data}"\nrepository = "{app}"\n'
            'daemon_id = "uabc"\npressure_relief = false\n\n'
            '[update]\nrepository = "example/cobox"\nchannel = "main"\nmode = "auto"\n'
        )
        env = {
            "COBOX_CONFIG": str(config_path),
            "COBOX_URL": url,
            "UPDATE_TEST_ROOT": str(root),
            "UPDATE_FAILED_CANDIDATE": commits["unhealthy"],
            "UPDATE_SOCKET_FD": str(listener.fileno()),
        }
        with patch.dict(os.environ, env):
            config = load_config()
            baseline = release.build_release(
                data, {"url": source, "vcs_info": {"vcs": "git", "commit_id": commits["baseline"]}}
            )
            release.point_current(data, baseline)
            release.write_releases(data, release.Releases(baseline.revision))
            exercise(root, config, listener, serve, commits, source)


def exercise(root, config, listener, serve, commits, source) -> None:
    real_run = shell.run
    data = config.state_dir
    service = "cobox-uabc.service"
    daemon = None
    offline = False
    starts = []

    def selected():
        return release.load_release(data, release.current_revision(data))

    def stop():
        if daemon and daemon.poll() is None:
            daemon.terminate()
            try:
                daemon.wait(timeout=10)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait(timeout=10)

    def start():
        nonlocal daemon
        stop()
        built = selected()
        starts.append(built.revision)
        with (root / "daemon.log").open("a") as log:
            daemon = subprocess.Popen(
                [str(built.python), "-I", str(serve)],
                pass_fds=(listener.fileno(),),
                stdout=log,
                stderr=log,
            )

    def stand_in(argv, **kwargs):
        nonlocal offline
        if argv == ["systemctl", "--user", "is-active", service]:
            assert daemon and daemon.poll() is None
            return subprocess.CompletedProcess(argv, 0, "active\n", "")
        if argv == ["systemctl", "--user", "restart", service]:
            offline = True
            start()
            return subprocess.CompletedProcess(argv, 0, "", "")
        assert argv[0] != "systemctl", argv
        assert not offline or argv[0] not in {"gh", "git", "uv"}, argv
        return real_run(argv, **kwargs)

    def guard(isolated):
        assert isolated == config and isolated.require_daemon_id() == "uabc"
        assert isolated.state_dir == root / "state" and isolated.bind == os.environ["COBOX_URL"][7:]

    def compare(_endpoint):
        assert not offline, "GitHub was called during the switch"
        return {"status": "ahead"}

    def switch(name, outcome):
        nonlocal offline
        offline = False
        with (
            patch.object(update, "candidate_revision", return_value=commits[name]),
            patch.object(update, "_gh", side_effect=compare),
            patch.object(update, "require_box_daemon", side_effect=guard),
            patch.object(
                update,
                "installation_origin",
                side_effect=lambda: {
                    "url": source,
                    "vcs_info": {"vcs": "git", "commit_id": selected().revision},
                },
            ),
            patch.object(
                update, "installed_revision", side_effect=lambda *_a, **_kw: selected().revision
            ),
            patch.object(update, "package_source", side_effect=lambda: selected().package),
            patch.object(update, "code_version", side_effect=lambda: selected().code_version),
            patch.object(update, "repository_source", return_value=source),
            patch.object(update, "HEALTH_TIMEOUT", 3.0),
            patch.object(shell, "run", stand_in),
        ):
            result = update.update()
        (root / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
        assert result["outcome"] == outcome, result
        return result

    try:
        start()
        with httpx.Client(base_url=os.environ["COBOX_URL"], timeout=1) as client:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                try:
                    if client.get("/api/jobs").is_success:
                        break
                except httpx.TransportError:
                    pass
                time.sleep(0.1)
            else:
                raise RuntimeError(f"baseline daemon did not start. Inspect {root / 'daemon.log'}")
        version = release.command(
            [str(data / "current/.venv/bin/python"), "-P", "-m", "cobox", "--version"], timeout=10
        )
        assert version.endswith(commits["baseline"]), version
        assert not (data / "daemon-update.lock").exists()
        build = switch("stale_lock", "failed")
        assert "lockfile" in build["reason"] and "locked" in build["reason"], build
        assert starts == [commits["baseline"]]
        switch("good", "updated")
        assert selected().revision == commits["good"]
        assert release.read_releases(data) == release.Releases(commits["good"], commits["baseline"])
        inode = config.database_path.stat().st_ino
        switch("unhealthy", "rolled_back")
        assert starts == [commits[name] for name in ("baseline", "good", "unhealthy", "good")]
        assert selected().revision == commits["good"]
        assert (data / "failed-update-revision").read_text().strip() == commits["unhealthy"]
        assert config.database_path.stat().st_ino == inode
        with Database(config.database_path).transaction() as db:
            assert (
                db.execute("SELECT value FROM update_probe").fetchone()[0] == "written by the trial"
            )
            assert db.execute("PRAGMA user_version").fetchone()[0] == len(MIGRATIONS) + 1
        refused = switch("incompatible", "skipped")
        assert "minimum_reader_version" in refused["reason"], refused
        assert selected().revision == commits["good"] and len(starts) == 4
        assert not list(data.glob("*.pre-update"))
        print(json.dumps({"evidence": str(root), "revisions": commits, "starts": starts}))
    finally:
        stop()


if __name__ == "__main__":
    root = Path(sys.argv[1]).resolve(strict=True)
    if any(root.iterdir()):
        raise SystemExit("use an empty directory from mktemp -d")
    validate(root, Path.cwd().resolve())
