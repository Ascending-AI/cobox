"""Fast verification tests for Vision A examples and onboarding skill."""

from __future__ import annotations

import ast
import importlib.util
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

from cobox.hangar.app.manage import app_add, app_verify

ROOT = Path(__file__).resolve().parents[1]
SEARCH_LAB = ROOT / "examples" / "search-lab"
DECLARATIVE_STARTER = ROOT / "examples" / "declarative-starter"
ONBOARDING_SKILL = ROOT / "docs" / "agents" / "onboarding-skill.md"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _port_is_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
        return True


def _run_adapter(repo: Path, *args: str, env: dict[str, str] | None = None) -> dict:
    proc = subprocess.run(
        [sys.executable, str(repo / "adapter.py"), *args],
        cwd=str(repo),
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode == 0, f"adapter {args} failed ({proc.returncode}): {proc.stderr}"
    payload = json.loads(proc.stdout)
    assert payload["schema"] == 1
    return payload


def _pick_free_instance(repo: Path, prefix: str, *, used_ports: set[int]) -> tuple[str, dict]:
    """Pick an instance name whose deterministic describe port is free on 127.0.0.1."""
    for _ in range(30):
        candidate = f"{prefix}{secrets.token_hex(3)}"
        desc = _run_adapter(repo, "describe", "--instance", candidate)
        port = desc["ports"]["http"]
        if port not in used_ports and _port_is_free(port):
            used_ports.add(port)
            return candidate, desc
    raise AssertionError(f"could not find a free search-lab port for prefix {prefix!r}")


def _wait_ready(repo: Path, instance: str, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        ans = _run_adapter(repo, "ready", "--instance", instance)
        if ans.get("state") == "ready":
            return ans
        time.sleep(0.1)
    raise AssertionError(f"instance {instance} did not become ready within {timeout}s")


def test_examples_pass_app_add_and_app_verify(tmp_path: Path) -> None:
    cfg = tmp_path / "config.toml"
    cfg.write_text(
        f'daemon_id = "ex01"\nstate_dir = "{tmp_path / "state"}"\nkubernetes = false\n',
        encoding="utf-8",
    )

    for example_dir, expected_app, expected_declarative in (
        (SEARCH_LAB, "search-lab", False),
        (DECLARATIVE_STARTER, "declarative-starter", True),
    ):
        # Verify directly by path before registration.
        path_res = app_verify(str(example_dir), config_file=cfg)
        assert path_res["ok"] is True, path_res
        assert path_res["app"] == expected_app
        assert path_res["declarative"] is expected_declarative
        assert path_res["runtime"] == "host"
        assert path_res["databases"] == {}

        # Register with app_add and re-verify by registered app name.
        add_res = app_add(example_dir, config_file=cfg)
        assert add_res["ok"] is True
        assert add_res["app"] == expected_app

        named_res = app_verify(expected_app, config_file=cfg)
        assert named_res["ok"] is True, named_res
        assert all(c["ok"] for c in named_res["checks"])

    # search-lab declares only capabilities it actually implements (no stub discover).
    search_verify = app_verify("search-lab", config_file=cfg)
    assert "discover" not in search_verify["capabilities"]
    assert (DECLARATIVE_STARTER / "Dockerfile").is_file()


def test_search_lab_adapter_lifecycle_fixture_clone_and_drift(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    shutil.copytree(SEARCH_LAB, repo)
    subprocess.run(["git", "-C", str(repo), "init", "-q", "-b", "main"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "config", "user.email", "t@example.invalid"], check=True
    )
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "init"], check=True)

    used_ports: set[int] = set()
    build_inst, desc = _pick_free_instance(repo, "b", used_ports=used_ports)
    clone_inst, clone_desc = _pick_free_instance(repo, "c", used_ports=used_ports)

    # Offline contract checks: describe, selftest, identity, recipe, target inputs.
    assert desc["databases"] == {}
    assert desc["qdrant"] is None
    assert desc["volumes"] == {"data": {"mount": "/data"}}
    assert _run_adapter(repo, "selftest")["ok"] is True
    assert _run_adapter(repo, "identity")["identity"].startswith("search-lab:")
    recipe = _run_adapter(repo, "fixture", "recipe", "--recipe", "corpus-smoke")
    assert recipe["manual"] is False
    assert recipe["state_file"] == "state.json"

    target_inputs = _run_adapter(repo, "fixture", "inputs", "--recipe", "corpus-smoke")
    assert target_inputs["inputs"].startswith("sha256:")
    assert "(60 documents)" in target_inputs["summary"]

    # Unknown recipe must exit non-zero cleanly.
    bad_recipe = subprocess.run(
        [sys.executable, str(repo / "adapter.py"), "fixture", "recipe", "--recipe", "missing"],
        cwd=str(repo),
        capture_output=True,
        text=True,
    )
    assert bad_recipe.returncode == 1
    assert "no recipe missing" in bad_recipe.stderr

    # Missing COBOX_VOLUME_DATA on start must fail fast with next guidance.
    no_vol_env = {k: v for k, v in os.environ.items() if k != "COBOX_VOLUME_DATA"}
    missing_vol = subprocess.run(
        [sys.executable, str(repo / "adapter.py"), "start", "--instance", build_inst],
        cwd=str(repo),
        env=no_vol_env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert missing_vol.returncode == 1
    assert "COBOX_VOLUME_DATA" in missing_vol.stderr
    assert "next:" in missing_vol.stderr

    # Cold build: start -> prepare -> verify --smoke -> clean SIGTERM exit 0 -> frozen evidence.
    build_vol = tmp_path / "vol-build"
    build_vol.mkdir()
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / "recipe.json").write_text(json.dumps(recipe["recipe"]), encoding="utf-8")
    assert _run_adapter(repo, "fixture", "setup", "--artifacts", str(artifacts))["ok"] is True

    start_env = os.environ.copy()
    start_env["COBOX_VOLUME_DATA"] = str(build_vol)
    proc = subprocess.Popen(
        [sys.executable, str(repo / "adapter.py"), "start", "--instance", build_inst],
        cwd=str(repo),
        env=start_env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        ready = _wait_ready(repo, build_inst)
        assert ready["configuration_default"] is True
        assert ready["runtime_identity"]

        prep = _run_adapter(
            repo,
            "fixture",
            "prepare",
            "--instance",
            build_inst,
            "--artifacts",
            str(artifacts),
            "--fixture-id",
            "fx-smoke-01",
        )
        assert prep["ok"] is True
        assert prep["details"]["indexed_docs"] == 60

        ver = _run_adapter(
            repo,
            "fixture",
            "verify",
            "--instance",
            build_inst,
            "--artifacts",
            str(artifacts),
            "--smoke",
        )
        assert ver["ok"] is True
        assert ver["smoke"]["result_count"] >= 1
    finally:
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=10)
    assert rc == 0, f"adapter start must exit 0 on SIGTERM for clean volume capture (got {rc})"

    ev = _run_adapter(
        repo, "fixture", "evidence", "--instance", build_inst, "--artifacts", str(artifacts)
    )
    assert ev["ok"] is True
    assert ev["evidence"]["doc_count"] == 60
    assert _run_adapter(repo, "stop", "--instance", build_inst)["warnings"] == []

    # Stored inputs match target inputs before corpus edit.
    stored_inputs = _run_adapter(
        repo, "fixture", "inputs", "--recipe", "corpus-smoke", "--artifacts", str(artifacts)
    )
    assert stored_inputs["inputs"] == target_inputs["inputs"]

    # Simulate CoW volume clone into a second instance and verify immediate search with zero ingest.
    clone_vol = tmp_path / "vol-clone"
    shutil.copytree(build_vol, clone_vol)
    dep_artifacts = tmp_path / "dep-artifacts"
    shutil.copytree(artifacts, dep_artifacts)
    check = _run_adapter(repo, "fixture", "check", "--artifacts", str(artifacts))
    assert check["fixtures"][0]["compatible"] is True

    attached = _run_adapter(
        repo, "fixture", "attach-state", "--instance", clone_inst, "--dir", str(dep_artifacts)
    )
    assert Path(attached["state_file"]).is_relative_to(dep_artifacts)

    clone_env = os.environ.copy()
    clone_env["COBOX_VOLUME_DATA"] = str(clone_vol)
    clone_proc = subprocess.Popen(
        [sys.executable, str(repo / "adapter.py"), "start", "--instance", clone_inst],
        cwd=str(repo),
        env=clone_env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        _wait_ready(repo, clone_inst)
        with urllib.request.urlopen(f"{clone_desc['base_url']}/search?q=consensus", timeout=5) as r:
            body = json.loads(r.read().decode("utf-8"))
        assert body["indexed_docs"] == 60
        assert body["count"] >= 1

        chk = _run_adapter(
            repo,
            "fixture",
            "check-attached",
            "--instance",
            clone_inst,
            "--artifacts",
            str(artifacts),
        )
        assert chk["status"] == "passed"
        assert _run_adapter(repo, "recover", "check", "--instance", clone_inst)["allowed"] is True
    finally:
        clone_proc.send_signal(signal.SIGTERM)
        assert clone_proc.wait(timeout=10) == 0

    # Corpus drift: adding a document changes target inputs while stored inputs stay immutable.
    with (repo / "corpus.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(
            json.dumps({"id": "doc-061", "title": "Drift", "topic": "test", "body": "New doc"})
            + "\n"
        )
    new_inputs = _run_adapter(repo, "fixture", "inputs", "--recipe", "corpus-smoke")
    assert new_inputs["inputs"] != stored_inputs["inputs"]
    assert "(61 documents)" in new_inputs["summary"]
    stored_after = _run_adapter(
        repo, "fixture", "inputs", "--recipe", "corpus-smoke", "--artifacts", str(artifacts)
    )
    assert stored_after["inputs"] == stored_inputs["inputs"]


def test_declarative_starter_server_serves_and_exits_cleanly_on_sigterm(tmp_path: Path) -> None:
    port = _free_port()
    vol = tmp_path / "starter-vol"
    env = os.environ.copy()
    env["LISTEN_HOST"] = "127.0.0.1"
    env["LISTEN_PORT"] = str(port)
    env["COBOX_VOLUME_DATA"] = str(vol)
    proc = subprocess.Popen(
        [sys.executable, str(DECLARATIVE_STARTER / "server.py")],
        cwd=str(DECLARATIVE_STARTER),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=1) as resp:
                    health = json.loads(resp.read().decode("utf-8"))
                    assert health["status"] == "ok"
                    break
            except OSError:
                time.sleep(0.05)
        else:
            pytest.fail("declarative-starter server did not answer /healthz")

        with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as resp:
            root_body = json.loads(resp.read().decode("utf-8"))
            assert "/healthz" in root_body["routes"]

        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/notes",
            data=json.dumps({"text": "hello cobox"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=2) as resp:
            assert resp.status == 201
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/notes", timeout=2) as resp:
            assert json.loads(resp.read().decode("utf-8"))["notes"] == ["hello cobox"]
    finally:
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=10)
    assert rc == 0


def test_demo_script_parses_and_sandbox_initializes_isolated_repo(
    tmp_path: Path, monkeypatch
) -> None:
    demo_path = SEARCH_LAB / "demo.py"
    ast.parse(demo_path.read_text(encoding="utf-8"), filename=str(demo_path))

    help_res = subprocess.run(
        [sys.executable, str(demo_path), "--help"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert help_res.returncode == 0
    assert "--step" in help_res.stdout
    assert "--no-shared-admission" in help_res.stdout

    spec = importlib.util.spec_from_file_location("search_lab_demo", demo_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    # Never invoke real systemctl --user from unit tests.
    monkeypatch.setattr(mod.Sandbox, "_units_for_daemon_id", lambda self, _cid: [])
    monkeypatch.setattr(mod.Sandbox, "_stop_sandbox_units", lambda self: None)

    sandbox_root = tmp_path / "sbx"
    sbx = mod.Sandbox(sandbox_root, keep=False, no_shared_admission=True)
    try:
        assert sbx.shared_cobox_url is None
        sbx.root.mkdir(parents=True, exist_ok=True)
        sbx.bin_dir.mkdir(exist_ok=True)
        sbx.state_dir.mkdir(exist_ok=True)
        sbx._init_disposable_git_repo()
        assert (sbx.repo_dir / "cobox.yaml").is_file()
        assert (sbx.origin_dir / "HEAD").is_file()
        # origin/main exists so cobox revision resolution works offline.
        ref = subprocess.run(
            ["git", "-C", str(sbx.repo_dir), "rev-parse", "--verify", "refs/remotes/origin/main"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        assert len(ref) == 40
    finally:
        sbx.cleanup()
    assert not sandbox_root.exists()


def test_search_lab_sandbox_starts_isolated_daemon_and_serves_api(
    tmp_path: Path, monkeypatch
) -> None:
    demo_path = SEARCH_LAB / "demo.py"
    spec = importlib.util.spec_from_file_location("search_lab_demo_daemon", demo_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    # Never invoke real systemctl --user from unit tests.
    monkeypatch.setattr(mod.Sandbox, "_units_for_daemon_id", lambda self, _cid: [])
    monkeypatch.setattr(mod.Sandbox, "_stop_sandbox_units", lambda self: None)

    sandbox_root = tmp_path / "sbx-live"
    sbx = mod.Sandbox(sandbox_root, keep=False, no_shared_admission=True)
    try:
        sbx.setup()
        version = mod._http_get_json(f"{sbx.url}/api/version")
        assert version["daemon_id"] == sbx.daemon_id

        status_res = sbx.run_cobox(["status", "--json"], echo=False, print_output=False)
        status = json.loads(status_res.stdout)
        assert "ceilings" in status
        assert status["daemon_id"] == sbx.daemon_id
    finally:
        sbx.cleanup()
    assert not sandbox_root.exists()


def test_examples_and_onboarding_skill_stay_application_generic() -> None:
    forbidden = ("/home/", "/users/", "tailscale", "tilt")
    targets = [
        *sorted((ROOT / "examples").rglob("*")),
        ONBOARDING_SKILL,
    ]
    checked = 0
    for path in targets:
        if not path.is_file() or "__pycache__" in path.parts:
            continue
        checked += 1
        lower = path.read_text(encoding="utf-8").lower()
        for word in forbidden:
            assert word not in lower, f"forbidden term {word!r} found in {path}"
    assert checked >= 11
