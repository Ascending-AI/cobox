#!/usr/bin/env python3
"""One-command isolated sandbox & 3-beat cobox walkthrough ('search-lab').

Demonstrates cobox's core pillars with ZERO Docker, ZERO Kubernetes, and ZERO
cloud credentials:
  Beat 1: Capacity-gated admission (`cobox doctor`, `cobox status`, parallel `cobox run`)
  Beat 2: Warm cache sharing & lease protection (`cobox app add/verify`, share, pause refusal)
  Beat 3: Stateful volume fixtures, instant clone, corpus drift refusal & clean teardown

Safety:
  - Never reads or modifies ~/.config/cobox/config.toml or ~/.local/state/cobox.
  - Never touches shared cobox.service or cobox.socket.
  - Runs an isolated daemon on 127.0.0.1:<ephemeral-port> with a collision-checked
    daemon_id, its own state_dir and lock file, and pressure_relief=false.
  - Attaches to a running shared box daemon (default http://127.0.0.1:8770) for
    shared admission and port reservation when reachable; falls back to standalone
    mode when no shared daemon answers or --no-shared-admission is passed.
  - Tears down all deployments, fixtures, ownership-verified sandbox units, daemon
    process, and temp directory cleanly on exit, Ctrl-C, SIGTERM, or SIGHUP.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shlex
import shutil
import signal
import socket
import string
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import suppress
from pathlib import Path
from typing import Any

EXAMPLE_DIR = Path(__file__).resolve().parent
APP_FILES = ("cobox.yaml", "adapter.py", "app.py", "corpus.jsonl")
DEFAULT_SHARED_COBOX_URL = "http://127.0.0.1:8770"


class DemoError(RuntimeError):
    """User-facing failure in the walkthrough printed without a raw traceback."""


class _SignalExit(SystemExit):
    """Raised by SIGTERM/SIGHUP handlers so finally blocks always run cleanup."""


def _banner(title: str) -> None:
    line = "=" * 76
    print(f"\n{line}\n  {title}\n{line}", flush=True)


def _step_pause(enabled: bool, label: str) -> None:
    if not enabled:
        return
    with suppress(EOFError):
        input(f"\n[step] Press Enter to continue to {label} (Ctrl-C to exit and clean up)... ")


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _systemd_user_available() -> tuple[bool, str]:
    systemctl = shutil.which("systemctl")
    if not systemctl:
        return False, "systemctl not found on PATH"
    res = subprocess.run(
        [systemctl, "--user", "is-system-running"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=5,
    )
    state = res.stdout.strip()
    if state in {"running", "degraded", "starting", "initializing", "maintenance"}:
        return True, state
    detail = res.stderr.strip() or state or f"exit {res.returncode}"
    return False, detail


def _probe_shared_daemon(url: str, *, own_port: int) -> tuple[str | None, str]:
    """Attach to a running shared daemon when reachable; otherwise fall back cleanly."""
    cleaned = url.rstrip("/")
    parsed = urllib.parse.urlsplit(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        return None, f"invalid shared daemon URL {url!r}; running standalone"
    shared_port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if shared_port == own_port and parsed.hostname in {"127.0.0.1", "localhost"}:
        return None, "shared daemon URL matches sandbox port; running standalone"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(f"{cleaned}/api/version", timeout=2.0) as resp:
            if resp.status == 200:
                info = json.loads(resp.read().decode("utf-8"))
                owner = info.get("daemon_id", "box")
                return cleaned, f"shared admission attached to {cleaned} (daemon_id={owner})"
    except (OSError, urllib.error.URLError, ValueError):
        pass
    return None, f"no shared daemon answered at {cleaned}; running standalone"


def _format_cmd(argv: list[str], display_map: dict[str, str]) -> str:
    rendered: list[str] = []
    for token in argv:
        out = token
        for raw, alias in display_map.items():
            out = out.replace(raw, alias)
        rendered.append(out)
    return shlex.join(rendered)


class Sandbox:
    """Self-contained isolated cobox sandbox with ownership-checked cleanup."""

    def __init__(
        self,
        root: Path,
        *,
        keep: bool = False,
        shared_cobox_url: str | None = DEFAULT_SHARED_COBOX_URL,
        no_shared_admission: bool = False,
    ) -> None:
        self.root = root.resolve()
        self.keep = keep
        self.port = _pick_free_port()
        self.daemon_id = self._pick_unique_daemon_id()
        self.url = f"http://127.0.0.1:{self.port}"
        if no_shared_admission or not shared_cobox_url:
            self.shared_cobox_url = None
            self.shared_admission_note = "disabled (--no-shared-admission)"
        else:
            self.shared_cobox_url, self.shared_admission_note = _probe_shared_daemon(
                shared_cobox_url, own_port=self.port
            )

        self.config_path = self.root / "config.toml"
        self.state_dir = self.root / "state"
        self.origin_dir = self.root / "origin.git"
        self.repo_dir = self.root / "search-lab"
        self.bin_dir = self.root / "bin"
        self.lock_path = self.root / "daemon.lock"
        self.daemon_log_path = self.root / "daemon.log"
        self.daemon_proc: subprocess.Popen[bytes] | None = None
        self.daemon_log_handle: Any = None
        self._cleaned_up = False

        self.env = os.environ.copy()
        self.env.pop("KUBECONFIG", None)
        self.env["COBOX_CONFIG"] = str(self.config_path)
        self.env["COBOX_URL"] = self.url
        self.env["PATH"] = f"{self.bin_dir}:{self.env.get('PATH', '')}"

        self.display_map = {
            str(self.config_path): "$COBOX_CONFIG",
            str(self.repo_dir): "$REPO",
            str(self.root): "$SANDBOX",
        }

    def _units_for_daemon_id(self, candidate: str) -> list[str]:
        systemctl = shutil.which("systemctl")
        if not systemctl:
            return []
        prefix = f"cobox-{candidate}-"
        try:
            listed = subprocess.run(
                [
                    systemctl,
                    "--user",
                    "list-units",
                    "--all",
                    "--no-legend",
                    "--no-pager",
                    "--plain",
                    f"{prefix}*",
                ],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=5,
            )
        except (OSError, subprocess.SubprocessError):
            return []
        if listed.returncode != 0:
            return []
        return [
            line.split()[0]
            for line in listed.stdout.splitlines()
            if line.strip() and line.split()[0].startswith(prefix)
        ]

    def _pick_unique_daemon_id(self) -> str:
        alphabet = string.ascii_lowercase + string.digits
        for _ in range(20):
            candidate = "d" + "".join(secrets.choice(alphabet) for _ in range(3))
            if not self._units_for_daemon_id(candidate):
                return candidate
        raise DemoError(
            "could not allocate an unused sandbox daemon_id without colliding with existing "
            "systemd units; next: inspect `systemctl --user list-units 'cobox-d*'`"
        )

    def _unit_belongs_to_sandbox(self, unit: str) -> bool:
        """Verify ADR 0008 ownership evidence before ever stopping a fallback unit."""
        systemctl = shutil.which("systemctl")
        if not systemctl:
            return False
        try:
            res = subprocess.run(
                [
                    systemctl,
                    "--user",
                    "show",
                    unit,
                    "-p",
                    "WorkingDirectory",
                    "-p",
                    "Environment",
                    "-p",
                    "StandardOutput",
                    "-p",
                    "StandardError",
                ],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=5,
            )
        except (OSError, subprocess.SubprocessError):
            return False
        if res.returncode != 0:
            return False
        props: dict[str, str] = {}
        for line in res.stdout.splitlines():
            if "=" in line:
                key, value = line.split("=", 1)
                props[key] = value
        env_tokens = set(shlex.split(props.get("Environment", "")))
        if f"COBOX_DAEMON_ID={self.daemon_id}" not in env_tokens:
            return False
        root_str = str(self.root)
        # Require explicit sandbox root match in working directory, config env, or log path.
        return any(
            root_str in field
            for field in (
                props.get("WorkingDirectory", ""),
                props.get("Environment", ""),
                props.get("StandardOutput", ""),
                props.get("StandardError", ""),
            )
        )

    def setup(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        self.bin_dir.mkdir(exist_ok=True)
        self.state_dir.mkdir(exist_ok=True)

        # Wrapper ensures child jobs calling `cobox` on PATH stay strictly inside this sandbox.
        cobox_bin = Path(sys.executable).with_name("cobox")
        if cobox_bin.is_file():
            exec_cmd = f'{shlex.quote(str(cobox_bin))} "$@"'
        else:
            entry_code = (
                "import sys\n"
                "from cobox.cli import entrypoint\n"
                'sys.argv[0] = "cobox"\n'
                "raise SystemExit(entrypoint())\n"
            )
            exec_cmd = f'{shlex.quote(sys.executable)} -c {shlex.quote(entry_code)} "$@"'
        cobox_wrapper = self.bin_dir / "cobox"
        cobox_wrapper.write_text(
            "#!/bin/sh\n"
            f"exec env COBOX_CONFIG={shlex.quote(str(self.config_path))} "
            f"COBOX_URL={shlex.quote(self.url)} "
            f"{exec_cmd}\n",
            encoding="utf-8",
        )
        cobox_wrapper.chmod(0o700)

        self._init_disposable_git_repo()
        self._init_config()
        self._start_daemon()

    def _git(self, cwd: Path, *args: str) -> str:
        res = subprocess.run(
            ["git", "-C", str(cwd), *args],
            check=True,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
        )
        return res.stdout.strip()

    def _init_disposable_git_repo(self) -> None:
        subprocess.run(
            ["git", "init", "--bare", "-q", "-b", "main", str(self.origin_dir)],
            check=True,
            stdin=subprocess.DEVNULL,
        )
        self.repo_dir.mkdir(parents=True, exist_ok=True)
        for name in APP_FILES:
            shutil.copy2(EXAMPLE_DIR / name, self.repo_dir / name)
        self._git(self.repo_dir, "init", "-q", "-b", "main")
        self._git(self.repo_dir, "config", "user.name", "cobox Demo")
        self._git(self.repo_dir, "config", "user.email", "demo@example.invalid")
        self._git(self.repo_dir, "add", ".")
        self._git(self.repo_dir, "commit", "-qm", "Initial search-lab corpus (60 docs)")
        self._git(self.repo_dir, "remote", "add", "origin", str(self.origin_dir))
        self._git(self.repo_dir, "push", "-q", "-u", "origin", "main")
        self._git(self.repo_dir, "remote", "set-head", "origin", "main")

    def _init_config(self) -> None:
        # Generate a real starter config via `cobox init`, then pin isolated sandbox keys.
        self.run_cobox(["init", "--config", str(self.config_path)], check=True)
        sandbox_overrides = (
            "\n# Isolated sandbox overrides (never touches ~/.config/cobox or cobox.service)\n"
            f"daemon_id = {json.dumps(self.daemon_id)}\n"
            f"state_dir = {json.dumps(str(self.state_dir))}\n"
            f"bind = {json.dumps(f'127.0.0.1:{self.port}')}\n"
            "kubernetes = false\n"
            "pressure_relief = false\n"
            "auto_update = false\n"
            "\n[storage]\n"
            'fallback = "warn"\n'
        )
        existing = self.config_path.read_text(encoding="utf-8")
        self.config_path.write_text(existing + sandbox_overrides, encoding="utf-8")

    def _stop_daemon(self) -> None:
        if self.daemon_proc is not None and self.daemon_proc.poll() is None:
            try:
                os.killpg(self.daemon_proc.pid, signal.SIGTERM)
                self.daemon_proc.wait(timeout=10)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                try:
                    os.killpg(self.daemon_proc.pid, signal.SIGKILL)
                    self.daemon_proc.wait(timeout=5)
                except (ProcessLookupError, subprocess.TimeoutExpired):
                    pass
        self.daemon_proc = None
        if self.daemon_log_handle is not None:
            self.daemon_log_handle.close()
            self.daemon_log_handle = None

    def restart_daemon(self) -> None:
        """Restart the isolated sandbox daemon so newly registered [apps.*] entries load."""
        self._stop_daemon()
        self._start_daemon()

    def _start_daemon(self) -> None:
        serve_code = (
            "from pathlib import Path\n"
            "from cobox.daemon import serve\n"
            f"serve(test_lock_path=Path({str(self.lock_path)!r}), "
            f"shared_cobox_url={self.shared_cobox_url!r})\n"
        )
        self.daemon_log_handle = self.daemon_log_path.open("ab")
        self.daemon_proc = subprocess.Popen(
            [sys.executable, "-c", serve_code],
            env=self.env,
            stdin=subprocess.DEVNULL,
            stdout=self.daemon_log_handle,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            if self.daemon_proc.poll() is not None:
                log_tail = self.daemon_log_path.read_text(encoding="utf-8", errors="replace")[
                    -1200:
                ]
                raise DemoError(
                    f"isolated daemon exited early ({self.daemon_proc.returncode}): "
                    f"{log_tail.strip().splitlines()[-1] if log_tail.strip() else 'no log output'}"
                )
            try:
                with opener.open(f"{self.url}/api/version", timeout=1.0) as resp:
                    if resp.status == 200:
                        return
            except (OSError, urllib.error.URLError):
                time.sleep(0.15)
        raise DemoError(f"isolated daemon did not become ready at {self.url}/api/version")

    def run_cobox(
        self,
        args: list[str],
        *,
        check: bool = True,
        echo: bool = True,
        print_output: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        argv = ["cobox", *args]
        if echo:
            print(f"\n$ {_format_cmd(argv, self.display_map)}", flush=True)
        res = subprocess.run(
            [str(self.bin_dir / "cobox"), *args],
            env=self.env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
        )
        if print_output:
            if res.stdout.strip():
                print(res.stdout.rstrip(), flush=True)
            if res.stderr.strip():
                print(res.stderr.rstrip(), flush=True)
        if check and res.returncode != 0:
            summary = (res.stderr.strip() or res.stdout.strip() or "no output").splitlines()[0]
            raise DemoError(
                f"command failed (exit {res.returncode}): "
                f"{_format_cmd(argv, self.display_map)} — {summary}"
            )
        return res

    def _stop_sandbox_units(self) -> None:
        """Stop only lingering systemd user units proven to belong to this sandbox root."""
        systemctl = shutil.which("systemctl")
        if not systemctl:
            return
        owned = [
            unit
            for unit in self._units_for_daemon_id(self.daemon_id)
            if self._unit_belongs_to_sandbox(unit)
        ]
        if owned:
            subprocess.run(
                [systemctl, "--user", "stop", *owned],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=30,
            )

    def cleanup(self) -> None:
        if self._cleaned_up:
            return
        self._cleaned_up = True
        # 1. Best-effort graceful release/destroy through the isolated daemon API.
        if self.daemon_proc is not None and self.daemon_proc.poll() is None:
            try:
                ls = self.run_cobox(["ls", "--json"], check=False, echo=False, print_output=False)
                if ls.returncode == 0 and ls.stdout.strip():
                    for dep in json.loads(ls.stdout):
                        if dep.get("state") == "gone":
                            continue
                        inst = dep["instance"]
                        for lease in dep.get("leases") or []:
                            self.run_cobox(
                                ["release", "--instance", inst, "--owner", lease["owner"], "--all"],
                                check=False,
                                echo=False,
                                print_output=False,
                            )
                        self.run_cobox(
                            ["destroy", inst], check=False, echo=False, print_output=False
                        )
                fx_ls = self.run_cobox(
                    ["fixture", "ls", "--json"], check=False, echo=False, print_output=False
                )
                if fx_ls.returncode == 0 and fx_ls.stdout.strip():
                    for fx in json.loads(fx_ls.stdout):
                        self.run_cobox(
                            ["fixture", "rm", fx["id"]], check=False, echo=False, print_output=False
                        )
            except Exception:
                pass

            # 2. Stop isolated daemon cleanly (releases any shared admission claims).
            self._stop_daemon()

        # 3. Ownership-verified fallback cleanup for any lingering sandbox units.
        self._stop_sandbox_units()

        # 4. Remove temporary sandbox root unless --keep-sandbox was requested.
        if not self.keep and self.root.exists():
            shutil.rmtree(self.root, ignore_errors=True)


def _http_get_json(url: str) -> dict[str, Any]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(url, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _combined_output(res: subprocess.CompletedProcess[str]) -> str:
    return f"{res.stdout}\n{res.stderr}".strip()


def run_walkthrough(
    *,
    step: bool = False,
    keep_sandbox: bool = False,
    sandbox_root: Path | None = None,
    shared_cobox_url: str | None = DEFAULT_SHARED_COBOX_URL,
    no_shared_admission: bool = False,
) -> int:
    ok, detail = _systemd_user_available()
    if not ok:
        raise DemoError(
            f"search-lab demo requires systemd --user for job units (got: {detail}); "
            "next: run inside a Linux user session with systemd --user active"
        )

    root = sandbox_root or Path(tempfile.mkdtemp(prefix="cobox-search-lab-"))
    sandbox = Sandbox(
        root,
        keep=keep_sandbox,
        shared_cobox_url=shared_cobox_url,
        no_shared_admission=no_shared_admission,
    )

    prev_sigterm = signal.getsignal(signal.SIGTERM)
    prev_sighup = signal.getsignal(signal.SIGHUP)

    def _handle_term(signum: int, _frame: object) -> None:
        raise _SignalExit(128 + signum)

    signal.signal(signal.SIGTERM, _handle_term)
    signal.signal(signal.SIGHUP, _handle_term)

    try:
        _banner("Setup: Isolated Sandbox (Zero Docker, Zero K8s, Zero Host Config Mutations)")
        print(
            f"Sandbox root     : {sandbox.root}\n"
            f"Daemon ID        : {sandbox.daemon_id} (isolated; shared cobox.service untouched)\n"
            f"Daemon URL       : {sandbox.url} (pressure_relief=false)\n"
            f"Shared admission : {sandbox.shared_admission_note}\n"
            f"Sample repo      : {sandbox.repo_dir} (60-doc SQLite FTS5 search app)"
        )
        sandbox.setup()

        # ------------------------------------------------------------------
        # Beat 1: Capacity-Gated Admission (zero apps configured yet!)
        # ------------------------------------------------------------------
        _step_pause(step, "Beat 1 (Capacity-Gated Admission)")
        _banner("Beat 1 — Capacity-Gated Admission (Zero Apps Required)")

        sandbox.run_cobox(["doctor", "--config", str(sandbox.config_path)], check=False)
        print(
            "\n[note] `[warn]` lines for non-CoW ext4 storage or Docker bridge pools are "
            "expected in this zero-setup sandbox; Beat 3 runs cleanly without Docker or sudo.",
            flush=True,
        )
        sandbox.run_cobox(["status"])

        print("\nAdmitting two parallel jobs (agent-a & agent-b) within measured host capacity:")
        cmd_a = [
            str(sandbox.bin_dir / "cobox"),
            "run",
            "--class",
            "other",
            "--owner",
            "agent-a",
            "--",
            sys.executable,
            "-c",
            (
                "import time; "
                "print('agent-a: admitted on measured headroom', flush=True); "
                "time.sleep(0.4)"
            ),
        ]
        cmd_b = [
            str(sandbox.bin_dir / "cobox"),
            "run",
            "--class",
            "other",
            "--owner",
            "agent-b",
            "--",
            sys.executable,
            "-c",
            (
                "import time; "
                "print('agent-b: admitted on measured headroom', flush=True); "
                "time.sleep(0.4)"
            ),
        ]
        print(
            '\n$ cobox run --class other --owner agent-a -- python3 -c "..." &\n'
            '$ cobox run --class other --owner agent-b -- python3 -c "..." &\n'
            "$ wait",
            flush=True,
        )
        p_a = subprocess.Popen(
            cmd_a, env=sandbox.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        p_b = subprocess.Popen(
            cmd_b, env=sandbox.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        out_a, _ = p_a.communicate(timeout=60)
        out_b, _ = p_b.communicate(timeout=60)
        if out_a.strip():
            print(out_a.rstrip())
        if out_b.strip():
            print(out_b.rstrip())
        if p_a.returncode != 0 or p_b.returncode != 0:
            raise DemoError(
                f"Beat 1 parallel cobox run failed (rc_a={p_a.returncode}, rc_b={p_b.returncode})"
            )

        sandbox.run_cobox(["jobs"])

        # ------------------------------------------------------------------
        # Beat 2: Warm Cache Sharing & Lease Protection
        # ------------------------------------------------------------------
        _step_pause(step, "Beat 2 (Warm Cache Sharing & Lease Protection)")
        _banner("Beat 2 — Warm Cache Sharing & Lease Protection")

        sandbox.run_cobox(
            ["app", "add", str(sandbox.repo_dir), "--config", str(sandbox.config_path)]
        )
        sandbox.run_cobox(["app", "verify", "search-lab", "--config", str(sandbox.config_path)])
        print("\n[sandbox] restarting isolated daemon to load [apps.search-lab]...", flush=True)
        sandbox.restart_daemon()

        sandbox.run_cobox(
            [
                "deploy",
                "--rev",
                "HEAD",
                "--instance",
                "lab",
                "--fork",
                "--source",
                str(sandbox.repo_dir),
                "--owner",
                "agent-a",
                "--ttl",
                "15m",
            ]
        )
        deps = json.loads(
            sandbox.run_cobox(["ls", "--json"], echo=False, print_output=False).stdout
        )
        live = [d for d in deps if d.get("state") == "ready"]
        if not live:
            raise DemoError("Beat 2 expected a ready deployment after agent-a cold deploy")
        instance_a = live[0]["instance"]
        url_a = live[0]["base_url"]
        print(
            f"[receipt] agent-a cold deploy ready -> instance={instance_a}, url={url_a}",
            flush=True,
        )

        # Second agent asks for the same revision -> instant warm share, zero rebuild!
        t0 = time.monotonic()
        sandbox.run_cobox(
            [
                "deploy",
                "--rev",
                "HEAD",
                "--fork",
                "--source",
                str(sandbox.repo_dir),
                "--owner",
                "agent-b",
                "--ttl",
                "15m",
            ]
        )
        share_ms = round((time.monotonic() - t0) * 1000)
        deps_after = json.loads(
            sandbox.run_cobox(["ls", "--json"], echo=False, print_output=False).stdout
        )
        dep_a_now = next((d for d in deps_after if d["instance"] == instance_a), None)
        active_owners = sorted(
            lease["owner"]
            for lease in ((dep_a_now or {}).get("leases") or [])
            if lease.get("status") == "active"
        )
        if active_owners != ["agent-a", "agent-b"]:
            raise DemoError(
                f"Beat 2 expected warm share with leases [agent-a, agent-b] on {instance_a}, "
                f"got {active_owners}"
            )
        print(
            f"[receipt] agent-b warm share -> reused {instance_a} in {share_ms}ms "
            f"(2 active leases: {', '.join(active_owners)}; zero rebuild)",
            flush=True,
        )

        sandbox.run_cobox(["ls"])

        # Provoked refusal: try pausing a deployment while two agents hold live leases.
        print("\nProvoking lease-protection guardrail (attempting pause while leased):")
        refused = sandbox.run_cobox(["pause", instance_a], check=False)
        refused_text = _combined_output(refused)
        if refused.returncode == 0 or "held by live lease" not in refused_text:
            raise DemoError(
                f"Beat 2 expected pause refusal mentioning 'held by live lease' "
                f"(exit={refused.returncode}, output={refused_text!r})"
            )
        print(f"[receipt] pause refused while leased (exit {refused.returncode})", flush=True)

        # Clean up Beat 2 deployment after releasing both owners' leases.
        sandbox.run_cobox(["release", "--instance", instance_a, "--owner", "agent-a", "--all"])
        sandbox.run_cobox(["release", "--instance", instance_a, "--owner", "agent-b", "--all"])
        sandbox.run_cobox(["destroy", instance_a])

        # ------------------------------------------------------------------
        # Beat 3: Stateful Volume Fixture Reuse, Drift Refusal & Protection
        # ------------------------------------------------------------------
        _step_pause(step, "Beat 3 (Stateful Volume Fixtures & Drift Guardrail)")
        _banner("Beat 3 — Stateful Volume Fixture Reuse, Drift Refusal & Protection")

        sandbox.run_cobox(
            [
                "fixture",
                "build",
                "--recipe",
                "corpus-smoke",
                "--rev",
                "HEAD",
                "--source",
                str(sandbox.repo_dir),
                "--owner",
                "agent-a",
            ]
        )
        fx_ls_res = sandbox.run_cobox(["fixture", "ls", "--json"], echo=False, print_output=False)
        fixtures = json.loads(fx_ls_res.stdout)
        if not fixtures:
            raise DemoError("Beat 3 expected a fixture row after `cobox fixture build`")
        fixture_id = fixtures[0]["id"]

        print(f"\nWaiting for admitted ingest job to finish building {fixture_id}...", flush=True)
        deadline = time.monotonic() + 90.0
        fx_state = "building"
        fx_detail: dict[str, Any] = {}
        while time.monotonic() < deadline:
            show_res = sandbox.run_cobox(
                ["fixture", "show", fixture_id, "--json"], echo=False, print_output=False
            )
            fx_detail = json.loads(show_res.stdout)
            fx_state = fx_detail.get("state", "unknown")
            if fx_state != "building":
                break
            time.sleep(0.5)
        if fx_state != "ready":
            notes = fx_detail.get("notes") or "no failure notes recorded"
            raise DemoError(f"Beat 3 fixture {fixture_id} ended in state={fx_state}: {notes}")

        sandbox.run_cobox(["fixture", "ls"])

        # Instant clone: deploy with --recipe corpus-smoke -> zero re-ingestion!
        t_clone = time.monotonic()
        sandbox.run_cobox(
            [
                "deploy",
                "--rev",
                "HEAD",
                "--recipe",
                "corpus-smoke",
                "--fork",
                "--source",
                str(sandbox.repo_dir),
                "--owner",
                "agent-b",
                "--ttl",
                "15m",
            ]
        )
        clone_s = round(time.monotonic() - t_clone, 2)
        deps_fx = json.loads(
            sandbox.run_cobox(["ls", "--json"], echo=False, print_output=False).stdout
        )
        live_fx = [d for d in deps_fx if d.get("state") == "ready"]
        if not live_fx:
            raise DemoError("Beat 3 expected a ready deployment after fixture attach")
        fx_instance = live_fx[0]["instance"]
        fx_url = live_fx[0]["base_url"]
        print(
            f"[receipt] fixture attached -> instance={fx_instance}, fixture={fixture_id}, "
            f"elapsed={clone_s}s (zero re-ingestion)",
            flush=True,
        )

        # Immediately query GET /search?q=consensus without re-ingesting!
        search_url = f"{fx_url}/search?q=consensus"
        print(f"\n$ curl -s {search_url}", flush=True)
        search_resp = _http_get_json(search_url)
        print(json.dumps(search_resp, indent=2), flush=True)
        if search_resp.get("indexed_docs") != 60 or search_resp.get("count", 0) < 1:
            raise DemoError(
                f"Beat 3 expected 60 indexed docs and >=1 search hit, got "
                f"indexed_docs={search_resp.get('indexed_docs')} count={search_resp.get('count')}"
            )

        # Provoke corpus drift: add a 61st document, commit + push, and request the recipe.
        print("\nProvoking inputs_changed guardrail (adding doc-061 to corpus.jsonl):")
        new_doc = {
            "id": "doc-061",
            "title": "Immutable Input Digest Guardrails",
            "topic": "testing",
            "body": (
                "Modifying a corpus file changes its SHA-256 input digest so cobox "
                "refuses stale fixture reuse."
            ),
        }
        with (sandbox.repo_dir / "corpus.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(new_doc) + "\n")
        sandbox._git(sandbox.repo_dir, "add", "corpus.jsonl")
        sandbox._git(sandbox.repo_dir, "commit", "-qm", "Add doc-061 to corpus.jsonl")
        sandbox._git(sandbox.repo_dir, "push", "-q", "origin", "main")

        drift_refused = sandbox.run_cobox(
            [
                "deploy",
                "--rev",
                "HEAD",
                "--recipe",
                "corpus-smoke",
                "--fork",
                "--source",
                str(sandbox.repo_dir),
                "--owner",
                "agent-c",
                "--dry-run",
            ],
            check=False,
        )
        drift_text = _combined_output(drift_refused)
        if (
            drift_refused.returncode != 3
            or "inputs_changed" not in drift_text
            or "corpus.jsonl (60 documents)" not in drift_text
            or "corpus.jsonl (61 documents)" not in drift_text
        ):
            raise DemoError(
                f"Beat 3 expected exit 3 with inputs_changed (60 vs 61 docs), "
                f"got exit={drift_refused.returncode}"
            )
        print("[receipt] stale fixture reuse blocked with exit 3 (inputs_changed)", flush=True)

        # Provoke fixture protection: refuse removing a fixture still referenced by a deployment.
        print("\nProvoking fixture-protection guardrail (removing fixture while still attached):")
        fx_refused = sandbox.run_cobox(["fixture", "rm", fixture_id], check=False)
        fx_refused_text = _combined_output(fx_refused)
        if fx_refused.returncode == 0 or "referenced by deployments" not in fx_refused_text:
            raise DemoError(
                f"Beat 3 expected fixture rm refusal mentioning 'referenced by deployments' "
                f"(exit={fx_refused.returncode}, output={fx_refused_text!r})"
            )
        print(
            f"[receipt] fixture rm refused while referenced (exit {fx_refused.returncode})",
            flush=True,
        )

        # Clean teardown of Beat 3 resources.
        sandbox.run_cobox(["release", "--instance", fx_instance, "--owner", "agent-b", "--all"])
        sandbox.run_cobox(["destroy", fx_instance])
        sandbox.run_cobox(["fixture", "rm", fixture_id])

        _banner("Done — All 3 Beats Verified, Zero Residue Left Behind")
        return 0
    finally:
        sandbox.cleanup()
        signal.signal(signal.SIGTERM, prev_sigterm)
        signal.signal(signal.SIGHUP, prev_sighup)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--step",
        action="store_true",
        help="pause between beats for an interactive walkthrough",
    )
    parser.add_argument(
        "--keep-sandbox",
        action="store_true",
        help="keep the temporary sandbox directory after stopping the isolated daemon",
    )
    parser.add_argument(
        "--sandbox-root",
        type=Path,
        default=None,
        help="optional directory for the isolated sandbox (defaults to a fresh temp dir)",
    )
    parser.add_argument(
        "--shared-cobox-url",
        dest="shared_cobox_url",
        default=os.environ.get("COBOX_SHARED_URL") or DEFAULT_SHARED_COBOX_URL,
        help="shared cobox daemon URL for coordinated admission when reachable",
    )
    parser.add_argument(
        "--no-shared-admission",
        action="store_true",
        help="run the isolated sandbox daemon without attaching to a shared box daemon",
    )
    args = parser.parse_args(argv)
    try:
        return run_walkthrough(
            step=args.step,
            keep_sandbox=args.keep_sandbox,
            sandbox_root=args.sandbox_root,
            shared_cobox_url=args.shared_cobox_url,
            no_shared_admission=args.no_shared_admission,
        )
    except KeyboardInterrupt:
        print("\nInterrupted; isolated sandbox cleaned up.", file=sys.stderr)
        return 130
    except _SignalExit as exc:
        print("\nTerminated by signal; isolated sandbox cleaned up.", file=sys.stderr)
        return int(exc.code) if isinstance(exc.code, int) else 143
    except DemoError as error:
        print(f"\nsearch-lab demo failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
