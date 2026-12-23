"""Black-box conformance tests for built-in git-worktree forks and the external fork-tool contract.

Never imports `cobox`. Exercises only the CLI, HTTP API, Git worktrees, and external tool CLI.
"""

from __future__ import annotations

import json
import signal
import sqlite3
import subprocess
import time
from contextlib import closing
from pathlib import Path

import httpx
import pytest


def _git_dir(checkout: Path) -> Path:
    return Path(
        subprocess.check_output(
            ["git", "-C", str(checkout), "rev-parse", "--absolute-git-dir"], text=True
        ).strip()
    )


def _write_custom_fork_tool(
    path: Path,
    repo: Path,
    forks_root: Path,
    control: Path,
    *,
    stamp_name: str = "cobox-owner.json",
) -> None:
    """An external fork tool implementing the generic stamped fork-tool contract."""
    path.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, shutil, signal, subprocess, sys\n"
        "from pathlib import Path\n"
        f"repo = Path({str(repo)!r})\n"
        f"root = Path({str(forks_root)!r})\n"
        f"control = Path({str(control)!r})\n"
        f"stamp_name = {stamp_name!r}\n"
        "args = sys.argv[1:]\n"
        "if args == ['help']:\n"
        "    print('fork --stamp TEXT APP INSTANCE; ls --json APP; rm APP INSTANCE; preflight')\n"
        "    sys.exit(0)\n"
        "if args[:1] == ['preflight']:\n"
        "    if (control / 'preflight-fail').exists():\n"
        "        print('missing custom prerequisite', file=sys.stderr)\n"
        "        sys.exit(1)\n"
        "    sys.exit(0)\n"
        "if args[:2] == ['ls', '--json'] and len(args) == 3:\n"
        "    app = args[2]\n"
        "    app_dir = root / app\n"
        "    rows = []\n"
        "    if app_dir.is_dir():\n"
        "        for p in sorted(app_dir.iterdir()):\n"
        "            if not p.is_dir(): continue\n"
        "            gd = Path(subprocess.check_output(\n"
        "                ['git', '-C', str(p), 'rev-parse', '--absolute-git-dir'], text=True\n"
        "            ).strip())\n"
        "            f = gd / stamp_name\n"
        "            rows.append(dict(repo=app, name=p.name, path=str(p), kind='clone',\n"
        "                             stamp=f.read_text() if f.exists() else None, error=None))\n"
        "    print(json.dumps(dict(forks=rows)))\n"
        "    sys.exit(0)\n"
        "if args[:2] == ['fork', '--stamp'] and len(args) == 5:\n"
        "    stamp, app, instance = args[2], args[3], args[4]\n"
        "    if app != 'fakeapp':\n"
        "        sys.exit(1)\n"
        "    dest = root / app / instance\n"
        "    dest.parent.mkdir(parents=True, exist_ok=True)\n"
        "    subprocess.run(['git', 'clone', '--quiet', str(repo), str(dest)], check=True)\n"
        "    gd = Path(subprocess.check_output(\n"
        "        ['git', '-C', str(dest), 'rev-parse', '--absolute-git-dir'], text=True\n"
        "    ).strip())\n"
        "    tmp = gd / ('.' + stamp_name + '.tmp')\n"
        "    tmp.write_text(stamp)\n"
        "    os.replace(tmp, gd / stamp_name)\n"
        "    print(dest, flush=True)\n"
        "    if (control / 'kill-after-fork').exists():\n"
        "        os.kill(os.getppid(), signal.SIGKILL)\n"
        "    sys.exit(0)\n"
        "if args[:1] == ['rm'] and len(args) == 3:\n"
        "    shutil.rmtree(root / args[1] / args[2])\n"
        "    sys.exit(0)\n"
        "sys.exit(2)\n"
    )
    path.chmod(0o755)


def test_builtin_git_worktree_deploy_stamp_destroy_and_custom_forks_dir(daemon_factory, tmp_path):
    custom_forks = tmp_path / "custom-forks"
    with daemon_factory(name="worktree-default", fork_tool=None, forks_dir=custom_forks) as cobox:
        # Confirm no external forktool shim is installed in the sandbox.
        assert not (cobox.root / "bin/forktool").exists()

        response = cobox.request(
            "POST",
            "/api/deployments",
            status=201,
            json=dict(
                rev=cobox.revision,
                instance="cf-wt",
                owner="contract",
                ttl="10m",
                fork=True,
                source=str(cobox.root),
            ),
        )
        row = response.json()["deployment"]
        assert row["fork_created"] is True
        assert row["fork_tool"] == "git-worktree"
        fork = Path(row["checkout_path"])
        assert fork == (custom_forks / "fakeapp" / "cf-wt").resolve()
        assert fork.is_dir()
        # A Git worktree has a .git file (not a dir) pointing to the main repo's worktrees dir.
        assert (fork / ".git").is_file()
        git_dir = _git_dir(fork)
        assert git_dir != (cobox.root / ".git").resolve()
        stamp_file = git_dir / "cobox-owner.json"
        assert stamp_file.is_file()
        assert json.loads(stamp_file.read_text()) == dict(
            daemon="box", deployment=row["uid"], instance="cf-wt", created=True
        )
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            assert not c.execute("SELECT * FROM fork_intent").fetchall()
            c.execute(
                "UPDATE deployment SET namespace='fake-cf-wt', state='ready' WHERE instance='cf-wt'"
            )
            c.commit()

        # Destroy removes the worktree and its private git dir while preserving the main repo.
        destroyed = cobox.cli("destroy", "cf-wt")
        assert "destroyed cf-wt" in destroyed.stdout
        assert not fork.exists()
        assert not git_dir.exists()
        assert (cobox.root / ".git").is_dir()


def test_builtin_git_worktree_default_root_and_interrupted_recovery(daemon_factory):
    with daemon_factory(name="worktree-recover", fork_tool=None) as cobox:
        assert not (cobox.root / "bin/forktool").exists()
        # Deploy a worktree fork using the default <state_dir>/forks root.
        response = cobox.request(
            "POST",
            "/api/deployments",
            status=201,
            json=dict(
                rev=cobox.revision,
                instance="cf-wtrec",
                owner="contract",
                ttl="10m",
                fork=True,
                source=str(cobox.root),
            ),
        )
        row = response.json()["deployment"]
        fork = Path(row["checkout_path"])
        assert fork == (cobox.state / "forks" / "fakeapp" / "cf-wtrec").resolve()
        git_dir = _git_dir(fork)

        # Simulate an interrupted fork: remove the deployment row, leave the stamped worktree
        # and an ended fork_intent for that exact incarnation.
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            c.execute("DELETE FROM lease WHERE deployment_instance='cf-wtrec'")
            c.execute("DELETE FROM deployment WHERE instance='cf-wtrec'")
            c.execute(
                "INSERT INTO fork_intent(id,instance,app,fork_tool,deployment_uid,pid,"
                "process_start,boot_id,recorded_at,tool_pid,tool_start,checkout_path) VALUES "
                "('wt-int','cf-wtrec','fakeapp','git-worktree',?,0,'','previous-boot',"
                "'2000-01-01T00:00:00Z',0,'',NULL)",
                (row["uid"],),
            )
            c.commit()

        plan = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        assert any(item["resource"] == f"fork {fork}" for item in plan["reclaim"])
        assert fork.is_dir()

        reclaimed = json.loads(cobox.cli("gc", "--json").stdout)
        assert any(item["resource"] == f"fork {fork}" for item in reclaimed["reclaim"])
        assert not fork.exists()
        assert not git_dir.exists()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            assert not c.execute("SELECT * FROM fork_intent").fetchall()


def test_builtin_git_worktree_refuses_removing_foreign_stamped_worktree(daemon_factory):
    with daemon_factory(name="worktree-foreign", fork_tool=None) as cobox:
        response = cobox.request(
            "POST",
            "/api/deployments",
            status=201,
            json=dict(
                rev=cobox.revision,
                instance="cf-wtfor",
                owner="contract",
                ttl="10m",
                fork=True,
                source=str(cobox.root),
            ),
        )
        row = response.json()["deployment"]
        fork = Path(row["checkout_path"])
        stamp_file = _git_dir(fork) / "cobox-owner.json"
        stamp_file.write_text(
            json.dumps(
                dict(daemon="s999", deployment=row["uid"], instance="cf-wtfor", created=True)
            )
        )
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            c.execute(
                "UPDATE deployment SET namespace='fake-cf-wtfor', state='ready' "
                "WHERE instance='cf-wtfor'"
            )
            c.commit()

        refused = cobox.cli("destroy", "cf-wtfor", code=1)
        assert "owned by daemon s999" in refused.stderr
        assert fork.is_dir()


def test_external_fork_tool_contract_deploy_recover_and_destroy(daemon_factory, tmp_path):
    control = tmp_path / "ext-control"
    control.mkdir()
    ext_forks = tmp_path / "ext-forks"
    tool = tmp_path / "generic-forker"

    with daemon_factory(name="ext-contract", fork_tool=str(tool)) as cobox:
        _write_custom_fork_tool(tool, cobox.root, ext_forks, control)
        assert not (cobox.root / "bin/forktool").exists()

        # 1. Normal stamped deploy -> cobox-owner.json -> destroy via `rm`.
        response = cobox.request(
            "POST",
            "/api/deployments",
            status=201,
            json=dict(
                rev=cobox.revision,
                instance="cf-ext",
                owner="contract",
                ttl="10m",
                fork=True,
                source=str(cobox.root),
            ),
        )
        row = response.json()["deployment"]
        assert row["fork_tool"] == str(tool)
        fork = Path(row["checkout_path"])
        assert fork == ext_forks / "fakeapp" / "cf-ext"
        git_dir = _git_dir(fork)
        assert json.loads((git_dir / "cobox-owner.json").read_text()) == dict(
            daemon="box", deployment=row["uid"], instance="cf-ext", created=True
        )

        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            c.execute(
                "UPDATE deployment SET namespace='fake-cf-ext', state='ready' "
                "WHERE instance='cf-ext'"
            )
            c.commit()

        destroyed = cobox.cli("destroy", "cf-ext")
        assert "destroyed cf-ext" in destroyed.stdout
        assert not fork.exists()

        # 2. Real daemon crash after external tool writes cobox-owner.json -> recovered by `gc`.
        (control / "kill-after-fork").touch()
        with pytest.raises(httpx.TransportError):
            cobox.client.post(
                "/api/deployments",
                json=dict(
                    rev=cobox.revision,
                    instance="cf-extcrash",
                    owner="contract",
                    ttl="10m",
                    fork=True,
                    source=str(cobox.root),
                ),
                timeout=15,
            )
        assert cobox.process.wait(timeout=10) == -signal.SIGKILL
        crashed_fork = ext_forks / "fakeapp" / "cf-extcrash"
        assert (_git_dir(crashed_fork) / "cobox-owner.json").is_file()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            c.execute("UPDATE deployment SET created_at='2000-01-01T00:00:00Z'")
            c.commit()
        (control / "kill-after-fork").unlink()
        cobox.start()
        deadline = time.monotonic() + 15
        while any(
            d["instance"] == "cf-extcrash" for d in cobox.request("GET", "/api/deployments").json()
        ):
            assert time.monotonic() < deadline
            time.sleep(0.05)

        plan = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        assert any(item["resource"] == f"fork {crashed_fork}" for item in plan["reclaim"])
        assert crashed_fork.is_dir()

        reclaimed = json.loads(cobox.cli("gc", "--json").stdout)
        assert any(item["resource"] == f"fork {crashed_fork}" for item in reclaimed["reclaim"])
        assert not crashed_fork.exists()


def test_legacy_fork_stamp_names_opt_in_deploy_foreign_refusal_and_gc_reclaim(
    daemon_factory, tmp_path
):
    # 1. With default legacy_fork_stamp_names=[], a tool stamping only legacy-stamp is refused.
    ctrl_default = tmp_path / "legacy-ctrl-default"
    ctrl_default.mkdir()
    forks_default = tmp_path / "legacy-forks-default"
    tool_default = tmp_path / "legacy-tool-default"
    with daemon_factory(name="legacy-default", fork_tool=str(tool_default)) as cobox:
        _write_custom_fork_tool(
            tool_default, cobox.root, forks_default, ctrl_default, stamp_name="legacy-stamp"
        )
        refused = cobox.request(
            "POST",
            "/api/deployments",
            status=409,
            json=dict(
                rev=cobox.revision,
                instance="cf-legdef",
                owner="contract",
                ttl="10m",
                fork=True,
                source=str(cobox.root),
            ),
        )
        assert "carries no cobox stamp" in refused.text

    # 2. With legacy_fork_stamp_names=["legacy-stamp"]: deploy succeeds and writes
    # cobox-owner.json, foreign legacy-only checkouts are refused, and GC reclaims crashes.
    ctrl_optin = tmp_path / "legacy-ctrl-optin"
    ctrl_optin.mkdir()
    forks_optin = tmp_path / "legacy-forks-optin"
    tool_optin = tmp_path / "legacy-tool-optin"
    with daemon_factory(
        name="legacy-optin",
        fork_tool=str(tool_optin),
        legacy_fork_stamp_names=["legacy-stamp"],
    ) as cobox:
        _write_custom_fork_tool(
            tool_optin, cobox.root, forks_optin, ctrl_optin, stamp_name="legacy-stamp"
        )
        response = cobox.request(
            "POST",
            "/api/deployments",
            status=201,
            json=dict(
                rev=cobox.revision,
                instance="cf-legok",
                owner="contract",
                ttl="10m",
                fork=True,
                source=str(cobox.root),
            ),
        )
        row = response.json()["deployment"]
        fork = Path(row["checkout_path"])
        git_dir = _git_dir(fork)
        assert (git_dir / "legacy-stamp").is_file()
        assert json.loads((git_dir / "cobox-owner.json").read_text()) == dict(
            daemon="box", deployment=row["uid"], instance="cf-legok", created=True
        )
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            c.execute(
                "UPDATE deployment SET namespace='fake-cf-legok', state='ready' "
                "WHERE instance='cf-legok'"
            )
            c.commit()
        destroyed = cobox.cli("destroy", "cf-legok")
        assert "destroyed cf-legok" in destroyed.stdout
        assert not fork.exists()

        # Foreign checkout carrying only legacy-stamp is refused before claiming a row.
        foreign_checkout = tmp_path / "foreign-legacy-checkout"
        subprocess.run(
            ["git", "clone", "--quiet", str(cobox.root), str(foreign_checkout)], check=True
        )
        (_git_dir(foreign_checkout) / "legacy-stamp").write_text(
            json.dumps(
                dict(daemon="s999", deployment="foreign-uid", instance="cf-legfor", created=True)
            )
        )
        foreign_refusal = cobox.request(
            "POST",
            "/api/deployments",
            status=409,
            json=dict(
                rev=cobox.revision,
                instance="cf-legfor",
                owner="contract",
                checkout=str(foreign_checkout),
            ),
        )
        assert "owned by daemon s999" in foreign_refusal.text

        # Interrupted fork carrying only legacy-stamp is reclaimed by GC.
        (ctrl_optin / "kill-after-fork").touch()
        with pytest.raises(httpx.TransportError):
            cobox.client.post(
                "/api/deployments",
                json=dict(
                    rev=cobox.revision,
                    instance="cf-legcr",
                    owner="contract",
                    ttl="10m",
                    fork=True,
                    source=str(cobox.root),
                ),
                timeout=15,
            )
        assert cobox.process.wait(timeout=10) == -signal.SIGKILL
        crashed_fork = forks_optin / "fakeapp" / "cf-legcr"
        assert (_git_dir(crashed_fork) / "legacy-stamp").is_file()
        assert not (_git_dir(crashed_fork) / "cobox-owner.json").exists()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            c.execute("UPDATE deployment SET created_at='2000-01-01T00:00:00Z'")
            c.commit()
        (ctrl_optin / "kill-after-fork").unlink()
        cobox.start()
        deadline = time.monotonic() + 15
        while any(
            d["instance"] == "cf-legcr" for d in cobox.request("GET", "/api/deployments").json()
        ):
            assert time.monotonic() < deadline
            time.sleep(0.05)
        reclaimed = json.loads(cobox.cli("gc", "--json").stdout)
        assert any(item["resource"] == f"fork {crashed_fork}" for item in reclaimed["reclaim"])
        assert not crashed_fork.exists()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            assert not c.execute("SELECT * FROM fork_intent").fetchall()
