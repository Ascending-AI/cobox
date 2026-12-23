"""GC reports and reclaim authority through CLI, HTTP and external resource fakes."""

import json
import shutil
import signal
import sqlite3
import subprocess
import time
from contextlib import closing, suppress

import httpx
import pytest

from .test_contract import stable_deployment


def deployment_records(cobox):
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        c.row_factory = sqlite3.Row
        return [
            {
                key: row[key]
                for key in dict(row)
                if key not in {"supervisor_checked_at", "readiness_checked_at"}
            }
            for row in c.execute("SELECT * FROM deployment")
        ]


def test_gc_reports_service_marks_through_cli(daemon_factory):
    with daemon_factory(allow_qdrant=True) as cobox:
        comments = {
            name: json.dumps({"service": dict(name="results-store", unit=unit, resource=resource)})
            for name, unit, resource in (
                ("store", "example-store.service", "store"),
                ("retired", "retired-store.service", "retired"),
                ("copy", "example-store.service", "store"),
            )
        }
        databases = cobox.root / "databases.json"
        databases.write_text(json.dumps(comments))
        unit = cobox.units / "example-store.json"
        unit.write_text(json.dumps(dict(pid=0, load_state="loaded", active_state="inactive")))
        for flags in (("--dry-run", "--json"), ("--json",)):
            result = json.loads(cobox.cli("gc", *flags).stdout)
            assert not result["errors"] and not result["reclaim"]
            [owned] = result["service_owned"]
            assert owned["name"] == "store" and owned["service"] == "results-store"
            assert owned["unit"] == "example-store.service"
            assert owned["load_state"] == "loaded" and owned["active_state"] == "inactive"
            assert owned["cost"] == dict(size_bytes=4096, connections=2)
            assert "disable and remove that unit" in owned["next"] and "DROP" not in owned["next"]
            unclaimed = {entry["name"]: entry for entry in result["unclaimed"]}
            assert set(unclaimed) == {"retired", "copy"}
            assert all(entry["owner"] == "results-store" for entry in unclaimed.values())
            assert "is not installed" in unclaimed["retired"]["reason"]
            assert "service mark was written for store" in unclaimed["copy"]["reason"]
            assert all("DROP DATABASE" in entry["next"] for entry in unclaimed.values())
            assert json.loads(databases.read_text()) == comments
            assert "stopped" not in json.loads(unit.read_text())
        text = cobox.cli("gc", "--dry-run").stdout
        assert "service_owned:\n  database store: owned by service results-store" in text
        assert "loaded/inactive; size_bytes=4096, connections=2); next:" in text
        # Removing the unit is the retirement signal, regardless of its active state.
        unit.unlink()
        result = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        assert not result["service_owned"]
        assert {entry["name"] for entry in result["unclaimed"]} == set(comments)


def test_gc_reclaims_only_its_recorded_gone_incarnation(daemon_factory):
    with daemon_factory(allow_qdrant=True) as cobox:
        instance = cobox.register()
        row = cobox.request("GET", f"/api/deployments/{instance}").json()
        namespaces = cobox.root / "namespaces"
        namespaces.mkdir(exist_ok=True)
        path = namespaces / row["namespace"]
        path.write_text(json.dumps({"metadata": {"name": row["namespace"], "labels": {}}}))
        row = cobox.request("POST", f"/api/deployments/{instance}/adopt").json()
        stamp = {"daemon": "box", "deployment": row["uid"]}
        name = next(iter(row["databases"].values()))
        databases = cobox.root / "databases.json"
        foreign = {
            "foreign-clone": {"daemon": "s999", "deployment": "live"},
            "foreign-template": {"daemon": "s999", "fixture": "ready"},
        }
        databases.write_text(
            json.dumps(
                {
                    name: json.dumps({"cobox": stamp}),
                    "manual": "",
                    **{db: json.dumps({"cobox": owner}) for db, owner in foreign.items()},
                }
            )
        )
        cobox.infrastructure.collections["owned"] = {"metadata": {"cobox": stamp}}
        cobox.infrastructure.collections["unknown"] = {
            "metadata": {"cobox": {"daemon": "box", "deployment": "lost-ledger"}}
        }
        # The namespace is present, so background reconciliation cannot infer its disappearance.
        # Only a recorded tombstone and matching stamps authorize this GC run.
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            connection.execute(
                "UPDATE deployment SET state='gone', created_at='2000-01-01T00:00:00Z'"
            )
            connection.execute(
                "INSERT INTO event(ts, kind, subject, message) VALUES "
                "('2000-01-02T00:00:00Z','deployment.gone',?,'teardown')",
                (instance,),
            )
            connection.execute(
                "INSERT INTO event(ts, kind, subject, message) VALUES "
                "('2000-01-02T00:00:00Z','deployment.destroyed',?,?)",
                (instance, json.dumps({"uid": row["uid"]})),
            )
            connection.commit()
        dry = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        assert not dry["errors"]
        assert {entry["resource"] for entry in dry["reclaim"]} == {
            f"namespace {row['namespace']}",
            f"database {name}",
            "collection owned",
        }
        assert path.exists() and name in json.loads(databases.read_text())
        assert "owned" in cobox.infrastructure.collections
        manual = next(entry for entry in dry["unclaimed"] if entry["name"] == "manual")
        assert set(manual) == {"kind", "name", "reason", "owner", "cost", "next"}
        assert manual["cost"]["connections"] == 2 and "psql" in manual["next"]
        for db in foreign:
            entry = next(entry for entry in dry["unclaimed"] if entry["name"] == db)
            assert entry["owner"] == "s999"
            assert "holds no lease here" in entry["reason"]
            assert "daemon s999" in entry["next"]
            assert "DROP" not in entry["next"]
        operation = cobox.request("POST", "/api/gc", status=202, json={"dry_run": False}).json()[
            "operation"
        ]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            operation = cobox.request("GET", f"/api/operations/{operation['id']}").json()
            if operation["state"] in {"succeeded", "failed"}:
                break
            time.sleep(0.05)
        assert operation["state"] == "succeeded", operation
        assert not operation["result"]["errors"]
        assert operation["result"]["reclaim"] == dry["reclaim"]
        assert not path.exists() and name not in json.loads(databases.read_text())
        assert "owned" not in cobox.infrastructure.collections
        assert "unknown" in cobox.infrastructure.collections
        assert "manual" in json.loads(databases.read_text())
        assert foreign.keys() <= json.loads(databases.read_text()).keys()
        events = cobox.request("GET", "/api/events").json()
        assert sum(event["kind"] == "gc.reclaimed" for event in events) == 3


def test_gc_reports_missing_stack_until_destroy_records_teardown(daemon_factory):
    with daemon_factory(allow_qdrant=True) as cobox:
        instance = cobox.register()
        row = cobox.request("GET", f"/api/deployments/{instance}").json()
        namespaces = cobox.root / "namespaces"
        namespaces.mkdir(exist_ok=True)
        path = namespaces / row["namespace"]
        path.write_text(json.dumps({"metadata": {"labels": {}}}))
        row = cobox.request("POST", f"/api/deployments/{instance}/adopt").json()
        path.unlink()
        stamp = {"daemon": "box", "deployment": row["uid"]}
        name = next(iter(row["databases"].values()))
        databases = cobox.root / "databases.json"
        databases.write_text(json.dumps({name: json.dumps({"cobox": stamp})}))
        cobox.infrastructure.collections["leftover"] = {"metadata": {"cobox": stamp}}
        # Reproduce reconciliation's state without racing the background observation.
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            connection.execute(
                "UPDATE deployment SET state='gone', created_at='2000-01-01T00:00:00Z', "
                "checkout_path=?",
                (str(cobox.root / "removed-fork"),),
            )
            connection.execute(
                "INSERT INTO event(ts,kind,subject,message) VALUES "
                "('2000-01-02T00:00:00Z','deployment.gone',?,'namespace disappeared')",
                (instance,),
            )
            connection.commit()
        for flags in (("--dry-run", "--json"), ("--json",)):
            result = json.loads(cobox.cli("gc", *flags).stdout)
            assert not result["reclaim"]
            for resource in (name, "leftover"):
                entry = next(e for e in result["unclaimed"] if e["name"] == resource)
                assert "no teardown receipt" in entry["reason"]
                assert entry["next"] == f"cobox destroy {instance}"
        cobox.cli("destroy", instance)
        assert cobox.request("GET", f"/api/deployments/{instance}").json()["state"] == "gone"
        assert name not in json.loads(databases.read_text())
        assert "leftover" not in cobox.infrastructure.collections
        receipt = next(
            e
            for e in cobox.request("GET", "/api/events").json()
            if e["kind"] == "deployment.destroyed"
        )
        assert json.loads(receipt["message"]) == {"uid": row["uid"]}


def test_destroy_empty_gone_row_is_noop_with_qdrant_unavailable(cobox):
    instance = cobox.register()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
        connection.execute(
            "UPDATE deployment SET state='gone', databases='{}', provision_databases='[]', "
            "qdrant=NULL, pinned=1, app_contract=NULL WHERE instance=?",
            (instance,),
        )
        connection.commit()
    before = cobox.request("GET", f"/api/deployments/{instance}").json()
    for _ in range(2):
        cobox.cli("destroy", instance)
    assert stable_deployment(
        cobox.request("GET", f"/api/deployments/{instance}").json()
    ) == stable_deployment(before)
    assert not any(
        e["kind"] == "deployment.destroyed" and e["subject"] == instance
        for e in cobox.request("GET", "/api/events").json()
    )


def test_foreign_box_resources_without_lease_stay_with_box(daemon_factory):
    with daemon_factory(daemon_id="a123", allow_qdrant=True) as cobox:
        stamp = {"daemon": "box", "deployment": "box-uid"}
        (cobox.root / "databases.json").write_text(
            json.dumps({"box-db": json.dumps({"cobox": stamp})})
        )
        namespaces = cobox.root / "namespaces"
        namespaces.mkdir(exist_ok=True)
        (namespaces / "box-namespace").write_text(
            json.dumps(
                {
                    "metadata": {
                        "name": "box-namespace",
                        "labels": {
                            "cobox/daemon": "box",
                            "cobox/deployment": "box-uid",
                        },
                    }
                }
            )
        )
        result = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        entries = [entry for entry in result["unclaimed"] if entry["owner"] == "box"]
        assert {entry["kind"] for entry in entries} == {"namespace", "database"}
        assert all(entry["next"] == "Leave it to daemon box" for entry in entries)
        assert not result["reclaim"]


def test_gc_reports_fork_left_by_a_daemon_crash_and_never_removes_it(daemon_factory):
    with daemon_factory(allow_qdrant=True) as cobox:
        (cobox.root / "kill-daemon-after-fork").touch()
        # The daemon dies mid-request, so the client sees the connection drop.
        with suppress(httpx.TransportError):
            cobox.client.post(
                "/api/deployments",
                json={
                    "rev": cobox.revision,
                    "instance": "cf-crash",
                    "owner": "eval-run:contract",
                    "ttl": "2h",
                    "fork": True,
                    "source": str(cobox.root),
                },
                timeout=15,
            )
        assert cobox.process.wait(timeout=10) == -signal.SIGKILL
        (cobox.root / "kill-daemon-after-fork").unlink()
        fork = cobox.root / "forks" / "cf-crash"
        assert (fork / ".git").exists()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as connection:
            [(checkout, created)] = connection.execute(
                "SELECT checkout_path, fork_created FROM deployment WHERE instance='cf-crash'"
            ).fetchall()
            assert (checkout, created) == ("", 0)
            # Age the request past the start grace so restart recovery cleans it up now.
            connection.execute("UPDATE deployment SET created_at='2000-01-01T00:00:00Z'")
            connection.commit()
        cobox.start()
        deadline = time.monotonic() + 15
        while cobox.request("GET", "/api/deployments").json():
            assert time.monotonic() < deadline, "recovery kept the unstarted request"
            time.sleep(0.1)
        for flags in (("--dry-run", "--json"), ("--json",)):
            result = json.loads(cobox.cli("gc", *flags).stdout)
            assert not [error for error in result["errors"] if "Qdrant" in error], result
            [entry] = [item for item in result["unclaimed"] if item["kind"] == "fork"]
            assert set(entry) == {"kind", "name", "reason", "owner", "cost", "next"}
            assert entry["name"] == "cf-crash" and entry["cost"] is None
            assert entry["reason"].startswith(
                "possible fork from an interrupted deploy of cf-crash"
            )
            assert " rm " not in entry["next"] and "cobox destroy" not in entry["next"]
            assert "cobox ls --json" in entry["next"]
            assert entry["next"].endswith(
                "then run cobox forget cf-crash to drop only the fork intent"
            )
            assert not result["reclaim"] and (fork / ".git").exists()
        text = cobox.cli("gc", "--dry-run").stdout
        assert "unclaimed:\n  fork cf-crash: possible fork from an interrupted deploy" in text
        assert "next: cobox cannot rule out a live checkout" in text
        shutil.rmtree(fork)
        assert cobox.cli("forget", "cf-crash").stdout == "forgot cf-crash\n"
        result = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        assert not [item for item in result["unclaimed"] if item["kind"] == "fork"]


def test_gc_recovers_a_stamped_fork_after_real_daemon_kill(daemon_factory):
    with daemon_factory(allow_qdrant=True) as cobox:
        (cobox.root / "stamped-tool").touch()
        (cobox.root / "kill-daemon-after-fork").touch()
        with suppress(httpx.TransportError):
            cobox.client.post(
                "/api/deployments",
                json=dict(
                    rev=cobox.revision,
                    instance="cf-stamp",
                    owner="contract",
                    ttl="10m",
                    fork=True,
                    source=str(cobox.root),
                ),
                timeout=15,
            )
        assert cobox.process.wait(timeout=10) == -signal.SIGKILL
        fork = cobox.root / "forks/cf-stamp"
        stamp = json.loads((fork / ".git/cobox-owner.json").read_text())
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            [uid] = c.execute("SELECT deployment_uid FROM fork_intent").fetchone()
            assert stamp == dict(daemon="box", deployment=uid, instance="cf-stamp", created=True)
            c.execute("UPDATE deployment SET created_at='2000-01-01T00:00:00Z'")
            c.commit()
        (cobox.root / "kill-daemon-after-fork").unlink()
        cobox.start()
        deadline = time.monotonic() + 15
        while cobox.request("GET", "/api/deployments").json():
            assert time.monotonic() < deadline
            time.sleep(0.05)
        plan = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        assert any(item["resource"] == f"fork {fork}" for item in plan["reclaim"])
        assert fork.exists()
        result = json.loads(cobox.cli("gc", "--json").stdout)
        assert any(item["resource"] == f"fork {fork}" for item in result["reclaim"])
        assert not fork.exists()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            assert not c.execute("SELECT * FROM fork_intent").fetchall()
        assert not json.loads(cobox.cli("gc", "--json").stdout)["reclaim"]


def test_older_forktool_creates_a_marked_fork_and_clears_its_intent(cobox):
    # The tool's help advertises neither --stamp nor JSON lookup. Its fork
    # command accepts only app and name, so an unsupported create flag fails.
    response = cobox.request(
        "POST",
        "/api/deployments",
        status=201,
        json=dict(
            rev=cobox.revision,
            instance="cf-oldtool",
            owner="contract",
            ttl="10m",
            fork=True,
            source=str(cobox.root),
        ),
    )
    row = response.json()["deployment"]
    fork = cobox.root / "forks/cf-oldtool"
    stamp = json.loads((fork / ".git/cobox-owner.json").read_text())
    assert stamp == dict(daemon="box", deployment=row["uid"], instance="cf-oldtool", created=True)
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert not c.execute("SELECT * FROM fork_intent").fetchall()


@pytest.mark.parametrize("known_path", [False, True])
def test_live_stamped_fork_with_old_tool_covers_only_linked_intent(cobox, known_path):
    (cobox.root / "stamped-tool").touch()
    response = cobox.request(
        "POST",
        "/api/deployments",
        status=201,
        json=dict(
            rev=cobox.revision,
            instance="cf-live",
            owner="contract",
            ttl="10m",
            fork=True,
            source=str(cobox.root),
        ),
    )
    row = response.json()["deployment"]
    fork = cobox.root / "forks/cf-live"
    fork_stamp = json.loads((fork / ".git/cobox-owner.json").read_text())
    assert fork_stamp["deployment"] == row["uid"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        c.execute(
            "INSERT INTO fork_intent(id,instance,app,fork_tool,deployment_uid,pid,"
            "process_start,boot_id,recorded_at,tool_pid,checkout_path) VALUES "
            "('failed','cf-live','fakeapp','forktool','earlier',0,'','previous-boot',"
            "'2000-01-01T00:00:00Z',0,?)",
            (str(fork) if known_path else None,),
        )
        c.commit()
    # An old tool cannot locate a fork for an intent whose path is unknown.
    (cobox.root / "stamped-tool").unlink()
    for flags in (("--dry-run", "--json"), ("--json",)):
        result = json.loads(cobox.cli("gc", *flags).stdout)
        assert (
            bool([item for item in result["unclaimed"] if item["kind"] == "fork"]) is not known_path
        )
        assert not result["reclaim"] and fork.exists()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert bool(c.execute("SELECT * FROM fork_intent").fetchall()) is not known_path


def test_old_tool_failed_fork_then_checkout_keeps_unknown_path_report(cobox):
    (cobox.root / "lose-fork-path").touch()
    payload = dict(
        rev=cobox.revision,
        instance="cf-checkout",
        owner="contract",
        ttl="10m",
        fork=True,
        source=str(cobox.root),
    )
    failure = cobox.request("POST", "/api/deployments", status=409, json=payload)
    assert "not an existing checkout path" in failure.text
    fork = cobox.root / "forks/cf-checkout"
    assert fork.is_dir()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert c.execute("SELECT * FROM fork_intent").fetchall()
    payload.pop("fork")
    payload["checkout"] = str(fork)
    response = cobox.request("POST", "/api/deployments", status=201, json=payload)
    assert response.json()["deployment"]["fork_created"] is False
    marker = json.loads((fork / ".git/cobox-owner.json").read_text())
    assert marker["created"] is False
    for flags in (("--dry-run", "--json"), ("--json",)):
        result = json.loads(cobox.cli("gc", *flags).stdout)
        assert [entry for entry in result["unclaimed"] if entry["kind"] == "fork"]
        assert fork.exists() and not result["reclaim"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert c.execute("SELECT * FROM fork_intent").fetchall()


def test_old_tool_unknown_repo_failure_does_not_keep_an_intent(cobox):
    manifest = cobox.root / "cobox.yaml"
    manifest.write_text(manifest.read_text().replace("app: fakeapp", "app: unknown"))
    import subprocess

    def git(*args):
        return subprocess.check_output(["git", "-C", str(cobox.root), *args], text=True).strip()

    git("add", "cobox.yaml")
    git(
        "-c",
        "user.name=Conformance",
        "-c",
        "user.email=conformance@example.invalid",
        "commit",
        "-m",
        "Use an unknown repo",
    )
    revision = git("rev-parse", "HEAD")
    response = cobox.request(
        "POST",
        "/api/deployments",
        status=409,
        json=dict(
            rev=revision, instance="cf-unknown", owner="contract", fork=True, source=str(cobox.root)
        ),
    )
    assert "unhandled cobox error" not in response.text
    result = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
    assert not [entry for entry in result["unclaimed"] if entry["kind"] == "fork"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert not c.execute("SELECT * FROM fork_intent").fetchall()


def test_fake_forktool_enforces_rm_parser_and_unknown_repos(cobox):
    import subprocess

    for args, code in (
        (["rm", "cf-parser"], 2),
        (["rm", "--force", "fakeapp", "cf-parser"], 2),
        (["rm", "unknown", "cf-parser"], 1),
        (["ls", "--json", "unknown"], 1),
        (["fork", "unknown", "cf-parser"], 1),
    ):
        result = subprocess.run(
            [str(cobox.root / "bin/forktool"), *args], env=cobox.env, capture_output=True, text=True
        )
        assert result.returncode == code, (args, result)


@pytest.mark.parametrize("stamped", [False, True])
def test_unrelated_checkout_retry_never_covers_unknown_fork_path(cobox, stamped):
    if stamped:
        (cobox.root / "stamped-tool").touch()
    (cobox.root / "lose-fork-path").touch()
    payload = dict(
        rev=cobox.revision,
        instance="cf-unrelated",
        owner="contract",
        ttl="10m",
        fork=True,
        source=str(cobox.root),
    )
    cobox.request("POST", "/api/deployments", status=409, json=payload)
    fork = cobox.root / "forks/cf-unrelated"
    assert fork.is_dir()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert c.execute("SELECT checkout_path FROM fork_intent").fetchone() == (None,)
    checkout = cobox.root / "unrelated"
    subprocess.run(["git", "clone", "--quiet", str(cobox.root), str(checkout)], check=True)
    payload.pop("fork")
    payload["checkout"] = str(checkout)
    row = cobox.request("POST", "/api/deployments", status=201, json=payload).json()["deployment"]
    marker = (checkout / ".git/cobox-owner.json").read_text()
    if stamped:
        refusal = cobox.request("POST", f"/api/deployments/{row['instance']}/forget", status=409)
        assert "next: cobox gc" in refusal.text
        assert fork.exists()
    for flags in (("--dry-run", "--json"), ("--json",)):
        result = json.loads(cobox.cli("gc", *flags).stdout)
        if not stamped:
            [entry] = [
                entry
                for entry in result["unclaimed"]
                if entry["kind"] == "fork" and entry["name"] == row["instance"]
            ]
            assert "cannot tell whether the fork is cf-unrelated's live checkout" in entry["next"]
            assert "cobox show cf-unrelated" in entry["next"]
            assert (
                "compare the fork's path with cf-unrelated's checkout before any removal"
                in entry["next"]
            )
            assert " rm " not in entry["next"]
            assert "cobox forget cf-unrelated" in entry["next"]
            assert "cobox destroy" not in entry["next"]
        assert (
            any(
                entry["kind"] == "fork" and entry["name"] == row["instance"]
                for entry in result["unclaimed"]
            )
            or result["reclaim"]
        ), result
    assert fork.exists() is not stamped
    assert (checkout / ".git/cobox-owner.json").read_text() == marker
    assert cobox.request("GET", f"/api/deployments/{row['instance']}").json()["uid"] == row["uid"]
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert bool(c.execute("SELECT * FROM fork_intent").fetchall()) is not stamped
    if not stamped:
        # Follow the report's remedy without touching the live checkout deployment.
        subprocess.run(["forktool", "rm", "fakeapp", row["instance"]], env=cobox.env, check=True)
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            before = c.execute("SELECT * FROM deployment").fetchall()
            leases = c.execute("SELECT * FROM lease").fetchall()
        cobox.cli("forget", row["instance"])
        assert not fork.exists()
        assert (checkout / ".git/cobox-owner.json").read_text() == marker
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            assert not c.execute("SELECT * FROM fork_intent").fetchall()
            assert c.execute("SELECT * FROM deployment").fetchall() == before
            assert c.execute("SELECT * FROM lease").fetchall() == leases
        assert (
            cobox.request("GET", f"/api/deployments/{row['instance']}").json()["uid"] == row["uid"]
        )
        cobox.request("POST", f"/api/deployments/{row['instance']}/forget", status=409)


def test_forget_rowless_recoverable_fork_refuses_until_gc(cobox):
    (cobox.root / "stamped-tool").touch()
    (cobox.root / "lose-fork-path").touch()
    cobox.request(
        "POST",
        "/api/deployments",
        status=409,
        json=dict(
            rev=cobox.revision,
            instance="cf-rowless",
            owner="contract",
            ttl="10m",
            fork=True,
            source=str(cobox.root),
        ),
    )
    fork = cobox.root / "forks/cf-rowless"
    refusal = cobox.request("POST", "/api/deployments/cf-rowless/forget", status=409)
    assert "next: cobox gc" in refusal.text and fork.is_dir()
    result = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
    [entry] = [e for e in result["unclaimed"] if e["kind"] == "fork"]
    assert entry["next"] == "cobox gc"
    assert result["reclaim"]
    assert json.loads(cobox.cli("gc", "--json").stdout)["reclaim"]
    assert not fork.exists()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert not c.execute("SELECT * FROM fork_intent").fetchall()


@pytest.mark.parametrize("checkout_state", ["missing", "unknown", "unreadable"])
def test_forget_unknown_fork_drops_only_intent_with_unavailable_checkout(cobox, checkout_state):
    (cobox.root / "lose-fork-path").touch()
    instance = "cf-unknown"
    payload = dict(
        rev=cobox.revision,
        instance=instance,
        owner="contract",
        ttl="10m",
        fork=True,
        source=str(cobox.root),
    )
    cobox.request("POST", "/api/deployments", status=409, json=payload)
    fork = cobox.root / f"forks/{instance}"
    checkout = cobox.root / "unrelated"
    subprocess.run(["git", "clone", "--quiet", str(cobox.root), str(checkout)], check=True)
    payload.pop("fork")
    payload["checkout"] = str(checkout)
    cobox.request("POST", "/api/deployments", status=201, json=payload)
    if checkout_state == "missing":
        shutil.rmtree(checkout)
    elif checkout_state == "unreadable":
        (checkout / ".git/cobox-owner.json").write_text("unreadable marker")
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        if checkout_state == "unknown":
            c.execute("UPDATE deployment SET checkout_path=''")
            c.commit()
        before = c.execute("SELECT * FROM deployment").fetchall()
        leases = c.execute("SELECT * FROM lease").fetchall()
    result = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
    [entry] = [e for e in result["unclaimed"] if e["kind"] == "fork" and e["name"] == instance]
    assert "cannot tell whether the fork is cf-unknown's live checkout" in entry["next"]
    assert "cobox show cf-unknown" in entry["next"]
    assert "compare the fork's path with cf-unknown's checkout before any removal" in entry["next"]
    assert " rm " not in entry["next"] and "cobox destroy" not in entry["next"]
    cobox.cli("forget", instance)
    assert fork.is_dir()
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert not c.execute("SELECT * FROM fork_intent").fetchall()
        assert c.execute("SELECT * FROM deployment").fetchall() == before
        assert c.execute("SELECT * FROM lease").fetchall() == leases


def test_checkout_retry_onto_unresolved_stamped_fork_refuses_before_row(cobox):
    (cobox.root / "stamped-tool").touch()
    (cobox.root / "lose-fork-path").touch()
    payload = dict(
        rev=cobox.revision,
        instance="cf-pending",
        owner="contract",
        ttl="10m",
        fork=True,
        source=str(cobox.root),
    )
    cobox.request("POST", "/api/deployments", status=409, json=payload)
    fork = cobox.root / "forks/cf-pending"
    original = (fork / ".git/cobox-owner.json").read_text()
    payload.pop("fork")
    payload["checkout"] = str(fork)
    refusal = cobox.request("POST", "/api/deployments", status=409, json=payload)
    assert "open fork intent" in refusal.text and "cobox gc" in refusal.text
    assert refusal.json()["next_command"] == "cobox gc"
    assert "cobox destroy" not in refusal.text
    assert cobox.request("GET", "/api/deployments").json() == []
    assert (fork / ".git/cobox-owner.json").read_text() == original
    result = json.loads(cobox.cli("gc", "--json").stdout)
    assert result["reclaim"] and not fork.exists(), result
    (cobox.root / "lose-fork-path").unlink()
    payload.pop("checkout")
    payload["fork"] = True
    assert cobox.request("POST", "/api/deployments", status=201, json=payload).json()["deployment"][
        "fork_created"
    ]


@pytest.mark.parametrize("unreadable", [False, True])
def test_checkout_with_foreign_or_unreadable_stamp_refuses_before_row(cobox, unreadable):
    instance = "cf-foreign"
    stamp = cobox.root / ".git" / "cobox-owner.json"
    contents = (
        "invalid stamp"
        if unreadable
        else json.dumps(
            dict(daemon="s999", deployment="foreign-uid", instance=instance, created=True)
        )
    )
    stamp.write_text(contents)

    refusal = cobox.request(
        "POST",
        "/api/deployments",
        status=409,
        json=dict(
            rev=cobox.revision, instance=instance, owner="contract", checkout=str(cobox.root)
        ),
    ).json()

    if unreadable:
        assert "stamp unreadable" in refusal["detail"]
        assert "rev-parse --absolute-git-dir" in refusal["next_command"]
    else:
        assert "owned by daemon s999" in refusal["detail"]
        assert refusal["next_command"] == f"cobox show {instance}"
    assert deployment_records(cobox) == []
    assert cobox.request("GET", "/api/jobs").json() == []
    assert stamp.read_text() == contents


@pytest.mark.parametrize("kind,state", [("cobox", "degraded"), ("adopted", "ready")])
@pytest.mark.parametrize("holder", ["cf-wedged", "cf-other"])
@pytest.mark.parametrize("lookup", [True, False])
def test_live_checkout_on_interrupted_fork_is_unknown(cobox, kind, state, holder, lookup):
    (cobox.root / "stamped-tool").touch()
    (cobox.root / "lose-fork-path").touch()
    payload = dict(
        rev=cobox.revision,
        instance="cf-wedged",
        owner="contract",
        ttl="10m",
        fork=True,
        source=str(cobox.root),
    )
    cobox.request("POST", "/api/deployments", status=409, json=payload)
    fork = cobox.root / "forks/cf-wedged"
    # A historical checkout retry or discovery can record a live checkout
    # without handing the intent's ownership to that row.
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        c.execute(
            "INSERT INTO deployment(instance,uid,kind,state,checkout_path,app,app_contract,"
            "fork_created,created_at,namespace,release,owner,app_host,base_url) VALUES "
            "(?,'retry-incarnation',?,?,?,'fakeapp',1,0,"
            "'2026-01-01T00:00:00Z','','','contract','','')",
            (holder, kind, state, str(fork)),
        )
        c.commit()
        leases = c.execute("SELECT * FROM lease").fetchall()
    if not lookup:
        (cobox.root / "stamped-tool").unlink()
    report = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
    [entry] = [
        entry
        for entry in report["unclaimed"]
        if entry["kind"] == "fork" and entry["name"] == "cf-wedged"
    ]
    assert f"cobox show {holder}" in entry["next"]
    assert " rm " not in entry["next"] and "cobox destroy" not in entry["next"]
    assert not report["reclaim"]
    result = json.loads(cobox.cli("gc", "--json").stdout)
    assert not result["reclaim"] and fork.exists()
    # Background supervisor observation can fill evidence on the injected row.
    # Snapshot again to isolate forget's effects from that observation.
    before = deployment_records(cobox)
    cobox.cli("forget", "cf-wedged")
    assert deployment_records(cobox) == before
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert not c.execute("SELECT * FROM fork_intent").fetchall()
        assert c.execute("SELECT * FROM lease").fetchall() == leases
    assert fork.exists()


@pytest.mark.parametrize("live_row", ["none", "unrelated", "same", "other"])
def test_protected_interrupted_fork_recovery_depends_on_checkout_use(cobox, live_row):
    (cobox.root / "stamped-tool").touch()
    (cobox.root / "lose-fork-path").touch()
    instance = "cf-protected"
    payload = dict(
        rev=cobox.revision,
        instance=instance,
        owner="contract",
        ttl="10m",
        fork=True,
        source=str(cobox.root),
    )
    cobox.request("POST", "/api/deployments", status=409, json=payload)
    fork = cobox.root / f"forks/{instance}"
    if live_row == "unrelated":
        checkout = cobox.root / "unrelated"
        subprocess.run(["git", "clone", "--quiet", str(cobox.root), str(checkout)], check=True)
        payload.pop("fork")
        payload["checkout"] = str(checkout)
        cobox.request("POST", "/api/deployments", status=201, json=payload)
    elif live_row in ("same", "other"):
        holder = instance if live_row == "same" else "cf-other"
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            c.execute(
                "INSERT INTO deployment(instance,uid,kind,state,checkout_path,app,app_contract,"
                "fork_created,created_at,namespace,release,owner,app_host,base_url) VALUES "
                "(?,'discovered-incarnation','adopted','ready',?,'fakeapp',1,0,"
                "'2026-01-01T00:00:00Z','','','contract','','')",
                (holder, str(fork)),
            )
            c.commit()
    cobox.config.write_text(f'protected = ["{instance}"]\n' + cobox.config.read_text())
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        before = c.execute("SELECT * FROM deployment").fetchall()
        leases = c.execute("SELECT * FROM lease").fetchall()
    if live_row in ("none", "unrelated"):
        plan = json.loads(cobox.cli("gc", "--dry-run", "--json").stdout)
        assert plan["reclaim"] and fork.exists()
        refusal = cobox.cli("forget", instance, code=1)
        assert "cobox gc" in refusal.stderr
        result = json.loads(cobox.cli("gc", "--json").stdout)
        assert result["reclaim"] and not fork.exists()
        with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
            assert not c.execute("SELECT * FROM fork_intent").fetchall()
            assert c.execute("SELECT * FROM deployment").fetchall() == before
            assert c.execute("SELECT * FROM lease").fetchall() == leases
        if live_row == "none":
            (cobox.root / "lose-fork-path").unlink()
            response = cobox.request("POST", "/api/deployments", status=201, json=payload).json()
            row = response["deployment"]
            assert row["fork_created"] and fork.exists()
            # Successful deploy passes write_fork's incarnation check and clears the intent.
            assert (
                json.loads((fork / ".git/cobox-owner.json").read_text())["deployment"] == row["uid"]
            )
            with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
                assert not c.execute("SELECT * FROM fork_intent").fetchall()
        return
    for flags in (("--dry-run", "--json"), ("--json",), ("--json",)):
        result = json.loads(cobox.cli("gc", *flags).stdout)
        [entry] = [e for e in result["unclaimed"] if e["kind"] == "fork" and e["name"] == instance]
        assert f"cobox show {holder}" in entry["next"]
        assert "Keep this protected fork" not in entry["next"]
        assert " rm " not in entry["next"] and "cobox gc" not in entry["next"]
        assert not result["reclaim"] and fork.exists()
    cobox.cli("forget", instance)
    with closing(sqlite3.connect(cobox.state / "cobox.db")) as c:
        assert not c.execute("SELECT * FROM fork_intent").fetchall()
        assert c.execute("SELECT * FROM deployment").fetchall() == before
        assert c.execute("SELECT * FROM lease").fetchall() == leases
    assert fork.exists()
