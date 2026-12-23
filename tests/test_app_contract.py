from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
import time
from contextlib import suppress
from dataclasses import fields, replace
from pathlib import Path
from typing import Any, get_args, get_type_hints

import pytest
import yaml

from cobox.hangar.app import (
    SUPPORTED_SCHEMA,
    Adapter,
    AdapterUnknown,
    AppContractError,
    inspection,
    read_manifest,
    read_manifest_at,
)

FAKEAPP = Path(__file__).parent / "fixtures/fakeapp"


def git(repository, *args):
    return subprocess.run(
        ["git", "-C", str(repository), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture
def checkout(tmp_path):
    checkout = tmp_path / "fake app"
    shutil.copytree(FAKEAPP, checkout, ignore=shutil.ignore_patterns("__pycache__"))
    return checkout


@pytest.fixture(scope="session")
def _template_contract_repo(tmp_path_factory):
    root = tmp_path_factory.mktemp("template-contract") / "fake app"
    shutil.copytree(FAKEAPP, root, ignore=shutil.ignore_patterns("__pycache__"))
    git(root, "init", "-q", "-b", "main")
    git(root, "config", "user.name", "App contract test")
    git(root, "config", "user.email", "app@example.invalid")
    git(root, "commit", "--allow-empty", "-qm", "Before manifest")
    old = git(root, "rev-parse", "HEAD")
    git(root, "add", ".")
    git(root, "commit", "-qm", "App contract")
    sha = git(root, "rev-parse", "HEAD")
    return root, old, sha


@pytest.fixture
def repository(tmp_path, _template_contract_repo):
    template_root, old, sha = _template_contract_repo
    dest = tmp_path / "fake app"
    shutil.copytree(template_root, dest)
    return dest, old, sha


@pytest.fixture
def runner(checkout, tmp_path):
    override_file = tmp_path / "overrides.json"

    def make(overrides=None, **kwargs):
        override_file.write_text(json.dumps(overrides or {}))
        env = dict(os.environ, FAKEAPP_OVERRIDES=str(override_file))
        return Adapter(
            read_manifest(checkout),
            checkout,
            "abc123",
            env=env,
            check_effect=lambda *_: None,
            **kwargs,
        )

    return make


def test_manifest_revision_and_dirty_checkout(repository):
    repo, _, sha = repository
    manifest = read_manifest_at(repo, sha)
    assert manifest.schema == SUPPORTED_SCHEMA == 1
    assert manifest.app == "fakeapp"
    assert manifest.adapter == ("python3", "adapter.py")
    assert manifest.revision == sha
    assert manifest.checkout is None
    document = yaml.safe_load((repo / "cobox.yaml").read_text())
    document["app"] = "dirty-app"
    (repo / "cobox.yaml").write_text(yaml.safe_dump(document))
    dirty = read_manifest(repo)
    assert dirty.app == "dirty-app"
    assert dirty.checkout == repo
    assert dirty.revision is None
    assert read_manifest_at(repo, sha) == manifest


@pytest.mark.parametrize("schema", [2, 0, -1, "1", True, None, 1.0])
def test_manifest_schema_errors_exact(checkout, schema):
    document = yaml.safe_load((checkout / "cobox.yaml").read_text())
    document["schema"] = schema
    (checkout / "cobox.yaml").write_text(yaml.safe_dump(document))
    next_step = "run cobox update" if type(schema) is int and schema > 1 else "rebase onto main"
    with pytest.raises(AppContractError) as raised:
        read_manifest(checkout)
    assert str(raised.value) == (
        f"cobox.yaml at {checkout} has schema {schema}; this cobox supports 1; {next_step}"
    )


def test_manifest_schema_at_revision_exact(repository):
    repo, _, _ = repository
    (repo / "cobox.yaml").write_text("schema: 2\n")
    git(repo, "commit", "-qam", "Unsupported schema")
    sha = git(repo, "rev-parse", "HEAD")
    with pytest.raises(AppContractError) as raised:
        read_manifest_at(repo, sha)
    assert str(raised.value) == (
        f"cobox.yaml at {sha} has schema 2; this cobox supports 1; run cobox update"
    )


def test_missing_manifest_exact(repository, tmp_path):
    repo, old, _ = repository
    with pytest.raises(AppContractError) as raised:
        read_manifest_at(repo, old)
    assert str(raised.value) == f"revision {old} has no cobox.yaml; rebase onto main"
    with pytest.raises(AppContractError) as raised:
        read_manifest(tmp_path)
    assert str(raised.value) == f"{tmp_path} has no cobox.yaml; rebase onto main"


@pytest.mark.parametrize("key", ["app", "adapter", "schema"])
def test_manifest_missing_key_exact(checkout, key):
    document = yaml.safe_load((checkout / "cobox.yaml").read_text())
    del document[key]
    (checkout / "cobox.yaml").write_text(yaml.safe_dump(document))
    with pytest.raises(AppContractError) as raised:
        read_manifest(checkout)
    if key == "schema":
        suffix = "has schema None; this cobox supports 1; rebase onto main"
    elif key == "adapter":
        suffix = (
            "must declare 'adapter', 'services' (for runtime: container), "
            "or 'processes' (for runtime: host); "
            "next: add adapter:, services:, or processes: to cobox.yaml"
        )
    else:
        suffix = f"is missing key {key!r}"
    assert str(raised.value) == f"cobox.yaml at {checkout} {suffix}"


@pytest.mark.parametrize(
    ("patch", "error"),
    [
        ({"typo": 1}, "has unknown key 'typo'"),
        ({"app": "Upper"}, "app must match [a-z0-9-]+"),
        ({"app": ""}, "app must match [a-z0-9-]+"),
        ({"app": 1}, "app must match [a-z0-9-]+"),
        ({"app": "a/b"}, "app must match [a-z0-9-]+"),
        ({"secrets": "/absolute"}, "secrets must be a relative path with no '..'"),
        ({"secrets": "a/../b"}, "secrets must be a relative path with no '..'"),
        ({"secrets": ".."}, "secrets must be a relative path with no '..'"),
        ({"secrets": None}, "secrets must be a relative path with no '..'"),
        ({"adapter": []}, "adapter must be a non-empty list of strings"),
        ({"adapter": "adapter.py"}, "adapter must be a non-empty list of strings"),
        ({"adapter": ["python3", 1]}, "adapter must be a non-empty list of strings"),
    ],
)
def test_manifest_validation_errors_exact(checkout, patch, error):
    document = yaml.safe_load((checkout / "cobox.yaml").read_text()) | patch
    (checkout / "cobox.yaml").write_text(yaml.safe_dump(document))
    with pytest.raises(AppContractError) as raised:
        read_manifest(checkout)
    assert str(raised.value) == f"cobox.yaml at {checkout} {error}"


@pytest.mark.parametrize("document", ["", "null", "[]", "hello", "42"])
def test_manifest_document_must_be_mapping(checkout, document):
    (checkout / "cobox.yaml").write_text(document)
    with pytest.raises(AppContractError) as raised:
        read_manifest(checkout)
    assert str(raised.value) == f"cobox.yaml at {checkout} must be a mapping"


def test_manifest_invalid_yaml(checkout):
    (checkout / "cobox.yaml").write_text("schema: [\n")
    with pytest.raises(AppContractError) as raised:
        read_manifest(checkout)
    assert str(raised.value).startswith(f"cobox.yaml at {checkout} is invalid YAML:")


# Each invocation goes through the real fake-app subprocess, including error cases.
COMMANDS = [
    ("describe", lambda a, p: a.describe("dummy"), 30),
    ("discover", lambda a, p: a.discover(), 60),
    ("ready", lambda a, p: a.ready("dummy"), 60),
    ("retry", lambda a, p: a.retry("dummy"), 60),
    ("stop", lambda a, p: a.stop("dummy", keep_data=True), 600),
    ("recover check", lambda a, p: a.recover_check("dummy"), 60),
    (
        "retarget check",
        lambda a, p: a.retarget_check(
            "dummy", p, namespace="recorded-ns", databases={"audit": "recorded-db"}, wait=3
        ),
        63,
    ),
    ("retarget apply", lambda a, p: a.retarget_apply("dummy", "target"), 3600),
    ("provider-check", lambda a, p: a.provider_check("dummy"), 60),
    ("identity", lambda a, p: a.identity(), 900),
    ("fixture recipe", lambda a, p: a.fixture_recipe("fake"), 30),
    ("fixture setup", lambda a, p: a.fixture_setup(p, timeout=10), 10),
    (
        "fixture prepare",
        lambda a, p: a.fixture_prepare(
            "dummy", p, "fixture", timeout=11, resume=True, extra=["--option", "space here"]
        ),
        11,
    ),
    ("fixture verify", lambda a, p: a.fixture_verify("dummy", p, timeout=12, smoke=True), 12),
    ("fixture attach-state", lambda a, p: a.fixture_attach_state("dummy", p), 60),
    (
        "fixture evidence",
        lambda a, p: a.fixture_evidence(
            "dummy", p, {"product": "template", "audit": "audit_template"}
        ),
        900,
    ),
    ("fixture check", lambda a, p: a.fixture_check([p, p / "second"]), 120),
    ("fixture check-attached", lambda a, p: a.fixture_check_attached("dummy", p), 900),
    ("selftest", lambda a, p: a.selftest(), 300),
]


@pytest.mark.parametrize(("command", "invoke", "timeout"), COMMANDS, ids=[c[0] for c in COMMANDS])
def test_typed_answers_flags_and_timeouts(runner, tmp_path, command, invoke, timeout):
    base = runner({command: {"echo_argv": True}})

    class ObservedAdapter(Adapter):
        def _run(self, subcommand, flags, actual_timeout):
            assert actual_timeout == timeout
            return super()._run(subcommand, flags, actual_timeout)

    adapter = ObservedAdapter(
        base.manifest, base.checkout, base.sha, base.env, check_effect=base.check_effect
    )
    result = invoke(adapter, tmp_path)
    assert result.raw["schema"] == 1
    assert result.raw["argv"][: len(command.split())] == command.split()
    assert result.raw["cwd"] == str(adapter.checkout)
    argv = result.raw["argv"]
    expected_flags = {
        "describe": ["--instance", "dummy"],
        "discover": [],
        "ready": ["--instance", "dummy"],
        "retry": ["--instance", "dummy"],
        "stop": ["--instance", "dummy", "--keep-data"],
        "recover check": ["--instance", "dummy"],
        "retarget check": [
            "--instance",
            "dummy",
            "--checkout",
            str(tmp_path),
            "--wait",
            "3",
            "--namespace",
            "recorded-ns",
            "--database",
            "audit=recorded-db",
        ],
        "retarget apply": ["--instance", "dummy", "--revision", "target"],
        "provider-check": ["--instance", "dummy"],
        "identity": [],
        "fixture recipe": ["--recipe", "fake"],
        "fixture setup": ["--artifacts", str(tmp_path)],
        "fixture prepare": [
            "--instance",
            "dummy",
            "--artifacts",
            str(tmp_path),
            "--fixture-id",
            "fixture",
            "--resume",
            "--",
            "--option",
            "space here",
        ],
        "fixture verify": ["--instance", "dummy", "--artifacts", str(tmp_path), "--smoke"],
        "fixture attach-state": ["--instance", "dummy", "--dir", str(tmp_path)],
        "fixture evidence": [
            "--instance",
            "dummy",
            "--artifacts",
            str(tmp_path),
            "--database",
            "product=template",
            "--database",
            "audit=audit_template",
        ],
        "fixture check": ["--artifacts", str(tmp_path), "--artifacts", str(tmp_path / "second")],
        "fixture check-attached": ["--instance", "dummy", "--artifacts", str(tmp_path)],
        "selftest": [],
    }
    assert argv[len(command.split()) :] == expected_flags[command]
    for field in fields(result):
        if field.name != "raw" and field.name in result.raw:
            assert getattr(result, field.name) == result.raw[field.name]


@pytest.mark.parametrize("stored", [False, True])
def test_fixture_inputs_uses_supplied_timeout_without_recipe_call(runner, tmp_path, stored):
    base = runner({"fixture inputs": {"echo_argv": True}, "fixture recipe": {"exit_code": 1}})

    class ObservedAdapter(Adapter):
        def _run(self, subcommand, flags, timeout):
            assert subcommand == ["fixture", "inputs"]
            assert timeout == 13
            return super()._run(subcommand, flags, timeout)

    adapter = ObservedAdapter(base.manifest, base.checkout, base.sha, base.env)
    result = adapter.fixture_inputs("fake", tmp_path if stored else None, timeout=13)
    expected = ["fixture", "inputs", "--recipe", "fake"]
    if stored:
        expected += ["--artifacts", str(tmp_path)]
    assert result.raw["argv"] == expected


@pytest.mark.parametrize(("command", "invoke", "_timeout"), COMMANDS, ids=[c[0] for c in COMMANDS])
@pytest.mark.parametrize("wrong_type", [False, True], ids=["missing", "wrong-type"])
def test_required_keys_per_subcommand(runner, tmp_path, command, invoke, _timeout, wrong_type):
    result = invoke(runner(), tmp_path)
    from dataclasses import MISSING

    required = [
        field.name for field in fields(result) if field.name != "raw" and field.default is MISSING
    ]
    assert required
    for key in required:
        if wrong_type and get_type_hints(type(result))[key] is Any:
            continue  # Opaque JSON has no app-independent value type to reject.
        raw = result.raw.copy()
        if wrong_type:
            annotation = get_type_hints(type(result))[key]
            raw[key] = [] if type(None) in get_args(annotation) else None
        else:
            del raw[key]
        adapter = runner({command: {"json": raw, "stderr": "validation detail"}})
        with pytest.raises(AdapterUnknown) as raised:
            invoke(adapter, tmp_path)
        assert key in raised.value.reason
        assert raised.value.exit_code == 0
        assert raised.value.stderr_tail == "validation detail"


def test_recipe_without_state_is_an_answer_not_unknown(runner):
    from cobox.hangar.app.manifest import RecipeHasNoFixture, refusal

    base = runner()
    raw = base.fixture_recipe("trial-suite").raw | {"state_file": None}
    unknown = []
    adapter = runner(
        {"fixture recipe": {"json": raw}}, on_unknown=lambda *args: unknown.append(args)
    )
    with pytest.raises(RecipeHasNoFixture) as raised:
        adapter.fixture_recipe("trial-suite")
    result = refusal(raised.value)
    assert result["blockers"][0]["code"] == "recipe_has_no_fixture"
    command = shlex.split(result["blockers"][0]["evidence"]["next_command"])
    assert command == [
        "cobox",
        "deploy",
        "--rev",
        "abc123",
        "--fork",
        "--source",
        str(base.checkout),
    ]
    assert unknown == []


@pytest.mark.parametrize("state_file", ["", " ", False, 42, [], {}])
def test_invalid_recipe_state_remains_unknown(runner, state_file):
    raw = runner().fixture_recipe("corpus").raw | {"state_file": state_file}
    with pytest.raises(AdapterUnknown, match="state_file"):
        runner({"fixture recipe": {"json": raw}}).fixture_recipe("corpus")


@pytest.mark.parametrize(("command", "invoke", "_timeout"), COMMANDS, ids=[c[0] for c in COMMANDS])
@pytest.mark.parametrize("explicit_null", [False, True], ids=["absent", "null"])
def test_optional_keys_and_unknown_keys(runner, tmp_path, command, invoke, _timeout, explicit_null):
    from dataclasses import MISSING

    from cobox.hangar.app.results import NOT_ANSWER_KEYS

    result = invoke(runner(), tmp_path)
    raw = result.raw.copy()
    for field in fields(result):
        if field.default is not MISSING and field.name not in NOT_ANSWER_KEYS:
            raw.pop(field.name, None)
            if explicit_null:
                raw[field.name] = None
    raw["future-field"] = {"anything": [None, {"opaque": True}]}
    actual = invoke(runner({command: {"json": raw}}), tmp_path)
    assert actual.raw == raw
    for field in fields(actual):
        if field.default is not MISSING and field.name not in NOT_ANSWER_KEYS:
            assert getattr(actual, field.name) is None


@pytest.mark.parametrize(
    ("command", "replacement", "key"),
    [
        ("describe", {"databases": {"": "db"}}, "database"),
        ("describe", {"databases": {"product": ""}}, "database"),
        ("describe", {"databases": {"product": 1}}, "databases.product"),
        ("describe", {"ports": {"web": True}}, "ports.web"),
        ("describe", {"qdrant": {}}, "qdrant.alias_prefix"),
        ("retarget check", {"qdrant": {"alias_prefix": "prefix"}}, "qdrant.collections"),
        (
            "describe",
            {"qdrant": {"alias_prefix": "prefix", "collections": [{"family": "docs", "spec": []}]}},
            "qdrant.collections[0].spec",
        ),
        ("ready", {"state": "gone"}, "state"),
        ("ready", {"stalled": "sometimes"}, "stalled"),
        ("ready", {"stalled": True}, "stalled"),
        ("ready", {"stalled": []}, "stalled"),
        ("retry", {"retried": "worker"}, "retried"),
        ("retry", {"retried": ["worker", 1]}, "retried[1]"),
        ("provider-check", {"result": "failed"}, "result"),
        ("fixture check-attached", {"status": "ok"}, "status"),
        ("discover", {"stacks": [{"instance": "dummy", "checkout": "/tmp"}]}, "stacks[0].pid"),
        ("discover", {"stacks": [{"instance": "dummy", "checkout": "/tmp", "pid": True}]}, "pid"),
        ("fixture recipe", {"timeouts": {"setup_s": 1, "prepare_s": 1}}, "timeouts.verify_s"),
        (
            "fixture recipe",
            {"timeouts": {"setup_s": True, "prepare_s": 1, "verify_s": 1}},
            "setup_s",
        ),
        ("fixture check", {"fixtures": [{"artifacts": "/tmp"}]}, "compatible"),
        (
            "fixture check",
            {
                "fixtures": [
                    {
                        "artifacts": "/tmp",
                        "compatible": False,
                        "blockers": [{}],
                        "qdrant_index_additions": [],
                    }
                ]
            },
            "blockers[0].code",
        ),
        ("selftest", {"checks": [{"name": "one"}]}, "checks[0].ok"),
    ],
)
def test_required_nested_types_and_values(runner, tmp_path, command, replacement, key):
    invoke = next(invoke for name, invoke, _ in COMMANDS if name == command)
    raw = invoke(runner(), tmp_path).raw | replacement
    with pytest.raises(AdapterUnknown) as raised:
        invoke(runner({command: {"json": raw}}), tmp_path)
    assert key in raised.value.reason


@pytest.mark.parametrize("stalled", ["retryable", "permanent", None])
def test_ready_stalled(runner, stalled):
    adapter = runner({"ready": {"json": {"schema": 1, "state": "starting", "stalled": stalled}}})
    assert adapter.ready("dummy").stalled == stalled


@pytest.mark.parametrize("retried", [[], ["runtime", "worker"]])
def test_retry_answer(runner, retried):
    adapter = runner({"retry": {"json": {"schema": 1, "retried": retried}}})
    assert adapter.retry("dummy").retried == retried


def test_call_and_raw_evidence_are_verbatim(runner):
    raw = {"schema": 1, "allowed": False, "evidence": {"nested": [None, {"future": "value"}]}}
    adapter = runner({"retarget check": {"json": raw}})
    assert adapter.call(["retarget", "check"], [], 1) == raw
    result = adapter.retarget_check(
        "dummy", adapter.checkout, namespace="recorded-ns", databases={"audit": "recorded-db"}
    )
    assert result.raw == raw
    assert result.evidence is result.raw["evidence"]


@pytest.mark.parametrize("routes", [[], {"future": {"route": "value"}}, None])
def test_provider_routes_are_opaque(runner, routes):
    raw = {"schema": 1, "result": "ok", "routes": routes}
    result = runner({"provider-check": {"json": raw}}).provider_check("dummy")
    assert result.raw == raw
    assert result.routes is result.raw["routes"]


@pytest.mark.parametrize(
    ("override", "reason", "code"),
    [
        (
            {"exit_code": 2},
            "adapter at abc123 rejected ready --instance dummy; "
            "rebase onto main if the adapter is older, or run cobox update if cobox is older",
            2,
        ),
        ({"exit_code": 7}, "adapter exited unsuccessfully", 7),
        ({"exit_code": 7, "json": {"schema": 1, "reason": "Qdrant timeout"}}, "Qdrant timeout", 7),
        (
            {"exit_code": 7, "json": {"schema": True, "reason": "untrusted"}},
            "adapter exited unsuccessfully",
            7,
        ),
        ({"exit_code": 7, "json": {"schema": 1, "reason": "x" * 5000}}, "x" * 200, 7),
        ({"stdout": "not json"}, "adapter stdout is not one JSON object", 0),
        ({"stdout": '{"schema": 1, "opaque": NaN}'}, "adapter stdout is not one JSON object", 0),
        ({"stdout": 'prefix\n{"schema": 1}'}, "adapter stdout is not one JSON object", 0),
        ({"stdout": '{"schema": 1}\n{"schema": 1}'}, "adapter stdout is not one JSON object", 0),
        ({"json": []}, "adapter stdout must be a JSON object", 0),
        ({"json": "string"}, "adapter stdout must be a JSON object", 0),
        ({"json": {"schema": 2}}, "adapter schema must be 1", 0),
        ({"json": {"schema": 0}}, "adapter schema must be 1", 0),
        ({"json": {"schema": True}}, "adapter schema must be 1", 0),
        ({"json": {"schema": 1.0}}, "adapter schema must be 1", 0),
        ({"json": {}}, "adapter schema must be 1", 0),
    ],
)
def test_unknown_diagnostics(runner, override, reason, code):
    tail = "ending stderr"
    adapter = runner({"ready": override | {"stderr": "x" * 5000 + tail}})
    with pytest.raises(AdapterUnknown) as raised:
        adapter.call(["ready"], ["--instance", "dummy"], 2)
    error = raised.value
    assert error.reason == reason
    assert error.subcommand == ["ready"]
    assert error.checkout == adapter.checkout
    assert error.sha == "abc123"
    assert error.exit_code == code
    assert error.stderr_tail == ("x" * 5000 + tail)[-4096:]
    argv = ["python3", "adapter.py", "ready", "--instance", "dummy"]
    assert error.repro == f"cd {shlex.quote(str(adapter.checkout))} && {shlex.join(argv)}"
    for value in (reason, "ready", str(adapter.checkout), "abc123", str(code), tail, error.repro):
        assert value in str(error)


def test_unknown_multiword_exit_two(runner):
    with pytest.raises(AdapterUnknown) as raised:
        runner({"fixture verify": {"exit_code": 2}}).fixture_verify("dummy", Path.cwd(), timeout=2)
    assert raised.value.reason.startswith("adapter at abc123 rejected fixture verify ")
    assert "rebase onto main" in raised.value.reason
    assert "cobox update" in raised.value.reason


def test_launch_failure_is_unknown(runner):
    base = runner()
    adapter = Adapter(replace(base.manifest, adapter=("./missing",)), base.checkout)
    with pytest.raises(AdapterUnknown) as raised:
        adapter.identity()
    assert raised.value.exit_code is None
    assert str(base.checkout / "missing") in raised.value.repro


@pytest.mark.parametrize("executable", [False, True])
def test_inspection_repro_runs_after_cleanup_at_original_revision(
    repository, tmp_path, monkeypatch, executable
):
    from cobox.hangar.app.runtime import at_revision

    repo, _, _ = repository
    repo = repo.rename(tmp_path / "app 'quoted' $literal")
    if executable:
        (repo / "adapter.py").chmod(0o755)
        (repo / "cobox.yaml").write_text(
            "schema: 1\napp: fakeapp\nsecrets: secrets.env\nadapter: ['./adapter.py']\n"
        )
        git(repo, "add", ".")
        git(repo, "commit", "-qm", "Executable adapter")
    sha = git(repo, "rev-parse", "HEAD")
    overrides = tmp_path / "overrides.json"
    overrides.write_text(json.dumps({"identity": {"exit_code": 7, "echo_argv": True}}))
    monkeypatch.setenv("FAKEAPP_OVERRIDES", str(overrides))
    before = git(repo, "worktree", "list", "--porcelain")
    flags = ["--label", "value 'quoted' $literal"]
    with (
        pytest.raises(AdapterUnknown) as raised,
        at_revision(repo, "HEAD", tmp_path / "state") as adapter,
    ):
        adapter.call(["identity"], flags, 2)
    error = raised.value
    assert not error.checkout.exists()
    assert str(error.checkout) not in error.repro
    assert sha in error.repro
    # HEAD moves after inspection; the repro must still run the inspected adapter.
    (repo / "adapter.py").write_text("raise RuntimeError('wrong revision')\n")
    git(repo, "commit", "-qam", "Move HEAD")
    result = subprocess.run(
        ["/bin/sh", "-c", error.repro], capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 7, result.stderr
    answer = json.loads(result.stdout)
    assert answer["identity"] == "fake:abc"
    assert answer["argv"] == ["identity", *flags]
    assert not Path(answer["cwd"]).exists()
    # Only the repository's HEAD changed; neither inspection left a worktree.
    assert (
        git(repo, "worktree", "list", "--porcelain").replace(git(repo, "rev-parse", "HEAD"), sha)
        == before
    )


@pytest.mark.parametrize("shell", ["/bin/sh", "/bin/bash"])
def test_inspection_repro_cleans_up_when_worktree_creation_fails(
    repository, tmp_path, monkeypatch, shell
):
    repo, _, _ = repository
    repo = repo.rename(tmp_path / "app 'quoted' $literal")
    before = git(repo, "worktree", "list", "--porcelain")
    adapter = Adapter(read_manifest(repo), repo, "0" * 40, inspection_repository=repo)
    error = adapter._unknown("test failure", ["identity"], [], 7, "")
    temporary = tmp_path / "temporary"
    temporary.mkdir()
    monkeypatch.setenv("TMPDIR", str(temporary))
    result = subprocess.run([shell, "-c", error.repro], capture_output=True, text=True, timeout=10)
    assert result.returncode != 0
    assert "invalid reference" in result.stderr
    assert "is not a working tree" not in result.stderr
    assert list(temporary.iterdir()) == []
    assert git(repo, "worktree", "list", "--porcelain") == before


def test_stdin_closed_and_kubeconfig_environment(runner, monkeypatch, tmp_path):
    monkeypatch.setenv("KUBECONFIG", "ambient")
    kubeconfig = tmp_path / "kube config"
    adapter = runner(
        {"ready": {"read_stdin": True, "echo_env": ["KUBECONFIG", "FAKEAPP_OVERRIDES"]}},
        kubeconfig=kubeconfig,
    )
    raw = adapter.call(["ready"], [], 1)
    assert raw["stdin"] == ""
    assert raw["environment"]["KUBECONFIG"] == str(kubeconfig)
    assert raw["environment"]["FAKEAPP_OVERRIDES"] == adapter.env["FAKEAPP_OVERRIDES"]
    assert os.environ["KUBECONFIG"] == "ambient"


def test_environment_is_copied_and_can_be_replaced(checkout, monkeypatch):
    monkeypatch.setenv("APP_TEST_ENV", "snapshot")
    default = Adapter(read_manifest(checkout), checkout)
    monkeypatch.setenv("APP_TEST_ENV", "later")
    assert default.env["APP_TEST_ENV"] == "snapshot"
    env = {"PATH": os.environ["PATH"], "KUBECONFIG": "from-caller"}
    explicit = Adapter(read_manifest(checkout), checkout, env=env)
    env["KUBECONFIG"] = "changed"
    assert explicit.env["KUBECONFIG"] == "from-caller"
    assert explicit.env["PATH"].endswith(os.pathsep + os.environ["PATH"])
    assert env == {"PATH": os.environ["PATH"], "KUBECONFIG": "changed"}
    assert explicit.ready("dummy").state == "ready"


@pytest.mark.serial
def test_timeout_kills_process_group(runner, tmp_path):
    parent_file, child_file = tmp_path / "parent.pid", tmp_path / "child.pid"
    adapter = runner(
        {
            "ready": {
                "sleep": 60,
                "record_pid": str(parent_file),
                "child_pid": str(child_file),
                "stderr": "waiting",
            }
        }
    )
    start = time.monotonic()
    try:
        with pytest.raises(AdapterUnknown) as raised:
            adapter.call(["ready"], [], 1)
        assert time.monotonic() - start < 5
        assert raised.value.exit_code is None
        assert raised.value.stderr_tail == "waiting"
        assert "timed out" in raised.value.reason
        parent, child = int(parent_file.read_text()), int(child_file.read_text())
        assert not Path(f"/proc/{parent}").exists()
        deadline = time.monotonic() + 2
        while True:
            # A killed orphan can remain a zombie until the container reaps it.
            try:
                state = Path(f"/proc/{child}/stat").read_text().split()[2]
            except (FileNotFoundError, ProcessLookupError):
                break
            if state == "Z":
                break
            assert time.monotonic() < deadline, "adapter descendant survived timeout"
            time.sleep(0.01)
    finally:
        # Also keep the test contained if an assertion exposes a runner bug.
        for pid_file in (parent_file, child_file):
            if pid_file.exists():
                with suppress(ProcessLookupError):
                    os.kill(int(pid_file.read_text()), 9)


@pytest.mark.parametrize("escape", ["absolute", "relative", "symlink", "directory"])
def test_attach_state_must_be_inside_directory(runner, tmp_path, escape):
    directory = tmp_path / "artifacts"
    directory.mkdir()
    outside = tmp_path / "outside.json"
    if escape == "symlink":
        (directory / "link").symlink_to(outside)
        state = str(directory / "link")
    elif escape == "absolute":
        state = str(outside)
    elif escape == "relative":
        state = "../outside.json"
    else:
        state = str(directory)
    adapter = runner({"fixture attach-state": {"json": {"schema": 1, "state_file": state}}})
    with pytest.raises(AdapterUnknown) as raised:
        adapter.fixture_attach_state("dummy", directory)
    assert raised.value.reason == "state_file must be inside --dir"


def test_attach_state_resolves_directory_symlink(runner, tmp_path):
    directory = tmp_path / "artifacts"
    directory.mkdir()
    link = tmp_path / "link"
    link.symlink_to(directory, target_is_directory=True)
    assert Path(runner().fixture_attach_state("dummy", link).state_file) == directory / "state.json"


def test_start_argv_does_not_run_and_relative_executable(checkout, tmp_path):
    script = checkout / "adapter.py"
    script.chmod(0o755)
    manifest = replace(read_manifest(checkout), adapter=("./adapter.py",))
    adapter = Adapter(manifest, checkout)
    assert adapter.start_argv("dummy", True) == [
        str(checkout / "adapter.py"),
        "start",
        "--instance",
        "dummy",
        "--release",
    ]
    assert adapter.start_argv("dummy", False)[-2:] == ["--instance", "dummy"]
    assert adapter.identity().identity == "fake:abc"
    # Broken interpreter would fail if start_argv tried to run anything.
    broken = Adapter(replace(manifest, adapter=(str(tmp_path / "missing"),)), checkout)
    assert broken.start_argv("dummy") == [str(tmp_path / "missing"), "start", "--instance", "dummy"]
    normal = Adapter(read_manifest(checkout), checkout)
    assert normal.start_argv("dummy")[:2] == ["python3", "adapter.py"]


@pytest.mark.parametrize("fail", [False, True])
def test_inspection_detached_and_cleanup_even_on_exception(repository, tmp_path, fail):
    repo, _, sha = repository
    root = tmp_path / "inspections"
    before = git(repo, "worktree", "list", "--porcelain")

    class CallerError(Exception):
        pass

    path = None
    try:
        with inspection(repo, "HEAD", root) as path:
            assert path.is_dir()
            assert path.name.startswith(sha[:12] + "-")
            assert git(path, "rev-parse", "HEAD") == sha
            assert git(path, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD"
            assert read_manifest(path).app == "fakeapp"
            (path / "untracked").write_text("force cleanup")
            if fail:
                raise CallerError("caller failed")
    except CallerError:
        assert fail
    assert path is not None and not path.exists()
    assert git(repo, "worktree", "list", "--porcelain") == before
    assert not list(root.iterdir())


def test_inspection_uses_unique_worktrees(repository, tmp_path):
    repo, _, sha = repository
    with inspection(repo, sha, tmp_path / "inspections") as first:
        with inspection(repo, sha, tmp_path / "inspections") as second:
            assert first != second
            assert first.is_dir() and second.is_dir()
        assert not second.exists()
    assert not first.exists()


def test_inspection_refuses_before_creating_anything(repository, tmp_path):
    repo, old, _ = repository
    before = git(repo, "worktree", "list", "--porcelain")
    root = tmp_path / "not-created"
    with pytest.raises(AppContractError) as raised, inspection(repo, old, root):
        pytest.fail("inspection must not yield")
    assert str(raised.value) == f"revision {old} has no cobox.yaml; rebase onto main"
    assert not root.exists()
    assert git(repo, "worktree", "list", "--porcelain") == before


def test_inspection_refuses_unsupported_schema(repository, tmp_path):
    repo, _, _ = repository
    (repo / "cobox.yaml").write_text("schema: 2\n")
    git(repo, "commit", "-qam", "Unsupported schema")
    root = tmp_path / "not-created"
    with pytest.raises(AppContractError), inspection(repo, "HEAD", root):
        pytest.fail("inspection must not yield")
    assert not root.exists()


def test_fakeapp_start_has_no_json(checkout):
    result = subprocess.run(
        [sys.executable, "adapter.py", "start", "--instance", "dummy"],
        cwd=checkout,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=True,
    )
    assert result.stdout == b""


@pytest.mark.parametrize("key,value", [("configuration_default", "true"), ("qdrant_url", 42)])
def test_ready_optional_fields_reject_wrong_types(runner, key, value):
    with pytest.raises(AdapterUnknown, match=key):
        runner({"ready": {"json": {"schema": 1, "state": "ready", key: value}}}).ready("dummy")


def test_discover_optional_port_is_typed(runner):
    answer = {
        "schema": 1,
        "stacks": [{"instance": "dummy", "checkout": "/app", "pid": 123, "ui_port": "unsafe"}],
    }
    with pytest.raises(AdapterUnknown, match="ui_port"):
        runner({"discover": {"json": answer}}).discover()


def test_concurrent_inspections_never_prune_each_others_worktrees(app_repo, app_revision, tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    from cobox.hangar.app.inspection import inspection

    def inspect(index):
        for _ in range(20):
            with inspection(app_repo, app_revision, tmp_path / "insp") as checkout:
                assert (checkout / "cobox.yaml").exists()
        return index

    with ThreadPoolExecutor(max_workers=16) as pool:
        assert sorted(pool.map(inspect, range(16))) == list(range(16))
    listed = subprocess.run(
        ["git", "-C", str(app_repo), "worktree", "list", "--porcelain"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    assert listed.count("worktree ") == 1


def test_missing_revision_is_distinct_from_missing_manifest(repository):
    repo, old, _ = repository
    with pytest.raises(AppContractError) as error:
        read_manifest_at(repo, "does-not-exist")
    assert str(error.value) == (
        f"revision does-not-exist is not in {repo}; fetch it there or pass --repo/--source "
        "with a checkout that has it"
    )
    with pytest.raises(
        AppContractError,
        match=f"revision {old} has no cobox.yaml; rebase onto main",
    ):
        read_manifest_at(repo, old)


@pytest.mark.parametrize(("command", "invoke", "_timeout"), COMMANDS, ids=[c[0] for c in COMMANDS])
def test_answers_carry_stderr_tail_that_json_cannot_set(
    runner, tmp_path, command, invoke, _timeout
):
    result = invoke(runner(), tmp_path)
    raw = {**result.raw, "stderr_tail": "forged"}
    actual = invoke(runner({command: {"json": raw, "stderr": "real detail"}}), tmp_path)
    assert actual.stderr_tail == "real detail"


def test_adapter_streams_stderr_live_while_isolating_stdout_json(checkout, tmp_path):
    gate = tmp_path / "release.gate"
    script = checkout / "streaming_adapter.py"
    script.write_text(
        "import json, sys, time\n"
        "from pathlib import Path\n"
        "gate = Path(sys.argv[1])\n"
        "sys.stderr.write('step 1: importing companies\\n')\n"
        "sys.stderr.flush()\n"
        "deadline = time.monotonic() + 10\n"
        "while not gate.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "assert gate.exists(), 'stderr line was not streamed live before exit'\n"
        "sys.stderr.write('step 2: settling €\\n')\n"
        "sys.stderr.flush()\n"
        "print(json.dumps({'schema': 1, 'ok': True, 'details': {'count': 42}}))\n"
    )
    (checkout / "cobox.yaml").write_text(
        f"schema: 1\napp: fakeapp\nadapter: [python3, {script.name}, {gate}]\n"
    )
    chunks: list[str] = []

    def on_stderr(text: str) -> None:
        chunks.append(text)
        if "step 1: importing companies\n" in text:
            gate.write_text("go\n")

    adapter = Adapter(
        read_manifest(checkout),
        checkout,
        "abc123",
        check_effect=lambda *_: None,
        stderr_sink=on_stderr,
    )
    answer = adapter.fixture_prepare("dummy", tmp_path, "fx-1", timeout=15)
    assert answer.ok is True
    assert answer.details == {"count": 42}
    assert "".join(chunks) == "step 1: importing companies\nstep 2: settling €\n"
    assert answer.stderr_tail == "step 1: importing companies\nstep 2: settling €\n"


def test_adapter_streaming_preserves_bounded_tail_and_timeout_cleanup(runner, tmp_path):
    streamed: list[str] = []
    tail = "ending stderr\n"
    long_line = "x" * 10000 + "\n" + tail
    adapter = runner(
        {"fixture prepare": {"exit_code": 7, "stderr": long_line}},
        stderr_sink=streamed.append,
    )
    with pytest.raises(AdapterUnknown) as raised:
        adapter.fixture_prepare("dummy", tmp_path, "fx-1", timeout=10)
    assert raised.value.exit_code == 7
    assert raised.value.stderr_tail == long_line.encode()[-4096:].decode()
    assert "".join(streamed) == long_line

    # Timeout while streaming still kills descendants and retains stderr tail.
    child_file = tmp_path / "child.pid"
    timed_chunks: list[str] = []
    slow = runner(
        {"ready": {"sleep": 5, "child_pid": str(child_file), "stderr": "still running\n"}},
        stderr_sink=timed_chunks.append,
    )
    with pytest.raises(AdapterUnknown) as timeout_err:
        slow._run(["ready"], ["--instance", "dummy"], 0.25)
    assert "timed out" in timeout_err.value.reason
    assert timeout_err.value.stderr_tail == "still running\n"
    assert "".join(timed_chunks) == "still running\n"
    if child_file.exists():
        child_pid = int(child_file.read_text())
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        with suppress(ProcessLookupError):
            os.kill(child_pid, 0)
            pytest.fail("adapter descendant survived streaming timeout")


def test_adapter_streaming_bounds_oversized_stdout_and_kills_process(
    checkout, tmp_path, monkeypatch
):
    from cobox.hangar.app import adapter as adapter_module

    monkeypatch.setattr(adapter_module, "MAX_STDOUT_BYTES", 2048)
    child_file = tmp_path / "child.pid"
    script = checkout / "noisy_stdout_adapter.py"
    script.write_text(
        "import subprocess, sys, time\n"
        "from pathlib import Path\n"
        "subprocess.Popen([\n"
        "    sys.executable, '-c',\n"
        "    'import os, sys, time; from pathlib import Path; '\n"
        "    'Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)',\n"
        "    sys.argv[1],\n"
        "])\n"
        "sys.stderr.write('before runaway stdout\\n')\n"
        "sys.stderr.flush()\n"
        "deadline = time.monotonic() + 5\n"
        "while not Path(sys.argv[1]).exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.01)\n"
        "while True:\n"
        "    sys.stdout.buffer.write(b'x' * 1024)\n"
        "    sys.stdout.buffer.flush()\n"
    )
    (checkout / "cobox.yaml").write_text(
        f"schema: 1\napp: fakeapp\nadapter: [python3, {script.name}, {child_file}]\n"
    )
    streamed: list[str] = []
    adapter = Adapter(
        read_manifest(checkout),
        checkout,
        "abc123",
        check_effect=lambda *_: None,
        stderr_sink=streamed.append,
    )
    with pytest.raises(AdapterUnknown) as raised:
        adapter.fixture_prepare("dummy", tmp_path, "fx-1", timeout=10)
    assert "adapter stdout exceeded 2048 bytes" in raised.value.reason
    assert "before runaway stdout" in raised.value.stderr_tail
    assert "before runaway stdout\n" in "".join(streamed)

    child_pid = int(child_file.read_text())
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        try:
            os.kill(child_pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.02)
    with suppress(ProcessLookupError):
        os.kill(child_pid, 0)
        pytest.fail("adapter descendant survived oversized stdout abort")


def test_adapter_streaming_kills_descendant_when_sink_raises_after_parent_exits(checkout, tmp_path):
    parent_file = tmp_path / "parent.pid"
    child_file = tmp_path / "child.pid"
    script = checkout / "orphan_descendant_adapter.py"
    script.write_text(
        "import os, subprocess, sys, time\n"
        "from pathlib import Path\n"
        "Path(sys.argv[1]).write_text(str(os.getpid()))\n"
        "subprocess.Popen([\n"
        "    sys.executable, '-c',\n"
        "    'import os, sys, time; from pathlib import Path; '\n"
        "    'Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)',\n"
        "    sys.argv[2],\n"
        "])\n"
        "deadline = time.monotonic() + 5\n"
        "while not Path(sys.argv[2]).exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.01)\n"
        "sys.stderr.write('trigger-sink-error\\n')\n"
        "sys.stderr.flush()\n"
        "sys.exit(0)\n"
    )
    (checkout / "cobox.yaml").write_text(
        f"schema: 1\napp: fakeapp\nadapter: [python3, {script.name}, {parent_file}, {child_file}]\n"
    )

    def failing_sink(text: str) -> None:
        if "trigger-sink-error" in text:
            # Wait until the direct adapter process has already exited (zombie state),
            # while its descendant still holds stderr open, before raising.
            parent_pid = int(parent_file.read_text())
            wait_deadline = time.monotonic() + 3
            while time.monotonic() < wait_deadline:
                try:
                    stat = Path(f"/proc/{parent_pid}/stat").read_text()
                    if stat.rsplit(")", 1)[1].split()[0] == "Z":
                        break
                except OSError:
                    break
                time.sleep(0.01)
            raise RuntimeError("sink failed")

    adapter = Adapter(
        read_manifest(checkout),
        checkout,
        "abc123",
        check_effect=lambda *_: None,
        stderr_sink=failing_sink,
    )
    with pytest.raises(RuntimeError, match="sink failed"):
        adapter.fixture_prepare("dummy", tmp_path, "fx-1", timeout=10)

    child_pid = int(child_file.read_text())
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        try:
            os.kill(child_pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.02)
    with suppress(ProcessLookupError):
        os.kill(child_pid, 0)
        pytest.fail("adapter descendant survived stderr_sink exception after parent exit")


def test_adapter_streaming_returns_promptly_when_background_helper_inherits_stderr(
    checkout, tmp_path
):
    child_file = tmp_path / "bg.pid"
    script = checkout / "bg_helper_adapter.py"
    script.write_text(
        "import json, subprocess, sys, time\n"
        "from pathlib import Path\n"
        "proc = subprocess.Popen(\n"
        "    [sys.executable, '-c', 'import time; time.sleep(60)'],\n"
        "    stdin=subprocess.DEVNULL,\n"
        "    stdout=subprocess.DEVNULL,\n"
        ")\n"
        "Path(sys.argv[1]).write_text(str(proc.pid))\n"
        "sys.stderr.write('adapter progress before exit\\n')\n"
        "sys.stderr.flush()\n"
        "print(json.dumps({'schema': 1, 'ok': True, 'details': {'bg': True}}))\n"
    )
    (checkout / "cobox.yaml").write_text(
        f"schema: 1\napp: fakeapp\nadapter: [python3, {script.name}, {child_file}]\n"
    )
    streamed: list[str] = []
    adapter = Adapter(
        read_manifest(checkout),
        checkout,
        "abc123",
        check_effect=lambda *_: None,
        stderr_sink=streamed.append,
    )
    started = time.monotonic()
    try:
        answer = adapter.fixture_prepare("dummy", tmp_path, "fx-1", timeout=30)
        elapsed = time.monotonic() - started
        assert elapsed < 2.0, f"streaming hung waiting on background helper stderr ({elapsed:.2f}s)"
        assert answer.ok is True
        assert answer.details == {"bg": True}
        assert "adapter progress before exit\n" in "".join(streamed)
        assert "adapter progress before exit" in answer.stderr_tail
    finally:
        if child_file.exists():
            with suppress(ProcessLookupError, ValueError):
                os.kill(int(child_file.read_text()), 9)


def test_adapter_streaming_wraps_sink_oserror_as_adapter_unknown_and_kills_descendant(
    checkout, tmp_path
):
    import errno

    child_file = tmp_path / "child.pid"
    script = checkout / "sink_oserror_adapter.py"
    script.write_text(
        "import subprocess, sys, time\n"
        "from pathlib import Path\n"
        "subprocess.Popen([\n"
        "    sys.executable, '-c',\n"
        "    'import os, sys, time; from pathlib import Path; '\n"
        "    'Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)',\n"
        "    sys.argv[1],\n"
        "])\n"
        "deadline = time.monotonic() + 5\n"
        "while not Path(sys.argv[1]).exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.01)\n"
        "sys.stderr.write('trigger-io-error\\n')\n"
        "sys.stderr.flush()\n"
        "time.sleep(60)\n"
    )
    (checkout / "cobox.yaml").write_text(
        f"schema: 1\napp: fakeapp\nadapter: [python3, {script.name}, {child_file}]\n"
    )
    observed: list[tuple[AdapterUnknown, str]] = []

    def failing_io_sink(text: str) -> None:
        if "trigger-io-error" in text:
            raise OSError(errno.ENOSPC, "No space left on device")

    adapter = Adapter(
        read_manifest(checkout),
        checkout,
        "abc123",
        check_effect=lambda *_: None,
        on_unknown=lambda err, subject: observed.append((err, subject)),
        stderr_sink=failing_io_sink,
    )
    with pytest.raises(AdapterUnknown) as raised:
        adapter.fixture_prepare("dummy", tmp_path, "fx-1", timeout=10)
    assert "adapter stderr stream failed" in raised.value.reason
    assert "No space left on device" in raised.value.reason
    assert len(observed) == 1 and observed[0][1] == "dummy"

    child_pid = int(child_file.read_text())
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        try:
            os.kill(child_pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.02)
    with suppress(ProcessLookupError):
        os.kill(child_pid, 0)
        pytest.fail("adapter descendant survived stderr_sink OSError")
