from __future__ import annotations

import json
import os
import shlex
import shutil
import stat
import subprocess
from dataclasses import replace
from pathlib import Path

import pytest

from cobox.core import shell
from cobox.core.config import load_config
from cobox.core.kubernetes import pin_kubeconfig
from cobox.core.units import systemd_command
from cobox.hangar import deploy


@pytest.fixture
def source(config, tmp_path, monkeypatch):
    # Use the pinned kubectl's offline config commands, bypassing the default shim.
    monkeypatch.setenv("PATH", os.pathsep.join(os.environ["PATH"].split(os.pathsep)[1:]))
    path = tmp_path / "source.json"
    path.write_text(
        json.dumps(
            {
                "apiVersion": "v1",
                "kind": "Config",
                "current-context": "remote",
                "contexts": [
                    {"name": name, "context": {"cluster": name, "user": name}}
                    for name in ("microk8s", "remote")
                ],
                "clusters": [
                    {"name": name, "cluster": {"server": server}}
                    for name, server in (
                        ("microk8s", "https://127.0.0.1:16443"),
                        ("remote", "https://192.0.2.123:6443"),
                    )
                ],
                "users": [
                    {"name": name, "user": {"token": name}} for name in ("microk8s", "remote")
                ],
            }
        )
    )
    monkeypatch.setenv("KUBECONFIG", str(path))
    return replace(config, kubeconfig=path)


def test_pin_ignores_ambient_context_and_replaces_private_file(source):
    path = source.state_dir / "kubeconfig"
    path.parent.mkdir(parents=True)
    path.write_text("stale")
    path.chmod(0o644)
    for _ in range(2):
        pin_kubeconfig(source)
        assert os.environ["KUBECONFIG"] == str(path)
        result = shell.run(["kubectl", "config", "view", "--raw", "-o", "json"])
        pinned = json.loads(result.stdout)
        assert pinned["current-context"] == "microk8s"
        for field in ("contexts", "clusters", "users"):
            assert [item["name"] for item in pinned[field]] == ["microk8s"]
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert list(path.parent.iterdir()) == [path]


def test_pin_holds_when_kubectl_wrapper_replaces_kubeconfig(source, tmp_path, monkeypatch):
    # MicroK8s's snap kubectl exports its own KUBECONFIG before running kubectl,
    # so only an explicit --kubeconfig flag reaches the real binary.
    ambient = tmp_path / "ambient.json"
    ambient.write_text(
        json.dumps(
            {
                "apiVersion": "v1",
                "kind": "Config",
                "current-context": "microk8s",
                "contexts": [
                    {"name": "microk8s", "context": {"cluster": "microk8s-cluster", "user": "a"}}
                ],
                "clusters": [
                    {"name": "microk8s-cluster", "cluster": {"server": "https://127.0.0.1:1"}}
                ],
                "users": [{"name": "a", "user": {"token": "ambient"}}],
            }
        )
    )
    wrapper = tmp_path / "snap-bin" / "kubectl"
    wrapper.parent.mkdir()
    wrapper.write_text(
        f'#!/bin/sh\nexport KUBECONFIG={ambient}\nexec {shutil.which("kubectl")} "$@"\n'
    )
    wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", f"{wrapper.parent}{os.pathsep}{os.environ['PATH']}")
    pin_kubeconfig(source)
    result = shell.run(["kubectl", "config", "view", "--raw", "-o", "json"])
    pinned = json.loads(result.stdout)
    assert [item["name"] for item in pinned["clusters"]] == ["microk8s"]
    assert pinned["clusters"][0]["cluster"]["server"] == "https://127.0.0.1:16443"


@pytest.mark.parametrize(
    "argv,env,expected",
    [
        (["kubectl", "get", "ns"], {}, ["--kubeconfig=/pinned", "get", "ns"]),
        (["/usr/bin/kubectl", "get", "ns"], {}, ["--kubeconfig=/pinned", "get", "ns"]),
        (
            ["kubectl", "get", "ns"],
            {"KUBECONFIG": "/explicit"},
            ["--kubeconfig=/explicit", "get", "ns"],
        ),
        (["kubectl", "--kubeconfig=/given", "get"], {}, ["--kubeconfig=/given", "get"]),
        (["kubectl", "--kubeconfig", "/given"], {}, ["--kubeconfig", "/given"]),
        (
            ["kubectl", "get", "ns"],
            {"KUBECONFIG": f"/first{os.pathsep}/second"},
            ["get", "ns"],
        ),
        (
            ["kubectl", "exec", "pod", "--", "tool", "--kubeconfig=/inside"],
            {},
            ["--kubeconfig=/pinned", "exec", "pod", "--", "tool", "--kubeconfig=/inside"],
        ),
    ],
)
def test_kubectl_calls_pass_kubeconfig_explicitly(tmp_path, monkeypatch, argv, env, expected):
    fake = tmp_path / "fake-bin" / "kubectl"
    fake.parent.mkdir()
    fake.write_text('#!/bin/sh\nfor arg in "$@"; do printf \'%s\\n\' "$arg"; done\n')
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake.parent}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("KUBECONFIG", "/pinned")
    argv = [str(fake) if arg == "/usr/bin/kubectl" else arg for arg in argv]
    assert shell.run(argv, env=env or None).stdout.splitlines() == expected


@pytest.mark.parametrize("kubeconfig", [None, "", f"/first{os.pathsep}/second"])
def test_kubectl_call_without_single_kubeconfig_is_unchanged(tmp_path, monkeypatch, kubeconfig):
    fake = tmp_path / "fake-bin" / "kubectl"
    fake.parent.mkdir()
    fake.write_text('#!/bin/sh\nprintf "%s\\n" "$*"\n')
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake.parent}{os.pathsep}{os.environ['PATH']}")
    if kubeconfig is None:
        monkeypatch.delenv("KUBECONFIG", raising=False)
    else:
        monkeypatch.setenv("KUBECONFIG", kubeconfig)
    assert shell.run(["kubectl", "get", "ns"]).stdout == "get ns\n"


@pytest.mark.parametrize(
    "context,server",
    [
        ("remote", "https://192.0.2.123:6443"),
        ("missing", "<missing>"),
        ("broken", "<missing>"),
    ],
)
def test_refuses_remote_or_missing_context_and_cluster(source, context, server):
    data = json.loads(source.kubeconfig.read_text())
    data["contexts"].append({"name": "broken", "context": {"cluster": "absent"}})
    source.kubeconfig.write_text(json.dumps(data))
    with pytest.raises(SystemExit) as error:
        pin_kubeconfig(replace(source, kube_context=context))
    message = str(error.value)
    assert context in message and server in message
    assert "fix kubeconfig and kube_context in cobox settings" in message
    assert "\n" not in message
    assert not source.state_dir.exists()


def test_deployment_unit_gets_pinned_file(config, ledger, managed, monkeypatch):
    row = managed()
    calls = []
    monkeypatch.setattr(
        shell,
        "run",
        lambda argv, **kw: calls.append(argv) or type("Result", (), {"returncode": 0})(),
    )
    monkeypatch.setenv("KUBECONFIG", "/ambient/remote")
    deploy.launch(config, {"instance": row.instance}, "own-deployment")
    assert f"--setenv=KUBECONFIG={config.state_dir / 'kubeconfig'}" in calls[0]


@pytest.mark.parametrize("child", ["adapter", "unit"])
@pytest.mark.parametrize("flags", [[], ["--kubeconfig=/explicit"], ["--kubeconfig", "/explicit"]])
def test_children_pass_pin_through_hostile_wrapper(
    config, ledger, tmp_path, monkeypatch, child, flags
):
    from cobox.hangar.app import Adapter, read_manifest

    wrapper = tmp_path / "snap bin" / "kubectl"
    wrapper.parent.mkdir()
    wrapper.write_text('#!/bin/sh\nexport KUBECONFIG=/wrong\nprintf "%s\\n" "$KUBECONFIG" "$@"\n')
    wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", f"{wrapper.parent}:{os.environ['PATH']}")
    pin = config.state_dir / "kubeconfig"
    if child == "adapter":
        manifest = read_manifest(Path(__file__).parent / "fixtures/fakeapp")
        adapter = Adapter(manifest, tmp_path, kubeconfig=pin)
        result = subprocess.run(
            ["/bin/sh", "-c", 'exec kubectl "$@"', "probe", *flags, "get", "ns"],
            env=adapter.env,
            capture_output=True,
            text=True,
            check=True,
        )
    else:
        command = systemd_command(
            config, "pin-test", tmp_path / "job.log", ["kubectl", *flags, "get", "ns"]
        )
        environment = dict(os.environ)
        for arg in command:
            if arg.startswith("--setenv="):
                key, value = arg.removeprefix("--setenv=").split("=", 1)
                environment[key] = value
        result = subprocess.run(
            command[command.index("--") + 1 :],
            env=environment,
            capture_output=True,
            text=True,
            check=True,
        )
    assert result.stdout.splitlines() == [
        "/wrong",
        *(flags or [f"--kubeconfig={pin}"]),
        "get",
        "ns",
    ]


def test_child_wrapper_resolves_empty_path_entry_without_recursion(tmp_path):
    from cobox.hangar.app import Adapter, read_manifest

    backend = tmp_path / "kubectl"
    backend.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    backend.chmod(0o755)
    manifest = read_manifest(Path(__file__).parent / "fixtures/fakeapp")
    adapter = Adapter(manifest, tmp_path, env={"PATH": "", "KUBECONFIG": "/pin"})
    result = subprocess.run(
        ["/bin/sh", "-c", "exec kubectl version"],
        cwd=tmp_path,
        env=adapter.env,
        capture_output=True,
        text=True,
        check=True,
        timeout=2,
    )
    assert result.stdout.splitlines() == ["--kubeconfig=/pin", "version"]


@pytest.mark.parametrize("chain", ["copies", "absolute-shim"])
@pytest.mark.parametrize("backend", [True, False])
def test_child_wrapper_lookup_terminates(tmp_path, chain, backend):
    from cobox.core.kubernetes import KUBECTL_BIN

    first = tmp_path / "first wrapper" / "kubectl"
    first.parent.mkdir()
    shutil.copy2(KUBECTL_BIN / "kubectl", first)
    second = tmp_path / "second wrapper" / "kubectl"
    second.parent.mkdir()
    if chain == "copies":
        shutil.copy2(first, second)
    else:
        second.write_text(f'#!/bin/sh\nexec {shlex.quote(str(first))} "$@"\n')
        second.chmod(0o755)
    paths = [str(first.parent), str(second.parent)]
    if backend:
        real = tmp_path / "backend" / "kubectl"
        real.parent.mkdir()
        real.write_text('#!/bin/sh\nprintf "%s\\n" "$PATH" "$@"\n')
        real.chmod(0o755)
        paths.append(str(real.parent))
    path = os.pathsep.join(paths)
    result = subprocess.run(
        [str(first), "version"],
        env={"PATH": path, "KUBECONFIG": "/pin"},
        capture_output=True,
        text=True,
        timeout=2,
    )
    if backend:
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines() == [path, "--kubeconfig=/pin", "version"]
    else:
        assert result.returncode == 127
        assert "kubectl is missing from PATH" in result.stderr
        assert "next:" in result.stderr


@pytest.mark.parametrize(
    "setting,value", [("kube_context", '""'), ("kube_context", "42"), ("kubeconfig", '"relative"')]
)
def test_settings_validation(tmp_path, setting, value):
    path = tmp_path / "config.toml"
    path.write_text(f'repository = "/work/appa"\n{setting} = {value}\n')
    with pytest.raises(ValueError, match=setting):
        load_config(path)
