"""Unit tests for ContainerStack runtime, Docker ownership, policy guards, and doctor checks."""

from __future__ import annotations

import json
import subprocess
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_pause import deployment, job

from cobox.core import doctor, infra, ownership, port_reservations, runtimes, supervisor
from cobox.core.config import load_config
from cobox.hangar import adopt, reclaim
from cobox.hangar.app.manage import app_verify
from cobox.hangar.app.results import Describe, parse_result
from cobox.hangar.discovery import Discovery
from cobox.hangar.pause import pause_deployment
from cobox.hangar.resume import resume_deployment


class FakeDocker:
    """In-memory stand-in for `docker` CLI commands used by ContainerStack and ownership."""

    def __init__(self) -> None:
        self.networks: dict[str, dict] = {}
        self.containers: dict[str, dict] = {}
        self.images: dict[str, dict] = {}
        self.calls: list[list[str]] = []
        self.stop_behavior: dict[str, dict] = {}
        self.fail_inspect: bool = False
        self.custom_error: str | None = None

    def add_network(
        self,
        name: str,
        *,
        labels: dict[str, str] | None = None,
        driver: str = "bridge",
        subnet: str | None = None,
        subnets: list[str] | None = None,
    ) -> None:
        all_subnets = list(subnets or [])
        if subnet:
            all_subnets.append(subnet)
        ipam = {"Config": [{"Subnet": s} for s in all_subnets]}
        self.networks[name] = {
            "Name": name,
            "Driver": driver,
            "Labels": dict(labels) if labels is not None else {},
            "IPAM": ipam,
        }

    def add_container(
        self,
        cid: str,
        name: str,
        *,
        network: str,
        labels: dict[str, str] | None = None,
        restart: str = "no",
        ports: dict[str, list[dict[str, str]]] | None = None,
        mounts: list[dict] | None = None,
        tmpfs: dict[str, str] | None = None,
        config_volumes: dict[str, dict] | None = None,
        image: str = "myapp:dev",
        running: bool = True,
        exit_code: int = 0,
        oom_killed: bool = False,
        extra_networks: dict[str, list[str]] | None = None,
    ) -> None:
        networks = {network: {"Aliases": []}}
        for extra_net, aliases in (extra_networks or {}).items():
            networks[extra_net] = {"Aliases": list(aliases)}
        self.containers[cid] = {
            "Id": cid,
            "Name": f"/{name.lstrip('/')}",
            "Image": image,
            "Config": {
                "Image": image,
                "Labels": dict(labels) if labels is not None else {},
                "Volumes": dict(config_volumes) if config_volumes is not None else {},
            },
            "HostConfig": {
                "RestartPolicy": {"Name": restart, "MaximumRetryCount": 0},
                "PortBindings": dict(ports or {}),
                "Tmpfs": dict(tmpfs) if tmpfs is not None else {},
            },
            "NetworkSettings": {
                "Networks": networks,
                "Ports": dict(ports or {}),
            },
            "Mounts": list(mounts or []),
            "State": {
                "Running": running,
                "ExitCode": exit_code,
                "OOMKilled": oom_killed,
            },
        }

    def _result(self, returncode: int = 0, stdout: str = "", stderr: str = ""):
        return subprocess.CompletedProcess(["docker"], returncode, stdout, stderr)

    def _resolve_container(self, ref: str) -> tuple[str | None, dict | None]:
        if ref in self.containers:
            return ref, self.containers[ref]
        for cid, info in self.containers.items():
            if info["Name"].lstrip("/") == ref.lstrip("/") or cid.startswith(ref):
                return cid, info
        return None, None

    def _network_payload(self, name: str) -> dict:
        net = dict(self.networks[name])
        attached = {
            cid: {"Name": info["Name"].lstrip("/")}
            for cid, info in self.containers.items()
            if name in (info.get("NetworkSettings", {}).get("Networks") or {})
            and (info.get("State") or {}).get("Running")
        }
        net["Containers"] = attached
        return net

    def run(self, argv: list[str], **_kwargs):
        self.calls.append(list(argv))
        if Path(argv[0]).name != "docker":
            if Path(argv[0]).name == "systemctl":
                if "Environment" in argv:
                    return self._result(0, getattr(self, "unit_env", ""))
                return self._result(0, "LoadState=not-found\nActiveState=inactive\n")
            if Path(argv[0]).name == "git":
                return subprocess.run(argv, capture_output=True, text=True)
            raise AssertionError(f"unexpected command: {argv}")
        args = argv[1:]
        if self.custom_error:
            return self._result(1, "", self.custom_error)
        if self.fail_inspect and (args[:1] == ["inspect"] or args[:2] == ["network", "inspect"]):
            return self._result(1, "", "Cannot connect to the Docker daemon")

        if args[:2] == ["network", "create"]:
            labels: dict[str, str] = {}
            driver = "bridge"
            idx = 2
            while idx < len(args) - 1:
                if args[idx] == "--driver":
                    driver = args[idx + 1]
                    idx += 2
                elif args[idx] == "--label":
                    k, v = args[idx + 1].split("=", 1)
                    labels[k] = v
                    idx += 2
                else:
                    idx += 1
            name = args[-1]
            if name in self.networks:
                return self._result(
                    1, "", f"Error response from daemon: network {name} already exists"
                )
            self.add_network(name, labels=labels, driver=driver)
            return self._result(0, f"net-{name}\n")

        if args[:2] == ["network", "inspect"]:
            names = args[2:]
            items = []
            for name in names:
                if name not in self.networks:
                    return self._result(1, "", f"Error: No such network: {name}")
                items.append(self._network_payload(name))
            return self._result(0, json.dumps(items))

        if args[:2] == ["network", "rm"]:
            name = args[2]
            if name not in self.networks:
                return self._result(1, "", f"Error: No such network: {name}")
            attached = [
                cid
                for cid, info in self.containers.items()
                if name in info["NetworkSettings"]["Networks"] and info["State"]["Running"]
            ]
            if attached:
                return self._result(1, "", f"network {name} has active endpoints")
            del self.networks[name]
            return self._result(0, f"{name}\n")

        if args[:2] == ["network", "ls"]:
            label_filter = None
            driver_filter = None
            idx = 2
            while idx < len(args):
                if args[idx] == "--filter" and idx + 1 < len(args):
                    flt = args[idx + 1]
                    if flt.startswith("label="):
                        label_filter = flt.removeprefix("label=")
                    elif flt.startswith("driver="):
                        driver_filter = flt.removeprefix("driver=")
                    idx += 2
                else:
                    idx += 1
            matched = []
            for name, net in sorted(self.networks.items()):
                if driver_filter and net.get("Driver") != driver_filter:
                    continue
                if label_filter:
                    k, _, v = label_filter.partition("=")
                    if net.get("Labels", {}).get(k) != v:
                        continue
                matched.append(name)
            return self._result(0, "\n".join(matched) + ("\n" if matched else ""))

        if args[:2] == ["network", "connect"]:
            assert "--alias" not in args, f"forbidden --alias in shared network connect: {args}"
            net_name, container_ref = args[2], args[3]
            if net_name not in self.networks:
                return self._result(1, "", f"Error: No such network: {net_name}")
            cid, info = self._resolve_container(container_ref)
            if cid is None or info is None:
                return self._result(1, "", f"Error: No such container: {container_ref}")
            if net_name in info["NetworkSettings"]["Networks"]:
                return self._result(
                    1,
                    "",
                    f"Error response from daemon: endpoint already exists in network {net_name}",
                )
            info["NetworkSettings"]["Networks"][net_name] = {"Aliases": []}
            return self._result(0, "")

        if args[:1] == ["ps"]:
            net_filter = None
            label_filters: list[tuple[str, str]] = []
            idx = 1
            while idx < len(args):
                if args[idx] == "--filter" and idx + 1 < len(args):
                    flt = args[idx + 1]
                    if flt.startswith("network="):
                        net_filter = flt.removeprefix("network=")
                    elif flt.startswith("label="):
                        k, _, v = flt.removeprefix("label=").partition("=")
                        label_filters.append((k, v))
                    idx += 2
                else:
                    idx += 1
            ids = []
            for cid, info in self.containers.items():
                if net_filter is not None and net_filter not in info["NetworkSettings"]["Networks"]:
                    continue
                labels = (info.get("Config") or {}).get("Labels") or {}
                if any(labels.get(k) != v for k, v in label_filters):
                    continue
                ids.append(cid)
            return self._result(0, "\n".join(ids) + ("\n" if ids else ""))

        if args[:2] == ["image", "inspect"]:
            image = args[2]
            if image not in self.images:
                return self._result(1, "", f"Error: No such image: {image}")
            return self._result(0, json.dumps([self.images[image]]))

        if args[:1] == ["inspect"]:
            cid, info = self._resolve_container(args[-1])
            if cid is None or info is None:
                return self._result(1, "", f"Error: No such object: {args[-1]}")
            return self._result(0, json.dumps([info]))

        if args[:1] == ["stop"]:
            ref = args[-1]
            cid, info = self._resolve_container(ref)
            if cid is None or info is None:
                return self._result(1, "", f"Error: No such container: {ref}")
            behavior = self.stop_behavior.get(cid, {})
            info["State"]["Running"] = behavior.get("running", False)
            info["State"]["ExitCode"] = behavior.get("exit_code", 0)
            info["State"]["OOMKilled"] = behavior.get("oom_killed", False)
            return self._result(0, f"{cid}\n")

        if args[:1] == ["start"]:
            ref = args[-1]
            cid, info = self._resolve_container(ref)
            if cid is None or info is None:
                return self._result(1, "", f"Error: No such container: {ref}")
            info["State"]["Running"] = True
            return self._result(0, f"{cid}\n")

        if args[:1] == ["rm"]:
            ref = args[-1]
            cid, _ = self._resolve_container(ref)
            if cid is None:
                return self._result(1, "", f"Error: No such container: {ref}")
            del self.containers[cid]
            return self._result(0, f"{cid}\n")

        if args[:1] == ["pause"]:
            raise AssertionError("docker pause (cgroup freezer) is forbidden by ADR 0022/0027")

        raise AssertionError(f"unexpected docker call: {argv}")


def _container_row(ledger, config, *, ports=None):
    deployment(ledger, config)
    resolved_ports = {"http": 18080} if ports is None else ports
    with ledger.database.transaction() as connection:
        connection.execute(
            "UPDATE deployment SET runtime='container', fork_created=1, ports=? "
            "WHERE instance='sample'",
            (json.dumps(resolved_ports),),
        )
    return ledger.get_deployment("sample")


def _stamp_fork(monkeypatch, config, row, *, daemon=None):
    monkeypatch.setattr(
        ownership,
        "read_fork",
        lambda *_, **__: ownership.Stamp(
            {
                "daemon": daemon or config.require_daemon_id(),
                "deployment": row.uid,
                "instance": row.instance,
            }
        ),
    )


def test_store_network_config_validation_and_binding(tmp_path):
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
        'daemon_id = "c001"\n'
        "kubernetes = false\n"
        "[stores.pg]\n"
        'kind = "postgres"\n'
        'container = "shared-pg"\n'
        'user = "app"\n'
        'network = "shared-pg-net"\n'
        "[stores.qd]\n"
        'kind = "qdrant"\n'
        'http_url = "http://127.0.0.1:6333"\n'
        'network = "shared-qdrant.net"\n'
        "[apps.demo]\n"
        f"repository = {json.dumps(str(tmp_path / 'repo'))}\n"
        'postgres = "pg"\n'
        'qdrant = "qd"\n'
    )
    cfg = load_config(cfg_path, create=False)
    assert cfg.stores["pg"].settings.postgres_network == "shared-pg-net"
    assert cfg.stores["qd"].settings.qdrant_network == "shared-qdrant.net"
    row = SimpleNamespace(postgres_store="pg", qdrant_store="qd", instance="demo")
    assert infra.bound_store_networks(cfg, row) == {
        "postgres": "shared-pg-net",
        "qdrant": "shared-qdrant.net",
    }

    for bad_network in ("", "   ", "bad net", "/slash", "-leading"):
        cfg_path.write_text(
            f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
            'daemon_id = "c001"\n'
            "[stores.pg]\n"
            'kind = "postgres"\n'
            f"network = {json.dumps(bad_network)}\n"
            "[apps.demo]\n"
            f"repository = {json.dumps(str(tmp_path / 'repo'))}\n"
            'postgres = "pg"\n'
        )
        with pytest.raises(ValueError, match=r"stores\.pg\.network.*Docker network name"):
            load_config(cfg_path, create=False)


def test_describe_accepts_optional_container_runtime():
    base = {
        "schema": 1,
        "namespace": "app-demo",
        "release": "app-demo",
        "app_host": "127.0.0.1",
        "base_url": "http://127.0.0.1:18080",
        "ingress_url": "http://127.0.0.1:18080",
        "ports": {"http": 18080},
        "databases": {},
    }
    assert parse_result(Describe, base).runtime is None
    assert parse_result(Describe, {**base, "runtime": "container"}).runtime == "container"
    with pytest.raises(ValueError, match="runtime must be kubernetes, host, or container"):
        parse_result(Describe, {**base, "runtime": "vm"})


def test_anchor_network_create_inspect_and_ordered_remove(config, ledger, monkeypatch):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config)
    _stamp_fork(monkeypatch, config, row)
    daemon = config.require_daemon_id()
    docker.unit_env = f"COBOX_DAEMON_ID={daemon} COBOX_DEPLOYMENT_UID={row.uid}\n"
    labels = ownership.docker_labels(daemon, row.uid)

    runtimes.CONTAINER.create_anchor(config, row, row.namespace, ledger=ledger)
    assert row.namespace in docker.networks
    assert docker.networks[row.namespace]["Driver"] == "bridge"
    assert docker.networks[row.namespace]["Labels"] == labels
    assert runtimes.CONTAINER.exists(config, row) is True
    # Creating an already-owned anchor network is idempotent.
    runtimes.CONTAINER.create_anchor(config, row, row.namespace, ledger=ledger)

    # Foreign network on the same name refuses fail-closed.
    docker.add_network("foreign-net", labels=ownership.docker_labels("other", "uid-x"))
    with pytest.raises(ownership.NotOwned, match="belongs to daemon other"):
        runtimes.CONTAINER.create_anchor(config, row, "foreign-net", ledger=ledger)

    # Attach two stamped containers (one running, one stopped) and destroy anchor.
    docker.add_container("c" * 64, "web", network=row.namespace, labels=labels, running=True)
    docker.add_container("d" * 64, "worker", network=row.namespace, labels=labels, running=False)
    docker.calls.clear()
    runtimes.CONTAINER.delete_anchor(config, row, ledger=ledger)

    assert row.namespace not in docker.networks
    assert not docker.containers
    # Network removal must happen LAST after all containers are removed.
    verbs = [call[1:3] for call in docker.calls if call[0] == "docker"]
    rm_indices = [i for i, v in enumerate(verbs) if v[:1] == ["rm"]]
    net_rm_index = next(i for i, v in enumerate(verbs) if v == ["network", "rm"])
    assert rm_indices and all(i < net_rm_index for i in rm_indices)
    assert runtimes.CONTAINER.exists(config, row) is False


def test_docker_effects_refuse_missing_incomplete_foreign_or_unreadable_stamps(
    config, ledger, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config)
    daemon = config.require_daemon_id()
    docker.add_network(row.namespace, labels=ownership.docker_labels(daemon, row.uid))

    # Unlabeled container
    docker.add_container("unlabeled", "u", network=row.namespace, labels={})
    # Missing cobox/managed-by=cobox
    docker.add_container(
        "partial",
        "p",
        network=row.namespace,
        labels={ownership.DAEMON_LABEL: daemon, ownership.DEPLOYMENT_LABEL: row.uid},
    )
    # Foreign daemon
    docker.add_container(
        "foreign", "f", network=row.namespace, labels=ownership.docker_labels("other", row.uid)
    )
    # Wrong incarnation
    docker.add_container(
        "wronguid",
        "w",
        network=row.namespace,
        labels=ownership.docker_labels(daemon, "different-uid"),
    )

    for cid in ("unlabeled", "partial", "foreign", "wronguid"):
        for effect in (
            lambda c=cid: ownership.stop_container(config, row, c, ledger=ledger),
            lambda c=cid: ownership.start_container(config, row, c, ledger=ledger),
            lambda c=cid: ownership.remove_container(config, row, c, ledger=ledger),
        ):
            with pytest.raises(ownership.NotOwned):
                effect()

    # delete_anchor must refuse before touching anything when a foreign container is attached.
    with pytest.raises(ownership.NotOwned):
        runtimes.CONTAINER.delete_anchor(config, row, ledger=ledger)
    assert row.namespace in docker.networks

    # Unreadable docker inspect fails closed.
    docker.fail_inspect = True
    with pytest.raises(ownership.NotOwned, match="stamp unreadable"):
        ownership.check_docker_network(config, row, "remove", ledger=ledger)


def test_container_policy_guards_enforce_labels_restart_loopback_and_volumes(
    config, ledger, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config, ports={"http": 18080})
    daemon = config.require_daemon_id()
    docker.unit_env = f"COBOX_DAEMON_ID={daemon} COBOX_DEPLOYMENT_UID={row.uid}\n"
    labels = ownership.docker_labels(daemon, row.uid)
    docker.add_network(row.namespace, labels=labels)
    good_ports = {"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "18080"}]}
    good_mounts = [
        {"Type": "bind", "Source": "/var/lib/cobox/vol/data", "Destination": "/data"},
        {"Type": "tmpfs", "Destination": "/tmp"},
    ]

    # Compliant container passes cleanly.
    docker.add_container(
        "good",
        "web",
        network=row.namespace,
        labels=labels,
        restart="no",
        ports=good_ports,
        mounts=good_mounts,
        config_volumes={"/data": {}, "/tmp": {}},
    )
    runtimes.CONTAINER.verify_started(config, row, ledger=ledger)

    # 1. Restart policy != "no" refused.
    for bad_policy in ("always", "unless-stopped", "on-failure", ""):
        docker.containers["good"]["HostConfig"]["RestartPolicy"]["Name"] = bad_policy
        with pytest.raises(runtimes.StackError, match="restart policy.*must be 'no'"):
            runtimes.CONTAINER.verify_started(config, row, ledger=ledger)
    docker.containers["good"]["HostConfig"]["RestartPolicy"]["Name"] = "no"

    # 2. Non-loopback and ephemeral/unreserved host port bindings refused.
    for bad_binding, pattern in (
        ([{"HostIp": "0.0.0.0", "HostPort": "18080"}], "127.0.0.1"),
        ([{"HostIp": "::", "HostPort": "18080"}], "127.0.0.1"),
        ([{"HostIp": "", "HostPort": "18080"}], "127.0.0.1"),
        ([{"HostIp": "127.0.0.1", "HostPort": "0"}], "invalid or ephemeral"),
        ([{"HostIp": "127.0.0.1", "HostPort": ""}], "invalid or ephemeral"),
        ([{"HostIp": "127.0.0.1", "HostPort": "19999"}], "unreserved host port"),
    ):
        docker.containers["good"]["HostConfig"]["PortBindings"] = {"8080/tcp": bad_binding}
        docker.containers["good"]["NetworkSettings"]["Ports"] = {"8080/tcp": bad_binding}
        with pytest.raises(runtimes.StackError, match=pattern):
            runtimes.CONTAINER.verify_started(config, row, ledger=ledger)
    docker.containers["good"]["HostConfig"]["PortBindings"] = good_ports
    docker.containers["good"]["NetworkSettings"]["Ports"] = good_ports

    # 3. Anonymous Docker volume mount refused.
    docker.containers["good"]["Mounts"] = [
        {"Type": "volume", "Name": "anon123", "Destination": "/var/lib/postgresql/data"}
    ]
    with pytest.raises(runtimes.StackError, match="anonymous Docker volume"):
        runtimes.CONTAINER.verify_started(config, row, ledger=ledger)

    # 4. Uncovered image VOLUME refused (via container Config.Volumes and docker image inspect).
    docker.containers["good"]["Mounts"] = [{"Type": "bind", "Destination": "/data"}]
    docker.containers["good"]["Config"]["Volumes"] = {"/data": {}, "/uncovered": {}}
    with pytest.raises(runtimes.StackError, match="VOLUME '/uncovered'"):
        runtimes.CONTAINER.verify_started(config, row, ledger=ledger)

    docker.containers["good"]["Config"]["Volumes"] = {}
    docker.images["postgres:16"] = {"Config": {"Volumes": {"/var/lib/postgresql/data": {}}}}
    docker.containers["good"]["Config"]["Image"] = "postgres:16"
    with pytest.raises(runtimes.StackError, match="/var/lib/postgresql/data"):
        runtimes.CONTAINER.verify_started(config, row, ledger=ledger)


def test_hostconfig_tmpfs_covers_image_volume(config, ledger, monkeypatch):
    """Issue #201: Docker `--tmpfs` populates HostConfig.Tmpfs without a Mounts entry."""
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config, ports={"http": 18080})
    daemon = config.require_daemon_id()
    labels = ownership.docker_labels(daemon, row.uid)
    docker.add_network(row.namespace, labels=labels)
    docker.images["pg-like:16"] = {
        "Config": {"Volumes": {"/var/lib/data": {}, "/var/cache/tmp": {}}}
    }

    # Docker `--tmpfs` appears in HostConfig.Tmpfs (dict keyed by destination), NOT .Mounts.
    docker.add_container(
        "c-tmpfs",
        "pg",
        network=row.namespace,
        labels=labels,
        restart="no",
        ports={"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "18080"}]},
        mounts=[{"Type": "bind", "Source": "/srv/vol/data", "Destination": "/var/lib/data"}],
        tmpfs={"/var/cache/tmp/": "rw,noexec,nosuid,size=65536k"},
        image="pg-like:16",
    )
    runtimes.CONTAINER.verify_started(config, row, ledger=ledger)

    # Removing the HostConfig.Tmpfs entry causes the uncovered image VOLUME to fail fast.
    docker.containers["c-tmpfs"]["HostConfig"]["Tmpfs"] = {}
    with pytest.raises(runtimes.StackError, match="VOLUME '/var/cache/tmp'"):
        runtimes.CONTAINER.verify_started(config, row, ledger=ledger)


def test_multihomed_store_attachment_has_no_alias_and_host_gateway_args(
    config, ledger, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    cfg = replace(
        config,
        infra=replace(
            config.infra,
            postgres_network="shared-pg-net",
            qdrant_network="shared-qd-net",
        ),
    )
    row = _container_row(ledger, cfg, ports={"http": 18080})
    labels = ownership.docker_labels(cfg.require_daemon_id(), row.uid)
    docker.add_network(row.namespace, labels=labels)
    docker.add_network("shared-pg-net")
    docker.add_network("shared-qd-net")
    docker.add_container("web1", "web", network=row.namespace, labels=labels)

    env = runtimes.CONTAINER.start_environment(cfg, row)
    assert env["COBOX_CONTAINER_NETWORK"] == row.namespace
    assert env["COBOX_DAEMON_ID"] == cfg.require_daemon_id()
    assert env["COBOX_DEPLOYMENT_UID"] == row.uid
    assert env["COBOX_POSTGRES_NETWORK"] == "shared-pg-net"
    assert env["COBOX_QDRANT_NETWORK"] == "shared-qd-net"
    assert env["COBOX_STORE_NETWORKS"] == "shared-pg-net,shared-qd-net"
    assert env["COBOX_PORT_HTTP"] == "18080"
    assert "COBOX_HOST_GATEWAY" not in env

    connected = runtimes.CONTAINER.connect_store_networks(cfg, row, ledger=ledger)
    assert connected == [("web1", "shared-pg-net"), ("web1", "shared-qd-net")]
    connect_calls = [c for c in docker.calls if c[:3] == ["docker", "network", "connect"]]
    assert connect_calls == [
        ["docker", "network", "connect", "shared-pg-net", "web1"],
        ["docker", "network", "connect", "shared-qd-net", "web1"],
    ]
    # Idempotent repeat connect does not fail.
    runtimes.CONTAINER.connect_store_networks(cfg, row, ledger=ledger)

    # Host-bound store listening on Docker bridge gateway emits --add-host flag.
    gw_cfg = replace(
        config,
        infra=replace(
            config.infra,
            postgres_namespace=None,
            postgres_target=None,
            postgres_url="postgresql://host.docker.internal:5432/postgres",
            postgres_network=None,
            qdrant_network=None,
        ),
    )
    assert runtimes.host_gateway_args(gw_cfg, row) == [
        "--add-host=host.docker.internal:host-gateway"
    ]
    assert runtimes.CONTAINER.start_environment(gw_cfg, row)["COBOX_HOST_GATEWAY"] == "1"


def test_graceful_pause_resume_freeze_thaw_and_clean_stop_verification(
    config, ledger, tmp_path, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config, ports={"http": 18080})
    job(ledger, config)
    _stamp_fork(monkeypatch, config, row)
    daemon = config.require_daemon_id()
    docker.unit_env = f"COBOX_DAEMON_ID={daemon} COBOX_DEPLOYMENT_UID={row.uid}\n"
    labels = ownership.docker_labels(daemon, row.uid)
    docker.add_network(row.namespace, labels=labels)
    docker.add_container(
        "c1",
        "api",
        network=row.namespace,
        labels=labels,
        ports={"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "18080"}]},
        running=True,
    )

    # Pause records stamped containers first and stops with `docker stop --time 30` (never pause).
    paused = pause_deployment(config, ledger, "sample")
    assert paused["deployment"]["state"] == "paused"
    assert paused["pause"]["replicas"] == [{"kind": "Container", "id": "c1", "name": "api"}]
    assert docker.containers["c1"]["State"]["Running"] is False
    assert any(c[:4] == ["docker", "stop", "--time", "30"] for c in docker.calls)
    assert not any(c[:2] == ["docker", "pause"] for c in docker.calls)

    # Resume verifies port reservations and container labels, then runs `docker start`.
    port_reservations.require(ledger, config, "sample", row.ports)
    discovery = Discovery(config)
    monkeypatch.setattr(
        discovery,
        "ready",
        lambda _dep: SimpleNamespace(
            state="ready",
            reason=None,
            revision="rev",
            build_identity=None,
            configuration_fingerprint="fp",
            configuration_default=True,
            qdrant_url=None,
            postgres_system_identifier=None,
            stalled=None,
            progress=None,
            waiting=None,
            raw={"schema": 1, "state": "ready"},
        ),
    )
    resumed = resume_deployment(config, ledger, "sample", discovery=discovery, sleep=lambda _: None)
    assert resumed["deployment"]["state"] == "ready"
    assert docker.containers["c1"]["State"]["Running"] is True
    assert ["docker", "start", "c1"] in docker.calls

    # Freeze stops gracefully and verifies clean exit (ExitCode=0).
    replicas_path = tmp_path / "replicas.json"
    runtimes.CONTAINER.freeze(config, row, row.namespace, replicas_path)
    assert json.loads(replicas_path.read_text()) == [
        {"kind": "Container", "id": "c1", "name": "api"}
    ]
    assert docker.containers["c1"]["State"]["Running"] is False

    # Thaw restarts recorded containers.
    runtimes.CONTAINER.thaw(config, ledger, row, replicas_path)
    assert docker.containers["c1"]["State"]["Running"] is True

    # SIGKILL (exit 137) and OOMKilled refuse capture fail-fast.
    docker.stop_behavior["c1"] = {"exit_code": 137, "oom_killed": False}
    with pytest.raises(runtimes.StackError, match="SIGKILL.*137"):
        runtimes.CONTAINER.freeze(config, row, row.namespace, replicas_path)

    docker.containers["c1"]["State"]["Running"] = True
    docker.stop_behavior["c1"] = {"exit_code": 137, "oom_killed": True}
    with pytest.raises(runtimes.StackError, match="OOM-killed"):
        runtimes.CONTAINER.freeze(config, row, row.namespace, replicas_path)

    docker.containers["c1"]["State"]["Running"] = True
    docker.stop_behavior["c1"] = {"exit_code": 1, "oom_killed": False}
    with pytest.raises(runtimes.StackError, match="did not exit cleanly.*exit_code=1"):
        runtimes.CONTAINER.freeze(config, row, row.namespace, replicas_path)


def test_adopt_refuses_container_stack_fail_fast_without_mutation(config, ledger, tmp_path):
    checkout = tmp_path / "app"
    checkout.mkdir()
    (checkout / "cobox.yaml").write_text(
        "schema: 1\napp: demo\nruntime: container\nadapter: [python3, a.py]\n"
    )
    ledger.adopt_deployment(
        dict(
            instance="thirdparty",
            namespace="demo-thirdparty",
            release="demo-thirdparty",
            app_host="127.0.0.1",
            base_url="http://127.0.0.1:18080",
            checkout_path=str(checkout),
            supervisor_pid=9999,
            state="ready",
            runtime="container",
        )
    )
    ledger.record_app_description(
        "thirdparty",
        parse_result(
            Describe,
            {
                "schema": 1,
                "namespace": "demo-thirdparty",
                "release": "demo-thirdparty",
                "app_host": "127.0.0.1",
                "base_url": "http://127.0.0.1:18080",
                "ingress_url": "http://127.0.0.1:18080",
                "ports": {"http": 18080},
                "databases": {},
            },
        ),
        app="demo",
    )
    with pytest.raises(ownership.NotOwned) as excinfo:
        adopt.adopt(config, ledger, "thirdparty")
    assert "immutable" in str(excinfo.value)
    assert excinfo.value.next_command and excinfo.value.next_command.startswith("cobox deploy ")
    # No uid mutation or kind flip occurred.
    row = ledger.get_deployment("thirdparty")
    assert row.uid is None
    assert row.kind == "adopted"


def test_adr_0009_dead_daemon_container_takeover_destroys_without_restarting(
    config, ledger, tmp_path, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    box_config = replace(
        config, daemon_id="box", state_dir=Path("~/.local/state/cobox").expanduser()
    )
    # Keep database path inside tmp_path via monkeypatch on require_daemon_id.
    monkeypatch.setattr(type(config), "require_daemon_id", lambda self: "box")
    box_config = config
    dead = "d123"
    uid = "dead-incarnation-uid"
    instance = "d123-demo"
    net_name = "demo-d123-demo"

    checkout = tmp_path / "fork"
    checkout.mkdir()
    (checkout / "cobox.yaml").write_text(
        "schema: 1\napp: demo\nruntime: container\nadapter: [python3, a.py]\n"
    )
    subprocess.run(["git", "-C", str(checkout), "init", "-q"], check=True)
    git_dir = Path(
        subprocess.run(
            ["git", "-C", str(checkout), "rev-parse", "--absolute-git-dir"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    )
    (git_dir / "cobox-owner.json").write_text(
        json.dumps({"daemon": dead, "deployment": uid, "instance": instance, "created": True})
        + "\n"
    )

    dead_labels = ownership.docker_labels(dead, uid)
    docker.add_network(net_name, labels=dead_labels)
    docker.add_container("deadctr", "web", network=net_name, labels=dead_labels, running=True)

    # Record dead daemon's expired lease in ledger and prove death.
    expired = (datetime.now(UTC) - timedelta(hours=3)).isoformat()
    with ledger.database.transaction() as connection:
        connection.execute(
            "INSERT INTO daemon_lease "
            "(daemon_id, incarnation, pid, process_start, boot_id, state_dir, "
            "renewed_at, expires_at, protected, pinned) "
            "VALUES (?, 'inc-1', 999999, '1', 'old-boot', '/tmp/dead', ?, ?, '[]', '[]')",
            (dead, expired, expired),
        )
    monkeypatch.setattr("cobox.core.daemon_leases.proof", lambda *a, **k: ("process gone", None))
    monkeypatch.setattr(
        "cobox.core.daemon_leases.takeover_proof", lambda *a, **k: ("process gone", None)
    )

    # Record takeover row in ledger first (per ADR 0009), keeping runtime='container'.
    row = reclaim._record(
        box_config,
        ledger,
        {"instance": instance, "checkout": str(checkout), "pid": None, "runtime": "container"},
        SimpleNamespace(
            namespace=net_name,
            release=net_name,
            app_host="127.0.0.1",
            base_url="http://127.0.0.1:18080",
            ingress_url="http://127.0.0.1:18080",
            ports={"http": 18080},
            databases={},
            qdrant=None,
            raw={"schema": 1},
        ),
        "demo",
        ownership.read_fork(checkout),
        dead,
        lambda _d: set(),
    )
    assert row.runtime == "container"
    assert row.taken_from_daemon == dead

    # Before fork stamp is swapped to box, even teardown refuses (no fencing token yet).
    with pytest.raises(ownership.NotOwned):
        ownership.remove_container(box_config, row, "deadctr", ledger=ledger)

    # Restamp swaps mutable fork marker to box and verifies immutable network labels.
    reclaim._restamp(box_config, ledger, row)
    assert ownership.read_fork(checkout).daemon == "box"
    assert docker.networks[net_name]["Labels"] == dead_labels

    # Takeover NEVER permits starting or resuming the dead daemon's containers.
    with pytest.raises(ownership.NotOwned):
        ownership.start_container(box_config, row, "deadctr", ledger=ledger)
    assert not any(c[:2] == ["docker", "start"] for c in docker.calls)

    # Takeover teardown verifies dead-daemon labels + fenced fork, destroys container & network.
    runtimes.CONTAINER.delete_anchor(box_config, row, ledger=ledger)
    assert "deadctr" not in docker.containers
    assert net_name not in docker.networks


def test_supervisor_observe_checks_container_state_not_systemd(config, ledger, monkeypatch):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config)
    labels = ownership.docker_labels(config.require_daemon_id(), row.uid)
    docker.add_network(row.namespace, labels=labels)
    docker.add_container("c1", "web", network=row.namespace, labels=labels, running=True)

    state, reason = supervisor.observe(ledger, row)
    assert state == "attached"
    assert "running" in reason

    docker.containers["c1"]["State"]["Running"] = False
    state, reason = supervisor.observe(ledger, ledger.get_deployment("sample"))
    assert state == "detached"
    assert "stopped" in reason


def test_app_verify_checks_docker_prerequisite_for_container_runtime(tmp_path, monkeypatch):
    repo = tmp_path / "ctr-app"
    repo.mkdir()
    (repo / "cobox.yaml").write_text(
        "schema: 1\napp: ctrdemo\nruntime: container\n"
        "adapter: [python3, adapter.py]\ncapabilities: []\n"
    )
    (repo / "adapter.py").write_text(
        "import json, sys\n"
        "if sys.argv[1] == 'describe':\n"
        "    print(json.dumps({'schema': 1, 'namespace': 'ctr-v', 'release': 'ctr-v', "
        "'app_host': '127.0.0.1', 'base_url': 'http://127.0.0.1:18080', "
        "'ingress_url': 'http://127.0.0.1:18080', 'ports': {'http': 18080}, "
        "'databases': {}, 'runtime': 'container'}))\n"
    )

    real_which = doctor.shutil.which
    monkeypatch.setattr(
        "cobox.hangar.app.manage.shutil.which",
        lambda name, *a, **k: None if name == "docker" else real_which(name, *a, **k),
    )
    missing = app_verify(str(repo))
    assert missing["ok"] is False
    by_name = {c["name"]: c for c in missing["checks"]}
    assert by_name["runtime"]["ok"] is False
    assert "docker is not found" in by_name["runtime"]["detail"]

    monkeypatch.setattr(
        "cobox.hangar.app.manage.shutil.which",
        lambda name, *a, **k: "/usr/bin/docker" if name == "docker" else real_which(name, *a, **k),
    )
    ok_res = app_verify(str(repo))
    assert ok_res["ok"] is True
    by_name = {c["name"]: c for c in ok_res["checks"]}
    assert by_name["runtime"]["ok"] is True


def test_cobox_doctor_warns_on_default_16_docker_address_pools(tmp_path, monkeypatch):
    docker = FakeDocker()
    docker.add_network("bridge", driver="bridge", subnet="172.17.0.0/16")
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    host = {"tools": {"docker": "/usr/bin/docker"}}

    # 1. Missing /etc/docker/daemon.json emits warn with exact default-address-pools snippet.
    absent = tmp_path / "daemon.json"
    warn = doctor._check_docker_address_pools(None, host, "/usr/bin", daemon_json_path=absent)
    assert warn is not None
    assert warn["status"] == "warn"
    assert "/16" in warn["summary"]
    assert "default-address-pools" in warn["next"]
    assert "/etc/docker/daemon.json" in warn["next"]
    assert '"size": 24' in warn["next"]

    # 2. Explicit /16 pool also warns.
    daemon_json = tmp_path / "daemon.json"
    daemon_json.write_text(
        json.dumps({"default-address-pools": [{"base": "172.17.0.0/12", "size": 16}]})
    )
    warn_16 = doctor._check_docker_address_pools(
        None, host, "/usr/bin", daemon_json_path=daemon_json
    )
    assert warn_16 is not None and warn_16["status"] == "warn"
    assert "default-address-pools" in warn_16["next"]

    # 3. Configured /24 pool passes cleanly.
    daemon_json.write_text(
        json.dumps({"default-address-pools": [{"base": "10.200.0.0/16", "size": 24}]})
    )
    ok = doctor._check_docker_address_pools(None, host, "/usr/bin", daemon_json_path=daemon_json)
    assert ok is not None and ok["status"] == "ok"

    # 4. Container app configured without docker installed fails clearly.
    repo = tmp_path / "ctr-repo"
    repo.mkdir()
    (repo / "cobox.yaml").write_text(
        "schema: 1\napp: ctr\nruntime: container\nadapter: [python3, a.py]\n"
    )
    cfg_path = tmp_path / "cfg.toml"
    cfg_path.write_text(
        f"state_dir = {json.dumps(str(tmp_path / 'state'))}\n"
        'daemon_id = "d001"\n'
        f"[apps.ctr]\nrepository = {json.dumps(str(repo))}\n"
    )
    cfg = load_config(cfg_path, create=False)
    monkeypatch.setattr(doctor.shutil, "which", lambda *a, **k: None)
    failed = doctor._check_docker_address_pools(
        cfg, {"tools": {"docker": None}}, "", daemon_json_path=absent
    )
    assert failed is not None and failed["status"] == "fail"
    assert "docker is missing" in failed["summary"]


def test_off_anchor_labeled_container_is_refused_and_cleaned_on_destroy(
    config, ledger, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config, ports={"http": 18080})
    daemon = config.require_daemon_id()
    labels = ownership.docker_labels(daemon, row.uid)
    docker.add_network(row.namespace, labels=labels)
    docker.add_network("bridge")
    # Container carries Cobox labels for this deployment, but was started on `bridge` instead of
    # the stack anchor network.
    docker.add_container("stray-cid", "stray-web", network="bridge", labels=labels, running=True)

    with pytest.raises(runtimes.StackError, match="not attached to stack anchor network"):
        runtimes.CONTAINER.verify_started(config, row, ledger=ledger)
    # Because stray-cid is owned by this deployment, verify_started immediately stopped it.
    assert docker.containers["stray-cid"]["State"]["Running"] is False

    # Re-start and confirm destroy finds and removes off-anchor labeled containers even if the
    # anchor network was already removed.
    docker.containers["stray-cid"]["State"]["Running"] = True
    del docker.networks[row.namespace]
    runtimes.CONTAINER.delete_anchor(config, row, ledger=ledger)
    assert "stray-cid" not in docker.containers


def test_unreserved_port_refused_even_when_declared_ports_is_empty(config, ledger, monkeypatch):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config, ports={})
    daemon = config.require_daemon_id()
    labels = ownership.docker_labels(daemon, row.uid)
    docker.add_network(row.namespace, labels=labels)
    docker.add_container(
        "c-unreserved",
        "web",
        network=row.namespace,
        labels=labels,
        ports={"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "18080"}]},
        running=True,
    )

    with pytest.raises(runtimes.StackError, match="unreserved host port.*declared ports: none"):
        runtimes.CONTAINER.verify_started(config, row, ledger=ledger)
    assert docker.containers["c-unreserved"]["State"]["Running"] is False


def test_verify_started_auto_connects_store_networks_and_refuses_generic_aliases(
    config, ledger, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    cfg = replace(
        config,
        infra=replace(config.infra, postgres_network="shared-pg-net"),
    )
    row = _container_row(ledger, cfg, ports={"http": 18080})
    daemon = cfg.require_daemon_id()
    labels = ownership.docker_labels(daemon, row.uid)
    docker.add_network(row.namespace, labels=labels)
    docker.add_network("shared-pg-net")
    full_id = "a1b2c3d4e5f6" + "0" * 52
    docker.add_container(
        full_id,
        "sample-api",
        network=row.namespace,
        labels=labels,
        ports={"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "18080"}]},
        running=True,
    )

    # verify_started automatically attaches the container to shared-pg-net with no --alias.
    runtimes.CONTAINER.verify_started(cfg, row, ledger=ledger)
    assert "shared-pg-net" in docker.containers[full_id]["NetworkSettings"]["Networks"]
    assert ["docker", "network", "connect", "shared-pg-net", full_id] in docker.calls

    # Allowed aliases (container ID, short ID, instance-unique container name) pass cleanly.
    docker.containers[full_id]["NetworkSettings"]["Networks"]["shared-pg-net"]["Aliases"] = [
        full_id[:12],
        full_id,
        "sample-api",
    ]
    runtimes.CONTAINER.verify_started(cfg, row, ledger=ledger)

    # Generic shared service alias (`api` / `web`) on shared store network is refused.
    docker.containers[full_id]["NetworkSettings"]["Networks"]["shared-pg-net"]["Aliases"] = [
        full_id[:12],
        "api",
    ]
    with pytest.raises(runtimes.StackError, match="exposes shared alias.*'api'.*shared-pg-net"):
        runtimes.CONTAINER.verify_started(cfg, row, ledger=ledger)
    assert docker.containers[full_id]["State"]["Running"] is False


def test_docker_not_found_fails_closed_on_context_errors(config, ledger, monkeypatch):
    docker = FakeDocker()
    docker.custom_error = 'context "broken-ctx": context not found'
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config)

    _, net_stamp = ownership.inspect_docker_network(row.namespace)
    assert not net_stamp.missing
    assert net_stamp.error and "context not found" in net_stamp.error

    _, ctr_stamp = ownership.inspect_docker_container("c1")
    assert not ctr_stamp.missing
    assert ctr_stamp.error and "context not found" in ctr_stamp.error

    with pytest.raises(ownership.NotOwned, match="context not found"):
        runtimes.CONTAINER.delete_anchor(config, row, ledger=ledger)


def test_policy_violation_stops_owned_containers_without_touching_unlabeled_or_foreign(
    config, ledger, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config, ports={"http": 18080})
    daemon = config.require_daemon_id()
    labels = ownership.docker_labels(daemon, row.uid)
    docker.add_network(row.namespace, labels=labels)

    # Owned container violating 127.0.0.1 binding rule (binds 0.0.0.0).
    docker.add_container(
        "owned-bad",
        "owned-bad",
        network=row.namespace,
        labels=labels,
        ports={"8080/tcp": [{"HostIp": "0.0.0.0", "HostPort": "18080"}]},
        running=True,
    )
    # Unlabeled and foreign containers on the same network must NEVER be stopped (ADR 0008).
    docker.add_container("unlabeled", "bystander", network=row.namespace, labels={}, running=True)
    docker.add_container(
        "foreign",
        "foreign-app",
        network=row.namespace,
        labels=ownership.docker_labels("other-daemon", row.uid),
        running=True,
    )

    with pytest.raises((runtimes.StackError, ownership.NotOwned)):
        runtimes.CONTAINER.verify_started(config, row, ledger=ledger)

    assert docker.containers["owned-bad"]["State"]["Running"] is False
    assert docker.containers["unlabeled"]["State"]["Running"] is True
    assert docker.containers["foreign"]["State"]["Running"] is True
    stopped_targets = [c[-1] for c in docker.calls if c[:2] == ["docker", "stop"]]
    assert stopped_targets == ["owned-bad"]


def test_incomplete_stamp_and_unmanaged_hints_and_explicit_inspect_type(
    config, ledger, monkeypatch
):
    docker = FakeDocker()
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    row = _container_row(ledger, config)
    daemon = config.require_daemon_id()
    docker.add_network(row.namespace, labels=ownership.docker_labels(daemon, row.uid))
    # Missing cobox/managed-by=cobox label.
    docker.add_container(
        "partial",
        "partial-ctr",
        network=row.namespace,
        labels={ownership.DAEMON_LABEL: daemon, ownership.DEPLOYMENT_LABEL: row.uid},
    )
    with pytest.raises(ownership.NotOwned) as partial_err:
        ownership.check_docker_container(config, row, "partial", "stop", ledger=ledger)
    msg = str(partial_err.value)
    assert "recreate the container" in msg
    assert "retry when docker answers" not in msg

    # Unmanaged container refusal points to `cobox deploy`, NEVER `cobox adopt`.
    docker.add_container("unmanaged", "unmanaged-ctr", network=row.namespace, labels={})
    with pytest.raises(ownership.NotOwned) as unm_err:
        ownership.check_docker_container(config, row, "unmanaged", "stop", ledger=ledger)
    unm_msg = str(unm_err.value)
    assert "cobox deploy" in unm_msg
    assert "cobox adopt" not in unm_msg

    # Container inspections pass `--type container` explicitly.
    inspect_calls = [c for c in docker.calls if c[:2] == ["docker", "inspect"]]
    assert inspect_calls
    assert all(c[:4] == ["docker", "inspect", "--type", "container"] for c in inspect_calls)


def test_cobox_doctor_filters_ipv6_subnets_in_bridge_prefix_check(tmp_path, monkeypatch):
    docker = FakeDocker()
    docker.add_network(
        "dual-stack-16",
        driver="bridge",
        subnets=["172.17.0.0/16", "fd00:dead:beef::/64"],
    )
    monkeypatch.setattr("cobox.core.shell.run", docker.run)
    host = {"tools": {"docker": "/usr/bin/docker"}}
    absent = tmp_path / "daemon.json"

    warn = doctor._check_docker_address_pools(None, host, "/usr/bin", daemon_json_path=absent)
    assert warn is not None
    assert warn["status"] == "warn"
    assert warn["details"]["observed_bridge_prefixes"] == [16]
    assert "/64" not in warn["summary"]


def test_pause_active_leased_deployment_includes_next_hint(config, ledger):
    row = _container_row(ledger, config)
    ledger.create_lease(row.instance, "alice", "10m")

    with pytest.raises(runtimes.PauseError) as err:
        pause_deployment(config, ledger, row.instance)
    msg = str(err.value)
    assert "is active" in msg
    assert "next:" in msg
