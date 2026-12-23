"""Where a deployment's stack runs, and every effect that differs by where it runs (ADR 0021,
ADR 0022).

A runtime is one object. Callers call its methods and branch only on its one capability,
`resumes_in_place`, never on its name or structure. The stamp-checked effects stay in
`cobox.core.ownership`; a runtime calls them at each effect.

A Kubernetes stack lives in a namespace cobox creates and stamps; its workloads keep serving when
the start job's supervisor stops, so pause and freeze scale them. A host stack is the start job's
own processes: its fork stamp (written when cobox creates the fork) and its job units' stamps are
its anchors, so there is no namespace to create, stamp or delete, and stopping the start job stops
the stack. Its recorded namespace is only the stack's name.
"""

from __future__ import annotations

import json
import posixpath
import shlex
import shutil
import subprocess
import time
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from cobox.core import attempts, infra, ownership, port_reservations, shell

DEFAULT_STOP_GRACE_SECONDS = 30
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class StackError(RuntimeError):
    """A runtime's effect on a stack failed; callers wrap it in their own error."""


class PauseError(StackError):
    """A pause, resume or thaw effect failed. Pause re-exports it as its own error."""


@dataclass(frozen=True)
class Anchor:
    """A stamped resource a stack has besides its fork, with the stamp read when it was listed."""

    kind: str
    name: str
    stamp: ownership.Stamp
    tool: str

    @property
    def resource(self) -> str:
        return f"{self.kind} {self.name}"


def namespace_exists(config, namespace) -> bool:
    """Whether a namespace exists; raises when Kubernetes cannot answer."""
    if not namespace:
        return False
    if not config.kubernetes:
        raise RuntimeError(
            f"namespace {namespace} needs Kubernetes, which this box's config disables"
        )
    result = shell.run(["kubectl", "get", "namespace", namespace, "-o", "name"], timeout=10)
    if result.returncode and not any(
        word in result.stderr.lower() for word in ("notfound", "not found")
    ):
        raise RuntimeError(result.stderr.strip() or "namespace existence unknown")
    return result.returncode == 0


def _kubectl(namespace: str, *args: str, config=None, ledger=None) -> str:
    """Run kubectl in a namespace; a mutating verb first checks the namespace's stamp."""
    if args and args[0] in {"scale", "patch", "delete", "apply"}:
        from cobox.core.config import load_config
        from cobox.core.db import Database
        from cobox.core.ledger import Ledger

        config = config or load_config(create=False)
        ledger = ledger or Ledger(Database(config.database_path), config=config)
        matches = [
            row
            for row in ledger.list_deployments()
            if row["namespace"] == namespace and row["state"] != "gone"
        ]
        if len(matches) != 1:
            raise ownership.NotOwned(
                f"refusing to {args[0]} namespace {namespace}: no unique deployment anchor"
            )
        ownership.check_namespace(
            config, ledger.get_deployment(matches[0]["instance"]), args[0], ledger=ledger
        )
    result = shell.run(["kubectl", "-n", namespace, *args], timeout=120)
    if result.returncode:
        raise PauseError(result.stderr.strip() or result.stdout.strip() or "kubectl failed")
    return result.stdout


def _items(namespace: str, resources: str) -> list[dict]:
    return json.loads(_kubectl(namespace, "get", resources, "-o", "json"))["items"]


@attempts.timed_step
def _wait_stopped(namespace: str) -> None:
    deadline = time.monotonic() + 120
    while True:
        active = [
            pod["metadata"]["name"]
            for pod in _items(namespace, "pods")
            if pod.get("status", {}).get("phase") not in {"Succeeded", "Failed"}
        ]
        if not active:
            return
        if time.monotonic() >= deadline:
            raise PauseError(f"pods still active in {namespace}: {', '.join(active)}")
        time.sleep(1)


def _scale_to_zero(namespace):
    scale = shell.run(
        ["kubectl", "-n", namespace, "scale", "deployment", "--all", "--replicas=0"],
        timeout=120,
    )
    if scale.returncode:
        raise StackError(scale.stderr.strip() or scale.stdout.strip() or "scale failed")
    deadline = time.monotonic() + 300
    while True:
        status = shell.run(
            ["kubectl", "-n", namespace, "get", "deployments", "-o", "json"], timeout=30
        )
        if status.returncode:
            raise StackError(
                status.stderr.strip() or status.stdout.strip() or "deployment status failed"
            )
        try:
            deployments = json.loads(status.stdout).get("items", [])
        except (ValueError, AttributeError) as error:
            raise StackError(f"invalid deployment status: {error}") from error
        if all(int(item.get("status", {}).get("readyReplicas") or 0) == 0 for item in deployments):
            break
        if time.monotonic() >= deadline:
            raise StackError("timed out waiting for build deployments to scale to zero")
        time.sleep(2)


def saved_replicas(path):
    """A frozen build's replica counts; a bare name-to-count map is the older format."""
    value = json.loads(path.read_text())
    if isinstance(value, dict):
        return [dict(kind="Deployment", name=name, replicas=count) for name, count in value.items()]
    return value


class KubernetesStack:
    name = "kubernetes"
    # Workloads outlive the supervisor: pause and freeze scale them; resume scales them back.
    resumes_in_place = True
    exits_on_start = False

    def unavailable(self, config) -> str | None:
        """Why this box cannot run the stack, or None."""
        if config.kubernetes:
            return None
        return (
            "runs on Kubernetes, which this box's config disables "
            "(kubernetes = false); deploy it on a box with Kubernetes"
        )

    def create_anchor(self, config, deployment, namespace, *, ledger=None):
        ownership.create_namespace(config, deployment, namespace, ledger=ledger)

    def check_anchor(self, config, deployment, verb, *, ledger=None):
        ownership.check_namespace(config, deployment, verb, ledger=ledger)

    def delete_anchor(self, config, deployment, *, ledger=None):
        ownership.delete_namespace(config, deployment, ledger=ledger)

    def destroy_stack(self, config, deployment, *, ledger=None):
        """Adapter `stop` deletes Kubernetes namespaces; nothing extra after stop."""

    def check_adoptable(self, deployment):
        """Kubernetes namespaces accept labels after creation."""

    def start_environment(self, config, deployment) -> dict[str, str]:
        return {}

    def verify_started(self, config, deployment, *, ledger=None) -> None:
        """No post-start container policy checks for Kubernetes stacks."""

    def observe_supervisor(self, config, deployment):
        """Kubernetes stacks use the systemd start supervisor unit."""
        return None

    def read_stamp(self, checkout, namespace, *, legacy_fork_stamp_names: Iterable[str] = ()):
        """The stamp that says who owns a stack: its namespace's labels."""
        return ownership.read_namespace(namespace)

    def read_anchors(self, namespace) -> list[Anchor]:
        """The stack's anchors besides its fork, each with its stamp read now."""
        return [Anchor("namespace", namespace, ownership.read_namespace(namespace), "kubectl")]

    def stamp_anchor(self, config, deployment, anchor, daemon, verb, *, ledger=None):
        """Stamp an adopted stack's anchor, then check the stamp it now carries."""
        result = shell.run(
            [
                "kubectl",
                "label",
                "namespace",
                anchor.name,
                f"{ownership.DAEMON_LABEL}={daemon}",
                f"{ownership.DEPLOYMENT_LABEL}={deployment.uid}",
                f"app.kubernetes.io/managed-by={ownership.MANAGED_BY_VALUE}",
            ],
            timeout=30,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or "could not label namespace")
        ownership.check_namespace(config, deployment, verb, ledger=ledger)

    def take_over_anchor(self, deployment, anchor, daemon):
        """Replace the predecessor's daemon on an anchor, only while the anchor still carries
        both the predecessor's daemon and this incarnation."""
        # JSON patch tests make replacement conditional on the existing labels and resourceVersion.
        version_test = (
            [
                {
                    "op": "test",
                    "path": "/metadata/resourceVersion",
                    "value": anchor.stamp.resource_version,
                }
            ]
            if anchor.stamp.resource_version is not None
            else []
        )
        patch = version_test + [
            {
                "op": "test",
                "path": "/metadata/labels/" + ownership.DAEMON_LABEL.replace("/", "~1"),
                "value": deployment.taken_from_daemon,
            },
            {
                "op": "test",
                "path": "/metadata/labels/" + ownership.DEPLOYMENT_LABEL.replace("/", "~1"),
                "value": deployment.uid,
            },
            {
                "op": "replace",
                "path": "/metadata/labels/" + ownership.DAEMON_LABEL.replace("/", "~1"),
                "value": daemon,
            },
        ]
        answer = shell.run(
            [
                "kubectl",
                "patch",
                "namespace",
                anchor.name,
                "--type=json",
                "-p",
                json.dumps(patch),
            ],
            timeout=30,
        )
        if answer.returncode:
            raise RuntimeError(answer.stderr.strip() or "namespace ownership changed")

    def anchor_missing(self, deployment, namespace_names) -> bool:
        """Whether a listing of the box's namespaces shows the stack's anchor gone."""
        return deployment.namespace not in namespace_names

    def owns_process(self, deployment, checkout) -> bool:
        """Whether a discovered start process in `checkout` can be this deployment's stack. Its
        namespace's stamp, checked next, identifies it."""
        return True

    def exists(self, config, deployment) -> bool:
        """Whether the stack still has somewhere to run: its namespace. Raises when unknown."""
        return namespace_exists(config, deployment.namespace)

    def pause(self, config, ledger, deployment, state, record):
        """Stop the stack. `state` is what an earlier attempt recorded, or None; `record(state)`
        persists a first snapshot, before anything is stopped, and returns what was recorded."""
        namespace = deployment.namespace
        workloads = _items(namespace, "deployments,statefulsets")
        if state is None:
            replicas = [
                dict(
                    kind=item["kind"],
                    name=item["metadata"]["name"],
                    replicas=item.get("spec", {}).get("replicas", 1),
                )
                for item in workloads
            ]
            cronjobs = [
                dict(
                    name=item["metadata"]["name"],
                    was_suspended=item.get("spec", {}).get("suspend", False),
                )
                for item in _items(namespace, "cronjobs")
            ]
            state = record({"replicas": replicas, "cronjobs": cronjobs})
        for workload in workloads:
            retention = workload.get("spec", {}).get("persistentVolumeClaimRetentionPolicy") or {}
            if workload["kind"] == "StatefulSet" and retention.get("whenScaled") == "Delete":
                resource = f"statefulset/{workload['metadata']['name']}"
                raise PauseError(
                    f"{resource} deletes PVCs on scale-down; set whenScaled=Retain before retrying",
                )
        for workload in state["replicas"]:
            resource = f"{workload['kind'].lower()}/{workload['name']}"
            _kubectl(namespace, "scale", resource, "--replicas=0", config=config, ledger=ledger)
        for cronjob in state["cronjobs"]:
            _kubectl(
                namespace,
                "patch",
                f"cronjob/{cronjob['name']}",
                "--type=merge",
                "-p",
                json.dumps({"spec": {"suspend": True}}),
                config=config,
                ledger=ledger,
            )
        _wait_stopped(namespace)

    def resume(self, config, ledger, deployment, state):
        """Restore the state pause recorded: scale workloads back and unsuspend cronjobs."""
        namespace = deployment.namespace
        for workload in state["replicas"]:
            resource = f"{workload['kind'].lower()}/{workload['name']}"
            _kubectl(
                namespace,
                "scale",
                resource,
                f"--replicas={workload['replicas']}",
                config=config,
                ledger=ledger,
            )
        for cronjob in state["cronjobs"]:
            if not cronjob["was_suspended"]:
                _kubectl(
                    namespace,
                    "patch",
                    f"cronjob/{cronjob['name']}",
                    "--type=merge",
                    "-p",
                    json.dumps({"spec": {"suspend": False}}),
                    config=config,
                    ledger=ledger,
                )

    def freeze(self, config, deployment, namespace, replicas_path):
        """Stop a fixture build's stack before its databases are templated: save the build's
        replica counts, then scale its deployments to zero."""
        if replicas_path is not None:
            status = shell.run(
                ["kubectl", "-n", namespace, "get", "deployments", "-o", "json"], timeout=30
            )
            if status.returncode:
                raise StackError(status.stderr.strip() or "could not save build replica counts")
            replicas_path.write_text(
                json.dumps(
                    {
                        item["metadata"]["name"]: item["spec"].get("replicas", 1)
                        for item in json.loads(status.stdout)["items"]
                    }
                )
            )
        ownership.check_namespace(config, deployment, "freeze")
        _scale_to_zero(namespace)

    def verify_clean_stop(
        self,
        config,
        deployment,
        namespace: str | None = None,
        *,
        containers: Iterable[str] | None = None,
        ledger=None,
    ) -> None:
        """CoW volume fixtures are not supported on the Kubernetes runtime (ADR 0027)."""
        raise StackError(
            "refusing volume capture: CoW volume fixtures are not supported on the "
            "kubernetes runtime; next: use `runtime: host` or `runtime: container` in "
            "cobox.yaml, or remove `volumes` from describe"
        )

    def thaw(self, config, ledger, deployment, replicas_path):
        """Scale a frozen fixture build back to the replica counts freeze saved."""
        for item in saved_replicas(replicas_path):
            _kubectl(
                deployment.namespace,
                "scale",
                f"{item['kind'].lower()}/{item['name']}",
                f"--replicas={item['replicas']}",
                config=config,
                ledger=ledger,
            )


class HostStack:
    name = "host"
    # The stack is the start job's processes: stopping the job stops it, resume reruns start
    # through recovery, and a frozen build is discarded.
    resumes_in_place = False
    exits_on_start = False

    def unavailable(self, config) -> str | None:
        """Every box can run host processes."""
        return None

    def create_anchor(self, config, deployment, namespace, *, ledger=None):
        """The fork stamp, written when cobox created the fork, is the anchor."""

    def check_anchor(self, config, deployment, verb, *, ledger=None):
        """ownership.check_anchor has checked the fork; unit stops check their own stamps."""

    def delete_anchor(self, config, deployment, *, ledger=None):
        """Nothing outside the fork and the job units to delete."""

    def destroy_stack(self, config, deployment, *, ledger=None):
        """Nothing outside the fork and the job units to delete."""

    def check_adoptable(self, deployment):
        """Host stacks are anchored by their fork stamp, which can be written on adopt."""

    def start_environment(self, config, deployment) -> dict[str, str]:
        return {}

    def verify_started(self, config, deployment, *, ledger=None) -> None:
        """No post-start container policy checks for host stacks."""

    def observe_supervisor(self, config, deployment):
        """Host stacks use the systemd start supervisor unit."""
        return None

    def read_stamp(self, checkout, namespace, *, legacy_fork_stamp_names: Iterable[str] = ()):
        """The fork's stamp stands where a namespace's labels would."""
        return ownership.read_fork(checkout, legacy_names=legacy_fork_stamp_names)

    def read_anchors(self, namespace) -> list[Anchor]:
        """A host stack's anchors are its fork and job units, which callers check themselves."""
        return []

    def stamp_anchor(self, config, deployment, anchor, daemon, verb, *, ledger=None):
        raise StackError("a host stack has no anchor besides its fork")

    def take_over_anchor(self, deployment, anchor, daemon):
        raise StackError("a host stack has no anchor besides its fork")

    def anchor_missing(self, deployment, namespace_names) -> bool:
        """A host stack has no namespace to list; its fork is its anchor."""
        return False

    def owns_process(self, deployment, checkout) -> bool:
        """A host stack is known by its checkout: a same-named process elsewhere is not this
        deployment, and its PID must never be recorded as ours."""
        return Path(checkout).resolve() == Path(deployment.checkout_path).resolve()

    def exists(self, config, deployment) -> bool:
        """Whether the stack still has anything: its fork, or a start unit still running.
        Raises when systemd cannot answer, which callers treat as unknown."""
        if deployment.checkout_path and Path(deployment.checkout_path).is_dir():
            return True
        if not deployment.unit_name:
            return False
        from cobox.core import units

        state = units.show_properties(deployment.unit_name, "ActiveState", value=True)
        return state not in ("inactive", "failed", "")

    def pause(self, config, ledger, deployment, state, record):
        """Stopping the start job stopped the stack; record an empty snapshot."""
        if state is None:
            record({"replicas": [], "cronjobs": []})

    def resume(self, config, ledger, deployment, state):
        """A paused host stack resumes through recovery; its completed pause recorded an empty
        snapshot, so there is nothing to restore."""
        if list(state["replicas"]) or list(state["cronjobs"]):
            raise StackError("a host stack has no workloads to restore")

    def freeze(self, config, deployment, namespace, replicas_path):
        """A host stack has no replicas: stop its start job, which ends its processes."""
        from cobox.core import units
        from cobox.core.db import Database
        from cobox.core.ledger import Ledger

        if replicas_path is not None:
            replicas_path.write_text("{}")
        if deployment.unit_name:
            units.stop(
                deployment.unit_name,
                config=config,
                deployment=deployment,
                ledger=Ledger(Database(config.database_path), config=config),
            )

    def verify_clean_stop(
        self,
        config,
        deployment,
        namespace: str | None = None,
        *,
        containers: Iterable[str] | None = None,
        ledger=None,
    ) -> None:
        """Verify the stopped host unit exited cleanly and was not killed by SIGKILL (ADR 0027).

        Reads the atomic ExecStopPost stop-outcome record (`<log>.stop.json`) so `--collect`
        unloading or SIGKILL cannot mask an unclean stop. Refuses fail-fast when the record is
        missing or indicates anything other than SERVICE_RESULT=success, EXIT_CODE=exited,
        EXIT_STATUS=0.
        """
        from cobox.core import resource_usage, units
        from cobox.core.db import Database
        from cobox.core.ledger import Ledger

        unit = deployment.unit_name
        if not unit:
            raise StackError(
                "refusing volume capture: host deployment has no recorded start unit; "
                "next: verify the build deployment ran cleanly and retry fixture build"
            )
        try:
            props = units.unit_exit_state(unit)
        except (OSError, RuntimeError) as error:
            raise StackError(
                f"refusing volume capture: could not inspect stopped unit {unit}: {error}; "
                "next: check `systemctl --user status` and retry fixture build"
            ) from error
        load_state = props.get("LoadState", "")
        active_state = props.get("ActiveState", "")
        if load_state != "not-found" and active_state in {
            "active",
            "activating",
            "deactivating",
            "reloading",
        }:
            raise StackError(
                f"refusing volume capture: host unit {unit} is still {active_state} after "
                "freeze; next: wait for clean shutdown and retry fixture build"
            )

        ledger = Ledger(Database(config.database_path), config=config)
        log_path: Path | None = None
        for job in ledger.list_jobs():
            if job.unit_name == unit and job.log_path:
                log_path = Path(job.log_path)
                break
        if log_path is None:
            raise StackError(
                f"refusing volume capture: no recorded start job log for host unit {unit}; "
                "next: ensure the host stack was started and stopped cleanly before retrying "
                "fixture build"
            )

        stop_file = resource_usage.stop_outcome_path(log_path)
        try:
            outcome = resource_usage.read_stop_outcome(log_path)
        except (OSError, ValueError) as error:
            raise StackError(
                f"refusing volume capture: could not read ExecStopPost stop outcome "
                f"{stop_file}: {error}; next: retry fixture build"
            ) from error
        if outcome is None:
            raise StackError(
                f"refusing volume capture: host unit {unit} has no recorded ExecStopPost stop "
                f"outcome at {stop_file}; next: ensure the host stack stops cleanly under "
                "systemd before retrying fixture build"
            )

        service_result = (outcome.get("service_result") or "").strip()
        exit_code = (outcome.get("exit_code") or "").strip()
        exit_status = (outcome.get("exit_status") or "").strip()
        unclean_reasons: list[str] = []
        if service_result != "success":
            if service_result == "timeout":
                unclean_reasons.append("stop-timeout escalation (SIGKILL)")
            elif service_result == "oom-kill":
                unclean_reasons.append("OOM kill (SIGKILL)")
            else:
                unclean_reasons.append(f"SERVICE_RESULT={service_result or 'missing'}")
        if exit_code != "exited":
            if exit_code in {"killed", "dumped"} and exit_status in {"9", "KILL", "SIGKILL"}:
                unclean_reasons.append("killed by SIGKILL")
            elif exit_code == "dumped":
                unclean_reasons.append(f"core dumped (EXIT_STATUS={exit_status or 'unknown'})")
            elif exit_code == "killed":
                unclean_reasons.append(f"killed by signal {exit_status or 'unknown'}")
            else:
                unclean_reasons.append(f"EXIT_CODE={exit_code or 'missing'}")
        if exit_status != "0":
            if exit_status == "137":
                unclean_reasons.append("exited with status 137 (SIGKILL)")
            elif exit_code == "exited" or not unclean_reasons:
                unclean_reasons.append(f"exited with status {exit_status or 'missing'}")
        if unclean_reasons:
            detail = ", ".join(dict.fromkeys(unclean_reasons))
            raise StackError(
                f"refusing volume capture: host unit {unit} did not exit cleanly ({detail}; "
                f"SERVICE_RESULT={service_result or 'missing'}, "
                f"EXIT_CODE={exit_code or 'missing'}, "
                f"EXIT_STATUS={exit_status or 'missing'}); "
                "next: ensure the app handles SIGTERM cleanly within its stop grace period "
                "before retrying fixture build"
            )

        # Also reject if the live systemd unit still reports a failed state or non-zero .exit.
        if load_state != "not-found":
            result = props.get("Result", "")
            exec_code = props.get("ExecMainCode", "")
            exec_status = props.get("ExecMainStatus", "")
            if active_state == "failed" or result not in {"", "success"}:
                raise StackError(
                    f"refusing volume capture: host unit {unit} reported ActiveState="
                    f"{active_state}, Result={result}, ExecMainCode={exec_code}, "
                    f"ExecMainStatus={exec_status}; next: ensure the app handles SIGTERM cleanly "
                    "before retrying fixture build"
                )
        exit_file = log_path.with_suffix(".exit")
        if exit_file.is_file():
            raw_exit = exit_file.read_text(encoding="utf-8").strip()
            if raw_exit and raw_exit != "0":
                sig_hint = " (SIGKILL)" if raw_exit in {"137", "-9"} else ""
                raise StackError(
                    f"refusing volume capture: host unit {unit} exited with status "
                    f"{raw_exit}{sig_hint}; next: ensure the app handles SIGTERM cleanly "
                    "before retrying fixture build"
                )

    def thaw(self, config, ledger, deployment, replicas_path):
        raise StackError("a frozen host build is discarded, never thawed")


def _dedup_container_ids(ids: Iterable[str]) -> list[str]:
    """Deduplicate container IDs while collapsing 12-char short IDs into matching full IDs."""
    cleaned = [cid.strip() for cid in ids if isinstance(cid, str) and cid.strip()]
    # Prefer longer IDs first so short prefixes collapse cleanly into their full ID.
    ordered: list[str] = []
    for cid in sorted(cleaned, key=len, reverse=True):
        if any(existing == cid or existing.startswith(cid) for existing in ordered):
            continue
        ordered.append(cid)
    return sorted(ordered)


def _stack_containers(network: str, *, deployment_uid: str | None = None) -> list[str]:
    """Return every container ID attached to `network` or labeled for `deployment_uid`."""
    ids: list[str] = []
    if network:
        ps = shell.run(
            [
                "docker",
                "ps",
                "-a",
                "--no-trunc",
                "--filter",
                f"network={network}",
                "--format",
                "{{.ID}}",
            ],
            timeout=30,
        )
        if ps.returncode == 0:
            ids.extend(line.strip() for line in ps.stdout.splitlines() if line.strip())
        elif not ownership._docker_not_found(ps.stderr, kind="network", name=network):
            raise StackError(ps.stderr.strip() or f"docker ps failed for network {network}")
        obj, stamp = ownership.inspect_docker_network(network)
        if stamp.error:
            raise StackError(f"could not inspect anchor network {network}: {stamp.error}")
        if obj and isinstance(obj.get("Containers"), dict):
            ids.extend(obj["Containers"].keys())
    if deployment_uid:
        labeled = shell.run(
            [
                "docker",
                "ps",
                "-a",
                "--no-trunc",
                "--filter",
                f"label={ownership.DEPLOYMENT_LABEL}={deployment_uid}",
                "--format",
                "{{.ID}}",
            ],
            timeout=30,
        )
        if labeled.returncode == 0:
            ids.extend(line.strip() for line in labeled.stdout.splitlines() if line.strip())
        else:
            raise StackError(
                labeled.stderr.strip() or f"docker ps failed for deployment {deployment_uid}"
            )
    return _dedup_container_ids(ids)


def _image_volumes(image: str, *, strict: bool = False) -> dict[str, object]:
    """Read Dockerfile VOLUME declarations from `docker image inspect <image>`."""
    result = shell.run(["docker", "image", "inspect", image], timeout=30)
    if result.returncode:
        if strict:
            raise StackError(result.stderr.strip() or f"could not inspect Docker image {image!r}")
        return {}
    try:
        payload = json.loads(result.stdout)
        obj = payload[0] if isinstance(payload, list) and payload else payload
        if not isinstance(obj, dict):
            raise ValueError("unexpected image inspect payload")
        volumes = (obj.get("Config") or {}).get("Volumes") or {}
        if not isinstance(volumes, dict):
            raise ValueError("image Config.Volumes must be a mapping")
        return volumes
    except (ValueError, KeyError, TypeError) as error:
        if strict:
            raise StackError(
                f"invalid docker image inspect output for {image!r}: {error}"
            ) from error
        return {}


def _is_allowed_store_alias(alias: str, *, full_id: str, cname: str, deployment) -> bool:
    """Allow only container IDs or instance-unique container names on shared store networks."""
    if not alias:
        return True
    if full_id:
        short_id = full_id[:12]
        if alias in {full_id, short_id} or (len(alias) >= 12 and full_id.startswith(alias)):
            return True
    if alias == cname:
        instance = getattr(deployment, "instance", None) or ""
        namespace = getattr(deployment, "namespace", None) or ""
        uid = getattr(deployment, "uid", None) or ""
        if (
            (instance and instance in cname)
            or (namespace and namespace in cname)
            or (uid and uid in cname)
        ):
            return True
    return False


def _verify_store_network_aliases(info: dict, cname: str, store_network: str, deployment) -> None:
    """Refuse generic service aliases on a shared store Docker network (ADR 0027)."""
    networks = (info.get("NetworkSettings") or {}).get("Networks") or {}
    if not isinstance(networks, dict):
        return
    net_cfg = networks.get(store_network)
    if not isinstance(net_cfg, dict):
        return
    aliases = net_cfg.get("Aliases") or []
    if not isinstance(aliases, list):
        return
    full_id = (info.get("Id") or "").strip()
    bad = [
        alias
        for alias in aliases
        if isinstance(alias, str)
        and not _is_allowed_store_alias(alias, full_id=full_id, cname=cname, deployment=deployment)
    ]
    if bad:
        raise StackError(
            f"container {cname} exposes shared alias(es) {bad!r} on shared store network "
            f"{store_network!r}; shared store networks must not carry generic service aliases "
            f"that collide across stacks; next: reconnect {cname} to {store_network} with no "
            f"--alias (docker network connect {store_network} {cname})"
        )


def _stop_owned_containers_best_effort(config, deployment, *, ledger=None) -> None:
    """Immediately stop owned running containers after a post-start policy violation.

    Never touches unlabeled, partially stamped, or foreign containers (ADR 0008).
    """
    if config is None:
        return
    try:
        daemon = ownership.lock_identity(config)
        expected = ownership.deployment_stamp(daemon, deployment) | {
            "managed_by": ownership.MANAGED_BY_VALUE
        }
        containers = _stack_containers(
            deployment.namespace, deployment_uid=getattr(deployment, "uid", None)
        )
    except (StackError, RuntimeError, ValueError, OSError, subprocess.SubprocessError):
        return
    for cid in containers:
        info, stamp = ownership.inspect_docker_container(cid)
        if stamp.missing or stamp.error or info is None or stamp.value is None:
            continue
        if not all(stamp.value.get(key) == value for key, value in expected.items()):
            continue
        if not (info.get("State") or {}).get("Running"):
            continue
        try:
            ownership.stop_container(
                config,
                deployment,
                cid,
                timeout=DEFAULT_STOP_GRACE_SECONDS,
                ledger=ledger,
            )
        except (ownership.NotOwned, RuntimeError, OSError, subprocess.SubprocessError):
            continue


def _url_needs_host_gateway(url: str | None) -> bool:
    if not url:
        return False
    try:
        host = (urlsplit(url).hostname or "").lower()
    except ValueError:
        return False
    if not host:
        return False
    if host == "host.docker.internal":
        return True
    return host not in _LOOPBACK_HOSTS


def needs_host_gateway(config, deployment=None) -> bool:
    """Whether a bound store is configured on the host/Docker bridge gateway."""
    if config is None:
        return False
    bound = infra.for_row(config, deployment) if deployment is not None else config
    settings = bound.infra
    if (
        settings.postgres_store is not None
        and not settings.postgres_network
        and _url_needs_host_gateway(settings.postgres_url)
    ):
        return True
    return bool(
        settings.qdrant_store is not None
        and not settings.qdrant_network
        and (
            _url_needs_host_gateway(settings.qdrant_url)
            or _url_needs_host_gateway(settings.qdrant_http_url)
        )
    )


def host_gateway_args(config, deployment=None, *, force: bool = False) -> list[str]:
    """Return Linux Docker host-gateway flags when reaching a host-bound store."""
    if force or needs_host_gateway(config, deployment):
        return ["--add-host=host.docker.internal:host-gateway"]
    return []


def verify_container_policies(
    config,
    deployment,
    *,
    network: str | None = None,
    containers: Iterable[str] | None = None,
    ledger=None,
) -> list[dict]:
    """Enforce ADR 0027 container policies on every container belonging to the stack."""
    net_name = network or deployment.namespace
    deployment_uid = getattr(deployment, "uid", None)
    container_ids = (
        _dedup_container_ids(containers)
        if containers is not None
        else _stack_containers(net_name, deployment_uid=deployment_uid)
    )
    anchor_obj, anchor_stamp = (
        ownership.inspect_docker_network(net_name) if net_name else (None, None)
    )
    if anchor_stamp is not None and anchor_stamp.error:
        raise StackError(f"could not inspect anchor network {net_name}: {anchor_stamp.error}")
    anchor_id = anchor_obj.get("Id") if isinstance(anchor_obj, dict) else None
    declared_ports = set((getattr(deployment, "ports", None) or {}).values())
    store_nets = (
        list(dict.fromkeys(infra.bound_store_networks(config, deployment).values()))
        if config is not None
        else []
    )
    inspected: list[dict] = []
    for cid in container_ids:
        ownership.check_docker_container(config, deployment, cid, "verify", ledger=ledger)
        info, stamp = ownership.inspect_docker_container(cid)
        if stamp.missing or info is None:
            raise StackError(f"container {cid} disappeared during policy verification")
        if stamp.error:
            next_hint = stamp.error_next or "retry when docker answers"
            raise ownership.NotOwned(
                f"refusing container {cid}: stamp unreadable: {stamp.error}; next: {next_hint}"
            )
        cname = (info.get("Name") or "").lstrip("/") or cid
        networks = (info.get("NetworkSettings") or {}).get("Networks") or {}
        attached_to_anchor = isinstance(networks, dict) and (
            net_name in networks
            or (
                bool(anchor_id)
                and any(
                    isinstance(cfg, dict) and cfg.get("NetworkID") == anchor_id
                    for cfg in networks.values()
                )
            )
        )
        if net_name and not attached_to_anchor:
            raise StackError(
                f"container {cname} is labeled for deployment {deployment_uid!r} but is not "
                f"attached to stack anchor network {net_name!r}; "
                f"next: start container with --network {net_name}"
            )

        host_config = info.get("HostConfig") or {}
        restart_policy = host_config.get("RestartPolicy") or {}
        restart_name = restart_policy.get("Name")
        if restart_name != "no":
            raise StackError(
                f"container {cname} has restart policy {restart_name!r}, must be 'no'; "
                "auto-restart policies break pause and pressure relief; "
                "next: start container with --restart=no"
            )

        # Published host ports must bind strictly to 127.0.0.1:<explicit_reserved_port>.
        port_maps = [
            host_config.get("PortBindings") or {},
            (info.get("NetworkSettings") or {}).get("Ports") or {},
        ]
        for port_map in port_maps:
            if not isinstance(port_map, dict):
                continue
            for container_port, bindings in port_map.items():
                if not bindings:
                    continue
                for binding in bindings:
                    host_ip = binding.get("HostIp")
                    host_port = binding.get("HostPort")
                    if host_ip != "127.0.0.1":
                        shown_ip = host_ip if host_ip else "0.0.0.0"
                        raise StackError(
                            f"container {cname} publishes {container_port} on "
                            f"{shown_ip}:{host_port or ''}; published host ports must bind "
                            "strictly to 127.0.0.1; next: publish ports with "
                            "-p 127.0.0.1:<reserved_port>:<container_port>"
                        )
                    if (
                        not isinstance(host_port, str)
                        or not host_port.isdigit()
                        or not (1 <= int(host_port) <= 65535)
                    ):
                        raise StackError(
                            f"container {cname} publishes {container_port} with invalid or "
                            f"ephemeral host port {host_port!r}; next: bind an explicit reserved "
                            "loopback port 127.0.0.1:<reserved_port>:<container_port>"
                        )
                    if int(host_port) not in declared_ports:
                        declared_desc = str(sorted(declared_ports)) if declared_ports else "none"
                        raise StackError(
                            f"container {cname} publishes unreserved host port "
                            f"127.0.0.1:{host_port} (declared ports: {declared_desc}); "
                            "next: declare the port in describe.ports and bind only reserved ports"
                        )

        # Refuse unlabeled anonymous Docker volumes and uncovered image VOLUME declarations.
        mounts = info.get("Mounts") or []
        covered_destinations: set[str] = set()
        for mount in mounts:
            mount_type = mount.get("Type")
            destination = mount.get("Destination") or "<unknown>"
            if mount_type == "volume":
                raise StackError(
                    f"container {cname} has unlabeled anonymous Docker volume mount at "
                    f"{destination!r}; next: replace it with a declared cobox bind mount or "
                    f"tmpfs at {destination}"
                )
            if mount_type in {"bind", "tmpfs"} and mount.get("Destination"):
                covered_destinations.add(posixpath.normpath(mount["Destination"]))
        tmpfs_map = host_config.get("Tmpfs") or {}
        if isinstance(tmpfs_map, dict):
            for dest in tmpfs_map:
                if isinstance(dest, str) and dest.strip():
                    covered_destinations.add(posixpath.normpath(dest))

        config_section = info.get("Config") or {}
        declared_volumes = config_section.get("Volumes") or {}
        if not declared_volumes:
            image_ref = config_section.get("Image") or info.get("Image")
            if isinstance(image_ref, str) and image_ref.strip():
                declared_volumes = _image_volumes(image_ref, strict=False)
        for volume_path in sorted(declared_volumes):
            normalized = posixpath.normpath(volume_path)
            if normalized not in covered_destinations:
                raise StackError(
                    f"container {cname} image declares VOLUME {volume_path!r} without a "
                    "declared cobox bind mount or tmpfs; next: bind-mount a declared cobox "
                    f"volume or mount tmpfs at {volume_path}"
                )

        # Refuse generic service aliases on any attached shared store network (ADR 0027).
        for store_net in store_nets:
            _verify_store_network_aliases(info, cname, store_net, deployment)

        inspected.append(info)
    return inspected


def verify_clean_stop(config, deployment, containers: Iterable[str], *, ledger=None) -> None:
    """Verify every stopped container exited cleanly (not SIGKILL / OOM) before fixture capture."""
    for cid in _dedup_container_ids(containers):
        ownership.check_docker_container(config, deployment, cid, "verify", ledger=ledger)
        info, stamp = ownership.inspect_docker_container(cid)
        if stamp.missing or info is None:
            raise StackError(
                f"container {cid} is missing after stop; refusing capture of unknown volume state"
            )
        if stamp.error:
            raise StackError(f"container {cid} state unreadable after stop: {stamp.error}")
        cname = (info.get("Name") or "").lstrip("/") or cid
        state = info.get("State") or {}
        if state.get("Running"):
            raise StackError(
                f"container {cname} is still running after stop; refusing capture; "
                "next: ensure the container stops on SIGTERM and retry"
            )
        exit_code = state.get("ExitCode")
        if state.get("OOMKilled"):
            raise StackError(
                f"container {cname} was OOM-killed (OOMKilled=true, exit_code={exit_code}); "
                "refusing capture of potentially torn volume; "
                "next: increase available memory and retry"
            )
        if exit_code == 137:
            raise StackError(
                f"container {cname} was killed by SIGKILL (exit_code=137); "
                "refusing capture of potentially torn volume; "
                "next: increase stop grace period so the container shuts down cleanly on SIGTERM"
            )
        if type(exit_code) is not int or exit_code != 0:
            raise StackError(
                f"container {cname} did not exit cleanly (exit_code={exit_code}); "
                "refusing capture of potentially torn volume; "
                "next: inspect container shutdown logs and retry"
            )


class ContainerStack:
    name = "container"
    # Containers are supervised by dockerd and outlive start: pause stops them gracefully,
    # resume starts them in place, and frozen fixture builds thaw in place (ADR 0022, ADR 0027).
    resumes_in_place = True
    exits_on_start = True

    def unavailable(self, config) -> str | None:
        """Container stacks require docker on PATH."""
        if shutil.which("docker") is None:
            return (
                "runs in Docker containers, but docker is missing on PATH; "
                "install docker or put it on PATH"
            )
        return None

    def create_anchor(self, config, deployment, namespace, *, ledger=None):
        ownership.create_docker_network(config, deployment, namespace, ledger=ledger)

    def check_anchor(self, config, deployment, verb, *, ledger=None):
        ownership.check_docker_network(config, deployment, verb, ledger=ledger)

    def delete_anchor(self, config, deployment, *, ledger=None):
        """Remove stamped containers for the deployment, then the anchor network last."""
        stamp = ownership.check_docker_network(config, deployment, "remove", ledger=ledger)
        containers = _stack_containers(deployment.namespace, deployment_uid=deployment.uid)
        if stamp.missing and not containers:
            return
        # Fail closed on any unlabeled or foreign container before touching any resource.
        inspected: list[tuple[str, dict | None]] = []
        for cid in containers:
            ownership.check_docker_container(config, deployment, cid, "remove", ledger=ledger)
            info, _ = ownership.inspect_docker_container(cid)
            inspected.append((cid, info))
        for cid, info in inspected:
            if info and (info.get("State") or {}).get("Running"):
                ownership.stop_container(
                    config,
                    deployment,
                    cid,
                    timeout=DEFAULT_STOP_GRACE_SECONDS,
                    ledger=ledger,
                )
            ownership.remove_container(config, deployment, cid, ledger=ledger)
        if not stamp.missing:
            ownership.remove_network(config, deployment, ledger=ledger)

    def destroy_stack(self, config, deployment, *, ledger=None):
        """Ensure all stamped stack containers and the anchor bridge network are removed."""
        self.delete_anchor(config, deployment, ledger=ledger)

    def read_stamp(self, checkout, namespace, *, legacy_fork_stamp_names: Iterable[str] = ()):
        """The stamp that says who owns a container stack: its anchor bridge network's labels."""
        return ownership.read_docker_network(namespace)

    def read_anchors(self, namespace) -> list[Anchor]:
        """The stack's anchor besides its fork: its per-stack bridge network."""
        return [Anchor("network", namespace, ownership.read_docker_network(namespace), "docker")]

    def check_adoptable(self, deployment):
        """Docker labels are immutable after creation; refuse adopting unmanaged Docker stacks."""
        source = getattr(deployment, "checkout_path", None) or "."
        revision = (
            getattr(deployment, "revision", None)
            or getattr(deployment, "checkout_revision", None)
            or "HEAD"
        )
        next_cmd = (
            f"cobox deploy --rev {shlex.quote(str(revision))} --fork "
            f"--source {shlex.quote(str(source))}"
        )
        raise ownership.NotOwned(
            f"refusing to adopt container stack {deployment.instance!r}: "
            "Docker labels are immutable after creation and unmanaged third-party Docker stacks "
            "cannot be stamped in place",
            next_cmd,
        )

    def stamp_anchor(self, config, deployment, anchor, daemon, verb, *, ledger=None):
        self.check_adoptable(deployment)

    def take_over_anchor(self, deployment, anchor, daemon):
        """Docker network labels are immutable: verify the predecessor stamp without recreating
        or restarting containers (ADR 0009, ADR 0027)."""
        current = ownership.read_docker_network(anchor.name)
        if current.missing:
            return
        if current.error:
            raise RuntimeError(f"anchor network {anchor.name} stamp unreadable: {current.error}")
        expected = {
            "daemon": deployment.taken_from_daemon,
            "deployment": deployment.uid,
            "managed_by": ownership.MANAGED_BY_VALUE,
        }
        if any((current.value or {}).get(key) != value for key, value in expected.items()):
            raise RuntimeError(f"anchor network {anchor.name} ownership changed before takeover")

    def anchor_missing(self, deployment, namespace_names) -> bool:
        """Kubernetes namespace listings never cover Docker anchor networks."""
        return False

    def owns_process(self, deployment, checkout) -> bool:
        return Path(checkout).resolve() == Path(deployment.checkout_path).resolve()

    def exists(self, config, deployment) -> bool:
        """Whether the stack's anchor Docker bridge network exists. Raises when Docker fails."""
        if not deployment.namespace:
            return False
        stamp = ownership.read_docker_network(deployment.namespace)
        if stamp.missing:
            return False
        if stamp.error:
            raise RuntimeError(stamp.error)
        return True

    def start_environment(self, config, deployment) -> dict[str, str]:
        """Fixed environment contract passed to external `runtime: container` adapters."""
        daemon_id = config.require_daemon_id()
        deployment_uid = deployment.uid or ""
        ports_json = json.dumps(deployment.ports or {}, sort_keys=True)
        store_nets = infra.bound_store_networks(config, deployment)
        use_gateway = bool(host_gateway_args(config, deployment))
        env: dict[str, str] = {
            "COBOX_CONTAINER_NETWORK": deployment.namespace,
            "COBOX_DAEMON_ID": daemon_id,
            "COBOX_DEPLOYMENT_UID": deployment_uid,
            "COBOX_INSTANCE": deployment.instance,
            "COBOX_PORTS_JSON": ports_json,
        }
        for name, port in sorted((deployment.ports or {}).items()):
            key = "".join(ch if ch.isalnum() else "_" for ch in name.upper())
            if key:
                env[f"COBOX_PORT_{key}"] = str(port)
        if store_nets:
            ordered = list(dict.fromkeys(store_nets.values()))
            env["COBOX_STORE_NETWORKS"] = ",".join(ordered)
            if "postgres" in store_nets:
                env["COBOX_POSTGRES_NETWORK"] = store_nets["postgres"]
            if "qdrant" in store_nets:
                env["COBOX_QDRANT_NETWORK"] = store_nets["qdrant"]
        if use_gateway:
            env["COBOX_HOST_GATEWAY"] = "1"
        return env

    def connect_store_networks(
        self,
        config,
        deployment,
        containers: Iterable[str] | None = None,
        *,
        ledger=None,
    ) -> list[tuple[str, str]]:
        """Attach stamped stack containers to bound shared store networks with NO generic alias."""
        if config is None:
            return []
        store_nets = list(dict.fromkeys(infra.bound_store_networks(config, deployment).values()))
        if not store_nets:
            return []
        targets = (
            _dedup_container_ids(containers)
            if containers is not None
            else _stack_containers(deployment.namespace, deployment_uid=deployment.uid)
        )
        connected: list[tuple[str, str]] = []
        for cid in targets:
            for network in store_nets:
                try:
                    ownership.connect_container_network(
                        config, deployment, cid, network, ledger=ledger
                    )
                except ownership.NotOwned:
                    raise
                except RuntimeError as error:
                    raise StackError(str(error)) from error
                info, stamp = ownership.inspect_docker_container(cid)
                if stamp.missing or info is None:
                    raise StackError(f"container {cid} disappeared while connecting to {network}")
                if stamp.error:
                    next_hint = stamp.error_next or "retry when docker answers"
                    raise ownership.NotOwned(
                        f"refusing container {cid}: stamp unreadable: {stamp.error}; "
                        f"next: {next_hint}"
                    )
                cname = (info.get("Name") or "").lstrip("/") or cid
                _verify_store_network_aliases(info, cname, network, deployment)
                connected.append((cid, network))
        return connected

    def verify_started(self, config, deployment, *, ledger=None) -> None:
        """Enforce policies, attach bound store networks alias-free, and stop owned violators."""
        try:
            verify_container_policies(config, deployment, ledger=ledger)
            self.connect_store_networks(config, deployment, ledger=ledger)
        except (StackError, ownership.NotOwned):
            _stop_owned_containers_best_effort(config, deployment, ledger=ledger)
            raise
        except RuntimeError as error:
            _stop_owned_containers_best_effort(config, deployment, ledger=ledger)
            raise StackError(str(error)) from error

    def verify_clean_stop(
        self,
        config,
        deployment,
        namespace: str | None = None,
        *,
        containers: Iterable[str] | None = None,
        ledger=None,
    ) -> None:
        target_containers = (
            list(containers)
            if containers is not None
            else _stack_containers(namespace or deployment.namespace, deployment_uid=deployment.uid)
        )
        if not target_containers:
            target_ns = namespace or deployment.namespace or deployment.instance
            raise StackError(
                f"refusing volume capture: no stamped containers found for {target_ns}; "
                "next: ensure the container stack ran and stopped cleanly before retrying "
                "fixture build"
            )
        verify_clean_stop(config, deployment, target_containers, ledger=ledger)

    def observe_supervisor(self, config, deployment):
        """Observe container liveness under dockerd rather than a systemd start unit (ADR 0027)."""
        if not deployment.namespace:
            return None
        stamp = ownership.read_docker_network(deployment.namespace)
        if stamp.missing:
            return "detached", "anchor network is absent", None
        if stamp.error:
            return "unknown", f"anchor network unreadable: {stamp.error}", None
        try:
            containers = _stack_containers(deployment.namespace, deployment_uid=deployment.uid)
        except StackError as error:
            return "unknown", f"container observation unavailable: {error}", None
        if not containers:
            return "detached", "no containers attached to anchor network", None
        daemon = config.require_daemon_id() if config else None
        stopped: list[str] = []
        for cid in containers:
            info, cstamp = ownership.inspect_docker_container(cid)
            if cstamp.error or not info:
                return "unknown", f"container {cid} metadata unreadable", None
            if daemon and (
                cstamp.daemon != daemon or (cstamp.value or {}).get("deployment") != deployment.uid
            ):
                return (
                    "unknown",
                    "container ownership metadata is missing, foreign or unreadable",
                    None,
                )
            if not (info.get("State") or {}).get("Running"):
                stopped.append((info.get("Name") or "").lstrip("/") or cid)
        if stopped:
            return "detached", f"container(s) stopped: {', '.join(stopped)}", None
        return "attached", "containers are running", None

    def pause(self, config, ledger, deployment, state, record):
        """Record stamped container identifiers before stopping them gracefully via docker stop."""
        self.check_anchor(config, deployment, "pause", ledger=ledger)
        if state is None:
            containers = _stack_containers(deployment.namespace, deployment_uid=deployment.uid)
            entries = []
            for cid in containers:
                ownership.check_docker_container(config, deployment, cid, "pause", ledger=ledger)
                info, stamp = ownership.inspect_docker_container(cid)
                if stamp.missing or info is None:
                    continue
                entries.append(
                    {
                        "kind": "Container",
                        "id": info.get("Id") or cid,
                        "name": (info.get("Name") or "").lstrip("/") or cid,
                    }
                )
            state = record({"replicas": entries, "cronjobs": []})
        for item in state["replicas"]:
            target = item.get("id") or item.get("name")
            if not target:
                raise PauseError("recorded pause state contains an empty container identifier")
            try:
                ownership.stop_container(
                    config,
                    deployment,
                    target,
                    timeout=DEFAULT_STOP_GRACE_SECONDS,
                    ledger=ledger,
                )
            except ownership.NotOwned:
                raise
            except RuntimeError as error:
                raise PauseError(str(error)) from error

    def resume(self, config, ledger, deployment, state):
        """Verify port reservations and container stamps, then start recorded containers."""
        if ledger is not None and deployment.ports:
            try:
                port_reservations.require(ledger, config, deployment.instance, verify=True)
            except ValueError as error:
                raise PauseError(str(error)) from error
        self.check_anchor(config, deployment, "resume", ledger=ledger)
        for item in state["replicas"]:
            target = item.get("id") or item.get("name")
            if not target:
                raise PauseError("recorded pause state contains an empty container identifier")
            try:
                ownership.start_container(config, deployment, target, ledger=ledger)
            except ownership.NotOwned:
                raise
            except RuntimeError as error:
                raise PauseError(str(error)) from error

    def freeze(self, config, deployment, namespace, replicas_path):
        """Record stamped containers, stop them gracefully, and verify clean exit before capture."""
        self.check_anchor(config, deployment, "freeze")
        containers = _stack_containers(namespace, deployment_uid=deployment.uid)
        entries = []
        for cid in containers:
            ownership.check_docker_container(config, deployment, cid, "freeze")
            info, stamp = ownership.inspect_docker_container(cid)
            if stamp.missing or info is None:
                continue
            entries.append(
                {
                    "kind": "Container",
                    "id": info.get("Id") or cid,
                    "name": (info.get("Name") or "").lstrip("/") or cid,
                }
            )
        if replicas_path is not None:
            replicas_path.write_text(json.dumps(entries))
        stopped_ids: list[str] = []
        for item in entries:
            target = item["id"]
            try:
                ownership.stop_container(
                    config, deployment, target, timeout=DEFAULT_STOP_GRACE_SECONDS
                )
            except ownership.NotOwned:
                raise
            except RuntimeError as error:
                raise StackError(str(error)) from error
            stopped_ids.append(target)
        if stopped_ids:
            self.verify_clean_stop(config, deployment, namespace, containers=stopped_ids)

    def thaw(self, config, ledger, deployment, replicas_path):
        """Verify port reservations and ownership stamps, then restart frozen containers."""
        if ledger is not None and deployment.ports:
            try:
                port_reservations.require(ledger, config, deployment.instance, verify=True)
            except ValueError as error:
                raise PauseError(str(error)) from error
        self.check_anchor(config, deployment, "thaw", ledger=ledger)
        for item in saved_replicas(replicas_path):
            target = item.get("id") or item.get("name")
            if not target:
                raise StackError("recorded freeze state contains an empty container identifier")
            try:
                ownership.start_container(config, deployment, target, ledger=ledger)
            except ownership.NotOwned:
                raise
            except RuntimeError as error:
                raise StackError(str(error)) from error


KUBERNETES = KubernetesStack()
HOST = HostStack()
CONTAINER = ContainerStack()


def for_runtime(runtime: str | None):
    """The stack runtime by name; rows from before the column, and absent manifests, are
    Kubernetes."""
    if runtime in (None, "kubernetes"):
        return KUBERNETES
    if runtime == "host":
        return HOST
    if runtime == "container":
        return CONTAINER
    raise ValueError(f"unknown runtime {runtime!r}")


def for_deployment(deployment):
    return for_runtime(getattr(deployment, "runtime", None))


def for_adapter(adapter):
    """The runtime an app's adapter belongs to, from the cobox.yaml it was read with."""
    return for_runtime(getattr(getattr(adapter, "manifest", None), "runtime", None))
