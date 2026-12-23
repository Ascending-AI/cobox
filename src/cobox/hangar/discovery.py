from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

from cobox.core import infra, runtimes, shell
from cobox.core.config import Config
from cobox.core.ledger import Ledger, LedgerError, fixture_readiness_reason
from cobox.core.models import parse_duration, parse_timestamp, timestamp, utc_now
from cobox.hangar.app import AdapterUnknown, AppContractError, read_manifest
from cobox.hangar.app.manifest import LegacyManifestError
from cobox.hangar.app.runtime import at_current, check_port_extension, in_checkout
from cobox.hangar.readiness import next_command, stop_start_job


class Discovery:
    """Observe app-owned stacks through their own adapters."""

    def __init__(self, config: Config, *, proc_root=Path("/proc"), http_transport=None):
        self.config = config
        self.proc_root = proc_root
        self.http_transport = http_transport
        self.ledger = None

    @staticmethod
    def _json_command(argv, *, timeout=10):
        result = shell.run(argv, timeout=timeout)
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or "command failed")
        return json.loads(result.stdout)

    def namespace_names(self):
        if not self.config.kubernetes:
            # Without Kubernetes a namespace's absence is unknown, never evidence it is gone.
            kubernetes_rows = [
                row["instance"]
                for row in (self.ledger.list_deployments() if self.ledger else [])
                if row["namespace"]
                and runtimes.for_runtime(row["runtime"]).unavailable(self.config)
                and row["state"] != "gone"
            ]
            if kubernetes_rows:
                raise RuntimeError(
                    "could not list namespaces; refusing startup: Kubernetes is disabled "
                    f"but deployments {', '.join(kubernetes_rows)} run on it; "
                    "next: set kubernetes = true in config.toml or destroy those deployments"
                )
            return set()
        try:
            payload = self._json_command(
                ["kubectl", "get", "namespaces", "--request-timeout=10s", "-o", "json"]
            )
            items = payload["items"]
            if not isinstance(items, list):
                raise ValueError("namespace items must be a list")
            names = {item["metadata"]["name"] for item in items}
            if any(not isinstance(name, str) or not name.strip() for name in names):
                raise ValueError("namespace names must not be empty")
            return names
        except (
            OSError,
            KeyError,
            TypeError,
            ValueError,
            RuntimeError,
            subprocess.TimeoutExpired,
        ) as error:
            raise RuntimeError(f"could not list namespaces; refusing startup: {error}") from error

    @staticmethod
    def _git_value(checkout, *args):
        result = shell.run(["git", "-C", str(checkout), *args], timeout=10)
        return result.stdout.strip() if not result.returncode else None

    def ready(self, deployment):
        return in_checkout(deployment.checkout_path, self.config, deployment.revision).ready(
            deployment.instance
        )

    def retry(self, deployment):
        return in_checkout(deployment.checkout_path, self.config, deployment.revision).retry(
            deployment.instance
        )

    def readiness(self, namespace, instance):
        if self.ledger is None:
            raise RuntimeError("readiness needs a recorded deployment checkout")
        deployment = self.ledger.get_deployment(instance)
        answer = self.ready(deployment)
        self.ledger.record_app_ready(instance, answer)
        return answer.state, answer.reason

    def discover_deployments(self, app=None):
        """Stacks one app's adapter reports from its own repository at its current revision;
        the single-app form's implicit app by default."""
        app = app or (self.config.app_entries[0] if self.config.app_entries else None)
        if app is None or app.repository is None:
            raise AppContractError("repository must be configured for discovery")
        with at_current(app.repository, self.config, setting=app.repository_setting) as adapter:
            if not adapter.manifest.supports("discover"):
                return []
            return adapter.discover().stacks

    def discover_apps(self, ledger):
        """Run each app's discovery. Return the stacks and which apps could not answer: one
        app's unknown answer makes only that app's rows unknown (ADR 0023)."""
        if not self.config.has_apps:
            return [], set()
        if not self.config.apps:
            try:
                stacks = self.discover_deployments()
                ledger.clear_event_dedup("repository", kinds=("discovery.unknown",))
                return stacks, set()
            except AppContractError as error:
                ledger.append_event_if_changed("discovery.unknown", "repository", str(error))
                return [], {None}
        stacks, unknown = [], set()
        for app in self.config.apps.values():
            subject = f"apps.{app.name}"
            try:
                stacks.extend(self.discover_deployments(app))
                ledger.clear_event_dedup(subject, kinds=("discovery.unknown",))
            except AppContractError as error:
                ledger.append_event_if_changed("discovery.unknown", subject, str(error))
                unknown.add(app.name)
        return stacks, unknown

    def discovery_known(self, item, unknown) -> bool:
        """Whether discovery answered for a row's app. A row whose app has no entry in the
        config has no discovery to answer for it."""
        if not self.config.has_apps:
            return False
        if not self.config.apps:
            return None not in unknown
        return item.get("app") in self.config.apps and item.get("app") not in unknown

    @staticmethod
    def description_conflicts(current, description):
        fields = {
            "namespace": description.namespace,
            "release": description.release,
            "databases": description.databases,
            "app_host": description.app_host,
        }
        conflicts = {
            key: dict(recorded=getattr(current, key), described=value)
            for key, value in fields.items()
            if getattr(current, key) and getattr(current, key) != value
        }
        old_prefix = (current.qdrant or {}).get("alias_prefix")
        new_prefix = (description.qdrant or {}).get("alias_prefix")
        if old_prefix and old_prefix != new_prefix:
            conflicts["qdrant.alias_prefix"] = dict(recorded=old_prefix, described=new_prefix)
        return conflicts

    @staticmethod
    def classify_legacy(ledger: Ledger):
        """Recover offline contract state without renaming recorded resources."""
        for item in ledger.list_deployments():
            if (
                (not item["namespace"] and not item["legacy"])
                or item["state"] in {"stopping", "gone"}
                or (item["notes"] or "").startswith("destroy failed")
            ):
                continue
            Discovery.confirm_contract(ledger, item)

    @staticmethod
    def confirm_contract(ledger: Ledger, item: dict) -> str | None:
        """Confirm one recorded contract, returning the reason when it cannot be promoted."""
        # A vanished fork is not evidence that its revision predates the contract.
        if not Path(item["checkout_path"]).is_dir():
            return "deployment checkout is gone"
        try:
            manifest = read_manifest(Path(item["checkout_path"]))
            ledger.clear_adapter_unknown(item["instance"], "manifest")
        except LegacyManifestError as error:
            ledger.mark_legacy(item["instance"], str(error))
            return str(error)
        except AppContractError as error:
            ledger.note_adapter_unknown(item["instance"], error, source="manifest")
            return str(error)
        current_sources = ledger.get_deployment(item["instance"]).adapter_unknown_sources
        if "checkout" in current_sources:
            try:
                head = shell.run(
                    ["git", "-C", item["checkout_path"], "rev-parse", "HEAD"], timeout=30
                )
                if head.returncode or head.stdout.strip() != item["checkout_revision"]:
                    return "checkout HEAD does not match the recorded revision"
            except (OSError, RuntimeError, subprocess.SubprocessError):
                return "could not confirm checkout HEAD"
        recoverable = (
            bool(set(current_sources) & {"describe"})
            or "manifest" in item["adapter_unknown_sources"]
            or "checkout" in current_sources
        )
        if not item["legacy"] and not recoverable:
            return None
        current = ledger.get_deployment(item["instance"])
        try:
            adapter = in_checkout(current.checkout_path, ledger.config, current.revision)
            description = adapter.describe(current.instance)
            conflicts = Discovery.description_conflicts(current, description)
            try:
                check_port_extension(
                    current.ports,
                    description.ports,
                    ledger.list_deployments(),
                    current.instance,
                    ledger=ledger,
                    config=ledger.config,
                )
            except (ValueError, AppContractError) as error:
                conflicts["ports"] = str(error)
            if conflicts:
                if not current.legacy:
                    ledger.note_adapter_unknown(
                        current.instance,
                        "describe conflicts with recorded resources",
                        source="describe",
                    )
                ledger.append_event_if_changed(
                    "deployment.contract_conflict",
                    current.instance,
                    json.dumps(conflicts, sort_keys=True),
                )
                return "describe conflicts with recorded resources: " + json.dumps(
                    conflicts, sort_keys=True
                )
            if ledger.record_app_description(
                current.instance,
                description,
                app=manifest.app,
                expected=current,
                promote=current.legacy,
            ):
                ledger.clear_adapter_unknown(current.instance, "checkout")
            else:
                return "deployment changed while confirming its description"
        except AppContractError as error:
            ledger.note_adapter_unknown(current.instance, error)
            return str(error)
        return None

    def process_command(self, pid):
        try:
            raw = (self.proc_root / str(pid) / "cmdline").read_bytes().rstrip(b"\0")
            return [os.fsdecode(arg) for arg in raw.split(b"\0")] if raw else None
        except (OSError, ValueError):
            return None

    def reconcile(self, ledger: Ledger):
        self.ledger = ledger
        self.classify_legacy(ledger)
        # Poll the app before slower discovery after a host reboot. Receipts and
        # the previous boot's ready answer provide no evidence of health now.
        from cobox.core import daemon_leases, supervisor

        boot = daemon_leases.boot_id()
        for item in ledger.list_deployments():
            if item["legacy"] or item["state"] in {"gone", "paused", "retained", "stopping"}:
                continue
            current = ledger.get_deployment(item["instance"])
            state, reason = supervisor.observe(ledger, current)
            if "boot changed" in reason and current.readiness_boot_id != boot:
                try:
                    answer = self.ready(current)
                    ledger.record_app_ready(
                        current.instance,
                        answer,
                        preserve_failure=current.state == "starting"
                        and current.notes == "recovery requested",
                    )
                    if current.ready_at and not (
                        (current.notes or "").startswith("destroy failed")
                        or (current.notes or "").startswith("Qdrant placement failed")
                        or fixture_readiness_reason(current.as_dict())
                        or current.readiness_failure
                    ):
                        ledger.set_deployment_state(
                            current.instance, answer.state, notes=answer.reason, expected=current
                        )
                except AppContractError as error:
                    ledger.note_adapter_unknown(current.instance, error)
        from cobox.hangar.retarget import reconcile_retarget_claims

        reconcile_retarget_claims(self.config, ledger)
        stacks, unknown_apps = self.discover_apps(ledger)
        discovered = []
        ownership_skipped = set()
        for stack in stacks:
            instance = stack["instance"]
            try:
                known = ledger.get_deployment(instance)
                stack_runtime = runtimes.for_deployment(known)
                if not stack_runtime.owns_process(known, stack["checkout"]):
                    ownership_skipped.add(instance)
                    continue
                if known.namespace:
                    stamp = stack_runtime.read_stamp(
                        known.checkout_path,
                        known.namespace,
                        legacy_fork_stamp_names=self.config.legacy_fork_stamp_names,
                    )
                    if stamp.error or (
                        stamp.daemon
                        and (
                            stamp.daemon != self.config.require_daemon_id()
                            or (stamp.value or {}).get("deployment") != known.uid
                        )
                    ):
                        ownership_skipped.add(instance)
                        continue
                if known.state == "gone":
                    raise LedgerError("rediscovered gone deployment")
                if (known.notes or "").startswith("destroy failed"):
                    continue
                if (
                    (known.legacy or not known.namespace)
                    and known.kind in {"registered", "adopted"}
                    and known.state not in {"paused", "stopping", "retained"}
                    and Path(stack["checkout"]).resolve() == Path(known.checkout_path).resolve()
                ):
                    ledger.record_stack_process(
                        instance, stack["pid"], self.process_command(stack["pid"])
                    )
                    with ledger.database.transaction() as connection:
                        connection.execute(
                            "UPDATE deployment SET last_seen_at=? WHERE instance=? "
                            "AND (app_contract IS NULL OR namespace='') AND state NOT IN "
                            "('gone','paused','stopping','retained')",
                            (timestamp(), instance),
                        )
                if not known.legacy:
                    command = self.process_command(stack["pid"])
                    if command or known.supervisor_pid != stack["pid"]:
                        ledger.record_stack_process(instance, stack["pid"], command)
                continue
            except LedgerError:
                pass
            checkout = Path(stack["checkout"])
            try:
                adapter = in_checkout(checkout, self.config)
                # A stack is adopted onto its app's stores; an app without an entry is not.
                app_stores = infra.store_names(infra.app_entry(self.config, adapter.manifest.app))
            except infra.UnboundApp as error:
                ledger.append_event_if_changed("discovery.unknown", instance, str(error))
                continue
            except LegacyManifestError as error:
                # Discovery cannot supply old app names. Retain only reported facts.
                ledger.adopt_deployment(
                    dict(
                        instance=instance,
                        namespace="",
                        release="",
                        app_host="",
                        base_url="",
                        checkout_path=str(checkout),
                        supervisor_pid=stack["pid"],
                        supervisor_port=stack.get("ui_port"),
                        state="unknown",
                        notes=str(error),
                    )
                )
                discovered.append(instance)
                continue
            except AppContractError as error:
                ledger.append_event_if_changed("discovery.unknown", instance, str(error))
                continue
            try:
                description = adapter.describe(instance)
                stamp = runtimes.for_adapter(adapter).read_stamp(
                    checkout,
                    description.namespace,
                    legacy_fork_stamp_names=self.config.legacy_fork_stamp_names,
                )
                if stamp.error or (
                    stamp.daemon and stamp.daemon != self.config.require_daemon_id()
                ):
                    continue
                if stamp.daemon:
                    # A stamp can revive its recorded incarnation, never reconstruct a lost row.
                    try:
                        recorded = ledger.get_deployment(instance)
                    except LedgerError:
                        continue
                    if not recorded.uid or (stamp.value or {}).get("deployment") != recorded.uid:
                        continue
                answer = adapter.ready(instance)
            except AdapterUnknown as error:
                ledger.append_event_if_changed("discovery.unknown", instance, str(error))
                continue
            ledger.adopt_deployment(
                dict(
                    instance=instance,
                    uid=(stamp.value or {}).get("deployment") if stamp.daemon else None,
                    namespace=description.namespace,
                    release=description.release,
                    app_host=description.app_host,
                    base_url=description.base_url,
                    checkout_path=str(checkout),
                    supervisor_pid=stack["pid"],
                    revision=answer.revision,
                    checkout_revision=self._git_value(checkout, "rev-parse", "HEAD"),
                    state=answer.state,
                    notes=answer.reason,
                    runtime=runtimes.for_adapter(adapter).name,
                    **app_stores,
                )
            )
            ledger.record_app_description(instance, description, app=adapter.manifest.app)
            ledger.record_stack_process(instance, stack["pid"], self.process_command(stack["pid"]))
            ledger.record_app_ready(instance, answer)
            discovered.append(instance)
        live_instances = {stack["instance"] for stack in stacks}
        namespace_unknown = set()
        observed = {
            item["instance"]: item
            for item in ledger.list_deployments()
            if item["instance"] not in ownership_skipped
        }
        for item in observed.values():
            if (
                not self.discovery_known(item, unknown_apps)
                or item["instance"] in live_instances
                or item["legacy"]
                or not item["namespace"]
                or item["state"] in {"gone", "retained", "stopping"}
                or (item["notes"] or "").startswith("destroy failed")
            ):
                continue
            try:
                # A stopped supervisor can leave healthy detached workloads running.
                current = ledger.get_deployment(item["instance"])
                exists = runtimes.for_deployment(current).exists(self.config, current)
                ledger.clear_adapter_unknown(item["instance"], "namespace")
                if exists:
                    live_instances.add(item["instance"])
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                namespace_unknown.add(item["instance"])
                ledger.note_adapter_unknown(item["instance"], error, source="namespace")
        known = {
            instance: item
            for instance, item in observed.items()
            if self.discovery_known(item, unknown_apps)
        }
        gone = ledger.mark_missing_gone(live_instances, known) if known else []
        for item in ledger.list_deployments():
            current = ledger.get_deployment(item["instance"])
            if (
                not current.namespace
                or current.legacy
                or current.instance in namespace_unknown
                or current.instance in ownership_skipped
                or current.state in {"gone", "paused", "stopping", "retained"}
                or (current.notes or "").startswith("destroy failed")
            ):
                continue
            try:
                answer = self.ready(current)
            except AppContractError as error:
                ledger.note_adapter_unknown(
                    current.instance,
                    error,
                    source=None if isinstance(error, AdapterUnknown) else "manifest",
                )
                continue
            # Preserve the snapshot used by the state write; claims may race the probe.
            ledger.record_app_ready(
                current.instance,
                answer,
                preserve_failure=current.state == "starting"
                and current.notes == "recovery requested",
            )
            if any(stack["instance"] == current.instance for stack in stacks):
                with ledger.database.transaction() as connection:
                    connection.execute(
                        "UPDATE deployment SET last_seen_at=? WHERE instance=?",
                        (timestamp(), current.instance),
                    )
            observed = ledger.get_deployment(current.instance)
            if observed.adapter_unknown:
                continue
            if observed.readiness_failure and current.state != "ready":
                continue
            state, reason = answer.state, answer.reason
            if state == "ready":
                if (current.notes or "").startswith("Qdrant placement failed"):
                    continue
                reason = fixture_readiness_reason(current.as_dict())
                if reason:
                    state = "degraded"
                    if current.state == "starting":
                        try:
                            active = bool(current.deploy_unit_name) and self._unit_running(
                                current.deploy_unit_name
                            )
                            if current.deploy_unit_name:
                                ledger.clear_event_dedup(
                                    current.deploy_unit_name, kinds=("discovery",)
                                )
                        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                            active = True
                            ledger.append_event_if_changed(
                                "discovery", current.deploy_unit_name, str(error)
                            )
                        if active:
                            state = "starting"
                        else:
                            reason = "fixture attach not run; " + reason
                    elif (current.notes or "").startswith("fixture attach not run"):
                        reason = current.notes
            if current.state == "starting" and current.deploy_unit_name and answer.state != "ready":
                try:
                    active = self._unit_running(current.deploy_unit_name)
                    ledger.clear_event_dedup(current.deploy_unit_name, kinds=("discovery",))
                except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                    ledger.append_event_if_changed(
                        "discovery", current.deploy_unit_name, str(error)
                    )
                    continue
                if active:
                    continue
            if current.state == "degraded" and state in {"starting", "unknown"}:
                continue
            ledger.set_deployment_state(current.instance, state, notes=reason, expected=current)
        self.reconcile_deploy_requests(ledger)
        return {
            "discovered": discovered,
            "gone": gone,
            "expired_leases": ledger.expire_leases(),
            "released_slots": ledger.release_ready_deployment_slots(),
        }

    @staticmethod
    def _unit_running(unit):
        result = shell.run(
            ["systemctl", "--user", "show", unit, "-p", "LoadState", "-p", "ActiveState"],
            timeout=10,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or f"cannot inspect {unit}")
        fields = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
        if fields.get("LoadState") == "not-found":
            return False
        if fields.get("ActiveState") not in {
            "active",
            "activating",
            "reloading",
            "deactivating",
            "inactive",
            "failed",
            "maintenance",
            "refreshing",
        }:
            raise RuntimeError(f"cannot inspect {unit}: ActiveState is missing or unknown")
        return fields["ActiveState"] in {"active", "activating", "reloading"}

    def reconcile_deploy_requests(self, ledger):
        jobs = ledger.list_jobs()
        for item in ledger.list_deployments():
            if (
                item["legacy"]
                or item["kind"] != "cobox"
                or item["state"] not in {"starting", "degraded"}
                or (item["ready_at"] and not item["readiness_failure"])
                or (
                    item["readiness_state"] == "ready"
                    and not item["adapter_unknown"]
                    and not item["readiness_failure"]
                )
            ):
                continue
            if item["state"] == "starting" and item["notes"] == "recovery requested":
                try:
                    if self._unit_running(item["deploy_unit_name"]):
                        continue
                except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                    ledger.append_event_if_changed(
                        "discovery", item["deploy_unit_name"], str(error)
                    )
                    continue
            build_job = (
                ledger.build_deployment_job(item["instance"])
                if not item["deploy_unit_name"]
                else None
            )
            job = next(
                (
                    job
                    for job in jobs
                    if (
                        job.unit_name == item["unit_name"]
                        and job.deployment_instance == item["instance"]
                    )
                    or (not item["namespace"] and job.id == build_job)
                ),
                None,
            )
            # Startup finished before fixture verification. Its serving supervisor
            # is no longer a start, even when verification left the row degraded.
            if item["state"] == "degraded" and job and job.slot_released_at:
                continue
            stack_runtime = runtimes.for_runtime(item["runtime"])
            terminal = job and (
                job.state in {"failed", "cancelled"}
                or (job.state == "succeeded" and not stack_runtime.exits_on_start)
            )
            unit = item["deploy_unit_name"]
            worker = next((job for job in jobs if job.id == build_job), None)
            worker_unit = unit or (worker.unit_name if worker else None)
            if not terminal and not item["readiness_failure"]:
                if not worker_unit or (
                    not (job and job.admitted_at)
                    and (utc_now() - parse_timestamp(item["created_at"])).total_seconds() < 30
                ):
                    continue
                try:
                    if self._unit_running(worker_unit):
                        continue
                except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                    ledger.append_event_if_changed("discovery", worker_unit, str(error))
                    continue
            reason = (
                f"start job exited: {job.state} exit={job.exit_code}; logs: cobox job logs {job.id}"
                if terminal
                else f"deploy unit {worker_unit} stopped before readiness"
            )
            expired = (
                job
                and job.state in {"launching", "running"}
                and job.admitted_at
                and (utc_now() - parse_timestamp(job.admitted_at)).total_seconds()
                >= parse_duration(self.config.readiness.ceiling).total_seconds()
            )
            # Losing the worker supplies no readiness verdict. Only its durable
            # admission ceiling can fail unfinished work, including unknown answers.
            if job and not (
                expired or terminal or item["readiness_failure"] or job.state == "queued"
            ):
                continue
            if not item["namespace"] and not item["adapter_unknown"] and not item["protected"]:
                from cobox.hangar.provision import Provisioner

                try:
                    if job:
                        stop_start_job(
                            self.config,
                            ledger,
                            job.id,
                            reason,
                            deployment=ledger.get_deployment(item["instance"]),
                        )
                    Provisioner(self.config, ledger, self).cleanup_unstarted(item["instance"], unit)
                    continue
                except (RuntimeError, OSError, ValueError) as error:
                    reason += f"; cleanup failed: {error}"
            current = ledger.get_deployment(item["instance"])
            if current.uid != item["uid"] or current.deploy_unit_name != unit:
                continue
            if job is None and not current.adapter_unknown and not current.readiness_failure:
                ledger.degrade_stopped_deploy(item["instance"], unit, reason)
                continue
            if not (
                job is None
                or expired
                or terminal
                or current.readiness_failure
                or job.state == "queued"
            ):
                continue
            if current.readiness_failure:
                reason = current.readiness_failure
            else:
                if expired:
                    reason = f"readiness ceiling expired: {reason}"
                if current.waiting:
                    reason += f"; waiting: {current.waiting}"
                if current.adapter_unknown:
                    reason += f"; adapter ready unknown: {current.adapter_unknown_reason}"
                reason += f"; next: {next_command(ledger, current)}"
            if not (job and job.slot_released_at and not terminal):
                ledger.degrade_stopped_deploy(item["instance"], unit, reason)
            # Readiness ends the clocks, even if fixture attach still needs a verdict.
            if job and not job.slot_released_at:
                try:
                    stop_start_job(self.config, ledger, job.id, reason, deployment=current)
                except (RuntimeError, OSError, subprocess.SubprocessError) as error:
                    if "; job stop refused or failed:" not in reason:
                        reason += f"; job stop refused or failed: {error}"
            ledger.record_readiness_failure(current.instance, reason, expected=current)
