"""Connect recorded deployments to their own application adapter."""

import os
import shlex
from contextlib import contextmanager
from pathlib import Path

from cobox.core.refusals import Refusal
from cobox.hangar.app import (
    Adapter,
    AppContractError,
    DeclarativeAdapter,
    UnsupportedCapability,
    inspection,
    read_manifest,
)
from cobox.hangar.app.declarative import (
    describe_and_reserve_ports as describe_and_reserve_ports,
)
from cobox.hangar.app.inspection import git
from cobox.hangar.app.manifest import (
    LegacyManifestError,
    MissingManifestError,
    read_manifest_at,
)
from cobox.hangar.app.revision import current_checkout


class LegacyDeploymentRefused(Refusal, AppContractError):
    """An existing deployment needs its legacy remedy before cobox manages it."""


def legacy_refusal(deployment) -> LegacyDeploymentRefused:
    instance = shlex.quote(deployment.instance)
    try:
        read_manifest(Path(deployment.checkout_path))
    except MissingManifestError:
        reason = (
            f"{deployment.instance} predates cobox.yaml; tear it down from "
            f"{deployment.checkout_path} with the app's own command, then run "
            f"cobox forget {deployment.instance}"
        )
        command = f"cobox forget {instance}"
    except LegacyManifestError as error:
        reason, command = str(error), error.next_command
    except AppContractError as error:
        reason, command = str(error), f"cobox show {instance}"
    else:
        reason = f"{deployment.instance} is legacy; describe must confirm recorded resources"
        command = f"cobox adopt {instance}"
    return LegacyDeploymentRefused(reason, command, message=reason)


def legacy_reason(deployment) -> str:
    return str(legacy_refusal(deployment))


def never_described(deployment) -> bool:
    """A cobox deploy that failed before describe holds no app resources yet."""
    return (
        deployment.kind == "cobox"
        and not deployment.legacy
        and not deployment.namespace
        and deployment.state != "gone"
    )


def unstarted_destroy_refusal(deployment) -> str | None:
    if deployment.state == "starting":
        return (
            f"{deployment.instance} is still starting; wait for its deploy to finish or fail, "
            f"then run cobox destroy {deployment.instance}"
        )
    if deployment.adapter_unknown:
        return (
            f"{deployment.instance} has unknown adapter answers; refusing teardown; "
            "next: cobox events to inspect the failed adapter command"
        )
    return None


def deployment_manifest(config, deployment):
    """Resolve a deployment's manifest from its recorded revision or checkout (ADR 0024).

    Reads from the app repository at the recorded revision first when available (so pause
    keeps working even if the fork working copy is gone or a canonical checkout drifted),
    falling back to the deployment's working tree for unpushed fork commits, dirty checkouts,
    and non-git test fixtures.
    """
    checkout = Path(deployment.checkout_path) if deployment.checkout_path else None
    revision = deployment.revision or deployment.checkout_revision
    if config is not None and revision:
        from cobox.core import infra

        app = infra.row_app(config, deployment)
        if app is not None and app.repository is not None and app.repository.is_dir():
            try:
                return read_manifest_at(app.repository, revision)
            except LegacyManifestError:
                raise
            except AppContractError:
                if checkout is None or not checkout.is_dir():
                    raise
    if checkout is not None and checkout.is_dir():
        return read_manifest(checkout)
    raise AppContractError(
        f"{deployment.instance} checkout is gone; tear down the stack by hand, "
        f"then run cobox forget {deployment.instance}"
    )


def check_pause_capability(config, deployment, action: str = "pause") -> None:
    """Refuse pause/resume when the deployment's manifest omits the required capability."""
    manifest = deployment_manifest(config, deployment)
    if not manifest.supports("pause"):
        raise UnsupportedCapability(manifest.app, "pause", f"cobox destroy {deployment.instance}")
    if action == "pause" and manifest.runtime == "host" and not manifest.supports("recover"):
        raise UnsupportedCapability(
            manifest.app,
            "recover",
            f"cobox destroy {deployment.instance}",
            reason=(
                f"host-runtime app {manifest.app!r} requires the 'recover' capability "
                "to resume a paused stack"
            ),
        )


def require_managed(deployment, *, config=None, allow_revision_manifest: bool = False) -> None:
    if deployment.legacy:
        raise legacy_refusal(deployment)
    if not deployment.namespace:
        if deployment.protected:
            next_step = f"; deployment {deployment.instance!r} is protected"
        elif deployment.adapter_unknown:
            next_step = (
                "; its adapter answers are unknown; "
                "next: cobox events to inspect the failed adapter command"
            )
        elif never_described(deployment) and deployment.state != "starting":
            next_step = f"; next: cobox destroy {deployment.instance}"
        else:
            next_step = ""
        raise AppContractError(
            f"{deployment.instance} has never been described; refusing lifecycle calls" + next_step
        )
    if not deployment.checkout_path or not Path(deployment.checkout_path).is_dir():
        if allow_revision_manifest and config is not None:
            try:
                deployment_manifest(config, deployment)
                return
            except LegacyManifestError as error:
                raise legacy_refusal(deployment) from error
        raise AppContractError(
            f"{deployment.instance} checkout is gone; tear down the stack by hand, "
            f"then run cobox forget {deployment.instance}"
        )
    try:
        read_manifest(Path(deployment.checkout_path))
    except LegacyManifestError as error:
        raise legacy_refusal(deployment) from error


def require_lifecycle(
    deployment, ledger, action: str, *, protected: bool = False, config=None
) -> None:
    """Audit protected, legacy and capability pause/resume refusals before any side effects."""
    try:
        require_managed(
            deployment,
            config=config or getattr(ledger, "config", None),
            allow_revision_manifest=action == "pause",
        )
        if deployment.protected or protected:
            raise AppContractError(f"deployment {deployment.instance!r} is protected")
        if action in {"pause", "resume"}:
            check_pause_capability(config or getattr(ledger, "config", None), deployment, action)
    except AppContractError as error:
        ledger.append_event(f"deployment.{action}_refused", deployment.instance, str(error))
        raise


def in_checkout(
    checkout, config=None, sha=None, *, state_dir=None, inspection_repository=None, stderr_sink=None
):
    path = Path(checkout)
    from cobox.core.config import configured_state_dir
    from cobox.hangar.app.observability import unknown_observer

    manifest = read_manifest(path)
    kubeconfig = os.environ.get("KUBECONFIG") or (config.kubeconfig if config is not None else None)
    observer = unknown_observer(
        state_dir or (config.state_dir if config else configured_state_dir())
    )
    check_effect = lambda command, flags: guard_effect(path, config, command, flags)  # noqa: E731
    if manifest.is_declarative:
        return DeclarativeAdapter(
            manifest,
            path,
            sha,
            config=config,
            recording_settings=config.recording if config else None,
            inspection_repository=inspection_repository,
            check_effect=check_effect,
            on_unknown=observer,
            kubeconfig=kubeconfig,
            stderr_sink=stderr_sink,
        )
    return Adapter(
        manifest,
        path,
        sha,
        recording_settings=config.recording if config else None,
        inspection_repository=inspection_repository,
        check_effect=check_effect,
        on_unknown=observer,
        kubeconfig=kubeconfig,
        stderr_sink=stderr_sink,
    )


def at_recorded_revision(repository, sha, config=None):
    """The adapter `cobox.yaml` names at `sha`, with argv rooted at the repository, for a call
    cobox records now and runs later in a checkout of that commit. Reads Git, never the
    working tree."""
    repository = Path(repository).resolve()
    manifest = read_manifest_at(repository, sha)
    kubeconfig = os.environ.get("KUBECONFIG") or (config.kubeconfig if config is not None else None)
    if manifest.is_declarative:
        return DeclarativeAdapter(
            manifest,
            repository,
            sha,
            config=config,
            recording_settings=config.recording if config else None,
            kubeconfig=kubeconfig,
        )
    return Adapter(
        manifest,
        repository,
        sha,
        recording_settings=config.recording if config else None,
        kubeconfig=kubeconfig,
    )


@contextmanager
def at_revision(repository, revision, state_dir, config=None, *, stderr_sink=None):
    with inspection(Path(repository), revision, Path(state_dir) / "insp") as checkout:
        yield in_checkout(
            checkout,
            config,
            git(checkout, "rev-parse", "HEAD"),
            state_dir=state_dir,
            inspection_repository=Path(repository).resolve(),
            stderr_sink=stderr_sink,
        )


@contextmanager
def at_current(repository, config, *, setting="repository"):
    """The app's adapter at its repository's current revision, never its working tree."""
    with current_checkout(Path(repository), config.state_dir, setting=setting) as (sha, checkout):
        yield in_checkout(checkout, config, sha, inspection_repository=Path(repository).resolve())


def check_ports(ports, deployments, instance, *, check_listening=True, owned_ports=frozenset()):
    from cobox.core.ports import require_available

    require_available(
        instance, ports, deployments, check_listening=check_listening, owned_ports=owned_ports
    )


def check_port_extension(recorded, described, deployments, instance, *, ledger=None, config=None):
    if any(described.get(key) != value for key, value in recorded.items()):
        raise AppContractError("describe changed recorded ports")
    check_ports(described, deployments, instance, check_listening=False)
    added = {key: value for key, value in described.items() if key not in recorded}
    if added:
        from cobox.core.ports import stack_listening_ports

        own = next((row for row in deployments if row["instance"] == instance), {})
        check_ports(added, deployments, instance, owned_ports=stack_listening_ports(own))

    if ledger is not None:
        from cobox.core import port_reservations

        port_reservations.require(ledger, config, instance, described)


def guard_effect(checkout, config, command, flags):
    from cobox.core.config import load_config
    from cobox.core.db import Database
    from cobox.core.ledger import Ledger
    from cobox.core.ownership import check_anchor

    config = config or load_config(create=False)
    ledger = Ledger(Database(config.database_path), config=config)
    instance = flags[flags.index("--instance") + 1]
    deployment = ledger.get_deployment(instance)
    if Path(checkout).resolve() != Path(deployment.checkout_path).resolve():
        raise AppContractError("adapter checkout differs from recorded deployment")
    if not deployment.namespace:
        description = in_checkout(checkout, config).describe(instance)
        deployment.namespace = description.namespace
    check_anchor(config, deployment, " ".join(command), ledger=ledger)
    if " ".join(command) in {"retry", "retarget apply"}:
        from cobox.core.supervisor import observe

        state, reason = observe(ledger, deployment)
        if state != "attached":
            raise AppContractError(f"supervisor is {state}: {reason}; next: cobox show {instance}")
    check_anchor(config, deployment, " ".join(command), ledger=ledger)
