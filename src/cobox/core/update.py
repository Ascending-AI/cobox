"""Install verified stable releases or CI-approved main revisions and recover failed upgrades."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
import time
from contextlib import closing, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import httpx

from cobox.core import install, release, shell
from cobox.core.config import Config, env_get, load_config
from cobox.core.db import reader_floor
from cobox.core.models import timestamp
from cobox.core.release import InstallManager, detect_install_manager
from cobox.core.version import (
    RELEASE_RECORD,
    RevisionUnavailable,
    canonical_origin,
    code_version,
    git_revision,
    installation_origin,
    package_source,
    package_version,
    repository_source,
)

__all__ = [
    "DISCOVERY_LIMIT",
    "DISCOVERY_TIMEOUT",
    "HEALTH_TIMEOUT",
    "MAX_MANIFEST_BYTES",
    "MAX_REQUIREMENTS_BYTES",
    "MAX_SIGNATURE_BYTES",
    "InstallManager",
    "RUNS_RERUN_AFTER",
    "RUNS_RETRY_DELAYS",
    "UpdateSkip",
    "candidate_revision",
    "detect_install_manager",
    "installed_revision",
    "reinstall_command",
    "require_box_daemon",
    "restart_and_wait",
    "update",
    "wait_until_ready",
]

HEALTH_TIMEOUT = 30.0
DISCOVERY_TIMEOUT = 120.0
DISCOVERY_LIMIT = 10
# GitHub's runs API can briefly answer with no runs for a commit whose run exists.
RUNS_RETRY_DELAYS = (2.0, 4.0, 8.0)
RUNS_RERUN_AFTER = 30
MAX_MANIFEST_BYTES = 1 * 1024 * 1024
MAX_SIGNATURE_BYTES = 8 * 1024
MAX_REQUIREMENTS_BYTES = 16 * 1024 * 1024
_REAL_HTTPX_CLIENT = httpx.Client


class UpdateSkip(Exception):
    pass


_UNSET: Any = object()


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _release_http_client(*, timeout: float = 30.0) -> httpx.Client:
    return _REAL_HTTPX_CLIENT(follow_redirects=True, timeout=timeout)


def _format_duration(delta: timedelta) -> str:
    total_seconds = max(0, int(delta.total_seconds()))
    days, rem = divmod(total_seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes = (rem + 59) // 60
    if days > 0:
        return f"{days}d {hours}h" if hours else f"{days}d"
    if hours > 0:
        return f"{hours}h {minutes}m" if minutes else f"{hours}h"
    return f"{max(1, minutes)}m"


def reinstall_command(repository: str) -> str:
    return f'uvx --isolated --from "git+{repository_source(repository)}@main" cobox install'


def installed_revision(repository: str, *, origin: Any = _UNSET) -> str:
    if origin is _UNSET:
        try:
            origin = installation_origin()
        except RevisionUnavailable as error:
            raise UpdateSkip(str(error)) from error
    reinstall = reinstall_command(repository)
    if origin is None:
        raise UpdateSkip(f"installation is not from {repository}; reinstall with: {reinstall}")
    if not canonical_origin(origin, repository):
        raise UpdateSkip(
            f"installation is not from the {repository} repository root; "
            f"reinstall with: {reinstall}"
        )
    try:
        return git_revision(origin)
    except RevisionUnavailable as error:
        raise UpdateSkip(str(error)) from error


def _recorded_release_version(data: Path, revision: str) -> str | None:
    marker = data.resolve() / "releases" / revision / RELEASE_RECORD
    try:
        record = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    ver = record.get("version")
    return ver if isinstance(ver, str) and ver.strip() else None


def _installed_version(data: Path, revision: str) -> str | None:
    return _recorded_release_version(data, revision) or package_version()


def _gh(endpoint: str) -> Any:
    try:
        result = shell.run(["gh", "api", "--hostname", "github.com", endpoint], timeout=30)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise UpdateSkip(f"GitHub CLI unavailable: {error}") from error
    if result.returncode:
        raise UpdateSkip(f"GitHub API unavailable: {result.stderr.strip()}")
    return json.loads(result.stdout)


def _ci_verdict(revision: str, repository: str, *, retry: bool, deadline: float) -> str:
    """Return "passed" or a reason clause; retry an empty answer only when asked."""
    delays = list(RUNS_RETRY_DELAYS) if retry else []
    while True:
        runs = _gh(
            f"repos/{repository}/actions/workflows/ci.yml/runs"
            f"?head_sha={revision}&branch=main&event=push&per_page=100"
        )["workflow_runs"]
        matching = [
            run
            for run in runs
            if run.get("head_sha") == revision
            and run.get("head_branch") == "main"
            and run.get("event") == "push"
            and run.get("path", "").split("@")[0] == ".github/workflows/ci.yml"
        ]
        if matching:
            break
        if not delays or time.monotonic() + delays[0] >= deadline:
            return (
                "has no cobox CI result visible on GitHub yet; "
                f"rerun `cobox update` in {RUNS_RERUN_AFTER} s"
            )
        time.sleep(delays.pop(0))
    latest = max(matching, key=lambda run: (run["run_number"], run["run_attempt"]))
    if latest["status"] != "completed":
        return "is still running cobox CI on main"
    if latest["conclusion"] == "success":
        return "passed"
    return f"failed cobox CI on main ({latest['conclusion']})"


def candidate_revision(installed: str, repository: str) -> str:
    deadline = time.monotonic() + DISCOVERY_TIMEOUT
    # The authenticated endpoint prevents anonymous API success from hiding missing auth.
    _gh("user")
    pinned = _gh(f"repos/{repository}/commits/{installed}")
    query = urlencode(
        {
            "sha": "main",
            "since": pinned["commit"]["committer"]["date"],
            "per_page": DISCOVERY_LIMIT,
        }
    )
    # One date-bounded page keeps discovery within a fixed API budget.
    commits = _gh(f"repos/{repository}/commits?{query}")
    newest = newest_verdict = None
    for commit in commits:
        if time.monotonic() >= deadline:
            raise UpdateSkip("cobox CI discovery exceeded its deadline; retry on the next tick")
        revision = commit["sha"]
        if revision == installed:
            continue
        # Dates can tie: ancestry, rather than the date filter, prevents downgrades.
        status = _gh(f"repos/{repository}/compare/{installed}...{revision}?per_page=1")["status"]
        if status in {"behind", "identical"}:
            continue
        if newest is None:
            newest = revision
        verdict = _ci_verdict(revision, repository, retry=revision == newest, deadline=deadline)
        if verdict == "passed":
            return revision
        if revision == newest:
            newest_verdict = verdict
    reasons = []
    if newest is not None:
        reasons.append(
            f"newer cobox commit {newest[:7]} {newest_verdict}; staying on {installed[:7]}"
        )
    if len(commits) == DISCOVERY_LIMIT:
        reasons.append(
            f"no passing cobox CI among the newest {DISCOVERY_LIMIT} cobox commits; "
            "waiting for one to pass"
        )
    if reasons:
        raise UpdateSkip("; ".join(reasons))
    return installed


def wait_until_ready(client: httpx.Client, expected: release.Release) -> None:
    deadline = time.monotonic() + HEALTH_TIMEOUT
    while time.monotonic() < deadline:
        try:
            remaining = max(0.001, min(2, deadline - time.monotonic()))
            response = client.get("/api/version", timeout=remaining)
            response.raise_for_status()
            identity = response.json()
            if identity.get("code_version") == expected.code_version and identity.get(
                "source"
            ) == str(expected.package):
                # Exercise the ledger without waiting on host or Kubernetes measurements.
                remaining = max(0.001, min(2, deadline - time.monotonic()))
                client.get("/api/jobs", timeout=remaining).raise_for_status()
                return
        except (httpx.HTTPError, ValueError):
            pass
        time.sleep(0.2)
    raise RuntimeError("daemon health check failed within the update deadline")


def restart_and_wait(client: httpx.Client, expected: release.Release, service: str) -> None:
    # The service name comes from config read before installing: this process keeps
    # the old code, which may not parse the replacement's defaults.
    socket = service.removesuffix(".service") + ".socket"
    # A trial's failed start must not use up systemd's start limit, or the rollback's
    # restart is refused and the socket closes with it.
    shell.run(["systemctl", "--user", "reset-failed", service, socket], timeout=10)
    shell.run(["systemctl", "--user", "start", socket], timeout=10)
    release.command(["systemctl", "--user", "restart", service], timeout=110)
    wait_until_ready(client, expected)


def _event(config: Config, kind: str, result: dict) -> None:
    # The event table is stable across a trial migration.
    with closing(sqlite3.connect(config.database_path)) as connection, connection:
        connection.execute(
            "INSERT INTO event(ts, kind, subject, message) VALUES (?, ?, ?, ?)",
            (timestamp(), kind, "cobox", json.dumps(result, sort_keys=True)),
        )


def _check_daemon(client: httpx.Client, service: str) -> None:
    identity = client.get("/api/version")
    identity.raise_for_status()
    version = identity.json()
    if (
        version.get("source") != str(package_source())
        or version.get("code_version") != code_version()
    ):
        raise UpdateSkip("daemon must run the confirmed cobox release; next: cobox-repair")
    active = shell.run(["systemctl", "--user", "is-active", service], timeout=10)
    if active.returncode or active.stdout.strip() != "active":
        raise UpdateSkip(f"{service} is not active; next: systemctl --user status {service}")


def _trial(
    config: Config,
    client: httpx.Client,
    result: dict,
    service: str,
    record: release.Releases,
    candidate: release.Release,
    *,
    success_reason: str = "passing cobox CI and healthy daemon",
    candidate_version: str | None = None,
) -> dict:
    data = config.state_dir
    release.check_ledger_owner(config.database_path, config.require_daemon_id())
    confirmed = release.load_release(data, record.confirmed)
    failed_path = data / "failed-update-revision"
    failed_version_path = data / "failed-update-version"
    try:
        floor = release.check_compatibility(
            config.database_path,
            candidate,
            confirmed,
            service_unit=service,
            repository=config.update.repository,
        )
    except release.IncompatibleRelease as error:
        result.update(outcome="skipped", reason=str(error))
        if not isinstance(error, release.LiveReleaseConflict):
            release.write_releases(data, replace(record, failed=candidate.revision))
            release.atomic_write(failed_path, candidate.revision + "\n")
            if candidate_version:
                release.atomic_write(failed_version_path, candidate_version + "\n")
        _event(config, "cobox.update_skipped", result)
        return result

    if record.previous:
        previous = release.load_release(data, record.previous)
        if floor > release.release_schema(previous):
            # A failed trial can commit migrations too. Repair must never select
            # an older release that would refuse to open the resulting ledger.
            record = replace(record, previous=None)
            release.write_releases(data, record)
    release.point_current(data, candidate)
    try:
        restart_and_wait(client, candidate, service)
        release.write_releases(data, release.Releases(candidate.revision, record.confirmed))
    except Exception as error:  # noqa: BLE001 - undo any trial that could not be confirmed
        try:
            release.point_current(data, confirmed)
            restart_and_wait(client, confirmed, service)
            result.update(outcome="rolled_back", reason=f"{error}; next: cobox status")
        except Exception as rollback_error:  # noqa: BLE001 - report the outcome to the operator
            result.update(
                outcome="rollback_failed",
                reason=f"{error}; next: cobox-repair",
                rollback_reason=str(rollback_error),
            )
        release.write_releases(data, replace(record, failed=candidate.revision))
        release.atomic_write(failed_path, candidate.revision + "\n")
        if candidate_version:
            release.atomic_write(failed_version_path, candidate_version + "\n")
        _event(config, "cobox.update_rolled_back", result)
        return result
    failed_path.unlink(missing_ok=True)
    failed_version_path.unlink(missing_ok=True)
    result.update(outcome="updated", reason=success_reason)
    _event(config, "cobox.update", result)
    return result


def require_box_daemon(config: Config) -> None:
    daemon = config.require_daemon_id()
    if daemon != "box":
        raise UpdateSkip(
            f"only the box daemon updates cobox; this config is isolated daemon {daemon}'s; "
            "unset COBOX_CONFIG and COBOX_URL and run `cobox update`, and run "
            "`cobox install` with this config to remove an old update timer"
        )


def _confirmed(data: Path, installed: str) -> release.Releases:
    if (data / release.ONE_WAY_MARKER).exists():
        raise UpdateSkip(
            "an earlier one-way cobox upgrade did not complete; inspect "
            f"{data / release.ONE_WAY_MARKER} and journalctl --user -u cobox.service"
        )
    record = release.read_releases(data)
    if record is None:
        raise UpdateSkip("cobox has no confirmed release; next: cobox install")
    if release.current_revision(data) != record.confirmed:
        raise UpdateSkip("an earlier cobox switch was interrupted; next: cobox-repair")
    if record.confirmed != installed:
        raise UpdateSkip("cobox changed during this update; next: cobox update")
    if not package_source().is_relative_to(data.resolve() / "releases" / installed):
        raise UpdateSkip("this process is outside the confirmed release; next: cobox update")
    return record


def _failed_revision(path: Path) -> str | None:
    try:
        return path.read_text().strip() or None
    except FileNotFoundError:
        return None


def _failed_version(data: Path, failed_revision: str | None) -> str | None:
    raw = _failed_revision(data / "failed-update-version")
    if raw:
        return raw
    if failed_revision:
        return _recorded_release_version(data, failed_revision)
    return None


def _check_failed(failed: str | None, candidate: str, repository: str) -> None:
    if failed == candidate:
        raise UpdateSkip(
            f"candidate {candidate[:7]} was refused or rolled back earlier; "
            "waiting for a newer tested commit"
        )
    if (
        failed
        and _gh(f"repos/{repository}/compare/{failed}...{candidate}?per_page=1")["status"]
        != "ahead"
    ):
        raise UpdateSkip(
            f"candidate {candidate[:7]} is not newer than failed candidate {failed[:7]}; "
            "waiting for a newer tested commit"
        )


def _release_base_url(config: Config) -> str:
    if config.update.url:
        return config.update.url.rstrip("/")
    assert config.update.repository is not None
    return repository_source(config.update.repository)


def _fetch_asset(
    client: httpx.Client,
    url: str,
    *,
    max_bytes: int,
    allow_not_found: bool = False,
) -> bytes | None:
    from cobox.core.release_signing import ReleaseVerificationError

    with client.stream("GET", url) as response:
        if allow_not_found and response.status_code == 404:
            return None
        if response.status_code != 200:
            raise RuntimeError(f"could not fetch {url}: HTTP {response.status_code}")
        content_length = response.headers.get("content-length")
        if content_length is not None:
            try:
                declared = int(content_length)
            except ValueError:
                declared = None
            if declared is not None and declared > max_bytes:
                raise ReleaseVerificationError(
                    f"release asset {url} exceeds maximum allowed size of {max_bytes} bytes "
                    f"(declared {declared} bytes); next: check upstream release assets"
                )
        chunks: list[bytes] = []
        total = 0
        for chunk in response.iter_bytes():
            total += len(chunk)
            if total > max_bytes:
                raise ReleaseVerificationError(
                    f"release asset {url} exceeds maximum allowed size of {max_bytes} bytes; "
                    "next: check upstream release assets"
                )
            chunks.append(chunk)
        return b"".join(chunks)


def _check_manifest_schema_floor(config: Config, confirmed: release.Release, manifest: Any) -> None:
    confirmed_schema = release.release_schema(confirmed)
    db_uri = f"{config.database_path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(db_uri, uri=True)) as conn:
        conn.execute("BEGIN")
        version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        recorded = reader_floor(conn)
    if version > manifest.ledger_schema and (recorded or version) > manifest.ledger_schema:
        raise UpdateSkip(
            f"release {manifest.version} ({manifest.commit[:7]}) knows schema "
            f"{manifest.ledger_schema}, but ledger schema {version} requires reader "
            f"{recorded or version}; next: cobox update --dry-run"
        )
    floor = recorded or version
    if version <= manifest.ledger_schema:
        floor = max(recorded or 0, manifest.minimum_reader_version)
    if floor > confirmed_schema:
        if config.update.repository:
            install_cmd = (
                f'uvx --isolated --from "git+{repository_source(config.update.repository)}'
                f'@{manifest.commit}" cobox install --allow-incompatible-migration'
            )
        else:
            install_cmd = "cobox install --allow-incompatible-migration"
        raise UpdateSkip(
            f"release {manifest.version} ({manifest.commit[:7]}) would leave ledger schema "
            f"{max(version, manifest.ledger_schema)} at minimum_reader_version {floor}, "
            f"above confirmed release {confirmed.revision[:7]}'s schema {confirmed_schema}; "
            f"next: {install_cmd}"
        )


def _local_daemon_url(config: Config) -> str:
    host, port = config.bind_host_port
    if host not in {"127.0.0.1", "localhost"}:
        raise UpdateSkip("automatic updates require a loopback daemon")
    url = f"http://{host}:{port}"
    if (env_get("URL") or url).rstrip("/") != url:
        raise UpdateSkip("COBOX_URL does not address the configured local daemon")
    return url


def _update_stable(
    config: Config,
    origin: dict[str, Any] | None,
    result: dict[str, Any],
    *,
    dry_run: bool,
    apply: bool,
) -> dict[str, Any]:
    from cobox.core import release_signing

    repository = config.update.repository
    if repository:
        installed = result["from_revision"] = installed_revision(repository, origin=origin)
    else:
        try:
            installed = result["from_revision"] = git_revision(origin)
        except RevisionUnavailable as error:
            raise UpdateSkip(str(error)) from error
    data = config.state_dir
    record = _confirmed(data, installed)

    base_url = _release_base_url(config)
    manifest_url = f"{base_url}/releases/latest/download/release.json"
    sig_url = f"{base_url}/releases/latest/download/release.json.minisig"
    with _release_http_client(timeout=30.0) as release_client:
        manifest_bytes = _fetch_asset(
            release_client,
            manifest_url,
            max_bytes=MAX_MANIFEST_BYTES,
            allow_not_found=True,
        )
        if manifest_bytes is None:
            raise UpdateSkip(
                "no published stable release yet; "
                'next: wait for a tagged release or set [update].channel = "main"'
            )
        sig_bytes = _fetch_asset(
            release_client,
            sig_url,
            max_bytes=MAX_SIGNATURE_BYTES,
            allow_not_found=False,
        )
        assert sig_bytes is not None

    try:
        sig_text = sig_bytes.decode("utf-8")
    except UnicodeDecodeError as error:
        raise release_signing.ReleaseVerificationError(
            f"malformed minisign signature: invalid UTF-8 ({error}); "
            "next: verify release assets or retry `cobox update`"
        ) from error

    keys = config.update.public_keys or release_signing.RELEASE_PUBLIC_KEYS
    trusted_comment = release_signing.verify_minisign(manifest_bytes, sig_text, keys)
    manifest = release_signing.parse_release_manifest(
        manifest_bytes, allowed_base_url=config.update.url
    )
    release_signing.verify_trusted_comment(trusted_comment, manifest)

    candidate = result["to_revision"] = manifest.commit
    result["to_version"] = manifest.version

    installed_ver_str = _installed_version(data, installed)
    if installed_ver_str is None:
        raise release_signing.ReleaseVerificationError(
            "cannot determine installed cobox version for downgrade protection; "
            "next: reinstall cobox from a tagged release"
        )
    installed_semver = release_signing.parse_semver(installed_ver_str, allow_pep440_dev=True)
    manifest_semver = release_signing.parse_semver(manifest.version)

    if installed == candidate and manifest_semver == installed_semver:
        if not dry_run:
            with release.update_lock(data):
                _prune(config, _confirmed(data, installed), result)
        raise UpdateSkip(f"up to date; already running cobox {manifest.version} ({installed[:7]})")

    if manifest_semver <= installed_semver:
        raise release_signing.ReleaseVerificationError(
            f"refusing downgrade or replay from installed version {installed_ver_str} "
            f"({installed[:7]}) to {manifest.version} ({candidate[:7]}); "
            f"next: stay on {installed_ver_str} or install an explicit version with `cobox install`"
        )

    failed_path = data / "failed-update-revision"
    failed = _failed_revision(failed_path)
    if failed == candidate:
        raise UpdateSkip(
            f"candidate {manifest.version} ({candidate[:7]}) was refused or rolled back earlier; "
            "waiting for a newer release"
        )
    failed_ver_str = _failed_version(data, failed)
    if failed_ver_str is not None:
        with suppress(release_signing.ReleaseVerificationError):
            failed_semver = release_signing.parse_semver(failed_ver_str, allow_pep440_dev=True)
            if manifest_semver <= failed_semver:
                raise UpdateSkip(
                    f"candidate {manifest.version} ({candidate[:7]}) is not newer than "
                    f"failed version {failed_ver_str}; waiting for a newer release"
                )

    confirmed = release.load_release(data, record.confirmed)
    _check_manifest_schema_floor(config, confirmed, manifest)

    if dry_run:
        return {
            **result,
            "outcome": "would_update",
            "reason": f"signed stable release {manifest.version} ({candidate[:7]}) is ready",
        }
    if config.update.mode == "check" and not apply:
        return {
            **result,
            "outcome": "update_available",
            "reason": (
                f"cobox {manifest.version} ({candidate[:7]}) is available on stable; "
                "next: cobox update --apply"
            ),
        }
    if config.update.mode == "auto" and not apply and not manifest.urgent:
        soak_window = timedelta(days=config.update.soak_days)
        age = _utcnow() - manifest.published_at
        if age < soak_window:
            remaining = _format_duration(soak_window - age)
            return {
                **result,
                "outcome": "soaking",
                "reason": (
                    f"cobox {manifest.version} ({candidate[:7]}) is soaking "
                    f"({remaining} remaining of {config.update.soak_days:g}d soak); "
                    "next: cobox update --apply"
                ),
            }

    url = _local_daemon_url(config)
    service = install.installed_unit_name(config, "cobox.service")
    with httpx.Client(base_url=url, timeout=5) as client:
        _check_daemon(client, service)
        with _release_http_client(timeout=60.0) as download_client:
            requirements_bytes = _fetch_asset(
                download_client,
                manifest.requirements_url,
                max_bytes=MAX_REQUIREMENTS_BYTES,
            )
            assert requirements_bytes is not None
        actual_sha = hashlib.sha256(requirements_bytes).hexdigest()
        if actual_sha != manifest.requirements_sha256:
            raise release_signing.ReleaseVerificationError(
                f"requirements.txt SHA-256 mismatch (expected {manifest.requirements_sha256}, "
                f"got {actual_sha}); next: do not install this release and check upstream assets"
            )
        stable_origin = {
            "url": repository_source(repository) if repository else base_url,
            "vcs_info": {"vcs": "git", "commit_id": candidate},
        }
        built = release.build_locked_release(
            data,
            revision=candidate,
            origin=stable_origin,
            requirements_bytes=requirements_bytes,
            expected_sha256=manifest.requirements_sha256,
            version_label=manifest.version,
        )
        with release.update_lock(data):
            if _confirmed(data, installed) != record or _failed_revision(failed_path) != failed:
                raise UpdateSkip("cobox changed during the release build; next: cobox update")
            _check_daemon(client, service)
            _trial(
                config,
                client,
                result,
                service,
                record,
                built,
                success_reason=f"verified signed release {manifest.version} and healthy daemon",
                candidate_version=manifest.version,
            )
            if result["outcome"] == "updated":
                with suppress(OSError):
                    install._install_launchers(
                        data,
                        service_unit=service,
                        socket_unit=service.removesuffix(".service") + ".socket",
                    )
                _prune(config, release.Releases(candidate, record.confirmed), result)
    return result


def _update_main(
    config: Config,
    origin: dict[str, Any] | None,
    result: dict[str, Any],
    *,
    dry_run: bool,
    apply: bool,
) -> dict[str, Any]:
    repository = config.update.repository
    assert repository is not None
    installed = result["from_revision"] = installed_revision(repository, origin=origin)
    data = config.state_dir
    record = _confirmed(data, installed)
    candidate = result["to_revision"] = candidate_revision(installed, repository)
    if installed == candidate:
        if not dry_run:
            with release.update_lock(data):
                _prune(config, _confirmed(data, installed), result)
        raise UpdateSkip("up to date; no newer cobox commit on main")
    url = _local_daemon_url(config)
    failed_path = data / "failed-update-revision"
    failed = _failed_revision(failed_path)
    _check_failed(failed, candidate, repository)
    service = install.installed_unit_name(config, "cobox.service")
    with httpx.Client(base_url=url, timeout=5) as client:
        _check_daemon(client, service)
        if dry_run:
            return {**result, "outcome": "would_update", "reason": "passing cobox CI"}
        if config.update.mode == "check" and not apply:
            return {
                **result,
                "outcome": "update_available",
                "reason": (
                    f"newer cobox commit {candidate[:7]} passed CI on main; "
                    "next: cobox update --apply"
                ),
            }
        # Network and build work finish before we take the daemon update lock.
        built = release.build_release(
            data,
            {
                "url": repository_source(repository),
                "vcs_info": {"vcs": "git", "commit_id": candidate},
            },
        )
        with release.update_lock(data):
            if _confirmed(data, installed) != record or _failed_revision(failed_path) != failed:
                raise UpdateSkip("cobox changed during the release build; next: cobox update")
            _check_daemon(client, service)
            _trial(config, client, result, service, record, built)
            if result["outcome"] == "updated":
                with suppress(OSError):
                    install._install_launchers(
                        data,
                        service_unit=service,
                        socket_unit=service.removesuffix(".service") + ".socket",
                    )
                _prune(config, release.Releases(candidate, record.confirmed), result)
    return result


def update(*, dry_run: bool = False, apply: bool = False) -> dict:
    if dry_run and apply:
        raise ValueError(
            "--dry-run and --apply cannot be combined; "
            "next: run either `cobox update --dry-run` or `cobox update --apply`"
        )
    result: dict = {"outcome": "skipped", "from_revision": None, "to_revision": None}
    try:
        try:
            origin = installation_origin()
        except RevisionUnavailable as error:
            if str(error) == "editable installation":
                raise UpdateSkip(
                    "editable installation; next: update with `git pull` in your cobox checkout"
                ) from error
            raise UpdateSkip(str(error)) from error
        with suppress(RevisionUnavailable):
            result["from_revision"] = git_revision(origin)
        config = load_config(create=False)
        require_box_daemon(config)
        manager = detect_install_manager(
            state_dir=config.state_dir,
            pkg_source=package_source(),
            origin=origin,
        )
        if manager is not None:
            raise UpdateSkip(
                f"cobox is managed by {manager.name} ({manager.detail}); "
                f"self-update is disabled; next: {manager.upgrade_command}"
            )
        repository = config.update.repository
        custom_url = config.update.url
        if not repository and not (config.update.channel == "stable" and custom_url):
            if not config.auto_update:
                raise UpdateSkip(
                    "automatic updates are disabled; set [update].repository to enable them"
                )
            raise UpdateSkip("no update repository is configured; set [update].repository")
        if config.update.mode == "off" and not apply:
            raise UpdateSkip(
                'automatic updates are disabled by [update].mode = "off"; '
                "next: cobox update --apply"
            )
        if not config.auto_update and not apply:
            raise UpdateSkip(
                "automatic updates are disabled by auto_update=false; next: cobox update --apply"
            )
        if config.update.channel == "stable":
            return _update_stable(config, origin, result, dry_run=dry_run, apply=apply)
        return _update_main(config, origin, result, dry_run=dry_run, apply=apply)
    except UpdateSkip as error:
        result["reason"] = str(error)
    except BlockingIOError:
        result["reason"] = "another update or daemon restart is in progress; next: cobox update"
    except (
        httpx.HTTPError,
        httpx.InvalidURL,
        OSError,
        ValueError,
        RuntimeError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
    ) as error:
        if result["outcome"] in {"updated", "rolled_back", "rollback_failed"}:
            result["recording_error"] = str(error)
        else:
            message = str(error)
            if "next:" not in message:
                message = f"{message}; next: cobox update"
            result.update(outcome="failed", reason=message)
    return result


def _prune(config: Config, record: release.Releases, result: dict) -> None:
    try:
        release.check_ledger_owner(config.database_path, config.require_daemon_id())
        release.prune_releases(config.state_dir, record, database=config.database_path)
    except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        result["pruning_error"] = f"{error}; next: cobox update"
