"""Register and verify application repositories against the cobox app contract."""

from __future__ import annotations

import fcntl
import json
import os
import re
import shlex
import shutil
import stat
import tempfile
import tomllib
from pathlib import Path
from typing import Any

from cobox.core.config import (
    INITIAL_CONFIG,
    SINGLE_APP_KEYS,
    App,
    Config,
    _stores,
    config_path,
    load_config,
    redact_postgres_text,
    redact_postgres_url,
)
from cobox.core.refusals import Refusal
from cobox.hangar.app.adapter import Adapter, AdapterUnknown
from cobox.hangar.app.declarative import DeclarativeAdapter, check_service_image_volumes
from cobox.hangar.app.manifest import (
    CORE_HOOKS,
    AppContractError,
    AppManifest,
    read_manifest,
)

APP_NAME_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")
VERIFY_INSTANCE = "verify01"
_INTERPRETERS = frozenset(
    {"python", "python3", "sh", "bash", "dash", "zsh", "node", "ruby", "perl"}
)


class AppManageError(Refusal, RuntimeError):
    """A refusal from `cobox app add` or `cobox app verify` carrying its next step."""


def _toml_string(value: str) -> str:
    return json.dumps(value)


def _verify_command(target: str, cfg: Path | None) -> str:
    argv = ["cobox", "app", "verify", target]
    if cfg is not None:
        argv.extend(["--config", str(cfg)])
    return shlex.join(argv)


def _add_command(repo: Path, cfg: Path | None) -> str:
    argv = ["cobox", "app", "add", str(repo)]
    if cfg is not None:
        argv.extend(["--config", str(cfg)])
    return shlex.join(argv)


def app_add(
    repo_path: str | Path,
    *,
    config_file: str | Path | None = None,
    postgres: str | None = None,
    qdrant: str | None = None,
    secrets_source: str | Path | None = None,
    name: str | None = None,
) -> dict[str, Any]:
    """Validate `<repo-path>/cobox.yaml` and safely append `[apps.<app>]` to `config.toml`."""
    explicit_config = (
        Path(os.path.abspath(Path(config_file).expanduser())) if config_file is not None else None
    )
    target_config = explicit_config or config_path()

    repo = Path(repo_path).expanduser().resolve()
    if not repo.is_dir():
        raise AppManageError(
            f"repository path {repo} does not exist or is not a directory",
            "pass an existing application repository path to cobox app add",
        )
    try:
        manifest = read_manifest(repo)
    except AppContractError as error:
        raise AppManageError(
            str(error),
            f"add or fix cobox.yaml in {repo} and rerun {_add_command(repo, explicit_config)}",
        ) from error

    app_name = name if name is not None else manifest.app
    if not APP_NAME_RE.fullmatch(app_name):
        raise AppManageError(
            f"invalid app name {app_name!r}; must match [a-z0-9][a-z0-9_-]{{0,62}}",
            f"pass a lowercase --name matching {manifest.filename}'s app",
        )
    if app_name != manifest.app:
        raise AppManageError(
            f"--name {app_name!r} does not match {manifest.filename} app {manifest.app!r}",
            f"omit --name or pass --name {manifest.app} "
            f"(or update app in {repo / manifest.filename})",
        )

    resolved_secrets: Path | None = None
    if secrets_source is not None:
        resolved_secrets = Path(secrets_source).expanduser().resolve()
        if not resolved_secrets.is_file():
            raise AppManageError(
                f"secrets source {resolved_secrets} does not exist or is not a file",
                "create the secrets file or pass an existing path to --secrets-source",
            )

    # Resolve symlinks so atomic replace updates the symlink target instead of replacing the link.
    write_target = target_config.resolve() if target_config.is_symlink() else target_config
    write_target.parent.mkdir(parents=True, exist_ok=True)
    lock_path = write_target.parent / f".{write_target.name}.lock"

    with lock_path.open("a+b") as lock_stream:
        fcntl.flock(lock_stream, fcntl.LOCK_EX)
        existing_mode: int | None = None
        if write_target.exists():
            existing_mode = stat.S_IMODE(write_target.stat().st_mode)
            existing_text = write_target.read_text(encoding="utf-8")
        else:
            existing_text = INITIAL_CONFIG
        try:
            parsed = tomllib.loads(existing_text)
        except (ValueError, UnicodeError) as error:
            detail = redact_postgres_text(str(error))
            raise AppManageError(
                f"existing config {target_config} is not valid TOML: {detail}",
                f"fix syntax errors in {target_config} before running cobox app add",
            ) from error

        mixed = [key for key in SINGLE_APP_KEYS if key in parsed]
        if mixed:
            raise AppManageError(
                f"{target_config} uses single-app key {mixed[0]!r}, "
                "which cannot be combined with [apps]",
                f"move {mixed[0]} into [apps.<name>] and [infra] into [stores.<name>] "
                f"in {target_config}",
            )

        existing_apps = parsed.get("apps", {})
        if not isinstance(existing_apps, dict):
            raise AppManageError(
                f"{target_config} field 'apps' must be a table",
                f"fix [apps] in {target_config}",
            )
        if app_name in existing_apps:
            raise AppManageError(
                f"app {app_name!r} is already registered in {target_config}",
                _verify_command(app_name, explicit_config),
            )

        try:
            defined_stores = _stores(parsed)
        except ValueError as error:
            raise AppManageError(
                redact_postgres_text(str(error)),
                f"fix [stores] in {target_config}",
            ) from error

        for kind, store_name in (("postgres", postgres), ("qdrant", qdrant)):
            if store_name is None:
                continue
            if store_name not in defined_stores:
                raise AppManageError(
                    f"{kind} store {store_name!r} is not defined in {target_config}",
                    f'add [stores.{store_name}] with kind = "{kind}" to {target_config}',
                )
            if defined_stores[store_name].kind != kind:
                raise AppManageError(
                    f"store {store_name!r} is a {defined_stores[store_name].kind} store, "
                    f"not {kind}",
                    f"bind a {kind} store with --{kind}",
                )

        entry_lines = [
            f"[apps.{app_name}]",
            f"repository = {_toml_string(str(repo))}",
        ]
        if resolved_secrets is not None:
            entry_lines.append(f"secrets_source = {_toml_string(str(resolved_secrets))}")
        if postgres is not None:
            entry_lines.append(f"postgres = {_toml_string(postgres)}")
        if qdrant is not None:
            entry_lines.append(f"qdrant = {_toml_string(qdrant)}")
        section = "\n".join(entry_lines) + "\n"

        if not existing_text:
            updated_text = section
        elif existing_text.endswith("\n\n"):
            updated_text = existing_text + section
        elif existing_text.endswith("\n"):
            updated_text = existing_text + "\n" + section
        else:
            updated_text = existing_text + "\n\n" + section

        fd, tmp_name = tempfile.mkstemp(
            prefix=".cobox-config-", suffix=".toml", dir=write_target.parent
        )
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(updated_text)
            if existing_mode is not None:
                os.chmod(tmp_path, existing_mode)
            else:
                # Preserve normal default permissions honoring the process umask.
                umask = os.umask(0o022)
                os.umask(umask)
                os.chmod(tmp_path, 0o666 & ~umask)
            try:
                load_config(tmp_path, create=False)
            except (ValueError, OSError, KeyError, TypeError) as error:
                raise AppManageError(
                    f"resulting config would be invalid: {redact_postgres_text(str(error))}",
                    f"inspect {target_config} and rerun cobox app add",
                ) from error
            os.replace(tmp_path, write_target)
        finally:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)

    next_command = _verify_command(app_name, explicit_config)
    return {
        "ok": True,
        "app": app_name,
        "manifest_app": manifest.app,
        "repository": str(repo),
        "config": str(target_config),
        "runtime": manifest.runtime,
        "declarative": manifest.is_declarative,
        "capabilities": sorted(manifest.capabilities),
        "capabilities_declared": manifest.capabilities_declared,
        "postgres": postgres,
        "qdrant": qdrant,
        "secrets_source": str(resolved_secrets) if resolved_secrets is not None else None,
        "warnings": [],
        "next": next_command,
    }


def _check(name: str, ok: bool, detail: str, *, next_step: str | None = None) -> dict[str, Any]:
    entry: dict[str, Any] = {"name": name, "ok": ok, "detail": detail}
    if next_step:
        entry["next"] = next_step
    return entry


def _check_declarative_prerequisites(manifest: AppManifest, repo: Path) -> dict[str, Any]:
    if manifest.runtime == "container":
        docker_available = shutil.which("docker") is not None
        unpulled_images: list[str] = []
        for svc in manifest.services:
            if svc.build is not None:
                context_dir = (repo / svc.build.context).resolve()
                if not context_dir.is_dir() or not context_dir.is_relative_to(repo):
                    return _check(
                        "adapter_executable",
                        False,
                        f"service {svc.name!r} build context {svc.build.context!r} does not exist "
                        f"in {repo}",
                        next_step=(
                            f"create {repo / svc.build.context} or update "
                            f"services.{svc.name}.build in {repo / 'cobox.yaml'}"
                        ),
                    )
                if svc.build.dockerfile is not None:
                    df = (repo / svc.build.dockerfile).resolve()
                    if not df.is_file() or not df.is_relative_to(repo):
                        return _check(
                            "adapter_executable",
                            False,
                            f"service {svc.name!r} dockerfile {svc.build.dockerfile!r} does not "
                            f"exist in {repo}",
                            next_step=(
                                f"create {repo / svc.build.dockerfile} or update "
                                f"services.{svc.name}.build.dockerfile in {repo / 'cobox.yaml'}"
                            ),
                        )
            elif svc.image is not None and docker_available:
                try:
                    checked = check_service_image_volumes(manifest, svc, svc.image, strict=False)
                except AppContractError as error:
                    return _check(
                        "adapter_executable",
                        False,
                        str(error),
                        next_step=(
                            f"map uncovered image VOLUME paths in volumes: or tmpfs: in "
                            f"{repo / 'cobox.yaml'}"
                        ),
                    )
                if not checked:
                    unpulled_images.append(svc.image)
        detail = f"built-in declarative container adapter ({len(manifest.services)} service(s))"
        next_step: str | None = None
        if unpulled_images:
            detail += "; skipped image VOLUME check for unpulled image(s): " + ", ".join(
                unpulled_images
            )
            next_step = f"docker pull {shlex.quote(unpulled_images[0])}"
        return _check("adapter_executable", True, detail, next_step=next_step)
    for proc in manifest.processes:
        cwd = (repo / proc.cwd).resolve() if proc.cwd else repo
        if not cwd.is_dir() or not cwd.is_relative_to(repo):
            return _check(
                "adapter_executable",
                False,
                f"process {proc.name!r} cwd {proc.cwd!r} does not exist in {repo}",
                next_step=(
                    f"create {repo / (proc.cwd or '')} or update processes.{proc.name}.cwd in "
                    f"{repo / 'cobox.yaml'}"
                ),
            )
        argv = list(proc.command)
        program = argv[0]
        if "/" in program:
            resolved = (
                Path(program)
                if Path(program).is_absolute()
                else ((cwd / program) if (cwd / program).exists() else (repo / program))
            )
            if not resolved.is_file():
                return _check(
                    "adapter_executable",
                    False,
                    f"process {proc.name!r} executable {resolved} does not exist",
                    next_step=(
                        f"create {resolved} or update processes.{proc.name}.command in "
                        f"{repo / 'cobox.yaml'}"
                    ),
                )
            if not os.access(resolved, os.X_OK):
                return _check(
                    "adapter_executable",
                    False,
                    f"process {proc.name!r} executable {resolved} is not executable",
                    next_step=f"chmod +x {shlex.quote(str(resolved))}",
                )
        else:
            if shutil.which(program) is None:
                return _check(
                    "adapter_executable",
                    False,
                    f"process {proc.name!r} program {program!r} not found on PATH",
                    next_step=(
                        f"install {program} or update processes.{proc.name}.command in "
                        f"{repo / 'cobox.yaml'}"
                    ),
                )
            if (
                len(argv) > 1
                and Path(program).name in _INTERPRETERS
                and not argv[1].startswith("-")
            ):
                script = (
                    Path(argv[1])
                    if Path(argv[1]).is_absolute()
                    else ((cwd / argv[1]) if (cwd / argv[1]).exists() else (repo / argv[1]))
                )
                if not script.is_file():
                    return _check(
                        "adapter_executable",
                        False,
                        f"process {proc.name!r} script {script} does not exist",
                        next_step=(
                            f"create {script} or update processes.{proc.name}.command in "
                            f"{repo / 'cobox.yaml'}"
                        ),
                    )
    return _check(
        "adapter_executable",
        True,
        f"built-in declarative host adapter ({len(manifest.processes)} process(es))",
    )


def _check_adapter_executable(manifest: AppManifest, repo: Path) -> dict[str, Any]:
    if manifest.is_declarative:
        return _check_declarative_prerequisites(manifest, repo)
    argv = list(manifest.adapter)
    program = argv[0]
    if "/" in program:
        resolved = Path(program) if Path(program).is_absolute() else (repo / program)
        if not resolved.is_file():
            return _check(
                "adapter_executable",
                False,
                f"adapter executable {resolved} does not exist",
                next_step=f"create {resolved} or update adapter in {repo / manifest.filename}",
            )
        if not os.access(resolved, os.X_OK):
            return _check(
                "adapter_executable",
                False,
                f"adapter executable {resolved} is not executable",
                next_step=f"chmod +x {shlex.quote(str(resolved))}",
            )
    else:
        found = shutil.which(program)
        if found is None:
            return _check(
                "adapter_executable",
                False,
                f"adapter program {program!r} not found on PATH",
                next_step=f"install {program} or update adapter in {repo / manifest.filename}",
            )
        if len(argv) > 1 and Path(program).name in _INTERPRETERS and not argv[1].startswith("-"):
            script = Path(argv[1]) if Path(argv[1]).is_absolute() else (repo / argv[1])
            if not script.is_file():
                return _check(
                    "adapter_executable",
                    False,
                    f"adapter script {script} does not exist",
                    next_step=f"create {script} or update adapter in {repo / manifest.filename}",
                )
    return _check("adapter_executable", True, shlex.join(argv))


def _resolve_verify_target(
    target: str, explicit_config: Path | None
) -> tuple[Path | None, Config | None, App | None, str | None, list[dict[str, Any]]]:
    """Resolve `<repo-path-or-app>` to a repository path and optional loaded config/app entry."""
    checks: list[dict[str, Any]] = []
    cfg_path = explicit_config or config_path()
    loaded_config: Config | None = None
    config_error: str | None = None

    if explicit_config is not None and not explicit_config.exists():
        checks.append(
            _check(
                "config",
                False,
                f"config file {explicit_config} does not exist",
                next_step=(
                    f"run cobox app add <repo-path> --config {shlex.quote(str(explicit_config))}"
                ),
            )
        )
        return None, None, None, None, checks

    if cfg_path.exists():
        try:
            loaded_config = load_config(cfg_path, create=False)
        except (ValueError, OSError, KeyError, TypeError) as error:
            config_error = redact_postgres_text(str(error))

    candidate = Path(target).expanduser()
    looks_like_path = (
        candidate.is_dir()
        or "/" in target
        or target in {".", ".."}
        or target.startswith((".", "~"))
    )
    if looks_like_path:
        repo = candidate.resolve()
        if not repo.is_dir():
            checks.append(
                _check(
                    "repository",
                    False,
                    f"repository path {repo} does not exist or is not a directory",
                    next_step="pass an existing repository path or registered app name",
                )
            )
            return None, loaded_config, None, config_error, checks
        return repo, loaded_config, None, config_error, checks

    if config_error is not None:
        checks.append(
            _check(
                "config",
                False,
                f"cannot load config {cfg_path}: {config_error}",
                next_step=f"fix {cfg_path} and rerun cobox app verify {target}",
            )
        )
        return None, None, None, config_error, checks

    if loaded_config is not None and target in loaded_config.apps:
        entry = loaded_config.apps[target]
        if entry.repository is None or not entry.repository.is_dir():
            checks.append(
                _check(
                    "repository",
                    False,
                    f"[apps.{target}].repository ({entry.repository}) does not exist",
                    next_step=f"update repository in [apps.{target}] of {cfg_path}",
                )
            )
            return None, loaded_config, entry, None, checks
        return entry.repository.resolve(), loaded_config, entry, None, checks

    checks.append(
        _check(
            "repository",
            False,
            f"app {target!r} is not registered in {cfg_path} and is not an existing directory",
            next_step=(
                "register it with cobox app add <repo-path> or pass the repository path directly"
            ),
        )
    )
    return None, loaded_config, None, config_error, checks


def app_verify(
    target: str,
    *,
    config_file: str | Path | None = None,
) -> dict[str, Any]:
    """Run non-destructive black-box app-contract checks against `<repo-path-or-app>`."""
    explicit_config = Path(config_file).expanduser().resolve() if config_file is not None else None
    cfg_path = explicit_config or config_path()
    repo, loaded_config, app_entry, config_error, checks = _resolve_verify_target(
        target, explicit_config
    )
    if repo is None:
        return {
            "ok": False,
            "target": target,
            "app": app_entry.name if app_entry else None,
            "repository": None,
            "checks": checks,
        }

    # 1. Manifest check
    try:
        manifest = read_manifest(repo)
    except AppContractError as error:
        verify_cmd = _verify_command(target, explicit_config)
        checks.append(
            _check(
                "manifest",
                False,
                str(error),
                next_step=f"fix cobox.yaml in {repo} and rerun {verify_cmd}",
            )
        )
        return {
            "ok": False,
            "target": target,
            "app": None,
            "repository": str(repo),
            "checks": checks,
        }

    manifest_detail = f"schema {manifest.schema}, app {manifest.app}, runtime {manifest.runtime}"
    if manifest.is_declarative:
        manifest_detail += " (declarative)"
    if app_entry is not None and app_entry.name and app_entry.name != manifest.app:
        checks.append(
            _check(
                "manifest",
                False,
                f"[apps.{app_entry.name}] does not match cobox.yaml app {manifest.app!r}",
                next_step=f"rename [apps.{app_entry.name}] to [apps.{manifest.app}] in {cfg_path}",
            )
        )
    else:
        checks.append(_check("manifest", True, manifest_detail))

    # Match app entry from loaded config when verified by repo path.
    if app_entry is None and loaded_config is not None:
        if loaded_config.apps:
            app_entry = loaded_config.apps.get(manifest.app)
        elif loaded_config.repository is not None and loaded_config.repository.resolve() == repo:
            app_entry = loaded_config.app_entries[0]

    # 2. Adapter executable check
    exec_check = _check_adapter_executable(manifest, repo)
    checks.append(exec_check)

    # 3. Describe check (offline, read-only)
    adapter: Adapter = (
        DeclarativeAdapter(
            manifest,
            repo,
            config=loaded_config,
            offline=True,
            check_effect=lambda *_: None,
        )
        if manifest.is_declarative
        else Adapter(manifest, repo, check_effect=lambda *_: None)
    )
    description = None
    if exec_check["ok"]:
        try:
            description = adapter.describe(VERIFY_INSTANCE)
        except (AdapterUnknown, AppContractError) as error:
            checks.append(
                _check(
                    "describe",
                    False,
                    str(error),
                    next_step=(
                        f"fix `describe --instance {VERIFY_INSTANCE}` to print valid schema 1 JSON"
                    ),
                )
            )
        else:
            invalid_ports = {
                name: port for name, port in description.ports.items() if not (1 <= port <= 65535)
            }
            if invalid_ports:
                checks.append(
                    _check(
                        "describe",
                        False,
                        f"describe returned out-of-range port(s): {invalid_ports}",
                        next_step="return TCP/UDP port numbers in 1..65535 from describe.ports",
                    )
                )
            elif description.runtime is not None and description.runtime != manifest.runtime:
                checks.append(
                    _check(
                        "describe",
                        False,
                        f"describe returned runtime {description.runtime!r}, "
                        f"which differs from cobox.yaml runtime {manifest.runtime!r}",
                        next_step=(
                            f"align describe.runtime with runtime: {manifest.runtime} "
                            f"in {repo / 'cobox.yaml'}"
                        ),
                    )
                )
            elif description.declared_volumes and manifest.runtime == "kubernetes":
                checks.append(
                    _check(
                        "describe",
                        False,
                        "describe.volumes is not supported on the kubernetes runtime",
                        next_step=(
                            "set `runtime: host` or `runtime: container` in cobox.yaml, "
                            "or remove `volumes` from describe"
                        ),
                    )
                )
            else:
                if description.databases:
                    roles = ", ".join(sorted(description.databases))
                    db_desc = f"{len(description.databases)} database(s) ({roles})"
                else:
                    db_desc = "0 databases (store-agnostic)"
                qdrant_desc = (
                    f", qdrant ({len(description.qdrant['collections'])} collection family(ies))"
                    if description.qdrant
                    else ""
                )
                vol_desc = (
                    f", {len(description.declared_volumes)} volume(s)"
                    if description.declared_volumes
                    else ""
                )
                checks.append(
                    _check(
                        "describe",
                        True,
                        f"namespace {description.namespace}, {len(description.ports)} port(s), "
                        f"{db_desc}{qdrant_desc}{vol_desc}",
                    )
                )

    # 4. Capabilities consistency & non-destructive probes
    cap_failures: list[tuple[str, str]] = []
    if (
        manifest.runtime == "host"
        and manifest.supports("pause")
        and not manifest.supports("recover")
    ):
        cap_failures.append(
            (
                "host-runtime app declares 'pause' without 'recover'",
                f"add 'recover' to capabilities in {repo / 'cobox.yaml'} or remove 'pause'",
            )
        )
    if exec_check["ok"] and manifest.supports("discover"):
        try:
            discover_answer = adapter.discover()
        except (AdapterUnknown, AppContractError) as error:
            cap_failures.append(
                (
                    f"discover probe failed: {error}",
                    "implement `discover` or omit 'discover' from capabilities in cobox.yaml",
                )
            )
        else:
            _ = discover_answer
    if exec_check["ok"] and manifest.capabilities_declared and manifest.supports("selftest"):
        try:
            selftest_answer = adapter.selftest()
        except (AdapterUnknown, AppContractError) as error:
            cap_failures.append(
                (
                    f"selftest probe failed: {error}",
                    "implement `selftest` or omit 'selftest' from capabilities in cobox.yaml",
                )
            )
        else:
            if not selftest_answer.ok:
                selftest_cmd = shlex.join([*manifest.adapter, "selftest"])
                cap_failures.append(
                    (
                        "adapter selftest returned ok=false",
                        f"run {selftest_cmd} in {repo} to inspect failing checks",
                    )
                )

    if cap_failures:
        reason, next_step = cap_failures[0]
        checks.append(_check("capabilities", False, reason, next_step=next_step))
    else:
        if not manifest.capabilities_declared:
            if manifest.is_declarative:
                cap_detail = (
                    f"core ({', '.join(CORE_HOOKS)}) + default declarative "
                    f"({', '.join(sorted(manifest.capabilities))})"
                )
            else:
                cap_detail = "all optional capabilities (implicit full contract)"
        elif not manifest.capabilities:
            cap_detail = f"core lifecycle only ({', '.join(CORE_HOOKS)})"
        else:
            cap_detail = (
                f"core ({', '.join(CORE_HOOKS)}) + optional "
                f"({', '.join(sorted(manifest.capabilities))})"
            )
        checks.append(_check("capabilities", True, cap_detail))

    # 4b. Container runtime prerequisites check
    if manifest.runtime == "container":
        docker_bin = shutil.which("docker")
        if docker_bin is None:
            checks.append(
                _check(
                    "runtime",
                    False,
                    "app uses runtime 'container', but docker is not found on PATH",
                    next_step="install docker and ensure it is on PATH",
                )
            )
        else:
            checks.append(_check("runtime", True, f"container (docker at {docker_bin})"))

    # 5. Store bindings and runtime compatibility when configured
    if config_error is not None and explicit_config is not None:
        checks.append(
            _check(
                "store_bindings",
                False,
                f"config {cfg_path} is invalid: {config_error}",
                next_step=f"fix {cfg_path}",
            )
        )
    elif loaded_config is not None and app_entry is not None:
        binding_errors: list[tuple[str, str]] = []
        if not loaded_config.kubernetes and manifest.runtime == "kubernetes":
            binding_errors.append(
                (
                    "app uses runtime 'kubernetes', but config sets kubernetes = false",
                    f"set runtime: host in {repo / 'cobox.yaml'} "
                    f"or kubernetes = true in {cfg_path}",
                )
            )
        if description is not None and description.databases and app_entry.postgres is None:
            binding_errors.append(
                (
                    f"describe declares databases ({', '.join(sorted(description.databases))}), "
                    f"but {app_entry.label} binds no PostgreSQL store",
                    f'bind postgres = "<store>" in {app_entry.label} of {cfg_path}',
                )
            )
        if description is not None and description.qdrant and app_entry.qdrant is None:
            binding_errors.append(
                (
                    "describe declares Qdrant collections, "
                    f"but {app_entry.label} binds no Qdrant store",
                    f'bind qdrant = "<store>" in {app_entry.label} of {cfg_path}',
                )
            )
        if app_entry.secrets_source is not None and not app_entry.secrets_source.is_file():
            binding_errors.append(
                (
                    f"configured secrets_source {app_entry.secrets_source} does not exist",
                    f"create {app_entry.secrets_source} "
                    f"or update secrets_source in {app_entry.label}",
                )
            )
        if binding_errors:
            reason, next_step = binding_errors[0]
            checks.append(_check("store_bindings", False, reason, next_step=next_step))
        else:
            details: list[str] = []
            if app_entry.postgres:
                pg_store = loaded_config.find_store("postgres", app_entry.postgres)
                if pg_store and pg_store.settings.postgres_url:
                    transport = f"url ({redact_postgres_url(pg_store.settings.postgres_url)})"
                elif pg_store and pg_store.settings.postgres_container:
                    transport = f"container ({pg_store.settings.postgres_container})"
                elif pg_store and pg_store.settings.postgres_target:
                    ns = pg_store.settings.postgres_namespace
                    tgt = pg_store.settings.postgres_target
                    transport = f"kubernetes ({ns}/{tgt})"
                else:
                    transport = "configured"
                if pg_store and pg_store.settings.postgres_network:
                    transport = f"{transport}, network={pg_store.settings.postgres_network}"
                details.append(f"postgres={app_entry.postgres} [{transport}]")
            if app_entry.qdrant:
                qdrant_store = loaded_config.find_store("qdrant", app_entry.qdrant)
                if qdrant_store and qdrant_store.settings.qdrant_network:
                    qnet = qdrant_store.settings.qdrant_network
                    details.append(f"qdrant={app_entry.qdrant} [network={qnet}]")
                else:
                    details.append(f"qdrant={app_entry.qdrant}")
            summary = ", ".join(details) if details else "no store bindings required"
            checks.append(_check("store_bindings", True, summary))
    else:
        checks.append(
            _check(
                "store_bindings",
                True,
                "not registered in config; skipped store binding checks",
                next_step=_add_command(repo, explicit_config),
            )
        )

    ok = all(item["ok"] for item in checks)
    return {
        "ok": ok,
        "target": target,
        "app": manifest.app,
        "repository": str(repo),
        "runtime": manifest.runtime,
        "declarative": manifest.is_declarative,
        "capabilities": sorted(manifest.capabilities),
        "capabilities_declared": manifest.capabilities_declared,
        "databases": dict(description.databases) if description is not None else None,
        "qdrant": bool(description.qdrant) if description is not None else None,
        "checks": checks,
    }
