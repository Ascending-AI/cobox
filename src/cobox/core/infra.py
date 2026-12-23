"""Shared stores and app entries belong to the box configuration (ADR 0023).

Every database and Qdrant effect reaches the stores recorded on the row it acts for: a
deployment's or fixture's `postgres_store` and `qdrant_store`. New rows record the store's own
name. NULL, written by the single-app form, means the kind's default store: `[infra]` there, and
the store marked `default = true` (or named `default`) with app entries. An empty string means the
row's app bound no store of that kind. `bind` turns those names into the `Infra` an effect reads,
and refuses a store the config no longer names.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any
from urllib.parse import quote, unquote, urlsplit

from cobox.core.config import (
    DEFAULT_STORE,
    STORE_KINDS,
    App,
    Config,
    Infra,
    Store,
    load_config,
    redact_postgres_text,
    unsplit_postgres_url,
)
from cobox.core.ownership import NotOwned

NO_STORE = ""


class MissingStore(NotOwned):
    """A row's recorded store is not in the config: the row is unknown and every effect on it
    refuses until the store returns."""

    def __init__(self, kind: str, name: str, subject: str | None = None):
        self.kind = kind
        self.name = name
        label = "PostgreSQL" if kind == "postgres" else "Qdrant"
        prefix = f"{subject}: " if subject else ""
        restore = f'restore [stores.{name}] with kind = "{kind}"'
        if name == DEFAULT_STORE:
            # Rows the single-app form recorded name no store; its kind's default holds them.
            restore += f", or set default = true on the {kind} store that held them"
        super().__init__(
            f"{prefix}{label} store {name!r} is not in the config; refusing every effect on it; "
            f"next: {restore} in the cobox config"
        )


class UnboundApp(ValueError):
    """An app with no entry in a config that has `[apps]`."""


def settings(config: Config | None = None) -> Infra:
    return (config if config is not None else load_config(create=False)).infra


def _field(row: Any, key: str) -> Any:
    """A field of a ledger row, a mapping or a model object."""
    if isinstance(row, Mapping):
        return row.get(key)
    if isinstance(row, sqlite3.Row):
        # A Row's `in` tests its values, so its names come from keys().
        return row[key] if key in row.keys() else None  # noqa: SIM118
    return getattr(row, key, None)


def recorded_store(row: Any, kind: str) -> str | None:
    """The store a row records for one kind: a name, or None when its app bound none."""
    value = _field(row, f"{kind}_store")
    if value is None:
        return DEFAULT_STORE
    return value or None


def store_names(app: App) -> dict[str, str | None]:
    """The values a new row records for an app's bindings. The single-app form's implicit app
    records NULL, as cobox did before named stores."""
    if app.name is None:
        return {f"{kind}_store": None for kind in STORE_KINDS}
    return {
        f"{kind}_store": getattr(app, kind) if getattr(app, kind) else NO_STORE
        for kind in STORE_KINDS
    }


def store(config: Config, kind: str, name: str, *, subject: str | None = None) -> Store:
    found = config.find_store(kind, name)
    if found is None:
        raise MissingStore(kind, name, subject)
    return found


def canonical_store(config: Config | None, row: Any, kind: str) -> str | None:
    """The real name of the store a row or binding uses, for comparing two of them: a NULL
    column is the kind's current default store. A name the config lacks stays as recorded."""
    name = recorded_store(row, kind)
    if name is None or config is None:
        return name
    found = config.find_store(kind, name)
    return found.name if found is not None else name


def same_stores(config: Config | None, row: Any, other: Any) -> bool:
    """Whether two rows or bindings use the same store of each kind."""
    return all(
        canonical_store(config, row, kind) == canonical_store(config, other, kind)
        for kind in STORE_KINDS
    )


def store_for(config: Config, row: Any, kind: str) -> Store | None:
    """The store a row's effects of one kind go to; None when the row's app bound none."""
    name = recorded_store(row, kind)
    return None if name is None else store(config, kind, name, subject=_subject(row))


def missing_stores(config: Config, row: Any) -> list[tuple[str, str]]:
    """The (kind, name) pairs a row records that the config does not name."""
    return [
        (kind, name)
        for kind in STORE_KINDS
        if (name := recorded_store(row, kind)) is not None and config.find_store(kind, name) is None
    ]


def require_stores(config: Config, row: Any) -> None:
    """Refuse an effect on a row whose recorded stores left the config."""
    for kind, name in missing_stores(config, row):
        raise MissingStore(kind, name, _subject(row))


def bind(config: Config, *, postgres: str | None, qdrant: str | None, subject=None) -> Config:
    """The config with `infra` set to these named stores. The single-app form binding its own
    `default` stores is the config itself."""
    names = {"postgres": postgres, "qdrant": qdrant}
    if not config.apps and all(name == DEFAULT_STORE for name in names.values()):
        return config
    values: dict[str, Any] = {"table": "stores" if config.apps else "infra"}
    for kind, name in names.items():
        values[f"{kind}_store"] = name
        if name is None:
            continue
        settings = store(config, kind, name, subject=subject).settings
        for key in STORE_KINDS[kind]:
            values[f"{kind}_{key}"] = getattr(settings, f"{kind}_{key}")
    return replace(config, infra=Infra(**values))


def for_row(config: Config, row: Any) -> Config:
    """The config bound to the stores a deployment or fixture row records."""
    return bind(
        config,
        postgres=recorded_store(row, "postgres"),
        qdrant=recorded_store(row, "qdrant"),
        subject=_subject(row),
    )


def for_app(config: Config, app: App) -> Config:
    """The config bound to an app's current stores, for rows the app is about to create."""
    return bind(config, postgres=app.postgres, qdrant=app.qdrant, subject=app.label)


def for_store(config: Config, kind: str, name: str) -> Config:
    """The config bound to one store, for effects that act on the store itself."""
    other = "qdrant" if kind == "postgres" else "postgres"
    return bind(config, **{kind: name, other: None})


def bound_store_networks(config: Config, row: Any) -> dict[str, str]:
    """Return `{kind: docker_network}` for stores bound to `row` that declare a Docker network."""
    bound_cfg = for_row(config, row)
    networks: dict[str, str] = {}
    for kind in STORE_KINDS:
        network = getattr(bound_cfg.infra, f"{kind}_network", None)
        if network:
            networks[kind] = network
    return networks


def postgres_url_with_db(url: str, database: str) -> str:
    """Return a PostgreSQL connection URL targeting `database`."""
    parsed = urlsplit(url)
    return unsplit_postgres_url(
        parsed.scheme, parsed.netloc, f"/{quote(database, safe='')}", parsed.query, parsed.fragment
    )


def split_postgres_url(url: str, *, database: str | None = None) -> tuple[str, dict[str, str]]:
    """Separate credentials into libpq env vars and strip `dbname` query overrides.

    All remaining query parameters are preserved byte-for-byte without re-encoding.
    """
    parsed = urlsplit(url)
    path = f"/{quote(database, safe='')}" if database is not None else parsed.path
    password: str | None = None
    sslpassword: str | None = None
    netloc = parsed.netloc
    if "@" in netloc:
        userinfo, hostinfo = netloc.rsplit("@", 1)
        if ":" in userinfo:
            user, raw_password = userinfo.split(":", 1)
            password = unquote(raw_password)
            netloc = f"{user}@{hostinfo}" if user else hostinfo
    query = parsed.query
    if query:
        kept = []
        for segment in query.split("&"):
            if not segment:
                continue
            raw_key, sep, raw_value = segment.partition("=")
            key = unquote(raw_key).lower()
            if key == "password":
                if password is None and sep:
                    password = unquote(raw_value)
                continue
            if key == "sslpassword":
                if sslpassword is None and sep:
                    sslpassword = unquote(raw_value)
                continue
            if key == "dbname":
                continue
            kept.append(segment)
        query = "&".join(kept)
    clean = unsplit_postgres_url(parsed.scheme, netloc, path, query, parsed.fragment)
    env: dict[str, str] = {}
    if password is not None:
        env["PGPASSWORD"] = password
    if sslpassword is not None:
        env["PGSSLPASSWORD"] = sslpassword
    return clean, env


def _postgres_secrets(config: Config | None) -> tuple[str, ...]:
    if config is None:
        return ()
    urls = []
    if config.infra.postgres_url:
        urls.append(config.infra.postgres_url)
    for store_obj in config.stores.values():
        if store_obj.kind == "postgres" and store_obj.settings.postgres_url:
            urls.append(store_obj.settings.postgres_url)
    secrets = []
    for url in urls:
        _, env = split_postgres_url(url)
        for env_key in ("PGPASSWORD", "PGSSLPASSWORD"):
            if env.get(env_key):
                secrets.append(env[env_key])
    return tuple(dict.fromkeys(secrets))


def redact_error(text: str, config: Config | None = None) -> str:
    """Redact PostgreSQL URL credentials and configured store passwords from error text."""
    return redact_postgres_text(text, secrets=_postgres_secrets(config))


def postgres_psql(
    config: Config | None = None,
    *,
    database: str = "postgres",
    interactive: bool = False,
    extra: Sequence[str] = (),
    redact: bool = False,
) -> tuple[list[str], dict[str, str]]:
    """Build the psql argv and optional environment for the configured PostgreSQL transport.

    When `redact=True`, the returned URL has credentials stripped and `env` carries placeholder
    markers (e.g. `PGPASSWORD=<redacted>`) so operator commands stay valid without leaking secrets.
    """
    infra = settings(config)
    if infra.postgres_url:
        user_flags = ["-U", infra.postgres_user] if infra.postgres_user else []
        clean_url, env = split_postgres_url(infra.postgres_url, database=database)
        argv = ["psql", *user_flags, "-d", clean_url, *extra]
        if redact:
            return argv, {key: "<redacted>" for key in env}
        return argv, env
    return [
        *postgres_exec(config, interactive=interactive),
        "psql",
        "-U",
        infra.require("postgres_user"),
        "-d",
        database,
        *extra,
    ], {}


def postgres_exec(config: Config | None = None, *, interactive=False):
    infra = settings(config)
    if infra.postgres_url:
        raise ValueError(
            "postgres_url connects directly via psql and cannot use container or pod exec; "
            "next: use direct psql transport"
        )
    if infra.postgres_container:
        return ["docker", "exec", *(["-i"] if interactive else []), infra.postgres_container]
    return [
        "kubectl",
        "-n",
        infra.require("postgres_namespace"),
        "exec",
        *(["-i"] if interactive else []),
        infra.require("postgres_target"),
        "--",
    ]


def no_apps_message(app: str | None = None) -> str:
    """Actionable refusal when an app-requiring operation runs with zero configured apps."""
    target = f"[apps.{app}]" if app else "[apps.<name>]"
    return (
        "no applications are configured in cobox; "
        f'next: add {target} with repository = "/abs/path/to/app" in config.toml '
        "and restart the daemon"
    )


def app_entry(config: Config, name: str | None) -> App:
    """The entry for a `cobox.yaml` app. The single-app form's implicit app serves any app."""
    if not config.has_apps:
        raise UnboundApp(no_apps_message(name))
    if not config.apps:
        return config.app_entries[0]
    found = config.apps.get(name or "")
    if found is None:
        raise UnboundApp(
            f"app {name!r} has no entry in the cobox config; next: add [apps.{name}] with its "
            f"repository and stores (configured apps: {', '.join(sorted(config.apps))})"
        )
    return found


def default_app(config: Config) -> App:
    """The app for a command given no source: the only one configured."""
    entries = config.app_entries
    if len(entries) == 1:
        return entries[0]
    if not entries:
        raise UnboundApp(no_apps_message())
    raise UnboundApp(
        f"several apps are configured ({', '.join(sorted(config.apps))}); "
        "pass --source with the app checkout to choose one"
    )


def row_app(config: Config, row: Any) -> App | None:
    """The entry for a row's recorded app, or None when the config has none for it."""
    name = _field(row, "app")
    try:
        return app_entry(config, name)
    except UnboundApp:
        return None


def _subject(row: Any) -> str | None:
    for key in ("instance", "id"):
        value = _field(row, key)
        if value:
            return f"{'deployment' if key == 'instance' else 'fixture'} {value}"
    return None
