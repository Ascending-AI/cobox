from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import re
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Sequence
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx

from cobox.core import attempts, infra, ownership, runtimes, shell
from cobox.core.config import CachedConfigProvider, Config, load_config
from cobox.core.db import Database
from cobox.core.infra import (
    postgres_exec,
    postgres_psql,
    redact_error,
    settings,
    split_postgres_url,
)
from cobox.core.kubernetes import pin_kubeconfig
from cobox.core.ledger import Ledger, LedgerError
from cobox.core.models import Deployment, Job, parse_duration, parse_timestamp, timestamp, utc_now
from cobox.fixtures import qdrant as qdrant_fixtures
from cobox.fixtures import volumes as volume_fixtures
from cobox.fixtures.check import checked_fixture, fixture_blockers
from cobox.fixtures.hooks import FixtureHangarHooks
from cobox.fixtures.identity import IdentityResolver, IngestionIdentity, fixture_label
from cobox.fixtures.inputs import resolve_inputs
from cobox.fixtures.receipts import ReceiptStore
from cobox.hangar.app import (
    AdapterUnknown,
    AppContractError,
    UnsupportedCapability,
    read_manifest,
    read_manifest_at,
)
from cobox.hangar.app import revision as app_revision
from cobox.hangar.app.adapter import failure_tail
from cobox.hangar.app.runtime import at_revision, in_checkout, require_managed
from cobox.tower.api import submit_job

FIXTURE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,79}$")
DATABASE_NAME_RE = re.compile(r"^[a-z0-9_-]+$")
TEMPLATE_PREFIX = "cobox_fx_"
FIXTURE_ID_MAX_LENGTH = 63
BORROW_TTL_SECONDS = 3 * 60 * 60
CLEANUP_RETRY_SECONDS = 600
# Last interrupted-cleanup retry per (state dir, fixture). Process-wide because the scheduler
# builds a fresh FixtureManager on every tick.
_cleanup_attempts: dict[tuple[str, str], float] = {}

logger = logging.getLogger(__name__)
_removal_locks = ContextVar("fixture_removal_locks", default=frozenset())
_template_ownership = ContextVar("template_ownership", default=frozenset())
CAPTURE_VERIFICATION_DEFERRED = "captured, verification deferred to first attach"
EMBEDDING_READINESS_DEADLINE_SECONDS = 5 * 60
EMBEDDING_READINESS_RETRY_SECONDS = 5


class FixtureError(RuntimeError):
    def __init__(self, message: str, *, evidence: dict[str, Any] | None = None):
        super().__init__(message)
        self.evidence = evidence


def default_repository(config: Config) -> Path:
    """The application checkout used when no source or checkout is named: the only app's."""
    try:
        repository = infra.default_app(config).repository
    except infra.UnboundApp as error:
        raise FixtureError(str(error)) from error
    if repository is not None:
        return repository
    raise FixtureError(
        "no application checkout to read from: pass --source or --checkout, "
        "or set repository in cobox's config"
    )


def default_revision(config: Config) -> str:
    """The commit a request naming no revision and no source reads: the only app's
    repository at its current revision, never its working tree."""
    try:
        app = infra.default_app(config)
    except infra.UnboundApp as error:
        raise FixtureError(str(error)) from error
    return app_revision.current(default_repository(config), setting=app.repository_setting)[1]


def pinned_revision(config: Config, rev: str, command: list[str]) -> app_revision.Pinned:
    """What a request naming `rev` and no checkout of its own reads: the only app's
    repository at origin's ref of that name, never its local branches."""
    try:
        app = infra.default_app(config)
    except infra.UnboundApp as error:
        raise FixtureError(str(error)) from error
    return app_revision.pin(
        default_repository(config),
        rev,
        setting=app.repository_setting,
        command=shlex.join(command),
    )


def fixture_row(config: Config, fixture_id: str):
    with Database(config.database_path).transaction() as connection:
        return connection.execute("SELECT * FROM fixture WHERE id=?", (fixture_id,)).fetchone()


def bound(config: Config, *, fixture_id: str | None = None, deployment=None) -> Config:
    """The config bound to the stores the deployment, or else the fixture, records.

    Every database effect binds here, at the effect, so it reaches the row's recorded store
    whatever its caller passed. With neither row, the caller's binding stands.
    """
    if deployment is not None:
        return infra.for_row(config, deployment)
    if fixture_id is not None:
        row = fixture_row(config, fixture_id)
        if row is not None:
            return infra.for_row(config, row)
    return config


def require_same_stores(config: Config, fixture, deployment) -> None:
    """A PostgreSQL template clones only within its own server, and a snapshot restores into the
    Qdrant it was taken for: a fixture attaches only to a deployment on its stores."""
    for kind in ("postgres", "qdrant"):
        fixture_store = infra.canonical_store(config, fixture, kind)
        deployment_store = infra.canonical_store(config, deployment, kind)
        if fixture_store and deployment_store and fixture_store != deployment_store:
            raise FixtureError(
                f"fixture {fixture.id} is on {kind} store {fixture_store!r} but deployment "
                f"{deployment.instance} is on {deployment_store!r}; choose a fixture on "
                f"{deployment_store!r} or build one there"
            )


# Setup builds inputs before any deployment exists (e.g. acquiring a pinned
# external corpus), so it gets its own bound instead of the prepare budget.
SETUP_TIMEOUT_MINUTES = 60
VERIFY_TIMEOUT_MINUTES = 60
PREPARE_TIMEOUT_MINUTES = 90


def read_fixture_recipe(
    fixture,
    source,
    revision,
    config,
    *,
    timeout_keys=("setup_s", "prepare_s", "verify_s"),
    require_metadata=True,
    stderr_sink=None,
):
    """Read frozen evidence, with timeout compatibility for pre-contract fixtures.

    The opaque recipe remains frozen even when the target supplies missing budgets.
    No checkout at the fixture's historical source revision is needed for attach.
    """
    artifacts = Path(fixture.artifacts_dir)

    def read_object(name):
        try:
            value = json.loads((artifacts / name).read_text())
            return value if isinstance(value, dict) else None
        except (OSError, ValueError):
            return None

    frozen = read_object("contract-recipe.json") or {}
    receipt = read_object("receipt.json") or {}
    # Old fixtures have recipe.json rather than a contract envelope. Never replace
    # those app-owned inputs with the recipe at the target revision.
    recipe = read_object("recipe.json")
    if recipe is None:
        recipe = frozen.get("recipe", receipt.get("recipe"))
    state_file = frozen.get("state_file") or receipt.get("state_file")
    frozen_timeouts = frozen.get("timeouts")
    if not isinstance(frozen_timeouts, dict):
        frozen_timeouts = {}

    def valid(value):
        return type(value) is int and value > 0

    target = {}
    if any(not valid(frozen_timeouts.get(key)) for key in timeout_keys) or (
        require_metadata and (recipe is None or not state_file)
    ):
        try:
            with at_revision(
                source, revision, config.state_dir, config, stderr_sink=stderr_sink
            ) as adapter:
                target = adapter.fixture_recipe(fixture.corpus).raw
        except AppContractError:
            # AdapterUnknown's observer records the reason/repro. A missing budget
            # is compatible with old fixtures and uses cobox's bounded defaults.
            pass
    defaults = {
        "setup_s": SETUP_TIMEOUT_MINUTES * 60,
        "prepare_s": PREPARE_TIMEOUT_MINUTES * 60,
        "verify_s": VERIFY_TIMEOUT_MINUTES * 60,
    }
    timeouts = {}
    inputs_timeout = frozen_timeouts.get("inputs_s", target.get("timeouts", {}).get("inputs_s"))
    if valid(inputs_timeout):
        timeouts["inputs_s"] = inputs_timeout
    for key in timeout_keys:
        value = frozen_timeouts.get(key)
        if not valid(value):
            value = target.get("timeouts", {}).get(key)
        timeouts[key] = value if valid(value) else defaults[key]
    result = {
        **frozen,
        "recipe": recipe if recipe is not None else target.get("recipe"),
        "state_file": state_file or target.get("state_file"),
        "timeouts": timeouts,
    }
    if require_metadata and (result["recipe"] is None or not result["state_file"]):
        raise FixtureError("fixture frozen recipe or state file unavailable")
    return result


@dataclass(frozen=True, slots=True)
class Fixture:
    id: str
    corpus: str
    identity: str
    source_rev: str | None
    migrations_tree: str | None
    state: str
    product_template_db: str | None
    lash_template_db: str | None
    artifacts_dir: str | None
    built_from_instance: str | None
    created_at: str
    ready_at: str | None
    size_bytes: int | None
    notes: str | None
    provenance: str = "build"
    job_id: str | None = None
    template_databases: dict[str, str] = field(default_factory=dict)
    owner: str | None = None
    owner_url: str | None = None
    inputs: str | None = None
    inputs_summary: str | None = None
    # The app whose source it was built from and the named stores its templates and collections
    # live on (ADR 0023). NULL app and stores were recorded by the single-app form.
    app: str | None = None
    postgres_store: str | None = None
    qdrant_store: str | None = None
    volumes: dict[str, dict[str, Any]] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def _load_fixture_volumes(
    connection: sqlite3.Connection, fixture_id: str | None = None
) -> dict[str, dict[str, dict[str, Any]]]:
    has_table = (
        connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fixture_volume'"
        ).fetchone()
        is not None
    )
    if not has_table:
        return {}
    if fixture_id is not None:
        rows = connection.execute(
            "SELECT * FROM fixture_volume WHERE fixture_id=? ORDER BY volume_name",
            (fixture_id,),
        ).fetchall()
    else:
        rows = connection.execute(
            "SELECT * FROM fixture_volume ORDER BY fixture_id, volume_name"
        ).fetchall()
    grouped: dict[str, dict[str, dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(row["fixture_id"], {})[row["volume_name"]] = dict(row)
    return grouped


def _fixture(row: Any, volumes: dict[str, dict[str, Any]] | None = None) -> Fixture:
    values = dict(row)
    return Fixture(
        app=values.get("app"),
        postgres_store=values.get("postgres_store"),
        qdrant_store=values.get("qdrant_store"),
        inputs=values.get("inputs"),
        inputs_summary=values.get("inputs_summary"),
        owner=values.get("owner"),
        owner_url=values.get("owner_url"),
        id=values["id"],
        corpus=values["corpus"],
        identity=values["identity"],
        source_rev=values["source_rev"],
        migrations_tree=values["migrations_tree"],
        state=values["state"],
        product_template_db=values["product_template_db"],
        lash_template_db=values["lash_template_db"],
        artifacts_dir=values["artifacts_dir"],
        built_from_instance=values["built_from_instance"],
        created_at=values["created_at"],
        ready_at=values["ready_at"],
        size_bytes=values["size_bytes"],
        notes=values["notes"],
        provenance=values["provenance"],
        job_id=values["job_id"],
        template_databases=json.loads(values.get("template_databases", "{}")),
        volumes=dict(volumes) if volumes is not None else {},
    )


def new_fixture_id(config: Config, recipe: str, identity: IngestionIdentity) -> str:
    """Return `[<daemon>-]<recipe>-<identity>-<12 hex>`, cutting the recipe to fit.

    Ids fit a DNS label: lowercase [a-z0-9-], a letter or digit at both ends and at most
    63 characters. The random hex keeps them unique; the other parts are for reading.
    """
    prefix = config.fixture_prefix
    suffix = identity.fixture_suffix
    random = uuid.uuid4().hex[:12]
    room = FIXTURE_ID_MAX_LENGTH - len(prefix) - len(suffix) - len(random) - 2
    name = fixture_label(recipe)[: max(room, 0)].strip("-")
    return prefix + "-".join(part for part in (name, suffix, random) if part)


def template_database_name(identity: str, corpus: str, lane: str, *, config=None) -> str:
    if not re.fullmatch(r"[a-z0-9_-]+", lane):
        raise ValueError("fixture role must form a database identifier")
    safe_identity = re.sub(r"[^a-z0-9_]", "_", identity.lower()).strip("_")
    safe_corpus = re.sub(r"[^a-z0-9_]", "_", corpus.lower()).strip("_")
    if not safe_identity or not safe_corpus:
        raise FixtureError("identity and corpus must produce a PostgreSQL identifier")
    daemon = (config or load_config(create=False)).require_daemon_id()
    prefix = TEMPLATE_PREFIX if daemon == "box" else f"cobox_{daemon}_fx_"
    candidate = f"{prefix}{safe_identity}_{safe_corpus}_{lane}"
    if len(candidate) <= 63:
        return candidate
    digest = hashlib.sha256(candidate.encode()).hexdigest()[:16]
    return candidate[:46] + "_" + digest


def _quote_database(name: str, *, template: bool = False, config=None) -> str:
    if not DATABASE_NAME_RE.fullmatch(name):
        raise FixtureError(f"unsafe database name: {name!r}")
    return '"' + name.replace('"', '""') + '"'


def postgres_sql(sql: str, *, database: str = "postgres", timeout: float = 120, config=None) -> str:
    _quote_database(database)
    argv, env = postgres_psql(
        config,
        database=database,
        interactive=True,
        extra=("-v", "ON_ERROR_STOP=1", "-tA"),
    )
    result = shell.run(
        argv,
        env=env or None,
        input_text=sql,
        timeout=timeout,
    )
    if result.returncode:
        message = result.stderr.strip() or result.stdout.strip() or "psql failed"
        raise FixtureError(redact_error(message, config))
    return result.stdout.strip()


def database_existence(names: Sequence[str], *, config=None, timeout=120) -> set[str]:
    if not names:
        return set()
    for name in names:
        _quote_database(name)
    literals = ", ".join("'" + name.replace("'", "''") + "'" for name in names)
    output = postgres_sql(
        f"SELECT datname FROM pg_database WHERE datname IN ({literals});",
        config=config,
        timeout=timeout,
    )
    return {line.strip() for line in output.splitlines() if line.strip()}


def read_database_stamp(name, *, config=None):
    _quote_database(name)
    try:
        output = postgres_sql(
            "SELECT COALESCE(shobj_description(oid,'pg_database'),'') FROM pg_database "
            f"WHERE datname='{name}';",
            config=config,
        )
        return ownership.decode(output, envelope=True)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        return ownership.Stamp(error=str(error))


def database_comment_sql(name, value):
    comment = json.dumps({"cobox": value}, separators=(",", ":")).replace("'", "''")
    return f"COMMENT ON DATABASE {_quote_database(name)} IS '{comment}';"


def stamp_database(name, value, *, config=None, timeout=120, previous=None):
    _quote_database(name)
    # A service can write its first mark between the read and write in this statement.
    # That window is accepted because cobox only stamps databases it created or adopts.
    # Parsing is separate from the read so arbitrary human comments remain stampable.
    lock = " FOR UPDATE" if previous is not None else ""
    sql = (
        "DO $cobox_stamp$ DECLARE comment_text text; actual jsonb; BEGIN "
        "SELECT description INTO comment_text FROM pg_shdescription "
        f"WHERE objoid=(SELECT oid FROM pg_database WHERE datname='{name}') "
        f"AND classoid='pg_database'::regclass{lock}; "
        "BEGIN actual := comment_text::jsonb; "
        "EXCEPTION WHEN invalid_text_representation THEN actual := NULL; END; "
        "IF jsonb_typeof(actual) = 'object' AND actual ? 'service' THEN "
        "RAISE EXCEPTION 'database carries a service mark'; END IF; "
    )
    if previous is not None:
        accepted = [json.dumps(stamp).replace("'", "''") for stamp in (previous, value)]
        sql += (
            "actual := actual->'cobox'; "
            f"IF actual IS NULL OR NOT (actual @> '{accepted[0]}'::jsonb OR "
            f"actual @> '{accepted[1]}'::jsonb) THEN "
            "RAISE EXCEPTION 'database ownership changed'; END IF; "
        )
    sql += database_comment_sql(name, value) + " END $cobox_stamp$;"
    try:
        postgres_sql(sql, config=config, timeout=timeout)
    except FixtureError as error:
        if "database carries a service mark" in str(error):
            raise ownership.NotOwned(
                f"refusing to stamp database {name}: carries a service mark; "
                "next: leave it to that service"
            ) from error
        raise


def check_database(
    name, *, config=None, fixture_id=None, deployment=None, verb="drop", ledger=None
):
    config = config or load_config(create=False)
    config = bound(config, fixture_id=fixture_id, deployment=deployment)
    daemon = ownership.lock_identity(config)
    if ledger is None:
        ledger = Ledger(Database(config.database_path), config=config)
    if deployment is not None and fixture_id is None:
        return ownership.check_deployment(
            read_database_stamp(name, config=config),
            config,
            deployment,
            verb,
            f"database {name}",
            tool="psql",
            ledger=ledger,
        )
    expected = {"daemon": daemon}
    expected.update(
        {"fixture": fixture_id}
        if fixture_id
        else {"deployment": deployment.uid if deployment else None}
    )
    ownership.check(
        read_database_stamp(name, config=config),
        expected,
        verb,
        f"database {name}",
        instance=deployment.instance if deployment else None,
        tool="psql",
        ledger=ledger,
    )


def _fixture_for_templates(names, config, fixture_id=None):
    if fixture_id:
        return fixture_id
    with Database(config.database_path).transaction() as connection:
        rows = connection.execute(
            "SELECT f.id, d.value FROM fixture f, json_each(f.template_databases) d"
        ).fetchall()
    matches = {row["id"] for row in rows if row["value"] in names}
    if len(matches) != 1:
        raise ownership.NotOwned("refusing template effect: no unique fixture identity")
    return matches.pop()


def _check_template_borrows(config, fixture_id):
    with Database(config.database_path).transaction() as connection:
        FixtureRegistry.check_borrows(connection, fixture_id)


def _stream_database_copy(source, target, *, config=None):
    _quote_database(source)
    _quote_database(target)
    config = config or load_config(create=False)
    fixture_id = _fixture_for_templates([target], config)
    config = bound(config, fixture_id=fixture_id)
    check_database(target, config=config, fixture_id=fixture_id, verb="restore")
    _quote_database(source)
    _quote_database(target, template=True, config=config)
    infra_settings = settings(config)
    process_env = None
    if infra_settings.postgres_url:
        source_url, pg_env = split_postgres_url(infra_settings.postgres_url, database=source)
        target_url, _ = split_postgres_url(infra_settings.postgres_url, database=target)
        process_env = {**os.environ, **pg_env} if pg_env else None
        user_arg = infra_settings.postgres_user or ""
        script = """
fifo="/tmp/cobox-capture-$$"
mkfifo "$fifo"
dump_pid= restore_pid=
cleanup() {
  test -z "$dump_pid" || kill "$dump_pid" 2>/dev/null || true
  test -z "$restore_pid" || kill "$restore_pid" 2>/dev/null || true
  rm -f "$fifo"
}
trap cleanup EXIT
trap 'exit 143' HUP INT TERM
export PGAPPNAME="cobox-capture-$4"
if [ -n "$3" ]; then
  pg_dump -U "$3" --format=custom --no-owner --no-acl --dbname="$1" >"$fifo" &
  dump_pid=$!
  pg_restore -U "$3" --exit-on-error --no-owner --no-acl --dbname="$2" <"$fifo" &
  restore_pid=$!
else
  pg_dump --format=custom --no-owner --no-acl --dbname="$1" >"$fifo" &
  dump_pid=$!
  pg_restore --exit-on-error --no-owner --no-acl --dbname="$2" <"$fifo" &
  restore_pid=$!
fi
restore_status=0
wait "$restore_pid" || restore_status=$?
restore_pid=
dump_status=0
wait "$dump_pid" || dump_status=$?
dump_pid=
test "$dump_status" -eq 0 && test "$restore_status" -eq 0
"""
        command = [
            "timeout",
            "-k",
            "10s",
            "7140s",
            "sh",
            "-ec",
            script,
            "cobox-capture",
            source_url,
            target_url,
            user_arg,
            target,
        ]
    else:
        # The server owns both ends; a FIFO keeps dump failures visible without buffering a corpus.
        script = """
fifo="/tmp/cobox-capture-$$"
mkfifo "$fifo"
dump_pid= restore_pid=
cleanup() {
  test -z "$dump_pid" || kill "$dump_pid" 2>/dev/null || true
  test -z "$restore_pid" || kill "$restore_pid" 2>/dev/null || true
  rm -f "$fifo"
}
trap cleanup EXIT
trap 'exit 143' HUP INT TERM
export PGAPPNAME="cobox-capture-$2"
pg_dump -U "$3" --format=custom --no-owner --no-acl --dbname="$1" >"$fifo" &
dump_pid=$!
pg_restore -U "$3" --exit-on-error --no-owner --no-acl --dbname="$2" <"$fifo" &
restore_pid=$!
restore_status=0
wait "$restore_pid" || restore_status=$?
restore_pid=
dump_status=0
wait "$dump_pid" || dump_status=$?
dump_pid=
test "$dump_status" -eq 0 && test "$restore_status" -eq 0
"""
        command = [
            *postgres_exec(config, interactive=True),
            "timeout",
            "-k",
            "10s",
            "7140s",
            "sh",
            "-ec",
            script,
            "cobox-capture",
            source,
            target,
            infra_settings.require("postgres_user"),
        ]
    process = subprocess.Popen(
        shell.kubectl_argv(command),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=process_env,
        text=True,
    )
    try:
        stdout, stderr = process.communicate(timeout=7200)
    except BaseException:
        process.terminate()
        try:
            process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
        with suppress(RuntimeError, ValueError):
            _terminate_capture_connections(target, config=config)
        raise
    if process.returncode:
        _terminate_capture_connections(target, config=config)
        message = stderr.strip() or stdout.strip() or "database capture failed"
        raise FixtureError(redact_error(message, config))


def _terminate_capture_connections(target, *, config=None):
    _quote_database(target)
    config = config or load_config(create=False)
    fixture_id = _fixture_for_templates([target], config)
    config = bound(config, fixture_id=fixture_id)
    check_database(target, config=config, fixture_id=fixture_id, verb="terminate connections to")
    _quote_database(target, template=True, config=config)
    postgres_sql(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        f"WHERE application_name='cobox-capture-{target}' AND datname='{target}' "
        "AND pid<>pg_backend_pid();",
        config=config,
    )


def database_sizes(names, *, config=None):
    if not names:
        return {"database_sizes": {}, "size_bytes": 0}
    for name in names:
        _quote_database(name)
    literals = ",".join(f"'{name}'" for name in names)
    output = postgres_sql(
        "SELECT datname || '|' || pg_database_size(datname) FROM pg_database "
        f"WHERE datname IN ({literals});",
        config=config,
    )
    sizes = {}
    for line in output.splitlines():
        name, separator, size = line.partition("|")
        if separator and size.isdigit():
            sizes[name] = int(size)
    if set(sizes) != set(names):
        raise FixtureError("template size query did not return every recorded database")
    return {"database_sizes": sizes, "size_bytes": sum(sizes.values())}


@attempts.timed_step
def capture_fixture_databases(
    databases, templates, *, config=None, on_reserved=None, fixture_id=None
):
    _matching_roles(databases, templates)
    config = config or load_config(create=False)
    fixture_id = _fixture_for_templates(list(templates.values()), config, fixture_id)
    # The fixture records the captured deployment's stores, so both ends share one server.
    config = bound(config, fixture_id=fixture_id)
    daemon = ownership.lock_identity(config)
    _matching_roles(databases, templates)
    for name in templates.values():
        _quote_database(name, template=True, config=config)
    if database_existence(list(templates.values()), config=config):
        raise FixtureError("refusing to replace existing template databases")
    if on_reserved is not None:
        on_reserved()
    source_size = database_sizes(list(databases.values()), config=config)["size_bytes"]
    if settings(config).postgres_url:
        try:
            data_dir = postgres_sql("SHOW data_directory;", config=config, timeout=30).strip()
        except FixtureError as error:
            raise FixtureError(
                "could not measure Postgres volume free space via SHOW data_directory "
                f"({error}); next: use a role with pg_read_all_settings/superuser privileges "
                "or configure a container/Kubernetes PostgreSQL store"
            ) from error
        if not data_dir or not Path(data_dir).is_dir():
            raise FixtureError(
                f"could not measure Postgres volume free space: data_directory {data_dir!r} "
                "is not accessible on this host; next: run capture on the PostgreSQL host "
                "or configure a container/Kubernetes PostgreSQL store"
            )
        if shutil.disk_usage(data_dir).free < source_size * 1.5:
            raise FixtureError("Postgres volume lacks capture space plus 50% margin")
    else:
        free = shell.run(
            [
                *postgres_exec(config),
                "sh",
                "-ec",
                "df -PB1 \"$PGDATA\" | tail -n 1 | awk '{print $4}'",
            ],
            timeout=30,
        )
        if free.returncode or not free.stdout.strip().isdigit():
            raise FixtureError("could not measure Postgres volume free space")
        if int(free.stdout.strip()) < source_size * 1.5:
            raise FixtureError("Postgres volume lacks capture space plus 50% margin")
    created = []
    try:
        for role, source in databases.items():
            target = templates[role]
            postgres_sql(
                f"CREATE DATABASE {_quote_database(target, template=True, config=config)};\n"
                + database_comment_sql(target, {"daemon": daemon, "fixture": fixture_id}),
                config=config,
            )
            created.append(target)
            _stream_database_copy(source, target, config=config)
            postgres_sql(
                f"ALTER DATABASE {_quote_database(target, template=True, config=config)}"
                " IS_TEMPLATE true;",
                config=config,
            )
        return database_sizes(created, config=config)
    except BaseException:
        drop_template_databases(created, config=config, fixture_id=fixture_id)
        raise


def _matching_roles(databases, templates):
    if not databases:
        raise FixtureError(
            "app declares no PostgreSQL databases; "
            "next: declare databases in describe or deploy without --fixture/--recipe"
        )
    if set(databases) != set(templates):
        raise FixtureError("deployment and fixture database roles differ")
    for name in [*databases.values(), *templates.values()]:
        _quote_database(name)


@attempts.timed_step
def clone_fixture_databases(databases, templates, *, config=None, on_created=None, deployment=None):
    from cobox.core.daemon_leases import require_accepted

    _matching_roles(databases, templates)
    config = config or load_config(create=False)
    config = bound(config, deployment=deployment)
    require_accepted(config)
    stamp = ownership.deployment_stamp(ownership.lock_identity(config), deployment)
    for name in templates.values():
        _quote_database(name, template=True, config=config)
    if database_existence(list(databases.values()), config=config):
        raise FixtureError("refusing to replace existing databases")
    created = []
    try:
        for role, target in databases.items():
            postgres_sql(
                f"CREATE DATABASE {_quote_database(target)} TEMPLATE "
                f"{_quote_database(templates[role], template=True, config=config)}"
                " STRATEGY FILE_COPY;\n" + database_comment_sql(target, stamp),
                timeout=600,
                config=config,
            )
            created.append(target)
            if on_created:
                on_created(target)
    except BaseException:
        drop_clone_databases(created, config=config, deployment=deployment)
        raise


# Copying an app's own stores in or out of a fixture; starting value, not measured.
APP_STORES_TIMEOUT = 3600


@attempts.timed_step
def freeze_databases(
    namespace,
    databases,
    templates,
    replicas_path=None,
    *,
    config=None,
    on_reserved=None,
    fixture_id=None,
    deployment=None,
    verify_clean_exit=False,
):
    _matching_roles(databases, templates)
    config = config or load_config(create=False)
    daemon = ownership.lock_identity(config)
    fixture_id = _fixture_for_templates(list(templates.values()), config, fixture_id)
    if deployment is None:
        ledger = Ledger(Database(config.database_path), config=config)
        deployment = next(
            (
                ledger.get_deployment(row["instance"])
                for row in ledger.list_deployments()
                if row["namespace"] == namespace
            ),
            None,
        )
    if deployment is None:
        raise ownership.NotOwned(f"refusing to freeze namespace {namespace}: no deployment anchor")
    config = bound(config, deployment=deployment)
    ownership.preflight(
        config, deployment, "freeze", ledger=Ledger(Database(config.database_path), config=config)
    )
    _matching_roles(databases, templates)
    for name in templates.values():
        _quote_database(name, template=True, config=config)
    if database_existence(list(templates.values()), config=config):
        raise FixtureError("refusing existing template databases")
    if on_reserved is not None:
        on_reserved()
    stack = runtimes.for_deployment(deployment)
    try:
        stack.freeze(config, deployment, namespace, replicas_path)
        if verify_clean_exit:
            stack.verify_clean_stop(config, deployment, namespace)
    except runtimes.StackError as error:
        raise FixtureError(str(error)) from error
    sources = ",".join(f"'{name}'" for name in databases.values())
    postgres_sql(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        f"WHERE datname IN ({sources}) AND pid<>pg_backend_pid();",
        config=config,
    )
    created = []
    try:
        for role, name in templates.items():
            postgres_sql(
                f"CREATE DATABASE {_quote_database(name, template=True, config=config)} "
                f"TEMPLATE {_quote_database(databases[role])}"
                " STRATEGY FILE_COPY;\n"
                + database_comment_sql(name, {"daemon": daemon, "fixture": fixture_id}),
                timeout=600,
                config=config,
            )
            created.append(name)
            postgres_sql(
                f"ALTER DATABASE {_quote_database(name, template=True, config=config)}"
                " IS_TEMPLATE true;",
                config=config,
            )
        return database_sizes(created, config=config)
    except BaseException:
        drop_template_databases(created, config=config, fixture_id=fixture_id)
        raise


@contextmanager
def fixture_removal_lock(config, fixture_id):
    """Serialize cleanup commands without using the ledger's shared writer lock."""
    if fixture_id in _removal_locks.get():
        yield
        return
    locks = config.state_dir / "fixture-removal-locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / hashlib.sha256(fixture_id.encode()).hexdigest()).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise FixtureError(
                f"fixture {fixture_id} removal already running; retry when it finishes"
            ) from error
        token = _removal_locks.set(_removal_locks.get() | {fixture_id})
        try:
            yield
        finally:
            _removal_locks.reset(token)


@contextmanager
def removing_templates(config, fixture_id):
    with fixture_removal_lock(config, fixture_id), _removing_templates(config, fixture_id):
        yield


@contextmanager
def _removing_templates(config, fixture_id):
    """Exclude borrowers with a durable state claim, without holding a writer during I/O."""
    if fixture_id in _template_ownership.get():
        yield
        return
    database = Database(config.database_path)
    daemon = ownership.lock_identity(config, database)
    with database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute("SELECT * FROM fixture WHERE id=?", (fixture_id,)).fetchone()
        if row is None or row["owner"] != daemon or row["owner_url"]:
            raise ownership.NotOwned(
                f"refusing template removal: fixture {fixture_id} is not owned by daemon {daemon}"
            )
        FixtureRegistry.check_borrows(connection, fixture_id)
        state = row["state"]
        # The state encodes where a standalone template cleanup must return after a crash.
        previous = state.removeprefix("removing-templates:")
        removing = state if state == "removing" else "removing-templates:" + previous
        connection.execute("UPDATE fixture SET state=? WHERE id=?", (removing, fixture_id))
    token = _template_ownership.set(_template_ownership.get() | {fixture_id})
    try:
        yield
        if removing != "removing":
            with database.transaction() as connection:
                connection.execute(
                    "UPDATE fixture SET state=? WHERE id=? AND state=?",
                    (previous, fixture_id, removing),
                )
    finally:
        _template_ownership.reset(token)


def drop_template_databases(names: Sequence[str], *, config=None, fixture_id=None) -> None:
    config = config or load_config(create=False)
    ownership.lock_identity(config)
    for name in names:
        _quote_database(name)
    if not names:
        return
    fixture_id = _fixture_for_templates(names, config, fixture_id)
    try:
        config = bound(config, fixture_id=fixture_id)
        with removing_templates(config, fixture_id):
            _drop_template_databases(names, config=config, fixture_id=fixture_id)
    except ownership.NotOwned as error:
        Ledger(Database(config.database_path), config=config).append_event(
            "ownership.refused", fixture_id, str(error)
        )
        raise


def _effect_database_existence(names, config, *, ledger=None, deployment=None):
    try:
        return database_existence(names, config=config)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        ownership.check(
            ownership.Stamp(error=str(error)),
            {"daemon": ownership.lock_identity(config)},
            "drop",
            "databases " + ",".join(names),
            instance=deployment.instance if deployment else None,
            tool="psql",
            ledger=ledger,
        )


def _drop_template_databases(names: Sequence[str], *, config, fixture_id=None) -> None:
    for name in names:
        _quote_database(name)
    fixture_id = _fixture_for_templates(names, config, fixture_id)
    config = bound(config, fixture_id=fixture_id)
    existing = _effect_database_existence(names, config)
    if not existing:
        return
    _check_template_borrows(config, fixture_id)
    for name in existing:
        check_database(name, config=config, fixture_id=fixture_id)
    statements = []
    for name in existing:
        quoted = _quote_database(name)
        statements += [
            f"ALTER DATABASE {quoted} IS_TEMPLATE false;",
            f"DROP DATABASE IF EXISTS {quoted} WITH (FORCE);",
        ]
    postgres_sql("\n".join(statements) + "\n", timeout=600, config=config)


def drop_clone_databases(
    names: Sequence[str], *, config=None, deployment=None, ledger=None
) -> None:
    config = config or load_config(create=False)
    ownership.lock_identity(config)
    if not names:
        return
    config = bound(config, deployment=deployment)
    existing = _effect_database_existence(names, config, ledger=ledger, deployment=deployment)
    for name in existing:
        check_database(name, config=config, deployment=deployment, ledger=ledger)
    if existing:
        postgres_sql(
            "\n".join(f"DROP DATABASE IF EXISTS {_quote_database(name)};" for name in existing),
            timeout=600,
            config=config,
        )


def binding_for(config: Config, app_name: str | None) -> dict[str, str | None] | None:
    """What a new fixture of this app records, and what a reusable one must match: the app and
    its stores. The single-app form has one app and one store of each kind, so it records
    and matches nothing more than recipe and inputs, as before app entries."""
    if not config.has_apps:
        try:
            infra.app_entry(config, app_name)
        except infra.UnboundApp as error:
            raise FixtureError(str(error)) from error
    if not config.apps:
        return None
    try:
        entry = infra.app_entry(config, app_name)
    except infra.UnboundApp as error:
        raise FixtureError(str(error)) from error
    return {"app": app_name, **infra.store_names(entry)}


def matching(binding) -> dict[str, Any]:
    """Registry keyword arguments for a binding; the single-app form passes none."""
    return {} if binding is None else {"binding": binding}


def deployment_binding(config: Config, deployment) -> dict[str, str | None] | None:
    """A capture's binding: the stores and app of the deployment it copies."""
    if not config.apps:
        return None
    # A NULL column is the default store the data is on now; the fixture records its real name.
    # An app that bound no store of a kind records none.
    return {
        "app": deployment.app,
        "postgres_store": infra.canonical_store(config, deployment, "postgres") or infra.NO_STORE,
        "qdrant_store": infra.canonical_store(config, deployment, "qdrant") or infra.NO_STORE,
    }


def _binding_sql(binding, config) -> tuple[str, tuple]:
    """A fixture matches a binding on its stores, and on its app unless it recorded none.

    A NULL store column, written by the single-app form, is the kind's current default store;
    a fixture recorded without an app predates app records and leaves recipe, inputs and stores
    to gate it."""
    if binding is None:
        return "", ()
    config = config or load_config(create=False)
    clause = " AND (app IS NULL OR ? IS NULL OR app=?)"
    parameters: list = [binding.get("app"), binding.get("app")]
    for kind in ("postgres", "qdrant"):
        name = infra.canonical_store(config, binding, kind)
        default = config.default_store(kind)
        clause += f" AND ({kind}_store=? OR ({kind}_store IS NULL AND ?))"
        parameters += [
            name or "",
            int(name is not None and default is not None and default.name == name),
        ]
    return clause, tuple(parameters)


class FixtureRegistry:
    def __init__(self, database: Database, config=None):
        self.database = database
        self.config = config

    def list(self) -> list[Fixture]:
        with self.database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT * FROM fixture
                ORDER BY CASE state WHEN 'ready' THEN 0 WHEN 'building' THEN 1 ELSE 2 END,
                         created_at DESC
                """
            ).fetchall()
            volumes = _load_fixture_volumes(connection)
        return [_fixture(row, volumes.get(row["id"])) for row in rows]

    def get(self, fixture_id: str) -> Fixture:
        with self.database.transaction() as connection:
            row = connection.execute("SELECT * FROM fixture WHERE id=?", (fixture_id,)).fetchone()
            volumes = _load_fixture_volumes(connection, fixture_id) if row else {}
        if not row and self.config and self.config.fixture_owner_url:
            return self.fetch_owned(fixture_id)
        if not row:
            raise FixtureError(f"fixture {fixture_id!r} does not exist")
        return _fixture(row, volumes.get(fixture_id))

    @staticmethod
    def check_borrows(connection, fixture_id):
        row = connection.execute(
            "SELECT borrower,expires_at FROM fixture_borrow WHERE fixture_id=? AND expires_at>? "
            "ORDER BY expires_at DESC LIMIT 1",
            (fixture_id, timestamp()),
        ).fetchone()
        if row:
            raise FixtureError(
                f"fixture {fixture_id} is being attached by daemon {row['borrower']} "
                f"until {row['expires_at']}; retry after"
            )

    def borrow(self, fixture_id, borrower, ttl_s=BORROW_TTL_SECONDS):
        config = self.config or load_config(create=False)
        daemon = ownership.lock_identity(config, self.database)
        if not (borrower == "box" or re.fullmatch(r"[a-z][a-z0-9]{3}", borrower)):
            raise FixtureError("borrower must be a daemon id")
        if type(ttl_s) is not int or not 1 <= ttl_s <= 86400:
            raise FixtureError("ttl_s must be between 1 and 86400 seconds")
        now = utc_now()
        borrow_id = uuid.uuid4().hex
        expires_at = timestamp(now + timedelta(seconds=ttl_s))
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT * FROM fixture WHERE id=?", (fixture_id,)).fetchone()
            if row is None:
                raise KeyError(f"fixture {fixture_id} does not exist")
            if row["state"] != "ready" or row["owner"] != daemon or row["owner_url"]:
                raise FixtureError(
                    f"fixture {fixture_id} is {row['state']} or is not owned by daemon {daemon}"
                )
            connection.execute(
                "INSERT INTO fixture_borrow VALUES (?,?,?,?,?)",
                (borrow_id, fixture_id, borrower, timestamp(now), expires_at),
            )
            volumes = _load_fixture_volumes(connection, fixture_id)
            fixture = _fixture(row, volumes.get(fixture_id)).as_dict()
        return {
            "id": borrow_id,
            "expires_at": expires_at,
            "fixture": fixture,
            "receipts": [
                receipt.as_dict() for receipt in ReceiptStore(self.database).list(fixture_id)
            ],
        }

    def release_borrow(self, fixture_id, borrow_id, borrower=None):
        ownership.lock_identity(self.config or load_config(create=False), self.database)
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT borrower FROM fixture_borrow WHERE fixture_id=? AND id=?",
                (fixture_id, borrow_id),
            ).fetchone()
            if row is not None and row["borrower"] != borrower:
                raise FixtureError("borrower id does not match the borrow")
            connection.execute(
                "DELETE FROM fixture_borrow WHERE fixture_id=? AND id=? AND borrower=?",
                (fixture_id, borrow_id, borrower),
            )

    def _owner_request(self, url, method, path, *, fixture_id, owner=None, **kwargs):
        try:
            response = httpx.request(method, url.rstrip("/") + "/api" + path, timeout=30, **kwargs)
        except httpx.HTTPError as error:
            raise FixtureError(
                f"fixture {fixture_id} owner (daemon {owner or 'unknown'}) is unreachable: "
                f"{error}; retry"
            ) from error
        if response.status_code == 404:
            raise FixtureError(
                f"fixture {fixture_id} is gone from its owner (daemon {owner or 'unknown'}); "
                "choose another fixture"
            )
        if response.status_code == 409:
            try:
                body = response.json()
                detail = body.get("detail", body) if isinstance(body, dict) else body
            except ValueError:
                detail = response.text
            raise FixtureError(
                f"fixture {fixture_id} owner (daemon {owner or 'unknown'}) refused: {detail}"
            )
        try:
            response.raise_for_status()
            return response.json()
        except (httpx.HTTPError, ValueError) as error:
            raise FixtureError(
                f"fixture {fixture_id} owner is unreachable: {error}; retry"
            ) from error

    def _record_borrowed(self, fixture, url, receipts):
        config = self.config or load_config(create=False)
        daemon = ownership.lock_identity(config, self.database)
        if not fixture.get("owner") or fixture["owner"] == daemon:
            raise FixtureError("fixture owner must be a different daemon")
        fixture = dict(fixture, owner_url=url, job_id=None)
        # Imported receipts are evidence. A borrower's own verification wins on key conflicts.
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            previous = connection.execute(
                "SELECT owner,owner_url FROM fixture WHERE id=?", (fixture["id"],)
            ).fetchone()
            if previous and (previous["owner"] != fixture["owner"] or previous["owner_url"] != url):
                raise FixtureError("fixture id conflicts with a different owner")
            columns = {row[1] for row in connection.execute("PRAGMA table_info(fixture)")}
            values = {
                key: json.dumps(value) if isinstance(value, dict) else value
                for key, value in fixture.items()
                if key in columns
            }
            connection.execute(
                f"INSERT INTO fixture ({','.join(values)}) "
                f"VALUES ({','.join('?' for _ in values)}) "
                "ON CONFLICT(id) DO UPDATE SET "
                + ",".join(f"{key}=excluded.{key}" for key in values if key != "id"),
                tuple(values.values()),
            )
            for receipt in receipts:
                connection.execute(
                    "INSERT OR IGNORE INTO fixture_receipt(fixture_id,target_migrations_tree,"
                    "target_identity,verified_at,result,details) VALUES (?,?,?,?,?,?)",
                    (
                        fixture["id"],
                        receipt["target_migrations_tree"],
                        receipt["target_identity"],
                        receipt["verified_at"],
                        receipt["result"],
                        json.dumps(receipt["details"]),
                    ),
                )
            borrowed_volumes = fixture.get("volumes")
            if isinstance(borrowed_volumes, dict) and borrowed_volumes:
                has_vol_table = (
                    connection.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fixture_volume'"
                    ).fetchone()
                    is not None
                )
                if has_vol_table:
                    for vol_name, vol in borrowed_volumes.items():
                        if not isinstance(vol, dict):
                            continue
                        connection.execute(
                            "INSERT OR REPLACE INTO fixture_volume("
                            "fixture_id,volume_name,mount_path,cow_root,driver,path,data_path,"
                            "size_bytes,file_count,backend,immutability,warning,zfs_snapshot,"
                            "created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                fixture["id"],
                                vol_name,
                                vol.get("mount_path"),
                                vol["cow_root"],
                                vol["driver"],
                                vol["path"],
                                vol["data_path"],
                                int(vol.get("size_bytes", 0)),
                                int(vol.get("file_count", 0)),
                                vol.get("backend", vol["driver"]),
                                vol.get("immutability", "posix-ro"),
                                vol.get("warning"),
                                vol.get("zfs_snapshot"),
                                vol.get("created_at", timestamp()),
                            ),
                        )
        return self.get(fixture["id"])

    def fetch_owned(self, fixture_id):
        url = self.config.fixture_owner_url
        from urllib.parse import quote

        path = f"/fixtures/{quote(fixture_id, safe='')}"
        fixture = self._owner_request(url, "GET", path, fixture_id=fixture_id)
        if not isinstance(fixture, dict) or not fixture.get("owner"):
            raise FixtureError(
                f"the cobox at {url} does not report fixture owners, so {fixture_id} cannot be "
                "borrowed from it; next: run cobox update for that cobox"
            )
        if fixture.get("state") != "ready":
            raise FixtureError(
                f"fixture {fixture_id} is gone from its owner (daemon {fixture['owner']}); "
                "choose another fixture"
            )
        receipts = self._owner_request(
            url, "GET", path + "/receipts", fixture_id=fixture_id, owner=fixture["owner"]
        )
        return self._record_borrowed(fixture, url, receipts)

    @contextmanager
    def attaching(self, fixture_id):
        fixture = self.get(fixture_id)
        if not fixture.owner_url:
            # Also protect local attaches from concurrent owner removal.
            borrow = self.borrow(
                fixture_id, (self.config or load_config(create=False)).require_daemon_id()
            )
            try:
                yield fixture
            finally:
                self._release_attaching(fixture, borrow["id"])
            return
        from urllib.parse import quote

        path = f"/fixtures/{quote(fixture_id, safe='')}/borrows"
        borrow = self._owner_request(
            fixture.owner_url,
            "POST",
            path,
            fixture_id=fixture_id,
            owner=fixture.owner,
            json={"borrower": ownership.lock_identity(self.config, self.database)},
        )
        try:
            refreshed = self._record_borrowed(
                borrow["fixture"], fixture.owner_url, borrow.get("receipts", [])
            )
            yield refreshed
        finally:
            self._release_attaching(fixture, borrow["id"])

    def _release_attaching(self, fixture, borrow_id):
        import logging
        from urllib.parse import quote

        try:
            borrower = ownership.lock_identity(
                self.config or load_config(create=False), self.database
            )
            if fixture.owner_url:
                self._owner_request(
                    fixture.owner_url,
                    "DELETE",
                    f"/fixtures/{quote(fixture.id, safe='')}/borrows/{borrow_id}",
                    fixture_id=fixture.id,
                    owner=fixture.owner,
                    params={"borrower": borrower},
                )
            else:
                self.release_borrow(fixture.id, borrow_id, borrower)
        except Exception as error:  # noqa: BLE001
            message = f"borrow {borrow_id} release failed; it will expire: {error}"
            logging.getLogger(__name__).warning(message)
            try:
                Ledger(self.database, config=self.config).append_event(
                    "fixture.borrow_release_failed", fixture.id, message
                )
            except Exception:  # noqa: BLE001
                logging.getLogger(__name__).exception("could not record borrow release failure")

    def remove_borrowed(self, fixture_id):
        ownership.lock_identity(self.config or load_config(create=False), self.database)
        fixture = self.get(fixture_id)
        if not fixture.owner_url:
            raise FixtureError("fixture is not borrowed")
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            if self.referencing_deployments(fixture_id):
                raise FixtureError(f"fixture {fixture_id} is referenced by local deployments")
            connection.execute("DELETE FROM fixture_receipt WHERE fixture_id=?", (fixture_id,))
            if (
                connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fixture_volume'"
                ).fetchone()
                is not None
            ):
                connection.execute("DELETE FROM fixture_volume WHERE fixture_id=?", (fixture_id,))
            connection.execute(
                "DELETE FROM fixture WHERE id=? AND owner_url IS NOT NULL", (fixture_id,)
            )
        return Fixture(
            **(
                fixture.as_dict()
                | {"notes": "removed local borrowed record and receipts only; owner resources kept"}
            )
        )

    def ready_for_recipe(
        self, recipe: str, *, manual_corpus: bool = False, binding=None
    ) -> list[Fixture]:
        clause, parameters = _binding_sql(binding, self.config)
        with self.database.transaction() as connection:
            rows = connection.execute(
                "SELECT * FROM fixture WHERE corpus=? AND owner_url IS NULL AND state='ready' "
                f"AND (? = 0 OR provenance='capture'){clause} "
                "ORDER BY ready_at DESC, rowid DESC",
                (recipe, manual_corpus, *parameters),
            ).fetchall()
            volumes = _load_fixture_volumes(connection)
        return [_fixture(row, volumes.get(row["id"])) for row in rows]

    def latest_successful(self, recipe: str, *, binding=None) -> Fixture | None:
        clause, parameters = _binding_sql(binding, self.config)
        with self.database.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM fixture WHERE corpus=? AND owner_url IS NULL "
                f"AND ready_at IS NOT NULL{clause} "
                "ORDER BY ready_at DESC, rowid DESC LIMIT 1",
                (recipe, *parameters),
            ).fetchone()
            volumes = _load_fixture_volumes(connection, row["id"]) if row else {}
        return _fixture(row, volumes.get(row["id"])) if row else None

    def newest_ready(
        self,
        corpus: str,
        provenance: str,
        inputs: str | None = None,
        *,
        identity: str | None = None,
        revision: str | None = None,
        binding=None,
    ) -> Fixture | None:
        clause, parameters = _binding_sql(binding, self.config)
        with self.database.transaction() as connection:
            row = connection.execute(
                f"""SELECT * FROM fixture WHERE corpus=? AND owner_url IS NULL
                   AND provenance=? AND state='ready'
                   AND (? IS NULL OR inputs=?)
                   AND (? IS NULL OR identity=?) AND (? IS NULL OR source_rev=?){clause}
                   ORDER BY ready_at DESC, rowid DESC LIMIT 1""",
                (
                    corpus,
                    provenance,
                    inputs,
                    inputs,
                    identity,
                    identity,
                    revision,
                    revision,
                    *parameters,
                ),
            ).fetchone()
            volumes = _load_fixture_volumes(connection, row["id"]) if row else {}
        return _fixture(row, volumes.get(row["id"])) if row else None

    def pending(
        self,
        corpus: str,
        provenance: str,
        inputs: str | None = None,
        *,
        identity: str | None = None,
        revision: str | None = None,
        binding=None,
    ) -> Fixture | None:
        clause, parameters = _binding_sql(binding, self.config)
        with self.database.transaction() as connection:
            row = connection.execute(
                f"""SELECT * FROM fixture WHERE corpus=? AND provenance=? AND state='building'
                   AND (? IS NULL OR inputs=?)
                   AND (? IS NULL OR identity=?) AND (? IS NULL OR source_rev=?){clause}
                   LIMIT 1""",
                (
                    corpus,
                    provenance,
                    inputs,
                    inputs,
                    identity,
                    identity,
                    revision,
                    revision,
                    *parameters,
                ),
            ).fetchone()
            volumes = _load_fixture_volumes(connection, row["id"]) if row else {}
        return _fixture(row, volumes.get(row["id"])) if row else None

    def begin(
        self,
        corpus: str,
        identity: IngestionIdentity,
        artifacts_dir: Path,
        instance: str,
        provenance: str = "build",
        *,
        binding=None,
    ) -> Fixture:
        return self.claim(
            corpus, identity, artifacts_dir, instance, provenance, **matching(binding)
        )[0]

    def claim(
        self,
        corpus: str,
        identity: IngestionIdentity,
        artifacts_dir: Path,
        instance: str,
        provenance: str,
        fixture_id: str | None = None,
        job_id: str | None = None,
        *,
        inputs: str | None = None,
        inputs_summary: str | None = None,
        binding=None,
        app: str | None = None,
    ) -> tuple[Fixture, bool]:
        config = self.config or load_config(create=False)
        daemon = ownership.lock_identity(config, self.database)
        fixture_id = config.qualify_fixture(fixture_id or new_fixture_id(config, corpus, identity))
        now = timestamp()
        clause, parameters = _binding_sql(binding, self.config)
        try:
            with self.database.transaction() as connection:
                connection.execute("BEGIN IMMEDIATE")
                pending = connection.execute(
                    f"""SELECT * FROM fixture WHERE corpus=? AND provenance=? AND state='building'
                       AND (?='capture' OR (identity=? AND (? IS NULL OR source_rev=?)
                            AND inputs=?)){clause}
                       LIMIT 1""",
                    (
                        corpus,
                        provenance,
                        provenance,
                        identity.identity,
                        identity.build_revision,
                        identity.build_revision,
                        inputs,
                        *parameters,
                    ),
                ).fetchone()
                if pending:
                    return _fixture(pending), False
                existing = connection.execute(
                    "SELECT * FROM fixture WHERE id=?", (fixture_id,)
                ).fetchone()
                if existing and existing["owner"] != daemon:
                    raise FixtureError(
                        f"fixture {fixture_id} belongs to daemon {existing['owner']}"
                    )
                if (
                    existing
                    and binding is not None
                    and not infra.same_stores(config, existing, binding)
                ):
                    # Its old templates and collections stay on the stores it records.
                    raise FixtureError(
                        f"fixture {fixture_id} records other stores than this build's; "
                        f"next: cobox fixture rm {fixture_id}, or build under a new id"
                    )
                if existing and (
                    existing["state"].startswith("removing") or existing["state"] == "discarding"
                ):
                    raise FixtureError(
                        f"fixture {fixture_id} is {existing['state']}; "
                        f"run cobox fixture rm {fixture_id}"
                    )
                if existing and (
                    existing["state"] == "building"
                    or (
                        existing["state"] == "ready"
                        and inputs is not None
                        and existing["inputs"] != inputs
                    )
                ):
                    raise FixtureError(
                        f"fixture {fixture_id} already has a different inputs claim; "
                        f"run cobox fixture show {fixture_id} --json"
                    )
                if existing and existing["state"] == "ready":
                    return _fixture(existing), False
                connection.execute(
                    """
                INSERT INTO fixture(
                    id, corpus, identity, source_rev, migrations_tree, state,
                    product_template_db, lash_template_db, artifacts_dir,
                    built_from_instance, created_at, ready_at, size_bytes, notes,
                    provenance, job_id, owner, inputs, inputs_summary,
                    app, postgres_store, qdrant_store
                ) VALUES (?, ?, ?, ?, ?, 'building', ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?, ?, ?, ?,
                          ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    app=excluded.app,
                    postgres_store=excluded.postgres_store,
                    qdrant_store=excluded.qdrant_store,
                    inputs=excluded.inputs,
                    inputs_summary=excluded.inputs_summary,
                    source_rev=excluded.source_rev,
                    migrations_tree=excluded.migrations_tree,
                    state='building',
                    template_databases='{}',
                    product_template_db=excluded.product_template_db,
                    lash_template_db=excluded.lash_template_db,
                    artifacts_dir=excluded.artifacts_dir,
                    built_from_instance=excluded.built_from_instance,
                    created_at=excluded.created_at,
                    ready_at=NULL,
                    size_bytes=NULL,
                    notes=NULL,
                    provenance=excluded.provenance,
                    job_id=excluded.job_id
                """,
                    (
                        fixture_id,
                        corpus,
                        identity.identity,
                        identity.rev,
                        identity.migrations_tree,
                        None,
                        None,
                        str(artifacts_dir),
                        instance,
                        now,
                        provenance,
                        job_id,
                        daemon,
                        inputs,
                        inputs_summary,
                        # Both config forms know the source's app; NULL is a pre-0046 fixture.
                        app if app is not None else (binding or {}).get("app"),
                        (binding or {}).get("postgres_store"),
                        (binding or {}).get("qdrant_store"),
                    ),
                )
        except sqlite3.IntegrityError as error:
            pending = (
                self.pending(
                    corpus,
                    provenance,
                    inputs=inputs,
                    identity=identity.identity,
                    revision=identity.build_revision,
                    **matching(binding),
                )
                if provenance == "build"
                else self.pending(corpus, provenance, **matching(binding))
            )
            if pending:
                return pending, False
            raise FixtureError(f"could not reserve fixture {fixture_id}: {error}") from error
        return self.get(fixture_id), True

    def record_inputs(self, fixture, answer):
        config = self.config or load_config(create=False)
        daemon = ownership.lock_identity(config, self.database)
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fixture SET inputs=?, inputs_summary=? "
                "WHERE id=? AND state='ready' AND inputs IS NULL "
                "AND owner=? AND owner_url IS NULL",
                (answer.inputs, answer.summary, fixture.id, daemon),
            )

    def set_templates(self, fixture_id, roles):
        fixture = self.get(fixture_id)
        templates = {
            role: template_database_name(fixture_id, fixture.corpus, role, config=self.config)
            for role in roles
        }
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fixture SET template_databases=? WHERE id=? AND state='building'",
                (
                    json.dumps(templates),
                    fixture_id,
                ),
            )
        return self.get(fixture_id)

    def set_job(self, fixture_id: str, job_id: str) -> None:
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fixture SET job_id=? WHERE id=? AND state='building'", (job_id, fixture_id)
            )

    def owns_job(self, fixture_id: str, job_id: str) -> bool:
        with self.database.transaction() as connection:
            return (
                connection.execute(
                    "SELECT 1 FROM fixture WHERE id=? AND state='building' AND job_id=?",
                    (fixture_id, job_id),
                ).fetchone()
                is not None
            )

    def ready(
        self,
        fixture_id: str,
        *,
        size_bytes: int,
        notes: str | None = None,
        job_id: str | None = None,
    ) -> Fixture:
        now = timestamp()
        with self.database.transaction() as connection:
            connection.execute(
                """
                UPDATE fixture SET state='ready', ready_at=?, size_bytes=?, notes=?
                WHERE id=? AND state='building' AND (? IS NULL OR job_id=?)
                """,
                (now, size_bytes, notes, fixture_id, job_id, job_id),
            )
            if connection.total_changes != 1:
                raise FixtureError(f"fixture {fixture_id!r} is not building for job {job_id!r}")
        from cobox.core import wake

        wake.signal_database(self.database, "attempts")
        return self.get(fixture_id)

    def failed(self, fixture_id: str, notes: str, *, job_id: str | None = None) -> Fixture:
        with self.database.transaction() as connection:
            changed = connection.execute(
                """UPDATE fixture SET state='failed', notes=? WHERE id=? AND state='building'
                   AND (? IS NULL OR job_id=?)""",
                (notes, fixture_id, job_id, job_id),
            ).rowcount
        if changed:
            from cobox.core import wake

            wake.signal_database(self.database, "attempts")
        return self.get(fixture_id)

    def failed_without_job(self, fixture_id: str, notes: str) -> Fixture:
        with self.database.transaction() as connection:
            changed = connection.execute(
                """UPDATE fixture SET state='failed', notes=?
                   WHERE id=? AND state='building' AND job_id IS NULL""",
                (notes, fixture_id),
            ).rowcount
        if changed:
            from cobox.core import wake

            wake.signal_database(self.database, "attempts")
        return self.get(fixture_id)

    def fail_capture_and_cleanup(
        self, fixture_id: str, job_id: str, note: str, *, config=None
    ) -> bool:
        config = config or self.config or load_config(create=False)
        with fixture_removal_lock(config, fixture_id):
            return self._fail_capture_and_cleanup(fixture_id, job_id, note, config=config)

    def _fail_capture_and_cleanup(self, fixture_id, job_id, note, *, config):
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM fixture WHERE id=? "
                "AND state IN ('building','removing-templates:failed') AND job_id=?",
                (fixture_id, job_id),
            ).fetchone()
            if row is None:
                return False
            fixture = _fixture(row)
            names = list(fixture.template_databases.values())
            cleanup_errors = []
            for name in names:
                owner = connection.execute(
                    "SELECT f.id FROM fixture AS f, json_each(f.template_databases) AS d "
                    "WHERE f.id != ? AND d.value=? LIMIT 1",
                    (fixture_id, name),
                ).fetchone()
                if owner:
                    cleanup_errors.append(f"template {name} also belongs to fixture {owner['id']}")
            self.check_borrows(connection, fixture_id)
            connection.execute(
                "UPDATE fixture SET state='removing-templates:failed' WHERE id=?", (fixture_id,)
            )
        if not cleanup_errors:
            token = _template_ownership.set(_template_ownership.get() | {fixture_id})
            try:
                for name in names:
                    try:
                        _terminate_capture_connections(name, config=config)
                    except Exception as error:  # noqa: BLE001
                        cleanup_errors.append(str(error))
                try:
                    drop_template_databases(names, config=config, fixture_id=fixture_id)
                except Exception as error:  # noqa: BLE001
                    cleanup_errors.append(str(error))
                if cleanup_errors:
                    # Keep the removal claim until cleanup succeeds on a retry.
                    note = f"{note}; template cleanup failed: {'; '.join(cleanup_errors)}"
                    with self.database.transaction() as connection:
                        connection.execute(
                            "UPDATE fixture SET notes=? WHERE id=? AND job_id=?",
                            (note, fixture_id, job_id),
                        )
                    return True
            finally:
                _template_ownership.reset(token)
        elif cleanup_errors:
            note = f"{note}; template cleanup failed: {'; '.join(cleanup_errors)}"
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fixture SET state='failed', notes=? WHERE id=? AND job_id=?",
                (note, fixture_id, job_id),
            )
        return True

    def abandoned_templates(self, fixture: Fixture) -> list[str]:
        if fixture.state not in {"failed", "retired"}:
            raise FixtureError(f"fixture {fixture.id} is not abandoned")
        names = list(fixture.template_databases.values())
        with self.database.transaction() as connection:
            for name in names:
                owner = connection.execute(
                    """SELECT f.id FROM fixture AS f, json_each(f.template_databases) AS d
                       WHERE f.id != ? AND d.value=? LIMIT 1""",
                    (fixture.id, name),
                ).fetchone()
                if owner:
                    raise FixtureError(f"template {name} also belongs to fixture {owner['id']}")
        return names

    def cleanup_claimed_templates(
        self, fixture: Fixture, previous: Fixture | None, *, config=None
    ) -> None:
        if previous is None or previous.state not in {"failed", "retired"}:
            return
        config = config or self.config or load_config(create=False)
        with fixture_removal_lock(config, fixture.id):
            with self.database.transaction() as connection:
                connection.execute("BEGIN IMMEDIATE")
                current = connection.execute(
                    "SELECT job_id FROM fixture WHERE id=? "
                    "AND state IN ('building','removing-templates:building')",
                    (fixture.id,),
                ).fetchone()
                if current is None or current["job_id"] != fixture.job_id:
                    raise FixtureError(f"fixture {fixture.id!r} claim was replaced before cleanup")
                names = self.abandoned_templates(previous)
                self.check_borrows(connection, fixture.id)
                connection.execute(
                    "UPDATE fixture SET template_databases=?,state='removing-templates:building' "
                    "WHERE id=?",
                    (json.dumps(previous.template_databases), fixture.id),
                )
            token = _template_ownership.set(_template_ownership.get() | {fixture.id})
            try:
                drop_template_databases(names, config=config, fixture_id=fixture.id)
            finally:
                _template_ownership.reset(token)
            with self.database.transaction() as connection:
                connection.execute(
                    "UPDATE fixture SET template_databases=?,state='building' "
                    "WHERE id=? AND job_id IS ? AND state='removing-templates:building'",
                    (json.dumps(fixture.template_databases), fixture.id, fixture.job_id),
                )

    def retire(self, fixture_id: str) -> Fixture:
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            self.check_borrows(connection, fixture_id)
            connection.execute(
                """
                UPDATE fixture
                SET state='retired', product_template_db=NULL, lash_template_db=NULL,
                    template_databases='{}',
                    size_bytes=NULL, notes='template databases and artifacts removed'
                WHERE id=?
                """,
                (fixture_id,),
            )
        return self.get(fixture_id)

    def referencing_deployments(self, fixture_id: str) -> list[str]:
        with self.database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT instance FROM deployment
                WHERE fixture_id=? AND state != 'gone'
                ORDER BY instance
                """,
                (fixture_id,),
            ).fetchall()
        return [row["instance"] for row in rows]


class FixtureManager:
    def __init__(
        self,
        config: Config,
        database: Database,
        *,
        hooks: FixtureHangarHooks,
        identity_resolver: IdentityResolver | None = None,
        job_submitter: Callable[..., Job] = submit_job,
        config_provider: Callable[[], Config] | None = None,
    ):
        self.config = config
        self.database = database
        self.registry = FixtureRegistry(database, config=config)
        self.receipts = ReceiptStore(database)
        self.identity_resolver = identity_resolver or IdentityResolver(config.state_dir)
        self.job_submitter = job_submitter
        self.config_provider = config_provider
        self.hooks = hooks

    def _ledger(self) -> Ledger:
        return Ledger(self.database, config=self.config, config_provider=self.config_provider)

    def _fail_build(self, fixture: Fixture, note: str) -> Fixture:
        if fixture.state in {"removing-templates:building", "removing-templates:failed"}:
            return self._recover_template_cleanup(fixture, note)
        if fixture.provenance == "build":
            _cleanup_failed_build_deployment(
                self.config,
                self._ledger(),
                fixture,
                fixture.job_id,
                note,
            )
            return self.registry.get(fixture.id)
        if fixture.job_id is None:
            return self.registry.failed_without_job(fixture.id, note)
        self.registry.fail_capture_and_cleanup(fixture.id, fixture.job_id, note, config=self.config)
        return self.registry.get(fixture.id)

    def _recover_template_cleanup(self, fixture: Fixture, note: str) -> Fixture:
        with fixture_removal_lock(self.config, fixture.id):
            current = self.registry.get(fixture.id)
            if current.state != fixture.state or current.job_id != fixture.job_id:
                return current
            # Keep the durable removal claim through the drop and failure handling.
            token = _template_ownership.set(_template_ownership.get() | {fixture.id})
            try:
                names = self.registry.abandoned_templates(replace(current, state="failed"))
                drop_template_databases(names, config=self.config, fixture_id=fixture.id)
            except Exception as error:  # noqa: BLE001
                with self.database.transaction() as connection:
                    connection.execute(
                        "UPDATE fixture SET notes=? WHERE id=? AND job_id IS ? AND state=?",
                        (
                            f"{note}; template cleanup failed: {error}",
                            fixture.id,
                            fixture.job_id,
                            fixture.state,
                        ),
                    )
                return self.registry.get(fixture.id)
            finally:
                _template_ownership.reset(token)
            with self.database.transaction() as connection:
                connection.execute(
                    "UPDATE fixture SET state='building', notes=? "
                    "WHERE id=? AND job_id IS ? AND state=?",
                    (note, fixture.id, fixture.job_id, fixture.state),
                )
            if current.provenance == "capture":
                return self.registry.failed(fixture.id, note, job_id=fixture.job_id)
            return self._fail_build(self.registry.get(fixture.id), note)

    def reconcile_build_jobs(self) -> None:
        """Resolve terminal builds once, retaining only deployments claimed by their job."""
        ledger = self._ledger()
        with self.database.transaction() as connection:
            rows = connection.execute(
                """SELECT f.* FROM fixture AS f LEFT JOIN job AS j ON j.id=f.job_id
                   WHERE f.state IN ('building', 'removing-templates:building',
                                     'removing-templates:failed')
                     AND (j.state IN ('failed', 'cancelled', 'succeeded')
                          OR (j.id IS NULL AND (f.state != 'building' OR f.created_at <= ?)))""",
                (timestamp(utc_now() - timedelta(seconds=30)),),
            ).fetchall()
        for row in rows:
            fixture = _fixture(row)
            attempt = (str(self.config.state_dir), fixture.id)
            if fixture.state != "building":
                # Retry interrupted template cleanup at most once per interval, not every tick.
                last = _cleanup_attempts.get(attempt)
                if last is not None and time.monotonic() - last < CLEANUP_RETRY_SECONDS:
                    continue
            try:
                job = ledger.get_job(fixture.job_id or "")
                note = f"fixture job {job.id} {job.state}: {job.error or 'worker stopped'}"
            except LedgerError:
                note = "fixture job is missing" if fixture.job_id else "fixture has no queued job"
            try:
                self._fail_build(fixture, note)
            except FixtureError as error:
                # Another caller holds this fixture's removal lock; the next tick retries.
                logger.warning("fixture %s reconciliation deferred: %s", fixture.id, error)
                continue
            if fixture.state != "building":
                _cleanup_attempts[attempt] = time.monotonic()

    def _result(self, fixture: Fixture, *, reused: bool) -> dict[str, Any] | None:
        deadline = time.monotonic() + 30
        try:
            age = (
                datetime.now(UTC)
                - datetime.fromisoformat(fixture.created_at.replace("Z", "+00:00"))
            ).total_seconds()
        except ValueError:
            age = 31
        if age >= 30:
            deadline = time.monotonic()
        while (
            fixture.state == "building" and fixture.job_id is None and time.monotonic() < deadline
        ):
            time.sleep(0.05)
            fixture = self.registry.get(fixture.id)
        if fixture.state == "building" and fixture.job_id is None:
            self._fail_build(fixture, "fixture has no queued job")
            return None
        try:
            job = self._ledger().get_job(fixture.job_id).as_dict() if fixture.job_id else None
        except LedgerError:
            job = None
        while (
            fixture.state == "building"
            and fixture.job_id
            and job is None
            and time.monotonic() < deadline
        ):
            time.sleep(0.05)
            fixture = self.registry.get(fixture.id)
            try:
                job = self._ledger().get_job(fixture.job_id).as_dict() if fixture.job_id else None
            except LedgerError:
                job = None
        if fixture.state == "building" and fixture.job_id and job is None:
            self._fail_build(fixture, "fixture job is missing")
            return None
        if (
            fixture.state == "building"
            and job
            and job["state"] in {"failed", "cancelled", "succeeded"}
        ):
            fixture = self.registry.get(fixture.id)
            if fixture.state == "building":
                self._fail_build(fixture, f"fixture job {job['id']} {job['state']}")
                return None
        return {"fixture": fixture.as_dict(), "job": job, "reused": reused}

    def ensure(
        self,
        *,
        recipe: str,
        revision: str | None,
        source: Path,
        owner: str,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        result = self.hooks.decide_reuse(
            registry=self.registry,
            resolver=self.identity_resolver,
            ledger=self._ledger(),
            config=self.config,
            source=source,
            revision=revision or "HEAD",
            recipe=recipe,
            select_deployment=False,
        )
        return {key: result[key] for key in ("fixture", "fixture_drift", "blockers")} | {
            "reused": True,
            "job": None,
            "dry_run": dry_run,
        }

    def _ready_fixture_fits(
        self,
        adapter,
        candidate: Fixture,
        *,
        recipe: str,
        revision: str,
        source: Path,
        binding,
    ) -> bool:
        """Return True iff a ready fixture passes cobox checks and adapter fixture check."""
        if fixture_blockers(candidate, binding=binding, config=self.config):
            return False
        checks, _indexes = checked_fixture(adapter, candidate)
        if not checks:
            return True
        unavailable = next(
            (blocker for blocker in checks if blocker.get("code") == "fixture_check_unavailable"),
            None,
        )
        if unavailable is not None:
            repro = (unavailable.get("evidence") or {}).get("repro")
            next_cmd = shlex.join(
                [
                    "cobox",
                    "fixture",
                    "build",
                    "--recipe",
                    recipe,
                    "--rev",
                    revision,
                    "--source",
                    str(source),
                    "--fresh",
                ]
            )
            repro_suffix = (
                f"; repro={repro}" if repro and "repro=" not in unavailable["reason"] else ""
            )
            raise FixtureError(
                f"fixture_check_unavailable: {unavailable['reason']}"
                f"{repro_suffix}"
                f"; next: fix fixture check or run {next_cmd}",
                evidence={
                    "code": "fixture_check_unavailable",
                    "reason": unavailable["reason"],
                    "repro": repro,
                    "fixture_id": candidate.id,
                    "next_command": next_cmd,
                },
            )
        return False

    def _require_compatible_pending(self, fixture: Fixture, identity: IngestionIdentity) -> None:
        if fixture.migrations_tree == identity.migrations_tree:
            return
        job_note = f" (job {fixture.job_id})" if fixture.job_id else ""
        next_step = (
            f"wait for job {fixture.job_id} to finish, or run cobox cancel {fixture.job_id} "
            "and retry"
            if fixture.job_id
            else f"wait for fixture {fixture.id} to finish and retry"
        )
        raise FixtureError(
            f"in-flight fixture build {fixture.id}{job_note} has migrations tree "
            f"{fixture.migrations_tree!r}, which differs from target migrations tree "
            f"{identity.migrations_tree!r}; cannot share build; next: {next_step}",
            evidence={
                "code": "pending_build_migrations_mismatch",
                "fixture_id": fixture.id,
                "job_id": fixture.job_id,
                "fixture_migrations_tree": fixture.migrations_tree,
                "target_migrations_tree": identity.migrations_tree,
            },
        )

    @attempts.timed_step
    def schedule_build(
        self,
        *,
        recipe: str,
        revision: str,
        source: Path,
        owner: str,
        instance: str | None = None,
        fresh: bool = False,
        demand: dict | None = None,
        priority: str | None = None,
    ) -> dict[str, Any]:
        if not FIXTURE_NAME_RE.fullmatch(recipe):
            raise FixtureError("recipe name must be lowercase [a-z0-9-]")
        if not source.is_dir():
            raise FixtureError(f"source checkout does not exist: {source}")
        resolved = shell.run(
            [
                "git",
                "-C",
                str(source),
                "rev-parse",
                "--verify",
                "--end-of-options",
                f"{revision}^{{commit}}",
            ],
            timeout=30,
        )
        if not resolved.returncode:
            manifest = read_manifest_at(source, resolved.stdout.strip())
            if not manifest.supports("fixtures"):
                next_cmd = shlex.join(
                    ["cobox", "deploy", "--rev", revision, "--fork", "--source", str(source)]
                )
                raise UnsupportedCapability(manifest.app, "fixtures", next_cmd)
        identity = self.identity_resolver.resolve(revision, source)
        with at_revision(source, identity.rev, self.config.state_dir, self.config) as adapter:
            app_name = adapter.manifest.app
            binding = binding_for(self.config, app_name)
            if self.config.apps and binding.get("postgres_store") == infra.NO_STORE:
                volume_only = False
                try:
                    probe = adapter.describe("probe")
                    if probe.declared_volumes and adapter.manifest.runtime == "kubernetes":
                        raise FixtureError(
                            "CoW volume fixtures (describe.volumes) are not supported on the "
                            "kubernetes runtime; next: set `runtime: host` or `runtime: container` "
                            "in cobox.yaml, or remove `volumes` from describe"
                        )
                    volume_only = bool(probe.declared_volumes) and not probe.databases
                except AppContractError:
                    volume_only = False
                if not volume_only:
                    raise FixtureError(
                        f"app {app_name!r} binds no PostgreSQL store for fixture templates; "
                        f'next: bind postgres = "<store>" in [apps.{app_name}] or deploy without '
                        "--recipe"
                    )
            recipe_definition = adapter.fixture_recipe(recipe)
            try:
                inputs_answer = (
                    None
                    if recipe_definition.manual
                    else resolve_inputs(
                        adapter,
                        recipe,
                        self.config.state_dir,
                        timeout=recipe_definition.timeouts.get("inputs_s", 600),
                    )
                )
            except AppContractError as error:
                raise FixtureError(
                    f"inputs_unavailable: {error}",
                    evidence={
                        "code": "inputs_unavailable",
                        "reason": str(error),
                        "repro": getattr(error, "repro", None),
                        "stderr_tail": getattr(error, "stderr_tail", ""),
                    },
                ) from error
            if not recipe_definition.manual:
                self.reconcile_build_jobs()
                pending = self.registry.pending(
                    recipe,
                    "build",
                    inputs=inputs_answer.inputs,
                    identity=identity.identity,
                    revision=identity.build_revision,
                    **matching(binding),
                )
                if pending:
                    result = self._result(pending, reused=True)
                    if result is not None:
                        current = self.registry.get(result["fixture"]["id"])
                        if current.state == "building":
                            self._require_compatible_pending(current, identity)
                            return result
                        if (
                            not fresh
                            and current.state == "ready"
                            and self._ready_fixture_fits(
                                adapter,
                                current,
                                recipe=recipe,
                                revision=identity.rev,
                                source=source,
                                binding=binding,
                            )
                        ):
                            return result
                if not fresh:
                    existing = self.registry.newest_ready(
                        recipe,
                        "build",
                        inputs=inputs_answer.inputs,
                        identity=identity.identity,
                        revision=identity.build_revision,
                        **matching(binding),
                    )
                    if existing and self._ready_fixture_fits(
                        adapter,
                        existing,
                        recipe=recipe,
                        revision=identity.rev,
                        source=source,
                        binding=binding,
                    ):
                        newest_for_inputs = next(
                            (
                                candidate
                                for candidate in self.registry.ready_for_recipe(
                                    recipe, manual_corpus=False, **matching(binding)
                                )
                                if candidate.inputs == inputs_answer.inputs
                            ),
                            None,
                        )
                        if (
                            newest_for_inputs is None
                            or newest_for_inputs.id == existing.id
                            or self._ready_fixture_fits(
                                adapter,
                                newest_for_inputs,
                                recipe=recipe,
                                revision=identity.rev,
                                source=source,
                                binding=binding,
                            )
                        ):
                            return {"fixture": existing.as_dict(), "job": None, "reused": True}
        if recipe_definition.manual:
            entry = infra.app_entry(self.config, app_name)
            fixture_source = entry.fixture_sources.get(recipe)
            if fixture_source is None:
                table = (
                    f"apps.{entry.name}.fixture_sources.{recipe}"
                    if entry.name
                    else f"fixture_sources.{recipe}"
                )
                raise FixtureError(f"recipe {recipe} needs [{table}] configured before build")
            return self.schedule_capture(
                instance=fixture_source.capture_instance,
                recipe=recipe,
                state_file=fixture_source.state_file,
                owner=owner,
                recipe_source=source,
                fresh=fresh,
            )
        fixture_id = new_fixture_id(self.config, recipe, identity)
        random_length = 10 if self.config.require_daemon_id() == "box" else 7
        build_instance = self.config.qualify_instance(
            instance or f"fx{uuid.uuid4().hex[:random_length]}"
        )
        try:
            existing_deployment = self._ledger().get_deployment(build_instance)
        except LedgerError:
            existing_deployment = None
        if existing_deployment and existing_deployment.state != "gone":
            raise FixtureError(f"build instance {build_instance!r} already exists")
        artifacts = self.config.state_dir / "fixtures" / fixture_id
        job_id = uuid.uuid4().hex
        fixture, claimed = self.registry.claim(
            recipe,
            identity,
            artifacts,
            build_instance,
            "build",
            fixture_id,
            job_id,
            inputs=inputs_answer.inputs,
            inputs_summary=inputs_answer.summary,
            app=app_name,
            **matching(binding),
        )
        if not claimed:
            result = self._result(fixture, reused=True)
            if result is None:
                return self.schedule_build(
                    recipe=recipe,
                    revision=revision,
                    source=source,
                    owner=owner,
                    instance=instance,
                    fresh=fresh,
                )
            current = self.registry.get(result["fixture"]["id"])
            if current.state == "building":
                self._require_compatible_pending(current, identity)
                return result
            if not fresh and current.state == "ready":
                with at_revision(
                    source, identity.rev, self.config.state_dir, self.config
                ) as adapter:
                    if self._ready_fixture_fits(
                        adapter,
                        current,
                        recipe=recipe,
                        revision=identity.rev,
                        source=source,
                        binding=binding,
                    ):
                        return result
            return self.schedule_build(
                recipe=recipe,
                revision=revision,
                source=source,
                owner=owner,
                instance=instance,
                fresh=fresh,
                demand=demand,
                priority=priority,
            )
        artifacts.mkdir(parents=True, exist_ok=True)
        (artifacts / "identity.json").write_text(
            json.dumps(identity.as_dict(), indent=2, sort_keys=True) + "\n"
        )
        (artifacts / "recipe.json").write_text(
            json.dumps(recipe_definition.recipe, indent=2, sort_keys=True) + "\n"
        )
        (artifacts / "contract-recipe.json").write_text(json.dumps(recipe_definition.raw))
        environment = worker_environment()
        extra_job_args: dict[str, Any] = {}
        if demand is not None:
            extra_job_args["demand"] = demand
        if priority is not None:
            extra_job_args["priority"] = priority
        try:
            job = self.job_submitter(
                # This job invokes the worker through the same installed cobox package.
                self._ledger(),
                self.config,
                job_class="ingest",
                attempt_role="worker",
                owner=owner,
                argv=[
                    sys.executable,
                    "-m",
                    "cobox.fixtures",
                    "build",
                    fixture.id,
                    "--job-id",
                    job_id,
                    "--source",
                    str(source.resolve()),
                ],
                cwd=str(source.resolve()),
                env=environment,
                detach=True,
                job_id=job_id,
                **extra_job_args,
            )
        except Exception as error:
            self._fail_build(fixture, f"could not queue build: {error}")
            raise FixtureError(f"could not queue fixture build: {error}") from error
        return {"fixture": fixture.as_dict(), "job": job.as_dict(), "reused": False}

    @attempts.timed_step
    def schedule_capture(
        self, *, instance, recipe, state_file, owner, recipe_source=None, fresh=False
    ):
        ledger = self._ledger()
        deployment = ledger.get_deployment(instance)
        require_managed(deployment)
        if deployment.state not in {"ready", "degraded"} or not deployment.revision:
            raise FixtureError("capture source must have a recorded running revision")
        state_file = Path(state_file)
        if not state_file.is_absolute() or not state_file.is_file():
            raise FixtureError("capture state_file must name an existing absolute path")
        # A capture's templates live on the captured deployment's PostgreSQL store.
        infra.require_stores(self.config, deployment)
        if not deployment.databases:
            raise FixtureError(
                f"deployment {instance!r} declares no PostgreSQL databases to capture; "
                "next: declare databases in describe or deploy without --fixture/--recipe"
            )
        if self.config.apps and infra.recorded_store(deployment, "postgres") is None:
            raise FixtureError(
                f"deployment {instance!r} binds no PostgreSQL store to capture; "
                f'next: bind postgres = "<store>" in [apps.{deployment.app or instance}] and '
                "deploy a new instance"
            )
        binding = deployment_binding(self.config, deployment)
        source = Path(deployment.checkout_path)
        manifest = read_manifest(source)
        if not manifest.supports("fixtures"):
            next_cmd = shlex.join(
                ["cobox", "deploy", "--rev", deployment.revision, "--fork", "--source", str(source)]
            )
            raise UnsupportedCapability(manifest.app, "fixtures", next_cmd)
        identity = self.identity_resolver.resolve(deployment.revision, source)
        with at_revision(
            recipe_source or source, identity.rev, self.config.state_dir, self.config
        ) as adapter:
            definition = adapter.fixture_recipe(recipe)
            pending = self.registry.pending(recipe, "capture", **matching(binding))
            if pending:
                result = self._result(pending, reused=True)
                if result is not None:
                    current = self.registry.get(result["fixture"]["id"])
                    if current.state == "building":
                        return result
                    if (
                        not fresh
                        and current.state == "ready"
                        and self._ready_fixture_fits(
                            adapter,
                            current,
                            recipe=recipe,
                            revision=identity.rev,
                            source=recipe_source or source,
                            binding=binding,
                        )
                    ):
                        return result
            if not fresh:
                ready = self.registry.newest_ready(
                    recipe,
                    "capture",
                    identity=identity.identity,
                    revision=identity.build_revision,
                    **matching(binding),
                )
                if ready and self._ready_fixture_fits(
                    adapter,
                    ready,
                    recipe=recipe,
                    revision=identity.rev,
                    source=recipe_source or source,
                    binding=binding,
                ):
                    return self._result(ready, reused=True)
        fixture_id = new_fixture_id(self.config, recipe, identity)
        artifacts = self.config.state_dir / "fixtures" / fixture_id
        job_id = uuid.uuid4().hex
        fixture, claimed = self.registry.claim(
            recipe,
            identity,
            artifacts,
            instance,
            "capture",
            fixture_id,
            job_id,
            app=deployment.app,
            **matching(binding),
        )
        if not claimed:
            result = self._result(fixture, reused=True)
            if result is None:
                return self.schedule_capture(
                    instance=instance,
                    recipe=recipe,
                    state_file=state_file,
                    owner=owner,
                    recipe_source=recipe_source,
                    fresh=fresh,
                )
            return result
        artifacts.mkdir(parents=True, exist_ok=True)
        destination = artifact_path(artifacts, definition.state_file)
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(state_file, destination)
        write_json(artifacts / "identity.json", identity.as_dict())
        write_json(artifacts / "recipe.json", definition.recipe)
        write_json(artifacts / "contract-recipe.json", definition.raw)
        write_json(
            artifacts / "capture.json",
            dict(
                source_instance=instance,
                source_revision=identity.rev,
                databases=deployment.databases,
            ),
        )
        try:
            job = self.job_submitter(
                ledger,
                self.config,
                job_class="ingest",
                attempt_role="worker",
                owner=owner,
                argv=[
                    sys.executable,
                    "-m",
                    "cobox.fixtures",
                    "capture",
                    fixture.id,
                    "--job-id",
                    job_id,
                ],
                cwd=str(source),
                env=worker_environment(),
                deployment_instance=instance,
                detach=True,
                job_id=job_id,
            )
        except Exception as error:
            self.registry.failed(fixture.id, str(error), job_id=job_id)
            raise
        return {"fixture": fixture.as_dict(), "job": job.as_dict(), "reused": False}

    def _retained_deployment(self, fixture: Fixture, *, allow_expired: bool = False) -> Deployment:
        if fixture.provenance != "build" or fixture.state != "failed":
            raise FixtureError(f"fixture {fixture.id!r} is not a failed build")
        try:
            deployment = self._ledger().get_deployment(fixture.built_from_instance or "")
        except LedgerError as error:
            raise FixtureError(str(error)) from error
        if deployment.state != "retained" or deployment.retained_fixture_id != fixture.id:
            raise FixtureError(f"deployment is not retained for fixture {fixture.id!r}")
        if not allow_expired and (
            not deployment.expires_at or parse_timestamp(deployment.expires_at) <= utc_now()
        ):
            raise FixtureError(f"retained deployment {deployment.instance!r} has expired")
        require_managed(deployment)
        if deployment.protected:
            raise FixtureError("retained deployment is protected")
        return deployment

    @attempts.timed_step
    def resume(self, fixture_id: str, *, prepare_args: Sequence[str] = ()) -> dict[str, Any]:
        fixture = self.registry.get(fixture_id)
        inputs_answer = None
        if fixture.inputs is None:
            try:
                deployment = self._ledger().get_deployment(fixture.built_from_instance or "")
            except LedgerError as error:
                raise FixtureError(str(error)) from error
            try:
                with at_revision(
                    Path(deployment.checkout_path),
                    fixture.source_rev,
                    self.config.state_dir,
                    self.config,
                ) as adapter:
                    definition = adapter.fixture_recipe(fixture.corpus)
                    inputs_answer = resolve_inputs(
                        adapter,
                        fixture.corpus,
                        self.config.state_dir,
                        timeout=definition.timeouts.get("inputs_s", 600),
                    )
            except AppContractError as error:
                raise FixtureError(
                    f"inputs_unavailable: {error}",
                    evidence={
                        "code": "inputs_unavailable",
                        "reason": str(error),
                        "repro": getattr(error, "repro", None),
                        "stderr_tail": getattr(error, "stderr_tail", ""),
                    },
                ) from error
        if fixture.state == "building":
            self._result(
                fixture, reused=True
            )  # Reconcile a resume cancelled before worker startup.
        job_id = uuid.uuid4().hex
        # Reserve the fixture and deployment together, so discard and GC cannot race admission.
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            fixture = self.registry.get(fixture_id)
            deployment = self._retained_deployment(fixture)
            if inputs_answer is not None and (
                fixture.owner != ownership.lock_identity(self.config, self.database)
                or fixture.owner_url
            ):
                raise FixtureError(
                    f"cannot record inputs for foreign fixture {fixture_id}; "
                    f"run cobox fixture show {fixture_id} --json"
                )
            old_job = self._ledger().get_job(fixture.job_id or "")
            if old_job.state not in {"failed", "cancelled", "succeeded"}:
                raise FixtureError("previous fixture job has not finished")
            if not Path(deployment.checkout_path).is_dir():
                raise FixtureError("retained deployment checkout is gone")
            if not fixture.artifacts_dir or not Path(fixture.artifacts_dir).is_dir():
                raise FixtureError("fixture artifacts are gone")
            claim = connection.execute(
                "SELECT resume_count FROM fixture_build_deployment WHERE deployment_instance=? "
                "AND fixture_id=?",
                (deployment.instance, fixture_id),
            ).fetchone()
            provenance_path = Path(fixture.artifacts_dir) / "prepare-provenance.json"
            previous_count = (
                json.loads(provenance_path.read_text()).get("resume_count", 0)
                if provenance_path.is_file()
                else 0
            )
            resume_count = max(claim["resume_count"] if claim else 0, previous_count)
            connection.execute(
                "INSERT INTO fixture_build_deployment "
                "(deployment_instance, fixture_id, job_id, resume_count) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(deployment_instance) DO UPDATE SET fixture_id=excluded.fixture_id, "
                "job_id=excluded.job_id, resume_count=excluded.resume_count",
                (deployment.instance, fixture_id, job_id, resume_count + 1),
            )
            connection.execute(
                "UPDATE fixture SET state='building', job_id=?, notes=NULL, "
                "inputs=COALESCE(inputs, ?), "
                "inputs_summary=CASE WHEN inputs IS NULL THEN ? ELSE inputs_summary END WHERE id=?",
                (
                    job_id,
                    inputs_answer.inputs if inputs_answer else None,
                    inputs_answer.summary if inputs_answer else None,
                    fixture_id,
                ),
            )
        environment = worker_environment()
        try:
            job = self.job_submitter(
                self._ledger(),
                self.config,
                job_class="ingest",
                attempt_role="worker",
                owner=old_job.owner,
                argv=[
                    sys.executable,
                    "-m",
                    "cobox.fixtures",
                    "resume",
                    fixture_id,
                    "--job-id",
                    job_id,
                    *(f"--prepare-arg={value}" for value in prepare_args),
                ],
                # The worker must outlive removal of the retained checkout on success.
                cwd=str(self.config.state_dir),
                env=environment,
                deployment_instance=deployment.instance,
                detach=True,
                job_id=job_id,
            )
        except Exception as error:
            self._fail_build(self.registry.get(fixture_id), f"could not queue resume: {error}")
            raise FixtureError(f"could not queue fixture resume: {error}") from error
        return {"fixture": self.registry.get(fixture_id).as_dict(), "job": job.as_dict()}

    @attempts.timed_step
    def discard(self, fixture_id: str) -> dict[str, Any]:
        with fixture_removal_lock(self.config, fixture_id):
            return self._discard(fixture_id)

    def _discard(self, fixture_id: str) -> dict[str, Any]:
        fixture = self.registry.get(fixture_id)
        if fixture.owner_url:
            return self.registry.remove_borrowed(fixture_id).as_dict()
        if fixture.state == "building":
            self._result(fixture, reused=True)
        if fixture.state == "discarding":
            deployment = self._ledger().get_deployment(fixture.built_from_instance or "")
            if deployment.retained_fixture_id != fixture.id:
                raise FixtureError("deployment is no longer retained for this fixture")
        else:
            deployment = self._retained_deployment(fixture, allow_expired=True)
        if deployment.state != "gone":
            ownership.preflight(self.config, deployment, "discard", ledger=self._ledger())
        with self.database.transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = self.registry.get(fixture_id)
            if current.state not in {"failed", "discarding"} or current.job_id != fixture.job_id:
                raise FixtureError("fixture changed before discard")
            FixtureRegistry.check_borrows(connection, fixture_id)
            connection.execute("UPDATE fixture SET state='discarding' WHERE id=?", (fixture_id,))
        result = self.hooks.destroy_deployment(
            self.config, self._ledger(), deployment.instance, reclaim_gone=False
        )
        with self.database.transaction() as connection:
            connection.execute(
                "UPDATE fixture SET state='failed' WHERE id=? AND state='discarding'", (fixture_id,)
            )
            self._ledger()._append_event(
                connection,
                "fixture.discarded",
                fixture_id,
                f"discarded retained deployment {deployment.instance}",
            )
        return result

    @attempts.timed_step
    def remove(self, fixture_id: str) -> Fixture:
        ownership.lock_identity(self.config, self.database)
        fixture = self.registry.get(fixture_id)
        if fixture.owner_url:
            return self.registry.remove_borrowed(fixture_id)
        with fixture_removal_lock(self.config, fixture_id):
            return self._remove_owned(fixture_id)

    def _remove_owned(self, fixture_id):
        try:
            with self.database.transaction() as connection:
                connection.execute("BEGIN IMMEDIATE")
                FixtureRegistry.check_borrows(connection, fixture_id)
                fixture = self._remove(fixture_id, connection)
            with removing_templates(self.config, fixture_id):
                drop_template_databases(
                    list(fixture.template_databases.values()),
                    config=self.config,
                    fixture_id=fixture.id,
                )
                had_volumes = bool(self._ledger().list_fixture_volumes(fixture.id))
                if had_volumes:
                    volume_fixtures.drop_fixture_volumes(self.config, self._ledger(), fixture.id)
                if fixture.artifacts_dir and Path(fixture.artifacts_dir).exists():
                    shutil.rmtree(Path(fixture.artifacts_dir).resolve())
            with self.database.transaction() as connection:
                connection.execute(
                    "UPDATE fixture SET state='retired',template_databases='{}',"
                    "product_template_db=NULL,"
                    "lash_template_db=NULL,size_bytes=NULL,"
                    "notes=? "
                    "WHERE id=? AND state='removing'",
                    (
                        "template databases, volumes and artifacts removed"
                        if had_volumes
                        else "template databases and artifacts removed",
                        fixture_id,
                    ),
                )
            return self.registry.get(fixture_id)
        except ownership.NotOwned as error:
            self._ledger().append_event("ownership.refused", fixture_id, str(error))
            raise

    def _remove(self, fixture_id: str, connection) -> Fixture:
        row = connection.execute("SELECT * FROM fixture WHERE id=?", (fixture_id,)).fetchone()
        if row is None:
            raise FixtureError(f"fixture {fixture_id!r} does not exist")
        fixture = _fixture(row)
        if fixture.owner_url:
            if self.registry.referencing_deployments(fixture_id):
                raise FixtureError(f"fixture {fixture_id} is referenced by local deployments")
            # Delete only ledger evidence, never the owner artifacts.
            connection.execute("DELETE FROM fixture_receipt WHERE fixture_id=?", (fixture_id,))
            connection.execute("DELETE FROM fixture WHERE id=?", (fixture_id,))
            return Fixture(
                **(
                    fixture.as_dict()
                    | {
                        "notes": "removed local borrowed record and receipts only; "
                        "owner resources kept"
                    }
                )
            )
        if fixture.owner != ownership.lock_identity(self.config, self.database):
            raise FixtureError(f"fixture {fixture_id} belongs to daemon {fixture.owner}")
        try:
            infra.require_stores(self.config, fixture)
        except infra.MissingStore as error:
            raise FixtureError(str(error)) from error
        if fixture.built_from_instance:
            try:
                deployment = self._ledger().get_deployment(fixture.built_from_instance)
            except LedgerError:
                deployment = None
            if (
                deployment
                and deployment.state == "retained"
                and deployment.retained_fixture_id == fixture_id
            ):
                raise FixtureError("discard the retained build before removing its artifacts")
        references = self.registry.referencing_deployments(fixture_id)
        if references:
            raise FixtureError(
                f"fixture {fixture_id!r} is referenced by deployments: {', '.join(references)}"
            )
        templates = list(fixture.template_databases.values())
        artifacts = Path(fixture.artifacts_dir).resolve() if fixture.artifacts_dir else None
        root = (self.config.state_dir / "fixtures").resolve()
        if artifacts is not None and artifacts.parent != root:
            raise FixtureError(f"refusing to remove artifacts outside {root}: {artifacts}")
        if artifacts is not None and (artifacts / "qdrant.json").exists():
            try:
                qdrant_fixtures._manifest(artifacts, fixture.id)
            except qdrant_fixtures.QdrantFixtureError as error:
                raise FixtureError(str(error)) from error
        for other in self.registry.list():
            if other.id != fixture_id and set(templates) & set(other.template_databases.values()):
                raise FixtureError(f"template databases also belong to fixture {other.id}")
        if fixture.state == "building" or fixture.state == "discarding":
            raise FixtureError(
                f"fixture {fixture_id} is {fixture.state}; finish its job or discard first"
            )
        connection.execute("UPDATE fixture SET state='removing' WHERE id=?", (fixture_id,))
        return fixture


def _cleanup_failed_build_deployment(
    config: Config,
    ledger: Ledger,
    fixture: Fixture,
    job_id: str | None,
    note: str,
    destroy: Callable[[str], Any] | None = None,
) -> str:
    """Resolve a build failure once. Only workers may tear down a proven build."""
    cleanup_instance = None
    retained = False
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        current = connection.execute(
            "SELECT * FROM fixture WHERE id=? AND job_id IS ? AND state='building'",
            (fixture.id, job_id),
        ).fetchone()
        if not current:
            return note
        row = connection.execute(
            "SELECT * FROM deployment WHERE instance=?", (current["built_from_instance"],)
        ).fetchone()
        if row and row["state"] not in {"gone", "stopping"}:
            candidate = ledger._deployment(row)
            claim = connection.execute(
                "SELECT 1 FROM fixture_build_deployment WHERE deployment_instance=? "
                "AND fixture_id=? AND job_id=?",
                (candidate.instance, fixture.id, job_id),
            ).fetchone()
            job = connection.execute("SELECT owner FROM job WHERE id=?", (job_id,)).fetchone()
            if (
                candidate.legacy
                or candidate.protected
                or candidate.instance in ledger.protected_instances(config.protected)
            ):
                note += (
                    f"; deployment {candidate.instance} left alone: "
                    "legacy, protected or unknown adapter state"
                )
            elif not claim or job is None:
                note += (
                    f"; deployment {candidate.instance} left alone: build ownership proof missing"
                )
            elif (candidate.notes or "").startswith("destroy failed"):
                note += f"; deployment {candidate.instance} left alone: destroy failed"
            elif candidate.adapter_unknown and not candidate.ready_at:
                note += f"; deployment {candidate.instance} left alone: unknown startup state"
            elif candidate.state == "retained" and candidate.retained_fixture_id == fixture.id:
                note += f"; retained deployment {candidate.instance} until {candidate.expires_at}"
            elif (
                candidate.ready_at
                and candidate.kind == "cobox"
                and (
                    candidate.retained_fixture_id == fixture.id
                    or (
                        candidate.owner == job["owner"]
                        and candidate.checkout_revision == fixture.source_rev
                    )
                )
            ):
                # Resumes keep the first retention deadline, including after thaw.
                expires_at = (
                    candidate.expires_at if candidate.retained_fixture_id == fixture.id else None
                )
                expires_at = expires_at or timestamp(
                    utc_now() + parse_duration(config.retention.fixture_build)
                )
                retained_note = (
                    f"{note}; retained deployment {candidate.instance} until {expires_at}"
                )
                connection.execute("SAVEPOINT retain_build")
                try:
                    connection.execute(
                        "UPDATE deployment SET state='retained', retained_fixture_id=?, "
                        "expires_at=?, notes=? WHERE instance=?",
                        (fixture.id, expires_at, retained_note, candidate.instance),
                    )
                    if not candidate.adapter_unknown:
                        connection.execute(
                            "UPDATE lease SET released_at=? WHERE deployment_instance=? "
                            "AND owner=? AND released_at IS NULL",
                            (timestamp(), candidate.instance, job["owner"]),
                        )
                    ledger._append_event(
                        connection, "deployment.retained", candidate.instance, retained_note
                    )
                    note = retained_note
                    retained = True
                except Exception as error:  # noqa: BLE001
                    connection.execute("ROLLBACK TO retain_build")
                    note += (
                        f"; deployment {candidate.instance} left alone: retention failed: {error}"
                    )
                finally:
                    connection.execute("RELEASE retain_build")
            elif candidate.adapter_unknown:
                note += f"; deployment {candidate.instance} left alone: unknown adapter state"
            elif destroy is not None:
                cleanup_instance = candidate.instance
            else:
                note += (
                    f"; deployment {candidate.instance} left alone: cannot retain; inspect manually"
                )
        connection.execute(
            "UPDATE fixture SET state='failed', notes=? WHERE id=?", (note, fixture.id)
        )
        ledger._append_event(connection, "fixture.failed", fixture.id, note)
    if retained:
        ledger.release_ready_deployment_slots()
    if cleanup_instance is not None:
        # The fixture is terminal before external I/O, so ticks cannot retry cleanup.
        try:
            destroy(cleanup_instance)
        except Exception as error:  # noqa: BLE001
            note += f"; could not destroy build deployment {cleanup_instance}: {error}"
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE fixture SET notes=? WHERE id=? AND state='failed' AND job_id=?",
                    (note, fixture.id, job_id),
                )
                ledger._append_event(connection, "fixture.cleanup_failed", fixture.id, note)
    return note


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def artifact_path(artifacts, relative):
    path = artifacts / relative
    if Path(relative).is_absolute() or not path.resolve().is_relative_to(artifacts.resolve()):
        raise FixtureError("state_file escapes the artifacts directory")
    return path


def worker_environment():
    """Adapter workers inherit cobox's environment without app-specific additions."""
    return dict(os.environ)


def _operation(answer, label):
    if not answer.ok:
        reason = answer.reason or "adapter refused"
        raise FixtureError(f"{label}: {reason}{failure_tail(answer.stderr_tail)}")
    return answer


_GENERIC_URL_USERINFO_RE = re.compile(
    r"([a-zA-Z][a-zA-Z0-9+.-]{0,15}://)([^/\s:@'\"]*+):([^/\s@'\"]++)@"
)
_AUTH_TOKEN_RE = re.compile(
    r"(?i)\b((?:Authorization[ \t]*:[ \t]*(?:Basic|Token)|Bearer)[ \t]+)"
    r"(?!\*{3}(?:[\s,;\"']|$))([A-Za-z0-9._~+/=-]{4,}+)"
)
_KV_KEY_RE = re.compile(
    r"""(?<![A-Za-z0-9_.-])"""
    r"""(?P<open>["']?)(?P<key>[A-Za-z_][A-Za-z0-9_.-]*+)(?P<close>["']?)"""
    r"""(?P<sep>[ \t]*+[:=][ \t]*+)"""
)
_KV_VALUE_RE = re.compile(
    r"""(?:"(?P<dq>[^"\n]++)"|'(?P<sq>[^'\n]++)'|(?P<bare>[^\s,"'&;}\]]++))"""
)
_KEY_SPLIT_RE = re.compile(r"[_.-]+")
_SECRET_KEY_PAIRS = frozenset(
    {
        ("api", "key"),
        ("private", "key"),
        ("signing", "key"),
        ("encryption", "key"),
        ("access", "key"),
    }
)
_NON_SECRET_TOKEN_SUFFIXES = frozenset(
    {"count", "counts", "limit", "budget", "usage", "rate", "id"}
)
_API_KEY_PREFIX_RE = re.compile(
    r"(?<![A-Za-z0-9_-])(?:"
    r"sk-[A-Za-z0-9_-]{12,}+"
    r"|(?:ghp|gho)_[A-Za-z0-9]{10,}+"
    r"|github_pat_[A-Za-z0-9_]{10,}+"
    r"|AKIA[0-9A-Z]{16}"
    r")(?![A-Za-z0-9_-])"
)


def _is_secret_key(key: str) -> bool:
    lowered = key.lower()
    if any(sub in lowered for sub in ("password", "passwd", "passphrase", "apikey")):
        return True
    parts = [part for part in _KEY_SPLIT_RE.split(lowered) if part]
    if not parts:
        return False
    if "secret" in parts or "secrets" in parts:
        return True
    if "token" in parts and (parts[-1] == "token" or parts[-1] not in _NON_SECRET_TOKEN_SUFFIXES):
        return True
    return any((parts[idx], parts[idx + 1]) in _SECRET_KEY_PAIRS for idx in range(len(parts) - 1))


def _redact_secret_kvs(text: str) -> str:
    if ":" not in text and "=" not in text:
        return text
    out: list[str] = []
    pos = 0
    for match in _KV_KEY_RE.finditer(text):
        if match.start() < pos or not _is_secret_key(match.group("key")):
            continue
        value = _KV_VALUE_RE.match(text, match.end())
        if value is None:
            continue
        out.append(text[pos : match.end()])
        if value.group("dq") is not None:
            out.append('"***"')
        elif value.group("sq") is not None:
            out.append("'***'")
        else:
            out.append("***")
        pos = value.end()
    if not out:
        return text
    out.append(text[pos:])
    return "".join(out)


def redact_log_text(text: str, config: Config | None = None) -> str:
    """Redact credentials, tokens, API keys, and URL passwords from persisted job logs."""
    if not text:
        return text
    result = redact_error(text, config)
    if "://" in result and "@" in result:
        result = _GENERIC_URL_USERINFO_RE.sub(r"\1\2:***@", result)
    result = _AUTH_TOKEN_RE.sub(r"\1***", result)
    result = _redact_secret_kvs(result)
    result = _API_KEY_PREFIX_RE.sub("***", result)
    return result


class _WorkerLog:
    """Write timestamped worker stages and redacted live adapter stderr to the job log."""

    def __init__(self, config: Config, *, stream=None) -> None:
        self._config = config
        self._stream = stream
        self._needs_newline = False

    def _target(self):
        return sys.stderr if self._stream is None else self._stream

    def stage(self, message: str) -> None:
        stream = self._target()
        prefix = "\n" if self._needs_newline else ""
        safe = redact_log_text(message, self._config)
        stream.write(f"{prefix}[{timestamp()}] cobox fixture: {safe}\n")
        stream.flush()
        self._needs_newline = False

    def write(self, text: str) -> None:
        if not text:
            return
        stream = self._target()
        safe = redact_log_text(text, self._config)
        stream.write(safe)
        stream.flush()
        self._needs_newline = not safe.endswith("\n")


@attempts.timed_step
def _publish_evidence(
    config,
    ledger,
    fixture,
    deployment,
    definition,
    *,
    prepare,
    verify,
    smoke=None,
    capture=None,
    log: _WorkerLog | None = None,
):
    registry = FixtureRegistry(ledger.database, config=config)
    require_same_stores(config, fixture, deployment)
    config = infra.for_row(config, deployment)
    artifacts = Path(fixture.artifacts_dir)
    adapter = in_checkout(
        deployment.checkout_path,
        config,
        deployment.revision,
        stderr_sink=log.write if log is not None else None,
    )
    description = adapter.describe(deployment.instance)
    if (
        description.namespace != deployment.namespace
        or description.databases != deployment.databases
        or (description.qdrant or {}).get("alias_prefix")
        != (deployment.qdrant or {}).get("alias_prefix")
    ):
        raise FixtureError("capture source names changed before freezing")
    ledger.clear_adapter_unknown(deployment.instance, "describe")
    if description.app_stores and capture is not None:
        # A capture copies a live source, and the app's own stores can only be copied frozen.
        raise FixtureError(
            f"the app keeps its own stores ({', '.join(description.app_stores)}), which a "
            "capture from a live deployment cannot copy; next: build the fixture from its recipe"
        )
    declared_volumes = description.volumes or {}
    if declared_volumes and capture is not None:
        raise FixtureError(
            f"the app declares persistent volumes ({', '.join(sorted(declared_volumes))}), "
            "which require cold stopped-stack capture after runtime.freeze(); "
            "next: build the fixture from its recipe with cobox fixture build"
        )
    ready_answer = adapter.ready(deployment.instance) if description.qdrant else None
    if ready_answer is not None:
        ledger.record_app_ready(deployment.instance, ready_answer)
    if ready_answer is not None and ready_answer.state != "ready":
        raise FixtureError("capture source is not ready")
    if not deployment.databases and not declared_volumes:
        raise FixtureError(
            f"deployment {deployment.instance!r} declares no PostgreSQL databases or volumes for "
            "fixture capture; next: declare databases or volumes in describe or deploy without "
            "--fixture/--recipe"
        )
    deployment_volumes = ledger.list_deployment_volumes(deployment.uid)
    if declared_volumes and set(declared_volumes) != set(deployment_volumes):
        missing = sorted(set(declared_volumes) - set(deployment_volumes))
        raise FixtureError(
            f"deployment {deployment.instance!r} is missing recorded volume(s) "
            f"{', '.join(missing)} declared by describe; next: redeploy and rebuild the fixture"
        )
    templates = {
        role: template_database_name(fixture.id, fixture.corpus, role, config=config)
        for role in deployment.databases
    }

    def reserve():
        registry.set_templates(fixture.id, deployment.databases)

    if deployment.databases:
        if capture is not None:
            if log is not None:
                log.stage(
                    f"capturing databases for {deployment.instance} "
                    f"({', '.join(sorted(deployment.databases))})"
                )
            sizes = capture_fixture_databases(
                deployment.databases,
                templates,
                config=config,
                on_reserved=reserve,
                fixture_id=fixture.id,
            )
        else:
            if log is not None:
                log.stage(
                    f"freezing build stack {deployment.instance} and creating database templates "
                    f"({', '.join(sorted(deployment.databases))})"
                )
            sizes = freeze_databases(
                deployment.namespace,
                deployment.databases,
                templates,
                artifacts / "replicas.json",
                config=config,
                on_reserved=reserve,
                fixture_id=fixture.id,
                deployment=deployment,
                verify_clean_exit=bool(description.volumes),
            )
        fixture = registry.set_templates(fixture.id, deployment.databases)
    else:
        if log is not None:
            log.stage(f"freezing build stack {deployment.instance}")
        ownership.preflight(config, deployment, "freeze", ledger=ledger)
        stack = runtimes.for_deployment(deployment)
        try:
            stack.freeze(config, deployment, deployment.namespace, artifacts / "replicas.json")
            stack.verify_clean_stop(config, deployment, deployment.namespace)
        except runtimes.StackError as error:
            raise FixtureError(str(error)) from error
        sizes = {"database_sizes": {}, "size_bytes": 0}

    captured_volumes: dict[str, dict[str, Any]] = {}
    try:
        if declared_volumes and log is not None:
            log.stage(f"capturing volumes ({', '.join(sorted(declared_volumes))})")
        for volume_name in sorted(declared_volumes):
            captured_volumes[volume_name] = volume_fixtures.capture_fixture_volume(
                config,
                ledger,
                fixture.id,
                deployment,
                volume_name,
                deployment_volumes[volume_name],
            )
        if captured_volumes:
            vol_bytes = sum(int(item["size_bytes"]) for item in captured_volumes.values())
            sizes["volume_sizes"] = {
                name: int(item["size_bytes"]) for name, item in captured_volumes.items()
            }
            sizes["size_bytes"] = int(sizes.get("size_bytes", 0)) + vol_bytes

        def capture_qdrant():
            if description.qdrant:
                if log is not None:
                    log.stage(f"capturing Qdrant state for {deployment.instance}")
                with qdrant_fixtures.client_for_instance(
                    deployment.instance,
                    config=config,
                    checkout=Path(deployment.checkout_path),
                    ready_answer=ready_answer,
                ) as client:
                    return qdrant_fixtures.capture(
                        client, deployment.instance, artifacts, qdrant=description.qdrant
                    )

        captured_qdrant = capture_qdrant() if capture is not None else None
        if log is not None:
            log.stage(f"running fixture evidence (instance {deployment.instance})")
        evidence = _operation(
            adapter.fixture_evidence(deployment.instance, artifacts, fixture.template_databases),
            "fixture evidence",
        )
        ledger.clear_adapter_unknown(deployment.instance, "fixture evidence")
        if description.app_stores:
            if log is not None:
                log.stage(
                    f"running fixture capture for app stores ({', '.join(description.app_stores)})"
                )
            # Stores cobox does not know, copied by the app while the stack is frozen.
            _operation(
                adapter.fixture_capture(deployment.instance, artifacts, timeout=APP_STORES_TIMEOUT),
                "fixture capture",
            )
        if captured_qdrant is not None:
            with qdrant_fixtures.client_for_instance(
                deployment.instance,
                config=config,
                checkout=Path(deployment.checkout_path),
                ready_answer=ready_answer,
            ) as client:
                aliases = qdrant_fixtures._aliases(client)
                for entry in captured_qdrant["collections"]:
                    alias = description.qdrant["alias_prefix"] + entry["alias_suffix"]
                    if (
                        alias not in aliases
                        or qdrant_fixtures._point_count(client, aliases[alias])
                        != entry["point_count"]
                    ):
                        raise FixtureError("Qdrant point counts changed during capture evidence")
        if capture is None:
            capture_qdrant()
        receipt = dict(evidence.evidence)
        receipt.update(sizes)
        if captured_volumes:
            receipt["volumes"] = {
                name: {
                    "backend": item["backend"],
                    "driver": item["driver"],
                    "cow_root": item["cow_root"],
                    "immutability": item["immutability"],
                    "size_bytes": item["size_bytes"],
                    "file_count": item["file_count"],
                    "warning": item.get("warning"),
                }
                for name, item in captured_volumes.items()
            }
        receipt.update(
            fixture_id=fixture.id,
            identity=json.loads((artifacts / "identity.json").read_text()),
            recipe=definition["recipe"],
            state_file=definition["state_file"],
            prepare=prepare,
            verify=verify,
            smoke_query=smoke,
        )
        if capture is not None:
            receipt["capture"] = capture
        provenance = artifacts / "prepare-provenance.json"
        if provenance.exists():
            receipt["prepare_provenance"] = json.loads(provenance.read_text())
        write_json(artifacts / "receipt.json", receipt)
        return sizes
    except BaseException:
        # These templates and volumes were created successfully above, in this invocation.
        # A failed evidence answer cannot publish or leave reusable templates or volumes.
        if captured_volumes:
            with suppress(Exception):
                volume_fixtures.drop_fixture_volumes(config, ledger, fixture.id)
        drop_template_databases(
            list(fixture.template_databases.values()), config=config, fixture_id=fixture.id
        )
        raise


def _require_claimed_inputs(adapter, fixture, timeouts, *, source=None):
    """Refuse a build whose recipe inputs changed since its claim, before any paid work.

    The claim's inputs decided which pending or ready fixture this build shares, so the
    worker never rewrites them: a new claim reuses a fixture that matches the new inputs.
    """
    # A resume has no source: its fork goes with the discard.
    build = ["cobox", "fixture", "build", "--recipe", fixture.corpus, "--rev", fixture.source_rev]
    build = shlex.join(build + (["--source", str(source)] if source else []))
    next_command = f"cobox fixture discard {fixture.id}, then {build}" if not source else build
    try:
        current = adapter.fixture_inputs(fixture.corpus, timeout=timeouts.get("inputs_s", 600))
    except AdapterUnknown as error:
        raise FixtureError(
            f"fixture inputs inspection unavailable: {error}; next: fix the adapter's "
            f"fixture inputs, then {next_command}"
        ) from error
    if current.inputs == fixture.inputs:
        return
    raise FixtureError(
        f"inputs_changed: recipe {fixture.corpus} inputs changed since the claim, before "
        f"prepare: claim {fixture.inputs}, now {current.inputs}"
        + (f" ({current.summary})" if current.summary else "")
        + f"; next: {next_command}"
    )


@attempts.timed_step
def _worker_build(
    fixture_id,
    source,
    job_id,
    *,
    hooks: FixtureHangarHooks,
    resume=False,
    prepare_args=(),
):
    config = load_config()
    ledger = Ledger(
        Database(config.database_path), config=config, config_provider=CachedConfigProvider(config)
    )
    registry = FixtureRegistry(ledger.database, config=config)
    fixture = registry.get(fixture_id)
    if not registry.owns_job(fixture_id, job_id):
        return 1
    artifacts = Path(fixture.artifacts_dir)
    ownership.lock_identity(config, ledger.database)
    hangar = hooks
    previous = signal.getsignal(signal.SIGTERM)

    def cancelled(_signum, _frame):
        try:
            failure = ledger.get_deployment(fixture.built_from_instance).readiness_failure
        except LedgerError:
            failure = None
        raise KeyboardInterrupt(failure or "build cancelled")

    signal.signal(signal.SIGTERM, cancelled)
    attempt_token = (
        attempts.CURRENT.set(attempts.Context(ledger.database, attempt_id))
        if (attempt_id := attempts.for_work(ledger.database, job_id=job_id))
        else attempts.CURRENT.set(None)
    )
    log = _WorkerLog(config)
    try:
        if resume:
            log.stage(
                f"resuming fixture {fixture_id} "
                f"(recipe {fixture.corpus}, instance {fixture.built_from_instance})"
            )
        else:
            log.stage(
                f"building fixture {fixture_id} "
                f"(recipe {fixture.corpus}, rev {fixture.source_rev}, "
                f"instance {fixture.built_from_instance})"
            )
        deployment = ledger.get_deployment(fixture.built_from_instance) if resume else None
        definition = read_fixture_recipe(
            fixture,
            deployment.checkout_path if resume else source,
            deployment.checkout_revision if resume else fixture.source_rev,
            config,
            stderr_sink=log.write,
        )
        timeouts = definition["timeouts"]
        # The resume worker runs from the state directory, so it inspects through the fork.
        repository = Path(deployment.checkout_path) if resume else source
        if resume:
            log.stage("checking claimed recipe inputs")
            # A changed corpus cannot finish this build; refuse before thawing or ingesting.
            with at_revision(
                repository,
                fixture.source_rev,
                config.state_dir,
                config,
                stderr_sink=log.write,
            ) as current:
                _require_claimed_inputs(current, fixture, timeouts)
            require_managed(deployment)
            if (
                deployment.protected
                or deployment.retained_fixture_id != fixture_id
                or not deployment.expires_at
                or parse_timestamp(deployment.expires_at) <= utc_now()
            ):
                raise FixtureError("build is protected or no longer retained for this fixture")
            ownership.preflight(config, deployment, "resume build", ledger=ledger)
            replicas = artifacts / "replicas.json"
            stack = runtimes.for_deployment(deployment)
            if replicas.exists() and not stack.resumes_in_place:
                # Freezing stopped the host stack's start job; a build resume does not rerun it.
                raise FixtureError(
                    f"build {fixture_id} was frozen and its host stack stopped, so it cannot "
                    f"resume; next: cobox fixture discard {fixture_id}, then build it again"
                )
            if replicas.exists():
                log.stage(f"thawing retained build instance {deployment.instance}")
                stack.thaw(config, ledger, deployment, replicas)
            adapter = in_checkout(
                deployment.checkout_path, config, deployment.revision, stderr_sink=log.write
            )
            log.stage(f"waiting for retained build instance {deployment.instance} to become ready")
            state, reason = hangar.wait_retained_ready(
                config, ledger, deployment.instance, job_id=job_id
            )
            if state != "ready" or ledger.get_deployment(deployment.instance).readiness_failure:
                raise FixtureError(reason)
            deployment = ledger.set_deployment_state(deployment.instance, "ready")
            if replicas.exists():
                drop_template_databases(
                    list(fixture.template_databases.values()), config=config, fixture_id=fixture.id
                )
                volume_fixtures.drop_fixture_volumes(config, ledger, fixture.id)
        else:
            with at_revision(
                source,
                fixture.source_rev,
                config.state_dir,
                config,
                stderr_sink=log.write,
            ) as adapter:
                # Setup, the build deployment and prepare all spend on the claimed corpus.
                log.stage("checking claimed recipe inputs")
                _require_claimed_inputs(adapter, fixture, timeouts, source=source)
                log.stage("running fixture setup")
                _operation(
                    adapter.fixture_setup(artifacts, timeout=timeouts["setup_s"]), "fixture setup"
                )
            log.stage(f"deploying build instance {fixture.built_from_instance}")
            result = hangar.deploy_build(
                config,
                ledger,
                revision=fixture.source_rev,
                instance=fixture.built_from_instance,
                owner=ledger.get_job(job_id).owner,
                ttl=f"{max(7200, timeouts['prepare_s'] + timeouts['verify_s'])}s",
                source=source,
                fixture_build_job_id=job_id,
            )
            deployment = ledger.get_deployment(result["deployment"]["instance"])
            start_job = result.get("job") if isinstance(result, dict) else None
            start_job_note = (
                f", start job {start_job['id']}"
                if isinstance(start_job, dict) and start_job.get("id")
                else ""
            )
            log.stage(f"build instance {deployment.instance} {deployment.state}{start_job_note}")
            if deployment.state != "ready" or deployment.readiness_failure:
                raise FixtureError(
                    f"build deployment is {deployment.state}: "
                    f"{deployment.readiness_failure or deployment.notes}"
                )
        require_managed(deployment)
        if deployment.protected:
            raise FixtureError("protected deployment cannot prepare a fixture")
        log.stage(f"checking provider routes for {deployment.instance}")
        hangar.check_before_prepare(deployment, ledger)
        adapter = in_checkout(
            deployment.checkout_path, config, fixture.source_rev, stderr_sink=log.write
        )
        provenance_path = artifacts / "prepare-provenance.json"
        provenance = (
            json.loads(provenance_path.read_text())
            if provenance_path.exists()
            else {"resume_count": 0, "attempts": []}
        )
        provenance["resume_count"] += int(resume)
        attempt = dict(
            job_id=job_id,
            started_at=timestamp(),
            prepare_started_at=timestamp(),
            resume=resume,
            prepare_args=list(prepare_args),
            resume_overrides=list(prepare_args),
        )
        provenance["attempts"].append(attempt)
        write_json(provenance_path, provenance)
        # Recheck cobox protection immediately before paid mutation.
        if ledger.get_deployment(deployment.instance).protected:
            raise FixtureError("protected deployment cannot prepare a fixture")
        prepare_label = "fixture prepare --resume" if resume else "fixture prepare"
        log.stage(f"running {prepare_label} (instance {deployment.instance})")
        prepare = _operation(
            adapter.fixture_prepare(
                deployment.instance,
                artifacts,
                fixture_id,
                timeout=timeouts["prepare_s"],
                resume=resume,
                extra=prepare_args,
            ),
            "fixture prepare",
        )
        ledger.clear_adapter_unknown(deployment.instance, "fixture prepare")
        attempt["finished_at"] = timestamp()
        write_json(provenance_path, provenance)
        log.stage(f"running fixture verify --smoke (instance {deployment.instance})")
        verify = _operation(
            adapter.fixture_verify(
                deployment.instance, artifacts, timeout=timeouts["verify_s"], smoke=True
            ),
            "fixture verify",
        )
        ledger.clear_adapter_unknown(deployment.instance, "fixture verify")
        log.stage("verifying realized recipe inputs")
        with at_revision(
            repository,
            fixture.source_rev,
            config.state_dir,
            config,
            stderr_sink=log.write,
        ) as inspection:
            try:
                realized = inspection.fixture_inputs(
                    fixture.corpus, artifacts, timeout=timeouts.get("inputs_s", 600)
                )
            except AdapterUnknown as error:
                raise FixtureError(f"fixture inputs inspection unavailable: {error}") from error
        if not fixture.inputs or realized.inputs != fixture.inputs:
            raise FixtureError(
                f"recipe inputs not reproducible: claim {fixture.inputs}, "
                f"artifacts {realized.inputs}"
            )
        sizes = _publish_evidence(
            config,
            ledger,
            fixture,
            deployment,
            definition,
            prepare=prepare.details,
            verify=verify.details,
            smoke=verify.smoke,
            log=log,
        )
        registry.ready(fixture_id, size_bytes=sizes["size_bytes"], job_id=job_id)
        ledger.append_event("fixture.ready", fixture_id, "fixture frozen and verified")
        log.stage(f"fixture {fixture_id} marked ready (size_bytes={sizes['size_bytes']})")
        try:
            log.stage(f"destroying build instance {deployment.instance}")
            hangar.destroy_deployment(config, ledger, deployment.instance)
        except Exception as error:
            note = (
                f"fixture ready; cleanup incomplete: {error}; "
                f"next: cobox destroy {deployment.instance}"
            )
            ledger.append_event("fixture.cleanup_warning", fixture_id, note)
            log.stage(note)
            # The published fixture no longer needs the builder's lease. Other
            # owners' leases remain live and still prevent automatic collection.
            with ledger.database.transaction() as connection:
                connection.execute(
                    "UPDATE lease SET released_at=? WHERE deployment_instance=? "
                    "AND owner=(SELECT owner FROM job WHERE id=?) AND released_at IS NULL",
                    (timestamp(), deployment.instance, job_id),
                )
        else:
            log.stage(f"fixture build complete: {fixture_id}")

        return 0
    except (Exception, KeyboardInterrupt) as error:
        # Unknown evidence never publishes; retain the proven build for repair.
        if isinstance(error, AdapterUnknown):
            with ledger.database.transaction() as connection:
                claimed = connection.execute(
                    "SELECT 1 FROM fixture_build_deployment WHERE deployment_instance=? "
                    "AND fixture_id=? AND job_id=?",
                    (fixture.built_from_instance, fixture.id, job_id),
                ).fetchone()
            if claimed:
                ledger.note_adapter_unknown(fixture.built_from_instance, error)
        # A queued self-stop can arrive inside cleanup. Consume later SIGTERM
        # deliveries while resolving the original failure, including external I/O.
        signal.signal(signal.SIGTERM, lambda *_: None)
        note = _cleanup_failed_build_deployment(
            config,
            ledger,
            fixture,
            job_id,
            str(error),
            lambda instance: hangar.destroy_deployment(config, ledger, instance),
        )
        log.stage(f"cobox fixture build failed: {note}")
        return 1
    finally:
        signal.signal(signal.SIGTERM, previous)
        attempts.CURRENT.reset(attempt_token)


@attempts.timed_step
def _worker_capture(fixture_id, job_id):
    config = load_config()
    ledger = Ledger(
        Database(config.database_path), config=config, config_provider=CachedConfigProvider(config)
    )
    registry = FixtureRegistry(ledger.database, config=config)
    fixture = registry.get(fixture_id)
    if not registry.owns_job(fixture_id, job_id):
        return 1
    artifacts = Path(fixture.artifacts_dir)
    previous = signal.getsignal(signal.SIGTERM)

    def cancelled(_signum, _frame):
        raise FixtureError("capture cancelled")

    signal.signal(signal.SIGTERM, cancelled)
    attempt_token = (
        attempts.CURRENT.set(attempts.Context(ledger.database, attempt_id))
        if (attempt_id := attempts.for_work(ledger.database, job_id=job_id))
        else attempts.CURRENT.set(None)
    )
    log = _WorkerLog(config)
    try:
        capture = json.loads((artifacts / "capture.json").read_text())
        log.stage(
            f"capturing fixture {fixture_id} "
            f"(recipe {fixture.corpus}, instance {capture['source_instance']})"
        )
        deployment = ledger.get_deployment(capture["source_instance"])
        require_managed(deployment)
        definition = read_fixture_recipe(
            fixture,
            deployment.checkout_path,
            deployment.checkout_revision,
            config,
            stderr_sink=log.write,
        )
        if (
            deployment.databases != capture["databases"]
            or deployment.revision != capture["source_revision"]
        ):
            raise FixtureError("capture source changed after queuing")
        sizes = _publish_evidence(
            config,
            ledger,
            fixture,
            deployment,
            definition,
            prepare={"status": "captured", **capture},
            verify={"status": "deferred", "note": CAPTURE_VERIFICATION_DEFERRED},
            capture=capture,
            log=log,
        )
        registry.ready(fixture_id, size_bytes=sizes["size_bytes"], job_id=job_id)
        log.stage(f"fixture {fixture_id} marked ready (size_bytes={sizes['size_bytes']})")
        return 0
    except (Exception, KeyboardInterrupt) as error:
        if isinstance(error, AdapterUnknown):
            ledger.note_adapter_unknown(fixture.built_from_instance, error)
        registry.fail_capture_and_cleanup(fixture_id, job_id, str(error), config=config)
        log.stage(f"cobox fixture capture failed: {error}")
        return 1
    finally:
        signal.signal(signal.SIGTERM, previous)
        attempts.CURRENT.reset(attempt_token)


def main(argv: Sequence[str] | None = None, *, hooks: FixtureHangarHooks) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="python -m cobox.fixtures")
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build")
    build.add_argument("fixture_id")
    build.add_argument("--source", type=Path, required=True)
    build.add_argument("--job-id", required=True)
    resume = commands.add_parser("resume")
    resume.add_argument("fixture_id")
    resume.add_argument("--job-id", required=True)
    resume.add_argument("--prepare-arg", action="append", default=[])
    capture = commands.add_parser("capture")
    capture.add_argument("fixture_id")
    capture.add_argument("--job-id", required=True)
    args = parser.parse_args(argv)
    worker_config = load_config()
    ownership.lock_identity(worker_config)
    pin_kubeconfig(worker_config)
    database = Database(worker_config.database_path)
    with attempts.bound(database, attempts.for_work(database, job_id=args.job_id)):
        if args.command == "build":
            return _worker_build(args.fixture_id, args.source, args.job_id, hooks=hooks)
        if args.command == "resume":
            return _worker_build(
                args.fixture_id,
                Path("."),
                args.job_id,
                resume=True,
                prepare_args=args.prepare_arg,
                hooks=hooks,
            )
        if args.command == "capture":
            return _worker_capture(args.fixture_id, args.job_id)
        return 2


def initialize_box_fixture_owners(config, ledger):
    """Assign ledger owners before serving; PostgreSQL stamping runs separately."""
    if ownership.lock_identity(config, ledger.database) != "box":
        return False
    with ledger.database.transaction() as connection:
        connection.execute("UPDATE fixture SET owner='box' WHERE owner IS NULL")
    return True


def backfill_box_stamps(config, ledger):
    """Stamp only uncommented templates of ready box fixtures; retry failed probes at startup."""
    import logging

    if not initialize_box_fixture_owners(config, ledger):
        return
    counts = dict(stamped=0, commented=0, missing=0)
    try:
        for fixture in FixtureRegistry(ledger.database, config=config).list():
            if fixture.state != "ready" or fixture.owner != "box" or fixture.owner_url:
                continue
            names = list(fixture.template_databases.values())
            store = infra.for_row(config, fixture)
            existing = database_existence(names, config=store, timeout=10)
            counts["missing"] += len(set(names) - existing)
            for name in existing:
                comment = postgres_sql(
                    "SELECT to_json(shobj_description(oid,'pg_database')) FROM pg_database "
                    f"WHERE datname='{name}';",
                    config=store,
                    timeout=10,
                )
                comment = json.loads(comment) if comment else None
                if comment is not None and comment != "":
                    counts["commented"] += 1
                    continue
                stamp_database(
                    name, {"daemon": "box", "fixture": fixture.id}, config=store, timeout=10
                )
                counts["stamped"] += 1
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        logging.getLogger(__name__).warning(
            "fixture stamp backfill will retry at next start: %s", error
        )
        return
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        if not connection.execute(
            "SELECT fixture_backfill_done FROM daemon_identity WHERE id=1"
        ).fetchone()[0]:
            ledger._append_event(connection, "fixture.stamp_backfill", "box", json.dumps(counts))
            connection.execute("UPDATE daemon_identity SET fixture_backfill_done=1 WHERE id=1")
