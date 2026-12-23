"""Edge-triggered daemon wakeups, scoped state notifications, and cross-process signals.

Follows the level+edge-triggered controller pattern:
- Loops clear their wake channel BEFORE each pass so mutations arriving mid-pass
  re-arm the flag with zero missed wakeups.
- Existing periodic intervals stay intact as low-CPU safety-net fallbacks.
- StateNotifier scopes in-process notifications by resource (`job:<id>`, `op:<id>`,
  `dep:<instance>`) so unrelated mutations never wake long-polling clients or cause
  thundering-herd SQLite / subprocess re-reads.
- Detached worker subprocesses (`_deploy`, `_lifecycle`, `cobox.fixtures`, job exit
  wrappers) touch fixed zero-byte marker files under `<state_dir>/.wake/` or write
  `<state_dir>/jobs/*.exit`, which the daemon observes via Linux `inotify` hooked
  directly into its asyncio event loop (zero polling, zero extra threads).
"""

from __future__ import annotations

import asyncio
import ctypes
import ctypes.util
import errno
import logging
import os
import select
import struct
import sys
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger(__name__)

# Linux inotify constants (<sys/inotify.h>).
_IN_ATTRIB = 0x00000004
_IN_CLOSE_WRITE = 0x00000008
_IN_MOVED_TO = 0x00000080
_IN_CREATE = 0x00000100
_IN_NONBLOCK = 0x00000800
_IN_CLOEXEC = 0x00080000

_WAKE_MASK = _IN_ATTRIB | _IN_CLOSE_WRITE | _IN_MOVED_TO | _IN_CREATE
_JOBS_MASK = _IN_CLOSE_WRITE | _IN_MOVED_TO
_EVENT_HEADER = struct.Struct("iIII")

_LIBC: ctypes.CDLL | None = None
_LIBC_INITIALIZED = False

_MAX_SCOPES = 4096

STATE_KINDS = ("job", "op", "dep")
TOPICS = (
    "admission",
    "state",
    "state-job",
    "state-op",
    "state-dep",
    "attempts",
    "ports",
)

_BUSES_LOCK = threading.Lock()
_BUSES_BY_STATE_DIR: dict[Path, DaemonWakeBus] = {}


def _scope_kind(scope: str | None) -> str | None:
    if not scope or ":" not in scope:
        return None
    kind = scope.partition(":")[0]
    return kind if kind in STATE_KINDS else None


def _load_libc() -> ctypes.CDLL | None:
    global _LIBC, _LIBC_INITIALIZED
    if _LIBC_INITIALIZED:
        return _LIBC
    _LIBC_INITIALIZED = True
    if not sys.platform.startswith("linux"):
        return None
    try:
        name = ctypes.util.find_library("c") or "libc.so.6"
        libc = ctypes.CDLL(name, use_errno=True)
        libc.inotify_init1.argtypes = [ctypes.c_int]
        libc.inotify_init1.restype = ctypes.c_int
        libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
        libc.inotify_add_watch.restype = ctypes.c_int
        _LIBC = libc
    except (OSError, AttributeError):
        _LIBC = None
    return _LIBC


def _inotify_init() -> int | None:
    libc = _load_libc()
    if libc is None:
        return None
    fd = libc.inotify_init1(_IN_NONBLOCK | _IN_CLOEXEC)
    if fd < 0:
        err = ctypes.get_errno()
        LOGGER.debug("inotify_init1 unavailable (errno=%s); using timer fallback", err)
        return None
    return int(fd)


def _inotify_add_watch(fd: int, path: Path, mask: int) -> int | None:
    libc = _load_libc()
    if libc is None:
        return None
    wd = libc.inotify_add_watch(fd, os.fsencode(path), mask)
    if wd < 0:
        err = ctypes.get_errno()
        LOGGER.debug("inotify_add_watch(%s) failed (errno=%s)", path, err)
        return None
    return int(wd)


def _parse_inotify_events(data: bytes) -> list[tuple[int, int, str]]:
    events: list[tuple[int, int, str]] = []
    offset = 0
    total = len(data)
    header_size = _EVENT_HEADER.size
    while offset + header_size <= total:
        wd, mask, _cookie, length = _EVENT_HEADER.unpack_from(data, offset)
        offset += header_size
        name_bytes = data[offset : offset + length].split(b"\0", 1)[0]
        offset += length
        events.append((wd, mask, os.fsdecode(name_bytes)))
    return events


class WakeChannel:
    """Thread-safe edge-triggered wakeup channel for async or sync loops.

    Call `clear()` BEFORE executing a work pass so any `wake()` arriving during
    the pass re-arms the flag and the next `wait_async()` / `wait()` returns
    immediately with zero missed wakeups.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._event = threading.Event()
        self._async_waiters: set[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = set()

    def wake(self) -> None:
        with self._lock:
            self._event.set()
            waiters = tuple(self._async_waiters)
        for loop, waiter in waiters:
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(waiter.set)

    def clear(self) -> None:
        with self._lock:
            self._event.clear()

    def is_set(self) -> bool:
        return self._event.is_set()

    def wait(self, timeout: float) -> bool:
        return self._event.wait(max(0.0, timeout))

    async def wait_async(self, timeout: float) -> bool:
        loop = asyncio.get_running_loop()
        with self._lock:
            if self._event.is_set():
                return True
            waiter = asyncio.Event()
            entry = (loop, waiter)
            self._async_waiters.add(entry)
        try:
            await asyncio.wait_for(waiter.wait(), timeout=max(0.0, timeout))
            return True
        except TimeoutError:
            return self._event.is_set()
        finally:
            with self._lock:
                self._async_waiters.discard(entry)


class StateNotifier:
    """Monotonic, resource-scoped state-change notifier for non-blocking long-poll waits.

    Notifications can target:
    - a specific resource `scope` (`job:<id>`, `op:<id>`, `dep:<instance>`), waking
      only waiters registered for that exact resource (plus unscoped waiters);
    - a coarse `kind` (`job`, `op`, `dep`, used for cross-process marker wakes),
      waking only waiters of that resource kind;
    - all waiters (broadcast when neither `scope` nor `kind` is specified).
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._version = 0
        self._broadcast_version = 0
        self._kind_versions: dict[str, int] = {}
        self._scope_versions: OrderedDict[str, int] = OrderedDict()
        self._stopping = False
        self._global_waiters: set[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = set()
        self._scoped_waiters: dict[str, set[tuple[asyncio.AbstractEventLoop, asyncio.Event]]] = {}
        self._kind_waiters: dict[str, set[tuple[asyncio.AbstractEventLoop, asyncio.Event]]] = {}

    @property
    def version(self) -> int:
        with self._lock:
            return self._version

    def _version_for_locked(self, scope: str | None) -> int:
        if scope is None:
            return self._version
        kind = _scope_kind(scope)
        kind_version = self._kind_versions.get(kind, 0) if kind is not None else 0
        scope_version = self._scope_versions.get(scope, 0)
        return max(scope_version, kind_version, self._broadcast_version)

    def version_for(self, scope: str | None) -> int:
        with self._lock:
            return self._version_for_locked(scope)

    def exact_version_for(self, scope: str) -> int:
        """Version counter bumped only by direct notifications for `scope`."""
        with self._lock:
            return self._scope_versions.get(scope, 0)

    @property
    def stopping(self) -> bool:
        with self._lock:
            return self._stopping

    def notify(self, scope: str | None = None, *, kind: str | None = None) -> int:
        with self._lock:
            self._version += 1
            version = self._version
            waiters: set[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = set(
                self._global_waiters
            )
            if scope is not None:
                self._scope_versions[scope] = version
                self._scope_versions.move_to_end(scope)
                while len(self._scope_versions) > _MAX_SCOPES:
                    evicted_scope, evicted_ver = self._scope_versions.popitem(last=False)
                    evicted_kind = _scope_kind(evicted_scope)
                    if evicted_kind is not None:
                        self._kind_versions[evicted_kind] = max(
                            self._kind_versions.get(evicted_kind, 0), evicted_ver
                        )
                    else:
                        self._broadcast_version = max(self._broadcast_version, evicted_ver)
                waiters.update(self._scoped_waiters.get(scope, ()))
            elif kind is not None:
                self._kind_versions[kind] = version
                waiters.update(self._kind_waiters.get(kind, ()))
            else:
                self._broadcast_version = version
                for group in self._scoped_waiters.values():
                    waiters.update(group)
            self._condition.notify_all()
        for loop, waiter in waiters:
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(waiter.set)
        return version

    def stop(self) -> None:
        with self._lock:
            self._stopping = True
            self._condition.notify_all()
            waiters = set(self._global_waiters)
            for group in self._scoped_waiters.values():
                waiters.update(group)
        for loop, waiter in waiters:
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(waiter.set)

    def wait(self, after_version: int, timeout: float, *, scope: str | None = None) -> bool:
        deadline = time.monotonic() + max(0.0, timeout)
        with self._condition:
            while not self._stopping and self._version_for_locked(scope) <= after_version:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(remaining)
            return not self._stopping and self._version_for_locked(scope) > after_version

    async def wait_async(
        self, after_version: int, timeout: float, *, scope: str | None = None
    ) -> bool:
        loop = asyncio.get_running_loop()
        kind = _scope_kind(scope)
        with self._lock:
            if self._stopping:
                return False
            if self._version_for_locked(scope) > after_version:
                return True
            waiter = asyncio.Event()
            entry = (loop, waiter)
            if scope is None:
                self._global_waiters.add(entry)
            else:
                self._scoped_waiters.setdefault(scope, set()).add(entry)
                if kind is not None:
                    self._kind_waiters.setdefault(kind, set()).add(entry)
        try:
            await asyncio.wait_for(waiter.wait(), timeout=max(0.0, timeout))
        except TimeoutError:
            pass
        finally:
            with self._lock:
                if scope is None:
                    self._global_waiters.discard(entry)
                else:
                    scoped = self._scoped_waiters.get(scope)
                    if scoped is not None:
                        scoped.discard(entry)
                        if not scoped:
                            self._scoped_waiters.pop(scope, None)
                    if kind is not None:
                        kind_group = self._kind_waiters.get(kind)
                        if kind_group is not None:
                            kind_group.discard(entry)
                            if not kind_group:
                                self._kind_waiters.pop(kind, None)
        with self._lock:
            return not self._stopping and self._version_for_locked(scope) > after_version


class DaemonWakeBus:
    """Owns all daemon wake channels and the in-process StateNotifier."""

    def __init__(self) -> None:
        self.admission = WakeChannel()
        self.attempts = WakeChannel()
        self.reconcile = WakeChannel()
        self.ports = WakeChannel()
        self.state = StateNotifier()

    def dispatch(self, *topics: str, scope: str | None = None, kind: str | None = None) -> None:
        notify_state = False
        state_kinds: set[str] = set()
        for topic in topics:
            if topic == "admission":
                self.admission.wake()
            elif topic == "attempts":
                self.attempts.wake()
            elif topic == "reconcile":
                self.reconcile.wake()
            elif topic == "ports":
                self.ports.wake()
            elif topic == "state":
                notify_state = True
            elif topic.startswith("state-"):
                candidate = topic.removeprefix("state-")
                if candidate in STATE_KINDS:
                    state_kinds.add(candidate)
        if notify_state:
            self.state.notify(scope=scope, kind=kind)
        else:
            for state_kind in state_kinds:
                self.state.notify(kind=state_kind)

    def stop(self) -> None:
        self.state.stop()


def register_wake_bus(state_dir: Path | None, bus: DaemonWakeBus) -> None:
    """Register the active daemon's wake bus for in-process Ledgers sharing `state_dir`."""
    if state_dir is None:
        return
    key = state_dir.expanduser().resolve()
    with _BUSES_LOCK:
        _BUSES_BY_STATE_DIR[key] = bus


def unregister_wake_bus(state_dir: Path | None, bus: DaemonWakeBus) -> None:
    if state_dir is None:
        return
    key = state_dir.expanduser().resolve()
    with _BUSES_LOCK:
        if _BUSES_BY_STATE_DIR.get(key) is bus:
            _BUSES_BY_STATE_DIR.pop(key, None)


def _bus_for_state_dir(state_dir: Path | None) -> DaemonWakeBus | None:
    if state_dir is None:
        return None
    key = state_dir.expanduser().resolve()
    with _BUSES_LOCK:
        return _BUSES_BY_STATE_DIR.get(key)


def wake_dir(state_dir: Path) -> Path:
    return state_dir.expanduser() / ".wake"


def signal_state_dir(state_dir: Path | None, *topics: str) -> None:
    """Touch cross-process marker file(s) under `<state_dir>/.wake/` (best effort)."""
    if state_dir is None or not topics:
        return
    directory = wake_dir(state_dir)
    with suppress(OSError):
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        for topic in topics:
            target = directory / topic
            try:
                os.utime(target, None)
            except FileNotFoundError:
                fd = os.open(target, os.O_WRONLY | os.O_CREAT, 0o600)
                os.close(fd)


def _ledger_state_dir(ledger: Any) -> Path | None:
    config = getattr(ledger, "config", None)
    state_dir = getattr(config, "state_dir", None)
    if state_dir is not None:
        return Path(state_dir)
    database = getattr(ledger, "database", None)
    path = getattr(database, "path", None)
    return Path(path).parent if path is not None else None


def _cross_process_topics(topics: tuple[str, ...], scope: str | None) -> tuple[str, ...]:
    kind = _scope_kind(scope)
    if kind is None:
        return topics
    return tuple(f"state-{kind}" if topic == "state" else topic for topic in topics)


def signal_ledger(
    ledger: Any,
    *topics: str,
    scope: str | None = None,
    cross_process: bool = True,
    wake_workers: bool = False,
) -> None:
    """Wake in-process daemon listeners (if attached) and touch cross-process markers."""
    if not topics and not wake_workers:
        return
    state_dir = _ledger_state_dir(ledger)
    bus: DaemonWakeBus | None = (
        getattr(ledger, "_wake_bus", None)
        or getattr(getattr(ledger, "database", None), "_wake_bus", None)
        or _bus_for_state_dir(state_dir)
    )
    if bus is not None:
        if topics:
            bus.dispatch(*topics, scope=scope)
        # In-process mutations notify detached workers (e.g. `_deploy` in `wait_ready`
        # or `retarget`) via the separate `"worker"` marker so the daemon's own
        # StateDirWatcher never echoes its own writes back to itself.
        if cross_process and wake_workers:
            signal_state_dir(state_dir, "worker")
        return
    if cross_process:
        mapped = _cross_process_topics(topics, scope)
        targets = (*mapped, "worker") if wake_workers else mapped
        signal_state_dir(state_dir, *targets)


def signal_database(
    database: Any,
    *topics: str,
    scope: str | None = None,
    wake_workers: bool = False,
) -> None:
    """Signal wake markers for a ledger Database when no Ledger wrapper is in hand."""
    if (not topics and not wake_workers) or database is None:
        return
    path = getattr(database, "path", None)
    state_dir = Path(path).parent if path is not None else None
    bus: DaemonWakeBus | None = getattr(database, "_wake_bus", None) or _bus_for_state_dir(
        state_dir
    )
    if bus is not None:
        if topics:
            bus.dispatch(*topics, scope=scope)
        if wake_workers:
            signal_state_dir(state_dir, "worker")
        return
    if state_dir is not None:
        mapped = _cross_process_topics(topics, scope)
        targets = (*mapped, "worker") if wake_workers else mapped
        signal_state_dir(state_dir, *targets)


class StateDirWatcher:
    """Watches `<state_dir>/.wake/` and `<state_dir>/jobs/*.exit` via Linux inotify.

    Integrates directly with an asyncio event loop via `add_reader` (zero threads,
    zero polling). Degrades silently to timer fallback when inotify is unavailable.
    """

    def __init__(self, state_dir: Path, on_topics: Callable[[set[str]], None]) -> None:
        self._state_dir = state_dir.expanduser()
        self._on_topics = on_topics
        self._fd: int | None = None
        self._wake_wd: int | None = None
        self._jobs_wd: int | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def start(self, loop: asyncio.AbstractEventLoop) -> bool:
        fd = _inotify_init()
        if fd is None:
            return False
        try:
            wake_path = wake_dir(self._state_dir)
            jobs_path = self._state_dir / "jobs"
            wake_path.mkdir(parents=True, exist_ok=True, mode=0o700)
            jobs_path.mkdir(parents=True, exist_ok=True)
            wake_wd = _inotify_add_watch(fd, wake_path, _WAKE_MASK)
            jobs_wd = _inotify_add_watch(fd, jobs_path, _JOBS_MASK)
            if wake_wd is None and jobs_wd is None:
                os.close(fd)
                return False
            self._fd = fd
            self._wake_wd = wake_wd
            self._jobs_wd = jobs_wd
            self._loop = loop
            loop.add_reader(fd, self._on_readable)
            return True
        except OSError:
            with suppress(OSError):
                os.close(fd)
            return False

    def _on_readable(self) -> None:
        if self._fd is None:
            return
        topics: set[str] = set()
        while True:
            try:
                data = os.read(self._fd, 65536)
            except BlockingIOError:
                break
            except OSError as error:
                if error.errno in {errno.EAGAIN, errno.EWOULDBLOCK}:
                    break
                LOGGER.debug("inotify read error: %s", error)
                break
            if not data:
                break
            for wd, _mask, name in _parse_inotify_events(data):
                if wd == self._wake_wd and name in TOPICS:
                    topics.add(name)
                elif wd == self._jobs_wd and name.endswith(".exit"):
                    topics.add("admission")
        if topics:
            self._on_topics(topics)

    def stop(self) -> None:
        if self._fd is not None:
            if self._loop is not None:
                with suppress(RuntimeError, ValueError):
                    self._loop.remove_reader(self._fd)
            with suppress(OSError):
                os.close(self._fd)
            self._fd = None
            self._loop = None


class TopicWaiter:
    """Synchronous one-shot inotify waiter for detached workers (e.g. `wait_ready`).

    Create BEFORE checking the database condition so updates arriving between the
    read and `wait()` are never missed. Falls back to `time.sleep` if inotify is
    unavailable.
    """

    def __init__(self, state_dir: Path, topic: str) -> None:
        self._state_dir = state_dir.expanduser()
        self._topic = topic
        self._fd: int | None = None
        self._wd: int | None = None

    def __enter__(self) -> TopicWaiter:
        fd = _inotify_init()
        if fd is not None:
            try:
                directory = wake_dir(self._state_dir)
                directory.mkdir(parents=True, exist_ok=True, mode=0o700)
                wd = _inotify_add_watch(fd, directory, _WAKE_MASK)
                if wd is not None:
                    self._fd = fd
                    self._wd = wd
                else:
                    os.close(fd)
            except OSError:
                with suppress(OSError):
                    os.close(fd)
        return self

    def __exit__(self, *_exc: object) -> None:
        if self._fd is not None:
            with suppress(OSError):
                os.close(self._fd)
            self._fd = None
            self._wd = None

    def wait(self, timeout: float) -> bool:
        if timeout <= 0:
            return False
        if self._fd is None:
            time.sleep(timeout)
            return False
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            try:
                ready, _, _ = select.select([self._fd], [], [], remaining)
            except InterruptedError:
                continue
            except OSError:
                time.sleep(max(0.0, deadline - time.monotonic()))
                return False
            if not ready:
                return False
            try:
                data = os.read(self._fd, 65536)
            except BlockingIOError:
                continue
            except OSError:
                return False
            for wd, _mask, name in _parse_inotify_events(data):
                if wd == self._wd and name == self._topic:
                    return True
