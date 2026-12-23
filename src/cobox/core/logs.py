"""Bound append-only logs without moving the writer's inode or file offset."""

from __future__ import annotations

import codecs
import ctypes
import errno
import fcntl
import logging
import os
from collections import deque
from pathlib import Path

LOGGER = logging.getLogger(__name__)
_UNSUPPORTED = set()

MARKER = b"\n[... log trimmed ...]\n"


def trim(path: Path, limit: int, *, blocking: bool = True) -> None:
    stat = path.stat()
    identity = (stat.st_dev, stat.st_ino)
    if identity in _UNSUPPORTED or stat.st_blocks * 512 <= limit + 2 * stat.st_blksize:
        return
    # A separate non-append fd is essential: Linux pwrite on an O_APPEND fd appends.
    with path.open("r+b", buffering=0) as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError:
            return
        size = os.fstat(stream.fileno()).st_size
        if size <= max(limit, len(MARKER)):
            return
        budget = max(0, limit - len(MARKER))
        head = budget // 2
        tail = budget - head
        start = head + len(MARKER)
        length = size - tail - start
        # KEEP_SIZE | PUNCH_HOLE. Neither the append offset nor concurrent appended
        # bytes move. Whole blocks are released; edge blocks are zero-filled.
        libc = ctypes.CDLL(None, use_errno=True)
        fallocate = libc.fallocate
        fallocate.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_longlong, ctypes.c_longlong]
        fallocate.restype = ctypes.c_int
        if fallocate(stream.fileno(), 0x01 | 0x02, start, length):
            code = ctypes.get_errno()
            if code in {errno.EOPNOTSUPP, errno.ENOSYS}:
                if identity not in _UNSUPPORTED:
                    _UNSUPPORTED.add(identity)
                    LOGGER.warning(
                        "job log hole punching unsupported: %s; reads remain bounded", path
                    )
                return
            raise OSError(code, os.strerror(code), str(path))
        os.pwrite(stream.fileno(), MARKER, head)


def read(path: Path, *, limit: int, tail: int) -> str:
    if not tail:
        return ""
    try:
        with path.open("rb", buffering=0) as stream:
            fcntl.flock(stream, fcntl.LOCK_SH)
            fd = stream.fileno()
            size = os.fstat(fd).st_size
            # Read bounded ends even before maintenance, or after a config change.
            # The omitted middle may span terabytes of sparse address space.
            budget = max(limit, len(MARKER))
            if size <= budget:
                data = os.pread(fd, size, 0)
            else:
                head = (budget - len(MARKER)) // 2
                end = budget - len(MARKER) - head
                data = os.pread(fd, head, 0) + MARKER
                if end:
                    data += os.pread(fd, end, size - end)
            # Hole edges can appear when limits increase or shrink. Only trimmed
            # logs have padding removed; ordinary log bytes pass through unchanged.
            if MARKER in data:
                data = data.replace(b"\0", b"")
            return "".join(
                deque(data.decode(errors="replace").splitlines(keepends=True), maxlen=tail)
            )
    except OSError as error:
        if error.errno == errno.ENOENT:
            return ""
        raise


def read_since(
    path: Path, *, limit: int, since: int, finished: bool = False
) -> tuple[str, int, bool]:
    """Read retained bytes after a logical offset; the cursor skips omitted bytes."""
    try:
        with path.open("rb", buffering=0) as stream:
            fcntl.flock(stream, fcntl.LOCK_SH)
            fd = stream.fileno()
            size = os.fstat(fd).st_size
            budget = max(limit, len(MARKER))
            ranges = [(0, size)]
            if size > budget:
                head = (budget - len(MARKER)) // 2
                tail = budget - len(MARKER) - head
                ranges = [(0, head), (size - tail, size)]
            trimmed = size > budget and since < ranges[-1][0]
            parts = [
                os.pread(fd, end - max(start, since), max(start, since))
                for start, end in ranges
                if end > max(start, since)
            ]
            data = MARKER.join(parts) if trimmed and since < ranges[0][1] else b"".join(parts)
            if trimmed and since >= ranges[0][1]:
                data = MARKER + data
            # A limit change can expose old holes. Drop padding only for capped files.
            if size > budget:
                data = data.replace(b"\0", b"")
            # Leave an incomplete final character for the next poll. A finished
            # writer cannot complete it, so consume its bytes with replacement.
            decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
            text = decoder.decode(data, final=finished)
            pending, _ = decoder.getstate()
            return text, max(since, size - len(pending)), trimmed
    except FileNotFoundError:
        return "", since, False
