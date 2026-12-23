"""Start a fork creator only after its process identity is durable."""

import os
import signal
import subprocess
import sys
from contextlib import suppress

from cobox.core import daemon_leases


def run(argv, *, ledger, intent, timeout):
    read_fd, write_fd = os.pipe()
    try:
        # EOF on caller death before release prevents an unrecorded create. After exec,
        # the same PID and start ticks identify the tool even if its parent dies.
        gate = (
            "import os,sys,signal; fd=int(sys.argv[1]); ready=os.read(fd,1); os.close(fd); "
            "[signal.signal(getattr(signal,name),signal.SIG_DFL) "
            "for name in ('SIGPIPE','SIGXFZ','SIGXFSZ') if hasattr(signal,name)]; "
            "sys.exit(125) if ready != b'1' else os.execvp(sys.argv[2],sys.argv[2:])"
        )
        child = subprocess.Popen(
            [sys.executable, "-c", gate, str(read_fd), *argv],
            pass_fds=(read_fd,),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        os.close(read_fd)
        read_fd = None
        try:
            try:
                ledger.bind_fork_process(intent, child.pid, daemon_leases.process_start(child.pid))
                os.write(write_fd, b"1")
            finally:
                os.close(write_fd)
                write_fd = None
            stdout, stderr = child.communicate(timeout=timeout)
        except BaseException:
            # Descendants can hold the pipes and finish creating a fork after
            # the tool dies. Kill the group and bound even the drain/reap.
            with suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)
            try:
                child.communicate(timeout=1)
            except subprocess.TimeoutExpired:
                child.stdout.close()
                child.stderr.close()
                # An uninterruptible process remains recorded as in flight.
            raise
        return subprocess.CompletedProcess(argv, child.returncode, stdout, stderr)
    finally:
        for fd in (read_fd, write_fd):
            if fd is not None:
                os.close(fd)
