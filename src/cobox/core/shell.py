"""Subprocess helpers used by cobox."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path


def kubectl_argv(
    argv: Sequence[str | os.PathLike[str]], env: Mapping[str, str] | None = None
) -> list[str]:
    """Pass a single-file KUBECONFIG explicitly so wrappers cannot replace it.

    env is the effective subprocess environment; None uses the current environment.
    """
    command = [str(arg) for arg in argv]
    kubeconfig = (os.environ if env is None else env).get("KUBECONFIG")
    if (
        kubeconfig
        and os.pathsep not in kubeconfig
        and command
        and Path(command[0]).name == "kubectl"
    ):
        flags = command[: command.index("--")] if "--" in command else command
        if not any(arg == "--kubeconfig" or arg.startswith("--kubeconfig=") for arg in flags):
            command.insert(1, f"--kubeconfig={kubeconfig}")
    return command


def run(
    argv: Sequence[str | os.PathLike[str]],
    cwd: str | os.PathLike[str] | None = None,
    env: Mapping[str, str] | None = None,
    timeout: float | None = None,
    input_text: str | None = None,
    binary: bool = False,
) -> subprocess.CompletedProcess[str] | subprocess.CompletedProcess[bytes]:
    """Capture command output as text, or exact bytes when binary is requested."""
    # Imported here so CLI startup skips the attempt recorder; a step records only
    # inside an attempt, which the recorder must already have opened.
    from cobox.core import attempts

    command_env = None if env is None else {**os.environ, **env}
    with attempts.step("command." + Path(str(argv[0])).name):
        return subprocess.run(  # noqa: S603
            kubectl_argv(argv, command_env),
            cwd=Path(cwd) if cwd is not None else None,
            env=command_env,
            timeout=timeout,
            input=input_text,
            check=False,
            capture_output=True,
            text=not binary,
        )
