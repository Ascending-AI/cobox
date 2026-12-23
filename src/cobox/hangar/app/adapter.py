"""Run revision-owned adapters without interpreting application-specific state."""

from __future__ import annotations

import codecs
import json
import os
import selectors
import shlex
import signal
import subprocess
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import Any

from cobox.core.kubernetes import kubectl_environment

from .manifest import (
    SUPPORTED_SCHEMA,
    AppContractError,
    AppManifest,
    RecipeHasNoFixture,
    UnsupportedCapability,
)
from .results import (
    Describe,
    Discover,
    FixtureAttachState,
    FixtureCheck,
    FixtureCheckAttached,
    FixtureEvidence,
    FixtureInputs,
    FixtureOperation,
    FixtureRecipe,
    Identity,
    ProviderCheck,
    Ready,
    RecoverCheck,
    Result,
    RetargetApply,
    RetargetCheck,
    Retry,
    Selftest,
    Stop,
    parse_result,
)

STDERR_TAIL_BYTES = 4096
FAILURE_TAIL_CHARS = 800
MAX_STDOUT_BYTES = 16 * 1024 * 1024
STDERR_LINE_BUFFER_LIMIT = 8192
STDERR_LINE_OVERLAP = 512
STDERR_DRAIN_GRACE_SECONDS = 0.5
STDERR_EXIT_POLL_SECONDS = 0.05
STDERR_POST_KILL_DRAIN_BYTES = 256 * 1024
_STRUCTURAL_DELIMITERS = frozenset(",;&{}")
_SECRET_PREFIX_KEYWORDS = (
    "bearer",
    "basic",
    "authorization",
    "apikey",
    "api_key",
    "api-key",
    "secret",
    "password",
    "passwd",
    "passphrase",
    "token",
    "private_key",
    "private-key",
)
_INLINE_SECRET_MARKERS = ("://", "=", ":", "sk-", "ghp_", "gho_", "github_pat_", "AKIA")


class _StderrSinkError(RuntimeError):
    """Wrap an OSError from stderr_sink so _run_streaming turns it into AdapterUnknown."""

    def __init__(self, cause: OSError) -> None:
        super().__init__(str(cause))
        self.cause = cause


def _kill_process_group(process: subprocess.Popen[bytes]) -> None:
    """Unconditionally kill the adapter's process group and reap the direct child."""
    # Kill the process group even if the direct child already exited: descendants
    # may still be alive holding inherited stdout/stderr pipes open.
    with suppress(ProcessLookupError, PermissionError, OSError):
        os.killpg(process.pid, signal.SIGKILL)
    with suppress(OSError, subprocess.SubprocessError):
        process.wait(timeout=5)


def _is_secret_prefix_token(token: str) -> bool:
    if not token:
        return False
    lowered = token.strip("\"'").rstrip(":=").lower()
    return any(keyword in lowered for keyword in _SECRET_PREFIX_KEYWORDS)


def _find_safe_flush_cut(pending: str, overlap: int) -> int:
    """Pick a mid-line flush cut in O(N) that avoids splitting credentials or quoted values."""
    limit = max(1, len(pending) - overlap)
    quote: str | None = None
    quote_start = -1
    escaped = False
    word_start: int | None = None
    last_token_is_secret = False
    last_non_ws_char = ""
    last_safe_cut: int | None = None

    for index in range(limit):
        ch = pending[index]
        if quote is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == quote:
                quote = None
                last_non_ws_char = ch
                token_len = index - quote_start - 1
                last_token_is_secret = (
                    _is_secret_prefix_token(pending[quote_start + 1 : index])
                    if 0 < token_len <= 64
                    else False
                )
            continue

        if ch in ('"', "'"):
            if word_start is not None:
                last_token_is_secret = _is_secret_prefix_token(pending[word_start:index])
                word_start = None
            quote = ch
            quote_start = index
            escaped = False
            continue

        if ch in _STRUCTURAL_DELIMITERS:
            if word_start is not None:
                word_start = None
            last_token_is_secret = False
            last_non_ws_char = ch
            last_safe_cut = index + 1
            continue

        if ch in " \t":
            if word_start is not None:
                last_token_is_secret = _is_secret_prefix_token(pending[word_start:index])
                word_start = None
            if last_non_ws_char and last_non_ws_char not in ":=" and not last_token_is_secret:
                last_safe_cut = index + 1
            continue

        if word_start is None:
            word_start = index
        last_non_ws_char = ch

    if last_safe_cut is not None:
        return last_safe_cut

    # No safe delimiter outside quotes before `limit` (e.g. an unbroken blob): if a
    # credential marker sits near the cut, step back before its key or scheme prefix.
    window_start = max(0, limit - 128)
    window_end = min(len(pending), limit + 128)
    window = pending[window_start:window_end]
    earliest: int | None = None
    for marker in _INLINE_SECRET_MARKERS:
        pos = window.find(marker)
        if pos != -1:
            absolute = window_start + pos
            if earliest is None or absolute < earliest:
                earliest = absolute
    if earliest is not None:
        stepped = earliest - 32
        if stepped > 0:
            return stepped
    return limit


def failure_tail(stderr_tail: str) -> str:
    """Name the end of an adapter's stderr in a failure reason, or nothing when it was quiet."""
    tail = stderr_tail.strip()[-FAILURE_TAIL_CHARS:]
    return f"; stderr tail: {tail!r}" if tail else ""


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant {value}")


class AdapterUnknown(AppContractError):
    """Unknown is neither a negative answer nor permission to mutate anything."""

    def __init__(
        self,
        reason: str,
        *,
        subcommand: list[str],
        checkout: Path,
        sha: str | None,
        exit_code: int | None,
        stderr_tail: str,
        repro: str,
    ) -> None:
        self.reason = reason
        self.subcommand = subcommand
        self.checkout = checkout
        self.sha = sha
        self.exit_code = exit_code
        stderr_tail = stderr_tail.encode()[-STDERR_TAIL_BYTES:].decode(errors="replace")
        self.stderr_tail = stderr_tail
        self.repro = repro
        super().__init__(
            f"{reason} [subcommand={shlex.join(subcommand)}; checkout={checkout}; "
            f"sha={sha}; exit_code={exit_code}; stderr={stderr_tail!r}; repro={repro}]"
        )


class Adapter:
    def __init__(
        self,
        manifest: AppManifest,
        checkout: Path,
        sha: str | None = None,
        env: Mapping[str, str] | None = None,
        *,
        kubeconfig: str | Path | None = None,
        on_unknown: Callable[[AdapterUnknown, str], None] | None = None,
        inspection_repository: Path | None = None,
        check_effect=None,
        recording_settings=None,
        stderr_sink: Callable[[str], None] | None = None,
    ) -> None:
        self.recording_settings = recording_settings
        self.check_effect = check_effect
        self.on_unknown = on_unknown
        self.inspection_repository = inspection_repository
        self.stderr_sink = stderr_sink
        self.manifest = manifest
        self.checkout = checkout.resolve()
        self.sha = sha if sha is not None else manifest.revision
        self.env = dict(os.environ if env is None else env)
        if kubeconfig is not None:
            self.env["KUBECONFIG"] = str(kubeconfig)
        self.env = kubectl_environment(self.env)

    def _argv(self, subcommand: list[str], flags: list[str]) -> list[str]:
        argv = list(self.manifest.adapter)
        if "/" in argv[0] and not Path(argv[0]).is_absolute():
            argv[0] = str(self.checkout / argv[0])
        return argv + subcommand + flags

    def _unknown(
        self,
        reason: str,
        subcommand: list[str],
        flags: list[str],
        exit_code: int | None,
        stderr_tail: str,
    ) -> AdapterUnknown:
        error = AdapterUnknown(
            reason,
            subcommand=subcommand,
            checkout=self.checkout,
            sha=self.sha,
            exit_code=exit_code,
            stderr_tail=stderr_tail,
            repro=self.repro(subcommand, flags),
        )
        if self.on_unknown is not None:
            subject = (
                flags[flags.index("--instance") + 1]
                if "--instance" in flags
                else self.sha or str(self.checkout)
            )
            self.on_unknown(error, subject)
        return error

    def repro(self, subcommand: list[str], flags: list[str]) -> str:
        """Return a shell command that reruns this adapter call, even after inspection cleanup."""
        repro = (
            f"cd {shlex.quote(str(self.checkout))} && {shlex.join(self._argv(subcommand, flags))}"
        )
        if self.inspection_repository is not None:
            git = shlex.join(["git", "-C", str(self.inspection_repository)])
            cleanup = (
                f'{git} worktree remove --force "$cobox_repro_dir" 2>/dev/null '
                '|| rmdir "$cobox_repro_dir"'
            )
            argv = shlex.join([*self.manifest.adapter, *subcommand, *flags])
            repro = (
                "(cobox_repro_dir=$(mktemp -d) && "
                f"trap {shlex.quote(cleanup)} EXIT && "
                f'{git} worktree add --quiet --detach "$cobox_repro_dir" '
                f"{shlex.quote(str(self.sha))} "
                f'&& cd "$cobox_repro_dir" && {argv})'
            )
        return repro

    def _run(
        self, subcommand: list[str], flags: list[str], timeout: float
    ) -> tuple[dict[str, Any], str]:
        from cobox.core.attempts import step

        with step(" ".join(subcommand), scope="adapter"):
            return self._execute(subcommand, flags, timeout)

    def _run_streaming(
        self, subcommand: list[str], flags: list[str], timeout: float
    ) -> tuple[bytes, str, int | None, bool]:
        """Run an adapter subprocess, streaming stderr live while isolating stdout JSON."""
        sink = self.stderr_sink
        assert sink is not None
        try:
            process = subprocess.Popen(
                self._argv(subcommand, flags),
                cwd=self.checkout,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=self.env,
                start_new_session=True,
            )
        except (OSError, ValueError) as exc:
            raise self._unknown(str(exc), subcommand, flags, None, "") from exc

        assert process.stdout is not None and process.stderr is not None
        deadline = time.monotonic() + timeout
        stdout_chunks: list[bytes] = []
        stdout_bytes = 0
        tail_buf = bytearray()
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        pending = ""

        def emit_stderr(text: str) -> None:
            try:
                sink(text)
            except OSError as exc:
                raise _StderrSinkError(exc) from exc

        def feed_stderr(chunk: bytes, *, final: bool = False) -> None:
            nonlocal pending
            if chunk:
                tail_buf.extend(chunk)
                if len(tail_buf) > STDERR_TAIL_BYTES:
                    del tail_buf[:-STDERR_TAIL_BYTES]
            decoded = decoder.decode(chunk, final=final)
            if decoded:
                pending += decoded
                if "\n" in pending:
                    cut = pending.rfind("\n") + 1
                    emit_stderr(pending[:cut])
                    pending = pending[cut:]
                while not final and len(pending) >= STDERR_LINE_BUFFER_LIMIT:
                    # Keep a bounded trailing overlap at a safe boundary so credentials
                    # are not split across forced flushes when output lacks newlines.
                    flush_end = _find_safe_flush_cut(pending, STDERR_LINE_OVERLAP)
                    emit_stderr(pending[:flush_end])
                    pending = pending[flush_end:]
            if final and pending:
                emit_stderr(pending)
                pending = ""

        def drain_stderr() -> None:
            drain_deadline = time.monotonic() + STDERR_DRAIN_GRACE_SECONDS
            drained_bytes = 0
            with selectors.DefaultSelector() as drain:
                drain.register(process.stderr, selectors.EVENT_READ)
                while (
                    drained_bytes < STDERR_POST_KILL_DRAIN_BYTES
                    and time.monotonic() < drain_deadline
                    and drain.select(timeout=0)
                ):
                    try:
                        chunk = os.read(process.stderr.fileno(), 8192)
                    except OSError:
                        break
                    if not chunk:
                        break
                    drained_bytes += len(chunk)
                    feed_stderr(chunk)

        timed_out = False
        stdout_exceeded = False
        sink_error: OSError | None = None
        stdout_eof = False
        stderr_grace_deadline: float | None = None
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ, "stdout")
                selector.register(process.stderr, selectors.EVENT_READ, "stderr")
                while selector.get_map() and not stdout_exceeded:
                    now = time.monotonic()
                    remaining = deadline - now
                    if remaining <= 0:
                        timed_out = True
                        break
                    # Once stdout reaches EOF and the direct adapter child exits, stop
                    # waiting on stderr after a short drain grace so background helpers
                    # that inherit stderr do not hang the call until timeout.
                    if stdout_eof and stderr_grace_deadline is None and process.poll() is not None:
                        stderr_grace_deadline = min(deadline, now + STDERR_DRAIN_GRACE_SECONDS)
                    if stderr_grace_deadline is not None:
                        grace_remaining = stderr_grace_deadline - now
                        if grace_remaining <= 0:
                            break
                        wait_timeout = min(remaining, grace_remaining)
                    elif stdout_eof:
                        wait_timeout = min(remaining, STDERR_EXIT_POLL_SECONDS)
                    else:
                        wait_timeout = remaining
                    events = selector.select(timeout=wait_timeout)
                    if not events:
                        if time.monotonic() >= deadline:
                            timed_out = True
                            break
                        if stderr_grace_deadline is not None and (
                            time.monotonic() >= stderr_grace_deadline
                        ):
                            break
                        continue
                    for key, _ in events:
                        try:
                            chunk = os.read(key.fd, 8192)
                        except OSError:
                            chunk = b""
                        if not chunk:
                            selector.unregister(key.fileobj)
                            if key.data == "stdout":
                                stdout_eof = True
                            continue
                        if key.data == "stdout":
                            stdout_bytes += len(chunk)
                            if stdout_bytes > MAX_STDOUT_BYTES:
                                stdout_exceeded = True
                                break
                            stdout_chunks.append(chunk)
                        else:
                            feed_stderr(chunk)
            if not timed_out and not stdout_exceeded:
                remaining = max(0.0, deadline - time.monotonic())
                try:
                    process.wait(timeout=remaining)
                except subprocess.TimeoutExpired:
                    timed_out = True
            if timed_out or stdout_exceeded:
                _kill_process_group(process)
                drain_stderr()
            feed_stderr(b"", final=True)
        except _StderrSinkError as exc:
            _kill_process_group(process)
            sink_error = exc.cause
        except BaseException:
            _kill_process_group(process)
            raise
        finally:
            with suppress(OSError):
                process.stdout.close()
            with suppress(OSError):
                process.stderr.close()

        tail = bytes(tail_buf).decode("utf-8", errors="replace")
        if sink_error is not None:
            raise self._unknown(
                f"adapter stderr stream failed: {sink_error}",
                subcommand,
                flags,
                None,
                tail,
            ) from sink_error
        if stdout_exceeded:
            raise self._unknown(
                f"adapter stdout exceeded {MAX_STDOUT_BYTES} bytes",
                subcommand,
                flags,
                None,
                tail,
            )

        return (
            b"".join(stdout_chunks),
            tail,
            process.returncode,
            timed_out,
        )

    def _execute(
        self, subcommand: list[str], flags: list[str], timeout: float
    ) -> tuple[dict[str, Any], str]:
        from cobox.core import details
        from cobox.core.attempts import application_call

        instance = flags[flags.index("--instance") + 1] if "--instance" in flags else None
        checkout = self.inspection_repository or self.checkout
        diagnose_argv = self._argv(["diagnose"], ["--instance", instance] if instance else [])
        if self.inspection_repository:
            diagnose_argv[0] = diagnose_argv[0].replace(str(self.checkout), str(checkout), 1)
        if self.manifest.supports("diagnose"):
            # An inspection checkout is gone by the time `diagnose` runs: record its repository
            # and commit, never its path, so `diagnose` runs the adapter that answered here.
            details.source(
                checkout,
                diagnose_argv,
                instance=instance,
                kubeconfig=self.env.get("KUBECONFIG"),
                settings=self.recording_settings,
                revision=self.sha if self.inspection_repository else None,
            )

        if " ".join(subcommand) in {
            "stop",
            "retry",
            "retarget apply",
            "fixture prepare",
            "fixture verify",
            "fixture attach-state",
            "fixture capture",
            "fixture restore",
        }:
            if self.check_effect is None:
                from cobox.hangar.app.runtime import guard_effect

                guard_effect(self.checkout, None, subcommand, flags)
            else:
                self.check_effect(subcommand, flags)
        if self.stderr_sink is not None:
            with application_call():
                stdout, tail, returncode, timed_out = self._run_streaming(
                    subcommand, flags, timeout
                )
        else:
            # A file bounds memory even when a noisy child writes unbounded stderr.
            with (
                tempfile.TemporaryFile() as stderr,
                application_call(),
            ):
                try:
                    process = subprocess.Popen(
                        self._argv(subcommand, flags),
                        cwd=self.checkout,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                        stderr=stderr,
                        env=self.env,
                        start_new_session=True,
                    )
                except (OSError, ValueError) as exc:
                    raise self._unknown(str(exc), subcommand, flags, None, "") from exc
                timed_out = False
                try:
                    stdout, _ = process.communicate(timeout=timeout)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    # Kill descendants too, including children holding stdout open.
                    with suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                    stdout, _ = process.communicate()
                returncode = process.returncode
                stderr.seek(0, os.SEEK_END)
                stderr.seek(max(0, stderr.tell() - STDERR_TAIL_BYTES))
                tail = stderr.read().decode("utf-8", errors="replace")
        if timed_out:
            raise self._unknown(
                f"adapter timed out after {timeout}s", subcommand, flags, None, tail
            )
        if returncode == 2:
            raise self._unknown(
                f"adapter at {self.sha or self.checkout} rejected "
                f"{' '.join([*subcommand, *flags])}; "
                "rebase onto main if the adapter is older, or run cobox update if cobox is older",
                subcommand,
                flags,
                2,
                tail,
            )
        if returncode:
            reason = "adapter exited unsuccessfully"
            # Only an explicit contract answer supplies durable failure detail.
            # stderr stays diagnostic and never becomes an attempt's reason.
            try:
                failure = json.loads(stdout, parse_constant=_reject_json_constant)
                if (
                    isinstance(failure, dict)
                    and type(failure.get("schema")) is int
                    and failure["schema"] == SUPPORTED_SCHEMA
                    and isinstance(failure.get("reason"), str)
                    and failure["reason"].strip()
                ):
                    reason = " ".join(failure["reason"].split())[:200]
            except (ValueError, UnicodeError, RecursionError):
                pass
            raise self._unknown(reason, subcommand, flags, returncode, tail)
        try:
            raw = json.loads(stdout, parse_constant=_reject_json_constant)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise self._unknown(
                "adapter stdout is not one JSON object", subcommand, flags, 0, tail
            ) from exc
        if not isinstance(raw, dict):
            raise self._unknown("adapter stdout must be a JSON object", subcommand, flags, 0, tail)
        if type(raw.get("schema")) is not int or raw["schema"] != SUPPORTED_SCHEMA:
            raise self._unknown(
                f"adapter schema must be {SUPPORTED_SCHEMA}", subcommand, flags, 0, tail
            )
        return raw, tail

    def call(self, subcommand: list[str], flags: list[str], timeout: float) -> dict[str, Any]:
        """Return one schema-checked object; use typed methods to validate required keys."""
        return self._run(subcommand, flags, timeout)[0]

    def _answer[T: Result](
        self, kind: type[T], command: str, flags: list[str], timeout: float
    ) -> T:
        from cobox.core.attempts import step

        with step(command, scope="adapter"):
            return self._typed_answer(kind, command, flags, timeout)

    def _typed_answer[T: Result](
        self, kind: type[T], command: str, flags: list[str], timeout: float
    ) -> T:
        subcommand = command.split()
        raw, tail = self._execute(subcommand, flags, timeout)
        try:
            answer = replace(parse_result(kind, raw), stderr_tail=tail)
            if isinstance(answer, FixtureAttachState):
                directory = Path(flags[flags.index("--dir") + 1]).resolve()
                state_file = Path(answer.state_file)
                if not state_file.is_absolute():
                    state_file = self.checkout / state_file
                resolved = state_file.resolve()
                if resolved == directory or not resolved.is_relative_to(directory):
                    raise ValueError("state_file must be inside --dir")
            if self.on_unknown is not None and hasattr(self.on_unknown, "clear"):
                subject = (
                    flags[flags.index("--instance") + 1]
                    if "--instance" in flags
                    else (self.sha or str(self.checkout))
                )
                self.on_unknown.clear(subject, command)
            return answer
        except (ValueError, OSError, RuntimeError) as exc:
            raise self._unknown(str(exc), subcommand, flags, 0, tail) from exc

    def require_capability(self, capability: str, *, next_command: str | None = None) -> None:
        if not self.manifest.supports(capability):
            raise UnsupportedCapability(self.manifest.app, capability, next_command)

    def start_argv(self, instance: str, release: bool = False) -> list[str]:
        return self._argv(["start"], ["--instance", instance] + (["--release"] if release else []))

    def start_environment(self, deployment) -> dict[str, str]:
        """Extra start-job environment variables; empty for external adapters."""
        return {}

    def describe(self, instance: str) -> Describe:
        return self._answer(Describe, "describe", ["--instance", instance], 30)

    def discover(self) -> Discover:
        self.require_capability("discover")
        return self._answer(Discover, "discover", [], 60)

    def ready(self, instance: str) -> Ready:
        return self._answer(Ready, "ready", ["--instance", instance], 60)

    def retry(self, instance: str) -> Retry:
        self.require_capability("retry")
        return self._answer(Retry, "retry", ["--instance", instance], 60)

    def stop(self, instance: str, *, keep_data: bool = False) -> Stop:
        flags = ["--instance", instance] + (["--keep-data"] if keep_data else [])
        return self._answer(Stop, "stop", flags, 600)

    def recover_check(self, instance: str) -> RecoverCheck:
        self.require_capability("recover")
        return self._answer(RecoverCheck, "recover check", ["--instance", instance], 60)

    def retarget_check(
        self,
        instance: str,
        checkout: Path,
        *,
        namespace: str,
        databases: Mapping[str, str],
        wait: int = 0,
    ) -> RetargetCheck:
        self.require_capability("retarget")
        flags = ["--instance", instance, "--checkout", str(checkout.resolve()), "--wait", str(wait)]
        flags.extend(["--namespace", namespace])
        for role, name in databases.items():
            flags.extend(["--database", f"{role}={name}"])
        return self._answer(RetargetCheck, "retarget check", flags, 60 + wait)

    def retarget_apply(self, instance: str, revision: str) -> RetargetApply:
        self.require_capability("retarget")
        return self._answer(
            RetargetApply,
            "retarget apply",
            ["--instance", instance, "--revision", revision],
            3600,
        )

    def provider_check(self, instance: str) -> ProviderCheck:
        self.require_capability("provider-check")
        return self._answer(ProviderCheck, "provider-check", ["--instance", instance], 60)

    def identity(self) -> Identity:
        self.require_capability("fixtures")
        return self._answer(Identity, "identity", [], 900)

    def fixture_recipe(self, recipe: str) -> FixtureRecipe:
        self.require_capability("fixtures")
        answer = self._answer(FixtureRecipe, "fixture recipe", ["--recipe", recipe], 30)
        if answer.state_file is None:
            command = ["cobox", "deploy", "--rev", self.sha or "HEAD", "--fork", "--source"]
            command.append(str(self.inspection_repository or self.checkout))
            raise RecipeHasNoFixture(recipe, shlex.join(command))
        return answer

    def fixture_inputs(
        self, recipe: str, artifacts: Path | None = None, *, timeout: float = 600
    ) -> FixtureInputs:
        self.require_capability("fixtures")
        flags = ["--recipe", recipe]
        if artifacts is not None:
            flags += ["--artifacts", str(artifacts.resolve())]
        return self._answer(FixtureInputs, "fixture inputs", flags, timeout)

    def fixture_setup(self, artifacts: Path, *, timeout: float) -> FixtureOperation:
        self.require_capability("fixtures")
        return self._answer(
            FixtureOperation, "fixture setup", ["--artifacts", str(artifacts.resolve())], timeout
        )

    def fixture_prepare(
        self,
        instance: str,
        artifacts: Path,
        fixture_id: str,
        *,
        timeout: float,
        resume: bool = False,
        extra: Sequence[str] = (),
    ) -> FixtureOperation:
        self.require_capability("fixtures")
        flags = [
            "--instance",
            instance,
            "--artifacts",
            str(artifacts.resolve()),
            "--fixture-id",
            fixture_id,
        ]
        if resume:
            flags.append("--resume")
        if extra:
            flags.extend(["--", *extra])
        return self._answer(FixtureOperation, "fixture prepare", flags, timeout)

    def fixture_verify(
        self, instance: str, artifacts: Path, *, timeout: float, smoke: bool = False
    ) -> FixtureOperation:
        self.require_capability("fixtures")
        flags = ["--instance", instance, "--artifacts", str(artifacts.resolve())]
        if smoke:
            flags.append("--smoke")
        return self._answer(FixtureOperation, "fixture verify", flags, timeout)

    def fixture_attach_state(self, instance: str, directory: Path) -> FixtureAttachState:
        self.require_capability("fixtures")
        return self._answer(
            FixtureAttachState,
            "fixture attach-state",
            ["--instance", instance, "--dir", str(directory.resolve())],
            60,
        )

    def fixture_evidence(
        self, instance: str, artifacts: Path, databases: Mapping[str, str]
    ) -> FixtureEvidence:
        self.require_capability("fixtures")
        flags = ["--instance", instance, "--artifacts", str(artifacts.resolve())]
        for role, name in databases.items():
            flags.extend(["--database", f"{role}={name}"])
        return self._answer(FixtureEvidence, "fixture evidence", flags, 900)

    def fixture_capture(
        self, instance: str, artifacts: Path, *, timeout: float
    ) -> FixtureOperation:
        self.require_capability("fixtures")
        return self._answer(
            FixtureOperation,
            "fixture capture",
            ["--instance", instance, "--artifacts", str(artifacts.resolve())],
            timeout,
        )

    def fixture_restore(
        self, instance: str, directory: Path, *, timeout: float
    ) -> FixtureOperation:
        self.require_capability("fixtures")
        return self._answer(
            FixtureOperation,
            "fixture restore",
            ["--instance", instance, "--dir", str(directory.resolve())],
            timeout,
        )

    def fixture_check(self, artifacts: Sequence[Path]) -> FixtureCheck:
        self.require_capability("fixtures")
        flags = [arg for path in artifacts for arg in ("--artifacts", str(path.resolve()))]
        return self._answer(FixtureCheck, "fixture check", flags, 120)

    def fixture_check_attached(self, instance: str, artifacts: Path) -> FixtureCheckAttached:
        self.require_capability("fixtures")
        return self._answer(
            FixtureCheckAttached,
            "fixture check-attached",
            ["--instance", instance, "--artifacts", str(artifacts.resolve())],
            900,
        )

    def selftest(self) -> Selftest:
        self.require_capability("selftest")
        return self._answer(Selftest, "selftest", [], 300)
