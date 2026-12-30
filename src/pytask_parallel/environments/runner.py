"""Run external provisioning commands with cancellation and logging."""

from __future__ import annotations

import contextlib
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing import Any
from typing import Protocol

from pytask_parallel.environments.errors import ProvisioningError

if TYPE_CHECKING:
    from collections.abc import Mapping
    from collections.abc import Sequence
    from pathlib import Path
    from threading import Event

__all__ = [
    "CommandResult",
    "CommandRunner",
    "LocalRunner",
    "redact_environment",
    "redact_text",
    "tail_file",
]

_SENSITIVE_FLAGS = frozenset(
    {
        "--access-key",
        "--access-token",
        "--api-key",
        "--api-token",
        "--auth-token",
        "--client-secret",
        "--credential",
        "--credentials",
        "--extra-index-url",
        "--index-url",
        "--key",
        "--passphrase",
        "--passwd",
        "--password",
        "--private-key",
        "--refresh-token",
        "--secret",
        "--token",
    }
)
_QUOTED_OR_WORD = r"""(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\s"'&#;,]+)"""
_URL_CREDENTIALS = re.compile(r"(://)[^/@\s]+@")
_URL_QUERY_SECRETS = re.compile(
    r"(?i)([?&#;](?:[^=&#;\s]*[_-])?"
    r"(?:token|password|passwd|passphrase|pwd|key|secret|auth|credentials?|"
    r"signature)(?:[_-][^=&#;\s]*)?=)"
    r'(?:"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|[^&#;\s]+)'
)
_SENSITIVE_ARGUMENT_PATTERN = re.compile(
    r"(?i)(--(?:api[-_]?key|api[-_]?token|auth[-_]?token|access[-_]?key|"
    r"access[-_]?token|client[-_]?secret|credential|credentials|passphrase|"
    r"password|passwd|refresh[-_]?token|private[-_]?key|"
    r"token|secret|key)(?:=|\s+))"
    rf"({_QUOTED_OR_WORD})"
)
_SENSITIVE_ASSIGNMENT_PATTERN = re.compile(
    r"(?<![A-Za-z0-9_.-])([A-Za-z_][A-Za-z0-9_.-]*)(\s*=\s*)"
    rf"({_QUOTED_OR_WORD})"
)
_SENSITIVE_ENV_PATTERN = re.compile(
    r"(?i)(?:^|_)(?:token|secret|password|passwd|passphrase|pwd|credential|"
    r"credentials|key|apikey|accesskey|privatekey|auth|cookie|signature)(?:_|$)"
    r"|(?:password|passwd|passphrase|secret|token|credentials?|pwd)$"
)


def _redact_assignments(text: str) -> str:
    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if not _is_sensitive_environment_variable(name):
            return match.group(0)
        return f"{name}{match.group(2)}***"

    return _SENSITIVE_ASSIGNMENT_PATTERN.sub(replace, text)


def _redact_text(text: str) -> str:
    redacted = _URL_CREDENTIALS.sub(r"\1***@", text)
    redacted = _URL_QUERY_SECRETS.sub(r"\1***", redacted)
    redacted = _SENSITIVE_ARGUMENT_PATTERN.sub(r"\1***", redacted)
    return _redact_assignments(redacted)


def redact_text(text: str) -> str:
    """Redact credentials and secret argument values from user-visible text."""
    return _redact_text(text)


def _is_sensitive_environment_variable(name: str) -> bool:
    return _SENSITIVE_ENV_PATTERN.search(name) is not None


def redact_environment(environment: Mapping[str, object]) -> dict[str, str]:
    """Redact secret environment variables and credential values."""
    redacted: dict[str, str] = {}
    for key, value in sorted(environment.items(), key=lambda item: str(item[0])):
        name = str(key)
        if _is_sensitive_environment_variable(name):
            redacted[name] = "***"
        else:
            redacted[name] = redact_text(str(value))
    return redacted


@dataclass(frozen=True)
class CommandResult:
    """Captured result of one external command."""

    returncode: int
    output: str


class CommandRunner(Protocol):
    """Minimal process runner used by environment providers."""

    def run(  # noqa: PLR0913
        self,
        argv: Sequence[str],
        *,
        cwd: Path | None = None,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
        cancel: Event | None = None,
        log: Path | None = None,
    ) -> CommandResult:
        """Run ``argv`` and capture its combined output."""
        ...


def _append_log(log: Path | None, text: str) -> None:
    if log is None:
        return
    try:
        log.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        descriptor = os.open(log, flags, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            stream.write(redact_text(text))
            if text and not text.endswith("\n"):
                stream.write("\n")
    except OSError:
        return


def _redact_argv(argv: Sequence[str]) -> list[str]:
    redacted: list[str] = []
    hide_next = False
    for raw in argv:
        argument = str(raw)
        if hide_next:
            redacted.append("***")
            hide_next = False
            continue
        if argument in _SENSITIVE_FLAGS:
            redacted.append(argument)
            hide_next = True
            continue
        if argument.startswith("--") and "=" in argument:
            key = argument.partition("=")[0]
            if key in _SENSITIVE_FLAGS:
                redacted.append(f"{key}=***")
                continue
        redacted.append(redact_text(argument))
    return redacted


def _format_command(argv: Sequence[str]) -> str:
    return "$ " + " ".join(shlex.quote(str(part)) for part in argv)


def _tail_output(output: str, lines: int = 20) -> str | None:
    if not output:
        return None
    tail = "\n".join(output.splitlines()[-lines:])
    return tail or None


def _terminate_process_tree(process: subprocess.Popen[str]) -> None:
    if process.poll() is not None:
        return
    if sys.platform == "win32":
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            subprocess.run(  # noqa: S603
                [  # noqa: S607
                    "taskkill",
                    "/T",
                    "/F",
                    "/PID",
                    str(process.pid),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=10,
            )
        if process.poll() is None:
            with contextlib.suppress(OSError):
                process.kill()
        return
    try:
        os.killpg(os.getpgid(process.pid), signal.SIGTERM)
    except (OSError, ProcessLookupError):
        with contextlib.suppress(OSError):
            process.terminate()
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(process.pid), signal.SIGKILL)
        except (OSError, ProcessLookupError):
            with contextlib.suppress(OSError):
                process.kill()


class LocalRunner:
    """Execute commands locally as isolated process groups."""

    def run(  # noqa: C901, PLR0912, PLR0913, PLR0915
        self,
        argv: Sequence[str],
        *,
        cwd: Path | None = None,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
        cancel: Event | None = None,
        log: Path | None = None,
    ) -> CommandResult:
        """Execute ``argv`` without a shell and capture combined output."""
        command = [str(part) for part in argv]
        merged_env = dict(os.environ)
        if env is not None:
            merged_env.update({str(key): str(value) for key, value in env.items()})

        _append_log(log, _format_command(_redact_argv(command)))
        if cancel is not None and cancel.is_set():
            _append_log(log, "[cancelled before start]")
            msg = "Command was cancelled before it started."
            code = "PYTASK-ENV-131"
            raise ProvisioningError(
                code,
                msg,
                phase="prepare",
                log_path=log,
                remediation="Retry the environment preparation.",
            )

        popen_kwargs: dict[str, Any] = {
            "cwd": str(cwd) if cwd is not None else None,
            "env": merged_env,
            "shell": False,
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.STDOUT,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "bufsize": 1,
        }
        if sys.platform == "win32":
            popen_kwargs["creationflags"] = getattr(
                subprocess, "CREATE_NEW_PROCESS_GROUP", 0
            )
        else:
            popen_kwargs["start_new_session"] = True

        try:
            process = subprocess.Popen(  # noqa: S603
                command, **popen_kwargs
            )
        except OSError as error:
            executable = command[0] if command else ""
            output = f"Failed to start {executable!r}: {error}"
            _append_log(log, output)
            return CommandResult(returncode=127, output=output)

        chunks: list[str] = []

        def _read_output() -> None:
            stream = process.stdout
            if stream is None:
                return
            try:
                chunks.extend(iter(stream.readline, ""))
            finally:
                stream.close()

        reader = threading.Thread(target=_read_output, daemon=True)
        reader.start()

        timed_out = False
        cancelled = False
        deadline = None if timeout is None else time.monotonic() + timeout
        try:
            while process.poll() is None:
                if cancel is not None and cancel.is_set():
                    cancelled = True
                    _terminate_process_tree(process)
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    timed_out = True
                    _terminate_process_tree(process)
                    break
                time.sleep(0.05)
            if not cancelled and not timed_out:
                process.wait()
        finally:
            if process.poll() is None:
                _terminate_process_tree(process)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    process.wait(timeout=5)
            reader.join(timeout=5)

        redacted_output = redact_text("".join(chunks))
        output = redacted_output
        if output:
            _append_log(log, output)
        if timed_out:
            _append_log(log, f"[timed out after {timeout} seconds]")
            msg = f"Command timed out after {timeout} seconds."
            code = "PYTASK-ENV-131"
            raise ProvisioningError(
                code,
                msg,
                phase="prepare",
                log_path=log,
                details=_tail_output(output),
                remediation=(
                    "Increase the timeout, check network access, or run the "
                    "command manually."
                ),
            )
        if cancelled:
            _append_log(log, "[cancelled]")
            msg = "Command was cancelled."
            code = "PYTASK-ENV-131"
            raise ProvisioningError(
                code,
                msg,
                phase="prepare",
                log_path=log,
                details=_tail_output(output),
                remediation="Retry the environment preparation.",
            )
        returncode = process.returncode if process.returncode is not None else -1
        if returncode != 0:
            _append_log(log, f"[exit code {returncode}]")
        return CommandResult(returncode=returncode, output=output)


def tail_file(path: Path, lines: int = 20) -> str:
    """Return the last ``lines`` of a log file, or an empty string."""
    if lines <= 0:
        return ""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    return "\n".join(text.splitlines()[-lines:])
