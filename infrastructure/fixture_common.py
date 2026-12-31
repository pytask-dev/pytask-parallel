"""Shared stdlib-only helpers for the local infrastructure fixtures."""

from __future__ import annotations

import contextlib
import getpass
import math
import os
import shlex
import shutil
import stat
import subprocess
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing import NoReturn
from typing import TypeVar

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Mapping
    from collections.abc import Sequence
    from pathlib import Path

T = TypeVar("T")
DEFAULT_TIMEOUT = 60.0
SSH_OPTIONS = (
    ("-o", "BatchMode=yes"),
    ("-o", "IdentitiesOnly=yes"),
    ("-o", "StrictHostKeyChecking=yes"),
    ("-o", "UserKnownHostsFile={known_hosts}"),
    ("-o", "ConnectTimeout=5"),
    ("-o", "LogLevel=ERROR"),
    ("-o", "PreferredAuthentications=publickey"),
    ("-o", "PasswordAuthentication=no"),
)


class FixtureError(RuntimeError):
    """Raised when a fixture lifecycle operation fails."""


@dataclass(frozen=True)
class CommandResult:
    """Result of a bounded subprocess invocation."""

    args: tuple[str, ...]
    returncode: int
    stdout: str
    stderr: str


def _fail(message: str) -> NoReturn:
    raise FixtureError(message)


def _restrict_mode(path: Path, mode: int) -> None:
    try:
        path.chmod(mode)
        actual = stat.S_IMODE(path.stat().st_mode)
    except OSError as exc:
        _fail(f"Could not set private permissions {oct(mode)} on {path}: {exc}")
    if actual != mode:
        _fail(
            f"Private permissions for {path} are {oct(actual)}, expected {oct(mode)}."
        )


def _windows_acl_trustees(output: str, path: Path) -> list[str]:
    candidates = {str(path).replace("\\", "/").casefold()}
    with contextlib.suppress(OSError):
        candidates.add(str(path.resolve()).replace("\\", "/").casefold())
    trustees = []
    for raw in output.splitlines():
        line = raw.strip()
        if not line or ":(" not in line:
            continue
        head = line.split(":(", 1)[0].strip()
        normalized = head.replace("\\", "/")
        for candidate in candidates:
            if normalized.casefold().startswith(candidate):
                head = head[len(candidate) :].strip()
                break
        if head:
            trustees.append(head)
    return trustees


def _restrict_windows(path: Path, *, directory: bool) -> None:
    def tool(name: str) -> str:
        executable = shutil.which(name)
        if executable is None:
            _fail(f"{name} not found on PATH; cannot restrict Windows permissions.")
        return executable

    icacls, whoami_exe = tool("icacls"), tool("whoami")
    whoami = run_command([whoami_exe], timeout=10)
    if whoami.returncode != 0:
        _fail(f"whoami failed with exit code {whoami.returncode}.")
    user = whoami.stdout.strip() or os.environ.get("USERNAME") or getpass.getuser()
    if not user:
        _fail("Could not determine the current user to restrict fixture permissions.")
    grant = f"{user}:(OI)(CI)F" if directory else f"{user}:F"
    for command in (
        [icacls, str(path), "/reset"],
        [icacls, str(path), "/inheritance:r", "/grant:r", grant],
    ):
        result = run_command(command, timeout=15)
        if result.returncode != 0:
            _fail(f"icacls failed with exit code {result.returncode}.")
    verify = run_command([icacls, str(path)], timeout=15)
    if verify.returncode != 0:
        _fail(f"icacls verification failed with exit code {verify.returncode}.")
    trustees = _windows_acl_trustees(verify.stdout, path)
    if not trustees or any(t.casefold() != user.casefold() for t in trustees):
        _fail(f"ACL verification failed for {path}: not restricted to current user.")


def restrict_private_path(path: Path, *, directory: bool = False) -> None:
    if os.name == "nt":
        _restrict_windows(path, directory=directory)
    else:
        _restrict_mode(path, 0o700 if directory else 0o600)


def ensure_private_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    restrict_private_path(path, directory=True)
    return path


def atomic_write_text(path: Path, text: str, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    private = mode & 0o077 == 0

    def apply(target: Path) -> None:
        if private:
            restrict_private_path(target)
        else:
            with contextlib.suppress(OSError):
                target.chmod(mode)

    try:
        if private:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(text)
        else:
            tmp.write_text(text, encoding="utf-8")
        apply(tmp)
        tmp.replace(path)
        apply(path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink(missing_ok=True)
        raise


def remove_path_verified(path: Path) -> None:
    if not path.exists() and not path.is_symlink():
        return
    try:
        if path.is_symlink() or path.is_file():
            path.unlink()
        else:
            shutil.rmtree(path)
    except OSError as exc:
        _fail(f"Could not remove fixture path {path}: {exc}")
    if path.exists() or path.is_symlink():
        _fail(f"Fixture path {path} still exists after removal.")


def format_env_exports(env: Mapping[str, str], *, style: str = "sh") -> str:
    if style not in {"sh", "github"}:
        _fail(f"Unknown environment output style {style!r}.")
    lines = []
    for key in sorted(env):
        value = env[key]
        if "\n" in value or "\r" in value:
            _fail(f"Environment value for {key} contains a newline.")
        lines.append(
            f"export {key}={shlex.quote(value)}" if style == "sh" else f"{key}={value}"
        )
    return "\n".join(lines) + ("\n" if lines else "")


def known_hosts_entry(host: str, port: int, public_key: str) -> str:
    pub = " ".join(public_key.strip().split())
    if not pub:
        _fail("Cannot build known_hosts entry from an empty public key.")
    return f"{host} {pub}\n" if port == 22 else f"[{host}]:{port} {pub}\n"


def ssh_command(
    *,
    host: str,
    port: int,
    user: str,
    identity_file: Path,
    known_hosts_file: Path,
    remote_command: str | None = None,
) -> list[str]:
    args = ["ssh"]
    for flag, value in SSH_OPTIONS:
        args.extend([flag, value.format(known_hosts=known_hosts_file.as_posix())])
    args.extend(["-i", str(identity_file), "-p", str(port), f"{user}@{host}"])
    if remote_command is not None:
        args.append(remote_command)
    return args


def run_command(
    args: Sequence[str],
    *,
    timeout: float = DEFAULT_TIMEOUT,
    env: Mapping[str, str] | None = None,
    check: bool = False,
) -> CommandResult:
    command = [str(arg) for arg in args]
    command_env = {**os.environ, **(env or {})}
    try:
        completed = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            env=command_env,
        )
    except subprocess.TimeoutExpired:
        _fail(f"Command timed out after {timeout:.1f}s: {shlex.join(command)}")
    except OSError as exc:
        _fail(f"Could not execute {shlex.join(command)}: {exc}")
    result = CommandResult(
        tuple(command),
        completed.returncode,
        completed.stdout or "",
        completed.stderr or "",
    )
    if check and result.returncode != 0:
        _fail(
            f"Command failed with exit code {result.returncode}: "
            f"{shlex.join(command)}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    return result


def run_ssh(
    *,
    host: str,
    port: int,
    user: str,
    identity_file: Path,
    known_hosts_file: Path,
    remote_command: str,
    timeout: float = 20.0,
    check: bool = True,
) -> CommandResult:
    return run_command(
        ssh_command(
            host=host,
            port=port,
            user=user,
            identity_file=identity_file,
            known_hosts_file=known_hosts_file,
            remote_command=remote_command,
        ),
        timeout=timeout,
        check=check,
    )


def poll_until(
    predicate: Callable[[], T | None],
    *,
    timeout: float,
    interval: float = 1.0,
    description: str = "condition",
) -> T:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while True:
        try:
            value = predicate()
        except FixtureError as exc:
            last_error = exc
            value = None
        if value:
            return value
        now = time.monotonic()
        if now >= deadline:
            detail = f" Last error: {last_error}" if last_error else ""
            _fail(f"Timed out after {timeout:.1f}s waiting for {description}.{detail}")
        time.sleep(min(interval, max(0.0, deadline - now)))


def parse_sinfo_node_states(output: str) -> dict[str, str]:
    states: dict[str, str] = {}
    for raw_line in output.splitlines():
        parts = raw_line.strip().split()
        if len(parts) >= 2:
            states[parts[0]] = parts[1].rstrip("*~#!$%^&").lower()
    return states


def node_health_problems(
    states: Mapping[str, str], expected_nodes: Sequence[str]
) -> list[str]:
    bad = {
        "down",
        "drain",
        "draining",
        "fail",
        "failing",
        "future",
        "invalid",
        "unknown",
    }
    problems: list[str] = []
    for node in expected_nodes:
        state = states.get(node)
        if state is None:
            problems.append(f"node {node} is missing from sinfo output")
        elif state in bad:
            problems.append(f"node {node} is in unhealthy state {state}")
    return problems


def parse_positive_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError:
        _fail(f"Invalid timeout {value!r}: expected a number of seconds.")
    if not math.isfinite(parsed) or parsed <= 0:
        _fail(f"Invalid timeout {value!r}: must be a finite value greater than zero.")
    return parsed
