"""Shared helpers for the local infrastructure fixtures.

The module intentionally only uses the Python standard library so that it can be
imported by the fixture management scripts and by the test suite.
"""

from __future__ import annotations

import getpass
import json
import math
import os
import shlex
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from typing import TypeVar

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Mapping
    from collections.abc import Sequence

T = TypeVar("T")

DEFAULT_TIMEOUT = 60.0
SSH_OPTIONS = (
    "-o",
    "BatchMode=yes",
    "-o",
    "IdentitiesOnly=yes",
    "-o",
    "StrictHostKeyChecking=yes",
    "-o",
    "UserKnownHostsFile={known_hosts}",
    "-o",
    "ConnectTimeout=5",
    "-o",
    "LogLevel=ERROR",
    "-o",
    "PreferredAuthentications=publickey",
    "-o",
    "PasswordAuthentication=no",
)


class FixtureError(RuntimeError):
    """Raised when a fixture lifecycle operation fails."""


class FatalFixtureError(FixtureError):
    """A non-retryable fixture failure that should abort polling immediately."""


@dataclass(frozen=True)
class CommandResult:
    """Result of a bounded subprocess invocation."""

    args: tuple[str, ...]
    returncode: int
    stdout: str
    stderr: str


def state_root() -> Path:
    """Return the per-user root directory for fixture state outside the repo."""
    override = os.environ.get("PYTASK_INFRA_STATE_DIR")
    if override:
        root = Path(override).expanduser()
    else:
        root = Path(tempfile.gettempdir()) / "pytask-infrastructure"
    root.mkdir(parents=True, exist_ok=True)
    restrict_private_path(root, directory=True)
    return root


def _restrict_mode(path: Path, mode: int) -> None:
    """Best-effort POSIX permission restriction on a fixture path."""
    try:
        path.chmod(mode)
    except OSError:  # pragma: no cover - Windows only best effort
        pass


def _windows_permission_tool(name: str) -> str:
    executable = shutil.which(name)
    if executable is None:
        msg = (
            f"{name} not found on PATH; cannot restrict fixture permissions on Windows."
        )
        raise FixtureError(msg)
    return executable


def restrict_private_path(path: Path, *, directory: bool = False) -> None:
    """Restrict a secret file or private directory to the current user."""
    if os.name != "nt":
        _restrict_mode(path, 0o700 if directory else 0o600)
        return
    icacls = _windows_permission_tool("icacls")
    whoami_exe = _windows_permission_tool("whoami")
    whoami = run_command([whoami_exe], timeout=10)
    if whoami.returncode != 0:
        msg = (
            f"whoami failed with exit code {whoami.returncode}; cannot determine "
            "the current user to restrict fixture permissions on Windows."
        )
        raise FixtureError(msg)
    user = whoami.stdout.strip() or os.environ.get("USERNAME") or getpass.getuser()
    if not user:
        msg = "Could not determine the current user to restrict fixture permissions."
        raise FixtureError(msg)
    grant = f"{user}:(OI)(CI)F" if directory else f"{user}:F"
    result = run_command(
        [
            icacls,
            str(path),
            "/inheritance:r",
            "/grant:r",
            grant,
        ],
        timeout=15,
    )
    if result.returncode != 0:
        msg = (
            f"icacls failed with exit code {result.returncode}; cannot restrict "
            "fixture permissions on Windows."
        )
        raise FixtureError(msg)


def ensure_private_dir(path: Path) -> Path:
    """Create a directory with owner-only permissions."""
    path.mkdir(parents=True, exist_ok=True)
    restrict_private_path(path, directory=True)
    return path


def atomic_write_text(path: Path, text: str, mode: int = 0o644) -> None:
    """Atomically write text to ``path`` and set permissions best effort."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(text, encoding="utf-8")
    _restrict_mode(tmp, mode)
    tmp.replace(path)
    _restrict_mode(path, mode)
    if mode == 0o600:
        restrict_private_path(path)


def read_endpoint(path: Path) -> dict[str, object]:
    """Load an endpoint JSON document."""
    if not path.is_file():
        msg = (
            f"Endpoint file {path} does not exist. Start the fixture with the "
            "matching manage.py first."
        )
        raise FixtureError(msg)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        msg = f"Could not read endpoint file {path}: {exc}"
        raise FixtureError(msg) from exc
    if not isinstance(data, dict):
        msg = f"Endpoint file {path} does not contain a JSON object."
        raise FixtureError(msg)
    return data


def format_env_exports(env: Mapping[str, str], *, style: str = "sh") -> str:
    """Render an environment mapping as shell exports or GitHub env lines."""
    lines = []
    for key in sorted(env):
        value = env[key]
        if "\n" in value or "\r" in value:
            msg = f"Environment value for {key} contains a newline."
            raise FixtureError(msg)
        if style == "sh":
            lines.append(f"export {key}={shlex.quote(value)}")
        elif style == "github":
            lines.append(f"{key}={value}")
        else:
            msg = f"Unknown environment output style {style!r}."
            raise FixtureError(msg)
    return "\n".join(lines) + ("\n" if lines else "")


def known_hosts_entry(host: str, port: int, public_key: str) -> str:
    """Build a single ``known_hosts`` entry for ``host``/``port``."""
    pub = " ".join(public_key.strip().split())
    if not pub:
        msg = "Cannot build known_hosts entry from an empty public key."
        raise FixtureError(msg)
    if port == 22:
        return f"{host} {pub}\n"
    return f"[{host}]:{port} {pub}\n"


def ssh_command(
    *,
    host: str,
    port: int,
    user: str,
    identity_file: Path,
    known_hosts_file: Path,
    remote_command: str | None = None,
) -> list[str]:
    """Build a host-key-verifying OpenSSH command line."""
    args = ["ssh"]
    for option in SSH_OPTIONS:
        args.append(option.format(known_hosts=known_hosts_file.as_posix()))
    args.extend(
        [
            "-i",
            str(identity_file),
            "-p",
            str(port),
            f"{user}@{host}",
        ]
    )
    if remote_command is not None:
        args.append(remote_command)
    return args


def run_command(
    args: Sequence[str],
    *,
    timeout: float = DEFAULT_TIMEOUT,
    env: Mapping[str, str] | None = None,
    cwd: Path | str | None = None,
    input_text: str | None = None,
    check: bool = False,
) -> CommandResult:
    """Run a command with a bounded timeout and decoded output."""
    command = [str(arg) for arg in args]
    command_env = dict(os.environ)
    if env:
        command_env.update(env)
    started = time.monotonic()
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
            cwd=str(cwd) if cwd is not None else None,
            input=input_text,
        )
    except subprocess.TimeoutExpired as exc:
        elapsed = time.monotonic() - started
        msg = (
            f"Command timed out after {timeout:.1f}s (elapsed {elapsed:.1f}s): "
            f"{shlex.join(command)}"
        )
        raise FixtureError(msg) from exc
    except OSError as exc:
        msg = f"Could not execute {shlex.join(command)}: {exc}"
        raise FixtureError(msg) from exc
    result = CommandResult(
        args=tuple(command),
        returncode=completed.returncode,
        stdout=completed.stdout or "",
        stderr=completed.stderr or "",
    )
    if check and result.returncode != 0:
        msg = (
            f"Command failed with exit code {result.returncode}: "
            f"{shlex.join(command)}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        raise FixtureError(msg)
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
    """Run a remote command over OpenSSH with pinned host key verification."""
    args = ssh_command(
        host=host,
        port=port,
        user=user,
        identity_file=identity_file,
        known_hosts_file=known_hosts_file,
        remote_command=remote_command,
    )
    return run_command(args, timeout=timeout, check=check)


def poll_until(
    predicate: Callable[[], T | None],
    *,
    timeout: float,
    interval: float = 1.0,
    description: str = "condition",
) -> T:
    """Poll ``predicate`` until it returns a truthy value or the deadline passes."""
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while True:
        try:
            value = predicate()
        except FatalFixtureError:
            raise
        except FixtureError as exc:
            last_error = exc
            value = None
        if value:
            return value
        now = time.monotonic()
        if now >= deadline:
            detail = f" Last error: {last_error}" if last_error else ""
            msg = f"Timed out after {timeout:.1f}s waiting for {description}.{detail}"
            raise FixtureError(msg)
        time.sleep(min(interval, max(0.0, deadline - now)))


def parse_sinfo_node_states(output: str) -> dict[str, str]:
    """Parse ``sinfo -h -N -o '%n %t'`` output into a node->state mapping."""
    states: dict[str, str] = {}
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        node, state = parts[0], parts[1].rstrip("*~#!$%^&")
        states[node] = state.lower()
    return states


def node_health_problems(
    states: Mapping[str, str],
    expected_nodes: Sequence[str],
) -> list[str]:
    """Return human-readable health problems for expected Slurm compute nodes."""
    problems: list[str] = []
    bad_states = {
        "down",
        "drain",
        "draining",
        "fail",
        "failing",
        "future",
        "invalid",
        "unknown",
    }
    for node in expected_nodes:
        state = states.get(node)
        if state is None:
            problems.append(f"node {node} is missing from sinfo output")
        elif state in bad_states:
            problems.append(f"node {node} is in unhealthy state {state}")
    return problems


def parse_positive_float(value: str) -> float:
    """Parse a positive finite timeout value from a CLI argument."""
    try:
        parsed = float(value)
    except ValueError as exc:
        msg = f"Invalid timeout {value!r}: expected a number of seconds."
        raise FixtureError(msg) from exc
    if not math.isfinite(parsed) or parsed <= 0:
        msg = f"Invalid timeout {value!r}: must be a finite value greater than zero."
        raise FixtureError(msg)
    return parsed
