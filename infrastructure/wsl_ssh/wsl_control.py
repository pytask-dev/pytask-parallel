#!/usr/bin/env python3
"""Linux-side controller for the nonprivileged WSL2 SSH fixture.

This script runs inside WSL using the system Python 3.10 interpreter and only
depends on the Python standard library plus the repository's stdlib-only
``infrastructure.tool_pins`` helper. It prepares a user-local Python 3.12
toolchain with pinned/checksum-verified uv and pixi, installs asyncssh into an
isolated virtual environment, starts the SSH endpoint on 127.0.0.1, and manages
its lifecycle.
"""

from __future__ import annotations

import argparse
import contextlib
import getpass
import json
import os
import re
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
from datetime import datetime
from datetime import timezone
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from infrastructure.tool_pins import UV_VERSION  # noqa: E402
from infrastructure.tool_pins import ToolArtifactError  # noqa: E402
from infrastructure.tool_pins import artifact_for  # noqa: E402
from infrastructure.tool_pins import ensure_cached_artifact  # noqa: E402
from infrastructure.tool_pins import install_artifact_binaries  # noqa: E402

DEFAULT_PORT = 22223
DEFAULT_STATE_DIR = "/tmp/pytask-infrastructure/wsl_ssh"
DEFAULT_PYTHON_VERSION = "3.12"
PUBLIC_KEY_RE = re.compile(
    r"^(?:ssh-ed25519|ssh-rsa|ecdsa-sha2-nistp(?:256|384|521)) "
    r"[A-Za-z0-9+/=]+(?: [^\r\n]*)?$"
)
WORKSPACE_MARKER = ".pytask-wsl-ssh-workspace"
WORKSPACE_MARKER_TEXT = "owned by pytask local infrastructure fixture\n"


class ControlError(RuntimeError):
    """Raised when a WSL fixture operation fails."""


def _terminate_process_group(
    process: subprocess.Popen[str] | subprocess.Popen[bytes],
) -> None:
    killpg = getattr(os, "killpg", None)
    if killpg is not None:
        with contextlib.suppress(OSError):
            killpg(process.pid, signal.SIGTERM)
    else:  # pragma: no cover - WSL is POSIX
        with contextlib.suppress(OSError):
            process.terminate()
    try:
        process.wait(timeout=2.0)
    except subprocess.TimeoutExpired:
        pass
    sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
    if killpg is not None:
        with contextlib.suppress(OSError):
            killpg(process.pid, sigkill)
    if process.poll() is None:
        with contextlib.suppress(OSError):
            process.kill()
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            process.wait(timeout=2.0)


def _run(
    args: list[str],
    *,
    timeout: float,
    env: dict[str, str] | None = None,
    cwd: Path | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    if timeout <= 0:
        msg = f"Command timeout budget exhausted: {' '.join(args)}"
        raise ControlError(msg)
    try:
        process = subprocess.Popen(
            args,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
            cwd=str(cwd) if cwd else None,
            start_new_session=True,
        )
    except OSError as exc:
        msg = f"Could not execute {' '.join(args)}: {exc}"
        raise ControlError(msg) from exc
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        _terminate_process_group(process)
        with contextlib.suppress(Exception):
            process.communicate(timeout=5)
        msg = f"Command timed out after {timeout:.1f}s: {' '.join(args)}"
        raise ControlError(msg) from exc
    result = subprocess.CompletedProcess(
        args,
        process.returncode,
        stdout or "",
        stderr or "",
    )
    if check and result.returncode != 0:
        msg = (
            f"Command failed ({result.returncode}): {' '.join(args)}\n"
            f"stdout:\n{result.stdout[-2000:]}\nstderr:\n{result.stderr[-2000:]}"
        )
        raise ControlError(msg)
    return result


def _remaining_budget(
    deadline: float | None,
    timeout: float,
    *,
    cap: float | None = None,
    step: str = "operation",
) -> float:
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            msg = f"WSL fixture timeout budget exhausted before {step}."
            raise ControlError(msg)
    else:
        remaining = timeout
    if cap is not None:
        remaining = min(remaining, cap)
    if remaining <= 0:
        msg = f"WSL fixture timeout budget exhausted before {step}."
        raise ControlError(msg)
    return remaining


def _atomic_write(path: Path, text: str, mode: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
    finally:
        os.chmod(tmp, mode)
    tmp.replace(path)


def _ensure_private_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    os.chmod(path, 0o700)
    return path


def _tail(path: Path, limit: int = 4000) -> str:
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    return text[-limit:]


def _artifact_cache_dir() -> Path:
    return Path.home() / ".cache" / "pytask-infrastructure" / "artifacts"


def _install_pinned_tool(tool: str, timeout: float) -> dict[str, Path]:
    artifact = artifact_for(tool)
    cache_dir = _artifact_cache_dir()
    archive = ensure_cached_artifact(
        artifact,
        cache_dir,
        timeout=min(timeout, 180.0),
    )
    bin_dir = Path.home() / ".local" / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        os.chmod(bin_dir, 0o755)
    return install_artifact_binaries(artifact, archive, bin_dir)


def _find_or_install_uv(
    state_dir: Path,
    timeout: float,
    *,
    deadline: float | None = None,
) -> Path:
    del state_dir
    local_uv = Path.home() / ".local" / "bin" / "uv"
    if local_uv.is_file() and os.access(local_uv, os.X_OK):
        return local_uv

    candidates: list[str] = []
    env_uv = os.environ.get("PYTASK_UV_BIN")
    if env_uv:
        candidates.append(env_uv)
    found = shutil.which("uv")
    if found:
        candidates.append(found)
    geteuid = getattr(os, "geteuid", None)
    for candidate in candidates:
        if geteuid is None:
            break
        source = Path(candidate)
        try:
            info = source.lstat()
        except OSError:
            continue
        trusted = (
            stat.S_ISREG(info.st_mode)
            and info.st_uid == geteuid()
            and not info.st_mode & 0o022
            and os.access(source, os.X_OK)
        )
        if trusted:
            local_uv.parent.mkdir(parents=True, exist_ok=True)
            os.chmod(local_uv.parent, 0o755)
            tmp = local_uv.with_name(f".uv.{os.getpid()}.tmp")
            shutil.copy2(source, tmp)
            os.chmod(tmp, 0o755)
            tmp.replace(local_uv)
            return local_uv

    try:
        installed = _install_pinned_tool(
            "uv",
            _remaining_budget(
                deadline,
                timeout,
                cap=180.0,
                step="uv installation",
            ),
        )
    except (ToolArtifactError, OSError) as exc:
        msg = (
            f"Could not install pinned uv {UV_VERSION} into {local_uv.parent}; "
            "provide a trusted local uv or allow access to GitHub releases.\n"
            f"{exc}"
        )
        raise ControlError(msg) from exc
    uv = installed.get("uv")
    if uv is None or not (uv.is_file() and os.access(uv, os.X_OK)):
        msg = f"Pinned uv {UV_VERSION} extraction did not create {local_uv}."
        raise ControlError(msg)
    return uv


def _ensure_pixi(
    state_dir: Path,
    timeout: float,
    *,
    deadline: float | None = None,
) -> None:
    """Best-effort user-local pixi installation for environment-management tests."""
    del state_dir
    pixi = Path.home() / ".local" / "bin" / "pixi"
    if pixi.is_file() and os.access(pixi, os.X_OK):
        return
    try:
        _install_pinned_tool(
            "pixi",
            _remaining_budget(
                deadline,
                timeout,
                cap=180.0,
                step="pixi installation",
            ),
        )
    except (ControlError, ToolArtifactError, OSError):
        pass


def _ensure_symlink(link: Path, target: Path) -> None:
    if link.is_symlink() or link.exists():
        try:
            if link.resolve() == target.resolve():
                return
        except OSError:
            pass
        link.unlink()
    os.symlink(str(target), str(link))


def _prepare_toolchain(
    state_dir: Path,
    python_version: str,
    timeout: float,
    *,
    deadline: float | None = None,
) -> dict[str, str]:
    if deadline is None:
        deadline = time.monotonic() + timeout
    _remaining_budget(deadline, timeout, step="toolchain preparation")
    uv = _find_or_install_uv(state_dir, timeout, deadline=deadline)
    uv_env = os.environ.copy()
    uv_env.setdefault("UV_CACHE_DIR", str(Path.home() / ".cache" / "uv"))
    try:
        _run(
            [str(uv), "python", "install", python_version],
            timeout=_remaining_budget(
                deadline, timeout, cap=timeout, step="Python installation"
            ),
            env=uv_env,
        )
        found = _run(
            [str(uv), "python", "find", python_version],
            timeout=_remaining_budget(
                deadline, timeout, cap=30.0, step="Python discovery"
            ),
            env=uv_env,
        )
    except ControlError as exc:
        msg = (
            f"Could not prepare Python {python_version} with uv in WSL. "
            "Ensure network access to PyPI/uv Python builds is available.\n"
            f"{exc}"
        )
        raise ControlError(msg) from exc
    lines = [line.strip() for line in found.stdout.splitlines() if line.strip()]
    if not lines:
        msg = f"uv python find {python_version} returned no path."
        raise ControlError(msg)
    base_python = Path(lines[-1])
    if not base_python.is_file():
        msg = f"Resolved Python interpreter {base_python} does not exist."
        raise ControlError(msg)

    venv_dir = state_dir / "venv"
    venv_python = venv_dir / "bin" / "python"
    venv_ok = False
    if venv_python.is_file():
        probe = _run(
            [str(venv_python), "-c", "import sys; print(sys.version_info[:2])"],
            timeout=_remaining_budget(deadline, timeout, cap=15.0, step="venv probe"),
            check=False,
        )
        venv_ok = probe.returncode == 0
    if not venv_ok:
        if venv_dir.exists():
            shutil.rmtree(venv_dir)
        _run(
            [str(uv), "venv", "--python", str(base_python), str(venv_dir)],
            timeout=_remaining_budget(
                deadline, timeout, cap=120.0, step="venv creation"
            ),
            env=uv_env,
        )
    import_probe = _run(
        [str(venv_python), "-c", "import asyncssh"],
        timeout=_remaining_budget(deadline, timeout, cap=20.0, step="asyncssh probe"),
        check=False,
    )
    if import_probe.returncode != 0:
        _run(
            [
                str(uv),
                "pip",
                "install",
                "--python",
                str(venv_python),
                "asyncssh>=2.14,<3",
            ],
            timeout=_remaining_budget(
                deadline, timeout, cap=240.0, step="asyncssh installation"
            ),
            env=uv_env,
        )
        import_probe = _run(
            [str(venv_python), "-c", "import asyncssh"],
            timeout=_remaining_budget(
                deadline, timeout, cap=20.0, step="asyncssh probe"
            ),
            check=False,
        )
        if import_probe.returncode != 0:
            msg = f"asyncssh is not importable from {venv_python}."
            raise ControlError(msg)

    _ensure_pixi(state_dir, timeout, deadline=deadline)
    bin_dir = _ensure_private_dir(state_dir / "bin")
    _ensure_symlink(bin_dir / "python", base_python)
    _ensure_symlink(bin_dir / "python3", base_python)
    _ensure_symlink(bin_dir / f"python{python_version}", base_python)
    _ensure_symlink(bin_dir / "uv", uv)
    uvx = uv.with_name("uvx")
    if uvx.is_file():
        _ensure_symlink(bin_dir / "uvx", uvx)
    pixi = Path.home() / ".local" / "bin" / "pixi"
    if pixi.is_file() and os.access(pixi, os.X_OK):
        _ensure_symlink(bin_dir / "pixi", pixi)
    python_version_output = _run(
        [str(base_python), "--version"],
        timeout=_remaining_budget(
            deadline, timeout, cap=15.0, step="Python version check"
        ),
    ).stdout.strip()
    return {
        "uv_path": str(uv),
        "base_python": str(base_python),
        "venv_python": str(venv_python),
        "python_version": python_version_output,
        "bin_dir": str(bin_dir),
        "pixi_path": str(pixi) if pixi.is_file() else "",
    }


def _validate_public_key(public_key: str) -> str:
    key = public_key.strip()
    if "\n" in key or "\r" in key:
        msg = "Client public key must be a single line."
        raise ControlError(msg)
    if not PUBLIC_KEY_RE.match(key):
        msg = "Client public key is not a valid OpenSSH ed25519/rsa/ecdsa key line."
        raise ControlError(msg)
    return key


def _ensure_host_key(
    state_dir: Path,
    *,
    timeout: float = 30.0,
    deadline: float | None = None,
) -> tuple[Path, str, str]:
    ssh_keygen = shutil.which("ssh-keygen")
    if ssh_keygen is None:
        msg = "ssh-keygen is not available in WSL (install openssh-client)."
        raise ControlError(msg)
    host_key = state_dir / "ssh_host_ed25519_key"
    host_pub = state_dir / "ssh_host_ed25519_key.pub"
    if not (host_key.is_file() and host_pub.is_file()):
        host_key.unlink(missing_ok=True)
        host_pub.unlink(missing_ok=True)
        _run(
            [
                ssh_keygen,
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-C",
                "pytask-wsl-ssh-fixture",
                "-f",
                str(host_key),
            ],
            timeout=_remaining_budget(
                deadline, timeout, cap=20.0, step="host key generation"
            ),
        )
        os.chmod(host_key, 0o600)
        os.chmod(host_pub, 0o644)
    fingerprint_result = _run(
        [ssh_keygen, "-lf", str(host_pub)],
        timeout=_remaining_budget(
            deadline, timeout, cap=15.0, step="host key fingerprint"
        ),
    )
    parts = fingerprint_result.stdout.strip().split()
    fingerprint = parts[1] if len(parts) > 1 else fingerprint_result.stdout.strip()
    return host_key, host_pub.read_text(encoding="utf-8").strip(), fingerprint


def _linux_user(timeout: float = 10.0) -> str:
    try:
        user = _run(["id", "-un"], timeout=timeout).stdout.strip()
    except ControlError:
        user = ""
    if not user:
        user = getpass.getuser().strip()
    if not user:
        msg = "Could not determine the WSL Linux user via id -un."
        raise ControlError(msg)
    return user


def _resolve_user(
    explicit: str | None,
    *,
    timeout: float = 10.0,
) -> tuple[str, str]:
    linux_user = _linux_user(timeout=timeout)
    ssh_user = explicit.strip() if explicit and explicit.strip() else linux_user
    return ssh_user, linux_user


def _is_server_pid(pid: int) -> bool:
    if pid <= 0:
        return False
    cmdline_path = Path(f"/proc/{pid}/cmdline")
    try:
        raw = cmdline_path.read_bytes()
    except OSError:
        return False
    return b"wsl_server.py" in raw


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        stat_text = stat_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return True
    try:
        state = stat_text.rsplit(")", 1)[1].split()[0]
    except (IndexError, ValueError):
        return True
    return state != "Z"


def _server_document(state_dir: Path) -> dict[str, Any] | None:
    path = state_dir / "server.json"
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def _document_pid(document: dict[str, Any] | None) -> int | None:
    if not document:
        return None
    raw = document.get("pid")
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        pid = raw
    elif isinstance(raw, str):
        try:
            pid = int(raw)
        except ValueError:
            return None
    else:
        return None
    return pid if pid > 0 else None


def _pid_file(state_dir: Path) -> int | None:
    path = state_dir / "server.pid"
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    try:
        pid = int(raw)
    except ValueError:
        return None
    return pid if pid > 0 else None


def _candidate_server_pids(state_dir: Path) -> list[int]:
    candidates = [
        _document_pid(_server_document(state_dir)),
        _pid_file(state_dir),
    ]
    pids: list[int] = []
    for pid in candidates:
        if pid is not None and pid not in pids and _is_server_pid(pid):
            pids.append(pid)
    return pids


def _stop_server(state_dir: Path) -> dict[str, Any]:
    pids = _candidate_server_pids(state_dir)
    metadata_existed = (state_dir / "server.json").exists() or (
        state_dir / "server.pid"
    ).exists()
    killpg = getattr(os, "killpg", None)
    for pid in pids:
        try:
            if killpg is not None:
                killpg(pid, signal.SIGTERM)
            else:  # pragma: no cover - WSL is POSIX
                os.kill(pid, signal.SIGTERM)
        except OSError:
            with contextlib.suppress(OSError):
                os.kill(pid, signal.SIGTERM)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and _pid_alive(pid):
            time.sleep(0.1)
        if _pid_alive(pid):
            sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
            try:
                if killpg is not None:
                    killpg(pid, sigkill)
                else:  # pragma: no cover - WSL is POSIX
                    os.kill(pid, sigkill)
            except OSError:
                with contextlib.suppress(OSError):
                    os.kill(pid, sigkill)
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and _pid_alive(pid):
                time.sleep(0.05)
    remaining = [pid for pid in pids if _pid_alive(pid)]
    if remaining:
        msg = (
            "WSL SSH server process is still alive after termination attempts: "
            + ", ".join(str(pid) for pid in remaining)
            + ". Fixture metadata was preserved."
        )
        raise ControlError(msg)
    (state_dir / "server.json").unlink(missing_ok=True)
    (state_dir / "server.pid").unlink(missing_ok=True)
    stopped = bool(pids) or metadata_existed
    return {"stopped": stopped, "pids": pids}


def _port_available(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def cmd_up(args: argparse.Namespace) -> int:
    timeout = float(args.timeout)
    if timeout <= 0:
        msg = "--timeout must be positive."
        raise ControlError(msg)
    deadline = time.monotonic() + timeout
    port = int(args.port)
    if not 1024 <= port <= 65535:
        msg = "--port must be between 1024 and 65535."
        raise ControlError(msg)
    state_dir = _ensure_private_dir(Path(args.state_dir).expanduser())
    workspace = Path(args.workspace).expanduser()
    workspace_created = not workspace.exists()
    workspace.mkdir(parents=True, exist_ok=True)
    os.chmod(workspace, 0o700)
    marker = workspace / WORKSPACE_MARKER
    if marker.exists() or marker.is_symlink():
        if not _valid_workspace_marker(workspace):
            msg = (
                f"Workspace {workspace} contains an unrecognized fixture marker; "
                "refusing to adopt it."
            )
            raise ControlError(msg)
    elif workspace_created or not any(workspace.iterdir()):
        _atomic_write(marker, WORKSPACE_MARKER_TEXT, 0o600)

    client_key = _validate_public_key(args.client_public_key)
    _stop_server(state_dir)
    if not _port_available(port):
        msg = (
            f"127.0.0.1:{port} is already in use inside WSL. Choose a free "
            "high port with --port."
        )
        raise ControlError(msg)

    user, linux_user = _resolve_user(
        args.user,
        timeout=_remaining_budget(
            deadline, timeout, cap=10.0, step="Linux user lookup"
        ),
    )
    toolchain = _prepare_toolchain(
        state_dir, args.python_version, timeout, deadline=deadline
    )
    host_key, host_public_key, fingerprint = _ensure_host_key(
        state_dir, timeout=timeout, deadline=deadline
    )
    authorized_keys = state_dir / "authorized_keys"
    _atomic_write(authorized_keys, f"{client_key}\n", 0o600)
    _remaining_budget(deadline, timeout, step="server startup")

    log_file = state_dir / "server.log"
    log_file.unlink(missing_ok=True)
    server_script = Path(__file__).resolve().with_name("wsl_server.py")
    venv_python = Path(toolchain["venv_python"])
    command = [
        str(venv_python),
        str(server_script),
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--host-key",
        str(host_key),
        "--authorized-keys",
        str(authorized_keys),
        "--workspace",
        str(workspace),
        "--user",
        user,
        "--bin-dir",
        str(toolchain["bin_dir"]),
    ]
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    log_fd = os.open(log_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=log_fd,
            stderr=subprocess.STDOUT,
            cwd=str(workspace),
            env=env,
            start_new_session=True,
            close_fds=True,
        )
    finally:
        os.close(log_fd)
    pid_file = state_dir / "server.pid"
    _atomic_write(pid_file, f"{process.pid}\n", 0o600)

    readiness_deadline = min(deadline, time.monotonic() + 20.0)
    ready = False
    while time.monotonic() < readiness_deadline:
        if process.poll() is not None:
            msg = (
                f"WSL SSH server exited early with code {process.returncode}.\n"
                f"Log:\n{_tail(log_file)}"
            )
            pid_file.unlink(missing_ok=True)
            raise ControlError(msg)
        if "READY " in _tail(log_file, 8000):
            ready = True
            break
        time.sleep(0.2)
    if not ready:
        _terminate_process_group(process)
        pid_file.unlink(missing_ok=True)
        msg = f"WSL SSH server did not become ready in time.\nLog:\n{_tail(log_file)}"
        raise ControlError(msg)

    document = {
        "pid": process.pid,
        "port": port,
        "user": user,
        "linux_user": linux_user,
        "host_key": str(host_key),
        "host_public_key": host_public_key,
        "host_key_fingerprint": fingerprint,
        "authorized_keys": str(authorized_keys),
        "workspace": str(workspace),
        "home": str(Path.home()),
        "state_dir": str(state_dir),
        "server_log": str(log_file),
        "server_script": str(server_script),
        "python_version": toolchain["python_version"],
        "python_path": toolchain["base_python"],
        "uv_path": toolchain["uv_path"],
        "pixi_path": toolchain["pixi_path"],
        "bin_dir": toolchain["bin_dir"],
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    _atomic_write(
        state_dir / "server.json",
        json.dumps(document, indent=2, sort_keys=True) + "\n",
        0o600,
    )
    print(json.dumps(document, sort_keys=True))
    return 0


def cmd_health(args: argparse.Namespace) -> int:
    state_dir = Path(args.state_dir).expanduser()
    document = _server_document(state_dir)
    if document is None:
        print(json.dumps({"healthy": False, "reason": "server.json missing"}))
        return 1
    pid = _document_pid(document)
    try:
        port = int(document.get("port", 0))
    except (TypeError, ValueError):
        port = 0
    problems: list[str] = []
    if pid is None or not _is_server_pid(pid):
        problems.append(f"server pid {pid or 0} is not running or is not wsl_server.py")
    if port and not _port_available(port):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2.0):
                pass
        except OSError as exc:
            problems.append(f"port {port} is not accepting connections: {exc}")
    else:
        problems.append(f"port {port} is not listening")
    payload = {
        "healthy": not problems,
        "pid": pid,
        "port": port,
        "user": document.get("user"),
        "linux_user": document.get("linux_user"),
        "workspace": document.get("workspace"),
        "server_log": document.get("server_log"),
        "problems": problems,
    }
    print(json.dumps(payload, sort_keys=True))
    return 0 if not problems else 1


def cmd_down(args: argparse.Namespace) -> int:
    state_dir = Path(args.state_dir).expanduser()
    result = (
        _stop_server(state_dir)
        if state_dir.exists()
        else {"stopped": False, "pids": []}
    )
    print(json.dumps(result, sort_keys=True))
    return 0


def cmd_user(args: argparse.Namespace) -> int:
    del args
    print(json.dumps({"user": _linux_user()}, sort_keys=True))
    return 0


def _valid_workspace_marker(workspace: Path) -> bool:
    marker = workspace / WORKSPACE_MARKER
    try:
        info = marker.lstat()
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            return False
        geteuid = getattr(os, "geteuid", None)
        if geteuid is not None and info.st_uid != geteuid():
            return False
        return marker.read_text(encoding="utf-8") == WORKSPACE_MARKER_TEXT
    except OSError:
        return False


def _safe_remove_dir(path: Path, *, min_parts: int, forbidden: list[Path]) -> bool:
    try:
        resolved = path.resolve()
    except OSError:
        return False
    resolved_forbidden = {item.resolve() for item in forbidden if item.exists()}
    if resolved in resolved_forbidden:
        return False
    if len(resolved.parts) < min_parts:
        return False
    if not resolved.exists() and not resolved.is_symlink():
        return True
    try:
        if resolved.is_symlink() or resolved.is_file():
            resolved.unlink()
        else:
            shutil.rmtree(resolved)
    except OSError as exc:
        msg = f"Could not remove fixture directory {resolved}: {exc}"
        raise ControlError(msg) from exc
    if resolved.exists() or resolved.is_symlink():
        msg = f"Fixture directory {resolved} still exists after removal."
        raise ControlError(msg)
    return True


def cmd_cleanup(args: argparse.Namespace) -> int:
    state_dir = Path(args.state_dir).expanduser()
    workspace = Path(args.workspace).expanduser()
    result = (
        _stop_server(state_dir)
        if state_dir.exists()
        else {"stopped": False, "pids": []}
    )
    removed_workspace = False
    if _valid_workspace_marker(workspace):
        removed_workspace = _safe_remove_dir(
            workspace,
            min_parts=4,
            forbidden=[Path("/"), Path("/tmp"), Path.home()],
        )
        if not removed_workspace or workspace.exists() or workspace.is_symlink():
            msg = f"Refusing or unable to remove workspace {workspace}."
            raise ControlError(msg)
    removed_state = False
    if state_dir.exists() or state_dir.is_symlink():
        removed_state = _safe_remove_dir(
            state_dir,
            min_parts=4,
            forbidden=[Path("/"), Path("/tmp"), Path.home()],
        )
        if not removed_state or state_dir.exists() or state_dir.is_symlink():
            msg = f"Refusing or unable to remove state directory {state_dir}."
            raise ControlError(msg)
    payload = {
        "stopped": result.get("stopped", False),
        "removed_state": removed_state,
        "removed_workspace": removed_workspace,
        "state_dir": str(state_dir),
        "workspace": str(workspace),
    }
    print(json.dumps(payload, sort_keys=True))
    return 0


def cmd_logs(args: argparse.Namespace) -> int:
    state_dir = Path(args.state_dir).expanduser()
    log_file = state_dir / "server.log"
    if not log_file.is_file():
        print(f"No server log at {log_file}", file=sys.stderr)
        return 1
    lines = log_file.read_text(encoding="utf-8", errors="replace").splitlines()
    tail = lines[-int(args.tail) :] if args.tail > 0 else lines
    print("\n".join(tail))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    up = sub.add_parser("up", help="Start the WSL SSH endpoint.")
    up.add_argument("--port", type=int, default=DEFAULT_PORT)
    up.add_argument("--state-dir", default=DEFAULT_STATE_DIR)
    up.add_argument(
        "--workspace",
        default=str(Path.home() / "pytask-infra-workspaces" / "default"),
    )
    up.add_argument("--user", default=None)
    up.add_argument("--client-public-key", required=True)
    up.add_argument("--python-version", default=DEFAULT_PYTHON_VERSION)
    up.add_argument("--timeout", default="300")
    up.set_defaults(func=cmd_up)

    user = sub.add_parser("user", help="Print the WSL Linux username as JSON.")
    user.set_defaults(func=cmd_user)

    health = sub.add_parser("health", help="Check that the endpoint is listening.")
    health.add_argument("--state-dir", default=DEFAULT_STATE_DIR)
    health.set_defaults(func=cmd_health)

    down = sub.add_parser("down", help="Stop the endpoint; keep keys and workspace.")
    down.add_argument("--state-dir", default=DEFAULT_STATE_DIR)
    down.set_defaults(func=cmd_down)

    cleanup = sub.add_parser(
        "cleanup", help="Stop the endpoint and remove its state and workspace."
    )
    cleanup.add_argument("--state-dir", default=DEFAULT_STATE_DIR)
    cleanup.add_argument(
        "--workspace",
        default=str(Path.home() / "pytask-infra-workspaces" / "default"),
    )
    cleanup.set_defaults(func=cmd_cleanup)

    logs = sub.add_parser("logs", help="Print recent server log lines.")
    logs.add_argument("--state-dir", default=DEFAULT_STATE_DIR)
    logs.add_argument("--tail", type=int, default=100)
    logs.set_defaults(func=cmd_logs)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except ControlError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
