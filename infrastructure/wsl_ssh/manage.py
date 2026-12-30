#!/usr/bin/env python3
"""Windows-side lifecycle manager for the nonprivileged WSL2 SSH fixture.

Usage examples (PowerShell or cmd)::

    python infrastructure/wsl_ssh/manage.py up
    python infrastructure/wsl_ssh/manage.py health
    python infrastructure/wsl_ssh/manage.py endpoint --env
    python infrastructure/wsl_ssh/manage.py down
    python infrastructure/wsl_ssh/manage.py cleanup
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import sys
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


from infrastructure.fixture_common import FixtureError
from infrastructure.fixture_common import atomic_write_text
from infrastructure.fixture_common import ensure_private_dir
from infrastructure.fixture_common import format_env_exports
from infrastructure.fixture_common import known_hosts_entry
from infrastructure.fixture_common import parse_positive_float
from infrastructure.fixture_common import poll_until
from infrastructure.fixture_common import read_endpoint
from infrastructure.fixture_common import remove_path_verified
from infrastructure.fixture_common import restrict_private_path
from infrastructure.fixture_common import run_command
from infrastructure.fixture_common import run_ssh
from infrastructure.fixture_common import state_root

if TYPE_CHECKING:
    from collections.abc import Mapping

HERE = Path(__file__).resolve().parent
CONTROL_SCRIPT = HERE / "wsl_control.py"
DEFAULT_DISTRO = "Ubuntu"
DEFAULT_PORT = 22223
DEFAULT_WSL_STATE_DIR = "/tmp/pytask-infrastructure/wsl_ssh"
DEFAULT_PYTHON_VERSION = "3.12"


def _distro() -> str:
    return os.environ.get("PYTASK_WSL_DISTRO", DEFAULT_DISTRO)


def _port() -> int:
    raw = os.environ.get("PYTASK_WSL_SSH_PORT", str(DEFAULT_PORT))
    try:
        port = int(raw)
    except ValueError as exc:
        msg = f"Invalid PYTASK_WSL_SSH_PORT={raw!r}: expected an integer."
        raise FixtureError(msg) from exc
    if not 1024 <= port <= 65535:
        msg = f"Invalid PYTASK_WSL_SSH_PORT={port}: expected 1024..65535."
        raise FixtureError(msg)
    return port


def _wsl_state_dir() -> str:
    return os.environ.get("PYTASK_WSL_STATE_DIR", DEFAULT_WSL_STATE_DIR)


def _linux_user(timeout: float = 20.0) -> str:
    _, payload, details = _wsl_json(["user"], timeout=timeout)
    user = payload.get("user") if payload else None
    if not isinstance(user, str) or not user.strip():
        msg = f"WSL fixture controller did not report the Linux user: {details}"
        raise FixtureError(msg)
    return user.strip()


def _user(linux_user: str | None = None) -> str:
    override = os.environ.get("PYTASK_WSL_USER", "").strip()
    if override:
        return override
    if linux_user is None:
        linux_user = _linux_user()
    return linux_user


def _windows_state_dir() -> Path:
    return ensure_private_dir(state_root() / "wsl_ssh")


def _endpoint_file() -> Path:
    return ensure_private_dir(state_root() / "endpoints") / "ssh.json"


def _windows_to_wsl_path(path: Path) -> str:
    resolved = path.resolve()
    if os.name != "nt":
        return resolved.as_posix()
    text = str(resolved)
    drive, rest = os.path.splitdrive(text)
    if not drive:
        msg = f"Cannot translate non-drive Windows path to WSL: {text}"
        raise FixtureError(msg)
    rest_posix = rest.replace("\\", "/")
    return f"/mnt/{drive[0].lower()}{rest_posix}"


def _wsl_exe() -> str:
    wsl = shutil.which("wsl")
    if wsl is None:
        msg = "wsl.exe not found on PATH; this fixture requires WSL2 on Windows."
        raise FixtureError(msg)
    return wsl


def _check_wsl_available() -> None:
    result = run_command([_wsl_exe(), "-d", _distro(), "--", "/bin/true"], timeout=20)
    if result.returncode != 0:
        msg = (
            f"WSL distro {_distro()!r} is not available or failed to start.\n"
            f"stdout: {result.stdout.strip()}\nstderr: {result.stderr.strip()}"
        )
        raise FixtureError(msg)


def _wsl_json(
    args: list[str],
    *,
    timeout: float,
    check: bool = True,
) -> tuple[int, dict[str, Any] | None, str]:
    repo_root = HERE.parents[1]
    control_wsl = _windows_to_wsl_path(CONTROL_SCRIPT)
    command = [
        _wsl_exe(),
        "-d",
        _distro(),
        "--",
        "python3",
        control_wsl,
        *args,
    ]
    result = run_command(command, timeout=timeout, cwd=repo_root)
    payload: dict[str, Any] | None = None
    for line in reversed(result.stdout.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            payload = parsed
            break
    if check and result.returncode != 0:
        msg = (
            f"WSL fixture command failed ({result.returncode}): {' '.join(args)}\n"
            f"stdout:\n{result.stdout[-3000:]}\nstderr:\n{result.stderr[-3000:]}"
        )
        raise FixtureError(msg)
    details = (result.stderr or result.stdout).strip()
    return result.returncode, payload, details


def _restrict_windows_acl(path: Path) -> None:
    restrict_private_path(path)


def _ensure_client_key() -> Path:
    state_dir = _windows_state_dir()
    key = state_dir / "id_ed25519"
    pub = state_dir / "id_ed25519.pub"
    ssh_keygen = shutil.which("ssh-keygen")
    if ssh_keygen is None:
        msg = "ssh-keygen not found on PATH; install the Windows OpenSSH client."
        raise FixtureError(msg)
    if not (key.is_file() and pub.is_file()):
        key.unlink(missing_ok=True)
        pub.unlink(missing_ok=True)
        result = run_command(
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
                str(key),
            ],
            timeout=20,
        )
        if result.returncode != 0:
            msg = (
                "Failed to generate the WSL fixture client key.\n"
                f"stdout: {result.stdout}\nstderr: {result.stderr}"
            )
            raise FixtureError(msg)
    _restrict_windows_acl(key)
    return key


def _port_bindable_on_windows(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def _probe_ssh(
    *,
    key: Path,
    known_hosts: Path,
    port: int,
    user: str,
    workspace: str,
    expected_linux_user: str | None = None,
) -> tuple[bool, str]:
    remote = (
        "set -e; "
        "printf 'user=%s\\n' \"$(id -un)\"; "
        "printf 'cwd=%s\\n' \"$(pwd)\"; "
        "printf 'kernel=%s\\n' \"$(uname -s)\"; "
        "python3 --version; "
        "uv --version"
    )
    result = run_ssh(
        host="127.0.0.1",
        port=port,
        user=user,
        identity_file=key,
        known_hosts_file=known_hosts,
        remote_command=remote,
        timeout=15.0,
        check=False,
    )
    output = ((result.stdout or "") + (result.stderr or "")).strip()
    if result.returncode != 0:
        return False, output
    values: dict[str, str] = {}
    for line in result.stdout.splitlines():
        if "=" in line:
            name, value = line.split("=", 1)
            values[name.strip()] = value.strip()
    expected_user = expected_linux_user or user
    if values.get("user") != expected_user:
        return False, (
            f"unexpected remote user {values.get('user')!r}, "
            f"expected {expected_user!r}: {output}"
        )
    if values.get("cwd") != workspace:
        return (
            False,
            f"unexpected remote cwd {values.get('cwd')!r}, expected {workspace!r}",
        )
    if values.get("kernel") != "Linux":
        return False, f"unexpected remote kernel: {output}"
    if not any(line.startswith("uv ") for line in result.stdout.splitlines()):
        return False, f"remote uv --version produced no uv line: {output}"
    if "Python 3." not in result.stdout:
        return False, f"remote python3 --version produced no version: {output}"
    return True, output


def _endpoint_document(
    *,
    key: Path,
    known_hosts: Path,
    info: Mapping[str, Any],
    port: int,
) -> dict[str, Any]:
    user = str(info["user"])
    linux_user = str(info.get("linux_user") or user)
    workspace = str(info["workspace"])
    endpoint_path = _endpoint_file()
    identity = key.as_posix()
    env = {
        "PYTASK_LIVE_SSH": "1",
        "PYTASK_LIVE_SSH_PROVIDER": "wsl2",
        "PYTASK_LIVE_SSH_DISTRO": _distro(),
        "PYTASK_LIVE_SSH_HOST": "127.0.0.1",
        "PYTASK_LIVE_SSH_PORT": str(port),
        "PYTASK_LIVE_SSH_USER": user,
        "PYTASK_LIVE_SSH_LINUX_USER": linux_user,
        "PYTASK_LIVE_SSH_KEY": identity,
        "PYTASK_LIVE_SSH_IDENTITY_FILE": identity,
        "PYTASK_LIVE_SSH_KNOWN_HOSTS": known_hosts.as_posix(),
        "PYTASK_LIVE_SSH_HOST_KEY_FINGERPRINT": str(
            info.get("host_key_fingerprint", "")
        ),
        "PYTASK_LIVE_SSH_WORKSPACE": workspace,
        "PYTASK_LIVE_SSH_REMOTE_HOME": str(info.get("home", "")),
        "PYTASK_LIVE_SSH_PYTHON_VERSION": str(info.get("python_version", "")),
        "PYTASK_LIVE_SSH_PYTHON_PATH": str(info.get("python_path", "")),
        "PYTASK_LIVE_SSH_UV_PATH": str(info.get("uv_path", "")),
        "PYTASK_LIVE_SSH_PIXI_PATH": str(info.get("pixi_path", "")),
        "PYTASK_LIVE_SSH_ENDPOINT": endpoint_path.as_posix(),
    }
    return {
        "kind": "wsl_ssh",
        "provider": "wsl2",
        "distro": _distro(),
        "host": "127.0.0.1",
        "port": port,
        "user": user,
        "linux_user": linux_user,
        "identity_file": identity,
        "known_hosts_file": known_hosts.as_posix(),
        "host_key_fingerprint": str(info.get("host_key_fingerprint", "")),
        "workspace": workspace,
        "remote_home": str(info.get("home", "")),
        "python_version": str(info.get("python_version", "")),
        "python_path": str(info.get("python_path", "")),
        "uv_path": str(info.get("uv_path", "")),
        "pixi_path": str(info.get("pixi_path", "")),
        "pid": info.get("pid"),
        "wsl_state_dir": str(info.get("state_dir", "")),
        "server_log": str(info.get("server_log", "")),
        "features": {
            "ssh": True,
            "public_key_auth": True,
            "pinned_host_key": True,
            "python_311_plus": True,
            "uv": True,
            "pixi": bool(info.get("pixi_path")),
            "linux_native_workspace": True,
        },
        "env": env,
        "generated_at": datetime.now(UTC).isoformat(),
    }


def cmd_up(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    port = _port()
    _check_wsl_available()
    linux_user = _linux_user(timeout=min(timeout, 20.0))
    user = _user(linux_user)
    key = _ensure_client_key()
    pub = key.with_suffix(".pub").read_text(encoding="utf-8").strip()
    known_hosts = _windows_state_dir() / "known_hosts"
    wsl_state_dir = _wsl_state_dir()

    _, health_payload, _ = _wsl_json(
        ["health", "--state-dir", wsl_state_dir], timeout=20, check=False
    )
    already_running = bool(health_payload and health_payload.get("healthy"))
    if not already_running and not _port_bindable_on_windows(port):
        msg = (
            f"127.0.0.1:{port} is already in use on Windows. Set "
            "PYTASK_WSL_SSH_PORT to a free high port and retry."
        )
        raise FixtureError(msg)

    control_args = [
        "up",
        "--port",
        str(port),
        "--state-dir",
        wsl_state_dir,
        "--user",
        user,
        "--client-public-key",
        pub,
        "--python-version",
        args.python_version,
        "--timeout",
        str(timeout),
    ]
    workspace_override = args.workspace or os.environ.get("PYTASK_WSL_WORKSPACE")
    if workspace_override:
        control_args.extend(["--workspace", workspace_override])
    _, info, _ = _wsl_json(control_args, timeout=timeout + 120)
    if info is None:
        msg = "WSL fixture controller did not return endpoint metadata."
        raise FixtureError(msg)

    host_public_key = str(info["host_public_key"])
    atomic_write_text(
        known_hosts,
        known_hosts_entry("127.0.0.1", port, host_public_key),
        mode=0o644,
    )
    document = _endpoint_document(
        key=key, known_hosts=known_hosts, info=info, port=port
    )
    atomic_write_text(
        _endpoint_file(),
        json.dumps(document, indent=2, sort_keys=True) + "\n",
        mode=0o644,
    )

    workspace = str(info["workspace"])
    user = str(info.get("user") or user)
    probe_linux_user = str(info.get("linux_user") or linux_user)
    atomic_write_text(
        _windows_state_dir() / "workspace.txt",
        workspace + "\n",
        mode=0o600,
    )

    def _check_ready() -> str | None:
        healthy, output = _probe_ssh(
            key=key,
            known_hosts=known_hosts,
            port=port,
            user=user,
            workspace=workspace,
            expected_linux_user=probe_linux_user,
        )
        if healthy:
            return output
        return None

    try:
        output = poll_until(
            _check_ready,
            timeout=min(timeout, 30.0),
            interval=1.0,
            description=(f"WSL SSH fixture readiness at {user}@127.0.0.1:{port}"),
        )
    except FixtureError as exc:
        _, _, details = _wsl_json(
            ["logs", "--state-dir", wsl_state_dir, "--tail", "60"],
            timeout=20,
            check=False,
        )
        msg = f"{exc}\nWSL server logs:\n{details}"
        raise FixtureError(msg) from exc

    if args.json:
        print(json.dumps(document, indent=2, sort_keys=True))
    else:
        print(
            f"WSL SSH fixture is ready: {user}@127.0.0.1:{port} workspace={workspace}"
        )
        print(f"Endpoint file: {_endpoint_file().as_posix()}")
        print(
            "Remote probe:\n" + "\n".join(f"  {line}" for line in output.splitlines())
        )
        print("Export the live-test environment with:")
        print('  eval "$(python infrastructure/wsl_ssh/manage.py endpoint --env)"')
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    problems: list[str] = []
    checks: dict[str, Any] = {}
    payload: dict[str, Any] = {
        "healthy": False,
        "endpoint_file": _endpoint_file().as_posix(),
        "problems": problems,
        "checks": checks,
    }
    try:
        _check_wsl_available()
        returncode, health_payload, details = _wsl_json(
            ["health", "--state-dir", _wsl_state_dir()],
            timeout=min(timeout, 20.0),
            check=False,
        )
        checks["wsl_server"] = health_payload or {"details": details}
        if returncode != 0 or not health_payload or not health_payload.get("healthy"):
            problems.append("WSL SSH server is not healthy/running")
        else:
            key = _windows_state_dir() / "id_ed25519"
            known_hosts = _windows_state_dir() / "known_hosts"
            if not key.is_file() or not known_hosts.is_file():
                problems.append("Windows client key or known_hosts file is missing")
            else:
                port = int(health_payload.get("port") or _port())
                doc = None
                if _endpoint_file().is_file():
                    try:
                        doc = read_endpoint(_endpoint_file())
                    except FixtureError as exc:
                        problems.append(str(exc))
                linux_user = ""
                if doc and doc.get("linux_user"):
                    linux_user = str(doc["linux_user"])
                elif health_payload.get("linux_user"):
                    linux_user = str(health_payload["linux_user"])
                if not linux_user:
                    linux_user = _linux_user(timeout=min(timeout, 20.0))
                user = _user(linux_user)
                workspace = (
                    str(doc.get("workspace"))
                    if doc and doc.get("workspace")
                    else str(health_payload.get("workspace", ""))
                )
                if doc and doc.get("user"):
                    user = str(doc["user"])
                healthy, output = _probe_ssh(
                    key=key,
                    known_hosts=known_hosts,
                    port=port,
                    user=user,
                    workspace=workspace,
                    expected_linux_user=linux_user,
                )
                checks["ssh_probe"] = {"healthy": healthy, "output": output}
                if not healthy:
                    problems.append(f"SSH probe failed: {output}")
    except FixtureError as exc:
        problems.append(str(exc))
    healthy = not problems
    payload["healthy"] = healthy
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        print(f"WSL SSH fixture: {'HEALTHY' if healthy else 'UNHEALTHY'}")
        for key_name, value in checks.items():
            print(f"  {key_name}: {value}")
        for problem in problems:
            print(f"  problem: {problem}", file=sys.stderr)
    return 0 if healthy else 1


def cmd_endpoint(args: argparse.Namespace) -> int:
    document = read_endpoint(_endpoint_file())
    env = document.get("env", {})
    if not isinstance(env, dict):
        msg = "Endpoint file has an invalid env mapping."
        raise FixtureError(msg)
    if args.env:
        sys.stdout.write(format_env_exports(env, style="sh"))
    elif args.github_env:
        sys.stdout.write(format_env_exports(env, style="github"))
    else:
        print(json.dumps(document, indent=2, sort_keys=True))
    return 0


def cmd_logs(args: argparse.Namespace) -> int:
    if args.tail <= 0:
        msg = "--tail must be positive."
        raise FixtureError(msg)
    returncode, _, details = _wsl_json(
        ["logs", "--state-dir", _wsl_state_dir(), "--tail", str(args.tail)],
        timeout=30,
        check=False,
    )
    if details:
        print(details)
    return returncode


def cmd_down(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    _check_wsl_available()
    _, payload, _ = _wsl_json(
        ["down", "--state-dir", _wsl_state_dir()],
        timeout=timeout,
    )
    _endpoint_file().unlink(missing_ok=True)
    stopped = bool(payload and payload.get("stopped"))
    print(f"WSL SSH fixture stopped (stopped={stopped}); keys and workspace retained.")
    return 0


def cmd_cleanup(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    _check_wsl_available()
    args_list = ["cleanup", "--state-dir", _wsl_state_dir()]
    workspace = None
    if _endpoint_file().is_file():
        try:
            document = read_endpoint(_endpoint_file())
            workspace = document.get("workspace")
        except FixtureError:
            workspace = None
    workspace_file = _windows_state_dir() / "workspace.txt"
    if not workspace and workspace_file.is_file():
        workspace = workspace_file.read_text(encoding="utf-8").strip()
    if workspace:
        args_list.extend(["--workspace", str(workspace)])
    elif args.workspace:
        args_list.extend(["--workspace", args.workspace])
    _, wsl_payload, _ = _wsl_json(args_list, timeout=timeout)
    if not isinstance(wsl_payload, dict):
        msg = "WSL fixture cleanup did not return status metadata."
        raise FixtureError(msg)
    remove_path_verified(_windows_state_dir())
    remove_path_verified(_endpoint_file())
    state_removed = bool(wsl_payload.get("removed_state"))
    workspace_removed = bool(wsl_payload.get("removed_workspace"))
    print(
        "WSL SSH fixture cleaned up: "
        f"wsl_state_removed={state_removed} "
        f"workspace_removed={workspace_removed} "
        "windows_credentials_removed=True (user-local uv/Python tooling retained)."
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Manage the isolated WSL2 SSH fixture."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    up = sub.add_parser("up", help="Start the WSL SSH endpoint and verify it.")
    up.add_argument(
        "--timeout",
        default="300",
        help="Bounded toolchain/readiness timeout in seconds (default: 300).",
    )
    up.add_argument(
        "--python-version",
        default=DEFAULT_PYTHON_VERSION,
        help="Python version to prepare with uv (default: 3.12).",
    )
    up.add_argument(
        "--workspace",
        default=None,
        help="Override the Linux-native workspace path inside WSL.",
    )
    up.add_argument("--json", action="store_true", help="Print endpoint JSON.")
    up.set_defaults(func=cmd_up)

    status = sub.add_parser(
        "status", aliases=["health"], help="Check WSL server and SSH health."
    )
    status.add_argument(
        "--timeout", default="30", help="Bounded probe timeout in seconds."
    )
    status.add_argument("--json", action="store_true", help="Print JSON output.")
    status.set_defaults(func=cmd_status)

    endpoint = sub.add_parser(
        "endpoint", help="Print endpoint metadata or environment variables."
    )
    group = endpoint.add_mutually_exclusive_group()
    group.add_argument(
        "--env", action="store_true", help="Print POSIX shell export lines."
    )
    group.add_argument(
        "--github-env",
        action="store_true",
        help="Print KEY=VALUE lines suitable for $GITHUB_ENV.",
    )
    endpoint.set_defaults(func=cmd_endpoint)

    logs = sub.add_parser("logs", help="Print recent WSL SSH server logs.")
    logs.add_argument("--tail", type=int, default=100, help="Number of lines.")
    logs.set_defaults(func=cmd_logs)

    down = sub.add_parser(
        "down", help="Stop the WSL SSH endpoint; keep keys and workspace."
    )
    down.add_argument("--timeout", default="30", help="Bounded timeout in seconds.")
    down.set_defaults(func=cmd_down)

    cleanup = sub.add_parser(
        "cleanup",
        help="Stop the endpoint and remove WSL state, workspace, and Windows keys.",
    )
    cleanup.add_argument("--timeout", default="60", help="Bounded timeout in seconds.")
    cleanup.add_argument(
        "--workspace",
        default=None,
        help="Workspace to remove if no endpoint metadata is available.",
    )
    cleanup.set_defaults(func=cmd_cleanup)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except FixtureError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
