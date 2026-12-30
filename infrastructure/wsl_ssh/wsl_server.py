#!/usr/bin/env python3
"""Nonprivileged asyncssh server used by the WSL2 SSH fixture.

The server listens only on 127.0.0.1, authenticates one fixture user with a
dedicated public key, executes commands in a Linux-native workspace, and only
allows direct TCP forwarding to loopback destinations.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

import asyncssh

if TYPE_CHECKING:
    from collections.abc import Sequence

LOG = logging.getLogger("wsl-ssh-fixture")
LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}


class FixtureSSHServer(asyncssh.SSHServer):
    """SSH server policy for the fixture: public-key auth for one user."""

    def __init__(self, *, user: str, authorized_keys: Path) -> None:
        self._user = user
        self._authorized_keys = authorized_keys

    def begin_auth(self, username: str) -> bool:
        """Require public-key authentication for every username."""
        del username
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    def password_auth_supported(self) -> bool:
        return False

    def kbdint_auth_supported(self) -> bool:
        return False

    def validate_public_key(self, username: str, key: Any) -> bool:
        if username != self._user:
            return False
        try:
            lines = self._authorized_keys.read_text(encoding="utf-8").splitlines()
        except OSError:
            return False
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            try:
                allowed = asyncssh.import_public_key(line)
            except (asyncssh.KeyImportError, ValueError):
                continue
            if allowed.public_data == key.public_data:
                return True
        return False

    def connection_requested(
        self, dest_host: str, dest_port: int, orig_host: str, orig_port: int
    ) -> bool:
        del orig_host, orig_port
        return dest_host in LOOPBACK_HOSTS and 0 < dest_port <= 65535

    def server_requested(self, listen_host: str, listen_port: int) -> bool:
        del listen_host, listen_port
        return False


def _build_env(
    *,
    user: str,
    home: Path,
    bin_dir: Path,
) -> dict[str, str]:
    path_parts = [
        str(bin_dir),
        str(home / ".local" / "bin"),
        "/usr/local/sbin",
        "/usr/local/bin",
        "/usr/sbin",
        "/usr/bin",
        "/sbin",
        "/bin",
    ]
    return {
        "HOME": str(home),
        "USER": user,
        "LOGNAME": user,
        "SHELL": "/bin/bash",
        "PATH": ":".join(path_parts),
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "TERM": "xterm-256color",
        "PYTHONUNBUFFERED": "1",
    }


async def _pump(
    reader: asyncio.StreamReader | asyncssh.SSHReader[Any],
    writer: Any,
    *,
    to_bytes: bool,
    close_on_eof: bool = False,
) -> None:
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            if isinstance(data, bytes) and not to_bytes:
                data = data.decode("utf-8", errors="replace")
            elif isinstance(data, str) and to_bytes:
                data = data.encode("utf-8")
            writer.write(data)
            drain = getattr(writer, "drain", None)
            if drain is not None:
                await drain()
    except (ConnectionError, BrokenPipeError, OSError, asyncssh.ChannelOpenError):
        pass
    finally:
        if close_on_eof:
            with contextlib.suppress(Exception):
                writer.close()
                wait_closed = getattr(writer, "wait_closed", None)
                if wait_closed is not None:
                    await wait_closed()


def _kill_process_group(proc: asyncio.subprocess.Process) -> None:
    killpg = getattr(os, "killpg", None)
    sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
    try:
        if killpg is not None:
            killpg(proc.pid, sigkill)
        else:  # pragma: no cover - WSL is POSIX
            proc.kill()
    except (OSError, ProcessLookupError):
        with contextlib.suppress(ProcessLookupError):
            proc.kill()


async def _handle_process(
    process: asyncssh.SSHServerProcess,
    *,
    user: str,
    home: Path,
    workspace: Path,
    bin_dir: Path,
) -> None:
    command = process.command
    if command is None:
        command = "/bin/bash -l"
    env = _build_env(user=user, home=home, bin_dir=bin_dir)
    env["PWD"] = str(workspace)
    try:
        proc = await asyncio.create_subprocess_shell(
            command,
            executable="/bin/bash",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(workspace),
            env=env,
            start_new_session=True,
        )
    except OSError as exc:
        process.stderr.write(f"failed to start command: {exc}\n".encode())
        process.exit(127)
        return

    stdout = proc.stdout
    stderr = proc.stderr
    if proc.stdin is None or stdout is None or stderr is None:
        _kill_process_group(proc)
        msg = "failed to create SSH command pipes"
        raise RuntimeError(msg)
    stdin_task = asyncio.create_task(
        _pump(process.stdin, proc.stdin, to_bytes=True, close_on_eof=True)
    )
    stdout_task = asyncio.create_task(_pump(stdout, process.stdout, to_bytes=True))
    stderr_task = asyncio.create_task(_pump(stderr, process.stderr, to_bytes=True))
    try:
        returncode = await proc.wait()
        await asyncio.gather(stdout_task, stderr_task)
    except asyncio.CancelledError:
        _kill_process_group(proc)
        raise
    finally:
        if not stdin_task.done():
            stdin_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await stdin_task
    with contextlib.suppress(Exception):
        process.exit(returncode if returncode >= 0 else 128 - returncode)


async def _main(args: argparse.Namespace) -> None:
    workspace = Path(args.workspace).expanduser()
    if not workspace.is_dir():
        msg = f"Workspace directory does not exist: {workspace}"
        raise RuntimeError(msg)
    home = Path.home()
    bin_dir = Path(args.bin_dir).expanduser()
    authorized_keys = Path(args.authorized_keys).expanduser()

    async def process_factory(
        process: asyncssh.SSHServerProcess,
    ) -> None:
        try:
            if getattr(process, "subsystem", None) == "sftp":
                sftp_server = asyncssh.SFTPServer(process.channel)
                await sftp_server.channel.wait_closed()
                return
            await _handle_process(
                process,
                user=args.user,
                home=home,
                workspace=workspace,
                bin_dir=bin_dir,
            )
        except Exception:
            LOG.exception("SSH session handler failed")
            with contextlib.suppress(Exception):
                process.stderr.write(b"internal SSH fixture error\n")
                process.exit(1)

    server = await asyncssh.create_server(
        lambda: FixtureSSHServer(
            user=args.user,
            authorized_keys=authorized_keys,
        ),
        args.host,
        args.port,
        server_host_keys=[args.host_key],
        encoding=None,
        process_factory=process_factory,
        sftp_factory=True,
    )
    print(
        f"READY host={args.host} port={args.port} pid={os.getpid()}",
        flush=True,
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)
    try:
        await stop_event.wait()
    finally:
        server.close()
        await server.wait_closed()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--host-key", required=True)
    parser.add_argument("--authorized-keys", required=True)
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--bin-dir", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    args = build_parser().parse_args(argv)
    try:
        asyncio.run(_main(args))
    except Exception:
        LOG.exception("WSL SSH fixture server failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
