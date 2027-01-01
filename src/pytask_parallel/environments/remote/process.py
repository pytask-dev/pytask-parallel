"""Low-level subprocess execution for SSH preparation commands."""

from __future__ import annotations

import contextlib
import subprocess
import threading
import time
from typing import TYPE_CHECKING
from typing import BinaryIO

if TYPE_CHECKING:
    from collections.abc import Sequence
    from threading import Event


class _RawResult:
    def __init__(
        self,
        returncode: int,
        stdout: bytes,
        stderr: bytes,
        *,
        timed_out: bool = False,
        cancelled: bool = False,
    ) -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr
        self.timed_out = timed_out
        self.cancelled = cancelled


def _terminate(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    with contextlib.suppress(OSError):
        process.terminate()
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        with contextlib.suppress(OSError):
            process.kill()
        with contextlib.suppress(OSError):
            process.wait(timeout=2)


def _run_raw_process(
    argv: Sequence[str],
    *,
    input_bytes: bytes | None = None,
    input_file: BinaryIO | None = None,
    timeout: float | None = None,
    cancel: Event | None = None,
) -> _RawResult:
    if cancel is not None and cancel.is_set():
        return _RawResult(1, b"", b"", cancelled=True)
    process = subprocess.Popen(  # noqa: S603
        argv,
        stdin=subprocess.PIPE
        if input_bytes is not None
        else input_file or subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    stdout_chunks: list[bytes] = []
    stderr_chunks: list[bytes] = []

    def reader(stream: BinaryIO, target: list[bytes]) -> None:
        try:
            target.append(stream.read())
        except OSError:
            return
        finally:
            with contextlib.suppress(OSError):
                stream.close()

    out_thread = threading.Thread(
        target=reader, args=(process.stdout, stdout_chunks), daemon=True
    )
    err_thread = threading.Thread(
        target=reader, args=(process.stderr, stderr_chunks), daemon=True
    )
    out_thread.start()
    err_thread.start()
    timed_out = False
    cancelled = False
    try:
        if input_bytes is not None and process.stdin is not None:
            try:
                process.stdin.write(input_bytes)
                process.stdin.close()
            except OSError:
                pass
        deadline = None if timeout is None else time.monotonic() + timeout
        while process.poll() is None:
            if cancel is not None and cancel.is_set():
                cancelled = True
                _terminate(process)
                break
            if deadline is not None and time.monotonic() >= deadline:
                timed_out = True
                _terminate(process)
                break
            time.sleep(0.02)
    finally:
        if process.poll() is None:
            _terminate(process)
        out_thread.join(timeout=2)
        err_thread.join(timeout=2)
    return _RawResult(
        process.returncode if process.returncode is not None else 1,
        b"".join(stdout_chunks),
        b"".join(stderr_chunks),
        timed_out=timed_out,
        cancelled=cancelled,
    )
