"""Run several task payloads inside one allocation on a shared filesystem.

The worker initializes the interpreter, imports and source map once, then claims
assignments from a private inbox under the allocation directory. Each task still
has its own payload directory, result file, record and capture context. Tasks run
one at a time so parallel work comes from multiple allocations, not shared state.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import signal
import sys
import time
import traceback
from dataclasses import replace
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Event
from threading import Lock
from threading import Thread
from threading import current_thread
from threading import main_thread
from typing import TYPE_CHECKING
from typing import Any
from typing import TypeGuard

import cloudpickle
from pytask import TaskResult

from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.bootstrap import initialize_worker
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.process import publish_result
from pytask_parallel.workers.session import close_worker_sessions
from pytask_parallel.workers.session import owned_sessions

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)
_PERSIST_ATTEMPTS = 5


def _atomic_write(path: Path, data: bytes, *, mode: int = 0o600) -> None:
    temp_path = None
    try:
        with NamedTemporaryFile(
            mode="wb",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temp_path = Path(temporary.name)
            temporary.write(data)
            temporary.flush()
            os.fsync(temporary.fileno())
        temp_path.chmod(mode)
        temp_path.replace(path)
    except BaseException:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise


def _write_json(path: Path, value: object) -> None:
    _atomic_write(path, json.dumps(value).encode("utf-8"))


def _valid_task_name(name: object) -> TypeGuard[str]:
    return (
        isinstance(name, str)
        and bool(name)
        and name not in {".", ".."}
        and "/" not in name
        and "\\" not in name
        and "\x00" not in name
    )


def _positive_number(value: object, default: float) -> float:
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)) and value > 0:
        return float(value)
    return default


class _State:
    """Write private heartbeat and state snapshots for inspection."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self._lock = Lock()
        self._data: dict[str, object] = {
            "pid": os.getpid(),
            "state": "starting",
            "current_task": None,
            "heartbeat": time.time(),
            "started_at": time.time(),
            "tasks_completed": 0,
            "session_teardown_errors": [],
        }
        self._stop = Event()
        self._thread = Thread(
            target=self._heartbeat, name="pytask-slurm-heartbeat", daemon=True
        )

    def start(self) -> None:
        self.update()
        self._thread.start()

    def _persist(self, data: dict[str, object]) -> None:
        for attempt in range(_PERSIST_ATTEMPTS):
            try:
                _write_json(self.directory / "state.json", data)
            except OSError:
                if attempt == _PERSIST_ATTEMPTS - 1:
                    return
                time.sleep(0.01)
            else:
                return

    def update(self, **fields: object) -> None:
        with self._lock:
            self._data.update(fields)
            self._data["heartbeat"] = time.time()
            self._persist(dict(self._data))

    def _heartbeat(self) -> None:
        while not self._stop.wait(1.0):
            with self._lock:
                self._data["heartbeat"] = time.time()
                self._persist(dict(self._data))

    def close(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=2.0)


def _failure_result(error: BaseException) -> TaskResult:
    return TaskResult(
        carry_over_products=None,
        warning_reports=[],
        exc_info=(type(error), error, None),
        stdout="",
        stderr="",
    )


def _read_config(directory: Path) -> dict[str, object]:
    path = directory / "worker.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


class _StopRequested(BaseException):
    """Internal signal used to unwind a persistent worker without a result."""


def _stop_signal_handler(
    stop_requested: Event, closing: list[bool]
) -> Callable[[int, object], None]:
    def handler(signum: int, frame: object) -> None:
        del signum, frame
        if closing[0] or stop_requested.is_set():
            return
        stop_requested.set()
        raise _StopRequested

    return handler


def _install_stop_handlers(
    stop_requested: Event, closing: list[bool]
) -> list[tuple[int, Any]]:
    if os.name != "posix" or current_thread() is not main_thread():
        return []
    installed: list[tuple[int, Any]] = []
    handler = _stop_signal_handler(stop_requested, closing)
    for signum in (signal.SIGTERM, signal.SIGINT):
        try:
            previous = signal.getsignal(signum)
            signal.signal(signum, handler)  # type: ignore[arg-type]
        except (OSError, ValueError):
            continue
        installed.append((signum, previous))
    return installed


def _restore_stop_handlers(installed: list[tuple[int, Any]]) -> None:
    for signum, previous in installed:
        with contextlib.suppress(OSError, ValueError, TypeError):
            signal.signal(signum, previous)


def run(allocation: Path, work_root: Path) -> None:  # noqa: C901, PLR0912, PLR0915
    """Process task assignments until stopped, idle or the task limit is reached."""
    allocation = allocation.resolve()
    work_root = work_root.resolve()
    if allocation.parent != work_root:
        msg = "Allocation directory must be directly below the Slurm work_dir."
        raise ValueError(msg)
    bootstrap = WorkerBootstrap.read(allocation)
    initialize_worker(bootstrap)
    config = _read_config(allocation)
    raw_max_tasks = config.get("max_tasks")
    max_tasks: int | None = None
    if (
        isinstance(raw_max_tasks, int)
        and not isinstance(raw_max_tasks, bool)
        and raw_max_tasks >= 1
    ):
        max_tasks = raw_max_tasks
    idle_timeout = _positive_number(config.get("idle_timeout", 300.0), 300.0)
    poll_interval = _positive_number(config.get("poll_interval", 0.05), 0.05)
    inbox = allocation / "inbox"
    claimed = allocation / "claimed"
    stop_file = allocation / "stop"
    stop_file.parent.mkdir(parents=True, exist_ok=True)
    state = _State(allocation)
    stop_requested = Event()
    closing = [False]
    previous_handlers: list[tuple[int, Any]] = []
    completed = 0
    reason = "stopped"
    last_activity = time.monotonic()
    with owned_sessions():
        try:
            previous_handlers = _install_stop_handlers(stop_requested, closing)
            state.start()
            last_activity = time.monotonic()
            while True:
                if stop_requested.is_set():
                    reason = "signal"
                    break
                if stop_file.exists():
                    reason = "stopped"
                    break
                entry = None
                try:
                    for candidate in sorted(inbox.iterdir(), key=lambda p: p.name):
                        if candidate.name.startswith(".") or candidate.is_symlink():
                            continue
                        if not candidate.is_file():
                            continue
                        entry = candidate
                        break
                except FileNotFoundError:
                    inbox.mkdir(parents=True, exist_ok=True)
                    claimed.mkdir(parents=True, exist_ok=True)
                if entry is not None:
                    target = claimed / entry.name
                    try:
                        entry.replace(target)
                    except OSError:
                        continue
                    try:
                        assignment = json.loads(target.read_text(encoding="utf-8"))
                    except (OSError, UnicodeDecodeError, ValueError):
                        target.unlink(missing_ok=True)
                        continue
                    task_name = (
                        assignment.get("task") if isinstance(assignment, dict) else None
                    )
                    if not _valid_task_name(task_name):
                        target.unlink(missing_ok=True)
                        continue
                    task_dir = work_root / task_name
                    if (
                        task_dir.is_symlink()
                        or not task_dir.is_dir()
                        or task_dir.resolve().parent != work_root
                    ):
                        target.unlink(missing_ok=True)
                        continue
                    if (task_dir / "cancel").exists():
                        _write_json(
                            task_dir / "cancelled",
                            {"time": time.time(), "allocation": allocation.name},
                        )
                        state.update(state="idle", current_task=None)
                        target.unlink(missing_ok=True)
                        last_activity = time.monotonic()
                        continue
                    try:
                        task_bootstrap = WorkerBootstrap.read(task_dir)
                        if task_bootstrap.runtime_id != bootstrap.runtime_id:
                            msg = "Task runtime does not match its Slurm allocation."
                            raise RuntimeError(msg)  # noqa: TRY301
                    except Exception as error:  # noqa: BLE001
                        publish_result(task_dir, _failure_result(error))
                        target.unlink(missing_ok=True)
                        continue
                    if (task_dir / "cancel").exists():
                        _write_json(
                            task_dir / "cancelled",
                            {"time": time.time(), "allocation": allocation.name},
                        )
                        state.update(state="idle", current_task=None)
                        target.unlink(missing_ok=True)
                        last_activity = time.monotonic()
                        continue
                    _write_json(task_dir / "running", {"time": time.time()})
                    state.update(state="running", current_task=task_dir.name)
                    try:
                        with (task_dir / "input").open("rb") as stream:
                            invocation, argument = cloudpickle.load(stream)
                        if isinstance(invocation, WorkerInvocation) and not (
                            invocation.persistent
                        ):
                            invocation = replace(invocation, persistent=True)
                        result = invocation(argument)
                        if stop_requested.is_set():
                            raise _StopRequested  # noqa: TRY301
                        if not isinstance(result, TaskResult):
                            msg = "Invalid worker result"
                            raise TypeError(msg)  # noqa: TRY301
                    except Exception as error:  # noqa: BLE001
                        result = _failure_result(error)
                    if stop_requested.is_set():
                        raise _StopRequested  # noqa: TRY301
                    next_completed = completed + 1
                    will_stop = max_tasks is not None and next_completed >= max_tasks
                    if will_stop:
                        state.update(
                            state="stopping",
                            current_task=None,
                            tasks_completed=next_completed,
                        )
                    publish_result(task_dir, result)
                    completed = next_completed
                    target.unlink(missing_ok=True)
                    last_activity = time.monotonic()
                    if will_stop:
                        reason = "max_tasks"
                        break
                    state.update(
                        state="idle", current_task=None, tasks_completed=completed
                    )
                    continue
                if time.monotonic() - last_activity >= idle_timeout:
                    reason = "idle_timeout"
                    state.update(
                        state="stopping",
                        current_task=None,
                        tasks_completed=completed,
                    )
                    break
                time.sleep(poll_interval)
        except (_StopRequested, KeyboardInterrupt):
            reason = "signal"
        finally:
            closing[0] = True
            state.update(state="stopping", current_task=None, tasks_completed=completed)
            try:
                session_errors = close_worker_sessions(runtime_id=bootstrap.runtime_id)
            except BaseException as error:  # noqa: BLE001
                session_errors = [error]
            formatted_errors = [
                "".join(
                    traceback.format_exception(type(error), error, error.__traceback__)
                )
                for error in session_errors
            ]
            for error in session_errors:
                logger.error(
                    "Failed to close a pytask worker session.",
                    exc_info=(type(error), error, error.__traceback__),
                )
            _write_json(
                allocation / "teardown.json",
                {
                    "ok": not formatted_errors,
                    "errors": formatted_errors,
                    "time": time.time(),
                },
            )
            state.update(
                state="stopping",
                current_task=None,
                tasks_completed=completed,
                session_teardown_errors=formatted_errors,
            )
            state.close()
            state.update(
                state="stopped",
                current_task=None,
                tasks_completed=completed,
                session_teardown_errors=formatted_errors,
            )
            _write_json(
                allocation / "stopped",
                {
                    "reason": reason,
                    "tasks_completed": completed,
                    "time": time.time(),
                    "teardown_errors": formatted_errors,
                },
            )
            _restore_stop_handlers(previous_handlers)


if __name__ == "__main__":
    if len(sys.argv) != 3:  # noqa: PLR2004
        msg = "Usage: python -m pytask_parallel.workers.persistent ALLOCATION WORK_ROOT"
        raise SystemExit(msg)
    run(Path(sys.argv[1]), Path(sys.argv[2]))
