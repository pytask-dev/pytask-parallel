"""Reuse persistent pytask worker sessions inside long-lived worker processes.

This module is the shared worker-side session adapter for every executor. Core
``pytask.WorkerSession`` owns synchronization, setup failures and teardown; this
module only keeps the worker-local cache keyed by runtime and worker policy.
Executors own worker process lifetime and explicitly close these sessions at
shutdown or after a cached setup failure.
"""

from __future__ import annotations

import atexit
import logging
from dataclasses import fields
from threading import RLock
from typing import TYPE_CHECKING

from pytask_parallel.environments.types import digest_json

if TYPE_CHECKING:
    from pytask import PTask
    from pytask import TaskResult
    from pytask import TaskWorker
    from pytask import WorkerSession

logger = logging.getLogger(__name__)

_SESSIONS: dict[tuple[str, str], WorkerSession] = {}
_LOCK = RLock()


def worker_policy_key(worker: TaskWorker) -> str:
    """Serialize a TaskWorker policy into a stable cache key component."""
    values = []
    for field in fields(worker):
        value = getattr(worker, field.name)
        if isinstance(value, tuple):
            value = list(value)
        values.append([field.name, value])
    return digest_json(values)


def worker_session_key(worker: TaskWorker, runtime_id: str) -> tuple[str, str]:
    """Identify one persistent worker session by runtime and policy."""
    return runtime_id, worker_policy_key(worker)


def _get_session(worker: TaskWorker, runtime_id: str) -> WorkerSession:
    key = worker_session_key(worker, runtime_id)
    with _LOCK:
        session = _SESSIONS.get(key)
        if session is None or session.closing:
            session = worker.session()
            _SESSIONS[key] = session
        return session


def get_worker_session(worker: TaskWorker, runtime_id: str) -> WorkerSession:
    """Return a lazy persistent session for this runtime and worker policy."""
    return _get_session(worker, runtime_id)


def _is_unusable_session_error(error: RuntimeError) -> bool:
    return "closed WorkerSession" in str(error)


def run_persistent_task(worker: TaskWorker, runtime_id: str, task: PTask) -> TaskResult:
    """Run a synchronous task in the cached persistent worker session."""
    key = worker_session_key(worker, runtime_id)
    while True:
        session = _get_session(worker, runtime_id)
        try:
            return session.run(task)
        except RuntimeError as error:
            if not _is_unusable_session_error(error) or not session.closing:
                raise
            with _LOCK:
                if _SESSIONS.get(key) is session:
                    _SESSIONS.pop(key, None)


async def run_persistent_task_async(
    worker: TaskWorker, runtime_id: str, task: PTask
) -> TaskResult:
    """Run an async worker task in the cached persistent worker session."""
    key = worker_session_key(worker, runtime_id)
    while True:
        session = _get_session(worker, runtime_id)
        try:
            return await session.run_async(task)
        except RuntimeError as error:
            if not _is_unusable_session_error(error) or not session.closing:
                raise
            with _LOCK:
                if _SESSIONS.get(key) is session:
                    _SESSIONS.pop(key, None)


def persistent_session_needs_restart(worker: TaskWorker, runtime_id: str) -> bool:
    """Return whether the cached session failed setup or was closed."""
    key = worker_session_key(worker, runtime_id)
    with _LOCK:
        session = _SESSIONS.get(key)
    if session is None:
        return False
    return session.closing or session.setup_error is not None


def validate_worker_session_api() -> None:
    """Validate pytask's persistent worker lifecycle API in this interpreter."""
    import pytask  # noqa: PLC0415

    missing: list[str] = []
    task_worker = getattr(pytask, "TaskWorker", None)
    if task_worker is None or not callable(getattr(task_worker, "session", None)):
        missing.append("TaskWorker.session")
    worker_session = getattr(pytask, "WorkerSession", None)
    if worker_session is None:
        missing.append("WorkerSession")
    else:
        missing.extend(
            f"WorkerSession.{name}"
            for name in ("start", "run", "run_async", "close")
            if not callable(getattr(worker_session, name, None))
        )
        missing.extend(
            f"WorkerSession.{name}"
            for name in ("closed", "closing", "setup_error")
            if not hasattr(worker_session, name)
        )
    if missing:
        msg = (
            "Prepared pytask does not provide the persistent worker lifecycle "
            f"API (missing {', '.join(missing)}). Install pytask>=0.7.2 or use "
            "environment = 'existing'."
        )
        raise RuntimeError(msg)


def close_worker_sessions(
    runtime_id: str | None = None, *, worker: TaskWorker | None = None
) -> list[BaseException]:
    """Close matching cached sessions and return every teardown failure.

    Errors are logged per session so worker shutdown continues and other
    sessions are still closed. Callers that want to surface failures can act on
    the returned list.
    """
    policy = worker_policy_key(worker) if worker is not None else None
    with _LOCK:
        keys = [
            key
            for key in _SESSIONS
            if (runtime_id is None or key[0] == runtime_id)
            and (policy is None or key[1] == policy)
        ]
        sessions = [_SESSIONS.pop(key) for key in keys]
    errors: list[BaseException] = []
    for session in sessions:
        try:
            session.close()
        except BaseException as error:
            errors.append(error)
            logger.exception("Failed to close a pytask worker session.")
    return errors


def _close_at_exit() -> None:
    close_worker_sessions()


atexit.register(_close_at_exit)
