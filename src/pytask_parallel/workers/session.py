"""Reuse persistent pytask worker sessions inside long-lived worker processes.

Core ``pytask.WorkerSession`` owns synchronization, setup failures and teardown.
Owned workers create an explicit :class:`PersistentSessions` registry with
:func:`owned_sessions`; only deserialized distributed callables fall back to a
worker-side module registry because they have no driver process object to attach
the cache to. Executors own process lifetime and close their registry explicitly.
"""

from __future__ import annotations

import atexit
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import fields
from threading import Condition
from threading import RLock
from threading import get_ident
from typing import TYPE_CHECKING

from pytask_parallel.environments.types import digest_json

if TYPE_CHECKING:
    from collections.abc import Generator

    from pytask import PTask
    from pytask import TaskResult
    from pytask import TaskWorker
    from pytask import WorkerSession

logger = logging.getLogger(__name__)


class PersistentSessions:
    """Worker-local cache of persistent sessions keyed by runtime and policy."""

    def __init__(self) -> None:
        self._sessions: dict[tuple[str, str], WorkerSession] = {}
        self._lock = RLock()
        self._condition = Condition(self._lock)
        self._close_scopes: list[tuple[str | None, str | None, int]] = []
        self._tearing_down: set[tuple[str, str]] = set()

    @staticmethod
    def _matches(
        key: tuple[str, str], runtime_id: str | None, policy: str | None
    ) -> bool:
        return (runtime_id is None or key[0] == runtime_id) and (
            policy is None or key[1] == policy
        )

    def _close_active_for(self, key: tuple[str, str]) -> bool:
        return any(
            self._matches(key, runtime_id, policy)
            for runtime_id, policy, _owner in self._close_scopes
        )

    def get_session(self, worker: TaskWorker, runtime_id: str) -> WorkerSession:
        """Return a live session, replacing closing or failed-setup sessions."""
        key = worker_session_key(worker, runtime_id)
        while True:
            session_to_close = None
            with self._condition:
                owner = get_ident()
                if any(
                    owner == close_owner and self._matches(key, close_runtime, policy)
                    for close_runtime, policy, close_owner in self._close_scopes
                ):
                    msg = (
                        "Cannot create a worker session while its registry is closing."
                    )
                    raise RuntimeError(msg)
                while key in self._tearing_down or self._close_active_for(key):
                    self._condition.wait()
                session = self._sessions.get(key)
                if session is None:
                    session = worker.session()
                    self._sessions[key] = session
                    return session
                if not session.closing and session.setup_error is None:
                    return session
                self._sessions.pop(key, None)
                self._tearing_down.add(key)
                session_to_close = session
            try:
                session_to_close.close()
            except BaseException:
                logger.exception("Failed to close a pytask worker session.")
            finally:
                with self._condition:
                    self._tearing_down.discard(key)
                    self._condition.notify_all()

    def discard(self, key: tuple[str, str], session: WorkerSession) -> None:
        """Forget the session only when it is still the cached value for the key."""
        with self._lock:
            if self._sessions.get(key) is session:
                self._sessions.pop(key, None)

    def run_task(self, worker: TaskWorker, runtime_id: str, task: PTask) -> TaskResult:
        """Run one synchronous task in this registry's cached session."""
        key = worker_session_key(worker, runtime_id)
        while True:
            session = self.get_session(worker, runtime_id)
            try:
                return session.run(task)
            except RuntimeError as error:
                if not _is_unusable_session_error(error) or not session.closing:
                    raise
                self.discard(key, session)

    async def run_task_async(
        self, worker: TaskWorker, runtime_id: str, task: PTask
    ) -> TaskResult:
        """Run one asynchronous task in this registry's cached session."""
        key = worker_session_key(worker, runtime_id)
        while True:
            session = self.get_session(worker, runtime_id)
            try:
                return await session.run_async(task)
            except RuntimeError as error:
                if not _is_unusable_session_error(error) or not session.closing:
                    raise
                self.discard(key, session)

    def needs_restart(self, worker: TaskWorker, runtime_id: str) -> bool:
        """Return whether the cached session failed setup or is closing."""
        key = worker_session_key(worker, runtime_id)
        with self._lock:
            session = self._sessions.get(key)
        if session is None:
            return False
        return session.closing or session.setup_error is not None

    def close(
        self, runtime_id: str | None = None, *, worker: TaskWorker | None = None
    ) -> list[BaseException]:
        """Close matching sessions and return every teardown failure."""
        policy = worker_policy_key(worker) if worker is not None else None
        scope = (runtime_id, policy, get_ident())
        errors: list[BaseException] = []
        with self._condition:
            self._close_scopes.append(scope)
        try:
            while True:
                with self._condition:
                    while any(
                        self._matches(key, runtime_id, policy)
                        for key in self._tearing_down
                    ):
                        self._condition.wait()
                    sessions = [
                        (key, session)
                        for key, session in self._sessions.items()
                        if self._matches(key, runtime_id, policy)
                    ]
                    if not sessions:
                        break
                    for key, _session in sessions:
                        self._sessions.pop(key, None)
                        self._tearing_down.add(key)
                try:
                    for _key, session in sessions:
                        try:
                            session.close()
                        except BaseException as error:
                            errors.append(error)
                            logger.exception("Failed to close a pytask worker session.")
                finally:
                    with self._condition:
                        for key, _session in sessions:
                            self._tearing_down.discard(key)
                        self._condition.notify_all()
        finally:
            with self._condition:
                self._close_scopes.remove(scope)
                self._condition.notify_all()
        return errors


_DESERIALIZED_SESSIONS = PersistentSessions()
_ACTIVE_SESSIONS: ContextVar[PersistentSessions | None] = ContextVar(
    "pytask_parallel_worker_sessions", default=None
)


def current_sessions() -> PersistentSessions:
    """Return the explicit worker registry or the deserialized-callable registry."""
    return _ACTIVE_SESSIONS.get() or _DESERIALIZED_SESSIONS


@contextmanager
def owned_sessions() -> Generator[PersistentSessions, None, None]:
    """Own a fresh session registry for one worker process."""
    sessions = PersistentSessions()
    token = _ACTIVE_SESSIONS.set(sessions)
    try:
        yield sessions
    finally:
        _ACTIVE_SESSIONS.reset(token)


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


def _is_unusable_session_error(error: RuntimeError) -> bool:
    return "closed WorkerSession" in str(error)


def get_worker_session(worker: TaskWorker, runtime_id: str) -> WorkerSession:
    """Return a lazy persistent session for this runtime and worker policy."""
    return current_sessions().get_session(worker, runtime_id)


def run_persistent_task(worker: TaskWorker, runtime_id: str, task: PTask) -> TaskResult:
    """Run a synchronous task in the current registry's persistent session."""
    return current_sessions().run_task(worker, runtime_id, task)


async def run_persistent_task_async(
    worker: TaskWorker, runtime_id: str, task: PTask
) -> TaskResult:
    """Run an async task in the current registry's persistent session."""
    return await current_sessions().run_task_async(worker, runtime_id, task)


def persistent_session_needs_restart(worker: TaskWorker, runtime_id: str) -> bool:
    """Return whether the cached session failed setup or was closed."""
    return current_sessions().needs_restart(worker, runtime_id)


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
    """Close matching sessions in the current registry and return every error."""
    return current_sessions().close(runtime_id, worker=worker)


def _close_at_exit() -> None:
    _DESERIALIZED_SESSIONS.close()


atexit.register(_close_at_exit)
