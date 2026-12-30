"""Bridge a coordinator thread and a lazily started asyncio loop."""

from __future__ import annotations

import asyncio
from concurrent.futures import Future
from concurrent.futures import wait
from contextvars import Context
from contextvars import copy_context
from threading import Lock
from threading import Thread
from typing import TYPE_CHECKING

from pytask import TaskResult

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Coroutine
    from typing import Any


class _AsyncFuture(Future[TaskResult]):
    """Request cancellation on the loop, preserving a coroutine's late result."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        coro: Coroutine[Any, Any, TaskResult],
        on_cancel: Callable[[], None] | None,
        context: Context,
    ) -> None:
        super().__init__()
        self._loop = loop
        self._requested = False
        self._on_cancel = on_cancel
        self._context = context
        self._task: asyncio.Task[TaskResult]
        loop.call_soon_threadsafe(self._start, coro, context=context)

    def _start(self, coro: Coroutine[Any, Any, TaskResult]) -> None:
        self._task = self._loop.create_task(coro)
        self._task.add_done_callback(self._complete)

    def cancel(self) -> bool:
        """Return true only once the coroutine has actually cancelled."""
        if not self.done():
            # The loop processes _start before this callback, even on an
            # immediate stop. Only the loop thread accesses the asyncio task.
            self._loop.call_soon_threadsafe(self._request_cancel, context=self._context)
        return self.cancelled()

    def _request_cancel(self) -> None:
        if self._requested or self._task.done():
            return
        if self._on_cancel is None:
            self._requested = self._task.cancel()
        else:
            self._requested = True
            self._on_cancel()

    def _complete(self, task: asyncio.Task[TaskResult]) -> None:
        self._on_cancel = None
        if task.cancelled() and self._requested:
            super().cancel()
            self.set_running_or_notify_cancel()
            return
        try:
            result = task.result()
        except BaseException as error:  # noqa: BLE001
            self.set_exception(error)
        else:
            self.set_result(result)


class EventLoopRunner:
    """One owner submits and drains work from the coordinator thread."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.loop: asyncio.AbstractEventLoop | None = None
        self.thread: Thread | None = None
        self._closed = False
        self._lock = Lock()
        self._pending: set[Future[TaskResult]] = set()

    def submit(
        self,
        coro: Coroutine[Any, Any, TaskResult],
        *,
        on_cancel: Callable[[], None] | None = None,
    ) -> Future[TaskResult]:
        """Run on_cancel on the loop when supplied, otherwise cancel the task."""
        if self._closed:
            coro.close()
            msg = "Cannot submit to a closed event loop runner."
            raise RuntimeError(msg)
        context = copy_context()
        if self.loop is None:
            loop = None
            try:
                loop = asyncio.new_event_loop()
                thread = Thread(
                    target=self._run,
                    args=(loop,),
                    name=self.name,
                )
                thread.start()
            except BaseException:
                coro.close()
                if loop is not None:
                    loop.close()
                raise
            self.loop = loop
            self.thread = thread
        future = _AsyncFuture(self.loop, coro, on_cancel, context)
        with self._lock:
            self._pending.add(future)
        future.add_done_callback(self._discard)
        return future

    def _discard(self, future: Future[TaskResult]) -> None:
        with self._lock:
            self._pending.discard(future)

    @staticmethod
    def _run(loop: asyncio.AbstractEventLoop) -> None:
        with asyncio.Runner(loop_factory=lambda: loop):
            loop.run_forever()

    def shutdown(self) -> None:
        """Drain all submitted work before closing the loop and its I/O pool."""
        if self._closed:
            return
        self._closed = True
        if self.loop is None or self.thread is None:
            return
        try:
            with self._lock:
                pending = self._pending.copy()
            wait(pending)
        finally:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self.thread.join()
            self._pending.clear()
