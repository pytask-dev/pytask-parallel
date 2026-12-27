"""Run coroutine tasks on one event loop per named executor."""

from __future__ import annotations

import asyncio
import inspect
from concurrent.futures import Future
from concurrent.futures import wait
from contextvars import copy_context
from threading import Thread
from typing import TYPE_CHECKING

from pytask import Capacity
from pytask import Resources
from pytask import TaskResult
from pytask import collect_task_products
from pytask import invoke_task_async
from pytask import load_task_arguments

if TYPE_CHECKING:
    from collections.abc import Coroutine
    from typing import Any

    from pytask import PTask
    from pytask import Session


class _AsyncFuture(Future[TaskResult]):
    """Request cancellation on the loop, preserving a coroutine's late result."""

    def __init__(
        self, loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, TaskResult]
    ) -> None:
        super().__init__()
        self._loop = loop
        self._requested = False
        self._task: asyncio.Task[TaskResult]
        loop.call_soon_threadsafe(self._start, coro)

    def _start(self, coro: Coroutine[Any, Any, TaskResult]) -> None:
        self._task = self._loop.create_task(coro)
        self._task.add_done_callback(self._complete)

    def cancel(self) -> bool:
        """Return true only once the coroutine has actually cancelled."""
        if not self.done():
            # The loop processes _start before this callback, even on an
            # immediate stop. Only the loop thread accesses the asyncio task.
            self._loop.call_soon_threadsafe(self._request_cancel)
        return self.cancelled()

    def _request_cancel(self) -> None:
        if not self._requested:
            self._requested = self._task.cancel()

    def _complete(self, task: asyncio.Task[TaskResult]) -> None:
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


class AsyncioExecutor:
    """The coordinator owns submissions. Only task bodies run on the loop."""

    def __init__(self, _session: Session, *, n_workers: int = 100) -> None:
        self.limit = n_workers
        self.pending: set[Future[TaskResult]] = set()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.thread: Thread | None = None

    def capacity(self) -> Capacity:
        """Count accepted coroutines against the configured limit."""
        self.pending = {future for future in self.pending if not future.done()}
        return Capacity(
            Resources(self.limit), Resources(self.limit - len(self.pending))
        )

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Check compatibility before starting a dedicated loop thread."""
        if not inspect.iscoroutinefunction(task.function):
            msg = (
                f"Task {task.name!r} is synchronous. The asyncio executor accepts "
                "only async functions. Choose a threads or processes executor."
            )
            raise TypeError(msg)
        kwargs = load_task_arguments(task)
        if self.loop is None:
            self.loop = asyncio.new_event_loop()
            self.thread = Thread(
                target=self._run, args=(self.loop,), name="pytask-asyncio"
            )
            self.thread.start()

        async def run() -> TaskResult:
            try:
                out = await invoke_task_async(task, kwargs)
                # Await a Future directly. A child Task would re-raise SystemExit
                # or KeyboardInterrupt on the loop before this handler can catch it.
                write = asyncio.get_running_loop().run_in_executor(
                    None, copy_context().run, collect_task_products, task, out
                )
                try:
                    await asyncio.shield(write)
                except asyncio.CancelledError:
                    # Cancelling the coroutine cannot stop a thread writing products.
                    # Report its actual outcome to the coordinator during shutdown.
                    await write
            except (SystemExit, KeyboardInterrupt) as error:
                # A task must not stop the shared event loop.
                exc_info = (type(error), error, error.__traceback__)
            else:
                exc_info = None
            return TaskResult(
                carry_over_products=None,
                warning_reports=[],
                exc_info=exc_info,
                stdout="",
                stderr="",
            )

        future = _AsyncFuture(self.loop, run())
        self.pending.add(future)
        return future

    @staticmethod
    def _run(loop: asyncio.AbstractEventLoop) -> None:
        # Runner closes outstanding coroutines, async generators and I/O threads.
        with asyncio.Runner(loop_factory=lambda: loop):
            loop.run_forever()

    def shutdown(self) -> None:
        """Drain remaining submissions and close the loop after cancellation."""
        if self.loop is None or self.thread is None:
            return
        try:
            wait(future for future in self.pending if not future.done())
        finally:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self.thread.join()
            self.pending.clear()
