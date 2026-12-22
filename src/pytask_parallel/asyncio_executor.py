"""Run coroutine tasks on one event loop per named executor."""

from __future__ import annotations

import asyncio
import inspect
from concurrent.futures import Future
from concurrent.futures import wait
from threading import Thread
from typing import TYPE_CHECKING

from pytask import Capacity
from pytask import Resources
from pytask import TaskResult
from pytask import collect_task_products
from pytask import invoke_task_async
from pytask import load_task_arguments

if TYPE_CHECKING:
    from pytask import PTask
    from pytask import Session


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
                # Saving may involve blocking I/O. Keep it off the event loop.
                await asyncio.to_thread(collect_task_products, task, out)
            except (asyncio.CancelledError, SystemExit, KeyboardInterrupt) as error:
                # A task must not stop the shared loop or leave wait() blocked
                # on a self-cancelled future. Coordinator cancellation still
                # cancels the outer concurrent future during shutdown.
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

        future = asyncio.run_coroutine_threadsafe(run(), self.loop)
        self.pending.add(future)
        return future

    @staticmethod
    def _run(loop: asyncio.AbstractEventLoop) -> None:
        # Runner closes outstanding coroutines, async generators and I/O threads.
        with asyncio.Runner(loop_factory=lambda: loop):
            loop.run_forever()

    def shutdown(self, *, cancel: bool) -> None:
        """Drain or cancel outstanding submissions and close the loop."""
        if self.loop is None or self.thread is None:
            return
        try:
            if cancel:
                for future in self.pending:
                    future.cancel()
            elif self.pending:
                wait(self.pending)
        finally:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self.thread.join()
            self.pending.clear()
