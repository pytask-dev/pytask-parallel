"""Run coroutine tasks on one event loop per named executor."""

from __future__ import annotations

import inspect
from typing import TYPE_CHECKING

from pytask import Capacity
from pytask import Resources
from pytask import TaskResult
from pytask import TaskWorker

from pytask_parallel.event_loop import EventLoopRunner

if TYPE_CHECKING:
    from concurrent.futures import Future

    from pytask import PTask
    from pytask import Session


class AsyncioExecutor:
    """The coordinator owns submissions. Only task bodies run on the loop."""

    def __init__(
        self,
        _session: Session,
        *,
        worker: TaskWorker | None = None,
        n_workers: int = 100,
    ) -> None:
        self.worker = worker or TaskWorker(shared_memory=True, exclusive_process=False)
        self.limit = n_workers
        self.pending: set[Future[TaskResult]] = set()
        self.runner = EventLoopRunner("pytask-asyncio")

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
        future = self.runner.submit(self.worker.run_async(task))
        self.pending.add(future)
        return future

    def shutdown(self) -> None:
        """Drain remaining submissions and close the dedicated loop."""
        self.runner.shutdown()
        self.pending.clear()
