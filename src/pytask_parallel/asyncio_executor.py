"""Run coroutine tasks on one event loop per named executor."""

from __future__ import annotations

import inspect
from typing import TYPE_CHECKING

from pytask import TaskResult
from pytask import TaskWorker

from pytask_parallel.event_loop import EventLoopRunner
from pytask_parallel.remote import Executor
from pytask_parallel.remote import FixedCapacity

if TYPE_CHECKING:
    from collections.abc import Callable
    from concurrent.futures import Future

    from pytask import PTask
    from pytask import Session


def create_asyncio_executor(
    _session: Session,
    *,
    worker: TaskWorker | None = None,
    n_workers: int = 100,
    notify_capacity_changed: Callable[[], None] | None = None,  # noqa: ARG001
) -> Executor[AsyncioBackend]:
    """Bind the asynchronous entry point to a dedicated loop."""
    worker = worker or TaskWorker(shared_memory=True, exclusive_process=False)
    return Executor(AsyncioBackend(worker), FixedCapacity(n_workers))


class AsyncioBackend:
    """Run user coroutines independently of the staging loop."""

    def __init__(self, worker: TaskWorker) -> None:
        self.func = worker.run_async
        self.runner = EventLoopRunner("pytask-asyncio")

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Check compatibility before starting a dedicated loop thread."""
        if not inspect.iscoroutinefunction(task.function):
            msg = (
                f"Task {task.name!r} is synchronous. The asyncio executor accepts "
                "only async functions. Choose a threads or processes executor."
            )
            raise TypeError(msg)
        return self.runner.submit(self.func(task))

    def shutdown(self) -> None:
        """Close the loop after all submitted coroutines settle."""
        self.runner.shutdown()
