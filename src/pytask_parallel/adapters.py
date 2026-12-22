"""Adapt pool and distributed workers to pytask's experimental scheduler."""

from __future__ import annotations

from concurrent.futures import Future
from functools import partial
from typing import TYPE_CHECKING
from typing import Any

from pytask import Capacity
from pytask import Resources
from pytask import hookimpl

from pytask_parallel.backends import ParallelBackend
from pytask_parallel.backends import registry
from pytask_parallel.backends import set_worker_root
from pytask_parallel.execute import submit_task
from pytask_parallel.typing import is_coiled_function

if TYPE_CHECKING:
    from pytask import PTask
    from pytask import Session
    from pytask import TaskResult


def register_executors(config: dict[str, Any]) -> None:
    """Expose the legacy pool builders under their string names."""
    for kind in ParallelBackend:
        if kind != ParallelBackend.NONE:
            config["executors"].register(kind.value, partial(ParallelExecutor, kind))


@hookimpl
def pytask_unconfigure() -> None:
    """Discard custom builders registered by the project."""
    registry.reset()


def _as_future(source: Any) -> Future[TaskResult]:  # noqa: ANN401
    """Bridge Coiled's distributed futures to concurrent.futures.wait."""
    if isinstance(source, Future):
        return source

    future: Future[TaskResult] = Future()

    def complete(done: Any) -> None:  # noqa: ANN401
        if not future.set_running_or_notify_cancel():
            return
        try:
            result = done.result()
        except BaseException as error:  # noqa: BLE001
            future.set_exception(error)
        else:
            future.set_result(result)

    source.add_done_callback(complete)
    return future


class ParallelExecutor:
    """Let core drive the build while this adapter manages the worker pool."""

    def __init__(self, kind: ParallelBackend, session: Session) -> None:
        self.session = session
        self.kind = kind
        self.pending: dict[Future[TaskResult], Any] = {}
        workers = session.config["n_workers"]
        # Preserve adaptive submission for Coiled functions.
        self.adaptive = any(is_coiled_function(task) for task in session.tasks)
        self.workers = workers
        set_worker_root(session.config["root"])
        self.pool = registry.get_parallel_backend(kind, n_workers=workers)

    def capacity(self) -> Capacity:
        """Report free slots including reservations for outstanding jobs."""
        self.pending = {f: job for f, job in self.pending.items() if not f.done()}
        limit = len(self.session.tasks) if self.adaptive else self.workers
        return Capacity(
            total=Resources(None if self.adaptive else self.workers),
            available=Resources(max(0, limit - len(self.pending))),
        )

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Submit with the same argument staging and capture as the legacy engine."""
        job = submit_task(self.session, task, self.kind, self.pool)
        future = _as_future(job)
        self.pending[future] = job
        return future

    def shutdown(self, *, cancel: bool) -> None:
        """Cancel outstanding jobs on early stop and drain owned workers."""
        try:
            if cancel:
                for future, job in self.pending.items():
                    if not future.done():
                        job.cancel()
        finally:
            self.pool.shutdown(wait=True)
            self.pending.clear()
