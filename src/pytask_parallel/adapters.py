"""Adapt pool and distributed workers to pytask's experimental scheduler."""

from __future__ import annotations

from concurrent.futures import Executor
from concurrent.futures import Future
from concurrent.futures import wait
from functools import partial
from typing import TYPE_CHECKING
from typing import Any

from pytask import Capacity
from pytask import Resources
from pytask import TaskResult
from pytask import hookimpl

from pytask_parallel.backends import ParallelBackend
from pytask_parallel.backends import WorkerType
from pytask_parallel.backends import independent_loky_executor
from pytask_parallel.backends import registry
from pytask_parallel.backends import set_worker_root
from pytask_parallel.execute import submit_task
from pytask_parallel.typing import is_coiled_function
from pytask_parallel.utils import prepare_task_for_serialization

if TYPE_CHECKING:
    from pytask import PTask
    from pytask import Session
    from pytask import TaskWorker


def register_executors(config: dict[str, Any]) -> None:
    """Expose the legacy pool builders under their string names."""
    # Importing pytask discovers this plugin while the executor may still be loading.
    from pytask_parallel.asyncio_executor import AsyncioExecutor  # noqa: PLC0415

    config["executors"].register(
        "asyncio", AsyncioExecutor, shared_memory=True, exclusive_process=False
    )
    for kind in ParallelBackend:
        if kind != ParallelBackend.NONE:
            backend = registry.registry.get(kind)
            shared = backend is not None and backend.worker_type == WorkerType.THREADS
            config["executors"].register(
                kind.value,
                partial(ParallelExecutor, kind),
                shared_memory=shared,
                exclusive_process=not shared and kind != ParallelBackend.DASK,
            )


@hookimpl
def pytask_unconfigure() -> None:
    """Discard custom builders registered by the project."""
    registry.reset()


class _DistributedFuture(Future[TaskResult]):
    """Bridge a distributed job without discarding results on a failed cancel."""

    def __init__(self, source: Any) -> None:  # noqa: ANN401
        super().__init__()
        self._source = source
        source.add_done_callback(self._complete)

    def cancel(self) -> bool:
        """Forward a request and only mark cancellation confirmed by the source."""
        if not self.done() and not self._source.done():
            self._source.cancel()
        if self._source.cancelled():
            return super().cancel()
        return self.cancelled()

    def _complete(self, done: Any) -> None:  # noqa: ANN401
        if done.cancelled():
            super().cancel()
        # Notify concurrent.futures.wait even for a remote cancellation.
        if not self.set_running_or_notify_cancel():
            return
        try:
            result = done.result()
        except BaseException as error:  # noqa: BLE001
            self.set_exception(error)
        else:
            self.set_result(result)


def _as_future(source: Any) -> Future[TaskResult]:  # noqa: ANN401
    """Keep native futures and their cancellation semantics intact."""
    return source if isinstance(source, Future) else _DistributedFuture(source)


class ParallelExecutor:
    """Let core drive the build while this adapter manages the worker pool."""

    def __init__(
        self,
        kind: ParallelBackend,
        session: Session,
        *,
        worker: TaskWorker,
        n_workers: int | None = None,
    ) -> None:
        self.worker = worker
        self.session = session
        self.kind = kind
        self.pending: set[Future[TaskResult]] = set()
        workers = n_workers if n_workers is not None else session.config["n_workers"]
        # Preserve adaptive submission for Coiled functions.
        self.adaptive = not session.config["_named_executors"] and any(
            is_coiled_function(task) for task in session.tasks
        )
        self.workers = workers
        self.pool: Executor | None = None

    def capacity(self) -> Capacity:
        """Report free slots including reservations for outstanding jobs."""
        self.pending = {f for f in self.pending if not f.done()}
        limit = len(self.session.tasks) if self.adaptive else self.workers
        return Capacity(
            total=Resources(None if self.adaptive else self.workers),
            available=Resources(max(0, limit - len(self.pending))),
        )

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Submit through the configured worker or staged remote adapter."""
        if self.session.config["_named_executors"] and is_coiled_function(task):
            msg = "Coiled functions cannot override a named executor."
            raise ValueError(msg)
        if self.pool is None:
            set_worker_root(self.session.config["root"])
            if (
                self.kind == ParallelBackend.LOKY
                and self.session.config["_named_executors"]
            ):
                self.pool = independent_loky_executor(self.workers)
            else:
                self.pool = registry.get_parallel_backend(
                    self.kind, n_workers=self.workers
                )
        local = {
            ParallelBackend.THREADS,
            ParallelBackend.LOKY,
            ParallelBackend.PROCESSES,
        }
        if (
            self.kind in local
            and not registry.registry[self.kind].remote
            and not is_coiled_function(task)
        ):
            if not self.worker.shared_memory:
                prepare_task_for_serialization(task)
            job = self.pool.submit(self.worker.run, task)
        else:
            # Distributed and custom pools retain their existing staging contract.
            job = submit_task(self.session, task, self.kind, self.pool)
        future = _as_future(job)
        self.pending.add(future)
        return future

    def shutdown(self) -> None:
        """Drain outstanding workers, including remote jobs outside the pool."""
        try:
            if self.pool is not None:
                self.pool.shutdown(wait=True)
            wait(future for future in self.pending if not future.done())
        finally:
            self.pending.clear()
