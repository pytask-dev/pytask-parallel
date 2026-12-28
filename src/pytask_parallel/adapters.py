"""Adapt pool and distributed workers to pytask's experimental scheduler."""

from __future__ import annotations

import inspect
import re
from concurrent.futures import Executor
from concurrent.futures import Future
from dataclasses import replace
from functools import partial
from importlib import import_module
from threading import Lock
from typing import TYPE_CHECKING
from typing import Any
from typing import Generic
from typing import TypeVar
from uuid import NAMESPACE_URL
from uuid import uuid4
from uuid import uuid5

from pytask import TaskResult
from pytask import hookimpl

from pytask_parallel.backends import ParallelBackend
from pytask_parallel.backends import WorkerType
from pytask_parallel.backends import independent_loky_executor
from pytask_parallel.backends import registry
from pytask_parallel.backends import set_worker_root
from pytask_parallel.event_loop import EventLoopRunner
from pytask_parallel.execute import submit_task
from pytask_parallel.remote import DirectExecutor
from pytask_parallel.remote import StagingExecutor
from pytask_parallel.transport import InlineTransport
from pytask_parallel.transport import run_remote_task
from pytask_parallel.typing import is_coiled_function
from pytask_parallel.utils import prepare_task_for_serialization

if TYPE_CHECKING:
    from collections.abc import Callable

    from pytask import PTask
    from pytask import Session
    from pytask import TaskWorker

    from pytask_parallel.remote import Backend
    from pytask_parallel.transport import Payload
    from pytask_parallel.transport import RemoteResult


def register_executors(config: dict[str, Any]) -> None:
    """Expose the legacy pool builders under their string names."""
    # Importing pytask discovers this plugin while the executor may still be loading.
    from pytask_parallel.asyncio_executor import create_asyncio_executor  # noqa: PLC0415

    config["executors"].register(
        "asyncio", create_asyncio_executor, shared_memory=True, exclusive_process=False
    )
    config["executors"].register(
        "coiled", create_coiled_executor, shared_memory=False, exclusive_process=False
    )
    for kind in ParallelBackend:
        if kind != ParallelBackend.NONE:
            backend = registry.registry.get(kind)
            shared = backend is not None and backend.worker_type == WorkerType.THREADS
            config["executors"].register(
                kind.value,
                partial(create_pool_executor, kind),
                shared_memory=shared,
                exclusive_process=not shared and kind != ParallelBackend.DASK,
            )


@hookimpl
def pytask_unconfigure(session: Session) -> None:
    """Discard custom builders registered by the project."""
    registry.reset()
    runner = session.config.pop("_remote_runner", None)
    if runner is not None:
        runner.shutdown()


@hookimpl
def pytask_collect_task_teardown(task: PTask) -> None:
    """Keep decorator-driven provisioning confined to legacy execution."""
    if is_coiled_function(task):
        msg = (
            'Replace @coiled.function with @task(executor="compute") and '
            'configure executors.compute with type = "coiled".'
        )
        raise ValueError(msg)


_T = TypeVar("_T")


class _DistributedFuture(Future[_T], Generic[_T]):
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


def create_pool_executor(
    kind: ParallelBackend,
    session: Session,
    *,
    worker: TaskWorker,
    n_workers: int | None = None,
) -> DirectExecutor:
    """Bind the common worker and let the coordinator measure capacity."""
    limit = n_workers if n_workers is not None else session.config["n_workers"]
    return DirectExecutor(PoolBackend(kind, session, worker, limit), limit)


class PoolBackend:
    """Start a local pool on demand."""

    def __init__(
        self, kind: ParallelBackend, session: Session, worker: TaskWorker, workers: int
    ) -> None:
        self.worker = worker
        self.session = session
        self.kind = kind
        self.workers = workers
        self.pool: Executor | None = None

    def submit(self, task: PTask, argument: PTask) -> Future[TaskResult]:
        """Submit through the configured worker or staged remote adapter."""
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
        if self.kind in local and not registry.registry[self.kind].remote:
            if not self.worker.shared_memory:
                prepare_task_for_serialization(argument)
            job = self.pool.submit(self.worker.run, argument)
        else:
            # Distributed and custom pools retain their existing staging contract.
            job = submit_task(self.session, task, self.kind, self.pool)
        return _as_future(job)

    def shutdown(self) -> None:
        """Close a provisioned pool."""
        if self.pool is not None:
            self.pool.shutdown(wait=True)


def _task_key(task: PTask) -> str:
    """Group duration estimates by definition, keeping submissions unique."""
    func = task.function
    name = getattr(func, "__qualname__", type(func).__qualname__)
    source = getattr(task, "path", None) or getattr(func, "__module__", "")
    token = uuid5(NAMESPACE_URL, f"{source}::{name}").hex[:12]
    label = re.sub(r"\W", "_", name)
    return f"pytask_{label}_{token}-0{uuid4().hex}"


_Arg = TypeVar("_Arg")


class CoiledBackend(Generic[_Arg, _T]):
    """Bind one callable per route, leaving cluster lifetime to Coiled."""

    def __init__(self, func: Callable[[_Arg], _T], options: dict[str, object]) -> None:
        self._factory: Any = import_module("coiled").function
        inspect.signature(self._factory).bind(**options)
        self.func = func
        self._options = options
        self._function: Any = None
        self._lock = Lock()

    def submit(self, task: PTask, argument: _Arg) -> Future[_T]:
        """Forward a unique key with a stable task prefix."""
        with self._lock:
            if self._function is None:
                self._function = self._factory(**self._options)(self.func)
        if argument is task:
            prepare_task_for_serialization(task)
        job = self._function.submit(argument, key=_task_key(task))
        return job if isinstance(job, Future) else _DistributedFuture(job)

    def shutdown(self) -> None:
        """Coiled manages warm starts and client cleanup."""


def create_coiled_executor(
    session: Session,
    *,
    worker: TaskWorker,
    n_workers: int | list[int] | None = None,
    transport: str | None = None,
    **options: object,
) -> StagingExecutor | DirectExecutor:
    """Configure the worker, admission limit and transport for a Coiled route."""
    if n_workers is not None and not (
        (type(n_workers) is int and n_workers > 0)
        or (
            isinstance(n_workers, list)
            and len(n_workers) == 2  # noqa: PLR2004
            and all(type(n) is int for n in n_workers)
            and 0 <= n_workers[0] <= n_workers[1]
            and n_workers[1] > 0
        )
    ):
        msg = "Coiled n_workers must be a positive integer or [minimum, maximum]."
        raise ValueError(msg)
    # Automatic thread counts and custom worker options offer no
    # guarantee of process-wide isolation.
    extra = options.get("extra_kwargs")
    exclusive = options.get("threads_per_worker", 1) == 1 and not (
        isinstance(extra, dict) and "worker_options" in extra
    )
    worker = replace(worker, exclusive_process=exclusive)
    options["n_workers"] = n_workers
    limit = n_workers if isinstance(n_workers, int) else None
    if transport == "direct":
        return DirectExecutor(CoiledBackend(worker.run, options), limit)
    func = partial(run_remote_task, worker=worker)
    return _staged(session, CoiledBackend(func, options), limit, transport)


def _staged(
    session: Session,
    backend: Backend[Payload, RemoteResult],
    limit: int | None,
    transport: str | None,
) -> StagingExecutor:
    if "_remote_runner" not in session.config:
        session.config["_remote_runner"] = EventLoopRunner("pytask-remote")
    return StagingExecutor(
        backend,
        limit,
        session.config["_remote_runner"],
        session.config["root"],
        InlineTransport()
        if transport is None
        else session.config["_transports"][transport],
    )
