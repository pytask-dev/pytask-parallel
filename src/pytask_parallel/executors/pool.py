"""Pool-backed executor adapters."""

from __future__ import annotations

from dataclasses import replace
from functools import partial
from typing import TYPE_CHECKING
from typing import Any
from typing import Generic
from typing import TypeVar

from pytask import Capacity

from pytask_parallel.backends import ParallelBackend
from pytask_parallel.backends import WorkerType
from pytask_parallel.backends import independent_loky_executor
from pytask_parallel.backends import registry
from pytask_parallel.backends import set_worker_root
from pytask_parallel.config import worker_count
from pytask_parallel.executors.common import as_future
from pytask_parallel.executors.common import orchestrated
from pytask_parallel.orchestration import Executor
from pytask_parallel.orchestration import OrchestratedBackend
from pytask_parallel.transports import Payload
from pytask_parallel.transports import RemoteResult
from pytask_parallel.transports import run_remote_task
from pytask_parallel.utils import prepare_task_for_serialization

if TYPE_CHECKING:
    from collections.abc import Callable
    from concurrent.futures import Executor as Pool
    from concurrent.futures import Future

    from pytask import PTask
    from pytask import Session
    from pytask import TaskResult
    from pytask import TaskWorker

_T = TypeVar("_T")
_Arg = TypeVar("_Arg", bound="PTask | Payload")


def register(config: dict[str, Any]) -> None:
    """Register built-in pool-backed execution backends."""
    for kind in ParallelBackend:
        if kind not in {ParallelBackend.NONE, ParallelBackend.DASK}:
            backend = registry.registry.get(kind)
            shared = backend is not None and backend.worker_type == WorkerType.THREADS
            config["executors"].register(
                kind.value,
                partial(create_pool_executor, kind),
                shared_memory=shared,
                exclusive_process=not shared,
            )


def normalize_instance(spec: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize named specs for built-in pool-backed backends."""
    if spec.get("type") in {kind.value for kind in ParallelBackend}:
        count = worker_count(spec.get("n_workers", "auto"))
        return {**spec, "n_workers": count}
    return None


def create_pool_executor(
    kind: ParallelBackend,
    session: Session,
    *,
    worker: TaskWorker,
    notify_capacity_changed: Callable[[], None] | None = None,  # noqa: ARG001
    n_workers: int | None = None,
) -> Executor[PoolBackend] | Executor[OrchestratedBackend]:
    """Bind the common worker and let the coordinator measure capacity."""
    limit = n_workers if n_workers is not None else session.config["n_workers"]
    spec = registry.registry.get(kind)
    if spec is not None and spec.remote:
        worker = replace(worker, shared_memory=False, exclusive_process=False)
        return orchestrated(
            session,
            RemotePoolBackend(
                kind, session, limit, partial(run_remote_task, worker=worker)
            ),
            limit,
            None,
        )
    if spec is not None:
        shared = spec.worker_type == WorkerType.THREADS
        worker = replace(worker, shared_memory=shared, exclusive_process=not shared)
    return Executor(
        PoolBackend(kind, session, limit, worker.run), Capacity.fixed(limit)
    )


class _PoolBackend(Generic[_Arg, _T]):
    """Start a registered pool on first submission."""

    def __init__(
        self,
        kind: ParallelBackend,
        session: Session,
        workers: int,
        func: Callable[[_Arg], _T],
    ) -> None:
        self.func = func
        self.session = session
        self.kind = kind
        self.workers = workers
        self.pool: Pool | None = None

    def initialize(self) -> None:
        """Create the pool once before concurrent submissions."""
        self.pool = self._create_pool()

    def _create_pool(self) -> Pool:
        set_worker_root(self.session.config["root"])
        if (
            self.kind == ParallelBackend.LOKY
            and self.session.config["_named_executors"]
        ):
            return independent_loky_executor(self.workers)
        return registry.get_parallel_backend(self.kind, n_workers=self.workers)

    def shutdown(self) -> None:
        """Close a provisioned pool."""
        if self.pool is not None:
            self.pool.shutdown(wait=True)


class PoolBackend(_PoolBackend["PTask", "TaskResult"]):
    """Run tasks directly in a local pool."""

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Initialize the pool on the first task."""
        if self.pool is None:
            self.pool = self._create_pool()
        if registry.registry[self.kind].worker_type == WorkerType.PROCESSES:
            prepare_task_for_serialization(task)
        return as_future(self.pool.submit(self.func, task))


class RemotePoolBackend(_PoolBackend[Payload, "RemoteResult"]):
    """Submit staged payloads to a registered remote pool."""

    def submit(self, task: PTask, argument: Payload) -> Future[RemoteResult]:
        """Run an already staged task."""
        if self.pool is None:
            msg = f"Remote pool not initialized for {task.name!r}."
            raise RuntimeError(msg)
        return as_future(self.pool.submit(self.func, argument))
