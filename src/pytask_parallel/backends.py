"""Configures the available backends."""

from __future__ import annotations

import os
import sys
import warnings
from concurrent.futures import Executor
from concurrent.futures import Future
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING
from typing import Any
from typing import ClassVar

import cloudpickle
from loky import ProcessPoolExecutor as LokyExecutor
from loky import get_reusable_executor

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = [
    "ParallelBackend",
    "ParallelBackendRegistry",
    "WorkerType",
    "registry",
    "set_worker_root",
]

_WORKER_ROOT: str | None = None


def set_worker_root(path: os.PathLike[str] | str) -> None:
    """Configure the root path for worker processes.

    Spawned workers (notably on Windows) start with a clean interpreter and may not
    inherit the parent's import path. We set both ``sys.path`` and ``PYTHONPATH`` so
    task modules are importable by reference, which avoids pickling module globals.

    """
    root = os.fspath(path)
    global _WORKER_ROOT  # noqa: PLW0603
    _WORKER_ROOT = root
    if root not in sys.path:
        sys.path.insert(0, root)
    # Ensure custom process backends can import task modules by reference.
    separator = os.pathsep
    current = os.environ.get("PYTHONPATH", "")
    parts = [p for p in current.split(separator) if p] if current else []
    if root not in parts:
        parts.insert(0, root)
        os.environ["PYTHONPATH"] = separator.join(parts)


def _raise_exception_on_breakpoint(*args: Any, **kwargs: Any) -> None:  # noqa: ANN401, ARG001
    msg = (
        "You cannot use 'breakpoint()' or 'pdb.set_trace()' while parallelizing the "
        "execution of tasks with pytask-parallel. Please, remove the breakpoint or run "
        "the task without parallelization to debug it."
    )
    raise RuntimeError(msg)


def _patch_set_trace_and_breakpoint() -> None:
    """Patch :func:`pdb.set_trace` and :func:`breakpoint`.

    Patch sys.breakpointhook to intercept any call of breakpoint() and pdb.set_trace in
    a subprocess and print a better exception message.

    """
    import pdb  # noqa: PLC0415, T100

    pdb.set_trace = _raise_exception_on_breakpoint  # ty: ignore[invalid-assignment]
    sys.breakpointhook = _raise_exception_on_breakpoint  # ty: ignore[invalid-assignment]


def _configure_worker(root: str | None) -> None:
    """Set cwd and sys.path for worker processes."""
    _patch_set_trace_and_breakpoint()
    if not root:
        return
    os.chdir(root)
    if root not in sys.path:
        sys.path.insert(0, root)


def _deserialize_and_run_with_cloudpickle(payload: bytes) -> Any:  # noqa: ANN401
    """Deserialize and execute a function and keyword arguments."""
    fn, args, kwargs = cloudpickle.loads(payload)
    return fn(*args, **kwargs)


class _CloudpickleProcessPoolExecutor(ProcessPoolExecutor):
    """Patches the standard executor to serialize functions with cloudpickle."""

    def submit(
        self,
        fn: Callable[..., Any],
        /,
        *args: Any,  # noqa: ANN401
        **kwargs: Any,  # noqa: ANN401
    ) -> Future[Any]:
        """Submit a new task."""
        return super().submit(
            _deserialize_and_run_with_cloudpickle,
            cloudpickle.dumps((fn, args, kwargs)),
        )


def _get_dask_executor(n_workers: int) -> Executor:
    """Get an executor from a dask client."""
    _rich_traceback_guard = True

    try:
        import distributed  # noqa: PLC0415
    except ImportError:
        msg = "The distributed package is not installed. Please install it."
        raise ImportError(msg) from None

    try:
        client = distributed.Client.current()
    except ValueError:
        client = distributed.Client(distributed.LocalCluster(n_workers=n_workers))
    else:
        if client.cluster and len(client.cluster.workers) != n_workers:
            warnings.warn(
                "The number of workers in the dask cluster "
                f"({len(client.cluster.workers)}) does not match the number of workers "
                f"requested ({n_workers}). The requested number of workers will be "
                "ignored.",
                stacklevel=1,
            )
    return client.get_executor()


def independent_loky_executor(n_workers: int) -> Executor:
    """Named pools cannot share loky's process-wide reusable executor."""
    return LokyExecutor(
        max_workers=n_workers, initializer=_configure_worker, initargs=(_WORKER_ROOT,)
    )


def _get_loky_executor(n_workers: int) -> Executor:
    """Get a loky executor."""
    return get_reusable_executor(
        max_workers=n_workers,
        initializer=_configure_worker,
        initargs=(_WORKER_ROOT,),
    )


def _get_process_pool_executor(n_workers: int) -> Executor:
    """Get a process pool executor."""
    return _CloudpickleProcessPoolExecutor(
        max_workers=n_workers,
        initializer=_configure_worker,
        initargs=(_WORKER_ROOT,),
    )


class _ContextThreadPoolExecutor(ThreadPoolExecutor):
    """Run each submitted callable in a copy of the submitter's context."""

    def submit(
        self,
        fn: Callable[..., Any],
        /,
        *args: Any,  # noqa: ANN401
        **kwargs: Any,  # noqa: ANN401
    ) -> Future[Any]:
        """Propagate context variables into the worker thread."""
        context = copy_context()

        def run() -> Any:  # noqa: ANN401
            return fn(*args, **kwargs)

        return super().submit(context.run, run)


def _get_thread_pool_executor(n_workers: int) -> Executor:
    """Get a thread pool executor that propagates context to worker threads."""
    return _ContextThreadPoolExecutor(max_workers=n_workers)


class ParallelBackend(Enum):
    """Choices for parallel backends.

    Attributes
    ----------
    NONE
        No parallel backend.
    CUSTOM
        A custom parallel backend.
    DASK
        A dask parallel backend.
    LOKY
        A loky parallel backend.
    PROCESSES
        A process pool parallel backend.
    THREADS
        A thread pool parallel backend.

    """

    NONE = "none"
    CUSTOM = "custom"
    DASK = "dask"
    LOKY = "loky"
    PROCESSES = "processes"
    THREADS = "threads"


class WorkerType(Enum):
    """A type for workers that either spawned as threads or processes.

    Attributes
    ----------
    THREADS
        Workers are threads.
    PROCESSES
        Workers are processes.

    """

    THREADS = "threads"
    PROCESSES = "processes"


@dataclass(slots=True)
class _ParallelBackend:
    builder: Callable[..., Executor]
    worker_type: WorkerType
    remote: bool


@dataclass(slots=True)
class ParallelBackendRegistry:
    """Registry for parallel backends."""

    registry: ClassVar[dict[ParallelBackend, _ParallelBackend]] = {}

    def register_parallel_backend(
        self,
        kind: ParallelBackend,
        builder: Callable[..., Executor],
        *,
        worker_type: WorkerType | str = WorkerType.PROCESSES,
        remote: bool = False,
    ) -> None:
        """Register a parallel backend."""
        self.registry[kind] = _ParallelBackend(
            builder=builder, worker_type=WorkerType(worker_type), remote=remote
        )

    def get_parallel_backend(self, kind: ParallelBackend, n_workers: int) -> Executor:
        """Get a parallel backend."""
        __tracebackhide__ = True
        try:
            return self.registry[kind].builder(n_workers=n_workers)
        except KeyError:
            msg = f"No registered parallel backend found for kind {kind.value!r}."
            raise ValueError(msg) from None
        except Exception as e:
            msg = f"Could not instantiate parallel backend {kind.value!r}."
            raise ValueError(msg) from e

    def reset(self) -> None:
        """Register the default backends."""
        self.registry.clear()
        for parallel_backend, builder, worker_type, remote in (
            (ParallelBackend.DASK, _get_dask_executor, "processes", False),
            (ParallelBackend.LOKY, _get_loky_executor, "processes", False),
            (ParallelBackend.PROCESSES, _get_process_pool_executor, "processes", False),
            (ParallelBackend.THREADS, _get_thread_pool_executor, "threads", False),
        ):
            self.register_parallel_backend(
                parallel_backend, builder, worker_type=worker_type, remote=remote
            )


registry = ParallelBackendRegistry()
registry.reset()
