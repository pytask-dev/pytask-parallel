"""Adapt pool and distributed workers to pytask's experimental scheduler."""

from __future__ import annotations

import inspect
import re
from concurrent.futures import Executor as Pool
from concurrent.futures import Future
from contextlib import ExitStack
from contextvars import copy_context
from dataclasses import replace
from functools import partial
from importlib import import_module
from math import isfinite
from typing import TYPE_CHECKING
from typing import Any
from typing import Generic
from typing import TypeVar
from uuid import NAMESPACE_URL
from uuid import uuid4
from uuid import uuid5

from pytask import Capacity
from pytask import hookimpl

from pytask_parallel.backends import ParallelBackend
from pytask_parallel.backends import WorkerType
from pytask_parallel.backends import independent_loky_executor
from pytask_parallel.backends import registry
from pytask_parallel.backends import set_worker_root
from pytask_parallel.config import EXTERNAL_DASK_ERROR
from pytask_parallel.environments.config import expand_configured_path
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import resolve_runtime
from pytask_parallel.event_loop import EventLoopRunner
from pytask_parallel.remote import Executor
from pytask_parallel.remote import OrchestratedBackend
from pytask_parallel.slurm import SlurmBackend
from pytask_parallel.slurm import SlurmMonitor
from pytask_parallel.slurm import check_previous_jobs
from pytask_parallel.slurm import configure_slurm_timeouts
from pytask_parallel.slurm import reset_slurm_client
from pytask_parallel.slurm import validate_job_options
from pytask_parallel.slurm import validate_work_dir
from pytask_parallel.transport import InlineTransport
from pytask_parallel.transport import Payload
from pytask_parallel.transport import run_remote_task
from pytask_parallel.typing import is_coiled_function
from pytask_parallel.utils import prepare_task_for_serialization
from pytask_parallel.workers.invocation import invoke_distributed
from pytask_parallel.workers.serialization import serialize_argument

_MIN_SLURM_POLL_INTERVAL = 0.001
_DEFAULT_BATCH_WINDOW = 0.05
_DEFAULT_ALLOCATION_IDLE_TIMEOUT = 300.0
_DEFAULT_ALLOCATION_TEARDOWN_TIMEOUT = 10.0

if TYPE_CHECKING:
    from collections.abc import Callable

    from distributed import Client
    from pytask import ExecutionReport
    from pytask import PTask
    from pytask import Session
    from pytask import TaskProgress
    from pytask import TaskResult
    from pytask import TaskWorker

    from pytask_parallel.remote import WorkerBackend
    from pytask_parallel.transport import RemoteResult


def register_executors(config: dict[str, Any]) -> None:
    """Register factories for experimental execution."""
    # Importing pytask discovers this plugin while the executor may still be loading.
    from pytask_parallel.asyncio_executor import (  # noqa: PLC0415
        create_asyncio_executor,
    )

    config["executors"].register(
        "asyncio", create_asyncio_executor, shared_memory=True, exclusive_process=False
    )
    register_environment_support(config, "coiled", default=None)
    config["executors"].register(
        "coiled", create_coiled_executor, shared_memory=False, exclusive_process=False
    )
    config["executors"].register(
        "dask", create_dask_executor, shared_memory=False, exclusive_process=False
    )
    register_environment_support(
        config, "slurm", default="auto", work_dir_option="work_dir"
    )
    config["executors"].register(
        "slurm",
        create_slurm_executor,
        progress_notifications=True,
        shared_memory=False,
        exclusive_process=True,
    )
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


@hookimpl
def pytask_unconfigure(session: Session) -> None:
    """Discard custom builders and per-build runtime state."""
    registry.reset()
    manager = session.config.pop("_environment_manager", None)
    if manager is not None:
        close = getattr(manager, "close", None)
        if callable(close):
            close()
    monitors = session.config.pop("_slurm_monitors", {}) or {}
    for monitor in monitors.values():
        monitor.close()
    for monitor in monitors.values():
        monitor.fail_pending("Slurm coordinator unconfigured")
    session.config.pop("_slurm_checked", None)
    session.config.pop("_slurm_reconcile", None)
    session.config.pop("_slurm_timeouts", None)
    reset_slurm_client()
    session.config.pop("_environment_manager", None)
    runner = session.config.pop("_remote_runner", None)
    if runner is not None:
        runner.shutdown()


@hookimpl
def pytask_execute_task_process_report(
    session: Session, report: ExecutionReport
) -> None:
    """Stop scheduling after one infrastructure provisioning failure."""
    exc_info = getattr(report, "exc_info", None)
    if exc_info is not None and isinstance(exc_info[1], ProvisioningError):
        session.should_stop = True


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
_Arg = TypeVar("_Arg", bound="PTask | Payload")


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


def _as_future(source: Any) -> Future[Any]:  # noqa: ANN401
    """Keep native futures and their cancellation semantics intact."""
    return source if isinstance(source, Future) else _DistributedFuture(source)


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
        return _orchestrated(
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

    def _submit_to_pool(self, argument: _Arg) -> Future[_T]:
        assert self.pool is not None  # noqa: S101
        spec = registry.registry.get(self.kind)
        if spec is not None and spec.worker_type == WorkerType.THREADS:
            context = copy_context()
            return self.pool.submit(context.run, self.func, argument)
        return self.pool.submit(self.func, argument)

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
        return _as_future(self._submit_to_pool(task))


class RemotePoolBackend(_PoolBackend[Payload, "RemoteResult"]):
    """Submit staged payloads to a registered remote pool."""

    def submit(self, task: PTask, argument: Payload) -> Future[RemoteResult]:
        """Run an already staged task."""
        if self.pool is None:
            msg = f"Remote pool not initialized for {task.name!r}."
            raise RuntimeError(msg)
        return _as_future(self._submit_to_pool(argument))


def _task_key(task: PTask) -> str:
    """Group duration estimates by definition, keeping submissions unique."""
    func = task.function
    name = getattr(func, "__qualname__", type(func).__qualname__)
    source = getattr(task, "path", None) or getattr(func, "__module__", "")
    token = uuid5(NAMESPACE_URL, f"{source}::{name}").hex[:12]
    label = re.sub(r"\W", "_", name)
    return f"pytask_{label}_{token}-0{uuid4().hex}"


class CoiledBackend(Generic[_Arg, _T]):
    """Bind one callable per route, leaving cluster lifetime to Coiled."""

    def __init__(
        self,
        func: Callable[[_Arg], _T],
        options: dict[str, object],
    ) -> None:
        self._factory: Any = import_module("coiled").function
        inspect.signature(self._factory).bind(**options)
        self.func = func
        self._options = options
        self._function: Any = None

    def initialize(self) -> None:
        """Provision the lazy Coiled client once on the orchestration loop."""
        self._function = self._factory(**self._options)(
            partial(invoke_distributed, self.func)
        )
        _ = self._function.client

    def submit(self, task: PTask, argument: _Arg) -> Future[_T]:
        """Forward a unique key with a stable task prefix."""
        data = serialize_argument(argument)
        job = self._function.submit(data, key=_task_key(task))
        return _as_future(job)

    def shutdown(self) -> None:
        """Coiled manages warm starts and client cleanup."""


def create_coiled_executor(
    session: Session,
    *,
    worker: TaskWorker,
    notify_capacity_changed: Callable[[], None] | None = None,  # noqa: ARG001
    n_workers: int | list[int] | None = None,
    transport: str | None = None,
    **options: object,
) -> Executor[OrchestratedBackend]:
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
        return _orchestrated(
            session, CoiledBackend(worker.run, options), limit, transport
        )
    func = partial(run_remote_task, worker=worker)
    return _orchestrated(session, CoiledBackend(func, options), limit, transport)


def _remote_runner(session: Session) -> EventLoopRunner:
    if "_remote_runner" not in session.config:
        session.config["_remote_runner"] = EventLoopRunner("pytask-remote")
    return session.config["_remote_runner"]


def _orchestrated(
    session: Session,
    backend: WorkerBackend[Payload, RemoteResult] | WorkerBackend[PTask, TaskResult],
    limit: int | None,
    transport: str | None,
) -> Executor[OrchestratedBackend]:
    resolved = None
    if transport != "direct":
        resolved = (
            InlineTransport()
            if transport is None
            else session.config["_transports"][transport]
        )
    return Executor(
        OrchestratedBackend(
            backend, _remote_runner(session), session.config["root"], resolved
        ),
        Capacity.unlimited() if limit is None else Capacity.fixed(limit),
    )


class DaskBackend(Generic[_Arg, _T]):
    """Borrow a client or provision one isolated connection on first submission."""

    def __init__(
        self,
        func: Callable[[_Arg], _T],
        *,
        address: str | None,
        client: object,
        n_workers: int | None,
    ) -> None:
        self.func = func
        self.address = address
        self.client: Any = client
        self.n_workers = n_workers
        self._owned = ExitStack()

    def submit(self, task: PTask, argument: _Arg) -> Future[_T]:
        """Submit with an independent key to prevent reuse across task runs."""
        data = serialize_argument(argument)
        job = self.client.submit(
            invoke_distributed, self.func, data, key=_task_key(task)
        )
        return _as_future(job)

    def initialize(self) -> None:
        """Connect once, preserving any client selected by the coordinator."""
        if self.client is None:
            self.client = self._connect()

    def _connect(self) -> Client:
        distributed = import_module("distributed")
        target: Any = self.address
        with ExitStack() as stack:
            if target is None:
                target = distributed.LocalCluster(
                    n_workers=self.n_workers,
                    threads_per_worker=1,
                    dashboard_address=None,
                )
                stack.callback(target.close)
            client = distributed.Client(target, set_as_default=False)
            stack.callback(client.close)
            self._owned = stack.pop_all()
        return client

    def shutdown(self) -> None:
        """Disconnect owned clients before closing owned local clusters."""
        self._owned.close()


def create_dask_executor(  # noqa: PLR0913
    session: Session,
    *,
    worker: TaskWorker,
    notify_capacity_changed: Callable[[], None] | None = None,  # noqa: ARG001
    n_workers: int | None = None,
    transport: str | None = None,
    address: str | None = None,
    client: object = None,
) -> Executor[OrchestratedBackend]:
    """Select a Dask destination explicitly and infer filesystem access."""
    local = client is None and address is None
    if not local and n_workers is not None:
        raise ValueError(EXTERNAL_DASK_ERROR)
    distributed = import_module("distributed")
    if address is not None and (
        client is not None or not isinstance(address, str) or not address.strip()
    ):
        msg = "Use either a nonempty Dask address or a client."
        raise ValueError(msg)
    if isinstance(client, str) and client == "current":
        # Capture the requesting context before handing work to staging threads.
        try:
            client = distributed.Client.current()
        except ValueError as error:
            msg = "No current Dask client. Omit client to start a local cluster."
            raise ValueError(msg) from error
    if client is not None and (
        not isinstance(client, distributed.Client)
        or getattr(client, "asynchronous", False)
    ):
        msg = "Expected a synchronous Dask client or 'current'."
        raise TypeError(msg)
    if local and n_workers is None:
        n_workers = session.config["n_workers"]
    if local and transport is None:
        transport = "direct"
    factory = partial(DaskBackend, client=client, address=address, n_workers=n_workers)
    if transport == "direct":
        return _orchestrated(session, factory(worker.run), n_workers, transport)
    return _orchestrated(
        session, factory(partial(run_remote_task, worker=worker)), n_workers, transport
    )


def create_slurm_executor(  # noqa: C901, PLR0912, PLR0913, PLR0915
    session: Session,
    *,
    worker: TaskWorker,
    n_workers: int = 4,
    poll_interval: float = 10,
    status_interval: float = 60,
    result_timeout: float = 300,
    command_timeout: float = 60,
    cancel_timeout: float = 10,
    work_dir: str = ".pytask/slurm",
    accounting: bool = False,
    max_pending: int | None = None,
    notify_capacity_changed: Callable[[], None] | None = None,
    report_progress: Callable[[str, TaskProgress], None] | None = None,
    export: list[str] | None = None,
    launcher: list[str] | None = None,
    environment: str | None = None,
    array_size: int = 1,
    batch_window: float = _DEFAULT_BATCH_WINDOW,
    array_concurrency: int | None = None,
    max_submissions: int | None = None,
    submission_window: float = 60.0,
    min_submission_interval: float = 0.0,
    max_pending_arrays: int | None = None,
    allocation: str = "per_task",
    max_tasks_per_allocation: int | None = None,
    allocation_idle_timeout: float = _DEFAULT_ALLOCATION_IDLE_TIMEOUT,
    allocation_teardown_timeout: float = _DEFAULT_ALLOCATION_TEARDOWN_TIMEOUT,
    reconcile: str = "check",
    **job_defaults: object,
) -> Executor[OrchestratedBackend]:
    """Bind a named Slurm resource profile to a shared-filesystem worker."""
    if type(n_workers) is not int or n_workers <= 0:
        msg = "Slurm n_workers must be a positive integer."
        raise ValueError(msg)
    if not all(
        type(v) in (float, int) and isfinite(v) and v > 0
        for v in (poll_interval, result_timeout)
    ):
        msg = "Slurm poll_interval and result_timeout must be positive finite seconds."
        raise ValueError(msg)
    if poll_interval < _MIN_SLURM_POLL_INTERVAL:
        msg = (
            f"Slurm poll_interval must be at least {_MIN_SLURM_POLL_INTERVAL} seconds."
        )
        raise ValueError(msg)
    if not all(
        type(v) in (float, int) and isfinite(v) and v > 0
        for v in (command_timeout, cancel_timeout)
    ):
        msg = (
            "Slurm command_timeout and cancel_timeout must be positive finite seconds."
        )
        raise ValueError(msg)
    if (
        type(status_interval) not in (float, int)
        or not isfinite(status_interval)
        or status_interval < 0
    ):
        msg = "Slurm status_interval must be a nonnegative finite number of seconds."
        raise ValueError(msg)
    if not isinstance(work_dir, str) or not work_dir.strip():
        msg = "Slurm work_dir must be a nonempty string."
        raise ValueError(msg)
    if max_pending is not None and (type(max_pending) is not int or max_pending < 1):
        msg = "Slurm max_pending must be a positive integer."
        raise ValueError(msg)
    if type(array_size) is not int or array_size < 1:
        msg = "Slurm array_size must be a positive integer."
        raise ValueError(msg)
    if (
        type(batch_window) not in (float, int)
        or not isfinite(batch_window)
        or batch_window < 0
    ):
        msg = "Slurm batch_window must be a nonnegative finite number of seconds."
        raise ValueError(msg)
    if array_concurrency is not None and (
        type(array_concurrency) is not int or array_concurrency < 1
    ):
        msg = "Slurm array_concurrency must be a positive integer or null."
        raise ValueError(msg)
    if array_concurrency is not None and array_size <= 1:
        msg = "Slurm array_concurrency requires array_size greater than one."
        raise ValueError(msg)
    if max_submissions is not None and (
        type(max_submissions) is not int or max_submissions < 1
    ):
        msg = "Slurm max_submissions must be a positive integer or null."
        raise ValueError(msg)
    if (
        type(submission_window) not in (float, int)
        or not isfinite(submission_window)
        or submission_window <= 0
    ):
        msg = "Slurm submission_window must be a positive finite number of seconds."
        raise ValueError(msg)
    if (
        type(min_submission_interval) not in (float, int)
        or not isfinite(min_submission_interval)
        or min_submission_interval < 0
    ):
        msg = (
            "Slurm min_submission_interval must be a nonnegative finite number "
            "of seconds."
        )
        raise ValueError(msg)
    if max_pending_arrays is not None and (
        type(max_pending_arrays) is not int or max_pending_arrays < 1
    ):
        msg = "Slurm max_pending_arrays must be a positive integer or null."
        raise ValueError(msg)
    if max_pending_arrays is not None and array_size <= 1:
        msg = "Slurm max_pending_arrays requires array_size greater than one."
        raise ValueError(msg)
    if allocation not in ("per_task", "persistent"):
        msg = "Slurm allocation must be 'per_task' or 'persistent'."
        raise ValueError(msg)
    if max_tasks_per_allocation is not None and (
        type(max_tasks_per_allocation) is not int or max_tasks_per_allocation < 1
    ):
        msg = "Slurm max_tasks_per_allocation must be a positive integer or null."
        raise ValueError(msg)
    if (
        type(allocation_idle_timeout) not in (float, int)
        or not isfinite(allocation_idle_timeout)
        or allocation_idle_timeout <= 0
    ):
        msg = (
            "Slurm allocation_idle_timeout must be a positive finite number of seconds."
        )
        raise ValueError(msg)
    if (
        type(allocation_teardown_timeout) not in (float, int)
        or not isfinite(allocation_teardown_timeout)
        or allocation_teardown_timeout <= 0
    ):
        msg = (
            "Slurm allocation_teardown_timeout must be a positive finite number "
            "of seconds."
        )
        raise ValueError(msg)
    if reconcile not in ("check", "clean"):
        msg = "Slurm reconcile must be 'check' or 'clean'."
        raise ValueError(msg)
    if allocation == "persistent" and array_size > 1:
        msg = "Slurm array_size cannot be combined with persistent allocations."
        raise ValueError(msg)
    if array_size <= 1 and batch_window != _DEFAULT_BATCH_WINDOW:
        msg = "Slurm batch_window requires array_size greater than one."
        raise ValueError(msg)
    if allocation != "persistent":
        if max_tasks_per_allocation is not None:
            msg = "Slurm max_tasks_per_allocation requires allocation='persistent'."
            raise ValueError(msg)
        if allocation_idle_timeout != _DEFAULT_ALLOCATION_IDLE_TIMEOUT:
            msg = "Slurm allocation_idle_timeout requires allocation='persistent'."
            raise ValueError(msg)
        if allocation_teardown_timeout != _DEFAULT_ALLOCATION_TEARDOWN_TIMEOUT:
            msg = "Slurm allocation_teardown_timeout requires allocation='persistent'."
            raise ValueError(msg)
    validate_job_options(job_defaults)
    for value in (export, launcher):
        if value is not None and (
            not isinstance(value, list)
            or not all(isinstance(item, str) and item for item in value)
        ):
            msg = "Slurm export and launcher must be lists of nonempty strings."
            raise ValueError(msg)
    if type(accounting) is not bool:
        msg = "Slurm accounting must be a boolean."
        raise ValueError(msg)
    timeouts = (command_timeout, cancel_timeout)
    configured_timeouts = session.config.setdefault("_slurm_timeouts", timeouts)
    if configured_timeouts != timeouts:
        msg = (
            "Slurm profiles in one build must use the same command_timeout and "
            "cancel_timeout settings."
        )
        raise ValueError(msg)
    configured_directory = expand_configured_path(work_dir, session.config["root"])
    validate_work_dir(configured_directory)
    directory = configured_directory.resolve()
    checked = session.config.setdefault("_slurm_checked", {})
    reconciles = session.config.setdefault("_slurm_reconcile", {})
    if directory in checked:
        if checked[directory] != accounting:
            msg = (
                f"Slurm profiles sharing work_dir {directory!s} must use the same "
                f"accounting setting: {checked[directory]} != {accounting}."
            )
            raise ValueError(msg)
        if reconciles.get(directory, "check") != reconcile:
            msg = (
                f"Slurm profiles sharing work_dir {directory!s} must use the same "
                f"reconcile setting."
            )
            raise ValueError(msg)
    else:
        configure_slurm_timeouts(*timeouts)
        if reconcile != "check":
            check_previous_jobs(directory, accounting=accounting, reconcile=reconcile)
        else:
            check_previous_jobs(directory, accounting=accounting)
        checked[directory] = accounting
        reconciles[directory] = reconcile
    monitors = session.config.setdefault("_slurm_monitors", {})
    monitor_key = (poll_interval, status_interval)
    if monitor_key not in monitors:
        monitors[monitor_key] = SlurmMonitor(poll_interval, status_interval)
    runtime = resolve_runtime(session.config, environment)
    backend = SlurmBackend(
        worker,
        directory,
        job_defaults,
        monitors[monitor_key],
        result_timeout,
        accounting=accounting,
        report_progress=report_progress,
        notify_capacity_changed=notify_capacity_changed
        if max_pending is not None and max_pending < n_workers
        else None,
        export=export,
        launcher=launcher,
        working_directory=session.config["root"],
        runtime=runtime,
        array_size=array_size,
        batch_window=batch_window,
        array_concurrency=array_concurrency,
        max_submissions=max_submissions,
        submission_window=submission_window,
        min_submission_interval=min_submission_interval,
        max_pending_arrays=max_pending_arrays,
        allocation=allocation,
        max_tasks_per_allocation=max_tasks_per_allocation,
        allocation_idle_timeout=allocation_idle_timeout,
        allocation_teardown_timeout=allocation_teardown_timeout,
    )
    return Executor(
        OrchestratedBackend(
            backend, _remote_runner(session), session.config["root"], None
        ),
        partial(backend.capacity, n_workers, max_pending),
    )
