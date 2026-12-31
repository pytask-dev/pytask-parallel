"""Coiled executor adapter."""

from __future__ import annotations

import inspect
from dataclasses import replace
from functools import partial
from importlib import import_module
from typing import TYPE_CHECKING
from typing import Any
from typing import Generic
from typing import TypeVar

from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.executors.common import as_future
from pytask_parallel.executors.common import orchestrated
from pytask_parallel.executors.common import task_key
from pytask_parallel.transports import Payload
from pytask_parallel.transports import run_remote_task
from pytask_parallel.workers.invocation import invoke_distributed
from pytask_parallel.workers.serialization import serialize_argument

if TYPE_CHECKING:
    from collections.abc import Callable
    from concurrent.futures import Future

    from pytask import PTask
    from pytask import Session
    from pytask import TaskWorker

    from pytask_parallel.orchestration import Executor
    from pytask_parallel.orchestration import OrchestratedBackend

_T = TypeVar("_T")
_Arg = TypeVar("_Arg", bound="PTask | Payload")


def register(config: dict[str, Any]) -> None:
    """Register the Coiled executor and its environment policy."""
    register_environment_support(config, "coiled", default=None)
    config["executors"].register(
        "coiled",
        create_coiled_executor,
        shared_memory=False,
        exclusive_process=False,
    )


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
        job = self._function.submit(data, key=task_key(task))
        return as_future(job)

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
        return orchestrated(
            session, CoiledBackend(worker.run, options), limit, transport
        )
    func = partial(run_remote_task, worker=worker)
    return orchestrated(session, CoiledBackend(func, options), limit, transport)
