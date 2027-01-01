"""Plugin hooks and compatibility facade for executor adapters."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import Any

from pytask import hookimpl

from pytask_parallel.backends import registry
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.executors import register_executors as register_all_executors
from pytask_parallel.executors import unconfigure as unconfigure_executors
from pytask_parallel.executors.asyncio import AsyncioBackend
from pytask_parallel.executors.asyncio import create_asyncio_executor
from pytask_parallel.executors.coiled import CoiledBackend
from pytask_parallel.executors.coiled import create_coiled_executor
from pytask_parallel.executors.common import DistributedFuture as _DistributedFuture
from pytask_parallel.executors.common import as_future as _as_future
from pytask_parallel.executors.common import orchestrated as _orchestrated
from pytask_parallel.executors.common import remote_runner as _remote_runner
from pytask_parallel.executors.common import task_key as _task_key
from pytask_parallel.executors.dask import DaskBackend
from pytask_parallel.executors.dask import create_dask_executor
from pytask_parallel.executors.pool import PoolBackend
from pytask_parallel.executors.pool import RemotePoolBackend
from pytask_parallel.executors.pool import create_pool_executor
from pytask_parallel.typing import is_coiled_function

if TYPE_CHECKING:
    from pytask import ExecutionReport
    from pytask import PTask
    from pytask import Session

__all__ = [
    "AsyncioBackend",
    "CoiledBackend",
    "DaskBackend",
    "PoolBackend",
    "RemotePoolBackend",
    "_DistributedFuture",
    "_as_future",
    "_orchestrated",
    "_remote_runner",
    "_task_key",
    "create_asyncio_executor",
    "create_coiled_executor",
    "create_dask_executor",
    "create_pool_executor",
    "pytask_collect_task_teardown",
    "pytask_execute_task_process_report",
    "pytask_unconfigure",
    "register_executors",
]


def register_executors(config: dict[str, Any]) -> None:
    """Register all executor factories for the build."""
    register_all_executors(config)


@hookimpl
def pytask_unconfigure(session: Session) -> None:
    """Discard custom builders and per-build runtime state."""
    registry.reset()
    keep_environment_builds = unconfigure_executors(session)
    manager = session.config.pop("_environment_manager", None)
    if manager is not None:
        close = getattr(manager, "close", None)
        if callable(close):
            close(cleanup=not keep_environment_builds)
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
