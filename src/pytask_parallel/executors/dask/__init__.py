"""Dask executor adapter."""

from __future__ import annotations

from contextlib import ExitStack
from functools import partial
from importlib import import_module
from typing import TYPE_CHECKING
from typing import Any
from typing import Generic
from typing import TypeVar

from pytask_parallel.config import EXTERNAL_DASK_ERROR
from pytask_parallel.config import worker_count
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

    from distributed import Client
    from pytask import PTask
    from pytask import Session
    from pytask import TaskWorker

    from pytask_parallel.orchestration import Executor
    from pytask_parallel.orchestration import OrchestratedBackend

_T = TypeVar("_T")
_Arg = TypeVar("_Arg", bound="PTask | Payload")


def register(config: dict[str, Any]) -> None:
    """Register the Dask executor."""
    config["executors"].register(
        "dask", create_dask_executor, shared_memory=False, exclusive_process=False
    )


def normalize_instance(spec: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize named Dask executor specs while preserving external checks."""
    if spec.get("type") != "dask":
        return None
    if "client" in spec or "address" in spec:
        if "n_workers" in spec:
            raise ValueError(EXTERNAL_DASK_ERROR)
        return dict(spec)
    count = worker_count(spec.get("n_workers", "auto"))
    return {**spec, "n_workers": count}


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
            invoke_distributed, self.func, data, key=task_key(task)
        )
        return as_future(job)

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
        return orchestrated(session, factory(worker.run), n_workers, transport)
    return orchestrated(
        session, factory(partial(run_remote_task, worker=worker)), n_workers, transport
    )
