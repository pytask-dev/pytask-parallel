"""Shared executor adapter helpers."""

from __future__ import annotations

import re
from concurrent.futures import Future
from typing import TYPE_CHECKING
from typing import Any
from typing import Generic
from typing import TypeVar
from uuid import NAMESPACE_URL
from uuid import uuid4
from uuid import uuid5

from pytask import Capacity

from pytask_parallel.event_loop import EventLoopRunner
from pytask_parallel.orchestration import Executor
from pytask_parallel.orchestration import OrchestratedBackend
from pytask_parallel.transports import InlineTransport

if TYPE_CHECKING:
    from pytask import PTask
    from pytask import Session
    from pytask import TaskResult

    from pytask_parallel.orchestration import WorkerBackend
    from pytask_parallel.transports import Payload
    from pytask_parallel.transports import RemoteResult

_T = TypeVar("_T")


class DistributedFuture(Future[_T], Generic[_T]):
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


def as_future(source: Any) -> Future[Any]:  # noqa: ANN401
    """Keep native futures and their cancellation semantics intact."""
    return source if isinstance(source, Future) else DistributedFuture(source)


def task_key(task: PTask) -> str:
    """Group duration estimates by definition, keeping submissions unique."""
    func = task.function
    name = getattr(func, "__qualname__", type(func).__qualname__)
    source = getattr(task, "path", None) or getattr(func, "__module__", "")
    token = uuid5(NAMESPACE_URL, f"{source}::{name}").hex[:12]
    label = re.sub(r"\W", "_", name)
    return f"pytask_{label}_{token}-0{uuid4().hex}"


def remote_runner(session: Session) -> EventLoopRunner:
    """Return the build-scoped remote orchestration event loop."""
    if "_remote_runner" not in session.config:
        session.config["_remote_runner"] = EventLoopRunner("pytask-remote")
    return session.config["_remote_runner"]


def orchestrated(
    session: Session,
    backend: WorkerBackend[Payload, RemoteResult] | WorkerBackend[PTask, TaskResult],
    limit: int | None,
    transport: str | None,
) -> Executor[OrchestratedBackend]:
    """Build an orchestrated executor for the selected transport."""
    resolved = None
    if transport != "direct":
        if transport in (None, "inline"):
            resolved = InlineTransport()
        else:
            transports = session.config.get("_transports", {})
            if not isinstance(transports, dict) or transport not in transports:
                msg = f"Unknown transport {transport!r}."
                raise ValueError(msg)
            resolved = transports[transport]
    return Executor(
        OrchestratedBackend(
            backend, remote_runner(session), session.config["root"], resolved
        ),
        Capacity.unlimited() if limit is None else Capacity.fixed(limit),
    )
