"""Account for admitted tasks across direct and staged execution."""

from __future__ import annotations

import asyncio
import logging
from abc import ABC
from abc import abstractmethod
from concurrent.futures import Future
from concurrent.futures import wait
from dataclasses import dataclass
from dataclasses import field
from typing import TYPE_CHECKING
from typing import Generic
from typing import Protocol
from typing import TypeVar

from pytask import Capacity
from pytask import PTask
from pytask import Resources
from pytask import TaskResult

from pytask_parallel.transport import Payload
from pytask_parallel.transport import RemoteResult

if TYPE_CHECKING:
    from pathlib import Path

    from pytask_parallel.event_loop import EventLoopRunner
    from pytask_parallel.transport import Restoration
    from pytask_parallel.transport import Transport

from pytask_parallel.transport import stage_task

_In_contra = TypeVar("_In_contra", contravariant=True)
_Out = TypeVar("_Out")


class Backend(Protocol[_In_contra, _Out]):
    """Submit to a bound callable. Only the argument crosses the worker boundary."""

    def submit(self, task: PTask, argument: _In_contra) -> Future[_Out]:
        """Use task metadata locally when scheduling the argument."""

    def shutdown(self) -> None:
        """Release owned resources."""


class _Cancellation:
    """Only interrupt the semaphore waiter. Active I/O drains cooperatively."""

    def __init__(self) -> None:
        self.requested: Future[None] = Future()
        self.waiter: asyncio.Task[bool] | None = None

    def request(self) -> None:
        self.requested.set_result(None)
        if self.waiter is not None:
            self.waiter.cancel()

    def check(self) -> None:
        if self.requested.done():
            raise asyncio.CancelledError


_In = TypeVar("_In")


@dataclass
class _Executor(ABC, Generic[_In, _Out]):
    """Count outer futures until the result is ready for the coordinator."""

    backend: Backend[_In, _Out]
    n_workers: int | None
    _pending: set[Future[TaskResult]] = field(default_factory=set, init=False)
    _closed: bool = field(default=False, init=False)

    @abstractmethod
    def _submit(self, task: PTask) -> Future[TaskResult]: ...

    def capacity(self) -> Capacity:
        """Release slots only once the coordinator can consume the result."""
        self._pending = {f for f in self._pending if not f.done()}
        return Capacity(
            Resources(self.n_workers),
            Resources(
                None if self.n_workers is None else self.n_workers - len(self._pending)
            ),
        )

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Track the whole submission against this route."""
        if self._closed:
            msg = "Cannot submit to a closed executor."
            raise RuntimeError(msg)
        future = self._submit(task)
        self._pending.add(future)
        return future

    def shutdown(self) -> None:
        """Drain this backend. The build owner closes the shared runner."""
        if self._closed:
            return
        self._closed = True
        wait(f for f in self._pending if not f.done())
        self._pending.clear()
        self.backend.shutdown()


class DirectExecutor(_Executor[PTask, TaskResult]):
    """Send tasks directly to workers with access to the same paths."""

    def _submit(self, task: PTask) -> Future[TaskResult]:
        return self.backend.submit(task, task)


@dataclass
class StagingExecutor(_Executor[Payload, RemoteResult]):
    """Include input staging and product publication in each future."""

    runner: EventLoopRunner
    root: Path
    transport: Transport
    _staging: asyncio.Semaphore = field(
        default_factory=lambda: asyncio.Semaphore(8), init=False
    )

    def _submit(self, task: PTask) -> Future[TaskResult]:
        cancellation = _Cancellation()
        return self.runner.submit(
            self._run(task, cancellation), on_cancel=cancellation.request
        )

    async def _run(self, task: PTask, cancellation: _Cancellation) -> TaskResult:
        cancellation.check()
        cancellation.waiter = asyncio.create_task(self._staging.acquire())
        await cancellation.waiter
        try:
            job, restoration = await asyncio.to_thread(
                self._stage_and_submit, task, cancellation
            )
        finally:
            self._staging.release()

        response = await self._wait(job, cancellation)
        return await asyncio.to_thread(restoration.restore, response)

    def _stage_and_submit(
        self, task: PTask, cancellation: _Cancellation
    ) -> tuple[Future[RemoteResult], Restoration]:
        # Keep input bytes scoped to this call, even while the job remains queued.
        cancellation.check()
        payload, restoration = stage_task(task, self.root, self.transport)
        cancellation.check()
        return self.backend.submit(task, payload), restoration

    @staticmethod
    async def _wait(
        job: Future[RemoteResult], cancellation: _Cancellation
    ) -> RemoteResult:
        completion = asyncio.wrap_future(job)
        requested = asyncio.wrap_future(cancellation.requested)
        await asyncio.wait((completion, requested), return_when=asyncio.FIRST_COMPLETED)
        if not job.done():
            try:
                await asyncio.to_thread(job.cancel)
            except Exception:
                # A failed RPC leaves the job live. Keep its capacity slot.
                logging.getLogger(__name__).exception(
                    "Remote cancellation failed. Waiting for the job."
                )
        return await completion
