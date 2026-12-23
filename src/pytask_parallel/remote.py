"""Coordinate remote work on a build-owned loop shared across backends."""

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

from pytask import Capacity
from pytask import Resources

if TYPE_CHECKING:
    from pathlib import Path

    from pytask import PTask
    from pytask import TaskResult
    from pytask import TaskWorker

    from pytask_parallel.event_loop import EventLoopRunner
    from pytask_parallel.transport import Payload
    from pytask_parallel.transport import RemoteResult
    from pytask_parallel.transport import Restoration
    from pytask_parallel.transport import Transport

from pytask_parallel.transport import stage_task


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


@dataclass
class RemoteExecutor(ABC):
    """One capacity slot covers the entire round trip, including publication."""

    runner: EventLoopRunner
    worker: TaskWorker
    root: Path
    transport: Transport
    n_workers: int | None
    _pending: set[Future[TaskResult]] = field(default_factory=set, init=False)
    _staging: asyncio.Semaphore = field(
        default_factory=lambda: asyncio.Semaphore(8), init=False
    )
    _closed: bool = field(default=False, init=False)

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
        """Hand off staging without blocking the coordinator."""
        if self._closed:
            msg = "Cannot submit to a closed remote executor."
            raise RuntimeError(msg)
        cancellation = _Cancellation()
        future = self.runner.submit(
            self._run(task, cancellation), on_cancel=cancellation.request
        )
        self._pending.add(future)
        return future

    @abstractmethod
    def submit_remote(self, task: PTask, payload: Payload) -> Future[RemoteResult]:
        """Submit a staged payload and use local task metadata for scheduling."""

    def shutdown(self) -> None:
        """Drain this backend. The build owner closes the shared runner."""
        self._closed = True
        wait(self._pending)
        self._pending.clear()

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
        return self.submit_remote(task, payload), restoration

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
