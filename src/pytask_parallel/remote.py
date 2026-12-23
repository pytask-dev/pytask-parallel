"""Coordinate remote work on a build-owned loop shared across backends."""

from __future__ import annotations

import asyncio
import logging
from concurrent.futures import wait
from dataclasses import dataclass
from dataclasses import field
from threading import Event
from typing import TYPE_CHECKING

from pytask import Capacity
from pytask import Resources

if TYPE_CHECKING:
    from collections.abc import Callable
    from concurrent.futures import Future
    from pathlib import Path

    from pytask import PTask
    from pytask import TaskResult
    from pytask import TaskWorker

    from pytask_parallel.event_loop import EventLoopRunner
    from pytask_parallel.transport import Payload
    from pytask_parallel.transport import RemoteResult
    from pytask_parallel.transport import StagedTask
    from pytask_parallel.transport import Transport

from pytask_parallel.transport import stage_task


@dataclass
class RemoteExecutor:
    """One capacity slot covers the entire round trip, including publication."""

    runner: EventLoopRunner
    worker: TaskWorker
    root: Path
    transport: Transport
    submit_remote: Callable[[Payload, TaskWorker], Future[RemoteResult]]
    n_workers: int
    _pending: set[Future[TaskResult]] = field(default_factory=set, init=False)
    _closed: bool = field(default=False, init=False)

    def capacity(self) -> Capacity:
        """Release slots only once the coordinator can consume the result."""
        self._pending = {f for f in self._pending if not f.done()}
        return Capacity(
            Resources(self.n_workers), Resources(self.n_workers - len(self._pending))
        )

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Hand off staging without blocking the coordinator."""
        if self._closed:
            msg = "Cannot submit to a closed remote executor."
            raise RuntimeError(msg)
        future = self.runner.submit(self._run(task))
        self._pending.add(future)
        return future

    def shutdown(self) -> None:
        """Drain this backend. The build owner closes the shared runner."""
        self._closed = True
        wait(self._pending)
        self._pending.clear()

    async def _run(self, task: PTask) -> TaskResult:
        cancelled = Event()

        def stage() -> StagedTask:
            if cancelled.is_set():
                raise asyncio.CancelledError
            return stage_task(task, self.root, self.transport)

        staging = asyncio.create_task(asyncio.to_thread(stage))
        try:
            staged = await asyncio.shield(staging)
        except asyncio.CancelledError:
            cancelled.set()
            await staging
            raise

        response = await self._dispatch(staged.payload)
        # Once the backend has delivered a result, always finish publication.
        publication = asyncio.create_task(asyncio.to_thread(staged.restore, response))
        try:
            return await asyncio.shield(publication)
        except asyncio.CancelledError:
            return await publication

    async def _dispatch(self, payload: Payload) -> RemoteResult:
        submission = asyncio.create_task(
            asyncio.to_thread(self.submit_remote, payload, self.worker)
        )
        completion = None
        try:
            job = await asyncio.shield(submission)
            completion = asyncio.wrap_future(job)
            return await asyncio.shield(completion)
        except asyncio.CancelledError:
            # Even a blocking submit may already have launched the task.
            job = await submission
            if not job.done():
                try:
                    await asyncio.to_thread(job.cancel)
                except Exception:
                    # A failed RPC leaves the job live. Keep its capacity slot.
                    logging.getLogger(__name__).exception(
                        "Remote cancellation failed. Waiting for the job."
                    )
            if completion is None:
                completion = asyncio.wrap_future(job)
            return await completion
