"""Account for admitted tasks across direct and staged execution."""

from __future__ import annotations

import asyncio
import logging
from concurrent.futures import Future
from concurrent.futures import wait
from dataclasses import dataclass
from dataclasses import field
from threading import Event
from typing import TYPE_CHECKING
from typing import Any
from typing import Generic
from typing import Protocol
from typing import TypeVar

from pytask import Capacity
from pytask import PTask
from pytask import Resources
from pytask import TaskResult

from pytask_parallel.transport import Payload

if TYPE_CHECKING:
    from pathlib import Path

    from pytask_parallel.event_loop import EventLoopRunner
    from pytask_parallel.transport import Restoration
    from pytask_parallel.transport import Transport

from pytask_parallel.transport import stage_task

_In_contra = TypeVar("_In_contra", contravariant=True)
_Out = TypeVar("_Out")


class TaskBackend(Protocol):
    """Run a complete task, including any staging and restoration."""

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Return a future covering the whole task."""

    def shutdown(self) -> None:
        """Release owned resources."""


class WorkerBackend(Protocol[_In_contra, _Out]):
    """Use task metadata locally and send only the argument to the worker."""

    def initialize(self) -> None:
        """Prepare the worker backend before concurrent submissions."""

    def submit(self, task: PTask, argument: _In_contra) -> Future[_Out]:
        """Submit one worker argument using local task metadata."""

    def shutdown(self) -> None:
        """Release owned resources."""


class CapacityPolicy(Protocol):
    """Translate outstanding tasks into a scheduler capacity snapshot."""

    def capacity(self, outstanding: int, /) -> Capacity:
        """Report total and currently available capacity."""


@dataclass(frozen=True)
class FixedCapacity:
    """Reserve one slot per outstanding task."""

    n_workers: int

    def capacity(self, outstanding: int, /) -> Capacity:
        """Subtract outstanding tasks from the configured limit."""
        return Capacity(
            Resources(self.n_workers), Resources(max(0, self.n_workers - outstanding))
        )


class UnlimitedCapacity:
    """Let the external scheduler manage concurrency."""

    def capacity(self, _outstanding: int, /) -> Capacity:
        """Accept work independently of the current backlog."""
        return Capacity(Resources(None), Resources(None))


def worker_capacity(limit: int | None) -> CapacityPolicy:
    """Choose the default policy for a worker limit."""
    return UnlimitedCapacity() if limit is None else FixedCapacity(limit)


class _Cancellation:
    """Interrupt local waits only. Active I/O drains cooperatively."""

    def __init__(self) -> None:
        self.requested: Future[None] = Future()
        self.waiter: asyncio.Future[Any] | None = None

    def request(self) -> None:
        self.requested.set_result(None)
        if self.waiter is not None:
            self.waiter.cancel()

    def check(self) -> None:
        if self.requested.done():
            raise asyncio.CancelledError


_B = TypeVar("_B", bound=TaskBackend)


@dataclass
class Executor(Generic[_B]):
    """Count outer futures until the result is ready for the coordinator."""

    backend: _B
    policy: CapacityPolicy
    _pending: set[Future[TaskResult]] = field(default_factory=set, init=False)
    _closed: bool = field(default=False, init=False)

    def capacity(self) -> Capacity:
        """Count each task until its outer future settles."""
        self._pending = {f for f in self._pending if not f.done()}
        return self.policy.capacity(len(self._pending))

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Track the whole submission against this route."""
        if self._closed:
            msg = "Cannot submit to a closed executor."
            raise RuntimeError(msg)
        future = self.backend.submit(task)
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


@dataclass
class OrchestratedBackend:
    """Overlap backend initialization with optional bounded staging."""

    worker_backend: WorkerBackend[Any, Any]
    runner: EventLoopRunner
    root: Path
    transport: Transport | None
    _initialization: asyncio.Task[None] | None = field(default=None, init=False)
    _settled: Event = field(default_factory=Event, init=False)
    _staging: asyncio.Semaphore = field(
        default_factory=lambda: asyncio.Semaphore(8), init=False
    )

    def submit(self, task: PTask) -> Future[TaskResult]:
        """Return a future that includes product restoration."""
        cancellation = _Cancellation()
        return self.runner.submit(
            self._run(task, cancellation), on_cancel=cancellation.request
        )

    def shutdown(self) -> None:
        """Wait for provisioning before releasing backend resources."""
        # Even if every caller was cancelled or staging failed, the backend
        # can still be provisioning. Only the coordinator waits synchronously.
        if self._initialization is not None:
            self._settled.wait()
        self.worker_backend.shutdown()

    def _initialized(self, task: asyncio.Task[None]) -> None:
        self._settled.set()
        if not task.cancelled():
            task.exception()  # Observe failures even when all callers have left.

    async def _run(self, task: PTask, cancellation: _Cancellation) -> TaskResult:
        cancellation.check()
        if self._initialization is None:
            self._initialization = asyncio.create_task(
                asyncio.to_thread(self.worker_backend.initialize)
            )
            self._initialization.add_done_callback(self._initialized)

        cancellation.waiter = asyncio.create_task(self._staging.acquire())
        await cancellation.waiter
        try:
            job, restoration = await self._prepare(
                task, cancellation, self._initialization
            )
        finally:
            self._staging.release()

        response = await self._wait(job, cancellation)
        if restoration is None:
            return response
        return await asyncio.to_thread(restoration.restore, response)

    async def _prepare(
        self,
        task: PTask,
        cancellation: _Cancellation,
        initialization: asyncio.Task[None],
    ) -> tuple[Future[Any], Restoration | None]:
        # Keep payloads scoped to the bounded submission phase.
        cancellation.check()
        if initialization.done():
            initialization.result()
        argument: PTask | Payload = task
        restoration = None
        transport = self.transport
        if transport is not None:

            def stage() -> tuple[Payload, Restoration]:
                cancellation.check()
                return stage_task(task, self.root, transport)

            argument, restoration = await asyncio.to_thread(stage)
        cancellation.check()
        cancellation.waiter = asyncio.shield(initialization)
        await cancellation.waiter

        def submit() -> Future[Any]:
            cancellation.check()
            return self.worker_backend.submit(task, argument)

        return await asyncio.to_thread(submit), restoration

    @staticmethod
    async def _wait(job: Future[_Out], cancellation: _Cancellation) -> _Out:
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
