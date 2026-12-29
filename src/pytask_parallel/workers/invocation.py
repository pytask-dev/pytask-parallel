"""Run one task inside an initialized interpreter."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from typing import TypeVar
from typing import overload

import cloudpickle

from pytask_parallel.environments.activation import mapped_source_path
from pytask_parallel.transport import Payload
from pytask_parallel.transport import run_staged_task
from pytask_parallel.workers.bootstrap import require_runtime
from pytask_parallel.workers.session import run_persistent_task

if TYPE_CHECKING:
    from collections.abc import Callable

    from pytask import PTask
    from pytask import TaskResult
    from pytask import TaskWorker

    from pytask_parallel.transport import RemoteResult


_T = TypeVar("_T")


def invoke_distributed(func: Callable[..., _T], data: bytes | Payload) -> _T:
    """Decode direct tasks on the worker and leave staged payloads intact."""
    return func(cloudpickle.loads(data) if isinstance(data, bytes) else data)


@dataclass(frozen=True)
class WorkerInvocation:
    """Bind pytask's serializable execution policy to one initialized runtime."""

    worker: TaskWorker
    runtime_id: str
    persistent: bool = False

    @overload
    def __call__(self, argument: bytes) -> TaskResult: ...

    @overload
    def __call__(self, argument: Payload) -> RemoteResult: ...

    def __call__(self, argument: bytes | Payload) -> TaskResult | RemoteResult:
        """Check runtime identity before deserialization or materialization."""
        bootstrap = require_runtime(self.runtime_id)

        def execute(task: PTask) -> TaskResult:
            if self.persistent:
                result = run_persistent_task(self.worker, self.runtime_id, task)
            else:
                result = self.worker.run(task)
            if result.exc_info is not None and bootstrap.source_map:
                remap_trace(result.exc_info[2], bootstrap.source_map)
            return result

        if isinstance(argument, Payload):
            return run_staged_task(argument, execute)
        return invoke_distributed(execute, argument)


def remap_trace(trace: object, source_map: dict[str, str]) -> None:
    """Point traceback frames at immutable snapshot files on shared storage."""
    stacks = getattr(trace, "stacks", None)
    if not isinstance(stacks, list):
        return
    for stack in stacks:
        frames = getattr(stack, "frames", None)
        if isinstance(frames, list):
            for frame in frames:
                filename = getattr(frame, "filename", None)
                if not isinstance(filename, str):
                    continue
                frame.filename = str(mapped_source_path(Path(filename), source_map))
        for nested in getattr(stack, "exceptions", ()):
            remap_trace(nested, source_map)
