"""Encode task definitions by value and preserve staged payloads."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import cloudpickle

from pytask_parallel.transport import Payload
from pytask_parallel.utils import prepare_task_for_serialization
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.pickling import dump_task

if TYPE_CHECKING:
    from pathlib import Path

    from pytask import PTask
    from pytask import TaskWorker

    from pytask_parallel.workers.bootstrap import WorkerBootstrap


def serialize_argument(argument: PTask | Payload) -> bytes | Payload:
    """Keep staged payloads intact and send direct task definitions by value."""
    if isinstance(argument, Payload):
        return argument
    prepare_task_for_serialization(argument, distributed=True)
    return dump_task(argument)


def write_invocation(
    directory: Path,
    bootstrap: WorkerBootstrap,
    worker: TaskWorker,
    argument: PTask | Payload,
    *,
    persistent: bool = False,
) -> None:
    """Stage a trusted invocation before a scheduler can see its directory."""
    bootstrap.write(directory)
    invocation = WorkerInvocation(worker, bootstrap.runtime_id, persistent=persistent)
    fd = os.open(directory / "input", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        cloudpickle.dump((invocation, serialize_argument(argument)), stream)
