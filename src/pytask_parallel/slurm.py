"""One shared-filesystem batch job per admitted task."""

from __future__ import annotations

import os
import shlex
import shutil
import sys
from concurrent.futures import Future
from importlib import import_module
from pathlib import Path
from tempfile import mkdtemp
from threading import Event
from threading import Lock
from threading import Thread
from time import monotonic
from typing import TYPE_CHECKING
from typing import Any

import cloudpickle
from pytask import TaskResult

from pytask_parallel.utils import prepare_task_for_serialization

if TYPE_CHECKING:
    from types import ModuleType

    from pytask import PTask
    from pytask import TaskWorker

# Serialize native calls even across multiple named executors.
_RPC = Lock()
_FAILURES = {
    "BOOT_FAIL",
    "DEADLINE",
    "FAILED",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "PREEMPTED",
    "REVOKED",
    "TIMEOUT",
    "CANCELLED",
}


class SlurmJob(Future[TaskResult]):
    """Request cancellation immediately, keeping capacity until Slurm confirms."""

    def __init__(self, client: ModuleType, number: int, directory: Path) -> None:
        super().__init__()
        self.client = client
        self.requested = False
        self.number = number
        self.directory = directory
        self.missing_since: float | None = None

    def cancel(self) -> bool:
        """Leave the future pending while cancellation is in flight."""
        with _RPC:
            if not self.done() and not self.requested:
                self.client.Job(self.number).cancel()
                self.requested = True
        return self.cancelled()

    def update(self, state: str | None, grace: float) -> None:
        """Allow for delayed result visibility and purged controller records."""
        if state == "CANCELLED" and self.requested:
            super().cancel()
            self.set_running_or_notify_cancel()
            return
        if state in _FAILURES:
            self.fail(str(state))
            return
        if state not in (None, "COMPLETED"):
            self.missing_since = None
            return
        try:
            stream = (self.directory / "result").open("rb")
        except FileNotFoundError:
            now = monotonic()
            if self.missing_since is None:
                self.missing_since = now
            if now - self.missing_since >= grace:
                self.fail(f"{state or 'UNKNOWN'} without a result")
            return
        with stream:
            result = cloudpickle.load(stream)
        if not isinstance(result, TaskResult):
            msg = "Invalid worker result"
            raise TypeError(msg)
        shutil.rmtree(self.directory, ignore_errors=True)
        self.set_result(result)

    def unavailable(self, error: Exception, grace: float) -> None:
        """Retry transient controller failures without losing ownership."""
        now = monotonic()
        if self.missing_since is None:
            self.missing_since = now
        if now - self.missing_since >= grace:
            self.fail(f"controller error ({error}), job may still be running")

    def fail(self, reason: str) -> None:
        """Keep failed job files for diagnostics."""
        message = f"Slurm job {self.number}: {reason}. See {self.directory}/job.log"
        self.set_exception(RuntimeError(message))


class SlurmBackend:
    """Poll one controller snapshot per interval for all jobs on this route."""

    def __init__(
        self,
        worker: TaskWorker,
        directory: Path,
        options: dict[str, Any],
        interval: float,
        grace: float,
    ) -> None:
        self.worker = worker
        self.directory = directory
        self.options = options
        self.interval = interval
        self.grace = grace
        self.jobs: dict[int, SlurmJob] = {}
        self.stop = Event()
        self.thread = Thread(target=self._monitor, name="pytask-slurm", daemon=True)

    def initialize(self) -> None:
        """Import native bindings only on first use."""
        self.client = import_module("pyslurm")
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.thread.start()

    def submit(self, task: PTask, argument: PTask) -> Future[TaskResult]:
        """Serialize before submission so compute nodes never read partial input."""
        prepare_task_for_serialization(argument, distributed=True)
        directory = Path(mkdtemp(dir=self.directory))
        with (directory / "input").open("wb") as stream:
            cloudpickle.dump((self.worker, argument), stream)
        command = shlex.join(
            [sys.executable, "-m", "pytask_parallel.slurm_worker", str(directory)]
        )
        with _RPC:
            number = self.client.JobSubmitDescription(
                name=f"pytask-{task.name}",
                script=f"#!/bin/sh\nexec {command}\n",
                working_directory=str(Path.cwd()),
                standard_output=str(directory / "job.log"),
                # Explicit export also works when PySlurm sees an empty native environ.
                environment=dict(os.environ),
                is_requeueable=False,
                **self.options,
            ).submit()
            job = SlurmJob(self.client, number, directory)
            self.jobs[number] = job
        return job

    def _monitor(self) -> None:
        while not self.stop.wait(self.interval):
            with _RPC:
                if not self.jobs:
                    continue
                pending = self.jobs.copy()
                try:
                    snapshot = self.client.Jobs.load()
                    states = {
                        n: getattr(snapshot.get(n), "state", None) for n in pending
                    }
                except Exception as error:  # noqa: BLE001
                    # A lost RPC says nothing about whether a job is still live.
                    for job in pending.values():
                        job.unavailable(error, self.grace)
                    states = {}
            for number, job in pending.items():
                if number in states:
                    try:
                        job.update(states[number], self.grace)
                    except Exception as error:  # noqa: BLE001
                        job.fail(f"cannot read result ({error})")
                if job.done():
                    with _RPC:
                        self.jobs.pop(number)

    def shutdown(self) -> None:
        """Stop polling after the orchestrator drains outstanding futures."""
        self.stop.set()
        if self.thread.ident is not None:
            self.thread.join()
