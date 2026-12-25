"""One shared-filesystem batch job per admitted task."""

from __future__ import annotations

import json
import logging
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
        self.completed = False
        self.outage_since: float | None = None
        self.number = number
        self.directory = directory
        self.missing_since: float | None = None

    def cancel(self) -> bool:
        """Leave the future pending while cancellation is in flight."""
        with _RPC:
            if not self.done() and not self.requested and not self.completed:
                self.client.Job(self.number).cancel()
                self.requested = True
        return self.cancelled()

    def update(self, state: str | None, grace: float) -> None:
        """Allow for delayed result visibility and purged controller records."""
        self.outage_since = None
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
        if state == "COMPLETED" and not self.completed:
            # From now on only the filesystem can tell us anything new.
            self.completed = True
            self.missing_since = None
        try:
            stream = (self.directory / "result").open("rb")
        except FileNotFoundError:
            now = monotonic()
            if self.missing_since is None:
                self.missing_since = now
            if now - self.missing_since >= grace:
                reason = (
                    "COMPLETED"
                    if self.completed
                    else "UNKNOWN (job may still be running)"
                )
                self.fail(f"{reason} without a result")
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
        if self.outage_since is None:
            self.outage_since = now
        if now - self.outage_since >= grace:
            self.fail(f"controller error ({error}), job may still be running")

    def fail(self, reason: str) -> None:
        """Keep failed job files for diagnostics."""
        message = f"Slurm job {self.number}: {reason}. See {self.directory}/job.log"
        self.set_exception(RuntimeError(message))


class SlurmMonitor:
    """Share one controller snapshot across a build's routes at a given interval."""

    def __init__(self, interval: float) -> None:
        self.interval = interval
        self.jobs: dict[int, tuple[SlurmJob, float]] = {}
        self.stop = Event()
        self.thread = Thread(target=self._monitor, name="pytask-slurm", daemon=True)
        self.owners = 0

    def initialize(self) -> None:
        """Provision once even when several routes start concurrently."""
        with _RPC:
            if self.thread.ident is None:
                self.client = import_module("pyslurm")
                self.thread.start()

    def _monitor(self) -> None:
        while not self.stop.wait(self.interval):
            self.poll()

    def poll(self) -> None:
        """Read native state under the RPC lock, then handle files outside it."""
        with _RPC:
            pending = self.jobs.copy()
            active = [n for n, (job, _) in pending.items() if not job.completed]
            states: dict[int, str | None] = {}
            failure = None
            if active:
                try:
                    snapshot = self.client.Jobs.load()
                    states = {
                        n: getattr(snapshot.get(n), "state", None) for n in active
                    }
                except Exception as error:  # noqa: BLE001
                    failure = error

        for number, (job, grace) in pending.items():
            try:
                if job.completed:
                    job.update("COMPLETED", grace)
                elif failure is not None:
                    job.unavailable(failure, grace)
                else:
                    job.update(states[number], grace)
            except Exception as error:  # noqa: BLE001
                job.fail(f"cannot read result ({error})")
            if job.done():
                with _RPC:
                    self.jobs.pop(number)

    def release(self) -> None:
        """Keep polling until the last route has drained."""
        self.owners -= 1
        if not self.owners:
            self.stop.set()
            if self.thread.ident is not None:
                self.thread.join()


class SlurmBackend:
    """Bind one resource profile to a shared monitor."""

    def __init__(
        self,
        worker: TaskWorker,
        directory: Path,
        options: dict[str, Any],
        monitor: SlurmMonitor,
        grace: float,
    ) -> None:
        self.worker = worker
        self.directory = directory
        self.options = options
        self.grace = grace
        self.monitor = monitor
        monitor.owners += 1

    def initialize(self) -> None:
        """Prepare shared storage before accepting submissions."""
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.monitor.initialize()

    def submit(self, task: PTask, argument: PTask) -> Future[TaskResult]:
        """Serialize before submission so compute nodes never read partial input."""
        prepare_task_for_serialization(argument, distributed=True)
        directory = Path(mkdtemp(dir=self.directory))
        with (directory / "input").open("wb") as stream:
            # Restore package imports resolved during collection.
            cloudpickle.dump(list(sys.path), stream)
            cloudpickle.dump((self.worker, argument), stream)
        command = shlex.join(
            [sys.executable, "-m", "pytask_parallel.slurm_worker", str(directory)]
        )
        with _RPC:
            number = self.monitor.client.JobSubmitDescription(
                name=f"pytask-{task.name}",
                script=f"#!/bin/sh\nexec {command}\n",
                working_directory=str(Path.cwd()),
                standard_output=str(directory / "job.log"),
                # Explicit export also works when PySlurm sees an empty native environ.
                environment=dict(os.environ),
                is_requeueable=False,
                **self.options,
            ).submit()
            job = SlurmJob(self.monitor.client, number, directory)
        # A submitted job must remain tracked even if writing diagnostics fails.
        try:
            temporary = directory / "job.tmp"
            temporary.write_text(
                json.dumps({"job_id": number, "task": task.name}), encoding="utf-8"
            )
            temporary.replace(directory / "job.json")
        except OSError:
            logging.getLogger(__name__).warning(
                "Cannot record Slurm job %s for %s", number, task.name
            )
        with _RPC:
            self.monitor.jobs[number] = (job, self.grace)
        return job

    def shutdown(self) -> None:
        """Release this route's interest in the monitor."""
        self.monitor.release()
