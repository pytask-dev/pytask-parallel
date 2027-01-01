"""Stage private Slurm payloads, submit direct jobs and throttle submissions.

Each task receives its own private directory containing the serialized worker
invocation, bootstrap metadata and diagnostic job record. Submission commands
run under the shared Slurm RPC lock so cancellation and polling stay ordered.
"""

from __future__ import annotations

import logging
import os
import shlex
import time
from collections import deque
from concurrent.futures import Future
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from tempfile import mkdtemp
from threading import Condition
from threading import Thread
from threading import current_thread
from typing import TYPE_CHECKING
from typing import Any

from pytask import ExecutionStateUnknownError
from pytask import TaskExecutionStatus
from pytask import TaskProgress

from pytask_parallel.executors.slurm.cli import SLURM_RPC
from pytask_parallel.executors.slurm.cli import SlurmSubmissionError
from pytask_parallel.executors.slurm.cli import make_job_name
from pytask_parallel.executors.slurm.monitor import SlurmJob
from pytask_parallel.executors.slurm.options import job_options
from pytask_parallel.executors.slurm.recovery import remove_directory
from pytask_parallel.executors.slurm.recovery import write_record
from pytask_parallel.workers.bootstrap import plan_launch
from pytask_parallel.workers.serialization import write_invocation

if TYPE_CHECKING:
    from collections.abc import Callable

    from pytask import PTask

    from pytask_parallel.executors.slurm.backend import SlurmBackend


class SubmissionLimiter:
    """Allow submission RPCs under count and minimum-interval limits."""

    def __init__(
        self,
        *,
        max_submissions: int | None = None,
        window: float = 60.0,
        min_interval: float = 0.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.max_submissions = max_submissions
        self.window = window
        self.min_interval = min_interval
        self._clock = clock if clock is not None else time.monotonic
        self._times: deque[float] = deque()
        self._last: float | None = None

    def delay(self, now: float | None = None) -> float:
        """Return seconds until the next submission is allowed."""
        current = self._clock() if now is None else now
        count_delay = 0.0
        if self.max_submissions is not None:
            while self._times and current - self._times[0] >= self.window:
                self._times.popleft()
            if len(self._times) >= self.max_submissions:
                count_delay = max(0.0, self._times[0] + self.window - current)
        interval_delay = 0.0
        if self.min_interval > 0 and self._last is not None:
            interval_delay = max(0.0, self._last + self.min_interval - current)
        return max(count_delay, interval_delay)

    def can_submit(self, now: float | None = None) -> bool:
        """Report whether one submission is allowed without recording it."""
        return self.delay(now) <= 0

    def record(self, now: float | None = None) -> None:
        """Record one completed submission attempt."""
        current = self._clock() if now is None else now
        self._last = current if self._last is None else max(self._last, current)
        if self.max_submissions is None:
            self._times.clear()
            self._times.append(current)
            return
        self._times.append(current)
        while self._times and current - self._times[0] >= self.window:
            self._times.popleft()
        while len(self._times) > self.max_submissions:
            self._times.popleft()


@dataclass(frozen=True)
class StagedSubmission:
    """Private payload and launch data for one task awaiting submission."""

    directory: Path
    task_name: str
    options: dict[str, Any]
    environment: dict[str, str]
    process_command: tuple[str, ...]
    launcher: list[str]
    working_directory: str
    publish: Callable[[TaskProgress], None] | None


def job_environment(export: list[str] | None) -> dict[str, str]:
    """Return the environment exported to compute nodes."""
    if export is None:
        return dict(os.environ)
    missing = [key for key in export if key not in os.environ]
    if missing:
        msg = f"Slurm export variables are not set: {', '.join(missing)}."
        raise ValueError(msg)
    return {key: os.environ[key] for key in export}


def stage_task(backend: SlurmBackend, task: PTask, argument: PTask) -> StagedSubmission:
    """Serialize before submission so compute nodes never read partial input."""
    environment = job_environment(backend.export)
    publish = (
        partial(backend.report_progress, task.signature)
        if backend.report_progress
        else None
    )
    if publish:
        publish(TaskProgress(TaskExecutionStatus.STAGING))
    options = job_options(task, backend.options)
    environment["PYTASK_SLURM_WORKER"] = "1"
    environment["SLURM_CPUS_PER_TASK"] = str(options.get("cpus_per_task", 1))
    directory = Path(mkdtemp(dir=backend.directory))
    try:
        launch = plan_launch(
            backend._prepared,  # noqa: SLF001
            backend.working_directory,
            environment,
            extra_binds=(directory,),
        )
        environment.update(launch.environment)
        write_invocation(directory, launch.bootstrap, backend.worker, argument)
    except BaseException:
        remove_directory(directory)
        raise
    return StagedSubmission(
        directory=directory,
        task_name=task.name,
        options=options,
        environment=environment,
        process_command=launch.process_command,
        launcher=list(backend.launcher),
        working_directory=launch.bootstrap.working_directory,
        publish=publish,
    )


def new_job(
    backend: SlurmBackend,
    directory: Path,
    publish: Callable[[TaskProgress], None] | None,
) -> SlurmJob:
    """Create an incomplete job future bound to one staged directory."""
    job = SlurmJob(backend.monitor.client, 0, directory)
    job.publish = publish
    job.running_ids = backend.running_ids
    job.notify_capacity_changed = backend.notify_capacity_changed
    job.accounting = backend.accounting
    return job


def send_job(
    backend: SlurmBackend,
    job: SlurmJob,
    staged: StagedSubmission,
    *,
    limiter: SubmissionLimiter | None = None,
) -> SlurmJob:
    """Submit one staged task and register its future with the monitor."""
    name = make_job_name(staged.directory.name, staged.task_name)
    record = {
        "name": name,
        "task": staged.task_name,
        "state": "SUBMITTING",
        "created_at": time.time(),
    }
    try:
        command = shlex.join(
            [*staged.launcher, *staged.process_command, str(staged.directory)]
        )
    except BaseException:
        remove_directory(staged.directory)
        raise
    if job.done():
        backend.monitor.untrack_queued(job)
        return job
    backend.monitor.track_queued(job)
    with SLURM_RPC:
        try:
            description = backend.monitor.client.JobSubmitDescription(
                name=name,
                script=f"#!/bin/sh\nexec {command}\n",
                working_directory=staged.working_directory,
                standard_output=str(staged.directory / "job.log"),
                environment=staged.environment,
                is_requeueable=False,
                **staged.options,
            )
            # If the reply is lost, the unique name is the only way to find it.
            write_record(staged.directory, record)
            job.record = record
        except BaseException:
            remove_directory(staged.directory)
            backend.monitor.untrack_queued(job)
            raise
        try:
            if limiter is not None:
                limiter.record()
            number = description.submit()
        except (TypeError, ValueError, SlurmSubmissionError):
            # Submission failed before a job could be queued.
            remove_directory(staged.directory)
            backend.monitor.untrack_queued(job)
            raise
        except Exception as error:
            backend.monitor.mark_unsettled()
            backend.monitor.untrack_queued(job)
            msg = (
                f"Slurm submission could not be confirmed: {error}. "
                f"Job {name!r} may still be running. Check before retrying. "
                f"Job files: {staged.directory}"
            )
            raise ExecutionStateUnknownError(msg) from error
    if job.done():
        backend.monitor.mark_unsettled()
        backend.monitor.untrack_queued(job)
        return job
    job.number = number
    job.submitted = True
    job.record = record
    with SLURM_RPC:
        backend.monitor.jobs[job.identity] = (job, backend.grace)
    backend.monitor.untrack_queued(job)
    try:
        job.report_state("SUBMITTED")
    except Exception:
        logging.getLogger(__name__).warning(
            "Cannot publish Slurm submission progress for %r.", name, exc_info=True
        )
    job.record_state(job_id=number, state="SUBMITTED")
    if job.requested:
        job.retry_cancel()
    return job


class SubmissionQueue:
    """Submit staged tasks in FIFO order while respecting rate limits."""

    def __init__(self, backend: SlurmBackend, limiter: SubmissionLimiter) -> None:
        self.backend = backend
        self.limiter = limiter
        self.condition = Condition()
        self._entries: deque[tuple[SlurmJob, StagedSubmission]] = deque()
        self._thread: Thread | None = None
        self._closing = False
        self._stopped = False
        self._sending: SlurmJob | None = None

    def _ensure_thread_locked(self) -> None:
        if self._thread is None:
            self._thread = Thread(
                target=self._run, name="pytask-slurm-submit", daemon=True
            )
            self._thread.start()

    def submit(self, staged: StagedSubmission) -> SlurmJob:
        """Queue a staged task and return its future immediately."""
        job = new_job(self.backend, staged.directory, staged.publish)
        job.submitted = False
        job.queue = self
        with self.condition:
            if self._closing:
                remove_directory(staged.directory)
                msg = "Cannot submit to a closed Slurm executor."
                raise RuntimeError(msg)
            self._ensure_thread_locked()
            self._entries.append((job, staged))
            self.backend.monitor.track_queued(job)
            self.condition.notify_all()
        return job

    def cancel_job(self, job: SlurmJob) -> bool:
        """Cancel a queued task, or defer cancellation if submission is in flight."""
        with self.condition:
            if job.done():
                return False
            if self._sending is job:
                if not job.requested:
                    job.requested = True
                    job.cancel_since = time.monotonic()
                    job.report_state("CANCELLING")
                return False
            for index, (candidate, _staged) in enumerate(self._entries):
                if candidate is job:
                    del self._entries[index]
                    break
            else:
                return False
            job.requested = True
            if job.cancel_since is None:
                job.cancel_since = time.monotonic()
            self.backend.monitor.untrack_queued(job)
        remove_directory(job.directory)
        if Future.cancel(job):
            job.set_running_or_notify_cancel()
        return True

    def _run(self) -> None:  # noqa: C901, PLR0912
        while True:
            with self.condition:
                while True:
                    while self._entries and self._entries[0][0].done():
                        _job, staged = self._entries.popleft()
                        self.backend.monitor.untrack_queued(_job)
                        remove_directory(staged.directory)
                    if self._entries:
                        now = time.monotonic()
                        delay = 0.0 if self._closing else self.limiter.delay(now)
                        if delay > 0:
                            self.condition.wait(timeout=min(delay, 1.0))
                            continue
                        job, staged = self._entries.popleft()
                        self._sending = job
                        break
                    if self._closing:
                        self._stopped = True
                        self.condition.notify_all()
                        return
                    self.condition.wait()
            try:
                send_job(self.backend, job, staged, limiter=self.limiter)
            except BaseException as error:  # noqa: BLE001
                if not job.submitted and not isinstance(
                    error, ExecutionStateUnknownError
                ):
                    remove_directory(staged.directory)
                if isinstance(error, ExecutionStateUnknownError):
                    self.backend.monitor.mark_unsettled()
                    if not job.done():
                        job.set_exception(error)
                elif job.requested:
                    if Future.cancel(job):
                        job.set_running_or_notify_cancel()
                elif not job.done():
                    job.set_exception(error)
            finally:
                self.backend.monitor.untrack_queued(job)
                with self.condition:
                    self._sending = None
                    self.condition.notify_all()

    def close(self) -> None:
        """Cancel queued work that was never submitted and stop the thread."""
        with self.condition:
            self._closing = True
            while self._entries:
                job, staged = self._entries.popleft()
                self.backend.monitor.untrack_queued(job)
                remove_directory(staged.directory)
                if not job.done():
                    msg = "Slurm executor closed before submission."
                    job.set_exception(RuntimeError(msg))
            if self._thread is None:
                self._stopped = True
            else:
                self.condition.notify_all()
                deadline = time.monotonic() + 10.0
                while not self._stopped and time.monotonic() < deadline:
                    self.condition.wait(timeout=0.05)
            thread = self._thread
        if thread is not None and thread is not current_thread():
            thread.join(timeout=10.0)
        with self.condition:
            unfinished = (
                bool(self._entries)
                or self._sending is not None
                or (thread is not None and thread.is_alive())
            )
        if unfinished:
            self.backend.monitor.mark_unsettled()


def submit_task(backend: SlurmBackend, task: PTask, argument: PTask) -> SlurmJob:
    """Serialize before submission and dispatch through the configured queue."""
    staged = stage_task(backend, task, argument)
    queue = backend._queue  # noqa: SLF001
    if queue is not None:
        return queue.submit(staged)
    job = new_job(backend, staged.directory, staged.publish)
    return send_job(backend, job, staged)
