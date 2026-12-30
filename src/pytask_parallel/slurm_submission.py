"""Stage private Slurm payloads, submit jobs and batch array submissions."""

from __future__ import annotations

import logging
import os
import shlex
import time
from collections import deque
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass
from dataclasses import field
from functools import partial
from pathlib import Path
from tempfile import mkdtemp
from threading import Condition
from threading import Lock
from threading import Thread
from threading import current_thread
from typing import TYPE_CHECKING
from typing import Any

from pytask import ExecutionStateUnknownError
from pytask import TaskExecutionStatus
from pytask import TaskProgress
from pytask import get_task_resources

from pytask_parallel.slurm_arrays import array_script
from pytask_parallel.slurm_cli import SLURM_RPC
from pytask_parallel.slurm_cli import SlurmSubmissionError
from pytask_parallel.slurm_cli import make_job_name
from pytask_parallel.slurm_monitor import SlurmJob
from pytask_parallel.slurm_options import job_options
from pytask_parallel.slurm_recovery import remove_directory
from pytask_parallel.slurm_recovery import write_record
from pytask_parallel.workers.bootstrap import plan_launch
from pytask_parallel.workers.serialization import write_invocation

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Sequence

    from pytask import PTask
    from pytask import TaskResult

    from pytask_parallel.slurm_backend import SlurmBackend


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
    resources: tuple[tuple[str, Any], ...]
    priority: tuple[str, ...]
    key: tuple[Any, ...]


def canonical(value: Any) -> Any:  # noqa: ANN401
    """Convert nested options to a hashable canonical tuple."""
    if isinstance(value, dict):
        return tuple(sorted((str(k), canonical(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(canonical(v) for v in value)
    return (type(value).__name__, value)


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


@dataclass
class _BatchGroup:
    key: tuple[Any, ...]
    order: int
    jobs: list[SlurmJob] = field(default_factory=list)
    deadline: float = 0.0
    sending: bool = False
    remaining: int = 0
    counted_array: bool = False


class SubmissionManager:
    """Buffer compatible tasks, account limits and submit arrays asynchronously."""

    def __init__(  # noqa: PLR0913
        self,
        backend: SlurmBackend,
        *,
        array_size: int,
        batch_window: float,
        array_concurrency: int | None,
        max_pending_arrays: int | None,
        limiter: SubmissionLimiter,
    ) -> None:
        self.backend = backend
        self.array_size = array_size
        self.batch_window = batch_window
        self.array_concurrency = array_concurrency
        self.max_pending_arrays = max_pending_arrays
        self.limiter = limiter
        self.condition = Condition()
        self._open: dict[tuple[Any, ...], _BatchGroup] = {}
        self._ready: deque[_BatchGroup] = deque()
        self._order = 0
        self._thread: Thread | None = None
        self._sending = False
        self._closing = False
        self._drain = False
        self._stopped = False
        self._active_arrays = 0
        self._uncertain: str | None = None
        self._pending_uncertain: list[_BatchGroup] = []

    def _ensure_thread_locked(self) -> None:
        if self._thread is None:
            self._thread = Thread(
                target=self._run, name="pytask-slurm-submit", daemon=True
            )
            self._thread.start()

    def submit(self, job: SlurmJob, staged: StagedSubmission) -> None:
        """Admit a staged task into a compatibility group."""
        with self.condition:
            if self._closing:
                msg = "Cannot submit to a closed Slurm executor."
                raise RuntimeError(msg)
            if self._uncertain is not None:
                reason = self._uncertain
            else:
                reason = None
                self._ensure_thread_locked()
                group = self._open.get(staged.key)
                if group is None:
                    self._order += 1
                    group = _BatchGroup(staged.key, self._order)
                    self._open[staged.key] = group
                if not group.jobs:
                    group.deadline = (
                        time.monotonic() + self.batch_window
                        if self.array_size > 1
                        else 0.0
                    )
                group.jobs.append(job)
                job.batcher = self
                job.submitted = False
                job._staged = staged  # noqa: SLF001
                job._batch_group = group  # noqa: SLF001
                if (
                    self.array_size <= 1
                    or len(group.jobs) >= self.array_size
                    or self.batch_window <= 0
                ):
                    self._open.pop(staged.key, None)
                    self._ready.append(group)
                self.condition.notify_all()
        if reason is not None:
            remove_directory(job.directory)
            job.set_exception(ExecutionStateUnknownError(reason))

    def _move_deadlines_locked(self, now: float) -> None:
        for key, group in list(self._open.items()):
            if not group.jobs:
                del self._open[key]
                continue
            if group.deadline <= now or self._drain or self._closing:
                del self._open[key]
                self._ready.append(group)

    def _cancel_before_submit(self, job: SlurmJob) -> None:
        if job.done():
            return
        if Future.cancel(job):
            job.set_running_or_notify_cancel()

    def cancel_job(self, job: SlurmJob) -> bool:
        """Cancel before the sbatch call, or defer while submission is in flight."""
        with self.condition:
            if job.done():
                return False
            group = getattr(job, "_batch_group", None)
            if group is not None and group.sending:
                if job.done():
                    return False
                job.requested = True
                if job.cancel_since is None:
                    job.cancel_since = time.monotonic()
                job.report_state("CANCELLING")
                return False
            if group is not None:
                if job in group.jobs:
                    group.jobs.remove(job)
                if not group.jobs:
                    if self._open.get(group.key) is group:
                        del self._open[group.key]
                    with suppress(ValueError):
                        self._ready.remove(group)
            job.requested = True
            if job.cancel_since is None:
                job.cancel_since = time.monotonic()
        remove_directory(job.directory)
        self._cancel_before_submit(job)
        return True

    def _element_done(self, group: _BatchGroup, _future: Future[TaskResult]) -> None:
        with self.condition:
            group.remaining -= 1
            if group.remaining <= 0 and group.counted_array:
                self._active_arrays = max(0, self._active_arrays - 1)
            self.condition.notify_all()

    def _track_array(self, group: _BatchGroup) -> None:
        callbacks: list[tuple[SlurmJob, Callable[[Future[TaskResult]], None]]] = []
        with self.condition:
            group.counted_array = True
            group.remaining = len(group.jobs)
            self._active_arrays += 1
        try:
            for job in group.jobs:
                callback = partial(self._element_done, group)
                job.add_done_callback(callback)
                callbacks.append((job, callback))
        except BaseException:
            for job, callback in callbacks:
                remove_callback = getattr(job, "remove_done_callback", None)
                if callable(remove_callback):
                    remove_callback(callback)
            with self.condition:
                group.counted_array = False
                group.remaining = 0
                self._active_arrays = max(0, self._active_arrays - 1)
            raise

    def _fail_unsubmitted(self, groups: list[_BatchGroup], message: str) -> None:
        jobs: list[SlurmJob] = []
        with self.condition:
            for group in groups:
                jobs.extend(group.jobs)
                group.jobs.clear()
                if self._open.get(group.key) is group:
                    del self._open[group.key]
            self._ready.clear()
        for job in jobs:
            if job.done():
                continue
            remove_directory(job.directory)
            job.fail(message, unknown=True)

    def _next_group_locked(self, now: float) -> tuple[_BatchGroup | None, float | None]:
        wait_until: float | None = None
        limited = not (self._drain or self._closing)
        selected: _BatchGroup | None = None
        remaining: deque[_BatchGroup] = deque()
        for candidate in self._ready:
            jobs = [job for job in candidate.jobs if not job.done()]
            candidate.jobs = jobs
            if not jobs:
                continue
            if selected is not None:
                remaining.append(candidate)
                continue
            if (
                limited
                and len(jobs) > 1
                and self.max_pending_arrays is not None
                and self._active_arrays >= self.max_pending_arrays
            ):
                remaining.append(candidate)
                continue
            delay = self.limiter.delay(now) if limited else 0.0
            if delay > 0:
                target = now + delay
                wait_until = target if wait_until is None else min(wait_until, target)
                remaining.append(candidate)
                continue
            selected = candidate
            if limited:
                self.limiter.record(now)
        self._ready = remaining
        return selected, wait_until

    def _uncertain_message(self, error: BaseException | None) -> str:
        candidate = getattr(self.backend, "_submission_uncertain", None)
        if isinstance(candidate, str) and candidate.strip():
            return candidate
        if error is not None:
            return (
                "Slurm submission could not be confirmed after an unexpected "
                f"error: {error}. Check job files before retrying."
            )
        return (
            "Slurm submission could not be confirmed; the submission state is "
            "unknown. Check job files before retrying."
        )

    def _run(self) -> None:  # noqa: C901, PLR0912, PLR0915
        while True:
            fail_groups: list[_BatchGroup] = []
            fail_message = ""
            with self.condition:
                while True:
                    if self._stopped:
                        return
                    if self._uncertain is not None:
                        if self._open or self._ready:
                            fail_groups = [*self._open.values(), *self._ready]
                            self._open.clear()
                            self._ready.clear()
                            fail_message = self._uncertain
                            break
                        if not self._sending:
                            self._stopped = True
                            self.condition.notify_all()
                            return
                    now = time.monotonic()
                    self._move_deadlines_locked(now)
                    group, wait_until = self._next_group_locked(now)
                    if group is not None:
                        group.sending = True
                        self._sending = True
                        break
                    if (
                        (self._closing or self._stopped)
                        and not self._ready
                        and not self._open
                        and not self._sending
                    ):
                        self._stopped = True
                        self.condition.notify_all()
                        return
                    timeout: float | None = None
                    if wait_until is not None:
                        timeout = max(0.0, wait_until - now)
                    for open_group in self._open.values():
                        remaining = max(0.0, open_group.deadline - now)
                        timeout = (
                            remaining if timeout is None else min(timeout, remaining)
                        )
                    if timeout is None:
                        self.condition.wait()
                    else:
                        self.condition.wait(timeout=min(timeout, 1.0))
            if fail_groups:
                self._fail_unsubmitted(fail_groups, fail_message)
                with self.condition:
                    self.condition.notify_all()
                continue
            if group is None:
                continue
            jobs = tuple(group.jobs)
            failure_detail: BaseException | None = None
            try:
                outcome = self.backend._send_group(jobs)  # noqa: SLF001
            except Exception as error:
                logging.getLogger(__name__).exception(
                    "Unexpected Slurm batch submission failure"
                )
                outcome = "ambiguous"
                failure_detail = error
            if outcome == "ok" and len(jobs) > 1:
                try:
                    self._track_array(group)
                except Exception as error:
                    logging.getLogger(__name__).exception(
                        "Cannot register Slurm array tracking"
                    )
                    outcome = "ambiguous"
                    failure_detail = error
            if outcome == "ambiguous":
                pending_groups: list[_BatchGroup] = []
                with self.condition:
                    message = self._uncertain_message(failure_detail)
                    self._uncertain = message
                    self.backend._submission_uncertain = message  # noqa: SLF001
                    pending_groups = [*self._open.values(), *self._ready]
                    self._open.clear()
                    self._ready.clear()
                self._fail_unsubmitted(pending_groups, message)
                for job in jobs:
                    if not job.done():
                        job.fail(message, unknown=True)
            with self.condition:
                group.sending = False
                self._sending = False
                self.condition.notify_all()

    def flush(self) -> None:
        """Force buffered tasks to submit, bypassing window and throttle limits."""
        with self.condition:
            self._ensure_thread_locked()
            self._drain = True
            self.condition.notify_all()
            deadline = time.monotonic() + 10.0
            while (
                self._ready or self._open or self._sending
            ) and time.monotonic() < deadline:
                self.condition.wait(timeout=0.05)
            self._drain = False
            self.condition.notify_all()

    def close(self) -> None:
        """Drain buffered tasks, then stop the submission thread."""
        with self.condition:
            self._closing = True
            self._move_deadlines_locked(time.monotonic())
            self._open.clear()
            self.condition.notify_all()
            deadline = time.monotonic() + 10.0
            while (
                (self._ready or self._sending)
                and not self._stopped
                and time.monotonic() < deadline
            ):
                self.condition.wait(timeout=0.05)
            self.condition.notify_all()
            thread = self._thread
        if thread is not None and thread is not current_thread():
            thread.join(timeout=10.0)
            if not thread.is_alive():
                with self.condition:
                    self._stopped = True


def job_environment(export: list[str] | None) -> dict[str, str]:
    """Return the environment exported to compute nodes."""
    if export is None:
        return dict(os.environ)
    missing = [key for key in export if key not in os.environ]
    if missing:
        msg = f"Slurm export variables are not set: {', '.join(missing)}."
        raise ValueError(msg)
    return {key: os.environ[key] for key in export}


def stage_task(
    backend: SlurmBackend, task: PTask, argument: PTask
) -> tuple[
    Path,
    dict[str, Any],
    dict[str, str],
    Any,
    Callable[[TaskProgress], None] | None,
]:
    """Write the payload and bootstrap for one task before submission."""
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
    launch = plan_launch(
        backend._prepared,  # noqa: SLF001
        backend.working_directory,
        environment,
    )
    environment.update(launch.environment)
    directory = Path(mkdtemp(dir=backend.directory))
    try:
        write_invocation(
            directory,
            launch.bootstrap,
            backend.worker,
            argument,
            persistent=backend.allocation == "persistent",
        )
    except BaseException:
        remove_directory(directory)
        raise
    return directory, options, environment, launch, publish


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


def settle_group_error(jobs: list[SlurmJob], error: BaseException) -> None:
    """Settle a batch of task futures after a definite submission failure."""
    for job in jobs:
        if job.done():
            continue
        if job.requested:
            Future.cancel(job)
            job.set_running_or_notify_cancel()
        else:
            job.set_exception(error)


def _remove_array_logs(paths: Sequence[Path]) -> None:
    for path in paths:
        try:
            path.unlink()
        except FileNotFoundError:
            continue
        except OSError as error:
            logging.getLogger(__name__).warning(
                "Cannot remove Slurm array log %s: %s", path, error
            )


def _track_array_logs(jobs: Sequence[SlurmJob], paths: Sequence[Path]) -> None:
    lock = Lock()
    remaining = [len(jobs)]

    def done(_future: Future[TaskResult]) -> None:
        with lock:
            remaining[0] -= 1
            if remaining[0] > 0:
                return
            for job in jobs:
                if job.cancelled():
                    continue
                if isinstance(job.exception(timeout=0), ExecutionStateUnknownError):
                    return
            _remove_array_logs(paths)

    for job in jobs:
        job.add_done_callback(done)


def send_group(backend: SlurmBackend, jobs: Sequence[SlurmJob]) -> str:  # noqa: C901, PLR0912, PLR0915
    """Submit one ordinary job or one array job and settle its futures."""
    backend._submission_uncertain = None  # noqa: SLF001
    jobs = [job for job in jobs if not job.done()]
    if not jobs:
        return "ok"
    first = jobs[0]
    staged = first._staged  # noqa: SLF001
    if not isinstance(staged, StagedSubmission):
        msg = "Missing staged Slurm submission data."
        raise TypeError(msg)
    count = len(jobs)
    array = count > 1
    name = make_job_name(first.directory.name, staged.task_name)
    options = dict(staged.options)
    array_log_prefix: str | None = None
    if array:
        script = array_script(jobs, staged.process_command, staged.launcher)
        values = {
            "array": (
                f"1-{count}%{backend.array_concurrency}"
                if backend.array_concurrency is not None
                else f"1-{count}"
            )
        }
        array_log_prefix = f".pytask-{name}-"
        standard_output = str(backend.directory / f"{array_log_prefix}%A_%a.log")
    else:
        command = shlex.join(
            [
                *staged.launcher,
                *staged.process_command,
                str(first.directory),
            ]
        )
        script = f"#!/bin/sh\nexec {command}\n"
        values = {}
        standard_output = str(first.directory / "job.log")
    base_record = {
        "name": name,
        "task": staged.task_name,
        "state": "SUBMITTING",
        "created_at": time.time(),
    }
    if array:
        base_record["array_size"] = count
    records = []
    for index in range(1, len(jobs) + 1):
        record = dict(base_record)
        if array:
            record["array_task_id"] = index
        records.append(record)
    extra_description: dict[str, Any] = {}
    if array:
        extra_description = {
            "expand_standard_output": True,
            "script_directory": str(first.directory),
        }
    try:
        with SLURM_RPC:
            description = backend.monitor.client.JobSubmitDescription(
                name=name,
                script=script,
                working_directory=staged.working_directory,
                standard_output=standard_output,
                environment=dict(staged.environment),
                is_requeueable=False,
                **extra_description,
                **options,
                **values,
            )
            for job, record in zip(jobs, records, strict=True):
                write_record(job.directory, record)
    except BaseException as error:  # noqa: BLE001
        for job in jobs:
            remove_directory(job.directory)
        settle_group_error(jobs, error)
        return "definite"
    try:
        with SLURM_RPC:
            number = description.submit()
    except (TypeError, ValueError, SlurmSubmissionError) as error:
        for job in jobs:
            remove_directory(job.directory)
        settle_group_error(jobs, error)
        return "definite"
    except Exception as error:  # noqa: BLE001
        files = ", ".join(str(job.directory) for job in jobs)
        message = (
            f"Slurm submission could not be confirmed: {error}. "
            f"Job {name!r} may still be running. Check before retrying. "
            f"Job files: {files}"
        )
        backend._submission_uncertain = message  # noqa: SLF001
        for job in jobs:
            if not job.done():
                job.set_exception(ExecutionStateUnknownError(message))
        return "ambiguous"
    with SLURM_RPC:
        for index, (job, record) in enumerate(zip(jobs, records, strict=True), 1):
            job.number = number
            job.index = index if array else None
            job.submitted = True
            job.record = record
            job.record_state(job_id=number, state="SUBMITTED")
            job.report_state("SUBMITTED")
            backend.monitor.jobs[job.identity] = (job, backend.grace)
    if array_log_prefix is not None:
        log_paths = [
            backend.directory / f"{array_log_prefix}{job.number}_{job.index}.log"
            for job in jobs
        ]
        _track_array_logs(jobs, log_paths)
    for job in jobs:
        job._staged = None  # noqa: SLF001
        if job.requested:
            job.retry_cancel()
    return "ok"


def submit_task(backend: SlurmBackend, task: PTask, argument: PTask) -> SlurmJob:
    """Serialize before submission and dispatch through the configured mode."""
    directory, options, environment, launch, publish = stage_task(
        backend, task, argument
    )
    if backend._persistent is not None:  # noqa: SLF001
        try:
            return backend._persistent.submit(  # noqa: SLF001
                task, argument, directory, options, environment, launch, publish
            )
        except BaseException:
            remove_directory(directory)
            raise
    if backend._manager is not None:  # noqa: SLF001
        resources = tuple(
            sorted((str(key), value) for key, value in get_task_resources(task).items())
        )
        priority = tuple(
            marker.name
            for marker in getattr(task, "markers", ())
            if marker.name in ("try_first", "try_last")
        )
        key = (
            canonical(options),
            canonical(resources),
            priority,
            canonical(environment),
            launch.process_command,
            tuple(backend.launcher),
            launch.bootstrap.working_directory,
        )
        staged = StagedSubmission(
            directory=directory,
            task_name=task.name,
            options=options,
            environment=environment,
            process_command=launch.process_command,
            launcher=list(backend.launcher),
            working_directory=launch.bootstrap.working_directory,
            resources=resources,
            priority=priority,
            key=key,
        )
        job = new_job(backend, directory, publish)
        try:
            backend._manager.submit(job, staged)  # noqa: SLF001
        except BaseException:
            remove_directory(directory)
            raise
        return job
    name = make_job_name(directory.name, task.name)
    record = {
        "name": name,
        "task": task.name,
        "state": "SUBMITTING",
        "created_at": time.time(),
    }
    try:
        command = shlex.join(
            [*backend.launcher, *launch.process_command, str(directory)]
        )
    except BaseException:
        remove_directory(directory)
        raise
    with SLURM_RPC:
        try:
            description = backend.monitor.client.JobSubmitDescription(
                name=name,
                script=f"#!/bin/sh\nexec {command}\n",
                working_directory=launch.bootstrap.working_directory,
                standard_output=str(directory / "job.log"),
                environment=environment,
                is_requeueable=False,
                **options,
            )
            # If the reply is lost, the unique name is the only way to find it.
            write_record(directory, record)
        except BaseException:
            remove_directory(directory)
            raise
        try:
            number = description.submit()
        except (TypeError, ValueError, SlurmSubmissionError):
            # Submission failed before a job could be queued.
            remove_directory(directory)
            raise
        except Exception as error:
            msg = (
                f"Slurm submission could not be confirmed: {error}. "
                f"Job {name!r} may still be running. Check before retrying. "
                f"Job files: {directory}"
            )
            raise ExecutionStateUnknownError(msg) from error
    job = new_job(backend, directory, publish)
    job.number = number
    job.report_state("SUBMITTED")
    job.record = record
    job.record_state(job_id=number, state="SUBMITTED")
    with SLURM_RPC:
        backend.monitor.jobs[job.identity] = (job, backend.grace)
    return job
