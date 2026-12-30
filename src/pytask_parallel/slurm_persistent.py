"""Reuse Slurm allocations for multiple sequential tasks on shared storage."""

from __future__ import annotations

import json
import logging
import os
import shlex
import time
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from tempfile import NamedTemporaryFile
from tempfile import mkdtemp
from threading import Lock
from threading import RLock
from typing import TYPE_CHECKING
from typing import Any

from pytask import ExecutionStateUnknownError
from pytask import get_task_resources

from pytask_parallel import slurm_cli
from pytask_parallel.slurm_cli import SlurmSubmissionError
from pytask_parallel.slurm_cli import make_job_name
from pytask_parallel.slurm_monitor import SlurmJob
from pytask_parallel.slurm_recovery import FAILED_STATES
from pytask_parallel.slurm_recovery import read_regular_bytes
from pytask_parallel.slurm_recovery import remove_directory
from pytask_parallel.slurm_recovery import stopped_state
from pytask_parallel.slurm_recovery import write_record
from pytask_parallel.slurm_submission import SubmissionLimiter
from pytask_parallel.slurm_submission import canonical

if TYPE_CHECKING:
    from pytask import PTask

    from pytask_parallel.slurm_backend import SlurmBackend
    from pytask_parallel.slurm_cli import SlurmCLI
    from pytask_parallel.workers.bootstrap import WorkerBootstrap

_HEARTBEAT_STALE = 5.0


def _atomic_write(path: Path, data: bytes) -> None:
    temp_path = None
    try:
        with NamedTemporaryFile(
            mode="wb",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temp_path = Path(temporary.name)
            temporary.write(data)
            temporary.flush()
            os.fsync(temporary.fileno())
        temp_path.chmod(0o600)
        temp_path.replace(path)
    except BaseException:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise


def _write_json(path: Path, value: object) -> None:
    _atomic_write(path, json.dumps(value).encode("utf-8"))


def _stopped_state(directory: Path) -> tuple[str, list[str], str | None]:
    """Classify the stopped marker as missing, valid or invalid."""
    return stopped_state(directory)


def _worker_state_data(
    directory: Path,
) -> tuple[str | None, float | None, int | None]:
    path = directory / "state.json"
    try:
        raw = read_regular_bytes(path, "worker state")
    except ExecutionStateUnknownError:
        return None, None, None
    if raw is None:
        return None, None, None
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None, None, None
    if not isinstance(data, dict):
        return None, None, None
    state = data.get("state")
    heartbeat = data.get("heartbeat")
    completed = data.get("tasks_completed")
    if not isinstance(state, str):
        state = None
    if type(heartbeat) is not int and type(heartbeat) is not float:
        heartbeat = None
    if type(completed) is not int or completed < 0:
        completed = None
    return state, heartbeat, completed


def _worker_state(directory: Path) -> tuple[str | None, float | None]:
    state, heartbeat, _completed = _worker_state_data(directory)
    return state, heartbeat


def _worker_heartbeat_fresh(directory: Path) -> bool:
    _, heartbeat, _completed = _worker_state_data(directory)
    return heartbeat is not None and time.time() - heartbeat <= _HEARTBEAT_STALE


def _worker_teardown_active(directory: Path) -> bool:
    state, heartbeat, _completed = _worker_state_data(directory)
    return (
        state in {"stopping", "stopped"}
        and heartbeat is not None
        and time.time() - heartbeat <= _HEARTBEAT_STALE
    )


class PersistentAllocationJob(SlurmJob):
    """Track the Slurm allocation and refresh its current task locally."""

    def __init__(
        self,
        manager: PersistentManager,
        client: SlurmCLI,
        number: int,
        allocation: PersistentAllocation,
    ) -> None:
        super().__init__(client, number, allocation.directory)
        self.manager = manager
        self.allocation = allocation
        self.closed = False

    def report_state(self, state: str, reason: str | None = None) -> None:
        """Allocations are not tasks and publish no task progress."""

    def done(self) -> bool:
        """Stop monitoring once the allocation has been closed locally."""
        return self.closed or super().done()

    def update(self, state: str | None, grace: float) -> None:
        """Refresh task files and react to the allocation controller state."""
        self.manager.update_allocation(self, state, grace)

    def _read_result_locked(self) -> bool:
        return False

    def try_result(self) -> bool:
        """Allocation results are per-task files, never allocation results."""
        return False

    def fail(self, reason: str, *, unknown: bool = False) -> None:
        """Fail the assigned task and preserve allocation diagnostics."""
        self.manager.fail_allocation(self, reason, unknown=unknown)


@dataclass
class PersistentAllocation:
    """One persistent Slurm worker allocation and its current task slot."""

    name: str
    directory: Path
    key: tuple[Any, ...]
    options: dict[str, Any]
    environment: dict[str, str]
    process_command: tuple[str, ...]
    launcher: list[str]
    bootstrap: WorkerBootstrap
    working_directory: str
    record: dict[str, Any]
    created_at: float
    number: int | None = None
    job: PersistentAllocationJob | None = None
    current: SlurmJob | None = None
    submitted: bool = False
    closed: bool = False
    retired: bool = False
    missing_since: float | None = None
    completed_since: float | None = None
    failures: list[str] = field(default_factory=list)
    stopped_marker_error: str | None = None
    retirement_error: str | None = None


class PersistentManager:
    """Submit reusable allocations and dispatch one task at a time to each."""

    def __init__(
        self,
        backend: SlurmBackend,
        *,
        max_tasks: int | None,
        idle_timeout: float,
        teardown_timeout: float = 10.0,
        limiter: SubmissionLimiter | None = None,
    ) -> None:
        self.backend = backend
        self.max_tasks = max_tasks
        self.idle_timeout = idle_timeout
        self.teardown_timeout = teardown_timeout
        self._limiter = limiter
        self._lock = RLock()
        self._allocations: list[PersistentAllocation] = []
        self._submit_lock = Lock()
        self._closing = False
        self._uncertain: str | None = None

    def _key(
        self,
        options: dict[str, Any],
        resources: tuple[tuple[str, Any], ...],
        environment: dict[str, str],
        process_command: tuple[str, ...],
        launch: Any,  # noqa: ANN401
    ) -> tuple[Any, ...]:
        return (
            canonical(options),
            canonical(resources),
            canonical(environment),
            process_command,
            tuple(self.backend.launcher),
            launch.bootstrap.working_directory,
            launch.bootstrap.runtime_id,
        )

    def _rejected_job(
        self,
        directory: Path,
        publish: Any,  # noqa: ANN401
        reason: str,
    ) -> SlurmJob:
        remove_directory(directory)
        job = SlurmJob(
            self.backend.monitor.client,
            0,
            directory,
            record_filename="task.json",
        )
        job.publish = publish
        job.batcher = self
        job.submitted = False
        job.set_exception(ExecutionStateUnknownError(reason))
        return job

    def _create_task_job(
        self,
        allocation: PersistentAllocation,
        task: PTask,
        directory: Path,
        publish: Any,  # noqa: ANN401
    ) -> SlurmJob:
        job = SlurmJob(
            self.backend.monitor.client,
            0,
            directory,
            record_filename="task.json",
        )
        job.publish = publish
        job.running_ids = self.backend.running_ids
        job.notify_capacity_changed = self.backend.notify_capacity_changed
        job.accounting = self.backend.accounting
        job.batcher = self
        job.submitted = False
        task_name = make_job_name(directory.name, task.name)
        record = {
            "name": task_name,
            "task": task.name,
            "state": "QUEUED",
            "created_at": time.time(),
            "kind": "persistent_task",
            "allocation": allocation.name,
            "allocation_id": allocation.number,
        }
        job.record = record
        write_record(directory, record, filename="task.json")
        return job

    def _try_submit_idle_locked(
        self,
        task: PTask,
        directory: Path,
        publish: Any,  # noqa: ANN401
        key: tuple[Any, ...],
    ) -> SlurmJob | None:
        if self._closing or self._uncertain is not None:
            reason = self._uncertain or "Slurm executor is closed."
            return self._rejected_job(directory, publish, reason)
        allocation = self._idle_allocation_locked(key)
        if allocation is None:
            return None
        job = self._create_task_job(allocation, task, directory, publish)
        try:
            self._assign(allocation, job)
        except BaseException as error:  # noqa: BLE001
            remove_directory(directory)
            job.set_exception(error)
        return job

    def _submit_new_allocation(  # noqa: PLR0913, PLR0917
        self,
        task: PTask,
        directory: Path,
        options: dict[str, Any],
        environment: dict[str, str],
        launch: Any,  # noqa: ANN401
        key: tuple[Any, ...],
        publish: Any,  # noqa: ANN401
    ) -> SlurmJob:
        allocation = None
        created_allocation = False
        try:
            allocation = self._prepare_allocation(options, environment, launch, key)
            created_allocation = True
            job = self._create_task_job(allocation, task, directory, publish)
            outcome, error = self._submit_allocation(allocation)
            if outcome == "definite":
                remove_directory(directory)
                self._discard_unused_allocation(allocation)
                job.set_exception(error)
                return job
            if outcome == "ambiguous":
                message = (
                    "Slurm allocation submission could not be confirmed: "
                    f"{error}. Allocation {allocation.name!r} may still be "
                    f"running. Job files: {allocation.directory}"
                )
                with self._lock:
                    self._uncertain = message
                    allocation.closed = True
                job.set_exception(ExecutionStateUnknownError(message))
                return job
            try:
                self._assign(allocation, job)
            except BaseException as error:  # noqa: BLE001
                remove_directory(directory)
                job.set_exception(error)
                return job
            else:
                return job
        except BaseException:
            remove_directory(directory)
            if created_allocation and allocation is not None:
                self._discard_unused_allocation(allocation)
            raise

    def submit(  # noqa: PLR0913, PLR0917
        self,
        task: PTask,
        argument: PTask,
        directory: Path,
        options: dict[str, Any],
        environment: dict[str, str],
        launch: Any,  # noqa: ANN401
        publish: Any,  # noqa: ANN401
    ) -> SlurmJob:
        """Assign a staged task to an idle allocation or start one."""
        del argument
        resources = tuple(
            sorted(
                (str(name), value) for name, value in get_task_resources(task).items()
            )
        )
        key = self._key(options, resources, environment, launch.process_command, launch)
        limiter = self._limiter
        try:
            while True:
                with self._lock:
                    job = self._try_submit_idle_locked(task, directory, publish, key)
                if job is not None:
                    return job
                wait = 0.0
                with self._submit_lock:
                    with self._lock:
                        job = self._try_submit_idle_locked(
                            task, directory, publish, key
                        )
                    if job is not None:
                        return job
                    if limiter is not None:
                        delay = limiter.delay()
                        if delay > 0:
                            wait = delay
                        else:
                            limiter.record()
                            return self._submit_new_allocation(
                                task,
                                directory,
                                options,
                                environment,
                                launch,
                                key,
                                publish,
                            )
                    else:
                        return self._submit_new_allocation(
                            task,
                            directory,
                            options,
                            environment,
                            launch,
                            key,
                            publish,
                        )
                time.sleep(wait)
        except BaseException:
            remove_directory(directory)
            raise

    def _can_reuse_allocation(
        self, allocation: PersistentAllocation, *, key: tuple[Any, ...] | None = None
    ) -> bool:
        if (
            allocation.closed
            or allocation.retired
            or not allocation.submitted
            or allocation.current is not None
            or (key is not None and allocation.key != key)
        ):
            return False
        if _stopped_state(allocation.directory)[0] != "missing":
            return False
        state, _heartbeat, completed = _worker_state_data(allocation.directory)
        if state in {"stopping", "stopped"}:
            return False
        return not (
            self.max_tasks is not None
            and completed is not None
            and completed >= self.max_tasks
        )

    def _idle_allocation_locked(
        self, key: tuple[Any, ...]
    ) -> PersistentAllocation | None:
        for allocation in self._allocations:
            if self._can_reuse_allocation(allocation, key=key):
                return allocation
        return None

    def _idle_allocation(self, key: tuple[Any, ...]) -> PersistentAllocation | None:
        with self._lock:
            return self._idle_allocation_locked(key)

    def _prepare_allocation(
        self,
        options: dict[str, Any],
        environment: dict[str, str],
        launch: Any,  # noqa: ANN401
        key: tuple[Any, ...],
    ) -> PersistentAllocation:
        directory = Path(mkdtemp(dir=self.backend.directory))
        try:
            (directory / "inbox").mkdir(mode=0o700)
            (directory / "claimed").mkdir(mode=0o700)
            launch.bootstrap.write(directory)
            _write_json(
                directory / "worker.json",
                {
                    "max_tasks": self.max_tasks,
                    "idle_timeout": self.idle_timeout,
                },
            )
        except BaseException:
            remove_directory(directory)
            raise
        name = make_job_name(directory.name, "worker")
        record = {
            "name": name,
            "task": "allocation",
            "state": "SUBMITTING",
            "created_at": time.time(),
            "kind": "allocation",
        }
        allocation = PersistentAllocation(
            name=name,
            directory=directory,
            key=key,
            options=dict(options),
            environment=dict(environment),
            process_command=launch.process_command,
            launcher=list(self.backend.launcher),
            bootstrap=launch.bootstrap,
            working_directory=launch.bootstrap.working_directory,
            record=record,
            created_at=time.time(),
        )
        with self._lock:
            self._allocations.append(allocation)
        return allocation

    def _acquire_submission_slot(self) -> None:
        limiter = self._limiter
        if limiter is None:
            return
        while True:
            delay = limiter.delay()
            if delay <= 0:
                limiter.record()
                return
            time.sleep(delay)

    def _discard_unused_allocation(self, allocation: PersistentAllocation) -> None:
        remove = False
        with self._lock:
            if allocation.current is None and not allocation.submitted:
                allocation.closed = True
                remove = True
                if allocation in self._allocations:
                    self._allocations.remove(allocation)
        if remove:
            remove_directory(allocation.directory)

    def _submit_allocation(
        self, allocation: PersistentAllocation
    ) -> tuple[str, BaseException | None]:
        process_command = [
            *allocation.process_command[:-2],
            "-m",
            "pytask_parallel.workers.persistent",
        ]
        command = shlex.join(
            [
                *allocation.launcher,
                *process_command,
                str(allocation.directory),
                str(self.backend.directory),
            ]
        )
        try:
            with slurm_cli.SLURM_RPC:
                description = self.backend.monitor.client.JobSubmitDescription(
                    name=allocation.name,
                    script=f"#!/bin/sh\nexec {command}\n",
                    working_directory=allocation.working_directory,
                    standard_output=str(allocation.directory / "job.log"),
                    environment=dict(allocation.environment),
                    is_requeueable=False,
                    **allocation.options,
                )
                write_record(allocation.directory, allocation.record)
        except BaseException as error:  # noqa: BLE001
            return "definite", error
        try:
            with slurm_cli.SLURM_RPC:
                number = description.submit()
        except (TypeError, ValueError, SlurmSubmissionError) as error:
            return "definite", error
        except Exception as error:  # noqa: BLE001
            return "ambiguous", error
        with slurm_cli.SLURM_RPC:
            allocation.number = number
            allocation.record = {**allocation.record, "job_id": number}
            job = PersistentAllocationJob(
                self, self.backend.monitor.client, number, allocation
            )
            job.record = allocation.record
            job.accounting = self.backend.accounting
            job.record_state(job_id=number, state="SUBMITTED")
            allocation.job = job
            allocation.submitted = True
            self.backend.monitor.jobs[job.identity] = (job, self.backend.grace)
        return "ok", None

    def _assign(self, allocation: PersistentAllocation, job: SlurmJob) -> None:
        with self._lock:
            if not self._can_reuse_allocation(allocation):
                msg = "Slurm allocation is not idle."
                raise RuntimeError(msg)
            assignment = {
                "task": job.directory.name,
                "created_at": time.time(),
            }
            assignment_name = f"{job.directory.name}.json"
            inbox_path = allocation.directory / "inbox" / assignment_name
            _write_json(inbox_path, assignment)
            try:
                job.number = allocation.number or 0
                job.record_state(allocation_id=allocation.number, state="QUEUED")
                try:
                    job.report_state("SUBMITTED")
                except Exception:
                    logging.getLogger(__name__).warning(
                        "Cannot publish progress for persistent task %s",
                        job.number,
                        exc_info=True,
                    )
            except BaseException:
                try:
                    inbox_path.unlink()
                except OSError:
                    # The worker may already have claimed the handoff. Preserve
                    # the assignment and payload as an ambiguous but live task.
                    allocation.current = job
                    logging.getLogger(__name__).warning(
                        "Persistent task %s assignment could not be rolled back "
                        "after bookkeeping failure",
                        job.number,
                        exc_info=True,
                    )
                    return
                allocation.current = None
                raise
            allocation.current = job

    def cancel_job(self, job: SlurmJob) -> bool:
        """Request cooperative cancellation for one task on its allocation."""
        with self._lock:
            if job.done():
                return job.cancelled()
            if not job.requested:
                job.requested = True
                job.cancel_since = time.monotonic()
                job.report_state("CANCELLING")
            try:
                _write_json(
                    job.directory / "cancel",
                    {"time": time.time(), "requested": True},
                )
            except OSError as error:
                job.cancel_error = str(error)
            job.record_state(state="CANCELLING")
        return job.cancelled()

    def update_allocation(  # noqa: C901, PLR0912
        self,
        allocation_job: PersistentAllocationJob,
        state: str | None,
        grace: float,
    ) -> None:
        """Refresh local task files and settle the allocation lifecycle."""
        allocation = allocation_job.allocation
        with self._lock:
            if allocation.closed:
                return
            current = allocation.current
            if current is not None:
                self._refresh_task(allocation, current)
                current = allocation.current
            now = time.monotonic()
            stopped_status, teardown_errors, stopped_diagnostic = _stopped_state(
                allocation.directory
            )
            if (
                stopped_status == "invalid"
                and allocation.stopped_marker_error != stopped_diagnostic
            ):
                allocation.stopped_marker_error = stopped_diagnostic
                logging.getLogger(__name__).warning(
                    "Ignoring invalid stopped marker for Slurm allocation %s: %s",
                    allocation.number or allocation.name,
                    stopped_diagnostic,
                )
            stopped_valid = stopped_status == "valid"
            if state in FAILED_STATES:
                if current is not None:
                    if state == "CANCELLED":
                        if current.requested:
                            current.record_state(state="CANCELLED")
                            current.update("CANCELLED", grace)
                        else:
                            self._fail_task(
                                allocation,
                                current,
                                f"Slurm allocation {allocation.number} "
                                "was cancelled externally",
                                unknown=True,
                            )
                    else:
                        self._fail_task(
                            allocation,
                            current,
                            f"Slurm allocation {allocation.number} {state}",
                            unknown=False,
                        )
                self._close_allocation(
                    allocation,
                    clean=False,
                    record_state=state,
                )
                return
            terminal = (
                state == "COMPLETED"
                or (state is None and allocation_job.completed)
                or stopped_valid
            )
            if terminal:
                if state == "COMPLETED" or stopped_valid:
                    allocation_job.completed = True
                if allocation.completed_since is None:
                    allocation.completed_since = now
                if current is not None:
                    if now - allocation.completed_since < grace:
                        return
                    reason = (
                        f"Slurm allocation {allocation.number} "
                        "COMPLETED without a result"
                        if state == "COMPLETED"
                        else "Slurm worker stopped without a result"
                    )
                    self._fail_task(allocation, current, reason, unknown=False)
                self._close_stopped_allocation(
                    allocation,
                    teardown_errors,
                    stopped_status,
                    stopped_diagnostic,
                )
                return
            if state is None:
                if allocation_job.missing_since is None:
                    allocation_job.missing_since = now
                if now - allocation_job.missing_since >= grace:
                    if current is not None:
                        self._fail_task(
                            allocation,
                            current,
                            "Slurm allocation disappeared from controller",
                            unknown=True,
                        )
                    self._close_allocation(
                        allocation,
                        clean=False,
                        record_state="UNKNOWN",
                        error="allocation missing from controller",
                    )
                return
            allocation_job.missing_since = None

    def _close_stopped_allocation(
        self,
        allocation: PersistentAllocation,
        teardown_errors: list[str],
        stopped_status: str,
        stopped_diagnostic: str | None,
    ) -> None:
        if stopped_status == "valid":
            if teardown_errors:
                logging.getLogger(__name__).warning(
                    "Slurm allocation %s worker session teardown failed: %s",
                    allocation.number,
                    "; ".join(teardown_errors),
                )
            self._close_allocation(
                allocation,
                clean=not teardown_errors,
                record_state="COMPLETED",
                error="worker session teardown failed" if teardown_errors else None,
            )
            return
        error = (
            "missing valid stopped marker"
            if stopped_status == "missing"
            else f"invalid stopped marker: {stopped_diagnostic}"
        )
        logging.getLogger(__name__).warning(
            "Preserving Slurm allocation %s diagnostics: %s",
            allocation.number or allocation.name,
            error,
        )
        self._close_allocation(
            allocation,
            clean=False,
            record_state="COMPLETED",
            error=error,
        )

    def _refresh_task(
        self,
        allocation: PersistentAllocation,
        job: SlurmJob,
    ) -> None:
        try:
            if job._read_result_locked():  # noqa: SLF001
                job.observe(None)
                allocation.current = None
                return
        except Exception as error:  # noqa: BLE001
            self._fail_task(
                allocation,
                job,
                f"cannot read result ({error})",
                unknown=not job.completed,
            )
            return
        cancelled_marker = job.directory / "cancelled"
        cancel_marker = job.directory / "cancel"
        if cancelled_marker.exists() and (job.requested or cancel_marker.exists()):
            job.requested = True
            if job.cancel_since is None:
                job.cancel_since = time.monotonic()
            job.record_state(state="CANCELLED")
            job.update("CANCELLED", self.backend.grace)
            job.observe(None)
            allocation.current = None
            remove_directory(job.directory)
            return
        if (job.directory / "running").exists() and not job.persistent_running:
            job.persistent_running = True
            job.observe("RUNNING")
            job.report_state("RUNNING")
            job.record_state(state="RUNNING")
        if (
            job.requested
            and job.cancel_since is not None
            and time.monotonic() - job.cancel_since >= self.backend.grace
        ):
            reason = "cancellation was not confirmed"
            if job.cancel_error:
                reason += f" ({job.cancel_error})"
            self._fail_task(allocation, job, reason, unknown=True)
            allocation.retired = True
            allocation.retirement_error = (
                "Slurm allocation retired after unconfirmed task cancellation: "
                f"{reason}"
            )
            if allocation.job is not None:
                allocation.job.record_state(error=allocation.retirement_error)

    def _fail_task(
        self,
        allocation: PersistentAllocation,
        job: SlurmJob,
        reason: str,
        *,
        unknown: bool,
    ) -> None:
        allocation.current = None
        job.observe(None)
        if not job.done():
            job.fail(reason, unknown=unknown)

    def _close_allocation(
        self,
        allocation: PersistentAllocation,
        *,
        clean: bool,
        record_state: str | None = None,
        error: str | None = None,
    ) -> None:
        allocation.closed = True
        if allocation.retired:
            clean = False
            retirement = allocation.retirement_error or (
                "Slurm allocation retired after unconfirmed task cancellation"
            )
            error = f"{retirement}; {error}" if error else retirement
        job = allocation.job
        if job is not None:
            if record_state is not None:
                fields: dict[str, object] = {"state": record_state}
                if error is not None:
                    fields["error"] = error
                job.record_state(**fields)
            elif error is not None:
                job.record_state(error=error)
            job.closed = True
            with slurm_cli.SLURM_RPC:
                current = self.backend.monitor.jobs.get(job.identity)
                if current is not None and current[0] is job:
                    del self.backend.monitor.jobs[job.identity]
        if clean:
            remove_directory(allocation.directory)

    def fail_allocation(
        self,
        allocation_job: PersistentAllocationJob,
        reason: str,
        *,
        unknown: bool = False,
    ) -> None:
        """Fail an allocation and its current task while preserving diagnostics."""
        allocation = allocation_job.allocation
        with self._lock:
            if allocation.closed:
                return
            if allocation.current is not None:
                self._fail_task(allocation, allocation.current, reason, unknown=unknown)
            allocation.failures.append(reason)
            allocation_job.record_state(error=reason)
            self._close_allocation(allocation, clean=False)

    def flush(self) -> None:
        """Assign persistent tasks immediately; nothing is buffered."""

    def close(self) -> None:
        """Stop persistent allocations after the executor has drained tasks."""
        with self._submit_lock:
            with self._lock:
                if self._closing:
                    return
                self._closing = True
                allocations = [item for item in self._allocations if not item.closed]
            for allocation in allocations:
                try:
                    _write_json(
                        allocation.directory / "stop",
                        {"time": time.time(), "requested": True},
                    )
                except OSError:
                    logging.getLogger(__name__).warning(
                        "Cannot write stop marker for Slurm allocation %s",
                        allocation.directory,
                    )
            deadline = time.monotonic() + self.teardown_timeout
            while time.monotonic() < deadline:
                if all(
                    allocation.job is None
                    or _stopped_state(allocation.directory)[0] == "valid"
                    or not (
                        _worker_teardown_active(allocation.directory)
                        or _worker_heartbeat_fresh(allocation.directory)
                    )
                    for allocation in allocations
                ):
                    break
                time.sleep(min(0.02, max(0.0, deadline - time.monotonic())))
            for allocation in allocations:
                self._close_after_shutdown(allocation)
            with self._lock:
                self._allocations.clear()

    def _close_after_shutdown(  # noqa: C901
        self, allocation: PersistentAllocation
    ) -> None:
        stopped_status, teardown_errors, stopped_diagnostic = _stopped_state(
            allocation.directory
        )
        with self._lock:
            if allocation.closed:
                return
            had_task = allocation.current is not None
            if allocation.current is not None:
                self._fail_task(
                    allocation,
                    allocation.current,
                    "Slurm allocation closed before task finished",
                    unknown=True,
                )
            if stopped_status == "valid" and not had_task:
                self._close_stopped_allocation(
                    allocation, teardown_errors, stopped_status, stopped_diagnostic
                )
                return
            job = allocation.job
            if _worker_teardown_active(allocation.directory) or _worker_heartbeat_fresh(
                allocation.directory
            ):
                logging.getLogger(__name__).warning(
                    "Leaving Slurm allocation %s running to finish worker teardown.",
                    allocation.number or allocation.name,
                )
                if job is not None:
                    job.closed = True
                    with slurm_cli.SLURM_RPC:
                        current = self.backend.monitor.jobs.get(job.identity)
                        if current is not None and current[0] is job:
                            del self.backend.monitor.jobs[job.identity]
                allocation.closed = True
                return
            if job is not None:
                with slurm_cli.SLURM_RPC:
                    try:
                        job.requested = True
                        if job.cancel_since is None:
                            job.cancel_since = time.monotonic()
                        job._attempt_cancel()  # noqa: SLF001
                    except Exception as error:  # noqa: BLE001
                        logging.getLogger(__name__).warning(
                            "Cannot cancel Slurm allocation %s during shutdown: %s",
                            job.number,
                            error,
                        )
                    job.closed = True
                    current = self.backend.monitor.jobs.get(job.identity)
                    if current is not None and current[0] is job:
                        del self.backend.monitor.jobs[job.identity]
            allocation.closed = True
