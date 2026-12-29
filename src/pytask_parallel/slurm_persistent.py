"""Reuse Slurm allocations for multiple sequential tasks on shared storage."""

from __future__ import annotations

import json
import logging
import os
import shlex
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from tempfile import NamedTemporaryFile
from tempfile import mkdtemp
from threading import Lock
from threading import RLock
from time import monotonic as system_monotonic
from time import sleep as time_sleep
from time import time
from typing import TYPE_CHECKING
from typing import Any

from pytask import ExecutionStateUnknownError

from pytask_parallel import slurm as slurm_api
from pytask_parallel.slurm_cli import SlurmSubmissionError

if TYPE_CHECKING:
    from pytask import PTask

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
    path = directory / "stopped"
    try:
        raw = slurm_api._read_regular_bytes(path, "stopped marker")  # noqa: SLF001
    except ExecutionStateUnknownError as error:
        return "invalid", [], str(error)
    if raw is None:
        return "missing", [], None
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return "invalid", [], "Invalid stopped marker"
    if (
        not isinstance(data, dict)
        or not isinstance(data.get("reason"), str)
        or not data["reason"].strip()
        or type(data.get("tasks_completed")) is not int
        or data["tasks_completed"] < 0
    ):
        return "invalid", [], "Invalid stopped marker"
    errors = data.get("teardown_errors", [])
    if not isinstance(errors, list) or not all(
        isinstance(error, str) for error in errors
    ):
        return "invalid", [], "Invalid worker session teardown errors"
    return "valid", errors, None


def _worker_state(directory: Path) -> tuple[str | None, float | None]:
    path = directory / "state.json"
    try:
        raw = slurm_api._read_regular_bytes(path, "worker state")  # noqa: SLF001
    except ExecutionStateUnknownError:
        return None, None
    if raw is None:
        return None, None
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None, None
    if not isinstance(data, dict):
        return None, None
    state = data.get("state")
    heartbeat = data.get("heartbeat")
    if not isinstance(state, str):
        state = None
    if type(heartbeat) is not int and type(heartbeat) is not float:
        heartbeat = None
    return state, heartbeat


def _worker_heartbeat_fresh(directory: Path) -> bool:
    _, heartbeat = _worker_state(directory)
    return heartbeat is not None and time() - heartbeat <= _HEARTBEAT_STALE


def _worker_teardown_active(directory: Path) -> bool:
    state, heartbeat = _worker_state(directory)
    return (
        state in {"stopping", "stopped"}
        and heartbeat is not None
        and time() - heartbeat <= _HEARTBEAT_STALE
    )


class PersistentAllocationJob(slurm_api.SlurmJob):
    """Track the Slurm allocation and refresh its current task locally."""

    def __init__(
        self,
        manager: PersistentManager,
        client: slurm_api.SlurmCLI,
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
    current: slurm_api.SlurmJob | None = None
    submitted: bool = False
    closed: bool = False
    retired: bool = False
    missing_since: float | None = None
    completed_since: float | None = None
    failures: list[str] = field(default_factory=list)
    stopped_marker_error: str | None = None


class PersistentManager:
    """Submit reusable allocations and dispatch one task at a time to each."""

    def __init__(
        self,
        backend: slurm_api.SlurmBackend,
        *,
        max_tasks: int | None,
        idle_timeout: float,
        teardown_timeout: float = 10.0,
        limiter: slurm_api.SubmissionLimiter | None = None,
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
            slurm_api._canonical(options),  # noqa: SLF001
            slurm_api._canonical(resources),  # noqa: SLF001
            slurm_api._canonical(environment),  # noqa: SLF001
            process_command,
            tuple(self.backend.launcher),
            launch.bootstrap.working_directory,
            launch.bootstrap.runtime_id,
        )

    def submit(  # noqa: PLR0913, PLR0915, PLR0917
        self,
        task: PTask,
        argument: PTask,
        directory: Path,
        options: dict[str, Any],
        environment: dict[str, str],
        launch: Any,  # noqa: ANN401
        publish: Any,  # noqa: ANN401
    ) -> slurm_api.SlurmJob:
        """Assign a staged task to an idle allocation or start one."""
        del argument
        with self._submit_lock:
            with self._lock:
                if self._closing or self._uncertain is not None:
                    reason = self._uncertain or "Slurm executor is closed."
                    slurm_api._remove_directory(directory)  # noqa: SLF001
                    job = slurm_api.SlurmJob(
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
            resources = tuple(
                sorted(
                    (str(name), value)
                    for name, value in slurm_api.get_task_resources(task).items()
                )
            )
            key = self._key(
                options, resources, environment, launch.process_command, launch
            )
            allocation = self._idle_allocation(key)
            created_allocation = allocation is None
            if allocation is None:
                allocation = self._prepare_allocation(options, environment, launch, key)
            job = slurm_api.SlurmJob(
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
            task_name = slurm_api._make_job_name(directory.name, task.name)  # noqa: SLF001
            record = {
                "name": task_name,
                "task": task.name,
                "state": "QUEUED",
                "created_at": time(),
                "kind": "persistent_task",
                "allocation": allocation.name,
                "allocation_id": allocation.number,
            }
            job.record = record
            try:
                slurm_api._write_record(  # noqa: SLF001
                    directory, record, filename="task.json"
                )
            except BaseException:
                slurm_api._remove_directory(directory)  # noqa: SLF001
                if created_allocation:
                    self._discard_unused_allocation(allocation)
                raise
            if not allocation.submitted:
                self._acquire_submission_slot()
                outcome, error = self._submit_allocation(allocation)
                if outcome == "definite":
                    slurm_api._remove_directory(directory)  # noqa: SLF001
                    self._discard_unused_allocation(allocation)
                    job.set_exception(error)
                    return job
                if outcome == "ambiguous":
                    message = (
                        f"Slurm allocation submission could not be confirmed: {error}. "
                        f"Allocation {allocation.name!r} may still be running. "
                        f"Job files: {allocation.directory}"
                    )
                    with self._lock:
                        self._uncertain = message
                        allocation.closed = True
                    job.set_exception(ExecutionStateUnknownError(message))
                    return job
            try:
                self._assign(allocation, job)
            except BaseException as error:  # noqa: BLE001
                slurm_api._remove_directory(directory)  # noqa: SLF001
                job.set_exception(error)
            return job

    def _idle_allocation(self, key: tuple[Any, ...]) -> PersistentAllocation | None:
        with self._lock:
            for allocation in self._allocations:
                if (
                    allocation.closed
                    or allocation.retired
                    or not allocation.submitted
                    or allocation.key != key
                    or allocation.current is not None
                ):
                    continue
                if _stopped_state(allocation.directory)[0] != "missing":
                    continue
                return allocation
        return None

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
            slurm_api._remove_directory(directory)  # noqa: SLF001
            raise
        name = slurm_api._make_job_name(directory.name, "worker")  # noqa: SLF001
        record = {
            "name": name,
            "task": "allocation",
            "state": "SUBMITTING",
            "created_at": time(),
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
            created_at=time(),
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
            time_sleep(delay)

    def _discard_unused_allocation(self, allocation: PersistentAllocation) -> None:
        remove = False
        with self._lock:
            if allocation.current is None and not allocation.submitted:
                allocation.closed = True
                remove = True
                if allocation in self._allocations:
                    self._allocations.remove(allocation)
        if remove:
            slurm_api._remove_directory(allocation.directory)  # noqa: SLF001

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
            with slurm_api._RPC:  # noqa: SLF001
                description = self.backend.monitor.client.JobSubmitDescription(
                    name=allocation.name,
                    script=f"#!/bin/sh\nexec {command}\n",
                    working_directory=allocation.working_directory,
                    standard_output=str(allocation.directory / "job.log"),
                    environment=dict(allocation.environment),
                    is_requeueable=False,
                    **allocation.options,
                )
                slurm_api._write_record(  # noqa: SLF001
                    allocation.directory, allocation.record
                )
        except BaseException as error:  # noqa: BLE001
            return "definite", error
        try:
            with slurm_api._RPC:  # noqa: SLF001
                number = description.submit()
        except (TypeError, ValueError, SlurmSubmissionError) as error:
            return "definite", error
        except Exception as error:  # noqa: BLE001
            return "ambiguous", error
        with slurm_api._RPC:  # noqa: SLF001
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

    def _assign(
        self, allocation: PersistentAllocation, job: slurm_api.SlurmJob
    ) -> None:
        with self._lock:
            if (
                allocation.closed
                or allocation.retired
                or not allocation.submitted
                or allocation.current is not None
                or _stopped_state(allocation.directory)[0] != "missing"
            ):
                msg = "Slurm allocation is not idle."
                raise RuntimeError(msg)
            assignment = {
                "task": job.directory.name,
                "created_at": time(),
            }
            _write_json(
                allocation.directory / "inbox" / f"{job.directory.name}.json",
                assignment,
            )
            allocation.current = job
            job.number = allocation.number or 0
            job.record_state(allocation_id=allocation.number, state="QUEUED")
            job.report_state("SUBMITTED")

    def cancel_job(self, job: slurm_api.SlurmJob) -> bool:
        """Request cooperative cancellation for one task on its allocation."""
        with self._lock:
            if job.done():
                return job.cancelled()
            if not job.requested:
                job.requested = True
                job.cancel_since = slurm_api.monotonic()
                job.report_state("CANCELLING")
            try:
                _write_json(
                    job.directory / "cancel",
                    {"time": time(), "requested": True},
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
            now = slurm_api.monotonic()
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
            if state in slurm_api._FAILURES:  # noqa: SLF001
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
        job: slurm_api.SlurmJob,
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
        if (job.directory / "cancelled").exists() and job.requested:
            job.record_state(state="CANCELLED")
            job.update("CANCELLED", self.backend.grace)
            job.observe(None)
            allocation.current = None
            return
        if (job.directory / "running").exists() and not job.persistent_running:
            job.persistent_running = True
            job.observe("RUNNING")
            job.report_state("RUNNING")
            job.record_state(state="RUNNING")
        if (
            job.requested
            and job.cancel_since is not None
            and slurm_api.monotonic() - job.cancel_since >= self.backend.grace
        ):
            reason = "cancellation was not confirmed"
            if job.cancel_error:
                reason += f" ({job.cancel_error})"
            self._fail_task(allocation, job, reason, unknown=True)
            allocation.retired = True

    def _fail_task(
        self,
        allocation: PersistentAllocation,
        job: slurm_api.SlurmJob,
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
            with slurm_api._RPC:  # noqa: SLF001
                current = self.backend.monitor.jobs.get(job.identity)
                if current is not None and current[0] is job:
                    del self.backend.monitor.jobs[job.identity]
        if clean:
            slurm_api._remove_directory(allocation.directory)  # noqa: SLF001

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
                        {"time": time(), "requested": True},
                    )
                except OSError:
                    logging.getLogger(__name__).warning(
                        "Cannot write stop marker for Slurm allocation %s",
                        allocation.directory,
                    )
            deadline = system_monotonic() + self.teardown_timeout
            while system_monotonic() < deadline:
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
                time_sleep(min(0.02, max(0.0, deadline - system_monotonic())))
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
                    with slurm_api._RPC:  # noqa: SLF001
                        current = self.backend.monitor.jobs.get(job.identity)
                        if current is not None and current[0] is job:
                            del self.backend.monitor.jobs[job.identity]
                allocation.closed = True
                return
            if job is not None:
                with slurm_api._RPC:  # noqa: SLF001
                    try:
                        job.requested = True
                        if job.cancel_since is None:
                            job.cancel_since = slurm_api.monotonic()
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
