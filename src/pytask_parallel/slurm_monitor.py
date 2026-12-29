"""Track Slurm job futures and share controller polling across routes."""

from __future__ import annotations

import logging
import os
import stat
import time
from concurrent.futures import Future
from threading import Event
from threading import RLock
from threading import Thread
from threading import current_thread
from typing import TYPE_CHECKING
from typing import Any

import cloudpickle
from pytask import ExecutionStateUnknownError
from pytask import TaskExecutionStatus
from pytask import TaskProgress
from pytask import TaskResult

from pytask_parallel import slurm_cli
from pytask_parallel.slurm_arrays import find_array_row
from pytask_parallel.slurm_arrays import find_array_state
from pytask_parallel.slurm_cli import SLURM_RPC
from pytask_parallel.slurm_cli import same_job_name
from pytask_parallel.slurm_recovery import FAILED_STATES
from pytask_parallel.slurm_recovery import TERMINAL_STATES
from pytask_parallel.slurm_recovery import PriorJob
from pytask_parallel.slurm_recovery import history
from pytask_parallel.slurm_recovery import history_array
from pytask_parallel.slurm_recovery import remove_directory
from pytask_parallel.slurm_recovery import write_record

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from pytask_parallel.slurm_cli import SlurmCLI


_PROGRESS = {
    "SUBMITTED": TaskExecutionStatus.SUBMITTED,
    "PENDING": TaskExecutionStatus.QUEUED,
    "RUNNING": TaskExecutionStatus.RUNNING,
    "COMPLETED": TaskExecutionStatus.RETRIEVING,
}
_MAX_STATUS_INTERVAL = 180.0
_StatusObservation = tuple[
    dict[int | str, str | None],
    dict[int | str, str | None],
    dict[int | str, Exception],
]


class SlurmJob(Future[TaskResult]):
    """Request cancellation immediately, keeping capacity until Slurm confirms."""

    def __init__(
        self,
        client: SlurmCLI,
        number: int,
        directory: Path,
        *,
        index: int | None = None,
        record_filename: str = "job.json",
    ) -> None:
        super().__init__()
        self._lock = RLock()
        self.client = client
        self.accounting = False
        self.running_ids: set[int | str] | None = None
        self.notify_capacity_changed: Callable[[], None] | None = None
        self.record: dict[str, Any] = {}
        self.publish: Callable[[TaskProgress], None] | None = None
        self.requested = False
        self.cancel_sent = False
        self.cancel_blocked = False
        self.cancel_since: float | None = None
        self.cancel_error: str | None = None
        self.completed = False
        self.outage_since: float | None = None
        self.number = number
        self.index = index
        self.directory = directory
        self.record_filename = record_filename
        self.missing_since: float | None = None
        self.batcher: Any = None
        self.submitted = True
        self._staged: Any = None
        self._batch_group: Any = None
        self.persistent_running = False

    def progress_identity(self) -> str:
        """Identify the Slurm job or array element in progress reports."""
        if self.index is not None:
            return f"{self.number}_{self.index}"
        return str(self.number)

    def report_state(self, state: str, reason: str | None = None) -> None:
        """Publish the latest observation without querying the controller."""
        with self._lock:
            if self.publish is None or state in FAILED_STATES:
                return
            status = _PROGRESS.get(state, TaskExecutionStatus.PENDING)
            if self.requested and state != "COMPLETED":
                status = TaskExecutionStatus.CANCELLING
            elif state not in _PROGRESS:
                reason = state
            self.publish(TaskProgress(status, self.progress_identity(), reason))

    def record_state(self, **fields: object) -> None:
        """Publish changes without depending on the diagnostic file for scheduling."""
        with self._lock:
            if not self.record or all(
                self.record.get(k) == v for k, v in fields.items()
            ):
                return
            updated = {**self.record, **fields}
            self.record = updated
            try:
                write_record(self.directory, updated, filename=self.record_filename)
            except Exception as error:  # noqa: BLE001
                logging.getLogger(__name__).warning(
                    "Cannot record Slurm job %s for %s: %s",
                    self.number,
                    updated.get("task", "<unknown>"),
                    error,
                )

    def cancel(self) -> bool:
        """Request cancellation and let the monitor retry until confirmed."""
        if self.done() or self.completed:
            return self.cancelled()
        batcher = self.batcher
        if batcher is not None and not self.submitted:
            return batcher.cancel_job(self)
        with SLURM_RPC, self._lock:
            if self.done() or self.completed:
                return self.cancelled()
            if not self.requested:
                self.requested = True
                self.cancel_since = time.monotonic()
                self.report_state("CANCELLING")
            self._attempt_cancel()
        return self.cancelled()

    def _attempt_cancel(self) -> None:
        """Try one cancellation RPC while the caller holds the RPC lock."""
        with self._lock:
            if (
                self.cancel_sent
                or self.cancel_blocked
                or not self.requested
                or self.done()
                or self.completed
            ):
                return
            # A long outage can outlive a controller record and its numeric ID.
            expected = self.record.get("name")
            try:
                if expected:
                    if self.index is not None:
                        rows = self.client.Jobs.load(ids=[self.number])
                        current = find_array_row(rows, self.number, self.index)
                    else:
                        current = self.client.Job.load(self.number)
                    if current is None:
                        self.cancel_error = "job record not found"
                        return
                    if not same_job_name(expected, getattr(current, "name", None)):
                        self.cancel_blocked = True
                        self.cancel_error = f"job no longer matches {expected!r}"
                        return
                    state = getattr(current, "state", None)
                    if state in TERMINAL_STATES:
                        self.cancel_blocked = True
                        self.cancel_error = f"job is already {state}"
                        return
                target: int | str = (
                    f"{self.number}_{self.index}"
                    if self.index is not None
                    else self.number
                )
                self.client.Job(target).cancel()
            except Exception as error:  # noqa: BLE001
                self.cancel_error = str(error)
                return
            self.cancel_sent = True
            self.cancel_error = None

    def _fail_if_cancel_unconfirmed(self, grace: float) -> bool:
        if (
            not self.requested
            or self.cancel_since is None
            or time.monotonic() - self.cancel_since < grace
        ):
            return False
        reason = "cancellation was not confirmed"
        if self.cancel_error is not None:
            reason += f" ({self.cancel_error})"
        self.fail(reason, unknown=True)
        return True

    def retry_cancel(self) -> None:
        """Attempt a pending cancellation with its own RPC lock section."""
        with SLURM_RPC, self._lock:
            self._attempt_cancel()

    def cancel_snapshot_request(self) -> tuple[int, str | None, int | None] | None:
        """Return lookup fields while cancellation still needs confirmation."""
        with self._lock:
            if (
                self.cancel_sent
                or self.cancel_blocked
                or not self.requested
                or self.done()
                or self.completed
            ):
                return None
            return self.number, self.record.get("name"), self.index

    def cancel_snapshot_ready(
        self,
        number: int,
        expected: str | None,
        row: object | None,
        error: Exception | None,
    ) -> bool:
        """Validate one batched controller row before issuing scancel."""
        del number
        with self._lock:
            if (
                self.cancel_sent
                or self.cancel_blocked
                or not self.requested
                or self.done()
                or self.completed
            ):
                return False
            if error is not None:
                self.cancel_error = str(error)
                return False
            if row is None:
                self.cancel_error = "job record not found"
                return False
            if expected and not same_job_name(expected, getattr(row, "name", None)):
                self.cancel_blocked = True
                self.cancel_error = f"job no longer matches {expected!r}"
                return False
            state = getattr(row, "state", None)
            if state in TERMINAL_STATES:
                self.cancel_blocked = True
                self.cancel_error = f"job is already {state}"
                return False
            return True

    def cancel_snapshot_mark(self, error: Exception | None = None) -> None:
        """Record the outcome of one batched scancel call."""
        with self._lock:
            if error is None:
                self.cancel_sent = True
                self.cancel_error = None
            else:
                self.cancel_error = str(error)

    def is_completed(self) -> bool:
        """Report whether the controller reported completion."""
        with self._lock:
            return self.completed

    def needs_status_refresh(self) -> bool:
        """Keep cancellation confirmation independent of the status cache."""
        with self._lock:
            return self.requested and not self.completed and not self.done()

    def metadata(self) -> tuple[int, str | None, bool]:
        """Snapshot identity fields while holding the RPC lock."""
        with self._lock:
            return self.number, self.record.get("name"), self.accounting

    @property
    def identity(self) -> int | str:
        """Keep jobs distinct when Slurm recycles numeric IDs."""
        name = self.record.get("name")
        if self.index is not None:
            return f"{name if name is not None else self.number}[{self.index}]"
        return name if name is not None else self.number

    def observe(self, state: str | None) -> None:
        """Keep the per-profile running count current."""
        with self._lock:
            if self.running_ids is None:
                return
            identity = self.identity
            if state != "RUNNING":
                self.running_ids.discard(identity)
            elif identity not in self.running_ids:
                self.running_ids.add(identity)
                if self.notify_capacity_changed is not None:
                    self.notify_capacity_changed()

    def update(self, state: str | None, grace: float) -> None:
        """Allow for delayed result visibility and purged controller records."""
        with self._lock:
            self.observe(state)
            reason = self.record.get("reason") if state == "PENDING" else None
            self.report_state(state or "UNKNOWN", str(reason) if reason else None)
            self.outage_since = None
            if state == "CANCELLED" and self.requested:
                if self._read_result_locked():
                    return
                super().cancel()
                self.set_running_or_notify_cancel()
                return
            if state in FAILED_STATES:
                self.fail(str(state))
                return
            if state not in (None, "COMPLETED"):
                self.missing_since = None
                self._fail_if_cancel_unconfirmed(grace)
                return
            if state == "COMPLETED" and not self.completed:
                # From now on only the filesystem can tell us anything new.
                self.completed = True
                self.missing_since = None
            if self._read_result_locked():
                return
            if self._fail_if_cancel_unconfirmed(grace):
                return
            now = time.monotonic()
            if self.missing_since is None:
                self.missing_since = now
            if now - self.missing_since >= grace:
                reason = "COMPLETED" if self.completed else "UNKNOWN"
                self.fail(f"{reason} without a result", unknown=not self.completed)

    def _read_result_locked(self) -> bool:
        flags = (
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        )
        try:
            fd = os.open(self.directory / "result", flags)
        except FileNotFoundError:
            return False
        try:
            info = os.fstat(fd)
        except BaseException:
            os.close(fd)
            raise
        if not stat.S_ISREG(info.st_mode):
            os.close(fd)
            msg = "Invalid worker result"
            raise TypeError(msg)
        with os.fdopen(fd, "rb") as stream:
            result = cloudpickle.load(stream)
        if not isinstance(result, TaskResult):
            msg = "Invalid worker result"
            raise TypeError(msg)
        self.completed = True
        self.observe(None)
        if self.record:
            self.record_state(state="COMPLETED")
        remove_directory(self.directory)
        self.set_result(result)
        return True

    def try_result(self) -> bool:
        """Read a completed result while the controller is unavailable."""
        with self._lock:
            return self._read_result_locked()

    def unavailable(self, error: Exception, grace: float) -> None:
        """Retry transient controller failures without losing ownership."""
        with self._lock:
            self.observe(None)
            self.report_state("Controller unavailable")
            now = time.monotonic()
            if self.outage_since is None:
                self.outage_since = now
            if now - self.outage_since >= grace:
                self.fail(f"controller error ({error})", unknown=True)

    def fail(self, reason: str, *, unknown: bool = False) -> None:
        """Keep failed job files for diagnostics."""
        with self._lock:
            self.observe(None)
            if self.done():
                return
            if unknown:
                reason += ", job may still be running"
            message = (
                f"Slurm job {self.progress_identity()}: {reason}. "
                f"See {self.directory}/job.log"
            )
            self.record_state(error=reason)
            error = ExecutionStateUnknownError if unknown else RuntimeError
            if not self.done():
                self.set_exception(error(message))


class SlurmMonitor:
    """Share one controller snapshot across a build's routes at a given interval."""

    def __init__(self, interval: float, status_interval: float = 0.0) -> None:
        self.interval = interval
        self.status_interval = status_interval
        self.jobs: dict[int | str, tuple[SlurmJob, float]] = {}
        self.stop = Event()
        self.thread = Thread(target=self._monitor, name="pytask-slurm", daemon=True)
        self.owners = 0
        self._state_lock = RLock()
        self._status_cache: _StatusObservation | None = None
        self._status_cache_keys: set[int | str] = set()
        self._status_cache_since: float | None = None
        self._next_status_interval = status_interval

    def initialize(self) -> None:
        """Provision once even when several routes start concurrently."""
        with self._state_lock:
            if self.thread.is_alive():
                return
            if self.thread.ident is not None or self.stop.is_set():
                self.stop = Event()
                self.thread = Thread(
                    target=self._monitor, name="pytask-slurm", daemon=True
                )
                self._status_cache = None
                self._status_cache_keys = set()
                self._status_cache_since = None
                self._next_status_interval = self.status_interval
            with SLURM_RPC:
                self.client = slurm_cli.get_slurm_client()
            self.thread.start()

    def _monitor(self) -> None:
        while not self.stop.wait(self.interval):
            try:
                self.poll()
            except Exception:
                logging.getLogger(__name__).exception("Slurm monitor poll failed")
            except BaseException as error:
                if self.stop.is_set():
                    break
                logging.getLogger(__name__).exception("Slurm monitor stopped")
                try:
                    self.fail_pending(f"Slurm monitor failed: {error!r}")
                finally:
                    self.stop.set()
                break

    def _controller_states(  # noqa: C901, PLR0912
        self,
        pending: dict[int | str, tuple[SlurmJob, float]],
        active: list[int | str],
    ) -> _StatusObservation:
        states: dict[int | str, str | None] = {}
        reasons: dict[int | str, str | None] = {}
        errors: dict[int | str, Exception] = {}
        meta = {key: pending[key][0].metadata() for key in active}
        try:
            snapshot = self.client.Jobs.load(
                ids=sorted({meta[key][0] for key in active})
            )
            for key in active:
                number, expected, _ = meta[key]
                job = pending[key][0]
                index = getattr(job, "index", None)
                if index is not None:
                    state, reason = find_array_state(snapshot, number, index, expected)
                    states[key] = state
                    if reason is not None:
                        reasons[key] = reason
                else:
                    row = snapshot.get(number)
                    if row is not None and same_job_name(
                        expected, getattr(row, "name", None)
                    ):
                        states[key] = row.state
                        if row.state == "PENDING":
                            reasons[key] = getattr(row, "state_reason", None)
                    else:
                        states[key] = None
            missing_normal = [
                (number, name, None)
                for key in active
                for number, name, accounting in (meta[key],)
                if states[key] is None
                and accounting
                and name is not None
                and getattr(pending[key][0], "index", None) is None
            ]
            resolved_history, accounting_error = history(missing_normal)
            if accounting_error is not None:
                logging.getLogger(__name__).warning(
                    "Cannot check Slurm accounting for active jobs: %s",
                    accounting_error,
                )
            for key in active:
                number, expected, _ = meta[key]
                if (
                    states[key] is None
                    and expected is not None
                    and getattr(pending[key][0], "index", None) is None
                    and (number, expected) in resolved_history
                ):
                    states[key] = resolved_history[(number, expected)]
            missing_array = [
                PriorJob(
                    name=meta[key][1] or "",
                    number=meta[key][0],
                    path=pending[key][0].directory,
                    created_at=0.0,
                    array_task_id=getattr(pending[key][0], "index", None),
                )
                for key in active
                if states[key] is None
                and meta[key][2]
                and meta[key][1] is not None
                and getattr(pending[key][0], "index", None) is not None
            ]
            if missing_array:
                array_history, array_error = history_array(missing_array)
                if array_error is not None:
                    accounting_error = accounting_error or array_error
                    logging.getLogger(__name__).warning(
                        "Cannot check Slurm accounting for active array elements: %s",
                        array_error,
                    )
                for record in missing_array:
                    if record.identity in array_history:
                        for key in active:
                            job = pending[key][0]
                            if (
                                getattr(job, "index", None) == record.array_task_id
                                and meta[key][0] == record.number
                                and meta[key][1] == record.name
                            ):
                                states[key] = array_history[record.identity]
            if accounting_error is not None:
                for key in active:
                    number, name, accounting = meta[key]
                    if states[key] is None and accounting and name is not None:
                        errors[key] = accounting_error
        except Exception as error:  # noqa: BLE001
            return {}, {}, dict.fromkeys(active, error)
        return states, reasons, errors

    def _cached_controller_states(
        self,
        pending: dict[int | str, tuple[SlurmJob, float]],
        active: list[int | str],
    ) -> _StatusObservation:
        if not active:
            return {}, {}, {}
        keys = set(active)
        now = time.monotonic()
        cache = self._status_cache
        refresh = (
            self.status_interval <= 0
            or cache is None
            or self._status_cache_since is None
            or now - self._status_cache_since >= self._next_status_interval
            or not keys.issubset(self._status_cache_keys)
            or any(pending[key][0].needs_status_refresh() for key in active)
        )
        if refresh:
            states, reasons, errors = self._controller_states(pending, active)
            if errors:
                self._status_cache = None
                self._status_cache_keys = set()
                self._status_cache_since = None
                self._next_status_interval = self.status_interval
                return states, reasons, errors
            completed_at = time.monotonic()
            if cache is not None and self.status_interval > 0:
                previous_states = cache[0]
                changed = self._status_cache_keys != keys or any(
                    previous_states.get(key) != states.get(key) for key in keys
                )
                if changed:
                    self._next_status_interval = self.status_interval
                else:
                    self._next_status_interval = min(
                        self._next_status_interval + 10,
                        max(self.status_interval, _MAX_STATUS_INTERVAL),
                    )
            self._status_cache = (states, reasons, {})
            self._status_cache_keys = keys
            self._status_cache_since = completed_at
            return states, reasons, {}
        cached_states, cached_reasons, cached_errors = cache
        return (
            {key: cached_states.get(key) for key in keys},
            {key: value for key, value in cached_reasons.items() if key in keys},
            cached_errors or {},
        )

    def _update_job(
        self,
        key: int | str,
        job: SlurmJob,
        grace: float,
        observation: _StatusObservation,
    ) -> None:
        states, reasons, errors = observation
        error = (errors or {}).get(key)
        try:
            if job.is_completed():
                job.update("COMPLETED", grace)
            elif error is not None:
                if not job.try_result():
                    job.unavailable(error, grace)
            else:
                job.record_state(
                    state=states.get(key) or "UNKNOWN", reason=reasons.get(key)
                )
                job.update(states.get(key), grace)
        except Exception as error:  # noqa: BLE001
            try:
                job.fail(
                    f"cannot read result ({error})",
                    unknown=not job.is_completed(),
                )
            except Exception:
                logging.getLogger(__name__).exception(
                    "Cannot settle Slurm job %s", job.number
                )
        if job.done():
            with SLURM_RPC:
                if self.jobs.get(key, (None,))[0] is job:
                    del self.jobs[key]

    def _retry_cancellations(  # noqa: C901
        self, pending: dict[int | str, tuple[SlurmJob, float]]
    ) -> None:
        if self.stop.is_set():
            return
        requests: list[tuple[SlurmJob, int, str | None, int | None]] = []
        for job, _ in pending.values():
            request = job.cancel_snapshot_request()
            if request is not None:
                requests.append((job, request[0], request[1], request[2]))
        if not requests:
            return
        with SLURM_RPC:
            if self.stop.is_set():
                return
            try:
                snapshot = self.client.Jobs.load(
                    ids=sorted({number for _, number, _, _ in requests})
                )
            except Exception as error:  # noqa: BLE001
                for job, _, _, _ in requests:
                    job.cancel_snapshot_mark(error=error)
                return
            for job, number, expected, index in requests:
                if self.stop.is_set():
                    return
                row = (
                    find_array_row(snapshot, number, index)
                    if index is not None
                    else snapshot.get(number)
                )
                if not job.cancel_snapshot_ready(number, expected, row, None):
                    continue
                target: int | str = f"{number}_{index}" if index is not None else number
                try:
                    self.client.Job(target).cancel()
                except Exception as error:  # noqa: BLE001
                    job.cancel_snapshot_mark(error=error)
                else:
                    job.cancel_snapshot_mark()

    def poll(self) -> None:
        """Read native state under the RPC lock, then handle files outside it."""
        if self.stop.is_set():
            return
        with SLURM_RPC:
            pending = self.jobs.copy()
        self._retry_cancellations(pending)
        if self.stop.is_set():
            return
        active = [key for key, (job, _) in pending.items() if not job.is_completed()]
        with SLURM_RPC:
            observation = self._cached_controller_states(pending, active)
        for key, (job, grace) in pending.items():
            self._update_job(key, job, grace, observation)

    def close(self) -> None:
        """Stop polling and wait for an in-flight poll.

        Slurm commands have bounded timeouts, so the join is not given a
        separate arbitrary timeout.
        """
        with self._state_lock:
            self.stop.set()
            thread = self.thread
        if thread.ident is not None and thread is not current_thread():
            thread.join()

    def fail_pending(self, reason: str) -> None:
        """Settle remaining futures while retaining files for restart checks."""
        with SLURM_RPC:
            pending = list(self.jobs.values())
            self.jobs.clear()
        for job, _ in pending:
            if not job.done():
                job.fail(reason, unknown=True)

    def acquire(self) -> None:
        """Register one backend owner of this monitor."""
        with self._state_lock:
            self.owners += 1

    def release(self) -> None:
        """Keep polling until the last route has drained."""
        with self._state_lock:
            if self.owners <= 0:
                return
            self.owners -= 1
            should_close = self.owners == 0
        if should_close:
            self.close()
