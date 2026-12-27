"""One shared-filesystem batch job per admitted task."""

from __future__ import annotations

import json
import logging
import os
import shlex
import shutil
import sys
from concurrent.futures import Future
from functools import partial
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
from pytask import Capacity
from pytask import ExecutionStateUnknownError
from pytask import Resources
from pytask import TaskExecutionStatus
from pytask import TaskProgress
from pytask import TaskResult
from pytask import console

from pytask_parallel.utils import prepare_task_for_serialization

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import ModuleType

    from pytask import PTask
    from pytask import TaskWorker

# Serialize native calls even across multiple named executors.
_RPC = Lock()
_PROGRESS = {
    "SUBMITTED": TaskExecutionStatus.SUBMITTED,
    "PENDING": TaskExecutionStatus.QUEUED,
    "RUNNING": TaskExecutionStatus.RUNNING,
    "COMPLETED": TaskExecutionStatus.RETRIEVING,
}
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


_TERMINAL = _FAILURES | {"COMPLETED"}


def _unfinished_records(directory: Path) -> dict[str, tuple[int | None, Path]]:
    """Read only diagnostic JSON. An interrupted submit may have no numeric ID."""
    records = {}
    try:
        children = list(directory.iterdir())
    except FileNotFoundError:
        return records
    for child in children:
        if not child.is_dir():
            continue
        path = child / "job.json"
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            continue
        except ValueError as error:
            msg = f"Unreadable Slurm job record {path}."
            raise ExecutionStateUnknownError(msg) from error
        name = record.get("name") if isinstance(record, dict) else None
        number = record.get("job_id") if isinstance(record, dict) else None
        if (
            not isinstance(name, str)
            or not name
            or name in records
            or (number is not None and type(number) is not int)
        ):
            msg = f"Invalid Slurm job identity in {path}."
            raise ExecutionStateUnknownError(msg)
        if record.get("state") not in _TERMINAL:
            records[name] = (number, path)
    return records


def check_previous_jobs(directory: Path, *, accounting: bool) -> None:
    """Check prior submissions before the coordinator dispatches any task."""
    try:
        records = _unfinished_records(directory)
        if records:
            with _RPC:
                _check_records(records, accounting=accounting)
    except ExecutionStateUnknownError as error:
        # The build catches execution errors after their diagnostics are emitted.
        console.print(str(error), markup=False, style="red")
        raise


def _check_records(
    records: dict[str, tuple[int | None, Path]], *, accounting: bool
) -> None:
    try:
        rows = import_module("pyslurm").Jobs.load()
    except Exception as error:
        name, (_, path) = next(iter(records.items()))
        msg = f"Cannot verify earlier Slurm job {name} in {path}: {error}"
        raise ExecutionStateUnknownError(msg) from error

    terminal = set()
    for number, row in rows.items():
        name = row.name
        if name not in records:
            continue
        expected, path = records[name]
        if expected is not None and number != expected:
            continue
        if row.state not in _TERMINAL:
            msg = (
                f"Earlier Slurm job {number} ({name}) is {row.state}. "
                f"Check {path} before restarting."
            )
            raise ExecutionStateUnknownError(msg)
        terminal.add(name)

    for name in terminal:
        del records[name]
    if accounting:
        missing = {n: name for name, (n, _) in records.items() if n is not None}
        for number in _history(missing):
            del records[missing[number]]
    if records:
        name, (number, path) = next(iter(records.items()))
        identity = f"{number} ({name})" if number is not None else name
        msg = (
            f"Cannot confirm earlier Slurm job {identity} stopped. "
            f"Verify {path} before restarting."
        )
        raise ExecutionStateUnknownError(msg)


def _history(missing: dict[int, str]) -> dict[int, str]:
    """Match both ID and unique name to avoid stale accounting records."""
    if not missing:
        return {}
    try:
        db = import_module("pyslurm.db")
        rows = db.Jobs.load(db.JobFilter(ids=list(missing)))
        return {
            n: row.state
            for n, name in missing.items()
            if (row := rows.get(n)) is not None
            and row.name == name
            and row.state in _TERMINAL
        }
    except Exception as error:  # noqa: BLE001
        logging.getLogger(__name__).debug("Slurm accounting unavailable: %s", error)
        return {}


def validate_resources(resources: dict[str, Any] | None) -> None:
    """Restrict overrides to resource fields owned by the user."""
    allowed = {
        "partitions",
        "account",
        "qos",
        "time_limit",
        "memory_per_node",
        "cpus_per_task",
        "gpus",
    }
    if resources is not None and (
        not isinstance(resources, dict) or resources.keys() - allowed
    ):
        msg = f"Expected a Slurm resources table with keys from {sorted(allowed)}."
        raise ValueError(msg)
    if resources and "cpus_per_task" in resources:
        cpus = resources["cpus_per_task"]
        if type(cpus) is not int or cpus < 1:
            msg = "Slurm cpus_per_task must be a positive integer."
            raise ValueError(msg)


def task_resources(task: PTask) -> dict[str, Any]:
    """Read one keyword-only resource marker."""
    marks = [m for m in getattr(task, "markers", ()) if m.name == "slurm"]
    if not marks:
        return {}
    if len(marks) > 1 or marks[0].args:
        msg = "Use a single Slurm marker with keyword arguments."
        raise ValueError(msg)
    validate_resources(marks[0].kwargs)
    return dict(marks[0].kwargs)


def job_options(task: PTask, defaults: dict[str, Any]) -> dict[str, Any]:
    """Translate resolved requests before creating job files or contacting Slurm."""
    options = defaults | task_resources(task)
    request = task.attributes.get("_resources", {})
    for resource, option in (
        ("cpus", "cpus_per_task"),
        ("memory", "memory_per_node"),
        ("gpus", "gpus"),
    ):
        if resource not in request:
            continue
        if option in options:
            msg = (
                f"Task {task.name!r} specifies both resource {resource!r} "
                f"and Slurm option {option!r}. Choose one."
            )
            raise ValueError(msg)
        amount = request[resource]
        if amount:
            # Round up to whole MiB. Slurm interprets zero as all memory.
            options[option] = (
                f"{(amount + 2**20 - 1) // 2**20}M" if resource == "memory" else amount
            )
    return options


def _write_record(directory: Path, fields: dict[str, Any]) -> None:
    temporary = directory / "job.tmp"
    temporary.write_text(json.dumps(fields), encoding="utf-8")
    temporary.replace(directory / "job.json")


class SlurmJob(Future[TaskResult]):
    """Request cancellation immediately, keeping capacity until Slurm confirms."""

    def __init__(self, client: ModuleType, number: int, directory: Path) -> None:
        super().__init__()
        self.client = client
        self.accounting = False
        self.running_ids: set[int] | None = None
        self.notify_capacity_changed: Callable[[], None] | None = None
        self.record: dict[str, Any] = {}
        self.publish: Callable[[TaskProgress], None] | None = None
        self.requested = False
        self.completed = False
        self.outage_since: float | None = None
        self.number = number
        self.directory = directory
        self.missing_since: float | None = None

    def report_state(self, state: str, reason: str | None = None) -> None:
        """Publish the latest observation without querying the controller."""
        if self.publish is None or state in _FAILURES:
            return
        status = _PROGRESS.get(state, TaskExecutionStatus.PENDING)
        if self.requested and state != "COMPLETED":
            status = TaskExecutionStatus.CANCELLING
        elif state not in _PROGRESS:
            reason = state
        self.publish(TaskProgress(status, str(self.number), reason))

    def record_state(self, **fields: object) -> None:
        """Publish changes without depending on the diagnostic file for scheduling."""
        if not self.record or all(self.record.get(k) == v for k, v in fields.items()):
            return
        self.record.update(fields)
        try:
            _write_record(self.directory, self.record)
        except OSError:
            logging.getLogger(__name__).warning(
                "Cannot record Slurm job %s for %s", self.number, self.record["task"]
            )

    def cancel(self) -> bool:
        """Leave the future pending while cancellation is in flight."""
        with _RPC:
            if not self.done() and not self.requested and not self.completed:
                # A long outage can outlive a controller record and its numeric ID.
                expected = self.record.get("name")
                if expected and self.client.Job.load(self.number).name != expected:
                    msg = f"Slurm job {self.number} no longer matches {expected!r}."
                    raise RuntimeError(msg)
                self.client.Job(self.number).cancel()
                self.requested = True
                self.report_state("CANCELLING")
        return self.cancelled()

    def observe(self, state: str | None) -> None:
        """Keep the per-profile running count current."""
        if self.running_ids is None:
            return
        if state != "RUNNING":
            self.running_ids.discard(self.number)
        elif self.number not in self.running_ids:
            self.running_ids.add(self.number)
            if self.notify_capacity_changed is not None:
                self.notify_capacity_changed()

    def update(self, state: str | None, grace: float) -> None:
        """Allow for delayed result visibility and purged controller records."""
        self.observe(state)
        reason = self.record.get("reason") if state == "PENDING" else None
        self.report_state(state or "UNKNOWN", str(reason) if reason else None)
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
                reason = "COMPLETED" if self.completed else "UNKNOWN"
                self.fail(f"{reason} without a result", unknown=not self.completed)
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
        self.observe(None)
        self.report_state("Controller unavailable")
        now = monotonic()
        if self.outage_since is None:
            self.outage_since = now
        if now - self.outage_since >= grace:
            self.fail(f"controller error ({error})", unknown=True)

    def fail(self, reason: str, *, unknown: bool = False) -> None:
        """Keep failed job files for diagnostics."""
        if unknown:
            reason += ", job may still be running"
        message = f"Slurm job {self.number}: {reason}. See {self.directory}/job.log"
        self.record_state(error=reason)
        error = ExecutionStateUnknownError if unknown else RuntimeError
        self.set_exception(error(message))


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
            reasons = {}
            failure = None
            if active:
                try:
                    snapshot = self.client.Jobs.load()
                    states = {}
                    for n in active:
                        row = snapshot.get(n)
                        expected = pending[n][0].record.get("name")
                        if row is not None and (not expected or row.name == expected):
                            states[n] = row.state
                        else:
                            states[n] = None
                    reasons = {
                        n: getattr(snapshot.get(n), "state_reason", None)
                        for n in active
                        if states[n] == "PENDING"
                    }
                    missing = {
                        n: pending[n][0].record["name"]
                        for n in active
                        if states[n] is None and pending[n][0].accounting
                    }
                    states.update(_history(missing))
                except Exception as error:  # noqa: BLE001
                    failure = error

        for number, (job, grace) in pending.items():
            try:
                if job.completed:
                    job.update("COMPLETED", grace)
                elif failure is not None:
                    job.unavailable(failure, grace)
                else:
                    job.record_state(
                        state=states[number] or "UNKNOWN", reason=reasons.get(number)
                    )
                    job.update(states[number], grace)
            except Exception as error:  # noqa: BLE001
                job.fail(f"cannot read result ({error})", unknown=not job.completed)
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

    def __init__(  # noqa: PLR0913
        self,
        worker: TaskWorker,
        directory: Path,
        options: dict[str, Any],
        monitor: SlurmMonitor,
        grace: float,
        *,
        accounting: bool = False,
        notify_capacity_changed: Callable[[], None] | None = None,
        report_progress: Callable[[str, TaskProgress], None] | None = None,
        export: list[str] | None = None,
        launcher: list[str] | None = None,
    ) -> None:
        self.accounting = accounting
        self.report_progress = report_progress
        self.notify_capacity_changed = notify_capacity_changed
        self.export = export
        self.launcher = launcher or []
        self.worker = worker
        self.directory = directory
        self.options = options
        self.grace = grace
        self.running_ids: set[int] = set()
        self.monitor = monitor
        monitor.owners += 1

    def initialize(self) -> None:
        """Prepare shared storage before accepting submissions."""
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.monitor.initialize()

    def submit(self, task: PTask, argument: PTask) -> Future[TaskResult]:
        """Serialize before submission so compute nodes never read partial input."""
        publish = (
            partial(self.report_progress, task.signature)
            if self.report_progress
            else None
        )
        if publish:
            publish(TaskProgress(TaskExecutionStatus.STAGING))
        options = job_options(task, self.options)
        environment = (
            dict(os.environ)
            if self.export is None
            else {key: os.environ[key] for key in self.export}
        )
        environment["PYTASK_SLURM_WORKER"] = "1"
        # PySlurm requests the CPUs but does not set the sbatch worker variable.
        if "cpus_per_task" in options:
            environment["SLURM_CPUS_PER_TASK"] = str(options["cpus_per_task"])
        prepare_task_for_serialization(argument, distributed=True)
        directory = Path(mkdtemp(dir=self.directory))
        name = f"pytask-{directory.name}-{task.name}"[:120]
        record = {"name": name, "task": task.name, "state": "SUBMITTING"}
        try:
            with (directory / "input").open("wb") as stream:
                # Restore package imports resolved during collection.
                cloudpickle.dump(list(sys.path), stream)
                cloudpickle.dump((self.worker, argument), stream)
            # If the reply is lost, the unique name is the only way to find the job.
            _write_record(directory, record)
        except BaseException:
            shutil.rmtree(directory, ignore_errors=True)
            raise
        command = shlex.join(
            [
                *self.launcher,
                sys.executable,
                "-m",
                "pytask_parallel.slurm_worker",
                str(directory),
            ]
        )
        with _RPC:
            description = self.monitor.client.JobSubmitDescription(
                name=name,
                script=f"#!/bin/sh\nexec {command}\n",
                working_directory=str(Path.cwd()),
                standard_output=str(directory / "job.log"),
                # PySlurm can see an empty native environment.
                environment=environment,
                is_requeueable=False,
                **options,
            )
            try:
                number = description.submit()
            except Exception as error:
                msg = (
                    f"Slurm submission could not be confirmed. Job {name!r} may "
                    f"still be running. Check before retrying. Job files: {directory}"
                )
                raise ExecutionStateUnknownError(msg) from error
        job = SlurmJob(self.monitor.client, number, directory)
        job.publish = publish
        job.report_state("SUBMITTED")
        job.running_ids = self.running_ids
        job.notify_capacity_changed = self.notify_capacity_changed
        job.accounting = self.accounting
        job.record = record
        job.record_state(job_id=number, state="SUBMITTED")
        with _RPC:
            self.monitor.jobs[number] = (job, self.grace)
        return job

    def shutdown(self) -> None:
        """Release this route's interest in the monitor."""
        self.monitor.release()

    def capacity(self, n_workers: int, max_pending: int | None) -> Capacity:
        """Free pending slots for running jobs while retaining their worker slots."""
        if max_pending is None:
            return Capacity.fixed(n_workers)
        limit = min(n_workers, max_pending + len(self.running_ids))
        return Capacity(Resources(n_workers), Resources(limit))
