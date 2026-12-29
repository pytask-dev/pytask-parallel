"""One shared-filesystem batch job per admitted task."""

from __future__ import annotations

import json
import logging
import math
import os
import re
import shlex
import shutil
import stat
from concurrent.futures import Future
from contextlib import suppress
from functools import partial
from pathlib import Path
from tempfile import NamedTemporaryFile
from tempfile import mkdtemp
from threading import Event
from threading import Lock
from threading import RLock
from threading import Thread
from threading import current_thread
from time import monotonic
from time import time
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

import cloudpickle
from pytask import Capacity
from pytask import ExecutionStateUnknownError
from pytask import Resources
from pytask import TaskExecutionStatus
from pytask import TaskProgress
from pytask import TaskResult
from pytask import console
from pytask import get_task_resources

from pytask_parallel.slurm_cli import SlurmCLI
from pytask_parallel.slurm_cli import SlurmDatabase
from pytask_parallel.slurm_cli import SlurmSubmissionError
from pytask_parallel.workers.bootstrap import plan_launch
from pytask_parallel.workers.serialization import write_invocation

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Iterable
    from collections.abc import Sequence

    from pytask import PTask
    from pytask import TaskWorker

    from pytask_parallel.environments.manager import PreparedRuntime
    from pytask_parallel.environments.manager import RuntimeHandle

# Serialize calls even across multiple named executors.
_RPC = Lock()
_SLURM_CLIENT: SlurmCLI | None = None
_SLURM_COMMAND_TIMEOUT = 60.0
_SLURM_CANCEL_TIMEOUT = 10.0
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
    "SPECIAL_EXIT",
    "TIMEOUT",
    "CANCELLED",
}


_TERMINAL = _FAILURES | {"COMPLETED"}
_MAX_STATUS_INTERVAL = 180.0
_StatusObservation = tuple[
    dict[int | str, str | None],
    dict[int | str, str | None],
    dict[int | str, Exception],
]


def configure_slurm_timeouts(command_timeout: float, cancel_timeout: float) -> None:
    """Configure timeouts for the process-wide Slurm CLI client."""
    global _SLURM_COMMAND_TIMEOUT, _SLURM_CANCEL_TIMEOUT  # noqa: PLW0603
    with _RPC:
        _SLURM_COMMAND_TIMEOUT = command_timeout
        _SLURM_CANCEL_TIMEOUT = cancel_timeout
        if _SLURM_CLIENT is not None:
            _SLURM_CLIENT.timeout = command_timeout
            _SLURM_CLIENT.cancel_timeout = cancel_timeout


def reset_slurm_client() -> None:
    """Reset process-wide Slurm CLI configuration after a build."""
    global _SLURM_CLIENT, _SLURM_COMMAND_TIMEOUT, _SLURM_CANCEL_TIMEOUT  # noqa: PLW0603
    with _RPC:
        _SLURM_CLIENT = None
        _SLURM_COMMAND_TIMEOUT = 60.0
        _SLURM_CANCEL_TIMEOUT = 10.0


def _get_slurm_client() -> SlurmCLI:
    global _SLURM_CLIENT  # noqa: PLW0603
    if _SLURM_CLIENT is None:
        _SLURM_CLIENT = SlurmCLI(
            timeout=_SLURM_COMMAND_TIMEOUT,
            cancel_timeout=_SLURM_CANCEL_TIMEOUT,
        )
    return _SLURM_CLIENT


def _normalize_job_name(name: str) -> str:
    return name.casefold().replace(" ", "_")


def _same_job_name(expected: str | None, actual: str | None) -> bool:
    if not expected:
        return True
    return actual is not None and _normalize_job_name(expected) == _normalize_job_name(
        actual
    )


def _make_job_name(directory_name: str, task_name: str) -> str:
    safe_task = re.sub(r"[^A-Za-z0-9_.-]+", "_", task_name).strip("_") or "task"
    return f"pytask-{directory_name}-{safe_task}"[:120]


def _get_slurm_db() -> SlurmDatabase:
    return _get_slurm_client().db


def _read_regular_bytes(path: Path, kind: str) -> bytes | None:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return None
    except OSError as error:
        msg = f"Unreadable Slurm {kind} {path}."
        raise ExecutionStateUnknownError(msg) from error
    try:
        info = os.fstat(fd)
    except BaseException:
        os.close(fd)
        raise
    if not stat.S_ISREG(info.st_mode):
        os.close(fd)
        msg = f"Invalid Slurm {kind} {path}."
        raise ExecutionStateUnknownError(msg)
    with os.fdopen(fd, "rb") as stream:
        return stream.read()


def _read_job_record(path: Path) -> dict[str, Any] | None:
    data = _read_regular_bytes(path, "job record")
    if data is None:
        return None
    try:
        record = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        msg = f"Unreadable Slurm job record {path}."
        raise ExecutionStateUnknownError(msg) from error
    if not isinstance(record, dict):
        msg = f"Invalid Slurm job record in {path}."
        raise ExecutionStateUnknownError(msg)
    return record


def _work_dir_components(directory: Path) -> tuple[list[Path], Path]:
    path = directory if directory.is_absolute() else Path.cwd() / directory
    current = Path(path.anchor) if path.anchor else Path()
    components: list[Path] = []
    for part in path.parts:
        if part == path.anchor or part in ("", "."):
            continue
        if part == "..":
            current = current.parent
            continue
        current = current / part
        components.append(current)
    return components, current


def _is_filesystem_root(path: Path) -> bool:
    return bool(path.anchor) and path == Path(path.anchor)


def _is_safe_root_symlink(component: Path) -> bool:
    """Allow root-owned system aliases such as macOS ``/tmp``."""
    if os.name != "posix" or component.parent != Path("/"):
        return False
    try:
        target = component.resolve(strict=True)
        info = target.lstat()
    except (OSError, RuntimeError):
        return False
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != 0:
        return False
    mode = stat.S_IMODE(info.st_mode)
    return not (mode & 0o022) or bool(mode & stat.S_ISVTX)


def _validate_posix_work_dir_component(
    directory: Path,
    component: Path,
    info: os.stat_result,
    *,
    is_final: bool,
) -> None:
    if os.name != "posix":
        return
    if is_final:
        if info.st_uid != os.geteuid():
            msg = f"Slurm work_dir {directory} is not owned by the current user."
            raise RuntimeError(msg)
        if stat.S_IMODE(info.st_mode) & 0o077:
            msg = (
                f"Slurm work_dir {directory} must not be group or world "
                "accessible. Use mode 0700."
            )
            raise RuntimeError(msg)
        return
    if info.st_uid not in (os.geteuid(), 0):
        msg = (
            f"Slurm work_dir ancestor {component} is not owned by the "
            "current user or root."
        )
        raise RuntimeError(msg)
    mode = stat.S_IMODE(info.st_mode)
    if (mode & 0o022) and not (mode & stat.S_ISVTX):
        msg = (
            f"Slurm work_dir ancestor {component} must not be group or world writable."
        )
        raise RuntimeError(msg)


def validate_work_dir(directory: Path) -> None:
    """Reject symlinked, non-directory or insecure Slurm work directories."""
    components, final = _work_dir_components(directory)
    if not components or _is_filesystem_root(final):
        msg = f"Slurm work_dir {directory} must not be a filesystem root."
        raise RuntimeError(msg)
    for component in components:
        try:
            info = os.lstat(component)
        except FileNotFoundError:
            continue
        except OSError as error:
            msg = f"Cannot inspect Slurm work_dir {directory}: {error}"
            raise RuntimeError(msg) from error
        if stat.S_ISLNK(info.st_mode):
            if component != final and _is_safe_root_symlink(component):
                continue
            msg = (
                f"Invalid symlinked Slurm work_dir {directory}: "
                f"{component} is a symlink."
            )
            raise RuntimeError(msg)
        is_final = component == final
        if not stat.S_ISDIR(info.st_mode):
            if is_final:
                msg = f"Slurm work_dir {directory} must be a real directory."
            else:
                msg = f"Slurm work_dir ancestor {component} must be a real directory."
            raise RuntimeError(msg)
        _validate_posix_work_dir_component(
            directory, component, info, is_final=is_final
        )


def _ensure_private_directory(directory: Path) -> None:
    validate_work_dir(directory)
    missing = []
    current = directory
    while not current.exists() and not current.is_symlink():
        missing.append(current)
        current = current.parent
    for part in reversed(missing):
        with suppress(FileExistsError):
            part.mkdir(mode=0o700)
    validate_work_dir(directory)


def _remove_directory(directory: Path) -> None:
    try:
        shutil.rmtree(directory)
    except FileNotFoundError:
        return
    except OSError as error:
        logging.getLogger(__name__).warning(
            "Cannot remove Slurm job directory %s: %s", directory, error
        )


def _record_created_at(record: dict[str, Any], path: Path) -> float:
    created = record.get("created_at")
    if type(created) is int or type(created) is float:
        return float(created)
    try:
        return path.stat().st_mtime
    except OSError:
        return 0.0


def _unfinished_records(
    directory: Path,
) -> dict[str, tuple[int | None, Path, float]]:
    """Read only diagnostic JSON. An interrupted submit may have no numeric ID."""
    records = {}
    try:
        children = list(directory.iterdir())
    except FileNotFoundError:
        return records
    except OSError as error:
        msg = f"Unreadable Slurm job directory {directory}: {error}"
        raise ExecutionStateUnknownError(msg) from error
    seen_names: set[str] = set()
    for child in children:
        if child.is_symlink():
            msg = f"Invalid symlinked Slurm job directory {child}."
            raise ExecutionStateUnknownError(msg)
        if not child.is_dir():
            continue
        path = child / "job.json"
        record = _read_job_record(path)
        if record is None:
            continue
        name = record.get("name")
        number = record.get("job_id")
        state = record.get("state")
        created = record.get("created_at")
        valid_created = created is None or (
            type(created) in (int, float) and math.isfinite(created) and created >= 0
        )
        if (
            not isinstance(name, str)
            or not name
            or name in seen_names
            or (number is not None and (type(number) is not int or number <= 0))
            or not isinstance(state, str)
            or not state.strip()
            or not valid_created
        ):
            msg = f"Invalid Slurm job record in {path}."
            raise ExecutionStateUnknownError(msg)
        seen_names.add(name)
        if state not in _TERMINAL:
            records[name] = (number, path, _record_created_at(record, path))
    return records


def check_previous_jobs(directory: Path, *, accounting: bool) -> None:
    """Check prior submissions before the coordinator dispatches any task."""
    validate_work_dir(directory)
    try:
        records = _unfinished_records(directory)
        if records:
            with _RPC:
                _check_records(records, accounting=accounting)
    except ExecutionStateUnknownError as error:
        # The build catches execution errors after their diagnostics are emitted.
        console.print(str(error), markup=False, style="red")
        raise


def _check_records(  # noqa: C901
    records: dict[str, tuple[int | None, Path, float]], *, accounting: bool
) -> None:
    controller_error = None
    try:
        ids = sorted(
            {number for number, _, _ in records.values() if number is not None}
        )
        names = sorted(
            name for name, (number, _, _) in records.items() if number is None
        )
        rows = _get_slurm_client().Jobs.load(ids=ids or None, names=names or None)
    except Exception as error:  # noqa: BLE001
        controller_error = error
        logging.getLogger(__name__).warning(
            "Cannot query Slurm controller for earlier jobs: %s", error
        )
        rows = {}

    terminal = set()
    records_by_name = {_normalize_job_name(name): name for name in records}
    for number, row in rows.items():
        name = records_by_name.get(_normalize_job_name(row.name))
        if name is None:
            continue
        expected, path, _ = records[name]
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
    accounting_error = None
    if accounting:
        missing = [
            (number, name, created) for name, (number, _, created) in records.items()
        ]
        history, accounting_error = _history(missing)
        for _, name in history:
            del records[name]
    if records:
        name, (number, path, _) = next(iter(records.items()))
        identity = f"{number} ({name})" if number is not None else name
        details = []
        if controller_error is not None:
            details.append(f"Controller query failed: {controller_error}.")
        if accounting_error is not None:
            details.append(f"Accounting query failed: {accounting_error}.")
        detail = f" {' '.join(details)}" if details else ""
        msg = (
            f"Cannot confirm earlier Slurm job {identity} stopped.{detail} "
            f"Verify {path} before restarting."
        )
        raise ExecutionStateUnknownError(msg)


def _history_rows(rows: object) -> list[object]:
    values = getattr(rows, "values", None)
    if callable(values):
        return list(values())
    return list(cast("Iterable[object]", rows))


def _history_ids(
    db: SlurmDatabase, pairs: set[tuple[int, str]]
) -> tuple[dict[tuple[int | None, str], str], Exception | None]:
    try:
        rows = db.Jobs.load(db.JobFilter(ids=sorted({n for n, _ in pairs})))
        return {
            (n, name): row.state
            for n, name in pairs
            if (row := rows.get(n)) is not None
            and _same_job_name(name, getattr(row, "name", None))
            and row.state in _TERMINAL
        }, None
    except Exception as error:  # noqa: BLE001
        logging.getLogger(__name__).warning("Slurm accounting unavailable: %s", error)
        return {}, error


def _history_names(
    db: SlurmDatabase, records: dict[str, float | None]
) -> tuple[dict[tuple[int | None, str], str], Exception | None]:
    try:
        kwargs: dict[str, Any] = {"names": sorted(records)}
        timestamps = [ts for ts in records.values() if ts is not None]
        if timestamps:
            kwargs["start_time"] = max(0, int(min(timestamps)) - 60)
        rows = db.Jobs.load(db.JobFilter(**kwargs))
        results = {}
        records_by_name = {_normalize_job_name(name): name for name in records}
        for row in _history_rows(rows):
            actual = getattr(row, "name", None)
            state = getattr(row, "state", None)
            name = (
                records_by_name.get(_normalize_job_name(actual))
                if actual is not None
                else None
            )
            if name is None or state not in _TERMINAL:
                continue
            created = records[name]
            submit_time = getattr(row, "submit_time", None)
            if (
                submit_time is not None
                and created is not None
                and submit_time < created - 60
            ):
                continue
            results[(None, name)] = state
    except Exception as error:  # noqa: BLE001
        logging.getLogger(__name__).warning("Slurm accounting unavailable: %s", error)
        return {}, error
    return results, None


def _history(
    records: Sequence[tuple[int | None, str, float | None]],
) -> tuple[dict[tuple[int | None, str], str], Exception | None]:
    """Match ID or unique name and time to avoid stale accounting records."""
    if not records:
        return {}, None
    try:
        db = _get_slurm_db()
    except Exception as error:  # noqa: BLE001
        logging.getLogger(__name__).warning("Slurm accounting unavailable: %s", error)
        return {}, error
    id_pairs = {(n, name) for n, name, _ in records if n is not None}
    name_records = {name: ts for n, name, ts in records if n is None}
    results = {}
    accounting_error = None
    if id_pairs:
        ids, error = _history_ids(db, id_pairs)
        results.update(ids)
        accounting_error = error
    if name_records:
        names, error = _history_names(db, name_records)
        results.update(names)
        accounting_error = accounting_error or error
    return results, accounting_error


_FIELDS = {"cpus": "cpus_per_task", "memory": "memory_per_node", "gpus": "gpus"}


def validate_job_options(options: dict[str, Any]) -> None:
    """Keep resource declarations visible to the scheduler."""
    allowed = {"partitions", "account", "qos", "time_limit"}
    for resource, field in _FIELDS.items():
        for key in (resource, field):
            if key in options:
                msg = (
                    f"Slurm option {key!r} bypasses scheduling. "
                    f"Set {resource!r} in task resources or default_resources."
                )
                raise ValueError(msg)
    if unknown := options.keys() - allowed:
        msg = f"Unknown Slurm options {sorted(unknown)}. Expected {sorted(allowed)}."
        raise ValueError(msg)
    for key in allowed & options.keys():
        value = options[key]
        if not isinstance(value, str) or not value.strip():
            msg = f"Slurm option {key!r} must be a nonempty string."
            raise ValueError(msg)


def task_resources(task: PTask) -> dict[str, Any]:
    """Read one keyword-only resource marker."""
    marks = [m for m in getattr(task, "markers", ()) if m.name == "slurm"]
    if not marks:
        return {}
    if len(marks) > 1 or marks[0].args:
        msg = "Use a single Slurm marker with keyword arguments."
        raise ValueError(msg)
    validate_job_options(marks[0].kwargs)
    return dict(marks[0].kwargs)


def job_options(task: PTask, defaults: dict[str, Any]) -> dict[str, Any]:
    """Translate resolved requests before creating job files or contacting Slurm."""
    options = defaults | task_resources(task)
    request = get_task_resources(task)
    for resource, option in _FIELDS.items():
        if amount := request.get(resource):
            # Round up to whole MiB. Slurm interprets zero as all memory.
            options[option] = (
                f"{(amount + 2**20 - 1) // 2**20}M" if resource == "memory" else amount
            )
    return options


def _write_record(directory: Path, fields: dict[str, Any]) -> None:
    temp_path = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=directory,
            prefix=".job.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temp_path = Path(temporary.name)
            temporary.write(json.dumps(fields, default=str))
            temporary.flush()
            os.fsync(temporary.fileno())
        temp_path.replace(directory / "job.json")
    except BaseException:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise


class SlurmJob(Future[TaskResult]):
    """Request cancellation immediately, keeping capacity until Slurm confirms."""

    def __init__(self, client: SlurmCLI, number: int, directory: Path) -> None:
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
        self.directory = directory
        self.missing_since: float | None = None

    def report_state(self, state: str, reason: str | None = None) -> None:
        """Publish the latest observation without querying the controller."""
        with self._lock:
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
        with self._lock:
            if not self.record or all(
                self.record.get(k) == v for k, v in fields.items()
            ):
                return
            updated = {**self.record, **fields}
            self.record = updated
            try:
                _write_record(self.directory, updated)
            except Exception as error:  # noqa: BLE001
                logging.getLogger(__name__).warning(
                    "Cannot record Slurm job %s for %s: %s",
                    self.number,
                    updated.get("task", "<unknown>"),
                    error,
                )

    def cancel(self) -> bool:
        """Request cancellation and let the monitor retry until confirmed."""
        with _RPC, self._lock:
            if self.done() or self.completed:
                return self.cancelled()
            if not self.requested:
                self.requested = True
                self.cancel_since = monotonic()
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
                    current = self.client.Job.load(self.number)
                    if current is None:
                        self.cancel_error = "job record not found"
                        return
                    if not _same_job_name(expected, getattr(current, "name", None)):
                        self.cancel_blocked = True
                        self.cancel_error = f"job no longer matches {expected!r}"
                        return
                    state = getattr(current, "state", None)
                    if state in _TERMINAL:
                        self.cancel_blocked = True
                        self.cancel_error = f"job is already {state}"
                        return
                self.client.Job(self.number).cancel()
            except Exception as error:  # noqa: BLE001
                self.cancel_error = str(error)
                return
            self.cancel_sent = True
            self.cancel_error = None

    def _fail_if_cancel_unconfirmed(self, grace: float) -> bool:
        if (
            not self.requested
            or self.cancel_since is None
            or monotonic() - self.cancel_since < grace
        ):
            return False
        reason = "cancellation was not confirmed"
        if self.cancel_error is not None:
            reason += f" ({self.cancel_error})"
        self.fail(reason, unknown=True)
        return True

    def retry_cancel(self) -> None:
        """Attempt a pending cancellation with its own RPC lock section."""
        with _RPC, self._lock:
            self._attempt_cancel()

    def cancel_snapshot_request(self) -> tuple[int, str | None] | None:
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
            return self.number, self.record.get("name")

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
            if expected and not _same_job_name(expected, getattr(row, "name", None)):
                self.cancel_blocked = True
                self.cancel_error = f"job no longer matches {expected!r}"
                return False
            state = getattr(row, "state", None)
            if state in _TERMINAL:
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
        return self.record.get("name", self.number)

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
            if state in _FAILURES:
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
            now = monotonic()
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
        _remove_directory(self.directory)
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
            now = monotonic()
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
            message = f"Slurm job {self.number}: {reason}. See {self.directory}/job.log"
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
            with _RPC:
                self.client = _get_slurm_client()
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

    def _controller_states(  # noqa: C901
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
                row = snapshot.get(number)
                if row is not None and _same_job_name(
                    expected, getattr(row, "name", None)
                ):
                    states[key] = row.state
                    if row.state == "PENDING":
                        reasons[key] = getattr(row, "state_reason", None)
                else:
                    states[key] = None
            missing = [
                (number, name, None)
                for key in active
                for number, name, accounting in (meta[key],)
                if states[key] is None and accounting and name is not None
            ]
            history, accounting_error = _history(missing)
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
                    and (number, expected) in history
                ):
                    states[key] = history[(number, expected)]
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
        now = monotonic()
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
            completed_at = monotonic()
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
            with _RPC:
                if self.jobs.get(key, (None,))[0] is job:
                    del self.jobs[key]

    def _retry_cancellations(  # noqa: C901
        self, pending: dict[int | str, tuple[SlurmJob, float]]
    ) -> None:
        if self.stop.is_set():
            return
        requests: list[tuple[SlurmJob, int, str | None]] = []
        for job, _ in pending.values():
            request = job.cancel_snapshot_request()
            if request is not None:
                requests.append((job, request[0], request[1]))
        if not requests:
            return
        with _RPC:
            if self.stop.is_set():
                return
            try:
                snapshot = self.client.Jobs.load(
                    ids=sorted({number for _, number, _ in requests})
                )
            except Exception as error:  # noqa: BLE001
                for job, _, _ in requests:
                    job.cancel_snapshot_mark(error=error)
                return
            for job, number, expected in requests:
                if self.stop.is_set():
                    return
                if not job.cancel_snapshot_ready(
                    number, expected, snapshot.get(number), None
                ):
                    continue
                try:
                    self.client.Job(number).cancel()
                except Exception as error:  # noqa: BLE001
                    job.cancel_snapshot_mark(error=error)
                else:
                    job.cancel_snapshot_mark()

    def poll(self) -> None:
        """Read native state under the RPC lock, then handle files outside it."""
        if self.stop.is_set():
            return
        with _RPC:
            pending = self.jobs.copy()
        self._retry_cancellations(pending)
        if self.stop.is_set():
            return
        active = [key for key, (job, _) in pending.items() if not job.is_completed()]
        with _RPC:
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
        with _RPC:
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
        working_directory: Path | None = None,
        runtime: RuntimeHandle | None = None,
    ) -> None:
        self.accounting = accounting
        self.report_progress = report_progress
        self.notify_capacity_changed = notify_capacity_changed
        self.export = export
        self.launcher = launcher or []
        self.runtime = runtime
        self._prepared: PreparedRuntime | None = None
        self.worker = worker
        self.directory = directory
        self.options = options
        self.grace = grace
        self.working_directory = Path(
            working_directory if working_directory is not None else Path.cwd()
        ).resolve()
        self.running_ids: set[int | str] = set()
        self._lock = Lock()
        self._closed = False
        self.monitor = monitor
        monitor.acquire()

    def initialize(self) -> None:
        """Prepare shared storage and any lazy runtime before submissions."""
        if self.runtime is not None:
            self._prepared = self.runtime.prepare()
        _ensure_private_directory(self.directory)
        self.monitor.initialize()

    def _environment(self) -> dict[str, str]:
        if self.export is None:
            return dict(os.environ)
        missing = [key for key in self.export if key not in os.environ]
        if missing:
            msg = f"Slurm export variables are not set: {', '.join(missing)}."
            raise ValueError(msg)
        return {key: os.environ[key] for key in self.export}

    def submit(self, task: PTask, argument: PTask) -> SlurmJob:
        """Serialize before submission so compute nodes never read partial input."""
        environment = self._environment()
        publish = (
            partial(self.report_progress, task.signature)
            if self.report_progress
            else None
        )
        if publish:
            publish(TaskProgress(TaskExecutionStatus.STAGING))
        options = job_options(task, self.options)
        environment["PYTASK_SLURM_WORKER"] = "1"
        environment["SLURM_CPUS_PER_TASK"] = str(options.get("cpus_per_task", 1))
        launch = plan_launch(self._prepared, self.working_directory, environment)
        environment.update(launch.environment)
        directory = Path(mkdtemp(dir=self.directory))
        name = _make_job_name(directory.name, task.name)
        record = {
            "name": name,
            "task": task.name,
            "state": "SUBMITTING",
            "created_at": time(),
        }
        try:
            write_invocation(directory, launch.bootstrap, self.worker, argument)
            command = shlex.join(
                [*self.launcher, *launch.process_command, str(directory)]
            )
        except BaseException:
            _remove_directory(directory)
            raise
        with _RPC:
            try:
                description = self.monitor.client.JobSubmitDescription(
                    name=name,
                    script=f"#!/bin/sh\nexec {command}\n",
                    working_directory=launch.bootstrap.working_directory,
                    standard_output=str(directory / "job.log"),
                    environment=environment,
                    is_requeueable=False,
                    **options,
                )
                # If the reply is lost, the unique name is the only way to find it.
                _write_record(directory, record)
            except BaseException:
                _remove_directory(directory)
                raise
            try:
                number = description.submit()
            except (TypeError, ValueError, SlurmSubmissionError):
                # Submission failed before a job could be queued.
                _remove_directory(directory)
                raise
            except Exception as error:
                msg = (
                    f"Slurm submission could not be confirmed: {error}. "
                    f"Job {name!r} may still be running. Check before retrying. "
                    f"Job files: {directory}"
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
            self.monitor.jobs[job.identity] = (job, self.grace)
        return job

    def shutdown(self) -> None:
        """Release this route's interest in the monitor."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self.monitor.release()

    def capacity(self, n_workers: int, max_pending: int | None) -> Capacity:
        """Free pending slots for running jobs while retaining their worker slots.

        ``len`` of the shared set is atomic under the interpreter GIL; no
        iteration occurs here.
        """
        if max_pending is None:
            return Capacity.fixed(n_workers)
        limit = min(n_workers, max_pending + len(self.running_ids))
        return Capacity(Resources(n_workers), Resources(limit))
