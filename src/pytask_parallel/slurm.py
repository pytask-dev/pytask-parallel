"""Compatibility facade for the shared-filesystem Slurm executor.

The Slurm implementation is split by responsibility:

- :mod:`pytask_parallel.slurm_cli` runs bounded CLI commands and owns client state.
- :mod:`pytask_parallel.slurm_recovery` validates work directories and reconciles
  previous job records with the controller and accounting.
- :mod:`pytask_parallel.slurm_options` translates task resources into job options.
- :mod:`pytask_parallel.slurm_monitor` tracks job futures and controller state.
- :mod:`pytask_parallel.slurm_submission` stages and submits individual jobs.
- :mod:`pytask_parallel.slurm_backend` binds a resource profile to a monitor.

Public names remain importable from ``pytask_parallel.slurm`` for compatibility.
"""

from __future__ import annotations

import shutil
import stat
from collections import deque
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass
from dataclasses import field
from functools import partial
from pathlib import Path
from tempfile import NamedTemporaryFile
from tempfile import mkdtemp
from threading import Condition
from threading import Event
from threading import Lock
from threading import RLock
from threading import Thread
from threading import current_thread
from time import monotonic

import cloudpickle

from pytask_parallel.slurm_backend import SlurmBackend
from pytask_parallel.slurm_cli import SLURM_RPC
from pytask_parallel.slurm_cli import SlurmCLI
from pytask_parallel.slurm_cli import SlurmCommandError
from pytask_parallel.slurm_cli import SlurmDatabase
from pytask_parallel.slurm_cli import SlurmJobFilter
from pytask_parallel.slurm_cli import SlurmJobInfo
from pytask_parallel.slurm_cli import SlurmSubmissionError
from pytask_parallel.slurm_cli import _get_slurm_client
from pytask_parallel.slurm_cli import _get_slurm_db
from pytask_parallel.slurm_cli import _make_job_name
from pytask_parallel.slurm_cli import _normalize_job_name
from pytask_parallel.slurm_cli import _same_job_name
from pytask_parallel.slurm_cli import configure_slurm_timeouts
from pytask_parallel.slurm_cli import get_slurm_client
from pytask_parallel.slurm_cli import get_slurm_db
from pytask_parallel.slurm_cli import make_job_name
from pytask_parallel.slurm_cli import normalize_job_name
from pytask_parallel.slurm_cli import reset_slurm_client
from pytask_parallel.slurm_cli import same_job_name
from pytask_parallel.slurm_monitor import _MAX_STATUS_INTERVAL
from pytask_parallel.slurm_monitor import _PROGRESS
from pytask_parallel.slurm_monitor import SlurmJob
from pytask_parallel.slurm_monitor import SlurmMonitor
from pytask_parallel.slurm_monitor import _StatusObservation
from pytask_parallel.slurm_options import _FIELDS
from pytask_parallel.slurm_options import job_options
from pytask_parallel.slurm_options import task_resources
from pytask_parallel.slurm_options import validate_job_options
from pytask_parallel.slurm_recovery import FAILED_STATES
from pytask_parallel.slurm_recovery import TERMINAL_STATES
from pytask_parallel.slurm_recovery import _check_records
from pytask_parallel.slurm_recovery import _history_ids
from pytask_parallel.slurm_recovery import _history_names
from pytask_parallel.slurm_recovery import _history_rows
from pytask_parallel.slurm_recovery import _record_created_at
from pytask_parallel.slurm_recovery import _unfinished_records
from pytask_parallel.slurm_recovery import _work_dir_components
from pytask_parallel.slurm_recovery import check_previous_jobs
from pytask_parallel.slurm_recovery import ensure_private_directory
from pytask_parallel.slurm_recovery import history
from pytask_parallel.slurm_recovery import read_job_record
from pytask_parallel.slurm_recovery import read_regular_bytes
from pytask_parallel.slurm_recovery import remove_directory
from pytask_parallel.slurm_recovery import validate_work_dir
from pytask_parallel.slurm_recovery import write_record
from pytask_parallel.slurm_submission import job_environment
from pytask_parallel.slurm_submission import submit_task
from pytask_parallel.workers.bootstrap import plan_launch

_RPC = SLURM_RPC
_read_job_record = read_job_record
_read_regular_bytes = read_regular_bytes
_FAILURES = FAILED_STATES
_TERMINAL = TERMINAL_STATES
_write_record = write_record
_remove_directory = remove_directory
_ensure_private_directory = ensure_private_directory
_history = history

__all__ = [
    "FAILED_STATES",
    "SLURM_RPC",
    "TERMINAL_STATES",
    "_FAILURES",
    "_FIELDS",
    "_MAX_STATUS_INTERVAL",
    "_PROGRESS",
    "_RPC",
    "_TERMINAL",
    "SlurmBackend",
    "SlurmCLI",
    "SlurmCommandError",
    "SlurmDatabase",
    "SlurmJob",
    "SlurmJobFilter",
    "SlurmJobInfo",
    "SlurmMonitor",
    "SlurmSubmissionError",
    "_StatusObservation",
    "_check_records",
    "_ensure_private_directory",
    "_get_slurm_client",
    "_get_slurm_db",
    "_history",
    "_history_ids",
    "_history_names",
    "_history_rows",
    "_make_job_name",
    "_normalize_job_name",
    "_read_job_record",
    "_read_regular_bytes",
    "_record_created_at",
    "_remove_directory",
    "_same_job_name",
    "_unfinished_records",
    "_work_dir_components",
    "_write_record",
    "check_previous_jobs",
    "cloudpickle",
    "configure_slurm_timeouts",
    "ensure_private_directory",
    "get_slurm_client",
    "get_slurm_db",
    "history",
    "job_environment",
    "job_options",
    "make_job_name",
    "monotonic",
    "normalize_job_name",
    "plan_launch",
    "read_job_record",
    "read_regular_bytes",
    "remove_directory",
    "reset_slurm_client",
    "same_job_name",
    "shutil",
    "submit_task",
    "task_resources",
    "validate_job_options",
    "validate_work_dir",
    "write_record",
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


def _read_job_record(path: Path, *, kind: str = "job record") -> dict[str, Any] | None:
    data = _read_regular_bytes(path, kind)
    if data is None:
        return None
    try:
        record = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        msg = f"Unreadable Slurm {kind} {path}."
        raise ExecutionStateUnknownError(msg) from error
    if not isinstance(record, dict):
        msg = f"Invalid Slurm {kind} in {path}."
        raise ExecutionStateUnknownError(msg)
    return record


def stopped_state(directory: Path) -> tuple[str, list[str], str | None]:
    """Classify a persistent worker stopped marker as missing, valid or invalid."""
    path = directory / "stopped"
    try:
        raw = _read_regular_bytes(path, "stopped marker")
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


@dataclass(frozen=True)
class _RecordMeta:
    """Validated scheduling fields from a job record."""

    name: str
    state: str
    number: int | None
    created_at: float
    array_task_id: int | None
    array_size: int | None


def _record_meta(record: dict[str, Any], path: Path) -> _RecordMeta:
    name = record.get("name")
    number = record.get("job_id")
    state = record.get("state")
    created = record.get("created_at")
    array_task_id = record.get("array_task_id")
    array_size = record.get("array_size")
    valid_created = created is None or (
        type(created) in (int, float) and math.isfinite(created) and created >= 0
    )
    if (
        not isinstance(name, str)
        or not name
        or "\x00" in name
        or (number is not None and (type(number) is not int or number <= 0))
        or not isinstance(state, str)
        or not state.strip()
        or not valid_created
    ):
        msg = f"Invalid Slurm job record in {path}."
        raise ExecutionStateUnknownError(msg)
    if (array_task_id is None) != (array_size is None):
        msg = f"Invalid Slurm job record in {path}."
        raise ExecutionStateUnknownError(msg)
    if array_task_id is not None and (
        type(array_task_id) is not int
        or type(array_size) is not int
        or array_task_id <= 0
        or array_size <= 0
        or array_task_id > array_size
    ):
        msg = f"Invalid Slurm job record in {path}."
        raise ExecutionStateUnknownError(msg)
    return _RecordMeta(
        name=name,
        state=state,
        number=number,
        created_at=_record_created_at(record, path),
        array_task_id=array_task_id,
        array_size=array_size,
    )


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


def _remove_directory(directory: Path) -> bool:
    try:
        shutil.rmtree(directory)
    except FileNotFoundError:
        return True
    except OSError as error:
        logging.getLogger(__name__).warning(
            "Cannot remove Slurm job directory %s: %s", directory, error
        )
        return False
    return True


def _record_created_at(record: dict[str, Any], path: Path) -> float:
    created = record.get("created_at")
    if type(created) is int or type(created) is float:
        return float(created)
    try:
        return path.stat().st_mtime
    except OSError:
        return 0.0


@dataclass(frozen=True)
class _PriorJob:
    """One unfinished record from a previous coordinator."""

    name: str
    number: int | None
    path: Path
    created_at: float
    array_task_id: int | None = None

    @property
    def identity(self) -> str:
        if self.array_task_id is not None:
            return f"{self.name}[{self.array_task_id}]"
        return self.name

    @property
    def display(self) -> str:
        if self.number is None:
            return self.identity
        return f"{self.number} ({self.identity})"


def _waiting_matches(indices: str, index: int) -> bool:
    """Match one element against grouped pending rows such as 1,3-5:2%2."""
    for part in indices.partition("%")[0].split(","):
        range_text, _, step_text = part.partition(":")
        if step_text and (not step_text.isdecimal() or int(step_text) <= 0):
            continue
        step = int(step_text) if step_text else 1
        left, separator, right = range_text.partition("-")
        if not left.isdecimal():
            continue
        if separator:
            if not right.isdecimal():
                continue
            start, end = int(left), int(right)
        else:
            start = end = int(left)
        if start <= index <= end and (index - start) % step == 0:
            return True
    return False


def _array_row_identity(key: object, row: object) -> tuple[int | None, int | None]:
    array_id = getattr(row, "array_id", None)
    if type(array_id) is not int:
        array_id = None
    task_id = getattr(row, "array_task_id", None)
    if type(task_id) is not int:
        task_id = None
    if isinstance(key, str) and "_" in key:
        base, suffix = key.split("_", 1)
        if array_id is None and base.isdecimal():
            array_id = int(base)
        suffix = suffix.strip("[]")
        if task_id is None and suffix.isdecimal():
            task_id = int(suffix)
    return array_id, task_id


def _array_rows(
    rows: dict[int | str, Any],
) -> list[tuple[object, object, int | None, int | None]]:
    result = []
    for key, row in rows.items():
        array_id = getattr(row, "array_id", None)
        task_id = getattr(row, "array_task_id", None)
        waiting = getattr(row, "array_tasks_waiting", None)
        if (
            array_id is not None
            or task_id is not None
            or waiting is not None
            or isinstance(key, str)
        ):
            inferred_id, inferred_task = _array_row_identity(key, row)
            result.append((key, row, inferred_id, inferred_task))
    return result


def _find_array_state(
    rows: dict[int | str, Any],
    number: int | None,
    index: int,
    expected: str | None,
) -> tuple[str | None, str | None]:
    """Resolve an array element from exact rows or compressed pending ranges."""
    pending: list[object] = []
    for _, row, array_id, task_id in _array_rows(rows):
        actual_name = getattr(row, "name", None)
        if not _same_job_name(expected, actual_name):
            continue
        if number is not None and array_id is not None and array_id != number:
            continue
        if task_id == index:
            state = getattr(row, "state", None)
            reason = getattr(row, "state_reason", None) if state == "PENDING" else None
            return state, reason
        waiting = getattr(row, "array_tasks_waiting", None)
        if isinstance(waiting, str) and _waiting_matches(waiting, index):
            pending.append(row)
    if pending:
        row = pending[0]
        return "PENDING", getattr(row, "state_reason", None)
    return None, None


def _find_array_row(
    rows: dict[int | str, Any], number: int, index: int
) -> object | None:
    """Locate a controller row for one element, ignoring names for verification."""
    pending = None
    for _, row, array_id, task_id in _array_rows(rows):
        if array_id is not None and array_id != number:
            continue
        if task_id == index:
            return row
        waiting = getattr(row, "array_tasks_waiting", None)
        if isinstance(waiting, str) and _waiting_matches(waiting, index):
            pending = row
    return pending


def _unfinished_records(directory: Path) -> dict[str, _PriorJob]:  # noqa: C901
    """Read only diagnostic JSON. An interrupted submit may have no numeric ID."""
    records: dict[str, _PriorJob] = {}
    try:
        children = list(directory.iterdir())
    except FileNotFoundError:
        return records
    except OSError as error:
        msg = f"Unreadable Slurm job directory {directory}: {error}"
        raise ExecutionStateUnknownError(msg) from error
    names: dict[str, tuple[int | None, int | None]] = {}
    numbers: dict[str, int] = {}
    seen_identities: set[tuple[str, int | None]] = set()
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
        meta = _record_meta(record, path)
        previous = names.get(meta.name)
        current_shape = (meta.array_size, meta.array_task_id is not None)
        if previous is not None and previous != current_shape:
            msg = f"Invalid Slurm job record in {path}."
            raise ExecutionStateUnknownError(msg)
        existing_number = numbers.get(meta.name)
        if (
            existing_number is not None
            and meta.number is not None
            and existing_number != meta.number
        ):
            msg = f"Invalid Slurm job record in {path}."
            raise ExecutionStateUnknownError(msg)
        identity_key = (meta.name, meta.array_task_id)
        if identity_key in seen_identities:
            msg = f"Invalid Slurm job record in {path}."
            raise ExecutionStateUnknownError(msg)
        seen_identities.add(identity_key)
        names[meta.name] = current_shape
        if meta.number is not None:
            numbers[meta.name] = meta.number
        if meta.state in _TERMINAL:
            continue
        if record.get("kind") == "allocation" and stopped_state(child)[0] == "valid":
            continue
        item = _PriorJob(
            meta.name,
            meta.number,
            path,
            meta.created_at,
            meta.array_task_id,
        )
        records[item.identity] = item
    return records


def check_previous_jobs(
    directory: Path, *, accounting: bool, reconcile: str = "check"
) -> None:
    """Check prior submissions before the coordinator dispatches any task."""
    validate_work_dir(directory)
    try:
        if reconcile == "clean":
            from pytask_parallel.slurm_admin import reconcile_jobs  # noqa: PLC0415

            report = reconcile_jobs(
                directory,
                accounting=accounting,
                action="clean",
                client=_get_slurm_client(),
            )
            for entry in report["jobs"]:
                if entry["classification"] in {
                    "terminal_with_result",
                    "terminal_without_result",
                }:
                    logging.getLogger(__name__).info(
                        "Reconciled Slurm record %s: %s",
                        entry.get("directory"),
                        entry["classification"],
                    )
        records = _unfinished_records(directory)
        if records:
            with _RPC:
                _check_records(records, accounting=accounting)
    except ExecutionStateUnknownError as error:
        # The build catches execution errors after their diagnostics are emitted.
        console.print(str(error), markup=False, style="red")
        raise


def _match_record_rows(  # noqa: C901, PLR0912
    records: dict[str, _PriorJob],
    rows: dict[int | str, Any],
) -> tuple[set[str], dict[str, tuple[int | None, str | None]]]:
    """Return resolved terminal records and active record details."""
    terminal: set[str] = set()
    active: dict[str, tuple[int | None, str | None]] = {}
    normal_rows = []
    for key, row in rows.items():
        array_id = getattr(row, "array_id", None)
        task_id = getattr(row, "array_task_id", None)
        waiting = getattr(row, "array_tasks_waiting", None)
        if (
            array_id is None
            and task_id is None
            and waiting is None
            and not isinstance(key, str)
        ):
            normal_rows.append((key, row))
    for identity, record in records.items():
        if record.array_task_id is not None:
            state, _ = _find_array_state(
                rows, record.number, record.array_task_id, record.name
            )
            if state is None:
                continue
            if state not in _TERMINAL:
                active[identity] = (record.number, state)
            else:
                terminal.add(identity)
            continue
        matched_rows: list[tuple[int | None, object]] = []
        if record.number is not None:
            row = rows.get(record.number)
            if row is not None and _same_job_name(
                record.name, getattr(row, "name", None)
            ):
                matched_rows.append((record.number, row))
        else:
            for key, row in normal_rows:
                if not isinstance(key, int):
                    continue
                if _same_job_name(record.name, getattr(row, "name", None)):
                    matched_rows.append((key, row))
        if not matched_rows:
            continue
        nonterminal = [
            (number, getattr(row, "state", None))
            for number, row in matched_rows
            if getattr(row, "state", None) not in _TERMINAL
        ]
        if nonterminal:
            active[identity] = nonterminal[0]
        else:
            terminal.add(identity)
    return terminal, active


def _check_records(  # noqa: C901, PLR0912
    records: dict[str, _PriorJob], *, accounting: bool
) -> None:
    controller_error = None
    try:
        ids = sorted(
            {record.number for record in records.values() if record.number is not None}
        )
        names = sorted(
            {record.name for record in records.values() if record.number is None}
        )
        rows = _get_slurm_client().Jobs.load(ids=ids or None, names=names or None)
    except Exception as error:  # noqa: BLE001
        controller_error = error
        logging.getLogger(__name__).warning(
            "Cannot query Slurm controller for earlier jobs: %s", error
        )
        rows = {}

    terminal, active = _match_record_rows(records, rows)
    if active:
        identity = min(active)
        record = records[identity]
        number, state = active[identity]
        msg = (
            f"Earlier Slurm job {number} ({record.name}) is {state}. "
            f"Check {record.path} before restarting."
        )
        raise ExecutionStateUnknownError(msg)
    for identity in terminal:
        del records[identity]

    accounting_error = None
    if accounting:
        normal_missing = [
            (record.number, record.name, record.created_at)
            for record in records.values()
            if record.array_task_id is None
        ]
        history: dict[tuple[int | None, str], str] = {}
        if normal_missing:
            history, accounting_error = _history(normal_missing)
        for number, name in history:
            for identity, record in list(records.items()):
                if record.name == name and (number is None or record.number == number):
                    del records[identity]
        array_missing = [
            record for record in records.values() if record.array_task_id is not None
        ]
        if array_missing:
            array_history, array_error = _history_array(array_missing)
            accounting_error = accounting_error or array_error
            for identity in array_history:
                records.pop(identity, None)
    if records:
        record = next(iter(records.values()))
        details = []
        if controller_error is not None:
            details.append(f"Controller query failed: {controller_error}.")
        if accounting_error is not None:
            details.append(f"Accounting query failed: {accounting_error}.")
        detail = f" {' '.join(details)}" if details else ""
        msg = (
            f"Cannot confirm earlier Slurm job {record.display} stopped.{detail} "
            f"Verify {record.path} before restarting."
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
        results = {}
        for n, name in pairs:
            row = rows.get(n)
            if (
                row is not None
                and _same_job_name(name, getattr(row, "name", None))
                and row.state in _TERMINAL
            ):
                results[(n, name)] = row.state
        return results, None  # noqa: TRY300
    except Exception as error:  # noqa: BLE001
        logging.getLogger(__name__).warning("Slurm accounting unavailable: %s", error)
        return {}, error


def _history_array(  # noqa: C901, PLR0912, PLR0915
    records: Sequence[_PriorJob],
    *,
    db: SlurmDatabase | None = None,
) -> tuple[dict[str, str], Exception | None]:
    """Check terminal accounting rows for submitted array elements."""
    if not records:
        return {}, None
    try:
        database = db if db is not None else _get_slurm_db()
    except Exception as error:  # noqa: BLE001
        logging.getLogger(__name__).warning("Slurm accounting unavailable: %s", error)
        return {}, error
    results: dict[str, str] = {}
    errors: list[Exception] = []
    id_records = [record for record in records if record.number is not None]
    if id_records:
        try:
            rows = database.Jobs.load(
                database.JobFilter(
                    ids=sorted(
                        {record.number for record in id_records if record.number}
                    )
                )
            )
        except Exception as error:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                "Slurm accounting unavailable: %s", error
            )
            errors.append(error)
        else:
            for record in id_records:
                for key, row in rows.items():
                    array_id, task_id = _array_row_identity(key, row)
                    if array_id is None:
                        array_id = key if isinstance(key, int) else None
                    if (
                        array_id == record.number
                        and task_id == record.array_task_id
                        and _same_job_name(record.name, getattr(row, "name", None))
                        and getattr(row, "state", None) in _TERMINAL
                    ):
                        results[record.identity] = row.state
                        break
    name_records = [record for record in records if record.number is None]
    if name_records:
        kwargs: dict[str, Any] = {
            "names": sorted({record.name for record in name_records})
        }
        timestamps = [
            record.created_at
            for record in name_records
            if record.created_at is not None
        ]
        if timestamps:
            kwargs["start_time"] = max(0, int(min(timestamps)) - 60)
        try:
            rows = database.Jobs.load(database.JobFilter(**kwargs))
        except Exception as error:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                "Slurm accounting unavailable: %s", error
            )
            errors.append(error)
        else:
            for record in name_records:
                candidates: dict[tuple[object, object], str] = {}
                same_name_rows = 0
                for key, row in rows.items():
                    if not _same_job_name(record.name, getattr(row, "name", None)):
                        continue
                    same_name_rows += 1
                    state = getattr(row, "state", None)
                    if state not in _TERMINAL:
                        continue
                    array_id, task_id = _array_row_identity(key, row)
                    if task_id != record.array_task_id:
                        continue
                    submit_time = getattr(row, "submit_time", None)
                    if (
                        submit_time is not None
                        and record.created_at is not None
                        and submit_time < record.created_at - 60
                    ):
                        continue
                    candidates[(array_id, key)] = state
                if len(candidates) == 1:
                    results[record.identity] = next(iter(candidates.values()))
                elif len(candidates) > 1:
                    errors.append(
                        ValueError(
                            "ambiguous accounting rows for ID-less Slurm array "
                            f"record {record.name}[{record.array_task_id}]"
                        )
                    )
                elif same_name_rows:
                    errors.append(
                        ValueError(
                            "accounting lacks element identity for ID-less Slurm "
                            f"array record {record.name}[{record.array_task_id}]"
                        )
                    )
    if errors:
        return results, errors[0]
    return results, None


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
    for resource, field_name in _FIELDS.items():
        for key in (resource, field_name):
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


def _write_record(
    directory: Path, fields: dict[str, Any], *, filename: str = "job.json"
) -> None:
    temp_path = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=directory,
            prefix=f".{filename}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temp_path = Path(temporary.name)
            temporary.write(json.dumps(fields, default=str))
            temporary.flush()
            os.fsync(temporary.fileno())
        temp_path.replace(directory / filename)
    except BaseException:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise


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
            if self.publish is None or state in _FAILURES:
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
                _write_record(self.directory, updated, filename=self.record_filename)
            except Exception as error:  # noqa: BLE001
                logging.getLogger(__name__).warning(
                    "Cannot record Slurm job %s for %s: %s",
                    self.number,
                    updated.get("task", "<unknown>"),
                    error,
                )

    def cancel(self) -> bool:
        """Request cancellation and let the monitor retry until confirmed."""
        batcher = self.batcher
        if batcher is not None and not self.submitted:
            return batcher.cancel_job(self)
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
                    if self.index is not None:
                        rows = self.client.Jobs.load(ids=[self.number])
                        current = _find_array_row(rows, self.number, self.index)
                    else:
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
                    state, reason = _find_array_state(snapshot, number, index, expected)
                    states[key] = state
                    if reason is not None:
                        reasons[key] = reason
                else:
                    row = snapshot.get(number)
                    if row is not None and _same_job_name(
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
            history, accounting_error = _history(missing_normal)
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
                    and (number, expected) in history
                ):
                    states[key] = history[(number, expected)]
            missing_array = [
                _PriorJob(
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
                array_history, array_error = _history_array(missing_array)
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
        requests: list[tuple[SlurmJob, int, str | None, int | None]] = []
        for job, _ in pending.values():
            request = job.cancel_snapshot_request()
            if request is not None:
                requests.append((job, request[0], request[1], request[2]))
        if not requests:
            return
        with _RPC:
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
                    _find_array_row(snapshot, number, index)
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


def _array_script(
    jobs: Sequence[SlurmJob],
    process_command: tuple[str, ...],
    launcher: Sequence[str],
) -> str:
    """Map each Slurm array task ID to its private payload directory."""
    lines = [
        "#!/bin/sh",
        'case "${SLURM_ARRAY_TASK_ID:-1}" in',
    ]
    for index, job in enumerate(jobs, 1):
        lines.append(f"{index}) dir={shlex.quote(str(job.directory))} ;;")
    lines.extend(
        [
            '*) echo "Unknown Slurm array task id" >&2; exit 2 ;;',
            "esac",
        ]
    )
    prefix = shlex.join([*launcher, *process_command])
    lines.append(f'exec {prefix} "$dir" >"$dir/job.log" 2>&1')
    return "\n".join(lines) + "\n"


@dataclass(frozen=True)
class _StagedSubmission:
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


def _canonical(value: Any) -> Any:  # noqa: ANN401
    if isinstance(value, dict):
        return tuple(sorted((str(k), _canonical(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(_canonical(v) for v in value)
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
        self._clock = clock if clock is not None else monotonic
        self._times: deque[float] = deque()

    def delay(self, now: float | None = None) -> float:
        """Return seconds until the next submission is allowed."""
        current = self._clock() if now is None else now
        if self.max_submissions is not None:
            while self._times and current - self._times[0] >= self.window:
                self._times.popleft()
            if len(self._times) >= self.max_submissions:
                return max(0.0, self._times[0] + self.window - current)
        if (
            self.min_interval > 0
            and self._times
            and self._times[-1] + self.min_interval > current
        ):
            return self._times[-1] + self.min_interval - current
        return 0.0

    def can_submit(self, now: float | None = None) -> bool:
        """Report whether one submission is allowed without recording it."""
        return self.delay(now) <= 0

    def record(self, now: float | None = None) -> None:
        """Record one completed submission attempt."""
        current = self._clock() if now is None else now
        self._times.append(current)
        if self.max_submissions is None or (len(self._times) > self.max_submissions):
            while len(self._times) > max(1, self.max_submissions or 1):
                self._times.popleft()
        if self.min_interval > 0 and self._times:
            cutoff = current - max(self.window, self.min_interval) - 1.0
            while self._times and self._times[0] < cutoff:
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


class _SubmissionManager:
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

    def submit(self, job: SlurmJob, staged: _StagedSubmission) -> None:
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
                        monotonic() + self.batch_window if self.array_size > 1 else 0.0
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
            _remove_directory(job.directory)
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
        Future.cancel(job)
        job.set_running_or_notify_cancel()

    def cancel_job(self, job: SlurmJob) -> bool:
        """Cancel before the sbatch call, or defer while submission is in flight."""
        with self.condition:
            group = getattr(job, "_batch_group", None)
            if group is not None and group.sending:
                job.requested = True
                if job.cancel_since is None:
                    job.cancel_since = monotonic()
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
                job.cancel_since = monotonic()
        _remove_directory(job.directory)
        self._cancel_before_submit(job)
        return True

    def _element_done(self, group: _BatchGroup, _future: Future[TaskResult]) -> None:
        with self.condition:
            group.remaining -= 1
            if group.remaining <= 0 and group.counted_array:
                self._active_arrays = max(0, self._active_arrays - 1)
            self.condition.notify_all()

    def _track_array(self, group: _BatchGroup) -> None:
        with self.condition:
            group.counted_array = True
            group.remaining = len(group.jobs)
            self._active_arrays += 1
        for job in group.jobs:
            job.add_done_callback(partial(self._element_done, group))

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
            _remove_directory(job.directory)
            job.fail(message, unknown=True)

    def _next_group_locked(self, now: float) -> tuple[_BatchGroup | None, float | None]:
        wait_until: float | None = None
        limited = not (self._drain or self._closing)
        for index, candidate in enumerate(list(self._ready)):
            jobs = [job for job in candidate.jobs if not job.done()]
            candidate.jobs = jobs
            if not jobs:
                del self._ready[index]
                continue
            if (
                limited
                and len(jobs) > 1
                and self.max_pending_arrays is not None
                and self._active_arrays >= self.max_pending_arrays
            ):
                continue
            delay = self.limiter.delay(now) if limited else 0.0
            if delay > 0:
                target = now + delay
                wait_until = target if wait_until is None else min(wait_until, target)
                continue
            del self._ready[index]
            if limited:
                self.limiter.record(now)
            return candidate, wait_until
        return None, wait_until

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
                    now = monotonic()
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
            try:
                outcome = self.backend._send_group(jobs)  # noqa: SLF001
            except Exception:
                logging.getLogger(__name__).exception(
                    "Unexpected Slurm batch submission failure"
                )
                outcome = "ambiguous"
            pending_groups: list[_BatchGroup] = []
            message = ""
            with self.condition:
                if outcome == "ambiguous":
                    message = getattr(
                        self.backend,
                        "_submission_uncertain",
                        "Slurm submission state is unknown.",
                    )
                    self._uncertain = message
                    pending_groups = [*self._open.values(), *self._ready]
                    self._open.clear()
                    self._ready.clear()
                elif outcome == "ok" and len(jobs) > 1:
                    self._track_array(group)
            if outcome == "ambiguous":
                self._fail_unsubmitted(pending_groups, message)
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
            deadline = monotonic() + 10.0
            while (
                self._ready or self._open or self._sending
            ) and monotonic() < deadline:
                self.condition.wait(timeout=0.05)
            self._drain = False
            self.condition.notify_all()

    def close(self) -> None:
        """Drain buffered tasks, then stop the submission thread."""
        with self.condition:
            self._closing = True
            self._move_deadlines_locked(monotonic())
            self._open.clear()
            self.condition.notify_all()
            deadline = monotonic() + 10.0
            while (
                (self._ready or self._sending)
                and not self._stopped
                and monotonic() < deadline
            ):
                self.condition.wait(timeout=0.05)
            self.condition.notify_all()
            thread = self._thread
        if thread is not None and thread is not current_thread():
            thread.join(timeout=10.0)
            if not thread.is_alive():
                with self.condition:
                    self._stopped = True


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
        array_size: int = 1,
        batch_window: float = 0.05,
        array_concurrency: int | None = None,
        max_submissions: int | None = None,
        submission_window: float = 60.0,
        min_submission_interval: float = 0.0,
        max_pending_arrays: int | None = None,
        allocation: str = "per_task",
        max_tasks_per_allocation: int | None = None,
        allocation_idle_timeout: float = 300.0,
        allocation_teardown_timeout: float = 10.0,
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
        self.array_size = array_size
        self.batch_window = batch_window
        self.array_concurrency = array_concurrency
        self.max_pending_arrays = max_pending_arrays
        self.allocation = allocation
        self.max_tasks_per_allocation = max_tasks_per_allocation
        self.allocation_idle_timeout = allocation_idle_timeout
        self.allocation_teardown_timeout = allocation_teardown_timeout
        self._submission_uncertain: str | None = None
        self._manager: _SubmissionManager | None = None
        self._persistent: Any = None
        limiter = SubmissionLimiter(
            max_submissions=max_submissions,
            window=submission_window,
            min_interval=min_submission_interval,
        )
        if allocation == "persistent":
            import pytask_parallel.slurm_persistent as persistent  # noqa: PLC0415

            self._persistent = persistent.PersistentManager(
                self,
                max_tasks=max_tasks_per_allocation,
                idle_timeout=allocation_idle_timeout,
                teardown_timeout=allocation_teardown_timeout,
                limiter=limiter,
            )
        elif (
            array_size > 1 or max_submissions is not None or min_submission_interval > 0
        ):
            self._manager = _SubmissionManager(
                self,
                array_size=array_size,
                batch_window=batch_window,
                array_concurrency=array_concurrency,
                max_pending_arrays=max_pending_arrays,
                limiter=limiter,
            )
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

    def _stage(
        self, task: PTask, argument: PTask
    ) -> tuple[
        Path,
        dict[str, Any],
        dict[str, str],
        Any,
        Callable[[TaskProgress], None] | None,
    ]:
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
        try:
            write_invocation(
                directory,
                launch.bootstrap,
                self.worker,
                argument,
                persistent=self.allocation == "persistent",
            )
        except BaseException:
            _remove_directory(directory)
            raise
        return directory, options, environment, launch, publish

    def _new_job(
        self, directory: Path, publish: Callable[[TaskProgress], None] | None
    ) -> SlurmJob:
        job = SlurmJob(self.monitor.client, 0, directory)
        job.publish = publish
        job.running_ids = self.running_ids
        job.notify_capacity_changed = self.notify_capacity_changed
        job.accounting = self.accounting
        return job

    def submit(self, task: PTask, argument: PTask) -> SlurmJob:
        """Serialize before submission so compute nodes never read partial input."""
        directory, options, environment, launch, publish = self._stage(task, argument)
        if self._persistent is not None:
            return self._persistent.submit(
                task, argument, directory, options, environment, launch, publish
            )
        if self._manager is not None:
            resources = tuple(
                sorted(
                    (str(key), value) for key, value in get_task_resources(task).items()
                )
            )
            priority = tuple(
                marker.name
                for marker in getattr(task, "markers", ())
                if marker.name in ("try_first", "try_last")
            )
            key = (
                _canonical(options),
                _canonical(resources),
                priority,
                _canonical(environment),
                launch.process_command,
                tuple(self.launcher),
                launch.bootstrap.working_directory,
            )
            staged = _StagedSubmission(
                directory=directory,
                task_name=task.name,
                options=options,
                environment=environment,
                process_command=launch.process_command,
                launcher=list(self.launcher),
                working_directory=launch.bootstrap.working_directory,
                resources=resources,
                priority=priority,
                key=key,
            )
            job = self._new_job(directory, publish)
            try:
                self._manager.submit(job, staged)
            except BaseException:
                _remove_directory(directory)
                raise
            return job
        name = _make_job_name(directory.name, task.name)
        record = {
            "name": name,
            "task": task.name,
            "state": "SUBMITTING",
            "created_at": time(),
        }
        try:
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
        job = self._new_job(directory, publish)
        job.number = number
        job.report_state("SUBMITTED")
        job.record = record
        job.record_state(job_id=number, state="SUBMITTED")
        with _RPC:
            self.monitor.jobs[job.identity] = (job, self.grace)
        return job

    def _settle_group_error(self, jobs: list[SlurmJob], error: BaseException) -> None:
        for job in jobs:
            if job.done():
                continue
            if job.requested:
                Future.cancel(job)
                job.set_running_or_notify_cancel()
            else:
                job.set_exception(error)

    def _send_group(self, jobs: Sequence[SlurmJob]) -> str:  # noqa: C901, PLR0912, PLR0915
        """Submit one ordinary job or one array job and settle its futures."""
        self._submission_uncertain = None
        jobs = [job for job in jobs if not job.done()]
        if not jobs:
            return "ok"
        first = jobs[0]
        staged = first._staged  # noqa: SLF001
        if not isinstance(staged, _StagedSubmission):
            msg = "Missing staged Slurm submission data."
            raise TypeError(msg)
        count = len(jobs)
        array = count > 1
        name = _make_job_name(first.directory.name, staged.task_name)
        options = dict(staged.options)
        if array:
            script = _array_script(jobs, staged.process_command, staged.launcher)
            values = {
                "array": (
                    f"1-{count}%{self.array_concurrency}"
                    if self.array_concurrency is not None
                    else f"1-{count}"
                )
            }
            standard_output = str(first.directory / "slurm.log")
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
            "created_at": time(),
        }
        if array:
            base_record["array_size"] = count
        records = []
        for index in range(1, len(jobs) + 1):
            record = dict(base_record)
            if array:
                record["array_task_id"] = index
            records.append(record)
        try:
            with _RPC:
                description = self.monitor.client.JobSubmitDescription(
                    name=name,
                    script=script,
                    working_directory=staged.working_directory,
                    standard_output=standard_output,
                    environment=dict(staged.environment),
                    is_requeueable=False,
                    **options,
                    **values,
                )
                for job, record in zip(jobs, records, strict=True):
                    _write_record(job.directory, record)
        except BaseException as error:  # noqa: BLE001
            for job in jobs:
                _remove_directory(job.directory)
            self._settle_group_error(jobs, error)
            return "definite"
        try:
            with _RPC:
                number = description.submit()
        except (TypeError, ValueError, SlurmSubmissionError) as error:
            for job in jobs:
                _remove_directory(job.directory)
            self._settle_group_error(jobs, error)
            return "definite"
        except Exception as error:  # noqa: BLE001
            files = ", ".join(str(job.directory) for job in jobs)
            message = (
                f"Slurm submission could not be confirmed: {error}. "
                f"Job {name!r} may still be running. Check before retrying. "
                f"Job files: {files}"
            )
            self._submission_uncertain = message
            for job in jobs:
                if not job.done():
                    job.set_exception(ExecutionStateUnknownError(message))
            return "ambiguous"
        with _RPC:
            for index, (job, record) in enumerate(zip(jobs, records, strict=True), 1):
                job.number = number
                job.index = index if array else None
                job.submitted = True
                job.record = record
                job.record_state(job_id=number, state="SUBMITTED")
                job.report_state("SUBMITTED")
                self.monitor.jobs[job.identity] = (job, self.grace)
        for job in jobs:
            job._staged = None  # noqa: SLF001
            if job.requested:
                job.retry_cancel()
        return "ok"

    def flush(self) -> None:
        """Submit buffered tasks now, respecting safety for all modes."""
        if self._manager is not None:
            self._manager.flush()
        elif self._persistent is not None:
            self._persistent.flush()

    def shutdown(self) -> None:
        """Release this route's interest in the monitor."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        if self._manager is not None:
            self._manager.close()
        if self._persistent is not None:
            self._persistent.close()
        close = getattr(self.runtime, "close", None)
        if callable(close):
            close()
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

    def _admin_client(self) -> Any:  # noqa: ANN401
        return getattr(self.monitor, "client", None)

    def inspect_jobs(self, *, accounting: bool | None = None) -> dict[str, Any]:
        """Inspect job records below this backend's work directory."""
        from pytask_parallel.slurm_admin import inspect_jobs  # noqa: PLC0415

        return inspect_jobs(
            self.directory,
            client=self._admin_client(),
            accounting=self.accounting if accounting is None else accounting,
        )

    def reconcile(
        self,
        *,
        action: str = "report",
        accounting: bool | None = None,
    ) -> dict[str, Any]:
        """Classify and optionally clean or archive records safely."""
        from pytask_parallel.slurm_admin import reconcile_jobs  # noqa: PLC0415

        return reconcile_jobs(
            self.directory,
            client=self._admin_client(),
            accounting=self.accounting if accounting is None else accounting,
            action=action,
        )

    def cancel_jobs(
        self,
        selectors: Sequence[str | int],
        *,
        all_jobs: bool = False,
        dry_run: bool = False,
        yes: bool = False,
        accounting: bool | None = None,
    ) -> dict[str, Any]:
        """Cancel recorded jobs after controller ownership and name verification."""
        from pytask_parallel.slurm_admin import cancel_jobs  # noqa: PLC0415

        return cancel_jobs(
            self.directory,
            [str(selector) for selector in selectors],
            all_jobs=all_jobs,
            dry_run=dry_run,
            yes=yes,
            client=self._admin_client(),
            accounting=self.accounting if accounting is None else accounting,
        )
