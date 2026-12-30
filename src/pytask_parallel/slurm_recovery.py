"""Validate Slurm work directories and recover previous job records.

This module owns the diagnostic job-record format, safe work-directory checks,
array-aware prior-record matching and controller/accounting reconciliation.
"""

from __future__ import annotations

import json
import logging
import math
import os
import shutil
import stat
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

from pytask import ExecutionStateUnknownError
from pytask import console

from pytask_parallel import slurm_cli
from pytask_parallel.slurm_arrays import array_row_identity
from pytask_parallel.slurm_arrays import find_array_state
from pytask_parallel.slurm_cli import SLURM_RPC
from pytask_parallel.slurm_cli import normalize_job_name
from pytask_parallel.slurm_cli import same_job_name

if TYPE_CHECKING:
    from collections.abc import Iterable
    from collections.abc import Sequence

    from pytask_parallel.slurm_cli import SlurmDatabase


FAILED_STATES = frozenset(
    {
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
)
TERMINAL_STATES = FAILED_STATES | {"COMPLETED"}


def read_regular_bytes(path: Path, kind: str) -> bytes | None:
    """Read a regular file without following symlinks, or return None."""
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


def read_job_record(path: Path, *, kind: str = "job record") -> dict[str, Any] | None:
    """Read and validate one diagnostic Slurm JSON record."""
    data = read_regular_bytes(path, kind)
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
        raw = read_regular_bytes(path, "stopped marker")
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
class RecordMeta:
    """Validated scheduling fields from a job record."""

    name: str
    state: str
    number: int | None
    created_at: float
    array_task_id: int | None
    array_size: int | None


def record_meta(record: dict[str, Any], path: Path) -> RecordMeta:
    """Validate scheduling fields in a diagnostic job record."""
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
    return RecordMeta(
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


def ensure_private_directory(directory: Path) -> None:
    """Create missing private work-directory parents and validate the result."""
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


def remove_directory(directory: Path) -> bool:
    """Remove a private job directory, logging failures without raising."""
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
class PriorJob:
    """One unfinished record from a previous coordinator."""

    name: str
    number: int | None
    path: Path
    created_at: float
    array_task_id: int | None = None
    diagnostic: str | None = None

    @property
    def identity(self) -> str:
        """Return the job name or array element identity."""
        if self.array_task_id is not None:
            return f"{self.name}[{self.array_task_id}]"
        return self.name

    @property
    def display(self) -> str:
        """Return a human-readable prior job identity."""
        if self.number is None:
            return self.identity
        return f"{self.number} ({self.identity})"


def _unfinished_records(directory: Path) -> dict[str, PriorJob]:  # noqa: C901, PLR0912, PLR0915
    """Read only diagnostic JSON. An interrupted submit may have no numeric ID."""
    records: dict[str, PriorJob] = {}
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
        record = read_job_record(path)
        if record is None:
            continue
        meta = record_meta(record, path)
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
        diagnostic: str | None = None
        if record.get("kind") == "allocation":
            status, teardown_errors, stopped_diagnostic = stopped_state(child)
            record_error = record.get("error")
            if isinstance(record_error, str) and record_error.strip():
                diagnostic = f"Allocation record error: {record_error}"
            if status == "invalid":
                diagnostic = stopped_diagnostic or "Invalid stopped marker"
            elif teardown_errors:
                diagnostic = "Worker session teardown failed: " + "; ".join(
                    teardown_errors
                )
            if status == "valid" and not teardown_errors and diagnostic is None:
                continue
        if meta.state in TERMINAL_STATES and diagnostic is None:
            continue
        item = PriorJob(
            meta.name,
            meta.number,
            path,
            meta.created_at,
            meta.array_task_id,
            diagnostic,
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
                client=slurm_cli.get_slurm_client(),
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
            with SLURM_RPC:
                _check_records(records, accounting=accounting)
    except ExecutionStateUnknownError as error:
        # The build catches execution errors after their diagnostics are emitted.
        console.print(str(error), markup=False, style="red")
        raise


def _match_record_rows(  # noqa: C901, PLR0912
    records: dict[str, PriorJob],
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
            state, _ = find_array_state(
                rows, record.number, record.array_task_id, record.name
            )
            if state is None:
                continue
            if state not in TERMINAL_STATES:
                active[identity] = (record.number, state)
            else:
                terminal.add(identity)
            continue
        matched_rows: list[tuple[int | None, object]] = []
        if record.number is not None:
            row = rows.get(record.number)
            if row is not None and same_job_name(
                record.name, getattr(row, "name", None)
            ):
                matched_rows.append((record.number, row))
        else:
            for key, row in normal_rows:
                if not isinstance(key, int):
                    continue
                if same_job_name(record.name, getattr(row, "name", None)):
                    matched_rows.append((key, row))
        if not matched_rows:
            continue
        nonterminal = [
            (number, getattr(row, "state", None))
            for number, row in matched_rows
            if getattr(row, "state", None) not in TERMINAL_STATES
        ]
        if nonterminal:
            active[identity] = nonterminal[0]
        else:
            terminal.add(identity)
    return terminal, active


def _check_records(  # noqa: C901, PLR0912
    records: dict[str, PriorJob], *, accounting: bool
) -> None:
    controller_error = None
    try:
        ids = sorted(
            {record.number for record in records.values() if record.number is not None}
        )
        names = sorted(
            {record.name for record in records.values() if record.number is None}
        )
        rows = slurm_cli.get_slurm_client().Jobs.load(
            ids=ids or None, names=names or None
        )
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
        record = records.get(identity)
        if record is not None and record.diagnostic is None:
            del records[identity]

    accounting_error = None
    if accounting:
        normal_missing = [
            (record.number, record.name, record.created_at)
            for record in records.values()
            if record.array_task_id is None and record.diagnostic is None
        ]
        resolved_history: dict[tuple[int | None, str], str] = {}
        if normal_missing:
            resolved_history, accounting_error = history(normal_missing)
        for number, name in resolved_history:
            for identity, record in list(records.items()):
                if (
                    record.diagnostic is None
                    and record.name == name
                    and (number is None or record.number == number)
                ):
                    del records[identity]
        array_missing = [
            record
            for record in records.values()
            if record.array_task_id is not None and record.diagnostic is None
        ]
        if array_missing:
            array_history, array_error = history_array(array_missing)
            accounting_error = accounting_error or array_error
            for identity in array_history:
                record = records.get(identity)
                if record is not None and record.diagnostic is None:
                    records.pop(identity, None)
    if records:
        record = next(iter(records.values()))
        details = []
        if controller_error is not None:
            details.append(f"Controller query failed: {controller_error}.")
        if accounting_error is not None:
            details.append(f"Accounting query failed: {accounting_error}.")
        if record.diagnostic is not None:
            details.append(f"{record.diagnostic.rstrip('.')}.")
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
                and same_job_name(name, getattr(row, "name", None))
                and row.state in TERMINAL_STATES
            ):
                results[(n, name)] = row.state
        return results, None  # noqa: TRY300
    except Exception as error:  # noqa: BLE001
        logging.getLogger(__name__).warning("Slurm accounting unavailable: %s", error)
        return {}, error


def history_array(  # noqa: C901, PLR0912, PLR0915
    records: Sequence[PriorJob],
    *,
    db: SlurmDatabase | None = None,
) -> tuple[dict[str, str], Exception | None]:
    """Check terminal accounting rows for submitted array elements."""
    if not records:
        return {}, None
    try:
        database = db if db is not None else slurm_cli.get_slurm_db()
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
                    array_id, task_id = array_row_identity(key, row)
                    if array_id is None:
                        array_id = key if isinstance(key, int) else None
                    if (
                        array_id == record.number
                        and task_id == record.array_task_id
                        and same_job_name(record.name, getattr(row, "name", None))
                        and getattr(row, "state", None) in TERMINAL_STATES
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
                    if not same_job_name(record.name, getattr(row, "name", None)):
                        continue
                    same_name_rows += 1
                    state = getattr(row, "state", None)
                    if state not in TERMINAL_STATES:
                        continue
                    array_id, task_id = array_row_identity(key, row)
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
        records_by_name = {normalize_job_name(name): name for name in records}
        for row in _history_rows(rows):
            actual = getattr(row, "name", None)
            state = getattr(row, "state", None)
            name = (
                records_by_name.get(normalize_job_name(actual))
                if actual is not None
                else None
            )
            if name is None or state not in TERMINAL_STATES:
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


def history(
    records: Sequence[tuple[int | None, str, float | None]],
) -> tuple[dict[tuple[int | None, str], str], Exception | None]:
    """Match ID or unique name and time to avoid stale accounting records."""
    if not records:
        return {}, None
    try:
        db = slurm_cli.get_slurm_db()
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


def write_record(
    directory: Path, fields: dict[str, Any], *, filename: str = "job.json"
) -> None:
    """Atomically write a private diagnostic job record."""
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
