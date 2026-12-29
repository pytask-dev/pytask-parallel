"""Validate Slurm work directories and recover previous job records.

This module owns the diagnostic job-record format, safe work-directory checks,
and the controller/accounting reconciliation used before a new build starts.
"""

from __future__ import annotations

import json
import logging
import math
import os
import shutil
import stat
from contextlib import suppress
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

from pytask import ExecutionStateUnknownError
from pytask import console

from pytask_parallel import slurm_cli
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


def read_job_record(path: Path) -> dict[str, Any] | None:
    """Read and validate one diagnostic Slurm JSON record."""
    data = read_regular_bytes(path, "job record")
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


def remove_directory(directory: Path) -> None:
    """Remove a private job directory, logging failures without raising."""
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
        record = read_job_record(path)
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
        if state not in TERMINAL_STATES:
            records[name] = (number, path, _record_created_at(record, path))
    return records


def check_previous_jobs(directory: Path, *, accounting: bool) -> None:
    """Check prior submissions before the coordinator dispatches any task."""
    validate_work_dir(directory)
    try:
        records = _unfinished_records(directory)
        if records:
            with SLURM_RPC:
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
        rows = slurm_cli.get_slurm_client().Jobs.load(
            ids=ids or None, names=names or None
        )
    except Exception as error:  # noqa: BLE001
        controller_error = error
        logging.getLogger(__name__).warning(
            "Cannot query Slurm controller for earlier jobs: %s", error
        )
        rows = {}

    terminal = set()
    records_by_name = {normalize_job_name(name): name for name in records}
    for number, row in rows.items():
        name = records_by_name.get(normalize_job_name(row.name))
        if name is None:
            continue
        expected, path, _ = records[name]
        if expected is not None and number != expected:
            continue
        if row.state not in TERMINAL_STATES:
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
        resolved_history, accounting_error = history(missing)
        for _, name in resolved_history:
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
            and same_job_name(name, getattr(row, "name", None))
            and row.state in TERMINAL_STATES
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


def write_record(directory: Path, fields: dict[str, Any]) -> None:
    """Atomically write a private diagnostic job record."""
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
