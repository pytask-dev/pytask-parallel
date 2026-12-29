"""Resolve Slurm array elements from controller rows and build array scripts."""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.slurm_cli import same_job_name

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pytask_parallel.slurm_monitor import SlurmJob


def waiting_matches(indices: str, index: int) -> bool:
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


def array_row_identity(key: object, row: object) -> tuple[int | None, int | None]:
    """Infer array and element IDs from a controller key and row."""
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


def array_rows(
    rows: dict[int | str, Any],
) -> list[tuple[object, object, int | None, int | None]]:
    """Return controller rows carrying any array identity information."""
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
            inferred_id, inferred_task = array_row_identity(key, row)
            result.append((key, row, inferred_id, inferred_task))
    return result


def find_array_state(
    rows: dict[int | str, Any],
    number: int | None,
    index: int,
    expected: str | None,
) -> tuple[str | None, str | None]:
    """Resolve an array element from exact rows or compressed pending ranges."""
    pending: list[object] = []
    for _, row, array_id, task_id in array_rows(rows):
        actual_name = getattr(row, "name", None)
        if not same_job_name(expected, actual_name):
            continue
        if number is not None and array_id is not None and array_id != number:
            continue
        if task_id == index:
            state = getattr(row, "state", None)
            reason = getattr(row, "state_reason", None) if state == "PENDING" else None
            return state, reason
        waiting = getattr(row, "array_tasks_waiting", None)
        if isinstance(waiting, str) and waiting_matches(waiting, index):
            pending.append(row)
    if pending:
        row = pending[0]
        return "PENDING", getattr(row, "state_reason", None)
    return None, None


def find_array_row(
    rows: dict[int | str, Any], number: int, index: int
) -> object | None:
    """Locate a controller row for one element, ignoring names for verification."""
    pending = None
    for _, row, array_id, task_id in array_rows(rows):
        if array_id is not None and array_id != number:
            continue
        if task_id == index:
            return row
        waiting = getattr(row, "array_tasks_waiting", None)
        if isinstance(waiting, str) and waiting_matches(waiting, index):
            pending = row
    return pending


def array_script(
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
