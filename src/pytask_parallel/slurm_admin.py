"""Inspect, cancel and reconcile records under a Slurm work directory."""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import cloudpickle
from pytask import ExecutionStateUnknownError
from pytask import TaskResult

from pytask_parallel import slurm_cli
from pytask_parallel.slurm_arrays import array_rows
from pytask_parallel.slurm_arrays import find_array_row
from pytask_parallel.slurm_arrays import find_array_state
from pytask_parallel.slurm_arrays import waiting_matches
from pytask_parallel.slurm_cli import same_job_name
from pytask_parallel.slurm_recovery import TERMINAL_STATES
from pytask_parallel.slurm_recovery import PriorJob
from pytask_parallel.slurm_recovery import RecordMeta
from pytask_parallel.slurm_recovery import history
from pytask_parallel.slurm_recovery import history_array
from pytask_parallel.slurm_recovery import read_job_record
from pytask_parallel.slurm_recovery import read_regular_bytes
from pytask_parallel.slurm_recovery import record_meta
from pytask_parallel.slurm_recovery import remove_directory
from pytask_parallel.slurm_recovery import stopped_state
from pytask_parallel.slurm_recovery import validate_work_dir
from pytask_parallel.slurm_recovery import write_record

_TERMINAL_CLASSES = {"terminal_with_result", "terminal_without_result"}


@dataclass
class _Entry:
    directory: Path
    path: Path | None
    kind: str
    data: dict[str, Any] | None = None
    meta: RecordMeta | None = None
    error: str | None = None
    report: dict[str, Any] | None = None


def _discover(work_dir: Path) -> list[_Entry]:  # noqa: C901, PLR0912
    entries: list[_Entry] = []
    try:
        children = sorted(work_dir.iterdir(), key=lambda path: path.name)
    except FileNotFoundError:
        return entries
    except OSError as error:
        msg = f"Unreadable Slurm work_dir {work_dir}: {error}"
        raise ExecutionStateUnknownError(msg) from error
    for child in children:
        if child.is_symlink():
            entries.append(
                _Entry(
                    directory=child,
                    path=None,
                    kind="unknown",
                    error=f"Invalid symlinked Slurm job directory {child}.",
                )
            )
            continue
        if not child.is_dir():
            continue
        job_path = child / "job.json"
        task_path = child / "task.json"
        path = None
        kind = ""
        if job_path.exists() or job_path.is_symlink():
            path, kind = job_path, "job"
        elif task_path.exists() or task_path.is_symlink():
            path, kind = task_path, "persistent_task"
        if path is None:
            continue
        entry = _Entry(directory=child, path=path, kind=kind)
        try:
            data = read_job_record(path, kind="job record")
            if data is None:
                continue
            if kind == "persistent_task":
                name = data.get("name")
                state = data.get("state")
                created = data.get("created_at")
                task = data.get("task")
                valid_created = (
                    isinstance(created, (int, float))
                    and not isinstance(created, bool)
                    and math.isfinite(created)
                    and created >= 0
                )
                if (
                    not isinstance(name, str)
                    or not name
                    or not valid_created
                    or not isinstance(state, str)
                    or not state.strip()
                    or (task is not None and not isinstance(task, str))
                ):
                    msg = f"Invalid Slurm job record in {path}."
                    raise ExecutionStateUnknownError(msg)  # noqa: TRY301
                entry.data = data
                entry.meta = RecordMeta(
                    name=name,
                    state=state,
                    number=None,
                    created_at=float(created)
                    if isinstance(created, (int, float))
                    and not isinstance(created, bool)
                    else 0.0,
                    array_task_id=None,
                    array_size=None,
                )
            else:
                entry.data = data
                entry.meta = record_meta(data, path)
        except ExecutionStateUnknownError as error:
            entry.error = str(error)
        entries.append(entry)
    return entries


def _result_status(directory: Path) -> tuple[str, str | None]:
    path = directory / "result"
    try:
        data = read_regular_bytes(path, "job result")
    except ExecutionStateUnknownError as error:
        return "invalid", str(error)
    if data is None:
        return "missing", None
    try:
        value = cloudpickle.loads(data)
    except Exception as error:  # noqa: BLE001
        return "invalid", str(error)
    if not isinstance(value, TaskResult):
        return "invalid", "Invalid worker result"
    return "valid", None


def _stopped_marker(directory: Path) -> tuple[bool, str | None]:
    status, errors, diagnostic = stopped_state(directory)
    if status == "missing":
        return False, None
    if status == "invalid":
        return False, diagnostic
    if errors:
        return False, "Worker session teardown failed: " + "; ".join(errors)
    return True, None


def _controller_rows(
    client: Any,  # noqa: ANN401
    entries: list[_Entry],
) -> tuple[dict[int | str, Any], Exception | None]:
    ids = sorted(
        {
            entry.meta.number
            for entry in entries
            if entry.meta is not None
            and entry.kind == "job"
            and entry.meta.number is not None
        }
    )
    names = sorted(
        {
            entry.meta.name
            for entry in entries
            if entry.meta is not None
            and entry.kind == "job"
            and entry.meta.number is None
        }
    )
    if not ids and not names:
        return {}, None
    try:
        with slurm_cli.SLURM_RPC:
            rows = client.Jobs.load(ids=ids or None, names=names or None)
        return rows, None  # noqa: TRY300
    except Exception as error:  # noqa: BLE001
        return {}, error


def _normal_rows(rows: dict[int | str, Any]) -> list[tuple[int, Any]]:
    result = []
    for key, row in rows.items():
        array_id = getattr(row, "array_id", None)
        task_id = getattr(row, "array_task_id", None)
        waiting = getattr(row, "array_tasks_waiting", None)
        if (
            isinstance(key, int)
            and array_id is None
            and task_id is None
            and waiting is None
        ):
            result.append((key, row))
    return result


def _resolved_array_number(meta: RecordMeta, rows: dict[int | str, Any]) -> int | None:
    if meta.number is not None:
        return meta.number
    if meta.array_task_id is None:
        return None
    for key, row, array_id, task_id in array_rows(rows):
        if not same_job_name(meta.name, getattr(row, "name", None)):
            continue
        waiting = getattr(row, "array_tasks_waiting", None)
        matching = task_id == meta.array_task_id or (
            isinstance(waiting, str) and waiting_matches(waiting, meta.array_task_id)
        )
        if matching:
            if array_id is not None:
                return array_id
            if isinstance(key, int):
                return key
    return None


def _match_entry_state(  # noqa: PLR0911
    entry: _Entry, rows: dict[int | str, Any]
) -> tuple[str | None, int | None, str | None]:
    meta = entry.meta
    assert meta is not None  # noqa: S101
    if meta.array_task_id is not None:
        number = _resolved_array_number(meta, rows)
        state, reason = find_array_state(rows, number, meta.array_task_id, meta.name)
        if state is not None:
            return state, number, reason
        row = (
            find_array_row(rows, number, meta.array_task_id)
            if number is not None
            else None
        )
        if row is not None and not same_job_name(meta.name, getattr(row, "name", None)):
            return "name_mismatch", number, None
        return None, number, None
    if meta.number is not None:
        row = rows.get(meta.number)
        if row is None:
            return None, meta.number, None
        if not same_job_name(meta.name, getattr(row, "name", None)):
            return "name_mismatch", meta.number, None
        reason = (
            getattr(row, "state_reason", None)
            if getattr(row, "state", None) == "PENDING"
            else None
        )
        return getattr(row, "state", None), meta.number, reason
    matching = [
        (key, row)
        for key, row in _normal_rows(rows)
        if same_job_name(meta.name, getattr(row, "name", None))
    ]
    if not matching:
        return None, None, None
    active = [
        (key, row)
        for key, row in matching
        if getattr(row, "state", None) not in TERMINAL_STATES
    ]
    if active:
        key, row = active[0]
        reason = (
            getattr(row, "state_reason", None)
            if getattr(row, "state", None) == "PENDING"
            else None
        )
        return getattr(row, "state", None), key, reason
    key, row = matching[0]
    return getattr(row, "state", None), key, None


def _base_report(entry: _Entry, now: float, work_dir: Path) -> dict[str, Any]:
    meta = entry.meta
    data = entry.data or {}
    directory = entry.directory
    owns = False
    try:
        owns = (
            not directory.is_symlink()
            and directory.parent.resolve() == work_dir.resolve()
            and entry.path is not None
            and not entry.path.is_symlink()
        )
    except OSError:
        owns = False
    kind = entry.kind
    if kind == "job" and data.get("kind") == "allocation":
        kind = "allocation"
    report: dict[str, Any] = {
        "directory": str(directory),
        "record": str(entry.path) if entry.path is not None else None,
        "kind": kind,
        "name": meta.name if meta is not None else data.get("name"),
        "task": data.get("task"),
        "job_id": meta.number if meta is not None else data.get("job_id"),
        "array_task_id": meta.array_task_id if meta is not None else None,
        "array_size": None,
        "state": meta.state if meta is not None else data.get("state"),
        "created_at": meta.created_at if meta is not None else None,
        "age": max(0.0, now - meta.created_at) if meta is not None else None,
        "owns_record": owns,
        "allocation": data.get("allocation"),
        "allocation_id": data.get("allocation_id"),
        "result": "missing",
        "controller_state": None,
        "state_reason": None,
        "classification": "uncertain",
        "safe_action": "inspect",
        "diagnostics": [],
    }
    if entry.error is not None:
        report["diagnostics"].append(entry.error)
    if meta is not None and entry.data is not None:
        report["array_size"] = entry.data.get("array_size")
    return report


def inspect_jobs(  # noqa: C901, PLR0912, PLR0915
    work_dir: Path,
    *,
    client: Any = None,  # noqa: ANN401
    accounting: bool = False,
    now: float | None = None,
) -> dict[str, Any]:
    """Classify every job and persistent-task record below a work directory."""
    work_dir = Path(work_dir)
    validate_work_dir(work_dir)
    current_time = time.time() if now is None else now
    entries = _discover(work_dir)
    reports = {
        id(entry): _base_report(entry, current_time, work_dir) for entry in entries
    }
    valid_jobs = [
        entry for entry in entries if entry.meta is not None and entry.kind == "job"
    ]
    if client is None and valid_jobs:
        try:
            client = slurm_cli.get_slurm_client()
        except Exception as error:  # noqa: BLE001
            client = None
            controller_error: Exception | None = error
        else:
            controller_error = None
    else:
        controller_error = None
    rows: dict[int | str, Any] = {}
    if client is not None and valid_jobs:
        rows, controller_error = _controller_rows(client, valid_jobs)
    accounting_error: Exception | None = None
    accounting_checked: set[int] = set()
    terminal_evidence: dict[int, bool] = {}
    preserved_diagnostic_entries: set[int] = set()
    for entry in valid_jobs:
        meta = entry.meta
        assert meta is not None  # noqa: S101
        report = reports[id(entry)]
        result_state, result_error = _result_status(entry.directory)
        report["result"] = result_state
        if result_error is not None:
            report["diagnostics"].append(result_error)
        if entry.kind == "job" and (entry.data or {}).get("kind") == "allocation":
            report["result"] = "none"
        stopped, stopped_error = (False, None)
        preserved_diagnostics = False
        if (entry.data or {}).get("kind") == "allocation":
            stopped, stopped_error = _stopped_marker(entry.directory)
            preserved_diagnostics = stopped_error is not None
            if preserved_diagnostics:
                preserved_diagnostic_entries.add(id(entry))
            if stopped_error is not None:
                report["diagnostics"].append(stopped_error)
        if not preserved_diagnostics and (meta.state in TERMINAL_STATES or stopped):
            terminal_evidence[id(entry)] = True
        state, _state_number, reason = _match_entry_state(entry, rows)
        if state is not None:
            report["controller_state"] = state
            report["state_reason"] = reason
            if state == "name_mismatch":
                report["diagnostics"].append(
                    "Controller record name does not match this job record."
                )
            elif not preserved_diagnostics and state in TERMINAL_STATES:
                terminal_evidence[id(entry)] = True
    unique_missing: list[_Entry] = []
    for entry in valid_jobs:
        meta = entry.meta
        assert meta is not None  # noqa: S101
        if (
            id(entry) in terminal_evidence
            or id(entry) in preserved_diagnostic_entries
            or reports[id(entry)]["controller_state"] is not None
            or meta.state in TERMINAL_STATES
            or _stopped_marker(entry.directory)[0]
        ):
            continue
        unique_missing.append(entry)
    if accounting and unique_missing:
        accounting_checked.update(id(entry) for entry in unique_missing)
        db = None
        try:
            db = slurm_cli.get_slurm_db()
        except Exception as error:  # noqa: BLE001
            accounting_error = error
        if db is not None:
            normal_records = []
            array_records = []
            for entry in unique_missing:
                meta = entry.meta
                assert meta is not None  # noqa: S101
                job = PriorJob(
                    name=meta.name,
                    number=meta.number,
                    path=entry.path or entry.directory,
                    created_at=meta.created_at,
                    array_task_id=meta.array_task_id,
                )
                if meta.array_task_id is not None:
                    array_records.append((entry, job))
                else:
                    normal_records.append((entry, job))
            if normal_records:
                resolved_history, error = history(
                    [
                        (job.number, job.name, job.created_at)
                        for _, job in normal_records
                    ]
                )
                if error is not None:
                    accounting_error = accounting_error or error
                for entry, job in normal_records:
                    state = next(
                        (
                            state
                            for (number, name), state in resolved_history.items()
                            if name == job.name and number == job.number
                        ),
                        None,
                    )
                    if state is not None:
                        terminal_evidence[id(entry)] = True
                        reports[id(entry)]["controller_state"] = state
            if array_records:
                resolved_array_history, error = history_array(
                    [job for _, job in array_records], db=db
                )
                if error is not None:
                    accounting_error = accounting_error or error
                for entry, job in array_records:
                    if job.identity in resolved_array_history:
                        terminal_evidence[id(entry)] = True
                        reports[id(entry)]["controller_state"] = resolved_array_history[
                            job.identity
                        ]
    for entry in valid_jobs:
        meta = entry.meta
        assert meta is not None  # noqa: S101
        report = reports[id(entry)]
        if report["controller_state"] == "name_mismatch":
            report["classification"] = "uncertain"
            report["safe_action"] = "inspect"
            continue
        controller_state = report["controller_state"]
        is_active = (
            controller_state is not None
            and controller_state not in TERMINAL_STATES
            and controller_state != "name_mismatch"
        )
        if is_active:
            report["classification"] = "active"
            report["safe_action"] = "protect_or_cancel"
            continue
        if not terminal_evidence.get(id(entry), False):
            report["classification"] = "uncertain"
            report["safe_action"] = "inspect"
            if controller_error is not None:
                report["diagnostics"].append(
                    f"Controller query failed: {controller_error}"
                )
            if controller_state is None and meta.state not in TERMINAL_STATES:
                report["diagnostics"].append(
                    "Job is not present in the controller; verify before acting."
                )
            continue
        result_state = report["result"]
        if result_state == "invalid":
            report["classification"] = "uncertain"
            report["safe_action"] = "inspect"
            report["diagnostics"].append("Result file is not a valid TaskResult.")
        elif result_state == "valid":
            report["classification"] = "terminal_with_result"
            report["safe_action"] = "clean_or_archive"
        else:
            report["classification"] = "terminal_without_result"
            report["safe_action"] = "clean_or_archive"
    if accounting_error is not None:
        for entry in valid_jobs:
            report = reports[id(entry)]
            if (
                id(entry) in accounting_checked
                and report["classification"] == "uncertain"
            ):
                report["diagnostics"].append(
                    f"Accounting query failed: {accounting_error}"
                )
    allocation_entries = {
        entry.meta.name: entry
        for entry in valid_jobs
        if entry.meta is not None and (entry.data or {}).get("kind") == "allocation"
    }
    task_entries = [
        entry
        for entry in entries
        if entry.meta is not None and entry.kind == "persistent_task"
    ]
    for entry in task_entries:
        report = reports[id(entry)]
        result_state, result_error = _result_status(entry.directory)
        report["result"] = result_state
        if result_error is not None:
            report["diagnostics"].append(result_error)
        allocation_name = (entry.data or {}).get("allocation")
        allocation_entry = (
            allocation_entries.get(allocation_name)
            if isinstance(allocation_name, str)
            else None
        )
        if allocation_entry is None:
            report["classification"] = "uncertain"
            report["safe_action"] = "inspect"
            report["diagnostics"].append("Parent allocation record is missing.")
            continue
        allocation_report = reports[id(allocation_entry)]
        if allocation_report["classification"] == "active":
            report["classification"] = "active"
            report["safe_action"] = "protect_or_cancel"
            report["controller_state"] = allocation_report["controller_state"]
            continue
        if allocation_report["classification"] not in _TERMINAL_CLASSES:
            report["classification"] = "uncertain"
            report["safe_action"] = "inspect"
            report["controller_state"] = allocation_report["controller_state"]
            continue
        if result_state == "valid":
            report["classification"] = "terminal_with_result"
            report["safe_action"] = "clean_or_archive"
        elif result_state == "invalid":
            report["classification"] = "uncertain"
            report["safe_action"] = "inspect"
            report["diagnostics"].append("Result file is not a valid TaskResult.")
        else:
            report["classification"] = "terminal_without_result"
            report["safe_action"] = "clean_or_archive"
    ordered = [reports[id(entry)] for entry in entries]
    summary: dict[str, int] = {}
    for item in ordered:
        key = item["classification"]
        summary[key] = summary.get(key, 0) + 1
    return {
        "work_dir": str(work_dir),
        "generated_at": current_time,
        "controller_error": str(controller_error)
        if controller_error is not None
        else None,
        "accounting_error": str(accounting_error)
        if accounting_error is not None
        else None,
        "summary": summary,
        "jobs": ordered,
    }


def _archive_target(source: Path, archive_dir: Path) -> Path:
    target = archive_dir / source.name
    if not target.exists():
        return target
    suffix = 1
    while True:
        candidate = archive_dir / f"{source.name}-{int(time.time())}-{suffix}"
        if not candidate.exists():
            return candidate
        suffix += 1


def reconcile_jobs(  # noqa: C901, PLR0912
    work_dir: Path,
    *,
    client: Any = None,  # noqa: ANN401
    accounting: bool = False,
    action: str = "report",
    now: float | None = None,
) -> dict[str, Any]:
    """Classify records and optionally clean or archive safely terminal ones."""
    if action not in {"report", "clean", "archive"}:
        msg = "Slurm reconcile action must be 'report', 'clean' or 'archive'."
        raise ValueError(msg)
    work_dir = Path(work_dir)
    validate_work_dir(work_dir)
    report = inspect_jobs(work_dir, client=client, accounting=accounting, now=now)
    report["action"] = action
    if action == "report":
        for item in report["jobs"]:
            item["applied"] = "none"
        return report
    archive_dir = None
    if action == "archive":
        if work_dir.is_symlink():
            msg = f"Invalid symlinked Slurm work_dir {work_dir}."
            raise RuntimeError(msg)
        archive_dir = work_dir / ".reconciled"
        if archive_dir.is_symlink():
            msg = f"Invalid symlinked Slurm archive directory {archive_dir}."
            raise RuntimeError(msg)
        archive_dir.mkdir(mode=0o700, exist_ok=True)
    for item in report["jobs"]:
        item["applied"] = "none"
        if item["classification"] not in _TERMINAL_CLASSES or not item.get(
            "owns_record"
        ):
            continue
        directory = Path(item["directory"])
        try:
            if action == "clean":
                if remove_directory(directory):
                    item["applied"] = "clean"
                else:
                    item["applied"] = "error"
                    item["diagnostics"].append(
                        f"Cannot clean record {directory}: directory removal failed."
                    )
            elif archive_dir is not None:
                target = _archive_target(directory, archive_dir)
                directory.rename(target)
                item["applied"] = "archive"
                item["archived_to"] = str(target)
        except OSError as error:
            item["applied"] = "error"
            item["diagnostics"].append(f"Cannot {action} record: {error}")
    return report


def _selected_entries(
    entries: list[_Entry],
    selectors: list[str],
    *,
    all_jobs: bool,
    resolved_numbers: dict[int, int | None] | None = None,
) -> tuple[list[_Entry], list[dict[str, Any]]]:
    valid = [
        entry for entry in entries if entry.meta is not None and entry.error is None
    ]
    if all_jobs:
        return valid, []
    resolved_numbers = resolved_numbers or {}
    selected: list[_Entry] = []
    results: list[dict[str, Any]] = []
    for selector in selectors:
        matched = []
        normalized = selector.casefold().replace(" ", "_")
        for entry in valid:
            meta = entry.meta
            assert meta is not None  # noqa: S101
            resolved = resolved_numbers.get(id(entry), meta.number)
            names = {
                meta.name.casefold().replace(" ", "_"),
                entry.directory.name,
                str(entry.directory),
            }
            if entry.path is not None:
                names.add(str(entry.path.parent))
            identifiers = {str(resolved)} if resolved is not None else set()
            if meta.array_task_id is not None and resolved is not None:
                identifiers.add(f"{resolved}_{meta.array_task_id}")
            if (
                selector in names
                or str(Path(selector)) in names
                or selector in identifiers
                or normalized in names
            ):
                matched.append(entry)
        if not matched:
            results.append(
                {
                    "selector": selector,
                    "status": "not_found",
                    "message": "No matching record below the work directory.",
                }
            )
        else:
            for entry in matched:
                if entry not in selected:
                    selected.append(entry)
    return selected, results


def _controller_cancel_plan(  # noqa: C901, PLR0912, PLR0915
    entries: list[_Entry],
    selectors: list[str],
    *,
    all_jobs: bool,
    client: Any,  # noqa: ANN401
    accounting: bool,
) -> tuple[
    list[dict[str, Any]], dict[int | str, Any], list[dict[str, Any]], Exception | None
]:
    selected_jobs_preliminary = [
        entry for entry in entries if entry.meta is not None and entry.kind == "job"
    ]
    rows: dict[int | str, Any] = {}
    controller_error = None
    if selected_jobs_preliminary:
        rows, controller_error = _controller_rows(client, selected_jobs_preliminary)
    resolved_all = {
        id(entry): _resolved_array_number(entry.meta, rows)
        for entry in selected_jobs_preliminary
        if entry.meta is not None
    }
    selected, results = _selected_entries(
        entries,
        selectors,
        all_jobs=all_jobs,
        resolved_numbers=resolved_all,
    )
    selected_jobs = [
        entry for entry in selected if entry.meta is not None and entry.kind == "job"
    ]
    plans: list[dict[str, Any]] = []
    selector_set = set(selectors)
    normalized_selectors = {
        selector.casefold().replace(" ", "_") for selector in selectors
    }
    array_parents: dict[tuple[int, str], list[_Entry]] = {}
    resolved_numbers: dict[int, int | None] = {}
    for entry in selected_jobs:
        meta = entry.meta
        assert meta is not None  # noqa: S101
        resolved = resolved_all.get(id(entry), _resolved_array_number(meta, rows))
        resolved_numbers[id(entry)] = resolved
        if meta.array_task_id is not None and resolved is not None:
            parent_selected = (
                all_jobs
                or str(resolved) in selector_set
                or meta.name.casefold().replace(" ", "_") in normalized_selectors
            )
            if parent_selected:
                array_parents.setdefault((resolved, meta.name), []).append(entry)
            else:
                plans.append({"entry": entry, "kind": "job"})
        else:
            plans.append({"entry": entry, "kind": "job"})
    for (number, name), elements in array_parents.items():
        plans.append(
            {
                "kind": "array",
                "number": number,
                "name": name,
                "entries": elements,
            }
        )
    # Persistent task records require their allocation to be verified as active.
    allocation_entries = {
        entry.meta.name: entry
        for entry in entries
        if entry.kind == "job"
        and entry.meta is not None
        and (entry.data or {}).get("kind") == "allocation"
    }
    plans.extend(
        {"entry": entry, "kind": "persistent_task"}
        for entry in selected
        if entry.kind == "persistent_task"
    )
    # Verify ownership against the controller for every planned action.
    output: list[dict[str, Any]] = []
    for plan in plans:
        kind = plan["kind"]
        if kind == "array":
            number = plan["number"]
            name = plan["name"]
            result = {
                "action": "cancel_array",
                "name": name,
                "job_id": number,
                "token": number,
                "status": "refused",
                "controller_state": None,
            }
            if controller_error is not None:
                result["message"] = f"Controller query failed: {controller_error}"
                output.append(result)
                continue
            matching_rows = []
            name_mismatch = False
            for _, row, array_id, _ in array_rows(rows):
                if array_id != number:
                    continue
                actual = getattr(row, "name", None)
                if not same_job_name(name, actual):
                    name_mismatch = True
                    continue
                matching_rows.append(row)
            if name_mismatch:
                result["status"] = "refused"
                result["message"] = "Controller record name does not match."
                output.append(result)
                continue
            if not matching_rows:
                result["status"] = "not_found"
                result["message"] = "Array job is not present in the controller."
                output.append(result)
                continue
            states = [getattr(row, "state", None) for row in matching_rows]
            active = [state for state in states if state not in TERMINAL_STATES]
            result["controller_state"] = (
                active[0] if active else (states[0] if states else None)
            )
            if not active:
                result["status"] = "terminal"
                result["message"] = "Array job is already terminal."
            else:
                result["status"] = "planned"
            output.append(result)
            continue
        entry = plan["entry"]
        meta = entry.meta
        assert meta is not None  # noqa: S101
        if entry.kind == "persistent_task":
            data = entry.data or {}
            allocation_name = data.get("allocation")
            allocation_entry = (
                allocation_entries.get(allocation_name)
                if isinstance(allocation_name, str)
                else None
            )
            result = {
                "action": "cancel_task",
                "directory": str(entry.directory),
                "record": str(entry.path),
                "name": meta.name,
                "job_id": meta.number,
                "token": None,
                "status": "refused",
            }
            if allocation_entry is None:
                result["message"] = "Parent allocation record is missing."
                output.append(result)
                continue
            alloc_meta = allocation_entry.meta
            assert alloc_meta is not None  # noqa: S101
            if controller_error is not None:
                result["message"] = f"Controller query failed: {controller_error}"
                output.append(result)
                continue
            state, _, _ = _match_entry_state(allocation_entry, rows)
            result["controller_state"] = state
            if state is None:
                result["status"] = "not_found"
                result["message"] = "Allocation is not present in the controller."
                output.append(result)
                continue
            if state == "name_mismatch":
                result["message"] = "Allocation name does not match the controller."
                output.append(result)
                continue
            if state in TERMINAL_STATES:
                result["status"] = "terminal"
                result["message"] = "Allocation is already terminal."
                output.append(result)
                continue
            result["token"] = None
            result["allocation"] = alloc_meta.name
            result["allocation_id"] = alloc_meta.number
            result["status"] = "planned"
            output.append(result)
            continue
        result = {
            "action": "cancel_job",
            "directory": str(entry.directory),
            "record": str(entry.path),
            "name": meta.name,
            "job_id": meta.number,
            "token": meta.number,
            "status": "refused",
            "controller_state": None,
        }
        if meta.array_task_id is not None:
            result["array_task_id"] = meta.array_task_id
        if controller_error is not None:
            result["message"] = f"Controller query failed: {controller_error}"
            output.append(result)
            continue
        state, number, reason = _match_entry_state(entry, rows)
        resolved_number = (
            number
            if number is not None
            else resolved_numbers.get(id(entry), meta.number)
        )
        result["controller_state"] = state
        result["job_id"] = resolved_number
        if reason is not None:
            result["state_reason"] = reason
        if state is None:
            if accounting:
                try:
                    db = slurm_cli.get_slurm_db()
                    if meta.array_task_id is not None and resolved_number is not None:
                        resolved_history, error = history_array(
                            [
                                PriorJob(
                                    name=meta.name,
                                    number=resolved_number,
                                    path=entry.directory,
                                    created_at=meta.created_at,
                                    array_task_id=meta.array_task_id,
                                )
                            ],
                            db=db,
                        )
                        found = bool(resolved_history)
                        if error is not None:
                            result["message"] = f"Accounting query failed: {error}"
                    else:
                        resolved_history, error = history(
                            [(resolved_number, meta.name, meta.created_at)]
                        )
                        found = bool(resolved_history)
                        if error is not None:
                            result["message"] = f"Accounting query failed: {error}"
                    if found:
                        result["status"] = "terminal"
                        result["message"] = "Accounting reports a terminal state."
                        output.append(result)
                        continue
                except Exception as error:  # noqa: BLE001
                    result["message"] = f"Accounting query failed: {error}"
            result["status"] = "not_found"
            result.setdefault(
                "message", "Job is not present in the controller; not cancelling."
            )
            output.append(result)
            continue
        if state == "name_mismatch":
            result["status"] = "refused"
            result["message"] = "Controller record name does not match."
            output.append(result)
            continue
        if state in TERMINAL_STATES:
            result["status"] = "terminal"
            result["message"] = f"Job is already {state}."
            output.append(result)
            continue
        result["token"] = (
            f"{resolved_number}_{meta.array_task_id}"
            if meta.array_task_id is not None and resolved_number is not None
            else resolved_number
        )
        if result["token"] is None:
            result["message"] = "Cannot determine a numeric job ID for cancellation."
            output.append(result)
            continue
        result["status"] = "planned"
        output.append(result)
    return results + output, rows, [], controller_error


def cancel_jobs(  # noqa: C901, PLR0912, PLR0913, PLR0915
    work_dir: Path,
    selectors: list[str] | tuple[str, ...] = (),
    *,
    all_jobs: bool = False,
    dry_run: bool = False,
    yes: bool = False,
    client: Any = None,  # noqa: ANN401
    accounting: bool = False,
) -> dict[str, Any]:
    """Verify record ownership and cancel matching controller jobs."""
    if not selectors and not all_jobs:
        msg = "Provide at least one job selector or all_jobs=True."
        raise ValueError(msg)
    if not dry_run and not yes:
        msg = "Cancellation requires yes=True or dry_run=True."
        raise ValueError(msg)
    work_dir = Path(work_dir)
    validate_work_dir(work_dir)
    entries = _discover(work_dir)
    if client is None:
        client = slurm_cli.get_slurm_client()
    results, _, _, _ = _controller_cancel_plan(
        entries,
        list(selectors),
        all_jobs=all_jobs,
        client=client,
        accounting=accounting,
    )
    output = []
    for item in results:
        if (
            "selector" in item
            and item.get("status") == "not_found"
            and not item.get("token")
        ):
            output.append(item)
            continue
        if item.get("status") != "planned":
            output.append(item)
            continue
        if dry_run:
            item["status"] = "would_cancel"
            output.append(item)
            continue
        action = item.get("action")
        if action == "cancel_task":
            directory = Path(item["directory"])
            if (
                directory.is_symlink()
                or directory.parent.resolve() != work_dir.resolve()
            ):
                item["status"] = "error"
                item["message"] = (
                    "Refusing to write a cancel marker outside the work_dir."
                )
                output.append(item)
                continue
            try:
                with slurm_cli.SLURM_RPC:
                    write_record(
                        directory,
                        {"time": time.time(), "requested": True},
                        filename="cancel",
                    )
            except OSError as error:
                item["status"] = "error"
                item["message"] = f"Cannot write cancel marker: {error}"
            else:
                item["status"] = "cancelled"
            output.append(item)
            continue
        token = item.get("token")
        if token is None:
            item["status"] = "error"
            item["message"] = "Missing cancellation token."
            output.append(item)
            continue
        try:
            with slurm_cli.SLURM_RPC:
                client.Job(token).cancel()
        except Exception as error:  # noqa: BLE001
            item["status"] = "error"
            item["message"] = f"Cancellation failed: {error}"
        else:
            item["status"] = "cancelled"
        output.append(item)
    return {
        "work_dir": str(work_dir),
        "dry_run": dry_run,
        "results": output,
    }
