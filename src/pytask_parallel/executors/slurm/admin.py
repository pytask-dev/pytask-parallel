"""Inspect, cancel and reconcile records under a Slurm work directory."""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import cloudpickle
from pytask import ExecutionStateUnknownError
from pytask import TaskResult

from pytask_parallel.executors.slurm import cli as slurm_cli
from pytask_parallel.executors.slurm.cli import same_job_name
from pytask_parallel.executors.slurm.recovery import TERMINAL_STATES
from pytask_parallel.executors.slurm.recovery import RecordMeta
from pytask_parallel.executors.slurm.recovery import history
from pytask_parallel.executors.slurm.recovery import read_job_record
from pytask_parallel.executors.slurm.recovery import read_regular_bytes
from pytask_parallel.executors.slurm.recovery import record_meta
from pytask_parallel.executors.slurm.recovery import remove_directory
from pytask_parallel.executors.slurm.recovery import validate_work_dir

_TERMINAL_CLASSES = {"terminal_with_result", "terminal_without_result"}


@dataclass
class _Entry:
    directory: Path
    path: Path | None
    kind: str = "job"
    data: dict[str, Any] | None = None
    meta: RecordMeta | None = None
    error: str | None = None


def _discover(work_dir: Path) -> list[_Entry]:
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
                    error=f"Invalid symlinked Slurm job directory {child}.",
                )
            )
            continue
        if not child.is_dir():
            continue
        path = child / "job.json"
        if not path.exists() and not path.is_symlink():
            continue
        entry = _Entry(directory=child, path=path)
        try:
            data = read_job_record(path)
            if data is None:
                continue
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


def _controller_rows(
    client: Any,  # noqa: ANN401
    entries: list[_Entry],
) -> tuple[dict[int | str, Any], Exception | None]:
    ids = sorted(
        {
            entry.meta.number
            for entry in entries
            if entry.meta is not None and entry.meta.number is not None
        }
    )
    names = sorted(
        {
            entry.meta.name
            for entry in entries
            if entry.meta is not None and entry.meta.number is None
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


def _match_entry_state(
    entry: _Entry, rows: dict[int | str, Any]
) -> tuple[str | None, int | None, str | None]:
    meta = entry.meta
    assert meta is not None  # noqa: S101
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
        for key, row in rows.items()
        if isinstance(key, int) and same_job_name(meta.name, getattr(row, "name", None))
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
    report: dict[str, Any] = {
        "directory": str(directory),
        "record": str(entry.path) if entry.path is not None else None,
        "kind": entry.kind,
        "name": meta.name if meta is not None else data.get("name"),
        "task": data.get("task"),
        "job_id": meta.number if meta is not None else data.get("job_id"),
        "state": meta.state if meta is not None else data.get("state"),
        "created_at": meta.created_at if meta is not None else None,
        "age": max(0.0, now - meta.created_at) if meta is not None else None,
        "owns_record": owns,
        "result": "missing",
        "controller_state": None,
        "state_reason": None,
        "classification": "uncertain",
        "safe_action": "inspect",
        "diagnostics": [],
    }
    if entry.error is not None:
        report["diagnostics"].append(entry.error)
    return report


def inspect_jobs(  # noqa: C901, PLR0912, PLR0915
    work_dir: Path,
    *,
    client: Any = None,  # noqa: ANN401
    accounting: bool = False,
    now: float | None = None,
) -> dict[str, Any]:
    """Classify every job record below a work directory."""
    work_dir = Path(work_dir)
    validate_work_dir(work_dir)
    current_time = time.time() if now is None else now
    entries = _discover(work_dir)
    reports = {
        id(entry): _base_report(entry, current_time, work_dir) for entry in entries
    }
    valid_jobs = [entry for entry in entries if entry.meta is not None]
    controller_error: Exception | None = None
    if client is None and valid_jobs:
        try:
            client = slurm_cli.get_slurm_client()
        except Exception as error:  # noqa: BLE001
            client = None
            controller_error = error
    rows: dict[int | str, Any] = {}
    if client is not None and valid_jobs:
        rows, controller_error = _controller_rows(client, valid_jobs)
    accounting_error: Exception | None = None
    accounting_checked: set[int] = set()
    terminal_evidence: dict[int, bool] = {}
    for entry in valid_jobs:
        meta = entry.meta
        assert meta is not None  # noqa: S101
        report = reports[id(entry)]
        result_state, result_error = _result_status(entry.directory)
        report["result"] = result_state
        if result_error is not None:
            report["diagnostics"].append(result_error)
        if meta.state in TERMINAL_STATES:
            terminal_evidence[id(entry)] = True
        state, _state_number, reason = _match_entry_state(entry, rows)
        if state is not None:
            report["controller_state"] = state
            report["state_reason"] = reason
            if state == "name_mismatch":
                report["diagnostics"].append(
                    "Controller record name does not match this job record."
                )
            elif state in TERMINAL_STATES:
                terminal_evidence[id(entry)] = True
    unique_missing: list[_Entry] = []
    for entry in valid_jobs:
        meta = entry.meta
        assert meta is not None  # noqa: S101
        if (
            id(entry) in terminal_evidence
            or reports[id(entry)]["controller_state"] is not None
            or meta.state in TERMINAL_STATES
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
            records = [
                (entry.meta.number, entry.meta.name, entry.meta.created_at)
                for entry in unique_missing
                if entry.meta is not None
            ]
            resolved_history, error = history(records)
            if error is not None:
                accounting_error = error
            for (number, name), state in resolved_history.items():
                for entry in unique_missing:
                    meta = entry.meta
                    assert meta is not None  # noqa: S101
                    if meta.name == name and meta.number == number:
                        terminal_evidence[id(entry)] = True
                        reports[id(entry)]["controller_state"] = state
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
            task = (entry.data or {}).get("task")
            if isinstance(task, str):
                names.add(task.casefold().replace(" ", "_"))
            if entry.path is not None:
                names.add(str(entry.path.parent))
            identifiers = {str(resolved)} if resolved is not None else set()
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
    valid_jobs = [entry for entry in entries if entry.meta is not None]
    rows: dict[int | str, Any] = {}
    controller_error: Exception | None = None
    if valid_jobs:
        rows, controller_error = _controller_rows(client, valid_jobs)
    resolved_numbers: dict[int, int | None] = {}
    for entry in valid_jobs:
        meta = entry.meta
        assert meta is not None  # noqa: S101
        if meta.number is not None:
            resolved_numbers[id(entry)] = meta.number
            continue
        matches = [
            key
            for key, row in rows.items()
            if isinstance(key, int)
            and same_job_name(meta.name, getattr(row, "name", None))
        ]
        resolved_numbers[id(entry)] = matches[0] if len(matches) == 1 else None
    selected, results = _selected_entries(
        entries,
        selectors,
        all_jobs=all_jobs,
        resolved_numbers=resolved_numbers,
    )
    output: list[dict[str, Any]] = []
    for entry in selected:
        meta = entry.meta
        assert meta is not None  # noqa: S101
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
        if controller_error is not None:
            result["message"] = f"Controller query failed: {controller_error}"
            output.append(result)
            continue
        state, number, reason = _match_entry_state(entry, rows)
        resolved_number = number if number is not None else meta.number
        result["controller_state"] = state
        result["job_id"] = resolved_number
        result["token"] = resolved_number
        if reason is not None:
            result["state_reason"] = reason
        if state is None:
            if accounting:
                try:
                    resolved_history, error = history(
                        [(resolved_number, meta.name, meta.created_at)]
                    )
                    if error is not None:
                        result["message"] = f"Accounting query failed: {error}"
                    if resolved_history:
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
        if resolved_number is None:
            result["message"] = "Cannot determine a numeric job ID for cancellation."
            output.append(result)
            continue
        result["status"] = "planned"
        output.append(result)
    return results + output, rows, [], controller_error


def cancel_jobs(  # noqa: C901, PLR0913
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
