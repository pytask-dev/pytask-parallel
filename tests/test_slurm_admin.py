from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import cloudpickle
import pytest
from pytask import ExecutionStateUnknownError
from pytask import TaskResult
from pytask import cli

from pytask_parallel import adapters
from pytask_parallel import slurm
from pytask_parallel import slurm_admin
from pytask_parallel import slurm_cli
from pytask_parallel.slurm import SlurmBackend
from pytask_parallel.slurm import SlurmMonitor


def _result(text: str = "ok") -> TaskResult:
    return TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout=text,
        stderr="",
    )


def _prepare_work_dir(work_dir: Path) -> None:
    work_dir.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        work_dir.chmod(0o700)


def _job_dir(  # noqa: PLR0913
    work_dir: Path,
    folder: str,
    *,
    name: str | None = None,
    number: int | None = None,
    state: str = "SUBMITTING",
    task: str = "example",
    created_at: float | None = None,
    array_task_id: int | None = None,
    array_size: int | None = None,
    result: bytes | None = None,
    kind: str | None = None,
) -> Path:
    _prepare_work_dir(work_dir)
    directory = work_dir / folder
    directory.mkdir(mode=0o700)
    if os.name == "posix":
        directory.chmod(0o700)
    record = {
        "name": name or folder,
        "task": task,
        "state": state,
        "created_at": time.time() if created_at is None else created_at,
    }
    if number is not None:
        record["job_id"] = number
    if array_task_id is not None:
        record["array_task_id"] = array_task_id
        record["array_size"] = array_size
    if kind is not None:
        record["kind"] = kind
    (directory / "job.json").write_text(json.dumps(record), encoding="utf-8")
    if result is not None:
        (directory / "result").write_bytes(result)
    return directory


def _task_dir(  # noqa: PLR0913
    work_dir: Path,
    folder: str,
    *,
    name: str | None = None,
    allocation: str,
    allocation_id: int | None = None,
    state: str = "QUEUED",
    result: bytes | None = None,
) -> Path:
    _prepare_work_dir(work_dir)
    directory = work_dir / folder
    directory.mkdir(mode=0o700)
    if os.name == "posix":
        directory.chmod(0o700)
    record = {
        "name": name or folder,
        "task": folder,
        "state": state,
        "created_at": time.time(),
        "kind": "persistent_task",
        "allocation": allocation,
        "allocation_id": allocation_id,
    }
    (directory / "task.json").write_text(json.dumps(record), encoding="utf-8")
    if result is not None:
        (directory / "result").write_bytes(result)
    return directory


def _by_folder(report):
    return {Path(item["directory"]).name: item for item in report["jobs"]}


def test_inspect_classifies_records(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(
        work_dir, "with-result", state="COMPLETED", result=cloudpickle.dumps(_result())
    )
    _job_dir(work_dir, "failed", state="FAILED")
    _job_dir(work_dir, "running", number=42, state="SUBMITTING")
    _job_dir(work_dir, "missing", number=43, state="SUBMITTING")
    _job_dir(work_dir, "mismatch", number=44, state="SUBMITTING")
    _job_dir(work_dir, "bad-result", state="COMPLETED", result=b"not-pickle")
    bad = work_dir / "malformed"
    bad.mkdir()
    (bad / "job.json").write_text("{", encoding="utf-8")
    client = Mock()
    client.Jobs.load.return_value = {
        42: SimpleNamespace(name="running", state="RUNNING"),
        44: SimpleNamespace(name="other", state="RUNNING"),
    }
    report = slurm_admin.inspect_jobs(work_dir, client=client, now=time.time())
    items = _by_folder(report)
    assert items["with-result"]["classification"] == "terminal_with_result"
    assert items["with-result"]["result"] == "valid"
    assert items["with-result"]["age"] >= 0
    assert items["failed"]["classification"] == "terminal_without_result"
    assert items["running"]["classification"] == "active"
    assert items["running"]["controller_state"] == "RUNNING"
    assert items["missing"]["classification"] == "uncertain"
    assert any("not present" in text for text in items["missing"]["diagnostics"])
    assert items["mismatch"]["classification"] == "uncertain"
    assert any("does not match" in text for text in items["mismatch"]["diagnostics"])
    assert items["bad-result"]["classification"] == "uncertain"
    assert items["malformed"]["classification"] == "uncertain"
    assert all(item["owns_record"] for item in report["jobs"])
    assert report["summary"]["active"] == 1
    assert client.Jobs.load.call_args.kwargs["ids"] == [42, 43, 44]


def test_inspect_controller_error_is_uncertain_and_preserves(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "active", number=42, state="SUBMITTING")
    client = Mock()
    client.Jobs.load.side_effect = ConnectionError("controller down")
    report = slurm_admin.inspect_jobs(work_dir, client=client)
    item = _by_folder(report)["active"]
    assert item["classification"] == "uncertain"
    assert any("Controller query failed" in text for text in item["diagnostics"])
    assert report["controller_error"] == "controller down"


def test_inspect_accounting_fallback_for_array_records(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    _job_dir(
        work_dir,
        "element-1",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=1,
        array_size=2,
        result=cloudpickle.dumps(_result()),
    )
    _job_dir(
        work_dir,
        "element-2",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=2,
        array_size=2,
    )
    client, db = Mock(), Mock()
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {
        "100_1": SimpleNamespace(
            name="wave", state="COMPLETED", array_id=100, array_task_id=1
        ),
        "100_2": SimpleNamespace(
            name="wave", state="OUT_OF_MEMORY", array_id=100, array_task_id=2
        ),
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    report = slurm_admin.inspect_jobs(work_dir, client=client, accounting=True)
    items = _by_folder(report)
    # Element 1 has a stale SUBMITTING record and a result; accounting completes it.
    assert items["element-1"]["classification"] == "terminal_with_result"
    assert items["element-2"]["classification"] == "terminal_without_result"
    assert items["element-2"]["controller_state"] == "OUT_OF_MEMORY"
    assert db.JobFilter.call_args.kwargs["ids"] == [100]


def test_inspect_persistent_task_classification(tmp_path):
    work_dir = tmp_path / "jobs"
    allocation = _job_dir(
        work_dir,
        "allocation",
        name="alloc",
        number=700,
        state="SUBMITTING",
        kind="allocation",
    )
    task_ok = _task_dir(
        work_dir,
        "task-ok",
        allocation="alloc",
        allocation_id=700,
        result=cloudpickle.dumps(_result()),
    )
    task_failed = _task_dir(
        work_dir, "task-failed", allocation="alloc", allocation_id=700
    )
    task_orphan = _task_dir(work_dir, "task-orphan", allocation="gone")
    client = Mock()
    client.Jobs.load.return_value = {
        700: SimpleNamespace(name="alloc", state="RUNNING")
    }
    report = slurm_admin.inspect_jobs(work_dir, client=client)
    items = _by_folder(report)
    assert items["allocation"]["kind"] == "allocation"
    assert items["allocation"]["classification"] == "active"
    assert items["task-ok"]["classification"] == "active"
    assert items["task-failed"]["classification"] == "active"
    assert items["task-orphan"]["classification"] == "uncertain"
    assert any(
        "Parent allocation" in text for text in items["task-orphan"]["diagnostics"]
    )

    client.Jobs.load.return_value = {
        700: SimpleNamespace(name="alloc", state="COMPLETED")
    }
    report = slurm_admin.inspect_jobs(work_dir, client=client)
    items = _by_folder(report)
    assert items["allocation"]["classification"] == "terminal_without_result"
    assert items["task-ok"]["classification"] == "terminal_with_result"
    assert items["task-failed"]["classification"] == "terminal_without_result"
    assert items["task-orphan"]["classification"] == "uncertain"
    assert allocation.exists()
    assert task_ok.exists()
    assert task_failed.exists()
    assert task_orphan.exists()


def test_inspect_stopped_marker_is_terminal_for_allocation(tmp_path):
    work_dir = tmp_path / "jobs"
    allocation = _job_dir(
        work_dir, "allocation", name="alloc", number=700, kind="allocation"
    )
    (allocation / "stopped").write_text(
        json.dumps({"reason": "idle_timeout", "tasks_completed": 0, "time": 0}),
        encoding="utf-8",
    )
    client = Mock()
    client.Jobs.load.side_effect = ConnectionError("offline")
    report = slurm_admin.inspect_jobs(work_dir, client=client)
    item = _by_folder(report)["allocation"]
    assert item["classification"] == "terminal_without_result"


def test_inspect_stopped_marker_with_teardown_errors_is_not_cleanable(tmp_path):
    work_dir = tmp_path / "jobs"
    allocation = _job_dir(
        work_dir, "allocation", name="alloc", number=700, kind="allocation"
    )
    (allocation / "stopped").write_text(
        json.dumps(
            {
                "reason": "stopped",
                "tasks_completed": 1,
                "time": 0,
                "teardown_errors": ["boom"],
            }
        ),
        encoding="utf-8",
    )
    client = Mock()
    client.Jobs.load.side_effect = ConnectionError("offline")
    report = slurm_admin.inspect_jobs(work_dir, client=client)
    item = _by_folder(report)["allocation"]
    assert item["classification"] == "uncertain"
    assert any("teardown failed" in text for text in item["diagnostics"])
    cleaned = slurm_admin.reconcile_jobs(work_dir, action="clean", client=client)
    assert cleaned["jobs"][0]["applied"] == "none"
    assert allocation.exists()


def test_inspect_completed_record_with_teardown_errors_is_not_cleanable(tmp_path):
    work_dir = tmp_path / "jobs"
    allocation = _job_dir(
        work_dir,
        "allocation",
        name="alloc",
        number=700,
        state="COMPLETED",
        kind="allocation",
    )
    (allocation / "stopped").write_text(
        json.dumps(
            {
                "reason": "stopped",
                "tasks_completed": 1,
                "time": 0,
                "teardown_errors": ["boom"],
            }
        ),
        encoding="utf-8",
    )
    client = Mock()
    client.Jobs.load.return_value = {
        700: SimpleNamespace(name="alloc", state="COMPLETED")
    }
    report = slurm_admin.inspect_jobs(work_dir, client=client)
    item = _by_folder(report)["allocation"]
    assert item["classification"] == "uncertain"
    assert any("teardown failed" in text for text in item["diagnostics"])
    cleaned = slurm_admin.reconcile_jobs(work_dir, action="clean", client=client)
    assert cleaned["jobs"][0]["applied"] == "none"
    assert allocation.exists()


def test_inspect_accounting_preserves_allocation_with_teardown_errors(
    tmp_path, monkeypatch
):
    work_dir = tmp_path / "jobs"
    allocation = _job_dir(
        work_dir, "allocation", name="alloc", number=700, kind="allocation"
    )
    (allocation / "stopped").write_text(
        json.dumps(
            {
                "reason": "stopped",
                "tasks_completed": 1,
                "time": 0,
                "teardown_errors": ["boom"],
            }
        ),
        encoding="utf-8",
    )
    client, db = Mock(), Mock()
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {700: SimpleNamespace(name="alloc", state="COMPLETED")}
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    report = slurm_admin.inspect_jobs(work_dir, client=client, accounting=True)
    item = _by_folder(report)["allocation"]
    assert item["classification"] == "uncertain"
    assert item["controller_state"] is None
    assert any("teardown failed" in text for text in item["diagnostics"])
    db.Jobs.load.assert_not_called()
    cleaned = slurm_admin.reconcile_jobs(
        work_dir, action="clean", client=client, accounting=True
    )
    assert cleaned["jobs"][0]["applied"] == "none"
    assert allocation.exists()


@pytest.mark.parametrize(
    "marker",
    [
        "{",
        json.dumps({"reason": "stopped", "tasks_completed": -1, "time": 0}),
    ],
)
def test_inspect_accounting_preserves_allocation_with_invalid_stopped_marker(
    tmp_path, monkeypatch, marker
):
    work_dir = tmp_path / "jobs"
    allocation = _job_dir(
        work_dir, "allocation", name="alloc", number=700, kind="allocation"
    )
    (allocation / "stopped").write_text(marker, encoding="utf-8")
    client, db = Mock(), Mock()
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {700: SimpleNamespace(name="alloc", state="COMPLETED")}
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    report = slurm_admin.inspect_jobs(work_dir, client=client, accounting=True)
    item = _by_folder(report)["allocation"]
    assert item["classification"] == "uncertain"
    assert item["controller_state"] is None
    assert any("Invalid stopped marker" in text for text in item["diagnostics"])
    db.Jobs.load.assert_not_called()
    cleaned = slurm_admin.reconcile_jobs(
        work_dir, action="clean", client=client, accounting=True
    )
    assert cleaned["jobs"][0]["applied"] == "none"
    assert allocation.exists()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX symlink support")
def test_inspect_accounting_preserves_allocation_with_symlinked_stopped_marker(
    tmp_path, monkeypatch
):
    work_dir = tmp_path / "jobs"
    allocation = _job_dir(
        work_dir, "allocation", name="alloc", number=700, kind="allocation"
    )
    target = tmp_path / "target-stopped"
    target.write_text(
        json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
        encoding="utf-8",
    )
    marker = allocation / "stopped"
    marker.symlink_to(target)
    client, db = Mock(), Mock()
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {700: SimpleNamespace(name="alloc", state="COMPLETED")}
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    report = slurm_admin.inspect_jobs(work_dir, client=client, accounting=True)
    item = _by_folder(report)["allocation"]
    assert item["classification"] == "uncertain"
    assert item["controller_state"] is None
    assert any("stopped marker" in text for text in item["diagnostics"])
    db.Jobs.load.assert_not_called()
    cleaned = slurm_admin.reconcile_jobs(
        work_dir, action="clean", client=client, accounting=True
    )
    assert cleaned["jobs"][0]["applied"] == "none"
    assert allocation.exists()
    assert marker.is_symlink()
    assert target.exists()


def test_inspect_idless_array_accounting_by_name_and_creation_time(
    tmp_path, monkeypatch
):
    work_dir = tmp_path / "jobs"
    _job_dir(
        work_dir,
        "element-1",
        name="wave",
        created_at=5000.0,
        state="SUBMITTING",
        array_task_id=1,
        array_size=2,
    )
    db = Mock()
    db.Jobs.load.return_value = {
        "900_1": SimpleNamespace(
            name="wave",
            state="FAILED",
            array_id=900,
            array_task_id=1,
            submit_time=5001.0,
        )
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    client = Mock()
    client.Jobs.load.return_value = {}
    report = slurm_admin.inspect_jobs(work_dir, client=client, accounting=True)
    item = _by_folder(report)["element-1"]
    assert item["classification"] == "terminal_without_result"
    assert item["controller_state"] == "FAILED"
    kwargs = db.JobFilter.call_args.kwargs
    assert kwargs["names"] == ["wave"]
    assert kwargs["start_time"] == 4940
    assert "ids" not in kwargs


def test_cancel_idless_array_by_name_directory_and_element_identifier(tmp_path):
    work_dir = tmp_path / "jobs"
    for index in (1, 2):
        _job_dir(
            work_dir,
            f"element-{index}",
            name="wave",
            state="SUBMITTING",
            array_task_id=index,
            array_size=2,
        )
    client = Mock()
    rows = {
        "100_1": SimpleNamespace(
            name="wave",
            state="RUNNING",
            array_id=100,
            array_task_id=1,
            array_tasks_waiting=None,
        ),
        "100_2": SimpleNamespace(
            name="wave",
            state="PENDING",
            array_id=100,
            array_task_id=2,
            array_tasks_waiting=None,
        ),
    }
    client.Jobs.load.return_value = rows
    report = slurm_admin.cancel_jobs(work_dir, ["100_1"], client=client, yes=True)
    item = report["results"][0]
    assert item["action"] == "cancel_job"
    assert item["token"] == "100_1"  # noqa: S105
    client.Job.assert_called_once_with("100_1")
    client.Job.reset_mock()
    report = slurm_admin.cancel_jobs(
        work_dir, ["element-2"], client=client, dry_run=True
    )
    assert report["results"][0]["status"] == "would_cancel"
    assert report["results"][0]["token"] == "100_2"  # noqa: S105
    report = slurm_admin.cancel_jobs(work_dir, ["wave"], client=client, dry_run=True)
    assert len(report["results"]) == 1
    assert report["results"][0]["action"] == "cancel_array"
    assert report["results"][0]["token"] == 100


def test_reconcile_report_clean_archive(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    safe_result = _job_dir(
        work_dir,
        "safe-result",
        state="COMPLETED",
        result=cloudpickle.dumps(_result()),
    )
    safe_failed = _job_dir(work_dir, "safe-failed", state="FAILED")
    active = _job_dir(work_dir, "active", number=42, state="SUBMITTING")
    missing = _job_dir(work_dir, "missing", number=43, state="SUBMITTING")
    bad = work_dir / "malformed"
    bad.mkdir()
    (bad / "job.json").write_text("{", encoding="utf-8")
    client = Mock()
    client.Jobs.load.return_value = {
        42: SimpleNamespace(name="active", state="RUNNING")
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)

    report = slurm_admin.reconcile_jobs(work_dir, action="report")
    assert {item["applied"] for item in report["jobs"]} == {"none"}
    assert all(
        path.exists() for path in (safe_result, safe_failed, active, missing, bad)
    )

    report = slurm_admin.reconcile_jobs(work_dir, action="clean")
    items = _by_folder(report)
    assert items["safe-result"]["applied"] == "clean"
    assert items["safe-failed"]["applied"] == "clean"
    assert not safe_result.exists()
    assert not safe_failed.exists()
    assert active.exists()
    assert missing.exists()
    assert bad.exists()
    assert items["active"]["applied"] == "none"
    assert items["missing"]["applied"] == "none"
    assert items["malformed"]["applied"] == "none"

    # Archive leaves files intact under .reconciled while preserving unknown records.
    archive_source = _job_dir(work_dir, "archive-me", state="FAILED")
    report = slurm_admin.reconcile_jobs(work_dir, action="archive")
    archived = _by_folder(report)["archive-me"]
    assert archived["applied"] == "archive"
    assert not archive_source.exists()
    target = Path(archived["archived_to"])
    assert target.exists()
    assert (target / "job.json").exists()
    assert target.parent == work_dir / ".reconciled"
    assert active.exists()
    assert missing.exists()
    assert bad.exists()


def test_reconcile_rejects_unknown_action(tmp_path):
    with pytest.raises(ValueError, match="action"):
        slurm_admin.reconcile_jobs(tmp_path, action="delete")


def test_reconcile_clean_only_after_terminal_evidence(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "unknown", number=42, state="SUBMITTING")
    client = Mock()
    client.Jobs.load.side_effect = ConnectionError("offline")
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    report = slurm_admin.reconcile_jobs(work_dir, action="clean")
    assert _by_folder(report)["unknown"]["classification"] == "uncertain"
    assert (work_dir / "unknown").exists()


def test_startup_clean_reconcile_then_blocks_active(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    safe = _job_dir(work_dir, "safe", state="COMPLETED")
    active = _job_dir(work_dir, "active", number=42, state="SUBMITTING")
    client = Mock()
    client.Jobs.load.return_value = {
        42: SimpleNamespace(name="active", state="RUNNING")
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    with pytest.raises(ExecutionStateUnknownError, match="Earlier Slurm job 42"):
        slurm.check_previous_jobs(work_dir, accounting=False, reconcile="clean")
    assert not safe.exists()
    assert active.exists()
    assert (active / "job.json").exists()


def test_restart_rejects_symlinked_child_and_all_arrays_shapes(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    _job_dir(
        work_dir,
        "element",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=1,
        array_size=2,
    )
    client = Mock()
    client.Jobs.load.return_value = {
        "100_1": SimpleNamespace(
            name="wave",
            state="RUNNING",
            array_id=100,
            array_task_id=1,
            array_tasks_waiting=None,
        )
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    with pytest.raises(ExecutionStateUnknownError, match=r"100 \(wave\)"):
        slurm.check_previous_jobs(work_dir, accounting=False)
    _job_dir(
        work_dir,
        "element2",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=1,
        array_size=2,
    )
    with pytest.raises(ExecutionStateUnknownError, match="Invalid Slurm"):
        slurm.check_previous_jobs(work_dir, accounting=False)


def test_restart_rejects_mixed_array_and_normal_shape(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "one", name="wave", number=100, state="SUBMITTING")
    _job_dir(
        work_dir,
        "two",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=1,
        array_size=2,
    )
    with pytest.raises(ExecutionStateUnknownError, match="Invalid Slurm"):
        slurm.check_previous_jobs(work_dir, accounting=False)


def test_restart_array_accounting_terminal(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    _job_dir(
        work_dir,
        "element",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=2,
        array_size=3,
    )
    client, db = Mock(), Mock()
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {
        100: SimpleNamespace(name="wave", state="COMPLETED"),
        "100_2": SimpleNamespace(
            name="wave", state="FAILED", array_id=100, array_task_id=2
        ),
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    slurm.check_previous_jobs(work_dir, accounting=True)
    assert db.JobFilter.call_args.kwargs["ids"] == [100]


def test_restart_array_parent_row_is_not_element_evidence(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    _job_dir(
        work_dir,
        "element",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=2,
        array_size=3,
    )
    client, db = Mock(), Mock()
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {100: SimpleNamespace(name="wave", state="CANCELLED")}
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    with pytest.raises(ExecutionStateUnknownError, match="Cannot confirm"):
        slurm.check_previous_jobs(work_dir, accounting=True)


def test_cancel_dry_run_yes_and_verification(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "job", name="ours", number=42, state="SUBMITTING")
    client = Mock()
    client.Jobs.load.return_value = {42: SimpleNamespace(name="ours", state="RUNNING")}
    with pytest.raises(ValueError, match="yes=True"):
        slurm_admin.cancel_jobs(work_dir, ["42"], client=client)
    report = slurm_admin.cancel_jobs(work_dir, ["42"], client=client, dry_run=True)
    assert report["dry_run"] is True
    assert report["results"][0]["status"] == "would_cancel"
    assert report["results"][0]["token"] == 42
    client.Job.assert_not_called()

    report = slurm_admin.cancel_jobs(work_dir, ["42"], client=client, yes=True)
    assert report["results"][0]["status"] == "cancelled"
    client.Job.assert_called_once_with(42)
    client.Job.return_value.cancel.assert_called_once_with()


@pytest.mark.parametrize(
    ("row", "status", "message"),
    [
        (SimpleNamespace(name="other", state="RUNNING"), "refused", "does not match"),
        (SimpleNamespace(name="ours", state="COMPLETED"), "terminal", "already"),
    ],
)
def test_cancel_refuses_wrong_name_and_terminal_jobs(tmp_path, row, status, message):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "job", name="ours", number=42, state="SUBMITTING")
    client = Mock()
    client.Jobs.load.return_value = {42: row}
    report = slurm_admin.cancel_jobs(work_dir, ["42"], client=client, yes=True)
    assert report["results"][0]["status"] == status
    assert message in report["results"][0]["message"]
    client.Job.assert_not_called()


def test_cancel_missing_controller_row_and_controller_failure(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "job", name="ours", number=42, state="SUBMITTING")
    client = Mock()
    client.Jobs.load.return_value = {}
    report = slurm_admin.cancel_jobs(work_dir, ["42"], client=client, yes=True)
    assert report["results"][0]["status"] == "not_found"
    client.Jobs.load.side_effect = ConnectionError("down")
    report = slurm_admin.cancel_jobs(work_dir, ["42"], client=client, yes=True)
    assert report["results"][0]["status"] == "refused"
    assert "Controller query failed" in report["results"][0]["message"]
    client.Job.assert_not_called()


def test_cancel_unknown_selector_and_idless_record(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "idless", name="ours", state="SUBMITTING")
    client = Mock()
    client.Jobs.load.return_value = {42: SimpleNamespace(name="ours", state="RUNNING")}
    report = slurm_admin.cancel_jobs(work_dir, ["nope"], client=client, yes=True)
    assert report["results"][0]["status"] == "not_found"
    report = slurm_admin.cancel_jobs(work_dir, ["ours"], client=client, yes=True)
    assert report["results"][0]["status"] == "cancelled"
    assert report["results"][0]["token"] == 42
    client.Job.assert_called_once_with(42)


def test_cancel_array_element_and_whole_array(tmp_path):
    work_dir = tmp_path / "jobs"
    for index in (1, 2):
        _job_dir(
            work_dir,
            f"element-{index}",
            name="wave",
            number=100,
            state="SUBMITTING",
            array_task_id=index,
            array_size=2,
        )
    client = Mock()
    rows = {
        "100_1": SimpleNamespace(
            name="wave",
            state="RUNNING",
            array_id=100,
            array_task_id=1,
            array_tasks_waiting=None,
        ),
        "100_2": SimpleNamespace(
            name="wave",
            state="PENDING",
            array_id=100,
            array_task_id=2,
            array_tasks_waiting=None,
        ),
    }
    client.Jobs.load.return_value = rows
    report = slurm_admin.cancel_jobs(work_dir, ["100_2"], client=client, dry_run=True)
    assert report["results"][0]["action"] == "cancel_job"
    assert report["results"][0]["token"] == "100_2"  # noqa: S105
    assert report["results"][0]["status"] == "would_cancel"
    assert len(report["results"]) == 1

    report = slurm_admin.cancel_jobs(work_dir, ["100"], client=client, yes=True)
    assert len(report["results"]) == 1
    item = report["results"][0]
    assert item["action"] == "cancel_array"
    assert item["token"] == 100
    assert item["status"] == "cancelled"
    client.Job.assert_called_once_with(100)
    client.Job.return_value.cancel.assert_called_once_with()

    client.Job.reset_mock()
    client.Jobs.load.return_value = {
        **rows,
        "100_2": SimpleNamespace(
            name="foreign",
            state="RUNNING",
            array_id=100,
            array_task_id=2,
            array_tasks_waiting=None,
        ),
    }
    report = slurm_admin.cancel_jobs(work_dir, ["100"], client=client, yes=True)
    assert report["results"][0]["status"] == "refused"
    client.Job.assert_not_called()


def test_cancel_array_grouped_pending_row(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(
        work_dir,
        "element-1",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=1,
        array_size=2,
    )
    _job_dir(
        work_dir,
        "element-2",
        name="wave",
        number=100,
        state="SUBMITTING",
        array_task_id=2,
        array_size=2,
    )
    client = Mock()
    client.Jobs.load.return_value = {
        "100_[1-2%1]": SimpleNamespace(
            name="wave",
            state="PENDING",
            state_reason="Resources",
            array_id=100,
            array_task_id=None,
            array_tasks_waiting="1-2%1",
        )
    }
    report = slurm_admin.cancel_jobs(work_dir, ["wave"], client=client, dry_run=True)
    assert report["results"][0]["action"] == "cancel_array"
    assert report["results"][0]["status"] == "would_cancel"


def test_cancel_persistent_task_and_allocation_verification(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(
        work_dir,
        "allocation",
        name="alloc",
        number=700,
        state="SUBMITTING",
        kind="allocation",
    )
    task_dir = _task_dir(
        work_dir, "task", name="task-name", allocation="alloc", allocation_id=700
    )
    client = Mock()
    client.Jobs.load.return_value = {
        700: SimpleNamespace(name="alloc", state="RUNNING")
    }
    report = slurm_admin.cancel_jobs(work_dir, ["task-name"], client=client, yes=True)
    assert report["results"][0]["action"] == "cancel_task"
    assert report["results"][0]["status"] == "cancelled"
    assert (task_dir / "cancel").exists()
    client.Job.assert_not_called()

    (task_dir / "cancel").unlink()
    client.Jobs.load.return_value = {
        700: SimpleNamespace(name="other", state="RUNNING")
    }
    report = slurm_admin.cancel_jobs(work_dir, ["task-name"], client=client, yes=True)
    assert report["results"][0]["status"] == "refused"
    assert not (task_dir / "cancel").exists()

    client.Jobs.load.return_value = {
        700: SimpleNamespace(name="alloc", state="COMPLETED")
    }
    report = slurm_admin.cancel_jobs(work_dir, ["task-name"], client=client, yes=True)
    assert report["results"][0]["status"] == "terminal"
    assert not (task_dir / "cancel").exists()


def test_backend_admin_methods(tmp_path):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "safe", state="COMPLETED")
    _job_dir(work_dir, "active", name="ours", number=42, state="SUBMITTING")
    monitor = SlurmMonitor(1)
    client = Mock()
    monitor.client = client
    client.Jobs.load.return_value = {42: SimpleNamespace(name="ours", state="RUNNING")}
    backend = SlurmBackend(
        Mock(),
        work_dir,
        {},
        monitor,
        30,
    )
    try:
        report = backend.inspect_jobs()
        assert {item["classification"] for item in report["jobs"]} == {
            "terminal_without_result",
            "active",
        }
        cancel = backend.cancel_jobs([42], dry_run=True)
        assert cancel["results"][0]["status"] == "would_cancel"
        cleaned = backend.reconcile(action="clean")
        assert not (work_dir / "safe").exists()
        assert (work_dir / "active").exists()
        assert any(item["applied"] == "clean" for item in cleaned["jobs"])
    finally:
        backend.shutdown()


def test_cli_jobs_inspect_cancel_reconcile(tmp_path, runner, monkeypatch):
    work_dir = tmp_path / "jobs"
    active = _job_dir(work_dir, "active", name="ours", number=42, state="SUBMITTING")
    _job_dir(work_dir, "safe", state="FAILED")
    client = Mock()
    client.Jobs.load.return_value = {42: SimpleNamespace(name="ours", state="RUNNING")}
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)

    result = runner.invoke(
        cli, ["slurm", "jobs", "--work-dir", str(work_dir), "--json"]
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert len(payload["jobs"]) == 2

    result = runner.invoke(
        cli, ["slurm", "inspect", "42", "--work-dir", str(work_dir), "--json"]
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert len(payload["jobs"]) == 1
    assert payload["jobs"][0]["classification"] == "active"

    result = runner.invoke(
        cli,
        ["slurm", "inspect", "missing", "--work-dir", str(work_dir)],
    )
    assert result.exit_code == 1

    result = runner.invoke(
        cli,
        [
            "slurm",
            "cancel",
            "42",
            "--work-dir",
            str(work_dir),
            "--dry-run",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["results"][0]["status"] == "would_cancel"
    client.Job.assert_not_called()

    result = runner.invoke(
        cli,
        ["slurm", "cancel", "42", "--work-dir", str(work_dir), "--yes", "--json"],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["results"][0]["status"] == "cancelled"

    result = runner.invoke(
        cli,
        [
            "slurm",
            "reconcile",
            "--work-dir",
            str(work_dir),
            "--action",
            "clean",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert any(item["applied"] == "clean" for item in payload["jobs"])
    assert not (work_dir / "safe").exists()
    assert active.exists()

    result = runner.invoke(cli, ["slurm", "--help"])
    assert result.exit_code == 0
    assert "jobs" in result.output
    assert "reconcile" in result.output


def test_interruption_boundaries_are_classified_and_preserved(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    after_record = _job_dir(work_dir, "after-record", name="before", state="SUBMITTING")
    after_submit = _job_dir(
        work_dir, "after-submit", name="submitted", number=51, state="SUBMITTING"
    )
    during = _job_dir(
        work_dir, "during", name="monitoring", number=52, state="SUBMITTED"
    )
    after_result = _job_dir(
        work_dir,
        "after-result",
        name="done",
        number=53,
        state="SUBMITTING",
        result=cloudpickle.dumps(_result("stale")),
    )
    terminal_no_result = _job_dir(
        work_dir, "terminal-no-result", name="failed", number=54, state="SUBMITTING"
    )
    _job_dir(
        work_dir,
        "allocation",
        name="alloc",
        number=700,
        state="SUBMITTING",
        kind="allocation",
    )
    _task_dir(
        work_dir,
        "persistent-task",
        name="task",
        allocation="alloc",
        allocation_id=700,
        result=cloudpickle.dumps(_result("persistent")),
    )
    client = Mock()
    client.Jobs.load.return_value = {
        51: SimpleNamespace(name="submitted", state="RUNNING"),
        52: SimpleNamespace(
            name="monitoring", state="PENDING", state_reason="Priority"
        ),
        53: SimpleNamespace(name="done", state="COMPLETED"),
        54: SimpleNamespace(name="failed", state="FAILED"),
        700: SimpleNamespace(name="alloc", state="COMPLETED"),
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)

    report = slurm_admin.inspect_jobs(work_dir)
    items = _by_folder(report)
    assert items["after-record"]["classification"] == "uncertain"
    assert items["after-submit"]["classification"] == "active"
    assert items["during"]["classification"] == "active"
    assert items["after-result"]["classification"] == "terminal_with_result"
    assert items["terminal-no-result"]["classification"] == "terminal_without_result"
    assert items["persistent-task"]["classification"] == "terminal_with_result"
    assert items["allocation"]["classification"] == "terminal_without_result"

    # Restart stays blocked by the uncertain and active boundaries.
    with pytest.raises(ExecutionStateUnknownError):
        slurm.check_previous_jobs(work_dir, accounting=False)
    assert after_record.exists()
    assert after_submit.exists()
    assert during.exists()

    # Clean only safe terminal records, never adopting their results.
    cleaned = slurm_admin.reconcile_jobs(work_dir, action="clean")
    cleaned_items = _by_folder(cleaned)
    assert cleaned_items["after-result"]["applied"] == "clean"
    assert cleaned_items["terminal-no-result"]["applied"] == "clean"
    assert cleaned_items["persistent-task"]["applied"] == "clean"
    assert cleaned_items["allocation"]["applied"] == "clean"
    assert not after_result.exists()
    assert not terminal_no_result.exists()
    assert after_record.exists()
    assert after_submit.exists()
    assert during.exists()


def test_adapter_forwards_reconcile_and_rejects_inconsistent_shared_dir(
    tmp_path, monkeypatch
):
    check = Mock()
    monkeypatch.setattr(adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    executor = adapters.create_slurm_executor(
        session, worker=Mock(), work_dir="jobs", reconcile="clean"
    )
    check.assert_called_once_with(
        (tmp_path / "jobs").resolve(), accounting=False, reconcile="clean"
    )
    try:
        with pytest.raises(ValueError, match="same reconcile"):
            adapters.create_slurm_executor(
                session, worker=Mock(), work_dir="./jobs", reconcile="check"
            )
    finally:
        executor.backend.worker_backend.shutdown()
        adapters.pytask_unconfigure(session)


def test_symlinked_child_is_not_cancelled_or_cleaned(tmp_path):
    if os.name != "posix":
        pytest.skip("Requires POSIX symlink support")
    work_dir = tmp_path / "jobs"
    _prepare_work_dir(work_dir)
    target = tmp_path / "outside"
    target.mkdir()
    (target / "job.json").write_text(
        json.dumps({"name": "outside", "state": "FAILED", "created_at": 1.0}),
        encoding="utf-8",
    )
    (work_dir / "link").symlink_to(target, target_is_directory=True)
    report = slurm_admin.reconcile_jobs(work_dir, action="clean")
    item = _by_folder(report)["link"]
    assert item["classification"] == "uncertain"
    assert item["owns_record"] is False
    assert target.exists()
    assert (target / "job.json").exists()


def _admin_entries(work_dir: Path):
    client = Mock()
    return (
        client,
        [
            lambda: slurm_admin.inspect_jobs(work_dir, client=client),
            lambda: slurm_admin.reconcile_jobs(work_dir, action="clean", client=client),
            lambda: slurm_admin.cancel_jobs(
                work_dir, ["anything"], client=client, yes=True
            ),
        ],
    )


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX symlink support")
def test_admin_entries_reject_symlinked_work_dir(tmp_path):
    real = tmp_path / "real"
    real.mkdir(mode=0o700)
    link = tmp_path / "jobs"
    link.symlink_to(real, target_is_directory=True)
    client, entries = _admin_entries(link)
    for entry in entries:
        with pytest.raises(RuntimeError, match="symlink"):
            entry()
    client.Jobs.load.assert_not_called()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX symlink support")
def test_admin_entries_reject_symlinked_work_dir_ancestor(tmp_path):
    real = tmp_path / "real"
    real.mkdir(mode=0o700)
    link = tmp_path / "parent"
    link.symlink_to(real, target_is_directory=True)
    client, entries = _admin_entries(tmp_path / "parent" / "jobs")
    for entry in entries:
        with pytest.raises(RuntimeError, match="symlink"):
            entry()
    client.Jobs.load.assert_not_called()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX permissions")
def test_admin_entries_reject_insecure_work_dir(tmp_path):
    work_dir = tmp_path / "jobs"
    work_dir.mkdir(mode=0o700)
    work_dir.chmod(0o777)
    client, entries = _admin_entries(work_dir)
    for entry in entries:
        with pytest.raises(RuntimeError, match="group or world accessible"):
            entry()
    client.Jobs.load.assert_not_called()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX permissions")
def test_admin_entries_reject_insecure_work_dir_ancestor(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o777)
    work_dir = shared / "jobs"
    work_dir.mkdir(mode=0o700)
    work_dir.chmod(0o700)
    client, entries = _admin_entries(work_dir)
    for entry in entries:
        with pytest.raises(RuntimeError, match=r"ancestor.*group or world writable"):
            entry()
    client.Jobs.load.assert_not_called()


def test_inspect_accounting_fallback_matches_number_and_name(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "first", name="same", number=10, state="SUBMITTING")
    _job_dir(work_dir, "second", name="same", number=20, state="SUBMITTING")
    client, db = Mock(), Mock()
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {
        20: SimpleNamespace(name="same", state="FAILED"),
        10: SimpleNamespace(name="same", state="COMPLETED"),
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    report = slurm_admin.inspect_jobs(work_dir, client=client, accounting=True)
    items = _by_folder(report)
    assert items["first"]["controller_state"] == "COMPLETED"
    assert items["second"]["controller_state"] == "FAILED"
    assert items["first"]["classification"] == "terminal_without_result"
    assert items["second"]["classification"] == "terminal_without_result"


def test_inspect_accounting_error_only_added_to_unresolved_jobs(tmp_path, monkeypatch):
    work_dir = tmp_path / "jobs"
    _job_dir(work_dir, "healthy", name="healthy", number=1, state="SUBMITTING")
    _job_dir(
        work_dir,
        "terminal",
        name="terminal",
        number=2,
        state="SUBMITTING",
        result=cloudpickle.dumps(_result()),
    )
    _job_dir(work_dir, "unresolved", name="unresolved", number=3, state="SUBMITTING")
    client, db = Mock(), Mock()
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="healthy", state="RUNNING"),
        2: SimpleNamespace(name="terminal", state="COMPLETED"),
    }
    db.Jobs.load.side_effect = RuntimeError("accounting down")
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    report = slurm_admin.inspect_jobs(work_dir, client=client, accounting=True)
    items = _by_folder(report)
    assert items["healthy"]["classification"] == "active"
    assert not any(
        "Accounting query failed" in text for text in items["healthy"]["diagnostics"]
    )
    assert items["terminal"]["classification"] == "terminal_with_result"
    assert not any(
        "Accounting query failed" in text for text in items["terminal"]["diagnostics"]
    )
    assert items["unresolved"]["classification"] == "uncertain"
    assert any(
        "Accounting query failed: accounting down" in text
        for text in items["unresolved"]["diagnostics"]
    )


def test_reconcile_cleanup_failure_reports_error_and_preserves(
    tmp_path, monkeypatch, caplog
):
    work_dir = tmp_path / "jobs"
    safe = _job_dir(work_dir, "safe", state="FAILED")
    monkeypatch.setattr(
        slurm.shutil, "rmtree", Mock(side_effect=OSError("busy filesystem"))
    )
    with caplog.at_level(logging.WARNING):
        report = slurm_admin.reconcile_jobs(work_dir, action="clean")
    item = _by_folder(report)["safe"]
    assert item["applied"] == "error"
    assert any("directory removal failed" in text for text in item["diagnostics"])
    assert safe.exists()
    assert "Cannot remove Slurm job directory" in caplog.text
