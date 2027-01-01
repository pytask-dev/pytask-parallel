from __future__ import annotations

import json
import logging
import os
import shutil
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
from pytask_parallel.executors.slurm import adapter as slurm_adapters
from pytask_parallel.executors.slurm import admin as slurm_admin
from pytask_parallel.executors.slurm import cli as slurm_cli
from pytask_parallel.executors.slurm import create_slurm_executor
from pytask_parallel.executors.slurm.backend import SlurmBackend
from pytask_parallel.executors.slurm.monitor import SlurmMonitor
from pytask_parallel.executors.slurm.recovery import check_previous_jobs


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
    result: bytes | None = None,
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
    (directory / "job.json").write_text(json.dumps(record), encoding="utf-8")
    if result is not None:
        (directory / "result").write_bytes(result)
    return directory


def _by_folder(report):
    return {Path(item["directory"]).name: item for item in report["jobs"]}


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
        check_previous_jobs(work_dir, accounting=False, reconcile="clean")
    assert not safe.exists()
    assert active.exists()
    assert (active / "job.json").exists()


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


def test_adapter_forwards_reconcile_and_rejects_inconsistent_shared_dir(
    tmp_path, monkeypatch
):
    check = Mock()
    monkeypatch.setattr(slurm_adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    executor = create_slurm_executor(
        session, worker=Mock(), work_dir="jobs", reconcile="clean"
    )
    check.assert_called_once_with(
        (tmp_path / "jobs").resolve(), accounting=False, reconcile="clean"
    )
    try:
        with pytest.raises(ValueError, match="same reconcile"):
            create_slurm_executor(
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
    monkeypatch.setattr(shutil, "rmtree", Mock(side_effect=OSError("busy filesystem")))
    with caplog.at_level(logging.WARNING):
        report = slurm_admin.reconcile_jobs(work_dir, action="clean")
    item = _by_folder(report)["safe"]
    assert item["applied"] == "error"
    assert any("directory removal failed" in text for text in item["diagnostics"])
    assert safe.exists()
    assert "Cannot remove Slurm job directory" in caplog.text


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
    client = Mock()
    client.Jobs.load.return_value = {
        51: SimpleNamespace(name="submitted", state="RUNNING"),
        52: SimpleNamespace(
            name="monitoring", state="PENDING", state_reason="Priority"
        ),
        53: SimpleNamespace(name="done", state="COMPLETED"),
        54: SimpleNamespace(name="failed", state="FAILED"),
    }
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)

    report = slurm_admin.inspect_jobs(work_dir)
    items = _by_folder(report)
    assert items["after-record"]["classification"] == "uncertain"
    assert items["after-submit"]["classification"] == "active"
    assert items["during"]["classification"] == "active"
    assert items["after-result"]["classification"] == "terminal_with_result"
    assert items["terminal-no-result"]["classification"] == "terminal_without_result"

    with pytest.raises(ExecutionStateUnknownError):
        check_previous_jobs(work_dir, accounting=False)
    assert after_record.exists()
    assert after_submit.exists()
    assert during.exists()

    cleaned = slurm_admin.reconcile_jobs(work_dir, action="clean")
    cleaned_items = _by_folder(cleaned)
    assert cleaned_items["after-result"]["applied"] == "clean"
    assert cleaned_items["terminal-no-result"]["applied"] == "clean"
    assert not after_result.exists()
    assert not terminal_no_result.exists()
    assert after_record.exists()
    assert after_submit.exists()
    assert during.exists()
