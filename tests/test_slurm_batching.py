from __future__ import annotations

import json
import shlex
import time
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import Mock
from unittest.mock import call

import cloudpickle
import pytest
from pytask import ExecutionStateUnknownError
from pytask import ExitCode
from pytask import Mark
from pytask import Task
from pytask import TaskExecutionStatus
from pytask import TaskResult
from pytask import TaskWorker
from pytask import build

from pytask_parallel import slurm
from pytask_parallel import slurm_cli
from pytask_parallel import slurm_submission
from pytask_parallel.adapters import create_slurm_executor
from pytask_parallel.slurm import SlurmBackend
from pytask_parallel.slurm import SlurmMonitor
from pytask_parallel.slurm import SubmissionLimiter
from pytask_parallel.slurm_cli import SlurmSubmissionError


def _task(
    tmp_path: Path,
    name: str,
    *,
    timeout: str | None = None,
    cpus: int | None = None,
    marker: str | None = None,
) -> Task:
    markers = []
    if timeout is not None:
        markers.append(Mark(name="slurm", args=(), kwargs={"time_limit": timeout}))
    if marker is not None:
        markers.append(Mark(name=marker, args=(), kwargs={}))
    task = Task(
        base_name=name,
        path=tmp_path / "task.py",
        function=json.dumps,
        markers=markers,
    )
    if cpus is not None:
        task.attributes["_resources"] = {"cpus": cpus}
    return task


def _result(text: str = "ok") -> TaskResult:
    return TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout=text,
        stderr="",
    )


def _write_result(directory: Path, text: str = "ok") -> None:
    (directory / "result").write_bytes(cloudpickle.dumps(_result(text)))


def _backend(tmp_path: Path, client: Mock, **kwargs):
    monitor = SlurmMonitor(1)
    monitor.client = client
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path,
        {},
        monitor,
        30,
        **kwargs,
    )
    return monitor, backend


def _submitter(client: Mock, submitted: list[dict], start: int = 100):
    def description(**kwargs):
        submitted.append(kwargs)
        number = start + len(submitted) - 1
        return SimpleNamespace(submit=lambda: number)

    client.JobSubmitDescription.side_effect = description


def _rows_for(jobs, states: dict[int, str]) -> dict[int | str, SimpleNamespace]:
    rows: dict[int | str, SimpleNamespace] = {}
    for job in jobs:
        state = states.get(id(job))
        if state is None:
            continue
        name = job.record["name"]
        if job.index is None:
            rows[job.number] = SimpleNamespace(
                name=name, state=state, state_reason=None
            )
        else:
            rows[f"{job.number}_{job.index}"] = SimpleNamespace(
                name=name,
                state=state,
                state_reason=None,
                array_id=job.number,
                array_task_id=job.index,
                array_tasks_waiting=None,
            )
    return rows


def _wait_until(predicate, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            msg = "Condition not reached"
            raise AssertionError(msg)
        time.sleep(0.005)


def test_defaults_keep_single_synchronous_jobs(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(tmp_path, client)
    task = _task(tmp_path, "a")
    job = backend.submit(task, task)
    assert job.number == 100
    assert job.index is None
    assert submitted[0].get("array") is None
    assert not any(backend._manager for _ in [0])  # noqa: SLF001
    monitor.poll = Mock()
    backend.shutdown()


def test_compatible_tasks_form_one_array_and_incompatible_stay_separate(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(tmp_path, client, array_size=3, batch_window=10.0)
    try:
        tasks = [
            _task(tmp_path, "a"),
            _task(tmp_path, "b"),
            _task(tmp_path, "c", timeout="00:10:00"),
            _task(tmp_path, "d", cpus=2),
            _task(tmp_path, "e"),
        ]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        assert len(submitted) == 3
        arrays = [call.get("array") for call in submitted]
        assert arrays.count("1-3") == 1
        assert arrays.count(None) == 2
        assert {
            call.get("cpus_per_task") for call in submitted if call.get("array") is None
        } >= {None, 2}
        assert {call.get("time_limit") for call in submitted} >= {"00:10:00"}
        element_jobs = [job for job in jobs if job.index is not None]
        assert sorted(job.index for job in element_jobs) == [1, 2, 3]
        assert len({job.identity for job in jobs}) == 5
        assert len({job.directory for job in jobs}) == 5
        for job in element_jobs:
            record = json.loads((job.directory / "job.json").read_text())
            assert record["array_task_id"] == job.index
            assert record["array_size"] == 3
            assert record["job_id"] == job.number
        script = submitted[arrays.index("1-3")]["script"]
        assert 'case "${SLURM_ARRAY_TASK_ID:-1}"' in script
        assert "1)" in script
        assert "3)" in script
        assert "job.log" in script
        # No monitor rows: all jobs are still active.
        assert len(monitor.jobs) == 5
    finally:
        backend.shutdown()


def test_array_priority_and_environment_are_part_of_compatibility(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    _monitor, backend = _backend(tmp_path, client, array_size=4, batch_window=10.0)
    try:
        first = _task(tmp_path, "a", marker="try_first")
        normal = _task(tmp_path, "b")
        other = _task(tmp_path, "c", marker="try_first")
        jobs = [backend.submit(task, task) for task in (first, normal, other)]
        backend.flush()
        assert len(submitted) == 2
        assert sorted(call.get("array") or "single" for call in submitted) == [
            "1-2",
            "single",
        ]
        assert len({job.identity for job in jobs}) == 3
    finally:
        backend.shutdown()


def test_array_concurrency_option_is_passed_to_sbatch(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    _monitor, backend = _backend(
        tmp_path,
        client,
        array_size=3,
        batch_window=10.0,
        array_concurrency=2,
    )
    try:
        tasks = [_task(tmp_path, f"a{i}") for i in range(3)]
        for task in tasks:
            backend.submit(task, task)
        backend.flush()
        assert len(submitted) == 1
        assert submitted[0]["array"] == "1-3%2"
        assert all(
            "array_task_id" in record
            for record in [
                json.loads(path.read_text()) for path in tmp_path.glob("*/job.json")
            ]
        )
    finally:
        backend.shutdown()


def test_array_result_and_failure_isolation(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(tmp_path, client, array_size=3, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{i}") for i in range(3)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        assert len(submitted) == 1
        _write_result(jobs[0].directory, "one")
        _write_result(jobs[2].directory, "three")
        rows = _rows_for(
            jobs,
            {
                id(jobs[0]): "COMPLETED",
                id(jobs[1]): "TIMEOUT",
                id(jobs[2]): "COMPLETED",
            },
        )
        client.Jobs.load.return_value = rows
        monitor.poll()
        assert jobs[0].result(timeout=0).stdout == "one"
        with pytest.raises(RuntimeError, match="TIMEOUT"):
            jobs[1].result(timeout=0)
        assert jobs[2].result(timeout=0).stdout == "three"
        assert not jobs[0].directory.exists()
        assert not jobs[2].directory.exists()
        assert jobs[1].directory.exists()
        assert not monitor.jobs
        # Sibling failure did not cancel or delete the failed sibling's payload.
        assert (jobs[1].directory / "job.json").exists()
    finally:
        backend.shutdown()


def test_array_logs_live_outside_element_directories_until_array_finishes(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        assert len(submitted) == 1
        description = submitted[0]
        assert description["expand_standard_output"] is True
        pattern = description["standard_output"]
        assert "%A_%a" in pattern
        assert Path(pattern).parent == tmp_path
        assert all(Path(pattern).parent != job.directory for job in jobs)
        log_paths = [
            Path(pattern.replace("%A", str(job.number)).replace("%a", str(job.index)))
            for job in jobs
        ]
        for path in log_paths:
            path.write_text("slurm output", encoding="utf-8")

        _write_result(jobs[0].directory, "one")
        client.Jobs.load.return_value = _rows_for(jobs, {id(jobs[0]): "COMPLETED"})
        monitor.poll()
        assert jobs[0].result(timeout=0).stdout == "one"
        assert not jobs[0].directory.exists()
        assert jobs[1].directory.exists()
        assert all(path.exists() for path in log_paths)

        _write_result(jobs[1].directory, "two")
        client.Jobs.load.return_value = _rows_for(
            jobs, {id(jobs[0]): "COMPLETED", id(jobs[1]): "COMPLETED"}
        )
        monitor.poll()
        assert jobs[1].result(timeout=0).stdout == "two"
        assert all(not path.exists() for path in log_paths)
        assert not list(tmp_path.iterdir())
    finally:
        backend.shutdown()


@pytest.mark.parametrize("failure", ["progress", "registration"])
def test_unexpected_batch_submission_failure_settles_group_unknown(tmp_path, failure):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    _monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        if failure == "progress":

            def broken_progress(progress):
                if progress.status is TaskExecutionStatus.SUBMITTED:
                    msg = "progress callback failed"
                    raise RuntimeError(msg)

            for job in jobs:
                job.publish = broken_progress
        else:
            for job in jobs:
                job.add_done_callback = Mock(  # type: ignore[method-assign]
                    side_effect=RuntimeError("registration callback failed")
                )
        backend.flush()
        _wait_until(lambda: all(job.done() for job in jobs))
        manager = backend._manager  # noqa: SLF001
        assert manager is not None
        assert manager._uncertain is not None  # noqa: SLF001
        assert "could not be confirmed" in manager._uncertain  # noqa: SLF001
        assert f"{failure} callback failed" in manager._uncertain  # noqa: SLF001
        for job in jobs:
            error = job.exception(timeout=0)
            assert isinstance(error, ExecutionStateUnknownError)
            assert "could not be confirmed" in str(error)
            assert job.directory.exists()
            assert (job.directory / "job.json").exists()
        assert len(submitted) == 1

        late_task = _task(tmp_path, "late")
        late = backend.submit(late_task, late_task)
        assert isinstance(late.exception(timeout=0), ExecutionStateUnknownError)
        assert not late.directory.exists()
        assert len(submitted) == 1
    finally:
        backend.shutdown()


def test_limiter_enforces_interval_longer_than_submission_window():
    now = [0.0]
    limiter = SubmissionLimiter(
        max_submissions=1,
        window=5.0,
        min_interval=20.0,
        clock=lambda: now[0],
    )
    assert limiter.delay() == 0.0
    limiter.record()
    assert limiter.delay() == 20.0
    now[0] = 3.0
    assert limiter.delay() == 17.0
    now[0] = 5.0
    assert limiter.delay() == 15.0
    assert not limiter.can_submit()
    now[0] = 19.0
    assert limiter.delay() == 1.0
    now[0] = 20.0
    assert limiter.delay() == 0.0
    limiter.record()
    assert limiter.delay() == 20.0


def test_next_group_removes_empty_candidates_without_stale_index(tmp_path):
    manager = slurm_submission.SubmissionManager(
        Mock(),
        array_size=2,
        batch_window=1.0,
        array_concurrency=None,
        max_pending_arrays=None,
        limiter=SubmissionLimiter(),
    )

    def make_job(name, *, done):
        job = slurm.SlurmJob(Mock(), 0, tmp_path / name)
        if done:
            job.set_result(_result())
        return job

    empty = slurm_submission._BatchGroup(  # noqa: SLF001
        ("empty",), 1, jobs=[make_job("empty", done=True)]
    )
    first = slurm_submission._BatchGroup(  # noqa: SLF001
        ("first",), 2, jobs=[make_job("first", done=False)]
    )
    second = slurm_submission._BatchGroup(  # noqa: SLF001
        ("second",), 3, jobs=[make_job("second", done=False)]
    )
    manager._ready.extend([empty, first, second])  # noqa: SLF001
    selected, wait_until = manager._next_group_locked(0.0)  # noqa: SLF001
    assert selected is first
    assert wait_until is None
    assert list(manager._ready) == [second]  # noqa: SLF001
    selected, wait_until = manager._next_group_locked(0.0)  # noqa: SLF001
    assert selected is second
    assert wait_until is None
    assert list(manager._ready) == []  # noqa: SLF001


def test_array_grouped_pending_row_and_progress(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{i}") for i in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        progress = []
        for job in jobs:
            job.publish = lambda value, progress=progress: progress.append(value)
        name = jobs[0].record["name"]
        rows = {
            f"{jobs[0].number}_[1-2%1]": SimpleNamespace(
                name=name,
                state="PENDING",
                state_reason="Resources",
                array_id=jobs[0].number,
                array_task_id=None,
                array_tasks_waiting="1-2%1",
            )
        }
        client.Jobs.load.return_value = rows
        monitor.poll()
        assert [item.external_id for item in progress] == [
            f"{jobs[0].number}_1",
            f"{jobs[0].number}_2",
        ]
        assert all(item.status == TaskExecutionStatus.QUEUED for item in progress)
        assert all(item.detail == "Resources" for item in progress)
    finally:
        backend.shutdown()


def test_array_element_cancel_retry_targets_only_element(tmp_path):
    client = Mock()
    rows = {
        "100_1": SimpleNamespace(
            name="wave",
            state="RUNNING",
            state_reason=None,
            array_id=100,
            array_task_id=1,
            array_tasks_waiting=None,
        ),
        "100_2": SimpleNamespace(
            name="wave",
            state="RUNNING",
            state_reason=None,
            array_id=100,
            array_task_id=2,
            array_tasks_waiting=None,
        ),
    }
    client.Jobs.load.return_value = rows
    monitor = SlurmMonitor(1)
    monitor.client = client
    directory = tmp_path / "job"
    directory.mkdir()
    job = slurm.SlurmJob(client, 100, directory, index=2)
    job.record = {"name": "wave"}
    job.running_ids = set()
    monitor.jobs["wave"] = (job, 30)
    client.Job.return_value.cancel.side_effect = [RuntimeError("offline"), None]
    assert not job.cancel()
    assert not job.cancel_sent
    monitor._retry_cancellations(monitor.jobs)  # noqa: SLF001
    assert job.cancel_sent
    assert client.Job.call_args_list == [call("100_2"), call("100_2")]
    client.Job.assert_any_call("100_2")
    assert all(call_args.args != (100,) for call_args in client.Job.call_args_list)


def test_array_element_cancel_retry_cancels_grouped_pending_element(tmp_path):
    client = Mock()
    client.Jobs.load.return_value = {
        100: SimpleNamespace(
            name="wave",
            state="PENDING",
            state_reason="Resources",
            array_id=100,
            array_task_id=None,
            array_tasks_waiting="2",
        )
    }
    monitor = SlurmMonitor(1)
    monitor.client = client
    directory = tmp_path / "job"
    directory.mkdir()
    job = slurm.SlurmJob(client, 100, directory, index=2)
    job.record = {"name": "wave"}
    job.running_ids = set()
    job.requested = True
    job.cancel_since = 0.0
    monitor.jobs["wave"] = (job, 30)
    monitor._retry_cancellations(monitor.jobs)  # noqa: SLF001
    assert job.cancel_sent
    client.Job.assert_called_once_with("100_2")


def test_array_element_cancel_and_name_verification(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(tmp_path, client, array_size=3, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{i}") for i in range(3)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        jobs[1].record["state"] = "RUNNING"
        name = jobs[0].record["name"]
        rows = {
            f"{jobs[0].number}_{index}": SimpleNamespace(
                name=name,
                state="RUNNING",
                state_reason=None,
                array_id=jobs[0].number,
                array_task_id=index,
                array_tasks_waiting=None,
            )
            for index in (1, 2, 3)
        }
        client.Jobs.load.return_value = rows
        assert not jobs[1].cancel()
        client.Job.assert_called_once_with(f"{jobs[0].number}_2")
        client.Job.return_value.cancel.assert_called_once_with()
        # Wrong controller name blocks cancellation.
        client.Job.reset_mock()
        bad = dict(rows)
        bad[f"{jobs[0].number}_3"] = SimpleNamespace(
            name="foreign",
            state="RUNNING",
            state_reason=None,
            array_id=jobs[0].number,
            array_task_id=3,
            array_tasks_waiting=None,
        )
        client.Jobs.load.return_value = bad
        assert not jobs[2].cancel()
        client.Job.assert_not_called()
        assert jobs[2].cancel_blocked
        rows[f"{jobs[0].number}_2"] = SimpleNamespace(
            name=name,
            state="CANCELLED",
            state_reason=None,
            array_id=jobs[0].number,
            array_task_id=2,
            array_tasks_waiting=None,
        )
        client.Jobs.load.return_value = rows
        monitor.poll()
        assert jobs[1].cancelled()
        assert not jobs[0].done()
        assert not jobs[2].done()
    finally:
        backend.shutdown()


def test_array_purged_element_fails_unknown_preserving_files(tmp_path, monkeypatch):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    try:
        tasks = [_task(tmp_path, f"a{i}") for i in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        _write_result(jobs[0].directory, "done")
        rows = _rows_for(jobs, {id(jobs[0]): "COMPLETED"})
        client.Jobs.load.return_value = rows
        monitor.poll()
        assert jobs[0].result(timeout=0).stdout == "done"
        assert not jobs[1].done()
        clock[0] = 200.0
        monitor.poll()
        with pytest.raises(ExecutionStateUnknownError, match="without a result"):
            jobs[1].result(timeout=0)
        assert jobs[1].directory.exists()
        assert not monitor.jobs
    finally:
        backend.shutdown()


def test_array_accounting_fallback_for_missing_element(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(
        tmp_path, client, accounting=True, array_size=2, batch_window=10.0
    )
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    try:
        tasks = [_task(tmp_path, f"a{i}") for i in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        name = jobs[0].record["name"]
        client.Jobs.load.return_value = {}
        db.Jobs.load.return_value = {
            f"{jobs[0].number}_1": SimpleNamespace(
                name=name,
                state="COMPLETED",
                array_id=jobs[0].number,
                array_task_id=1,
            ),
            f"{jobs[0].number}_2": SimpleNamespace(
                name=name,
                state="OUT_OF_MEMORY",
                array_id=jobs[0].number,
                array_task_id=2,
            ),
        }
        _write_result(jobs[0].directory, "ok")
        monitor.poll()
        assert jobs[0].result(timeout=0).stdout == "ok"
        with pytest.raises(RuntimeError, match="OUT_OF_MEMORY"):
            jobs[1].result(timeout=0)
    finally:
        backend.shutdown()


def test_array_parent_row_without_element_is_not_terminal(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(
        tmp_path, client, accounting=True, array_size=2, batch_window=10.0
    )
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    try:
        tasks = [_task(tmp_path, f"a{i}") for i in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        name = jobs[0].record["name"]
        client.Jobs.load.return_value = {}
        db.Jobs.load.return_value = {
            jobs[0].number: SimpleNamespace(name=name, state="CANCELLED")
        }
        monitor.poll()
        clock[0] = 200.0
        monitor.poll()
        with pytest.raises(ExecutionStateUnknownError):
            jobs[0].result(timeout=0)
    finally:
        backend.shutdown()


def test_batch_window_flushes_partial_group_without_manual_flush(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    called = Event()

    def description(**kwargs):
        submitted.append(kwargs)
        called.set()
        return SimpleNamespace(submit=lambda: 200)

    client.JobSubmitDescription.side_effect = description
    _monitor, backend = _backend(tmp_path, client, array_size=10, batch_window=0.05)
    try:
        for index in range(2):
            task = _task(tmp_path, f"a{index}")
            backend.submit(task, task)
        assert called.wait(3)
        assert len(submitted) == 1
        assert submitted[0]["array"] == "1-2"
    finally:
        backend.shutdown()


def test_zero_window_disables_batching(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    _monitor, backend = _backend(tmp_path, client, array_size=10, batch_window=0)
    try:
        for index in range(2):
            task = _task(tmp_path, f"a{index}")
            backend.submit(task, task)
        backend.flush()
        assert len(submitted) == 2
        assert [call.get("array") for call in submitted] == [None, None]
    finally:
        backend.shutdown()


def test_buffered_cancel_removes_payload_without_slurm_call(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    _monitor, backend = _backend(tmp_path, client, array_size=5, batch_window=10.0)
    try:
        cancelled = _task(tmp_path, "cancelled")
        kept = _task(tmp_path, "kept")
        first = backend.submit(cancelled, cancelled)
        second = backend.submit(kept, kept)
        directory = first.directory
        assert first.cancel()
        assert first.cancelled()
        assert not directory.exists()
        assert not second.cancelled()
        backend.shutdown()
        assert len(submitted) == 1
        assert submitted[0].get("array") is None
        assert second.record["job_id"] == 100
    finally:
        backend.shutdown()


def test_shutdown_flushes_buffered_batch_deterministically(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    _monitor, backend = _backend(tmp_path, client, array_size=4, batch_window=100.0)
    tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
    jobs = [backend.submit(task, task) for task in tasks]
    backend.shutdown()
    assert len(submitted) == 1
    assert submitted[0]["array"] == "1-2"
    assert [job.index for job in jobs] == [1, 2]
    assert jobs[0].result  # futures remain usable after shutdown state


def test_submission_failure_classification(tmp_path):
    client = Mock()
    client.JobSubmitDescription.return_value.submit.side_effect = SlurmSubmissionError(
        "Invalid partition"
    )
    _monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        for job in jobs:
            with pytest.raises(SlurmSubmissionError, match="Invalid partition"):
                job.result(timeout=0)
        assert not list(tmp_path.iterdir())
    finally:
        backend.shutdown()


def test_cancel_finished_batched_job_preserves_uncertain_directory(tmp_path):
    client = Mock()

    def submit():
        msg = "lost"
        raise TimeoutError(msg)

    client.JobSubmitDescription.return_value = SimpleNamespace(submit=submit)
    _monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        assert all(job.done() for job in jobs)
        directories = [job.directory for job in jobs]
        for job in jobs:
            with pytest.raises(
                ExecutionStateUnknownError, match="could not be confirmed"
            ):
                job.result(timeout=0)
        manager = backend._manager  # noqa: SLF001
        for job, directory in zip(jobs, directories, strict=True):
            assert job.cancel() is False
            assert manager.cancel_job(job) is False
            assert directory.exists()
            assert (directory / "job.json").exists()
    finally:
        backend.shutdown()


def test_cancel_finished_batched_job_after_definite_failure(tmp_path):
    client = Mock()
    client.JobSubmitDescription.return_value.submit.side_effect = SlurmSubmissionError(
        "Invalid partition"
    )
    _monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        assert all(job.done() for job in jobs)
        directories = [job.directory for job in jobs]
        for job in jobs:
            with pytest.raises(SlurmSubmissionError, match="Invalid partition"):
                job.result(timeout=0)
        manager = backend._manager  # noqa: SLF001
        for job, directory in zip(jobs, directories, strict=True):
            assert job.cancel() is False
            assert manager.cancel_job(job) is False
            assert not directory.exists()
    finally:
        backend.shutdown()


def test_ambiguous_array_submission_preserves_all_records_and_stops_more(tmp_path):
    client = Mock()
    calls = []

    def description(**kwargs):
        calls.append(kwargs)
        if len(calls) == 1:

            def lose():
                msg = "lost"
                raise TimeoutError(msg)

            return SimpleNamespace(submit=lose)
        return SimpleNamespace(submit=lambda: 300)

    client.JobSubmitDescription.side_effect = description
    _monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(4)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        _wait_until(lambda: all(job.done() for job in jobs))
        for job in jobs:
            with pytest.raises(
                ExecutionStateUnknownError, match="could not be confirmed"
            ):
                job.result(timeout=0)
        assert len(calls) == 1
        directories = list(tmp_path.iterdir())
        assert len(directories) == 2
        for directory in directories:
            record = json.loads((directory / "job.json").read_text())
            assert record["state"] == "SUBMITTING"
            assert "job_id" not in record
    finally:
        backend.shutdown()


def test_submission_settings_validation(tmp_path):
    session = Mock(config={"root": tmp_path})

    bad_options: list[dict[str, Any]] = [
        {"array_size": 0},
        {"array_size": True},
        {"batch_window": -1},
        {"batch_window": float("nan")},
        {"array_size": 1, "batch_window": 0.1},
        {"batch_window": 0},
        {"array_concurrency": 0},
        {"array_concurrency": 1},
        {"max_submissions": 0},
        {"submission_window": 0},
        {"min_submission_interval": -1},
        {"max_pending_arrays": 0},
        {"allocation": "unknown"},
        {"max_tasks_per_allocation": 0},
        {"max_tasks_per_allocation": 2},
        {"allocation": "per_task", "allocation_idle_timeout": 60},
        {"allocation": "per_task", "allocation_teardown_timeout": 5},
        {"allocation_idle_timeout": 0},
        {"allocation_teardown_timeout": 0},
        {"allocation_teardown_timeout": -1},
        {"allocation_teardown_timeout": float("nan")},
        {"allocation_teardown_timeout": True},
        {"reconcile": "unknown"},
        {"array_size": 2, "allocation": "persistent"},
    ]
    for options in bad_options:
        with pytest.raises(ValueError, match="Slurm"):
            create_slurm_executor(session, worker=Mock(), **options)


def test_limiter_fake_clock_count_and_interval():
    now = [0.0]
    limiter = SubmissionLimiter(
        max_submissions=2,
        window=10.0,
        min_interval=1.0,
        clock=lambda: now[0],
    )
    assert limiter.delay() == 0
    limiter.record()
    assert limiter.delay() == 1
    now[0] = 1.0
    assert limiter.can_submit()
    limiter.record()
    assert limiter.delay() == 9.0
    now[0] = 10.0
    assert limiter.delay() == 0
    limiter.record()
    assert limiter.delay() == 1.0
    now[0] = 20.0
    assert limiter.delay() == 0


def test_limiter_preserves_fifo_fairness_and_window_roll():
    now = [0.0]
    limiter = SubmissionLimiter(max_submissions=1, window=5.0, clock=lambda: now[0])
    limiter.record()
    assert limiter.delay() == 5.0
    now[0] = 5.0
    assert limiter.delay() == 0
    limiter.record()
    now[0] = 9.0
    assert limiter.delay() == 1.0


def test_throttled_submissions_are_spaced_without_blocking_submit(tmp_path):
    client = Mock()
    submitted: list[tuple[dict, float]] = []
    first_started = Event()
    release_first = Event()

    def description(**kwargs):
        if not submitted:
            first_started.set()
            assert release_first.wait(5)
        submitted.append((kwargs, time.monotonic()))
        number = 100 + len(submitted)
        return SimpleNamespace(submit=lambda: number)

    client.JobSubmitDescription.side_effect = description
    _monitor, backend = _backend(
        tmp_path,
        client,
        array_size=1,
        min_submission_interval=0.05,
    )
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        assert first_started.wait(5)
        assert len(jobs) == 2
        release_first.set()
        _wait_until(lambda: len(submitted) == 2 and all(job.number for job in jobs))
        assert submitted[1][1] - submitted[0][1] >= 0.04
        assert all(job.number >= 101 for job in jobs)
    finally:
        release_first.set()
        backend.shutdown()


def test_max_pending_arrays_backpressure_releases_after_completion(tmp_path):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(
        tmp_path,
        client,
        array_size=2,
        batch_window=10.0,
        max_pending_arrays=1,
    )
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(4)]
        jobs = [backend.submit(task, task) for task in tasks]
        _wait_until(lambda: len(submitted) == 1)
        assert submitted[0]["array"] == "1-2"
        # Second array is ready but blocked by the active-array limit.
        time.sleep(0.05)
        assert len(submitted) == 1
        _write_result(jobs[0].directory)
        _write_result(jobs[1].directory)
        rows = _rows_for(jobs[:2], {id(jobs[0]): "COMPLETED", id(jobs[1]): "COMPLETED"})
        client.Jobs.load.return_value = rows
        monitor.poll()
        _wait_until(lambda: len(submitted) == 2)
        assert submitted[1]["array"] == "1-2"
    finally:
        backend.shutdown()


def test_engine_dispatches_array_and_reports_per_task(tmp_path, monkeypatch):
    client = Mock()
    calls: list[dict] = []
    rows: dict[int | str, SimpleNamespace] = {}

    def description(**kwargs):
        calls.append(kwargs)
        number = 100 + len(calls)
        script = kwargs.get("script", "")
        element_dirs = []
        for line in script.splitlines():
            if ") dir=" in line:
                _, assignment = line.split(" dir=", 1)
                assignment = assignment.rsplit(" ;;", 1)[0]
                element_dirs.append(shlex.split(assignment)[0])
        if element_dirs:
            for index, directory in enumerate(element_dirs, 1):
                Path(directory, "result").write_bytes(
                    cloudpickle.dumps(_result(f"ok-{index}"))
                )
                rows[f"{number}_{index}"] = SimpleNamespace(
                    name=kwargs["name"],
                    state="COMPLETED",
                    state_reason=None,
                    array_id=number,
                    array_task_id=index,
                    array_tasks_waiting=None,
                )
        else:
            directory = Path(kwargs["standard_output"]).parent
            (directory / "result").write_bytes(cloudpickle.dumps(_result("single")))
            rows[number] = SimpleNamespace(
                name=kwargs["name"], state="COMPLETED", state_reason=None
            )
        return SimpleNamespace(submit=lambda: number)

    client.JobSubmitDescription.side_effect = description
    client.Jobs.load.side_effect = lambda **_kwargs: dict(rows)
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    (tmp_path / "task_engine_array.py").write_text(
        "from pytask import task\n\n"
        "@task(executor='batch')\n"
        "def task_a(): pass\n\n"
        "@task(executor='batch')\n"
        "def task_b(): pass\n\n"
        "@task(executor='batch')\n"
        "def task_c(): pass\n",
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={
            "batch": {
                "type": "slurm",
                "work_dir": str(tmp_path / "jobs"),
                "n_workers": 3,
                "array_size": 3,
                "batch_window": 5.0,
                "poll_interval": 0.01,
            }
        },
    )
    assert session.exit_code == ExitCode.OK
    assert len(calls) == 1
    assert calls[0]["array"] == "1-3"
    assert len(session.execution_reports) == 3
    external_ids = set()
    for report in session.execution_reports:
        assert report.progress is not None
        external_ids.add(report.progress.external_id)
        assert report.progress.status == TaskExecutionStatus.RETRIEVING
    assert external_ids == {"101_1", "101_2", "101_3"}
    assert not list((tmp_path / "jobs").iterdir())


def test_cancel_during_async_submission_holds_capacity_then_cancels(tmp_path):
    client = Mock()
    submitting = Event()
    release = Event()

    def submit():
        submitting.set()
        assert release.wait(5)
        return 500

    client.JobSubmitDescription.return_value = SimpleNamespace(submit=submit)
    client.Job.load.return_value = SimpleNamespace(name="x", state="RUNNING")
    monitor, backend = _backend(
        tmp_path,
        client,
        array_size=1,
        max_submissions=1,
        submission_window=60,
    )
    try:
        task = _task(tmp_path, "a")
        job = backend.submit(task, task)
        assert submitting.wait(5)
        # Name is known once the description was built? It is written before submit.
        record_path = next(tmp_path.glob("*/job.json"))
        name = json.loads(record_path.read_text())["name"]
        client.Job.load.return_value = SimpleNamespace(name=name, state="RUNNING")
        assert not job.cancel()
        release.set()
        _wait_until(lambda: job.number == 500)
        _wait_until(lambda: client.Job.return_value.cancel.called)
        client.Job.assert_called_with(500)
        client.Jobs.load.return_value = {
            500: SimpleNamespace(name=name, state="CANCELLED", state_reason=None)
        }
        monitor.poll()
        assert job.cancelled()
    finally:
        release.set()
        backend.shutdown()


def test_persistent_options_forward_teardown_timeout(tmp_path, monkeypatch):
    from pytask_parallel import adapters  # noqa: PLC0415

    check = Mock()
    monkeypatch.setattr(adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    executor = adapters.create_slurm_executor(
        session,
        worker=Mock(),
        work_dir="jobs",
        allocation="persistent",
        max_tasks_per_allocation=5,
        allocation_idle_timeout=12,
        allocation_teardown_timeout=3,
    )
    backend = executor.backend.worker_backend
    assert isinstance(backend, SlurmBackend)
    try:
        assert backend.max_tasks_per_allocation == 5
        assert backend.allocation_idle_timeout == 12
        assert backend.allocation_teardown_timeout == 3
    finally:
        backend.shutdown()
        adapters.pytask_unconfigure(session)


def test_closed_submission_manager_removes_staged_payload(tmp_path):
    client = Mock()
    _monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=1.0)
    backend.shutdown()
    before = set(tmp_path.iterdir())
    task = _task(tmp_path, "closed")
    with pytest.raises(RuntimeError, match="closed Slurm executor"):
        backend.submit(task, task)
    assert set(tmp_path.iterdir()) == before


def test_cancel_sending_job_checks_state_under_condition_lock(tmp_path):
    manager = slurm._SubmissionManager(  # noqa: SLF001
        Mock(),
        array_size=2,
        batch_window=1.0,
        array_concurrency=None,
        max_pending_arrays=None,
        limiter=SubmissionLimiter(),
    )
    job = slurm.SlurmJob(Mock(), 0, tmp_path / "job")
    job.record = {"name": "ours", "state": "SUBMITTED"}
    lock_owned: list[bool] = []

    class SendingGroup:
        def __init__(self) -> None:
            self.key = ("same",)
            self.jobs = [job]

        @property
        def sending(self) -> bool:
            condition = cast("Any", manager.condition)
            lock_owned.append(condition._is_owned())  # noqa: SLF001
            return True

    job._batch_group = SendingGroup()  # noqa: SLF001
    job.batcher = manager
    job.submitted = False
    assert manager.cancel_job(job) is False
    assert lock_owned == [True]
    assert job.requested
    assert list(job._batch_group.jobs) == [job]  # noqa: SLF001


def test_cancel_during_send_group_preserves_snapshot_and_payload(tmp_path, monkeypatch):
    client = Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(tmp_path, client, array_size=2, batch_window=10.0)
    send_started = Event()
    release_send = Event()
    captured: list[Any] = []
    original_send = backend._send_group  # noqa: SLF001

    def paused_send(jobs):
        captured.append(jobs)
        send_started.set()
        assert release_send.wait(5)
        return original_send(jobs)

    monkeypatch.setattr(backend, "_send_group", paused_send)
    try:
        tasks = [_task(tmp_path, "a"), _task(tmp_path, "b")]
        jobs = [backend.submit(task, task) for task in tasks]
        assert send_started.wait(5)
        group = jobs[0]._batch_group  # noqa: SLF001
        assert group is jobs[1]._batch_group  # noqa: SLF001
        assert group.sending
        assert isinstance(captured[0], tuple)
        snapshot = list(captured[0])
        assert snapshot == list(group.jobs) == jobs
        paths = [job.directory for job in jobs]
        assert all((path / "input").exists() for path in paths)
        assert not jobs[0].cancel()
        assert jobs[0].requested
        assert list(group.jobs) == snapshot
        assert captured[0] == tuple(snapshot)
        assert all((path / "input").exists() for path in paths)
        release_send.set()
        _wait_until(lambda: all(job.number == 100 for job in jobs))
        client.Jobs.load.return_value = _rows_for(
            jobs,
            {id(jobs[0]): "CANCELLED", id(jobs[1]): "CANCELLED"},
        )
        monitor.poll()
        assert jobs[0].cancelled()
    finally:
        release_send.set()
        backend.shutdown()


def test_array_accounting_failure_does_not_poison_healthy_sibling(
    tmp_path, monkeypatch
):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client, db = Mock(), Mock()
    submitted: list[dict] = []
    _submitter(client, submitted)
    monitor, backend = _backend(
        tmp_path, client, accounting=True, array_size=2, batch_window=10.0
    )
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        backend.flush()
        client.Jobs.load.return_value = _rows_for(jobs[:1], {id(jobs[0]): "RUNNING"})
        db.Jobs.load.side_effect = RuntimeError("accounting down")
        monitor.poll()
        assert not jobs[0].done()
        assert jobs[0].record["state"] == "RUNNING"
        assert jobs[0].identity in backend.running_ids
        assert jobs[1].outage_since == 100.0
        assert not jobs[1].done()
        _write_result(jobs[1].directory, "recovered")
        db.Jobs.load.side_effect = None
        db.Jobs.load.return_value = {
            f"{jobs[0].number}_2": SimpleNamespace(
                name=jobs[1].record["name"],
                state="COMPLETED",
                array_id=jobs[0].number,
                array_task_id=2,
            )
        }
        clock[0] = 105.0
        monitor.poll()
        assert not jobs[0].done()
        assert jobs[1].result(timeout=0).stdout == "recovered"
    finally:
        backend.shutdown()
