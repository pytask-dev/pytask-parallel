from __future__ import annotations

import json
import time
from threading import Event
from types import SimpleNamespace
from typing import TYPE_CHECKING
from typing import Any
from unittest.mock import Mock

import pytest
from pytask import Task
from pytask import TaskWorker

from pytask_parallel.executors.slurm import create_slurm_executor
from pytask_parallel.executors.slurm.backend import SlurmBackend
from pytask_parallel.executors.slurm.monitor import SlurmMonitor
from pytask_parallel.executors.slurm.submission import SubmissionLimiter

if TYPE_CHECKING:
    from pathlib import Path


def _task(tmp_path: Path, name: str) -> Task:
    return Task(
        base_name=name,
        path=tmp_path / "task.py",
        function=json.dumps,
    )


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


def _wait_until(predicate, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            msg = "Condition not reached"
            raise AssertionError(msg)
        time.sleep(0.005)


def test_submission_settings_validation(tmp_path):
    session = Mock(config={"root": tmp_path})
    bad_options: list[dict[str, Any]] = [
        {"max_submissions": 0},
        {"max_submissions": True},
        {"submission_window": 0},
        {"submission_window": float("nan")},
        {"min_submission_interval": -1},
        {"min_submission_interval": float("inf")},
        {"reconcile": "unknown"},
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
    description_times: list[float] = []
    submit_times: list[float] = []

    def description(**_kwargs):
        if not description_times:
            time.sleep(0.12)
        index = len(description_times) + 1
        description_times.append(time.monotonic())
        number = 100 + index

        def submit() -> int:
            submit_times.append(time.monotonic())
            return number

        return SimpleNamespace(submit=submit)

    client.JobSubmitDescription.side_effect = description
    _monitor, backend = _backend(
        tmp_path,
        client,
        min_submission_interval=0.05,
    )
    try:
        tasks = [_task(tmp_path, f"a{index}") for index in range(2)]
        jobs = [backend.submit(task, task) for task in tasks]
        _wait_until(lambda: len(submit_times) == 2 and all(job.number for job in jobs))
        assert description_times[1] - submit_times[0] >= 0.04
        assert submit_times[1] - submit_times[0] >= 0.04
        assert all(job.number >= 101 for job in jobs)
    finally:
        backend.shutdown()


def test_cancel_queued_job_removes_payload(tmp_path):
    client = Mock()
    client.JobSubmitDescription.return_value = SimpleNamespace(submit=lambda: 101)
    _monitor, backend = _backend(
        tmp_path,
        client,
        max_submissions=1,
        submission_window=60,
    )
    try:
        first_task = _task(tmp_path, "first")
        second_task = _task(tmp_path, "second")
        first = backend.submit(first_task, first_task)
        second = backend.submit(second_task, second_task)
        _wait_until(lambda: first.number == 101)
        assert not second.submitted
        assert second.cancel() is True
        assert second.cancelled()
        assert not second.directory.exists()
        assert len(client.JobSubmitDescription.call_args_list) == 1
    finally:
        backend.shutdown()


def test_cancel_during_in_flight_submission_retries_after_sbatch(tmp_path):
    client = Mock()
    submitting = Event()
    release = Event()

    def submit():
        submitting.set()
        assert release.wait(5)
        return 500

    client.JobSubmitDescription.return_value = SimpleNamespace(submit=submit)
    client.Job.load.return_value = SimpleNamespace(name="placeholder", state="RUNNING")
    monitor, backend = _backend(
        tmp_path,
        client,
        max_submissions=1,
        submission_window=60,
    )
    try:
        task = _task(tmp_path, "a")
        job = backend.submit(task, task)
        assert submitting.wait(5)
        record_path = next(tmp_path.glob("*/job.json"))
        name = json.loads(record_path.read_text(encoding="utf-8"))["name"]
        client.Job.load.return_value = SimpleNamespace(name=name, state="RUNNING")
        assert job.cancel() is False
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
