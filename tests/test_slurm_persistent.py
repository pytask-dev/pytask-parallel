from __future__ import annotations

import asyncio
import importlib
import json
import logging
import os
import signal
import subprocess
import sys
import time
from threading import Event
from threading import Thread
from types import SimpleNamespace
from typing import TYPE_CHECKING
from typing import Any
from unittest.mock import Mock

import cloudpickle
import pytest
from _pytask import pluginmanager
from pytask import ExecutionStateUnknownError
from pytask import Task
from pytask import TaskExecutionStatus
from pytask import TaskProgress
from pytask import TaskResult
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import hookimpl

from pytask_parallel import slurm_cli
from pytask_parallel import slurm_persistent
from pytask_parallel import slurm_submission
from pytask_parallel.slurm import SlurmBackend
from pytask_parallel.slurm import SlurmJob
from pytask_parallel.slurm import SlurmMonitor
from pytask_parallel.workers import bootstrap as bootstrap_module
from pytask_parallel.workers import persistent as persistent_worker
from pytask_parallel.workers import session as session_module
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.persistent import run as run_persistent_worker
from pytask_parallel.workers.serialization import serialize_argument
from pytask_parallel.workers.session import close_worker_sessions
from pytask_parallel.workers.session import owned_sessions
from pytask_parallel.workers.session import run_persistent_task
from pytask_parallel.workers.session import run_persistent_task_async
from pytask_parallel.workers.session import worker_session_key

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture(autouse=True)
def _clear_worker_sessions():
    saved_bootstrap = bootstrap_module._active  # noqa: SLF001
    bootstrap_module._active = None  # noqa: SLF001
    close_worker_sessions()
    yield
    close_worker_sessions()
    bootstrap_module._active = saved_bootstrap  # noqa: SLF001


class RecordingPlugin:
    def __init__(
        self,
        *,
        fail_teardown: bool = False,
        teardown_started: Event | None = None,
        release_teardown: Event | None = None,
    ) -> None:
        self.fail_teardown = fail_teardown
        self.teardown_started = teardown_started
        self.release_teardown = release_teardown
        self.events: list[tuple[Any, ...]] = []
        self.sessions: list[Any] = []

    @hookimpl
    def pytask_worker_setup(self, session: Any) -> None:
        self.sessions.append(session)
        self.events.append(("setup", id(session)))
        session.state["counter"] = 0
        session.state["resource"] = object()
        session.resources.callback(
            lambda: self.events.append(
                ("cleanup", id(session), session.state["resource"])
            )
        )

    @hookimpl
    def pytask_worker_task_setup(self, session: Any, task: Any) -> None:
        session.state["counter"] += 1
        self.events.append(
            ("task_setup", id(session), task.name, session.state["counter"])
        )

    @hookimpl
    def pytask_worker_task_teardown(self, session: Any, task: Any, result: Any) -> None:
        self.events.append(
            ("task_teardown", id(session), task.name, result.exc_info is not None)
        )

    @hookimpl
    def pytask_worker_teardown(self, session: Any) -> None:
        self.events.append(("teardown", id(session), session.state["counter"]))
        if self.teardown_started is not None:
            self.teardown_started.set()
        if self.release_teardown is not None:
            assert self.release_teardown.wait(5)
        if self.fail_teardown:
            msg = "teardown boom"
            raise RuntimeError(msg)


def _install_plugin(monkeypatch: pytest.MonkeyPatch, plugin: Any) -> None:
    monkeypatch.setattr(
        pluginmanager,
        "_worker_plugin_template",
        lambda: (("test_worker_plugin", plugin),),
    )


def _start_worker(
    allocation_dir: Path, work_root: Path
) -> tuple[Thread, list[BaseException]]:
    errors: list[BaseException] = []

    def target() -> None:
        try:
            run_persistent_worker(allocation_dir, work_root)
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    thread = Thread(target=target, daemon=True)
    thread.start()
    return thread, errors


def _write_task_module(tmp_path: Path) -> Any:
    path = tmp_path / "lifecycle_tasks.py"
    path.write_text(
        "def task_one():\n    return None\ndef task_two():\n    return None\n",
        encoding="utf-8",
    )
    return importlib.import_module("lifecycle_tasks")


def _task(tmp_path: Path, name: str, *, cpus: int | None = None) -> Task:
    task = Task(
        base_name=name,
        path=tmp_path / "task.py",
        function=json.dumps,
    )
    if cpus is not None:
        task.attributes["_resources"] = {"cpus": cpus}
    return task


def _result(text: str = "ok", *, raise_error: bool = False) -> TaskResult:
    exc_info = None
    if raise_error:
        error = RuntimeError("task failed")
        exc_info = (RuntimeError, error, None)
    return TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=exc_info,
        stdout=text,
        stderr="",
    )


def _write_result(
    directory: Path, text: str = "ok", *, raise_error: bool = False
) -> None:
    (directory / "result").write_bytes(
        cloudpickle.dumps(_result(text, raise_error=raise_error))
    )


def _backend(tmp_path: Path, client: Mock, *, grace: float = 30, **kwargs):
    monitor = SlurmMonitor(1)
    monitor.client = client
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path,
        {},
        monitor,
        grace,
        allocation="persistent",
        **kwargs,
    )
    return monitor, backend


def _submitter(client: Mock, calls: list[dict], start: int = 700):
    def description(**kwargs):
        calls.append(kwargs)
        number = start + len(calls) - 1
        return SimpleNamespace(submit=lambda: number)

    client.JobSubmitDescription.side_effect = description


def _rows(name: str, number: int, state: str) -> dict[int, SimpleNamespace]:
    return {number: SimpleNamespace(name=name, state=state, state_reason=None)}


def test_persistent_allocation_reuses_worker_for_multiple_tasks(tmp_path):  # noqa: PLR0915
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(
        tmp_path,
        client,
        max_tasks_per_allocation=5,
        allocation_idle_timeout=60,
    )
    try:
        allocation = None
        first = _task(tmp_path, "a")
        job1 = backend.submit(first, first)
        assert len(calls) == 1
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        assert job1.number == 700
        assert job1.directory.exists()
        assert (allocation.directory / "inbox" / f"{job1.directory.name}.json").exists()
        assert not (job1.directory / "job.json").exists()
        task_record = json.loads((job1.directory / "task.json").read_text())
        assert task_record["kind"] == "persistent_task"
        assert task_record["allocation"] == allocation.name
        worker_config = json.loads((allocation.directory / "worker.json").read_text())
        assert worker_config == {"max_tasks": 5, "idle_timeout": 60}
        script = calls[0]["script"]
        assert "pytask_parallel.workers.persistent" in script
        assert str(allocation.directory) in script
        assert str(tmp_path) in script
        assert calls[0]["environment"]["PYTASK_SLURM_WORKER"] == "1"
        assert (allocation.directory / "bootstrap.json").exists()

        (job1.directory / "running").write_text("{}", encoding="utf-8")
        progress: list[TaskProgress] = []
        job1.publish = progress.append
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert job1.record["state"] == "RUNNING"
        assert any(item.status.value == "running" for item in progress)
        _write_result(job1.directory, "one")
        monitor.poll()
        assert job1.result(timeout=0).stdout == "one"
        assert not job1.directory.exists()
        assert allocation.current is None
        assert allocation.name in monitor.jobs

        second = _task(tmp_path, "b")
        job2 = backend.submit(second, second)
        assert len(calls) == 1
        assert job2.number == 700
        assert job2.directory.parent == tmp_path
        assert allocation.current is job2
        assert (allocation.directory / "inbox" / f"{job2.directory.name}.json").exists()
        _write_result(job2.directory, "two")
        monitor.poll()
        assert job2.result(timeout=0).stdout == "two"
        assert allocation.current is None
        assert len(calls) == 1
    finally:
        allocations = backend._persistent._allocations  # noqa: SLF001
        for allocation in allocations:
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 2, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()
    assert not list(tmp_path.iterdir())
    assert not monitor.jobs


def test_persistent_task_failure_does_not_kill_allocation(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "bad")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        _write_result(job.directory, "failed", raise_error=True)
        monitor.poll()
        result = job.result(timeout=0)
        assert result.exc_info is not None
        assert isinstance(result.exc_info[1], RuntimeError)
        assert allocation.current is None
        assert not allocation.closed
        second = _task(tmp_path, "good")
        reused = backend.submit(second, second)
        assert reused.number == 700
        assert len(calls) == 1
        _write_result(reused.directory, "ok")
        monitor.poll()
        assert reused.result(timeout=0).stdout == "ok"
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 2, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_different_resources_use_separate_allocations(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    _monitor, backend = _backend(tmp_path, client)
    try:
        default = _task(tmp_path, "a")
        special = _task(tmp_path, "b", cpus=2)
        first = backend.submit(default, default)
        second = backend.submit(special, special)
        assert len(calls) == 2
        assert first.number == 700
        assert second.number == 701
        assert calls[0].get("cpus_per_task") is None
        assert calls[1]["cpus_per_task"] == 2
        assert len(backend._persistent._allocations) == 2  # noqa: SLF001
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_task_cancel_writes_marker_and_reuses_allocation(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "cancelme")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        assert not job.cancel()
        assert job.requested
        assert (job.directory / "cancel").exists()
        (job.directory / "cancelled").write_text("{}", encoding="utf-8")
        monitor.poll()
        assert job.cancelled()
        assert allocation.current is None
        assert not job.directory.exists()
        next_task = _task(tmp_path, "next")
        next_job = backend.submit(next_task, next_task)
        assert next_job.number == 700
        assert len(calls) == 1
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 1, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_external_cancel_acknowledgement_cancels_live_task(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "external-cancel")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        assert not job.requested
        (job.directory / "cancel").write_text(
            json.dumps({"time": time.time(), "requested": True}),
            encoding="utf-8",
        )
        (job.directory / "cancelled").write_text("{}", encoding="utf-8")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert job.cancelled()
        assert allocation.current is None
        assert not job.directory.exists()
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_running_task_result_wins_over_late_cancel(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "race")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        (job.directory / "running").write_text("{}", encoding="utf-8")
        assert not job.cancel()
        _write_result(job.directory, "finished")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert job.result(timeout=0).stdout == "finished"
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 1, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_cancel_timeout_is_unknown_and_retires_allocation(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, grace=0)
    try:
        task = _task(tmp_path, "stuck")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        assert not job.cancel()
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        with pytest.raises(ExecutionStateUnknownError, match="cancellation"):
            job.result(timeout=0)
        assert allocation.retired
        assert job.directory.exists()
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_allocation_failure_fails_active_task_and_starts_new(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "NODE_FAIL")
        monitor.poll()
        with pytest.raises(RuntimeError, match="NODE_FAIL"):
            job.result(timeout=0)
        assert allocation.closed
        assert job.directory.exists()
        assert allocation.directory.exists()
        assert not monitor.jobs
        next_task = _task(tmp_path, "after")
        next_job = backend.submit(next_task, next_task)
        assert len(calls) == 2
        assert next_job.number == 701
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_completed_allocation_without_result_fails_task(
    tmp_path, monkeypatch
):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "COMPLETED")
        monitor.poll()
        assert not job.done()
        with pytest.raises(TimeoutError):
            job.result(timeout=0)
        assert allocation.directory.exists()
        clock[0] = 200.0
        monitor.poll()
        with pytest.raises(RuntimeError, match="COMPLETED without a result"):
            job.result(timeout=0)
        assert allocation.closed
        assert allocation.directory.exists()
        assert job.directory.exists()
        record = json.loads((allocation.directory / "job.json").read_text())
        assert record["state"] == "COMPLETED"
        assert "missing valid stopped marker" in record["error"]
    finally:
        backend.shutdown()


def test_persistent_completed_allocation_result_within_grace_succeeds(
    tmp_path, monkeypatch
):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "COMPLETED")
        monitor.poll()
        assert not job.done()
        _write_result(job.directory, "late")
        clock[0] = 110.0
        monitor.poll()
        assert job.result(timeout=0).stdout == "late"
        assert allocation.closed
        assert allocation.directory.exists()
        assert not job.directory.exists()
    finally:
        backend.shutdown()


@pytest.mark.parametrize(
    "marker",
    [
        "{",
        json.dumps({"reason": "stopped", "tasks_completed": -1, "time": 0}),
        json.dumps({"reason": "stopped", "tasks_completed": "1", "time": 0}),
        json.dumps(
            {"reason": "stopped", "tasks_completed": 1, "teardown_errors": "boom"}
        ),
    ],
)
def test_persistent_invalid_stopped_marker_preserves_active_allocation(
    tmp_path, caplog, marker
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        marker_path = allocation.directory / "stopped"
        marker_path.write_text(marker, encoding="utf-8")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        with caplog.at_level(logging.WARNING):
            monitor.poll()
        assert not job.done()
        assert not allocation.closed
        assert allocation.current is job
        assert marker_path.exists()
        assert marker_path.read_text(encoding="utf-8") == marker
        assert "Ignoring invalid stopped marker" in caplog.text
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            marker = allocation.directory / "stopped"
            if marker.is_symlink():
                marker.unlink()
            marker.write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX symlink support")
def test_persistent_symlink_stopped_marker_preserves_active_allocation(
    tmp_path, caplog
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        target = tmp_path / "target-stopped"
        target.write_text(
            json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
            encoding="utf-8",
        )
        marker_path = allocation.directory / "stopped"
        marker_path.symlink_to(target)
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        with caplog.at_level(logging.WARNING):
            monitor.poll()
        assert not job.done()
        assert not allocation.closed
        assert allocation.current is job
        assert marker_path.is_symlink()
        assert target.exists()
        assert "Ignoring invalid stopped marker" in caplog.text
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            marker = allocation.directory / "stopped"
            if marker.is_symlink():
                marker.unlink()
            marker.write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_reused_allocation_survives_task_record_write_failure(
    tmp_path, monkeypatch
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        first_task = _task(tmp_path, "one")
        first = backend.submit(first_task, first_task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        _write_result(first.directory, "one")
        monitor.poll()
        assert first.result(timeout=0).stdout == "one"
        assert allocation.current is None
        real_write = slurm_persistent.write_record

        def failing_write(directory, fields, *, filename="job.json"):
            if filename == "task.json":
                msg = "disk full"
                raise OSError(msg)
            return real_write(directory, fields, filename=filename)

        monkeypatch.setattr(slurm_persistent, "write_record", failing_write)
        second_task = _task(tmp_path, "two")
        with pytest.raises(OSError, match="disk full"):
            backend.submit(second_task, second_task)
        assert not allocation.closed
        assert allocation.directory.exists()
        assert allocation in backend._persistent._allocations  # noqa: SLF001
        assert set(tmp_path.iterdir()) == {allocation.directory}
        monkeypatch.setattr(slurm_persistent, "write_record", real_write)
        third_task = _task(tmp_path, "three")
        third = backend.submit(third_task, third_task)
        assert third.number == 700
        assert len(calls) == 1
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_prepare_failure_removes_staged_task_directory(
    tmp_path, monkeypatch
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    _monitor, backend = _backend(tmp_path, client)

    def fail_prepare(*_args, **_kwargs):
        msg = "cannot prepare allocation"
        raise RuntimeError(msg)

    monkeypatch.setattr(
        backend._persistent,  # noqa: SLF001
        "_prepare_allocation",
        fail_prepare,
    )
    try:
        task = _task(tmp_path, "job")
        with pytest.raises(RuntimeError, match="cannot prepare allocation"):
            backend.submit(task, task)
        assert not list(tmp_path.iterdir())
        assert backend._persistent._allocations == []  # noqa: SLF001
    finally:
        backend.shutdown()


def test_persistent_retired_allocation_survives_clean_stopped_marker(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, grace=0)
    try:
        task = _task(tmp_path, "retired")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        assert not job.cancel()
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        with pytest.raises(ExecutionStateUnknownError, match="cancellation"):
            job.result(timeout=0)
        assert allocation.retired
        assert allocation.job is not None
        assert "unconfirmed" in allocation.job.record["error"]

        (allocation.directory / "stopped").write_text(
            json.dumps(
                {
                    "reason": "stopped",
                    "tasks_completed": 0,
                    "time": 0,
                    "teardown_errors": [],
                }
            ),
            encoding="utf-8",
        )
        client.Jobs.load.return_value = _rows(allocation.name, 700, "COMPLETED")
        monitor.poll()
        assert allocation.closed
        assert allocation.directory.exists()
        assert job.directory.exists()
        record = json.loads((allocation.directory / "job.json").read_text())
        assert "retired" in record["error"]
        assert "cancellation" in record["error"]
        assert not backend._persistent._can_reuse_allocation(allocation)  # noqa: SLF001
    finally:
        backend.shutdown()


def test_persistent_idle_reuse_not_blocked_by_new_allocation_throttle(  # noqa: PLR0915
    tmp_path, monkeypatch
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    thread: Thread | None = None
    release_sleep = Event()
    try:
        first_task = _task(tmp_path, "first")
        first = backend.submit(first_task, first_task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        _write_result(first.directory, "one")
        monitor.poll()
        assert first.result(timeout=0).stdout == "one"
        assert allocation.current is None

        clock = [0.0]
        limiter = slurm_submission.SubmissionLimiter(
            max_submissions=1, window=60.0, clock=lambda: clock[0]
        )
        limiter.record()
        backend._persistent._limiter = limiter  # noqa: SLF001
        sleep_started = Event()
        sleeps: list[float] = []
        real_time = slurm_persistent.time

        class FakeTime:
            @staticmethod
            def sleep(delay: float) -> None:
                sleeps.append(delay)
                sleep_started.set()
                assert release_sleep.wait(5)

            @staticmethod
            def monotonic() -> float:
                return real_time.monotonic()

            @staticmethod
            def time() -> float:
                return real_time.time()

        monkeypatch.setattr(slurm_persistent, "time", FakeTime)
        submitted: list[SlurmJob] = []
        errors: list[BaseException] = []

        def submit_other() -> None:
            try:
                task = _task(tmp_path, "other", cpus=2)
                submitted.append(backend.submit(task, task))
            except BaseException as error:  # noqa: BLE001
                errors.append(error)

        thread = Thread(target=submit_other)
        thread.start()
        assert sleep_started.wait(5)
        reuse_task = _task(tmp_path, "reuse")
        reused = backend.submit(reuse_task, reuse_task)
        assert reused.number == 700
        assert allocation.current is reused
        assert len(calls) == 1
        assert len(sleeps) == 1

        clock[0] = 61.0
        release_sleep.set()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert errors == []
        assert len(calls) == 2
        assert len(submitted) == 1
        assert submitted[0].number == 701
        assert allocation.current is reused
    finally:
        release_sleep.set()
        if thread is not None:
            thread.join(timeout=5)
        backend.shutdown()


def test_persistent_assignment_isolates_progress_callback_failure(
    tmp_path, monkeypatch, caplog
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)

    def report_progress(_signature, progress):
        if progress.status is TaskExecutionStatus.SUBMITTED:
            msg = "progress boom"
            raise RuntimeError(msg)

    monkeypatch.setattr(backend, "report_progress", report_progress)
    try:
        with caplog.at_level(logging.WARNING):
            task = _task(tmp_path, "job")
            job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        assert allocation.current is job
        assert not job.done()
        assert job.directory.exists()
        assert (allocation.directory / "inbox" / f"{job.directory.name}.json").exists()
        assert "Cannot publish progress" in caplog.text
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        _write_result(job.directory, "ok")
        monitor.poll()
        assert job.result(timeout=0).stdout == "ok"
        assert allocation.current is None
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            if (
                allocation.directory.exists()
                and not (allocation.directory / "stopped").exists()
            ):
                (allocation.directory / "stopped").write_text(
                    json.dumps({"reason": "stopped", "tasks_completed": 1, "time": 0}),
                    encoding="utf-8",
                )
        backend.shutdown()


def test_persistent_assignment_rolls_back_failed_record_bookkeeping(
    tmp_path, monkeypatch
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    _monitor, backend = _backend(tmp_path, client)
    original_record_state = slurm_persistent.SlurmJob.record_state
    failed = [False]

    def fail_queued_record_state(job, **fields):
        if not failed[0] and fields.get("state") == "QUEUED":
            failed[0] = True
            msg = "cannot update task record"
            raise OSError(msg)
        return original_record_state(job, **fields)

    monkeypatch.setattr(
        slurm_persistent.SlurmJob, "record_state", fail_queued_record_state
    )
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        assert job.done()
        error = job.exception(timeout=0)
        assert isinstance(error, OSError)
        assert "cannot update task record" in str(error)
        assert allocation.current is None
        assert not job.directory.exists()
        assert not (
            allocation.directory / "inbox" / f"{job.directory.name}.json"
        ).exists()
        assert backend._persistent._can_reuse_allocation(allocation)  # noqa: SLF001
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            if (
                allocation.directory.exists()
                and not (allocation.directory / "stopped").exists()
            ):
                (allocation.directory / "stopped").write_text(
                    json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                    encoding="utf-8",
                )
        backend.shutdown()


def test_persistent_assignment_preserves_claimed_handoff_after_failure(
    tmp_path, monkeypatch
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    real_write_json = slurm_persistent._write_json  # noqa: SLF001
    original_record_state = slurm_persistent.SlurmJob.record_state

    def claim_assignment(path, value):
        real_write_json(path, value)
        if path.parent.name == "inbox":
            path.replace(path.parent.parent / "claimed" / path.name)

    def fail_queued_record_state(job, **fields):
        if fields.get("state") == "QUEUED":
            msg = "record failed after claim"
            raise OSError(msg)
        return original_record_state(job, **fields)

    try:
        with monkeypatch.context() as context:
            context.setattr(slurm_persistent, "_write_json", claim_assignment)
            context.setattr(
                slurm_persistent.SlurmJob,
                "record_state",
                fail_queued_record_state,
            )
            task = _task(tmp_path, "job")
            job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        assert allocation.current is job
        assert not job.done()
        assert job.directory.exists()
        assignment = allocation.directory / "claimed" / f"{job.directory.name}.json"
        assert assignment.exists()
        assert not (
            allocation.directory / "inbox" / f"{job.directory.name}.json"
        ).exists()
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        _write_result(job.directory, "recovered")
        monitor.poll()
        assert job.result(timeout=0).stdout == "recovered"
        assert allocation.current is None
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            if (
                allocation.directory.exists()
                and not (allocation.directory / "stopped").exists()
            ):
                (allocation.directory / "stopped").write_text(
                    json.dumps({"reason": "stopped", "tasks_completed": 1, "time": 0}),
                    encoding="utf-8",
                )
        backend.shutdown()


def test_persistent_limiter_sleep_failure_discards_new_allocation_and_task(
    tmp_path, monkeypatch
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    _monitor, backend = _backend(tmp_path, client)
    limiter = slurm_submission.SubmissionLimiter(max_submissions=1, window=60.0)
    limiter.record()
    backend._persistent._limiter = limiter  # noqa: SLF001
    try:
        task = _task(tmp_path, "job")

        def fail_sleep(_delay):
            msg = "sleep interrupted"
            raise RuntimeError(msg)

        with monkeypatch.context() as context:
            context.setattr(slurm_persistent.time, "sleep", fail_sleep)
            with pytest.raises(RuntimeError, match="sleep interrupted"):
                backend.submit(task, task)
        assert not list(tmp_path.iterdir())
        assert backend._persistent._allocations == []  # noqa: SLF001
        assert calls == []
    finally:
        backend.shutdown()


def test_persistent_assignment_is_atomic_with_monitor_update(  # noqa: PLR0915
    tmp_path, monkeypatch
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    _monitor, backend = _backend(tmp_path, client)
    assignment_paused = Event()
    release_assignment = Event()
    assignment_paths: list[Path] = []
    real_write_json = slurm_persistent._write_json  # noqa: SLF001

    def paused_write(path, value):
        if path.parent.name == "inbox" and not release_assignment.is_set():
            assignment_paths.append(path)
            assignment_paused.set()
            assert release_assignment.wait(5)
        real_write_json(path, value)

    monkeypatch.setattr(slurm_persistent, "_write_json", paused_write)
    submitted: list[Any] = []
    submit_errors: list[BaseException] = []
    update_errors: list[BaseException] = []
    task = _task(tmp_path, "race")

    def submit() -> None:
        try:
            submitted.append(backend.submit(task, task))
        except BaseException as error:  # noqa: BLE001
            submit_errors.append(error)

    submit_thread = Thread(target=submit)
    submit_thread.start()
    update_thread: Thread | None = None
    try:
        assert assignment_paused.wait(5)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        assert allocation.job is not None
        job_directory = tmp_path / assignment_paths[0].stem
        _write_result(job_directory, "raced")
        update_entered = Event()
        update_finished = Event()
        original_update = backend._persistent.update_allocation  # noqa: SLF001

        def wrapped_update(*args, **kwargs):
            update_entered.set()
            return original_update(*args, **kwargs)

        def update() -> None:
            try:
                allocation.job.update("COMPLETED", 30)
            except BaseException as error:  # noqa: BLE001
                update_errors.append(error)
            finally:
                update_finished.set()

        monkeypatch.setattr(
            backend._persistent,  # noqa: SLF001
            "update_allocation",
            wrapped_update,
        )
        update_thread = Thread(target=update)
        update_thread.start()
        assert update_entered.wait(5)
        assert not update_finished.wait(0.05)
        release_assignment.set()
        submit_thread.join(timeout=5)
        update_thread.join(timeout=5)
        assert not submit_thread.is_alive()
        assert not update_thread.is_alive()
        assert submit_errors == []
        assert update_errors == []
        assert len(submitted) == 1
        job = submitted[0]
        assert job.result(timeout=0).stdout == "raced"
        assert allocation.current is None
        assert allocation.closed
    finally:
        release_assignment.set()
        submit_thread.join(timeout=5)
        if update_thread is not None:
            update_thread.join(timeout=5)
        backend.shutdown()


def test_persistent_external_cancellation_fails_unknown_and_preserves_files(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "CANCELLED")
        monitor.poll()
        with pytest.raises(ExecutionStateUnknownError, match="cancelled externally"):
            job.result(timeout=0)
        assert job.directory.exists()
        assert allocation.closed
        assert allocation.directory.exists()
        assert allocation.current is None
    finally:
        backend.shutdown()


@pytest.mark.parametrize("worker_state", ["stopping", "running"])
def test_persistent_close_preserves_allocation_with_fresh_heartbeat(
    tmp_path, worker_state
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, allocation_teardown_timeout=0.05)
    task = _task(tmp_path, "job")
    job = backend.submit(task, task)
    allocation = backend._persistent._allocations[0]  # noqa: SLF001
    client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
    _write_result(job.directory, "done")
    monitor.poll()
    assert job.result(timeout=0).stdout == "done"
    (allocation.directory / "state.json").write_text(
        json.dumps({"state": worker_state, "heartbeat": time.time()}),
        encoding="utf-8",
    )
    client.Job.load.return_value = SimpleNamespace(
        name=allocation.name, state="RUNNING"
    )
    backend.shutdown()
    assert allocation.closed
    assert allocation.directory.exists()
    client.Job.assert_not_called()
    client.Job.return_value.cancel.assert_not_called()


def test_persistent_shutdown_preserves_allocation_during_slow_teardown(
    tmp_path, monkeypatch
):
    teardown_started = Event()
    release_teardown = Event()
    plugin = RecordingPlugin(
        teardown_started=teardown_started, release_teardown=release_teardown
    )
    _install_plugin(monkeypatch, plugin)
    monkeypatch.syspath_prepend(str(tmp_path))
    module = _write_task_module(tmp_path)
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, allocation_teardown_timeout=0.1)
    thread: Thread | None = None
    worker_errors: list[BaseException] = []
    shutdown_thread: Thread | None = None
    try:
        task = Task(
            base_name="one",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_one,
        )
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        thread, worker_errors = _start_worker(allocation.directory, tmp_path)
        _wait_for_file(job.directory / "result")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert job.result(timeout=5).exc_info is None
        client.Job.load.return_value = SimpleNamespace(
            name=allocation.name, state="RUNNING"
        )
        shutdown_thread = Thread(target=backend.shutdown)
        shutdown_thread.start()
        assert teardown_started.wait(5)
        shutdown_thread.join(timeout=5)
        assert not shutdown_thread.is_alive()
        assert allocation.closed
        assert allocation.directory.exists()
        assert not (allocation.directory / "stopped").exists()
        client.Job.assert_not_called()
        client.Job.return_value.cancel.assert_not_called()
    finally:
        release_teardown.set()
        if shutdown_thread is not None:
            shutdown_thread.join(timeout=5)
        if thread is not None:
            thread.join(timeout=5)
        backend.shutdown()
    assert thread is not None
    assert not thread.is_alive()
    assert worker_errors == []
    stopped = json.loads((allocation.directory / "stopped").read_text())
    assert stopped["reason"] == "stopped"
    assert stopped["teardown_errors"] == []
    assert allocation.directory.exists()


def test_persistent_worker_stopping_for_max_tasks_is_not_reused(  # noqa: PLR0915
    tmp_path, monkeypatch
):
    teardown_started = Event()
    release_teardown = Event()
    plugin = RecordingPlugin(
        teardown_started=teardown_started, release_teardown=release_teardown
    )
    _install_plugin(monkeypatch, plugin)
    monkeypatch.syspath_prepend(str(tmp_path))
    module = _write_task_module(tmp_path)
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(
        tmp_path,
        client,
        max_tasks_per_allocation=1,
        allocation_teardown_timeout=1,
    )
    threads: list[Thread] = []
    try:
        first_task = Task(
            base_name="one",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_one,
        )
        first = backend.submit(first_task, first_task)
        first_allocation = backend._persistent._allocations[0]  # noqa: SLF001
        thread, errors = _start_worker(first_allocation.directory, tmp_path)
        threads.append(thread)
        _wait_for_file(first.directory / "result")
        assert teardown_started.wait(5)
        assert thread.is_alive()

        client.Jobs.load.return_value = _rows(
            first_allocation.name, first_allocation.number or 0, "RUNNING"
        )
        monitor.poll()
        assert first.result(timeout=5).exc_info is None
        assert first_allocation.current is None

        second_task = Task(
            base_name="two",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_two,
        )
        second = backend.submit(second_task, second_task)
        assert len(calls) == 2
        assert first_allocation.closed is False
        second_allocation = next(
            item
            for item in backend._persistent._allocations  # noqa: SLF001
            if item is not first_allocation
        )
        assert second_allocation.current is second
        assert second.number == 701
        assert thread.is_alive()

        thread2, errors2 = _start_worker(second_allocation.directory, tmp_path)
        threads.append(thread2)
        _wait_for_file(second.directory / "result")
        assert teardown_started.wait(5)
        client.Jobs.load.return_value = _rows(
            second_allocation.name, second_allocation.number or 0, "RUNNING"
        )
        monitor.poll()
        assert second.result(timeout=5).exc_info is None
        release_teardown.set()
        for worker_thread in threads:
            worker_thread.join(timeout=5)
            assert not worker_thread.is_alive()
        assert errors == []
        assert errors2 == []
        backend.shutdown()
    finally:
        release_teardown.set()
        for worker_thread in threads:
            if worker_thread.is_alive():
                worker_thread.join(timeout=5)
        backend.shutdown()


def test_persistent_worker_stop_signal_handler_is_idempotent():
    requested = Event()
    closing = [False]
    handler = persistent_worker._stop_signal_handler(requested, closing)  # noqa: SLF001
    with pytest.raises(persistent_worker._StopRequested):  # noqa: SLF001
        handler(signal.SIGTERM, None)
    assert requested.is_set()
    handler(signal.SIGTERM, None)
    requested_after_close = Event()
    closing_after_close = [True]
    handler_after_close = persistent_worker._stop_signal_handler(  # noqa: SLF001
        requested_after_close, closing_after_close
    )
    handler_after_close(signal.SIGINT, None)
    assert not requested_after_close.is_set()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX signals")
@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
def test_persistent_worker_installs_and_restores_signal_handlers(signum):
    requested = Event()
    closing = [False]
    previous = signal.getsignal(signum)
    installed = persistent_worker._install_stop_handlers(  # noqa: SLF001
        requested, closing
    )
    try:
        assert installed
        assert signal.getsignal(signum) is not previous
        with pytest.raises(persistent_worker._StopRequested):  # noqa: SLF001
            os.kill(os.getpid(), signum)
        assert requested.is_set()
    finally:
        persistent_worker._restore_stop_handlers(installed)  # noqa: SLF001
    assert signal.getsignal(signum) is previous


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX SIGTERM")
def test_persistent_worker_process_handles_sigterm_and_tears_down(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    _monitor, backend = _backend(tmp_path, client, working_directory=tmp_path)
    process = None
    try:
        task = _task(tmp_path, "sigterm")
        backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        argv = [
            sys.executable,
            "-m",
            "pytask_parallel.workers.persistent",
            str(allocation.directory),
            str(tmp_path),
        ]
        process = subprocess.Popen(  # noqa: S603
            argv, cwd=tmp_path, env=calls[0]["environment"]
        )
        # state.json is written only after the worker installs SIGTERM/SIGINT
        # handlers, so it is the post-handler readiness marker.
        _wait_for_file(allocation.directory / "state.json")
        process.terminate()
        process.wait(timeout=5)
        assert process.returncode == 0
        stopped = json.loads((allocation.directory / "stopped").read_text())
        assert stopped["reason"] == "signal"
        teardown = json.loads((allocation.directory / "teardown.json").read_text())
        assert teardown["ok"] is True
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        backend.shutdown()


def _slow_task_value() -> str:
    time.sleep(60)
    return "done"


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX SIGTERM")
def test_persistent_worker_sigterm_during_task_publishes_no_result(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    _monitor, backend = _backend(tmp_path, client, working_directory=tmp_path)
    process = None
    try:
        task = TaskWithoutPath(name="slow", function=_slow_task_value)
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        argv = [
            sys.executable,
            "-m",
            "pytask_parallel.workers.persistent",
            str(allocation.directory),
            str(tmp_path),
        ]
        process = subprocess.Popen(  # noqa: S603
            argv, cwd=tmp_path, env=calls[0]["environment"]
        )
        _wait_for_file(job.directory / "running")
        process.terminate()
        process.wait(timeout=10)
        assert process.returncode == 0
        stopped = json.loads((allocation.directory / "stopped").read_text())
        assert stopped["reason"] == "signal"
        assert not (job.directory / "result").exists()
        teardown = json.loads((allocation.directory / "teardown.json").read_text())
        assert teardown["ok"] is True
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        backend.shutdown()


def test_persistent_limiter_throttles_new_allocations_only(tmp_path):
    client = Mock()
    submitted_at: list[float] = []

    def description(**_kwargs):
        submitted_at.append(time.monotonic())
        number = 700 + len(submitted_at) - 1
        return SimpleNamespace(submit=lambda: number)

    client.JobSubmitDescription.side_effect = description
    monitor, backend = _backend(tmp_path, client, min_submission_interval=0.05)
    try:
        first_task = _task(tmp_path, "a")
        first = backend.submit(first_task, first_task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        limiter = backend._persistent._limiter  # noqa: SLF001
        assert limiter is not None
        assert len(limiter._times) == 1  # noqa: SLF001
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        _write_result(first.directory, "one")
        monitor.poll()
        assert first.result(timeout=0).stdout == "one"
        second_task = _task(tmp_path, "b")
        second = backend.submit(second_task, second_task)
        assert second.number == 700
        assert len(submitted_at) == 1
        assert len(limiter._times) == 1  # noqa: SLF001
        third_task = _task(tmp_path, "c", cpus=2)
        third = backend.submit(third_task, third_task)
        assert third.number == 701
        assert len(submitted_at) == 2
        assert submitted_at[1] - submitted_at[0] >= 0.04
        assert len(limiter._times) == 1  # noqa: SLF001
        assert limiter._times[0] >= submitted_at[0]  # noqa: SLF001
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            if allocation.directory.exists():
                (allocation.directory / "stopped").write_text(
                    json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                    encoding="utf-8",
                )
        backend.shutdown()


def test_persistent_runtime_bootstrap_change_uses_separate_allocation(
    tmp_path, monkeypatch
):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    original_plan = slurm_submission.plan_launch
    plan_calls = [0]

    def plan(runtime, working_directory, base_env):
        launch = original_plan(runtime, working_directory, base_env)
        plan_calls[0] += 1
        if plan_calls[0] == 2:
            source = launch.bootstrap
            changed = WorkerBootstrap(
                "other-runtime",
                source.import_paths,
                source.source_map,
                source.working_directory,
                source.replace_paths,
            )
            return bootstrap_module.ProcessLaunch(
                launch.argv_prefix, launch.environment, changed
            )
        return launch

    monkeypatch.setattr(slurm_submission, "plan_launch", plan)
    try:
        first_task = _task(tmp_path, "a")
        first = backend.submit(first_task, first_task)
        first_allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = _rows(first_allocation.name, 700, "RUNNING")
        _write_result(first.directory, "one")
        monitor.poll()
        assert first.result(timeout=0).stdout == "one"
        second_task = _task(tmp_path, "b")
        second = backend.submit(second_task, second_task)
        assert len(calls) == 2
        assert second.number == 701
        allocations = backend._persistent._allocations  # noqa: SLF001
        assert len(allocations) == 2
        second_allocation = next(
            item for item in allocations if item is not first_allocation
        )
        assert first_allocation.key != second_allocation.key
        assert first_allocation.key[-1] != second_allocation.key[-1]
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            if allocation.directory.exists():
                (allocation.directory / "stopped").write_text(
                    json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                    encoding="utf-8",
                )
        backend.shutdown()


def test_persistent_worker_state_serializes_heartbeat_writes(tmp_path, monkeypatch):
    state = persistent_worker._State(tmp_path)  # noqa: SLF001
    state._data["state"] = "idle"  # noqa: SLF001
    first_started = Event()
    release_first = Event()
    writes: list[dict[str, object]] = []
    real_write = persistent_worker._write_json  # noqa: SLF001

    def paused_write(path, value):
        writes.append(dict(value))
        if len(writes) == 1:
            first_started.set()
            assert release_first.wait(5)
        real_write(path, value)

    class OneHeartbeat(Event):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        def wait(self, timeout: float | None = None) -> bool:
            del timeout
            self.calls += 1
            return self.calls > 1

    monkeypatch.setattr(persistent_worker, "_write_json", paused_write)
    state._stop = OneHeartbeat()  # noqa: SLF001
    heartbeat_thread = Thread(target=state._heartbeat)  # noqa: SLF001
    heartbeat_thread.start()
    update_done = Event()
    update_thread: Thread | None = None
    try:
        assert first_started.wait(5)
        update_thread = Thread(
            target=lambda: (
                state.update(state="stopping", current_task=None),
                update_done.set(),
            )
        )
        update_thread.start()
        assert not update_done.wait(0.1)
        release_first.set()
        heartbeat_thread.join(timeout=5)
        update_thread.join(timeout=5)
        assert not heartbeat_thread.is_alive()
        assert not update_thread.is_alive()
        assert update_done.is_set()
        assert [item["state"] for item in writes] == ["idle", "stopping"]
        final = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
        assert final["state"] == "stopping"
    finally:
        release_first.set()
        heartbeat_thread.join(timeout=5)
        if update_thread is not None:
            update_thread.join(timeout=5)


def _run_session_close_race(monkeypatch, *, asynchronously: bool) -> None:
    plugin = RecordingPlugin()
    _install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    runtime = "race-runtime"
    key = worker_session_key(worker, runtime)
    task = TaskWithoutPath(name="race", function=lambda: 1)
    results: list[TaskResult] = []
    errors: list[BaseException] = []

    with owned_sessions() as sessions:
        first = run_persistent_task(worker, runtime, task)
        assert first.exc_info is None
        session = sessions._sessions[key]  # noqa: SLF001
        session.close()
        assert session.closing

        if asynchronously:
            result = asyncio.run(run_persistent_task_async(worker, runtime, task))
        else:
            result = run_persistent_task(worker, runtime, task)
        results.append(result)
        errors_after = errors
        assert errors_after == []
        assert len(results) == 1
        assert results[0].exc_info is None
        replacement = sessions._sessions[key]  # noqa: SLF001
        assert replacement is not session
        assert session.closed
        assert not replacement.closed
        assert len(plugin.sessions) == 2
        assert replacement is plugin.sessions[1]
        assert len([event for event in plugin.events if event[0] == "setup"]) == 2
        assert len([event for event in plugin.events if event[0] == "teardown"]) == 1
        assert close_worker_sessions(runtime_id=runtime) == []
        assert replacement.closed
        assert len([event for event in plugin.events if event[0] == "teardown"]) == 2
    assert session_module._DESERIALIZED_SESSIONS._sessions == {}  # noqa: SLF001


def test_persistent_sync_session_cache_recovers_from_close_race(monkeypatch):
    _run_session_close_race(monkeypatch, asynchronously=False)


def test_persistent_async_session_cache_recovers_from_close_race(monkeypatch):
    _run_session_close_race(monkeypatch, asynchronously=True)


def test_persistent_missing_controller_blocks_after_grace(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, accounting=True)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        client.Jobs.load.return_value = {}
        db.Jobs.load.return_value = {
            700: SimpleNamespace(name=allocation.name, state="RUNNING")
        }
        monitor.poll()
        clock[0] = 200.0
        monitor.poll()
        with pytest.raises(ExecutionStateUnknownError, match="disappeared"):
            job.result(timeout=0)
        record = json.loads((allocation.directory / "job.json").read_text())
        assert record["state"] == "UNKNOWN"
        assert job.directory.exists()
        assert not monitor.jobs
    finally:
        backend.shutdown()


def test_persistent_controller_outage_fails_unknown(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, grace=0)
    try:
        task = _task(tmp_path, "job")
        job = backend.submit(task, task)
        client.Jobs.load.side_effect = ConnectionError("down")
        monitor.poll()
        with pytest.raises(ExecutionStateUnknownError, match="controller error"):
            job.result(timeout=0)
        assert job.directory.exists()
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            (allocation.directory / "stopped").write_text(
                json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                encoding="utf-8",
            )
        backend.shutdown()


def test_persistent_stopped_worker_between_tasks_is_replaced(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    try:
        task = _task(tmp_path, "a")
        first = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        _write_result(first.directory)
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert first.result(timeout=0).stdout == "ok"
        (allocation.directory / "stopped").write_text(
            json.dumps({"reason": "idle_timeout", "tasks_completed": 1, "time": 0}),
            encoding="utf-8",
        )
        monitor.poll()
        assert allocation.closed
        assert not allocation.directory.exists()
        second = _task(tmp_path, "b")
        reused = backend.submit(second, second)
        assert len(calls) == 2
        assert reused.number == 701
    finally:
        for allocation in backend._persistent._allocations:  # noqa: SLF001
            if allocation.directory.exists():
                (allocation.directory / "stopped").write_text(
                    json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                    encoding="utf-8",
                )
        backend.shutdown()


def test_persistent_worker_process_executes_several_tasks(tmp_path):
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, working_directory=tmp_path)
    module = tmp_path / "task_worker_module.py"
    module.write_text(
        "from pathlib import Path\n"
        "def task_one():\n"
        "    Path('one.txt').write_text('one')\n"
        "def task_fail():\n"
        "    raise ValueError('boom')\n"
        "def task_two():\n"
        "    Path('two.txt').write_text('two')\n",
        encoding="utf-8",
    )
    sys.path.insert(0, str(tmp_path))
    process = None
    try:

        def make_task(name, function_name):
            module_import = __import__("task_worker_module")
            return Task(
                base_name=name,
                path=module,
                function=getattr(module_import, function_name),
            )

        first_task = make_task("one", "task_one")
        first = backend.submit(first_task, first_task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        argv = [
            sys.executable,
            "-m",
            "pytask_parallel.workers.persistent",
            str(allocation.directory),
            str(tmp_path),
        ]
        environment = calls[0]["environment"]
        process = subprocess.Popen(argv, cwd=tmp_path, env=environment)  # noqa: S603
        _wait_for_file(first.directory / "result")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert first.result(timeout=5).stdout == ""
        assert (tmp_path / "one.txt").read_text(encoding="utf-8") == "one"
        second_task = make_task("fail", "task_fail")
        second = backend.submit(second_task, second_task)
        _wait_for_file(second.directory / "result")
        monitor.poll()
        failed = second.result(timeout=5)
        assert failed.exc_info is not None
        assert isinstance(failed.exc_info[1], ValueError)
        third_task = make_task("two", "task_two")
        third = backend.submit(third_task, third_task)
        _wait_for_file(third.directory / "result")
        monitor.poll()
        assert third.result(timeout=5).stdout == ""
        assert (tmp_path / "two.txt").read_text(encoding="utf-8") == "two"
        assert len(calls) == 1
        backend.shutdown()
        process.wait(timeout=5)
        assert process.returncode == 0
        assert not list(tmp_path.glob("*/inbox/*"))
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        if sys.path and sys.path[0] == str(tmp_path):
            sys.path.pop(0)
        backend.shutdown()


def test_persistent_worker_session_setup_once_and_teardown_on_shutdown(
    tmp_path, monkeypatch
):
    plugin = RecordingPlugin()
    _install_plugin(monkeypatch, plugin)
    monkeypatch.syspath_prepend(str(tmp_path))
    module = _write_task_module(tmp_path)
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(
        tmp_path,
        client,
        max_tasks_per_allocation=None,
        allocation_idle_timeout=60,
    )
    thread = None
    try:
        first_task = Task(
            base_name="one",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_one,
        )
        first = backend.submit(first_task, first_task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        thread, errors = _start_worker(allocation.directory, tmp_path)
        _wait_for_file(first.directory / "result")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert first.result(timeout=5).exc_info is None

        second_task = Task(
            base_name="two",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_two,
        )
        second = backend.submit(second_task, second_task)
        assert second.number == first.number
        assert len(calls) == 1
        _wait_for_file(second.directory / "result")
        monitor.poll()
        assert second.result(timeout=5).exc_info is None

        backend.shutdown()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert errors == []
    finally:
        if thread is not None and thread.is_alive():
            backend.shutdown()
            thread.join(timeout=5)
        backend.shutdown()

    setups = [event for event in plugin.events if event[0] == "setup"]
    assert len(setups) == 1
    session_id = setups[0][1]
    task_setups = [event for event in plugin.events if event[0] == "task_setup"]
    assert [(event[1], event[3]) for event in task_setups] == [
        (session_id, 1),
        (session_id, 2),
    ]
    assert [str(event[2]).rsplit("::", 1)[-1] for event in task_setups] == [
        "one",
        "two",
    ]
    task_teardowns = [event for event in plugin.events if event[0] == "task_teardown"]
    assert len(task_teardowns) == 2
    assert all(event[1] == session_id for event in task_teardowns)
    assert plugin.events[-2][0] == "teardown"
    assert plugin.events[-1][0] == "cleanup"
    assert plugin.events[-2][1] == session_id
    resource = plugin.sessions[0].state["resource"]
    assert plugin.events[-1][2] is resource
    assert not allocation.directory.exists()


def test_persistent_worker_teardown_failure_is_recorded_and_preserved(
    tmp_path, monkeypatch, caplog
):
    plugin = RecordingPlugin(fail_teardown=True)
    _install_plugin(monkeypatch, plugin)
    monkeypatch.syspath_prepend(str(tmp_path))
    module = _write_task_module(tmp_path)
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    thread = None
    try:
        task = Task(
            base_name="one",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_one,
        )
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        thread, errors = _start_worker(allocation.directory, tmp_path)
        _wait_for_file(job.directory / "result")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert job.result(timeout=5).exc_info is None
        with caplog.at_level(logging.WARNING):
            backend.shutdown()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert errors == []
        assert caplog.records
        assert "Failed to close a pytask worker session" in caplog.text
        assert "worker session teardown failed" in caplog.text
        assert allocation.directory.exists()
        state = json.loads((allocation.directory / "state.json").read_text())
        assert state["state"] == "stopped"
        assert any(
            "teardown boom" in error for error in state["session_teardown_errors"]
        )
        teardown = json.loads((allocation.directory / "teardown.json").read_text())
        assert teardown["ok"] is False
        assert any("teardown boom" in error for error in teardown["errors"])
        stopped = json.loads((allocation.directory / "stopped").read_text())
        assert any("teardown boom" in error for error in stopped["teardown_errors"])
        record = json.loads((allocation.directory / "job.json").read_text())
        assert record["state"] == "COMPLETED"
        assert "teardown" in record["error"]
        assert plugin.events[-1][0] == "cleanup"
    finally:
        if thread is not None and thread.is_alive():
            thread.join(timeout=5)
        backend.shutdown()


def test_persistent_worker_owns_session_registry(tmp_path, monkeypatch):
    plugin = RecordingPlugin()
    _install_plugin(monkeypatch, plugin)
    monkeypatch.syspath_prepend(str(tmp_path))
    module_path = tmp_path / "owned_sessions_task.py"
    module_path.write_text(
        "from pathlib import Path\n"
        "from pytask_parallel.workers import session\n"
        "def task_owned():\n"
        "    assert session.current_sessions() is not (\n"
        "        session._DESERIALIZED_SESSIONS  # noqa: SLF001\n"
        "    )\n"
        "    Path('owned.txt').write_text('owned')\n",
        encoding="utf-8",
    )
    module = importlib.import_module("owned_sessions_task")
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, working_directory=tmp_path)
    thread = None
    try:
        task = Task(
            base_name="owned",
            path=module_path,
            function=module.task_owned,
        )
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        thread, errors = _start_worker(allocation.directory, tmp_path)
        _wait_for_file(job.directory / "result")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        assert job.result(timeout=5).exc_info is None
        assert (tmp_path / "owned.txt").read_text(encoding="utf-8") == "owned"
        assert session_module._DESERIALIZED_SESSIONS._sessions == {}  # noqa: SLF001
        backend.shutdown()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert errors == []
    finally:
        if thread is not None and thread.is_alive():
            backend.shutdown()
            thread.join(timeout=5)
        backend.shutdown()
    assert len(plugin.sessions) == 1
    assert plugin.sessions[0].closed
    assert session_module._DESERIALIZED_SESSIONS._sessions == {}  # noqa: SLF001


def test_persistent_worker_replacement_creates_fresh_session(  # noqa: PLR0915
    tmp_path, monkeypatch
):
    plugin = RecordingPlugin()
    _install_plugin(monkeypatch, plugin)
    monkeypatch.syspath_prepend(str(tmp_path))
    module = _write_task_module(tmp_path)
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, max_tasks_per_allocation=1)
    threads: list[Thread] = []
    try:
        first_task = Task(
            base_name="one",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_one,
        )
        first = backend.submit(first_task, first_task)
        first_allocation = backend._persistent._allocations[0]  # noqa: SLF001
        thread, errors = _start_worker(first_allocation.directory, tmp_path)
        threads.append(thread)
        _wait_for_file(first.directory / "result")
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert errors == []
        client.Jobs.load.return_value = _rows(
            first_allocation.name, first_allocation.number or 0, "RUNNING"
        )
        monitor.poll()
        assert first.result(timeout=5).exc_info is None
        assert first_allocation.closed
        assert not first_allocation.directory.exists()

        second_task = Task(
            base_name="two",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_two,
        )
        second = backend.submit(second_task, second_task)
        assert second.number == first.number + 1
        second_allocation = next(
            item
            for item in backend._persistent._allocations  # noqa: SLF001
            if not item.closed
        )
        assert second_allocation is not first_allocation
        thread2, errors2 = _start_worker(second_allocation.directory, tmp_path)
        threads.append(thread2)
        _wait_for_file(second.directory / "result")
        thread2.join(timeout=5)
        assert not thread2.is_alive()
        assert errors2 == []
        client.Jobs.load.return_value = _rows(
            second_allocation.name, second_allocation.number or 0, "RUNNING"
        )
        monitor.poll()
        assert second.result(timeout=5).exc_info is None
        assert second_allocation.closed
        assert not second_allocation.directory.exists()
        assert len(calls) == 2
    finally:
        for thread in threads:
            if thread.is_alive():
                thread.join(timeout=5)
        backend.shutdown()

    setups = [event for event in plugin.events if event[0] == "setup"]
    assert len(setups) == 2
    assert setups[0][1] != setups[1][1]
    task_setups = [event for event in plugin.events if event[0] == "task_setup"]
    assert [event[3] for event in task_setups] == [1, 1]
    assert [str(event[2]).rsplit("::", 1)[-1] for event in task_setups] == [
        "one",
        "two",
    ]
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 2
    assert len([event for event in plugin.events if event[0] == "cleanup"]) == 2
    assert all(session.closed for session in plugin.sessions)


def test_persistent_sessions_isolate_runtime_and_policy(monkeypatch):
    plugin = RecordingPlugin()
    _install_plugin(monkeypatch, plugin)
    default = TaskWorker()
    other = TaskWorker(exclusive_process=False)
    assert worker_session_key(default, "a") != worker_session_key(default, "b")
    assert worker_session_key(default, "a") != worker_session_key(other, "a")
    for worker, runtime in (
        (default, "a"),
        (default, "b"),
        (other, "a"),
    ):
        result = run_persistent_task(
            worker,
            runtime,
            TaskWithoutPath(name=runtime, function=lambda: 1),
        )
        assert result.exc_info is None
    assert len(plugin.sessions) == 3
    assert close_worker_sessions(runtime_id="a") == []
    assert plugin.sessions[0].closed
    assert not plugin.sessions[1].closed
    assert plugin.sessions[2].closed
    assert close_worker_sessions(worker=default) == []
    assert plugin.sessions[1].closed
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 3


def test_worker_invocation_persistent_flag_is_backward_compatible(
    tmp_path, monkeypatch
):
    plugin = RecordingPlugin()
    _install_plugin(monkeypatch, plugin)
    bootstrap = WorkerBootstrap(
        "runtime", (str(tmp_path),), {}, str(tmp_path), replace_paths=True
    )
    monkeypatch.setattr(bootstrap_module, "_active", bootstrap)
    worker = TaskWorker()
    task = TaskWithoutPath(name="task", function=lambda: 1)
    one_shot = WorkerInvocation(worker, bootstrap.runtime_id)
    for _ in range(2):
        result = one_shot(serialize_argument(task))
        assert isinstance(result, TaskResult)
        assert result.exc_info is None
    assert len(plugin.sessions) == 2
    persistent = WorkerInvocation(worker, bootstrap.runtime_id, persistent=True)
    for _ in range(2):
        result = persistent(serialize_argument(task))
        assert isinstance(result, TaskResult)
        assert result.exc_info is None
    assert len(plugin.sessions) == 3
    mismatch = WorkerInvocation(worker, "wrong-runtime", persistent=True)
    with pytest.raises(RuntimeError, match="runtime mismatch"):
        mismatch(b"invalid")


def test_persistent_worker_rejects_task_from_another_runtime(tmp_path, monkeypatch):
    plugin = RecordingPlugin()
    _install_plugin(monkeypatch, plugin)
    monkeypatch.syspath_prepend(str(tmp_path))
    module = _write_task_module(tmp_path)
    client = Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client)
    thread = None
    try:
        task = Task(
            base_name="one",
            path=tmp_path / "lifecycle_tasks.py",
            function=module.task_one,
        )
        job = backend.submit(task, task)
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        bootstrap_path = job.directory / "bootstrap.json"
        bootstrap_data = json.loads(bootstrap_path.read_text(encoding="utf-8"))
        bootstrap_data["runtime_key"] = "different-runtime"
        bootstrap_path.write_text(json.dumps(bootstrap_data), encoding="utf-8")
        thread, errors = _start_worker(allocation.directory, tmp_path)
        _wait_for_file(job.directory / "result")
        client.Jobs.load.return_value = _rows(allocation.name, 700, "RUNNING")
        monitor.poll()
        result = job.result(timeout=5)
        assert result.exc_info is not None
        assert isinstance(result.exc_info[1], RuntimeError)
        assert "runtime does not match" in str(result.exc_info[1])
        assert plugin.events == []
        backend.shutdown()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert errors == []
    finally:
        if thread is not None and thread.is_alive():
            backend.shutdown()
            thread.join(timeout=5)
        backend.shutdown()


def _wait_for_file(path: Path, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while not path.exists():
        if time.monotonic() >= deadline:
            msg = f"Timed out waiting for {path}"
            raise AssertionError(msg)
        time.sleep(0.01)
