from __future__ import annotations

import importlib
import json
import logging
import subprocess
import sys
import time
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
from pytask import TaskProgress
from pytask import TaskResult
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import hookimpl

from pytask_parallel import slurm
from pytask_parallel.slurm import SlurmBackend
from pytask_parallel.slurm import SlurmMonitor
from pytask_parallel.workers import bootstrap as bootstrap_module
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.persistent import run as run_persistent_worker
from pytask_parallel.workers.serialization import serialize_argument
from pytask_parallel.workers.session import close_worker_sessions
from pytask_parallel.workers.session import run_persistent_task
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
    def __init__(self, *, fail_teardown: bool = False) -> None:
        self.fail_teardown = fail_teardown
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


def test_persistent_completed_allocation_without_result_fails_task(tmp_path):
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
        with pytest.raises(RuntimeError, match="COMPLETED without a result"):
            job.result(timeout=0)
        assert not allocation.directory.exists()
        assert job.directory.exists()
    finally:
        backend.shutdown()


def test_persistent_missing_controller_blocks_after_grace(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    calls: list[dict] = []
    _submitter(client, calls)
    monitor, backend = _backend(tmp_path, client, accounting=True)
    monkeypatch.setattr(slurm, "_get_slurm_db", lambda: db)
    clock = [100.0]
    monkeypatch.setattr(slurm, "monotonic", lambda: clock[0])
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
