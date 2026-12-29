"""Contract checks for the experiment. No Slurm commands run here."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pytask import ExecutionStateUnknownError
from pytask import ExecutorRegistry
from pytask import ExitCode
from pytask import Task
from pytask import TaskWorker
from pytask import build

from experiments import slurm_arrays
from experiments.slurm_arrays import ArrayExecutor
from experiments.slurm_arrays import Element


@pytest.fixture
def controller(monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_arrays, "SlurmCLI", lambda: client)
    rows = {}
    client.Jobs.load.return_value = rows

    def description(**options):
        def submit():
            number = 100 + 10 * len(rows)
            array = options["array"]
            indices = range(1, int(array.split("-")[1]) + 1) if array else [None]
            for i in indices:
                rows[number + (i or 0)] = SimpleNamespace(
                    name=options["name"],
                    array_id=number if array else None,
                    array_task_id=i,
                    array_tasks_waiting=None,
                    state="FAILED",
                )
            return number

        return SimpleNamespace(submit=submit)

    client.JobSubmitDescription.side_effect = description
    return client


def _task(name, *markers):
    return Task(
        base_name=name, path=Path(__file__), function=json.dumps, markers=list(markers)
    )


def test_compatible_runs_only(tmp_path, controller):
    executor = ArrayExecutor(tmp_path, TaskWorker(), 6)
    first = SimpleNamespace(name="try_first")
    d, e = _task("d"), _task("e")
    for task in (d, e):
        task.attributes["_resources"] = {"cpus": 2}
    jobs = executor.submit_many(
        [
            _task("a", first),
            _task("b", first),
            _task("c"),
            d,
            e,
            _task("f"),
        ]
    )
    executor.shutdown()
    calls = controller.JobSubmitDescription.call_args_list
    assert [c.kwargs["array"] for c in calls] == ["1-2", None, "1-2", None]
    assert [c.kwargs["cpus_per_task"] for c in calls] == [1, 1, 2, 1]
    assert len({j.identity for j in jobs}) == 6
    assert all(isinstance(j.exception(), RuntimeError) for j in jobs)


def test_experiment_validation_errors_leave_no_directories(
    tmp_path, controller, monkeypatch
):
    monkeypatch.setattr(
        slurm_arrays, "job_options", Mock(side_effect=ValueError("bad option"))
    )
    with pytest.raises(ValueError, match="bad option"):
        Element(controller, tmp_path, _task("bad"))
    assert not list(tmp_path.iterdir())


def test_experiment_stage_errors_leave_no_directories(tmp_path, monkeypatch):
    executor = ArrayExecutor(tmp_path, TaskWorker(), 2)
    executor.shutdown()
    monkeypatch.setattr(
        slurm_arrays,
        "write_invocation",
        Mock(side_effect=RuntimeError("cannot serialize")),
    )
    with pytest.raises(RuntimeError, match="cannot serialize"):
        executor._stage(_task("bad"))  # noqa: SLF001
    assert not list(tmp_path.iterdir())


def test_partial_flush_and_buffered_cancel(tmp_path, controller):
    executor = ArrayExecutor(tmp_path, TaskWorker(), 2, window=5.0)
    job = executor.submit(_task("a"))
    job.cancel()
    other = executor.submit(_task("b"))
    executor.shutdown()
    assert job.cancelled()
    assert isinstance(other.exception(), RuntimeError)
    controller.JobSubmitDescription.assert_called_once()
    assert controller.JobSubmitDescription.call_args.kwargs["array"] is None


@pytest.mark.skipif(sys.platform == "win32", reason="Batch scripts require POSIX")
def test_engine_dispatch(tmp_path, controller, monkeypatch):
    # Execute each script locally, just as a Slurm array element would.
    rows = controller.Jobs.load.return_value
    submissions = []

    def description(**options):
        submissions.append(options)

        def submit():
            number = 100 + 10 * len(rows)
            array = options["array"]
            indices = range(1, int(array.split("-")[1]) + 1) if array else [None]
            for i in indices:
                env = options["environment"].copy()
                env["SLURM_JOB_ID"] = str(number)
                if i:
                    env["SLURM_ARRAY_TASK_ID"] = str(i)
                proc = subprocess.run(  # noqa: S603
                    ["/bin/sh", "-c", options["script"]], env=env, check=False
                )
                rows[number + (i or 0)] = SimpleNamespace(
                    name=options["name"],
                    array_id=number if array else None,
                    array_task_id=i,
                    array_tasks_waiting=None,
                    state="FAILED" if proc.returncode else "COMPLETED",
                )
            return number

        return SimpleNamespace(submit=submit)

    controller.JobSubmitDescription.side_effect = description
    init = ExecutorRegistry.__init__

    def register(registry):
        init(registry)

        def factory(_session, *, worker, **_kwargs):
            return ArrayExecutor(tmp_path, worker, 4, window=0.2)

        registry.register(
            "arrays", factory, shared_memory=False, exclusive_process=True
        )

    monkeypatch.setattr(ExecutorRegistry, "__init__", register)
    (tmp_path / "task_arrays.py").write_text("""
import os
from pathlib import Path
from pytask import mark, task

@task(is_generator=True)
def task_make():
    @task
    def task_child(produces=Path("child")):
        produces.write_text("generated")

@mark.try_first
@mark.exclusive_group("fit")
def task_a(produces=Path("a")):
    produces.write_text(os.environ["SLURM_JOB_ID"])

@mark.try_first
@mark.exclusive_group("fit")
def task_b(produces=Path("b")):
    produces.write_text(os.environ["SLURM_JOB_ID"])

def task_left(produces=Path("left")):
    produces.write_text(os.environ["SLURM_ARRAY_TASK_ID"])

def task_right(produces=Path("right")):
    produces.write_text(os.environ["SLURM_ARRAY_TASK_ID"])

def task_join(child=Path("child"),a=Path("a"),b=Path("b"),produces=Path("out")):
    assert a.read_text()!=b.read_text()
    produces.write_text(child.read_text())
""")
    session = build(
        paths=tmp_path, executor="arrays", experimental={"execution-engine": True}
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "out").read_text() == "generated"
    assert len(session.execution_reports) == 7
    assert (tmp_path / "left").read_text() != (tmp_path / "right").read_text()
    calls = [
        (options["array"] is not None, options["script"].count("dir="))
        for options in submissions
    ]
    assert calls.count((True, 3)) == 1
    assert calls.count((False, 1)) == 3
    assert sum(count for _, count in calls) == 6


@pytest.mark.parametrize("terminal", ["CANCELLED", None])
def test_element_cancel_requires_confirmation(
    tmp_path, monkeypatch, controller, terminal
):
    cancel = Mock(return_value=SimpleNamespace(returncode=0))
    monkeypatch.setattr(slurm_arrays.subprocess, "run", cancel)
    job = Element(controller, tmp_path, _task("queued"))
    job.number = 71
    job.index = 4
    job.cancel()
    job.request_stop()
    job.request_stop()
    cancel.assert_called_once_with(["scancel", "71_4"], check=True, timeout=10)
    assert not job.done()
    job.update(terminal, 0)
    if terminal:
        assert job.cancelled()
    else:
        with pytest.raises(ExecutionStateUnknownError, match="71_4"):
            job.result(timeout=0)


def test_element_cancel_times_out_after_grace(tmp_path, monkeypatch, controller):
    clock = [100.0]
    monkeypatch.setattr(slurm_arrays, "monotonic", lambda: clock[0])
    monkeypatch.setattr("pytask_parallel.slurm.monotonic", lambda: clock[0])
    monkeypatch.setattr(
        slurm_arrays.subprocess, "run", Mock(return_value=SimpleNamespace(returncode=0))
    )
    job = Element(controller, tmp_path, _task("queued"))
    job.number = 71
    job.index = 4
    job.cancel()
    job.request_stop()
    assert job.requested
    clock[0] = 111.0
    job.update("RUNNING", 10)
    with pytest.raises(ExecutionStateUnknownError, match="cancellation"):
        job.result(timeout=0)


def test_element_cancel_routes_configured_timeout(tmp_path, monkeypatch, controller):
    controller.cancel_timeout = 3.5
    cancel = Mock(return_value=SimpleNamespace(returncode=0))
    monkeypatch.setattr(slurm_arrays.subprocess, "run", cancel)
    job = Element(controller, tmp_path, _task("queued"))
    job.number = 71
    job.cancel()
    job.request_stop()
    cancel.assert_called_once_with(["scancel", "71"], check=True, timeout=3.5)


def test_element_cancel_retries_failed_scancel(tmp_path, monkeypatch, controller):
    clock = [100.0]
    monkeypatch.setattr(slurm_arrays, "monotonic", lambda: clock[0])
    monkeypatch.setattr("pytask_parallel.slurm.monotonic", lambda: clock[0])
    calls = []

    def cancel(args, **kwargs):
        del kwargs
        calls.append(args)
        if len(calls) == 1:
            raise subprocess.TimeoutExpired(args, 3.5)
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(slurm_arrays.subprocess, "run", cancel)
    job = Element(controller, tmp_path, _task("queued"))
    job.number = 71
    job.index = 4
    job.cancel()
    job.request_stop()
    assert not job.stop_sent
    assert job.cancel_error is not None
    assert not job.done()
    job.request_stop()
    assert job.stop_sent
    assert job.cancel_error is None
    assert len(calls) == 2
    clock[0] = 111.0
    job.update("PENDING", 10)
    with pytest.raises(ExecutionStateUnknownError, match="cancellation"):
        job.result(timeout=0)


def test_grouped_row_cannot_confirm_missing_element(tmp_path, controller, monkeypatch):
    cancel = Mock()
    monkeypatch.setattr(slurm_arrays.subprocess, "run", cancel)
    controller.Jobs.load.return_value = {
        71: SimpleNamespace(name="wave", array_id=71, array_tasks_waiting="1,3-5%2")
    }
    executor = ArrayExecutor(tmp_path, TaskWorker(), 2)
    executor.shutdown()
    for index in (2, 4):
        job = Element(controller, tmp_path, _task(f"case_{index}"))
        job.name, job.number, job.index = "wave", 71, index
        job.cancel()
        executor.active.append(job)
    executor._poll()  # noqa: SLF001
    missing, queued = executor.active
    assert missing.missing_since is not None
    assert queued.missing_since is None
    cancel.assert_called_once_with(["scancel", "71_4"], check=True, timeout=10)


@pytest.mark.parametrize(
    ("indices", "index", "expected"),
    [
        ("2", 2, True),
        ("2", 1, False),
        ("1,3", 3, True),
        ("3-5", 4, True),
        ("3-5", 2, False),
        ("1,3-5%2", 5, True),
        ("1,3-5%2", 2, False),
        ("1-5:2", 1, True),
        ("1-5:2", 3, True),
        ("1-5:2", 2, False),
        ("1-5:0", 1, False),
        ("", 1, False),
        ("abc", 1, False),
        ("1-2-3", 1, False),
    ],
)
def test_waiting_matches_index(indices, index, expected):
    assert slurm_arrays._waiting(indices, index) is expected  # noqa: SLF001


def test_poll_matches_compressed_rows_and_nonnumeric_order(tmp_path, controller):
    executor = ArrayExecutor(tmp_path, TaskWorker(), 4)
    executor.shutdown()
    shared = set()
    jobs = []
    for index in range(1, 5):
        job = Element(controller, tmp_path, _task(f"case_{index}"))
        job.name, job.number, job.index = "wave", 50, index
        job.running_ids = shared
        jobs.append(job)
        executor.active.append(job)
    controller.Jobs.load.return_value = {
        90: SimpleNamespace(
            name="wave",
            array_id=50,
            array_task_id=2,
            array_tasks_waiting=None,
            state="RUNNING",
        ),
        12: SimpleNamespace(
            name="wave",
            array_id=50,
            array_task_id=1,
            array_tasks_waiting=None,
            state="COMPLETED",
        ),
        99: SimpleNamespace(
            name="wave",
            array_id=50,
            array_task_id=None,
            array_tasks_waiting="3-4%2",
            state="PENDING",
        ),
    }
    executor._poll()  # noqa: SLF001
    assert jobs[0].completed
    assert "50_1" not in shared
    assert "50_2" in shared
    assert "50_3" not in shared
    assert "50_4" not in shared


def test_lost_reply_stops_remaining_groups(tmp_path, controller):
    controller.JobSubmitDescription.return_value.submit.side_effect = TimeoutError
    controller.JobSubmitDescription.side_effect = None
    executor = ArrayExecutor(tmp_path, TaskWorker(), 3)
    jobs = executor.submit_many(
        [_task("a"), _task("b"), _task("c", SimpleNamespace(name="try_last"))]
    )
    executor.shutdown()
    controller.JobSubmitDescription.return_value.submit.assert_called_once()
    assert all(isinstance(j.exception(), ExecutionStateUnknownError) for j in jobs)
