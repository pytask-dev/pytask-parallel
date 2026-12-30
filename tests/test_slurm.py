from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from concurrent.futures import CancelledError
from pathlib import Path
from tempfile import TemporaryDirectory
from textwrap import dedent
from threading import Event
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import Mock

import cloudpickle
import pytest
from pytask import ExecutionStateUnknownError
from pytask import ExitCode
from pytask import Mark
from pytask import Task
from pytask import TaskExecutionStatus
from pytask import TaskProgress
from pytask import TaskResult
from pytask import TaskWorker
from pytask import build

from pytask_parallel import adapters
from pytask_parallel import slurm
from pytask_parallel import slurm_cli
from pytask_parallel import slurm_monitor
from pytask_parallel.adapters import create_slurm_executor
from pytask_parallel.slurm import SlurmJob
from pytask_parallel.slurm_cli import SlurmCommandError
from pytask_parallel.slurm_cli import SlurmSubmissionError


class FakeRPCError(RuntimeError):
    """Mimic a controller error for a missing job."""


def test_slurm_facade_reexports_record_created_at():
    from pytask_parallel import slurm_recovery  # noqa: PLC0415

    assert slurm._record_created_at is slurm_recovery._record_created_at  # noqa: SLF001
    assert "_record_created_at" in slurm.__all__


@pytest.mark.skipif(sys.platform == "win32", reason="Requires a POSIX batch shell")
def test_mixed_slurm(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(tmp_path.parent))
    monkeypatch.setenv("SLURM_CPUS_PER_TASK", "11")
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    options = {}

    def submit(**kwargs):
        options.update(kwargs)
        subprocess.run(["/bin/sh", "-c", kwargs["script"]], check=True)  # noqa: S603
        return SimpleNamespace(submit=lambda: 7)

    client.JobSubmitDescription.side_effect = submit
    client.Jobs.load.side_effect = lambda **_kwargs: {
        7: SimpleNamespace(state="COMPLETED", name=options["name"])
    }
    (tmp_path / "task_flow.py").write_text(
        dedent("""
        from pathlib import Path
        from pytask import mark, task

        @task(executor="local")
        def task_start(produces=Path("source")):
            produces.write_text("start")

        @mark.slurm(time_limit="00:02:00")
        @task(executor="batch",resources={"cpus":3})
        def task_batch(source=Path("source"), produces=Path("out")):
            print("compute")
            produces.write_text(source.read_text()+" batch")

        @task(executor="local")
        def task_end(out=Path("out"), produces=Path("final")):
            produces.write_text(out.read_text()+" end")
    """)
    )
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={
            "local": {"type": "threads", "n_workers": 1},
            "batch": {
                "type": "slurm",
                "work_dir": str(tmp_path / "job's space"),
                "poll_interval": 0.02,
                "partitions": "debug",
                "default_resources": {"cpus": 2},
            },
        },
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "final").read_text() == "start batch end"
    first, batch, last = session.execution_reports
    assert first.progress is last.progress is None
    assert batch.progress == TaskProgress(TaskExecutionStatus.RETRIEVING, "7")
    client.Jobs.load.assert_called_once()
    assert options["partitions"] == "debug"
    assert options["environment"]["PATH"] == os.environ["PATH"]
    assert options["cpus_per_task"] == 3
    assert options["environment"]["SLURM_CPUS_PER_TASK"] == "3"
    assert not list((tmp_path / "job's space").iterdir())
    assert any(
        ("call", "stdout", "compute\n") in task.report_sections
        for task in session.tasks
    )


@pytest.mark.parametrize(
    "state", ["TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL", "FAILED", "SPECIAL_EXIT"]
)
def test_failed_job(tmp_path, state):
    job = SlurmJob(Mock(), 5, tmp_path)
    job.update(state, 1)
    with pytest.raises(RuntimeError, match=f"5: {state}.*job.log"):
        job.result(timeout=0)


def test_cancel(tmp_path):
    client = Mock()
    job = SlurmJob(client, 9, tmp_path)
    assert not job.cancel()
    client.Job.assert_called_once_with(9)
    client.Job.return_value.cancel.assert_called_once_with()
    job.update("COMPLETING", 1)
    assert not job.done()
    job.update("CANCELLED", 1)
    assert job.cancelled()


@pytest.mark.parametrize("state", [None, "COMPLETED"])
def test_delayed_result(tmp_path, state, monkeypatch):
    job = SlurmJob(Mock(), 3, tmp_path)
    clock = [1.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    job.update(state, 5)
    clock[0] = 4.0
    job.update(state, 5)
    assert not job.done()
    clock[0] = 7.0
    job.update(state, 5)
    error = RuntimeError if state else ExecutionStateUnknownError
    with pytest.raises(error, match="without a result"):
        job.result(timeout=0)


def test_cancel_skips_terminal_controller_state(tmp_path):
    client = Mock()
    client.Job.load.return_value = SimpleNamespace(name="ours", state="COMPLETED")
    job = SlurmJob(client, 9, tmp_path)
    job.record = {"name": "ours"}
    assert not job.cancel()
    client.Job.assert_not_called()
    assert not job.done()


def test_retry_cancel_acquires_rpc_lock(tmp_path):
    client = Mock()
    client.Job.load.return_value = SimpleNamespace(name="ours", state="RUNNING")
    job = SlurmJob(client, 9, tmp_path)
    job.record = {"name": "ours"}
    job.requested = True
    job.cancel_since = 0.0
    job.running_ids = set()
    job.retry_cancel()
    client.Job.assert_called_once_with(9)
    assert job.cancel_sent


def test_cancel_rpc_failure(tmp_path):
    client = Mock()
    client.Job.return_value.cancel.side_effect = RuntimeError("offline")
    job = SlurmJob(client, 9, tmp_path)
    assert not job.cancel()
    assert not job.done()
    job.update("CANCELLED", 1)
    assert job.cancelled()


@pytest.mark.parametrize("failure", ["none", "rpc", "offline"])
def test_cancel_retries_after_controller_recovers(tmp_path, failure):
    client = Mock()
    recovered = SimpleNamespace(name="ours", state="RUNNING")
    if failure == "none":
        client.Job.load.side_effect = [None, recovered]
    elif failure == "rpc":
        client.Job.load.side_effect = [FakeRPCError("Invalid job id"), recovered]
    else:
        client.Job.load.side_effect = [RuntimeError("offline"), recovered]
    job = SlurmJob(client, 9, tmp_path)
    job.record = {"name": "ours"}
    job.running_ids = set()
    assert not job.cancel()
    client.Job.assert_not_called()
    monitor = slurm.SlurmMonitor(1)
    monitor.client = client
    monitor.jobs["ours"] = (job, 30)
    client.Jobs.load.return_value = {
        9: SimpleNamespace(name="ours", state="RUNNING", state_reason=None)
    }
    monitor.poll()
    client.Job.assert_called_once_with(9)
    client.Job.return_value.cancel.assert_called_once_with()


def test_monitor_poll_batches_cancel_lookups_and_stops_on_shutdown(tmp_path):
    client = Mock()
    client.Jobs.load.return_value = {
        number: SimpleNamespace(name=f"job{number}", state="RUNNING")
        for number in (1, 2, 3)
    }
    monitor = slurm.SlurmMonitor(1, status_interval=60)
    monitor.client = client
    for number in (1, 2, 3):
        job = SlurmJob(client, number, tmp_path / f"job{number}")
        job.record = {"name": f"job{number}"}
        job.running_ids = set()
        job.requested = True
        job.cancel_since = 0.0
        monitor.jobs[f"job{number}"] = (job, 30)

    monitor._retry_cancellations(monitor.jobs)  # noqa: SLF001
    assert client.Job.load.call_count == 0
    assert client.Jobs.load.call_count == 1
    assert client.Jobs.load.call_args.kwargs["ids"] == [1, 2, 3]
    assert client.Job.call_count == 3
    assert all(job.cancel_sent for job, _ in monitor.jobs.values())

    shutdown_client = Mock()
    monitor.client = shutdown_client
    monitor.stop.set()
    monitor._retry_cancellations(monitor.jobs)  # noqa: SLF001
    shutdown_client.Jobs.load.assert_not_called()


def test_cancel_timeout_fails_unknown(tmp_path, monkeypatch):
    client = Mock()
    client.Job.load.return_value = SimpleNamespace(name="ours")
    job = SlurmJob(client, 9, tmp_path)
    job.record = {"name": "ours"}
    job.running_ids = set()
    now = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    assert not job.cancel()
    now[0] = 106.0
    job.update("PENDING", 5)
    with pytest.raises(ExecutionStateUnknownError, match="cancellation"):
        job.result(timeout=0)


@pytest.mark.parametrize("state", [None, "COMPLETED"])
def test_cancel_timeout_for_missing_or_completed_state(tmp_path, monkeypatch, state):
    client = Mock()
    client.Job.load.return_value = SimpleNamespace(name="ours", state="RUNNING")
    job = SlurmJob(client, 9, tmp_path)
    job.record = {"name": "ours"}
    job.running_ids = set()
    now = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    assert not job.cancel()
    now[0] = 106.0
    job.update(state, 5)
    with pytest.raises(ExecutionStateUnknownError, match="cancellation"):
        job.result(timeout=0)


def test_controller_retry(tmp_path, monkeypatch):
    job = SlurmJob(Mock(), 5, tmp_path)
    monkeypatch.setattr(time, "monotonic", Mock(side_effect=[1, 7, 13]))
    job.unavailable(RuntimeError("offline"), 5)
    job.update("RUNNING", 5)
    job.unavailable(RuntimeError("offline"), 5)
    assert not job.done()
    job.unavailable(RuntimeError("offline"), 5)
    with pytest.raises(ExecutionStateUnknownError, match="may still be running"):
        job.result(timeout=0)


@pytest.mark.parametrize(
    "options",
    [
        {"poll_interval": 0},
        {"poll_interval": 0.0001},
        {"result_timeout": -1},
        {"command_timeout": 0},
        {"cancel_timeout": -1},
        {"status_interval": -1},
        {"n_workers": True},
        {"work_dir": ""},
        {"work_dir": 1},
        {"max_pending": 0},
        {"export": "PATH"},
        {"launcher": [""]},
        {"accounting": 1},
        {"partitions": 1},
        {"slurm_resources": {"script": "invalid"}},
    ],
)
def test_invalid_options(options):
    with pytest.raises(ValueError, match="Slurm"):
        create_slurm_executor(Mock(), worker=Mock(), **options)


def test_corrupt_result_does_not_stop_monitor(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    client.Jobs.load.return_value = {
        1: SimpleNamespace(state="COMPLETED"),
        2: SimpleNamespace(state="TIMEOUT"),
    }
    (tmp_path / "result").write_bytes(b"partial")
    monitor = slurm.SlurmMonitor(0.01)
    backend = slurm.SlurmBackend(Mock(), tmp_path, {}, monitor, 2)
    first, second = (SlurmJob(client, n, tmp_path) for n in (1, 2))
    monitor.jobs.update({1: (first, 2), 2: (second, 2)})
    backend.initialize()
    try:
        with pytest.raises(RuntimeError, match="cannot read result"):
            first.result(timeout=3)
        with pytest.raises(RuntimeError, match="TIMEOUT"):
            second.result(timeout=3)
    finally:
        backend.shutdown()
    assert not monitor.thread.is_alive()
    client.Jobs.load.assert_called_once()


@pytest.mark.skipif(sys.platform == "win32", reason="Requires a POSIX batch shell")
@pytest.mark.skipif(
    "PYTASK_SLURM_TEST_DIR" not in os.environ,
    reason="Requires a shared directory and permission to submit a Slurm job",
)
def test_live_slurm():
    """Submit a one-CPU job to the default partition."""
    with TemporaryDirectory(dir=os.environ["PYTASK_SLURM_TEST_DIR"]) as directory:
        root = Path(directory).resolve()
        (root / "pyproject.toml").write_text("[tool.pytask.ini_options]\n")
        (root / "task_slurm_integration.py").write_text(
            dedent("""
            from pathlib import Path
            from pytask import task
            import os

            @task(executor="batch")
            def task_job(produces=Path("job.txt")):
                job = os.environ["SLURM_JOB_ID"]
                assert os.environ["SLURM_CPUS_PER_TASK"] == "1"
                produces.write_text(job + " " + os.environ["SLURM_JOB_NAME"])
        """)
        )
        session = build(
            paths=root,
            experimental={"execution-engine": True},
            executors={
                "batch": {
                    "type": "slurm",
                    "time_limit": "00:05:00",
                    "default_resources": {"cpus": 1},
                }
            },
        )
        assert session.exit_code == ExitCode.OK
        number, name = (root / "job.txt").read_text().split(" ", 1)
        assert number.isdigit()
        progress = session.execution_reports[0].progress
        assert progress is not None
        assert progress.external_id == number
        assert name.startswith("pytask-")
        if os.environ.get("PYTASK_SLURM_TEST_ACCOUNTING") == "1":
            _check_accounting(root, int(number), name)


def _check_accounting(root, number, name):
    # Simulate controller purge without changing site retention or submitting again.
    monitor = slurm.SlurmMonitor(1)
    monitor.client = Mock()
    monitor.client.Jobs.load.return_value = {}
    directory = root / "history"
    directory.mkdir()
    job = SlurmJob(monitor.client, number, directory)
    job.accounting = True
    job.record = {"task": "example", "name": name}
    monitor.jobs[name] = (job, 90)
    for _ in range(12):
        monitor.poll()
        if job.completed:
            return
        time.sleep(5)
    pytest.fail(f"No matching COMPLETED accounting record for {number}")


def test_purged_job_with_late_result(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    job = SlurmJob(Mock(), 5, directory)
    job.update(None, 30)
    assert not job.done()
    result = TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout="ok",
        stderr="",
    )
    (directory / "result").write_bytes(cloudpickle.dumps(result))
    job.update(None, 30)
    assert job.result(timeout=0).stdout == "ok"
    assert not directory.exists()


def test_profiles_share_snapshot_until_last_shutdown(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    session = Mock(config={"root": tmp_path})
    cpu = create_slurm_executor(
        session, worker=Mock(), partitions="cpu", status_interval=0
    )
    gpu = create_slurm_executor(
        session, worker=Mock(), partitions="gpu", status_interval=0
    )
    assert isinstance(cpu.backend.worker_backend, slurm.SlurmBackend)
    assert isinstance(gpu.backend.worker_backend, slurm.SlurmBackend)
    monitor = cpu.backend.worker_backend.monitor
    assert monitor is gpu.backend.worker_backend.monitor
    cpu.backend.worker_backend.initialize()
    gpu.backend.worker_backend.initialize()
    a, b = (SlurmJob(client, n, tmp_path) for n in (1, 2))
    monitor.jobs.update({1: (a, 20), 2: (b, 40)})
    client.Jobs.load.return_value = {
        1: SimpleNamespace(state="FAILED"),
        2: SimpleNamespace(state="PENDING"),
    }
    try:
        monitor.poll()
        client.Jobs.load.assert_called_once()
        assert a.done()
        assert not b.done()
        cpu.shutdown(())
        assert monitor.thread.is_alive()
        client.Jobs.load.return_value = {2: SimpleNamespace(state="TIMEOUT")}
        monitor.poll()
        assert b.done()
    finally:
        cpu.shutdown(())
        gpu.shutdown(())
        session.config["_remote_runner"].shutdown()
    assert not monitor.thread.is_alive()


def test_unconfigure_stops_monitor_threads(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    session = Mock(config={"root": tmp_path})
    executor = create_slurm_executor(session, worker=Mock(), poll_interval=0.02)
    backend = executor.backend.worker_backend
    assert isinstance(backend, slurm.SlurmBackend)
    backend.initialize()
    monitor = backend.monitor
    assert monitor.thread.is_alive()
    adapters.pytask_unconfigure(session)
    assert not monitor.thread.is_alive()
    assert not {"_slurm_monitors", "_slurm_checked", "_remote_runner"} & set(
        session.config
    )


def test_unconfigure_settles_pending_jobs_before_runner_shutdown(tmp_path, monkeypatch):
    client = Mock()
    client.Jobs.load.return_value = {}
    client.JobSubmitDescription.return_value.submit.return_value = 17
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    session = Mock(config={"root": tmp_path})
    executor = create_slurm_executor(session, worker=TaskWorker(), poll_interval=0.02)
    assert isinstance(executor.backend.worker_backend, slurm.SlurmBackend)
    monitor = executor.backend.worker_backend.monitor
    future = executor.submit(
        Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    )
    deadline = time.monotonic() + 5
    while not monitor.jobs and time.monotonic() < deadline:
        time.sleep(0.01)
    assert monitor.jobs
    adapters.pytask_unconfigure(session)
    with pytest.raises(ExecutionStateUnknownError, match="unconfigured"):
        future.result(timeout=5)
    assert not monitor.thread.is_alive()
    assert not monitor.jobs


def test_monitor_loop_survives_poll_error(monkeypatch):
    monitor = slurm.SlurmMonitor(0.01)
    calls = []
    recovered = Event()

    def poll():
        calls.append(1)
        if len(calls) == 1:
            msg = "boom"
            raise RuntimeError(msg)
        recovered.set()
        monitor.stop.set()

    monkeypatch.setattr(monitor, "poll", poll)
    monitor.thread.start()
    try:
        assert recovered.wait(2)
    finally:
        monitor.stop.set()
        monitor.thread.join(timeout=2)
    assert not monitor.thread.is_alive()
    assert len(calls) == 2


def test_monitor_base_exception_fails_pending_and_stops(tmp_path, monkeypatch):
    monitor = slurm.SlurmMonitor(0.01)
    directory = tmp_path / "job"
    directory.mkdir()
    job = SlurmJob(Mock(), 1, directory)
    job.record = {"task": "a", "name": "job"}
    job.running_ids = set()
    monitor.jobs["job"] = (job, 30)
    calls = []

    def poll():
        calls.append(1)
        msg = "stop"
        raise KeyboardInterrupt(msg)

    monkeypatch.setattr(monitor, "poll", poll)
    monitor.thread.start()
    try:
        with pytest.raises(ExecutionStateUnknownError, match="monitor failed"):
            job.result(timeout=2)
    finally:
        monitor.stop.set()
        monitor.thread.join(timeout=2)
    assert not monitor.thread.is_alive()
    assert not monitor.jobs
    assert len(calls) == 1


def test_monitor_record_failure_keeps_job_tracking(tmp_path, monkeypatch):
    client = Mock()
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="ours", state="RUNNING", state_reason=None)
    }
    monitor = slurm.SlurmMonitor(1)
    monitor.client = client
    job = SlurmJob(client, 1, tmp_path)
    job.record = {"task": "example", "name": "ours"}
    job.running_ids = set()
    monitor.jobs["ours"] = (job, 30)
    monkeypatch.setattr(
        slurm_monitor, "write_record", Mock(side_effect=TypeError("bad record"))
    )
    monitor.poll()
    assert job.record["state"] == "RUNNING"
    assert "ours" in job.running_ids
    assert not job.done()


def test_poll_failure_releases_running_identity(tmp_path):
    client = Mock()
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="ours", state="RUNNING", state_reason=None)
    }
    monitor = slurm.SlurmMonitor(1)
    monitor.client = client
    job = SlurmJob(client, 1, tmp_path)
    job.record = {"task": "example", "name": "ours"}
    job.running_ids = set()
    job.publish = Mock(side_effect=RuntimeError("progress failed"))
    monitor.jobs["ours"] = (job, 30)
    monitor.poll()
    assert job.done()
    assert job.running_ids == set()
    with pytest.raises(ExecutionStateUnknownError, match="cannot read result"):
        job.result(timeout=0)


def test_monitor_restarts_after_close(monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monitor = slurm.SlurmMonitor(0.01)
    monitor.close()
    assert not monitor.thread.is_alive()
    monitor.initialize()
    first = monitor.thread
    assert first.is_alive()
    monitor.close()
    assert not first.is_alive()
    monitor.initialize()
    second = monitor.thread
    try:
        assert second is not first
        assert second.is_alive()
    finally:
        monitor.close()
    assert not second.is_alive()


def test_monitor_caches_controller_status(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client = Mock()
    monitor = slurm.SlurmMonitor(1, status_interval=60)
    monitor.client = client
    job = SlurmJob(client, 7, tmp_path / "first")
    job.record = {"task": "a", "name": "first"}
    job.running_ids = set()
    monitor.jobs["first"] = (job, 30)
    client.Jobs.load.return_value = {
        7: SimpleNamespace(name="first", state="RUNNING", state_reason=None)
    }
    monitor.poll()
    clock[0] = 120.0
    monitor.poll()
    assert client.Jobs.load.call_count == 1
    client.Jobs.load.return_value = {
        7: SimpleNamespace(name="first", state="COMPLETED", state_reason=None)
    }
    monitor.poll()
    assert client.Jobs.load.call_count == 1
    assert not job.completed
    clock[0] = 161.0
    monitor.poll()
    assert client.Jobs.load.call_count == 2
    assert job.completed
    other = SlurmJob(client, 8, tmp_path / "second")
    other.record = {"task": "b", "name": "second"}
    other.running_ids = set()
    monitor.jobs["second"] = (other, 30)
    client.Jobs.load.return_value = {
        8: SimpleNamespace(name="second", state="RUNNING", state_reason=None)
    }
    monitor.poll()
    assert client.Jobs.load.call_count == 3
    assert "second" in other.running_ids


def test_monitor_status_backoff_resets_on_change(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client = Mock()
    monitor = slurm.SlurmMonitor(1, status_interval=60)
    monitor.client = client
    job = SlurmJob(client, 1, tmp_path)
    job.record = {"task": "a", "name": "job"}
    job.running_ids = set()
    monitor.jobs["job"] = (job, 30)
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="job", state="PENDING", state_reason=None)
    }
    monitor.poll()
    assert monitor._next_status_interval == 60  # noqa: SLF001
    clock[0] = 161.0
    monitor.poll()
    assert monitor._next_status_interval == 70  # noqa: SLF001
    clock[0] = 232.0
    monitor.poll()
    assert monitor._next_status_interval == 80  # noqa: SLF001
    clock[0] = 313.0
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="job", state="RUNNING", state_reason=None)
    }
    monitor.poll()
    assert monitor._next_status_interval == 60  # noqa: SLF001


def test_monitor_refreshes_status_for_cancel(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client = Mock()
    client.Job.load.return_value = SimpleNamespace(name="job", state="RUNNING")
    monitor = slurm.SlurmMonitor(1, status_interval=60)
    monitor.client = client
    job = SlurmJob(client, 1, tmp_path)
    job.record = {"task": "a", "name": "job"}
    job.running_ids = set()
    monitor.jobs["job"] = (job, 30)
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="job", state="RUNNING", state_reason=None)
    }
    monitor.poll()
    job.cancel()
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="job", state="CANCELLED", state_reason=None)
    }
    clock[0] = 101.0
    monitor.poll()
    assert client.Jobs.load.call_count == 2
    assert job.cancelled()


def test_monitor_retries_transient_controller_failure(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client = Mock()
    client.Jobs.load.side_effect = [
        RuntimeError("transient"),
        {1: SimpleNamespace(name="job", state="RUNNING", state_reason=None)},
    ]
    monitor = slurm.SlurmMonitor(1, status_interval=60)
    monitor.client = client
    job = SlurmJob(client, 1, tmp_path)
    job.record = {"task": "a", "name": "job"}
    job.running_ids = set()
    monitor.jobs["job"] = (job, 30)
    monitor.poll()
    clock[0] = 105.0
    monitor.poll()
    assert client.Jobs.load.call_count == 2
    assert not job.done()
    assert monitor._status_cache is not None  # noqa: SLF001


def test_monitor_reads_result_during_controller_failure(tmp_path):
    client = Mock()
    client.Jobs.load.side_effect = RuntimeError("controller down")
    directory = tmp_path / "job"
    directory.mkdir()
    result = TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout="ok",
        stderr="",
    )
    (directory / "result").write_bytes(cloudpickle.dumps(result))
    monitor = slurm.SlurmMonitor(1)
    monitor.client = client
    job = SlurmJob(client, 12, directory)
    job.record = {"task": "example", "name": "ours"}
    job.running_ids = set()
    monitor.jobs["ours"] = (job, 30)
    monitor.poll()
    assert job.result(timeout=0).stdout == "ok"
    assert not monitor.jobs


def test_restart_accounting_matches_normalized_job_name(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {
        42: SimpleNamespace(name="pytask_my_job", state="FAILED")
    }
    _prior_job(tmp_path, "Pytask My Job", None, "SUBMITTING")
    slurm.check_previous_jobs(tmp_path, accounting=True)


def test_restart_accounting_resolves_idless_array_and_reports_ambiguity(
    tmp_path, monkeypatch
):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    client.Jobs.load.return_value = {}
    directory = tmp_path / "jobs"
    directory.mkdir(mode=0o700, parents=True)
    if os.name == "posix":
        directory.chmod(0o700)
    element = directory / "element-1"
    element.mkdir(mode=0o700)
    (element / "job.json").write_text(
        json.dumps(
            {
                "name": "wave",
                "state": "SUBMITTING",
                "created_at": 5000.0,
                "array_task_id": 1,
                "array_size": 2,
            }
        ),
        encoding="utf-8",
    )
    db.Jobs.load.return_value = {
        "900_1": SimpleNamespace(
            name="wave",
            state="FAILED",
            array_id=900,
            array_task_id=1,
            submit_time=5001.0,
        )
    }
    slurm.check_previous_jobs(directory, accounting=True)
    kwargs = db.JobFilter.call_args.kwargs
    assert kwargs["names"] == ["wave"]
    assert kwargs["start_time"] == 4940
    assert "ids" not in kwargs
    db.Jobs.load.return_value = {
        "900_1": SimpleNamespace(
            name="wave",
            state="FAILED",
            array_id=900,
            array_task_id=1,
            submit_time=5001.0,
        ),
        "901_1": SimpleNamespace(
            name="wave",
            state="FAILED",
            array_id=901,
            array_task_id=1,
            submit_time=5001.0,
        ),
    }
    with pytest.raises(ExecutionStateUnknownError, match="Cannot confirm"):
        slurm.check_previous_jobs(directory, accounting=True)


def test_restart_accounting_rejects_stale_timestamp(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    client.Jobs.load.return_value = {}
    path = _prior_job(tmp_path, "old", None, "SUBMITTING")
    record = json.loads(path.read_text())
    record["created_at"] = 5000.0
    path.write_text(json.dumps(record))
    db.Jobs.load.return_value = {
        42: SimpleNamespace(name="old", state="FAILED", submit_time=1000.0)
    }
    with pytest.raises(ExecutionStateUnknownError, match="Cannot confirm"):
        slurm.check_previous_jobs(tmp_path, accounting=True)
    db.Jobs.load.return_value = {
        42: SimpleNamespace(name="old", state="FAILED", submit_time=5001.0)
    }
    slurm.check_previous_jobs(tmp_path, accounting=True)


def test_restart_reports_accounting_error(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    client.Jobs.load.return_value = {}
    db.Jobs.load.side_effect = RuntimeError("slurmdbd unavailable")
    _prior_job(tmp_path, "old", 42)
    with pytest.raises(
        ExecutionStateUnknownError, match=r"Accounting query failed.*slurmdbd"
    ):
        slurm.check_previous_jobs(tmp_path, accounting=True)


def test_restart_controller_error_can_fall_back_to_accounting(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    client.Jobs.load.side_effect = ConnectionError("controller down")
    db.Jobs.load.return_value = {42: SimpleNamespace(name="old", state="FAILED")}
    _prior_job(tmp_path, "old", 42)
    slurm.check_previous_jobs(tmp_path, accounting=True)


def test_completed_job_survives_controller_outage(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    monitor.client = Mock()
    monitor.client.Jobs.load.side_effect = lambda **_kwargs: {
        7: SimpleNamespace(state="COMPLETED")
    }
    directory = tmp_path / "job"
    directory.mkdir()
    job = SlurmJob(monitor.client, 7, directory)
    monitor.jobs[7] = (job, 10)
    monitor.poll()
    job.cancel()
    monitor.client.Job.assert_not_called()
    monitor.client.Jobs.load.side_effect = RuntimeError("offline")
    result = TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout="ok",
        stderr="",
    )
    (directory / "result").write_bytes(cloudpickle.dumps(result))
    monitor.poll()
    assert job.result(timeout=0).stdout == "ok"
    monitor.client.Jobs.load.assert_called_once()


def test_job_record_survives_failure(tmp_path, monkeypatch):
    client = Mock()
    client.JobSubmitDescription.return_value.submit.return_value = 42
    client.Jobs.load.return_value = {42: SimpleNamespace(state="NODE_FAIL")}
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monitor = slurm.SlurmMonitor(60)
    backend = slurm.SlurmBackend(
        TaskWorker(),
        tmp_path,
        {},
        monitor,
        30,
        export=["PATH"],
        launcher=["/path with space/wrapper"],
    )
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    backend.initialize()
    try:
        job = backend.submit(task, task)
        record = next(tmp_path.glob("*/job.json"))
        assert json.loads(record.read_text())["job_id"] == 42
        options = client.JobSubmitDescription.call_args.kwargs
        assert set(options["environment"]) == {
            "PATH",
            "PYTASK_SLURM_WORKER",
            "SLURM_CPUS_PER_TASK",
        }
        assert "exec '/path with space/wrapper'" in options["script"]
        client.Jobs.load.return_value[42].name = options["name"]
        monitor.poll()
        assert record.exists()
        with pytest.raises(RuntimeError, match="42: NODE_FAIL"):
            job.result(timeout=0)
    finally:
        backend.shutdown()


def test_cancel_during_submission_holds_capacity(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    submitting, release, requested = Event(), Event(), Event()

    def submit():
        submitting.set()
        if not release.wait(5):
            raise TimeoutError
        return 17

    def details():
        return client.JobSubmitDescription.call_args.kwargs["name"]

    client.Job.load.side_effect = lambda _n: SimpleNamespace(name=details())
    client.JobSubmitDescription.return_value.submit.side_effect = submit
    client.Job.return_value.cancel.side_effect = requested.set
    client.Jobs.load.side_effect = lambda **_kwargs: {
        17: SimpleNamespace(state="COMPLETING", name=details())
    }
    session = Mock(config={"root": tmp_path})
    executor = create_slurm_executor(
        session,
        worker=TaskWorker(),
        n_workers=1,
        poll_interval=0.02,
        status_interval=0,
    )
    try:
        future = executor.submit(
            Task(base_name="queued", path=tmp_path / "task.py", function=json.dumps)
        )
        assert submitting.wait(5)
        assert not future.cancel()
        release.set()
        assert requested.wait(5)
        assert executor.capacity().limit.n_workers == 1
        client.Jobs.load.side_effect = lambda **_kwargs: {
            17: SimpleNamespace(state="CANCELLED", name=details())
        }
        with pytest.raises(CancelledError):
            future.result(timeout=5)
        assert executor.capacity().limit.n_workers == 1
        client.Job.assert_called_once_with(17)
    finally:
        release.set()
        client.Jobs.load.side_effect = lambda **_kwargs: {
            17: SimpleNamespace(state="CANCELLED", name=details())
        }
        executor.shutdown(())
        session.config["_remote_runner"].shutdown()


def test_accounting_rejects_reused_ids(tmp_path, monkeypatch):
    monitor = slurm.SlurmMonitor(1)
    monitor.client = Mock()
    monitor.client.Jobs.load.return_value = {}
    db = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    job = SlurmJob(monitor.client, 9, tmp_path)
    job.accounting = True
    job.record = {"name": "current", "task": "example"}
    monitor.jobs["current"] = (job, 30)
    db.Jobs.load.return_value = {9: SimpleNamespace(name="old", state="FAILED")}
    monitor.poll()
    assert not job.done()
    db.Jobs.load.side_effect = RuntimeError("no accounting")
    monitor.poll()
    assert not job.done()
    db.Jobs.load.side_effect = None
    db.Jobs.load.return_value = {
        9: SimpleNamespace(name="current", state="OUT_OF_MEMORY")
    }
    monitor.poll()
    with pytest.raises(RuntimeError, match="OUT_OF_MEMORY"):
        job.result(timeout=0)


def test_pending_budget(tmp_path):
    job = SlurmJob(Mock(), 2, tmp_path)
    job.running_ids = set()
    backend = Mock(running_ids=job.running_ids)
    assert slurm.SlurmBackend.capacity(backend, 4, 1).limit.n_workers == 1
    job.update("RUNNING", 10)
    assert slurm.SlurmBackend.capacity(backend, 4, 1).limit.n_workers == 2
    job.update("PENDING", 10)
    assert slurm.SlurmBackend.capacity(backend, 4, 1).limit.n_workers == 1


@pytest.mark.parametrize(
    ("running", "limit"), [(0, 10), (6, 16), (50, 60), (95, 100), (100, 100)]
)
def test_slurm_capacity_limits(running, limit):
    backend = Mock(running_ids=set(range(running)))
    capacity = slurm.SlurmBackend.capacity(backend, 100, 10)
    assert capacity.total.n_workers == 100
    assert capacity.limit.n_workers == limit


def test_recycled_controller_id_is_not_cancelled(tmp_path):
    client = Mock()
    foreign = SimpleNamespace(name="another-build", state="FAILED")
    client.Job.load.return_value = foreign
    client.Jobs.load.return_value = {51: foreign}
    monitor = slurm.SlurmMonitor(1)
    monitor.client = client
    job = SlurmJob(client, 51, tmp_path)
    job.record = {"task": "example", "name": "ours"}
    monitor.jobs["ours"] = (job, 20)
    monitor.poll()
    assert job.record["state"] == "UNKNOWN"
    assert not job.done()
    assert not job.cancel()
    client.Job.assert_not_called()


def test_recycled_id_keeps_old_job_tracked(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    old_directory = tmp_path / "old"
    old_directory.mkdir()
    old = SlurmJob(client, 42, old_directory)
    old.completed = True
    old.record = {"name": "old"}
    monitor.jobs["old"] = (old, 30)
    client.JobSubmitDescription.return_value.submit.return_value = 42
    client.Jobs.load.return_value = {}
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    try:
        new = backend.submit(
            Task(base_name="example", path=tmp_path / "task.py", function=json.dumps),
            Task(base_name="example", path=tmp_path / "task.py", function=json.dumps),
        )
        assert set(monitor.jobs) == {"old", new.record["name"]}
        result = TaskResult(
            carry_over_products={},
            warning_reports=[],
            exc_info=None,
            stdout="ok",
            stderr="",
        )
        (old_directory / "result").write_bytes(cloudpickle.dumps(result))
        monitor.poll()
        assert old.result(timeout=0).stdout == "ok"
        assert monitor.jobs[new.record["name"]][0] is new
    finally:
        backend.shutdown()


def test_pickle_error_removes_partial_payload(tmp_path, monkeypatch):
    monitor = slurm.SlurmMonitor(1)
    monitor.client = Mock()
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    monkeypatch.setattr(
        slurm.cloudpickle, "dump", Mock(side_effect=TypeError("unserializable"))
    )
    with pytest.raises(TypeError, match="unserializable"):
        backend.submit(task, task)
    assert not list(tmp_path.iterdir())
    monitor.client.JobSubmitDescription.assert_not_called()
    backend.shutdown()


def test_submission_description_error_removes_payload(tmp_path, monkeypatch):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    client.JobSubmitDescription.side_effect = ValueError("invalid option")
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    with pytest.raises(ValueError, match="invalid option"):
        backend.submit(task, task)
    assert not list(tmp_path.iterdir())
    fake = Mock()
    fake.Jobs.load.return_value = {}
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: fake)
    slurm.check_previous_jobs(tmp_path, accounting=False)
    backend.shutdown()


def test_submit_sets_default_cpus_environment(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    options = {}

    def description(**kwargs):
        options.update(kwargs)
        return SimpleNamespace(submit=lambda: 7)

    client.JobSubmitDescription.side_effect = description
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    try:
        backend.submit(task, task)
    finally:
        backend.shutdown()
    assert "cpus_per_task" not in options
    assert options["environment"]["SLURM_CPUS_PER_TASK"] == "1"


def test_export_excludes_inherited_slurm_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("SLURM_JOB_ID", "123")
    monkeypatch.setenv("SLURM_KEEP", "secret")
    monkeypatch.setenv("KEEP", "visible")
    monkeypatch.setenv("OTHER", "hidden")
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    seen = {}

    def description(**kwargs):
        seen["environment"] = kwargs["environment"]
        return SimpleNamespace(submit=lambda: 7)

    client.JobSubmitDescription.side_effect = description
    backend = slurm.SlurmBackend(
        TaskWorker(), tmp_path, {}, monitor, 30, export=["KEEP"]
    )
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    try:
        backend.submit(task, task)
    finally:
        backend.shutdown()
    assert os.environ["SLURM_JOB_ID"] == "123"
    assert seen["environment"] == {
        "KEEP": "visible",
        "PYTASK_SLURM_WORKER": "1",
        "SLURM_CPUS_PER_TASK": "1",
    }


def test_submit_uses_project_root_as_working_directory(tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    session = Mock(config={"root": root})
    executor = create_slurm_executor(session, worker=TaskWorker(), work_dir="jobs")
    backend = executor.backend.worker_backend
    assert isinstance(backend, slurm.SlurmBackend)
    backend.directory.mkdir(parents=True, mode=0o700)
    seen = {}
    client = backend.monitor.client = Mock()

    def description(**kwargs):
        seen.update(kwargs)
        return SimpleNamespace(submit=lambda: 7)

    client.JobSubmitDescription.side_effect = description
    task = Task(base_name="example", path=root / "task.py", function=json.dumps)
    try:
        backend.submit(task, task)
    finally:
        backend.shutdown()
        session.config["_remote_runner"].shutdown()
    assert seen["working_directory"] == str(root.resolve())


def test_missing_export_variable_fails_before_submission(tmp_path, monkeypatch):
    key = "PYTASK_SLURM_MISSING_EXPORT"
    monkeypatch.delenv(key, raising=False)
    monitor = slurm.SlurmMonitor(1)
    monitor.client = Mock()
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30, export=[key])
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    try:
        with pytest.raises(ValueError, match=key):
            backend.submit(task, task)
    finally:
        backend.shutdown()
    assert not list(tmp_path.iterdir())
    monitor.client.JobSubmitDescription.assert_not_called()


def test_local_submission_error_removes_payload(tmp_path, monkeypatch):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    client.JobSubmitDescription.return_value.submit.side_effect = ValueError(
        "invalid time limit"
    )
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    with pytest.raises(ValueError, match="invalid time limit"):
        backend.submit(task, task)
    assert not list(tmp_path.iterdir())
    fake = Mock()
    fake.Jobs.load.return_value = {}
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: fake)
    slurm.check_previous_jobs(tmp_path, accounting=False)
    backend.shutdown()


def test_rejected_submission_error_removes_payload(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    client.JobSubmitDescription.return_value.submit.side_effect = SlurmSubmissionError(
        "Invalid partition"
    )
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    with pytest.raises(SlurmSubmissionError, match="Invalid partition"):
        backend.submit(task, task)
    assert not list(tmp_path.iterdir())
    backend.shutdown()


def test_lost_submission_error_includes_details(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    client.JobSubmitDescription.return_value.submit.side_effect = TimeoutError(
        "lost submit reply"
    )
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    with pytest.raises(ExecutionStateUnknownError, match="lost submit reply"):
        backend.submit(task, task)
    assert len(list(tmp_path.iterdir())) == 1
    backend.shutdown()


def test_lost_submission_reply_preserves_identity(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)

    def lose_reply():
        record = json.loads(next(tmp_path.glob("*/job.json")).read_text())
        assert record["state"] == "SUBMITTING"
        assert record["name"] == client.JobSubmitDescription.call_args.kwargs["name"]
        raise TimeoutError

    client.JobSubmitDescription.return_value.submit.side_effect = lose_reply
    with pytest.raises(ExecutionStateUnknownError) as caught:
        backend.submit(task, task)
    client.JobSubmitDescription.return_value.submit.assert_called_once_with()
    directory = next(tmp_path.iterdir())
    assert (directory / "input").exists()
    assert isinstance(caught.value.__cause__, TimeoutError)
    assert str(directory) in str(caught.value)
    assert not monitor.jobs
    backend.shutdown()


def test_running_job_wakes_scheduler(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    names = {}
    seen = []
    deadline = 0.0

    def submit(**kwargs):
        nonlocal deadline
        number = len(names) + 1
        names[number] = kwargs["name"]
        if number == 1:
            deadline = time.monotonic() + 5
        result = TaskResult(
            carry_over_products={},
            warning_reports=[],
            exc_info=None,
            stdout="",
            stderr="",
        )
        directory = Path(kwargs["standard_output"]).parent
        (directory / "result").write_bytes(cloudpickle.dumps(result))
        return SimpleNamespace(submit=lambda: number)

    def snapshot(**_kwargs):
        state = "COMPLETED" if len(names) == 2 else "RUNNING"
        if time.monotonic() > deadline:
            state = "TIMEOUT"
        seen.append((len(names), state))
        return {n: SimpleNamespace(name=name, state=state) for n, name in names.items()}

    client.JobSubmitDescription.side_effect = submit
    client.Jobs.load.side_effect = snapshot
    (tmp_path / "task_example.py").write_text("def task_a(): pass\ndef task_b(): pass")
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        default_executor="batch",
        executors={
            "batch": {
                "type": "slurm",
                "work_dir": str(tmp_path / "jobs"),
                "n_workers": 2,
                "max_pending": 1,
                "poll_interval": 0.02,
                "status_interval": 0,
            }
        },
    )
    assert session.exit_code == ExitCode.OK
    assert seen[0] == (1, "RUNNING")
    assert seen[-1] == (2, "COMPLETED")


def test_only_notify_on_running_transition(tmp_path):
    job = SlurmJob(Mock(), 7, tmp_path)
    running_ids: set[int | str] = set()
    job.running_ids = running_ids
    snapshots = []
    job.notify_capacity_changed = lambda: snapshots.append(running_ids.copy())
    for state in ("PENDING", "RUNNING", "RUNNING", "PENDING", "RUNNING", "COMPLETED"):
        job.observe(state)
    assert snapshots == [{7}, {7}]


@pytest.mark.parametrize("scenario", ["lost_reply", "offline", "missing", "failed"])
def test_uncertain_job_blocks_exclusive_group(tmp_path, monkeypatch, scenario):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    names = {}

    def submit(**kwargs):
        def send():
            number = len(names) + 1
            names[number] = kwargs["name"]
            if scenario == "lost_reply":
                raise TimeoutError
            return number

        return SimpleNamespace(submit=send)

    def snapshot(**_kwargs):
        if scenario == "offline":
            raise ConnectionError
        if scenario == "missing":
            return {}
        return {
            n: SimpleNamespace(name=name, state="FAILED") for n, name in names.items()
        }

    client.JobSubmitDescription.side_effect = submit
    client.Jobs.load.side_effect = snapshot
    (tmp_path / "task_case.py").write_text("""
from pytask import mark
@mark.exclusive_group("fit")
def task_a(): pass
@mark.exclusive_group("fit")
def task_b(): pass
""")
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        max_failures=5,
        default_executor="batch",
        executors={
            "batch": {
                "type": "slurm",
                "work_dir": str(tmp_path / "jobs"),
                "n_workers": 2,
                "poll_interval": 0.01,
                "result_timeout": 0.03,
            }
        },
    )
    assert session.exit_code == ExitCode.FAILED
    expected = 2 if scenario == "failed" else 1
    assert len(names) == len(session.execution_reports) == expected
    error = session.execution_reports[0].exc_info
    assert error is not None
    assert isinstance(error[1], ExecutionStateUnknownError) == (scenario != "failed")


def test_progress_from_existing_snapshots(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    job = SlurmJob(client, 731, tmp_path)
    job.record = {"name": "fit"}
    observations = []
    job.publish = observations.append
    monitor.jobs["fit"] = (job, 10)
    for state in ("PENDING", "RUNNING"):
        client.Jobs.load.return_value = {
            731: SimpleNamespace(name="fit", state=state, state_reason="Resources")
        }
        monitor.poll()
    assert client.Jobs.load.call_count == 2
    assert observations == [
        TaskProgress(TaskExecutionStatus.QUEUED, "731", "Resources"),
        TaskProgress(TaskExecutionStatus.RUNNING, "731"),
    ]
    assert not job.done()
    client.Job.load.return_value.name = "fit"
    job.cancel()
    assert observations[-1] == TaskProgress(TaskExecutionStatus.CANCELLING, "731")
    assert not job.done()
    job.update("CANCELLED", 10)
    assert job.cancelled()


def _prior_job(directory, name, number, state="RUNNING"):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    folder = directory / name
    folder.mkdir(mode=0o700)
    record = {"name": name, "state": state}
    if number is not None:
        record["job_id"] = number
    path = folder / "job.json"
    path.write_text(json.dumps(record))
    return path


def test_profiles_reject_inconsistent_timeouts(tmp_path, monkeypatch):
    check = Mock()
    monkeypatch.setattr(adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    first = create_slurm_executor(
        session, worker=Mock(), work_dir="jobs", command_timeout=5
    )
    try:
        with pytest.raises(ValueError, match="same command_timeout"):
            create_slurm_executor(
                session,
                worker=Mock(),
                work_dir="jobs",
                command_timeout=9,
                cancel_timeout=3,
            )
        assert slurm_cli._SLURM_COMMAND_TIMEOUT == 5  # noqa: SLF001
        assert slurm_cli._SLURM_CANCEL_TIMEOUT == 10  # noqa: SLF001
    finally:
        first.backend.worker_backend.shutdown()
        adapters.pytask_unconfigure(session)


def test_duplicate_backend_shutdown_keeps_shared_monitor(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    first = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    second = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    first.shutdown()
    first.shutdown()
    assert monitor.owners == 1
    assert not monitor.stop.is_set()
    second.shutdown()
    assert monitor.owners == 0
    assert monitor.stop.is_set()


def test_monitor_restart_resets_status_cache(monkeypatch):
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", Mock)
    monitor = slurm.SlurmMonitor(1, status_interval=60)
    monitor.initialize()
    monitor._status_cache = ({}, {}, {})  # noqa: SLF001
    monitor._status_cache_keys = {"old"}  # noqa: SLF001
    monitor._status_cache_since = 1.0  # noqa: SLF001
    monitor._next_status_interval = 170  # noqa: SLF001
    monitor.close()
    monitor.initialize()
    try:
        assert monitor._status_cache is None  # noqa: SLF001
        assert monitor._status_cache_keys == set()  # noqa: SLF001
        assert monitor._next_status_interval == 60  # noqa: SLF001
    finally:
        monitor.close()


@pytest.mark.parametrize(("first", "second"), [(False, True), (True, False)])
def test_profiles_reject_inconsistent_accounting(tmp_path, first, second):
    session = Mock(config={"root": tmp_path})
    executor = create_slurm_executor(
        session, worker=Mock(), work_dir="jobs", accounting=first
    )
    try:
        with pytest.raises(ValueError, match="same accounting"):
            create_slurm_executor(
                session, worker=Mock(), work_dir="jobs", accounting=second
            )
    finally:
        executor.backend.worker_backend.shutdown()
        session.config["_remote_runner"].shutdown()


@pytest.mark.parametrize("number", [None, 42])
def test_restart_checks_before_local_dispatch(tmp_path, monkeypatch, number, capsys):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    record = _prior_job(tmp_path / "jobs", "old", number, "SUBMITTING")
    client.Jobs.load.return_value = {42: SimpleNamespace(name="old", state="RUNNING")}
    (tmp_path / "task_case.py").write_text("""
from pathlib import Path
from pytask import task

@task(executor="local")
def task_prepare(produces=Path("source")):
    produces.touch()

@task(executor="batch")
def task_fit(data=Path("source")): pass
""")
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={
            "local": {"type": "threads", "n_workers": 1},
            "batch": {"type": "slurm", "work_dir": str(tmp_path / "jobs")},
        },
    )
    assert session.exit_code == ExitCode.FAILED
    assert "Earlier Slurm job 42" in capsys.readouterr().out
    assert not (tmp_path / "source").exists()
    assert record.exists()
    client.JobSubmitDescription.assert_not_called()
    client.Job.assert_not_called()


@pytest.mark.parametrize(
    ("record_state", "marker"),
    [
        (
            "COMPLETED",
            {
                "reason": "stopped",
                "tasks_completed": 1,
                "time": 0,
                "teardown_errors": ["boom"],
            },
        ),
        (
            "RUNNING",
            {
                "reason": "stopped",
                "tasks_completed": 1,
                "time": 0,
                "teardown_errors": ["boom"],
            },
        ),
        ("COMPLETED", {"reason": "stopped", "tasks_completed": "invalid", "time": 0}),
    ],
)
def test_restart_blocks_uncertain_persistent_allocation(
    tmp_path, monkeypatch, record_state, marker
):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    folder = tmp_path / "alloc"
    folder.mkdir(mode=0o700)
    (folder / "job.json").write_text(
        json.dumps(
            {
                "name": "alloc",
                "task": "allocation",
                "state": record_state,
                "job_id": 700,
                "kind": "allocation",
            }
        )
    )
    (folder / "stopped").write_text(json.dumps(marker))
    client.Jobs.load.return_value = {
        700: SimpleNamespace(name="alloc", state="COMPLETED")
    }
    db.Jobs.load.return_value = {700: SimpleNamespace(name="alloc", state="COMPLETED")}
    with pytest.raises(ExecutionStateUnknownError, match=r"teardown|marker"):
        slurm.check_previous_jobs(tmp_path, accounting=True)
    assert folder.exists()
    db.Jobs.load.assert_not_called()


def test_restart_blocks_allocation_record_error(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    folder = tmp_path / "alloc"
    folder.mkdir(mode=0o700)
    (folder / "job.json").write_text(
        json.dumps(
            {
                "name": "alloc",
                "task": "allocation",
                "state": "COMPLETED",
                "job_id": 700,
                "kind": "allocation",
                "error": "worker session teardown failed",
            }
        )
    )
    client.Jobs.load.return_value = {
        700: SimpleNamespace(name="alloc", state="COMPLETED")
    }
    with pytest.raises(ExecutionStateUnknownError, match="Allocation record error"):
        slurm.check_previous_jobs(tmp_path, accounting=False)
    assert folder.exists()


def test_restart_ignores_valid_stopped_persistent_allocation(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    client.Jobs.load.return_value = {}
    folder = tmp_path / "alloc"
    folder.mkdir(mode=0o700)
    (folder / "job.json").write_text(
        json.dumps(
            {
                "name": "alloc",
                "task": "allocation",
                "state": "RUNNING",
                "job_id": 700,
                "kind": "allocation",
            }
        )
    )
    (folder / "stopped").write_text(
        json.dumps(
            {
                "reason": "stopped",
                "tasks_completed": 0,
                "time": 0,
                "teardown_errors": [],
            }
        )
    )
    slurm.check_previous_jobs(tmp_path, accounting=False)
    client.JobSubmitDescription.assert_not_called()


def test_restart_checks_history_in_bulk(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    _prior_job(tmp_path, "one", 1)
    _prior_job(tmp_path, "two", 2)
    _prior_job(tmp_path, "three", 3)
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="one", state="COMPLETED"),
        2: SimpleNamespace(name="unrelated", state="RUNNING"),
    }
    db.Jobs.load.return_value = {
        2: SimpleNamespace(name="two", state="FAILED"),
        3: SimpleNamespace(name="three", state="CANCELLED"),
    }
    slurm.check_previous_jobs(tmp_path, accounting=True)
    client.Jobs.load.assert_called_once()
    assert set(db.JobFilter.call_args.kwargs["ids"]) == {2, 3}
    db.Jobs.load.assert_called_once()
    client.Job.assert_not_called()


@pytest.mark.parametrize("created_at", [None, 1000.0])
def test_restart_checks_idless_record_through_accounting(
    tmp_path, monkeypatch, created_at
):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    folder = tmp_path / "idless"
    folder.mkdir()
    record = {"name": "idless", "state": "SUBMITTING"}
    if created_at is not None:
        record["created_at"] = created_at
    (folder / "job.json").write_text(json.dumps(record))
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {42: SimpleNamespace(name="idless", state="FAILED")}
    slurm.check_previous_jobs(tmp_path, accounting=True)
    assert db.JobFilter.call_args.kwargs["names"] == ["idless"]
    assert "start_time" in db.JobFilter.call_args.kwargs


def test_restart_rejects_wrong_name_for_idless_record(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    _prior_job(tmp_path, "idless", None, "SUBMITTING")
    client.Jobs.load.return_value = {}
    db.Jobs.load.return_value = {42: SimpleNamespace(name="other", state="FAILED")}
    with pytest.raises(ExecutionStateUnknownError):
        slurm.check_previous_jobs(tmp_path, accounting=True)


@pytest.mark.parametrize(
    "record",
    [
        {"name": "bad", "state": ["invalid"]},
        {"name": "bad"},
        {"name": "bad", "state": "SUBMITTING", "created_at": float("nan")},
        {"name": "bad", "state": "SUBMITTING", "job_id": -1},
        {"name": "bad", "state": "   "},
    ],
)
def test_restart_rejects_malformed_record(tmp_path, record):
    folder = tmp_path / "bad"
    folder.mkdir()
    (folder / "job.json").write_text(json.dumps(record))
    with pytest.raises(ExecutionStateUnknownError, match="Invalid Slurm"):
        slurm.check_previous_jobs(tmp_path, accounting=False)


@pytest.mark.parametrize("failure", ["missing", "recycled", "offline", "corrupt"])
def test_restart_requires_terminal_evidence(tmp_path, monkeypatch, failure):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    path = _prior_job(tmp_path, "original", 42)
    client.Jobs.load.return_value = {}
    if failure == "offline":
        client.Jobs.load.side_effect = ConnectionError
    elif failure == "recycled":
        client.Jobs.load.return_value = {
            42: SimpleNamespace(name="other", state="COMPLETED")
        }
    elif failure == "corrupt":
        path.write_text("{")
    with pytest.raises(ExecutionStateUnknownError):
        slurm.check_previous_jobs(tmp_path, accounting=False)
    assert path.exists()


def test_terminal_records_need_no_controller(tmp_path, monkeypatch):
    load = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", load)
    _prior_job(tmp_path, "old", 3, "TIMEOUT")
    slurm.check_previous_jobs(tmp_path, accounting=True)
    load.assert_not_called()


def test_restart_checks_all_matches_when_reply_was_lost(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    _prior_job(tmp_path, "same", None, "SUBMITTING")
    client.Jobs.load.return_value = {
        42: SimpleNamespace(name="same", state="COMPLETED"),
        43: SimpleNamespace(name="same", state="PENDING"),
    }
    with pytest.raises(ExecutionStateUnknownError, match="43"):
        slurm.check_previous_jobs(tmp_path, accounting=False)


def test_job_options(tmp_path):
    task = Task(base_name="queued", path=tmp_path / "task.py", function=json.dumps)
    task.attributes["_resources"] = {
        "cpus": 2,
        "memory": 2**20 + 1,
        "gpus": 1,
        "licenses": 4,
    }
    defaults = {"partitions": "debug"}
    assert slurm.job_options(task, defaults) == {
        "partitions": "debug",
        "cpus_per_task": 2,
        "memory_per_node": "2M",
        "gpus": 1,
    }
    assert defaults == {"partitions": "debug"}
    task.attributes["_resources"] = {"memory": 0, "gpus": 0}
    assert slurm.job_options(task, {}) == {}


@pytest.mark.parametrize(
    "key", ["cpus_per_task", "memory_per_node", "gpus", "cpus", "memory"]
)
def test_native_resource_rejected_even_without_generic_request(tmp_path, key):
    task = Task(base_name="queued", path=tmp_path / "task.py", function=json.dumps)
    task.markers.append(Mark(name="slurm", args=(), kwargs={key: 1}))
    with pytest.raises(ValueError, match="default_resources"):
        slurm.job_options(task, {})
    options: dict[str, Any] = {key: 1}
    with pytest.raises(ValueError, match="default_resources"):
        create_slurm_executor(Mock(), worker=Mock(), **options)


@pytest.mark.parametrize("key", ["partitions", "account", "qos", "time_limit"])
def test_invalid_native_option_value(tmp_path, key):
    task = Task(base_name="queued", path=tmp_path / "task.py", function=json.dumps)
    task.markers.append(Mark(name="slurm", args=(), kwargs={key: 1}))
    with pytest.raises(ValueError, match="nonempty string"):
        slurm.job_options(task, {})
    options: dict[str, Any] = {key: 1}
    with pytest.raises(ValueError, match="nonempty string"):
        create_slurm_executor(Mock(), worker=Mock(), **options)


def test_native_override(tmp_path):
    task = Task(base_name="queued", path=tmp_path / "task.py", function=json.dumps)
    task.markers.append(Mark(name="slurm", args=(), kwargs={"partitions": "long"}))
    assert slurm.job_options(task, {"partitions": "short", "account": "research"}) == {
        "partitions": "long",
        "account": "research",
    }


def test_monitor_distinguishes_active_jobs_sharing_id(tmp_path, monkeypatch):
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    monitor = slurm.SlurmMonitor(1)
    monitor.client = client
    shared_running = set()
    first_dir, second_dir = tmp_path / "first", tmp_path / "second"
    first_dir.mkdir()
    second_dir.mkdir()
    first = SlurmJob(client, 42, first_dir)
    first.record = {"task": "a", "name": "first"}
    first.accounting = True
    first.running_ids = shared_running
    second = SlurmJob(client, 42, second_dir)
    second.record = {"task": "b", "name": "second"}
    second.accounting = True
    second.running_ids = shared_running
    monitor.jobs.update({"first": (first, 30), "second": (second, 30)})
    client.Jobs.load.return_value = {
        42: SimpleNamespace(name="first", state="RUNNING", state_reason=None)
    }
    db.Jobs.load.return_value = {42: SimpleNamespace(name="second", state="COMPLETED")}
    monitor.poll()
    assert shared_running == {"first"}
    assert first.record["state"] == "RUNNING"
    assert second.record["state"] == "COMPLETED"
    assert not first.completed
    assert second.completed
    assert set(monitor.jobs) == {"first", "second"}


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX permissions")
def test_backend_rejects_permissive_work_dir(tmp_path):
    work = tmp_path / "jobs"
    work.mkdir()
    work.chmod(0o755)
    monitor = slurm.SlurmMonitor(1)
    backend = slurm.SlurmBackend(TaskWorker(), work, {}, monitor, 30)
    try:
        with pytest.raises(RuntimeError, match="group or world"):
            backend.initialize()
    finally:
        backend.shutdown()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX symlinks")
def test_backend_rejects_symlinked_work_dir(tmp_path):
    real = tmp_path / "real"
    real.mkdir(mode=0o700)
    link = tmp_path / "jobs"
    link.symlink_to(real, target_is_directory=True)
    monitor = slurm.SlurmMonitor(1)
    backend = slurm.SlurmBackend(TaskWorker(), link, {}, monitor, 30)
    try:
        with pytest.raises(RuntimeError, match="symlinked"):
            backend.initialize()
    finally:
        backend.shutdown()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX permissions")
def test_backend_creates_private_parent_directories(tmp_path, monkeypatch):
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", Mock)
    work = tmp_path / "a" / "b"
    monitor = slurm.SlurmMonitor(1)
    backend = slurm.SlurmBackend(TaskWorker(), work, {}, monitor, 30)
    try:
        backend.initialize()
        assert work.stat().st_mode & 0o777 == 0o700
        assert work.parent.stat().st_mode & 0o777 == 0o700
    finally:
        backend.shutdown()


def test_cleanup_failure_is_logged(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(
        slurm.shutil, "rmtree", Mock(side_effect=OSError("busy filesystem"))
    )
    result = TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout="ok",
        stderr="",
    )
    (tmp_path / "result").write_bytes(cloudpickle.dumps(result))
    job = SlurmJob(Mock(), 5, tmp_path)
    job.update("COMPLETED", 30)
    assert job.result(timeout=0).stdout == "ok"
    assert "Cannot remove Slurm job directory" in caplog.text


def test_restart_ignores_unrelated_entries(tmp_path):
    (tmp_path / "notes.txt").write_text("not a job")
    (tmp_path / "empty").mkdir()
    slurm.check_previous_jobs(tmp_path, accounting=False)


@pytest.mark.parametrize(
    "records",
    [
        [
            {"name": "same", "state": "RUNNING"},
            {"name": "same", "state": "SUBMITTING"},
        ],
        [{"name": "bad", "job_id": "42", "state": "SUBMITTING"}],
    ],
)
def test_restart_rejects_invalid_identities(tmp_path, records):
    for index, record in enumerate(records):
        folder = tmp_path / f"job{index}"
        folder.mkdir()
        (folder / "job.json").write_text(json.dumps(record))
    with pytest.raises(ExecutionStateUnknownError, match="Invalid Slurm"):
        slurm.check_previous_jobs(tmp_path, accounting=False)


def test_non_task_result_rejected(tmp_path):
    job = SlurmJob(Mock(), 5, tmp_path)
    (tmp_path / "result").write_bytes(cloudpickle.dumps({"not": "a result"}))
    with pytest.raises(TypeError, match="Invalid worker result"):
        job.update("COMPLETED", 30)


def test_equivalent_work_dirs_share_previous_job_check(tmp_path, monkeypatch):
    check = Mock()
    monkeypatch.setattr(adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    create_slurm_executor(session, worker=Mock(), work_dir="jobs")
    create_slurm_executor(session, worker=Mock(), work_dir="./jobs")
    check.assert_called_once_with((tmp_path / "jobs").resolve(), accounting=False)


def test_unconfigure_clears_checked_work_dirs(tmp_path, monkeypatch):
    check = Mock()
    monkeypatch.setattr(adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    create_slurm_executor(session, worker=Mock(), work_dir="jobs")
    adapters.pytask_unconfigure(session)
    create_slurm_executor(session, worker=Mock(), work_dir="jobs")
    try:
        assert check.call_count == 2
    finally:
        adapters.pytask_unconfigure(session)


def test_accounting_failure_does_not_poison_known_job_states(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    client.Jobs.load.return_value = {
        1: SimpleNamespace(name="healthy", state="RUNNING", state_reason=None)
    }
    healthy_dir, missing_dir = tmp_path / "healthy", tmp_path / "missing"
    healthy_dir.mkdir()
    missing_dir.mkdir()
    monitor = slurm.SlurmMonitor(1, status_interval=60)
    monitor.client = client
    healthy = SlurmJob(client, 1, healthy_dir)
    healthy.record = {"task": "a", "name": "healthy"}
    healthy.accounting = True
    healthy.running_ids = set()
    missing = SlurmJob(client, 2, missing_dir)
    missing.record = {"task": "b", "name": "missing"}
    missing.accounting = True
    missing.running_ids = set()
    monitor.jobs.update({"healthy": (healthy, 10), "missing": (missing, 10)})
    db.Jobs.load.side_effect = RuntimeError("accounting down")
    monitor.poll()
    assert not healthy.done()
    assert healthy.outage_since is None
    assert healthy.record["state"] == "RUNNING"
    assert "healthy" in healthy.running_ids
    assert missing.outage_since == 100.0
    assert not missing.done()
    result = TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout="ok",
        stderr="",
    )
    (missing_dir / "result").write_bytes(cloudpickle.dumps(result))
    db.Jobs.load.side_effect = None
    db.Jobs.load.return_value = {2: SimpleNamespace(name="missing", state="COMPLETED")}
    clock[0] = 105.0
    monitor.poll()
    assert healthy.outage_since is None
    assert healthy.record["state"] == "RUNNING"
    assert "healthy" in healthy.running_ids
    assert not healthy.done()
    assert missing.result(timeout=0).stdout == "ok"
    assert not missing_dir.exists()


def test_validate_work_dir_rejects_filesystem_root():
    root = Path(Path.cwd().anchor)
    with pytest.raises(RuntimeError, match="filesystem root"):
        slurm.validate_work_dir(root)


def test_result_read_releases_running_capacity(tmp_path):
    client = Mock()
    directory = tmp_path / "job"
    directory.mkdir()
    job = SlurmJob(client, 7, directory)
    job.record = {"task": "a", "name": "job"}
    running_ids: set[int | str] = set()
    job.running_ids = running_ids
    job.update("RUNNING", 30)
    assert running_ids == {"job"}
    result = TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout="ok",
        stderr="",
    )
    (directory / "result").write_bytes(cloudpickle.dumps(result))
    monitor = slurm.SlurmMonitor(1)
    monitor.client = client
    monitor.jobs["job"] = (job, 30)
    client.Jobs.load.side_effect = RuntimeError("controller down")
    monitor.poll()
    assert job.result(timeout=0).stdout == "ok"
    assert running_ids == set()
    backend = Mock(running_ids=running_ids)
    assert slurm.SlurmBackend.capacity(backend, 2, 1).limit.n_workers == 1
    assert not monitor.jobs


def test_cancelled_requested_job_consumes_late_result(tmp_path):
    client = Mock()
    directory = tmp_path / "job"
    directory.mkdir()
    job = SlurmJob(client, 9, directory)
    job.record = {"task": "a", "name": "ours"}
    job.running_ids = set()
    assert not job.cancel()
    result = TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout="late",
        stderr="",
    )
    (directory / "result").write_bytes(cloudpickle.dumps(result))
    job.update("CANCELLED", 30)
    assert not job.cancelled()
    assert job.result(timeout=0).stdout == "late"
    assert not directory.exists()


def test_accounting_failure_is_retryable_and_recovers(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    client, db = Mock(), Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: client)
    monkeypatch.setattr(slurm_cli, "_get_slurm_db", lambda: db)
    client.Jobs.load.return_value = {}
    directory = tmp_path / "job"
    directory.mkdir()
    monitor = slurm.SlurmMonitor(1, status_interval=60)
    monitor.client = client
    job = SlurmJob(client, 7, directory)
    job.accounting = True
    job.record = {"task": "a", "name": "job"}
    job.running_ids = set()
    monitor.jobs["job"] = (job, 10)
    db.Jobs.load.side_effect = RuntimeError("accounting unavailable")
    monitor.poll()
    assert not job.done()
    assert monitor._status_cache is None  # noqa: SLF001
    result = TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout="ok",
        stderr="",
    )
    (directory / "result").write_bytes(cloudpickle.dumps(result))
    db.Jobs.load.side_effect = None
    db.Jobs.load.return_value = {7: SimpleNamespace(name="job", state="COMPLETED")}
    clock[0] = 105.0
    monitor.poll()
    assert job.result(timeout=0).stdout == "ok"
    assert not directory.exists()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX permissions")
def test_factory_rejects_symlinked_work_dir_before_resolution(tmp_path, monkeypatch):
    real = tmp_path / "real"
    real.mkdir(mode=0o700)
    link = tmp_path / "jobs"
    link.symlink_to(real, target_is_directory=True)
    check = Mock()
    monkeypatch.setattr(adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    with pytest.raises(RuntimeError, match="symlinked"):
        create_slurm_executor(session, worker=Mock(), work_dir="jobs")
    check.assert_not_called()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX symlinks")
def test_factory_rejects_symlinked_work_dir_component(tmp_path, monkeypatch):
    real = tmp_path / "real"
    real.mkdir(mode=0o700)
    link = tmp_path / "parent"
    link.symlink_to(real, target_is_directory=True)
    check = Mock()
    monkeypatch.setattr(adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    with pytest.raises(RuntimeError, match="symlink"):
        create_slurm_executor(session, worker=Mock(), work_dir="parent/jobs")
    check.assert_not_called()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX permissions")
def test_factory_rejects_insecure_existing_work_dir_before_scan(tmp_path, monkeypatch):
    work = tmp_path / "jobs"
    work.mkdir(mode=0o700)
    _prior_job(work, "old", 42, "RUNNING")
    work.chmod(0o755)
    load = Mock()
    monkeypatch.setattr(slurm_cli, "_get_slurm_client", lambda: load)
    session = Mock(config={"root": tmp_path})
    with pytest.raises(RuntimeError, match="group or world"):
        create_slurm_executor(session, worker=Mock(), work_dir="jobs")
    load.Jobs.load.assert_not_called()
    with pytest.raises(RuntimeError, match="group or world"):
        slurm.check_previous_jobs(work, accounting=False)
    load.Jobs.load.assert_not_called()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX permissions")
def test_factory_rejects_insecure_work_dir_ancestor(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o777)
    session = Mock(config={"root": tmp_path})
    with pytest.raises(RuntimeError, match=r"ancestor.*group or world"):
        create_slurm_executor(session, worker=Mock(), work_dir="shared/jobs")


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX permissions")
def test_factory_allows_sticky_shared_ancestor(tmp_path, monkeypatch):
    sticky = tmp_path / "sticky"
    sticky.mkdir()
    sticky.chmod(0o1777)
    check = Mock()
    monkeypatch.setattr(adapters, "check_previous_jobs", check)
    session = Mock(config={"root": tmp_path})
    executor = create_slurm_executor(session, worker=Mock(), work_dir="sticky/jobs")
    backend = executor.backend.worker_backend
    assert isinstance(backend, slurm.SlurmBackend)
    try:
        check.assert_called_once()
        assert backend.directory == (tmp_path / "sticky" / "jobs").resolve()
    finally:
        backend.shutdown()
        session.config["_remote_runner"].shutdown()


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX FIFOs")
def test_fifo_job_record_does_not_block(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    mkfifo = cast("Any", os).mkfifo
    mkfifo(directory / "job.json")
    with pytest.raises(ExecutionStateUnknownError, match="Invalid Slurm job record"):
        slurm.check_previous_jobs(tmp_path, accounting=False)


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX FIFOs")
def test_fifo_result_does_not_block(tmp_path):
    mkfifo = cast("Any", os).mkfifo
    mkfifo(tmp_path / "result")
    job = SlurmJob(Mock(), 5, tmp_path)
    with pytest.raises(TypeError, match="Invalid worker result"):
        job.try_result()


def test_unrecognized_submission_failure_keeps_payload(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    client = monitor.client = Mock()
    client.JobSubmitDescription.return_value.submit.side_effect = SlurmCommandError(
        "sbatch failed",
        returncode=1,
        stderr="sbatch: error: unrecognized controller failure",
    )
    backend = slurm.SlurmBackend(TaskWorker(), tmp_path, {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    with pytest.raises(ExecutionStateUnknownError):
        backend.submit(task, task)
    assert len(list(tmp_path.iterdir())) == 1
    backend.shutdown()
