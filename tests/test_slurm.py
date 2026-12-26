from __future__ import annotations

import json
import os
import subprocess
import sys
from concurrent.futures import CancelledError
from pathlib import Path
from tempfile import TemporaryDirectory
from textwrap import dedent
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import cloudpickle
import pytest
from pytask import ExitCode
from pytask import Task
from pytask import TaskResult
from pytask import TaskWorker
from pytask import build

from pytask_parallel import slurm
from pytask_parallel.adapters import create_slurm_executor
from pytask_parallel.slurm import SlurmJob


@pytest.mark.skipif(sys.platform == "win32", reason="Requires a POSIX batch shell")
def test_mixed_slurm(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(tmp_path.parent))
    client = Mock()
    monkeypatch.setattr(slurm, "import_module", lambda _name: client)
    options = {}

    def submit(**kwargs):
        options.update(kwargs)
        subprocess.run(["/bin/sh", "-c", kwargs["script"]], check=True)  # noqa: S603
        return SimpleNamespace(submit=lambda: 7)

    client.JobSubmitDescription.side_effect = submit
    client.Jobs.load.return_value = {7: SimpleNamespace(state="COMPLETED")}
    (tmp_path / "task_flow.py").write_text(
        dedent("""
        from pathlib import Path
        from pytask import mark, task

        @task(executor="local")
        def task_start(produces=Path("source")):
            produces.write_text("start")

        @mark.slurm(cpus_per_task=3)
        @task(executor="batch")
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
                "resources": {"partitions": "debug", "cpus_per_task": 2},
            },
        },
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "final").read_text() == "start batch end"
    assert options["partitions"] == "debug"
    assert options["environment"]["PATH"] == os.environ["PATH"]
    assert options["cpus_per_task"] == 3
    assert not list((tmp_path / "job's space").iterdir())
    assert any(
        ("call", "stdout", "compute\n") in task.report_sections
        for task in session.tasks
    )


@pytest.mark.parametrize("state", ["TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL", "FAILED"])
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
    monkeypatch.setattr(slurm, "monotonic", Mock(side_effect=[1, 4, 7]))
    job.update(state, 5)
    job.update(state, 5)
    assert not job.done()
    job.update(state, 5)
    with pytest.raises(RuntimeError, match="without a result"):
        job.result(timeout=0)


def test_cancel_rpc_failure(tmp_path):
    client = Mock()
    client.Job.return_value.cancel.side_effect = RuntimeError("offline")
    job = SlurmJob(client, 9, tmp_path)
    with pytest.raises(RuntimeError, match="offline"):
        job.cancel()
    assert not job.done()
    job.update("CANCELLED", 1)
    with pytest.raises(RuntimeError, match="CANCELLED"):
        job.result(timeout=0)


def test_controller_retry(tmp_path, monkeypatch):
    job = SlurmJob(Mock(), 5, tmp_path)
    monkeypatch.setattr(slurm, "monotonic", Mock(side_effect=[1, 7, 13]))
    job.unavailable(RuntimeError("offline"), 5)
    job.update("RUNNING", 5)
    job.unavailable(RuntimeError("offline"), 5)
    assert not job.done()
    job.unavailable(RuntimeError("offline"), 5)
    with pytest.raises(RuntimeError, match="may still be running"):
        job.result(timeout=0)


@pytest.mark.parametrize(
    "options",
    [
        {"poll_interval": 0},
        {"result_timeout": -1},
        {"n_workers": True},
        {"resources": {"script": "invalid"}},
    ],
)
def test_invalid_options(options):

    with pytest.raises(ValueError, match="Slurm"):
        create_slurm_executor(Mock(), worker=Mock(), **options)


def test_corrupt_result_does_not_stop_monitor(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm, "import_module", lambda _name: client)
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


@pytest.mark.skipif(
    "PYTASK_SLURM_TEST_DIR" not in os.environ,
    reason="Requires a shared directory and permission to submit a Slurm job",
)
def test_live_slurm():
    """Submit one real job using the site's default resources."""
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
                produces.write_text(os.environ["SLURM_JOB_ID"])
        """)
        )
        session = build(
            paths=root,
            experimental={"execution-engine": True},
            executors={
                "batch": {"type": "slurm", "resources": {"time_limit": "00:05:00"}}
            },
        )
        assert session.exit_code == ExitCode.OK
        assert (root / "job.txt").read_text().isdigit()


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
    monkeypatch.setattr(slurm, "import_module", lambda _name: client)
    session = Mock(config={"root": tmp_path})
    cpu = create_slurm_executor(session, worker=Mock(), resources={"cpus_per_task": 2})
    gpu = create_slurm_executor(session, worker=Mock(), resources={"gpus": 1})
    assert isinstance(cpu.backend, slurm.SlurmBackend)
    assert isinstance(gpu.backend, slurm.SlurmBackend)
    monitor = cpu.backend.monitor
    assert monitor is gpu.backend.monitor
    cpu.backend.initialize()
    gpu.backend.initialize()
    a, b = (SlurmJob(client, n, tmp_path) for n in (1, 2))
    monitor.jobs.update({1: (a, 20), 2: (b, 40)})
    client.Jobs.load.return_value = {
        1: SimpleNamespace(state="FAILED"),
        2: SimpleNamespace(state="PENDING"),
    }
    try:
        monitor.poll()
        client.Jobs.load.assert_called_once_with()
        assert a.done()
        assert not b.done()
        cpu.shutdown()
        assert monitor.thread.is_alive()
        client.Jobs.load.return_value = {2: SimpleNamespace(state="TIMEOUT")}
        monitor.poll()
        assert b.done()
    finally:
        cpu.shutdown()
        gpu.shutdown()
        session.config["_remote_runner"].shutdown()
    assert not monitor.thread.is_alive()


def test_completed_job_survives_controller_outage(tmp_path):
    monitor = slurm.SlurmMonitor(1)
    monitor.client = Mock()
    monitor.client.Jobs.load.return_value = {7: SimpleNamespace(state="COMPLETED")}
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
    monitor.client.Jobs.load.assert_called_once_with()


def test_job_record_survives_failure(tmp_path, monkeypatch):
    client = Mock()
    client.JobSubmitDescription.return_value.submit.return_value = 42
    client.Jobs.load.return_value = {42: SimpleNamespace(state="NODE_FAIL")}
    monkeypatch.setattr(slurm, "import_module", lambda _name: client)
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
        assert set(options["environment"]) == {"PATH", "PYTASK_SLURM_WORKER"}
        assert "exec '/path with space/wrapper'" in options["script"]
        monitor.poll()
        assert record.exists()
        with pytest.raises(RuntimeError, match="42: NODE_FAIL"):
            job.result(timeout=0)
    finally:
        backend.shutdown()


def test_cancel_during_submission_holds_capacity(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm, "import_module", lambda _name: client)
    submitting, release, requested = Event(), Event(), Event()

    def submit():
        submitting.set()
        if not release.wait(5):
            raise TimeoutError
        return 17

    client.JobSubmitDescription.return_value.submit.side_effect = submit
    client.Job.return_value.cancel.side_effect = requested.set
    client.Jobs.load.return_value = {17: SimpleNamespace(state="COMPLETING")}
    session = Mock(config={"root": tmp_path})
    executor = create_slurm_executor(
        session, worker=TaskWorker(), n_workers=1, poll_interval=0.02
    )
    try:
        future = executor.submit(
            Task(base_name="queued", path=tmp_path / "task.py", function=json.dumps)
        )
        assert submitting.wait(5)
        assert not future.cancel()
        release.set()
        assert requested.wait(5)
        assert executor.capacity().available.n_workers == 0
        client.Jobs.load.return_value = {17: SimpleNamespace(state="CANCELLED")}
        with pytest.raises(CancelledError):
            future.result(timeout=5)
        assert executor.capacity().available.n_workers == 1
        client.Job.assert_called_once_with(17)
    finally:
        release.set()
        client.Jobs.load.return_value = {17: SimpleNamespace(state="CANCELLED")}
        executor.shutdown()
        session.config["_remote_runner"].shutdown()


def test_accounting_rejects_reused_ids(tmp_path, monkeypatch):
    monitor = slurm.SlurmMonitor(1)
    monitor.client = Mock()
    monitor.client.Jobs.load.return_value = {}
    db = Mock()
    monkeypatch.setattr(slurm, "import_module", lambda _name: db)
    job = SlurmJob(monitor.client, 9, tmp_path)
    job.accounting = True
    job.record = {"name": "current", "task": "example"}
    monitor.jobs[9] = (job, 30)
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
    session = Mock(config={"root": tmp_path})
    executor = create_slurm_executor(
        session, worker=TaskWorker(), n_workers=4, max_pending=1
    )
    job = SlurmJob(Mock(), 2, tmp_path)
    assert isinstance(executor.backend, slurm.SlurmBackend)
    job.running_ids = executor.backend.running_ids
    try:
        assert executor.capacity().available.n_workers == 1
        executor._pending.add(job)  # noqa: SLF001
        assert executor.capacity().available.n_workers == 0
        job.update("RUNNING", 10)
        assert executor.capacity().available.n_workers == 1
        job.update("PENDING", 10)
        assert executor.capacity().available.n_workers == 0
    finally:
        job.update("FAILED", 10)
        executor.shutdown()
        session.config["_remote_runner"].shutdown()
