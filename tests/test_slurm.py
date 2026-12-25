from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from textwrap import dedent
from types import SimpleNamespace
from unittest.mock import Mock

import cloudpickle
import pytest
from pytask import ExitCode
from pytask import TaskResult
from pytask import build

from pytask_parallel import slurm
from pytask_parallel.adapters import create_slurm_executor
from pytask_parallel.slurm import SlurmJob


@pytest.mark.skipif(sys.platform == "win32", reason="Requires a POSIX batch shell")
def test_mixed_slurm(tmp_path, monkeypatch):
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
        from pytask import task

        @task(executor="local")
        def task_start(produces=Path("source")):
            produces.write_text("start")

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
    assert options["cpus_per_task"] == 2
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
    backend = slurm.SlurmBackend(Mock(), tmp_path, {}, 0.01, 2)
    first, second = (SlurmJob(client, n, tmp_path) for n in (1, 2))
    backend.jobs.update({1: first, 2: second})
    backend.initialize()
    try:
        with pytest.raises(RuntimeError, match="cannot read result"):
            first.result(timeout=3)
        with pytest.raises(RuntimeError, match="TIMEOUT"):
            second.result(timeout=3)
    finally:
        backend.shutdown()
    assert not backend.thread.is_alive()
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
