from __future__ import annotations

import json
import os
import shlex
import sys
import threading
import time
from pathlib import Path
from textwrap import dedent
from types import SimpleNamespace
from typing import TYPE_CHECKING
from typing import Any
from typing import cast
from unittest.mock import Mock

import pytest
from pytask import ExecutionStateUnknownError
from pytask import ExitCode
from pytask import build

from pytask_parallel.environments.manager import RuntimeManager

from .test_config import write_pixi
from .test_config import write_uv

if TYPE_CHECKING:
    from pytask_parallel.environments.manager import RuntimeHandle

from pytask import Task
from pytask import TaskWorker

from pytask_parallel import adapters
from pytask_parallel.environments.config import configure_environments
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.environments.manager import PreparedRuntime
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.executors.slurm import adapter as slurm_adapters
from pytask_parallel.executors.slurm import cli as slurm_cli
from pytask_parallel.executors.slurm import create_slurm_executor
from pytask_parallel.executors.slurm.backend import SlurmBackend
from pytask_parallel.executors.slurm.monitor import SlurmJob
from pytask_parallel.executors.slurm.monitor import SlurmMonitor
from pytask_parallel.workers.bootstrap import WorkerBootstrap


class FakeHandle:
    def __init__(self, runtime):
        self.runtime = runtime
        self.calls = 0

    def prepare(self, target=None):  # noqa: ARG002
        self.calls += 1
        return self.runtime


def make_runtime(tmp_path):
    source = tmp_path / "snapshot"
    source.mkdir()
    (source / "helper.py").write_text("VALUE = 'from-snapshot'\n", encoding="utf-8")
    env_root = tmp_path / "env"
    bin_dir = env_root / "bin"
    bin_dir.mkdir(parents=True)
    python = bin_dir / "python"
    python.write_text("#!/bin/sh\n", encoding="utf-8")
    prepared_env = PreparedEnvironment(
        key="key",
        provider="uv",
        root=env_root,
        executable=python,
        launch_prefix=(str(python),),
        path_prefixes=(bin_dir,),
        environment={"VIRTUAL_ENV": str(env_root)},
        source_roots=(".",),
    )
    workspace = PreparedWorkspace(
        digest="digest",
        root=source,
        source_map={str(tmp_path / "original"): str(source)},
    )
    return PreparedRuntime(prepared_env, workspace)


def test_slurm_backend_prepares_lazily_and_uses_activation(tmp_path, monkeypatch):
    runtime = make_runtime(tmp_path)
    handle = FakeHandle(runtime)
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    client.Jobs.load.return_value = {}
    client.JobSubmitDescription.return_value.submit.return_value = 7
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path / "jobs",
        {},
        monitor,
        30,
        runtime=cast("RuntimeHandle", handle),
    )
    assert handle.calls == 0

    backend.initialize()
    assert handle.calls == 1

    task = Task(
        base_name="example",
        path=tmp_path / "task_example.py",
        function=json.dumps,
    )
    job = backend.submit(task, task)
    del job
    kwargs = client.JobSubmitDescription.call_args.kwargs
    assert handle.calls == 1
    assert kwargs["working_directory"] == str(tmp_path / "original")
    assert kwargs["environment"]["VIRTUAL_ENV"] == str(runtime.environment.root)
    assert str(runtime.workspace.root) in kwargs["environment"]["PYTHONPATH"]
    assert kwargs["environment"]["PYTHONDONTWRITEBYTECODE"] == "1"
    assert str(runtime.environment.executable) in kwargs["script"]
    directory = Path(kwargs["standard_output"]).parent
    assert "-m pytask_parallel.workers.process" in kwargs["script"]
    bootstrap = WorkerBootstrap.read(directory)
    assert bootstrap.import_paths == (str(runtime.workspace.root),)
    assert bootstrap.source_map == runtime.workspace.source_map
    assert bootstrap.working_directory == str(tmp_path / "original")
    assert not bootstrap.replace_paths
    assert (directory / "input").is_file()
    client.Jobs.load.return_value = {}
    monitor.jobs.clear()
    backend.shutdown()


def test_slurm_backend_existing_without_runtime_restores_imports(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    client.Jobs.load.return_value = {}
    client.JobSubmitDescription.return_value.submit.return_value = 9
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(TaskWorker(), tmp_path / "jobs", {}, monitor, 30)
    backend.initialize()
    task = Task(
        base_name="example",
        path=tmp_path / "task_example.py",
        function=json.dumps,
    )
    backend.submit(task, task)
    kwargs = client.JobSubmitDescription.call_args.kwargs
    directory = Path(kwargs["standard_output"]).parent
    bootstrap = WorkerBootstrap.read(directory)
    assert bootstrap.replace_paths
    assert bootstrap.import_paths == tuple(sys.path)
    assert bootstrap.working_directory == str(Path.cwd())
    assert (directory / "input").is_file()
    monitor.jobs.clear()
    backend.shutdown()


def test_slurm_activation_merges_exported_env_and_launcher(tmp_path, monkeypatch):
    runtime = make_runtime(tmp_path)
    handle = FakeHandle(runtime)
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    client.Jobs.load.return_value = {}
    client.JobSubmitDescription.return_value.submit.return_value = 7
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path / "jobs",
        {},
        monitor,
        30,
        export=[],
        launcher=["/site/wrapper"],
        runtime=cast("RuntimeHandle", handle),
    )
    backend.initialize()
    task = Task(
        base_name="example",
        path=tmp_path / "task_example.py",
        function=json.dumps,
    )
    backend.submit(task, task)
    kwargs = client.JobSubmitDescription.call_args.kwargs
    environment = kwargs["environment"]
    assert environment["PATH"].endswith(os.defpath)
    assert "VIRTUAL_ENV" in environment
    assert "UNRELATED_DUMMY" not in environment
    assert kwargs["script"].startswith("#!/bin/sh\nexec /site/wrapper ")
    assert str(runtime.environment.executable) in kwargs["script"]
    monitor.jobs.clear()
    backend.shutdown()


def test_slurm_existing_provider_without_snapshot_restores_imports(
    tmp_path, monkeypatch
):
    source = tmp_path / "project"
    source.mkdir()
    prepared_env = PreparedEnvironment(
        key="existing",
        provider="existing",
        root=source,
    )
    workspace = PreparedWorkspace(digest="", root=source)
    runtime = PreparedRuntime(
        prepared_env, workspace, fallback_python=Path(sys.executable)
    )
    handle = FakeHandle(runtime)
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    client.Jobs.load.return_value = {}
    client.JobSubmitDescription.return_value.submit.return_value = 9
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path / "jobs",
        {},
        monitor,
        30,
        runtime=cast("RuntimeHandle", handle),
    )
    backend.initialize()
    task = Task(
        base_name="example",
        path=tmp_path / "task_example.py",
        function=json.dumps,
    )
    backend.submit(task, task)
    kwargs = client.JobSubmitDescription.call_args.kwargs
    directory = Path(kwargs["standard_output"]).parent
    bootstrap = WorkerBootstrap.read(directory)
    assert bootstrap.replace_paths
    assert bootstrap.import_paths == tuple(sys.path)
    assert bootstrap.working_directory == str(Path.cwd())
    assert (directory / "input").is_file()
    monitor.jobs.clear()
    backend.shutdown()


def test_slurm_skip_does_not_prepare_environment(tmp_path, monkeypatch):
    write_uv(tmp_path)
    (tmp_path / "task_skip.py").write_text(
        dedent("""
        import pytask

        @pytask.mark.skip(reason="not needed")
        @pytask.task(executor="batch")
        def task_skip():
            raise AssertionError
        """),
        encoding="utf-8",
    )

    def forbidden(self, *args, **kwargs):
        del self, args, kwargs
        pytest.fail("Skipped tasks must not prepare environments")

    monkeypatch.setattr(RuntimeManager, "ensure_runtime", forbidden)
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={"batch": {"type": "slurm", "work_dir": str(tmp_path / "jobs")}},
    )
    assert session.exit_code == ExitCode.OK


@pytest.mark.parametrize("provider", ["uv", "pixi", "existing"])
def test_slurm_default_environment(tmp_path, provider):
    if provider == "uv":
        write_uv(tmp_path)
    elif provider == "pixi":
        write_pixi(tmp_path)
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={"batch": {"type": "slurm", "work_dir": "jobs"}},
    )
    assert session.exit_code == ExitCode.OK
    assert session.config["_environments"]["auto"].provider == provider
    options = session.config["_named_executors"]["batch"]
    assert options.get("environment") == (None if provider == "existing" else "auto")
    assert "jobs/**" in session.config["_workspace_spec"].exclude


def test_slurm_existing_skips_ambiguous_detection(tmp_path):
    write_uv(tmp_path)
    write_pixi(tmp_path)
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={"batch": {"type": "slurm", "environment": "existing"}},
    )
    assert session.exit_code == ExitCode.OK
    assert "auto" not in session.config["_environments"]


def test_slurm_work_dir_expands_environment_variables(tmp_path, monkeypatch):
    monkeypatch.setenv("PYTASK_SLURM_ENV_DIR", "env-job-dir")
    monkeypatch.setattr(slurm_adapters, "check_previous_jobs", Mock())
    config = {
        "root": tmp_path,
        "_named_executors": {
            "batch": {"type": "slurm", "work_dir": "$PYTASK_SLURM_ENV_DIR/jobs"}
        },
        "_environment_policies": {},
    }
    register_environment_support(
        config, "slurm", default="existing", work_dir_option="work_dir"
    )
    configure_environments(config)
    workspace = cast("WorkspaceSpec", config["_workspace_spec"])
    assert "env-job-dir/jobs" in workspace.exclude
    assert "env-job-dir/jobs/**" in workspace.exclude
    session = Mock(config=config)
    executor = create_slurm_executor(
        session, worker=Mock(), work_dir="$PYTASK_SLURM_ENV_DIR/jobs"
    )
    try:
        backend = executor.backend.worker_backend
        assert isinstance(backend, SlurmBackend)
        assert backend.directory == (tmp_path / "env-job-dir" / "jobs").resolve()
    finally:
        executor.backend.worker_backend.shutdown()
        cast("Any", config["_remote_runner"]).shutdown()


def test_unconfigure_preserves_build_dirs_for_pending_jobs(tmp_path):
    monitor = SlurmMonitor(100)
    job = SlurmJob(Mock(), 7, tmp_path / "job")
    job.record = {"name": "pending"}
    monitor.jobs["pending"] = (job, 30)
    manager = Mock()
    session = Mock(
        config={
            "root": tmp_path,
            "_environment_manager": manager,
            "_slurm_monitors": {"monitor": monitor},
        }
    )
    adapters.pytask_unconfigure(session)
    manager.close.assert_called_once_with(cleanup=False)
    with pytest.raises(ExecutionStateUnknownError, match="unconfigured"):
        job.result(timeout=1)
    assert monitor.has_unsettled_jobs()


def test_unconfigure_cleans_build_dirs_after_confirmed_failures(tmp_path):
    monitor = SlurmMonitor(100)
    client = monitor.client = Mock()
    client.Jobs.load.return_value = {7: SimpleNamespace(name="failed", state="FAILED")}
    job = SlurmJob(client, 7, tmp_path / "job")
    job.record = {"name": "failed"}
    monitor.jobs["failed"] = (job, 30)
    monitor.poll()
    assert job.done()
    assert not monitor.jobs
    assert not monitor.has_unsettled_jobs()
    manager = Mock()
    session = Mock(
        config={
            "root": tmp_path,
            "_environment_manager": manager,
            "_slurm_monitors": {"monitor": monitor},
        }
    )
    adapters.pytask_unconfigure(session)
    manager.close.assert_called_once_with(cleanup=True)


def test_unconfigure_retains_build_dirs_after_lost_submission_reply(tmp_path):
    client = Mock()
    client.JobSubmitDescription.return_value.submit.side_effect = TimeoutError(
        "lost reply"
    )
    monitor = SlurmMonitor(100)
    monitor.client = client
    (tmp_path / "jobs").mkdir()
    backend = SlurmBackend(TaskWorker(), tmp_path / "jobs", {}, monitor, 30)
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    try:
        with pytest.raises(ExecutionStateUnknownError):
            backend.submit(task, task)
    finally:
        backend.shutdown()
    assert not monitor.jobs
    assert monitor.has_unsettled_jobs()
    manager = Mock()
    session = Mock(
        config={
            "root": tmp_path,
            "_environment_manager": manager,
            "_slurm_monitors": {"monitor": monitor},
        }
    )
    adapters.pytask_unconfigure(session)
    manager.close.assert_called_once_with(cleanup=False)


def test_slurm_export_empty_without_runtime_has_no_implicit_path(tmp_path, monkeypatch):
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    client.Jobs.load.return_value = {}
    options = {}

    def description(**kwargs):
        options.update(kwargs)
        return SimpleNamespace(submit=lambda: 7)

    client.JobSubmitDescription.side_effect = description
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(TaskWorker(), tmp_path / "jobs", {}, monitor, 30, export=[])
    backend.initialize()
    task = Task(
        base_name="example",
        path=tmp_path / "task_example.py",
        function=json.dumps,
    )
    try:
        backend.submit(task, task)
    finally:
        monitor.jobs.clear()
        backend.shutdown()
    environment = options["environment"]
    assert "PATH" not in environment
    assert environment["PYTASK_SLURM_WORKER"] == "1"
    assert environment["SLURM_CPUS_PER_TASK"] == "1"


def test_submission_progress_failure_keeps_job_tracked(tmp_path, monkeypatch):
    client = Mock()
    client.JobSubmitDescription.return_value.submit.return_value = 7
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    monitor = SlurmMonitor(100)
    calls = 0

    def report_progress(_signature, _progress):
        nonlocal calls
        calls += 1
        if calls > 1:
            msg = "progress sink failed"
            raise RuntimeError(msg)

    backend = SlurmBackend(
        TaskWorker(),
        tmp_path / "jobs",
        {},
        monitor,
        30,
        export=[],
        report_progress=report_progress,
    )
    backend.initialize()
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    try:
        job = backend.submit(task, task)
        assert not job.done()
        assert list(monitor.jobs) == [job.identity]
        assert monitor.has_unsettled_jobs()
    finally:
        monitor.fail_pending("test complete")
        backend.shutdown()


def test_unconfigure_retains_build_dirs_for_queued_slurm_submission(
    tmp_path, monkeypatch
):
    client = Mock()
    client.JobSubmitDescription.return_value = SimpleNamespace(submit=lambda: 101)
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path / "jobs",
        {},
        monitor,
        30,
        export=[],
        max_submissions=1,
        submission_window=60,
    )
    backend.initialize()
    first_task = Task(
        base_name="first", path=tmp_path / "first.py", function=json.dumps
    )
    second_task = Task(
        base_name="second", path=tmp_path / "second.py", function=json.dumps
    )
    try:
        first = backend.submit(first_task, first_task)
        deadline = time.monotonic() + 5
        while first.number != 101 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert first.number == 101
        second = backend.submit(second_task, second_task)
        assert not second.submitted
        assert second.directory.is_dir()
        # Simulate the submitted job completing and leaving the monitor.
        monitor.jobs.clear()
        assert monitor.has_unsettled_jobs()
        manager = Mock()
        session = Mock(
            config={
                "root": tmp_path,
                "_environment_manager": manager,
                "_slurm_monitors": {"monitor": monitor},
            }
        )
        adapters.pytask_unconfigure(session)
        manager.close.assert_called_once_with(cleanup=False)
        with pytest.raises(ExecutionStateUnknownError):
            second.result(timeout=1)
        assert client.JobSubmitDescription.call_count == 1
    finally:
        backend.shutdown()


def test_queue_close_cancels_unsubmitted_jobs(tmp_path, monkeypatch):
    client = Mock()
    client.JobSubmitDescription.return_value = SimpleNamespace(submit=lambda: 101)
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path / "jobs",
        {},
        monitor,
        30,
        export=[],
        max_submissions=1,
        submission_window=60,
    )
    backend.initialize()
    first_task = Task(
        base_name="first", path=tmp_path / "first.py", function=json.dumps
    )
    second_task = Task(
        base_name="second", path=tmp_path / "second.py", function=json.dumps
    )
    try:
        first = backend.submit(first_task, first_task)
        deadline = time.monotonic() + 5
        while first.number != 101 and time.monotonic() < deadline:
            time.sleep(0.01)
        second = backend.submit(second_task, second_task)
        assert not second.submitted
        backend.shutdown()
        assert second.done()
        with pytest.raises(RuntimeError, match="closed before submission"):
            second.result(timeout=1)
        assert not second.directory.exists()
        assert client.JobSubmitDescription.call_count == 1
    finally:
        monitor.jobs.clear()
        backend.shutdown()


def test_slurm_image_job_binds_staged_job_directory(tmp_path, monkeypatch):
    client = Mock()
    client.Jobs.load.return_value = {}
    client.JobSubmitDescription.return_value.submit.return_value = 7
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    image = tmp_path / "image.sif"
    image.write_bytes(b"image")
    source = tmp_path / "snapshot"
    source.mkdir()
    (source / "helper.py").write_text("VALUE = 1\n", encoding="utf-8")
    prepared_env = PreparedEnvironment(
        key="image",
        provider="image",
        root=image,
        launch_prefix=("apptainer", "exec", str(image), "python"),
    )
    workspace = PreparedWorkspace(
        digest="digest",
        root=source,
        source_map={str(tmp_path / "original"): str(source)},
    )
    runtime = PreparedRuntime(prepared_env, workspace)
    handle = FakeHandle(runtime)
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path / "jobs",
        {},
        monitor,
        30,
        export=[],
        runtime=cast("Any", handle),
    )
    backend.initialize()
    task = Task(base_name="example", path=tmp_path / "task.py", function=json.dumps)
    try:
        backend.submit(task, task)
        kwargs = client.JobSubmitDescription.call_args.kwargs
        directory = Path(kwargs["standard_output"]).parent
        bind = f"{directory}:{directory}"
        assert shlex.quote(bind) in kwargs["script"]
    finally:
        monitor.jobs.clear()
        backend.shutdown()


def test_direct_submission_tracked_while_submit_in_flight(tmp_path, monkeypatch):
    submitting = threading.Event()
    release = threading.Event()
    jobs = []

    def submit():
        submitting.set()
        assert release.wait(5)
        return 55

    client = Mock()
    client.JobSubmitDescription.return_value = SimpleNamespace(submit=submit)
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    monitor = SlurmMonitor(100)
    backend = SlurmBackend(
        TaskWorker(),
        tmp_path / "jobs",
        {},
        monitor,
        30,
        export=[],
    )
    backend.initialize()
    task = Task(base_name="direct", path=tmp_path / "direct.py", function=json.dumps)

    def run() -> None:
        jobs.append(backend.submit(task, task))

    thread = threading.Thread(target=run)
    try:
        thread.start()
        assert submitting.wait(5)
        assert monitor.has_unsettled_jobs()
        assert len(monitor.queued_jobs) == 1
        release.set()
        thread.join(5)
        assert not thread.is_alive()
        assert len(monitor.jobs) == 1
        assert not monitor.queued_jobs
    finally:
        release.set()
        thread.join(5)
        monitor.fail_pending("test complete")
        backend.shutdown()
