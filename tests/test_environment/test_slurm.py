from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from textwrap import dedent
from types import SimpleNamespace
from typing import TYPE_CHECKING
from typing import Any
from typing import cast
from unittest.mock import Mock

import cloudpickle
import pytest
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
from pytask_parallel import slurm_cli
from pytask_parallel.environments.config import configure_environments
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.environments.manager import PreparedRuntime
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.slurm import SlurmBackend
from pytask_parallel.slurm import SlurmMonitor
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation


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


def test_slurm_array_uses_prepared_runtime_for_every_element(tmp_path, monkeypatch):
    runtime = make_runtime(tmp_path)
    handle = FakeHandle(runtime)
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    client.Jobs.load.return_value = {}
    client.JobSubmitDescription.return_value.submit.return_value = 7
    monitor = SlurmMonitor(100)
    work_dir = tmp_path / "jobs"
    backend = SlurmBackend(
        TaskWorker(),
        work_dir,
        {},
        monitor,
        30,
        runtime=cast("RuntimeHandle", handle),
        array_size=2,
        batch_window=10.0,
    )
    backend.initialize()
    assert handle.calls == 1
    try:
        tasks = [
            Task(
                base_name=f"example_{index}",
                path=tmp_path / f"task_{index}.py",
                function=json.dumps,
            )
            for index in range(2)
        ]
        for task in tasks:
            backend.submit(task, task)
        backend.flush()
        kwargs = client.JobSubmitDescription.call_args.kwargs
        assert kwargs["array"] == "1-2"
        assert kwargs["working_directory"] == str(tmp_path / "original")
        assert kwargs["environment"]["VIRTUAL_ENV"] == str(runtime.environment.root)
        assert str(runtime.workspace.root) in kwargs["environment"]["PYTHONPATH"]
        assert "pytask_parallel.workers.process" in kwargs["script"]
        assert str(runtime.environment.executable) in kwargs["script"]
        directories = client.JobSubmitDescription.call_args_list
        assert len(directories) == 1
        primary = Path(kwargs["standard_output"]).parent
        assert primary.is_dir()
        bootstraps = []
        for child in work_dir.iterdir():
            if (child / "bootstrap.json").exists():
                bootstrap = WorkerBootstrap.read(child)
                bootstraps.append(bootstrap)
                assert bootstrap.import_paths == (str(runtime.workspace.root),)
                assert bootstrap.source_map == runtime.workspace.source_map
                assert bootstrap.working_directory == str(tmp_path / "original")
                assert (child / "input").is_file()
                with (child / "input").open("rb") as stream:
                    invocation, _ = cloudpickle.load(stream)
                assert isinstance(invocation, WorkerInvocation)
                assert not invocation.persistent
        assert len(bootstraps) == 2
        assert {item.runtime_id for item in bootstraps} == {bootstraps[0].runtime_id}
    finally:
        monitor.jobs.clear()
        backend.shutdown()


def test_slurm_persistent_uses_prepared_runtime_for_allocation_and_tasks(
    tmp_path, monkeypatch
):
    runtime = make_runtime(tmp_path)
    handle = FakeHandle(runtime)
    client = Mock()
    monkeypatch.setattr(slurm_cli, "_SLURM_CLIENT", client)
    client.Jobs.load.return_value = {}
    client.JobSubmitDescription.return_value.submit.return_value = 7
    monitor = SlurmMonitor(100)
    work_dir = tmp_path / "jobs"
    backend = SlurmBackend(
        TaskWorker(),
        work_dir,
        {},
        monitor,
        30,
        runtime=cast("RuntimeHandle", handle),
        allocation="persistent",
        max_tasks_per_allocation=4,
        allocation_idle_timeout=120,
    )
    backend.initialize()
    assert handle.calls == 1
    try:
        task = Task(
            base_name="example",
            path=tmp_path / "task_example.py",
            function=json.dumps,
        )
        backend.submit(task, task)
        kwargs = client.JobSubmitDescription.call_args.kwargs
        assert kwargs["working_directory"] == str(tmp_path / "original")
        assert kwargs["environment"]["VIRTUAL_ENV"] == str(runtime.environment.root)
        assert str(runtime.workspace.root) in kwargs["environment"]["PYTHONPATH"]
        assert "pytask_parallel.workers.persistent" in kwargs["script"]
        assert str(runtime.environment.executable) in kwargs["script"]
        allocation = backend._persistent._allocations[0]  # noqa: SLF001
        allocation_bootstrap = WorkerBootstrap.read(allocation.directory)
        assert allocation_bootstrap.import_paths == (str(runtime.workspace.root),)
        assert allocation_bootstrap.source_map == runtime.workspace.source_map
        assert allocation_bootstrap.working_directory == str(tmp_path / "original")
        config = json.loads((allocation.directory / "worker.json").read_text())
        assert config == {"max_tasks": 4, "idle_timeout": 120}
        task_dirs = [
            child
            for child in work_dir.iterdir()
            if child != allocation.directory and (child / "task.json").exists()
        ]
        assert len(task_dirs) == 1
        task_bootstrap = WorkerBootstrap.read(task_dirs[0])
        assert task_bootstrap.runtime_id == allocation_bootstrap.runtime_id
        assert (task_dirs[0] / "input").is_file()
        with (task_dirs[0] / "input").open("rb") as stream:
            invocation, _ = cloudpickle.load(stream)
        assert isinstance(invocation, WorkerInvocation)
        assert invocation.persistent
    finally:
        (allocation.directory / "stopped").write_text(
            json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
            encoding="utf-8",
        )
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
    monkeypatch.setattr(adapters, "check_previous_jobs", Mock())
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
    executor = adapters.create_slurm_executor(
        session, worker=Mock(), work_dir="$PYTASK_SLURM_ENV_DIR/jobs"
    )
    try:
        backend = executor.backend.worker_backend
        assert isinstance(backend, SlurmBackend)
        assert backend.directory == (tmp_path / "env-job-dir" / "jobs").resolve()
    finally:
        executor.backend.worker_backend.shutdown()
        cast("Any", config["_remote_runner"]).shutdown()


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
