from __future__ import annotations

import sys
from concurrent.futures import Future
from functools import partial
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pytask import CaptureMethod
from pytask import Config
from pytask import ExitCode
from pytask import Session
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import build

from pytask_parallel.adapters import REMOTE_RUNNER
from pytask_parallel.adapters import CoiledBackend
from pytask_parallel.adapters import _task_key
from pytask_parallel.adapters import create_coiled_executor
from pytask_parallel.adapters import pytask_unconfigure
from pytask_parallel.remote import OrchestratedBackend

coiled = pytest.importorskip("coiled")
distributed = pytest.importorskip("distributed")


def task_a():
    pass


def task_b():
    pass


@pytest.mark.parametrize(("workers", "slots"), [(4, 4), ([0, 100], None), (None, None)])
def test_capacity(tmp_path, workers, slots, monkeypatch):
    factory = Mock()
    monkeypatch.setattr(coiled, "function", factory)
    session = Session(config=Config({"root": tmp_path}))
    executor = create_coiled_executor(session, worker=TaskWorker(), n_workers=workers)
    other = create_coiled_executor(session, worker=TaskWorker())
    assert isinstance(executor.backend, OrchestratedBackend)
    assert isinstance(other.backend, OrchestratedBackend)
    assert executor.backend.runner is other.backend.runner
    assert executor.capacity().limit.n_workers == slots
    assert executor.capacity().total.n_workers == slots
    executor.shutdown(())
    other.shutdown(())
    pytask_unconfigure(session)
    factory.assert_not_called()


@pytest.mark.parametrize("workers", [0, -1, True, [1], [4, 2], [-1, 2], [0, 0], "auto"])
def test_invalid(tmp_path, workers):
    with pytest.raises(ValueError, match="n_workers"):
        create_coiled_executor(
            Session(config=Config({"root": tmp_path})),
            worker=TaskWorker(),
            n_workers=workers,
        )


def test_dask_prefixes():
    tasks = [
        TaskWithoutPath(name=str(i), function=f)
        for i, f in enumerate((task_a, task_a, task_b))
    ]
    keys = [_task_key(task) for task in tasks]
    assert len(set(keys)) == 3
    with (
        distributed.LocalCluster(
            n_workers=1, threads_per_worker=1, processes=False, dashboard_address=None
        ) as cluster,
        distributed.Client(cluster) as client,
    ):
        jobs = [client.submit(int, i, key=key) for i, key in enumerate(keys)]
        assert client.gather(jobs) == [0, 1, 2]
        prefixes = client.run_on_scheduler(
            lambda dask_scheduler: [dask_scheduler.tasks[k].prefix.name for k in keys]
        )
        assert prefixes[0] == prefixes[1] != prefixes[2]


def test_coiled_build(tmp_path, monkeypatch):
    calls = []
    client = Mock()
    cluster = Mock()

    def factory(**options):
        def wrap(func):
            def submit(payload, key):
                calls.append((options, key))
                job = Future()
                job.set_result(func(payload))
                return job

            return SimpleNamespace(
                submit=submit,
                cluster=cluster,
                client=client,
                cluster_status="running",
                client_status="running",
            )

        return wrap

    monkeypatch.setattr(coiled, "function", factory)
    (tmp_path / "pyproject.toml").write_text("""
[tool.pytask.ini_options.experimental]
execution-engine = true
[tool.pytask.ini_options.executors.compute]
type="coiled"
transport="files"
region="eu-central-1"
n_workers=[0,100]
[tool.pytask.ini_options.transports.files]
type="inline"
""")
    (tmp_path / "task_example.py").write_text("""
from pathlib import Path
from pytask import task
@task(executor="compute")
def task_one(produces=Path("data")):
    produces.write_text("first")
@task(executor="compute")
def task_two(data=Path("data"), produces=Path("result")):
    produces.write_text(data.read_text())
""")
    session = build(paths=tmp_path)
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "result").read_text() == "first"
    assert len(calls) == 2
    assert "transport" not in calls[0][0]
    assert calls[0][0]["region"] == "eu-central-1"
    assert calls[0][0]["n_workers"] == [0, 100]
    assert calls[0][0] is calls[1][0]
    assert "name" not in calls[0][0]
    client.close.assert_not_called()
    cluster.close.assert_not_called()
    assert REMOTE_RUNNER not in session.config.stash


def test_migration(tmp_path, capsys):
    (tmp_path / "task_example.py").write_text("""
import coiled
@coiled.function()
def task_one(): pass
""")
    session = build(paths=tmp_path, experimental={"execution-engine": True})
    assert session.exit_code != ExitCode.OK
    assert "Replace @coiled.function" in capsys.readouterr().out


@pytest.mark.parametrize("transport", [None, "direct"])
def test_real_function_with_local_client(tmp_path, monkeypatch, transport):
    cls = type(coiled.function()(task_a))
    session = Session(config=Config({"root": tmp_path}))
    with (
        distributed.LocalCluster(
            n_workers=1, threads_per_worker=1, processes=False, dashboard_address=None
        ) as cluster,
        distributed.Client(cluster) as client,
    ):
        monkeypatch.setattr(cls, "cluster", property(lambda _: cluster))
        monkeypatch.setattr(cls, "client", property(lambda _: client))
        executor = create_coiled_executor(
            session, worker=TaskWorker(), n_workers=[0, 100], transport=transport
        )
        try:
            task = TaskWithoutPath(name="compute", function=task_a)
            future = executor.submit(task)
            assert (executor.backend.transport is None) == (transport == "direct")
            assert executor.capacity().limit.n_workers is None
            assert future.result(15).exc_info is None
        finally:
            executor.shutdown(())
            pytask_unconfigure(session)


def test_failed_submission_leaves_lifecycle_to_coiled(tmp_path, monkeypatch):
    session = Session(config=Config({"root": tmp_path}))
    function = Mock(spec=["submit", "client"])
    function.submit.side_effect = ConnectionError
    factory = Mock(return_value=Mock(return_value=function))
    monkeypatch.setattr(coiled, "function", factory)
    executor = create_coiled_executor(
        session,
        worker=TaskWorker(),
        name="compute",
        keepalive="10 minutes",
        shutdown_on_close=False,
    )
    try:
        with pytest.raises(ConnectionError):
            executor.submit(TaskWithoutPath(name="compute", function=task_a)).result(5)
        executor.shutdown(())
        executor.shutdown(())
        factory.assert_called_once_with(
            name="compute",
            keepalive="10 minutes",
            shutdown_on_close=False,
            n_workers=None,
        )
    finally:
        pytask_unconfigure(session)


@pytest.mark.parametrize(
    ("options", "exclusive"),
    [
        ({}, True),
        ({"threads_per_worker": 1}, True),
        ({"threads_per_worker": 2}, False),
        ({"threads_per_worker": -1}, False),
        ({"threads_per_worker": None}, False),
        ({"extra_kwargs": {"worker_options": {"nthreads": 2}}}, False),
    ],
)
def test_worker_isolation(tmp_path, options, exclusive):
    session = Session(config=Config({"root": tmp_path}))
    executor = create_coiled_executor(session, worker=TaskWorker(), **options)
    assert isinstance(executor.backend.worker_backend, CoiledBackend)
    assert isinstance(executor.backend.worker_backend.func, partial)
    worker = executor.backend.worker_backend.func.keywords["worker"]
    assert worker.exclusive_process is exclusive
    assert worker.shared_memory is False
    executor.shutdown(())
    pytask_unconfigure(session)


def test_coiled_thread_capture(tmp_path, monkeypatch):
    def compute(label, peer):
        sys.stdout.write(label)
        distributed.Event(label).set()
        assert distributed.Event(peer).wait(timeout=10)
        sys.stderr.write(label)

    def first():
        compute("first", "second")

    def second():
        compute("second", "first")

    cls = type(coiled.function()(task_a))
    session = Session(config=Config({"root": tmp_path}))
    with (
        distributed.LocalCluster(
            n_workers=1, threads_per_worker=2, processes=False, dashboard_address=None
        ) as cluster,
        distributed.Client(cluster) as client,
    ):
        monkeypatch.setattr(cls, "cluster", property(lambda _: cluster))
        monkeypatch.setattr(cls, "client", property(lambda _: client))
        executor = create_coiled_executor(
            session, worker=TaskWorker(capture=CaptureMethod.FD), threads_per_worker=2
        )
        original = sys.stdout, sys.stderr
        try:
            jobs = [
                executor.submit(TaskWithoutPath(name=f.__name__, function=f))
                for f in (first, second)
            ]
            for job, label in zip(jobs, ("first", "second"), strict=True):
                result = job.result(20)
                assert result.exc_info is None
                assert (result.stdout, result.stderr) == (label, label)
            assert original == (sys.stdout, sys.stderr)
        finally:
            executor.shutdown(())
            pytask_unconfigure(session)


def test_coiled_direct_callable(monkeypatch):
    def factory(**_options):
        def wrap(func):
            def submit(data, *, key):
                assert key
                assert isinstance(data, bytes)
                job = Future()
                job.set_result(func(data))
                return job

            return SimpleNamespace(submit=submit, client=Mock())

        return wrap

    monkeypatch.setattr(coiled, "function", factory)
    backend = CoiledBackend(lambda task: task.name, {})
    task = TaskWithoutPath(name="compute", function=task_a)
    backend.initialize()
    assert backend.submit(task, task).result(5) == "compute"
