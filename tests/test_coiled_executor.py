from __future__ import annotations

from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pytask import ExitCode
from pytask import Session
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import build

from pytask_parallel.adapters import CoiledExecutor
from pytask_parallel.adapters import _task_key
from pytask_parallel.adapters import pytask_unconfigure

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
    session = Session(config={"root": tmp_path})
    executor = CoiledExecutor(session, worker=TaskWorker(), n_workers=workers)
    other = CoiledExecutor(session, worker=TaskWorker())
    assert executor.runner is other.runner
    assert executor.capacity().available.n_workers == slots
    assert executor.capacity().total.n_workers == slots
    executor.shutdown()
    other.shutdown()
    pytask_unconfigure(session)
    factory.assert_not_called()


@pytest.mark.parametrize("workers", [0, -1, True, [1], [4, 2], [-1, 2], [0, 0], "auto"])
def test_invalid(tmp_path, workers):
    with pytest.raises(ValueError, match="n_workers"):
        CoiledExecutor(
            Session(config={"root": tmp_path}), worker=TaskWorker(), n_workers=workers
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
            def submit(payload, worker, key):
                calls.append((options, key))
                job = Future()
                job.set_result(func(payload, worker))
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
region="eu-central-1"
n_workers=[0,100]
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
    assert calls[0][0]["region"] == "eu-central-1"
    assert calls[0][0]["n_workers"] == [0, 100]
    assert calls[0][0] is calls[1][0]
    client.close.assert_called_once()
    cluster.close.assert_called_once()
    assert "_remote_runner" not in session.config


def test_migration(tmp_path, capsys):
    (tmp_path / "task_example.py").write_text("""
import coiled
@coiled.function()
def task_one(): pass
""")
    session = build(paths=tmp_path, experimental={"execution-engine": True})
    assert session.exit_code != ExitCode.OK
    assert "Replace @coiled.function" in capsys.readouterr().out


def test_real_function_with_local_client(tmp_path, monkeypatch):
    cls = type(coiled.function()(task_a))
    session = Session(config={"root": tmp_path})
    with (
        distributed.LocalCluster(
            n_workers=1, threads_per_worker=1, processes=False, dashboard_address=None
        ) as cluster,
        distributed.Client(cluster) as client,
    ):
        monkeypatch.setattr(cls, "cluster", property(lambda _: cluster))
        monkeypatch.setattr(cls, "client", property(lambda _: client))
        executor = CoiledExecutor(session, worker=TaskWorker(), n_workers=[0, 100])
        try:
            task = TaskWithoutPath(name="compute", function=task_a)
            future = executor.submit(task)
            assert executor.capacity().available.n_workers is None
            assert future.result(15).exc_info is None
        finally:
            executor.shutdown()
            pytask_unconfigure(session)


def test_shutdown_never_reopens_a_failed_cluster(tmp_path, monkeypatch):
    session = Session(config={"root": tmp_path})
    cluster = Mock()
    client = Mock()

    class Function:
        failed = False

        @property
        def cluster(self):
            assert not self.failed
            return cluster

        @property
        def client(self):
            return client

        def submit(self, *_args, **_kwargs):
            self.failed = True
            raise ConnectionError

    monkeypatch.setattr(coiled, "function", lambda **_kwargs: lambda _func: Function())
    executor = CoiledExecutor(session, worker=TaskWorker())
    try:
        with pytest.raises(ConnectionError):
            executor.submit(TaskWithoutPath(name="compute", function=task_a)).result(5)
        executor.shutdown()
        executor.shutdown()
        client.close.assert_called_once()
        cluster.close.assert_called_once()
    finally:
        pytask_unconfigure(session)
