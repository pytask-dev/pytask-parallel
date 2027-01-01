from __future__ import annotations

import os
from typing import Any
from unittest.mock import Mock

import pytest
from distributed import Client
from distributed import LocalCluster
from pytask import ExitCode
from pytask import Session
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import build

from pytask_parallel.adapters import DaskBackend
from pytask_parallel.adapters import create_dask_executor
from pytask_parallel.adapters import pytask_unconfigure
from pytask_parallel.config import _normalize_instances

OPT = {"execution-engine": True}


@pytest.fixture
def cluster():
    with LocalCluster(
        n_workers=1, processes=False, threads_per_worker=2, dashboard_address=None
    ) as cluster:
        yield cluster


def noop():
    pass


@pytest.mark.parametrize("route", ["address", "current", "instance", "direct"])
def test_external(tmp_path, cluster, route):
    session = Session(config={"root": tmp_path})
    with Client(cluster, set_as_default=False) as client:
        with client.as_current():
            options: dict[str, Any] = (
                {"address": cluster.scheduler_address}
                if route == "address"
                else {"client": "current" if route == "current" else client}
            )
            if route == "direct":
                options["transport"] = "direct"
            executor = create_dask_executor(
                session, worker=TaskWorker(exclusive_process=False), **options
            )
        assert (executor.backend.transport is None) == (route == "direct")
        assert isinstance(executor.backend.worker_backend, DaskBackend)
        assert executor.capacity().limit.n_workers is None
        try:
            result = executor.submit(
                TaskWithoutPath(name="compute", function=noop)
            ).result(15)
            assert result.exc_info is None
        finally:
            executor.shutdown(())
            pytask_unconfigure(session)
        if route == "address":
            assert executor.backend.worker_backend.client.status == "closed"
        else:
            assert executor.backend.worker_backend.client is client
        assert client.submit(int, 42).result() == 42


@pytest.mark.parametrize("staged", [False, True])
@pytest.mark.parametrize("subdir", ["", "nested"])
def test_local_cluster(tmp_path, staged, subdir):
    nested = tmp_path / subdir
    nested.mkdir(exist_ok=True)
    (nested / "task_module.py").write_text("""
from pathlib import Path
def task_compute(produces=Path("result")):
    produces.write_text("local")
""")
    if staged:
        session = build(
            paths=tmp_path,
            experimental=OPT,
            default_executor="default",
            executors={
                "default": {"type": "dask", "n_workers": 1, "transport": "files"}
            },
            transports={"files": {"type": "inline"}},
        )
    else:
        session = build(
            paths=tmp_path, experimental=OPT, parallel_backend="dask", n_workers=1
        )
    assert session.exit_code == ExitCode.OK
    assert (nested / "result").read_text() == "local"
    assert "_remote_runner" not in session.config


def test_no_implicit_discovery(tmp_path, cluster):
    session = Session(config={"root": tmp_path})
    with Client(cluster) as existing:
        executor = create_dask_executor(session, worker=TaskWorker(), n_workers=1)
        assert executor.backend.transport is None
        assert isinstance(executor.backend.worker_backend, DaskBackend)
        assert executor.backend.worker_backend.client is None
        executor.shutdown(())
        assert Client.current() is existing


def test_missing_current(tmp_path, monkeypatch):
    monkeypatch.setattr(Client, "current", Mock(side_effect=ValueError))
    with pytest.raises(ValueError, match="No current"):
        create_dask_executor(
            Session(config={"root": tmp_path}), worker=TaskWorker(), client="current"
        )


@pytest.mark.parametrize(
    "options",
    [{"client": "other"}, {"address": "a", "client": "current"}, {"address": ""}],
)
def test_bad_options(tmp_path, options):
    with pytest.raises((ValueError, TypeError), match="Dask"):
        create_dask_executor(
            Session(config={"root": tmp_path}), worker=TaskWorker(), **options
        )


def test_build_with_client(tmp_path, cluster):
    (tmp_path / "task_module.py").write_text("""
from pathlib import Path
from pytask import task
@task(executor="compute")
def task_compute(produces=Path("result")):
    produces.write_text("staged")
""")
    with Client(cluster, set_as_default=False) as client:
        session = build(
            paths=tmp_path,
            experimental=OPT,
            executors={"compute": {"type": "dask", "client": client}},
        )
        assert session.exit_code == ExitCode.OK
        assert (tmp_path / "result").read_text() == "staged"
        assert client.status == "running"


@pytest.mark.parametrize(
    "destination", [{"client": "current"}, {"address": "tcp://scheduler:8786"}]
)
@pytest.mark.parametrize("workers", [2, "auto"])
def test_external_rejects_worker_count(destination, workers):
    spec = {"type": "dask", "n_workers": workers, **destination}
    with pytest.raises(ValueError, match="Remove n_workers"):
        _normalize_instances({"compute": spec})


def test_cancel_direct_without_workers(tmp_path):
    with (
        LocalCluster(n_workers=0, processes=False, dashboard_address=None) as empty,
        Client(empty, set_as_default=False) as client,
    ):
        session = Session(config={"root": tmp_path})
        with pytest.raises(ValueError, match="Remove n_workers"):
            create_dask_executor(
                session, worker=TaskWorker(), client=client, n_workers=1
            )
        executor = create_dask_executor(
            session,
            worker=TaskWorker(),
            client=client,
            transport="direct",
        )
        future = executor.submit(TaskWithoutPath(name="compute", function=noop))
        assert executor.capacity().limit.n_workers is None
        future.cancel()
        executor.shutdown(())
        pytask_unconfigure(session)
        assert future.cancelled()
        assert executor.capacity().limit.n_workers is None
        assert client.status == "running"


def test_cleanup_after_client_failure(tmp_path, monkeypatch):
    cluster = Mock()
    monkeypatch.setattr("distributed.LocalCluster", Mock(return_value=cluster))
    monkeypatch.setattr("distributed.Client", Mock(side_effect=ConnectionError))
    session = Session(config={"root": tmp_path})
    executor = create_dask_executor(session, worker=TaskWorker(), n_workers=1)
    try:
        with pytest.raises(ConnectionError):
            executor.submit(TaskWithoutPath(name="compute", function=noop)).result(10)
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    cluster.close.assert_called_once()


def test_direct_backend_receives_task_for_bound_callable(cluster):
    suffix = " result"

    def compute(task):
        return task.name + suffix

    with Client(cluster, set_as_default=False) as client:
        backend = DaskBackend(compute, client=client, address=None, n_workers=None)
        task = TaskWithoutPath(name="compute", function=noop)
        backend.initialize()
        assert backend.submit(task, task).result(10) == "compute result"
        backend.shutdown()


def test_normalize_local_named_dask_worker_counts():
    normalized = _normalize_instances(
        {
            "auto_count": {"type": "dask", "n_workers": "auto"},
            "default_count": {"type": "dask"},
            "explicit": {"type": "dask", "n_workers": 3},
        }
    )
    auto_count = max((os.cpu_count() or 1) - 1, 1)
    assert normalized["auto_count"]["n_workers"] == auto_count
    assert normalized["default_count"]["n_workers"] == auto_count
    assert normalized["explicit"]["n_workers"] == 3


def test_normalize_nested_dask_ssh_config():
    nested = {
        "compute": {
            "type": "dask",
            "deployment": {
                "type": "ssh",
                "hosts": ["sched", "worker"],
                "connect_options": {"username": "u"},
                "worker_options": {"nthreads": 1},
            },
            "n_workers": 2,
            "environment": "project",
            "transport": "inline",
        }
    }
    normalized = _normalize_instances(nested)
    spec = normalized["compute"]
    assert spec["deployment"] == {
        "type": "ssh",
        "hosts": ["sched", "worker"],
        "connect_options": {"username": "u"},
        "worker_options": {"nthreads": 1},
    }
    assert spec["n_workers"] == 2
    assert spec["environment"] == "project"
    assert spec["transport"] == "inline"
    assert spec["type"] == "dask"

    for invalid in (
        {"type": "dask", "deployment": {"type": "ssh", "hosts": [], "bogus": 1}},
        {"type": "dask", "deployment": {"type": "cloud", "hosts": ["a"]}},
        {"type": "dask", "deployment": {"type": "ssh"}, "client": "current"},
        {"type": "dask", "deployment": {"type": "ssh"}},
    ):
        with pytest.raises((ValueError, TypeError)):
            _normalize_instances({"compute": invalid})


def test_create_dask_executor_rejects_invalid_nested_deployment(tmp_path):
    session = Session(config={"root": tmp_path})
    with pytest.raises(ValueError, match="Unknown Dask deployment"):
        create_dask_executor(
            session,
            worker=TaskWorker(),
            deployment={"type": "cloud", "hosts": ["sched", "worker"]},
        )
    with pytest.raises(ValueError, match="cannot be combined"):
        create_dask_executor(
            session,
            worker=TaskWorker(),
            deployment={"type": "ssh", "hosts": ["sched", "worker"]},
            client=object(),
        )
    with pytest.raises(ValueError, match="Unknown Dask SSH deployment"):
        create_dask_executor(
            session,
            worker=TaskWorker(),
            deployment={
                "type": "ssh",
                "hosts": ["sched", "worker"],
                "unexpected": 1,
            },
        )
    with pytest.raises(ValueError, match="requires hosts"):
        create_dask_executor(
            session,
            worker=TaskWorker(),
            deployment={"type": "ssh", "hosts": []},
        )
