from __future__ import annotations

import asyncio
from concurrent.futures import CancelledError
from threading import Event
from threading import enumerate as threads
from unittest.mock import Mock

import pytest
from pytask import ExitCode
from pytask import build
from pytask import cli

from pytask_parallel.asyncio_executor import AsyncioExecutor

OPT = {"execution-engine": True}


def test_asyncio_shorthand_overlaps_async_and_sync_tasks(tmp_path, runner):
    (tmp_path / "pyproject.toml").write_text("""
[tool.pytask.ini_options.experimental]
execution-engine = true
""")
    (tmp_path / "task_mix.py").write_text("""
import asyncio
from threading import Barrier, current_thread, main_thread

barrier = Barrier(3, timeout=10)

async def task_a():
    await asyncio.to_thread(barrier.wait)

async def task_b():
    await asyncio.to_thread(barrier.wait)

def task_c():
    assert current_thread() is not main_thread()
    barrier.wait()
""")
    result = runner.invoke(
        cli, [str(tmp_path), "--parallel-backend", "asyncio", "-n", "2"]
    )
    assert result.exit_code == ExitCode.OK, result.output
    assert not any(t.name == "pytask-asyncio" for t in threads())


def test_named_asyncio_products(tmp_path):
    (tmp_path / "task_routes.py").write_text("""
from pathlib import Path
from typing import Annotated
from pytask import task, PickleNode
import threading

async def task_create() -> Annotated[int, PickleNode(path=Path("v.pkl"))]:
    assert threading.current_thread().name == "pytask-asyncio"
    return 42

@task(executor="local")
async def task_check(v=PickleNode(path=Path("v.pkl"))):
    assert threading.current_thread().name != "pytask-asyncio"
    assert v == 42
""")
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="local",
        default_async_executor="downloads",
        executors={
            "local": {"type": "threads", "n_workers": 1},
            "downloads": {"type": "asyncio", "n_workers": "auto"},
        },
    )
    assert session.exit_code == ExitCode.OK


def test_reject_sync_at_submission(tmp_path):
    (tmp_path / "task_bad.py").write_text("""
from pytask import task
@task(executor="downloads")
def task_bad(): raise AssertionError
""")
    session = build(
        paths=tmp_path, experimental=OPT, executors={"downloads": {"type": "asyncio"}}
    )
    assert session.exit_code == ExitCode.FAILED
    error = session.execution_reports[0].exc_info
    assert error is not None
    assert "synchronous" in str(error[1])
    assert not any(t.name == "pytask-asyncio" for t in threads())


def test_cancellation_and_capacity():
    started = Event()
    stopped = Event()

    async def hold():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    executor = AsyncioExecutor(Mock(), n_workers=1)
    assert executor.capacity().total.n_workers == 1
    assert executor.thread is None
    task = Mock(function=hold, execute=hold, depends_on={}, produces={})
    try:
        future = executor.submit(task)
        assert started.wait(timeout=10)
        assert executor.capacity().available.n_workers == 0
    finally:
        executor.shutdown(cancel=True)
    assert stopped.is_set()
    with pytest.raises(CancelledError):
        future.result()
    assert executor.loop is not None
    assert executor.loop.is_closed()
    assert executor.thread is not None
    assert not executor.thread.is_alive()


def test_asyncio_failure_does_not_stop_independent_work(tmp_path):
    (tmp_path / "task_fail.py").write_text("""
import asyncio
from pathlib import Path

async def task_bad():
    await asyncio.sleep(0)
    raise RuntimeError("failed in coroutine")

async def task_good(produces=Path("result")):
    await asyncio.sleep(0)
    produces.write_text("done")
""")
    session = build(paths=tmp_path, experimental=OPT, parallel_backend="asyncio")
    assert session.exit_code == ExitCode.FAILED
    assert session.config["n_workers"] == 100
    assert (tmp_path / "result").read_text() == "done"
    assert len(session.execution_reports) == 2
    assert not any(t.name == "pytask-asyncio" for t in threads())


@pytest.mark.parametrize(
    "error", [asyncio.CancelledError, SystemExit, KeyboardInterrupt]
)
def test_task_cannot_stop_shared_loop(error):
    async def fail():
        await asyncio.sleep(0)
        raise error

    executor = AsyncioExecutor(Mock(), n_workers=1)
    task = Mock(function=fail, execute=fail, depends_on={}, produces={})
    try:
        for _ in range(2):
            assert executor.capacity().available.n_workers == 1
            result = executor.submit(task).result(timeout=5)
            assert result.exc_info is not None
            assert result.exc_info[0] is error
    finally:
        executor.shutdown(cancel=True)
