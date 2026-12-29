from __future__ import annotations

import asyncio
import subprocess
import sys
from concurrent.futures import CancelledError
from threading import Event
from threading import enumerate as threads
from unittest.mock import Mock

import pytest
from pytask import Config
from pytask import ExitCode
from pytask import PythonNode
from pytask import TaskWithoutPath
from pytask import build
from pytask import cli

from pytask_parallel.asyncio_executor import AsyncioBackend
from pytask_parallel.asyncio_executor import create_asyncio_executor
from pytask_parallel.config import PARALLEL_STATE
from pytask_parallel.event_loop import EventLoopRunner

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
            await asyncio.sleep(0)
            stopped.set()

    executor = create_asyncio_executor(Mock(), n_workers=1)
    assert isinstance(executor.backend, AsyncioBackend)
    assert executor.capacity().total.n_workers == 1
    assert executor.backend.runner.thread is None
    task = Mock(markers=[], function=hold, execute=hold, depends_on={}, produces={})
    future = executor.submit(task)
    try:
        assert started.wait(timeout=10)
        assert executor.capacity().limit.n_workers == 1
    finally:
        future.cancel()
        executor.shutdown(())
    assert stopped.is_set()
    with pytest.raises(CancelledError):
        future.result()
    assert executor.backend.runner.loop is not None
    assert executor.backend.runner.loop.is_closed()
    assert executor.backend.runner.thread is not None
    assert not executor.backend.runner.thread.is_alive()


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
    config = session.config
    assert isinstance(config, Config)
    state = config.stash[PARALLEL_STATE]
    assert state.n_workers == 100
    assert state.parallel_backend == "asyncio"
    assert state.experimental is True
    assert session.config["plugins.parallel.n_workers"] is None
    assert session.config["plugins.parallel.backend"] == "asyncio"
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

    executor = create_asyncio_executor(Mock(), n_workers=1)
    assert isinstance(executor.backend, AsyncioBackend)
    task = Mock(markers=[], function=fail, execute=fail, depends_on={}, produces={})
    try:
        for _ in range(2):
            assert executor.capacity().limit.n_workers == 1
            future = executor.submit(task)
            if error is asyncio.CancelledError:
                with pytest.raises(asyncio.CancelledError):
                    future.result(timeout=5)
                assert not future.cancelled()
            else:
                result = future.result(timeout=5)
                assert result.exc_info is not None
                assert result.exc_info[0] is error
    finally:
        executor.shutdown(())


def test_failure_on_another_route_cancels_coroutine(tmp_path):
    (tmp_path / "task_mix.py").write_text("""
import asyncio
from pathlib import Path
from threading import Event

started = Event()

async def task_download():
    started.set()
    try:
        await asyncio.wait_for(asyncio.Event().wait(), timeout=10)
    finally:
        Path(__file__).with_name("closed").touch()

def task_fail():
    assert started.wait(timeout=5)
    raise RuntimeError("stop the build")
""")
    session = build(
        paths=tmp_path, experimental=OPT, parallel_backend="asyncio", max_failures=1
    )
    assert session.exit_code == ExitCode.FAILED
    assert len(session.execution_reports) == 1
    error = session.execution_reports[0].exc_info
    assert error is not None
    assert str(error[1]) == "stop the build"
    assert (tmp_path / "closed").exists()
    assert not any(t.name == "pytask-asyncio" for t in threads())


def test_coroutine_can_finish_after_cancel_request():
    started = Event()

    async def finish():
        started.set()
        try:
            await asyncio.wait_for(asyncio.Event().wait(), timeout=10)
        except asyncio.CancelledError:
            await asyncio.sleep(0)

    executor = create_asyncio_executor(Mock(), n_workers=1)
    assert isinstance(executor.backend, AsyncioBackend)
    task = Mock(markers=[], function=finish, execute=finish, depends_on={}, produces={})
    future = executor.submit(task)
    try:
        assert started.wait(timeout=5)
        future.cancel()
        assert future.result(timeout=5).exc_info is None
        assert not future.cancelled()
    finally:
        executor.shutdown(())


@pytest.mark.parametrize("fail", [False, True])
def test_cancel_during_product_write_preserves_outcome(fail):
    started = Event()
    release = Event()

    async def compute():
        return 42

    class BlockingProduct(PythonNode):
        def save(self, value):
            started.set()
            assert release.wait(timeout=10)
            if fail:
                msg = "write failed"
                raise OSError(msg)
            super().save(value)

    output = BlockingProduct()
    executor = create_asyncio_executor(Mock(), n_workers=1)
    assert isinstance(executor.backend, AsyncioBackend)
    task = TaskWithoutPath(
        name="compute", function=compute, produces={"return": output}
    )
    future = executor.submit(task)
    try:
        assert started.wait(timeout=5)
        future.cancel()
        # Process the cancellation request while the writer is still blocked.
        assert executor.backend.runner.loop is not None
        executor.backend.runner.loop.call_soon_threadsafe(release.set)
        result = future.result(timeout=5)
        if fail:
            assert result.exc_info is not None
            assert isinstance(result.exc_info[1], OSError)
            assert str(result.exc_info[1]) == "write failed"
        else:
            assert result.exc_info is None
            assert output.load() == 42
    finally:
        release.set()
        executor.shutdown(())


def test_import_and_product_errors_in_fresh_process():
    # Bound the test even if a broken event loop leaves a future unresolved.
    # Import the executor first to exercise plugin discovery in this order.
    subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from pytask_parallel.asyncio_executor import create_asyncio_executor\n"
                "from tests.test_asyncio_executor import _check_product_error\n"
                "_check_product_error(SystemExit)\n"
                "_check_product_error(KeyboardInterrupt)"
            ),
        ],
        check=True,
        timeout=30,
    )


def _check_product_error(error):
    class BrokenProduct(PythonNode):
        def save(self, value):
            assert value == 42
            raise error

    async def compute():
        return 42

    executor = create_asyncio_executor(Mock(), n_workers=1)
    assert isinstance(executor.backend, AsyncioBackend)
    broken = TaskWithoutPath(
        name="broken", function=compute, produces={"return": BrokenProduct()}
    )
    output = PythonNode()
    good = TaskWithoutPath(name="good", function=compute, produces={"return": output})
    try:
        result = executor.submit(broken).result(timeout=5)
        assert result.exc_info is not None
        assert result.exc_info[0] is error
        assert executor.submit(good).result(timeout=5).exc_info is None
        assert output.load() == 42
    finally:
        executor.shutdown(())
    assert executor.backend.runner.thread is not None
    assert not executor.backend.runner.thread.is_alive()


def test_output_isolated_across_routes(tmp_path):
    (tmp_path / "task_mix.py").write_text("""
import asyncio
import sys
from threading import Barrier

barrier = Barrier(3, timeout=10)

async def task_a():
    print("first")
    await asyncio.to_thread(barrier.wait)
    print("error", file=sys.stderr)
    raise ValueError

async def task_b():
    print("second")
    await asyncio.to_thread(barrier.wait)

def task_c():
    print("thread")
    barrier.wait()
""")
    session = build(
        paths=tmp_path, experimental=OPT, parallel_backend="asyncio", n_workers=2
    )
    assert session.exit_code == ExitCode.FAILED
    sections = {
        task.name.split("::")[-1]: task.report_sections for task in session.tasks
    }
    assert sections == {
        "task_a": [("call", "stdout", "first\n"), ("call", "stderr", "error\n")],
        "task_b": [("call", "stdout", "second\n")],
        "task_c": [("call", "stdout", "thread\n")],
    }


def test_cancel_waits_for_loading():
    started = Event()
    release = Event()
    processed = Event()

    def load(*, is_product):
        assert not is_product
        started.set()
        assert release.wait(timeout=10)

    async def hold(value):
        raise AssertionError(value)

    executor = create_asyncio_executor(Mock(), n_workers=1)
    assert isinstance(executor.backend, AsyncioBackend)
    task = Mock(
        markers=[],
        function=hold,
        execute=hold,
        depends_on={"value": Mock(load=load)},
        produces={},
    )
    future = executor.submit(task)
    try:
        assert started.wait(timeout=5)
        future.cancel()
        assert executor.backend.runner.loop is not None
        executor.backend.runner.loop.call_soon_threadsafe(processed.set)
        assert processed.wait(timeout=5)
        assert not future.done()
    finally:
        release.set()
        executor.shutdown(())
    assert future.cancelled()


def test_runner_lifetime():
    runner = EventLoopRunner("test-runner")
    assert runner.loop is None
    finished = Event()

    async def work():
        await asyncio.to_thread(finished.set)
        return Mock()

    first = runner.submit(work())
    thread = runner.thread
    second = runner.submit(work())
    runner.shutdown()
    runner.shutdown()
    assert first.done()
    assert second.done()
    assert finished.is_set()
    assert thread is runner.thread
    assert thread is not None
    assert not thread.is_alive()
    with pytest.raises(RuntimeError, match="closed"):
        runner.submit(work())


def test_runner_retries_after_thread_start_failure(monkeypatch):
    runner = EventLoopRunner("test-retry")
    loop = asyncio.new_event_loop()
    coro = asyncio.sleep(0, result=Mock())
    with monkeypatch.context() as patch:
        patch.setattr(asyncio, "new_event_loop", lambda: loop)
        patch.setattr("threading.Thread.start", Mock(side_effect=RuntimeError("start")))
        with pytest.raises(RuntimeError, match="start"):
            runner.submit(coro)
    assert loop.is_closed()
    assert coro.cr_frame is None
    assert runner.loop is None
    assert runner.thread is None

    result = Mock()
    try:
        future = runner.submit(asyncio.sleep(0, result=result))
        assert future.result(timeout=5) is result
    finally:
        runner.shutdown()
