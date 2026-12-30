from __future__ import annotations

import sys
from concurrent.futures import Future
from textwrap import dedent
from threading import get_ident
from unittest.mock import Mock

import pytest
from _pytask.logging import LiveLogHandler
from distributed import Client
from pytask import Config
from pytask import ExitCode
from pytask import TaskOutcome
from pytask import build
from pytask import cli
from rich.traceback import Trace

from pytask_parallel import ParallelBackend
from pytask_parallel import execute
from pytask_parallel.adapters import _as_future
from pytask_parallel.backends import registry
from pytask_parallel.config import PARALLEL_STATE
from pytask_parallel.execute import PARALLEL_EXECUTOR

OPT_IN = {"execution-engine": True}


@pytest.mark.parametrize("backend", ["threads", ParallelBackend.PROCESSES])
def test_experimental_parallel_build(tmp_path, backend):
    (tmp_path / "task_example.py").write_text(
        dedent("""
        from pathlib import Path

        def task_first(produces=Path("data")):
            produces.write_text("first")

        def task_second(data=Path("data"), produces=Path("result")):
            produces.write_text(data.read_text() + " second")
    """)
    )
    session = build(
        paths=tmp_path, experimental=OPT_IN, n_workers=2, parallel_backend=backend
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "result").read_text() == "first second"
    assert [r.outcome for r in session.execution_reports] == [TaskOutcome.SUCCESS] * 2
    assert PARALLEL_EXECUTOR not in session.config.stash
    config = session.config
    assert isinstance(config, Config)
    state = config.stash[PARALLEL_STATE]
    expected_backend = (
        backend.value if isinstance(backend, ParallelBackend) else backend
    )
    assert state.parallel_backend == expected_backend
    assert state.n_workers == 2
    assert state.experimental is True


@pytest.mark.parametrize("mode", ["dry_run", "explain"])
def test_simulation_does_not_open_pool(tmp_path, mode, monkeypatch):
    (tmp_path / "task_example.py").write_text("def task_example(): pass")
    factory = Mock(side_effect=AssertionError)
    monkeypatch.setattr(type(registry), "get_parallel_backend", factory)
    session = build(
        paths=tmp_path,
        experimental=OPT_IN,
        parallel_backend="threads",
        dry_run=mode == "dry_run",
        explain=mode == "explain",
    )
    assert session.exit_code == ExitCode.OK
    assert session.execution_reports[0].outcome == TaskOutcome.WOULD_BE_EXECUTED
    factory.assert_not_called()


def test_experimental_plugin_name_on_cli(tmp_path, runner):
    (tmp_path / "pyproject.toml").write_text(
        "[tool.pytask.ini_options.experimental]\nexecution-engine = true"
    )
    hooks = tmp_path / "plugin.py"
    hooks.write_text(
        dedent("""
        from concurrent.futures import Future
        from pytask import EXECUTOR_REGISTRY, Capacity, Resources, TaskResult, hookimpl

        @hookimpl
        def pytask_post_parse(config):
            config.stash[EXECUTOR_REGISTRY].register("lab", Lab)

        class Lab:
            def __init__(self, session, *, notify_capacity_changed):
                assert callable(notify_capacity_changed)
                print("lab selected")

            def capacity(self):
                return Capacity(Resources(1), Resources(1))

            def submit(self, task):
                task.execute()
                f = Future()
                f.set_result(TaskResult(carry_over_products=None, warning_reports=[],
                    exc_info=None, stdout="", stderr=""))
                return f

            def shutdown(self, pending): pass
    """)
    )
    (tmp_path / "task_example.py").write_text("def task_example(): pass")
    result = runner.invoke(
        cli,
        [str(tmp_path), "--hook-module", str(hooks), "--parallel-backend", "lab", "-s"],
    )
    assert result.exit_code == ExitCode.OK, result.output
    assert result.output.count("lab selected") == 1


def test_distributed_future_bridge():
    native = Future()
    assert _as_future(native) is native
    distributed = Mock()
    distributed.cancelled.return_value = False
    future = _as_future(distributed)
    assert not future.done()
    distributed.add_done_callback.call_args.args[0](distributed)
    assert future.result() is distributed.result.return_value


def test_distributed_failure():
    distributed = Mock()
    distributed.cancelled.return_value = False
    distributed.result.side_effect = ValueError("lost worker")
    future = _as_future(distributed)
    distributed.add_done_callback.call_args.args[0](distributed)
    with pytest.raises(ValueError, match="lost worker"):
        future.result()


def test_distributed_bridge_with_local_client():
    with Client(
        processes=False, n_workers=1, threads_per_worker=1, dashboard_address=None
    ) as client:
        future = _as_future(client.submit(sum, [1, 2]))
        assert future.result(timeout=15) == 3


@pytest.mark.parametrize("request_raises", [False, True])
def test_failed_cancellation_keeps_remote_result(request_raises):
    source = Mock()
    source.done.return_value = False
    source.cancelled.return_value = False
    future = _as_future(source)
    if request_raises:
        source.cancel.side_effect = RuntimeError("unreachable")
        with pytest.raises(RuntimeError, match="unreachable"):
            future.cancel()
    else:
        source.cancel.return_value = False
        assert not future.cancel()
    source.cancel.assert_called_once_with()
    assert not future.done()
    source.add_done_callback.call_args.args[0](source)
    assert future.result(timeout=5) is source.result.return_value


def test_remote_completion_before_callback_wins():
    source = Mock()
    source.done.return_value = True
    source.cancelled.return_value = False
    future = _as_future(source)
    assert not future.cancel()
    source.cancel.assert_not_called()
    source.add_done_callback.call_args.args[0](source)
    assert future.result(timeout=5) is source.result.return_value


def test_cancel_distributed_job():
    with Client(
        processes=False, n_workers=1, threads_per_worker=1, dashboard_address=None
    ) as client:
        # No worker has this resource, so the task cannot race to completion.
        source = client.submit(sum, [1, 2], resources={"unavailable": 1})
        future = _as_future(source)
        assert future.cancel()
        assert source.cancelled()
        assert future.cancelled()


@pytest.mark.parametrize("backend", ["threads", "asyncio"])
def test_shared_warning_filters(tmp_path, backend):
    keyword = "async " if backend == "asyncio" else ""
    (tmp_path / "task_warning.py").write_text(f"""
from pytask import mark
import warnings

@mark.filterwarnings("always::UserWarning")
{keyword}def task_warn():
    warnings.warn("individual")
""")
    session = build(
        paths=tmp_path, experimental=OPT_IN, parallel_backend=backend, n_workers=2
    )
    if getattr(sys.flags, "context_aware_warnings", False):
        assert session.exit_code == ExitCode.OK
        assert any("individual" in w.message for w in session.warnings)
    else:
        assert session.exit_code == ExitCode.FAILED
        info = session.execution_reports[0].exc_info
        assert info is not None
        assert "context_aware_warnings=1" in str(info[1])


def test_shared_global_filter(tmp_path):
    (tmp_path / "task_warning.py").write_text("""
import warnings

def task_warn():
    warnings.warn("global")
""")
    session = build(
        paths=tmp_path,
        experimental=OPT_IN,
        parallel_backend="threads",
        n_workers=2,
        filterwarnings=["error:global"],
    )
    assert session.exit_code == ExitCode.FAILED
    info = session.execution_reports[0].exc_info
    assert info is not None
    assert info[0] is UserWarning


def test_process_captures_native_output_on_failure(tmp_path):
    (tmp_path / "task_native.py").write_text("""
import os

def task_native():
    os.write(1, b"native")
    os.write(2, b"error")
    raise ValueError("boom")
""")
    session = build(
        paths=tmp_path, experimental=OPT_IN, n_workers=2, parallel_backend="processes"
    )
    assert session.exit_code == ExitCode.FAILED
    info = session.execution_reports[0].exc_info
    assert info is not None
    assert isinstance(info[2], Trace)
    assert session.tasks[0].report_sections == [
        ("call", "stdout", "native"),
        ("call", "stderr", "error"),
    ]


@pytest.mark.parametrize("backend", ["threads", "processes", "asyncio"])
def test_worker_loads_unpicklable_dependency(tmp_path, backend):
    keyword = "async " if backend == "asyncio" else ""
    (tmp_path / "task_load.py").write_text(f"""
from threading import Lock, current_thread
from pytask import PythonNode

class LockNode(PythonNode):
    def load(self, is_product=False):
        print("loading")
        return current_thread().name, Lock()

{keyword}def task_load(resource=LockNode(value=1)):
    name, lock = resource
    assert name != "pytask-asyncio"
    assert lock.acquire(blocking=False)
""")
    session = build(
        paths=tmp_path, experimental=OPT_IN, n_workers=2, parallel_backend=backend
    )
    assert session.exit_code == ExitCode.OK
    assert session.tasks[0].report_sections == [("call", "stdout", "loading\n")]


@pytest.mark.parametrize("backend", ["processes", "threads", "loky"])
def test_worker_bypasses_legacy_submission(tmp_path, monkeypatch, backend):
    legacy = Mock(side_effect=AssertionError("legacy submission"))
    monkeypatch.setattr(execute, "submit_task", legacy)
    (tmp_path / "task_direct.py").write_text("""
def task_direct():
    print("direct")
""")
    session = build(
        paths=tmp_path, experimental=OPT_IN, parallel_backend=backend, n_workers=2
    )
    legacy.assert_not_called()
    assert session.exit_code == ExitCode.OK
    assert session.tasks[0].report_sections == [("call", "stdout", "direct\n")]


def test_process_warning_before_failure(tmp_path):
    (tmp_path / "task_warning.py").write_text("""
import warnings
from pytask import mark

@mark.filterwarnings("always::UserWarning")
def task_warn():
    warnings.warn("individual")
    raise ValueError("boom")
""")
    session = build(
        paths=tmp_path,
        experimental=OPT_IN,
        parallel_backend="processes",
        n_workers=2,
        filterwarnings=["error:individual"],
    )
    assert session.exit_code == ExitCode.FAILED
    info = session.execution_reports[0].exc_info
    assert info is not None
    assert info[0] is ValueError
    assert any(
        "individual" in w.message and w.id_ == session.tasks[0].name
        for w in session.warnings
    )


@pytest.mark.parametrize("backend", ["threads", "asyncio", "processes", "loky"])
def test_worker_diagnostics(tmp_path, backend):
    keyword = "async " if backend == "asyncio" else ""
    (tmp_path / "task_logs.py").write_text(f"""
import logging
from threading import Lock
from decimal import Decimal

{keyword}def task_success():
    logging.debug("filtered by default")
    extra = {{"lock": Lock(), "price": Decimal("1.23")}}
    logging.warning("done %s", "once", extra=extra)

{keyword}def task_failure():
    logging.error("before failure", extra={{"price": Decimal("2.34")}})
    raise ValueError("boom")
""")
    session = build(
        paths=tmp_path,
        experimental=OPT_IN,
        parallel_backend=backend,
        n_workers=2,
        log_file=tmp_path / "tasks.log",
        log_file_format="%(price).2f %(message)s",
    )
    assert session.exit_code == ExitCode.FAILED
    assert len(session.execution_reports) == 2
    for report in session.execution_reports:
        task = report.task
        duration = task.attributes["duration"]
        assert 0 <= duration <= task.attributes["elapsed"]
        logs = [
            text
            for when, kind, text in task.report_sections
            if when == "call" and kind == "log"
        ]
        assert len(logs) == 1
        if "task_success" in task.name:
            assert report.outcome == TaskOutcome.SUCCESS
            assert "done once" in logs[0]
            assert "before failure" not in logs[0]
        else:
            assert report.outcome == TaskOutcome.FAIL
            assert "before failure" in logs[0]
            assert "done once" not in logs[0]
    assert sorted((tmp_path / "tasks.log").read_text().splitlines()) == [
        "1.23 done once",
        "2.34 before failure",
    ]


@pytest.mark.parametrize("backend", ["threads", "asyncio"])
def test_delivery_before_task_completion(tmp_path, backend, monkeypatch):

    coordinator = get_ident()
    seen = []
    observed = tmp_path / "observed"
    output = tmp_path / "tasks.log"

    def emit(self, record):
        seen.append((get_ident(), self.format(record)))
        observed.touch()

    monkeypatch.setattr(LiveLogHandler, "emit", emit)
    keyword = "async " if backend == "asyncio" else ""
    sleep = "await asyncio.sleep" if keyword else "time.sleep"
    (tmp_path / "task_live.py").write_text(f"""
import asyncio
import logging
import time
from pathlib import Path

{keyword}def task_live():
    logging.warning("delivered")
    for _ in range(500):
        if Path({str(observed)!r}).exists():
            break
        {sleep}(0.01)
    assert Path({str(observed)!r}).exists()
    assert Path({str(output)!r}).read_text().splitlines() == ["delivered"]
""")
    session = build(
        paths=tmp_path,
        experimental=OPT_IN,
        parallel_backend=backend,
        n_workers=2,
        log_cli=True,
        log_cli_format="%(message)s",
        log_file=output,
        log_file_format="%(message)s",
    )
    assert session.exit_code == ExitCode.OK
    assert seen == [(coordinator, "delivered")]
    assert output.read_text().splitlines() == ["delivered"]
