from __future__ import annotations

import json
import os
import subprocess
import sys
from importlib import import_module
from pathlib import Path
from typing import Any

import cloudpickle
import pytest
from pytask import CaptureMethod
from pytask import PathNode
from pytask import Task
from pytask import TaskResult
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import Traceback
from rich.traceback import Trace

from pytask_parallel.tracebacks import _source_path
from pytask_parallel.transports import InlineTransport
from pytask_parallel.transports import stage_task
from pytask_parallel.workers import bootstrap as bootstrap_module
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.bootstrap import initialize_worker
from pytask_parallel.workers.bootstrap import plan_launch
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.invocation import remap_trace
from pytask_parallel.workers.pickling import dump_task
from pytask_parallel.workers.process import publish_result
from pytask_parallel.workers.process import run
from pytask_parallel.workers.serialization import serialize_argument
from pytask_parallel.workers.serialization import write_invocation


def test_process_runs_with_bootstrap_source_paths(tmp_path):
    original = tmp_path / "original"
    original.mkdir()
    (original / "helper.py").write_text("VALUE = 'live'\n", encoding="utf-8")
    (original / "task_demo.py").write_text("", encoding="utf-8")
    source = tmp_path / "snapshot"
    source.mkdir()
    (source / "helper.py").write_text("VALUE = 'snapshot'\n", encoding="utf-8")

    def task_demo():
        helper = import_module("helper")

        Path("out.txt").write_text(helper.VALUE, encoding="utf-8")

    task = Task(
        base_name="task_demo",
        path=original / "task_demo.py",
        function=task_demo,
    )
    directory = tmp_path / "job"
    directory.mkdir()
    module = "pytask_parallel.workers.process"
    bootstrap = WorkerBootstrap(
        "test", (str(source),), {str(original): str(source)}, str(original)
    )
    write_invocation(directory, bootstrap, TaskWorker(), task)
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-m", module, str(directory)],
        cwd=original,
        env={**os.environ, "PYTHONPATH": str(source)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert (original / "out.txt").read_text(encoding="utf-8") == "snapshot"
    with (directory / "result").open("rb") as stream:
        task_result = cloudpickle.load(stream)
    assert isinstance(task_result, TaskResult)
    assert task_result.exc_info is None


@pytest.fixture
def owned_worker(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap_module, "_active", None)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setenv("PYTASK_SOURCE_MAP", "stale")
    monkeypatch.chdir(tmp_path)
    source = tmp_path / "snapshot"
    source.mkdir()
    return WorkerBootstrap(
        "test", (str(source),), {str(tmp_path): str(source)}, str(tmp_path)
    )


def test_worker_initializes_once_and_rejects_runtime_switch(owned_worker, tmp_path):
    bootstrap = owned_worker
    invocation = WorkerInvocation(TaskWorker(), bootstrap.runtime_id)
    with pytest.raises(RuntimeError, match="runtime mismatch"):
        invocation(b"invalid")
    initialize_worker(bootstrap)
    bootstrap.write(tmp_path)
    initialize_worker(WorkerBootstrap.read(tmp_path))
    assert sys.path[0] == str(tmp_path / "snapshot")
    assert sys.path.count(sys.path[0]) == 1
    assert json.loads(os.environ["PYTASK_SOURCE_MAP"]) == bootstrap.source_map
    other = WorkerBootstrap("test", (), {}, str(tmp_path))
    with pytest.raises(RuntimeError, match="runtime mismatch"):
        initialize_worker(other)
    with pytest.raises(RuntimeError, match="runtime mismatch"):
        WorkerInvocation(TaskWorker(), other.runtime_id)(b"invalid")
    assert sys.path[0] == str(tmp_path / "snapshot")


def test_worker_initialization_removes_live_roots_and_cwd_entries(
    tmp_path, monkeypatch
):
    live = tmp_path / "project"
    live.mkdir()
    (live / "src").mkdir()
    snapshot = live / ".pytask" / "store" / "sources" / "digest" / "tree"
    snapshot.mkdir(parents=True)
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    (snapshot / "src").mkdir()
    bootstrap = WorkerBootstrap(
        "test",
        (str(snapshot), str(snapshot / "src")),
        {str(live): str(snapshot)},
        str(live),
    )
    monkeypatch.setattr(bootstrap_module, "_active", None)
    monkeypatch.setattr(
        sys,
        "path",
        ["", str(live), str(live / "src"), str(snapshot), str(runtime), "."],
    )
    monkeypatch.chdir(live)
    initialize_worker(bootstrap)
    assert sys.path == [str(snapshot), str(snapshot / "src"), str(runtime)]
    assert str(live) not in sys.path
    assert str(live / "src") not in sys.path
    assert "" not in sys.path
    assert "." not in sys.path


def test_repeat_invocation_keeps_worker_policy_and_isolates_results(owned_worker):
    initialize_worker(owned_worker)
    invoke = WorkerInvocation(
        TaskWorker(capture=CaptureMethod.SYS), owned_worker.runtime_id
    )
    for label in ("one", "two"):

        def emit(value=label):
            sys.stdout.write(value)

        task = TaskWithoutPath(name=label, function=emit)
        result = invoke(serialize_argument(task))
        assert isinstance(result, TaskResult)
        assert result.exc_info is None
        assert result.stdout == label


@pytest.mark.parametrize("staged", [False, True])
def test_worker_invocation_direct_and_staged(owned_worker, tmp_path, staged):
    initialize_worker(owned_worker)
    worker = TaskWorker()
    invocation = cloudpickle.loads(
        cloudpickle.dumps(WorkerInvocation(worker, owned_worker.runtime_id))
    )
    output = tmp_path / "output.txt"
    source = tmp_path / "input.txt"
    source.write_text("input", encoding="utf-8")

    def compute(inputs, produces):
        produces.write_text(
            inputs.read_text(encoding="utf-8").upper(), encoding="utf-8"
        )

    task = TaskWithoutPath(
        name="compute",
        function=compute,
        depends_on={"inputs": PathNode(path=source)},
        produces={"produces": PathNode(path=output)},
    )
    if staged:
        payload, restoration = stage_task(task, tmp_path, InlineTransport())

        def run_once():
            return restoration.restore(invocation(payload))

    else:

        def run_once():
            return invocation(serialize_argument(task))

    for expected in ("INPUT", "INPUT"):
        result = run_once()
        assert result.exc_info is None
        assert output.read_text(encoding="utf-8") == expected
        output.unlink()
    mismatch = WorkerInvocation(worker, "wrong-runtime")
    with pytest.raises(RuntimeError, match="runtime mismatch"):
        mismatch(b"invalid")


def test_partial_result_is_never_published(tmp_path, monkeypatch):
    def interrupted_dump(_result, stream):
        stream.write(b"partial")
        raise InterruptedError

    monkeypatch.setattr(cloudpickle, "dump", interrupted_dump)
    with pytest.raises(InterruptedError):
        publish_result(tmp_path, object())
    assert not (tmp_path / "result").exists()
    assert not list(tmp_path.glob(".result.*.tmp"))


def test_unknown_version_fails_before_reading_input(tmp_path):
    (tmp_path / "bootstrap.json").write_text('{"version": 999}', encoding="utf-8")
    with pytest.raises(ValueError, match="bootstrap version"):
        run(tmp_path)


def test_process_bootstraps_before_unpickling(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    (source / "snapshot_only.py").write_text(
        "from pathlib import Path\ndef compute():\n    Path('out').write_text('ok')\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(source))
    task = TaskWithoutPath(
        name="compute", function=import_module("snapshot_only").compute
    )
    launch = plan_launch(None, tmp_path, {})
    write_invocation(tmp_path, launch.bootstrap, TaskWorker(), task)
    command = launch.process_command
    result = subprocess.run(  # noqa: S603
        [*command, str(tmp_path)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "PYTHONPATH": ""},
    )
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "out").read_text(encoding="utf-8") == "ok"
    assert (tmp_path / "result").is_file()
    assert not list(tmp_path.glob(".result.*.tmp"))
    if os.name == "posix":
        for name in ("bootstrap.json", "input", "result"):
            assert (tmp_path / name).stat().st_mode & 0o077 == 0


@pytest.mark.parametrize("staged", [False, True])
def test_invocation_remaps_before_serializing_failure(owned_worker, tmp_path, staged):
    initialize_worker(owned_worker)
    filename = tmp_path / "task_failure.py"
    ns: dict[str, Any] = {}
    exec(  # noqa: S102
        compile("def fail():\n    raise ValueError('failure')", str(filename), "exec"),
        ns,
    )
    task = TaskWithoutPath(name="fail", function=ns["fail"])
    invoke = WorkerInvocation(TaskWorker(), owned_worker.runtime_id)
    if staged:
        payload, restoration = stage_task(task, tmp_path, InlineTransport())
        assert serialize_argument(payload) is payload
        result = restoration.restore(invoke(payload))
    else:
        result = invoke(serialize_argument(task))
    assert isinstance(result, TaskResult)
    assert result.exc_info is not None
    trace = result.exc_info[2]
    assert isinstance(trace, Trace)
    filenames = [frame.filename for stack in trace.stacks for frame in stack.frames]
    assert str(tmp_path / "snapshot" / filename.name) in filenames
    assert str(filename) not in filenames


def test_staged_process_restores_outputs_and_capture(owned_worker, tmp_path):
    def compute(produces):
        sys.stdout.write("captured")
        produces.write_text("product", encoding="utf-8")

    output = tmp_path / "out.txt"
    task = TaskWithoutPath(
        name="write", function=compute, produces={"produces": PathNode(path=output)}
    )
    payload, restoration = stage_task(task, tmp_path, InlineTransport())
    write_invocation(
        tmp_path, owned_worker, TaskWorker(capture=CaptureMethod.SYS), payload
    )
    run(tmp_path)
    assert not output.exists()
    result = restoration.restore(cloudpickle.loads((tmp_path / "result").read_bytes()))
    assert result.exc_info is None
    assert result.stdout == "captured"
    assert output.read_text(encoding="utf-8") == "product"


def test_worker_remaps_traceback_source_to_snapshot(tmp_path):
    source = tmp_path / ".pytask" / "store" / "snapshot"
    source.mkdir(parents=True)
    original = tmp_path
    task_file = original / "task_demo.py"
    source_file = source / "task_demo.py"
    code = "def task_demo():\n    1 / 0\n"
    task_file.write_text(code, encoding="utf-8")
    source_file.write_text(code, encoding="utf-8")
    namespace: dict[str, Any] = {}
    exec(compile(code, str(task_file), "exec"), namespace)  # noqa: S102
    task_demo = namespace["task_demo"]
    assert callable(task_demo)
    with pytest.raises(ZeroDivisionError) as exc_info:
        task_demo()
    error = exc_info.value
    trace = Traceback((type(error), error, error.__traceback__)).extract()
    assert trace is not None
    remap_trace(trace, {str(original): str(source)})
    remap_trace(trace, {str(original): str(source)})
    filenames = [frame.filename for stack in trace.stacks for frame in stack.frames]
    assert str(source_file) in filenames
    assert str(task_file) not in filenames


def test_traceback_source_path_uses_map(tmp_path, monkeypatch):
    source = tmp_path / "snapshot"
    source.mkdir()
    original = tmp_path
    monkeypatch.setenv("PYTASK_SOURCE_MAP", json.dumps({str(original): str(source)}))
    assert _source_path(str(original / "task.py")) == source / "task.py"
    assert _source_path(str(source / "task.py")) == source / "task.py"
    assert _source_path("/other/file.py") == Path("/other/file.py")


def test_traceback_source_path_without_map(monkeypatch):
    monkeypatch.delenv("PYTASK_SOURCE_MAP", raising=False)
    assert _source_path("/other/file.py") == Path("/other/file.py")


def test_traceback_source_path_ignores_invalid_map(monkeypatch):
    monkeypatch.setenv("PYTASK_SOURCE_MAP", "not-json")
    assert _source_path("/other/file.py") == Path("/other/file.py")


def test_task_pickling_preserves_nested_code_and_leaves_cloudpickle_alone():
    def outer():
        def inner():
            return 1

        return inner

    original = cloudpickle.dumps(outer)
    restored = cloudpickle.loads(dump_task(outer))
    assert restored.__code__.co_filename == outer.__code__.co_filename
    assert restored().__code__.co_filename == outer().__code__.co_filename
    assert cloudpickle.dumps(outer) == original


def test_worker_preserves_store_dependencies_under_live_src(tmp_path, monkeypatch):
    live = tmp_path / "project"
    store = live / "src" / ".store"
    snapshot = store / "sources" / "digest" / "tree"
    snapshot.mkdir(parents=True)
    dep_dir = store / "builds" / "env" / "deps"
    dep_dir.mkdir(parents=True)
    bootstrap = WorkerBootstrap(
        "test",
        (str(snapshot), str(live / "src")),
        {str(live): str(snapshot)},
        str(live),
    )
    monkeypatch.setattr(bootstrap_module, "_active", None)
    monkeypatch.setattr(
        sys,
        "path",
        [str(live / "src"), str(dep_dir), str(snapshot)],
    )
    monkeypatch.chdir(live)
    initialize_worker(bootstrap)
    assert str(dep_dir) in sys.path
    assert str(live / "src") not in sys.path
    assert sys.path[0] == str(snapshot)
