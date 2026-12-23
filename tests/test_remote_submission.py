from __future__ import annotations

import asyncio
import weakref
from concurrent.futures import CancelledError
from concurrent.futures import Future
from pathlib import Path
from threading import Event

import pytest
from pytask import PathNode
from pytask import PythonNode
from pytask import TaskWithoutPath
from pytask import TaskWorker

from pytask_parallel.event_loop import EventLoopRunner
from pytask_parallel.remote import StagingExecutor
from pytask_parallel.transport import InlineTransport
from pytask_parallel.transport import run_remote_task


@pytest.fixture
def runner():
    loop = EventLoopRunner("remote")
    yield loop
    loop.shutdown()


def make_task(root):
    def compute(source, produces):
        produces.write_bytes(source.read_bytes())

    return TaskWithoutPath(
        name="compute",
        function=compute,
        depends_on={"source": PathNode(path=root / "input")},
        produces={"produces": PathNode(path=root / "output")},
    )


def execute(payload, worker):
    job = Future()
    job.set_result(run_remote_task(payload, worker))
    return job


def backend(runner, root, submit=execute, limit=1):
    class FakeBackend:
        def submit(self, task, argument):  # noqa: ARG002
            return submit(argument, TaskWorker())

        def shutdown(self):
            pass

    return StagingExecutor(FakeBackend(), limit, runner, root, InlineTransport())


def request_cancel(runner, future):
    future.cancel()
    # Let the loop deliver cancellation before releasing the blocked operation.
    delivered = Event()
    runner.loop.call_soon_threadsafe(runner.loop.call_soon, delivered.set)
    assert delivered.wait(5)


@pytest.mark.parametrize("phase", ["stage", "restore"])
def test_blocked_io(tmp_path, runner, monkeypatch, phase):
    started, release = Event(), Event()
    source = tmp_path / "input"
    source.write_bytes(b"input")
    output = tmp_path / "output"
    original = (
        InlineTransport.stage if phase == "stage" else InlineTransport.materialize
    )

    def blocked(self, *args):
        if args[-1] == (source if phase == "stage" else output):
            started.set()
            assert release.wait(10)
        return original(self, *args)

    monkeypatch.setattr(
        InlineTransport, "stage" if phase == "stage" else "materialize", blocked
    )
    submitted = Event()

    def submit(payload, worker):
        submitted.set()
        return execute(payload, worker)

    executor = backend(runner, tmp_path, submit)
    future = executor.submit(make_task(tmp_path))
    try:
        assert started.wait(5)
        request_cancel(runner, future)
        assert not future.done()
        assert executor.capacity().available.n_workers == 0
        other = backend(runner, tmp_path)
        task = TaskWithoutPath(name="other", function=lambda: None)
        assert other.submit(task).result(5).exc_info is None
        other.shutdown()
        with pytest.raises(RuntimeError, match="closed"):
            other.submit(task)
    finally:
        release.set()
    if phase == "stage":
        with pytest.raises(CancelledError):
            future.result(5)
        assert not submitted.is_set()
    else:
        assert future.result(5).exc_info is None
        assert output.read_bytes() == b"input"
    assert executor.capacity().available.n_workers == 1
    executor.shutdown()


@pytest.mark.parametrize("state", ["queued", "running", "cancel_error"])
@pytest.mark.parametrize("during_submit", [False, True])
def test_cancel_job(tmp_path, runner, state, during_submit):
    running = state != "queued"
    started, release, requested = Event(), Event(), Event()

    class Job(Future):
        def cancel(self):
            cancelled = super().cancel()
            requested.set()
            if state == "cancel_error":
                raise ConnectionError
            return cancelled

    job = Job()
    if running:
        job.set_running_or_notify_cancel()
    responses = []

    def submit(payload, worker):
        responses.append(run_remote_task(payload, worker))
        started.set()
        if during_submit:
            assert release.wait(10)
        return job

    (tmp_path / "input").write_bytes(b"data")
    executor = backend(runner, tmp_path, submit)
    future = executor.submit(make_task(tmp_path))
    try:
        assert started.wait(5)
        request_cancel(runner, future)
    finally:
        release.set()
    try:
        assert requested.wait(5)
        if running:
            assert executor.capacity().available.n_workers == 0
    finally:
        if running:
            job.set_result(responses[0])
    if running:
        assert future.result(5).exc_info is None
        assert (tmp_path / "output").read_bytes() == b"data"
    else:
        with pytest.raises(CancelledError):
            future.result(5)
        assert not (tmp_path / "output").exists()
    assert executor.capacity().available.n_workers == 1


def test_failures_release_capacity(tmp_path, runner):
    executor = backend(runner, tmp_path)
    task = make_task(tmp_path)
    with pytest.raises(FileNotFoundError):
        executor.submit(task).result(5)
    assert executor.capacity().available.n_workers == 1
    (tmp_path / "input").touch()
    (tmp_path / "output").mkdir()
    result = executor.submit(task).result(5)
    assert issubclass(result.exc_info[0], OSError)
    assert executor.capacity().available.n_workers == 1


def test_remote_chain(tmp_path, runner):
    workspaces = []

    def compute(source, produces):
        produces.write_text(source.read_text() + "!")
        return str(produces.parent)

    executor = backend(runner, tmp_path)
    source = tmp_path / "input"
    source.write_text("data")
    for name in ("intermediate", "final"):
        destination = tmp_path / name
        task = TaskWithoutPath(
            name=name,
            function=compute,
            depends_on={"source": PathNode(path=source)},
            produces={"produces": PathNode(path=destination), "return": PythonNode()},
        )
        result = executor.submit(task).result(5)
        assert result.exc_info is None
        workspaces.append(Path(result.carry_over_products["return"].value))
        source = destination
    assert source.read_text() == "data!!"
    assert all(not workspace.exists() for workspace in workspaces)


def test_staging_slot_released_before_job_completion(tmp_path, runner):
    started, release, queued, submitted = Event(), Event(), Event(), Event()
    jobs = []
    responses = []
    payloads = []

    class StagingLimit(asyncio.Semaphore):
        async def acquire(self):
            if self.locked():
                queued.set()
            return await super().acquire()

    def submit(payload, worker):
        job = Future()
        jobs.append(job)
        payloads.append(weakref.ref(payload))
        responses.append(run_remote_task(payload, worker))
        if len(jobs) == 1:
            started.set()
            assert release.wait(10)
        else:
            submitted.set()
        return job

    executor = backend(runner, tmp_path, submit, 3)
    executor._staging = StagingLimit(1)  # noqa: SLF001 - observe semaphore contention
    task = TaskWithoutPath(name="compute", function=lambda: None)
    first = executor.submit(task)
    try:
        assert started.wait(5)
        skipped = executor.submit(task)
        assert queued.wait(5)
        skipped.cancel()
        with pytest.raises(CancelledError):
            skipped.result(5)
        queued.clear()
        second = executor.submit(task)
        assert queued.wait(5)
        assert len(jobs) == 1
        release.set()
        assert submitted.wait(5)
        assert not first.done()
        assert payloads[0]() is None
        assert executor.capacity().available.n_workers == 1
    finally:
        release.set()
        for job, response in zip(jobs, responses, strict=True):
            job.set_result(response)
    assert first.result(5).exc_info is None
    assert second.result(5).exc_info is None
    assert executor.capacity().available.n_workers == 3
