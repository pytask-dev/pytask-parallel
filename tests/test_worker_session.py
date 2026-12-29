from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING
from typing import Any

import cloudpickle
import pytest
from _pytask import pluginmanager
from pytask import PathNode
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import hookimpl

from pytask_parallel.transport import InlineTransport
from pytask_parallel.transport import stage_task
from pytask_parallel.workers import bootstrap as bootstrap_module
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.serialization import serialize_argument
from pytask_parallel.workers.session import close_worker_sessions
from pytask_parallel.workers.session import get_worker_session
from pytask_parallel.workers.session import owned_sessions
from pytask_parallel.workers.session import persistent_session_needs_restart
from pytask_parallel.workers.session import run_persistent_task
from pytask_parallel.workers.session import run_persistent_task_async
from pytask_parallel.workers.session import worker_session_key

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture(autouse=True)
def clear_sessions():
    close_worker_sessions()
    yield
    close_worker_sessions()


def install_plugin(monkeypatch: pytest.MonkeyPatch, plugin: object) -> None:
    monkeypatch.setattr(
        pluginmanager,
        "_worker_plugin_template",
        lambda: (("test_worker_plugin", plugin),),
    )


class RecordingPlugin:
    def __init__(self, *, fail_setup: bool = False, fail_teardown: bool = False):
        self.fail_setup = fail_setup
        self.fail_teardown = fail_teardown
        self.events: list[tuple[Any, ...]] = []
        self.sessions: list[Any] = []

    @hookimpl
    def pytask_worker_setup(self, session: Any) -> None:
        self.sessions.append(session)
        self.events.append(("setup", id(session)))
        session.state["counter"] = 0
        session.state["resource"] = object()
        session.resources.callback(
            lambda: self.events.append(
                ("cleanup", id(session), session.state["resource"])
            )
        )
        if self.fail_setup:
            msg = "setup boom"
            raise ValueError(msg)

    @hookimpl
    def pytask_worker_task_setup(self, session: Any, task: Any) -> None:
        session.state["counter"] += 1
        self.events.append(
            ("task_setup", id(session), task.name, session.state["counter"])
        )

    @hookimpl
    def pytask_worker_task_teardown(self, session: Any, task: Any, result: Any) -> None:
        self.events.append(
            ("task_teardown", id(session), task.name, result.exc_info is not None)
        )

    @hookimpl
    def pytask_worker_teardown(self, session: Any) -> None:
        self.events.append(("teardown", id(session), session.state["counter"]))
        if self.fail_teardown:
            msg = "teardown boom"
            raise RuntimeError(msg)


def make_task(name: str = "task") -> Any:
    return TaskWithoutPath(name=name, function=lambda: 1)


def test_persistent_session_setup_once_state_and_cleanup(monkeypatch):
    plugin = RecordingPlugin()
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    assert get_worker_session(worker, "runtime").started is False
    close_worker_sessions()

    first = run_persistent_task(worker, "runtime", make_task("first"))
    second = run_persistent_task(worker, "runtime", make_task("second"))
    assert first.exc_info is None
    assert second.exc_info is None
    setup = [event for event in plugin.events if event[0] == "setup"]
    assert len(setup) == 1
    session_id = setup[0][1]
    task_setups = [event for event in plugin.events if event[0] == "task_setup"]
    assert [(event[2], event[3]) for event in task_setups] == [
        ("first", 1),
        ("second", 2),
    ]
    assert all(event[1] == session_id for event in task_setups)
    assert not any(event[0] == "teardown" for event in plugin.events)
    assert close_worker_sessions() == []
    assert plugin.events[-2][0] == "teardown"
    assert plugin.events[-1][0] == "cleanup"
    assert plugin.events[-2][1] == session_id
    assert len([event for event in plugin.events if event[0] == "setup"]) == 1
    assert len([event for event in plugin.events if event[0] == "cleanup"]) == 1

    run_persistent_task(worker, "runtime", make_task("third"))
    assert len([event for event in plugin.events if event[0] == "setup"]) == 2


def test_sessions_are_isolated_by_runtime_policy_and_selective_close(monkeypatch):
    plugin = RecordingPlugin()
    install_plugin(monkeypatch, plugin)
    default = TaskWorker()
    other_policy = TaskWorker(exclusive_process=False)
    assert worker_session_key(default, "a") != worker_session_key(default, "b")
    assert worker_session_key(default, "a") != worker_session_key(other_policy, "a")
    for worker, runtime in (
        (default, "a"),
        (default, "b"),
        (other_policy, "a"),
    ):
        assert run_persistent_task(worker, runtime, make_task(runtime)).exc_info is None
    assert len([event for event in plugin.events if event[0] == "setup"]) == 3

    assert close_worker_sessions(runtime_id="a") == []
    assert plugin.sessions[0].closed
    assert not plugin.sessions[1].closed
    assert plugin.sessions[2].closed
    assert close_worker_sessions(worker=default) == []
    assert plugin.sessions[1].closed
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 3


def test_persistent_setup_failure_discards_failed_session_before_retry(monkeypatch):
    plugin = RecordingPlugin(fail_setup=True)
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    ran: list[str] = []
    failing_task = TaskWithoutPath(
        name="failing", function=lambda: ran.append("called")
    )
    first = run_persistent_task(worker, "runtime", failing_task)
    assert first.exc_info is not None
    assert first.exc_info[0] is ValueError
    assert persistent_session_needs_restart(worker, "runtime") is True
    second = run_persistent_task(worker, "runtime", failing_task)
    assert second.exc_info is not None
    assert second.exc_info[0] is ValueError
    assert ran == []
    assert len([event for event in plugin.events if event[0] == "setup"]) == 2
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 1
    assert len([event for event in plugin.events if event[0] == "cleanup"]) == 1
    assert close_worker_sessions() == []
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 2
    assert len([event for event in plugin.events if event[0] == "cleanup"]) == 2


def test_persistent_setup_failure_recovers_with_fresh_session(monkeypatch):
    plugin = RecordingPlugin(fail_setup=True)
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    first = run_persistent_task(worker, "runtime", make_task("first"))
    assert first.exc_info is not None
    assert first.exc_info[0] is ValueError
    plugin.fail_setup = False
    second = run_persistent_task(worker, "runtime", make_task("second"))
    assert second.exc_info is None
    assert len([event for event in plugin.events if event[0] == "setup"]) == 2
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 1
    assert close_worker_sessions() == []
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 2


def test_persistent_teardown_failure_is_returned_logged_and_removed(
    monkeypatch, caplog
):
    plugin = RecordingPlugin(fail_teardown=True)
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    assert run_persistent_task(worker, "runtime", make_task()).exc_info is None
    with caplog.at_level(logging.ERROR):
        errors = close_worker_sessions()
    assert len(errors) == 1
    assert isinstance(errors[0], RuntimeError)
    assert "teardown boom" in str(errors[0])
    assert "Failed to close a pytask worker session" in caplog.text
    assert run_persistent_task(worker, "runtime", make_task()).exc_info is None
    assert len(plugin.sessions) == 2


@pytest.mark.parametrize("persistent", [False, True])
@pytest.mark.parametrize("staged", [False, True])
def test_worker_invocation_persistent_direct_and_staged(
    monkeypatch, tmp_path, persistent, staged
):
    plugin = RecordingPlugin()
    install_plugin(monkeypatch, plugin)
    bootstrap = WorkerBootstrap(
        "runtime", (str(tmp_path),), {}, str(tmp_path), replace_paths=True
    )
    monkeypatch.setattr(bootstrap_module, "_active", bootstrap)
    worker = TaskWorker()
    invocation = WorkerInvocation(worker, bootstrap.runtime_id, persistent=persistent)
    invocation = cloudpickle.loads(cloudpickle.dumps(invocation))
    assert invocation.persistent is persistent
    output = tmp_path / "output.txt"
    source = tmp_path / "input.txt"
    source.write_text("input", encoding="utf-8")

    def compute(inputs: Path, produces: Path) -> None:
        produces.write_text(
            inputs.read_text(encoding="utf-8").upper(), encoding="utf-8"
        )

    run_task = TaskWithoutPath(
        name="compute",
        function=compute,
        depends_on={"inputs": PathNode(path=source)},
        produces={"produces": PathNode(path=output)},
    )
    if staged:
        payload, restoration = stage_task(run_task, tmp_path, InlineTransport())

        def run_once() -> Any:
            return restoration.restore(invocation(payload))

    else:

        def run_once() -> Any:
            return invocation(serialize_argument(run_task))

    first = run_once()
    assert first.exc_info is None
    assert output.read_text(encoding="utf-8") == "INPUT"
    output.unlink()
    second = run_once()
    assert second.exc_info is None
    setups = [event for event in plugin.events if event[0] == "setup"]
    assert len(setups) == (1 if persistent else 2)
    mismatch = WorkerInvocation(worker, "wrong-runtime", persistent=persistent)
    with pytest.raises(RuntimeError, match="runtime mismatch"):
        mismatch(b"invalid")


def test_persistent_async_session_reuses_sync_session(monkeypatch):
    plugin = RecordingPlugin()
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    sync_result = run_persistent_task(worker, "runtime", make_task("sync"))

    async def async_compute() -> int:
        return 1

    async def run_async() -> Any:
        return await run_persistent_task_async(
            worker,
            "runtime",
            TaskWithoutPath(name="async", function=async_compute),
        )

    async_result = asyncio.run(run_async())
    assert sync_result.exc_info is None
    assert async_result.exc_info is None
    assert len([event for event in plugin.events if event[0] == "setup"]) == 1
    assert len([event for event in plugin.events if event[0] == "task_setup"]) == 2


def test_cancelled_async_waiter_releases_contended_session_lock(monkeypatch):
    plugin = RecordingPlugin()
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()

    async def scenario() -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        async def blocker() -> int:
            started.set()
            await release.wait()
            return 1

        async def quick() -> int:
            return 2

        first = asyncio.create_task(
            run_persistent_task_async(
                worker,
                "runtime",
                TaskWithoutPath(name="blocker", function=blocker),
            )
        )
        await asyncio.wait_for(started.wait(), timeout=5)
        second = asyncio.create_task(
            run_persistent_task_async(
                worker,
                "runtime",
                TaskWithoutPath(name="waiter", function=quick),
            )
        )
        await asyncio.sleep(0.1)
        second.cancel()
        with pytest.raises(asyncio.CancelledError):
            await second
        release.set()
        first_result = await asyncio.wait_for(first, timeout=5)
        assert first_result.exc_info is None
        third = await asyncio.wait_for(
            run_persistent_task_async(
                worker,
                "runtime",
                TaskWithoutPath(name="third", function=quick),
            ),
            timeout=5,
        )
        assert third.exc_info is None

    asyncio.run(scenario())
    assert len([event for event in plugin.events if event[0] == "setup"]) == 1


def test_explicit_owned_worker_registry_is_isolated_from_deserialized_cache(
    monkeypatch,
):
    plugin = RecordingPlugin()
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    assert run_persistent_task(worker, "runtime", make_task("default")).exc_info is None
    with owned_sessions() as sessions:
        assert (
            run_persistent_task(worker, "runtime", make_task("owned")).exc_info is None
        )
        assert len(plugin.sessions) == 2
        assert sessions.close(runtime_id="runtime") == []
        assert plugin.sessions[0].closed is False
        assert plugin.sessions[1].closed is True
    assert close_worker_sessions(runtime_id="runtime") == []
    assert plugin.sessions[0].closed is True
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 2


def test_persistent_session_restarts_after_selective_close(monkeypatch):
    plugin = RecordingPlugin()
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    first = run_persistent_task(worker, "runtime", make_task("first"))
    assert first.exc_info is None
    assert close_worker_sessions(runtime_id="runtime") == []
    assert len([event for event in plugin.events if event[0] == "setup"]) == 1
    second = run_persistent_task(worker, "runtime", make_task("second"))
    assert second.exc_info is None
    assert len([event for event in plugin.events if event[0] == "setup"]) == 2
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 1
    assert close_worker_sessions() == []
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 2


def test_persistent_async_setup_failure_is_restartable_and_cleaned(monkeypatch):
    plugin = RecordingPlugin(fail_setup=True)
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()

    async def async_task():
        return 1

    async def run_async() -> Any:
        return await run_persistent_task_async(
            worker,
            "runtime",
            TaskWithoutPath(name="async", function=async_task),
        )

    result = asyncio.run(run_async())
    assert result.exc_info is not None
    assert result.exc_info[0] is ValueError
    assert persistent_session_needs_restart(worker, "runtime") is True
    errors = close_worker_sessions()
    assert errors == []
    assert len([event for event in plugin.events if event[0] == "setup"]) == 1
    assert len([event for event in plugin.events if event[0] == "teardown"]) == 1
    assert len([event for event in plugin.events if event[0] == "cleanup"]) == 1
