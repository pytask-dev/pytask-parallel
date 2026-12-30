from __future__ import annotations

import asyncio
import logging
import threading
from typing import TYPE_CHECKING
from typing import Any

import cloudpickle
import pytest
from _pytask import pluginmanager
from pytask import ExitCode
from pytask import PathNode
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import build
from pytask import hookimpl

from pytask_parallel.event_loop import EventLoopRunner
from pytask_parallel.transport import InlineTransport
from pytask_parallel.transport import stage_task
from pytask_parallel.workers import bootstrap as bootstrap_module
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.serialization import serialize_argument
from pytask_parallel.workers.session import PersistentSessions
from pytask_parallel.workers.session import close_worker_sessions
from pytask_parallel.workers.session import current_sessions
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
    def __init__(
        self,
        *,
        fail_setup: bool = False,
        fail_teardown: bool = False,
        teardown_started: threading.Event | None = None,
        teardown_release: threading.Event | None = None,
    ):
        self.fail_setup = fail_setup
        self.fail_teardown = fail_teardown
        self.teardown_started = teardown_started
        self.teardown_release = teardown_release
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
        if self.teardown_started is not None:
            self.teardown_started.set()
        if self.teardown_release is not None and not self.teardown_release.wait(
            timeout=5
        ):
            msg = "teardown release timed out"
            raise RuntimeError(msg)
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


@pytest.mark.parametrize("fail_teardown", [False, True])
def test_close_blocks_concurrent_get_and_run_until_teardown(  # noqa: PLR0915
    monkeypatch, fail_teardown
):
    started = threading.Event()
    release = threading.Event()
    plugin = RecordingPlugin(
        fail_teardown=fail_teardown,
        teardown_started=started,
        teardown_release=release,
    )
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    sessions = PersistentSessions()
    try:
        before = sessions.run_task(worker, "runtime", make_task("before"))
        assert before.exc_info is None
        original = plugin.sessions[0]
        close_errors: list[BaseException] = []
        close_thread = threading.Thread(
            target=lambda: close_errors.extend(sessions.close())
        )
        close_thread.start()
        get_result: list[Any] = []
        get_done = threading.Event()
        run_result: list[Any] = []
        run_done = threading.Event()

        def get() -> None:
            try:
                get_result.append(sessions.get_session(worker, "runtime"))
            finally:
                get_done.set()

        def run() -> None:
            try:
                run_result.append(
                    sessions.run_task(worker, "runtime", make_task("after"))
                )
            finally:
                run_done.set()

        get_thread = threading.Thread(target=get)
        run_thread = threading.Thread(target=run)
        try:
            assert started.wait(timeout=5)
            get_thread.start()
            run_thread.start()
            assert not get_done.wait(timeout=0.2)
            assert not run_done.wait(timeout=0.2)
            assert len(plugin.sessions) == 1
        finally:
            release.set()
        for thread in (close_thread, get_thread, run_thread):
            thread.join(timeout=5)
            assert not thread.is_alive()
        assert original.closed
        if fail_teardown:
            assert len(close_errors) == 1
            assert isinstance(close_errors[0], RuntimeError)
        else:
            assert close_errors == []
        assert run_result[0].exc_info is None
        assert get_result[0] is not original
        assert sessions.get_session(worker, "runtime") is get_result[0]
        assert len(plugin.sessions) == 2
    finally:
        plugin.teardown_started = None
        plugin.teardown_release = None
        plugin.fail_teardown = False
        release.set()
        sessions.close()


def test_close_gates_only_matching_runtime_keys(monkeypatch):
    started = threading.Event()
    release = threading.Event()
    plugin = RecordingPlugin(
        teardown_started=started,
        teardown_release=release,
    )
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    sessions = PersistentSessions()
    try:
        assert sessions.run_task(worker, "closing", make_task()).exc_info is None
        assert sessions.run_task(worker, "other", make_task()).exc_info is None
        close_errors: list[BaseException] = []
        close_thread = threading.Thread(
            target=lambda: close_errors.extend(sessions.close(runtime_id="closing"))
        )
        close_thread.start()

        other_result: list[Any] = []
        other_done = threading.Event()

        def get_other() -> None:
            try:
                other_result.append(sessions.get_session(worker, "other"))
            finally:
                other_done.set()

        other_thread = threading.Thread(target=get_other)
        blocked_result: list[Any] = []
        blocked_done = threading.Event()

        def get_closing() -> None:
            try:
                blocked_result.append(sessions.get_session(worker, "closing"))
            finally:
                blocked_done.set()

        blocked_thread = threading.Thread(target=get_closing)
        try:
            assert started.wait(timeout=5)
            other_thread.start()
            blocked_thread.start()
            assert other_done.wait(timeout=5)
            assert other_result[0].closing is False
            assert not blocked_done.wait(timeout=0.2)
        finally:
            release.set()
        for thread in (close_thread, other_thread, blocked_thread):
            thread.join(timeout=5)
            assert not thread.is_alive()
        assert close_errors == []
        assert blocked_result[0] is not other_result[0]
    finally:
        plugin.teardown_started = None
        plugin.teardown_release = None
        release.set()
        sessions.close()


@pytest.mark.parametrize("fail_teardown", [False, True])
def test_replacement_serializes_concurrent_get_session(  # noqa: PLR0915
    monkeypatch, caplog, fail_teardown
):
    started = threading.Event()
    release = threading.Event()
    plugin = RecordingPlugin(
        fail_setup=True,
        fail_teardown=fail_teardown,
        teardown_started=started,
        teardown_release=release,
    )
    install_plugin(monkeypatch, plugin)
    worker = TaskWorker()
    sessions = PersistentSessions()
    try:
        failed = sessions.run_task(worker, "runtime", make_task("failed"))
        assert failed.exc_info is not None
        old = plugin.sessions[0]
        plugin.fail_setup = False
        replacement: list[Any] = []
        peer: list[Any] = []
        peer_done = threading.Event()

        def replace() -> None:
            replacement.append(sessions.get_session(worker, "runtime"))

        def get_peer() -> None:
            try:
                peer.append(sessions.get_session(worker, "runtime"))
            finally:
                peer_done.set()

        replace_thread = threading.Thread(target=replace)
        peer_thread = threading.Thread(target=get_peer)
        try:
            with caplog.at_level(logging.ERROR):
                replace_thread.start()
                assert started.wait(timeout=5)
                peer_thread.start()
                assert not peer_done.wait(timeout=0.2)
                release.set()
        finally:
            release.set()
        for thread in (replace_thread, peer_thread):
            thread.join(timeout=5)
            assert not thread.is_alive()
        assert replacement[0] is peer[0]
        fresh = replacement[0]
        assert fresh is not old
        assert fresh.closing is False
        assert fresh.setup_error is None
        assert sessions.get_session(worker, "runtime") is fresh
        assert old.closed
        if fail_teardown:
            assert "Failed to close a pytask worker session" in caplog.text
        assert sessions.run_task(worker, "runtime", make_task("ok")).exc_info is None
        assert len(plugin.sessions) == 2
    finally:
        plugin.teardown_started = None
        plugin.teardown_release = None
        plugin.fail_teardown = False
        release.set()
        sessions.close()


def test_owned_session_context_propagates_to_event_loop_runner():
    runner = EventLoopRunner("test-owned-context")
    worker = TaskWorker()
    seen: list[Any] = []

    async def probe_task() -> None:
        seen.append(current_sessions())

    async def probe():
        return await run_persistent_task_async(
            worker,
            "runtime",
            TaskWithoutPath(name="probe", function=probe_task),
        )

    try:
        baseline = runner.submit(probe()).result(timeout=5)
        assert baseline.exc_info is None
        assert seen[0] is not None
        with owned_sessions() as sessions:
            result = runner.submit(probe()).result(timeout=5)
            assert result.exc_info is None
            assert seen[1] is sessions
            assert sessions.close() == []
    finally:
        runner.shutdown()


def test_owned_session_context_propagates_to_thread_pool(tmp_path):
    (tmp_path / "task_context.py").write_text(
        """\
from pathlib import Path

from pytask import task

from pytask_parallel.workers.session import current_sessions


@task
def task_context(produces=Path("seen.txt")):
    produces.write_text(str(id(current_sessions())))
""",
        encoding="utf-8",
    )
    with owned_sessions() as sessions:
        session = build(paths=tmp_path, parallel_backend="threads", n_workers=1)
        assert session.exit_code == ExitCode.OK
        assert (tmp_path / "seen.txt").read_text(encoding="utf-8") == str(id(sessions))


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
