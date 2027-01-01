from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from textwrap import dedent
from unittest.mock import Mock

from distributed import Client
from distributed import LocalCluster
from pytask import ExitCode
from pytask import Task
from pytask import build
from pytask import get_task_resources

from pytask_parallel import ParallelBackend
from pytask_parallel import execute
from pytask_parallel import registry
from pytask_parallel.orchestration import Executor

OPT = {"execution-engine": True}


def test_mixed_routes(tmp_path, monkeypatch):
    legacy = Mock(side_effect=AssertionError)
    monkeypatch.setattr(execute, "submit_task", legacy)
    (tmp_path / "task_flow.py").write_text(
        dedent("""
        from pathlib import Path
        from typing import Annotated
        from pytask import task,PythonNode
        import asyncio
        import sys

        value=PythonNode()
        @task(executor="local")
        def task_start(produces=Path("source")):
            produces.write_text("start")

        @task(executor="remote", resources={"licenses": 1})
        def task_copy(source=Path("source"),produces=Path("output")):
            sys.stdout.write("remote")
            produces.write_text(source.read_text()+" staged")

        @task(executor="async")
        async def task_load(output=Path("output"))->Annotated[str,value]:
            await asyncio.sleep(0)
            return output.read_text()+" async"

        @task(executor="direct")
        def task_end(data:Annotated[str,value],produces=Path("result")):
            produces.write_text(data+" direct")
    """)
    )
    with (
        LocalCluster(
            n_workers=1, threads_per_worker=2, processes=False, dashboard_address=None
        ) as cluster,
        Client(cluster, set_as_default=False) as client,
    ):
        session = build(
            paths=tmp_path,
            experimental=OPT,
            executors={
                "local": {"type": "threads", "n_workers": 1},
                "async": {"type": "asyncio"},
                "remote": {
                    "type": "dask",
                    "client": client,
                    "resources": {"licenses": 1},
                },
                "direct": {"type": "dask", "client": client, "transport": "direct"},
            },
        )
        assert session.exit_code == ExitCode.OK
        assert client.status == "running"
        assert (tmp_path / "result").read_text() == "start staged async direct"
        assert any(
            ("call", "stdout", "remote") in task.report_sections
            for task in session.tasks
        )
        legacy.assert_not_called()


def test_custom_staged_pool(tmp_path):
    registry.register_parallel_backend(
        ParallelBackend.CUSTOM,
        lambda n_workers: ThreadPoolExecutor(max_workers=n_workers),
        remote=True,
        worker_type="threads",
    )
    (tmp_path / "input").write_text("value")
    (tmp_path / "task_example.py").write_text(
        dedent("""
        from pathlib import Path
        def task_compute(data=Path("input"),produces=Path("output")):
            produces.write_text(data.read_text())
    """)
    )
    session = build(
        paths=tmp_path, experimental=OPT, parallel_backend="custom", n_workers=1
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "output").read_text() == "value"


def test_named_mount_and_inline_output(tmp_path):
    local = tmp_path / "data"
    remote = tmp_path / "worker"
    local.mkdir()
    remote.mkdir()
    (local / "input").write_text("coordinator")
    (remote / "input").write_text("worker")
    (tmp_path / "task_mount.py").write_text(
        dedent("""
        from pathlib import Path
        from pytask import task

        @task(executor="compute")
        def task_copy(data=Path("data/input"), produces=Path("output")):
            produces.write_text(data.read_text())
    """)
    )
    with Client(
        processes=False, n_workers=1, threads_per_worker=1, dashboard_address=None
    ) as client:
        session = build(
            paths=tmp_path,
            experimental=OPT,
            executors={
                "compute": {"type": "dask", "client": "current", "transport": "mapped"}
            },
            transports={
                "files": {"type": "inline"},
                "mapped": {
                    "type": "shared",
                    "mounts": [{"local": str(local), "remote": str(remote)}],
                    "fallback": "files",
                },
            },
        )
        assert session.exit_code == ExitCode.OK
        assert (tmp_path / "output").read_text() == "worker"
        assert client.status == "running"


def test_async_generator_stays_local_and_routes_child(tmp_path):
    (tmp_path / "task_generate.py").write_text("""
import asyncio
from pathlib import Path
from threading import current_thread, main_thread

from pytask import task

@task(is_generator=True)
async def task_generate():
    await asyncio.sleep(0)
    assert current_thread() is main_thread()

    @task(executor="downloads")
    async def task_child(produces=Path("child.txt")):
        assert current_thread() is not main_thread()
        await asyncio.sleep(0)
        produces.write_text("done")
""")
    session = build(
        paths=tmp_path,
        experimental=OPT,
        executors={"downloads": {"type": "asyncio"}},
        default_executor="downloads",
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "child.txt").read_text() == "done"


def test_route_budgets_are_independent(tmp_path):
    (tmp_path / "task_budgets.py").write_text(
        dedent("""
        import asyncio
        import threading
        from pytask import task

        started = threading.Event()
        peer = threading.Event()
        license = threading.Lock()

        def run():
            assert license.acquire(blocking=False)
            try:
                started.set()
                assert peer.wait(10)
            finally:
                license.release()

        @task(executor="local")
        def task_a():
            run()

        @task(executor="local",resources={"memory":"2GiB"})
        def task_b():
            run()

        @task(executor="downloads")
        async def task_peer():
            assert await asyncio.to_thread(started.wait,10)
            peer.set()
        """)
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        executors={
            "local": {
                "type": "threads",
                "n_workers": 2,
                "resources": {"licenses": 1, "memory": "4GiB"},
                "default_resources": {"licenses": 1, "memory": "1GiB"},
            },
            "downloads": {
                "type": "asyncio",
                "n_workers": 1,
                "resources": {"licenses": 1},
                "default_resources": {"licenses": 1},
            },
        },
    )
    assert session.exit_code == ExitCode.OK
    requests = {}
    for task in session.tasks:
        assert isinstance(task, Task)
        requests[task.base_name] = get_task_resources(task)
    assert requests == {
        "task_a": {"licenses": 1, "memory": 2**30},
        "task_b": {"licenses": 1, "memory": 2**31},
        "task_peer": {"licenses": 1},
    }


def test_submit_error_releases_license(tmp_path, monkeypatch):
    (tmp_path / "task_submit.py").write_text("""
from pathlib import Path
from pytask import mark

@mark.try_first
def task_first(): pass

def task_next(produces=Path("out")):
    produces.write_text("finished")
""")
    submit = Executor.submit
    calls = []

    def fail_first(self, task):
        calls.append(task.base_name)
        if task.base_name == "task_first":
            msg = "Submission failed"
            raise RuntimeError(msg)
        return submit(self, task)

    monkeypatch.setattr(Executor, "submit", fail_first)
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="local",
        executors={
            "local": {
                "type": "threads",
                "n_workers": 2,
                "resources": {"licenses": 1},
                "default_resources": {"licenses": 1},
            }
        },
    )
    assert session.exit_code == ExitCode.FAILED
    assert calls == ["task_first", "task_next"]
    assert (tmp_path / "out").read_text() == "finished"
