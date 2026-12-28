from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from textwrap import dedent
from unittest.mock import Mock

from distributed import Client
from distributed import LocalCluster
from pytask import ExitCode
from pytask import build

from pytask_parallel import ParallelBackend
from pytask_parallel import execute
from pytask_parallel import registry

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

        @task(executor="remote")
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
                "remote": {"type": "dask", "client": client},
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
