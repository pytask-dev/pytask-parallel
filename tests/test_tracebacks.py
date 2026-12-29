from __future__ import annotations

import runpy
from io import StringIO
from pathlib import Path

import pytest
from distributed import Client
from distributed import LocalCluster
from pytask import ExecutionReport
from pytask import TaskWithoutPath
from rich.console import Console
from rich.traceback import Stack
from rich.traceback import Trace

from pytask_parallel.execute import _create_failure_report
from pytask_parallel.tracebacks import RICH_VERSION
from pytask_parallel.tracebacks import RemoteExecutionReport
from pytask_parallel.wrappers import wrap_task_in_process


def _run_task_on_worker(
    filename, *, delete_source=False, controller_rich_version=RICH_VERSION
):
    task = TaskWithoutPath(name="fail", function=runpy.run_path(filename)["fail"])
    if delete_source:
        Path(filename).unlink()
    return wrap_task_in_process(
        task,
        controller_rich_version=controller_rich_version,
        console_options=Console(width=100).options,
        kwargs={},
        remote=True,
        session_filterwarnings=(),
        show_locals=True,
        task_filterwarnings=(),
    )


def _render(report):
    out = StringIO()
    Console(file=out, width=240, color_system=None).print(report)
    return out.getvalue()


@pytest.fixture(scope="module")
def dask_client():
    with (
        LocalCluster(
            n_workers=1, threads_per_worker=1, processes=True, dashboard_address=None
        ) as cluster,
        Client(cluster) as client,
    ):
        yield client


@pytest.mark.parametrize("delete_source", [False, True])
def test_remote_traceback_preserves_path_and_uses_worker_source(
    dask_client, tmp_path, delete_source
):
    source = (
        "def fail():\n"
        "    worker_local = 'remote-' + 'local-marker'\n"
        "    # worker-source-marker\n"
        "    raise ValueError('remote failure')\n"
    )
    worker_path = tmp_path / "worker_task.py"
    worker_path.write_text("\n" * 120 + source, encoding="utf-8")
    result = dask_client.submit(
        _run_task_on_worker, str(worker_path), delete_source=delete_source
    ).result(timeout=45)
    worker_path.write_text(
        "\n" * 120 + source.replace("worker-source-marker", "wrong-checkout-marker"),
        encoding="utf-8",
    )
    task = TaskWithoutPath(name="fail", function=object)

    report = _create_failure_report(task, result)
    rendered = _render(report)

    assert isinstance(result.exc_info[2], Trace)
    assert isinstance(report, RemoteExecutionReport)
    assert f"{worker_path}:124 in fail" in rendered
    assert "ValueError: remote failure" in rendered
    assert "remote-local-marker" in rendered
    assert ("worker-source-marker" in rendered) is not delete_source
    assert "wrong-checkout-marker" not in rendered


def test_remote_traceback_renders_text_on_version_mismatch(dask_client, tmp_path):
    worker_path = tmp_path / "worker_task.py"
    worker_path.write_text(
        "def fail():\n    # worker-source-marker\n"
        "    raise ValueError('remote failure')\n",
        encoding="utf-8",
    )
    result = dask_client.submit(
        _run_task_on_worker, str(worker_path), controller_rich_version="different"
    ).result(timeout=45)
    worker_path.unlink()

    assert isinstance(result.exc_info[2], str)
    assert result.excerpts is None
    report = _create_failure_report(
        TaskWithoutPath(name="fail", function=object), result
    )
    assert type(report) is ExecutionReport
    rendered = _render(report)
    assert "worker-source-marker" in rendered
    assert "ValueError: remote failure" in rendered


@pytest.mark.parametrize(
    ("body", "messages"),
    [
        (
            (
                "    try:\n        inner()\n    except ValueError as exc:\n"
                "        raise RuntimeError('outer') from exc\n"
            ),
            ("ValueError: inner", "RuntimeError: outer"),
        ),
        pytest.param(
            "    try:\n        inner()\n    except ValueError as exc:\n"
            "        raise ExceptionGroup('group', [exc, TypeError('second')])\n",
            ("ExceptionGroup: group", "ValueError: inner", "TypeError: second"),
            marks=pytest.mark.skipif(
                "exceptions" not in Stack.__annotations__,
                reason="This Rich version does not render nested exception groups.",
            ),
        ),
    ],
    ids=["chain", "group"],
)
def test_remote_nested_tracebacks(dask_client, tmp_path, body, messages):
    worker_path = tmp_path / "worker_task.py"
    worker_path.write_text(
        "def inner():\n    # inner-source-marker\n    raise ValueError('inner')\n"
        + "\n" * 10
        + "def fail():\n"
        + body,
        encoding="utf-8",
    )
    result = dask_client.submit(_run_task_on_worker, str(worker_path)).result(
        timeout=45
    )
    worker_path.unlink()

    report = _create_failure_report(
        TaskWithoutPath(name="fail", function=object), result
    )
    assert isinstance(report, RemoteExecutionReport)
    rendered = _render(report)
    for message in messages:
        assert message in rendered
    assert f"{worker_path}:3 in inner" in rendered
    assert "inner-source-marker" in rendered
