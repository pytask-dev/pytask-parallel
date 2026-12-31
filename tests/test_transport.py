from __future__ import annotations

import pickle
import sys
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from pathlib import Path
from pathlib import PurePosixPath
from pathlib import PureWindowsPath

import pytest
from pytask import CaptureMethod
from pytask import PathNode
from pytask import PickleNode
from pytask import PythonNode
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import apply_task_products

from pytask_parallel.transports import InlineTransport
from pytask_parallel.transports import _relative
from pytask_parallel.transports import run_remote_task
from pytask_parallel.transports import stage_task


def test_round_trip(tmp_path):
    source = tmp_path / "input.txt"
    source.write_text("hello")
    output = tmp_path / "build" / "output.txt"
    saved = tmp_path / "build" / "saved.pkl"

    def compute(inputs, produces, default=Path("input.txt")):
        assert inputs[0] == inputs[1] == default
        assert inputs[0].parent == produces.parent.parent
        produces.write_text(inputs[0].read_text())
        return (42, {"path": produces})

    value = PythonNode()
    task = TaskWithoutPath(
        name="compute",
        function=compute,
        depends_on={"inputs": [PathNode(path=source), PathNode(path=source)]},
        produces={
            "produces": PathNode(path=output),
            "return": (PickleNode(saved), value),
        },
    )
    payload, restoration = stage_task(task, tmp_path, InlineTransport())
    assert len(payload.paths) == 3
    assert len(payload.inputs) == 1
    assert payload.products == restoration.products
    assert len(restoration.products) == 2
    assert source in restoration.paths
    source.unlink()
    payload = pickle.loads(pickle.dumps(payload))  # noqa: S301
    with ProcessPoolExecutor(max_workers=1) as pool:
        response = pool.submit(run_remote_task, payload, TaskWorker()).result(
            timeout=30
        )
    assert not output.exists()
    result = restoration.restore(response)
    assert result.exc_info is None
    apply_task_products(task, result.carry_over_products)
    assert output.read_text() == "hello"
    assert PickleNode(saved).load() == 42
    assert value.value == {"path": output}


def test_cross_platform_names():
    root = PureWindowsPath("C:/project")
    assert _relative(root / "a/b", root, 0) == PurePosixPath("project/a/b")
    assert _relative(PureWindowsPath("D:/a/b"), root, 1) == PurePosixPath(
        "external/1/b"
    )


@pytest.mark.parametrize("failure", ["task", "missing", "restore", "unexpected"])
def test_failed_submission(tmp_path, failure):
    def compute(produces):
        sys.stdout.write("diagnostic")
        if failure == "task":
            produces.touch()
            raise ValueError
        if failure != "missing":
            produces.write_text("new")

    output = tmp_path / "out"
    task = TaskWithoutPath(
        name="compute", function=compute, produces={"produces": PathNode(path=output)}
    )
    payload, restoration = stage_task(task, tmp_path, InlineTransport())
    response = run_remote_task(payload, TaskWorker(capture=CaptureMethod.SYS))
    if failure == "unexpected":
        response.products[99] = b"unexpected"
    if failure == "restore":
        output.mkdir()
    result = restoration.restore(response)
    assert result.exc_info is not None
    assert "diagnostic" in result.stdout
    assert not output.is_file()


def test_reject_workspace_escape(tmp_path):
    task = TaskWithoutPath(
        name="task",
        function=lambda: None,
        produces={"return": PathNode(path=tmp_path / "out")},
    )
    payload, _ = stage_task(task, tmp_path, InlineTransport())
    with pytest.raises(ValueError, match="workspace"):
        run_remote_task(
            replace(payload, paths=(PurePosixPath("../out"),)), TaskWorker()
        )
