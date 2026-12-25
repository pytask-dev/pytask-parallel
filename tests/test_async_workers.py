from __future__ import annotations

import pytest
from pytask import ExitCode
from pytask import TaskOutcome
from pytask import build


@pytest.mark.parametrize("backend", ["threads", "processes"])
def test_worker_awaits_before_transferring_products(tmp_path, backend):
    (tmp_path / "task_async.py").write_text("""
import asyncio
from pathlib import Path
from typing import Annotated
from pytask import PickleNode

async def task_create() -> Annotated[int, PickleNode(path=Path("data.pkl"))]:
    await asyncio.sleep(0)
    return 42

def task_check(value=PickleNode(path=Path("data.pkl"))):
    assert value == 42

async def task_fail():
    await asyncio.sleep(0)
    raise ValueError("worker coroutine failed")
""")
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        parallel_backend=backend,
        n_workers=2,
    )
    assert session.exit_code == ExitCode.FAILED
    assert {
        report.task.name.split("::")[-1]: report.outcome
        for report in session.execution_reports
    } == {
        "task_create": TaskOutcome.SUCCESS,
        "task_check": TaskOutcome.SUCCESS,
        "task_fail": TaskOutcome.FAIL,
    }
    error = next(
        r.exc_info for r in session.execution_reports if r.outcome == TaskOutcome.FAIL
    )
    assert error is not None
    assert str(error[1]) == "worker coroutine failed"
