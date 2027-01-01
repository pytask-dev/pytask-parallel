"""Opt-in live tests for real isolated worker processes.

These tests launch the current interpreter as isolated worker processes through
``pytask.build`` rather than mocked backends. They are skipped unless
``PYTASK_LIVE_LOCAL_ISOLATED=1`` is set and do not require network access.
"""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
import time
from typing import TYPE_CHECKING

import pytest

from tests._process import process_is_alive

if TYPE_CHECKING:
    from pathlib import Path

LIVE_ENABLED = os.environ.get("PYTASK_LIVE_LOCAL_ISOLATED", "").strip().lower() in {
    "1",
    "true",
    "yes",
}

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        not LIVE_ENABLED,
        reason="set PYTASK_LIVE_LOCAL_ISOLATED=1 to run live isolated tests",
    ),
]


def _write(root: Path, relative: str, content: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(content), encoding="utf-8")


def _run(root: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "pytask"],
        cwd=root,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
        check=False,
        env={**os.environ, "PYTHONUTF8": "1"},
    )


def test_live_isolated_worker_reuses_process_and_cleans_up(
    tmp_path: Path,
) -> None:
    _write(
        tmp_path,
        "pyproject.toml",
        """
        [tool.pytask.ini_options]
        default_executor = "iso"

        [tool.pytask.ini_options.experimental]
        execution-engine = true

        [tool.pytask.ini_options.executors.iso]
        type = "isolated"
        n_workers = 1
        environment = "existing"
        startup_timeout = 30.0
        """,
    )
    _write(
        tmp_path,
        "task_live.py",
        """
        import os
        from pathlib import Path

        from pytask import task


        @task
        def task_one(produces=Path("one.txt")):
            produces.write_text(str(os.getpid()))


        @task
        def task_two(one=Path("one.txt"), produces=Path("two.txt")):
            del one
            produces.write_text(str(os.getpid()))
        """,
    )
    completed = _run(tmp_path)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    first = int((tmp_path / "one.txt").read_text())
    second = int((tmp_path / "two.txt").read_text())
    assert first == second
    assert first != os.getpid()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and process_is_alive(first):
        time.sleep(0.05)
    assert not process_is_alive(first)


def test_live_isolated_crashed_worker_is_replaced(tmp_path: Path) -> None:
    _write(
        tmp_path,
        "pyproject.toml",
        """
        [tool.pytask.ini_options]
        default_executor = "iso"

        [tool.pytask.ini_options.experimental]
        execution-engine = true

        [tool.pytask.ini_options.executors.iso]
        type = "isolated"
        n_workers = 1
        environment = "existing"
        startup_timeout = 30.0
        """,
    )
    _write(
        tmp_path,
        "task_crash.py",
        """
        import os
        from pathlib import Path

        from pytask import mark, task


        @mark.try_first
        @task
        def task_crash():
            Path("crash_pid.txt").write_text(str(os.getpid()))
            os._exit(23)


        @task
        def task_after_crash(produces=Path("after_pid.txt")):
            produces.write_text(str(os.getpid()))
        """,
    )
    completed = _run(tmp_path)
    assert completed.returncode == 1
    output = completed.stdout + completed.stderr
    assert "exited with code 23" in output
    crash_pid = (tmp_path / "crash_pid.txt").read_text()
    after_pid = (tmp_path / "after_pid.txt").read_text()
    assert crash_pid != after_pid
