"""Opt-in live tests against a real Slurm cluster (run inside the submission host).

These tests require ``PYTASK_LIVE_SLURM=1``, a working ``sbatch`` command, a
writable shared path, and an installed development environment containing both
pytask and pytask-parallel. They are skipped otherwise and never touch jobs they
did not submit.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

import pytest

SHARED_PATH = os.environ.get("PYTASK_LIVE_SLURM_SHARED_PATH", "/shared")
PARTITION = os.environ.get("PYTASK_LIVE_SLURM_PARTITION", "debug")
LIVE_ENABLED = (
    os.environ.get("PYTASK_LIVE_SLURM", "").strip().lower() in {"1", "true", "yes"}
    and shutil.which("sbatch") is not None
    and shutil.which("squeue") is not None
    and Path(SHARED_PATH).is_dir()
)

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        not LIVE_ENABLED,
        reason=(
            "live Slurm tests require PYTASK_LIVE_SLURM=1 and a submission host "
            "with sbatch/squeue and a shared path"
        ),
    ),
]


def _write(root: Path, relative: str, content: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(content), encoding="utf-8")


def _cleanup_owned_jobs(root: Path) -> None:
    """Cancel jobs recorded in this test's private work directory."""
    work_dir = root / ".pytask" / "slurm"
    if not work_dir.is_dir():
        return
    job_ids: set[str] = set()
    for path in work_dir.rglob("job.json"):
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(record, dict):
            continue
        for key in ("job_id", "allocation_id"):
            value = record.get(key)
            if isinstance(value, int) and value > 0:
                job_ids.add(str(value))
    for job_id in sorted(job_ids):
        subprocess.run(  # noqa: S603
            [shutil.which("scancel") or "scancel", job_id],
            check=False,
            capture_output=True,
            timeout=10,
        )


def _run_project(
    root: Path, *, timeout: float = 90.0
) -> subprocess.CompletedProcess[str]:
    completed = subprocess.run(
        [sys.executable, "-m", "pytask"],
        cwd=root,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
        env={**os.environ, "PYTHONUTF8": "1"},
    )
    assert completed.returncode == 0, (
        f"pytask failed with {completed.returncode}\n"
        f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    )
    return completed


def _executor_config(*, persistent: bool = False) -> str:
    lines = [
        "[tool.pytask.ini_options]",
        'default_executor = "batch"',
        "max_failures = 2",
        "",
        "[tool.pytask.ini_options.experimental]",
        "execution-engine = true",
        "",
        "[tool.pytask.ini_options.executors.batch]",
        'type = "slurm"',
        'environment = "existing"',
        "n_workers = 2",
        "poll_interval = 0.2",
        "status_interval = 0.5",
        "result_timeout = 60",
        "command_timeout = 20",
        "cancel_timeout = 10",
        'work_dir = ".pytask/slurm"',
        f"partitions = {PARTITION!r}",
        'default_resources = { cpus = 1, memory = "256MiB" }',
    ]
    if persistent:
        lines.extend(
            [
                'allocation = "persistent"',
                "max_tasks_per_allocation = 2",
                "allocation_idle_timeout = 5",
                "allocation_teardown_timeout = 10",
            ]
        )
    else:
        lines.extend(["array_size = 2", "batch_window = 0.2"])
    return "\n".join(lines) + "\n"


def test_live_slurm_arrays_resources_and_products() -> None:
    with tempfile.TemporaryDirectory(
        prefix="pytask-live-slurm-", dir=SHARED_PATH
    ) as raw:
        root = Path(raw)
        _write(root, "pyproject.toml", _executor_config())
        _write(
            root,
            "task_live_slurm.py",
            """
            import os
            from pathlib import Path

            from pytask import task


            @task
            def task_a(produces=Path("a.txt")):
                produces.write_text(
                    "|".join(
                        [
                            os.uname().nodename,
                            os.environ["SLURM_JOB_ID"],
                            os.environ.get("SLURM_ARRAY_JOB_ID", ""),
                            os.environ.get("SLURM_CPUS_PER_TASK", ""),
                        ]
                    )
                )


            @task
            def task_b(produces=Path("b.txt")):
                produces.write_text(
                    "|".join(
                        [
                            os.uname().nodename,
                            os.environ["SLURM_JOB_ID"],
                            os.environ.get("SLURM_ARRAY_JOB_ID", ""),
                            os.environ.get("SLURM_CPUS_PER_TASK", ""),
                        ]
                    )
                )
            """,
        )
        try:
            _run_project(root)
            for name in ("a.txt", "b.txt"):
                host, job_id, array_id, cpus = (root / name).read_text().split("|")
                assert host in {"compute1", "compute2"}
                assert job_id
                assert array_id
                assert cpus == "1"
        finally:
            _cleanup_owned_jobs(root)


def test_live_slurm_persistent_worker_session_lifecycle() -> None:
    with tempfile.TemporaryDirectory(
        prefix="pytask-live-persist-", dir=SHARED_PATH
    ) as raw:
        root = Path(raw)
        config = (
            _executor_config(persistent=True)
            .replace(
                "max_failures = 2",
                'max_failures = 2\nhook_module = ["hooks.py"]',
            )
            .replace("n_workers = 2", "n_workers = 1")
        )
        _write(root, "pyproject.toml", config)
        _write(
            root,
            "hooks.py",
            """
            import os
            from pathlib import Path

            from pytask import hookimpl


            def _log(message):
                with Path("lifecycle.log").open("a", encoding="utf-8") as stream:
                    stream.write(f"{message}:{os.getpid()}\\n")


            def _close(pid):
                _log(f"resource_close:{pid}")


            @hookimpl
            def pytask_worker_setup(session):
                _log("worker_setup")
                session.state["count"] = 0
                session.state["pid"] = os.getpid()
                session.resources.callback(_close, os.getpid())


            @hookimpl
            def pytask_worker_task_setup(session, task):
                session.state["count"] += 1
                _log(f"task_setup:{task.base_name}:{session.state['count']}")


            @hookimpl
            def pytask_worker_task_teardown(session, task, result):
                del result
                _log(f"task_teardown:{task.base_name}:{session.state['count']}")


            @hookimpl
            def pytask_worker_teardown(session):
                _log(f"worker_teardown:{session.state['count']}")
            """,
        )
        _write(
            root,
            "task_live_persistent.py",
            """
            import os
            from pathlib import Path

            from pytask import task


            @task
            def task_a(produces=Path("a.txt")):
                produces.write_text(f"{os.environ['SLURM_JOB_ID']}:{os.getpid()}")


            @task
            def task_b(a=Path("a.txt"), produces=Path("b.txt")):
                del a
                produces.write_text(f"{os.environ['SLURM_JOB_ID']}:{os.getpid()}")
            """,
        )
        try:
            _run_project(root)
            first = (root / "a.txt").read_text()
            second = (root / "b.txt").read_text()
            assert first == second
            pid = first.split(":")[1]
            lines = (root / "lifecycle.log").read_text().splitlines()
            assert lines == [
                f"worker_setup:{pid}",
                f"task_setup:task_a:1:{pid}",
                f"task_teardown:task_a:1:{pid}",
                f"task_setup:task_b:2:{pid}",
                f"task_teardown:task_b:2:{pid}",
                f"worker_teardown:2:{pid}",
                f"resource_close:{pid}:{pid}",
            ]
        finally:
            _cleanup_owned_jobs(root)
