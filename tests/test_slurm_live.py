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
import time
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


def _recorded_job_ids(root: Path) -> set[str]:
    work_dir = root / ".pytask" / "slurm"
    job_ids: set[str] = set()
    if not work_dir.is_dir():
        return job_ids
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
    return job_ids


def _project_slurm_jobs(
    root: Path, since: str, *, array: bool = False
) -> dict[str, tuple[str, str]]:
    sacct = shutil.which("sacct") or "sacct"
    completed = subprocess.run(  # noqa: S603
        [
            sacct,
            "--array",
            "--allocations",
            "-S",
            since,
            "-n",
            "-P",
            "-o",
            "JobID,JobName,State,WorkDir",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )
    jobs: dict[str, tuple[str, str]] = {}
    for line in completed.stdout.splitlines():
        fields = line.strip().split("|")
        if len(fields) < 4:
            continue
        job_id, name, state, work_dir = fields[:4]
        if not job_id or "." in job_id or work_dir != str(root):
            continue
        base, separator, element = job_id.partition("_")
        is_element = bool(separator) and base.isdecimal() and element.isdecimal()
        if array:
            if not is_element:
                continue
        elif not job_id.isdecimal() or separator:
            continue
        jobs[job_id] = (name, state.split("+", 1)[0])
    return jobs


def _wait_completed_project_jobs(  # noqa: PLR0913
    root: Path,
    since: str,
    *,
    expected: int,
    name_contains: str,
    array: bool = False,
    timeout: float = 45.0,
) -> dict[str, tuple[str, str]]:
    deadline = time.monotonic() + timeout
    while True:
        jobs = _project_slurm_jobs(root, since, array=array)
        matched = {
            job_id: details
            for job_id, details in jobs.items()
            if name_contains in details[0]
        }
        if len(matched) == expected and all(
            state == "COMPLETED" for _, state in matched.values()
        ):
            return matched
        if time.monotonic() >= deadline:
            pytest.fail(
                f"Slurm accounting did not record {expected} completed jobs "
                f"containing {name_contains!r}: {jobs}"
            )
        time.sleep(0.5)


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
        since = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(time.time() - 2))
        try:
            _run_project(root)
            _wait_completed_project_jobs(
                root,
                since,
                expected=2,
                name_contains="task_live_slurm",
                array=True,
            )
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
        since = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(time.time() - 2))
        try:
            _run_project(root)
            _wait_completed_project_jobs(
                root, since, expected=1, name_contains="-worker"
            )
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


def test_live_slurm_external_cancellation_records_cancelled_job() -> None:
    with tempfile.TemporaryDirectory(
        prefix="pytask-live-cancel-", dir=SHARED_PATH
    ) as raw:
        root = Path(raw)
        _write(root, "pyproject.toml", _executor_config())
        _write(
            root,
            "task_live_cancel.py",
            """
            import os
            import time
            from pathlib import Path

            from pytask import task


            @task
            def task_long(produces=Path("done.txt")):
                Path("started.txt").write_text(
                    f"{os.environ['SLURM_JOB_ID']}|{os.getpid()}", encoding="utf-8"
                )
                time.sleep(120)
                produces.write_text("unexpected", encoding="utf-8")
            """,
        )
        process = subprocess.Popen(
            [sys.executable, "-m", "pytask"],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env={**os.environ, "PYTHONUTF8": "1"},
        )
        job_id = ""
        try:
            started = root / "started.txt"
            deadline = time.monotonic() + 45
            while not started.is_file() and time.monotonic() < deadline:
                if process.poll() is not None:
                    output = process.stdout.read() if process.stdout else ""
                    pytest.fail(f"pytask exited before task started: {output}")
                time.sleep(0.2)
            assert started.is_file(), "Slurm task never started"
            recorded = _recorded_job_ids(root)
            assert recorded, "no Slurm job record was written"
            job_id = min(recorded)
            scancel = shutil.which("scancel") or "scancel"
            subprocess.run(  # noqa: S603
                [scancel, job_id],
                check=False,
                capture_output=True,
                timeout=15,
            )
            try:
                output, _ = process.communicate(timeout=60)
            except subprocess.TimeoutExpired:
                process.kill()
                output, _ = process.communicate(timeout=15)
                pytest.fail(f"pytask did not settle after scancel: {output}")
            assert process.returncode != 0, output
            sacct = shutil.which("sacct") or "sacct"
            deadline = time.monotonic() + 30
            states: list[str] = []
            while time.monotonic() < deadline:
                completed = subprocess.run(  # noqa: S603
                    [sacct, "-j", job_id, "-n", "-P", "-o", "JobID,State"],
                    check=False,
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                states = [
                    line.strip().split("|")[1].split("+", 1)[0]
                    for line in completed.stdout.splitlines()
                    if "|" in line
                ]
                if states and all(state.startswith("CANCELLED") for state in states):
                    break
                time.sleep(0.5)
            assert states
            assert all(state.startswith("CANCELLED") for state in states), states
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=15)
            if job_id:
                subprocess.run(  # noqa: S603
                    [shutil.which("scancel") or "scancel", job_id],
                    check=False,
                    capture_output=True,
                    timeout=10,
                )
            _cleanup_owned_jobs(root)
