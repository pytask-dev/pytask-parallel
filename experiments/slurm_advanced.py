"""Measure local Slurm adapter overhead for arrays, throttling and persistent reuse.

This script uses a fake controller and real private payload/result files. It never
submits to Slurm, sleeps for rate limits or measures compute-node startup. The
persistent mode simulates an idle worker that processes one task per wave.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any
from typing import cast

import cloudpickle
from pytask import Task
from pytask import TaskResult
from pytask import TaskWorker

from pytask_parallel.slurm import SlurmBackend
from pytask_parallel.slurm import SlurmMonitor
from pytask_parallel.slurm import SubmissionLimiter

_MIN_ARRAY_SIZE = 2


class FakeClient:
    """A minimal in-memory controller with executable submission descriptions."""

    def __init__(self) -> None:
        self.next_id = 1000
        self.submissions: list[dict[str, Any]] = []
        self.rows: dict[int | str, SimpleNamespace] = {}

    def JobSubmitDescription(self, **kwargs: object) -> SimpleNamespace:  # noqa: N802
        """Record a submission description and return its fake sbatch result."""
        self.submissions.append(dict(kwargs))
        return SimpleNamespace(submit=lambda: self._submit(kwargs))

    def _submit(self, kwargs: dict[str, Any]) -> int:
        number = self.next_id
        self.next_id += 1
        name = str(kwargs.get("name", ""))
        array = kwargs.get("array")
        if array:
            count = int(str(array).split("%")[0].split("-")[1])
            for index in range(1, count + 1):
                self.rows[f"{number}_{index}"] = SimpleNamespace(
                    name=name,
                    state="RUNNING",
                    state_reason=None,
                    array_id=number,
                    array_task_id=index,
                    array_tasks_waiting=None,
                )
        else:
            self.rows[number] = SimpleNamespace(
                name=name,
                state="RUNNING",
                state_reason=None,
                array_id=None,
                array_task_id=None,
                array_tasks_waiting=None,
            )
        return number

    @property
    def Jobs(self) -> SimpleNamespace:  # noqa: N802
        """Provide the small ``Jobs.load`` surface used by the monitor."""
        return SimpleNamespace(load=lambda **_kwargs: dict(self.rows))


def _result(index: int) -> TaskResult:
    return TaskResult(
        carry_over_products={},
        warning_reports=[],
        exc_info=None,
        stdout=str(index),
        stderr="",
    )


def _make_task(root: Path, index: int) -> Task:
    return Task(
        base_name=f"case_{index}",
        path=root / "task.py",
        function=json.dumps,
        attributes={"payload": bytes(65536)},
    )


def _collect(jobs: list[Any]) -> None:
    for job in jobs:
        value = job.result(timeout=0).stdout
        if not value.isdigit():
            msg = f"Unexpected benchmark result for {job.identity}."
            raise RuntimeError(msg)


def _complete_jobs(jobs: list[Any], client: FakeClient) -> None:
    for index, job in enumerate(jobs):
        job.directory.mkdir(parents=True, exist_ok=True)
        (job.directory / "result").write_bytes(cloudpickle.dumps(_result(index)))
        if job.record.get("kind") == "persistent_task":
            continue
        if job.index is None:
            client.rows[job.number].state = "COMPLETED"
        else:
            client.rows[f"{job.number}_{job.index}"].state = "COMPLETED"


def _measure_per_task(tasks: int, payload: int = 64) -> dict[str, Any]:
    del payload
    with TemporaryDirectory() as directory:
        root = Path(directory)
        client = FakeClient()
        monitor = SlurmMonitor(60)
        monitor.client = cast("Any", client)
        backend = SlurmBackend(
            TaskWorker(),
            root,
            {},
            monitor,
            30,
            export=[],
        )
        start = time.perf_counter()
        jobs = []
        for index in range(tasks):
            task = _make_task(root, index)
            jobs.append(backend.submit(task, task))
        submitted = time.perf_counter()
        _complete_jobs(jobs, client)
        monitor.poll()
        _collect(jobs)
        collected = time.perf_counter()
        backend.shutdown()
        return {
            "mode": "per_task",
            "tasks": tasks,
            "submissions": len(client.submissions),
            "submit_seconds": submitted - start,
            "collect_seconds": collected - submitted,
            "total_seconds": collected - start,
        }


def _measure_array(tasks: int, array_size: int) -> dict[str, Any]:
    with TemporaryDirectory() as directory:
        root = Path(directory)
        client = FakeClient()
        monitor = SlurmMonitor(60)
        monitor.client = cast("Any", client)
        backend = SlurmBackend(
            TaskWorker(),
            root,
            {},
            monitor,
            30,
            export=[],
            array_size=array_size,
            batch_window=10.0,
        )
        start = time.perf_counter()
        jobs = []
        for index in range(tasks):
            task = _make_task(root, index)
            jobs.append(backend.submit(task, task))
        backend.flush()
        submitted = time.perf_counter()
        _complete_jobs(jobs, client)
        monitor.poll()
        _collect(jobs)
        collected = time.perf_counter()
        backend.shutdown()
        return {
            "mode": "array_batched",
            "tasks": tasks,
            "array_size": array_size,
            "submissions": len(client.submissions),
            "submit_seconds": submitted - start,
            "collect_seconds": collected - submitted,
            "total_seconds": collected - start,
        }


def _measure_persistent(tasks: int, workers: int) -> dict[str, Any]:
    with TemporaryDirectory() as directory:
        root = Path(directory)
        client = FakeClient()
        monitor = SlurmMonitor(60)
        monitor.client = cast("Any", client)
        backend = SlurmBackend(
            TaskWorker(),
            root,
            {},
            monitor,
            30,
            export=[],
            allocation="persistent",
            max_tasks_per_allocation=None,
            allocation_idle_timeout=300.0,
        )
        start = time.perf_counter()
        submitted_count = 0
        for start_index in range(0, tasks, workers):
            wave = min(workers, tasks - start_index)
            jobs = []
            for offset in range(wave):
                task = _make_task(root, start_index + offset)
                jobs.append(backend.submit(task, task))
            _complete_jobs(jobs, client)
            monitor.poll()
            _collect(jobs)
            submitted_count += wave
        total = time.perf_counter()
        allocations = list(backend._persistent._allocations)  # noqa: SLF001
        for allocation in allocations:
            if allocation.directory.exists():
                (allocation.directory / "stopped").write_text(
                    json.dumps({"reason": "stopped", "tasks_completed": 0, "time": 0}),
                    encoding="utf-8",
                )
        backend.shutdown()
        return {
            "mode": "persistent_simulated",
            "tasks": submitted_count,
            "workers": workers,
            "allocation_submissions": len(client.submissions),
            "allocations_created": len(allocations),
            "total_seconds": total - start,
        }


def _measure_throttle(tasks: int) -> dict[str, Any]:
    now = [0.0]
    limiter = SubmissionLimiter(
        max_submissions=4,
        window=10.0,
        min_interval=0.0,
        clock=lambda: now[0],
    )
    start = time.perf_counter()
    for _ in range(tasks):
        delay = limiter.delay()
        now[0] += delay
        limiter.record()
    elapsed_wall = time.perf_counter() - start
    return {
        "mode": "throttle_simulated_clock",
        "tasks": tasks,
        "submission_window_seconds": now[0],
        "limiter_wall_seconds": elapsed_wall,
    }


def run_benchmarks(
    *, tasks: int = 64, array_size: int = 8, workers: int = 4
) -> dict[str, Any]:
    """Run all simulated measurements and return JSON-serializable results."""
    if tasks < 1 or array_size < _MIN_ARRAY_SIZE or workers < 1:
        msg = "tasks >= 1, array_size >= 2 and workers >= 1 are required."
        raise ValueError(msg)
    return {
        "note": (
            "Local simulated measurements only: fake controller, real local "
            "payload/result files, no Slurm jobs and no sleeping thresholds."
        ),
        "results": [
            _measure_per_task(tasks),
            _measure_array(tasks, array_size),
            _measure_throttle(tasks),
            _measure_persistent(tasks, workers),
        ],
    }


def main() -> None:
    """Parse command-line options and print benchmark results as JSON."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks", type=int, default=64)
    parser.add_argument("--array-size", type=int, default=8)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    print(  # noqa: T201
        json.dumps(
            run_benchmarks(
                tasks=args.tasks,
                array_size=args.array_size,
                workers=args.workers,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
