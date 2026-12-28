"""Submit equal waves through three executor paths on a disposable cluster."""

from __future__ import annotations

import argparse
import os
import time
from functools import partial
from pathlib import Path
from tempfile import mkdtemp

from pytask import Task
from pytask import TaskWorker

from experiments.slurm_arrays import ArrayExecutor


def _work(path: Path, delay: float) -> None:
    time.sleep(delay)
    index = os.environ.get("SLURM_ARRAY_TASK_ID")
    number = os.environ["SLURM_JOB_ID"]
    if index:
        number = f"{os.environ['SLURM_ARRAY_JOB_ID']}_{index}"
    path.write_text(number)


def compare(count: int, mode: str) -> None:
    """Check that every output belongs to the expected future."""
    root = Path(mkdtemp(dir=Path.cwd()))
    tasks = [
        Task(
            base_name=f"case_{i}",
            path=Path(__file__),
            function=partial(_work, root / str(i), 0.25),
        )
        for i in range(count)
    ]
    executor = ArrayExecutor(root, TaskWorker(), count, 0 if mode == "single" else 0.05)
    start = time.monotonic()
    jobs = (
        executor.submit_many(tasks)
        if mode == "explicit"
        else [executor.submit(t) for t in tasks]
    )
    for i, job in enumerate(jobs):
        result = job.result(timeout=90)
        if result.exc_info or (root / str(i)).read_text() != job.identity:
            raise RuntimeError(job.identity, result.exc_info, root)
    elapsed = time.monotonic() - start
    executor.shutdown()
    print(  # noqa: T201
        mode,
        root,
        "batches",
        [n for _, n, _ in executor.calls],
        "rpc_ms",
        round(1000 * sum(t for _, _, t in executor.calls), 2),
        "elapsed",
        round(elapsed, 3),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, required=True, choices=range(2, 17))
    parser.add_argument("--reverse", action="store_true")
    args = parser.parse_args()
    modes = ["single", "buffered", "explicit"]
    for variant in reversed(modes) if args.reverse else modes:
        compare(args.jobs, variant)
