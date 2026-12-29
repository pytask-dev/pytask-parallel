"""Measure submission overhead on an isolated Slurm installation."""

import argparse
import os
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from pytask_parallel.slurm_cli import SlurmCLI


def benchmark(count: int, *, array: bool) -> None:
    """Compare equal numbers of tiny jobs, checking each output."""
    client = SlurmCLI()
    with TemporaryDirectory(dir=Path.cwd()) as directory:
        root = Path(directory)
        start = time.monotonic()
        numbers = []
        for i in range(1 if array else count):
            job = client.JobSubmitDescription(
                name="pytask-benchmark",
                working_directory=directory,
                standard_output=str(root / f"job-{i}.log"),
                script=f'#!/bin/sh\ntouch "done-${{SLURM_ARRAY_TASK_ID:-{i}}}"\n',
                array=f"0-{count - 1}%2" if array else None,
                time_limit="00:01:00",
                environment=dict(os.environ),
            )
            numbers.append(job.submit())
        submitted = time.monotonic()
        while not all((root / f"done-{i}").exists() for i in range(count)):
            if time.monotonic() - start > 120:  # noqa: PLR2004
                raise TimeoutError(numbers)
            time.sleep(0.5)
        print(numbers, "submit", submitted - start, "outputs", time.monotonic() - start)  # noqa: T201


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, required=True, choices=range(2, 17))
    args = parser.parse_args()
    benchmark(args.jobs, array=False)
    benchmark(args.jobs, array=True)
