"""Compatibility entry point for Slurm jobs queued before the bootstrap split."""

from __future__ import annotations

import sys
from pathlib import Path

import cloudpickle

from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.bootstrap import initialize_worker
from pytask_parallel.workers.process import publish_result


def run(directory: Path) -> None:
    """Read the former two-pickle format for already submitted jobs."""
    directory = directory.resolve()
    with (directory / "input").open("rb") as stream:
        header = cloudpickle.load(stream)
        if isinstance(header, list):
            bootstrap = WorkerBootstrap(
                "legacy", tuple(header), {}, str(Path.cwd()), replace_paths=True
            )
        else:
            bootstrap = WorkerBootstrap(
                "legacy", tuple(header["sys_path"]), header["source_map"], header["cwd"]
            )
        initialize_worker(bootstrap)
        worker, task = cloudpickle.load(stream)
    result = worker.run(task)
    if result.exc_info is not None and bootstrap.source_map:
        from pytask_parallel.workers.invocation import remap_trace  # noqa: PLC0415

        remap_trace(result.exc_info[2], bootstrap.source_map)
    publish_result(directory, result)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
