"""Execute one invocation from a private directory on a shared filesystem."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile

import cloudpickle

from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.bootstrap import initialize_worker


def publish_result(directory: Path, result: object) -> None:
    """Publish only complete results, even if the worker is killed."""
    temp_path = None
    try:
        with NamedTemporaryFile(
            mode="wb", dir=directory, prefix=".result.", suffix=".tmp", delete=False
        ) as temporary:
            temp_path = Path(temporary.name)
            cloudpickle.dump(result, temporary)
            temporary.flush()
            os.fsync(temporary.fileno())
        temp_path.replace(directory / "result")
    except BaseException:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise


def run(directory: Path) -> None:
    """Initialize before importing task-specific types or deserializing input."""
    directory = directory.resolve()
    initialize_worker(WorkerBootstrap.read(directory))
    with (directory / "input").open("rb") as stream:
        invocation, argument = cloudpickle.load(stream)
    publish_result(directory, invocation(argument))


if __name__ == "__main__":
    run(Path(sys.argv[1]))
