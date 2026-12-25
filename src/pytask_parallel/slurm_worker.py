"""Run one trusted task from a private directory on a shared filesystem."""

from __future__ import annotations

import sys
from pathlib import Path

import cloudpickle


def run(directory: Path) -> None:
    """Publish only complete results, even if the worker is killed."""
    with (directory / "input").open("rb") as stream:
        sys.path[:] = cloudpickle.load(stream)
        worker, task = cloudpickle.load(stream)
    result = worker.run(task)
    temporary = directory / "result.tmp"
    with temporary.open("wb") as stream:
        cloudpickle.dump(result, stream)
    temporary.replace(directory / "result")


if __name__ == "__main__":
    run(Path(sys.argv[1]))
