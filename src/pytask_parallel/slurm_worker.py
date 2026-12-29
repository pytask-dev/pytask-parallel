"""Run one trusted task from a private directory on a shared filesystem."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile

import cloudpickle


def run(directory: Path) -> None:
    """Publish only complete results, even if the worker is killed."""
    with (directory / "input").open("rb") as stream:
        sys.path[:] = cloudpickle.load(stream)
        worker, task = cloudpickle.load(stream)
    result = worker.run(task)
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


if __name__ == "__main__":
    run(Path(sys.argv[1]))
