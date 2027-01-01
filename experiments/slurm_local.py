"""Measure local adapter costs with a fake controller and real payload files."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import Mock

from pytask import Task
from pytask import TaskWorker

from pytask_parallel.executors.slurm.backend import SlurmBackend
from pytask_parallel.executors.slurm.monitor import SlurmMonitor


def main(count: int = 500) -> None:
    """Time local serialization, submission and two controller snapshots."""
    with TemporaryDirectory() as directory:
        monitor = SlurmMonitor(60)
        monitor.client = Mock()
        monitor.client.JobSubmitDescription.return_value.submit.side_effect = range(
            count
        )
        backend = SlurmBackend(
            TaskWorker(), Path(directory), {}, monitor, 30, export=[]
        )
        task = Task(
            base_name="sample",
            path=Path(directory) / "task.py",
            function=json.dumps,
            attributes={"payload": bytes(65536)},
        )
        start = perf_counter()
        jobs = [backend.submit(task, task) for _ in range(count)]
        submitted = perf_counter()
        for state in ("PENDING", "RUNNING"):
            monitor.client.Jobs.load.return_value = {
                i: SimpleNamespace(
                    state=state, state_reason="Resources", name=call.kwargs["name"]
                )
                for i, call in enumerate(
                    monitor.client.JobSubmitDescription.call_args_list
                )
            }
            monitor.poll()
        elapsed = perf_counter() - submitted
        print(len(jobs), "submit", submitted - start, "polls", elapsed)  # noqa: T201
        backend.shutdown()


if __name__ == "__main__":
    main()
