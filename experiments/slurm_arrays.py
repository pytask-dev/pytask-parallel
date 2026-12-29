"""Experimental single-profile executor for disposable Slurm clusters only."""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
from concurrent.futures import Future
from concurrent.futures import wait
from itertools import groupby
from pathlib import Path
from queue import Empty
from queue import Queue
from tempfile import mkdtemp
from threading import Event
from threading import Thread
from time import monotonic
from typing import TYPE_CHECKING

from pytask import Capacity
from pytask import ExecutionStateUnknownError

from pytask_parallel.slurm import SlurmJob
from pytask_parallel.slurm import job_options
from pytask_parallel.slurm_cli import SlurmCLI
from pytask_parallel.workers.bootstrap import plan_launch
from pytask_parallel.workers.serialization import write_invocation

if TYPE_CHECKING:
    from collections.abc import Collection
    from collections.abc import Sequence

    from pytask import PTask
    from pytask import TaskResult
    from pytask import TaskWorker


class Element(SlurmJob):
    """One admission slot, result directory and cancellation request per task."""

    def __init__(self, client: SlurmCLI, root: Path, task: PTask) -> None:
        options = job_options(task, {})
        super().__init__(client, 0, Path(mkdtemp(dir=root)))
        self.options = options
        self.priority = tuple(
            m.name for m in task.markers if m.name in ("try_first", "try_last")
        )
        self.index: int | None = None
        self.name = ""
        self.stop = Event()
        self.stop_sent = False

    @property
    def identity(self) -> str:
        """Use the array master and element index, never a derived numeric ID."""
        return str(self.number) if self.index is None else f"{self.number}_{self.index}"

    def cancel(self) -> bool:
        """Only the submission thread decides whether the job reached Slurm."""
        self.stop.set()
        self.requested = True
        if self.cancel_since is None:
            self.cancel_since = monotonic()
        return self.cancelled()

    def cancel_before_submit(self) -> bool:
        """Drop buffered work without making a controller request."""
        if not self.stop.is_set():
            return False
        Future.cancel(self)
        self.set_running_or_notify_cancel()
        return True

    def fail(self, reason: str, *, unknown: bool = False) -> None:
        """Identify the affected element, even after controller purge."""
        super().fail(f"{self.identity}: {reason}", unknown=unknown)

    def request_stop(self) -> None:
        """Only call after confirming the unique name in a controller snapshot."""
        if self.stop.is_set() and not self.stop_sent:
            timeout = getattr(self.client, "cancel_timeout", 10)
            if not isinstance(timeout, (int, float)) or isinstance(timeout, bool):
                timeout = 10
            try:
                subprocess.run(  # noqa: S603
                    ["scancel", self.identity],  # noqa: S607
                    check=True,
                    timeout=timeout,
                )
            except Exception as error:  # noqa: BLE001
                self.cancel_error = str(error)
                return
            self.stop_sent = True
            self.cancel_error = None


def _waiting(indices: str, index: int) -> bool:
    """Match one element against grouped pending rows such as 1,3-5:2%2."""
    for part in indices.partition("%")[0].split(","):
        range_text, _, step_text = part.partition(":")
        if step_text and (not step_text.isdecimal() or int(step_text) <= 0):
            continue
        step = int(step_text) if step_text else 1
        left, separator, right = range_text.partition("-")
        if not left.isdecimal():
            continue
        if separator:
            if not right.isdecimal():
                continue
            start, end = int(left), int(right)
        else:
            start = end = int(left)
        if start <= index <= end and (index - start) % step == 0:
            return True
    return False


class ArrayExecutor:
    """Compare single submissions, windowed batching and explicit ready lists."""

    def __init__(
        self, root: Path, worker: TaskWorker, size: int, window: float = 0.05
    ) -> None:
        if size < 1 or window < 0:
            raise ValueError((size, window))
        self.client = SlurmCLI()
        self.root = root.resolve()
        self.launch = plan_launch(None, self.root, os.environ)
        self.worker = worker
        self.size = size
        self.window = window
        self.pending: set[Element] = set()
        self.queue: Queue[Element | list[Element] | None] = Queue()
        self.active: list[Element] = []
        self.uncertain: str | None = None
        self.calls: list[tuple[int, int, float]] = []
        self.thread = Thread(target=self._run, daemon=True)
        self.thread.start()

    def capacity(self) -> Capacity:
        """Count buffered elements against the same budget as submitted jobs."""
        return Capacity.fixed(self.size)

    def _stage(self, task: PTask) -> Element:
        job = Element(self.client, self.root, task)
        try:
            write_invocation(job.directory, self.launch.bootstrap, self.worker, task)
        except BaseException:
            shutil.rmtree(job.directory, ignore_errors=True)
            raise
        return job

    def submit(self, task: PTask) -> Element:
        """Accept only tasks already admitted by pytask."""
        job = self._stage(task)
        self.pending.add(job)
        self.queue.put(job)
        return job

    def submit_many(self, tasks: Sequence[PTask]) -> list[Element]:
        """Experimental comparison only. The caller supplies one ready wave."""
        self.pending = {job for job in self.pending if not job.done()}
        if len(tasks) + len(self.pending) > self.size:
            raise ValueError(len(tasks))
        jobs = [self._stage(task) for task in tasks]
        self.pending.update(jobs)
        self.queue.put(jobs)
        return jobs

    def shutdown(self, pending: Collection[Future[TaskResult]] = (), /) -> None:
        """Drain every element, including the last partial batch."""
        wait([*pending, *self.pending])
        self.queue.put(None)
        self.thread.join()

    def _run(self) -> None:
        while True:
            try:
                item = self.queue.get(timeout=0.1)
            except Empty:
                item = []
            if item is None:
                return
            jobs = item if isinstance(item, list) else self._collect(item)
            for _, group in groupby(jobs, key=lambda j: (j.options, j.priority)):
                batch = [job for job in group if not job.cancel_before_submit()]
                if batch:
                    self._send(batch)
            if self.active:
                self._poll()

    def _collect(self, first: Element) -> list[Element]:
        deadline = monotonic() + self.window
        jobs = [first]
        while len(jobs) < self.size and self.window:
            try:
                item = self.queue.get(timeout=max(0, deadline - monotonic()))
            except Empty:
                break
            if isinstance(item, list):
                jobs.extend(item)
                break
            if item is not None:
                jobs.append(item)
        return jobs

    def _send(self, jobs: list[Element]) -> None:
        if self.uncertain:
            for job in jobs:
                job.set_exception(ExecutionStateUnknownError(self.uncertain))
            return
        name = f"pt-array-{jobs[0].directory.name}"
        array = len(jobs) > 1
        script = ["#!/bin/sh", 'case "${SLURM_ARRAY_TASK_ID:-1}" in']
        for index, job in enumerate(jobs, 1):
            script.append(f"{index}) dir={shlex.quote(str(job.directory))} ;;")
        command = shlex.join(self.launch.process_command)
        script.extend(
            [
                "*) exit 2 ;;",
                "esac",
                f'exec {command} "$dir" >"$dir/job.log" 2>&1',
            ]
        )
        options = {"time_limit": "00:02:00", "cpus_per_task": 1} | jobs[0].options
        try:
            description = self.client.JobSubmitDescription(
                name=name,
                working_directory=str(self.root),
                array=f"1-{len(jobs)}" if array else None,
                script="\n".join(script) + "\n",
                is_requeueable=False,
                environment=dict(
                    os.environ,
                    PYTASK_SLURM_WORKER="1",
                    SLURM_CPUS_PER_TASK=str(options["cpus_per_task"]),
                ),
                **options,
            )
            start = monotonic()
            number = description.submit()
            self.calls.append((number, len(jobs), monotonic() - start))
        except Exception as error:  # noqa: BLE001
            self.uncertain = f"{name}: {error}"
            for job in jobs:
                job.set_exception(ExecutionStateUnknownError(self.uncertain))
            return
        for index, job in enumerate(jobs, 1):
            job.number = number
            job.index = index if array else None
            job.name = name
            self.active.append(job)

    def _poll(self) -> None:
        try:
            rows = self.client.Jobs.load()
            states = {}
            grouped = {}
            for number, row in rows.items():
                if row.array_tasks_waiting:
                    grouped[row.name, row.array_id] = row.array_tasks_waiting
                else:
                    key = (row.name, row.array_id or number, row.array_task_id)
                    states[key] = row.state
        except Exception as error:  # noqa: BLE001
            for job in self.active:
                job.unavailable(error, 10)
        else:
            for job in self.active:
                state = states.get((job.name, job.number, job.index))
                waiting = grouped.get((job.name, job.number), "")
                if state is None and job.index and _waiting(waiting, job.index):
                    state = "PENDING"
                try:
                    if state in ("PENDING", "RUNNING"):
                        job.request_stop()
                    job.update(state, 10)
                except Exception as error:  # noqa: BLE001
                    job.fail(str(error), unknown=not job.completed)
        self.active = [job for job in self.active if not job.done()]
