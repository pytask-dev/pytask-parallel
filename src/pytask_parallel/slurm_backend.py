"""Orchestrate one Slurm resource profile around the shared monitor."""

from __future__ import annotations

from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING
from typing import Any

from pytask import Capacity
from pytask import Resources

from pytask_parallel.slurm_recovery import ensure_private_directory
from pytask_parallel.slurm_submission import submit_task

if TYPE_CHECKING:
    from collections.abc import Callable

    from pytask import PTask
    from pytask import TaskProgress
    from pytask import TaskWorker

    from pytask_parallel.environments.manager import PreparedRuntime
    from pytask_parallel.environments.manager import RuntimeHandle
    from pytask_parallel.slurm_monitor import SlurmJob
    from pytask_parallel.slurm_monitor import SlurmMonitor


class SlurmBackend:
    """Bind one resource profile to a shared monitor."""

    def __init__(  # noqa: PLR0913
        self,
        worker: TaskWorker,
        directory: Path,
        options: dict[str, Any],
        monitor: SlurmMonitor,
        grace: float,
        *,
        accounting: bool = False,
        notify_capacity_changed: Callable[[], None] | None = None,
        report_progress: Callable[[str, TaskProgress], None] | None = None,
        export: list[str] | None = None,
        launcher: list[str] | None = None,
        working_directory: Path | None = None,
        runtime: RuntimeHandle | None = None,
    ) -> None:
        self.accounting = accounting
        self.report_progress = report_progress
        self.notify_capacity_changed = notify_capacity_changed
        self.export = export
        self.launcher = launcher or []
        self.runtime = runtime
        self._prepared: PreparedRuntime | None = None
        self.worker = worker
        self.directory = directory
        self.options = options
        self.grace = grace
        self.working_directory = Path(
            working_directory if working_directory is not None else Path.cwd()
        ).resolve()
        self.running_ids: set[int | str] = set()
        self._lock = Lock()
        self._closed = False
        self.monitor = monitor
        monitor.acquire()

    def initialize(self) -> None:
        """Prepare shared storage and any lazy runtime before submissions."""
        if self.runtime is not None:
            self._prepared = self.runtime.prepare()
        ensure_private_directory(self.directory)
        self.monitor.initialize()

    def submit(self, task: PTask, argument: PTask) -> SlurmJob:
        """Serialize before submission so compute nodes never read partial input."""
        return submit_task(self, task, argument)

    def shutdown(self) -> None:
        """Release this route's interest in the monitor."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self.monitor.release()

    def capacity(self, n_workers: int, max_pending: int | None) -> Capacity:
        """Free pending slots for running jobs while retaining their worker slots.

        ``len`` of the shared set is atomic under the interpreter GIL; no
        iteration occurs here.
        """
        if max_pending is None:
            return Capacity.fixed(n_workers)
        limit = min(n_workers, max_pending + len(self.running_ids))
        return Capacity(Resources(n_workers), Resources(limit))
