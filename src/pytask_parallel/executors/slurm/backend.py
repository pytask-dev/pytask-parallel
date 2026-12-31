"""Orchestrate one Slurm resource profile around the shared monitor."""

from __future__ import annotations

from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING
from typing import Any

from pytask import Capacity
from pytask import Resources

from pytask_parallel.executors.slurm.recovery import ensure_private_directory
from pytask_parallel.executors.slurm.submission import SubmissionLimiter
from pytask_parallel.executors.slurm.submission import SubmissionQueue
from pytask_parallel.executors.slurm.submission import submit_task

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Sequence

    from pytask import PTask
    from pytask import TaskProgress
    from pytask import TaskWorker

    from pytask_parallel.environments.manager import PreparedRuntime
    from pytask_parallel.environments.manager import RuntimeHandle
    from pytask_parallel.executors.slurm.monitor import SlurmJob
    from pytask_parallel.executors.slurm.monitor import SlurmMonitor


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
        max_submissions: int | None = None,
        submission_window: float = 60.0,
        min_submission_interval: float = 0.0,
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
        limiter = SubmissionLimiter(
            max_submissions=max_submissions,
            window=submission_window,
            min_interval=min_submission_interval,
        )
        self._queue: SubmissionQueue | None = (
            SubmissionQueue(self, limiter)
            if max_submissions is not None or min_submission_interval > 0
            else None
        )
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
        if self._queue is not None:
            self._queue.close()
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

    def _admin_client(self) -> Any:  # noqa: ANN401
        return getattr(self.monitor, "client", None)

    def inspect_jobs(self, *, accounting: bool | None = None) -> dict[str, Any]:
        """Inspect job records below this backend's work directory."""
        from pytask_parallel.executors.slurm.admin import inspect_jobs  # noqa: PLC0415

        return inspect_jobs(
            self.directory,
            client=self._admin_client(),
            accounting=self.accounting if accounting is None else accounting,
        )

    def reconcile(
        self,
        *,
        action: str = "report",
        accounting: bool | None = None,
    ) -> dict[str, Any]:
        """Classify and optionally clean or archive records safely."""
        from pytask_parallel.executors.slurm.admin import reconcile_jobs  # noqa: PLC0415

        return reconcile_jobs(
            self.directory,
            client=self._admin_client(),
            accounting=self.accounting if accounting is None else accounting,
            action=action,
        )

    def cancel_jobs(
        self,
        selectors: Sequence[str | int],
        *,
        all_jobs: bool = False,
        dry_run: bool = False,
        yes: bool = False,
        accounting: bool | None = None,
    ) -> dict[str, Any]:
        """Cancel recorded jobs after controller ownership and name verification."""
        from pytask_parallel.executors.slurm.admin import cancel_jobs  # noqa: PLC0415

        return cancel_jobs(
            self.directory,
            [str(selector) for selector in selectors],
            all_jobs=all_jobs,
            dry_run=dry_run,
            yes=yes,
            client=self._admin_client(),
            accounting=self.accounting if accounting is None else accounting,
        )
