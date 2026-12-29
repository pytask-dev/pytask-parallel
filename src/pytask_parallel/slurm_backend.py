"""Orchestrate one Slurm resource profile around the shared monitor."""

from __future__ import annotations

from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING
from typing import Any

from pytask import Capacity
from pytask import Resources

from pytask_parallel.slurm_recovery import ensure_private_directory
from pytask_parallel.slurm_submission import SubmissionLimiter
from pytask_parallel.slurm_submission import SubmissionManager
from pytask_parallel.slurm_submission import job_environment
from pytask_parallel.slurm_submission import new_job
from pytask_parallel.slurm_submission import send_group
from pytask_parallel.slurm_submission import settle_group_error
from pytask_parallel.slurm_submission import stage_task
from pytask_parallel.slurm_submission import submit_task

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Sequence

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
        array_size: int = 1,
        batch_window: float = 0.05,
        array_concurrency: int | None = None,
        max_submissions: int | None = None,
        submission_window: float = 60.0,
        min_submission_interval: float = 0.0,
        max_pending_arrays: int | None = None,
        allocation: str = "per_task",
        max_tasks_per_allocation: int | None = None,
        allocation_idle_timeout: float = 300.0,
        allocation_teardown_timeout: float = 10.0,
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
        self.array_size = array_size
        self.batch_window = batch_window
        self.array_concurrency = array_concurrency
        self.max_pending_arrays = max_pending_arrays
        self.allocation = allocation
        self.max_tasks_per_allocation = max_tasks_per_allocation
        self.allocation_idle_timeout = allocation_idle_timeout
        self.allocation_teardown_timeout = allocation_teardown_timeout
        self._submission_uncertain: str | None = None
        self._manager: SubmissionManager | None = None
        self._persistent: Any = None
        limiter = SubmissionLimiter(
            max_submissions=max_submissions,
            window=submission_window,
            min_interval=min_submission_interval,
        )
        if allocation == "persistent":
            import pytask_parallel.slurm_persistent as persistent  # noqa: PLC0415

            self._persistent = persistent.PersistentManager(
                self,
                max_tasks=max_tasks_per_allocation,
                idle_timeout=allocation_idle_timeout,
                teardown_timeout=allocation_teardown_timeout,
                limiter=limiter,
            )
        elif (
            array_size > 1 or max_submissions is not None or min_submission_interval > 0
        ):
            self._manager = SubmissionManager(
                self,
                array_size=array_size,
                batch_window=batch_window,
                array_concurrency=array_concurrency,
                max_pending_arrays=max_pending_arrays,
                limiter=limiter,
            )
        monitor.acquire()

    def initialize(self) -> None:
        """Prepare shared storage and any lazy runtime before submissions."""
        if self.runtime is not None:
            self._prepared = self.runtime.prepare()
        ensure_private_directory(self.directory)
        self.monitor.initialize()

    def _environment(self) -> dict[str, str]:
        """Return the environment exported to compute nodes."""
        return job_environment(self.export)

    def _stage(
        self, task: PTask, argument: PTask
    ) -> tuple[
        Path,
        dict[str, Any],
        dict[str, str],
        Any,
        Callable[[TaskProgress], None] | None,
    ]:
        """Serialize a task payload and return its staging metadata."""
        return stage_task(self, task, argument)

    def _new_job(
        self, directory: Path, publish: Callable[[TaskProgress], None] | None
    ) -> SlurmJob:
        """Create an incomplete job future bound to one staged directory."""
        return new_job(self, directory, publish)

    def submit(self, task: PTask, argument: PTask) -> SlurmJob:
        """Serialize before submission and dispatch through the configured mode."""
        return submit_task(self, task, argument)

    def _settle_group_error(self, jobs: list[SlurmJob], error: BaseException) -> None:
        """Settle a batch of futures after a definite submission failure."""
        settle_group_error(jobs, error)

    def _send_group(self, jobs: Sequence[SlurmJob]) -> str:
        """Submit one job or array group and settle its futures."""
        return send_group(self, jobs)

    def flush(self) -> None:
        """Submit buffered tasks now, respecting safety for all modes."""
        if self._manager is not None:
            self._manager.flush()
        elif self._persistent is not None:
            self._persistent.flush()

    def shutdown(self) -> None:
        """Release this route's interest in the monitor."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        if self._manager is not None:
            self._manager.close()
        if self._persistent is not None:
            self._persistent.close()
        close = getattr(self.runtime, "close", None)
        if callable(close):
            close()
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
        from pytask_parallel.slurm_admin import inspect_jobs  # noqa: PLC0415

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
        from pytask_parallel.slurm_admin import reconcile_jobs  # noqa: PLC0415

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
        from pytask_parallel.slurm_admin import cancel_jobs  # noqa: PLC0415

        return cancel_jobs(
            self.directory,
            [str(selector) for selector in selectors],
            all_jobs=all_jobs,
            dry_run=dry_run,
            yes=yes,
            client=self._admin_client(),
            accounting=self.accounting if accounting is None else accounting,
        )
