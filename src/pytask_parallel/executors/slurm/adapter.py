"""Register and configure the experimental Slurm executor."""

from __future__ import annotations

from functools import partial
from math import isfinite
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.config import expand_configured_path
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.environments.manager import resolve_runtime
from pytask_parallel.event_loop import EventLoopRunner
from pytask_parallel.executors.slurm.backend import SlurmBackend
from pytask_parallel.executors.slurm.cli import configure_slurm_timeouts
from pytask_parallel.executors.slurm.cli import reset_slurm_client
from pytask_parallel.executors.slurm.monitor import SlurmMonitor
from pytask_parallel.executors.slurm.options import validate_job_options
from pytask_parallel.executors.slurm.recovery import check_previous_jobs
from pytask_parallel.executors.slurm.recovery import validate_work_dir
from pytask_parallel.orchestration import Executor
from pytask_parallel.orchestration import OrchestratedBackend

if TYPE_CHECKING:
    from collections.abc import Callable

    from pytask import Session
    from pytask import TaskProgress
    from pytask import TaskWorker

_MIN_SLURM_POLL_INTERVAL = 0.001


def register(config: dict[str, Any]) -> None:
    """Register the Slurm executor and its per-build environment policy."""
    register_environment_support(
        config, "slurm", default="auto", work_dir_option="work_dir"
    )
    config["executors"].register(
        "slurm",
        create_slurm_executor,
        progress_notifications=True,
        shared_memory=False,
        exclusive_process=True,
    )


def unconfigure(session: Session) -> bool:
    """Close Slurm monitors and report whether unsettled jobs retain builds."""
    monitors = session.config.pop("_slurm_monitors", {}) or {}
    for monitor in monitors.values():
        monitor.close()
    for monitor in monitors.values():
        monitor.fail_pending("Slurm coordinator unconfigured")
    has_unsettled_jobs = any(
        monitor.has_unsettled_jobs() for monitor in monitors.values()
    )
    session.config.pop("_slurm_checked", None)
    session.config.pop("_slurm_reconcile", None)
    session.config.pop("_slurm_timeouts", None)
    reset_slurm_client()
    return has_unsettled_jobs


def _remote_runner(session: Session) -> EventLoopRunner:
    if "_remote_runner" not in session.config:
        session.config["_remote_runner"] = EventLoopRunner("pytask-remote")
    return session.config["_remote_runner"]


def create_slurm_executor(  # noqa: C901, PLR0912, PLR0913, PLR0915
    session: Session,
    *,
    worker: TaskWorker,
    n_workers: int = 4,
    poll_interval: float = 10,
    status_interval: float = 60,
    result_timeout: float = 300,
    command_timeout: float = 60,
    cancel_timeout: float = 10,
    work_dir: str = ".pytask/slurm",
    accounting: bool = False,
    max_pending: int | None = None,
    notify_capacity_changed: Callable[[], None] | None = None,
    report_progress: Callable[[str, TaskProgress], None] | None = None,
    export: list[str] | None = None,
    launcher: list[str] | None = None,
    environment: str | None = None,
    max_submissions: int | None = None,
    submission_window: float = 60.0,
    min_submission_interval: float = 0.0,
    reconcile: str = "check",
    **job_defaults: object,
) -> Executor[OrchestratedBackend]:
    """Bind a named Slurm resource profile to a shared-filesystem worker."""
    if type(n_workers) is not int or n_workers <= 0:
        msg = "Slurm n_workers must be a positive integer."
        raise ValueError(msg)
    if not all(
        type(v) in (float, int) and isfinite(v) and v > 0
        for v in (poll_interval, result_timeout)
    ):
        msg = "Slurm poll_interval and result_timeout must be positive finite seconds."
        raise ValueError(msg)
    if poll_interval < _MIN_SLURM_POLL_INTERVAL:
        msg = (
            f"Slurm poll_interval must be at least {_MIN_SLURM_POLL_INTERVAL} seconds."
        )
        raise ValueError(msg)
    if not all(
        type(v) in (float, int) and isfinite(v) and v > 0
        for v in (command_timeout, cancel_timeout)
    ):
        msg = (
            "Slurm command_timeout and cancel_timeout must be positive finite seconds."
        )
        raise ValueError(msg)
    if (
        type(status_interval) not in (float, int)
        or not isfinite(status_interval)
        or status_interval < 0
    ):
        msg = "Slurm status_interval must be a nonnegative finite number of seconds."
        raise ValueError(msg)
    if not isinstance(work_dir, str) or not work_dir.strip():
        msg = "Slurm work_dir must be a nonempty string."
        raise ValueError(msg)
    if max_pending is not None and (type(max_pending) is not int or max_pending < 1):
        msg = "Slurm max_pending must be a positive integer."
        raise ValueError(msg)
    if max_submissions is not None and (
        type(max_submissions) is not int or max_submissions < 1
    ):
        msg = "Slurm max_submissions must be a positive integer or null."
        raise ValueError(msg)
    if (
        type(submission_window) not in (float, int)
        or not isfinite(submission_window)
        or submission_window <= 0
    ):
        msg = "Slurm submission_window must be a positive finite number of seconds."
        raise ValueError(msg)
    if (
        type(min_submission_interval) not in (float, int)
        or not isfinite(min_submission_interval)
        or min_submission_interval < 0
    ):
        msg = (
            "Slurm min_submission_interval must be a nonnegative finite number "
            "of seconds."
        )
        raise ValueError(msg)
    if reconcile not in ("check", "clean"):
        msg = "Slurm reconcile must be 'check' or 'clean'."
        raise ValueError(msg)
    validate_job_options(job_defaults)
    for value in (export, launcher):
        if value is not None and (
            not isinstance(value, list)
            or not all(isinstance(item, str) and item for item in value)
        ):
            msg = "Slurm export and launcher must be lists of nonempty strings."
            raise ValueError(msg)
    if type(accounting) is not bool:
        msg = "Slurm accounting must be a boolean."
        raise ValueError(msg)
    timeouts = (command_timeout, cancel_timeout)
    configured_timeouts = session.config.setdefault("_slurm_timeouts", timeouts)
    if configured_timeouts != timeouts:
        msg = (
            "Slurm profiles in one build must use the same command_timeout and "
            "cancel_timeout settings."
        )
        raise ValueError(msg)
    configured_directory = expand_configured_path(work_dir, session.config["root"])
    validate_work_dir(configured_directory)
    directory = configured_directory.resolve()
    checked = session.config.setdefault("_slurm_checked", {})
    reconciles = session.config.setdefault("_slurm_reconcile", {})
    if directory in checked:
        if checked[directory] != accounting:
            msg = (
                f"Slurm profiles sharing work_dir {directory!s} must use the same "
                f"accounting setting: {checked[directory]} != {accounting}."
            )
            raise ValueError(msg)
        if reconciles.get(directory, "check") != reconcile:
            msg = (
                f"Slurm profiles sharing work_dir {directory!s} must use the same "
                "reconcile setting."
            )
            raise ValueError(msg)
    else:
        configure_slurm_timeouts(*timeouts)
        if reconcile != "check":
            check_previous_jobs(directory, accounting=accounting, reconcile=reconcile)
        else:
            check_previous_jobs(directory, accounting=accounting)
        checked[directory] = accounting
        reconciles[directory] = reconcile
    monitors = session.config.setdefault("_slurm_monitors", {})
    monitor_key = (poll_interval, status_interval)
    if monitor_key not in monitors:
        monitors[monitor_key] = SlurmMonitor(poll_interval, status_interval)
    runtime = resolve_runtime(session.config, environment)
    backend = SlurmBackend(
        worker,
        directory,
        job_defaults,
        monitors[monitor_key],
        result_timeout,
        accounting=accounting,
        report_progress=report_progress,
        notify_capacity_changed=notify_capacity_changed
        if max_pending is not None and max_pending < n_workers
        else None,
        export=export,
        launcher=launcher,
        working_directory=session.config["root"],
        runtime=runtime,
        max_submissions=max_submissions,
        submission_window=submission_window,
        min_submission_interval=min_submission_interval,
    )
    return Executor(
        OrchestratedBackend(
            backend, _remote_runner(session), session.config["root"], None
        ),
        partial(backend.capacity, n_workers, max_pending),
    )
