"""Stage private Slurm payloads and submit direct batch jobs.

Each task receives its own private directory containing the serialized worker
invocation, bootstrap metadata and diagnostic job record. Submission commands
run under the shared Slurm RPC lock so cancellation and polling stay ordered.
"""

from __future__ import annotations

import os
import shlex
import time
from functools import partial
from pathlib import Path
from tempfile import mkdtemp
from typing import TYPE_CHECKING

from pytask import ExecutionStateUnknownError
from pytask import TaskExecutionStatus
from pytask import TaskProgress

from pytask_parallel.slurm_cli import SLURM_RPC
from pytask_parallel.slurm_cli import SlurmSubmissionError
from pytask_parallel.slurm_cli import make_job_name
from pytask_parallel.slurm_monitor import SlurmJob
from pytask_parallel.slurm_options import job_options
from pytask_parallel.slurm_recovery import remove_directory
from pytask_parallel.slurm_recovery import write_record
from pytask_parallel.workers.bootstrap import plan_launch
from pytask_parallel.workers.serialization import write_invocation

if TYPE_CHECKING:
    from pytask import PTask

    from pytask_parallel.slurm_backend import SlurmBackend


def job_environment(export: list[str] | None) -> dict[str, str]:
    """Return the environment exported to compute nodes."""
    if export is None:
        return dict(os.environ)
    missing = [key for key in export if key not in os.environ]
    if missing:
        msg = f"Slurm export variables are not set: {', '.join(missing)}."
        raise ValueError(msg)
    return {key: os.environ[key] for key in export}


def submit_task(backend: SlurmBackend, task: PTask, argument: PTask) -> SlurmJob:
    """Serialize before submission so compute nodes never read partial input."""
    environment = job_environment(backend.export)
    publish = (
        partial(backend.report_progress, task.signature)
        if backend.report_progress
        else None
    )
    if publish:
        publish(TaskProgress(TaskExecutionStatus.STAGING))
    options = job_options(task, backend.options)
    environment["PYTASK_SLURM_WORKER"] = "1"
    environment["SLURM_CPUS_PER_TASK"] = str(options.get("cpus_per_task", 1))
    launch = plan_launch(backend._prepared, backend.working_directory, environment)  # noqa: SLF001
    environment.update(launch.environment)
    directory = Path(mkdtemp(dir=backend.directory))
    name = make_job_name(directory.name, task.name)
    record = {
        "name": name,
        "task": task.name,
        "state": "SUBMITTING",
        "created_at": time.time(),
    }
    try:
        write_invocation(directory, launch.bootstrap, backend.worker, argument)
        command = shlex.join(
            [*backend.launcher, *launch.process_command, str(directory)]
        )
    except BaseException:
        remove_directory(directory)
        raise
    with SLURM_RPC:
        try:
            description = backend.monitor.client.JobSubmitDescription(
                name=name,
                script=f"#!/bin/sh\nexec {command}\n",
                working_directory=launch.bootstrap.working_directory,
                standard_output=str(directory / "job.log"),
                environment=environment,
                is_requeueable=False,
                **options,
            )
            # If the reply is lost, the unique name is the only way to find it.
            write_record(directory, record)
        except BaseException:
            remove_directory(directory)
            raise
        try:
            number = description.submit()
        except (TypeError, ValueError, SlurmSubmissionError):
            # Submission failed before a job could be queued.
            remove_directory(directory)
            raise
        except Exception as error:
            msg = (
                f"Slurm submission could not be confirmed: {error}. "
                f"Job {name!r} may still be running. Check before retrying. "
                f"Job files: {directory}"
            )
            raise ExecutionStateUnknownError(msg) from error
    job = SlurmJob(backend.monitor.client, number, directory)
    job.publish = publish
    job.report_state("SUBMITTED")
    job.running_ids = backend.running_ids
    job.notify_capacity_changed = backend.notify_capacity_changed
    job.accounting = backend.accounting
    job.record = record
    job.record_state(job_id=number, state="SUBMITTED")
    with SLURM_RPC:
        backend.monitor.jobs[job.identity] = (job, backend.grace)
    return job
