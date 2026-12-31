"""Compatibility facade for the shared-filesystem Slurm executor.

The Slurm implementation is split by responsibility:

- :mod:`pytask_parallel.executors.slurm.cli` runs bounded CLI commands and owns
  client state.
- :mod:`pytask_parallel.executors.slurm.recovery` validates work directories and
  reconciles previous job records with the controller and accounting.
- :mod:`pytask_parallel.executors.slurm.options` translates task resources into job
  options.
- :mod:`pytask_parallel.executors.slurm.monitor` tracks job futures and controller
  state.
- :mod:`pytask_parallel.executors.slurm.submission` stages and submits individual
  jobs.
- :mod:`pytask_parallel.executors.slurm.backend` binds a resource profile to a monitor.

Public names remain importable from ``pytask_parallel.slurm`` for compatibility.
"""

from __future__ import annotations

import shutil
from time import monotonic

import cloudpickle

from pytask_parallel.executors.slurm.backend import SlurmBackend
from pytask_parallel.executors.slurm.cli import SLURM_RPC
from pytask_parallel.executors.slurm.cli import SlurmCLI
from pytask_parallel.executors.slurm.cli import SlurmCommandError
from pytask_parallel.executors.slurm.cli import SlurmDatabase
from pytask_parallel.executors.slurm.cli import SlurmJobFilter
from pytask_parallel.executors.slurm.cli import SlurmJobInfo
from pytask_parallel.executors.slurm.cli import SlurmSubmissionError
from pytask_parallel.executors.slurm.cli import _get_slurm_client
from pytask_parallel.executors.slurm.cli import _get_slurm_db
from pytask_parallel.executors.slurm.cli import _make_job_name
from pytask_parallel.executors.slurm.cli import _normalize_job_name
from pytask_parallel.executors.slurm.cli import _same_job_name
from pytask_parallel.executors.slurm.cli import configure_slurm_timeouts
from pytask_parallel.executors.slurm.cli import get_slurm_client
from pytask_parallel.executors.slurm.cli import get_slurm_db
from pytask_parallel.executors.slurm.cli import make_job_name
from pytask_parallel.executors.slurm.cli import normalize_job_name
from pytask_parallel.executors.slurm.cli import reset_slurm_client
from pytask_parallel.executors.slurm.cli import same_job_name
from pytask_parallel.executors.slurm.monitor import _MAX_STATUS_INTERVAL
from pytask_parallel.executors.slurm.monitor import _PROGRESS
from pytask_parallel.executors.slurm.monitor import SlurmJob
from pytask_parallel.executors.slurm.monitor import SlurmMonitor
from pytask_parallel.executors.slurm.monitor import _StatusObservation
from pytask_parallel.executors.slurm.options import _FIELDS
from pytask_parallel.executors.slurm.options import job_options
from pytask_parallel.executors.slurm.options import task_resources
from pytask_parallel.executors.slurm.options import validate_job_options
from pytask_parallel.executors.slurm.recovery import FAILED_STATES
from pytask_parallel.executors.slurm.recovery import TERMINAL_STATES
from pytask_parallel.executors.slurm.recovery import PriorJob
from pytask_parallel.executors.slurm.recovery import RecordMeta
from pytask_parallel.executors.slurm.recovery import _check_records
from pytask_parallel.executors.slurm.recovery import _history_ids
from pytask_parallel.executors.slurm.recovery import _history_names
from pytask_parallel.executors.slurm.recovery import _history_rows
from pytask_parallel.executors.slurm.recovery import _record_created_at
from pytask_parallel.executors.slurm.recovery import _unfinished_records
from pytask_parallel.executors.slurm.recovery import _work_dir_components
from pytask_parallel.executors.slurm.recovery import check_previous_jobs
from pytask_parallel.executors.slurm.recovery import ensure_private_directory
from pytask_parallel.executors.slurm.recovery import history
from pytask_parallel.executors.slurm.recovery import read_job_record
from pytask_parallel.executors.slurm.recovery import read_regular_bytes
from pytask_parallel.executors.slurm.recovery import remove_directory
from pytask_parallel.executors.slurm.recovery import validate_work_dir
from pytask_parallel.executors.slurm.recovery import write_record
from pytask_parallel.executors.slurm.submission import SubmissionLimiter
from pytask_parallel.executors.slurm.submission import job_environment
from pytask_parallel.executors.slurm.submission import submit_task
from pytask_parallel.workers.bootstrap import plan_launch

_RPC = SLURM_RPC
_read_job_record = read_job_record
_read_regular_bytes = read_regular_bytes
_FAILURES = FAILED_STATES
_TERMINAL = TERMINAL_STATES
_write_record = write_record
_remove_directory = remove_directory
_ensure_private_directory = ensure_private_directory
_history = history

__all__ = [
    "FAILED_STATES",
    "SLURM_RPC",
    "TERMINAL_STATES",
    "_FAILURES",
    "_FIELDS",
    "_MAX_STATUS_INTERVAL",
    "_PROGRESS",
    "_RPC",
    "_TERMINAL",
    "PriorJob",
    "RecordMeta",
    "SlurmBackend",
    "SlurmCLI",
    "SlurmCommandError",
    "SlurmDatabase",
    "SlurmJob",
    "SlurmJobFilter",
    "SlurmJobInfo",
    "SlurmMonitor",
    "SlurmSubmissionError",
    "SubmissionLimiter",
    "_StatusObservation",
    "_check_records",
    "_ensure_private_directory",
    "_get_slurm_client",
    "_get_slurm_db",
    "_history",
    "_history_ids",
    "_history_names",
    "_history_rows",
    "_make_job_name",
    "_normalize_job_name",
    "_read_job_record",
    "_read_regular_bytes",
    "_record_created_at",
    "_remove_directory",
    "_same_job_name",
    "_unfinished_records",
    "_work_dir_components",
    "_write_record",
    "check_previous_jobs",
    "cloudpickle",
    "configure_slurm_timeouts",
    "ensure_private_directory",
    "get_slurm_client",
    "get_slurm_db",
    "history",
    "job_environment",
    "job_options",
    "make_job_name",
    "monotonic",
    "normalize_job_name",
    "plan_launch",
    "read_job_record",
    "read_regular_bytes",
    "remove_directory",
    "reset_slurm_client",
    "same_job_name",
    "shutil",
    "submit_task",
    "task_resources",
    "validate_job_options",
    "validate_work_dir",
    "write_record",
]
