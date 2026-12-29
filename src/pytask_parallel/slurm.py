"""Compatibility facade for the shared-filesystem Slurm executor.

The Slurm implementation is split by responsibility:

- :mod:`pytask_parallel.slurm_cli` runs bounded CLI commands and owns client state.
- :mod:`pytask_parallel.slurm_recovery` validates work directories and reconciles
  previous job records with the controller and accounting.
- :mod:`pytask_parallel.slurm_options` translates task resources into job options.
- :mod:`pytask_parallel.slurm_arrays` resolves array elements and builds scripts.
- :mod:`pytask_parallel.slurm_monitor` tracks job futures and controller state.
- :mod:`pytask_parallel.slurm_submission` stages, buffers and submits jobs.
- :mod:`pytask_parallel.slurm_backend` binds a resource profile to a monitor.

Public names remain importable from ``pytask_parallel.slurm`` for compatibility.
"""

from __future__ import annotations

import shutil
from time import monotonic

import cloudpickle

from pytask_parallel.slurm_arrays import array_row_identity
from pytask_parallel.slurm_arrays import array_rows
from pytask_parallel.slurm_arrays import array_script
from pytask_parallel.slurm_arrays import find_array_row
from pytask_parallel.slurm_arrays import find_array_state
from pytask_parallel.slurm_arrays import waiting_matches
from pytask_parallel.slurm_backend import SlurmBackend
from pytask_parallel.slurm_cli import SLURM_RPC
from pytask_parallel.slurm_cli import SlurmCLI
from pytask_parallel.slurm_cli import SlurmCommandError
from pytask_parallel.slurm_cli import SlurmDatabase
from pytask_parallel.slurm_cli import SlurmJobFilter
from pytask_parallel.slurm_cli import SlurmJobInfo
from pytask_parallel.slurm_cli import SlurmSubmissionError
from pytask_parallel.slurm_cli import _get_slurm_client
from pytask_parallel.slurm_cli import _get_slurm_db
from pytask_parallel.slurm_cli import _make_job_name
from pytask_parallel.slurm_cli import _normalize_job_name
from pytask_parallel.slurm_cli import _same_job_name
from pytask_parallel.slurm_cli import configure_slurm_timeouts
from pytask_parallel.slurm_cli import get_slurm_client
from pytask_parallel.slurm_cli import get_slurm_db
from pytask_parallel.slurm_cli import make_job_name
from pytask_parallel.slurm_cli import normalize_job_name
from pytask_parallel.slurm_cli import reset_slurm_client
from pytask_parallel.slurm_cli import same_job_name
from pytask_parallel.slurm_monitor import _MAX_STATUS_INTERVAL
from pytask_parallel.slurm_monitor import _PROGRESS
from pytask_parallel.slurm_monitor import SlurmJob
from pytask_parallel.slurm_monitor import SlurmMonitor
from pytask_parallel.slurm_monitor import _StatusObservation
from pytask_parallel.slurm_options import _FIELDS
from pytask_parallel.slurm_options import job_options
from pytask_parallel.slurm_options import task_resources
from pytask_parallel.slurm_options import validate_job_options
from pytask_parallel.slurm_recovery import FAILED_STATES
from pytask_parallel.slurm_recovery import TERMINAL_STATES
from pytask_parallel.slurm_recovery import PriorJob
from pytask_parallel.slurm_recovery import RecordMeta
from pytask_parallel.slurm_recovery import _check_records
from pytask_parallel.slurm_recovery import _history_ids
from pytask_parallel.slurm_recovery import _history_names
from pytask_parallel.slurm_recovery import _history_rows
from pytask_parallel.slurm_recovery import _record_created_at
from pytask_parallel.slurm_recovery import _unfinished_records
from pytask_parallel.slurm_recovery import _work_dir_components
from pytask_parallel.slurm_recovery import check_previous_jobs
from pytask_parallel.slurm_recovery import ensure_private_directory
from pytask_parallel.slurm_recovery import history
from pytask_parallel.slurm_recovery import history_array
from pytask_parallel.slurm_recovery import read_job_record
from pytask_parallel.slurm_recovery import read_regular_bytes
from pytask_parallel.slurm_recovery import record_meta
from pytask_parallel.slurm_recovery import remove_directory
from pytask_parallel.slurm_recovery import stopped_state
from pytask_parallel.slurm_recovery import validate_work_dir
from pytask_parallel.slurm_recovery import write_record
from pytask_parallel.slurm_submission import StagedSubmission
from pytask_parallel.slurm_submission import SubmissionLimiter
from pytask_parallel.slurm_submission import SubmissionManager
from pytask_parallel.slurm_submission import canonical
from pytask_parallel.slurm_submission import job_environment
from pytask_parallel.slurm_submission import new_job
from pytask_parallel.slurm_submission import send_group
from pytask_parallel.slurm_submission import settle_group_error
from pytask_parallel.slurm_submission import stage_task
from pytask_parallel.slurm_submission import submit_task
from pytask_parallel.workers.bootstrap import plan_launch

_RPC = SLURM_RPC
_FAILURES = FAILED_STATES
_TERMINAL = TERMINAL_STATES
_array_row_identity = array_row_identity
_array_rows = array_rows
_array_script = array_script
_find_array_row = find_array_row
_find_array_state = find_array_state
_waiting_matches = waiting_matches
_PriorJob = PriorJob
_RecordMeta = RecordMeta
_record_meta = record_meta
_ensure_private_directory = ensure_private_directory
_remove_directory = remove_directory
_read_regular_bytes = read_regular_bytes
_read_job_record = read_job_record
_write_record = write_record
_history = history
_history_array = history_array
_SubmissionManager = SubmissionManager
_StagedSubmission = StagedSubmission
_canonical = canonical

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
    "StagedSubmission",
    "SubmissionLimiter",
    "SubmissionManager",
    "_PriorJob",
    "_RecordMeta",
    "_StagedSubmission",
    "_StatusObservation",
    "_SubmissionManager",
    "_array_row_identity",
    "_array_rows",
    "_array_script",
    "_canonical",
    "_check_records",
    "_ensure_private_directory",
    "_find_array_row",
    "_find_array_state",
    "_get_slurm_client",
    "_get_slurm_db",
    "_history",
    "_history_array",
    "_history_ids",
    "_history_names",
    "_history_rows",
    "_make_job_name",
    "_normalize_job_name",
    "_read_job_record",
    "_read_regular_bytes",
    "_record_created_at",
    "_record_meta",
    "_remove_directory",
    "_same_job_name",
    "_unfinished_records",
    "_waiting_matches",
    "_work_dir_components",
    "_write_record",
    "array_row_identity",
    "array_rows",
    "array_script",
    "canonical",
    "check_previous_jobs",
    "cloudpickle",
    "configure_slurm_timeouts",
    "ensure_private_directory",
    "find_array_row",
    "find_array_state",
    "get_slurm_client",
    "get_slurm_db",
    "history",
    "history_array",
    "job_environment",
    "job_options",
    "make_job_name",
    "monotonic",
    "new_job",
    "normalize_job_name",
    "plan_launch",
    "read_job_record",
    "read_regular_bytes",
    "record_meta",
    "remove_directory",
    "reset_slurm_client",
    "same_job_name",
    "send_group",
    "settle_group_error",
    "shutil",
    "stage_task",
    "stopped_state",
    "submit_task",
    "task_resources",
    "validate_job_options",
    "validate_work_dir",
    "waiting_matches",
    "write_record",
]
