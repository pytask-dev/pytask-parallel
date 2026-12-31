"""Slurm executor adapter and lifecycle hooks."""

from __future__ import annotations

from pytask_parallel.executors.slurm.adapter import create_slurm_executor
from pytask_parallel.executors.slurm.adapter import register
from pytask_parallel.executors.slurm.adapter import unconfigure

__all__ = ["create_slurm_executor", "register", "unconfigure"]
