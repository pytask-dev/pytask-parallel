"""Isolated local executor adapter and compatibility exports."""

from __future__ import annotations

from pytask_parallel.executors.isolated.adapter import create_isolated_executor
from pytask_parallel.executors.isolated.adapter import normalize_instance
from pytask_parallel.executors.isolated.adapter import prepare_post_parse
from pytask_parallel.executors.isolated.adapter import register
from pytask_parallel.executors.isolated.executor import IsolatedBackend
from pytask_parallel.executors.isolated.executor import _worker_launch_prefix

__all__ = [
    "IsolatedBackend",
    "_worker_launch_prefix",
    "create_isolated_executor",
    "normalize_instance",
    "prepare_post_parse",
    "register",
]
