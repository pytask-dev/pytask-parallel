"""Shared wire types for isolated worker processes."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class WorkerFailure:
    """A protocol or runtime failure raised outside a task's TaskResult."""

    error_type: str
    message: str
    traceback: str
