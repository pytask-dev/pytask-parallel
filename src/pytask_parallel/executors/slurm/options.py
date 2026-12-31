"""Validate Slurm job options and translate task resource requests."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import Any

from pytask import get_task_resources

if TYPE_CHECKING:
    from pytask import PTask


_FIELDS = {"cpus": "cpus_per_task", "memory": "memory_per_node", "gpus": "gpus"}


def validate_job_options(options: dict[str, Any]) -> None:
    """Keep resource declarations visible to the scheduler."""
    allowed = {"partitions", "account", "qos", "time_limit"}
    for resource, field in _FIELDS.items():
        for key in (resource, field):
            if key in options:
                msg = (
                    f"Slurm option {key!r} bypasses scheduling. "
                    f"Set {resource!r} in task resources or default_resources."
                )
                raise ValueError(msg)
    if unknown := options.keys() - allowed:
        msg = f"Unknown Slurm options {sorted(unknown)}. Expected {sorted(allowed)}."
        raise ValueError(msg)
    for key in allowed & options.keys():
        value = options[key]
        if not isinstance(value, str) or not value.strip():
            msg = f"Slurm option {key!r} must be a nonempty string."
            raise ValueError(msg)


def task_resources(task: PTask) -> dict[str, Any]:
    """Read one keyword-only resource marker."""
    marks = [m for m in getattr(task, "markers", ()) if m.name == "slurm"]
    if not marks:
        return {}
    if len(marks) > 1 or marks[0].args:
        msg = "Use a single Slurm marker with keyword arguments."
        raise ValueError(msg)
    validate_job_options(marks[0].kwargs)
    return dict(marks[0].kwargs)


def job_options(task: PTask, defaults: dict[str, Any]) -> dict[str, Any]:
    """Translate resolved requests before creating job files or contacting Slurm."""
    options = defaults | task_resources(task)
    request = get_task_resources(task)
    for resource, option in _FIELDS.items():
        if amount := request.get(resource):
            # Round up to whole MiB. Slurm interprets zero as all memory.
            options[option] = (
                f"{(amount + 2**20 - 1) // 2**20}M" if resource == "memory" else amount
            )
    return options
