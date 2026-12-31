"""Slurm executor adapter and lifecycle hooks."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from types import ModuleType

    from pytask import Session

    from pytask_parallel.executors.slurm.adapter import create_slurm_executor


def _adapter() -> ModuleType:
    return importlib.import_module("pytask_parallel.executors.slurm.adapter")


def register(config: dict[str, object]) -> None:
    """Register the Slurm executor and its environment policy."""
    _adapter().register(config)


def unconfigure(session: Session) -> bool:
    """Close Slurm monitors and report whether unsettled jobs retain builds."""
    return _adapter().unconfigure(session)


def __getattr__(name: str) -> object:
    if name == "create_slurm_executor":
        value = _adapter().create_slurm_executor
        globals()[name] = value
        return value
    raise AttributeError(name)


__all__ = ["create_slurm_executor", "register", "unconfigure"]
