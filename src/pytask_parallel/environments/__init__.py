"""Reusable environment and source provisioning for remote executors."""

from __future__ import annotations

import importlib
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "DEFAULT_RECENT_GRACE": (
        "pytask_parallel.environments.management",
        "DEFAULT_RECENT_GRACE",
    ),
    "ProvisioningError": (
        "pytask_parallel.environments.errors",
        "ProvisioningError",
    ),
    "LeaseInfo": ("pytask_parallel.environments.store", "LeaseInfo"),
    "CacheEntry": ("pytask_parallel.environments.management", "CacheEntry"),
    "CleanEntry": ("pytask_parallel.environments.management", "CleanEntry"),
    "CleanPolicy": ("pytask_parallel.environments.management", "CleanPolicy"),
    "CleanReport": ("pytask_parallel.environments.management", "CleanReport"),
    "DiagnosticCheck": (
        "pytask_parallel.environments.management",
        "DiagnosticCheck",
    ),
    "DoctorReport": ("pytask_parallel.environments.management", "DoctorReport"),
    "EnvironmentEntry": (
        "pytask_parallel.environments.management",
        "EnvironmentEntry",
    ),
    "Inspection": ("pytask_parallel.environments.management", "Inspection"),
    "LockEntry": ("pytask_parallel.environments.management", "LockEntry"),
    "LogEntry": ("pytask_parallel.environments.management", "LogEntry"),
    "PreparationReport": (
        "pytask_parallel.environments.management",
        "PreparationReport",
    ),
    "PrepareEntry": ("pytask_parallel.environments.management", "PrepareEntry"),
    "ProjectConfig": ("pytask_parallel.environments.management", "ProjectConfig"),
    "SourceEntry": ("pytask_parallel.environments.management", "SourceEntry"),
    "StoreInventory": (
        "pytask_parallel.environments.management",
        "StoreInventory",
    ),
    "TempEntry": ("pytask_parallel.environments.management", "TempEntry"),
    "WorkerProbe": ("pytask_parallel.environments.management", "WorkerProbe"),
    "clean": ("pytask_parallel.environments.management", "clean"),
    "clean_store": ("pytask_parallel.environments.management", "clean_store"),
    "doctor": ("pytask_parallel.environments.management", "doctor"),
    "inspect_environment": (
        "pytask_parallel.environments.management",
        "inspect_environment",
    ),
    "inspect_target": (
        "pytask_parallel.environments.management",
        "inspect_target",
    ),
    "list_inventory": (
        "pytask_parallel.environments.management",
        "list_inventory",
    ),
    "load_environment_config": (
        "pytask_parallel.environments.management",
        "load_environment_config",
    ),
    "parse_duration": (
        "pytask_parallel.environments.management",
        "parse_duration",
    ),
    "parse_size": ("pytask_parallel.environments.management", "parse_size"),
    "prepare_environments": (
        "pytask_parallel.environments.management",
        "prepare_environments",
    ),
    "probe_environment": (
        "pytask_parallel.environments.management",
        "probe_environment",
    ),
    "replace_spec_store": (
        "pytask_parallel.environments.management",
        "replace_spec_store",
    ),
    "run_doctor": ("pytask_parallel.environments.management", "run_doctor"),
}

__all__ = [
    "DEFAULT_RECENT_GRACE",
    "CacheEntry",
    "CleanEntry",
    "CleanPolicy",
    "CleanReport",
    "DiagnosticCheck",
    "DoctorReport",
    "EnvironmentEntry",
    "Inspection",
    "LeaseInfo",
    "LockEntry",
    "LogEntry",
    "PreparationReport",
    "PrepareEntry",
    "ProjectConfig",
    "ProvisioningError",
    "SourceEntry",
    "StoreInventory",
    "TempEntry",
    "WorkerProbe",
    "clean",
    "clean_store",
    "doctor",
    "inspect_environment",
    "inspect_target",
    "list_inventory",
    "load_environment_config",
    "parse_duration",
    "parse_size",
    "prepare_environments",
    "probe_environment",
    "replace_spec_store",
    "run_doctor",
]


def __getattr__(name: str) -> Any:  # noqa: ANN401
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_name, attribute = target
    value = getattr(importlib.import_module(module_name), attribute)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
