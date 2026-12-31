"""Dask executor registration and lifecycle hooks."""

from __future__ import annotations

from typing import Any

from pytask_parallel.config import EXTERNAL_DASK_ERROR
from pytask_parallel.config import worker_count
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.executors.dask.adapter import create_dask_executor
from pytask_parallel.executors.dask.backend import DaskBackend
from pytask_parallel.executors.dask.config import normalize_dask_deployment

__all__ = ["DaskBackend", "create_dask_executor", "normalize_instance", "register"]


def register(config: dict[str, Any]) -> None:
    """Register the Dask executor and SSH deployment environment policy."""
    config["executors"].register(
        "dask", create_dask_executor, shared_memory=False, exclusive_process=False
    )
    register_environment_support(config, "dask:ssh", default="auto")


def normalize_instance(spec: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize named Dask executor specs, including nested SSH deployments."""
    if spec.get("type") != "dask":
        return None
    if "deployment" in spec:
        return normalize_dask_deployment(spec)
    if "client" in spec or "address" in spec:
        if "n_workers" in spec:
            raise ValueError(EXTERNAL_DASK_ERROR)
        return dict(spec)
    count = worker_count(spec.get("n_workers", "auto"))
    return {**spec, "n_workers": count}
