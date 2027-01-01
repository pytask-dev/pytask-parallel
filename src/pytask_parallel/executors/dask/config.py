"""Dask SSH deployment configuration."""

from __future__ import annotations

from typing import Any

_DASK_SSH_DEPLOYMENT_FIELDS = frozenset(
    {
        "hosts",
        "connect_options",
        "remote_python",
        "worker_options",
        "scheduler_options",
        "worker_class",
        "worker_start_timeout",
        "filesystem",
        "remote_store",
        "remote_workspace",
    }
)


def parse_dask_ssh_deployment(deployment: object) -> dict[str, Any]:
    """Validate a nested Dask SSH deployment and return its options."""
    if not isinstance(deployment, dict):
        msg = "Dask deployment must be a table with a type."
        raise TypeError(msg)
    options = dict(deployment)
    deployment_type = options.pop("type", None)
    if deployment_type != "ssh":
        msg = (
            f"Unknown Dask deployment type {deployment_type!r}. "
            "Supported deployment type: 'ssh'."
        )
        raise ValueError(msg)
    unknown = options.keys() - _DASK_SSH_DEPLOYMENT_FIELDS
    if unknown:
        msg = f"Unknown Dask SSH deployment fields: {sorted(unknown)}."
        raise ValueError(msg)
    if not options.get("hosts"):
        msg = "Dask SSH deployment requires hosts."
        raise ValueError(msg)
    return options


def normalize_dask_deployment(spec: dict[str, Any]) -> dict[str, Any]:
    """Normalize a Dask spec with a nested SSH deployment."""
    if "client" in spec or "address" in spec:
        msg = "A nested Dask deployment cannot be combined with client or address."
        raise ValueError(msg)
    deployment = parse_dask_ssh_deployment(spec.get("deployment"))
    return {**spec, "deployment": {"type": "ssh", **deployment}}
