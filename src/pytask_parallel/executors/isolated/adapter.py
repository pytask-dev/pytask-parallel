"""Register and configure the local isolated executor."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING
from typing import Any

from pytask import Capacity

from pytask_parallel.config import worker_count
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.environments.manager import resolve_runtime
from pytask_parallel.event_loop import EventLoopRunner
from pytask_parallel.executors.isolated.executor import IsolatedBackend
from pytask_parallel.orchestration import Executor
from pytask_parallel.orchestration import OrchestratedBackend

if TYPE_CHECKING:
    from collections.abc import Callable

    from pytask import Session
    from pytask import TaskWorker


def register(config: dict[str, Any]) -> None:
    """Register the isolated executor and its per-build environment policy."""
    register_environment_support(config, "isolated", default="auto")
    config["executors"].register(
        "isolated",
        create_isolated_executor,
        shared_memory=False,
        exclusive_process=True,
    )


def prepare_post_parse(config: dict[str, Any]) -> None:
    """Route a top-level isolated executor through the named-executor path."""
    if (
        not config.get("_named_executors")
        and config.get("executor") == "isolated"
        and not (config["pdb"] or config["trace"])
    ):
        config["default_executor"] = "default"
        config["_named_executors"] = {
            "default": {
                "type": "isolated",
                "n_workers": config["n_workers"],
            }
        }


def normalize_instance(spec: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize a named isolated executor specification."""
    if spec.get("type") != "isolated":
        return None
    count = worker_count(spec.get("n_workers", "auto"))
    if "startup_timeout" in spec:
        timeout = spec["startup_timeout"]
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            msg = f"Expected startup_timeout to be a positive number, got {timeout!r}."
            raise ValueError(msg)
    return {**spec, "n_workers": count}


def create_isolated_executor(  # noqa: PLR0913
    session: Session,
    *,
    worker: TaskWorker,
    notify_capacity_changed: Callable[[], None] | None = None,  # noqa: ARG001
    n_workers: int | str | None = None,
    environment: str | None = None,
    startup_timeout: float = 30.0,
) -> Executor[OrchestratedBackend]:
    """Configure isolated worker processes without preparing anything eagerly."""
    value = (
        n_workers if n_workers is not None else session.config.get("n_workers", "auto")
    )
    limit = worker_count(value)
    handle = resolve_runtime(session.config, environment)
    backend = IsolatedBackend(
        handle,
        session.config["root"],
        worker,
        limit,
        startup_timeout=startup_timeout,
    )
    if "_remote_runner" not in session.config:
        session.config["_remote_runner"] = EventLoopRunner("pytask-remote")
    return Executor(
        OrchestratedBackend(
            backend,
            session.config["_remote_runner"],
            session.config["root"],
            None,
        ),
        Capacity.fixed(limit),
    )
