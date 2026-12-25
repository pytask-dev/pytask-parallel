"""Configure pytask."""

from __future__ import annotations

import os
from typing import Any

from pytask import hookimpl
from pytask import is_experimental_execution

from pytask_parallel import adapters
from pytask_parallel import execute
from pytask_parallel import logging
from pytask_parallel.backends import ParallelBackend


@hookimpl
def pytask_parse_config(config: dict[str, Any]) -> None:
    """Parse the configuration."""
    __tracebackhide__ = True

    if config["n_workers"] == "auto":
        cpu_count = os.cpu_count() or 1
        config["n_workers"] = max(cpu_count - 1, 1)

    if is_experimental_execution(config):
        backend = config["parallel_backend"]
        if isinstance(backend, ParallelBackend):
            backend = backend.value
        if backend == "none" and config["n_workers"] > 1:
            backend = "loky"
        config["parallel_backend"] = backend
        if backend != "none":
            config["executor"] = backend
        return

    try:
        config["parallel_backend"] = ParallelBackend(config["parallel_backend"])
    except ValueError:
        msg = (
            f"Invalid value for 'parallel_backend'. Got {config['parallel_backend']}. "
            f"Choose one of {', '.join([e.value for e in ParallelBackend])}."
        )
        raise ValueError(msg) from None

    # If more than one worker is used, and no backend is set, use loky.
    if config["n_workers"] > 1 and config["parallel_backend"] == ParallelBackend.NONE:
        config["parallel_backend"] = ParallelBackend.LOKY

    config["delay"] = 0.1


@hookimpl(trylast=True)
def pytask_post_parse(config: dict[str, Any]) -> None:
    """Register the parallel backend if debugging is not enabled."""
    if is_experimental_execution(config):
        adapters.register_executors(config)
        config["pm"].register(adapters)
        if config["pdb"] or config["trace"]:
            config["executor"] = "sequential"
        elif (
            not (config["dry_run"] or config["explain"])
            and config["parallel_backend"] != "none"
        ):
            config["pm"].register(logging)
        return

    # Keep simulations on the coordinator so no user task is submitted.
    if config["pdb"] or config["trace"] or config["dry_run"] or config["explain"]:
        return

    if config["parallel_backend"] == ParallelBackend.NONE:
        return

    # Register parallel execute and logging hook.
    config["pm"].register(execute)
    config["pm"].register(logging)
