"""Configure pytask."""

from __future__ import annotations

import os
from typing import Any

from pytask import hookimpl
from pytask import is_experimental_execution

from pytask_parallel import execute
from pytask_parallel import logging
from pytask_parallel.backends import ParallelBackend

EXTERNAL_DASK_ERROR = "Remove n_workers when using a Dask client or address."


def worker_count(value: int | str) -> int:
    """Resolve auto or a positive worker count from Click, TOML or Python."""
    if value == "auto":
        return max((os.cpu_count() or 1) - 1, 1)
    if isinstance(value, str) and value.isdecimal():
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        msg = f"Expected a positive worker count or 'auto', got {value!r}."
        raise ValueError(msg)
    return value


def _convert_worker_count(value: Any, _layer: str) -> Any:  # noqa: ANN401
    """Validate a worker count while preserving ``None`` and ``auto``."""
    if value is None or value == "auto":
        return value
    return worker_count(value)


def _convert_parallel_backend(value: Any, _layer: str) -> Any:  # noqa: ANN401
    """Normalize known backends and defer executor names to execution setup."""
    if value is None or isinstance(value, ParallelBackend):
        return value
    if isinstance(value, str):
        try:
            return ParallelBackend(value)
        except ValueError:
            # Experimental execution accepts asyncio and named executor values.
            return value
    msg = f"Expected a parallel backend name, got {value!r}."
    raise ValueError(msg)


@hookimpl
def pytask_config_schema(schema: Any) -> None:  # noqa: ANN401
    """Register typed configuration options for pytask-parallel."""
    schema.add_option(
        "plugins.parallel.n_workers",
        default=None,
        type=(int, str),
        converter=_convert_worker_count,
        help=(
            "Worker count or auto. Experimental asyncio sets coroutine concurrency "
            "in addition to one synchronous worker."
        ),
        commands=("build",),
        cli_option="n_workers",
        aliases=("n_workers",),
        plugin="parallel",
    )
    schema.add_option(
        "plugins.parallel.parallel_backend",
        default=None,
        type=(ParallelBackend, str),
        converter=_convert_parallel_backend,
        help="Parallel backend. Enable experimental execution for asyncio.",
        commands=("build",),
        cli_option="parallel_backend",
        aliases=("parallel_backend",),
        plugin="parallel",
    )


def _read_parallel_option(
    config: dict[str, Any], *, legacy: str, canonical: str
) -> Any:  # noqa: ANN401
    value = config.get(legacy)
    if value is None:
        value = config.get(canonical)
    return value


def _write_parallel_option(
    config: dict[str, Any],
    *,
    legacy: str,
    canonical: str,
    value: Any,  # noqa: ANN401
) -> None:
    config[legacy] = value
    config[canonical] = value


@hookimpl
def pytask_parse_config(config: dict[str, Any]) -> None:
    """Parse the configuration."""
    __tracebackhide__ = True

    workers = _read_parallel_option(
        config, legacy="n_workers", canonical="plugins.parallel.n_workers"
    )
    backend = _read_parallel_option(
        config,
        legacy="parallel_backend",
        canonical="plugins.parallel.parallel_backend",
    )
    named = config.get("_named_executors")
    if named and (workers is not None or backend is not None):
        msg = "Named executors cannot be combined with -n or --parallel-backend."
        raise ValueError(msg)
    if backend is None:
        backend = ParallelBackend.NONE
    _write_parallel_option(
        config,
        legacy="parallel_backend",
        canonical="plugins.parallel.parallel_backend",
        value=backend,
    )
    if is_experimental_execution(config):
        _configure_experimental(config)
        return

    resolved_workers = worker_count(1 if workers is None else workers)
    try:
        resolved_backend = ParallelBackend(backend)
    except ValueError:
        msg = (
            f"Invalid value for 'parallel_backend'. Got {backend}. "
            f"Choose one of {', '.join([e.value for e in ParallelBackend])}."
        )
        raise ValueError(msg) from None

    # If more than one worker is used, and no backend is set, use loky.
    if resolved_workers > 1 and resolved_backend == ParallelBackend.NONE:
        resolved_backend = ParallelBackend.LOKY

    _write_parallel_option(
        config,
        legacy="n_workers",
        canonical="plugins.parallel.n_workers",
        value=resolved_workers,
    )
    _write_parallel_option(
        config,
        legacy="parallel_backend",
        canonical="plugins.parallel.parallel_backend",
        value=resolved_backend,
    )
    config["delay"] = 0.1


@hookimpl(trylast=True)
def pytask_post_parse(config: dict[str, Any]) -> None:
    """Register the parallel backend if debugging is not enabled."""
    if is_experimental_execution(config):
        # A fresh worker may still be importing transport during plugin discovery.
        from pytask_parallel import adapters  # noqa: PLC0415
        from pytask_parallel.transports import configure_transports  # noqa: PLC0415

        if isinstance(config["_named_executors"], dict):
            configure_transports(config)
        adapters.register_executors(config)
        config["pm"].register(adapters)
        if config["pdb"] or config["trace"]:
            if config.get("_named_executors"):
                msg = "Use standalone sequential execution for interactive debugging."
                raise ValueError(msg)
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


def _normalize_instances(named: dict[str, Any]) -> dict[str, Any]:
    """Normalize our own types without editing user or third-party settings."""
    result = named.copy()
    for name, spec in named.items():
        if isinstance(spec, dict) and spec.get("type") == "asyncio":
            value = spec.get("n_workers", "auto")
            result[name] = {
                **spec,
                "n_workers": 100 if value == "auto" else worker_count(value),
            }
        elif (
            isinstance(spec, dict)
            and spec.get("type") == "dask"
            and ("client" in spec or "address" in spec)
        ):
            if "n_workers" in spec:
                raise ValueError(EXTERNAL_DASK_ERROR)
            continue
        elif isinstance(spec, dict) and spec.get("type") in tuple(
            k.value for k in ParallelBackend
        ):
            count = worker_count(spec.get("n_workers", "auto"))
            result[name] = {**spec, "n_workers": count}
    return result


def _configure_experimental(config: dict[str, Any]) -> None:
    workers = _read_parallel_option(
        config, legacy="n_workers", canonical="plugins.parallel.n_workers"
    )
    backend = _read_parallel_option(
        config,
        legacy="parallel_backend",
        canonical="plugins.parallel.parallel_backend",
    )
    named = config["_named_executors"]
    if isinstance(backend, ParallelBackend):
        backend = backend.value
    if backend == "asyncio":
        count = 100 if workers in (None, "auto") else worker_count(workers)
        config.update(
            parallel_backend="asyncio",
            n_workers=count,
            default_executor="default",
            default_async_executor="asyncio",
            _named_executors={
                "default": {"type": "threads", "n_workers": 1},
                "asyncio": {"type": "asyncio", "n_workers": count},
            },
        )
        _write_parallel_option(
            config,
            legacy="parallel_backend",
            canonical="plugins.parallel.parallel_backend",
            value="asyncio",
        )
        _write_parallel_option(
            config,
            legacy="n_workers",
            canonical="plugins.parallel.n_workers",
            value=count,
        )
        return
    if workers is None:
        workers = 1 if backend == "none" else "auto"
    if backend == "none" and workers not in (1, "1"):
        backend = "loky"
    resolved_workers = worker_count(workers)
    _write_parallel_option(
        config,
        legacy="parallel_backend",
        canonical="plugins.parallel.parallel_backend",
        value=backend,
    )
    _write_parallel_option(
        config,
        legacy="n_workers",
        canonical="plugins.parallel.n_workers",
        value=resolved_workers,
    )
    if backend != "none":
        config["executor"] = backend
    if isinstance(named, dict):
        config["_named_executors"] = _normalize_instances(named)
