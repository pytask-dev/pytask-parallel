"""Configure pytask."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

import click
from pytask import CliOption
from pytask import EnumChoice
from pytask import hookimpl
from pytask import is_experimental_execution

from pytask_parallel import execute
from pytask_parallel import logging
from pytask_parallel.backends import ParallelBackend

EXTERNAL_DASK_ERROR = "Remove n_workers when using a Dask client or address."


class _BackendChoice(EnumChoice):
    """Keep legacy choices but allow plugin names on the experimental path."""

    def convert(
        self, value: object, param: click.Parameter | None, ctx: click.Context | None
    ) -> Any:  # noqa: ANN401
        if ctx is not None and is_experimental_execution(ctx.params):
            return value.value if isinstance(value, ParallelBackend) else value
        try:
            return super().convert(value, param, ctx)
        except click.BadParameter:
            # Experimental execution may be enabled in configuration or by a hook
            # wrapper after Click converts this value. Defer validation to the
            # configuration parser, which also accepts plugin executor names.
            return value.value if isinstance(value, ParallelBackend) else value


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
        aliases=("n_workers",),
        plugin="parallel",
        cli=CliOption(
            ("-n", "--n-workers"),
            metavar="[INTEGER|auto]",
            type=click.STRING,
        ),
    )
    schema.add_option(
        "plugins.parallel.parallel_backend",
        default=None,
        type=(ParallelBackend, str),
        converter=_convert_parallel_backend,
        help="Parallel backend. Enable experimental execution for asyncio.",
        commands=("build",),
        aliases=("parallel_backend",),
        plugin="parallel",
        cli=CliOption(("--parallel-backend",), type=_BackendChoice(ParallelBackend)),
    )


@dataclass(frozen=True)
class ParallelState:
    """Effective parallel execution settings for the current session."""

    n_workers: int
    parallel_backend: ParallelBackend | str
    delay: float = 0.1
    experimental: bool = False


@hookimpl
def pytask_parse_config(config: dict[str, Any]) -> None:
    """Parse the configuration."""
    __tracebackhide__ = True

    view = config.for_plugin("parallel")
    workers = view.get_value("n_workers")
    backend = view.get_value("parallel_backend")
    named = config.get("_named_executors")
    if named and (workers is not None or backend is not None):
        msg = "Named executors cannot be combined with -n or --parallel-backend."
        raise ValueError(msg)
    if backend is None:
        backend = ParallelBackend.NONE
    if is_experimental_execution(config):
        state = _configure_experimental(
            config, workers=workers, backend=backend, named=named
        )
        view.set_state(state)
        view.set_value("n_workers", state.n_workers)
        view.set_value("parallel_backend", state.parallel_backend)
        config["delay"] = state.delay
        return

    resolved_workers = worker_count(1 if workers is None else workers)
    try:
        resolved_backend = ParallelBackend(backend)
    except ValueError:
        msg = (
            f"Invalid value for 'parallel_backend'. Got {backend}. "
            f"Choose one of: {', '.join([e.value for e in ParallelBackend])}."
        )
        raise ValueError(msg) from None

    # If more than one worker is used, and no backend is set, use loky.
    if resolved_workers > 1 and resolved_backend == ParallelBackend.NONE:
        resolved_backend = ParallelBackend.LOKY

    state = ParallelState(
        n_workers=resolved_workers,
        parallel_backend=resolved_backend,
        experimental=False,
    )
    view.set_state(state)
    view.set_value("n_workers", state.n_workers)
    view.set_value("parallel_backend", state.parallel_backend)
    config["delay"] = state.delay


@hookimpl(trylast=True)
def pytask_post_parse(config: dict[str, Any]) -> None:
    """Register the parallel backend if debugging is not enabled."""
    view = config.for_plugin("parallel")
    try:
        state = view.get_state()
    except KeyError:
        state = ParallelState(
            n_workers=int(view.get_value("n_workers") or 1),
            parallel_backend=view.get_value("parallel_backend") or ParallelBackend.NONE,
            delay=float(config.get("delay", 0.1)),
            experimental=is_experimental_execution(config),
        )
    if state.experimental:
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
            and state.parallel_backend != "none"
        ):
            config["pm"].register(logging)
        return

    # Keep simulations on the coordinator so no user task is submitted.
    if config["pdb"] or config["trace"] or config["dry_run"] or config["explain"]:
        return

    if state.parallel_backend == ParallelBackend.NONE:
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


def _configure_experimental(
    config: dict[str, Any],
    *,
    workers: Any,  # noqa: ANN401
    backend: Any,  # noqa: ANN401
    named: Any,  # noqa: ANN401
) -> ParallelState:
    if isinstance(backend, ParallelBackend):
        backend = backend.value
    if backend == "asyncio":
        count = 100 if workers in (None, "auto") else worker_count(workers)
        config["default_executor"] = "default"
        config["default_async_executor"] = "asyncio"
        config["_named_executors"] = {
            "default": {"type": "threads", "n_workers": 1},
            "asyncio": {"type": "asyncio", "n_workers": count},
        }
        return ParallelState(
            n_workers=count,
            parallel_backend="asyncio",
            experimental=True,
        )
    if workers is None:
        workers = 1 if backend == "none" else "auto"
    if backend == "none" and workers not in (1, "1"):
        backend = "loky"
    resolved_workers = worker_count(workers)
    if backend != "none":
        config["executor"] = backend
    if isinstance(named, dict):
        config["_named_executors"] = _normalize_instances(named)
    return ParallelState(
        n_workers=resolved_workers,
        parallel_backend=backend,
        experimental=True,
    )
