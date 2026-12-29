"""Configure pytask."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import cast

import click
from pytask import CliOption
from pytask import ConfigSchema
from pytask import EnumChoice
from pytask import LegacyConfigDict
from pytask import OptionKey
from pytask import PluginConfigView
from pytask import hookimpl
from pytask import is_experimental_execution

from pytask_parallel.backends import ParallelBackend

EXTERNAL_DASK_ERROR = "Remove n_workers when using a Dask client or address."

NAMESPACE = "parallel"
N_WORKERS_KEY: OptionKey[int | str | None] = OptionKey[int | str | None](
    "n_workers", namespace=NAMESPACE
)
BACKEND_KEY: OptionKey[ParallelBackend | str | None] = OptionKey[
    ParallelBackend | str | None
]("backend", namespace=NAMESPACE)

_KNOWN_BACKEND_VALUES = frozenset(backend.value for backend in ParallelBackend)


class _BackendChoice(EnumChoice):
    """Keep legacy choices but allow plugin names on the experimental path."""

    def convert(
        self, value: object, param: click.Parameter | None, ctx: click.Context | None
    ) -> object:
        if ctx is not None and is_experimental_execution(ctx.params):
            return value.value if isinstance(value, ParallelBackend) else value
        try:
            return cast("object", super().convert(value, param, ctx))
        except click.BadParameter:
            # Experimental execution may be enabled in configuration or by a hook
            # wrapper after Click converts this value. Defer validation to the
            # configuration parser, which also accepts plugin executor names.
            return value.value if isinstance(value, ParallelBackend) else value


def worker_count(value: object) -> int:
    """Resolve auto or a positive worker count from Click, TOML or Python."""
    if value == "auto":
        return max((os.cpu_count() or 1) - 1, 1)
    if isinstance(value, str) and value.isdecimal():
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        msg = f"Expected a positive worker count or 'auto', got {value!r}."
        raise ValueError(msg)
    return value


def _convert_worker_count(value: object, _layer: str) -> int | str | None:
    """Validate a worker count while preserving ``None`` and ``auto``."""
    if value is None:
        return None
    if value == "auto":
        return "auto"
    return worker_count(value)


def _convert_backend(value: object, _layer: str) -> ParallelBackend | str | None:
    """Normalize known backends and defer executor names to execution setup."""
    if value is None or isinstance(value, ParallelBackend):
        return value
    if isinstance(value, str):
        if not value.strip():
            msg = f"Expected a parallel backend name, got {value!r}."
            raise ValueError(msg)
        try:
            return ParallelBackend(value)
        except ValueError:
            # Experimental execution accepts asyncio and named executor values.
            return value
    msg = f"Expected a parallel backend name, got {value!r}."
    raise ValueError(msg)


@hookimpl
def pytask_config_schema(schema: ConfigSchema) -> None:
    """Register typed configuration options for pytask-parallel."""
    plugin_schema = schema.for_plugin(NAMESPACE)
    plugin_schema.add_option(
        "n_workers",
        default=None,
        type=(int, str),
        converter=_convert_worker_count,
        help=(
            "Worker count or auto. Experimental asyncio sets coroutine concurrency "
            "in addition to one synchronous worker."
        ),
        commands=("build",),
        aliases=("n_workers",),
        cli=CliOption(
            ("-n", "--n-workers"),
            metavar="[INTEGER|auto]",
            type=click.STRING,
        ),
    )
    plugin_schema.add_option(
        "backend",
        default=None,
        type=(ParallelBackend, str),
        converter=_convert_backend,
        help="Parallel backend. Enable experimental execution for asyncio.",
        commands=("build",),
        aliases=("parallel_backend",),
        cli=CliOption(("--parallel-backend",), type=_BackendChoice(ParallelBackend)),
    )


@dataclass(frozen=True)
class ParallelState:
    """Effective parallel execution settings for the current session."""

    n_workers: int
    parallel_backend: ParallelBackend | str
    delay: float = 0.1
    experimental: bool = False

    @property
    def backend(self) -> ParallelBackend | str:
        """Return the effective parallel backend."""
        return self.parallel_backend


def get_parallel_state(config: object) -> ParallelState:
    """Return the effective parallel state stored on a session configuration."""
    if isinstance(config, LegacyConfigDict):
        state = config.get_plugin_state("parallel")
        if isinstance(state, ParallelState):
            return state
    msg = "Parallel runtime state is unavailable for this configuration."
    raise RuntimeError(msg)


@hookimpl
def pytask_validate_config(config: LegacyConfigDict) -> None:
    """Validate parallel settings without initializing backends."""
    view = config.for_plugin(NAMESPACE)
    workers = view.get_value(N_WORKERS_KEY)
    backend = view.get_value(BACKEND_KEY)
    named = _configured_named_executors(config)
    if named and (workers is not None or backend is not None):
        msg = "Named executors cannot be combined with -n or --parallel-backend."
        raise ValueError(msg)
    if is_experimental_execution(config):
        if (config.get("pdb") or config.get("trace")) and (
            named or backend == "asyncio"
        ):
            msg = "Use standalone sequential execution for interactive debugging."
            raise ValueError(msg)
        _validate_named_executors(named)
        return
    _validate_nonexperimental_backend(backend)
    _validate_named_executors(named)


@hookimpl
def pytask_parse_config(config: LegacyConfigDict) -> None:
    """Parse the configuration."""
    __tracebackhide__ = True

    view = config.for_plugin(NAMESPACE)
    workers = view.get_value(N_WORKERS_KEY)
    backend = view.get_value(BACKEND_KEY)
    named = _runtime_named_executors(config)
    effective_backend = ParallelBackend.NONE if backend is None else backend
    if is_experimental_execution(config):
        state = _configure_experimental(
            config, workers=workers, backend=effective_backend, named=named
        )
    else:
        state = _resolve_nonexperimental_state(
            workers=workers, backend=effective_backend
        )
    view.set_state(state)


@hookimpl(trylast=True)
def pytask_post_parse(config: LegacyConfigDict) -> None:
    """Register the parallel backend if debugging is not enabled."""
    view = config.for_plugin(NAMESPACE)
    try:
        stored_state = view.get_state()
    except KeyError:
        stored_state = None
    if isinstance(stored_state, ParallelState):
        state = stored_state
    else:
        state = _derive_state(config, view)
    if state.experimental:
        # A fresh worker may still be importing transport during plugin discovery.
        from pytask_parallel import adapters  # noqa: PLC0415
        from pytask_parallel.transports import configure_transports  # noqa: PLC0415

        if isinstance(config.get("_named_executors"), Mapping):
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
            from pytask_parallel import logging  # noqa: PLC0415

            config["pm"].register(logging)
        return

    # Keep simulations on the coordinator so no user task is submitted.
    if config["pdb"] or config["trace"] or config["dry_run"] or config["explain"]:
        return

    if state.parallel_backend == ParallelBackend.NONE:
        return

    # Register parallel execute and logging hook.
    from pytask_parallel import execute  # noqa: PLC0415
    from pytask_parallel import logging  # noqa: PLC0415

    config["pm"].register(execute)
    config["pm"].register(logging)


def _configured_named_executors(config: LegacyConfigDict) -> Mapping[str, object]:
    named = config.get("_named_executors")
    if named is None:
        named = config.get("executors", {})
    if isinstance(named, Mapping):
        return cast("Mapping[str, object]", named)
    return {}


def _runtime_named_executors(config: LegacyConfigDict) -> Mapping[str, object] | None:
    named = config.get("_named_executors")
    if isinstance(named, Mapping):
        return cast("Mapping[str, object]", named)
    return None


def _validate_nonexperimental_backend(backend: object) -> None:
    if backend is None or isinstance(backend, ParallelBackend):
        return
    if isinstance(backend, str):
        try:
            ParallelBackend(backend)
        except ValueError:
            pass
        else:
            return
    choices = ", ".join(choice.value for choice in ParallelBackend)
    msg = (
        "Invalid value for 'plugins.parallel.backend' (parallel_backend). "
        f"Got {backend}. Choose one of: {choices}."
    )
    raise ValueError(msg)


def _validate_named_executors(named: Mapping[str, object]) -> None:
    for spec in named.values():
        if not isinstance(spec, Mapping):
            continue
        spec_map = cast("Mapping[str, object]", spec)
        kind = spec_map.get("type")
        if kind == "asyncio":
            value = spec_map.get("n_workers", "auto")
            if value != "auto":
                worker_count(value)
        elif kind == "dask" and ("client" in spec_map or "address" in spec_map):
            if "n_workers" in spec_map:
                raise ValueError(EXTERNAL_DASK_ERROR)
        elif kind in _KNOWN_BACKEND_VALUES:
            worker_count(spec_map.get("n_workers", "auto"))


def _normalize_instances(named: Mapping[str, object]) -> dict[str, object]:
    """Normalize our own types without editing user or third-party settings."""
    result = dict(named)
    for name, spec in named.items():
        if not isinstance(spec, Mapping):
            continue
        spec_map = cast("Mapping[str, object]", spec)
        kind = spec_map.get("type")
        if kind == "asyncio":
            value = spec_map.get("n_workers", "auto")
            result[name] = {
                **spec_map,
                "n_workers": 100 if value == "auto" else worker_count(value),
            }
        elif kind == "dask" and ("client" in spec_map or "address" in spec_map):
            if "n_workers" in spec_map:
                raise ValueError(EXTERNAL_DASK_ERROR)
            continue
        elif kind in _KNOWN_BACKEND_VALUES:
            count = worker_count(spec_map.get("n_workers", "auto"))
            result[name] = {**spec_map, "n_workers": count}
    return result


def _resolve_nonexperimental_state(
    *,
    workers: int | str | None,
    backend: ParallelBackend | str,
) -> ParallelState:
    if isinstance(backend, ParallelBackend):
        resolved_backend = backend
    else:
        try:
            resolved_backend = ParallelBackend(backend)
        except ValueError:
            _validate_nonexperimental_backend(backend)
            msg = f"Invalid parallel backend {backend!r}."
            raise ValueError(msg) from None
    resolved_workers = worker_count(1 if workers is None else workers)
    # If more than one worker is used, and no backend is set, use loky.
    if resolved_workers > 1 and resolved_backend == ParallelBackend.NONE:
        resolved_backend = ParallelBackend.LOKY
    return ParallelState(
        n_workers=resolved_workers,
        parallel_backend=resolved_backend,
        experimental=False,
    )


def _configure_experimental(
    config: LegacyConfigDict,
    *,
    workers: int | str | None,
    backend: ParallelBackend | str,
    named: Mapping[str, object] | None,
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
    if named is not None:
        config["_named_executors"] = _normalize_instances(named)
    return ParallelState(
        n_workers=resolved_workers,
        parallel_backend=backend,
        experimental=True,
    )


def _derive_state(config: LegacyConfigDict, view: PluginConfigView) -> ParallelState:
    workers = view.get_value(N_WORKERS_KEY)
    backend = view.get_value(BACKEND_KEY)
    effective_backend = ParallelBackend.NONE if backend is None else backend
    if not is_experimental_execution(config):
        return _resolve_nonexperimental_state(
            workers=workers, backend=effective_backend
        )
    if isinstance(effective_backend, ParallelBackend):
        effective_backend = effective_backend.value
    if effective_backend == "asyncio":
        count = 100 if workers in (None, "auto") else worker_count(workers)
        return ParallelState(
            n_workers=count,
            parallel_backend="asyncio",
            experimental=True,
        )
    if workers is None:
        workers = 1 if effective_backend == "none" else "auto"
    if effective_backend == "none" and workers not in (1, "1"):
        effective_backend = "loky"
    return ParallelState(
        n_workers=worker_count(workers),
        parallel_backend=effective_backend,
        experimental=True,
    )
