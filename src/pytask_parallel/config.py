"""Configure pytask."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

import click
from pytask import EXECUTOR_REGISTRY
from pytask import Config
from pytask import ConfigSchema
from pytask import Option
from pytask import StashKey
from pytask import hookimpl
from pytask import is_experimental_execution

from pytask_parallel.backends import ParallelBackend

EXTERNAL_DASK_ERROR = "Remove n_workers when using a Dask client or address."

NAMESPACE = "parallel"
_KNOWN_BACKEND_VALUES = frozenset(backend.value for backend in ParallelBackend)


def _parse_worker_count(value: object) -> int | Literal["auto"]:
    """Accept positive counts from Click, TOML or Python without resolving auto."""
    if value == "auto":
        return "auto"
    if isinstance(value, str) and value.isdecimal():
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        msg = f"Expected a positive worker count or 'auto', got {value!r}."
        raise ValueError(msg)
    return value


def _effective_workers(
    requested: int | Literal["auto"], *, asyncio: bool = False
) -> int:
    """Resolve auto only when preparing runtime state."""
    if requested != "auto":
        return requested
    return 100 if asyncio else max((os.cpu_count() or 1) - 1, 1)


def _convert_backend(value: object) -> str | None:
    """Accept legacy enum inputs and leave executor lookup to the execution engine."""
    if isinstance(value, ParallelBackend):
        return value.value
    if value is None or (isinstance(value, str) and value.strip()):
        return value
    msg = f"Expected a parallel backend name, got {value!r}."
    raise ValueError(msg)


N_WORKERS_KEY = Option[int | Literal["auto"] | None](
    "plugins.parallel.n_workers",
    default=None,
    converter=lambda value: None if value is None else _parse_worker_count(value),
    help=(
        "Worker count or auto. Experimental asyncio sets coroutine concurrency "
        "in addition to one synchronous worker."
    ),
    commands=("build",),
    aliases=("n_workers",),
    cli=click.Option(
        ["-n", "--n-workers"],
        metavar="[INTEGER|auto]",
        type=click.STRING,
    ),
)
BACKEND_KEY = Option[str | None](
    "plugins.parallel.backend",
    default=None,
    converter=_convert_backend,
    help="Parallel backend. Enable experimental execution for asyncio.",
    commands=("build",),
    aliases=("parallel_backend",),
    cli=click.Option(
        ["--parallel-backend"],
        metavar="[" + "|".join(b.value for b in ParallelBackend) + "|NAME]",
    ),
)


@hookimpl
def pytask_config_schema(schema: ConfigSchema) -> None:
    """Register typed configuration options for pytask-parallel."""
    schema.register(N_WORKERS_KEY, BACKEND_KEY)


@dataclass(frozen=True)
class ParallelState:
    """Effective parallel execution settings for the current session."""

    n_workers: int
    backend: ParallelBackend | str
    delay: float = 0.1
    experimental: bool = False


PARALLEL_STATE = StashKey[ParallelState]()


@hookimpl
def pytask_validate_config(config: Config) -> None:
    """Validate parallel settings without initializing backends."""
    workers = config[N_WORKERS_KEY]
    backend = config[BACKEND_KEY]
    named = config.settings.get_value("executors", {})
    if named and (workers is not None or backend is not None):
        msg = "Named executors cannot be combined with -n or --parallel-backend."
        raise ValueError(msg)
    if is_experimental_execution(config):
        if (config.get("pdb") or config.get("trace")) and (
            named or backend == "asyncio"
        ):
            msg = "Use standalone sequential execution for interactive debugging."
            raise ValueError(msg)
    elif backend is not None and backend not in _KNOWN_BACKEND_VALUES:
        choices = ", ".join(choice.value for choice in ParallelBackend)
        msg = (
            "Invalid value for 'plugins.parallel.backend' (parallel_backend). "
            f"Got {backend}. Choose one of: {choices}."
        )
        raise ValueError(msg)
    for definition in named.values():
        if isinstance(definition, Mapping):
            _instance_workers(definition)


@hookimpl
def pytask_parse_config(config: Config) -> None:
    """Parse the configuration."""
    __tracebackhide__ = True

    state = _resolve_parallel_state(
        workers=config[N_WORKERS_KEY],
        backend=config[BACKEND_KEY],
        experimental=is_experimental_execution(config),
    )
    config.stash[PARALLEL_STATE] = state
    _register_runtime_config(config, state)


@hookimpl(trylast=True)
def pytask_post_parse(config: Config) -> None:
    """Register the parallel backend if debugging is not enabled."""
    state = config.stash[PARALLEL_STATE]
    if state.experimental:
        # A fresh worker may still be importing transport during plugin discovery.
        from pytask_parallel import adapters  # noqa: PLC0415
        from pytask_parallel.transports import configure_transports  # noqa: PLC0415

        named = config.stash[EXECUTOR_REGISTRY].instances
        configure_transports(config)
        adapters.register_executors(config)
        config["pm"].register(adapters)
        if config["pdb"] or config["trace"]:
            if named:
                msg = "Use standalone sequential execution for interactive debugging."
                raise ValueError(msg)
            config["executor"] = "sequential"
        elif not (config["dry_run"] or config["explain"]) and state.backend != "none":
            from pytask_parallel import logging  # noqa: PLC0415

            config["pm"].register(logging)
        return

    # Keep simulations on the coordinator so no user task is submitted.
    if config["pdb"] or config["trace"] or config["dry_run"] or config["explain"]:
        return

    if state.backend == ParallelBackend.NONE:
        return

    # Register parallel execute and logging hook.
    from pytask_parallel import execute  # noqa: PLC0415
    from pytask_parallel import logging  # noqa: PLC0415

    config["pm"].register(execute)
    config["pm"].register(logging)


def _instance_workers(definition: Mapping[str, object]) -> int | Literal["auto"] | None:
    """Validate a named executor, leaving external and third-party pools alone."""
    kind = definition.get("type")
    if kind == "dask" and ("client" in definition or "address" in definition):
        if "n_workers" in definition:
            raise ValueError(EXTERNAL_DASK_ERROR)
        return None
    if kind == "asyncio" or kind in _KNOWN_BACKEND_VALUES:
        return _parse_worker_count(definition.get("n_workers", "auto"))
    return None


def _normalize_instances(named: Mapping[str, object]) -> dict[str, object]:
    """Resolve worker counts on a copy of the runtime registry."""
    result = dict(named)
    for name, definition in named.items():
        if not isinstance(definition, Mapping):
            continue
        requested = _instance_workers(definition)
        if requested is not None:
            count = _effective_workers(
                requested, asyncio=definition.get("type") == "asyncio"
            )
            result[name] = {**definition, "n_workers": count}
    return result


def _resolve_parallel_state(
    *,
    workers: int | Literal["auto"] | None,
    backend: str | None,
    experimental: bool,
) -> ParallelState:
    """Resolve the effective worker count and backend without side effects."""
    name = backend or "none"
    if workers is None:
        workers = "auto" if experimental and name != "none" else 1
    count = _effective_workers(workers, asyncio=name == "asyncio")
    # An explicit auto request selects loky in experimental mode even on one CPU.
    if name == "none" and (count > 1 or (experimental and workers == "auto")):
        name = "loky"
    return ParallelState(
        n_workers=count,
        backend=name if experimental else ParallelBackend(name),
        experimental=experimental,
    )


def _register_runtime_config(
    config: Config,
    state: ParallelState,
) -> None:
    """Apply experimental executor settings without resolving state again."""
    if not state.experimental:
        return
    if state.backend == "asyncio":
        config["default_executor"] = "default"
        config["default_async_executor"] = "asyncio"
        config.stash[EXECUTOR_REGISTRY].instances = {
            "default": {"type": "threads", "n_workers": 1},
            "asyncio": {"type": "asyncio", "n_workers": state.n_workers},
        }
        return
    if state.backend != "none":
        config["executor"] = state.backend
    registry = config.stash[EXECUTOR_REGISTRY]
    registry.instances = _normalize_instances(registry.instances)
