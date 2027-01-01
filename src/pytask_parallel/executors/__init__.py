"""Discover optional executor adapters and lifecycle hooks."""

from __future__ import annotations

import importlib
import pkgutil
from functools import cache
from typing import TYPE_CHECKING
from typing import Any

if TYPE_CHECKING:
    from types import ModuleType

    from pytask import Session


@cache
def iter_modules() -> tuple[ModuleType, ...]:
    """Discover executor modules once, keeping per-build hooks uncached."""
    return tuple(
        importlib.import_module(f"{__name__}.{info.name}")
        for info in sorted(pkgutil.iter_modules(__path__), key=lambda item: item.name)
    )


def register_executors(config: dict[str, Any]) -> None:
    """Invoke optional executor registration hooks for this build."""
    for module in iter_modules():
        register = getattr(module, "register", None)
        if callable(register):
            register(config)


def prepare_post_parse(config: dict[str, Any]) -> None:
    """Invoke optional executor configuration hooks after parsing."""
    for module in iter_modules():
        prepare = getattr(module, "prepare_post_parse", None)
        if callable(prepare):
            prepare(config)


def normalize_instance(spec: dict[str, Any]) -> dict[str, Any] | None:
    """Return a normalized executor instance spec from its owning module."""
    for module in iter_modules():
        normalize = getattr(module, "normalize_instance", None)
        if callable(normalize):
            result = normalize(spec)
            if result is not None:
                return result
    return None


def unconfigure(session: Session) -> bool:
    """Run executor cleanup hooks; return True when builds must be retained."""
    keep_environment_builds = False
    for module in iter_modules():
        cleanup = getattr(module, "unconfigure", None)
        if callable(cleanup) and cleanup(session):
            keep_environment_builds = True
    return keep_environment_builds
