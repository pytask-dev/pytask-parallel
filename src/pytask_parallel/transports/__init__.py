"""Private task transport primitives and named transport configuration."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from types import ModuleType

    from pytask_parallel.transports.config import SharedTransport
    from pytask_parallel.transports.config import configure_transports
    from pytask_parallel.transports.core import InlineTransport
    from pytask_parallel.transports.core import Payload
    from pytask_parallel.transports.core import RemoteResult
    from pytask_parallel.transports.core import Restoration
    from pytask_parallel.transports.core import SharedPath
    from pytask_parallel.transports.core import Transfer
    from pytask_parallel.transports.core import Transport
    from pytask_parallel.transports.core import _relative
    from pytask_parallel.transports.core import run_remote_task
    from pytask_parallel.transports.core import run_staged_task
    from pytask_parallel.transports.core import stage_task

_EXPORTS = {
    "InlineTransport": ("pytask_parallel.transports.core", "InlineTransport"),
    "Payload": ("pytask_parallel.transports.core", "Payload"),
    "RemoteResult": ("pytask_parallel.transports.core", "RemoteResult"),
    "Restoration": ("pytask_parallel.transports.core", "Restoration"),
    "SharedPath": ("pytask_parallel.transports.core", "SharedPath"),
    "Transfer": ("pytask_parallel.transports.core", "Transfer"),
    "Transport": ("pytask_parallel.transports.core", "Transport"),
    "_relative": ("pytask_parallel.transports.core", "_relative"),
    "run_remote_task": ("pytask_parallel.transports.core", "run_remote_task"),
    "run_staged_task": ("pytask_parallel.transports.core", "run_staged_task"),
    "stage_task": ("pytask_parallel.transports.core", "stage_task"),
    "SharedTransport": ("pytask_parallel.transports.config", "SharedTransport"),
    "configure_transports": (
        "pytask_parallel.transports.config",
        "configure_transports",
    ),
}
__all__ = [
    "InlineTransport",
    "Payload",
    "RemoteResult",
    "Restoration",
    "SharedPath",
    "SharedTransport",
    "Transfer",
    "Transport",
    "_relative",
    "configure_transports",
    "run_remote_task",
    "run_staged_task",
    "stage_task",
]


def _load(name: str) -> ModuleType:
    module_name, attribute = _EXPORTS[name]
    return getattr(importlib.import_module(module_name), attribute)


def __getattr__(name: str) -> object:
    if name not in _EXPORTS:
        raise AttributeError(name)
    value = _load(name)
    globals()[name] = value
    return value
