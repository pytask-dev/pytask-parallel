"""Private task transport primitives and named transport configuration."""

from __future__ import annotations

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
