"""Contains code relevant to logging."""

from __future__ import annotations

from pytask import Session
from pytask import console
from pytask import hookimpl

from pytask_parallel.config import PARALLEL_STATE


@hookimpl(trylast=True)
def pytask_log_session_header(session: Session) -> None:
    """Add a note for how many workers are spawned."""
    state = session.config.stash[PARALLEL_STATE]
    if state.parallel_backend == "asyncio":
        console.print(f"Using {state.n_workers} async slots and one sync worker.")
        return
    console.print(f"Starting {state.n_workers} workers.")
