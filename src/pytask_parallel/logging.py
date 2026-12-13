"""Contains code relevant to logging."""

from __future__ import annotations

from pytask import Session
from pytask import hookimpl


@hookimpl
def pytask_log_session_header(session: Session) -> str:
    """Report the configured pool size in the pytask header."""
    workers = session.config["n_workers"]
    return "1 worker" if workers == 1 else f"{workers} workers"
