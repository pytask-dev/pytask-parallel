"""Errors raised while preparing or activating remote environments."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import Literal

if TYPE_CHECKING:
    from pathlib import Path

ErrorPhase = Literal[
    "config", "detect", "store", "prepare", "verify", "snapshot", "activate"
]


class ProvisioningError(RuntimeError):
    """An actionable infrastructure error, not a task failure."""

    def __init__(  # noqa: PLR0913
        self,
        code: str,
        message: str,
        *,
        phase: ErrorPhase,
        log_path: Path | None = None,
        remediation: str | None = None,
        details: str | None = None,
    ) -> None:
        lines = [f"{code} [{phase}]: {message}"]
        if details:
            lines.append(details)
        if remediation:
            lines.append(f"Hint: {remediation}")
        if log_path is not None:
            lines.append(f"Log: {log_path}")
        super().__init__("\n".join(lines))
        self.code = code
        self.message = message
        self.phase = phase
        self.log_path = log_path
        self.remediation = remediation
        self.details = details
