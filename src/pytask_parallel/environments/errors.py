"""Errors raised while preparing or activating remote environments."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import Literal

if TYPE_CHECKING:
    from pathlib import Path

ErrorPhase = Literal[
    "config", "detect", "host", "store", "prepare", "verify", "sync", "activate"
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
        host: str | None = None,
        command: str | None = None,
        exit_code: int | None = None,
        output_tail: str | None = None,
    ) -> None:
        lines = [f"{code} [{phase}]: {message}"]
        if host:
            lines.append(f"Host: {host}")
        if command:
            from pytask_parallel.environments.runner import redact_text  # noqa: PLC0415

            command = redact_text(command)
            lines.append(f"Command: {command}")
        if exit_code is not None:
            lines.append(f"Exit code: {exit_code}")
        if output_tail:
            lines.append(f"Output:\n{output_tail}")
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
        self.host = host
        self.command = command
        self.exit_code = exit_code
        self.output_tail = output_tail
