"""SSH connection configuration and validation."""

from __future__ import annotations

import re
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from typing import TYPE_CHECKING

from pytask_parallel.environments.remote.protocol import _has_control_chars

if TYPE_CHECKING:
    from collections.abc import Mapping

_ALLOWED_OPTION_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9]*$")
_MAX_PORT = 65535


@dataclass(frozen=True)
class SSHConfig:
    """Connection settings for an OpenSSH command-line remote helper host."""

    host: str
    user: str | None = None
    port: int | None = None
    identity_file: str | Path | None = None
    known_hosts_file: str | Path | None = None
    strict_host_key_checking: str = "yes"
    connect_timeout: float = 10.0
    server_alive_interval: float | None = None
    control_master: bool = False
    control_path: str | None = None
    control_persist: int = 60
    options: Mapping[str, str] = field(default_factory=dict)
    ssh_executable: str = "ssh"
    additional_identity_files: tuple[str | Path, ...] = ()
    helper_python: str = "python3"


def validate_ssh_config(config: SSHConfig) -> None:  # noqa: C901, PLR0912
    """Validate an SSH connection configuration without contacting a host."""
    if (
        not isinstance(config.host, str)
        or not config.host
        or config.host.startswith("-")
        or any(
            character.isspace() or _has_control_chars(character)
            for character in config.host
        )
    ):
        msg = f"Invalid SSH host name {config.host!r}."
        raise ValueError(msg)
    if config.user is not None and (
        not isinstance(config.user, str)
        or not config.user
        or config.user.startswith("-")
        or any(
            character.isspace()
            or character in "@/:\x7f"
            or _has_control_chars(character)
            for character in config.user
        )
    ):
        msg = f"Invalid SSH user name {config.user!r}."
        raise ValueError(msg)
    if config.port is not None and not 1 <= config.port <= _MAX_PORT:
        msg = f"Invalid SSH port {config.port!r}."
        raise ValueError(msg)
    if config.connect_timeout <= 0:
        msg = "SSH connect_timeout must be positive."
        raise ValueError(msg)
    if config.strict_host_key_checking not in {"yes", "no", "accept-new", "ask"}:
        msg = "SSH strict_host_key_checking must be yes, no, accept-new or ask."
        raise ValueError(msg)
    for value, label in (
        (config.identity_file, "identity_file"),
        (config.known_hosts_file, "known_hosts_file"),
        (config.control_path, "control_path"),
        (config.ssh_executable, "ssh_executable"),
        (config.helper_python, "helper_python"),
    ):
        if value is not None:
            if not isinstance(value, (str, Path)):
                msg = f"SSH {label} must be a string or path."
                raise TypeError(msg)
            text = str(value)
            if not text:
                msg = f"SSH {label} must be a nonempty path."
                raise ValueError(msg)
            if _has_control_chars(text):
                msg = f"SSH {label} must not contain control characters."
                raise ValueError(msg)
    for identity in config.additional_identity_files:
        if not isinstance(identity, (str, Path)) or not str(identity):
            msg = "SSH identity files must be nonempty paths."
            raise ValueError(msg)
        if _has_control_chars(str(identity)):
            msg = "SSH identity files must not contain control characters."
            raise ValueError(msg)
    for key, value in config.options.items():
        if not isinstance(key, str) or not _ALLOWED_OPTION_NAME.match(key):
            msg = f"Invalid SSH option name {key!r}."
            raise ValueError(msg)
        if not isinstance(value, str) or _has_control_chars(value):
            msg = f"Invalid SSH option value for {key!r}."
            raise ValueError(msg)
