"""Paths reserved for native project environments."""

from __future__ import annotations

import re
import stat
from typing import TYPE_CHECKING

from pytask_parallel.environments.errors import ProvisioningError

if TYPE_CHECKING:
    from pathlib import Path

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_RESERVED = {
    "CON",
    "PRN",
    "AUX",
    "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}


def check_name(name: str) -> None:
    """Reject names that cannot safely identify one portable directory."""
    if (
        not isinstance(name, str)
        or not _NAME.fullmatch(name)
        or name.endswith(".")
        or name.split(".", 1)[0].upper() in _RESERVED
    ):
        msg = f"Invalid environment name {name!r}."
        code = "PYTASK-ENV-102"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            remediation=(
                "Use a name starting with a letter or digit and containing only "
                "letters, digits, '.', '_' or '-'."
            ),
        )


def native_environment_path(project: Path, parts: tuple[str, ...]) -> Path:
    """Reject links and non-directories along a native environment path."""
    current = project.resolve()
    for part in parts:
        current = current / part
        is_link = current.is_symlink()
        if current.exists():
            attributes = getattr(current.lstat(), "st_file_attributes", 0)
            is_link = is_link or bool(
                attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
            )
        if is_link or (current.exists() and not current.is_dir()):
            msg = f"Native environment path {current} must be a real directory."
            code = "PYTASK-ENV-102"
            raise ProvisioningError(
                code,
                msg,
                phase="config",
                remediation="Remove the link or choose a different environment name.",
            )
    return current
