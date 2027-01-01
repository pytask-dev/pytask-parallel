"""Direct project synchronization for nonshared remote hosts."""

from __future__ import annotations

import contextlib
import json
import os
import posixpath
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.store import remove_tree

if TYPE_CHECKING:
    from collections.abc import Mapping
    from typing import BinaryIO

_CODE_UPLOAD = "PYTASK-REMOTE-203"
_CODE_PATH = "PYTASK-REMOTE-206"
_CHUNK_SIZE = 1024 * 1024
PROTECTED_WORKSPACE_ENTRIES = frozenset(
    {
        ".git",
        ".mypy_cache",
        ".pixi",
        ".pytest_cache",
        ".pytask",
        ".ruff_cache",
        ".venv",
        "__pycache__",
    }
)


def _error(
    code: str,
    message: str,
    *,
    details: str | None = None,
    remediation: str | None = None,
) -> ProvisioningError:
    return ProvisioningError(
        code,
        message,
        phase="sync",
        details=details,
        remediation=remediation,
    )


def _write_header(output: BinaryIO, header: Mapping[str, Any]) -> None:
    data = json.dumps(dict(header), sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    output.write(data)
    output.write(b"\n")


def _validate_symlink_target(parts: tuple[str, ...], target: object) -> str:
    if not isinstance(target, str) or not target or "\x00" in target:
        raise _error(
            _CODE_PATH,
            f"Invalid symlink target {target!r}.",
            remediation="Use relative symlink targets inside the project.",
        )
    normalized = target.replace("\\", "/")
    if normalized.startswith("/") or (
        len(normalized) >= 2  # noqa: PLR2004
        and normalized[1] == ":"
        and normalized[0].isalpha()
    ):
        raise _error(
            _CODE_PATH,
            f"Symlink target {target!r} is absolute.",
            remediation="Replace it with a relative link inside the project.",
        )
    base = "/".join(parts[:-1])
    joined = posixpath.join(base, normalized) if base else normalized
    result = posixpath.normpath(joined)
    if result in {".", ".."} or result.startswith(("../", "/")):
        raise _error(
            _CODE_PATH,
            f"Symlink target {target!r} escapes the project.",
            remediation="Replace it with a relative link inside the project.",
        )
    return normalized


def _safe_relative_path(value: object) -> tuple[str, ...]:
    if (
        not isinstance(value, str)
        or not value
        or "\x00" in value
        or "\\" in value
        or value.startswith("/")
        or ":" in value
    ):
        raise _error(
            _CODE_PATH,
            f"Invalid remote workspace path {value!r}.",
            remediation="Use a relative POSIX path below the workspace root.",
        )
    parts = value.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise _error(
            _CODE_PATH,
            f"Invalid remote workspace path {value!r}.",
            remediation="Use a relative POSIX path below the workspace root.",
        )
    return tuple(parts)


def write_workspace_stream(  # noqa: C901, PLR0915
    project_root: Path,
    metadata: Mapping[str, Any],
    output: BinaryIO,
) -> None:
    """Stream one project tree directly to a persistent remote workspace."""
    root = Path(project_root)
    if not root.is_dir():
        msg = f"Project root {root} is not a directory."
        raise _error(_CODE_UPLOAD, msg)
    try:
        _write_header(output, metadata)
    except OSError as error:
        msg = "Could not write workspace synchronization metadata."
        raise _error(_CODE_UPLOAD, msg, details=str(error)) from error

    def walk(directory: Path, relative: tuple[str, ...]) -> None:  # noqa: C901
        try:
            entries = sorted(os.scandir(directory), key=lambda entry: entry.name)
        except OSError as error:
            msg = f"Could not read project directory {directory}."
            raise _error(_CODE_UPLOAD, msg, details=str(error)) from error
        for entry in entries:
            try:
                child = Path(entry.path)
                parts = (*relative, entry.name)
                relative_text = "/".join(parts)
                if entry.name in PROTECTED_WORKSPACE_ENTRIES:
                    continue
                if entry.is_symlink():
                    target = str(child.readlink())
                    target = _validate_symlink_target(parts, target)
                    _write_header(
                        output,
                        {
                            "type": "symlink",
                            "path": relative_text,
                            "target": target,
                        },
                    )
                    continue
                if entry.is_dir(follow_symlinks=False):
                    _write_header(output, {"type": "dir", "path": relative_text})
                    walk(child, parts)
                    continue
                if entry.is_file(follow_symlinks=False):
                    info = entry.stat(follow_symlinks=False)
                    executable = bool(info.st_mode & 0o111)
                    _write_header(
                        output,
                        {
                            "type": "file",
                            "path": relative_text,
                            "size": info.st_size,
                            "executable": executable,
                        },
                    )
                    written = 0
                    with child.open("rb") as source:
                        while True:
                            chunk = source.read(_CHUNK_SIZE)
                            if not chunk:
                                break
                            output.write(chunk)
                            written += len(chunk)
                    if written != info.st_size:
                        msg = (
                            f"Project file {relative_text!r} changed while it "
                            "was being synchronized."
                        )
                        raise _error(_CODE_UPLOAD, msg)
                    continue
                msg = f"Project contains unsupported entry {relative_text!r}."
                raise _error(
                    _CODE_UPLOAD,
                    msg,
                    remediation="Remove sockets, FIFOs or devices from the project.",
                )
            except OSError as error:
                msg = f"Could not synchronize project entry {entry.path}."
                raise _error(_CODE_UPLOAD, msg, details=str(error)) from error

    walk(root, ())
    try:
        _write_header(output, {"type": "end"})
    except OSError as error:
        msg = "Could not finish writing the workspace synchronization stream."
        raise _error(_CODE_UPLOAD, msg, details=str(error)) from error


def _read_header(stream: BinaryIO) -> dict[str, Any]:
    line = stream.readline()
    if not line:
        msg = "Remote workspace synchronization stream ended unexpectedly."
        raise _error(_CODE_UPLOAD, msg)
    try:
        data = json.loads(line.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        msg = "Remote workspace synchronization stream is malformed."
        raise _error(_CODE_UPLOAD, msg, details=str(error)) from error
    if not isinstance(data, dict):
        msg = "Remote workspace synchronization header must be a JSON object."
        raise _error(_CODE_UPLOAD, msg)
    return data


def _ensure_parent(root: Path, parent: Path) -> None:
    try:
        relative = parent.relative_to(root)
    except ValueError as error:
        msg = f"Remote workspace path {parent} escapes {root}."
        raise _error(_CODE_PATH, msg) from error
    current = root
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            msg = f"Remote workspace path {current} traverses a symlink."
            raise _error(_CODE_PATH, msg)
        if current.exists():
            if not current.is_dir():
                msg = f"Remote workspace path {current} is not a directory."
                raise _error(_CODE_PATH, msg)
            continue
        current.mkdir(mode=0o700)
        with contextlib.suppress(OSError):
            current.chmod(0o700)


def clear_workspace_sources(workspace_root: Path) -> None:
    """Remove stale source entries while protecting persistent internal dirs."""
    root = Path(workspace_root)
    if root.is_symlink() or not root.is_dir():
        msg = f"Remote workspace directory {root} is missing or unsafe."
        raise _error(_CODE_PATH, msg)
    try:
        entries = sorted(os.scandir(root), key=lambda entry: entry.name)
    except OSError as error:
        msg = f"Could not read remote workspace {root}."
        raise _error(_CODE_UPLOAD, msg, details=str(error)) from error
    for entry in entries:
        if entry.name in PROTECTED_WORKSPACE_ENTRIES:
            continue
        child = Path(entry.path)
        try:
            remove_tree(child)
        except OSError as error:
            msg = f"Could not remove stale remote workspace entry {child}."
            raise _error(_CODE_UPLOAD, msg, details=str(error)) from error


def receive_workspace(  # noqa: C901, PLR0912, PLR0915
    workspace_root: Path,
    stream: BinaryIO,
) -> None:
    """Validate and write a direct workspace stream below a workspace root."""
    root = Path(workspace_root)
    if root.is_symlink() or not root.is_dir():
        msg = f"Remote workspace directory {root} is missing or unsafe."
        raise _error(_CODE_PATH, msg)
    try:
        while True:
            header = _read_header(stream)
            kind = header.get("type")
            if kind == "end":
                return
            parts = _safe_relative_path(header.get("path"))
            if parts[0] in PROTECTED_WORKSPACE_ENTRIES:
                msg = f"Remote workspace entry {header.get('path')!r} is protected."
                raise _error(_CODE_PATH, msg)
            destination = root.joinpath(*parts)
            _ensure_parent(root, destination.parent)
            if destination.exists() or destination.is_symlink():
                msg = f"Remote workspace entry {destination} already exists."
                raise _error(_CODE_PATH, msg)
            if kind == "dir":
                destination.mkdir(mode=0o700)
                with contextlib.suppress(OSError):
                    destination.chmod(0o700)
                continue
            if kind == "file":
                size = header.get("size")
                executable = header.get("executable")
                if (
                    isinstance(size, bool)
                    or not isinstance(size, int)
                    or size < 0
                    or not isinstance(executable, bool)
                ):
                    msg = "Remote workspace file entry has invalid attributes."
                    raise _error(_CODE_PATH, msg)
                mode = 0o700 if executable else 0o600
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
                flags |= getattr(os, "O_NOFOLLOW", 0)
                flags |= getattr(os, "O_BINARY", 0)
                try:
                    fd = os.open(destination, flags, mode)
                    with os.fdopen(fd, "wb") as handle:
                        remaining = size
                        while remaining > 0:
                            chunk = stream.read(min(_CHUNK_SIZE, remaining))
                            if not chunk:
                                msg = (
                                    "Remote workspace file data ended before "
                                    "its declared size."
                                )
                                raise _error(_CODE_UPLOAD, msg)
                            handle.write(chunk)
                            remaining -= len(chunk)
                except OSError as error:
                    msg = f"Could not write remote workspace file {destination}."
                    raise _error(_CODE_UPLOAD, msg, details=str(error)) from error
                continue
            if kind == "symlink":
                target = _validate_symlink_target(parts, header.get("target"))
                try:
                    destination.symlink_to(target)
                except OSError as error:
                    msg = f"Could not create remote workspace symlink {destination}."
                    raise _error(_CODE_UPLOAD, msg, details=str(error)) from error
                continue
            msg = f"Remote workspace stream has unknown entry type {kind!r}."
            raise _error(_CODE_PATH, msg)
    except ProvisioningError:
        raise
    except OSError as error:
        msg = "Could not materialize the synchronized remote workspace."
        raise _error(_CODE_UPLOAD, msg, details=str(error)) from error
