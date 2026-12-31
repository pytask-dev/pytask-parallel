"""Pure path mapping between coordinator and worker snapshot roots."""

from __future__ import annotations

import os
import re
from pathlib import PurePosixPath
from pathlib import PureWindowsPath
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

_WINDOWS_DRIVE = re.compile(r"^[A-Za-z]:[\\/]")


def _is_windows_path(value: str) -> bool:
    """Return whether a path string uses Windows syntax."""
    return (
        bool(_WINDOWS_DRIVE.match(value))
        or value.startswith("\\\\")
        or ("\\" in value and not value.startswith("/"))
    )


def _path_parts(value: str, *, windows: bool) -> tuple[str, ...]:
    """Split a path lexically without touching the host filesystem."""
    path: PurePosixPath | PureWindowsPath = (
        PureWindowsPath(value) if windows else PurePosixPath(value)
    )
    return path.parts


def _is_relative(
    path_text: str, root_text: str, *, windows: bool
) -> tuple[str, ...] | None:
    """Return relative parts when ``path_text`` lies below ``root_text``."""
    path_parts = _path_parts(path_text, windows=windows)
    root_parts = _path_parts(root_text, windows=windows)
    if len(path_parts) < len(root_parts):
        return None
    prefix = path_parts[: len(root_parts)]
    if windows:
        if tuple(part.casefold() for part in prefix) != tuple(
            part.casefold() for part in root_parts
        ):
            return None
    elif prefix != root_parts:
        return None
    relative = path_parts[len(root_parts) :]
    if any(part in {"..", ""} for part in relative):
        return None
    return relative


def _join(root_text: str, relative: tuple[str, ...], *, windows: bool) -> str:
    """Join relative POSIX-style parts onto a path in the root's style."""
    if windows:
        path: PurePosixPath | PureWindowsPath = PureWindowsPath(root_text)
    else:
        path = PurePosixPath(root_text)
    for part in relative:
        path = path / part
    return str(path)


def _combine_relative(
    path_text: str,
    relative_to: str | os.PathLike[str] | None,
) -> str:
    """Resolve a relative path against an explicit base path when provided."""
    windows = _is_windows_path(path_text)
    if (
        PureWindowsPath(path_text).is_absolute()
        or PurePosixPath(path_text).is_absolute()
    ):
        return path_text
    if relative_to is None:
        return path_text
    base = os.fspath(relative_to)
    base_windows = _is_windows_path(base)
    base_path: PurePosixPath | PureWindowsPath = (
        PureWindowsPath(base) if base_windows else PurePosixPath(base)
    )
    parts = _path_parts(path_text, windows=windows)
    path = base_path
    for part in parts:
        path = path / part
    return str(path)


def _mapping_entries(
    mapping: Mapping[str, str],
) -> list[tuple[str, str, bool, bool]]:
    entries: list[tuple[str, str, bool, bool]] = []
    for original, mapped in mapping.items():
        if not isinstance(original, str) or not isinstance(mapped, str):
            continue
        orig_windows = _is_windows_path(original)
        mapped_windows = _is_windows_path(mapped)
        entries.append((original, mapped, orig_windows, mapped_windows))
    entries.sort(
        key=lambda item: len(_path_parts(item[0], windows=item[2])), reverse=True
    )
    return entries


def map_source_path(  # noqa: C901
    path: str | os.PathLike[str],
    mapping: Mapping[str, str],
    *,
    relative_to: str | os.PathLike[str] | None = None,
) -> str:
    """Map a coordinator path below a configured root to its worker path.

    The comparison is lexical and understands both POSIX and Windows path
    syntax, so a Windows or macOS coordinator path maps to a POSIX remote
    snapshot without resolving the remote path on the local filesystem.
    ``relative_to`` resolves a relative path against the relevant coordinator
    root before matching.
    """
    original_raw = os.fspath(path)
    raw = original_raw
    entries = _mapping_entries(mapping)
    if not entries:
        return raw
    relative_parts = _path_parts(raw, windows=_is_windows_path(raw))
    if ".." in relative_parts:
        return original_raw
    absolute = (
        raw.startswith(("/", "\\"))
        or PurePosixPath(raw).is_absolute()
        or PureWindowsPath(raw).is_absolute()
    )
    if absolute:
        candidate = raw
    elif relative_to is not None:
        relative_base = os.fspath(relative_to)
        if not (
            PurePosixPath(relative_base).is_absolute()
            or PureWindowsPath(relative_base).is_absolute()
        ):
            msg = "relative_to must be an absolute coordinator path."
            raise ValueError(msg)
        candidate = _combine_relative(raw, relative_to)
    elif len(entries) == 1:
        candidate = _combine_relative(raw, entries[0][0])
    else:
        msg = (
            "map_source_path requires relative_to when mapping has multiple "
            "coordinator roots."
        )
        raise ValueError(msg)
    for _original, mapped, _orig_windows, mapped_windows in entries:
        already = _is_relative(candidate, mapped, windows=mapped_windows)
        if already is not None:
            return original_raw
    for original, mapped, orig_windows, mapped_windows in entries:
        relative = _is_relative(candidate, original, windows=orig_windows)
        if relative is None:
            continue
        if any(part == ".." for part in relative):
            return original_raw
        return _join(mapped, relative, windows=mapped_windows)
    return original_raw


def unmap_source_path(
    path: str | os.PathLike[str],
    mapping: Mapping[str, str],
) -> str:
    """Map a worker/remote snapshot path back to the coordinator path."""
    raw = os.fspath(path)
    entries = _mapping_entries(mapping)
    if not entries:
        return raw
    for original, mapped, orig_windows, mapped_windows in entries:
        relative = _is_relative(raw, mapped, windows=mapped_windows)
        if relative is None:
            continue
        return _join(original, relative, windows=orig_windows)
    return raw


def source_map_candidates(
    path: str | os.PathLike[str],
    mapping: Mapping[str, str],
    *,
    relative_to: str | os.PathLike[str] | None = None,
) -> tuple[str, ...]:
    """Return worker and coordinator candidates for source lookup diagnostics."""
    raw = os.fspath(path)
    mapped = map_source_path(raw, mapping, relative_to=relative_to)
    unmapped = unmap_source_path(raw, mapping)
    candidates: list[str] = []
    for candidate in (mapped, raw, unmapped):
        if candidate not in candidates:
            candidates.append(candidate)
    return tuple(candidates)
