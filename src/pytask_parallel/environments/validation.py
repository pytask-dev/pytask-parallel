"""Shared validation helpers for prepared environments and store artifacts."""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING

from pytask_parallel.environments.store import _is_link_like

if TYPE_CHECKING:
    from pytask_parallel.environments.types import PreparedEnvironment


def resolve_store_path(value: object, root: Path) -> Path:
    """Resolve a configured store path against a project root.

    The lookup rejects project-root stores and symlink, junction or reparse-point
    components inside the project before resolving the final path. This matches the
    policy used by both build-time configuration and standalone environment
    management.
    """
    if value is None:
        value = ".pytask/store"
    if not isinstance(value, str) or not value:
        msg = "Environment store must be a nonempty path string."
        raise TypeError(msg)
    expanded = Path(os.path.expandvars(Path(value).expanduser()))
    path = expanded if expanded.is_absolute() else root / expanded
    resolved_root = root.resolve()
    lexical = Path(os.path.normpath(path))
    if not lexical.is_absolute():
        lexical = Path(os.path.normpath(Path.cwd() / lexical))
    try:
        relative = lexical.relative_to(resolved_root)
    except ValueError:
        relative = None
    if relative is not None:
        current = resolved_root
        for part in relative.parts:
            if part == "..":
                current = current.parent
                continue
            current = current / part
            if _is_link_like(current):
                msg = (
                    f"Environment store path {path} must not contain symlinks "
                    "inside the project."
                )
                raise ValueError(msg)
    resolved = path.resolve()
    if resolved == resolved_root:
        msg = (
            "Environment store must be a dedicated subdirectory, not the project "
            "root itself."
        )
        raise ValueError(msg)
    return resolved


def _path_within(path: Path, root: Path) -> bool:
    try:
        return path.resolve().is_relative_to(root.resolve())
    except OSError:
        return False


def _is_uv_base_interpreter(
    prepared: PreparedEnvironment,
    executable: Path,
    env_dir: Path,
) -> bool:
    return (
        prepared.provider == "uv"
        and executable == prepared.root / "bin" / "python"
        and executable.is_symlink()
        and _path_within(executable.parent, env_dir)
        and str(executable.resolve()) == prepared.metadata.get("base_interpreter")
    )


def validate_prepared_environment(  # noqa: C901, PLR0912
    prepared: PreparedEnvironment,
    env_dir: Path,
) -> list[str]:
    """Return integrity issues for one prepared environment inside its store dir."""
    issues: list[str] = []
    if not _path_within(prepared.root, env_dir) or not prepared.root.exists():
        issues.append(
            f"environment root {prepared.root} is missing or outside {env_dir}"
        )
    if prepared.executable is not None:
        executable = prepared.executable
        if not executable.is_file():
            issues.append(f"interpreter {executable} does not exist")
        elif not (
            _path_within(executable, env_dir)
            or _is_uv_base_interpreter(prepared, executable, env_dir)
        ):
            issues.append(f"interpreter {executable} points outside {env_dir}")
    for prefix in prepared.path_prefixes:
        if not _path_within(prefix, env_dir):
            issues.append(f"path prefix {prefix} points outside {env_dir}")
        elif not prefix.exists():
            issues.append(f"path prefix {prefix} does not exist")
    if prepared.provider in {"uv", "pixi", "image"} and not prepared.launch_prefix:
        issues.append("launch prefix is missing")
    elif prepared.provider in {"uv", "pixi"} and len(prepared.launch_prefix) != 1:
        issues.append("launch prefix must contain only the interpreter")
    if prepared.launch_prefix:
        first = prepared.launch_prefix[0]
        if prepared.provider == "image":
            if first not in {"apptainer", "singularity"}:
                issues.append(f"invalid container runtime {first!r} in launch prefix")
            if len(prepared.launch_prefix) != 4:  # noqa: PLR2004
                issues.append(
                    "image launch prefix must be '<runtime> exec <image> python'"
                )
            else:
                _runtime, action, image, interpreter = prepared.launch_prefix
                if action != "exec":
                    issues.append("image launch prefix action must be 'exec'")
                if interpreter != "python":
                    issues.append("image launch prefix must invoke 'python'")
                try:
                    matches_root = (
                        Path(image).resolve() == Path(prepared.root).resolve()
                    )
                except OSError:
                    matches_root = False
                if not matches_root:
                    issues.append(
                        "image launch prefix image must resolve to the prepared root"
                    )
        elif prepared.executable is None:
            issues.append("launch prefix is set without an executable")
        else:
            try:
                matches = Path(first).resolve() == Path(prepared.executable).resolve()
            except OSError:
                matches = False
            if not matches:
                issues.append("launch prefix does not match the interpreter")
    if prepared.provider == "existing" and prepared.launch_prefix:
        issues.append("existing environment must not define a launch prefix")
    return issues
