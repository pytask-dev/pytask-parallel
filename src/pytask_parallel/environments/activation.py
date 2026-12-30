"""Build pure, offline activation data for a worker."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.types import Activation

if TYPE_CHECKING:
    from collections.abc import Mapping
    from collections.abc import Sequence

    from pytask_parallel.environments.types import PreparedEnvironment
    from pytask_parallel.environments.types import PreparedWorkspace


def environment_python(env_root: Path) -> tuple[Path, Path]:
    """Return the environment interpreter and its binary directory."""
    if sys.platform == "win32":
        candidates = (
            env_root / "python.exe",
            env_root / "Scripts" / "python.exe",
            env_root / "bin" / "python",
        )
        default = env_root / "Scripts" / "python.exe"
    else:
        candidates = (env_root / "bin" / "python", env_root / "python")
        default = env_root / "bin" / "python"
    for candidate in candidates:
        if candidate.exists():
            return candidate, candidate.parent
    return default, default.parent


def path_prefixes_within(value: str, env_root: Path) -> tuple[Path, ...]:
    """Return PATH entries that point inside a prepared environment."""
    prefixes: list[Path] = []
    try:
        env_root_resolved = env_root.resolve()
    except OSError:
        env_root_resolved = env_root
    for entry in value.split(os.pathsep):
        cleaned = entry.strip().strip('"')
        if not cleaned:
            continue
        candidate = Path(cleaned)
        try:
            resolved = candidate.resolve()
        except OSError:
            continue
        if resolved.is_relative_to(env_root_resolved) and candidate not in prefixes:
            prefixes.append(candidate)
    return tuple(prefixes)


def _get_case_insensitive(environment: Mapping[str, str], key: str) -> str:
    expected = key.upper()
    for name, value in environment.items():
        if name.upper() == expected:
            return value
    return ""


def _environment_key(environment: Mapping[str, str], key: str) -> str:
    """Keep the existing key spelling on case-insensitive environments."""
    expected = key.upper()
    for name in environment:
        if name.upper() == expected:
            return name
    return key.upper()


def _pop_case_insensitive(environment: dict[str, str], key: str) -> str:
    expected = key.upper()
    found = ""
    for name in list(environment):
        if name.upper() == expected:
            value = environment.pop(name)
            if not found:
                found = value
    return found


def _source_paths(
    prepared: PreparedEnvironment, workspace: PreparedWorkspace
) -> tuple[str, ...]:
    result: list[str] = []
    roots = prepared.source_roots or (".",)
    for relative in roots:
        candidate = Path(relative)
        path = candidate if candidate.is_absolute() else workspace.root / candidate
        if path.is_dir():
            value = str(path)
            if value not in result:
                result.append(value)
    if not result and workspace.root.is_dir():
        result.append(str(workspace.root))
    return tuple(result)


def _image_command(
    prepared: PreparedEnvironment,
    source: Path,
    project: Path,
    extra_binds: Sequence[Path] = (),
) -> tuple[str, ...]:
    """Bind the workspace, project and any extra paths into a container."""
    if not prepared.launch_prefix or prepared.launch_prefix[0] not in {
        "apptainer",
        "singularity",
    }:
        code = "PYTASK-ENV-191"
        msg = "Invalid container runtime in prepared image."
        raise ProvisioningError(code, msg, phase="activate")
    runtime = prepared.launch_prefix[0]
    prefix = [runtime, "exec"]
    for path in dict.fromkeys((source, project, *extra_binds)):
        mount = str(path)
        if os.name != "nt" and (":" in mount or "," in mount):
            msg = f"Cannot bind path containing ':' or ',': {mount}"
            code = "PYTASK-ENV-191"
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                remediation="Use a mount path without Apptainer bind delimiters.",
            )
        prefix.extend(["--bind", f"{mount}:{mount}"])
    return (*prefix, str(prepared.root), "python")


def build_activation(
    prepared: PreparedEnvironment,
    workspace: PreparedWorkspace,
    *,
    base_env: Mapping[str, str] | None = None,
    fallback_python: Path | str | None = None,
    extra_binds: Sequence[Path] = (),
) -> Activation:
    """Combine a prepared environment and source snapshot into launch data."""
    base = os.environ if base_env is None else base_env
    environment = dict(prepared.environment)
    provider_pythonpath = _pop_case_insensitive(environment, "PYTHONPATH")
    _pop_case_insensitive(environment, "PATH")

    prefixes = [str(path) for path in prepared.path_prefixes]
    if prefixes:
        base_path = _get_case_insensitive(base, "PATH") or os.defpath
        environment[_environment_key(base, "PATH")] = os.pathsep.join(
            [*prefixes, base_path] if base_path else prefixes
        )

    extra_sys_path = _source_paths(prepared, workspace)
    pythonpath_parts: list[str] = []
    if extra_sys_path:
        pythonpath_parts.extend(extra_sys_path)
    if provider_pythonpath:
        pythonpath_parts.append(provider_pythonpath)
    if prepared.provider == "existing":
        base_pythonpath = _get_case_insensitive(base, "PYTHONPATH")
        if base_pythonpath:
            pythonpath_parts.append(base_pythonpath)
    if pythonpath_parts:
        environment[_environment_key(base, "PYTHONPATH")] = os.pathsep.join(
            pythonpath_parts
        )

    if workspace.digest:
        environment["PYTHONDONTWRITEBYTECODE"] = "1"

    argv_prefix = prepared.launch_prefix or (
        str(fallback_python if fallback_python is not None else sys.executable),
    )

    source_map = dict(workspace.source_map)
    if not source_map:
        source_map = {str(workspace.root): str(workspace.root)}
    original_root = next(iter(source_map), str(workspace.root))
    working_directory = Path(original_root)

    if prepared.provider == "image":
        argv_prefix = _image_command(
            prepared, workspace.root, working_directory, extra_binds
        )

    return Activation(
        argv_prefix=argv_prefix,
        environment=environment,
        source_root=workspace.root,
        extra_sys_path=extra_sys_path,
        source_map=source_map,
        working_directory=working_directory,
    )


def mapped_source_path(path: Path, mapping: Mapping[str, str]) -> Path:
    """Map a live path once, including when the store is inside the project."""
    for original, mapped in mapping.items():
        if not isinstance(original, str) or not isinstance(mapped, str):
            continue
        if path.is_relative_to(mapped):
            return path
        try:
            relative = path.relative_to(original)
        except ValueError:
            continue
        if ".." in relative.parts:
            continue
        try:
            mapped_root = Path(mapped).resolve()
            candidate = (mapped_root / relative).resolve()
        except OSError:
            continue
        if candidate.is_relative_to(mapped_root):
            return candidate
    return path
