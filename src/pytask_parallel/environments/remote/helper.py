"""Remote preparation helper operations executed on the target host."""

from __future__ import annotations

import contextlib
import json
import os
import posixpath
import shlex
import sys
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

from pytask_parallel.environments.activation import build_activation
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.remote.service import REMOTE_PROTOCOL_VERSION
from pytask_parallel.environments.remote.service import _validate_component
from pytask_parallel.environments.remote.service import deserialize_environment_spec
from pytask_parallel.environments.remote.workspace import receive_workspace
from pytask_parallel.environments.remote.workspace import workspace_path
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.store import is_link_like
from pytask_parallel.environments.store import remove_tree
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import local_target_platform

_BOOTSTRAP_ENV = "PYTASK_DASK_BOOTSTRAP"
_PATH_PREFIXES_ENV = "PYTASK_DASK_PATH_PREFIXES"
_STATUS_ENV = "PYTASK_DASK_STATUS"
_ENV_FILE_ENV = "PYTASK_DASK_ENV_FILE"
_RESERVED_ENV = {_BOOTSTRAP_ENV, _PATH_PREFIXES_ENV, _STATUS_ENV, _ENV_FILE_ENV}
_WORKER_ENV_FILE_NAME = "activation-env"


def describe() -> dict[str, Any]:
    """Report helper protocol, platform and interpreter information."""
    return {
        "protocol_version": REMOTE_PROTOCOL_VERSION,
        "target": local_target_platform().to_dict(),
        "home": str(Path.home()),
        "python_executable": sys.executable,
        "default_path": os.defpath,
    }


def _validate_protocol(payload: Mapping[str, Any]) -> None:
    if payload.get("protocol_version") != REMOTE_PROTOCOL_VERSION:
        msg = (
            f"Unsupported remote helper protocol version "
            f"{payload.get('protocol_version')!r}."
        )
        msg_0 = "PYTASK-REMOTE-201"
        raise ProvisioningError(
            msg_0,
            msg,
            phase="config",
            remediation="Use matching coordinator and remote helper versions.",
        )


def _store_root(payload: Mapping[str, Any]) -> Path:
    raw = payload.get("store_root")
    if not isinstance(raw, str) or not raw:
        msg = "Remote store_root is missing."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="config")
    if os.name == "nt" and Path(raw).is_absolute():
        path = Path(raw)
        if (
            path == path.parent
            or ".." in path.parts
            or "\x00" in raw
            or "\n" in raw
            or "\r" in raw
        ):
            msg = f"Invalid remote store root {raw!r}."
            msg_0 = "PYTASK-REMOTE-206"
            raise ProvisioningError(msg_0, msg, phase="config")
        _validate_store_ancestors(path)
        return path
    normalized = posixpath.normpath(raw)
    if (
        not normalized.startswith("/")
        or normalized.startswith("//")
        or normalized == "/"
        or "\x00" in normalized
        or "\n" in normalized
        or "\r" in normalized
        or ".." in Path(raw).parts
    ):
        msg = f"Invalid remote store root {raw!r}."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="config")
    root = Path(normalized)
    _validate_store_ancestors(root)
    return root


def _validate_store_ancestors(store_root: Path) -> None:
    """Reject symlinked store roots and ancestor components."""
    for candidate in (store_root, *store_root.parents):
        if candidate == candidate.parent:
            continue
        try:
            is_link = candidate.is_symlink()
        except OSError:
            continue
        if is_link:
            msg = f"Remote store path {candidate} traverses a symlink."
            msg_0 = "PYTASK-REMOTE-206"
            raise ProvisioningError(
                msg_0,
                msg,
                phase="store",
                remediation=(
                    "Use a real directory tree without symbolic links for the "
                    "remote store."
                ),
            )


def _validate_remote_store_root(store_root: Path) -> None:
    try:
        LocalDirectoryStore(store_root).validate()
    except ProvisioningError as error:
        msg = f"Invalid remote store root {store_root}: {error.message}"
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(
            msg_0,
            msg,
            phase="store",
            remediation=(
                "Use a private real directory owned by the remote user without "
                "symlinks or group/world write permissions."
            ),
        ) from error


def _cleanup_fields(payload: Mapping[str, Any]) -> tuple[Path, str, str, str]:
    store_root = _store_root(payload)
    _validate_remote_store_root(store_root)
    namespace = _validate_component(payload.get("namespace"), "namespace")
    run_id = _validate_component(payload.get("run_id"), "run id")
    owner_id = _validate_component(payload.get("owner_id"), "owner id")
    return store_root, namespace, run_id, owner_id


def _ensure_private_dir(path: Path, store_root: Path) -> None:
    """Create a private directory under ``store_root`` without following links."""
    root = store_root.resolve()
    current = root
    for part in path.relative_to(store_root).parts:
        current = current / part
        if current.is_symlink():
            msg = f"Remote path {current} traverses a symlink."
            msg_0 = "PYTASK-REMOTE-206"
            raise ProvisioningError(
                msg_0,
                msg,
                phase="store",
                remediation="Use a clean remote store without symlinked work dirs.",
            )
        if not current.exists():
            current.mkdir(mode=0o700)
        elif not current.is_dir():
            msg = f"Remote path {current} is not a directory."
            msg_0 = "PYTASK-REMOTE-206"
            raise ProvisioningError(msg_0, msg, phase="store")
    with contextlib.suppress(OSError):
        path.chmod(0o700)


def _wrapper_content(
    argv_prefix: tuple[str, ...], path_prefixes: tuple[str, ...]
) -> str:
    lines = ["#!/bin/sh"]
    if path_prefixes:
        lines.append(f'PATH={shlex.quote(":".join(path_prefixes))}:"$PATH"')
        lines.append("export PATH")
    lines.append("exec " + shlex.join(argv_prefix) + ' "$@"')
    return "\n".join(lines) + "\n"


def _fchmod(stream: Any, mode: int) -> None:  # noqa: ANN401
    """Apply private file permissions through the open descriptor when available."""
    fchmod = getattr(os, "fchmod", None)
    if fchmod is not None:
        with contextlib.suppress(OSError):
            fchmod(stream.fileno(), mode)


def _write_private_file(path: Path, data: bytes, store_root: Path) -> None:
    _ensure_private_dir(path.parent, store_root)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags, 0o600)
        with os.fdopen(fd, "wb") as stream:
            _fchmod(stream, 0o600)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as error:
        msg = f"Could not write remote file {path}."
        msg_0 = "PYTASK-REMOTE-203"
        raise ProvisioningError(
            msg_0, msg, phase="activate", details=str(error)
        ) from error


def _merged_worker_env(
    activation_environment: Mapping[str, str],
    user_env: Mapping[str, str],
) -> dict[str, str]:
    merged = {str(key): str(value) for key, value in user_env.items()}
    merged.update(
        {
            str(key): str(value)
            for key, value in activation_environment.items()
            if str(key) != "PYTHONPATH"
        }
    )
    activation_pythonpath = activation_environment.get("PYTHONPATH")
    if activation_pythonpath:
        parts = [part for part in activation_pythonpath.split(os.pathsep) if part]
        user_pythonpath = merged.get("PYTHONPATH")
        if user_pythonpath:
            parts.extend(
                part
                for part in user_pythonpath.split(os.pathsep)
                if part and part not in parts
            )
        if parts:
            merged["PYTHONPATH"] = os.pathsep.join(parts)
    result: dict[str, str] = {}
    for key, value in merged.items():
        if key in _RESERVED_ENV:
            continue
        if (
            not isinstance(key, str)
            or not key
            or "=" in key
            or "\x00" in key
            or "\x00" in value
        ):
            msg = f"Invalid worker environment entry {key!r}."
            msg_0 = "PYTASK-ENV-130"
            raise ProvisioningError(msg_0, msg, phase="activate")
        result[key] = value
    return result


def prepare_remote(  # noqa: C901, PLR0915
    payload: Mapping[str, Any],
) -> dict[str, Any]:
    """Prepare workspace and environment on this host and return runtime data."""
    _validate_protocol(payload)
    store_root_value = payload.get("store_root")
    if not isinstance(store_root_value, str) or not store_root_value:
        msg = "Remote preparation is missing store_root."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="config")
    if Path(store_root_value).is_symlink():
        msg = f"Remote store root {store_root_value} is a symlink."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="store")
    store_root = _store_root(payload)
    project_root = payload.get("project_root", "")
    if not isinstance(project_root, str):
        msg = "Remote preparation project_root must be a string."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="config")
    namespace = _validate_component(payload.get("namespace"), "namespace")
    run_id = _validate_component(payload.get("run_id"), "run id")
    owner_id = _validate_component(payload.get("owner_id"), "owner id")
    environment_data = payload.get("environment")
    if not isinstance(environment_data, Mapping):
        msg = "Remote preparation is missing the environment specification."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="config")
    user_env = payload.get("user_env") or {}
    if not isinstance(user_env, Mapping):
        msg = "Remote preparation user_env must be a mapping."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="config")

    store = LocalDirectoryStore(store_root)
    store.ensure()
    workspace_root = workspace_path(store_root, namespace, run_id)
    if is_link_like(workspace_root) or not workspace_root.is_dir():
        msg = f"Remote workspace {workspace_root} has not been synchronized."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(
            msg_0,
            msg,
            phase="sync",
            remediation="Prepare the host through SSHPreparationHost.",
        )
    target = local_target_platform()
    runtime_store = workspace_root.parent / "runtime-store"
    spec = deserialize_environment_spec(environment_data)
    spec = replace(
        spec,
        root=workspace_root,
        store=runtime_store,
        target=target,
        remote_store=None,
    )
    workspace = PreparedWorkspace(root=workspace_root)
    manager = RuntimeManager()
    created_paths: list[Path] = []
    try:
        status_dir = store_root / namespace / "status" / run_id
        _ensure_private_dir(status_dir, store_root)
        created_paths.append(status_dir)
        prepared_env = manager.ensure_environment(spec, target, workspace)
        activation = build_activation(
            prepared_env,
            workspace,
            base_env={},
            fallback_python=Path(sys.executable),
            extra_binds=(status_dir,),
        )
        activation_environment = {
            str(key): str(value)
            for key, value in activation.environment.items()
            if str(key).upper() != "PATH"
        }
        path_prefixes = tuple(
            str(path) for path in prepared_env.path_prefixes if str(path)
        )
        argv_prefix = tuple(str(token) for token in activation.argv_prefix)
        if not argv_prefix:
            msg = "Prepared environment did not provide a launch command."
            msg_0 = "PYTASK-DASK-SSH-005"
            raise ProvisioningError(  # noqa: TRY301
                msg_0, msg, phase="activate"
            )
        source_map = {project_root or str(workspace_root): str(workspace_root)}
        working_directory = str(activation.working_directory)

        env_payload = _merged_worker_env(activation_environment, user_env)
        env_payload[_PATH_PREFIXES_ENV] = os.pathsep.join(path_prefixes)
        env_bytes = (
            json.dumps(env_payload, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        worker_env_file = status_dir / _WORKER_ENV_FILE_NAME
        _write_private_file(worker_env_file, env_bytes, store_root)

        create_wrapper = bool(payload.get("create_wrapper", True))
        wrapper_path: str | None = None
        if create_wrapper and len(argv_prefix) > 1:
            content = _wrapper_content(argv_prefix, path_prefixes)
            wrapper_owner_dir = store_root / namespace / "wrappers" / owner_id
            wrapper = wrapper_owner_dir / run_id / "worker"
            _ensure_private_dir(wrapper.parent, store_root)
            created_paths.append(wrapper_owner_dir)
            try:
                fd = os.open(
                    wrapper,
                    os.O_WRONLY
                    | os.O_CREAT
                    | os.O_TRUNC
                    | getattr(os, "O_NOFOLLOW", 0),
                    0o700,
                )
                with os.fdopen(fd, "wb") as stream:
                    _fchmod(stream, 0o700)
                    stream.write(content.encode("utf-8"))
            except OSError as error:
                msg = f"Could not write remote worker wrapper {wrapper}."
                msg_0 = "PYTASK-DASK-SSH-005"
                raise ProvisioningError(
                    msg_0, msg, phase="activate", details=str(error)
                ) from error
            wrapper_path = str(wrapper)
            remote_python = wrapper_path
        else:
            remote_python = argv_prefix[0]

        cleanup_handle = {
            "store_root": str(store_root),
            "namespace": namespace,
            "run_id": run_id,
            "owner_id": owner_id,
        }
        result = {
            "environment_key": prepared_env.key,
            "environment_provider": prepared_env.provider,
            "environment_root": str(prepared_env.root),
            "workspace_root": str(workspace_root),
            "target": target.to_dict(),
            "activation_environment": activation_environment,
            "path_prefixes": list(path_prefixes),
            "import_paths": [str(path) for path in activation.extra_sys_path],
            "source_map": source_map,
            "working_directory": working_directory,
            "argv_prefix": list(argv_prefix),
            "remote_python": remote_python,
            "status_dir": str(status_dir),
            "worker_env_file": str(worker_env_file),
            "wrapper_path": wrapper_path,
            "remote_store_root": str(store_root),
            "cleanup_handle": cleanup_handle,
        }
    except BaseException:
        with contextlib.suppress(Exception):
            manager.close()
        for path in reversed(created_paths):
            with contextlib.suppress(Exception):
                _remove_owned_path(path, store_root)
        with contextlib.suppress(Exception):
            _remove_owned_path(workspace_root.parent, store_root)
        raise
    manager.close(cleanup=False)
    return result


def _remove_owned_path(path: Path, store_root: Path) -> None:
    """Remove one helper-owned path below the store without following links."""
    root = store_root.resolve()
    try:
        relative = path.relative_to(store_root)
    except ValueError as error:
        msg = f"Refusing to remove remote path outside {store_root}: {path}."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="store") from error
    if not relative.parts or ".." in relative.parts:
        msg = f"Refusing to remove unsafe remote path {path}."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="store")
    if is_link_like(store_root):
        msg = f"Remote store root {store_root} is a symlink."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="store")
    current = root
    for part in relative.parts[:-1]:
        current = current / part
        if is_link_like(current):
            msg = f"Remote path {path} traverses a symlink."
            msg_0 = "PYTASK-REMOTE-206"
            raise ProvisioningError(msg_0, msg, phase="store")
    try:
        remove_tree(path)
    except OSError as error:
        msg = f"Could not remove remote path {path}."
        msg_0 = "PYTASK-REMOTE-203"
        raise ProvisioningError(
            msg_0, msg, phase="store", details=str(error)
        ) from error


def sync_remote(
    payload: Mapping[str, Any],
    stream: Any,  # noqa: ANN401 - binary stream from stdin
) -> dict[str, Any]:
    """Materialize a directly streamed project tree in this host's store."""
    _validate_protocol(payload)
    store_root_value = payload.get("store_root")
    if not isinstance(store_root_value, str) or not store_root_value:
        msg = "Remote workspace synchronization is missing store_root."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="config")
    if Path(store_root_value).is_symlink():
        msg = f"Remote store root {store_root_value} is a symlink."
        msg_0 = "PYTASK-REMOTE-206"
        raise ProvisioningError(msg_0, msg, phase="store")
    store_root = _store_root(payload)
    namespace = _validate_component(payload.get("namespace"), "namespace")
    run_id = _validate_component(payload.get("run_id"), "run id")
    _validate_component(payload.get("owner_id"), "owner id")
    store = LocalDirectoryStore(store_root)
    store.ensure()
    workspace_root = workspace_path(store_root, namespace, run_id)
    run_dir = workspace_root.parent
    if is_link_like(workspace_root) or workspace_root.exists():
        _remove_owned_path(workspace_root, store_root)
    if is_link_like(run_dir) or run_dir.exists():
        _remove_owned_path(run_dir, store_root)
    _ensure_private_dir(workspace_root, store_root)
    try:
        receive_workspace(workspace_root, stream)
    except BaseException:
        with contextlib.suppress(Exception):
            _remove_owned_path(run_dir, store_root)
        raise
    return {"workspace_root": str(workspace_root)}


def cleanup_remote(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Remove helper-owned build, status and wrapper directories for one build."""
    _validate_protocol(payload)
    store_root, namespace, run_id, owner_id = _cleanup_fields(payload)
    build_id = payload.get("build_id")
    if build_id is not None:
        build_id = _validate_component(build_id, "build id")
    status_dir = store_root / namespace / "status" / run_id
    wrappers_dir = store_root / namespace / "wrappers" / owner_id
    workspace_run_dir = workspace_path(store_root, namespace, run_id).parent
    _remove_owned_path(status_dir, store_root)
    _remove_owned_path(wrappers_dir, store_root)
    _remove_owned_path(workspace_run_dir, store_root)
    directories = [
        status_dir.parent,
        wrappers_dir.parent,
        workspace_run_dir.parent,
        store_root / namespace,
    ]
    if isinstance(build_id, str) and build_id:
        builds_dir = store_root / "builds"
        _remove_owned_path(builds_dir / build_id, store_root)
        directories.append(builds_dir)
    for directory in directories:
        with contextlib.suppress(OSError):
            directory.rmdir()
    return {"cleaned": True}


def status_remote(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Read helper-owned worker status JSON records for one build."""
    _validate_protocol(payload)
    store_root, namespace, run_id, _owner_id = _cleanup_fields(payload)
    status_dir = store_root / namespace / "status" / run_id
    records: list[dict[str, Any]] = []
    current = store_root
    if is_link_like(current):
        return {"records": records}
    for part in status_dir.relative_to(store_root).parts:
        current = current / part
        if is_link_like(current):
            return {"records": records}
    if status_dir.is_dir():
        for path in sorted(status_dir.glob("*.json")):
            if is_link_like(path) or not path.is_file():
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if isinstance(data, dict):
                records.append(data)
    return {"records": records}


def probe_shared_remote(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Return whether coordinator-created sentinels are visible on this host."""
    _validate_protocol(payload)
    token = payload.get("token")
    paths = payload.get("paths")
    if not isinstance(token, str) or not isinstance(paths, list):
        return {"shared": False}
    for raw in paths:
        if not isinstance(raw, str) or not raw:
            return {"shared": False}
        try:
            if Path(raw).read_text(encoding="utf-8") != token:
                return {"shared": False}
        except OSError:
            return {"shared": False}
    return {"shared": True}
