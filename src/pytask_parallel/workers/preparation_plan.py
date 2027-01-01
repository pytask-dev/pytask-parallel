"""Shared Dask SSH worker preparation planning helpers."""

from __future__ import annotations

import os
import shlex
from contextlib import suppress
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from uuid import uuid4

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.types import digest_json
from pytask_parallel.workers.bootstrap import WorkerBootstrap

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pytask_parallel.environments.manager import PreparedRuntime
    from pytask_parallel.environments.remote.service import PreparationHost
    from pytask_parallel.environments.remote.service import RemotePreparedRuntime

__all__ = [
    "ActivationPlan",
    "HostRoles",
    "_build_bootstrap",
    "build_worker_bootstrap",
    "quote_remote_command",
    "quote_remote_python",
    "remote_wrapper_content",
    "remove_shared_wrapper",
    "worker_signature",
    "write_shared_wrapper",
]


@dataclass(frozen=True)
class HostRoles:
    """Separate scheduler, execution workers and preparation hosts."""

    scheduler: str
    execution_hosts: tuple[str, ...]
    preparation_hosts: tuple[str, ...]

    @classmethod
    def from_hosts(
        cls, hosts: tuple[str, ...], *, needs_scheduler_runtime: bool
    ) -> HostRoles:
        """Derive unique execution and preparation hosts from SSH hosts order."""
        scheduler = hosts[0]
        execution_hosts = tuple(dict.fromkeys(hosts[1:]))
        preparation_hosts = tuple(
            hostname
            for hostname in dict.fromkeys(hosts)
            if hostname in execution_hosts
            or (hostname == scheduler and needs_scheduler_runtime)
        )
        return cls(
            scheduler=scheduler,
            execution_hosts=execution_hosts,
            preparation_hosts=preparation_hosts,
        )


@dataclass(frozen=True)
class ActivationPlan:
    """Prepared worker activation, status locations and cleanup handles."""

    environment: dict[str, str]
    paths: tuple[str, ...]
    source_map: dict[str, str]
    working_directory: str
    quoted_remote: str | list[str]
    bootstrap: WorkerBootstrap
    status_dir: Path | str
    path_prefixes: tuple[str, ...] = ()
    path_separator: str | None = None
    local_status_dir: Path | None = None
    remote_status_targets: tuple[tuple[PreparationHost, Mapping[str, str]], ...] = ()
    remote_worker_env_file: str | None = None
    prepared_runtime: Any = None
    resolved_remote_python: str | list[str] | None = None
    remote_store_root: str | None = None
    prepared_hosts: dict[str, Any] = field(default_factory=dict)


def remote_wrapper_content(
    argv_prefix: tuple[str, ...],
    path_prefixes: tuple[str, ...] = (),
    *,
    path_separator: str = os.pathsep,
    activate_code: str = "PYTASK-DASK-SSH-005",
) -> str:
    """Build a deterministic POSIX wrapper script."""
    tokens: list[str] = []
    for token in argv_prefix:
        if (
            not isinstance(token, str)
            or not token
            or any(character in "\r\n\0" for character in token)
        ):
            msg = "Cannot create a worker wrapper for an invalid activation command."
            raise ProvisioningError(
                activate_code,
                msg,
                phase="activate",
                remediation=(
                    "Check the environment's launch prefix and activate an "
                    "interpreter or image runtime directly."
                ),
            )
        tokens.append(token)
    lines = ["#!/bin/sh"]
    prefixes = [prefix for prefix in path_prefixes if prefix]
    if prefixes:
        joined = path_separator.join(prefixes)
        lines.append(f'PATH={shlex.quote(joined)}:"$PATH"')
        lines.append("export PATH")
    lines.append("exec " + shlex.join(tokens) + ' "$@"')
    return "\n".join(lines) + "\n"


def write_shared_wrapper(  # noqa: PLR0913
    argv_prefix: tuple[str, ...],
    store: Path,
    path_prefixes: tuple[str, ...] = (),
    *,
    owner_id: str | None = None,
    namespace: str = "dask-ssh",
    activate_code: str = "PYTASK-DASK-SSH-005",
) -> Path:
    """Create a POSIX wrapper in a shared store for one owner."""
    content = remote_wrapper_content(
        argv_prefix, path_prefixes, activate_code=activate_code
    )
    directory = (
        Path(store) / namespace / "wrappers" / (owner_id or "shared")
    ).resolve()
    path = directory / "worker"
    missing_parents: list[Path] = []
    cursor = directory
    while cursor != cursor.parent and not cursor.exists():
        missing_parents.append(cursor)
        cursor = cursor.parent
    path_existed = path.exists()
    try:
        directory.mkdir(parents=True, exist_ok=True)
        existing = path.read_text(encoding="utf-8") if path.is_file() else None
        if existing != content:
            temporary = directory / f".worker.{os.getpid()}.{uuid4().hex}.tmp"
            try:
                temporary.write_text(content, encoding="utf-8", newline="\n")
                with suppress(OSError):
                    temporary.chmod(0o700)
                temporary.replace(path)
            except BaseException:
                with suppress(OSError):
                    temporary.unlink()
                raise
        with suppress(OSError):
            path.chmod(0o700)
    except BaseException as error:
        if not path_existed:
            with suppress(OSError):
                path.unlink(missing_ok=True)
        for item in missing_parents:
            with suppress(OSError):
                item.rmdir()
        if not isinstance(error, OSError):
            raise
        msg = f"Cannot create worker wrapper in shared store {directory}."
        raise ProvisioningError(
            activate_code,
            msg,
            phase="activate",
            details=str(error),
            remediation=(
                "Use a shared, writable store location visible at the same path on "
                "all hosts, or set remote_python explicitly."
            ),
        ) from error
    return path


def remove_shared_wrapper(path: Path) -> None:
    """Remove one owned shared wrapper and empty parent directories."""
    with suppress(OSError):
        path.unlink(missing_ok=True)
    for directory in path.parents:
        with suppress(OSError):
            directory.rmdir()
        if directory.name == "wrappers":
            with suppress(OSError):
                directory.parent.rmdir()
            break


def quote_remote_command(value: str, *, min_printable: int = 32) -> str:
    """Quote one remote executable path for SSHCluster's shell command."""
    if (
        not isinstance(value, str)
        or not value
        or not value.strip()
        or any(ord(character) < min_printable for character in value)
        or "\x7f" in value
    ):
        msg = "Remote command must be nonempty and contain no control characters."
        raise ValueError(msg)
    return shlex.quote(value)


def quote_remote_python(value: str | list[str]) -> str | list[str]:
    """Quote one or several remote Python executables."""
    if isinstance(value, list):
        return [quote_remote_command(item) for item in value]
    return quote_remote_command(value)


def _normalized_environment_text(value: str, environment_root: str) -> str:
    root = environment_root.rstrip("/\\")
    if root:
        return value.replace(root, "<environment_root>")
    return value


def _normalized_environment_paths(
    paths: tuple[str, ...], environment_root: str
) -> tuple[str, ...]:
    return tuple(_normalized_environment_text(path, environment_root) for path in paths)


def worker_signature(
    runtime: RemotePreparedRuntime, *, redact_environment: bool = False
) -> tuple[Any, ...]:
    """Compare host-independent runtime contracts across worker hosts.

    Host-local environment directories and activation paths are normalized, so
    normalize occurrences of the host's environment root before comparing.
    """
    root = runtime.environment_root
    return (
        runtime.environment_provider,
        runtime.workspace_root,
        runtime.target.to_dict(),
        tuple(
            sorted(
                (
                    key,
                    "***"
                    if redact_environment
                    else _normalized_environment_text(value, root),
                )
                for key, value in runtime.activation_environment.items()
                if key.upper() != "PATH"
            )
        ),
        _normalized_environment_paths(runtime.path_prefixes, root),
        _normalized_environment_paths(runtime.import_paths, root),
        tuple(sorted(runtime.source_map.items())),
        runtime.working_directory,
        ()
        if runtime.environment_provider == "existing"
        else _normalized_environment_paths(runtime.argv_prefix, root),
    )


def build_worker_bootstrap(  # noqa: PLR0913
    *,
    namespace: str,
    project_root: Path,
    prepared: PreparedRuntime | None,
    paths: tuple[str, ...],
    source_map: dict[str, str],
    working_directory: Path | str,
    environment: dict[str, str],
    argv_prefix: tuple[str, ...] | None,
    path_prefixes: tuple[str, ...],
    quoted_remote: str | list[str],
    remote_identity: tuple[Any, ...] | None = None,
) -> WorkerBootstrap:
    """Create the shared-mode worker bootstrap descriptor."""
    if prepared is None:
        key = digest_json(
            (
                namespace,
                "existing",
                str(project_root),
                list(paths),
                quoted_remote,
            )
        )
        return WorkerBootstrap(
            key,
            paths,
            {},
            str(working_directory),
            replace_paths=False,
        )
    key_inputs: tuple[Any, ...] = (
        prepared.environment.key,
        str(prepared.workspace.root),
        argv_prefix or (),
        environment,
        path_prefixes,
        list(paths),
        source_map,
        str(working_directory),
        quoted_remote,
    )
    if remote_identity is not None:
        key_inputs = (*key_inputs, remote_identity)
    return WorkerBootstrap(
        digest_json(key_inputs),
        paths,
        source_map,
        str(working_directory),
        replace_paths=False,
    )


def _build_bootstrap(  # noqa: PLR0913
    *,
    runtime: RemotePreparedRuntime,
    paths: tuple[str, ...],
    source_map: dict[str, str],
    working_directory: str,
    environment: dict[str, str],
    argv_prefix: tuple[str, ...] | None,
    path_prefixes: tuple[str, ...],
    quoted_remote: str | list[str],
    remote_identity: tuple[Any, ...],
) -> WorkerBootstrap:
    key_inputs: tuple[Any, ...] = (
        runtime.environment_key,
        runtime.workspace_root,
        argv_prefix or (),
        environment,
        path_prefixes,
        list(paths),
        source_map,
        working_directory,
        quoted_remote,
        remote_identity,
    )
    return WorkerBootstrap(
        digest_json(key_inputs),
        paths,
        source_map,
        working_directory,
        replace_paths=False,
    )
