"""Inventory, diagnostics, preparation and safe garbage collection for stores."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import shutil
import stat
import sys
import tempfile
import time
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

from pytask_parallel.environments.activation import build_activation
from pytask_parallel.environments.config import configure_environments
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.environments.detection import detect_provider
from pytask_parallel.environments.detection import resolve_environment
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.providers import provider_for
from pytask_parallel.environments.runner import LocalRunner
from pytask_parallel.environments.runner import _redact_argv
from pytask_parallel.environments.runner import redact_environment
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.runner import tail_file
from pytask_parallel.environments.store import LeaseInfo
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.store import _is_link_like
from pytask_parallel.environments.store import _remove_tree
from pytask_parallel.environments.types import SCHEMA_VERSION
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import ResolveContext
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import local_target_platform
from pytask_parallel.environments.validation import resolve_store_path
from pytask_parallel.environments.validation import validate_prepared_environment

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Sequence
    from threading import Event

    from pytask_parallel.environments.runner import CommandRunner

_METADATA_FILE = "metadata.json"
_COMPLETE_MARKER = "complete"
_MANIFEST_NAME = "manifest.json"
_ARCHIVE_NAME = "snapshot.tar.gz"
_TREE_NAME = "tree"
_SAFE_NAME = re.compile(r"^[A-Za-z0-9._-]+$")
_DURATION_PATTERN = re.compile(
    r"^\s*(\d+(?:\.\d+)?)\s*"
    r"(s|sec|secs|second|seconds|m|min|mins|minute|minutes|"
    r"h|hr|hrs|hour|hours|d|day|days|w|week|weeks)?\s*$",
    re.IGNORECASE,
)
_SIZE_PATTERN = re.compile(
    r"^\s*(\d+(?:\.\d+)?)\s*"
    r"(b|kb|k|kib|mb|m|mib|gb|g|gib|tb|t|tib)?\s*$",
    re.IGNORECASE,
)
DEFAULT_RECENT_GRACE = 60.0
_GC_LOCK_KEY = "gc-cleanup"
_MAX_ISSUE_LIST = 10


def _config_error(
    message: str,
    *,
    details: str | None = None,
    remediation: str | None = None,
) -> ProvisioningError:
    return ProvisioningError(
        "PYTASK-ENV-101",
        message,
        phase="config",
        details=details,
        remediation=remediation,
    )


def _find_config_table(path: Path) -> dict[str, Any] | None:
    try:
        with path.open("rb") as stream:
            data = tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError) as error:
        msg = f"Could not read configuration at {path}."
        raise _config_error(
            msg,
            details=str(error),
            remediation="Fix the TOML syntax and retry.",
        ) from error
    tool = data.get("tool")
    pytask = tool.get("pytask") if isinstance(tool, dict) else None
    table = pytask.get("ini_options") if isinstance(pytask, dict) else None
    return dict(table) if isinstance(table, dict) else None


def _locate_project(  # noqa: C901
    path: Path | str | None,
    *,
    config_path: Path | str | None,
) -> tuple[Path, Path | None, dict[str, Any]]:
    if config_path is not None:
        candidate = Path(config_path).expanduser().resolve()
        if not candidate.is_file():
            msg = f"Configuration file {candidate} does not exist."
            raise _config_error(
                msg,
                remediation="Pass an existing pyproject.toml or project directory.",
            )
        table = _find_config_table(candidate)
        if table is None:
            msg = f"Configuration file {candidate} has no [tool.pytask.ini_options]."
            raise _config_error(
                msg,
                remediation="Add [tool.pytask.ini_options] to the configuration file.",
            )
        return candidate.parent, candidate, table

    raw = Path.cwd() if path is None else Path(path)
    candidate = raw.expanduser().resolve()
    if not candidate.exists():
        msg = f"Project path {candidate} does not exist."
        raise _config_error(
            msg,
            remediation="Pass an existing project directory or configuration file.",
        )
    if candidate.is_file():
        if candidate.suffix.lower() != ".toml":
            msg = f"Configuration path {candidate} is not a TOML file."
            raise _config_error(
                msg,
                remediation="Pass a project directory or a pyproject.toml file.",
            )
        table = _find_config_table(candidate)
        if table is None:
            msg = f"Configuration file {candidate} has no [tool.pytask.ini_options]."
            raise _config_error(
                msg,
                remediation="Add [tool.pytask.ini_options] to the configuration file.",
            )
        return candidate.parent, candidate, table

    directory = candidate
    for parent in (directory, *directory.parents):
        pyproject = parent / "pyproject.toml"
        if pyproject.is_file():
            table = _find_config_table(pyproject)
            if table is not None:
                return parent, pyproject, table
        if (parent / ".git").exists():
            return parent, None, {}
    return directory, None, {}


def _resolve_auto_spec(
    project_root: Path,
    store_root: Path | None = None,
) -> EnvironmentSpec:
    context = ResolveContext(
        name="auto",
        root=project_root,
        selection=Selection(),
        python=None,
        store=store_root
        if store_root is not None
        else project_root / ".pytask" / "store",
        lock_drift="error",
        target=None,
    )
    return resolve_environment(context, provider="auto")


def _configure_management_config(
    table: Mapping[str, Any],
    project_root: Path,
) -> tuple[dict[str, Any], dict[str, Any]]:
    raw = dict(table)
    config: dict[str, Any] = dict(table)
    config["root"] = project_root
    executors = raw.get("executors")
    config.pop("executors", None)
    experimental = raw.get("experimental")
    execution_enabled = (
        isinstance(experimental, Mapping)
        and experimental.get("execution-engine") is True
    )
    if executors is not None:
        if not execution_enabled:
            msg = "Named executors require experimental.execution-engine = true."
            raise ValueError(msg)
        if not isinstance(executors, Mapping):
            msg = "'executors' must be a table of named executors."
            raise TypeError(msg)
        named = {
            str(name): dict(spec) if isinstance(spec, Mapping) else spec
            for name, spec in executors.items()
        }
        config["_named_executors"] = named
    if isinstance(config.get("_named_executors"), Mapping):
        register_environment_support(config, "coiled", default=None)
        register_environment_support(config, "isolated", default="auto")
        register_environment_support(config, "dask:ssh", default="auto")
        register_environment_support(config, "dask-ssh", default="auto")
        register_environment_support(
            config, "slurm", default="auto", work_dir_option="work_dir"
        )
    configure_environments(config)
    return raw, config


@dataclass(frozen=True)
class ProjectConfig:
    """Configuration and resolved environments needed by management commands."""

    root: Path
    config_path: Path | None
    raw: Mapping[str, Any]
    config: Mapping[str, Any]
    environments: Mapping[str, EnvironmentSpec]
    workspace: WorkspaceSpec

    def to_dict(self) -> dict[str, Any]:
        """Serialize a concise summary of the loaded project."""
        return {
            "root": str(self.root),
            "config_path": str(self.config_path) if self.config_path else None,
            "environments": {
                name: {
                    "provider": spec.provider,
                    "store": str(spec.store),
                    "selection": spec.selection.to_dict(),
                    "python": spec.python,
                }
                for name, spec in sorted(self.environments.items())
            },
            "workspace": {
                "root": str(self.workspace.root),
                "sync": self.workspace.sync,
                "exclude": list(self.workspace.exclude),
            },
        }


def load_environment_config(
    path: Path | str | None = None,
    *,
    config_path: Path | str | None = None,
) -> ProjectConfig:
    """Load project configuration and resolve environments without running tasks.

    Parameters
    ----------
    path : Path | str | None
        A project directory, a TOML configuration file, or ``None`` for the current
        working directory. Parent directories are searched for a ``pyproject.toml``
        containing ``[tool.pytask.ini_options]``.
    config_path : Path | str | None
        An explicit configuration file that overrides ``path``.

    Returns
    -------
    ProjectConfig
        Parsed configuration with resolved environment specs and workspace settings.

    Raises
    ------
    ProvisioningError
        If the configuration cannot be read or validated.

    """
    project_root, found_config, table = _locate_project(path, config_path=config_path)
    raw, config = _configure_management_config(table, project_root)
    workspace = config.get("_workspace_spec")
    if not isinstance(workspace, WorkspaceSpec):
        workspace = WorkspaceSpec(root=project_root)
    return ProjectConfig(
        root=project_root,
        config_path=found_config,
        raw=raw,
        config=config,
        environments=dict(config["_environments"]),
        workspace=workspace,
    )


def _coerce_project_config(
    config: ProjectConfig | Mapping[str, Any] | Path | str | None = None,
    *,
    root: Path | str | None = None,
    config_path: Path | str | None = None,
) -> ProjectConfig:
    if isinstance(config, ProjectConfig):
        return config
    if isinstance(config, (str, Path)):
        return load_environment_config(config, config_path=config_path)
    if isinstance(config, Mapping):
        if "_environments" in config:
            root_path = Path(config.get("root", root or Path.cwd())).resolve()
            workspace = config.get("_workspace_spec")
            if not isinstance(workspace, WorkspaceSpec):
                workspace = WorkspaceSpec(root=root_path)
            environments = {
                str(name): spec
                for name, spec in config["_environments"].items()
                if isinstance(spec, EnvironmentSpec)
            }
            return ProjectConfig(
                root=root_path,
                config_path=None,
                raw=dict(config),
                config=dict(config),
                environments=environments,
                workspace=workspace,
            )
        table = dict(config)
        if root is not None:
            table["root"] = Path(root).resolve()
        root_path = Path(table.pop("root", Path.cwd())).resolve()
        raw, processed = _configure_management_config(table, root_path)
        workspace = processed.get("_workspace_spec")
        if not isinstance(workspace, WorkspaceSpec):
            workspace = WorkspaceSpec(root=root_path)
        return ProjectConfig(
            root=root_path,
            config_path=None,
            raw=raw,
            config=processed,
            environments=dict(processed["_environments"]),
            workspace=workspace,
        )
    return load_environment_config(
        root if root is not None else config,
        config_path=config_path,
    )


def _is_safe_name(value: str) -> bool:
    return (
        bool(value) and value not in {".", ".."} and _SAFE_NAME.match(value) is not None
    )


def _scan_stats(path: Path) -> tuple[int, int, float]:
    """Return recursive size, file count and newest modification time."""
    try:
        info = path.lstat()
    except OSError:
        return 0, 0, 0.0
    newest = info.st_mtime
    if _is_link_like(path) or not stat.S_ISDIR(info.st_mode):
        size = info.st_size if stat.S_ISREG(info.st_mode) else 0
        return size, 1 if stat.S_ISREG(info.st_mode) else 0, newest
    total = 0
    count = 0
    stack = [path]
    while stack:
        current = stack.pop()
        try:
            entries = list(os.scandir(current))
        except OSError:
            continue
        for entry in entries:
            try:
                entry_stat = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            newest = max(newest, entry_stat.st_mtime)
            entry_path = Path(entry.path)
            if _is_link_like(entry_path):
                count += 1
                continue
            if stat.S_ISDIR(entry_stat.st_mode):
                stack.append(entry_path)
            elif stat.S_ISREG(entry_stat.st_mode):
                total += entry_stat.st_size
                count += 1
    return total, count, newest


def _oldest_mtime(paths: Sequence[Path]) -> float:
    mtimes: list[float] = []
    for path in paths:
        try:
            mtimes.append(path.lstat().st_mtime)
        except OSError:
            continue
    return min(mtimes) if mtimes else 0.0


def _path_within(path: Path, root: Path) -> bool:
    try:
        return path.resolve().is_relative_to(root.resolve())
    except OSError:
        return False


def _lexists(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return True


def _is_executable_file(path: Path) -> bool:
    if not _regular_file_without_link(path):
        return False
    if os.name == "posix":
        return os.access(path, os.X_OK)
    return True


def _regular_file_without_link(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError:
        return False
    return stat.S_ISREG(info.st_mode) and not _is_link_like(path)


@dataclass(frozen=True)
class EnvironmentEntry:
    """Inventory record for one prepared environment directory."""

    key: str
    path: Path
    status: str
    ready: bool
    provider: str | None
    size_bytes: int
    file_count: int
    created_at: float | None
    modified_at: float
    metadata_valid: bool
    root: Path | None
    executable: Path | None
    active: bool
    locked: bool
    leased: bool
    lease_tokens: tuple[str, ...]
    issues: tuple[str, ...]
    metadata: Mapping[str, Any] = field(default_factory=dict)
    _raw_metadata: Mapping[str, Any] = field(
        default_factory=dict, repr=False, compare=False
    )

    def to_dict(self) -> dict[str, Any]:
        """Serialize the entry for JSON output."""
        return {
            "key": self.key,
            "path": str(self.path),
            "status": self.status,
            "ready": self.ready,
            "provider": self.provider,
            "size_bytes": self.size_bytes,
            "file_count": self.file_count,
            "created_at": self.created_at,
            "modified_at": self.modified_at,
            "metadata_valid": self.metadata_valid,
            "root": str(self.root) if self.root is not None else None,
            "executable": str(self.executable) if self.executable else None,
            "active": self.active,
            "locked": self.locked,
            "leased": self.leased,
            "lease_tokens": list(self.lease_tokens),
            "issues": list(self.issues),
        }


@dataclass(frozen=True)
class SourceEntry:
    """Inventory record for one extracted source snapshot."""

    digest: str
    path: Path
    status: str
    ready: bool
    size_bytes: int
    file_count: int
    created_at: float | None
    modified_at: float
    tree_path: Path
    manifest_path: Path
    archive_path: Path
    archive_present: bool
    archive_size: int
    manifest_size: int
    manifest_entries: int | None
    active: bool
    locked: bool
    leased: bool
    lease_tokens: tuple[str, ...]
    issues: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize the entry for JSON output."""
        return {
            "digest": self.digest,
            "path": str(self.path),
            "status": self.status,
            "ready": self.ready,
            "size_bytes": self.size_bytes,
            "file_count": self.file_count,
            "created_at": self.created_at,
            "modified_at": self.modified_at,
            "tree_path": str(self.tree_path),
            "manifest_path": str(self.manifest_path),
            "archive_path": str(self.archive_path),
            "archive_present": self.archive_present,
            "archive_size": self.archive_size,
            "manifest_size": self.manifest_size,
            "manifest_entries": self.manifest_entries,
            "active": self.active,
            "locked": self.locked,
            "leased": self.leased,
            "lease_tokens": list(self.lease_tokens),
            "issues": list(self.issues),
        }


@dataclass(frozen=True)
class LogEntry:
    """Inventory record for one preparation log."""

    key: str
    path: Path
    size_bytes: int
    modified_at: float
    active: bool
    locked: bool
    leased: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize the log record for JSON output."""
        return {
            "key": self.key,
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "modified_at": self.modified_at,
            "active": self.active,
            "locked": self.locked,
            "leased": self.leased,
        }


@dataclass(frozen=True)
class CacheEntry:
    """Inventory record for a tool cache directory inside the store."""

    name: str
    path: Path
    size_bytes: int
    file_count: int
    modified_at: float

    def to_dict(self) -> dict[str, Any]:
        """Serialize the cache record for JSON output."""
        return {
            "name": self.name,
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "file_count": self.file_count,
            "modified_at": self.modified_at,
        }


@dataclass(frozen=True)
class LockEntry:
    """Inventory record for one store lock directory."""

    key: str
    path: Path
    active: bool
    stale: bool
    owner: Mapping[str, Any] | None
    created_at: float | None
    modified_at: float

    def to_dict(self) -> dict[str, Any]:
        """Serialize the lock record for JSON output."""
        return {
            "key": self.key,
            "path": str(self.path),
            "active": self.active,
            "stale": self.stale,
            "owner": dict(self.owner) if self.owner is not None else None,
            "created_at": self.created_at,
            "modified_at": self.modified_at,
        }


@dataclass(frozen=True)
class TempEntry:
    """Inventory record for a scratch entry under ``store/tmp``."""

    name: str
    path: Path
    size_bytes: int
    modified_at: float
    is_dir: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize the temporary entry for JSON output."""
        return {
            "name": self.name,
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "modified_at": self.modified_at,
            "is_dir": self.is_dir,
        }


@dataclass(frozen=True)
class StoreInventory:
    """Inventory of environments, snapshots, logs, caches, locks and leases."""

    root: Path
    environments: tuple[EnvironmentEntry, ...]
    sources: tuple[SourceEntry, ...]
    logs: tuple[LogEntry, ...]
    cache: tuple[CacheEntry, ...]
    locks: tuple[LockEntry, ...]
    leases: tuple[LeaseInfo, ...]
    tmp: tuple[TempEntry, ...]
    total_bytes: int
    generated_at: float
    lease_tombstones: tuple[Path, ...] = ()
    lock_tombstones: tuple[Path, ...] = ()

    @property
    def total_size(self) -> int:
        """Return the total inventory size in bytes."""
        return self.total_bytes

    @property
    def env_keys(self) -> tuple[str, ...]:
        """Return all environment keys in the store."""
        return tuple(entry.key for entry in self.environments)

    @property
    def source_digests(self) -> tuple[str, ...]:
        """Return all source snapshot digests in the store."""
        return tuple(entry.digest for entry in self.sources)

    @property
    def snapshots(self) -> tuple[SourceEntry, ...]:
        """Return source snapshot entries (alias for ``sources``)."""
        return self.sources

    def to_dict(self) -> dict[str, Any]:
        """Serialize the complete inventory for JSON output."""
        return {
            "root": str(self.root),
            "generated_at": self.generated_at,
            "total_bytes": self.total_bytes,
            "total_size": self.total_bytes,
            "environments": [entry.to_dict() for entry in self.environments],
            "sources": [entry.to_dict() for entry in self.sources],
            "snapshots": [entry.to_dict() for entry in self.sources],
            "logs": [entry.to_dict() for entry in self.logs],
            "cache": [entry.to_dict() for entry in self.cache],
            "locks": [entry.to_dict() for entry in self.locks],
            "leases": [entry.to_dict() for entry in self.leases],
            "tmp": [entry.to_dict() for entry in self.tmp],
            "lease_tombstones": [str(path) for path in self.lease_tombstones],
            "lock_tombstones": [str(path) for path in self.lock_tombstones],
        }


def _lease_maps(
    leases: Sequence[LeaseInfo],
) -> tuple[dict[str, tuple[str, ...]], dict[str, tuple[str, ...]]]:
    env_tokens: dict[str, list[str]] = {}
    source_tokens: dict[str, list[str]] = {}
    for lease in leases:
        if lease.stale:
            continue
        for key in lease.envs:
            env_tokens.setdefault(key, []).append(lease.token)
        for digest in lease.sources:
            source_tokens.setdefault(digest, []).append(lease.token)
    return (
        {key: tuple(sorted(tokens)) for key, tokens in env_tokens.items()},
        {digest: tuple(sorted(tokens)) for digest, tokens in source_tokens.items()},
    )


def _inspect_environment_entry(  # noqa: C901, PLR0912
    store: LocalDirectoryStore,
    key: str,
    *,
    lease_env_tokens: Mapping[str, tuple[str, ...]],
    now: float | None = None,
) -> EnvironmentEntry:
    path = store.env_dir(key)
    size_bytes, file_count, _newest_file_mtime = _scan_stats(path)
    issues: list[str] = []
    metadata: dict[str, Any] = {}
    provider: str | None = None
    root: Path | None = None
    executable: Path | None = None
    metadata_valid = False
    marker_path = path / _COMPLETE_MARKER
    metadata_path = path / _METADATA_FILE
    complete = store.env_ready(key)
    if _is_link_like(marker_path):
        issues.append("complete marker is a symlink or reparse point")
    if _is_link_like(metadata_path):
        issues.append("metadata is a symlink or reparse point")
    created_at: float | None = None
    for candidate in (metadata_path, marker_path):
        try:
            mtime = candidate.lstat().st_mtime
        except OSError:
            continue
        if created_at is None or mtime > created_at:
            created_at = mtime
    modified_at = _oldest_mtime([path, metadata_path, marker_path])
    try:
        metadata = store.read_env_metadata(key)
    except ProvisioningError as error:
        issues.append(error.message)
    else:
        try:
            prepared = PreparedEnvironment.from_metadata(key, metadata)
        except ProvisioningError as error:
            issues.append(error.message)
        else:
            metadata_valid = True
            provider = prepared.provider
            root = prepared.root
            executable = prepared.executable
            issues.extend(validate_prepared_environment(prepared, path))
    if not complete and not any("complete marker" in issue for issue in issues):
        issues.insert(0, "missing complete marker")
    locked = store.lock_is_active(f"env-{key}", now=now)
    tokens = lease_env_tokens.get(key, ())
    leased = bool(tokens)
    active = locked or leased
    if not complete:
        status = "partial"
    elif issues:
        status = "corrupt"
    else:
        status = "ready"
    return EnvironmentEntry(
        key=key,
        path=path,
        status=status,
        ready=status == "ready",
        provider=provider,
        size_bytes=size_bytes,
        file_count=file_count,
        created_at=created_at,
        modified_at=modified_at,
        metadata_valid=metadata_valid,
        root=root,
        executable=executable,
        active=active,
        locked=locked,
        leased=leased,
        lease_tokens=tokens,
        issues=tuple(dict.fromkeys(issues)),
        metadata=_sanitize_value(dict(metadata)),
        _raw_metadata=dict(metadata),
    )


def _verify_source_snapshot(  # noqa: C901, PLR0912, PLR0915
    path: Path,
    digest: str,
    *,
    verify_hashes: bool,
) -> tuple[list[str], int | None, int]:
    issues: list[str] = []
    manifest_path = path / _MANIFEST_NAME
    archive_path = path / _ARCHIVE_NAME
    tree_path = path / _TREE_NAME
    manifest_entries: int | None = None
    manifest_size = 0
    if _is_link_like(path):
        issues.append("snapshot directory is a symlink or reparse point")
    if _is_link_like(manifest_path):
        issues.append("snapshot manifest is a symlink or reparse point")
    elif not _regular_file_without_link(manifest_path):
        issues.append("missing snapshot manifest")
    else:
        try:
            manifest_size = manifest_path.lstat().st_size
            raw = manifest_path.read_bytes()
            manifest = json.loads(raw.decode("utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            issues.append(f"invalid snapshot manifest: {error}")
            manifest = None
        if manifest is not None:
            if not isinstance(manifest, dict) or not isinstance(
                manifest.get("entries"), list
            ):
                issues.append("snapshot manifest has invalid structure")
            else:
                entries = manifest["entries"]
                manifest_entries = len(entries)
                schema_version = manifest.get("schema_version")
                if isinstance(schema_version, bool) or schema_version != SCHEMA_VERSION:
                    issues.append(
                        "unsupported snapshot manifest schema version: "
                        f"{schema_version!r}"
                    )
                expected_digest = hashlib.sha256(raw).hexdigest()
                if expected_digest != digest:
                    issues.append("snapshot manifest digest does not match directory")
                resolved_tree: Path | None = None
                if _is_link_like(tree_path):
                    issues.append("snapshot tree is a symlink or reparse point")
                elif not tree_path.is_dir():
                    issues.append("missing snapshot tree directory")
                else:
                    try:
                        candidate_tree = tree_path.resolve(strict=True)
                        resolved_snapshot = path.resolve(strict=True)
                    except OSError:
                        issues.append("snapshot tree is not accessible")
                    else:
                        if not candidate_tree.is_relative_to(resolved_snapshot):
                            issues.append(
                                "snapshot tree resolves outside snapshot directory"
                            )
                        else:
                            resolved_tree = candidate_tree
                if resolved_tree is not None:
                    expected_paths: set[str] = set()
                    for entry in entries:
                        if not isinstance(entry, dict):
                            issues.append("snapshot manifest entry is not an object")
                            continue
                        rel = entry.get("path")
                        entry_type = entry.get("type")
                        if not isinstance(rel, str) or not rel:
                            issues.append("snapshot manifest entry has invalid path")
                            continue
                        parts = rel.split("/")
                        if (
                            "\\" in rel
                            or any(part in {"", ".", ".."} for part in parts)
                            or (os.name == "nt" and ":" in rel)
                        ):
                            issues.append(f"unsafe path in snapshot manifest: {rel!r}")
                            continue
                        if entry_type not in {"file", "symlink"}:
                            issues.append(
                                f"unsupported snapshot entry type for {rel!r}: "
                                f"{entry_type!r}"
                            )
                            continue
                        target = tree_path.joinpath(*parts)
                        try:
                            resolved_target = target.resolve(strict=False)
                        except OSError:
                            issues.append(f"unsafe path in snapshot manifest: {rel!r}")
                            continue
                        if not resolved_target.is_relative_to(resolved_tree):
                            issues.append(f"unsafe path in snapshot manifest: {rel!r}")
                            continue
                        current = tree_path
                        parent_is_link = False
                        for part in parts[:-1]:
                            current = current / part
                            if _is_link_like(current):
                                parent_is_link = True
                                break
                        if parent_is_link:
                            issues.append(f"unsafe path in snapshot manifest: {rel!r}")
                            continue
                        expected_paths.add(rel)
                        try:
                            target_stat = target.lstat()
                        except OSError:
                            issues.append(f"missing snapshot file: {rel}")
                            continue
                        if entry_type == "symlink":
                            if not stat.S_ISLNK(target_stat.st_mode):
                                issues.append(f"snapshot entry is not a symlink: {rel}")
                            else:
                                try:
                                    link_target = str(target.readlink()).replace(
                                        "\\", "/"
                                    )
                                except OSError as error:
                                    issues.append(
                                        f"cannot read snapshot symlink {rel}: {error}"
                                    )
                                else:
                                    if entry.get("target") != link_target:
                                        issues.append(
                                            f"snapshot symlink target changed: {rel}"
                                        )
                        elif entry_type == "file":
                            if _is_link_like(target) or not stat.S_ISREG(
                                target_stat.st_mode
                            ):
                                issues.append(f"snapshot entry is not a file: {rel}")
                            elif entry.get("size") != target_stat.st_size:
                                issues.append(f"snapshot file size changed: {rel}")
                            elif verify_hashes:
                                try:
                                    actual = hashlib.sha256(
                                        target.read_bytes()
                                    ).hexdigest()
                                except OSError as error:
                                    issues.append(
                                        f"cannot read snapshot file {rel}: {error}"
                                    )
                                else:
                                    if entry.get("sha256") != actual:
                                        issues.append(
                                            f"snapshot file digest changed: {rel}"
                                        )
                    actual_paths: set[str] = set()
                    stack: list[tuple[Path, str]] = [(tree_path, "")]
                    while stack:
                        current_dir, prefix = stack.pop()
                        try:
                            children = list(os.scandir(current_dir))
                        except OSError:
                            continue
                        for child in children:
                            rel = f"{prefix}/{child.name}" if prefix else child.name
                            child_path = Path(child.path)
                            try:
                                child_stat = child_path.lstat()
                            except OSError:
                                continue
                            if _is_link_like(child_path) or stat.S_ISLNK(
                                child_stat.st_mode
                            ):
                                actual_paths.add(rel)
                            elif stat.S_ISDIR(child_stat.st_mode):
                                stack.append((child_path, rel))
                            else:
                                actual_paths.add(rel)
                    extra = sorted(actual_paths - expected_paths)
                    if extra:
                        shown = ", ".join(extra[:_MAX_ISSUE_LIST])
                        suffix = ""
                        if len(extra) > _MAX_ISSUE_LIST:
                            suffix = f" (+{len(extra) - _MAX_ISSUE_LIST} more)"
                        issues.append(f"extra snapshot files: {shown}{suffix}")
    if _is_link_like(archive_path):
        issues.append("snapshot archive is a symlink or reparse point")
    elif not _regular_file_without_link(archive_path):
        issues.append("missing snapshot archive")
    return issues, manifest_entries, manifest_size


def _inspect_source_entry(
    store: LocalDirectoryStore,
    digest: str,
    *,
    lease_source_tokens: Mapping[str, tuple[str, ...]],
    verify_hashes: bool,
    now: float | None = None,
) -> SourceEntry:
    path = store.source_dir(digest)
    size_bytes, file_count, _newest_file_mtime = _scan_stats(path)
    marker_path = path / _COMPLETE_MARKER
    complete = store.source_ready(digest)
    created_at: float | None = None
    time_candidates = (
        path / _MANIFEST_NAME,
        path / _ARCHIVE_NAME,
        marker_path,
    )
    for candidate in time_candidates:
        try:
            mtime = candidate.lstat().st_mtime
        except OSError:
            continue
        if created_at is None or mtime > created_at:
            created_at = mtime
    modified_at = _oldest_mtime([path, *time_candidates])
    issues, manifest_entries, manifest_size = _verify_source_snapshot(
        path, digest, verify_hashes=verify_hashes
    )
    if _is_link_like(marker_path):
        issues.insert(0, "complete marker is a symlink or reparse point")
    elif not complete:
        issues.insert(0, "missing complete marker")
    locked = store.lock_is_active(f"source-{digest}", now=now)
    tokens = lease_source_tokens.get(digest, ())
    leased = bool(tokens)
    active = locked or leased
    if not complete:
        status = "partial"
    elif issues:
        status = "corrupt"
    else:
        status = "ready"
    archive_path = path / _ARCHIVE_NAME
    archive_present = _regular_file_without_link(archive_path)
    try:
        archive_size = archive_path.lstat().st_size if archive_present else 0
    except OSError:
        archive_present = False
        archive_size = 0
    return SourceEntry(
        digest=digest,
        path=path,
        status=status,
        ready=status == "ready",
        size_bytes=size_bytes,
        file_count=file_count,
        created_at=created_at,
        modified_at=modified_at,
        tree_path=path / _TREE_NAME,
        manifest_path=path / _MANIFEST_NAME,
        archive_path=archive_path,
        archive_present=archive_present,
        archive_size=archive_size,
        manifest_size=manifest_size,
        manifest_entries=manifest_entries,
        active=active,
        locked=locked,
        leased=leased,
        lease_tokens=tokens,
        issues=tuple(dict.fromkeys(issues)),
    )


def _list_cache_entries(store: LocalDirectoryStore) -> list[CacheEntry]:
    entries: list[CacheEntry] = []
    cache_root = store.root / "cache"
    if cache_root.is_dir() and not _is_link_like(cache_root):
        children = sorted(cache_root.iterdir(), key=lambda item: item.name)
        if children:
            for child in children:
                if _is_link_like(child) or not child.is_dir():
                    continue
                size, count, modified = _scan_stats(child)
                entries.append(
                    CacheEntry(
                        name=f"cache/{child.name}",
                        path=child,
                        size_bytes=size,
                        file_count=count,
                        modified_at=modified,
                    )
                )
        else:
            size, count, modified = _scan_stats(cache_root)
            entries.append(
                CacheEntry(
                    name="cache",
                    path=cache_root,
                    size_bytes=size,
                    file_count=count,
                    modified_at=modified,
                )
            )
    for name in ("pixi-home", "apptainer-cache"):
        path = store.root / name
        if path.is_dir() and not _is_link_like(path):
            size, count, modified = _scan_stats(path)
            entries.append(
                CacheEntry(
                    name=name,
                    path=path,
                    size_bytes=size,
                    file_count=count,
                    modified_at=modified,
                )
            )
    entries.sort(key=lambda entry: entry.name)
    return entries


def _list_lock_entries(
    store: LocalDirectoryStore,
    *,
    now: float | None = None,
) -> list[LockEntry]:
    locks_dir = store.locks_dir
    if not locks_dir.is_dir():
        return []
    result: list[LockEntry] = []
    try:
        children = sorted(locks_dir.iterdir(), key=lambda item: item.name)
    except OSError:
        return []
    for child in children:
        if not child.name.endswith(".lock") or not child.is_dir():
            continue
        if _is_link_like(child):
            continue
        key = child.name[:-5]
        if not _is_safe_name(key):
            continue
        owner = store.read_lock_owner(key)
        active = store.lock_is_active(key, now=now)
        created_at: float | None = None
        if owner is not None:
            raw_created = owner.get("created", owner.get("created_at"))
            if isinstance(raw_created, (int, float)) and not isinstance(
                raw_created, bool
            ):
                created_at = float(raw_created)
        try:
            modified_at = child.lstat().st_mtime
        except OSError:
            modified_at = 0.0
        result.append(
            LockEntry(
                key=key,
                path=child,
                active=active,
                stale=not active,
                owner=owner,
                created_at=created_at,
                modified_at=modified_at,
            )
        )
    return result


def _list_tmp_entries(store: LocalDirectoryStore) -> list[TempEntry]:
    tmp_dir = store.tmp_dir
    if not tmp_dir.is_dir():
        return []
    try:
        children = sorted(tmp_dir.iterdir(), key=lambda item: item.name)
    except OSError:
        return []
    result: list[TempEntry] = []
    for child in children:
        size, _count, _modified = _scan_stats(child)
        result.append(
            TempEntry(
                name=child.name,
                path=child,
                size_bytes=size,
                modified_at=_oldest_mtime([child]),
                is_dir=child.is_dir() and not _is_link_like(child),
            )
        )
    return result


def list_inventory(  # noqa: C901, PLR0912, PLR0915
    store_or_root: LocalDirectoryStore | Path,
    *,
    now: float | None = None,
    verify_hashes: bool = True,
) -> StoreInventory:
    """Collect a complete deterministic inventory of a local store.

    Parameters
    ----------
    store_or_root : LocalDirectoryStore | Path
        The store or its root directory. A missing root yields an empty inventory.
    now : float | None
        Timestamp used to judge leases; defaults to the store clock.
    verify_hashes : bool
        Whether source snapshot file hashes are verified (default ``True``).

    Returns
    -------
    StoreInventory
        Environments, snapshots, logs, caches, locks, leases and temp entries.

    """
    store = (
        store_or_root
        if isinstance(store_or_root, LocalDirectoryStore)
        else LocalDirectoryStore(Path(store_or_root))
    )
    store._validate_root()  # noqa: SLF001
    current = store.now() if now is None else now
    if not store.root.is_dir():
        return StoreInventory(
            root=store.root,
            environments=(),
            sources=(),
            logs=(),
            cache=(),
            locks=(),
            leases=(),
            tmp=(),
            total_bytes=0,
            generated_at=current,
        )
    leases = store.list_leases(now=current)
    lease_tombstones = tuple(store.lease_tombstones())
    lock_tombstones = tuple(store.lock_tombstones())
    lease_envs, lease_sources = _lease_maps(leases)
    environments: list[EnvironmentEntry] = []
    envs_dir = store.envs_dir
    if envs_dir.is_dir():
        try:
            children = sorted(envs_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            children = []
        for child in children:
            if _is_link_like(child) or not child.is_dir():
                continue
            if not _is_safe_name(child.name):
                continue
            environments.append(
                _inspect_environment_entry(
                    store,
                    child.name,
                    lease_env_tokens=lease_envs,
                    now=current,
                )
            )
    sources: list[SourceEntry] = []
    sources_dir = store.sources_dir
    if sources_dir.is_dir():
        try:
            children = sorted(sources_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            children = []
        for child in children:
            if _is_link_like(child) or not child.is_dir():
                continue
            if not _is_safe_name(child.name):
                continue
            sources.append(
                _inspect_source_entry(
                    store,
                    child.name,
                    lease_source_tokens=lease_sources,
                    verify_hashes=verify_hashes,
                    now=current,
                )
            )
    logs: list[LogEntry] = []
    logs_dir = store.logs_dir
    if logs_dir.is_dir():
        try:
            children = sorted(logs_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            children = []
        for child in children:
            if not child.is_file() or _is_link_like(child):
                continue
            if not child.name.endswith(".log"):
                continue
            key = child.name[:-4]
            if not _is_safe_name(key):
                continue
            size, _count, modified = _scan_stats(child)
            locked = store.lock_is_active(f"env-{key}", now=current)
            leased = key in lease_envs
            logs.append(
                LogEntry(
                    key=key,
                    path=child,
                    size_bytes=size,
                    modified_at=modified,
                    active=locked or leased,
                    locked=locked,
                    leased=leased,
                )
            )
    cache = _list_cache_entries(store)
    locks = _list_lock_entries(store, now=current)
    tmp = _list_tmp_entries(store)
    total_bytes = (
        sum(entry.size_bytes for entry in environments)
        + sum(entry.size_bytes for entry in sources)
        + sum(entry.size_bytes for entry in logs)
        + sum(entry.size_bytes for entry in cache)
        + sum(entry.size_bytes for entry in tmp)
        + sum(_scan_stats(entry.path)[0] for entry in locks)
        + sum(_scan_stats(lease.path)[0] for lease in leases)
        + sum(_scan_stats(path)[0] for path in lease_tombstones)
        + sum(_scan_stats(path)[0] for path in lock_tombstones)
    )
    return StoreInventory(
        root=store.root,
        environments=tuple(environments),
        sources=tuple(sources),
        logs=tuple(logs),
        cache=tuple(cache),
        locks=tuple(locks),
        leases=tuple(leases),
        tmp=tuple(tmp),
        total_bytes=total_bytes,
        generated_at=current,
        lease_tombstones=lease_tombstones,
        lock_tombstones=lock_tombstones,
    )


def _spec_store_root(spec: EnvironmentSpec) -> Path:
    return resolve_store_path(str(spec.store), Path(spec.root))


def _resolve_store_override(
    project: ProjectConfig,
    store_root: Path | str | None,
) -> Path | None:
    """Resolve an explicit store override with the shared store-path rules."""
    if store_root is None:
        return None
    return resolve_store_path(str(store_root), project.root)


def _platform_mismatches(target: TargetPlatform, python: str | None) -> list[str]:
    local = local_target_platform(python)
    mismatches: list[str] = []
    if target.os.lower() != local.os.lower():
        mismatches.append(f"os {target.os!r} != {local.os!r}")
    if target.arch.lower() != local.arch.lower():
        mismatches.append(f"arch {target.arch!r} != {local.arch!r}")
    if target.libc and local.libc and target.libc != local.libc:
        mismatches.append(f"libc {target.libc!r} != {local.libc!r}")
    if (
        target.python_implementation
        and target.python_implementation.lower() != local.python_implementation.lower()
    ):
        mismatches.append(
            f"python_implementation {target.python_implementation!r} "
            f"!= {local.python_implementation!r}"
        )
    return mismatches


def _key_inputs_for_spec(
    spec: EnvironmentSpec,
    target: TargetPlatform,
) -> dict[str, Any]:
    try:
        provider = provider_for(spec.provider)
        return dict(provider.key_inputs(spec.with_target(target), target))
    except ProvisioningError:
        return {}


@dataclass(frozen=True)
class PrepareEntry:
    """Result of planning or preparing one named environment."""

    name: str
    key: str | None
    provider: str | None
    target: TargetPlatform | None
    store: Path
    env_dir: Path | None
    log_path: Path | None
    action: str
    status: str
    ready: bool
    cached: bool
    dry_run: bool
    compatible: bool
    key_inputs: Mapping[str, Any]
    issues: tuple[str, ...]
    error: str | None
    error_code: str | None
    log_tail: str | None
    metadata: Mapping[str, Any]
    _raw_metadata: Mapping[str, Any] = field(
        default_factory=dict, repr=False, compare=False
    )
    prepared: PreparedEnvironment | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        """Sanitize public metadata at construction time."""
        if not isinstance(self.metadata, Mapping):
            return
        sanitized = _sanitize_value(dict(self.metadata))
        if sanitized != dict(self.metadata):
            object.__setattr__(self, "metadata", sanitized)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the preparation entry for JSON output."""
        return {
            "name": self.name,
            "key": self.key,
            "provider": self.provider,
            "target": self.target.to_dict() if self.target is not None else None,
            "store": str(self.store),
            "env_dir": str(self.env_dir) if self.env_dir is not None else None,
            "log_path": str(self.log_path) if self.log_path is not None else None,
            "paths": {
                "store": str(self.store),
                "env_dir": (str(self.env_dir) if self.env_dir is not None else None),
                "log": (str(self.log_path) if self.log_path is not None else None),
            },
            "action": self.action,
            "status": self.status,
            "ready": self.ready,
            "cached": self.cached,
            "dry_run": self.dry_run,
            "compatible": self.compatible,
            "key_inputs": _sanitize_value(dict(self.key_inputs)),
            "issues": [redact_text(issue) for issue in self.issues],
            "error": redact_text(self.error) if self.error else None,
            "error_code": self.error_code,
            "log_tail": redact_text(self.log_tail) if self.log_tail else None,
            "metadata": _sanitize_value(dict(self.metadata)),
        }


@dataclass(frozen=True)
class PreparationReport:
    """Summary of planning or preparing one or more environments."""

    root: Path
    dry_run: bool
    entries: tuple[PrepareEntry, ...]
    generated_at: float

    @property
    def ok(self) -> bool:
        """Return whether every requested environment succeeded or is planned."""
        return all(entry.error is None for entry in self.entries)

    @property
    def errors(self) -> tuple[str, ...]:
        """Return error messages for failed entries."""
        return tuple(entry.error for entry in self.entries if entry.error is not None)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the report for JSON output."""
        return {
            "root": str(self.root),
            "dry_run": self.dry_run,
            "ok": self.ok,
            "generated_at": self.generated_at,
            "entries": [entry.to_dict() for entry in self.entries],
        }


def _prepare_entry_target(
    manager: RuntimeManager,
    spec: EnvironmentSpec,
    target: TargetPlatform | Callable[[], TargetPlatform] | None,
) -> TargetPlatform:
    return manager.resolve_target(spec, target)


def replace_spec_store(spec: EnvironmentSpec, store: Path) -> EnvironmentSpec:
    """Return a copy of an environment spec pointing at another store."""
    return EnvironmentSpec(
        name=spec.name,
        provider=spec.provider,
        root=spec.root,
        selection=spec.selection,
        python=spec.python,
        store=store,
        lock_drift=spec.lock_drift,
        target=spec.target,
        source_roots=spec.source_roots,
        lock_digest=spec.lock_digest,
        manifest_digest=spec.manifest_digest,
        image_uri=spec.image_uri,
        image_runtime=spec.image_runtime,
        schema_version=spec.schema_version,
    )


def prepare_environments(  # noqa: PLR0913
    config: ProjectConfig | Mapping[str, Any] | Path | str | None = None,
    names: Sequence[str] | None = None,
    *,
    root: Path | str | None = None,
    config_path: Path | str | None = None,
    store_root: Path | str | None = None,
    dry_run: bool = False,
    target: TargetPlatform | Callable[[], TargetPlatform] | None = None,
    manager: RuntimeManager | None = None,
    cancel: Event | None = None,
    now: float | None = None,
) -> PreparationReport:
    """Plan or eagerly prepare named environments from project configuration.

    Dry runs compute providers, targets, keys, stores and paths without invoking a
    package manager, network, subprocess, or creating the store.

    Parameters
    ----------
    config : ProjectConfig | Mapping[str, Any] | Path | str | None
        A loaded project configuration, resolved config mapping, project path, or
        ``None`` for the current directory.
    names : Sequence[str] | None
        Environment names to process. Defaults to all configured managed environments.
    root : Path | str | None
        Project root used when ``config`` is not already loaded.
    config_path : Path | str | None
        Explicit configuration file path.
    store_root : Path | str | None
        Optional store override for all selected environments.
    dry_run : bool
        Compute the plan without preparing anything.
    target : TargetPlatform | Callable[[], TargetPlatform] | None
        Optional target override for environments without an explicit target.
    manager : RuntimeManager | None
        Reuse an existing runtime manager and its leases.
    cancel : Event | None
        Optional cancellation event passed through to preparation.
    now : float | None
        Timestamp recorded in the report.

    Returns
    -------
    PreparationReport
        Planned or actual preparation results for each requested environment.

    """
    project = _coerce_project_config(config, root=root, config_path=config_path)
    manager_obj = manager or RuntimeManager()
    owns_manager = manager is None
    current = time.time() if now is None else now
    override = _resolve_store_override(project, store_root)
    environments = dict(project.environments)
    if names is None or len(names) == 0:
        selected_names = [name for name in sorted(environments) if name != "existing"]
        if not selected_names:
            detected = detect_provider(project.root)
            if detected != "existing":
                environments["auto"] = _resolve_auto_spec(
                    project.root, store_root=override
                )
                selected_names = ["auto"]
    else:
        selected_names = []
        for raw_name in names:
            name = str(raw_name)
            if name not in environments and name == "auto":
                environments["auto"] = _resolve_auto_spec(
                    project.root, store_root=override
                )
            if name not in environments:
                available = ", ".join(sorted(environments)) or "(none)"
                msg = "PYTASK-ENV-102"
                raise ProvisioningError(
                    msg,
                    f"Unknown environment {name!r}.",
                    phase="config",
                    details=f"Available environments: {available}.",
                    remediation="Define the environment or check the requested name.",
                )
            selected_names.append(name)
    if override is not None:
        environments = {
            key: replace_spec_store(spec, override)
            for key, spec in environments.items()
        }

    entries: list[PrepareEntry] = []
    try:
        entries.extend(
            _prepare_one(
                project,
                name,
                environments[name],
                manager_obj,
                dry_run=dry_run,
                target=target,
                cancel=cancel,
                now=current,
            )
            for name in selected_names
        )
    finally:
        if owns_manager:
            manager_obj.close()
    return PreparationReport(
        root=project.root,
        dry_run=dry_run,
        entries=tuple(entries),
        generated_at=current,
    )


def _prepare_one(  # noqa: PLR0913
    project: ProjectConfig,
    name: str,
    spec: EnvironmentSpec,
    manager: RuntimeManager,
    *,
    dry_run: bool,
    target: TargetPlatform | Callable[[], TargetPlatform] | None,
    cancel: Event | None,
    now: float | None = None,
) -> PrepareEntry:
    store = manager.store(_spec_store_root(spec))
    if spec.provider == "existing":
        workspace = PreparedWorkspace(
            digest="",
            root=spec.root,
            source_map={str(project.root): str(project.root)},
        )
        prepared = PreparedEnvironment.from_spec(
            spec, key="existing", root=workspace.root
        )
        key_inputs = _key_inputs_for_spec(spec, local_target_platform(spec.python))
        return PrepareEntry(
            name=name,
            key="existing",
            provider="existing",
            target=local_target_platform(spec.python),
            store=store.root,
            env_dir=None,
            log_path=None,
            action="existing",
            status="existing",
            ready=True,
            cached=True,
            dry_run=dry_run,
            compatible=True,
            key_inputs=key_inputs,
            issues=(),
            error=None,
            error_code=None,
            log_tail=None,
            metadata={},
            prepared=prepared,
        )

    store._validate_root()  # noqa: SLF001
    resolved_target = _prepare_entry_target(manager, spec, target)
    spec_with_target = spec.with_target(resolved_target)
    key = manager.environment_key(spec_with_target, resolved_target)
    key_inputs = _key_inputs_for_spec(spec_with_target, resolved_target)
    env_dir = store.env_dir(key)
    log_path = store.env_log(key)
    mismatches = _platform_mismatches(resolved_target, spec.python)
    compatible = not mismatches
    leases = store.list_leases(now=now)
    lease_envs, _source_sets = _lease_maps(leases)
    mismatch_issues: list[str] = []
    if mismatches:
        mismatch_issues.append(
            "target platform differs from prepare host: " + ", ".join(mismatches)
        )
    pre_issues = list(mismatch_issues)
    existing_status = "missing"
    existing_ready = False
    if env_dir.exists():
        current_entry = _inspect_environment_entry(
            store, key, lease_env_tokens=lease_envs, now=now
        )
        existing_status = current_entry.status
        existing_ready = current_entry.ready
        pre_issues.extend(current_entry.issues)
    elif log_path.exists():
        existing_status = "partial"
    if dry_run:
        action = "reuse" if existing_ready else "prepare"
        return PrepareEntry(
            name=name,
            key=key,
            provider=spec.provider,
            target=resolved_target,
            store=store.root,
            env_dir=env_dir,
            log_path=log_path,
            action=action,
            status=existing_status if existing_ready else "planned",
            ready=existing_ready and compatible,
            cached=existing_ready,
            dry_run=True,
            compatible=compatible,
            key_inputs=key_inputs,
            issues=tuple(dict.fromkeys(pre_issues)),
            error=None,
            error_code=None,
            log_tail=None,
            metadata={},
        )

    workspace = PreparedWorkspace(
        digest="",
        root=spec.root,
        source_map={str(project.root): str(project.root)},
    )
    try:
        prepared = manager.ensure_environment(
            spec_with_target,
            resolved_target,
            workspace,
            cancel=cancel,
        )
    except ProvisioningError as error:
        tail = tail_file(log_path, lines=20) if log_path.exists() else ""
        safe_message = redact_text(error.message)
        return PrepareEntry(
            name=name,
            key=key,
            provider=spec.provider,
            target=resolved_target,
            store=store.root,
            env_dir=env_dir,
            log_path=log_path,
            action="failed",
            status="failed",
            ready=False,
            cached=False,
            dry_run=False,
            compatible=compatible,
            key_inputs=key_inputs,
            issues=tuple(dict.fromkeys([*pre_issues, safe_message])),
            error=redact_text(str(error)),
            error_code=error.code,
            log_tail=redact_text(tail) if tail else None,
            metadata={},
        )
    final_leases = store.list_leases(now=now)
    final_envs, _source_sets = _lease_maps(final_leases)
    entry = _inspect_environment_entry(store, key, lease_env_tokens=final_envs, now=now)
    reused = existing_ready and entry.ready
    return PrepareEntry(
        name=name,
        key=key,
        provider=prepared.provider,
        target=resolved_target,
        store=store.root,
        env_dir=env_dir,
        log_path=log_path,
        action="reuse" if reused else "prepare",
        status=entry.status,
        ready=entry.ready,
        cached=reused,
        dry_run=False,
        compatible=compatible,
        key_inputs=key_inputs,
        issues=tuple(dict.fromkeys([*mismatch_issues, *entry.issues])),
        error=None if entry.ready else "Prepared environment is not ready.",
        error_code=None if entry.ready else "PYTASK-ENV-140",
        log_tail=None,
        metadata=_sanitize_value(dict(entry._raw_metadata)),  # noqa: SLF001
        _raw_metadata=dict(entry._raw_metadata),  # noqa: SLF001
        prepared=prepared,
    )


def _sanitize_value(value: Any) -> Any:  # noqa: ANN401
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for key, item in value.items():
            name = str(key)
            if name in {"environment", "env"} and isinstance(item, Mapping):
                result[name] = redact_environment(item)
            else:
                result[name] = _sanitize_value(item)
        return result
    if isinstance(value, (list, tuple)):
        return [_sanitize_value(item) for item in value]
    if isinstance(value, str):
        return redact_text(value)
    return value


def _activation_summary(
    prepared: PreparedEnvironment,
    workspace: PreparedWorkspace,
) -> tuple[dict[str, Any] | None, tuple[str, ...]]:
    try:
        activation = build_activation(
            prepared,
            workspace,
            fallback_python=Path(sys.executable),
        )
    except ProvisioningError as error:
        return None, (redact_text(error.message),)
    summary = {
        "argv_prefix": _redact_argv(activation.argv_prefix),
        "environment": redact_environment(activation.environment),
        "source_root": str(activation.source_root),
        "extra_sys_path": [
            redact_text(str(path)) for path in activation.extra_sys_path
        ],
        "source_map": {
            str(original): redact_text(str(mapped))
            for original, mapped in activation.source_map.items()
        },
        "working_directory": str(activation.working_directory),
    }
    return summary, ()


@dataclass(frozen=True)
class Inspection:
    """Detailed inspection of one named environment, key, or source snapshot."""

    query: str
    kind: str
    name: str | None
    key: str | None
    digest: str | None
    provider: str | None
    selection: Mapping[str, Any] | None
    target: Mapping[str, Any] | None
    key_inputs: Mapping[str, Any]
    store_root: Path
    paths: Mapping[str, str]
    status: str
    cache_hit: bool
    metadata: Mapping[str, Any]
    environment: EnvironmentEntry | None
    snapshot: SourceEntry | None
    source_map: Mapping[str, str]
    issues: tuple[str, ...]
    log: LogEntry | None
    log_tail: str | None
    activation: Mapping[str, Any] | None
    source_snapshots: tuple[str, ...]

    @property
    def readiness(self) -> str:
        """Return the readable readiness/status label."""
        return self.status

    @property
    def logs(self) -> tuple[LogEntry, ...]:
        """Return logs associated with the inspected entry."""
        return (self.log,) if self.log is not None else ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize the inspection result for JSON output."""
        return {
            "query": self.query,
            "kind": self.kind,
            "name": self.name,
            "key": self.key,
            "digest": self.digest,
            "provider": self.provider,
            "selection": dict(self.selection) if self.selection else None,
            "target": dict(self.target) if self.target else None,
            "key_inputs": _sanitize_value(dict(self.key_inputs)),
            "store_root": str(self.store_root),
            "paths": dict(self.paths),
            "status": self.status,
            "readiness": self.status,
            "cache_hit": self.cache_hit,
            "metadata": _sanitize_value(dict(self.metadata)),
            "environment": (
                self.environment.to_dict() if self.environment is not None else None
            ),
            "snapshot": self.snapshot.to_dict() if self.snapshot is not None else None,
            "source_map": dict(self.source_map),
            "issues": [redact_text(issue) for issue in self.issues],
            "log": self.log.to_dict() if self.log is not None else None,
            "logs": [self.log.to_dict()] if self.log is not None else [],
            "log_tail": redact_text(self.log_tail) if self.log_tail else None,
            "activation": dict(self.activation) if self.activation else None,
            "source_snapshots": list(self.source_snapshots),
        }


def _candidate_store_roots(
    project: ProjectConfig,
    *,
    store_root: Path | str | None = None,
) -> list[Path]:
    roots: set[Path] = {
        (project.root / ".pytask" / "store").resolve(),
    }
    for spec in project.environments.values():
        roots.add(_spec_store_root(spec))
    if store_root is not None:
        roots.add(Path(store_root).resolve())
    return sorted(roots, key=lambda path: path.as_posix())


def _latest_workspace_for_store(
    store: LocalDirectoryStore,
    project: ProjectConfig,
    *,
    verify_hashes: bool = False,
    now: float | None = None,
) -> tuple[PreparedWorkspace, tuple[str, ...], str | None]:
    sources = [
        _inspect_source_entry(
            store,
            digest,
            lease_source_tokens={},
            verify_hashes=verify_hashes,
            now=now,
        )
        for digest in _safe_children(store.sources_dir)
    ]
    ready = [entry for entry in sources if entry.ready]
    ready.sort(key=lambda entry: (entry.modified_at, entry.digest))
    source_digests = tuple(entry.digest for entry in sources)
    if project.workspace.sync == "off" or not ready:
        workspace = PreparedWorkspace(
            digest="",
            root=project.root,
            source_map={str(project.root): str(project.root)},
        )
        return workspace, source_digests, None
    latest = ready[-1]
    workspace = PreparedWorkspace(
        digest=latest.digest,
        root=latest.tree_path,
        archive=latest.archive_path,
        manifest_path=latest.manifest_path,
        source_map={str(project.root): str(latest.tree_path)},
    )
    return workspace, source_digests, latest.digest


def _safe_children(path: Path) -> list[str]:
    if not path.is_dir():
        return []
    try:
        children = sorted(path.iterdir(), key=lambda item: item.name)
    except OSError:
        return []
    return [
        child.name
        for child in children
        if child.is_dir() and not _is_link_like(child) and _is_safe_name(child.name)
    ]


def _inspect_environment_key(  # noqa: C901, PLR0912, PLR0913, PLR0915
    query: str,
    project: ProjectConfig,
    store: LocalDirectoryStore,
    key: str,
    *,
    name: str | None = None,
    spec: EnvironmentSpec | None = None,
    target: TargetPlatform | None = None,
    key_inputs: Mapping[str, Any] | None = None,
    verify_hashes: bool,
    now: float | None = None,
) -> Inspection:
    store._validate_root()  # noqa: SLF001
    leases = store.list_leases(now=now)
    lease_envs, _lease_sources = _lease_maps(leases)
    entry: EnvironmentEntry | None = None
    if store.env_dir(key).exists():
        entry = _inspect_environment_entry(
            store, key, lease_env_tokens=lease_envs, now=now
        )
    metadata: dict[str, Any] = (
        dict(entry._raw_metadata) if entry is not None else {}  # noqa: SLF001
    )
    prepared: PreparedEnvironment | None = None
    if metadata:
        try:
            prepared = PreparedEnvironment.from_metadata(key, metadata)
        except ProvisioningError:
            prepared = None
    nested = metadata.get("metadata")
    nested_mapping = nested if isinstance(nested, Mapping) else {}
    provider = (
        (spec.provider if spec is not None else None)
        or (prepared.provider if prepared is not None else None)
        or (entry.provider if entry is not None else None)
    )
    selection: Mapping[str, Any] | None = None
    if spec is not None:
        selection = spec.selection.to_dict()
    elif isinstance(nested_mapping.get("selection"), Mapping):
        selection = dict(nested_mapping["selection"])
    resolved_target = target
    if resolved_target is None and isinstance(nested_mapping.get("target"), Mapping):
        try:
            resolved_target = TargetPlatform.from_dict(nested_mapping["target"])
        except (KeyError, TypeError, ValueError):
            resolved_target = None
    if resolved_target is None and spec is not None:
        resolved_target = spec.target or local_target_platform(spec.python)
    if resolved_target is None:
        resolved_target = local_target_platform()
    if key_inputs is None:
        if isinstance(nested_mapping, Mapping) and nested_mapping:
            key_inputs = dict(nested_mapping)
        else:
            key_inputs = {}
    source_map: dict[str, str] = {}
    activation_summary: dict[str, Any] | None = None
    issues: list[str] = []
    if prepared is not None:
        workspace, source_digests, _digest = _latest_workspace_for_store(
            store, project, verify_hashes=verify_hashes, now=now
        )
        activation_summary, activation_issues = _activation_summary(prepared, workspace)
        issues.extend(activation_issues)
        if activation_summary is not None:
            source_map = dict(activation_summary["source_map"])
        else:
            source_map = dict(workspace.source_map)
    else:
        source_digests = tuple(
            entry.digest
            for entry in (
                _inspect_source_entry(
                    store,
                    digest,
                    lease_source_tokens={},
                    verify_hashes=verify_hashes,
                    now=now,
                )
                for digest in _safe_children(store.sources_dir)
            )
        )
        source_map = {str(project.root): str(project.root)}
    if entry is not None:
        issues.extend(entry.issues)
    log_path = store.env_log(key)
    log_entry: LogEntry | None = None
    log_tail: str | None = None
    if log_path.is_file():
        size, _count, modified = _scan_stats(log_path)
        locked = store.lock_is_active(f"env-{key}", now=now)
        leased = key in lease_envs
        log_entry = LogEntry(
            key=key,
            path=log_path,
            size_bytes=size,
            modified_at=modified,
            active=locked or leased,
            locked=locked,
            leased=leased,
        )
        tail = tail_file(log_path, lines=20)
        log_tail = redact_text(tail) if tail else None
    if spec is not None and spec.provider == "existing":
        status = "ready"
        cache_hit = True
        issues = []
        source_map = {str(project.root): str(project.root)}
        prepared = PreparedEnvironment.from_spec(
            spec, key="existing", root=project.root
        )
        activation_summary, activation_issues = _activation_summary(
            prepared,
            PreparedWorkspace(
                digest="",
                root=project.root,
                source_map={str(project.root): str(project.root)},
            ),
        )
        issues.extend(activation_issues)
    elif entry is not None:
        status = entry.status
        cache_hit = entry.ready
    else:
        status = "missing"
        cache_hit = False
        if not issues:
            issues.append("environment directory does not exist")
    paths: dict[str, str] = {
        "store": str(store.root),
        "env_dir": str(store.env_dir(key)),
        "log": str(log_path),
        "sources_dir": str(store.sources_dir),
    }
    if entry is not None:
        paths["env_root"] = str(entry.root) if entry.root else str(entry.path)
        if entry.executable is not None:
            paths["executable"] = str(entry.executable)
    elif prepared is not None:
        paths["env_root"] = str(prepared.root)
        if prepared.executable is not None:
            paths["executable"] = str(prepared.executable)
    return Inspection(
        query=query,
        kind="environment",
        name=name,
        key=key,
        digest=None,
        provider=provider,
        selection=selection,
        target=resolved_target.to_dict() if resolved_target is not None else None,
        key_inputs=dict(key_inputs),
        store_root=store.root,
        paths=paths,
        status=status,
        cache_hit=cache_hit,
        metadata=cast("dict[str, Any]", _sanitize_value(metadata)),
        environment=entry,
        snapshot=None,
        source_map=source_map,
        issues=tuple(dict.fromkeys(issues)),
        log=log_entry,
        log_tail=log_tail,
        activation=activation_summary,
        source_snapshots=source_digests,
    )


def _inspect_snapshot(  # noqa: PLR0913
    query: str,
    project: ProjectConfig,
    store: LocalDirectoryStore,
    digest: str,
    *,
    verify_hashes: bool,
    now: float | None = None,
) -> Inspection:
    store._validate_root()  # noqa: SLF001
    leases = store.list_leases(now=now)
    _lease_envs, lease_sources = _lease_maps(leases)
    snapshot = _inspect_source_entry(
        store,
        digest,
        lease_source_tokens=lease_sources,
        verify_hashes=verify_hashes,
        now=now,
    )
    source_map = {str(project.root): str(snapshot.tree_path)}
    paths = {
        "store": str(store.root),
        "source_dir": str(snapshot.path),
        "tree": str(snapshot.tree_path),
        "manifest": str(snapshot.manifest_path),
        "archive": str(snapshot.archive_path),
        "sources_dir": str(store.sources_dir),
    }
    metadata: dict[str, Any] = {
        "digest": digest,
        "manifest_entries": snapshot.manifest_entries,
        "archive_present": snapshot.archive_present,
    }
    return Inspection(
        query=query,
        kind="snapshot",
        name=None,
        key=digest,
        digest=digest,
        provider=None,
        selection=None,
        target=None,
        key_inputs={},
        store_root=store.root,
        paths=paths,
        status=snapshot.status,
        cache_hit=snapshot.ready,
        metadata=metadata,
        environment=None,
        snapshot=snapshot,
        source_map=source_map,
        issues=snapshot.issues,
        log=None,
        log_tail=None,
        activation=None,
        source_snapshots=(digest,),
    )


def inspect_environment(  # noqa: C901, PLR0912, PLR0913
    query: str,
    config: ProjectConfig | Mapping[str, Any] | Path | str | None = None,
    *,
    root: Path | str | None = None,
    config_path: Path | str | None = None,
    store_root: Path | str | None = None,
    verify_hashes: bool = True,
    now: float | None = None,
) -> Inspection:
    """Inspect a named environment, environment key, or source snapshot digest.

    The result includes metadata, provider, selection, key inputs, paths,
    readiness/corruption issues, source map, cache-hit state, logs, and a redacted
    activation summary when the environment metadata can be loaded.

    Parameters
    ----------
    query : str
        A configured environment name, an environment key, or a source snapshot
        digest. Prefixes ``env:`` and ``source:`` are supported.
    config : ProjectConfig | Mapping[str, Any] | Path | str | None
        Project configuration or path used to resolve names and stores.
    root : Path | str | None
        Project root when ``config`` is not loaded.
    config_path : Path | str | None
        Explicit configuration file path.
    store_root : Path | str | None
        Additional store root to search.
    verify_hashes : bool
        Whether source snapshot file hashes are verified.
    now : float | None
        Timestamp used for lease staleness checks.

    Returns
    -------
    Inspection
        Structured inspection data.

    Raises
    ------
    ProvisioningError
        If the query cannot be resolved to a named environment, key, or snapshot.

    """
    project = _coerce_project_config(config, root=root, config_path=config_path)
    override_store = _resolve_store_override(project, store_root)
    stores = {
        path: LocalDirectoryStore(path)
        for path in _candidate_store_roots(project, store_root=override_store)
    }
    raw_query = str(query).strip()
    kind_hint: str | None = None
    target_query = raw_query
    if ":" in raw_query:
        prefix, _sep, remainder = raw_query.partition(":")
        if prefix in {"env", "source"} and remainder:
            kind_hint = prefix
            target_query = remainder
    if kind_hint != "source" and target_query in project.environments:
        spec = project.environments[target_query]
        store = LocalDirectoryStore(
            override_store if override_store is not None else _spec_store_root(spec)
        )
        if spec.provider == "existing":
            return _inspect_environment_key(
                raw_query,
                project,
                store,
                "existing",
                name=target_query,
                spec=spec,
                target=local_target_platform(spec.python),
                key_inputs=_key_inputs_for_spec(
                    spec, local_target_platform(spec.python)
                ),
                verify_hashes=verify_hashes,
                now=now,
            )
        resolved_target = spec.target or local_target_platform(spec.python)
        spec_with_target = spec.with_target(resolved_target)
        key = RuntimeManager().environment_key(spec_with_target, resolved_target)
        return _inspect_environment_key(
            raw_query,
            project,
            store,
            key,
            name=target_query,
            spec=spec_with_target,
            target=resolved_target,
            key_inputs=_key_inputs_for_spec(spec_with_target, resolved_target),
            verify_hashes=verify_hashes,
            now=now,
        )

    if kind_hint != "source":
        for env_name, env_spec in sorted(project.environments.items()):
            if env_spec.provider == "existing":
                continue
            env_target = env_spec.target or local_target_platform(env_spec.python)
            env_spec_with_target = env_spec.with_target(env_target)
            try:
                candidate_key = RuntimeManager().environment_key(
                    env_spec_with_target, env_target
                )
            except ProvisioningError:
                continue
            if candidate_key != target_query:
                continue
            matching_store = None
            for store in stores.values():
                if store.env_dir(candidate_key).exists():
                    matching_store = store
                    break
            if matching_store is not None:
                return _inspect_environment_key(
                    raw_query,
                    project,
                    matching_store,
                    candidate_key,
                    name=env_name,
                    spec=env_spec_with_target,
                    target=env_target,
                    key_inputs=_key_inputs_for_spec(env_spec_with_target, env_target),
                    verify_hashes=verify_hashes,
                    now=now,
                )
        for store in stores.values():
            if not _is_safe_name(target_query):
                break
            if store.env_dir(target_query).exists():
                return _inspect_environment_key(
                    raw_query,
                    project,
                    store,
                    target_query,
                    verify_hashes=verify_hashes,
                    now=now,
                )
            if not kind_hint and store.env_log(target_query).is_file():
                return _inspect_environment_key(
                    raw_query,
                    project,
                    store,
                    target_query,
                    verify_hashes=verify_hashes,
                    now=now,
                )
    if kind_hint != "env":
        for store in stores.values():
            if not _is_safe_name(target_query):
                break
            if store.source_dir(target_query).exists():
                return _inspect_snapshot(
                    raw_query,
                    project,
                    store,
                    target_query,
                    verify_hashes=verify_hashes,
                    now=now,
                )
    available = ", ".join(sorted(project.environments)) or "(none)"
    msg = "PYTASK-ENV-160"
    raise ProvisioningError(
        msg,
        f"Unknown environment or key {raw_query!r}.",
        phase="config",
        details=f"Configured environments: {available}.",
        remediation="Inspect a configured environment name, stored key, or snapshot.",
    )


inspect_target = inspect_environment


_PROBE_CODE_TEMPLATE = """\
import sys
modules = ["pytask", "pytask_parallel", "cloudpickle"]
if {require_distributed!r}:
    modules.append("distributed")
missing = []
for name in modules:
    try:
        __import__(name)
    except Exception as exc:
        missing.append("%s: %s: %s" % (name, type(exc).__name__, exc))
print("python=" + sys.version.split()[0])
print("imports=" + ",".join(modules))
if missing:
    print("missing=" + "; ".join(missing))
    raise SystemExit(1)
print("pytask-parallel-probe-ok")
"""


@dataclass(frozen=True)
class WorkerProbe:
    """Result of running an import probe through an activation."""

    ok: bool
    command: tuple[str, ...]
    returncode: int
    output: str
    issues: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize the probe result for JSON output."""
        return {
            "ok": self.ok,
            "command": _redact_argv(self.command),
            "returncode": self.returncode,
            "output": redact_text(self.output),
            "issues": [redact_text(issue) for issue in self.issues],
        }


def probe_environment(  # noqa: PLR0913
    prepared: PreparedEnvironment,
    workspace: PreparedWorkspace,
    *,
    runner: CommandRunner | None = None,
    base_env: Mapping[str, str] | None = None,
    fallback_python: Path | str | None = None,
    require_distributed: bool = False,
    timeout: float = 30.0,
    cwd: Path | None = None,
    log: Path | None = None,
) -> WorkerProbe:
    """Run an interpreter probe through an activation to verify worker imports."""
    try:
        activation = build_activation(
            prepared,
            workspace,
            base_env=base_env,
            fallback_python=(
                fallback_python if fallback_python is not None else Path(sys.executable)
            ),
        )
    except ProvisioningError as error:
        return WorkerProbe(
            ok=False,
            command=(),
            returncode=127,
            output="",
            issues=(redact_text(error.message),),
        )
    code = _PROBE_CODE_TEMPLATE.format(require_distributed=bool(require_distributed))
    command = activation.command(["-c", code])
    run_cwd = cwd
    if run_cwd is None:
        candidate = Path(activation.working_directory)
        run_cwd = candidate if candidate.is_dir() else None
    active_runner = runner if runner is not None else LocalRunner()
    safe_command = tuple(_redact_argv(command))
    try:
        result = active_runner.run(
            command,
            cwd=run_cwd,
            env=activation.environment,
            timeout=timeout,
            cancel=None,
            log=log,
        )
    except ProvisioningError as error:
        output = redact_text(error.details or "")
        return WorkerProbe(
            ok=False,
            command=safe_command,
            returncode=124 if "timed out" in error.message.lower() else 1,
            output=output,
            issues=(redact_text(error.message),),
        )
    except OSError as error:
        return WorkerProbe(
            ok=False,
            command=safe_command,
            returncode=127,
            output="",
            issues=(redact_text(f"worker probe could not start: {error}"),),
        )
    except Exception as error:  # noqa: BLE001
        return WorkerProbe(
            ok=False,
            command=safe_command,
            returncode=1,
            output="",
            issues=(
                redact_text(f"worker probe failed: {type(error).__name__}: {error}"),
            ),
        )
    output = redact_text(result.output)
    issues: list[str] = []
    if result.returncode != 0:
        tail = "\n".join(output.splitlines()[-20:])
        issues.append(
            f"worker probe exited with code {result.returncode}"
            + (f": {tail}" if tail else "")
        )
    elif "pytask-parallel-probe-ok" not in output:
        issues.append("worker probe did not confirm required imports")
    return WorkerProbe(
        ok=not issues,
        command=safe_command,
        returncode=result.returncode,
        output=output,
        issues=tuple(issues),
    )


@dataclass(frozen=True)
class DiagnosticCheck:
    """One doctor diagnostic result."""

    name: str
    status: str
    message: str
    details: tuple[str, ...] = ()
    remediation: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize the check for JSON output."""
        return {
            "name": self.name,
            "status": self.status,
            "message": redact_text(self.message),
            "details": [redact_text(detail) for detail in self.details],
            "remediation": (
                redact_text(self.remediation) if self.remediation is not None else None
            ),
        }


@dataclass(frozen=True)
class DoctorReport:
    """Complete diagnostics report for a project and its environment stores."""

    root: Path
    config_path: Path | None
    checks: tuple[DiagnosticCheck, ...]
    generated_at: float
    config_error: bool = False

    @property
    def errors(self) -> tuple[DiagnosticCheck, ...]:
        """Return checks with error status."""
        return tuple(check for check in self.checks if check.status == "error")

    @property
    def warnings(self) -> tuple[DiagnosticCheck, ...]:
        """Return checks with warning status."""
        return tuple(check for check in self.checks if check.status == "warning")

    @property
    def healthy(self) -> bool:
        """Return whether no check reported an error."""
        return not self.errors

    def to_dict(self) -> dict[str, Any]:
        """Serialize the diagnostics report for JSON output."""
        return {
            "root": str(self.root),
            "config_path": str(self.config_path) if self.config_path else None,
            "generated_at": self.generated_at,
            "healthy": self.healthy,
            "config_error": self.config_error,
            "errors": len(self.errors),
            "warnings": len(self.warnings),
            "checks": [check.to_dict() for check in self.checks],
        }


def _project_requires_distributed(  # noqa: C901
    project: ProjectConfig,
) -> bool:
    for key in (
        "parallel_backend",
        "executor",
        "default_executor",
        "default_async_executor",
    ):
        value = project.raw.get(key)
        if isinstance(value, str) and value.lower() == "dask":
            return True
    tables = [
        project.raw.get("executors"),
        project.raw.get("_named_executors"),
        project.config.get("_named_executors"),
    ]
    for table in tables:
        if not isinstance(table, Mapping):
            continue
        for spec in table.values():
            if isinstance(spec, Mapping) and str(spec.get("type", "")).lower() in {
                "dask",
                "dask-ssh",
            }:
                return True
    for lock_name in ("uv.lock", "pixi.lock"):
        path = project.root / lock_name
        if not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        if re.search(r"""(?m)^name\s*=\s*["']distributed["']""", text) or re.search(
            r"(?m)^\s*name:\s*distributed\b", text
        ):
            return True
    return False


def _check_store_permissions(  # noqa: PLR0911
    store: LocalDirectoryStore,
) -> DiagnosticCheck:
    root = store.root
    if root.exists():
        if _is_link_like(root):
            return DiagnosticCheck(
                "store.permissions",
                "error",
                f"Store root {root} is a symlink.",
                remediation="Use a real directory for the store.",
            )
        if not root.is_dir():
            return DiagnosticCheck(
                "store.permissions",
                "error",
                f"Store root {root} is not a directory.",
                remediation="Choose a directory path for the store.",
            )
        if not os.access(root, os.R_OK | os.W_OK | os.X_OK):
            return DiagnosticCheck(
                "store.permissions",
                "error",
                f"Store root {root} is not readable, writable and searchable.",
                remediation="Fix permissions on the store directory.",
            )
        if os.name == "posix":
            info = root.stat()
            if info.st_mode & (stat.S_IWOTH | stat.S_IWGRP):
                return DiagnosticCheck(
                    "store.permissions",
                    "error",
                    f"Store root {root} is group- or world-writable.",
                    remediation="Run `chmod 700` on the store root.",
                )
            if hasattr(os, "geteuid") and info.st_uid != os.geteuid():
                return DiagnosticCheck(
                    "store.permissions",
                    "error",
                    f"Store root {root} is not owned by the current user.",
                    remediation="Use a store directory owned by your user.",
                )
        return DiagnosticCheck(
            "store.permissions",
            "ok",
            f"Store root {root} is writable.",
        )
    ancestor = root.parent
    while not ancestor.exists() and ancestor != ancestor.parent:
        ancestor = ancestor.parent
    if ancestor.is_dir() and os.access(ancestor, os.W_OK | os.X_OK):
        return DiagnosticCheck(
            "store.permissions",
            "ok",
            f"Store root {root} does not exist yet and can be created.",
        )
    return DiagnosticCheck(
        "store.permissions",
        "error",
        f"Store root {root} does not exist and {ancestor} is not writable.",
        remediation="Choose a writable store directory.",
    )


def _check_store_scratch(store: LocalDirectoryStore) -> DiagnosticCheck:
    candidates = [store.tmp_dir, store.root]
    target = next(
        (
            candidate
            for candidate in candidates
            if candidate.is_dir() and not _is_link_like(candidate)
        ),
        None,
    )
    if target is None:
        return DiagnosticCheck(
            "store.scratch",
            "skipped",
            f"Store scratch at {store.tmp_dir} is not initialized yet.",
        )
    probe_path: Path | None = None
    try:
        descriptor, name = tempfile.mkstemp(prefix=".pytask-doctor-", dir=str(target))
        os.close(descriptor)
        probe_path = Path(name)
    except OSError as error:
        return DiagnosticCheck(
            "store.scratch",
            "error",
            f"Cannot write to store scratch {target}: {error}",
            remediation="Check store permissions and available disk space.",
        )
    finally:
        if probe_path is not None:
            with contextlib.suppress(OSError):
                probe_path.unlink()
    return DiagnosticCheck(
        "store.scratch",
        "ok",
        f"Store scratch {target} is writable.",
    )


def _probe_check(  # noqa: PLR0913
    name: str,
    prepared: PreparedEnvironment,
    workspace: PreparedWorkspace,
    project: ProjectConfig,
    *,
    probes: bool,
    runner: CommandRunner | None,
    require_distributed: bool,
    timeout: float,
) -> DiagnosticCheck:
    if not probes:
        return DiagnosticCheck(
            f"worker.probe.{name}",
            "skipped",
            "Worker import probe skipped.",
        )
    probe = probe_environment(
        prepared,
        workspace,
        runner=runner,
        require_distributed=require_distributed,
        timeout=timeout,
        cwd=project.root,
    )
    if probe.ok:
        return DiagnosticCheck(
            f"worker.probe.{name}",
            "ok",
            "Worker activation imports pytask, pytask_parallel and cloudpickle"
            + (" and distributed." if require_distributed else "."),
        )
    return DiagnosticCheck(
        f"worker.probe.{name}",
        "error",
        "Worker activation probe failed.",
        details=tuple(probe.issues),
        remediation=(
            "Prepare the environment again or add required packages to the lockfile."
        ),
    )


def _interpreter_check(  # noqa: PLR0911
    name: str,
    prepared: PreparedEnvironment,
) -> DiagnosticCheck:
    check_name = f"worker.interpreter.{name}"
    if prepared.executable is not None:
        executable = Path(prepared.executable)
        if not executable.is_file():
            return DiagnosticCheck(
                check_name,
                "error",
                f"Interpreter {executable} does not exist.",
                remediation="Prepare the environment again.",
            )
        if not _is_executable_file(executable):
            return DiagnosticCheck(
                check_name,
                "error",
                f"Interpreter {executable} is not executable.",
                remediation="Fix the executable bit on the interpreter.",
            )
        return DiagnosticCheck(
            check_name,
            "ok",
            f"Interpreter {executable} exists and is executable.",
        )
    if prepared.provider == "image":
        image_path = Path(prepared.root)
        if not image_path.is_file():
            return DiagnosticCheck(
                check_name,
                "error",
                f"Container image {image_path} does not exist.",
                remediation="Prepare the environment again.",
            )
        if not prepared.launch_prefix:
            return DiagnosticCheck(
                check_name,
                "error",
                "Image environment has no launch prefix.",
                remediation="Prepare the environment again.",
            )
        runtime = prepared.launch_prefix[0]
        if shutil.which(runtime) is None:
            return DiagnosticCheck(
                check_name,
                "error",
                f"Container runtime {runtime!r} is not on PATH.",
                remediation=f"Install {runtime} on workers or use another provider.",
            )
        return DiagnosticCheck(
            check_name,
            "ok",
            (
                f"Container image {image_path} exists and runtime {runtime!r} "
                "is available."
            ),
        )
    return DiagnosticCheck(
        check_name,
        "ok",
        "Environment uses the coordinator interpreter.",
    )


def _source_map_check(
    name: str,
    prepared: PreparedEnvironment,
    workspace: PreparedWorkspace,
    project: ProjectConfig,
) -> DiagnosticCheck:
    check_name = f"worker.sources.{name}"
    try:
        activation = build_activation(
            prepared,
            workspace,
            fallback_python=Path(sys.executable),
        )
    except ProvisioningError as error:
        return DiagnosticCheck(
            check_name,
            "error",
            f"Cannot build activation for {name}: {error.message}",
        )
    missing = [
        f"source path {path} does not exist"
        for path in activation.extra_sys_path
        if not Path(path).exists()
    ]
    missing.extend(
        f"source map {original} -> {mapped} does not exist"
        for original, mapped in activation.source_map.items()
        if not Path(mapped).exists()
    )
    if not Path(activation.working_directory).is_dir():
        missing.append(f"working directory {activation.working_directory} is missing")
    if missing:
        return DiagnosticCheck(
            check_name,
            "error",
            f"Activation paths for {name} are incomplete.",
            details=tuple(missing),
            remediation="Recreate the source snapshot or re-prepare the environment.",
        )
    if (
        prepared.provider != "existing"
        and project.workspace.sync != "off"
        and not workspace.digest
    ):
        return DiagnosticCheck(
            check_name,
            "warning",
            f"No source snapshot exists yet for {name}; it is created lazily.",
        )
    return DiagnosticCheck(
        check_name,
        "ok",
        f"Activation source paths and source map exist for {name}.",
        details=tuple(
            f"{original} -> {mapped}"
            for original, mapped in activation.source_map.items()
        ),
    )


def _doctor_store_inventory_checks(
    store: LocalDirectoryStore,
    *,
    now: float | None = None,
) -> list[DiagnosticCheck]:
    checks: list[DiagnosticCheck] = []
    inventory = list_inventory(store, now=now, verify_hashes=True)
    for entry in inventory.environments:
        name = f"environment.{entry.key}"
        if entry.ready:
            checks.append(
                DiagnosticCheck(
                    name,
                    "ok",
                    f"Environment {entry.key} is ready ({entry.provider}).",
                    details=(f"path: {entry.path}",),
                )
            )
        else:
            status = "warning" if entry.active else "error"
            checks.append(
                DiagnosticCheck(
                    name,
                    status,
                    f"Environment {entry.key} is {entry.status}.",
                    details=entry.issues,
                    remediation=(
                        "Run `pytask env clean` to remove the partial directory, "
                        "then prepare it again."
                    ),
                )
            )
    for entry in inventory.sources:
        name = f"snapshot.{entry.digest}"
        if entry.ready:
            checks.append(
                DiagnosticCheck(
                    name,
                    "ok",
                    f"Snapshot {entry.digest[:12]} is ready "
                    f"({entry.manifest_entries or 0} entries).",
                    details=(
                        f"path: {entry.path}",
                        f"archive: {entry.archive_present}",
                    ),
                )
            )
        else:
            status = "warning" if entry.active else "error"
            checks.append(
                DiagnosticCheck(
                    name,
                    status,
                    f"Snapshot {entry.digest[:12]} is {entry.status}.",
                    details=entry.issues,
                    remediation=(
                        "Run `pytask env clean` to remove the broken snapshot."
                    ),
                )
            )
    stale_leases = [lease.token for lease in inventory.leases if lease.stale]
    if stale_leases:
        checks.append(
            DiagnosticCheck(
                "store.leases",
                "warning",
                f"Found {len(stale_leases)} stale lease(s).",
                details=tuple(stale_leases),
                remediation="Run `pytask env clean` to reap stale leases.",
            )
        )
    stale_locks = [lock.key for lock in inventory.locks if lock.stale]
    if stale_locks:
        checks.append(
            DiagnosticCheck(
                "store.locks",
                "warning",
                f"Found {len(stale_locks)} stale lock(s).",
                details=tuple(stale_locks),
                remediation="Run `pytask env clean` to reap stale locks.",
            )
        )
    if inventory.tmp:
        checks.append(
            DiagnosticCheck(
                "store.tmp",
                "warning",
                f"Store scratch contains {len(inventory.tmp)} leftover entry(ies).",
                remediation="Run `pytask env clean` to remove temporary files.",
            )
        )
    return checks


def _doctor_worker_checks(  # noqa: PLR0913
    project: ProjectConfig,
    *,
    probes: bool,
    runner: CommandRunner | None,
    require_distributed: bool,
    timeout: float,
    store_root: Path | None = None,
    now: float | None = None,
) -> list[DiagnosticCheck]:
    checks: list[DiagnosticCheck] = []
    for env_name in sorted(project.environments):
        spec = project.environments[env_name]
        if spec.provider == "existing":
            prepared = PreparedEnvironment.from_spec(
                spec, key="existing", root=project.root
            )
            workspace = PreparedWorkspace(
                digest="",
                root=project.root,
                source_map={str(project.root): str(project.root)},
            )
            checks.append(
                DiagnosticCheck(
                    f"worker.platform.{env_name}",
                    "ok",
                    f"Environment {env_name!r} uses the local platform.",
                )
            )
            checks.append(
                DiagnosticCheck(
                    f"worker.interpreter.{env_name}",
                    "ok" if _is_executable_file(Path(sys.executable)) else "error",
                    f"Existing interpreter is {sys.executable}.",
                )
            )
            checks.append(_source_map_check(env_name, prepared, workspace, project))
            checks.append(
                _probe_check(
                    env_name,
                    prepared,
                    workspace,
                    project,
                    probes=probes,
                    runner=runner,
                    require_distributed=require_distributed,
                    timeout=timeout,
                )
            )
            continue

        resolved_target = spec.target or local_target_platform(spec.python)
        key = RuntimeManager().environment_key(
            spec.with_target(resolved_target), resolved_target
        )
        env_store = LocalDirectoryStore(
            store_root if store_root is not None else _spec_store_root(spec)
        )
        mismatches = _platform_mismatches(resolved_target, spec.python)
        if mismatches:
            checks.append(
                DiagnosticCheck(
                    f"worker.platform.{env_name}",
                    "error",
                    f"Environment {env_name!r} targets an incompatible platform.",
                    details=tuple(mismatches),
                    remediation=(
                        "Prepare the environment on a matching host or adjust the "
                        "target platform."
                    ),
                )
            )
        else:
            checks.append(
                DiagnosticCheck(
                    f"worker.platform.{env_name}",
                    "ok",
                    f"Environment {env_name!r} matches the local platform.",
                )
            )
        try:
            env_store._validate_root()  # noqa: SLF001
            env_exists = env_store.env_dir(key).exists()
        except ProvisioningError as error:
            checks.append(
                DiagnosticCheck(
                    f"worker.environment.{env_name}",
                    "error",
                    f"Environment {env_name!r} has an invalid store entry: "
                    f"{error.message}",
                )
            )
            continue
        if not env_exists:
            checks.append(
                DiagnosticCheck(
                    f"worker.environment.{env_name}",
                    "warning",
                    f"Environment {env_name!r} is not prepared yet (key {key[:12]}).",
                    remediation="Run `pytask env prepare " + env_name + "`.",
                )
            )
            continue
        leases = env_store.list_leases(now=now)
        lease_envs, _lease_sources = _lease_maps(leases)
        entry = _inspect_environment_entry(
            env_store, key, lease_env_tokens=lease_envs, now=now
        )
        if not entry.ready:
            checks.append(
                DiagnosticCheck(
                    f"worker.environment.{env_name}",
                    "error",
                    f"Environment {env_name!r} is {entry.status}.",
                    details=entry.issues,
                    remediation="Clean and prepare the environment again.",
                )
            )
            continue
        try:
            prepared = PreparedEnvironment.from_metadata(
                key,
                entry._raw_metadata,  # noqa: SLF001
            )
        except ProvisioningError as error:
            checks.append(
                DiagnosticCheck(
                    f"worker.environment.{env_name}",
                    "error",
                    f"Cannot load metadata for {env_name!r}: {error.message}",
                )
            )
            continue
        checks.append(
            DiagnosticCheck(
                f"worker.environment.{env_name}",
                "ok",
                f"Environment {env_name!r} is ready (key {key[:12]}).",
                details=(f"path: {entry.path}",),
            )
        )
        checks.append(_interpreter_check(env_name, prepared))
        workspace, _digests, _selected = _latest_workspace_for_store(
            env_store, project, now=now
        )
        checks.append(_source_map_check(env_name, prepared, workspace, project))
        checks.append(
            _probe_check(
                env_name,
                prepared,
                workspace,
                project,
                probes=probes,
                runner=runner,
                require_distributed=require_distributed,
                timeout=timeout,
            )
        )
    return checks


def run_doctor(  # noqa: C901, PLR0912, PLR0913, PLR0915
    config: ProjectConfig | Mapping[str, Any] | Path | str | None = None,
    *,
    root: Path | str | None = None,
    config_path: Path | str | None = None,
    store_root: Path | str | None = None,
    probes: bool = True,
    runner: CommandRunner | None = None,
    timeout: float = 30.0,
    now: float | None = None,
) -> DoctorReport:
    """Diagnose project configuration, stores and worker activation readiness.

    Parameters
    ----------
    config : ProjectConfig | Mapping[str, Any] | Path | str | None
        Project configuration or path.
    root : Path | str | None
        Project root when ``config`` is not loaded.
    config_path : Path | str | None
        Explicit configuration file path.
    probes : bool
        Whether to run subprocess import probes for prepared environments.
    runner : CommandRunner | None
        Optional command runner used for probes.
    timeout : float
        Timeout in seconds for each worker probe.
    now : float | None
        Timestamp recorded in the report.

    Returns
    -------
    DoctorReport
        Diagnostics with stable statuses and remediation hints.

    """
    current = time.time() if now is None else now
    fallback_root = (
        Path(root).expanduser().resolve()
        if root is not None
        else (
            Path(config).expanduser().resolve()
            if isinstance(config, (str, Path))
            else Path.cwd()
        )
    )
    try:
        project = _coerce_project_config(config, root=root, config_path=config_path)
    except Exception as error:  # noqa: BLE001
        check = DiagnosticCheck(
            "config",
            "error",
            str(error),
            remediation="Fix the project configuration and rerun doctor.",
        )
        return DoctorReport(
            root=fallback_root,
            config_path=(
                Path(config_path).expanduser().resolve()
                if config_path is not None
                else None
            ),
            checks=(check,),
            generated_at=current,
            config_error=True,
        )
    checks: list[DiagnosticCheck] = []
    root_path = project.root
    lockfiles = [
        name
        for name in ("uv.lock", "pixi.lock", "pyproject.toml", "pixi.toml")
        if (root_path / name).is_file()
    ]
    try:
        detected = detect_provider(root_path)
    except ProvisioningError as error:
        raw_environments = project.raw.get("environments")
        explicit_providers = isinstance(raw_environments, Mapping) and all(
            isinstance(spec, Mapping)
            and str(spec.get("type", "")).lower() in {"uv", "pixi", "image"}
            for spec in raw_environments.values()
        )
        if "auto" not in project.environments and (
            not raw_environments or explicit_providers
        ):
            checks.append(
                DiagnosticCheck(
                    "config.lockfiles",
                    "warning",
                    (
                        "Found both uv.lock and pixi.lock; auto-detection is "
                        "ambiguous, but configured environments use explicit providers."
                    ),
                    details=tuple(f"found: {name}" for name in lockfiles),
                    remediation=(
                        "Remove one lockfile or keep explicit environment type values."
                    ),
                )
            )
        else:
            checks.append(
                DiagnosticCheck(
                    "config.lockfiles",
                    "error",
                    error.message,
                    remediation=error.remediation,
                )
            )
    else:
        checks.append(
            DiagnosticCheck(
                "config.lockfiles",
                "ok",
                f"Detected provider {detected!r} in {root_path}.",
                details=tuple(f"found: {name}" for name in lockfiles),
            )
        )
    configured = ", ".join(sorted(project.environments)) or "(none)"
    checks.append(
        DiagnosticCheck(
            "config.environments",
            "ok",
            f"Loaded {len(project.environments)} environment(s): {configured}.",
        )
    )

    checked_tools: set[str] = set()
    for spec in sorted(
        project.environments.values(), key=lambda item: (item.provider, item.name)
    ):
        if spec.provider == "existing":
            continue
        if spec.provider == "image":
            tool = spec.image_runtime or "apptainer"
            uri = spec.image_uri or ""
            if "://" not in uri and uri:
                image_path = Path(uri).expanduser()
                if not image_path.is_absolute():
                    image_path = root_path / image_path
                if image_path.is_file():
                    checks.append(
                        DiagnosticCheck(
                            f"image.file.{spec.name}",
                            "ok",
                            f"Local container image {image_path} exists.",
                        )
                    )
                else:
                    checks.append(
                        DiagnosticCheck(
                            f"image.file.{spec.name}",
                            "error",
                            f"Local container image {image_path} does not exist.",
                            remediation="Build or copy the .sif image.",
                        )
                    )
        else:
            tool = spec.provider
        if tool in checked_tools:
            continue
        checked_tools.add(tool)
        location = shutil.which(tool)
        if location is None:
            checks.append(
                DiagnosticCheck(
                    f"provider.tool.{tool}",
                    "error",
                    f"Provider tool {tool!r} was not found on PATH.",
                    remediation=f"Install {tool} on the prepare host.",
                )
            )
        else:
            checks.append(
                DiagnosticCheck(
                    f"provider.tool.{tool}",
                    "ok",
                    f"Provider tool {tool!r} found at {location}.",
                )
            )

    override_store = _resolve_store_override(project, store_root)
    if override_store is not None:
        store_roots: set[Path] = {override_store}
    else:
        store_roots = {(root_path / ".pytask" / "store").resolve()}
        for spec in project.environments.values():
            store_roots.add(_spec_store_root(spec))
    for store_path in sorted(store_roots, key=lambda path: path.as_posix()):
        store = LocalDirectoryStore(store_path)
        checks.append(_check_store_permissions(store))
        checks.append(_check_store_scratch(store))
        if store_path.is_dir():
            try:
                checks.extend(_doctor_store_inventory_checks(store, now=current))
            except ProvisioningError as error:
                checks.append(
                    DiagnosticCheck(
                        "store.inventory",
                        "error",
                        error.message,
                        remediation=error.remediation,
                    )
                )
    checks.extend(
        _doctor_worker_checks(
            project,
            probes=probes,
            runner=runner,
            require_distributed=_project_requires_distributed(project),
            timeout=timeout,
            store_root=override_store,
            now=current,
        )
    )
    return DoctorReport(
        root=root_path,
        config_path=project.config_path,
        checks=tuple(checks),
        generated_at=current,
        config_error=False,
    )


doctor = run_doctor


def parse_duration(value: str | float | timedelta | None) -> float | None:
    """Parse a human duration (``7d``, ``12h``, ``30m``, ``60s``) into seconds."""
    if value is None:
        return None
    if isinstance(value, timedelta):
        seconds = value.total_seconds()
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = float(value)
    elif isinstance(value, str):
        match = _DURATION_PATTERN.match(value)
        if match is None:
            msg = f"Invalid duration {value!r}; use e.g. 30m, 12h or 7d."
            raise ValueError(msg)
        amount = float(match.group(1))
        unit = (match.group(2) or "s").lower()
        multipliers = {
            "s": 1.0,
            "sec": 1.0,
            "secs": 1.0,
            "second": 1.0,
            "seconds": 1.0,
            "m": 60.0,
            "min": 60.0,
            "mins": 60.0,
            "minute": 60.0,
            "minutes": 60.0,
            "h": 3600.0,
            "hr": 3600.0,
            "hrs": 3600.0,
            "hour": 3600.0,
            "hours": 3600.0,
            "d": 86400.0,
            "day": 86400.0,
            "days": 86400.0,
            "w": 604800.0,
            "week": 604800.0,
            "weeks": 604800.0,
        }
        seconds = amount * multipliers[unit]
    else:
        msg = f"Invalid duration {value!r}."
        raise TypeError(msg)
    if seconds < 0:
        msg = f"Duration must not be negative: {value!r}."
        raise ValueError(msg)
    return seconds


def parse_size(value: str | float | None) -> int | None:
    """Parse a human byte size (``500M``, ``10GB``, ``1024``) into integer bytes."""
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        size = int(value)
    elif isinstance(value, str):
        match = _SIZE_PATTERN.match(value)
        if match is None:
            msg = f"Invalid size {value!r}; use e.g. 500M, 10GB or 1024."
            raise ValueError(msg)
        amount = float(match.group(1))
        unit = (match.group(2) or "b").lower()
        multipliers = {
            "b": 1,
            "kb": 1024,
            "k": 1024,
            "kib": 1024,
            "mb": 1024**2,
            "m": 1024**2,
            "mib": 1024**2,
            "gb": 1024**3,
            "g": 1024**3,
            "gib": 1024**3,
            "tb": 1024**4,
            "t": 1024**4,
            "tib": 1024**4,
        }
        size = int(amount * multipliers[unit])
    else:
        msg = f"Invalid size {value!r}."
        raise TypeError(msg)
    if size < 0:
        msg = f"Size must not be negative: {value!r}."
        raise ValueError(msg)
    return size


@dataclass(frozen=True)
class CleanPolicy:
    """Policy controlling which unreferenced store entries may be removed."""

    older_than: float | None = None
    target_size: int | None = None
    all: bool = False
    include_envs: bool = True
    include_sources: bool = True
    include_logs: bool = True
    include_cache: bool = False
    include_tmp: bool = True
    include_locks: bool = True
    include_leases: bool = True
    recent_grace: float = DEFAULT_RECENT_GRACE
    dry_run: bool = False
    now: float | None = None

    @property
    def max_size(self) -> int | None:
        """Return the target size (alias for ``target_size``)."""
        return self.target_size

    def to_dict(self) -> dict[str, Any]:
        """Serialize the policy for JSON output."""
        return {
            "older_than": self.older_than,
            "target_size": self.target_size,
            "all": self.all,
            "include_envs": self.include_envs,
            "include_sources": self.include_sources,
            "include_logs": self.include_logs,
            "include_cache": self.include_cache,
            "include_tmp": self.include_tmp,
            "include_locks": self.include_locks,
            "include_leases": self.include_leases,
            "recent_grace": self.recent_grace,
            "dry_run": self.dry_run,
            "now": self.now,
        }


@dataclass(frozen=True)
class CleanEntry:
    """One planned, removed, or protected entry in a cleanup report."""

    kind: str
    name: str
    path: Path
    size_bytes: int
    reason: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize the cleanup entry for JSON output."""
        return {
            "kind": self.kind,
            "name": self.name,
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class CleanReport:
    """Result of a cleanup plan or execution."""

    root: Path
    dry_run: bool
    removed: tuple[CleanEntry, ...]
    skipped: tuple[CleanEntry, ...]
    freed_bytes: int
    remaining_bytes: int
    generated_at: float
    errors: tuple[str, ...] = ()
    policy: CleanPolicy | None = None

    @property
    def ok(self) -> bool:
        """Return whether no deletion errors occurred."""
        return not self.errors

    @property
    def removed_paths(self) -> tuple[Path, ...]:
        """Return paths removed or planned for removal."""
        return tuple(entry.path for entry in self.removed)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the cleanup report for JSON output."""
        return {
            "root": str(self.root),
            "dry_run": self.dry_run,
            "ok": self.ok,
            "freed_bytes": self.freed_bytes,
            "remaining_bytes": self.remaining_bytes,
            "generated_at": self.generated_at,
            "errors": [redact_text(error) for error in self.errors],
            "policy": self.policy.to_dict() if self.policy is not None else None,
            "removed": [entry.to_dict() for entry in self.removed],
            "skipped": [entry.to_dict() for entry in self.skipped],
        }


@dataclass
class _CleanCandidate:
    kind: str
    name: str
    path: Path
    size_bytes: int
    modified_at: float
    status: str
    lock_key: str | None
    leased: bool
    locked: bool
    protected_reason: str | None = None
    selected: bool = False
    reason: str = ""


_KIND_PRIORITY = {
    "environment": 0,
    "snapshot": 1,
    "log": 2,
    "cache": 3,
    "temporary": 4,
    "lease": 5,
    "lock": 6,
}


def _lock_key(prefix: str, name: str) -> str:
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:16]
    return f"{prefix}-{digest}"


def _remove_path(path: Path, *, root: Path) -> None:
    root_resolved = root.resolve()
    if _is_link_like(path):
        msg = f"Refusing to remove symlink {path}."
        raise OSError(msg)
    try:
        resolved = path.resolve(strict=False)
    except OSError as error:
        raise OSError(str(error)) from error
    if resolved == root_resolved or not resolved.is_relative_to(root_resolved):
        msg = f"Refusing to remove path outside the store: {path}."
        raise OSError(msg)
    if not path.exists() and not _is_link_like(path):
        return
    _remove_tree(path)


def _remove_log_file(store: LocalDirectoryStore, key: str) -> None:
    log_path = store.env_log(key)
    if _is_link_like(log_path):
        msg = f"Refusing to remove symlink {log_path}."
        raise OSError(msg)
    if not _path_within(log_path, store.logs_dir):
        msg = f"Log path outside store: {log_path}."
        raise OSError(msg)
    log_path.unlink(missing_ok=True)


def _scan_clean_candidates(  # noqa: C901, PLR0912, PLR0913, PLR0915
    store: LocalDirectoryStore,
    *,
    current: float,
    active_env_keys: set[str],
    active_source_digests: set[str],
    has_active_leases: bool,
    has_active_other_locks: bool,
) -> tuple[list[_CleanCandidate], list[CleanEntry], int]:
    candidates: list[_CleanCandidate] = []
    skipped_unsafe: list[CleanEntry] = []
    total = 0
    leases = store.list_leases(now=current)
    lease_env_tokens, lease_source_tokens = _lease_maps(leases)
    envs_dir = store.envs_dir
    if envs_dir.is_dir():
        try:
            children = sorted(envs_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            children = []
        for child in children:
            if (
                _is_link_like(child)
                or not child.is_dir()
                or not _is_safe_name(child.name)
            ):
                skipped_unsafe.append(
                    CleanEntry(
                        "environment",
                        child.name,
                        child,
                        0,
                        "unsafe entry",
                    )
                )
                continue
            entry = _inspect_environment_entry(
                store,
                child.name,
                lease_env_tokens=lease_env_tokens,
                now=current,
            )
            lock_key = f"env-{child.name}"
            leased = child.name in active_env_keys
            locked = store.lock_is_active(lock_key, now=current)
            total += entry.size_bytes
            candidates.append(
                _CleanCandidate(
                    kind="environment",
                    name=child.name,
                    path=child,
                    size_bytes=entry.size_bytes,
                    modified_at=entry.modified_at,
                    status=entry.status,
                    lock_key=lock_key,
                    leased=leased,
                    locked=locked,
                )
            )
    sources_dir = store.sources_dir
    if sources_dir.is_dir():
        try:
            children = sorted(sources_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            children = []
        for child in children:
            if (
                _is_link_like(child)
                or not child.is_dir()
                or not _is_safe_name(child.name)
            ):
                skipped_unsafe.append(
                    CleanEntry("snapshot", child.name, child, 0, "unsafe entry")
                )
                continue
            entry = _inspect_source_entry(
                store,
                child.name,
                lease_source_tokens=lease_source_tokens,
                verify_hashes=True,
                now=current,
            )
            lock_key = f"source-{child.name}"
            leased = child.name in active_source_digests
            locked = store.lock_is_active(lock_key, now=current)
            total += entry.size_bytes
            candidates.append(
                _CleanCandidate(
                    kind="snapshot",
                    name=child.name,
                    path=child,
                    size_bytes=entry.size_bytes,
                    modified_at=entry.modified_at,
                    status=entry.status,
                    lock_key=lock_key,
                    leased=leased,
                    locked=locked,
                )
            )
    logs_dir = store.logs_dir
    if logs_dir.is_dir():
        try:
            children = sorted(logs_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            children = []
        for child in children:
            if not child.name.endswith(".log"):
                continue
            if (
                not child.is_file()
                or _is_link_like(child)
                or not _is_safe_name(child.name[:-4])
            ):
                skipped_unsafe.append(
                    CleanEntry("log", child.name, child, 0, "unsafe entry")
                )
                continue
            key = child.name[:-4]
            size, _count, modified = _scan_stats(child)
            lock_key = f"env-{key}"
            total += size
            candidates.append(
                _CleanCandidate(
                    kind="log",
                    name=key,
                    path=child,
                    size_bytes=size,
                    modified_at=modified,
                    status="ready",
                    lock_key=lock_key,
                    leased=key in active_env_keys,
                    locked=store.lock_is_active(lock_key, now=current),
                )
            )
    cache_maintenance = store.maintenance_lock_active("cache")
    for cache_entry in _list_cache_entries(store):
        cache_lock_key = _lock_key("cache", cache_entry.name)
        if has_active_leases or has_active_other_locks:
            cache_protected = "active lease or preparation"
        elif cache_maintenance:
            cache_protected = "locked"
        else:
            cache_protected = None
        total += cache_entry.size_bytes
        candidates.append(
            _CleanCandidate(
                kind="cache",
                name=cache_entry.name,
                path=cache_entry.path,
                size_bytes=cache_entry.size_bytes,
                modified_at=cache_entry.modified_at,
                status="ready",
                lock_key=cache_lock_key,
                leased=False,
                locked=store.lock_is_active(cache_lock_key, now=current)
                or cache_maintenance,
                protected_reason=cache_protected,
            )
        )
    tmp_maintenance = store.maintenance_lock_active("tmp")
    for temp_entry in _list_tmp_entries(store):
        if _is_link_like(temp_entry.path):
            skipped_unsafe.append(
                CleanEntry(
                    "temporary",
                    temp_entry.name,
                    temp_entry.path,
                    0,
                    "unsafe entry",
                )
            )
            continue
        temp_lock_key = _lock_key("tmp", temp_entry.name)
        if has_active_leases:
            temp_protected = "active lease"
        elif has_active_other_locks or tmp_maintenance:
            temp_protected = "locked"
        else:
            temp_protected = None
        total += temp_entry.size_bytes
        candidates.append(
            _CleanCandidate(
                kind="temporary",
                name=temp_entry.name,
                path=temp_entry.path,
                size_bytes=temp_entry.size_bytes,
                modified_at=temp_entry.modified_at,
                status="ready",
                lock_key=temp_lock_key,
                leased=False,
                locked=store.lock_is_active(temp_lock_key, now=current)
                or tmp_maintenance,
                protected_reason=temp_protected,
            )
        )
    for lock in _list_lock_entries(store, now=current):
        if lock.key == _GC_LOCK_KEY:
            continue
        size, _count, _modified = _scan_stats(lock.path)
        total += size
    for lease in leases:
        size, _count, _modified = _scan_stats(lease.path)
        total += size
    return candidates, skipped_unsafe, total


def _refresh_clean_candidate(  # noqa: C901, PLR0911
    store: LocalDirectoryStore,
    candidate: _CleanCandidate,
    *,
    current: float,
    fresh_env_tokens: Mapping[str, tuple[str, ...]],
    fresh_source_tokens: Mapping[str, tuple[str, ...]],
) -> tuple[str, int, float] | None:
    try:
        if candidate.kind == "environment":
            path = store.env_dir(candidate.name)
            if not path.is_dir() or _is_link_like(path):
                return None
            entry = _inspect_environment_entry(
                store,
                candidate.name,
                lease_env_tokens=fresh_env_tokens,
                now=current,
            )
            return entry.status, entry.size_bytes, entry.modified_at
        if candidate.kind == "snapshot":
            path = store.source_dir(candidate.name)
            if not path.is_dir() or _is_link_like(path):
                return None
            entry = _inspect_source_entry(
                store,
                candidate.name,
                lease_source_tokens=fresh_source_tokens,
                verify_hashes=True,
                now=current,
            )
            return entry.status, entry.size_bytes, entry.modified_at
        if candidate.kind == "log":
            path = store.env_log(candidate.name)
            if not path.is_file() or _is_link_like(path):
                return None
            size, _count, modified = _scan_stats(path)
            return "ready", size, modified
        if candidate.kind == "cache":
            path = candidate.path
            if not path.is_dir() or _is_link_like(path):
                return None
            size, _count, modified = _scan_stats(path)
            return "ready", size, modified
        if candidate.kind == "temporary":
            path = candidate.path
            if not path.exists() or _is_link_like(path):
                return None
            size, _count, _modified = _scan_stats(path)
            return "ready", size, _oldest_mtime([path])
    except ProvisioningError:
        return None
    return None


def _has_other_active_locks(
    store: LocalDirectoryStore,
    *,
    current: float,
    exclude_key: str | None,
) -> bool:
    for lock in _list_lock_entries(store, now=current):
        if lock.key in {_GC_LOCK_KEY, exclude_key}:
            continue
        if lock.active:
            return True
    return False


def _clean_locked(  # noqa: C901, PLR0912, PLR0915
    store: LocalDirectoryStore,
    policy: CleanPolicy,
    *,
    current: float,
) -> CleanReport:
    removed: list[CleanEntry] = []
    skipped: list[CleanEntry] = []
    errors: list[str] = []
    leases_before = store.list_leases(now=current)
    if any(
        not lease.stale and lease.record.get("_unreadable") for lease in leases_before
    ):
        code = "PYTASK-STORE-305"
        msg = "Cannot read active lease records; refusing to clean the store."
        raise ProvisioningError(
            code,
            msg,
            phase="store",
            remediation="Retry cleanup when no process is updating lease files.",
        )
    stale_leases = [lease for lease in leases_before if lease.stale]
    stale_locks = store.stale_lock_keys(now=current)
    tombstones = store.lease_tombstones()
    lock_tombstones = store.lock_tombstones()
    tombstone_sizes = {path: _scan_stats(path)[0] for path in tombstones}
    lock_tombstone_sizes = {path: _scan_stats(path)[0] for path in lock_tombstones}
    lease_sizes = {lease.token: _scan_stats(lease.path)[0] for lease in stale_leases}
    lock_sizes = {key: _scan_stats(store.lock_path(key))[0] for key in stale_locks}
    active_env_keys = {
        key for lease in leases_before if not lease.stale for key in lease.envs
    }
    active_source_digests = {
        digest for lease in leases_before if not lease.stale for digest in lease.sources
    }
    has_active_leases = any(not lease.stale for lease in leases_before)
    has_active_other_locks = any(
        lock.active and lock.key != _GC_LOCK_KEY
        for lock in _list_lock_entries(store, now=current)
    )
    candidates, unsafe, total = _scan_clean_candidates(
        store,
        current=current,
        active_env_keys=active_env_keys,
        active_source_digests=active_source_digests,
        has_active_leases=has_active_leases,
        has_active_other_locks=has_active_other_locks,
    )
    total += sum(tombstone_sizes.values()) + sum(lock_tombstone_sizes.values())
    if policy.dry_run:
        reaped_lease_tokens = (
            {lease.token for lease in stale_leases} if policy.include_leases else set()
        )
        reaped_lock_keys = set(stale_locks) if policy.include_locks else set()
        leftover_lease_tombstones: set[Path] = set()
        leftover_lock_tombstones: set[Path] = set()
    else:
        reaped_lease_tokens = (
            set(store.reap_stale_leases(now=current))
            if policy.include_leases and (stale_leases or tombstones)
            else set()
        )
        if policy.include_locks:
            reaped_lock_keys = set(store.reap_stale_locks(now=current))
        else:
            reaped_lock_keys = set()
        leftover_lease_tombstones = (
            set(store.lease_tombstones()) if policy.include_leases else set()
        )
        leftover_lock_tombstones = (
            set(store.lock_tombstones()) if policy.include_locks else set()
        )
    if policy.include_leases:
        for lease in sorted(stale_leases, key=lambda item: item.token):
            if lease.token in reaped_lease_tokens:
                removed.append(
                    CleanEntry(
                        "lease",
                        lease.token,
                        lease.path,
                        lease_sizes[lease.token],
                        "stale lease",
                    )
                )
            else:
                skipped.append(
                    CleanEntry(
                        "lease",
                        lease.token,
                        lease.path,
                        lease_sizes[lease.token],
                        "still active",
                    )
                )
        lease_tombstone_paths = (
            tombstones
            if policy.dry_run
            else list(set(tombstones) | leftover_lease_tombstones)
        )
        for path in sorted(lease_tombstone_paths, key=lambda item: item.name):
            if policy.dry_run or path not in leftover_lease_tombstones:
                removed.append(
                    CleanEntry(
                        "lease",
                        path.name,
                        path,
                        tombstone_sizes.get(path, _scan_stats(path)[0]),
                        "abandoned lease tombstone",
                    )
                )
            else:
                errors.append(f"Could not remove lease tombstone {path.name}.")
                skipped.append(
                    CleanEntry(
                        "lease",
                        path.name,
                        path,
                        tombstone_sizes.get(path, _scan_stats(path)[0]),
                        "removal failed",
                    )
                )
    if policy.include_locks:
        for key in sorted(stale_locks):
            if key in reaped_lock_keys:
                removed.append(
                    CleanEntry(
                        "lock",
                        key,
                        store.lock_path(key),
                        lock_sizes[key],
                        "stale lock",
                    )
                )
            else:
                skipped.append(
                    CleanEntry(
                        "lock",
                        key,
                        store.lock_path(key),
                        lock_sizes[key],
                        "still active",
                    )
                )
        lock_tombstone_paths = (
            lock_tombstones
            if policy.dry_run
            else list(set(lock_tombstones) | leftover_lock_tombstones)
        )
        for path in sorted(lock_tombstone_paths, key=lambda item: item.name):
            if policy.dry_run or path not in leftover_lock_tombstones:
                removed.append(
                    CleanEntry(
                        "lock",
                        path.name,
                        path,
                        lock_tombstone_sizes.get(path, _scan_stats(path)[0]),
                        "abandoned lock tombstone",
                    )
                )
            else:
                errors.append(f"Could not remove lock tombstone {path.name}.")
                skipped.append(
                    CleanEntry(
                        "lock",
                        path.name,
                        path,
                        lock_tombstone_sizes.get(path, _scan_stats(path)[0]),
                        "removal failed",
                    )
                )
    for entry in removed:
        total -= entry.size_bytes
    total = max(total, 0)
    skipped.extend(unsafe)
    selected_env_names: set[str] = set()
    all_env_names = {
        candidate.name for candidate in candidates if candidate.kind == "environment"
    }
    remaining_env_names = set(all_env_names)

    def _category_enabled(kind: str) -> bool:
        if kind == "environment":
            return policy.include_envs
        if kind == "snapshot":
            return policy.include_sources
        if kind == "log":
            return policy.include_logs
        if kind == "cache":
            return policy.include_cache
        if kind == "temporary":
            return policy.include_tmp
        return True

    def _protected_reason(candidate: _CleanCandidate) -> str | None:
        if candidate.protected_reason is not None:
            return candidate.protected_reason
        if candidate.leased:
            return "leased"
        if candidate.locked:
            return "locked"
        return None

    def _is_recent(candidate: _CleanCandidate) -> bool:
        if policy.recent_grace <= 0:
            return False
        return current - candidate.modified_at < policy.recent_grace

    # Garbage (partial/corrupt envs and snapshots) and temporary entries.
    for candidate in sorted(
        candidates, key=lambda item: (_KIND_PRIORITY[item.kind], item.name)
    ):
        if candidate.kind not in {"environment", "snapshot", "temporary"}:
            continue
        if not _category_enabled(candidate.kind):
            skipped.append(
                CleanEntry(
                    candidate.kind,
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    "category disabled",
                )
            )
            continue
        if candidate.kind == "temporary":
            protected = _protected_reason(candidate)
            if protected is not None:
                skipped.append(
                    CleanEntry(
                        candidate.kind,
                        candidate.name,
                        candidate.path,
                        candidate.size_bytes,
                        protected,
                    )
                )
                continue
            candidate.selected = True
            candidate.reason = "temporary"
            continue
        if candidate.status == "ready":
            continue
        protected = _protected_reason(candidate)
        if protected is not None:
            skipped.append(
                CleanEntry(
                    candidate.kind,
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    protected,
                )
            )
            continue
        candidate.selected = True
        candidate.reason = candidate.status
        if candidate.kind == "environment":
            selected_env_names.add(candidate.name)

    for candidate in candidates:
        if not candidate.selected:
            continue
        total -= candidate.size_bytes

    remaining_env_names -= selected_env_names

    # Complete envs, snapshots and caches under age / all / explicit policies.
    age_limit = policy.older_than
    for candidate in sorted(
        candidates, key=lambda item: (_KIND_PRIORITY[item.kind], item.name)
    ):
        if candidate.selected or candidate.kind not in {
            "environment",
            "snapshot",
            "cache",
        }:
            continue
        if not _category_enabled(candidate.kind):
            skipped.append(
                CleanEntry(
                    candidate.kind,
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    "category disabled",
                )
            )
            continue
        protected = _protected_reason(candidate)
        if protected is not None:
            skipped.append(
                CleanEntry(
                    candidate.kind,
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    protected,
                )
            )
            continue
        if policy.all or age_limit is not None:
            if _is_recent(candidate):
                skipped.append(
                    CleanEntry(
                        candidate.kind,
                        candidate.name,
                        candidate.path,
                        candidate.size_bytes,
                        "recently active",
                    )
                )
                continue
            if policy.all:
                candidate.selected = True
                candidate.reason = "all"
            elif age_limit is not None and current - candidate.modified_at >= age_limit:
                candidate.selected = True
                candidate.reason = "older than policy"
            else:
                skipped.append(
                    CleanEntry(
                        candidate.kind,
                        candidate.name,
                        candidate.path,
                        candidate.size_bytes,
                        "not matched policy",
                    )
                )
            if candidate.selected:
                total -= candidate.size_bytes
                if candidate.kind == "environment":
                    remaining_env_names.discard(candidate.name)
        else:
            skipped.append(
                CleanEntry(
                    candidate.kind,
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    "not matched policy",
                )
            )

    # Orphaned logs.
    for candidate in sorted(
        (item for item in candidates if item.kind == "log"),
        key=lambda item: item.name,
    ):
        if not policy.include_logs:
            skipped.append(
                CleanEntry(
                    "log",
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    "category disabled",
                )
            )
            continue
        protected = _protected_reason(candidate)
        if protected is not None:
            skipped.append(
                CleanEntry(
                    "log",
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    protected,
                )
            )
            continue
        if candidate.name in remaining_env_names:
            skipped.append(
                CleanEntry(
                    "log",
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    "environment exists",
                )
            )
            continue
        if _is_recent(candidate):
            skipped.append(
                CleanEntry(
                    "log",
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    "recently active",
                )
            )
            continue
        if policy.all:
            candidate.selected = True
            candidate.reason = "all"
        elif age_limit is not None:
            if current - candidate.modified_at >= age_limit:
                candidate.selected = True
                candidate.reason = "older than policy"
            else:
                skipped.append(
                    CleanEntry(
                        "log",
                        candidate.name,
                        candidate.path,
                        candidate.size_bytes,
                        "not matched policy",
                    )
                )
        else:
            candidate.selected = True
            candidate.reason = "orphaned log"
        if candidate.selected:
            total -= candidate.size_bytes

    # Size policy removes oldest eligible entries until the budget is met.
    if policy.target_size is not None and total > policy.target_size:
        eligible = [
            candidate
            for candidate in candidates
            if not candidate.selected
            and candidate.kind in {"environment", "snapshot", "cache"}
            and _category_enabled(candidate.kind)
            and _protected_reason(candidate) is None
            and not _is_recent(candidate)
        ]
        eligible.sort(
            key=lambda item: (item.modified_at, _KIND_PRIORITY[item.kind], item.name)
        )
        for candidate in eligible:
            if total <= policy.target_size:
                break
            candidate.selected = True
            candidate.reason = "max size"
            total -= candidate.size_bytes
            if candidate.kind == "environment":
                remaining_env_names.discard(candidate.name)
    # Re-sort logs orphan decision if an env was removed by size policy.
    for candidate in candidates:
        if (
            candidate.kind == "log"
            and candidate.selected
            and candidate.name in remaining_env_names
        ):
            candidate.selected = False
            candidate.reason = ""
            total += candidate.size_bytes

    selected = sorted(
        (item for item in candidates if item.selected),
        key=lambda item: (_KIND_PRIORITY[item.kind], item.name),
    )
    remaining_total = total
    if not policy.dry_run:
        for candidate in selected:
            lock_key = candidate.lock_key
            if candidate.kind in {"lease", "lock"}:
                removed.append(
                    CleanEntry(
                        candidate.kind,
                        candidate.name,
                        candidate.path,
                        candidate.size_bytes,
                        candidate.reason,
                    )
                )
                continue
            if lock_key is None:
                skipped.append(
                    CleanEntry(
                        candidate.kind,
                        candidate.name,
                        candidate.path,
                        candidate.size_bytes,
                        "no lock key",
                    )
                )
                continue
            with store.try_lock(lock_key) as acquired, contextlib.ExitStack() as stack:
                if not acquired:
                    remaining_total += candidate.size_bytes
                    skipped.append(
                        CleanEntry(
                            candidate.kind,
                            candidate.name,
                            candidate.path,
                            candidate.size_bytes,
                            "locked",
                        )
                    )
                    continue
                maintenance_scope = (
                    "cache"
                    if candidate.kind == "cache"
                    else "tmp"
                    if candidate.kind == "temporary"
                    else None
                )
                if maintenance_scope is not None and not stack.enter_context(
                    store.try_maintenance_lock(maintenance_scope)
                ):
                    remaining_total += candidate.size_bytes
                    skipped.append(
                        CleanEntry(
                            candidate.kind,
                            candidate.name,
                            candidate.path,
                            candidate.size_bytes,
                            "locked",
                        )
                    )
                    continue
                current_leases = store.list_leases(now=current)
                fresh_envs, fresh_sources = _lease_maps(current_leases)
                fresh_has_active_leases = any(
                    not lease.stale for lease in current_leases
                )
                if candidate.kind == "environment" and candidate.name in fresh_envs:
                    remaining_total += candidate.size_bytes
                    skipped.append(
                        CleanEntry(
                            candidate.kind,
                            candidate.name,
                            candidate.path,
                            candidate.size_bytes,
                            "leased",
                        )
                    )
                    continue
                if candidate.kind == "snapshot" and candidate.name in fresh_sources:
                    remaining_total += candidate.size_bytes
                    skipped.append(
                        CleanEntry(
                            candidate.kind,
                            candidate.name,
                            candidate.path,
                            candidate.size_bytes,
                            "leased",
                        )
                    )
                    continue
                if candidate.kind == "log":
                    try:
                        env_exists = store.env_dir(candidate.name).exists()
                    except ProvisioningError:
                        env_exists = True
                    if candidate.name in fresh_envs or env_exists:
                        remaining_total += candidate.size_bytes
                        skipped.append(
                            CleanEntry(
                                candidate.kind,
                                candidate.name,
                                candidate.path,
                                candidate.size_bytes,
                                "environment exists" if env_exists else "leased",
                            )
                        )
                        continue
                if candidate.kind == "cache":
                    if fresh_has_active_leases:
                        remaining_total += candidate.size_bytes
                        skipped.append(
                            CleanEntry(
                                candidate.kind,
                                candidate.name,
                                candidate.path,
                                candidate.size_bytes,
                                "leased",
                            )
                        )
                        continue
                    if _has_other_active_locks(
                        store,
                        current=current,
                        exclude_key=candidate.lock_key,
                    ):
                        remaining_total += candidate.size_bytes
                        skipped.append(
                            CleanEntry(
                                candidate.kind,
                                candidate.name,
                                candidate.path,
                                candidate.size_bytes,
                                "locked",
                            )
                        )
                        continue
                if candidate.kind == "temporary":
                    if fresh_has_active_leases:
                        remaining_total += candidate.size_bytes
                        skipped.append(
                            CleanEntry(
                                candidate.kind,
                                candidate.name,
                                candidate.path,
                                candidate.size_bytes,
                                "leased",
                            )
                        )
                        continue
                    if _has_other_active_locks(
                        store,
                        current=current,
                        exclude_key=candidate.lock_key,
                    ):
                        remaining_total += candidate.size_bytes
                        skipped.append(
                            CleanEntry(
                                candidate.kind,
                                candidate.name,
                                candidate.path,
                                candidate.size_bytes,
                                "locked",
                            )
                        )
                        continue
                fresh = _refresh_clean_candidate(
                    store,
                    candidate,
                    current=current,
                    fresh_env_tokens=fresh_envs,
                    fresh_source_tokens=fresh_sources,
                )
                if fresh is None:
                    remaining_total += candidate.size_bytes
                    skipped.append(
                        CleanEntry(
                            candidate.kind,
                            candidate.name,
                            candidate.path,
                            candidate.size_bytes,
                            "missing",
                        )
                    )
                    continue
                fresh_status, fresh_size, fresh_modified = fresh
                if (
                    fresh_status,
                    fresh_size,
                    fresh_modified,
                ) != (
                    candidate.status,
                    candidate.size_bytes,
                    candidate.modified_at,
                ):
                    remaining_total += candidate.size_bytes
                    skipped.append(
                        CleanEntry(
                            candidate.kind,
                            candidate.name,
                            candidate.path,
                            candidate.size_bytes,
                            "changed during cleanup",
                        )
                    )
                    continue
                if candidate.reason in {
                    "all",
                    "older than policy",
                    "max size",
                    "orphaned log",
                } and _is_recent(candidate):
                    remaining_total += candidate.size_bytes
                    skipped.append(
                        CleanEntry(
                            candidate.kind,
                            candidate.name,
                            candidate.path,
                            candidate.size_bytes,
                            "recently active",
                        )
                    )
                    continue
                try:
                    if candidate.kind == "environment":
                        store.remove_env(candidate.name)
                    elif candidate.kind == "snapshot":
                        store.remove_source(candidate.name)
                    elif candidate.kind == "log":
                        _remove_log_file(store, candidate.name)
                    else:
                        _remove_path(candidate.path, root=store.root)
                except OSError as error:
                    remaining_total += candidate.size_bytes
                    errors.append(
                        f"Could not remove {candidate.kind} {candidate.name}: {error}"
                    )
                    skipped.append(
                        CleanEntry(
                            candidate.kind,
                            candidate.name,
                            candidate.path,
                            candidate.size_bytes,
                            "removal failed",
                        )
                    )
                    continue
            removed.append(
                CleanEntry(
                    candidate.kind,
                    candidate.name,
                    candidate.path,
                    candidate.size_bytes,
                    candidate.reason,
                )
            )
    else:
        removed.extend(
            CleanEntry(
                candidate.kind,
                candidate.name,
                candidate.path,
                candidate.size_bytes,
                candidate.reason,
            )
            for candidate in selected
        )
    removed.sort(key=lambda item: (_KIND_PRIORITY[item.kind], item.name))
    skipped.sort(key=lambda item: (_KIND_PRIORITY[item.kind], item.name))
    freed = sum(entry.size_bytes for entry in removed)
    remaining = max(remaining_total, 0)
    return CleanReport(
        root=store.root,
        dry_run=policy.dry_run,
        removed=tuple(removed),
        skipped=tuple(skipped),
        freed_bytes=freed,
        remaining_bytes=remaining,
        generated_at=current,
        errors=tuple(errors),
        policy=policy,
    )


def clean_store(  # noqa: PLR0913
    store_or_root: LocalDirectoryStore | Path,
    *,
    policy: CleanPolicy | None = None,
    older_than: str | float | timedelta | None = None,
    max_size: str | float | None = None,
    target_size: str | float | None = None,
    all: bool = False,  # noqa: A002
    include_envs: bool = True,
    include_sources: bool = True,
    include_logs: bool = True,
    include_cache: bool = False,
    include_tmp: bool = True,
    include_locks: bool = True,
    include_leases: bool = True,
    dry_run: bool = False,
    recent_grace: float = DEFAULT_RECENT_GRACE,
    now: float | None = None,
    timeout: float = 60.0,
) -> CleanReport:
    """Safely clean unreferenced store entries while protecting active work.

    Locks, live leases, per-item preparation locks and recently active complete
    entries are never removed. Dry runs perform the same selection without
    mutating the store.

    Parameters
    ----------
    store_or_root : LocalDirectoryStore | Path
        Store or root directory.
    policy : CleanPolicy | None
        Optional complete policy overriding individual keyword arguments.
    older_than : str | float | int | timedelta | None
        Only remove complete entries older than this duration.
    max_size : str | float | int | None
        Target total size in bytes (or human size) after cleanup.
    target_size : str | float | int | None
        Alias for ``max_size``; specifying both is an error.
    all : bool
        Remove all unreferenced complete entries outside the recent grace window.
    include_envs : bool
        Allow removing environments.
    include_sources : bool
        Allow removing source snapshots.
    include_logs : bool
        Allow removing logs.
    include_cache : bool
        Allow removing tool cache directories.
    include_tmp : bool
        Clear store scratch entries.
    include_locks : bool
        Reap stale lock directories.
    include_leases : bool
        Reap stale lease files.
    dry_run : bool
        Report planned removals without deleting anything.
    recent_grace : float
        Age in seconds below which complete entries are considered recently active.
    now : float | None
        Timestamp used for age and lease calculations.
    timeout : float
        Timeout for the exclusive cleanup lock.

    Returns
    -------
    CleanReport
        Removed and skipped entries with sizes and deterministic reasons.

    """
    store = (
        store_or_root
        if isinstance(store_or_root, LocalDirectoryStore)
        else LocalDirectoryStore(Path(store_or_root))
    )
    store._validate_root()  # noqa: SLF001
    if now is not None:
        current = now
    elif policy is not None and policy.now is not None:
        current = policy.now
    else:
        current = store.now()
    if policy is None:
        if max_size is not None and target_size is not None:
            msg = "Specify only one of max_size and target_size."
            raise ValueError(msg)
        size_value = target_size if target_size is not None else max_size
        policy = CleanPolicy(
            older_than=parse_duration(older_than),
            target_size=parse_size(size_value),
            all=bool(all),
            include_envs=include_envs,
            include_sources=include_sources,
            include_logs=include_logs,
            include_cache=include_cache,
            include_tmp=include_tmp,
            include_locks=include_locks,
            include_leases=include_leases,
            recent_grace=recent_grace,
            dry_run=dry_run,
            now=now,
        )
    if not store.root.exists():
        return CleanReport(
            root=store.root,
            dry_run=policy.dry_run,
            removed=(),
            skipped=(),
            freed_bytes=0,
            remaining_bytes=0,
            generated_at=current,
            policy=policy,
        )
    if policy.dry_run:
        return _clean_locked(store, policy, current=current)
    store.ensure()
    with store.lock(_GC_LOCK_KEY, timeout=timeout):
        return _clean_locked(store, policy, current=current)


clean = clean_store
