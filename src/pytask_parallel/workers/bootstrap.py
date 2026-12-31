"""Process-wide initialization, independent of task and executor imports."""

from __future__ import annotations

import importlib
import json
import os
import sys
from dataclasses import asdict
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING

from pytask_parallel.environments.types import digest_json

if TYPE_CHECKING:
    from collections.abc import Mapping
    from collections.abc import Sequence

    from pytask_parallel.environments.manager import PreparedRuntime


_VERSION = 1
_SNAPSHOT_TREE_PARENT_DEPTH = 3


@dataclass(frozen=True)
class WorkerBootstrap:
    """Everything needed before unpickling a worker or task."""

    runtime_key: str
    import_paths: tuple[str, ...]
    source_map: dict[str, str]
    working_directory: str
    replace_paths: bool = False

    @property
    def runtime_id(self) -> str:
        """Identify both the runtime and its process-global import policy."""
        return digest_json((_VERSION, asdict(self)))

    def write(self, directory: Path) -> None:
        """Write a task-independent header in the private job directory."""
        data = {"version": _VERSION, **asdict(self)}
        fd = os.open(
            directory / "bootstrap.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
        )
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(data, stream)

    @classmethod
    def read(cls, directory: Path) -> WorkerBootstrap:
        """Reject unknown protocols before loading executable task data."""
        data = json.loads((directory / "bootstrap.json").read_text(encoding="utf-8"))
        if data.pop("version", None) != _VERSION:
            msg = "Unsupported worker bootstrap version."
            raise ValueError(msg)
        data["import_paths"] = tuple(data["import_paths"])
        return cls(**data)


@dataclass(frozen=True)
class ProcessLaunch:
    """Interpreter and environment delta for an owned worker."""

    argv_prefix: tuple[str, ...]
    environment: Mapping[str, str]
    bootstrap: WorkerBootstrap

    @property
    def process_command(self) -> tuple[str, ...]:
        """Start the one-shot process worker."""
        return (*self.argv_prefix, "-m", "pytask_parallel.workers.process")


def plan_launch(
    runtime: PreparedRuntime | None,
    working_directory: Path,
    base_env: Mapping[str, str],
    *,
    extra_binds: Sequence[Path] = (),
) -> ProcessLaunch:
    """Translate a prepared runtime or the coordinator's interpreter into a launch."""
    if runtime is None or runtime.environment.provider == "existing":
        bootstrap = WorkerBootstrap(
            sys.executable,
            tuple(sys.path),
            {},
            str(working_directory),
            replace_paths=True,
        )
        return ProcessLaunch((sys.executable,), {}, bootstrap)

    activation = runtime.activate(base_env=base_env, extra_binds=extra_binds)
    paths = activation.extra_sys_path
    key = digest_json(
        (
            runtime.environment.key,
            str(runtime.workspace.root),
            activation.argv_prefix,
            activation.environment,
        )
    )
    bootstrap = WorkerBootstrap(
        key, paths, dict(activation.source_map), str(activation.working_directory)
    )
    return ProcessLaunch(activation.argv_prefix, activation.environment, bootstrap)


_lock = Lock()
_active: WorkerBootstrap | None = None


def _normalized_path(value: str | Path, base: Path) -> str:
    path = Path(value)
    if not path.is_absolute():
        path = base / path
    try:
        resolved = path.resolve()
    except (OSError, RuntimeError):
        resolved = Path(os.path.abspath(str(path)))  # noqa: PTH100 - lexical fallback
    return os.path.normcase(str(resolved))


def _under_root(key: str, roots: set[str]) -> bool:
    path = Path(key)
    for root in roots:
        if key == root:
            return True
        try:
            path.relative_to(root)
        except ValueError:
            continue
        return True
    return False


def _removal_roots(  # noqa: C901
    source_map: Mapping[str, str],
    import_paths: Sequence[str],
    base: Path,
) -> tuple[set[str], set[str], set[str]]:
    """Return exact live roots, live source subtrees and protected snapshots."""
    pairs: list[tuple[str, str]] = []
    live_exact: set[str] = set()
    protected: set[str] = set()
    for original, mapped in source_map.items():
        if not isinstance(original, str) or not isinstance(mapped, str):
            continue
        original_key = _normalized_path(original, base)
        mapped_key = _normalized_path(mapped, base)
        if original_key != mapped_key:
            pairs.append((original_key, mapped_key))
            live_exact.add(original_key)
            protected.add(mapped_key)
            mapped_path = Path(mapped_key)
            if (
                mapped_path.name == "tree"
                and len(mapped_path.parents) >= _SNAPSHOT_TREE_PARENT_DEPTH
                and mapped_path.parents[1].name == "sources"
            ):
                protected.add(os.path.normcase(str(mapped_path.parents[2])))
    live_subtrees: set[str] = set()
    for entry in import_paths:
        key = _normalized_path(entry, base)
        for original_key, mapped_key in pairs:
            try:
                relative = Path(key).relative_to(mapped_key)
            except ValueError:
                continue
            if relative.parts:
                live_subtrees.add(os.path.normcase(str(Path(original_key) / relative)))
    for original_key in live_exact:
        src = Path(original_key) / "src"
        if src.is_dir():
            live_subtrees.add(os.path.normcase(str(src.resolve())))
    return live_exact, live_subtrees, protected


def _is_live_entry(
    key: str,
    live_exact: set[str],
    live_subtrees: set[str],
    protected: set[str],
) -> bool:
    if key in live_exact:
        return True
    if _under_root(key, protected):
        return False
    return _under_root(key, live_subtrees)


def _without_live_roots(
    entries: Sequence[str],
    removals: tuple[set[str], set[str], set[str]],
    base: Path,
) -> list[str]:
    live_exact, live_subtrees, protected = removals
    if not live_exact and not live_subtrees:
        return list(entries)
    filtered: list[str] = []
    for entry in entries:
        if not isinstance(entry, str) or not entry or not Path(entry).is_absolute():
            # Empty and relative entries would resolve inside the live project
            # after the worker changes into its working directory.
            continue
        key = _normalized_path(entry, base)
        if _is_live_entry(key, live_exact, live_subtrees, protected):
            continue
        filtered.append(entry)
    return filtered


def initialize_worker(bootstrap: WorkerBootstrap) -> None:
    """Bind an owned interpreter once. A different runtime needs a fresh process."""
    global _active  # noqa: PLW0603
    with _lock:
        if _active is not None:
            require_runtime(bootstrap.runtime_id)
            return
        launch_cwd = Path.cwd()
        removals = _removal_roots(
            bootstrap.source_map, bootstrap.import_paths, launch_cwd
        )
        os.chdir(bootstrap.working_directory)
        filtered_imports = _without_live_roots(
            bootstrap.import_paths, removals, launch_cwd
        )
        if bootstrap.replace_paths:
            sys.path[:] = filtered_imports
        else:
            priority = dict.fromkeys(filtered_imports)
            existing = _without_live_roots(sys.path, removals, launch_cwd)
            sys.path[:] = [*priority, *(p for p in existing if p not in priority)]
        importlib.invalidate_caches()
        if bootstrap.source_map:
            os.environ["PYTASK_SOURCE_MAP"] = json.dumps(bootstrap.source_map)
        else:
            os.environ.pop("PYTASK_SOURCE_MAP", None)
        _active = bootstrap


def require_runtime(runtime_id: str) -> WorkerBootstrap:
    """Fail before decoding a task in an uninitialized or incompatible process."""
    if _active is None or _active.runtime_id != runtime_id:
        msg = "Worker runtime mismatch. Start a fresh worker for this runtime."
        raise RuntimeError(msg)
    return _active
