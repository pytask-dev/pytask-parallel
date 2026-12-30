"""Process-wide initialization, independent of task and executor imports."""

from __future__ import annotations

import importlib
import json
import os
import sys
from dataclasses import asdict
from dataclasses import dataclass
from threading import Lock
from typing import TYPE_CHECKING

from pytask_parallel.environments.types import digest_json

if TYPE_CHECKING:
    from collections.abc import Mapping
    from collections.abc import Sequence
    from pathlib import Path

    from pytask_parallel.environments.manager import PreparedRuntime


_VERSION = 1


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
    if runtime is None or (
        runtime.environment.provider == "existing" and not runtime.workspace.digest
    ):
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
    if runtime.environment.provider == "existing":
        paths = tuple(dict.fromkeys((*paths, *sys.path)))
    key = digest_json(
        (
            runtime.environment.key,
            runtime.workspace.digest,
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


def initialize_worker(bootstrap: WorkerBootstrap) -> None:
    """Bind an owned interpreter once. A different runtime needs a fresh process."""
    global _active  # noqa: PLW0603
    with _lock:
        if _active is not None:
            require_runtime(bootstrap.runtime_id)
            return
        os.chdir(bootstrap.working_directory)
        if bootstrap.replace_paths:
            sys.path[:] = bootstrap.import_paths
        else:
            # Python -m puts the live cwd ahead of inherited PYTHONPATH entries.
            priority = dict.fromkeys(bootstrap.import_paths)
            sys.path[:] = [*priority, *(p for p in sys.path if p not in priority)]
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
