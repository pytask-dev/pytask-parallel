"""Coordinate lazy environment and workspace preparation once per build."""

from __future__ import annotations

import sys
import threading
from concurrent.futures import Future
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from pathlib import Path
from threading import Event
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.activation import build_activation
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers import provider_for
from pytask_parallel.environments.runner import LocalRunner
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import WorkspaceSync
from pytask_parallel.environments.types import digest_json
from pytask_parallel.environments.types import local_target_platform
from pytask_parallel.environments.workspace import snapshot_workspace

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Mapping

    from pytask_parallel.environments.types import Activation
    from pytask_parallel.environments.types import EnvironmentSpec


@dataclass(frozen=True)
class PreparedRuntime:
    """Prepared environment, source snapshot and their shared launch data."""

    environment: PreparedEnvironment
    workspace: PreparedWorkspace
    fallback_python: Path = field(default_factory=lambda: Path(sys.executable))

    def activate(self, base_env: Mapping[str, str] | None = None) -> Activation:
        """Build activation data for one worker environment."""
        return build_activation(
            self.environment,
            self.workspace,
            base_env=base_env,
            fallback_python=self.fallback_python,
        )


@dataclass(frozen=True)
class RuntimeHandle:
    """Lazy request passed from an executor to its backend."""

    manager: RuntimeManager
    environment: EnvironmentSpec
    workspace: WorkspaceSpec

    def prepare(
        self,
        target: TargetPlatform | Callable[[], TargetPlatform] | None = None,
        *,
        cancel: Event | None = None,
    ) -> PreparedRuntime:
        """Prepare the runtime on the first backend initialization."""
        return self.manager.ensure_runtime(
            self.environment, self.workspace, target=target, cancel=cancel
        )


class RuntimeManager:
    """Prepare environments and source snapshots lazily and reuse results."""

    def __init__(self) -> None:
        self._stores: dict[Path, LocalDirectoryStore] = {}
        self._workspace_futures: dict[
            tuple[object, ...], Future[PreparedWorkspace]
        ] = {}
        self._environment_futures: dict[
            tuple[Path, str, Path, str, tuple[str, ...]], Future[PreparedEnvironment]
        ] = {}
        self._environments: dict[
            tuple[Path, str, Path, str, tuple[str, ...]], PreparedEnvironment
        ] = {}
        self._lock = threading.Lock()

    @staticmethod
    def _store_root(spec: EnvironmentSpec) -> Path:
        """Resolve relative store paths against the project root, never process cwd."""
        root = Path(spec.root).resolve()
        store = Path(spec.store)
        if not store.is_absolute():
            store = root / store
        return store.resolve()

    def store(self, root: Path) -> LocalDirectoryStore:
        """Return the shared store for one root path."""
        resolved = root.resolve()
        with self._lock:
            store = self._stores.get(resolved)
            if store is None:
                store = LocalDirectoryStore(resolved)
                self._stores[resolved] = store
            return store

    def _workspace_key(
        self, spec: WorkspaceSpec, store_root: Path
    ) -> tuple[object, ...]:
        return (
            str(spec.root.resolve()),
            str(store_root.resolve()),
            spec.sync,
            spec.respect_gitignore,
            spec.use_pytaskignore,
            spec.include,
            spec.exclude,
            spec.max_bytes,
        )

    def ensure_workspace(
        self, spec: WorkspaceSpec, *, store_root: Path
    ) -> PreparedWorkspace:
        """Snapshot the working tree once per build/spec."""
        key = self._workspace_key(spec, store_root)
        with self._lock:
            future = self._workspace_futures.get(key)
            leader = future is None
            if future is None:
                future = Future()
                self._workspace_futures[key] = future
        if not leader:
            return future.result()
        try:
            if spec.sync == "off":
                prepared = PreparedWorkspace(
                    digest="",
                    root=spec.root,
                    archive=None,
                    manifest_path=None,
                    source_map={},
                )
            else:
                store = self.store(store_root)
                store.ensure()
                prepared = snapshot_workspace(spec, store)
        except BaseException as error:
            future.set_exception(error)
            raise
        else:
            future.set_result(prepared)
            return prepared

    def environment_key(self, spec: EnvironmentSpec, target: TargetPlatform) -> str:
        """Compute the content-addressed key of a prepared environment."""
        provider = provider_for(spec.provider)
        return digest_json(provider.key_inputs(spec, target))

    def ensure_environment(
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        workspace: PreparedWorkspace,
        *,
        cancel: Event | None = None,
    ) -> PreparedEnvironment:
        """Return a cached environment or prepare it under the key lock."""
        if spec.provider == "existing":
            return PreparedEnvironment.from_spec(
                spec, key="existing", root=workspace.root
            )

        store_root = self._store_root(spec)
        try:
            project_root = Path(spec.root).resolve()
        except OSError:
            project_root = Path(spec.root)
        if store_root == project_root:
            msg = (
                "Environment store must be a dedicated subdirectory, not the "
                "project root itself."
            )
            code = "PYTASK-ENV-102"
            raise ProvisioningError(
                code,
                msg,
                phase="config",
                remediation="Set a store path below the project root.",
            )
        provider = provider_for(spec.provider)
        key = self.environment_key(spec, target)
        store = self.store(store_root)
        store.ensure()
        source_roots = tuple(spec.source_roots)
        cache_key = (
            store.root,
            key,
            spec.root,
            spec.lock_drift,
            source_roots,
        )
        with self._lock:
            cached = self._environments.get(cache_key)
            if cached is not None:
                return replace(cached, source_roots=source_roots)
            future = self._environment_futures.get(cache_key)
            leader = future is None
            if future is None:
                future = Future()
                self._environment_futures[cache_key] = future
        if not leader:
            return future.result()
        try:
            prepared = self._prepare_environment(
                provider,
                spec,
                target,
                key,
                workspace,
                store,
                cancel=cancel,
            )
        except BaseException as error:
            future.set_exception(error)
            raise
        else:
            self._environments[cache_key] = prepared
            future.set_result(prepared)
            return prepared

    def _prepare_environment(  # noqa: PLR0913, PLR0917
        self,
        provider: Any,  # noqa: ANN401
        spec: EnvironmentSpec,
        target: TargetPlatform,
        key: str,
        workspace: PreparedWorkspace,
        store: LocalDirectoryStore,
        *,
        cancel: Event | None,
    ) -> PreparedEnvironment:
        log_path = store.env_log(key)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with store.lock(f"env-{key}"):
            runner = LocalRunner()
            if not log_path.exists():
                log_path.write_text("", encoding="utf-8")
            provider.validate(
                spec,
                target,
                project_root=spec.root,
                runner=runner,
                log=log_path,
            )
            if store.env_ready(key):
                try:
                    metadata = store.read_env_metadata(key)
                    prepared = PreparedEnvironment.from_metadata(key, metadata)
                    if prepared.provider != spec.provider:
                        msg = (
                            f"Cached environment {key!r} has provider "
                            f"{prepared.provider!r}, expected {spec.provider!r}."
                        )
                        code = "PYTASK-ENV-150"
                        raise ProvisioningError(  # noqa: TRY301
                            code,
                            msg,
                            phase="verify",
                            remediation=(
                                "Remove the cached environment and prepare it again."
                            ),
                        )
                    prepared = replace(prepared, source_roots=spec.source_roots)
                    self._check_prepared(prepared, store, key, log_path)
                except ProvisioningError:
                    store.remove_env(key)
                else:
                    return prepared

            store.remove_env(key)
            try:
                prepared = provider.prepare(
                    spec,
                    target,
                    key=key,
                    store=store,
                    project_root=spec.root,
                    source_root=workspace.root,
                    runner=runner,
                    cancel=cancel or Event(),
                    log=log_path,
                )
            except ProvisioningError:
                store.remove_env(key)
                raise
            except Exception as error:
                store.remove_env(key)
                msg = f"Preparing {spec.provider} environment failed: {error}"
                code = "PYTASK-ENV-130"
                raise ProvisioningError(
                    code,
                    msg,
                    phase="prepare",
                    log_path=log_path,
                    remediation="Inspect the preparation log and retry.",
                ) from error
            prepared = replace(prepared, source_roots=spec.source_roots)
            self._check_prepared(prepared, store, key, log_path)
            store.write_env_metadata(key, prepared.to_metadata())
            store.mark_env_ready(key)
            return prepared

    @staticmethod
    def _is_within(path: Path, root: Path) -> bool:
        try:
            return path.resolve().is_relative_to(root.resolve())
        except OSError:
            return False

    def _is_uv_interpreter(self, prepared: PreparedEnvironment, env_dir: Path) -> bool:
        """Allow only the base interpreter link created by uv on Unix."""
        python = prepared.executable
        return (
            prepared.provider == "uv"
            and python is not None
            and python == prepared.root / "bin" / "python"
            and self._is_within(python.parent, env_dir)
            and python.is_symlink()
            and str(python.resolve()) == prepared.metadata.get("base_interpreter")
        )

    def _check_prepared(  # noqa: C901
        self,
        prepared: PreparedEnvironment,
        store: LocalDirectoryStore,
        key: str,
        log_path: Path,
    ) -> None:
        env_dir = store.env_dir(key)
        valid = self._is_within(prepared.root, env_dir) and Path(prepared.root).exists()
        if prepared.executable is not None:
            valid = (
                valid
                and prepared.executable.is_file()
                and (
                    self._is_within(prepared.executable, env_dir)
                    or self._is_uv_interpreter(prepared, env_dir)
                )
            )
        if valid:
            for prefix in prepared.path_prefixes:
                if not self._is_within(prefix, env_dir):
                    valid = False
                    break
        if valid and prepared.provider in {"uv", "pixi"} and not prepared.launch_prefix:
            valid = False
        if valid and prepared.launch_prefix:
            first = prepared.launch_prefix[0]
            if prepared.provider == "image":
                valid = first in {"apptainer", "singularity"}
            elif prepared.executable is None:
                valid = False
            else:
                prefix_executable = Path(first)
                valid = prefix_executable.resolve() == prepared.executable.resolve()
        if valid and prepared.provider == "existing" and prepared.launch_prefix:
            valid = False
        if not valid:
            store.remove_env(key)
            msg = (
                f"Prepared environment {prepared.key} is incomplete or points "
                f"outside its store directory at {prepared.root}."
            )
            code = "PYTASK-ENV-140"
            raise ProvisioningError(
                code,
                msg,
                phase="verify",
                log_path=log_path,
                remediation=(
                    "Check the prepare log or ensure the environment path is shared."
                ),
            )

    def resolve_target(
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform | Callable[[], TargetPlatform] | None = None,
    ) -> TargetPlatform:
        """Use the configured target, a lazy probe, or the local platform."""
        if spec.target is not None:
            return spec.target
        if target is None:
            return local_target_platform(spec.python)
        if isinstance(target, TargetPlatform):
            return target
        return target()

    def _workspace_with_store_excludes(
        self, workspace: WorkspaceSpec, store_root: Path
    ) -> WorkspaceSpec:
        try:
            root = workspace.root.resolve()
            resolved_store = store_root.resolve()
        except OSError:
            return workspace
        if resolved_store == root:
            msg = (
                "Environment store must be a dedicated subdirectory, not the "
                "project root itself."
            )
            code = "PYTASK-ENV-102"
            raise ProvisioningError(
                code,
                msg,
                phase="config",
                remediation="Set a store path below the project root.",
            )
        if not resolved_store.is_relative_to(root):
            return workspace
        relative = resolved_store.relative_to(root).as_posix()
        extra = [relative, f"{relative}/**"]
        exclude = (
            *workspace.exclude,
            *(item for item in extra if item not in workspace.exclude),
        )
        return replace(workspace, exclude=exclude)

    def ensure_runtime(
        self,
        environment: EnvironmentSpec,
        workspace: WorkspaceSpec,
        *,
        target: TargetPlatform | Callable[[], TargetPlatform] | None = None,
        base_env: Mapping[str, str] | None = None,
        cancel: Event | None = None,
    ) -> PreparedRuntime:
        """Prepare both source and environment and return launch data."""
        del base_env
        resolved_target = self.resolve_target(environment, target)
        env_spec = environment.with_target(resolved_target)

        # The default workspace policy snapshots code for managed environments
        # and preserves the old shared-filesystem behavior for fallback envs.
        sync: WorkspaceSync = workspace.sync
        if sync == "auto":
            sync = "off" if env_spec.provider == "existing" else "snapshot"
        effective_workspace = WorkspaceSpec(
            root=workspace.root,
            sync=sync,
            respect_gitignore=workspace.respect_gitignore,
            use_pytaskignore=workspace.use_pytaskignore,
            include=workspace.include,
            exclude=workspace.exclude,
            max_bytes=workspace.max_bytes,
        )
        store_root = self._store_root(env_spec)
        effective_workspace = self._workspace_with_store_excludes(
            effective_workspace, store_root
        )
        if (
            env_spec.provider == "image"
            and env_spec.image_uri
            and "://" not in env_spec.image_uri
        ):
            try:
                root = effective_workspace.root.resolve()
                image_path = Path(env_spec.image_uri)
                if not image_path.is_absolute():
                    image_path = env_spec.root / image_path
                relative_image = image_path.resolve().relative_to(root).as_posix()
            except (OSError, ValueError):
                relative_image = ""
            if relative_image and relative_image not in effective_workspace.exclude:
                effective_workspace = replace(
                    effective_workspace,
                    exclude=(
                        *effective_workspace.exclude,
                        relative_image,
                    ),
                )
        prepared_workspace = self.ensure_workspace(
            effective_workspace, store_root=store_root
        )
        prepared_env = self.ensure_environment(
            env_spec,
            resolved_target,
            prepared_workspace,
            cancel=cancel,
        )
        return PreparedRuntime(
            environment=prepared_env,
            workspace=prepared_workspace,
            fallback_python=Path(sys.executable),
        )


def get_runtime_manager(config: dict[str, Any]) -> RuntimeManager:
    """Attach one lazy runtime manager to a build configuration."""
    manager = config.get("_environment_manager")
    if not isinstance(manager, RuntimeManager):
        manager = RuntimeManager()
        config["_environment_manager"] = manager
    return manager


def resolve_runtime(
    config: dict[str, Any], environment: str | None
) -> RuntimeHandle | None:
    """Attach a lazy environment/workspace request to a remote backend."""
    workspace = config.get("_workspace_spec")
    specs = config.get("_environments", {})
    name = environment
    if name is None:
        if not isinstance(workspace, WorkspaceSpec) or workspace.sync != "snapshot":
            return None
        name = "existing"
    spec = specs.get(name) if isinstance(specs, dict) else None
    if spec is None:
        msg = f"Unknown environment {name!r}."
        if name == "existing":
            return None
        raise ValueError(msg)
    if not isinstance(workspace, WorkspaceSpec):
        workspace = WorkspaceSpec(root=config["root"])
    return RuntimeHandle(get_runtime_manager(config), spec, workspace)
