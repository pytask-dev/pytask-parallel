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
from typing import Self

from pytask_parallel.environments.activation import build_activation
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers import provider_for
from pytask_parallel.environments.providers.base import append_log
from pytask_parallel.environments.runner import LocalRunner
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.store import StoreLease
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import WorkspaceSync
from pytask_parallel.environments.types import digest_json
from pytask_parallel.environments.types import local_target_platform
from pytask_parallel.environments.validation import validate_prepared_environment
from pytask_parallel.environments.workspace import snapshot_workspace

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Iterable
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


@dataclass
class RuntimeHandle:
    """Lazy request passed from an executor to its backend."""

    manager: RuntimeManager
    environment: EnvironmentSpec
    workspace: WorkspaceSpec
    _job_lease: StoreLease | None = None

    def pin(
        self,
        target: TargetPlatform | Callable[[], TargetPlatform] | None = None,
    ) -> StoreLease | None:
        """Acquire a renewed lease protecting a queued job's env and source."""
        resolved = self.manager.resolve_target(self.environment, target)
        env_spec = self.environment.with_target(resolved)
        effective_workspace = self.manager._effective_workspace(  # noqa: SLF001
            env_spec, self.workspace
        )
        store_root = self.manager._store_root(env_spec)  # noqa: SLF001
        key = (
            None
            if env_spec.provider == "existing"
            else self.manager.environment_key(env_spec, resolved)
        )
        has_source_snapshot = effective_workspace.sync != "off"
        if key is None and not has_source_snapshot:
            return None
        lease = self._job_lease
        if lease is None or lease.released:
            lease = self.manager.acquire_lease(
                store_root,
                kind="job",
                label=f"job-{env_spec.name}",
                envs=(key,) if key is not None else (),
            )
            self._job_lease = lease
        elif key is not None:
            lease.add_environment(key)
        if has_source_snapshot:
            prepared_workspace = self.manager.ensure_workspace(
                effective_workspace, store_root=store_root
            )
            if prepared_workspace.digest:
                lease.add_source(prepared_workspace.digest)
        return lease

    def prepare(
        self,
        target: TargetPlatform | Callable[[], TargetPlatform] | None = None,
        *,
        cancel: Event | None = None,
    ) -> PreparedRuntime:
        """Prepare the runtime on the first backend initialization."""
        resolved = self.manager.resolve_target(self.environment, target)
        lease = self.pin(resolved)
        runtime = self.manager.ensure_runtime(
            self.environment,
            self.workspace,
            target=resolved,
            cancel=cancel,
        )
        if lease is not None and runtime.workspace.digest:
            lease.add_source(runtime.workspace.digest)
        return runtime

    def close(self) -> None:
        """Release the queued job lease held by this handle."""
        lease = self._job_lease
        self._job_lease = None
        if lease is not None:
            lease.release()

    def __enter__(self) -> Self:
        """Return this handle for context-manager use."""
        return self

    def __exit__(self, *_exc: object) -> None:
        """Release the queued job lease when leaving a context manager."""
        self.close()


class RuntimeManager:
    """Prepare environments and source snapshots lazily and reuse results."""

    def __init__(self) -> None:
        self._stores: dict[Path, LocalDirectoryStore] = {}
        self._workspace_futures: dict[
            tuple[object, ...], Future[PreparedWorkspace]
        ] = {}
        self._environment_futures: dict[
            tuple[Path, str, Path, tuple[str, ...]], Future[PreparedEnvironment]
        ] = {}
        self._environments: dict[
            tuple[Path, str, Path, tuple[str, ...]], PreparedEnvironment
        ] = {}
        self._leases: dict[Path, StoreLease] = {}
        self._job_leases: list[StoreLease] = []
        self._lock = threading.Lock()

    @staticmethod
    def _store_root(spec: EnvironmentSpec) -> Path:
        """Resolve relative store paths against the project root, never process cwd."""
        root = Path(spec.root).resolve()
        store = Path(spec.store)
        if not store.is_absolute():
            store = root / store
        return store.resolve()

    def _lease_for(self, store_root: Path) -> StoreLease:
        """Return the shared renewed lease protecting this manager's outputs."""
        resolved = Path(store_root).resolve()
        with self._lock:
            lease = self._leases.get(resolved)
        if lease is not None and not lease.released:
            return lease
        store = self.store(resolved)
        created = store.acquire_lease(kind="runtime", label="runtime-manager")
        with self._lock:
            existing = self._leases.get(resolved)
            if existing is not None and not existing.released:
                created.release()
                return existing
            self._leases[resolved] = created
            return created

    def acquire_lease(
        self,
        store_root: Path,
        *,
        kind: str = "job",
        label: str = "",
        envs: Iterable[str] = (),
        sources: Iterable[str] = (),
    ) -> StoreLease:
        """Acquire a separately released lease for queued work or a runtime handle."""
        store = self.store(store_root)
        lease = store.acquire_lease(kind=kind, label=label, envs=envs, sources=sources)
        with self._lock:
            self._job_leases.append(lease)
        return lease

    def close(self) -> None:
        """Release all runtime and job leases owned by this manager."""
        with self._lock:
            leases = list(self._leases.values())
            self._leases.clear()
            jobs = list(self._job_leases)
            self._job_leases.clear()
        for lease in [*leases, *jobs]:
            lease.release()

    def __enter__(self) -> Self:
        """Return this manager for context-manager use."""
        return self

    def __exit__(self, *_exc: object) -> None:
        """Release all leases when leaving a context manager."""
        self.close()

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
                prepared = snapshot_workspace(
                    spec, store, lease=self._lease_for(store_root)
                )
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
        self._lease_for(store.root).add_environment(key)
        source_roots = tuple(spec.source_roots)
        cache_key = (store.root, key, spec.root, source_roots)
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

    @staticmethod
    def _cleanup_environment(
        store: LocalDirectoryStore, key: str, log_path: Path
    ) -> str | None:
        """Remove a failed/partial env without masking the original error."""
        try:
            store.remove_env(key)
        except (OSError, ProvisioningError) as error:
            detail = redact_text(f"{type(error).__name__}: {error}")
            append_log(log_path, f"[cleanup failed: {detail}]")
            return detail
        return None

    def _prepare_environment(  # noqa: C901, PLR0913, PLR0917
        self,
        provider: Any,  # noqa: ANN401
        spec: EnvironmentSpec,
        target: TargetPlatform,
        key: str,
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
                    cleanup_detail = self._cleanup_environment(store, key, log_path)
                    if cleanup_detail is not None:
                        raise
                else:
                    return prepared

            cleanup_detail = self._cleanup_environment(store, key, log_path)
            if cleanup_detail is not None:
                code = "PYTASK-ENV-130"
                msg = (
                    f"Could not remove incomplete {spec.provider} environment "
                    f"before preparation: {cleanup_detail}"
                )
                raise ProvisioningError(
                    code,
                    msg,
                    phase="prepare",
                    log_path=log_path,
                    remediation="Inspect the preparation log and retry.",
                )
            try:
                with store.maintenance_locks():
                    store.ensure()
                    prepared = provider.prepare(
                        spec,
                        target,
                        key=key,
                        store=store,
                        project_root=spec.root,
                        runner=runner,
                        cancel=cancel or Event(),
                        log=log_path,
                    )
                prepared = replace(prepared, source_roots=spec.source_roots)
                self._check_prepared(prepared, store, key, log_path)
                store.write_env_metadata(key, prepared.to_metadata())
                store.mark_env_ready(key)
            except ProvisioningError:
                self._cleanup_environment(store, key, log_path)
                raise
            except Exception as error:
                cleanup_detail = self._cleanup_environment(store, key, log_path)
                safe_error = redact_text(str(error))
                append_log(
                    log_path,
                    f"[prepare failed: {type(error).__name__}: {safe_error}]",
                )
                msg = f"Preparing {spec.provider} environment failed: {safe_error}"
                code = "PYTASK-ENV-130"
                raise ProvisioningError(
                    code,
                    msg,
                    phase="prepare",
                    log_path=log_path,
                    details=(
                        f"cleanup failed: {cleanup_detail}"
                        if cleanup_detail is not None
                        else None
                    ),
                    remediation="Inspect the preparation log and retry.",
                ) from error
            except BaseException as error:
                self._cleanup_environment(store, key, log_path)
                append_log(log_path, f"[prepare aborted: {type(error).__name__}]")
                raise
            return prepared

    def _check_prepared(
        self,
        prepared: PreparedEnvironment,
        store: LocalDirectoryStore,
        key: str,
        log_path: Path,
    ) -> None:
        env_dir = store.env_dir(key)
        issues = validate_prepared_environment(prepared, env_dir)
        if issues:
            cleanup_detail = self._cleanup_environment(store, key, log_path)
            details = list(issues)
            if cleanup_detail is not None:
                details.append(f"cleanup failed: {cleanup_detail}")
            msg = (
                f"Prepared environment {prepared.key} is incomplete or points "
                f"outside its store directory at {prepared.root}."
            )
            code = "PYTASK-ENV-140"
            raise ProvisioningError(
                code,
                msg,
                phase="verify",
                details="; ".join(details),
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

    def _effective_workspace(
        self, environment: EnvironmentSpec, workspace: WorkspaceSpec
    ) -> WorkspaceSpec:
        """Resolve sync policy, store exclusions and local image exclusions."""
        sync: WorkspaceSync = workspace.sync
        if sync == "auto":
            sync = "off" if environment.provider == "existing" else "snapshot"
        effective_workspace = WorkspaceSpec(
            root=workspace.root,
            sync=sync,
            respect_gitignore=workspace.respect_gitignore,
            use_pytaskignore=workspace.use_pytaskignore,
            include=workspace.include,
            exclude=workspace.exclude,
            max_bytes=workspace.max_bytes,
        )
        store_root = self._store_root(environment)
        effective_workspace = self._workspace_with_store_excludes(
            effective_workspace, store_root
        )
        if (
            environment.provider == "image"
            and environment.image_uri
            and "://" not in environment.image_uri
        ):
            try:
                root = effective_workspace.root.resolve()
                image_path = Path(environment.image_uri)
                if not image_path.is_absolute():
                    image_path = environment.root / image_path
                relative_image = image_path.resolve().relative_to(root).as_posix()
            except (OSError, ValueError):
                relative_image = ""
            if relative_image:
                effective_workspace = replace(
                    effective_workspace,
                    exclude=(
                        *effective_workspace.exclude,
                        relative_image,
                    ),
                )
        return effective_workspace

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
        effective_workspace = self._effective_workspace(env_spec, workspace)
        store_root = self._store_root(env_spec)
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
