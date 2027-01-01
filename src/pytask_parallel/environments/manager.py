"""Coordinate lazy environment preparation once per build."""

from __future__ import annotations

import contextlib
import sys
import threading
import time
from concurrent.futures import Future
from concurrent.futures import wait
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from threading import Event
from typing import TYPE_CHECKING
from typing import Any
from typing import Self
from typing import cast

from pytask_parallel.environments.activation import build_activation
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers import provider_for
from pytask_parallel.environments.runner import LocalRunner
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import local_target_platform

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Mapping
    from collections.abc import Sequence

    from pytask_parallel.environments.types import Activation
    from pytask_parallel.environments.types import EnvironmentSpec


class _CombinedCancel:
    """Report cancellation from a caller event or manager shutdown."""

    def __init__(self, *events: Event) -> None:
        self._events = events

    def is_set(self) -> bool:
        return any(event.is_set() for event in self._events)


@dataclass(frozen=True)
class PreparedRuntime:
    """Prepared environment and project root with shared launch data."""

    environment: PreparedEnvironment
    workspace: PreparedWorkspace
    fallback_python: Path = field(default_factory=lambda: Path(sys.executable))

    def activate(
        self,
        base_env: Mapping[str, str] | None = None,
        *,
        extra_binds: Sequence[Path] = (),
    ) -> Activation:
        """Build activation data for one worker environment."""
        return build_activation(
            self.environment,
            self.workspace,
            base_env=base_env,
            fallback_python=self.fallback_python,
            extra_binds=extra_binds,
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
    """Prepare environments lazily for one build."""

    def __init__(self) -> None:
        self._stores: dict[Path, LocalDirectoryStore] = {}
        self._environment_futures: dict[
            EnvironmentSpec, Future[PreparedEnvironment]
        ] = {}
        self._owned_builds: list[tuple[LocalDirectoryStore, Path]] = []
        self._runner = LocalRunner()
        self._shutdown = Event()
        self._closed = False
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
        """Return the store for one root path."""
        resolved = root.resolve()
        with self._lock:
            store = self._stores.get(resolved)
            if store is None:
                store = LocalDirectoryStore(resolved)
                self._stores[resolved] = store
            return store

    def _ensure_open(self) -> None:
        if self._closed:
            msg = "Cannot use a closed runtime manager."
            raise RuntimeError(msg)

    def _discard_build_dir(
        self, store: LocalDirectoryStore, build_dir: Path
    ) -> str | None:
        """Remove one failed build directory without masking the caller's error."""
        try:
            store.remove_build_dir(build_dir)
        except (OSError, ValueError) as error:
            return redact_text(f"{type(error).__name__}: {error}")
        with self._lock:
            self._owned_builds = [
                item for item in self._owned_builds if item[1] != build_dir
            ]
        return None

    def _prepare_environment(  # noqa: C901
        self,
        provider: Any,  # noqa: ANN401
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        cancel: Event | None,
    ) -> PreparedEnvironment:
        build_dir: Path | None = None
        store: LocalDirectoryStore | None = None
        if spec.provider == "image" or getattr(provider, "needs_build_dir", False):
            try:
                store = self.store(self._store_root(spec))
                with self._lock:
                    self._ensure_open()
                    store.ensure()
                    build_dir = store.new_build_dir(prefix="env-")
                    self._owned_builds.append((store, build_dir))
            except ProvisioningError:
                raise
            except (OSError, ValueError) as error:
                detail = redact_text(f"{type(error).__name__}: {error}")
                msg = "PYTASK-STORE-300"
                raise ProvisioningError(
                    msg,
                    f"Could not create an image build directory: {detail}",
                    phase="store",
                    remediation=(
                        "Check store permissions and free space, or configure another "
                        "store path."
                    ),
                ) from error
        cancel_token = (
            self._shutdown
            if cancel is None
            else _CombinedCancel(cancel, self._shutdown)
        )
        try:
            return provider.prepare(
                spec,
                target,
                key=build_dir.name if build_dir is not None else spec.name,
                build_dir=build_dir,
                project_root=spec.root,
                runner=self._runner,
                cancel=cast("Event", cancel_token),
            )
        except ProvisioningError:
            if store is not None and build_dir is not None:
                self._discard_build_dir(store, build_dir)
            raise
        except Exception as error:
            cleanup_detail = None
            if store is not None and build_dir is not None:
                cleanup_detail = self._discard_build_dir(store, build_dir)
            detail = redact_text(f"{type(error).__name__}: {error}")
            if cleanup_detail is not None:
                detail = f"{detail}\nCleanup failed: {cleanup_detail}"
            msg = f"Preparing {spec.provider} environment failed: {detail}"
            msg_0 = "PYTASK-ENV-130"
            raise ProvisioningError(
                msg_0,
                msg,
                phase="prepare",
                remediation="Inspect the package manager output and retry.",
            ) from error
        except BaseException:
            if store is not None and build_dir is not None:
                self._discard_build_dir(store, build_dir)
            raise

    def ensure_environment(
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        workspace: PreparedWorkspace,
        *,
        cancel: Event | None = None,
    ) -> PreparedEnvironment:
        """Prepare an environment lazily once per build and target."""
        if spec.provider == "existing":
            with self._lock:
                self._ensure_open()
            return PreparedEnvironment.from_spec(
                spec, key="existing", root=workspace.root
            )

        env_spec = spec.with_target(target)
        with self._lock:
            self._ensure_open()
            future = self._environment_futures.get(env_spec)
            leader = future is None
            if future is None:
                future = Future()
                self._environment_futures[env_spec] = future
        if not leader:
            return future.result()
        try:
            provider = provider_for(env_spec.provider)
            prepared = self._prepare_environment(
                provider,
                env_spec,
                target,
                cancel=cancel,
            )
        except BaseException as error:
            future.set_exception(error)
            raise
        future.set_result(prepared)
        return prepared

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

    def ensure_runtime(
        self,
        environment: EnvironmentSpec,
        workspace: WorkspaceSpec,
        *,
        target: TargetPlatform | Callable[[], TargetPlatform] | None = None,
        base_env: Mapping[str, str] | None = None,
        cancel: Event | None = None,
    ) -> PreparedRuntime:
        """Prepare the environment and return launch data for the original project."""
        del base_env
        resolved_target = self.resolve_target(environment, target)
        env_spec = environment.with_target(resolved_target)
        prepared_workspace = PreparedWorkspace(root=workspace.root)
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

    def close(self, *, cleanup: bool = True, timeout: float = 30.0) -> None:
        """Cancel in-flight preparation and optionally remove image build dirs."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._shutdown.set()
            futures = list(self._environment_futures.values())
        deadline = time.monotonic() + max(0.0, timeout)
        for future in futures:
            if future.done():
                continue
            remaining = max(0.0, deadline - time.monotonic())
            _, pending = wait([future], timeout=remaining)
            if pending:
                msg = "PYTASK-STORE-304"
                raise ProvisioningError(
                    msg,
                    "Timed out waiting for environment preparation to stop; "
                    "owned image build directories were retained.",
                    phase="store",
                    remediation=(
                        "Wait for the preparation command to finish or terminate it, "
                        "then remove retained build directories manually."
                    ),
                )
            with contextlib.suppress(BaseException):
                future.result()
        with self._lock:
            owned = list(self._owned_builds)
            self._owned_builds.clear()
        if not cleanup:
            return
        failures: list[str] = []
        for store, build_dir in owned:
            try:
                store.remove_build_dir(build_dir)
            except (OSError, ValueError) as error:
                failures.append(redact_text(f"{type(error).__name__}: {error}"))
        if failures:
            msg = "PYTASK-STORE-305"
            raise ProvisioningError(
                msg,
                "Failed to remove one or more build directories.",
                phase="store",
                details="\n".join(failures),
                remediation="Remove the reported temporary build directories manually.",
            )

    def __enter__(self) -> Self:
        """Return this manager for context-manager use."""
        return self

    def __exit__(self, *_exc: object) -> None:
        """Close the manager and remove owned build directories."""
        self.close()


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
    """Attach a lazy environment request for one executor."""
    if environment is None:
        return None
    workspace = config.get("_workspace_spec")
    if not isinstance(workspace, WorkspaceSpec):
        workspace = WorkspaceSpec(root=Path(config["root"]))
    specs = config.get("_environments", {})
    spec = specs.get(environment) if isinstance(specs, dict) else None
    if spec is None:
        msg = f"Unknown environment {environment!r}."
        raise ValueError(msg)
    return RuntimeHandle(get_runtime_manager(config), spec, workspace)
