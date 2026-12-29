"""Provider for running tasks in the existing interpreter without locking."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.providers.base import environment_key_inputs
from pytask_parallel.environments.providers.base import spec_from_context
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import ProviderName

if TYPE_CHECKING:
    from pathlib import Path
    from threading import Event

    from pytask_parallel.environments.runner import CommandRunner
    from pytask_parallel.environments.types import EnvironmentSpec
    from pytask_parallel.environments.types import ResolveContext
    from pytask_parallel.environments.types import TargetPlatform

__all__ = ["ExistingProvider"]


class ExistingProvider:
    """Use the environment that already runs the coordinator."""

    name: ProviderName = "existing"

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Resolve an existing environment with no lock or manifest digest."""
        return spec_from_context(
            context,
            "existing",
            lock_digest=None,
            manifest_digest="",
            source_roots=(".",),
        )

    def key_inputs(
        self, spec: EnvironmentSpec, target: TargetPlatform
    ) -> dict[str, Any]:
        """Return cache-key inputs for an existing environment."""
        return environment_key_inputs(spec, target)

    def validate(
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        project_root: Path,
        runner: CommandRunner,
        log: Path,
    ) -> None:
        """Validate nothing for the existing environment."""
        del spec, target, project_root, runner, log

    def prepare(  # noqa: PLR0913
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        key: str,
        store: Any,  # noqa: ANN401
        project_root: Path,
        source_root: Path | None = None,
        runner: CommandRunner,
        cancel: Event,
        log: Path,
    ) -> PreparedEnvironment:
        """Return a no-op prepared environment rooted at the project."""
        del target, store, source_root, runner, cancel, log
        return PreparedEnvironment.from_spec(spec, key=key, root=project_root)
