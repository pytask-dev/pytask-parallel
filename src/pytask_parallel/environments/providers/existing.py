"""Provider for running tasks in the existing interpreter without locking."""

from __future__ import annotations

from typing import TYPE_CHECKING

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
        """Resolve an existing environment with no lock or manifest identity."""
        return spec_from_context(context, "existing", source_roots=(".",))

    def prepare(  # noqa: PLR0913
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        key: str,
        build_dir: Path | None = None,
        project_root: Path,
        runner: CommandRunner,
        cancel: Event,
    ) -> PreparedEnvironment:
        """Return a no-op prepared environment rooted at the project."""
        del target, build_dir, runner, cancel
        return PreparedEnvironment.from_spec(spec, key=key, root=project_root)
