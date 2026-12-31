"""Provider protocol and shared helpers for environment backends."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING
from typing import Protocol

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.store import remove_tree
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import ProviderName
from pytask_parallel.environments.types import local_target_platform

if TYPE_CHECKING:
    from pathlib import Path
    from threading import Event

    from pytask_parallel.environments.runner import CommandResult
    from pytask_parallel.environments.runner import CommandRunner
    from pytask_parallel.environments.types import PreparedEnvironment
    from pytask_parallel.environments.types import ResolveContext
    from pytask_parallel.environments.types import Selection
    from pytask_parallel.environments.types import TargetPlatform

__all__ = [
    "Provider",
    "cleanup_created_env",
    "ensure_host_target",
    "failure_details",
    "is_missing_tool_result",
    "missing_tool_error",
    "spec_from_context",
]


class Provider(Protocol):
    """Thin adapter that invokes one native package manager on the host."""

    name: ProviderName

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Resolve configuration into an environment spec."""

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
        """Prepare or reuse the native environment."""


def spec_from_context(
    context: ResolveContext,
    provider: ProviderName,
    *,
    source_roots: tuple[str, ...] = (".",),
    selection: Selection | None = None,
) -> EnvironmentSpec:
    """Create an environment spec from resolved configuration values."""
    return EnvironmentSpec(
        name=context.name,
        provider=provider,
        root=context.root,
        selection=context.selection if selection is None else selection,
        python=context.python,
        store=context.store,
        target=context.target,
        source_roots=tuple(source_roots),
        image_uri=context.image_uri,
        image_runtime=context.image_runtime,
        remote_store=context.remote_store,
    )


def ensure_host_target(spec: EnvironmentSpec, target: TargetPlatform) -> None:
    """Reject a target that cannot be prepared on the current host."""
    local = local_target_platform(spec.python)
    mismatches = []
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
    if mismatches:
        msg = (
            "The configured target platform differs from the prepare host ("
            + ", ".join(mismatches)
            + "). Environment preparation currently runs on the prepare host."
        )
        msg_0 = "PYTASK-ENV-120"
        raise ProvisioningError(
            msg_0,
            msg,
            phase="detect",
            remediation=(
                "Prepare on a host matching the target, use a prebuilt image, or "
                "set target = 'auto'."
            ),
        )


def failure_details(result: CommandResult, lines: int = 20) -> str:
    """Format the exit code and output tail of a failed command."""
    tail = redact_text("\n".join(result.output.splitlines()[-lines:]))
    if tail:
        return f"Exit code {result.returncode}:\n{tail}"
    return f"Exit code {result.returncode}."


def is_missing_tool_result(result: CommandResult, tool: str) -> bool:
    """Detect a command that could not be started because its binary is absent."""
    if result.returncode == 127:  # noqa: PLR2004
        return True
    output = result.output.casefold()
    return f"failed to start '{tool}'" in output or f"failed to start {tool}:" in output


def missing_tool_error(tool: str, *, log_path: Path | None = None) -> ProvisioningError:
    """Return an actionable error when a required preparation tool is absent."""
    return ProvisioningError(
        "PYTASK-ENV-130",
        f"Required executable {tool!r} is not available on the prepare host.",
        phase="detect",
        log_path=log_path,
        remediation=(
            f"Install {tool} and ensure it is on PATH on the preparation host, "
            "or use a prebuilt image or environment = 'existing'."
        ),
    )


def cleanup_created_env(env_root: Path, *, created: bool) -> None:
    """Remove a partially prepared environment created by this attempt."""
    if not created:
        return
    with contextlib.suppress(OSError, ValueError):
        remove_tree(env_root)
