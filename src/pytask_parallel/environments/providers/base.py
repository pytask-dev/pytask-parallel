# ruff: noqa: EM101
"""Provider protocol and shared helpers for environment backends."""

from __future__ import annotations

import tomllib
from typing import TYPE_CHECKING
from typing import Any
from typing import Protocol
from typing import cast

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import ProviderName
from pytask_parallel.environments.types import local_target_platform

if TYPE_CHECKING:
    from collections.abc import Iterable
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
    "append_log",
    "ensure_host_target",
    "environment_key_inputs",
    "failure_details",
    "load_toml",
    "mapping",
    "spec_from_context",
    "unique",
]


def load_toml(path: Path, *, kind: str, lock_command: str) -> dict[str, Any]:
    """Load one TOML document with a consistent configuration error."""
    try:
        with path.open("rb") as stream:
            return tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError) as error:
        msg = f"Could not read {kind} at {path}."
        code = "PYTASK-ENV-101"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            details=str(error),
            remediation=(
                f"Fix the TOML syntax or regenerate {kind} with `{lock_command}`."
            ),
        ) from error


def mapping(value: object) -> dict[str, Any]:
    """Return a TOML table as a dict, or an empty table for other values."""
    return cast("dict[str, Any]", value) if isinstance(value, dict) else {}


def unique(values: Iterable[str]) -> list[str]:
    """Deduplicate strings while preserving order."""
    result: list[str] = []
    for value in values:
        if value not in result:
            result.append(value)
    return result


def environment_key_inputs(
    spec: EnvironmentSpec,
    target: TargetPlatform,
    *,
    include_python: bool = True,
) -> dict[str, Any]:
    """Build the common cache-key payload shared by package providers."""
    inputs: dict[str, Any] = {
        "schema_version": spec.schema_version,
        "provider": spec.provider,
        "lock_digest": spec.lock_digest,
        "manifest_digest": spec.manifest_digest,
        "selection": spec.selection.to_dict(),
        "target": target.to_dict(),
    }
    if include_python:
        inputs["python"] = spec.python
    return inputs


class Provider(Protocol):
    """Interface implemented by every environment provider."""

    name: ProviderName

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Resolve configuration and manifests into an environment spec."""
        ...

    def key_inputs(
        self, spec: EnvironmentSpec, target: TargetPlatform
    ) -> dict[str, Any]:
        """Return the canonical cache-key inputs for an environment."""
        ...

    def validate(
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        project_root: Path,
        runner: CommandRunner,
        log: Path,
    ) -> None:
        """Validate that the environment can be prepared for the target."""
        ...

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
        """Materialize the environment under its content-addressed directory."""
        ...


def spec_from_context(  # noqa: PLR0913
    context: ResolveContext,
    provider: ProviderName,
    *,
    lock_digest: str | None = None,
    manifest_digest: str = "",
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
        lock_drift=context.lock_drift,
        target=context.target,
        source_roots=tuple(source_roots),
        lock_digest=lock_digest,
        manifest_digest=manifest_digest,
        image_uri=context.image_uri,
        image_runtime=context.image_runtime,
    )


def append_log(log: Path, text: str) -> None:
    """Append a short diagnostic note to a provisioning log."""
    try:
        log.parent.mkdir(parents=True, exist_ok=True)
        with log.open("a", encoding="utf-8") as stream:
            stream.write(text)
            if text and not text.endswith("\n"):
                stream.write("\n")
    except OSError:
        return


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
            + "). Environment preparation currently runs on the coordinator."
        )
        raise ProvisioningError(
            "PYTASK-ENV-120",
            msg,
            phase="detect",
            remediation=(
                "Prepare on a host matching the target, use a prebuilt image, or "
                "set target = 'auto'."
            ),
        )
