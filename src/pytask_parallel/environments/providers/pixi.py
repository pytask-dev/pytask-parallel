# ruff: noqa: EM101
"""Environment provider backed by pixi manifests and lockfiles."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

from pytask_parallel.environments.activation import environment_python
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers.base import cleanup_created_env
from pytask_parallel.environments.providers.base import ensure_host_target
from pytask_parallel.environments.providers.base import failure_details
from pytask_parallel.environments.providers.base import is_missing_tool_result
from pytask_parallel.environments.providers.base import missing_tool_error
from pytask_parallel.environments.providers.base import spec_from_context
from pytask_parallel.environments.providers.paths import check_name
from pytask_parallel.environments.providers.paths import native_environment_path
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import ProviderName

if TYPE_CHECKING:
    from threading import Event

    from pytask_parallel.environments.runner import CommandRunner
    from pytask_parallel.environments.types import EnvironmentSpec
    from pytask_parallel.environments.types import ResolveContext
    from pytask_parallel.environments.types import Selection
    from pytask_parallel.environments.types import TargetPlatform

__all__ = ["PixiProvider"]


def _source_roots(root: Path) -> tuple[str, ...]:
    roots = ["."]
    src_dir = root / "src"
    try:
        if src_dir.is_dir() and src_dir.resolve().is_relative_to(root.resolve()):
            roots.append("src")
    except OSError:
        pass
    return tuple(roots)


def _manifest_path(root: Path) -> Path:
    pixi_manifest = root / "pixi.toml"
    if pixi_manifest.is_file():
        return pixi_manifest
    pyproject = root / "pyproject.toml"
    if pyproject.is_file():
        return pyproject
    msg = f"No pixi.toml or pyproject.toml found at {root}."
    raise ProvisioningError(
        "PYTASK-ENV-101",
        msg,
        phase="config",
        remediation=(
            "Add pixi.toml or [tool.pixi] to pyproject.toml and run `pixi lock`."
        ),
    )


def _check_selection(selection: Selection) -> None:
    unsupported = [name for name in ("groups", "extras") if getattr(selection, name)]
    if unsupported:
        field_list = ", ".join(unsupported)
        msg = f"Selection field(s) {field_list} are not supported by the pixi provider."
        raise ProvisioningError(
            "PYTASK-ENV-102",
            msg,
            phase="config",
            remediation=(
                "Use pixi_environment to select a pixi environment and remove "
                "uv-specific selection fields."
            ),
        )


def _pixi_env() -> dict[str, str]:
    return {"PIXI_NO_PROGRESS": "true"}


class PixiProvider:
    """Provision environments from a pixi manifest and pixi.lock pair."""

    name: ProviderName = "pixi"

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Resolve a locked pixi project and selected environment."""
        root = Path(context.root)
        _manifest_path(root)
        lock_path = root / "pixi.lock"
        if not lock_path.is_file():
            msg = f"No pixi.lock found at {root}."
            raise ProvisioningError(
                "PYTASK-ENV-101",
                msg,
                phase="config",
                remediation=f"Run `pixi lock` in {root} and commit pixi.lock.",
            )
        _check_selection(context.selection)
        environment = context.selection.pixi_environment or "default"
        resolved_selection = replace(context.selection, pixi_environment=environment)
        return spec_from_context(
            context,
            "pixi",
            source_roots=_source_roots(root),
            selection=resolved_selection,
        )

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
        """Install a locked Pixi environment in the project."""
        del build_dir
        ensure_host_target(spec, target)
        _check_selection(spec.selection)
        project = project_root.resolve()
        manifest_path = _manifest_path(project)
        lock_source = project / "pixi.lock"
        if not lock_source.is_file():
            msg = f"No pixi.lock found at {project}."
            raise ProvisioningError(
                "PYTASK-ENV-130",
                msg,
                phase="prepare",
                remediation=(
                    f"Ensure pixi.lock is committed and run `pixi lock` in {project}."
                ),
            )
        environment = spec.selection.pixi_environment or "default"
        check_name(environment)
        env_root = native_environment_path(project, (".pixi", "envs", environment))
        created = not env_root.exists()
        argv = ["pixi", "install", "--locked", "-e", environment]
        try:
            result = runner.run(
                argv,
                cwd=project,
                env=_pixi_env(),
                cancel=cancel,
            )
        except BaseException:
            cleanup_created_env(env_root, created=created)
            raise
        if result.returncode != 0:
            cleanup_created_env(env_root, created=created)
            if is_missing_tool_result(result, "pixi"):
                raise missing_tool_error("pixi")
            msg = f"Failed to prepare pixi environment {spec.name!r}."
            raise ProvisioningError(
                "PYTASK-ENV-130",
                msg,
                phase="prepare",
                details=failure_details(result),
                remediation=(
                    "Check pixi.lock, platform support and network access, ensure "
                    "`pixi` is installed, and run `pixi lock` if the lock is stale."
                ),
            )
        env_python, _bin_dir = environment_python(env_root)
        if not env_python.is_file():
            cleanup_created_env(env_root, created=created)
            msg = f"No Python interpreter found in {env_root}."
            raise ProvisioningError("PYTASK-ENV-130", msg, phase="prepare")
        return PreparedEnvironment.from_spec(
            spec,
            key=key,
            root=env_root,
            executable=env_python,
            launch_prefix=(
                "pixi",
                "run",
                "--as-is",
                "--executable",
                "-e",
                environment,
                "--manifest-path",
                str(manifest_path.resolve()),
                str(env_python),
            ),
            path_prefixes=(),
            environment={"PIXI_NO_PROGRESS": "true"},
        )
