# ruff: noqa: EM101
"""Environment provider backed by uv projects and lockfiles."""

from __future__ import annotations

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

__all__ = ["UvProvider"]


def _source_roots(root: Path) -> tuple[str, ...]:
    roots = ["."]
    src_dir = root / "src"
    try:
        if src_dir.is_dir() and src_dir.resolve().is_relative_to(root.resolve()):
            roots.append("src")
    except OSError:
        pass
    return tuple(roots)


def _selection_args(selection: Selection) -> list[str]:
    if selection.pixi_environment is not None:
        msg = "selection.pixi_environment is only supported by the pixi provider."
        raise ProvisioningError(
            "PYTASK-ENV-102",
            msg,
            phase="config",
            remediation=(
                "Use provider 'pixi' or remove pixi_environment from selection."
            ),
        )
    args: list[str] = []
    for group in selection.groups:
        args.extend(["--group", group])
    for extra in selection.extras:
        args.extend(["--extra", extra])
    return args


def _uv_env(env_root: Path) -> dict[str, str]:
    return {
        "UV_NO_PROGRESS": "1",
        "UV_PROJECT_ENVIRONMENT": str(env_root),
    }


class UvProvider:
    """Provision environments from a pyproject.toml and uv.lock pair."""

    name: ProviderName = "uv"

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Resolve a uv project and lockfile without running uv."""
        root = Path(context.root)
        manifest_path = root / "pyproject.toml"
        lock_path = root / "uv.lock"
        if not manifest_path.is_file():
            msg = f"No pyproject.toml found at {root}."
            raise ProvisioningError(
                "PYTASK-ENV-101",
                msg,
                phase="config",
                remediation=(
                    "Add pyproject.toml or configure an environment with provider "
                    "'existing'."
                ),
            )
        if not lock_path.is_file():
            msg = f"No uv.lock found at {root}."
            raise ProvisioningError(
                "PYTASK-ENV-101",
                msg,
                phase="config",
                remediation=f"Run `uv lock` in {root} and commit uv.lock.",
            )
        _selection_args(context.selection)
        return spec_from_context(
            context,
            "uv",
            source_roots=_source_roots(root),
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
        """Sync a locked uv environment in the project."""
        del build_dir
        ensure_host_target(spec, target)
        check_name(spec.name)
        project = project_root.resolve()
        env_root = native_environment_path(project, (".pytask", "envs", spec.name))
        if env_root.exists() and not (env_root / "pyvenv.cfg").is_file():
            msg = f"Refusing to sync into non-virtual-environment directory {env_root}."
            code = "PYTASK-ENV-102"
            raise ProvisioningError(
                code,
                msg,
                phase="prepare",
                remediation="Move the directory or choose a different name.",
            )
        created = not env_root.exists()
        env_root.parent.mkdir(parents=True, exist_ok=True)
        argv = [
            "uv",
            "sync",
            "--locked",
            "--no-install-project",
            *_selection_args(spec.selection),
        ]
        python = spec.python or (target.python_version or None)
        if python:
            argv.extend(["--python", python])
        try:
            result = runner.run(
                argv,
                cwd=project,
                env=_uv_env(env_root),
                cancel=cancel,
            )
        except BaseException:
            cleanup_created_env(env_root, created=created)
            raise
        if result.returncode != 0:
            cleanup_created_env(env_root, created=created)
            if is_missing_tool_result(result, "uv"):
                raise missing_tool_error("uv")
            msg = f"Failed to prepare uv environment {spec.name!r}."
            raise ProvisioningError(
                "PYTASK-ENV-130",
                msg,
                phase="prepare",
                details=failure_details(result),
                remediation=(
                    "Check uv.lock and network access, ensure `uv` is installed, "
                    f"and run `uv lock` in {project} if the lock is stale."
                ),
            )
        env_python, bin_dir = environment_python(env_root)
        if not env_python.is_file():
            cleanup_created_env(env_root, created=created)
            msg = f"No Python interpreter found in {env_root}."
            raise ProvisioningError("PYTASK-ENV-130", msg, phase="prepare")
        return PreparedEnvironment.from_spec(
            spec,
            key=key,
            root=env_root,
            executable=env_python,
            launch_prefix=(str(env_python),),
            path_prefixes=(bin_dir,),
            environment={"VIRTUAL_ENV": str(env_root)},
        )
