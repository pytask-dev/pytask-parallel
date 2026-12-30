# ruff: noqa: EM101
"""Environment provider backed by uv projects and lockfiles."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.activation import environment_python
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers.base import ensure_host_target
from pytask_parallel.environments.providers.base import environment_key_inputs
from pytask_parallel.environments.providers.base import failure_details
from pytask_parallel.environments.providers.base import is_missing_tool_result
from pytask_parallel.environments.providers.base import load_toml
from pytask_parallel.environments.providers.base import mapping
from pytask_parallel.environments.providers.base import missing_tool_error
from pytask_parallel.environments.providers.base import spec_from_context
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import ProviderName
from pytask_parallel.environments.types import file_digest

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


def _contains_path_source(value: object) -> bool:
    if isinstance(value, Mapping):
        if "path" in value or "workspace" in value:
            return True
        return any(_contains_path_source(item) for item in value.values())
    if isinstance(value, list):
        return any(_contains_path_source(item) for item in value)
    return False


def _validate_supported_project(data: Mapping[str, Any], root: Path) -> None:
    uv_config = mapping(mapping(data.get("tool")).get("uv"))
    workspace = uv_config.get("workspace")
    if isinstance(workspace, dict) and workspace:
        msg = f"uv workspaces are not supported for environment provisioning at {root}."
        raise ProvisioningError(
            "PYTASK-ENV-104",
            msg,
            phase="config",
            remediation=(
                "Use a single-project uv project or prepare the environment "
                "outside pytask."
            ),
        )
    if _contains_path_source(uv_config.get("sources")):
        msg = (
            f"uv path/workspace sources are not supported for environment "
            f"provisioning at {root}."
        )
        raise ProvisioningError(
            "PYTASK-ENV-104",
            msg,
            phase="config",
            remediation=(
                "Remove [tool.uv.sources] path/workspace entries or prepare the "
                "environment outside pytask."
            ),
        )


def _check_selection(selection: Selection) -> None:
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


def _selection_args(selection: Selection) -> list[str]:
    _check_selection(selection)
    args: list[str] = []
    for group in selection.groups:
        args.extend(["--group", group])
    for extra in selection.extras:
        args.extend(["--extra", extra])
    return args


def _uv_env(env_root: Path, store: object) -> dict[str, str]:
    env = {
        "UV_NO_PROGRESS": "1",
        "UV_PROJECT_ENVIRONMENT": str(env_root),
    }
    store_root = getattr(store, "root", None)
    if store_root is not None:
        env["UV_CACHE_DIR"] = str(Path(store_root) / "cache" / "uv")
    return env


class UvProvider:
    """Provision environments from a pyproject.toml and uv.lock pair."""

    name: ProviderName = "uv"

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Validate and resolve a single-project uv lockfile."""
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
        data = load_toml(manifest_path, kind="pyproject.toml", lock_command="uv lock")
        _check_selection(context.selection)
        _validate_supported_project(data, root)
        return spec_from_context(
            context,
            "uv",
            lock_digest=file_digest(lock_path),
            manifest_digest=file_digest(manifest_path),
            source_roots=_source_roots(root),
        )

    def key_inputs(
        self, spec: EnvironmentSpec, target: TargetPlatform
    ) -> dict[str, Any]:
        """Return cache-key inputs for a uv environment."""
        return environment_key_inputs(spec, target)

    def prepare(  # noqa: PLR0913
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        key: str,
        store: Any,  # noqa: ANN401
        project_root: Path,
        runner: CommandRunner,
        cancel: Event,
        log: Path,
    ) -> PreparedEnvironment:
        """Sync a locked uv environment into the store."""
        ensure_host_target(spec, target)
        env_root = Path(store.env_dir(key)) / "env"
        env_root.parent.mkdir(parents=True, exist_ok=True)
        argv = [
            "uv",
            "sync",
            "--locked",
            "--no-install-project",
            "--no-install-workspace",
            "--no-install-local",
            *_selection_args(spec.selection),
        ]
        python = spec.python or (target.python_version or None)
        if python:
            argv.extend(["--python", python])
        result = runner.run(
            argv,
            cwd=project_root,
            env=_uv_env(env_root, store),
            cancel=cancel,
            log=log,
        )
        if result.returncode != 0:
            if is_missing_tool_result(result, "uv"):
                tool = "uv"
                raise missing_tool_error(tool, log_path=log)
            msg = f"Failed to prepare uv environment {spec.name!r}."
            raise ProvisioningError(
                "PYTASK-ENV-130",
                msg,
                phase="prepare",
                log_path=log,
                details=failure_details(result),
                remediation=(
                    "Check uv.lock and network access, ensure `uv` is installed, "
                    f"and run `uv lock` in {project_root} if the lock is stale."
                ),
            )
        env_python, bin_dir = environment_python(env_root)
        return PreparedEnvironment.from_spec(
            spec,
            key=key,
            root=env_root,
            executable=env_python,
            launch_prefix=(str(env_python),),
            path_prefixes=(bin_dir,),
            environment={"VIRTUAL_ENV": str(env_root)},
            metadata={
                "provider": "uv",
                "tool": "uv",
                "base_interpreter": str(env_python.resolve()),
                "lock_digest": spec.lock_digest,
                "manifest_digest": spec.manifest_digest,
                "selection": spec.selection.to_dict(),
                "target": target.to_dict() if target is not None else None,
            },
        )
