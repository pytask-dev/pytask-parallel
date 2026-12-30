# ruff: noqa: EM101
"""Environment provider backed by pixi manifests and lockfiles."""

from __future__ import annotations

import json
import shutil
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.activation import environment_python
from pytask_parallel.environments.activation import path_prefixes_within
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
    from collections.abc import Mapping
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


def _load_manifest(root: Path) -> tuple[Path, dict[str, Any]]:
    pixi_manifest = root / "pixi.toml"
    if pixi_manifest.is_file():
        data = load_toml(pixi_manifest, kind="pixi.toml", lock_command="pixi lock")
        return pixi_manifest, data
    pyproject = root / "pyproject.toml"
    if pyproject.is_file():
        data = load_toml(pyproject, kind="pyproject.toml", lock_command="pixi lock")
        raw_pixi = mapping(data.get("tool")).get("pixi")
        if not isinstance(raw_pixi, dict):
            msg = f"No [tool.pixi] configuration found in {pyproject}."
            raise ProvisioningError(
                "PYTASK-ENV-101",
                msg,
                phase="config",
                remediation=(
                    "Add [tool.pixi] to pyproject.toml, add pixi.toml, or use "
                    "provider 'uv' or 'existing'."
                ),
            )
        return pyproject, raw_pixi
    msg = f"No pixi.toml or pyproject.toml with [tool.pixi] found at {root}."
    raise ProvisioningError(
        "PYTASK-ENV-101",
        msg,
        phase="config",
        remediation=(
            "Add pixi.toml or [tool.pixi] to pyproject.toml and run `pixi lock`."
        ),
    )


def _validate_pixi_selection(selection: Selection) -> None:
    fields = ("groups", "extras")
    unsupported = [name for name in fields if getattr(selection, name)]
    if unsupported:
        field_list = ", ".join(unsupported)
        msg = f"Selection field(s) {field_list} are not supported by the pixi provider."
        raise ProvisioningError(
            "PYTASK-ENV-104",
            msg,
            phase="config",
            remediation=(
                "Use pixi_environment to select a pixi environment and remove "
                "uv-specific selection fields."
            ),
        )


def _local_path_dependencies(pixi_cfg: Mapping[str, Any]) -> list[str]:
    names: list[str] = []

    def walk(value: object) -> None:
        if isinstance(value, dict):
            raw = value.get("pypi-dependencies")
            if isinstance(raw, dict):
                for name, dependency in raw.items():
                    if (
                        isinstance(dependency, dict)
                        and "path" in dependency
                        and isinstance(name, str)
                        and name not in names
                    ):
                        names.append(name)
            for item in value.values():
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(pixi_cfg)
    return names


def _has_activation_scripts(pixi_cfg: Mapping[str, Any]) -> bool:
    found = False

    def walk(value: object) -> None:
        nonlocal found
        if found:
            return
        if isinstance(value, dict):
            for key, item in value.items():
                if (
                    key == "activation"
                    and isinstance(item, dict)
                    and item.get("scripts")
                ):
                    found = True
                    return
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(pixi_cfg)
    return found


def _validate_restrictions(pixi_cfg: Mapping[str, Any], root: Path) -> None:
    workspace = mapping(pixi_cfg.get("workspace"))
    if workspace.get("members"):
        msg = (
            f"Pixi workspace members are not supported for environment "
            f"provisioning at {root}."
        )
        raise ProvisioningError(
            "PYTASK-ENV-104",
            msg,
            phase="config",
            remediation="Use a single-project pixi manifest initially.",
        )
    local_names = _local_path_dependencies(pixi_cfg)
    if local_names:
        msg = (
            "Pixi local path dependencies are not supported for environment "
            f"provisioning at {root}: {', '.join(local_names)}."
        )
        raise ProvisioningError(
            "PYTASK-ENV-104",
            msg,
            phase="config",
            remediation=(
                "Remove path-based pypi-dependencies or prepare the environment "
                "outside pytask."
            ),
        )
    if _has_activation_scripts(pixi_cfg):
        msg = (
            f"Pixi activation scripts are not supported for environment "
            f"provisioning at {root}."
        )
        raise ProvisioningError(
            "PYTASK-ENV-104",
            msg,
            phase="config",
            remediation=(
                "Remove [activation] scripts or prepare the environment outside pytask."
            ),
        )


def _parse_shell_hook(output: str, log: Path) -> dict[str, str]:
    text = output.strip()
    data: object = None
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start != -1 and end > start:
            try:
                data = json.loads(text[start : end + 1])
            except json.JSONDecodeError:
                data = None
    if not isinstance(data, dict):
        msg = "Could not parse pixi shell-hook JSON output."
        raise ProvisioningError(
            "PYTASK-ENV-133",
            msg,
            phase="prepare",
            log_path=log,
            details="\n".join(text.splitlines()[-20:]) or None,
            remediation="Run `pixi shell-hook --json` manually to inspect activation.",
        )
    raw = data.get("environment_variables", data)
    if not isinstance(raw, dict) or any(
        isinstance(value, (dict, list)) for value in raw.values()
    ):
        msg = "Unexpected pixi shell-hook JSON structure."
        raise ProvisioningError(
            "PYTASK-ENV-133",
            msg,
            phase="prepare",
            log_path=log,
            details="\n".join(text.splitlines()[-20:]) or None,
            remediation="Run `pixi shell-hook --json` manually to inspect activation.",
        )
    return {str(key): str(value) for key, value in raw.items() if value is not None}


def _sanitize_environment(
    environment: Mapping[str, str], env_root: Path, default_bin: Path
) -> tuple[dict[str, str], tuple[Path, ...]]:
    sanitized: dict[str, str] = {}
    raw_path: str | None = None
    host_specific = {
        "PIXI_EXE",
        "PIXI_PROJECT_ROOT",
        "PIXI_PROJECT_MANIFEST",
        "PIXI_CACHE_DIR",
        "PIXI_HOME",
    }
    for key, value in environment.items():
        if key.lower() == "path":
            raw_path = value
            continue
        if key.upper() in host_specific:
            continue
        sanitized[key] = value
    prefixes = path_prefixes_within(raw_path, env_root) if raw_path else ()
    if not prefixes:
        prefixes = (default_bin,)
    return sanitized, prefixes


def _pixi_env(store: object) -> dict[str, str]:
    env = {"PIXI_NO_PROGRESS": "true"}
    store_root = getattr(store, "root", None)
    if store_root is not None:
        env["PIXI_HOME"] = str(Path(store_root) / "pixi-home")
        env["PIXI_CACHE_DIR"] = str(Path(store_root) / "cache" / "pixi")
    return env


class PixiProvider:
    """Provision environments from a pixi manifest and pixi.lock pair."""

    name: ProviderName = "pixi"

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Resolve a locked pixi project and selected environment."""
        root = Path(context.root)
        manifest_path, pixi_cfg = _load_manifest(root)
        lock_path = root / "pixi.lock"
        if not lock_path.is_file():
            msg = f"No pixi.lock found at {root}."
            raise ProvisioningError(
                "PYTASK-ENV-101",
                msg,
                phase="config",
                remediation=f"Run `pixi lock` in {root} and commit pixi.lock.",
            )
        _validate_pixi_selection(context.selection)
        _validate_restrictions(pixi_cfg, root)
        environment = context.selection.pixi_environment or "default"
        resolved_selection = replace(context.selection, pixi_environment=environment)
        return spec_from_context(
            context,
            "pixi",
            lock_digest=file_digest(lock_path),
            manifest_digest=file_digest(manifest_path),
            source_roots=_source_roots(root),
            selection=resolved_selection,
        )

    def key_inputs(
        self, spec: EnvironmentSpec, target: TargetPlatform
    ) -> dict[str, Any]:
        """Return cache-key inputs for a pixi environment."""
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
        """Install a locked pixi environment in an isolated project context."""
        ensure_host_target(spec, target)
        _validate_pixi_selection(spec.selection)
        manifest_path, pixi_cfg = _load_manifest(project_root)
        _validate_restrictions(pixi_cfg, project_root)
        lock_source = project_root / "pixi.lock"
        if not lock_source.is_file():
            msg = f"No pixi.lock found at {project_root}."
            raise ProvisioningError(
                "PYTASK-ENV-130",
                msg,
                phase="prepare",
                log_path=log,
                remediation=(
                    "Ensure pixi.lock is committed and run `pixi lock` in "
                    f"{project_root}."
                ),
            )
        environment = spec.selection.pixi_environment or "default"
        context_dir = Path(store.env_dir(key)) / "project"
        context_dir.mkdir(parents=True, exist_ok=True)
        destination_manifest = context_dir / manifest_path.name
        if manifest_path.resolve() != destination_manifest.resolve():
            shutil.copy2(manifest_path, destination_manifest)
        destination_lock = context_dir / "pixi.lock"
        if lock_source.resolve() != destination_lock.resolve():
            shutil.copy2(lock_source, destination_lock)

        run_env = _pixi_env(store)
        argv = ["pixi", "install", "--locked", "-e", environment]
        result = runner.run(
            argv,
            cwd=context_dir,
            env=run_env,
            cancel=cancel,
            log=log,
        )
        if result.returncode != 0:
            if is_missing_tool_result(result, "pixi"):
                tool = "pixi"
                raise missing_tool_error(tool, log_path=log)
            msg = f"Failed to prepare pixi environment {spec.name!r}."
            raise ProvisioningError(
                "PYTASK-ENV-130",
                msg,
                phase="prepare",
                log_path=log,
                details=failure_details(result),
                remediation=(
                    "Check pixi.lock, platform support and network access, ensure "
                    "`pixi` is installed, and run `pixi lock` if the lock is stale."
                ),
            )

        env_root = context_dir / ".pixi" / "envs" / environment
        hook_argv = [
            "pixi",
            "shell-hook",
            "--json",
            "--frozen",
            "--offline",
            "-e",
            environment,
        ]
        hook_result = runner.run(
            hook_argv,
            cwd=context_dir,
            env=run_env,
            cancel=cancel,
            log=log,
        )
        if hook_result.returncode != 0:
            msg = f"Failed to inspect activation for pixi environment {environment!r}."
            raise ProvisioningError(
                "PYTASK-ENV-133",
                msg,
                phase="prepare",
                log_path=log,
                details=failure_details(hook_result),
                remediation=(
                    "Run `pixi shell-hook --json` manually in the preparation "
                    "context and inspect the log."
                ),
            )
        raw_environment = _parse_shell_hook(hook_result.output, log)
        env_python, bin_dir = environment_python(env_root)
        environment_vars, path_prefixes = _sanitize_environment(
            raw_environment, env_root, bin_dir
        )
        resolved_selection = replace(spec.selection, pixi_environment=environment)
        return PreparedEnvironment.from_spec(
            spec,
            key=key,
            root=env_root,
            executable=env_python,
            launch_prefix=(str(env_python),),
            path_prefixes=path_prefixes,
            environment=environment_vars,
            metadata={
                "provider": "pixi",
                "tool": "pixi",
                "environment": environment,
                "lock_digest": spec.lock_digest,
                "manifest_digest": spec.manifest_digest,
                "selection": resolved_selection.to_dict(),
                "target": target.to_dict() if target is not None else None,
            },
        )
