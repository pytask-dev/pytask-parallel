"""Environment provider backed by pixi manifests and lockfiles."""

from __future__ import annotations

import json
import shutil
import tomllib
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.activation import environment_python
from pytask_parallel.environments.activation import path_prefixes_within
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers.base import append_log
from pytask_parallel.environments.providers.base import ensure_host_target
from pytask_parallel.environments.providers.base import environment_key_inputs
from pytask_parallel.environments.providers.base import failure_details
from pytask_parallel.environments.providers.base import is_missing_tool_result
from pytask_parallel.environments.providers.base import load_toml
from pytask_parallel.environments.providers.base import mapping
from pytask_parallel.environments.providers.base import missing_tool_error
from pytask_parallel.environments.providers.base import spec_from_context
from pytask_parallel.environments.providers.base import unique
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import ProviderName
from pytask_parallel.environments.types import digest_json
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


def _validate_lockfile(path: Path) -> None:
    try:
        with path.open("rb") as stream:
            tomllib.load(stream)
    except tomllib.TOMLDecodeError as error:
        try:
            text = path.read_text(encoding="utf-8-sig", errors="replace")
        except OSError as read_error:
            msg = f"Could not read pixi.lock at {path}."
            code = "PYTASK-ENV-101"
            raise ProvisioningError(
                code,
                msg,
                phase="config",
                details=str(read_error),
                remediation="Regenerate pixi.lock with `pixi lock`.",
            ) from read_error
        first_content = next(
            (
                line.strip()
                for line in text.splitlines()
                if line.strip() and not line.strip().startswith("#")
            ),
            "",
        )
        if first_content.startswith(("version:", "version :")):
            return
        msg = f"Could not read pixi.lock at {path}."
        code = "PYTASK-ENV-101"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            details=str(error),
            remediation="Regenerate pixi.lock with `pixi lock`.",
        ) from error
    except OSError as error:
        msg = f"Could not read pixi.lock at {path}."
        code = "PYTASK-ENV-101"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            details=str(error),
            remediation="Regenerate pixi.lock with `pixi lock`.",
        ) from error


def _load_manifest(root: Path) -> tuple[Path, dict[str, Any], dict[str, Any]]:
    pixi_manifest = root / "pixi.toml"
    if pixi_manifest.is_file():
        data = load_toml(pixi_manifest, kind="pixi.toml", lock_command="pixi lock")
        return pixi_manifest, data, data

    pyproject = root / "pyproject.toml"
    if pyproject.is_file():
        data = load_toml(pyproject, kind="pyproject.toml", lock_command="pixi lock")
        tool = mapping(data.get("tool"))
        raw_pixi = tool.get("pixi")
        if not isinstance(raw_pixi, dict):
            msg = f"No [tool.pixi] configuration found in {pyproject}."
            code = "PYTASK-ENV-101"
            raise ProvisioningError(
                code,
                msg,
                phase="config",
                remediation=(
                    "Add [tool.pixi] to pyproject.toml, add pixi.toml, or use "
                    "provider 'uv' or 'existing'."
                ),
            )
        return pyproject, data, raw_pixi

    msg = f"No pixi.toml or pyproject.toml with [tool.pixi] found at {root}."
    code = "PYTASK-ENV-101"
    raise ProvisioningError(
        code,
        msg,
        phase="config",
        remediation=(
            "Add pixi.toml or [tool.pixi] to pyproject.toml and run `pixi lock`."
        ),
    )


def _validate_pixi_selection(selection: Selection) -> None:
    fields = (
        "groups",
        "only_groups",
        "extras",
        "packages",
        "all_groups",
        "all_extras",
        "all_packages",
    )
    unsupported = [name for name in fields if getattr(selection, name)]
    if unsupported:
        field_list = ", ".join(unsupported)
        msg = f"Selection field(s) {field_list} are not supported by the pixi provider."
        code = "PYTASK-ENV-104"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            remediation=(
                "Use pixi_environment to select a pixi environment and remove "
                "uv-specific selection fields."
            ),
        )


def _select_environment(selection: Selection, pixi_cfg: Mapping[str, Any]) -> str:
    raw_environments = pixi_cfg.get("environments")
    environments = (
        list(raw_environments)
        if isinstance(raw_environments, dict) and raw_environments
        else []
    )
    available = ["default"]
    available.extend(name for name in environments if name != "default")
    requested = selection.pixi_environment

    if not environments:
        if requested is not None and requested != "default":
            _raise_unknown_environment(requested, available)
        return "default"

    if requested is not None:
        if requested not in available:
            _raise_unknown_environment(requested, available)
        return requested
    if len(available) == 1:
        return available[0]

    msg = (
        "Multiple pixi environments are defined; choose one with "
        "selection.pixi_environment."
    )
    details = f"Available pixi environments: {', '.join(available)}."
    code = "PYTASK-ENV-103"
    raise ProvisioningError(
        code,
        msg,
        phase="config",
        details=details,
        remediation=(
            f"Set selection.pixi_environment to one of: {', '.join(available)}."
        ),
    )


def _raise_unknown_environment(requested: str, available: list[str]) -> None:
    msg = f"Unknown pixi environment {requested!r}."
    details = f"Available pixi environments: {', '.join(available)}."
    code = "PYTASK-ENV-103"
    raise ProvisioningError(
        code,
        msg,
        phase="config",
        details=details,
        remediation=(
            "Set selection.pixi_environment to one of the declared environments."
        ),
    )


def _manifest_platforms(pixi_cfg: Mapping[str, Any]) -> list[str]:
    workspace = mapping(pixi_cfg.get("workspace"))
    platforms = workspace.get("platforms")
    if platforms is None:
        platforms = pixi_cfg.get("platforms")
    if not isinstance(platforms, list):
        return []
    return [platform for platform in platforms if isinstance(platform, str)]


def _target_conda_subdir(target: TargetPlatform) -> str:
    if target.conda_subdir:
        return target.conda_subdir
    os_name = target.os.lower()
    arch = target.arch.lower()
    if os_name in {"windows", "win"}:
        mapped = {"x86_64": "64", "amd64": "64", "arm64": "arm64"}.get(arch, arch)
        return f"win-{mapped}"
    if os_name in {"darwin", "macos", "osx"}:
        mapped = {"x86_64": "64", "amd64": "64", "arm64": "arm64"}.get(arch, arch)
        return f"osx-{mapped}"
    if os_name == "linux":
        mapped = {"x86_64": "64", "amd64": "64", "aarch64": "aarch64"}.get(arch, arch)
        return f"linux-{mapped}"
    return f"{os_name}-{arch}"


def _validate_platform(
    pixi_cfg: Mapping[str, Any],
    target: TargetPlatform | None,
    root: Path,
) -> None:
    if target is None:
        return
    platforms = _manifest_platforms(pixi_cfg)
    if not platforms:
        return
    conda_subdir = _target_conda_subdir(target)
    if conda_subdir not in platforms:
        msg = (
            f"Target platform {conda_subdir!r} is not configured for the pixi "
            f"project at {root}."
        )
        details = f"Configured platforms: {', '.join(platforms)}."
        code = "PYTASK-ENV-120"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            details=details,
            remediation=(
                f"Run `pixi workspace platform add {conda_subdir}` in {root} and "
                "update pixi.lock, or choose a compatible target."
            ),
        )


def _source_roots(  # noqa: C901
    root: Path, pixi_cfg: Mapping[str, Any]
) -> tuple[str, ...]:
    roots = [".", "src"] if (root / "src").is_dir() else ["."]
    root_resolved = root.resolve()

    def add_local_path(raw_path: str) -> None:
        candidate = root / raw_path
        if not candidate.exists():
            return
        try:
            resolved = candidate.resolve()
        except OSError:
            return
        if not resolved.is_relative_to(root_resolved):
            return
        roots.append(resolved.relative_to(root_resolved).as_posix() or ".")
        src_dir = resolved / "src"
        if src_dir.is_dir():
            roots.append(src_dir.relative_to(root_resolved).as_posix())

    def walk(value: object) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                if key == "pypi-dependencies" and isinstance(item, dict):
                    for dependency in item.values():
                        if not isinstance(dependency, dict):
                            continue
                        raw_path = mapping(dependency).get("path")
                        if isinstance(raw_path, str) and raw_path:
                            add_local_path(raw_path)
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(pixi_cfg)
    return tuple(unique(roots))


def _local_package_names(pixi_cfg: Mapping[str, Any]) -> list[str]:
    names: list[str] = []

    def walk(value: object) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                if key == "pypi-dependencies" and isinstance(item, dict):
                    for name, dependency in item.items():
                        if (
                            isinstance(dependency, dict)
                            and isinstance(mapping(dependency).get("path"), str)
                            and isinstance(name, str)
                            and name not in names
                        ):
                            names.append(name)
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(pixi_cfg)
    return names


def _parse_shell_hook(output: str, log: Path) -> tuple[dict[str, str], list[str]]:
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
        code = "PYTASK-ENV-133"
        raise ProvisioningError(
            code,
            msg,
            phase="prepare",
            log_path=log,
            details="\n".join(text.splitlines()[-20:]) or None,
            remediation="Run `pixi shell-hook --json` manually to inspect activation.",
        )

    if "environment_variables" in data or "activation_scripts" in data:
        raw_env = data.get("environment_variables", {})
        if not isinstance(raw_env, dict):
            raw_env = {}
        raw_scripts = data.get("activation_scripts", [])
        if not isinstance(raw_scripts, list):
            raw_scripts = []
        environment = {
            str(key): str(value) for key, value in raw_env.items() if value is not None
        }
        scripts = [str(script) for script in raw_scripts]
        return environment, scripts

    if all(not isinstance(value, (dict, list)) for value in data.values()):
        environment = {
            str(key): str(value) for key, value in data.items() if value is not None
        }
        return environment, []

    msg = "Unexpected pixi shell-hook JSON structure."
    code = "PYTASK-ENV-133"
    raise ProvisioningError(
        code,
        msg,
        phase="prepare",
        log_path=log,
        details="\n".join(text.splitlines()[-20:]) or None,
        remediation="Run `pixi shell-hook --json` manually to inspect activation.",
    )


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


def _activation_scripts(pixi_cfg: Mapping[str, Any]) -> list[str]:
    """Collect relative activation script paths declared in a pixi manifest."""
    scripts: list[str] = []

    def walk(value: object) -> None:
        if isinstance(value, dict):
            raw = mapping(value).get("scripts")
            if isinstance(raw, list):
                scripts.extend(item for item in raw if isinstance(item, str) and item)
            for item in value.values():
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(pixi_cfg)
    return scripts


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
        """Validate and resolve a pixi project."""
        root = Path(context.root)
        _, _data, pixi_cfg = _load_manifest(root)
        lock_path = root / "pixi.lock"
        if not lock_path.is_file():
            msg = f"No pixi.lock found at {root}."
            code = "PYTASK-ENV-101"
            raise ProvisioningError(
                code,
                msg,
                phase="config",
                remediation=f"Run `pixi lock` in {root} and commit pixi.lock.",
            )
        _validate_lockfile(lock_path)
        _validate_pixi_selection(context.selection)
        environment = _select_environment(context.selection, pixi_cfg)
        _validate_platform(pixi_cfg, context.target, root)
        resolved_selection = replace(context.selection, pixi_environment=environment)
        manifest_inputs = {
            key: value for key, value in pixi_cfg.items() if key != "tasks"
        }
        script_digests: dict[str, str | None] = {}
        for script in _activation_scripts(pixi_cfg):
            relative = Path(script)
            if relative.is_absolute() or ".." in relative.parts:
                continue
            script_path = root / relative
            script_digests[script] = (
                file_digest(script_path) if script_path.is_file() else None
            )
        if script_digests:
            manifest_inputs["_activation_scripts"] = script_digests
        return spec_from_context(
            context,
            "pixi",
            lock_digest=file_digest(lock_path),
            manifest_digest=digest_json(manifest_inputs),
            source_roots=_source_roots(root, pixi_cfg),
            selection=resolved_selection,
        )

    def key_inputs(
        self, spec: EnvironmentSpec, target: TargetPlatform
    ) -> dict[str, Any]:
        """Return cache-key inputs for a pixi environment."""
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
        """Check that pixi.lock is still up to date."""
        ensure_host_target(spec, target)
        try:
            _, _, pixi_cfg = _load_manifest(project_root)
        except ProvisioningError:
            pixi_cfg = {}
        _validate_platform(pixi_cfg, target, project_root)
        if spec.lock_drift == "ignore":
            return
        result = runner.run(
            ["pixi", "lock", "--check"],
            cwd=project_root,
            env={"PIXI_NO_PROGRESS": "true"},
            log=log,
        )
        if result.returncode != 0:
            if is_missing_tool_result(result, "pixi"):
                tool = "pixi"
                raise missing_tool_error(tool, log_path=log)
            if spec.lock_drift == "warn":
                append_log(
                    log,
                    "[lock-drift] pixi.lock is out of date; continuing because "
                    "lock_drift='warn'.",
                )
                return
            code = "PYTASK-ENV-110"
            raise ProvisioningError(
                code,
                f"pixi.lock is out of date for {project_root}.",
                phase="detect",
                log_path=log,
                details=failure_details(result),
                remediation=(
                    f"Run `pixi lock` in {project_root} to update the lock file "  # noqa: S608
                    "and commit the result, or set lock_drift to 'warn'."
                ),
            )

    def prepare(  # noqa: C901, PLR0913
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
        """Install a frozen pixi environment in an isolated project context."""
        del source_root
        env_dir = Path(store.env_dir(key))
        context_dir = env_dir / "project"
        context_dir.mkdir(parents=True, exist_ok=True)

        manifest_path, _, pixi_cfg = _load_manifest(project_root)
        lock_source = project_root / "pixi.lock"
        if not lock_source.is_file():
            msg = f"No pixi.lock found at {project_root}."
            code = "PYTASK-ENV-130"
            raise ProvisioningError(
                code,
                msg,
                phase="prepare",
                log_path=log,
                remediation=(
                    "Ensure pixi.lock is included in the workspace snapshot and "
                    "run `pixi lock`."
                ),
            )
        _validate_pixi_selection(spec.selection)
        environment = _select_environment(spec.selection, pixi_cfg)

        destination_manifest = context_dir / manifest_path.name
        if manifest_path.resolve() != destination_manifest.resolve():
            shutil.copy2(manifest_path, destination_manifest)
        destination_lock = context_dir / "pixi.lock"
        if lock_source.resolve() != destination_lock.resolve():
            shutil.copy2(lock_source, destination_lock)
        for script in _activation_scripts(pixi_cfg):
            relative = Path(script)
            if relative.is_absolute() or ".." in relative.parts:
                continue
            source_script = project_root / relative
            destination_script = context_dir / relative
            if source_script.is_file():
                destination_script.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source_script, destination_script)

        run_env = _pixi_env(store)
        argv = ["pixi", "install", "--frozen", "-e", environment]
        for package in _local_package_names(pixi_cfg):
            argv.extend(["--skip", package])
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
            code = "PYTASK-ENV-130"
            raise ProvisioningError(
                code,
                msg,
                phase="prepare",
                log_path=log,
                details=failure_details(result),
                remediation=(
                    "Check pixi.lock, platform support, and network access, ensure "
                    "`pixi` is installed, then inspect the preparation log."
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
            code = "PYTASK-ENV-133"
            raise ProvisioningError(
                code,
                msg,
                phase="prepare",
                log_path=log,
                details=failure_details(hook_result),
                remediation=(
                    "Run `pixi shell-hook --json` manually in the preparation "
                    "context and inspect the log."
                ),
            )
        raw_environment, activation_scripts = _parse_shell_hook(hook_result.output, log)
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
                "activation_scripts": activation_scripts,
            },
        )
