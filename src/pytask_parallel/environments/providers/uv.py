"""Environment provider backed by uv projects and lockfiles."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.activation import environment_python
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
from pytask_parallel.environments.types import local_target_platform

if TYPE_CHECKING:
    from collections.abc import Mapping
    from threading import Event

    from pytask_parallel.environments.runner import CommandRunner
    from pytask_parallel.environments.types import EnvironmentSpec
    from pytask_parallel.environments.types import ResolveContext
    from pytask_parallel.environments.types import Selection
    from pytask_parallel.environments.types import TargetPlatform

__all__ = ["UvProvider"]


def _manifest_digest(data: Mapping[str, Any]) -> str:
    project = mapping(data.get("project"))
    relevant_project = {
        key: project[key]
        for key in ("requires-python", "dependencies", "optional-dependencies")
        if key in project
    }
    uv_tool = mapping(mapping(data.get("tool")).get("uv"))
    relevant: dict[str, Any] = {}
    if relevant_project:
        relevant["project"] = relevant_project
    if "dependency-groups" in data:
        relevant["dependency-groups"] = data["dependency-groups"]
    if "build-system" in data:
        relevant["build-system"] = data["build-system"]
    if uv_tool:
        relevant["tool"] = {"uv": uv_tool}
    return digest_json(relevant)


def _source_roots(  # noqa: C901, PLR0912, PLR0915
    root: Path,
    data: Mapping[str, Any],
    lock_data: Mapping[str, Any],
) -> tuple[str, ...]:
    roots: list[str] = [".", "src"] if (root / "src").is_dir() else ["."]
    root_resolved = root.resolve()

    uv_tool = mapping(mapping(data.get("tool")).get("uv"))
    workspace = mapping(uv_tool.get("workspace"))
    excluded: set[Path] = set()
    raw_excludes = workspace.get("exclude", [])
    if isinstance(raw_excludes, list):
        for pattern in raw_excludes:
            if not isinstance(pattern, str):
                continue
            try:
                excluded.update(candidate.resolve() for candidate in root.glob(pattern))
            except (OSError, ValueError, NotImplementedError):
                continue

    raw_members = workspace.get("members", [])
    if isinstance(raw_members, list):
        for pattern in raw_members:
            if not isinstance(pattern, str):
                continue
            try:
                matches = sorted(root.glob(pattern), key=lambda path: path.as_posix())
            except (OSError, ValueError, NotImplementedError):
                continue
            for candidate in matches:
                if not candidate.is_dir():
                    continue
                try:
                    resolved = candidate.resolve()
                except OSError:
                    continue
                if not resolved.is_relative_to(root_resolved):
                    continue
                if resolved in excluded:
                    continue
                relative = resolved.relative_to(root_resolved).as_posix() or "."
                roots.append(relative)
                src_dir = resolved / "src"
                if src_dir.is_dir():
                    roots.append(src_dir.relative_to(root_resolved).as_posix())

    packages = lock_data.get("package", [])
    if isinstance(packages, list):
        for package in packages:
            if not isinstance(package, dict):
                continue
            source = package.get("source")
            if not isinstance(source, dict):
                continue
            raw_path = source.get("editable") or source.get("directory")
            if not isinstance(raw_path, str) or not raw_path:
                continue
            candidate = root / raw_path
            if not candidate.exists():
                continue
            try:
                resolved = candidate.resolve()
            except OSError:
                continue
            if not resolved.is_relative_to(root_resolved):
                continue
            relative = resolved.relative_to(root_resolved).as_posix() or "."
            roots.append(relative)
            src_dir = candidate / "src"
            if src_dir.is_dir():
                roots.append(src_dir.resolve().relative_to(root_resolved).as_posix())

    return tuple(unique(roots))


def _check_selection_conflicts(selection: Selection) -> None:
    if selection.pixi_environment is not None:
        msg = "selection.pixi_environment is only supported by the pixi provider."
        code = "PYTASK-ENV-102"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            remediation=(
                "Use provider 'pixi' or remove pixi_environment from selection."
            ),
        )
    if selection.groups and selection.only_groups:
        msg = "Cannot combine selection.groups with selection.only_groups for uv."
        code = "PYTASK-ENV-102"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            remediation="Choose either groups or only_groups for one environment.",
        )
    if selection.all_groups and selection.only_groups:
        msg = "Cannot combine selection.all_groups with selection.only_groups for uv."
        code = "PYTASK-ENV-102"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            remediation="Choose either all_groups or only_groups for one environment.",
        )


def _workspace_manifests(root: Path, data: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Load workspace member manifests for selection validation."""
    result = [dict(data)]
    uv_tool = mapping(mapping(data.get("tool")).get("uv"))
    workspace = mapping(uv_tool.get("workspace"))
    raw_members = workspace.get("members", [])
    if not isinstance(raw_members, list):
        return result
    for pattern in raw_members:
        if not isinstance(pattern, str):
            continue
        try:
            matches = sorted(root.glob(pattern), key=lambda path: path.as_posix())
        except (OSError, ValueError, NotImplementedError):
            continue
        for candidate in matches:
            manifest = candidate / "pyproject.toml"
            if not candidate.is_dir() or not manifest.is_file():
                continue
            try:
                member = load_toml(
                    manifest, kind="pyproject.toml", lock_command="uv lock"
                )
            except ProvisioningError:
                continue
            if isinstance(member, dict):
                result.append(member)
    return result


def _validate_selection(
    selection: Selection,
    data: Mapping[str, Any],
    root: Path,
) -> None:
    _check_selection_conflicts(selection)
    manifests = _workspace_manifests(root, data)

    available_group_set: set[str] = set()
    for manifest in manifests:
        available_group_set.update(mapping(manifest.get("dependency-groups")))
    requested_groups = unique([*selection.groups, *selection.only_groups])
    unknown_groups = [
        group for group in requested_groups if group not in available_group_set
    ]
    if unknown_groups:
        msg = f"Unknown uv dependency group(s): {', '.join(unknown_groups)}."
        available = (
            ", ".join(sorted(available_group_set)) if available_group_set else "(none)"
        )
        code = "PYTASK-ENV-102"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            details=f"Available groups: {available}.",
            remediation=(
                "Select groups declared under [dependency-groups] in pyproject.toml "
                "or a workspace member."
            ),
        )

    available_extra_set: set[str] = set()
    for manifest in manifests:
        project = mapping(manifest.get("project"))
        available_extra_set.update(mapping(project.get("optional-dependencies")))
    requested_extras = unique(list(selection.extras))
    unknown_extras = [
        extra for extra in requested_extras if extra not in available_extra_set
    ]
    if unknown_extras:
        msg = f"Unknown uv extra(s): {', '.join(unknown_extras)}."
        available = (
            ", ".join(sorted(available_extra_set)) if available_extra_set else "(none)"
        )
        code = "PYTASK-ENV-102"
        raise ProvisioningError(
            code,
            msg,
            phase="config",
            details=f"Available extras: {available}.",
            remediation=(
                "Select extras declared under [project.optional-dependencies] in "
                "pyproject.toml or a workspace member."
            ),
        )


def _selection_args(selection: Selection) -> list[str]:
    _check_selection_conflicts(selection)
    args: list[str] = []
    if selection.only_groups:
        for group in selection.only_groups:
            args.extend(["--only-group", group])
    elif selection.all_groups:
        args.append("--all-groups")
    else:
        for group in selection.groups:
            args.extend(["--group", group])

    if selection.all_extras:
        args.append("--all-extras")
    else:
        for extra in selection.extras:
            args.extend(["--extra", extra])

    if selection.all_packages:
        args.append("--all-packages")
    else:
        for package in selection.packages:
            args.extend(["--package", package])
    return args


def _needs_target_preflight(target: TargetPlatform, python: str | None) -> bool:
    local = local_target_platform(python)
    if target.os.lower() != local.os.lower():
        return True
    uv_platform = target.uv_platform
    return uv_platform is None or uv_platform != local.uv_platform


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
        """Validate and resolve a uv project."""
        root = Path(context.root)
        manifest_path = root / "pyproject.toml"
        lock_path = root / "uv.lock"
        if not manifest_path.is_file():
            msg = f"No pyproject.toml found at {root}."
            code = "PYTASK-ENV-101"
            raise ProvisioningError(
                code,
                msg,
                phase="config",
                remediation=(
                    "Add pyproject.toml or configure an environment with provider "
                    "'existing'."
                ),
            )
        if not lock_path.is_file():
            msg = f"No uv.lock found at {root}."
            code = "PYTASK-ENV-101"
            raise ProvisioningError(
                code,
                msg,
                phase="config",
                remediation=f"Run `uv lock` in {root} and commit uv.lock.",
            )

        data = load_toml(manifest_path, kind="pyproject.toml", lock_command="uv lock")
        lock_data = load_toml(lock_path, kind="uv.lock", lock_command="uv lock")
        _validate_selection(context.selection, data, root)
        return spec_from_context(
            context,
            "uv",
            lock_digest=file_digest(lock_path),
            manifest_digest=_manifest_digest(data),
            source_roots=_source_roots(root, data, lock_data),
        )

    def key_inputs(
        self, spec: EnvironmentSpec, target: TargetPlatform
    ) -> dict[str, Any]:
        """Return cache-key inputs for a uv environment."""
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
        """Check lock freshness and target-platform resolvability."""
        ensure_host_target(spec, target)
        if spec.lock_drift != "ignore":
            result = runner.run(
                ["uv", "lock", "--check"],
                cwd=project_root,
                env={"UV_NO_PROGRESS": "1"},
                log=log,
            )
            if result.returncode != 0:
                if is_missing_tool_result(result, "uv"):
                    tool = "uv"
                    raise missing_tool_error(tool)
                if spec.lock_drift == "warn":
                    append_log(
                        log,
                        "[lock-drift] uv.lock is out of date; continuing because "
                        "lock_drift='warn'.",
                    )
                else:
                    code = "PYTASK-ENV-110"
                    raise ProvisioningError(
                        code,
                        f"uv.lock is out of date for {project_root}.",
                        phase="detect",
                        log_path=log,
                        details=failure_details(result),
                        remediation=(
                            f"Run `uv lock` in {project_root} to update the lock "  # noqa: S608
                            "file and commit the result, or set lock_drift to 'warn'."
                        ),
                    )

    def _preflight(
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        project_root: Path,
        runner: CommandRunner,
        log: Path,
    ) -> None:
        uv_platform = target.uv_platform
        if uv_platform is None:
            msg = (
                f"The target platform {target.os}/{target.arch} cannot be "
                "mapped to a uv platform."
            )
            code = "PYTASK-ENV-120"
            raise ProvisioningError(
                code,
                msg,
                phase="detect",
                log_path=log,
                remediation=(
                    "Configure a target OS and architecture supported by uv or use "
                    "a different environment provider."
                ),
            )
        python = spec.python or target.python_version or None
        argv = [
            "uv",
            "sync",
            "--frozen",
            "--dry-run",
            "--no-install-project",
            "--no-install-workspace",
            "--no-install-local",
            *_selection_args(spec.selection),
        ]
        if python:
            argv.extend(["--python", python])
        argv.extend(["--python-platform", uv_platform])
        result = runner.run(
            argv,
            cwd=project_root,
            env={"UV_NO_PROGRESS": "1"},
            log=log,
        )
        if result.returncode != 0:
            msg = (
                f"uv could not satisfy the lock file for target platform {uv_platform}."
            )
            code = "PYTASK-ENV-120"
            raise ProvisioningError(
                code,
                msg,
                phase="detect",
                log_path=log,
                details=failure_details(result),
                remediation=(
                    f"Run `uv sync --frozen --dry-run --python-platform "
                    f"{uv_platform}` in {project_root}, check that uv.lock contains "
                    "the target platform, and regenerate the lock with `uv lock` if "
                    "necessary."
                ),
            )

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
        """Sync a frozen uv environment into the store."""
        del source_root
        env_root = Path(store.env_dir(key)) / "env"
        env_root.parent.mkdir(parents=True, exist_ok=True)
        run_env = _uv_env(env_root, store)
        argv = [
            "uv",
            "sync",
            "--frozen",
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
            env=run_env,
            cancel=cancel,
            log=log,
        )
        if result.returncode != 0:
            msg = f"Failed to prepare uv environment {spec.name!r}."
            code = "PYTASK-ENV-130"
            raise ProvisioningError(
                code,
                msg,
                phase="prepare",
                log_path=log,
                details=failure_details(result),
                remediation=(
                    "Check uv.lock and network access, ensure `uv` is installed, "
                    f"then run the command manually in {project_root} and inspect "
                    "the log."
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
