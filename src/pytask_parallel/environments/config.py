"""Parse environment and workspace configuration without side effects."""

from __future__ import annotations

import glob
import os
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from pathlib import Path
from typing import Any
from typing import Literal
from typing import cast

from pytask_parallel.environments.detection import resolve_environment
from pytask_parallel.environments.types import ImageRuntime
from pytask_parallel.environments.types import ProviderSelection
from pytask_parallel.environments.types import ResolveContext
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import WorkspaceSpec

_ENV_KEYS = {
    "type",
    "groups",
    "extras",
    "pixi_environment",
    "python",
    "store",
    "image",
}
_WORKSPACE_KEYS = {"sync", "exclude"}
_RESERVED_ENVIRONMENTS = {"auto", "existing", "none"}
_ALLOWED_PROVIDERS = {"auto", "uv", "pixi", "image"}


@dataclass(frozen=True)
class _EnvironmentPolicy:
    default: Literal["auto", "existing"] | None
    work_dir_option: str | None


def register_environment_support(
    config: dict[str, Any],
    kind: str,
    *,
    default: Literal["auto", "existing"] | None = "existing",
    work_dir_option: str | None = None,
) -> None:
    """Declare a factory's policy for this build. None means externally managed."""
    config.setdefault("_environment_policies", {})[kind] = _EnvironmentPolicy(
        default, work_dir_option
    )


def resolve_environment_policy(
    options: Mapping[str, Any], policies: Mapping[str, _EnvironmentPolicy]
) -> _EnvironmentPolicy | None:
    """Select a policy from the executor and optional nested deployment config."""
    deployment = options.get("deployment")
    if isinstance(deployment, Mapping):
        deployment_type = deployment.get("type")
        if isinstance(deployment_type, str):
            policy = policies.get(f"{options.get('type')}:{deployment_type}")
            if policy is not None:
                return policy
    return policies.get(options.get("type"))


def _string_tuple(value: object, field: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if not isinstance(value, (list, tuple)) or not all(
        isinstance(item, str) and item for item in value
    ):
        msg = f"Environment field {field!r} must be a list of nonempty strings."
        raise TypeError(msg)
    return cast("tuple[str, ...]", tuple(value))


def expand_configured_path(value: str, root: Path) -> Path:
    """Expand user and environment variables and anchor relative paths at root."""
    expanded = Path(os.path.expandvars(Path(value).expanduser()))
    return expanded if expanded.is_absolute() else root / expanded


def _resolve_store(value: object, root: Path) -> Path:
    if value is None:
        return root / ".pytask" / "store"
    if not isinstance(value, str) or not value:
        msg = "Environment store must be a nonempty path string."
        raise TypeError(msg)
    path = expand_configured_path(value, root)
    resolved_root = root.resolve()
    lexical = Path(os.path.normpath(path))
    try:
        relative = lexical.relative_to(resolved_root)
    except ValueError:
        relative = None
    if relative is not None:
        current = resolved_root
        for part in relative.parts:
            if part == "..":
                current = current.parent
                continue
            current = current / part
            if current.is_symlink():
                msg = (
                    f"Environment store path {path} must not contain symlinks "
                    "inside the project."
                )
                raise ValueError(msg)
    resolved = path.resolve()
    if resolved == resolved_root:
        msg = (
            "Environment store must be a dedicated subdirectory, not the project "
            "root itself."
        )
        raise ValueError(msg)
    return resolved


def _selection_from_spec(spec: dict[str, Any]) -> Selection:
    return Selection(
        groups=_string_tuple(spec.get("groups"), "groups"),
        extras=_string_tuple(spec.get("extras"), "extras"),
        pixi_environment=(
            str(spec["pixi_environment"])
            if spec.get("pixi_environment") is not None
            else None
        ),
    )


def _image_settings(spec: dict[str, Any]) -> tuple[str | None, ImageRuntime]:
    if "image" not in spec:
        return None, "apptainer"
    value = spec["image"]
    if not isinstance(value, dict) or value.keys() - {"uri", "runtime"}:
        msg = "Environment image must be a table with uri and runtime."
        raise TypeError(msg)
    uri = value.get("uri")
    runtime = value.get("runtime", "apptainer")
    if not isinstance(uri, str) or not uri:
        msg = "Environment image.uri must be a nonempty string."
        raise TypeError(msg)
    if not isinstance(runtime, str) or not runtime:
        msg = "Environment image.runtime must be a nonempty string."
        raise TypeError(msg)
    runtime = runtime.lower()
    if runtime not in {"apptainer", "singularity"}:
        msg = "Environment image.runtime must be 'apptainer' or 'singularity'."
        raise ValueError(msg)
    return uri, cast("ImageRuntime", runtime)


def _parse_workspace(config: dict[str, Any], root: Path) -> WorkspaceSpec:
    raw = config.get("workspace", {})
    if not isinstance(raw, dict):
        msg = "'workspace' must be a table."
        raise TypeError(msg)
    unknown = raw.keys() - _WORKSPACE_KEYS
    if unknown:
        msg = f"Unknown workspace settings: {sorted(unknown)}."
        raise ValueError(msg)
    sync_value = raw.get("sync", True)
    if type(sync_value) is not bool:
        msg = "workspace.sync must be a boolean."
        raise ValueError(msg)
    return WorkspaceSpec(
        root=root,
        sync="auto" if sync_value else "off",
        exclude=_string_tuple(raw.get("exclude"), "workspace.exclude"),
    )


def configure_environments(config: dict[str, Any]) -> None:  # noqa: C901, PLR0912, PLR0915
    """Validate named environments/workspaces and attach them to config."""
    root = Path(config["root"]).resolve()
    raw_specs = config.get("environments", {})
    if not isinstance(raw_specs, dict):
        msg = "'environments' must be a table of named environments."
        raise TypeError(msg)
    workspace = _parse_workspace(config, root)
    policies = config.get("_environment_policies", {})
    raw_named = config.get("_named_executors")
    if isinstance(raw_named, dict):
        named = {
            name: dict(spec) if isinstance(spec, dict) else spec
            for name, spec in raw_named.items()
        }
        config["_named_executors"] = named
        extra_excludes: list[str] = []
        for spec in named.values():
            if not isinstance(spec, dict):
                continue
            policy = resolve_environment_policy(spec, policies)
            if policy is None or policy.work_dir_option is None:
                continue
            value = spec.get(policy.work_dir_option)
            if not isinstance(value, str) or not value:
                continue
            directory = Path(os.path.expandvars(Path(value).expanduser()))
            if not directory.is_absolute():
                directory = root / directory
            try:
                relative = directory.resolve().relative_to(root)
            except (OSError, ValueError):
                continue
            rel = relative.as_posix()
            if rel and rel != ".":
                extra_excludes.extend([rel, f"{rel}/**"])
        if extra_excludes:
            workspace = replace(
                workspace,
                exclude=(*workspace.exclude, *extra_excludes),
            )

    resolved: dict[str, Any] = {}
    for name, raw in raw_specs.items():
        if not isinstance(name, str) or not name or name in _RESERVED_ENVIRONMENTS:
            msg = f"Reserved or invalid environment name {name!r}."
            raise ValueError(msg)
        if not isinstance(raw, dict):
            msg = f"Environment {name!r} must be a table."
            raise TypeError(msg)
        unknown = raw.keys() - _ENV_KEYS
        if unknown:
            msg = f"Unknown fields for environment {name!r}: {sorted(unknown)}."
            raise ValueError(msg)
        provider = raw.get("type", "auto")
        if not isinstance(provider, str):
            msg = f"Environment {name!r} type must be a string."
            raise TypeError(msg)
        if provider in {"existing", "none"}:
            msg = (
                f"Environment {name!r} cannot have type {provider!r}. Use "
                "`environment = 'existing'` on an executor to opt out."
            )
            raise ValueError(msg)
        if provider not in _ALLOWED_PROVIDERS:
            msg = (
                f"Environment {name!r} has unknown type {provider!r}. "
                f"Choose one of {', '.join(sorted(_ALLOWED_PROVIDERS))}."
            )
            raise ValueError(msg)
        python = raw.get("python")
        if python is not None and (not isinstance(python, str) or not python):
            msg = f"Environment {name!r} python must be a nonempty string or null."
            raise TypeError(msg)
        image_uri, image_runtime = _image_settings(raw)
        if provider == "image" and image_uri is None:
            msg = "Environment image provider requires an image table with uri."
            raise ValueError(msg)
        context = ResolveContext(
            name=name,
            root=root,
            selection=_selection_from_spec(raw),
            python=python,
            store=_resolve_store(raw.get("store"), root),
            lock_drift="error",
            target=None,
            image_uri=image_uri,
            image_runtime=image_runtime,
        )
        provider_selection = cast("ProviderSelection", provider)
        resolved[name] = resolve_environment(context, provider=provider_selection)

    default_context = ResolveContext(
        name="auto",
        root=root,
        selection=Selection(),
        python=None,
        store=_resolve_store(None, root),
        lock_drift="error",
        target=None,
    )
    existing_context = replace(default_context, name="existing")
    resolved["existing"] = resolve_environment(existing_context, provider="existing")

    named = config.get("_named_executors")
    if isinstance(named, dict):
        for executor_name, raw in named.items():
            if isinstance(raw, dict):
                policy = resolve_environment_policy(raw, policies)
                _configure_executor(
                    executor_name, raw, policy, resolved, default_context
                )

    workspace = _workspace_with_environment_excludes(workspace, root, resolved)
    config["_environments"] = resolved
    config["_workspace_spec"] = workspace
    _ignore_internal_paths(config, root, resolved)


def _workspace_with_environment_excludes(  # noqa: C901
    workspace: WorkspaceSpec,
    root: Path,
    resolved: dict[str, Any],
) -> WorkspaceSpec:
    """Exclude configured stores and local images from every snapshot."""
    try:
        resolved_root = root.resolve()
    except OSError:
        return workspace
    exclude = list(workspace.exclude)
    seen = set(exclude)

    def add(pattern: str) -> None:
        if pattern and pattern != "." and pattern not in seen:
            seen.add(pattern)
            exclude.append(pattern)

    for spec in resolved.values():
        try:
            store = Path(spec.store).resolve().relative_to(resolved_root)
        except (OSError, ValueError):
            pass
        else:
            relative = store.as_posix()
            # The default store lives under the built-in .pytask exclusion.
            if (
                relative
                and relative != ".pytask"
                and not relative.startswith(".pytask/")
            ):
                add(relative)
                add(f"{relative}/**")
        image_uri = getattr(spec, "image_uri", None)
        if spec.provider != "image" or not image_uri or "://" in image_uri:
            continue
        try:
            image = Path(image_uri)
            if not image.is_absolute():
                image = spec.root / image
            relative_image = image.resolve().relative_to(resolved_root).as_posix()
        except (OSError, ValueError):
            continue
        add(relative_image)
    return replace(workspace, exclude=tuple(exclude))


def _ignore_internal_paths(
    config: dict[str, Any],
    root: Path,
    resolved: dict[str, Any],
) -> None:
    raw_ignore = config.get("ignore", ())
    if isinstance(raw_ignore, (str, Path)):
        ignore = [str(raw_ignore)]
    else:
        ignore = [str(pattern) for pattern in raw_ignore]
    resolved_root = root.resolve()
    patterns = [glob.escape(str(resolved_root / ".pytask"))]
    for spec in resolved.values():
        try:
            spec.store.resolve().relative_to(resolved_root)
        except (OSError, ValueError):
            continue
        patterns.append(glob.escape(str(spec.store.resolve())))
    expanded: list[str] = []
    for pattern in patterns:
        for candidate in (pattern, f"{pattern}/**"):
            if candidate not in ignore and candidate not in expanded:
                expanded.append(candidate)
    ignore.extend(expanded)
    config["ignore"] = ignore


def _configure_executor(
    name: str,
    options: dict[str, Any],
    policy: _EnvironmentPolicy | None,
    resolved: dict[str, Any],
    context: ResolveContext,
) -> None:
    choice = options.get("environment", policy.default if policy else None)
    if choice is None:
        return
    if not isinstance(choice, str) or not choice:
        msg = f"Executor {name!r} environment must be a nonempty string."
        raise TypeError(msg)
    if choice == "none":
        msg = f"Executor {name!r}: use environment = 'existing' instead of 'none'."
        raise ValueError(msg)
    if choice == "existing":
        options.pop("environment", None)
        return
    if policy is None:
        msg = f"Executor {name!r} does not support environment provisioning."
        raise ValueError(msg)
    if policy.default is None:
        if choice == "auto":
            options.pop("environment", None)
            return
        msg = f"Executor {name!r} manages its own environment."
        raise ValueError(msg)
    if choice == "auto" and _auto_uses_existing(resolved, context):
        options.pop("environment", None)
        return
    if choice not in resolved:
        msg = (
            f"Unknown environment {choice!r} for executor {name!r}. "
            f"Available: {sorted(resolved)}"
        )
        raise ValueError(msg)
    options["environment"] = choice


def _auto_uses_existing(resolved: dict[str, Any], context: ResolveContext) -> bool:
    if "auto" not in resolved:
        resolved["auto"] = resolve_environment(context, provider="auto")
    return resolved["auto"].provider == "existing"
