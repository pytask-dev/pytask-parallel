"""Detect and resolve an environment provider from project files."""

from __future__ import annotations

from typing import TYPE_CHECKING

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers import provider_for

if TYPE_CHECKING:
    from pathlib import Path

    from pytask_parallel.environments.types import EnvironmentSpec
    from pytask_parallel.environments.types import ProviderName
    from pytask_parallel.environments.types import ProviderSelection
    from pytask_parallel.environments.types import ResolveContext


def detect_provider(root: Path) -> ProviderName:
    """Choose the lockfile ecosystem present at ``root``."""
    uv_lock = (root / "uv.lock").is_file()
    pixi_lock = (root / "pixi.lock").is_file()
    if uv_lock and pixi_lock:
        msg = (
            "Found both uv.lock and pixi.lock. Set one environment's type "
            "explicitly to 'uv' or 'pixi'."
        )
        msg_0 = "PYTASK-ENV-101"
        raise ProvisioningError(
            msg_0,
            msg,
            phase="config",
            remediation="Configure [tool.pytask.ini_options.environments.<name>] type.",
        )
    if uv_lock:
        return "uv"
    if pixi_lock:
        return "pixi"
    return "existing"


def resolve_environment(
    context: ResolveContext, *, provider: ProviderSelection = "auto"
) -> EnvironmentSpec:
    """Resolve one provider and return its canonical environment spec."""
    if provider == "auto":
        provider = detect_provider(context.root)
    return provider_for(provider).resolve(context)
