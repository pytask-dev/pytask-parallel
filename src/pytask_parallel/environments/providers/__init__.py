"""Environment provider registry."""

from __future__ import annotations

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers.base import Provider
from pytask_parallel.environments.providers.base import spec_from_context
from pytask_parallel.environments.providers.existing import ExistingProvider
from pytask_parallel.environments.providers.image import ImageProvider
from pytask_parallel.environments.providers.pixi import PixiProvider
from pytask_parallel.environments.providers.uv import UvProvider

__all__ = [
    "ExistingProvider",
    "ImageProvider",
    "PixiProvider",
    "Provider",
    "UvProvider",
    "provider_for",
    "spec_from_context",
]


def provider_for(name: str) -> Provider:
    """Return the provider implementation registered for ``name``."""
    normalized = name.lower()
    if normalized == "uv":
        return UvProvider()
    if normalized == "pixi":
        return PixiProvider()
    if normalized == "existing":
        return ExistingProvider()
    if normalized == "image":
        return ImageProvider()
    msg = f"Unknown environment provider {name!r}."
    code = "PYTASK-ENV-100"
    raise ProvisioningError(
        code,
        msg,
        phase="config",
        remediation="Use one of: uv, pixi, existing, image.",
    )
