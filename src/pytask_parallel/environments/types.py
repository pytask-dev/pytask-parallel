"""Shared value objects for environment provisioning."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import sys
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import Literal

if TYPE_CHECKING:
    from collections.abc import Sequence

if TYPE_CHECKING:
    from collections.abc import Mapping

ProviderName = Literal["uv", "pixi", "existing", "image"]
ProviderSelection = ProviderName | Literal["auto"]
ImageRuntime = Literal["apptainer", "singularity"]
WorkspaceSync = Literal["auto", "snapshot", "off"]
PROVIDER_NAMES: tuple[ProviderName, ...] = ("uv", "pixi", "existing", "image")
SCHEMA_VERSION = 1


def canonical_json(value: object) -> str:
    """Encode a value deterministically for manifests and runtime identities."""
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )


def digest_json(value: object) -> str:
    """Hash a value using its canonical JSON representation."""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _libc_version() -> str | None:
    if sys.platform.startswith("linux"):
        try:
            value = os.confstr("CS_GNU_LIBC_VERSION")
        except (AttributeError, OSError, ValueError):
            return None
        if value:
            return value.replace(" ", "-")
    if sys.platform == "darwin":
        return "macos"
    return None


def _conda_subdir() -> str:
    system = platform.system().lower()
    machine = platform.machine().lower()
    if system == "linux":
        arch = {"x86_64": "64", "amd64": "64", "aarch64": "aarch64"}.get(
            machine, machine
        )
        return f"linux-{arch}"
    if system == "darwin":
        arch = {"x86_64": "64", "arm64": "arm64"}.get(machine, machine)
        return f"osx-{arch}"
    if system == "windows":
        arch = {"amd64": "64", "x86_64": "64", "arm64": "arm64"}.get(machine, machine)
        return f"win-{arch}"
    return f"{system}-{machine}"


def local_target_platform(python: str | None = None) -> TargetPlatform:
    """Describe the current interpreter and machine."""
    del python
    return TargetPlatform(
        os=platform.system().lower(),
        arch=platform.machine().lower(),
        libc=_libc_version(),
        python_implementation=platform.python_implementation().lower(),
        python_version=platform.python_version(),
        conda_subdir=_conda_subdir(),
    )


@dataclass(frozen=True)
class TargetPlatform:
    """Platform and interpreter of the machines that execute a task."""

    os: str
    arch: str
    libc: str | None = None
    python_implementation: str = "cpython"
    python_version: str = ""
    conda_subdir: str | None = None

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> TargetPlatform:
        """Create a target from configuration or remote metadata."""
        return cls(
            os=str(value["os"]),
            arch=str(value["arch"]),
            libc=str(value["libc"]) if value.get("libc") else None,
            python_implementation=str(value.get("python_implementation", "cpython")),
            python_version=str(value.get("python_version", "")),
            conda_subdir=(
                str(value["conda_subdir"]) if value.get("conda_subdir") else None
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize the target for remote protocol data."""
        return {
            "os": self.os,
            "arch": self.arch,
            "libc": self.libc,
            "python_implementation": self.python_implementation,
            "python_version": self.python_version,
            "conda_subdir": self.conda_subdir,
        }

    @property
    def python_tag(self) -> str:
        """Return the major.minor interpreter tag used by wheel names."""
        parts = self.python_version.split(".")
        return ".".join(parts[:2]) if self.python_version else ""

    @property
    def uv_platform(self) -> str | None:
        """Return a uv `--python-platform` triple when it is unambiguous."""
        machine = {"amd64": "x86_64", "arm64": "aarch64"}.get(self.arch, self.arch)
        if self.os == "linux":
            return f"{machine}-unknown-linux-gnu"
        if self.os == "darwin":
            return f"{machine}-apple-darwin"
        if self.os == "windows":
            return f"{machine}-pc-windows-msvc"
        return None


@dataclass(frozen=True)
class Selection:
    """User-selected features of a lockfile-backed environment."""

    groups: tuple[str, ...] = ()
    extras: tuple[str, ...] = ()
    pixi_environment: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize the selection for protocol data."""
        return {
            "groups": list(self.groups),
            "extras": list(self.extras),
            "pixi_environment": self.pixi_environment,
        }


@dataclass(frozen=True)
class WorkspaceSpec:
    """How the local working tree is snapshotted for remote workers."""

    root: Path
    sync: WorkspaceSync = "auto"
    respect_gitignore: bool = True
    use_pytaskignore: bool = True
    include: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    max_bytes: int | None = 200 * 1024 * 1024


@dataclass(frozen=True)
class ResolveContext:
    """Configuration values needed to resolve one environment provider."""

    name: str
    root: Path
    selection: Selection
    python: str | None
    store: Path
    target: TargetPlatform | None
    image_uri: str | None = None
    image_runtime: ImageRuntime = "apptainer"


@dataclass(frozen=True)
class EnvironmentSpec:
    """Declarative description of an environment for one project."""

    name: str
    provider: ProviderName
    root: Path
    selection: Selection = field(default_factory=Selection)
    python: str | None = None
    store: Path = Path(".pytask/store")
    target: TargetPlatform | None = None
    source_roots: tuple[str, ...] = (".",)
    image_uri: str | None = None
    image_runtime: ImageRuntime = "apptainer"

    def with_target(self, target: TargetPlatform | None) -> EnvironmentSpec:
        """Return a copy with a resolved target."""
        if target is None or target == self.target:
            return self
        return replace(self, target=target)


@dataclass(frozen=True)
class PreparedWorkspace:
    """An immutable working-tree snapshot stored on the prepare host."""

    digest: str
    root: Path
    archive: Path | None = None
    manifest_path: Path | None = None
    source_map: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class PreparedEnvironment:
    """A materialized environment and its offline launch template."""

    key: str
    provider: ProviderName
    root: Path
    executable: Path | None = None
    launch_prefix: tuple[str, ...] = ()
    path_prefixes: tuple[Path, ...] = ()
    environment: Mapping[str, str] = field(default_factory=dict)
    source_roots: tuple[str, ...] = ()

    @classmethod
    def from_spec(  # noqa: PLR0913
        cls,
        spec: EnvironmentSpec,
        *,
        key: str,
        root: Path,
        launch_prefix: tuple[str, ...] | list[str] = (),
        executable: Path | None = None,
        path_prefixes: tuple[Path, ...] | list[Path] = (),
        environment: Mapping[str, str] | None = None,
    ) -> PreparedEnvironment:
        """Create a consistent template from one environment spec."""
        return cls(
            key=key,
            provider=spec.provider,
            root=root,
            executable=executable,
            launch_prefix=tuple(launch_prefix),
            path_prefixes=tuple(path_prefixes),
            environment=dict(environment or {}),
            source_roots=spec.source_roots,
        )


@dataclass(frozen=True)
class Activation:
    """Pure, offline launch instructions for a worker."""

    argv_prefix: tuple[str, ...]
    environment: Mapping[str, str]
    source_root: Path
    extra_sys_path: tuple[str, ...]
    source_map: Mapping[str, str]
    working_directory: Path

    def command(self, argv: Sequence[str]) -> list[str]:
        """Prefix a worker command with the activation prefix."""
        return [*self.argv_prefix, *argv]
