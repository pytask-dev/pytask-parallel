# ruff: noqa: EM101
"""Prebuilt container environment provider (Apptainer/Singularity)."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers.base import ensure_host_target
from pytask_parallel.environments.providers.base import failure_details
from pytask_parallel.environments.providers.base import spec_from_context
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import ProviderName

if TYPE_CHECKING:
    from threading import Event

    from pytask_parallel.environments.runner import CommandRunner
    from pytask_parallel.environments.types import EnvironmentSpec
    from pytask_parallel.environments.types import ResolveContext
    from pytask_parallel.environments.types import TargetPlatform

__all__ = ["ImageProvider"]

_ALLOWED_RUNTIMES = {"apptainer", "singularity"}


def _source_roots(root: Path) -> tuple[str, ...]:
    roots = [".", "src"] if (root / "src").is_dir() else ["."]
    return tuple(roots)


def _is_remote(uri: str) -> bool:
    return "://" in uri


class ImageProvider:
    """Use a prebuilt Apptainer/Singularity image as the environment."""

    name: ProviderName = "image"
    needs_build_dir = True

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Resolve an image configuration without running container tools."""
        uri = context.image_uri
        if not uri:
            msg = "Environment provider 'image' requires image.uri."
            raise ProvisioningError(
                "PYTASK-ENV-190",
                msg,
                phase="config",
                remediation=(
                    "Provide image = { uri = 'docker://...@sha256:...' } or a "
                    "path to a prebuilt .sif file."
                ),
            )
        runtime = context.image_runtime
        if runtime not in _ALLOWED_RUNTIMES:
            msg = f"Unsupported image runtime {runtime!r}."
            raise ProvisioningError(
                "PYTASK-ENV-191",
                msg,
                phase="config",
                remediation="Use runtime = 'apptainer' or 'singularity'.",
            )
        resolved_uri = uri
        if not _is_remote(uri):
            path = Path(uri).expanduser()
            if not path.is_absolute():
                path = Path(context.root) / path
            resolved_uri = str(path.resolve())
        spec = spec_from_context(
            context,
            "image",
            source_roots=_source_roots(Path(context.root)),
        )
        return replace(spec, image_uri=resolved_uri)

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
        """Copy a local image or pull a remote image into the build directory."""
        ensure_host_target(spec, target)
        if build_dir is None:
            msg = "Image preparation requires a build directory."
            code = "PYTASK-ENV-191"
            raise ProvisioningError(code, msg, phase="prepare")
        build_dir.mkdir(parents=True, exist_ok=True)
        image_path = build_dir / "image.sif"
        uri = spec.image_uri or ""
        runtime = spec.image_runtime

        if _is_remote(uri):
            if uri.startswith("-"):
                msg = f"Invalid container image URI {uri!r}."
                raise ProvisioningError(
                    "PYTASK-ENV-191",
                    msg,
                    phase="detect",
                    remediation="Use a normal docker://, oras://, or https:// URI.",
                )
            result = runner.run(
                [runtime, "pull", "--force", "--", str(image_path), uri],
                cwd=project_root,
                env={"APPTAINER_NO_PROGRESS": "1"},
                cancel=cancel,
            )
            if result.returncode != 0 or not image_path.is_file():
                safe_uri = redact_text(uri)
                msg = f"Failed to prepare container image {safe_uri!r}."
                raise ProvisioningError(
                    "PYTASK-ENV-130",
                    msg,
                    phase="prepare",
                    details=failure_details(result),
                    remediation=(
                        f"Pull the image on the prepare host with `{runtime} pull "
                        f"{image_path} {safe_uri}` or provide a prebuilt .sif path."
                    ),
                )
        else:
            source = Path(uri).expanduser()
            if not source.is_absolute():
                source = project_root / source
            if not source.is_file():
                msg = f"Container image {source} does not exist."
                raise ProvisioningError(
                    "PYTASK-ENV-191",
                    msg,
                    phase="prepare",
                    remediation="Place the .sif image on shared storage.",
                )
            if source.resolve() != image_path.resolve():
                shutil.copy2(source, image_path)

        return PreparedEnvironment.from_spec(
            spec,
            key=key,
            root=image_path,
            launch_prefix=(runtime, "exec", str(image_path), "python"),
        )
