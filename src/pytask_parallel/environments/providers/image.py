# ruff: noqa: EM101
"""Prebuilt container environment provider (Apptainer/Singularity)."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers.base import append_log
from pytask_parallel.environments.providers.base import environment_key_inputs
from pytask_parallel.environments.providers.base import failure_details
from pytask_parallel.environments.providers.base import spec_from_context
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import ProviderName
from pytask_parallel.environments.types import digest_json
from pytask_parallel.environments.types import file_digest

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

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Validate an image configuration without running container tools."""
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
        image_digest: str | None = None
        if not _is_remote(uri):
            path = Path(uri).expanduser()
            if not path.is_absolute():
                path = Path(context.root) / path
            resolved_uri = str(path.resolve())
            if path.is_file():
                image_digest = file_digest(path)
        spec = spec_from_context(
            context,
            "image",
            lock_digest=None,
            manifest_digest=digest_json(
                {"uri": resolved_uri, "runtime": runtime, "digest": image_digest}
            ),
            source_roots=_source_roots(Path(context.root)),
        )
        return replace(spec, image_uri=resolved_uri)

    def key_inputs(
        self, spec: EnvironmentSpec, target: TargetPlatform
    ) -> dict[str, Any]:
        """Return cache-key inputs for a prebuilt image."""
        inputs = environment_key_inputs(spec, target, include_python=False)
        inputs["image_uri"] = spec.image_uri
        inputs["image_runtime"] = spec.image_runtime
        return inputs

    def validate(
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        project_root: Path,
        runner: CommandRunner,
        log: Path,
    ) -> None:
        """Check that a local image path exists before preparing."""
        del target, runner, log
        uri = spec.image_uri or ""
        if _is_remote(uri):
            if uri.startswith("-"):
                msg = f"Invalid container image URI {uri!r}."
                raise ProvisioningError(
                    "PYTASK-ENV-191",
                    msg,
                    phase="detect",
                    remediation="Use a normal docker://, oras://, or https:// URI.",
                )
            return
        path = Path(uri).expanduser()
        if not path.is_absolute():
            path = project_root / path
        if not path.is_file():
            msg = f"Container image {path} does not exist."
            raise ProvisioningError(
                "PYTASK-ENV-191",
                msg,
                phase="detect",
                remediation=(
                    "Build or copy the .sif image to a shared path readable "
                    "by the coordinator and compute nodes."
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
        """Resolve a local image or pull a remote image during preparation."""
        del target, source_root
        env_dir = Path(store.env_dir(key))
        env_dir.mkdir(parents=True, exist_ok=True)
        image_path = env_dir / "image.sif"
        uri = spec.image_uri or ""
        runtime = spec.image_runtime

        if _is_remote(uri):
            store_root = getattr(store, "root", None)
            env = {"APPTAINER_NO_PROGRESS": "1"}
            if store_root is not None:
                env["APPTAINER_CACHEDIR"] = str(Path(store_root) / "apptainer-cache")
            result = runner.run(
                [runtime, "pull", "--force", "--", str(image_path), uri],
                cwd=project_root,
                env=env,
                cancel=cancel,
                log=log,
            )
            if result.returncode != 0 or not image_path.is_file():
                safe_uri = redact_text(uri)
                msg = f"Failed to prepare container image {safe_uri!r}."
                raise ProvisioningError(
                    "PYTASK-ENV-130",
                    msg,
                    phase="prepare",
                    log_path=log,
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
                    log_path=log,
                    remediation="Place the .sif image on shared storage.",
                )
            if source.resolve() != image_path.resolve():
                shutil.copy2(source, image_path)
            append_log(log, f"[image] copied local image {source} -> {image_path}")

        return PreparedEnvironment.from_spec(
            spec,
            key=key,
            root=image_path,
            launch_prefix=(runtime, "exec", str(image_path), "python"),
            metadata={
                "provider": "image",
                "uri": uri,
                "runtime": runtime,
                "image": str(image_path),
            },
        )
