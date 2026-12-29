"""Pinned, integrity-checked tool artifacts for the local fixtures.

The fixture scripts intentionally only use the Python standard library so this
module can be imported by both the Windows manager and the WSL controller.
Downloads are pinned to exact GitHub release assets and verified against the
SHA-256 digests embedded below before a binary is extracted or executed.
"""

from __future__ import annotations

import hashlib
import os
import platform
import shutil
import stat
import tarfile
import time
import urllib.request
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import urlparse

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

UV_VERSION = "0.14.0"
PIXI_VERSION = "0.87.0"

UV_TARGETS = {
    "x86_64": "x86_64-unknown-linux-gnu",
    "aarch64": "aarch64-unknown-linux-gnu",
}
UV_SHA256 = {
    "x86_64": "5ef099434875a9c9178db4c6d058b829f9b0619aaf9258ee38dec848acc216b9",
    "aarch64": "8c02faed8eca1fba99194a9ee56c4795ff78d894bb28559cc2898257d7a88fef",
}

PIXI_TARGETS = {
    "x86_64": "x86_64-unknown-linux-musl",
    "aarch64": "aarch64-unknown-linux-musl",
}
PIXI_SHA256 = {
    "x86_64": "8b101f60fcd7a3792e5788f92477f9e5d77ab7aa57f30ab25e244fbf7bac6aa7",
    "aarch64": "d30d089b12d00802d01cb5c87a5a74b2259feee045b4fef75956249910c08f34",
}

MAX_ARCHIVE_BYTES = 128 * 1024 * 1024


class ToolArtifactError(RuntimeError):
    """Raised when a pinned tool artifact cannot be verified or installed."""


@dataclass(frozen=True)
class PinnedArtifact:
    """A pinned release archive and the binaries it contains."""

    tool: str
    version: str
    arch: str
    filename: str
    url: str
    sha256: str
    members: tuple[tuple[str, str], ...]


def normalize_arch(machine: str | None = None) -> str:
    """Normalize common Linux/macOS architecture names to release targets."""
    raw = platform.machine() if machine is None else machine
    value = raw.strip().lower()
    if value in {"x86_64", "amd64", "x64"}:
        return "x86_64"
    if value in {"aarch64", "arm64"}:
        return "aarch64"
    msg = f"Unsupported Linux architecture for pinned fixture tools: {raw!r}."
    raise ToolArtifactError(msg)


def artifact_for(tool: str, arch: str | None = None) -> PinnedArtifact:
    """Return the pinned release artifact metadata for ``tool`` and ``arch``."""
    normalized = normalize_arch(arch)
    if tool == "uv":
        target = UV_TARGETS[normalized]
        filename = f"uv-{target}.tar.gz"
        return PinnedArtifact(
            tool="uv",
            version=UV_VERSION,
            arch=normalized,
            filename=filename,
            url=(
                "https://github.com/astral-sh/uv/releases/download/"
                f"{UV_VERSION}/{filename}"
            ),
            sha256=UV_SHA256[normalized],
            members=(
                (f"uv-{target}/uv", "uv"),
                (f"uv-{target}/uvx", "uvx"),
            ),
        )
    if tool == "pixi":
        target = PIXI_TARGETS[normalized]
        filename = f"pixi-{target}.tar.gz"
        return PinnedArtifact(
            tool="pixi",
            version=PIXI_VERSION,
            arch=normalized,
            filename=filename,
            url=(
                "https://github.com/prefix-dev/pixi/releases/download/"
                f"v{PIXI_VERSION}/{filename}"
            ),
            sha256=PIXI_SHA256[normalized],
            members=(("pixi", "pixi"),),
        )
    msg = f"Unknown pinned fixture tool: {tool!r}."
    raise ToolArtifactError(msg)


def sha256_file(path: Path) -> str:
    """Compute the lowercase hexadecimal SHA-256 digest of ``path``."""
    digest = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError as exc:
        msg = f"Could not read {path} for SHA-256 verification: {exc}"
        raise ToolArtifactError(msg) from exc
    return digest.hexdigest()


def verify_sha256(path: Path, expected: str) -> None:
    """Verify that ``path`` has the expected lowercase SHA-256 digest."""
    normalized = expected.strip().lower()
    if len(normalized) != 64 or any(
        char not in "0123456789abcdef" for char in normalized
    ):
        msg = f"Invalid expected SHA-256 digest for {path}: {expected!r}."
        raise ToolArtifactError(msg)
    actual = sha256_file(path)
    if actual != normalized:
        msg = f"SHA-256 mismatch for {path}: expected {normalized}, got {actual}."
        raise ToolArtifactError(msg)


def _restrict_mode(path: Path, mode: int) -> None:
    try:
        path.chmod(mode)
    except OSError:
        pass


def _regular_file(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError:
        return False
    return stat.S_ISREG(info.st_mode)


def _download_url(url: str, destination: Path, timeout: float) -> None:
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.netloc:
        msg = f"Refusing to download fixture tool from non-HTTPS URL: {url!r}."
        raise ToolArtifactError(msg)
    request = urllib.request.Request(  # noqa: S310 - HTTPS scheme validated above
        url, headers={"User-Agent": "pytask-infrastructure-fixture"}
    )
    deadline = time.monotonic() + timeout
    with (
        urllib.request.urlopen(request, timeout=timeout) as response,  # noqa: S310
        destination.open("wb") as handle,
    ):
        total = 0
        while True:
            chunk = response.read(1024 * 1024)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_ARCHIVE_BYTES:
                msg = f"Download from {url} exceeded {MAX_ARCHIVE_BYTES} bytes."
                raise ToolArtifactError(msg)
            if time.monotonic() > deadline:
                msg = f"Download from {url} timed out after {timeout:.1f}s."
                raise ToolArtifactError(msg)
            handle.write(chunk)


def ensure_cached_artifact(
    artifact: PinnedArtifact,
    cache_dir: Path,
    *,
    timeout: float = 120.0,
    downloader: Callable[[str, Path, float], None] | None = None,
) -> Path:
    """Return a checksum-verified cached archive, downloading it if necessary."""
    if timeout <= 0:
        msg = "Artifact download timeout must be positive."
        raise ToolArtifactError(msg)
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        msg = f"Could not create artifact cache directory {cache_dir}: {exc}"
        raise ToolArtifactError(msg) from exc
    _restrict_mode(cache_dir, 0o700)
    destination = cache_dir / artifact.filename

    try:
        existing = destination.lstat()
    except OSError:
        existing = None
    if existing is not None:
        if stat.S_ISREG(existing.st_mode):
            try:
                verify_sha256(destination, artifact.sha256)
            except ToolArtifactError:
                try:
                    destination.unlink()
                except OSError as exc:
                    msg = (
                        f"Could not remove corrupt cached artifact {destination}: {exc}"
                    )
                    raise ToolArtifactError(msg) from exc
            else:
                return destination
        else:
            try:
                destination.unlink()
            except OSError as exc:
                msg = (
                    "Could not remove invalid cached artifact path "
                    f"{destination}: {exc}"
                )
                raise ToolArtifactError(msg) from exc

    temp_path = cache_dir / f".{artifact.filename}.{os.getpid()}.part"
    fetch = _download_url if downloader is None else downloader
    try:
        temp_path.unlink(missing_ok=True)
        fetch(artifact.url, temp_path, timeout)
        verify_sha256(temp_path, artifact.sha256)
        os.replace(temp_path, destination)
        _restrict_mode(destination, 0o600)
    except ToolArtifactError:
        temp_path.unlink(missing_ok=True)
        raise
    except (OSError, ValueError, RuntimeError) as exc:
        temp_path.unlink(missing_ok=True)
        msg = (
            f"Failed to download pinned {artifact.tool} {artifact.version} "
            f"from {artifact.url}: {exc}"
        )
        raise ToolArtifactError(msg) from exc
    return destination


def install_artifact_binaries(
    artifact: PinnedArtifact,
    archive: Path,
    destination_dir: Path,
) -> dict[str, Path]:
    """Verify ``archive`` and extract only the expected binaries atomically."""
    verify_sha256(archive, artifact.sha256)
    try:
        destination_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        msg = f"Could not create tool directory {destination_dir}: {exc}"
        raise ToolArtifactError(msg) from exc

    staged: list[tuple[Path, Path]] = []
    try:
        try:
            with tarfile.open(archive, mode="r:gz") as tar:
                members = {member.name: member for member in tar.getmembers()}
                for source_name, binary_name in artifact.members:
                    member = members.get(source_name)
                    if member is None or not member.isfile() or member.size <= 0:
                        msg = (
                            f"Pinned {artifact.tool} archive {archive} is missing "
                            f"regular file {source_name!r}."
                        )
                        raise ToolArtifactError(msg)
                    extracted = tar.extractfile(member)
                    if extracted is None:
                        msg = (
                            f"Could not read {source_name!r} from pinned "
                            f"{artifact.tool} archive {archive}."
                        )
                        raise ToolArtifactError(msg)
                    temp_path = destination_dir / (f".{binary_name}.{os.getpid()}.tmp")
                    try:
                        with extracted, temp_path.open("wb") as handle:
                            shutil.copyfileobj(extracted, handle)
                    except OSError as exc:
                        temp_path.unlink(missing_ok=True)
                        msg = f"Could not extract {source_name!r} from {archive}: {exc}"
                        raise ToolArtifactError(msg) from exc
                    _restrict_mode(temp_path, 0o755)
                    staged.append((temp_path, destination_dir / binary_name))
        except (tarfile.TarError, OSError) as exc:
            msg = f"Could not read pinned {artifact.tool} archive {archive}: {exc}"
            raise ToolArtifactError(msg) from exc

        installed: dict[str, Path] = {}
        for temp_path, target in staged:
            try:
                os.replace(temp_path, target)
            except OSError as exc:
                msg = f"Could not install {target} from {archive}: {exc}"
                raise ToolArtifactError(msg) from exc
            _restrict_mode(target, 0o755)
            installed[target.name] = target
        staged.clear()
        return installed
    finally:
        for temp_path, _ in staged:
            temp_path.unlink(missing_ok=True)
