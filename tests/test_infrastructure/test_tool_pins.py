"""Unit tests for pinned, integrity-checked fixture tool artifacts."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import os
import tarfile
from pathlib import Path

import pytest

from infrastructure import tool_pins
from infrastructure.tool_pins import PIXI_SHA256
from infrastructure.tool_pins import PIXI_VERSION
from infrastructure.tool_pins import UV_SHA256
from infrastructure.tool_pins import UV_VERSION
from infrastructure.tool_pins import PinnedArtifact
from infrastructure.tool_pins import ToolArtifactError
from infrastructure.tool_pins import artifact_for
from infrastructure.tool_pins import ensure_cached_artifact
from infrastructure.tool_pins import install_artifact_binaries
from infrastructure.tool_pins import normalize_arch
from infrastructure.tool_pins import sha256_file
from infrastructure.tool_pins import verify_sha256

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA = REPO_ROOT / "infrastructure"


def _make_tar(
    path: Path,
    members: dict[str, bytes],
    *,
    symlinks: dict[str, str] | None = None,
) -> str:
    with tarfile.open(path, mode="w:gz") as tar:
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            info.mode = 0o644
            tar.addfile(info, io.BytesIO(data))
        for name, target in (symlinks or {}).items():
            info = tarfile.TarInfo(name)
            info.type = tarfile.SYMTYPE
            info.linkname = target
            tar.addfile(info)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _artifact(
    members: tuple[tuple[str, str], ...],
    sha256: str,
    *,
    filename: str = "fixture-tool.tar.gz",
) -> PinnedArtifact:
    return PinnedArtifact(
        tool="fixture",
        version="1.2.3",
        arch="x86_64",
        filename=filename,
        url=f"https://example.invalid/{filename}",
        sha256=sha256,
        members=members,
    )


def test_pinned_versions_and_digests_are_consistent() -> None:
    for tool, version, checksums in (
        ("uv", UV_VERSION, UV_SHA256),
        ("pixi", PIXI_VERSION, PIXI_SHA256),
    ):
        assert set(checksums) == {"x86_64", "aarch64"}
        for arch, digest in checksums.items():
            assert len(digest) == 64
            assert set(digest) <= set("0123456789abcdef")
            artifact = artifact_for(tool, arch)
            assert artifact.version == version
            assert artifact.sha256 == digest
            assert artifact.url.startswith("https://github.com/")
            assert artifact.url.endswith(f"/{artifact.filename}")
            assert f"/{version}/" in artifact.url or f"/v{version}/" in artifact.url


def test_artifact_for_rejects_unknown_tool() -> None:
    with pytest.raises(ToolArtifactError, match="Unknown pinned fixture tool"):
        artifact_for("not-a-tool", "x86_64")


def test_normalize_arch_aliases_and_unsupported() -> None:
    for value in ("x86_64", "AMD64", "x64"):
        assert normalize_arch(value) == "x86_64"
    for value in ("aarch64", "arm64"):
        assert normalize_arch(value) == "aarch64"
    with pytest.raises(ToolArtifactError, match="Unsupported Linux architecture"):
        normalize_arch("riscv64")


def test_sha256_and_verify_helpers(tmp_path: Path) -> None:
    payload = tmp_path / "payload.bin"
    payload.write_bytes(b"deterministic fixture bytes")
    digest = hashlib.sha256(payload.read_bytes()).hexdigest()
    assert sha256_file(payload) == digest
    verify_sha256(payload, digest)
    verify_sha256(payload, digest.upper())
    with pytest.raises(ToolArtifactError, match="Invalid expected SHA-256"):
        verify_sha256(payload, "not-a-digest")
    with pytest.raises(ToolArtifactError, match="SHA-256 mismatch"):
        verify_sha256(payload, "0" * 64)
    with pytest.raises(ToolArtifactError, match="Could not read"):
        sha256_file(tmp_path / "missing.bin")


def test_ensure_cached_artifact_verifies_uses_cache_and_recovers(
    tmp_path: Path,
) -> None:
    archive_bytes = b"verified archive bytes"
    digest = hashlib.sha256(archive_bytes).hexdigest()
    artifact = _artifact((("uv", "uv"),), digest)
    cache = tmp_path / "cache"
    calls: list[tuple[str, Path, float]] = []

    def good_download(url: str, destination: Path, timeout: float) -> None:
        calls.append((url, destination, timeout))
        destination.write_bytes(archive_bytes)

    cached = ensure_cached_artifact(
        artifact, cache, timeout=12.5, downloader=good_download
    )
    assert cached == cache / artifact.filename
    assert cached.read_bytes() == archive_bytes
    assert calls == [(artifact.url, calls[0][1], 12.5)]
    assert calls[0][1].name.endswith(".part")

    # Cached verified archives are reused without touching the network.
    again = ensure_cached_artifact(
        artifact,
        cache,
        timeout=1.0,
        downloader=lambda *_args: pytest.fail("cache was not reused"),
    )
    assert again == cached

    # A corrupted cache entry is discarded and replaced by a verified download.
    cached.write_bytes(b"corrupted")
    repaired = ensure_cached_artifact(
        artifact, cache, timeout=5.0, downloader=good_download
    )
    assert repaired.read_bytes() == archive_bytes
    assert len(calls) == 2
    assert not [path for path in cache.iterdir() if path.name.endswith(".part")]


def test_ensure_cached_artifact_rejects_bad_download_and_wraps_errors(
    tmp_path: Path,
) -> None:
    digest = hashlib.sha256(b"expected").hexdigest()
    artifact = _artifact((("uv", "uv"),), digest)
    cache = tmp_path / "cache"

    def bad_download(_url: str, destination: Path, _timeout: float) -> None:
        destination.write_bytes(b"tampered")

    with pytest.raises(ToolArtifactError, match="SHA-256 mismatch"):
        ensure_cached_artifact(artifact, cache, downloader=bad_download)
    assert not (cache / artifact.filename).exists()
    assert list(cache.iterdir()) == []

    def failing_download(_url: str, _destination: Path, _timeout: float) -> None:
        msg = "network unavailable"
        raise OSError(msg)

    with pytest.raises(ToolArtifactError, match="network unavailable"):
        ensure_cached_artifact(artifact, cache, downloader=failing_download)
    assert list(cache.iterdir()) == []

    with pytest.raises(ToolArtifactError, match="timeout must be positive"):
        ensure_cached_artifact(artifact, cache, timeout=0, downloader=bad_download)


def test_install_artifact_binaries_extracts_only_expected_files(
    tmp_path: Path,
) -> None:
    archive = tmp_path / "fixture-tool.tar.gz"
    digest = _make_tar(
        archive,
        {
            "pkg/uv": b"#!/bin/sh\necho uv\n",
            "pkg/uvx": b"#!/bin/sh\necho uvx\n",
            "pkg/ignored": b"ignored",
        },
    )
    artifact = _artifact((("pkg/uv", "uv"), ("pkg/uvx", "uvx")), digest)
    destination = tmp_path / "bin"
    installed = install_artifact_binaries(artifact, archive, destination)
    assert set(installed) == {"uv", "uvx"}
    assert installed["uv"].read_bytes() == b"#!/bin/sh\necho uv\n"
    assert installed["uvx"].read_bytes() == b"#!/bin/sh\necho uvx\n"
    assert not any("ignored" in path.name for path in destination.iterdir())
    if os.name != "nt":
        assert os.access(installed["uv"], os.X_OK)
        assert os.access(installed["uvx"], os.X_OK)


def test_install_artifact_binaries_rejects_bad_archives(tmp_path: Path) -> None:
    archive = tmp_path / "fixture-tool.tar.gz"
    digest = _make_tar(archive, {"pkg/uv": b"payload"})
    missing = _artifact((("pkg/uv", "uv"), ("pkg/missing", "uvx")), digest)
    destination = tmp_path / "bin-missing"
    with pytest.raises(ToolArtifactError, match="missing regular file"):
        install_artifact_binaries(missing, archive, destination)
    assert not (destination / "uv").exists()
    assert not list(destination.glob(".*.tmp"))

    symlink_archive = tmp_path / "symlink.tar.gz"
    symlink_digest = _make_tar(
        symlink_archive, {"dummy": b"x"}, symlinks={"uv": "/bin/sh"}
    )
    symlink_artifact = _artifact((("uv", "uv"),), symlink_digest)
    with pytest.raises(ToolArtifactError, match="missing regular file"):
        install_artifact_binaries(
            symlink_artifact, symlink_archive, tmp_path / "bin-symlink"
        )

    with pytest.raises(ToolArtifactError, match="SHA-256 mismatch"):
        install_artifact_binaries(
            _artifact((("pkg/uv", "uv"),), "0" * 64),
            archive,
            tmp_path / "bin-mismatch",
        )


def test_slurm_dockerfile_and_wsl_control_use_pinned_artifacts() -> None:
    dockerfile = (INFRA / "slurm" / "Dockerfile").read_text(encoding="utf-8")
    assert f"releases/download/{UV_VERSION}/" in dockerfile
    assert "sha256sum -c" in dockerfile
    for digest in UV_SHA256.values():
        assert digest in dockerfile
    assert "astral.sh" not in dockerfile
    assert "install.sh" not in dockerfile

    control = (INFRA / "wsl_ssh" / "wsl_control.py").read_text(encoding="utf-8")
    assert "astral.sh" not in control
    assert "pixi.sh" not in control
    assert "install-uv.sh" not in control
    assert "install-pixi.sh" not in control
    assert "ensure_cached_artifact" in control
    assert "install_artifact_binaries" in control


def test_wsl_control_reuses_existing_local_tools_without_download(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location("wsl_control_reuse", control_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    home = tmp_path / "home"
    bin_dir = home / ".local" / "bin"
    bin_dir.mkdir(parents=True)
    uv = bin_dir / "uv"
    pixi = bin_dir / "pixi"
    for path in (uv, pixi):
        path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        path.chmod(0o755)

    monkeypatch.setattr(module.Path, "home", staticmethod(lambda: home))

    def fail_download(*_args: object, **_kwargs: object) -> None:
        pytest.fail("existing local tool should be reused without downloading")

    monkeypatch.setattr(module, "_install_pinned_tool", fail_download)
    assert module._find_or_install_uv(tmp_path / "state", 5.0) == uv
    module._ensure_pixi(tmp_path / "state", 5.0)


def test_tool_pins_module_is_stdlib_only() -> None:
    source = (INFRA / "tool_pins.py").read_text(encoding="utf-8")
    assert "subprocess" not in source
    assert "shell=True" not in source
    assert tool_pins.MAX_ARCHIVE_BYTES > 0
