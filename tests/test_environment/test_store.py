from __future__ import annotations

import os
import stat
from typing import TYPE_CHECKING

import pytest

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.store import LocalDirectoryStore

if TYPE_CHECKING:
    from pathlib import Path


def test_ensure_creates_private_layout(tmp_path: Path) -> None:
    root = tmp_path / "store"
    store = LocalDirectoryStore(root)
    store.ensure()

    assert root.is_dir()
    assert (root / "builds").is_dir()
    if os.name == "posix":
        assert stat.S_IMODE(root.stat().st_mode) == 0o700


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX permissions")
def test_ensure_rejects_group_writable_root(tmp_path: Path) -> None:
    root = tmp_path / "store"
    root.mkdir()
    root.chmod(0o770)
    store = LocalDirectoryStore(root)

    with pytest.raises(ProvisioningError) as exc_info:
        store.ensure()
    assert exc_info.value.code == "PYTASK-STORE-300"
    assert "group- or world-writable" in exc_info.value.message


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX symlinks")
def test_ensure_rejects_symlink_root(tmp_path: Path) -> None:
    target = tmp_path / "real"
    target.mkdir()
    root = tmp_path / "store"
    root.symlink_to(target, target_is_directory=True)
    store = LocalDirectoryStore(root)

    with pytest.raises(ProvisioningError) as exc_info:
        store.ensure()
    assert exc_info.value.code == "PYTASK-STORE-300"
    assert "symlink or reparse point" in exc_info.value.message


def test_build_dirs_are_unique_and_owned(tmp_path: Path) -> None:
    store = LocalDirectoryStore(tmp_path / "store")
    first = store.new_build_dir(prefix="env-")
    second = store.new_build_dir(prefix="env-")
    assert first != second
    assert first.parent == store.root / "builds"
    assert second.parent == store.root / "builds"

    store.remove_build_dir(first)
    assert not first.exists()
    assert second.is_dir()

    with pytest.raises(ValueError, match="outside"):
        store.remove_build_dir(tmp_path / "outside")
    assert second.is_dir()


def test_remove_build_dir_does_not_follow_links(tmp_path: Path) -> None:
    store = LocalDirectoryStore(tmp_path / "store")
    build = store.new_build_dir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep", encoding="utf-8")
    link = build / "link"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlink creation is not permitted")

    store.remove_build_dir(build)
    assert not build.exists()
    assert (outside / "keep.txt").read_text(encoding="utf-8") == "keep"
