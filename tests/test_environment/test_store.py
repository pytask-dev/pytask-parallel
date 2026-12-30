from __future__ import annotations

import os
import stat
import threading
import time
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
    for name in ("sources", "locks", "builds"):
        assert (root / name).is_dir()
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


def test_source_lifecycle(tmp_path: Path) -> None:
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    digest = "a" * 64
    destination = store.source_dir(digest)
    assert not store.source_ready(digest)

    destination.mkdir()
    (destination / "tree").mkdir()
    (destination / "manifest.json").write_text("{}", encoding="utf-8")
    assert not store.source_ready(digest)
    (destination / "snapshot.tar.gz").write_bytes(b"archive")
    assert store.source_ready(digest)

    store.remove_source(digest)
    assert not destination.exists()
    assert not store.source_ready(digest)


@pytest.mark.parametrize("bad", ["", ".", "..", "a/b", "a\\b", "bad key"])
def test_invalid_snapshot_names_rejected(tmp_path: Path, bad: str) -> None:
    store = LocalDirectoryStore(tmp_path / "store")
    with pytest.raises(ProvisioningError) as exc_info:
        store.source_dir(bad)
    assert exc_info.value.code == "PYTASK-STORE-302"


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


def test_lock_excludes_threads_and_times_out(tmp_path: Path) -> None:
    store = LocalDirectoryStore(tmp_path / "store")
    entered = threading.Event()
    release = threading.Event()

    def hold() -> None:
        with store.lock("source-key"):
            entered.set()
            release.wait(timeout=5)

    thread = threading.Thread(target=hold)
    thread.start()
    assert entered.wait(timeout=5)

    def acquire_blocked() -> None:
        with store.lock("source-key", timeout=0.1):
            pass

    try:
        with pytest.raises(ProvisioningError) as exc_info:
            acquire_blocked()
        assert exc_info.value.code == "PYTASK-STORE-301"
        assert exc_info.value.phase == "store"
        with store.lock("other-key", timeout=0.1):
            pass
    finally:
        release.set()
        thread.join(timeout=5)
    with store.lock("source-key", timeout=0.1):
        pass


def test_lock_released_after_exception(tmp_path: Path) -> None:
    store = LocalDirectoryStore(tmp_path / "store")

    def fail_while_locked() -> None:
        with store.lock("key"):
            msg = "boom"
            raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="boom"):
        fail_while_locked()
    with store.lock("key", timeout=1):
        pass


def test_lock_waits_for_release_and_is_reentrant_across_keys(tmp_path: Path) -> None:
    store = LocalDirectoryStore(tmp_path / "store")
    order: list[str] = []
    started = threading.Event()

    def waiter() -> None:
        started.set()
        with store.lock("key", timeout=5):
            order.append("acquired")

    thread = threading.Thread(target=waiter)
    with store.lock("key"):
        thread.start()
        assert started.wait(timeout=5)
        time.sleep(0.1)
        order.append("released")
    thread.join(timeout=5)
    assert order == ["released", "acquired"]
