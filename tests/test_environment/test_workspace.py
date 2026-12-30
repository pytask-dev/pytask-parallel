"""Tests for workspace snapshotting and safe extraction."""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import sys
import tarfile
import threading
import types
from contextlib import contextmanager
from pathlib import Path

import pytest

from pytask_parallel.environments import workspace
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import canonical_json
from pytask_parallel.environments.workspace import snapshot_workspace


class FakeStore:
    """In-memory-ish artifact store with the duck-typed source API."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.ready_calls = 0
        self.lock_keys: list[str] = []
        self.removed: list[str] = []
        self._lock = threading.Lock()

    @property
    def ready(self) -> set[str]:
        sources = self.root / "sources"
        if not sources.is_dir():
            return set()
        return {
            path.name
            for path in sources.iterdir()
            if path.is_dir()
            and (path / "tree").is_dir()
            and (path / "manifest.json").is_file()
            and (path / "snapshot.tar.gz").is_file()
        }

    def source_dir(self, digest: str) -> Path:
        path = self.root / "sources" / digest
        path.mkdir(parents=True, exist_ok=True)
        return path

    def source_ready(self, digest: str) -> bool:
        self.ready_calls += 1
        return digest in self.ready

    def remove_source(self, digest: str) -> None:
        self.removed.append(digest)
        shutil.rmtree(self.root / "sources" / digest, ignore_errors=True)

    @contextmanager
    def lock(self, key: str, timeout: float = 300.0):
        del timeout
        assert all(char.isalnum() or char in "._-" for char in key)
        self.lock_keys.append(key)
        with self._lock:
            yield


def write(path: Path, content: str = "x") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def manifest_of(prepared: PreparedWorkspace) -> dict:
    assert prepared.manifest_path is not None
    return json.loads(prepared.manifest_path.read_text(encoding="utf-8"))


def entry_paths(prepared: PreparedWorkspace) -> list[str]:
    return [entry["path"] for entry in manifest_of(prepared)["entries"]]


def make_spec(root: Path, **kwargs) -> WorkspaceSpec:
    return WorkspaceSpec(root=root, **kwargs)


def make_case_sensitive_workspace(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    root.mkdir()
    upper = root / "CaseProbe"
    lower = root / "caseprobe"
    upper.write_text("upper", encoding="utf-8")
    try:
        lower.write_text("lower", encoding="utf-8")
    except OSError:
        pytest.skip("filesystem is case-insensitive")
    if (
        not upper.exists()
        or not lower.exists()
        or upper.read_text(encoding="utf-8") != "upper"
    ):
        pytest.skip("filesystem is case-insensitive")
    upper.unlink()
    lower.unlink()
    return root


def write_archive(
    path: Path,
    members: list[tuple[tarfile.TarInfo, bytes | None]],
) -> Path:
    with tarfile.open(path, "w:gz") as tar:
        for info, data in members:
            if data is not None:
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
            else:
                tar.addfile(info)
    return path


def test_sync_off_returns_empty_without_touching_store(tmp_path):
    store = FakeStore(tmp_path / "store")
    root = tmp_path / "missing"
    result = snapshot_workspace(WorkspaceSpec(root=root, sync="off"), store)

    assert result.digest == ""
    assert result.root == root
    assert result.archive is None
    assert result.manifest_path is None
    assert dict(result.source_map) == {}
    assert store.ready_calls == 0
    assert store.lock_keys == []
    assert not (tmp_path / "store").exists()


def test_default_snapshot_includes_files_and_respects_builtin_excludes(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    write(root / "a.txt", "hello")
    write(root / "pkg" / "mod.py", "print(1)\n")
    write(root / ".git" / "config", "git")
    write(root / ".hg" / "store", "hg")
    write(root / ".svn" / "entries", "svn")
    write(root / ".venv" / "x", "venv")
    write(root / ".pixi" / "x", "pixi")
    write(root / "__pycache__" / "x.pyc", "pyc")
    write(root / "pkg" / "__pycache__" / "mod.cpython.pyc", "pyc")
    write(root / "loose.pyc", "pyc")
    write(root / ".pytest_cache" / "x", "cache")
    write(root / ".mypy_cache" / "x", "cache")
    write(root / ".ruff_cache" / "x", "cache")
    write(root / ".pytask" / "x", "cache")
    write(root / ".tox" / "x", "cache")
    write(root / ".nox" / "x", "cache")
    write(root / "pkg.egg-info" / "PKG-INFO", "egg")
    write(root / "build" / "x", "build")
    write(root / "dist" / "x", "dist")
    write(root / "node_modules" / "x", "node")
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(make_spec(root), store)

    assert entry_paths(prepared) == ["a.txt", "pkg/mod.py"]
    assert prepared.digest
    assert prepared.root == store.source_dir(prepared.digest) / "tree"
    assert prepared.archive == store.source_dir(prepared.digest) / "snapshot.tar.gz"
    assert prepared.manifest_path == store.source_dir(prepared.digest) / "manifest.json"
    assert dict(prepared.source_map) == {
        str(root.resolve()): str(prepared.root),
    }
    assert (prepared.root / "a.txt").read_text(encoding="utf-8") == "hello"
    assert (prepared.root / "pkg" / "mod.py").read_text(
        encoding="utf-8"
    ) == "print(1)\n"
    assert store.ready == {prepared.digest}
    assert store.lock_keys == [f"source-{prepared.digest}"]

    assert prepared.manifest_path is not None
    manifest_bytes = prepared.manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    assert manifest_bytes == (canonical_json(manifest) + "\n").encode("utf-8")
    assert prepared.digest == hashlib.sha256(manifest_bytes).hexdigest()
    assert manifest["schema_version"] == 1
    assert [entry["path"] for entry in manifest["entries"]] == [
        "a.txt",
        "pkg/mod.py",
    ]
    first = manifest["entries"][0]
    assert first == {
        "path": "a.txt",
        "type": "file",
        "size": 5,
        "sha256": hashlib.sha256(b"hello").hexdigest(),
        "executable": False,
    }


def test_snapshot_uses_live_working_tree_not_git_archive(tmp_path):
    root = tmp_path / "repo"
    write(root / ".git" / "HEAD", "ref: refs/heads/main\n")
    write(root / ".git" / "index", "fake index")
    write(root / "tracked.txt", "dirty working tree version")
    write(root / "staged.txt", "staged version")
    write(root / "untracked.txt", "untracked")
    write(root / "dir" / "new.py", "new file")
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(make_spec(root), store)

    assert set(entry_paths(prepared)) == {
        "tracked.txt",
        "staged.txt",
        "untracked.txt",
        "dir/new.py",
    }
    assert (prepared.root / "tracked.txt").read_text(
        encoding="utf-8"
    ) == "dirty working tree version"
    assert (prepared.root / "untracked.txt").read_text(encoding="utf-8") == "untracked"
    assert not (prepared.root / ".git").exists()


def test_gitignore_basic_negation_anchoring_and_nested(tmp_path):
    root = tmp_path / "repo"
    write(
        root / ".gitignore",
        "# comment\n\n"
        "*.log\n"
        "!important.log\n"
        "secret/\n"
        "/rootonly.txt\n"
        "docs/*.tmp\n"
        "**/generated/**\n",
    )
    write(
        root / "nested" / ".gitignore",
        "local.txt\n!keep.log\n",
    )
    for path in [
        root / "debug.log",
        root / "important.log",
        root / "sub" / "other.log",
        root / "sub" / "important.log",
        root / "secret" / "a.txt",
        root / "nested" / "secret" / "b.txt",
        root / "rootonly.txt",
        root / "sub" / "rootonly.txt",
        root / "docs" / "a.tmp",
        root / "docs" / "sub" / "b.tmp",
        root / "generated" / "x.txt",
        root / "sub" / "generated" / "deep" / "y.txt",
        root / "keep.txt",
        root / "nested" / "local.txt",
        root / "nested" / "deep" / "local.txt",
        root / "nested" / "keep.log",
        root / "nested" / "deep" / "keep.log",
        root / "other" / "local.txt",
        root / "other" / "keep.log",
    ]:
        write(path, path.name)
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(make_spec(root), store)

    expected = {
        ".gitignore",
        "important.log",
        "sub/important.log",
        "sub/rootonly.txt",
        "docs/sub/b.tmp",
        "keep.txt",
        "nested/.gitignore",
        "nested/keep.log",
        "nested/deep/keep.log",
        "other/local.txt",
    }
    paths = entry_paths(prepared)
    assert set(paths) == expected
    assert paths == sorted(paths)

    no_gitignore = snapshot_workspace(
        make_spec(root, respect_gitignore=False),
        store,
    )
    no_gitignore_paths = set(entry_paths(no_gitignore))
    assert "debug.log" in no_gitignore_paths
    assert "secret/a.txt" in no_gitignore_paths
    assert "rootonly.txt" in no_gitignore_paths
    assert "nested/local.txt" in no_gitignore_paths
    assert "docs/a.tmp" in no_gitignore_paths


def test_pytaskignore_at_root_and_can_be_disabled(tmp_path):
    root = tmp_path / "repo"
    write(root / ".pytaskignore", "*.tmp\ncache/\n!keep.tmp\n")
    write(root / "nested" / ".pytaskignore", "*.bin\n")
    write(root / "a.tmp", "ignored")
    write(root / "keep.tmp", "kept")
    write(root / "cache" / "a.txt", "ignored")
    write(root / "keep.txt", "kept")
    write(root / "nested" / "x.bin", "nested rule not applied")
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(make_spec(root), store)

    paths = set(entry_paths(prepared))
    assert paths == {
        ".pytaskignore",
        "keep.tmp",
        "keep.txt",
        "nested/.pytaskignore",
        "nested/x.bin",
    }

    ignored_disabled = snapshot_workspace(
        make_spec(root, use_pytaskignore=False),
        store,
    )
    disabled_paths = set(entry_paths(ignored_disabled))
    assert "a.tmp" in disabled_paths
    assert "cache/a.txt" in disabled_paths
    assert "keep.txt" in disabled_paths


def test_explicit_include_exclude_and_precedence(tmp_path):
    root = tmp_path / "repo"
    write(root / ".gitignore", "ignored.py\ndata/\n")
    write(root / "src" / "a.py", "a")
    write(root / "src" / "ignored.py", "included explicitly")
    write(root / "src" / "sub" / "b.py", "b")
    write(root / "data" / "x.txt", "x")
    write(root / "data" / "skip.txt", "skip")
    write(root / "other.txt", "other")
    write(root / "root.log", "log")
    write(root / ".git" / "HEAD", "git")
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(
        make_spec(
            root,
            include=("src/**", "data/**", ".git/**"),
            exclude=("src/sub/**", "data/skip.txt"),
        ),
        store,
    )

    assert set(entry_paths(prepared)) == {
        "src/a.py",
        "src/ignored.py",
        "data/x.txt",
    }


def test_explicit_globs_are_relative_to_root(tmp_path):
    root = tmp_path / "repo"
    write(root / "top.log", "top")
    write(root / "sub" / "deep.log", "deep")
    write(root / "keep.txt", "keep")
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(
        make_spec(root, include=("**",), exclude=("*.log",)),
        store,
    )

    assert entry_paths(prepared) == ["keep.txt", "sub/deep.log"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX executable bits")
def test_executable_bits_are_recorded_and_restored(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    script = write(root / "script.sh", "#!/bin/sh\necho hi\n")
    plain = write(root / "plain.txt", "plain")
    script.chmod(0o755)
    plain.chmod(0o644)
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(make_spec(root), store)

    entries = {entry["path"]: entry for entry in manifest_of(prepared)["entries"]}
    assert entries["script.sh"]["executable"] is True
    assert entries["plain.txt"]["executable"] is False
    assert (prepared.root / "script.sh").stat().st_mode & 0o111
    assert not (prepared.root / "plain.txt").stat().st_mode & 0o111

    with tarfile.open(prepared.archive, "r:gz") as tar:
        infos = {info.name: info for info in tar.getmembers()}
    assert infos["script.sh"].mode == 0o755
    assert infos["plain.txt"].mode == 0o644


def test_deterministic_manifest_and_archive_across_roots(tmp_path):
    root_one = tmp_path / "one"
    root_two = tmp_path / "two"
    write(root_one / "b.txt", "B")
    write(root_one / "a.txt", "A")
    write(root_one / "dir" / "c.txt", "C")
    write(root_two / "a.txt", "A")
    write(root_two / "dir" / "c.txt", "C")
    write(root_two / "b.txt", "B")
    os.utime(root_two / "a.txt", (1000000, 1000000))
    store_one = FakeStore(tmp_path / "store-one")
    store_two = FakeStore(tmp_path / "store-two")

    first = snapshot_workspace(make_spec(root_one), store_one)
    second = snapshot_workspace(make_spec(root_two), store_two)

    assert first.digest == second.digest
    first_manifest = first.manifest_path
    first_archive = first.archive
    second_manifest = second.manifest_path
    second_archive = second.archive
    assert first_manifest is not None
    assert first_archive is not None
    assert second_manifest is not None
    assert second_archive is not None
    assert first_manifest.read_bytes() == second_manifest.read_bytes()
    assert first_archive.read_bytes() == second_archive.read_bytes()
    assert [entry["path"] for entry in manifest_of(first)["entries"]] == [
        "a.txt",
        "b.txt",
        "dir/c.txt",
    ]
    archive_bytes = first_archive.read_bytes()
    assert archive_bytes[4:8] == b"\x00\x00\x00\x00"

    with tarfile.open(first_archive, "r:gz") as tar:
        infos = tar.getmembers()
    assert [info.name for info in infos] == ["a.txt", "b.txt", "dir/c.txt"]
    for info in infos:
        assert info.mtime == 0
        assert info.uid == 0
        assert info.gid == 0
        assert info.uname == ""
        assert info.gname == ""
        assert info.mode == 0o644
        assert info.isfile()
    assert first_archive.read_bytes() == second_archive.read_bytes()


def test_cache_reuse_skips_reextraction_and_relock(tmp_path):
    root = tmp_path / "repo"
    write(root / "a.txt", "hello")
    store = FakeStore(tmp_path / "store")
    spec = make_spec(root)

    first = snapshot_workspace(spec, store)
    sentinel = first.root / "sentinel"
    sentinel.write_text("keep me", encoding="utf-8")
    second = snapshot_workspace(spec, store)

    assert second.digest == first.digest
    assert second.root == first.root
    assert sentinel.read_text(encoding="utf-8") == "keep me"
    assert len(store.lock_keys) == 1
    assert store.lock_keys[0] == f"source-{first.digest}"


def test_missing_root_raises_provisioning_error(tmp_path):
    store = FakeStore(tmp_path / "store")

    with pytest.raises(ProvisioningError) as exc_info:
        snapshot_workspace(make_spec(tmp_path / "missing"), store)

    error = exc_info.value
    assert error.code == "PYTASK-WORKSPACE-206"
    assert error.phase == "snapshot"
    assert error.remediation
    assert error.details
    assert store.ready_calls == 0


def test_failed_materialization_cleans_up_source(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    write(root / "a.txt", "hello")
    store = FakeStore(tmp_path / "store")

    def fail_extract(*args, **kwargs):
        del args, kwargs
        msg = "disk full"
        raise OSError(msg)

    monkeypatch.setattr(workspace, "extract_workspace_archive", fail_extract)

    with pytest.raises(ProvisioningError) as exc_info:
        snapshot_workspace(make_spec(root), store)

    error = exc_info.value
    assert error.code == "PYTASK-WORKSPACE-205"
    assert error.phase == "snapshot"
    assert error.remediation
    assert "disk full" in (error.details or "")
    assert "Hint:" in str(error)
    assert len(store.removed) == 1
    digest = store.removed[0]
    assert digest not in store.ready
    assert not (store.root / "sources" / digest).exists()


def test_failed_archive_copy_leaves_no_ready_snapshot(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    write(root / "a.txt", "hello")
    store = FakeStore(tmp_path / "store")

    def fail_copy(*args, **kwargs):
        del args, kwargs
        msg = "disk full"
        raise OSError(msg)

    monkeypatch.setattr(workspace.shutil, "copyfile", fail_copy)
    with pytest.raises(ProvisioningError) as exc_info:
        snapshot_workspace(make_spec(root), store)
    assert exc_info.value.code == "PYTASK-WORKSPACE-205"
    assert store.ready == set()
    sources = store.root / "sources"
    assert not sources.exists() or not any(sources.iterdir())


def test_changed_during_read_retries_once_then_errors(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    write(root / "a.txt", "hello")
    store = FakeStore(tmp_path / "store")
    calls: list[str] = []
    real_lstat = os.lstat

    def bumped_stat(path):
        calls.append(Path(path).name)
        current = real_lstat(path)
        return types.SimpleNamespace(
            st_size=current.st_size,
            st_mtime_ns=current.st_mtime_ns + 1,
            st_ctime_ns=current.st_ctime_ns,
        )

    monkeypatch.setattr(workspace, "_post_read_stat", bumped_stat)

    with pytest.raises(ProvisioningError) as exc_info:
        snapshot_workspace(make_spec(root), store)

    error = exc_info.value
    assert error.code == "PYTASK-WORKSPACE-200"
    assert error.phase == "snapshot"
    assert error.remediation
    assert "a.txt" in (error.details or "")
    assert calls == ["a.txt", "a.txt"]
    assert store.ready == set()


def test_changed_during_read_succeeds_on_retry(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    write(root / "a.txt", "hello")
    store = FakeStore(tmp_path / "store")
    real_lstat = os.lstat
    calls = 0

    def change_once(path):
        nonlocal calls
        calls += 1
        current = real_lstat(path)
        if calls == 1:
            return types.SimpleNamespace(
                st_size=current.st_size,
                st_mtime_ns=current.st_mtime_ns + 1,
                st_ctime_ns=current.st_ctime_ns,
            )
        return current

    monkeypatch.setattr(workspace, "_post_read_stat", change_once)

    prepared = snapshot_workspace(make_spec(root), store)

    assert calls == 2
    assert entry_paths(prepared) == ["a.txt"]
    assert (prepared.root / "a.txt").read_text(encoding="utf-8") == "hello"


def test_max_bytes_rejects_oversized_snapshot_and_accepts_exact_limit(tmp_path):
    root = tmp_path / "repo"
    write(root / "a.txt", "12345")
    write(root / "b.txt", "67890")
    store = FakeStore(tmp_path / "store")

    with pytest.raises(ProvisioningError) as exc_info:
        snapshot_workspace(make_spec(root, max_bytes=9), store)

    error = exc_info.value
    assert error.code == "PYTASK-WORKSPACE-201"
    assert error.phase == "snapshot"
    assert error.remediation
    assert error.details
    assert store.ready == set()

    prepared = snapshot_workspace(make_spec(root, max_bytes=10), store)
    assert set(entry_paths(prepared)) == {"a.txt", "b.txt"}


def test_max_bytes_zero_accepts_empty_file(tmp_path):
    root = tmp_path / "repo"
    write(root / "empty.txt", "")
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(make_spec(root, max_bytes=0), store)

    assert entry_paths(prepared) == ["empty.txt"]


@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX symlinks")
@pytest.mark.parametrize("target_kind", ["relative", "absolute"])
def test_symlink_escaping_root_is_rejected(tmp_path, target_kind):
    outside = write(tmp_path / "outside.txt", "outside")
    root = tmp_path / "repo"
    root.mkdir()
    target = "../outside.txt" if target_kind == "relative" else str(outside)
    (root / "escape").symlink_to(target)
    store = FakeStore(tmp_path / "store")

    with pytest.raises(ProvisioningError) as exc_info:
        snapshot_workspace(make_spec(root), store)

    error = exc_info.value
    assert error.code == "PYTASK-WORKSPACE-203"
    assert error.phase == "snapshot"
    assert error.remediation
    assert "escape" in (error.details or "")
    assert store.ready == set()


@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX symlinks")
def test_safe_relative_symlinks_are_snapshotted_and_extracted(tmp_path):
    root = tmp_path / "repo"
    write(root / "dir" / "target.txt", "hello")
    write(root / "real" / "a.txt", "a")
    (root / "link.txt").symlink_to("dir/target.txt")
    (root / "alias").symlink_to("real")
    store = FakeStore(tmp_path / "store")

    prepared = snapshot_workspace(make_spec(root), store)

    entries = {entry["path"]: entry for entry in manifest_of(prepared)["entries"]}
    assert "alias/a.txt" not in entries
    assert "real/a.txt" in entries
    link_entry = entries["link.txt"]
    assert link_entry["type"] == "symlink"
    assert link_entry["target"] == "dir/target.txt"
    assert link_entry["size"] == len(b"dir/target.txt")
    assert link_entry["sha256"] == hashlib.sha256(b"dir/target.txt").hexdigest()
    assert link_entry["executable"] is False
    assert entries["alias"]["type"] == "symlink"
    assert entries["alias"]["target"] == "real"

    tree = prepared.root
    assert (tree / "link.txt").is_symlink()
    assert str((tree / "link.txt").readlink()) == "dir/target.txt"
    assert (tree / "link.txt").read_text(encoding="utf-8") == "hello"
    assert (tree / "alias").is_symlink()
    assert str((tree / "alias").readlink()) == "real"
    assert (tree / "real" / "a.txt").read_text(encoding="utf-8") == "a"

    with tarfile.open(prepared.archive, "r:gz") as tar:
        link_info = tar.getmember("link.txt")
    assert link_info.issym()
    assert link_info.linkname == "dir/target.txt"


@pytest.mark.skipif(
    sys.platform == "win32" or not hasattr(os, "mkfifo"),
    reason="needs POSIX FIFO support",
)
def test_special_file_is_rejected(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    getattr(os, "mkfifo")(root / "pipe")  # noqa: B009
    store = FakeStore(tmp_path / "store")

    with pytest.raises(ProvisioningError) as exc_info:
        snapshot_workspace(make_spec(root), store)

    error = exc_info.value
    assert error.code == "PYTASK-WORKSPACE-202"
    assert error.phase == "snapshot"
    assert error.remediation
    assert "pipe" in (error.details or "")


@pytest.mark.parametrize("collision_kind", ["file", "directory"])
def test_case_fold_collision_is_rejected(tmp_path, collision_kind):
    root = make_case_sensitive_workspace(tmp_path)
    if collision_kind == "file":
        write(root / "A.txt", "upper")
        write(root / "a.txt", "lower")
    else:
        write(root / "Dir" / "a.txt", "upper")
        write(root / "dir" / "b.txt", "lower")
    store = FakeStore(tmp_path / "store")

    with pytest.raises(ProvisioningError) as exc_info:
        snapshot_workspace(make_spec(root), store)

    error = exc_info.value
    assert error.code == "PYTASK-WORKSPACE-204"
    assert error.phase == "snapshot"
    assert error.remediation
    assert error.details


@pytest.mark.parametrize(
    ("member_name", "member_type", "linkname"),
    [
        ("../escape.txt", tarfile.REGTYPE, ""),
        ("a/../../escape.txt", tarfile.REGTYPE, ""),
        ("/absolute.txt", tarfile.REGTYPE, ""),
        ("..\\escape.txt", tarfile.REGTYPE, ""),
        ("pipe", tarfile.FIFOTYPE, ""),
        ("link", tarfile.SYMTYPE, "../outside"),
        ("link-abs", tarfile.SYMTYPE, "/etc/passwd"),
        ("hard", tarfile.LNKTYPE, "target"),
    ],
)
def test_safe_extraction_rejects_malicious_entries(
    tmp_path,
    member_name,
    member_type,
    linkname,
):
    info = tarfile.TarInfo(member_name)
    info.type = member_type
    if linkname:
        info.linkname = linkname
    data = b"evil" if member_type == tarfile.REGTYPE else None
    archive = write_archive(tmp_path / "bad.tar.gz", [(info, data)])
    destination = tmp_path / "dest"

    with pytest.raises(ProvisioningError) as exc_info:
        workspace.extract_workspace_archive(archive, destination)

    error = exc_info.value
    assert error.code == "PYTASK-WORKSPACE-205"
    assert error.phase == "snapshot"
    assert error.remediation
    assert error.details
    assert not (tmp_path / "escape.txt").exists()
    assert not (tmp_path / "outside").exists()
    assert not (tmp_path / "dest" / "escape.txt").exists()
    assert not (destination / "pipe").exists()
    assert not (destination / "link").exists()
