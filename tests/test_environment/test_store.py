from __future__ import annotations

import json
import os
import shutil
import socket
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from pytask_parallel.environments import store as store_module
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.management import clean_store
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.validation import resolve_store_path


def test_ensure_creates_private_layout(tmp_path):
    root = tmp_path / "store"
    store = LocalDirectoryStore(root)

    assert store.root == root
    store.ensure()
    store.ensure()

    assert root.is_dir()
    for name in ("envs", "sources", "locks", "logs", "tmp"):
        assert (root / name).is_dir()
    if os.name == "posix":
        for path in (
            root,
            *(root / name for name in ("envs", "sources", "locks", "logs", "tmp")),
        ):
            assert stat.S_IMODE(path.stat().st_mode) == 0o700


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission semantics")
def test_ensure_rejects_world_writable_root(tmp_path):
    root = tmp_path / "store"
    root.mkdir()
    root.chmod(0o777)
    store = LocalDirectoryStore(root)

    with pytest.raises(ProvisioningError) as excinfo:
        store.ensure()

    assert excinfo.value.code == "PYTASK-STORE-300"
    assert excinfo.value.phase == "store"
    assert excinfo.value.log_path is None
    assert "world-writable" in str(excinfo.value)


def test_env_metadata_roundtrip_is_atomic(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "abc123"
    metadata = {
        "schema": 1,
        "provider": "uv",
        "root": "env-root",
        "nested": {"a": [1, 2]},
        "unicode": "ä",
    }

    store.write_env_metadata(key, metadata)

    env_dir = store.env_dir(key)
    assert (env_dir / "metadata.json").is_file()
    assert store.read_env_metadata(key) == metadata
    assert sorted(path.name for path in env_dir.iterdir()) == ["metadata.json"]

    store.write_env_metadata(key, {"provider": "pixi"})
    assert store.read_env_metadata(key) == {"provider": "pixi"}
    assert sorted(path.name for path in env_dir.iterdir()) == ["metadata.json"]


def test_write_env_metadata_preserves_old_file_on_replace_failure(
    tmp_path, monkeypatch
):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "abc123"
    store.write_env_metadata(key, {"version": 1})
    env_dir = store.env_dir(key)

    def fail_replace(_src, _dst):
        msg = "simulated replace failure"
        raise OSError(msg)

    monkeypatch.setattr("pytask_parallel.environments.store.os.replace", fail_replace)

    with pytest.raises(OSError, match="simulated replace failure"):
        store.write_env_metadata(key, {"version": 2})

    assert store.read_env_metadata(key) == {"version": 1}
    assert sorted(path.name for path in env_dir.iterdir()) == ["metadata.json"]


def test_read_env_metadata_missing(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()

    with pytest.raises(ProvisioningError) as excinfo:
        store.read_env_metadata("missing")

    assert excinfo.value.code == "PYTASK-ENV-150"
    assert excinfo.value.phase == "verify"
    assert excinfo.value.log_path is None
    assert "Missing environment metadata" in str(excinfo.value)


@pytest.mark.parametrize("content", ["{not json", "[1, 2]", "null", '"text"'])
def test_read_env_metadata_rejects_invalid_json(tmp_path, content):
    store = LocalDirectoryStore(tmp_path / "store")
    env_dir = store.env_dir("broken")
    env_dir.mkdir(parents=True)
    (env_dir / "metadata.json").write_text(content, encoding="utf-8")

    with pytest.raises(ProvisioningError) as excinfo:
        store.read_env_metadata("broken")

    assert excinfo.value.code == "PYTASK-ENV-150"
    assert excinfo.value.phase == "verify"
    assert excinfo.value.log_path is None


def test_read_env_metadata_rejects_undecodable_file(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    env_dir = store.env_dir("binary")
    env_dir.mkdir(parents=True)
    (env_dir / "metadata.json").write_bytes(b"\xff\xfe\x00")

    with pytest.raises(ProvisioningError) as excinfo:
        store.read_env_metadata("binary")

    assert excinfo.value.code == "PYTASK-ENV-150"
    assert excinfo.value.phase == "verify"


def test_env_ready_requires_complete_marker(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    key = "abc"
    env_dir = store.env_dir(key)

    assert not store.env_ready(key)
    store.write_env_metadata(key, {"provider": "uv"})
    assert not store.env_ready(key)
    assert not (env_dir / "complete").exists()

    store.mark_env_ready(key)

    assert store.env_ready(key)
    marker = env_dir / "complete"
    assert marker.is_file()
    assert json.loads(marker.read_text(encoding="utf-8")) == {
        "key": key,
        "schema": 1,
    }

    marker.unlink()
    assert not store.env_ready(key)


def test_remove_env_retains_log_and_handles_read_only_files(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    key = "abc"
    log_path = store.env_log(key)
    assert log_path == store.root / "logs" / f"{key}.log"
    store.ensure()
    log_path.write_text("prepare failed\n", encoding="utf-8")

    store.write_env_metadata(key, {"provider": "uv"})
    store.mark_env_ready(key)
    env_dir = store.env_dir(key)
    read_only_file = env_dir / "bin" / "tool"
    read_only_file.parent.mkdir(parents=True)
    read_only_file.write_text("content", encoding="utf-8")
    read_only_file.chmod(stat.S_IREAD)

    store.remove_env(key)

    assert not env_dir.exists()
    assert not store.env_ready(key)
    assert log_path.read_text(encoding="utf-8") == "prepare failed\n"

    store.remove_env(key)


def test_source_lifecycle(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    digest = "a" * 64
    source_dir = store.source_dir(digest)

    assert source_dir == store.root / "sources" / digest
    assert not source_dir.exists()
    assert not store.source_ready(digest)
    assert not source_dir.exists()

    store.mark_source_ready(digest)

    assert source_dir.is_dir()
    assert (source_dir / "complete").is_file()
    assert store.source_ready(digest)
    marker = json.loads((source_dir / "complete").read_text(encoding="utf-8"))
    assert marker["digest"] == digest

    (source_dir / "payload.txt").write_text("data", encoding="utf-8")
    store.remove_source(digest)

    assert not source_dir.exists()
    assert not store.source_ready(digest)
    store.remove_source(digest)


BAD_NAMES = [
    "",
    ".",
    "..",
    "../escape",
    "a/b",
    "a\\b",
    "a b",
    "a!b",
    "key\n",
    "ä",
]


@pytest.mark.parametrize("bad", BAD_NAMES)
@pytest.mark.parametrize(
    "method",
    [
        "env_dir",
        "env_ready",
        "read_env_metadata",
        "write_env_metadata",
        "mark_env_ready",
        "remove_env",
        "env_log",
        "source_dir",
        "source_ready",
        "mark_source_ready",
        "remove_source",
        "lock",
    ],
)
def test_invalid_names_rejected(tmp_path, bad, method):
    store = LocalDirectoryStore(tmp_path / "store")
    method_obj = getattr(store, method)

    if method == "lock":

        def invoke():
            with method_obj(bad, timeout=0.01):
                pass
    elif method == "write_env_metadata":

        def invoke():
            method_obj(bad, {"provider": "uv"})
    else:

        def invoke():
            method_obj(bad)

    with pytest.raises(ProvisioningError) as excinfo:
        invoke()

    assert excinfo.value.code == "PYTASK-STORE-302"
    assert excinfo.value.phase == "store"
    assert excinfo.value.log_path is None
    assert not (tmp_path / "escape").exists()


def test_allowed_key_characters_are_accepted(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    key = "A-z_0.9-abc"

    assert store.env_dir(key) == store.root / "envs" / key
    assert store.env_log(key) == store.root / "logs" / f"{key}.log"
    assert store.source_dir(key) == store.root / "sources" / key


def test_lock_excludes_threads_and_times_out(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    acquired = threading.Event()
    release = threading.Event()
    errors = []

    def holder():
        try:
            with store.lock("shared", timeout=2.0):
                acquired.set()
                release.wait(timeout=5.0)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    thread = threading.Thread(target=holder)
    thread.start()
    try:
        assert acquired.wait(timeout=2.0)
        lock_dir = store.root / "locks" / "shared.lock"
        assert lock_dir.is_dir()
        owner_path = lock_dir / "owner.json"
        assert owner_path.is_file()
        owner = json.loads(owner_path.read_text(encoding="utf-8"))
        assert owner["pid"] == os.getpid()
        assert owner["host"] == socket.gethostname()
        assert "created" in owner

        with (
            pytest.raises(ProvisioningError) as excinfo,
            store.lock("shared", timeout=0.15),
        ):
            pass

        assert excinfo.value.code == "PYTASK-STORE-301"
        assert excinfo.value.phase == "store"
        assert excinfo.value.log_path is None
        assert str(lock_dir) in str(excinfo.value)
        assert excinfo.value.remediation
    finally:
        release.set()
        thread.join(timeout=2.0)

    assert not thread.is_alive()
    assert not errors
    lock_dir = store.root / "locks" / "shared.lock"
    assert not lock_dir.exists()

    with store.lock("shared", timeout=0.5):
        assert lock_dir.is_dir()
    assert not lock_dir.exists()


def test_lock_waits_for_release_and_allows_other_keys(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    first_acquired = threading.Event()
    release = threading.Event()
    second_acquired = threading.Event()
    errors = []

    def first():
        try:
            with store.lock("key", timeout=2.0):
                first_acquired.set()
                release.wait(timeout=2.0)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    def second():
        try:
            with store.lock("key", timeout=2.0):
                second_acquired.set()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    first_thread = threading.Thread(target=first)
    second_thread = threading.Thread(target=second)
    first_thread.start()
    try:
        assert first_acquired.wait(timeout=2.0)
        with store.lock("other", timeout=0.5):
            pass
        second_thread.start()
        assert not second_acquired.wait(timeout=0.1)
    finally:
        release.set()
        first_thread.join(timeout=2.0)
        second_thread.join(timeout=2.0)

    assert not errors
    assert second_acquired.is_set()
    assert not (store.root / "locks" / "key.lock").exists()


def test_lock_times_out_against_active_disk_owner(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "external"
    lock_dir = store.root / "locks" / f"{key}.lock"
    lock_dir.mkdir()
    owner = {
        "pid": os.getpid(),
        "host": socket.gethostname(),
        "created": time.time() - 3600,
    }
    owner_path = lock_dir / "owner.json"
    owner_path.write_text(json.dumps(owner), encoding="utf-8")
    heartbeat = lock_dir / "heartbeat"
    heartbeat.write_text(f"{time.time():.6f}\n", encoding="utf-8")

    started = time.monotonic()
    with (
        pytest.raises(ProvisioningError) as excinfo,
        store.lock(key, timeout=0.15),
    ):
        pass
    elapsed = time.monotonic() - started

    assert excinfo.value.code == "PYTASK-STORE-301"
    assert elapsed < 1.0
    assert lock_dir.is_dir()
    assert json.loads(owner_path.read_text(encoding="utf-8")) == owner


@pytest.mark.parametrize(
    "owner",
    [
        {
            "pid": 999_999_999,
            "host": socket.gethostname(),
            "created": time.time(),
        },
    ],
    ids=["dead-pid"],
)
def test_lock_takes_over_stale_owner(tmp_path, owner):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "stale"
    lock_dir = store.root / "locks" / f"{key}.lock"
    lock_dir.mkdir()
    (lock_dir / "owner.json").write_text(json.dumps(owner), encoding="utf-8")

    with store.lock(key, timeout=0.5):
        new_owner = json.loads((lock_dir / "owner.json").read_text(encoding="utf-8"))
        assert new_owner["pid"] == os.getpid()
        assert new_owner["host"] == socket.gethostname()

    assert not lock_dir.exists()


def test_lock_takes_over_old_ownerless_lock_dir(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "orphan"
    lock_dir = store.root / "locks" / f"{key}.lock"
    lock_dir.mkdir()
    old_timestamp = time.time() - 3600
    os.utime(lock_dir, (old_timestamp, old_timestamp))

    with store.lock(key, timeout=0.5):
        assert lock_dir.is_dir()

    assert not lock_dir.exists()


def test_lock_released_after_exception(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    lock_dir = store.root / "locks" / "boom.lock"

    def raise_inside_lock():
        with store.lock("boom", timeout=0.5):
            assert lock_dir.is_dir()
            msg = "boom"
            raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="boom"):
        raise_inside_lock()

    assert not lock_dir.exists()
    with store.lock("boom", timeout=0.5):
        assert lock_dir.is_dir()
    assert not lock_dir.exists()


def test_lock_blocks_another_process(tmp_path):
    root = tmp_path / "store"
    store = LocalDirectoryStore(root)
    store.ensure()
    ready = tmp_path / "ready"
    release = tmp_path / "release"
    script = "\n".join(
        [
            "import time",
            "from pathlib import Path",
            "from pytask_parallel.environments.store import LocalDirectoryStore",
            f"store = LocalDirectoryStore(Path({str(root)!r}))",
            "with store.lock('cross', timeout=10.0):",
            f"    Path({str(ready)!r}).write_text('ready', encoding='utf-8')",
            "    deadline = time.monotonic() + 30.0",
            (
                f"    while not Path({str(release)!r}).exists() "
                "and time.monotonic() < deadline:"
            ),
            "        time.sleep(0.02)",
        ]
    )
    process = subprocess.Popen(  # noqa: S603
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 15.0
        while not ready.exists():
            if process.poll() is not None:
                stdout, stderr = process.communicate()
                pytest.fail(f"subprocess exited early: {stdout}\n{stderr}")
            if time.monotonic() > deadline:
                pytest.fail("subprocess did not acquire the lock in time")
            time.sleep(0.02)

        with (
            pytest.raises(ProvisioningError) as excinfo,
            store.lock("cross", timeout=0.2),
        ):
            pass

        assert excinfo.value.code == "PYTASK-STORE-301"
        lock_dir = root / "locks" / "cross.lock"
        assert lock_dir.is_dir()

        release.write_text("go", encoding="utf-8")
        stdout, stderr = process.communicate(timeout=15.0)
        assert process.returncode == 0, f"{stdout}\n{stderr}"
        assert not lock_dir.exists()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5.0)


def test_remote_owner_with_fresh_heartbeat_is_not_reaped(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "remote-live"
    lock_dir = store.root / "locks" / f"{key}.lock"
    lock_dir.mkdir()
    owner = {
        "pid": 424242,
        "host": "another-host",
        "created": time.time() - 3600,
        "token": "live",
    }
    owner_path = lock_dir / "owner.json"
    owner_path.write_text(json.dumps(owner), encoding="utf-8")
    heartbeat = lock_dir / "heartbeat"
    heartbeat.write_text(f"{time.time():.6f}\n", encoding="utf-8")
    recent = time.time() - 2.0
    os.utime(heartbeat, (recent, recent))

    with pytest.raises(ProvisioningError) as excinfo, store.lock(key, timeout=0.15):
        pass
    assert excinfo.value.code == "PYTASK-STORE-301"
    assert lock_dir.is_dir()
    assert json.loads(owner_path.read_text(encoding="utf-8")) == owner

    old = time.time() - 3600
    os.utime(heartbeat, (old, old))
    with store.lock(key, timeout=1.0):
        assert lock_dir.is_dir()
        new_owner = json.loads(owner_path.read_text(encoding="utf-8"))
        assert new_owner["host"] == socket.gethostname()
    assert not lock_dir.exists()


def test_remote_owner_without_heartbeat_waits_for_heartbeat_grace(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "legacy-remote"
    lock_dir = store.root / "locks" / f"{key}.lock"
    lock_dir.mkdir()
    owner = {
        "pid": 424242,
        "host": "another-host",
        "created": time.time() - 2.0,
        "token": "legacy",
    }
    owner_path = lock_dir / "owner.json"
    owner_path.write_text(json.dumps(owner), encoding="utf-8")

    with pytest.raises(ProvisioningError), store.lock(key, timeout=0.15):
        pass
    assert lock_dir.is_dir()
    assert json.loads(owner_path.read_text(encoding="utf-8")) == owner


def test_lock_writes_initial_heartbeat_before_yielding(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    with store.lock("heartbeat-initial", timeout=0.1):
        heartbeat = store.root / "locks" / "heartbeat-initial.lock" / "heartbeat"
        assert heartbeat.is_file()
        assert float(heartbeat.read_text(encoding="utf-8").strip()) > 0


def test_fresh_ownerless_lock_waits_for_short_grace(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "ownerless-live"
    lock_dir = store.root / "locks" / f"{key}.lock"
    lock_dir.mkdir()
    with pytest.raises(ProvisioningError), store.lock(key, timeout=0.15):
        pass
    assert lock_dir.is_dir()


def test_reap_stale_lease_serializes_refresh(tmp_path, monkeypatch):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    lease = store.acquire_lease(kind="job", heartbeat=False, ttl=1.0)
    try:
        data = json.loads(lease.path.read_text(encoding="utf-8"))
        data.update(
            host="elsewhere.invalid",
            pid=999_999_999,
            created=1000.0,
            updated=1000.0,
            ttl=1.0,
        )
        lease.path.write_text(json.dumps(data), encoding="utf-8")
        os.utime(lease.path, (1000.0, 1000.0))
        refresh_started = threading.Event()
        refresh_done = threading.Event()
        original_rename = Path.rename
        threads: list[threading.Thread] = []

        def refresh() -> None:
            refresh_started.set()
            lease.refresh(now=2000.0)
            refresh_done.set()

        def blocking_rename(self, target):
            if self == lease.path:
                thread = threading.Thread(target=refresh)
                threads.append(thread)
                thread.start()
                assert refresh_started.wait(2.0)
                assert not refresh_done.wait(0.2)
            return original_rename(self, target)

        monkeypatch.setattr(Path, "rename", blocking_rename)

        reaped = store.reap_stale_leases(now=2000.0)
        assert len(threads) == 1
        threads[0].join(timeout=5.0)
        thread = threads[0]
        assert not thread.is_alive()
        assert reaped == [lease.token]
        assert refresh_done.is_set()
        assert json.loads(lease.path.read_text(encoding="utf-8"))["updated"] == 2000.0
    finally:
        lease.release()


def _make_junction(link: Path, target: Path) -> None:
    cmd = shutil.which("cmd.exe") or shutil.which("cmd")
    if cmd is None:
        pytest.skip("cmd.exe is unavailable for creating a Windows junction")
    result = subprocess.run(  # noqa: S603
        [cmd, "/c", "mklink", "/J", str(link), str(target)],
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if result.returncode != 0:
        pytest.skip(f"cannot create Windows junction: {result.stderr.strip()}")


@pytest.mark.skipif(os.name != "nt", reason="requires Windows junctions")
def test_windows_junction_store_entries_are_rejected_and_preserved(tmp_path):
    target = tmp_path / "target"
    target.mkdir()
    sentinel = target / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    root_link = tmp_path / "store-link"
    _make_junction(root_link, target)
    with pytest.raises(ProvisioningError) as root_error:
        LocalDirectoryStore(root_link).ensure()
    assert root_error.value.code == "PYTASK-STORE-300"

    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    env_target = tmp_path / "env-target"
    env_target.mkdir()
    env_sentinel = env_target / "keep.txt"
    env_sentinel.write_text("keep", encoding="utf-8")
    env_link = store.envs_dir / "linked"
    _make_junction(env_link, env_target)
    with pytest.raises(ProvisioningError) as env_error:
        store.env_dir("linked")
    assert env_error.value.code == "PYTASK-STORE-306"
    with pytest.raises(ProvisioningError):
        store.remove_env("linked")
    assert env_sentinel.exists()
    assert sentinel.exists()

    layout_store = LocalDirectoryStore(tmp_path / "layout-store")
    layout_store.ensure()
    layout_target = tmp_path / "layout-target"
    layout_target.mkdir()
    layout_sentinel = layout_target / "keep.txt"
    layout_sentinel.write_text("keep", encoding="utf-8")
    layout_store.envs_dir.rmdir()
    _make_junction(layout_store.envs_dir, layout_target)
    with pytest.raises(ProvisioningError) as layout_error:
        layout_store.ensure()
    assert layout_error.value.code == "PYTASK-STORE-300"
    with pytest.raises(ProvisioningError):
        clean_store(layout_store, dry_run=True)
    assert layout_sentinel.exists()


def test_lease_operations_preserve_record_ownership(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    lease = store.acquire_lease(kind="job", heartbeat=False, ttl=1.0)
    lease_path = lease.path
    data = json.loads(lease_path.read_text(encoding="utf-8"))
    assert data["token"] == lease.token
    data["token"] = "foreign-token"  # noqa: S105
    lease_path.write_text(json.dumps(data), encoding="utf-8")
    try:
        with pytest.raises(ProvisioningError) as exc_info:
            lease.refresh()
        assert exc_info.value.code == "PYTASK-STORE-304"
        with pytest.raises(ProvisioningError) as exc_info:
            lease.add_environment("env-key")
        assert exc_info.value.code == "PYTASK-STORE-304"
        lease.release()
        assert lease_path.exists()
        store.remove_lease(lease.token)
        assert lease_path.exists()
    finally:
        lease_path.unlink(missing_ok=True)


def test_store_rejects_symlinked_layout_directory(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    outside = tmp_path / "outside"
    outside.mkdir()
    sentinel = outside / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    envs_dir = store.root / "envs"
    envs_dir.rmdir()
    try:
        envs_dir.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks are not available")
    with pytest.raises(ProvisioningError) as exc_info:
        store.ensure()
    assert exc_info.value.code == "PYTASK-STORE-300"
    with pytest.raises(ProvisioningError):
        clean_store(store, dry_run=True)
    assert sentinel.exists()


def test_remove_env_propagates_removal_failure(tmp_path, monkeypatch):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    store.write_env_metadata("abc", {"provider": "uv"})
    env_dir = store.env_dir("abc")
    locked = env_dir / "locked.txt"
    locked.write_text("content", encoding="utf-8")
    original_unlink = Path.unlink

    def failing_unlink(self, *args, **kwargs):
        if self == locked:
            msg = "locked"
            raise PermissionError(msg)
        return original_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", failing_unlink)
    with pytest.raises(OSError, match="Could not remove"):
        store.remove_env("abc")
    assert env_dir.exists()


def test_clean_reports_removal_failure_without_claiming_bytes(tmp_path, monkeypatch):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    store.write_env_metadata("key", {"provider": "uv"})
    store.mark_env_ready("key")
    env_dir = store.env_dir("key")
    locked = env_dir / "locked.txt"
    locked.write_text("payload", encoding="utf-8")
    original_unlink = Path.unlink

    def failing_unlink(self, *args, **kwargs):
        if self == locked:
            msg = "locked"
            raise PermissionError(msg)
        return original_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", failing_unlink)
    report = clean_store(store, all=True, recent_grace=0)
    assert report.errors
    assert not any(entry.kind == "environment" for entry in report.removed)
    assert any(
        entry.kind == "environment" and entry.reason == "removal failed"
        for entry in report.skipped
    )
    assert report.freed_bytes == 0
    assert report.remaining_bytes > 0
    assert env_dir.exists()


def test_ensure_recreates_private_cache_layout_after_removal(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    shutil.rmtree(store.root / "cache")
    shutil.rmtree(store.root / "pixi-home")
    store.ensure()
    for relative in (
        "cache",
        "cache/uv",
        "cache/pixi",
        "pixi-home",
        "apptainer-cache",
    ):
        path = store.root / relative
        assert path.is_dir()
        if os.name == "posix":
            assert stat.S_IMODE(path.stat().st_mode) == 0o700


def test_complete_markers_validate_schema_and_key(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    key = "envkey"
    digest = "a" * 64
    store.mark_env_ready(key)
    store.mark_source_ready(digest)
    env_marker = store.env_dir(key) / "complete"
    source_marker = store.source_dir(digest) / "complete"
    env_marker.write_text(json.dumps({"key": key, "schema": 2}), encoding="utf-8")
    source_marker.write_text(
        json.dumps({"digest": digest, "schema": 2}), encoding="utf-8"
    )
    assert not store.env_ready(key)
    assert not store.source_ready(digest)


def test_metadata_rejects_unsupported_schema_version(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    store.write_env_metadata("key", {"provider": "uv", "schema_version": 99})
    assert isinstance(store.root, Path)
    with pytest.raises(ProvisioningError) as excinfo:
        store.read_env_metadata("key")
    assert excinfo.value.code == "PYTASK-ENV-150"
    assert "schema version" in str(excinfo.value)


def test_remote_lease_uses_filesystem_mtime_for_clock_skew(tmp_path):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    lease = store.acquire_lease(kind="job", heartbeat=False, ttl=60.0)
    try:
        now = time.time()
        data = json.loads(lease.path.read_text(encoding="utf-8"))
        data.update(host="remote.invalid", updated=now + 10_000.0)
        lease.path.write_text(json.dumps(data), encoding="utf-8")
        os.utime(lease.path, (now - 120.0, now - 120.0))
        info = next(
            item for item in store.list_leases(now=now) if item.token == lease.token
        )
        assert info.stale

        data.update(updated=1.0)
        lease.path.write_text(json.dumps(data), encoding="utf-8")
        os.utime(lease.path, (now, now))
        info = next(
            item for item in store.list_leases(now=now) if item.token == lease.token
        )
        assert not info.stale
    finally:
        lease.release()


def test_missing_start_token_falls_back_to_heartbeat_and_ttl(tmp_path, monkeypatch):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    lease = store.acquire_lease(kind="job", heartbeat=False, ttl=1.0)
    try:
        now = time.time()
        data = json.loads(lease.path.read_text(encoding="utf-8"))
        data.update(
            pid=os.getpid(),
            host=socket.gethostname(),
            updated=1000.0,
            pid_start=None,
        )
        lease.path.write_text(json.dumps(data), encoding="utf-8")
        monkeypatch.setattr(store_module, "_process_start_token", lambda *_args: None)
        info = next(
            item for item in store.list_leases(now=2000.0) if item.token == lease.token
        )
        assert info.stale
        data["updated"] = 2000.0
        lease.path.write_text(json.dumps(data), encoding="utf-8")
        info = next(
            item for item in store.list_leases(now=2000.0) if item.token == lease.token
        )
        assert not info.stale

        key = "no-token-lock"
        lock_dir = store.lock_path(key)
        lock_dir.mkdir()
        (lock_dir / "owner.json").write_text(
            json.dumps(
                {
                    "pid": os.getpid(),
                    "host": socket.gethostname(),
                    "created": 1.0,
                    "token": "live",
                }
            ),
            encoding="utf-8",
        )
        heartbeat = lock_dir / "heartbeat"
        heartbeat.write_text(f"{now:.6f}\n", encoding="utf-8")
        os.utime(heartbeat, (now, now))
        assert store.lock_is_active(key, now=now)
        old = now - 100.0
        os.utime(heartbeat, (old, old))
        assert not store.lock_is_active(key, now=now)
    finally:
        lease.release()


def test_reap_stale_leases_and_lock_tombstones_only_report_removed(
    tmp_path, monkeypatch
):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    lease = store.acquire_lease(kind="job", heartbeat=False, ttl=1.0)
    data = json.loads(lease.path.read_text(encoding="utf-8"))
    data.update(pid=999_999_999, host=socket.gethostname(), updated=1.0)
    lease.path.write_text(json.dumps(data), encoding="utf-8")
    original_unlink = Path.unlink

    def failing_unlink(self, *args, **kwargs):
        if ".json.stale-" in self.name:
            msg = "denied"
            raise PermissionError(msg)
        return original_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", failing_unlink)
    assert store.reap_stale_leases(now=1000.0) == []
    tombstones = store.lease_tombstones()
    assert tombstones
    monkeypatch.undo()

    released = store.root / "locks" / ".old.lock.released-1"
    released.mkdir()
    (released / "owner.json").write_text("{}", encoding="utf-8")
    stale = store.root / "locks" / ".other.lock.stale-2"
    stale.mkdir()
    assert {path.name for path in store.lock_tombstones()} == {
        released.name,
        stale.name,
    }

    stale_lock = store.lock_path("dead")
    stale_lock.mkdir()
    (stale_lock / "owner.json").write_text(
        json.dumps(
            {
                "pid": 999_999_999,
                "host": socket.gethostname(),
                "created": 1.0,
            }
        ),
        encoding="utf-8",
    )
    original_rmdir = Path.rmdir

    def failing_rmdir(self, *args, **kwargs):
        if ".lock.stale-" in self.name or ".lock.released-" in self.name:
            msg = "denied"
            raise PermissionError(msg)
        return original_rmdir(self, *args, **kwargs)

    monkeypatch.setattr(Path, "rmdir", failing_rmdir)
    assert "dead" not in store.reap_stale_locks(now=1000.0)
    assert any("dead.lock.stale-" in path.name for path in store.lock_tombstones())
    monkeypatch.undo()
    assert store.reap_stale_locks(now=1000.0) == []
    assert store.lock_tombstones() == []
    assert store.remove_lease_tombstones()
    assert store.lease_tombstones() == []


@pytest.mark.skipif(os.name != "nt", reason="requires Windows junctions")
def test_windows_junction_store_path_component_is_rejected(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    target = tmp_path / "target"
    target.mkdir()
    _make_junction(project / "linked", target)
    with pytest.raises(ValueError, match="must not contain symlinks"):
        resolve_store_path("linked/store", project)


@pytest.mark.parametrize(
    "relative",
    ["cache", "cache/uv", "cache/pixi", "pixi-home", "apptainer-cache"],
)
def test_store_rejects_symlinked_cache_layout_paths(tmp_path, relative):
    store = LocalDirectoryStore(tmp_path / "store")
    store.ensure()
    outside = tmp_path / "outside"
    outside.mkdir()
    sentinel = outside / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    link = store.root / relative
    if link.exists():
        shutil.rmtree(link)
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks are not available")
    with pytest.raises(ProvisioningError) as exc_info:
        store.ensure()
    assert exc_info.value.code == "PYTASK-STORE-300"
    with pytest.raises(ProvisioningError):
        clean_store(store, dry_run=True)
    assert sentinel.exists()
