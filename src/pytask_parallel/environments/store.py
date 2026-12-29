"""Local filesystem store for provisioned environments and source snapshots."""

from __future__ import annotations

import json
import os
import shutil
import socket
import stat
import sys
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.errors import ProvisioningError

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Generator
    from collections.abc import Mapping

_COMPLETE_MARKER = "complete"
_METADATA_FILE = "metadata.json"
_OWNER_FILE = "owner.json"
_HEARTBEAT_FILE = "heartbeat"
_POLL_INTERVAL = 0.05
_LOCK_STALE_GRACE = 1.0
_OWNERLESS_LOCK_GRACE = 5.0
_MAX_HEARTBEAT_INTERVAL = 5.0
_HEARTBEAT_STALE_GRACE = 15.0
_ALLOWED_NAME_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
)

_THREAD_LOCKS: dict[str, threading.Lock] = {}
_THREAD_LOCKS_GUARD = threading.Lock()


def _validate_name(value: str, *, kind: str) -> str:
    """Validate a single path component used as a key or digest."""
    if (
        not isinstance(value, str)
        or not value
        or value in {".", ".."}
        or any(char not in _ALLOWED_NAME_CHARS for char in value)
    ):
        msg = "PYTASK-STORE-302"
        raise ProvisioningError(
            msg,
            (
                f"Invalid {kind} {value!r}: expected only letters, digits, "
                "'.', '_' or '-'."
            ),
            phase="store",
            remediation=(
                "Use a single safe path component without path separators or '..'."
            ),
        )
    return value


def _ensure_private_dir(path: Path) -> None:
    """Create a directory with private permissions where supported."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        info = None
    except OSError as exc:
        msg = "PYTASK-STORE-300"
        raise ProvisioningError(
            msg,
            f"Cannot inspect store directory {path}: {exc}",
            phase="store",
            remediation="Check that the store path is accessible.",
        ) from exc
    if info is not None:
        if stat.S_ISLNK(info.st_mode):
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store path {path} is a symlink.",
                phase="store",
                remediation="Use a real directory, not a symlink, for the store.",
            )
        if not stat.S_ISDIR(info.st_mode):
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store path {path} is not a directory.",
                phase="store",
                remediation="Choose a directory path for the environment store.",
            )
    try:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as exc:
        msg = "PYTASK-STORE-300"
        raise ProvisioningError(
            msg,
            f"Cannot create store directory {path}: {exc}",
            phase="store",
            remediation="Check that the store path is a writable directory.",
        ) from exc
    if os.name == "posix":
        try:
            path.chmod(0o700)
        except OSError as exc:
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Cannot set private permissions on store directory {path}: {exc}",
                phase="store",
                remediation="Ensure you own the store directory and can chmod it.",
            ) from exc


def _handle_remove_error(func: Callable[[str], Any], path: str, _exc: object) -> None:
    """Make read-only paths writable before retrying a failed removal."""
    try:
        Path(path).chmod(stat.S_IWRITE | stat.S_IREAD | stat.S_IEXEC)
    except OSError:
        return
    with suppress(OSError):
        func(path)


def _remove_tree(path: Path) -> None:
    """Remove a directory tree, handling read-only files on Windows."""
    try:
        if sys.version_info >= (3, 12):
            shutil.rmtree(path, onexc=_handle_remove_error)
        else:
            shutil.rmtree(path, onerror=_handle_remove_error)
    except FileNotFoundError:
        return


def _atomic_write_text(path: Path, text: str, *, create_parents: bool = True) -> None:
    """Write text atomically by replacing a temporary file in the same directory."""
    if create_parents:
        path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        temporary_path.replace(path)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise


def _thread_lock_for(path: Path) -> threading.Lock:
    """Return the shared in-process lock guarding a directory lock path."""
    registry_key = os.path.normcase(str(path.resolve()))
    with _THREAD_LOCKS_GUARD:
        lock = _THREAD_LOCKS.get(registry_key)
        if lock is None:
            lock = threading.Lock()
            _THREAD_LOCKS[registry_key] = lock
        return lock


if sys.platform == "win32":

    def _windows_pid_is_alive(pid: int) -> bool:
        """Return whether a Windows process id is still running."""
        import ctypes  # noqa: PLC0415
        from ctypes import wintypes  # noqa: PLC0415

        process_query_limited_information = 0x1000
        error_access_denied = 5
        still_active = 259

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetExitCodeProcess.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.DWORD),
        ]
        kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL

        inherit_handle = False
        handle = kernel32.OpenProcess(
            process_query_limited_information, inherit_handle, pid
        )
        if not handle:
            return ctypes.get_last_error() == error_access_denied
        try:
            exit_code = wintypes.DWORD()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return True
            return exit_code.value == still_active
        finally:
            kernel32.CloseHandle(handle)


def _pid_is_alive(pid: int) -> bool:
    """Return whether a process id is alive on the current host."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        return _windows_pid_is_alive(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (OSError, OverflowError):
        return False
    return True


@contextmanager
def _store_guard(locks_dir: Path) -> Generator[None, None, None]:
    """Serialize canonical lock-path mutations across threads and processes."""
    locks_dir.mkdir(parents=True, exist_ok=True)
    guard_path = locks_dir / ".guard"
    with guard_path.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt  # noqa: PLC0415

            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"\0")
                handle.flush()
            while True:
                handle.seek(0)
                try:
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                except OSError:
                    time.sleep(0.005)
                else:
                    break
            try:
                yield
            finally:
                handle.seek(0)
                with suppress(OSError):
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl  # noqa: PLC0415

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                with suppress(OSError):
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _owner_token(lock_dir: Path) -> str | None:
    try:
        raw_owner = (lock_dir / _OWNER_FILE).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    try:
        owner = json.loads(raw_owner)
    except json.JSONDecodeError:
        return None
    if not isinstance(owner, dict):
        return None
    token = owner.get("token")
    return token if isinstance(token, str) else None


def _write_heartbeat(lock_dir: Path, token: str, *, guarded: bool) -> None:
    def write() -> None:
        if _owner_token(lock_dir) != token:
            return
        with suppress(OSError):
            _atomic_write_text(
                lock_dir / _HEARTBEAT_FILE,
                f"{time.time():.6f}\n",
                create_parents=False,
            )

    if guarded:
        write()
    else:
        with _store_guard(lock_dir.parent):
            write()


def _release_disk_lock(lock_dir: Path, token: str, *, owner_written: bool) -> None:
    """Release an owned directory lock without an ownerless window."""
    if not owner_written:
        return
    with _store_guard(lock_dir.parent):
        if _owner_token(lock_dir) != token:
            return
        tombstone = lock_dir.with_name(
            f".{lock_dir.name}.released-{os.getpid()}-"
            f"{threading.get_ident()}-{time.monotonic_ns()}"
        )
        try:
            lock_dir.rename(tombstone)
        except OSError:
            return
        _remove_tree(tombstone)


@contextmanager
def _held_lock_heartbeat(
    lock_dir: Path, *, key: str, interval: float, token: str
) -> Generator[None, None, None]:
    stop = threading.Event()

    def beat() -> None:
        while not stop.wait(interval):
            with suppress(OSError):
                _write_heartbeat(lock_dir, token, guarded=False)

    thread = threading.Thread(
        target=beat, name=f"pytask-lock-heartbeat-{key}", daemon=True
    )
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=max(interval, 1.0))


class LocalDirectoryStore:
    """Local directory layout for environments, sources, logs and locks."""

    def __init__(self, root: Path) -> None:
        self._root = Path(root)

    @property
    def root(self) -> Path:
        """Return the root directory of the store."""
        return self._root

    def ensure(self) -> None:
        """Create the store layout and verify that the root is private."""
        self._validate_root()
        _ensure_private_dir(self._root)
        for name in ("envs", "sources", "locks", "logs", "tmp"):
            _ensure_private_dir(self._root / name)

    def _validate_root(self) -> None:
        """Reject an existing store root that is unsafe on POSIX."""
        if os.name != "posix":
            return
        try:
            root_stat = self._root.lstat()
        except FileNotFoundError:
            return
        except OSError as exc:
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Cannot inspect store root {self._root}: {exc}",
                phase="store",
                remediation="Check that the store path is accessible.",
            ) from exc
        if stat.S_ISLNK(root_stat.st_mode):
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store root {self._root} is a symlink.",
                phase="store",
                remediation="Use a real directory, not a symlink, for the store.",
            )
        if not stat.S_ISDIR(root_stat.st_mode):
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store root {self._root} is not a directory.",
                phase="store",
                remediation="Choose a directory path for the environment store.",
            )
        if root_stat.st_mode & (stat.S_IWOTH | stat.S_IWGRP):
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store root {self._root} is group- or world-writable.",
                phase="store",
                remediation=(
                    "Use a private store directory or remove shared write "
                    "permissions with `chmod 700`."
                ),
            )
        if hasattr(os, "geteuid") and root_stat.st_uid != os.geteuid():
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store root {self._root} is not owned by the current user.",
                phase="store",
                remediation="Use a store directory owned by your user.",
            )

    def _envs_dir(self) -> Path:
        return self._root / "envs"

    def _sources_dir(self) -> Path:
        return self._root / "sources"

    def _locks_dir(self) -> Path:
        return self._root / "locks"

    def _logs_dir(self) -> Path:
        return self._root / "logs"

    def env_dir(self, key: str) -> Path:
        """Return the directory for an environment without creating it."""
        _validate_name(key, kind="environment key")
        return self._envs_dir() / key

    def env_ready(self, key: str) -> bool:
        """Return whether an environment has a complete marker."""
        env_dir = self.env_dir(key)
        return env_dir.is_dir() and (env_dir / _COMPLETE_MARKER).is_file()

    def read_env_metadata(self, key: str) -> dict[str, Any]:
        """Read and validate environment metadata, raising on missing or bad data."""
        metadata_path = self.env_dir(key) / _METADATA_FILE
        try:
            raw = metadata_path.read_text(encoding="utf-8")
        except FileNotFoundError as exc:
            msg = "PYTASK-ENV-150"
            raise ProvisioningError(
                msg,
                f"Missing environment metadata for {key!r} at {metadata_path}.",
                phase="verify",
                remediation="Prepare the environment again to recreate its metadata.",
            ) from exc
        except (OSError, UnicodeDecodeError) as exc:
            msg = "PYTASK-ENV-150"
            raise ProvisioningError(
                msg,
                (
                    f"Cannot read environment metadata for {key!r} "
                    f"at {metadata_path}: {exc}"
                ),
                phase="verify",
                remediation="Prepare the environment again to recreate its metadata.",
            ) from exc
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            msg = "PYTASK-ENV-150"
            raise ProvisioningError(
                msg,
                f"Invalid JSON in environment metadata for {key!r} at {metadata_path}.",
                phase="verify",
                remediation="Prepare the environment again to recreate its metadata.",
            ) from exc
        if not isinstance(data, dict):
            msg = "PYTASK-ENV-150"
            raise ProvisioningError(
                msg,
                (
                    f"Environment metadata for {key!r} at {metadata_path} "
                    "must be a JSON object."
                ),
                phase="verify",
                remediation="Prepare the environment again to recreate its metadata.",
            )
        return data

    def write_env_metadata(self, key: str, metadata: Mapping[str, Any]) -> None:
        """Write environment metadata atomically."""
        env_dir = self.env_dir(key)
        self.ensure()
        _ensure_private_dir(env_dir)
        text = json.dumps(
            dict(metadata),
            indent=2,
            sort_keys=True,
            ensure_ascii=False,
        )
        _atomic_write_text(env_dir / _METADATA_FILE, f"{text}\n")

    def mark_env_ready(self, key: str) -> None:
        """Write the environment completion marker after its contents are ready."""
        env_dir = self.env_dir(key)
        self.ensure()
        _ensure_private_dir(env_dir)
        _atomic_write_text(
            env_dir / _COMPLETE_MARKER,
            json.dumps(
                {"key": key, "schema": 1},
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n",
        )

    def remove_env(self, key: str) -> None:
        """Remove an environment directory while retaining its log file."""
        _remove_tree(self.env_dir(key))

    def env_log(self, key: str) -> Path:
        """Return the log path for an environment without creating it."""
        _validate_name(key, kind="environment key")
        return self._logs_dir() / f"{key}.log"

    def source_dir(self, digest: str) -> Path:
        """Return the directory for a source snapshot without creating it."""
        _validate_name(digest, kind="source digest")
        return self._sources_dir() / digest

    def source_ready(self, digest: str) -> bool:
        """Return whether a source snapshot has a complete marker."""
        source_dir = self.source_dir(digest)
        return (source_dir / _COMPLETE_MARKER).is_file()

    def mark_source_ready(self, digest: str) -> None:
        """Write the source completion marker after extraction has finished."""
        source_dir = self.source_dir(digest)
        self.ensure()
        _ensure_private_dir(source_dir)
        _atomic_write_text(
            source_dir / _COMPLETE_MARKER,
            json.dumps(
                {"digest": digest, "schema": 1},
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n",
        )

    def remove_source(self, digest: str) -> None:
        """Remove an extracted source snapshot if it exists."""
        _remove_tree(self.source_dir(digest))

    def _lock_timeout(
        self, key: str, lock_dir: Path, timeout: float
    ) -> ProvisioningError:
        return ProvisioningError(
            "PYTASK-STORE-301",
            f"Timed out after {timeout:g}s waiting for lock {key!r} at {lock_dir}.",
            phase="store",
            remediation=(
                "Wait for the process holding the lock to finish. If that process "
                f"crashed, remove the stale lock directory {lock_dir}."
            ),
        )

    @staticmethod
    def _mtime_is_stale(lock_dir: Path, *, now: float, stale_age: float) -> bool:
        try:
            mtime = lock_dir.lstat().st_mtime
        except OSError:
            return False
        return now - mtime >= stale_age

    def _lock_is_stale(  # noqa: PLR0911
        self, lock_dir: Path, *, timeout: float
    ) -> bool:
        stale_age = max(timeout, _LOCK_STALE_GRACE)
        now = time.time()
        owner_path = lock_dir / _OWNER_FILE
        try:
            raw_owner = owner_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return self._mtime_is_stale(
                lock_dir, now=now, stale_age=_OWNERLESS_LOCK_GRACE
            )
        except (OSError, UnicodeDecodeError):
            return False
        try:
            owner = json.loads(raw_owner)
        except json.JSONDecodeError:
            return self._mtime_is_stale(
                lock_dir, now=now, stale_age=_OWNERLESS_LOCK_GRACE
            )
        if not isinstance(owner, dict):
            return self._mtime_is_stale(
                lock_dir, now=now, stale_age=_OWNERLESS_LOCK_GRACE
            )
        created = owner.get("created", owner.get("created_at"))
        host = owner.get("host")
        pid = owner.get("pid")
        same_host = host in (None, "", socket.gethostname())
        if same_host and isinstance(pid, int) and not isinstance(pid, bool):
            return not _pid_is_alive(pid)
        heartbeat_path = lock_dir / _HEARTBEAT_FILE
        try:
            heartbeat_mtime = heartbeat_path.lstat().st_mtime
        except OSError:
            heartbeat_mtime = None
        if heartbeat_mtime is not None:
            # Live remote owners refresh this file while holding the lock.
            # Do not let a short waiter timeout steal a live remote owner.
            return now - heartbeat_mtime >= _HEARTBEAT_STALE_GRACE
        no_heartbeat_grace = max(stale_age, _MAX_HEARTBEAT_INTERVAL)
        if (
            isinstance(created, (int, float))
            and not isinstance(created, bool)
            and now - float(created) >= no_heartbeat_grace
        ):
            return True
        return bool(
            same_host
            and isinstance(pid, int)
            and not isinstance(pid, bool)
            and not _pid_is_alive(pid)
        )

    def _reap_stale_lock_locked(self, lock_dir: Path) -> bool:
        stale_dir = lock_dir.with_name(
            f".{lock_dir.name}.stale-{os.getpid()}-"
            f"{threading.get_ident()}-{time.monotonic_ns()}"
        )
        try:
            lock_dir.rename(stale_dir)
        except FileNotFoundError:
            return True
        except OSError:
            return False
        with suppress(OSError):
            _remove_tree(stale_dir)
        return True

    def _try_reap_stale_lock(self, lock_dir: Path, *, timeout: float) -> bool:
        with _store_guard(self._locks_dir()):
            if not lock_dir.exists():
                return True
            if not self._lock_is_stale(lock_dir, timeout=timeout):
                return False
            return self._reap_stale_lock_locked(lock_dir)

    @contextmanager
    def lock(  # noqa: C901, PLR0912, PLR0915
        self, key: str, timeout: float = 300.0
    ) -> Generator[None, None, None]:
        """Acquire an in-process and cross-process lock for one key."""
        _validate_name(key, kind="lock key")
        self.ensure()
        lock_dir = self._locks_dir() / f"{key}.lock"
        deadline = time.monotonic() + max(0.0, timeout)
        thread_lock = _thread_lock_for(lock_dir)
        remaining = max(0.0, deadline - time.monotonic())
        if not thread_lock.acquire(timeout=remaining):
            raise self._lock_timeout(key, lock_dir, timeout)
        owner_token = uuid.uuid4().hex
        heartbeat_interval = min(
            max(max(timeout, _LOCK_STALE_GRACE) / 3.0, _POLL_INTERVAL),
            _MAX_HEARTBEAT_INTERVAL,
        )
        try:
            while True:
                acquired = False
                reaped = False
                with _store_guard(self._locks_dir()):
                    try:
                        lock_dir.mkdir(mode=0o700)
                    except FileExistsError:
                        if self._lock_is_stale(lock_dir, timeout=timeout):
                            reaped = self._reap_stale_lock_locked(lock_dir)
                    except OSError as exc:
                        msg = "PYTASK-STORE-303"
                        raise ProvisioningError(
                            msg,
                            f"Cannot create lock directory {lock_dir}: {exc}",
                            phase="store",
                            remediation=(
                                "Check permissions and available space for the store."
                            ),
                        ) from exc
                    else:
                        if os.name == "posix":
                            with suppress(OSError):
                                lock_dir.chmod(0o700)
                        owner_path = lock_dir / _OWNER_FILE
                        try:
                            _atomic_write_text(
                                owner_path,
                                json.dumps(
                                    {
                                        "pid": os.getpid(),
                                        "host": socket.gethostname(),
                                        "created": time.time(),
                                        "token": owner_token,
                                    },
                                    sort_keys=True,
                                )
                                + "\n",
                            )
                            _write_heartbeat(lock_dir, owner_token, guarded=True)
                        except BaseException:
                            _remove_tree(lock_dir)
                            raise
                        acquired = True
                if acquired:
                    break
                if reaped:
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise self._lock_timeout(key, lock_dir, timeout) from None
                time.sleep(min(_POLL_INTERVAL, remaining))
            try:
                with _held_lock_heartbeat(
                    lock_dir,
                    key=key,
                    interval=heartbeat_interval,
                    token=owner_token,
                ):
                    yield
            finally:
                _release_disk_lock(lock_dir, owner_token, owner_written=True)
        finally:
            thread_lock.release()
