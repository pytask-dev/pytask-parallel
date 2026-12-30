"""Local filesystem store for provisioned environments and source snapshots."""

from __future__ import annotations

import json
import os
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import weakref
from contextlib import contextmanager
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import Self

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.types import SCHEMA_VERSION

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Generator
    from collections.abc import Iterable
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
_LEASE_TTL = 60.0
_LEASE_MIN_HEARTBEAT = 0.05
_LEASE_MAX_HEARTBEAT = 15.0
_ALLOWED_NAME_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
)

_THREAD_LOCKS: dict[str, threading.Lock] = {}
_THREAD_LOCKS_GUARD = threading.Lock()
_GUARD_THREAD_LOCKS: dict[str, threading.RLock] = {}
_MAINTENANCE_READERS: dict[str, int] = {}
_MAINTENANCE_WRITERS: set[str] = set()
_MAINTENANCE_STATE_GUARD = threading.Lock()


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


def _stat_is_link(info: os.stat_result) -> bool:
    """Return whether stat information describes a symlink or Windows reparse."""
    if stat.S_ISLNK(info.st_mode):
        return True
    if os.name == "nt":
        attributes = getattr(info, "st_file_attributes", 0)
        reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
        return bool(attributes & reparse)
    return False


def _is_link_like(path: Path) -> bool:
    """Return whether a path itself is a symlink, junction or reparse point."""
    try:
        info = path.lstat()
    except OSError:
        return False
    return _stat_is_link(info)


def _reject_symlink(path: Path, *, kind: str) -> None:
    """Reject a direct symlink or reparse entry in store artifact directories."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    except OSError as exc:
        code = "PYTASK-STORE-306"
        raise ProvisioningError(
            code,
            f"Cannot inspect {kind} at {path}: {exc}",
            phase="store",
            remediation="Check store permissions and retry.",
        ) from exc
    if _stat_is_link(info):
        code = "PYTASK-STORE-306"
        raise ProvisioningError(
            code,
            f"Refusing to use symlink or reparse point as {kind} at {path}.",
            phase="store",
            remediation="Remove the link and let pytask recreate the store entry.",
        )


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
        if _stat_is_link(info):
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store path {path} is a symlink or reparse point.",
                phase="store",
                remediation="Use a real directory, not a link, for the store.",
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


def _unlink_link(path: Path) -> None:
    """Remove a symlink or junction itself without traversing its target."""
    try:
        path.unlink()
    except OSError:
        with suppress(OSError):
            path.rmdir()


def _lexists(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return True


def _remove_tree(path: Path) -> None:  # noqa: C901, PLR0912, PLR0915
    """Remove a tree without following symlinks, junctions or reparse points."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if _stat_is_link(info):
        _unlink_link(path)
        if _lexists(path):
            msg = f"Could not remove link {path}."
            raise OSError(msg)
        return
    if not stat.S_ISDIR(info.st_mode):
        try:
            path.unlink(missing_ok=True)
        except FileNotFoundError:
            return
        except OSError as error:
            _handle_remove_error(lambda target: Path(target).unlink(), str(path), error)
            if _lexists(path):
                msg = f"Could not remove file {path}: {error}"
                raise OSError(msg) from error
        return
    errors: list[OSError] = []
    stack: list[tuple[Path, bool]] = [(path, False)]
    while stack:
        current, visited = stack.pop()
        if visited:
            try:
                current.rmdir()
            except FileNotFoundError:
                continue
            except OSError as error:
                _handle_remove_error(
                    lambda target: Path(target).rmdir(), str(current), error
                )
                if _lexists(current):
                    errors.append(
                        OSError(f"Could not remove directory {current}: {error}")
                    )
            continue
        try:
            children = list(os.scandir(current))
        except FileNotFoundError:
            continue
        except OSError as error:
            errors.append(
                OSError(f"Could not scan directory {current} for removal: {error}")
            )
            continue
        stack.append((current, True))
        for child in children:
            child_path = Path(child.path)
            try:
                child_info = child_path.lstat()
            except FileNotFoundError:
                continue
            except OSError as error:
                errors.append(OSError(f"Could not inspect {child_path}: {error}"))
                continue
            if _stat_is_link(child_info):
                _unlink_link(child_path)
                if _lexists(child_path):
                    errors.append(OSError(f"Could not remove link {child_path}"))
            elif stat.S_ISDIR(child_info.st_mode):
                stack.append((child_path, False))
            else:
                try:
                    child_path.unlink()
                except FileNotFoundError:
                    continue
                except OSError as error:
                    _handle_remove_error(
                        lambda target: Path(target).unlink(), str(child_path), error
                    )
                    if _lexists(child_path):
                        errors.append(
                            OSError(f"Could not remove file {child_path}: {error}")
                        )
    if errors:
        raise OSError(str(errors[0])) from errors[0]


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


def _complete_marker_is_valid(path: Path, *, field: str, value: str) -> bool:
    """Return whether a complete marker is an intact non-link schema-1 file."""
    try:
        info = path.lstat()
    except OSError:
        return False
    if _stat_is_link(info) or not stat.S_ISREG(info.st_mode):
        return False
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    return (
        isinstance(data, dict) and data.get("schema") == 1 and data.get(field) == value
    )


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

        win_dll = ctypes.WinDLL
        kernel32 = win_dll("kernel32", use_last_error=True)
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


if sys.platform == "win32":

    def _windows_process_start_token(pid: int) -> str | None:
        """Return a creation-time token for a Windows process, if available."""
        import ctypes  # noqa: PLC0415
        from ctypes import wintypes  # noqa: PLC0415

        class _FileTime(ctypes.Structure):
            _fields_ = [("low", wintypes.DWORD), ("high", wintypes.DWORD)]

        win_dll = ctypes.WinDLL
        kernel32 = win_dll("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetProcessTimes.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_FileTime),
            ctypes.POINTER(_FileTime),
            ctypes.POINTER(_FileTime),
            ctypes.POINTER(_FileTime),
        ]
        kernel32.GetProcessTimes.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        handle = kernel32.OpenProcess(0x1000, False, pid)  # noqa: FBT003
        if not handle:
            return None
        try:
            created = _FileTime()
            exited = _FileTime()
            kernel = _FileTime()
            user = _FileTime()
            if not kernel32.GetProcessTimes(
                handle,
                ctypes.byref(created),
                ctypes.byref(exited),
                ctypes.byref(kernel),
                ctypes.byref(user),
            ):
                return None
            return f"win:{(created.high << 32) | created.low}"
        finally:
            kernel32.CloseHandle(handle)


def _process_start_token(pid: int) -> str | None:  # noqa: PLR0911
    """Return a host-stable process creation token to detect PID reuse."""
    if pid <= 0:
        return None
    if sys.platform == "win32":
        return _windows_process_start_token(pid)
    if sys.platform.startswith("linux"):
        try:
            raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        except OSError:
            return None
        closing = raw.rfind(")")
        if closing == -1:
            return None
        fields = raw[closing + 2 :].split()
        if len(fields) <= 19:  # noqa: PLR2004
            return None
        return f"linux:{fields[19]}"
    if sys.platform == "darwin":
        try:
            result = subprocess.run(  # noqa: S603
                ["/bin/ps", "-p", str(pid), "-o", "lstart="],
                check=False,
                capture_output=True,
                text=True,
                timeout=5,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        if result.returncode != 0:
            return None
        token = result.stdout.strip()
        return f"darwin:{token}" if token else None
    return None


def _pid_matches_start(pid: int, pid_start: object) -> bool:
    """Return whether a live PID can be tied to its recorded start token.

    When the host cannot provide a start token, a live PID must not protect stale
    state forever; callers fall back to heartbeat/TTL checks instead.
    """
    if not _pid_is_alive(pid):
        return False
    if not isinstance(pid_start, str) or not pid_start:
        return False
    current = _process_start_token(pid)
    if current is None:
        return False
    return current == pid_start


def _windows_lock_file(handle: Any, *, exclusive: bool) -> bool:  # noqa: ANN401
    """Try to acquire a one-byte Windows file lock without blocking."""
    import ctypes  # noqa: PLC0415
    import msvcrt  # noqa: PLC0415
    from ctypes import wintypes  # noqa: PLC0415

    class _Overlapped(ctypes.Structure):
        _fields_ = [
            ("internal", ctypes.c_void_p),
            ("internal_high", ctypes.c_void_p),
            ("offset", wintypes.DWORD),
            ("offset_high", wintypes.DWORD),
            ("event", wintypes.HANDLE),
        ]

    win_dll = getattr(ctypes, "WinDLL", None)
    if win_dll is None:
        msg = "WinDLL is unavailable"
        raise OSError(msg)
    kernel32 = win_dll("kernel32", use_last_error=True)
    kernel32.LockFileEx.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.POINTER(_Overlapped),
    ]
    kernel32.LockFileEx.restype = wintypes.BOOL
    overlapped = _Overlapped()
    flags = 0x1 | (0x2 if exclusive else 0)
    get_osfhandle = getattr(msvcrt, "get_osfhandle", None)
    if get_osfhandle is None:
        msg = "get_osfhandle is unavailable"
        raise OSError(msg)
    file_handle = wintypes.HANDLE(get_osfhandle(handle.fileno()))
    return bool(
        kernel32.LockFileEx(
            file_handle,
            wintypes.DWORD(flags),
            wintypes.DWORD(0),
            wintypes.DWORD(1),
            wintypes.DWORD(0),
            ctypes.byref(overlapped),
        )
    )


def _windows_unlock_file(handle: Any) -> None:  # noqa: ANN401
    """Release a Windows one-byte file lock."""
    import ctypes  # noqa: PLC0415
    import msvcrt  # noqa: PLC0415
    from ctypes import wintypes  # noqa: PLC0415

    class _Overlapped(ctypes.Structure):
        _fields_ = [
            ("internal", ctypes.c_void_p),
            ("internal_high", ctypes.c_void_p),
            ("offset", wintypes.DWORD),
            ("offset_high", wintypes.DWORD),
            ("event", wintypes.HANDLE),
        ]

    win_dll = getattr(ctypes, "WinDLL", None)
    if win_dll is None:
        msg = "WinDLL is unavailable"
        raise OSError(msg)
    kernel32 = win_dll("kernel32", use_last_error=True)
    kernel32.UnlockFileEx.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.POINTER(_Overlapped),
    ]
    kernel32.UnlockFileEx.restype = wintypes.BOOL
    overlapped = _Overlapped()
    get_osfhandle = getattr(msvcrt, "get_osfhandle", None)
    if get_osfhandle is None:
        msg = "get_osfhandle is unavailable"
        raise OSError(msg)
    file_handle = wintypes.HANDLE(get_osfhandle(handle.fileno()))
    with suppress(OSError):
        kernel32.UnlockFileEx(
            file_handle,
            wintypes.DWORD(0),
            wintypes.DWORD(1),
            wintypes.DWORD(0),
            ctypes.byref(overlapped),
        )


@contextmanager
def _store_guard(
    locks_dir: Path, *, create: bool = True
) -> Generator[None, None, None]:
    """Serialize canonical lock-path mutations across threads and processes."""
    guard_path = locks_dir / ".guard"
    if create:
        locks_dir.mkdir(parents=True, exist_ok=True)
        handle = guard_path.open("a+b")
    else:
        try:
            handle = guard_path.open("r+b")
        except OSError:
            yield
            return
    registry_key = os.path.normcase(str(guard_path.resolve()))
    with _THREAD_LOCKS_GUARD:
        thread_guard = _GUARD_THREAD_LOCKS.get(registry_key)
        if thread_guard is None:
            thread_guard = threading.RLock()
            _GUARD_THREAD_LOCKS[registry_key] = thread_guard
    with thread_guard, handle:
        if os.name == "nt":
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                if not create:
                    yield
                    return
                handle.write(b"\0")
                handle.flush()
            while True:
                handle.seek(0)
                if _windows_lock_file(handle, exclusive=True):
                    break
                time.sleep(0.005)
            try:
                yield
            finally:
                _windows_unlock_file(handle)
        else:
            import fcntl  # noqa: PLC0415

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                with suppress(OSError):
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _try_file_lock(handle: Any, *, exclusive: bool) -> bool:  # noqa: ANN401
    """Try to acquire a shared or exclusive advisory lock on an open file."""
    if os.name == "nt":
        return _windows_lock_file(handle, exclusive=exclusive)
    import fcntl  # noqa: PLC0415

    operation = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    try:
        fcntl.flock(handle.fileno(), operation | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _unlock_file(handle: Any) -> None:  # noqa: ANN401
    """Release an advisory file lock held on an open file."""
    if os.name == "nt":
        _windows_unlock_file(handle)
        return
    import fcntl  # noqa: PLC0415

    with suppress(OSError):
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _lock_tombstone_name(name: str) -> bool:
    """Return whether a locks-dir entry is a stale or released lock tombstone."""
    return name.startswith(".") and (
        ".lock.stale-" in name or ".lock.released-" in name
    )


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


def _lease_file_token(path: Path) -> str | None:
    """Return the recorded owner token of one lease file, if readable."""
    try:
        raw = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    try:
        record = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(record, dict):
        return None
    token = record.get("token")
    return token if isinstance(token, str) else None


def _write_heartbeat(
    lock_dir: Path,
    token: str,
    clock: Callable[[], float],
    *,
    guarded: bool,
) -> None:
    def write() -> None:
        if _owner_token(lock_dir) != token:
            return
        with suppress(OSError):
            _atomic_write_text(
                lock_dir / _HEARTBEAT_FILE,
                f"{clock():.6f}\n",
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
        with suppress(OSError):
            _remove_tree(tombstone)


@contextmanager
def _held_lock_heartbeat(
    lock_dir: Path,
    *,
    key: str,
    interval: float,
    clock: Callable[[], float],
    token: str,
) -> Generator[None, None, None]:
    stop = threading.Event()

    def beat() -> None:
        while not stop.wait(interval):
            with suppress(OSError):
                _write_heartbeat(lock_dir, token, clock, guarded=False)

    thread = threading.Thread(
        target=beat, name=f"pytask-lock-heartbeat-{key}", daemon=True
    )
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=max(interval, 1.0))


@dataclass(frozen=True)
class LeaseInfo:
    """One cross-process store lease read from disk."""

    token: str
    path: Path
    record: Mapping[str, Any]
    kind: str
    label: str
    pid: int | None
    host: str | None
    created: float | None
    updated: float | None
    envs: tuple[str, ...]
    sources: tuple[str, ...]
    stale: bool

    @property
    def active(self) -> bool:
        """Return whether the lease is still considered alive."""
        return not self.stale

    def to_dict(self) -> dict[str, Any]:
        """Serialize the lease summary for JSON output."""
        return {
            "token": self.token,
            "kind": self.kind,
            "label": redact_text(self.label),
            "pid": self.pid,
            "host": self.host,
            "created": self.created,
            "updated": self.updated,
            "envs": list(self.envs),
            "sources": list(self.sources),
            "stale": self.stale,
            "active": self.active,
            "path": str(self.path),
        }


def _release_lease_file(
    store: LocalDirectoryStore,
    token: str,
    stop: threading.Event,
) -> None:
    """Stop heartbeats and remove one lease file owned by this process."""
    stop.set()
    path = store._lease_path(token)  # noqa: SLF001
    with suppress(OSError), _store_guard(store.locks_dir):
        if _is_link_like(path) or _lease_file_token(path) != token:
            return
        with suppress(OSError):
            path.unlink()


def _lease_heartbeat(
    lease_ref: weakref.ReferenceType[StoreLease],
    stop: threading.Event,
    interval: float,
) -> None:
    """Renew a lease periodically while its owner remains alive."""
    while not stop.wait(interval):
        lease = lease_ref()
        if lease is None:
            return
        try:
            lease.refresh()
        except Exception:  # noqa: BLE001, S112
            continue
        finally:
            del lease


class StoreLease:
    """A cross-process lease with a renewed heartbeat protecting store items."""

    def __init__(
        self,
        store: LocalDirectoryStore,
        token: str,
        record: Mapping[str, Any],
        *,
        heartbeat: bool,
        heartbeat_interval: float,
    ) -> None:
        self._store = store
        self._token = token
        self._record = dict(record)
        self._lock = threading.Lock()
        self._released = False
        self._stop = threading.Event()
        self._finalizer = weakref.finalize(
            self, _release_lease_file, store, token, self._stop
        )
        with self._lock:
            self._write_locked()
        self._thread: threading.Thread | None = None
        if heartbeat:
            self._thread = threading.Thread(
                target=_lease_heartbeat,
                args=(weakref.ref(self), self._stop, heartbeat_interval),
                name=f"pytask-store-lease-{token[:8]}",
                daemon=True,
            )
            self._thread.start()

    @property
    def token(self) -> str:
        """Return the unique lease token."""
        return self._token

    @property
    def path(self) -> Path:
        """Return the lease file path."""
        return self._store._lease_path(self._token)  # noqa: SLF001

    @property
    def record(self) -> dict[str, Any]:
        """Return a copy of the current lease record."""
        with self._lock:
            return dict(self._record)

    @property
    def released(self) -> bool:
        """Return whether the lease has been released."""
        return self._released

    def _write_locked(self) -> None:
        record = dict(self._record)
        record["token"] = self._token
        record["updated"] = self._store.now()
        self._record = record
        self._store._write_lease(self._token, record)  # noqa: SLF001

    def refresh(self, *, now: float | None = None) -> None:
        """Renew the heartbeat timestamp of an active lease."""
        with self._lock:
            if self._released:
                return
            record = dict(self._record)
            record["token"] = self._token
            record["updated"] = self._store.now() if now is None else now
            self._store._write_lease(self._token, record)  # noqa: SLF001
            self._record = record

    def add_environment(self, key: str) -> None:
        """Add an environment key protected by this lease."""
        _validate_name(key, kind="environment key")
        with self._lock:
            if self._released:
                return
            envs = list(self._record.get("envs", ()))
            if key not in envs:
                envs.append(key)
                self._record["envs"] = envs
            self._write_locked()

    def add_source(self, digest: str) -> None:
        """Add a source snapshot digest protected by this lease."""
        _validate_name(digest, kind="source digest")
        with self._lock:
            if self._released:
                return
            sources = list(self._record.get("sources", ()))
            if digest not in sources:
                sources.append(digest)
                self._record["sources"] = sources
            self._write_locked()

    def update(
        self,
        *,
        envs: Iterable[str] = (),
        sources: Iterable[str] = (),
    ) -> None:
        """Add several environments and sources to this lease."""
        for key in envs:
            _validate_name(key, kind="environment key")
        for digest in sources:
            _validate_name(digest, kind="source digest")
        with self._lock:
            if self._released:
                return
            current_envs = list(self._record.get("envs", ()))
            for key in envs:
                if key not in current_envs:
                    current_envs.append(key)
            current_sources = list(self._record.get("sources", ()))
            for digest in sources:
                if digest not in current_sources:
                    current_sources.append(digest)
            self._record["envs"] = current_envs
            self._record["sources"] = current_sources
            self._write_locked()

    def release(self) -> None:
        """Release this lease and remove its file from the store."""
        with self._lock:
            if self._released:
                return
            self._released = True
        self._finalizer()
        if self._thread is not None:
            self._thread.join(timeout=1.0)

    def __enter__(self) -> Self:
        """Return the active lease."""
        return self

    def __exit__(self, *_exc: object) -> None:
        """Release the lease when leaving a context manager."""
        self.release()


class LocalDirectoryStore:
    """Local directory layout for environments, sources, logs and locks."""

    def __init__(
        self,
        root: Path,
        *,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._root = Path(root)
        self._clock = clock

    @property
    def root(self) -> Path:
        """Return the root directory of the store."""
        return self._root

    def now(self) -> float:
        """Return the current time used for store timestamps."""
        return self._clock() if self._clock is not None else time.time()

    @property
    def envs_dir(self) -> Path:
        """Return the directory containing prepared environments."""
        return self._envs_dir()

    @property
    def sources_dir(self) -> Path:
        """Return the directory containing source snapshots."""
        return self._sources_dir()

    @property
    def locks_dir(self) -> Path:
        """Return the directory containing cross-process locks."""
        return self._locks_dir()

    @property
    def logs_dir(self) -> Path:
        """Return the directory containing preparation logs."""
        return self._logs_dir()

    @property
    def tmp_dir(self) -> Path:
        """Return the store scratch directory."""
        return self._root / "tmp"

    @property
    def leases_dir(self) -> Path:
        """Return the directory containing active lease records."""
        return self._leases_dir()

    def ensure(self, *, include_caches: bool = True) -> None:
        """Create the store layout and verify that the root is private."""
        self._validate_root()
        _ensure_private_dir(self._root)
        names = ["envs", "sources", "locks", "logs", "tmp", "leases"]
        if include_caches:
            names.extend(
                ("cache", "cache/uv", "cache/pixi", "pixi-home", "apptainer-cache")
            )
        for name in names:
            _ensure_private_dir(self._root / name)

    def _ensure_locks_layout(self) -> None:
        """Validate the root and create only the directories needed for locking."""
        self._validate_root()
        _ensure_private_dir(self._root)
        _ensure_private_dir(self._locks_dir())

    def _validate_root(self) -> None:  # noqa: C901
        """Reject an existing store root that is unsafe."""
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
        if _stat_is_link(root_stat):
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store root {self._root} is a symlink or reparse point.",
                phase="store",
                remediation="Use a real directory, not a link, for the store.",
            )
        if not stat.S_ISDIR(root_stat.st_mode):
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Store root {self._root} is not a directory.",
                phase="store",
                remediation="Choose a directory path for the environment store.",
            )
        for name in (
            "envs",
            "sources",
            "locks",
            "logs",
            "tmp",
            "leases",
            "cache",
            "cache/uv",
            "cache/pixi",
            "pixi-home",
            "apptainer-cache",
        ):
            child = self._root / name
            try:
                child_stat = child.lstat()
            except FileNotFoundError:
                continue
            except OSError as exc:
                msg = "PYTASK-STORE-300"
                raise ProvisioningError(
                    msg,
                    f"Cannot inspect store path {child}: {exc}",
                    phase="store",
                    remediation="Check that the store path is accessible.",
                ) from exc
            if _stat_is_link(child_stat):
                msg = "PYTASK-STORE-300"
                raise ProvisioningError(
                    msg,
                    f"Store path {child} is a symlink or reparse point.",
                    phase="store",
                    remediation="Use a real directory, not a link, in the store.",
                )
            if not stat.S_ISDIR(child_stat.st_mode):
                msg = "PYTASK-STORE-300"
                raise ProvisioningError(
                    msg,
                    f"Store path {child} is not a directory.",
                    phase="store",
                    remediation="Remove the file or choose another store directory.",
                )
        if os.name != "posix":
            return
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

    def _leases_dir(self) -> Path:
        return self._root / "leases"

    def _lease_path(self, token: str) -> Path:
        _validate_name(token, kind="lease token")
        return self._leases_dir() / f"{token}.json"

    def _write_lease(self, token: str, record: Mapping[str, Any]) -> None:
        path = self._lease_path(token)
        text = json.dumps(
            dict(record),
            indent=2,
            sort_keys=True,
            ensure_ascii=False,
        )
        with _store_guard(self._locks_dir()):
            try:
                path.lstat()
            except FileNotFoundError:
                pass
            else:
                if _is_link_like(path) or _lease_file_token(path) != token:
                    msg = "PYTASK-STORE-304"
                    raise ProvisioningError(
                        msg,
                        f"Lease record {path} is owned by another lease.",
                        phase="store",
                        remediation=(
                            "Remove stale lease records with `pytask env clean`."
                        ),
                    )
            _atomic_write_text(path, f"{text}\n")

    def _parse_lease(
        self,
        path: Path,
        *,
        now: float,
    ) -> LeaseInfo | None:
        raw: str | None = None
        for attempt in range(10):
            try:
                raw = path.read_text(encoding="utf-8")
                break
            except FileNotFoundError:
                return None
            except OSError:
                if attempt == 9:  # noqa: PLR2004
                    break
                time.sleep(0.01)
        data: object = None
        if raw is not None:
            try:
                data = json.loads(raw)
            except (UnicodeDecodeError, json.JSONDecodeError):
                data = None
        if not isinstance(data, dict):
            try:
                mtime = path.lstat().st_mtime
            except OSError:
                return None
            record: dict[str, Any] = {"_unreadable": True}
            stale = now - mtime >= _LEASE_TTL
        else:
            record = data
            stale = self._lease_record_is_stale(record, path, now=now)
        token = path.name
        token = token.removesuffix(".json")
        created = record.get("created")
        updated = record.get("updated", created)
        pid = record.get("pid")
        host = record.get("host")
        raw_envs = record.get("envs", ())
        raw_sources = record.get("sources", ())
        envs = (
            tuple(item for item in raw_envs if isinstance(item, str))
            if isinstance(raw_envs, (list, tuple))
            else ()
        )
        sources = (
            tuple(item for item in raw_sources if isinstance(item, str))
            if isinstance(raw_sources, (list, tuple))
            else ()
        )
        return LeaseInfo(
            token=token,
            path=path,
            record=record,
            kind=str(record.get("kind", "runtime")),
            label=str(record.get("label", "")),
            pid=pid if isinstance(pid, int) and not isinstance(pid, bool) else None,
            host=str(host) if isinstance(host, str) else None,
            created=(
                float(created)
                if isinstance(created, (int, float)) and not isinstance(created, bool)
                else None
            ),
            updated=(
                float(updated)
                if isinstance(updated, (int, float)) and not isinstance(updated, bool)
                else None
            ),
            envs=envs,
            sources=sources,
            stale=stale,
        )

    def _lease_record_is_stale(
        self,
        record: Mapping[str, Any],
        path: Path,
        *,
        now: float,
    ) -> bool:
        raw_ttl = record.get("ttl", _LEASE_TTL)
        ttl = (
            float(raw_ttl)
            if isinstance(raw_ttl, (int, float))
            and not isinstance(raw_ttl, bool)
            and float(raw_ttl) > 0
            else _LEASE_TTL
        )
        host = record.get("host")
        pid = record.get("pid")
        same_host = host in (None, "", socket.gethostname())
        if same_host:
            raw_updated = record.get("updated", record.get("created"))
            if isinstance(raw_updated, (int, float)) and not isinstance(
                raw_updated, bool
            ):
                updated = float(raw_updated)
            else:
                try:
                    updated = path.lstat().st_mtime
                except OSError:
                    return False
        else:
            # Remote owners may have skewed wall clocks. The shared filesystem's
            # modification time is the authoritative heartbeat observation.
            try:
                updated = path.lstat().st_mtime
            except OSError:
                return False
        age = now - updated
        if age < ttl:
            return False
        # A live local owner remains protected even if its heartbeat stalled,
        # unless the PID now belongs to a different process (PID reuse) or the
        # platform cannot provide a verifiable start token.
        return not (
            same_host
            and isinstance(pid, int)
            and not isinstance(pid, bool)
            and _pid_matches_start(pid, record.get("pid_start"))
        )

    def list_leases(
        self,
        *,
        now: float | None = None,
    ) -> list[LeaseInfo]:
        """Return all lease records sorted by token."""
        leases_dir = self._leases_dir()
        if not leases_dir.is_dir():
            return []
        current = self.now() if now is None else now
        result: list[LeaseInfo] = []
        with _store_guard(self._locks_dir(), create=False):
            try:
                paths = sorted(leases_dir.iterdir(), key=lambda item: item.name)
            except OSError:
                return []
            for path in paths:
                if (
                    not path.is_file()
                    or _is_link_like(path)
                    or not path.name.endswith(".json")
                    or path.name.startswith(".")
                ):
                    continue
                info = self._parse_lease(path, now=current)
                if info is not None:
                    result.append(info)
        return result

    def active_leases(self, *, now: float | None = None) -> list[LeaseInfo]:
        """Return lease records that are not considered stale."""
        return [info for info in self.list_leases(now=now) if info.active]

    def _lease_tombstones_unlocked(self) -> list[Path]:
        """Return abandoned lease tombstone files without taking the store guard."""
        leases_dir = self._leases_dir()
        if not leases_dir.is_dir():
            return []
        try:
            entries = sorted(leases_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            return []
        return [
            entry
            for entry in entries
            if entry.name.startswith(".")
            and (".json.stale-" in entry.name or ".json.released-" in entry.name)
            and not _is_link_like(entry)
            and entry.is_file()
        ]

    def lease_tombstones(self) -> list[Path]:
        """Return abandoned lease tombstone files sorted by name."""
        with _store_guard(self._locks_dir(), create=False):
            return self._lease_tombstones_unlocked()

    def remove_lease_tombstones(self) -> list[Path]:
        """Remove abandoned lease tombstones and return their former paths."""
        removed: list[Path] = []
        with _store_guard(self._locks_dir()):
            for path in self._lease_tombstones_unlocked():
                try:
                    path.unlink()
                except OSError:
                    continue
                if not _lexists(path):
                    removed.append(path)
        return removed

    def reap_stale_leases(self, *, now: float | None = None) -> list[str]:
        """Remove stale lease files and abandoned tombstones."""
        current = self.now() if now is None else now
        reaped: list[str] = []
        for info in self.list_leases(now=current):
            if not info.stale:
                continue
            with _store_guard(self._locks_dir()):
                latest = self._parse_lease(info.path, now=current)
                if latest is None or not latest.stale:
                    continue
                tombstone = info.path.with_name(
                    f".{info.path.name}.stale-{os.getpid()}-"
                    f"{threading.get_ident()}-{time.monotonic_ns()}"
                )
                try:
                    info.path.rename(tombstone)
                except (FileNotFoundError, OSError):
                    continue
                try:
                    tombstone.unlink()
                except OSError:
                    continue
                if not _lexists(tombstone):
                    reaped.append(info.token)
        self.remove_lease_tombstones()
        return reaped

    def remove_lease(self, token: str) -> None:
        """Remove one lease file if it is owned by the given token."""
        path = self._lease_path(token)
        with _store_guard(self._locks_dir()):
            if _is_link_like(path) or _lease_file_token(path) != token:
                return
            with suppress(OSError):
                path.unlink()

    def acquire_lease(  # noqa: PLR0913
        self,
        *,
        kind: str = "runtime",
        label: str = "",
        envs: Iterable[str] = (),
        sources: Iterable[str] = (),
        ttl: float = _LEASE_TTL,
        heartbeat_interval: float | None = None,
        heartbeat: bool = True,
    ) -> StoreLease:
        """Create a renewed lease protecting environment and source entries."""
        if ttl <= 0:
            msg = "Lease ttl must be positive."
            code = "PYTASK-STORE-304"
            raise ProvisioningError(code, msg, phase="store")
        self.ensure(include_caches=False)
        for key in envs:
            _validate_name(key, kind="environment key")
        for digest in sources:
            _validate_name(digest, kind="source digest")
        if heartbeat_interval is None:
            heartbeat_interval = min(
                _LEASE_MAX_HEARTBEAT,
                max(_LEASE_MIN_HEARTBEAT, ttl / 4.0),
            )
        token = uuid.uuid4().hex
        now = self.now()
        pid = os.getpid()
        record: dict[str, Any] = {
            "token": token,
            "kind": kind,
            "label": label,
            "pid": pid,
            "pid_start": _process_start_token(pid),
            "host": socket.gethostname(),
            "created": now,
            "updated": now,
            "ttl": ttl,
            "envs": list(dict.fromkeys(envs)),
            "sources": list(dict.fromkeys(sources)),
        }
        return StoreLease(
            self,
            token,
            record,
            heartbeat=heartbeat,
            heartbeat_interval=heartbeat_interval,
        )

    def lease(self, **kwargs: Any) -> StoreLease:  # noqa: ANN401
        """Create a renewed lease; alias for :meth:`acquire_lease`."""
        return self.acquire_lease(**kwargs)

    def env_dir(self, key: str) -> Path:
        """Return the directory for an environment without creating it."""
        _validate_name(key, kind="environment key")
        path = self._envs_dir() / key
        _reject_symlink(path, kind="environment directory")
        return path

    def env_ready(self, key: str) -> bool:
        """Return whether an environment has a valid complete marker."""
        env_dir = self.env_dir(key)
        return env_dir.is_dir() and _complete_marker_is_valid(
            env_dir / _COMPLETE_MARKER, field="key", value=key
        )

    def read_env_metadata(self, key: str) -> dict[str, Any]:
        """Read and validate environment metadata, raising on missing or bad data."""
        metadata_path = self.env_dir(key) / _METADATA_FILE
        if _is_link_like(metadata_path):
            msg = "PYTASK-ENV-150"
            raise ProvisioningError(
                msg,
                f"Environment metadata for {key!r} at {metadata_path} is a link.",
                phase="verify",
                remediation="Remove the linked metadata and prepare the environment.",
            )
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
        raw_schema = data.get("schema_version")
        if raw_schema is not None and (
            isinstance(raw_schema, bool) or raw_schema != SCHEMA_VERSION
        ):
            msg = "PYTASK-ENV-150"
            raise ProvisioningError(
                msg,
                (
                    f"Environment metadata for {key!r} at {metadata_path} has "
                    f"unsupported schema version {raw_schema!r}."
                ),
                phase="verify",
                remediation="Prepare the environment again to recreate its metadata.",
            )
        return data

    def write_env_metadata(self, key: str, metadata: Mapping[str, Any]) -> None:
        """Write environment metadata atomically."""
        env_dir = self.env_dir(key)
        self.ensure(include_caches=False)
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
        self.ensure(include_caches=False)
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
        path = self._sources_dir() / digest
        _reject_symlink(path, kind="source snapshot directory")
        return path

    def source_ready(self, digest: str) -> bool:
        """Return whether a source snapshot has a valid complete marker."""
        source_dir = self.source_dir(digest)
        return source_dir.is_dir() and _complete_marker_is_valid(
            source_dir / _COMPLETE_MARKER, field="digest", value=digest
        )

    def mark_source_ready(self, digest: str) -> None:
        """Write the source completion marker after extraction has finished."""
        source_dir = self.source_dir(digest)
        self.ensure(include_caches=False)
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

    def _lock_is_stale(  # noqa: C901, PLR0911
        self, lock_dir: Path, *, timeout: float, now: float | None = None
    ) -> bool:
        stale_age = max(timeout, _LOCK_STALE_GRACE)
        current = self.now() if now is None else now
        owner_path = lock_dir / _OWNER_FILE
        try:
            raw_owner = owner_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return self._mtime_is_stale(
                lock_dir, now=current, stale_age=_OWNERLESS_LOCK_GRACE
            )
        except (OSError, UnicodeDecodeError):
            return False
        try:
            owner = json.loads(raw_owner)
        except json.JSONDecodeError:
            return self._mtime_is_stale(
                lock_dir, now=current, stale_age=_OWNERLESS_LOCK_GRACE
            )
        if not isinstance(owner, dict):
            return self._mtime_is_stale(
                lock_dir, now=current, stale_age=_OWNERLESS_LOCK_GRACE
            )
        created = owner.get("created", owner.get("created_at"))
        host = owner.get("host")
        pid = owner.get("pid")
        same_host = host in (None, "", socket.gethostname())
        if same_host and isinstance(pid, int) and not isinstance(pid, bool):
            if not _pid_is_alive(pid):
                return True
            if _pid_matches_start(pid, owner.get("pid_start")):
                return False
            current_token = _process_start_token(pid)
            recorded_token = owner.get("pid_start")
            if (
                current_token is not None
                and isinstance(recorded_token, str)
                and recorded_token
                and current_token != recorded_token
            ):
                return True
            # A live PID without a verifiable start token falls back to
            # heartbeat/TTL protection instead of being protected forever.
        heartbeat_path = lock_dir / _HEARTBEAT_FILE
        try:
            heartbeat_mtime = heartbeat_path.lstat().st_mtime
        except OSError:
            heartbeat_mtime = None
        if heartbeat_mtime is not None:
            # Live owners refresh this file while holding the lock.
            # Do not let a short waiter timeout steal a live owner.
            return current - heartbeat_mtime >= _HEARTBEAT_STALE_GRACE
        no_heartbeat_grace = max(stale_age, _MAX_HEARTBEAT_INTERVAL)
        return bool(
            isinstance(created, (int, float))
            and not isinstance(created, bool)
            and current - float(created) >= no_heartbeat_grace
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
        try:
            _remove_tree(stale_dir)
        except OSError:
            return False
        return not _lexists(stale_dir)

    def _try_reap_stale_lock(
        self,
        lock_dir: Path,
        *,
        timeout: float,
        now: float | None = None,
    ) -> bool:
        with _store_guard(self._locks_dir()):
            if not lock_dir.exists():
                return True
            if not self._lock_is_stale(lock_dir, timeout=timeout, now=now):
                return False
            return self._reap_stale_lock_locked(lock_dir)

    def lock_path(self, key: str) -> Path:
        """Return the directory used for one lock without creating it."""
        _validate_name(key, kind="lock key")
        return self._locks_dir() / f"{key}.lock"

    def read_lock_owner(self, key: str) -> dict[str, Any] | None:
        """Read the owner metadata of a lock if present and valid."""
        owner_path = self.lock_path(key) / _OWNER_FILE
        try:
            raw = owner_path.read_text(encoding="utf-8")
            owner = json.loads(raw)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        return owner if isinstance(owner, dict) else None

    def lock_is_active(self, key: str, *, now: float | None = None) -> bool:
        """Return whether a lock exists and is not stale."""
        lock_dir = self.lock_path(key)
        if not lock_dir.exists():
            return False
        return not self._lock_is_stale(lock_dir, timeout=_LOCK_STALE_GRACE, now=now)

    def stale_lock_keys(self, *, now: float | None = None) -> list[str]:
        """Return keys whose lock directories are stale."""
        locks_dir = self._locks_dir()
        if not locks_dir.is_dir():
            return []
        result: list[str] = []
        try:
            entries = sorted(locks_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            return []
        for entry in entries:
            if (
                not entry.name.endswith(".lock")
                or not entry.is_dir()
                or _is_link_like(entry)
            ):
                continue
            key = entry.name[:-5]
            try:
                _validate_name(key, kind="lock key")
            except ProvisioningError:
                continue
            if self._lock_is_stale(entry, timeout=_LOCK_STALE_GRACE, now=now):
                result.append(key)
        return result

    def _lock_tombstones_unlocked(self) -> list[Path]:
        """Return abandoned lock tombstone paths without taking the store guard."""
        locks_dir = self._locks_dir()
        if not locks_dir.is_dir():
            return []
        try:
            entries = sorted(locks_dir.iterdir(), key=lambda item: item.name)
        except OSError:
            return []
        return [entry for entry in entries if _lock_tombstone_name(entry.name)]

    def lock_tombstones(self) -> list[Path]:
        """Return abandoned stale/released lock tombstones sorted by name."""
        with _store_guard(self._locks_dir(), create=False):
            return self._lock_tombstones_unlocked()

    def remove_lock_tombstones(self) -> list[Path]:
        """Remove abandoned lock tombstones and return their former paths."""
        removed: list[Path] = []
        with _store_guard(self._locks_dir()):
            for path in self._lock_tombstones_unlocked():
                try:
                    _remove_tree(path)
                except OSError:
                    continue
                if not _lexists(path):
                    removed.append(path)
        return removed

    def reap_stale_locks(self, *, now: float | None = None) -> list[str]:
        """Reap stale lock directories and abandoned lock tombstones."""
        reaped: list[str] = []
        keys = self.stale_lock_keys(now=now)
        for key in keys:
            lock_dir = self.lock_path(key)
            if self._try_reap_stale_lock(lock_dir, timeout=_LOCK_STALE_GRACE, now=now):
                reaped.append(key)
        self.remove_lock_tombstones()
        remaining = self.lock_tombstones()
        for key in keys:
            if key in reaped:
                continue
            if not self.lock_path(key).exists() and not any(
                f".{key}.lock." in path.name for path in remaining
            ):
                reaped.append(key)
        return reaped

    def _try_local_maintenance(self, key: str, *, exclusive: bool) -> bool:
        with _MAINTENANCE_STATE_GUARD:
            if exclusive:
                if key in _MAINTENANCE_WRITERS or key in _MAINTENANCE_READERS:
                    return False
                _MAINTENANCE_WRITERS.add(key)
                return True
            if key in _MAINTENANCE_WRITERS:
                return False
            _MAINTENANCE_READERS[key] = _MAINTENANCE_READERS.get(key, 0) + 1
            return True

    @staticmethod
    def _release_local_maintenance(key: str, *, exclusive: bool) -> None:
        with _MAINTENANCE_STATE_GUARD:
            if exclusive:
                _MAINTENANCE_WRITERS.discard(key)
                return
            count = _MAINTENANCE_READERS.get(key, 0) - 1
            if count <= 0:
                _MAINTENANCE_READERS.pop(key, None)
            else:
                _MAINTENANCE_READERS[key] = count

    @contextmanager
    def _maintenance_lock_attempt(
        self, scope: str, *, exclusive: bool, timeout: float
    ) -> Generator[bool, None, None]:
        _validate_name(scope, kind="maintenance scope")
        locks_dir = self._locks_dir()
        locks_dir.mkdir(parents=True, exist_ok=True)
        path = locks_dir / f".maintenance-{scope}.lock"
        key = os.path.normcase(str(path.resolve()))
        deadline = time.monotonic() + max(0.0, timeout)
        handle = path.open("a+b")
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
        local_acquired = False
        file_acquired = False
        try:
            while True:
                if self._try_local_maintenance(key, exclusive=exclusive):
                    local_acquired = True
                    if _try_file_lock(handle, exclusive=exclusive):
                        file_acquired = True
                        break
                    self._release_local_maintenance(key, exclusive=exclusive)
                    local_acquired = False
                if timeout <= 0 or time.monotonic() >= deadline:
                    break
                time.sleep(0.01)
            try:
                yield local_acquired and file_acquired
            finally:
                if file_acquired:
                    _unlock_file(handle)
                if local_acquired:
                    self._release_local_maintenance(key, exclusive=exclusive)
        finally:
            handle.close()

    @contextmanager
    def maintenance_lock(
        self, scope: str, *, exclusive: bool = False, timeout: float = 300.0
    ) -> Generator[None, None, None]:
        """Acquire a shared writer or exclusive maintenance advisory lock."""
        with self._maintenance_lock_attempt(
            scope, exclusive=exclusive, timeout=timeout
        ) as acquired:
            if not acquired:
                msg = f"maintenance-{scope}"
                raise self._lock_timeout(
                    msg,
                    self._locks_dir() / f".maintenance-{scope}.lock",
                    timeout,
                )
            yield

    @contextmanager
    def try_maintenance_lock(self, scope: str) -> Generator[bool, None, None]:
        """Try to acquire an exclusive maintenance advisory lock without waiting."""
        with self._maintenance_lock_attempt(
            scope, exclusive=True, timeout=0.0
        ) as acquired:
            yield acquired

    def maintenance_lock_active(self, scope: str) -> bool:
        """Return whether a writer currently holds a maintenance lock."""
        path = self._locks_dir() / f".maintenance-{scope}.lock"
        if not path.is_file():
            return False
        key = os.path.normcase(str(path.resolve()))
        if not self._try_local_maintenance(key, exclusive=True):
            return True
        try:
            try:
                handle = path.open("r+b")
            except OSError:
                return False
            try:
                acquired = _try_file_lock(handle, exclusive=True)
                if acquired:
                    _unlock_file(handle)
                return not acquired
            finally:
                handle.close()
        finally:
            self._release_local_maintenance(key, exclusive=True)

    @contextmanager
    def maintenance_locks(
        self, *, timeout: float = 300.0
    ) -> Generator[None, None, None]:
        """Hold shared cache and scratch maintenance locks for a writer."""
        with (
            self.maintenance_lock("cache", timeout=timeout),
            self.maintenance_lock("tmp", timeout=timeout),
        ):
            yield

    @contextmanager
    def try_lock(self, key: str) -> Generator[bool, None, None]:
        """Try to acquire a lock without waiting and yield whether it succeeded."""
        manager = self.lock(key, timeout=0.0)
        acquired = False
        try:
            manager.__enter__()
        except ProvisioningError as exc:
            if exc.code != "PYTASK-STORE-301":
                raise
        else:
            acquired = True
        try:
            yield acquired
        finally:
            if acquired:
                manager.__exit__(None, None, None)

    @contextmanager
    def lock(  # noqa: C901, PLR0912, PLR0915
        self, key: str, timeout: float = 300.0
    ) -> Generator[None, None, None]:
        """Acquire an in-process and cross-process lock for one key."""
        _validate_name(key, kind="lock key")
        self._ensure_locks_layout()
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
        pid = os.getpid()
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
                                        "pid": pid,
                                        "pid_start": _process_start_token(pid),
                                        "host": socket.gethostname(),
                                        "created": self.now(),
                                        "token": owner_token,
                                    },
                                    sort_keys=True,
                                )
                                + "\n",
                            )
                            _write_heartbeat(
                                lock_dir, owner_token, self.now, guarded=True
                            )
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
                    clock=self.now,
                    token=owner_token,
                ):
                    yield
            finally:
                _release_disk_lock(lock_dir, owner_token, owner_written=True)
        finally:
            thread_lock.release()
