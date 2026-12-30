"""Local filesystem store for source snapshots and temporary build directories."""

from __future__ import annotations

import os
import stat
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.errors import ProvisioningError

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Generator

_POLL_INTERVAL = 0.05
_ALLOWED_NAME_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
)
_THREAD_LOCKS: dict[str, threading.Lock] = {}
_THREAD_LOCKS_GUARD = threading.Lock()


def _validate_name(value: str, *, kind: str) -> str:
    """Validate a single path component used as a snapshot digest or lock key."""
    if (
        not isinstance(value, str)
        or not value
        or value in {".", ".."}
        or any(char not in _ALLOWED_NAME_CHARS for char in value)
    ):
        msg = (
            "Invalid "
            + kind
            + f" {value!r}: expected only letters, digits, '.', '_' or '-'."
        )
        msg_0 = "PYTASK-STORE-302"
        raise ProvisioningError(
            msg_0,
            msg,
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


def is_link_like(path: Path) -> bool:
    """Return whether a path itself is a symlink, junction or reparse point."""
    try:
        info = path.lstat()
    except OSError:
        return False
    return _stat_is_link(info)


def resolve_store_path(value: object, root: Path) -> Path:
    """Resolve a configured scratch store path against a project root."""
    if value is None:
        value = ".pytask/store"
    if not isinstance(value, str) or not value:
        msg = "Environment store must be a nonempty path string."
        raise TypeError(msg)
    expanded = Path(os.path.expandvars(Path(value).expanduser()))
    path = expanded if expanded.is_absolute() else root / expanded
    resolved_root = root.resolve()
    lexical = Path(os.path.normpath(path))
    if not lexical.is_absolute():
        lexical = Path(os.path.normpath(Path.cwd() / lexical))
    try:
        relative = lexical.relative_to(resolved_root)
    except ValueError:
        relative = None
    if relative is not None:
        current = resolved_root
        for part in relative.parts:
            if part == "..":
                current = current.parent
                continue
            current = current / part
            if is_link_like(current):
                msg = (
                    f"Environment store path {path} must not contain symlinks "
                    "inside the project."
                )
                raise ValueError(msg)
    resolved = path.resolve()
    if resolved == resolved_root:
        msg = (
            "Environment store must be a dedicated subdirectory, not the project "
            "root itself."
        )
        raise ValueError(msg)
    return resolved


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
                remediation="Choose a directory path for the store.",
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


def remove_tree(path: Path) -> None:  # noqa: C901, PLR0912, PLR0915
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


def _thread_lock_for(path: Path) -> threading.Lock:
    """Return the shared in-process lock guarding a lock file path."""
    registry_key = os.path.normcase(str(path.resolve()))
    with _THREAD_LOCKS_GUARD:
        lock = _THREAD_LOCKS.get(registry_key)
        if lock is None:
            lock = threading.Lock()
            _THREAD_LOCKS[registry_key] = lock
        return lock


def _try_lock_file(handle: Any) -> bool:  # noqa: ANN401
    try:
        if os.name == "nt":
            import msvcrt  # noqa: PLC0415

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl  # noqa: PLC0415

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _unlock_file(handle: Any) -> None:  # noqa: ANN401
    with suppress(OSError):
        if os.name == "nt":
            import msvcrt  # noqa: PLC0415

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl  # noqa: PLC0415

            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class LocalDirectoryStore:
    """Local directory layout for source snapshots and temporary build dirs."""

    def __init__(self, root: Path) -> None:
        self._root = Path(root)

    @property
    def root(self) -> Path:
        """Return the root directory of the store."""
        return self._root

    def ensure(self) -> None:
        """Create the store layout and verify it contains only real directories."""
        self._validate_root()
        _ensure_private_dir(self._root)
        for name in ("sources", "locks", "builds"):
            _ensure_private_dir(self._root / name)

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
                remediation="Choose a directory path for the store.",
            )
        for name in ("sources", "locks", "builds"):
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

    def _sources_dir(self) -> Path:
        return self._root / "sources"

    def _locks_dir(self) -> Path:
        return self._root / "locks"

    def _builds_dir(self) -> Path:
        return self._root / "builds"

    def source_dir(self, digest: str) -> Path:
        """Return the directory for a source snapshot without creating it."""
        _validate_name(digest, kind="source digest")
        path = self._sources_dir() / digest
        raise_if_link(path, kind="source snapshot")
        return path

    def source_ready(self, digest: str) -> bool:
        """Return whether a source snapshot has its tree, manifest and archive."""
        source_dir = self.source_dir(digest)
        return all(
            (
                (source_dir / "tree").is_dir(),
                (source_dir / "manifest.json").is_file(),
                (source_dir / "snapshot.tar.gz").is_file(),
            )
        )

    def remove_source(self, digest: str) -> None:
        """Remove an extracted source snapshot if it exists."""
        remove_tree(self.source_dir(digest))

    def new_build_dir(self, *, prefix: str = "build-") -> Path:
        """Create a fresh private build directory owned by one build."""
        self.ensure()
        builds = self._builds_dir()
        path = Path(tempfile.mkdtemp(prefix=prefix, dir=builds))
        if os.name == "posix":
            with suppress(OSError):
                path.chmod(0o700)
        return path

    def remove_build_dir(self, path: Path) -> None:
        """Remove a build directory previously returned by ``new_build_dir``."""
        target = Path(path).resolve()
        builds = self._builds_dir().resolve()
        if not target.is_relative_to(builds) or target == builds:
            msg = f"Refusing to remove build directory outside {builds}: {target}"
            raise ValueError(msg)
        remove_tree(target)

    @contextmanager
    def lock(self, key: str, timeout: float = 300.0) -> Generator[None, None, None]:
        """Acquire an in-process and cross-process advisory lock for one key."""
        _validate_name(key, kind="lock key")
        self.ensure()
        lock_path = self._locks_dir() / f"{key}.lock"
        deadline = time.monotonic() + max(0.0, timeout)
        thread_lock = _thread_lock_for(lock_path)
        remaining = max(0.0, deadline - time.monotonic())
        acquired = thread_lock.acquire(timeout=remaining)
        if not acquired:
            self._lock_timeout(key, lock_path, timeout)
        try:
            with lock_path.open("a+b") as handle:
                if os.name == "nt":
                    handle.seek(0, os.SEEK_END)
                    if handle.tell() == 0:
                        handle.write(b"\0")
                        handle.flush()
                while not _try_lock_file(handle):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._lock_timeout(key, lock_path, timeout)
                    time.sleep(min(_POLL_INTERVAL, remaining))
                try:
                    yield
                finally:
                    _unlock_file(handle)
        finally:
            thread_lock.release()

    @staticmethod
    def _lock_timeout(key: str, lock_path: Path, timeout: float) -> None:
        msg = "PYTASK-STORE-301"
        raise ProvisioningError(
            msg,
            f"Timed out after {timeout:g}s waiting for lock {key!r} at {lock_path}.",
            phase="store",
            remediation=(
                "Wait for the process holding the lock to finish, then retry."
            ),
        )


def raise_if_link(path: Path, *, kind: str) -> None:
    """Reject a direct symlink or reparse entry in store artifact directories."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    except OSError as exc:
        msg = "PYTASK-STORE-306"
        raise ProvisioningError(
            msg,
            f"Cannot inspect {kind} at {path}: {exc}",
            phase="store",
            remediation="Check store permissions and retry.",
        ) from exc
    if _stat_is_link(info):
        msg = "PYTASK-STORE-306"
        raise ProvisioningError(
            msg,
            f"Refusing to use symlink or reparse point as {kind} at {path}.",
            phase="store",
            remediation="Remove the link and let pytask recreate the store entry.",
        )


def process_is_alive(pid: int) -> bool:  # noqa: PLR0911
    """Return whether a process id is alive on the current host."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes  # noqa: PLC0415
        from ctypes import wintypes  # noqa: PLC0415

        process_query_limited_information = 0x1000
        error_access_denied = 5
        still_active = 259
        win_dll = getattr(ctypes, "WinDLL", None)
        if win_dll is None:
            return False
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
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (OSError, OverflowError):
        return False
    return True
