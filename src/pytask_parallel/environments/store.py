"""Local scratch store for temporary image build directories."""

from __future__ import annotations

import os
import stat
import tempfile
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.environments.errors import ProvisioningError

if TYPE_CHECKING:
    from collections.abc import Callable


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


def _is_within_project(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _validate_store_components(
    path: Path, lexical_root: Path, resolved_root: Path
) -> None:
    current = Path(path.anchor) if path.anchor else Path()
    roots = (lexical_root, resolved_root)
    for part in path.parts:
        if part == path.anchor or part in {"", "."}:
            continue
        if part == "..":
            current = current.parent
            continue
        current = current / part
        if current in roots or not any(
            _is_within_project(current, root) for root in roots
        ):
            continue
        if is_link_like(current):
            msg = (
                f"Environment store path {path} must not contain symlinks "
                "inside the project."
            )
            raise ValueError(msg)


def resolve_store_path(value: object, root: Path) -> Path:
    """Resolve a configured scratch store path against a project root."""
    if value is None:
        value = ".pytask/store"
    if not isinstance(value, str) or not value:
        msg = "Environment store must be a nonempty path string."
        raise TypeError(msg)
    expanded = Path(os.path.expandvars(Path(value).expanduser()))
    path = expanded if expanded.is_absolute() else root / expanded
    if not path.is_absolute():
        path = Path.cwd() / path
    absolute_root = root if root.is_absolute() else Path.cwd() / root
    lexical_root = Path(os.path.normpath(absolute_root))
    resolved_root = root.resolve()
    _validate_store_components(path, lexical_root, resolved_root)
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


class LocalDirectoryStore:
    """Local directory layout for temporary image build directories."""

    def __init__(self, root: Path) -> None:
        self._root = Path(root)

    @property
    def root(self) -> Path:
        """Return the root directory of the store."""
        return self._root

    def validate(self) -> None:
        """Validate an existing store root without creating directories."""
        self._validate_root()

    def ensure(self) -> None:
        """Create the store layout and verify it contains only real directories."""
        self._validate_root()
        _ensure_private_dir(self._root)
        _ensure_private_dir(self._root / "builds")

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
        child = self._root / "builds"
        try:
            child_stat = child.lstat()
        except FileNotFoundError:
            child_stat = None
        except OSError as exc:
            msg = "PYTASK-STORE-300"
            raise ProvisioningError(
                msg,
                f"Cannot inspect store path {child}: {exc}",
                phase="store",
                remediation="Check that the store path is accessible.",
            ) from exc
        if child_stat is not None:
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

    def new_build_dir(self, *, prefix: str = "build-") -> Path:
        """Create a fresh private build directory owned by one build."""
        self.ensure()
        builds = self._root / "builds"
        path = Path(tempfile.mkdtemp(prefix=prefix, dir=builds))
        if os.name == "posix":
            with suppress(OSError):
                path.chmod(0o700)
        return path

    def remove_build_dir(self, path: Path) -> None:
        """Remove a build directory previously returned by ``new_build_dir``."""
        target = Path(path).resolve()
        builds = (self._root / "builds").resolve()
        if not target.is_relative_to(builds) or target == builds:
            msg = f"Refusing to remove build directory outside {builds}: {target}"
            raise ValueError(msg)
        remove_tree(target)
