"""Snapshot and materialize local workspaces for remote workers."""

from __future__ import annotations

import fnmatch
import gzip
import hashlib
import os
import posixpath
import re
import shutil
import stat
import tarfile
import tempfile
from contextlib import nullcontext
from contextlib import suppress
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from pathlib import PurePosixPath
from pathlib import PureWindowsPath
from typing import TYPE_CHECKING
from typing import Protocol

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.types import SCHEMA_VERSION
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import canonical_json

if TYPE_CHECKING:
    from contextlib import AbstractContextManager
    from typing import BinaryIO

_MANIFEST_NAME = "manifest.json"
_ARCHIVE_NAME = "snapshot.tar.gz"
_TREE_NAME = "tree"
_TREE_TMP_NAME = "tree.tmp"

_BUILTIN_EXCLUDES = frozenset(
    {
        ".git",
        ".hg",
        ".svn",
        ".venv",
        ".pixi",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".pytask",
        ".tox",
        ".nox",
        "build",
        "dist",
        "node_modules",
    }
)
_BUILTIN_GLOBS = ("*.pyc", "*.egg-info")


class _HashLike(Protocol):
    """Minimal hashing interface used while streaming files."""

    def update(self, data: bytes, /) -> None:
        """Add bytes to the digest."""
        ...


class LeaseLike(Protocol):
    """Lease operation required to pin a source snapshot during GC."""

    def add_source(self, digest: str) -> None:
        """Protect one source snapshot digest from garbage collection."""
        ...


class ArtifactStoreLike(Protocol):
    """Artifact store operations required to publish workspace snapshots."""

    def source_dir(self, digest: str) -> Path:
        """Return the directory holding a source snapshot."""
        ...

    def source_ready(self, digest: str) -> bool:
        """Return whether a source snapshot is complete and usable."""
        ...

    def mark_source_ready(self, digest: str) -> None:
        """Mark a materialized source snapshot as ready."""
        ...

    def remove_source(self, digest: str) -> None:
        """Delete a partial source snapshot."""
        ...

    def lock(self, key: str, timeout: float = 300.0) -> AbstractContextManager[None]:
        """Acquire an exclusive lock for a source snapshot operation."""
        ...


@dataclass(frozen=True)
class _IgnoreRule:
    """One parsed ignore pattern."""

    base: str
    regex: re.Pattern[str]
    anchored: bool
    dir_only: bool
    negated: bool


@dataclass(frozen=True)
class _Candidate:
    """A file or symlink selected for the workspace snapshot."""

    rel_path: str
    path: Path
    is_symlink: bool
    size: int
    mtime_ns: int
    ctime_ns: int
    executable: bool


@dataclass(frozen=True)
class _SnapshotBuild:
    """A completed snapshot staged in a temporary directory."""

    digest: str
    manifest_bytes: bytes
    archive_path: Path


class _ChangedDuringReadError(Exception):
    """Raised when a file changes while the snapshot is being built."""


class _HashingReader:
    """Hash bytes while ``tarfile`` streams a file into the archive."""

    def __init__(
        self,
        stream: BinaryIO,
        hasher: _HashLike,
        *,
        label: str,
        limit: int | None,
    ) -> None:
        self._stream = stream
        self._hasher = hasher
        self._label = label
        self._limit = limit
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        """Read and hash the next chunk of the wrapped stream."""
        data = self._stream.read(size)
        if not data:
            return data
        self._hasher.update(data)
        self.bytes_read += len(data)
        if self._limit is not None and self.bytes_read > self._limit:
            msg = "PYTASK-WORKSPACE-201"
            raise _workspace_error(
                msg,
                "Workspace exceeds the configured maximum size.",
                remediation=(
                    "Increase workspace.max_bytes, add ignore rules, or use "
                    "workspace.exclude to omit large files."
                ),
                details=(
                    f"File {self._label!r} pushes the snapshot past the limit "
                    f"of {self._limit} additional bytes."
                ),
            )
        return data


def _workspace_error(
    code: str,
    message: str,
    *,
    remediation: str,
    details: str | None = None,
) -> ProvisioningError:
    """Create a provisioning error for workspace snapshot operations."""
    return ProvisioningError(
        code,
        message,
        phase="snapshot",
        remediation=remediation,
        details=details,
    )


@lru_cache(maxsize=512)
def _glob_to_regex(pattern: str) -> re.Pattern[str]:  # noqa: C901, PLR0912
    """Translate a POSIX-style glob pattern into a regular expression."""
    parts: list[str] = []
    index = 0
    length = len(pattern)
    while index < length:
        char = pattern[index]
        if char == "*":
            if index + 1 < length and pattern[index + 1] == "*":
                end = index + 2
                while end < length and pattern[end] == "*":
                    end += 1
                if end < length and pattern[end] == "/":
                    parts.append("(?:.*/)?")
                    index = end + 1
                else:
                    parts.append(".*")
                    index = end
            else:
                parts.append("[^/]*")
                index += 1
        elif char == "?":
            parts.append("[^/]")
            index += 1
        elif char == "[":
            end = index + 1
            if end < length and pattern[end] in ("!", "^"):
                end += 1
            if end < length and pattern[end] == "]":
                end += 1
            while end < length and pattern[end] != "]":
                end += 1
            if end >= length:
                parts.append(re.escape(char))
                index += 1
            else:
                content = pattern[index + 1 : end]
                if content.startswith("!"):
                    content = "^" + content[1:]
                parts.append("[" + content + "]")
                index = end + 1
        else:
            parts.append(re.escape(char))
            index += 1
    return re.compile("^" + "".join(parts) + "$")


def _parse_ignore_line(
    raw_line: str,
    *,
    base: str,
) -> _IgnoreRule | None:
    """Parse one ignore file line into a rule."""
    line = raw_line.strip()
    if not line or line.startswith("#"):
        return None
    negated = line.startswith("!")
    if negated:
        line = line[1:]
    if not line:
        return None
    dir_only = line.endswith("/")
    if dir_only:
        line = line.rstrip("/")
    if not line:
        return None
    anchored = line.startswith("/")
    if anchored:
        line = line[1:]
    if not line:
        return None
    if "/" in line:
        anchored = True
    return _IgnoreRule(
        base=base,
        regex=_glob_to_regex(line),
        anchored=anchored,
        dir_only=dir_only,
        negated=negated,
    )


def _parse_ignore_file(path: Path, *, base: str) -> tuple[_IgnoreRule, ...]:
    """Parse a regular ignore file if present."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return ()
    except OSError:
        return ()
    if not stat.S_ISREG(info.st_mode):
        return ()
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ()
    rules: list[_IgnoreRule] = []
    for raw_line in text.splitlines():
        rule = _parse_ignore_line(raw_line, base=base)
        if rule is not None:
            rules.append(rule)
    return tuple(rules)


def _rule_matches(rule: _IgnoreRule, rel_path: str, *, is_dir: bool) -> bool:
    """Return whether an ignore rule matches a relative path."""
    if rule.dir_only and not is_dir:
        return False
    if rule.base:
        prefix = rule.base + "/"
        if not rel_path.startswith(prefix):
            return False
        candidate = rel_path[len(prefix) :]
    else:
        candidate = rel_path
    if not rule.anchored:
        candidate = candidate.rsplit("/", 1)[-1]
    return rule.regex.match(candidate) is not None


def _is_ignored(
    rules: tuple[_IgnoreRule, ...],
    rel_path: str,
    *,
    is_dir: bool,
) -> bool:
    """Evaluate ordered ignore rules, with the last match winning."""
    ignored = False
    for rule in rules:
        if _rule_matches(rule, rel_path, is_dir=is_dir):
            ignored = not rule.negated
    return ignored


def _is_builtin_excluded(name: str) -> bool:
    """Return whether a single path component is a built-in exclusion."""
    return name in _BUILTIN_EXCLUDES or any(
        fnmatch.fnmatchcase(name, pattern) for pattern in _BUILTIN_GLOBS
    )


def _explicit_pattern_matches(
    pattern: str,
    rel_path: str,
    *,
    is_dir: bool,
) -> bool:
    """Match an explicit include or exclude glob against a relative path."""
    dir_only = pattern.endswith("/")
    if dir_only:
        pattern = pattern.rstrip("/")
        if not is_dir:
            return False
    return _glob_to_regex(pattern).match(rel_path) is not None


def _matches_any(
    patterns: tuple[str, ...],
    rel_path: str,
    *,
    is_dir: bool,
) -> bool:
    """Return whether any explicit glob matches a relative path."""
    return any(
        _explicit_pattern_matches(pattern, rel_path, is_dir=is_dir)
        for pattern in patterns
    )


def _register_case_path(seen: dict[str, str], rel_path: str) -> None:
    """Record a path and reject case-insensitive collisions."""
    key = rel_path.casefold()
    previous = seen.get(key)
    if previous is not None and previous != rel_path:
        msg = "PYTASK-WORKSPACE-204"
        raise _workspace_error(
            msg,
            "Workspace contains paths that collide on case-insensitive filesystems.",
            remediation="Rename or ignore one of the conflicting paths.",
            details=f"Conflicting paths: {previous!r} and {rel_path!r}",
        )
    seen[key] = rel_path


def _scan_tree(  # noqa: C901, PLR0915
    root: Path,
    spec: WorkspaceSpec,
) -> list[_Candidate]:
    """Walk the live working tree and select entries for the snapshot."""
    candidates: list[_Candidate] = []
    seen: dict[str, str] = {}
    include = tuple(spec.include)
    exclude = tuple(spec.exclude)

    def walk(  # noqa: C901, PLR0912
        directory: Path,
        rel_dir: str,
        inherited_rules: tuple[_IgnoreRule, ...],
    ) -> None:
        new_rules: list[_IgnoreRule] = []
        if spec.respect_gitignore:
            new_rules.extend(_parse_ignore_file(directory / ".gitignore", base=rel_dir))
        if not rel_dir and spec.use_pytaskignore:
            new_rules.extend(
                _parse_ignore_file(directory / ".pytaskignore", base=rel_dir)
            )
        rules = (*inherited_rules, *new_rules)
        try:
            with os.scandir(directory) as iterator:
                entries = sorted(iterator, key=lambda item: item.name)
        except OSError as exc:
            msg = "PYTASK-WORKSPACE-206"
            raise _workspace_error(
                msg,
                "Could not read a directory while snapshotting the workspace.",
                remediation="Check workspace permissions and retry.",
                details=f"{directory}: {exc}",
            ) from exc
        for entry in entries:
            name = entry.name
            if _is_builtin_excluded(name):
                continue
            rel_path = f"{rel_dir}/{name}" if rel_dir else name
            full_path = Path(entry.path)
            try:
                entry_stat = full_path.lstat()
            except OSError as exc:
                msg = "PYTASK-WORKSPACE-206"
                raise _workspace_error(
                    msg,
                    "Could not inspect a workspace entry.",
                    remediation="Check workspace permissions and retry.",
                    details=f"{full_path}: {exc}",
                ) from exc
            mode = entry_stat.st_mode
            is_symlink = stat.S_ISLNK(mode)
            is_dir = stat.S_ISDIR(mode) and not is_symlink
            excluded = _matches_any(exclude, rel_path, is_dir=is_dir) or (
                is_dir
                and any(
                    pattern.endswith("/**")
                    and _explicit_pattern_matches(pattern[:-3], rel_path, is_dir=True)
                    for pattern in exclude
                )
            )
            if excluded:
                continue
            ignored = _is_ignored(rules, rel_path, is_dir=is_dir)
            if is_dir:
                if not include and ignored:
                    continue
                _register_case_path(seen, rel_path)
                walk(full_path, rel_path, rules)
                continue
            if include:
                if not _matches_any(include, rel_path, is_dir=False):
                    continue
            elif ignored:
                continue
            if not is_symlink and not stat.S_ISREG(mode):
                msg = "PYTASK-WORKSPACE-202"
                raise _workspace_error(
                    msg,
                    "Workspace contains an unsupported special file.",
                    remediation=(
                        "Remove the socket, FIFO, or device from the workspace."
                    ),
                    details=f"Unsupported entry: {rel_path}",
                )
            _register_case_path(seen, rel_path)
            candidates.append(
                _Candidate(
                    rel_path=rel_path,
                    path=full_path,
                    is_symlink=is_symlink,
                    size=entry_stat.st_size,
                    mtime_ns=entry_stat.st_mtime_ns,
                    ctime_ns=entry_stat.st_ctime_ns,
                    executable=False if is_symlink else bool(mode & 0o111),
                )
            )

    walk(root, "", ())
    candidates.sort(key=lambda candidate: candidate.rel_path)
    return candidates


def _post_read_stat(path: Path) -> os.stat_result:
    """Return fresh lstat metadata used to detect mid-read changes."""
    return os.lstat(path)


def _check_unchanged(candidate: _Candidate) -> None:
    """Compare post-read metadata with the metadata captured during scanning."""
    try:
        current = _post_read_stat(candidate.path)
    except OSError as exc:
        raise _ChangedDuringReadError(candidate.rel_path) from exc
    if (
        current.st_size,
        current.st_mtime_ns,
        current.st_ctime_ns,
    ) != (candidate.size, candidate.mtime_ns, candidate.ctime_ns):
        raise _ChangedDuringReadError(candidate.rel_path)


def _tar_info(name: str, *, mode: int) -> tarfile.TarInfo:
    """Create a normalized deterministic tar header."""
    info = tarfile.TarInfo(name=name)
    info.mode = mode
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    info.mtime = 0
    return info


def _add_regular_file(
    candidate: _Candidate,
    tar: tarfile.TarFile,
    *,
    remaining_bytes: int | None,
) -> tuple[dict[str, object], int]:
    """Stream one regular file into the tar archive and manifest entry."""
    hasher = hashlib.sha256()
    info = _tar_info(
        candidate.rel_path,
        mode=0o755 if candidate.executable else 0o644,
    )
    info.type = tarfile.REGTYPE
    info.size = candidate.size
    try:
        with candidate.path.open("rb") as stream:
            reader = _HashingReader(
                stream,
                hasher,
                label=candidate.rel_path,
                limit=remaining_bytes,
            )
            try:
                tar.addfile(info, reader)
            except OSError as exc:
                raise _ChangedDuringReadError(candidate.rel_path) from exc
    except FileNotFoundError as exc:
        raise _ChangedDuringReadError(candidate.rel_path) from exc
    if reader.bytes_read != candidate.size:
        raise _ChangedDuringReadError(candidate.rel_path)
    _check_unchanged(candidate)
    entry: dict[str, object] = {
        "path": candidate.rel_path,
        "type": "file",
        "size": reader.bytes_read,
        "sha256": hasher.hexdigest(),
        "executable": candidate.executable,
    }
    return entry, reader.bytes_read


def _symlink_escape_error(rel_path: str, target: str) -> ProvisioningError:
    """Create an error for a symlink escaping the snapshot root."""
    return _workspace_error(
        "PYTASK-WORKSPACE-203",
        "Workspace contains a symlink that escapes the snapshot root.",
        remediation=("Replace the symlink with a relative link inside the workspace."),
        details=f"Symlink {rel_path!r} points to {target!r}.",
    )


def _validate_symlink_target(root: Path, rel_path: str, target: str) -> None:
    """Reject absolute symlinks and symlinks that escape the snapshot root."""
    if (
        not target
        or PurePosixPath(target).is_absolute()
        or PureWindowsPath(target).is_absolute()
        or PureWindowsPath(target).drive
        or target.startswith(("/", "\\"))
    ):
        raise _symlink_escape_error(rel_path, target)
    parent = posixpath.dirname(rel_path)
    normalized = posixpath.normpath(posixpath.join(parent, target.replace("\\", "/")))
    if normalized == ".." or normalized.startswith(("../", "/")):
        raise _symlink_escape_error(rel_path, target)
    resolved = (root / rel_path).parent.joinpath(target).resolve(strict=False)
    try:
        resolved.relative_to(root.resolve())
    except ValueError as exc:
        raise _symlink_escape_error(rel_path, target) from exc
    except (OSError, RuntimeError) as exc:
        raise _symlink_escape_error(rel_path, target) from exc


def _add_symlink(
    candidate: _Candidate,
    tar: tarfile.TarFile,
    *,
    root: Path,
) -> dict[str, object]:
    """Add one safe relative symlink to the archive and manifest entry."""
    try:
        target = str(candidate.path.readlink())
    except OSError as exc:
        raise _ChangedDuringReadError(candidate.rel_path) from exc
    _validate_symlink_target(root, candidate.rel_path, target)
    _check_unchanged(candidate)
    target = target.replace("\\", "/")
    target_bytes = target.encode("utf-8")
    info = _tar_info(candidate.rel_path, mode=0o755)
    info.type = tarfile.SYMTYPE
    info.linkname = target
    info.size = 0
    tar.addfile(info)
    return {
        "path": candidate.rel_path,
        "type": "symlink",
        "size": len(target_bytes),
        "sha256": hashlib.sha256(target_bytes).hexdigest(),
        "executable": False,
        "target": target,
    }


def _build_snapshot(
    root: Path,
    spec: WorkspaceSpec,
    attempt_dir: Path,
) -> _SnapshotBuild:
    """Build the canonical manifest and deterministic archive once."""
    candidates = _scan_tree(root, spec)
    attempt_dir.mkdir(parents=True, exist_ok=True)
    archive_path = attempt_dir / _ARCHIVE_NAME
    entries: list[dict[str, object]] = []
    total_bytes = 0
    with (
        archive_path.open("wb") as raw_stream,
        gzip.GzipFile(
            filename="",
            mode="wb",
            fileobj=raw_stream,
            mtime=0,
        ) as gzip_stream,
        tarfile.open(
            fileobj=gzip_stream,
            mode="w",
            format=tarfile.GNU_FORMAT,
        ) as tar,
    ):
        for candidate in candidates:
            if candidate.is_symlink:
                entries.append(_add_symlink(candidate, tar, root=root))
                continue
            remaining = (
                None if spec.max_bytes is None else max(spec.max_bytes - total_bytes, 0)
            )
            entry, size = _add_regular_file(
                candidate,
                tar,
                remaining_bytes=remaining,
            )
            entries.append(entry)
            total_bytes += size
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "entries": entries,
    }
    manifest_bytes = (canonical_json(manifest) + "\n").encode("utf-8")
    digest = hashlib.sha256(manifest_bytes).hexdigest()
    return _SnapshotBuild(
        digest=digest,
        manifest_bytes=manifest_bytes,
        archive_path=archive_path,
    )


def _validate_archive_path(name: str) -> tuple[str, ...]:
    """Validate and split a tar member path."""
    if (
        not name
        or name.startswith(("/", "\\"))
        or "\\" in name
        or PureWindowsPath(name).is_absolute()
        or PureWindowsPath(name).drive
    ):
        msg = f"Unsupported archive path: {name!r}"
        raise _unsafe_archive_error(msg)
    parts = name.split("/")
    if any(part in ("", ".", "..") for part in parts):
        msg = f"Unsupported archive path: {name!r}"
        raise _unsafe_archive_error(msg)
    return tuple(parts)


def _unsafe_archive_error(message: str) -> ProvisioningError:
    """Create an error for an unsafe or corrupt workspace archive."""
    return _workspace_error(
        "PYTASK-WORKSPACE-205",
        "Workspace archive contains an unsafe or unsupported entry.",
        remediation=(
            "Delete the cached source snapshot and rebuild it from a trusted workspace."
        ),
        details=message,
    )


def _validate_archive_link(
    destination: Path,
    link_parts: tuple[str, ...],
    target: str,
) -> None:
    """Reject archive symlinks with absolute or escaping targets."""
    if (
        not target
        or target.startswith(("/", "\\"))
        or PurePosixPath(target).is_absolute()
        or PureWindowsPath(target).is_absolute()
        or PureWindowsPath(target).drive
    ):
        joined = "/".join(link_parts)
        msg = f"Symlink {joined!r} has absolute target {target!r}"
        raise _unsafe_archive_error(msg)
    parent = "/".join(link_parts[:-1])
    normalized = posixpath.normpath(posixpath.join(parent, target.replace("\\", "/")))
    if normalized == ".." or normalized.startswith(("../", "/")):
        joined = "/".join(link_parts)
        msg = f"Symlink {joined!r} escapes the extraction root"
        raise _unsafe_archive_error(msg)
    resolved = (
        destination.joinpath(*link_parts[:-1]).joinpath(target).resolve(strict=False)
    )
    try:
        resolved.relative_to(destination)
    except ValueError as exc:
        joined = "/".join(link_parts)
        msg = f"Symlink {joined!r} escapes the extraction root"
        raise _unsafe_archive_error(msg) from exc
    except (OSError, RuntimeError) as exc:
        joined = "/".join(link_parts)
        msg = f"Symlink {joined!r} escapes the extraction root"
        raise _unsafe_archive_error(msg) from exc


def _apply_mode(path: Path, mode: int) -> None:
    """Apply a normalized POSIX mode to an extracted path."""
    with suppress(OSError):
        path.chmod(mode)


def _ensure_archive_parents(
    destination: Path,
    parts: tuple[str, ...],
) -> Path:
    """Create parent directories without traversing symlinks."""
    current = destination
    for part in parts:
        current = current / part
        if current.is_symlink():
            msg = f"Archive entry traverses symlink {'/'.join(parts)!r}"
            raise _unsafe_archive_error(msg)
        if current.exists():
            if not current.is_dir():
                msg = f"Archive entry conflicts with file {'/'.join(parts)!r}"
                raise _unsafe_archive_error(msg)
            continue
        current.mkdir()
        _apply_mode(current, 0o755)
    return current


def extract_workspace_archive(archive: Path, destination: Path) -> None:  # noqa: C901
    """Safely extract a snapshot archive into a destination directory."""
    target_root = destination.resolve()
    target_root.mkdir(parents=True, exist_ok=True)
    try:
        with tarfile.open(archive, mode="r:gz") as tar:
            for member in tar:
                parts = _validate_archive_path(member.name)
                if member.isdir():
                    directory = _ensure_archive_parents(target_root, parts)
                    _apply_mode(directory, 0o755)
                    continue
                if member.issym():
                    _validate_archive_link(target_root, parts, member.linkname)
                    parent = _ensure_archive_parents(target_root, parts[:-1])
                    path = parent / parts[-1]
                    if path.exists() or path.is_symlink():
                        msg = f"Duplicate archive entry: {member.name!r}"
                        raise _unsafe_archive_error(msg)
                    try:
                        path.symlink_to(member.linkname)
                    except OSError as exc:
                        msg = f"Could not create symlink {member.name!r}: {exc}"
                        raise _unsafe_archive_error(msg) from exc
                    continue
                if member.isfile():
                    parent = _ensure_archive_parents(target_root, parts[:-1])
                    path = parent / parts[-1]
                    if path.exists() or path.is_symlink():
                        msg = f"Duplicate archive entry: {member.name!r}"
                        raise _unsafe_archive_error(msg)
                    extracted = tar.extractfile(member)
                    if extracted is None:
                        msg = f"Archive file has no content: {member.name!r}"
                        raise _unsafe_archive_error(msg)
                    with extracted, path.open("wb") as output:
                        shutil.copyfileobj(extracted, output, 1024 * 1024)
                    mode = 0o755 if member.mode & 0o111 else 0o644
                    _apply_mode(path, mode)
                    continue
                msg = f"Unsupported archive entry type for {member.name!r}"
                raise _unsafe_archive_error(msg)
    except ProvisioningError:
        raise
    except (OSError, tarfile.TarError, EOFError) as exc:
        msg = "PYTASK-WORKSPACE-205"
        raise _workspace_error(
            msg,
            "Could not extract the workspace snapshot archive.",
            remediation="Delete the cached source snapshot and retry.",
            details=f"{type(exc).__name__}: {exc}",
        ) from exc


def _remove_tree(path: Path) -> None:
    """Remove a file, symlink, or directory tree if it exists."""
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


def _materialize_source(
    destination: Path,
    build: _SnapshotBuild,
) -> None:
    """Extract and publish a snapshot inside its final source directory."""
    destination.mkdir(parents=True, exist_ok=True)
    tree = destination / _TREE_NAME
    staging = destination / _TREE_TMP_NAME
    _remove_tree(staging)
    _remove_tree(tree)
    extract_workspace_archive(build.archive_path, staging)
    staging.replace(tree)
    (destination / _MANIFEST_NAME).write_bytes(build.manifest_bytes)
    shutil.copyfile(build.archive_path, destination / _ARCHIVE_NAME)


def _cleanup_failed_source(store: ArtifactStoreLike, digest: str) -> None:
    """Best-effort removal of a failed source snapshot."""
    with suppress(Exception):
        store.remove_source(digest)


def _prepared_workspace(
    root: Path,
    store: ArtifactStoreLike,
    digest: str,
) -> PreparedWorkspace:
    """Return the prepared workspace pointing at the artifact store."""
    destination = Path(store.source_dir(digest))
    tree = destination / _TREE_NAME
    return PreparedWorkspace(
        digest=digest,
        root=tree,
        archive=destination / _ARCHIVE_NAME,
        manifest_path=destination / _MANIFEST_NAME,
        source_map={str(root): str(tree)},
    )


def snapshot_workspace(  # noqa: C901, PLR0912
    spec: WorkspaceSpec,
    store: ArtifactStoreLike,
    *,
    lease: LeaseLike | None = None,
) -> PreparedWorkspace:
    """Snapshot a live workspace tree into an artifact store.

    The snapshot includes every file and symlink in the working tree unless it is
    excluded by a built-in rule, an ignore file, or ``spec.exclude``. Ignore files
    follow basic gitignore semantics: blank lines and comments are skipped, ``!``
    negates a rule, a trailing slash restricts a rule to directories, a leading
    slash anchors it to the ignore file's directory, and patterns without a slash
    match basenames at any depth. Nested ``.gitignore`` files are relative to their
    own directory; ``.pytaskignore`` is read only from the workspace root.

    When ``spec.include`` is non-empty, it acts as a whitelist of POSIX glob
    patterns relative to the workspace root and can re-include paths ignored by
    ignore files. Built-in excludes always apply, and ``spec.exclude`` always wins
    over both ignore files and includes. Symlinks escaping the workspace root and
    special files (sockets, FIFOs, devices) are rejected. Snapshots store a
    deterministic manifest and tar.gz archive keyed by the manifest digest.
    """
    if spec.sync == "off":
        return PreparedWorkspace(
            digest="",
            root=spec.root,
            archive=None,
            manifest_path=None,
            source_map={},
        )
    root = Path(spec.root).resolve()
    if not root.is_dir():
        msg = "PYTASK-WORKSPACE-206"
        raise _workspace_error(
            msg,
            "Workspace root is not an accessible directory.",
            remediation="Check the configured workspace root path.",
            details=f"Workspace root: {spec.root}",
        )
    with tempfile.TemporaryDirectory(prefix="pytask-workspace-") as temp_dir:
        build: _SnapshotBuild | None = None
        for attempt in range(2):
            attempt_dir = Path(temp_dir) / f"attempt-{attempt}"
            try:
                build = _build_snapshot(root, spec, attempt_dir)
                break
            except _ChangedDuringReadError as exc:
                if attempt == 1:
                    msg = "PYTASK-WORKSPACE-200"
                    raise _workspace_error(
                        msg,
                        "Workspace files changed while the snapshot was being built.",
                        remediation=(
                            "Stop modifying workspace files while the snapshot is "
                            "created, then retry."
                        ),
                        details=f"Path changed during read: {exc}",
                    ) from exc
        if build is None:
            msg = "PYTASK-WORKSPACE-200"
            raise _workspace_error(
                msg,
                "Workspace snapshot did not produce a manifest.",
                remediation="Retry after workspace files stop changing.",
            )
        digest = build.digest

        def _artifacts_ready() -> bool:
            if not store.source_ready(digest):
                return False
            destination = Path(store.source_dir(digest))
            return all(
                (
                    (destination / _TREE_NAME).is_dir(),
                    (destination / _MANIFEST_NAME).is_file(),
                    (destination / _ARCHIVE_NAME).is_file(),
                )
            )

        if lease is None and _artifacts_ready():
            return _prepared_workspace(root, store, digest)
        with store.lock(f"source-{digest}"):
            maintenance_factory = getattr(store, "maintenance_locks", None)
            maintenance = (
                maintenance_factory()
                if callable(maintenance_factory)
                else nullcontext()
            )
            with maintenance:
                if _artifacts_ready():
                    if lease is not None:
                        lease.add_source(digest)
                    return _prepared_workspace(root, store, digest)
                if store.source_ready(digest):
                    store.remove_source(digest)
                try:
                    destination = Path(store.source_dir(digest))
                    _materialize_source(destination, build)
                    store.mark_source_ready(digest)
                    if lease is not None:
                        lease.add_source(digest)
                except ProvisioningError:
                    _cleanup_failed_source(store, digest)
                    raise
                except Exception as exc:
                    _cleanup_failed_source(store, digest)
                    msg = "PYTASK-WORKSPACE-205"
                    raise _workspace_error(
                        msg,
                        "Failed to materialize the workspace snapshot in the store.",
                        remediation=(
                            "Check artifact store permissions and free space, "
                            "then retry."
                        ),
                        details=f"{type(exc).__name__}: {exc}",
                    ) from exc
        return _prepared_workspace(root, store, digest)


class WorkspaceManager:
    """Small wrapper around :func:`snapshot_workspace` bound to a store."""

    def __init__(self, store: ArtifactStoreLike) -> None:
        """Store the artifact store used for snapshots."""
        self._store = store

    def snapshot(self, spec: WorkspaceSpec) -> PreparedWorkspace:
        """Snapshot a workspace using the bound artifact store."""
        return snapshot_workspace(spec, self._store)
