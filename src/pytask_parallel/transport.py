"""Private file transport for trusted task payloads and worker results."""

from __future__ import annotations

import os
import pickle
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from pathlib import PurePath
from pathlib import PurePosixPath
from pathlib import PureWindowsPath
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from typing import Any
from typing import Protocol

import cloudpickle
from pytask import PPathNode
from pytask import TaskResult
from pytask.tree_util import tree_leaves

from pytask_parallel.typing import is_local_path
from pytask_parallel.utils import prepare_task_for_serialization

if TYPE_CHECKING:
    from pytask import PTask
    from pytask import TaskWorker


class Transfer(Protocol):
    """Serializable transfer settings. Materialize on either side of a job."""

    def stage(self, path: Path) -> bytes:
        """Read the content of an existing file."""

    def materialize(self, artifact: bytes, destination: Path) -> None:
        """Place content at its destination."""


class Transport(Protocol):
    """Resolve each path once on the coordinator."""

    def resolve(self, path: Path) -> Transfer:
        """Choose the transfer for a declared path."""


@dataclass(frozen=True)
class InlineTransport:
    """Carry file contents with the task and its result."""

    def resolve(self, path: Path) -> InlineTransport:  # noqa: ARG002
        """All local files travel inline."""
        return self

    def stage(self, path: Path) -> bytes:
        """Read an existing file."""
        return path.read_bytes()

    def materialize(self, artifact: bytes, destination: Path) -> None:
        """Write an input or a returned product."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(artifact)


@dataclass(frozen=True)
class Entry:
    """The index in the manifest is the submission-local artifact ID."""

    relative: PurePosixPath
    transfer: Transfer
    content: bytes | None
    product: bool


@dataclass(frozen=True)
class Payload:
    """Only these fields cross the worker boundary."""

    task: bytes
    entries: tuple[Entry, ...]


@dataclass(frozen=True)
class RemoteResult:
    """Serialized task result and completed files indexed by artifact ID."""

    result: bytes
    products: dict[int, bytes]


def _absolute(path: Path, root: Path) -> Path:
    return Path(os.path.abspath(root / path))  # noqa: PTH100 - preserve symlink names


def _relative(path: PurePath, root: PurePath, index: int) -> PurePosixPath:
    if path.is_relative_to(root):
        return PurePosixPath("project", *path.relative_to(root).parts)
    return PurePosixPath("external", str(index), path.name)


def _dump(value: object, root: Path, ids: dict[Path, int]) -> bytes:
    # Scoped to this payload. Equal defaults and metadata follow declared files.
    def identify(obj: object) -> tuple[str, int | str] | None:
        if is_local_path(obj):
            index = ids.get(_absolute(Path(str(obj)), root))
            if index is not None:
                return ("file", index)
            # Other concrete paths (e.g. task source) must also unpickle on
            # foreign hosts. Preserve their spelling without staging them.
            return (
                "windows" if isinstance(obj, PureWindowsPath) else "posix",
                str(obj),
            )
        return None

    stream = BytesIO()
    pickler = cloudpickle.CloudPickler(stream)
    pickler.persistent_id = identify
    pickler.dump(value)
    return stream.getvalue()


def _load(data: bytes, paths: tuple[Path, ...]) -> Any:  # noqa: ANN401
    def resolve(ref: tuple[str, int | str]) -> PurePath:
        kind, value = ref
        if kind == "file" and isinstance(value, int) and 0 <= value < len(paths):
            return paths[value]
        if kind in {"windows", "posix"} and isinstance(value, str):
            flavor = PureWindowsPath if kind == "windows" else PurePosixPath
            return Path(value) if isinstance(Path(), flavor) else flavor(value)
        msg = f"Unknown transport path reference {ref!r}"
        raise pickle.UnpicklingError(msg)

    unpickler = pickle.Unpickler(BytesIO(data))  # noqa: S301
    unpickler.persistent_load = resolve
    return unpickler.load()


@dataclass(frozen=True)
class Restoration:
    """Retain the original path mapping on the coordinator."""

    paths: tuple[Path, ...]
    products: dict[int, Transfer]

    def restore(self, response: RemoteResult) -> TaskResult:
        """Publish only declared products and preserve call diagnostics."""
        result: TaskResult = _load(response.result, self.paths)
        if result.exc_info is not None:
            return result
        try:
            if response.products.keys() != self.products.keys():
                msg = "Returned files do not match the declared products."
                raise ValueError(msg)  # noqa: TRY301
            for i, data in response.products.items():
                self.products[i].materialize(data, self.paths[i])
        except Exception as error:  # noqa: BLE001
            result.exc_info = (type(error), error, error.__traceback__)
        return result


def stage_task(
    task: PTask, root: Path, transport: Transport
) -> tuple[Payload, Restoration]:
    """Register local path nodes by value and stage each input once."""
    root = root.absolute()
    inputs: set[Path] = set()
    products: set[Path] = set()
    ids: dict[Path, int] = {}
    for tree, paths in ((task.depends_on, inputs), (task.produces, products)):
        for node in tree_leaves(tree):
            if isinstance(node, PPathNode) and is_local_path(node.path):
                path = _absolute(Path(str(node.path)), root)
                ids.setdefault(path, len(ids))
                paths.add(path)

    entries = []
    for path, index in ids.items():
        transfer = transport.resolve(path)
        content = transfer.stage(path) if path in inputs else None
        entries.append(
            Entry(_relative(path, root, index), transfer, content, path in products)
        )
    prepare_task_for_serialization(task)
    payload = Payload(_dump(task, root, ids), tuple(entries))
    transfers = {i: entry.transfer for i, entry in enumerate(entries) if entry.product}
    return payload, Restoration(tuple(ids), transfers)


def _destination(root: Path, relative: PurePosixPath) -> Path:
    path = root.joinpath(*relative.parts)
    if (
        not relative.parts
        or any(Path(part).name != part or part == ".." for part in relative.parts)
        or not path.resolve().is_relative_to(root.resolve())
    ):
        msg = f"Invalid workspace path {relative!s}"
        raise ValueError(msg)
    return path


def run_remote_task(payload: Payload, worker: TaskWorker) -> RemoteResult:
    """Run in a fresh workspace and collect files before releasing it."""
    with TemporaryDirectory(prefix="pytask-") as directory:
        root = Path(directory)
        paths = tuple(_destination(root, e.relative) for e in payload.entries)
        if len(set(paths)) != len(paths):
            msg = "Workspace paths collide on this worker."
            raise ValueError(msg)
        for path, entry in zip(paths, payload.entries, strict=True):
            path.parent.mkdir(parents=True, exist_ok=True)
            if entry.content is not None:
                entry.transfer.materialize(entry.content, path)

        task = _load(payload.task, paths)
        result = worker.run(task)
        files = {}
        if result.exc_info is None:
            try:
                for i, entry in enumerate(payload.entries):
                    if entry.product:
                        _destination(root, entry.relative)
                        files[i] = entry.transfer.stage(paths[i])
            except Exception as error:  # noqa: BLE001
                result.exc_info = (type(error), error, None)
                files.clear()
        reverse = {path: i for i, path in enumerate(paths)}
        return RemoteResult(_dump(result, root, reverse), files)
