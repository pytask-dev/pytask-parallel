"""Contains utility functions."""

from __future__ import annotations

import importlib.util
import inspect
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

import cloudpickle
from pytask import NodeLoadError
from pytask import PNode
from pytask import PPathNode
from pytask import PProvisionalNode
from pytask import TaskResult
from pytask import load_task_arguments

from pytask_parallel.nodes import RemotePathNode
from pytask_parallel.typing import is_local_path

if TYPE_CHECKING:
    from collections.abc import Callable
    from concurrent.futures import Future
    from types import ModuleType
    from types import TracebackType

    from pytask import PTask
    from pytask.tree_util import PyTree


try:
    from coiled.function import Function as CoiledFunction
except ImportError:

    class CoiledFunction: ...


__all__ = [
    "create_kwargs_for_task",
    "get_module",
    "parse_future_result",
    "should_pickle_module_by_value",
    "strip_annotation_locals",
]


def parse_future_result(
    future: Future[TaskResult],
) -> TaskResult:
    """Parse the result of a future."""
    # An exception was raised before the task was executed.
    future_exception = future.exception()
    if future_exception is not None:
        exc_info = _parse_future_exception(future_exception)
        return TaskResult(
            carry_over_products=None,
            warning_reports=[],
            exc_info=exc_info,
            stdout="",
            stderr="",
        )
    return future.result()


def create_kwargs_for_task(task: PTask, *, remote: bool) -> dict[str, PyTree[Any]]:
    """Load arguments on the coordinator, staging local paths for remote workers."""
    if not remote:
        return load_task_arguments(task)

    def load_remote(node: PNode | PProvisionalNode, is_product: bool) -> Any:  # noqa: ANN401, FBT001
        _rich_traceback_guard = True
        if isinstance(node, PPathNode) and is_local_path(node.path):
            return RemotePathNode.from_path_node(node, is_product=is_product)
        try:
            return node.load(is_product=is_product)
        except Exception as e:
            msg = f"Exception while loading node {node.name!r} of task {task.name!r}"
            raise NodeLoadError(msg) from e

    return load_task_arguments(task, loader=load_remote)


def _parse_future_exception(
    exc: BaseException | None,
) -> tuple[type[BaseException], BaseException, TracebackType | None] | None:
    """Parse a future exception into the format of ``sys.exc_info``."""
    return None if exc is None else (type(exc), exc, exc.__traceback__)


def get_module(func: Callable[..., Any], path: Path | None) -> ModuleType | None:
    """Get the module of a python function.

    ``functools.partial`` obfuscates the module of the function and
    ``inspect.getmodule`` returns :mod`functools`. Therefore, we recover the original
    function.

    We use the path from the task module to aid the search although it is not clear
    whether it helps.

    """
    if isinstance(func, partial):
        func = func.func

    if path:
        return inspect.getmodule(func, path.as_posix())
    return inspect.getmodule(func)


def strip_annotation_locals(task: PTask) -> None:
    """Remove annotation locals from task functions before pickling.

    The locals snapshot is only needed during collection to evaluate annotations.
    Keeping it around for execution can break pickling when it contains non-serializable
    objects (for example, when importing ``pytask.mark`` in loop-generated tasks).

    """
    meta = getattr(task.function, "pytask_meta", None)
    if meta is not None and getattr(meta, "annotation_locals", None) is not None:
        meta.annotation_locals = None


def should_pickle_module_by_value(module: ModuleType) -> bool:
    """Return whether a module should be pickled by value.

    We only pickle by value when the module is not importable by name in the worker.
    This avoids serializing all module globals, which can fail for non-picklable
    objects (e.g., closed file handles or locks stored at module scope).

    """
    module_name = getattr(module, "__name__", None)
    module_file = getattr(module, "__file__", None)
    if not module_name or module_name == "__main__" or module_file is None:
        return True

    try:
        spec = importlib.util.find_spec(module_name)
    except (ImportError, ValueError, AttributeError):
        return True

    if spec is None or spec.origin is None:
        return True

    try:
        return Path(spec.origin).resolve() != Path(module_file).resolve()
    except OSError:
        return True


def prepare_task_for_serialization(task: PTask, *, distributed: bool = False) -> None:
    """Make dynamically collected modules importable in spawned workers."""
    strip_annotation_locals(task)
    # Dynamically loaded task modules appear importable to cloudpickle in the
    # coordinator even when a fresh interpreter cannot import them.
    module = get_module(task.function, getattr(task, "path", None))
    # Nested task files can have a package name and a valid import spec
    # only on the coordinator. Keep imported library functions by reference.
    if module is None:
        return
    path = getattr(task, "path", None)
    collected = path is not None and (
        not module.__package__ or getattr(module, "__file__", None) == str(path)
    )
    if (distributed and collected) or should_pickle_module_by_value(module):
        cloudpickle.register_pickle_by_value(module)
