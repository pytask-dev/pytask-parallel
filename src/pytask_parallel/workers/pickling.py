"""Keep task source locations available to the worker traceback renderer."""

from __future__ import annotations

from io import BytesIO
from types import CodeType
from typing import Any

import cloudpickle


def _restore_code(
    factory: type[CodeType], args: tuple[Any, ...], filename: str
) -> CodeType:
    return factory(*args).replace(co_filename=filename)


def _reduce_code(code: CodeType) -> tuple[Any, ...]:
    # cloudpickle 3.1.3 substitutes <dynamic-code> for filenames. Delegate
    # version-specific CodeType construction and restore only the filename.
    factory, args, *state = cloudpickle.CloudPickler.dispatch_table[CodeType](code)
    return _restore_code, (factory, args, code.co_filename), *state


class TaskPickler(cloudpickle.CloudPickler):
    """Preserve filenames without changing global cloudpickle behavior."""

    # Pickler reads the subclass table during construction.
    dispatch_table = dict(cloudpickle.CloudPickler.dispatch_table)  # noqa: RUF012
    dispatch_table[CodeType] = _reduce_code


def dump_task(task: object) -> bytes:
    """Serialize a direct task with its dynamic source locations."""
    stream = BytesIO()
    TaskPickler(stream).dump(task)
    return stream.getvalue()
