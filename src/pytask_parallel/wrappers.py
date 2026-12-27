"""Contains functions related to processes and loky."""

from __future__ import annotations

import functools
import os
import warnings
from contextlib import redirect_stderr
from contextlib import redirect_stdout
from contextlib import suppress
from dataclasses import dataclass
from io import StringIO
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

from pytask import ExecutionReport
from pytask import PTask
from pytask import TaskOutcome
from pytask import TaskResult
from pytask import Traceback
from pytask import WarningReport
from pytask import collect_task_products
from pytask import console
from pytask import invoke_task
from pytask import parse_warning_filter
from pytask import warning_record_to_str
from pytask.tree_util import PyTree
from pytask.tree_util import tree_map

from pytask_parallel.nodes import RemotePathNode
from pytask_parallel.tracebacks import RICH_VERSION
from pytask_parallel.tracebacks import RemoteExecutionReport
from pytask_parallel.tracebacks import SourceExcerpts
from pytask_parallel.tracebacks import capture_source_excerpts
from pytask_parallel.utils import CoiledFunction

if TYPE_CHECKING:
    from collections.abc import Callable

    from pytask import Mark
    from rich.console import ConsoleOptions


__all__ = ["wrap_task_in_process", "wrap_task_in_thread"]


@dataclass(kw_only=True)
class WrapperResult(TaskResult):
    """Preserve remote source excerpts for the coordinator."""

    excerpts: SourceExcerpts | None = None

    def failure_report(self, task: PTask) -> ExecutionReport:
        if self.excerpts is None:
            return super().failure_report(task)
        return RemoteExecutionReport(
            task=task,
            outcome=TaskOutcome.FAIL,
            exc_info=self.exc_info,
            sections=task.report_sections,
            excerpts=self.excerpts,
        )


_handle_function_products = collect_task_products


def wrap_task_in_thread(task: PTask, *, remote: bool, **kwargs: Any) -> TaskResult:  # noqa: ANN401
    """Mock execution function such that it returns the same as for processes.

    The function for processes returns ``warning_reports`` and an ``exception``. With
    threads, these object are collected by the main and not the subprocess. So, we just
    return placeholders.

    """
    __tracebackhide__ = True
    try:
        if "_executor" in task.attributes:
            out = invoke_task(task, kwargs)
        else:
            out = task.function(**kwargs)
    except Exception as exc:  # noqa: BLE001
        exc_info = (type(exc), exc, exc.__traceback__)
    else:
        collect_task_products(task, out, remote=remote)
        exc_info = None
    return WrapperResult(
        carry_over_products=None,
        warning_reports=[],
        exc_info=exc_info,
        stdout="",
        stderr="",
    )


def wrap_task_in_process(  # noqa: PLR0913
    task: PTask,
    *,
    console_options: ConsoleOptions | None,
    controller_rich_version: str,
    kwargs: dict[str, Any],
    remote: bool,
    session_filterwarnings: tuple[str, ...],
    show_locals: bool,
    task_filterwarnings: tuple[Mark, ...],
) -> TaskResult:
    """Execute a task in a spawned process.

    Return a Rich trace for the caller to render. For remote workers, include
    source excerpts if Rich versions match, otherwise render text on the worker.

    """
    # Hide this function from tracebacks.
    __tracebackhide__ = True

    # Patch set_trace and breakpoint to show a better error message.
    _patch_set_trace_and_breakpoint()

    captured_stdout_buffer = StringIO()
    captured_stderr_buffer = StringIO()
    excerpts = None

    # Catch warnings and store them in a list.
    with (
        warnings.catch_warnings(record=True) as log,
        redirect_stdout(captured_stdout_buffer),
        redirect_stderr(captured_stderr_buffer),
    ):
        # Apply global filterwarnings.
        for arg in session_filterwarnings:
            warnings.filterwarnings(*parse_warning_filter(arg, escape=False))

        # Apply filters from "filterwarnings" marks
        for mark in task_filterwarnings:
            for arg in mark.args:
                warnings.filterwarnings(*parse_warning_filter(arg, escape=False))

        try:
            resolved_kwargs = _write_local_files_to_remote(kwargs)
            if "_executor" in task.attributes:
                out = invoke_task(task, resolved_kwargs)
            else:
                out = task.execute(**resolved_kwargs)
        except Exception as exc:  # noqa: BLE001
            exc_type = type(exc)
            traceback = Traceback(
                (exc_type, exc, exc.__traceback__), show_locals=show_locals
            )
            if console_options is not None and controller_rich_version != RICH_VERSION:
                transported_traceback = _render_traceback_to_string(
                    traceback, console_options
                )
            else:
                transported_traceback = traceback.extract()
                if console_options is not None and transported_traceback is not None:
                    excerpts = capture_source_excerpts(transported_traceback)
            processed_exc_info = (exc_type, exc, transported_traceback)
            products = None
        else:
            products = collect_task_products(task, out, remote=remote)
            processed_exc_info = None

        _delete_local_files_on_remote(kwargs)

        task_display_name = getattr(task, "display_name", task.name)
        warning_reports = []
        for warning_message in log:
            fs_location = warning_message.filename, warning_message.lineno
            warning_reports.append(
                WarningReport(
                    message=warning_record_to_str(warning_message),
                    fs_location=fs_location,
                    id_=task_display_name,
                )
            )

    captured_stdout_buffer.seek(0)
    captured_stderr_buffer.seek(0)
    captured_stdout = captured_stdout_buffer.read()
    captured_stderr = captured_stderr_buffer.read()
    captured_stdout_buffer.close()
    captured_stderr_buffer.close()

    return WrapperResult(
        carry_over_products=products,
        warning_reports=warning_reports,
        exc_info=processed_exc_info,
        stdout=captured_stdout,
        stderr=captured_stderr,
        excerpts=excerpts,
    )


def rewrap_task_with_coiled_function(task: PTask) -> CoiledFunction:
    wrapped = cast("Any", CoiledFunction)(
        wrap_task_in_process, **task.attributes["coiled_kwargs"]
    )
    decorated = functools.wraps(wrap_task_in_process)(
        cast("Callable[..., Any]", wrapped)
    )
    return cast("CoiledFunction", decorated)


def _raise_exception_on_breakpoint(*args: Any, **kwargs: Any) -> None:  # noqa: ANN401, ARG001
    msg = (
        "You cannot use 'breakpoint()' or 'pdb.set_trace()' while parallelizing the "
        "execution of tasks with pytask-parallel. Please, remove the breakpoint or run "
        "the task without parallelization to debug it."
    )
    raise RuntimeError(msg)


def _patch_set_trace_and_breakpoint() -> None:
    """Patch :func:`pdb.set_trace` and :func:`breakpoint`.

    Patch sys.breakpointhook to intercept any call of breakpoint() and pdb.set_trace in
    a subprocess and print a better exception message.

    """
    import pdb  # noqa: PLC0415, T100
    import sys  # noqa: PLC0415

    pdb.set_trace = _raise_exception_on_breakpoint  # ty: ignore[invalid-assignment]
    sys.breakpointhook = _raise_exception_on_breakpoint  # ty: ignore[invalid-assignment]


def _render_traceback_to_string(
    traceback: Traceback,
    console_options: ConsoleOptions,
) -> str:
    """Render a traceback while the worker still has access to its source files."""
    segments = console.render(cast("Any", traceback), options=console_options)
    return "".join(segment.text for segment in segments)


def _write_local_files_to_remote(
    kwargs: dict[str, PyTree[Any]],
) -> dict[str, PyTree[Any]]:
    """Write local files to remote.

    The main process pushed over kwargs that might contain RemotePathNodes. These need
    to be resolved.

    """
    return cast(
        "dict[str, PyTree[Any]]",
        tree_map(
            lambda x: x.load() if isinstance(x, RemotePathNode) else x,
            cast("Any", kwargs),
        ),
    )


def _delete_local_files_on_remote(kwargs: dict[str, PyTree[Any]]) -> None:
    """Delete local files on remote.

    Local files were copied over to the remote via RemotePathNodes. We need to delete
    them after the task is executed.

    """

    def _delete(potential_node: Any) -> None:  # noqa: ANN401
        if isinstance(potential_node, RemotePathNode):
            with suppress(OSError):
                os.close(potential_node.fd)
                Path(potential_node.remote_path).unlink(missing_ok=True)

    tree_map(_delete, cast("Any", kwargs))
