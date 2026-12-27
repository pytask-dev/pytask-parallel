"""Contains code relevant to the execution."""

from __future__ import annotations

import sys
import time
from dataclasses import dataclass
from dataclasses import field
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

import cloudpickle
from _pytask.node_protocols import PPathNode
from pytask import ExecutionReport
from pytask import PNode
from pytask import PTask
from pytask import PythonNode
from pytask import Session
from pytask import TaskOutcome
from pytask import console
from pytask import get_marks
from pytask import hookimpl
from pytask.tree_util import PyTree
from pytask.tree_util import tree_map
from pytask.tree_util import tree_structure

from pytask_parallel.backends import ParallelBackend
from pytask_parallel.backends import WorkerType
from pytask_parallel.backends import registry
from pytask_parallel.backends import set_worker_root
from pytask_parallel.tracebacks import RICH_VERSION
from pytask_parallel.tracebacks import RemoteExecutionReport
from pytask_parallel.typing import CarryOverPath
from pytask_parallel.typing import is_coiled_function
from pytask_parallel.utils import create_kwargs_for_task
from pytask_parallel.utils import get_module
from pytask_parallel.utils import parse_future_result
from pytask_parallel.utils import should_pickle_module_by_value
from pytask_parallel.utils import strip_annotation_locals

if TYPE_CHECKING:
    from concurrent.futures import Future

    from pytask_parallel.wrappers import WrapperResult


def _get_task_from_dag(session: Session, task_name: str) -> PTask:
    """Resolve a task in the current DAG."""
    task = session.dag.nodes[task_name]
    if not isinstance(task, PTask):
        msg = f"Expected {task_name!r} to resolve to a task."
        raise TypeError(msg)

    return task


@hookimpl
def pytask_execute_build(session: Session) -> bool | None:  # noqa: C901, PLR0912, PLR0915
    """Execute tasks with a parallel backend.

    There are three phases while the scheduler has tasks which need to be executed.

    1. Take all ready tasks, set up their execution and submit them.
    2. For all tasks which are running, find those which have finished and turn them
       into a report.
    3. Process all reports and report the result on the command line.

    """
    __tracebackhide__ = True
    running_tasks: dict[str, Future[Any]] = {}
    any_coiled_task = any(is_coiled_function(task) for task in session.tasks)

    # The executor can only be created after the collection to give users the
    # possibility to inject their own executors.
    set_worker_root(session.config["root"])
    session.config["_parallel_executor"] = registry.get_parallel_backend(
        session.config["parallel_backend"], n_workers=session.config["n_workers"]
    )

    with session.config["_parallel_executor"]:
        sleeper = _Sleeper()

        if session.scheduler is None:
            msg = "Expected the scheduler to be initialized before executing tasks."
            raise RuntimeError(msg)

        draining = False
        while running_tasks or (not draining and session.scheduler.is_active()):
            try:
                newly_collected_reports = []

                # If there is any coiled function, the user probably wants to exploit
                # adaptive scaling. Thus, we need to submit all ready tasks.
                # Unfortunately, all submitted tasks are shown as running although some
                # are pending.
                #
                # Without coiled functions, we submit as many tasks as there are
                # available workers since we cannot reliably detect a pending status.
                #
                # See #98 for more information.
                if draining:
                    n_new_tasks = 0
                elif any_coiled_task:
                    n_new_tasks = 10_000
                else:
                    n_new_tasks = session.config["n_workers"] - len(running_tasks)

                ready_tasks = (
                    list(session.scheduler.get_ready(n_new_tasks))
                    if n_new_tasks >= 1
                    else []
                )

                for task_name in ready_tasks:
                    task = _get_task_from_dag(session, task_name)
                    session.hook.pytask_execute_task_log_start(
                        session=session, task=task
                    )
                    try:
                        session.hook.pytask_execute_task_setup(
                            session=session, task=task
                        )
                        running_tasks[task_name] = session.hook.pytask_execute_task(
                            session=session, task=task
                        )
                        sleeper.reset()
                    except Exception:  # noqa: BLE001
                        report = ExecutionReport.from_task_and_exception(
                            task, sys.exc_info()
                        )
                        newly_collected_reports.append(report)

                if not ready_tasks:
                    sleeper.increment()

                for task_name in list(running_tasks):
                    future = running_tasks[task_name]

                    if future.done():
                        task = _get_task_from_dag(session, task_name)
                        wrapper_result = parse_future_result(future)
                        session.warnings.extend(wrapper_result.warning_reports)

                        if wrapper_result.stdout:
                            task.report_sections.append(
                                ("call", "stdout", wrapper_result.stdout)
                            )
                        if wrapper_result.stderr:
                            task.report_sections.append(
                                ("call", "stderr", wrapper_result.stderr)
                            )

                        if wrapper_result.exc_info is not None:
                            newly_collected_reports.append(
                                _create_failure_report(task, wrapper_result)
                            )
                            running_tasks.pop(task_name)
                        else:
                            _update_carry_over_products(
                                task, wrapper_result.carry_over_products
                            )

                            try:
                                session.hook.pytask_execute_task_teardown(
                                    session=session, task=task
                                )
                            except Exception:  # noqa: BLE001
                                report = ExecutionReport.from_task_and_exception(
                                    task, sys.exc_info()
                                )
                            else:
                                report = ExecutionReport.from_task(task)

                            running_tasks.pop(task_name)
                            newly_collected_reports.append(report)

                for report in newly_collected_reports:
                    session.hook.pytask_execute_task_process_report(
                        session=session, report=report
                    )
                    session.hook.pytask_execute_task_log_end(
                        session=session, task=report.task, report=report
                    )
                    session.execution_reports.append(report)
                    # Teardown can replace the scheduler when the DAG changes.
                    session.scheduler.done(report.task.signature)

                if session.should_stop and not draining:
                    # Stop submitting, but process late results through the same
                    # teardown and reporting hooks as any other completion.
                    draining = True
                    for task_name, future in list(running_tasks.items()):
                        if not future.done():
                            future.cancel()
                        if future.cancelled():
                            running_tasks.pop(task_name)
                if draining and not running_tasks:
                    break
                sleeper.sleep()

            except KeyboardInterrupt:
                break

    return True


def _create_failure_report(task: PTask, result: WrapperResult) -> ExecutionReport:
    assert result.exc_info is not None  # noqa: S101
    if result.excerpts is not None:
        return RemoteExecutionReport(
            task=task,
            outcome=TaskOutcome.FAIL,
            exc_info=result.exc_info,
            sections=task.report_sections,
            excerpts=result.excerpts,
        )
    return ExecutionReport.from_task_and_exception(task, result.exc_info)


@hookimpl
def pytask_execute_task(session: Session, task: PTask) -> Future[WrapperResult]:
    """Execute a task.

    The task function is wrapped according to the worker type and submitted to the
    executor.

    """
    backend_name = session.config["parallel_backend"]
    parallel_backend = registry.registry[backend_name]
    worker_type = parallel_backend.worker_type
    remote = parallel_backend.remote

    kwargs = create_kwargs_for_task(task, remote=remote)

    if is_coiled_function(task):
        strip_annotation_locals(task)
        # Prevent circular import for coiled backend.
        from pytask_parallel import wrappers  # noqa: PLC0415

        wrapper_func = wrappers.rewrap_task_with_coiled_function(task)

        # Task modules are dynamically loaded and added to `sys.modules`. Thus,
        # cloudpickle believes the module of the task function is also importable in the
        # child process. We have to register the module as dynamic again, so that
        # cloudpickle will pickle it with the function. See cloudpickle#417, pytask#373
        # and pytask#374.
        task_module = get_module(task.function, getattr(task, "path", None))
        if task_module is not None and should_pickle_module_by_value(task_module):
            cloudpickle.register_pickle_by_value(task_module)

        return cast("Any", wrapper_func).submit(
            task=task,
            controller_rich_version=RICH_VERSION,
            console_options=console.options,
            kwargs=kwargs,
            remote=True,
            session_filterwarnings=session.config["filterwarnings"],
            show_locals=session.config["show_locals"],
            task_filterwarnings=get_marks(task, "filterwarnings"),
        )

    if worker_type == WorkerType.PROCESSES:
        strip_annotation_locals(task)
        # Prevent circular import for loky backend.
        from pytask_parallel.wrappers import wrap_task_in_process  # noqa: PLC0415

        # Task modules are dynamically loaded and added to `sys.modules`. Thus,
        # cloudpickle believes the module of the task function is also importable in the
        # child process. We have to register the module as dynamic again, so that
        # cloudpickle will pickle it with the function. See cloudpickle#417, pytask#373
        # and pytask#374.
        task_module = get_module(task.function, getattr(task, "path", None))
        if task_module is not None and should_pickle_module_by_value(task_module):
            cloudpickle.register_pickle_by_value(task_module)

        # An existing Dask client may run on machines without shared source files.
        console_options = (
            console.options if remote or backend_name == ParallelBackend.DASK else None
        )
        return session.config["_parallel_executor"].submit(
            wrap_task_in_process,
            task=task,
            controller_rich_version=RICH_VERSION,
            console_options=console_options,
            kwargs=kwargs,
            remote=remote,
            session_filterwarnings=session.config["filterwarnings"],
            show_locals=session.config["show_locals"],
            task_filterwarnings=get_marks(task, "filterwarnings"),
        )

    if worker_type == WorkerType.THREADS:
        # Prevent circular import for loky backend.
        from pytask_parallel.wrappers import wrap_task_in_thread  # noqa: PLC0415

        return session.config["_parallel_executor"].submit(
            wrap_task_in_thread, task=task, remote=False, **kwargs
        )

    msg = f"Unknown worker type {worker_type}"
    raise ValueError(msg)


@hookimpl
def pytask_unconfigure() -> None:
    """Clean up the parallel executor."""
    registry.reset()


def _update_carry_over_products(
    task: PTask, carry_over_products: PyTree[CarryOverPath | PythonNode | None] | None
) -> None:
    """Update products carry over from a another process or remote worker.

    The python node can be a regular one passing the value to another python node.

    In other instances the python holds a string or bytes from a RemotePathNode.

    """

    def _update_carry_over_node(
        x: PNode, y: CarryOverPath | PythonNode | None
    ) -> PNode:
        if y is None:
            return x
        if isinstance(x, PPathNode) and isinstance(y, CarryOverPath):
            x.path.write_bytes(y.content)
            return x
        if isinstance(y, PythonNode):
            x.save(y.load())
            return x
        raise NotImplementedError

    # ``PTask`` exposes node trees via a recursive alias that ``ty`` cannot prove
    # equivalent to ``PyTree``. The tree utilities accept the same runtime shapes.
    products_tree = cast("Any", task.produces)
    carry_over_tree = cast("Any", carry_over_products)
    structure_carry_over_products = tree_structure(carry_over_tree)
    structure_produces = tree_structure(products_tree)
    # strict must be false when none is leaf.
    if structure_produces.is_prefix(structure_carry_over_products, strict=False):
        task.produces = cast(
            "dict[str, Any]",
            tree_map(
                _update_carry_over_node,
                products_tree,
                carry_over_tree,
            ),
        )


@dataclass(kw_only=True, slots=True)
class _Sleeper:
    """A sleeper that always sleeps a bit and up to 1 second if you don't wake it up.

    This class controls when the next iteration of the execution loop starts. If new
    tasks are scheduled, the time spent sleeping is reset to a lower value.

    """

    timings: list[float] = field(
        default_factory=lambda: [(i / 10) ** 2 for i in range(1, 11)]
    )
    timing_idx: int = 0

    def reset(self) -> None:
        self.timing_idx = 0

    def increment(self) -> None:
        if self.timing_idx < len(self.timings) - 1:
            self.timing_idx += 1

    def sleep(self) -> None:
        time.sleep(self.timings[self.timing_idx])
