from __future__ import annotations

import sys
from contextlib import contextmanager
from typing import TYPE_CHECKING

import _pytask.config as pytask_config
import pytest
from click.testing import CliRunner
from nbmake.pytest_items import NotebookItem
from pytask import hookimpl
from pytask import storage

if TYPE_CHECKING:
    from collections.abc import Callable


class SysPathsSnapshot:
    """A snapshot for sys.path."""

    def __init__(self) -> None:
        self.__saved = sys.path.copy(), sys.meta_path.copy()

    def restore(self) -> None:
        sys.path[:], sys.meta_path[:] = self.__saved


class SysModulesSnapshot:
    """A snapshot for sys.modules."""

    def __init__(self, preserve: Callable[[str], bool] | None = None) -> None:
        self.__preserve = preserve
        self.__saved = sys.modules.copy()

    def restore(self) -> None:
        if self.__preserve:
            self.__saved.update(
                (k, m) for k, m in sys.modules.items() if self.__preserve(k)
            )
        sys.modules.clear()
        sys.modules.update(self.__saved)


@contextmanager
def restore_sys_path_and_module_after_test_execution():
    sys_path_snapshot = SysPathsSnapshot()
    # Keep lazily imported plugin classes identical to those cached on the package.
    sys_modules_snapshot = SysModulesSnapshot(
        preserve=lambda name: name.startswith("pytask_parallel.")
    )
    yield
    sys_modules_snapshot.restore()
    sys_path_snapshot.restore()


@pytest.fixture(autouse=True)
def _restore_sys_path_and_module_after_test_execution():
    """Restore sys.path and sys.modules after every test execution.

    This fixture became necessary because most task modules in the tests are named
    `task_example`. Since the change in #424, the same module is not reimported which
    solves errors with parallelization. At the same time, modules with the same name in
    the tests are overshadowing another and letting tests fail.

    The changes to `sys.path` might not be necessary to restore, but we do it anyways.

    """
    with restore_sys_path_and_module_after_test_execution():
        yield


class CustomCliRunner(CliRunner):
    def invoke(self, *args, **kwargs):
        """Restore sys.path and sys.modules after an invocation."""
        storage.create()
        with restore_sys_path_and_module_after_test_execution():
            return super().invoke(*args, **kwargs)


@pytest.fixture
def runner():
    return CustomCliRunner()


def pytest_collection_modifyitems(session, config, items) -> None:  # noqa: ARG001
    """Add markers to Jupyter notebook tests."""
    for item in items:
        if isinstance(item, NotebookItem):
            item.add_marker(pytest.mark.xfail(reason="The tests are flaky."))


skip_if_deadlock = pytest.mark.skipif(
    (sys.version_info[:2] in [(3, 12), (3, 13), (3, 14)] and sys.platform == "win32")
    or (sys.version_info[:2] == (3, 13) and sys.platform == "linux"),
    reason="Deadlock in loky/backend/resource_tracker.py, line 181, maybe related to https://github.com/joblib/loky/pull/450",
)


def pytest_addoption(parser):
    parser.addoption(
        "--experimental-execution",
        action="store_true",
        help="Default in-process pytask builds to the experimental execution engine.",
    )


@pytest.fixture(autouse=True)
def _execution_engine(pytestconfig, monkeypatch):
    if not pytestconfig.getoption("--experimental-execution"):
        return

    configure = pytask_config.pytask_configure

    @hookimpl
    def pytask_configure(pm, raw_config):
        __tracebackhide__ = True
        # Both the CLI and build() arrive here. Respect explicit engine choices.
        raw_config.setdefault("experimental", {"execution-engine": True})
        return configure(pm, raw_config)

    monkeypatch.setattr(pytask_config, "pytask_configure", pytask_configure)
