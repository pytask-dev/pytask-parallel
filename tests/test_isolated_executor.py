from __future__ import annotations

import os
import shutil
import subprocess
import sys
import sysconfig
import time
from concurrent.futures import CancelledError
from pathlib import Path
from textwrap import dedent
from threading import Event
from types import SimpleNamespace
from typing import Any
from typing import cast

import cloudpickle
import pytest
from pytask import ExitCode
from pytask import Session
from pytask import TaskOutcome
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import build
from pytask import cli
from rich.traceback import Trace

import pytask_parallel
from pytask_parallel.config import _normalize_instances
from pytask_parallel.environments import detection as detection_module
from pytask_parallel.environments import manager as manager_module
from pytask_parallel.environments import providers as providers_module
from pytask_parallel.environments.activation import environment_python
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.executors.isolated import create_isolated_executor
from pytask_parallel.executors.isolated import executor as isolated_module
from pytask_parallel.executors.isolated.executor import IsolatedBackend
from pytask_parallel.executors.isolated.executor import _worker_launch_prefix
from pytask_parallel.executors.isolated.protocol import WorkerFailure
from pytask_parallel.executors.isolated.worker import initialize_worker_directory
from pytask_parallel.executors.isolated.worker import read_startup_failure
from pytask_parallel.workers.bootstrap import ProcessLaunch
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.serialization import serialize_argument
from tests._process import process_is_alive

OPT = {"execution-engine": True}

UV_MANIFEST = """\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"
"""

UV_LOCK = """\
version = 1

[[package]]
name = "demo"
version = "0.1.0"
source = { virtual = "." }
"""


def _interpreter_path(env_root: Path) -> Path:
    if sys.platform == "win32":
        return env_root / "Scripts" / "python.exe"
    return env_root / "bin" / "python"


def _install_interpreter(env_root: Path) -> Path:
    python = _interpreter_path(env_root)
    python.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(sys.executable, python)
    if os.name == "posix":
        python.chmod(0o755)
    (env_root / "pyvenv.cfg").write_text(
        f"home = {sys.base_prefix}\ninclude-system-site-packages = false\n",
        encoding="utf-8",
    )
    return python


def _worker_pythonpath(dep_dir: Path) -> str:
    coordinator_site = sysconfig.get_paths()["purelib"]
    source_root = Path(pytask_parallel.__file__).resolve().parent.parent
    return os.pathsep.join([str(dep_dir), coordinator_site, str(source_root)])


def _write_launcher(
    python: Path, name: str, *, windows_code: str, posix_code: str
) -> Path:
    if sys.platform == "win32":
        wrapper = python.with_name(f"{name}.cmd")
        wrapper.write_text(
            f'@echo off\r\n"{python}" -c "{windows_code}" %*\r\n',
            encoding="ascii",
        )
    else:
        wrapper = python.with_name(name)
        wrapper.write_text(
            f'#!/bin/sh\nexec "{python}" -c \'{posix_code}\' "$@"\n',
            encoding="utf-8",
        )
        wrapper.chmod(0o755)
    return wrapper


class FakeProvider:
    """Prepare local activation directories with different dependency versions."""

    def __init__(self) -> None:
        self.versions: dict[str, str] = {}
        self.prepare_calls: list[str] = []
        self.fail_prepare = False
        self.missing_interpreter = False
        self.startup_failure = False
        self.startup_delay: float | None = None

    def resolve(self, context):
        return EnvironmentSpec(
            name=context.name,
            provider="uv",
            root=context.root,
            selection=context.selection,
            python=context.python,
            store=context.store,
        )

    def prepare(  # noqa: PLR0913
        self,
        spec,
        target,
        *,
        key,
        build_dir,
        project_root,
        runner,
        cancel,
    ):
        del target, project_root, runner, cancel
        self.prepare_calls.append(spec.name)
        if self.fail_prepare:
            msg = "PYTASK-ENV-130"
            raise ProvisioningError(
                msg,
                "fake preparation failed",
                phase="prepare",
            )
        env_root = build_dir / "env"
        dep_dir = env_root / "deps"
        dep_dir.mkdir(parents=True, exist_ok=True)
        version = self.versions.get(spec.name, spec.name)
        (dep_dir / "dep.py").write_text(
            "class Token:\n"
            "    def __init__(self, value):\n"
            "        self.value = value\n"
            f"VERSION = {version!r}\n",
            encoding="utf-8",
        )
        if self.missing_interpreter:
            executable = _interpreter_path(env_root)
        else:
            python = _install_interpreter(env_root)
            executable = python
            if self.startup_failure:
                executable = _write_launcher(
                    python,
                    "python-startup-fail",
                    windows_code=(
                        "import sys; sys.stderr.write('boom from env\\n'); sys.exit(2)"
                    ),
                    posix_code=(
                        'import sys; sys.stderr.write("boom from env\\n"); sys.exit(2)'
                    ),
                )
            elif self.startup_delay is not None:
                delay = self.startup_delay
                executable = _write_launcher(
                    python,
                    "python-startup-sleep",
                    windows_code=f"import time; time.sleep({delay!r})",
                    posix_code=f"import time; time.sleep({delay!r})",
                )
        return PreparedEnvironment(
            key=key,
            provider="uv",
            root=env_root,
            executable=executable,
            launch_prefix=(str(executable),),
            path_prefixes=(env_root,),
            environment={"PYTHONPATH": _worker_pythonpath(dep_dir)},
            source_roots=(".",),
        )


class VenvProvider(FakeProvider):
    """Create real offline virtual environments for optional integration tests."""

    def prepare(  # noqa: PLR0913
        self,
        spec,
        target,
        *,
        key,
        build_dir,
        project_root,
        runner,
        cancel,
    ):
        del target, project_root, runner, cancel
        self.prepare_calls.append(spec.name)
        env_root = build_dir / "env"
        env_root.parent.mkdir(parents=True, exist_ok=True)
        result = subprocess.run(  # noqa: S603
            [
                sys.executable,
                "-m",
                "venv",
                "--without-pip",
                "--copies",
                str(env_root),
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=120,
        )
        if result.returncode != 0:
            msg = result.stderr or result.stdout
            raise RuntimeError(msg)
        python, bin_dir = environment_python(env_root)
        python = Path(python)
        bin_dir = Path(bin_dir)
        purelib = subprocess.run(  # noqa: S603
            [
                str(python),
                "-c",
                "import sysconfig; print(sysconfig.get_paths()['purelib'])",
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
        site_packages = Path(purelib.stdout.strip())
        coordinator_site = Path(sysconfig.get_paths()["purelib"])
        source_root = Path(pytask_parallel.__file__).resolve().parent.parent
        (site_packages / "_pytask_parallel_paths.pth").write_text(
            f"{coordinator_site}\n{source_root}\n", encoding="utf-8"
        )
        version = self.versions.get(spec.name, spec.name)
        (site_packages / "dep.py").write_text(
            f"VERSION = {version!r}\n", encoding="utf-8"
        )
        return PreparedEnvironment(
            key=key,
            provider="uv",
            root=env_root,
            executable=python,
            launch_prefix=(str(python),),
            path_prefixes=(bin_dir,),
            environment={},
            source_roots=(".",),
        )


@pytest.fixture
def fake_provider(monkeypatch):
    provider = FakeProvider()
    real_provider_for = providers_module.provider_for

    def provider_for(name):
        if name in {"uv", "pixi"}:
            return provider
        return real_provider_for(name)

    monkeypatch.setattr(detection_module, "provider_for", provider_for)
    monkeypatch.setattr(manager_module, "provider_for", provider_for)
    return provider


@pytest.fixture
def venv_provider(monkeypatch):
    provider = VenvProvider()
    real_provider_for = providers_module.provider_for

    def provider_for(name):
        if name in {"uv", "pixi"}:
            return provider
        return real_provider_for(name)

    monkeypatch.setattr(detection_module, "provider_for", provider_for)
    monkeypatch.setattr(manager_module, "provider_for", provider_for)
    return provider


def _write_uv(root: Path) -> None:
    (root / "pyproject.toml").write_text(UV_MANIFEST, encoding="utf-8")
    (root / "uv.lock").write_text(UV_LOCK, encoding="utf-8")


def _wait_until(predicate, *, timeout=30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    assert predicate()


def _pid_alive(pid: int) -> bool:
    return process_is_alive(pid)


def test_named_isolated_environments_isolate_imports(tmp_path, fake_provider):
    fake_provider.versions = {"one": "one", "two": "two"}
    (tmp_path / "helper.py").write_text(
        "import dep\nVERSION = dep.VERSION\n", encoding="utf-8"
    )
    (tmp_path / "task_env.py").write_text(
        dedent(
            """\
            import os
            from pathlib import Path
            from pytask import task

            @task(executor="env_one")
            def task_one(produces=Path("one.txt")):
                import helper
                produces.write_text(f"{helper.VERSION}:{os.getpid()}")

            @task(executor="env_two")
            def task_two(produces=Path("two.txt")):
                import helper
                produces.write_text(f"{helper.VERSION}:{os.getpid()}")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="env_one",
        executors={
            "env_one": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            },
            "env_two": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "two",
            },
        },
        environments={"one": {"type": "uv"}, "two": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.OK
    one_version, one_pid = (tmp_path / "one.txt").read_text().split(":")
    two_version, two_pid = (tmp_path / "two.txt").read_text().split(":")
    assert one_version == "one"
    assert two_version == "two"
    assert one_pid != two_pid
    assert int(one_pid) != os.getpid()
    assert sorted(fake_provider.prepare_calls) == ["one", "two"]
    _wait_until(lambda: not _pid_alive(int(one_pid)))
    _wait_until(lambda: not _pid_alive(int(two_pid)))


def test_default_auto_environment_prepares_from_uv_lock(tmp_path, fake_provider):
    _write_uv(tmp_path)
    fake_provider.versions = {"auto": "project"}
    (tmp_path / "task_env.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_project(produces=Path("version.txt")):
                import dep
                produces.write_text(dep.VERSION)
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={"iso": {"type": "isolated", "n_workers": 1}},
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "version.txt").read_text() == "project"
    assert fake_provider.prepare_calls == ["auto"]


def test_existing_environment_skips_preparation_and_uses_process(
    tmp_path, fake_provider
):
    fake_provider.versions = {"one": "one"}
    (tmp_path / "task_existing.py").write_text(
        dedent(
            """\
            import os
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_existing(produces=Path("existing.txt")):
                produces.write_text(f"{os.getpid()}:{os.getcwd()}")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.OK
    pid, cwd = (tmp_path / "existing.txt").read_text().split(":", 1)
    assert int(pid) != os.getpid()
    assert Path(cwd).resolve() == tmp_path.resolve()
    assert fake_provider.prepare_calls == []
    assert not (tmp_path / ".pytask" / "store").exists()


def test_environment_reprepared_and_snapshot_updated_across_builds(
    tmp_path, tmp_path_factory, fake_provider
):
    fake_provider.versions = {"one": "dep-one"}
    store = tmp_path_factory.mktemp("store")
    (tmp_path / "helper.py").write_text("VALUE = 'first'\n", encoding="utf-8")
    (tmp_path / "task_snapshot.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_read(produces=Path("result.txt")):
                import helper
                produces.write_text(helper.VALUE)
            """
        ),
        encoding="utf-8",
    )
    options: dict[str, Any] = {
        "paths": tmp_path,
        "experimental": OPT,
        "default_executor": "iso",
        "executors": {
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        "environments": {"one": {"type": "uv", "store": str(store)}},
    }
    first = build(**options)
    assert first.exit_code == ExitCode.OK
    assert (tmp_path / "result.txt").read_text() == "first"
    assert fake_provider.prepare_calls == ["one"]
    (tmp_path / "helper.py").write_text("VALUE = 'second'\n", encoding="utf-8")
    sys.modules.pop("task_snapshot", None)
    second = build(**options, force=True)
    assert second.exit_code == ExitCode.OK
    assert second.execution_reports[0].outcome == TaskOutcome.SUCCESS
    assert (tmp_path / "result.txt").read_text() == "second"
    assert fake_provider.prepare_calls == ["one", "one"]
    sources = store / "sources"
    assert len([path for path in sources.iterdir() if path.is_dir()]) >= 2


def test_isolated_worker_reuses_process_for_compatible_tasks(tmp_path):
    (tmp_path / "task_reuse.py").write_text(
        dedent(
            """\
            import os
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_first(produces=Path("first.txt")):
                produces.write_text(str(os.getpid()))

            @task(executor="iso")
            def task_second(first=Path("first.txt"), produces=Path("second.txt")):
                produces.write_text(str(os.getpid()))
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.OK
    first_pid = int((tmp_path / "first.txt").read_text())
    second_pid = int((tmp_path / "second.txt").read_text())
    assert first_pid == second_pid
    assert first_pid != os.getpid()
    _wait_until(lambda: not _pid_alive(first_pid))


def test_crashed_worker_is_replaced_on_next_task(tmp_path):
    (tmp_path / "task_crash.py").write_text(
        dedent(
            """\
            import os
            from pathlib import Path
            from pytask import mark, task

            @mark.try_first
            @task(executor="iso")
            def task_crash():
                Path("crash_pid").write_text(str(os.getpid()))
                os._exit(23)

            @task(executor="iso")
            def task_after(produces=Path("after_pid")):
                produces.write_text(str(os.getpid()))
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        max_failures=5,
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.FAILED
    assert len(session.execution_reports) == 2
    crashed = session.execution_reports[0]
    assert crashed.outcome == TaskOutcome.FAIL
    assert crashed.exc_info is not None
    assert crashed.exc_info[0] is RuntimeError
    assert "exited with code 23" in str(crashed.exc_info[1])
    assert session.execution_reports[1].outcome == TaskOutcome.SUCCESS
    crash_pid = int((tmp_path / "crash_pid").read_text())
    after_pid = int((tmp_path / "after_pid").read_text())
    assert crash_pid != after_pid
    _wait_until(lambda: not _pid_alive(crash_pid))
    _wait_until(lambda: not _pid_alive(after_pid))


def test_isolated_traceback_points_to_snapshot(tmp_path, fake_provider):
    fake_provider.versions = {"one": "one"}
    (tmp_path / "task_fail.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_fail(produces=Path("out.txt")):
                raise ValueError("boom")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        environments={"one": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.FAILED
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert report.exc_info[0] is ValueError
    trace = report.exc_info[2]
    assert isinstance(trace, Trace)
    filenames = [frame.filename for stack in trace.stacks for frame in stack.frames]
    snapshots = list(
        (tmp_path / ".pytask" / "store" / "sources").glob("*/tree/task_fail.py")
    )
    assert len(snapshots) == 1
    assert str(snapshots[0]) in filenames
    assert str(tmp_path / "task_fail.py") not in filenames


def test_isolated_supports_async_tasks_and_failures(tmp_path):
    (tmp_path / "task_async.py").write_text(
        dedent(
            """\
            import asyncio
            import os
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            async def task_async_ok(produces=Path("async.txt")):
                await asyncio.sleep(0)
                produces.write_text(str(os.getpid()))

            @task(executor="iso")
            async def task_async_fail():
                await asyncio.sleep(0)
                raise ValueError("async boom")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        max_failures=5,
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.FAILED
    reports = {
        report.task.name.rsplit("::", 1)[-1]: report
        for report in session.execution_reports
    }
    assert reports["task_async_ok"].outcome == TaskOutcome.SUCCESS
    failed = reports["task_async_fail"]
    assert failed.outcome == TaskOutcome.FAIL
    assert failed.exc_info is not None
    assert failed.exc_info[0] is ValueError
    assert isinstance(failed.exc_info[2], Trace)
    assert int((tmp_path / "async.txt").read_text()) != os.getpid()


def test_isolated_captures_output_logs_and_warnings(tmp_path):
    (tmp_path / "task_diag.py").write_text(
        dedent(
            """\
            import logging
            import sys
            import warnings
            from pathlib import Path
            from pytask import mark, task

            @mark.filterwarnings("always::UserWarning")
            @task(executor="iso")
            def task_diag(produces=Path("diag.txt")):
                sys.stdout.write("stdout")
                sys.stderr.write("stderr")
                logging.warning("logged")
                warnings.warn("warned")
                produces.write_text("ok")
            """
        ),
        encoding="utf-8",
    )
    output = tmp_path / "tasks.log"
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
        log_file=output,
        log_file_format="%(message)s",
    )
    assert session.exit_code == ExitCode.OK
    task = session.tasks[0]
    assert any(
        when == "call" and kind == "stdout" and "stdout" in text
        for when, kind, text in task.report_sections
    )
    assert any(
        when == "call" and kind == "stderr" and "stderr" in text
        for when, kind, text in task.report_sections
    )
    assert any(
        when == "call" and kind == "log" and "logged" in text
        for when, kind, text in task.report_sections
    )
    assert any("warned" in warning.message for warning in session.warnings)
    assert output.read_text(encoding="utf-8").splitlines() == ["logged"]


def test_isolated_captures_native_output_on_failure(tmp_path):
    (tmp_path / "task_native.py").write_text(
        dedent(
            """\
            import os

            def task_native():
                os.write(1, b"native")
                os.write(2, b"error")
                raise ValueError("boom")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.FAILED
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert isinstance(report.exc_info[2], Trace)
    assert session.tasks[0].report_sections == [
        ("call", "stdout", "native"),
        ("call", "stderr", "error"),
    ]


def test_isolated_interrupt_stops_admission(tmp_path):
    (tmp_path / "task_interrupt.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import mark

            @mark.try_first
            def task_interrupt():
                print("before interrupt")
                raise KeyboardInterrupt

            def task_later(produces=Path("later")):
                produces.touch()
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        parallel_backend="isolated",
        n_workers=1,
        max_failures=5,
    )
    assert session.exit_code == ExitCode.FAILED
    assert len(session.execution_reports) == 1
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert report.exc_info[0] is KeyboardInterrupt
    assert report.exc_info[2] is None
    assert ("call", "stdout", "before interrupt\n") in report.sections
    assert not (tmp_path / "later").exists()


def test_isolated_system_exit_is_returned_as_task_failure(tmp_path):
    (tmp_path / "task_exit.py").write_text(
        dedent(
            """\
            def task_exit():
                print("before exit")
                raise SystemExit(7)
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        parallel_backend="isolated",
        n_workers=1,
    )
    assert session.exit_code == ExitCode.FAILED
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert report.exc_info[0] is SystemExit
    assert ("call", "stdout", "before exit\n") in report.sections


def test_isolated_tasks_exchange_primitive_pythonnode_values(tmp_path, fake_provider):
    fake_provider.versions = {"one": "one", "two": "two"}
    (tmp_path / "task_transfer.py").write_text(
        dedent(
            """\
            import os
            from pathlib import Path
            from typing import Annotated
            from pytask import PythonNode, task

            shared = PythonNode()

            @task(executor="env_one")
            def task_produce() -> Annotated[str, shared]:
                import dep
                return dep.VERSION

            @task(executor="env_two")
            def task_consume(
                value: Annotated[str, shared], produces=Path("combined.txt")
            ):
                import dep
                produces.write_text(
                    f"{value}:{dep.VERSION}:{os.getpid()}"
                )
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="env_one",
        executors={
            "env_one": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            },
            "env_two": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "two",
            },
        },
        environments={"one": {"type": "uv"}, "two": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.OK
    value, version, pid = (tmp_path / "combined.txt").read_text().split(":")
    assert value == "one"
    assert version == "two"
    assert int(pid) != os.getpid()


def test_isolated_module_dependent_value_fails_clearly(tmp_path, fake_provider):
    fake_provider.versions = {"one": "one"}
    (tmp_path / "task_module_value.py").write_text(
        dedent(
            """\
            from typing import Annotated
            from pytask import PythonNode, task

            token = PythonNode()

            @task(executor="iso")
            def task_make() -> Annotated[object, token]:
                import dep
                return dep.Token("secret")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        environments={"one": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.FAILED
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert report.exc_info[0] is RuntimeError
    message = str(report.exc_info[1])
    assert "Could not decode the result" in message
    assert "dep" in message


def test_isolated_unserializable_result_is_reported(tmp_path):
    (tmp_path / "task_bad_result.py").write_text(
        dedent(
            """\
            from typing import Annotated
            from pytask import PythonNode, task

            bad = PythonNode()

            @task(executor="iso")
            def task_bad() -> Annotated[object, bad]:
                import threading
                return threading.Lock()
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.FAILED
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert report.exc_info[0] is RuntimeError
    assert "cannot pickle" in str(report.exc_info[1])


def test_worker_rejects_runtime_mismatch_and_invalid_bootstrap(tmp_path):
    bad = tmp_path / "bad"
    bad.mkdir()
    (bad / "bootstrap.json").write_text('{"version": 999}', encoding="utf-8")
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-m", "pytask_parallel.executors.isolated.worker", str(bad)],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode != 0
    failure = read_startup_failure(bad)
    assert "bootstrap version" in failure.message

    worker_dir = tmp_path / "worker"
    worker_dir.mkdir()
    bootstrap = WorkerBootstrap("runtime-one", (), {}, str(tmp_path))
    initialize_worker_directory(worker_dir, bootstrap)
    process = subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "-m",
            "pytask_parallel.executors.isolated.worker",
            str(worker_dir),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_until((worker_dir / "ready").is_file)
        task = TaskWithoutPath(name="mismatch", function=lambda: None)
        payload = (
            WorkerInvocation(TaskWorker(), "wrong-runtime"),
            serialize_argument(task),
        )
        request = worker_dir / "requests" / "request-1"
        temporary = worker_dir / "requests" / ".request-1.tmp"
        with temporary.open("wb") as stream:
            cloudpickle.dump(payload, stream)
        temporary.replace(request)
        _wait_until((worker_dir / "results" / "request-1").is_file)
        value = cloudpickle.loads((worker_dir / "results" / "request-1").read_bytes())
        assert isinstance(value, WorkerFailure)
        assert "runtime mismatch" in value.message
        assert process.wait(timeout=10) is not None
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)


def test_isolated_runtime_mismatch_reports_failed_task(tmp_path, monkeypatch):
    def wrong_request(directory, request_id, worker, _bootstrap, argument):
        invocation = WorkerInvocation(worker, "incompatible-runtime")
        payload = (invocation, serialize_argument(argument))
        target = directory / "requests" / request_id
        temporary = directory / "requests" / f".{request_id}.tmp"
        with temporary.open("wb") as stream:
            cloudpickle.dump(payload, stream)
        temporary.replace(target)

    monkeypatch.setattr(isolated_module, "write_request", wrong_request)
    (tmp_path / "task_mismatch.py").write_text(
        dedent(
            """\
            from pathlib import Path

            def task_mismatch():
                Path("ran").touch()
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.FAILED
    assert not (tmp_path / "ran").exists()
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert report.exc_info[0] is RuntimeError
    assert "runtime mismatch" in str(report.exc_info[1])


def test_isolated_prepare_failure_is_cached_and_stops_build(tmp_path, fake_provider):
    fake_provider.fail_prepare = True
    (tmp_path / "task_prepare.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_first(produces=Path("first.txt")):
                produces.write_text("first")

            @task(executor="iso")
            def task_second(produces=Path("second.txt")):
                produces.write_text("second")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        max_failures=10,
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        environments={"one": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.FAILED
    assert len(session.execution_reports) == 1
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert isinstance(report.exc_info[1], ProvisioningError)
    assert report.exc_info[1].code == "PYTASK-ENV-130"
    assert fake_provider.prepare_calls == ["one"]
    assert not (tmp_path / "first.txt").exists()
    assert not (tmp_path / "second.txt").exists()


@pytest.mark.parametrize("failure", ["missing", "startup"])
def test_isolated_startup_failure_is_provisioning_error_and_cleans_up(
    tmp_path, fake_provider, monkeypatch, failure
):
    if failure == "missing":
        fake_provider.missing_interpreter = True
    else:
        fake_provider.startup_failure = True
    fake_provider.versions = {"one": "one"}
    created: list[Path] = []
    original_mkdtemp = isolated_module.tempfile.mkdtemp

    def recording_mkdtemp(*args, **kwargs):
        path = original_mkdtemp(*args, **kwargs)
        created.append(Path(path))
        return path

    monkeypatch.setattr(
        isolated_module,
        "tempfile",
        SimpleNamespace(mkdtemp=recording_mkdtemp),
    )
    (tmp_path / "task_startup.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_first(produces=Path("first.txt")):
                produces.write_text("first")

            @task(executor="iso")
            def task_second(produces=Path("second.txt")):
                produces.write_text("second")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        max_failures=10,
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        environments={"one": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.FAILED
    assert len(session.execution_reports) == 1
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert isinstance(report.exc_info[1], ProvisioningError)
    if failure == "missing":
        assert report.exc_info[1].code == "PYTASK-ENV-140"
    else:
        assert report.exc_info[1].code == "PYTASK-ENV-190"
        assert "boom from env" in str(report.exc_info[1])
    assert not (tmp_path / "first.txt").exists()
    assert not (tmp_path / "second.txt").exists()
    if failure == "startup":
        assert created
    assert all(not path.exists() for path in created)


def test_isolated_resources_admit_concurrently(tmp_path):
    (tmp_path / "task_admit.py").write_text(
        dedent(
            """\
            import time
            from pathlib import Path
            from pytask import task

            def wait_for(other):
                deadline = time.time() + 5
                while not Path(other).exists():
                    if time.time() > deadline:
                        raise TimeoutError("tasks did not overlap")
                    time.sleep(0.02)

            @task(executor="iso")
            def task_a():
                Path("a_started").write_text("1")
                wait_for("b_started")
                Path("a_done").write_text("1")

            @task(executor="iso")
            def task_b():
                Path("b_started").write_text("1")
                wait_for("a_started")
                Path("b_done").write_text("1")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 2,
                "environment": "existing",
                "resources": {
                    "cpus": 2,
                    "memory": "4GiB",
                    "licenses": 2,
                },
                "default_resources": {
                    "cpus": 1,
                    "memory": "2GiB",
                    "licenses": 1,
                },
            }
        },
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "a_done").is_file()
    assert (tmp_path / "b_done").is_file()


@pytest.mark.parametrize(
    ("limits", "resources"),
    [
        ({"cpus": 2}, {"cpus": 2}),
        ({"memory": "2GiB"}, {"memory": "2GiB"}),
        ({"licenses": 2}, {"licenses": 2}),
        ({}, None),
    ],
)
def test_isolated_resources_serialize_on_limits(tmp_path, limits, resources):
    resource_arg = f", resources={resources!r}" if resources else ""
    (tmp_path / "task_limit.py").write_text(
        dedent(
            f"""\
            import time
            from pathlib import Path
            from pytask import task

            @task(executor="iso"{resource_arg})
            def task_a():
                Path("a_started").write_text(str(time.time()))
                time.sleep(0.25)
                Path("a_ended").write_text(str(time.time()))

            @task(executor="iso"{resource_arg})
            def task_b():
                Path("b_started").write_text(str(time.time()))
                time.sleep(0.25)
                Path("b_ended").write_text(str(time.time()))
            """
        ),
        encoding="utf-8",
    )
    options = {
        "type": "isolated",
        "n_workers": 2,
        "environment": "existing",
        "resources": limits,
    }
    if resources is None:
        options["resources"] = {"licenses": 1}
        options["default_resources"] = {"licenses": 1}
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={"iso": options},
    )
    assert session.exit_code == ExitCode.OK
    a_start = float((tmp_path / "a_started").read_text())
    a_end = float((tmp_path / "a_ended").read_text())
    b_start = float((tmp_path / "b_started").read_text())
    b_end = float((tmp_path / "b_ended").read_text())
    assert a_end <= b_start or b_end <= a_start


def test_isolated_factory_validates_and_reports_capacity(tmp_path):
    session = Session(config={"root": tmp_path, "n_workers": 2})
    executor = create_isolated_executor(session, worker=TaskWorker(), n_workers=3)
    capacity = executor.capacity()
    assert capacity.total.n_workers == 3
    assert capacity.limit.n_workers == 3
    executor.shutdown(())
    executor.shutdown(())
    default = create_isolated_executor(session, worker=TaskWorker())
    assert default.capacity().limit.n_workers == 2
    default.shutdown(())
    automatic = create_isolated_executor(session, worker=TaskWorker(), n_workers="auto")
    count = automatic.capacity().limit.n_workers
    assert count is not None
    assert count >= 1
    automatic.shutdown(())
    for invalid in (0, -1, True, "never"):
        with pytest.raises(ValueError, match="positive worker count"):
            create_isolated_executor(session, worker=TaskWorker(), n_workers=invalid)
    for invalid_timeout in (0, -1, True, "never"):
        with pytest.raises(ValueError, match="startup_timeout"):
            create_isolated_executor(
                session,
                worker=TaskWorker(),
                startup_timeout=cast("Any", invalid_timeout),
            )


def test_isolated_config_normalizes_n_workers(monkeypatch):
    monkeypatch.setattr("os.cpu_count", lambda: 5)
    result = _normalize_instances({"iso": {"type": "isolated", "n_workers": "auto"}})
    assert result["iso"]["n_workers"] == 4
    result = _normalize_instances({"iso": {"type": "isolated"}})
    assert result["iso"]["n_workers"] == 4
    result = _normalize_instances({"iso": {"type": "isolated", "n_workers": 2}})
    assert result["iso"]["n_workers"] == 2
    with pytest.raises(ValueError, match="positive worker count"):
        _normalize_instances({"iso": {"type": "isolated", "n_workers": 0}})
    result = _normalize_instances({"iso": {"type": "isolated", "startup_timeout": 0.5}})
    assert result["iso"]["startup_timeout"] == 0.5
    with pytest.raises(ValueError, match="startup_timeout"):
        _normalize_instances({"iso": {"type": "isolated", "startup_timeout": 0}})


def test_skipped_isolated_task_never_prepares_environment(tmp_path, fake_provider):
    fake_provider.versions = {"one": "one"}
    (tmp_path / "task_skip.py").write_text(
        dedent(
            """\
            import pytask

            @pytask.mark.skip(reason="unneeded")
            @pytask.task(executor="iso")
            def task_skip():
                pass
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        environments={"one": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.OK
    assert fake_provider.prepare_calls == []
    assert not (tmp_path / ".pytask" / "store").exists()


def test_isolated_running_cancellation_kills_worker_and_restarts(tmp_path, monkeypatch):
    created: list[Path] = []
    original_mkdtemp = isolated_module.tempfile.mkdtemp

    def recording_mkdtemp(*args, **kwargs):
        path = original_mkdtemp(*args, **kwargs)
        created.append(Path(path))
        return path

    monkeypatch.setattr(
        isolated_module,
        "tempfile",
        SimpleNamespace(mkdtemp=recording_mkdtemp),
    )
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 1)
    backend.initialize()

    def sleeper():
        import os  # noqa: PLC0415
        import time  # noqa: PLC0415
        from pathlib import Path  # noqa: PLC0415

        Path("started").write_text(str(os.getpid()))
        time.sleep(30)

    first_task = TaskWithoutPath(name="sleep", function=sleeper)
    first = backend.submit(first_task, first_task)
    _wait_until((tmp_path / "started").exists)
    pid = int((tmp_path / "started").read_text())
    assert _pid_alive(pid)
    assert first.cancel() is True
    assert first.cancelled()
    with pytest.raises(CancelledError):
        first.result(timeout=5)
    _wait_until(lambda: not _pid_alive(pid))
    _wait_until(lambda: all(not path.exists() for path in created))

    def successor():
        import os  # noqa: PLC0415
        from pathlib import Path  # noqa: PLC0415

        Path("successor").write_text(str(os.getpid()))

    second_task = TaskWithoutPath(name="successor", function=successor)
    result = backend.submit(second_task, second_task).result(timeout=60)
    assert result.exc_info is None
    new_pid = int((tmp_path / "successor").read_text())
    assert new_pid != pid
    backend.shutdown()
    backend.shutdown()
    _wait_until(lambda: not _pid_alive(new_pid))
    assert all(not path.exists() for path in created)


def test_isolated_queued_cancellation_is_prompt(tmp_path, monkeypatch):
    created: list[Path] = []
    original_mkdtemp = isolated_module.tempfile.mkdtemp

    def recording_mkdtemp(*args, **kwargs):
        path = original_mkdtemp(*args, **kwargs)
        created.append(Path(path))
        return path

    monkeypatch.setattr(
        isolated_module,
        "tempfile",
        SimpleNamespace(mkdtemp=recording_mkdtemp),
    )
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 1)
    backend.initialize()

    def sleeper():
        import time  # noqa: PLC0415
        from pathlib import Path  # noqa: PLC0415

        Path("first_started").touch()
        time.sleep(30)

    def queued():
        from pathlib import Path  # noqa: PLC0415

        Path("second_ran").touch()

    first_task = TaskWithoutPath(name="first", function=sleeper)
    second_task = TaskWithoutPath(name="second", function=queued)
    first = backend.submit(first_task, first_task)
    _wait_until((tmp_path / "first_started").exists)
    second = backend.submit(second_task, second_task)
    assert second.cancel() is True
    assert second.cancelled()
    with pytest.raises(CancelledError):
        second.result(timeout=5)
    time.sleep(0.1)
    assert not (tmp_path / "second_ran").exists()
    assert not first.done()
    assert first.cancel() is True
    _wait_until(first.cancelled)
    backend.shutdown()
    _wait_until(lambda: all(not path.exists() for path in created))


def test_isolated_build_cancels_running_task_on_failure_limit(tmp_path):
    (tmp_path / "task_cancel.py").write_text(
        dedent(
            """\
            import os
            import time
            from pathlib import Path
            from pytask import mark, task

            @mark.try_first
            @task(executor="iso")
            def task_fail():
                raise ValueError("first failure")

            @task(executor="iso")
            def task_slow():
                Path("slow_pid").write_text(str(os.getpid()))
                time.sleep(60)
            """
        ),
        encoding="utf-8",
    )
    started = time.monotonic()
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        max_failures=1,
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 2,
                "environment": "existing",
            }
        },
    )
    elapsed = time.monotonic() - started
    assert session.exit_code == ExitCode.FAILED
    assert elapsed < 30
    assert len(session.execution_reports) == 1
    assert session.execution_reports[0].exc_info is not None
    assert session.execution_reports[0].exc_info[0] is ValueError
    if (tmp_path / "slow_pid").exists():
        slow_pid = int((tmp_path / "slow_pid").read_text())
        _wait_until(lambda: not _pid_alive(slow_pid))


def test_real_venv_environments_isolate_interpreters(tmp_path, venv_provider):
    if shutil.which(sys.executable) is None:
        pytest.skip("current interpreter is unavailable")
    venv_provider.versions = {"one": "one", "two": "two"}
    (tmp_path / "task_venv.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="env_one")
            def task_one(produces=Path("one.txt")):
                import dep
                import sys
                produces.write_text(f"{dep.VERSION}:{sys.prefix}")

            @task(executor="env_two")
            def task_two(produces=Path("two.txt")):
                import dep
                import sys
                produces.write_text(f"{dep.VERSION}:{sys.prefix}")
            """
        ),
        encoding="utf-8",
    )
    try:
        session = build(
            paths=tmp_path,
            experimental=OPT,
            default_executor="env_one",
            executors={
                "env_one": {
                    "type": "isolated",
                    "n_workers": 1,
                    "environment": "one",
                },
                "env_two": {
                    "type": "isolated",
                    "n_workers": 1,
                    "environment": "two",
                },
            },
            environments={"one": {"type": "uv"}, "two": {"type": "uv"}},
        )
    except ProvisioningError as error:
        pytest.skip(f"could not create a local venv: {error}")
    assert session.exit_code == ExitCode.OK
    one_version, one_prefix = (tmp_path / "one.txt").read_text().split(":", 1)
    two_version, two_prefix = (tmp_path / "two.txt").read_text().split(":", 1)
    assert one_version == "one"
    assert two_version == "two"
    assert one_prefix != two_prefix
    assert Path(one_prefix).resolve() != Path(sys.prefix).resolve()
    assert Path(two_prefix).resolve() != Path(sys.prefix).resolve()


def test_isolated_graceful_shutdown_falls_back_to_kill(tmp_path, monkeypatch):
    monkeypatch.setattr(isolated_module, "_GRACEFUL_STOP_TIMEOUT", 0.2)
    monkeypatch.setattr(isolated_module, "request_stop", lambda _directory: None)
    created: list[Path] = []
    original_mkdtemp = isolated_module.tempfile.mkdtemp

    def recording_mkdtemp(*args, **kwargs):
        path = original_mkdtemp(*args, **kwargs)
        created.append(Path(path))
        return path

    monkeypatch.setattr(
        isolated_module,
        "tempfile",
        SimpleNamespace(mkdtemp=recording_mkdtemp),
    )
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 1)
    backend.initialize()

    def compute():
        from pathlib import Path  # noqa: PLC0415

        Path("done_pid").write_text(str(os.getpid()))

    task = TaskWithoutPath(name="compute", function=compute)
    result = backend.submit(task, task).result(timeout=60)
    assert result.exc_info is None
    pid = int((tmp_path / "done_pid").read_text())

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="did not stop within"):
        backend.shutdown()
    elapsed = time.monotonic() - started
    assert elapsed < 10
    _wait_until(lambda: not _pid_alive(pid))
    assert all(not path.exists() for path in created)
    backend.shutdown()


def test_simple_isolated_backend_prepares_auto_environment(tmp_path, fake_provider):
    _write_uv(tmp_path)
    fake_provider.versions = {"auto": "project"}
    (tmp_path / "task_simple.py").write_text(
        dedent(
            """\
            import os
            from pathlib import Path
            from pytask import task

            @task
            def task_simple(produces=Path("simple.txt")):
                import dep
                produces.write_text(f"{dep.VERSION}:{os.getpid()}")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        parallel_backend="isolated",
        n_workers=1,
    )
    assert session.exit_code == ExitCode.OK
    version, pid = (tmp_path / "simple.txt").read_text().split(":")
    assert version == "project"
    assert int(pid) != os.getpid()
    assert fake_provider.prepare_calls == ["auto"]


def test_cancelled_spawn_wakes_queued_job(tmp_path, monkeypatch):
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 1)
    backend.initialize()
    original_spawn = backend._spawn_worker  # noqa: SLF001
    spawning = Event()
    calls: list[str] = []

    def blocking_spawn(slot, job):
        calls.append(job.task.name)
        if len(calls) == 1:
            spawning.set()
            assert job.cancel_event.wait(30)
            return False
        return original_spawn(slot, job)

    monkeypatch.setattr(backend, "_spawn_worker", blocking_spawn)
    first_task = TaskWithoutPath(name="first", function=lambda: None)

    def second():
        import os  # noqa: PLC0415
        from pathlib import Path  # noqa: PLC0415

        Path("second_ok.txt").write_text(str(os.getpid()))

    second_task = TaskWithoutPath(name="second", function=second)
    first = backend.submit(first_task, first_task)
    assert spawning.wait(30)
    second_future = backend.submit(second_task, second_task)
    assert first.cancel() is True
    assert first.cancelled()
    result = second_future.result(timeout=60)
    assert result.exc_info is None
    assert (tmp_path / "second_ok.txt").exists()
    assert calls == ["first", "second"]
    backend.shutdown()


def test_isolated_teardown_failures_are_aggregated(tmp_path, monkeypatch):
    def fail_remove(path):
        msg = f"simulated cleanup failure for {path.name}"
        raise PermissionError(msg)

    monkeypatch.setattr(isolated_module, "_remove_tree", fail_remove)
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 2)
    backend.initialize()

    def first():
        import time  # noqa: PLC0415
        from pathlib import Path  # noqa: PLC0415

        Path("first_started").touch()
        deadline = time.time() + 30
        while not Path("second_started").exists():
            if time.time() > deadline:
                msg = "tasks did not overlap"
                raise TimeoutError(msg)
            time.sleep(0.02)

    def second():
        import time  # noqa: PLC0415
        from pathlib import Path  # noqa: PLC0415

        Path("second_started").touch()
        deadline = time.time() + 30
        while not Path("first_started").exists():
            if time.time() > deadline:
                msg = "tasks did not overlap"
                raise TimeoutError(msg)
            time.sleep(0.02)

    first_task = TaskWithoutPath(name="first", function=first)
    second_task = TaskWithoutPath(name="second", function=second)
    first_future = backend.submit(first_task, first_task)
    second_future = backend.submit(second_task, second_task)
    assert first_future.result(timeout=60).exc_info is None
    assert second_future.result(timeout=60).exc_info is None
    with pytest.raises(RuntimeError) as raised:
        backend.shutdown()
    message = str(raised.value)
    assert "Isolated worker teardown failed" in message
    assert message.count("simulated cleanup failure") >= 2
    backend.shutdown()


def test_isolated_teardown_failure_fails_build(tmp_path, monkeypatch, runner):
    def fail_remove(path):
        msg = f"simulated cleanup failure for {path.name}"
        raise PermissionError(msg)

    monkeypatch.setattr(isolated_module, "_remove_tree", fail_remove)
    (tmp_path / "task_cleanup.py").write_text(
        dedent(
            """\
            from pytask import task

            @task(executor="iso")
            def task_cleanup():
                pass
            """
        ),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        dedent(
            """\
            [tool.pytask.ini_options]
            default_executor = "iso"

            [tool.pytask.ini_options.experimental]
            execution-engine = true

            [tool.pytask.ini_options.executors.iso]
            type = "isolated"
            n_workers = 1
            environment = "existing"
            """
        ),
        encoding="utf-8",
    )
    result = runner.invoke(cli, [str(tmp_path)])
    assert result.exit_code == ExitCode.FAILED
    assert "Isolated worker teardown failed" in result.output
    assert "simulated cleanup failure" in result.output


def test_isolated_request_cleanup_failure_does_not_replay_task(tmp_path):
    (tmp_path / "task_replay.py").write_text(
        dedent(
            """\
            import pathlib
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_first(produces=Path("first.txt")):
                original = pathlib.Path.unlink
                failed = {"done": False}

                def flaky_unlink(self, *args, **kwargs):
                    if not failed["done"]:
                        failed["done"] = True
                        raise PermissionError("simulated unlink failure")
                    return original(self, *args, **kwargs)

                pathlib.Path.unlink = flaky_unlink
                produces.write_text("first")

            @task(executor="iso")
            def task_second(
                first=Path("first.txt"), produces=Path("second.txt")
            ):
                produces.write_text("second")
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "first.txt").read_text(encoding="utf-8") == "first"
    assert (tmp_path / "second.txt").read_text(encoding="utf-8") == "second"
    names = sorted(
        report.task.name.rsplit("::", 1)[-1] for report in session.execution_reports
    )
    assert names == ["task_first", "task_second"]


def test_image_worker_launch_binds_job_directory(tmp_path):
    image = tmp_path / "image.sif"
    image.write_bytes(b"image")
    job = tmp_path / "job"
    job.mkdir()
    prefix = ("apptainer", "exec", "--bind", "src:src", str(image), "python")
    result = _worker_launch_prefix(prefix, job, image)
    bind_entry = f"{job}:{job}"
    assert "--bind" in result
    bind_index = result.index("--bind", result.index("src:src"))
    assert result[bind_index : bind_index + 2] == ("--bind", bind_entry)
    assert result.index(bind_entry) < result.index(str(image))
    assert result[-2:] == (str(image), "python")
    if os.name != "nt":
        with pytest.raises(ProvisioningError) as raised:
            _worker_launch_prefix(prefix, tmp_path / "bad:dir", image)
        assert raised.value.code == "PYTASK-ENV-191"


def test_isolated_persistent_worker_state_persists_across_tasks(tmp_path):
    (tmp_path / "task_state.py").write_text(
        dedent(
            """\
            import os
            import sys
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_mutate(produces=Path("mutate.txt")):
                nested = Path("nested").resolve()
                nested.mkdir(exist_ok=True)
                os.chdir(nested)
                os.environ["PYTASK_ISOLATED_STATE_LEAK"] = "leaked"
                sys.path.insert(0, str(nested))
                produces.write_text(str(os.getpid()))

            @task(executor="iso")
            def task_observe(
                marker=Path("mutate.txt"), produces=Path("observed.txt")
            ):
                produces.write_text(
                    f"{os.getpid()}|{Path.cwd().name}|"
                    f"{os.environ.get('PYTASK_ISOLATED_STATE_LEAK')}|"
                    f"{sys.path[0]}"
                )
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "existing",
            }
        },
    )
    assert session.exit_code == ExitCode.OK
    mutate_pid = (tmp_path / "mutate.txt").read_text()
    observed_pid, cwd_name, env_value, sys_path = (
        (tmp_path / "observed.txt").read_text().split("|")
    )
    assert observed_pid == mutate_pid
    assert cwd_name == "nested"
    assert env_value == "leaked"
    assert sys_path == str((tmp_path / "nested").resolve())


def test_isolated_worker_startup_timeout(tmp_path, fake_provider, monkeypatch):
    fake_provider.versions = {"one": "one"}
    fake_provider.startup_delay = 30
    created: list[Path] = []
    original_mkdtemp = isolated_module.tempfile.mkdtemp

    def recording_mkdtemp(*args, **kwargs):
        path = original_mkdtemp(*args, **kwargs)
        created.append(Path(path))
        return path

    monkeypatch.setattr(
        isolated_module,
        "tempfile",
        SimpleNamespace(mkdtemp=recording_mkdtemp),
    )
    (tmp_path / "task_timeout.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_timeout(produces=Path("timeout.txt")):
                produces.write_text("ran")
            """
        ),
        encoding="utf-8",
    )
    started = time.monotonic()
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
                "startup_timeout": 0.2,
            }
        },
        environments={"one": {"type": "uv"}},
    )
    elapsed = time.monotonic() - started
    assert elapsed < 15
    assert session.exit_code == ExitCode.FAILED
    assert len(session.execution_reports) == 1
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert isinstance(report.exc_info[1], ProvisioningError)
    assert report.exc_info[1].code == "PYTASK-ENV-190"
    assert "did not become ready within 0.2 seconds" in str(report.exc_info[1])
    assert not (tmp_path / "timeout.txt").exists()
    assert created
    _wait_until(lambda: all(not path.exists() for path in created))


def test_secure_directory_restricts_private_permissions(tmp_path, monkeypatch):
    target = tmp_path / "private"
    target.mkdir()
    if os.name == "posix":
        isolated_module._secure_directory(target)  # noqa: SLF001
        assert target.stat().st_mode & 0o077 == 0
        return
    if shutil.which("icacls") is None:
        pytest.skip("icacls is unavailable")
    calls: list[tuple[Any, ...]] = []

    def fake_run(argv, **kwargs):
        calls.append((argv, kwargs))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(isolated_module.subprocess, "run", fake_run)
    isolated_module._secure_directory(target)  # noqa: SLF001
    assert len(calls) == 1
    argv, kwargs = calls[0]
    assert Path(argv[0]).name.lower() in {"icacls", "icacls.exe"}
    assert str(target) in argv
    assert "/inheritance:r" in argv
    assert any("(OI)(CI)F" in arg for arg in argv)
    assert kwargs["check"] is False
    assert kwargs["capture_output"] is True


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions")
def test_secure_directory_raises_on_chmod_failure(tmp_path, monkeypatch):
    target = tmp_path / "private"
    target.mkdir()

    def fail_chmod(_self, _mode):
        msg = "chmod denied"
        raise PermissionError(msg)

    monkeypatch.setattr(Path, "chmod", fail_chmod)
    with pytest.raises(ProvisioningError) as raised:
        isolated_module._secure_directory(target)  # noqa: SLF001
    assert raised.value.code == "PYTASK-ENV-190"
    assert raised.value.phase == "activate"
    assert "chmod denied" in str(raised.value)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows ACL behavior")
def test_secure_directory_requires_icacls_on_windows(tmp_path, monkeypatch):
    target = tmp_path / "private"
    target.mkdir()
    monkeypatch.setenv("USERNAME", "tester")
    monkeypatch.setattr(
        isolated_module, "shutil", SimpleNamespace(which=lambda _name: None)
    )
    with pytest.raises(ProvisioningError) as raised:
        isolated_module._secure_directory(target)  # noqa: SLF001
    assert raised.value.code == "PYTASK-ENV-190"
    assert raised.value.phase == "activate"
    assert "icacls" in str(raised.value)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows ACL behavior")
def test_secure_directory_raises_on_icacls_failure(tmp_path, monkeypatch):
    target = tmp_path / "private"
    target.mkdir()
    calls: list[tuple[Any, ...]] = []

    def fake_run(argv, **kwargs):
        calls.append((argv, kwargs))
        return SimpleNamespace(returncode=5, stdout="", stderr="access denied")

    monkeypatch.setenv("USERNAME", "tester")
    monkeypatch.setattr(
        isolated_module, "shutil", SimpleNamespace(which=lambda _name: "icacls")
    )
    monkeypatch.setattr(isolated_module.subprocess, "run", fake_run)
    with pytest.raises(ProvisioningError) as raised:
        isolated_module._secure_directory(target)  # noqa: SLF001
    assert raised.value.code == "PYTASK-ENV-190"
    assert raised.value.phase == "activate"
    assert "exit code 5" in str(raised.value)
    assert "access denied" in str(raised.value)
    assert calls
    assert calls[0][1]["capture_output"] is True


def test_isolated_secure_directory_failure_removes_job_directory(tmp_path, monkeypatch):
    created: list[Path] = []
    original_mkdtemp = isolated_module.tempfile.mkdtemp

    def recording_mkdtemp(*args, **kwargs):
        path = original_mkdtemp(*args, **kwargs)
        created.append(Path(path))
        return path

    monkeypatch.setattr(
        isolated_module,
        "tempfile",
        SimpleNamespace(mkdtemp=recording_mkdtemp),
    )

    def fail_secure(_path):
        msg = "cannot secure directory"
        code = "PYTASK-ENV-190"
        raise ProvisioningError(code, msg, phase="activate")

    monkeypatch.setattr(isolated_module, "_secure_directory", fail_secure)
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 1)
    backend.initialize()
    task = TaskWithoutPath(name="secure_failure", function=lambda: None)
    future = backend.submit(task, task)
    with pytest.raises(ProvisioningError, match="cannot secure directory"):
        future.result(timeout=30)
    assert created
    assert all(not path.exists() for path in created)
    backend.shutdown()


def test_isolated_snapshot_ignores_live_shadow_at_worker_startup(
    tmp_path, fake_provider
):
    fake_provider.versions = {"one": "one"}
    (tmp_path / "pytask_parallel.py").write_text(
        "raise RuntimeError('live pytask_parallel shadow imported')\n",
        encoding="utf-8",
    )
    (tmp_path / "cloudpickle.py").write_text(
        "raise RuntimeError('live cloudpickle shadow imported')\n",
        encoding="utf-8",
    )
    (tmp_path / "helper.py").write_text("VALUE = 'snapshot-value'\n", encoding="utf-8")
    (tmp_path / "task_shadow.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_shadow(produces=Path("shadow.txt")):
                import helper
                produces.write_text(helper.VALUE)
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        environments={"one": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "shadow.txt").read_text() == "snapshot-value"


def test_isolated_snapshot_blocks_excluded_live_module(tmp_path, fake_provider):
    fake_provider.versions = {"one": "one"}
    (tmp_path / "excluded_helper.py").write_text(
        "VALUE = 'live-excluded'\n", encoding="utf-8"
    )
    (tmp_path / "task_excluded.py").write_text(
        dedent(
            """\
            from pytask import task

            @task(executor="iso")
            def task_excluded():
                import excluded_helper
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        max_failures=5,
        workspace={"exclude": ["excluded_helper.py"]},
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        environments={"one": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.FAILED
    report = session.execution_reports[0]
    assert report.exc_info is not None
    assert report.exc_info[0] is ModuleNotFoundError
    assert "excluded_helper" in str(report.exc_info[1])


def test_isolated_snapshot_blocks_module_created_after_snapshot(
    tmp_path, fake_provider
):
    fake_provider.versions = {"one": "one"}
    (tmp_path / "task_late.py").write_text(
        dedent(
            """\
            from pathlib import Path
            from pytask import task

            @task(executor="iso")
            def task_create(produces=Path("created.txt")):
                Path("late_helper.py").write_text(
                    "VALUE = 'created-later'\\n", encoding="utf-8"
                )
                produces.write_text("created")

            @task(executor="iso")
            def task_import(created=Path("created.txt"), produces=Path("imported.txt")):
                import late_helper
                produces.write_text(late_helper.VALUE)
            """
        ),
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        default_executor="iso",
        max_failures=5,
        executors={
            "iso": {
                "type": "isolated",
                "n_workers": 1,
                "environment": "one",
            }
        },
        environments={"one": {"type": "uv"}},
    )
    assert session.exit_code == ExitCode.FAILED
    reports = {
        report.task.name.rsplit("::", 1)[-1]: report
        for report in session.execution_reports
    }
    assert reports["task_create"].outcome == TaskOutcome.SUCCESS
    assert reports["task_import"].exc_info is not None
    assert reports["task_import"].exc_info[0] is ModuleNotFoundError
    assert "late_helper" in str(reports["task_import"].exc_info[1])
    assert (tmp_path / "late_helper.py").is_file()


def test_isolated_worker_failure_result_discards_worker(tmp_path):
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 1)
    backend.initialize()

    def crash():
        from pathlib import Path  # noqa: PLC0415

        Path("crash_pid").write_text(str(os.getpid()))
        msg = "task crashed"
        raise GeneratorExit(msg)

    task = TaskWithoutPath(name="crash", function=crash)
    result = backend.submit(task, task).result(timeout=60)
    assert result.exc_info is not None
    assert result.exc_info[0] is RuntimeError
    assert "GeneratorExit: task crashed" in str(result.exc_info[1])
    crash_pid = int((tmp_path / "crash_pid").read_text(encoding="utf-8"))

    def after():
        from pathlib import Path  # noqa: PLC0415

        Path("after_pid").write_text(str(os.getpid()))

    after_task = TaskWithoutPath(name="after", function=after)
    after_result = backend.submit(after_task, after_task).result(timeout=60)
    assert after_result.exc_info is None
    after_pid = int((tmp_path / "after_pid").read_text(encoding="utf-8"))
    assert after_pid != crash_pid
    backend.shutdown()
    _wait_until(lambda: not _pid_alive(crash_pid))
    _wait_until(lambda: not _pid_alive(after_pid))


def test_isolated_job_directory_removal_failure_is_surfaced(tmp_path, monkeypatch):
    def fail_rmtree(_path, *_args, **_kwargs):
        msg = "simulated persistent unlink failure"
        raise PermissionError(msg)

    monkeypatch.setattr(isolated_module.shutil, "rmtree", fail_rmtree)
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 1)
    backend.initialize()
    task = TaskWithoutPath(name="ok", function=lambda: None)
    result = backend.submit(task, task).result(timeout=60)
    assert result.exc_info is None
    with pytest.raises(RuntimeError) as raised:
        backend.shutdown()
    message = str(raised.value)
    assert "Isolated worker teardown failed" in message
    assert "Could not remove isolated job directory" in message
    assert "simulated persistent unlink failure" in message


def test_isolated_secure_directory_runs_outside_condition_lock(tmp_path, monkeypatch):
    first_entered = Event()
    second_entered = Event()
    release_first = Event()
    calls = 0

    def fake_secure(_path):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_entered.set()
            assert release_first.wait(20)
        else:
            second_entered.set()

    monkeypatch.setattr(isolated_module, "_secure_directory", fake_secure)
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 2)
    backend.initialize()
    first_task = TaskWithoutPath(name="first", function=lambda: None)
    second_task = TaskWithoutPath(name="second", function=lambda: None)
    first = backend.submit(first_task, first_task)
    try:
        assert first_entered.wait(20)
        second = backend.submit(second_task, second_task)
        assert second_entered.wait(10)
        release_first.set()
        assert first.result(timeout=60).exc_info is None
        assert second.result(timeout=60).exc_info is None
    finally:
        release_first.set()
    assert calls == 2
    backend.shutdown()


def test_isolated_cancel_during_secure_directory_cleans_up(tmp_path, monkeypatch):
    created: list[Path] = []
    original_mkdtemp = isolated_module.tempfile.mkdtemp

    def recording_mkdtemp(*args, **kwargs):
        path = original_mkdtemp(*args, **kwargs)
        created.append(Path(path))
        return path

    monkeypatch.setattr(
        isolated_module,
        "tempfile",
        SimpleNamespace(mkdtemp=recording_mkdtemp),
    )
    entered = Event()
    release = Event()

    def fake_secure(_path):
        entered.set()
        assert release.wait(20)

    monkeypatch.setattr(isolated_module, "_secure_directory", fake_secure)
    backend = IsolatedBackend(None, tmp_path, TaskWorker(), 1)
    backend.initialize()
    first_task = TaskWithoutPath(name="cancel", function=lambda: None)
    first = backend.submit(first_task, first_task)
    try:
        assert entered.wait(20)
        assert first.cancel() is True
    finally:
        release.set()
    assert first.cancelled()
    _wait_until(lambda: all(not path.exists() for path in created))

    def successor():
        from pathlib import Path  # noqa: PLC0415

        Path("successor.txt").write_text("ok", encoding="utf-8")

    second_task = TaskWithoutPath(name="successor", function=successor)
    second = backend.submit(second_task, second_task)
    assert second.result(timeout=60).exc_info is None
    assert (tmp_path / "successor.txt").read_text() == "ok"
    backend.shutdown()
    _wait_until(lambda: all(not path.exists() for path in created))


def test_secure_directory_windows_utf8_and_platform_fail_closed(tmp_path, monkeypatch):
    target = tmp_path / "private"
    target.mkdir()
    monkeypatch.setattr(isolated_module.os, "name", "nt")
    monkeypatch.setattr(isolated_module.sys, "platform", "win32")
    monkeypatch.setenv("USERNAME", "tester")
    monkeypatch.setattr(isolated_module.shutil, "which", lambda _name: "icacls")
    calls: list[tuple[Any, ...]] = []

    def fake_run(argv, **kwargs):
        calls.append((argv, kwargs))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(isolated_module.subprocess, "run", fake_run)
    isolated_module._secure_directory(target)  # noqa: SLF001
    assert len(calls) == 1
    assert calls[0][1]["encoding"] == "utf-8"
    assert calls[0][1]["errors"] == "replace"

    monkeypatch.setattr(isolated_module.os, "name", "java")
    monkeypatch.setattr(isolated_module.sys, "platform", "java")
    with pytest.raises(ProvisioningError) as raised:
        isolated_module._secure_directory(target)  # noqa: SLF001
    assert raised.value.code == "PYTASK-ENV-190"
    assert "unsupported platform" in str(raised.value)


def test_secure_directory_windows_wraps_acl_errors(tmp_path, monkeypatch):
    target = tmp_path / "private"
    target.mkdir()
    monkeypatch.setattr(isolated_module.os, "name", "nt")
    monkeypatch.setattr(isolated_module.sys, "platform", "win32")
    monkeypatch.setenv("USERNAME", "tester")
    monkeypatch.setattr(isolated_module.shutil, "which", lambda _name: "icacls")

    def fail_run(_argv, **_kwargs):
        msg = "utf-8"
        raise UnicodeDecodeError(msg, b"\xff", 0, 1, "bad output")

    monkeypatch.setattr(isolated_module.subprocess, "run", fail_run)
    with pytest.raises(ProvisioningError) as raised:
        isolated_module._secure_directory(target)  # noqa: SLF001
    assert raised.value.code == "PYTASK-ENV-190"
    assert "UnicodeDecodeError" in str(raised.value)

    def fail_user():
        msg = "no user database"
        raise RuntimeError(msg)

    monkeypatch.delenv("USERNAME", raising=False)
    monkeypatch.setattr(isolated_module.getpass, "getuser", fail_user)
    with pytest.raises(ProvisioningError) as raised:
        isolated_module._secure_directory(target)  # noqa: SLF001
    assert raised.value.code == "PYTASK-ENV-190"
    assert "USERNAME" in str(raised.value)


def test_isolated_worker_environment_removes_live_source_descendants(
    tmp_path, monkeypatch
):
    live = tmp_path / "project"
    (live / "src").mkdir(parents=True)
    snapshot = tmp_path / "snapshot"
    (snapshot / "src").mkdir(parents=True)
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    bootstrap = WorkerBootstrap(
        "runtime",
        (str(snapshot), str(snapshot / "src")),
        {str(live): str(snapshot)},
        str(live),
    )
    other = tmp_path / "other"
    other.mkdir()
    launch = ProcessLaunch((sys.executable,), {}, bootstrap)
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join([str(live / "src"), str(live), str(other)]),
    )
    environment = isolated_module._worker_environment(launch, job_dir)  # noqa: SLF001
    assert environment.get("PYTHONPATH") == str(other)


def test_isolated_worker_environment_preserves_store_dependency_under_live_src(
    tmp_path, monkeypatch
):
    live = tmp_path / "project"
    store = live / "src" / ".store"
    snapshot = store / "sources" / "digest" / "tree"
    snapshot.mkdir(parents=True)
    dep_dir = store / "builds" / "env" / "deps"
    dep_dir.mkdir(parents=True)
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    bootstrap = WorkerBootstrap(
        "runtime",
        (str(snapshot), str(live / "src")),
        {str(live): str(snapshot)},
        str(live),
    )
    other = tmp_path / "other"
    other.mkdir()
    launch = ProcessLaunch((sys.executable,), {}, bootstrap)
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join([str(dep_dir), str(live / "src"), str(other)]),
    )
    environment = isolated_module._worker_environment(launch, job_dir)  # noqa: SLF001
    entries = environment.get("PYTHONPATH", "").split(os.pathsep)
    assert str(dep_dir) in entries
    assert str(other) in entries
    assert str(live / "src") not in entries
