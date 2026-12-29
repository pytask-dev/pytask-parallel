from __future__ import annotations

from textwrap import dedent

import pytest
from pytask import Config
from pytask import ExitCode
from pytask import TaskOutcome
from pytask import build
from pytask import cli

from pytask_parallel.backends import registry
from pytask_parallel.config import PARALLEL_STATE

OPT = {"execution-engine": True}


@pytest.mark.parametrize("kind", ["threads", "processes"])
def test_named_pools(tmp_path, kind):
    (tmp_path / "task_routes.py").write_text(
        dedent("""
        from pathlib import Path
        from pytask import task
        import threading

        @task(executor="compute")
        def task_a(produces=Path("data")):
            produces.write_text("first")

        def task_b(data=Path("data"), produces=Path("result")):
            assert threading.current_thread() is not threading.main_thread()
            produces.write_text(data.read_text())
    """)
    )
    session = build(
        paths=tmp_path,
        experimental=OPT,
        executors={"compute": {"type": kind, "n_workers": 2}},
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "result").read_text() == "first"


@pytest.mark.parametrize("args", [["-n", "1"], ["--parallel-backend", "threads"]])
def test_named_cli_conflict(tmp_path, runner, args):
    (tmp_path / "pyproject.toml").write_text("""
[tool.pytask.ini_options.experimental]
execution-engine = true
[tool.pytask.ini_options.executors.local]
type = "threads"
""")
    result = runner.invoke(cli, [str(tmp_path), *args])
    assert result.exit_code == ExitCode.CONFIGURATION_FAILED
    assert "cannot be combined" in result.output


def test_unused_named_executor(tmp_path, monkeypatch):
    (tmp_path / "task_a.py").write_text("def task_a(): pass")
    calls = []
    original = type(registry).get_parallel_backend

    def record(self, kind, n_workers):
        calls.append((kind.value, n_workers))
        return original(self, kind, n_workers)

    monkeypatch.setattr(type(registry), "get_parallel_backend", record)
    session = build(
        paths=tmp_path,
        experimental=OPT,
        executors={"unused": {"type": "processes", "n_workers": 3}},
    )
    assert session.exit_code == ExitCode.OK
    assert calls == [("threads", 1)]


def test_named_cli_routes(tmp_path, runner):
    (tmp_path / "pyproject.toml").write_text("""
[tool.pytask.ini_options]
default_executor = "local"
[tool.pytask.ini_options.experimental]
execution-engine = true
[tool.pytask.ini_options.executors.local]
type = "threads"
n_workers = 1
""")
    (tmp_path / "task_a.py").write_text("def task_a(): pass")
    result = runner.invoke(cli, [str(tmp_path)])
    assert result.exit_code == ExitCode.OK, result.output


def test_simple_auto(tmp_path, monkeypatch):
    monkeypatch.setattr("os.cpu_count", lambda: 5)
    session = build(paths=tmp_path, experimental=OPT, parallel_backend="threads")
    config = session.config
    assert isinstance(config, Config)
    state = config.stash[PARALLEL_STATE]
    assert state.n_workers == 4
    assert state.parallel_backend == "threads"
    assert session.config["plugins.parallel.n_workers"] is None
    session = build(paths=tmp_path, experimental=OPT, n_workers="auto")
    config = session.config
    assert isinstance(config, Config)
    state = config.stash[PARALLEL_STATE]
    assert state.n_workers == 4
    assert state.parallel_backend == "loky"
    assert session.config["plugins.parallel.n_workers"] == "auto"


def test_skipped_task_never_opens_pool(tmp_path, monkeypatch):
    (tmp_path / "task_skip.py").write_text("""
import pytask
@pytask.mark.skip(reason="unneeded")
@pytask.task(executor="compute")
def task_skipped(): pass
""")

    def forbidden(*_args, **_kwargs):
        pytest.fail("A skipped task must not provision workers.")

    monkeypatch.setattr(type(registry), "get_parallel_backend", forbidden)
    session = build(
        paths=tmp_path,
        experimental=OPT,
        executors={"compute": {"type": "processes", "n_workers": 2}},
    )
    assert session.exit_code == ExitCode.OK
    assert [r.outcome for r in session.execution_reports] == [TaskOutcome.SKIP]


@pytest.mark.parametrize("kind", ["threads", "asyncio", "processes"])
def test_worker_interrupt_stops_admission(tmp_path, kind):
    keyword = "async " if kind == "asyncio" else ""
    (tmp_path / "task_interrupt.py").write_text(f"""
from pathlib import Path
from pytask import mark

@mark.try_first
{keyword}def task_interrupt():
    print("before interrupt")
    raise KeyboardInterrupt

{keyword}def task_later(produces=Path("later")):
    produces.touch()
""")
    session = build(
        paths=tmp_path,
        experimental=OPT,
        parallel_backend=kind,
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
