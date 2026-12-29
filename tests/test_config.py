from __future__ import annotations

import os
import textwrap

import pytest
from pytask import ExitCode
from pytask import Session
from pytask import build
from pytask import console

from pytask_parallel import ParallelBackend
from pytask_parallel.logging import pytask_log_session_header
from tests.conftest import skip_if_deadlock


@pytest.mark.parametrize(
    ("pdb", "n_workers", "expected"),
    [
        (False, 1, 1),
        (True, 1, 1),
        (True, 2, 2),
        (False, 2, 2),
        (False, "auto", (os.cpu_count() or 1) - 1),
    ],
)
def test_interplay_between_debugging_and_parallel(tmp_path, pdb, n_workers, expected):
    session = build(paths=tmp_path, pdb=pdb, n_workers=n_workers)
    assert session.config["n_workers"] == expected


@pytest.mark.parametrize(
    ("configuration_option", "value", "exit_code"),
    [
        ("n_workers", "auto", ExitCode.OK),
        ("n_workers", 1, ExitCode.OK),
        ("n_workers", 2, ExitCode.OK),
        ("parallel_backend", "unknown_backend", ExitCode.CONFIGURATION_FAILED),
        pytest.param(
            "parallel_backend",
            ParallelBackend.LOKY,
            ExitCode.OK,
            marks=skip_if_deadlock,
        ),
        ("parallel_backend", ParallelBackend.PROCESSES, ExitCode.OK),
        ("parallel_backend", ParallelBackend.THREADS, ExitCode.OK),
        ("parallel_backend", ParallelBackend.DASK, ExitCode.OK),
        ("parallel_backend", ParallelBackend.CUSTOM, ExitCode.FAILED),
    ],
)
def test_reading_values_from_config_file(
    tmp_path, configuration_option, value, exit_code, pytestconfig
):
    config_value = value.value if isinstance(value, ParallelBackend) else value
    config = f"""
    [tool.pytask.ini_options]
    {configuration_option} = {config_value!r}
    """
    if value == ParallelBackend.DASK:
        config += "    n_workers = 1\n"
    tmp_path.joinpath("pyproject.toml").write_text(textwrap.dedent(config))

    # A lazy executor only looks up the custom pool when work is submitted.
    if value == ParallelBackend.CUSTOM:
        (tmp_path / "task_example.py").write_text("def task_example(): pass")
    session = build(paths=tmp_path)

    assert session.exit_code == exit_code
    enabled = pytestconfig.getoption("--experimental-execution")
    if exit_code == ExitCode.OK:
        assert ("executors" in session.config) is enabled
    if enabled:
        value = config_value
    if value == "auto":
        value = (os.cpu_count() or 1) - 1
    if value != "unknown_backend":
        assert session.config[configuration_option] == value


@pytest.mark.parametrize(
    ("backend", "workers", "label"),
    [
        ("threads", 1, "1 worker"),
        ("threads", 4, "4 workers"),
        ("asyncio", 1, "1 async slot · 1 sync worker"),
        ("asyncio", 100, "100 async slots · 1 sync worker"),
    ],
)
def test_header_contribution(backend, workers, label, capsys):
    session = Session(config={"parallel_backend": backend, "n_workers": workers})
    assert pytask_log_session_header(session) == label
    assert not capsys.readouterr().out


@pytest.mark.parametrize("interactive", [True, False])
@pytest.mark.parametrize("backend", ["threads", "asyncio"])
def test_worker_count_in_session_header(
    tmp_path, capsys, monkeypatch, interactive, backend
):
    monkeypatch.setattr(console, "is_interactive", interactive)
    monkeypatch.setattr(console, "width", 160)
    (tmp_path / "task_example.py").write_text(
        "from pathlib import Path\n"
        "def task_write(produces=Path('output.txt')): produces.touch()\n"
        "def task_other(): pass\n"
    )
    if backend == "asyncio":
        session = build(
            paths=tmp_path,
            n_workers=2,
            parallel_backend=backend,
            experimental={"execution-engine": True},
        )
    else:
        session = build(paths=tmp_path, n_workers=2, parallel_backend=backend)
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "output.txt").exists()
    output = capsys.readouterr().out
    label = "2 async slots · 1 sync worker" if backend == "asyncio" else "2 workers"
    assert output.count(label) == 1
    if interactive:
        assert f"{tmp_path.name} · {label} · 2 tasks" in output
    else:
        assert label in output.splitlines()


@pytest.mark.parametrize("flag", ["dry_run", "explain"])
def test_preview_omits_worker_count(tmp_path, capsys, flag):
    session = build(
        paths=tmp_path,
        n_workers=2,
        parallel_backend="threads",
        dry_run=flag == "dry_run",
        explain=flag == "explain",
    )
    assert session.exit_code == ExitCode.OK
    assert "2 workers" not in capsys.readouterr().out
