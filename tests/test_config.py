from __future__ import annotations

import os
import textwrap

import pytest
from pytask import ExitCode
from pytask import build

from pytask_parallel import ParallelBackend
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


@pytest.mark.parametrize(("pdb", "trace"), [(True, False), (False, True)])
def test_debugging_with_isolated_backend_falls_back_to_sequential(
    tmp_path, monkeypatch, pdb, trace
):
    (tmp_path / "task_example.py").write_text(
        "def task_example(): pass\n", encoding="utf-8"
    )
    if trace:
        monkeypatch.setattr("pdb.Pdb.cmdloop", lambda self: self.onecmd("continue"))
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        parallel_backend="isolated",
        pdb=pdb,
        trace=trace,
    )
    assert session.exit_code == ExitCode.OK
    assert session.config["executor"] == "sequential"
    assert not session.config.get("_named_executors")


@pytest.mark.parametrize(("pdb", "trace"), [(True, False), (False, True)])
def test_debugging_with_named_executor_still_fails(tmp_path, monkeypatch, pdb, trace):
    if trace:
        monkeypatch.setattr("pdb.Pdb.cmdloop", lambda self: self.onecmd("continue"))
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        default_executor="iso",
        executors={"iso": {"type": "isolated", "n_workers": 1}},
        pdb=pdb,
        trace=trace,
    )
    assert session.exit_code == ExitCode.CONFIGURATION_FAILED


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
