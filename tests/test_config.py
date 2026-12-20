from __future__ import annotations

import os
import textwrap

import pytest
from pytask import ExitCode
from pytask import Session
from pytask import build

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
        pytest.param(
            "parallel_backend",
            "dask",
            ExitCode.CONFIGURATION_FAILED,
            marks=pytest.mark.skip(reason="Dask is not yet supported"),
        ),
        ("parallel_backend", ParallelBackend.CUSTOM, ExitCode.FAILED),
    ],
)
def test_reading_values_from_config_file(
    tmp_path, configuration_option, value, exit_code
):
    config_value = value.value if isinstance(value, ParallelBackend) else value
    config = f"""
    [tool.pytask.ini_options]
    {configuration_option} = {config_value!r}
    """
    tmp_path.joinpath("pyproject.toml").write_text(textwrap.dedent(config))

    session = build(paths=tmp_path)

    assert session.exit_code == exit_code
    if value == "auto":
        value = (os.cpu_count() or 1) - 1
    if value != "unknown_backend":
        assert session.config[configuration_option] == value


@pytest.mark.parametrize(("workers", "label"), [(1, "1 worker"), (4, "4 workers")])
def test_header_contribution(workers, label, capsys):
    session = Session(config={"n_workers": workers})
    assert pytask_log_session_header(session) == label
    assert not capsys.readouterr().out


def test_worker_count_in_session_header(tmp_path, capsys):
    session = build(
        paths=tmp_path, n_workers=2, parallel_backend=ParallelBackend.THREADS
    )
    assert session.exit_code == ExitCode.OK
    output = capsys.readouterr().out
    assert output.count("2 workers") == 1
    assert "Starting 2 workers" not in output
