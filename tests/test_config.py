from __future__ import annotations

import json
import os
import textwrap
import tomllib
import warnings

import pytest
from pytask import ExitCode
from pytask import PytaskWarning
from pytask import build
from pytask import cli
from pytask import is_experimental_execution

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
    with pytest.warns(PytaskWarning, match="plugins.parallel.n_workers"):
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
    with pytest.warns(PytaskWarning):
        session = build(paths=tmp_path)

    assert session.exit_code == exit_code
    enabled = pytestconfig.getoption("--experimental-execution")
    if exit_code == ExitCode.OK:
        assert is_experimental_execution(session.config) is enabled
    if enabled:
        value = config_value
    if value == "auto":
        value = (os.cpu_count() or 1) - 1
    if value != "unknown_backend":
        assert session.config[configuration_option] == value


@pytest.mark.parametrize(
    ("configuration_option", "value", "expected"),
    [
        ("n_workers", "auto", (os.cpu_count() or 1) - 1),
        ("n_workers", 1, 1),
        ("n_workers", 2, 2),
        ("parallel_backend", "threads", ParallelBackend.THREADS),
        ("parallel_backend", "processes", ParallelBackend.PROCESSES),
    ],
)
def test_reading_values_from_canonical_config_file(
    tmp_path, configuration_option, value, expected, pytestconfig
):
    config_value = f'"{value}"' if isinstance(value, str) else value
    tmp_path.joinpath("pyproject.toml").write_text(
        textwrap.dedent(
            f"""
            [tool.pytask.plugins.parallel]
            {configuration_option} = {config_value}
            """
        )
    )

    with warnings.catch_warnings():
        warnings.simplefilter("error", PytaskWarning)
        session = build(paths=tmp_path)

    enabled = pytestconfig.getoption("--experimental-execution")
    if enabled and isinstance(expected, ParallelBackend):
        expected = value
    assert session.exit_code == ExitCode.OK
    assert session.config[configuration_option] == expected
    assert session.config[f"plugins.parallel.{configuration_option}"] == expected


def test_legacy_flat_plugin_keys_warn_deprecation(tmp_path, pytestconfig):
    tmp_path.joinpath("pyproject.toml").write_text(
        textwrap.dedent(
            """
            [tool.pytask]
            n_workers = 2
            parallel_backend = "threads"
            """
        )
    )

    with pytest.warns(PytaskWarning) as records:
        session = build(paths=tmp_path)

    enabled = pytestconfig.getoption("--experimental-execution")
    expected_backend = "threads" if enabled else ParallelBackend.THREADS
    assert session.exit_code == ExitCode.OK
    assert session.config["n_workers"] == 2
    assert session.config["plugins.parallel.n_workers"] == 2
    assert session.config["parallel_backend"] == expected_backend
    messages = [str(record.message) for record in records]
    assert any("plugins.parallel.n_workers" in message for message in messages)
    assert any("plugins.parallel.parallel_backend" in message for message in messages)


def test_cli_override_canonical_values_and_origin(tmp_path, runner):
    (tmp_path / "task_x.py").write_text("def task_x(): pass\n")

    result = runner.invoke(
        cli,
        [
            "config",
            "show",
            "plugins.parallel.n_workers",
            "-O",
            "plugins.parallel.n_workers=2",
            "--origin",
            "--format",
            "json",
        ],
    )
    assert result.exit_code == ExitCode.OK, result.output
    entries = json.loads(result.output)["values"]
    assert [entry["key"] for entry in entries] == ["plugins.parallel.n_workers"]
    assert entries[0]["value"] == 2
    assert entries[0]["origin"].startswith("override:")

    result = runner.invoke(
        cli,
        [
            str(tmp_path),
            "-O",
            "plugins.parallel.n_workers=2",
            "--parallel-backend",
            "threads",
        ],
    )
    assert result.exit_code == ExitCode.OK, result.output
    assert "Starting 2 workers." in result.output


def test_cli_dedicated_options_beat_canonical_overrides(tmp_path, runner):
    (tmp_path / "task_x.py").write_text("def task_x(): pass\n")

    result = runner.invoke(
        cli,
        [
            str(tmp_path),
            "-n",
            "1",
            "--parallel-backend",
            "threads",
            "-O",
            "plugins.parallel.n_workers=2",
        ],
    )
    assert result.exit_code == ExitCode.OK, result.output
    assert "Starting 1 workers." in result.output
    assert "Starting 2 workers." not in result.output


def test_describe_parallel_plugin_options(runner):
    result = runner.invoke(
        cli,
        ["config", "describe", "--plugin", "parallel", "--format", "json"],
    )
    assert result.exit_code == ExitCode.OK, result.output
    options = {option["key"]: option for option in json.loads(result.output)["options"]}
    assert set(options) == {
        "plugins.parallel.n_workers",
        "plugins.parallel.parallel_backend",
    }
    n_workers = options["plugins.parallel.n_workers"]
    assert n_workers["default"] is None
    assert n_workers["commands"] == ["build"]
    assert n_workers["cli_option"] == "n_workers"
    assert n_workers["aliases"] == ["n_workers"]
    assert n_workers["plugin"] == "parallel"
    backend = options["plugins.parallel.parallel_backend"]
    assert backend["default"] is None
    assert backend["commands"] == ["build"]
    assert backend["cli_option"] == "parallel_backend"
    assert backend["aliases"] == ["parallel_backend"]
    assert backend["plugin"] == "parallel"


def test_config_migrate_moves_parallel_options_into_plugin_table(tmp_path, runner):
    path = tmp_path / "pyproject.toml"
    path.write_text(
        textwrap.dedent(
            """
            [tool.pytask.ini_options]
            n_workers = 2
            parallel_backend = "threads"
            """
        ),
        encoding="utf-8",
    )

    result = runner.invoke(cli, ["config", "migrate", "-c", str(path)])
    assert result.exit_code == ExitCode.OK, result.output

    data = tomllib.loads(path.read_text(encoding="utf-8"))
    pytask = data["tool"]["pytask"]
    assert "ini_options" not in pytask
    assert "n_workers" not in pytask
    assert "parallel_backend" not in pytask
    assert pytask["plugins"]["parallel"] == {
        "n_workers": 2,
        "parallel_backend": "threads",
    }

    build_result = runner.invoke(cli, [str(tmp_path), "-c", str(path)])
    assert build_result.exit_code == ExitCode.OK, build_result.output
    assert "Starting 2 workers." in build_result.output

    second = runner.invoke(cli, ["config", "migrate", "-c", str(path)])
    assert second.exit_code == ExitCode.OK, second.output
    assert "Nothing to migrate." in second.output


def test_parallel_state_and_config_accessors(tmp_path):
    tmp_path.joinpath("pyproject.toml").write_text(
        textwrap.dedent(
            """
            [tool.pytask.plugins.parallel]
            n_workers = 2
            parallel_backend = "threads"
            """
        )
    )
    session = build(paths=tmp_path)
    assert session.exit_code == ExitCode.OK

    state = session.config.get_plugin_state("parallel")
    assert state.n_workers == 2
    assert state.parallel_backend == ParallelBackend.THREADS
    assert state.experimental is False

    view = session.config.for_plugin("parallel")
    assert view.get_state() is state
    assert view.get_value("n_workers") == 2
    assert view.get_value("parallel_backend") == ParallelBackend.THREADS
    assert view.get_origin("n_workers").layer == "file"
