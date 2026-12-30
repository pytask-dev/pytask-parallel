from __future__ import annotations

import json
import os
import pickle
import textwrap
import tomllib
import warnings
from dataclasses import FrozenInstanceError

import cloudpickle
import pytest
from pytask import EXECUTOR_REGISTRY
from pytask import ExitCode
from pytask import PytaskWarning
from pytask import build
from pytask import cli
from pytask import is_experimental_execution

from pytask_parallel import ParallelBackend
from pytask_parallel.backends import registry
from pytask_parallel.config import BACKEND_KEY
from pytask_parallel.config import N_WORKERS_KEY
from pytask_parallel.config import PARALLEL_STATE
from pytask_parallel.config import ParallelState
from tests.conftest import skip_if_deadlock


def _auto_worker_count() -> int:
    return max((os.cpu_count() or 1) - 1, 1)


@pytest.mark.parametrize(
    ("pdb", "n_workers", "expected"),
    [
        (False, 1, 1),
        (True, 1, 1),
        (True, 2, 2),
        (False, 2, 2),
        (False, "auto", _auto_worker_count()),
    ],
)
def test_interplay_between_debugging_and_parallel(
    tmp_path, pdb, n_workers, expected, pytestconfig
):
    with pytest.warns(PytaskWarning, match="plugins.parallel.n_workers"):
        session = build(paths=tmp_path, pdb=pdb, n_workers=n_workers)
    assert session.config["plugins.parallel.n_workers"] == n_workers
    assert session.config["n_workers"] == n_workers
    state = session.config.stash[PARALLEL_STATE]
    assert state.n_workers == expected
    assert state.experimental is pytestconfig.getoption("--experimental-execution")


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
def test_reading_values_from_legacy_flat_config_file(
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
    with pytest.warns(PytaskWarning) as records:
        session = build(paths=tmp_path)

    messages = [str(record.message) for record in records]
    canonical_key = (
        "plugins.parallel.n_workers"
        if configuration_option == "n_workers"
        else "plugins.parallel.backend"
    )
    assert any(canonical_key in message for message in messages)
    assert session.exit_code == exit_code
    enabled = pytestconfig.getoption("--experimental-execution")
    if exit_code == ExitCode.OK:
        assert is_experimental_execution(session.config) is enabled
    if configuration_option == "n_workers":
        assert session.config["plugins.parallel.n_workers"] == config_value
        if value == "auto":
            assert (
                session.config.stash[PARALLEL_STATE].n_workers == _auto_worker_count()
            )
        elif value != "unknown_backend":
            assert session.config.stash[PARALLEL_STATE].n_workers == value
    elif value != "unknown_backend":
        expected = ParallelBackend(config_value)
        assert session.config["plugins.parallel.backend"] == expected.value
        state = session.config.stash[PARALLEL_STATE]
        if value == ParallelBackend.CUSTOM and session.exit_code == ExitCode.FAILED:
            assert state.parallel_backend in (expected, config_value)
        elif enabled:
            assert state.parallel_backend == config_value
        else:
            assert state.parallel_backend == expected


@pytest.mark.parametrize(
    ("configuration_option", "value"),
    [
        ("n_workers", "auto"),
        ("n_workers", 1),
        ("n_workers", 2),
        ("backend", "threads"),
        ("backend", "processes"),
    ],
)
def test_reading_values_from_canonical_config_file(
    tmp_path, configuration_option, value, pytestconfig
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
    state = session.config.stash[PARALLEL_STATE]
    assert session.exit_code == ExitCode.OK
    assert state.experimental is enabled
    assert state.backend == state.parallel_backend
    assert state.delay == 0.1
    if configuration_option == "n_workers":
        assert session.config["plugins.parallel.n_workers"] == value
        assert session.config["n_workers"] == value
        expected_workers = _auto_worker_count() if value == "auto" else value
        assert state.n_workers == expected_workers
        if expected_workers > 1:
            expected_backend = "loky" if enabled else ParallelBackend.LOKY
        else:
            expected_backend = "none" if enabled else ParallelBackend.NONE
        assert state.parallel_backend == expected_backend
    else:
        expected_backend = ParallelBackend(value)
        assert session.config["plugins.parallel.backend"] == expected_backend.value
        assert session.config["parallel_backend"] == expected_backend.value
        assert state.parallel_backend == (value if enabled else expected_backend)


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
    assert session.config["plugins.parallel.n_workers"] == 2
    assert session.config["n_workers"] == 2
    assert session.config["plugins.parallel.backend"] == ParallelBackend.THREADS.value
    assert session.config["parallel_backend"] == ParallelBackend.THREADS.value
    state = session.config.stash[PARALLEL_STATE]
    assert state.n_workers == 2
    assert state.parallel_backend == expected_backend
    messages = [str(record.message) for record in records]
    assert any("plugins.parallel.n_workers" in message for message in messages)
    assert any("plugins.parallel.backend" in message for message in messages)


def test_legacy_programmatic_aliases_warn_deprecation(tmp_path):
    with pytest.warns(PytaskWarning) as records:
        session = build(paths=tmp_path, n_workers=2, parallel_backend="threads")
    assert session.exit_code == ExitCode.OK
    messages = [str(record.message) for record in records]
    assert any("plugins.parallel.n_workers" in message for message in messages)
    assert any("plugins.parallel.backend" in message for message in messages)


@pytest.mark.parametrize(
    "args",
    [
        ["-n", "1"],
        ["--n-workers", "2"],
    ],
)
def test_dedicated_cli_options_do_not_warn(tmp_path, runner, args):
    (tmp_path / "task_x.py").write_text("def task_x(): pass\n")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = runner.invoke(
            cli,
            [
                str(tmp_path),
                *args,
                "--parallel-backend",
                "threads",
                "--strict-config",
            ],
        )
    assert result.exit_code == ExitCode.OK, result.output
    assert "Deprecated" not in result.output
    assert not any("deprecated" in str(w.message).lower() for w in caught)
    expected = args[-1]
    assert f"Starting {expected} workers." in result.output


@pytest.mark.parametrize(
    ("key", "raw", "expected"),
    [
        ("n_workers", "2", 2),
        ("n_workers", "auto", "auto"),
        ("backend", '"threads"', "threads"),
    ],
)
def test_override_conversion(runner, key, raw, expected):
    option = f"plugins.parallel.{key}"
    result = runner.invoke(
        cli,
        [
            "config",
            "show",
            option,
            "-O",
            f"{option}={raw}",
            "--format",
            "json",
        ],
    )
    assert result.exit_code == ExitCode.OK, result.output
    [entry] = json.loads(result.output)["values"]
    assert entry["key"] == option
    assert entry["value"] == expected
    assert entry["origin"].startswith("override:")


def test_build_with_worker_override(tmp_path, runner):
    (tmp_path / "task_x.py").write_text("def task_x(): pass\n")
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


@pytest.mark.parametrize("route", ["cli", "override", "config", "api"])
def test_auto_n_workers_accepted_across_entry_points(
    tmp_path, runner, monkeypatch, route
):
    monkeypatch.setattr("os.cpu_count", lambda: 5)
    (tmp_path / "task_x.py").write_text("def task_x(): pass\n")
    if route == "config":
        (tmp_path / "pyproject.toml").write_text(
            textwrap.dedent(
                """
                [tool.pytask.plugins.parallel]
                n_workers = "auto"
                """
            )
        )
    if route in {"cli", "override"}:
        args = [str(tmp_path)]
        if route == "cli":
            args.extend(["-n", "auto"])
        else:
            args.extend(["-O", "plugins.parallel.n_workers=auto"])
        result = runner.invoke(cli, args)
        assert result.exit_code == ExitCode.OK, result.output
        assert "Starting 4 workers." in result.output
        return
    if route == "api":
        session = build(paths=tmp_path, **{"plugins.parallel.n_workers": "auto"})
    else:
        session = build(paths=tmp_path)
    assert session.exit_code == ExitCode.OK
    assert session.config["plugins.parallel.n_workers"] == "auto"
    assert session.config["n_workers"] == "auto"
    assert session.config.stash[PARALLEL_STATE].n_workers == 4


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
            "-O",
            'plugins.parallel.backend="processes"',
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
    assert set(options) == {N_WORKERS_KEY.key, BACKEND_KEY.key}
    for key, name, help_text in [
        (N_WORKERS_KEY.key, "n_workers", "Worker count or auto"),
        (BACKEND_KEY.key, "parallel_backend", "Parallel backend"),
    ]:
        option = options[key]
        assert option["default"] is None
        assert option["commands"] == ["build"]
        assert option["cli_option"] == name
        assert option["aliases"] == [name]
        assert help_text in option["help"]


@pytest.mark.parametrize("table", ["tool.pytask", "tool.pytask.ini_options"])
def test_config_migrate_moves_parallel_options_into_plugin_table(
    tmp_path, runner, table
):
    path = tmp_path / "pyproject.toml"
    path.write_text(f'[{table}]\nn_workers = 2\nparallel_backend = "threads"\n')

    result = runner.invoke(cli, ["config", "migrate", "-c", str(path)])
    assert result.exit_code == ExitCode.OK, result.output

    data = tomllib.loads(path.read_text(encoding="utf-8"))
    pytask = data["tool"]["pytask"]
    assert "ini_options" not in pytask
    assert "n_workers" not in pytask
    assert "parallel_backend" not in pytask
    assert pytask["plugins"]["parallel"] == {
        "n_workers": 2,
        "backend": "threads",
    }

    build_result = runner.invoke(cli, [str(tmp_path), "-c", str(path)])
    assert build_result.exit_code == ExitCode.OK, build_result.output
    assert "Starting 2 workers." in build_result.output
    assert "Deprecated" not in build_result.output

    second = runner.invoke(cli, ["config", "migrate", "-c", str(path)])
    assert second.exit_code == ExitCode.OK, second.output
    assert "Nothing to migrate." in second.output


def test_parallel_state_and_config_accessors(tmp_path, pytestconfig):
    tmp_path.joinpath("pyproject.toml").write_text(
        textwrap.dedent(
            """
            [tool.pytask.plugins.parallel]
            n_workers = 2
            backend = "threads"
            """
        )
    )
    session = build(paths=tmp_path)
    assert session.exit_code == ExitCode.OK

    state = session.config.stash[PARALLEL_STATE]
    assert state.n_workers == 2
    expected = (
        "threads"
        if pytestconfig.getoption("--experimental-execution")
        else ParallelBackend.THREADS
    )
    assert state.parallel_backend == state.backend == expected
    assert state.delay == 0.1
    assert state.experimental is pytestconfig.getoption("--experimental-execution")

    view = session.config.settings
    assert session.config.stash[PARALLEL_STATE] is state
    assert view[N_WORKERS_KEY] == 2
    assert view[BACKEND_KEY] == "threads"
    workers_origin = view.get_origin(N_WORKERS_KEY)
    assert workers_origin is not None
    assert workers_origin.layer == "file"
    backend_origin = view.get_origin(BACKEND_KEY)
    assert backend_origin is not None
    assert backend_origin.layer == "file"
    assert session.config["plugins.parallel.n_workers"] == 2
    assert session.config["n_workers"] == 2
    assert session.config["plugins.parallel.backend"] == ParallelBackend.THREADS.value
    assert session.config["parallel_backend"] == ParallelBackend.THREADS.value


@pytest.mark.parametrize("experimental", [False, True])
def test_configured_auto_preserved_while_state_has_effective_count(
    tmp_path, monkeypatch, experimental
):
    monkeypatch.setattr("os.cpu_count", lambda: 5)
    text = textwrap.dedent(
        """
        [tool.pytask.plugins.parallel]
        n_workers = "auto"
        """
    )
    tmp_path.joinpath("pyproject.toml").write_text(text)

    with warnings.catch_warnings():
        warnings.simplefilter("error", PytaskWarning)
        session = build(paths=tmp_path, experimental={"execution-engine": experimental})

    assert session.exit_code == ExitCode.OK
    view = session.config.settings
    assert view[N_WORKERS_KEY] == "auto"
    origin = view.get_origin(N_WORKERS_KEY)
    assert origin is not None
    assert origin.layer == "file"
    assert session.config["plugins.parallel.n_workers"] == "auto"
    assert session.config["n_workers"] == "auto"
    state = session.config.stash[PARALLEL_STATE]
    assert state.n_workers == 4
    assert state.experimental is experimental
    assert state.parallel_backend == ("loky" if experimental else ParallelBackend.LOKY)


@pytest.mark.parametrize(
    ("options", "expected_workers", "expected_backend", "expected_experimental"),
    [
        ({}, 1, ParallelBackend.NONE, False),
        ({"n_workers": 2}, 2, ParallelBackend.LOKY, False),
        ({"backend": "threads"}, 1, ParallelBackend.THREADS, False),
        (
            {"experimental": {"execution-engine": True}},
            1,
            "none",
            True,
        ),
        (
            {
                "experimental": {"execution-engine": True},
                "n_workers": 2,
                "backend": "threads",
            },
            2,
            "threads",
            True,
        ),
        (
            {
                "experimental": {"execution-engine": True},
                "n_workers": 2,
                "backend": "asyncio",
            },
            2,
            "asyncio",
            True,
        ),
        (
            {
                "experimental": {"execution-engine": True},
                "backend": "asyncio",
            },
            100,
            "asyncio",
            True,
        ),
        (
            {
                "experimental": {"execution-engine": True},
                "n_workers": 1,
                "backend": "none",
            },
            1,
            "none",
            True,
        ),
        (
            {
                "experimental": {"execution-engine": True},
                "n_workers": 2,
                "backend": "none",
            },
            2,
            "loky",
            True,
        ),
    ],
)
def test_parallel_state_effective_settings(
    tmp_path,
    options,
    expected_workers,
    expected_backend,
    expected_experimental,
):
    canonical = {
        f"plugins.parallel.{key}": value
        for key, value in options.items()
        if key in {"n_workers", "backend"}
    }
    canonical["experimental"] = options.get("experimental", {"execution-engine": False})
    session = build(paths=tmp_path, **canonical)
    assert session.exit_code == ExitCode.OK
    state = session.config.stash[PARALLEL_STATE]
    assert state.n_workers == expected_workers
    assert state.parallel_backend == expected_backend
    assert state.backend == expected_backend
    assert state.experimental is expected_experimental


@pytest.mark.parametrize(
    "overrides",
    [
        [
            "-O",
            "plugins.parallel.n_workers=2",
            "-O",
            "plugins.parallel.backend=custom",
        ],
        [
            "-O",
            "experimental.execution-engine=true",
            "-O",
            "plugins.parallel.backend=asyncio",
            "-O",
            "plugins.parallel.n_workers=2",
        ],
    ],
)
def test_config_validate_valid_parallel_settings_without_backend_init(
    runner, monkeypatch, overrides
):
    def forbidden(*_args, **_kwargs):
        msg = "Backend initialization must not run during validation."
        raise AssertionError(msg)

    monkeypatch.setattr(type(registry), "get_parallel_backend", forbidden)
    monkeypatch.setattr(type(registry), "reset", forbidden)
    monkeypatch.setattr("pytask_parallel.adapters.register_executors", forbidden)

    result = runner.invoke(cli, ["config", "validate", "--no-config", *overrides])
    assert result.exit_code == ExitCode.OK, result.output
    assert "OK: no configuration file found" in result.output


def test_config_validate_named_executors_without_runtime_registration(
    tmp_path, runner, monkeypatch
):
    def forbidden(*_args, **_kwargs):
        msg = "Backend registration must not run during validation."
        raise AssertionError(msg)

    monkeypatch.setattr(type(registry), "get_parallel_backend", forbidden)
    monkeypatch.setattr(type(registry), "reset", forbidden)
    monkeypatch.setattr("pytask_parallel.adapters.register_executors", forbidden)
    monkeypatch.setattr("pytask_parallel.transports.configure_transports", forbidden)
    path = tmp_path / "pyproject.toml"
    path.write_text(
        textwrap.dedent(
            """
            [tool.pytask.experimental]
            execution-engine = true
            [tool.pytask.executors.compute]
            type = "dask"
            address = "tcp://scheduler:8786"
            """
        ),
        encoding="utf-8",
    )

    result = runner.invoke(cli, ["config", "validate", "-c", str(path)])
    assert result.exit_code == ExitCode.OK, result.output


def test_config_validate_rejects_unknown_nonexperimental_backend(runner):
    result = runner.invoke(
        cli,
        [
            "config",
            "validate",
            "--no-config",
            "-O",
            "plugins.parallel.backend=unknown_backend",
        ],
    )
    assert result.exit_code == ExitCode.CONFIGURATION_FAILED
    assert "Invalid value for 'plugins.parallel.backend'" in result.output


@pytest.mark.parametrize(
    ("config", "overrides", "match"),
    [
        (
            """
            [tool.pytask.experimental]
            execution-engine = true
            [tool.pytask.executors.compute]
            type = "threads"
            """,
            ["-O", "plugins.parallel.n_workers=2"],
            "Named executors cannot be combined",
        ),
        (
            """
            [tool.pytask.experimental]
            execution-engine = true
            [tool.pytask.executors.compute]
            type = "threads"
            """,
            ["-O", 'plugins.parallel.backend="threads"'],
            "Named executors cannot be combined",
        ),
        (
            """
            [tool.pytask.experimental]
            execution-engine = true
            [tool.pytask.executors.compute]
            type = "dask"
            address = "tcp://scheduler:8786"
            n_workers = 2
            """,
            [],
            "Remove n_workers",
        ),
        (
            """
            [tool.pytask.experimental]
            execution-engine = true
            [tool.pytask.executors.downloads]
            type = "asyncio"
            n_workers = 0
            """,
            [],
            "Expected a positive worker count",
        ),
        (
            """
            [tool.pytask.experimental]
            execution-engine = true
            [tool.pytask.executors.compute]
            type = "threads"
            """,
            ["-O", "pdb=true"],
            "Use standalone sequential execution",
        ),
        (
            """
            [tool.pytask.experimental]
            execution-engine = true
            """,
            [
                "-O",
                "pdb=true",
                "-O",
                'plugins.parallel.backend="asyncio"',
            ],
            "Use standalone sequential execution",
        ),
    ],
)
def test_config_validate_catches_invalid_parallel_combinations(
    tmp_path, runner, config, overrides, match
):
    path = tmp_path / "pyproject.toml"
    path.write_text(textwrap.dedent(config), encoding="utf-8")
    result = runner.invoke(cli, ["config", "validate", "-c", str(path), *overrides])
    assert result.exit_code == ExitCode.CONFIGURATION_FAILED, result.output
    assert match in result.output


@pytest.mark.parametrize(
    "state",
    [
        ParallelState(
            n_workers=2,
            parallel_backend=ParallelBackend.THREADS,
        ),
        ParallelState(
            n_workers=100,
            parallel_backend="asyncio",
            experimental=True,
        ),
    ],
)
def test_parallel_state_is_frozen_and_pickleable(state):
    with pytest.raises(FrozenInstanceError):
        state.n_workers = 3
    for serializer in (pickle, cloudpickle):
        restored = serializer.loads(serializer.dumps(state))
        assert restored == state
        assert restored.backend == state.parallel_backend


def test_executor_normalization_keeps_original_settings(tmp_path):
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={"cpu": {"type": "threads", "n_workers": "auto"}},
        default_executor="cpu",
    )
    assert session.exit_code == ExitCode.OK
    config = session.config
    assert config.settings["executors"]["cpu"]["n_workers"] == "auto"
    assert (
        config.stash[EXECUTOR_REGISTRY].instances["cpu"]["n_workers"]
        == _auto_worker_count()
    )
