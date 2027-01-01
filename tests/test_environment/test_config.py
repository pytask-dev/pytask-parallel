from __future__ import annotations

import glob
import os
from types import SimpleNamespace
from typing import TYPE_CHECKING
from typing import cast

import pytest
from pytask import ExitCode
from pytask import Session
from pytask import build

from pytask_parallel.adapters import pytask_execute_task_process_report
from pytask_parallel.environments.config import configure_environments
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import resolve_runtime
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import WorkspaceSpec

if TYPE_CHECKING:
    from pathlib import Path

    from pytask import ExecutionReport

UV_MANIFEST = """\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"

[dependency-groups]
test = ["pytest"]
"""

UV_LOCK = """\
version = 1

[[package]]
name = "demo"
version = "0.1.0"
source = { virtual = "." }
"""

PIXI_MANIFEST = """\
[workspace]
channels = ["conda-forge"]
platforms = ["win-64", "linux-64"]

[dependencies]
python = "3.12.*"
"""


def write_uv(root: Path) -> None:
    (root / "pyproject.toml").write_text(UV_MANIFEST, encoding="utf-8")
    (root / "uv.lock").write_text(UV_LOCK, encoding="utf-8")


def write_pixi(root: Path) -> None:
    (root / "pixi.toml").write_text(PIXI_MANIFEST, encoding="utf-8")
    (root / "pixi.lock").write_text("version = 7\n", encoding="utf-8")


def config_for(root: Path, **extra):
    config = {
        "root": root,
        "_named_executors": {
            "batch": {"type": "custom", "scratch": str(root / "jobs")}
        },
        **extra,
    }
    register_environment_support(
        config, "custom", default="auto", work_dir_option="scratch"
    )
    register_environment_support(config, "external", default=None)
    return config


def test_registered_executor_auto_detects_uv(tmp_path):
    write_uv(tmp_path)
    config = config_for(tmp_path)
    configure_environments(config)

    assert config["_environments"]["auto"].provider == "uv"
    assert config["_named_executors"]["batch"]["environment"] == "auto"
    assert config["_workspace_spec"].root == tmp_path.resolve()


def test_configure_environments_ignores_project_store_paths(tmp_path):
    write_uv(tmp_path)
    config = config_for(tmp_path)
    config["ignore"] = ["existing-pattern"]
    configure_environments(config)

    assert config["ignore"][0] == "existing-pattern"
    store_pattern = glob.escape(str((tmp_path / ".pytask").resolve()))
    assert store_pattern in config["ignore"]
    assert f"{store_pattern}/**" in config["ignore"]

    config = config_for(
        tmp_path, environments={"custom": {"type": "uv", "store": ".envstore"}}
    )
    config["ignore"] = ("existing-pattern",)
    configure_environments(config)
    assert glob.escape(str((tmp_path / ".envstore").resolve())) in config["ignore"]

    outside = tmp_path.parent / "external-store"
    config = config_for(
        tmp_path, environments={"custom": {"type": "uv", "store": str(outside)}}
    )
    config["ignore"] = []
    configure_environments(config)
    assert glob.escape(str((tmp_path / ".envstore").resolve())) not in config["ignore"]
    assert glob.escape(str(outside.resolve())) not in config["ignore"]


def test_all_in_project_stores_are_ignored_by_collection(tmp_path):
    write_uv(tmp_path)
    (tmp_path / "store-a").mkdir()
    (tmp_path / "store-b").mkdir()
    config = config_for(
        tmp_path,
        environments={
            "first": {"type": "uv", "store": "store-a"},
            "second": {"type": "uv", "store": "store-b"},
        },
    )
    configure_environments(config)

    ignore = config["ignore"]
    for pattern in (
        "store-a",
        "store-a/**",
        "store-b",
        "store-b/**",
        ".pytask",
        ".pixi",
    ):
        assert pattern in ignore
        assert ignore.count(pattern) == 1


def test_internal_store_contents_are_not_collected(tmp_path):
    write_uv(tmp_path)
    (tmp_path / "pyproject.toml").write_text(
        UV_MANIFEST
        + """
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.project]
type = "uv"
store = "store[1]"
""",
        encoding="utf-8",
    )
    store = tmp_path / "store[1]"
    store.mkdir()
    (store / "task_internal.py").write_text("this is not valid python (\n")
    envs = tmp_path / ".pytask" / "envs" / "project"
    envs.mkdir(parents=True)
    (envs / "task_env.py").write_text("this is not valid python (\n")
    pixi_envs = tmp_path / ".pixi" / "envs" / "default"
    pixi_envs.mkdir(parents=True)
    (pixi_envs / "task_pixi.py").write_text("this is not valid python (\n")
    (tmp_path / "task_real.py").write_text(
        "from pytask import task\n\n\n@task\ndef task_real():\n    pass\n",
        encoding="utf-8",
    )
    session = build(paths=tmp_path, dry_run=True)
    assert session.exit_code == ExitCode.OK


@pytest.mark.skipif(os.name == "nt", reason="requires symlink privileges")
def test_symlinked_store_path_inside_project_is_rejected(tmp_path):
    write_uv(tmp_path)
    target = tmp_path / ".pytask" / "store"
    target.mkdir(parents=True)
    (tmp_path / "envstore").symlink_to(target, target_is_directory=True)
    config = config_for(
        tmp_path, environments={"custom": {"type": "uv", "store": "envstore"}}
    )
    with pytest.raises(ValueError, match="must not contain symlinks"):
        configure_environments(config)
    (tmp_path / "other").mkdir()
    config = config_for(
        tmp_path,
        environments={"custom": {"type": "uv", "store": "envstore/../other"}},
    )
    with pytest.raises(ValueError, match="must not contain symlinks"):
        configure_environments(config)


def test_linked_project_root_alias_rejects_linked_store(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    write_uv(project)
    outside = tmp_path / "outside"
    outside.mkdir()
    alias = tmp_path / "alias"
    try:
        if os.name == "nt":
            import _winapi  # noqa: PLC0415

            _winapi.CreateJunction(str(outside), str(project / "envstore"))
            _winapi.CreateJunction(str(project), str(alias))
        else:
            (project / "envstore").symlink_to(outside, target_is_directory=True)
            alias.symlink_to(project, target_is_directory=True)
    except (ImportError, OSError):
        pytest.skip("directory links are unavailable")
    config = config_for(
        alias,
        environments={"custom": {"type": "uv", "store": "envstore"}},
    )
    with pytest.raises(ValueError, match="must not contain symlinks"):
        configure_environments(config)


def test_registered_executor_auto_detects_pixi_and_skips_work_dir(tmp_path):
    write_pixi(tmp_path)
    config = config_for(tmp_path)
    configure_environments(config)

    assert config["_environments"]["auto"].provider == "pixi"
    assert config["_named_executors"]["batch"]["environment"] == "auto"
    assert "jobs" in config["ignore"]
    assert "jobs/**" in config["ignore"]


def test_config_file_parses_image_environment(tmp_path):
    (tmp_path / "base.sif").write_bytes(b"image")
    (tmp_path / "pyproject.toml").write_text(
        """\
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.container]
type = "image"
image = { uri = "base.sif", runtime = "apptainer" }

""",
        encoding="utf-8",
    )
    session = build(paths=tmp_path)
    assert session.exit_code == ExitCode.OK
    spec = session.config["_environments"]["container"]
    assert spec.provider == "image"
    assert spec.image_uri == str((tmp_path / "base.sif").resolve())


def test_registered_executor_falls_back_to_existing_without_lockfile(tmp_path):
    config = config_for(tmp_path)
    configure_environments(config)

    assert "environment" not in config["_named_executors"]["batch"]
    assert config["_environments"]["existing"].provider == "existing"


def test_both_lockfiles_are_rejected(tmp_path):
    write_uv(tmp_path)
    write_pixi(tmp_path)
    config = config_for(tmp_path)
    with pytest.raises(ProvisioningError, match=r"both uv\.lock and pixi\.lock") as exc:
        configure_environments(config)
    assert exc.value.code == "PYTASK-ENV-101"


def test_explicit_named_environment_and_selection(tmp_path):
    write_uv(tmp_path)
    config = config_for(
        tmp_path,
        environments={"test": {"type": "uv", "groups": ["test"]}},
    )
    config["_named_executors"]["batch"]["environment"] = "test"
    configure_environments(config)

    spec = config["_environments"]["test"]
    assert spec.provider == "uv"
    assert spec.selection == Selection(groups=("test",))
    assert config["_workspace_spec"] == WorkspaceSpec(root=tmp_path.resolve())
    assert "jobs" in config["ignore"]
    assert "jobs/**" in config["ignore"]


def test_removed_config_options_are_rejected(tmp_path):
    write_uv(tmp_path)
    for raw in (
        {"type": "uv", "prepare": "coordinator"},
        {"type": "uv", "target": "auto"},
        {"type": "uv", "harness": "none"},
        {"type": "uv", "lock_drift": "warn"},
        {"type": "uv", "only_groups": ["test"]},
    ):
        config = config_for(tmp_path, environments={"test": raw})
        with pytest.raises(ValueError, match="Unknown fields"):
            configure_environments(config)

    config = config_for(tmp_path, environments={"test": {"type": "existing"}})
    with pytest.raises(ValueError, match="cannot have type 'existing'"):
        configure_environments(config)

    config = config_for(tmp_path)
    config["_named_executors"]["batch"]["environment"] = "none"
    with pytest.raises(ValueError, match="instead of 'none'"):
        configure_environments(config)


def test_unknown_environment_reference(tmp_path):
    write_uv(tmp_path)
    config = config_for(tmp_path)
    config["_named_executors"]["batch"]["environment"] = "missing"
    with pytest.raises(ValueError, match="Unknown environment 'missing'"):
        configure_environments(config)


def test_reserved_environment_name(tmp_path):
    config = config_for(tmp_path, environments={"existing": {"type": "existing"}})
    with pytest.raises(ValueError, match="Reserved"):
        configure_environments(config)


def test_external_opts_out_of_auto(tmp_path):
    write_uv(tmp_path)
    config = config_for(
        tmp_path,
        _named_executors={"cluster": {"type": "external", "region": "eu"}},
    )
    configure_environments(config)
    assert "environment" not in config["_named_executors"]["cluster"]


def test_external_rejects_managed_environment(tmp_path):
    write_uv(tmp_path)
    config = config_for(
        tmp_path,
        environments={"test": {"type": "uv"}},
        _named_executors={"cluster": {"type": "external", "environment": "test"}},
    )
    with pytest.raises(ValueError, match="manages its own environment"):
        configure_environments(config)


def test_config_file_environment_tables(tmp_path):
    write_uv(tmp_path)
    (tmp_path / "pyproject.toml").write_text(
        UV_MANIFEST
        + """
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.project]
type = "uv"
groups = ["test"]
store = "store"

""",
        encoding="utf-8",
    )
    session = build(paths=tmp_path)
    assert session.exit_code == ExitCode.OK
    spec = session.config["_environments"]["project"]
    assert spec.provider == "uv"
    assert spec.selection.groups == ("test",)
    assert spec.store == (tmp_path / "store").resolve()
    assert session.config["_workspace_spec"] == WorkspaceSpec(root=tmp_path.resolve())
    assert resolve_runtime(session.config, "project") is not None


def test_workspace_configuration_is_rejected(tmp_path):
    write_uv(tmp_path)
    config = config_for(tmp_path, workspace={"exclude": ["data/**"]})
    with pytest.raises(ValueError, match=r"workspace.*no longer supported"):
        configure_environments(config)


def test_registration_is_per_build_and_validation_is_lazy(tmp_path):
    write_uv(tmp_path)
    raw = {"batch": {"type": "another", "work_dir": "user-data"}}
    config = {"root": tmp_path, "_named_executors": raw}
    register_environment_support(config, "another")
    configure_environments(config)
    assert "auto" not in config["_environments"]
    assert resolve_runtime(config, None) is None
    raw["batch"]["environment"] = "auto"
    config["_named_executors"] = raw
    configure_environments(config)
    handle = resolve_runtime(config, "auto")
    assert handle is not None
    assert handle.environment.provider == "uv"
    assert handle.workspace == WorkspaceSpec(root=tmp_path.resolve())
    assert not handle.environment.store.exists()
    with pytest.raises(ValueError, match="does not support"):
        configure_environments({"root": tmp_path, "_named_executors": raw})


def test_provisioning_failure_stops_build():
    session = Session()
    error = ProvisioningError("PYTASK-ENV-130", "failed", phase="prepare")
    report = SimpleNamespace(task=None, exc_info=(ProvisioningError, error, None))
    pytask_execute_task_process_report(session, cast("ExecutionReport", report))
    assert session.should_stop is True


def test_store_cannot_equal_project_root(tmp_path):
    write_uv(tmp_path)
    for store in (".", str(tmp_path), "sub/.."):
        config = config_for(
            tmp_path,
            environments={"test": {"type": "uv", "store": store}},
        )
        with pytest.raises(ValueError, match="dedicated subdirectory"):
            configure_environments(config)


def test_nested_deployment_policy_selection_and_fallback(tmp_path):
    write_uv(tmp_path)
    config = {
        "root": tmp_path,
        "_named_executors": {
            "nested": {
                "type": "dask",
                "deployment": {"type": "ssh"},
                "work_dir": "nested-scratch",
            },
            "fallback": {
                "type": "dask",
                "deployment": {"type": "local"},
            },
            "malformed": {
                "type": "dask",
                "deployment": "ssh",
            },
        },
    }
    register_environment_support(
        config, "dask", default="existing", work_dir_option="work_dir"
    )
    register_environment_support(
        config, "dask:ssh", default="auto", work_dir_option="work_dir"
    )
    configure_environments(config)
    named = config["_named_executors"]
    assert named["nested"]["environment"] == "auto"
    assert "environment" not in named["fallback"]
    assert "environment" not in named["malformed"]
    workspace = config["_workspace_spec"]
    assert isinstance(workspace, WorkspaceSpec)
    assert "nested-scratch" in config["ignore"]
    assert "nested-scratch/**" in config["ignore"]


def test_work_dir_with_glob_metacharacters_is_excluded(tmp_path):
    write_uv(tmp_path)
    config = {
        "root": tmp_path,
        "_named_executors": {"batch": {"type": "batch", "work_dir": "jobs[1]"}},
    }
    register_environment_support(config, "batch", work_dir_option="work_dir")
    configure_environments(config)
    assert glob.escape("jobs[1]") in config["ignore"]
    assert glob.escape("jobs[1]") + "/**" in config["ignore"]
