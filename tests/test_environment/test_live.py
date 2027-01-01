"""Opt-in live tests against real uv and Pixi installations."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.providers import PixiProvider
from pytask_parallel.environments.providers import UvProvider
from pytask_parallel.environments.types import ResolveContext
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import local_target_platform

if TYPE_CHECKING:
    from pathlib import Path


def _enabled(variable: str, tool: str) -> None:
    if os.environ.get(variable) != "1":
        pytest.skip(f"Set {variable}=1 to run live {tool} tests.")
    if shutil.which(tool) is None:
        pytest.skip(f"{tool!r} is not installed.")


def _run(
    argv: list[str], *, cwd: Path, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        argv,
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=300,
        check=False,
    )


def _run_activation_python(manager: RuntimeManager, spec, project: Path) -> str:
    runtime = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    activation = runtime.activate(base_env=os.environ)
    env = dict(os.environ)
    env.update(activation.environment)
    result = _run(
        [
            *activation.argv_prefix,
            "-c",
            "import helper; print(helper.VALUE)",
        ],
        cwd=runtime.workspace.root,
        env=env,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout.strip()


@pytest.mark.live
def test_uv_real_sync_activation_persistence_and_lock_error(tmp_path: Path) -> None:
    _enabled("PYTASK_LIVE_UV", "uv")
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        """\
[project]
name = "live-uv"
version = "0.1.0"
requires-python = ">=3.11"
""",
        encoding="utf-8",
    )
    (project / "helper.py").write_text("VALUE = 'live-uv'\n", encoding="utf-8")
    lock = _run(["uv", "lock"], cwd=project)
    assert lock.returncode == 0, lock.stdout + lock.stderr

    store = tmp_path / "store"
    context = ResolveContext(
        name="uv",
        root=project,
        selection=Selection(),
        python=sys.executable,
        store=store,
        target=None,
    )
    spec = replace(UvProvider().resolve(context), python=sys.executable)
    manager = RuntimeManager()
    try:
        assert _run_activation_python(manager, spec, project) == "live-uv"
        env_root = project / ".pytask" / "envs" / "uv"
        assert env_root.is_dir()
        assert not (store / "builds").exists()
    finally:
        manager.close()
    assert not (project / ".venv").exists()
    assert env_root.is_dir()

    # A stale lock is reported by uv and leaves the persistent env untouched.
    (project / "pyproject.toml").write_text(
        """\
[project]
name = "live-uv"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = ["example-not-a-real-package>=1"]
""",
        encoding="utf-8",
    )
    second = RuntimeManager()
    with pytest.raises(ProvisioningError) as exc_info:
        second.ensure_runtime(spec, WorkspaceSpec(root=project))
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "lock" in str(exc_info.value).casefold()
    assert env_root.is_dir()
    assert not (store / "builds").exists()
    second.close()


@pytest.mark.live
def test_pixi_real_install_activation_persistence_and_lock_error(
    tmp_path: Path,
) -> None:
    _enabled("PYTASK_LIVE_PIXI", "pixi")
    project = tmp_path / "project"
    project.mkdir()
    platform_name = local_target_platform().conda_subdir or "linux-64"
    manifest = f"""\
[workspace]
name = "live-pixi"
channels = ["conda-forge"]
platforms = [{platform_name!r}]

[dependencies]
python = "3.12.*"
"""
    (project / "pixi.toml").write_text(manifest, encoding="utf-8")
    (project / "helper.py").write_text("VALUE = 'live-pixi'\n", encoding="utf-8")
    lock = _run(
        ["pixi", "lock", "--manifest-path", str(project / "pixi.toml")],
        cwd=project,
        env={**os.environ, "PIXI_NO_PROGRESS": "true"},
    )
    assert lock.returncode == 0, lock.stdout + lock.stderr

    store = tmp_path / "store"
    context = ResolveContext(
        name="pixi",
        root=project,
        selection=Selection(pixi_environment="default"),
        python=None,
        store=store,
        target=None,
    )
    spec = PixiProvider().resolve(context)
    manager = RuntimeManager()
    try:
        runtime = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
        assert _run_activation_python(manager, spec, project) == "live-pixi"
        env_root = project / ".pixi" / "envs" / "default"
        assert env_root.is_dir()
        assert not (store / "builds").exists()

        # A missing native environment fails instead of falling back to a host Python.
        activation = runtime.activate(base_env=os.environ)
        backup = env_root.with_name("default.backup")
        env_root.replace(backup)
        try:
            env = dict(os.environ)
            env.update(activation.environment)
            missing = _run(
                [*activation.argv_prefix, "-c", "import helper; print(helper.VALUE)"],
                cwd=runtime.workspace.root,
                env=env,
            )
            assert missing.returncode != 0
            assert "live-pixi" not in missing.stdout
        finally:
            backup.replace(env_root)
    finally:
        manager.close()
    assert env_root.is_dir()

    (project / "pixi.toml").write_text(
        manifest.replace('python = "3.12.*"', 'python = "3.99.*"'),
        encoding="utf-8",
    )
    second = RuntimeManager()
    with pytest.raises(ProvisioningError) as exc_info:
        second.ensure_runtime(spec, WorkspaceSpec(root=project))
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "lock" in str(exc_info.value).casefold()
    assert env_root.is_dir()
    assert not (store / "builds").exists()
    second.close()
