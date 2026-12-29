# ruff: noqa: ARG001, ARG002, ARG005, PLR0913
from __future__ import annotations

import json
import os
import shutil
import sys
import threading
import time
from pathlib import Path
from typing import Any
from typing import Literal

import pytest

from pytask_parallel.environments import manager as manager_module
from pytask_parallel.environments.activation import build_activation
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.providers import UvProvider
from pytask_parallel.environments.runner import LocalRunner
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import ResolveContext
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import local_target_platform


class FakeProvider:
    def __init__(self, *, fail: bool = False, delay: float = 0.0) -> None:
        self.calls: list[dict[str, Any]] = []
        self.fail = fail
        self.delay = delay

    def key_inputs(self, spec, target):
        return {
            "provider": spec.provider,
            "lock": spec.lock_digest,
            "target": target.to_dict(),
        }

    def validate(self, spec, target, *, project_root, runner, log):
        self.calls.append({"action": "validate"})

    def prepare(
        self,
        spec,
        target,
        *,
        key,
        store,
        project_root,
        source_root=None,
        runner,
        cancel,
        log,
    ):
        self.calls.append({"action": "prepare", "key": key, "root": project_root})
        env_root = store.env_dir(key) / "env"
        env_root.mkdir(parents=True, exist_ok=True)
        if self.delay:
            time.sleep(self.delay)
        if self.fail:
            msg = "PYTASK-ENV-130"
            raise ProvisioningError(msg, "boom", phase="prepare", log_path=log)
        python = env_root / "python"
        python.write_text("", encoding="utf-8")
        log.write_text("prepared", encoding="utf-8")
        return PreparedEnvironment(
            key=key,
            provider="uv",
            root=env_root,
            executable=python,
            launch_prefix=(str(python),),
            path_prefixes=(env_root,),
            environment={"VIRTUAL_ENV": str(env_root)},
            source_roots=(".",),
        )


def make_spec(
    root: Path,
    store: Path,
    *,
    provider: Literal["uv", "existing"] = "uv",
    lock_digest: str | None = "lock-sha",
) -> EnvironmentSpec:
    return EnvironmentSpec(
        name="test",
        provider=provider,
        root=root,
        store=store,
        lock_digest=lock_digest,
        manifest_digest="manifest-sha",
    )


def test_prepare_cache_reuse_and_source_only_change(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    store_root = tmp_path / "store"
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)

    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    workspace = WorkspaceSpec(root=project)
    runtime = manager.ensure_runtime(spec, workspace)

    assert [call["action"] for call in provider.calls] == ["validate", "prepare"]
    assert (store_root / "envs" / runtime.environment.key / "complete").is_file()
    activation = runtime.activate()
    assert activation.argv_prefix == (str(runtime.environment.executable),)
    assert str(runtime.workspace.root) in activation.extra_sys_path

    # A fresh manager checks lock freshness before reusing the environment.
    second = RuntimeManager()
    runtime2 = second.ensure_runtime(spec, workspace)
    assert sum(call["action"] == "prepare" for call in provider.calls) == 1
    assert runtime2.environment.key == runtime.environment.key
    assert runtime2.workspace.digest == runtime.workspace.digest

    # Source-only edit gets a new snapshot but reuses the same environment key.
    (project / "task.py").write_text("VALUE = 2\n", encoding="utf-8")
    third = RuntimeManager()
    runtime3 = third.ensure_runtime(spec, workspace)
    assert sum(call["action"] == "prepare" for call in provider.calls) == 1
    assert runtime3.environment.key == runtime.environment.key
    assert runtime3.workspace.digest != runtime.workspace.digest
    assert (runtime3.workspace.root / "task.py").read_text(
        encoding="utf-8"
    ) == "VALUE = 2\n"


def test_existing_provider_skips_snapshot_and_store(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("", encoding="utf-8")

    def forbidden(name):
        msg = f"provider {name} not needed for existing"
        raise AssertionError(msg)

    monkeypatch.setattr(manager_module, "provider_for", forbidden)
    manager = RuntimeManager()
    spec = make_spec(project, tmp_path / "store", provider="existing", lock_digest=None)
    runtime = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    assert runtime.environment.provider == "existing"
    assert runtime.workspace.digest == ""
    assert runtime.workspace.root == project
    assert runtime.activate().argv_prefix == (sys.executable,)
    assert not (tmp_path / "store").exists()


def test_prepare_failure_cleans_partial_env_and_keeps_log(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("", encoding="utf-8")
    store_root = tmp_path / "store"
    provider = FakeProvider(fail=True)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)

    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    with pytest.raises(ProvisioningError, match="boom"):
        manager.ensure_runtime(spec, WorkspaceSpec(root=project))

    key = manager.environment_key(spec, local_target_platform())
    assert not (store_root / "envs" / key).exists()
    assert (store_root / "logs" / f"{key}.log").exists()


def test_concurrent_prepare_runs_once(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("", encoding="utf-8")
    store_root = tmp_path / "store"
    provider = FakeProvider(delay=0.15)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)

    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    workspace_spec = WorkspaceSpec(root=project)
    results: list[str] = []
    errors: list[BaseException] = []
    barrier = threading.Barrier(2)

    def run() -> None:
        try:
            barrier.wait()
            runtime = manager.ensure_runtime(spec, workspace_spec)
            results.append(runtime.environment.key)
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    threads = [threading.Thread(target=run) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert not errors
    assert len(results) == 2
    assert len(set(results)) == 1
    assert sum(call["action"] == "prepare" for call in provider.calls) == 1


def test_corrupt_metadata_triggers_reprepare(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("", encoding="utf-8")
    store_root = tmp_path / "store"
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)

    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    workspace = WorkspaceSpec(root=project)
    runtime = manager.ensure_runtime(spec, workspace)
    metadata_path = store_root / "envs" / runtime.environment.key / "metadata.json"
    metadata_path.write_text("{}", encoding="utf-8")

    second = RuntimeManager()
    runtime2 = second.ensure_runtime(spec, workspace)
    assert runtime2.environment.key == runtime.environment.key
    assert [call["action"] for call in provider.calls] == [
        "validate",
        "prepare",
        "validate",
        "prepare",
    ]


def test_failure_is_cached_per_manager(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("", encoding="utf-8")
    store_root = tmp_path / "store"
    provider = FakeProvider(fail=True)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)

    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    workspace = WorkspaceSpec(root=project)
    for _ in range(2):
        with pytest.raises(ProvisioningError, match="boom"):
            manager.ensure_runtime(spec, workspace)
    assert sum(call["action"] == "prepare" for call in provider.calls) == 1


def test_store_inside_workspace_is_excluded_from_snapshot(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("", encoding="utf-8")
    store_root = tmp_path / "project" / "store"
    store_root.mkdir()
    (store_root / "sentinel.txt").write_text("do not snapshot", encoding="utf-8")
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)

    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    runtime = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    manifest = json.loads(
        (runtime.workspace.manifest_path or Path()).read_text(encoding="utf-8")
    )
    paths = [entry["path"] for entry in manifest["entries"]]
    assert all(not path.startswith("store") for path in paths)
    assert not (runtime.workspace.root / "store").exists()


def test_activation_merges_provider_pythonpath_and_preserves_workdir(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("", encoding="utf-8")

    prepared_env = PreparedEnvironment(
        key="k",
        provider="pixi",
        root=tmp_path / "env",
        path_prefixes=(tmp_path / "env" / "bin",),
        environment={"PYTHONPATH": "/provider"},
    )
    prepared_workspace = PreparedWorkspace(
        digest="d",
        root=project,
        source_map={str(project): str(project / "snapshot")},
    )
    activation = build_activation(
        prepared_env,
        prepared_workspace,
        base_env={"PATH": "", "PYTHONPATH": "/base"},
        fallback_python=sys.executable,
    )
    assert activation.working_directory == project
    assert activation.environment["PYTHONPATH"].split(os.pathsep) == [
        str(project),
        "/provider",
        "/base",
    ]
    assert activation.environment["PATH"].endswith(os.defpath)


def test_missing_interpreter_is_reported(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("", encoding="utf-8")
    store_root = tmp_path / "store"
    provider = FakeProvider()

    def missing(
        spec, target, *, key, store, project_root, runner, cancel, log, **kwargs
    ):
        provider.calls.append({"action": "prepare"})
        return PreparedEnvironment(
            key=key,
            provider="uv",
            root=store.env_dir(key),
            executable=tmp_path / "missing-python",
            launch_prefix=(str(tmp_path / "missing-python"),),
        )

    provider.prepare = missing  # type: ignore[method-assign]
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    with pytest.raises(ProvisioningError) as exc:
        manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    assert exc.value.code == "PYTASK-ENV-140"
    key = manager.environment_key(spec, local_target_platform())
    assert not (store_root / "envs" / key).exists()


def test_image_reuse_binds_current_snapshot(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    image = tmp_path / "runtime.sif"
    image.write_bytes(b"image")
    spec = EnvironmentSpec(
        "test", "image", project, store=tmp_path / "store", image_uri=str(image)
    )
    workspace = WorkspaceSpec(root=project)
    first = RuntimeManager().ensure_runtime(spec, workspace)
    (project / "task.py").write_text("value = 2", encoding="utf-8")
    second = RuntimeManager().ensure_runtime(spec, workspace)
    assert first.environment.key == second.environment.key
    old, new = first.workspace.root, second.workspace.root
    assert old != new
    command = second.activate().argv_prefix
    assert f"{new}:{new}" in command
    assert f"{old}:{old}" not in command
    assert f"{project}:{project}" in command


@pytest.mark.skipif(not shutil.which("uv"), reason="requires uv")
def test_uv_interpreter_and_member_drift_on_cache_hit(tmp_path, monkeypatch):
    monkeypatch.setenv("UV_OFFLINE", "1")
    monkeypatch.delenv("UV_PROJECT_ENVIRONMENT", raising=False)
    project = tmp_path / "project"
    member = project / "member"
    member.mkdir(parents=True)
    (project / "pyproject.toml").write_text(
        '[tool.uv.workspace]\nmembers = ["member"]\n', encoding="utf-8"
    )
    manifest = member / "pyproject.toml"
    content = (
        '[project]\nname = "member"\nversion = "1.0"\nrequires-python = ">=3.11"\n'
    )
    manifest.write_text(content, encoding="utf-8")
    result = LocalRunner().run(["uv", "lock", "--python", sys.executable], cwd=project)
    assert result.returncode == 0, result.output
    context = ResolveContext(
        "test", project, Selection(), sys.executable, tmp_path / "store", "error", None
    )
    provider = UvProvider()
    workspace = WorkspaceSpec(root=project)
    spec = provider.resolve(context)
    first = RuntimeManager().ensure_runtime(spec, workspace)
    python = first.environment.executable
    assert python is not None
    assert python.is_file()
    if os.name == "posix":
        assert python.is_symlink()
        assert not python.resolve().is_relative_to(first.environment.root)
    assert (
        RuntimeManager().ensure_runtime(spec, workspace).environment.key
        == first.environment.key
    )
    manifest.write_text(
        content + 'dependencies = ["missing-dependency"]\n', encoding="utf-8"
    )
    with pytest.raises(ProvisioningError) as error:
        RuntimeManager().ensure_runtime(provider.resolve(context), workspace)
    assert error.value.code == "PYTASK-ENV-110"
    assert python.is_file()
