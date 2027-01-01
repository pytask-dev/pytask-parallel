# ruff: noqa: ARG002, ARG005, PLR0913
from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from pytask_parallel.environments import manager as manager_module
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import ProviderName
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import local_target_platform


class FakeProvider:
    needs_build_dir = False

    def __init__(self, *, fail: Exception | None = None, delay: float = 0.0) -> None:
        self.calls: list[dict[str, Any]] = []
        self.fail = fail
        self.delay = delay

    def prepare(
        self,
        spec,
        target,
        *,
        key,
        build_dir=None,
        project_root,
        runner,
        cancel,
    ):
        self.calls.append(
            {
                "provider": spec.provider,
                "key": key,
                "build_dir": build_dir,
                "project_root": project_root,
            }
        )
        if self.delay:
            time.sleep(self.delay)
        if self.fail is not None:
            raise self.fail
        if spec.provider == "image":
            assert build_dir is not None
            image = build_dir / "image.sif"
            image.write_bytes(b"image")
            return PreparedEnvironment.from_spec(
                spec,
                key=key,
                root=image,
                launch_prefix=(spec.image_runtime, "exec", str(image), "python"),
            )
        env_root = Path(project_root) / ".pytask" / "envs" / spec.name
        env_root.mkdir(parents=True, exist_ok=True)
        python = env_root / ("python.exe" if os.name == "nt" else "bin/python")
        python.parent.mkdir(parents=True, exist_ok=True)
        python.write_text("", encoding="utf-8")
        return PreparedEnvironment.from_spec(
            spec,
            key=key,
            root=env_root,
            executable=python,
            launch_prefix=(str(python),),
            path_prefixes=(python.parent,),
            environment={"VIRTUAL_ENV": str(env_root)},
        )


def make_spec(
    root: Path,
    store: Path,
    *,
    provider: ProviderName = "uv",
    **extra: Any,
) -> EnvironmentSpec:
    return EnvironmentSpec(
        name="test",
        provider=provider,
        root=root,
        store=store,
        **extra,
    )


def make_project(tmp_path: Path) -> Path:
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    return project


def test_prepare_once_per_build_and_reuse_across_managers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    spec = make_spec(project, tmp_path / "store")
    workspace = WorkspaceSpec(root=project)
    runtime = manager.ensure_runtime(spec, workspace)

    assert [call["provider"] for call in provider.calls] == ["uv"]
    assert provider.calls[0]["build_dir"] is None
    assert runtime.workspace.root == project
    assert runtime.workspace.source_map == {}
    activation = runtime.activate()
    assert activation.argv_prefix == (str(runtime.environment.executable),)
    assert str(project) in activation.extra_sys_path
    assert activation.working_directory == project

    same = manager.ensure_runtime(spec, workspace)
    assert same.environment.root == runtime.environment.root
    assert len(provider.calls) == 1
    assert not (tmp_path / "store").exists()
    manager.close()

    second = RuntimeManager()
    fresh = second.ensure_runtime(spec, workspace)
    assert fresh.environment.root == runtime.environment.root
    assert len(provider.calls) == 2
    second.close()


def test_existing_provider_skips_prepare_and_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"

    def forbidden(name: str) -> object:
        msg = f"provider {name} not needed for existing"
        raise AssertionError(msg)

    monkeypatch.setattr(manager_module, "provider_for", forbidden)
    manager = RuntimeManager()
    spec = make_spec(project, store_root, provider="existing")
    runtime = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    assert runtime.environment.provider == "existing"
    assert runtime.workspace.root == project
    assert runtime.activate().argv_prefix == (sys.executable,)
    assert not store_root.exists()
    manager.close()


def test_prepare_failure_caches_failure_and_image_build_is_cleaned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider(
        fail=ProvisioningError("PYTASK-ENV-130", "boom", phase="prepare")
    )
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    spec = make_spec(project, store_root, provider="image", image_uri="base.sif")
    with pytest.raises(ProvisioningError, match="boom"):
        manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    build_dir = provider.calls[0]["build_dir"]
    assert build_dir is not None
    assert not build_dir.exists()
    assert not list((store_root / "builds").iterdir())

    with pytest.raises(ProvisioningError, match="boom"):
        manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    assert len(provider.calls) == 1
    manager.close()


def test_generic_failure_is_redacted_and_cleanup_preserves_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider(
        fail=RuntimeError("failed https://user:secret@example.test/pkg?token=abc")
    )
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    with pytest.raises(ProvisioningError) as exc_info:
        manager.ensure_runtime(
            make_spec(project, store_root, provider="image", image_uri="base.sif"),
            WorkspaceSpec(root=project),
        )
    text = str(exc_info.value)
    assert "secret" not in text
    assert "token=abc" not in text
    assert "PYTASK-ENV-130" in text
    assert not provider.calls[0]["build_dir"].exists()
    manager.close()


def test_concurrent_prepare_runs_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider(delay=0.1)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    workspace = WorkspaceSpec(root=project)
    results: list[Path] = []
    errors: list[BaseException] = []
    barrier = threading.Barrier(2)

    def run() -> None:
        try:
            barrier.wait()
            runtime = manager.ensure_runtime(spec, workspace)
            results.append(runtime.environment.root)
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    threads = [threading.Thread(target=run) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert len(results) == 2
    assert results[0] == results[1]
    assert len(provider.calls) == 1
    manager.close()


def test_close_waits_for_in_flight_prepare(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    entered = threading.Event()
    release = threading.Event()

    class BlockingProvider(FakeProvider):
        def prepare(self, spec, target, **kwargs):
            entered.set()
            assert release.wait(timeout=5)
            return super().prepare(spec, target, **kwargs)

    provider = BlockingProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    errors: list[BaseException] = []

    def prepare() -> None:
        try:
            manager.ensure_runtime(
                make_spec(project, store_root), WorkspaceSpec(root=project)
            )
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    thread = threading.Thread(target=prepare)
    thread.start()
    assert entered.wait(timeout=5)
    closer = threading.Thread(target=manager.close)
    closer.start()
    time.sleep(0.05)
    assert closer.is_alive()
    release.set()
    thread.join(timeout=5)
    closer.join(timeout=5)
    assert errors == []
    assert not closer.is_alive()


def test_close_cancels_in_flight_prepare(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    started = threading.Event()

    class CancellingProvider(FakeProvider):
        def prepare(self, spec, target, *, cancel, **kwargs):
            del spec, target, kwargs
            started.set()
            while not cancel.is_set():
                time.sleep(0.01)
            msg = "PYTASK-ENV-131"
            raise ProvisioningError(msg, "cancelled", phase="prepare")

    provider = CancellingProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    errors: list[BaseException] = []

    def prepare() -> None:
        try:
            manager.ensure_runtime(
                make_spec(project, store_root), WorkspaceSpec(root=project)
            )
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    thread = threading.Thread(target=prepare)
    thread.start()
    assert started.wait(timeout=5)
    begin = time.monotonic()
    manager.close()
    elapsed = time.monotonic() - begin
    thread.join(timeout=5)
    assert elapsed < 3
    assert len(errors) == 1
    assert isinstance(errors[0], ProvisioningError)


def test_close_times_out_and_retains_image_build_for_stuck_prepare(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    started = threading.Event()
    release = threading.Event()

    class StuckProvider(FakeProvider):
        def prepare(self, spec, target, **kwargs):
            del spec, target, kwargs
            started.set()
            release.wait(timeout=30)
            msg = "PYTASK-ENV-131"
            raise ProvisioningError(msg, "cancelled", phase="prepare")

    provider = StuckProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    errors: list[BaseException] = []

    def prepare() -> None:
        try:
            manager.ensure_runtime(
                make_spec(project, store_root, provider="image", image_uri="base.sif"),
                WorkspaceSpec(root=project),
            )
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    thread = threading.Thread(target=prepare)
    thread.start()
    try:
        assert started.wait(timeout=5)
        begin = time.monotonic()
        with pytest.raises(ProvisioningError) as exc_info:
            manager.close(timeout=0.2)
        assert time.monotonic() - begin < 3
        assert exc_info.value.code == "PYTASK-STORE-304"
        assert list((store_root / "builds").iterdir())
    finally:
        release.set()
        thread.join(timeout=5)
    assert len(errors) == 1


def test_build_directory_creation_failure_is_structured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: FakeProvider())

    def fail_build_dir(*_args, **_kwargs):
        msg = "disk full"
        raise OSError(msg)

    monkeypatch.setattr(
        manager_module.LocalDirectoryStore, "new_build_dir", fail_build_dir
    )
    manager = RuntimeManager()
    with pytest.raises(ProvisioningError) as exc_info:
        manager.ensure_runtime(
            make_spec(
                project, tmp_path / "store", provider="image", image_uri="base.sif"
            ),
            WorkspaceSpec(root=project),
        )
    assert exc_info.value.code == "PYTASK-STORE-300"
    assert "disk full" in exc_info.value.message
    manager.close()


def test_close_reports_cleanup_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    manager.ensure_runtime(
        make_spec(project, tmp_path / "store", provider="image", image_uri="base.sif"),
        WorkspaceSpec(root=project),
    )

    def fail_remove(*_args, **_kwargs):
        msg = "locked directory"
        raise OSError(msg)

    monkeypatch.setattr(
        manager_module.LocalDirectoryStore, "remove_build_dir", fail_remove
    )
    with pytest.raises(ProvisioningError) as exc_info:
        manager.close()
    assert exc_info.value.code == "PYTASK-STORE-305"
    assert "locked directory" in (exc_info.value.details or "")


def test_closed_manager_rejects_new_work(tmp_path: Path) -> None:
    project = make_project(tmp_path)
    manager = RuntimeManager()
    manager.close()
    with pytest.raises(RuntimeError, match="closed runtime manager"):
        manager.ensure_runtime(
            make_spec(project, tmp_path / "store"),
            WorkspaceSpec(root=project),
        )
    existing = make_spec(project, tmp_path / "store", provider="existing")
    workspace = PreparedWorkspace(root=project)
    with pytest.raises(RuntimeError, match="closed runtime manager"):
        manager.ensure_environment(existing, local_target_platform(), workspace)


def test_close_can_retain_image_build_dirs_for_uncertain_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    runtime = manager.ensure_runtime(
        make_spec(project, store_root, provider="image", image_uri="base.sif"),
        WorkspaceSpec(root=project),
    )
    build_dir = runtime.environment.root.parent
    manager.close(cleanup=False)
    assert build_dir.is_dir()
    manager.close()


def test_activation_merges_provider_pythonpath_and_preserves_workdir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)

    class PathProvider(FakeProvider):
        def prepare(self, spec, target, **kwargs):
            prepared = super().prepare(spec, target, **kwargs)
            return PreparedEnvironment(
                key=prepared.key,
                provider=prepared.provider,
                root=prepared.root,
                executable=prepared.executable,
                launch_prefix=prepared.launch_prefix,
                path_prefixes=prepared.path_prefixes,
                environment={
                    **prepared.environment,
                    "PYTHONPATH": "/provider/python",
                    "PROVIDER_FLAG": "1",
                },
                source_roots=spec.source_roots,
            )

    provider = PathProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    runtime = manager.ensure_runtime(
        make_spec(project, tmp_path / "store"), WorkspaceSpec(root=project)
    )
    activation = runtime.activate(base_env={"PATH": "/usr/bin"})
    parts = activation.environment["PYTHONPATH"].split(os.pathsep)
    assert str(runtime.workspace.root) in parts
    assert "/provider/python" in parts
    assert activation.environment["PROVIDER_FLAG"] == "1"
    assert activation.working_directory == project
    manager.close()


def test_image_reuse_uses_original_project_bind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    spec = make_spec(
        project,
        tmp_path / "store",
        provider="image",
        image_uri=str(project / "base.sif"),
    )
    first = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    second = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    assert first.environment.root == second.environment.root
    assert first.workspace.root == project
    assert second.workspace.root == project
    assert len(provider.calls) == 1
    extra = tmp_path / "extra-bind"
    command = second.activate(extra_binds=(extra,)).argv_prefix
    assert f"{project}:{project}" in command
    assert f"{extra}:{extra}" in command
    manager.close()
    assert not first.environment.root.exists()


def test_relative_store_resolves_against_project_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    manager.ensure_runtime(
        make_spec(
            project, Path("custom-store"), provider="image", image_uri="base.sif"
        ),
        WorkspaceSpec(root=project),
    )
    build_dir = provider.calls[0]["build_dir"]
    assert build_dir is not None
    assert build_dir.is_relative_to(project / "custom-store")
    manager.close()
    assert not build_dir.exists()
