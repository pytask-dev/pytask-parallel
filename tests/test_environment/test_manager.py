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
    def __init__(
        self,
        *,
        fail: Exception | None = None,
        delay: float = 0.0,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self.fail = fail
        self.delay = delay

    def prepare(
        self,
        spec,
        target,
        *,
        key,
        build_dir,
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
            image = build_dir / "image.sif"
            image.write_bytes(b"image")
            return PreparedEnvironment.from_spec(
                spec,
                key=key,
                root=image,
                launch_prefix=(
                    spec.image_runtime,
                    "exec",
                    str(image),
                    "python",
                ),
            )
        env_root = build_dir / "env"
        env_root.mkdir(parents=True, exist_ok=True)
        python = env_root / ("python.exe" if os.name == "nt" else "python")
        python.write_text("", encoding="utf-8")
        return PreparedEnvironment.from_spec(
            spec,
            key=key,
            root=env_root,
            executable=python,
            launch_prefix=(str(python),),
            path_prefixes=(env_root,),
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


def test_prepare_once_per_build_and_source_snapshot_variation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)

    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    workspace = WorkspaceSpec(root=project)
    runtime = manager.ensure_runtime(spec, workspace)

    assert [call["provider"] for call in provider.calls] == ["uv"]
    assert runtime.environment.root.parent == provider.calls[0]["build_dir"]
    assert provider.calls[0]["build_dir"].parent == store_root / "builds"
    activation = runtime.activate()
    assert activation.argv_prefix == (str(runtime.environment.executable),)
    assert str(runtime.workspace.root) in activation.extra_sys_path

    same = manager.ensure_runtime(spec, workspace)
    assert same.environment.root == runtime.environment.root
    assert same.workspace.digest == runtime.workspace.digest
    assert len(provider.calls) == 1

    # A different workspace policy creates a new snapshot in the same build
    # while reusing the already prepared environment.
    (project / "task.py").write_text("VALUE = 2\n", encoding="utf-8")
    changed_workspace = WorkspaceSpec(root=project, exclude=("ignored",))
    changed = manager.ensure_runtime(spec, changed_workspace)
    assert changed.environment.root == runtime.environment.root
    assert changed.workspace.digest != runtime.workspace.digest
    assert (changed.workspace.root / "task.py").read_text(encoding="utf-8") == (
        "VALUE = 2\n"
    )
    assert len(provider.calls) == 1

    manager.close()
    assert not provider.calls[0]["build_dir"].exists()
    # Source snapshots remain content-addressed artifacts.
    assert runtime.workspace.root.is_dir()

    # A new build gets its own isolated build directory and re-prepares.
    second = RuntimeManager()
    fresh = second.ensure_runtime(spec, workspace)
    assert len(provider.calls) == 2
    assert provider.calls[1]["build_dir"] != provider.calls[0]["build_dir"]
    assert fresh.environment.root != runtime.environment.root
    second.close()


def test_existing_provider_skips_snapshot_and_store(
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
    assert runtime.workspace.digest == ""
    assert runtime.workspace.root == project
    assert runtime.activate().argv_prefix == (sys.executable,)
    assert not store_root.exists()
    manager.close()


def test_prepare_failure_cleans_partial_build_and_caches_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider(
        fail=ProvisioningError("PYTASK-ENV-130", "boom", phase="prepare")
    )
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    spec = make_spec(project, store_root)
    with pytest.raises(ProvisioningError, match="boom"):
        manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    build_dir = provider.calls[0]["build_dir"]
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
            make_spec(project, store_root), WorkspaceSpec(root=project)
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


def test_concurrent_builds_have_isolated_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider(delay=0.1)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    first = RuntimeManager()
    second = RuntimeManager()
    spec = make_spec(project, store_root)
    workspace = WorkspaceSpec(root=project)
    results: dict[str, Any] = {}
    errors: list[BaseException] = []
    barrier = threading.Barrier(2)

    def run(name: str, manager: RuntimeManager) -> None:
        try:
            barrier.wait()
            runtime = manager.ensure_runtime(spec, workspace)
            results[name] = runtime
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    threads = [
        threading.Thread(target=run, args=("first", first)),
        threading.Thread(target=run, args=("second", second)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert len(provider.calls) == 2
    first_build = results["first"].environment.root.parent
    second_build = results["second"].environment.root.parent
    assert first_build != second_build
    first.close()
    assert not first_build.exists()
    assert second_build.exists()
    second.close()
    assert not second_build.exists()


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
    assert not provider.calls[0]["build_dir"].exists()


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
    assert not list((store_root / "builds").iterdir())


def test_close_times_out_and_retains_build_dir_for_stuck_prepare(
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
                make_spec(project, store_root), WorkspaceSpec(root=project)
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
            make_spec(project, tmp_path / "store"), WorkspaceSpec(root=project)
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
        make_spec(project, tmp_path / "store"), WorkspaceSpec(root=project)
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
    workspace = PreparedWorkspace(digest="", root=project)
    with pytest.raises(RuntimeError, match="closed runtime manager"):
        manager.ensure_environment(existing, local_target_platform(), workspace)


def test_close_can_retain_build_dirs_for_uncertain_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    runtime = manager.ensure_runtime(
        make_spec(project, store_root), WorkspaceSpec(root=project)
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
    assert activation.environment["PYTHONDONTWRITEBYTECODE"] == "1"
    manager.close()


def test_image_reuse_binds_current_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    sif = project / "base.sif"
    sif.write_bytes(b"image")
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    spec = make_spec(
        project,
        tmp_path / "store",
        provider="image",
        image_uri=str(sif),
        image_runtime="apptainer",
    )
    first = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    (project / "task.py").write_text("VALUE = 2\n", encoding="utf-8")
    second = manager.ensure_runtime(
        spec, WorkspaceSpec(root=project, exclude=("ignored",))
    )
    assert first.workspace.digest != second.workspace.digest
    assert first.environment.root == second.environment.root
    assert len(provider.calls) == 1
    extra = tmp_path / "extra-bind"
    command = second.activate(extra_binds=(extra,)).argv_prefix
    assert f"{second.workspace.root}:{second.workspace.root}" in command
    assert f"{project}:{project}" in command
    assert f"{extra}:{extra}" in command
    manager.close()


def test_store_inside_workspace_is_excluded_from_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = project / "custom-store"
    store_root.mkdir()
    (store_root / "old.txt").write_text("old", encoding="utf-8")
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    runtime = manager.ensure_runtime(
        make_spec(project, store_root), WorkspaceSpec(root=project)
    )
    assert not (runtime.workspace.root / "custom-store").exists()
    assert provider.calls[0]["build_dir"].is_relative_to(store_root)
    manager.close()


def test_store_with_glob_metacharacters_is_excluded_from_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = project / "store[1]"
    store_root.mkdir()
    (store_root / "secret.txt").write_text("secret", encoding="utf-8")
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    runtime = manager.ensure_runtime(
        make_spec(project, store_root), WorkspaceSpec(root=project)
    )
    assert not (runtime.workspace.root / "store[1]").exists()
    manager.close()


def test_local_image_is_excluded_from_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    sif = project / "base.sif"
    sif.write_bytes(b"image")
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    runtime = manager.ensure_runtime(
        make_spec(
            project,
            tmp_path / "store",
            provider="image",
            image_uri=str(sif),
            image_runtime="apptainer",
        ),
        WorkspaceSpec(root=project),
    )
    assert not (runtime.workspace.root / "base.sif").exists()
    manager.close()


def test_relative_store_resolves_against_project_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    manager.ensure_runtime(
        make_spec(project, Path("custom-store")), WorkspaceSpec(root=project)
    )
    build_dir = provider.calls[0]["build_dir"]
    assert build_dir.is_relative_to(project / "custom-store")
    manager.close()
    assert not build_dir.exists()


def test_store_equal_to_workspace_root_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: FakeProvider())
    manager = RuntimeManager()
    with pytest.raises(ProvisioningError) as exc_info:
        manager.ensure_runtime(make_spec(project, project), WorkspaceSpec(root=project))
    assert exc_info.value.code == "PYTASK-ENV-102"
    manager.close()


def test_workspace_sync_off_keeps_live_tree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    runtime = manager.ensure_runtime(
        make_spec(project, tmp_path / "store"),
        WorkspaceSpec(root=project, sync="off"),
    )
    assert runtime.workspace.digest == ""
    assert runtime.workspace.root == project
    assert runtime.workspace.archive is None
    manager.close()


def test_workspace_failure_is_cached_per_manager(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = make_project(tmp_path)
    store_root = tmp_path / "store"
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    missing = tmp_path / "missing"
    with pytest.raises(ProvisioningError):
        manager.ensure_runtime(
            make_spec(project, store_root), WorkspaceSpec(root=missing)
        )
    with pytest.raises(ProvisioningError):
        manager.ensure_runtime(
            make_spec(project, store_root), WorkspaceSpec(root=missing)
        )
    assert provider.calls == []
    manager.close()
