from __future__ import annotations

import json
import os
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

import pytest

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.providers import ExistingProvider
from pytask_parallel.environments.providers import ImageProvider
from pytask_parallel.environments.providers import PixiProvider
from pytask_parallel.environments.providers import UvProvider
from pytask_parallel.environments.providers import provider_for
from pytask_parallel.environments.providers.base import spec_from_context
from pytask_parallel.environments.runner import CommandResult
from pytask_parallel.environments.runner import LocalRunner
from pytask_parallel.environments.runner import tail_file
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import ImageRuntime
from pytask_parallel.environments.types import ResolveContext
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.environments.types import digest_json
from pytask_parallel.environments.types import file_digest
from pytask_parallel.environments.types import local_target_platform

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Sequence

IS_WINDOWS = sys.platform == "win32"


class FakeRunner:
    def __init__(
        self,
        results: (
            list[CommandResult | Callable[[Sequence[str]], CommandResult]] | None
        ) = None,
        default: CommandResult | None = None,
    ) -> None:
        self.results = list(results or [])
        self.default = default if default is not None else CommandResult(0, "")
        self.calls: list[dict[str, Any]] = []

    def run(  # noqa: PLR0913
        self,
        argv: Sequence[str],
        *,
        cwd: Path | None = None,
        env: Any = None,
        timeout: float | None = None,
        cancel: Any = None,
        log: Path | None = None,
    ) -> CommandResult:
        self.calls.append(
            {
                "argv": list(argv),
                "cwd": cwd,
                "env": dict(env) if env is not None else None,
                "timeout": timeout,
                "cancel": cancel,
                "log": log,
            }
        )
        if self.results:
            result = self.results.pop(0)
            if isinstance(result, CommandResult):
                return result
            return result(list(argv))
        return self.default


class FakeStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def env_dir(self, key: str) -> Path:
        return self.root / "envs" / key


class MinimalStore:
    def __init__(self, root: Path) -> None:
        self._root = root

    def env_dir(self, key: str) -> Path:
        return self._root / "envs" / key


def make_context(root: Path, store: Path, **overrides: Any) -> ResolveContext:
    values: dict[str, Any] = {
        "name": "test",
        "root": root,
        "selection": Selection(),
        "python": None,
        "store": store,
        "lock_drift": "error",
        "target": None,
    }
    values.update(overrides)
    return ResolveContext(**values)


def write_uv_project(
    root: Path,
    *,
    pyproject: str | None = None,
    lock: str | None = None,
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    if pyproject is not None:
        (root / "pyproject.toml").write_text(pyproject, encoding="utf-8")
    if lock is not None:
        (root / "uv.lock").write_text(lock, encoding="utf-8")


def write_pixi_project(
    root: Path,
    *,
    manifest: str | None = None,
    lock: str | None = "version = 7\n",
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    if manifest is not None:
        (root / "pixi.toml").write_text(manifest, encoding="utf-8")
    if lock is not None:
        (root / "pixi.lock").write_text(lock, encoding="utf-8")


MINIMAL_UV_PROJECT = """\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = ["requests>=2"]

[project.optional-dependencies]
docs = ["sphinx"]
dev = ["pytest"]

[dependency-groups]
test = ["pytest"]
lint = ["ruff"]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"
"""

MINIMAL_UV_LOCK = """\
version = 1

[[package]]
name = "demo"
version = "0.1.0"
source = { virtual = "." }
"""


def test_provider_for_returns_expected_implementations() -> None:
    assert isinstance(provider_for("uv"), UvProvider)
    assert isinstance(provider_for("pixi"), PixiProvider)
    assert isinstance(provider_for("existing"), ExistingProvider)
    assert isinstance(provider_for("image"), ImageProvider)
    assert isinstance(provider_for("UV"), UvProvider)

    with pytest.raises(ProvisioningError) as exc_info:
        provider_for("unknown")
    assert exc_info.value.code == "PYTASK-ENV-100"
    assert exc_info.value.phase == "config"


def test_image_provider_prepares_local_sif(tmp_path: Path) -> None:
    provider = provider_for("image")
    project = tmp_path / "project"
    project.mkdir()
    (project / "src").mkdir()
    sif = tmp_path / "base.sif"
    sif.write_bytes(b"image")
    context = make_context(
        project,
        tmp_path / "store",
        image_uri=str(sif),
        image_runtime="apptainer",
    )
    target = local_target_platform()

    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(make_context(project, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-190"

    spec = provider.resolve(context)
    assert spec.provider == "image"
    assert spec.image_uri == str(sif)
    assert spec.source_roots == (".", "src")
    inputs = provider.key_inputs(spec, target)
    assert inputs["provider"] == "image"
    assert inputs["image_uri"] == str(sif)

    provider.validate(
        spec,
        target,
        project_root=project,
        runner=FakeRunner(),
        log=tmp_path / "log",
    )
    store = FakeStore(tmp_path / "store")
    prepared = provider.prepare(
        spec,
        target,
        key="key",
        store=store,
        project_root=project,
        runner=FakeRunner(),
        cancel=threading.Event(),
        log=tmp_path / "log",
    )
    assert prepared.executable is None
    assert (store.env_dir("key") / "image.sif").read_bytes() == b"image"
    assert prepared.launch_prefix[:2] == ("apptainer", "exec")
    assert "--bind" not in prepared.launch_prefix
    assert str(prepared.root) in prepared.launch_prefix
    assert prepared.launch_prefix[-1] == "python"


def test_image_provider_rejects_missing_files(tmp_path: Path) -> None:
    provider = provider_for("image")
    project = tmp_path / "project"
    project.mkdir()
    target = local_target_platform()
    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            image_uri="missing.sif",
            image_runtime="apptainer",
        )
    )
    with pytest.raises(ProvisioningError) as exc_info:
        provider.validate(
            spec,
            target,
            project_root=project,
            runner=FakeRunner(),
            log=tmp_path / "log",
        )
    assert exc_info.value.code == "PYTASK-ENV-191"

    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(
            make_context(
                project,
                tmp_path / "store",
                image_uri="x.sif",
                image_runtime=cast("ImageRuntime", "docker"),
            )
        )
    assert exc_info.value.code == "PYTASK-ENV-191"


def test_existing_provider_resolve_key_validate_prepare(tmp_path: Path) -> None:
    provider = ExistingProvider()
    project = tmp_path / "project"
    project.mkdir()
    context = make_context(
        project,
        tmp_path / "store",
        selection=Selection(groups=("ignored",)),
        python="3.12",
    )
    spec = provider.resolve(context)

    assert spec.provider == "existing"
    assert spec.root == project
    assert spec.selection == context.selection
    assert spec.python == "3.12"
    assert spec.lock_digest is None
    assert spec.manifest_digest == ""
    assert spec.source_roots == (".",)

    target = local_target_platform()
    inputs = provider.key_inputs(spec, target)
    assert inputs["provider"] == "existing"
    assert inputs["selection"] == context.selection.to_dict()
    assert inputs["target"] == target.to_dict()

    runner = FakeRunner()
    provider.validate(
        spec,
        target,
        project_root=project,
        runner=runner,
        log=tmp_path / "log",
    )
    assert runner.calls == []

    prepared = provider.prepare(
        spec,
        target,
        key="existing",
        store=FakeStore(tmp_path / "store"),
        project_root=project,
        runner=runner,
        cancel=threading.Event(),
        log=tmp_path / "log",
    )
    assert prepared.key == "existing"
    assert prepared.provider == "existing"
    assert prepared.root == project
    assert prepared.executable is None
    assert prepared.path_prefixes == ()
    assert prepared.environment == {}
    assert prepared.source_roots == (".",)
    assert prepared.metadata == {}
    assert runner.calls == []


def test_uv_resolve_computes_digests_and_source_roots(tmp_path: Path) -> None:
    project = tmp_path / "project"
    pyproject = (
        MINIMAL_UV_PROJECT
        + """
[tool.uv.workspace]
members = ["packages/*"]
exclude = ["packages/ignored"]
"""
    )
    write_uv_project(
        project,
        pyproject=pyproject,
        lock=MINIMAL_UV_LOCK
        + """
[[package]]
name = "foo"
version = "0.1.0"
source = { editable = "packages/foo" }

[[package]]
name = "local"
version = "0.1.0"
source = { directory = "vendor/local" }
""",
    )
    (project / "src").mkdir()
    (project / "packages" / "foo" / "src").mkdir(parents=True)
    (project / "packages" / "local").mkdir(parents=True)
    (project / "packages" / "ignored").mkdir(parents=True)
    (project / "vendor" / "local").mkdir(parents=True)

    provider = UvProvider()
    context = make_context(
        project,
        tmp_path / "store",
        selection=Selection(groups=("test",), extras=("docs",)),
    )
    spec = provider.resolve(context)

    assert spec.provider == "uv"
    assert spec.lock_digest == file_digest(project / "uv.lock")
    assert spec.source_roots == (
        ".",
        "src",
        "packages/foo",
        "packages/foo/src",
        "packages/local",
        "vendor/local",
    )
    assert spec.selection == context.selection
    assert spec.manifest_digest

    manifest_before = spec.manifest_digest
    (project / "pyproject.toml").write_text(
        pyproject + "\n[tool.other]\nvalue = 1\n",
        encoding="utf-8",
    )
    assert provider.resolve(context).manifest_digest == manifest_before

    (project / "uv.lock").write_text(
        MINIMAL_UV_LOCK + "\n# changed\n", encoding="utf-8"
    )
    assert provider.resolve(context).lock_digest != spec.lock_digest


def test_uv_resolve_digest_changes_with_relevant_manifest_sections(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    context = make_context(project, tmp_path / "store")
    first = provider.resolve(context).manifest_digest
    (project / "pyproject.toml").write_text(
        MINIMAL_UV_PROJECT.replace("sphinx", "furo"), encoding="utf-8"
    )
    second = provider.resolve(context).manifest_digest
    assert first != second


def test_uv_resolve_errors_for_missing_invalid_and_selection(tmp_path: Path) -> None:
    provider = UvProvider()
    context = make_context(tmp_path, tmp_path / "store")

    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(context)
    assert exc_info.value.code == "PYTASK-ENV-101"
    assert "pyproject.toml" in exc_info.value.message

    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT)
    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(make_context(project, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-101"
    assert "uv.lock" in exc_info.value.message
    assert exc_info.value.remediation is not None
    assert "uv lock" in exc_info.value.remediation

    (project / "uv.lock").write_text("not = [valid", encoding="utf-8")
    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(make_context(project, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-101"
    assert "uv.lock" in exc_info.value.message

    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    for selection in (
        Selection(groups=("missing",)),
        Selection(only_groups=("missing",)),
        Selection(extras=("missing",)),
        Selection(groups=("test",), only_groups=("lint",)),
        Selection(all_groups=True, only_groups=("lint",)),
        Selection(pixi_environment="default"),
    ):
        with pytest.raises(ProvisioningError) as exc_info:
            provider.resolve(
                make_context(
                    project,
                    tmp_path / "store",
                    selection=selection,
                )
            )
        assert exc_info.value.code == "PYTASK-ENV-102"
        assert exc_info.value.phase == "config"
        if selection.groups == ("missing",):
            assert "Available groups: lint, test" in (exc_info.value.details or "")
        if selection.extras == ("missing",):
            assert "Available extras: dev, docs" in (exc_info.value.details or "")


def test_uv_key_inputs_are_source_and_content_addressed(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    context = make_context(project, tmp_path / "store")
    spec = provider.resolve(context)
    target = local_target_platform()

    inputs = provider.key_inputs(spec, target)
    assert inputs == {
        "schema_version": spec.schema_version,
        "provider": "uv",
        "lock_digest": spec.lock_digest,
        "manifest_digest": spec.manifest_digest,
        "selection": spec.selection.to_dict(),
        "python": None,
        "target": target.to_dict(),
    }
    assert "source_roots" not in inputs

    modified_source_spec = replace(spec, source_roots=("different",))
    assert provider.key_inputs(modified_source_spec, target) == inputs

    different_selection = replace(spec, selection=Selection(groups=("test",)))
    assert provider.key_inputs(different_selection, target) != inputs

    different_target = TargetPlatform(
        os="linux",
        arch="aarch64",
        libc="glibc-2.39",
        python_version="3.12.4",
        conda_subdir="linux-aarch64",
    )
    assert provider.key_inputs(spec, different_target) != inputs


def test_uv_validate_lock_check_and_target_validation(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    log = tmp_path / "logs" / "env.log"
    target = local_target_platform()
    spec = provider.resolve(make_context(project, tmp_path / "store"))
    spec = spec.with_target(target)
    spec = replace(spec, selection=Selection(groups=("test",), extras=("docs",)))

    runner = FakeRunner()
    provider.validate(
        spec,
        target,
        project_root=project,
        runner=runner,
        log=log,
    )
    assert len(runner.calls) == 1
    assert runner.calls[0]["argv"] == ["uv", "lock", "--check"]
    assert runner.calls[0]["cwd"] == project
    assert runner.calls[0]["env"] == {"UV_NO_PROGRESS": "1"}
    assert runner.calls[0]["log"] == log

    remote_target = TargetPlatform(
        os="linux",
        arch="x86_64",
        libc="glibc-2.39",
        python_version="3.12.4",
        conda_subdir="linux-64",
    )
    remote_spec = spec.with_target(remote_target)
    runner = FakeRunner()
    with pytest.raises(ProvisioningError) as exc_info:
        provider.validate(
            remote_spec,
            remote_target,
            project_root=project,
            runner=runner,
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-120"
    assert "differs from the prepare host" in exc_info.value.message
    assert runner.calls == []

    unsupported = TargetPlatform(os="plan9", arch="mips", python_version="3.12")
    with pytest.raises(ProvisioningError) as exc_info:
        provider.validate(
            spec.with_target(unsupported),
            unsupported,
            project_root=project,
            runner=FakeRunner(),
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-120"


def test_uv_validate_lock_drift_error_warn_and_ignore(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    target = local_target_platform()
    log = tmp_path / "env.log"
    spec = EnvironmentSpec(
        name="test",
        provider="uv",
        root=project,
        lock_digest="lock",
        manifest_digest="manifest",
    )

    runner = FakeRunner(results=[CommandResult(1, "lock is outdated")])
    with pytest.raises(ProvisioningError) as exc_info:
        provider.validate(
            spec,
            target,
            project_root=project,
            runner=runner,
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-110"
    assert exc_info.value.phase == "detect"
    assert "lock is outdated" in (exc_info.value.details or "")
    assert exc_info.value.remediation is not None
    assert "uv lock" in exc_info.value.remediation
    assert exc_info.value.log_path == log

    warn_spec = EnvironmentSpec(
        name="test",
        provider="uv",
        root=project,
        lock_drift="warn",
    )
    provider.validate(
        warn_spec,
        target,
        project_root=project,
        runner=FakeRunner(results=[CommandResult(1, "lock is outdated")]),
        log=log,
    )
    assert "lock-drift" in log.read_text(encoding="utf-8")

    ignore_runner = FakeRunner()
    ignore_spec = EnvironmentSpec(
        name="test",
        provider="uv",
        root=project,
        lock_drift="ignore",
    )
    provider.validate(
        ignore_spec,
        target,
        project_root=project,
        runner=ignore_runner,
        log=log,
    )
    assert ignore_runner.calls == []


def test_uv_prepare_syncs_and_records_metadata(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    target = local_target_platform()
    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "unused-store",
            selection=Selection(groups=("test",), extras=("docs",)),
            python="3.12",
        )
    ).with_target(target)
    store = FakeStore(tmp_path / "store")
    runner = FakeRunner()
    cancel = threading.Event()
    log = tmp_path / "logs" / "env.log"

    prepared = provider.prepare(
        spec,
        target,
        key="key123",
        store=store,
        project_root=project,
        runner=runner,
        cancel=cancel,
        log=log,
    )

    env_root = store.env_dir("key123") / "env"
    bin_dir = env_root / ("Scripts" if IS_WINDOWS else "bin")
    env_python = bin_dir / ("python.exe" if IS_WINDOWS else "python")
    assert env_root.parent.is_dir()

    assert len(runner.calls) == 1
    sync_call = runner.calls[0]
    assert sync_call["argv"] == [
        "uv",
        "sync",
        "--frozen",
        "--no-install-project",
        "--no-install-workspace",
        "--no-install-local",
        "--group",
        "test",
        "--extra",
        "docs",
        "--python",
        "3.12",
    ]
    assert sync_call["cwd"] == project
    assert sync_call["env"] == {
        "UV_NO_PROGRESS": "1",
        "UV_PROJECT_ENVIRONMENT": str(env_root),
        "UV_CACHE_DIR": str(store.root / "cache" / "uv"),
    }
    assert sync_call["cancel"] is cancel
    assert sync_call["log"] == log

    assert prepared.key == "key123"
    assert prepared.provider == "uv"
    assert prepared.root == env_root
    assert prepared.executable == env_python
    assert prepared.path_prefixes == (bin_dir,)
    assert prepared.environment == {"VIRTUAL_ENV": str(env_root)}
    assert prepared.source_roots == spec.source_roots
    assert prepared.metadata["provider"] == "uv"
    assert prepared.metadata["lock_digest"] == spec.lock_digest
    assert prepared.metadata["manifest_digest"] == spec.manifest_digest
    assert prepared.metadata["selection"] == spec.selection.to_dict()
    assert prepared.metadata["target"] == target.to_dict()


def test_uv_prepare_without_store_root(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    target = TargetPlatform(os="linux", arch="x86_64", python_version="")
    spec = EnvironmentSpec(
        name="test",
        provider="uv",
        root=project,
        lock_digest="lock",
        manifest_digest="manifest",
    )
    store = MinimalStore(tmp_path / "store")
    runner = FakeRunner()
    prepared = provider.prepare(
        spec,
        target,
        key="key",
        store=store,
        project_root=project,
        runner=runner,
        cancel=threading.Event(),
        log=tmp_path / "log",
    )
    assert len(runner.calls) == 1
    assert "UV_CACHE_DIR" not in runner.calls[0]["env"]
    assert "--python" not in runner.calls[0]["argv"]
    expected_python = (
        store.env_dir("key")
        / "env"
        / ("Scripts" if IS_WINDOWS else "bin")
        / ("python.exe" if IS_WINDOWS else "python")
    )
    assert prepared.executable == expected_python


@pytest.mark.parametrize(
    ("selection", "expected_flags"),
    [
        (Selection(groups=("g1", "g2")), ["--group", "g1", "--group", "g2"]),
        (Selection(only_groups=("g1",)), ["--only-group", "g1"]),
        (Selection(all_groups=True), ["--all-groups"]),
        (Selection(extras=("e1",)), ["--extra", "e1"]),
        (Selection(all_extras=True, extras=("e1",)), ["--all-extras"]),
        (Selection(packages=("p1",)), ["--package", "p1"]),
        (Selection(all_packages=True), ["--all-packages"]),
    ],
)
def test_uv_selection_flags(
    tmp_path: Path,
    selection: Selection,
    expected_flags: list[str],
) -> None:
    spec = EnvironmentSpec(
        name="test",
        provider="uv",
        root=tmp_path,
        selection=selection,
    )
    runner = FakeRunner()
    UvProvider().prepare(
        spec,
        TargetPlatform(os="linux", arch="x86_64", python_version=""),
        key="key",
        store=FakeStore(tmp_path / "store"),
        project_root=tmp_path,
        runner=runner,
        cancel=threading.Event(),
        log=tmp_path / "log",
    )
    argv = runner.calls[0]["argv"]
    start = argv.index("--no-install-local") + 1
    assert argv[start:] == expected_flags


def test_uv_prepare_errors(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    target = local_target_platform()
    store = FakeStore(tmp_path / "store")
    log = tmp_path / "env.log"
    spec = EnvironmentSpec(
        name="demo",
        provider="uv",
        root=project,
    )

    runner = FakeRunner(results=[CommandResult(1, "sync failed")])
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            store=store,
            project_root=project,
            runner=runner,
            cancel=threading.Event(),
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert exc_info.value.phase == "prepare"
    assert "sync failed" in (exc_info.value.details or "")
    assert exc_info.value.log_path == log
    assert exc_info.value.remediation is not None
    assert "uv" in exc_info.value.remediation

    conflicting = EnvironmentSpec(
        name="demo",
        provider="uv",
        root=project,
        selection=Selection(groups=("test",), only_groups=("lint",)),
    )
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            conflicting,
            target,
            key="key",
            store=store,
            project_root=project,
            runner=FakeRunner(),
            cancel=threading.Event(),
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-102"


def test_spec_from_context_copies_all_fields(tmp_path: Path) -> None:
    target = TargetPlatform(os="linux", arch="x86_64", python_version="3.12")
    context = make_context(
        tmp_path,
        tmp_path / "store",
        selection=Selection(extras=("docs",)),
        python="3.12",
        lock_drift="warn",
        target=target,
        image_uri="docker://example/image",
        image_runtime=cast("ImageRuntime", "docker"),
    )
    spec = spec_from_context(
        context,
        "uv",
        lock_digest="lock",
        manifest_digest="manifest",
        source_roots=(".", "src"),
    )
    assert spec.name == "test"
    assert spec.provider == "uv"
    assert spec.root == tmp_path
    assert spec.selection == context.selection
    assert spec.python == "3.12"
    assert spec.store == tmp_path / "store"
    assert spec.lock_drift == "warn"
    assert spec.target == target
    assert spec.source_roots == (".", "src")
    assert spec.lock_digest == "lock"
    assert spec.manifest_digest == "manifest"
    assert spec.image_uri == "docker://example/image"
    assert spec.image_runtime == "docker"


MINIMAL_PIXI_MANIFEST = """\
[workspace]
name = "demo"
channels = ["conda-forge"]
platforms = ["win-64", "linux-64"]

[dependencies]
python = "3.12.*"

[pypi-dependencies]
localpkg = { path = "vendor/localpkg", editable = true }
"""


def test_pixi_resolve_default_and_source_roots(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_pixi_project(
        project,
        manifest=MINIMAL_PIXI_MANIFEST
        + """
[feature.extra.pypi-dependencies]
other = { path = "vendor/other" }
""",
    )
    (project / "src").mkdir()
    (project / "vendor" / "localpkg" / "src").mkdir(parents=True)
    (project / "vendor" / "other").mkdir(parents=True)

    provider = PixiProvider()
    context = make_context(project, tmp_path / "store")
    spec = provider.resolve(context)

    assert spec.provider == "pixi"
    assert spec.selection.pixi_environment == "default"
    assert spec.lock_digest == file_digest(project / "pixi.lock")
    assert spec.manifest_digest == digest_json(
        {
            "workspace": {
                "name": "demo",
                "channels": ["conda-forge"],
                "platforms": ["win-64", "linux-64"],
            },
            "dependencies": {"python": "3.12.*"},
            "pypi-dependencies": {
                "localpkg": {"path": "vendor/localpkg", "editable": True}
            },
            "feature": {
                "extra": {"pypi-dependencies": {"other": {"path": "vendor/other"}}}
            },
        }
    )
    assert spec.source_roots == (
        ".",
        "src",
        "vendor/localpkg",
        "vendor/localpkg/src",
        "vendor/other",
    )


def test_pixi_resolve_environment_selection(tmp_path: Path) -> None:
    project = tmp_path / "project"
    multi = (
        MINIMAL_PIXI_MANIFEST
        + """
[environments]
default = { features = [] }
test = { features = [] }
"""
    )
    write_pixi_project(project, manifest=multi)
    provider = PixiProvider()

    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(make_context(project, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-103"
    assert "default" in (exc_info.value.details or "")
    assert "test" in (exc_info.value.details or "")
    assert exc_info.value.remediation is not None
    assert "pixi_environment" in exc_info.value.remediation

    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            selection=Selection(pixi_environment="test"),
        )
    )
    assert spec.selection.pixi_environment == "test"

    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(
            make_context(
                project,
                tmp_path / "store",
                selection=Selection(pixi_environment="missing"),
            )
        )
    assert exc_info.value.code == "PYTASK-ENV-103"

    single = MINIMAL_PIXI_MANIFEST + "\n[environments]\nonly = { features = [] }\n"
    write_pixi_project(project, manifest=single)
    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(make_context(project, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-103"
    assert "default" in (exc_info.value.details or "")
    assert "only" in (exc_info.value.details or "")

    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            selection=Selection(pixi_environment="only"),
        )
    )
    assert spec.selection.pixi_environment == "only"
    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            selection=Selection(pixi_environment="default"),
        )
    )
    assert spec.selection.pixi_environment == "default"


def test_pixi_resolve_pyproject_manifest_and_errors(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        """\
[project]
name = "demo"
version = "0.1.0"

[tool.pixi.workspace]
channels = ["conda-forge"]
platforms = ["win-64"]

[tool.pixi.dependencies]
python = "3.12.*"
""",
        encoding="utf-8",
    )
    (project / "pixi.lock").write_text("version = 7\n", encoding="utf-8")
    provider = PixiProvider()
    spec = provider.resolve(make_context(project, tmp_path / "store"))
    assert spec.provider == "pixi"
    assert spec.selection.pixi_environment == "default"

    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(
            make_context(
                project,
                tmp_path / "store",
                selection=Selection(groups=("test",)),
            )
        )
    assert exc_info.value.code == "PYTASK-ENV-104"

    missing = tmp_path / "empty"
    missing.mkdir()
    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(make_context(missing, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-101"

    (missing / "pixi.toml").write_text(MINIMAL_PIXI_MANIFEST, encoding="utf-8")
    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(make_context(missing, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-101"
    assert "pixi.lock" in exc_info.value.message

    (missing / "pixi.lock").write_text("bad = [", encoding="utf-8")
    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(make_context(missing, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-101"

    (missing / "pixi.lock").write_text("version: 7\n", encoding="utf-8")
    provider.resolve(make_context(missing, tmp_path / "store"))

    (missing / "pixi.lock").write_text("version = 7\n", encoding="utf-8")
    bad_target = TargetPlatform(
        os="linux",
        arch="aarch64",
        python_version="3.12",
        conda_subdir="linux-aarch64",
    )
    with pytest.raises(ProvisioningError) as exc_info:
        provider.resolve(
            make_context(
                missing,
                tmp_path / "store",
                target=bad_target,
            )
        )
    assert exc_info.value.code == "PYTASK-ENV-120"
    assert "linux-aarch64" in exc_info.value.message
    assert "win-64" in (exc_info.value.details or "")
    assert "linux-64" in (exc_info.value.details or "")


def test_pixi_key_inputs_and_validate(tmp_path: Path) -> None:
    project = tmp_path / "project"
    target = local_target_platform()
    manifest = MINIMAL_PIXI_MANIFEST
    if target.conda_subdir and target.conda_subdir not in {"win-64", "linux-64"}:
        # The shared fixture only covers Windows and Linux. Add the host platform
        # for this test so validation still runs against the local target on macOS.
        manifest = manifest.replace(
            'platforms = ["win-64", "linux-64"]',
            f'platforms = ["win-64", "linux-64", "{target.conda_subdir}"]',
        )
    write_pixi_project(project, manifest=manifest)
    provider = PixiProvider()
    spec = provider.resolve(make_context(project, tmp_path / "store")).with_target(
        target
    )
    inputs = provider.key_inputs(spec, target)
    assert inputs["provider"] == "pixi"
    assert inputs["lock_digest"] == spec.lock_digest
    assert inputs["manifest_digest"] == spec.manifest_digest
    assert inputs["selection"] == spec.selection.to_dict()
    assert "source_roots" not in inputs

    log = tmp_path / "pixi.log"
    runner = FakeRunner()
    provider.validate(
        spec,
        target,
        project_root=project,
        runner=runner,
        log=log,
    )
    assert len(runner.calls) == 1
    assert runner.calls[0]["argv"] == ["pixi", "lock", "--check"]
    assert runner.calls[0]["cwd"] == project
    assert runner.calls[0]["env"] == {"PIXI_NO_PROGRESS": "true"}
    assert runner.calls[0]["log"] == log

    failing = FakeRunner(results=[CommandResult(1, "outdated")])
    with pytest.raises(ProvisioningError) as exc_info:
        provider.validate(
            spec,
            target,
            project_root=project,
            runner=failing,
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-110"
    assert exc_info.value.phase == "detect"
    assert "outdated" in (exc_info.value.details or "")
    assert exc_info.value.remediation is not None
    assert "pixi lock" in exc_info.value.remediation

    warn_spec = EnvironmentSpec(
        name="test",
        provider="pixi",
        root=project,
        lock_drift="warn",
    )
    provider.validate(
        warn_spec,
        target,
        project_root=project,
        runner=FakeRunner(results=[CommandResult(1, "outdated")]),
        log=log,
    )
    assert "lock-drift" in log.read_text(encoding="utf-8")

    ignore_spec = EnvironmentSpec(
        name="test",
        provider="pixi",
        root=project,
        lock_drift="ignore",
    )
    ignore_runner = FakeRunner()
    provider.validate(
        ignore_spec,
        target,
        project_root=project,
        runner=ignore_runner,
        log=log,
    )
    assert ignore_runner.calls == []


def _shell_hook_output(env_root: Path) -> str:
    bin_dir = env_root / ("Scripts" if IS_WINDOWS else "bin")
    path_value = os.pathsep.join(
        [str(env_root), str(bin_dir), str(Path("/outside/bin"))]
    )
    return json.dumps(
        {
            "environment_variables": {
                ("Path" if IS_WINDOWS else "PATH"): path_value,
                "CONDA_PREFIX": str(env_root),
                "CUSTOM_FLAG": "enabled",
            },
            "activation_scripts": ["activate.sh"],
        }
    )


def test_pixi_prepare_copies_context_shell_hook_and_activation(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    manifest = (
        MINIMAL_PIXI_MANIFEST
        + """
[environments]
default = { features = [] }
test = { features = [] }
"""
    )
    lock = "version = 7\n"
    write_pixi_project(project, manifest=manifest, lock=lock)
    provider = PixiProvider()
    target = local_target_platform()
    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "unused",
            selection=Selection(pixi_environment="test"),
        )
    ).with_target(target)
    store = FakeStore(tmp_path / "store")
    key = "pixi-key"
    env_root = store.env_dir(key) / "project" / ".pixi" / "envs" / "test"
    runner = FakeRunner(
        results=[
            CommandResult(0, "installed"),
            CommandResult(0, _shell_hook_output(env_root)),
        ]
    )
    cancel = threading.Event()
    log = tmp_path / "logs" / "pixi.log"

    prepared = provider.prepare(
        spec,
        target,
        key=key,
        store=store,
        project_root=project,
        runner=runner,
        cancel=cancel,
        log=log,
    )

    context_dir = store.env_dir(key) / "project"
    assert (context_dir / "pixi.toml").read_text(encoding="utf-8") == manifest
    assert (context_dir / "pixi.lock").read_text(encoding="utf-8") == lock
    assert len(runner.calls) == 2

    install_call = runner.calls[0]
    assert install_call["argv"] == [
        "pixi",
        "install",
        "--frozen",
        "-e",
        "test",
        "--skip",
        "localpkg",
    ]
    assert install_call["cwd"] == context_dir
    assert install_call["env"] == {
        "PIXI_NO_PROGRESS": "true",
        "PIXI_HOME": str(store.root / "pixi-home"),
        "PIXI_CACHE_DIR": str(store.root / "cache" / "pixi"),
    }
    assert install_call["cancel"] is cancel
    assert install_call["log"] == log

    hook_call = runner.calls[1]
    assert hook_call["argv"] == [
        "pixi",
        "shell-hook",
        "--json",
        "--frozen",
        "--offline",
        "-e",
        "test",
    ]
    assert hook_call["cwd"] == context_dir
    assert hook_call["env"] == install_call["env"]
    assert hook_call["cancel"] is cancel
    assert hook_call["log"] == log

    expected_default_python = (
        env_root / "Scripts" / "python.exe"
        if IS_WINDOWS
        else env_root / "bin" / "python"
    )

    assert prepared.key == key
    assert prepared.provider == "pixi"
    assert prepared.root == env_root
    assert prepared.executable == expected_default_python
    expected_prefix = env_root / ("Scripts" if IS_WINDOWS else "bin")
    assert prepared.path_prefixes == (env_root, expected_prefix)
    assert prepared.environment == {
        "CONDA_PREFIX": str(env_root),
        "CUSTOM_FLAG": "enabled",
    }
    assert prepared.source_roots == spec.source_roots
    assert prepared.metadata["provider"] == "pixi"
    assert prepared.metadata["environment"] == "test"
    assert prepared.metadata["lock_digest"] == spec.lock_digest
    assert prepared.metadata["manifest_digest"] == spec.manifest_digest
    assert prepared.metadata["activation_scripts"] == ["activate.sh"]
    assert prepared.metadata["selection"]["pixi_environment"] == "test"


def test_pixi_prepare_pyproject_and_existing_interpreter_preferred(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        """\
[project]
name = "demo"
version = "0.1.0"

[tool.pixi.workspace]
channels = ["conda-forge"]
platforms = ["win-64", "linux-64"]

[tool.pixi.dependencies]
python = "3.12.*"
""",
        encoding="utf-8",
    )
    (project / "pixi.lock").write_text("version = 7\n", encoding="utf-8")
    provider = PixiProvider()
    store = MinimalStore(tmp_path / "store")
    key = "key"
    env_root = store.env_dir(key) / "project" / ".pixi" / "envs" / "default"
    native_python = env_root / ("python.exe" if IS_WINDOWS else "python")
    native_python.parent.mkdir(parents=True)
    native_python.write_text("", encoding="utf-8")
    runner = FakeRunner(
        results=[
            CommandResult(0, ""),
            CommandResult(
                0,
                json.dumps(
                    {
                        "environment_variables": {
                            "PATH": str(env_root),
                            "CONDA_PREFIX": str(env_root),
                        }
                    }
                ),
            ),
        ]
    )
    spec = EnvironmentSpec(
        name="demo",
        provider="pixi",
        root=project,
        lock_digest="lock",
        manifest_digest="manifest",
    )
    prepared = provider.prepare(
        spec,
        local_target_platform(),
        key=key,
        store=store,
        project_root=project,
        runner=runner,
        cancel=threading.Event(),
        log=tmp_path / "log",
    )
    context_dir = store.env_dir(key) / "project"
    assert (context_dir / "pyproject.toml").is_file()
    assert not (context_dir / "pixi.toml").exists()
    assert runner.calls[0]["argv"] == ["pixi", "install", "--frozen", "-e", "default"]
    assert "PIXI_HOME" not in runner.calls[0]["env"]
    assert prepared.executable == native_python
    assert prepared.path_prefixes == (env_root,)
    assert prepared.environment == {"CONDA_PREFIX": str(env_root)}
    assert prepared.metadata["activation_scripts"] == []


def test_pixi_prepare_errors_and_fallbacks(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_pixi_project(project, manifest=MINIMAL_PIXI_MANIFEST)
    provider = PixiProvider()
    target = local_target_platform()
    store = FakeStore(tmp_path / "store")
    log = tmp_path / "pixi.log"
    spec = EnvironmentSpec(
        name="demo",
        provider="pixi",
        root=project,
    )

    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            store=store,
            project_root=project,
            runner=FakeRunner(results=[CommandResult(1, "install failed")]),
            cancel=threading.Event(),
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "install failed" in (exc_info.value.details or "")
    assert exc_info.value.remediation is not None
    assert exc_info.value.log_path == log

    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            store=store,
            project_root=project,
            runner=FakeRunner(
                results=[CommandResult(0, ""), CommandResult(1, "hook failed")]
            ),
            cancel=threading.Event(),
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-133"
    assert "hook failed" in (exc_info.value.details or "")

    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            store=store,
            project_root=project,
            runner=FakeRunner(
                results=[
                    CommandResult(0, ""),
                    CommandResult(0, "not json"),
                ]
            ),
            cancel=threading.Event(),
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-133"
    assert "not json" in (exc_info.value.details or "")

    no_lock_project = tmp_path / "no-lock"
    write_pixi_project(no_lock_project, manifest=MINIMAL_PIXI_MANIFEST, lock=None)
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="new-key",
            store=store,
            project_root=no_lock_project,
            runner=FakeRunner(),
            cancel=threading.Event(),
            log=log,
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "pixi.lock" in exc_info.value.message

    # Fall back to standard prefixes when shell-hook JSON has no PATH variable.
    store2 = FakeStore(tmp_path / "store2")
    prepared = provider.prepare(
        spec,
        target,
        key="key",
        store=store2,
        project_root=project,
        runner=FakeRunner(results=[CommandResult(0, ""), CommandResult(0, "{}\n")]),
        cancel=threading.Event(),
        log=log,
    )
    fallback = (
        store2.env_dir("key")
        / "project"
        / ".pixi"
        / "envs"
        / "default"
        / ("Scripts" if IS_WINDOWS else "bin")
    )
    assert prepared.path_prefixes == (fallback,)
    assert prepared.environment == {}


def test_tail_file(tmp_path: Path) -> None:
    assert tail_file(tmp_path / "missing.log") == ""
    log = tmp_path / "test.log"
    log.write_text("\n".join(f"line {index}" for index in range(30)), encoding="utf-8")
    assert tail_file(log, lines=3) == "line 27\nline 28\nline 29"
    assert tail_file(log, lines=0) == ""


def test_image_key_tracks_local_path_and_content(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    sif = project / "base.sif"
    sif.write_bytes(b"first")
    provider = provider_for("image")
    target = local_target_platform()
    first = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            image_uri="base.sif",
            image_runtime="apptainer",
        )
    )
    assert first.image_uri == str(sif.resolve())
    first_key = provider.key_inputs(first, target)

    sif.write_bytes(b"second")
    second = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            image_uri="base.sif",
            image_runtime="apptainer",
        )
    )
    assert provider.key_inputs(second, target) != first_key


def test_image_remote_failure_redacts_uri(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    provider = provider_for("image")
    target = local_target_platform()
    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            image_uri="docker://user:secret@example.test/app:tag",
            image_runtime="apptainer",
        )
    )
    log = tmp_path / "image.log"
    runner = FakeRunner(results=[CommandResult(1, "denied")])
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            store=FakeStore(tmp_path / "store"),
            project_root=project,
            runner=runner,
            cancel=threading.Event(),
            log=log,
        )
    message = str(exc_info.value)
    assert "secret" not in message
    assert "user:secret" not in message
    assert runner.calls[0]["argv"][:4] == [
        "apptainer",
        "pull",
        "--force",
        "--",
    ]


@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX symlinks")
def test_uv_source_roots_ignore_src_symlinks_escaping_project(tmp_path: Path) -> None:
    project = tmp_path / "project"
    outside = tmp_path / "outside"
    outside.mkdir()
    pyproject = (
        MINIMAL_UV_PROJECT
        + """
[tool.uv.workspace]
members = ["packages/*"]
"""
    )
    lock = """\
version = 1

[[package]]
name = "demo"
version = "0.1.0"
source = { virtual = "." }

[[package]]
name = "local"
version = "0.1.0"
source = { editable = "vendor/local" }
"""
    write_uv_project(project, pyproject=pyproject, lock=lock)
    for directory in (project / "packages" / "foo", project / "vendor" / "local"):
        directory.mkdir(parents=True)
    for link in (
        project / "src",
        project / "packages" / "foo" / "src",
        project / "vendor" / "local" / "src",
    ):
        link.symlink_to(outside, target_is_directory=True)

    spec = UvProvider().resolve(make_context(project, tmp_path / "store"))

    assert "src" not in spec.source_roots
    assert "packages/foo" in spec.source_roots
    assert "packages/foo/src" not in spec.source_roots
    assert "vendor/local" in spec.source_roots
    assert "vendor/local/src" not in spec.source_roots


def test_uv_source_roots_include_src_for_local_path_dependency(tmp_path: Path) -> None:
    project = tmp_path / "project"
    lock = """\
version = 1

[[package]]
name = "demo"
version = "0.1.0"
source = { virtual = "." }

[[package]]
name = "localpkg"
version = "0.1.0"
source = { editable = "vendor/local" }
"""
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=lock)
    src = project / "vendor" / "local" / "src" / "localpkg"
    src.mkdir(parents=True)
    spec = UvProvider().resolve(make_context(project, tmp_path / "store"))
    assert "vendor/local" in spec.source_roots
    assert "vendor/local/src" in spec.source_roots


def test_uv_workspace_member_selection(tmp_path: Path) -> None:
    project = tmp_path / "project"
    manifest = """\
[project]
name = "root"
version = "0.1.0"
requires-python = ">=3.11"

[tool.uv.workspace]
members = ["packages/*"]
"""
    write_uv_project(project, pyproject=manifest, lock=MINIMAL_UV_LOCK)
    member = project / "packages" / "foo"
    member.mkdir(parents=True)
    (member / "pyproject.toml").write_text(
        """\
[project]
name = "foo"
version = "0.1.0"
[project.optional-dependencies]
member-extra = []
[dependency-groups]
member-group = []
""",
        encoding="utf-8",
    )
    spec = UvProvider().resolve(
        make_context(
            project,
            tmp_path / "store",
            selection=Selection(groups=("member-group",), extras=("member-extra",)),
        )
    )
    assert spec.selection.groups == ("member-group",)
    assert spec.selection.extras == ("member-extra",)


def test_pixi_manifest_digest_ignores_unrelated_pyproject_sections(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    pyproject = project / "pyproject.toml"
    base = """\
[project]
name = "demo"
version = "0.1.0"

[tool.pixi.workspace]
channels = ["conda-forge"]
platforms = ["win-64", "linux-64"]

[tool.pixi.dependencies]
python = "3.12.*"

[tool.pytask.ini_options]
n_workers = 1
"""
    pyproject.write_text(base, encoding="utf-8")
    (project / "pixi.lock").write_text("# comment\nversion: 7\n", encoding="utf-8")
    provider = PixiProvider()
    first = provider.resolve(make_context(project, tmp_path / "store"))
    pyproject.write_text(
        base.replace("n_workers = 1", "n_workers = 4"), encoding="utf-8"
    )
    second = provider.resolve(make_context(project, tmp_path / "store"))
    assert first.manifest_digest == second.manifest_digest


def test_local_runner_runs_logs_and_merges_environment(tmp_path: Path) -> None:
    log = tmp_path / "runner.log"
    runner = LocalRunner()
    result = runner.run(
        [
            sys.executable,
            "-c",
            (
                "import os; print('out'); print('err', file=__import__('sys').stderr); "
                "print(os.environ['CUSTOM_ENV'])"
            ),
        ],
        cwd=tmp_path,
        env={"CUSTOM_ENV": "secret-value"},
        log=log,
    )
    assert result.returncode == 0
    assert "out" in result.output
    assert "err" in result.output
    assert "secret-value" in result.output
    text = log.read_text(encoding="utf-8")
    assert "$ " in text
    assert "out" in text
    assert "err" in text
    assert "secret-value" in text

    failing = runner.run(
        [sys.executable, "-c", "import sys; print('bad'); sys.exit(3)"],
        log=None,
    )
    assert failing.returncode == 3
    assert "bad" in failing.output


def test_local_runner_redacts_sensitive_arguments_and_does_not_log_env(
    tmp_path: Path,
) -> None:
    log = tmp_path / "redacted.log"
    result = LocalRunner().run(
        [
            sys.executable,
            "-c",
            "print('ok')",
            "--token",
            "super-secret-token",
            "--password=hunter2",
            "https://user:pass@example.com/path",
        ],
        env={"UNRELATED_SECRET": "env-secret"},
        log=log,
    )
    assert result.returncode == 0
    text = log.read_text(encoding="utf-8")
    assert "super-secret-token" not in text
    assert "hunter2" not in text
    assert "user:pass" not in text
    assert "env-secret" not in text
    assert "--token" in text
    assert "--password" in text
    assert "***" in text
    assert "https://***@example.com/path" in text


def test_local_runner_missing_executable_returns_127(tmp_path: Path) -> None:
    log = tmp_path / "missing.log"
    result = LocalRunner().run(
        ["pytask-command-that-does-not-exist-xyz"],
        log=log,
    )
    assert result.returncode == 127
    assert "Failed to start" in result.output
    assert "Failed to start" in log.read_text(encoding="utf-8")


def test_local_runner_timeout_raises_provisioning_error(tmp_path: Path) -> None:
    log = tmp_path / "timeout.log"
    start = time.monotonic()
    with pytest.raises(ProvisioningError) as exc_info:
        LocalRunner().run(
            [sys.executable, "-c", "import time; print('started'); time.sleep(30)"],
            timeout=0.4,
            log=log,
        )
    elapsed = time.monotonic() - start
    assert elapsed < 10
    assert exc_info.value.code == "PYTASK-ENV-131"
    assert exc_info.value.phase == "prepare"
    assert exc_info.value.log_path == log
    assert "timed out" in exc_info.value.message
    assert "started" in log.read_text(encoding="utf-8")
    assert "timed out" in log.read_text(encoding="utf-8")


def test_local_runner_cancel_raises_provisioning_error(tmp_path: Path) -> None:
    cancel = threading.Event()
    timer = threading.Timer(0.3, cancel.set)
    timer.start()
    log = tmp_path / "cancel.log"
    try:
        with pytest.raises(ProvisioningError) as exc_info:
            LocalRunner().run(
                [sys.executable, "-c", "import time; print('started'); time.sleep(30)"],
                cancel=cancel,
                log=log,
            )
    finally:
        timer.cancel()
    assert exc_info.value.code == "PYTASK-ENV-131"
    assert exc_info.value.phase == "prepare"
    assert exc_info.value.log_path == log
    assert "cancelled" in exc_info.value.message
    assert "cancelled" in log.read_text(encoding="utf-8")

    preset = threading.Event()
    preset.set()
    with pytest.raises(ProvisioningError) as exc_info:
        LocalRunner().run(
            [sys.executable, "-c", "print('should not run')"],
            cancel=preset,
            log=None,
        )
    assert exc_info.value.code == "PYTASK-ENV-131"
    assert exc_info.value.message == "Command was cancelled before it started."


def test_validate_reports_missing_uv_tool(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    target = local_target_platform()
    spec = provider.resolve(make_context(project, tmp_path / "store")).with_target(
        target
    )
    runner = FakeRunner(results=[CommandResult(127, "Failed to start 'uv': not found")])
    with pytest.raises(ProvisioningError) as exc_info:
        provider.validate(
            spec, target, project_root=project, runner=runner, log=tmp_path / "log"
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "uv" in exc_info.value.message
    assert "Install uv" in (exc_info.value.remediation or "")


def test_pixi_activation_script_content_changes_manifest_digest(tmp_path: Path) -> None:
    project = tmp_path / "project"
    manifest = (
        MINIMAL_PIXI_MANIFEST
        + """
[activation]
scripts = ["activate.sh"]
"""
    )
    write_pixi_project(project, manifest=manifest)
    script = project / "activate.sh"
    script.write_text("export FOO=1\n", encoding="utf-8")
    provider = PixiProvider()
    first = provider.resolve(make_context(project, tmp_path / "store"))
    script.write_text("export FOO=2\n", encoding="utf-8")
    second = provider.resolve(make_context(project, tmp_path / "store"))
    assert first.manifest_digest != second.manifest_digest
    assert first.lock_digest == second.lock_digest


def test_validate_reports_missing_pixi_tool(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_pixi_project(project, manifest=MINIMAL_PIXI_MANIFEST)
    provider = PixiProvider()
    target = local_target_platform()
    manifest = MINIMAL_PIXI_MANIFEST
    if target.conda_subdir and target.conda_subdir not in {"win-64", "linux-64"}:
        manifest = manifest.replace(
            'platforms = ["win-64", "linux-64"]',
            f'platforms = ["win-64", "linux-64", "{target.conda_subdir}"]',
        )
        write_pixi_project(project, manifest=manifest)
    spec = provider.resolve(make_context(project, tmp_path / "store")).with_target(
        target
    )
    runner = FakeRunner(results=[CommandResult(127, "Failed to start 'pixi'")])
    with pytest.raises(ProvisioningError) as exc_info:
        provider.validate(
            spec, target, project_root=project, runner=runner, log=tmp_path / "log"
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "pixi" in exc_info.value.message
