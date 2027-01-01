from __future__ import annotations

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
from pytask_parallel.environments.runner import CommandResult
from pytask_parallel.environments.runner import LocalRunner
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.runner import tail_file
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import ImageRuntime
from pytask_parallel.environments.types import ResolveContext
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import local_target_platform

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Sequence

IS_WINDOWS = sys.platform == "win32"

MINIMAL_UV_PROJECT = """\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = ["requests>=2"]

[dependency-groups]
test = ["pytest"]
"""

MINIMAL_UV_LOCK = """\
version = 1

[[package]]
name = "demo"
version = "0.1.0"
source = { virtual = "." }
"""

MINIMAL_PIXI_MANIFEST = """\
[workspace]
name = "demo"
channels = ["conda-forge"]
platforms = ["win-64", "linux-64"]

[dependencies]
python = "3.12.*"
"""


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


def make_context(root: Path, store: Path, **overrides: Any) -> ResolveContext:
    values: dict[str, Any] = {
        "name": "test",
        "root": root,
        "selection": Selection(),
        "python": None,
        "store": store,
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


def test_image_provider_prepares_local_sif_in_build_dir(tmp_path: Path) -> None:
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

    build_dir = tmp_path / "build"
    prepared = provider.prepare(
        spec,
        target,
        key="build",
        build_dir=build_dir,
        project_root=project,
        runner=FakeRunner(),
        cancel=threading.Event(),
    )
    assert prepared.executable is None
    assert (build_dir / "image.sif").read_bytes() == b"image"
    assert prepared.launch_prefix[:2] == ("apptainer", "exec")
    assert str(prepared.root) in prepared.launch_prefix
    assert prepared.launch_prefix[-1] == "python"


def test_image_provider_missing_local_file_fails_during_prepare(
    tmp_path: Path,
) -> None:
    provider = ImageProvider()
    project = tmp_path / "project"
    project.mkdir()
    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            image_uri="missing.sif",
            image_runtime="apptainer",
        )
    )
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            local_target_platform(),
            key="build",
            build_dir=tmp_path / "build",
            project_root=project,
            runner=FakeRunner(),
            cancel=threading.Event(),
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


def test_image_remote_pull_and_failure_redacts_uri(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    provider = provider_for("image")
    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            image_uri="docker://user:secret@example.test/app:tag",
            image_runtime="apptainer",
        )
    )
    runner = FakeRunner(results=[CommandResult(1, "denied")])
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            local_target_platform(),
            key="build",
            build_dir=tmp_path / "build",
            project_root=project,
            runner=runner,
            cancel=threading.Event(),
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
    assert runner.calls[0]["env"] == {"APPTAINER_NO_PROGRESS": "1"}

    def create_image(argv: Sequence[str]) -> CommandResult:
        Path(argv[4]).write_bytes(b"pulled")
        return CommandResult(0, "pulled")

    build_dir = tmp_path / "pulled-build"
    prepared = provider.prepare(
        spec,
        local_target_platform(),
        key="build",
        build_dir=build_dir,
        project_root=project,
        runner=FakeRunner(results=[create_image]),
        cancel=threading.Event(),
    )
    assert (build_dir / "image.sif").read_bytes() == b"pulled"
    assert prepared.root == build_dir / "image.sif"


def test_image_rejects_option_like_uri(tmp_path: Path) -> None:
    spec = EnvironmentSpec(
        name="image",
        provider="image",
        root=tmp_path,
        image_uri="-danger.sif",
    )
    with pytest.raises(ProvisioningError) as exc_info:
        ImageProvider().prepare(
            spec,
            local_target_platform(),
            key="build",
            build_dir=tmp_path / "build",
            project_root=tmp_path,
            runner=FakeRunner(),
            cancel=threading.Event(),
        )
    assert exc_info.value.code == "PYTASK-ENV-191"


def test_existing_provider_resolve_and_prepare(tmp_path: Path) -> None:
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
    assert spec.source_roots == (".",)

    runner = FakeRunner()
    prepared = provider.prepare(
        spec,
        local_target_platform(),
        key="existing",
        build_dir=tmp_path / "build",
        project_root=project,
        runner=runner,
        cancel=threading.Event(),
    )
    assert prepared.key == "existing"
    assert prepared.provider == "existing"
    assert prepared.root == project
    assert prepared.executable is None
    assert prepared.path_prefixes == ()
    assert prepared.environment == {}
    assert runner.calls == []


def test_uv_resolve_checks_files_and_source_roots(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    (project / "src").mkdir()
    context = make_context(
        project, tmp_path / "store", selection=Selection(groups=("test",))
    )
    spec = UvProvider().resolve(context)
    assert spec.provider == "uv"
    assert spec.source_roots == (".", "src")
    assert spec.selection == context.selection
    assert not hasattr(spec, "lock_digest")
    assert not hasattr(spec, "manifest_digest")


def test_uv_resolve_delegates_manifest_validation_to_tool(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(
        project,
        pyproject=MINIMAL_UV_PROJECT
        + '\n[tool.uv.workspace]\nmembers = ["packages/*"]\n',
        lock=MINIMAL_UV_LOCK,
    )
    context = make_context(project, tmp_path / "store")
    assert UvProvider().resolve(context).provider == "uv"

    (project / "pyproject.toml").write_text("not = [valid", encoding="utf-8")
    assert UvProvider().resolve(context).provider == "uv"

    with pytest.raises(ProvisioningError) as exc_info:
        UvProvider().resolve(
            make_context(
                project,
                tmp_path / "store",
                selection=Selection(pixi_environment="default"),
            )
        )
    assert exc_info.value.code == "PYTASK-ENV-102"


def test_uv_resolve_errors(tmp_path: Path) -> None:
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
    assert "uv lock" in (exc_info.value.remediation or "")


@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX symlinks")
def test_uv_resolve_skips_symlinked_src_outside_project(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    outside = tmp_path / "outside"
    outside.mkdir()
    (project / "src").symlink_to(outside, target_is_directory=True)
    spec = UvProvider().resolve(make_context(project, tmp_path / "store"))
    assert spec.source_roots == (".",)


def _create_uv_env(project: Path, name: str) -> tuple[Path, Path, Path]:
    env_root = project / ".pytask" / "envs" / name
    bin_dir = env_root / ("Scripts" if IS_WINDOWS else "bin")
    bin_dir.mkdir(parents=True)
    (env_root / "pyvenv.cfg").write_text("", encoding="utf-8")
    env_python = bin_dir / ("python.exe" if IS_WINDOWS else "python")
    env_python.write_text("", encoding="utf-8")
    return env_root, bin_dir, env_python


def test_uv_prepare_syncs_persistent_env_and_launches_interpreter_directly(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    target = local_target_platform()
    spec = provider.resolve(
        make_context(
            project,
            tmp_path / "store",
            selection=Selection(groups=("test",), extras=("docs",)),
            python="3.12",
        )
    ).with_target(target)
    env_root, bin_dir, env_python = _create_uv_env(project, spec.name)
    runner = FakeRunner()
    cancel = threading.Event()
    prepared = provider.prepare(
        spec,
        target,
        key="key123",
        project_root=project,
        runner=runner,
        cancel=cancel,
    )
    assert len(runner.calls) == 1
    sync_call = runner.calls[0]
    assert sync_call["argv"] == [
        "uv",
        "sync",
        "--locked",
        "--no-install-project",
        "--group",
        "test",
        "--extra",
        "docs",
        "--python",
        "3.12",
    ]
    assert sync_call["cwd"] == project.resolve()
    assert sync_call["env"] == {
        "UV_NO_PROGRESS": "1",
        "UV_PROJECT_ENVIRONMENT": str(env_root.resolve()),
    }
    assert sync_call["cancel"] is cancel
    assert prepared.key == "key123"
    assert prepared.provider == "uv"
    assert prepared.root == env_root.resolve()
    assert prepared.executable == env_python
    assert prepared.path_prefixes == (bin_dir,)
    assert prepared.environment == {"VIRTUAL_ENV": str(env_root)}
    assert prepared.launch_prefix == (str(env_python),)
    assert prepared.source_roots == spec.source_roots
    assert not hasattr(prepared, "metadata")


class PartialEnvRunner(FakeRunner):
    """Create a partial environment before failing like an interrupted tool."""

    def __init__(
        self, env_root: Path, *, error: Exception | None = None, output: str = ""
    ) -> None:
        super().__init__()
        self.env_root = env_root
        self.error = error
        self.output = output

    def run(self, argv, **kwargs):
        self.calls.append({"argv": list(argv), **kwargs})
        self.env_root.mkdir(parents=True, exist_ok=True)
        (self.env_root / "partial.txt").write_text("partial", encoding="utf-8")
        if self.error is not None:
            raise self.error
        return CommandResult(1, self.output)


@pytest.mark.parametrize(
    "error",
    [
        None,
        ProvisioningError("PYTASK-ENV-131", "cancelled", phase="prepare"),
    ],
)
def test_uv_prepare_cleans_partial_env_after_fresh_failure(
    tmp_path: Path, error: Exception | None
) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    env_selection = EnvironmentSpec(
        name="demo",
        provider="uv",
        root=project,
        store=tmp_path / "store",
    )
    env_root = project / ".pytask" / "envs" / "demo"
    with pytest.raises(ProvisioningError):
        provider.prepare(
            env_selection,
            local_target_platform(),
            key="key",
            project_root=project,
            runner=PartialEnvRunner(env_root, error=error, output="stale lock"),
            cancel=threading.Event(),
        )
    assert not env_root.exists()


def test_uv_prepare_preserves_existing_env_after_failed_sync(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    env_root, _, _ = _create_uv_env(project, "demo")
    marker = env_root / "keep.txt"
    marker.write_text("keep", encoding="utf-8")
    spec = EnvironmentSpec(
        name="demo", provider="uv", root=project, store=tmp_path / "store"
    )
    with pytest.raises(ProvisioningError):
        UvProvider().prepare(
            spec,
            local_target_platform(),
            key="key",
            project_root=project,
            runner=FakeRunner(results=[CommandResult(1, "stale lock")]),
            cancel=threading.Event(),
        )
    assert marker.read_text(encoding="utf-8") == "keep"


def test_uv_prepare_refuses_non_venv_directory(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    env_root = project / ".pytask" / "envs" / "demo"
    env_root.mkdir(parents=True)
    (env_root / "not-venv.txt").write_text("x", encoding="utf-8")
    spec = EnvironmentSpec(
        name="demo", provider="uv", root=project, store=tmp_path / "store"
    )
    with pytest.raises(ProvisioningError) as exc_info:
        UvProvider().prepare(
            spec,
            local_target_platform(),
            key="key",
            project_root=project,
            runner=FakeRunner(),
            cancel=threading.Event(),
        )
    assert exc_info.value.code == "PYTASK-ENV-102"


def test_invalid_environment_name_is_rejected(tmp_path: Path) -> None:
    spec = EnvironmentSpec(
        name="bad/name", provider="uv", root=tmp_path, store=tmp_path / "store"
    )
    with pytest.raises(ProvisioningError) as exc_info:
        UvProvider().prepare(
            spec,
            local_target_platform(),
            key="key",
            project_root=tmp_path,
            runner=FakeRunner(),
            cancel=threading.Event(),
        )
    assert exc_info.value.code == "PYTASK-ENV-102"


@pytest.mark.parametrize(
    ("selection", "expected_flags"),
    [
        (Selection(groups=("g1", "g2")), ["--group", "g1", "--group", "g2"]),
        (Selection(extras=("e1",)), ["--extra", "e1"]),
        (
            Selection(groups=("g1",), extras=("e1",)),
            ["--group", "g1", "--extra", "e1"],
        ),
    ],
)
def test_uv_selection_flags(
    tmp_path: Path, selection: Selection, expected_flags: list[str]
) -> None:
    spec = EnvironmentSpec(
        name="test", provider="uv", root=tmp_path, selection=selection
    )
    _create_uv_env(tmp_path, "test")
    runner = FakeRunner()
    target = replace(local_target_platform(), python_version="")
    UvProvider().prepare(
        spec,
        target,
        key="key",
        project_root=tmp_path,
        runner=runner,
        cancel=threading.Event(),
    )
    argv = runner.calls[0]["argv"]
    start = argv.index("--no-install-project") + 1
    assert argv[start:] == expected_flags


def test_uv_prepare_errors_include_tool_output_and_missing_tool(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    write_uv_project(project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    provider = UvProvider()
    target = local_target_platform()
    spec = EnvironmentSpec(
        name="demo", provider="uv", root=project, store=tmp_path / "store"
    )

    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            build_dir=tmp_path / "build",
            project_root=project,
            runner=FakeRunner(results=[CommandResult(1, "error: lockfile is stale")]),
            cancel=threading.Event(),
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert exc_info.value.phase == "prepare"
    assert "lockfile is stale" in (exc_info.value.details or "")
    assert "uv" in (exc_info.value.remediation or "")

    missing = FakeRunner(
        results=[CommandResult(127, "Failed to start 'uv': not found")]
    )
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            build_dir=tmp_path / "build",
            project_root=project,
            runner=missing,
            cancel=threading.Event(),
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "uv" in exc_info.value.message
    assert "Install uv" in (exc_info.value.remediation or "")


def test_pixi_resolve_checks_manifest_and_lock(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_pixi_project(project, manifest=MINIMAL_PIXI_MANIFEST)
    context = make_context(
        project, tmp_path / "store", selection=Selection(pixi_environment="test")
    )
    spec = PixiProvider().resolve(context)
    assert spec.provider == "pixi"
    assert spec.selection.pixi_environment == "test"
    assert not hasattr(spec, "lock_digest")
    assert not hasattr(spec, "manifest_digest")

    default = PixiProvider().resolve(make_context(project, tmp_path / "store"))
    assert default.selection.pixi_environment == "default"

    with pytest.raises(ProvisioningError) as exc_info:
        PixiProvider().resolve(
            make_context(
                project,
                tmp_path / "store",
                selection=Selection(groups=("test",)),
            )
        )
    assert exc_info.value.code == "PYTASK-ENV-102"

    no_lock = tmp_path / "no-lock"
    write_pixi_project(no_lock, manifest=MINIMAL_PIXI_MANIFEST, lock=None)
    with pytest.raises(ProvisioningError) as exc_info:
        PixiProvider().resolve(make_context(no_lock, tmp_path / "store"))
    assert exc_info.value.code == "PYTASK-ENV-101"
    assert "pixi.lock" in exc_info.value.message


def test_pixi_resolve_delegates_manifest_validation_to_tool(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        "[project]\nname = 'demo'\nversion = '0.1.0'\n", encoding="utf-8"
    )
    (project / "pixi.lock").write_text("version = 7\n", encoding="utf-8")
    spec = PixiProvider().resolve(make_context(project, tmp_path / "store"))
    assert spec.provider == "pixi"

    # Unsupported project shapes are left for pixi to reject during preparation.
    project2 = tmp_path / "project2"
    write_pixi_project(
        project2,
        manifest=MINIMAL_PIXI_MANIFEST
        + '\n[tool.pixi.workspace]\nmembers = ["packages/*"]\n',
    )
    assert PixiProvider().resolve(
        make_context(project2, tmp_path / "store")
    ).provider == ("pixi")


def _create_pixi_env(project: Path, name: str) -> tuple[Path, Path]:
    env_root = project / ".pixi" / "envs" / name
    env_root.mkdir(parents=True)
    python = env_root / "python.exe" if IS_WINDOWS else env_root / "bin" / "python"
    python.parent.mkdir(parents=True, exist_ok=True)
    python.write_text("", encoding="utf-8")
    return env_root, python


def test_pixi_prepare_uses_native_run_and_absolute_interpreter(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    manifest = MINIMAL_PIXI_MANIFEST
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
    env_root, env_python = _create_pixi_env(project, "test")
    runner = FakeRunner()
    cancel = threading.Event()
    prepared = provider.prepare(
        spec,
        target,
        key="pixi-key",
        project_root=project,
        runner=runner,
        cancel=cancel,
    )
    assert len(runner.calls) == 1
    install_call = runner.calls[0]
    assert install_call["argv"] == ["pixi", "install", "--locked", "-e", "test"]
    assert install_call["cwd"] == project.resolve()
    assert install_call["env"] == {"PIXI_NO_PROGRESS": "true"}
    assert install_call["cancel"] is cancel
    assert prepared.provider == "pixi"
    assert prepared.root == env_root.resolve()
    assert prepared.executable == env_python
    assert prepared.path_prefixes == ()
    assert prepared.environment == {"PIXI_NO_PROGRESS": "true"}
    assert prepared.launch_prefix == (
        "pixi",
        "run",
        "--as-is",
        "--executable",
        "-e",
        "test",
        "--manifest-path",
        str((project / "pixi.toml").resolve()),
        str(env_python),
    )
    assert prepared.source_roots == spec.source_roots


@pytest.mark.parametrize(
    "error",
    [
        None,
        ProvisioningError("PYTASK-ENV-131", "cancelled", phase="prepare"),
    ],
)
def test_pixi_prepare_cleans_partial_env_after_fresh_failure(
    tmp_path: Path, error: Exception | None
) -> None:
    project = tmp_path / "project"
    write_pixi_project(project, manifest=MINIMAL_PIXI_MANIFEST)
    spec = EnvironmentSpec(
        name="demo", provider="pixi", root=project, store=tmp_path / "store"
    )
    env_root = project / ".pixi" / "envs" / "default"
    with pytest.raises(ProvisioningError):
        PixiProvider().prepare(
            spec,
            local_target_platform(),
            key="key",
            project_root=project,
            runner=PartialEnvRunner(env_root, error=error, output="install failed"),
            cancel=threading.Event(),
        )
    assert not env_root.exists()


def test_pixi_prepare_preserves_existing_env_after_failed_install(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    write_pixi_project(project, manifest=MINIMAL_PIXI_MANIFEST)
    env_root, _ = _create_pixi_env(project, "default")
    marker = env_root / "keep.txt"
    marker.write_text("keep", encoding="utf-8")
    spec = EnvironmentSpec(
        name="demo", provider="pixi", root=project, store=tmp_path / "store"
    )
    with pytest.raises(ProvisioningError):
        PixiProvider().prepare(
            spec,
            local_target_platform(),
            key="key",
            project_root=project,
            runner=FakeRunner(results=[CommandResult(1, "install failed")]),
            cancel=threading.Event(),
        )
    assert marker.read_text(encoding="utf-8") == "keep"


def test_pixi_prepare_accepts_activation_scripts(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_pixi_project(
        project,
        manifest=MINIMAL_PIXI_MANIFEST + '\n[activation]\nscripts = ["setup.sh"]\n',
    )
    _create_pixi_env(project, "default")
    spec = EnvironmentSpec(
        name="demo", provider="pixi", root=project, store=tmp_path / "store"
    )
    prepared = PixiProvider().prepare(
        spec,
        local_target_platform(),
        key="key",
        project_root=project,
        runner=FakeRunner(),
        cancel=threading.Event(),
    )
    assert prepared.provider == "pixi"
    assert len(prepared.launch_prefix) > 2


def test_uv_pixi_and_image_reject_non_host_target(tmp_path: Path) -> None:
    uv_project = tmp_path / "uv-project"
    write_uv_project(uv_project, pyproject=MINIMAL_UV_PROJECT, lock=MINIMAL_UV_LOCK)
    uv_spec = EnvironmentSpec(
        name="uv", provider="uv", root=uv_project, store=tmp_path / "store"
    )
    pixi_project = tmp_path / "pixi-project"
    write_pixi_project(pixi_project, manifest=MINIMAL_PIXI_MANIFEST)
    pixi_spec = EnvironmentSpec(
        name="pixi", provider="pixi", root=pixi_project, store=tmp_path / "store"
    )
    image_spec = EnvironmentSpec(
        name="image",
        provider="image",
        root=uv_project,
        store=tmp_path / "store",
        image_uri=str(uv_project / "image.sif"),
        image_runtime="apptainer",
    )
    local = local_target_platform()
    remote = replace(local, os="plan9" if local.os != "plan9" else "linux")
    cases = (
        (UvProvider(), uv_spec),
        (PixiProvider(), pixi_spec),
        (ImageProvider(), image_spec),
    )
    for provider, spec in cases:
        runner = FakeRunner()
        with pytest.raises(ProvisioningError) as exc_info:
            provider.prepare(
                spec,
                remote,
                key="key",
                build_dir=tmp_path / f"{spec.provider}-build",
                project_root=spec.root,
                runner=runner,
                cancel=threading.Event(),
            )
        assert exc_info.value.code == "PYTASK-ENV-120"
        assert runner.calls == []


def test_pixi_prepare_pyproject_manifest_uses_project_manifest(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        MINIMAL_UV_PROJECT
        + "\n[tool.pixi.workspace]\nchannels = ['conda-forge']\n"
        + "platforms = ['win-64', 'linux-64']\n",
        encoding="utf-8",
    )
    (project / "pixi.lock").write_text("version = 7\n", encoding="utf-8")
    env_root, env_python = _create_pixi_env(project, "default")
    runner = FakeRunner()
    spec = EnvironmentSpec(
        name="demo", provider="pixi", root=project, store=tmp_path / "store"
    )
    prepared = PixiProvider().prepare(
        spec,
        local_target_platform(),
        key="key",
        project_root=project,
        runner=runner,
        cancel=threading.Event(),
    )
    assert not (project / "pixi.toml").exists()
    assert runner.calls[0]["argv"] == ["pixi", "install", "--locked", "-e", "default"]
    assert prepared.executable == env_python
    assert "--manifest-path" in prepared.launch_prefix
    manifest_arg = prepared.launch_prefix[
        prepared.launch_prefix.index("--manifest-path") + 1
    ]
    assert manifest_arg == str((project / "pyproject.toml").resolve())
    assert prepared.root == env_root.resolve()


def test_pixi_prepare_errors(tmp_path: Path) -> None:
    project = tmp_path / "project"
    write_pixi_project(project, manifest=MINIMAL_PIXI_MANIFEST)
    provider = PixiProvider()
    target = local_target_platform()
    spec = EnvironmentSpec(
        name="demo", provider="pixi", root=project, store=tmp_path / "store"
    )

    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            project_root=project,
            runner=FakeRunner(results=[CommandResult(1, "install failed")]),
            cancel=threading.Event(),
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "install failed" in (exc_info.value.details or "")

    missing = FakeRunner(
        results=[CommandResult(127, "Failed to start 'pixi': not found")]
    )
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            project_root=project,
            runner=missing,
            cancel=threading.Event(),
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "pixi" in exc_info.value.message

    no_lock_project = tmp_path / "no-lock"
    write_pixi_project(no_lock_project, manifest=MINIMAL_PIXI_MANIFEST, lock=None)
    with pytest.raises(ProvisioningError) as exc_info:
        provider.prepare(
            spec,
            target,
            key="key",
            project_root=no_lock_project,
            runner=FakeRunner(),
            cancel=threading.Event(),
        )
    assert exc_info.value.code == "PYTASK-ENV-130"
    assert "pixi.lock" in exc_info.value.message


def test_tail_file(tmp_path: Path) -> None:
    assert tail_file(tmp_path / "missing.log") == ""
    log = tmp_path / "test.log"
    log.write_text("\n".join(f"line {index}" for index in range(30)), encoding="utf-8")
    assert tail_file(log, lines=3) == "line 27\nline 28\nline 29"
    assert tail_file(log, lines=0) == ""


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
            "TOKEN=assignment-secret",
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
    assert "assignment-secret" not in text
    assert "--token" in text
    assert "--password" in text
    assert "***" in text
    assert "https://***@example.com/path" in text
    assert redact_text("TOKEN=abc") == "TOKEN=***"


def test_local_runner_missing_executable_returns_127(tmp_path: Path) -> None:
    log = tmp_path / "missing.log"
    result = LocalRunner().run(["pytask-command-that-does-not-exist-xyz"], log=log)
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
                [
                    sys.executable,
                    "-c",
                    "import time; print('started'); time.sleep(30)",
                ],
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
