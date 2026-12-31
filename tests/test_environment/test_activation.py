from __future__ import annotations

import os
from pathlib import Path

from pytask_parallel.environments.activation import build_activation
from pytask_parallel.environments.activation import path_prefixes_within
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace


def test_build_activation_combines_environment_and_source(tmp_path):
    env_root = tmp_path / "env"
    bin_dir = env_root / "bin"
    bin_dir.mkdir(parents=True)
    python = bin_dir / "python"
    python.write_text("")
    source = tmp_path / "source"
    (source / "src").mkdir(parents=True)
    (source / "tasks").mkdir()
    workspace = PreparedWorkspace(
        root=source,
        source_map={"/original": str(source)},
    )
    prepared = PreparedEnvironment(
        key="key",
        provider="uv",
        root=env_root,
        executable=python,
        launch_prefix=(str(python),),
        path_prefixes=(bin_dir,),
        environment={"VIRTUAL_ENV": str(env_root), "PATH": "ignored"},
        source_roots=("src", "missing", "."),
    )

    activation = build_activation(
        prepared,
        workspace,
        base_env={"PATH": "/usr/bin", "PYTHONPATH": "/old"},
    )

    assert activation.argv_prefix == (str(python),)
    assert activation.environment["VIRTUAL_ENV"] == str(env_root)
    assert activation.environment["PATH"] == os.pathsep.join([str(bin_dir), "/usr/bin"])
    assert activation.extra_sys_path == (
        str(source / "src"),
        str(source),
    )
    assert activation.environment["PYTHONPATH"] == os.pathsep.join(
        [str(source / "src"), str(source)]
    )
    assert activation.source_map == {"/original": str(source)}
    assert activation.command(["python", "-V"]) == [str(python), "python", "-V"]


def test_build_activation_preserves_base_key_case_and_existing_pythonpath(tmp_path):
    source = tmp_path / "project"
    source.mkdir()
    workspace = PreparedWorkspace(root=source)
    prepared = PreparedEnvironment(
        key="existing",
        provider="existing",
        root=source,
    )

    activation = build_activation(
        prepared,
        workspace,
        base_env={"Path": "/usr/bin", "PythonPath": "/old"},
        fallback_python="/usr/bin/python3",
    )

    assert activation.environment == {
        "PythonPath": os.pathsep.join([str(source), "/old"]),
    }


def test_build_activation_existing_uses_fallback_python(tmp_path):
    source = tmp_path / "project"
    source.mkdir()
    workspace = PreparedWorkspace(root=source)
    prepared = PreparedEnvironment(
        key="existing",
        provider="existing",
        root=source,
    )

    activation = build_activation(
        prepared,
        workspace,
        base_env={"PATH": "/usr/bin"},
        fallback_python="/usr/bin/python3",
    )

    assert activation.argv_prefix == ("/usr/bin/python3",)
    assert activation.environment == {
        "PYTHONPATH": str(source),
    }
    assert activation.extra_sys_path == (str(source),)
    assert activation.source_map == {str(source): str(source)}


def test_build_activation_image_uses_launch_prefix(tmp_path):
    source = tmp_path / "project"
    source.mkdir()
    workspace = PreparedWorkspace(root=source)
    prepared = PreparedEnvironment(
        key="key",
        provider="image",
        root=tmp_path / "image.sif",
        source_roots=(".",),
        launch_prefix=("apptainer", "exec", "image.sif", "python"),
    )

    activation = build_activation(prepared, workspace, base_env={"PATH": "/usr/bin"})

    assert activation.argv_prefix == (
        "apptainer",
        "exec",
        "--bind",
        f"{source}:{source}",
        str(prepared.root),
        "python",
    )
    assert activation.extra_sys_path == (str(source),)


def test_build_activation_uses_source_root_without_source_roots(tmp_path):
    source = tmp_path / "project"
    source.mkdir()
    workspace = PreparedWorkspace(root=source)
    prepared = PreparedEnvironment(
        key="key",
        provider="uv",
        root=tmp_path / "env",
        source_roots=(),
    )

    activation = build_activation(
        prepared,
        workspace,
        base_env={"PATH": ""},
        fallback_python=Path(sys_python()),
    )

    assert activation.extra_sys_path == (str(source),)
    assert activation.environment["PYTHONPATH"] == str(source)


def test_path_prefixes_within_skips_files_and_symlink_loops(tmp_path, monkeypatch):
    env_root = tmp_path / "env"
    bin_dir = env_root / "bin"
    bin_dir.mkdir(parents=True)
    prefix_file = env_root / "file"
    prefix_file.write_text("", encoding="utf-8")
    loop = env_root / "loop"
    loop.mkdir()
    original_resolve = Path.resolve

    def fail_loop(self, *args, **kwargs):
        if self == loop:
            msg = "Symlink loop"
            raise RuntimeError(msg)
        return original_resolve(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fail_loop)
    value = os.pathsep.join([str(bin_dir), str(prefix_file), str(loop)])
    assert path_prefixes_within(value, env_root) == (bin_dir,)


def sys_python() -> str:
    import sys  # noqa: PLC0415

    return sys.executable
