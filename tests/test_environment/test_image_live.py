"""Live tests for the Apptainer/Singularity image provider."""

from __future__ import annotations

import importlib
import os
import shutil
from pathlib import Path
from typing import cast

import cloudpickle
import pytest
from pytask import TaskResult
from pytask import TaskWithoutPath
from pytask import TaskWorker

from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.runner import LocalRunner
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import ImageRuntime
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.workers.bootstrap import plan_launch
from pytask_parallel.workers.serialization import write_invocation


def _live_image() -> tuple[str, Path]:
    if os.environ.get("PYTASK_LIVE_APPTAINER") != "1":
        pytest.skip("Set PYTASK_LIVE_APPTAINER=1 to run live Apptainer tests.")
    runtime = os.environ.get("PYTASK_LIVE_APPTAINER_RUNTIME", "apptainer")
    if runtime not in {"apptainer", "singularity"}:
        msg = "PYTASK_LIVE_APPTAINER_RUNTIME must be 'apptainer' or 'singularity'."
        raise pytest.UsageError(msg)
    if shutil.which(runtime) is None:
        pytest.skip(f"{runtime!r} is not installed.")
    image_value = os.environ.get("PYTASK_LIVE_APPTAINER_IMAGE")
    if not image_value:
        pytest.skip("Set PYTASK_LIVE_APPTAINER_IMAGE to a test .sif image.")
    image = Path(image_value)
    if not image.is_file():
        msg = f"PYTASK_LIVE_APPTAINER_IMAGE does not exist: {image}"
        raise pytest.UsageError(msg)
    return runtime, image


@pytest.mark.live
def test_image_live_runs_task_from_snapshot(tmp_path: Path) -> None:
    runtime, image = _live_image()
    project = tmp_path / "project"
    (project / "src").mkdir(parents=True)
    (project / "src" / "helper.py").write_text(
        "VALUE = 'from-snapshot'\n", encoding="utf-8"
    )
    output = project / "output.txt"
    spec = EnvironmentSpec(
        "apptainer-live",
        "image",
        project,
        store=tmp_path / "store",
        image_uri=str(image),
        image_runtime=cast("ImageRuntime", runtime),
        source_roots=(".", "src"),
    )
    manager = RuntimeManager()
    try:
        first = manager.ensure_runtime(
            spec, WorkspaceSpec(root=project, sync="snapshot")
        )
        second = manager.ensure_runtime(
            spec, WorkspaceSpec(root=project, sync="snapshot")
        )
        assert first.environment.key == second.environment.key
        assert second.environment.root == first.environment.root
        assert second.environment.root.is_file()
        assert second.environment.root != image
        copied_image = second.environment.root

        # The worker must import the immutable snapshot, not the modified live tree.
        (project / "src" / "helper.py").write_text(
            "VALUE = 'live-tree'\n", encoding="utf-8"
        )
        launch = plan_launch(second, project, os.environ)

        def run_live_task() -> None:
            helper = importlib.import_module("helper")
            Path(output).write_text(helper.VALUE, encoding="utf-8")

        task = TaskWithoutPath(name="task_image_live", function=run_live_task)
        job_dir = project / ".live-job"
        job_dir.mkdir(mode=0o700)
        write_invocation(job_dir, launch.bootstrap, TaskWorker(), task)
        result = LocalRunner().run(
            [*launch.process_command, str(job_dir)],
            cwd=Path(launch.bootstrap.working_directory),
            env=launch.environment,
            timeout=120,
        )
        assert result.returncode == 0, result.output
        task_result = cloudpickle.loads((job_dir / "result").read_bytes())
        assert isinstance(task_result, TaskResult)
        assert task_result.exc_info is None
        assert output.read_text(encoding="utf-8") == "from-snapshot"
        if os.name == "posix":
            assert runtime in Path(launch.process_command[0]).name
    finally:
        manager.close()
    assert not copied_image.exists()
    assert image.is_file()
