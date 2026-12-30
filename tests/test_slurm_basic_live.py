"""Opt-in live smoke test for the basic Slurm executor on a real cluster.

Run inside the Slurm submission host with ``PYTASK_LIVE_SLURM=1``. Skipped when
Slurm commands or the shared path are unavailable.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import textwrap
from pathlib import Path

import pytest
from pytask import ExitCode
from pytask import build

SHARED_PATH = os.environ.get("PYTASK_LIVE_SLURM_SHARED_PATH", "/shared")
PARTITION = os.environ.get("PYTASK_LIVE_SLURM_PARTITION", "debug")
LIVE_ENABLED = (
    os.environ.get("PYTASK_LIVE_SLURM", "").strip().lower() in {"1", "true", "yes"}
    and shutil.which("sbatch") is not None
    and shutil.which("squeue") is not None
    and Path(SHARED_PATH).is_dir()
)

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        not LIVE_ENABLED,
        reason=(
            "live Slurm test requires PYTASK_LIVE_SLURM=1 and sbatch on a "
            "submission host"
        ),
    ),
]


def test_live_slurm_batch_job_and_product() -> None:
    with tempfile.TemporaryDirectory(
        prefix="pytask-basic-live-", dir=SHARED_PATH
    ) as raw:
        root = Path(raw)
        (root / "pyproject.toml").write_text(
            "[tool.pytask.ini_options]\n", encoding="utf-8"
        )
        (root / "task_live_basic.py").write_text(
            textwrap.dedent(
                """
                import os
                from pathlib import Path

                from pytask import task


                @task(executor="batch")
                def task_job(produces=Path("job.txt")):
                    produces.write_text(
                        "|".join(
                            [
                                os.uname().nodename,
                                os.environ["SLURM_JOB_ID"],
                                os.environ.get("SLURM_CPUS_PER_TASK", ""),
                                os.environ.get("SLURM_JOB_ACCOUNT", ""),
                            ]
                        )
                    )
                """
            ),
            encoding="utf-8",
        )
        session = build(
            paths=root,
            experimental={"execution-engine": True},
            default_executor="batch",
            executors={
                "batch": {
                    "type": "slurm",
                    "n_workers": 1,
                    "poll_interval": 0.2,
                    "status_interval": 0.5,
                    "result_timeout": 60,
                    "command_timeout": 20,
                    "work_dir": ".pytask/slurm",
                    "partitions": PARTITION,
                    "default_resources": {"cpus": 1, "memory": "256MiB"},
                }
            },
        )
        assert session.exit_code == ExitCode.OK
        host, job_id, cpus, _account = (root / "job.txt").read_text().split("|")
        assert host in {"compute1", "compute2"}
        assert job_id.isdigit()
        assert cpus == "1"
