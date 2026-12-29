"""Live smoke tests for the Docker Slurm fixture.

These tests are skipped unless ``PYTASK_LIVE_SLURM=1`` (and the matching
``PYTASK_LIVE_SLURM_*`` environment variables) is present. They never stop the
fixture; only their own jobs and shared scratch directories are cleaned up.
"""

from __future__ import annotations

import base64
import json
import os
import shlex
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from infrastructure.fixture_common import CommandResult
from infrastructure.fixture_common import node_health_problems
from infrastructure.fixture_common import parse_sinfo_node_states
from infrastructure.fixture_common import run_ssh
from tests.test_infrastructure._support import bool_env
from tests.test_infrastructure._support import env_kwargs
from tests.test_infrastructure._support import load_live_env
from tests.test_infrastructure._support import require_env

if TYPE_CHECKING:
    from collections.abc import Iterator

REPO_ROOT = Path(__file__).resolve().parents[2]
MANAGE = REPO_ROOT / "infrastructure" / "slurm" / "manage.py"
LIVE_ENV = load_live_env("PYTASK_LIVE_SLURM", "PYTASK_LIVE_SLURM_ENDPOINT")
pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        LIVE_ENV is None,
        reason=(
            "Slurm live fixture not enabled; export PYTASK_LIVE_SLURM=1 and "
            "PYTASK_LIVE_SLURM_* variables (see infrastructure/README.md)."
        ),
    ),
]


@pytest.fixture(scope="module")
def slurm() -> Iterator[dict[str, str]]:
    assert LIVE_ENV is not None
    require_env(
        LIVE_ENV,
        "PYTASK_LIVE_SLURM_HOST",
        "PYTASK_LIVE_SLURM_PORT",
        "PYTASK_LIVE_SLURM_USER",
        "PYTASK_LIVE_SLURM_KEY",
        "PYTASK_LIVE_SLURM_KNOWN_HOSTS",
        "PYTASK_LIVE_SLURM_SHARED_PATH",
    )
    return LIVE_ENV


@pytest.fixture(scope="module")
def connection(slurm: dict[str, str]) -> dict[str, object]:
    return env_kwargs(slurm, "PYTASK_LIVE_SLURM")


def _run(
    connection: dict[str, object],
    command: str,
    *,
    timeout: float = 30.0,
    check: bool = True,
) -> CommandResult:
    result = run_ssh(
        **connection,
        remote_command=command,
        timeout=timeout,
        check=False,
    )
    if check and result.returncode != 0:
        pytest.fail(
            f"Remote command failed ({result.returncode}): {command}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    return result


def _wait_job_state(
    connection: dict[str, object],
    job_id: str,
    target_states: set[str],
    *,
    timeout: float = 60.0,
) -> str:
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        result = _run(
            connection,
            f"sacct -j {shlex.quote(str(job_id))} -X -n -P -o State | head -1",
            check=False,
        )
        last = result.stdout.strip().split()[0] if result.stdout.strip() else ""
        if last in target_states:
            return last
        time.sleep(1.0)
    squeue = _run(connection, "squeue -o '%i %T %r'", check=False).stdout
    sacct = _run(
        connection,
        f"sacct -j {shlex.quote(str(job_id))} -n -P -o JobID,State,ExitCode",
        check=False,
    ).stdout
    pytest.fail(
        f"Job {job_id} did not reach {sorted(target_states)} within {timeout}s; "
        f"last state={last!r}\nsqueue:\n{squeue}\nsacct:\n{sacct}"
    )


def _wait_sacct_fields(
    connection: dict[str, object],
    job_id: str,
    fields_spec: str,
    *,
    timeout: float = 30.0,
) -> list[str]:
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        result = _run(
            connection,
            f"sacct -j {shlex.quote(str(job_id))} -X -n -P -o {fields_spec}",
            check=False,
        )
        lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
        last = result.stdout + result.stderr
        if len(lines) == 1:
            fields = lines[0].split("|")
            if all(part.strip() for part in fields):
                return fields
        time.sleep(1.0)
    pytest.fail(
        f"Sacct record for job {job_id} did not become complete within {timeout}s; "
        f"last output:\n{last}"
    )


def _submit(connection: dict[str, object], command: str) -> str:
    result = _run(connection, command)
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if not lines or not lines[-1].isdigit():
        pytest.fail(f"Could not parse Slurm job id from {result.stdout!r}")
    return lines[-1]


def _make_script(connection: dict[str, object], path: str, content: str) -> None:
    encoded = base64.b64encode(content.replace("\r\n", "\n").encode()).decode()
    _run(
        connection,
        f"mkdir -p {shlex.quote(str(Path(path).parent))} && "
        f"printf '%s' {shlex.quote(encoded)} | base64 -d > {shlex.quote(path)} && "
        f"chmod +x {shlex.quote(path)}",
    )


def _cancel_quietly(connection: dict[str, object], job_id: str) -> None:
    _run(connection, f"scancel {shlex.quote(job_id)} 2>/dev/null || true", check=False)


def test_cluster_identity_and_compute_nodes(
    slurm: dict[str, str], connection: dict[str, object]
) -> None:
    result = _run(
        connection,
        "set -e; id -un; hostname; scontrol ping; "
        "sinfo -h -N -o '%n %t %c %m'; "
        "sacctmgr -n -P show cluster format=Cluster",
    )
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    assert lines[0] == slurm["PYTASK_LIVE_SLURM_USER"]
    assert lines[1] == "login"
    assert any("is UP" in line for line in lines)
    assert any(
        line == slurm.get("PYTASK_LIVE_SLURM_CLUSTER_NAME", "pytask-test")
        for line in lines
    )
    sinfo_lines = [line for line in lines if line.startswith("compute")]
    states = parse_sinfo_node_states("\n".join(sinfo_lines))
    assert not node_health_problems(states, ("compute1", "compute2"))
    for line in sinfo_lines:
        parts = line.split()
        assert int(parts[2]) >= 2, f"expected at least 2 CPUs on {line}"


def test_batch_job_shared_path_user_and_accounting(
    slurm: dict[str, str], connection: dict[str, object]
) -> None:
    shared = slurm["PYTASK_LIVE_SLURM_SHARED_PATH"].rstrip("/")
    work = f"{shared}/pytask-slurm-smoke-{uuid.uuid4().hex[:10]}"
    job_id = ""
    try:
        _run(connection, f"mkdir -p {shlex.quote(work)}")
        script = f"""#!/bin/bash
#SBATCH --job-name=pytask-smoke-batch
#SBATCH --output={work}/job.out
#SBATCH --error={work}/job.err
set -euo pipefail
{{
  printf 'host=%s\\n' "$(hostname)"
  printf 'user=%s\\n' "$(id -un)"
  printf 'job=%s\\n' "$SLURM_JOB_ID"
  printf 'account=%s\\n' "$SLURM_JOB_ACCOUNT"
  printf 'cwd=%s\\n' "$(pwd)"
}} > {work}/result.txt
env | sort > {work}/env.txt
"""
        _make_script(connection, f"{work}/job.sh", script)
        job_id = _submit(connection, f"sbatch --parsable {shlex.quote(work)}/job.sh")
        assert _wait_job_state(connection, job_id, {"COMPLETED"}) == "COMPLETED"
        fields = _wait_sacct_fields(
            connection,
            job_id,
            "JobID,State,User,Account,Partition,NodeList",
        )
        assert fields[0] == job_id
        assert fields[1].startswith("COMPLETED")
        assert fields[2] == slurm["PYTASK_LIVE_SLURM_USER"]
        assert fields[3] == slurm.get("PYTASK_LIVE_SLURM_USER", "pytask")
        assert fields[4] == slurm.get("PYTASK_LIVE_SLURM_PARTITION", "debug")
        assert fields[5].split(",")[0] in {"compute1", "compute2"}
        result = _run(connection, f"cat {shlex.quote(work)}/result.txt").stdout
        values = dict(line.split("=", 1) for line in result.splitlines() if "=" in line)
        assert values["host"] in {"compute1", "compute2"}
        assert values["user"] == slurm["PYTASK_LIVE_SLURM_USER"]
        assert values["job"] == job_id
        env_text = _run(connection, f"cat {shlex.quote(work)}/env.txt").stdout
        assert f"SLURM_JOB_ID={job_id}" in env_text
        assert f"SLURM_JOB_ACCOUNT={values['account']}" in env_text
    finally:
        if job_id:
            _cancel_quietly(connection, job_id)
        _run(connection, f"rm -rf {shlex.quote(work)}", check=False)


def test_array_job_support(
    slurm: dict[str, str], connection: dict[str, object]
) -> None:
    shared = slurm["PYTASK_LIVE_SLURM_SHARED_PATH"].rstrip("/")
    work = f"{shared}/pytask-slurm-array-{uuid.uuid4().hex[:10]}"
    array_id = ""
    try:
        _run(connection, f"mkdir -p {shlex.quote(work)}")
        script = f"""#!/bin/bash
#SBATCH --job-name=pytask-smoke-array
#SBATCH --array=0-2
#SBATCH --output={work}/array_%a.out
#SBATCH --error={work}/array_%a.err
set -euo pipefail
printf 'task=%s job=%s array_job=%s host=%s user=%s\\n' \\
  "$SLURM_ARRAY_TASK_ID" "$SLURM_JOB_ID" "$SLURM_ARRAY_JOB_ID" \\
  "$(hostname)" "$(id -un)"
"""
        _make_script(connection, f"{work}/array.sh", script)
        array_id = _submit(
            connection, f"sbatch --parsable {shlex.quote(work)}/array.sh"
        )
        deadline = time.monotonic() + 60.0
        states: list[str] = []
        while time.monotonic() < deadline:
            result = _run(
                connection,
                f"sacct -j {array_id} -X -n -P -o JobID,State",
                check=False,
            )
            rows = [
                line.split("|") for line in result.stdout.splitlines() if line.strip()
            ]
            if len(rows) == 3 and all(row[1].startswith("COMPLETED") for row in rows):
                states = [row[0] for row in rows]
                break
            time.sleep(1.0)
        assert sorted(states) == [f"{array_id}_0", f"{array_id}_1", f"{array_id}_2"]
        outputs = []
        for index in range(3):
            text = _run(connection, f"cat {work}/array_{index}.out").stdout.strip()
            outputs.append(text)
            assert f"task={index} " in text
            assert f"array_job={array_id}" in text
            assert "host=compute" in text
            assert f"user={slurm['PYTASK_LIVE_SLURM_USER']}" in text
    finally:
        if array_id:
            _cancel_quietly(connection, array_id)
        _run(connection, f"rm -rf {shlex.quote(work)}", check=False)


def test_scancel_running_job(
    slurm: dict[str, str], connection: dict[str, object]
) -> None:
    del slurm
    job_id = ""
    try:
        job_id = _submit(
            connection,
            "sbatch --parsable --job-name=pytask-smoke-cancel --wrap='sleep 120'",
        )
        deadline = time.monotonic() + 30.0
        squeue_state = ""
        while time.monotonic() < deadline:
            squeue_state = _run(
                connection, f"squeue -h -j {job_id} -o '%T'", check=False
            ).stdout.strip()
            if squeue_state == "RUNNING":
                break
            time.sleep(0.5)
        assert squeue_state == "RUNNING", f"job {job_id} never reached RUNNING"
        _run(connection, f"scancel {job_id}")
        state = _wait_job_state(
            connection, job_id, {"CANCELLED", "CANCELLED+"}, timeout=45.0
        )
        assert state == "CANCELLED"
        left = _run(connection, f"squeue -h -j {job_id}", check=False).stdout.strip()
        assert left == ""
    finally:
        if job_id:
            _cancel_quietly(connection, job_id)


@pytest.mark.extended
@pytest.mark.skipif(
    LIVE_ENV is None or not bool_env(LIVE_ENV, "PYTASK_LIVE_SLURM_EXTENDED"),
    reason="Extended live tests require PYTASK_LIVE_SLURM_EXTENDED=1",
)
def test_accounting_persists_after_controller_restart(
    slurm: dict[str, str], connection: dict[str, object]
) -> None:
    shared = slurm["PYTASK_LIVE_SLURM_SHARED_PATH"].rstrip("/")
    work = f"{shared}/pytask-slurm-restart-{uuid.uuid4().hex[:10]}"
    job_id = ""
    try:
        _run(connection, f"mkdir -p {shlex.quote(work)}")
        job_id = _submit(
            connection,
            f"sbatch --parsable --output={work}/restart.out --wrap='echo restart-ok'",
        )
        assert _wait_job_state(connection, job_id, {"COMPLETED"}) == "COMPLETED"
        env = dict(os.environ)
        env.update(LIVE_ENV or {})
        env["PYTASK_SLURM_SSH_PORT"] = env["PYTASK_LIVE_SLURM_PORT"]
        if env.get("PYTASK_LIVE_SLURM_PROJECT"):
            env["PYTASK_SLURM_PROJECT"] = env["PYTASK_LIVE_SLURM_PROJECT"]
        endpoint = env.get("PYTASK_LIVE_SLURM_ENDPOINT")
        if endpoint and Path(endpoint).is_file():
            document = json.loads(Path(endpoint).read_text(encoding="utf-8"))
            state_dir = document.get("state_dir")
            if state_dir:
                env["PYTASK_INFRA_STATE_DIR"] = str(Path(state_dir).parents[1])
        completed = subprocess.run(
            [sys.executable, str(MANAGE), "restart-controller", "--timeout", "120"],
            check=False,
            capture_output=True,
            text=True,
            env=env,
            timeout=150,
        )
        assert completed.returncode == 0, (
            f"restart-controller failed:\n{completed.stdout}\n{completed.stderr}"
        )
        record = _run(
            connection,
            f"sacct -j {job_id} -X -n -P -o JobID,State,User",
        ).stdout.strip()
        assert record.startswith(
            f"{job_id}|COMPLETED|{slurm['PYTASK_LIVE_SLURM_USER']}"
        )
        assert (
            _run(connection, f"squeue -h -j {job_id}", check=False).stdout.strip() == ""
        )
        fields = _wait_sacct_fields(
            connection, job_id, "JobID,State,User,Account,Partition,NodeList"
        )
        assert fields[0] == job_id
        assert fields[1].startswith("COMPLETED")
        assert fields[2] == slurm["PYTASK_LIVE_SLURM_USER"]
        assert fields[5].split(",")[0] in {"compute1", "compute2"}
    finally:
        if job_id:
            _cancel_quietly(connection, job_id)
        _run(connection, f"rm -rf {shlex.quote(work)}", check=False)
