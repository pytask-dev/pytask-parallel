from __future__ import annotations

import subprocess
from types import SimpleNamespace

import pytest

from pytask_parallel.slurm_cli import SlurmCLI
from pytask_parallel.slurm_cli import SlurmCommandError


class Runner:
    def __init__(self, *outputs):
        self.outputs = list(outputs)
        self.calls = []

    def __call__(self, args, **kwargs):
        self.calls.append((list(args), kwargs))
        output = self.outputs.pop(0)
        if isinstance(output, BaseException):
            raise output
        if isinstance(output, str):
            return SimpleNamespace(returncode=0, stdout=output, stderr="")
        return output


def test_cli_load_jobs_and_cancel():
    runner = Runner(
        "12|job-a|PENDING|Resources\n34|job-b|RUNNING|None\nignored|bad\n",
        "34|job-b|RUNNING|None\n",
        "",
    )
    client = SlurmCLI(runner=runner, user="tester", timeout=5)
    jobs = client.Jobs.load()
    assert set(jobs) == {12, 34}
    assert jobs[12].state == "PENDING"
    assert jobs[12].state_reason == "Resources"
    assert jobs[34].state_reason is None
    args, kwargs = runner.calls[0]
    assert args[:4] == ["squeue", "--noheader", "--format=%i|%j|%T|%r", "--states=all"]
    assert "--user=tester" in args
    assert kwargs["timeout"] == 5

    assert client.Job.load(34).name == "job-b"
    client.Job(34).cancel()
    assert runner.calls[-1][0] == ["scancel", "34"]


def test_cli_command_failure_and_timeout():
    failure = SimpleNamespace(returncode=1, stdout="", stderr="controller unavailable")
    client = SlurmCLI(runner=Runner(failure), timeout=2)
    with pytest.raises(SlurmCommandError, match="controller unavailable"):
        client.Jobs.load()
    timeout = subprocess.TimeoutExpired(["squeue"], 2)
    client = SlurmCLI(runner=Runner(timeout), timeout=2)
    with pytest.raises(SlurmCommandError, match="timed out"):
        client.Jobs.load()


def test_cli_submit_description(tmp_path):
    runner = Runner("123;cluster\n")
    client = SlurmCLI(runner=runner, timeout=4)
    description = client.JobSubmitDescription(
        name="example",
        script="#!/bin/sh\necho hello\n",
        working_directory=str(tmp_path),
        standard_output=str(tmp_path / "job.log"),
        environment={"PATH": "/bin"},
        is_requeueable=False,
        partitions="debug",
        account="acct",
        qos="normal",
        time_limit="00:05:00",
        cpus_per_task=3,
        memory_per_node="2M",
        gpus=1,
    )
    assert description.submit() == 123
    assert (tmp_path / "job.sh").read_text(encoding="utf-8") == (
        "#!/bin/sh\necho hello\n"
    )
    args, kwargs = runner.calls[0]
    assert args[0] == "sbatch"
    assert "--parsable" in args
    assert "--job-name=example" in args
    assert f"--chdir={tmp_path}" in args
    assert f"--output={tmp_path / 'job.log'}" in args
    assert "--export=ALL" in args
    assert "--no-requeue" in args
    assert "--partition=debug" in args
    assert "--account=acct" in args
    assert "--qos=normal" in args
    assert "--time=00:05:00" in args
    assert "--cpus-per-task=3" in args
    assert "--mem=2M" in args
    assert "--gpus=1" in args
    assert args[-1] == str(tmp_path / "job.sh")
    assert kwargs["env"] == {"PATH": "/bin"}
    assert kwargs["timeout"] == 4


def test_cli_submit_invalid_response(tmp_path):
    client = SlurmCLI(runner=Runner("not-an-id\n"))
    with pytest.raises(SlurmCommandError, match="Invalid sbatch response"):
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(tmp_path),
            standard_output=str(tmp_path / "job.log"),
        ).submit()
    client = SlurmCLI(runner=Runner(""))
    with pytest.raises(SlurmCommandError, match="no job ID"):
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(tmp_path),
            standard_output=str(tmp_path / "job.log"),
        ).submit()


def test_cli_accounting_query():
    runner = Runner(
        "123|job-a|COMPLETED|\n123.batch|step|RUNNING|\n456|job-b|CANCELLED by 1000|\n"
    )
    client = SlurmCLI(runner=runner)
    rows = client.db.Jobs.load(
        client.db.JobFilter(ids=[123, 456], names=["job-a", "job-b"], start_time=1000.0)
    )
    assert set(rows) == {123, 456}
    assert rows[123].state == "COMPLETED"
    assert rows[456].state == "CANCELLED"
    args, _ = runner.calls[0]
    assert args[:5] == [
        "sacct",
        "--noheader",
        "--parsable2",
        "--allocations",
        "--format=JobID,JobName,State",
    ]
    assert "--jobs=123,456" in args
    assert "--name=job-a,job-b" in args
    assert any(arg.startswith("--starttime=") for arg in args)
