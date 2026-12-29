from __future__ import annotations

import subprocess
from types import SimpleNamespace

import pytest

from pytask_parallel.slurm_cli import SlurmCLI
from pytask_parallel.slurm_cli import SlurmCommandError
from pytask_parallel.slurm_cli import SlurmSubmissionError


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
        "12|12|N/A|PENDING|Resources|job-a\n"
        "34|34|N/A|RUNNING|None|job-b\n"
        "ignored|bad\n",
        "34|34|N/A|RUNNING|None|job-b\n",
        "",
    )
    client = SlurmCLI(runner=runner, user="tester", timeout=5, cancel_timeout=1)
    jobs = client.Jobs.load()
    assert set(jobs) == {12, 34}
    assert jobs[12].state == "PENDING"
    assert jobs[12].state_reason == "Resources"
    assert jobs[34].state_reason is None
    assert jobs[34].array_id is None
    args, kwargs = runner.calls[0]
    assert args[:4] == [
        "squeue",
        "--noheader",
        "--format=%i|%F|%K|%T|%r|%j",
        "--states=all",
    ]
    assert "--user=tester" in args
    assert kwargs["timeout"] == 5

    job = client.Job.load(34)
    assert job is not None
    assert job.name == "job-b"
    assert runner.calls[1][0][-1] == "--jobs=34"
    assert "--user=tester" not in runner.calls[1][0]
    client.Job(34).cancel()
    assert runner.calls[-1][0] == ["scancel", "34"]
    assert runner.calls[-1][1]["timeout"] == 1


def test_cli_load_array_jobs():
    runner = Runner(
        "100_1|100|1|RUNNING|None|wave\n"
        "100_2|100|2|PENDING|Resources|wave\n"
        "100_[3-5%2]|100|3-5%2|PENDING|Resources|wave\n"
    )
    client = SlurmCLI(runner=runner)
    jobs = client.Jobs.load()
    assert jobs["100_1"].array_id == 100
    assert jobs["100_1"].array_task_id == 1
    assert jobs["100_1"].array_tasks_waiting is None
    assert jobs["100_2"].array_task_id == 2
    assert jobs["100_[3-5%2]"].array_id == 100
    assert jobs["100_[3-5%2]"].array_tasks_waiting == "3-5%2"


def test_cli_command_failure_and_timeout():
    failure = SimpleNamespace(returncode=1, stdout="", stderr="controller unavailable")
    client = SlurmCLI(runner=Runner(failure), timeout=2)
    with pytest.raises(SlurmCommandError, match="controller unavailable"):
        client.Jobs.load()
    timeout = subprocess.TimeoutExpired(["squeue"], 2)
    client = SlurmCLI(runner=Runner(timeout), timeout=2)
    with pytest.raises(SlurmCommandError, match="timed out"):
        client.Jobs.load()


def test_cli_missing_job_id_is_treated_as_absent():
    failure = SimpleNamespace(
        returncode=1,
        stdout="",
        stderr="slurm_load_jobs error: Invalid job id specified",
    )
    client = SlurmCLI(runner=Runner(failure))
    assert client.Jobs.load(ids=[123]) == {}
    fallback = "12|12|N/A|RUNNING|None|job\n"
    runner = Runner(failure, fallback)
    client = SlurmCLI(runner=runner, user="tester")
    rows = client.Jobs.load(ids=[12, 123])
    assert set(rows) == {12}
    assert "--user=tester" in runner.calls[1][0]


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
        array="1-2",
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
    assert "--array=1-2" in args
    assert args[-1] == str(tmp_path / "job.sh")
    assert kwargs["env"] == {"PATH": "/bin"}
    assert kwargs["timeout"] == 4


def test_cli_submit_failure_classification(tmp_path):
    rejected = SimpleNamespace(
        returncode=1, stdout="", stderr="sbatch: error: Invalid partition"
    )
    client = SlurmCLI(runner=Runner(rejected))
    with pytest.raises(SlurmSubmissionError, match="Invalid partition"):
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(tmp_path),
            standard_output=str(tmp_path / "job.log"),
        ).submit()
    network = SimpleNamespace(
        returncode=1, stdout="", stderr="Socket timed out on send/recv operation"
    )
    client = SlurmCLI(runner=Runner(network))
    with pytest.raises(SlurmCommandError) as caught:
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(tmp_path),
            standard_output=str(tmp_path / "job.log"),
        ).submit()
    assert not isinstance(caught.value, SlurmSubmissionError)
    missing = FileNotFoundError("sbatch")
    client = SlurmCLI(runner=Runner(missing))
    with pytest.raises(SlurmSubmissionError, match="sbatch"):
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(tmp_path),
            standard_output=str(tmp_path / "job.log"),
        ).submit()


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
        "123|COMPLETED|2024-01-01T00:00:00|job-a\n"
        "123.batch|RUNNING|2024-01-01T00:00:00|step\n"
        "456|CANCELLED by 1000|2024-01-01T00:00:00|job-b\n"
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
        "--format=JobID,State,Submit,JobName",
    ]
    assert "--jobs=123,456" in args
    assert "--name=job-a,job-b" in args
    assert any(arg.startswith("--starttime=") for arg in args)


def test_cli_parsers_preserve_delimiters_in_names():
    runner = Runner(
        "12|12|N/A|RUNNING|None|job|name\n",
        "12|COMPLETED|2024-01-01T00:00:00|job|name\n",
    )
    client = SlurmCLI(runner=runner)
    assert client.Jobs.load()[12].name == "job|name"
    rows = client.db.Jobs.load(client.db.JobFilter(ids=[12]))
    assert rows[12].name == "job|name"
