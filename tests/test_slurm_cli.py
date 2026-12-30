from __future__ import annotations

import os
import stat
import subprocess
from datetime import datetime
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


def test_cli_submit_description_writes_unix_newlines(tmp_path):
    runner = Runner("123;cluster\n")
    client = SlurmCLI(runner=runner)
    client.JobSubmitDescription(
        name="example",
        script="#!/bin/sh\necho hello\n",
        working_directory=str(tmp_path),
        standard_output=str(tmp_path / "job.log"),
    )
    data = (tmp_path / "job.sh").read_bytes()
    assert data == b"#!/bin/sh\necho hello\n"
    assert b"\r\n" not in data
    if os.name == "posix":
        assert stat.S_IMODE((tmp_path / "job.sh").stat().st_mode) == 0o600


def test_cli_submit_description_supports_array_output_pattern_and_script_dir(
    tmp_path,
):
    runner = Runner("123;cluster\n", "124;cluster\n")
    client = SlurmCLI(runner=runner, timeout=4)
    output_dir = tmp_path / "outputs"
    script_dir = tmp_path / "script"
    output_dir.mkdir()
    script_dir.mkdir()
    pattern = str(output_dir / "array-%A_%a.log")
    description = client.JobSubmitDescription(
        name="example",
        script="#!/bin/sh\necho hello\n",
        working_directory=str(tmp_path),
        standard_output=pattern,
        expand_standard_output=True,
        script_directory=str(script_dir),
        array="1-2",
    )
    description.submit()
    args, _ = runner.calls[0]
    assert f"--output={pattern}" in args
    assert (script_dir / "job.sh").read_text(encoding="utf-8") == (
        "#!/bin/sh\necho hello\n"
    )
    assert not (output_dir / "job.sh").exists()
    literal = client.JobSubmitDescription(
        name="literal",
        script="#!/bin/sh\n",
        working_directory=str(tmp_path),
        standard_output=str(output_dir / "job-%A.log"),
    )
    literal.submit()
    args, _ = runner.calls[1]
    assert f"--output={output_dir / 'job-%%A.log'}" in args


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX symlinks")
def test_cli_submit_description_does_not_follow_symlinked_script(tmp_path):
    victim = tmp_path / "victim"
    victim.write_text("safe")
    script = tmp_path / "job.sh"
    script.symlink_to(victim)
    client = SlurmCLI(runner=Runner("123;cluster\n"))
    client.JobSubmitDescription(
        name="example",
        script="#!/bin/sh\necho safe\n",
        working_directory=str(tmp_path),
        standard_output=str(tmp_path / "job.log"),
    )
    assert not script.is_symlink()
    assert victim.read_text() == "safe"
    assert script.read_text() == "#!/bin/sh\necho safe\n"
    assert stat.S_IMODE(script.stat().st_mode) == 0o600


@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX symlinks")
def test_cli_submit_description_rejects_symlinked_standard_output(tmp_path):
    victim = tmp_path / "victim"
    victim.write_text("safe")
    output_dir = tmp_path / "out"
    output_dir.mkdir()
    output = output_dir / "job.log"
    output.symlink_to(victim)
    client = SlurmCLI(runner=Runner("123;cluster\n"))
    with pytest.raises(ValueError, match="symlink"):
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(tmp_path),
            standard_output=str(output),
        )
    assert victim.read_text() == "safe"
    assert not (output_dir / "job.sh").exists()
    assert not list(output_dir.glob(".job.sh.*.tmp"))


def test_cli_submit_description_cleans_temp_file_on_replace_failure(tmp_path):
    (tmp_path / "job.sh").mkdir()
    client = SlurmCLI(runner=Runner("123;cluster\n"))
    with pytest.raises((IsADirectoryError, PermissionError)):
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(tmp_path),
            standard_output=str(tmp_path / "job.log"),
        )
    assert not list(tmp_path.glob(".job.sh.*.tmp"))
    assert (tmp_path / "job.sh").is_dir()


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


def test_cli_submit_classification_ignores_command_path_and_unknown_errors(tmp_path):
    directory = tmp_path / "socket-paths"
    directory.mkdir()
    rejected = SimpleNamespace(
        returncode=1, stdout="", stderr="sbatch: error: Invalid partition"
    )
    client = SlurmCLI(runner=Runner(rejected))
    with pytest.raises(SlurmSubmissionError, match="Invalid partition"):
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(directory),
            standard_output=str(directory / "job.log"),
        ).submit()
    unexpected = SimpleNamespace(
        returncode=1,
        stdout="",
        stderr="sbatch: error: unrecognized controller failure",
    )
    client = SlurmCLI(runner=Runner(unexpected))
    with pytest.raises(SlurmCommandError) as caught:
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(directory),
            standard_output=str(directory / "job.log"),
        ).submit()
    assert not isinstance(caught.value, SlurmSubmissionError)


@pytest.mark.parametrize(
    "stderr",
    [
        "sbatch: error: Access/permission denied for job submission",
        (
            "sbatch: error: Batch job submission failed: "
            "Job violates accounting/QOS policy"
        ),
        "sbatch: error: Batch job submission failed: Invalid account or partition",
    ],
)
def test_cli_submit_classifies_permanent_failures_as_definite(tmp_path, stderr):
    rejected = SimpleNamespace(returncode=1, stdout="", stderr=stderr)
    client = SlurmCLI(runner=Runner(rejected))
    with pytest.raises(SlurmSubmissionError):
        client.JobSubmitDescription(
            name="example",
            script="#!/bin/sh\n",
            working_directory=str(tmp_path),
            standard_output=str(tmp_path / "job.log"),
        ).submit()


def test_cli_submit_keeps_ambiguous_network_failures_uncertain(tmp_path):
    for stderr in (
        (
            "sbatch: error: Batch job submission failed: "
            "Socket timed out on send/recv operation"
        ),
        "sbatch: error: Batch job submission failed: Error in RPC",
        "sbatch: error: Batch job submission failed: Zero Bytes were transmitted",
        "sbatch: error: Batch job submission failed: Protocol error",
        "sbatch: error: Batch job submission failed: site policy rejected",
    ):
        client = SlurmCLI(
            runner=Runner(SimpleNamespace(returncode=1, stdout="", stderr=stderr))
        )
        with pytest.raises(SlurmCommandError) as caught:
            client.JobSubmitDescription(
                name="example",
                script="#!/bin/sh\n",
                working_directory=str(tmp_path),
                standard_output=str(tmp_path / "job.log"),
            ).submit()
        assert not isinstance(caught.value, SlurmSubmissionError)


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


def test_cli_accounting_array_elements_and_array_cancel():
    runner = Runner(
        "100|COMPLETED|2024-01-01T00:00:00|wave\n"
        "100_1|COMPLETED|2024-01-01T00:00:00|wave\n"
        "100_2|FAILED|2024-01-01T00:00:00|wave\n"
        "100_1.batch|COMPLETED|2024-01-01T00:00:00|wave\n",
        "",
    )
    client = SlurmCLI(runner=runner)
    rows = client.db.Jobs.load(client.db.JobFilter(ids=[100]))
    assert rows[100].state == "COMPLETED"
    assert rows[100].array_id is None
    assert rows["100_1"].array_id == 100
    assert rows["100_1"].array_task_id == 1
    assert rows["100_2"].state == "FAILED"
    assert "100_1.batch" not in rows
    client.Job("100_2").cancel()
    assert runner.calls[-1][0] == ["scancel", "100_2"]


def test_cli_missing_id_fallback_keeps_array_rows():
    failure = SimpleNamespace(
        returncode=1,
        stdout="",
        stderr="slurm_load_jobs error: Invalid job id specified",
    )
    fallback = "12|12|N/A|RUNNING|None|job\n123_1|123|1|RUNNING|None|wave\n"
    runner = Runner(failure, fallback)
    client = SlurmCLI(runner=runner, user="tester")
    rows = client.Jobs.load(ids=[12, 123])
    assert set(rows) == {12, "123_1"}
    assert rows["123_1"].array_id == 123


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


def test_cli_accounting_query_chunks_ids_and_names():
    ids = list(range(1, 106))
    names = [(index, f"job-{index}") for index in range(105)]
    outputs = [
        "".join(
            f"{number}|COMPLETED|2024-01-01T00:00:00|job-{number}\n" for number in chunk
        )
        for chunk in (ids[:100], ids[100:])
    ]
    outputs.extend(
        "".join(
            f"{2000 + index}|FAILED|2024-01-01T00:00:00|{name}\n"
            for index, name in chunk
        )
        for chunk in (names[:100], names[100:])
    )
    runner = Runner(*outputs)
    client = SlurmCLI(runner=runner)
    rows = client.db.Jobs.load(
        client.db.JobFilter(ids=ids, names=[name for _, name in names])
    )
    assert len(runner.calls) == 4
    arguments = [call[0] for call in runner.calls]
    assert [arg.split("=", 1)[0] for arg in (args[-1] for args in arguments)] == [
        "--jobs",
        "--jobs",
        "--name",
        "--name",
    ]
    for args in arguments:
        query = args[-1].split("=", 1)[1]
        assert len(query.split(",")) <= 100
    assert set(range(1, 106)) <= set(rows)
    assert set(range(2000, 2105)) <= set(rows)


def test_cli_accounting_chunk_failure_is_not_silent():
    failure = SimpleNamespace(returncode=1, stdout="", stderr="accounting down")
    runner = Runner(
        "1|COMPLETED|2024-01-01T00:00:00|job-1\n",
        failure,
    )
    client = SlurmCLI(runner=runner)
    with pytest.raises(SlurmCommandError, match="accounting down"):
        client.db.Jobs.load(client.db.JobFilter(ids=list(range(1, 102))))
    assert len(runner.calls) == 2


def test_cli_accounting_parses_timezone_aware_submit_time():
    runner = Runner("12|COMPLETED|2024-01-01T00:00:00+02:00|job\n")
    client = SlurmCLI(runner=runner)
    rows = client.db.Jobs.load(client.db.JobFilter(ids=[12]))
    assert (
        rows[12].submit_time
        == datetime.fromisoformat("2024-01-01T00:00:00+02:00").timestamp()
    )


def test_cli_parsers_preserve_delimiters_in_names():
    runner = Runner(
        "12|12|N/A|RUNNING|None|job|name\n",
        "12|COMPLETED|2024-01-01T00:00:00|job|name\n",
    )
    client = SlurmCLI(runner=runner)
    assert client.Jobs.load()[12].name == "job|name"
    rows = client.db.Jobs.load(client.db.JobFilter(ids=[12]))
    assert rows[12].name == "job|name"
