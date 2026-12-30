"""Run Slurm commands through timeout-bounded subprocesses."""

from __future__ import annotations

import getpass
import os
import re
import stat
import subprocess
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from pathlib import Path
from tempfile import mkstemp
from threading import Lock
from typing import TYPE_CHECKING
from typing import cast

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Mapping
    from collections.abc import Sequence

_DEFAULT_TIMEOUT = 60.0
_DEFAULT_CANCEL_TIMEOUT = 10.0
_SQUEUE_FORMAT = "%i|%F|%K|%T|%r|%j"
_SQUEUE_FIELD_COUNT = 6
_QUERY_CHUNK_SIZE = 100
_SACCT_FIELD_COUNT = 4
_EMPTY_VALUES = ("", "N/A", "None")
_OPTION_FLAGS = {
    "partitions": "--partition",
    "account": "--account",
    "qos": "--qos",
    "time_limit": "--time",
    "cpus_per_task": "--cpus-per-task",
    "memory_per_node": "--mem",
    "gpus": "--gpus",
    "array": "--array",
}


class SlurmCommandError(RuntimeError):
    """A Slurm command failed or timed out."""

    def __init__(  # noqa: PLR0913
        self,
        message: str,
        *,
        timed_out: bool = False,
        returncode: int | None = None,
        missing_command: bool = False,
        command: Sequence[str] | None = None,
        stdout: str = "",
        stderr: str = "",
    ) -> None:
        super().__init__(message)
        self.timed_out = timed_out
        self.returncode = returncode
        self.missing_command = missing_command
        self.command = tuple(command) if command is not None else ()
        self.stdout = stdout
        self.stderr = stderr


class SlurmSubmissionError(SlurmCommandError):
    """The submission command definitely did not queue a job."""


_AMBIGUOUS_SUBMIT_ERRORS = (
    "socket",
    "connection",
    "controller",
    "network",
    "rpc",
    "timed out",
    "unable to contact",
    "send/recv",
    "slurm_load",
    "reset by peer",
    "broken pipe",
    "unreachable",
    "temporarily unavailable",
    "service unavailable",
    "max wait time",
    "zero bytes",
    "protocol error",
)
_DEFINITE_SUBMIT_ERRORS = (
    "invalid partition",
    "invalid account",
    "invalid qos",
    "invalid time",
    "invalid job",
    "invalid option",
    "invalid argument",
    "invalid node",
    "invalid feature",
    "invalid reservation",
    "invalid constraint",
    "invalid dependency",
    "invalid array",
    "invalid memory",
    "invalid mem",
    "invalid cpu",
    "invalid gres",
    "invalid gpu",
    "invalid filesystem",
    "invalid name",
    "not permitted",
    "not allowed",
    "access/permission denied",
    "permission denied",
    "job violates",
    "accounting/qos",
    "quota",
    "exceeds",
    "exceed limit",
    "maxsubmit",
    "unable to read script",
    "script is not executable",
    "no such file or directory",
    "does not exist",
    "not found",
    "unable to create job",
    "unable to open",
    "failed to open",
    "cannot open",
    "unsupported",
    "malformed",
)


def _submission_failure_is_definite(error: SlurmCommandError) -> bool:
    if error.missing_command:
        return True
    if error.timed_out or error.returncode is None or error.returncode <= 0:
        return False
    output = "\n".join(text for text in (error.stderr, error.stdout) if text).casefold()
    if not output.strip():
        return False
    if any(marker in output for marker in _AMBIGUOUS_SUBMIT_ERRORS):
        return False
    return any(pattern in output for pattern in _DEFINITE_SUBMIT_ERRORS)


def _is_missing_job_error(error: Exception) -> bool:
    return "invalid job id" in str(error).casefold()


@dataclass(frozen=True)
class SlurmJobInfo:
    """State fields read from a Slurm controller or accounting row."""

    name: str
    state: str
    state_reason: str | None = None
    array_id: int | None = None
    array_task_id: int | None = None
    array_tasks_waiting: str | None = None
    submit_time: float | None = None


class SlurmJobFilter:
    """Selected fields for a Slurm accounting query."""

    def __init__(
        self,
        *,
        ids: Sequence[int] = (),
        names: Sequence[str] = (),
        start_time: float | None = None,
    ) -> None:
        self.ids = tuple(ids)
        self.names = tuple(names)
        self.start_time = start_time


def _parse_squeue(output: str) -> dict[int | str, SlurmJobInfo]:
    jobs: dict[int | str, SlurmJobInfo] = {}
    for line in output.splitlines():
        parts = line.split("|", _SQUEUE_FIELD_COUNT - 1)
        if len(parts) != _SQUEUE_FIELD_COUNT:
            continue
        raw_id, raw_array_id, raw_index, state, reason, name = (
            *(part.strip() for part in parts[:5]),
            parts[5],
        )
        is_array = "_" in raw_id or (
            raw_array_id not in _EMPTY_VALUES and raw_array_id != raw_id
        )
        array_id = None
        array_task_id = None
        array_tasks_waiting = None
        if is_array:
            base = raw_array_id if raw_array_id.isdecimal() else raw_id.split("_")[0]
            array_id = int(base) if base.isdecimal() else None
            suffix = (
                raw_id.split("_", 1)[1].strip("[]")
                if "_" in raw_id
                else raw_index.strip("[]")
            )
            if suffix.isdecimal():
                array_task_id = int(suffix)
            else:
                array_tasks_waiting = suffix or None
            key: int | str = raw_id
        else:
            try:
                key = int(raw_id)
            except ValueError:
                continue
        pending_reason = (
            reason if state == "PENDING" and reason not in _EMPTY_VALUES else None
        )
        jobs[key] = SlurmJobInfo(
            name,
            state,
            pending_reason or None,
            array_id,
            array_task_id,
            array_tasks_waiting,
        )
    return jobs


def _parse_sacct(output: str) -> dict[int | str, SlurmJobInfo]:
    jobs: dict[int | str, SlurmJobInfo] = {}
    for line in output.splitlines():
        parts = line.split("|", _SACCT_FIELD_COUNT - 1)
        if len(parts) < _SACCT_FIELD_COUNT:
            continue
        raw_id = parts[0].strip()
        raw_state = parts[1].strip()
        raw_time = parts[2].strip()
        name = parts[3]
        submit_time = None
        with suppress(ValueError):
            submit_time = datetime.fromisoformat(raw_time).timestamp()
        base, separator, suffix = raw_id.partition("_")
        if not base.isdecimal():
            continue
        array_task_id = None
        if separator:
            if not suffix.isdecimal():
                continue
            array_task_id = int(suffix)
        number = int(base)
        state = raw_state.split()[0].rstrip("+") if raw_state else ""
        if state:
            key: int | str = raw_id if array_task_id is not None else number
            jobs[key] = SlurmJobInfo(
                name,
                state,
                submit_time=submit_time,
                array_id=number if array_task_id is not None else None,
                array_task_id=array_task_id,
            )
    return jobs


class SlurmCLI:
    """Execute Slurm commands without holding the Python GIL during waits."""

    def __init__(
        self,
        timeout: float = _DEFAULT_TIMEOUT,
        *,
        cancel_timeout: float = _DEFAULT_CANCEL_TIMEOUT,
        runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
        user: str | None = None,
    ) -> None:
        self.timeout = timeout
        self.cancel_timeout = cancel_timeout
        self.user = user or getpass.getuser()
        self._runner = runner or subprocess.run
        self.Jobs: _JobsAPI = _JobsAPI(self)
        self.Job: _JobAPI = _JobAPI(self)
        self.db: SlurmDatabase = SlurmDatabase(self)
        self.JobSubmitDescription: Callable[..., JobSubmitDescription] = partial(
            JobSubmitDescription, self
        )

    def _execute(
        self,
        args: Sequence[str],
        *,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
    ) -> str:
        command = list(args)
        command_timeout = self.timeout if timeout is None else timeout
        try:
            completed = self._runner(
                command,
                capture_output=True,
                text=True,
                check=False,
                timeout=command_timeout,
                env=env,
            )
        except subprocess.TimeoutExpired as error:
            msg = (
                f"Slurm command timed out after {command_timeout}s: {' '.join(command)}"
            )
            raise SlurmCommandError(msg, timed_out=True, command=command) from error
        except OSError as error:
            msg = f"Cannot execute Slurm command {command[0]!r}: {error}"
            raise SlurmCommandError(
                msg, missing_command=True, command=command
            ) from error
        if completed.returncode != 0:
            stderr = completed.stderr or ""
            stdout = completed.stdout or ""
            detail = (stderr or stdout).strip()
            msg = (
                f"Slurm command failed with status {completed.returncode}: "
                f"{' '.join(command)}"
            )
            if detail:
                msg += f": {detail}"
            raise SlurmCommandError(
                msg,
                returncode=completed.returncode,
                command=command,
                stdout=stdout,
                stderr=stderr,
            )
        return completed.stdout or ""

    def _load_jobs(
        self,
        *,
        ids: Sequence[int] | None = None,
        names: Sequence[str] | None = None,
    ) -> dict[int | str, SlurmJobInfo]:
        jobs: dict[int | str, SlurmJobInfo] = {}
        if ids is not None or names is not None:
            if ids:
                unique_ids = sorted(set(ids))
                for start in range(0, len(unique_ids), _QUERY_CHUNK_SIZE):
                    chunk = unique_ids[start : start + _QUERY_CHUNK_SIZE]
                    jobs.update(self._load_job_ids(chunk))
            if names:
                unique_names = sorted(set(names))
                for start in range(0, len(unique_names), _QUERY_CHUNK_SIZE):
                    chunk = unique_names[start : start + _QUERY_CHUNK_SIZE]
                    output = self._execute(
                        [
                            "squeue",
                            "--noheader",
                            f"--format={_SQUEUE_FORMAT}",
                            "--states=all",
                            f"--user={self.user}",
                            f"--name={','.join(chunk)}",
                        ]
                    )
                    jobs.update(_parse_squeue(output))
            return jobs
        output = self._execute(
            [
                "squeue",
                "--noheader",
                f"--format={_SQUEUE_FORMAT}",
                "--states=all",
                f"--user={self.user}",
            ]
        )
        return _parse_squeue(output)

    def _load_job_ids(self, chunk: list[int]) -> dict[int | str, SlurmJobInfo]:
        try:
            output = self._execute(
                [
                    "squeue",
                    "--noheader",
                    f"--format={_SQUEUE_FORMAT}",
                    "--states=all",
                    f"--jobs={','.join(str(number) for number in chunk)}",
                ]
            )
        except SlurmCommandError as error:
            if not _is_missing_job_error(error):
                raise
            if len(chunk) == 1:
                return {}
            output = self._execute(
                [
                    "squeue",
                    "--noheader",
                    f"--format={_SQUEUE_FORMAT}",
                    "--states=all",
                    f"--user={self.user}",
                ]
            )
            requested = set(chunk)
            return {
                key: row
                for key, row in _parse_squeue(output).items()
                if (isinstance(key, int) and key in requested)
                or (row.array_id is not None and row.array_id in requested)
            }
        return _parse_squeue(output)

    def _load_job(self, number: int) -> SlurmJobInfo | None:
        return self._load_jobs(ids=[number]).get(number)

    def _cancel_job(self, number: int | str) -> None:
        self._execute(["scancel", str(number)], timeout=self.cancel_timeout)


class _JobsAPI:
    def __init__(self, client: SlurmCLI) -> None:
        self._client = client

    def load(
        self,
        *,
        ids: Sequence[int] | None = None,
        names: Sequence[str] | None = None,
    ) -> dict[int | str, SlurmJobInfo]:
        return self._client._load_jobs(ids=ids, names=names)  # noqa: SLF001


class _JobAPI:
    def __init__(self, client: SlurmCLI) -> None:
        self._client = client

    def load(self, number: int) -> SlurmJobInfo | None:
        return self._client._load_job(number)  # noqa: SLF001

    def __call__(self, number: int | str) -> _JobHandle:
        return _JobHandle(self._client, number)


class _JobHandle:
    def __init__(self, client: SlurmCLI, number: int | str) -> None:
        self._client = client
        self.number = number

    def cancel(self) -> None:
        self._client._cancel_job(self.number)  # noqa: SLF001


class JobSubmitDescription:
    """Translate a submission description into an sbatch command."""

    def __init__(self, client: SlurmCLI, **kwargs: object) -> None:
        self.client = client
        self.name = str(kwargs.pop("name", ""))
        self.script = str(kwargs.pop("script", ""))
        self.working_directory = str(kwargs.pop("working_directory", ""))
        self.standard_output = str(kwargs.pop("standard_output", ""))
        self.expand_standard_output = bool(kwargs.pop("expand_standard_output", False))
        script_directory = kwargs.pop("script_directory", None)
        environment = cast("Mapping[str, str] | None", kwargs.pop("environment", None))
        self.environment = dict(environment) if environment is not None else None
        self.is_requeueable = bool(kwargs.pop("is_requeueable", True))
        self.options = dict(kwargs)
        for key in self.options:
            if key not in _OPTION_FLAGS:
                msg = f"Unsupported Slurm submission option {key!r}."
                raise ValueError(msg)
        if self.standard_output and Path(self.standard_output).is_symlink():
            msg = f"Slurm standard_output must not be a symlink: {self.standard_output}"
            raise ValueError(msg)
        if script_directory is None:
            script_path = (
                Path(self.standard_output).parent
                if self.standard_output
                else Path(self.working_directory or ".")
            )
        else:
            script_path = Path(str(script_directory))
        self.script_path = script_path / "job.sh"
        self._write_script()

    def _validate_script_fd(self, fd: int) -> None:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            msg = f"Slurm job script is not a regular file: {self.script_path}"
            raise RuntimeError(msg)
        if hasattr(os, "geteuid") and info.st_uid != os.geteuid():
            msg = (
                f"Slurm job script is not owned by the current user: {self.script_path}"
            )
            raise RuntimeError(msg)

    def _write_script(self) -> None:
        fd = -1
        temp_path: Path | None = None
        try:
            fd, name = mkstemp(
                prefix=".job.sh.", suffix=".tmp", dir=self.script_path.parent
            )
            temp_path = Path(name)
            self._validate_script_fd(fd)
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
                fd = -1
                stream.write(self.script)
                stream.flush()
                os.fsync(stream.fileno())
            temp_path.replace(self.script_path)
        except BaseException:
            if fd >= 0:
                os.close(fd)
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)
            raise

    def submit(self) -> int:
        """Submit the prepared batch script and return its Slurm job ID."""
        args = [
            "sbatch",
            "--parsable",
            f"--job-name={self.name}",
            f"--chdir={self.working_directory}",
            "--export=ALL",
        ]
        if self.standard_output:
            output = self.standard_output
            if not self.expand_standard_output:
                output = output.replace("%", "%%")
            args.append(f"--output={output}")
        args.append("--requeue" if self.is_requeueable else "--no-requeue")
        for key, value in self.options.items():
            if value is not None:
                args.append(f"{_OPTION_FLAGS[key]}={value}")
        args.append(str(self.script_path))
        try:
            output = self.client._execute(args, env=self.environment)  # noqa: SLF001
        except SlurmCommandError as error:
            if _submission_failure_is_definite(error):
                raise SlurmSubmissionError(
                    str(error),
                    timed_out=error.timed_out,
                    returncode=error.returncode,
                    missing_command=error.missing_command,
                    command=error.command,
                    stdout=error.stdout,
                    stderr=error.stderr,
                ) from error
            raise
        for line in output.splitlines():
            token = line.strip()
            if not token:
                continue
            raw_id = token.split(";", 1)[0].strip()
            try:
                return int(raw_id)
            except ValueError as error:
                msg = f"Invalid sbatch response: {token!r}"
                raise SlurmCommandError(msg) from error
        msg = "sbatch returned no job ID."
        raise SlurmCommandError(msg)


class SlurmDatabase:
    """Minimal accounting API backed by sacct."""

    JobFilter = SlurmJobFilter

    def __init__(self, client: SlurmCLI) -> None:
        self._client = client
        self.Jobs: _AccountingJobsAPI = _AccountingJobsAPI(client)


class _AccountingJobsAPI:
    def __init__(self, client: SlurmCLI) -> None:
        self._client = client

    def load(
        self, job_filter: SlurmJobFilter | None = None
    ) -> dict[int | str, SlurmJobInfo]:
        """Load accounting rows, chunking large ID or name filters.

        Small combined filters are passed to one ``sacct`` query. If either
        list exceeds the chunk size, IDs and names are queried separately in
        chunks and the parsed rows are merged by numeric job ID.
        """
        ids = tuple(dict.fromkeys(job_filter.ids)) if job_filter is not None else ()
        names = tuple(dict.fromkeys(job_filter.names)) if job_filter is not None else ()
        start_time = job_filter.start_time if job_filter is not None else None
        if len(ids) <= _QUERY_CHUNK_SIZE and len(names) <= _QUERY_CHUNK_SIZE:
            return self._load_chunk(ids, names, start_time)
        jobs: dict[int | str, SlurmJobInfo] = {}
        if ids:
            for start in range(0, len(ids), _QUERY_CHUNK_SIZE):
                chunk = ids[start : start + _QUERY_CHUNK_SIZE]
                jobs.update(self._load_chunk(chunk, (), start_time))
        if names:
            for start in range(0, len(names), _QUERY_CHUNK_SIZE):
                chunk = names[start : start + _QUERY_CHUNK_SIZE]
                jobs.update(self._load_chunk((), chunk, start_time))
        return jobs

    def _load_chunk(
        self,
        ids: Sequence[int],
        names: Sequence[str],
        start_time: float | None,
    ) -> dict[int | str, SlurmJobInfo]:
        args = [
            "sacct",
            "--noheader",
            "--parsable2",
            "--allocations",
            "--format=JobID,State,Submit,JobName",
        ]
        if ids:
            args.append(f"--jobs={','.join(str(number) for number in ids)}")
        if names:
            args.append(f"--name={','.join(names)}")
        if start_time is not None:
            start = datetime.fromtimestamp(start_time)  # noqa: DTZ006
            args.append(f"--starttime={start.strftime('%Y-%m-%dT%H:%M:%S')}")
        output = self._client._execute(args)  # noqa: SLF001
        return _parse_sacct(output)


# Process-wide client configuration shared by all Slurm routes.
SLURM_RPC = Lock()
_SLURM_CLIENT: SlurmCLI | None = None
_SLURM_COMMAND_TIMEOUT = 60.0
_SLURM_CANCEL_TIMEOUT = 10.0


def configure_slurm_timeouts(command_timeout: float, cancel_timeout: float) -> None:
    """Configure timeouts for the process-wide Slurm CLI client."""
    global _SLURM_COMMAND_TIMEOUT, _SLURM_CANCEL_TIMEOUT  # noqa: PLW0603
    with SLURM_RPC:
        _SLURM_COMMAND_TIMEOUT = command_timeout
        _SLURM_CANCEL_TIMEOUT = cancel_timeout
        if _SLURM_CLIENT is not None:
            _SLURM_CLIENT.timeout = command_timeout
            _SLURM_CLIENT.cancel_timeout = cancel_timeout


def reset_slurm_client() -> None:
    """Reset process-wide Slurm CLI configuration after a build."""
    global _SLURM_CLIENT, _SLURM_COMMAND_TIMEOUT, _SLURM_CANCEL_TIMEOUT  # noqa: PLW0603
    with SLURM_RPC:
        _SLURM_CLIENT = None
        _SLURM_COMMAND_TIMEOUT = 60.0
        _SLURM_CANCEL_TIMEOUT = 10.0


def _get_slurm_client() -> SlurmCLI:
    global _SLURM_CLIENT  # noqa: PLW0603
    if _SLURM_CLIENT is None:
        _SLURM_CLIENT = SlurmCLI(
            timeout=_SLURM_COMMAND_TIMEOUT,
            cancel_timeout=_SLURM_CANCEL_TIMEOUT,
        )
    return _SLURM_CLIENT


def get_slurm_client() -> SlurmCLI:
    """Return the process-wide Slurm CLI client."""
    return _get_slurm_client()


def _get_slurm_db() -> SlurmDatabase:
    return _get_slurm_client().db


def get_slurm_db() -> SlurmDatabase:
    """Return the accounting database through the process-wide client."""
    return _get_slurm_db()


def normalize_job_name(name: str) -> str:
    """Normalize a Slurm job name for controller comparisons."""
    return name.casefold().replace(" ", "_")


def same_job_name(expected: str | None, actual: str | None) -> bool:
    """Compare Slurm job names using the controller's normalization."""
    if not expected:
        return True
    return actual is not None and normalize_job_name(expected) == normalize_job_name(
        actual
    )


def make_job_name(directory_name: str, task_name: str) -> str:
    """Create a unique, bounded Slurm job name for one staged task."""
    safe_task = re.sub(r"[^A-Za-z0-9_.-]+", "_", task_name).strip("_") or "task"
    return f"pytask-{directory_name}-{safe_task}"[:120]


# Backwards-compatible aliases for module-private helper names.
_normalize_job_name = normalize_job_name
_same_job_name = same_job_name
_make_job_name = make_job_name
