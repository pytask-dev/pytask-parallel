"""Persistent isolated worker protocol over private job files."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import traceback
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

import cloudpickle

from pytask_parallel.executors.isolated.protocol import WorkerFailure
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.bootstrap import initialize_worker
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.serialization import serialize_argument

if TYPE_CHECKING:
    from pytask import PTask
    from pytask import TaskWorker

_REQUESTS = "requests"
_RESULTS = "results"
_READY = "ready"
_STARTUP_ERROR = "startup-error"
_STOP = "stop"
_POLL_INTERVAL = 0.01


def initialize_worker_directory(directory: Path, bootstrap: WorkerBootstrap) -> None:
    """Create private protocol directories and write the bootstrap header."""
    (directory / _REQUESTS).mkdir(mode=0o700)
    (directory / _RESULTS).mkdir(mode=0o700)
    bootstrap.write(directory)


def write_request(
    directory: Path,
    request_id: str,
    worker: TaskWorker,
    bootstrap: WorkerBootstrap,
    argument: PTask,
) -> None:
    """Atomically publish one invocation for an initialized worker process."""
    invocation = WorkerInvocation(worker, bootstrap.runtime_id)
    payload = serialize_argument(argument)
    _atomic_dump(directory / _REQUESTS / request_id, (invocation, payload))


def request_stop(directory: Path) -> None:
    """Ask an idle persistent worker to exit."""
    _atomic_write_text(directory / _STOP, "stop\n")


def read_startup_failure(directory: Path) -> WorkerFailure:
    """Read a structured initialization failure from a worker directory."""
    try:
        raw = (directory / _STARTUP_ERROR).read_text(encoding="utf-8")
        data = json.loads(raw)
        return WorkerFailure(
            error_type=str(data.get("error_type", "RuntimeError")),
            message=str(data.get("message", "")),
            traceback=str(data.get("traceback", "")),
        )
    except (OSError, ValueError, AttributeError) as error:
        return WorkerFailure(
            error_type=type(error).__name__,
            message=str(error),
            traceback="",
        )


def _atomic_write_text(path: Path, text: str) -> None:
    fd, temporary_name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        temporary_path.replace(path)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise


def _atomic_dump(path: Path, value: object) -> None:
    fd, temporary_name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as stream:
            cloudpickle.dump(value, stream)
            stream.flush()
            os.fsync(stream.fileno())
        temporary_path.replace(path)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise


def _next_request(directory: Path) -> Path | None:
    try:
        entries = sorted(directory.iterdir(), key=lambda entry: entry.name)
    except OSError:
        return None
    for entry in entries:
        if not entry.name.startswith(".") and entry.is_file():
            return entry
    return None


def _write_startup_failure(directory: Path, error: BaseException) -> None:
    data = {
        "error_type": type(error).__name__,
        "message": str(error),
        "traceback": traceback.format_exc(),
    }
    with suppress(OSError):
        _atomic_write_text(
            directory / _STARTUP_ERROR, json.dumps(data, ensure_ascii=False)
        )


def _claim_request(requests: Path, request: Path) -> Path | None:
    """Claim a request file atomically so failed cleanup cannot replay it."""
    claimed = requests / f".processing-{request.name}"
    for attempt in range(20):
        try:
            request.replace(claimed)
        except FileNotFoundError:
            return None
        except PermissionError:
            if attempt == 19:  # noqa: PLR2004
                raise
            time.sleep(0.02)
        else:
            return claimed
    return None


def _serve(directory: Path) -> bool:  # noqa: C901
    requests = directory / _REQUESTS
    results = directory / _RESULTS
    stop_path = directory / _STOP
    while True:
        request = _next_request(requests)
        if request is None:
            if stop_path.is_file():
                return True
            time.sleep(_POLL_INTERVAL)
            continue
        request_id = request.name
        try:
            claimed = _claim_request(requests, request)
        except OSError as error:
            failure = WorkerFailure(
                error_type=type(error).__name__,
                message=f"Could not claim worker request: {error}",
                traceback=traceback.format_exc(),
            )
            _publish_failure(results, request_id, failure)
            return False
        if claimed is None:
            continue
        try:
            try:
                for attempt in range(20):
                    try:
                        with claimed.open("rb") as stream:
                            invocation, argument = cloudpickle.load(stream)
                    except PermissionError:
                        if attempt == 19:  # noqa: PLR2004
                            raise
                        time.sleep(0.02)
                        continue
                    else:
                        break
                response = invocation(argument)
            except BaseException as error:  # noqa: BLE001
                failure = WorkerFailure(
                    error_type=type(error).__name__,
                    message=str(error),
                    traceback=traceback.format_exc(),
                )
                _publish_failure(results, request_id, failure)
                return False
            try:
                _atomic_dump(results / request_id, response)
            except BaseException as error:  # noqa: BLE001
                failure = WorkerFailure(
                    error_type=type(error).__name__,
                    message=str(error),
                    traceback=traceback.format_exc(),
                )
                _publish_failure(results, request_id, failure)
                return False
        finally:
            with suppress(OSError):
                claimed.unlink()


def _publish_failure(
    results: Path,
    request_id: str,
    failure: WorkerFailure,
) -> None:
    """Publish a structured protocol failure for the request."""
    with suppress(BaseException):
        _atomic_dump(results / request_id, failure)


def run(directory: Path) -> None:
    """Initialize once, announce readiness, then serve requests sequentially."""
    directory = directory.resolve()
    try:
        bootstrap = WorkerBootstrap.read(directory)
        initialize_worker(bootstrap)
    except BaseException as error:
        _write_startup_failure(directory, error)
        raise
    _atomic_write_text(directory / _READY, json.dumps({"pid": os.getpid()}))
    _serve(directory)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
