"""Run tasks in a bounded pool of persistent isolated interpreter processes."""

from __future__ import annotations

import getpass
import math
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import asdict
from dataclasses import dataclass
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from uuid import uuid4

import cloudpickle
from pytask import TaskResult

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.runner import _terminate_process_tree
from pytask_parallel.environments.runner import tail_file
from pytask_parallel.environments.types import digest_json
from pytask_parallel.executors.isolated.protocol import WorkerFailure
from pytask_parallel.executors.isolated.worker import initialize_worker_directory
from pytask_parallel.executors.isolated.worker import read_startup_failure
from pytask_parallel.executors.isolated.worker import request_stop
from pytask_parallel.executors.isolated.worker import write_request
from pytask_parallel.workers.bootstrap import ProcessLaunch
from pytask_parallel.workers.bootstrap import _is_live_entry
from pytask_parallel.workers.bootstrap import _removal_roots
from pytask_parallel.workers.bootstrap import plan_launch

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Mapping

    from pytask import PTask
    from pytask import TaskWorker

    from pytask_parallel.environments.manager import RuntimeHandle

_POLL_INTERVAL = 0.01
_MAX_LOG_TAIL = 20
_GRACEFUL_STOP_TIMEOUT = 10.0
_WORKER_STARTUP_TIMEOUT = 30.0


def _validate_startup_timeout(value: object) -> float:
    """Validate a positive finite worker startup timeout in seconds."""
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        msg = f"Expected startup_timeout to be a positive number, got {value!r}."
        raise ValueError(msg)
    return float(value)


@dataclass(eq=False)
class _WorkerSlot:
    """One owned isolated worker process and its private directory."""

    identity: str
    directory: Path
    process: subprocess.Popen[str] | None = None
    dead: bool = False


@dataclass(frozen=True)
class _Outcome:
    """A task result plus whether its worker process must be discarded."""

    result: TaskResult
    discard: bool = False


class _Job:
    """Mutable state for one queued task submission."""

    def __init__(self, task: PTask, argument: PTask) -> None:
        self.task = task
        self.argument = argument
        self.future: _IsolatedFuture | None = None
        self.cancelled = False
        self.settled = False
        self.slot: _WorkerSlot | None = None
        self.request_id: str | None = None
        self.cancel_event = threading.Event()


class _IsolatedFuture(Future[TaskResult]):
    """A future whose cancellation stops or discards the worker process."""

    def __init__(self, backend: IsolatedBackend, job: _Job) -> None:
        super().__init__()
        self._backend = backend
        self._job = job

    def cancel(self) -> bool:
        """Cancel queued work or terminate the running worker process."""
        if self.done() or not self._backend._request_cancel(self._job):  # noqa: SLF001
            return False
        return super().cancel()


class IsolatedBackend:
    """Run tasks sequentially in persistent, runtime-compatible workers."""

    def __init__(
        self,
        handle: RuntimeHandle | None,
        root: os.PathLike[str] | str,
        worker: TaskWorker,
        limit: int,
        startup_timeout: float = _WORKER_STARTUP_TIMEOUT,
    ) -> None:
        if limit < 1:
            msg = "Isolated executor requires at least one worker."
            raise ValueError(msg)
        self.handle = handle
        self.root = Path(root)
        self.worker = worker
        self.limit = limit
        self.startup_timeout = _validate_startup_timeout(startup_timeout)
        self._condition = threading.Condition()
        self._launch: ProcessLaunch | None = None
        self._identity: str | None = None
        self._image_root: Path | None = None
        self._idle: list[_WorkerSlot] = []
        self._slots: set[_WorkerSlot] = set()
        self._threads: set[threading.Thread] = set()
        self._pending_spawns = 0
        self._cleanup_failures: list[str] = []
        self._closed = False
        self._shutdown_started = False
        self._shutdown_done = False

    def initialize(self) -> None:
        """Prepare the runtime and plan the isolated worker launch."""
        runtime = self.handle.prepare() if self.handle is not None else None
        image_root = (
            Path(runtime.environment.root)
            if runtime is not None and runtime.environment.provider == "image"
            else None
        )
        launch = plan_launch(runtime, self.root, os.environ)
        if runtime is None:
            root = str(self.root)
            if root not in launch.bootstrap.import_paths:
                bootstrap = replace(
                    launch.bootstrap,
                    import_paths=(root, *launch.bootstrap.import_paths),
                )
                launch = replace(launch, bootstrap=bootstrap)
        identity = digest_json((launch.bootstrap.runtime_id, asdict(self.worker)))
        with self._condition:
            if self._closed:
                msg = "Cannot initialize a closed isolated executor."
                raise RuntimeError(msg)
            self._launch = launch
            self._identity = identity
            self._image_root = image_root

    def submit(self, task: PTask, argument: PTask) -> Future[TaskResult]:
        """Queue one task and return a cancellable future."""
        job = _Job(task, argument)
        future = _IsolatedFuture(self, job)
        job.future = future
        with self._condition:
            if self._closed:
                msg = "Cannot submit to a closed isolated executor."
                raise RuntimeError(msg)
            if self._launch is None:
                msg = "Isolated executor was not initialized before submission."
                raise RuntimeError(msg)
            thread = threading.Thread(
                target=self._run_job,
                args=(job,),
                name=f"pytask-isolated-{uuid4().hex[:8]}",
                daemon=False,
            )
            self._threads.add(thread)
            try:
                thread.start()
            except BaseException:
                self._threads.discard(thread)
                raise
        return future

    def shutdown(self) -> None:
        """Drain submitted work, stop owned processes and remove job files."""
        with self._condition:
            if self._shutdown_done:
                return
            self._closed = True
            if self._shutdown_started:
                while not self._shutdown_done:
                    self._condition.wait()
                return
            self._shutdown_started = True
            threads = list(self._threads)
        try:
            for thread in threads:
                if thread is not threading.current_thread():
                    thread.join()
            with self._condition:
                slots = list(self._slots)
                self._slots.clear()
                self._idle.clear()
            for slot in slots:
                slot.dead = True
            self._stop_slots_gracefully(slots)
        finally:
            with self._condition:
                self._shutdown_done = True
                self._condition.notify_all()

    def _stop_slots_gracefully(  # noqa: C901
        self, slots: list[_WorkerSlot]
    ) -> None:
        with self._condition:
            failures = list(self._cleanup_failures)
            self._cleanup_failures.clear()
        pending = [
            slot
            for slot in slots
            if slot.process is not None and slot.process.poll() is None
        ]
        for slot in pending:
            try:
                request_stop(slot.directory)
            except OSError as error:
                pid = slot.process.pid if slot.process is not None else "?"
                failures.append(
                    f"worker pid {pid}: could not request graceful stop: {error}"
                )
        deadline = time.monotonic() + _GRACEFUL_STOP_TIMEOUT
        remaining = pending
        while remaining and time.monotonic() < deadline:
            time.sleep(_POLL_INTERVAL)
            remaining = [
                slot
                for slot in remaining
                if slot.process is not None and slot.process.poll() is None
            ]
        for slot in slots:
            pid = slot.process.pid if slot.process is not None else "?"
            if slot.process is not None and slot.process.poll() is None:
                _stop_process(slot.process)
                if slot in pending:
                    failures.append(
                        f"worker pid {pid} did not stop within "
                        f"{_GRACEFUL_STOP_TIMEOUT:g} seconds; terminated"
                    )
            elif slot.process is not None:
                with suppress(OSError, subprocess.TimeoutExpired):
                    slot.process.wait(timeout=5)
                if slot in pending and slot.process.returncode not in (0, None):
                    failures.append(
                        f"worker pid {pid} exited with code "
                        f"{slot.process.returncode} during teardown"
                    )
            try:
                _remove_tree(slot.directory)
            except Exception as error:  # noqa: BLE001
                failures.append(
                    f"worker pid {pid}: could not remove job directory "
                    f"{slot.directory}: {error}"
                )
        if failures:
            msg = "Isolated worker teardown failed:\n\n" + "\n\n".join(failures)
            raise RuntimeError(msg)

    def _launch_or_raise(self) -> ProcessLaunch:
        launch = self._launch
        if launch is None:
            msg = "Isolated executor is not initialized."
            raise RuntimeError(msg)
        return launch

    def _request_cancel(self, job: _Job) -> bool:
        with self._condition:
            if job.settled or job.cancelled:
                return False
            job.cancelled = True
            job.cancel_event.set()
            slot = job.slot
            request_id = job.request_id
            self._condition.notify_all()
        if slot is not None:
            process = slot.process
            if process is not None and process.poll() is None:
                _stop_process(process)
            if request_id is not None:
                with suppress(OSError):
                    (slot.directory / "requests" / request_id).unlink()
        return True

    def _settle(
        self,
        job: _Job,
        *,
        result: TaskResult | None = None,
        error: BaseException | None = None,
    ) -> None:
        with self._condition:
            if job.settled or job.cancelled:
                return
            job.settled = True
            self._condition.notify_all()
        future = job.future
        if future is None:
            return
        if error is not None:
            future.set_exception(error)
        elif result is not None:
            future.set_result(result)

    def _run_job(self, job: _Job) -> None:  # noqa: PLR0911
        slot: _WorkerSlot | None = None
        keep_slot = False
        try:
            with self._condition:
                if job.cancelled:
                    return
            try:
                slot = self._acquire_slot(job)
            except BaseException as error:  # noqa: BLE001
                self._settle(job, error=error)
                return
            if slot is None:
                return
            request_id = uuid4().hex
            with self._condition:
                if job.cancelled:
                    return
                job.slot = slot
                job.request_id = request_id
            try:
                launch = self._launch_or_raise()
                write_request(
                    slot.directory,
                    request_id,
                    self.worker,
                    launch.bootstrap,
                    job.argument,
                )
            except BaseException as error:  # noqa: BLE001
                self._settle(job, error=error)
                return
            try:
                outcome = self._wait_for_result(job, slot, request_id)
            except BaseException as error:  # noqa: BLE001
                self._settle(job, error=error)
                return
            if outcome is None:
                return
            keep_slot = not outcome.discard
            self._settle(job, result=outcome.result)
        finally:
            if slot is not None:
                self._release_slot(slot, discard=not keep_slot or job.cancelled)
            with self._condition:
                self._threads.discard(threading.current_thread())
                self._condition.notify_all()

    def _record_cleanup_failure(self, message: str) -> None:
        with self._condition:
            self._cleanup_failures.append(message)

    def _acquire_slot(  # noqa: C901, PLR0912, PLR0915
        self, job: _Job
    ) -> _WorkerSlot | None:
        while True:
            dead: list[_WorkerSlot] = []
            chosen: _WorkerSlot | None = None
            reserved = False
            with self._condition:
                while True:
                    if job.cancelled:
                        return None
                    if self._closed:
                        msg = "Isolated executor was closed before a worker started."
                        raise RuntimeError(msg)
                    while self._idle:
                        candidate = self._idle.pop()
                        if candidate.identity == self._identity and (
                            self._process_alive(candidate)
                        ):
                            chosen = candidate
                            break
                        self._slots.discard(candidate)
                        candidate.dead = True
                        dead.append(candidate)
                    if chosen is not None:
                        job.slot = chosen
                        break
                    if len(self._slots) + self._pending_spawns < self.limit:
                        self._pending_spawns += 1
                        reserved = True
                        break
                    self._condition.wait()
            for slot in dead:
                _stop_process(slot.process)
                try:
                    _remove_tree(slot.directory)
                except Exception as error:  # noqa: BLE001
                    self._record_cleanup_failure(
                        f"worker job directory {slot.directory} cleanup failed: {error}"
                    )
            dead.clear()
            if chosen is not None:
                return chosen
            if not reserved:
                continue

            directory: Path | None = None
            try:
                directory = Path(tempfile.mkdtemp(prefix="pytask-isolated-"))
                _secure_directory(directory)
            except BaseException:
                if directory is not None:
                    try:
                        _remove_tree(directory)
                    except Exception as cleanup_error:  # noqa: BLE001
                        self._record_cleanup_failure(
                            f"worker job directory {directory} cleanup failed "
                            f"after provisioning error: {cleanup_error}"
                        )
                with self._condition:
                    self._pending_spawns -= 1
                    self._condition.notify_all()
                raise

            spawn_slot: _WorkerSlot | None = None
            with self._condition:
                self._pending_spawns -= 1
                if not job.cancelled and not self._closed:
                    spawn_slot = _WorkerSlot(
                        identity=self._identity or "",
                        directory=directory,
                    )
                    self._slots.add(spawn_slot)
                    job.slot = spawn_slot
                self._condition.notify_all()
            if spawn_slot is None:
                try:
                    _remove_tree(directory)
                except Exception as cleanup_error:  # noqa: BLE001
                    self._record_cleanup_failure(
                        f"worker job directory {directory} cleanup failed: "
                        f"{cleanup_error}"
                    )
                if job.cancelled:
                    return None
                msg = "Isolated executor was closed before a worker started."
                raise RuntimeError(msg)

            try:
                started = self._spawn_worker(spawn_slot, job)
            except BaseException as error:
                with self._condition:
                    self._slots.discard(spawn_slot)
                    spawn_slot.dead = True
                    job.slot = None
                    self._condition.notify_all()
                _stop_process(spawn_slot.process)
                try:
                    _remove_tree(spawn_slot.directory)
                except Exception as cleanup_error:  # noqa: BLE001
                    self._record_cleanup_failure(
                        f"worker job directory {spawn_slot.directory} cleanup "
                        f"failed: {cleanup_error}"
                    )
                    error.add_note(
                        f"Isolated worker directory cleanup also failed: "
                        f"{cleanup_error}"
                    )
                raise
            if not started or job.cancelled:
                with self._condition:
                    self._slots.discard(spawn_slot)
                    spawn_slot.dead = True
                    job.slot = None
                    self._condition.notify_all()
                _stop_process(spawn_slot.process)
                try:
                    _remove_tree(spawn_slot.directory)
                except Exception as cleanup_error:  # noqa: BLE001
                    self._record_cleanup_failure(
                        f"worker job directory {spawn_slot.directory} cleanup "
                        f"failed: {cleanup_error}"
                    )
                if job.cancelled:
                    return None
            else:
                return spawn_slot

    def _spawn_worker(self, slot: _WorkerSlot, job: _Job) -> bool:
        launch = self._launch_or_raise()
        try:
            initialize_worker_directory(slot.directory, launch.bootstrap)
        except OSError as error:
            msg = "Could not create the private directory for an isolated worker."
            code = "PYTASK-ENV-190"
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details=f"{type(error).__name__}: {error}",
                remediation="Check temporary directory permissions and disk space.",
            ) from error
        prefix = _worker_launch_prefix(
            launch.argv_prefix, slot.directory, self._image_root
        )
        command = (
            *prefix,
            "-P",
            "-m",
            "pytask_parallel.executors.isolated.worker",
            str(slot.directory),
        )
        log_path = slot.directory / "worker.log"
        popen_kwargs: dict[str, Any] = {
            "cwd": str(slot.directory),
            "env": _worker_environment(launch, slot.directory),
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.DEVNULL,
            "shell": False,
        }
        if sys.platform == "win32":
            popen_kwargs["creationflags"] = getattr(
                subprocess, "CREATE_NEW_PROCESS_GROUP", 0
            )
        else:
            popen_kwargs["start_new_session"] = True
        executable = command[0]
        try:
            with log_path.open("wb") as log_stream:
                popen_kwargs["stderr"] = log_stream
                process = subprocess.Popen(  # noqa: S603
                    command, **popen_kwargs
                )
        except OSError as error:
            msg = f"Could not start the isolated worker interpreter {executable!r}."
            code = "PYTASK-ENV-140"
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details=f"{type(error).__name__}: {error}",
                remediation=(
                    "Run `pytask` with the prepared environment available or set "
                    "environment = 'existing'."
                ),
            ) from error
        slot.process = process
        return self._wait_for_worker(slot, job)

    def _wait_for_worker(self, slot: _WorkerSlot, job: _Job) -> bool:
        directory = slot.directory
        ready_path = directory / "ready"
        error_path = directory / "startup-error"
        deadline = time.monotonic() + self.startup_timeout
        while True:
            if job.cancel_event.is_set():
                return False
            if ready_path.is_file():
                return True
            if error_path.is_file():
                self._raise_startup_failure(slot, read_startup_failure(directory))
            process = slot.process
            code = process.poll() if process is not None else None
            if code is not None:
                if ready_path.is_file():
                    return True
                if error_path.is_file():
                    self._raise_startup_failure(slot, read_startup_failure(directory))
                log_text = tail_file(directory / "worker.log", _MAX_LOG_TAIL)
                msg = f"Isolated worker exited with code {code} before becoming ready."
                error_code = "PYTASK-ENV-190"
                raise ProvisioningError(
                    error_code,
                    msg,
                    phase="activate",
                    details=(log_text or "The worker produced no startup output."),
                    remediation=(
                        "Ensure the prepared environment contains pytask, "
                        "pytask-parallel and cloudpickle, or use "
                        "environment = 'existing'."
                    ),
                )
            if time.monotonic() >= deadline:
                log_text = tail_file(directory / "worker.log", _MAX_LOG_TAIL)
                msg = (
                    "Isolated worker did not become ready within "
                    f"{self.startup_timeout:g} seconds."
                )
                error_code = "PYTASK-ENV-190"
                raise ProvisioningError(
                    error_code,
                    msg,
                    phase="activate",
                    details=(log_text or "The worker produced no startup output."),
                    remediation=(
                        "Increase startup_timeout, verify the prepared environment "
                        "interpreter and packages, or use environment = 'existing'."
                    ),
                )
            job.cancel_event.wait(_POLL_INTERVAL)

    def _raise_startup_failure(self, slot: _WorkerSlot, failure: WorkerFailure) -> None:
        log_text = tail_file(slot.directory / "worker.log", _MAX_LOG_TAIL)
        details = failure.traceback or failure.message
        if log_text:
            details = f"{details}\nWorker output:\n{log_text}"
        msg = (
            "Isolated worker failed to initialize: "
            f"{failure.error_type}: {failure.message}"
        )
        code = "PYTASK-ENV-190"
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            details=details,
            remediation=(
                "Ensure the prepared environment contains compatible pytask, "
                "pytask-parallel and cloudpickle packages, or use "
                "environment = 'existing'."
            ),
        )

    def _wait_for_result(
        self, job: _Job, slot: _WorkerSlot, request_id: str
    ) -> _Outcome | None:
        result_path = slot.directory / "results" / request_id
        request_path = slot.directory / "requests" / request_id
        while True:
            if job.cancelled:
                with suppress(OSError):
                    request_path.unlink()
                return None
            if result_path.is_file():
                outcome = self._read_result(job, slot, result_path)
                with suppress(OSError):
                    result_path.unlink()
                    request_path.unlink()
                return outcome
            process = slot.process
            if process is None:
                return _crash_outcome(
                    job.task,
                    "Isolated worker has no running process.",
                    "",
                )
            code = process.poll()
            if code is not None:
                if result_path.is_file():
                    outcome = self._read_result(job, slot, result_path)
                    with suppress(OSError):
                        result_path.unlink()
                        request_path.unlink()
                    return outcome
                log_text = tail_file(slot.directory / "worker.log", _MAX_LOG_TAIL)
                return _crash_outcome(
                    job.task,
                    (
                        f"Isolated worker exited with code {code} before "
                        "producing a result."
                    ),
                    log_text,
                )
            job.cancel_event.wait(_POLL_INTERVAL)

    def _read_result(self, job: _Job, slot: _WorkerSlot, result_path: Path) -> _Outcome:
        log_text = tail_file(slot.directory / "worker.log", _MAX_LOG_TAIL)
        value: object = None
        for attempt in range(20):
            try:
                with result_path.open("rb") as stream:
                    value = cloudpickle.load(stream)
            except PermissionError as error:
                if attempt == 19:  # noqa: PLR2004
                    msg = (
                        "Could not read the result from an isolated worker: "
                        f"{type(error).__name__}: {error}"
                    )
                    return _crash_outcome(job.task, msg, log_text)
                time.sleep(0.02)
                continue
            except Exception as error:  # noqa: BLE001
                msg = (
                    "Could not decode the result from an isolated worker: "
                    f"{type(error).__name__}: {error}"
                )
                return _crash_outcome(job.task, msg, log_text)
            else:
                break
        if isinstance(value, WorkerFailure):
            error = RuntimeError(
                value.message
                if value.error_type == "RuntimeError"
                else f"{value.error_type}: {value.message}"
            )
            result = TaskResult(
                carry_over_products=None,
                warning_reports=[],
                exc_info=(RuntimeError, error, value.traceback or None),
                stdout="",
                stderr=log_text,
            )
            return _Outcome(result=result, discard=True)
        if not isinstance(value, TaskResult):
            msg = (
                "Isolated worker returned an invalid result type: "
                f"{type(value).__name__}."
            )
            return _crash_outcome(job.task, msg, log_text)
        process = slot.process
        alive = process is not None and process.poll() is None
        return _Outcome(result=value, discard=not alive)

    def _release_slot(self, slot: _WorkerSlot, *, discard: bool) -> None:
        if not discard and self._process_alive(slot):
            with self._condition:
                if slot in self._slots and not slot.dead:
                    self._idle.append(slot)
                    self._condition.notify_all()
                    return
        with self._condition:
            self._slots.discard(slot)
            if slot in self._idle:
                self._idle.remove(slot)
            slot.dead = True
            self._condition.notify_all()
        _stop_process(slot.process)
        try:
            _remove_tree(slot.directory)
        except Exception as error:  # noqa: BLE001
            self._record_cleanup_failure(
                f"worker job directory {slot.directory} cleanup failed: {error}"
            )

    @staticmethod
    def _process_alive(slot: _WorkerSlot) -> bool:
        process = slot.process
        return not slot.dead and process is not None and process.poll() is None


def _crash_outcome(task: PTask, message: str, log_text: str) -> _Outcome:
    error = RuntimeError(f"{message} (task {task.name!r})")
    result = TaskResult(
        carry_over_products=None,
        warning_reports=[],
        exc_info=(RuntimeError, error, None),
        stdout="",
        stderr=log_text,
    )
    return _Outcome(result=result, discard=True)


def _merge_environment(
    base: Mapping[str, str], delta: Mapping[str, str]
) -> dict[str, str]:
    merged = dict(base)
    if sys.platform == "win32":
        lookup = {key.upper(): key for key in merged}
        for key, value in delta.items():
            existing = lookup.get(key.upper())
            if existing is not None and existing != key:
                merged.pop(existing, None)
            merged[key] = value
            lookup[key.upper()] = key
        return merged
    merged.update(delta)
    return merged


def _normalized_worker_path(value: str | Path, base: Path) -> str:
    path = Path(value)
    if not path.is_absolute():
        path = base / path
    try:
        resolved = path.resolve()
    except (OSError, RuntimeError):
        resolved = Path(os.path.abspath(str(path)))  # noqa: PTH100 - lexical fallback
    return os.path.normcase(str(resolved))


def _worker_environment(  # noqa: C901
    launch: ProcessLaunch, directory: Path
) -> dict[str, str]:
    """Keep project import roots out of the interpreter's startup search path."""
    environment = _merge_environment(os.environ, launch.environment)
    bootstrap = launch.bootstrap
    if bootstrap.replace_paths:
        return environment
    working_directory = Path(bootstrap.working_directory)
    exact_removals = {
        _normalized_worker_path(path, working_directory)
        for path in bootstrap.import_paths
    }
    live_exact, live_subtrees, protected = _removal_roots(
        bootstrap.source_map, bootstrap.import_paths, working_directory
    )
    if not exact_removals and not live_exact and not live_subtrees:
        return environment
    for key in [name for name in environment if name.upper() == "PYTHONPATH"]:
        raw = environment.pop(key)
        if not raw:
            continue
        kept: list[str] = []
        for entry in raw.split(os.pathsep):
            if not entry:
                continue
            if (live_exact or live_subtrees) and not Path(entry).is_absolute():
                continue
            normalized = _normalized_worker_path(entry, directory)
            if normalized in exact_removals:
                continue
            if _is_live_entry(normalized, live_exact, live_subtrees, protected):
                continue
            kept.append(entry)
        if kept:
            environment[key] = os.pathsep.join(kept)
    return environment


def _worker_launch_prefix(
    prefix: tuple[str, ...], directory: Path, image_root: Path | None
) -> tuple[str, ...]:
    """Add the worker job directory to an image container's bind mounts."""
    if image_root is None:
        return prefix
    mount = str(directory)
    if os.name != "nt" and (":" in mount or "," in mount):
        msg = f"Cannot bind isolated job directory containing ':' or ',': {mount}"
        code = "PYTASK-ENV-191"
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            remediation="Use a temporary directory path without Apptainer delimiters.",
        )
    image = str(image_root)
    if len(prefix) < 2 or prefix[-2] != image:  # noqa: PLR2004
        msg = "Image worker activation does not reference its prepared image."
        code = "PYTASK-ENV-191"
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            remediation="Reprepare the image environment.",
        )
    return (*prefix[:-2], "--bind", f"{mount}:{mount}", *prefix[-2:])


def _secure_directory(path: Path) -> None:
    code = "PYTASK-ENV-190"
    remediation = (
        "Check ownership and permissions of the temporary directory, or set "
        "TMPDIR to a private writable location."
    )
    if os.name == "posix":
        try:
            path.chmod(0o700)
        except OSError as error:
            msg = f"Could not restrict permissions on isolated worker directory {path}."
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details=f"{type(error).__name__}: {error}",
                remediation=remediation,
            ) from error
        return
    if sys.platform == "win32":
        user = os.environ.get("USERNAME")
        if not user:
            try:
                user = getpass.getuser()
            except Exception:  # noqa: BLE001
                user = None
        try:
            icacls = shutil.which("icacls")
        except Exception as error:
            msg = (
                f"Could not locate icacls to restrict isolated worker directory {path}."
            )
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details=f"{type(error).__name__}: {error}",
                remediation=remediation,
            ) from error
        if not user or icacls is None:
            missing = "USERNAME" if not user else "icacls"
            msg = (
                f"Could not restrict access to isolated worker directory {path}: "
                f"{missing} is unavailable."
            )
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details=f"{missing} is required to apply private directory ACLs.",
                remediation=(
                    "Ensure icacls is on PATH and USERNAME is set, or point the "
                    "temporary directory to a private writable location."
                ),
            )
        try:
            completed = subprocess.run(  # noqa: S603
                [
                    icacls,
                    str(path),
                    "/inheritance:r",
                    "/grant:r",
                    f"{user}:(OI)(CI)F",
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=False,
                timeout=10,
            )
        except Exception as error:
            msg = f"Could not run icacls to restrict isolated worker directory {path}."
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details=f"{type(error).__name__}: {error}",
                remediation=remediation,
            ) from error
        if completed.returncode != 0:
            output = "\n".join(
                part.strip()
                for part in (completed.stdout, completed.stderr)
                if part and part.strip()
            )
            msg = (
                f"icacls failed with exit code {completed.returncode} while "
                f"restricting isolated worker directory {path}."
            )
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details=output or "icacls produced no output.",
                remediation=(
                    "Check that the current user owns the temporary directory and "
                    "can modify its ACLs."
                ),
            )
        return
    msg = (
        f"Cannot restrict access to isolated worker directory {path} on "
        f"unsupported platform {sys.platform!r}."
    )
    raise ProvisioningError(
        code,
        msg,
        phase="activate",
        details="Private worker directories require POSIX permissions or Windows ACLs.",
        remediation=remediation,
    )


def _handle_remove_error(
    func: Callable[[str], object], path: str, _exc: object
) -> None:
    try:
        Path(path).chmod(0o700)
    except OSError:
        return
    with suppress(OSError):
        func(path)


def _remove_tree(path: Path) -> None:
    last_error: BaseException | None = None
    for attempt in range(20):
        if not path.exists():
            return
        try:
            if sys.version_info >= (3, 12):
                shutil.rmtree(path, onexc=_handle_remove_error)
            else:
                shutil.rmtree(path, onerror=_handle_remove_error)
        except FileNotFoundError:
            return
        except OSError as error:
            last_error = error
        if not path.exists():
            return
        if attempt < 19:  # noqa: PLR2004
            time.sleep(0.05)
    msg = f"Could not remove isolated job directory {path} after 20 attempts."
    if last_error is not None:
        msg = f"{msg} Last error: {type(last_error).__name__}: {last_error}"
    raise RuntimeError(msg) from last_error


def _stop_process(process: subprocess.Popen[str] | None) -> None:
    if process is None:
        return
    _terminate_process_tree(process)
    if process.poll() is None:
        with suppress(OSError):
            process.kill()
    with suppress(OSError, subprocess.TimeoutExpired):
        process.wait(timeout=5)
