"""Run experimental tasks on a Dask SSH cluster with shared storage."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import shlex
import shutil
from collections.abc import Mapping
from contextlib import ExitStack
from contextlib import suppress
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from uuid import uuid4

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.types import digest_json
from pytask_parallel.executors.dask.backend import DaskSubmission
from pytask_parallel.executors.dask.worker import BOOTSTRAP_ENV
from pytask_parallel.executors.dask.worker import ENV_FILE_ENV
from pytask_parallel.executors.dask.worker import PATH_PREFIXES_ENV
from pytask_parallel.executors.dask.worker import PRELOAD_MODULE
from pytask_parallel.executors.dask.worker import STATUS_ENV
from pytask_parallel.executors.dask.worker import encode_bootstrap
from pytask_parallel.executors.dask.worker import verify_worker
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation

if TYPE_CHECKING:
    from pytask import TaskWorker

    from pytask_parallel.environments.manager import PreparedRuntime
    from pytask_parallel.environments.manager import RuntimeHandle

_DEFAULT_WORKER_START_TIMEOUT = 60.0
_MIN_HOSTS = 2
_MIN_PRINTABLE = 32
_CODE_DISTRIBUTED = "PYTASK-DASK-SSH-001"
_CODE_ASYNCSSH = "PYTASK-DASK-SSH-002"
_CODE_STARTUP = "PYTASK-DASK-SSH-003"
_CODE_VERIFY = "PYTASK-DASK-SSH-004"
_CODE_ACTIVATE = "PYTASK-DASK-SSH-005"

_START_HINT = (
    "Verify SSH access with connect_options, that asyncssh is installed, that "
    "remote_python exists and is executable on every host, and that the shared "
    "project and store paths are visible at the same absolute paths. Install "
    "pytask, pytask-parallel, cloudpickle and distributed in the remote "
    "environment."
)


def validate_hosts(value: object) -> tuple[str, ...]:
    """Validate scheduler and worker hostnames without contacting them."""
    if not isinstance(value, (list, tuple)):
        msg = (
            "Dask SSH hosts must be a list of host strings with the scheduler host "
            "first and at least one worker host after it."
        )
        raise ValueError(msg)  # noqa: TRY004
    if len(value) < _MIN_HOSTS:
        msg = (
            "Dask SSH hosts must include a scheduler host and at least one worker "
            "host, for example ['login1', 'node1']."
        )
        raise ValueError(msg)
    hosts: list[str] = []
    for host in value:
        if (
            not isinstance(host, str)
            or not host
            or host.strip() != host
            or any(character.isspace() for character in host)
        ):
            msg = "Each Dask SSH host must be a nonempty string without whitespace."
            raise ValueError(msg)
        hosts.append(host)
    return tuple(hosts)


def validate_connect_options(
    value: object, hosts: tuple[str, ...]
) -> dict[str, Any] | list[dict[str, Any]]:
    """Validate asyncssh connection options for the configured hosts."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, (list, tuple)):
        if len(value) != len(hosts):
            msg = (
                f"Dask SSH connect_options list length {len(value)} must match "
                f"hosts length {len(hosts)}."
            )
            raise ValueError(msg)
        if not all(isinstance(item, dict) for item in value):
            msg = "Each Dask SSH connect_options entry must be a dict."
            raise ValueError(msg)
        return [dict(item) for item in value]
    msg = "Dask SSH connect_options must be a dict or a list of dicts matching hosts."
    raise ValueError(msg)


def validate_remote_python(
    value: object, hosts: tuple[str, ...]
) -> str | list[str] | None:
    """Validate a shared or per-host remote Python executable."""
    if value is None:
        return None

    def check(item: object, label: str) -> str:
        if not isinstance(item, str) or not item or not item.strip():
            msg = f"{label} must be a nonempty string."
            raise ValueError(msg)
        if any(ord(character) < _MIN_PRINTABLE for character in item) or "\x7f" in item:
            msg = f"{label} must not contain control characters."
            raise ValueError(msg)
        if item.startswith("~"):
            msg = (
                f"{label} must be an absolute remote path or command name; '~' "
                "is not expanded on remote hosts."
            )
            raise ValueError(msg)
        return item

    if isinstance(value, str):
        return check(value, "Dask SSH remote_python")
    if isinstance(value, (list, tuple)):
        if len(value) != len(hosts):
            msg = (
                f"Dask SSH remote_python list length {len(value)} must match "
                f"hosts length {len(hosts)}."
            )
            raise ValueError(msg)
        return [
            check(item, f"Dask SSH remote_python entry for {host!r}")
            for item, host in zip(value, hosts, strict=True)
        ]
    msg = (
        "Dask SSH remote_python must be a nonempty string or a list of strings "
        "matching hosts."
    )
    raise ValueError(msg)


def validate_worker_options(  # noqa: C901, PLR0912
    value: object,
) -> dict[str, Any]:
    """Validate worker options before passing them through SSHCluster."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        msg = "Dask SSH worker_options must be a dict."
        raise ValueError(msg)  # noqa: TRY004
    options = dict(value)
    if "n_workers" in options:
        msg = (
            "Set Dask SSH n_workers on the executor, not in worker_options; it "
            "controls both total worker count and admission."
        )
        raise ValueError(msg)
    env = options.get("env")
    if env is not None:
        if not isinstance(env, dict) or not all(
            isinstance(key, str) and key and isinstance(item, str)
            for key, item in env.items()
        ):
            msg = (
                "Dask SSH worker_options.env must be a dict of nonempty string keys "
                "and string values."
            )
            raise ValueError(msg)
        options["env"] = dict(env)
    preload = options.get("preload")
    if preload is not None:
        if isinstance(preload, str):
            if not preload:
                msg = "Dask SSH worker_options.preload must not be empty."
                raise ValueError(msg)
        elif not (
            isinstance(preload, (list, tuple))
            and preload
            and all(isinstance(item, str) and item for item in preload)
        ):
            msg = (
                "Dask SSH worker_options.preload must be a nonempty string or a "
                "list of nonempty strings."
            )
            raise ValueError(msg)
        else:
            options["preload"] = list(preload)
    argv = options.get("preload_argv")
    if argv is not None:
        valid_flat = isinstance(argv, (list, tuple)) and all(
            isinstance(item, str) for item in argv
        )
        valid_nested = isinstance(argv, (list, tuple)) and all(
            isinstance(item, (list, tuple))
            and all(isinstance(token, str) for token in item)
            for item in argv
        )
        if not (valid_flat or valid_nested):
            msg = (
                "Dask SSH worker_options.preload_argv must be a list of strings or "
                "a list of argument lists."
            )
            raise ValueError(msg)
        options["preload_argv"] = [
            list(item) if isinstance(item, (list, tuple)) else item for item in argv
        ]
    if options.get("preload_argv") and options.get("preload") is None:
        msg = "Dask SSH worker_options.preload_argv requires preload."
        raise ValueError(msg)
    preloads = options.get("preload")
    preload_argv = options.get("preload_argv")
    if (
        isinstance(preloads, (list, tuple))
        and isinstance(preload_argv, (list, tuple))
        and preload_argv
        and isinstance(preload_argv[0], list)
        and len(preloads) != len(preload_argv)
    ):
        msg = (
            "Dask SSH worker_options.preload_argv must have one argument list per "
            "preload module."
        )
        raise ValueError(msg)
    if (
        isinstance(preloads, str)
        and isinstance(preload_argv, (list, tuple))
        and preload_argv
        and isinstance(preload_argv[0], list)
        and len(preload_argv) != 1
    ):
        msg = (
            "Dask SSH worker_options.preload_argv must have one argument list when "
            "preload is a single module."
        )
        raise ValueError(msg)
    try:
        json.dumps(options)
    except (TypeError, ValueError) as error:
        msg = "Dask SSH worker_options must be JSON-serializable for SSHCluster."
        raise ValueError(msg) from error
    return options


def validate_scheduler_options(value: object) -> dict[str, Any]:
    """Validate scheduler options before passing them through SSHCluster."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        msg = "Dask SSH scheduler_options must be a dict."
        raise ValueError(msg)  # noqa: TRY004
    options = dict(value)
    try:
        json.dumps(options)
    except (TypeError, ValueError) as error:
        msg = "Dask SSH scheduler_options must be JSON-serializable for SSHCluster."
        raise ValueError(msg) from error
    return options


def validate_worker_class(value: object) -> str:
    """Validate the worker class import string at configuration time."""
    if value is None:
        return "distributed.Nanny"
    if (
        not isinstance(value, str)
        or not value
        or any(character.isspace() for character in value)
    ):
        msg = (
            "Dask SSH worker_class must be a dotted import string such as "
            "'distributed.Nanny'."
        )
        raise ValueError(msg)
    return value


def validate_worker_start_timeout(value: object) -> float:
    """Validate the timeout for remote workers to become available."""
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        msg = (
            "Dask SSH worker_start_timeout must be a positive finite number of seconds."
        )
        raise ValueError(msg)
    return float(value)


def split_worker_count(n_workers: object, worker_hosts: int) -> tuple[int, int, int]:
    """Resolve total workers, admission limit and workers per worker host."""
    if n_workers is None:
        return worker_hosts, worker_hosts, 1
    if type(n_workers) is not int or n_workers <= 0:
        msg = "Dask SSH n_workers must be a positive integer."
        raise ValueError(msg)
    if n_workers % worker_hosts:
        msg = (
            f"Dask SSH n_workers={n_workers} must be a positive multiple of the "
            f"{worker_hosts} worker host(s) in hosts so each host gets the same "
            "number of workers."
        )
        raise ValueError(msg)
    return n_workers, n_workers, n_workers // worker_hosts


def validate_transport(value: object, config: Mapping[str, Any]) -> str:
    """Resolve direct, inline or a named transport without starting anything."""
    if value is None:
        return "direct"
    if not isinstance(value, str) or not value.strip():
        msg = (
            "Dask SSH transport must be 'direct', 'inline', or a configured named "
            "transport."
        )
        raise ValueError(msg)
    if value in {"direct", "inline"}:
        return value
    transports = config.get("_transports")
    if not isinstance(transports, dict) or value not in transports:
        msg = (
            f"Unknown Dask SSH transport {value!r}. Use 'direct', 'inline', or "
            f"configure transports.{value}."
        )
        raise ValueError(msg)
    return value


def _quote_remote_command(value: str) -> str:
    """Quote one remote executable path for SSHCluster's shell command."""
    if not value or any(ord(character) < _MIN_PRINTABLE for character in value):
        msg = "Dask SSH remote_python must not contain control characters."
        raise ValueError(msg)
    return shlex.quote(value)


def _quote_remote_python(
    value: str | list[str],
) -> str | list[str]:
    if isinstance(value, list):
        return [_quote_remote_command(item) for item in value]
    return _quote_remote_command(value)


def _write_wrapper(
    argv_prefix: tuple[str, ...],
    store: Path,
    path_prefixes: tuple[str, ...] = (),
    *,
    owner_id: str | None = None,
) -> Path:
    """Create a content-addressed POSIX wrapper for multi-token activation."""
    tokens: list[str] = []
    for token in argv_prefix:
        if (
            not isinstance(token, str)
            or not token
            or any(character in "\r\n\0" for character in token)
        ):
            code = _CODE_ACTIVATE
            msg = "Cannot create a Dask SSH worker wrapper for an invalid command."
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                remediation=(
                    "Check the environment's launch prefix and activate an "
                    "interpreter or image runtime directly."
                ),
            )
        tokens.append(token)
    lines = ["#!/bin/sh"]
    prefixes = [prefix for prefix in path_prefixes if prefix]
    if prefixes:
        joined = os.pathsep.join(prefixes)
        lines.append(f'PATH={shlex.quote(joined)}:"$PATH"')
        lines.append("export PATH")
    lines.append("exec " + shlex.join(tokens) + ' "$@"')
    content = "\n".join(lines) + "\n"
    digest = hashlib.sha256(content.encode("utf-8")).hexdigest()[:16]
    directory = (Path(store) / "dask-ssh" / "wrappers" / digest).resolve()
    if owner_id:
        directory = directory / owner_id
    path = directory / "worker"
    try:
        directory.mkdir(parents=True, exist_ok=True)
        existing = path.read_text(encoding="utf-8") if path.is_file() else None
        if existing != content:
            temporary = directory / f".worker.{os.getpid()}.{uuid4().hex}.tmp"
            try:
                temporary.write_text(content, encoding="utf-8", newline="\n")
                with suppress(OSError):
                    temporary.chmod(0o700)
                temporary.replace(path)
            except BaseException:
                with suppress(OSError):
                    temporary.unlink()
                raise
        with suppress(OSError):
            path.chmod(0o700)
    except OSError as error:
        code = _CODE_ACTIVATE
        msg = f"Cannot create Dask SSH worker wrapper in shared store {directory}."
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            details=str(error),
            remediation=(
                "Use a shared, writable store location visible at the same path on "
                "all hosts, or set remote_python explicitly."
            ),
        ) from error
    return path


def _remove_wrapper(path: Path) -> None:
    with suppress(OSError):
        path.unlink(missing_ok=True)
    for directory in (path.parent, path.parent.parent, path.parent.parent.parent):
        with suppress(OSError):
            directory.rmdir()


def _import_distributed() -> Any:  # noqa: ANN401
    try:
        return import_module("distributed")
    except ImportError as error:
        code = _CODE_DISTRIBUTED
        msg = "Dask SSH executor requires the optional 'distributed' package."
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            remediation=(
                "Install pytask-parallel with the dask dependency group or run "
                "`pip install distributed`."
            ),
        ) from error


def _import_asyncssh(distributed: Any) -> None:  # noqa: ANN401
    try:
        deploy = import_module("distributed.deploy.ssh")
        real_cluster = deploy.SSHCluster
    except Exception:  # noqa: BLE001
        return
    if getattr(distributed, "SSHCluster", None) is not real_cluster:
        # A fake or custom SSHCluster supplies its own transport requirements.
        return
    try:
        import_module("asyncssh")
    except ImportError as error:
        code = _CODE_ASYNCSSH
        msg = "Dask SSH executor requires the optional 'asyncssh' package."
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            remediation="Install it with `pip install asyncssh`.",
        ) from error


def _validate_worker_class(distributed: Any, name: str) -> None:  # noqa: ANN401
    module_name, _, attribute = name.rpartition(".")
    if not module_name or not attribute:
        msg = (
            "Dask SSH worker_class must be a dotted import string such as "
            "'distributed.Nanny'."
        )
        raise ValueError(msg)
    try:
        module = import_module(module_name)
    except Exception as error:
        msg = (
            f"Cannot import Dask SSH worker_class {name!r} on the coordinator; "
            "it must also be importable in the remote environment: "
            f"{error}"
        )
        raise ValueError(msg) from error
    worker_type = getattr(module, attribute, None)
    if worker_type is None:
        msg = f"Dask SSH worker_class {name!r} does not exist."
        raise ValueError(msg)
    nanny = getattr(distributed, "Nanny", None)
    if nanny is not None and (
        not isinstance(worker_type, type) or not issubclass(worker_type, nanny)
    ):
        msg = (
            f"Dask SSH worker_class {name!r} must be distributed.Nanny or a Nanny "
            "subclass so crashed workers restart with the same bootstrap and "
            "environment."
        )
        raise ValueError(msg)


def _create_ssh_cluster(
    distributed: Any,  # noqa: ANN401
    options: dict[str, Any],
    hosts: tuple[str, ...],
    status_dir: Path,
) -> Any:  # noqa: ANN401
    try:
        # Distributed's SSHCluster cleans up its own resources on failure. Never
        # inspect or stop process-global LoopRunner loops: unrelated clients may
        # own loops in the same coordinator process.
        return distributed.SSHCluster(**options)
    except BaseException as error:
        if isinstance(error, ProvisioningError):
            raise
        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            raise
        code = _CODE_STARTUP
        msg = f"Failed to start Dask SSH cluster on hosts {', '.join(hosts)}: {error}"
        details_parts = [f"Hosts: {', '.join(hosts)}"]
        status = _status_details(status_dir)
        if status:
            details_parts.append(status)
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            details="\n\n".join(details_parts),
            remediation=_START_HINT,
        ) from error


def _create_client(distributed: Any, cluster: Any) -> Any:  # noqa: ANN401
    client = distributed.Client(cluster, set_as_default=False)
    if getattr(client, "asynchronous", False):
        with suppress(Exception):
            client.close()
        msg = "Dask SSH executor requires a synchronous Dask client."
        raise ValueError(msg)
    return client


def _status_details(directory: Path | None) -> str | None:
    if directory is None or not directory.is_dir():
        return None
    lines: list[str] = []
    for path in sorted(directory.glob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict) or data.get("ok") is True:
            continue
        host = data.get("host", "unknown")
        address = data.get("address", "unknown")
        pid = data.get("pid", "unknown")
        message = data.get("message", "")
        error = str(data.get("error", ""))
        tail = "\n".join(error.splitlines()[-40:])
        text = f"Worker {address} on {host} (pid {pid}) failed preload: {message}"
        if tail:
            text = f"{text}\n{tail}"
        lines.append(text)
    return "\n\n".join(lines) if lines else None


def _verify_cluster(  # noqa: C901, PLR0912, PLR0913, PLR0917
    client: Any,  # noqa: ANN401
    runtime_id: str,
    n_workers: int,
    hosts: tuple[str, ...],
    status_dir: Path,
    timeout: float,
) -> None:
    wait = getattr(client, "wait_for_workers", None)
    if callable(wait):
        try:
            wait(n_workers, timeout=timeout)
        except Exception as error:
            details = [f"Hosts: {', '.join(hosts)}"]
            status = _status_details(status_dir)
            if status:
                details.append(status)
            code = _CODE_VERIFY
            msg = (
                f"Timed out waiting for {n_workers} Dask SSH worker(s) on "
                f"{', '.join(hosts)}: {error}"
            )
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details="\n\n".join(details),
                remediation=_START_HINT,
            ) from error
    run = getattr(client, "run", None)
    if not callable(run):
        return
    try:
        results = run(verify_worker, runtime_id)
    except Exception as error:
        details = [f"Hosts: {', '.join(hosts)}"]
        status = _status_details(status_dir)
        if status:
            details.append(status)
        code = _CODE_VERIFY
        msg = f"Dask SSH worker verification failed: {error}"
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            details="\n\n".join(details),
            remediation=_START_HINT,
        ) from error
    if not isinstance(results, Mapping):
        logging.getLogger(__name__).warning(
            "Dask SSH worker client returned no verification mapping."
        )
        return
    failures: list[str] = []
    for address, result in results.items():
        if isinstance(result, BaseException):
            failures.append(f"Worker {address} failed verification: {result}")
            continue
        if isinstance(result, dict) and result.get("ok") is True:
            continue
        if isinstance(result, dict):
            host = result.get("host", "unknown")
            pid = result.get("pid", "unknown")
            error = str(result.get("error", result))
            tail = "\n".join(error.splitlines()[-40:])
            failures.append(
                f"Worker {address} on {host} (pid {pid}) failed verification:\n{tail}"
            )
        else:
            failures.append(
                f"Worker {address} returned invalid verification data: {result!r}"
            )
    if len(results) < n_workers:
        failures.append(
            f"Only {len(results)} of {n_workers} Dask SSH workers responded."
        )
    if failures:
        details = "\n\n".join(failures)
        status = _status_details(status_dir)
        if status:
            details = f"{details}\n\n{status}"
        code = _CODE_VERIFY
        msg = (
            f"Dask SSH worker verification failed for {len(failures)} worker "
            f"condition(s) on {', '.join(hosts)}."
        )
        raise ProvisioningError(
            code,
            msg,
            phase="activate",
            details=details,
            remediation=_START_HINT,
        )


class DaskSSHDeployment:
    """Own one lazy Dask SSH deployment, cluster, and synchronous client."""

    def __init__(  # noqa: PLR0913
        self,
        worker: TaskWorker,
        *,
        hosts: tuple[str, ...],
        connect_options: dict[str, Any] | list[dict[str, Any]],
        remote_python: str | list[str] | None,
        worker_options: dict[str, Any],
        scheduler_options: dict[str, Any],
        worker_class: str,
        n_workers: int,
        per_host_workers: int,
        project_root: Path,
        runtime: RuntimeHandle | None,
        worker_start_timeout: float = _DEFAULT_WORKER_START_TIMEOUT,
    ) -> None:
        self.worker = worker
        self.hosts = hosts
        self.connect_options = connect_options
        self.remote_python = remote_python
        self.worker_options = worker_options
        self.scheduler_options = scheduler_options
        self.worker_class = worker_class
        self.n_workers = n_workers
        self.per_host_workers = per_host_workers
        self.project_root = project_root
        self.runtime = runtime
        self.worker_start_timeout = worker_start_timeout
        self.prepared: PreparedRuntime | None = None
        self.cluster: Any = None
        self.client: Any = None
        self.resolved_remote_python: str | list[str] | None = None
        self.bootstrap: WorkerBootstrap | None = None
        self._invocation: WorkerInvocation | None = None
        self._status_dir: Path | None = None
        self._wrapper_path: Path | None = None
        self._wrapper_owner = uuid4().hex
        self._owned = ExitStack()
        self._closed = False

    def _shared_store(self) -> Path:
        if self.runtime is not None:
            store = getattr(self.runtime.environment, "store", None)
            if isinstance(store, (str, Path)):
                return Path(store).resolve()
        return (self.project_root / ".pytask" / "store").resolve()

    def _create_status_dir(self) -> Path:
        base = self._shared_store() / "dask-ssh" / "status"
        try:
            base.mkdir(parents=True, exist_ok=True)
            directory = base / f"{os.getpid()}-{uuid4().hex}"
            directory.mkdir(mode=0o700)
        except OSError as error:
            code = _CODE_ACTIVATE
            msg = f"Cannot create Dask SSH status directory under {base}."
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                details=str(error),
                remediation=(
                    "Use a shared, writable store location visible at the same "
                    "path on all hosts."
                ),
            ) from error
        return directory

    def _activation(
        self,
        status_dir: Path,
    ) -> tuple[
        dict[str, str],
        tuple[str, ...],
        dict[str, str],
        Path,
        tuple[str, ...] | None,
        tuple[str, ...],
    ]:
        if self.runtime is None:
            paths = (str(self.project_root),)
            return (
                {"PYTHONPATH": os.pathsep.join(paths)},
                paths,
                {},
                self.project_root,
                None,
                (),
            )
        prepared = self.runtime.prepare()
        self.prepared = prepared
        activation = prepared.activate(base_env={}, extra_binds=(status_dir,))
        environment = {
            str(key): str(value) for key, value in activation.environment.items()
        }
        environment.pop("PATH", None)
        path_prefixes = tuple(
            str(path) for path in prepared.environment.path_prefixes if str(path)
        )
        paths = tuple(str(path) for path in activation.extra_sys_path)
        source_map = dict(activation.source_map)
        working_directory = Path(activation.working_directory)
        if prepared.environment.provider == "existing":
            if self.remote_python is None:
                msg = (
                    "The existing environment does not provide a remote Python "
                    "interpreter; set remote_python explicitly."
                )
                raise ProvisioningError(
                    _CODE_ACTIVATE,
                    msg,
                    phase="activate",
                    remediation=(
                        "Set remote_python to the interpreter available at the same "
                        "path on every SSH host."
                    ),
                )
        elif (
            prepared.environment.launch_prefix == ()
            and prepared.environment.executable is None
        ):
            code = _CODE_ACTIVATE
            msg = (
                "The prepared environment did not provide a launch command or "
                "interpreter for Dask SSH workers."
            )
            raise ProvisioningError(
                code,
                msg,
                phase="activate",
                remediation=(
                    "Prepare an environment with an interpreter, or set "
                    "remote_python explicitly."
                ),
            )
        return (
            environment,
            paths,
            source_map,
            working_directory,
            tuple(activation.argv_prefix),
            path_prefixes,
        )

    def _resolve_remote_python(
        self,
        argv_prefix: tuple[str, ...] | None,
        path_prefixes: tuple[str, ...],
    ) -> str | list[str]:
        if self.remote_python is not None:
            resolved: str | list[str] = self.remote_python
        else:
            if argv_prefix is None:
                msg = (
                    "Dask SSH requires remote_python when no prepared environment "
                    "provides an interpreter."
                )
                raise ProvisioningError(
                    _CODE_ACTIVATE,
                    msg,
                    phase="activate",
                    remediation=(
                        "Set remote_python to the interpreter available at the same "
                        "path on every SSH host, or configure an environment."
                    ),
                )
            if len(argv_prefix) == 1:
                resolved = argv_prefix[0]
            else:
                wrapper = _write_wrapper(
                    argv_prefix,
                    self._shared_store(),
                    path_prefixes,
                    owner_id=self._wrapper_owner,
                )
                self._wrapper_path = wrapper
                resolved = str(wrapper)
        quoted = _quote_remote_python(resolved)
        self.resolved_remote_python = quoted
        return quoted

    def _build_bootstrap(  # noqa: PLR0913, PLR0917
        self,
        paths: tuple[str, ...],
        source_map: dict[str, str],
        working_directory: Path,
        environment: dict[str, str],
        argv_prefix: tuple[str, ...] | None,
        path_prefixes: tuple[str, ...],
        quoted_remote: str | list[str],
    ) -> WorkerBootstrap:
        if self.runtime is None or self.prepared is None:
            key = digest_json(
                (
                    "dask-ssh",
                    "existing",
                    str(self.project_root),
                    list(paths),
                    quoted_remote,
                )
            )
            return WorkerBootstrap(
                key,
                paths,
                {},
                str(working_directory),
                replace_paths=False,
            )
        prepared = self.prepared
        key = digest_json(
            (
                prepared.environment.key,
                str(prepared.workspace.root),
                argv_prefix or (),
                environment,
                path_prefixes,
                list(paths),
                source_map,
                str(working_directory),
                quoted_remote,
            )
        )
        return WorkerBootstrap(
            key,
            paths,
            source_map,
            str(working_directory),
            replace_paths=False,
        )

    def _worker_options(
        self,
        bootstrap: WorkerBootstrap,
        environment: dict[str, str],
        path_prefixes: tuple[str, ...],
        status_dir: Path,
    ) -> dict[str, Any]:
        options = dict(self.worker_options)
        user_preload = options.pop("preload", None)
        user_preload_argv = options.pop("preload_argv", None)
        user_env = options.pop("env", None) or {}
        preloads = [PRELOAD_MODULE]
        argvs: list[list[str]] = [[]]
        if user_preload is not None:
            user_list = (
                [user_preload] if isinstance(user_preload, str) else list(user_preload)
            )
            if user_preload_argv is not None:
                if all(isinstance(item, str) for item in user_preload_argv):
                    user_argvs = [list(user_preload_argv) for _ in user_list]
                else:
                    user_argvs = [list(item) for item in user_preload_argv]
            else:
                user_argvs = [[] for _ in user_list]
            preloads.extend(user_list)
            argvs.extend(user_argvs)
        elif user_preload_argv:
            msg = "Dask SSH worker_options.preload_argv requires preload."
            raise ValueError(msg)
        options["preload"] = preloads
        if any(argvs[1:]) or user_preload_argv is not None:
            options["preload_argv"] = argvs
        merged_env: dict[str, str] = {
            str(key): str(value) for key, value in user_env.items()
        }
        merged_env.update(
            {key: value for key, value in environment.items() if key != "PYTHONPATH"}
        )
        activation_pythonpath = environment.get("PYTHONPATH")
        if activation_pythonpath:
            parts = [part for part in activation_pythonpath.split(os.pathsep) if part]
            user_pythonpath = merged_env.get("PYTHONPATH")
            if user_pythonpath:
                parts.extend(
                    part
                    for part in user_pythonpath.split(os.pathsep)
                    if part and part not in parts
                )
            if parts:
                merged_env["PYTHONPATH"] = os.pathsep.join(parts)
        env_file = status_dir / "worker-env.json"
        payload = {
            key: value
            for key, value in merged_env.items()
            if key not in {BOOTSTRAP_ENV, PATH_PREFIXES_ENV, STATUS_ENV, ENV_FILE_ENV}
        }
        env_file.write_text(
            json.dumps(payload, sort_keys=True, ensure_ascii=False),
            encoding="utf-8",
        )
        with suppress(OSError):
            env_file.chmod(0o600)
        control_env = {ENV_FILE_ENV: str(env_file)}
        if path_prefixes:
            control_env[PATH_PREFIXES_ENV] = os.pathsep.join(path_prefixes)
        control_env[BOOTSTRAP_ENV] = encode_bootstrap(bootstrap)
        control_env[STATUS_ENV] = str(status_dir)
        options["env"] = control_env
        options["n_workers"] = self.per_host_workers
        return options

    def __enter__(self) -> DaskSubmission:
        """Prepare runtime and lazily start one owned SSH cluster and client."""
        if self._closed:
            msg = "Cannot initialize a closed Dask SSH executor."
            raise RuntimeError(msg)
        if self.client is not None:
            if self._invocation is None:
                msg = "Dask SSH deployment has no worker invocation."
                raise RuntimeError(msg)
            return DaskSubmission(self.client, self._invocation)
        distributed = _import_distributed()
        _import_asyncssh(distributed)
        _validate_worker_class(distributed, self.worker_class)
        status_dir: Path | None = None
        try:
            status_dir = self._create_status_dir()
            (
                environment,
                paths,
                source_map,
                working_directory,
                argv_prefix,
                path_prefixes,
            ) = self._activation(status_dir)
            quoted_remote = self._resolve_remote_python(argv_prefix, path_prefixes)
            bootstrap = self._build_bootstrap(
                paths,
                source_map,
                working_directory,
                environment,
                argv_prefix,
                path_prefixes,
                quoted_remote,
            )
            with ExitStack() as stack:
                worker_options = self._worker_options(
                    bootstrap, environment, path_prefixes, status_dir
                )
                cluster_options = {
                    "hosts": list(self.hosts),
                    "connect_options": self.connect_options,
                    "worker_options": worker_options,
                    "scheduler_options": dict(self.scheduler_options),
                    "worker_class": self.worker_class,
                    "remote_python": quoted_remote,
                }
                cluster = _create_ssh_cluster(
                    distributed, cluster_options, self.hosts, status_dir
                )
                stack.callback(_close_cluster, cluster)
                try:
                    client = _create_client(distributed, cluster)
                except Exception as error:
                    code = _CODE_STARTUP
                    msg = (
                        f"Failed to connect a Dask client to the SSH cluster on "
                        f"{', '.join(self.hosts)}: {error}"
                    )
                    raise ProvisioningError(
                        code,
                        msg,
                        phase="activate",
                        details=f"Hosts: {', '.join(self.hosts)}",
                        remediation=_START_HINT,
                    ) from error
                stack.callback(_close_client, client)
                _verify_cluster(
                    client,
                    bootstrap.runtime_id,
                    self.n_workers,
                    self.hosts,
                    status_dir,
                    self.worker_start_timeout,
                )
                self._owned = stack.pop_all()
                self.bootstrap = bootstrap
                self._invocation = WorkerInvocation(self.worker, bootstrap.runtime_id)
                self._status_dir = status_dir
                self.cluster = cluster
                self.client = client
        except BaseException:
            if self._wrapper_path is not None:
                _remove_wrapper(self._wrapper_path)
                self._wrapper_path = None
            if status_dir is not None:
                _remove_status_dir(status_dir)
            raise
        if self._invocation is None:
            msg = "Dask SSH deployment has no worker invocation."
            raise RuntimeError(msg)
        return DaskSubmission(self.client, self._invocation)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object,
    ) -> None:
        """Disconnect the client and close the cluster exactly once."""
        del exc_type, exc_value, traceback
        if self._closed:
            return
        self._closed = True
        try:
            self._owned.close()
        finally:
            if self._status_dir is not None:
                _remove_status_dir(self._status_dir)
                self._status_dir = None
            if self._wrapper_path is not None:
                _remove_wrapper(self._wrapper_path)
                self._wrapper_path = None


def _close_cluster(cluster: Any) -> None:  # noqa: ANN401
    close = getattr(cluster, "close", None)
    if callable(close):
        close()


def _close_client(client: Any) -> None:  # noqa: ANN401
    close = getattr(client, "close", None)
    if callable(close):
        close()


def _remove_status_dir(directory: Path) -> None:
    with suppress(OSError):
        shutil.rmtree(directory)
    parent = directory.parent
    with suppress(OSError):
        parent.rmdir()
    root = parent.parent
    with suppress(OSError):
        root.rmdir()
