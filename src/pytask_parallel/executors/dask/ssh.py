"""Run experimental tasks on a Dask SSH cluster with shared storage."""

from __future__ import annotations

import json
import logging
import math
import os
import shutil
from collections.abc import Callable
from collections.abc import Mapping
from contextlib import ExitStack
from contextlib import suppress
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from uuid import uuid4

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.remote.service import PreparationHost
from pytask_parallel.environments.remote.service import SSHConfig
from pytask_parallel.environments.remote.service import SSHPreparationHost
from pytask_parallel.environments.remote.service import validate_ssh_config
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.environments.types import local_target_platform
from pytask_parallel.executors.dask.backend import DaskSubmission
from pytask_parallel.executors.dask.worker import BOOTSTRAP_ENV
from pytask_parallel.executors.dask.worker import ENV_FILE_ENV
from pytask_parallel.executors.dask.worker import PATH_PREFIXES_ENV
from pytask_parallel.executors.dask.worker import PRELOAD_MODULE
from pytask_parallel.executors.dask.worker import STATUS_ENV
from pytask_parallel.executors.dask.worker import encode_bootstrap
from pytask_parallel.executors.dask.worker import validate_worker_env_entry
from pytask_parallel.executors.dask.worker import verify_worker
from pytask_parallel.transports import Payload
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.preparation import ActivationPlan
from pytask_parallel.workers.preparation import HostRoles
from pytask_parallel.workers.preparation import WorkerPreparer
from pytask_parallel.workers.preparation import quote_remote_command
from pytask_parallel.workers.preparation import remote_wrapper_content
from pytask_parallel.workers.preparation import remove_shared_wrapper
from pytask_parallel.workers.preparation import write_shared_wrapper

if TYPE_CHECKING:
    from pytask import TaskWorker

    from pytask_parallel.environments.manager import PreparedRuntime
    from pytask_parallel.environments.manager import RuntimeHandle
    from pytask_parallel.workers.bootstrap import WorkerBootstrap

_DEFAULT_WORKER_START_TIMEOUT = 60.0
_MIN_HOSTS = 2
_MIN_PRINTABLE = 32
_MAX_PORT = 65535
_CMD_NOT_FOUND = 127
_CONTROL_DELETE = 127
_CODE_DISTRIBUTED = "PYTASK-DASK-SSH-001"
_CODE_ASYNCSSH = "PYTASK-DASK-SSH-002"
_CODE_STARTUP = "PYTASK-DASK-SSH-003"
_CODE_VERIFY = "PYTASK-DASK-SSH-004"
_CODE_ACTIVATE = "PYTASK-DASK-SSH-005"
_CODE_TRANSPORT = "PYTASK-DASK-SSH-006"
_CODE_REMOTE = "PYTASK-DASK-SSH-007"

_START_HINT = (
    "Verify SSH access with connect_options, that asyncssh is installed, that "
    "remote_python exists and is executable on every host, and that the shared "
    "project and store paths are visible at the same absolute paths. Install "
    "pytask, pytask-parallel, cloudpickle and distributed in the remote "
    "environment."
)
_REMOTE_START_HINT = (
    "Verify SSH access with connect_options (OpenSSH-compatible options are "
    "mapped for remote preparation), that the required provider tools are on the "
    "remote host PATH, and that workspace synchronization is enabled. Use "
    "filesystem='shared' only when identical absolute paths are mounted on all "
    "hosts."
)
_REMOTE_CONNECT_KEYS = frozenset(
    {
        "client_keys",
        "connect_timeout",
        "keepalive_interval",
        "known_hosts",
        "login_timeout",
        "port",
        "username",
    }
)
_SECRET_CONNECT_KEYS = frozenset({"password", "passphrase"})
_WORKER_ENV_FILE_NAME = "activation-env"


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
            validate_worker_env_entry(key, item) for key, item in env.items()
        ):
            msg = (
                "Dask SSH worker_options.env must be a dict of nonempty string keys "
                "without '=' or NUL and string values without NUL."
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


def validate_filesystem(value: object) -> str:
    """Resolve the shared/nonshared filesystem policy without contacting hosts."""
    if value is None:
        return "shared"
    if not isinstance(value, str) or value not in {"shared", "nonshared", "auto"}:
        msg = (
            "Dask SSH filesystem must be 'shared', 'nonshared', or 'auto' "
            "(default: 'shared')."
        )
        raise ValueError(msg)
    return value


def _validate_remote_path_option(value: object, label: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        msg = f"Dask SSH {label} must be a nonempty path string or null."
        raise ValueError(msg)
    if any(
        ord(character) < _MIN_PRINTABLE or ord(character) == _CONTROL_DELETE
        for character in value
    ):
        msg = f"Dask SSH {label} must not contain control characters."
        raise ValueError(msg)
    return value


def validate_remote_store(value: object) -> str | None:
    """Validate an optional remote store root for nonshared SSH hosts."""
    return _validate_remote_path_option(value, "remote_store")


def validate_remote_workspace(value: object) -> str | None:
    """Validate an optional explicit remote project workspace path."""
    return _validate_remote_path_option(value, "remote_workspace")


def _validate_positive_float(value: object, label: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        msg = f"Dask SSH {label} must be a positive number."
        raise ValueError(msg)
    return float(value)


def ssh_config_for_host(  # noqa: C901, PLR0912, PLR0915
    host: str,
    options: Mapping[str, Any],
    *,
    helper_python: str = "python3",
) -> SSHConfig:
    """Map per-host asyncssh-style connect_options to an OpenSSH SSHConfig."""
    if not isinstance(options, Mapping):
        msg = "Dask SSH connect_options entries must be dicts."
        raise ValueError(msg)  # noqa: TRY004
    keys = set(options)
    secret_keys = sorted(keys & _SECRET_CONNECT_KEYS)
    if secret_keys:
        names = ", ".join(secret_keys)
        msg = (
            f"Dask SSH remote preparation does not support password authentication "
            f"({names}); use SSH keys or an agent. Credential values are never logged."
        )
        raise ProvisioningError(
            _CODE_REMOTE,
            msg,
            phase="config",
            host=host,
            remediation=(
                "Remove password/passphrase from connect_options and configure "
                "client_keys or an ssh-agent for non-interactive OpenSSH access."
            ),
        )
    unsupported = sorted(keys - _REMOTE_CONNECT_KEYS)
    if unsupported:
        names = ", ".join(unsupported)
        supported = ", ".join(sorted(_REMOTE_CONNECT_KEYS))
        msg = (
            f"Dask SSH connect_options key(s) not supported for remote preparation "
            f"on host {host!r}: {names}. Supported keys: {supported}."
        )
        raise ProvisioningError(
            _CODE_REMOTE,
            msg,
            phase="config",
            host=host,
            remediation=(
                "Use supported connect_options keys for nonshared/auto remote "
                "preparation, or configure filesystem='shared' and let SSHCluster "
                "consume the original asyncssh options."
            ),
        )
    username = options.get("username")
    if username is not None and not isinstance(username, str):
        msg = "Dask SSH connect_options.username must be a string."
        raise ValueError(msg)
    port = options.get("port")
    if port is not None and (
        isinstance(port, bool)
        or not isinstance(port, int)
        or not 1 <= port <= _MAX_PORT
    ):
        msg = "Dask SSH connect_options.port must be an integer from 1 to 65535."
        raise ValueError(msg)
    identity_file: str | Path | None = None
    additional_identities: tuple[str | Path, ...] = ()
    client_keys = options.get("client_keys")
    if client_keys is not None:
        if isinstance(client_keys, (str, Path)):
            items: list[str | Path] = [client_keys]
        elif isinstance(client_keys, (list, tuple)) and all(
            isinstance(item, (str, Path)) and str(item) for item in client_keys
        ):
            items = list(client_keys)
        else:
            msg = (
                "Dask SSH connect_options.client_keys must be a nonempty path or "
                "list of paths."
            )
            raise ValueError(msg)
        if not items or not all(str(item) for item in items):
            msg = "Dask SSH connect_options.client_keys must contain nonempty paths."
            raise ValueError(msg)
        identity_file = items[0]
        additional_identities = tuple(items[1:])
    known_hosts_file: str | Path | None = None
    strict = "yes"
    if "known_hosts" in options:
        known_hosts = options["known_hosts"]
        if known_hosts is None:
            strict = "no"
        elif isinstance(known_hosts, (str, Path)) and str(known_hosts):
            known_hosts_file = known_hosts
            strict = "yes"
        else:
            msg = (
                "Dask SSH connect_options.known_hosts must be a nonempty path or null."
            )
            raise ValueError(msg)
    timeout_value = options.get("connect_timeout", options.get("login_timeout", 10.0))
    connect_timeout = _validate_positive_float(timeout_value, "connect_timeout")
    keepalive = options.get("keepalive_interval")
    server_alive = (
        _validate_positive_float(keepalive, "keepalive_interval")
        if keepalive is not None
        else None
    )
    config = SSHConfig(
        host=host,
        user=username,
        port=port,
        identity_file=identity_file,
        additional_identity_files=additional_identities,
        known_hosts_file=known_hosts_file,
        strict_host_key_checking=strict,
        connect_timeout=connect_timeout,
        server_alive_interval=server_alive,
        helper_python=helper_python,
    )
    validate_ssh_config(config)
    return config


def _make_remote_host(
    host: str,
    options: Mapping[str, Any],
    *,
    helper_python: str = "python3",
) -> PreparationHost:
    """Create the production SSH preparation host for one cluster host."""
    return SSHPreparationHost(
        ssh_config_for_host(host, options, helper_python=helper_python)
    )


def _quote_remote_command(value: str) -> str:
    """Quote one remote executable path for SSHCluster's shell command."""
    return quote_remote_command(value, min_printable=_MIN_PRINTABLE)


def _quote_remote_python(
    value: str | list[str],
) -> str | list[str]:
    if isinstance(value, list):
        return [_quote_remote_command(item) for item in value]
    return _quote_remote_command(value)


def _wrapper_content(
    argv_prefix: tuple[str, ...],
    path_prefixes: tuple[str, ...] = (),
    *,
    path_separator: str = os.pathsep,
) -> str:
    """Build a POSIX wrapper script for compatibility with older tests."""
    return remote_wrapper_content(
        argv_prefix,
        path_prefixes,
        path_separator=path_separator,
        activate_code=_CODE_ACTIVATE,
    )


def _write_wrapper(
    argv_prefix: tuple[str, ...],
    store: Path,
    path_prefixes: tuple[str, ...] = (),
    *,
    owner_id: str | None = None,
) -> Path:
    """Create a shared-store wrapper using the shared preparation helper."""
    return write_shared_wrapper(
        argv_prefix,
        store,
        path_prefixes,
        owner_id=owner_id,
        namespace="dask-ssh",
        activate_code=_CODE_ACTIVATE,
    )


def _remove_wrapper(path: Path) -> None:
    remove_shared_wrapper(path)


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
    status_dir: Path | str | None,
    *,
    status_reader: Callable[[], str | None] | None = None,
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
        status = _read_status_details(status_dir, status_reader)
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


def _records_from_local(directory: Path | None) -> list[dict[str, Any]]:
    if directory is None or not directory.is_dir():
        return []
    records: list[dict[str, Any]] = []
    for path in sorted(directory.glob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(data, dict):
            records.append(data)
    return records


def _records_from_remote(
    targets: tuple[tuple[PreparationHost, Mapping[str, str]], ...],
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for host, handle in targets:
        records.extend(host.status_records(handle))
    return records


def _format_status_failures(records: list[dict[str, Any]]) -> str | None:
    lines: list[str] = []
    for data in records:
        if data.get("ok") is True:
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


def _status_details(directory: Path | None) -> str | None:
    return _format_status_failures(_records_from_local(directory))


def _remote_status_details(
    targets: tuple[tuple[PreparationHost, Mapping[str, str]], ...],
) -> str | None:
    return _format_status_failures(_records_from_remote(targets))


def _read_status_details(
    status_dir: Path | str | None,
    status_reader: Callable[[], str | None] | None,
) -> str | None:
    if status_reader is not None:
        return status_reader()
    if isinstance(status_dir, Path):
        return _status_details(status_dir)
    return None


def _verify_cluster(  # noqa: C901, PLR0912, PLR0913, PLR0917
    client: Any,  # noqa: ANN401
    runtime_id: str,
    n_workers: int,
    hosts: tuple[str, ...],
    status_dir: Path | str | None,
    timeout: float,
    *,
    status_reader: Callable[[], str | None] | None = None,
) -> None:
    wait = getattr(client, "wait_for_workers", None)
    if callable(wait):
        try:
            wait(n_workers, timeout=timeout)
        except Exception as error:
            details = [f"Hosts: {', '.join(hosts)}"]
            status = _read_status_details(status_dir, status_reader)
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
        status = _read_status_details(status_dir, status_reader)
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
        status = _read_status_details(status_dir, status_reader)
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


@dataclass(frozen=True)
class SSHTaskTransport:
    """Task transport policy separate from environment activation."""

    requires_staged: bool = False

    def validate_argument(self, argument: object) -> None:
        """Reject direct task payloads when only staged transport is valid."""
        if self.requires_staged and not isinstance(argument, Payload):
            msg = (
                "Dask SSH filesystem='nonshared' requires staged task transports "
                "(inline or named); direct task payloads are not supported because "
                "coordinator paths are not visible on remote workers."
            )
            raise ProvisioningError(
                _CODE_TRANSPORT,
                msg,
                phase="config",
                remediation=(
                    "Use transport='inline' or configure a named staged transport."
                ),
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
        filesystem: str = "shared",
        remote_store: str | None = None,
        remote_workspace: str | None = None,
        existing_runtime: RuntimeHandle | None = None,
        direct_transport_explicit: bool = False,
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
        self.filesystem = filesystem
        self.remote_store = remote_store
        self.remote_workspace = remote_workspace
        self.existing_runtime = existing_runtime
        self.direct_transport_explicit = direct_transport_explicit
        self.prepared: PreparedRuntime | None = None
        self.cluster: Any = None
        self.client: Any = None
        self.resolved_remote_python: str | list[str] | None = None
        self.bootstrap: WorkerBootstrap | None = None
        self._invocation: WorkerInvocation | None = None
        self._status_dir: Path | None = None
        self._wrapper_owner = uuid4().hex
        self._remote_status_dir: str | None = None
        self._remote_status_targets: tuple[
            tuple[PreparationHost, Mapping[str, str]], ...
        ] = ()
        self._resolved_filesystem: str | None = None
        self._task_transport = SSHTaskTransport()
        self._prepared_by_host: dict[str, PreparedRuntime] = {}
        self._passed_prepared_hosts: dict[str, Any] = {}
        self._remote_store_root: str | None = None
        self._preparer: WorkerPreparer | None = None
        self._owned = ExitStack()
        self._closed = False

    def summary(self) -> dict[str, Any]:
        """Return a redacted host/platform/cache/source-mapping summary."""
        option_keys: dict[str, list[str]] = {}
        for index, hostname in enumerate(self.hosts):
            options = self._connect_options_for_index(index)
            if hostname not in option_keys:
                option_keys[hostname] = sorted(str(key) for key in options)
        bootstrap = self.bootstrap
        roles = HostRoles.from_hosts(
            self.hosts, needs_scheduler_runtime=self.remote_python is None
        )
        return {
            "filesystem": self.filesystem,
            "resolved_filesystem": self._resolved_filesystem,
            "hosts": list(self.hosts),
            "worker_hosts": list(dict.fromkeys(self.hosts[1:])),
            "host_roles": {
                "scheduler": roles.scheduler,
                "execution_hosts": list(roles.execution_hosts),
                "preparation_hosts": list(roles.preparation_hosts),
            },
            "connect_option_keys": option_keys,
            "remote_python": self.resolved_remote_python,
            "remote_store": self.remote_store,
            "remote_workspace": self.remote_workspace,
            "remote_store_root": self._remote_store_root,
            "prepared_hosts": self._passed_prepared_hosts,
            "source_map": dict(bootstrap.source_map) if bootstrap is not None else {},
            "import_paths": (
                list(bootstrap.import_paths) if bootstrap is not None else []
            ),
            "working_directory": (
                bootstrap.working_directory if bootstrap is not None else None
            ),
            "status_directory": (
                self._remote_status_dir
                if self._remote_status_dir is not None
                else str(self._status_dir)
                if self._status_dir is not None
                else None
            ),
        }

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

    def _connect_options_for_index(self, index: int) -> Mapping[str, Any]:
        if isinstance(self.connect_options, list):
            return self.connect_options[index]
        return self.connect_options

    def _build_remote_hosts(self) -> dict[str, PreparationHost]:
        hosts: dict[str, PreparationHost] = {}
        seen_options: dict[str, Mapping[str, Any]] = {}
        for index, hostname in enumerate(self.hosts):
            options = self._connect_options_for_index(index)
            if isinstance(self.remote_python, list):
                helper_python = self.remote_python[index]
            elif isinstance(self.remote_python, str):
                helper_python = self.remote_python
            else:
                helper_python = "python3"
            if hostname in hosts:
                if seen_options[hostname] != options:
                    msg = (
                        f"Host {hostname!r} appears multiple times in hosts with "
                        "different connect_options; one preparation host cannot use "
                        "two option sets."
                    )
                    raise ProvisioningError(
                        _CODE_REMOTE,
                        msg,
                        phase="config",
                        host=hostname,
                        remediation=(
                            "Use identical connect_options for repeated hosts or "
                            "list distinct host entries."
                        ),
                    )
                continue
            hosts[hostname] = _make_remote_host(
                hostname, options, helper_python=helper_python
            )
            seen_options[hostname] = options
        return hosts

    @staticmethod
    def _same_platform(local: TargetPlatform, remote: TargetPlatform) -> bool:
        if local.os.lower() != remote.os.lower():
            return False
        if local.arch.lower() != remote.arch.lower():
            return False
        if local.libc and remote.libc and local.libc != remote.libc:
            return False
        return (
            local.python_implementation.lower() == remote.python_implementation.lower()
        )

    def _hosts_share_filesystem(
        self,
        hosts: Mapping[str, PreparationHost],
        *,
        paths: tuple[Path, ...] | None = None,
    ) -> bool:
        probe_paths = paths if paths is not None else (self.project_root,)
        for probe_root in probe_paths:
            token = uuid4().hex
            sentinel = probe_root / f".pytask-shared-probe-{uuid4().hex}"
            remote_paths: list[str] = []
            try:
                probe_root.mkdir(parents=True, exist_ok=True)
                sentinel.write_text(token, encoding="utf-8")
                remote_text = sentinel.as_posix()
                if (
                    len(remote_text) >= 3  # noqa: PLR2004
                    and remote_text[1] == ":"
                    and remote_text[0].isalpha()
                ):
                    remote_text = "/" + remote_text
                remote_paths.append(remote_text)
                for host in hosts.values():
                    if not host.probe_shared(remote_paths, token):
                        return False
            except OSError as error:
                msg = (
                    "Dask SSH filesystem='auto' cannot verify a shared filesystem "
                    f"by writing a probe in {probe_root}."
                )
                raise ProvisioningError(
                    _CODE_REMOTE,
                    msg,
                    phase="config",
                    details=str(error),
                    remediation=(
                        "Set filesystem='shared' or filesystem='nonshared' "
                        "explicitly, or make the project and store directories "
                        "writable for auto detection."
                    ),
                ) from error
            finally:
                with suppress(OSError):
                    sentinel.unlink()
        return True

    def _detect_auto_filesystem(self, hosts: Mapping[str, PreparationHost]) -> str:
        runtime_handle = self.runtime or self.existing_runtime
        environment_remote_store = (
            getattr(runtime_handle.environment, "remote_store", None)
            if runtime_handle is not None
            else None
        )
        if (
            self.remote_store is not None
            or self.remote_workspace is not None
            or environment_remote_store is not None
        ):
            # Explicit remote store/workspace options are only used by nonshared.
            return "nonshared"
        if runtime_handle is None:
            msg = (
                "Dask SSH filesystem='auto' requires a runtime handle to probe "
                "remote hosts."
            )
            raise ProvisioningError(_CODE_REMOTE, msg, phase="config")
        local = local_target_platform()
        for host in hosts.values():
            if not self._same_platform(local, host.describe().target):
                return "nonshared"
        environment = runtime_handle.environment
        store_root = Path(environment.store)
        if not store_root.is_absolute():
            store_root = Path(environment.root) / store_root
        store_root = store_root.resolve()
        probe_paths = [self.project_root.resolve()]
        if store_root not in probe_paths:
            probe_paths.append(store_root)
        return (
            "shared"
            if self._hosts_share_filesystem(hosts, paths=tuple(probe_paths))
            else "nonshared"
        )

    def _merged_worker_environment(
        self,
        bootstrap: WorkerBootstrap,
        environment: dict[str, str],
        path_prefixes: tuple[str, ...],
        status_dir: Path | str,
        *,
        path_separator: str | None = None,
    ) -> dict[str, str]:
        options = dict(self.worker_options)
        user_env = options.get("env") or {}
        merged_env: dict[str, str] = {
            str(key): str(value) for key, value in user_env.items()
        }
        separator = path_separator or os.pathsep
        merged_env.update(
            {key: value for key, value in environment.items() if key != "PYTHONPATH"}
        )
        activation_pythonpath = environment.get("PYTHONPATH")
        if activation_pythonpath:
            parts = [part for part in activation_pythonpath.split(separator) if part]
            user_pythonpath = merged_env.get("PYTHONPATH")
            if user_pythonpath:
                parts.extend(
                    part
                    for part in user_pythonpath.split(separator)
                    if part and part not in parts
                )
            if parts:
                merged_env["PYTHONPATH"] = separator.join(parts)
        if path_prefixes:
            merged_env[PATH_PREFIXES_ENV] = separator.join(path_prefixes)
        else:
            merged_env.pop(PATH_PREFIXES_ENV, None)
        merged_env[BOOTSTRAP_ENV] = encode_bootstrap(bootstrap)
        merged_env[STATUS_ENV] = str(status_dir)
        merged_env.pop(ENV_FILE_ENV, None)
        return merged_env

    def _write_worker_environment_file(self, setup: ActivationPlan) -> str:
        merged_env = self._merged_worker_environment(
            setup.bootstrap,
            setup.environment,
            setup.path_prefixes,
            setup.status_dir,
            path_separator=setup.path_separator,
        )
        payload = {
            key: value
            for key, value in merged_env.items()
            if key not in {BOOTSTRAP_ENV, STATUS_ENV, ENV_FILE_ENV}
        }
        data = (
            json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        env_file = Path(setup.status_dir) / _WORKER_ENV_FILE_NAME
        try:
            descriptor = os.open(env_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            with suppress(OSError):
                env_file.chmod(0o600)
        except OSError as error:
            with suppress(OSError):
                env_file.unlink(missing_ok=True)
            msg = f"Cannot write Dask SSH worker environment file {env_file}."
            raise ProvisioningError(
                _CODE_ACTIVATE,
                msg,
                phase="activate",
                details=str(error),
                remediation=(
                    "Use a shared, writable store location visible at the same "
                    "path on all hosts."
                ),
            ) from error
        return str(env_file)

    def _worker_options(  # noqa: PLR0913
        self,
        bootstrap: WorkerBootstrap,
        environment: dict[str, str],
        path_prefixes: tuple[str, ...],
        status_dir: Path | str,
        *,
        path_separator: str | None = None,
        environment_file: str | None = None,
    ) -> dict[str, Any]:
        options = dict(self.worker_options)
        user_preload = options.pop("preload", None)
        user_preload_argv = options.pop("preload_argv", None)
        options.pop("env", None)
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
        merged_env = self._merged_worker_environment(
            bootstrap,
            environment,
            path_prefixes,
            status_dir,
            path_separator=path_separator,
        )
        reserved = {BOOTSTRAP_ENV, PATH_PREFIXES_ENV, STATUS_ENV}
        worker_env = {
            key: value for key, value in merged_env.items() if key in reserved
        }
        if environment_file is not None:
            worker_env[ENV_FILE_ENV] = environment_file
        options["env"] = worker_env
        options["n_workers"] = self.per_host_workers
        return options

    def __enter__(self) -> DaskSubmission:  # noqa: C901, PLR0912, PLR0915
        """Prepare runtime and start one owned SSH cluster within this context."""
        if self._closed:
            msg = "Cannot initialize a closed Dask SSH executor."
            raise RuntimeError(msg)
        if self.client is not None:
            if self._invocation is None:
                msg = "Dask SSH deployment has no worker invocation."
                raise RuntimeError(msg)
            return DaskSubmission(
                self.client,
                self._invocation,
                self._task_transport.validate_argument,
            )
        distributed = _import_distributed()
        _import_asyncssh(distributed)
        _validate_worker_class(distributed, self.worker_class)
        local_status_dir: Path | None = None
        try:
            with ExitStack() as stack:
                mode = self.filesystem
                remote_hosts: dict[str, PreparationHost] | None = None
                if mode in {"auto", "nonshared"}:
                    remote_hosts = self._build_remote_hosts()
                    if mode == "auto":
                        mode = self._detect_auto_filesystem(remote_hosts)
                self._preparer = WorkerPreparer(
                    namespace="dask-ssh",
                    hosts=self.hosts,
                    project_root=self.project_root,
                    runtime=self.runtime,
                    existing_runtime=self.existing_runtime,
                    remote_python=self.remote_python,
                    remote_store=self.remote_store,
                    owner_id=self._wrapper_owner,
                    remote_workspace=self.remote_workspace,
                    user_env=(
                        self.worker_options.get("env")
                        if isinstance(self.worker_options.get("env"), Mapping)
                        else None
                    ),
                    activate_code=_CODE_ACTIVATE,
                    remote_code=_CODE_REMOTE,
                    remote_start_hint=_REMOTE_START_HINT,
                )
                if mode == "nonshared":
                    if self.direct_transport_explicit:
                        msg = (
                            "Dask SSH transport='direct' is not supported with "
                            "filesystem='nonshared' (or filesystem='auto' resolving "
                            "to nonshared): coordinator task paths are not visible "
                            "on remote workers."
                        )
                        raise ProvisioningError(  # noqa: TRY301
                            _CODE_TRANSPORT,
                            msg,
                            phase="config",
                            remediation=(
                                "Use transport='inline' or a named staged transport, "
                                "or set filesystem='shared' only for identically "
                                "mounted shared storage."
                            ),
                        )
                    if remote_hosts is None:
                        remote_hosts = self._build_remote_hosts()
                    setup = self._preparer.prepare_nonshared(remote_hosts)
                    self.prepared = setup.prepared_runtime
                    self.resolved_remote_python = setup.resolved_remote_python
                    self._remote_store_root = setup.remote_store_root
                    self._prepared_by_host = dict(setup.prepared_hosts or {})
                    self._passed_prepared_hosts = dict(setup.prepared_hosts or {})
                else:
                    status_dir = self._create_status_dir()
                    local_status_dir = status_dir
                    setup = self._preparer.prepare_shared(status_dir=status_dir)
                    self.prepared = setup.prepared_runtime
                    self.resolved_remote_python = setup.resolved_remote_python
                local_status_dir = setup.local_status_dir
                self._resolved_filesystem = mode
                self._task_transport = SSHTaskTransport(
                    requires_staged=mode == "nonshared"
                )
                status_reader: Callable[[], str | None] | None = None
                if setup.remote_status_targets:
                    remote_status_targets = setup.remote_status_targets
                    status_reader = lambda: _remote_status_details(  # noqa: E731
                        remote_status_targets
                    )
                environment_file = (
                    setup.remote_worker_env_file
                    if setup.remote_worker_env_file is not None
                    else self._write_worker_environment_file(setup)
                )
                worker_options = self._worker_options(
                    setup.bootstrap,
                    setup.environment,
                    setup.path_prefixes,
                    str(setup.status_dir),
                    path_separator=setup.path_separator,
                    environment_file=environment_file,
                )
                cluster_options = {
                    "hosts": list(self.hosts),
                    "connect_options": self.connect_options,
                    "worker_options": worker_options,
                    "scheduler_options": dict(self.scheduler_options),
                    "worker_class": self.worker_class,
                    "remote_python": setup.quoted_remote,
                }
                cluster = _create_ssh_cluster(
                    distributed,
                    cluster_options,
                    self.hosts,
                    setup.status_dir,
                    status_reader=status_reader,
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
                    setup.bootstrap.runtime_id,
                    self.n_workers,
                    self.hosts,
                    setup.status_dir,
                    self.worker_start_timeout,
                    status_reader=status_reader,
                )
                self.bootstrap = setup.bootstrap
                self._invocation = WorkerInvocation(
                    self.worker, setup.bootstrap.runtime_id
                )
                self._status_dir = setup.local_status_dir
                self._remote_status_dir = (
                    str(setup.status_dir) if setup.remote_status_targets else None
                )
                self._remote_status_targets = setup.remote_status_targets
                self.cluster = cluster
                self.client = client
                self._owned = stack.pop_all()
                logging.getLogger(__name__).debug(
                    "Dask SSH runtime summary: %s",
                    json.dumps(self.summary(), sort_keys=True, default=str),
                )
        except BaseException:
            if self._preparer is not None:
                self._preparer.cleanup()
            if local_status_dir is not None:
                _remove_status_dir(local_status_dir)
            self._remote_status_dir = None
            self._remote_status_targets = ()
            raise
        if self._invocation is None:
            msg = "Dask SSH deployment has no worker invocation."
            raise RuntimeError(msg)
        return DaskSubmission(
            self.client,
            self._invocation,
            self._task_transport.validate_argument,
        )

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
            if self._preparer is not None:
                self._preparer.cleanup()
            if self._status_dir is not None:
                _remove_status_dir(self._status_dir)
                self._status_dir = None
            self._remote_status_dir = None
            self._remote_status_targets = ()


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
