"""Dask executor adapter."""

from __future__ import annotations

from functools import partial
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.config import EXTERNAL_DASK_ERROR
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import RuntimeHandle
from pytask_parallel.environments.manager import get_runtime_manager
from pytask_parallel.environments.manager import resolve_runtime
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.executors.common import orchestrated
from pytask_parallel.executors.dask.backend import BorrowedClientDeployment
from pytask_parallel.executors.dask.backend import DaskBackend
from pytask_parallel.executors.dask.backend import ExternalAddressDeployment
from pytask_parallel.executors.dask.backend import LocalDaskDeployment
from pytask_parallel.executors.dask.backend import distributed_invocation
from pytask_parallel.executors.dask.config import parse_dask_ssh_deployment
from pytask_parallel.executors.dask.ssh import DaskSSHDeployment
from pytask_parallel.executors.dask.ssh import split_worker_count
from pytask_parallel.executors.dask.ssh import ssh_config_for_host
from pytask_parallel.executors.dask.ssh import validate_connect_options
from pytask_parallel.executors.dask.ssh import validate_filesystem
from pytask_parallel.executors.dask.ssh import validate_hosts
from pytask_parallel.executors.dask.ssh import validate_remote_python
from pytask_parallel.executors.dask.ssh import validate_remote_store
from pytask_parallel.executors.dask.ssh import validate_remote_workspace
from pytask_parallel.executors.dask.ssh import validate_scheduler_options
from pytask_parallel.executors.dask.ssh import validate_transport
from pytask_parallel.executors.dask.ssh import validate_worker_class
from pytask_parallel.executors.dask.ssh import validate_worker_options
from pytask_parallel.executors.dask.ssh import validate_worker_start_timeout
from pytask_parallel.transports import run_remote_task

if TYPE_CHECKING:
    from collections.abc import Callable

    from pytask import Session
    from pytask import TaskWorker

    from pytask_parallel.orchestration import Executor
    from pytask_parallel.orchestration import OrchestratedBackend


def create_dask_executor(  # noqa: C901, PLR0913
    session: Session,
    *,
    worker: TaskWorker,
    notify_capacity_changed: Callable[[], None] | None = None,  # noqa: ARG001
    n_workers: int | None = None,
    transport: str | None = None,
    address: str | None = None,
    client: object = None,
    deployment: object = None,
    environment: str | None = None,
) -> Executor[OrchestratedBackend]:
    """Select a Dask local, external, or nested SSH deployment."""
    if deployment is not None:
        if client is not None or address is not None:
            msg = "A Dask deployment cannot be combined with client or address."
            raise ValueError(msg)
        deployment_options = parse_dask_ssh_deployment(deployment)
        backend, total_workers, validated_transport = _create_ssh_deployment(
            session,
            worker,
            transport=transport,
            environment=environment,
            n_workers=n_workers,
            **deployment_options,
        )
        return orchestrated(session, backend, total_workers, validated_transport)

    local = client is None and address is None
    if not local and n_workers is not None:
        raise ValueError(EXTERNAL_DASK_ERROR)
    distributed = import_module("distributed")
    if address is not None and (
        client is not None or not isinstance(address, str) or not address.strip()
    ):
        msg = "Use either a nonempty Dask address or a client."
        raise ValueError(msg)
    if isinstance(client, str) and client == "current":
        # Capture the requesting context before handing work to staging threads.
        try:
            client = distributed.Client.current()
        except ValueError as error:
            msg = "No current Dask client. Omit client to start a local cluster."
            raise ValueError(msg) from error
    if client is not None and (
        not isinstance(client, distributed.Client)
        or getattr(client, "asynchronous", False)
    ):
        msg = "Expected a synchronous Dask client or 'current'."
        raise TypeError(msg)
    if local and n_workers is None:
        n_workers = session.config["n_workers"]
    if local and transport is None:
        transport = "direct"
    direct = transport == "direct"
    func = worker.run if direct else partial(run_remote_task, worker=worker)
    invocation = distributed_invocation(func, direct=direct)
    if client is not None:
        deployment_context: Any = BorrowedClientDeployment(client, invocation)
    elif address is not None:
        deployment_context = ExternalAddressDeployment(address, invocation)
    else:
        deployment_context = LocalDaskDeployment(n_workers, invocation)
    backend = DaskBackend(deployment_context)
    return orchestrated(session, backend, n_workers if local else None, transport)


def _create_ssh_deployment(  # noqa: C901, PLR0913, PLR0915
    session: Session,
    worker: TaskWorker,
    *,
    hosts: list[str] | tuple[str, ...],
    connect_options: dict[str, object] | list[dict[str, object]] | None = None,
    remote_python: str | list[str] | None = None,
    worker_options: dict[str, object] | None = None,
    scheduler_options: dict[str, object] | None = None,
    worker_class: str = "distributed.Nanny",
    n_workers: int | None = None,
    transport: str | None = None,
    environment: str | None = None,
    filesystem: str | None = None,
    remote_store: str | None = None,
    remote_workspace: str | None = None,
    worker_start_timeout: float = 60.0,
) -> tuple[DaskBackend, int, str]:
    """Validate an SSH deployment and wrap it in the shared Dask backend."""
    validated_hosts = validate_hosts(hosts)
    validated_connect = validate_connect_options(connect_options, validated_hosts)
    validated_python = validate_remote_python(remote_python, validated_hosts)
    validated_worker_options = validate_worker_options(worker_options)
    validated_scheduler_options = validate_scheduler_options(scheduler_options)
    validated_worker_class = validate_worker_class(worker_class)
    validated_timeout = validate_worker_start_timeout(worker_start_timeout)
    total_workers, _, per_host = split_worker_count(n_workers, len(validated_hosts) - 1)
    validated_filesystem = validate_filesystem(filesystem)
    validated_remote_store = validate_remote_store(remote_store)
    validated_remote_workspace = validate_remote_workspace(remote_workspace)
    if validated_filesystem == "shared" and validated_remote_store is not None:
        msg = "Dask SSH remote_store requires filesystem='nonshared' or 'auto'."
        raise ValueError(msg)
    if validated_filesystem == "shared" and validated_remote_workspace is not None:
        msg = "Dask SSH remote_workspace requires filesystem='nonshared' or 'auto'."
        raise ValueError(msg)
    if validated_filesystem in {"nonshared", "auto"}:
        for index, hostname in enumerate(validated_hosts):
            options = (
                validated_connect[index]
                if isinstance(validated_connect, list)
                else validated_connect
            )
            ssh_config_for_host(hostname, options)
    validated_transport = validate_transport(transport, session.config)
    if transport is None and validated_filesystem in {"nonshared", "auto"}:
        validated_transport = "inline"
    direct_transport_explicit = transport == "direct"
    if validated_filesystem == "nonshared" and validated_transport == "direct":
        msg = (
            "Dask SSH transport='direct' is not supported with "
            "filesystem='nonshared' because coordinator task paths are not visible "
            "on remote workers."
        )
        msg_0 = "PYTASK-DASK-SSH-006"
        raise ProvisioningError(
            msg_0,
            msg,
            phase="config",
            remediation=(
                "Use transport='inline' or a named staged transport, or use "
                "filesystem='shared' only for identically mounted shared storage."
            ),
        )
    if environment is not None and (
        not isinstance(environment, str) or not environment.strip()
    ):
        msg = "Dask SSH environment must be a nonempty string."
        raise ValueError(msg)
    root = Path(session.config["root"]).resolve()
    runtime = resolve_runtime(session.config, environment)
    provider = (
        getattr(runtime.environment, "provider", None) if runtime is not None else None
    )
    environment_remote_store = validate_remote_store(
        getattr(runtime.environment, "remote_store", None)
        if runtime is not None
        else None
    )
    if validated_filesystem == "shared" and environment_remote_store is not None:
        msg = "Dask SSH remote_store requires filesystem='nonshared' or 'auto'."
        raise ValueError(msg)
    if validated_python is None and (runtime is None or provider == "existing"):
        msg = (
            "Dask SSH requires remote_python when no prepared environment provides "
            "an interpreter. Set remote_python to the Python executable available "
            "at the same path on every host (or a list matching hosts), or configure "
            "an environment. The coordinator's sys.executable is not assumed on "
            "remote hosts."
        )
        raise ValueError(msg)
    configured_workspace = session.config.get("_workspace_spec")
    if not isinstance(configured_workspace, WorkspaceSpec):
        configured_workspace = WorkspaceSpec(root=root)
    existing_runtime: RuntimeHandle | None = None
    if runtime is None and validated_filesystem in {"nonshared", "auto"}:
        specs = session.config.get("_environments")
        existing_spec = specs.get("existing") if isinstance(specs, dict) else None
        if not isinstance(existing_spec, EnvironmentSpec):
            existing_spec = EnvironmentSpec(
                name="existing",
                provider="existing",
                root=root,
                store=(root / ".pytask" / "store").resolve(),
            )
        existing_runtime = RuntimeHandle(
            get_runtime_manager(session.config),
            existing_spec,
            configured_workspace,
        )
    deployment = DaskSSHDeployment(
        worker,
        hosts=validated_hosts,
        connect_options=validated_connect,
        remote_python=validated_python,
        worker_options=validated_worker_options,
        scheduler_options=validated_scheduler_options,
        worker_class=validated_worker_class,
        n_workers=total_workers,
        per_host_workers=per_host,
        project_root=root,
        runtime=runtime,
        filesystem=validated_filesystem,
        remote_store=validated_remote_store,
        remote_workspace=validated_remote_workspace,
        existing_runtime=existing_runtime,
        direct_transport_explicit=direct_transport_explicit,
        worker_start_timeout=validated_timeout,
    )
    return DaskBackend(deployment), total_workers, validated_transport
