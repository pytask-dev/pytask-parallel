"""Worker preparation plans for shared and remote Dask SSH deployments."""

from __future__ import annotations

import logging
import os
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from uuid import uuid4

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.remote.service import PreparationHost
from pytask_parallel.environments.remote.service import PreparationRequest
from pytask_parallel.environments.remote.service import RemotePreparedRuntime
from pytask_parallel.environments.remote.service import serialize_environment_spec
from pytask_parallel.workers.preparation_plan import ActivationPlan
from pytask_parallel.workers.preparation_plan import HostRoles
from pytask_parallel.workers.preparation_plan import _build_bootstrap
from pytask_parallel.workers.preparation_plan import build_worker_bootstrap
from pytask_parallel.workers.preparation_plan import quote_remote_command
from pytask_parallel.workers.preparation_plan import quote_remote_python
from pytask_parallel.workers.preparation_plan import remote_wrapper_content
from pytask_parallel.workers.preparation_plan import remove_shared_wrapper
from pytask_parallel.workers.preparation_plan import worker_signature
from pytask_parallel.workers.preparation_plan import write_shared_wrapper

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pytask_parallel.environments.manager import PreparedRuntime
    from pytask_parallel.environments.manager import RuntimeHandle

__all__ = [
    "ActivationPlan",
    "HostRoles",
    "WorkerPreparer",
    "_build_bootstrap",
    "build_worker_bootstrap",
    "quote_remote_command",
    "quote_remote_python",
    "remote_wrapper_content",
    "remove_shared_wrapper",
    "worker_signature",
    "write_shared_wrapper",
]

logger = logging.getLogger(__name__)


class WorkerPreparer:
    """Prepare shared or remote activation plans for one worker deployment."""

    def __init__(  # noqa: PLR0913
        self,
        *,
        namespace: str,
        hosts: tuple[str, ...],
        project_root: Path,
        runtime: RuntimeHandle | None,
        existing_runtime: RuntimeHandle | None,
        remote_python: str | list[str] | None,
        remote_store: str | None,
        owner_id: str,
        remote_workspace: str | None = None,
        user_env: Mapping[str, str] | None = None,
        activate_code: str = "PYTASK-DASK-SSH-005",
        remote_code: str = "PYTASK-DASK-SSH-007",
        remote_start_hint: str = "",
    ) -> None:
        self.namespace = namespace
        self.hosts = hosts
        self.project_root = project_root
        self.runtime = runtime
        self.existing_runtime = existing_runtime
        self.remote_python = remote_python
        self.remote_store = remote_store
        self.remote_workspace = remote_workspace
        self.owner_id = owner_id
        self.user_env = dict(user_env or {})
        self.activate_code = activate_code
        self.remote_code = remote_code
        self.remote_start_hint = remote_start_hint
        self.run_id = f"{os.getpid()}-{uuid4().hex}"
        self.local_wrappers: list[Path] = []
        self.remote_status_targets: list[tuple[PreparationHost, Mapping[str, str]]] = []
        self._cleanup_targets: list[tuple[PreparationHost, Mapping[str, str]]] = []
        self.last_status_dir: str | None = None
        self.last_status_targets: tuple[
            tuple[PreparationHost, Mapping[str, str]], ...
        ] = ()
        self.prepared: PreparedRuntime | None = None
        self.resolved_remote_python: str | list[str] | None = None
        self.remote_store_root: str | None = None
        self.prepared_hosts: dict[str, Any] = {}

    @property
    def shared_store(self) -> Path:
        """Return the shared store root visible to shared-storage workers."""
        if self.runtime is not None:
            store = getattr(self.runtime.environment, "store", None)
            if isinstance(store, (str, Path)):
                return Path(store).resolve()
        return (self.project_root / ".pytask" / "store").resolve()

    def cleanup(self) -> None:
        """Remove all per-run wrappers and remote status directories."""
        while self.local_wrappers:
            remove_shared_wrapper(self.local_wrappers.pop())
        while self._cleanup_targets:
            host, handle = self._cleanup_targets.pop()
            try:
                host.cleanup(handle)
            except Exception:
                logger.warning(
                    "Failed to clean remote preparation artifacts on %s.",
                    getattr(host, "host_id", host),
                    exc_info=True,
                )
        self.remote_status_targets.clear()
        self.last_status_targets = ()

    def status_records(self) -> list[dict[str, Any]]:
        """Read worker status records from all remote worker hosts."""
        records: list[dict[str, Any]] = []
        for host, handle in self.last_status_targets:
            records.extend(host.status_records(handle))
        return records

    def remove_shared_wrapper(self, path: Path) -> None:
        """Remove one shared wrapper and from tracked cleanup."""
        with suppress(ValueError):
            self.local_wrappers.remove(path)
        remove_shared_wrapper(path)

    def _shared_activation(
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
                    self.activate_code,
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
            msg = (
                "The prepared environment did not provide a launch command or "
                "interpreter for Dask SSH workers."
            )
            raise ProvisioningError(
                self.activate_code,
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

    def _resolve_shared_remote_python(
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
                    self.activate_code,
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
                wrapper = write_shared_wrapper(
                    argv_prefix,
                    self.shared_store,
                    path_prefixes,
                    owner_id=self.owner_id,
                    namespace=self.namespace,
                    activate_code=self.activate_code,
                )
                self.local_wrappers.append(wrapper)
                resolved = str(wrapper)
        quoted = quote_remote_python(resolved)
        self.resolved_remote_python = quoted
        return quoted

    def prepare_shared(self, *, status_dir: Path) -> ActivationPlan:
        """Prepare activation for shared-storage hosts."""
        (
            environment,
            paths,
            source_map,
            working_directory,
            argv_prefix,
            path_prefixes,
        ) = self._shared_activation(status_dir)
        quoted_remote = self._resolve_shared_remote_python(argv_prefix, path_prefixes)
        bootstrap = build_worker_bootstrap(
            namespace=self.namespace,
            project_root=self.project_root,
            prepared=self.prepared,
            paths=paths,
            source_map=source_map,
            working_directory=working_directory,
            environment=environment,
            argv_prefix=argv_prefix,
            path_prefixes=path_prefixes,
            quoted_remote=quoted_remote,
        )
        return ActivationPlan(
            environment=environment,
            paths=paths,
            source_map=source_map,
            working_directory=str(working_directory),
            quoted_remote=quoted_remote,
            bootstrap=bootstrap,
            status_dir=status_dir,
            path_prefixes=path_prefixes,
            local_status_dir=status_dir,
            prepared_runtime=self.prepared,
            resolved_remote_python=quoted_remote,
        )

    def prepare_nonshared(  # noqa: C901, PLR0912, PLR0915
        self, hosts: Mapping[str, PreparationHost]
    ) -> ActivationPlan:
        """Prepare activation, status directories and wrappers with remote helpers."""
        runtime_handle = self.runtime or self.existing_runtime
        if runtime_handle is None:
            msg = (
                "Nonshared Dask SSH requires a runtime handle for remote "
                "environment and workspace preparation."
            )
            raise ProvisioningError(
                self.remote_code,
                msg,
                phase="activate",
                remediation=self.remote_start_hint,
            )
        roles = HostRoles.from_hosts(
            self.hosts, needs_scheduler_runtime=self.remote_python is None
        )
        worker_hosts = roles.execution_hosts
        preparation_hosts = roles.preparation_hosts
        provider_existing = runtime_handle.environment.provider == "existing"
        if provider_existing and self.remote_python is None:
            msg = (
                "The existing environment does not provide a remote Python "
                "interpreter; set remote_python explicitly."
            )
            raise ProvisioningError(
                self.activate_code,
                msg,
                phase="activate",
                remediation=(
                    "Set remote_python to the interpreter available at the same "
                    "path on every SSH host."
                ),
            )
        env = runtime_handle.environment
        workspace_spec = runtime_handle.workspace
        local_image: Path | None = None
        image_uri = env.image_uri
        if env.provider == "image" and image_uri and "://" not in image_uri:
            image = Path(image_uri).expanduser()
            if not image.is_absolute():
                image = Path(env.root) / image
            if image.is_file():
                local_image = image
        serialized_environment = serialize_environment_spec(env)
        prepared_by_host: dict[str, RemotePreparedRuntime] = {}
        for hostname in preparation_hosts:
            host = hosts[hostname]
            request = PreparationRequest(
                environment=serialized_environment,
                project_root=Path(workspace_spec.root),
                namespace=self.namespace,
                run_id=self.run_id,
                owner_id=self.owner_id,
                user_env=self.user_env,
                remote_store=self.remote_store or env.remote_store,
                remote_workspace=self.remote_workspace,
                create_wrapper=self.remote_python is None,
                local_image=local_image,
                timeout=1800.0,
            )
            result = host.prepare(request)
            prepared_by_host[hostname] = result
            self._cleanup_targets.append((host, result.cleanup_handle))
        if not prepared_by_host:
            msg = "No remote preparation hosts were selected."
            raise ProvisioningError(self.remote_code, msg, phase="detect")
        worker_results = {
            hostname: prepared_by_host[hostname] for hostname in worker_hosts
        }
        worker_target = worker_results[worker_hosts[0]].target
        incompatible = [
            hostname
            for hostname in worker_hosts
            if worker_results[hostname].target != worker_target
        ]
        if incompatible:
            details = "\n".join(
                f"{hostname}: {worker_results[hostname].target.to_dict()}"
                for hostname in worker_hosts
            )
            msg = (
                "Dask SSH worker hosts require different preparation target "
                "platforms and cannot share one cluster runtime: "
                + ", ".join(incompatible)
                + "."
            )
            raise ProvisioningError(
                self.remote_code,
                msg,
                phase="detect",
                details=details,
                remediation=(
                    "Use homogeneous worker hosts (same OS, architecture, libc and "
                    "Python implementation), or configure separate dask-ssh "
                    "executors per platform."
                ),
            )
        self.prepared_hosts = {
            hostname: result.summary() for hostname, result in prepared_by_host.items()
        }
        canonical = worker_results[worker_hosts[0]]
        store_root_text = canonical.remote_store_root
        mismatched_stores = [
            hostname
            for hostname in worker_hosts[1:]
            if worker_results[hostname].remote_store_root != store_root_text
        ]
        if mismatched_stores:
            msg = (
                "Dask SSH worker hosts resolved different remote store roots: "
                f"{store_root_text!r} vs {', '.join(mismatched_stores)}."
            )
            raise ProvisioningError(
                self.remote_code,
                msg,
                phase="detect",
                remediation=(
                    "Configure a common absolute remote_store path on all worker "
                    "hosts or use separate executors."
                ),
            )
        base_signature = worker_signature(canonical)
        mismatched = [
            hostname
            for hostname in worker_hosts[1:]
            if worker_signature(worker_results[hostname]) != base_signature
        ]
        if mismatched:
            detail_lines = [
                f"{hostname}: {signature!r}"
                for hostname in worker_hosts
                for signature in (
                    worker_signature(worker_results[hostname], redact_environment=True),
                )
            ]
            msg = (
                "Dask SSH worker hosts cannot be served by one consistent remote "
                "activation/bootstrap: " + ", ".join(mismatched) + "."
            )
            raise ProvisioningError(
                self.remote_code,
                msg,
                phase="detect",
                details="\n".join(detail_lines),
                remediation=(
                    "Use worker hosts with the same platform, remote store root and "
                    "home paths, or configure separate dask-ssh executors for "
                    "incompatible hosts."
                ),
            )
        self.remote_store_root = store_root_text
        self.last_status_dir = canonical.status_dir
        status_targets: list[tuple[PreparationHost, Mapping[str, str]]] = []
        seen_host_ids: set[str] = set()
        for hostname in worker_hosts:
            host = hosts[hostname]
            if host.host_id in seen_host_ids:
                continue
            seen_host_ids.add(host.host_id)
            status_targets.append((host, worker_results[hostname].cleanup_handle))
        self.last_status_targets = tuple(status_targets)
        self.remote_status_targets = list(status_targets)
        if self.remote_python is not None:
            quoted_remote = quote_remote_python(self.remote_python)
        else:
            entries: list[str] = []
            for hostname in self.hosts:
                result = prepared_by_host[hostname]
                entries.append(quote_remote_command(result.remote_python))
            if entries and all(entry == entries[0] for entry in entries):
                quoted_remote = entries[0]
            else:
                quoted_remote = entries
        self.resolved_remote_python = quoted_remote
        environment = dict(canonical.activation_environment)
        environment.pop("PATH", None)
        paths = canonical.import_paths
        source_map = dict(canonical.source_map)
        working_directory = canonical.working_directory
        path_prefixes = canonical.path_prefixes
        argv_prefix_key = (
            None
            if canonical.environment_provider == "existing"
            else canonical.argv_prefix
        )
        remote_identity = (
            "remote",
            tuple(sorted(worker_hosts)),
            store_root_text,
            canonical.target.to_dict(),
        )
        bootstrap = _build_bootstrap(
            runtime=canonical,
            paths=paths,
            source_map=source_map,
            working_directory=working_directory,
            environment=environment,
            argv_prefix=argv_prefix_key,
            path_prefixes=path_prefixes,
            quoted_remote=quoted_remote,
            remote_identity=remote_identity,
        )
        return ActivationPlan(
            environment=environment,
            paths=paths,
            source_map=source_map,
            working_directory=working_directory,
            quoted_remote=quoted_remote,
            bootstrap=bootstrap,
            status_dir=canonical.status_dir,
            path_prefixes=path_prefixes,
            path_separator=":",
            remote_status_targets=tuple(status_targets),
            remote_worker_env_file=canonical.worker_env_file,
            prepared_runtime=self.prepared,
            resolved_remote_python=quoted_remote,
            remote_store_root=store_root_text,
            prepared_hosts=dict(self.prepared_hosts),
        )
