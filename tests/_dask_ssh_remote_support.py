# ruff: noqa: ARG001, PLR0913
"""Shared fakes and helpers for Dask SSH remote provisioning tests."""

from __future__ import annotations

import posixpath
from concurrent.futures import Future
from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing import Any

import cloudpickle
import distributed
from pytask import Session
from pytask import TaskResult

from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.remote.service import HostDescription
from pytask_parallel.environments.remote.service import PreparationRequest
from pytask_parallel.environments.remote.service import RemotePreparedRuntime
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import ProviderName
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import local_target_platform
from pytask_parallel.executors.dask import ssh as dask_ssh
from pytask_parallel.transports import Payload
from pytask_parallel.transports import RemoteResult

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    import pytest

LINUX_TARGET = TargetPlatform(
    os="linux",
    arch="x86_64",
    libc="glibc",
    python_implementation="cpython",
    python_version="3.12.3",
    conda_subdir="linux-64",
)


class FakeCluster:
    def __init__(self) -> None:
        self.close_calls = 0

    def close(self) -> None:
        self.close_calls += 1


class FakeClient:
    def __init__(
        self,
        *,
        wait_error: Exception | None = None,
        run_error: Exception | None = None,
        run_result: object = None,
        n_workers: int = 1,
    ) -> None:
        self.close_calls = 0
        self.wait_error = wait_error
        self.run_error = run_error
        self.run_result = run_result
        self.n_workers = n_workers
        self.submits: list[tuple[Any, Any, str | None]] = []

    def wait_for_workers(self, n_workers: int, timeout: float | None = None) -> None:
        del n_workers, timeout
        if self.wait_error is not None:
            raise self.wait_error

    def run(self, function: Any, *args: Any, **kwargs: Any) -> Any:
        del function, kwargs
        if self.run_error is not None:
            raise self.run_error
        if self.run_result is not None:
            return self.run_result
        runtime_id = args[0] if args else ""
        return {
            f"tcp://worker-{index}": {
                "ok": True,
                "host": "worker",
                "pid": 100 + index,
                "runtime_id": runtime_id,
            }
            for index in range(self.n_workers)
        }

    def submit(self, function: Any, data: Any, key: str | None = None) -> Future[Any]:
        self.submits.append((function, data, key))
        future: Future[Any] = Future()
        if isinstance(data, Payload):
            result = TaskResult(
                carry_over_products={},
                warning_reports=[],
                exc_info=None,
                stdout="",
                stderr="",
            )
            future.set_result(RemoteResult(cloudpickle.dumps(result), {}))
        else:
            future.set_result("submitted")
        return future

    def close(self) -> None:
        self.close_calls += 1


@dataclass
class FakeInstall:
    calls: list[dict[str, Any]]
    cluster: FakeCluster
    client: FakeClient


def install_fake_cluster(
    monkeypatch: pytest.MonkeyPatch,
    *,
    client: FakeClient | None = None,
    n_workers: int = 1,
    cluster_error: Exception | None = None,
) -> FakeInstall:
    cluster = FakeCluster()
    client = client or FakeClient(n_workers=n_workers)
    calls: list[dict[str, Any]] = []

    def cluster_factory(**kwargs: Any) -> Any:
        calls.append(kwargs)
        if cluster_error is not None:
            raise cluster_error
        return cluster

    def client_factory(cluster_arg: Any, *, set_as_default: bool = True) -> Any:
        assert cluster_arg is cluster
        assert set_as_default is False
        return client

    monkeypatch.setattr(distributed, "SSHCluster", cluster_factory)
    monkeypatch.setattr(distributed, "Client", client_factory)
    return FakeInstall(calls, cluster, client)


class FakePreparationHost:
    def __init__(
        self,
        hostname: str,
        *,
        target: TargetPlatform | None = None,
        prepare_error: Exception | None = None,
        argv_prefix: tuple[str, ...] | None = None,
        path_prefixes: tuple[str, ...] | None = None,
        activation_environment: Mapping[str, str] | None = None,
        store_override: str | None = None,
    ) -> None:
        self.hostname = hostname
        self.host_id = f"fake:{hostname}"
        self.build_id = f"env-{hostname}"
        self.target = target or local_target_platform()
        self.prepare_error = prepare_error
        self.argv_prefix = argv_prefix
        self.path_prefixes = path_prefixes
        self.activation_environment = dict(activation_environment or {})
        self.store_override = store_override
        self.prepare_requests: list[PreparationRequest] = []
        self.cleanup_handles: list[Mapping[str, str]] = []
        self.status_records_list: list[dict[str, Any]] = []
        self.probe_result = True
        self.probe_paths: list[list[str]] = []

    def describe(self) -> HostDescription:
        return HostDescription(
            target=self.target,
            home="/home/tester",
            python_executable="/usr/bin/python3",
            default_path="/usr/local/bin:/usr/bin:/bin",
        )

    def prepare(self, request: PreparationRequest) -> RemotePreparedRuntime:
        self.prepare_requests.append(request)
        if self.prepare_error is not None:
            raise self.prepare_error
        configured = request.remote_store or "/home/tester/.pytask/store"
        if configured.startswith("~/"):
            configured = posixpath.join("/home/tester", configured[2:])
        elif not configured.startswith("/"):
            configured = posixpath.join("/home/tester", configured)
        store_root = posixpath.normpath(self.store_override or configured)
        workspace = (
            f"{store_root}/{request.namespace}/workspaces/{request.run_id}/project"
        )
        provider = str(request.environment.get("provider", "uv"))
        name = str(request.environment.get("name", "project"))
        if provider == "pixi":
            pixi_environment = (request.environment.get("selection") or {}).get(
                "pixi_environment"
            ) or "default"
            env_root = f"{workspace}/.pixi/envs/{pixi_environment}"
            launch_python = f"{env_root}/bin/python"
        elif provider == "existing":
            env_root = workspace
            launch_python = "/usr/bin/python3"
        else:
            env_root = f"{workspace}/.pytask/envs/{name}"
            launch_python = f"{env_root}/bin/python"
        status = f"{store_root}/{request.namespace}/status/{request.run_id}"
        argv_prefix = (
            tuple(self.argv_prefix)
            if self.argv_prefix is not None
            else (launch_python,)
        )
        wrapper: str | None = None
        if request.create_wrapper and len(argv_prefix) > 1:
            wrapper = (
                f"{store_root}/{request.namespace}/wrappers/"
                f"{request.owner_id}/{request.run_id}/worker"
            )
        remote_python = wrapper or argv_prefix[0]
        environment = {"PYTHONPATH": workspace}
        if provider != "existing":
            environment["VIRTUAL_ENV"] = env_root
        environment.update(self.activation_environment)
        path_prefixes = self.path_prefixes
        if path_prefixes is None:
            path_prefixes = () if provider == "existing" else (f"{env_root}/bin",)
        return RemotePreparedRuntime(
            host_id=self.host_id,
            environment_key=self.build_id,
            environment_provider=provider,
            environment_root=env_root,
            workspace_root=workspace,
            target=self.target,
            activation_environment=environment,
            path_prefixes=path_prefixes,
            import_paths=(workspace,),
            source_map={str(request.project_root): workspace},
            working_directory=workspace,
            argv_prefix=argv_prefix,
            remote_python=remote_python,
            status_dir=status,
            worker_env_file=f"{status}/activation-env",
            wrapper_path=wrapper,
            remote_store_root=store_root,
            cleanup_handle={
                "store_root": store_root,
                "namespace": request.namespace,
                "run_id": request.run_id,
                "owner_id": request.owner_id,
                "build_id": self.build_id,
            },
        )

    def cleanup(self, handle: Mapping[str, str]) -> None:
        self.cleanup_handles.append(handle)

    def status_records(self, handle: Mapping[str, str]) -> list[dict[str, Any]]:
        del handle
        return list(self.status_records_list)

    def probe_shared(self, paths: Any, token: Any) -> bool:
        del token
        self.probe_paths.append(list(paths))
        return self.probe_result


def install_fake_hosts(
    monkeypatch: pytest.MonkeyPatch,
    hosts: dict[str, FakePreparationHost],
) -> list[tuple[str, str]]:
    calls: list[tuple[str, str]] = []

    def make(host: str, options: Mapping[str, Any], *, helper_python: str = "python3"):
        del options
        calls.append((host, helper_python))
        return hosts[host]

    monkeypatch.setattr(dask_ssh, "_make_remote_host", make)
    return calls


def make_session(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    provider: ProviderName = "uv",
) -> Session:
    project = tmp_path / "project"
    project.mkdir(parents=True, exist_ok=True)
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    name = "existing" if provider == "existing" else "project"
    spec = EnvironmentSpec(
        name=name,
        provider=provider,
        root=project,
        store=project / ".pytask" / "store",
        source_roots=(".",),
    )
    manager = RuntimeManager()
    environments = {
        name: spec,
        "existing": EnvironmentSpec(
            name="existing",
            provider="existing",
            root=project,
            store=project / ".pytask" / "store",
        ),
    }
    config = {
        "root": project,
        "_environments": environments,
        "_workspace_spec": WorkspaceSpec(root=project),
        "_environment_manager": manager,
    }
    return Session(config=config)
