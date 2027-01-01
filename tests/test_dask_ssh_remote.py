# ruff: noqa: ARG001, PLR0915
"""High-level tests for nonshared/automatic Dask SSH remote preparation."""

from __future__ import annotations

import json
import shlex
import sys
import types
from dataclasses import replace
from typing import Any
from typing import cast

import distributed
import pytest
from pytask import Session
from pytask import TaskWithoutPath
from pytask import TaskWorker

from pytask_parallel.adapters import create_dask_executor
from pytask_parallel.adapters import pytask_unconfigure
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.executors.dask import ssh as dask_ssh
from pytask_parallel.executors.dask.backend import DaskBackend
from pytask_parallel.executors.dask.ssh import DaskSSHDeployment
from pytask_parallel.executors.dask.worker import BOOTSTRAP_ENV
from pytask_parallel.executors.dask.worker import ENV_FILE_ENV
from pytask_parallel.executors.dask.worker import PATH_PREFIXES_ENV
from pytask_parallel.executors.dask.worker import decode_bootstrap
from tests._dask_ssh_remote_support import LINUX_TARGET
from tests._dask_ssh_remote_support import FakeClient
from tests._dask_ssh_remote_support import FakePreparationHost
from tests._dask_ssh_remote_support import install_fake_cluster
from tests._dask_ssh_remote_support import install_fake_hosts
from tests._dask_ssh_remote_support import make_session


@pytest.fixture
def fake_asyncssh(monkeypatch):
    monkeypatch.setitem(sys.modules, "asyncssh", types.ModuleType("asyncssh"))


def _create_ssh_executor(  # noqa: PLR0913
    session: Session,
    *,
    worker: TaskWorker,
    hosts: Any = None,
    connect_options: Any = None,
    remote_python: Any = None,
    worker_options: Any = None,
    scheduler_options: Any = None,
    worker_class: str = "distributed.Nanny",
    n_workers: int | None = None,
    transport: str | None = None,
    environment: str | None = None,
    filesystem: Any = None,
    remote_store: Any = None,
    remote_workspace: Any = None,
    worker_start_timeout: float = 60.0,
) -> Any:
    deployment: dict[str, Any] = {
        "type": "ssh",
        "hosts": hosts,
        "connect_options": connect_options,
        "remote_python": remote_python,
        "worker_options": worker_options,
        "scheduler_options": scheduler_options,
        "worker_class": worker_class,
        "worker_start_timeout": worker_start_timeout,
    }
    if filesystem is not None:
        deployment["filesystem"] = filesystem
    if remote_store is not None:
        deployment["remote_store"] = remote_store
    if remote_workspace is not None:
        deployment["remote_workspace"] = remote_workspace
    return create_dask_executor(
        session,
        worker=worker,
        n_workers=n_workers,
        transport=transport,
        environment=environment,
        deployment=deployment,
    )


def test_remote_options_validate_filesystem_remote_store_and_transport(tmp_path):
    session = Session(config={"root": tmp_path})
    with pytest.raises(ValueError, match="filesystem"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=["s", "w"],
            filesystem="bad",
            remote_python=sys.executable,
        )
    with pytest.raises(ValueError, match="remote_store"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=["s", "w"],
            filesystem="shared",
            remote_store="/store",
            remote_python=sys.executable,
        )
    with pytest.raises(ValueError, match="remote_store"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=["s", "w"],
            filesystem="nonshared",
            remote_store=cast("Any", 123),
            remote_python=sys.executable,
        )
    with pytest.raises(ValueError, match="remote_workspace"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=["s", "w"],
            filesystem="shared",
            remote_workspace="/srv/projects/research",
            remote_python=sys.executable,
        )
    with pytest.raises(ValueError, match="remote_workspace"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=["s", "w"],
            filesystem="nonshared",
            remote_workspace=cast("Any", 123),
            remote_python=sys.executable,
        )
    with pytest.raises(ProvisioningError, match="transport='direct'"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=["s", "w"],
            filesystem="nonshared",
            remote_python=sys.executable,
            transport="direct",
        )
    with pytest.raises(ValueError, match="remote_python"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=["s", "w"],
            filesystem="nonshared",
        )


def test_ssh_config_for_host_maps_options_and_rejects_secrets():
    config = dask_ssh.ssh_config_for_host(
        "worker.test",
        {
            "username": "alice",
            "port": 2222,
            "client_keys": ["/keys/a", "/keys/b"],
            "known_hosts": "/keys/known",
            "connect_timeout": 5,
            "keepalive_interval": 15,
        },
        helper_python="/opt/helper/bin/python",
    )
    assert config.host == "worker.test"
    assert config.user == "alice"
    assert config.port == 2222
    assert config.identity_file == "/keys/a"
    assert config.additional_identity_files == ("/keys/b",)
    assert config.known_hosts_file == "/keys/known"
    assert config.strict_host_key_checking == "yes"
    assert config.connect_timeout == 5
    assert config.server_alive_interval == 15
    assert config.helper_python == "/opt/helper/bin/python"

    with pytest.raises(ProvisioningError, match="password"):
        dask_ssh.ssh_config_for_host("worker.test", {"password": "secret"})
    with pytest.raises(ProvisioningError, match="not supported"):
        dask_ssh.ssh_config_for_host("worker.test", {"unknown": "value"})


def test_nonshared_preparation_builds_activation_and_cleans_up(
    tmp_path, monkeypatch, fake_asyncssh
):
    session = make_session(tmp_path, monkeypatch)
    hosts = {name: FakePreparationHost(name) for name in ("scheduler", "worker")}
    install_fake_hosts(monkeypatch, hosts)
    install = install_fake_cluster(monkeypatch, n_workers=1)
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        environment="project",
        filesystem="nonshared",
        remote_store="/scratch/store",
        worker_options={"env": {"USER_TOKEN": "secret-user-value"}},
    )
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        result = future.result(10)
        assert getattr(result, "exc_info", None) is None
        assert len(hosts["scheduler"].prepare_requests) == 1
        assert len(hosts["worker"].prepare_requests) == 1
        request = hosts["worker"].prepare_requests[0]
        assert request.project_root == tmp_path / "project"
        assert request.remote_store == "/scratch/store"
        assert request.user_env == {"USER_TOKEN": "secret-user-value"}
        assert request.create_wrapper is True
        assert request.remote_workspace is None
        assert request.project_root == tmp_path / "project"
        kwargs = install.calls[0]
        env = kwargs["worker_options"]["env"]
        assert env["PYTASK_DASK_STATUS"].startswith("/scratch/store/runs/")
        assert env[ENV_FILE_ENV].endswith("/activation-env")
        workspace = "/scratch/store/projects/project"
        env_root = f"{workspace}/.pytask/envs/project"
        assert env[PATH_PREFIXES_ENV] == f"{env_root}/bin"
        assert "USER_TOKEN" not in json.dumps(kwargs, default=str)
        assert "secret-user-value" not in json.dumps(kwargs, default=str)
        assert shlex.split(kwargs["remote_python"]) == [f"{env_root}/bin/python"]
        bootstrap = decode_bootstrap(env[BOOTSTRAP_ENV])
        assert bootstrap.working_directory == workspace
        assert bootstrap.source_map == {
            str(tmp_path / "project"): next(iter(bootstrap.source_map.values()))
        }
        backend = executor.backend.worker_backend
        assert isinstance(backend, DaskBackend)
        assert isinstance(backend.deployment, DaskSSHDeployment)
        summary = backend.summary()
        assert summary["resolved_filesystem"] == "nonshared"
        assert summary["remote_store_root"] == "/scratch/store"
        assert summary["host_roles"]["preparation_hosts"] == [
            "scheduler",
            "worker",
        ]
        assert summary["prepared_hosts"]["worker"]["workspace_root"] == workspace
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
        session.config.clear()
    assert len(hosts["scheduler"].cleanup_handles) == 1
    assert len(hosts["worker"].cleanup_handles) == 1
    assert install.cluster.close_calls == 1
    assert install.client.close_calls == 1


def test_nonshared_multi_host_homogeneous_and_incompatible(
    tmp_path, monkeypatch, fake_asyncssh
):
    session = make_session(tmp_path, monkeypatch)
    hosts = {
        "scheduler": FakePreparationHost("scheduler", target=LINUX_TARGET),
        "worker1": FakePreparationHost("worker1", target=LINUX_TARGET),
        "worker2": FakePreparationHost("worker2", target=LINUX_TARGET),
    }
    install_fake_hosts(monkeypatch, hosts)
    install = install_fake_cluster(monkeypatch, n_workers=2)
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1", "worker2"],
        remote_python="/usr/bin/python3",
        environment="project",
        filesystem="nonshared",
        remote_store="/store",
        n_workers=2,
    )
    try:
        result = executor.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(
            10
        )
        assert getattr(result, "exc_info", None) is None
        assert len(hosts["scheduler"].prepare_requests) == 0
        assert len(hosts["worker1"].prepare_requests) == 1
        assert len(hosts["worker2"].prepare_requests) == 1
        requests = [
            hosts["worker1"].prepare_requests[0],
            hosts["worker2"].prepare_requests[0],
        ]
        assert all(request.create_wrapper is False for request in requests)
        assert hosts["worker1"].prepare_requests[0].create_wrapper is False
        assert hosts["worker1"].build_id != hosts["worker2"].build_id
        kwargs = install.calls[0]
        assert kwargs["remote_python"] == "/usr/bin/python3"
        backend = executor.backend.worker_backend
        assert isinstance(backend, DaskBackend)
        assert isinstance(backend.deployment, DaskSSHDeployment)
        assert set(backend.summary()["prepared_hosts"]) == {"worker1", "worker2"}
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    assert len(hosts["worker1"].cleanup_handles) == 1
    assert len(hosts["worker2"].cleanup_handles) == 1

    session2 = make_session(tmp_path / "other", monkeypatch)
    bad_hosts = {
        "scheduler": FakePreparationHost("scheduler", target=LINUX_TARGET),
        "worker1": FakePreparationHost("worker1", target=LINUX_TARGET),
        "worker2": FakePreparationHost(
            "worker2",
            target=TargetPlatform(
                os="linux", arch="aarch64", libc="glibc", python_version="3.12"
            ),
        ),
    }
    install_fake_hosts(monkeypatch, bad_hosts)
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        distributed,
        "SSHCluster",
        lambda **kwargs: calls.append(kwargs),
    )
    executor2 = _create_ssh_executor(
        session2,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1", "worker2"],
        remote_python="/usr/bin/python3",
        environment="project",
        filesystem="nonshared",
        remote_store="/store",
        n_workers=2,
    )
    with pytest.raises(ProvisioningError) as exc_info:
        executor2.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(10)
    assert "target platforms" in str(exc_info.value)
    assert calls == []
    assert len(bad_hosts["worker1"].cleanup_handles) == 1
    assert len(bad_hosts["worker2"].cleanup_handles) == 1
    executor2.shutdown(())
    executor.shutdown(())
    pytask_unconfigure(session2)
    pytask_unconfigure(session)


def test_nonshared_incompatible_activation_and_store_fail(
    tmp_path, monkeypatch, fake_asyncssh
):
    session = make_session(tmp_path, monkeypatch)
    hosts = {
        "scheduler": FakePreparationHost("scheduler"),
        "worker1": FakePreparationHost("worker1"),
        "worker2": FakePreparationHost(
            "worker2",
            activation_environment={"EXTRA": "secret-activation-value"},
        ),
    }
    install_fake_hosts(monkeypatch, hosts)
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1", "worker2"],
        remote_python="/usr/bin/python3",
        environment="project",
        filesystem="nonshared",
        remote_store="/store",
        n_workers=2,
    )
    with pytest.raises(ProvisioningError, match="consistent remote") as exc_info:
        executor.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(10)
    assert "secret-activation-value" not in str(exc_info.value)
    assert "***" in str(exc_info.value)
    assert hosts["worker1"].cleanup_handles
    assert hosts["worker2"].cleanup_handles
    executor.shutdown(())
    pytask_unconfigure(session)

    session2 = make_session(tmp_path / "other", monkeypatch)
    hosts2 = {
        "scheduler": FakePreparationHost("scheduler"),
        "worker1": FakePreparationHost("worker1", store_override="/store-a"),
        "worker2": FakePreparationHost("worker2", store_override="/store-b"),
    }
    install_fake_hosts(monkeypatch, hosts2)
    executor2 = _create_ssh_executor(
        session2,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1", "worker2"],
        remote_python="/usr/bin/python3",
        environment="project",
        filesystem="nonshared",
        remote_store="/store",
        n_workers=2,
    )
    with pytest.raises(ProvisioningError, match="different remote store roots"):
        executor2.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(10)
    executor2.shutdown(())
    pytask_unconfigure(session2)


def test_nonshared_wrapper_for_multitoken_activation(
    tmp_path, monkeypatch, fake_asyncssh
):
    session = make_session(tmp_path, monkeypatch)
    hosts = {
        "scheduler": FakePreparationHost(
            "scheduler", argv_prefix=("apptainer", "exec", "/image.sif", "python")
        ),
        "worker": FakePreparationHost(
            "worker", argv_prefix=("apptainer", "exec", "/image.sif", "python")
        ),
    }
    install_fake_hosts(monkeypatch, hosts)
    install = install_fake_cluster(monkeypatch, n_workers=1)
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        environment="project",
        filesystem="nonshared",
        remote_store="/store",
        remote_workspace="/srv/projects/research",
    )
    try:
        result = executor.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(
            10
        )
        assert getattr(result, "exc_info", None) is None
        kwargs = install.calls[0]
        remote_python = shlex.split(kwargs["remote_python"])[0]
        assert remote_python.startswith("/store/runs/")
        assert remote_python.endswith("/wrappers/worker")
        assert hosts["worker"].prepare_requests[0].create_wrapper is True
        assert hosts["worker"].prepare_requests[0].remote_workspace == (
            "/srv/projects/research"
        )
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    assert hosts["worker"].cleanup_handles


def test_nonshared_prepare_error_cleanup(tmp_path, monkeypatch, fake_asyncssh):
    session2 = make_session(tmp_path / "other", monkeypatch)
    good = FakePreparationHost("scheduler")
    failing = FakePreparationHost(
        "worker",
        prepare_error=ProvisioningError(
            "PYTASK-ENV-130", "remote failed", phase="prepare"
        ),
    )
    install_fake_hosts(monkeypatch, {"scheduler": good, "worker": failing})
    install_fake_cluster(monkeypatch, n_workers=1)
    executor2 = _create_ssh_executor(
        session2,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        environment="project",
        filesystem="nonshared",
        remote_store="/store",
    )
    with pytest.raises(ProvisioningError, match="remote failed"):
        executor2.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(10)
    assert len(good.cleanup_handles) == 1
    executor2.shutdown(())
    pytask_unconfigure(session2)


def test_auto_detection_and_shared_branch(tmp_path, monkeypatch, fake_asyncssh):
    session = make_session(tmp_path, monkeypatch, provider="existing")
    host = FakePreparationHost("worker")
    install_fake_hosts(monkeypatch, {"scheduler": host, "worker": host})
    install = install_fake_cluster(monkeypatch, n_workers=1)
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        environment="existing",
        remote_python="/usr/bin/python3",
        filesystem="auto",
    )
    try:
        # local target matches; probe_shared returns True -> shared branch.
        result = executor.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(
            10
        )
        assert getattr(result, "exc_info", None) is None
        assert host.prepare_requests == []
        assert host.probe_paths
        backend = executor.backend.worker_backend
        assert isinstance(backend, DaskBackend)
        assert isinstance(backend.deployment, DaskSSHDeployment)
        assert backend.summary()["resolved_filesystem"] == "shared"
        assert install.calls
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)

    session2 = make_session(tmp_path / "other", monkeypatch, provider="existing")
    host2 = FakePreparationHost("worker")
    host2.probe_result = False
    install_fake_hosts(monkeypatch, {"scheduler": host2, "worker": host2})
    install_fake_cluster(monkeypatch, n_workers=1)
    executor2 = _create_ssh_executor(
        session2,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        environment="existing",
        remote_python="/usr/bin/python3",
        filesystem="auto",
    )
    try:
        result = executor2.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(
            10
        )
        assert getattr(result, "exc_info", None) is None
        assert len(host2.prepare_requests) == 1
        backend2 = executor2.backend.worker_backend
        assert isinstance(backend2, DaskBackend)
        assert isinstance(backend2.deployment, DaskSSHDeployment)
        assert backend2.summary()["resolved_filesystem"] == "nonshared"
    finally:
        executor2.shutdown(())
        pytask_unconfigure(session2)
    assert host2.cleanup_handles

    session3 = make_session(tmp_path / "third", monkeypatch, provider="existing")
    host3 = FakePreparationHost("worker", target=LINUX_TARGET)
    install_fake_hosts(monkeypatch, {"scheduler": host3, "worker": host3})
    install_fake_cluster(monkeypatch, n_workers=1)
    executor3 = _create_ssh_executor(
        session3,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        environment="existing",
        remote_python="/usr/bin/python3",
        filesystem="auto",
    )
    try:
        result = executor3.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(
            10
        )
        assert getattr(result, "exc_info", None) is None
        backend3 = executor3.backend.worker_backend
        assert isinstance(backend3, DaskBackend)
        assert isinstance(backend3.deployment, DaskSSHDeployment)
        assert backend3.summary()["resolved_filesystem"] == "nonshared"
    finally:
        executor3.shutdown(())
        pytask_unconfigure(session3)


def test_nonshared_verification_failure_includes_status_and_cleans_up(
    tmp_path, monkeypatch, fake_asyncssh, caplog
):
    session = make_session(tmp_path, monkeypatch)
    hosts = {
        "scheduler": FakePreparationHost("scheduler"),
        "worker": FakePreparationHost("worker"),
    }
    hosts["worker"].status_records_list = [
        {
            "ok": False,
            "host": "worker",
            "address": "tcp://worker",
            "pid": 123,
            "message": "preload failed",
            "error": "Traceback\nValueError: bad",
        }
    ]
    install_fake_hosts(monkeypatch, hosts)
    install = install_fake_cluster(
        monkeypatch, client=FakeClient(wait_error=RuntimeError("no workers"))
    )
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        environment="project",
        filesystem="nonshared",
        remote_store="/store",
    )
    with pytest.raises(ProvisioningError) as exc_info:
        executor.submit(TaskWithoutPath(name="t", function=lambda: 1)).result(10)
    assert "preload failed" in str(exc_info.value)
    assert len(hosts["worker"].cleanup_handles) == 1
    assert len(hosts["scheduler"].cleanup_handles) == 1
    assert install.cluster.close_calls == 1
    executor.shutdown(())
    pytask_unconfigure(session)


def test_shared_rejects_environment_table_remote_store(tmp_path, monkeypatch):
    session = make_session(tmp_path, monkeypatch)
    spec = session.config["_environments"]["project"]
    session.config["_environments"]["project"] = replace(spec, remote_store="/store")
    with pytest.raises(ValueError, match="remote_store"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=["scheduler", "worker"],
            filesystem="shared",
            remote_python="/usr/bin/python3",
            environment="project",
        )
