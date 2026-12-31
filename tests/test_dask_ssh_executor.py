# ruff: noqa: ARG001
from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
import time
import types
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING
from typing import Any
from unittest.mock import Mock

import distributed
import pytest
from distributed import LocalCluster
from pytask import ExitCode
from pytask import PathNode
from pytask import Session
from pytask import TaskWithoutPath
from pytask import TaskWorker
from pytask import build

from pytask_parallel.adapters import create_dask_executor
from pytask_parallel.adapters import pytask_unconfigure
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.manager import PreparedRuntime
from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.executors.dask import worker as dask_worker
from pytask_parallel.executors.dask.backend import DaskBackend
from pytask_parallel.executors.dask.ssh import DaskSSHDeployment
from pytask_parallel.executors.dask.ssh import _create_ssh_cluster
from pytask_parallel.executors.dask.ssh import _quote_remote_command
from pytask_parallel.executors.dask.ssh import _remove_wrapper
from pytask_parallel.executors.dask.ssh import _write_wrapper
from pytask_parallel.executors.dask.worker import BOOTSTRAP_ENV
from pytask_parallel.executors.dask.worker import ENV_FILE_ENV
from pytask_parallel.executors.dask.worker import PATH_PREFIXES_ENV
from pytask_parallel.executors.dask.worker import STATUS_ENV
from pytask_parallel.executors.dask.worker import dask_setup
from pytask_parallel.executors.dask.worker import decode_bootstrap
from pytask_parallel.executors.dask.worker import encode_bootstrap
from pytask_parallel.executors.dask.worker import verify_worker
from pytask_parallel.transports import InlineTransport
from pytask_parallel.transports import Payload
from pytask_parallel.transports import stage_task
from pytask_parallel.workers import bootstrap as bootstrap_module
from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.invocation import WorkerInvocation
from pytask_parallel.workers.serialization import serialize_argument

if TYPE_CHECKING:
    from collections.abc import Callable

UV_MANIFEST = """\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"

[dependency-groups]
test = ["pytest"]
"""

UV_LOCK = """\
version = 1

[[package]]
name = "demo"
version = "0.1.0"
source = { virtual = "." }
"""


@pytest.fixture
def fake_asyncssh(monkeypatch):
    monkeypatch.setitem(sys.modules, "asyncssh", types.ModuleType("asyncssh"))


class FakeCluster:
    def __init__(self) -> None:
        self.close_calls = 0
        self.status = "running"

    def close(self) -> None:
        self.close_calls += 1
        self.status = "closed"


class FakeClient:
    def __init__(
        self,
        *,
        run_result: object = None,
        run_error: Exception | None = None,
        wait_error: Exception | None = None,
        submit_future: Future[Any] | None = None,
        n_workers: int = 1,
    ) -> None:
        self.close_calls = 0
        self.status = "running"
        self.run_error = run_error
        self.run_result = run_result
        self.wait_error = wait_error
        self.submit_future = submit_future
        self.n_workers = n_workers
        self.waited: list[tuple[int, float | None]] = []
        self.runs: list[tuple[Any, tuple[Any, ...], dict[str, Any]]] = []
        self.submits: list[tuple[Any, Any, str | None]] = []

    def wait_for_workers(self, n_workers: int, timeout: float | None = None) -> None:
        self.waited.append((n_workers, timeout))
        if self.wait_error is not None:
            raise self.wait_error

    def run(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        self.runs.append((function, args, kwargs))
        if self.run_error is not None:
            raise self.run_error
        if callable(self.run_result):
            return self.run_result(function, *args, **kwargs)
        if self.run_result is not None:
            return self.run_result
        runtime_id = args[0] if args else ""
        return {
            f"tcp://worker-{index}": {
                "ok": True,
                "host": f"node-{index}",
                "pid": 100 + index,
                "runtime_id": runtime_id,
            }
            for index in range(self.n_workers)
        }

    def submit(self, function: Any, data: Any, key: str | None = None) -> Future[Any]:
        self.submits.append((function, data, key))
        if self.submit_future is not None:
            return self.submit_future
        future: Future[Any] = Future()
        future.set_result("submitted")
        return future

    def close(self) -> None:
        self.close_calls += 1
        self.status = "closed"


@dataclass
class FakeInstall:
    calls: list[dict[str, Any]]
    cluster: FakeCluster
    client: FakeClient


def read_worker_env(options: dict[str, Any]) -> dict[str, str]:
    path = Path(options["env"][ENV_FILE_ENV])
    assert path.is_file()
    data = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def install_fake_cluster(  # noqa: PLR0913
    monkeypatch: pytest.MonkeyPatch,
    *,
    client: FakeClient | None = None,
    cluster: FakeCluster | None = None,
    cluster_error: Exception | None = None,
    client_error: Exception | None = None,
    n_workers: int = 1,
) -> FakeInstall:
    cluster = cluster or FakeCluster()
    client = client or FakeClient(n_workers=n_workers)
    calls: list[dict[str, Any]] = []

    def cluster_factory(**kwargs: Any) -> FakeCluster:
        calls.append(kwargs)
        if cluster_error is not None:
            raise cluster_error
        return cluster

    def client_factory(cluster_arg: Any, *, set_as_default: bool = True) -> FakeClient:
        assert cluster_arg is cluster
        assert set_as_default is False
        if client_error is not None:
            raise client_error
        return client

    monkeypatch.setattr(distributed, "SSHCluster", cluster_factory)
    monkeypatch.setattr(distributed, "Client", client_factory)
    return FakeInstall(calls, cluster, client)


def make_uv_runtime(tmp_path: Path) -> PreparedRuntime:
    project = tmp_path / "project"
    project.mkdir(exist_ok=True)
    source = project
    (source / "src").mkdir(parents=True, exist_ok=True)
    (source / "helper.py").write_text("VALUE = 'project'\n", encoding="utf-8")
    env_root = tmp_path / "env"
    bin_dir = env_root / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    python = bin_dir / ("python.exe" if os.name == "nt" else "python")
    python.write_text("#!/bin/sh\n", encoding="utf-8")
    prepared_env = PreparedEnvironment(
        key="env-key",
        provider="uv",
        root=env_root,
        executable=python,
        launch_prefix=(str(python),),
        path_prefixes=(bin_dir,),
        environment={"VIRTUAL_ENV": str(env_root)},
        source_roots=("src", "."),
    )
    workspace = PreparedWorkspace(root=source)
    return PreparedRuntime(prepared_env, workspace)


def make_image_runtime(tmp_path: Path, *, space: bool = False) -> PreparedRuntime:
    project = tmp_path / ("project with space" if space else "project")
    project.mkdir(exist_ok=True)
    source = project
    image = tmp_path / "image.sif"
    image.write_bytes(b"image")
    prepared_env = PreparedEnvironment(
        key="image-key",
        provider="image",
        root=image,
        launch_prefix=("apptainer", "exec", str(image), "python"),
        source_roots=(".",),
    )
    workspace = PreparedWorkspace(root=source)
    return PreparedRuntime(prepared_env, workspace)


def make_existing_runtime(tmp_path: Path) -> PreparedRuntime:
    project = tmp_path / "project"
    project.mkdir(exist_ok=True)
    prepared_env = PreparedEnvironment(
        key="existing",
        provider="existing",
        root=project,
    )
    workspace = PreparedWorkspace(root=project)
    return PreparedRuntime(
        prepared_env, workspace, fallback_python=Path(sys.executable)
    )


def runtime_session(
    tmp_path: Path,
    runtime: PreparedRuntime,
    monkeypatch: pytest.MonkeyPatch,
    *,
    provider: Any = "uv",
    prepare_calls: list[int] | None = None,
) -> Session:
    spec = EnvironmentSpec(
        name="project",
        provider=provider,
        root=tmp_path,
        store=tmp_path / "store",
    )
    manager = RuntimeManager()

    def ensure_runtime(*_args: Any, **_kwargs: Any) -> PreparedRuntime:
        if prepare_calls is not None:
            prepare_calls.append(1)
        return runtime

    monkeypatch.setattr(manager, "ensure_runtime", ensure_runtime)
    config = {
        "root": tmp_path,
        "_environments": {"project": spec},
        "_workspace_spec": WorkspaceSpec(root=tmp_path),
        "_environment_manager": manager,
    }
    return Session(config=config)


def run_task(name: str = "compute", function: Callable[..., Any] | None = None) -> Any:
    if function is None:

        def function() -> int:
            return 42

    return TaskWithoutPath(name=name, function=function)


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
    worker_start_timeout: float = 60.0,
) -> Any:
    return create_dask_executor(
        session,
        worker=worker,
        n_workers=n_workers,
        transport=transport,
        environment=environment,
        deployment={
            "type": "ssh",
            "hosts": hosts,
            "connect_options": connect_options,
            "remote_python": remote_python,
            "worker_options": worker_options,
            "scheduler_options": scheduler_options,
            "worker_class": worker_class,
            "worker_start_timeout": worker_start_timeout,
        },
    )


def test_option_validation_does_not_start_cluster(tmp_path, fake_asyncssh, monkeypatch):
    cluster_factory = Mock(side_effect=AssertionError("Must not connect"))
    monkeypatch.setattr(distributed, "SSHCluster", cluster_factory)
    session = Session(config={"root": tmp_path})

    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1", "worker2"],
        connect_options=[{"username": "a"}, {"username": "b"}, {"username": "c"}],
        remote_python=sys.executable,
        worker_options={"nthreads": 2},
        scheduler_options={"dashboard_address": None},
        n_workers=4,
    )
    backend = executor.backend.worker_backend
    assert isinstance(backend, DaskBackend)
    assert isinstance(backend.deployment, DaskSSHDeployment)
    assert executor.backend.transport is None
    assert executor.capacity().limit.n_workers == 4
    assert executor.capacity().total.n_workers == 4
    assert backend.per_host_workers == 2
    assert backend.n_workers == 4
    assert backend.runtime is None
    cluster_factory.assert_not_called()
    executor.shutdown(())
    pytask_unconfigure(session)

    base: dict[str, Any] = {
        "hosts": ["scheduler", "worker1"],
        "remote_python": sys.executable,
    }
    invalid_options: list[dict[str, Any]] = [
        {"hosts": None},
        {"hosts": []},
        {"hosts": ["scheduler"]},
        {"hosts": ["scheduler", ""]},
        {"hosts": ["scheduler", "bad host"]},
        {"hosts": [1, "worker"]},
        {"connect_options": []},
        {"connect_options": ["bad", {}]},
        {"connect_options": "bad"},
        {"remote_python": 1},
        {"remote_python": []},
        {"remote_python": ["only"]},
        {"remote_python": ["", "worker"]},
        {"remote_python": "~/bin/python"},
        {"worker_start_timeout": 0},
        {"worker_start_timeout": -1.0},
        {"worker_start_timeout": True},
        {"worker_start_timeout": float("nan")},
        {"worker_start_timeout": "60"},
        {"worker_options": "bad"},
        {"worker_options": {"n_workers": 1}},
        {"worker_options": {"env": {"A": 1}}},
        {"worker_options": {"env": {"": "a"}}},
        {"worker_options": {"preload": []}},
        {"worker_options": {"preload_argv": ["--x"]}},
        {"worker_options": {"bad": object()}},
        {"scheduler_options": "bad"},
        {"scheduler_options": {"bad": object()}},
        {"worker_class": 1},
        {"worker_class": ""},
        {"worker_class": "distributed Nanny"},
        {"n_workers": 0},
        {"n_workers": -1},
        {"n_workers": True},
        {"n_workers": 1.5},
        {"n_workers": "2"},
        {"hosts": ["scheduler", "worker1", "worker2"], "n_workers": 3},
        {"transport": "bad"},
        {"transport": ""},
        {"environment": 1},
    ]
    for override in invalid_options:
        options: dict[str, Any] = {**base, **override}
        with pytest.raises((ValueError, TypeError)):
            _create_ssh_executor(
                Session(config={"root": tmp_path}),
                worker=TaskWorker(),
                **options,
            )


def test_nested_dask_ssh_deployment_submits_through_shared_backend(
    tmp_path, fake_asyncssh, monkeypatch
):
    install = install_fake_cluster(monkeypatch, n_workers=1)
    session = Session(config={"root": tmp_path})
    executor = create_dask_executor(
        session,
        worker=TaskWorker(),
        deployment={
            "type": "ssh",
            "hosts": ["scheduler", "worker"],
            "remote_python": sys.executable,
        },
    )
    backend = executor.backend.worker_backend
    assert isinstance(backend, DaskBackend)
    assert isinstance(backend.deployment, DaskSSHDeployment)
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        assert future.result(10) == "submitted"
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    submitted_func, data, key = install.client.submits[0]
    assert isinstance(submitted_func, WorkerInvocation)
    assert isinstance(data, bytes)
    assert key is not None
    assert install.cluster.close_calls == 1
    assert install.client.close_calls == 1


def test_worker_options_merge_preload_and_env(tmp_path, fake_asyncssh, monkeypatch):
    install = install_fake_cluster(monkeypatch, n_workers=1)
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        remote_python=sys.executable,
        worker_options={
            "nthreads": 2,
            "preload": "custom.preload",
            "preload_argv": ["--flag"],
            "env": {
                "USER_EXTRA": "1",
                "PATH": "/user/bin",
                "PYTHONPATH": "/user/python",
                "SECRET_TOKEN": "super-secret",
            },
        },
    )
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        assert future.result(10) == "submitted"
        options = install.calls[0]["worker_options"]
        merged_env = read_worker_env(options)
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    assert options["nthreads"] == 2
    assert options["preload"] == [dask_worker.PRELOAD_MODULE, "custom.preload"]
    assert options["preload_argv"] == [[], ["--flag"]]
    assert merged_env["USER_EXTRA"] == "1"
    assert merged_env["PATH"] == "/user/bin"
    assert merged_env["PYTHONPATH"] == f"{tmp_path}{os.pathsep}/user/python"
    assert merged_env["SECRET_TOKEN"] == "super-secret"  # noqa: S105
    assert "super-secret" not in json.dumps(options)
    assert PATH_PREFIXES_ENV not in options["env"]
    assert len(decode_bootstrap(options["env"][BOOTSTRAP_ENV]).runtime_key) == 64
    assert "n_workers" not in options or options["n_workers"] == 1
    assert options["n_workers"] == 1


def test_remote_python_required_without_managed_runtime(
    tmp_path, fake_asyncssh, monkeypatch
):
    session = Session(config={"root": tmp_path})
    with pytest.raises(ValueError, match="remote_python"):
        _create_ssh_executor(
            session, worker=TaskWorker(), hosts=["scheduler", "worker"]
        )
    runtime = make_existing_runtime(tmp_path)
    existing_session = runtime_session(
        tmp_path, runtime, monkeypatch, provider="existing"
    )
    with pytest.raises(ValueError, match="remote_python"):
        _create_ssh_executor(
            existing_session,
            worker=TaskWorker(),
            hosts=["scheduler", "worker"],
            environment="project",
        )


def test_n_workers_defaults_to_worker_host_count(tmp_path, fake_asyncssh):
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1", "worker2"],
        remote_python=sys.executable,
    )
    backend = executor.backend.worker_backend
    assert isinstance(backend, DaskBackend)
    assert isinstance(backend.deployment, DaskSSHDeployment)
    assert backend.n_workers == 2
    assert backend.per_host_workers == 1
    assert executor.capacity().limit.n_workers == 2
    executor.shutdown(())
    pytask_unconfigure(session)


def test_transports(tmp_path, fake_asyncssh):
    session = Session(
        config={"root": tmp_path, "_transports": {"cluster": InlineTransport()}}
    )
    names = ["scheduler", "worker"]
    default = _create_ssh_executor(
        session, worker=TaskWorker(), hosts=names, remote_python=sys.executable
    )
    assert default.backend.transport is None
    default.shutdown(())
    inline = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=names,
        remote_python=sys.executable,
        transport="inline",
    )
    assert isinstance(inline.backend.transport, InlineTransport)
    inline.shutdown(())
    named = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=names,
        remote_python=sys.executable,
        transport="cluster",
    )
    assert named.backend.transport is session.config["_transports"]["cluster"]
    named.shutdown(())
    with pytest.raises(ValueError, match="Unknown Dask SSH transport"):
        _create_ssh_executor(
            session,
            worker=TaskWorker(),
            hosts=names,
            remote_python=sys.executable,
            transport="missing",
        )
    pytask_unconfigure(session)


def test_skip_does_not_prepare_and_auto_environment(
    tmp_path, fake_asyncssh, monkeypatch
):
    (tmp_path / "pyproject.toml").write_text(UV_MANIFEST, encoding="utf-8")
    (tmp_path / "uv.lock").write_text(UV_LOCK, encoding="utf-8")
    (tmp_path / "task_skip.py").write_text(
        "import pytask\n"
        "@pytask.mark.skip(reason='not needed')\n"
        "@pytask.task(executor='compute')\n"
        "def task_skip():\n"
        "    raise AssertionError\n",
        encoding="utf-8",
    )

    def forbidden(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("Skipped tasks must not prepare environments")

    monkeypatch.setattr(RuntimeManager, "ensure_runtime", forbidden)
    options = {
        "type": "dask",
        "deployment": {"type": "ssh", "hosts": ["sched", "worker"]},
    }
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={"compute": options},
    )
    assert session.exit_code == ExitCode.OK
    executor_config = session.config["_named_executors"]["compute"]
    assert executor_config["type"] == "dask"
    assert executor_config["deployment"]["type"] == "ssh"
    assert executor_config["deployment"]["hosts"] == ["sched", "worker"]
    assert executor_config["environment"] == "auto"


def test_legacy_dask_ssh_type_is_rejected(tmp_path, fake_asyncssh, capsys):
    (tmp_path / "task_module.py").write_text(
        "import pytask\n@pytask.task(executor='compute')\ndef task_compute(): pass\n",
        encoding="utf-8",
    )
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        default_executor="compute",
        executors={"compute": {"type": "dask-ssh", "hosts": ["sched", "worker"]}},
    )
    assert session.exit_code == ExitCode.CONFIGURATION_FAILED
    output = capsys.readouterr()
    assert "Unknown executor 'dask-ssh'" in output.out + output.err


def test_existing_environment_opt_out_requires_remote_python(
    tmp_path, fake_asyncssh, capsys
):
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        executors={
            "compute": {
                "type": "dask",
                "deployment": {"type": "ssh", "hosts": ["sched", "worker"]},
                "environment": "existing",
            }
        },
    )
    assert session.exit_code != ExitCode.OK
    output = capsys.readouterr()
    assert "remote_python" in output.out + output.err


def test_fake_cluster_receives_activation_and_bootstrap(  # noqa: PLR0915
    tmp_path, fake_asyncssh, monkeypatch
):
    monkeypatch.setenv("SECRET_TOKEN", "do-not-forward")
    runtime = make_uv_runtime(tmp_path)
    calls: list[int] = []
    session = runtime_session(tmp_path, runtime, monkeypatch, prepare_calls=calls)
    install = install_fake_cluster(monkeypatch, n_workers=4)

    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1", "worker2"],
        environment="project",
        remote_python=None,
        n_workers=4,
        worker_start_timeout=30.5,
    )
    try:
        assert calls == []
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 42))
        assert future.result(10) == "submitted"
        assert Path(install.calls[0]["worker_options"]["env"][STATUS_ENV]).is_dir()
        kwargs = install.calls[0]
        merged_env = read_worker_env(kwargs["worker_options"])
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)

    assert len(calls) == 1
    assert len(install.calls) == 1
    assert kwargs["hosts"] == ["scheduler", "worker1", "worker2"]
    assert kwargs["connect_options"] == {}
    assert kwargs["scheduler_options"] == {}
    assert kwargs["worker_class"] == "distributed.Nanny"
    assert kwargs["remote_python"] == shlex.quote(str(runtime.environment.executable))
    options = kwargs["worker_options"]
    assert options["n_workers"] == 2
    assert options["preload"] == [dask_worker.PRELOAD_MODULE]
    env = options["env"]
    assert merged_env["VIRTUAL_ENV"] == str(runtime.environment.root)
    assert "PATH" not in merged_env
    assert env[PATH_PREFIXES_ENV] == str(runtime.environment.path_prefixes[0])
    assert str(runtime.workspace.root / "src") in merged_env["PYTHONPATH"]
    assert str(runtime.workspace.root) in merged_env["PYTHONPATH"]
    assert "SECRET_TOKEN" not in merged_env
    bootstrap = decode_bootstrap(env[BOOTSTRAP_ENV])
    assert bootstrap.import_paths == (
        str(runtime.workspace.root / "src"),
        str(runtime.workspace.root),
    )
    assert bootstrap.source_map == {
        str(runtime.workspace.root): str(runtime.workspace.root)
    }
    assert bootstrap.working_directory == str(tmp_path / "project")
    assert bootstrap.replace_paths is False
    status_dir = Path(env[STATUS_ENV])
    assert not status_dir.exists()
    submitted_func, data, key = install.client.submits[0]
    assert isinstance(submitted_func, WorkerInvocation)
    assert submitted_func.runtime_id == bootstrap.runtime_id
    assert isinstance(data, bytes)
    assert key is not None
    assert key.startswith("pytask_")
    assert install.cluster.close_calls == 1
    assert install.client.close_calls == 1
    assert not status_dir.exists()
    assert install.client.waited == [(4, 30.5)]


def test_remote_python_override_and_status_failure_details(
    tmp_path, fake_asyncssh, monkeypatch
):
    runtime = make_uv_runtime(tmp_path)
    session = runtime_session(tmp_path, runtime, monkeypatch)
    install = install_fake_cluster(monkeypatch, n_workers=1)

    def write_status_and_fail(function: Any, *args: Any, **_kwargs: Any) -> Any:
        status_dir = Path(install.calls[0]["worker_options"]["env"][STATUS_ENV])
        (status_dir / "node-1-555.json").write_text(
            json.dumps(
                {
                    "ok": False,
                    "host": "node-1",
                    "address": "tcp://worker-0",
                    "pid": 555,
                    "message": "preload failed",
                    "error": "Traceback\nFileNotFoundError: shared path missing",
                }
            ),
            encoding="utf-8",
        )
        return {
            "tcp://worker-0": {
                "ok": False,
                "host": "node-1",
                "pid": 555,
                "error": "Traceback\nImportError: missing package",
            }
        }

    install.client.run_result = write_status_and_fail
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1"],
        environment="project",
        remote_python="/custom/python3",
    )
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        with pytest.raises(ProvisioningError, match="verification failed") as exc_info:
            future.result(10)
        message = str(exc_info.value)
        assert "node-1" in message
        assert "555" in message
        assert "missing package" in message
        assert "preload failed" in message
        assert "shared path missing" in message
        assert "scheduler, worker1" in message
    finally:
        executor.shutdown(())
        executor.shutdown(())
        pytask_unconfigure(session)
    assert install.calls[0]["remote_python"] == "/custom/python3"
    assert install.cluster.close_calls == 1
    assert install.client.close_calls == 1


def test_image_wrapper_and_path_quoting(tmp_path, fake_asyncssh, monkeypatch):
    runtime = make_image_runtime(tmp_path, space=True)
    session = runtime_session(tmp_path, runtime, monkeypatch, provider="image")
    install = install_fake_cluster(monkeypatch, n_workers=1)
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker1"],
        environment="project",
    )
    wrapper: Path | None = None
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        assert future.result(10) == "submitted"
        kwargs = install.calls[0]
        status_dir = Path(kwargs["worker_options"]["env"][STATUS_ENV])
        activation = runtime.activate(base_env={}, extra_binds=(status_dir,))
        expected = "#!/bin/sh\nexec " + shlex.join(activation.argv_prefix) + ' "$@"\n'
        wrapper = Path(shlex.split(kwargs["remote_python"])[0])
        assert wrapper.is_file()
        content = wrapper.read_text(encoding="utf-8")
        assert content == expected
        assert "project with space" in content
        assert f"{status_dir}:{status_dir}" in content
        options = kwargs["worker_options"]
        merged_env = read_worker_env(options)
        assert str(runtime.workspace.root) in merged_env["PYTHONPATH"]
        if os.name == "posix":
            assert wrapper.stat().st_mode & 0o100
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    assert wrapper is not None
    assert not wrapper.exists()
    assert not wrapper.parent.exists()


def test_existing_and_no_runtime_bootstrap(tmp_path, fake_asyncssh, monkeypatch):
    session = Session(config={"root": tmp_path})
    install = install_fake_cluster(monkeypatch, n_workers=1)
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
    )
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        assert future.result(10) == "submitted"
        options = install.calls[0]["worker_options"]
        env = options["env"]
        merged_env = read_worker_env(options)
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    assert "PATH" not in merged_env
    assert merged_env["PYTHONPATH"] == str(tmp_path)
    assert PATH_PREFIXES_ENV not in env
    bootstrap = decode_bootstrap(env[BOOTSTRAP_ENV])
    assert bootstrap.import_paths == (str(tmp_path),)
    assert bootstrap.working_directory == str(tmp_path)
    assert bootstrap.source_map == {}
    assert bootstrap.replace_paths is False

    existing = make_existing_runtime(tmp_path)
    calls: list[int] = []
    existing_session = runtime_session(
        tmp_path, existing, monkeypatch, provider="existing", prepare_calls=calls
    )
    install2 = install_fake_cluster(monkeypatch, n_workers=1)
    executor2 = _create_ssh_executor(
        existing_session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
        environment="project",
    )
    try:
        assert calls == []
        future = executor2.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        assert future.result(10) == "submitted"
        options2 = install2.calls[0]["worker_options"]
        env2 = options2["env"]
        merged_env2 = read_worker_env(options2)
    finally:
        executor2.shutdown(())
        pytask_unconfigure(existing_session)
    assert calls == [1]
    assert merged_env2["PYTHONPATH"] == str(existing.workspace.root)
    bootstrap2 = decode_bootstrap(env2[BOOTSTRAP_ENV])
    assert bootstrap2.import_paths == (str(existing.workspace.root),)
    assert bootstrap2.working_directory == str(existing.workspace.root)


def test_missing_optional_packages(tmp_path, monkeypatch):
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
    )
    monkeypatch.setitem(sys.modules, "asyncssh", None)
    try:
        with pytest.raises(ProvisioningError, match="asyncssh") as exc_info:
            executor.submit(TaskWithoutPath(name="compute", function=lambda: 1)).result(
                10
            )
        assert "pip install asyncssh" in str(exc_info.value)
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)

    executor2 = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
    )
    monkeypatch.setitem(sys.modules, "distributed", None)
    try:
        with pytest.raises(ProvisioningError, match="distributed"):
            executor2.submit(
                TaskWithoutPath(name="compute", function=lambda: 1)
            ).result(10)
    finally:
        executor2.shutdown(())
        pytask_unconfigure(session)


def test_patched_ssh_cluster_does_not_require_asyncssh(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "asyncssh", None)
    install = install_fake_cluster(monkeypatch, n_workers=1)
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "worker"],
        remote_python=sys.executable,
    )
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        assert future.result(10) == "submitted"
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    assert len(install.client.submits) == 1


def test_startup_failure_cleanup_and_diagnostics(tmp_path, fake_asyncssh, monkeypatch):
    session = Session(config={"root": tmp_path})
    cluster_factory = Mock(side_effect=RuntimeError("ssh unreachable"))
    monkeypatch.setattr(distributed, "SSHCluster", cluster_factory)
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
    )
    try:
        with pytest.raises(ProvisioningError, match="Failed to start Dask SSH") as exc:
            executor.submit(TaskWithoutPath(name="compute", function=lambda: 1)).result(
                10
            )
        message = str(exc.value)
        assert "sched, worker" in message
        assert "ssh unreachable" in message
        assert "asyncssh" in message
        assert "remote_python" in message
        assert "shared" in message
    finally:
        executor.shutdown(())
        executor.shutdown(())
        pytask_unconfigure(session)
    cluster_factory.assert_called_once()

    install = install_fake_cluster(
        monkeypatch, client_error=ConnectionError("no client")
    )
    executor2 = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
    )
    try:
        with pytest.raises(ProvisioningError, match="Failed to connect"):
            executor2.submit(
                TaskWithoutPath(name="compute", function=lambda: 1)
            ).result(10)
    finally:
        executor2.shutdown(())
        pytask_unconfigure(session)
    assert install.cluster.close_calls == 1
    assert install.client.close_calls == 0


def test_worker_class_rejection(tmp_path, fake_asyncssh, monkeypatch):
    install_fake_cluster(monkeypatch)
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
        worker_class="distributed.Worker",
    )
    try:
        with pytest.raises(ValueError, match="Nanny"):
            executor.submit(TaskWithoutPath(name="compute", function=lambda: 1)).result(
                10
            )
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)


def test_pending_cancel_and_shutdown(tmp_path, fake_asyncssh, monkeypatch):
    pending: Future[Any] = Future()
    install = install_fake_cluster(
        monkeypatch,
        client=FakeClient(submit_future=pending, n_workers=1),
    )
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
    )
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        deadline = time.monotonic() + 10
        client = install.client
        while not client.submits and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(client.submits) == 1
        assert future.cancel() is False
        deadline = time.monotonic() + 10
        while not future.cancelled() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert future.cancelled()
    finally:
        executor.shutdown(())
        executor.shutdown(())
        pytask_unconfigure(session)
    assert install.cluster.close_calls == 1
    assert install.client.close_calls == 1


def test_backend_submit_direct_and_staged_payloads(
    tmp_path, fake_asyncssh, monkeypatch
):
    install = install_fake_cluster(monkeypatch, n_workers=1)
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["sched", "worker"],
        remote_python=sys.executable,
    )
    backend = executor.backend.worker_backend
    assert isinstance(backend, DaskBackend)
    assert isinstance(backend.deployment, DaskSSHDeployment)
    try:
        task = TaskWithoutPath(name="compute", function=lambda: 1)
        backend.initialize()
        direct = backend.submit(task, task).result(10)
        assert direct == "submitted"
        payload, _ = stage_task(task, tmp_path, InlineTransport())
        staged = backend.submit(task, payload).result(10)
        assert staged == "submitted"
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)
    assert isinstance(install.client.submits[0][1], bytes)
    assert isinstance(install.client.submits[1][1], Payload)
    assert backend.bootstrap is not None
    for invocation, _, _ in install.client.submits:
        assert isinstance(invocation, WorkerInvocation)
        assert invocation.runtime_id == backend.bootstrap.runtime_id


def test_dask_worker_bootstrap_roundtrip_and_errors(tmp_path):
    bootstrap = WorkerBootstrap(
        "runtime",
        (str(tmp_path),),
        {str(tmp_path): str(tmp_path / "source")},
        str(tmp_path),
    )
    assert decode_bootstrap(encode_bootstrap(bootstrap)) == bootstrap
    for value in ("", "not-base64!!!"):
        with pytest.raises(ValueError, match="bootstrap"):
            decode_bootstrap(value)
    raw = json.loads(
        __import__("base64").urlsafe_b64decode(encode_bootstrap(bootstrap))
    )
    raw["version"] = 999
    data = (
        __import__("base64")
        .urlsafe_b64encode(json.dumps(raw).encode("utf-8"))
        .decode("ascii")
    )
    with pytest.raises(ValueError, match="bootstrap version"):
        decode_bootstrap(data)


def test_dask_setup_initializes_and_writes_status(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap_module, "_active", None)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.chdir(tmp_path)
    source = tmp_path / "source"
    source.mkdir()
    (source / "module.py").write_text("VALUE = 1\n", encoding="utf-8")
    bootstrap = WorkerBootstrap(
        "runtime", (str(source),), {str(tmp_path): str(source)}, str(tmp_path)
    )
    status_dir = tmp_path / "status"
    status_dir.mkdir()
    monkeypatch.setenv(BOOTSTRAP_ENV, encode_bootstrap(bootstrap))
    monkeypatch.setenv(STATUS_ENV, str(status_dir))
    worker = SimpleNamespace(address="tcp://worker-1")
    dask_setup(worker)
    assert bootstrap_module._active == bootstrap  # noqa: SLF001
    assert verify_worker(bootstrap.runtime_id)["ok"] is True
    status_files = list(status_dir.glob("*.json"))
    assert len(status_files) == 1
    status = json.loads(status_files[0].read_text(encoding="utf-8"))
    assert status["ok"] is True
    assert status["address"] == "tcp://worker-1"
    assert status["runtime_id"] == bootstrap.runtime_id
    assert verify_worker("wrong-runtime")["ok"] is False


def test_dask_setup_reports_missing_shared_path_and_packages(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap_module, "_active", None)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    status_dir = tmp_path / "status"
    status_dir.mkdir()
    monkeypatch.setenv(STATUS_ENV, str(status_dir))
    monkeypatch.delenv(BOOTSTRAP_ENV, raising=False)
    with pytest.raises(RuntimeError, match=BOOTSTRAP_ENV):
        dask_setup(SimpleNamespace(address="tcp://worker-0"))
    for path in status_dir.glob("*.json"):
        path.unlink()
    missing = WorkerBootstrap(
        "runtime", (), {}, str(tmp_path / "missing"), replace_paths=False
    )
    monkeypatch.setenv(BOOTSTRAP_ENV, encode_bootstrap(missing))
    with pytest.raises(FileNotFoundError, match="Shared working directory"):
        dask_setup(SimpleNamespace(address="tcp://worker-1"))
    failures = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in status_dir.glob("*.json")
    ]
    assert len(failures) == 1
    assert failures[0]["ok"] is False
    assert failures[0]["address"] == "tcp://worker-1"
    assert "Shared working directory" in failures[0]["error"]

    for path in status_dir.glob("*.json"):
        path.unlink()
    working = tmp_path / "working"
    working.mkdir()
    bootstrap = WorkerBootstrap("runtime", (), {}, str(working))
    monkeypatch.setenv(BOOTSTRAP_ENV, encode_bootstrap(bootstrap))

    def fail_import(name: str) -> Any:
        if name == "cloudpickle":
            msg = "missing cloudpickle"
            raise ImportError(msg)
        return __import__(name)

    monkeypatch.setattr(dask_worker.importlib, "import_module", fail_import)
    with pytest.raises(ImportError, match="cloudpickle"):
        dask_setup(SimpleNamespace(address="tcp://worker-2"))
    failures = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in status_dir.glob("*.json")
    ]
    assert any("cloudpickle" in item.get("error", "") for item in failures)


def test_dask_setup_prepends_path_prefixes_to_inherited_path(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap_module, "_active", None)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.chdir(tmp_path)
    status_dir = tmp_path / "status"
    status_dir.mkdir()
    bootstrap = WorkerBootstrap("runtime", (), {}, str(tmp_path))
    prefix = tmp_path / "env-bin"
    inherited = tmp_path / "inherited-bin"
    monkeypatch.setenv(BOOTSTRAP_ENV, encode_bootstrap(bootstrap))
    monkeypatch.setenv(STATUS_ENV, str(status_dir))
    monkeypatch.setenv(PATH_PREFIXES_ENV, str(prefix))
    monkeypatch.setenv("PATH", os.pathsep.join([str(inherited), "/remote/bin"]))
    dask_setup(SimpleNamespace(address="tcp://worker-1"))
    parts = os.environ["PATH"].split(os.pathsep)
    assert parts == [str(prefix), str(inherited), "/remote/bin"]


def test_env_file_cannot_override_reserved_control_variables(tmp_path, monkeypatch):
    env_file = tmp_path / "worker-env.json"
    env_file.write_text(
        json.dumps(
            {
                "CUSTOM_FLAG": "ok",
                STATUS_ENV: "/evil/status",
                BOOTSTRAP_ENV: "evil",
                ENV_FILE_ENV: "/evil/env",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv(ENV_FILE_ENV, str(env_file))
    monkeypatch.setenv(STATUS_ENV, str(tmp_path / "real-status"))
    monkeypatch.setenv(BOOTSTRAP_ENV, "real-bootstrap")
    dask_worker._apply_env_file()  # noqa: SLF001
    assert os.environ["CUSTOM_FLAG"] == "ok"
    assert os.environ[STATUS_ENV] == str(tmp_path / "real-status")
    assert os.environ[BOOTSTRAP_ENV] == "real-bootstrap"
    assert os.environ[ENV_FILE_ENV] == str(env_file)


def test_preload_applies_env_file_pythonpath(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap_module, "_active", None)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.chdir(tmp_path)
    module_dir = tmp_path / "extra-modules"
    module_dir.mkdir()
    (module_dir / "preload_helper.py").write_text("VALUE = 42\n", encoding="utf-8")
    bootstrap = WorkerBootstrap("runtime", (), {}, str(tmp_path))
    env_file = tmp_path / "worker-env.json"
    env_file.write_text(json.dumps({"PYTHONPATH": str(module_dir)}), encoding="utf-8")
    monkeypatch.setenv(BOOTSTRAP_ENV, encode_bootstrap(bootstrap))
    monkeypatch.setenv(ENV_FILE_ENV, str(env_file))
    monkeypatch.delenv("PYTHONPATH", raising=False)
    dask_worker._prepare_preload_environment()  # noqa: SLF001
    assert str(module_dir) in sys.path
    sys.modules.pop("preload_helper", None)
    module = __import__("preload_helper")

    assert module.VALUE == 42


def test_dask_setup_applies_env_file_path_prefixes(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap_module, "_active", None)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.chdir(tmp_path)
    status_dir = tmp_path / "status"
    status_dir.mkdir()
    bootstrap = WorkerBootstrap("runtime", (), {}, str(tmp_path))
    host_prefix = tmp_path / "host-env-bin"
    global_prefix = tmp_path / "global-env-bin"
    inherited = tmp_path / "inherited-bin"
    env_file = tmp_path / "activation-env"
    env_file.write_text(
        json.dumps({"PYTASK_DASK_PATH_PREFIXES": str(host_prefix)}),
        encoding="utf-8",
    )
    monkeypatch.setenv(BOOTSTRAP_ENV, encode_bootstrap(bootstrap))
    monkeypatch.setenv(STATUS_ENV, str(status_dir))
    monkeypatch.setenv(ENV_FILE_ENV, str(env_file))
    monkeypatch.setenv(PATH_PREFIXES_ENV, str(global_prefix))
    monkeypatch.setenv("PATH", os.pathsep.join([str(inherited), "/remote/bin"]))
    dask_setup(SimpleNamespace(address="tcp://worker-1"))
    parts = os.environ["PATH"].split(os.pathsep)
    assert parts == [str(host_prefix), str(inherited), "/remote/bin"]
    assert os.environ[PATH_PREFIXES_ENV] == str(host_prefix)


def test_invocation_rejects_runtime_mismatch_before_decoding(tmp_path, monkeypatch):
    monkeypatch.setattr(bootstrap_module, "_active", None)
    marker = tmp_path / "marker"
    task = TaskWithoutPath(
        name="marker",
        function=lambda: marker.write_text("decoded", encoding="utf-8"),
    )
    argument = serialize_argument(task)
    invocation = WorkerInvocation(TaskWorker(), "wrong-runtime")
    with pytest.raises(RuntimeError, match="runtime mismatch"):
        invocation(argument)
    assert not marker.exists()


def _local_ssh_cluster_factory(created: list[dict[str, Any]]) -> Callable[..., Any]:
    def factory(**kwargs: Any) -> LocalCluster:
        options = dict(kwargs["worker_options"])
        per_host = options.pop("n_workers", 1)
        options.pop("preload_argv", None)
        n_workers = per_host * (len(kwargs["hosts"]) - 1)
        cluster = LocalCluster(
            n_workers=n_workers,
            threads_per_worker=1,
            processes=True,
            dashboard_address=None,
            **options,
        )
        created.append({"kwargs": kwargs, "cluster": cluster})
        return cluster

    return factory


@pytest.fixture
def local_clusters(monkeypatch, fake_asyncssh):
    created: list[dict[str, Any]] = []
    monkeypatch.setattr(distributed, "SSHCluster", _local_ssh_cluster_factory(created))
    yield created
    for item in created:
        with suppress(Exception):
            item["cluster"].close()


def test_local_cluster_direct_and_staged_execution(tmp_path, local_clusters):
    (tmp_path / "helper.py").write_text("VALUE = 'from-project'\n", encoding="utf-8")
    (tmp_path / "input.txt").write_text("payload", encoding="utf-8")
    session = Session(config={"root": tmp_path})

    def direct(produces: Path) -> None:
        import importlib  # noqa: PLC0415

        value = importlib.import_module("helper").VALUE
        produces.write_text(value, encoding="utf-8")

    direct_executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "local"],
        remote_python=sys.executable,
    )
    try:
        task = TaskWithoutPath(
            name="direct",
            function=direct,
            produces={"produces": PathNode(path=tmp_path / "direct.txt")},
        )
        result = direct_executor.submit(task).result(60)
        assert result.exc_info is None
        assert (tmp_path / "direct.txt").read_text(encoding="utf-8") == "from-project"
    finally:
        direct_executor.shutdown(())
        pytask_unconfigure(session)

    def staged(inputs: Path, produces: Path) -> None:
        produces.write_text(
            inputs.read_text(encoding="utf-8").upper(), encoding="utf-8"
        )

    staged_session = Session(config={"root": tmp_path})
    staged_executor = _create_ssh_executor(
        staged_session,
        worker=TaskWorker(),
        hosts=["scheduler", "local"],
        remote_python=sys.executable,
        transport="inline",
    )
    try:
        assert isinstance(staged_executor.backend.transport, InlineTransport)
        task = TaskWithoutPath(
            name="staged",
            function=staged,
            depends_on={"inputs": PathNode(path=tmp_path / "input.txt")},
            produces={"produces": PathNode(path=tmp_path / "staged.txt")},
        )
        result = staged_executor.submit(task).result(60)
        assert result.exc_info is None
        assert (tmp_path / "staged.txt").read_text(encoding="utf-8") == "PAYLOAD"
    finally:
        staged_executor.shutdown(())
        pytask_unconfigure(staged_session)
        cluster = local_clusters[0]["cluster"]
        assert cluster.status == distributed.core.Status.closed
    assert len(local_clusters) == 2
    assert local_clusters[0]["cluster"].status == distributed.core.Status.closed


def test_local_cluster_traceback_propagation(tmp_path, local_clusters):
    def fail() -> None:
        msg = "worker boom"
        raise ValueError(msg)

    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "local"],
        remote_python=sys.executable,
    )
    try:
        result = executor.submit(TaskWithoutPath(name="fail", function=fail)).result(60)
        assert result.exc_info is not None
        assert result.exc_info[0] is ValueError
        assert "worker boom" in str(result.exc_info[1])
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)


@pytest.mark.parametrize("staged", [False, True])
def test_local_cluster_build(tmp_path, local_clusters, staged):
    (tmp_path / "task_module.py").write_text(
        "from pathlib import Path\n"
        "def task_compute(produces=Path('result')):\n"
        "    produces.write_text('local ssh')\n",
        encoding="utf-8",
    )
    options: dict[str, Any] = {
        "type": "dask",
        "deployment": {
            "type": "ssh",
            "hosts": ["scheduler", "local"],
            "remote_python": sys.executable,
        },
    }
    if staged:
        options["transport"] = "inline"
    session = build(
        paths=tmp_path,
        experimental={"execution-engine": True},
        default_executor="compute",
        executors={"compute": options},
    )
    assert session.exit_code == ExitCode.OK
    assert (tmp_path / "result").read_text(encoding="utf-8") == "local ssh"
    assert local_clusters[0]["cluster"].status == distributed.core.Status.closed


def test_local_cluster_worker_restart_recovers(tmp_path, local_clusters):
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "local"],
        remote_python=sys.executable,
    )
    backend = executor.backend.worker_backend
    assert isinstance(backend, DaskBackend)
    assert isinstance(backend.deployment, DaskSSHDeployment)
    try:
        first = TaskWithoutPath(
            name="first",
            function=lambda: Path("first.txt").write_text("ok", encoding="utf-8"),
        )
        assert executor.submit(first).result(60).exc_info is None
        assert (tmp_path / "first.txt").is_file()
        client = backend.client
        bootstrap = backend.bootstrap
        assert client is not None
        assert bootstrap is not None
        initial = list(client.scheduler_info()["workers"])
        assert len(initial) == 1
        with pytest.raises(Exception):  # noqa: B017, PT011
            client.run(os._exit, 7, workers=initial)
        deadline = time.monotonic() + 60
        recovered = False
        while time.monotonic() < deadline:
            workers = list(client.scheduler_info()["workers"])
            if len(workers) == 1:
                try:
                    verification = client.run(verify_worker, bootstrap.runtime_id)
                except Exception:  # noqa: BLE001
                    verification = {}
                if (
                    isinstance(verification, dict)
                    and verification
                    and all(
                        isinstance(item, dict) and item.get("ok") is True
                        for item in verification.values()
                    )
                ):
                    recovered = True
                    break
            time.sleep(0.25)
        assert recovered
        second = TaskWithoutPath(
            name="second",
            function=lambda: Path("second.txt").write_text("ok", encoding="utf-8"),
        )
        assert executor.submit(second).result(60).exc_info is None
        assert (tmp_path / "second.txt").is_file()
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)


def test_local_cluster_worker_process_reused_across_tasks(tmp_path, local_clusters):
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "local"],
        remote_python=sys.executable,
    )

    def record(produces: Path) -> None:
        produces.write_text(str(os.getpid()), encoding="utf-8")

    try:
        for name in ("first", "second"):
            output = tmp_path / f"{name}.pid"
            task = TaskWithoutPath(
                name=name,
                function=record,
                produces={"produces": PathNode(path=output)},
            )
            result = executor.submit(task).result(60)
            assert result.exc_info is None
        first_pid = int((tmp_path / "first.pid").read_text(encoding="utf-8"))
        second_pid = int((tmp_path / "second.pid").read_text(encoding="utf-8"))
        assert first_pid == second_pid
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)


def test_local_cluster_restart_starts_fresh_worker_process(tmp_path, local_clusters):
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "local"],
        remote_python=sys.executable,
    )
    backend = executor.backend.worker_backend
    assert isinstance(backend, DaskBackend)
    assert isinstance(backend.deployment, DaskSSHDeployment)

    def record(produces: Path) -> None:
        produces.write_text(str(os.getpid()), encoding="utf-8")

    try:
        before = tmp_path / "before.pid"
        first = executor.submit(
            TaskWithoutPath(
                name="before-restart",
                function=record,
                produces={"produces": PathNode(path=before)},
            )
        ).result(60)
        assert first.exc_info is None
        client = backend.client
        bootstrap = backend.bootstrap
        assert client is not None
        assert bootstrap is not None
        workers = list(client.scheduler_info()["workers"])
        assert len(workers) == 1
        client.restart_workers(workers, timeout=60)
        deadline = time.monotonic() + 60
        ready = False
        while time.monotonic() < deadline:
            current = list(client.scheduler_info()["workers"])
            if current and set(current) != set(workers):
                try:
                    verification = client.run(verify_worker, bootstrap.runtime_id)
                except Exception:  # noqa: BLE001
                    verification = {}
                if (
                    isinstance(verification, dict)
                    and verification
                    and all(
                        isinstance(item, dict) and item.get("ok") is True
                        for item in verification.values()
                    )
                ):
                    ready = True
                    break
            time.sleep(0.25)
        assert ready
        after = tmp_path / "after.pid"
        second = executor.submit(
            TaskWithoutPath(
                name="after-restart",
                function=record,
                produces={"produces": PathNode(path=after)},
            )
        ).result(60)
        assert second.exc_info is None
        assert (tmp_path / "before.pid").read_text(encoding="utf-8") != (
            tmp_path / "after.pid"
        ).read_text(encoding="utf-8")
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)


def test_local_cluster_managed_worker_preserves_inherited_path(
    tmp_path, local_clusters, monkeypatch
):
    tool_dir = tmp_path / "inherited_tools"
    tool_dir.mkdir()
    if os.name == "nt":
        tool = tool_dir / "pytask_path_probe.cmd"
        tool.write_text("@echo off\necho inherited-path\n", encoding="utf-8")
    else:
        tool = tool_dir / "pytask_path_probe"
        tool.write_text("#!/bin/sh\necho inherited-path\n", encoding="utf-8")
        tool.chmod(0o700)
    inherited = os.environ.get("PATH", "")
    monkeypatch.setenv("PATH", f"{tool_dir}{os.pathsep}{inherited}")
    runtime = make_uv_runtime(tmp_path)
    session = runtime_session(tmp_path, runtime, monkeypatch)
    output = tmp_path / "probe.txt"

    def probe(produces: Path) -> None:
        found = shutil.which("pytask_path_probe")
        if found is None:
            msg = "probe command missing from inherited PATH"
            raise RuntimeError(msg)
        if os.name == "nt":
            shell = os.environ.get("COMSPEC", "cmd.exe")
            stdout = subprocess.run(  # noqa: S603
                [shell, "/c", found], capture_output=True, text=True, check=True
            ).stdout
        else:
            stdout = subprocess.run(  # noqa: S603
                [found], capture_output=True, text=True, check=True
            ).stdout
        produces.write_text(
            stdout.strip() + "\n" + os.environ.get("PATH", ""), encoding="utf-8"
        )

    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "local"],
        environment="project",
    )
    try:
        task = TaskWithoutPath(
            name="probe",
            function=probe,
            produces={"produces": PathNode(path=output)},
        )
        result = executor.submit(task).result(60)
        assert result.exc_info is None, result.exc_info
        worker_env = local_clusters[0]["kwargs"]["worker_options"]["env"]
        assert "PATH" not in worker_env
        assert worker_env[PATH_PREFIXES_ENV] == str(
            runtime.environment.path_prefixes[0]
        )
        lines = output.read_text(encoding="utf-8").splitlines()
        assert lines[0] == "inherited-path"
        path_parts = lines[1].split(os.pathsep)
        assert path_parts[0] == str(runtime.environment.path_prefixes[0])
        assert str(tool_dir) in path_parts
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)


def test_local_cluster_user_preload_imports_from_project(tmp_path, local_clusters):
    marker = tmp_path / "preload.marker"
    (tmp_path / "preload_probe.py").write_text(
        "import os\n"
        "from pathlib import Path\n\n"
        "def _mark(value):\n"
        "    with Path(os.environ['PYTASK_PRELOAD_MARKER']).open(\n"
        "        'a', encoding='utf-8'\n"
        "    ) as stream:\n"
        "        stream.write(value)\n\n"
        "_mark('imported|')\n\n"
        "def dask_setup(worker):\n"
        "    _mark('setup')\n",
        encoding="utf-8",
    )
    session = Session(config={"root": tmp_path})
    executor = _create_ssh_executor(
        session,
        worker=TaskWorker(),
        hosts=["scheduler", "local"],
        remote_python=sys.executable,
        worker_options={
            "preload": "preload_probe",
            "env": {"PYTASK_PRELOAD_MARKER": str(marker)},
        },
    )
    try:
        future = executor.submit(TaskWithoutPath(name="compute", function=lambda: 1))
        assert future.result(60).exc_info is None
        assert marker.read_text(encoding="utf-8") == "imported|setup"
        options = local_clusters[0]["kwargs"]["worker_options"]
        assert str(tmp_path) in read_worker_env(options)["PYTHONPATH"].split(os.pathsep)
    finally:
        executor.shutdown(())
        pytask_unconfigure(session)


def test_failed_cluster_startup_leaves_unrelated_loop_alive(tmp_path, monkeypatch):
    from distributed.utils import LoopRunner  # noqa: PLC0415

    unrelated = LoopRunner()
    unrelated.start()

    def failing_ssh_cluster(**kwargs: Any) -> Any:
        del kwargs
        msg = "startup failed"
        raise RuntimeError(msg)

    monkeypatch.setattr(distributed, "SSHCluster", failing_ssh_cluster)
    try:
        with pytest.raises(ProvisioningError, match="Failed to start Dask SSH"):
            _create_ssh_cluster(
                distributed,
                {},
                ("scheduler", "worker"),
                tmp_path,
            )
        assert unrelated.is_started()
    finally:
        unrelated.stop()


def test_shared_wrapper_cleanup_leaves_other_owners_intact(tmp_path):
    store = tmp_path / "store"
    argv = ("apptainer", "exec", "image.sif", "python")
    first = _write_wrapper(argv, store, owner_id="build-one")
    second = _write_wrapper(argv, store, owner_id="build-two")
    try:
        assert first.is_file()
        assert second.is_file()
        assert first != second
    finally:
        _remove_wrapper(first)
    assert not first.exists()
    assert not first.parent.exists()
    assert second.is_file()
    _remove_wrapper(second)
    assert not second.exists()


def test_wrapper_prepends_activation_path_prefixes(tmp_path):
    prefix = tmp_path / "env with space" / "bin"
    store = tmp_path / "store"
    wrapper = _write_wrapper(
        ("apptainer", "exec", "image.sif", "python"),
        store,
        (str(prefix),),
    )
    try:
        content = wrapper.read_text(encoding="utf-8")
        assert f'PATH={shlex.quote(str(prefix))}:"$PATH"' in content
        assert "export PATH" in content
        assert content.endswith('exec apptainer exec image.sif python "$@"\n')
    finally:
        _remove_wrapper(wrapper)
    assert not wrapper.exists()


@pytest.mark.parametrize(
    "value",
    [
        r"C:\venv\python.exe",
        r"C:\venv\python;touch /tmp/pwn",
        r"C:\Program Files\Python\python.exe",
        "$(touch /tmp/pwn)",
        "`id`",
        "runner()!",
        "/opt/my python/bin/python",
    ],
)
def test_quote_remote_command_uses_posix_quoting(value):
    quoted = _quote_remote_command(value)
    assert quoted == shlex.quote(value)
    assert shlex.split(quoted) == [value]


def test_quote_remote_command_rejects_control_characters():
    with pytest.raises(ValueError, match="control characters"):
        _quote_remote_command("bad\npath")
