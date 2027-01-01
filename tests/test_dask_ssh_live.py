"""Opt-in live tests for nonshared Dask SSH against a real SSH host.

Requires ``PYTASK_LIVE_SSH=1`` (and the standard ``PYTASK_LIVE_SSH_*`` fixture
variables), ``PYTASK_LIVE_DASK_REMOTE_PYTHON`` pointing to a remote Python with
``pytask``, ``pytask-parallel``, ``cloudpickle`` and ``distributed``, and the
optional ``distributed``/``asyncssh`` packages on the coordinator.
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import platform
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import CancelledError
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

import pytest
from pytask import PathNode
from pytask import Session
from pytask import TaskWithoutPath
from pytask import TaskWorker

from pytask_parallel.adapters import create_dask_executor
from pytask_parallel.adapters import pytask_unconfigure
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.executors.dask.worker import verify_worker

if TYPE_CHECKING:
    from collections.abc import Mapping

pytestmark = pytest.mark.live


def _live_env() -> dict[str, str] | None:
    if os.environ.get("PYTASK_LIVE_SSH", "").strip().lower() not in {
        "1",
        "true",
        "yes",
    }:
        return None
    env = dict(os.environ)
    endpoint = env.get("PYTASK_LIVE_SSH_ENDPOINT")
    if not endpoint:
        candidate = (
            Path(tempfile.gettempdir())
            / "pytask-infrastructure"
            / "endpoints"
            / "ssh.json"
        )
        if candidate.is_file():
            endpoint = str(candidate)
    if endpoint and Path(endpoint).is_file():
        try:
            document = json.loads(Path(endpoint).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            document = {}
        if isinstance(document, dict) and isinstance(document.get("env"), dict):
            for key, value in document["env"].items():
                env.setdefault(str(key), str(value))
    return env


def _require(env: Mapping[str, str], *names: str) -> dict[str, str]:
    missing = [name for name in names if not env.get(name)]
    if missing:
        pytest.skip(f"missing live Dask SSH variables: {', '.join(missing)}")
    return dict(env)


LIVE_ENV = _live_env()
SKIP_REASON = ""
if LIVE_ENV is None:
    SKIP_REASON = "set PYTASK_LIVE_SSH=1 to run live Dask SSH tests"
elif shutil.which("ssh") is None:
    SKIP_REASON = "OpenSSH client is unavailable"
elif not LIVE_ENV.get("PYTASK_LIVE_DASK_REMOTE_PYTHON"):
    SKIP_REASON = "set PYTASK_LIVE_DASK_REMOTE_PYTHON to a remote Python environment"


def _has_distributed() -> bool:
    return (
        shutil.which("ssh") is not None
        and importlib.util.find_spec("distributed") is not None
        and importlib.util.find_spec("asyncssh") is not None
    )


if LIVE_ENV is not None and not SKIP_REASON and not _has_distributed():
    SKIP_REASON = "coordinator needs distributed and asyncssh installed"


def _ssh_cleanup(env: Mapping[str, str], store: str) -> None:
    host = env["PYTASK_LIVE_SSH_HOST"]
    user = env["PYTASK_LIVE_SSH_USER"]
    key = (
        env.get("PYTASK_LIVE_SSH_KEY") or env.get("PYTASK_LIVE_SSH_IDENTITY_FILE") or ""
    )
    known_hosts = env["PYTASK_LIVE_SSH_KNOWN_HOSTS"]
    quoted = shlex.quote(store)
    command: list[str] = [
        "ssh",
        "-i",
        key,
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        f"UserKnownHostsFile={known_hosts}",
        "-p",
        env["PYTASK_LIVE_SSH_PORT"],
        f"{user}@{host}",
        f"chmod -R u+w {quoted} 2>/dev/null || true; rm -rf {quoted}",
    ]
    with contextlib.suppress(OSError, subprocess.TimeoutExpired):
        subprocess.run(  # noqa: S603
            command, check=False, capture_output=True, text=True, timeout=30
        )


@pytest.mark.skipif(bool(SKIP_REASON), reason=SKIP_REASON or "live SSH unavailable")
def test_live_dask_ssh_nonshared_existing_environment(tmp_path: Path) -> None:
    assert LIVE_ENV is not None
    env = dict(LIVE_ENV)
    if not env.get("PYTASK_LIVE_SSH_KEY"):
        identity = env.get("PYTASK_LIVE_SSH_IDENTITY_FILE")
        if identity:
            env["PYTASK_LIVE_SSH_KEY"] = identity
    env = _require(
        env,
        "PYTASK_LIVE_SSH_HOST",
        "PYTASK_LIVE_SSH_PORT",
        "PYTASK_LIVE_SSH_USER",
        "PYTASK_LIVE_SSH_KNOWN_HOSTS",
        "PYTASK_LIVE_SSH_KEY",
        "PYTASK_LIVE_DASK_REMOTE_PYTHON",
    )
    remote_python = env["PYTASK_LIVE_DASK_REMOTE_PYTHON"]
    remote_home = env.get("PYTASK_LIVE_SSH_REMOTE_HOME") or (
        f"/home/{env['PYTASK_LIVE_SSH_USER']}"
    )
    remote_store = f"{remote_home}/pytask-live-test-{uuid.uuid4().hex[:10]}"
    input_text = f"windows-to-linux-{uuid.uuid4().hex[:8]}"
    host_literal = json.dumps(env["PYTASK_LIVE_SSH_HOST"], ensure_ascii=False)
    connect_options = (
        "{ username = "
        + json.dumps(env["PYTASK_LIVE_SSH_USER"], ensure_ascii=False)
        + f", port = {int(env['PYTASK_LIVE_SSH_PORT'])}"
        + ", client_keys = ["
        + json.dumps(env["PYTASK_LIVE_SSH_KEY"], ensure_ascii=False)
        + "], known_hosts = "
        + json.dumps(env["PYTASK_LIVE_SSH_KNOWN_HOSTS"], ensure_ascii=False)
        + " }"
    )
    config = f"""\
[project]
name = "live-dask-ssh"
version = "0.1.0"

[tool.pytask.ini_options]
default_executor = "cluster"

[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.executors.cluster]
type = "dask"
n_workers = 1
transport = "inline"
environment = "existing"

[tool.pytask.ini_options.executors.cluster.deployment]
type = "ssh"
hosts = [{host_literal}, {host_literal}]
connect_options = {connect_options}
filesystem = "nonshared"
remote_python = {json.dumps(remote_python, ensure_ascii=False)}
remote_store = {json.dumps(remote_store, ensure_ascii=False)}
worker_options = {{ nthreads = 1 }}
"""
    task_source = """\
import os
import platform
import sys
from pathlib import Path

import pytask_parallel
from pytask import task


@task
def task_identity(produces=Path("identity.txt")):
    produces.write_text(
        "|".join(
            [
                f"os={platform.system()}",
                f"exe={sys.executable}",
                f"prefix={sys.prefix}",
                f"cwd={os.getcwd()}",
                f"par={Path(pytask_parallel.__file__).resolve()}",
            ]
        )
    )


@task
def task_staged(source=Path("input.txt"), produces=Path("output.txt")):
    produces.write_text(source.read_text(encoding="utf-8").upper())
"""
    (tmp_path / "pyproject.toml").write_text(config, encoding="utf-8")
    (tmp_path / "task_live.py").write_text(task_source, encoding="utf-8")
    (tmp_path / "input.txt").write_text(input_text, encoding="utf-8")
    try:
        completed = subprocess.run(
            [sys.executable, "-m", "pytask"],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=180,
            check=False,
            env={**os.environ, "PYTHONUTF8": "1"},
        )
        assert completed.returncode == 0, (
            f"live Dask SSH failed\nstdout:\n{completed.stdout}\n"
            f"stderr:\n{completed.stderr}"
        )
        identity = (tmp_path / "identity.txt").read_text(encoding="utf-8")
        fields = dict(item.split("=", 1) for item in identity.split("|"))
        assert fields["os"] == "Linux"
        assert fields["exe"] == remote_python
        assert fields["cwd"] == f"{remote_store}/projects/{tmp_path.name}"
        assert fields["par"].startswith("/")
        assert (tmp_path / "output.txt").read_text(encoding="utf-8") == (
            input_text.upper()
        )
    finally:
        _ssh_cleanup(env, remote_store)


def _connect_options(env: Mapping[str, str]) -> dict[str, Any]:
    key = env.get("PYTASK_LIVE_SSH_KEY") or env["PYTASK_LIVE_SSH_IDENTITY_FILE"]
    return {
        "username": env["PYTASK_LIVE_SSH_USER"],
        "port": int(env["PYTASK_LIVE_SSH_PORT"]),
        "client_keys": [key],
        "known_hosts": env["PYTASK_LIVE_SSH_KNOWN_HOSTS"],
    }


def _ssh_command(
    env: Mapping[str, str], command: str
) -> subprocess.CompletedProcess[str]:
    key = env.get("PYTASK_LIVE_SSH_KEY") or env["PYTASK_LIVE_SSH_IDENTITY_FILE"]
    ssh_argv = [
        "ssh",
        "-i",
        key,
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        f"UserKnownHostsFile={env['PYTASK_LIVE_SSH_KNOWN_HOSTS']}",
        "-p",
        env["PYTASK_LIVE_SSH_PORT"],
        f"{env['PYTASK_LIVE_SSH_USER']}@{env['PYTASK_LIVE_SSH_HOST']}",
        command,
    ]
    return subprocess.run(  # noqa: S603
        ssh_argv,
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )


@pytest.mark.skipif(bool(SKIP_REASON), reason=SKIP_REASON or "live SSH unavailable")
def test_live_dask_ssh_nonshared_persistent_workspace_and_cancellation(  # noqa: C901, PLR0915
    tmp_path: Path,
) -> None:
    assert LIVE_ENV is not None
    env = dict(LIVE_ENV)
    if not env.get("PYTASK_LIVE_SSH_KEY"):
        identity = env.get("PYTASK_LIVE_SSH_IDENTITY_FILE")
        if identity:
            env["PYTASK_LIVE_SSH_KEY"] = identity
    env = _require(
        env,
        "PYTASK_LIVE_SSH_HOST",
        "PYTASK_LIVE_SSH_PORT",
        "PYTASK_LIVE_SSH_USER",
        "PYTASK_LIVE_SSH_KNOWN_HOSTS",
        "PYTASK_LIVE_SSH_KEY",
        "PYTASK_LIVE_DASK_REMOTE_PYTHON",
    )
    remote_python = env["PYTASK_LIVE_DASK_REMOTE_PYTHON"]
    remote_home = env.get("PYTASK_LIVE_SSH_REMOTE_HOME") or (
        f"/home/{env['PYTASK_LIVE_SSH_USER']}"
    )
    remote_store = f"{remote_home}/pytask-live-test-{uuid.uuid4().hex[:10]}"
    root = tmp_path / "project"
    root.mkdir()
    (root / "helper.py").write_text("VALUE = 7\n", encoding="utf-8")

    def write_remote_identity(produces: Path) -> None:
        produces.write_text(
            "|".join(
                [
                    platform.system(),
                    sys.executable,
                    str(Path.cwd()),
                    str(os.getpid()),
                ]
            ),
            encoding="utf-8",
        )

    def blocking_worker_task() -> int:
        time.sleep(4)
        return 1

    def crash_worker() -> None:
        os._exit(7)

    def make_executor():
        session = Session(
            config={
                "root": root,
                "_workspace_spec": WorkspaceSpec(root=root),
                "_environments": {},
                "_transports": {},
            }
        )
        executor = create_dask_executor(
            session,
            worker=TaskWorker(),
            deployment={
                "type": "ssh",
                "hosts": [env["PYTASK_LIVE_SSH_HOST"], env["PYTASK_LIVE_SSH_HOST"]],
                "connect_options": _connect_options(env),
                "filesystem": "nonshared",
                "remote_python": remote_python,
                "remote_store": remote_store,
                "worker_options": {"nthreads": 1},
            },
            n_workers=1,
            transport="inline",
        )
        return session, executor

    try:
        first_output = root / "first.txt"
        session1, executor1 = make_executor()
        try:
            result = executor1.submit(
                TaskWithoutPath(
                    name="identity_first",
                    function=write_remote_identity,
                    produces={"produces": PathNode(path=first_output)},
                )
            ).result(120)
            assert result.exc_info is None
            first_fields = first_output.read_text(encoding="utf-8").split("|")
            assert first_fields[0] == "Linux"
            assert first_fields[1] == remote_python
            assert first_fields[2] == f"{remote_store}/projects/project"
            summary_first = executor1.backend.worker_backend.summary()
            assert summary_first["resolved_filesystem"] == "nonshared"
            assert any(
                item["workspace_root"]
                for item in summary_first["prepared_hosts"].values()
            )
            assert (
                summary_first["host_roles"]["scheduler"] == env["PYTASK_LIVE_SSH_HOST"]
            )
            assert summary_first["host_roles"]["execution_hosts"] == [
                env["PYTASK_LIVE_SSH_HOST"]
            ]
        finally:
            executor1.shutdown(())
            pytask_unconfigure(session1)

        first_output.unlink()
        persistent = _ssh_command(
            env,
            f"test -f {shlex.quote(remote_store + '/projects/project/helper.py')}",
        )
        assert persistent.returncode == 0
        second_output = root / "second.txt"
        session2, executor2 = make_executor()
        try:
            result = executor2.submit(
                TaskWithoutPath(
                    name="identity_second",
                    function=write_remote_identity,
                    produces={"produces": PathNode(path=second_output)},
                )
            ).result(120)
            assert result.exc_info is None
            second_fields = second_output.read_text(encoding="utf-8").split("|")
            assert second_fields[2] == first_fields[2]
            summary_second = executor2.backend.worker_backend.summary()
            assert any(
                item["workspace_root"]
                for item in summary_second["prepared_hosts"].values()
            )
            no_sources = _ssh_command(
                env,
                f"test ! -e {shlex.quote(remote_store + '/sources')}",
            )
            assert no_sources.returncode == 0

            backend = executor2.backend.worker_backend
            client = backend.client
            bootstrap = backend.bootstrap
            workers = list(client.scheduler_info()["workers"])
            assert len(workers) == 1
            initial_verification = client.run(verify_worker, bootstrap.runtime_id)
            assert isinstance(initial_verification, dict)
            initial_pids = {
                item["pid"]
                for item in initial_verification.values()
                if isinstance(item, dict) and item.get("ok") is True
            }
            assert len(initial_pids) == 1
            with pytest.raises(Exception):  # noqa: B017, PT011
                client.run(crash_worker, workers=workers)
            deadline = time.monotonic() + 90
            replaced = False
            last_verification: Any = None
            last_workers: list[Any] = []
            while time.monotonic() < deadline:
                last_workers = list(client.scheduler_info()["workers"])
                if last_workers:
                    try:
                        last_verification = client.run(
                            verify_worker, bootstrap.runtime_id
                        )
                    except Exception as error:  # noqa: BLE001
                        last_verification = error
                    if (
                        isinstance(last_verification, dict)
                        and last_verification
                        and all(
                            isinstance(item, dict) and item.get("ok") is True
                            for item in last_verification.values()
                        )
                        and {
                            item["pid"]
                            for item in last_verification.values()
                            if isinstance(item, dict)
                        }
                        != initial_pids
                    ):
                        replaced = True
                        break
                time.sleep(0.5)
            assert replaced, f"workers={last_workers} verification={last_verification}"
            third_output = root / "third.txt"
            third = executor2.submit(
                TaskWithoutPath(
                    name="identity_third",
                    function=write_remote_identity,
                    produces={"produces": PathNode(path=third_output)},
                )
            ).result(120)
            assert third.exc_info is None
            third_fields = third_output.read_text(encoding="utf-8").split("|")
            assert third_fields[3] != second_fields[3]

            blocker = executor2.submit(
                TaskWithoutPath(name="blocker", function=blocking_worker_task)
            )
            time.sleep(1.0)
            cancelled_output = root / "cancelled.txt"
            cancelled = executor2.submit(
                TaskWithoutPath(
                    name="cancelled",
                    function=write_remote_identity,
                    produces={"produces": PathNode(path=cancelled_output)},
                )
            )
            cancelled.cancel()
            with pytest.raises(CancelledError):
                cancelled.result(30)
            assert blocker.result(90).exc_info is None
            assert not cancelled_output.exists()
        finally:
            executor2.shutdown(())
            pytask_unconfigure(session2)
    finally:
        _ssh_cleanup(env, remote_store)
