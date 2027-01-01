# ruff: noqa: S105, S108, SLF001
"""Tests for the high-level remote preparation helper and SSH transport."""

from __future__ import annotations

import copy
import io
import json
import os
import shlex
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any

import pytest

from pytask_parallel.environments.remote import helper as remote_helper
from pytask_parallel.environments.remote import service as remote_module
from pytask_parallel.environments.remote.protocol import PreparationRequest
from pytask_parallel.environments.remote.protocol import resolve_remote_workspace
from pytask_parallel.environments.remote.protocol import serialize_environment_spec
from pytask_parallel.environments.remote.service import SSHConfig
from pytask_parallel.environments.remote.service import SSHPreparationHost
from pytask_parallel.environments.remote.workspace import write_workspace_stream
from pytask_parallel.environments.types import EnvironmentSpec


def _run_helper(
    action: str, payload: dict[str, Any] | None = None
) -> tuple[int, dict[str, Any]]:
    command = [sys.executable, "-m", "pytask_parallel._remote", action, "-"]
    input_text = "" if payload is None else json.dumps(payload)
    completed = subprocess.run(  # noqa: S603
        command,
        input=input_text,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        timeout=120,
    )
    try:
        data = json.loads(completed.stdout)
    except ValueError:
        data = {"raw_stdout": completed.stdout, "stderr": completed.stderr}
    return completed.returncode, data


def _run_sync_stream(raw: bytes) -> tuple[int, dict[str, Any]]:
    command = [sys.executable, "-m", "pytask_parallel._remote", "sync", "-"]
    completed = subprocess.run(  # noqa: S603
        command,
        input=raw,
        capture_output=True,
        check=False,
        timeout=120,
    )
    try:
        data = json.loads(completed.stdout.decode("utf-8", errors="replace"))
    except ValueError:
        data = {
            "raw_stdout": completed.stdout.decode("utf-8", errors="replace"),
            "stderr": completed.stderr.decode("utf-8", errors="replace"),
        }
    return completed.returncode, data


def _sync_project(project: Path, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    metadata = {
        key: payload[key]
        for key in ("protocol_version", "store_root", "workspace_root", "run_id")
    }
    stream = io.BytesIO()
    write_workspace_stream(project, metadata, stream)
    return _run_sync_stream(stream.getvalue())


def _make_request(tmp_path: Path) -> tuple[Path, dict[str, Any]]:
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    spec = EnvironmentSpec(
        name="existing",
        provider="existing",
        root=project,
        store=Path(".pytask/store"),
        source_roots=("task.py",),
    )
    store_root = tmp_path / "remote-store"
    payload = {
        "protocol_version": 1,
        "host_id": "test-host",
        "project_root": str(project),
        "store_root": str(store_root),
        "workspace_root": str(store_root / "projects" / "project"),
        "environment": serialize_environment_spec(spec),
        "namespace": "dask-ssh",
        "run_id": "run-1",
        "owner_id": "owner-1",
        "user_env": {"USER_TOKEN": "secret-value"},
        "create_wrapper": False,
    }
    return project, payload


def test_remote_helper_direct_sync_prepare_and_cleanup(tmp_path):  # noqa: PLR0915
    project, payload = _make_request(tmp_path)
    store_root = Path(payload["store_root"])
    workspace_root = Path(payload["workspace_root"])
    (project / "src").mkdir()
    (project / "src" / "mod.py").write_text("VALUE = 2\n", encoding="utf-8")
    (project / "empty").mkdir()
    (project / ".git").write_text("gitdir: elsewhere\n", encoding="utf-8")
    for skipped in (".pytask", ".pixi", ".venv", "__pycache__"):
        (project / skipped).mkdir()
        (project / skipped / "ignored.txt").write_text("x", encoding="utf-8")

    code, response = _sync_project(project, payload)
    assert code == 0, response
    assert response["ok"] is True
    assert workspace_root == store_root / "projects" / "project"
    assert Path(response["result"]["workspace_root"]) == workspace_root
    assert workspace_root.is_dir()
    assert (workspace_root / "task.py").read_text(encoding="utf-8") == "VALUE = 1\n"
    assert (workspace_root / "src" / "mod.py").read_text(encoding="utf-8") == (
        "VALUE = 2\n"
    )
    assert (workspace_root / "empty").is_dir()
    for skipped in (".git", ".pixi", ".venv", "__pycache__"):
        assert not (workspace_root / skipped).exists()
    assert (workspace_root / ".pytask" / "workspace.lock").is_file()
    assert not (workspace_root / ".pytask" / "ignored.txt").exists()

    code, response = _run_helper("prepare", payload)
    assert code == 0, response
    assert response["ok"] is True
    result = response["result"]
    assert result["environment_provider"] == "existing"
    assert result["workspace_root"] == str(workspace_root)
    assert "workspace_digest" not in result
    assert "workspace_cache_hit" not in result
    assert result["source_map"] == {str(project): str(workspace_root)}
    assert Path(result["worker_env_file"]).is_file()
    env_payload = json.loads(
        Path(result["worker_env_file"]).read_text(encoding="utf-8")
    )
    assert env_payload["USER_TOKEN"] == "secret-value"
    assert str(workspace_root) in env_payload["PYTHONPATH"]
    status_dir = Path(result["status_dir"])
    assert status_dir == store_root / "runs" / "run-1" / "status"
    (status_dir / "worker.json").write_text(
        json.dumps({"ok": False, "message": "failed"}), encoding="utf-8"
    )
    handle = {"protocol_version": 1, **result["cleanup_handle"]}
    code, status_response = _run_helper("status", handle)
    assert code == 0
    assert status_response["result"]["records"] == [{"ok": False, "message": "failed"}]

    # Persistent internal directories survive cleanup and later mirror syncs.
    env_marker = workspace_root / ".pytask" / "envs" / "keep.txt"
    env_marker.parent.mkdir(parents=True)
    env_marker.write_text("keep", encoding="utf-8")
    pixi_marker = workspace_root / ".pixi" / "envs" / "keep.txt"
    pixi_marker.parent.mkdir(parents=True)
    pixi_marker.write_text("keep", encoding="utf-8")
    other_run = store_root / "runs" / "other-run" / "status"
    other_run.mkdir(parents=True)
    code, cleanup_response = _run_helper("cleanup", handle)
    assert code == 0, cleanup_response
    assert cleanup_response["ok"] is True
    assert not status_dir.exists()
    assert not (store_root / "runs" / "run-1").exists()
    assert workspace_root.is_dir()
    assert env_marker.read_text(encoding="utf-8") == "keep"
    assert pixi_marker.read_text(encoding="utf-8") == "keep"
    assert other_run.is_dir()
    assert not (workspace_root / ".pytask" / "workspace.lock").exists()

    # A later build reuses the same workspace and deletes stale source files.
    (project / "stale.py").write_text("stale\n", encoding="utf-8")
    (project / "task.py").write_text("UPDATED\n", encoding="utf-8")
    payload2 = {**payload, "run_id": "run-2"}
    code, response = _sync_project(project, payload2)
    assert code == 0, response
    assert (workspace_root / "task.py").read_text(encoding="utf-8") == "UPDATED\n"
    assert (workspace_root / "stale.py").exists()
    code, response = _run_helper(
        "cleanup",
        {
            "protocol_version": 1,
            "store_root": str(store_root),
            "workspace_root": str(workspace_root),
            "run_id": "run-2",
        },
    )
    assert code == 0
    (project / "stale.py").unlink()
    (project / "added.py").write_text("added\n", encoding="utf-8")
    payload3 = {**payload, "run_id": "run-3"}
    code, response = _sync_project(project, payload3)
    assert code == 0, response
    assert not (workspace_root / "stale.py").exists()
    assert (workspace_root / "added.py").read_text(encoding="utf-8") == "added\n"
    assert env_marker.read_text(encoding="utf-8") == "keep"
    assert pixi_marker.read_text(encoding="utf-8") == "keep"
    # A second build cannot use the same workspace while run-3 holds the lock.
    busy_payload = {**payload, "run_id": "run-4"}
    code, busy_response = _sync_project(project, busy_payload)
    assert code == 1
    assert busy_response["error"]["code"] == "PYTASK-REMOTE-204"
    code, response = _run_helper(
        "cleanup",
        {
            "protocol_version": 1,
            "store_root": str(store_root),
            "workspace_root": str(workspace_root),
            "run_id": "run-3",
        },
    )
    assert code == 0
    assert env_marker.read_text(encoding="utf-8") == "keep"


def test_remote_helper_sync_preserves_relative_symlinks(tmp_path):
    project, payload = _make_request(tmp_path)
    (project / "target.txt").write_text("target\n", encoding="utf-8")
    link = project / "link.txt"
    try:
        link.symlink_to("target.txt")
    except (OSError, NotImplementedError):
        pytest.skip("symlinks are unavailable")
    (project / ".git").write_text("gitdir: elsewhere\n", encoding="utf-8")
    code, response = _sync_project(project, payload)
    assert code == 0, response
    workspace_root = Path(response["result"]["workspace_root"])
    synced_link = workspace_root / "link.txt"
    assert synced_link.is_symlink()
    assert synced_link.readlink() == Path("target.txt")
    assert not (workspace_root / ".git").exists()


def test_remote_helper_sync_rejects_unsafe_streams(tmp_path):
    project, payload = _make_request(tmp_path)
    metadata = {
        key: payload[key]
        for key in ("protocol_version", "store_root", "workspace_root", "run_id")
    }
    header = json.dumps(metadata, sort_keys=True).encode("utf-8") + b"\n"
    cases = (
        (
            b"{not-json}\n",
            "PYTASK-REMOTE-202",
        ),
        (
            json.dumps({**metadata, "protocol_version": 999}).encode() + b"\n",
            "PYTASK-REMOTE-201",
        ),
        (
            header
            + json.dumps({"type": "file", "path": "../escape", "size": 0}).encode()
            + b"\n",
            "PYTASK-REMOTE-206",
        ),
        (
            header
            + json.dumps(
                {"type": "symlink", "path": "link", "target": "../../outside"}
            ).encode()
            + b"\n",
            "PYTASK-REMOTE-206",
        ),
        (
            header
            + json.dumps(
                {"type": "file", "path": "task.py", "size": 10, "executable": False}
            ).encode()
            + b"\nshort",
            "PYTASK-REMOTE-203",
        ),
    )
    for raw, expected_code in cases:
        code, response = _run_sync_stream(raw)
        assert code == 1, response
        assert response["ok"] is False
        assert response["error"]["code"] == expected_code
        workspace_root = Path(payload["workspace_root"])
        assert not (workspace_root / ".pytask" / "workspace.lock").exists()
        assert not (Path(payload["store_root"]) / "runs" / "run-1").exists()

    # Direct workspace creation also rejects a missing synchronization.
    code, response = _run_helper("prepare", payload)
    assert code == 1
    assert response["error"]["code"] == "PYTASK-REMOTE-206"
    assert project.is_dir()


def test_remote_helper_image_wrapper_and_cleanup(tmp_path):
    project, payload = _make_request(tmp_path)
    code, response = _sync_project(project, payload)
    assert code == 0, response
    image = tmp_path / "image.sif"
    image.write_bytes(b"fake-sif")
    spec = EnvironmentSpec(
        name="container",
        provider="image",
        root=project,
        store=Path(".pytask/store"),
        source_roots=("task.py",),
        image_uri=str(image),
        image_runtime="apptainer",
    )
    image_payload = {
        **payload,
        "environment": serialize_environment_spec(spec),
        "create_wrapper": True,
    }
    code, response = _run_helper("prepare", image_payload)
    assert code == 0, response
    result = response["result"]
    assert result["environment_provider"] == "image"
    assert result["wrapper_path"] is not None
    assert result["remote_python"] == result["wrapper_path"]
    wrapper = Path(result["wrapper_path"])
    assert wrapper.is_file()
    assert wrapper.name == "worker"
    assert wrapper.parent.name == "wrappers"
    content = wrapper.read_text(encoding="utf-8")
    assert content.startswith("#!/bin/sh\n")
    assert "apptainer exec" in content
    assert content.rstrip().endswith('"$@"')
    status_dir = result["status_dir"]
    bind = f"{status_dir}:{status_dir}"
    assert shlex.quote(bind) in content
    env_payload = json.loads(
        Path(result["worker_env_file"]).read_text(encoding="utf-8")
    )
    assert "PYTASK_DASK_PATH_PREFIXES" in env_payload
    if os.name == "posix":
        assert wrapper.stat().st_mode & 0o777 == 0o700
    assert "build_id" not in result["cleanup_handle"]
    workspace_root = Path(result["workspace_root"])
    builds_dir = (
        Path(result["cleanup_handle"]["store_root"])
        / "runs"
        / "run-1"
        / "store"
        / "builds"
    )
    build_dirs = list(builds_dir.iterdir())
    assert len(build_dirs) == 1
    assert build_dirs[0].is_dir()
    code, cleanup_response = _run_helper(
        "cleanup", {"protocol_version": 1, **result["cleanup_handle"]}
    )
    assert code == 0, cleanup_response
    assert not wrapper.exists()
    assert not wrapper.parents[1].exists()
    assert workspace_root.is_dir()
    assert not builds_dir.exists()


def test_remote_helper_describe_protocol_and_probe_shared(tmp_path):
    code, response = _run_helper("describe", None)
    assert code == 0
    assert response["protocol_version"] == 1
    assert response["result"]["home"]
    assert response["result"]["target"]["os"]

    code, response = _run_helper(
        "prepare", {"protocol_version": 999, "store_root": str(tmp_path)}
    )
    assert code == 1
    assert response["error"]["code"] == "PYTASK-REMOTE-201"

    sentinel = tmp_path / "sentinel"
    sentinel.write_text("token", encoding="utf-8")
    payload = {"protocol_version": 1, "paths": [str(sentinel)], "token": "token"}
    code, response = _run_helper("probe_shared", payload)
    assert code == 0
    assert response["result"]["shared"] is True
    payload["token"] = "wrong"
    code, response = _run_helper("probe_shared", payload)
    assert code == 0
    assert response["result"]["shared"] is False


def test_ssh_config_validation():
    for config in (
        SSHConfig(host="-bad"),
        SSHConfig(host="host", user="bad user"),
        SSHConfig(host="host", port=0),
        SSHConfig(host="host", options={"bad-option": "x"}),
    ):
        with pytest.raises(ValueError, match="SSH"):
            remote_module.validate_ssh_config(config)
    config = SSHConfig(host="example.test", user="alice", port=2222)
    remote_module.validate_ssh_config(config)
    host = SSHPreparationHost(config)
    assert host.host_id == "ssh://alice@example.test:2222"


def _fake_prepare_result(
    payload: dict[str, Any], *, wrapper: bool = False
) -> dict[str, Any]:
    store_root = payload["store_root"]
    workspace = payload.get("workspace_root", f"{store_root}/projects/project")
    provider = payload["environment"]["provider"]
    environment_root = (
        workspace
        if provider == "existing"
        else f"{workspace}/.pytask/envs/{payload['environment']['name']}"
    )
    status = f"{store_root}/runs/{payload['run_id']}/status"
    wrapper_path = (
        f"{store_root}/runs/{payload['run_id']}/wrappers/worker" if wrapper else None
    )
    return {
        "environment_key": "env-key",
        "environment_provider": provider,
        "environment_root": environment_root,
        "workspace_root": workspace,
        "target": remote_module.TargetPlatform(
            os="linux", arch="x86_64", libc="glibc", python_version="3.12"
        ).to_dict(),
        "activation_environment": {"PYTHONPATH": workspace},
        "path_prefixes": [f"{environment_root}/bin"],
        "import_paths": [workspace],
        "source_map": {payload["project_root"]: workspace},
        "working_directory": workspace,
        "argv_prefix": ["python", "-m", "worker"] if wrapper else ["/usr/bin/python3"],
        "remote_python": wrapper_path or "/usr/bin/python3",
        "status_dir": status,
        "worker_env_file": f"{status}/activation-env",
        "wrapper_path": wrapper_path,
        "remote_store_root": store_root,
        "cleanup_handle": {
            "store_root": store_root,
            "workspace_root": workspace,
            "run_id": payload["run_id"],
        },
    }


def test_ssh_preparation_host_transport_protocol_and_cleanup(  # noqa: C901, PLR0915
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    calls: list[tuple[list[str], str, bytes]] = []
    prepare_payloads: list[dict[str, Any]] = []
    sync_inputs: list[bytes] = []

    def fake_process(  # noqa: PLR0911
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del timeout, cancel
        command = argv[-1]
        data = input_bytes or b""
        if input_file is not None and hasattr(input_file, "read"):
            data = input_file.read()
        calls.append((list(argv), command, data))
        if " -m pytask_parallel._remote describe -" in command:
            body = {
                "protocol_version": 1,
                "ok": True,
                "result": {
                    "protocol_version": 1,
                    "target": remote_module.TargetPlatform(
                        os="linux", arch="x86_64"
                    ).to_dict(),
                    "home": "/home/tester",
                    "python_executable": "/usr/bin/python3",
                    "default_path": "/usr/local/bin:/usr/bin:/bin",
                },
            }
            return remote_module._RawResult(0, json.dumps(body).encode(), b"")
        if " -m pytask_parallel._remote sync -" in command:
            sync_inputs.append(data)
            workspace = "/home/tester/.pytask/store/dask-ssh/workspaces/run-1/project"
            body = {
                "protocol_version": 1,
                "ok": True,
                "result": {"workspace_root": workspace},
            }
            return remote_module._RawResult(0, json.dumps(body).encode(), b"")
        if "mktemp -d" in command:
            return remote_module._RawResult(0, b"/tmp/pytask-remote-test\n", b"")
        if "cat >" in command:
            return remote_module._RawResult(0, b"", b"")
        if "rm -rf --" in command:
            return remote_module._RawResult(0, b"", b"")
        if " -m pytask_parallel._remote prepare -" in command:
            request_payload = json.loads(data.decode("utf-8"))
            prepare_payloads.append(request_payload)
            if request_payload["environment"].get("image_uri") == "/local/image.sif":
                msg = "local image path should be rewritten before upload"
                raise AssertionError(msg)
            result = _fake_prepare_result(request_payload)
            body = {"protocol_version": 1, "ok": True, "result": result}
            return remote_module._RawResult(0, json.dumps(body).encode(), b"")
        if " -m pytask_parallel._remote cleanup -" in command:
            body = {"protocol_version": 1, "ok": True, "result": {"cleaned": True}}
            return remote_module._RawResult(0, json.dumps(body).encode(), b"")
        msg = f"unexpected command: {command}"
        raise AssertionError(msg)

    monkeypatch.setattr(remote_module, "_run_raw_process", fake_process)
    host = SSHPreparationHost(SSHConfig(host="worker.test", user="alice"))
    local_image = tmp_path / "image.sif"
    local_image.write_bytes(b"image")
    spec = EnvironmentSpec(
        name="container",
        provider="image",
        root=project,
        store=Path(".pytask/store"),
        source_roots=("task.py",),
        image_uri="/local/image.sif",
        image_runtime="apptainer",
    )
    request = PreparationRequest(
        environment=serialize_environment_spec(spec),
        project_root=project,
        namespace="dask-ssh",
        run_id="run-1",
        owner_id="owner-1",
        user_env={"TOKEN": "secret"},
        local_image=local_image,
    )
    runtime = host.prepare(request)
    assert runtime.host_id == host.host_id
    assert runtime.workspace_root == ("/home/tester/.pytask/store/projects/project")
    assert sync_inputs
    sync_stream = sync_inputs[0]
    first_line, _, remainder = sync_stream.partition(b"\n")
    metadata = json.loads(first_line.decode("utf-8"))
    assert metadata["store_root"] == "/home/tester/.pytask/store"
    assert metadata["workspace_root"] == "/home/tester/.pytask/store/projects/project"
    assert metadata["run_id"] == "run-1"
    assert b'"path":"task.py"' in remainder
    assert b"VALUE = 1" in remainder
    sent_payload = prepare_payloads[0]
    assert sent_payload["store_root"] == "/home/tester/.pytask/store"
    assert sent_payload["workspace_root"] == (
        "/home/tester/.pytask/store/projects/project"
    )
    assert "archive_path" not in sent_payload
    assert "manifest_path" not in sent_payload
    assert "workspace_digest" not in sent_payload
    assert sent_payload["environment"]["image_uri"].startswith(
        "/tmp/pytask-remote-test/"
    )
    assert sent_payload["user_env"] == {"TOKEN": "secret"}
    cleanup_payload = {
        "store_root": runtime.remote_store_root,
        **runtime.cleanup_handle,
    }
    handle = dict(runtime.cleanup_handle)
    host.cleanup(handle)
    assert any(" -m pytask_parallel._remote cleanup -" in c[1] for c in calls)
    assert any("rm -rf --" in c[1] for c in calls)
    assert cleanup_payload["store_root"] == "/home/tester/.pytask/store"
    assert cleanup_payload["workspace_root"] == (
        "/home/tester/.pytask/store/projects/project"
    )
    sync_index = next(index for index, call in enumerate(calls) if " sync -" in call[1])
    prepare_index = next(
        index for index, call in enumerate(calls) if " prepare -" in call[1]
    )
    assert sync_index < prepare_index


def test_ssh_preparation_host_handles_helper_errors_and_versions(monkeypatch):
    calls: list[str] = []

    def fake_process(
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del input_bytes, timeout, cancel
        command = argv[-1]
        calls.append(command)
        if input_file is not None and hasattr(input_file, "read"):
            input_file.read()
        if "describe" in command:
            body = {
                "protocol_version": 1,
                "ok": True,
                "result": {
                    "protocol_version": 1,
                    "target": remote_module.TargetPlatform(
                        os="linux", arch="x86_64"
                    ).to_dict(),
                    "home": "/home/tester",
                    "python_executable": "/usr/bin/python3",
                    "default_path": "/usr/bin",
                },
            }
            return remote_module._RawResult(0, json.dumps(body).encode(), b"")
        if " sync -" in command:
            body = {
                "protocol_version": 1,
                "ok": True,
                "result": {"workspace_root": "/home/tester/store/workspaces/r/project"},
            }
            return remote_module._RawResult(0, json.dumps(body).encode(), b"")
        if "mktemp" in command:
            return remote_module._RawResult(0, b"/tmp/pytask-remote-test\n", b"")
        if "cat >" in command or "rm -rf" in command:
            return remote_module._RawResult(0, b"", b"")
        if "prepare" in command:
            body = {
                "protocol_version": 1,
                "ok": False,
                "error": {
                    "code": "PYTASK-ENV-130",
                    "message": "failed https://user:pass@example.test/?token=hidden",
                    "phase": "prepare",
                    "details": "see https://example.test/?token=hidden",
                    "remediation": "retry https://example.test/?token=hidden",
                    "command": "uv sync https://example.test/?password=hidden",
                    "output_tail": "?token=hidden",
                    "log_path": "/home/tester/.pytask/store/logs/key.log",
                    "exit_code": 1,
                },
            }
            return remote_module._RawResult(0, json.dumps(body).encode(), b"")
        if " cleanup " in command:
            body = {"protocol_version": 1, "ok": True, "result": {"cleaned": True}}
            return remote_module._RawResult(0, json.dumps(body).encode(), b"")
        raise AssertionError(command)

    monkeypatch.setattr(remote_module, "_run_raw_process", fake_process)
    host = SSHPreparationHost(SSHConfig(host="worker.test"))
    project = Path(tempfile.mkdtemp())
    request = PreparationRequest(
        environment={},
        project_root=project,
        namespace="dask-ssh",
        run_id="run",
        owner_id="owner",
    )
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        host.prepare(request)
    error = exc_info.value
    assert error.code == "PYTASK-ENV-130"
    assert "hidden" not in str(error)
    assert error.host == host.host_id
    assert any(" sync -" in command for command in calls)
    assert any(" cleanup " in command for command in calls)

    def version_process(
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del argv, input_bytes, input_file, timeout, cancel
        body = {"protocol_version": 999, "ok": True, "result": {}}
        return remote_module._RawResult(0, json.dumps(body).encode(), b"")

    monkeypatch.setattr(remote_module, "_run_raw_process", version_process)
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        SSHPreparationHost(SSHConfig(host="worker.test")).describe()
    assert exc_info.value.code == "PYTASK-REMOTE-201"


def test_ssh_preparation_host_cleans_workspace_when_image_upload_fails(
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    image = tmp_path / "image.sif"
    image.write_bytes(b"image")
    calls: list[str] = []

    def fake_process(
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del input_bytes, timeout, cancel
        command = argv[-1]
        calls.append(command)
        if input_file is not None and hasattr(input_file, "read"):
            input_file.read()
        if "describe" in command:
            body = {
                "protocol_version": 1,
                "target": remote_module.TargetPlatform(
                    os="linux", arch="x86_64"
                ).to_dict(),
                "home": "/home/tester",
                "python_executable": "/usr/bin/python3",
                "default_path": "/usr/bin",
            }
            return remote_module._RawResult(
                0,
                json.dumps(
                    {"protocol_version": 1, "ok": True, "result": body}
                ).encode(),
                b"",
            )
        if " sync -" in command:
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {
                            "workspace_root": "/home/tester/store/workspaces/r/project"
                        },
                    }
                ).encode(),
                b"",
            )
        if "mktemp -d" in command:
            return remote_module._RawResult(0, b"/tmp/remote\n", b"")
        if "cat >" in command:
            return remote_module._RawResult(1, b"", b"disk full")
        if "rm -rf --" in command:
            return remote_module._RawResult(0, b"", b"")
        if " cleanup -" in command:
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {"cleaned": True},
                    }
                ).encode(),
                b"",
            )
        raise AssertionError(command)

    monkeypatch.setattr(remote_module, "_run_raw_process", fake_process)
    host = SSHPreparationHost(SSHConfig(host="worker.test"))
    request = PreparationRequest(
        environment={},
        project_root=project,
        namespace="dask-ssh",
        run_id="r",
        owner_id="o",
        local_image=image,
    )
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        host.prepare(request)
    assert exc_info.value.code == "PYTASK-REMOTE-203"
    assert any(" sync -" in command for command in calls)
    assert any(" cleanup -" in command for command in calls)


def test_ssh_preparation_host_cleans_workspace_after_sync_failure(
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    calls: list[str] = []

    def fake_process(
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del input_bytes, timeout, cancel
        command = argv[-1]
        calls.append(command)
        if input_file is not None and hasattr(input_file, "read"):
            input_file.read()
        if "describe" in command:
            body = {
                "protocol_version": 1,
                "target": remote_module.TargetPlatform(
                    os="linux", arch="x86_64"
                ).to_dict(),
                "home": "/home/tester",
                "python_executable": "/usr/bin/python3",
                "default_path": "/usr/bin",
            }
            return remote_module._RawResult(
                0,
                json.dumps(
                    {"protocol_version": 1, "ok": True, "result": body}
                ).encode(),
                b"",
            )
        if "mktemp -d" in command:
            return remote_module._RawResult(0, b"/tmp/remote\n", b"")
        if " sync -" in command:
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": False,
                        "error": {
                            "code": "PYTASK-REMOTE-203",
                            "message": "sync failed",
                            "phase": "sync",
                        },
                    }
                ).encode(),
                b"",
            )
        if "rm -rf --" in command:
            return remote_module._RawResult(0, b"", b"")
        if " cleanup -" in command:
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {"cleaned": True},
                    }
                ).encode(),
                b"",
            )
        raise AssertionError(command)

    monkeypatch.setattr(remote_module, "_run_raw_process", fake_process)
    host = SSHPreparationHost(SSHConfig(host="worker.test"))
    request = PreparationRequest(
        environment={},
        project_root=project,
        namespace="dask-ssh",
        run_id="r",
        owner_id="o",
    )
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        host.prepare(request)
    assert exc_info.value.code == "PYTASK-REMOTE-203"
    assert any(" sync -" in command for command in calls)
    assert any(" cleanup -" in command for command in calls)


def test_ssh_preparation_host_cancels_and_cleans_up(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    event = threading.Event()
    calls: list[str] = []

    def fake_process(
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del input_bytes, timeout
        command = argv[-1]
        calls.append(command)
        if input_file is not None and hasattr(input_file, "read"):
            input_file.read()
        if "describe" in command:
            assert cancel is None
            body = {
                "protocol_version": 1,
                "target": remote_module.TargetPlatform(
                    os="linux", arch="x86_64"
                ).to_dict(),
                "home": "/home/tester",
                "python_executable": "/usr/bin/python3",
                "default_path": "/usr/bin",
            }
            return remote_module._RawResult(
                0,
                json.dumps(
                    {"protocol_version": 1, "ok": True, "result": body}
                ).encode(),
                b"",
            )
        assert cancel is event
        if "mktemp -d" in command:
            return remote_module._RawResult(0, b"/tmp/remote\n", b"")
        if " sync -" in command:
            event.set()
            return remote_module._RawResult(1, b"", b"", cancelled=True)
        if "rm -rf --" in command:
            return remote_module._RawResult(0, b"", b"")
        if " cleanup -" in command:
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {"cleaned": True},
                    }
                ).encode(),
                b"",
            )
        raise AssertionError(command)

    monkeypatch.setattr(remote_module, "_run_raw_process", fake_process)
    host = SSHPreparationHost(SSHConfig(host="worker.test"))
    request = PreparationRequest(
        environment={},
        project_root=project,
        namespace="dask-ssh",
        run_id="r",
        owner_id="o",
        cancel=event,
    )
    with pytest.raises(remote_module.ProvisioningError, match="cancelled"):
        host.prepare(request)
    assert any(" cleanup -" in command for command in calls)
    assert any("rm -rf --" in command for command in calls)


def test_ssh_preparation_host_cleans_up_malformed_result(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    calls: list[str] = []

    def fake_process(
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del input_bytes, timeout, cancel
        command = argv[-1]
        calls.append(command)
        if input_file is not None and hasattr(input_file, "read"):
            input_file.read()
        if "describe" in command:
            body = {
                "protocol_version": 1,
                "target": remote_module.TargetPlatform(
                    os="linux", arch="x86_64"
                ).to_dict(),
                "home": "/home/tester",
                "python_executable": "/usr/bin/python3",
                "default_path": "/usr/bin",
            }
            return remote_module._RawResult(
                0,
                json.dumps(
                    {"protocol_version": 1, "ok": True, "result": body}
                ).encode(),
                b"",
            )
        if "mktemp -d" in command:
            return remote_module._RawResult(0, b"/tmp/remote\n", b"")
        if " sync -" in command:
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {
                            "workspace_root": "/home/tester/store/workspaces/r/project"
                        },
                    }
                ).encode(),
                b"",
            )
        if " prepare -" in command:
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {"malformed": True},
                    }
                ).encode(),
                b"",
            )
        if "rm -rf --" in command:
            return remote_module._RawResult(0, b"", b"")
        if " cleanup -" in command:
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {"cleaned": True},
                    }
                ).encode(),
                b"",
            )
        raise AssertionError(command)

    monkeypatch.setattr(remote_module, "_run_raw_process", fake_process)
    host = SSHPreparationHost(SSHConfig(host="worker.test"))
    request = PreparationRequest(
        environment={},
        project_root=project,
        namespace="dask-ssh",
        run_id="r",
        owner_id="o",
    )
    with pytest.raises(remote_module.ProvisioningError, match="malformed"):
        host.prepare(request)
    assert any(" cleanup -" in command for command in calls)


def test_run_raw_process_timeout_and_cancel():
    result = remote_module._run_raw_process(
        [sys.executable, "-c", "import time; time.sleep(2)"], timeout=0.1
    )
    assert result.timed_out is True
    event = threading.Event()
    event.set()
    result = remote_module._run_raw_process(
        [sys.executable, "-c", "import time; time.sleep(2)"], cancel=event
    )
    assert result.cancelled is True


def test_remote_helper_creates_private_env_file(tmp_path):
    project, payload = _make_request(tmp_path)
    code, response = _sync_project(project, payload)
    assert code == 0, response
    code, response = _run_helper("prepare", payload)
    assert code == 0, response
    env_file = Path(response["result"]["worker_env_file"])
    if os.name == "posix":
        assert env_file.stat().st_mode & 0o777 == 0o600


def test_remote_helper_failed_prepare_removes_owned_artifacts(tmp_path, monkeypatch):
    project, payload = _make_request(tmp_path)
    code, response = _sync_project(project, payload)
    assert code == 0, response
    image = tmp_path / "image.sif"
    image.write_bytes(b"fake-sif")
    spec = EnvironmentSpec(
        name="container",
        provider="image",
        root=project,
        store=Path(".pytask/store"),
        source_roots=("task.py",),
        image_uri=str(image),
        image_runtime="apptainer",
    )
    request = {
        **payload,
        "environment": serialize_environment_spec(spec),
        "create_wrapper": True,
    }
    store_root = Path(payload["store_root"])
    real_open = remote_helper.os.open

    def fail_wrapper(path, flags, mode=0o777):
        if str(path).endswith("worker"):
            msg = "disk full"
            raise OSError(msg)
        return real_open(path, flags, mode)

    monkeypatch.setattr(remote_helper.os, "open", fail_wrapper)
    with pytest.raises(remote_helper.ProvisioningError) as exc_info:
        remote_helper.prepare_remote(request)
    assert exc_info.value.code == "PYTASK-DASK-SSH-005"
    assert not (store_root / "runs" / payload["run_id"]).exists()
    workspace_root = Path(payload["workspace_root"])
    assert workspace_root.is_dir()
    assert (workspace_root / "task.py").is_file()
    assert not (workspace_root / ".pytask" / "workspace.lock").exists()


def test_cleanup_remote_unlinks_symlink_without_following(tmp_path):
    store_root = tmp_path / "store"
    outside = tmp_path / "outside"
    outside.mkdir()
    sentinel = outside / "sentinel"
    sentinel.write_text("keep", encoding="utf-8")
    run_dir = store_root / "runs" / "run-1"
    run_dir.parent.mkdir(parents=True)
    link = run_dir
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks are unavailable")
    remote_helper.cleanup_remote(
        {
            "protocol_version": 1,
            "store_root": str(store_root),
            "workspace_root": str(store_root / "projects" / "project"),
            "run_id": "run-1",
        }
    )
    assert not link.exists()
    assert not link.is_symlink()
    assert sentinel.read_text(encoding="utf-8") == "keep"
    if os.name != "posix":
        assert outside.is_dir()


def test_cleanup_remote_surfaces_removal_failure(tmp_path, monkeypatch):
    store_root = tmp_path / "store"
    (store_root / "runs" / "run-1" / "status").mkdir(parents=True)

    def fail_remove(path):
        msg = f"cannot remove {path}"
        raise OSError(msg)

    monkeypatch.setattr(remote_helper, "remove_tree", fail_remove)
    with pytest.raises(remote_helper.ProvisioningError) as exc_info:
        remote_helper.cleanup_remote(
            {
                "protocol_version": 1,
                "store_root": str(store_root),
                "workspace_root": str(store_root / "projects" / "project"),
                "run_id": "run-1",
            }
        )
    assert exc_info.value.code == "PYTASK-REMOTE-203"
    assert "cannot remove" in (exc_info.value.details or "")


def test_ssh_preparation_host_maps_missing_ssh_and_exit_255(monkeypatch):
    missing = SSHPreparationHost(
        SSHConfig(host="worker.test", ssh_executable="missing-ssh-executable")
    )
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        missing.describe()
    assert exc_info.value.code == "PYTASK-REMOTE-200"

    def connection_failure(
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del argv, input_bytes, input_file, timeout, cancel
        return remote_module._RawResult(255, b"", b"Connection refused")

    monkeypatch.setattr(remote_module, "_run_raw_process", connection_failure)
    host = SSHPreparationHost(SSHConfig(host="worker.test"))
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        host.describe()
    assert exc_info.value.code == "PYTASK-REMOTE-200"
    assert "Connection refused" in (exc_info.value.output_tail or "")


def test_ssh_preparation_host_upload_preserves_transport_error(tmp_path, monkeypatch):
    host = SSHPreparationHost(SSHConfig(host="worker.test"))
    local = tmp_path / "input"
    local.write_bytes(b"data")

    def fail_ssh(*args, **kwargs):
        del args, kwargs
        msg = "ssh failed"
        msg_0 = "PYTASK-REMOTE-200"
        raise remote_module.ProvisioningError(msg_0, msg, phase="sync")

    monkeypatch.setattr(host, "_ssh", fail_ssh)
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        host._upload(local, "/tmp/remote", cancel=None)
    assert exc_info.value.code == "PYTASK-REMOTE-200"


def test_ssh_preparation_host_cleans_rejected_result(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    spec = EnvironmentSpec(
        name="existing",
        provider="existing",
        root=project,
        store=Path(".pytask/store"),
    )
    payload = {
        "protocol_version": 1,
        "host_id": "test-host",
        "project_root": str(project),
        "store_root": str(tmp_path / "remote-store"),
        "environment": serialize_environment_spec(spec),
        "namespace": "dask-ssh",
        "run_id": "run-1",
        "owner_id": "owner-1",
        "user_env": {},
        "create_wrapper": False,
    }
    actions: list[str] = []
    current_command = [""]

    def fake_process(
        argv, *, input_bytes=None, input_file=None, timeout=None, cancel=None
    ):
        del argv, input_bytes, timeout, cancel
        if input_file is not None and hasattr(input_file, "read"):
            input_file.read()
        command = current_command[0]
        if "describe" in command:
            result = {
                "protocol_version": 1,
                "target": remote_module.TargetPlatform(
                    os="linux", arch="x86_64"
                ).to_dict(),
                "home": "/home/tester",
                "python_executable": "/usr/bin/python3",
                "default_path": "/usr/bin",
            }
            return remote_module._RawResult(
                0,
                json.dumps(
                    {"protocol_version": 1, "ok": True, "result": result}
                ).encode(),
                b"",
            )
        if " sync -" in command:
            actions.append("sync")
            workspace = "/home/tester/.pytask/store/dask-ssh/workspaces/run-1/project"
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {"workspace_root": workspace},
                    }
                ).encode(),
                b"",
            )
        if "mktemp -d" in command:
            return remote_module._RawResult(0, b"/tmp/remote\n", b"")
        if "cat >" in command or "rm -rf --" in command:
            return remote_module._RawResult(0, b"", b"")
        if " prepare -" in command:
            prepared = _fake_prepare_result(payload)
            prepared.pop("environment_root")
            actions.append("prepare")
            return remote_module._RawResult(
                0,
                json.dumps(
                    {"protocol_version": 1, "ok": True, "result": prepared}
                ).encode(),
                b"",
            )
        if " cleanup -" in command:
            actions.append("cleanup")
            return remote_module._RawResult(
                0,
                json.dumps(
                    {
                        "protocol_version": 1,
                        "ok": True,
                        "result": {"cleaned": True},
                    }
                ).encode(),
                b"",
            )
        raise AssertionError(command)

    def wrapper(argv, **kwargs):
        current_command[0] = argv[-1]
        return fake_process(argv, **kwargs)

    monkeypatch.setattr(remote_module, "_run_raw_process", wrapper)
    host = SSHPreparationHost(SSHConfig(host="worker.test", user="alice"))
    request = PreparationRequest(
        environment=payload["environment"],
        project_root=project,
        namespace="dask-ssh",
        run_id="run-1",
        owner_id="owner-1",
    )
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        host.prepare(request)
    assert exc_info.value.code == "PYTASK-REMOTE-201"
    assert actions == ["sync", "prepare", "cleanup"]


def test_runtime_from_result_rejects_malformed_fields(tmp_path):
    _project, payload = _make_request(tmp_path)
    base = _fake_prepare_result(payload)
    cases = []
    case = copy.deepcopy(base)
    case["cleanup_handle"]["run_id"] = None
    cases.append(case)
    case = copy.deepcopy(base)
    case["cleanup_handle"]["workspace_root"] = "/"
    cases.append(case)
    case = copy.deepcopy(base)
    case["path_prefixes"] = "/env/bin"
    cases.append(case)
    case = copy.deepcopy(base)
    case["argv_prefix"] = "python"
    cases.append(case)
    case = copy.deepcopy(base)
    case["wrapper_path"] = 123
    cases.append(case)
    case = copy.deepcopy(base)
    case["activation_environment"] = {"TOKEN": 1}
    cases.append(case)
    case = copy.deepcopy(base)
    case["target"]["os"] = 123
    cases.append(case)
    case = copy.deepcopy(base)
    case["target"]["arch"] = True
    cases.append(case)
    case = copy.deepcopy(base)
    case["target"]["conda_subdir"] = ["linux"]
    cases.append(case)
    case = copy.deepcopy(base)
    case["cleanup_handle"]["store_root"] = "/"
    cases.append(case)
    case = copy.deepcopy(base)
    case["cleanup_handle"]["store_root"] = "//"
    cases.append(case)
    case = copy.deepcopy(base)
    case["cleanup_handle"]["store_root"] = "relative"
    cases.append(case)
    for data in cases:
        with pytest.raises(remote_module.ProvisioningError) as exc_info:
            remote_module._runtime_from_result(data, "ssh://test")
        assert exc_info.value.code in {"PYTASK-REMOTE-201", "PYTASK-REMOTE-206"}


def test_resolve_remote_workspace_default_explicit_and_validation():
    store = "/home/tester/.pytask/store"
    assert (
        resolve_remote_workspace(store, "/home/tester/research", None, "/home/tester")
        == f"{store}/projects/research"
    )
    assert (
        resolve_remote_workspace(
            store, "/home/tester/My Project!", None, "/home/tester"
        )
        == f"{store}/projects/My_Project_"
    )
    assert (
        resolve_remote_workspace(
            store, "/home/tester/research", "~/projects/research", "/home/tester"
        )
        == "/home/tester/projects/research"
    )
    assert (
        resolve_remote_workspace(
            store, "/home/tester/research", "/srv/projects/research", "/home/tester"
        )
        == "/srv/projects/research"
    )
    bad_values = (
        "/",
        "//server/share",
        "../escape",
        "~/..",
        store,
        f"{store}/runs",
        f"{store}/runs/run-1/project",
    )
    for value in bad_values:
        with pytest.raises(remote_module.ProvisioningError) as exc_info:
            resolve_remote_workspace(
                store, "/home/tester/research", value, "/home/tester"
            )
        assert exc_info.value.code == "PYTASK-REMOTE-206"


def test_remote_helper_explicit_workspace_is_persistent(tmp_path):
    project, payload = _make_request(tmp_path)
    explicit = tmp_path / "explicit" / "research"
    payload["workspace_root"] = str(explicit)
    code, response = _sync_project(project, payload)
    assert code == 0, response
    assert (explicit / "task.py").read_text(encoding="utf-8") == "VALUE = 1\n"
    handle = {
        "protocol_version": 1,
        "store_root": payload["store_root"],
        "workspace_root": str(explicit),
        "run_id": payload["run_id"],
    }
    code, response = _run_helper("cleanup", handle)
    assert code == 0, response
    assert (explicit / "task.py").read_text(encoding="utf-8") == "VALUE = 1\n"
    assert not (explicit / ".pytask" / "workspace.lock").exists()
    assert not (Path(payload["store_root"]) / "runs" / "run-1").exists()


def test_remote_store_rejects_filesystem_root(tmp_path):
    for bad in ("/", "//", "///"):
        with pytest.raises(remote_module.ProvisioningError) as exc_info:
            remote_module._normalize_remote_store(bad, "/home/tester")
        assert exc_info.value.code == "PYTASK-REMOTE-206"

    _project, payload = _make_request(tmp_path)
    payload["store_root"] = "/"
    code, response = _run_helper("prepare", payload)
    assert code == 1
    assert response["ok"] is False
    assert response["error"]["code"] == "PYTASK-REMOTE-206"


def test_cleanup_remote_rejects_non_private_store_root(tmp_path):
    if os.name != "posix":
        pytest.skip("POSIX store permission validation")
    store_root = tmp_path / "store"
    (store_root / "dask-ssh" / "status" / "run-1").mkdir(parents=True)
    store_root.chmod(0o777)
    with pytest.raises(remote_module.ProvisioningError) as exc_info:
        remote_helper.cleanup_remote(
            {
                "protocol_version": 1,
                "store_root": str(store_root),
                "namespace": "dask-ssh",
                "run_id": "run-1",
                "owner_id": "owner-1",
            }
        )
    assert exc_info.value.code == "PYTASK-REMOTE-206"
