"""Live smoke tests for the nonprivileged WSL2 SSH fixture.

Skipped unless ``PYTASK_LIVE_SSH=1`` and the matching ``PYTASK_LIVE_SSH_*``
environment variables are present. These tests only create temporary files in
the Linux workspace and never stop the fixture.
"""

from __future__ import annotations

import ast
import shlex
import subprocess
import uuid
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from infrastructure.fixture_common import known_hosts_entry
from infrastructure.fixture_common import run_ssh
from infrastructure.fixture_common import ssh_command
from tests.test_infrastructure._support import env_kwargs
from tests.test_infrastructure._support import load_live_env
from tests.test_infrastructure._support import require_env

if TYPE_CHECKING:
    from collections.abc import Iterator

LIVE_ENV = load_live_env("PYTASK_LIVE_SSH", "PYTASK_LIVE_SSH_ENDPOINT")
pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        LIVE_ENV is None,
        reason=(
            "WSL SSH live fixture not enabled; export PYTASK_LIVE_SSH=1 and "
            "PYTASK_LIVE_SSH_* variables (see infrastructure/README.md)."
        ),
    ),
]


@pytest.fixture(scope="module")
def wsl() -> Iterator[dict[str, str]]:
    assert LIVE_ENV is not None
    require_env(
        LIVE_ENV,
        "PYTASK_LIVE_SSH_HOST",
        "PYTASK_LIVE_SSH_PORT",
        "PYTASK_LIVE_SSH_USER",
        "PYTASK_LIVE_SSH_KEY",
        "PYTASK_LIVE_SSH_KNOWN_HOSTS",
        "PYTASK_LIVE_SSH_WORKSPACE",
    )
    return LIVE_ENV


@pytest.fixture(scope="module")
def connection(wsl: dict[str, str]) -> dict[str, object]:
    del wsl
    assert LIVE_ENV is not None
    return env_kwargs(LIVE_ENV, "PYTASK_LIVE_SSH")


def _run(
    connection: dict[str, object],
    command: str,
    *,
    timeout: float = 30.0,
    check: bool = True,
    **overrides: object,
) -> tuple[int, str, str]:
    kwargs = dict(connection)
    kwargs.update(overrides)
    result = run_ssh(
        **kwargs,
        remote_command=command,
        timeout=timeout,
        check=False,
    )
    if check and result.returncode != 0:
        pytest.fail(
            f"Remote command failed ({result.returncode}): {command}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    return result.returncode, result.stdout, result.stderr


def test_identity_linux_workspace_and_host_key(
    wsl: dict[str, str], connection: dict[str, object]
) -> None:
    _, stdout, _ = _run(
        connection,
        "set -e; id -un; pwd; readlink -f .; uname -s; "
        "printf 'kernel=%s\\n' \"$(uname -s)\"",
    )
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    assert lines[0] == wsl["PYTASK_LIVE_SSH_USER"]
    workspace = wsl["PYTASK_LIVE_SSH_WORKSPACE"].rstrip("/")
    assert lines[1] == workspace
    assert lines[2] == workspace
    assert workspace.startswith("/home/")
    assert not workspace.startswith("/mnt/")
    assert lines[3] == "Linux"

    known_hosts = Path(wsl["PYTASK_LIVE_SSH_KNOWN_HOSTS"])
    expected_entry = known_hosts_entry(
        wsl["PYTASK_LIVE_SSH_HOST"],
        int(wsl["PYTASK_LIVE_SSH_PORT"]),
        "dummy-key-material",
    ).split()[0]
    assert expected_entry in known_hosts.read_text(encoding="utf-8")

    # Host-key verification is really enforced: a known_hosts entry with a
    # different valid key must be rejected.
    identity_pub = Path(wsl["PYTASK_LIVE_SSH_KEY"]).with_suffix(".pub")
    wrong_key = identity_pub.read_text(encoding="utf-8").strip()
    bad_known_hosts = known_hosts.with_name("known_hosts.wrong-test")
    bad_known_hosts.write_text(
        known_hosts_entry(
            wsl["PYTASK_LIVE_SSH_HOST"],
            int(wsl["PYTASK_LIVE_SSH_PORT"]),
            wrong_key,
        ),
        encoding="utf-8",
    )
    try:
        returncode, _, stderr = _run(
            connection,
            "true",
            check=False,
            known_hosts_file=bad_known_hosts,
            timeout=15.0,
        )
        assert returncode != 0
        assert "Host key verification failed" in stderr or "REMOTE HOST" in stderr
    finally:
        bad_known_hosts.unlink(missing_ok=True)


def test_wrong_username_is_rejected_without_authentication(
    wsl: dict[str, str], connection: dict[str, object]
) -> None:
    returncode, _, stderr = _run(
        connection,
        "true",
        check=False,
        user=f"not-{wsl['PYTASK_LIVE_SSH_USER']}",
        timeout=15.0,
    )
    assert returncode != 0
    assert "permission denied" in stderr.casefold()


def test_binary_stdin_and_stdout_are_preserved(
    wsl: dict[str, str], connection: dict[str, object]
) -> None:
    del wsl
    payload = b"\x00\xff\x8bhello\r\n\x00"
    command = ssh_command(
        host=str(connection["host"]),
        port=int(connection["port"]),
        user=str(connection["user"]),
        identity_file=Path(connection["identity_file"]),
        known_hosts_file=Path(connection["known_hosts_file"]),
        remote_command="cat",
    )
    result = subprocess.run(
        command,
        input=payload,
        capture_output=True,
        timeout=15,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == payload


def test_remote_python_uv_pixi_probe(
    wsl: dict[str, str], connection: dict[str, object]
) -> None:
    _, stdout, _ = _run(
        connection,
        "set -e; python3 --version; which python3; uv --version; which uv; "
        "python3 -c 'import sys; print(sys.version_info[:2])'",
    )
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    assert lines[0].startswith("Python 3.")
    version = tuple(int(part) for part in lines[0].split()[1].split(".")[:2])
    assert version >= (3, 11)
    remote_home = wsl.get("PYTASK_LIVE_SSH_REMOTE_HOME", "").rstrip("/")
    if remote_home:
        assert lines[1].startswith(remote_home + "/") or lines[1].startswith(
            "/tmp/pytask-infrastructure/"
        )
    else:
        assert lines[1].startswith("/home/") or lines[1].startswith(
            "/tmp/pytask-infrastructure/"
        )
    assert lines[2].startswith("uv ")
    assert lines[3].endswith("/uv")
    parsed_version = ast.literal_eval(lines[4])
    assert isinstance(parsed_version, tuple)
    assert parsed_version >= (3, 11)
    pixi = wsl.get("PYTASK_LIVE_SSH_PIXI_PATH")
    if pixi:
        _, pixi_out, _ = _run(connection, "pixi --version")
        assert pixi_out.strip().startswith("pixi ")


def test_linux_workspace_read_write_and_cleanup(
    wsl: dict[str, str], connection: dict[str, object]
) -> None:
    workspace = wsl["PYTASK_LIVE_SSH_WORKSPACE"].rstrip("/")
    name = f".pytask-smoke-{uuid.uuid4().hex[:10]}"
    target = f"{workspace}/{name}"
    try:
        _run(
            connection,
            f"mkdir -p {shlex.quote(target)} && "
            f"printf 'hello-%s\\n' {shlex.quote(name)} "
            f"> {shlex.quote(target)}/data.txt",
        )
        _, stdout, _ = _run(connection, f"cat {shlex.quote(target)}/data.txt")
        assert stdout.strip() == f"hello-{name}"
        _, realpath, _ = _run(connection, f"readlink -f {shlex.quote(target)}/data.txt")
        assert realpath.strip().startswith(workspace + "/")
    finally:
        _run(connection, f"rm -rf {shlex.quote(target)}", check=False)
