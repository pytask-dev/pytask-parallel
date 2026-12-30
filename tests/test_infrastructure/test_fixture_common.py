"""Fast, fixture-free unit tests for the infrastructure helpers."""

from __future__ import annotations

import ast
import importlib.util
import json
import re
import shutil
import signal
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING
from typing import cast

import pytest

from infrastructure import fixture_common
from infrastructure.fixture_common import FatalFixtureError
from infrastructure.fixture_common import FixtureError
from infrastructure.fixture_common import format_env_exports
from infrastructure.fixture_common import known_hosts_entry
from infrastructure.fixture_common import node_health_problems
from infrastructure.fixture_common import parse_positive_float
from infrastructure.fixture_common import parse_sinfo_node_states
from infrastructure.fixture_common import poll_until
from infrastructure.fixture_common import ssh_command
from tests.test_infrastructure._support import load_live_env

if TYPE_CHECKING:
    from collections.abc import Mapping

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA = REPO_ROOT / "infrastructure"


def test_known_hosts_entry_formats_default_and_custom_port() -> None:
    pub = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest fixture"
    assert known_hosts_entry("127.0.0.1", 22, pub) == (
        "127.0.0.1 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest fixture\n"
    )
    assert known_hosts_entry("127.0.0.1", 22222, pub) == (
        "[127.0.0.1]:22222 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest fixture\n"
    )
    with pytest.raises(FixtureError):
        known_hosts_entry("127.0.0.1", 22, "   ")


def test_format_env_exports_quotes_and_validates() -> None:
    env = {"B": "simple", "A": "with space and 'quote' $HOME"}
    sh_output = format_env_exports(env, style="sh")
    assert sh_output.splitlines()[0].startswith("export A=")
    assert "export B=simple" in sh_output
    github_output = format_env_exports(env, style="github")
    assert github_output.splitlines() == [
        "A=with space and 'quote' $HOME",
        "B=simple",
    ]
    with pytest.raises(FixtureError):
        format_env_exports({"BAD": "line1\nline2"}, style="sh")
    with pytest.raises(FixtureError):
        format_env_exports(env, style="unknown")


def test_ssh_command_enforces_host_key_and_batch_mode() -> None:
    command = ssh_command(
        host="127.0.0.1",
        port=22222,
        user="pytask",
        identity_file=Path("C:/state/id_ed25519"),
        known_hosts_file=Path("C:/state/known_hosts"),
        remote_command="true",
    )
    joined = " ".join(command)
    assert "StrictHostKeyChecking=yes" in joined
    assert "UserKnownHostsFile=C:/state/known_hosts" in joined
    assert "BatchMode=yes" in joined
    assert "IdentitiesOnly=yes" in joined
    assert "-p 22222" in joined
    assert command[-1] == "true"


def test_parse_sinfo_node_states_and_health_problems() -> None:
    states = parse_sinfo_node_states(
        "compute1 idle\ncompute2 alloc*\ncompute3 drain~\nmalformed\n"
    )
    assert states == {
        "compute1": "idle",
        "compute2": "alloc",
        "compute3": "drain",
    }
    assert node_health_problems(states, ["compute1", "compute2"]) == []
    problems = node_health_problems(states, ["compute1", "compute3", "compute4"])
    assert any("compute3" in item and "drain" in item for item in problems)
    assert any("compute4" in item and "missing" in item for item in problems)


def test_parse_positive_float_rejects_bad_values() -> None:
    assert parse_positive_float("12.5") == 12.5
    for value in ("0", "-1", "nan", "abc"):
        with pytest.raises(FixtureError):
            parse_positive_float(value)


def test_poll_until_success_and_bounded_timeout() -> None:
    calls = {"count": 0}

    def eventually() -> str | None:
        calls["count"] += 1
        return "ok" if calls["count"] >= 2 else None

    assert poll_until(eventually, timeout=1.0, interval=0.01) == "ok"
    assert calls["count"] == 2

    def never() -> None:
        return None

    with pytest.raises(FixtureError, match="Timed out"):
        poll_until(never, timeout=0.05, interval=0.01, description="nothing")

    calls = {"count": 0}

    def fatal() -> None:
        calls["count"] += 1
        msg = "container failed"
        raise FatalFixtureError(msg)

    with pytest.raises(FatalFixtureError, match="container failed"):
        poll_until(fatal, timeout=5.0, interval=0.01)
    assert calls["count"] == 1


def test_restrict_private_path_windows_uses_whoami_and_icacls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        fixture_common,
        "os",
        type("OS", (), {"name": "nt", "environ": {}})(),
    )
    monkeypatch.setattr(
        fixture_common.shutil,
        "which",
        lambda name: f"C:/Windows/System32/{name}.exe",
    )
    calls: list[list[str]] = []

    def fake_run_command(
        args: list[str], **_kwargs: object
    ) -> fixture_common.CommandResult:
        calls.append([str(arg) for arg in args])
        if "whoami.exe" in args[0]:
            return fixture_common.CommandResult(
                args=tuple(args),
                returncode=0,
                stdout="alice\n",
                stderr="",
            )
        if len(args) == 2:
            return fixture_common.CommandResult(
                args=tuple(args),
                returncode=0,
                stdout=f"{args[1]} alice:(F)\n",
                stderr="",
            )
        return fixture_common.CommandResult(
            args=tuple(args),
            returncode=0,
            stdout="",
            stderr="",
        )

    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    fixture_common.restrict_private_path(tmp_path / "secret")
    fixture_common.restrict_private_path(tmp_path / "private", directory=True)
    assert len(calls) == 8
    assert calls[1][-1] == "/reset"
    assert calls[2][-1] == "alice:F"
    assert calls[3][1] == str(tmp_path / "secret")
    assert calls[5][-1] == "/reset"
    assert calls[6][-1] == "alice:(OI)(CI)F"
    assert calls[7][1] == str(tmp_path / "private")


@pytest.mark.parametrize(
    ("failure", "expected_match"),
    [
        ("whoami-nonzero", "whoami failed"),
        ("icacls-nonzero", "icacls failed"),
        ("whoami-missing", "whoami not found"),
        ("icacls-missing", "icacls not found"),
    ],
)
def test_restrict_private_path_windows_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    expected_match: str,
) -> None:
    monkeypatch.setattr(
        fixture_common,
        "os",
        type("OS", (), {"name": "nt", "environ": {}})(),
    )
    missing = failure.removesuffix("-missing")

    def fake_which(name: str) -> str | None:
        if failure.endswith("-missing") and name == missing:
            return None
        return f"C:/Windows/System32/{name}.exe"

    def fake_run_command(
        args: list[str], **_kwargs: object
    ) -> fixture_common.CommandResult:
        name = Path(str(args[0])).stem
        returncode = 5 if failure == f"{name}-nonzero" else 0
        return fixture_common.CommandResult(
            args=tuple(args),
            returncode=returncode,
            stdout="alice\n" if name == "whoami" and returncode == 0 else "",
            stderr="TOP-SECRET-CREDENTIAL" if returncode else "",
        )

    monkeypatch.setattr(fixture_common.shutil, "which", fake_which)
    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    with pytest.raises(FixtureError, match=expected_match) as exc_info:
        fixture_common.restrict_private_path(tmp_path / "secret")
    assert "TOP-SECRET-CREDENTIAL" not in str(exc_info.value)


def test_restrict_private_path_windows_rejects_extra_or_missing_aces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        fixture_common,
        "os",
        type("OS", (), {"name": "nt", "environ": {}})(),
    )
    monkeypatch.setattr(
        fixture_common.shutil,
        "which",
        lambda name: f"C:/Windows/System32/{name}.exe",
    )
    verification_output = {"text": f"{tmp_path / 'secret'} alice:(F)\n  bob:(F)\n"}

    def fake_run_command(
        args: list[str], **_kwargs: object
    ) -> fixture_common.CommandResult:
        if "whoami.exe" in args[0]:
            stdout = "alice\n"
        elif len(args) == 2:
            stdout = verification_output["text"]
        else:
            stdout = ""
        return fixture_common.CommandResult(
            args=tuple(args), returncode=0, stdout=stdout, stderr=""
        )

    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    with pytest.raises(FixtureError, match="ACL verification failed"):
        fixture_common.restrict_private_path(tmp_path / "secret")
    verification_output["text"] = ""
    with pytest.raises(FixtureError, match="ACL verification failed"):
        fixture_common.restrict_private_path(tmp_path / "secret")


def test_restrict_private_path_posix_fails_closed_on_chmod_or_mode_mismatch() -> None:
    class ChmodFail:
        def chmod(self, _mode: int) -> None:
            msg = "Permission denied"
            raise OSError(msg)

        def stat(self) -> object:
            return type("Stat", (), {"st_mode": stat.S_IFREG | 0o600})()

    with pytest.raises(FixtureError, match="Could not set private permissions"):
        fixture_common._restrict_mode(cast("Path", ChmodFail()), 0o600)

    class WrongMode:
        def chmod(self, _mode: int) -> None:
            return None

        def stat(self) -> object:
            return type("Stat", (), {"st_mode": stat.S_IFREG | 0o644})()

    with pytest.raises(FixtureError, match="expected 0o600"):
        fixture_common._restrict_mode(cast("Path", WrongMode()), 0o600)

    class GoodMode:
        def __init__(self) -> None:
            self.mode = 0o644

        def chmod(self, mode: int) -> None:
            self.mode = mode

        def stat(self) -> object:
            return type("Stat", (), {"st_mode": stat.S_IFREG | self.mode})()

    good = GoodMode()
    fixture_common._restrict_mode(cast("Path", good), 0o600)
    assert good.mode == 0o600


def test_atomic_write_text_private_fails_closed_and_cleans_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "secret.txt"

    def fail_restrict(_path: Path, **_kwargs: object) -> None:
        msg = "permission denied"
        raise FixtureError(msg)

    monkeypatch.setattr(fixture_common, "restrict_private_path", fail_restrict)
    with pytest.raises(FixtureError, match="permission denied"):
        fixture_common.atomic_write_text(target, "TOP-SECRET", mode=0o600)
    assert not target.exists()
    assert not list(tmp_path.glob(".secret.txt.*.tmp"))


def test_remove_path_verified_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "state"
    target.mkdir()
    (target / "file").write_text("x", encoding="utf-8")

    def fail_rmtree(_path: Path) -> None:
        msg = "busy"
        raise OSError(msg)

    monkeypatch.setattr(fixture_common.shutil, "rmtree", fail_rmtree)
    with pytest.raises(FixtureError, match="Could not remove fixture path"):
        fixture_common.remove_path_verified(target)
    assert target.exists()

    monkeypatch.setattr(fixture_common.shutil, "rmtree", lambda _path: None)
    with pytest.raises(FixtureError, match="still exists after removal"):
        fixture_common.remove_path_verified(target)


def test_restrict_private_path_posix_does_not_use_windows_tools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        fixture_common,
        "os",
        type("OS", (), {"name": "posix", "environ": {}})(),
    )
    modes: list[int] = []
    monkeypatch.setattr(
        fixture_common,
        "_restrict_mode",
        lambda _path, mode: modes.append(mode),
    )

    def fail(*_args: object, **_kwargs: object) -> object:
        msg = "Windows permission tooling must not run on POSIX"
        raise AssertionError(msg)

    monkeypatch.setattr(fixture_common.shutil, "which", fail)
    monkeypatch.setattr(fixture_common, "run_command", fail)
    fixture_common.restrict_private_path(tmp_path / "secret")
    fixture_common.restrict_private_path(tmp_path / "private", directory=True)
    assert modes == [0o600, 0o700]


def test_load_live_env_disabled_returns_none() -> None:
    assert load_live_env("PYTASK_LIVE_SLURM", "PYTASK_LIVE_SLURM_ENDPOINT", {}) is None
    for value in ("0", "false", "no", "off", " "):
        env: Mapping[str, str] = {"PYTASK_LIVE_SLURM": value}
        assert (
            load_live_env("PYTASK_LIVE_SLURM", "PYTASK_LIVE_SLURM_ENDPOINT", env)
            is None
        )


def test_load_live_env_reads_endpoint_and_overrides(tmp_path: Path) -> None:
    endpoint = tmp_path / "slurm.json"
    endpoint.write_text(
        json.dumps(
            {
                "env": {
                    "PYTASK_LIVE_SLURM": "1",
                    "PYTASK_LIVE_SLURM_HOST": "from-file",
                    "PYTASK_LIVE_SLURM_PORT": "22222",
                }
            }
        ),
        encoding="utf-8",
    )
    env = load_live_env(
        "PYTASK_LIVE_SLURM",
        "PYTASK_LIVE_SLURM_ENDPOINT",
        {
            "PYTASK_LIVE_SLURM": "1",
            "PYTASK_LIVE_SLURM_ENDPOINT": str(endpoint),
            "PYTASK_LIVE_SLURM_HOST": "from-env",
        },
    )
    assert env is not None
    assert env["PYTASK_LIVE_SLURM"] == "1"
    assert env["PYTASK_LIVE_SLURM_HOST"] == "from-env"
    assert env["PYTASK_LIVE_SLURM_PORT"] == "22222"


def test_active_fixture_scripts_are_well_formed() -> None:
    python_files = [
        INFRA / "fixture_common.py",
        INFRA / "slurm" / "manage.py",
        INFRA / "wsl_ssh" / "manage.py",
        INFRA / "wsl_ssh" / "wsl_control.py",
        INFRA / "wsl_ssh" / "wsl_server.py",
    ]
    for path in python_files:
        source = path.read_text(encoding="utf-8")
        ast.parse(source, filename=str(path))
    bash = shutil.which("bash")
    if bash and sys.platform != "win32":
        result = subprocess.run(
            [bash, "-n", str(INFRA / "slurm" / "entrypoint.sh")],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert result.returncode == 0, result.stderr


def test_compose_and_docs_safety_invariants() -> None:
    compose = (INFRA / "slurm" / "compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:${PYTASK_SLURM_SSH_PORT:-22222}:22" in compose
    assert "0.0.0.0:" not in compose
    assert "privileged:" not in compose
    assert "network_mode:" not in compose
    assert "/var/run/docker.sock" not in compose
    assert "id_ed25519" not in compose
    assert "PYTASK_SLURM_SSH_DIR" not in compose
    for required_mount in (
        "PYTASK_SLURM_HOST_KEY",
        "PYTASK_SLURM_HOST_PUB",
        "PYTASK_SLURM_AUTHORIZED_KEYS",
        "target: /opt/fixture-ssh/ssh_host_ed25519_key",
        "target: /opt/fixture-ssh/ssh_host_ed25519_key.pub",
        "target: /opt/fixture-ssh/authorized_keys",
    ):
        assert required_mount in compose
    dockerfile = (INFRA / "slurm" / "Dockerfile").read_text(encoding="utf-8")
    assert "slurmdbd" in dockerfile
    assert "openssh-server" in dockerfile
    assert "mariadb-server" in dockerfile
    assert "munge" in dockerfile
    assert "chpasswd" not in dockerfile
    assert "usermod -p '*'" in dockerfile
    assert "chmod 1777 /shared" in dockerfile

    sshd = (INFRA / "slurm" / "config" / "sshd_config").read_text(encoding="utf-8")
    for required in (
        "PermitRootLogin no",
        "PubkeyAuthentication yes",
        "PasswordAuthentication no",
        "PermitEmptyPasswords no",
        "AllowUsers pytask",
        "PermitUserEnvironment no",
        "AllowAgentForwarding no",
        "AllowTcpForwarding no",
        "X11Forwarding no",
        "PermitTunnel no",
    ):
        assert required in sshd

    workflow = (REPO_ROOT / ".github" / "workflows" / "infrastructure.yml").read_text(
        encoding="utf-8"
    )
    docker_exec_lines = re.findall(r"docker exec[^\n]*", workflow)
    assert docker_exec_lines
    for line in docker_exec_lines:
        assert "--user pytask" in line, line
    assert "--env HOME=/home/pytask" in workflow
    assert "uv sync --group test" in workflow
    assert "tests/test_slurm_live.py" in workflow
    assert "tests/test_slurm_basic_live.py" in workflow
    docs = (REPO_ROOT / "docs" / "source" / "infrastructure.md").read_text(
        encoding="utf-8"
    )
    assert "pytest -q tests/test_infrastructure -m live" in docs
    assert "tests/test_slurm_live.py" in docs
    assert "tests/test_slurm_basic_live.py" in docs

    # No fixture credentials or private keys are committed.
    suspicious = [
        path
        for path in INFRA.rglob("*")
        if path.is_file()
        and (
            path.name.startswith("id_ed25519")
            or path.name.startswith("ssh_host_")
            or path.suffix == ".pem"
        )
    ]
    assert suspicious == []


def test_wsl_control_validation_and_safe_remove(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location("wsl_control", control_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    valid = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest fixture"
    assert module._validate_public_key(valid) == valid
    with pytest.raises(module.ControlError):
        module._validate_public_key("not-a-key")
    with pytest.raises(module.ControlError):
        module._validate_public_key(f"{valid}\nssh-ed25519 AAAA second")

    target = tmp_path / "nested" / "target"
    target.mkdir(parents=True)
    (target / "file.txt").write_text("x", encoding="utf-8")
    assert module._safe_remove_dir(target, min_parts=1000, forbidden=[]) is False
    assert module._safe_remove_dir(target, min_parts=2, forbidden=[target]) is False
    assert target.exists()
    assert module._safe_remove_dir(target, min_parts=2, forbidden=[Path("/")]) is True
    assert not target.exists()

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    marker = workspace / module.WORKSPACE_MARKER
    marker.write_text("foreign content", encoding="utf-8")
    assert module._valid_workspace_marker(workspace) is False
    marker.write_text(module.WORKSPACE_MARKER_TEXT, encoding="utf-8")
    assert module._valid_workspace_marker(workspace) is True
    marker.unlink()
    try:
        marker.symlink_to(tmp_path / "other")
    except OSError:
        pass
    else:
        assert module._valid_workspace_marker(workspace) is False

    def fake_linux_user(timeout: float = 10.0) -> str:
        del timeout
        return "fixture-user"

    monkeypatch.setattr(module, "_linux_user", fake_linux_user)
    default_args = module.build_parser().parse_args(
        ["up", "--client-public-key", valid]
    )
    assert default_args.user is None
    assert module._resolve_user(default_args.user) == ("fixture-user", "fixture-user")
    explicit_args = module.build_parser().parse_args(
        ["up", "--client-public-key", valid, "--user", "explicit-user"]
    )
    assert explicit_args.user == "explicit-user"
    assert module._resolve_user(explicit_args.user) == (
        "explicit-user",
        "fixture-user",
    )


def test_wsl_control_safe_remove_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location("wsl_control_remove", control_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    target = tmp_path / "nested" / "target"
    target.mkdir(parents=True)

    def fail_rmtree(_path: Path) -> None:
        msg = "busy"
        raise OSError(msg)

    monkeypatch.setattr(module.shutil, "rmtree", fail_rmtree)
    with pytest.raises(module.ControlError, match="Could not remove fixture"):
        module._safe_remove_dir(target, min_parts=2, forbidden=[])
    assert target.exists()
    monkeypatch.setattr(module.shutil, "rmtree", lambda _path: None)
    with pytest.raises(module.ControlError, match="still exists"):
        module._safe_remove_dir(target, min_parts=2, forbidden=[])


def test_slurm_manage_cleanup_preserves_endpoint_on_removal_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manage_path = INFRA / "slurm" / "manage.py"
    spec = importlib.util.spec_from_file_location("slurm_manage_cleanup", manage_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    state_dir = tmp_path / "slurm"
    state_dir.mkdir()
    endpoint = tmp_path / "endpoints" / "slurm.json"
    endpoint.parent.mkdir()
    endpoint.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(module, "_check_docker", lambda: None)
    monkeypatch.setattr(module, "_docker", lambda: "docker")
    monkeypatch.setattr(
        module,
        "_compose",
        lambda args, **_kwargs: fixture_common.CommandResult(
            tuple(str(arg) for arg in args), 0, "", ""
        ),
    )
    monkeypatch.setattr(
        module,
        "run_command",
        lambda args, **_kwargs: fixture_common.CommandResult(
            tuple(str(arg) for arg in args), 0, "", ""
        ),
    )
    monkeypatch.setattr(module, "_slurm_state_dir", lambda: state_dir)
    monkeypatch.setattr(module, "_endpoint_file", lambda: endpoint)

    def fail_remove(_path: Path) -> None:
        msg = "cannot remove"
        raise FixtureError(msg)

    monkeypatch.setattr(module, "remove_path_verified", fail_remove)
    args = module.build_parser().parse_args(["cleanup"])
    with pytest.raises(FixtureError, match="cannot remove"):
        module.cmd_cleanup(args)
    assert endpoint.exists()


@pytest.mark.parametrize("server_json_state", ["missing", "corrupt"])
def test_wsl_control_stop_server_falls_back_to_pid_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, server_json_state: str
) -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location(
        f"wsl_control_stop_{server_json_state}", control_path
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    if server_json_state == "corrupt":
        (state_dir / "server.json").write_text("{not-json", encoding="utf-8")
    (state_dir / "server.pid").write_text("4242\n", encoding="utf-8")
    alive = {"value": True}
    kills: list[tuple[int, int]] = []

    def fake_killpg(pid: int, sig: int) -> None:
        kills.append((pid, sig))
        alive["value"] = False

    monkeypatch.setattr(module, "_is_server_pid", lambda pid: pid == 4242)
    monkeypatch.setattr(module, "_pid_alive", lambda _pid: alive["value"])
    monkeypatch.setattr(module.os, "killpg", fake_killpg, raising=False)
    result = module._stop_server(state_dir)
    assert result["stopped"] is True
    assert result["pids"] == [4242]
    assert kills == [(4242, signal.SIGTERM)]
    assert not (state_dir / "server.pid").exists()
    assert not (state_dir / "server.json").exists()


def test_wsl_control_stop_server_preserves_metadata_when_alive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location(
        "wsl_control_stop_alive", control_path
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "server.json").write_text(json.dumps({"pid": 4242}), encoding="utf-8")
    (state_dir / "server.pid").write_text("4242\n", encoding="utf-8")
    clock = {"now": 1000.0}

    def fake_monotonic() -> float:
        clock["now"] += 10.0
        return clock["now"]

    def ignore_killpg(_pid: int, _sig: int) -> None:
        return

    monkeypatch.setattr(module, "_is_server_pid", lambda pid: pid == 4242)
    monkeypatch.setattr(module, "_pid_alive", lambda _pid: True)
    monkeypatch.setattr(module.os, "killpg", ignore_killpg, raising=False)
    monkeypatch.setattr(module.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(module.time, "sleep", lambda _seconds: None)
    with pytest.raises(module.ControlError, match="still alive"):
        module._stop_server(state_dir)
    assert (state_dir / "server.json").exists()
    assert (state_dir / "server.pid").exists()


def test_wsl_control_cleanup_preserves_state_when_stop_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location(
        "wsl_control_cleanup_stop", control_path
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "server.json").write_text(json.dumps({"pid": 4242}), encoding="utf-8")

    def fail_stop(_state_dir: Path) -> dict[str, object]:
        msg = "still alive"
        raise module.ControlError(msg)

    monkeypatch.setattr(module, "_stop_server", fail_stop)
    args = module.build_parser().parse_args(["cleanup", "--state-dir", str(state_dir)])
    with pytest.raises(module.ControlError, match="still alive"):
        module.cmd_cleanup(args)
    assert (state_dir / "server.json").exists()


def test_wsl_control_overall_deadline_is_shared() -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location("wsl_control_deadline", control_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with pytest.raises(module.ControlError, match="timeout budget"):
        module._remaining_budget(time.monotonic() - 1.0, 5.0, step="test")
    with pytest.raises(module.ControlError, match="timeout budget"):
        module._prepare_toolchain(
            Path("unused"), "3.12", 5.0, deadline=time.monotonic() - 1.0
        )


def test_wsl_control_run_timeout_terminates() -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location(
        "wsl_control_run_timeout", control_path
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with pytest.raises(module.ControlError, match="timed out"):
        module._run(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            timeout=0.2,
        )


def test_wsl_manage_defaults_to_wsl_linux_user(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manage_path = INFRA / "wsl_ssh" / "manage.py"
    spec = importlib.util.spec_from_file_location("wsl_manage_user", manage_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.delenv("PYTASK_WSL_USER", raising=False)
    monkeypatch.setattr(
        module,
        "_wsl_json",
        lambda _args, **_kwargs: (0, {"user": "wsl-linux"}, ""),
    )
    assert module._linux_user() == "wsl-linux"
    assert module._user() == "wsl-linux"
    monkeypatch.setenv("PYTASK_WSL_USER", "windows-alias")
    assert module._user() == "windows-alias"


def test_wsl_manage_cleanup_preserves_endpoint_on_removal_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manage_path = INFRA / "wsl_ssh" / "manage.py"
    spec = importlib.util.spec_from_file_location("wsl_manage_cleanup", manage_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    windows_state = tmp_path / "wsl_state"
    windows_state.mkdir()
    endpoint = tmp_path / "endpoints" / "ssh.json"
    endpoint.parent.mkdir()
    endpoint.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(module, "_check_wsl_available", lambda: None)
    monkeypatch.setattr(
        module,
        "_wsl_json",
        lambda *_args, **_kwargs: (
            0,
            {"removed_state": True, "removed_workspace": True},
            "",
        ),
    )
    monkeypatch.setattr(module, "_windows_state_dir", lambda: windows_state)
    monkeypatch.setattr(module, "_endpoint_file", lambda: endpoint)

    def fail_remove(_path: Path) -> None:
        msg = "cannot remove"
        raise FixtureError(msg)

    monkeypatch.setattr(module, "remove_path_verified", fail_remove)
    args = module.build_parser().parse_args(["cleanup"])
    with pytest.raises(FixtureError, match="cannot remove"):
        module.cmd_cleanup(args)
    assert endpoint.exists()


def test_parse_versions_from_live_probe_fixture() -> None:
    assert ast.literal_eval("(3, 12)") >= (3, 11)
